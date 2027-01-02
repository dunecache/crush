//! OpenAI Responses API streaming provider over
//! [`crate::transport::Transport`]: POSTs `{base_url}/responses`
//! with `stream: true`, maps the persisted transcript into
//! Responses `input` items (user messages as `input_text`
//! content, assistant calls as `function_call` items, tool
//! results as `function_call_output` items), and decodes the
//! SSE event stream into [`ProviderPart`]s (text deltas
//! verbatim, function-call arguments accumulated by item id
//! and emitted complete just before the finish part).
//!
//! A port of Go's `internal/agent/liteprovider/openai`
//! Responses client (`responses.go` event handling,
//! `responses_prompt.go` prompt/tool conversion,
//! `responsesUsage`/`mapResponsesFinishReason`), narrowed to
//! the supervisor contract: reasoning/annotation/source events
//! are skipped (the supervisor carries no reasoning part), the
//! finish comes only from `response.completed`/
//! `response.incomplete` terminal events, and a stream that
//! ends without one is an error, never a synthesized finish.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::openai_provider::{AuthStyle, copilot_initiator};
use crate::proto::{ContentPart, Message};
use crate::provider::{
    Provider, ProviderCtx, ProviderDefinedToolDef, ProviderError, ProviderPart, ProviderRequest,
    ProviderStream, Usage,
};
use crate::transport::{TimeoutBudgets, Transport, parse_error_body};

/// OpenAI Responses API streaming client.
pub struct ResponsesProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    /// Auth header style (Bearer by default; the Azure kind
    /// selects [`AuthStyle::ApiKey`]).
    pub auth: AuthStyle,
    /// Extra query parameters appended to request URLs (the
    /// Azure kind carries `api-version` here).
    pub query: Vec<(String, String)>,
    /// Per-request idle timeout for the transport watchdog;
    /// `None` disables it. Constructors default to the 120s Go
    /// default; resolution from the config snapshot overrides.
    pub request_timeout: Option<Duration>,
    /// Validated reasoning effort for this run (resolution in
    /// `crate::provider`); sent as `reasoning.effort` when set.
    pub effort: Option<String>,
    /// Extra request headers appended after the auth header
    /// (the copilot kind carries the merged copilot defaults +
    /// snapshot `extra_headers`; empty for the other kinds).
    pub extra_headers: Vec<(String, String)>,
    /// Copilot transport decoration (Go `copilot.NewClient`):
    /// when true, every request carries `X-Initiator` computed
    /// per request by [`copilot_initiator`], overriding any
    /// snapshot-supplied value.
    pub copilot: bool,
}

impl ResponsesProvider {
    /// Builds a provider over an explicit transport.
    pub fn new(
        transport: Arc<Transport>,
        base_url: String,
        api_key: String,
        model: String,
    ) -> Self {
        ResponsesProvider {
            transport,
            base_url,
            api_key,
            model,
            auth: AuthStyle::Bearer,
            query: Vec::new(),
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
            extra_headers: Vec::new(),
            copilot: false,
        }
    }

    /// Sets the validated reasoning effort sent as
    /// `reasoning.effort` (`None` omits the field).
    pub fn with_effort(mut self, effort: Option<String>) -> Self {
        self.effort = effort;
        self
    }

    /// Builds a provider on the shared process transport.
    pub fn with_shared_transport(base_url: String, api_key: String, model: String) -> Self {
        ResponsesProvider::new(Transport::shared(), base_url, api_key, model)
    }

    /// Overrides the auth header style (Azure: [`AuthStyle::ApiKey`]).
    pub fn with_auth(mut self, auth: AuthStyle) -> Self {
        self.auth = auth;
        self
    }

    /// Sets the extra query parameters appended to request URLs.
    pub fn with_query(mut self, query: Vec<(String, String)>) -> Self {
        self.query = query;
        self
    }

    /// Overrides the per-request timeout (`None` disables the
    /// transport watchdog; see [`TimeoutBudgets::from_timeout`]).
    pub fn with_request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Sets the extra request headers appended after auth.
    pub fn with_extra_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.extra_headers = headers;
        self
    }

    /// Enables or disables the copilot `X-Initiator` transport
    /// decoration (see [`copilot_initiator`]).
    pub fn with_copilot(mut self, copilot: bool) -> Self {
        self.copilot = copilot;
        self
    }
}

impl Provider for ResponsesProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = format!("{}/responses", self.base_url.trim_end_matches('/'));
        let query = self.query.clone();
        let wire_input = build_input(&req.messages, &req.prompt);
        let mut headers: Vec<(String, String)> = Vec::new();
        // M6: a snapshot `Authorization` in the merged
        // extra_headers suppresses the generated auth header
        // (Go sets Authorization only when absent from the
        // configured headers); the snapshot value rides alone.
        let snapshot_auth = self
            .extra_headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("authorization"));
        if !self.api_key.is_empty() && !snapshot_auth {
            match self.auth {
                AuthStyle::Bearer => headers.push((
                    "authorization".to_string(),
                    format!("Bearer {}", self.api_key),
                )),
                AuthStyle::ApiKey => {
                    headers.push(("api-key".to_string(), self.api_key.clone()));
                }
            }
        }
        headers.extend(self.extra_headers.iter().cloned());
        if self.copilot {
            // Go's transport `Header.Set` overwrites any
            // snapshot-supplied `X-Initiator`; mirror that by
            // dropping snapshot values before stamping ours.
            // The scan runs on the BUILT wire input (M2).
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case("x-initiator"));
            headers.push((
                "x-initiator".to_string(),
                copilot_initiator(&wire_input, ctx.is_subagent).to_string(),
            ));
        }
        let mut body = json!({
            "model": self.model,
            "input": wire_input,
            "stream": true,
        });
        // Structured instruction sections ride `instructions`. The exact
        // Responses target field is open (Stage O O-6) and this placement
        // stays inert until the S20e differential pins it; Go collects the
        // system text separately (`responses_prompt.go:37-45`).
        if let Some(instructions) = crate::prompt::responses_instructions(&req.system) {
            body["instructions"] = json!(instructions);
        }
        if !req.tools.is_empty() || !req.provider_defined_tools.is_empty() {
            let mut tools: Vec<Value> = req
                .tools
                .iter()
                .map(|tool| {
                    json!({
                        "type": "function",
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.input_schema,
                    })
                })
                .collect();
            // Go `toResponsesTools` (responses_prompt.go:333-341):
            // provider-defined tools ride after the function tools;
            // only `web_search` is mapped, others are unsupported.
            for def in &req.provider_defined_tools {
                if let Some(tool) = web_search_tool_param(def) {
                    tools.push(tool);
                }
            }
            if !tools.is_empty() {
                body["tools"] = json!(tools);
            }
        }
        // Go `liteprovider/openai/responses.go`: a set
        // `ReasoningEffort` rides as `reasoning.effort`, passed
        // through unchecked (resolution already validated it).
        if let Some(effort) = &self.effort {
            body["reasoning"] = json!({"effort": effort});
        }
        let budgets = TimeoutBudgets::from_timeout(self.request_timeout);
        Box::pin(async move {
            let mut sse = transport
                .post_sse_with_query(url, &query, headers, body, &token, budgets)
                .await?;
            let stream: ProviderStream = Box::pin(async_stream::stream! {
                let mut state = ChunkState::default();
                while let Some(item) = sse.next().await {
                    match item {
                        Err(err) => {
                            yield ProviderPart::Error(err);
                            return;
                        }
                        Ok(payload) => match state.consume(&payload) {
                            Consume::Parts(parts) => {
                                for part in parts {
                                    yield part;
                                }
                            }
                            Consume::Error(err) => {
                                yield ProviderPart::Error(err);
                                return;
                            }
                        },
                    }
                }
                for part in state.finish_parts() {
                    yield part;
                }
            });
            Ok(stream)
        })
    }
}

/// Builds the wire `input` items, mirroring Go's
/// `toResponsesPrompt` shapes: user turns as message items
/// whose content is `input_text` parts, assistant text as a
/// message item with string content, assistant tool calls as
/// `function_call` items, and tool results as
/// `function_call_output` items, followed by the current
/// prompt as a final user turn when non-empty. System-role
/// messages are skipped: the supervisor folds the system
/// prompt into the effective prompt already (as in the other
/// clients).
fn build_input(transcript: &[Message], prompt: &str) -> Vec<Value> {
    let mut input: Vec<Value> = Vec::new();
    for message in transcript {
        let mut text = String::new();
        let mut calls: Vec<&crate::proto::ToolCall> = Vec::new();
        let mut results: Vec<&crate::proto::ToolResult> = Vec::new();
        let mut reports: Vec<String> = Vec::new();
        for part in &message.parts {
            match part {
                ContentPart::Text(text_part) => text.push_str(&text_part.text),
                ContentPart::ToolCall(call) => calls.push(call),
                ContentPart::ToolResult(result) => results.push(result),
                // Go `ToAIMessage` (User): reports render into
                // the text as tagged blocks after the message text.
                ContentPart::SubAgentReport(report) => reports.push(report.prompt_text()),
                _ => {}
            }
        }
        if message.role == "user" {
            for report_text in reports {
                if text.is_empty() {
                    text = report_text;
                } else {
                    text.push_str("\n\n");
                    text.push_str(&report_text);
                }
            }
        }
        match message.role.as_str() {
            "tool" => {
                for result in results {
                    input.push(function_call_output(result));
                }
            }
            "user" => {
                if !text.is_empty() {
                    input.push(user_message(&text));
                }
                for result in results {
                    input.push(function_call_output(result));
                }
            }
            "assistant" => {
                if !text.is_empty() {
                    input.push(json!({
                        "type": "message",
                        "role": "assistant",
                        "content": text,
                    }));
                }
                let executed_ids: std::collections::HashSet<&str> = calls
                    .iter()
                    .filter(|call| call.provider_executed)
                    .map(|call| call.id.as_str())
                    .collect();
                for call in calls {
                    if call.provider_executed {
                        // Provider-executed (web_search) replay: the
                        // Rust transcript carries no server-side store
                        // (Go round-trips these via `item_reference`
                        // only when `store` is on — responses_prompt.go:
                        // 165-172 — which the supervisor never sends),
                        // so reconstruct the full `web_search_call`
                        // item from the call id plus the action stored
                        // in its paired result's metadata.
                        let action = results
                            .iter()
                            .find(|r| r.tool_call_id == call.id)
                            .and_then(|result| serde_json::from_str::<Value>(&result.metadata).ok())
                            .and_then(|meta| meta.get("action").cloned());
                        // No paired result (cancel between the
                        // call and result parts): Go's store-off
                        // replay emits nothing for provider calls
                        // (responses_prompt.go:165-172) — skip the
                        // item rather than emit an action-less
                        // web_search_call.
                        let Some(action) = action else {
                            continue;
                        };
                        input.push(json!({
                            "type": "web_search_call",
                            "id": call.id,
                            "action": action,
                        }));
                        continue;
                    }
                    input.push(json!({
                        "type": "function_call",
                        "call_id": call.id,
                        "name": call.name,
                        "arguments": call.input,
                    }));
                }
                for result in results {
                    // The provider-executed result round-trips via
                    // its reconstructed `web_search_call` item above;
                    // it is never a `function_call_output`.
                    if executed_ids.contains(result.tool_call_id.as_str()) {
                        continue;
                    }
                    input.push(function_call_output(result));
                }
            }
            _ => {}
        }
    }
    if !prompt.is_empty() {
        input.push(user_message(prompt));
    }
    input
}

/// One user message item: content is `input_text` parts (Go
/// `toResponsesPrompt` user shape).
fn user_message(text: &str) -> Value {
    json!({
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": text}],
    })
}

/// Maps one provider-defined tool def to its Responses wire shape
/// (Go `toWebSearchToolParam`, responses_prompt.go:369-407): only
/// `web_search` is supported; `search_context_size` passes through,
/// `allowed_domains` nests under `filters`, and `user_location`
/// keeps its non-empty city/region/country/timezone fields. Other
/// ids map to `None` (Go warns unsupported and drops them).
fn web_search_tool_param(def: &ProviderDefinedToolDef) -> Option<Value> {
    if def.id != "web_search" {
        return None;
    }
    let mut tool = json!({"type": "web_search"});
    let Some(args) = def.args.as_object() else {
        return Some(tool);
    };
    if let Some(size) = args.get("search_context_size").and_then(Value::as_str)
        && !size.is_empty()
    {
        tool["search_context_size"] = json!(size);
    }
    if let Some(domains) = args.get("allowed_domains").and_then(Value::as_array)
        && !domains.is_empty()
    {
        tool["filters"] = json!({"allowed_domains": domains});
    }
    if let Some(location) = args.get("user_location").and_then(Value::as_object) {
        let mut user_location = json!({});
        for field in ["city", "region", "country", "timezone"] {
            if let Some(value) = location.get(field).and_then(Value::as_str)
                && !value.is_empty()
            {
                user_location[field] = json!(value);
            }
        }
        if !user_location
            .as_object()
            .is_some_and(|object| object.is_empty())
        {
            tool["user_location"] = user_location;
        }
    }
    Some(tool)
}

/// Builds the round-trip metadata JSON stored on a provider
/// web_search result (Go `webSearchCallToMetadata`,
/// responses_prompt.go:447-460): `{item_id}` plus the action
/// (`type` required; non-empty `query` and non-empty `sources`
/// preserved verbatim) when the completed item carried one.
fn web_search_metadata(item_id: &str, action: &Value) -> String {
    let mut meta = json!({"item_id": item_id});
    if let Some(action_obj) = action.as_object()
        && let Some(action_type) = action_obj.get("type").and_then(Value::as_str)
        && !action_type.is_empty()
    {
        let mut stored = json!({"type": action_type});
        if let Some(query) = action_obj.get("query").and_then(Value::as_str)
            && !query.is_empty()
        {
            stored["query"] = json!(query);
        }
        if let Some(sources) = action_obj.get("sources").and_then(Value::as_array)
            && !sources.is_empty()
        {
            stored["sources"] = json!(sources);
        }
        meta["action"] = stored;
    }
    meta.to_string()
}

/// One tool-result input item (Go `function_call_output` shape).
fn function_call_output(result: &crate::proto::ToolResult) -> Value {
    json!({
        "type": "function_call_output",
        "call_id": result.tool_call_id,
        "output": result.content,
    })
}

/// Accumulates one streaming step's function calls (by item
/// id), terminal-event finish reason, and usage.
#[derive(Default)]
struct ChunkState {
    /// Calls opened by `response.output_item.added` (plus any
    /// delta-first stubs), still accumulating arguments.
    ongoing: Vec<OngoingCall>,
    /// Calls completed by `response.output_item.done`, in
    /// completion order.
    completed: Vec<CompletedCall>,
    /// Provider-executed `web_search_call` items completed by
    /// `response.output_item.done`, in completion order:
    /// `(item id, action value)`.
    web_search: Vec<(String, Value)>,
    /// The terminal event's mapped finish inputs, once a
    /// `response.completed`/`response.incomplete` arrived.
    terminal: Option<Terminal>,
}

struct OngoingCall {
    item_id: Option<String>,
    output_index: Option<i64>,
    call_id: String,
    name: String,
    arguments: String,
}

struct CompletedCall {
    id: String,
    name: String,
    input: String,
}

struct Terminal {
    /// `response.incomplete_details.reason` (empty on a plain
    /// completion).
    reason: String,
    usage: Usage,
}

enum Consume {
    Parts(Vec<ProviderPart>),
    Error(ProviderError),
}

impl ChunkState {
    /// Folds one SSE `data:` payload into parts to emit now
    /// (text deltas; tool calls wait for the finish).
    /// Malformed payloads are skipped silently (Go `continue`).
    fn consume(&mut self, payload: &str) -> Consume {
        let chunk: Value = match serde_json::from_str(payload) {
            Ok(chunk) => chunk,
            Err(_) => return Consume::Parts(Vec::new()),
        };
        let event_type = chunk
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        match event_type {
            "response.output_text.delta" => {
                let mut parts = Vec::new();
                if let Some(delta) = chunk.get("delta").and_then(Value::as_str)
                    && !delta.is_empty()
                {
                    parts.push(ProviderPart::Text(delta.to_string()));
                }
                Consume::Parts(parts)
            }
            "response.function_call_arguments.delta" => {
                self.accumulate_delta(&chunk);
                Consume::Parts(Vec::new())
            }
            "response.output_item.added" => {
                self.register_added(&chunk);
                Consume::Parts(Vec::new())
            }
            "response.output_item.done" => {
                self.complete_call(&chunk);
                Consume::Parts(Vec::new())
            }
            "response.completed" | "response.incomplete" => {
                self.record_terminal(&chunk);
                Consume::Parts(Vec::new())
            }
            "response.failed" => {
                let (message, code) = chunk
                    .get("response")
                    .and_then(|response| response.get("error"))
                    .and_then(Value::as_object)
                    .map_or_else(
                        || (String::new(), String::new()),
                        |error| (error_field(error, "message"), error_field(error, "code")),
                    );
                Consume::Error(stream_failure("response failed", &message, &code))
            }
            "error" => {
                let message = chunk
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let code = chunk
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                Consume::Error(stream_failure("response error", message, code))
            }
            _ => {
                // An untyped {"error":{...}} envelope (some
                // gateways) ends the step as an error part;
                // every other event (created, reasoning,
                // annotations, output_text.done, ...) is
                // skipped, as in Go.
                if event_type.is_empty() && chunk.get("error").is_some_and(|error| !error.is_null())
                {
                    let (message, _error_type) = parse_error_body(payload.as_bytes());
                    let message = if message.is_empty() {
                        payload.trim().to_string()
                    } else {
                        message
                    };
                    return Consume::Error(ProviderError::new(message));
                }
                Consume::Parts(Vec::new())
            }
        }
    }

    /// Registers an opened `function_call` item (Go keys
    /// ongoing calls by output index; deltas key by item id —
    /// both are recorded so either can find the call).
    fn register_added(&mut self, chunk: &Value) {
        let Some(item) = chunk.get("item").and_then(Value::as_object) else {
            return;
        };
        if item.get("type").and_then(Value::as_str) != Some("function_call") {
            return;
        }
        let item_id = item_field(item, "id");
        let item_id = if item_id.is_empty() {
            chunk
                .get("item_id")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        } else {
            Some(item_id)
        };
        let output_index = chunk.get("output_index").and_then(Value::as_i64);
        let call_id = item_field(item, "call_id");
        let name = item_field(item, "name");
        let arguments = item_field(item, "arguments");
        if let Some(ongoing) = self.find_ongoing(item_id.as_deref(), output_index) {
            if !call_id.is_empty() {
                ongoing.call_id = call_id;
            }
            if !name.is_empty() {
                ongoing.name = name;
            }
            if !arguments.is_empty() && ongoing.arguments.is_empty() {
                ongoing.arguments = arguments;
            }
            return;
        }
        self.ongoing.push(OngoingCall {
            item_id,
            output_index,
            call_id,
            name,
            arguments,
        });
    }

    /// Appends one `function_call_arguments` delta fragment to
    /// its call, by `item_id` (creating a stub when the delta
    /// arrives before `output_item.added`).
    fn accumulate_delta(&mut self, chunk: &Value) {
        let Some(delta) = chunk.get("delta").and_then(Value::as_str) else {
            return;
        };
        let item_id = chunk.get("item_id").and_then(Value::as_str);
        let output_index = chunk.get("output_index").and_then(Value::as_i64);
        match self.find_ongoing(item_id, output_index) {
            Some(ongoing) => ongoing.arguments.push_str(delta),
            None => self.ongoing.push(OngoingCall {
                item_id: item_id.map(ToString::to_string),
                output_index,
                call_id: String::new(),
                name: String::new(),
                arguments: delta.to_string(),
            }),
        }
    }

    /// Completes one `function_call` item from
    /// `response.output_item.done`: call id and name from the
    /// item (falling back to the registered call), arguments
    /// from the item's complete string (falling back to the
    /// joined deltas when the item carries none).
    fn complete_call(&mut self, chunk: &Value) {
        let Some(item) = chunk.get("item").and_then(Value::as_object) else {
            return;
        };
        // Provider-executed `web_search_call` items (Go
        // responses.go:594): record id+action for finish-time
        // emission as a call+result pair; they never register
        // as ongoing function calls.
        if item.get("type").and_then(Value::as_str) == Some("web_search_call") {
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .or_else(|| chunk.get("item_id").and_then(Value::as_str))
                .unwrap_or_default()
                .to_string();
            let action = item.get("action").cloned().unwrap_or(Value::Null);
            self.web_search.push((id, action));
            return;
        }
        if item.get("type").and_then(Value::as_str) != Some("function_call") {
            return;
        }
        let item_id = item
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(ToString::to_string)
            .or_else(|| {
                chunk
                    .get("item_id")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            });
        let output_index = chunk.get("output_index").and_then(Value::as_i64);
        let position = self
            .ongoing
            .iter()
            .position(|call| ongoing_matches(call, item_id.as_deref(), output_index));
        let ongoing = position.map(|pos| self.ongoing.remove(pos));
        let item_call_id = item_field(item, "call_id");
        let item_name = item_field(item, "name");
        let item_arguments = item_field(item, "arguments");
        let (fallback_id, fallback_name, fallback_arguments) = match ongoing {
            Some(call) => (call.call_id, call.name, call.arguments),
            None => (String::new(), String::new(), String::new()),
        };
        self.completed.push(CompletedCall {
            id: if item_call_id.is_empty() {
                fallback_id
            } else {
                item_call_id
            },
            name: if item_name.is_empty() {
                fallback_name
            } else {
                item_name
            },
            input: if item_arguments.is_empty() {
                fallback_arguments
            } else {
                item_arguments
            },
        });
    }

    /// Finds the ongoing call for an item id / output index
    /// pair (id wins when both are present).
    fn find_ongoing(
        &mut self,
        item_id: Option<&str>,
        output_index: Option<i64>,
    ) -> Option<&mut OngoingCall> {
        self.ongoing
            .iter_mut()
            .find(|call| ongoing_matches(call, item_id, output_index))
    }

    /// Records a terminal event's finish inputs (the latest
    /// terminal event wins).
    fn record_terminal(&mut self, chunk: &Value) {
        let response = chunk.get("response").and_then(Value::as_object);
        let reason = response
            .and_then(|response| response.get("incomplete_details"))
            .and_then(Value::as_object)
            .map_or_else(String::new, |details| error_field(details, "reason"));
        let usage = map_usage(response.and_then(|response| response.get("usage")));
        self.terminal = Some(Terminal { reason, usage });
    }

    /// The closing parts for a stream that reached EOF: every
    /// completed tool call (completion order), then the
    /// finish with the mapped reason and usage. Without a
    /// terminal event the stream was truncated, which is an
    /// error — `response.completed`/`response.incomplete` is
    /// the only finish source (Go yields an incomplete-stream
    /// error instead).
    fn finish_parts(&self) -> Vec<ProviderPart> {
        let Some(terminal) = &self.terminal else {
            return vec![ProviderPart::Error(ProviderError::new(
                "provider stream ended without finish",
            ))];
        };
        let mut parts = Vec::new();
        // Provider-executed web_search pairs ride before the
        // local function calls unconditionally (text already
        // streamed immediate, calls land here; Go's Generate
        // path likewise defers function calls to the end).
        for (id, action) in &self.web_search {
            parts.push(ProviderPart::ToolCall {
                id: id.clone(),
                name: "web_search".to_string(),
                input: String::new(),
                provider_executed: true,
            });
            parts.push(ProviderPart::ToolResult {
                id: id.clone(),
                name: "web_search".to_string(),
                output: String::new(),
                provider_executed: true,
                metadata: web_search_metadata(id, action),
            });
        }
        for call in &self.completed {
            parts.push(ProviderPart::ToolCall {
                id: call.id.clone(),
                name: call.name.clone(),
                input: call.input.clone(),
                provider_executed: false,
            });
        }
        parts.push(ProviderPart::Finish {
            reason: map_finish_reason(&terminal.reason, !self.completed.is_empty()),
            usage: terminal.usage.clone(),
        });
        parts
    }
}

/// Whether an ongoing call matches an event's item id (when
/// the event carries one) or its output index.
fn ongoing_matches(call: &OngoingCall, item_id: Option<&str>, output_index: Option<i64>) -> bool {
    match item_id {
        Some(item_id) if !item_id.is_empty() => call.item_id.as_deref() == Some(item_id),
        _ => match output_index {
            Some(index) => call.output_index == Some(index),
            None => false,
        },
    }
}

/// Reads a string field off a JSON object (empty when absent
/// or not a string).
fn item_field(object: &Map<String, Value>, name: &str) -> String {
    object
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Alias of [`item_field`] for error/detail objects.
fn error_field(object: &Map<String, Value>, name: &str) -> String {
    item_field(object, name)
}

/// Builds the mid-stream failure error (Go
/// `responsesStreamFailureError`): title from the failure
/// kind, message suffixed with ``(code: ...)`` when a code
/// rides along.
fn stream_failure(title: &str, message: &str, code: &str) -> ProviderError {
    let message = match (message.is_empty(), code.is_empty()) {
        (false, false) => format!("{message} (code: {code})"),
        (false, true) => message.to_string(),
        (true, false) => code.to_string(),
        (true, true) => String::new(),
    };
    ProviderError::http(0, title, message, Vec::new())
}

/// Maps a terminal event's `incomplete_details.reason` onto
/// the supervisor's finish vocabulary, mirroring Go's
/// `mapResponsesFinishReason`: an empty reason ends the turn
/// (or `tool_use` when any function call completed), token
/// exhaustion truncates, content filtering filters, and any
/// other reason passes through as `tool_use` with calls or
/// `other` without.
fn map_finish_reason(reason: &str, has_function_call: bool) -> String {
    match reason {
        "" => {
            if has_function_call {
                "tool_use".to_string()
            } else {
                "end_turn".to_string()
            }
        }
        "max_tokens" | "max_output_tokens" => "max_tokens".to_string(),
        "content_filter" => "content_filter".to_string(),
        _ => {
            if has_function_call {
                "tool_use".to_string()
            } else {
                "other".to_string()
            }
        }
    }
}

/// Maps a Responses `usage` object to supervisor usage (Go
/// `responsesUsage`): cached input tokens are subtracted from
/// the input count, disjoint reasoning tokens (reasoning
/// reported above the output count) fold into output and
/// total, and the total is raw input + output (falling back
/// to the object's `total_tokens` when both counts are zero,
/// since some gateways report only the total).
fn map_usage(usage: Option<&Value>) -> Usage {
    let Some(usage) = usage.and_then(Value::as_object) else {
        return Usage::default();
    };
    let field = |object: &Map<String, Value>, name: &str| {
        object.get(name).and_then(Value::as_i64).unwrap_or(0)
    };
    let nested_field = |parent: &str, name: &str| {
        usage
            .get(parent)
            .and_then(Value::as_object)
            .map_or(0, |object| field(object, name))
    };
    let input_raw = field(usage, "input_tokens");
    let output_raw = field(usage, "output_tokens");
    let cached = nested_field("input_tokens_details", "cached_tokens");
    let reasoning = nested_field("output_tokens_details", "reasoning_tokens");
    let input = (input_raw - cached).max(0);
    let (output, total) = if reasoning > output_raw {
        (output_raw + reasoning, input_raw + output_raw + reasoning)
    } else {
        (output_raw, input_raw + output_raw)
    };
    let total = if total == 0 {
        field(usage, "total_tokens")
    } else {
        total
    };
    Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: total,
        // Cached tokens were subtracted from `input` above; carry
        // them here so the prompt size counts them exactly once
        // (Go responsesUsage `CacheReadTokens`).
        cache_read_tokens: cached,
        cache_creation_tokens: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{TextContent, ToolCall, ToolResult};

    fn consume_parts(state: &mut ChunkState, payload: &str) -> Vec<ProviderPart> {
        match state.consume(payload) {
            Consume::Parts(parts) => parts,
            Consume::Error(err) => panic!("unexpected stream error: {err:?}"),
        }
    }

    #[test]
    fn finish_reason_mapping_matches_go_responses() {
        assert_eq!(map_finish_reason("", false), "end_turn");
        assert_eq!(map_finish_reason("", true), "tool_use");
        assert_eq!(map_finish_reason("max_output_tokens", false), "max_tokens");
        assert_eq!(map_finish_reason("max_output_tokens", true), "max_tokens");
        assert_eq!(map_finish_reason("max_tokens", false), "max_tokens");
        assert_eq!(map_finish_reason("content_filter", false), "content_filter");
        assert_eq!(map_finish_reason("content_filter", true), "content_filter");
        assert_eq!(map_finish_reason("some_new_reason", false), "other");
        assert_eq!(map_finish_reason("some_new_reason", true), "tool_use");
    }

    #[test]
    fn usage_mapping_subtracts_cached_and_folds_disjoint_reasoning() {
        // Go responsesUsage: cached subtracted from input,
        // total = raw input + output (12 + 4 = 16, not 10 + 4).
        let usage = map_usage(Some(&json!({
            "input_tokens": 12,
            "output_tokens": 4,
            "total_tokens": 16,
            "input_tokens_details": {"cached_tokens": 2},
            "output_tokens_details": {"reasoning_tokens": 0},
        })));
        assert_eq!(
            usage,
            Usage {
                input_tokens: 10,
                output_tokens: 4,
                total_tokens: 16,
                // The 2 cached tokens subtracted from input are
                // carried here so context size counts them once.
                cache_read_tokens: 2,
                cache_creation_tokens: 0
            }
        );
        // Reasoning above output only happens in the disjoint
        // shape: fold into output and total.
        let usage = map_usage(Some(&json!({
            "input_tokens": 10,
            "output_tokens": 3,
            "output_tokens_details": {"reasoning_tokens": 5},
        })));
        assert_eq!(
            usage,
            Usage {
                input_tokens: 10,
                output_tokens: 8,
                total_tokens: 18,
                cache_read_tokens: 0,
                cache_creation_tokens: 0
            }
        );
        // Total-only reports fall back to the total_tokens field.
        let usage = map_usage(Some(&json!({"total_tokens": 42})));
        assert_eq!(usage.total_tokens, 42);
        assert_eq!(map_usage(None), Usage::default());
    }

    #[test]
    fn function_call_deltas_join_by_item_id_and_done_completes() {
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_9","name":"get_weather"}}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"{\"city\":"}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":0,"delta":"\"Paris\"}"}"#,
        );
        // The done item carries the complete arguments string.
        consume_parts(
            &mut state,
            r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_9","name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":9,"output_tokens":5}}}"#,
        );
        assert_eq!(
            state.finish_parts(),
            vec![
                ProviderPart::ToolCall {
                    id: "call_9".to_string(),
                    name: "get_weather".to_string(),
                    input: "{\"city\":\"Paris\"}".to_string(),
                    provider_executed: false,
                },
                ProviderPart::Finish {
                    reason: "tool_use".to_string(),
                    usage: Usage {
                        input_tokens: 9,
                        output_tokens: 5,
                        total_tokens: 14,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0
                    },
                },
            ]
        );
    }

    #[test]
    fn done_without_arguments_falls_back_to_joined_deltas() {
        // Delta-first (no added event): the stub accumulates,
        // and a done item with empty arguments uses the join.
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_2","delta":"{\"x\":"}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_2","delta":"1}"}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.output_item.done","item":{"type":"function_call","id":"fc_2","call_id":"call_2","name":"do","arguments":""}}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"response.completed","response":{"status":"completed"}}"#,
        );
        let parts = state.finish_parts();
        assert_eq!(
            parts[0],
            ProviderPart::ToolCall {
                id: "call_2".to_string(),
                name: "do".to_string(),
                input: "{\"x\":1}".to_string(),
                provider_executed: false,
            }
        );
        assert_eq!(parts[1], ProviderPart::finish("tool_use"));
    }

    #[test]
    fn eof_without_terminal_event_is_an_error_not_a_finish() {
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"type":"response.output_text.delta","item_id":"m1","delta":"hi"}"#,
        );
        assert_eq!(
            state.finish_parts(),
            vec![ProviderPart::Error(ProviderError::new(
                "provider stream ended without finish"
            ))]
        );
    }

    #[test]
    fn failed_and_error_events_carry_code_suffixed_messages() {
        let mut state = ChunkState::default();
        match state.consume(
            r#"{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"boom"}}}"#,
        ) {
            Consume::Error(err) => {
                assert_eq!(err.title, "response failed");
                assert_eq!(err.message, "boom (code: server_error)");
            }
            Consume::Parts(parts) => panic!("failed must error, got {parts:?}"),
        }
        let mut state = ChunkState::default();
        match state.consume(r#"{"type":"error","code":"server_error","message":"boom"}"#) {
            Consume::Error(err) => {
                assert_eq!(err.title, "response error");
                assert_eq!(err.message, "boom (code: server_error)");
            }
            Consume::Parts(parts) => panic!("error event must error, got {parts:?}"),
        }
    }

    #[test]
    fn build_input_maps_roles_calls_results_and_prompt() {
        let transcript = vec![
            Message {
                role: "user".to_string(),
                parts: vec![ContentPart::Text(TextContent {
                    text: "q".to_string(),
                    hidden: false,
                })],
                ..Default::default()
            },
            Message {
                role: "assistant".to_string(),
                parts: vec![
                    ContentPart::Text(TextContent {
                        text: "working".to_string(),
                        hidden: false,
                    }),
                    ContentPart::ToolCall(ToolCall {
                        id: "c1".to_string(),
                        name: "shell".to_string(),
                        input: "{\"command\":\"ls\"}".to_string(),
                        ..Default::default()
                    }),
                ],
                ..Default::default()
            },
            Message {
                role: "tool".to_string(),
                parts: vec![ContentPart::ToolResult(ToolResult {
                    tool_call_id: "c1".to_string(),
                    content: "ran".to_string(),
                    ..Default::default()
                })],
                ..Default::default()
            },
            Message {
                role: "system".to_string(),
                parts: vec![ContentPart::Text(TextContent {
                    text: "sys".to_string(),
                    hidden: false,
                })],
                ..Default::default()
            },
        ];
        assert_eq!(
            build_input(&transcript, "next"),
            vec![
                json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "q"}]}),
                json!({"type": "message", "role": "assistant", "content": "working"}),
                json!({"type": "function_call", "call_id": "c1", "name": "shell", "arguments": "{\"command\":\"ls\"}"}),
                json!({"type": "function_call_output", "call_id": "c1", "output": "ran"}),
                json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "next"}]}),
            ]
        );
    }
}
