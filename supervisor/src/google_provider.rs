//! Google AI Studio (`generativelanguage`) streaming provider over
//! [`crate::transport::Transport`]: POSTs
//! `{base_url}/v1beta/models/{model}:streamGenerateContent?alt=sse`
//! with `x-goog-api-key` auth, maps the persisted transcript into
//! `generateContent` contents (user/model turns, `functionCall`
//! parts for assistant calls, `functionResponse` parts for tool
//! results), and decodes the SSE chunk stream into
//! [`ProviderPart`]s (text deltas verbatim per chunk, thought
//! parts skipped, function calls accumulated and emitted just
//! before the finish part).
//!
//! A port of Go's `internal/agent/liteprovider/google` request
//! build (`request.go`) and stream parse (`stream.go`/`response.go`),
//! narrowed to the AI Studio API-key path and the supervisor
//! contract: Vertex (OAuth2) is deferred at resolution, and a
//! stream that ends without a `finishReason` simply ends — the
//! supervisor's EOF rule turns that into the run error, never a
//! synthesized finish.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::proto::{ContentPart, Message};
use crate::provider::{
    Provider, ProviderCtx, ProviderError, ProviderPart, ProviderRequest, ProviderStream, Usage,
};
use crate::transport::{TimeoutBudgets, Transport, parse_error_body};
use crate::workspace::new_uuid;

/// Google AI Studio streaming client.
pub struct GoogleProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    /// `generationConfig.maxOutputTokens` when the selected model
    /// carries one; zero omits `generationConfig` entirely (Go
    /// `omitempty` on the wire field).
    pub max_tokens: i64,
    /// Per-request idle timeout for the transport watchdog;
    /// `None` disables it. Constructors default to the 120s Go
    /// default; resolution from the config snapshot overrides.
    pub request_timeout: Option<Duration>,
    /// Validated reasoning effort for this run (resolution in
    /// `crate::provider`); drives `generationConfig.thinkingConfig`
    /// when set.
    pub effort: Option<String>,
}

impl GoogleProvider {
    /// Builds a provider on the shared process transport.
    pub fn new(base_url: String, api_key: String, model: String) -> Self {
        GoogleProvider {
            transport: Transport::shared(),
            base_url,
            api_key,
            model,
            max_tokens: 0,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
        }
    }

    /// Builds a provider over an explicit transport (tests, custom
    /// clients).
    pub fn with_transport(
        transport: Arc<Transport>,
        base_url: String,
        api_key: String,
        model: String,
    ) -> Self {
        GoogleProvider {
            transport,
            base_url,
            api_key,
            model,
            max_tokens: 0,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
        }
    }

    /// Sets the validated reasoning effort driving
    /// `generationConfig.thinkingConfig` (`None` omits it).
    pub fn with_effort(mut self, effort: Option<String>) -> Self {
        self.effort = effort;
        self
    }

    /// Sets `generationConfig.maxOutputTokens` (zero omits it).
    pub fn with_max_tokens(mut self, max_tokens: i64) -> Self {
        self.max_tokens = max_tokens;
        self
    }

    /// Overrides the per-request timeout (`None` disables the
    /// transport watchdog; see [`TimeoutBudgets::from_timeout`]).
    pub fn with_request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }
}

/// Builds a provider on the shared process transport (see
/// [`GoogleProvider::new`]).
pub fn new(base_url: String, api_key: String, model: String) -> GoogleProvider {
    GoogleProvider::new(base_url, api_key, model)
}

impl Provider for GoogleProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = format!(
            "{}/v1beta/models/{}:streamGenerateContent?alt=sse",
            self.base_url.trim_end_matches('/'),
            self.model
        );
        let mut headers: Vec<(String, String)> = Vec::new();
        if !self.api_key.is_empty() {
            headers.push(("x-goog-api-key".to_string(), self.api_key.clone()));
        }
        let mut body = json!({
            "contents": build_contents(&req.messages, &req.prompt),
        });
        if self.max_tokens > 0 {
            body["generationConfig"] = json!({"maxOutputTokens": self.max_tokens});
        }
        // Go `applyGoogleOptions` (`internal/agent/provider_google.go`):
        // `gemini-2*` models get the fixed `thinkingBudget` of 2000
        // (the effort value itself is ignored); every other model
        // gets `thinkingLevel` carrying the effort verbatim, and the
        // liteprovider wire build passes both through unchecked
        // (`liteprovider/google/request.go`), the two being mutually
        // exclusive. Both branches set `includeThoughts`.
        if let Some(effort) = &self.effort {
            let thinking_config = if self.model.starts_with("gemini-2") {
                json!({"thinkingBudget": 2000, "includeThoughts": true})
            } else {
                json!({"thinkingLevel": effort, "includeThoughts": true})
            };
            match body.get_mut("generationConfig") {
                Some(config) => config["thinkingConfig"] = thinking_config,
                None => body["generationConfig"] = json!({"thinkingConfig": thinking_config}),
            }
        }
        if !req.tools.is_empty() {
            body["tools"] = build_tools(&req.tools);
        }
        let budgets = TimeoutBudgets::from_timeout(self.request_timeout);
        Box::pin(async move {
            let mut sse = transport
                .post_sse(url, headers, body, &token, budgets)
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
                // EOF: emit the accumulated tool calls and the
                // finish when a finishReason arrived; without one
                // the stream simply ends and the supervisor's EOF
                // rule reports the truncation upstream.
                for part in state.finish_parts() {
                    yield part;
                }
            });
            Ok(stream)
        })
    }
}

/// Builds the wire `contents`: transcript turns as user/model
/// contents (text parts verbatim), assistant tool calls as
/// `functionCall` parts (args parsed from the call's JSON input;
/// a call whose input is not a JSON object is skipped, as in Go),
/// tool results as `functionResponse` parts grouped into one
/// user turn, followed by the current prompt as a final user
/// turn when non-empty (see the OpenAI builder for the step
/// shape). System-role messages are skipped: the supervisor
/// folds the system prompt into the effective prompt already.
fn build_contents(transcript: &[Message], prompt: &str) -> Vec<Value> {
    // Go resolves a result's tool name by looking the call up
    // across the prompt; the persisted result usually carries
    // the name already, this map is the fallback.
    let mut tool_names: HashMap<&str, &str> = HashMap::new();
    for message in transcript {
        for part in &message.parts {
            if let ContentPart::ToolCall(call) = part {
                tool_names.insert(call.id.as_str(), call.name.as_str());
            }
        }
    }

    let mut contents: Vec<Value> = Vec::new();
    let mut pending_responses: Vec<Value> = Vec::new();
    for message in transcript {
        let mut text = String::new();
        let mut calls: Vec<&crate::proto::ToolCall> = Vec::new();
        let mut results: Vec<&crate::proto::ToolResult> = Vec::new();
        let mut reports: Vec<String> = Vec::new();
        let mut reasoning_sig: Option<String> = None;
        for part in &message.parts {
            match part {
                ContentPart::Text(text_part) => text.push_str(&text_part.text),
                ContentPart::ToolCall(call) => calls.push(call),
                ContentPart::ToolResult(result) => results.push(result),
                // Go `request.go`: a reasoning part's signature
                // metadata rides on the next text/functionCall part
                // (consumed once). The carried text itself is not
                // sent as a content part.
                ContentPart::Reasoning(reasoning) if !reasoning.signature.is_empty() => {
                    reasoning_sig = Some(reasoning.signature.clone());
                }
                // Go `ToAIMessage` (User): reports render into the
                // text as tagged blocks after the message text.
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
                    pending_responses.push(function_response_part(result, &tool_names));
                }
            }
            "user" => {
                flush_function_responses(&mut contents, &mut pending_responses);
                if !results.is_empty() {
                    for result in results {
                        pending_responses.push(function_response_part(result, &tool_names));
                    }
                } else if !text.is_empty() {
                    contents.push(json!({
                        "role": "user",
                        "parts": [{"text": text}],
                    }));
                }
            }
            "assistant" => {
                flush_function_responses(&mut contents, &mut pending_responses);
                let mut parts: Vec<Value> = Vec::new();
                let mut pending_sig = reasoning_sig.take();
                if !text.is_empty() {
                    let mut wire_text = json!({"text": text});
                    if let Some(sig) = pending_sig.take() {
                        wire_text["thoughtSignature"] = json!(sig);
                    }
                    parts.push(wire_text);
                }
                for call in calls {
                    if let Some(mut part) = function_call_part(call) {
                        if let Some(sig) = pending_sig.take() {
                            part["thoughtSignature"] = json!(sig);
                        }
                        parts.push(part);
                    }
                }
                if !parts.is_empty() {
                    contents.push(json!({"role": "model", "parts": parts}));
                }
                for result in results {
                    pending_responses.push(function_response_part(result, &tool_names));
                }
            }
            _ => {}
        }
    }
    flush_function_responses(&mut contents, &mut pending_responses);
    if !prompt.is_empty() {
        contents.push(json!({
            "role": "user",
            "parts": [{"text": prompt}],
        }));
    }
    contents
}

/// Emits accumulated function responses as one user turn.
fn flush_function_responses(contents: &mut Vec<Value>, pending: &mut Vec<Value>) {
    if !pending.is_empty() {
        let parts = std::mem::take(pending);
        contents.push(json!({"role": "user", "parts": parts}));
    }
}

/// One assistant `functionCall` part. Returns `None` when the
/// persisted input is not a JSON object (Go skips such calls).
fn function_call_part(call: &crate::proto::ToolCall) -> Option<Value> {
    let args = serde_json::from_str::<Value>(&call.input)
        .ok()
        .filter(Value::is_object)?;
    let mut function_call = Map::new();
    if !call.id.is_empty() {
        function_call.insert("id".to_string(), json!(call.id));
    }
    if !call.name.is_empty() {
        function_call.insert("name".to_string(), json!(call.name));
    }
    function_call.insert("args".to_string(), args);
    Some(json!({"functionCall": function_call}))
}

/// One tool-result `functionResponse` part: the content rides as
/// `response.result` for both text and error outputs (Go maps
/// both to the same wire shape).
fn function_response_part(
    result: &crate::proto::ToolResult,
    tool_names: &HashMap<&str, &str>,
) -> Value {
    let name = if !result.name.is_empty() {
        result.name.clone()
    } else {
        tool_names
            .get(result.tool_call_id.as_str())
            .map_or_else(String::new, |name| (*name).to_string())
    };
    let mut function_response = Map::new();
    if !result.tool_call_id.is_empty() {
        function_response.insert("id".to_string(), json!(result.tool_call_id));
    }
    if !name.is_empty() {
        function_response.insert("name".to_string(), json!(name));
    }
    function_response.insert("response".to_string(), json!({"result": result.content}));
    json!({"functionResponse": function_response})
}

/// Builds the wire `tools`: one entry whose
/// `functionDeclarations` carry each offered tool with its
/// input schema converted to Google's schema shape.
fn build_tools(tools: &[crate::provider::ToolDef]) -> Value {
    let declarations: Vec<Value> = tools
        .iter()
        .map(|tool| {
            let mut declaration = Map::new();
            declaration.insert("name".to_string(), json!(tool.name));
            if !tool.description.is_empty() {
                declaration.insert("description".to_string(), json!(tool.description));
            }
            declaration.insert(
                "parameters".to_string(),
                tool_parameters(&tool.input_schema),
            );
            json!(declaration)
        })
        .collect();
    json!([{"functionDeclarations": declarations}])
}

/// Converts one tool's JSON input schema to Google's
/// `parameters` schema: always `OBJECT`, with converted
/// `properties` and the `required` list when present (Go
/// `toGoogleTools`).
fn tool_parameters(input_schema: &Value) -> Value {
    let mut parameters = Map::new();
    parameters.insert("type".to_string(), json!("OBJECT"));
    if let Some(properties) = input_schema.get("properties").and_then(Value::as_object)
        && !properties.is_empty()
    {
        let converted: Map<String, Value> = properties
            .iter()
            .map(|(name, param)| (name.clone(), convert_schema(param)))
            .collect();
        parameters.insert("properties".to_string(), Value::Object(converted));
    }
    if let Some(required) = input_schema.get("required").and_then(Value::as_array) {
        let names: Vec<Value> = required
            .iter()
            .filter_map(|name| name.as_str().map(|name| json!(name)))
            .collect();
        if !names.is_empty() {
            parameters.insert("required".to_string(), json!(names));
        }
    }
    json!(parameters)
}

/// Converts one JSON-schema property to Google's schema shape
/// (Go `convertToSchema`): `STRING` by default, the description
/// passes through, and array items / object properties recurse.
fn convert_schema(param: &Value) -> Value {
    let mut schema = Map::new();
    schema.insert("type".to_string(), json!("STRING"));
    let Some(param) = param.as_object() else {
        return json!(schema);
    };
    if let Some(description) = param
        .get("description")
        .and_then(Value::as_str)
        .filter(|description| !description.is_empty())
    {
        schema.insert("description".to_string(), json!(description));
    }
    let Some(type_name) = param.get("type").and_then(Value::as_str) else {
        return json!(schema);
    };
    schema.insert("type".to_string(), json!(map_json_type(type_name)));
    match type_name {
        "array" => {
            if let Some(items) = param.get("items").filter(|items| items.is_object()) {
                schema.insert("items".to_string(), convert_schema(items));
            }
        }
        "object" => {
            if let Some(properties) = param.get("properties").and_then(Value::as_object)
                && !properties.is_empty()
            {
                let converted: Map<String, Value> = properties
                    .iter()
                    .map(|(name, param)| (name.clone(), convert_schema(param)))
                    .collect();
                schema.insert("properties".to_string(), Value::Object(converted));
            }
        }
        _ => {}
    }
    json!(schema)
}

/// Maps a JSON-schema type name to Google's schema type spelling
/// (Go `mapJSONTypeToGoogle`); unknown types fall back to
/// `STRING`.
fn map_json_type(json_type: &str) -> &'static str {
    match json_type {
        "string" => "STRING",
        "number" => "NUMBER",
        "integer" => "INTEGER",
        "boolean" => "BOOLEAN",
        "array" => "ARRAY",
        "object" => "OBJECT",
        _ => "STRING",
    }
}

/// Accumulates one streaming step's function calls, finish
/// reason, and usage.
#[derive(Default)]
struct ChunkState {
    /// Complete function calls in encounter order: Google sends
    /// each `functionCall` as one whole part per chunk, so
    /// accumulation is collection, not fragment joining.
    tool_calls: Vec<AccumulatedCall>,
    /// Latest non-empty `candidates[0].finishReason`.
    finish_reason: Option<String>,
    usage: Usage,
}

struct AccumulatedCall {
    id: String,
    name: String,
    input: String,
}

enum Consume {
    Parts(Vec<ProviderPart>),
    Error(ProviderError),
}

impl ChunkState {
    /// Folds one SSE `data:` payload into parts to emit now
    /// (text deltas; function calls wait for the finish).
    /// Malformed payloads are skipped silently (Go `continue`).
    fn consume(&mut self, payload: &str) -> Consume {
        let chunk: Value = match serde_json::from_str(payload) {
            Ok(chunk) => chunk,
            Err(_) => return Consume::Parts(Vec::new()),
        };
        // A mid-stream {"error":{...}} chunk ends the step as an
        // error part (status 0: no HTTP response carried it).
        if chunk.get("error").is_some_and(|error| !error.is_null()) {
            let (message, _error_type) = parse_error_body(payload.as_bytes());
            let message = if message.is_empty() {
                payload.trim().to_string()
            } else {
                message
            };
            return Consume::Error(ProviderError::new(message));
        }
        // usageMetadata is cumulative, so the latest chunk with a
        // non-zero total holds the final totals (Go gates on
        // TotalTokenCount != 0).
        if let Some(usage) = chunk.get("usageMetadata").and_then(Value::as_object)
            && usage
                .get("totalTokenCount")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                != 0
        {
            self.usage = map_usage(usage);
        }
        let mut parts = Vec::new();
        let Some(candidate) = chunk
            .get("candidates")
            .and_then(Value::as_array)
            .and_then(|candidates| candidates.first())
        else {
            return Consume::Parts(parts);
        };
        if let Some(reason) = candidate
            .get("finishReason")
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
        {
            self.finish_reason = Some(reason.to_string());
        }
        let Some(part_list) = candidate
            .get("content")
            .and_then(|content| content.get("parts"))
            .and_then(Value::as_array)
        else {
            return Consume::Parts(parts);
        };
        for part in part_list {
            let thought = part.get("thought").and_then(Value::as_bool) == Some(true);
            // Thought signatures are carried verbatim (raw base64 as
            // sent) and replayed on the following text/functionCall
            // part in later requests (`request.go` encode/decode is
            // the identity for canonical StdEncoding input).
            let signature = part
                .get("thoughtSignature")
                .and_then(Value::as_str)
                .filter(|sig| !sig.is_empty())
                .map(ToString::to_string);
            if thought {
                let text = part.get("text").and_then(Value::as_str).unwrap_or("");
                if !text.is_empty() || signature.is_some() {
                    parts.push(ProviderPart::Reasoning {
                        text: text.to_string(),
                        signature,
                    });
                }
                continue;
            }
            // A signature on a non-thought part closes the preceding
            // reasoning block (Go `ReasoningEnd` metadata): emit it
            // as a signature-only reasoning part first so the merge
            // in the supervisor attaches it to the open block.
            if signature.is_some() {
                parts.push(ProviderPart::Reasoning {
                    text: String::new(),
                    signature,
                });
            }
            if let Some(text) = part.get("text").and_then(Value::as_str)
                && !text.is_empty()
            {
                parts.push(ProviderPart::Text(text.to_string()));
            } else if let Some(function_call) = part
                .get("functionCall")
                .and_then(Value::as_object)
                .filter(|call| !call.is_empty())
            {
                self.accumulate(function_call);
            }
            // Unknown part types are skipped.
        }
        Consume::Parts(parts)
    }

    /// Accumulates one complete `functionCall` part. The id
    /// falls back to a generated uuid when the part carries none
    /// (Go `cmp.Or(id, toolCallIDFunc())`).
    fn accumulate(&mut self, function_call: &Map<String, Value>) {
        let id = function_call
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .map_or_else(new_uuid, ToString::to_string);
        let name = function_call
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let args = function_call
            .get("args")
            .cloned()
            .unwrap_or_else(|| json!({}));
        self.tool_calls.push(AccumulatedCall {
            id,
            name,
            input: args.to_string(),
        });
    }

    /// The closing parts for a stream that reached EOF: every
    /// accumulated function call (encounter order), then the
    /// finish with the mapped reason and usage. With no
    /// `finishReason` anywhere this is empty — the stream was
    /// truncated and simply ends; the supervisor's EOF rule
    /// turns that into the run error upstream. Any function
    /// call present forces the `tool_use` finish (Go's
    /// `FinishReasonToolCalls` override), whatever the raw
    /// reason was.
    fn finish_parts(&self) -> Vec<ProviderPart> {
        let Some(raw_reason) = self.finish_reason.as_deref() else {
            return Vec::new();
        };
        let mut parts = Vec::new();
        for call in &self.tool_calls {
            parts.push(ProviderPart::ToolCall {
                id: call.id.clone(),
                name: call.name.clone(),
                input: call.input.clone(),
            });
        }
        let reason = if self.tool_calls.is_empty() {
            map_finish_reason(raw_reason)
        } else {
            "tool_use".to_string()
        };
        parts.push(ProviderPart::Finish {
            reason,
            usage: self.usage.clone(),
        });
        parts
    }
}

/// Maps a Google `usageMetadata` object to supervisor usage
/// (Go `mapUsage`, AI Studio branch): output tokens include
/// thoughts when the totals report them disjointly
/// (`prompt + candidates + thoughts == total`); when the
/// candidates count already folds thoughts in
/// (`prompt + candidates == total`), or the metadata is
/// partial, AI Studio's inclusive reading stands.
fn map_usage(usage: &Map<String, Value>) -> Usage {
    let field = |name: &str| usage.get(name).and_then(Value::as_i64).unwrap_or(0);
    let prompt = field("promptTokenCount");
    let mut output = field("candidatesTokenCount");
    let reasoning = field("thoughtsTokenCount");
    let total = field("totalTokenCount");
    if reasoning > 0 {
        let prompt_sum = prompt + field("toolUsePromptTokenCount");
        if prompt_sum + output != total && prompt_sum + output + reasoning == total {
            output += reasoning;
        }
    }
    Usage {
        input_tokens: prompt,
        output_tokens: output,
        total_tokens: total,
        // Go mapUsage carries `cachedContentTokenCount` as
        // CacheReadTokens alongside PromptTokenCount as input;
        // context size sums both (see `context_tokens`).
        cache_read_tokens: field("cachedContentTokenCount"),
        cache_creation_tokens: 0,
    }
}

/// Maps a Google `finishReason` onto the supervisor's finish
/// vocabulary, mirroring Go's `mapFinishReason` groups with the
/// spellings the supervisor's own finish mapping handles:
/// `STOP` ends the turn, `MAX_TOKENS` truncates, the safety
/// group becomes `content_filter`, the recitation group
/// becomes `error`, `OTHER` stays `other` (the supervisor maps
/// both `error` and `other` to its banner/error finish), and
/// anything unrecognized collapses to `unknown` as in Go.
/// Verbatim uppercase reasons would bypass that mapping
/// entirely (persisted as-is, no banner, success outcome), so
/// they must never reach the supervisor unmapped.
fn map_finish_reason(reason: &str) -> String {
    match reason {
        "STOP" => "end_turn".to_string(),
        "MAX_TOKENS" => "max_tokens".to_string(),
        "SAFETY" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII" | "IMAGE_SAFETY" => {
            "content_filter".to_string()
        }
        "RECITATION" | "LANGUAGE" | "MALFORMED_FUNCTION_CALL" => "error".to_string(),
        "OTHER" => "other".to_string(),
        _ => "unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::TextContent;

    fn consume_parts(state: &mut ChunkState, payload: &str) -> Vec<ProviderPart> {
        match state.consume(payload) {
            Consume::Parts(parts) => parts,
            Consume::Error(err) => panic!("unexpected stream error: {err:?}"),
        }
    }

    #[test]
    fn finish_reason_mapping_matches_the_supervisor_contract() {
        assert_eq!(map_finish_reason("STOP"), "end_turn");
        assert_eq!(map_finish_reason("MAX_TOKENS"), "max_tokens");
        // Go safety group -> content_filter (supervisor arm).
        for reason in [
            "SAFETY",
            "BLOCKLIST",
            "PROHIBITED_CONTENT",
            "SPII",
            "IMAGE_SAFETY",
        ] {
            assert_eq!(map_finish_reason(reason), "content_filter", "{reason}");
        }
        // Go recitation group -> error (supervisor banner arm).
        for reason in ["RECITATION", "LANGUAGE", "MALFORMED_FUNCTION_CALL"] {
            assert_eq!(map_finish_reason(reason), "error", "{reason}");
        }
        // Uppercase OTHER must land on the supervisor's
        // error/other banner arm, not pass through verbatim.
        assert_eq!(map_finish_reason("OTHER"), "other");
        assert_eq!(map_finish_reason("weird_new_reason"), "unknown");
    }

    #[test]
    fn function_call_forces_tool_use_even_over_safety() {
        // Go (`stream.go`): any accumulated tool call overrides
        // the mapped finish reason unconditionally — safety
        // included — so tool dispatch still happens.
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"candidates":[{"content":{"parts":[{"functionCall":{"id":"c1","name":"do","args":{}}}]},"finishReason":"SAFETY"}]}"#,
        );
        let parts = state.finish_parts();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1], ProviderPart::finish("tool_use"));
    }

    #[test]
    fn usage_mapping_folds_disjoint_thoughts_like_go() {
        // Thoughts folded into candidates (10 + 5 == 15): output
        // stands as reported.
        let folded = map_usage(
            &json!({
                "promptTokenCount": 10,
                "candidatesTokenCount": 5,
                "thoughtsTokenCount": 3,
                "cachedContentTokenCount": 4,
                "totalTokenCount": 15,
            })
            .as_object()
            .expect("object")
            .clone(),
        );
        assert_eq!(
            folded,
            Usage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                // Go mapUsage: cached content rides as cache-read
                // alongside the prompt count as input.
                cache_read_tokens: 4,
                cache_creation_tokens: 0
            }
        );
        // Thoughts disjoint (10 + 5 + 3 == 18): folded into output.
        let disjoint = map_usage(
            &json!({
                "promptTokenCount": 10,
                "candidatesTokenCount": 5,
                "thoughtsTokenCount": 3,
                "totalTokenCount": 18,
            })
            .as_object()
            .expect("object")
            .clone(),
        );
        assert_eq!(
            disjoint,
            Usage {
                input_tokens: 10,
                output_tokens: 8,
                total_tokens: 18,
                cache_read_tokens: 0,
                cache_creation_tokens: 0
            }
        );
        // No thoughts reported: plain passthrough.
        let plain = map_usage(
            &json!({
                "promptTokenCount": 10,
                "candidatesTokenCount": 5,
                "totalTokenCount": 15,
            })
            .as_object()
            .expect("object")
            .clone(),
        );
        assert_eq!(plain.output_tokens, 5);
    }

    #[test]
    fn usage_with_zero_total_does_not_overwrite_earlier_totals() {
        // Go only adopts usageMetadata when TotalTokenCount != 0.
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"totalTokenCount":15}}"#,
        );
        consume_parts(
            &mut state,
            r#"{"usageMetadata":{"promptTokenCount":99,"candidatesTokenCount":99,"totalTokenCount":0},"candidates":[{"finishReason":"STOP"}]}"#,
        );
        assert_eq!(
            state.finish_parts(),
            vec![ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 5,
                    total_tokens: 15,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            }]
        );
    }

    #[test]
    fn function_call_without_id_gets_a_generated_one_and_forces_tool_use() {
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"do","args":{"x":1}}}]},"finishReason":"MAX_TOKENS"}]}"#,
        );
        let parts = state.finish_parts();
        assert_eq!(parts.len(), 2);
        let ProviderPart::ToolCall { id, name, input } = &parts[0] else {
            panic!("expected tool call, got: {:?}", parts[0]);
        };
        assert!(!id.is_empty(), "missing id must be generated");
        assert_eq!(name, "do");
        assert_eq!(input, "{\"x\":1}");
        // Any function call forces tool_use, even over MAX_TOKENS.
        assert_eq!(parts[1], ProviderPart::finish("tool_use"));
    }

    #[test]
    fn eof_without_finish_reason_emits_no_finish_even_with_tool_calls() {
        // The truncated-stream rule: no finishReason, no Finish
        // (and no tool-call flush); the supervisor EOF rule owns
        // the error.
        let mut state = ChunkState::default();
        consume_parts(
            &mut state,
            r#"{"candidates":[{"content":{"parts":[{"text":"Hel"},{"functionCall":{"id":"c1","name":"do","args":{}}}]}}]}"#,
        );
        assert!(state.finish_parts().is_empty());
    }

    #[test]
    fn thought_parts_become_reasoning_and_malformed_payloads_ignored() {
        let mut state = ChunkState::default();
        assert_eq!(
            consume_parts(
                &mut state,
                r#"{"candidates":[{"content":{"parts":[{"text":"thinking","thought":true}]}}]}"#,
            ),
            vec![ProviderPart::Reasoning {
                text: "thinking".to_string(),
                signature: None,
            }]
        );
        // Signature rides on the following non-thought text part:
        // a signature-only reasoning part is emitted before it.
        assert_eq!(
            consume_parts(
                &mut state,
                r#"{"candidates":[{"content":{"parts":[{"text":"hi","thoughtSignature":"c2ln"}]}}]}"#,
            ),
            vec![
                ProviderPart::Reasoning {
                    text: String::new(),
                    signature: Some("c2ln".to_string()),
                },
                ProviderPart::Text("hi".to_string()),
            ]
        );
        assert!(consume_parts(&mut state, "not json").is_empty());
        assert!(consume_parts(&mut state, "[DONE]").is_empty());
    }

    #[test]
    fn build_contents_replays_thought_signature_on_next_part() {
        let transcript = vec![
            Message {
                role: "assistant".to_string(),
                parts: vec![
                    ContentPart::Reasoning(crate::proto::ReasoningContent {
                        thinking: "plan".to_string(),
                        signature: "c2ln".to_string(),
                        ..Default::default()
                    }),
                    ContentPart::Text(TextContent {
                        text: "hi".to_string(),
                        hidden: false,
                    }),
                ],
                ..Default::default()
            },
            Message {
                role: "assistant".to_string(),
                parts: vec![
                    ContentPart::Reasoning(crate::proto::ReasoningContent {
                        thinking: "more".to_string(),
                        signature: "c2lnMg==".to_string(),
                        ..Default::default()
                    }),
                    ContentPart::ToolCall(crate::proto::ToolCall {
                        id: "c1".to_string(),
                        name: "shell".to_string(),
                        input: "{\"command\":\"ls\"}".to_string(),
                        ..Default::default()
                    }),
                ],
                ..Default::default()
            },
        ];
        assert_eq!(
            build_contents(&transcript, ""),
            vec![
                json!({"role": "model", "parts": [
                    {"text": "hi", "thoughtSignature": "c2ln"},
                ]}),
                json!({"role": "model", "parts": [
                    {"functionCall": {"id": "c1", "name": "shell", "args": {"command": "ls"}}, "thoughtSignature": "c2lnMg=="},
                ]}),
            ]
        );
    }

    #[test]
    fn build_contents_maps_roles_calls_results_and_prompt() {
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
                    ContentPart::ToolCall(crate::proto::ToolCall {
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
                parts: vec![ContentPart::ToolResult(crate::proto::ToolResult {
                    tool_call_id: "c1".to_string(),
                    name: String::new(),
                    content: "ran".to_string(),
                    ..Default::default()
                })],
                ..Default::default()
            },
        ];
        assert_eq!(
            build_contents(&transcript, "next"),
            vec![
                json!({"role": "user", "parts": [{"text": "q"}]}),
                json!({"role": "model", "parts": [
                    {"text": "working"},
                    {"functionCall": {"id": "c1", "name": "shell", "args": {"command": "ls"}}},
                ]}),
                // The empty persisted name resolves via the call lookup.
                json!({"role": "user", "parts": [{"functionResponse": {
                    "id": "c1",
                    "name": "shell",
                    "response": {"result": "ran"},
                }}]}),
                json!({"role": "user", "parts": [{"text": "next"}]}),
            ]
        );
    }
}
