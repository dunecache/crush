//! Anthropic Messages streaming provider over
//! [`crate::transport::Transport`]: POSTs `{base_url}/v1/messages`
//! with `stream: true`, maps the persisted transcript's text turns
//! plus the current prompt into `messages`, and decodes the SSE
//! event stream into [`ProviderPart`]s (text deltas verbatim per
//! event; tool calls accumulated per content block and emitted
//! when that block completes, before the finish part).
//!
//! A port of the event handling in Go's
//! `internal/agent/liteprovider/anthropic/stream.go`, narrowed to
//! the P2 contract: thinking blocks carry deltas only, unknown
//! events and delta types are skipped silently, and a stream that
//! ends without `message_stop` simply ends (the supervisor's EOF
//! rule turns that into a failure). The finish part is emitted on
//! `message_stop` — `message_delta` only records the stop reason
//! and usage — and tool blocks still open at that point are
//! flushed first, as in Go. Provider-defined `web_search` server
//! tools follow Go fantasy's Anthropic mapping (the liteprovider
//! `stream.go` port handles `server_tool_use` and drops the
//! result block; fantasy decodes both): a supplied def advertises
//! the `web_search_20250305` server tool, `server_tool_use` blocks
//! decode to provider-executed tool calls, and
//! `web_search_tool_result` blocks decode to provider-executed
//! tool results carrying `WebSearchResultMetadata` JSON.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::google_provider::{VertexCredentials, VertexMode, vertex_access_token};
use crate::proto::{ContentPart, Message};
use crate::provider::{
    Provider, ProviderCtx, ProviderDefinedToolDef, ProviderError, ProviderPart, ProviderRequest,
    ProviderStream, Usage,
};
use crate::transport::{TimeoutBudgets, Transport};

/// How the API key rides an Anthropic Messages request: an
/// `x-api-key` header (the default) or an `Authorization: Bearer`
/// header (MiniMax ids `minimax`/`minimax-china`, mirroring Go's
/// `buildAnthropicProvider`; a key already carrying the `Bearer `
/// prefix rides verbatim, as in Go).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AnthropicAuthStyle {
    /// `x-api-key: <key>`.
    #[default]
    XApiKey,
    /// `Authorization: Bearer <key>`.
    Bearer,
}

/// Anthropic Messages streaming client.
pub struct AnthropicProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub max_tokens: i64,
    /// Auth header style ([`AnthropicAuthStyle::XApiKey`] by
    /// default; MiniMax rows select Bearer at resolution).
    pub auth_style: AnthropicAuthStyle,
    /// Per-request idle timeout for the transport watchdog;
    /// `None` disables it. Constructors default to the 120s Go
    /// default; resolution from the config snapshot overrides.
    pub request_timeout: Option<Duration>,
    /// Validated reasoning effort for this run (resolution in
    /// `crate::provider`); drives `output_config.effort` plus the
    /// adaptive `thinking` param when set.
    pub effort: Option<String>,
    /// Extra request headers appended after the auth headers
    /// (the copilot `messages`-wire route carries the merged
    /// copilot headers here; empty for the other kinds).
    pub extra_headers: Vec<(String, String)>,
    /// Vertex mode when set (service-account Bearer auth +
    /// `publishers/anthropic` `streamRawPredict` path, body
    /// `anthropic_version` instead of `model`); `None` is the
    /// Messages API path. Shares the T1 token source/cache type
    /// with the Google Vertex client (per-instance cache — see
    /// [`crate::google_provider::VertexMode`]). Set via
    /// [`AnthropicProvider::with_vertex`].
    pub vertex: Option<Arc<VertexMode>>,
}

/// The `anthropic_version` body value Vertex AI expects (Go
/// `vertexVersion`, `liteprovider/anthropic/vertex.go`). It is
/// **forced unconditionally** on the vertex route (the body
/// `model` is removed and this value stamped in `stream()`): the
/// supervisor client has no caller-configured version channel,
/// so Go's absent-only semantics ("set `vertex-2023-10-16` when
/// `anthropic_version` is absent") are equivalent today — noted
/// as an intentional divergence should a configured-version
/// channel ever appear.
pub const VERTEX_ANTHROPIC_BODY_VERSION: &str = "vertex-2023-10-16";

impl AnthropicProvider {
    /// Builds a provider on the shared process transport.
    pub fn new(base_url: String, api_key: String, model: String, max_tokens: i64) -> Self {
        AnthropicProvider {
            transport: Transport::shared(),
            base_url,
            api_key,
            model,
            max_tokens,
            auth_style: AnthropicAuthStyle::XApiKey,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
            extra_headers: Vec::new(),
            vertex: None,
        }
    }

    /// Builds a provider over an explicit transport (tests, custom
    /// clients).
    pub fn with_transport(
        transport: Arc<Transport>,
        base_url: String,
        api_key: String,
        model: String,
        max_tokens: i64,
    ) -> Self {
        AnthropicProvider {
            transport,
            base_url,
            api_key,
            model,
            max_tokens,
            auth_style: AnthropicAuthStyle::XApiKey,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
            extra_headers: Vec::new(),
            vertex: None,
        }
    }

    /// Puts the provider in Vertex mode (Go `sendVertex`):
    /// service-account Bearer auth (lazy JWT exchange through the
    /// shared T1 cache; see [`crate::google_provider::VertexMode`])
    /// against `v1/projects/{p}/locations/{l}/publishers/anthropic/models/{m}:streamRawPredict`
    /// under `project`/`location`, with the body model removed and
    /// `anthropic_version` set (see [`VERTEX_ANTHROPIC_BODY_VERSION`]).
    /// The `base_url` stays the request prefix (resolution defaults
    /// it to the Go `vertexBaseURL(location)`); an explicit
    /// `projects/`-shaped base is rebuilt without duplication (see
    /// [`anthropic_vertex_url`]). The static `api_key`/`auth_style`
    /// are ignored in this mode.
    ///
    /// Token sharing pin: the cache is per provider instance. Go's
    /// coordinator builds one provider per run, and its Google
    /// vertex `LanguageModel` holds one token source for the
    /// instance while the Anthropic vertex path re-derives
    /// credentials per send; the supervisor instead shares the T1
    /// `VertexMode` cache type across both publisher clients (one
    /// client serves a given run, so per-instance is the parity
    /// granularity) — strictly fewer exchanges than Go's Anthropic
    /// path, same tokens.
    pub fn with_vertex(
        mut self,
        credentials: VertexCredentials,
        project: String,
        location: String,
    ) -> Self {
        self.vertex = Some(Arc::new(VertexMode {
            credentials,
            project,
            location,
            cache: Arc::new(tokio::sync::Mutex::new(None)),
        }));
        self
    }

    /// Sets the validated reasoning effort driving
    /// `output_config.effort` and the adaptive `thinking` param
    /// (`None` omits both).
    pub fn with_effort(mut self, effort: Option<String>) -> Self {
        self.effort = effort;
        self
    }

    /// Overrides the auth header style (MiniMax: Bearer).
    pub fn with_auth_style(mut self, auth_style: AnthropicAuthStyle) -> Self {
        self.auth_style = auth_style;
        self
    }

    /// Sets the extra request headers appended after the
    /// version/auth headers (copilot `messages`-wire route).
    pub fn with_extra_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.extra_headers = headers;
        self
    }

    /// The request headers: `anthropic-version` always, plus the
    /// auth header for the configured style (Bearer rides
    /// verbatim when the key already carries the prefix).
    pub fn auth_headers(&self) -> Vec<(String, String)> {
        let mut headers = vec![("anthropic-version".to_string(), "2023-06-01".to_string())];
        match self.auth_style {
            AnthropicAuthStyle::XApiKey => {
                headers.push(("x-api-key".to_string(), self.api_key.clone()));
            }
            AnthropicAuthStyle::Bearer => {
                if self.api_key.starts_with("Bearer ") {
                    headers.push(("authorization".to_string(), self.api_key.clone()));
                } else {
                    headers.push((
                        "authorization".to_string(),
                        format!("Bearer {}", self.api_key),
                    ));
                }
            }
        }
        headers.extend(self.extra_headers.iter().cloned());
        headers
    }

    /// Overrides the per-request timeout (`None` disables the
    /// transport watchdog; see [`TimeoutBudgets::from_timeout`]).
    pub fn with_request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }
}

/// Builds a provider on the shared process transport (see
/// [`AnthropicProvider::new`]).
pub fn new(base_url: String, api_key: String, model: String, max_tokens: i64) -> AnthropicProvider {
    AnthropicProvider::new(base_url, api_key, model, max_tokens)
}

/// The Messages endpoint for `base_url`: a trailing `/v1` segment
/// is stripped once before `/v1/messages` is appended (gateway
/// bases like `https://opencode.ai/zen/v1` serve Messages at the
/// single-`/v1` path, mirroring Go's `TrimSuffix(baseURL, "/v1")`
/// for the opencode gateways), so the composed path carries
/// exactly one `/v1`.
pub fn endpoint_url(base_url: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    let trimmed = trimmed.strip_suffix("/v1").unwrap_or(trimmed);
    format!("{trimmed}/v1/messages")
}

/// Builds the Vertex Anthropic publisher streaming URL (Go
/// `sendVertex`): `{base}/v1/projects/{project}/locations/{location}/publishers/anthropic/models/{model}:streamRawPredict`.
/// Go joins the path onto the configured base verbatim (defaulting
/// the base to its `vertexBaseURL(location)`); the supervisor
/// additionally tolerates an explicit `projects/`-shaped base —
/// including a Google-shaped `v1beta1/.../publishers/google/...`
/// tail from a snapshot `base_url` — by truncating at `/projects/`
/// and never doubling a trailing `/v1` prefix segment (note the
/// Anthropic publisher rides `v1`, not `v1beta1`).
pub fn anthropic_vertex_url(base_url: &str, project: &str, location: &str, model: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    let tail = format!(
        "projects/{project}/locations/{location}/publishers/anthropic/models/{model}:streamRawPredict"
    );
    if let Some(idx) = trimmed.find("/projects/") {
        let prefix = &trimmed[..idx];
        // A Google-shaped `v1beta1` prefix (snapshot google entry
        // re-routed to the Anthropic publisher) is replaced, not
        // kept: the Anthropic publisher rides bare `v1`.
        let prefix = prefix.strip_suffix("/v1beta1").unwrap_or(prefix);
        if prefix.ends_with("/v1") {
            format!("{prefix}/{tail}")
        } else {
            format!("{prefix}/v1/{tail}")
        }
    } else if trimmed.ends_with("/v1") {
        format!("{trimmed}/{tail}")
    } else {
        format!("{trimmed}/v1/{tail}")
    }
}

/// Applies the effort fields to a Messages body when an effort is
/// set, mirroring Go's `prepareParams` effort branch
/// (`liteprovider/anthropic/request.go`): `output_config.effort`
/// carries the effort verbatim (passed through unchecked, so the
/// union-valid but Anthropic-odd `none`/`minimal` ride along) and
/// `thinking` is `thinkingParam(..., adaptive=true)` — always
/// `{"type": "adaptive"}`, never a `budget_tokens`. The effort
/// branch precedes the explicit-budget branch in Go, so effort
/// wins when both are configured. Shared with the Bedrock client,
/// whose InvokeModel body is the same Messages shape in Go
/// (`sendBedrock`).
pub(crate) fn apply_effort_fields(body: &mut Value, model: &str, effort: &Option<String>) {
    let Some(effort) = effort else { return };
    body["output_config"] = json!({"effort": effort});
    let mut thinking = json!({"type": "adaptive"});
    if defaults_to_summarized_thinking_display(model) {
        thinking["display"] = json!("summarized");
    }
    body["thinking"] = thinking;
}

/// Whether Go's `resolveThinkingDisplay` defaults the display to
/// `summarized` for this model (`request.go`): the
/// `claude-mythos-preview` adaptive default, `claude-opus-4-7` and
/// later 4.x minors (one or two digits), and the listed 5-family
/// prefixes, all matched case-insensitively on the trimmed id.
fn defaults_to_summarized_thinking_display(model: &str) -> bool {
    let model = model.trim().to_lowercase();
    if model.contains("claude-mythos-preview") {
        return true;
    }
    if let Some((_, suffix)) = model.split_once("claude-opus-4-") {
        let digits: String = suffix.chars().take_while(|c| c.is_ascii_digit()).collect();
        if (1..=2).contains(&digits.len()) && digits.parse::<u32>().is_ok_and(|minor| minor >= 7) {
            return true;
        }
    }
    [
        "claude-opus-5",
        "claude-sonnet-5",
        "claude-fable-5",
        "claude-mythos-5",
    ]
    .iter()
    .any(|family| model.contains(family))
}

impl Provider for AnthropicProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = endpoint_url(&self.base_url);
        let headers: Vec<(String, String)> = self.auth_headers();
        let mut body = json!({
            "model": self.model,
            "max_tokens": self.max_tokens,
            "stream": true,
            "messages": build_messages(&req.messages, &req.prompt),
        });
        // Structured instruction sections become the Messages `system`
        // blocks, in order, with cache markers preserved. Empty until a
        // composer populates the request, so this is behaviour-neutral
        // for every existing path.
        if let Some(blocks) = crate::prompt::anthropic_system_blocks(&req.system) {
            body["system"] = json!(blocks);
        }
        if !req.tools.is_empty() || !req.provider_defined_tools.is_empty() {
            let mut tools: Vec<Value> = req
                .tools
                .iter()
                .map(|tool| {
                    json!({
                        "name": tool.name,
                        "description": tool.description,
                        "input_schema": tool.input_schema,
                    })
                })
                .collect();
            // Go `toTools` (request.go:663): provider-defined tools
            // ride after the function tools; only `web_search` is
            // mapped to its server-tool shape, others are dropped.
            for def in &req.provider_defined_tools {
                if let Some(tool) = anthropic_web_search_tool_param(def) {
                    tools.push(tool);
                }
            }
            if !tools.is_empty() {
                body["tools"] = json!(tools);
            }
        }
        apply_effort_fields(&mut body, &self.model, &self.effort);
        let budgets = TimeoutBudgets::from_timeout(self.request_timeout);
        // Vertex mode swaps only auth + URL + body model/version
        // (Go `sendVertex`): the Bearer token mints lazily inside
        // the async block through the shared T1 cache (exchange
        // failures surface here, never at resolution); `stream`
        // stays true (Go sets `params.Stream` before `sendVertex`);
        // the `anthropic-version` HTTP header rides the route
        // (Go client-default stamp, added below).
        let vertex = self.vertex.clone();
        if vertex.is_some() {
            if let Some(obj) = body.as_object_mut() {
                obj.remove("model");
            }
            body["anthropic_version"] = json!(VERTEX_ANTHROPIC_BODY_VERSION);
        }
        let vertex_base = self.base_url.clone();
        let vertex_model = self.model.clone();
        let vertex_extra = self.extra_headers.clone();
        Box::pin(async move {
            let (url, headers) = match &vertex {
                Some(mode) => {
                    let access = vertex_access_token(mode, &token).await?;
                    // Go `LanguageModel` stamps
                    // `anthropic-version: 2023-06-01` on every
                    // non-Bedrock anthropic client (client.go:19,
                    // :169-170 — no vertex exemption) and the
                    // transport merges those client-default headers
                    // into sendVertex requests too; mirror it here
                    // (Vertex ignores the header, parity is free).
                    let mut headers = vec![
                        ("anthropic-version".to_string(), "2023-06-01".to_string()),
                        ("authorization".to_string(), format!("Bearer {access}")),
                    ];
                    headers.extend(vertex_extra.iter().cloned());
                    (
                        anthropic_vertex_url(
                            &vertex_base,
                            &mode.project,
                            &mode.location,
                            &vertex_model,
                        ),
                        headers,
                    )
                }
                None => (url, headers),
            };
            let mut sse = transport
                .post_sse(url, headers, body, &token, budgets)
                .await?;
            let stream: ProviderStream = Box::pin(async_stream::stream! {
                let mut state = EventState::default();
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
                // Stream end after `message_stop`: emit the
                // finish (or the incomplete-stream error) for a
                // stop whose stop reason arrived only after the
                // stop event itself. The common path already
                // emitted at `message_stop` and yields nothing.
                for part in state.end_parts() {
                    yield part;
                }
            });
            Ok(stream)
        })
    }
}

/// Maps one provider-defined tool def to its Anthropic server-tool
/// wire shape (Go `webSearchTool`, request.go:727-748): only
/// `web_search` is supported, rendered as
/// `{type: "web_search_20250305", name: "web_search"}` plus the
/// non-empty pins from `args` — `allowed_domains`/`blocked_domains`
/// string lists (non-string and empty entries filtered, per Go's
/// `anyToStringSlice`), a positive integral `max_uses`, and a
/// `user_location` keeping its non-empty
/// city/region/country/timezone fields (omitted when all are
/// empty). Other ids map to `None` (Go warns unsupported and
/// drops them).
fn anthropic_web_search_tool_param(def: &ProviderDefinedToolDef) -> Option<Value> {
    if def.id != "web_search" {
        return None;
    }
    let mut tool = json!({"type": "web_search_20250305", "name": "web_search"});
    let Some(args) = def.args.as_object() else {
        return Some(tool);
    };
    for field in ["allowed_domains", "blocked_domains"] {
        if let Some(domains) = args.get(field).and_then(Value::as_array) {
            let domains: Vec<Value> = domains
                .iter()
                .filter_map(|domain| domain.as_str())
                .filter(|domain| !domain.is_empty())
                .map(|domain| json!(domain))
                .collect();
            if !domains.is_empty() {
                tool[field] = json!(domains);
            }
        }
    }
    if let Some(max_uses) = args.get("max_uses").and_then(json_integral_i64)
        && max_uses > 0
    {
        tool["max_uses"] = json!(max_uses);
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

/// Reads an integral JSON number as `i64` (Go `anyToInt64`: integer
/// kinds plus float64 values that are exactly integral).
fn json_integral_i64(value: &Value) -> Option<i64> {
    if let Some(int) = value.as_i64() {
        return Some(int);
    }
    let float = value.as_f64()?;
    if float.fract() == 0.0 && float.abs() <= i64::MAX as f64 {
        Some(float as i64)
    } else {
        None
    }
}

/// Builds the round-trip metadata JSON stored on a provider
/// web_search result (Go `WebSearchResultMetadata`,
/// types_native.go:164-179): `{results: [{url, title,
/// encrypted_content, page_age?}]}` for a result content array
/// (`page_age` omitted when empty), or `{error_code}` for a
/// `web_search_tool_result_error` content object; `{}` when the
/// content carries neither.
fn web_search_result_metadata(content: &Value) -> String {
    if let Some(items) = content.as_array() {
        let results: Vec<Value> = items
            .iter()
            .map(|item| {
                let mut result = json!({
                    "url": item.get("url").and_then(Value::as_str).unwrap_or_default(),
                    "title": item.get("title").and_then(Value::as_str).unwrap_or_default(),
                    "encrypted_content": item
                        .get("encrypted_content")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                });
                if let Some(page_age) = item.get("page_age").and_then(Value::as_str)
                    && !page_age.is_empty()
                {
                    result["page_age"] = json!(page_age);
                }
                result
            })
            .collect();
        if !results.is_empty() {
            return json!({"results": results}).to_string();
        }
    }
    if let Some(error_code) = content.get("error_code").and_then(Value::as_str)
        && !error_code.is_empty()
    {
        return json!({"error_code": error_code}).to_string();
    }
    "{}".to_string()
}

/// Builds the wire `messages`: transcript text turns (plain
/// string content), assistant blocks, and tool results as
/// `tool_result` blocks in a user turn (from `ToolResult` parts
/// on `tool` messages or embedded in an assistant turn;
/// consecutive results group into one user turn), followed by
/// the current prompt as a final user turn when non-empty (see
/// the OpenAI builder for the step shape).
///
/// Assistant parts replay in stored order (Go fantasy /
/// liteprovider conversion walks the stored parts sequentially):
/// text, reasoning, `tool_use`, and provider-executed blocks
/// emit where they were stored, merging only adjacent text
/// parts. A local `tool_result` embedded in an assistant turn
/// ends the current assistant segment; the result rides the
/// next user turn before any following assistant segment, so
/// stored order is preserved across the pair. Provider-executed
/// pairs (web_search) instead reconstruct inside the assistant
/// turn as a `server_tool_use` block plus a
/// `web_search_tool_result` block rebuilt from the result
/// metadata (Go fantasy `buildWebSearchToolResultBlock`); an
/// unpaired provider-executed call reconstructs nothing.
pub(crate) fn build_messages(transcript: &[Message], prompt: &str) -> Vec<Value> {
    let mut messages: Vec<Value> = Vec::new();
    let mut pending_results: Vec<Value> = Vec::new();
    for message in transcript {
        match message.role.as_str() {
            "tool" => {
                for part in &message.parts {
                    if let ContentPart::ToolResult(result) = part {
                        pending_results.push(generic_tool_result_block(result));
                    }
                }
            }
            "user" => {
                let mut text = String::new();
                let mut result_parts: Vec<&crate::proto::ToolResult> = Vec::new();
                let mut reports: Vec<String> = Vec::new();
                for part in &message.parts {
                    match part {
                        ContentPart::Text(text_part) => text.push_str(&text_part.text),
                        ContentPart::ToolResult(result) => result_parts.push(result),
                        // Go `ToAIMessage` (User): reports render into
                        // the text as tagged blocks after the message
                        // text.
                        ContentPart::SubAgentReport(report) => {
                            reports.push(report.prompt_text());
                        }
                        _ => {}
                    }
                }
                for report_text in reports {
                    if text.is_empty() {
                        text = report_text;
                    } else {
                        text.push_str("\n\n");
                        text.push_str(&report_text);
                    }
                }
                flush_tool_results(&mut messages, &mut pending_results);
                if !result_parts.is_empty() {
                    pending_results
                        .extend(result_parts.iter().map(|r| generic_tool_result_block(r)));
                } else if !text.is_empty() {
                    messages.push(json!({"role": "user", "content": text}));
                }
            }
            "assistant" => {
                flush_tool_results(&mut messages, &mut pending_results);
                // Provider-executed (web_search) replay: a paired
                // call (same message, matched tool_call_id)
                // reconstructs as a `server_tool_use` block plus a
                // `web_search_tool_result` block right after it (Go
                // fantasy assistant conversion), and its result part
                // emits nothing at its own position. An unpaired
                // provider call (cancel between the call and result
                // parts) reconstructs nothing — never a dangling
                // server block or an orphan tool_result.
                let mut paired_results: HashMap<&str, &crate::proto::ToolResult> = HashMap::new();
                for part in &message.parts {
                    if let ContentPart::ToolCall(call) = part
                        && call.provider_executed
                        && let Some(result) = message.parts.iter().find_map(|candidate| {
                            if let ContentPart::ToolResult(result) = candidate
                                && result.tool_call_id == call.id
                            {
                                Some(result)
                            } else {
                                None
                            }
                        })
                    {
                        paired_results.entry(call.id.as_str()).or_insert(result);
                    }
                }
                // The sequential walk: `blocks`/`text_buf` are the
                // current assistant segment (adjacent text parts
                // merge into `text_buf`); `local_results` holds
                // embedded local results until the next emitting
                // part (or the message end) so consecutive results
                // still group into one user turn.
                let mut blocks: Vec<Value> = Vec::new();
                let mut text_buf = String::new();
                let mut local_results: Vec<Value> = Vec::new();
                for part in &message.parts {
                    match part {
                        ContentPart::Text(text_part) => {
                            if !local_results.is_empty() {
                                flush_text_block(&mut blocks, &mut text_buf);
                                push_assistant_segment(&mut messages, &mut blocks);
                                flush_tool_results(&mut messages, &mut local_results);
                            }
                            text_buf.push_str(&text_part.text);
                        }
                        // Thinking blocks replay verbatim (signature
                        // string as persisted; omitted when empty,
                        // matching Go's metadata-driven conversion).
                        ContentPart::Reasoning(reasoning) => {
                            if !local_results.is_empty() {
                                flush_text_block(&mut blocks, &mut text_buf);
                                push_assistant_segment(&mut messages, &mut blocks);
                                flush_tool_results(&mut messages, &mut local_results);
                            }
                            flush_text_block(&mut blocks, &mut text_buf);
                            let mut block = json!({
                                "type": "thinking",
                                "thinking": reasoning.thinking,
                            });
                            if !reasoning.signature.is_empty() {
                                block["signature"] = json!(reasoning.signature);
                            }
                            blocks.push(block);
                        }
                        ContentPart::ToolCall(call) => {
                            if !local_results.is_empty() {
                                flush_text_block(&mut blocks, &mut text_buf);
                                push_assistant_segment(&mut messages, &mut blocks);
                                flush_tool_results(&mut messages, &mut local_results);
                            }
                            flush_text_block(&mut blocks, &mut text_buf);
                            if call.provider_executed {
                                if let Some(result) = paired_results.get(call.id.as_str()) {
                                    blocks.push(json!({
                                        "type": "server_tool_use",
                                        "id": call.id,
                                        "name": call.name,
                                        "input": server_tool_use_input(&call.input),
                                    }));
                                    blocks.push(web_search_tool_result_block(
                                        &call.id,
                                        &result.metadata,
                                    ));
                                }
                            } else {
                                blocks.push(json!({
                                    "type": "tool_use",
                                    "id": call.id,
                                    "name": call.name,
                                    "input": tool_use_input(&call.input),
                                }));
                            }
                        }
                        ContentPart::ToolResult(result) => {
                            flush_text_block(&mut blocks, &mut text_buf);
                            if paired_results.contains_key(result.tool_call_id.as_str()) {
                                // Already emitted as the
                                // `web_search_tool_result` half of
                                // the pair at its call.
                                continue;
                            }
                            local_results.push(generic_tool_result_block(result));
                        }
                        _ => {}
                    }
                }
                flush_text_block(&mut blocks, &mut text_buf);
                push_assistant_segment(&mut messages, &mut blocks);
                pending_results.extend(local_results);
            }
            _ => {}
        }
    }
    flush_tool_results(&mut messages, &mut pending_results);
    if !prompt.is_empty() {
        messages.push(json!({"role": "user", "content": prompt}));
    }
    messages
}

/// Flushes buffered adjacent text as one text block (nothing
/// when the buffer is empty).
fn flush_text_block(blocks: &mut Vec<Value>, text_buf: &mut String) {
    if !text_buf.is_empty() {
        blocks.push(json!({"type": "text", "text": std::mem::take(text_buf)}));
    }
}

/// Emits one accumulated assistant segment: array content, or
/// the plain-string form when the segment is a single text
/// block (the text-only assistant shape, unchanged).
fn push_assistant_segment(messages: &mut Vec<Value>, blocks: &mut Vec<Value>) {
    let blocks = std::mem::take(blocks);
    if blocks.len() == 1
        && blocks[0].get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = blocks[0].get("text").and_then(Value::as_str)
    {
        messages.push(json!({"role": "assistant", "content": text}));
    } else if !blocks.is_empty() {
        messages.push(json!({"role": "assistant", "content": blocks}));
    }
}

/// Emits accumulated tool results as one user turn, in order.
fn flush_tool_results(messages: &mut Vec<Value>, pending: &mut Vec<Value>) {
    if !pending.is_empty() {
        let blocks = std::mem::take(pending);
        messages.push(json!({"role": "user", "content": blocks}));
    }
}

/// Parses a persisted tool-call input string into the object
/// the `tool_use` block carries (`{}` when the input is not a
/// JSON object).
fn tool_use_input(input: &str) -> Value {
    serde_json::from_str::<Value>(input)
        .ok()
        .filter(|value| value.is_object())
        .unwrap_or_else(|| json!({}))
}

/// One generic `tool_result` user-turn block (local tool results).
fn generic_tool_result_block(result: &crate::proto::ToolResult) -> Value {
    json!({
        "type": "tool_result",
        "tool_use_id": result.tool_call_id,
        "content": result.content,
        "is_error": result.is_error,
    })
}

/// Parses a persisted server-tool input string into the value the
/// `server_tool_use` block carries (Go `decodeToolCallInputAny`:
/// any JSON value; empty or malformed input becomes `null` so the
/// block — and its pairing — is never dropped).
fn server_tool_use_input(input: &str) -> Value {
    if input.trim().is_empty() {
        return Value::Null;
    }
    serde_json::from_str::<Value>(input).unwrap_or(Value::Null)
}

/// Rebuilds one `web_search_tool_result` block from the stored
/// result metadata (Go fantasy `buildWebSearchToolResultBlock`):
/// non-empty `results` become `web_search_result` items
/// (`page_age` omitted when empty); otherwise a non-empty
/// `error_code` becomes the error content object; otherwise the
/// content is an empty array.
fn web_search_tool_result_block(tool_call_id: &str, metadata: &str) -> Value {
    let meta: Value = serde_json::from_str(metadata).unwrap_or(Value::Null);
    let content = if let Some(items) = meta.get("results").and_then(Value::as_array)
        && !items.is_empty()
    {
        let blocks: Vec<Value> = items
            .iter()
            .map(|item| {
                let mut block = json!({
                    "type": "web_search_result",
                    "url": item.get("url").and_then(Value::as_str).unwrap_or_default(),
                    "title": item.get("title").and_then(Value::as_str).unwrap_or_default(),
                    "encrypted_content": item
                        .get("encrypted_content")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                });
                if let Some(page_age) = item.get("page_age").and_then(Value::as_str)
                    && !page_age.is_empty()
                {
                    block["page_age"] = json!(page_age);
                }
                block
            })
            .collect();
        json!(blocks)
    } else if let Some(error_code) = meta.get("error_code").and_then(Value::as_str)
        && !error_code.is_empty()
    {
        json!({"type": "web_search_tool_result_error", "error_code": error_code})
    } else {
        json!([])
    };
    json!({
        "type": "web_search_tool_result",
        "tool_use_id": tool_call_id,
        "content": content,
    })
}

/// One in-flight `tool_use`/`server_tool_use` content block.
struct AccumulatingBlock {
    id: String,
    name: String,
    input: String,
    /// Provider-executed (`server_tool_use`) blocks decode to
    /// provider-executed tool calls, never dispatched locally.
    provider_executed: bool,
    /// The block-start `input` JSON (Go `streamBlock.startInput`),
    /// used when no input deltas ever arrived.
    start_input: String,
}

impl AccumulatingBlock {
    /// The joined input: accumulated deltas, else the block-start
    /// input (Go `streamBlock.arguments`).
    fn arguments(&self) -> String {
        if !self.input.is_empty() {
            self.input.clone()
        } else {
            self.start_input.clone()
        }
    }
}

/// One complete `web_search_tool_result` block, held from its
/// `content_block_start` until `content_block_stop` (the unit
/// arrives whole; there are no deltas for it).
struct PendingWebSearchResult {
    tool_use_id: String,
    content: Value,
}

/// Accumulates one streaming step's usage, tool blocks, and
/// finish state.
#[derive(Default)]
pub(crate) struct EventState {
    input_tokens: i64,
    output_tokens: i64,
    cache_read_tokens: i64,
    cache_creation_tokens: i64,
    blocks: HashMap<i64, AccumulatingBlock>,
    /// Complete `web_search_tool_result` blocks awaiting their
    /// `content_block_stop`, by content-block index.
    web_search_results: HashMap<i64, PendingWebSearchResult>,
    /// Latest non-empty `stop_reason` from `message_delta`,
    /// retained until `message_stop` emits the finish.
    stop_reason: Option<String>,
    saw_message_stop: bool,
    finish_emitted: bool,
}

pub(crate) enum Consume {
    Parts(Vec<ProviderPart>),
    Error(ProviderError),
}

impl EventState {
    /// Folds one SSE `data:` payload into parts to emit now.
    /// Unknown event types, unknown delta types, and malformed
    /// payloads are skipped silently.
    pub(crate) fn consume(&mut self, payload: &str) -> Consume {
        let event: Value = match serde_json::from_str(payload) {
            Ok(event) => event,
            Err(_) => return Consume::Parts(Vec::new()),
        };
        let mut parts = Vec::new();
        match event.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" => {
                // Go liteprovider anthropic stream: the whole
                // `message_start` usage (input + the disjoint
                // cache buckets) is retained; `message_delta`
                // later overwrites only the output count.
                let usage = event
                    .get("message")
                    .and_then(|message| message.get("usage"))
                    .cloned();
                if let Some(input_tokens) = usage
                    .as_ref()
                    .and_then(|usage| usage.get("input_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.input_tokens = input_tokens;
                }
                if let Some(cache_read_tokens) = usage
                    .as_ref()
                    .and_then(|usage| usage.get("cache_read_input_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.cache_read_tokens = cache_read_tokens;
                }
                if let Some(cache_creation_tokens) = usage
                    .as_ref()
                    .and_then(|usage| usage.get("cache_creation_input_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.cache_creation_tokens = cache_creation_tokens;
                }
            }
            "content_block_start" => {
                let index = event.get("index").and_then(Value::as_i64).unwrap_or(0);
                if let Some(block) = event.get("content_block") {
                    match block.get("type").and_then(Value::as_str) {
                        Some("tool_use") | Some("server_tool_use") => {
                            let provider_executed = block.get("type").and_then(Value::as_str)
                                == Some("server_tool_use");
                            self.blocks.insert(
                                index,
                                AccumulatingBlock {
                                    id: block
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_string(),
                                    name: block
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_string(),
                                    input: String::new(),
                                    provider_executed,
                                    start_input: block
                                        .get("input")
                                        .filter(|input| !input.is_null())
                                        .map(|input| input.to_string())
                                        .unwrap_or_default(),
                                },
                            );
                        }
                        Some("web_search_tool_result") => {
                            self.web_search_results.insert(
                                index,
                                PendingWebSearchResult {
                                    tool_use_id: block
                                        .get("tool_use_id")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default()
                                        .to_string(),
                                    content: block.get("content").cloned().unwrap_or(Value::Null),
                                },
                            );
                        }
                        _ => {}
                    }
                }
            }
            "content_block_delta" => {
                let index = event.get("index").and_then(Value::as_i64).unwrap_or(0);
                if let Some(delta) = event.get("delta") {
                    match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                        "text_delta" => {
                            if let Some(text) = delta.get("text").and_then(Value::as_str)
                                && !text.is_empty()
                            {
                                parts.push(ProviderPart::Text(text.to_string()));
                            }
                        }
                        "input_json_delta" => {
                            if let Some(block) = self.blocks.get_mut(&index)
                                && let Some(fragment) =
                                    delta.get("partial_json").and_then(Value::as_str)
                            {
                                block.input.push_str(fragment);
                            }
                        }
                        "thinking_delta" => {
                            if let Some(text) = delta.get("thinking").and_then(Value::as_str)
                                && !text.is_empty()
                            {
                                parts.push(ProviderPart::Reasoning {
                                    text: text.to_string(),
                                    signature: None,
                                });
                            }
                        }
                        "signature_delta" => {
                            if let Some(sig) = delta.get("signature").and_then(Value::as_str)
                                && !sig.is_empty()
                            {
                                parts.push(ProviderPart::Reasoning {
                                    text: String::new(),
                                    signature: Some(sig.to_string()),
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
            "content_block_stop" => {
                let index = event.get("index").and_then(Value::as_i64).unwrap_or(0);
                if let Some(block) = self.blocks.remove(&index) {
                    let input = block.arguments();
                    parts.push(ProviderPart::ToolCall {
                        id: block.id,
                        name: block.name,
                        input,
                        provider_executed: block.provider_executed,
                    });
                } else if let Some(result) = self.web_search_results.remove(&index) {
                    parts.push(web_search_result_part(result));
                }
            }
            "message_delta" => {
                // Record only: the latest output-token usage and
                // the stop reason are retained for the finish
                // `message_stop` emits (Go treats `message_delta`
                // as unhandled and emits no finish for it).
                if let Some(output_tokens) = event
                    .get("usage")
                    .and_then(|usage| usage.get("output_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.output_tokens = output_tokens;
                }
                if let Some(stop_reason) = event
                    .get("delta")
                    .and_then(|delta| delta.get("stop_reason"))
                    .and_then(Value::as_str)
                    .filter(|reason| !reason.is_empty())
                {
                    self.stop_reason = Some(stop_reason.to_string());
                }
            }
            "message_stop" => {
                self.saw_message_stop = true;
                parts.extend(self.take_finish_parts());
            }
            "error" => {
                return Consume::Error(stream_error_part(&event));
            }
            // "ping" and every unknown event type are ignored.
            _ => {}
        }
        Consume::Parts(parts)
    }

    /// The finish parts, emitted once when the stop reason is
    /// known (at `message_stop` in the normal event order):
    /// every still-open tool block first (index order — a turn
    /// stopped at max_tokens may never send `content_block_stop`
    /// for the block it was writing), then the finish with the
    /// retained usage. Empty until a stop reason has arrived.
    fn take_finish_parts(&mut self) -> Vec<ProviderPart> {
        if self.finish_emitted {
            return Vec::new();
        }
        let Some(stop_reason) = self.stop_reason.clone() else {
            return Vec::new();
        };
        self.finish_emitted = true;
        let mut indices: Vec<i64> = self
            .blocks
            .keys()
            .chain(self.web_search_results.keys())
            .copied()
            .collect();
        indices.sort_unstable();
        indices.dedup();
        let mut parts = Vec::new();
        for index in indices {
            if let Some(block) = self.blocks.remove(&index) {
                let input = block.arguments();
                parts.push(ProviderPart::ToolCall {
                    id: block.id,
                    name: block.name,
                    input,
                    provider_executed: block.provider_executed,
                });
            } else if let Some(result) = self.web_search_results.remove(&index) {
                parts.push(web_search_result_part(result));
            }
        }
        parts.push(ProviderPart::Finish {
            reason: map_stop_reason(&stop_reason),
            // Go anthropic `toFantasy`: total spans the input,
            // output, and both disjoint cache buckets.
            usage: Usage {
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                total_tokens: self.input_tokens
                    + self.output_tokens
                    + self.cache_read_tokens
                    + self.cache_creation_tokens,
                cache_read_tokens: self.cache_read_tokens,
                cache_creation_tokens: self.cache_creation_tokens,
            },
        });
        parts
    }

    /// Parts for a stream that ended: the finish for a
    /// `message_stop` whose stop reason arrived after it, or the
    /// incomplete-stream error when `message_stop` arrived with
    /// no stop reason at all (Go's `!sawMessageStop ||
    /// stopReason == ""` branch, narrowed: a stream with no
    /// `message_stop` at all still simply ends and the
    /// supervisor's EOF rule reports it).
    pub(crate) fn end_parts(&mut self) -> Vec<ProviderPart> {
        if self.finish_emitted || !self.saw_message_stop {
            return Vec::new();
        }
        let parts = self.take_finish_parts();
        if !parts.is_empty() {
            return parts;
        }
        vec![ProviderPart::Error(ProviderError::new(
            "provider stream ended without finish",
        ))]
    }
}

/// The provider-executed tool-result part for one decoded
/// `web_search_tool_result` block: linked to its `server_tool_use`
/// call by `tool_use_id`, empty output, with the
/// `WebSearchResultMetadata` JSON in `metadata` (Go fantasy stream
/// `StreamPartTypeToolResult{ProviderExecuted: true}`).
fn web_search_result_part(result: PendingWebSearchResult) -> ProviderPart {
    ProviderPart::ToolResult {
        id: result.tool_use_id,
        name: "web_search".to_string(),
        output: String::new(),
        provider_executed: true,
        metadata: web_search_result_metadata(&result.content),
    }
}

/// Maps an Anthropic `stop_reason` onto the supervisor's finish
/// vocabulary. `stop_sequence` ends the turn like `end_turn`;
/// `pause_turn` and every other reason pass through verbatim (the
/// supervisor owns the remaining mapping and banners).
fn map_stop_reason(stop_reason: &str) -> String {
    match stop_reason {
        "stop_sequence" => "end_turn".to_string(),
        other => other.to_string(),
    }
}

/// Builds the error part for a mid-stream `error` event,
/// mirroring Go's `streamErrorPart`: the title maps from the
/// error type (overloaded and rate-limit failures get their
/// pinned banners, everything else is a generic stream error),
/// the message falls back to the error type when empty, and the
/// fantasy-transient error types are marked retryable (a later
/// auth-refresh pass still owns 401s; abort never reaches here —
/// cancellation surfaces as a transport error instead).
fn stream_error_part(event: &Value) -> ProviderError {
    let error = event.get("error");
    let err_type = error
        .and_then(|error| error.get("type"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let mut message = error
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if message.is_empty() {
        message = err_type.clone();
    }
    let title = match err_type.as_str() {
        "overloaded_error" => "Provider is overloaded",
        "rate_limit_error" => "rate limit exceeded",
        _ => "provider stream error",
    };
    ProviderError {
        title: title.to_string(),
        message,
        status: 0,
        headers: Vec::new(),
        transport_retryable: is_transient_stream_error(&err_type),
    }
}

/// The fantasy `TransientStreamErrorTypes` set: provider error
/// types naming a temporary server-side condition worth retrying.
fn is_transient_stream_error(err_type: &str) -> bool {
    matches!(
        err_type,
        "server_error" | "internal_error" | "overloaded_error" | "api_error" | "rate_limit_error"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::TextContent;

    #[test]
    fn build_messages_keeps_text_turns_and_appends_prompt() {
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
                parts: vec![ContentPart::Text(TextContent {
                    text: "a".to_string(),
                    hidden: false,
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
            build_messages(&transcript, "now"),
            vec![
                json!({"role": "user", "content": "q"}),
                json!({"role": "assistant", "content": "a"}),
                json!({"role": "user", "content": "now"}),
            ]
        );
    }

    #[test]
    fn build_messages_renders_reasoning_blocks_with_signature() {
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::Reasoning(crate::proto::ReasoningContent {
                    thinking: "plan".to_string(),
                    signature: "sig-abc".to_string(),
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "hi".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "plan", "signature": "sig-abc"},
                {"type": "text", "text": "hi"},
            ]})]
        );
        // Unsigned reasoning omits the signature field.
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![ContentPart::Reasoning(crate::proto::ReasoningContent {
                thinking: "t".to_string(),
                ..Default::default()
            })],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "t"},
            ]})]
        );
    }

    #[test]
    fn build_messages_preserves_server_tool_pair_before_text() {
        // Stored order (provider call, provider result, text)
        // replays in that exact order with the exact block shapes.
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::ToolCall(crate::proto::ToolCall {
                    id: "srvtoolu_1".to_string(),
                    name: "web_search".to_string(),
                    input: "{\"query\": \"rust 1.90\"}".to_string(),
                    provider_executed: true,
                    ..Default::default()
                }),
                ContentPart::ToolResult(crate::proto::ToolResult {
                    tool_call_id: "srvtoolu_1".to_string(),
                    name: "web_search".to_string(),
                    metadata: json!({
                        "results": [
                            {
                                "url": "https://example.com/a",
                                "title": "Rust A",
                                "encrypted_content": "enc-a",
                                "page_age": "3 days ago",
                            },
                        ],
                    })
                    .to_string(),
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "found it".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![json!({"role": "assistant", "content": [
                {
                    "type": "server_tool_use",
                    "id": "srvtoolu_1",
                    "name": "web_search",
                    "input": {"query": "rust 1.90"},
                },
                {
                    "type": "web_search_tool_result",
                    "tool_use_id": "srvtoolu_1",
                    "content": [
                        {
                            "type": "web_search_result",
                            "url": "https://example.com/a",
                            "title": "Rust A",
                            "encrypted_content": "enc-a",
                            "page_age": "3 days ago",
                        },
                    ],
                },
                {"type": "text", "text": "found it"},
            ]})]
        );
    }

    #[test]
    fn build_messages_preserves_local_tool_pair_order() {
        // Stored [text, tool_use, tool_result, text] replays in
        // that order: the texts stay split across the tool pair
        // (never merged), and the result rides its user turn
        // between the two assistant segments.
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::Text(TextContent {
                    text: "before".to_string(),
                    hidden: false,
                }),
                ContentPart::ToolCall(crate::proto::ToolCall {
                    id: "t1".to_string(),
                    name: "shell".to_string(),
                    input: "{}".to_string(),
                    ..Default::default()
                }),
                ContentPart::ToolResult(crate::proto::ToolResult {
                    tool_call_id: "t1".to_string(),
                    name: "shell".to_string(),
                    content: "done".to_string(),
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "after".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![
                json!({"role": "assistant", "content": [
                    {"type": "text", "text": "before"},
                    {"type": "tool_use", "id": "t1", "name": "shell", "input": {}},
                ]}),
                json!({"role": "user", "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "t1",
                        "content": "done",
                        "is_error": false,
                    },
                ]}),
                json!({"role": "assistant", "content": "after"}),
            ]
        );
    }

    #[test]
    fn build_messages_preserves_reasoning_interleaved_order() {
        // Stored [text, reasoning, tool_use] replays in that
        // order with the signed thinking block intact.
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::Text(TextContent {
                    text: "hi".to_string(),
                    hidden: false,
                }),
                ContentPart::Reasoning(crate::proto::ReasoningContent {
                    thinking: "plan".to_string(),
                    signature: "sig-abc".to_string(),
                    ..Default::default()
                }),
                ContentPart::ToolCall(crate::proto::ToolCall {
                    id: "t1".to_string(),
                    name: "shell".to_string(),
                    input: "{}".to_string(),
                    ..Default::default()
                }),
            ],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![json!({"role": "assistant", "content": [
                {"type": "text", "text": "hi"},
                {"type": "thinking", "thinking": "plan", "signature": "sig-abc"},
                {"type": "tool_use", "id": "t1", "name": "shell", "input": {}},
            ]})]
        );
    }

    #[test]
    fn build_messages_merges_adjacent_text_parts_only() {
        // Adjacent text deltas still merge into one block.
        let transcript = vec![Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::Text(TextContent {
                    text: "a".to_string(),
                    hidden: false,
                }),
                ContentPart::Text(TextContent {
                    text: "b".to_string(),
                    hidden: false,
                }),
                ContentPart::ToolCall(crate::proto::ToolCall {
                    id: "t1".to_string(),
                    name: "shell".to_string(),
                    input: "{}".to_string(),
                    ..Default::default()
                }),
            ],
            ..Default::default()
        }];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![json!({"role": "assistant", "content": [
                {"type": "text", "text": "ab"},
                {"type": "tool_use", "id": "t1", "name": "shell", "input": {}},
            ]})]
        );
    }

    #[test]
    fn consume_thinking_and_signature_deltas_become_reasoning_parts() {
        let mut state = EventState::default();
        let Consume::Parts(parts) = state.consume(
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
        ) else {
            panic!("expected parts");
        };
        assert!(parts.is_empty());
        let Consume::Parts(parts) = state.consume(
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"thin"}}"#,
        ) else {
            panic!("expected parts");
        };
        assert_eq!(
            parts,
            vec![ProviderPart::Reasoning {
                text: "thin".to_string(),
                signature: None,
            }]
        );
        let Consume::Parts(parts) = state.consume(
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig1"}}"#,
        ) else {
            panic!("expected parts");
        };
        assert_eq!(
            parts,
            vec![ProviderPart::Reasoning {
                text: String::new(),
                signature: Some("sig1".to_string()),
            }]
        );
    }

    #[test]
    fn build_messages_renders_subagent_reports_as_tagged_text() {
        // Go `ToAIMessage` (User): a report-only message renders as
        // the `<subagent-report>` block; a report beside text joins
        // after it with a blank line.
        let report = crate::proto::SubAgentReport {
            label: "auth-review".to_string(),
            output: "two findings".to_string(),
            ..Default::default()
        };
        let transcript = vec![
            Message {
                role: "user".to_string(),
                parts: vec![ContentPart::SubAgentReport(report.clone())],
                ..Default::default()
            },
            Message {
                role: "user".to_string(),
                parts: vec![
                    ContentPart::Text(TextContent {
                        text: "and also".to_string(),
                        hidden: false,
                    }),
                    ContentPart::SubAgentReport(report),
                ],
                ..Default::default()
            },
        ];
        assert_eq!(
            build_messages(&transcript, ""),
            vec![
                json!({"role": "user", "content": "<subagent-report label=\"auth-review\">\ntwo findings\n</subagent-report>"}),
                json!({"role": "user", "content": "and also\n\n<subagent-report label=\"auth-review\">\ntwo findings\n</subagent-report>"}),
            ]
        );
    }

    #[test]
    fn stop_reason_mapping_matches_the_supervisor_contract() {
        assert_eq!(map_stop_reason("end_turn"), "end_turn");
        assert_eq!(map_stop_reason("tool_use"), "tool_use");
        assert_eq!(map_stop_reason("max_tokens"), "max_tokens");
        assert_eq!(map_stop_reason("stop_sequence"), "end_turn");
        assert_eq!(map_stop_reason("pause_turn"), "pause_turn");
        assert_eq!(map_stop_reason("weird_new_reason"), "weird_new_reason");
    }

    #[test]
    fn stream_error_titles_and_transience_follow_the_go_port() {
        let overloaded = stream_error_part(&json!({
            "type": "error",
            "error": {"type": "overloaded_error", "message": "Overloaded"},
        }));
        assert_eq!(overloaded.title, "Provider is overloaded");
        assert_eq!(overloaded.message, "Overloaded");
        assert!(overloaded.transport_retryable);
        assert_eq!(overloaded.status, 0);

        let rate_limited = stream_error_part(&json!({
            "type": "error",
            "error": {"type": "rate_limit_error", "message": "slow down"},
        }));
        assert_eq!(rate_limited.title, "rate limit exceeded");
        assert!(rate_limited.transport_retryable);

        let other = stream_error_part(&json!({
            "type": "error",
            "error": {"type": "invalid_request_error", "message": "bad"},
        }));
        assert_eq!(other.title, "provider stream error");
        assert!(!other.transport_retryable);

        let auth = stream_error_part(&json!({
            "type": "error",
            "error": {"type": "authentication_error", "message": "no key"},
        }));
        assert!(!auth.transport_retryable, "auth failures never retry");
    }

    fn consume_parts(state: &mut EventState, payload: &str) -> Vec<ProviderPart> {
        match state.consume(payload) {
            Consume::Parts(parts) => parts,
            Consume::Error(err) => panic!("unexpected stream error: {err:?}"),
        }
    }

    #[test]
    fn finish_is_emitted_on_message_stop_not_message_delta() {
        let mut state = EventState::default();
        assert!(consume_parts(
            &mut state,
            r#"{"type":"message_start","message":{"usage":{"input_tokens":7,"output_tokens":1,"cache_read_input_tokens":3,"cache_creation_input_tokens":2}}}"#,
        )
        .is_empty());
        // A still-open tool block (no content_block_stop) and two
        // message_deltas: the latest usage wins, nothing emits.
        consume_parts(
            &mut state,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t1","name":"shell"}}"#,
        );
        consume_parts(
            &mut state,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}"#,
        );
        assert!(consume_parts(
            &mut state,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":3}}"#,
        )
        .is_empty());
        assert!(consume_parts(
            &mut state,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}"#,
        )
        .is_empty());
        // message_stop flushes the open block, then finishes with
        // the latest message_delta usage retained.
        let parts = consume_parts(&mut state, r#"{"type":"message_stop"}"#);
        assert_eq!(
            parts,
            vec![
                ProviderPart::ToolCall {
                    id: "t1".to_string(),
                    name: "shell".to_string(),
                    input: "{}".to_string(),
                    provider_executed: false,
                },
                ProviderPart::Finish {
                    reason: "tool_use".to_string(),
                    // Total spans input + output + both cache
                    // buckets (Go anthropic `toFantasy`): 7+9+3+2.
                    usage: Usage {
                        input_tokens: 7,
                        output_tokens: 9,
                        total_tokens: 21,
                        cache_read_tokens: 3,
                        cache_creation_tokens: 2,
                    },
                },
            ]
        );
        // A second message_stop emits nothing further.
        assert!(consume_parts(&mut state, r#"{"type":"message_stop"}"#).is_empty());
        assert!(state.end_parts().is_empty());
    }

    #[test]
    fn message_stop_without_a_stop_reason_ends_as_an_error() {
        let mut state = EventState::default();
        assert!(consume_parts(&mut state, r#"{"type":"message_stop"}"#).is_empty());
        assert_eq!(
            state.end_parts(),
            vec![ProviderPart::Error(ProviderError::new(
                "provider stream ended without finish"
            ))]
        );
    }

    #[test]
    fn endpoint_url_strips_one_trailing_v1_segment() {
        // Gateway bases ending in /v1 compose a single /v1 (Go
        // TrimSuffix parity for the opencode gateways).
        assert_eq!(
            endpoint_url("https://opencode.ai/zen/v1"),
            "https://opencode.ai/zen/v1/messages"
        );
        assert_eq!(
            endpoint_url("https://opencode.ai/zen/v1/"),
            "https://opencode.ai/zen/v1/messages"
        );
        assert_eq!(
            endpoint_url("https://api.anthropic.com"),
            "https://api.anthropic.com/v1/messages"
        );
        assert_eq!(
            endpoint_url("https://api.anthropic.com/v1"),
            "https://api.anthropic.com/v1/messages"
        );
        // Only one trailing segment is stripped.
        assert_eq!(
            endpoint_url("https://example.com/v1/v1"),
            "https://example.com/v1/v1/messages"
        );
    }

    #[test]
    fn anthropic_vertex_url_builds_publisher_path() {
        // Bare mock base: the full v1 publisher path appends once.
        assert_eq!(
            anthropic_vertex_url("http://127.0.0.1:9", "proj", "us-central1", "claude-x"),
            "http://127.0.0.1:9/v1/projects/proj/locations/us-central1/publishers/anthropic/models/claude-x:streamRawPredict"
        );
        // Google-shaped snapshot base (v1beta1 + google publisher):
        // truncated at /projects/, v1beta1 replaced by v1, publisher
        // swapped to anthropic.
        assert_eq!(
            anthropic_vertex_url(
                "https://eu-aiplatform.googleapis.com/v1beta1/projects/base-proj/locations/eu-west-1/publishers/google/models/gemini-x",
                "base-proj",
                "eu-west-1",
                "claude-x",
            ),
            "https://eu-aiplatform.googleapis.com/v1/projects/base-proj/locations/eu-west-1/publishers/anthropic/models/claude-x:streamRawPredict"
        );
        // Anthropic-shaped base already carrying /v1: no double /v1.
        assert_eq!(
            anthropic_vertex_url(
                "https://us-central1-aiplatform.googleapis.com/v1/projects/proj/locations/us-central1/publishers/anthropic/models/claude-x:streamRawPredict",
                "proj",
                "us-central1",
                "claude-x",
            ),
            "https://us-central1-aiplatform.googleapis.com/v1/projects/proj/locations/us-central1/publishers/anthropic/models/claude-x:streamRawPredict"
        );
        // Bare /v1 base without a projects/ tail: tail appended once.
        assert_eq!(
            anthropic_vertex_url("https://example.com/v1", "proj", "us-central1", "claude-x",),
            "https://example.com/v1/projects/proj/locations/us-central1/publishers/anthropic/models/claude-x:streamRawPredict"
        );
    }

    #[test]
    fn auth_headers_follow_the_configured_style() {
        let provider = AnthropicProvider::new(
            "https://api.anthropic.com".to_string(),
            "key-1".to_string(),
            "claude-x".to_string(),
            8192,
        );
        assert_eq!(
            provider.auth_headers(),
            vec![
                ("anthropic-version".to_string(), "2023-06-01".to_string()),
                ("x-api-key".to_string(), "key-1".to_string()),
            ]
        );
        let bearer = provider.with_auth_style(AnthropicAuthStyle::Bearer);
        assert_eq!(
            bearer.auth_headers(),
            vec![
                ("anthropic-version".to_string(), "2023-06-01".to_string()),
                ("authorization".to_string(), "Bearer key-1".to_string()),
            ]
        );
        // A pre-prefixed key rides verbatim (Go parity).
        let prefixed = AnthropicProvider::new(
            "https://api.anthropic.com".to_string(),
            "Bearer key-2".to_string(),
            "claude-x".to_string(),
            8192,
        )
        .with_auth_style(AnthropicAuthStyle::Bearer);
        assert_eq!(
            prefixed.auth_headers()[1],
            ("authorization".to_string(), "Bearer key-2".to_string())
        );
    }

    #[test]
    fn stream_error_message_falls_back_to_the_error_type() {
        let err = stream_error_part(&json!({
            "type": "error",
            "error": {"type": "api_error"},
        }));
        assert_eq!(err.message, "api_error");
        assert_eq!(err.title, "provider stream error");
        assert!(err.transport_retryable);
    }
}
