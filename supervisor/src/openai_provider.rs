//! OpenAI-compatible streaming provider over
//! [`crate::transport::Transport`]: POSTs `{base_url}/chat/completions`
//! with `stream: true`, maps the persisted transcript's text turns
//! plus the current prompt into `messages`, and decodes the SSE
//! chunk stream into [`ProviderPart`]s (text deltas verbatim per
//! chunk, tool calls accumulated by `index` and emitted just
//! before the finish part).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::proto::{ContentPart, Message};
use crate::provider::{
    Provider, ProviderCtx, ProviderError, ProviderPart, ProviderRequest, ProviderStream, Usage,
};
use crate::transport::{TimeoutBudgets, Transport, parse_error_body};

/// How the API key rides a request: an `Authorization: Bearer`
/// header (the OpenAI-compatible default) or an `api-key` header
/// (Azure OpenAI, whose Go client disables Authorization and sets
/// `Api-Key` to the key).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AuthStyle {
    /// `Authorization: Bearer <key>`.
    #[default]
    Bearer,
    /// `api-key: <key>` (Azure OpenAI).
    ApiKey,
}

/// OpenAI-compatible chat-completions streaming client.
pub struct OpenAiProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    /// Auth header style (Azure: [`AuthStyle::ApiKey`]).
    pub auth: AuthStyle,
    /// Extra query parameters appended to every request URL (the
    /// Azure variant carries `api-version` here).
    pub query: Vec<(String, String)>,
    /// Per-request idle timeout for the transport watchdog;
    /// `None` disables it. Constructors default to the 120s Go
    /// default; resolution from the config snapshot overrides.
    pub request_timeout: Option<Duration>,
}

impl OpenAiProvider {
    /// Builds a provider on the shared process transport.
    pub fn new(base_url: String, api_key: String, model: String) -> Self {
        OpenAiProvider {
            transport: Transport::shared(),
            base_url,
            api_key,
            model,
            auth: AuthStyle::Bearer,
            query: Vec::new(),
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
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
        OpenAiProvider {
            transport,
            base_url,
            api_key,
            model,
            auth: AuthStyle::Bearer,
            query: Vec::new(),
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
        }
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
}

/// Builds a provider on the shared process transport (see
/// [`OpenAiProvider::new`]).
pub fn new(base_url: String, api_key: String, model: String) -> OpenAiProvider {
    OpenAiProvider::new(base_url, api_key, model)
}

/// The default Azure API version (Go `defaultAPIVersion` in
/// `liteprovider/azure/azure.go`).
pub const AZURE_DEFAULT_API_VERSION: &str = "2025-01-01-preview";

/// Normalizes an Azure base URL for the selected deployment and
/// returns `(base_url, query)` ready for the chat client (which
/// appends `/chat/completions`). The Responses variant uses
/// [`azure_responses_base_url`] instead (canonical `/openai/v1`
/// base, no `api-version` query).
///
/// A port of Go's `parseAzureURL` (`liteprovider/azure/azure.go`)
/// widened to the deployment-shaped endpoint this supervisor
/// pins: Azure host shapes (`{resource}.openai.azure.com`,
/// `*.cognitiveservices.azure.com`, `*.services.ai.azure.com`,
/// with or without scheme) canonicalize to
/// `https://{resource}.openai.azure.com`; a bare resource name
/// gains that host. When the path carries no named deployment,
/// `/openai/deployments/{deployment}` is inserted for an empty
/// path (or the Go-canonical `/openai/v1` path), only
/// `{deployment}` is appended to a path ending in a bare
/// `deployments` segment, and `/deployments/{deployment}` is
/// appended to any other path, so a full deployment URL passes
/// through unchanged (never double-appended). An existing query
/// string is preserved and
/// lifted into the returned parameters; `api-version` defaults to
/// [`AZURE_DEFAULT_API_VERSION`] when the base carries none.
pub fn parse_azure_url(base_url: &str, deployment: &str) -> (String, Vec<(String, String)>) {
    let trimmed = base_url.trim();
    // Split off any fragment (never meaningful here), then the
    // query string: its parameters ride the returned vector so
    // the path surgery below never strands them after a segment.
    let without_fragment = trimmed.split('#').next().unwrap_or_default();
    let (without_query, query_text) = match without_fragment.split_once('?') {
        Some((head, query)) => (head, query),
        None => (without_fragment, ""),
    };
    let mut query = parse_query_params(query_text);

    // Scheme + authority + path. A schemeless input is a bare
    // host (or bare resource name): Go prepends `https://`.
    let (scheme, rest, had_scheme) = match without_query.split_once("://") {
        Some((scheme, rest)) => (scheme.to_ascii_lowercase(), rest, true),
        None => ("https".to_string(), without_query, false),
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, String::new()),
    };
    let authority = canonical_azure_host(authority, had_scheme);
    let path = azure_deployment_path(&path, deployment);
    let base = format!("{scheme}://{authority}{path}");

    // Ensure api-version (Go wires it as a query param on every
    // Azure chat request): an explicit value in the base wins,
    // an empty one falls back to the default.
    match query.iter_mut().find(|(name, _)| name == "api-version") {
        Some((_, value)) => {
            if value.is_empty() {
                *value = AZURE_DEFAULT_API_VERSION.to_string();
            }
        }
        None => query.push((
            "api-version".to_string(),
            AZURE_DEFAULT_API_VERSION.to_string(),
        )),
    }
    (base, query)
}

/// Canonicalizes an Azure resource authority (Go
/// `azureURLPattern`): `{resource}.openai.azure.com`,
/// `{resource}.cognitiveservices.azure.com`, and
/// `{resource}.services.ai.azure.com` all become
/// `{resource}.openai.azure.com` (any port preserved). A
/// schemeless single-label resource name gains the canonical
/// host. Anything else (already-canonical hosts, mock
/// `127.0.0.1:port`/`localhost:port` bases, custom gateways)
/// passes through unchanged.
fn canonical_azure_host(authority: &str, had_scheme: bool) -> String {
    if authority.contains('@') {
        // Userinfo is rejected at URL validation downstream;
        // never canonicalize (or echo) credential-shaped input.
        return authority.to_string();
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) => (host, format!(":{port}")),
        None => (authority, String::new()),
    };
    let lower = host.to_ascii_lowercase();
    if let Some(resource) = azure_resource_name(&lower) {
        return format!("{resource}.openai.azure.com{port}");
    }
    if !had_scheme && !lower.is_empty() && !lower.contains('.') {
        // Bare resource name (`myres`): Go would produce a bare
        // `https://myres` host, which can never reach Azure; the
        // canonical resource host is the usable reading. Schemed
        // single-label hosts (`http://localhost:9`) are explicit
        // gateways and pass through untouched.
        return format!("{lower}.openai.azure.com{port}");
    }
    authority.to_string()
}

/// The single-label resource name of an Azure host
/// (`{resource}.openai.azure.com` and friends), when the host
/// has that shape.
fn azure_resource_name(lower_host: &str) -> Option<String> {
    for suffix in [
        ".openai.azure.com",
        ".cognitiveservices.azure.com",
        ".services.ai.azure.com",
    ] {
        if let Some(resource) = lower_host.strip_suffix(suffix)
            && !resource.is_empty()
            && !resource.contains('.')
        {
            return Some(resource.to_string());
        }
    }
    None
}

/// Base URL for the Azure Responses client: Go's `parseAzureURL`
/// canonical form `https://{resource}.openai.azure.com/openai/v1`
/// for Azure-shaped hosts (any port preserved; the client
/// appends `/responses`, composing exactly one
/// `/openai/v1/responses`). Non-Azure bases (mock servers,
/// custom gateways) pass through with scheme and path intact
/// (Go returns them unchanged); any query string is dropped,
/// since the Responses variant carries no `api-version`.
pub fn azure_responses_base_url(base_url: &str) -> String {
    let trimmed = base_url.trim();
    let without_fragment = trimmed.split('#').next().unwrap_or_default();
    let without_query = without_fragment.split('?').next().unwrap_or_default();
    let (scheme, rest, had_scheme) = match without_query.split_once("://") {
        Some((scheme, rest)) => (scheme.to_ascii_lowercase(), rest, true),
        None => ("https".to_string(), without_query, false),
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, String::new()),
    };
    if authority.contains('@') {
        // Userinfo is rejected at URL validation downstream;
        // never canonicalize credential-shaped input.
        return format!("{scheme}://{authority}{}", path.trim_end_matches('/'));
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) => (host, format!(":{port}")),
        None => (authority, String::new()),
    };
    let lower = host.to_ascii_lowercase();
    let resource = azure_resource_name(&lower).or_else(|| {
        if !had_scheme && !lower.is_empty() && !lower.contains('.') {
            Some(lower.clone())
        } else {
            None
        }
    });
    match resource {
        Some(resource) => format!("https://{resource}.openai.azure.com{port}/openai/v1"),
        None => format!("{scheme}://{authority}{}", path.trim_end_matches('/')),
    }
}

/// The deployment path for an Azure base: passthrough when the
/// path already carries `/deployments/` (a named deployment),
/// only `{deployment}` appended when the path ends in a bare
/// `deployments` segment (the insertion point — appending a
/// second `deployments` segment would 404), `/openai/
/// deployments/{deployment}` for an empty path or the
/// Go-canonical `/openai/v1`, and `/deployments/{deployment}`
/// appended to any other path. An empty deployment leaves the
/// path untouched.
fn azure_deployment_path(path: &str, deployment: &str) -> String {
    let path = path.trim_end_matches('/');
    if path.contains("/deployments/") || deployment.is_empty() {
        return path.to_string();
    }
    let deployment = encode_path_segment(deployment);
    if path.ends_with("/deployments") {
        return format!("{path}/{deployment}");
    }
    match path {
        "" | "/openai/v1" | "/openai" => format!("/openai/deployments/{deployment}"),
        _ => format!("{path}/deployments/{deployment}"),
    }
}

/// Percent-encodes one URL path segment (unreserved bytes pass
/// through, everything else becomes `%XX`).
fn encode_path_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Parses a query string into ordered `(name, value)` pairs,
/// percent-decoding both sides; a bare flag yields an empty
/// value, and empty segments are skipped.
fn parse_query_params(query_text: &str) -> Vec<(String, String)> {
    let mut params = Vec::new();
    for pair in query_text.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        params.push((percent_decode(name), percent_decode(value)));
    }
    params
}

/// Decodes `%XX` escapes (and `+` as space, per form encoding);
/// invalid escapes pass through verbatim.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or_default();
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => {
                        out.push(byte);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl Provider for OpenAiProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let query = self.query.clone();
        let mut headers: Vec<(String, String)> = Vec::new();
        if !self.api_key.is_empty() {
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
        let mut body = json!({
            "model": self.model,
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": build_messages(&req.messages, &req.prompt),
        });
        if !req.tools.is_empty() {
            body["tools"] = json!(
                req.tools
                    .iter()
                    .map(|tool| json!({
                        "type": "function",
                        "function": {
                            "name": tool.name,
                            "description": tool.description,
                            "parameters": tool.input_schema,
                        },
                    }))
                    .collect::<Vec<_>>()
            );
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
                        Ok(payload) => {
                            if payload.trim() == "[DONE]" {
                                break;
                            }
                            match state.consume(&payload) {
                                Consume::Parts(parts) => {
                                    for part in parts {
                                        yield part;
                                    }
                                }
                                Consume::Error(err) => {
                                    yield ProviderPart::Error(err);
                                    return;
                                }
                            }
                        }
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

/// Builds the wire `messages`: transcript text turns, assistant
/// `tool_calls` (from `ToolCall` parts), and tool results as
/// `role: "tool"` messages (from `ToolResult` parts on `tool`
/// messages or embedded in an assistant turn), followed by the
/// current prompt as a final user turn when non-empty. The
/// transcript predates this turn's user message on step 1 (so
/// the prompt turn is appended); on later tool-loop steps the
/// user turn already rides in the transcript and the prompt is
/// empty, so nothing is appended.
fn build_messages(transcript: &[Message], prompt: &str) -> Vec<Value> {
    let mut messages: Vec<Value> = Vec::new();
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
                    messages.push(tool_result_message(result));
                }
            }
            "user" | "assistant" => {
                if message.role == "assistant" && !calls.is_empty() {
                    let mut object = json!({"role": "assistant"});
                    if !text.is_empty() {
                        object["content"] = json!(text);
                    }
                    object["tool_calls"] = json!(
                        calls
                            .iter()
                            .map(|call| json!({
                                "id": call.id,
                                "type": "function",
                                "function": {
                                    "name": call.name,
                                    "arguments": call.input,
                                },
                            }))
                            .collect::<Vec<_>>()
                    );
                    messages.push(object);
                } else if !text.is_empty() {
                    messages.push(json!({"role": message.role, "content": text}));
                }
                for result in results {
                    messages.push(tool_result_message(result));
                }
            }
            _ => {}
        }
    }
    if !prompt.is_empty() {
        messages.push(json!({"role": "user", "content": prompt}));
    }
    messages
}

/// One OpenAI tool-result message for a persisted result.
fn tool_result_message(result: &crate::proto::ToolResult) -> Value {
    json!({
        "role": "tool",
        "tool_call_id": result.tool_call_id,
        "content": result.content,
    })
}

/// Accumulates one streaming step's tool calls and finish state.
#[derive(Default)]
struct ChunkState {
    /// First-seen order of tool-call indices.
    order: Vec<i64>,
    calls: Vec<AccumulatedCall>,
    finish_reason: Option<String>,
    usage: Usage,
}

struct AccumulatedCall {
    index: i64,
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
    /// (text deltas; tool calls wait for the finish).
    fn consume(&mut self, payload: &str) -> Consume {
        let chunk: Value = match serde_json::from_str(payload) {
            Ok(chunk) => chunk,
            Err(err) => {
                return Consume::Error(ProviderError::new(format!("parse provider chunk: {err}")));
            }
        };
        // A mid-stream {"error":{...}} chunk ends the step as an
        // error part (status 0: no HTTP response carried it).
        if let Some(error) = chunk.get("error").filter(|error| !error.is_null()) {
            let _ = error;
            let (message, _error_type) = parse_error_body(payload.as_bytes());
            let message = if message.is_empty() {
                payload.trim().to_string()
            } else {
                message
            };
            return Consume::Error(ProviderError::new(message));
        }
        if let Some(usage) = chunk.get("usage").and_then(Value::as_object) {
            self.usage = Usage {
                input_tokens: usage
                    .get("prompt_tokens")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
                output_tokens: usage
                    .get("completion_tokens")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
                total_tokens: usage
                    .get("total_tokens")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
            };
        }
        let mut parts = Vec::new();
        let Some(choices) = chunk.get("choices").and_then(Value::as_array) else {
            return Consume::Parts(parts);
        };
        for choice in choices {
            if let Some(reason) = choice
                .get("finish_reason")
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
            {
                self.finish_reason = Some(reason.to_string());
            }
            let Some(delta) = choice.get("delta").and_then(Value::as_object) else {
                continue;
            };
            if let Some(text) = delta_text(delta.get("content"))
                && !text.is_empty()
            {
                parts.push(ProviderPart::Text(text));
            }
            if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
                for tool_call in tool_calls {
                    self.accumulate(tool_call);
                }
            }
        }
        Consume::Parts(parts)
    }

    /// Accumulates one `delta.tool_calls[]` fragment by `index`:
    /// id, name, and arguments all concatenate across chunks.
    fn accumulate(&mut self, fragment: &Value) {
        let index = fragment.get("index").and_then(Value::as_i64).unwrap_or(0);
        let position = match self.calls.iter().position(|call| call.index == index) {
            Some(position) => position,
            None => {
                self.order.push(index);
                self.calls.push(AccumulatedCall {
                    index,
                    id: String::new(),
                    name: String::new(),
                    input: String::new(),
                });
                self.calls.len() - 1
            }
        };
        let call = &mut self.calls[position];
        if let Some(id) = fragment.get("id").and_then(Value::as_str) {
            call.id.push_str(id);
        }
        if let Some(function) = fragment.get("function").and_then(Value::as_object) {
            if let Some(name) = function.get("name").and_then(Value::as_str) {
                call.name.push_str(name);
            }
            if let Some(arguments) = function.get("arguments").and_then(Value::as_str) {
                call.input.push_str(arguments);
            }
        }
    }

    /// The closing parts for a stream that reached EOF/`[DONE]`.
    ///
    /// With a finish reason: every accumulated tool call
    /// (first-seen order), then the finish with the mapped reason
    /// and usage.
    ///
    /// Without one the stream was truncated, which is an error —
    /// never a synthesized success. The one Go exception
    /// (`chat.go`'s missing-finish handling): when tool calls were
    /// accumulated and every call's arguments are valid non-empty
    /// JSON, the finish is synthesized as `tool_use`; a missing
    /// finish with no tool calls, or with any empty/invalid-JSON
    /// arguments, ends the step with an error part instead.
    fn finish_parts(&self) -> Vec<ProviderPart> {
        if self.finish_reason.is_none() {
            let valid_tool_calls = !self.order.is_empty()
                && self.calls.iter().all(|call| {
                    !call.input.is_empty() && serde_json::from_str::<Value>(&call.input).is_ok()
                });
            if !valid_tool_calls {
                return vec![ProviderPart::Error(ProviderError::new(
                    "provider stream ended without finish",
                ))];
            }
        }
        let mut parts = Vec::new();
        for index in &self.order {
            if let Some(call) = self.calls.iter().find(|call| call.index == *index) {
                parts.push(ProviderPart::ToolCall {
                    id: call.id.clone(),
                    name: call.name.clone(),
                    input: call.input.clone(),
                });
            }
        }
        let reason = match self.finish_reason.as_deref() {
            Some("stop") => "end_turn".to_string(),
            Some("tool_calls") | Some("function_call") => "tool_use".to_string(),
            Some("length") => "max_tokens".to_string(),
            Some("content_filter") => "content_filter".to_string(),
            // Unknown reasons pass through verbatim; the
            // supervisor owns the "provider stopped" mapping.
            Some(other) => other.to_string(),
            // Only reachable with valid-JSON tool calls (the
            // truncation guard above returned otherwise).
            None => "tool_use".to_string(),
        };
        parts.push(ProviderPart::Finish {
            reason,
            usage: self.usage.clone(),
        });
        parts
    }
}

/// Reads a `delta.content` value: a plain string, or (some
/// compatible providers) an array of text fragments.
fn delta_text(content: Option<&Value>) -> Option<String> {
    match content {
        Some(Value::String(text)) => Some(text.clone()),
        Some(Value::Array(parts)) => {
            let mut text = String::new();
            for part in parts {
                if let Some(fragment) = part.get("text").and_then(Value::as_str) {
                    text.push_str(fragment);
                }
            }
            Some(text)
        }
        _ => None,
    }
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
    fn missing_finish_without_valid_tool_calls_is_an_error_not_a_finish() {
        // A truncated stream (EOF/[DONE] with no finish_reason and
        // no tool calls) must not synthesize a successful finish.
        let state = ChunkState::default();
        assert_eq!(
            state.finish_parts(),
            vec![ProviderPart::Error(ProviderError::new(
                "provider stream ended without finish"
            ))]
        );
    }

    #[test]
    fn missing_finish_with_valid_json_tool_calls_synthesizes_tool_use() {
        // The Go exception: accumulated tool calls whose arguments
        // are all valid JSON synthesize a tool_use finish.
        let mut state = ChunkState::default();
        state.consume(
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"shell","arguments":"{\"command\":\"ls\"}"}}]}}]}"#,
        );
        let parts = state.finish_parts();
        assert_eq!(
            parts,
            vec![
                ProviderPart::ToolCall {
                    id: "c1".to_string(),
                    name: "shell".to_string(),
                    input: "{\"command\":\"ls\"}".to_string(),
                },
                ProviderPart::finish("tool_use"),
            ]
        );

        // Any empty or invalid-JSON arguments poison the exception:
        // the truncated stream is an error with no tool-call parts.
        for bad_args in ["", "{", "not json"] {
            let mut state = ChunkState::default();
            let payload = json!({
                "choices": [{"delta": {"tool_calls": [{
                    "index": 0,
                    "id": "c1",
                    "function": {"name": "shell", "arguments": bad_args},
                }]}}],
            })
            .to_string();
            state.consume(&payload);
            assert_eq!(
                state.finish_parts(),
                vec![ProviderPart::Error(ProviderError::new(
                    "provider stream ended without finish"
                ))],
                "args {bad_args:?} must not synthesize a finish"
            );
        }
    }

    #[test]
    fn finish_reason_mapping_matches_the_supervisor_contract() {
        let mut state = ChunkState {
            finish_reason: Some("stop".to_string()),
            ..Default::default()
        };
        assert_eq!(
            state.finish_parts().last(),
            Some(&ProviderPart::finish("end_turn"))
        );
        state.finish_reason = Some("length".to_string());
        assert_eq!(
            state.finish_parts().last(),
            Some(&ProviderPart::finish("max_tokens"))
        );
        state.finish_reason = Some("weird_new_reason".to_string());
        assert_eq!(
            state.finish_parts().last(),
            Some(&ProviderPart::finish("weird_new_reason"))
        );
    }

    #[test]
    fn parse_azure_url_normalizes_bare_hosts_and_inserts_deployment() {
        // Bare host (Go azureURLPattern shape): deployment path added.
        let (base, query) = parse_azure_url("myres.openai.azure.com", "gpt-4o");
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/gpt-4o"
        );
        assert_eq!(
            query,
            vec![("api-version".to_string(), "2025-01-01-preview".to_string())]
        );
        // Bare resource name -> canonical azure host.
        let (base, _) = parse_azure_url("myres", "gpt-4o");
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/gpt-4o"
        );
        // Other azure suffixes canonicalize to openai.azure.com (Go).
        let (base, _) = parse_azure_url("https://myres.cognitiveservices.azure.com", "gpt-4o");
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/gpt-4o"
        );
        // Go-canonical /openai/v1 base takes the deployment path too.
        let (base, _) = parse_azure_url("https://myres.openai.azure.com/openai/v1", "gpt-4o");
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/gpt-4o"
        );
        // Plain http base (mock/custom gateways): deployment appended.
        let (base, _) = parse_azure_url("http://127.0.0.1:9", "gpt-4o-mini");
        assert_eq!(base, "http://127.0.0.1:9/openai/deployments/gpt-4o-mini");
        let (base, _) = parse_azure_url("http://localhost:9/v1", "gpt-4o-mini");
        assert_eq!(base, "http://localhost:9/v1/deployments/gpt-4o-mini");
    }

    #[test]
    fn parse_azure_url_full_deployment_url_passthrough_without_double_append() {
        let full = "https://myres.openai.azure.com/openai/deployments/dep1";
        let (base, query) = parse_azure_url(full, "gpt-4o");
        assert_eq!(base, full);
        assert_eq!(
            query,
            vec![("api-version".to_string(), "2025-01-01-preview".to_string())]
        );
        // Idempotent: re-parsing the normalized base changes nothing.
        let (base2, query2) = parse_azure_url(&base, "gpt-4o");
        assert_eq!(base2, base);
        assert_eq!(query2, query);

        // An explicit api-version in the base query wins and is not
        // duplicated; unrelated query params survive.
        let (base, query) = parse_azure_url(
            "https://myres.openai.azure.com/openai/deployments/dep1?api-version=2024-10-21&x=1",
            "gpt-4o",
        );
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/dep1"
        );
        assert_eq!(
            query,
            vec![
                ("api-version".to_string(), "2024-10-21".to_string()),
                ("x".to_string(), "1".to_string()),
            ]
        );
        // Missing api-version is added alongside preserved params.
        let (_, query) = parse_azure_url("https://myres.openai.azure.com?x=1", "gpt-4o");
        assert_eq!(
            query,
            vec![
                ("x".to_string(), "1".to_string()),
                ("api-version".to_string(), "2025-01-01-preview".to_string()),
            ]
        );
    }

    #[test]
    fn parse_azure_url_bare_deployments_segment_shape_table() {
        // Every base shape lands on exactly one deployment
        // segment: a path ending in a bare `deployments` segment
        // is the insertion point (only `{deployment}` appended),
        // never a second `deployments` segment.
        let cases: [(&str, &str); 8] = [
            (
                "myres.openai.azure.com",
                "https://myres.openai.azure.com/openai/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/openai",
                "https://myres.openai.azure.com/openai/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/openai/",
                "https://myres.openai.azure.com/openai/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/openai/deployments",
                "https://myres.openai.azure.com/openai/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/openai/deployments/",
                "https://myres.openai.azure.com/openai/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/deployments",
                "https://myres.openai.azure.com/deployments/gpt-4o",
            ),
            (
                "https://myres.openai.azure.com/openai/deployments/dep1",
                "https://myres.openai.azure.com/openai/deployments/dep1",
            ),
            (
                "https://myres.openai.azure.com/v1/deployments",
                "https://myres.openai.azure.com/v1/deployments/gpt-4o",
            ),
        ];
        for (input, expected) in cases {
            let (base, query) = parse_azure_url(input, "gpt-4o");
            assert_eq!(base, expected, "input {input}");
            assert_eq!(
                query,
                vec![("api-version".to_string(), "2025-01-01-preview".to_string())],
                "input {input}"
            );
            assert!(
                !base.contains("deployments/deployments"),
                "input {input} must not double-append: {base}"
            );
        }

        // Full deployment URL with a query and a trailing slash:
        // deployment preserved, trailing slash dropped, explicit
        // api-version kept.
        let (base, query) = parse_azure_url(
            "https://myres.openai.azure.com/openai/deployments/dep1/?api-version=2024-10-21",
            "gpt-4o",
        );
        assert_eq!(
            base,
            "https://myres.openai.azure.com/openai/deployments/dep1"
        );
        assert_eq!(
            query,
            vec![("api-version".to_string(), "2024-10-21".to_string())]
        );
    }
}
