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

/// OpenAI-compatible chat-completions streaming client.
pub struct OpenAiProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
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
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
        }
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

impl Provider for OpenAiProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let mut headers: Vec<(String, String)> = Vec::new();
        if !self.api_key.is_empty() {
            headers.push((
                "authorization".to_string(),
                format!("Bearer {}", self.api_key),
            ));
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
}
