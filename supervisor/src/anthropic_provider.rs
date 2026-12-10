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
//! the P2 contract: thinking/server-tool blocks are ignored,
//! unknown events and delta types are skipped silently, and a
//! stream that ends without `message_delta` simply ends (the
//! supervisor's EOF rule turns that into a failure).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::proto::{ContentPart, Message};
use crate::provider::{
    Provider, ProviderCtx, ProviderError, ProviderPart, ProviderRequest, ProviderStream, Usage,
};
use crate::transport::Transport;

/// Anthropic Messages streaming client.
pub struct AnthropicProvider {
    pub transport: Arc<Transport>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    pub max_tokens: i64,
}

impl AnthropicProvider {
    /// Builds a provider on the shared process transport.
    pub fn new(base_url: String, api_key: String, model: String, max_tokens: i64) -> Self {
        AnthropicProvider {
            transport: Transport::shared(),
            base_url,
            api_key,
            model,
            max_tokens,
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
        }
    }
}

/// Builds a provider on the shared process transport (see
/// [`AnthropicProvider::new`]).
pub fn new(base_url: String, api_key: String, model: String, max_tokens: i64) -> AnthropicProvider {
    AnthropicProvider::new(base_url, api_key, model, max_tokens)
}

impl Provider for AnthropicProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = format!("{}/v1/messages", self.base_url.trim_end_matches('/'));
        let headers: Vec<(String, String)> = vec![
            ("x-api-key".to_string(), self.api_key.clone()),
            ("anthropic-version".to_string(), "2023-06-01".to_string()),
        ];
        let body = json!({
            "model": self.model,
            "max_tokens": self.max_tokens,
            "stream": true,
            "messages": build_messages(&req.messages, &req.prompt),
        });
        Box::pin(async move {
            let mut sse = transport.post_sse(url, headers, body, &token).await?;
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
            });
            Ok(stream)
        })
    }
}

/// Builds the wire `messages`: each transcript turn's text parts
/// concatenated (user/assistant turns only; every other part type
/// is skipped in P2) followed by the current prompt as a final
/// user turn. The transcript predates this turn's user message,
/// so the final turn is always appended.
fn build_messages(transcript: &[Message], prompt: &str) -> Vec<Value> {
    let mut messages: Vec<Value> = Vec::new();
    for message in transcript {
        if message.role != "user" && message.role != "assistant" {
            continue;
        }
        let mut text = String::new();
        for part in &message.parts {
            if let ContentPart::Text(text_part) = part {
                text.push_str(&text_part.text);
            }
        }
        if !text.is_empty() {
            messages.push(json!({"role": message.role, "content": text}));
        }
    }
    messages.push(json!({"role": "user", "content": prompt}));
    messages
}

/// One in-flight `tool_use` content block.
struct AccumulatingBlock {
    id: String,
    name: String,
    input: String,
}

/// Accumulates one streaming step's usage, tool blocks, and
/// finish state.
#[derive(Default)]
struct EventState {
    input_tokens: i64,
    output_tokens: i64,
    blocks: HashMap<i64, AccumulatingBlock>,
    finish_emitted: bool,
}

enum Consume {
    Parts(Vec<ProviderPart>),
    Error(ProviderError),
}

impl EventState {
    /// Folds one SSE `data:` payload into parts to emit now.
    /// Unknown event types, unknown delta types, and malformed
    /// payloads are skipped silently.
    fn consume(&mut self, payload: &str) -> Consume {
        let event: Value = match serde_json::from_str(payload) {
            Ok(event) => event,
            Err(_) => return Consume::Parts(Vec::new()),
        };
        let mut parts = Vec::new();
        match event.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" => {
                if let Some(input_tokens) = event
                    .get("message")
                    .and_then(|message| message.get("usage"))
                    .and_then(|usage| usage.get("input_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.input_tokens = input_tokens;
                }
            }
            "content_block_start" => {
                let index = event.get("index").and_then(Value::as_i64).unwrap_or(0);
                if let Some(block) = event.get("content_block")
                    && block.get("type").and_then(Value::as_str) == Some("tool_use")
                {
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
                        },
                    );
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
                        _ => {}
                    }
                }
            }
            "content_block_stop" => {
                let index = event.get("index").and_then(Value::as_i64).unwrap_or(0);
                if let Some(block) = self.blocks.remove(&index) {
                    parts.push(ProviderPart::ToolCall {
                        id: block.id,
                        name: block.name,
                        input: block.input,
                    });
                }
            }
            "message_delta" => {
                if let Some(output_tokens) = event
                    .get("usage")
                    .and_then(|usage| usage.get("output_tokens"))
                    .and_then(Value::as_i64)
                {
                    self.output_tokens = output_tokens;
                }
                let stop_reason = event
                    .get("delta")
                    .and_then(|delta| delta.get("stop_reason"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !stop_reason.is_empty() && !self.finish_emitted {
                    self.finish_emitted = true;
                    parts.push(ProviderPart::Finish {
                        reason: map_stop_reason(stop_reason),
                        usage: Usage {
                            input_tokens: self.input_tokens,
                            output_tokens: self.output_tokens,
                            total_tokens: self.input_tokens + self.output_tokens,
                        },
                    });
                }
            }
            "error" => {
                return Consume::Error(stream_error_part(&event));
            }
            // "ping", "message_stop", and every unknown event type
            // are ignored.
            _ => {}
        }
        Consume::Parts(parts)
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
