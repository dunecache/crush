//! HTTP transport for provider calls: a reqwest client that POSTs
//! JSON and streams Server-Sent Events back as decoded `data:`
//! payloads.
//!
//! A port of Go's `internal/agent/liteprovider/transport`
//! (`ErrorFromResponse` + `parseErrorBody`) and the SSE decoder in
//! `internal/agent/liteprovider/sse`: comment keepalives are
//! skipped, multi-line `data:` joins with `\n`, CRLF is handled,
//! `[DONE]` is yielded verbatim for the caller to stop on, and
//! error bodies are capped at 64 KiB. Sends (and stream reads) race
//! the run's cancellation token; a cancellation failure is never
//! marked transport-retryable.

use std::pin::Pin;
use std::sync::{Arc, OnceLock};

use futures_core::Stream;
use futures_util::StreamExt;
use serde_json::Value;

use crate::provider::ProviderError;
use crate::supervisor::CancellationToken;

/// Cap on error response bodies read into a [`ProviderError`]
/// (mirrors the 64 KiB drain limit in Go's transport helpers).
pub const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// One decoded SSE stream: each item is one event's `data:`
/// payload (multi-line data joined with `\n`), or the failure
/// that ended the stream.
pub type SseStream = Pin<Box<dyn Stream<Item = Result<String, ProviderError>> + Send>>;

/// Shared HTTP transport: one reqwest client per process via
/// [`Transport::shared`], or a private one via [`Transport::new`].
pub struct Transport {
    pub client: reqwest::Client,
}

impl Transport {
    /// Builds a transport with its own reqwest client.
    pub fn new() -> Self {
        Transport {
            client: reqwest::Client::new(),
        }
    }

    /// The process-wide shared transport (one client, pooled
    /// connections), built on first use.
    pub fn shared() -> Arc<Transport> {
        static SHARED: OnceLock<Arc<Transport>> = OnceLock::new();
        SHARED.get_or_init(|| Arc::new(Transport::new())).clone()
    }

    /// POSTs `body` as JSON to `url` with `headers`, racing the
    /// send against `token`, and streams the response's SSE
    /// `data:` payloads. A non-2xx response becomes a
    /// [`ProviderError::http`] built from the (capped) body, the
    /// status title, and the response headers (lowercased).
    pub async fn post_sse(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Value,
        token: &CancellationToken,
    ) -> Result<SseStream, ProviderError> {
        // Serialized by hand: the brief's reqwest feature set
        // (`stream`, `rustls-tls`) excludes the `json` feature.
        let body_text = serde_json::to_string(&body)
            .map_err(|err| ProviderError::new(format!("serialize request body: {err}")))?;
        let mut request = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .body(body_text);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let send = request.send();
        tokio::pin!(send);
        let response = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(cancelled_error()),
            result = &mut send => match result {
                Ok(response) => response,
                Err(err) => return Err(send_error(err, token)),
            },
        };

        let status = response.status();
        if !status.is_success() {
            return Err(self.read_error(response, token).await);
        }

        let token = token.clone();
        let stream: SseStream = Box::pin(async_stream::stream! {
            let mut byte_stream = response.bytes_stream();
            let mut parser = SseParser::default();
            loop {
                let next = tokio::select! {
                    biased;
                    _ = token.cancelled() => None,
                    item = byte_stream.next() => Some(item),
                };
                let Some(item) = next else {
                    if token.is_cancelled() {
                        yield Err(cancelled_error());
                    }
                    break;
                };
                match item {
                    Some(Ok(chunk)) => {
                        for payload in parser.push_chunk(&chunk) {
                            yield Ok(payload);
                        }
                    }
                    Some(Err(err)) => {
                        yield Err(stream_error(err, &token));
                        break;
                    }
                    None => break,
                }
            }
            for payload in parser.finish() {
                yield Ok(payload);
            }
        });
        Ok(stream)
    }

    /// Reads a non-2xx response (at most [`MAX_ERROR_BODY_BYTES`])
    /// into an HTTP provider error.
    async fn read_error(
        &self,
        mut response: reqwest::Response,
        token: &CancellationToken,
    ) -> ProviderError {
        let status = response.status();
        let status_code = status.as_u16();
        let headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_ascii_lowercase(),
                    value.to_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        let mut body: Vec<u8> = Vec::new();
        loop {
            if body.len() >= MAX_ERROR_BODY_BYTES {
                break;
            }
            let chunk = tokio::select! {
                biased;
                _ = token.cancelled() => return cancelled_error(),
                chunk = response.chunk() => chunk,
            };
            match chunk {
                Ok(Some(bytes)) => {
                    let remaining = MAX_ERROR_BODY_BYTES - body.len();
                    body.extend_from_slice(&bytes[..bytes.len().min(remaining)]);
                }
                Ok(None) => break,
                Err(err) => {
                    return ProviderError {
                        title: title_for_status(status_code),
                        message: format!("{err}"),
                        status: status_code,
                        headers,
                        transport_retryable: false,
                    };
                }
            }
        }
        let (mut message, _error_type) = parse_error_body(&body);
        if message.is_empty() {
            message = status.as_str().to_string();
        }
        ProviderError::http(status_code, title_for_status(status_code), message, headers)
    }
}

impl Default for Transport {
    fn default() -> Self {
        Transport::new()
    }
}

/// The cancellation failure. Never transport-retryable: the caller
/// aborted on purpose (Task 1 review carry-forward).
fn cancelled_error() -> ProviderError {
    ProviderError::new("request canceled")
}

/// Maps a failed send. Cancellation wins over the underlying error
/// (and is never retryable); genuine connect/timeout failures are
/// transport-retryable, everything else is not.
fn send_error(err: reqwest::Error, token: &CancellationToken) -> ProviderError {
    if token.is_cancelled() {
        return cancelled_error();
    }
    let retryable = err.is_connect() || err.is_timeout();
    ProviderError {
        title: String::new(),
        message: format!("{err}"),
        status: 0,
        headers: Vec::new(),
        transport_retryable: retryable,
    }
}

/// Maps a mid-stream body failure the same way as a failed send.
fn stream_error(err: reqwest::Error, token: &CancellationToken) -> ProviderError {
    if token.is_cancelled() {
        return cancelled_error();
    }
    ProviderError {
        title: String::new(),
        message: format!("{err}"),
        status: 0,
        headers: Vec::new(),
        transport_retryable: true,
    }
}

/// Short banner title for an HTTP status (fantasy's
/// `ErrorTitleForStatusCode` subset the P2 brief pins).
pub fn title_for_status(status: u16) -> String {
    match status {
        401 => "Unauthorized".to_string(),
        403 => "Forbidden".to_string(),
        404 => "Not Found".to_string(),
        408 => "Request Timeout".to_string(),
        409 => "Conflict".to_string(),
        429 => "Too Many Requests".to_string(),
        _ => "Provider error".to_string(),
    }
}

/// Parses a provider error body into `(message, error_type)`,
/// porting Go's `parseErrorBody`: the Anthropic envelope
/// (`{"type":"error","error":{...}}`), the OpenAI envelope
/// (`{"error":{...}}` or `{"error":"..."}`), a flat
/// `{"message":...}` object, else the trimmed raw body.
pub fn parse_error_body(body: &[u8]) -> (String, String) {
    let trimmed = trim_ascii(body);
    if trimmed.is_empty() {
        return (String::new(), String::new());
    }
    let raw_text = || String::from_utf8_lossy(trimmed).trim().to_string();
    let Ok(value) = serde_json::from_slice::<Value>(trimmed) else {
        return (raw_text(), String::new());
    };
    let Some(object) = value.as_object() else {
        return (raw_text(), String::new());
    };

    // Anthropic: {"type":"error","error":{"type":"...","message":"..."}}.
    if object.get("type").and_then(Value::as_str) == Some("error")
        && let Some(error) = object.get("error").and_then(Value::as_object)
    {
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let error_type = error
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !message.is_empty() || !error_type.is_empty() {
            return (message.to_string(), error_type.to_string());
        }
    }

    // OpenAI and compatible: {"error":{"message":"...","type":"...","code":"..."}}.
    if let Some(error) = object.get("error") {
        if let Some(message) = error.as_str() {
            return (message.to_string(), String::new());
        }
        if let Some(error_object) = error.as_object() {
            let (message, error_type) = flat_error_fields(error_object);
            return (message, error_type);
        }
    }

    // A flat error object: {"message":"...","type":"...","code":"..."}.
    // Go gates this branch on message/type only (never on `code`
    // alone), so a code-only body falls through to the raw text.
    let (message, error_type) = flat_error_fields(object);
    let type_field = object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !message.is_empty() || !type_field.is_empty() {
        return (message, error_type);
    }

    (raw_text(), String::new())
}

/// Reads `message`/`type`/`code` off a flat error object (Go's
/// `openAIErrorBody`): the type is the object's `type` when
/// present, else its `code` (string codes verbatim, other JSON
/// scalars in compact form, as Go's `CodeString` renders them).
fn flat_error_fields(object: &serde_json::Map<String, Value>) -> (String, String) {
    let message = object
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let error_type = object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let error_type = if !error_type.is_empty() {
        error_type
    } else {
        match object.get("code") {
            Some(Value::String(code)) => code.clone(),
            Some(Value::Null) => "null".to_string(),
            Some(code) => code.to_string(),
            None => String::new(),
        }
    };
    (message, error_type)
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or(start, |pos| pos + 1);
    &bytes[start..end]
}

/// Incremental SSE decoder (Go `sse.Decoder`): buffers bytes until
/// a `\n` arrives (so a line split across TCP writes, even mid-
/// UTF-8, still parses), joins multi-line `data:` with `\n`, and
/// skips comment keepalives. Only data payloads surface.
#[derive(Default)]
struct SseParser {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    has_data: bool,
}

impl SseParser {
    /// Feeds one network chunk; returns the payloads of every
    /// event the chunk completed.
    fn push_chunk(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(pos) = self.buffer.iter().position(|b| *b == b'\n') {
            let mut line: Vec<u8> = self.buffer.drain(..=pos).collect();
            line.pop(); // the '\n'
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if let Some(payload) = self.consume_line(&line) {
                events.push(payload);
            }
        }
        events
    }

    /// Flushes at stream end: a final unterminated line still
    /// counts (Go's `readLine` EOF rule), and a pending event
    /// without its blank-line terminator still flushes.
    fn finish(&mut self) -> Vec<String> {
        let mut events = Vec::new();
        if !self.buffer.is_empty() {
            let line: Vec<u8> = std::mem::take(&mut self.buffer);
            if let Some(payload) = self.consume_line(&line) {
                events.push(payload);
            }
        }
        if let Some(payload) = self.flush_event() {
            events.push(payload);
        }
        events
    }

    /// Consumes one line; returns the flushed payload when the
    /// line is the blank event terminator.
    fn consume_line(&mut self, line: &[u8]) -> Option<String> {
        if line.is_empty() {
            return self.flush_event();
        }
        let text = String::from_utf8_lossy(line);
        if text.starts_with(':') {
            // Comment keepalive: ignored per the SSE spec.
            return None;
        }
        let (field, value) = match text.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (text.as_ref(), ""),
        };
        if field == "data" {
            self.data_lines.push(value.to_string());
            self.has_data = true;
        }
        // event/id/retry and unknown fields never surface payloads.
        None
    }

    fn flush_event(&mut self) -> Option<String> {
        if self.has_data {
            let payload = self.data_lines.join("\n");
            self.data_lines.clear();
            self.has_data = false;
            Some(payload)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_for_status_names_the_pinned_statuses() {
        assert_eq!(title_for_status(401), "Unauthorized");
        assert_eq!(title_for_status(403), "Forbidden");
        assert_eq!(title_for_status(404), "Not Found");
        assert_eq!(title_for_status(408), "Request Timeout");
        assert_eq!(title_for_status(409), "Conflict");
        assert_eq!(title_for_status(429), "Too Many Requests");
        assert_eq!(title_for_status(500), "Provider error");
        assert_eq!(title_for_status(502), "Provider error");
        assert_eq!(title_for_status(400), "Provider error");
    }

    #[test]
    fn parse_error_body_reads_openai_envelope() {
        let (message, error_type) =
            parse_error_body(br#"{"error":{"message":"rate limited","type":"rate_limit_error"}}"#);
        assert_eq!(message, "rate limited");
        assert_eq!(error_type, "rate_limit_error");
    }

    #[test]
    fn parse_error_body_reads_anthropic_envelope_and_string_error() {
        let (message, error_type) = parse_error_body(
            br#"{"type":"error","error":{"type":"overloaded_error","message":"busy"}}"#,
        );
        assert_eq!(
            (message.as_str(), error_type.as_str()),
            ("busy", "overloaded_error")
        );
        let (message, error_type) = parse_error_body(br#"{"error":"plain failure"}"#);
        assert_eq!(
            (message.as_str(), error_type.as_str()),
            ("plain failure", "")
        );
    }

    #[test]
    fn parse_error_body_reads_flat_object_with_code_fallback() {
        let (message, error_type) =
            parse_error_body(br#"{"message":"flat msg","code":"some_code"}"#);
        assert_eq!(
            (message.as_str(), error_type.as_str()),
            ("flat msg", "some_code")
        );
    }

    #[test]
    fn parse_error_body_code_only_flat_body_is_raw_text() {
        // Go gates the flat branch on message/type only: a body
        // carrying just `code` is not an error object there, so
        // the raw JSON text becomes the message verbatim.
        let (message, error_type) = parse_error_body(br#"{"code":"some_code"}"#);
        assert_eq!(message, r#"{"code":"some_code"}"#);
        assert_eq!(error_type, "");
    }

    #[test]
    fn parse_error_body_falls_back_to_trimmed_raw_text() {
        assert_eq!(
            parse_error_body(b"  oops\n"),
            ("oops".to_string(), String::new())
        );
        assert_eq!(parse_error_body(b"  "), (String::new(), String::new()));
        assert_eq!(
            parse_error_body(br#"{"unrelated":true}"#).0,
            r#"{"unrelated":true}"#
        );
    }

    #[test]
    fn sse_parser_joins_multiline_data_and_skips_comments() {
        let mut parser = SseParser::default();
        let events =
            parser.push_chunk(b": keepalive\ndata: first\ndata: second\n\ndata: [DONE]\n\n");
        assert_eq!(
            events,
            vec!["first\nsecond".to_string(), "[DONE]".to_string()]
        );
    }

    #[test]
    fn sse_parser_handles_crlf_and_split_lines() {
        let mut parser = SseParser::default();
        assert!(parser.push_chunk(b"data: {\"a\"").is_empty());
        let events = parser.push_chunk(b":1}\r\n\r\n");
        assert_eq!(events, vec!["{\"a\":1}".to_string()]);
    }

    #[test]
    fn sse_parser_flushes_unterminated_final_event() {
        let mut parser = SseParser::default();
        assert!(parser.push_chunk(b"data: tail").is_empty());
        assert_eq!(parser.finish(), vec!["tail".to_string()]);
    }
}
