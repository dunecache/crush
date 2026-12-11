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
//!
//! Request timeouts live here, at the transport level (Go wraps
//! models with a request guard): any received chunk — ping,
//! thinking, or payload bytes — resets the idle watchdog, expiry
//! yields a transport-retryable error, and the wait for the first
//! byte gets the larger first-byte budget. SSE lines and events
//! are capped so a hostile or broken peer cannot buffer without
//! bound.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_core::Stream;
use futures_util::StreamExt;
use serde_json::Value;

use crate::provider::ProviderError;
use crate::supervisor::CancellationToken;

/// Cap on error response bodies read into a [`ProviderError`]
/// (mirrors the 64 KiB drain limit in Go's transport helpers).
pub const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// Cap on one SSE line awaiting or completing a newline.
pub const MAX_SSE_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Cap on one accumulated SSE event (its joined `data:` payload).
pub const MAX_SSE_EVENT_BYTES: usize = 16 * 1024 * 1024;

/// Floor for the wait for the first response byte (Go's
/// first-part budget): prompt prefill and thinking can take far
/// longer than the between-bytes idle window.
pub const FIRST_BYTE_TIMEOUT_FLOOR: Duration = Duration::from_secs(300);

/// The two watchdog budgets for one provider request: `idle` is
/// the inactivity window between received chunks, `first_byte`
/// bounds the wait until the first chunk arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutBudgets {
    pub idle: Duration,
    pub first_byte: Duration,
}

impl TimeoutBudgets {
    /// Budgets for a configured idle timeout: the first-byte wait
    /// is floored at [`FIRST_BYTE_TIMEOUT_FLOOR`]. A zero idle
    /// timeout disables the watchdog (callers pass `None` instead).
    pub fn new(idle: Duration) -> Self {
        TimeoutBudgets {
            idle,
            first_byte: idle.max(FIRST_BYTE_TIMEOUT_FLOOR),
        }
    }

    /// Budgets from an optional configured timeout: `None` (the
    /// configured-zero/disabled case) and `Some(ZERO)` both disable
    /// the watchdog.
    pub fn from_timeout(timeout: Option<Duration>) -> Option<Self> {
        timeout
            .filter(|idle| !idle.is_zero())
            .map(TimeoutBudgets::new)
    }
}

/// Builds the clean, non-retryable error for a rejected provider
/// URL. The offending URL is deliberately not echoed: a userinfo
/// component may carry a password that must not land in logs or
/// run errors.
fn invalid_url_error() -> ProviderError {
    ProviderError {
        title: "Invalid provider URL".to_string(),
        message: "invalid provider base_url: must be an http(s) URL without userinfo".to_string(),
        status: 0,
        headers: Vec::new(),
        transport_retryable: false,
    }
}

/// Validates a provider base URL (or a full request URL built from
/// one): the scheme must be `http` or `https`, the authority must
/// be present with no userinfo (`@`), and the string must carry no
/// control characters or spaces. Anything else is a clean
/// non-retryable [`ProviderError`], never reqwest noise — and no
/// request is sent for a rejected URL.
pub fn validate_provider_url(url: &str) -> Result<(), ProviderError> {
    if url.is_empty() || url.chars().any(|c| c.is_control() || c == ' ') {
        return Err(invalid_url_error());
    }
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(invalid_url_error());
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err(invalid_url_error());
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() || authority.contains('@') {
        return Err(invalid_url_error());
    }
    Ok(())
}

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
    ///
    /// `budgets` arms the request watchdog: the send (and the wait
    /// for the first body chunk) is bounded by the first-byte
    /// budget, then every received chunk — any bytes at all, ping
    /// comments included — resets the idle budget for the next
    /// chunk. Expiry is a transport-retryable error, so the
    /// caller's retry loop retries a failure that produced no
    /// parts yet. `None` disables the watchdog entirely.
    pub async fn post_sse(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Value,
        token: &CancellationToken,
        budgets: Option<TimeoutBudgets>,
    ) -> Result<SseStream, ProviderError> {
        self.post_sse_with_query(url, &[], headers, body, token, budgets)
            .await
    }

    /// Like [`Transport::post_sse`], with extra query parameters
    /// appended to `url` (percent-encoded; joined with `?` or `&`
    /// depending on whether the URL already carries a query). The
    /// Azure variant rides its `api-version` parameter this way.
    pub async fn post_sse_with_query(
        &self,
        url: String,
        query: &[(String, String)],
        headers: Vec<(String, String)>,
        body: Value,
        token: &CancellationToken,
        budgets: Option<TimeoutBudgets>,
    ) -> Result<SseStream, ProviderError> {
        let url = append_query(url, query);
        // Rejected URLs never reach reqwest: the error is the
        // clean validation failure, not a builder complaint.
        validate_provider_url(&url)?;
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
        // The first-byte timer races the send; when the watchdog
        // is disabled it is a pending future that never fires.
        let mut first_byte_timer: Pin<Box<dyn Future<Output = ()> + Send>> = match budgets {
            Some(budgets) => Box::pin(tokio::time::sleep(budgets.first_byte)),
            None => Box::pin(std::future::pending()),
        };
        let response = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(cancelled_error()),
            _ = &mut first_byte_timer => {
                return Err(timeout_error(
                    budgets.map(|b| b.first_byte).unwrap_or(Duration::ZERO),
                    true,
                ));
            }
            result = &mut send => match result {
                Ok(response) => response,
                Err(err) => return Err(send_error(err, token)),
            },
        };

        let status = response.status();
        if !status.is_success() {
            return Err(self.read_error(response, token, budgets).await);
        }

        let token = token.clone();
        let stream: SseStream = Box::pin(async_stream::stream! {
            let mut byte_stream = response.bytes_stream();
            let mut parser = SseParser::default();
            let mut first_byte_seen = false;
            loop {
                // Any chunk resets the watchdog: the budget for
                // this wait is the first-byte budget until the
                // first non-empty chunk arrives, the idle budget
                // between chunks afterwards. A fresh timer per
                // wait is what "reset on any chunk" means here.
                let budget = budgets.map(|budgets| {
                    if first_byte_seen {
                        budgets.idle
                    } else {
                        budgets.first_byte
                    }
                });
                let mut timer: Pin<Box<dyn Future<Output = ()> + Send>> = match budget {
                    Some(budget) => Box::pin(tokio::time::sleep(budget)),
                    None => Box::pin(std::future::pending()),
                };
                enum Wait {
                    Cancelled,
                    TimedOut,
                    Item(Option<Result<bytes::Bytes, reqwest::Error>>),
                }
                let wait = tokio::select! {
                    biased;
                    _ = token.cancelled() => Wait::Cancelled,
                    _ = &mut timer => Wait::TimedOut,
                    item = byte_stream.next() => Wait::Item(item),
                };
                match wait {
                    Wait::Cancelled => {
                        yield Err(cancelled_error());
                        break;
                    }
                    Wait::TimedOut => {
                        yield Err(timeout_error(
                            budget.unwrap_or(Duration::ZERO),
                            !first_byte_seen,
                        ));
                        return;
                    }
                    Wait::Item(Some(Ok(chunk))) => {
                        if !chunk.is_empty() {
                            first_byte_seen = true;
                        }
                        match parser.push_chunk(&chunk) {
                            Ok(payloads) => {
                                for payload in payloads {
                                    yield Ok(payload);
                                }
                            }
                            Err(err) => {
                                yield Err(err);
                                return;
                            }
                        }
                    }
                    Wait::Item(Some(Err(err))) => {
                        yield Err(stream_error(err, &token));
                        break;
                    }
                    Wait::Item(None) => break,
                }
            }
            match parser.finish() {
                Ok(payloads) => {
                    for payload in payloads {
                        yield Ok(payload);
                    }
                }
                Err(err) => yield Err(err),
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
        budgets: Option<TimeoutBudgets>,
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
            // The error body is bounded by the idle watchdog too:
            // headers already arrived, so a stall here is the
            // between-bytes budget, reset by every chunk read.
            let mut timer: Pin<Box<dyn Future<Output = ()> + Send>> = match budgets {
                Some(budgets) => Box::pin(tokio::time::sleep(budgets.idle)),
                None => Box::pin(std::future::pending()),
            };
            enum ReadWait {
                Cancelled,
                TimedOut,
                Chunk(Result<Option<bytes::Bytes>, reqwest::Error>),
            }
            let wait = tokio::select! {
                biased;
                _ = token.cancelled() => ReadWait::Cancelled,
                _ = &mut timer => ReadWait::TimedOut,
                chunk = response.chunk() => ReadWait::Chunk(chunk),
            };
            let chunk = match wait {
                ReadWait::Cancelled => return cancelled_error(),
                ReadWait::TimedOut => {
                    return timeout_error(budgets.map(|b| b.idle).unwrap_or(Duration::ZERO), false);
                }
                ReadWait::Chunk(chunk) => chunk,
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

/// Appends `query` parameters to `url`, percent-encoding names
/// and values. An empty query returns the URL unchanged; a URL
/// already carrying a query gains `&`-joined parameters.
fn append_query(url: String, query: &[(String, String)]) -> String {
    if query.is_empty() {
        return url;
    }
    let separator = if url.contains('?') {
        if url.ends_with('?') || url.ends_with('&') {
            ""
        } else {
            "&"
        }
    } else {
        "?"
    };
    let pairs: Vec<String> = query
        .iter()
        .map(|(name, value)| format!("{}={}", percent_encode(name), percent_encode(value)))
        .collect();
    format!("{url}{separator}{}", pairs.join("&"))
}

/// Percent-encodes one query component: unreserved bytes
/// (`A-Z a-z 0-9 - . _ ~`) pass through, everything else becomes
/// `%XX` (uppercase hex over the component's UTF-8 bytes).
fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// The cancellation failure. Never transport-retryable: the caller
/// aborted on purpose (Task 1 review carry-forward).
fn cancelled_error() -> ProviderError {
    ProviderError::new("request canceled")
}

/// The watchdog expiry failure. Always transport-retryable:
/// silence usually means the network dropped, and a failure that
/// produced no parts yet replays cleanly on the next attempt
/// (Go's `requestTimeoutError` is likewise retryable).
fn timeout_error(budget: Duration, first_byte: bool) -> ProviderError {
    let message = if first_byte {
        format!(
            "LLM stream sent no first part within {}s",
            budget.as_secs_f64()
        )
    } else {
        format!("LLM stream received no data for {}s", budget.as_secs_f64())
    };
    ProviderError {
        title: String::new(),
        message,
        status: 0,
        headers: Vec::new(),
        transport_retryable: true,
    }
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

/// The non-retryable failure for an over-cap SSE line or event.
fn sse_too_large_error(what: &str, cap: usize) -> ProviderError {
    ProviderError::new(format!("provider SSE {what} exceeds {cap} byte limit"))
}

/// Incremental SSE decoder (Go `sse.Decoder`): buffers bytes until
/// a `\n` arrives (so a line split across TCP writes, even mid-
/// UTF-8, still parses), joins multi-line `data:` with `\n`, and
/// skips comment keepalives. Only data payloads surface. Lines
/// and accumulated events are capped ([`MAX_SSE_LINE_BYTES`] /
/// [`MAX_SSE_EVENT_BYTES`]): exceeding either ends the stream
/// with a non-retryable error instead of buffering without bound.
#[derive(Default)]
struct SseParser {
    buffer: Vec<u8>,
    /// Bytes at the front of `buffer` already scanned and known
    /// to contain no `\n` (so a long line is scanned once, not
    /// once per chunk).
    scan_pos: usize,
    data_lines: Vec<String>,
    data_bytes: usize,
    has_data: bool,
}

impl SseParser {
    /// Feeds one network chunk; returns the payloads of every
    /// event the chunk completed.
    fn push_chunk(&mut self, chunk: &[u8]) -> Result<Vec<String>, ProviderError> {
        self.buffer.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(rel) = self.buffer[self.scan_pos..]
            .iter()
            .position(|b| *b == b'\n')
        {
            let pos = self.scan_pos + rel;
            if pos > MAX_SSE_LINE_BYTES {
                return Err(sse_too_large_error("line", MAX_SSE_LINE_BYTES));
            }
            let mut line: Vec<u8> = self.buffer.drain(..=pos).collect();
            line.pop(); // the '\n'
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            // The remainder past the drained line is unscanned.
            self.scan_pos = 0;
            if let Some(payload) = self.consume_line(&line)? {
                events.push(payload);
            }
        }
        self.scan_pos = self.buffer.len();
        // The still-incomplete line may not grow past the cap
        // either: a peer that never sends a newline is stopped
        // here, not at some unbounded buffer size.
        if self.buffer.len() > MAX_SSE_LINE_BYTES {
            return Err(sse_too_large_error("line", MAX_SSE_LINE_BYTES));
        }
        Ok(events)
    }

    /// Flushes at stream end: a final unterminated line still
    /// counts (Go's `readLine` EOF rule), and a pending event
    /// without its blank-line terminator still flushes.
    fn finish(&mut self) -> Result<Vec<String>, ProviderError> {
        let mut events = Vec::new();
        if !self.buffer.is_empty() {
            if self.buffer.len() > MAX_SSE_LINE_BYTES {
                return Err(sse_too_large_error("line", MAX_SSE_LINE_BYTES));
            }
            let line: Vec<u8> = std::mem::take(&mut self.buffer);
            self.scan_pos = 0;
            if let Some(payload) = self.consume_line(&line)? {
                events.push(payload);
            }
        }
        if let Some(payload) = self.flush_event() {
            events.push(payload);
        }
        Ok(events)
    }

    /// Consumes one line; returns the flushed payload when the
    /// line is the blank event terminator.
    fn consume_line(&mut self, line: &[u8]) -> Result<Option<String>, ProviderError> {
        if line.is_empty() {
            return Ok(self.flush_event());
        }
        let text = String::from_utf8_lossy(line);
        if text.starts_with(':') {
            // Comment keepalive: ignored per the SSE spec.
            return Ok(None);
        }
        let (field, value) = match text.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (text.as_ref(), ""),
        };
        if field == "data" {
            let added = value.len() + usize::from(self.has_data);
            if self.data_bytes.saturating_add(added) > MAX_SSE_EVENT_BYTES {
                return Err(sse_too_large_error("event", MAX_SSE_EVENT_BYTES));
            }
            self.data_bytes += added;
            self.data_lines.push(value.to_string());
            self.has_data = true;
        }
        // event/id/retry and unknown fields never surface payloads.
        Ok(None)
    }

    fn flush_event(&mut self) -> Option<String> {
        if self.has_data {
            let payload = self.data_lines.join("\n");
            self.data_lines.clear();
            self.data_bytes = 0;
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
        let events = parser
            .push_chunk(b": keepalive\ndata: first\ndata: second\n\ndata: [DONE]\n\n")
            .expect("chunk parses");
        assert_eq!(
            events,
            vec!["first\nsecond".to_string(), "[DONE]".to_string()]
        );
    }

    #[test]
    fn sse_parser_handles_crlf_and_split_lines() {
        let mut parser = SseParser::default();
        assert!(
            parser
                .push_chunk(b"data: {\"a\"")
                .expect("chunk parses")
                .is_empty()
        );
        let events = parser.push_chunk(b":1}\r\n\r\n").expect("chunk parses");
        assert_eq!(events, vec!["{\"a\":1}".to_string()]);
    }

    #[test]
    fn sse_parser_flushes_unterminated_final_event() {
        let mut parser = SseParser::default();
        assert!(
            parser
                .push_chunk(b"data: tail")
                .expect("chunk parses")
                .is_empty()
        );
        assert_eq!(
            parser.finish().expect("finish parses"),
            vec!["tail".to_string()]
        );
    }

    #[test]
    fn sse_parser_rejects_a_line_past_the_cap_without_a_newline() {
        let mut parser = SseParser::default();
        let chunk = vec![b'a'; MAX_SSE_LINE_BYTES + 1];
        let err = parser
            .push_chunk(&chunk)
            .expect_err("over-cap line must fail");
        assert!(!err.transport_retryable, "cap failures never retry");
        assert!(err.message.contains("line"), "message was: {}", err.message);
    }

    #[test]
    fn sse_parser_rejects_an_event_past_the_cap_across_lines() {
        // Each line stays under the line cap, but the joined
        // event payload crosses the event cap on the second line.
        let mut parser = SseParser::default();
        let half = MAX_SSE_EVENT_BYTES / 2 + 1;
        let mut first = b"data: ".to_vec();
        first.extend(std::iter::repeat_n(b'a', half));
        first.push(b'\n');
        parser.push_chunk(&first).expect("first line is in cap");
        let mut second = b"data: ".to_vec();
        second.extend(std::iter::repeat_n(b'b', half));
        second.push(b'\n');
        let err = parser
            .push_chunk(&second)
            .expect_err("over-cap event must fail");
        assert!(!err.transport_retryable);
        assert!(
            err.message.contains("event"),
            "message was: {}",
            err.message
        );
    }

    #[test]
    fn append_query_encodes_and_joins_parameters() {
        assert_eq!(append_query("http://h/v1".to_string(), &[]), "http://h/v1");
        assert_eq!(
            append_query(
                "http://h/v1".to_string(),
                &[("api-version".to_string(), "2025-01-01-preview".to_string())],
            ),
            "http://h/v1?api-version=2025-01-01-preview"
        );
        assert_eq!(
            append_query(
                "http://h/v1?x=1".to_string(),
                &[("a b".to_string(), "c&d/e".to_string())],
            ),
            "http://h/v1?x=1&a%20b=c%26d%2Fe"
        );
        assert_eq!(
            append_query(
                "http://h/v1?".to_string(),
                &[("k".to_string(), "v".to_string())]
            ),
            "http://h/v1?k=v"
        );
    }

    #[test]
    fn timeout_budgets_floor_the_first_byte_wait() {
        let budgets = TimeoutBudgets::new(Duration::from_secs(120));
        assert_eq!(budgets.idle, Duration::from_secs(120));
        assert_eq!(
            budgets.first_byte,
            Duration::from_secs(300),
            "first-byte wait floors at 5 minutes"
        );
        let long = TimeoutBudgets::new(Duration::from_secs(600));
        assert_eq!(long.first_byte, Duration::from_secs(600));
        assert!(TimeoutBudgets::from_timeout(None).is_none());
        assert!(TimeoutBudgets::from_timeout(Some(Duration::ZERO)).is_none());
    }

    #[test]
    fn timeout_error_is_transport_retryable() {
        let idle = timeout_error(Duration::from_secs(120), false);
        assert!(idle.transport_retryable);
        assert!(idle.message.contains("no data"), "{}", idle.message);
        let first = timeout_error(Duration::from_secs(300), true);
        assert!(first.transport_retryable);
        assert!(first.message.contains("no first part"), "{}", first.message);
    }

    #[test]
    fn provider_url_validation_accepts_http_and_https_only() {
        for good in [
            "http://localhost:9/v1",
            "https://api.example.com/v1/chat",
            "http://127.0.0.1:8080",
            "HTTPS://api.example.com",
        ] {
            assert!(validate_provider_url(good).is_ok(), "{good} must validate");
        }
        for bad in [
            "",
            "ftp://127.0.0.1/v1",
            "ws://127.0.0.1/v1",
            "localhost:9/v1",
            "//127.0.0.1/v1",
            "http://user@127.0.0.1/v1",
            "http://user:pass@127.0.0.1/v1",
            "https://user:pass@api.example.com/v1",
            "http:///v1",
            "http://127.0.0.1/v1\ninjected",
            "http://127.0.0.1/v 1",
        ] {
            let err = validate_provider_url(bad).expect_err(&format!("{bad:?} must be rejected"));
            assert!(
                !err.transport_retryable,
                "rejected URL {bad:?} must not retry"
            );
        }
    }
}
