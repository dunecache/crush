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

/// Cap on one AWS eventstream message (its total framed length,
/// prelude and message CRC included).
pub const MAX_EVENTSTREAM_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// The `Content-Type` an eventstream response must carry.
pub const EVENTSTREAM_CONTENT_TYPE: &str = "application/vnd.amazon.eventstream";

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

/// One decoded eventstream stream: each item is one translated
/// event message's payload bytes (for Bedrock `chunk` events, the
/// base64-decoded Anthropic event JSON; for exception/error
/// frames, a synthesized Anthropic `error` event JSON), or the
/// failure that ended the stream.
pub type EventStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, ProviderError>> + Send>>;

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

    /// POSTs `body` as JSON to `url` with `headers`, racing the
    /// send against `token`, and streams the response's AWS
    /// eventstream messages, each translated to payload bytes
    /// (see [`EventStream`]). The watchdog is disabled; see
    /// [`Transport::post_eventstream_with_budgets`].
    pub async fn post_eventstream(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Value,
        token: &CancellationToken,
    ) -> Result<EventStream, ProviderError> {
        self.post_eventstream_with_budgets(url, headers, body, token, None)
            .await
    }

    /// Like [`Transport::post_eventstream`], with request
    /// watchdog budgets (same semantics as
    /// [`Transport::post_sse`]). A non-2xx response, and a 2xx
    /// response whose media type is not
    /// `application/vnd.amazon.eventstream`, become an HTTP
    /// [`ProviderError`] built from the (capped) body, exactly
    /// like the SSE path's error responses.
    pub async fn post_eventstream_with_budgets(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Value,
        token: &CancellationToken,
        budgets: Option<TimeoutBudgets>,
    ) -> Result<EventStream, ProviderError> {
        validate_provider_url(&url)?;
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
        let is_eventstream = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|content_type| {
                content_type
                    .split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case(EVENTSTREAM_CONTENT_TYPE)
            });
        if !is_eventstream {
            // Not an eventstream body: surface it through the
            // same capped status/body error mapping as an HTTP
            // error response, instead of feeding non-eventstream
            // bytes to the frame decoder.
            return Err(self.read_error(response, token, budgets).await);
        }

        let token = token.clone();
        let stream: EventStream = Box::pin(async_stream::stream! {
            let mut byte_stream = response.bytes_stream();
            let mut parser = EventStreamParser::default();
            let mut first_byte_seen = false;
            loop {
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
                        // Payloads decoded ahead of a malformed
                        // frame drain before its error surfaces
                        // (Go's `sseTranslatingBody` rule).
                        let (payloads, error) = parser.push_chunk(&chunk);
                        for payload in payloads {
                            yield Ok(payload);
                        }
                        if let Some(err) = error {
                            yield Err(err);
                            return;
                        }
                    }
                    Wait::Item(Some(Err(err))) => {
                        yield Err(stream_error(err, &token));
                        break;
                    }
                    Wait::Item(None) => break,
                }
            }
            let (payloads, error) = parser.finish();
            for payload in payloads {
                yield Ok(payload);
            }
            if let Some(err) = error {
                yield Err(err);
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
pub(crate) fn cancelled_error() -> ProviderError {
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

/// Banner title for an HTTP status: Go's `http.StatusText`, which is what
/// fantasy's `ErrorTitleForStatusCode` returns. An unknown status falls back
/// to the generic banner rather than an empty string, so the finish part
/// always has something to show.
pub fn title_for_status(status: u16) -> String {
    let text = match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        413 => "Request Entity Too Large",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => return "Provider error".to_string(),
    };
    text.to_string()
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

/// The non-retryable failure for a malformed eventstream frame.
fn eventstream_error(message: impl Into<String>) -> ProviderError {
    ProviderError::new(message.into())
}

/// CRC-32 (IEEE 802.3, reflected) table, generated at compile
/// time: the eventstream prelude and message CRCs are this CRC
/// over the preceding frame bytes.
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        let index = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = CRC32_TABLE[index] ^ (crc >> 8);
    }
    !crc
}

/// One decoded eventstream header value (AWS eventstream header
/// types 0-9).
#[derive(Debug, Clone, PartialEq)]
enum HeaderValue {
    Bool(bool),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Bytes(Vec<u8>),
    Text(String),
    Timestamp(i64),
    Uuid([u8; 16]),
}

impl HeaderValue {
    /// The header's string form (aws-sdk-go-v2 `HeaderValue.String`):
    /// strings and byte buffers verbatim, other scalar types in
    /// their plain decimal form.
    fn as_string(&self) -> String {
        match self {
            HeaderValue::Bool(value) => value.to_string(),
            HeaderValue::Byte(value) => value.to_string(),
            HeaderValue::Short(value) => value.to_string(),
            HeaderValue::Int(value) => value.to_string(),
            HeaderValue::Long(value) => value.to_string(),
            HeaderValue::Bytes(value) => String::from_utf8_lossy(value).into_owned(),
            HeaderValue::Text(value) => value.clone(),
            HeaderValue::Timestamp(value) => value.to_string(),
            HeaderValue::Uuid(value) => value.iter().map(|byte| format!("{byte:02x}")).collect(),
        }
    }
}

/// One decoded eventstream message: its headers and payload.
struct EventStreamMessage {
    headers: Vec<(String, HeaderValue)>,
    payload: Vec<u8>,
}

impl EventStreamMessage {
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name == name)
            .map(|(_, value)| value.as_string())
    }
}

/// Incremental AWS eventstream decoder + Bedrock translator (Go's
/// `eventstream.Decoder` + `sseTranslatingBody`): buffers bytes
/// until a whole frame arrives (partial frames across chunks),
/// verifies both CRCs, and translates each message to the
/// payload bytes the caller consumes. Malformed or truncated
/// frames are clean non-retryable errors, never panics, and the
/// frame length is capped so a hostile peer cannot buffer
/// without bound.
#[derive(Default)]
struct EventStreamParser {
    buffer: Vec<u8>,
}

impl EventStreamParser {
    /// Feeds one network chunk; returns the translated payloads
    /// of every message the chunk completed, plus the failure
    /// that ended decoding when the chunk completed a malformed
    /// frame (payloads decoded ahead of it still surface first).
    fn push_chunk(&mut self, chunk: &[u8]) -> (Vec<Vec<u8>>, Option<ProviderError>) {
        self.buffer.extend_from_slice(chunk);
        let mut payloads = Vec::new();
        loop {
            match self.next_message() {
                Ok(Some(message)) => match translate_eventstream_message(&message) {
                    Ok(Some(payload)) => payloads.push(payload),
                    Ok(None) => {}
                    Err(err) => return (payloads, Some(err)),
                },
                Ok(None) => break,
                Err(err) => return (payloads, Some(err)),
            }
        }
        (payloads, None)
    }

    /// Flushes at stream end: any buffered partial frame is a
    /// truncation error (a stream may only end between frames).
    fn finish(&mut self) -> (Vec<Vec<u8>>, Option<ProviderError>) {
        let mut payloads = Vec::new();
        loop {
            match self.next_message() {
                Ok(Some(message)) => match translate_eventstream_message(&message) {
                    Ok(Some(payload)) => payloads.push(payload),
                    Ok(None) => {}
                    Err(err) => return (payloads, Some(err)),
                },
                Ok(None) => break,
                Err(err) => return (payloads, Some(err)),
            }
        }
        if self.buffer.is_empty() {
            (payloads, None)
        } else {
            (
                payloads,
                Some(eventstream_error(
                    "truncated eventstream frame at end of stream",
                )),
            )
        }
    }

    /// Decodes the next whole frame from the buffer, or `None`
    /// when more bytes are needed. Frame layout: prelude
    /// (`total_length` u32be, `headers_length` u32be, prelude
    /// CRC32), headers, payload, message CRC32 over all
    /// preceding frame bytes. Both CRCs are verified.
    fn next_message(&mut self) -> Result<Option<EventStreamMessage>, ProviderError> {
        if self.buffer.len() < 12 {
            return Ok(None);
        }
        let total_length =
            u32::from_be_bytes(self.buffer[0..4].try_into().expect("4 bytes")) as usize;
        let headers_length =
            u32::from_be_bytes(self.buffer[4..8].try_into().expect("4 bytes")) as usize;
        if !(16..=MAX_EVENTSTREAM_MESSAGE_BYTES).contains(&total_length) {
            return Err(eventstream_error(format!(
                "invalid eventstream message length {total_length}"
            )));
        }
        if headers_length > total_length.saturating_sub(16) {
            return Err(eventstream_error(
                "eventstream headers length exceeds message length",
            ));
        }
        let prelude_crc = u32::from_be_bytes(self.buffer[8..12].try_into().expect("4 bytes"));
        if crc32_ieee(&self.buffer[..8]) != prelude_crc {
            return Err(eventstream_error("eventstream prelude CRC mismatch"));
        }
        if self.buffer.len() < total_length {
            return Ok(None);
        }
        let frame: Vec<u8> = self.buffer.drain(..total_length).collect();
        let message_crc =
            u32::from_be_bytes(frame[total_length - 4..].try_into().expect("4 bytes"));
        if crc32_ieee(&frame[..total_length - 4]) != message_crc {
            return Err(eventstream_error("eventstream message CRC mismatch"));
        }
        let headers = parse_eventstream_headers(&frame[12..12 + headers_length])?;
        let payload = frame[12 + headers_length..total_length - 4].to_vec();
        Ok(Some(EventStreamMessage { headers, payload }))
    }
}

/// Parses one frame's header block: (`name_len` u8, name, type
/// u8, value) per header, with values per the AWS eventstream
/// header types (0 bool-true, 1 bool-false, 2 byte, 3 short,
/// 4 int, 5 long, 6 byte-buffer, 7 string, 8 timestamp,
/// 9 UUID; length-prefixed values carry a u16be length).
fn parse_eventstream_headers(data: &[u8]) -> Result<Vec<(String, HeaderValue)>, ProviderError> {
    fn truncated() -> ProviderError {
        eventstream_error("truncated eventstream header")
    }
    fn take<'a>(data: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], ProviderError> {
        let end = pos.checked_add(len).filter(|end| *end <= data.len());
        match end {
            Some(end) => {
                let slice = &data[*pos..end];
                *pos = end;
                Ok(slice)
            }
            None => Err(truncated()),
        }
    }
    fn take_u16(data: &[u8], pos: &mut usize) -> Result<u16, ProviderError> {
        Ok(u16::from_be_bytes(
            take(data, pos, 2)?.try_into().map_err(|_| truncated())?,
        ))
    }

    let mut headers = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        let name_len = usize::from(*data.get(pos).ok_or_else(truncated)?);
        pos += 1;
        let name = String::from_utf8_lossy(take(data, &mut pos, name_len)?).into_owned();
        let header_type = *data.get(pos).ok_or_else(truncated)?;
        pos += 1;
        let value = match header_type {
            0 => HeaderValue::Bool(true),
            1 => HeaderValue::Bool(false),
            2 => HeaderValue::Byte(*take(data, &mut pos, 1)?.first().ok_or_else(truncated)? as i8),
            3 => HeaderValue::Short(i16::from_be_bytes(
                take(data, &mut pos, 2)?
                    .try_into()
                    .map_err(|_| truncated())?,
            )),
            4 => HeaderValue::Int(i32::from_be_bytes(
                take(data, &mut pos, 4)?
                    .try_into()
                    .map_err(|_| truncated())?,
            )),
            5 => HeaderValue::Long(i64::from_be_bytes(
                take(data, &mut pos, 8)?
                    .try_into()
                    .map_err(|_| truncated())?,
            )),
            6 => {
                let len = usize::from(take_u16(data, &mut pos)?);
                HeaderValue::Bytes(take(data, &mut pos, len)?.to_vec())
            }
            7 => {
                let len = usize::from(take_u16(data, &mut pos)?);
                HeaderValue::Text(String::from_utf8_lossy(take(data, &mut pos, len)?).into_owned())
            }
            8 => HeaderValue::Timestamp(i64::from_be_bytes(
                take(data, &mut pos, 8)?
                    .try_into()
                    .map_err(|_| truncated())?,
            )),
            9 => HeaderValue::Uuid(
                take(data, &mut pos, 16)?
                    .try_into()
                    .map_err(|_| truncated())?,
            ),
            other => {
                return Err(eventstream_error(format!(
                    "unknown eventstream header type {other}"
                )));
            }
        };
        headers.push((name, value));
    }
    Ok(headers)
}

/// Translates one decoded message the way Go's
/// `sseTranslatingBody.translate` does: `chunk` events yield
/// their base64-decoded Anthropic event JSON, exception and
/// error frames yield a synthesized Anthropic `error` event
/// JSON, and every other message yields nothing.
fn translate_eventstream_message(
    message: &EventStreamMessage,
) -> Result<Option<Vec<u8>>, ProviderError> {
    let message_type = message
        .header(":message-type")
        .ok_or_else(|| eventstream_error(":message-type event header not present"))?;
    match message_type.as_str() {
        "event" => {
            let event_type = message
                .header(":event-type")
                .ok_or_else(|| eventstream_error(":event-type event header not present"))?;
            if event_type != "chunk" {
                return Ok(None);
            }
            let value: Value = serde_json::from_slice(&message.payload)
                .map_err(|err| eventstream_error(format!("decode bedrock chunk payload: {err}")))?;
            let encoded = value
                .get("bytes")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let decoded =
                base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded)
                    .map_err(|err| {
                        eventstream_error(format!("decode bedrock chunk bytes: {err}"))
                    })?;
            Ok(Some(decoded))
        }
        "exception" => {
            let exception_type = message
                .header(":exception-type")
                .ok_or_else(|| eventstream_error(":exception-type event header not present"))?;
            let (code_field, type_field, message_field) =
                exception_payload_fields(&message.payload).map_err(|err| {
                    eventstream_error(format!(
                        "received exception {exception_type}: \
                         parsing exception payload failed: {err}"
                    ))
                })?;
            let mut error_code = "UnknownError".to_string();
            if !exception_type.is_empty() {
                error_code = exception_type;
            } else if !code_field.is_empty() {
                error_code = code_field;
            } else if !type_field.is_empty() {
                error_code = type_field;
            }
            // Go: `errorMessage` starts at "UnknownError" and an
            // empty payload message leaves it there — it does
            // NOT fall back to the exception code.
            let error_message = if !message_field.is_empty() {
                message_field
            } else {
                "UnknownError".to_string()
            };
            Ok(Some(synthesized_stream_error(&error_code, &error_message)))
        }
        "error" => {
            let mut error_code = "UnknownError".to_string();
            let mut error_message = error_code.clone();
            if let Some(code) = message.header(":error-code") {
                error_code = code;
            }
            if let Some(text) = message.header(":error-message") {
                error_message = text;
            }
            Ok(Some(synthesized_stream_error(&error_code, &error_message)))
        }
        _ => Ok(None),
    }
}

/// Reads the `code`/`__type`/`message` fields of an exception
/// payload (Go's `errInfo`), returning `(code, __type,
/// message)`. A `null` payload yields empty fields (Go's
/// `json.Unmarshal` of `null` into a struct is a no-op);
/// anything else unparseable (bad JSON, a non-object payload,
/// or a non-string field value) is an error, mirroring Go's
/// `received exception %s: parsing exception payload failed`
/// translation failure.
fn exception_payload_fields(payload: &[u8]) -> Result<(String, String, String), String> {
    let value: Value = serde_json::from_slice(payload).map_err(|err| err.to_string())?;
    if value.is_null() {
        return Ok((String::new(), String::new(), String::new()));
    }
    let Some(object) = value.as_object() else {
        return Err("cannot unmarshal exception payload into exception info".to_string());
    };
    let field = |name: &str| -> Result<String, String> {
        match object.get(name) {
            None | Some(Value::Null) => Ok(String::new()),
            Some(Value::String(text)) => Ok(text.clone()),
            Some(_) => Err(format!(
                "cannot unmarshal exception field {name} into string"
            )),
        }
    };
    Ok((field("code")?, field("__type")?, field("message")?))
}

/// The Anthropic `error` event JSON an exception/error frame
/// translates to (Go's `marshalSSEError`), so the consumer's
/// Anthropic mapping surfaces it as a stream error part.
fn synthesized_stream_error(error_type: &str, message: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "type": "error",
        "error": {"type": error_type, "message": message},
    }))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_for_status_names_the_pinned_statuses() {
        // Go `http.StatusText` (fantasy's `ErrorTitleForStatusCode`), not a
        // short list of special cases: a 400 is "Bad Request".
        assert_eq!(title_for_status(400), "Bad Request");
        assert_eq!(title_for_status(401), "Unauthorized");
        assert_eq!(title_for_status(403), "Forbidden");
        assert_eq!(title_for_status(404), "Not Found");
        assert_eq!(title_for_status(408), "Request Timeout");
        assert_eq!(title_for_status(409), "Conflict");
        assert_eq!(title_for_status(429), "Too Many Requests");
        assert_eq!(title_for_status(500), "Internal Server Error");
        assert_eq!(title_for_status(502), "Bad Gateway");
        assert_eq!(title_for_status(0), "Provider error");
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
    fn crc32_ieee_matches_the_standard_check_value() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32_ieee(b""), 0);
    }

    #[test]
    fn eventstream_parser_buffers_partial_frames_and_translates_chunks() {
        // One chunk-event frame, delivered in two pushes split
        // mid-frame. (The mock-HTTP bedrock tests in
        // provider_http.rs pin the end-to-end behaviour; this
        // pins the decoder unit directly.)
        fn frame(headers: &[u8], payload: &[u8]) -> Vec<u8> {
            let total = (12 + headers.len() + payload.len() + 4) as u32;
            let mut out = Vec::new();
            out.extend_from_slice(&total.to_be_bytes());
            out.extend_from_slice(&(headers.len() as u32).to_be_bytes());
            let prelude_crc = crc32_ieee(&out);
            out.extend_from_slice(&prelude_crc.to_be_bytes());
            out.extend_from_slice(headers);
            out.extend_from_slice(payload);
            let message_crc = crc32_ieee(&out);
            out.extend_from_slice(&message_crc.to_be_bytes());
            out
        }
        fn string_header(name: &str, value: &str) -> Vec<u8> {
            let mut out = vec![name.len() as u8];
            out.extend_from_slice(name.as_bytes());
            out.push(7);
            out.extend_from_slice(&(value.len() as u16).to_be_bytes());
            out.extend_from_slice(value.as_bytes());
            out
        }
        let mut headers = string_header(":message-type", "event");
        headers.extend(string_header(":event-type", "chunk"));
        // "e30=" is base64 for "{}".
        let body = frame(&headers, br#"{"bytes":"e30="}"#);

        let mut parser = EventStreamParser::default();
        let (payloads, error) = parser.push_chunk(&body[..7]);
        assert!(payloads.is_empty() && error.is_none());
        let (payloads, error) = parser.push_chunk(&body[7..]);
        assert!(error.is_none());
        assert_eq!(payloads, vec![b"{}".to_vec()]);
        let (payloads, error) = parser.finish();
        assert!(payloads.is_empty() && error.is_none());
    }

    #[test]
    fn eventstream_parser_finish_on_a_partial_frame_is_truncated() {
        let mut parser = EventStreamParser::default();
        let (_, error) = parser.push_chunk(&[0u8; 5]);
        assert!(error.is_none(), "partial bytes wait for more");
        let (payloads, error) = parser.finish();
        assert!(payloads.is_empty());
        let err = error.expect("truncated finish errors");
        assert!(err.message.contains("truncated"), "{}", err.message);
        assert!(!err.transport_retryable);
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
