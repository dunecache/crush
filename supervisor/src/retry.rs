//! Crush-owned retry policy for provider calls.
//!
//! A direct port of Go's `internal/agent/retry.go` policy core: the
//! first retry waits `initial_delay`, each later one doubles it, and
//! every wait is capped at `max_delay`, which itself never exceeds
//! the hard 8s ceiling ([`MAX_RETRY_WAIT`]). A `Retry-After` header
//! can shorten that schedule but never lengthen it past `max_delay`.
//! Classification mirrors Go's `retryReason`: auth (401) and
//! context-overflow failures are never retried.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::config_sync::ConfigSnapshot;
use crate::provider::ProviderError;

/// Largest delay JavaScript timers accept, the maximum signed
/// 32-bit millisecond value. Parsed waits are clamped to it so an
/// absurd `Retry-After` cannot overflow a timer, and every parsed
/// wait is additionally capped at the policy's `max_delay`.
pub const MAX_RETRY_DELAY_MS: i64 = i32::MAX as i64;

/// [`MAX_RETRY_DELAY_MS`] as a [`Duration`].
pub const MAX_RETRY_DELAY: Duration = Duration::from_millis(i32::MAX as u64);

/// The longest Crush ever waits before a retry. A provider is free
/// to answer a failure with `Retry-After: 6600`, but honoring that
/// turns one hiccup into a session that looks hung for hours and
/// hides the error behind a countdown nobody watches. Every retry
/// wait, header-supplied or exponential, stops here and retries
/// again soon instead.
pub const MAX_RETRY_WAIT: Duration = Duration::from_secs(8);

/// Crush-owned backoff policy. It mirrors OpenCode v2: the first
/// retry waits `initial_delay`, each later one doubles it, and every
/// wait is capped at `max_delay`. A `Retry-After` header shortens
/// that schedule but can never lengthen it past `max_delay`, which
/// itself never exceeds [`MAX_RETRY_WAIT`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempt budget including the first attempt. Zero or
    /// less retries until the error stops being retryable.
    pub max_attempts: i64,
    pub initial_delay: Duration,
    pub max_delay: Duration,
}

impl RetryPolicy {
    /// Normalizes the given values, falling back to the Go defaults
    /// for anything unset or nonsensical (mirrors `newRetryPolicy`).
    pub fn new(max_attempts: i64, initial_delay: Duration, max_delay: Duration) -> Self {
        let max_attempts = if max_attempts < 0 { 0 } else { max_attempts };
        let initial_delay = if initial_delay.is_zero() {
            Duration::from_secs(2)
        } else {
            initial_delay
        };
        let max_delay = if max_delay.is_zero() {
            Duration::from_secs(30)
        } else {
            max_delay
        };
        RetryPolicy {
            max_attempts,
            initial_delay,
            max_delay: max_delay.min(MAX_RETRY_WAIT),
        }
    }

    /// Builds the policy from a synced config snapshot.
    pub fn from_config(config: &ConfigSnapshot) -> Self {
        RetryPolicy::new(
            config.retry_max_attempts(),
            config.retry_initial_delay(),
            config.retry_max_delay(),
        )
    }

    /// Reports whether `attempt`, the attempt that just failed, was
    /// the last one allowed.
    pub fn exhausted(&self, attempt: u64) -> bool {
        self.max_attempts > 0 && attempt >= self.max_attempts as u64
    }

    /// Returns how long to wait before the attempt after failed
    /// attempt `attempt` (1-based). A `Retry-After` header can
    /// shorten the schedule but never lengthen it: both the
    /// header-supplied wait and the exponential fallback are capped
    /// at `max_delay`.
    pub fn delay(&self, attempt: u64, err: &ProviderError) -> Duration {
        if let Some(d) = retry_header_delay(err) {
            return cap_retry_delay(d).min(self.max_delay);
        }
        cap_retry_delay(self.exponential(attempt)).min(self.max_delay)
    }

    /// Returns `initial_delay` doubled `attempt - 1` times, bounded
    /// by the policy ceiling so the multiplication stays far from
    /// overflow.
    fn exponential(&self, attempt: u64) -> Duration {
        let mut d = self.initial_delay.min(self.max_delay);
        let mut doublings = attempt.saturating_sub(1);
        while doublings > 0 {
            if d >= self.max_delay || d.is_zero() {
                return d.min(self.max_delay);
            }
            d = d.saturating_mul(2);
            doublings -= 1;
        }
        d
    }
}

/// Reads `retry-after-ms`, then `retry-after` in seconds or as an
/// HTTP date, off a provider error that carried response headers.
/// The first usable value wins. Each parsed value is clamped to
/// [`MAX_RETRY_DELAY`].
pub fn retry_header_delay(err: &ProviderError) -> Option<Duration> {
    if let Some(raw) = err.header("retry-after-ms")
        && let Some(d) = parse_millis(raw)
    {
        return Some(d);
    }
    if let Some(raw) = err.header("retry-after")
        && let Some(d) = parse_retry_after(raw)
    {
        return Some(d);
    }
    None
}

/// Reads a millisecond hint. Non-positive values mean "retry
/// immediately" rather than a negative sleep.
fn parse_millis(raw: &str) -> Option<Duration> {
    let ms: f64 = raw.trim().parse().ok()?;
    if ms.is_nan() {
        return None;
    }
    if ms <= 0.0 {
        return Some(Duration::ZERO);
    }
    if ms.is_infinite() || ms >= MAX_RETRY_DELAY_MS as f64 {
        return Some(MAX_RETRY_DELAY);
    }
    Some(Duration::from_millis(ms as u64))
}

/// Reads seconds first, then an HTTP date. A date in the past is
/// ignored so the caller falls back to exponential backoff.
fn parse_retry_after(raw: &str) -> Option<Duration> {
    let raw = raw.trim();
    if let Ok(seconds) = raw.parse::<f64>() {
        if seconds.is_nan() {
            // Not a number after all: fall through to the date parse.
        } else if seconds <= 0.0 {
            return Some(Duration::ZERO);
        } else {
            let ms = (seconds * 1000.0).ceil();
            if ms.is_infinite() || ms >= MAX_RETRY_DELAY_MS as f64 {
                return Some(MAX_RETRY_DELAY);
            }
            return Some(Duration::from_millis(ms as u64));
        }
    }
    let when = httpdate::parse_http_date(raw).ok()?;
    let d = when.duration_since(SystemTime::now()).ok()?;
    if d.is_zero() {
        return None;
    }
    Some(cap_retry_delay(d))
}

/// Clamps a parsed wait to [`MAX_RETRY_DELAY`].
fn cap_retry_delay(d: Duration) -> Duration {
    d.min(MAX_RETRY_DELAY)
}

/// Decides whether `err` is worth another attempt and returns a
/// human-readable reason for the status line. `None` means do not
/// retry (auth failures, context overflow, or a failure that is not
/// recognizably transient).
pub fn retry_reason(err: &ProviderError) -> Option<String> {
    // Authentication failures are handled by an auth-refresh pass
    // elsewhere; retrying here would double-handle them.
    if err.is_auth() {
        return None;
    }
    if context_overflow(err) {
        return None;
    }
    if primary_retryable(err) {
        return Some(retry_reason_text(err));
    }
    classify_retry_message(err)
}

/// Reports whether `err` is a context-overflow failure: the same
/// classification [`retry_reason`] refuses to retry, exposed for the
/// supervisor's auto-compaction path (an overflowed step compacts
/// once and retries from the summary instead of erroring).
pub fn is_context_overflow(err: &ProviderError) -> bool {
    context_overflow(err)
}

/// Reports errors compaction has to handle, never retries.
fn context_overflow(err: &ProviderError) -> bool {
    if (err.status == 400 || err.status == 413) && err.message.is_empty() {
        return true;
    }
    context_overflow_text(&err.message)
}

fn context_overflow_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("context_length_exceeded")
        || lower.contains("prompt too long")
        || lower.contains("maximum context length")
        || lower.contains("exceeds context window")
}

/// Reproduces fantasy's retry signal so transport errors and
/// transient provider failures keep retrying: the transport flag,
/// or a retryable HTTP status (408, 409, 429, or any 5xx).
fn primary_retryable(err: &ProviderError) -> bool {
    err.transport_retryable
        || matches!(err.status, 408 | 409 | 429)
        || (500..=599).contains(&err.status)
}

/// Prefers the provider's own message, but names an overloaded
/// provider the way OpenCode does.
fn retry_reason_text(err: &ProviderError) -> String {
    if err.message.to_ascii_lowercase().contains("overloaded") {
        return "Provider is overloaded".to_string();
    }
    if !err.message.is_empty() {
        return err.message.clone();
    }
    if !err.title.is_empty() {
        return err.title.clone();
    }
    err.message.clone()
}

/// The text classification runs over: the provider message when
/// present (mirroring Go, which prefers `ProviderError.Message`),
/// otherwise the title.
fn classify_source(err: &ProviderError) -> &str {
    if !err.message.is_empty() {
        &err.message
    } else {
        &err.title
    }
}

/// Applies OpenCode's text and JSON heuristics, which catch
/// providers that report a rate limit without a retryable status
/// code.
fn classify_retry_message(err: &ProviderError) -> Option<String> {
    let msg = classify_source(err);

    let lower = msg.to_ascii_lowercase();
    if lower.contains("rate increased too quickly")
        || lower.contains("rate limit")
        || lower.contains("too many requests")
    {
        return Some(msg.to_string());
    }

    let payload: serde_json::Value = serde_json::from_str(msg).ok()?;
    let error_object = payload.get("error");
    if let Some(error) = error_object {
        if error.get("type").and_then(serde_json::Value::as_str) == Some("too_many_requests") {
            return Some("Too Many Requests".to_string());
        }
        if let Some(code) = error.get("code").and_then(serde_json::Value::as_str)
            && code.contains("rate_limit")
        {
            return Some("Rate Limited".to_string());
        }
    }

    if let Some(code) = payload.get("code").and_then(serde_json::Value::as_str)
        && (code.contains("exhausted") || code.contains("unavailable"))
    {
        return Some("Provider is overloaded".to_string());
    }
    None
}

/// State surfaced while a retry waits. `attempt` is the attempt that
/// just failed; `next_unix_ms` is when the next one starts (unix
/// epoch milliseconds).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryStatus {
    pub attempt: u64,
    pub message: String,
    pub next_unix_ms: i64,
}

impl RetryStatus {
    /// Builds a status whose next attempt starts `delay` from now.
    pub fn new(attempt: u64, message: impl Into<String>, delay: Duration) -> Self {
        let next = SystemTime::now() + delay;
        let next_unix_ms = next
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        RetryStatus {
            attempt,
            message: message.into(),
            next_unix_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_sync::ConfigSnapshot;
    use serde_json::json;
    use std::time::Duration;

    fn http_err(status: u16, message: &str, headers: Vec<(&str, &str)>) -> ProviderError {
        ProviderError::http(
            status,
            "",
            message,
            headers
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn default_policy() -> RetryPolicy {
        RetryPolicy::from_config(&ConfigSnapshot::default())
    }

    #[test]
    fn policy_normalizes_like_go_new_retry_policy() {
        let p = RetryPolicy::new(-3, Duration::ZERO, Duration::ZERO);
        assert_eq!(p.max_attempts, 0);
        assert_eq!(p.initial_delay, Duration::from_secs(2));
        // Zero max delay becomes 30s, then the hard 8s ceiling applies.
        assert_eq!(p.max_delay, Duration::from_secs(8));

        let p = RetryPolicy::new(0, Duration::from_secs(2), Duration::from_secs(30));
        assert_eq!(p.max_delay, Duration::from_secs(8));

        let p = RetryPolicy::new(0, Duration::from_secs(3600), Duration::from_secs(3600));
        assert_eq!(p.max_delay, MAX_RETRY_WAIT);

        let p = RetryPolicy::new(4, Duration::from_secs(1), Duration::from_secs(5));
        assert_eq!(p.max_attempts, 4);
        assert_eq!(p.initial_delay, Duration::from_secs(1));
        assert_eq!(p.max_delay, Duration::from_secs(5));
    }

    #[test]
    fn policy_from_config_reads_snapshot_and_caps() {
        let snap = ConfigSnapshot::from_value(json!({
            "options": {
                "retry_max_attempts": 3,
                "retry_initial_delay": 1,
                "retry_max_delay": 60
            }
        }));
        let p = RetryPolicy::from_config(&snap);
        assert_eq!(p.max_attempts, 3);
        assert_eq!(p.initial_delay, Duration::from_secs(1));
        // A configured ceiling of a minute still stops at the hard cap.
        assert_eq!(p.max_delay, Duration::from_secs(8));

        let p = default_policy();
        assert_eq!(p.max_attempts, 0);
        assert_eq!(p.initial_delay, Duration::from_secs(2));
        assert_eq!(p.max_delay, Duration::from_secs(8));
    }

    #[test]
    fn exhausted_at_max_attempts() {
        let p = RetryPolicy::new(3, Duration::from_secs(2), Duration::from_secs(8));
        assert!(!p.exhausted(1));
        assert!(!p.exhausted(2));
        assert!(p.exhausted(3));
        assert!(p.exhausted(4));

        let unlimited = RetryPolicy::new(0, Duration::from_secs(2), Duration::from_secs(8));
        assert!(!unlimited.exhausted(1));
        assert!(!unlimited.exhausted(10_000));
    }

    #[test]
    fn headerless_exponential_schedule_is_capped() {
        let p = default_policy();
        let err = http_err(500, "boom", vec![]);
        let want = [
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
            Duration::from_secs(8),
            Duration::from_secs(8),
            Duration::from_secs(8),
        ];
        for (i, expected) in want.iter().enumerate() {
            assert_eq!(p.delay(i as u64 + 1, &err), *expected, "attempt {}", i + 1);
        }
    }

    #[test]
    fn retry_after_seconds_capped_by_policy_max() {
        let p = default_policy();
        let err = http_err(429, "", vec![("retry-after", "6600")]);
        assert_eq!(p.delay(1, &err), p.max_delay);
        assert_eq!(p.delay(1, &err), Duration::from_secs(8));
    }

    #[test]
    fn retry_after_can_shorten_the_schedule() {
        let p = default_policy();
        let err = http_err(429, "", vec![("retry-after", "1")]);
        assert_eq!(p.delay(10, &err), Duration::from_secs(1));
        assert_eq!(retry_header_delay(&err), Some(Duration::from_secs(1)));
    }

    #[test]
    fn retry_after_ms_wins_over_retry_after() {
        let err = http_err(
            429,
            "",
            vec![("retry-after", "50"), ("retry-after-ms", "700000")],
        );
        // 700s (not the 50s from retry-after) proves retry-after-ms won;
        // the policy delay is then capped at max_delay.
        assert_eq!(
            retry_header_delay(&err),
            Some(Duration::from_millis(700_000))
        );
        assert_eq!(default_policy().delay(1, &err), Duration::from_secs(8));

        let err = http_err(
            429,
            "",
            vec![("retry-after", "50"), ("retry-after-ms", "250")],
        );
        assert_eq!(retry_header_delay(&err), Some(Duration::from_millis(250)));
        assert_eq!(default_policy().delay(1, &err), Duration::from_millis(250));
    }

    #[test]
    fn retry_after_ms_garbage_falls_through_to_retry_after() {
        let err = http_err(
            429,
            "",
            vec![("retry-after-ms", "abc"), ("retry-after", "1")],
        );
        assert_eq!(retry_header_delay(&err), Some(Duration::from_secs(1)));
    }

    #[test]
    fn retry_after_fractional_seconds_round_up() {
        let err = http_err(429, "", vec![("retry-after", "1.5")]);
        assert_eq!(retry_header_delay(&err), Some(Duration::from_millis(1500)));
    }

    #[test]
    fn retry_after_http_date_future_is_capped_by_policy() {
        let p = default_policy();
        let future = SystemTime::now() + Duration::from_secs(3);
        let err = http_err(
            429,
            "",
            vec![("retry-after", httpdate::fmt_http_date(future).leak())],
        );
        let header = retry_header_delay(&err).expect("future date parses");
        assert!(header > Duration::ZERO && header <= Duration::from_secs(3));
        let d = p.delay(1, &err);
        assert!(d <= p.max_delay);
        // `delay` recomputes the wait from `now`, so allow clock jitter
        // between the two parses instead of demanding exact equality.
        assert!(d <= header && header - d < Duration::from_secs(1));
    }

    #[test]
    fn retry_after_http_date_far_future_never_exceeds_max_wait() {
        let p = RetryPolicy::new(0, Duration::from_secs(3600), Duration::from_secs(3600));
        let future = SystemTime::now() + Duration::from_secs(50 * 3600);
        let err = http_err(
            429,
            "",
            vec![("retry-after", httpdate::fmt_http_date(future).leak())],
        );
        assert_eq!(p.delay(1, &err), MAX_RETRY_WAIT);
    }

    #[test]
    fn retry_after_past_date_falls_back_to_exponential() {
        let past = SystemTime::now() - Duration::from_secs(3600);
        let err = http_err(
            429,
            "",
            vec![("retry-after", httpdate::fmt_http_date(past).leak())],
        );
        assert_eq!(retry_header_delay(&err), None);
        // Attempt 1 exponential fallback is the initial delay.
        assert_eq!(default_policy().delay(1, &err), Duration::from_secs(2));
    }

    #[test]
    fn retry_after_garbage_falls_back_to_exponential() {
        let err = http_err(429, "", vec![("retry-after", "soon-ish")]);
        assert_eq!(retry_header_delay(&err), None);
        assert_eq!(default_policy().delay(1, &err), Duration::from_secs(2));
        assert_eq!(default_policy().delay(2, &err), Duration::from_secs(4));
    }

    #[test]
    fn headers_without_retry_hint_get_capped_backoff() {
        let err = http_err(500, "", vec![("x-request-id", "req-123")]);
        assert_eq!(retry_header_delay(&err), None);
        assert_eq!(default_policy().delay(10, &err), Duration::from_secs(8));
    }

    #[test]
    fn delay_never_exceeds_max_retry_wait() {
        // A configured ceiling of an hour, an absurd header, and a huge
        // initial delay must all land on the hard ceiling (Go table).
        let p = RetryPolicy::new(0, Duration::from_secs(3600), Duration::from_secs(3600));
        assert_eq!(p.max_delay, MAX_RETRY_WAIT);
        let future = SystemTime::now() + Duration::from_secs(50 * 3600);
        let cases = [
            http_err(429, "", vec![("retry-after", "6650")]),
            http_err(429, "", vec![("retry-after-ms", "9999999999")]),
            http_err(
                429,
                "",
                vec![("retry-after", httpdate::fmt_http_date(future).leak())],
            ),
            http_err(500, "boom", vec![]),
        ];
        for err in &cases {
            for attempt in 1..=12u64 {
                assert!(
                    p.delay(attempt, err) <= MAX_RETRY_WAIT,
                    "attempt {attempt} must not wait longer than {MAX_RETRY_WAIT:?}"
                );
            }
        }
    }

    #[test]
    fn auth_is_never_retryable() {
        let err = http_err(401, "unauthorized", vec![]);
        assert!(err.is_auth());
        assert_eq!(retry_reason(&err), None);
    }

    #[test]
    fn context_overflow_is_never_retryable() {
        // Overflow text wins even over a retryable 5xx status.
        let err = http_err(500, "maximum context length exceeded", vec![]);
        assert_eq!(retry_reason(&err), None);
        let err = http_err(400, "prompt too long for this model", vec![]);
        assert_eq!(retry_reason(&err), None);
        let err = http_err(400, "this prompt exceeds context window size", vec![]);
        assert_eq!(retry_reason(&err), None);
        let err = http_err(400, "context_length_exceeded: input too large", vec![]);
        assert_eq!(retry_reason(&err), None);
        // Empty 400/413 bodies are the overflow heuristic.
        let err = http_err(400, "", vec![]);
        assert_eq!(retry_reason(&err), None);
        let err = http_err(413, "", vec![]);
        assert_eq!(retry_reason(&err), None);
    }

    #[test]
    fn is_context_overflow_helper_matches_classification() {
        assert!(is_context_overflow(&http_err(
            400,
            "prompt too long for this model",
            vec![]
        )));
        assert!(is_context_overflow(&http_err(413, "", vec![])));
        assert!(!is_context_overflow(&http_err(401, "unauthorized", vec![])));
        assert!(!is_context_overflow(&http_err(429, "rate limited", vec![])));
    }

    #[test]
    fn retryable_statuses_are_retryable() {
        for status in [408u16, 409, 429, 500, 502, 503] {
            let err = http_err(status, "temporary", vec![]);
            let reason =
                retry_reason(&err).unwrap_or_else(|| panic!("status {status} must be retryable"));
            assert!(!reason.is_empty(), "status {status}");
        }
    }

    #[test]
    fn overloaded_message_names_the_reason() {
        let err = http_err(529, "the model is overloaded", vec![]);
        assert_eq!(
            retry_reason(&err),
            Some("Provider is overloaded".to_string())
        );
        let err = http_err(503, "OverloadedError: slow down", vec![]);
        assert_eq!(
            retry_reason(&err),
            Some("Provider is overloaded".to_string())
        );
    }

    #[test]
    fn transport_retryable_flag_is_retryable() {
        let mut err = ProviderError::new("connection reset by peer");
        err.transport_retryable = true;
        assert_eq!(
            retry_reason(&err),
            Some("connection reset by peer".to_string())
        );
    }

    #[test]
    fn plain_rate_limit_text_is_retryable() {
        let err = http_err(400, "rate limit exceeded", vec![]);
        assert_eq!(retry_reason(&err), Some("rate limit exceeded".to_string()));

        let err = http_err(400, "Too Many Requests", vec![]);
        assert!(retry_reason(&err).is_some());

        let err = http_err(400, "rate increased too quickly", vec![]);
        assert!(retry_reason(&err).is_some());
    }

    #[test]
    fn json_rate_limit_code_is_rate_limited() {
        let err = http_err(400, r#"{"error":{"code":"rate_limit_exceeded"}}"#, vec![]);
        assert_eq!(retry_reason(&err), Some("Rate Limited".to_string()));
    }

    #[test]
    fn json_too_many_requests_type_is_retryable() {
        let err = http_err(
            400,
            r#"{"type":"error","error":{"type":"too_many_requests"}}"#,
            vec![],
        );
        assert_eq!(retry_reason(&err), Some("Too Many Requests".to_string()));
    }

    #[test]
    fn json_exhausted_code_is_overloaded() {
        let err = http_err(400, r#"{"code":"resource_exhausted"}"#, vec![]);
        assert_eq!(
            retry_reason(&err),
            Some("Provider is overloaded".to_string())
        );
        let err = http_err(400, r#"{"code":"service_unavailable"}"#, vec![]);
        assert_eq!(
            retry_reason(&err),
            Some("Provider is overloaded".to_string())
        );
    }

    #[test]
    fn unknown_400_is_not_retryable() {
        let err = http_err(400, "invalid request: bad parameter", vec![]);
        assert_eq!(retry_reason(&err), None);
        let err = ProviderError::new("some permanent failure");
        assert_eq!(retry_reason(&err), None);
    }

    #[test]
    fn retry_status_carries_attempt_message_and_next() {
        let status = RetryStatus::new(2, "Rate Limited", Duration::from_secs(4));
        assert_eq!(status.attempt, 2);
        assert_eq!(status.message, "Rate Limited");
        assert!(status.next_unix_ms > 0);
    }
}
