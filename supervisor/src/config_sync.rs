//! In-memory synced-config snapshot.
//!
//! The workspace `config` field is an opaque JSON value on the wire.
//! This module owns the snapshot the supervisor mutates when clients
//! push config changes: `set`/`remove` address dotted paths inside the
//! object, `model` replaces the selected-model entry, and typed
//! accessors expose the few keys later tasks need (the retry options,
//! with the Go defaults of 0 attempts, a 2s initial delay and an 8s
//! maximum delay).

use std::time::Duration;

use serde_json::{Map, Value};

/// Default retry attempt count when the snapshot carries none.
pub const DEFAULT_RETRY_MAX_ATTEMPTS: i64 = 0;
/// Default retry initial delay when the snapshot carries none.
pub const DEFAULT_RETRY_INITIAL_DELAY: Duration = Duration::from_secs(2);
/// Default retry maximum delay when the snapshot carries none.
pub const DEFAULT_RETRY_MAX_DELAY: Duration = Duration::from_secs(8);
/// Default maximum background jobs when the snapshot carries none or
/// a non-positive value, mirroring Go's `DefaultMaxBackgroundJobs`.
pub const DEFAULT_MAX_BACKGROUND_JOBS: i64 = 50;
/// Default per-request timeout when the snapshot carries none,
/// mirroring Go's `DefaultRequestTimeout` (2 minutes). A configured
/// zero (or negative) value disables the timeout instead.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// The synced config snapshot for one workspace.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigSnapshot {
    value: Value,
}

/// `config.Scope` on the wire: Go marshals the int enum (0 = global,
/// 1 = workspace). The supervisor snapshot is per-workspace; scope is
/// accepted and validated like Go's JSON decoding, with global-scope
/// writes landing in the same snapshot (Go would persist to a
/// different file; the supervisor has no file-backed global config
/// yet — see the fix-round report).
pub const SCOPE_GLOBAL: i64 = 0;
/// `config.Scope` workspace variant (see [`SCOPE_GLOBAL`]).
pub const SCOPE_WORKSPACE: i64 = 1;

/// Maximum recent models kept per model type, mirroring Go's
/// `maxRecentModelsPerType`.
pub const MAX_RECENT_MODELS_PER_TYPE: usize = 5;

impl ConfigSnapshot {
    /// Builds a snapshot from an optional wire value. A missing or
    /// null config becomes an empty object; any other value is kept
    /// verbatim until a mutation needs object shape.
    pub fn new(value: Option<Value>) -> Self {
        match value {
            Some(v @ Value::Object(_)) => ConfigSnapshot { value: v },
            Some(other) if !other.is_null() => ConfigSnapshot { value: other },
            _ => ConfigSnapshot {
                value: Value::Object(Map::new()),
            },
        }
    }

    /// Builds a snapshot from a wire value; see [`ConfigSnapshot::new`].
    pub fn from_value(value: Value) -> Self {
        Self::new(Some(value))
    }

    /// Returns the snapshot as a JSON value.
    pub fn as_value(&self) -> &Value {
        &self.value
    }

    /// Consumes the snapshot into its JSON value.
    pub fn into_value(self) -> Value {
        self.value
    }

    /// Looks up a dotted path (`"options.retry_max_attempts"`).
    pub fn get_path(&self, key: &str) -> Option<&Value> {
        let mut cur = &self.value;
        for part in key.split('.').filter(|p| !p.is_empty()) {
            cur = cur.as_object()?.get(part)?;
        }
        Some(cur)
    }

    /// Sets `key` (a dotted path) to `value`, creating intermediate
    /// objects as needed. Returns false for an empty key.
    pub fn apply_set(&mut self, key: &str, value: Value) -> bool {
        apply_set(&mut self.value, key, value)
    }

    /// Alias for [`ConfigSnapshot::apply_set`].
    pub fn set(&mut self, key: &str, value: Value) -> bool {
        self.apply_set(key, value)
    }

    /// Removes `key` (a dotted path). Returns whether anything was
    /// removed.
    pub fn apply_remove(&mut self, key: &str) -> bool {
        apply_remove(&mut self.value, key)
    }

    /// Alias for [`ConfigSnapshot::apply_remove`].
    pub fn remove(&mut self, key: &str) -> bool {
        self.apply_remove(key)
    }

    /// Applies a selected-model value at `models.<model_type>`,
    /// mirroring Go's `UpdatePreferredModel`: the model replaces
    /// `models.<type>` wholesale and, when it carries both a provider
    /// and a model id, it is also prepended to `recent_models.<type>`
    /// (deduped by provider+model, capped at
    /// [`MAX_RECENT_MODELS_PER_TYPE`]).
    pub fn apply_model(&mut self, model_type: &str, model: &Value) {
        apply_model(&mut self.value, model_type, model);
    }

    /// Finds a typed key at the top level first, then under `options`.
    fn lookup(&self, key: &str) -> Option<Value> {
        if let Some(v) = self.get_path(key) {
            return Some(v.clone());
        }
        self.get_path(&format!("options.{key}")).cloned()
    }

    /// Maximum retry attempts, defaulting to 0 as in Go.
    pub fn retry_max_attempts(&self) -> i64 {
        match self.lookup("retry_max_attempts") {
            Some(v) => match as_go_int(&v) {
                Some(n) if n >= 0 => n,
                _ => DEFAULT_RETRY_MAX_ATTEMPTS,
            },
            None => DEFAULT_RETRY_MAX_ATTEMPTS,
        }
    }

    /// Go `GetRetryMaxAttempts` equivalent; see
    /// [`ConfigSnapshot::retry_max_attempts`].
    pub fn get_retry_max_attempts(&self) -> i64 {
        self.retry_max_attempts()
    }

    /// Retry initial delay, defaulting to 2s as in Go. Go stores this
    /// as integer seconds (`*int`); a missing, zero, negative, or
    /// non-integer value yields the 2s default.
    pub fn retry_initial_delay(&self) -> Duration {
        match self.lookup("retry_initial_delay") {
            Some(v) => match retry_delay_seconds(&v) {
                Some(secs) if secs > 0 => Duration::from_secs(secs as u64),
                _ => DEFAULT_RETRY_INITIAL_DELAY,
            },
            None => DEFAULT_RETRY_INITIAL_DELAY,
        }
    }

    /// Go `GetRetryInitialDelay` equivalent; see
    /// [`ConfigSnapshot::retry_initial_delay`].
    pub fn get_retry_initial_delay(&self) -> Duration {
        self.retry_initial_delay()
    }

    /// Retry maximum delay, defaulting to 8s as in Go. Stored as
    /// integer seconds like [`ConfigSnapshot::retry_initial_delay`].
    pub fn retry_max_delay(&self) -> Duration {
        match self.lookup("retry_max_delay") {
            Some(v) => match retry_delay_seconds(&v) {
                Some(secs) if secs > 0 => Duration::from_secs(secs as u64),
                _ => DEFAULT_RETRY_MAX_DELAY,
            },
            None => DEFAULT_RETRY_MAX_DELAY,
        }
    }

    /// Go `GetRetryMaxDelay` equivalent; see
    /// [`ConfigSnapshot::retry_max_delay`].
    pub fn get_retry_max_delay(&self) -> Duration {
        self.retry_max_delay()
    }

    /// Maximum background jobs, defaulting to 50 as in Go
    /// (`GetMaxBackgroundJobs`): unset, non-integer, zero, or negative
    /// values all yield the default.
    pub fn max_background_jobs(&self) -> i64 {
        match self.lookup("max_background_jobs") {
            Some(v) => match as_go_int(&v) {
                Some(n) if n > 0 => n,
                _ => DEFAULT_MAX_BACKGROUND_JOBS,
            },
            None => DEFAULT_MAX_BACKGROUND_JOBS,
        }
    }

    /// Go `GetMaxBackgroundJobs` equivalent; see
    /// [`ConfigSnapshot::max_background_jobs`].
    pub fn get_max_background_jobs(&self) -> i64 {
        self.max_background_jobs()
    }

    /// Per-request timeout for LLM API calls, mirroring Go's
    /// `GetRequestTimeout`: unset (or a non-integer value) yields the
    /// 120s default, a configured value of zero or less disables the
    /// timeout (`Duration::ZERO`), and a positive integer is that
    /// many seconds. Stored as integer seconds (`*int`) like the
    /// retry delays.
    pub fn request_timeout(&self) -> Duration {
        match self.lookup("request_timeout") {
            Some(v) => match as_go_int(&v) {
                Some(n) if n > 0 => Duration::from_secs(n as u64),
                Some(_) => Duration::ZERO,
                None => DEFAULT_REQUEST_TIMEOUT,
            },
            None => DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// Go `GetRequestTimeout` equivalent; see
    /// [`ConfigSnapshot::request_timeout`].
    pub fn get_request_timeout(&self) -> Duration {
        self.request_timeout()
    }

    /// The configured custom-agent directories
    /// (`options.agents_paths`, Go `Options.AgentsPaths`): verbatim
    /// string entries only, in order. Absent or non-array yields an
    /// empty list (callers then fall back to the Go defaults);
    /// non-string entries are dropped.
    pub fn agents_paths(&self) -> Vec<String> {
        match self.lookup("agents_paths") {
            Some(Value::Array(list)) => list
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Whether automatic summarization is disabled
    /// (`options.disable_auto_summarize`, Go `Options.DisableAutoSummarize`);
    /// absent or non-bool yields false (auto-summarize enabled).
    pub fn disable_auto_summarize(&self) -> bool {
        match self.lookup("disable_auto_summarize") {
            Some(v) => v.as_bool().unwrap_or(false),
            None => false,
        }
    }

    /// Go `Options.GetDisableAutoSummarize` equivalent; see
    /// [`ConfigSnapshot::disable_auto_summarize`].
    pub fn get_disable_auto_summarize(&self) -> bool {
        self.disable_auto_summarize()
    }

    /// Whether the integrated pinentry is enabled, mirroring Go's
    /// `GetPinentryIntegrated` (`config.go:654-659`): enabled by
    /// default, so a missing or non-bool `pinentry_integrated`
    /// yields true.
    pub fn pinentry_integrated(&self) -> bool {
        match self.lookup("pinentry_integrated") {
            Some(v) => v.as_bool().unwrap_or(true),
            None => true,
        }
    }

    /// Go `Options.GetPinentryIntegrated` equivalent; see
    /// [`ConfigSnapshot::pinentry_integrated`].
    pub fn get_pinentry_integrated(&self) -> bool {
        self.pinentry_integrated()
    }

    /// How long an entered GPG passphrase may stay in memory,
    /// mirroring Go's `GetPinentryCacheTimeout` (`config.go:663-671`):
    /// integer seconds from `pinentry_cache_timeout`; missing,
    /// non-integer, zero, or negative disables the cache
    /// (`Duration::ZERO`), as does Go's default of 0.
    pub fn pinentry_cache_timeout(&self) -> Duration {
        match self.lookup("pinentry_cache_timeout") {
            Some(v) => match as_go_int(&v) {
                Some(secs) if secs > 0 => Duration::from_secs(secs as u64),
                _ => Duration::ZERO,
            },
            None => Duration::ZERO,
        }
    }

    /// Go `Options.GetPinentryCacheTimeout` equivalent; see
    /// [`ConfigSnapshot::pinentry_cache_timeout`].
    pub fn get_pinentry_cache_timeout(&self) -> Duration {
        self.pinentry_cache_timeout()
    }

    /// The selected large model's context window from the snapshot's
    /// provider catalogs, mirroring Go's `Config.GetModel`
    /// (`internal/config/config.go`): the `models.large` selection's
    /// `(provider, model)` is matched by `id` in
    /// `providers[<provider>].models`, then `chatgpt_models`, then
    /// `grok_models`, and that entry's `context_window` (the catwalk
    /// `Model` wire field) is returned. Unknown selection or a
    /// non-integer window yields 0 (Go's unknown-window sentinel:
    /// auto-summarize never fires).
    pub fn selected_model_context_window(&self) -> i64 {
        let Some(selection) = self.get_path("models.large") else {
            return 0;
        };
        let (Some(provider), Some(model)) = (
            selection.get("provider").and_then(Value::as_str),
            selection.get("model").and_then(Value::as_str),
        ) else {
            return 0;
        };
        self.context_window_for(provider, model)
    }

    /// The `context_window` of catalog model `(provider, model)` in
    /// this snapshot, mirroring Go's `Config.GetModel` search order
    /// (`models`, then `chatgpt_models`, then `grok_models` under
    /// `providers[<provider>]`): the first entry whose `id` matches
    /// wins and its window is returned as-is (0 when the entry
    /// carries none or a non-integer); no match anywhere yields 0
    /// (Go's unknown-window sentinel: auto-summarize never fires).
    pub fn context_window_for(&self, provider: &str, model: &str) -> i64 {
        if provider.is_empty() || model.is_empty() {
            return 0;
        }
        let Some(entry) = self
            .get_path("providers")
            .and_then(Value::as_object)
            .and_then(|providers| providers.get(provider))
        else {
            return 0;
        };
        for catalog in ["models", "chatgpt_models", "grok_models"] {
            let Some(list) = entry.get(catalog).and_then(Value::as_array) else {
                continue;
            };
            for candidate in list {
                if candidate.get("id").and_then(Value::as_str) == Some(model) {
                    return candidate
                        .get("context_window")
                        .and_then(as_go_int)
                        .unwrap_or(0);
                }
            }
        }
        0
    }

    /// The display name of catalog model `(provider, model)`, or the
    /// model id when the entry is missing or unnamed — Go's
    /// `sessionAgent.modelDisplayName`, which the assistant message
    /// persists as `model_name` so a client keeps showing a readable
    /// name after the model is renamed or removed.
    pub fn model_display_name(&self, provider: &str, model: &str) -> String {
        if model.is_empty() {
            return String::new();
        }
        let entry = self
            .get_path("providers")
            .and_then(Value::as_object)
            .and_then(|providers| providers.get(provider));
        if let Some(entry) = entry {
            for catalog in ["models", "chatgpt_models", "grok_models"] {
                let Some(list) = entry.get(catalog).and_then(Value::as_array) else {
                    continue;
                };
                for candidate in list {
                    if candidate.get("id").and_then(Value::as_str) == Some(model) {
                        if let Some(name) = candidate.get("name").and_then(Value::as_str)
                            && !name.is_empty()
                        {
                            return name.to_string();
                        }
                        return model.to_string();
                    }
                }
            }
        }
        model.to_string()
    }
}

impl Default for ConfigSnapshot {
    fn default() -> Self {
        ConfigSnapshot::new(None)
    }
}

fn ensure_object(value: &mut Value) {
    if !value.is_object() {
        *value = Value::Object(Map::new());
    }
}

/// Sets a dotted `key` path on a JSON snapshot, creating intermediate
/// objects. Returns false for an empty key.
pub fn apply_set(root: &mut Value, key: &str, new_value: Value) -> bool {
    let parts: Vec<&str> = key.split('.').filter(|p| !p.is_empty()).collect();
    if parts.is_empty() {
        return false;
    }
    ensure_object(root);
    let mut cur = root;
    for part in &parts[..parts.len() - 1] {
        // `cur` is an object at every step: the root was ensured and
        // each descent either reuses an object or installs one.
        let obj = cur.as_object_mut().expect("object ensured above");
        let next = obj
            .entry((*part).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !next.is_object() {
            *next = Value::Object(Map::new());
        }
        cur = next;
    }
    let last = parts[parts.len() - 1];
    cur.as_object_mut()
        .expect("object ensured above")
        .insert(last.to_string(), new_value);
    true
}

/// Removes a dotted `key` path from a JSON snapshot. Returns whether
/// anything was removed.
pub fn apply_remove(root: &mut Value, key: &str) -> bool {
    let parts: Vec<&str> = key.split('.').filter(|p| !p.is_empty()).collect();
    if parts.is_empty() {
        return false;
    }
    fn remove_at(cur: &mut Value, parts: &[&str]) -> bool {
        let Some(obj) = cur.as_object_mut() else {
            return false;
        };
        if parts.len() == 1 {
            return obj.remove(parts[0]).is_some();
        }
        match obj.get_mut(parts[0]) {
            Some(next) => remove_at(next, &parts[1..]),
            None => false,
        }
    }
    remove_at(root, &parts)
}

/// Applies a selected-model value to a JSON snapshot at
/// `models.<model_type>`; see [`ConfigSnapshot::apply_model`].
pub fn apply_model(root: &mut Value, model_type: &str, model: &Value) {
    if model_type.is_empty() {
        return;
    }
    ensure_object(root);
    let Value::Object(obj) = root else {
        return;
    };
    let models = obj
        .entry("models".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if !models.is_object() {
        *models = Value::Object(Map::new());
    }
    models
        .as_object_mut()
        .expect("object ensured above")
        .insert(model_type.to_string(), model.clone());
    apply_recent_model(obj, model_type, model);
}

/// Maintains `recent_models.<model_type>` the way Go's
/// `nextRecentModels` does: prepend {provider, model} when both are
/// non-empty, drop earlier duplicates of the same pair, keep at most
/// [`MAX_RECENT_MODELS_PER_TYPE`] entries. No-op when the model lacks
/// either field or the list is already current.
fn apply_recent_model(obj: &mut Map<String, Value>, model_type: &str, model: &Value) {
    let (Some(provider), Some(model_id)) = (
        model.get("provider").and_then(Value::as_str),
        model.get("model").and_then(Value::as_str),
    ) else {
        return;
    };
    if provider.is_empty() || model_id.is_empty() {
        return;
    }
    let entry = serde_json::json!({"model": model_id, "provider": provider});
    let recent = obj
        .entry("recent_models".to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if !recent.is_object() {
        *recent = Value::Object(Map::new());
    }
    let list_entry = recent
        .as_object_mut()
        .expect("object ensured above")
        .entry(model_type.to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    if !list_entry.is_array() {
        *list_entry = Value::Array(Vec::new());
    }
    let Value::Array(list) = list_entry else {
        return;
    };
    let current: Vec<Value> = list.clone();
    let mut without: Vec<Value> = current
        .into_iter()
        .filter(|existing| {
            existing.get("provider").and_then(Value::as_str) != Some(provider)
                || existing.get("model").and_then(Value::as_str) != Some(model_id)
        })
        .collect();
    let mut updated = vec![entry];
    updated.append(&mut without);
    updated.truncate(MAX_RECENT_MODELS_PER_TYPE);
    *list = updated;
}

/// Parses a duration from a JSON value where the Go field is an
/// integer-seconds pointer (`*int`): only JSON integers count; a
/// fractional number, a string, or any other shape is rejected (None),
/// matching Go's `json.Unmarshal` into `*int`.
pub fn parse_duration_value(value: &Value) -> Option<Duration> {
    retry_delay_seconds(value).and_then(|secs| {
        if secs >= 0 {
            Some(Duration::from_secs(secs as u64))
        } else {
            None
        }
    })
}

/// Reads a Go `*int` seconds field: `Some(n)` only for JSON integers
/// (a float like `4.0` with no fraction is an integer in serde_json's
/// number model only when written without a decimal point; `4.5` and
/// `"4s"` are rejected, as Go would reject them for `*int`).
pub fn retry_delay_seconds(value: &Value) -> Option<i64> {
    as_go_int(value)
}

/// Reads a JSON value the way Go reads an `int` field: an integer
/// number (including `4.0`-valued floats with no fractional part are
/// rejected by Go's decoder for int fields — only integral literals
/// count), anything else is None.
pub fn as_go_int(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64().or_else(|| {
            n.as_u64()
                .and_then(|u| i64::try_from(u).ok())
                // A float with an integral value (e.g. 4.0 written by
                // another JSON encoder) is not accepted by Go into an
                // int field; serde_json reports it via as_f64 only
                // when it has a fraction, which is exactly the reject
                // case. as_i64 above already covers integral literals.
                .or_else(|| {
                    n.as_f64().and_then(|f| {
                        if f.fract() == 0.0 {
                            Some(f as i64)
                        } else {
                            None
                        }
                    })
                })
        }),
        _ => None,
    }
}

/// Parses a Go `time.ParseDuration` string into a Duration. Returns
/// None for malformed input or a negative result.
pub fn parse_go_duration(s: &str) -> Option<Duration> {
    let text = s.trim();
    if text.is_empty() {
        return None;
    }
    if text == "0" {
        return Some(Duration::ZERO);
    }
    let (neg, mut rest) = match text.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    if rest.is_empty() {
        return None;
    }
    const UNITS: [(&str, Duration); 8] = [
        ("ns", Duration::from_nanos(1)),
        ("us", Duration::from_micros(1)),
        ("µs", Duration::from_micros(1)),
        ("μs", Duration::from_micros(1)),
        ("ms", Duration::from_millis(1)),
        ("s", Duration::from_secs(1)),
        ("m", Duration::from_secs(60)),
        ("h", Duration::from_secs(3600)),
    ];
    let mut total = Duration::ZERO;
    while !rest.is_empty() {
        let num_len = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        if num_len == 0 {
            return None;
        }
        let amount: f64 = rest[..num_len].parse().ok()?;
        rest = &rest[num_len..];
        if rest.is_empty() {
            return None;
        }
        let mut matched: Option<(usize, Duration)> = None;
        for (unit, scale) in UNITS {
            if rest.starts_with(unit) {
                matched = Some((unit.len(), scale));
                break;
            }
        }
        let (ulen, scale) = matched?;
        rest = &rest[ulen..];
        total += scale.mul_f64(amount);
    }
    if neg {
        return None;
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn retry_defaults_match_go() {
        let snap = ConfigSnapshot::default();
        assert_eq!(snap.retry_max_attempts(), 0);
        assert_eq!(snap.retry_initial_delay(), Duration::from_secs(2));
        assert_eq!(snap.retry_max_delay(), Duration::from_secs(8));
        assert_eq!(snap.max_background_jobs(), 50);
        assert_eq!(snap.get_max_background_jobs(), 50);
        assert_eq!(snap.request_timeout(), Duration::from_secs(120));
        assert_eq!(snap.get_request_timeout(), Duration::from_secs(120));
    }

    #[test]
    fn request_timeout_matches_go_unset_zero_and_positive_rules() {
        // Unset means the 120s default; an explicit positive integer
        // is that many seconds; zero or negative disables (Go's
        // `*o.RequestTimeout <= 0` branch); a non-integer value is
        // not a Go `*int` and falls back to the default.
        let snap = ConfigSnapshot::from_value(json!({
            "options": {"request_timeout": 300}
        }));
        assert_eq!(snap.get_request_timeout(), Duration::from_secs(300));

        let snap = ConfigSnapshot::from_value(json!({"request_timeout": 45}));
        assert_eq!(snap.get_request_timeout(), Duration::from_secs(45));

        for disabled in [0, -1, -300] {
            let snap = ConfigSnapshot::from_value(json!({
                "options": {"request_timeout": disabled}
            }));
            assert_eq!(
                snap.get_request_timeout(),
                Duration::ZERO,
                "{disabled} disables the timeout"
            );
        }

        for bogus in [json!("120"), json!(1.5), json!(true), json!(null)] {
            let snap = ConfigSnapshot::from_value(json!({
                "options": {"request_timeout": bogus}
            }));
            assert_eq!(
                snap.get_request_timeout(),
                Duration::from_secs(120),
                "non-integer {bogus} falls back to the default"
            );
        }
    }

    #[test]
    fn retry_typed_accessors_read_top_level_and_options() {
        let snap = ConfigSnapshot::from_value(json!({
            "retry_max_attempts": 3,
            "options": {"retry_initial_delay": 3, "retry_max_delay": 9}
        }));
        assert_eq!(snap.get_retry_max_attempts(), 3);
        assert_eq!(snap.get_retry_initial_delay(), Duration::from_secs(3));
        assert_eq!(snap.get_retry_max_delay(), Duration::from_secs(9));
    }

    #[test]
    fn retry_getters_match_go_non_positive_and_non_int_rules() {
        let snap = ConfigSnapshot::from_value(json!({
            "options": {
                "retry_max_attempts": -2,
                "retry_initial_delay": 0,
                "retry_max_delay": -5,
                "max_background_jobs": 0
            }
        }));
        assert_eq!(snap.get_retry_max_attempts(), 0);
        assert_eq!(snap.get_retry_initial_delay(), Duration::from_secs(2));
        assert_eq!(snap.get_retry_max_delay(), Duration::from_secs(8));
        assert_eq!(snap.get_max_background_jobs(), 50);

        let snap = ConfigSnapshot::from_value(json!({
            "options": {
                "retry_max_attempts": 2.5,
                "retry_initial_delay": "250ms",
                "retry_max_delay": 1.5,
                "max_background_jobs": -3
            }
        }));
        assert_eq!(snap.get_retry_max_attempts(), 0);
        assert_eq!(snap.get_retry_initial_delay(), Duration::from_secs(2));
        assert_eq!(snap.get_retry_max_delay(), Duration::from_secs(8));
        assert_eq!(snap.get_max_background_jobs(), 50);

        let snap = ConfigSnapshot::from_value(json!({
            "options": {
                "retry_max_attempts": 5,
                "retry_initial_delay": 1,
                "retry_max_delay": 60,
                "max_background_jobs": 200
            }
        }));
        assert_eq!(snap.get_retry_max_attempts(), 5);
        assert_eq!(snap.get_retry_initial_delay(), Duration::from_secs(1));
        assert_eq!(snap.get_retry_max_delay(), Duration::from_secs(60));
        assert_eq!(snap.get_max_background_jobs(), 200);
    }

    #[test]
    fn budget_getters_read_disable_auto_summarize_and_selected_context_window() {
        // Defaults: auto-summarize enabled, context window unknown (0).
        let snap = ConfigSnapshot::default();
        assert!(!snap.disable_auto_summarize());
        assert!(!snap.get_disable_auto_summarize());
        assert_eq!(snap.selected_model_context_window(), 0);

        let snap = ConfigSnapshot::from_value(json!({
            "options": {"disable_auto_summarize": true}
        }));
        assert!(snap.disable_auto_summarize());
        assert!(snap.get_disable_auto_summarize());

        for bogus in [json!(1), json!("true"), json!(null)] {
            let snap = ConfigSnapshot::from_value(json!({
                "options": {"disable_auto_summarize": bogus}
            }));
            assert!(
                !snap.disable_auto_summarize(),
                "non-bool {bogus} stays enabled (Go bool field)"
            );
        }

        // Catalog entry: providers[<selected provider>].models[]
        // matching models.large.model (Go `Config.GetModel`).
        let snap = ConfigSnapshot::from_value(json!({
            "models": {"large": {"model": "m1", "provider": "p1"}},
            "providers": {"p1": {"id": "p1", "models": [
                {"id": "other", "context_window": 111},
                {"id": "m1", "context_window": 300000}
            ]}}
        }));
        assert_eq!(snap.selected_model_context_window(), 300_000);

        // Subscription catalogs are searched after `models`, in Go's
        // order (ChatGPT, then Grok).
        let snap = ConfigSnapshot::from_value(json!({
            "models": {"large": {"model": "m1", "provider": "p1"}},
            "providers": {"p1": {"id": "p1",
                "chatgpt_models": [{"id": "m1", "context_window": 222}],
                "grok_models": [{"id": "m1", "context_window": 333}]
            }}
        }));
        assert_eq!(snap.selected_model_context_window(), 222);

        let snap = ConfigSnapshot::from_value(json!({
            "models": {"large": {"model": "m1", "provider": "p1"}},
            "providers": {"p1": {"id": "p1",
                "grok_models": [{"id": "m1", "context_window": 333}]
            }}
        }));
        assert_eq!(snap.selected_model_context_window(), 333);

        // Unknown model/provider, missing selection, and non-integer
        // windows all resolve to 0 (never trigger).
        for value in [
            json!({"models": {"large": {"model": "nope", "provider": "p1"}},
                   "providers": {"p1": {"models": [{"id": "m1", "context_window": 5}]}}}),
            json!({"models": {"large": {"model": "m1", "provider": "ghost"}},
                   "providers": {"p1": {"models": [{"id": "m1", "context_window": 5}]}}}),
            json!({"providers": {"p1": {"models": [{"id": "m1", "context_window": 5}]}}}),
            json!({"models": {"large": {"model": "m1", "provider": "p1"}},
                   "providers": {"p1": {"models": [{"id": "m1", "context_window": 1.5}]}}}),
            json!({"models": {"large": {"model": "m1", "provider": "p1"}},
                   "providers": {"p1": {"models": [{"id": "m1", "context_window": "300k"}]}}}),
        ] {
            let snap = ConfigSnapshot::from_value(value.clone());
            assert_eq!(snap.selected_model_context_window(), 0, "{value}");
        }

        // Direct (provider, model) lookup for override models: same
        // catalog search, first match wins even when its window is
        // absent (0, no fall-through to later catalogs).
        let snap = ConfigSnapshot::from_value(json!({
            "providers": {"p1": {"id": "p1",
                "models": [{"id": "m1"}],
                "grok_models": [{"id": "m1", "context_window": 333}]
            }}
        }));
        assert_eq!(
            snap.context_window_for("p1", "m1"),
            0,
            "first match (no cw) wins"
        );
        assert_eq!(snap.context_window_for("p1", "ghost"), 0);
        assert_eq!(snap.context_window_for("ghost", "m1"), 0);
        assert_eq!(snap.context_window_for("", "m1"), 0);
        assert_eq!(snap.context_window_for("p1", ""), 0);
    }

    #[test]
    fn set_remove_and_model_mutate_the_snapshot() {
        let mut snap = ConfigSnapshot::from_value(json!({"a": {"b": 1}}));
        assert!(snap.apply_set("a.c", json!(2)));
        assert!(snap.apply_set("x.y.z", json!("deep")));
        assert_eq!(
            snap.as_value(),
            &json!({"a": {"b": 1, "c": 2}, "x": {"y": {"z": "deep"}}})
        );
        assert!(snap.apply_remove("a.b"));
        assert!(!snap.apply_remove("a.b"));
        snap.apply_model("large", &json!({"model": "gpt-x", "provider": "openai"}));
        assert_eq!(snap.get_path("models.large.model"), Some(&json!("gpt-x")));
        assert_eq!(
            snap.get_path("models.large.provider"),
            Some(&json!("openai"))
        );
        assert_eq!(
            snap.get_path("recent_models.large"),
            Some(&json!([{"model": "gpt-x", "provider": "openai"}]))
        );
        // Re-applying the same model dedupes the recents list.
        snap.apply_model("large", &json!({"model": "gpt-x", "provider": "openai"}));
        assert_eq!(
            snap.get_path("recent_models.large").unwrap()[0]["model"],
            json!("gpt-x")
        );
        assert_eq!(
            snap.get_path("recent_models.large")
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn free_functions_operate_on_raw_values() {
        let mut v = json!({});
        assert!(apply_set(&mut v, "k", json!(1)));
        assert_eq!(v, json!({"k": 1}));
        assert!(apply_remove(&mut v, "k"));
        apply_model(&mut v, "small", &json!({"model": "m", "provider": "p"}));
        assert_eq!(v["models"]["small"]["model"], "m");
        assert_eq!(v["recent_models"]["small"][0]["provider"], "p");
    }

    #[test]
    fn go_duration_parsing() {
        assert_eq!(parse_go_duration("2s"), Some(Duration::from_secs(2)));
        assert_eq!(parse_go_duration("1.5s"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_go_duration("1m30s"), Some(Duration::from_secs(90)));
        assert_eq!(parse_go_duration("0"), Some(Duration::ZERO));
        assert_eq!(parse_go_duration("bogus"), None);
        assert_eq!(parse_go_duration("-1s"), None);
        assert_eq!(
            parse_duration_value(&json!(4)),
            Some(Duration::from_secs(4))
        );
        assert_eq!(parse_duration_value(&json!(4.5)), None);
        assert_eq!(parse_duration_value(&json!("250ms")), None);
        assert_eq!(parse_duration_value(&json!(-1)), None);
    }
}
