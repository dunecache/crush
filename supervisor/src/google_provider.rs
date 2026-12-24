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
//! covering both backends: the AI Studio API-key path and the
//! Vertex AI Google ADC path (every credential type dispatched
//! through [`google_adc`](crate::google_adc) — service-account
//! RS256 JWT, authorized-user refresh, external account/STS,
//! impersonation, and GCE metadata — with `publishers/google`
//! endpoint; the SSE parser is shared unchanged — only auth and
//! URL differ; see [`resolve_vertex_credentials`]). A stream that
//! ends without a `finishReason` simply ends — the supervisor's EOF
//! rule turns that into the run error, never a synthesized finish.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::google_adc::{GoogleCredentials, ReqwestGoogleHttp, token_for_credentials};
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
    /// Vertex mode when set (service-account Bearer auth +
    /// `publishers/google` path); `None` is the AI Studio
    /// `x-goog-api-key` path. Set via [`GoogleProvider::with_vertex`].
    pub vertex: Option<Arc<VertexMode>>,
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
    ) -> Self {
        GoogleProvider {
            transport,
            base_url,
            api_key,
            model,
            max_tokens: 0,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
            vertex: None,
        }
    }

    /// Puts the provider in Vertex mode: service-account Bearer
    /// auth (lazy JWT exchange, cached; success-path single-flight
    /// refresh — see [`VertexMode`]) against the `publishers/google` Gemini
    /// path under `project`/`location`. The `base_url` stays the
    /// request prefix (resolution defaults it to
    /// [`vertex_base_url`]`(location)`); an explicit
    /// `projects/`-shaped base is rebuilt without duplication (see
    /// [`vertex_gemini_url`]). The AI Studio `api_key` is ignored
    /// in this mode.
    pub fn with_vertex(
        mut self,
        credentials: GoogleCredentials,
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
        // Vertex mode swaps only auth + URL (Go `send`): the Bearer
        // token mints lazily inside the async block (success-path
        // single-flight cache — see `vertex_access_token`;
        // exchange failures surface here, never at resolution)
        // and the path gains the projects/locations/publishers prefix.
        let vertex = self.vertex.clone();
        let vertex_base = self.base_url.clone();
        let vertex_model = self.model.clone();
        Box::pin(async move {
            let (url, headers) = match &vertex {
                Some(mode) => {
                    let (access, token_type) = vertex_access_token(mode, &token).await?;
                    let token_type = if token_type.is_empty() {
                        "Bearer"
                    } else {
                        token_type.as_str()
                    };
                    (
                        vertex_gemini_url(
                            &vertex_base,
                            &mode.project,
                            &mode.location,
                            &vertex_model,
                        ),
                        vec![(
                            "authorization".to_string(),
                            format!("{token_type} {access}"),
                        )],
                    )
                }
                None => (url, headers),
            };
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

/// The OAuth2 scope Vertex AI requires (Go `vertexScope` in
/// `liteprovider/google/auth.go`, also `liteprovider/anthropic/
/// vertex.go`).
pub const VERTEX_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// Google's default OAuth2 token URL: Go `google.JWTTokenURL`
/// (`golang.org/x/oauth2/google/google.go:36`), used when the SA
/// file carries no `token_uri` (`jwtConfig` defaults `TokenURL`
/// to it — mirrored at exchange time by
/// [`effective_vertex_token_uri`]).
pub const VERTEX_DEFAULT_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";

/// Test/proxy seam overriding the Vertex token endpoint (wins
/// over the SA `token_uri` when set non-empty). Production never
/// sets it; tests point it at a mock token endpoint. (Added in
/// the fix round — the T1 brief named this seam but the exchange
/// initially read only the SA `token_uri`.)
pub const VERTEX_TOKEN_URL_ENV: &str = "CRUSH_GOOGLE_TOKEN_URL";

/// The effective token endpoint for an exchange: the
/// `CRUSH_GOOGLE_TOKEN_URL` override when set non-empty, else the
/// SA `token_uri`, else Go's [`VERTEX_DEFAULT_TOKEN_URL`]. The
/// JWT `aud` claim follows the same value (Go `aud` = TokenURL).
pub(crate) fn effective_vertex_token_uri(
    credentials: &GoogleCredentials,
    override_env: Option<&str>,
) -> String {
    if let Some(value) = override_env.filter(|value| !value.is_empty()) {
        return value.to_string();
    }
    if let Some(fields) = credentials.sa_fields()
        && !fields.token_uri.is_empty()
    {
        return fields.token_uri.clone();
    }
    VERTEX_DEFAULT_TOKEN_URL.to_string()
}

fn vertex_credentials_for_exchange(credentials: &GoogleCredentials) -> GoogleCredentials {
    let override_url = vertex_token_url_override_from_env();
    let token_uri = effective_vertex_token_uri(credentials, override_url.as_deref());
    let mut credentials = credentials.clone();
    match &mut credentials {
        GoogleCredentials::ServiceAccount(fields)
        | GoogleCredentials::GdchServiceAccount(fields) => fields.token_uri = token_uri,
        _ => {}
    }
    credentials
}

/// The process-environment form of [`effective_vertex_token_uri`]'s
/// override (read once per exchange; empty counts as unset).
fn vertex_token_url_override_from_env() -> Option<String> {
    std::env::var(VERTEX_TOKEN_URL_ENV)
        .ok()
        .filter(|value| !value.is_empty())
}

/// Refresh the cached access token this many seconds before its
/// expiry (controller pin; Go's `ReuseTokenSource` refreshes at
/// expiry, the supervisor refreshes early so a token cannot die
/// mid-request).
const VERTEX_TOKEN_REFRESH_BUFFER_SECS: i64 = 60;

pub fn resolve_vertex_credentials() -> Result<GoogleCredentials, String> {
    crate::google_adc::resolve_google_credentials()
}

/// The well-known ADC path under a home directory, mirroring Go
/// `wellKnownFile` (oauth2/google): unix
/// `$HOME/.config/gcloud/application_default_credentials.json`
/// (Go takes `$HOME` from `guessUnixHomeDir`: the `HOME` env var
/// first, then the OS user record — the supervisor reads the env
/// var only, a documented narrowing); Windows
/// `%APPDATA%/gcloud/application_default_credentials.json`.
#[cfg(not(target_os = "windows"))]
pub fn well_known_adc_path(home: &str) -> String {
    crate::google_adc::adc_well_known_path(home)
}

/// Windows form of [`well_known_adc_path`] (`%APPDATA%`).
#[cfg(target_os = "windows")]
pub fn well_known_adc_path(appdata: &str) -> String {
    crate::google_adc::adc_well_known_path(appdata)
}

/// Vertex mode state shared by every stream of one provider:
/// credentials, the resolved project/location, and the token
/// cache. The cache lock is held across the token exchange
/// (tokio `Mutex`): on success concurrent first calls share
/// exactly one exchange; on failure nothing is cached and each
/// queued waiter re-exchanges serially (Go `ReuseTokenSource`
/// parity — see `vertex_access_token`).
pub struct VertexMode {
    pub credentials: GoogleCredentials,
    pub project: String,
    pub location: String,
    pub cache: Arc<tokio::sync::Mutex<Option<(String, String, i64)>>>,
}

/// Go `vertexBaseURL(location)` (liteprovider/google/google.go):
/// the AI Platform host prefix for a location, with the `global`/
/// `us`/`eu` representative hosts special-cased.
pub fn vertex_base_url(location: &str) -> String {
    match location {
        "global" => "https://aiplatform.googleapis.com/".to_string(),
        "us" => "https://aiplatform.us.rep.googleapis.com/".to_string(),
        "eu" => "https://aiplatform.eu.rep.googleapis.com/".to_string(),
        _ => format!("https://{location}-aiplatform.googleapis.com/"),
    }
}

/// Builds the Vertex Gemini streaming URL (Go `endpoint()`):
/// `{base}/v1beta1/projects/{project}/locations/{location}/
/// publishers/google/models/{model}:streamGenerateContent?alt=sse`.
/// Go joins the path onto the configured base verbatim; the
/// supervisor additionally tolerates an explicit
/// `projects/`-shaped base by truncating its tail (the snapshot
/// shape that routes google entries into Vertex mode) and never
/// doubles a trailing `/v1beta1` prefix segment.
pub fn vertex_gemini_url(base_url: &str, project: &str, location: &str, model: &str) -> String {
    let trimmed = base_url.trim_end_matches('/');
    let tail = format!(
        "projects/{project}/locations/{location}/publishers/google/models/{model}:streamGenerateContent?alt=sse"
    );
    if let Some(idx) = trimmed.find("/projects/") {
        let prefix = &trimmed[..idx];
        if prefix.ends_with("/v1beta1") {
            format!("{prefix}/{tail}")
        } else {
            format!("{prefix}/v1beta1/{tail}")
        }
    } else if trimmed.ends_with("/v1beta1") {
        format!("{trimmed}/{tail}")
    } else {
        format!("{trimmed}/v1beta1/{tail}")
    }
}

/// Parses `(project, location)` out of a `projects/`-shaped base
/// URL (`.../projects/{p}/locations/{l}/...`), or `None` when the
/// shape is absent or truncated. Go never parses its base URL
/// (project/location arrive as constructor options); the
/// supervisor parses only as a sourcing fallback for snapshot
/// entries that carry the full Vertex URL in `base_url`.
pub fn parse_vertex_project_location(base_url: &str) -> Option<(String, String)> {
    let rest = base_url.split("/projects/").nth(1)?;
    let mut segments = rest.split('/');
    let project = segments.next()?;
    if project.is_empty() || segments.next()? != "locations" {
        return None;
    }
    let location = segments.next()?;
    if location.is_empty() {
        return None;
    }
    Some((project.to_string(), location.to_string()))
}

fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Returns a usable access token and token type for `mode`,
/// fetching only when the cache is empty or within
/// [`VERTEX_TOKEN_REFRESH_BUFFER_SECS`] of expiry. The tokio mutex
/// is held across the exchange.
///
/// Single-flight scope (fix round 1, I3 — the T1 wording claimed
/// unconditionally one shared exchange): on the **success** path
/// concurrent first calls share exactly one exchange (waiters
/// observe the cached token). On **failure** nothing is cached
/// (explicit decision: no negative cache/backoff), so each queued
/// waiter re-exchanges serially in turn — exact Go
/// `ReuseTokenSource` parity, where a failed `Token()` likewise
/// leaves the source empty for the next waiter. One stream
/// attempt never storms: a waiter exchanges at most once.
///
/// The blocking HTTP leg runs off the Tokio runtime worker so
/// `reqwest::blocking` never panics inside a runtime; the cache
/// lock remains held across the exchange for single-flight
/// semantics. Cancellation races the exchange like the previous
/// async client.
pub(crate) async fn vertex_access_token(
    mode: &VertexMode,
    cancel: &crate::supervisor::CancellationToken,
) -> Result<(String, String), ProviderError> {
    let mut guard = mode.cache.lock().await;
    let now = unix_now_secs();
    if let Some((token, token_type, expires_at)) = guard.as_ref()
        && now < *expires_at - VERTEX_TOKEN_REFRESH_BUFFER_SECS
    {
        return Ok((token.clone(), token_type.clone()));
    }
    let credentials = vertex_credentials_for_exchange(&mode.credentials);
    let exchange = tokio::task::spawn_blocking(move || {
        crate::google_adc::run_http_blocking(move || {
            token_for_credentials(&credentials, &ReqwestGoogleHttp::new(), now)
        })
    });
    let token = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            return Err(crate::transport::cancelled_error());
        }
        result = exchange => result.map_err(|_| {
            ProviderError::new("Vertex AI token exchange request failed")
        })?,
    }
    .map_err(ProviderError::new)?;
    *guard = Some((
        token.access_token.clone(),
        token.token_type.clone(),
        token.expires_at,
    ));
    Ok((token.access_token, token.token_type))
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
                provider_executed: false,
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
        let ProviderPart::ToolCall {
            id,
            name,
            input,
            provider_executed: false,
        } = &parts[0]
        else {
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

    // -----------------------------------------------------------------
    // Vertex service-account credentials: parse, JWT sign, URL build.
    // The RSA fixture is a test-only 2048-bit keypair generated once
    // with OpenSSL (ring 0.17 has no key-generation API); the same
    // fixtures back the provider_http mock-endpoint tests. Never
    // use these keys elsewhere.
    // -----------------------------------------------------------------

    const VERTEX_TEST_PRIVATE_KEY_PEM: &str =
        include_str!("../tests/fixtures/vertex_test_private.pem");
    const VERTEX_TEST_RSA_PUBLIC_DER: &[u8] =
        include_bytes!("../tests/fixtures/vertex_test_rsa_pub.der");

    fn vertex_sa_json(extra: serde_json::Value) -> String {
        let mut value = json!({
            "type": "service_account",
            "project_id": "proj",
            "private_key_id": "test-key-id",
            "private_key": VERTEX_TEST_PRIVATE_KEY_PEM,
            "client_email": "svc@proj.iam.gserviceaccount.com",
            "token_uri": "https://oauth2.googleapis.com/token",
        });
        value
            .as_object_mut()
            .expect("object")
            .extend(extra.as_object().expect("extra object").clone());
        value.to_string()
    }

    fn vertex_sa_credentials(extra: serde_json::Value) -> GoogleCredentials {
        crate::google_adc::parse_google_credentials(&vertex_sa_json(extra))
            .expect("service-account JSON parses")
    }

    #[test]
    fn vertex_sa_parse_accepts_service_account_fields() {
        let creds = vertex_sa_credentials(json!({}));
        assert_eq!(creds.token_source_kind(), "service_account");
        let fields = creds.sa_fields().expect("service-account fields");
        assert_eq!(fields.client_email, "svc@proj.iam.gserviceaccount.com");
        assert_eq!(fields.token_uri, "https://oauth2.googleapis.com/token");
        assert_eq!(fields.project_id, "proj");
        assert_eq!(fields.private_key_id, "test-key-id");
        assert_eq!(fields.quota_project_id, "");
    }

    #[test]
    fn vertex_sa_parse_rejects_missing_private_key_without_echoing_secret() {
        // A sentinel stands in for key material: signing names the
        // missing key only and must never echo file content.
        let sentinel = "SENTINEL-SECRET-MARKER";
        let raw = format!(
            "{{\"type\":\"service_account\",\"project_id\":\"proj\",\
             \"client_email\":\"svc@example.com\",\"token_uri\":\"https://oauth2.googleapis.com/token\",\
             \"note\":\"{sentinel}\"}}"
        );
        let creds = crate::google_adc::parse_google_credentials(&raw).expect("missing key parses");
        let fields = creds.sa_fields().expect("service-account fields");
        assert!(fields.private_key.is_empty());
        let err = crate::google_adc::sign_service_account_jwt(
            fields,
            "https://oauth2.googleapis.com/token",
            1_700_000_000,
        )
        .expect_err("missing private_key must not sign");
        assert!(err.contains("private_key"), "names the gap: {err}");
        assert!(
            !err.contains(sentinel),
            "secret material never echoes: {err}"
        );
    }

    #[test]
    fn vertex_sa_parse_rejects_missing_fields_by_name() {
        // Wrong field types are named without echoing values; absent
        // optional fields settle empty and are enforced post-sourcing.
        let mut value: Value =
            serde_json::from_str(&vertex_sa_json(json!({}))).expect("fixture parses");
        value
            .as_object_mut()
            .expect("object")
            .remove("client_email");
        let creds = crate::google_adc::parse_google_credentials(&value.to_string())
            .expect("missing client_email parses");
        assert_eq!(creds.sa_fields().expect("fields").client_email, "");

        value["client_email"] = json!(12345);
        let err = crate::google_adc::parse_google_credentials(&value.to_string())
            .expect_err("wrong field type must not parse");
        assert!(
            err.contains("client_email"),
            "wrong-type error names the field: {err}"
        );
        assert!(!err.contains("12345"), "values never echo: {err}");
    }

    #[test]
    fn vertex_sa_parse_allows_missing_project_and_token_uri() {
        // Fix round 1 (I1): project and token_uri are not parse-time
        // requirements — the project is enforced post-sourcing at
        // resolution and token_uri defaults to Go's JWTTokenURL at
        // exchange time, so a projectless/tokenless SA file parses.
        let mut value: Value =
            serde_json::from_str(&vertex_sa_json(json!({}))).expect("fixture parses");
        value.as_object_mut().expect("object").remove("project_id");
        value.as_object_mut().expect("object").remove("token_uri");
        let creds = crate::google_adc::parse_google_credentials(&value.to_string())
            .expect("projectless/tokenless SA JSON parses");
        let fields = creds.sa_fields().expect("fields");
        assert_eq!(fields.project_id, "");
        assert_eq!(fields.token_uri, "");
        assert_eq!(creds.sa_project(), "");
    }

    #[test]
    fn vertex_token_uri_resolution_precedence_and_go_default() {
        use base64::Engine;
        let mut creds = vertex_sa_credentials(json!({}));
        if let GoogleCredentials::ServiceAccount(fields) = &mut creds {
            fields.token_uri = "https://example.test/token".to_string();
        }
        assert_eq!(
            effective_vertex_token_uri(&creds, Some("http://127.0.0.1/token")),
            "http://127.0.0.1/token",
            "env override wins over the SA token_uri (test seam)"
        );
        assert_eq!(
            effective_vertex_token_uri(&creds, None),
            "https://example.test/token",
            "SA token_uri wins over the Go default"
        );
        if let GoogleCredentials::ServiceAccount(fields) = &mut creds {
            fields.token_uri = String::new();
        }
        assert_eq!(
            effective_vertex_token_uri(&creds, Some("http://127.0.0.1/token")),
            "http://127.0.0.1/token",
            "absent token_uri + env override -> override used"
        );
        assert_eq!(
            effective_vertex_token_uri(&creds, None),
            "https://oauth2.googleapis.com/token",
            "absent both -> Go JWTTokenURL (oauth2/google/google.go:36)"
        );
        assert_eq!(
            effective_vertex_token_uri(&creds, Some("")),
            "https://oauth2.googleapis.com/token",
            "an empty env override counts as unset"
        );
        // The JWT aud follows the effective endpoint (Go aud=TokenURL).
        let effective = effective_vertex_token_uri(&creds, None);
        let fields = creds.sa_fields().expect("service-account fields");
        let assertion =
            crate::google_adc::sign_service_account_jwt(fields, &effective, 1_700_000_000)
                .expect("JWT signs");
        let claims_segment = assertion.split('.').nth(1).expect("claims segment");
        let claims: Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(claims_segment)
                .expect("claims decode"),
        )
        .expect("claims JSON");
        assert_eq!(claims["aud"], "https://oauth2.googleapis.com/token");
    }

    #[test]
    fn vertex_sa_parse_malformed_json_error_names_no_content() {
        let sentinel = "SENTINEL-SECRET-MARKER";
        let raw = format!("{{\"type\":\"service_account\",\"private_key\":\"{sentinel}\"");
        let err = crate::google_adc::parse_google_credentials(&raw)
            .expect_err("malformed JSON must not resolve");
        assert!(
            !err.contains(sentinel),
            "parse errors never echo content: {err}"
        );
        assert!(err.contains("not valid JSON"), "clean gap wording: {err}");
    }

    #[test]
    fn vertex_sa_debug_redacts_private_key() {
        let creds = vertex_sa_credentials(json!({}));
        let rendered = format!("{creds:?}");
        assert!(
            !rendered.contains("BEGIN PRIVATE KEY"),
            "PEM header must never print: {rendered}"
        );
        assert!(
            !rendered.contains("MIIEvQIBADANBgkq"),
            "key body must never print: {rendered}"
        );
        assert!(
            rendered.contains("[redacted]"),
            "redaction marker: {rendered}"
        );
        assert!(
            rendered.contains("svc@proj.iam.gserviceaccount.com"),
            "client email stays visible: {rendered}"
        );
    }

    #[test]
    fn vertex_sa_jwt_signs_and_verifies_with_test_public_key() {
        use base64::Engine;
        let creds = vertex_sa_credentials(json!({}));
        let fields = creds.sa_fields().expect("service-account fields");
        let now = 1_700_000_000_i64;
        let assertion = crate::google_adc::sign_service_account_jwt(fields, &fields.token_uri, now)
            .expect("JWT signs");
        let parts: Vec<&str> = assertion.split('.').collect();
        assert_eq!(parts.len(), 3);
        let decode = |segment: &str| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(segment)
                .expect("base64url segment decodes")
        };
        let header: Value = serde_json::from_slice(&decode(parts[0])).expect("header JSON");
        assert_eq!(header["alg"], "RS256");
        assert_eq!(header["typ"], "JWT");
        let claims: Value = serde_json::from_slice(&decode(parts[1])).expect("claims JSON");
        assert_eq!(claims["iss"], "svc@proj.iam.gserviceaccount.com");
        assert_eq!(
            claims["scope"],
            "https://www.googleapis.com/auth/cloud-platform"
        );
        assert_eq!(claims["aud"], "https://oauth2.googleapis.com/token");
        // Go jws encodes iat = now - 10s and exp = iat + 1h.
        assert_eq!(claims["iat"], now - 10);
        assert_eq!(claims["exp"].as_i64().expect("exp") - now + 10, 3600);
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let signature = decode(parts[2]);
        ring::signature::UnparsedPublicKey::new(
            &ring::signature::RSA_PKCS1_2048_8192_SHA256,
            VERTEX_TEST_RSA_PUBLIC_DER,
        )
        .verify(signing_input.as_bytes(), &signature)
        .expect("signature verifies against the test public key");
    }

    #[test]
    fn vertex_base_url_matches_go_hosts() {
        // Go `vertexBaseURL` (liteprovider/google/google.go).
        assert_eq!(
            vertex_base_url("global"),
            "https://aiplatform.googleapis.com/"
        );
        assert_eq!(
            vertex_base_url("us"),
            "https://aiplatform.us.rep.googleapis.com/"
        );
        assert_eq!(
            vertex_base_url("eu"),
            "https://aiplatform.eu.rep.googleapis.com/"
        );
        assert_eq!(
            vertex_base_url("us-central1"),
            "https://us-central1-aiplatform.googleapis.com/"
        );
    }

    #[test]
    fn vertex_gemini_url_builds_aiplatform_path() {
        // Default host: Go endpoint() joins
        // v1beta1/projects/{p}/locations/{l}/publishers/google/models/{m}.
        assert_eq!(
            vertex_gemini_url(
                &vertex_base_url("us-central1"),
                "proj",
                "us-central1",
                "gemini-x",
            ),
            "https://us-central1-aiplatform.googleapis.com/v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x:streamGenerateContent?alt=sse"
        );
        // Bare custom base (mock servers): the full path appends once.
        assert_eq!(
            vertex_gemini_url("http://127.0.0.1:9", "proj", "us-central1", "gemini-x"),
            "http://127.0.0.1:9/v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x:streamGenerateContent?alt=sse"
        );
        // Explicit projects/-shaped base: rebuilt from the passed
        // project/location without duplicating the projects/ tail.
        assert_eq!(
            vertex_gemini_url(
                "https://eu-aiplatform.googleapis.com/v1beta1/projects/base-proj/locations/eu-west-1/publishers/google/models/gemini-x",
                "base-proj",
                "eu-west-1",
                "gemini-x",
            ),
            "https://eu-aiplatform.googleapis.com/v1beta1/projects/base-proj/locations/eu-west-1/publishers/google/models/gemini-x:streamGenerateContent?alt=sse"
        );
    }

    #[test]
    fn vertex_parse_project_location_from_base() {
        assert_eq!(
            parse_vertex_project_location(
                "https://us-central1-aiplatform.googleapis.com/v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x"
            ),
            Some(("proj".to_string(), "us-central1".to_string()))
        );
        assert_eq!(
            parse_vertex_project_location("https://example.com/v1"),
            None
        );
        assert_eq!(
            parse_vertex_project_location("https://example.com/projects/only"),
            None
        );
    }

    #[cfg(not(target_os = "windows"))]
    #[test]
    fn vertex_well_known_adc_path_is_home_config_gcloud() {
        // Go `wellKnownFile` (oauth2/google/default.go): on unix the
        // path is $HOME/.config/gcloud/application_default_credentials.json
        // with $HOME from guessUnixHomeDir (env HOME first).
        assert_eq!(
            well_known_adc_path("/home/user"),
            "/home/user/.config/gcloud/application_default_credentials.json"
        );
    }

    #[test]
    fn google_credentials_accepts_authorized_user_and_external_types() {
        use crate::google_adc::{GoogleCredentials, parse_google_credentials};

        let user = parse_google_credentials(
            r#"{"type":"authorized_user","client_id":"cid","client_secret":"sec","refresh_token":"rt","token_uri":"https://oauth2.example/token","quota_project_id":"q"}"#,
        )
        .expect("authorized_user parses");
        assert_eq!(user.token_source_kind(), "authorized_user");
        assert!(user.sa_fields().is_none());
        assert_eq!(user.sa_project(), "q");
        let GoogleCredentials::AuthorizedUser(fields) = &user else {
            panic!("expected authorized_user variant");
        };
        assert_eq!(fields.client_id, "cid");
        assert_eq!(fields.refresh_token, "rt");

        let external = parse_google_credentials(
            r#"{"type":"external_account","audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/x","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"https://sts.example/token","credential_source":{"file":"/tmp/subj"},"quota_project_id":"ext-q"}"#,
        )
        .expect("external_account parses");
        assert_eq!(external.token_source_kind(), "external_account");
        assert!(external.sa_fields().is_none());
        assert_eq!(external.sa_project(), "ext-q");
        let GoogleCredentials::ExternalAccount(fields) = &external else {
            panic!("expected external_account variant");
        };
        assert_eq!(fields.credential_source.file, "/tmp/subj");

        let eau = parse_google_credentials(
            r#"{"type":"external_account_authorized_user","audience":"aud","refresh_token":"rt","token_url":"https://sts.example/token","client_id":"cid","client_secret":"sec","quota_project_id":"eau-q"}"#,
        )
        .expect("external_account_authorized_user parses");
        assert_eq!(eau.token_source_kind(), "external_account_authorized_user");
        assert_eq!(eau.sa_project(), "eau-q");

        // Go `ConfigFromJSON` tries web/installed client_credentials
        // JSON first; the supervisor never opens a browser, so such
        // files fail cleanly rather than yielding a browser flow.
        let err = parse_google_credentials(r#"{"web":{"client_id":"cid"}}"#)
            .expect_err("browser client JSON has no type");
        assert!(
            err.contains("unsupported credential type") && err.contains("browser"),
            "names the unsupported browser flow: {err}"
        );
        let err =
            parse_google_credentials(r#"{"type":"service_account","web":{"client_id":"cid"}}"#)
                .expect_err("Go ConfigFromJSON classifies any web object as browser flow");
        assert!(
            err.contains("unsupported credential type") && err.contains("browser"),
            "names the unsupported browser flow even with type present: {err}"
        );
        let err = parse_google_credentials(
            r#"{"type":"service_account","installed":{"client_id":"cid"}}"#,
        )
        .expect_err("Go ConfigFromJSON classifies any installed object as browser flow");
        assert!(
            err.contains("unsupported credential type") && err.contains("browser"),
            "names the unsupported browser flow for installed: {err}"
        );
    }

    #[tokio::test]
    async fn http_off_runtime_thread_does_not_panic() {
        use crate::google_adc::parse_google_credentials;
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("loopback addr");
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept loopback");
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let body =
                r#"{"access_token":"loopback-token","token_type":"Bearer","expires_in":3600}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write loopback response");
        });

        let raw = serde_json::json!({
            "type": "service_account",
            "client_email": "loopback@example.com",
            "private_key": VERTEX_TEST_PRIVATE_KEY_PEM,
            "private_key_id": "kid",
            "token_uri": format!("http://{addr}/token"),
            "project_id": "proj",
        })
        .to_string();
        let credentials = parse_google_credentials(&raw).expect("loopback SA parses");
        let mode = VertexMode {
            credentials,
            project: "proj".to_string(),
            location: "us-central1".to_string(),
            cache: Arc::new(tokio::sync::Mutex::new(None)),
        };
        let cancel = crate::supervisor::CancellationToken::new();
        let (token, token_type) = vertex_access_token(&mode, &cancel)
            .await
            .expect("blocking HTTP runs off the runtime thread");
        assert_eq!(token, "loopback-token");
        assert_eq!(token_type, "Bearer");
        server.join().expect("loopback server thread");
    }
}
