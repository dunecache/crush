//! Provider seam for the run supervisor.
//!
//! A [`Provider`] streams one model step as [`ProviderPart`]s. The
//! supervisor appends text/tool-call parts to the assistant message as
//! they arrive, but tool dispatch happens only when the step ends with
//! `Finish{reason == "tool_use"}` (fantasy's tool-calls gate, mirrored
//! by the liteprovider contract). P2's HTTP+SSE clients implement this
//! trait; P1 ships [`StubProvider`] for tests and a fail-fast
//! not-configured provider so a run without provider config errors
//! immediately instead of hanging.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_core::Stream;
use serde_json::Value;

use crate::anthropic_provider::{AnthropicAuthStyle, AnthropicProvider};
use crate::bedrock_provider::{
    BedrockCredentials, BedrockProvider, resolve_bedrock_region_with_option,
};
use crate::config_sync::ConfigSnapshot;
use crate::google_adc::{GoogleCredentials, resolve_google_credentials};
use crate::google_provider::{GoogleProvider, parse_vertex_project_location, vertex_base_url};
use crate::openai_provider::{
    AuthStyle, OpenAiProvider, azure_responses_base_url, parse_azure_url,
};
use crate::proto;
use crate::responses_provider::ResponsesProvider;
use crate::supervisor::CancellationToken;
use crate::transport::{Transport, validate_provider_url};

/// Token usage carried by a [`ProviderPart::Finish`].
///
/// `cache_read_tokens` / `cache_creation_tokens` carry only the
/// cache tokens NOT already counted in `input_tokens`, so the
/// prompt size a step occupied is always their sum total (Go
/// `contextTokens`, `internal/agent/agent.go`): the OpenAI chat
/// client reports `prompt_tokens` inclusive of cached tokens and
/// leaves both fields zero, the Responses client subtracts cached
/// tokens from the input count and reports them as cache-read,
/// and the Anthropic/Bedrock and Google clients report their
/// disjoint cache buckets here.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_creation_tokens: i64,
}

/// One tool call streamed by a provider step.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub input: String,
}

/// One tool offered to the model on a provider step: the wire
/// definitions the clients serialize as OpenAI `tools[]` function
/// entries or Anthropic `tools[]` entries.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolDef {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

/// One provider-defined (provider-executed) tool offered on a
/// step: Go fantasy `ProviderDefinedTool{ID, Name, Args}` registered
/// programmatically via `WithProviderDefinedTools`. Crush itself
/// registers none today (no `WithProviderDefinedTools` caller in
/// `internal/`; see the web_search forwarding report), so
/// production requests carry none — this is the reachable
/// programmatic surface the clients serialize when a def is
/// supplied. `args` rides in Go `ProviderDefinedTool.Args` shape
/// (`search_context_size`, `allowed_domains`, `user_location` for
/// `web_search`); each client maps it to its wire form.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderDefinedToolDef {
    pub id: String,
    pub name: String,
    pub args: Value,
}

/// One streamed piece of a provider step.
#[derive(Debug, Clone, PartialEq)]
pub enum ProviderPart {
    Text(String),
    /// Reasoning (thinking) delta. `signature` fragments (Anthropic
    /// `signature_delta`, Google `thoughtSignature`) accumulate by
    /// concatenation in the supervisor's merge and must be replayed
    /// verbatim in later requests or thinking tool loops 400.
    Reasoning {
        text: String,
        signature: Option<String>,
    },
    ToolCall {
        id: String,
        name: String,
        input: String,
        /// True for provider-executed calls (Go fantasy
        /// `ToolCallContent.ProviderExecuted`, e.g. a Responses
        /// `web_search_call`): already run by the provider, so the
        /// supervisor records the call (and its paired
        /// [`ProviderPart::ToolResult`]) without dispatching it
        /// locally — no gate, hooks, or permissions.
        provider_executed: bool,
    },
    /// A provider-executed tool result streamed by the provider
    /// itself (Go fantasy `ToolResultContent.ProviderExecuted`),
    /// emitted immediately after its provider-executed
    /// [`ProviderPart::ToolCall`]. `metadata` carries the round-trip
    /// payload as a JSON string (for `web_search`, the
    /// `WebSearchCallMetadata` `{item_id, action}` shape); replay
    /// rebuilds the provider-native item from it. Local tool
    /// results never ride this variant — they are dispatched by
    /// the supervisor and persisted as transcript tool messages.
    ToolResult {
        id: String,
        name: String,
        output: String,
        provider_executed: bool,
        metadata: String,
    },
    Finish {
        reason: String,
        usage: Usage,
    },
    Error(ProviderError),
}

impl ProviderPart {
    /// Builds a finish part with zero usage.
    pub fn finish(reason: impl Into<String>) -> Self {
        ProviderPart::Finish {
            reason: reason.into(),
            usage: Usage::default(),
        }
    }
}

/// Provider failure. `message` is the wire-facing error string (the
/// one stamped onto `RunComplete.error`); `title` is the short banner
/// title recorded on the assistant finish part, mirroring Go's
/// fantasy `ProviderError` title/message split. `status` is the HTTP
/// status code, or 0 when the failure carried no HTTP status
/// (transport or stream error); `headers` holds the response headers
/// with lowercased names; `transport_retryable` marks failures a
/// fresh attempt may fix (see the crate's retry policy).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderError {
    pub title: String,
    pub message: String,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub transport_retryable: bool,
}

impl ProviderError {
    /// Builds an error with no banner title.
    pub fn new(message: impl Into<String>) -> Self {
        ProviderError {
            title: String::new(),
            message: message.into(),
            status: 0,
            headers: Vec::new(),
            transport_retryable: false,
        }
    }

    /// Builds an HTTP failure from its status, title, message, and
    /// response headers. Header names are stored lowercased.
    pub fn http(
        status: u16,
        title: impl Into<String>,
        message: impl Into<String>,
        headers: Vec<(String, String)>,
    ) -> Self {
        ProviderError {
            title: title.into(),
            message: message.into(),
            status,
            headers: headers
                .into_iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), value))
                .collect(),
            transport_retryable: false,
        }
    }

    /// Looks up a response header by name, case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Whether this is an authentication failure (HTTP 401).
    pub fn is_auth(&self) -> bool {
        self.status == 401
    }

    /// The error a run produces when no provider is configured
    /// (mirrors Go's `errModelProviderNotConfigured`).
    pub fn provider_not_configured() -> Self {
        ProviderError::provider_not_configured_for("")
    }

    /// The not-configured error naming `provider_id` when one is
    /// known, so a run failure says which provider is missing
    /// instead of only that something is unconfigured.
    pub fn provider_not_configured_for(provider_id: &str) -> Self {
        let message = if provider_id.is_empty() {
            "model provider not configured".to_string()
        } else {
            format!("model provider not configured: {provider_id}")
        };
        ProviderError {
            title: "Provider not configured".to_string(),
            message,
            status: 0,
            headers: Vec::new(),
            transport_retryable: false,
        }
    }
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ProviderError {}

/// Per-run provider context: the run's cancellation token (leaf of
/// the workspace -> session -> run tree), the fresh retry-interrupt
/// token for this attempt's possible backoff wait, plus addressing
/// fields.
#[derive(Debug, Clone)]
pub struct ProviderCtx {
    pub token: CancellationToken,
    pub retry_interrupt: CancellationToken,
    pub workspace_id: String,
    pub session_id: String,
    pub run_id: String,
    /// True for a subagent child run's provider steps (Go
    /// `isSubAgent` captured by `buildOpenaiCompatProvider` for
    /// the copilot `X-Initiator` transport). Threaded per request
    /// from the run's `RunOptions` so a reused provider override
    /// still decorates correctly; false for main runs and the
    /// summarize/titling helper path.
    pub is_subagent: bool,
}

/// One provider step request. `prompt` is the effective model prompt
/// (host-context/notes prefix plus the user prompt, with any folded
/// follow-ups appended); `messages` is the persisted transcript from
/// before this turn's user message.
#[derive(Debug, Clone, Default)]
pub struct ProviderRequest {
    pub workspace_id: String,
    pub session_id: String,
    pub run_id: String,
    pub prompt: String,
    pub messages: Vec<proto::Message>,
    pub attachments: Vec<proto::Attachment>,
    /// Tool definitions offered on this step (empty: no tools).
    pub tools: Vec<ToolDef>,
    /// Provider-defined tools offered on this step (empty in
    /// production today: Go registers none; see
    /// [`ProviderDefinedToolDef`]).
    pub provider_defined_tools: Vec<ProviderDefinedToolDef>,
}

/// A provider step's part stream.
pub type ProviderStream = Pin<Box<dyn Stream<Item = ProviderPart> + Send>>;

/// Streams provider steps. The boxed-future return keeps the trait
/// object-safe (`Arc<dyn Provider>` in the supervisor); P2 clients
/// implement the same signature.
pub trait Provider: Send + Sync {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>>;
}

/// Per-dispatch tool context: addressing fields plus the run's
/// cancellation token (leaf of the workspace -> session -> run
/// tree), so a dispatcher can abort work promptly on cancel. The
/// per-call tool_call_id rides on each `ToolCall` instead.
/// `session_dir` is the session's working directory (Go
/// `SessionDir`: the session row's `directory`, falling back to
/// the workspace base), resolved once per dispatch batch by the
/// supervisor; an empty path means "workspace base" for callers
/// that build a context outside a dispatch batch.
/// Per-agent MCP admission map (`allowed_mcp`): server name to
/// admitted raw tool names (empty list admits every tool of that
/// server), mirroring Go `AllowedMCP` semantics.
pub type AllowedMcpMap = HashMap<String, Vec<String>>;

/// Tri-state MCP admission override for one run/dispatch: outer
/// `None` = no override (live snapshot lookup by agent label, the
/// main-run and builtin-variant behavior); `Some(None)` =
/// unrestricted (Go nil map); `Some(Some(map))` = restricted map
/// (empty map admits no dynamic MCP tools).
pub type AllowedMcpOverride = Option<Option<AllowedMcpMap>>;

/// `agent_name` names the agent whose effective tool set gates
/// this batch (the main agent for top-level runs, the subagent
/// variant for child runs; empty falls back to the supervisor's
/// main agent). `tool_allow`, when set, replaces the snapshot
/// resolution with this explicit allowlist (subagent child runs;
/// the delegation surface is already stripped by the caller).
/// `allowed_mcp_override` carries a custom variant's resolved
/// `allowed_mcp` (discovered/snapshot) so gate sites enforce it
/// instead of re-reading the live config snapshot, which in
/// production carries no `agents` key at all.
#[derive(Debug, Clone)]
pub struct ToolCtx {
    pub workspace_id: String,
    pub session_id: String,
    pub run_token: CancellationToken,
    pub session_dir: std::path::PathBuf,
    pub agent_name: String,
    pub tool_allow: Option<Vec<String>>,
    /// Resolved `allowed_mcp` override for this dispatch batch
    /// (see [`AllowedMcpOverride`]); set from the run's
    /// `RunOptions` for subagent children, inherited by codemode
    /// bridge clones.
    pub allowed_mcp_override: AllowedMcpOverride,
    /// Assistant message carrying this batch's tool calls (Go's
    /// `GetMessageFromContext`); the subagent tool derives its
    /// deterministic child session id from it.
    pub message_id: String,
    /// True for a subagent child run's dispatch batch: PreToolUse
    /// hooks are suppressed for subagents (Go
    /// `wrapToolsWithHooks(..., isSubAgent)`); the top-level
    /// subagent call itself is still hooked from the parent side.
    pub is_subagent: bool,
    /// Originating channel server for a channel-originated turn
    /// (Go `GetChannelFromContext`); empty for normal/local turns.
    /// Subagent children spawned from a channel turn inherit it,
    /// so the execution-layer channel refusal in `execute_mcp_tool`
    /// covers the delegation path too.
    pub channel_origin: String,
}

/// Executes tool calls for a step that finished with
/// `reason == "tool_use"`. The supervisor calls this only behind
/// that gate; production wires the tools registry (the shell tool)
/// as its dispatcher in `Supervisor::new`, and
/// [`ToolDispatcher::tool_defs`] feeds `ProviderRequest.tools` on
/// every run (the stub provider ignores them). The
/// boxed-future return keeps the trait object-safe. Results are
/// expected one per call, in call order with matching
/// `tool_call_id`s; the supervisor fills any missing entry with
/// an error result and drops unmatched extras.
pub trait ToolDispatcher: Send + Sync {
    fn dispatch<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        calls: &'a [ToolCall],
    ) -> Pin<Box<dyn Future<Output = Vec<proto::ToolResult>> + Send + 'a>>;

    /// Tool definitions offered to the model while this
    /// dispatcher is wired (empty by default).
    fn tool_defs(&self) -> Vec<ToolDef> {
        Vec::new()
    }

    /// Permission metadata for one call: the dispatch wrapper
    /// turns this into a [`crate::gate::PermissionCheckReq`] (the
    /// wrapper owns session/tool-call identity, the hook-approval
    /// flag, and the params default from the call input) and runs
    /// it through the permission broker before dispatch. The
    /// tool's check fn computes `safe`/`dangerous`/`danger`/
    /// `grant_key` here (the shell tool's check fn lives in the
    /// tools registry; file tools follow in Task 4).
    ///
    /// `None` (the default) means the dispatcher supplied no check
    /// metadata. The gate fails closed on it: the call is refused
    /// with an error result (`no permission check registered for
    /// tool <name>`) and never dispatched, in every mode. A
    /// dispatcher that intends ungated execution must return an
    /// explicit allow — e.g. `safe: true` metadata.
    fn permission_check(
        &self,
        _ctx: &ToolCtx,
        _call: &ToolCall,
    ) -> Option<crate::gate::PermissionCheckReq> {
        None
    }

    /// Resolves an advertised dynamic MCP tool name
    /// (`mcp_<server>_<tool>`, Go `mcp-tools.go` naming) to its
    /// `(server, raw tool name)` route, when this dispatcher
    /// currently advertises that name. The supervisor's
    /// effective-set computation uses it for Go's `allowed_mcp`
    /// admission (per-server tool lists keyed by the raw name),
    /// which the name alone cannot express when server names
    /// contain underscores. `None` for every non-MCP name (the
    /// default).
    fn mcp_route(&self, _name: &str) -> Option<(String, String)> {
        None
    }
}

/// A scripted provider step: parts emitted in order, sleeping
/// `delay` before each part. Emitting stops immediately when the
/// run token is cancelled (the sleep is raced against the token).
#[derive(Debug, Clone, PartialEq)]
pub struct StubScript {
    pub parts: Vec<ProviderPart>,
    pub delay: Duration,
}

impl Default for StubScript {
    fn default() -> Self {
        StubScript {
            parts: vec![
                ProviderPart::Text("Hello from the stub provider".to_string()),
                ProviderPart::finish("end_turn"),
            ],
            delay: Duration::ZERO,
        }
    }
}

/// Test provider replaying a [`StubScript`]. The script is mutable so
/// one supervisor can be re-scripted between runs in a test.
pub struct StubProvider {
    script: Mutex<StubScript>,
    /// When true and no explicit script parts were set from JSON,
    /// echo the request prompt (the `CRUSH_SUPERVISOR_STUB=1` with no
    /// script-env default).
    echo_prompt: bool,
}

impl StubProvider {
    /// Builds a stub replaying `script`.
    pub fn new(script: StubScript) -> Self {
        StubProvider {
            script: Mutex::new(script),
            echo_prompt: false,
        }
    }

    /// Builds the stub selected by `CRUSH_SUPERVISOR_STUB=1`: the
    /// script/delay come from `CRUSH_SUPERVISOR_STUB_SCRIPT` (JSON
    /// array) and `CRUSH_SUPERVISOR_STUB_DELAY_MS` when set, falling
    /// back to echoing the prompt.
    pub fn from_env() -> Self {
        let delay = stub_delay_from_env();
        match std::env::var("CRUSH_SUPERVISOR_STUB_SCRIPT") {
            Ok(raw) if !raw.trim().is_empty() => match parse_script_json(&raw) {
                Some(parts) => StubProvider {
                    script: Mutex::new(StubScript { parts, delay }),
                    echo_prompt: false,
                },
                None => {
                    eprintln!("Ignoring malformed CRUSH_SUPERVISOR_STUB_SCRIPT value");
                    StubProvider::echoing(delay)
                }
            },
            _ => StubProvider::echoing(delay),
        }
    }

    fn echoing(delay: Duration) -> Self {
        StubProvider {
            script: Mutex::new(StubScript {
                parts: Vec::new(),
                delay,
            }),
            echo_prompt: true,
        }
    }

    /// Replaces the script replayed by subsequent runs.
    pub fn set_script(&self, script: StubScript) {
        *self.script.lock().expect("stub script mutex") = script;
    }
}

impl Provider for StubProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let script = self.script.lock().expect("stub script mutex").clone();
        let echo = self.echo_prompt;
        let token = ctx.token.clone();
        Box::pin(async move {
            let parts = if echo {
                vec![
                    ProviderPart::Text(req.prompt.clone()),
                    ProviderPart::finish("end_turn"),
                ]
            } else {
                script.parts.clone()
            };
            let delay = script.delay;
            let stream: ProviderStream = Box::pin(async_stream::stream! {
                for part in parts {
                    if token.is_cancelled() {
                        break;
                    }
                    if delay > Duration::ZERO {
                        tokio::select! {
                            biased;
                            _ = token.cancelled() => break,
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                    if token.is_cancelled() {
                        break;
                    }
                    yield part;
                }
            });
            Ok(stream)
        })
    }
}

/// Provider used when none is configured: every step fails fast with
/// [`ProviderError::provider_not_configured`] so the supervisor
/// publishes an errored `RunComplete` instead of hanging a waiter.
pub struct NotConfiguredProvider;

impl Provider for NotConfiguredProvider {
    fn stream<'a>(
        &'a self,
        _ctx: &'a ProviderCtx,
        _req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        Box::pin(async move { Err(ProviderError::provider_not_configured()) })
    }
}

/// Reports whether `CRUSH_SUPERVISOR_STUB` selects the stub provider
/// (Go `strconv.ParseBool` spellings of true).
pub fn stub_enabled_from_env() -> bool {
    match std::env::var("CRUSH_SUPERVISOR_STUB") {
        Ok(v) => matches!(v.as_str(), "1" | "t" | "T" | "true" | "TRUE" | "True"),
        Err(_) => false,
    }
}

/// Selects the process provider: the stub when
/// `CRUSH_SUPERVISOR_STUB` is truthy, otherwise the fail-fast
/// not-configured provider.
pub fn provider_from_env() -> Arc<dyn Provider> {
    if stub_enabled_from_env() {
        Arc::new(StubProvider::from_env())
    } else {
        Arc::new(NotConfiguredProvider)
    }
}

/// Provider parameters resolved from one workspace config snapshot
/// entry plus the selected model. [`resolve_provider`] turns this
/// into a concrete client; tests assert on the parameters directly
/// because a trait object carries no fields to inspect.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedProviderConfig {
    /// True for the Anthropic Messages client, false for the
    /// OpenAI-compatible chat-completions client (unless
    /// `google` is set).
    pub anthropic: bool,
    /// True for the Google AI Studio client (`type: "google"`).
    pub google: bool,
    /// True for the Azure OpenAI variant (`type: "azure"`):
    /// `api-key` auth plus the canonical `/openai/v1` base (see
    /// `query` for the env-only `api-version`).
    pub azure: bool,
    /// Anthropic auth header style: `x-api-key` by default,
    /// Bearer for the `minimax`/`minimax-china` ids.
    pub anthropic_auth: AnthropicAuthStyle,
    /// True for the Vertex AI client (`vertexai` id, or a google
    /// entry with a `projects/`-shaped base): a Vertex client
    /// (service-account Bearer auth) — the Google client for
    /// Gemini models, the Anthropic client for claude/anthropic
    /// models ([`vertex_anthropic`](Self::vertex_anthropic)).
    /// Credentials are resolved here (source existence + parse
    /// only; the token exchange stays lazy at the first request,
    /// mirroring Go).
    pub vertex: bool,
    /// True when the Vertex kind routes to the Anthropic
    /// publisher client: Go's `LanguageModel` predicate is a pure
    /// substring check — the model id contains `anthropic` or
    /// `claude` (case-sensitive; wire type and
    /// `provider_options.api` are not consulted on this route).
    /// Only set together with [`vertex`](Self::vertex); the
    /// stored `anthropic` flag is also set so the kind reads as
    /// the Anthropic client downstream.
    pub vertex_anthropic: bool,
    /// Vertex Google credentials resolved during resolution;
    /// `Some` only for the vertex kind. Never printed:
    /// [`GoogleCredentials`] `Debug` redacts secrets.
    pub vertex_credentials: Option<GoogleCredentials>,
    /// The resolved Vertex project (explicit base parse, entry
    /// field, `VERTEXAI_PROJECT`, else the SA `project_id`); empty
    /// for the other kinds.
    pub vertex_project: String,
    /// The resolved Vertex location (explicit base parse, entry
    /// field, `VERTEXAI_LOCATION`/`GOOGLE_CLOUD_LOCATION`, else
    /// `us-central1`); empty for the other kinds.
    pub vertex_location: String,
    /// True for the AWS Bedrock InvokeModel client
    /// (`type: "bedrock"`): local-chain credentials (snapshot
    /// bearer, env, shared profile, `credential_process`;
    /// see `bedrock_credentials`), eventstream response (see
    /// `bedrock_region`).
    pub bedrock: bool,
    /// Bedrock credentials resolved once during resolution
    /// (see [`BedrockCredentials::resolve_chain`]); `Some`
    /// only for the bedrock kind. Resolved here rather than
    /// at client construction so a profile
    /// `credential_process` executes exactly once per run
    /// (Go caches its provider likewise). Never printed:
    /// [`BedrockCredentials`] `Debug` redacts the secrets.
    pub bedrock_credentials: Option<BedrockCredentials>,
    /// The resolved Bedrock region (base-URL host, else the
    /// bedrock-europe option region, else
    /// `AWS_REGION`/`AWS_DEFAULT_REGION`, else the shared
    /// profile's region, else `us-east-1`); empty for the
    /// other kinds.
    pub bedrock_region: String,
    /// True when the OpenAI/Azure kind selects the Responses
    /// API client instead of chat completions (see
    /// [`use_responses_api`]).
    pub responses: bool,
    /// Extra query parameters for the request URL (Azure's
    /// `api-version`); empty for the other kinds.
    pub query: Vec<(String, String)>,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    /// Anthropic only; the OpenAI-compatible client ignores this.
    pub max_tokens: i64,
    /// The selected model's own positive `max_tokens`, when it
    /// carries one. `max_tokens` above falls back to 8192 for
    /// Anthropic's mandatory field; Google's
    /// `generationConfig.maxOutputTokens` is only sent when this
    /// is `Some`.
    pub selected_max_tokens: Option<i64>,
    /// The validated reasoning effort for this run: the explicit
    /// override (a subagent child's `#effort` segment) when given,
    /// else the selected model's snapshot `reasoning_effort`, else
    /// `None`. Clients consume it in their per-protocol request
    /// fields.
    pub effort: Option<String>,
    /// Per-request idle timeout from the snapshot's
    /// `options.request_timeout`: `Some` bounds each request,
    /// `None` disables the watchdog (configured zero). Unset in
    /// the snapshot resolves to the 120s Go default, never `None`.
    pub request_timeout: Option<Duration>,
    /// True for the GitHub Copilot kind (`copilot` id): the
    /// OpenAI-compatible chat/Responses client carries the
    /// `X-Initiator` decoration (Go `copilot.NewClient`
    /// transport) plus the merged `extra_headers` below.
    pub copilot: bool,
    /// Extra request headers for the copilot kind only: Go
    /// `copilot.Headers()` stamped OVER the snapshot entry's
    /// `extra_headers` (defaults win per-key, mirroring Go's
    /// `SetupGitHubCopilot` `maps.Copy` at token-set/load
    /// time), but only when the entry carries an oauth token
    /// (Go's load-time condition); api-key-only entries ride
    /// their snapshot headers verbatim. Empty for the other
    /// kinds (their snapshot `extra_headers` stay unread, as
    /// before this kind landed).
    pub extra_headers: Vec<(String, String)>,
}

impl std::fmt::Debug for ResolvedProviderConfig {
    /// Manual Debug: the expanded API key is a secret and must
    /// never be printed (the struct is routinely formatted into
    /// test failures and logs).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedProviderConfig")
            .field("anthropic", &self.anthropic)
            .field("anthropic_auth", &self.anthropic_auth)
            .field("google", &self.google)
            .field("vertex", &self.vertex)
            .field("vertex_anthropic", &self.vertex_anthropic)
            .field("vertex_credentials", &self.vertex_credentials)
            .field("vertex_project", &self.vertex_project)
            .field("vertex_location", &self.vertex_location)
            .field("azure", &self.azure)
            .field("bedrock", &self.bedrock)
            .field("bedrock_credentials", &self.bedrock_credentials)
            .field("bedrock_region", &self.bedrock_region)
            .field("responses", &self.responses)
            .field("query", &self.query)
            .field("base_url", &self.base_url)
            .field(
                "api_key",
                &if self.api_key.is_empty() {
                    // Empty stays visibly empty; a set key is
                    // redacted without leaking its length.
                    ""
                } else {
                    "[redacted]"
                },
            )
            .field("model", &self.model)
            .field("max_tokens", &self.max_tokens)
            .field("selected_max_tokens", &self.selected_max_tokens)
            .field("effort", &self.effort)
            .field("request_timeout", &self.request_timeout)
            .field("copilot", &self.copilot)
            .field("extra_headers", &self.extra_headers)
            .finish()
    }
}

/// Accepted reasoning-effort values at resolution, exact and
/// case-sensitive: the Go OpenAI liteprovider enum (`none`,
/// `minimal`, `low`, `medium`, `high`, `xhigh`, `max` — the union
/// of the per-protocol sets; Anthropic's own set is the same minus
/// `none`/`minimal`). Mirrors Go `slices.Contains` matching in
/// `ValidateReasoningEffort` (`internal/config/config.go`) for the
/// override layer; the snapshot layer applies the same exact
/// match leniently (drop, never error), mirroring Go's
/// `applySelection` normalization (`internal/config/load.go`).
pub const REASONING_EFFORT_VALUES: [&str; 7] =
    ["none", "minimal", "low", "medium", "high", "xhigh", "max"];

/// The invalid-effort resolution error, in Go
/// `ValidateReasoningEffort`'s text shape (`internal/config/
/// config.go`: `model %q does not support reasoning effort %q,
/// accepted values: ...`).
fn invalid_effort_error(model: &str, effort: &str) -> ProviderError {
    ProviderError::new(format!(
        "model {model:?} does not support reasoning effort {effort:?}, \
         accepted values: {}",
        REASONING_EFFORT_VALUES.join(", ")
    ))
}

/// Default Anthropic API base (the client appends `/v1/messages`).
pub const ANTHROPIC_DEFAULT_BASE_URL: &str = "https://api.anthropic.com";
/// Default OpenAI API base for the `openai` provider type (the
/// client appends `/chat/completions`).
pub const OPENAI_DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";
/// Default Google AI Studio API base for the `google` provider
/// type (the client appends
/// `/v1beta/models/{model}:streamGenerateContent`).
pub const GOOGLE_DEFAULT_BASE_URL: &str = "https://generativelanguage.googleapis.com";
/// Default OpenRouter API base for the `openrouter` provider id
/// (the OpenAI-compatible client appends `/chat/completions`).
/// Matches Go `liteprovider/openrouter.DefaultURL`.
pub const OPENROUTER_DEFAULT_BASE_URL: &str = "https://openrouter.ai/api/v1";
/// Default Vercel AI Gateway base for the `vercel` provider id
/// (the OpenAI-compatible client appends `/chat/completions`).
/// Matches Go `liteprovider/vercel.DefaultURL`.
pub const VERCEL_DEFAULT_BASE_URL: &str = "https://ai-gateway.vercel.sh/v1";
/// Default GitHub Copilot API base for the `copilot` provider id
/// (the clients append `/chat/completions` or `/responses`).
/// Matches the catwalk copilot provider `api_endpoint`
/// (`api.githubcopilot.com`, no `/v1` prefix: Go serves the
/// entry base verbatim through the compat client).
pub const COPILOT_DEFAULT_BASE_URL: &str = "https://api.githubcopilot.com";
/// Go `copilot.Headers()` (`internal/oauth/copilot/http.go`):
/// the editor-impersonation headers stamped into the provider's
/// `ExtraHeaders` by `SetupGitHubCopilot` at token-set/load
/// time. Resolution stamps these OVER the snapshot entry's
/// `extra_headers` (defaults win per-key) when the entry
/// carries an oauth token; api-key-only entries are unstamped.
pub const COPILOT_DEFAULT_HEADERS: [(&str, &str); 4] = [
    ("User-Agent", "GitHubCopilotChat/0.32.4"),
    ("Editor-Version", "vscode/1.105.1"),
    ("Editor-Plugin-Version", "copilot-chat/0.32.4"),
    ("Copilot-Integration-Id", "vscode-chat"),
];

/// The copilot kind's merged request headers, mirroring Go's
/// `SetupGitHubCopilot` stamping (`maps.Copy(c.ExtraHeaders,
/// copilot.Headers())`, `internal/config/config.go:212`):
/// the `copilot.Headers()` defaults OVERWRITE same-key
/// snapshot `extra_headers` values. Go copies exact-key; the
/// dedup here is case-insensitive (header names are
/// case-insensitive on the wire, so a case-variant snapshot
/// key must not ride as a second, duplicate header — the
/// default's casing and value win). Stamping is conditional
/// exactly as Go's call sites: `load.go` stamps only when the
/// entry carries an OAuth token (`OAuthToken != nil`), and
/// the store token-set paths always carry one — so an
/// api-key-only entry (no `oauth` object) gets NO defaults
/// and its snapshot `extra_headers` ride verbatim (string
/// values only; non-strings skipped).
fn copilot_merged_headers(entry: &serde_json::Map<String, Value>) -> Vec<(String, String)> {
    let snapshot_headers: Vec<(String, String)> = entry
        .get("extra_headers")
        .and_then(Value::as_object)
        .map(|extra| {
            extra
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .as_str()
                        .map(|value| (name.clone(), value.to_string()))
                })
                .collect()
        })
        .unwrap_or_default();
    if !entry.get("oauth").is_some_and(|value| !value.is_null()) {
        return snapshot_headers;
    }
    let mut headers: Vec<(String, String)> = COPILOT_DEFAULT_HEADERS
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    for (name, value) in snapshot_headers {
        if headers
            .iter()
            .any(|(existing, _)| existing.eq_ignore_ascii_case(&name))
        {
            continue;
        }
        headers.push((name, value));
    }
    headers
}

/// Go `oauth.Token.IsExpired` (`internal/oauth/token.go`):
/// the proactive buffer is `max(expires_in/10, 30s)` and the
/// token is expired iff `now >= expires_at - buffer`.
/// Missing/non-integer fields read as 0 — and `expires_at: 0`
/// (Go `SetExpiresAt` marks unusable expiry information as 0,
/// forcing a refresh) therefore reads expired.
pub fn oauth_token_is_expired(oauth: &Value, now_unix: i64) -> bool {
    let expires_at = oauth.get("expires_at").and_then(Value::as_i64).unwrap_or(0);
    let expires_in = oauth.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
    let buffer = (expires_in / 10).max(30);
    now_unix >= expires_at - buffer
}
/// Anthropic `max_tokens` when the selected model carries none (or a
/// non-positive one).
pub const DEFAULT_ANTHROPIC_MAX_TOKENS: i64 = 8192;

/// Expands `$VAR`/`${VAR}` references from the process environment.
/// Unresolved variables expand to the empty string (the server then
/// rejects the request, e.g. with a 401), matching Go's lenient
/// expansion. `$(...)` command substitution is never executed: the
/// dollar sign passes through verbatim, so a key template like
/// `$(echo hacked)` stays that literal string. A lone `$`, a braced
/// name with invalid characters, and an unterminated `${` likewise
/// stay literal.
pub fn expand_env(template: &str) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '$' {
            out.push(ch);
            continue;
        }
        match chars.peek().copied() {
            // Command substitution is deliberately not executed:
            // keep the '$' literal so `$(...)` survives verbatim.
            Some('(') => out.push('$'),
            Some('{') => {
                chars.next();
                let mut name = String::new();
                let mut closed = false;
                for c in chars.by_ref() {
                    if c == '}' {
                        closed = true;
                        break;
                    }
                    name.push(c);
                }
                if closed
                    && !name.is_empty()
                    && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                {
                    out.push_str(&std::env::var(&name).unwrap_or_default());
                } else {
                    out.push_str("${");
                    out.push_str(&name);
                    if closed {
                        out.push('}');
                    }
                }
            }
            Some(first) if first.is_ascii_alphabetic() || first == '_' => {
                let mut name = String::new();
                while matches!(chars.peek(), Some(&c) if c.is_ascii_alphanumeric() || c == '_') {
                    name.push(chars.next().expect("peeked char exists"));
                }
                out.push_str(&std::env::var(&name).unwrap_or_default());
            }
            _ => out.push('$'),
        }
    }
    out
}

/// Model ids that speak the Responses API, transcribed
/// verbatim from Go `responsesModelIDs`
/// (`internal/agent/liteprovider/openai/responses_options.go`):
/// the 26 base ids followed by the 43
/// `responsesReasoningModelIDs` appended to them there (69
/// total, generated mechanically from the Go source; re-check
/// against that list before editing).
const RESPONSES_MODEL_IDS: &[&str] = &[
    "gpt-4.1",
    "gpt-4.1-2025-04-14",
    "gpt-4.1-mini",
    "gpt-4.1-mini-2025-04-14",
    "gpt-4.1-nano",
    "gpt-4.1-nano-2025-04-14",
    "gpt-4o",
    "gpt-4o-2024-05-13",
    "gpt-4o-2024-08-06",
    "gpt-4o-2024-11-20",
    "gpt-4o-mini",
    "gpt-4o-mini-2024-07-18",
    "gpt-4-turbo",
    "gpt-4-turbo-2024-04-09",
    "gpt-4-turbo-preview",
    "gpt-4-0125-preview",
    "gpt-4-1106-preview",
    "gpt-4",
    "gpt-4-0613",
    "gpt-4.5-preview",
    "gpt-4.5-preview-2025-02-27",
    "gpt-3.5-turbo-0125",
    "gpt-3.5-turbo",
    "gpt-3.5-turbo-1106",
    "chatgpt-4o-latest",
    "gpt-5-chat-latest",
    "o1",
    "o1-2024-12-17",
    "o3-mini",
    "o3-mini-2025-01-31",
    "o3",
    "o3-2025-04-16",
    "o4-mini",
    "o4-mini-2025-04-16",
    "codex-mini-latest",
    "gpt-5",
    "gpt-5-2025-08-07",
    "gpt-5-mini",
    "gpt-5-mini-2025-08-07",
    "gpt-5-nano",
    "gpt-5-nano-2025-08-07",
    "gpt-5-codex",
    "gpt-5-chat",
    "gpt-5-pro",
    "gpt-5.1",
    "gpt-5.1-codex",
    "gpt-5.1-codex-max",
    "gpt-5.1-codex-mini",
    "gpt-5.1-chat",
    "gpt-5.2",
    "gpt-5.2-codex",
    "gpt-5.3",
    "gpt-5.3-codex",
    "gpt-5.4",
    "gpt-5.4-pro",
    "gpt-5.4-mini",
    "gpt-5.4-nano",
    "gpt-5.4-codex",
    "gpt-5.5",
    "gpt-5.5-pro",
    "gpt-5.5-mini",
    "gpt-5.5-nano",
    "gpt-5.5-codex",
    "gpt-5.6",
    "gpt-5.6-pro",
    "gpt-5.6-mini",
    "gpt-5.6-nano",
    "gpt-5.6-codex",
    "gpt-oss-120b",
];

/// Whether a model id speaks only the Responses API: a
/// faithful port of Go `openai.IsResponsesModel`
/// (`responses_options.go`): exact membership in
/// [`RESPONSES_MODEL_IDS`] on the raw id (Go
/// `slices.Contains`, case-sensitive), or the generation
/// pattern `gpt-(?:[4-9]|[1-9]\d)` matched unanchored against
/// the lowercased id. Consulted as the fallback signal for
/// the openai/azure kinds (see [`resolve_provider_config`]).
pub fn is_responses_model(model: &str) -> bool {
    if RESPONSES_MODEL_IDS.contains(&model) {
        return true;
    }
    let lowered = model.to_lowercase();
    // Hand-rolled equivalent of the Go generation pattern:
    // find `gpt-`, then require a digit 4-9, or a two-digit
    // number whose first digit is 1-9. Unanchored: any
    // occurrence in the lowercased id counts.
    lowered.match_indices("gpt-").any(|(start, _)| {
        let rest = &lowered[start + "gpt-".len()..];
        let mut digits = rest.chars();
        match (digits.next(), digits.next()) {
            (Some('4'..='9'), _) => true,
            (Some('1'..='9'), Some(second)) => second.is_ascii_digit(),
            _ => false,
        }
    })
}

/// Whether the Responses API client is selected for `selected`
/// (the selected-model object) and `model`: an explicit
/// `selected.provider_options.api` of `"responses"`/`"chat"`
/// wins; anything else falls back to the [`is_responses_model`]
/// port. This is the azure kind's selection (Go azure wiring
/// sets no wire-type responses func, so the wire type is never
/// consulted there).
pub fn use_responses_api(selected: &Value, model: &str) -> bool {
    match selected
        .get("provider_options")
        .and_then(|options| options.get("api"))
        .and_then(Value::as_str)
    {
        Some("responses") => true,
        Some("chat") => false,
        _ => is_responses_model(model),
    }
}

/// The not-configured error for a Bedrock entry with no
/// credentials anywhere in the local chain, naming the
/// missing AWS credentials (and the provider when known).
fn bedrock_credentials_error(provider_id: &str) -> ProviderError {
    let missing = "missing AWS credentials: set AWS_BEARER_TOKEN_BEDROCK, \
                   AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, or a shared AWS profile";
    let message = if provider_id.is_empty() {
        format!("model provider not configured ({missing})")
    } else {
        format!("model provider not configured: {provider_id} ({missing})")
    };
    ProviderError {
        title: "Provider not configured".to_string(),
        message,
        status: 0,
        headers: Vec::new(),
        transport_retryable: false,
    }
}

/// The not-configured error for a Vertex entry whose Google ADC
/// source is missing or unparsable, naming the credential gap
/// (field-level only — never file content, paths, or raw OS
/// errors) and the provider when known.
fn vertex_credentials_error(provider_id: &str, gap: &str) -> ProviderError {
    let message = if provider_id.is_empty() {
        format!("model provider not configured ({gap})")
    } else {
        format!("model provider not configured: {provider_id} ({gap})")
    };
    ProviderError {
        title: "Provider not configured".to_string(),
        message,
        status: 0,
        headers: Vec::new(),
        transport_retryable: false,
    }
}

/// Whether a model id routes to the Anthropic publisher on a
/// Vertex provider: Go `google.LanguageModel`'s exact predicate
/// (`strings.Contains(modelID, "anthropic") ||
/// strings.Contains(modelID, "claude")`, case-sensitive). Wire
/// type and `provider_options.api` play no part in Go's routing
/// here (the explicit-api selection only exists for the
/// openai/copilot kinds downstream).
fn vertex_model_is_anthropic_publisher(model: &str) -> bool {
    model.contains("anthropic") || model.contains("claude")
}

/// One snapshot entry's explicit Vertex field (`project`/
/// `location` at entry top level, or under `extra_params` for
/// hand-written snapshots; Go's `ExtraParams` is `json:"-"` so
/// real snapshots carry neither — env/SA/base sourcing applies).
fn entry_vertex_field(entry: &serde_json::Map<String, Value>, field: &str) -> Option<String> {
    entry
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            entry
                .get("extra_params")
                .and_then(|params| params.get(field))
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
        })
        .map(str::to_string)
}

/// A non-empty process environment value by name (Vertex
/// project/location sourcing at resolution, like the azure
/// `api-version` env read).
fn vertex_env_value(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The not-configured error for a documented unsupported
/// provider id (`hyper`), naming the provider and the
/// unsupported reason so the failure is never a silent
/// misroute.
fn unsupported_provider_error(provider_id: &str, reason: &str) -> ProviderError {
    ProviderError {
        title: "Provider not configured".to_string(),
        message: format!("model provider not configured: {provider_id} ({reason})"),
        status: 0,
        headers: Vec::new(),
        transport_retryable: false,
    }
}

/// The per-model effective wire type: the `type` of the
/// snapshot entry's `models[]` row whose `id` matches the
/// selected model (the snapshot carries it, mirroring Go's
/// `Model.EffectiveType`), falling back to the entry's own
/// `type` when the model is unlisted or its row carries no
/// type.
fn effective_wire_type(
    entry: &serde_json::Map<String, Value>,
    model: &str,
    entry_type: &str,
) -> String {
    if let Some(models) = entry.get("models").and_then(Value::as_array)
        && let Some(row) = models
            .iter()
            .find(|row| row.get("id").and_then(Value::as_str) == Some(model))
        && let Some(model_type) = row
            .get("type")
            .and_then(Value::as_str)
            .filter(|model_type| !model_type.is_empty())
    {
        return model_type.to_string();
    }
    entry_type.to_string()
}

/// The Azure chat `api-version` query, read at resolution
/// time: present only when `AZURE_OPENAI_API_VERSION` is set
/// (non-empty after trimming) in the process environment.
fn azure_api_version_query() -> Vec<(String, String)> {
    match std::env::var("AZURE_OPENAI_API_VERSION") {
        Ok(value) if !value.trim().is_empty() => {
            vec![("api-version".to_string(), value.trim().to_string())]
        }
        _ => Vec::new(),
    }
}

/// Client kind selected by [`resolve_provider_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProviderKind {
    Anthropic,
    Google,
    Azure,
    Bedrock,
    OpenRouter,
    Vercel,
    OpenAi,
    /// GitHub Copilot (`copilot` id): the OpenAI-compatible
    /// chat/Responses clients at the copilot base with Bearer
    /// auth (the snapshot `api_key` — or the oauth mirror's
    /// access token — is already the minted Copilot token; Go
    /// exchanges at store/refresh time, never at serve time),
    /// copilot default headers, and `X-Initiator` decoration.
    Copilot,
    /// Catwalk `responses` wire type under an unknown id: the
    /// Responses client over the compat base with Bearer auth.
    WireResponses,
    /// Catwalk `completions` wire type under an unknown id (also
    /// `openai-compat`): OpenAI-compatible chat.
    WireCompletions,
    /// Vertex AI (`vertexai` id): Vertex mode (service-account
    /// auth; Gemini or Anthropic publisher by model — see
    /// resolution).
    Vertex,
    /// Unrecognized wire type under an unknown id: resolves only
    /// with an explicit `base_url`, as compat chat.
    UnknownWire,
}

/// Selects the client kind ID-first, mirroring Go's
/// `buildProvider` dispatch (`internal/agent/coordinator_build.go`):
/// a known provider id decides regardless of `type`; otherwise
/// legacy client names in `type` alias (hand-written snapshots),
/// and unknown ids fall back to the catwalk wire type
/// (`messages`/`responses`/`completions`, already normalized by
/// Go's loader for real snapshots). An empty `type` keeps the
/// openai-selection default.
fn provider_kind(provider_id: &str, entry_id: &str, wire_type: &str) -> ProviderKind {
    fn by_id(id: &str) -> Option<ProviderKind> {
        Some(match id {
            "anthropic" => ProviderKind::Anthropic,
            // MiniMax rows serve the Anthropic Messages API
            // (Bearer auth at resolution; Go parity).
            "minimax" | "minimax-china" => ProviderKind::Anthropic,
            "gemini" => ProviderKind::Google,
            "azure" => ProviderKind::Azure,
            "bedrock" | "bedrock-europe" => ProviderKind::Bedrock,
            "openrouter" => ProviderKind::OpenRouter,
            "vercel" => ProviderKind::Vercel,
            "openai" => ProviderKind::OpenAi,
            "copilot" => ProviderKind::Copilot,
            "vertexai" => ProviderKind::Vertex,
            _ => return None,
        })
    }
    if let Some(kind) = by_id(provider_id) {
        return kind;
    }
    if let Some(kind) = by_id(entry_id) {
        return kind;
    }
    match wire_type {
        // Legacy client names (hand-written snapshots).
        "anthropic" => ProviderKind::Anthropic,
        "google" => ProviderKind::Google,
        "azure" => ProviderKind::Azure,
        "bedrock" => ProviderKind::Bedrock,
        "openai" => ProviderKind::OpenAi,
        "openrouter" => ProviderKind::OpenRouter,
        "vercel" => ProviderKind::Vercel,
        // Catwalk v3 wire types.
        "messages" => ProviderKind::Anthropic,
        "responses" => ProviderKind::WireResponses,
        "completions" | "openai-compat" => ProviderKind::WireCompletions,
        "" => ProviderKind::OpenAi,
        _ => ProviderKind::UnknownWire,
    }
}

/// The explicit `selected.provider_options.api` choice, when
/// present.
fn explicit_api_choice(selected: &Value) -> Option<&str> {
    selected
        .get("provider_options")
        .and_then(|options| options.get("api"))
        .and_then(Value::as_str)
}

/// Responses selection for the openai kind (shared with the
/// copilot kind, whose Go wiring installs the same
/// `WithResponsesAPIFunc(wireType == TypeResponses)` predicate,
/// `internal/agent/coordinator_build.go`): the explicit
/// `provider_options.api` wins; a present (non-empty) effective
/// wire type then decides alone (`responses` → Responses, any
/// other value → Chat); the [`is_responses_model`] port decides
/// only when the wire type is empty/absent.
fn openai_kind_uses_responses(selected: &Value, model: &str, wire_type: &str) -> bool {
    match explicit_api_choice(selected) {
        Some("responses") => true,
        Some("chat") => false,
        _ if wire_type.is_empty() => is_responses_model(model),
        _ => wire_type == "responses",
    }
}

/// The verdict of one snapshot `provider_options` layer (model
/// or provider) for the serving kind's effort key, mirroring
/// Go `getProviderOptions` (`internal/agent/
/// coordinator_options.go`): key presence blocks the
/// snapshot-field fill (openai `:120-123`, azure `:144-147`,
/// anthropic/bedrock `:166`/`:188`, openrouter `:200-206`,
/// vercel `:213-219`, compat `:231`), and a present value
/// that yields no union effort blocks the fill with effort
/// `None`. That outcome is the binding ruling here, not a Go
/// parse refusal: Go's liteprovider `ParseOptions` is plain
/// unmarshal, so type-invalid values error and the parsed
/// options are discarded behind `if err == nil` guards
/// (`:134-137`, `:194-197`), while out-of-union strings
/// parse cleanly and forward to the provider downstream.
/// Wrong-kind keys never appear here: each kind looks up
/// only its own key, so absence is absence and the lower
/// layers still apply.
enum ProviderOptionsEffort {
    /// The kind's key is absent in this layer.
    Absent,
    /// The kind's key is present but carries no union effort:
    /// a non-string value, a string outside
    /// [`REASONING_EFFORT_VALUES`], or a nested
    /// `thinking_config`/`reasoning` object without its
    /// effort subkey. Blocks every lower layer.
    Invalid,
    /// A valid union effort: verbatim, except the google
    /// layer, which lowercases to the canonical union form.
    Valid(String),
}

/// Reads one `provider_options` layer's effort for `kind`
/// (see [`ProviderOptionsEffort`] for the verdict rules).
/// Flat keys: anthropic/bedrock read `effort` (the alibaba
/// ids ride this branch too — their provider-options
/// `effort` still parses via `anthropic.ParseOptions`,
/// `coordinator_options.go:194-197`; the
/// `extra_body.reasoning_effort` fill shape at `:172-183`
/// stays unread residual); openai/azure/responses-wire/
/// completions-wire/unknown kinds read `reasoning_effort`.
/// Nested shapes: google reads `thinking_config.
/// thinking_level` with presence at the `thinking_config`
/// key (`internal/agent/provider_google.go:52-66`), and
/// openrouter/vercel read `reasoning.effort` with presence
/// at the `reasoning` key (`coordinator_options.go:200`,
/// `:213`); the snapshot maps carry both objects verbatim
/// (`internal/config/config.go:101`, `:150`). The google
/// layer alone accepts case-insensitively (no trim): the
/// canonical liteprovider constants are uppercase
/// `LOW`/`MEDIUM`/`HIGH`/`MINIMAL` (`internal/agent/
/// liteprovider/google/provider_options.go:35-38`) and Go
/// forwards the level verbatim (`request.go:198-200`), so
/// `"HIGH"`/`"High"` normalize to the lowercase canonical
/// union form here — the same representation the
/// snapshot-field path produces.
fn provider_options_effort(kind: ProviderKind, options: Option<&Value>) -> ProviderOptionsEffort {
    fn verdict(value: &Value) -> ProviderOptionsEffort {
        value
            .as_str()
            .filter(|value| REASONING_EFFORT_VALUES.contains(value))
            .map_or(ProviderOptionsEffort::Invalid, |value| {
                ProviderOptionsEffort::Valid(value.to_string())
            })
    }
    fn verdict_google(value: &Value) -> ProviderOptionsEffort {
        // Case-insensitive against the union, never trimmed:
        // " HIGH" lowercases to " high", still out of union.
        match value.as_str() {
            Some(raw) => {
                let lowered = raw.to_ascii_lowercase();
                if REASONING_EFFORT_VALUES.contains(&lowered.as_str()) {
                    ProviderOptionsEffort::Valid(lowered)
                } else {
                    ProviderOptionsEffort::Invalid
                }
            }
            None => ProviderOptionsEffort::Invalid,
        }
    }
    let flat_key = match kind {
        ProviderKind::Anthropic | ProviderKind::Bedrock => Some("effort"),
        ProviderKind::OpenAi
        | ProviderKind::Copilot
        | ProviderKind::Azure
        | ProviderKind::WireResponses
        | ProviderKind::WireCompletions
        | ProviderKind::UnknownWire => Some("reasoning_effort"),
        _ => None,
    };
    if let Some(key) = flat_key {
        return match options.and_then(|options| options.get(key)) {
            None => ProviderOptionsEffort::Absent,
            Some(value) => verdict(value),
        };
    }
    let nested = match kind {
        // Vertex Gemini reads the google layer too (Go
        // `servingProvider` maps both gemini and vertexai ids to
        // the google provider options).
        ProviderKind::Google | ProviderKind::Vertex => {
            Some(("thinking_config", "thinking_level", true))
        }
        ProviderKind::OpenRouter | ProviderKind::Vercel => Some(("reasoning", "effort", false)),
        // Any other kind reaches here only via the flat-key miss.
        _ => None,
    };
    let Some((container, subkey, google)) = nested else {
        return ProviderOptionsEffort::Absent;
    };
    match options.and_then(|options| options.get(container)) {
        None => ProviderOptionsEffort::Absent,
        // The container key's presence decides the layer: a
        // missing or invalid effort subkey is Invalid (blocks
        // the field fill), never Absent.
        Some(object) => match object.get(subkey) {
            Some(value) if google => verdict_google(value),
            Some(value) => verdict(value),
            None => ProviderOptionsEffort::Invalid,
        },
    }
}

/// Resolves provider parameters from the synced config `snapshot`
/// (`{providers: {<id>: entry}, models: {...}}`) and the selected
/// model value (`models.large`, `{model, provider, max_tokens?}`).
///
/// Every missing piece — empty selected provider, missing entry,
/// `disable: true`, oauth-only entry (oauth present, no `api_key`
/// template; deferred), or an unknown provider type with no
/// `base_url` — is the existing not-configured error, never a hang
/// or panic. The error names the provider whenever a provider id
/// is known (only the empty-id case stays generic). An invalid
/// resolved `base_url` (non-http(s) scheme, userinfo, or control
/// characters) is a clean non-retryable error. An unresolved
/// `$VAR` in `api_key` expands to empty and still resolves
/// (pinned choice: the server's 401 surfaces through the normal
/// provider error path; resolution never refreshes tokens). The
/// snapshot's `options.request_timeout` resolves onto the config
/// (120s default, zero disables). A `google` entry with a
/// Vertex-shaped base (contains `projects/`) routes to Vertex
/// mode: it needs a parsable Google ADC source (see
/// `crate::google_adc::resolve_google_credentials`) and
/// fails closed as not-configured naming the credential gap
/// without one — never an AI Studio fallback; other google
/// entries keep the AI Studio API-key path. An `azure` entry resolves
/// through the Go `parseAzureURL` canonicalization
/// (`https://{resource}.openai.azure.com/openai/v1`, `api-key`
/// auth downstream, deployment-as-model in the body only; an
/// `api-version` query rides only from the
/// `AZURE_OPENAI_API_VERSION` environment variable); azure
/// without a `base_url` is not-configured. Dispatch is ID-first
/// (Go `buildProvider` parity): known provider ids select the
/// client regardless of `type`; legacy client names in `type`
/// alias for hand-written snapshots, and unknown ids fall back
/// to the catwalk wire type (`messages`/`responses`/
/// `completions`). Responses selection: the openai kind takes
/// the explicit `provider_options.api`, else a present wire
/// type alone (`responses` → Responses, anything else → Chat),
/// else the [`is_responses_model`] port; the azure kind takes
/// the explicit api choice, else the port (no wire consult,
/// per [`use_responses_api`]); an Azure Responses selection uses
/// the canonical `/openai/v1` base with no `api-version` query;
/// Azure chat uses that same canonical base (with the env-only
/// `api-version` above). A
/// `vertexai` id resolves to Vertex mode (service-account
/// credentials from env/files; project/location sourcing at the
/// resolution site), routing claude/anthropic models to the
/// Anthropic publisher and the rest to the Gemini publisher (Go
/// substring predicate). An `openrouter`/`vercel` entry (by provider id or
/// legacy `type`) with no `base_url` resolves as
/// OpenAI-compatible chat against its gateway default base
/// ([`OPENROUTER_DEFAULT_BASE_URL`] / [`VERCEL_DEFAULT_BASE_URL`]);
/// an unknown id with an unrecognized `type` and no `base_url`
/// stays not-configured, as does an unknown-id `completions`
/// entry with no `base_url` (the OpenAI default base serves
/// only the openai kind and responses-wire cases). The
/// effective wire type is per-model: the selected model's
/// `models[].type` row wins over the entry `type`, consulted
/// for the opencode gateways and custom ids (and the openai
/// kind's Responses pin); the `minimax`/`minimax-china` ids
/// resolve as Anthropic with Bearer auth; the `copilot` id
/// resolves as the openai-kind chat/Responses selection at
/// the copilot base with Bearer auth (snapshot `api_key`, or
/// the oauth mirror's access token — Go mints the Copilot
/// token into `api_key` at store/refresh time; the serving
/// transport never exchanges, but the coordinator DOES
/// re-mint expired tokens before a run and on 401 (the
/// supervisor loop ports both triggers), copilot default
/// headers stamped over snapshot `extra_headers` (oauth
/// entries only), and `X-Initiator`
/// decoration; with no usable credential it fails fast as
/// not-configured naming the provider. The `hyper` id always
/// fails fast as not-configured naming the unsupported
/// reason. A
/// `bedrock-europe` entry's option region is `eu-west-1`
/// (a base-host region still wins; see
/// `resolve_bedrock_region_with_option`).
pub fn resolve_provider_config(
    snapshot: &Value,
    selected: &Value,
) -> Result<ResolvedProviderConfig, ProviderError> {
    resolve_provider_config_with_effort(snapshot, selected, None)
}

/// [`resolve_provider_config`] with an explicit reasoning-effort
/// override (a subagent child's `#effort` segment). Precedence:
/// the override when given, else the snapshot
/// `provider_options` effort layers (model layer over provider
/// layer, per-kind keys; see the resolution body), else the
/// selected model's own snapshot `reasoning_effort`, else
/// `None`. The layers validate
/// differently, mirroring their Go counterparts: an override
/// outside [`REASONING_EFFORT_VALUES`] (exact, case-sensitive
/// match) fails resolution with the Go `ValidateReasoningEffort`
/// error text, while a snapshot value outside the enum is
/// silently dropped to `None` (Go `applySelection` normalization:
/// keep only exact declared levels, never error). Validation
/// runs last so every existing not-configured failure keeps its
/// precedence. An explicit empty override is invalid like any
/// other value; an empty snapshot *field* value counts as
/// absent at that layer, while a present empty
/// `provider_options` value is present-invalid and blocks
/// the field fill.
pub fn resolve_provider_config_with_effort(
    snapshot: &Value,
    selected: &Value,
    effort_override: Option<&str>,
) -> Result<ResolvedProviderConfig, ProviderError> {
    let provider_id = selected
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if provider_id.is_empty() {
        return Err(ProviderError::provider_not_configured());
    }
    // The documented unsupported id fails fast by name, never a
    // silent misroute: Hyper has no Rust client. (Copilot
    // resolves below: Go serves the snapshot `api_key` — the
    // already-minted Copilot token — directly as the Bearer
    // credential; the GitHub→Copilot exchange happens at
    // store/refresh time, never in the serving transport.)
    if provider_id == "hyper" {
        return Err(unsupported_provider_error(provider_id, "unsupported"));
    }
    let Some(entry) = snapshot
        .get("providers")
        .and_then(Value::as_object)
        .and_then(|providers| providers.get(provider_id))
        .and_then(Value::as_object)
    else {
        return Err(ProviderError::provider_not_configured_for(provider_id));
    };
    // The entry's own id carries the same fail-fast rule for
    // entries reached under a custom map key.
    let entry_id = entry.get("id").and_then(Value::as_str).unwrap_or_default();
    if entry_id == "hyper" {
        return Err(unsupported_provider_error(provider_id, "unsupported"));
    }
    if entry.get("disable").and_then(Value::as_bool) == Some(true) {
        return Err(ProviderError::provider_not_configured_for(provider_id));
    }
    let raw_api_key = entry
        .get("api_key")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let oauth_present = entry.get("oauth").is_some_and(|value| !value.is_null());
    // The copilot kind additionally matches by entry id (a
    // custom map key carrying `id: "copilot"`), mirroring the
    // ID-first dispatch in [`provider_kind`].
    let copilot_entry = provider_id == "copilot" || entry_id == "copilot";
    // Go store semantics for copilot: `oauth.access_token` is
    // the minted Copilot token (the GitHub token rides
    // `oauth.refresh_token` and is exchanged only by the
    // store refresh path, never at serve time), so an
    // access-token-bearing oauth entry serves directly. A
    // refresh-only entry has no usable serving bearer.
    let copilot_oauth_bearer = if copilot_entry {
        entry
            .get("oauth")
            .and_then(|oauth| oauth.get("access_token"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    } else {
        String::new()
    };
    // ID-first dispatch (see [`provider_kind`]): the provider
    // id selects the client (anthropic -> Messages, gemini ->
    // AI Studio, azure -> Azure variant, bedrock/
    // bedrock-europe -> Bedrock InvokeModel with local-chain
    // credentials, openrouter/vercel -> compat
    // gateways with id default bases and never Responses,
    // openai -> Chat/Responses selection, vertexai -> Vertex
    // mode below); unknown ids fall back to legacy
    // `type` aliases then catwalk wire types. Computed before
    // the oauth-only guard below (pure selection, no errors) so
    // the guard can exempt the vertex probe exactly.
    let model = selected
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    // Per-model effective wire type (Go `EffectiveType`): the
    // selected model's own `models[].type` row wins over the
    // entry `type`. ID-first dispatch still decides for the
    // known ids; the effective type drives the gateways
    // (opencode-zen/opencode-go), custom ids, and the openai
    // kind's Responses pin below.
    let entry_type = entry
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let wire_type = effective_wire_type(entry, &model, entry_type);
    let kind = provider_kind(provider_id, entry_id, &wire_type);
    // Vertex probe: the vertexai id, or a google-kind entry whose
    // explicit base is Vertex-shaped (`projects/`). Vertex
    // entries carry service-account credentials from the
    // environment/files rather than a snapshot `api_key`, so the
    // oauth-only guard below must not fire for them (their
    // credential gap is named by the Vertex block instead).
    let explicit_base_probe = entry
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    let vertex_probe = kind == ProviderKind::Vertex
        || (kind == ProviderKind::Google && explicit_base_probe.contains("projects/"));
    if oauth_present && raw_api_key.is_empty() && copilot_oauth_bearer.is_empty() && !vertex_probe {
        // OAuth-only entries are deferred: no token refresh exists
        // in the supervisor yet, so fail fast as not-configured.
        // (Copilot entries carrying an oauth access token are
        // exempt: the token is the serving credential itself.
        // Vertex entries are exempt: their credential is the
        // service-account source resolved below.)
        return Err(ProviderError::provider_not_configured_for(provider_id));
    }
    let copilot_kind = kind == ProviderKind::Copilot;
    // Go `buildProvider` copilot case: a `messages` effective
    // wire type serves via the Anthropic Messages API (the
    // `/v1` suffix trim happens in the anthropic client's
    // endpoint composition). An explicit `provider_options.api`
    // still wins over the wire (the openai-kind selection rule
    // this kind shares), so the route applies only with no
    // explicit choice.
    let anthropic = kind == ProviderKind::Anthropic
        || (copilot_kind && wire_type == "messages" && explicit_api_choice(selected).is_none());
    // MiniMax rows authenticate Bearer (Go `buildAnthropicProvider`
    // minimax ids); every other Anthropic row rides x-api-key.
    let anthropic_auth = if matches!(provider_id, "minimax" | "minimax-china")
        || matches!(entry_id, "minimax" | "minimax-china")
    {
        AnthropicAuthStyle::Bearer
    } else {
        AnthropicAuthStyle::XApiKey
    };
    let google = kind == ProviderKind::Google;
    let azure = kind == ProviderKind::Azure;
    let bedrock = kind == ProviderKind::Bedrock;
    let copilot = kind == ProviderKind::Copilot;
    let responses = match kind {
        ProviderKind::Azure => use_responses_api(selected, &model),
        // Copilot reuses the openai-kind selection (explicit
        // api > present wire decides > port), mirroring Go's
        // shared `WithResponsesAPIFunc` wiring.
        ProviderKind::OpenAi | ProviderKind::Copilot => {
            openai_kind_uses_responses(selected, &model, &wire_type)
        }
        ProviderKind::WireResponses => explicit_api_choice(selected) != Some("chat"),
        _ => false,
    };
    let explicit_base = entry
        .get("base_url")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    // Vertex resolution (kind `Vertex`, or a google entry with a
    // `projects/`-shaped explicit base — the same probe as the
    // oauth guard above, recomputed on the trimmed base): proves
    // the service-account source exists and parses (Go
    // `FindDefaultCredentials` at provider-construction time);
    // the token exchange itself stays lazy at the first request
    // (Go `tokenSource.Token()`), so exchange failures surface
    // there, never here. Project sourcing, in order: the explicit
    // base's parsed `projects/{p}` (supervisor snapshot shape;
    // Go never parses its base), the entry `project` field, the
    // `VERTEXAI_PROJECT` env (Go `load.go`'s canonical name — its
    // `ExtraParams` are `json:"-"` and never reach the snapshot,
    // so the supervisor reads the same env directly), then the
    // SA `project_id`/`quota_project_id`. Location likewise:
    // base parse, entry field, `VERTEXAI_LOCATION` (Go canonical;
    // `GOOGLE_CLOUD_*` names are NOT read by Go's vertex loader —
    // its tests pin provider-skipped without `VERTEXAI_*` — so
    // `GOOGLE_CLOUD_LOCATION` is only a later supervisor fallback
    // here), then the documented `us-central1` default (Go skips
    // the provider without a location; the snapshot cannot carry
    // `ExtraParams`, so defaulting keeps SA-only setups usable
    // while the project still must come from an explicit source).
    let vertex_wanted =
        kind == ProviderKind::Vertex || (google && explicit_base.contains("projects/"));
    let (vertex_credentials, vertex_project, vertex_location, vertex_anthropic) = if vertex_wanted {
        // Go `LanguageModel` delegates claude/anthropic models on
        // a Vertex provider to the Anthropic publisher client
        // (pure substring predicate; see
        // `vertex_model_is_anthropic_publisher`).
        let vertex_anthropic = vertex_model_is_anthropic_publisher(&model);
        let credentials = resolve_google_credentials()
            .map_err(|gap| vertex_credentials_error(provider_id, &gap))?;
        let (base_project, base_location) =
            parse_vertex_project_location(explicit_base).unwrap_or_default();
        let project = [
            Some(base_project).filter(|value| !value.is_empty()),
            entry_vertex_field(entry, "project"),
            vertex_env_value("VERTEXAI_PROJECT"),
            Some(credentials.sa_project().to_string()).filter(|value| !value.is_empty()),
        ]
        .into_iter()
        .flatten()
        .next();
        let Some(project) = project else {
            return Err(vertex_credentials_error(
                provider_id,
                "missing Vertex project: set VERTEXAI_PROJECT or use \
                 service-account credentials with a project_id",
            ));
        };
        let location = [
            Some(base_location).filter(|value| !value.is_empty()),
            entry_vertex_field(entry, "location"),
            vertex_env_value("VERTEXAI_LOCATION"),
            vertex_env_value("GOOGLE_CLOUD_LOCATION"),
        ]
        .into_iter()
        .flatten()
        .next()
        .unwrap_or_else(|| "us-central1".to_string());
        (Some(credentials), project, location, vertex_anthropic)
    } else {
        (None, String::new(), String::new(), false)
    };
    let vertex = vertex_credentials.is_some();
    // Bedrock region (see
    // `resolve_bedrock_region_with_option` for the pinned
    // order): base-URL host, else the bedrock-europe option
    // region (Go `WithBedrock("eu-west-1")`,
    // `provider_bedrock.go:42-43` — an option, checked before
    // the env vars in Go, not a fallback default), else
    // AWS_REGION/AWS_DEFAULT_REGION, else the shared
    // profile's region, else us-east-1.
    let bedrock_region = if bedrock {
        let option_region =
            if matches!(provider_id, "bedrock-europe") || matches!(entry_id, "bedrock-europe") {
                Some("eu-west-1")
            } else {
                None
            };
        resolve_bedrock_region_with_option(explicit_base, option_region, "us-east-1")
    } else {
        String::new()
    };
    let mut query: Vec<(String, String)> = Vec::new();
    let base_url = if !explicit_base.is_empty() {
        if azure && responses {
            // Azure Responses composition (Go azure wiring): the
            // canonical `/openai/v1` base with no `api-version`
            // query; the client appends `/responses` once.
            azure_responses_base_url(explicit_base)
        } else if azure {
            // Azure chat canonicalization (Go parseAzureURL
            // form, shared with the Responses base): Azure hosts
            // become https://{resource}.openai.azure.com/openai/v1
            // and the deployment rides as the body's `model`
            // only; the `api-version` query is env-only.
            let (normalized, _) = parse_azure_url(explicit_base, &model);
            query = azure_api_version_query();
            normalized
        } else {
            explicit_base.to_string()
        }
    } else if bedrock {
        format!("https://bedrock-runtime.{bedrock_region}.amazonaws.com")
    } else if copilot_kind {
        // Before the anthropic arm: the copilot `messages`
        // route sets `anthropic` but keeps the copilot base
        // (Go serves the entry base through its Anthropic
        // builder, endpoint composition appends `/v1/messages`).
        COPILOT_DEFAULT_BASE_URL.to_string()
    } else if vertex {
        // Before the anthropic arm: anthropic-vertex sets the
        // anthropic flag (below) yet still defaults to the Go
        // `vertexBaseURL(location)` prefix (both publisher
        // clients append their full publisher path).
        vertex_base_url(&vertex_location)
    } else if anthropic {
        ANTHROPIC_DEFAULT_BASE_URL.to_string()
    } else if google {
        GOOGLE_DEFAULT_BASE_URL.to_string()
    } else if kind == ProviderKind::OpenRouter {
        OPENROUTER_DEFAULT_BASE_URL.to_string()
    } else if kind == ProviderKind::Vercel {
        VERCEL_DEFAULT_BASE_URL.to_string()
    } else if matches!(kind, ProviderKind::OpenAi | ProviderKind::WireResponses) {
        // The OpenAI default base serves only the openai kind
        // and responses-wire cases: an unknown-id completions
        // entry without a base_url must not silently route to
        // api.openai.com.
        OPENAI_DEFAULT_BASE_URL.to_string()
    } else {
        // Azure without a base_url cannot name a resource, and
        // unrecognized wire types (including unknown-id
        // completions) have no default: both fail fast as
        // not-configured naming the provider.
        return Err(ProviderError::provider_not_configured_for(provider_id));
    };
    if google && base_url.contains("projects/") && !vertex {
        // Vertex-shaped base (`.../projects/{project}/locations/...`)
        // without resolved Vertex credentials: the AI Studio
        // client cannot serve it, so fail fast as not-configured.
        // (Unreachable while the probe above routes every
        // `projects/` google base through Vertex resolution —
        // kept as the fail-closed guard for that routing.)
        return Err(ProviderError::provider_not_configured_for(provider_id));
    }
    // The resolved base URL must be a plain http(s) URL with no
    // userinfo or control characters: anything else is a clean
    // non-retryable error here, before any request could be sent
    // (the transport re-validates the full request URL as well).
    // Azure bare hosts normalize to https above, so they pass;
    // a userinfo-bearing azure base still fails here because
    // normalization preserves the authority verbatim.
    validate_provider_url(&base_url)?;
    // The expanded snapshot key: for Bedrock it is the chain's
    // snapshot-bearer leg (Go `provider_bedrock.go:33-34`
    // passes the resolved apiKey as the bearer); for the other
    // kinds it rides `api_key` below as before.
    let expanded_api_key = expand_env(raw_api_key);
    // The serving credential. For copilot: the expanded
    // snapshot `api_key` (Go mints the Copilot token into
    // `api_key` at store/refresh time and serves it directly),
    // falling back to the oauth mirror's access token (the
    // same minted token). No usable credential at all is the
    // existing not-configured shape naming the provider —
    // note this deliberately overrides the generic
    // unresolved-`$VAR` resolves-empty choice for this kind:
    // a copilot entry with no credential cannot serve, and
    // Go's store never produces that shape.
    let api_key = if copilot && expanded_api_key.is_empty() {
        if copilot_oauth_bearer.is_empty() {
            return Err(ProviderError::provider_not_configured_for(provider_id));
        }
        copilot_oauth_bearer.clone()
    } else {
        expanded_api_key.clone()
    };
    let bedrock_credentials = if bedrock {
        let snapshot_bearer = if expanded_api_key.is_empty() {
            None
        } else {
            Some(expanded_api_key.as_str())
        };
        let resolved = BedrockCredentials::resolve_chain(snapshot_bearer);
        if resolved.is_none() {
            // No local chain leg yielded credentials (the
            // remote legs are #112 T2); the kind cannot be
            // served at all, so fail fast as not-configured
            // naming the missing credentials.
            return Err(bedrock_credentials_error(provider_id));
        }
        resolved
    } else {
        None
    };
    let selected_max_tokens = selected
        .get("max_tokens")
        .and_then(Value::as_i64)
        .filter(|value| *value > 0);
    let max_tokens = selected_max_tokens.unwrap_or(DEFAULT_ANTHROPIC_MAX_TOKENS);
    // The request timeout rides along from the snapshot's
    // `options.request_timeout` (Go `GetRequestTimeout` semantics
    // via the config getter): unset is the 120s default, zero
    // disables. The transport turns the idle value into its
    // first-byte/idle budgets per request.
    let configured_timeout = ConfigSnapshot::from_value(snapshot.clone()).get_request_timeout();
    let request_timeout = if configured_timeout.is_zero() {
        None
    } else {
        Some(configured_timeout)
    };
    // The run's reasoning effort, by layer (highest first):
    //
    // - Explicit override (a subagent child's `#effort`): strict.
    //   An unknown value fails resolution (the plan-mandated
    //   deviation from Go's silent catalog fallback on that path).
    // - Snapshot `provider_options` effort keys, model layer
    //   (`selected.provider_options`) over provider layer (the
    //   `providers.<id>` entry's own `provider_options`), per
    //   serving kind ([`provider_options_effort`]): a valid
    //   union value wins (verbatim, except the google
    //   `thinking_level`, which accepts any case — canonical
    //   constants are uppercase, `internal/agent/liteprovider/
    //   google/provider_options.go:35-38` — and normalizes
    //   to lowercase); a present key with no valid union
    //   value resolves `None` and blocks every lower layer,
    //   with no resolution error — Go's merge order
    //   catwalk < provider < model (`internal/agent/
    //   coordinator_options.go:92-98`) with the catwalk layer
    //   absent from the Rust snapshot (documented residual),
    //   presence-blocks-fill (`:120-123` openai, `:144-147`
    //   azure, `:166`/`:188` anthropic/bedrock, `:200-206`
    //   openrouter, `:213-219` vercel, `:231` compat;
    //   `internal/agent/provider_google.go:52-66` google).
    //   The blocked-`None` outcome for present out-of-union
    //   values is the binding ruling, not Go parse behavior:
    //   liteprovider `ParseOptions` is plain unmarshal —
    //   type-invalid values error and are dropped behind
    //   `if err == nil` guards (`coordinator_options.go:
    //   134-137`, `:194-197`), out-of-union strings parse
    //   and forward downstream in Go. Deep-merge corner
    //   (accepted residual): Go's `jsons.Merge` deep-combines
    //   nested objects across layers, so a model-layer
    //   `thinking_config` without `thinking_level` over a
    //   provider-layer `thinking_level` combines in Go;
    //   Rust checks layers sequentially by kind key, so the
    //   highest layer carrying the container key decides
    //   and such cross-layer nested combos resolve blocked.
    //   The numeric google `thinking_budget` provider option
    //   stays unread (residual): a `thinking_config` carrying
    //   only a budget blocks the field fill and yields `None`.
    // - Snapshot selected-model value: lenient, mirroring Go's
    //   `applySelection` normalization (`internal/config/load.go`
    //   971-980) and `effectiveReasoningEffort` (`internal/agent/
    //   coordinator.go` 571-587): exact match only (no trim, no
    //   case fold), a value outside the union enum is dropped to
    //   `None` — resolution never fails on the snapshot layer, so
    //   main runs and compaction/titling keep their pre-effort
    //   behavior for stale or exotic catalog values. (Go falls
    //   back to the catalog default/first level where Rust
    //   resolution has no catalog default to fall back to.)
    //
    // All layers run last, after every existing resolution
    // failure above has had its say (Go checks provider and
    // model existence before effort is ever consulted).
    let effort = match effort_override {
        Some(value) => {
            if !REASONING_EFFORT_VALUES.contains(&value) {
                return Err(invalid_effort_error(&model, value));
            }
            Some(value.to_string())
        }
        None => match (
            provider_options_effort(kind, selected.get("provider_options")),
            provider_options_effort(kind, entry.get("provider_options")),
        ) {
            (ProviderOptionsEffort::Valid(value), _) => Some(value),
            (ProviderOptionsEffort::Invalid, _) => None,
            (_, ProviderOptionsEffort::Valid(value)) => Some(value),
            (_, ProviderOptionsEffort::Invalid) => None,
            (ProviderOptionsEffort::Absent, ProviderOptionsEffort::Absent) => selected
                .get("reasoning_effort")
                .and_then(Value::as_str)
                .filter(|value| REASONING_EFFORT_VALUES.contains(value))
                .map(str::to_string),
        },
    };
    Ok(ResolvedProviderConfig {
        anthropic: anthropic || vertex_anthropic,
        anthropic_auth,
        google: google && !vertex,
        vertex,
        vertex_anthropic,
        vertex_credentials,
        vertex_project,
        vertex_location,
        azure,
        bedrock,
        bedrock_credentials,
        bedrock_region,
        responses,
        query,
        base_url,
        api_key,
        model,
        max_tokens,
        selected_max_tokens,
        effort,
        request_timeout,
        copilot,
        extra_headers: if copilot {
            copilot_merged_headers(entry)
        } else {
            Vec::new()
        },
    })
}

/// Resolves the real provider for one run from the workspace config
/// snapshot and the selected model (see
/// [`resolve_provider_config`] for the failure rules). The returned
/// client is built fresh per run on the shared transport.
pub fn resolve_provider(
    snapshot: &Value,
    selected: &Value,
) -> Result<Arc<dyn Provider>, ProviderError> {
    resolve_provider_with_effort(snapshot, selected, None)
}

/// [`resolve_provider`] with an explicit reasoning-effort
/// override (see [`resolve_provider_config_with_effort`]).
pub fn resolve_provider_with_effort(
    snapshot: &Value,
    selected: &Value,
    effort_override: Option<&str>,
) -> Result<Arc<dyn Provider>, ProviderError> {
    let cfg = resolve_provider_config_with_effort(snapshot, selected, effort_override)?;
    provider_from_resolved_config(cfg)
}

/// Builds the concrete client from an already-resolved
/// config (split out of [`resolve_provider_with_effort`] so
/// the supervisor's copilot loop-mint can re-resolve after a
/// mint and rebuild without re-running resolution side
/// effects — bedrock credentials resolved during config
/// resolution ride the config verbatim).
pub fn provider_from_resolved_config(
    cfg: ResolvedProviderConfig,
) -> Result<Arc<dyn Provider>, ProviderError> {
    if cfg.bedrock {
        // Credentials were resolved once during config
        // resolution (`bedrock_credentials`; re-resolving here
        // would execute a profile `credential_process` a
        // second time). The empty-id error is unreachable for
        // configs this function resolved.
        let credentials = cfg
            .bedrock_credentials
            .clone()
            .ok_or_else(|| bedrock_credentials_error(""))?;
        Ok(Arc::new(
            BedrockProvider::new(
                Transport::shared(),
                cfg.bedrock_region.clone(),
                cfg.model.clone(),
                credentials,
            )
            .with_base_url(cfg.base_url.clone())
            .with_max_tokens(cfg.max_tokens)
            .with_request_timeout(cfg.request_timeout)
            .with_effort(cfg.effort.clone()),
        ))
    } else if cfg.vertex && !cfg.vertex_anthropic {
        // Gemini publisher route. Credentials were resolved once
        // during config resolution (source existence + parse; the
        // token exchange stays lazy inside the client). The
        // missing-credentials error is unreachable for configs
        // this function resolved. (The anthropic-publisher route
        // below shares the same credentials/project/location.)
        let credentials = cfg.vertex_credentials.clone().ok_or_else(|| {
            vertex_credentials_error("", "missing Vertex service-account credentials")
        })?;
        Ok(Arc::new(
            GoogleProvider::new(cfg.base_url, cfg.api_key, cfg.model)
                .with_vertex(credentials, cfg.vertex_project, cfg.vertex_location)
                .with_max_tokens(cfg.selected_max_tokens.unwrap_or(0))
                .with_request_timeout(cfg.request_timeout)
                .with_effort(cfg.effort.clone()),
        ))
    } else if cfg.anthropic {
        // The copilot `messages`-wire route rides the stamped
        // copilot headers (Go passes the provider's
        // ExtraHeaders into its Anthropic builder too); no
        // X-Initiator decoration on this path.
        let mut provider =
            AnthropicProvider::new(cfg.base_url, cfg.api_key, cfg.model, cfg.max_tokens)
                .with_auth_style(cfg.anthropic_auth)
                .with_request_timeout(cfg.request_timeout)
                // Go keys vertexai options as `google`
                // (`servingProvider`, coordinator_options.go), so
                // the delegated Anthropic client never sees an
                // effort (`prepareParams` reads only the
                // `anthropic` options key): the vertex publisher
                // route drops effort, every other anthropic
                // route (incl. copilot messages-wire) keeps it.
                .with_effort(if cfg.vertex { None } else { cfg.effort.clone() });
        if cfg.vertex {
            // Anthropic publisher route: same resolved SA
            // credentials/project/location as the Gemini route
            // (one token-source construction per provider build,
            // Go parity); the static api_key/auth_style are
            // ignored inside the client's vertex mode.
            let credentials = cfg.vertex_credentials.clone().ok_or_else(|| {
                vertex_credentials_error("", "missing Vertex service-account credentials")
            })?;
            provider = provider.with_vertex(
                credentials,
                cfg.vertex_project.clone(),
                cfg.vertex_location.clone(),
            );
        }
        if cfg.copilot {
            provider = provider.with_extra_headers(cfg.extra_headers.clone());
        }
        Ok(Arc::new(provider))
    } else if cfg.google {
        Ok(Arc::new(
            GoogleProvider::new(cfg.base_url, cfg.api_key, cfg.model)
                .with_max_tokens(cfg.selected_max_tokens.unwrap_or(0))
                .with_request_timeout(cfg.request_timeout)
                .with_effort(cfg.effort.clone()),
        ))
    } else if cfg.responses {
        // Auth style follows the kind: azure rides `api-key`,
        // openai rides Bearer (the Responses client defaults).
        let mut provider =
            ResponsesProvider::new(Transport::shared(), cfg.base_url, cfg.api_key, cfg.model)
                .with_query(cfg.query.clone())
                .with_request_timeout(cfg.request_timeout)
                .with_effort(cfg.effort.clone());
        if cfg.azure {
            provider = provider.with_auth(AuthStyle::ApiKey);
        }
        if cfg.copilot {
            provider = provider
                .with_copilot(true)
                .with_extra_headers(cfg.extra_headers.clone());
        }
        Ok(Arc::new(provider))
    } else {
        let mut provider = OpenAiProvider::new(cfg.base_url, cfg.api_key, cfg.model)
            .with_query(cfg.query.clone())
            .with_request_timeout(cfg.request_timeout)
            .with_effort(cfg.effort.clone());
        if cfg.azure {
            provider = provider.with_auth(AuthStyle::ApiKey);
        }
        if cfg.copilot {
            provider = provider
                .with_copilot(true)
                .with_extra_headers(cfg.extra_headers.clone());
        }
        Ok(Arc::new(provider))
    }
}

fn stub_delay_from_env() -> Duration {
    match std::env::var("CRUSH_SUPERVISOR_STUB_DELAY_MS") {
        Ok(v) => v
            .trim()
            .parse::<u64>()
            .map(Duration::from_millis)
            .unwrap_or(Duration::ZERO),
        Err(_) => Duration::ZERO,
    }
}

/// Parses a stub script JSON array. Elements are either a plain
/// string (a text part) or an object: `{"text": ...}`,
/// `{"finish": "end_turn"}` / `{"reason": ...}` (optionally with
/// `{"usage": {"input_tokens": N, "output_tokens": N,
/// "total_tokens": N}}`), `{"tool_call": {"id": ..., "name": ...,
/// "input": ...}}`, or `{"error": ...}`. Returns `None` when the
/// value is not a well-formed script.
pub fn parse_script_json(raw: &str) -> Option<Vec<ProviderPart>> {
    let Value::Array(items) = serde_json::from_str::<Value>(raw).ok()? else {
        return None;
    };
    let mut parts = Vec::with_capacity(items.len());
    for item in &items {
        parts.push(parse_script_part(item)?);
    }
    Some(parts)
}

fn parse_script_part(item: &Value) -> Option<ProviderPart> {
    if let Some(text) = item.as_str() {
        return Some(ProviderPart::Text(text.to_string()));
    }
    let obj = item.as_object()?;
    if let Some(text) = obj.get("text").and_then(Value::as_str) {
        return Some(ProviderPart::Text(text.to_string()));
    }
    if let Some(error) = obj.get("error").and_then(Value::as_str) {
        return Some(ProviderPart::Error(ProviderError::new(error.to_string())));
    }
    if let Some(error) = obj.get("error").and_then(Value::as_object) {
        let status = error.get("status").and_then(Value::as_u64).unwrap_or(0) as u16;
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let title = error
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let headers = error
            .get("headers")
            .and_then(Value::as_object)
            .map(|headers| {
                headers
                    .iter()
                    .map(|(name, value)| {
                        (name.clone(), value.as_str().unwrap_or_default().to_string())
                    })
                    .collect()
            })
            .unwrap_or_default();
        return Some(ProviderPart::Error(ProviderError::http(
            status, title, message, headers,
        )));
    }
    if let Some(call) = obj.get("tool_call") {
        return Some(ProviderPart::ToolCall {
            id: call.get("id").and_then(Value::as_str)?.to_string(),
            name: call.get("name").and_then(Value::as_str)?.to_string(),
            input: call
                .get("input")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            provider_executed: false,
        });
    }
    let reason = obj
        .get("finish")
        .and_then(Value::as_str)
        .or_else(|| obj.get("reason").and_then(Value::as_str))
        .or_else(|| {
            obj.get("finish")
                .and_then(Value::as_object)
                .and_then(|f| f.get("reason").and_then(Value::as_str))
        });
    if let Some(reasoning) = obj.get("reasoning") {
        if let Some(text) = reasoning.as_str() {
            return Some(ProviderPart::Reasoning {
                text: text.to_string(),
                signature: None,
            });
        }
        if let Some(map) = reasoning.as_object() {
            return Some(ProviderPart::Reasoning {
                text: map
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                signature: map
                    .get("signature")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
            });
        }
        return None;
    }
    if let Some(reason) = reason {
        let usage = obj.get("usage").and_then(script_usage).unwrap_or_default();
        return Some(ProviderPart::Finish {
            reason: reason.to_string(),
            usage,
        });
    }
    None
}

fn script_usage(value: &Value) -> Option<Usage> {
    Some(Usage {
        input_tokens: value
            .get("input_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        output_tokens: value
            .get("output_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        total_tokens: value
            .get("total_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        cache_read_tokens: value
            .get("cache_read_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        cache_creation_tokens: value
            .get("cache_creation_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_json_parses_text_finish_tool_and_error_parts() {
        let parts = parse_script_json(
            r#"["Hel","lo",{"finish":"end_turn","usage":{"input_tokens":3,"output_tokens":2}},{"tool_call":{"id":"c1","name":"shell","input":"{}"}},{"error":"boom"}]"#,
        )
        .expect("script parses");
        assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
        assert_eq!(parts[1], ProviderPart::Text("lo".to_string()));
        assert_eq!(
            parts[2],
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 2,
                    total_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            }
        );
        assert_eq!(
            parts[3],
            ProviderPart::ToolCall {
                id: "c1".to_string(),
                name: "shell".to_string(),
                input: "{}".to_string(),
                provider_executed: false,
            }
        );
        assert_eq!(parts[4], ProviderPart::Error(ProviderError::new("boom")));
    }

    #[test]
    fn script_json_parses_object_error_with_status_and_headers() {
        let parts = parse_script_json(
            r#"[{"error":{"status":429,"message":"rate limited","headers":{"retry-after-ms":"1"}}}]"#,
        )
        .expect("script parses");
        assert_eq!(
            parts[0],
            ProviderPart::Error(ProviderError::http(
                429,
                "",
                "rate limited",
                vec![("retry-after-ms".to_string(), "1".to_string())],
            ))
        );
    }

    #[test]
    fn script_json_rejects_malformed_values() {
        assert!(parse_script_json("not json").is_none());
        assert!(parse_script_json(r#"{"text":"x"}"#).is_none());
        assert!(parse_script_json(r#"[{"weird":1}]"#).is_none());
    }

    #[test]
    fn not_configured_error_names_the_missing_provider() {
        let err = ProviderError::provider_not_configured();
        assert_eq!(err.message, "model provider not configured");
        assert!(err.message.contains("provider not configured"));
        // With a known provider id the message names it; the
        // empty-id form stays generic.
        let named = ProviderError::provider_not_configured_for("ghost");
        assert_eq!(named.title, "Provider not configured");
        assert_eq!(named.message, "model provider not configured: ghost");
        assert!(!named.transport_retryable);
        assert_eq!(
            ProviderError::provider_not_configured_for(""),
            ProviderError::provider_not_configured()
        );
    }

    #[test]
    fn resolved_config_debug_redacts_the_api_key() {
        let cfg = ResolvedProviderConfig {
            anthropic: false,
            anthropic_auth: AnthropicAuthStyle::XApiKey,
            google: false,
            vertex: false,
            vertex_anthropic: false,
            vertex_credentials: None,
            vertex_project: String::new(),
            vertex_location: String::new(),
            azure: false,
            bedrock: false,
            bedrock_credentials: None,
            bedrock_region: String::new(),
            responses: false,
            query: Vec::new(),
            base_url: "http://localhost:9/v1".to_string(),
            api_key: "super-secret-key".to_string(),
            model: "m".to_string(),
            max_tokens: 8192,
            selected_max_tokens: None,
            effort: None,
            request_timeout: Some(Duration::from_secs(120)),
            copilot: false,
            extra_headers: Vec::new(),
        };
        let rendered = format!("{cfg:?}");
        assert!(
            !rendered.contains("super-secret-key"),
            "expanded key must never print: {rendered}"
        );
        assert!(
            rendered.contains("[redacted]"),
            "redaction marker expected: {rendered}"
        );
    }

    #[test]
    fn effort_override_wins_over_snapshot_reasoning_effort() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        let cfg = resolve_provider_config_with_effort(&snap, &sel, Some("high"))
            .expect("openai entry resolves");
        assert_eq!(
            cfg.effort,
            Some("high".to_string()),
            "the explicit #effort override wins over the snapshot value"
        );
    }

    #[test]
    fn effort_invalid_override_errors_with_go_text() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let sel = selected("openai", "gpt-x");
        let err = resolve_provider_config_with_effort(&snap, &sel, Some("ultra"))
            .expect_err("an effort outside the Go enum must error");
        assert_eq!(
            err.message,
            "model \"gpt-x\" does not support reasoning effort \"ultra\", \
             accepted values: none, minimal, low, medium, high, xhigh, max"
        );
        assert!(!err.transport_retryable);
    }

    #[test]
    fn effort_values_are_case_sensitive() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let sel = selected("openai", "gpt-x");
        let err = resolve_provider_config_with_effort(&snap, &sel, Some("HIGH"))
            .expect_err("effort matching is exact, like Go slices.Contains");
        assert_eq!(
            err.message,
            "model \"gpt-x\" does not support reasoning effort \"HIGH\", \
             accepted values: none, minimal, low, medium, high, xhigh, max"
        );
    }

    #[test]
    fn effort_absent_override_uses_snapshot_reasoning_effort() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("medium");
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(
            cfg.effort,
            Some("medium".to_string()),
            "no override falls back to the snapshot selected-model value"
        );
        // The pre-existing two-arg entry point carries the same value
        // (main-run call sites pass no override).
        let cfg = resolve_provider_config(&snap, &sel).expect("openai entry resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_invalid_snapshot_reasoning_effort_is_none_not_error() {
        // Go's snapshot path silently normalizes: `applySelection`
        // keeps the selected effort only when it exactly matches a
        // declared level (`internal/config/load.go:971-980`), else
        // a declared default/first level or "" — never an error.
        // Rust resolution mirrors the lenient half: a snapshot
        // value outside the union enum resolves Ok with effort
        // None, so main runs and compaction/titling never fail on
        // a stale/exotic snapshot value (pre-T1 behavior).
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("ultra");
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None)
            .expect("invalid snapshot effort must not fail resolution");
        assert_eq!(cfg.effort, None);
        // The pre-existing main-run entry point agrees.
        let cfg = resolve_provider_config(&snap, &sel).expect("main-run style resolution succeeds");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_snapshot_value_is_not_trimmed_or_case_folded() {
        // Go does no trim/case normalization anywhere on this path
        // (exact `slices.Contains`, `internal/config/load.go:978`
        // and `internal/agent/coordinator.go:577`): "HIGH" and
        // " high" simply do not match a declared level and are
        // dropped. The snapshot layer mirrors that: no match ->
        // None, still Ok.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        for value in ["HIGH", " high", "high ", "High"] {
            let mut sel = selected("openai", "gpt-x");
            sel["reasoning_effort"] = serde_json::json!(value);
            let cfg = resolve_provider_config_with_effort(&snap, &sel, None)
                .expect("snapshot effort variants never fail resolution");
            assert_eq!(cfg.effort, None, "{value:?} is not an exact enum match");
        }
    }

    #[test]
    fn effort_override_wins_over_invalid_snapshot_reasoning_effort() {
        // With an explicit override the snapshot layer is ignored
        // entirely: a valid override resolves Ok even when the
        // snapshot value would not validate.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("ultra");
        let cfg = resolve_provider_config_with_effort(&snap, &sel, Some("high"))
            .expect("valid override ignores invalid snapshot value");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_absent_everywhere_is_none() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let sel = selected("openai", "gpt-x");
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(
            cfg.effort, None,
            "no override and no snapshot value -> None"
        );
        // An empty snapshot reasoning_effort is absent, not invalid.
        let mut sel = sel;
        sel["reasoning_effort"] = serde_json::json!("");
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_override_wins_over_all_layers() {
        // Go `getProviderOptions` presence-blocks-fill per kind
        // (`internal/agent/coordinator_options.go:120-123` openai),
        // but the explicit `#effort` override outranks every
        // provider-options layer in Rust resolution precedence.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key",
                       "provider_options": {"reasoning_effort": "medium"}}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "high"});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, Some("max"))
            .expect("openai entry resolves");
        assert_eq!(cfg.effort, Some("max".to_string()));
    }

    #[test]
    fn effort_provider_options_model_layer_wins_over_provider_and_field() {
        // Go merges catwalk < provider < model
        // (`internal/agent/coordinator_options.go:92-98`): the
        // model-layer `provider_options` value wins over the
        // provider-layer value and over the selected
        // `reasoning_effort` field. The catwalk layer is not in
        // the Rust snapshot (documented residual).
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key",
                       "provider_options": {"reasoning_effort": "medium"}}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "high"});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_provider_options_provider_layer_wins_over_field() {
        // No model-layer key: the provider-layer value (the
        // `providers.<id>.provider_options` entry field, Go
        // `ProviderConfig.ProviderOptions`
        // `internal/config/config.go:150`, merged at
        // `coordinator_options.go:78-83`) beats the snapshot
        // selected-model `reasoning_effort` field.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key",
                       "provider_options": {"reasoning_effort": "medium"}}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_provider_options_invalid_model_value_blocks_all_fallbacks() {
        // A present-but-invalid model-layer value decides the
        // layer: effort None, no fallback to the provider layer
        // or the snapshot field (Go presence-blocks-fill
        // `coordinator_options.go:120-123`; resolution never
        // errors on this layer).
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key",
                       "provider_options": {"reasoning_effort": "high"}}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "ultra"});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("resolves Ok, no error");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_invalid_provider_value_blocks_field() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key",
                       "provider_options": {"reasoning_effort": "ultra"}}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("resolves Ok, no error");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_non_string_value_blocks_field() {
        // Go parse-drop parity: a non-string value fails the
        // liteprovider `ParseOptions` unmarshal and the whole
        // parsed options set is discarded (`if err == nil`
        // guards, e.g. `coordinator_options.go:134-137`) — here
        // the key is present, so the field fill is blocked and
        // effort resolves None without an error.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": 42});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("resolves Ok, no error");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_empty_string_value_blocks_field() {
        // A present empty provider-options value is
        // present-invalid: "" is outside the union enum, so
        // it blocks the snapshot field like any other invalid
        // present value. (The snapshot *field* layer treats
        // "" as absent — see `effort_absent_everywhere_is_none`.)
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": ""});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("resolves Ok, no error");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_anthropic_reads_effort_key() {
        // Anthropic/bedrock serving kind reads the flat `effort`
        // key (`coordinator_options.go:166`, fill at `:188`).
        let snap = snapshot(serde_json::json!({
            "anth": {"type": "anthropic", "api_key": "k"}
        }));
        let mut sel = selected("anth", "claude-x");
        sel["reasoning_effort"] = serde_json::json!("medium");
        sel["provider_options"] = serde_json::json!({"effort": "high", "reasoning_effort": "low"});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("anthropic resolves");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_provider_options_anthropic_ignores_reasoning_effort_key() {
        // Wrong-kind keys are ignored entirely: `reasoning_effort`
        // does not even block the snapshot-field fallback for the
        // anthropic kind (Go checks only `mergedOptions["effort"]`
        // presence, `coordinator_options.go:166`).
        let snap = snapshot(serde_json::json!({
            "anth": {"type": "anthropic", "api_key": "k"}
        }));
        let mut sel = selected("anth", "claude-x");
        sel["reasoning_effort"] = serde_json::json!("medium");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "low"});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("anthropic resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_provider_options_bedrock_reads_effort_key() {
        // Bedrock shares the anthropic branch (`effort` key,
        // `coordinator_options.go:164-188`).
        let _bedrock_env_guard = lock_bedrock_env();
        unsafe { std::env::remove_var("AWS_ACCESS_KEY_ID") }
        unsafe { std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-1") }
        let snap = snapshot(serde_json::json!({
            "bd": {"type": "bedrock"}
        }));
        let mut sel = selected("bd", "claude-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"effort": "xhigh"});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("bedrock resolves");
        unsafe { std::env::remove_var("AWS_BEARER_TOKEN_BEDROCK") }
        assert_eq!(cfg.effort, Some("xhigh".to_string()));
    }

    #[test]
    fn effort_provider_options_chat_ignores_effort_key() {
        // Chat/responses kinds read `reasoning_effort` only
        // (`coordinator_options.go:120`); an `effort` key there
        // is ignored and the snapshot field applies.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let mut sel = selected("openai", "gpt-x");
        sel["reasoning_effort"] = serde_json::json!("medium");
        sel["provider_options"] = serde_json::json!({"effort": "high"});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openai entry resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_provider_options_azure_reads_reasoning_effort() {
        // Azure reads `reasoning_effort`
        // (`coordinator_options.go:144-147`).
        let snap = snapshot(serde_json::json!({
            "azure": {"id": "azure", "type": "completions", "api_key": "k",
                      "base_url": "myres.openai.azure.com"}
        }));
        let mut sel = selected("azure", "gpt-4o-mini");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "high"});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("azure resolves");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_provider_options_google_reads_thinking_level() {
        // Google `applyGoogleOptions`
        // (`internal/agent/provider_google.go:52-66`): the
        // enum-valued key is `thinking_config.thinking_level`
        // (filled verbatim from the reasoning-effort string for
        // non-`gemini-2` models); presence of `thinking_config`
        // blocks the fill.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] =
            serde_json::json!({"thinking_config": {"thinking_level": "high"}});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_provider_options_google_thinking_budget_only_blocks_field() {
        // `thinking_config` present without `thinking_level`:
        // Go blocks the fill on `thinking_config` presence
        // (`provider_google.go:53-54`). The numeric
        // `thinking_budget` itself stays unread (residual) —
        // effort resolves None and the snapshot field does not
        // apply.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"thinking_config": {"thinking_budget": 2000}});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_google_ignores_reasoning_effort_key() {
        // Wrong-kind keys ignored for google too: only
        // `thinking_config` governs (`provider_google.go:53`).
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        sel["reasoning_effort"] = serde_json::json!("medium");
        sel["provider_options"] = serde_json::json!({"reasoning_effort": "low"});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_provider_options_google_thinking_level_case_normalized() {
        // Google-only case-insensitive acceptance: the
        // canonical liteprovider constants are uppercase
        // (`LOW`/`MEDIUM`/`HIGH`/`MINIMAL`,
        // `internal/agent/liteprovider/google/
        // provider_options.go:35-38`) and Go forwards the
        // value verbatim (`request.go:198-200`). The google
        // provider-options layer accepts any case and
        // normalizes to the lowercase canonical union form
        // the snapshot-field path produces. Every other kind
        // stays case-sensitive exact.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        for value in ["HIGH", "High", "high"] {
            let mut sel = selected("gemini", "gemini-x");
            sel["reasoning_effort"] = serde_json::json!("low");
            sel["provider_options"] =
                serde_json::json!({"thinking_config": {"thinking_level": value}});
            let cfg =
                resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
            assert_eq!(
                cfg.effort,
                Some("high".to_string()),
                "{value:?} normalizes to the canonical lowercase union form"
            );
        }
    }

    #[test]
    fn effort_provider_options_google_thinking_level_out_of_union_blocks_field() {
        // Case-insensitivity is not leniency about the union
        // itself: an out-of-union level (any case) is
        // present-invalid and blocks the snapshot field.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] =
            serde_json::json!({"thinking_config": {"thinking_level": "ULTRA"}});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_google_thinking_level_whitespace_not_trimmed() {
        // No trimming on the google layer either: " HIGH"
        // does not case-fold to a union member and stays
        // present-invalid (blocked None).
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] =
            serde_json::json!({"thinking_config": {"thinking_level": " HIGH"}});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("google resolves");
        assert_eq!(cfg.effort, None);
    }

    #[test]
    fn effort_provider_options_openrouter_reads_nested_reasoning_effort() {
        // OpenRouter reads the nested `reasoning.effort` object
        // (`coordinator_options.go:200-206`; the snapshot
        // `provider_options` map carries the object verbatim,
        // `internal/config/config.go:101`).
        let snap = snapshot(serde_json::json!({
            "openrouter": {"api_key": "k"}
        }));
        let mut sel = selected("openrouter", "some-model");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning": {"effort": "high"}});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openrouter resolves");
        assert_eq!(cfg.effort, Some("high".to_string()));
    }

    #[test]
    fn effort_provider_options_vercel_reads_nested_reasoning_effort() {
        // Vercel reads the nested `reasoning.effort` object
        // (`coordinator_options.go:213-219`).
        let snap = snapshot(serde_json::json!({
            "vercel": {"api_key": "k"}
        }));
        let mut sel = selected("vercel", "some-model");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning": {"effort": "medium"}});
        let cfg = resolve_provider_config_with_effort(&snap, &sel, None).expect("vercel resolves");
        assert_eq!(cfg.effort, Some("medium".to_string()));
    }

    #[test]
    fn effort_provider_options_openrouter_reasoning_without_effort_blocks_field() {
        // Go blocks the fill on `reasoning` presence, not on
        // `reasoning.effort` (`coordinator_options.go:200-201`):
        // a `reasoning` object without an effort (e.g. the
        // `max_tokens` form) carries no enum effort and the
        // snapshot field does not apply.
        let snap = snapshot(serde_json::json!({
            "openrouter": {"api_key": "k"}
        }));
        let mut sel = selected("openrouter", "some-model");
        sel["reasoning_effort"] = serde_json::json!("low");
        sel["provider_options"] = serde_json::json!({"reasoning": {"max_tokens": 100}});
        let cfg =
            resolve_provider_config_with_effort(&snap, &sel, None).expect("openrouter resolves");
        assert_eq!(cfg.effort, None);
    }

    fn snapshot(providers: serde_json::Value) -> Value {
        serde_json::json!({ "providers": providers })
    }

    fn selected(provider: &str, model: &str) -> Value {
        serde_json::json!({ "model": model, "provider": provider })
    }

    #[test]
    fn resolve_provider_anthropic_expands_env_key_and_defaults_base() {
        unsafe { std::env::set_var("CRUSH_SUP_TEST_ANTH_KEY", "anth-secret") }
        let snap = snapshot(serde_json::json!({
            "anth": {"type": "anthropic", "api_key": "$CRUSH_SUP_TEST_ANTH_KEY"}
        }));
        let sel = selected("anth", "claude-x");
        let cfg = resolve_provider_config(&snap, &sel).expect("anthropic entry resolves");
        assert!(
            cfg.anthropic,
            "type anthropic must pick the Anthropic client"
        );
        assert_eq!(cfg.api_key, "anth-secret", "$VAR expands from process env");
        assert_eq!(cfg.base_url, "https://api.anthropic.com");
        assert_eq!(cfg.model, "claude-x");
        assert_eq!(
            cfg.max_tokens, 8192,
            "default max_tokens when selected omits it"
        );
        assert!(
            resolve_provider(&snap, &sel).is_ok(),
            "public constructor succeeds for a full entry"
        );
        unsafe { std::env::remove_var("CRUSH_SUP_TEST_ANTH_KEY") }
    }

    #[test]
    fn resolve_provider_openai_literal_key_defaults_base() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "lit-key"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-x"))
            .expect("openai entry resolves");
        assert!(!cfg.anthropic);
        assert_eq!(cfg.api_key, "lit-key");
        assert_eq!(cfg.base_url, "https://api.openai.com/v1");
    }

    #[test]
    fn resolve_provider_google_defaults_base_and_carries_selected_max_tokens() {
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key"}
        }));
        let mut sel = selected("gemini", "gemini-x");
        let cfg = resolve_provider_config(&snap, &sel).expect("google entry resolves");
        assert!(cfg.google, "type google must pick the Google client");
        assert!(!cfg.anthropic);
        assert_eq!(cfg.base_url, GOOGLE_DEFAULT_BASE_URL);
        assert_eq!(cfg.model, "gemini-x");
        assert_eq!(
            cfg.selected_max_tokens, None,
            "no max_tokens on the selected model -> no generationConfig"
        );
        assert!(resolve_provider(&snap, &sel).is_ok());

        sel["max_tokens"] = serde_json::json!(4096);
        let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
        assert_eq!(cfg.selected_max_tokens, Some(4096));
        assert_eq!(cfg.max_tokens, 4096);

        // An explicit base wins over the AI Studio default.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key",
                       "base_url": "http://localhost:9"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect("explicit google base resolves");
        assert!(cfg.google);
        assert_eq!(cfg.base_url, "http://localhost:9");
    }

    #[test]
    fn resolve_provider_google_vertex_shaped_base_is_not_configured() {
        // A projects/-shaped google base routes to Vertex mode, which
        // needs service-account credentials: with the env-isolated
        // missing SA source (lock_vertex_env points
        // GOOGLE_APPLICATION_CREDENTIALS at a nonexistent file) it
        // fails fast as not-configured naming the credential gap —
        // never a silent AI Studio fallback. (The SA-present
        // positive case is pinned by
        // `resolve_provider_google_projects_base_with_sa_resolves_vertex`.)
        let _vertex_env_guard = lock_vertex_env();
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "api_key": "g-key",
                "base_url": "https://us-central1-aiplatform.googleapis.com/v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x"}
        }));
        let err = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect_err("vertex-shaped google base without SA credentials must not resolve");
        assert_eq!(err.title, "Provider not configured");
        assert!(
            err.message.contains("gemini"),
            "names the provider: {}",
            err.message
        );
        assert!(
            err.message.contains("GOOGLE_APPLICATION_CREDENTIALS"),
            "names the credential gap: {}",
            err.message
        );
        assert!(!err.transport_retryable);
        assert!(resolve_provider(&snap, &selected("gemini", "gemini-x")).is_err());
    }

    const VERTEX_TEST_PRIVATE_KEY_PEM_HOLDER: &str =
        include_str!("../tests/fixtures/vertex_test_private.pem");

    fn vertex_sa_fixture(token_uri: &str) -> String {
        serde_json::json!({
            "type": "service_account",
            "project_id": "sa-proj",
            "private_key_id": "test-key-id",
            "private_key": VERTEX_TEST_PRIVATE_KEY_PEM_HOLDER,
            "client_email": "svc@sa-proj.iam.gserviceaccount.com",
            "token_uri": token_uri,
        })
        .to_string()
    }

    fn write_vertex_sa_file(name: &str, contents: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("crush-sup-vertex-sa-{name}-{}", std::process::id()));
        std::fs::write(&path, contents).expect("write SA fixture file");
        path
    }

    fn set_vertex_sa_env(path: &std::path::Path) {
        unsafe { std::env::set_var("GOOGLE_APPLICATION_CREDENTIALS", path) }
    }

    #[test]
    fn vertex_resolution_uses_google_credentials_types() {
        let _vertex_env_guard = lock_vertex_env();
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));

        let user_path = write_vertex_sa_file(
            "authorized-user",
            r#"{"type":"authorized_user","client_id":"cid","client_secret":"sec","refresh_token":"rt","token_uri":"https://oauth2.example/token","quota_project_id":"auth-q"}"#,
        );
        set_vertex_sa_env(&user_path);
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("authorized_user resolves into Vertex config");
        assert!(cfg.vertex && !cfg.google && !cfg.anthropic);
        assert_eq!(cfg.vertex_project, "auth-q");
        assert_eq!(
            cfg.vertex_credentials
                .as_ref()
                .expect("credentials retained")
                .token_source_kind(),
            "authorized_user"
        );
        assert!(resolve_provider(&snap, &selected("vertexai", "gemini-x")).is_ok());

        let external_path = write_vertex_sa_file(
            "external-account",
            r#"{"type":"external_account","audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/x","subject_token_type":"urn:ietf:params:oauth:token-type:jwt","token_url":"https://sts.example/token","credential_source":{"file":"/tmp/subj"},"quota_project_id":"ext-q"}"#,
        );
        set_vertex_sa_env(&external_path);
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("external_account resolves into Vertex config");
        assert!(cfg.vertex && !cfg.google && !cfg.anthropic);
        assert_eq!(cfg.vertex_project, "ext-q");
        assert_eq!(
            cfg.vertex_credentials
                .as_ref()
                .expect("credentials retained")
                .token_source_kind(),
            "external_account"
        );

        #[cfg(not(target_os = "windows"))]
        let saved_home = std::env::var_os("HOME");
        #[cfg(not(target_os = "windows"))]
        let isolated_home =
            std::env::temp_dir().join(format!("crush-sup-vertex-adc-{}", std::process::id()));
        #[cfg(not(target_os = "windows"))]
        unsafe {
            std::env::remove_var("GOOGLE_APPLICATION_CREDENTIALS");
            std::env::set_var("HOME", &isolated_home);
            std::env::set_var("VERTEXAI_PROJECT", "meta-proj");
            std::env::set_var("GCE_METADATA_HOST", "metadata.test");
        }
        #[cfg(target_os = "windows")]
        let saved_home = std::env::var_os("APPDATA");
        #[cfg(target_os = "windows")]
        let isolated_home =
            std::env::temp_dir().join(format!("crush-sup-vertex-adc-{}", std::process::id()));
        #[cfg(target_os = "windows")]
        unsafe {
            std::env::remove_var("GOOGLE_APPLICATION_CREDENTIALS");
            std::env::set_var("APPDATA", &isolated_home);
            std::env::set_var("VERTEXAI_PROJECT", "meta-proj");
            std::env::set_var("GCE_METADATA_HOST", "metadata.test");
        }
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("metadata ADC resolves into Vertex config");
        assert_eq!(cfg.vertex_project, "meta-proj");
        assert_eq!(
            cfg.vertex_credentials
                .as_ref()
                .expect("credentials retained")
                .token_source_kind(),
            "metadata"
        );
        unsafe {
            std::env::remove_var("VERTEXAI_PROJECT");
            std::env::remove_var("GCE_METADATA_HOST");
            let home_key = if cfg!(target_os = "windows") {
                "APPDATA"
            } else {
                "HOME"
            };
            match saved_home {
                Some(value) => std::env::set_var(home_key, value),
                None => std::env::remove_var(home_key),
            }
        }
    }

    #[test]
    fn resolve_provider_vertexai_resolves_with_sa_env_file() {
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "resolves",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("vertexai with SA env file resolves");
        assert!(cfg.vertex && !cfg.google && !cfg.anthropic && !cfg.azure && !cfg.bedrock);
        assert_eq!(cfg.vertex_project, "sa-proj", "project from the SA JSON");
        assert_eq!(
            cfg.vertex_location, "us-central1",
            "location falls back to the documented default (env cleared)"
        );
        assert_eq!(
            cfg.base_url, "https://us-central1-aiplatform.googleapis.com/",
            "no explicit base -> Go vertexBaseURL(location)"
        );
        assert!(resolve_provider(&snap, &selected("vertexai", "gemini-x")).is_ok());
        // The resolved credentials ride the config without ever printing.
        let rendered = format!("{cfg:?}");
        assert!(
            !rendered.contains("BEGIN PRIVATE KEY"),
            "SA key material must never print: {rendered}"
        );
    }

    #[test]
    fn resolve_provider_vertexai_projectless_sa_with_env_project_resolves() {
        // Fix round 1 (I1): a projectless SA file parses; the project
        // requirement is enforced post-sourcing, so VERTEXAI_PROJECT
        // alone satisfies it (previously the parse rejected the file
        // before env sourcing was ever consulted).
        let _vertex_env_guard = lock_vertex_env();
        let mut value: serde_json::Value =
            serde_json::from_str(&vertex_sa_fixture("https://oauth2.googleapis.com/token"))
                .expect("fixture parses");
        value.as_object_mut().expect("object").remove("project_id");
        let sa_path = write_vertex_sa_file("projectless-env", &value.to_string());
        set_vertex_sa_env(&sa_path);
        unsafe { std::env::set_var("VERTEXAI_PROJECT", "env-proj") }
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("projectless SA + VERTEXAI_PROJECT resolves");
        assert!(cfg.vertex);
        assert_eq!(cfg.vertex_project, "env-proj");
        unsafe { std::env::remove_var("VERTEXAI_PROJECT") }
    }

    #[test]
    fn resolve_provider_vertexai_projectless_sa_without_project_source_is_not_configured() {
        // Fix round 1 (I1): with no project from base/entry/env/SA,
        // resolution fails post-sourcing naming the project gap.
        let _vertex_env_guard = lock_vertex_env();
        let mut value: serde_json::Value =
            serde_json::from_str(&vertex_sa_fixture("https://oauth2.googleapis.com/token"))
                .expect("fixture parses");
        value.as_object_mut().expect("object").remove("project_id");
        let sa_path = write_vertex_sa_file("projectless-none", &value.to_string());
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let err = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect_err("projectless SA with no other project source must not resolve");
        assert_eq!(err.title, "Provider not configured");
        assert!(
            err.message.contains("vertexai"),
            "names the provider: {}",
            err.message
        );
        assert!(
            err.message.contains("VERTEXAI_PROJECT"),
            "names the project gap: {}",
            err.message
        );
        assert!(!err.transport_retryable);
    }

    #[test]
    fn resolve_provider_vertexai_env_project_location_beat_sa_project() {
        // Go load.go sources project/location from VERTEXAI_PROJECT /
        // VERTEXAI_LOCATION (ExtraParams, not serialized into the
        // snapshot); the supervisor reads the same env names and they
        // win over the SA JSON project_id.
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "env-precedence",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        unsafe {
            std::env::set_var("VERTEXAI_PROJECT", "env-proj");
            std::env::set_var("VERTEXAI_LOCATION", "europe-west1");
        }
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("vertexai resolves");
        assert_eq!(cfg.vertex_project, "env-proj");
        assert_eq!(cfg.vertex_location, "europe-west1");
        assert_eq!(
            cfg.base_url,
            "https://europe-west1-aiplatform.googleapis.com/"
        );
        unsafe {
            std::env::remove_var("VERTEXAI_PROJECT");
            std::env::remove_var("VERTEXAI_LOCATION");
        }
    }

    #[test]
    fn resolve_provider_vertexai_missing_sa_file_names_gap_without_leaking_path() {
        let _vertex_env_guard = lock_vertex_env();
        // lock_vertex_env points GOOGLE_APPLICATION_CREDENTIALS at a
        // nonexistent file; resolution must fail naming the gap
        // without leaking that path (or any raw OS error).
        let missing = std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
            .expect("lock sets the env pointing at a missing file");
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let err = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect_err("missing SA file must not resolve");
        assert_eq!(err.title, "Provider not configured");
        assert!(
            err.message.contains("GOOGLE_APPLICATION_CREDENTIALS"),
            "names the gap: {}",
            err.message
        );
        assert!(
            !err.message.contains(&missing),
            "the env path itself must never leak: {}",
            err.message
        );
        assert!(!err.transport_retryable);
    }

    #[test]
    fn resolve_provider_vertexai_malformed_sa_is_not_configured_without_secret_echo() {
        let _vertex_env_guard = lock_vertex_env();
        // A sentinel stands in for bad key material: the error names
        // the field only and must never echo file content.
        let sentinel = "SENTINEL-SECRET-MARKER";
        let raw = format!(
            "{{\"type\":\"service_account\",\"project_id\":\"proj\",\
             \"client_email\":\"svc@example.com\",\"token_uri\":\"https://oauth2.googleapis.com/token\",\
             \"private_key\":[\"{sentinel}\"]}}"
        );
        let sa_path = write_vertex_sa_file("malformed", &raw);
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let err = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect_err("SA JSON with a non-string private_key must not resolve");
        assert!(
            err.message.contains("private_key"),
            "names the field: {}",
            err.message
        );
        assert!(
            !err.message.contains(sentinel),
            "secret material must never echo: {}",
            err.message
        );
    }

    #[test]
    fn resolve_provider_vertexai_unknown_credential_type_is_not_configured() {
        let _vertex_env_guard = lock_vertex_env();
        let mut value: serde_json::Value =
            serde_json::from_str(&vertex_sa_fixture("https://oauth2.googleapis.com/token"))
                .expect("fixture parses");
        value["type"] = serde_json::json!("weird_type");
        let sa_path = write_vertex_sa_file("unknown-type", &value.to_string());
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let err = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect_err("unknown credential type must not resolve");
        assert!(
            err.message.contains("unknown credential type"),
            "names the unsupported type: {}",
            err.message
        );
        assert!(
            err.message.contains("weird_type"),
            "names the type value: {}",
            err.message
        );
    }

    #[test]
    fn resolve_provider_google_projects_base_with_sa_resolves_vertex() {
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "google-projects",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        // google id + projects/-shaped base + SA source -> Vertex
        // mode; project/location parse from the explicit base and
        // win over the SA project_id.
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "completions",
                "base_url": "https://eu-aiplatform.googleapis.com/v1beta1/projects/base-proj/locations/eu-west-1/publishers/google/models/gemini-x"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect("google projects/ base with SA resolves to Vertex");
        assert!(cfg.vertex && !cfg.google && !cfg.anthropic);
        assert_eq!(cfg.vertex_project, "base-proj", "base-URL project wins");
        assert_eq!(cfg.vertex_location, "eu-west-1", "base-URL location wins");
        assert!(resolve_provider(&snap, &selected("gemini", "gemini-x")).is_ok());
    }

    #[test]
    fn resolve_provider_vertex_claude_model_resolves_anthropic_vertex() {
        // Go google.go `LanguageModel`: a model containing
        // "claude"/"anthropic" on a Vertex provider delegates to
        // the Anthropic publisher client (T2 route).
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "claude-route",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vertexai", "claude-sonnet-4-5"))
            .expect("vertexai claude model resolves anthropic-vertex");
        assert!(cfg.vertex && cfg.vertex_anthropic && cfg.anthropic && !cfg.google && !cfg.bedrock);
        assert_eq!(cfg.vertex_project, "sa-proj");
        assert_eq!(
            cfg.base_url, "https://us-central1-aiplatform.googleapis.com/",
            "no explicit base -> Go vertexBaseURL(location)"
        );
        assert!(resolve_provider(&snap, &selected("vertexai", "claude-sonnet-4-5")).is_ok());
    }

    #[test]
    fn resolve_provider_vertexai_claude_and_gemini_models_route_by_publisher() {
        // Same snapshot, two selected models: gemini stays
        // google-vertex (T1), claude routes anthropic-vertex (T2).
        // The Go predicate is a pure substring check on the model
        // id (wire type and provider_options.api are ignored), so
        // the claude row carries a `completions` wire type here and
        // must still route anthropic.
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "publisher-split",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "vertexai": {"id": "vertexai", "type": "completions",
                "models": [
                    {"id": "gemini-x", "type": "completions"},
                    {"id": "claude-sonnet-4-5", "type": "completions"}
                ]}
        }));
        let gemini_cfg = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
            .expect("gemini model resolves google-vertex");
        assert!(gemini_cfg.vertex && !gemini_cfg.vertex_anthropic && !gemini_cfg.anthropic);
        assert!(!gemini_cfg.google);
        let claude_cfg = resolve_provider_config(&snap, &selected("vertexai", "claude-sonnet-4-5"))
            .expect("claude model resolves anthropic-vertex");
        assert!(claude_cfg.vertex && claude_cfg.vertex_anthropic && claude_cfg.anthropic);
        // An explicit provider_options.api does not override the
        // publisher predicate (Go has no api check on this route).
        let mut sel = selected("vertexai", "claude-sonnet-4-5");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel)
            .expect("claude model with api override still routes anthropic-vertex");
        assert!(cfg.vertex_anthropic);
    }

    #[test]
    fn resolve_provider_google_projects_base_claude_model_resolves_anthropic_vertex() {
        // Google id + projects/ base + SA source: Go's google
        // LanguageModel delegates claude models to the Anthropic
        // publisher regardless of backend; with the projects/
        // base the project/location are known, so the supervisor
        // routes anthropic-vertex here too.
        let _vertex_env_guard = lock_vertex_env();
        let sa_path = write_vertex_sa_file(
            "google-claude-route",
            &vertex_sa_fixture("https://oauth2.googleapis.com/token"),
        );
        set_vertex_sa_env(&sa_path);
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "completions",
                "base_url": "https://eu-aiplatform.googleapis.com/v1beta1/projects/base-proj/locations/eu-west-1/publishers/google/models/gemini-x"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "claude-sonnet-4-5"))
            .expect("google projects/ claude model resolves anthropic-vertex");
        assert!(cfg.vertex && cfg.vertex_anthropic && cfg.anthropic && !cfg.google);
        assert_eq!(cfg.vertex_project, "base-proj");
        assert_eq!(cfg.vertex_location, "eu-west-1");
        assert!(resolve_provider(&snap, &selected("gemini", "claude-sonnet-4-5")).is_ok());
    }

    #[test]
    fn resolve_provider_gemini_claude_model_without_vertex_base_stays_ai_studio() {
        // Divergent-to-Go pin: a gemini (AI Studio) entry with NO
        // projects/ base keeps the T1 AI Studio client even for a
        // claude-named model. Go's google provider would delegate
        // it to an anthropic client with empty vertex
        // project/location (a degenerate catalog shape the Go
        // loader never produces); the supervisor does not port
        // that path.
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "completions", "api_key": "g-key"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "claude-sonnet-4-5"))
            .expect("AI Studio gemini entry still resolves");
        assert!(cfg.google && !cfg.vertex && !cfg.vertex_anthropic && !cfg.anthropic);
        assert_eq!(cfg.base_url, GOOGLE_DEFAULT_BASE_URL);
    }

    #[test]
    fn resolve_provider_google_oauth_only_is_not_configured_but_key_resolves() {
        // Vertex deferral: oauth present with no api_key is
        // not-configured, even for the google kind.
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "oauth": {"access_token": "tok"}}
        }));
        let err = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect_err("google oauth-only entry is deferred");
        assert_eq!(err, ProviderError::provider_not_configured_for("gemini"));

        // OAuth present alongside an api_key resolves through the
        // key against the AI Studio default base.
        unsafe { std::env::set_var("CRUSH_SUP_TEST_GOOGLE_KEY", "google-key") }
        let snap = snapshot(serde_json::json!({
            "gemini": {"type": "google", "oauth": {"access_token": "tok"},
                       "api_key": "$CRUSH_SUP_TEST_GOOGLE_KEY"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect("google oauth + api_key template resolves via the key");
        assert!(cfg.google);
        assert_eq!(cfg.api_key, "google-key");
        assert_eq!(cfg.base_url, GOOGLE_DEFAULT_BASE_URL);
        unsafe { std::env::remove_var("CRUSH_SUP_TEST_GOOGLE_KEY") }
    }

    #[test]
    fn resolve_provider_openai_compat_custom_base_wins() {
        let snap = snapshot(serde_json::json!({
            "local": {"type": "openai", "api_key": "k", "base_url": "http://localhost:9/v1"}
        }));
        let cfg =
            resolve_provider_config(&snap, &selected("local", "m")).expect("custom base resolves");
        assert!(!cfg.anthropic);
        assert_eq!(cfg.base_url, "http://localhost:9/v1");

        // Missing type defaults to openai-compat (Go ProviderConfig.Type
        // default), still honoring an explicit base_url.
        let snap = snapshot(serde_json::json!({
            "local": {"api_key": "k", "base_url": "http://localhost:9/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("local", "m"))
            .expect("typeless entry resolves as openai-compat");
        assert!(!cfg.anthropic);
        assert_eq!(cfg.base_url, "http://localhost:9/v1");
    }

    #[test]
    fn resolve_provider_missing_entry_and_empty_provider_are_not_configured() {
        let snap = snapshot(serde_json::json!({}));
        let err = resolve_provider_config(&snap, &selected("ghost", "m"))
            .expect_err("missing provider entry must fail");
        assert_eq!(err, ProviderError::provider_not_configured_for("ghost"));
        let err = resolve_provider_config(&snap, &selected("", "m"))
            .expect_err("empty selected provider must fail");
        assert_eq!(err, ProviderError::provider_not_configured());
        match resolve_provider(&snap, &selected("ghost", "m")) {
            Ok(_) => panic!("public fn must fail for a missing entry"),
            Err(err) => {
                assert_eq!(err, ProviderError::provider_not_configured_for("ghost"))
            }
        }
    }

    #[test]
    fn resolve_provider_disabled_entry_is_not_configured() {
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "k", "disable": true}
        }));
        let err = resolve_provider_config(&snap, &selected("openai", "gpt-x"))
            .expect_err("disabled provider must fail");
        assert_eq!(err, ProviderError::provider_not_configured_for("openai"));
    }

    #[test]
    fn resolve_provider_missing_env_var_yields_empty_key_but_still_constructs() {
        // Pinned choice: an unresolved $VAR expands to "" and resolution
        // succeeds; the server then answers 401 through the normal
        // provider error path.
        unsafe { std::env::remove_var("CRUSH_SUP_TEST_MISSING_9F3KEY") }
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "$CRUSH_SUP_TEST_MISSING_9F3KEY"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-x"))
            .expect("missing env var still constructs");
        assert_eq!(cfg.api_key, "", "unresolved var expands to empty");
        assert!(resolve_provider(&snap, &selected("openai", "gpt-x")).is_ok());
    }

    #[test]
    fn resolve_provider_oauth_only_entry_is_not_configured() {
        // Generic oauth-only entries defer (no token refresh in
        // the supervisor). The copilot id is covered separately
        // (its oauth access token IS the serving bearer; see
        // the copilot resolution tests below).
        let snap = snapshot(serde_json::json!({
            "my-oauth": {"type": "openai", "oauth": {"access_token": "tok"}}
        }));
        let err = resolve_provider_config(&snap, &selected("my-oauth", "gpt-x"))
            .expect_err("oauth-only entry is deferred");
        assert_eq!(err, ProviderError::provider_not_configured_for("my-oauth"));

        // An oauth entry that also carries an api_key template resolves
        // through the key (the raw template is non-empty).
        unsafe { std::env::set_var("CRUSH_SUP_TEST_OAUTH_KEY", "oauth-key") }
        let snap = snapshot(serde_json::json!({
            "my-oauth": {"type": "openai", "oauth": {"access_token": "tok"},
                        "api_key": "$CRUSH_SUP_TEST_OAUTH_KEY"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("my-oauth", "gpt-x"))
            .expect("oauth + api_key template resolves via the key");
        assert_eq!(cfg.api_key, "oauth-key");
        unsafe { std::env::remove_var("CRUSH_SUP_TEST_OAUTH_KEY") }
    }

    #[test]
    fn resolve_provider_hyper_fail_fast_unsupported() {
        // Hyper: unsupported, fails fast by name.
        let snap = snapshot(serde_json::json!({
            "hyper": {"id": "hyper", "type": "completions", "api_key": "k"}
        }));
        let err = resolve_provider_config(&snap, &selected("hyper", "m"))
            .expect_err("hyper id must not resolve");
        assert_eq!(err.title, "Provider not configured");
        assert!(
            err.message.contains("hyper"),
            "error names the provider: {}",
            err.message
        );
        assert!(
            err.message.contains("unsupported"),
            "error names unsupported: {}",
            err.message
        );
        assert!(resolve_provider(&snap, &selected("hyper", "m")).is_err());
    }

    #[test]
    fn resolve_provider_copilot_api_key_resolves_chat_at_default_base() {
        // Go serving uses the snapshot api_key directly as the
        // Bearer token (the GitHub→Copilot exchange happens at
        // store/refresh time, minting into api_key); with no
        // snapshot base_url the catwalk copilot endpoint applies.
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions", "api_key": "copilot-tok"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "gpt-x"))
            .expect("copilot + api_key resolves");
        assert!(!cfg.anthropic && !cfg.google && !cfg.azure && !cfg.bedrock);
        assert!(!cfg.responses, "completions wire pins chat");
        assert_eq!(cfg.base_url, "https://api.githubcopilot.com");
        assert_eq!(cfg.api_key, "copilot-tok");
        assert!(cfg.copilot, "copilot id marks the copilot kind");
        // Go stamps `copilot.Headers()` only when an OAuth token
        // is present (`load.go` copilot case requires
        // `OAuthToken != nil`; an api-key-only entry is never
        // stamped), so this api-key-only entry carries NO
        // default headers.
        assert!(
            cfg.extra_headers.is_empty(),
            "api-key-only copilot entry gets no stamped defaults: {:?}",
            cfg.extra_headers
        );
        assert!(resolve_provider(&snap, &selected("copilot", "gpt-x")).is_ok());
    }

    #[test]
    fn resolve_provider_copilot_oauth_stamps_defaults_over_snapshot_headers() {
        // With an oauth token present, Go `SetupGitHubCopilot`
        // (`maps.Copy(c.ExtraHeaders, copilot.Headers())`,
        // `config.go:212`) stamps the defaults OVER same-key
        // snapshot values (exact-key in Go; case-insensitive
        // here so no duplicate header rides). Snapshot-only
        // keys still ride; non-string values are skipped.
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions", "api_key": "k",
                        "oauth": {"access_token": "minted", "refresh_token": "gh"},
                        "extra_headers": {"user-agent": "crush-test/1.0",
                                          "X-Custom": "yes", "X-Skip": 7}}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "gpt-x"))
            .expect("copilot resolves");
        assert_eq!(
            cfg.extra_headers,
            vec![
                (
                    "User-Agent".to_string(),
                    "GitHubCopilotChat/0.32.4".to_string()
                ),
                ("Editor-Version".to_string(), "vscode/1.105.1".to_string()),
                (
                    "Editor-Plugin-Version".to_string(),
                    "copilot-chat/0.32.4".to_string()
                ),
                (
                    "Copilot-Integration-Id".to_string(),
                    "vscode-chat".to_string()
                ),
                ("X-Custom".to_string(), "yes".to_string()),
            ],
            "defaults win same-key; snapshot-only keys ride; non-strings skipped"
        );
    }

    #[test]
    fn resolve_provider_copilot_api_key_only_keeps_snapshot_headers_unstamped() {
        // No oauth token: no Go stamping — the snapshot
        // extra_headers ride verbatim (string values only) with
        // no copilot defaults merged in.
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions", "api_key": "k",
                        "extra_headers": {"user-agent": "crush-test/1.0",
                                          "X-Custom": "yes", "X-Skip": 7}}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "gpt-x"))
            .expect("copilot resolves");
        // (serde_json Map iteration order: sorted keys.)
        assert_eq!(
            cfg.extra_headers,
            vec![
                ("X-Custom".to_string(), "yes".to_string()),
                ("user-agent".to_string(), "crush-test/1.0".to_string()),
            ]
        );
    }

    #[test]
    fn resolve_provider_copilot_messages_wire_uses_anthropic_client() {
        // Go `buildProvider` copilot case: a `messages` wire
        // type serves via the Anthropic Messages API at the
        // endpoint root (the copilot case trims `/v1` and
        // builds Anthropic, `coordinator_build.go:253-256`).
        // An explicit `provider_options.api` wins over the wire.
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions", "api_key": "k",
                        "models": [{"id": "claude-x", "type": "messages"}]}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "claude-x"))
            .expect("messages model resolves");
        assert!(cfg.anthropic, "messages wire selects the Anthropic client");
        assert!(cfg.copilot, "still the copilot kind (headers ride)");
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://api.githubcopilot.com");

        let mut sel = selected("copilot", "claude-x");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("explicit chat resolves");
        assert!(!cfg.anthropic, "explicit api=chat beats messages wire");
        assert!(!cfg.responses);
    }

    #[test]
    fn oauth_token_is_expired_matches_go_is_expired() {
        // Go `oauth.Token.IsExpired`: buffer =
        // max(expires_in/10, 30s); expired iff
        // now >= expires_at - buffer. `expires_at` missing/0
        // (Go `SetExpiresAt` marks unusable expiry as 0) reads
        // expired.
        let tok = |expires_at: i64, expires_in: i64| serde_json::json!({"expires_at": expires_at, "expires_in": expires_in});
        let now = 1_000_000;
        assert!(oauth_token_is_expired(&tok(0, 0), now));
        assert!(oauth_token_is_expired(&tok(now - 1, 3600), now));
        // Inside the proactive buffer (360s for expires_in=3600).
        assert!(oauth_token_is_expired(&tok(now + 300, 3600), now));
        assert!(!oauth_token_is_expired(&tok(now + 400, 3600), now));
        // Short-lived tokens floor the buffer at 30s.
        assert!(oauth_token_is_expired(&tok(now + 20, 60), now));
        assert!(!oauth_token_is_expired(&tok(now + 40, 60), now));
        // Missing fields read as 0/0: expired.
        assert!(oauth_token_is_expired(&serde_json::json!({}), now));
    }

    #[test]
    fn resolve_provider_copilot_entry_id_under_custom_key_resolves() {
        let snap = snapshot(serde_json::json!({
            "my-copilot": {"id": "copilot", "type": "completions", "api_key": "k",
                          "base_url": "https://example.invalid/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("my-copilot", "gpt-x"))
            .expect("entry id copilot resolves under a custom key");
        assert_eq!(cfg.base_url, "https://example.invalid/v1");
        assert_eq!(cfg.api_key, "k");
    }

    #[test]
    fn resolve_provider_copilot_wire_and_explicit_api_choose_responses() {
        // Per-model wire (models[].type) rows win over the entry
        // type; an explicit provider_options.api wins over the
        // wire (the openai-kind selection copilot reuses).
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions", "api_key": "k",
                        "models": [{"id": "resp-model", "type": "responses"},
                                   {"id": "chat-model", "type": "completions"}]}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "resp-model"))
            .expect("responses model row resolves");
        assert!(cfg.responses, "models[].type=responses selects Responses");
        let cfg = resolve_provider_config(&snap, &selected("copilot", "chat-model"))
            .expect("completions model row resolves");
        assert!(!cfg.responses, "models[].type=completions pins chat");

        let mut sel = selected("copilot", "resp-model");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("explicit chat resolves");
        assert!(!cfg.responses, "explicit api=chat beats responses wire");

        let mut sel = selected("copilot", "chat-model");
        sel["provider_options"] = serde_json::json!({"api": "responses"});
        let cfg = resolve_provider_config(&snap, &sel).expect("explicit responses resolves");
        assert!(
            cfg.responses,
            "explicit api=responses beats completions wire"
        );
    }

    #[test]
    fn resolve_provider_copilot_missing_creds_is_not_configured_naming_copilot() {
        for entry in [
            serde_json::json!({"id": "copilot", "type": "completions"}),
            serde_json::json!({"id": "copilot", "type": "completions", "api_key": ""}),
            // A refresh-only oauth entry carries the GitHub token,
            // never a usable serving bearer (Go mints it into
            // api_key at store/refresh time via item 1).
            serde_json::json!({"id": "copilot", "type": "completions",
                              "oauth": {"refresh_token": "gh-tok"}}),
        ] {
            let snap = snapshot(serde_json::json!({"copilot": entry}));
            let err = resolve_provider_config(&snap, &selected("copilot", "gpt-x"))
                .expect_err("copilot without a usable credential must not resolve");
            assert_eq!(err, ProviderError::provider_not_configured_for("copilot"));
            assert!(resolve_provider(&snap, &selected("copilot", "gpt-x")).is_err());
        }
    }

    #[test]
    fn resolve_provider_copilot_oauth_access_token_is_the_serving_bearer() {
        // Go store semantics: oauth.access_token is the minted
        // Copilot token (mirrored into api_key by applyToken);
        // an oauth-only snapshot still serves with it.
        let snap = snapshot(serde_json::json!({
            "copilot": {"id": "copilot", "type": "completions",
                        "oauth": {"access_token": "minted-tok", "refresh_token": "gh-tok"}}
        }));
        let cfg = resolve_provider_config(&snap, &selected("copilot", "gpt-x"))
            .expect("oauth access token resolves as the bearer");
        assert_eq!(cfg.api_key, "minted-tok");
    }

    #[test]
    fn resolve_provider_minimax_ids_use_anthropic_bearer_auth() {
        // Go buildAnthropicProvider: minimax/minimax-china rows
        // ride Authorization: Bearer, not x-api-key.
        for id in ["minimax", "minimax-china"] {
            let snap = snapshot(serde_json::json!({
                id: {"id": id, "type": "messages", "api_key": "k"}
            }));
            let cfg = resolve_provider_config(&snap, &selected(id, "MiniMax-M2"))
                .expect("minimax row resolves");
            assert!(cfg.anthropic, "{id} must pick the Anthropic client");
            assert_eq!(
                cfg.anthropic_auth,
                AnthropicAuthStyle::Bearer,
                "{id} bearer"
            );
            assert!(resolve_provider(&snap, &selected(id, "MiniMax-M2")).is_ok());
        }
        // Non-minimax anthropic rows keep the x-api-key default.
        let snap = snapshot(serde_json::json!({
            "anthropic": {"id": "anthropic", "type": "messages", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("anthropic", "claude-x"))
            .expect("anthropic row resolves");
        assert_eq!(cfg.anthropic_auth, AnthropicAuthStyle::XApiKey);
    }

    #[test]
    fn resolve_provider_per_model_wire_type_routes_mixed_gateway() {
        // Mixed-model gateway fixture: the entry type is
        // completions, but each model's own models[].type row
        // routes it (Go EffectiveType parity for the opencode
        // gateways and custom ids).
        let snap = snapshot(serde_json::json!({
            "opencode-zen": {
                "id": "opencode-zen", "type": "completions", "api_key": "k",
                "base_url": "https://opencode.ai/zen/v1",
                "models": [
                    {"id": "claude-x", "type": "messages"},
                    {"id": "gpt-5", "type": "responses"},
                    {"id": "llama-x", "type": "completions"},
                    {"id": "bare-x"}
                ]
            }
        }));
        // messages model -> Anthropic client.
        let cfg = resolve_provider_config(&snap, &selected("opencode-zen", "claude-x"))
            .expect("messages model resolves");
        assert!(
            cfg.anthropic && !cfg.responses,
            "messages model takes Anthropic"
        );
        assert_eq!(cfg.base_url, "https://opencode.ai/zen/v1");
        assert!(resolve_provider(&snap, &selected("opencode-zen", "claude-x")).is_ok());
        // responses model -> Responses client.
        let cfg = resolve_provider_config(&snap, &selected("opencode-zen", "gpt-5"))
            .expect("responses model resolves");
        assert!(
            cfg.responses && !cfg.anthropic,
            "responses model takes Responses"
        );
        assert_eq!(cfg.base_url, "https://opencode.ai/zen/v1");
        assert!(resolve_provider(&snap, &selected("opencode-zen", "gpt-5")).is_ok());
        // completions model -> Chat client.
        let cfg = resolve_provider_config(&snap, &selected("opencode-zen", "llama-x"))
            .expect("completions model resolves");
        assert!(
            !cfg.anthropic && !cfg.responses,
            "completions model takes Chat"
        );
        assert_eq!(cfg.base_url, "https://opencode.ai/zen/v1");
        // A typeless model row and an unlisted model both fall
        // back to the entry type (completions -> Chat here).
        for model in ["bare-x", "unlisted-x"] {
            let cfg = resolve_provider_config(&snap, &selected("opencode-zen", model))
                .expect("fallback model resolves");
            assert!(
                !cfg.anthropic && !cfg.responses,
                "{model} falls back to the entry completions type"
            );
        }

        // The same per-model routing applies under a custom id.
        let snap = snapshot(serde_json::json!({
            "custom-gw": {
                "id": "custom-gw", "type": "completions", "api_key": "k",
                "base_url": "http://localhost:9/v1",
                "models": [{"id": "m1", "type": "messages"}]
            }
        }));
        let cfg = resolve_provider_config(&snap, &selected("custom-gw", "m1"))
            .expect("custom per-model messages row resolves");
        assert!(cfg.anthropic, "custom messages model takes Anthropic");
    }

    #[test]
    fn resolve_provider_unknown_kind_needs_explicit_base_and_names_provider() {
        let snap = snapshot(serde_json::json!({
            "custom": {"type": "azure-custom", "api_key": "k"}
        }));
        let err = resolve_provider_config(&snap, &selected("custom", "m"))
            .expect_err("unknown kind without base_url must fail");
        assert_eq!(err.title, "Provider not configured");
        assert!(
            err.message.contains("custom"),
            "error names the provider: {}",
            err.message
        );

        let snap = snapshot(serde_json::json!({
            "custom": {"type": "azure-custom", "api_key": "k",
                       "base_url": "http://localhost:9/v2"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("custom", "m"))
            .expect("unknown kind with base_url resolves as openai-compat");
        assert!(!cfg.anthropic);
        assert_eq!(cfg.base_url, "http://localhost:9/v2");
    }

    #[test]
    fn resolve_provider_max_tokens_comes_from_selected_when_positive() {
        let snap = snapshot(serde_json::json!({
            "anth": {"type": "anthropic", "api_key": "k"}
        }));
        let mut sel = selected("anth", "claude-x");
        sel["max_tokens"] = serde_json::json!(4096);
        let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
        assert_eq!(cfg.max_tokens, 4096);

        for bad in [0, -12] {
            sel["max_tokens"] = serde_json::json!(bad);
            let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
            assert_eq!(
                cfg.max_tokens, 8192,
                "non-positive {bad} falls back to 8192"
            );
        }
    }

    #[test]
    fn resolve_provider_rejects_invalid_base_urls_without_resolving() {
        // Userinfo (credential retargeting), non-http(s) schemes,
        // and control characters are clean non-retryable errors at
        // resolution time — before any request could be sent.
        for bad in [
            "http://user:pass@localhost:9/v1",
            "http://user@localhost:9/v1",
            "ftp://localhost:9/v1",
            "ws://localhost:9/v1",
            "http://local\thost:9/v1",
        ] {
            let snap = snapshot(serde_json::json!({
                "p": {"type": "openai", "api_key": "k", "base_url": bad}
            }));
            let err = resolve_provider_config(&snap, &selected("p", "m"))
                .expect_err("invalid base_url must fail resolution");
            assert!(
                !err.transport_retryable,
                "invalid base_url {bad:?} must not retry"
            );
            assert!(
                err.message.contains("base_url"),
                "message must name the field: {}",
                err.message
            );
            assert!(
                !err.message.contains("pass"),
                "userinfo must not be echoed: {}",
                err.message
            );
            assert!(resolve_provider(&snap, &selected("p", "m")).is_err());
        }
    }

    #[test]
    fn resolve_provider_carries_the_snapshot_request_timeout() {
        // Unset resolves to the 120s Go default.
        let snap = snapshot(serde_json::json!({
            "p": {"type": "openai", "api_key": "k", "base_url": "http://localhost:9/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("p", "m")).expect("resolves");
        assert_eq!(cfg.request_timeout, Some(Duration::from_secs(120)));

        // options.request_timeout overrides; zero disables.
        let snap = serde_json::json!({
            "providers": {
                "p": {"type": "openai", "api_key": "k",
                      "base_url": "http://localhost:9/v1"}
            },
            "options": {"request_timeout": 300}
        });
        let cfg = resolve_provider_config(&snap, &selected("p", "m")).expect("resolves");
        assert_eq!(cfg.request_timeout, Some(Duration::from_secs(300)));

        let snap = serde_json::json!({
            "providers": {
                "p": {"type": "openai", "api_key": "k",
                      "base_url": "http://localhost:9/v1"}
            },
            "options": {"request_timeout": 0}
        });
        let cfg = resolve_provider_config(&snap, &selected("p", "m")).expect("resolves");
        assert_eq!(cfg.request_timeout, None, "zero disables the watchdog");
    }

    #[test]
    fn expand_env_expands_dollar_vars_and_never_runs_commands() {
        unsafe {
            std::env::set_var("CRUSH_SUP_TEST_EXPAND", "expanded");
            std::env::remove_var("CRUSH_SUP_TEST_EXPAND_MISSING");
        }
        assert_eq!(expand_env("$CRUSH_SUP_TEST_EXPAND"), "expanded");
        assert_eq!(expand_env("${CRUSH_SUP_TEST_EXPAND}"), "expanded");
        assert_eq!(
            expand_env("pre-${CRUSH_SUP_TEST_EXPAND}-post"),
            "pre-expanded-post"
        );
        assert_eq!(
            expand_env("pre-$CRUSH_SUP_TEST_EXPAND-post"),
            "pre-expanded-post"
        );
        assert_eq!(expand_env("$CRUSH_SUP_TEST_EXPAND_MISSING"), "");
        assert_eq!(expand_env("${CRUSH_SUP_TEST_EXPAND_MISSING}"), "");
        assert_eq!(expand_env("plain literal"), "plain literal");
        // Command substitution is never executed (security): the
        // template passes through verbatim instead of running.
        assert_eq!(expand_env("$(echo hacked)"), "$(echo hacked)");
        assert_eq!(expand_env("$"), "$");
        assert_eq!(
            expand_env("${CRUSH_SUP_TEST_EXPAND"),
            "${CRUSH_SUP_TEST_EXPAND"
        );
        assert_eq!(expand_env("${}"), "${}");
        unsafe { std::env::remove_var("CRUSH_SUP_TEST_EXPAND") }
    }

    #[test]
    fn responses_selection_port_and_provider_options_override() {
        // Go `IsResponsesModel` port: list hits (incl. gpt-4o,
        // which the old prefix heuristic missed) -> Responses.
        for model in [
            "gpt-5",
            "gpt-5-mini",
            "o1",
            "o3",
            "o4-mini",
            "gpt-4o",
            "gpt-4o-mini",
        ] {
            assert!(is_responses_model(model), "{model} must select Responses");
        }
        // `o1-mini` is not in Go's list (only `o1` and its dated
        // variant are) and matches no generation pattern.
        for model in ["o1-mini", "gpt-3.5", "claude-x", "gemini-x", ""] {
            assert!(!is_responses_model(model), "{model} must select Chat");
        }
        // selected.provider_options.api wins over the port.
        let sel = serde_json::json!({"model": "gpt-5", "provider_options": {"api": "chat"}});
        assert!(!use_responses_api(&sel, "gpt-5"));
        let sel = serde_json::json!({"model": "gpt-4o", "provider_options": {"api": "responses"}});
        assert!(use_responses_api(&sel, "gpt-4o"));
        // Unknown api values fall back to the port.
        let sel = serde_json::json!({"model": "gpt-5", "provider_options": {"api": "bogus"}});
        assert!(use_responses_api(&sel, "gpt-5"));
    }

    #[test]
    fn responses_model_port_list_hits() {
        // Exact-list arm (Go `slices.Contains(responsesModelIDs, id)`
        // on the raw id): dated variants and reasoning-list ids
        // transcribed verbatim from `responses_options.go`.
        for model in [
            "gpt-4o",
            "gpt-4.1-mini-2025-04-14",
            "chatgpt-4o-latest",
            "gpt-3.5-turbo",
            "gpt-4.1",
            "gpt-5-chat-latest",
            "o1",
            "o3-mini-2025-01-31",
            "o4-mini-2025-04-16",
            "codex-mini-latest",
            "gpt-oss-120b",
            "gpt-5.4-codex",
        ] {
            assert!(is_responses_model(model), "{model} must select Responses");
        }
        // The port carries every Go id: 26 base + 43 reasoning.
        assert_eq!(RESPONSES_MODEL_IDS.len(), 69);
    }

    #[test]
    fn responses_model_port_regex_arm_and_case_semantics() {
        // Generation-pattern arm: unanchored `gpt-(?:[4-9]|[1-9]\d)`
        // on the lowercased id (Go `responsesGenerationPattern`).
        for model in [
            "gpt-5",
            "x-gpt-9z",
            "GPT-10",
            "gpt-10",
            "my-gpt-5x",
            "x-gpt-4y",
            // List arm is case-sensitive (raw id), so `GPT-4O`
            // misses the list — but the regex arm lowercases and
            // `gpt-4` matches as a substring: still Responses.
            "GPT-4O",
        ] {
            assert!(is_responses_model(model), "{model} must select Responses");
        }
        // Neither arm: bare `gpt-3.5` is not a list id (its
        // `-turbo` variants are) and `3` is outside `[4-9]` with
        // no second digit for `[1-9]\d`.
        for model in ["gpt-3.5", "gpt-3", "gpt-", "claude-x", "gemini-x", ""] {
            assert!(!is_responses_model(model), "{model} must select Chat");
        }
        // Case-sensitive list arm pinned both ways: list-only ids
        // in upper case miss every arm (`o1` has no `gpt-`
        // substring; `gpt-3.5-turbo` uppercased lowercases to a
        // non-matching generation).
        for model in ["O1", "GPT-3.5-TURBO", "Codex-Mini-Latest"] {
            assert!(
                !is_responses_model(model),
                "{model} must miss the case-sensitive list arm"
            );
        }
    }

    #[test]
    fn responses_openai_wire_type_pins_selection() {
        // Wire present and not `responses` pins Chat, even for a
        // Responses-class model id (Go `WithResponsesAPIFunc`
        // wiring in `coordinator_build.go`).
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "chat", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-5"))
            .expect("openai chat-wire entry resolves");
        assert!(!cfg.responses, "wire=chat pins Chat over gpt-5");

        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "completions", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-4o"))
            .expect("openai completions-wire entry resolves");
        assert!(!cfg.responses, "wire=completions pins Chat over gpt-4o");

        // The per-model `models[].type` row is the effective wire
        // type (Go `EffectiveType`): it pins Chat the same way.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "api_key": "k",
                       "models": [{"id": "gpt-5", "type": "chat"}]}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-5"))
            .expect("openai per-model chat-wire entry resolves");
        assert!(!cfg.responses, "per-model wire=chat pins Chat over gpt-5");

        // Wire `responses` pins Responses regardless of the id.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "responses", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "claude-x"))
            .expect("openai responses-wire entry resolves");
        assert!(cfg.responses, "wire=responses pins Responses over claude-x");

        // Wire absent: the full `IsResponsesModel` port decides.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-4o"))
            .expect("openai wire-absent entry resolves");
        assert!(
            cfg.responses,
            "wire absent: gpt-4o selects Responses via port"
        );
        let cfg = resolve_provider_config(&snap, &selected("openai", "claude-x"))
            .expect("openai wire-absent entry resolves");
        assert!(!cfg.responses, "wire absent: claude-x selects Chat");

        // Explicit `provider_options.api` still wins both ways.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "chat", "api_key": "k"}
        }));
        let mut sel = selected("openai", "gpt-5");
        sel["provider_options"] = serde_json::json!({"api": "responses"});
        let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
        assert!(cfg.responses, "api=responses wins over wire=chat");

        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "responses", "api_key": "k"}
        }));
        let mut sel = selected("openai", "claude-x");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
        assert!(!cfg.responses, "api=chat wins over wire=responses");
    }

    #[test]
    fn responses_azure_ignores_wire_type() {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        // Go azure wiring sets no wire-type responses func
        // (`coordinator_build.go` azure build): the azure kind
        // consults only the explicit api choice and the
        // `IsResponsesModel` port — a `responses` wire type with
        // a non-matching id still selects Chat.
        let snap = snapshot(serde_json::json!({
            "azure": {"id": "azure", "type": "responses", "api_key": "k",
                      "base_url": "myres.openai.azure.com"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("azure", "claude-x"))
            .expect("azure responses-wire entry resolves");
        assert!(cfg.azure && !cfg.responses, "azure ignores wire=responses");

        // A `chat` wire type does not pin Chat either: the port
        // decides, and `gpt-4o` is a list hit.
        let snap = snapshot(serde_json::json!({
            "azure": {"id": "azure", "type": "chat", "api_key": "k",
                      "base_url": "myres.openai.azure.com"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("azure", "gpt-4o"))
            .expect("azure chat-wire entry resolves");
        assert!(
            cfg.azure && cfg.responses,
            "azure gpt-4o selects Responses via port"
        );
    }

    #[test]
    fn resolve_provider_openai_kind_selects_responses_for_gpt5() {
        // Wire absent (no entry `type`): the `IsResponsesModel`
        // port decides the openai kind's Responses selection.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-5"))
            .expect("openai entry resolves");
        assert!(cfg.responses, "gpt-5 on openai kind selects Responses");
        assert!(!cfg.azure);
        assert!(resolve_provider(&snap, &selected("openai", "gpt-5")).is_ok());

        let cfg = resolve_provider_config(&snap, &selected("openai", "claude-x"))
            .expect("openai entry resolves");
        assert!(!cfg.responses, "claude-x stays on Chat");

        // provider_options.api override rides through resolution.
        let mut sel = selected("openai", "gpt-5");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("resolves");
        assert!(!cfg.responses, "provider_options.api=chat wins over gpt-5");
    }

    #[test]
    fn resolve_provider_azure_kind_normalizes_base_and_marks_variant() {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        // Bare resource host -> Go parseAzureURL canonical base
        // https://{resource}.openai.azure.com/openai/v1 (the
        // deployment rides as the body's model only) with NO
        // api-version query while the env var is unset.
        let snap = snapshot(serde_json::json!({
            "az": {"type": "azure", "api_key": "k", "base_url": "myres.openai.azure.com"}
        }));
        // `gpt-3.5` is neither a list id nor a generation-pattern
        // hit, so the port keeps this fixture on the chat path.
        let cfg = resolve_provider_config(&snap, &selected("az", "gpt-3.5"))
            .expect("azure bare-host entry resolves");
        assert!(cfg.azure);
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert!(
            cfg.query.is_empty(),
            "azure chat carries no api-version without the env var: {:?}",
            cfg.query
        );
        assert!(resolve_provider(&snap, &selected("az", "gpt-3.5")).is_ok());

        // A full deployment URL canonicalizes the same way (the
        // path's deployment segment is dropped; the selected
        // model is the deployment in the body).
        let snap = snapshot(serde_json::json!({
            "az": {"type": "azure", "api_key": "k",
                   "base_url": "https://myres.openai.azure.com/openai/deployments/dep1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("az", "gpt-4o-mini"))
            .expect("azure deployment entry resolves");
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert_eq!(cfg.model, "gpt-4o-mini");

        // Azure without any base_url cannot name a resource:
        // not-configured naming the provider.
        let snap = snapshot(serde_json::json!({
            "az": {"type": "azure", "api_key": "k"}
        }));
        let err = resolve_provider_config(&snap, &selected("az", "gpt-4o-mini"))
            .expect_err("azure without base_url must fail");
        assert_eq!(err, ProviderError::provider_not_configured_for("az"));
    }

    #[test]
    fn resolve_provider_azure_chat_api_version_comes_from_env_only() {
        let _azure_env_guard = lock_azure_env();
        let snap = snapshot(serde_json::json!({
            "az": {"type": "azure", "api_key": "k", "base_url": "myres.openai.azure.com"}
        }));
        // Env set at resolution -> api-version=<value> on chat
        // (`gpt-3.5` misses the port, so this stays a chat row).
        unsafe { std::env::set_var("AZURE_OPENAI_API_VERSION", "2024-10-21") }
        let cfg = resolve_provider_config(&snap, &selected("az", "gpt-3.5"))
            .expect("azure chat entry resolves");
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert_eq!(
            cfg.query,
            vec![("api-version".to_string(), "2024-10-21".to_string())]
        );
        // The Responses composition is unchanged by the env var:
        // canonical base, no api-version query.
        let cfg = resolve_provider_config(&snap, &selected("az", "gpt-5"))
            .expect("azure responses entry resolves");
        assert!(cfg.azure && cfg.responses);
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert!(
            cfg.query.is_empty(),
            "azure Responses carries no api-version query: {:?}",
            cfg.query
        );
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
    }

    /// Serializes the tests that read/mutate the
    /// `AZURE_OPENAI_API_VERSION` process environment so their
    /// env windows cannot interleave.
    static AZURE_ENV_LOCK: Mutex<()> = Mutex::new(());

    fn lock_azure_env() -> std::sync::MutexGuard<'static, ()> {
        AZURE_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Serializes the tests that mutate the shared AWS_* process
    /// environment (the kind-matrix bedrock row, the region
    /// precedence test, and the credential-chain tests) so
    /// their env windows cannot interleave. The lock itself
    /// lives in `bedrock_provider` so that module's chain
    /// tests serialize on the same mutex.
    ///
    /// Also points the shared-file env vars at nonexistent
    /// temp paths and clears the profile-selection envs:
    /// region/credential resolution reads the shared files
    /// now, so a developer `~/.aws` must never leak into
    /// these tests (HOME itself is left alone here; the
    /// chain tests additionally point it at a temp dir via
    /// `aws_isolated_home`).
    fn lock_bedrock_env() -> std::sync::MutexGuard<'static, ()> {
        let guard = crate::bedrock_provider::lock_aws_env_for_tests();
        let dir =
            std::env::temp_dir().join(format!("crush-sup-bedrock-none-{}", std::process::id()));
        unsafe {
            std::env::set_var("AWS_CONFIG_FILE", dir.join("config"));
            std::env::set_var("AWS_SHARED_CREDENTIALS_FILE", dir.join("credentials"));
            std::env::remove_var("AWS_PROFILE");
            std::env::remove_var("AWS_DEFAULT_PROFILE");
            std::env::remove_var("AWS_ACCESS_KEY");
            std::env::remove_var("AWS_SECRET_KEY");
            std::env::remove_var("AWS_SESSION_TOKEN");
            // Remote legs are covered end-to-end in
            // `bedrock_provider` tests; here they must never
            // dial a developer's container/IMDS endpoints.
            std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
            std::env::remove_var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
            std::env::remove_var("AWS_CONTAINER_CREDENTIALS_FULL_URI");
        }
        guard
    }

    /// Serializes the tests that read/mutate the Vertex credential
    /// environment (`GOOGLE_APPLICATION_CREDENTIALS`,
    /// `VERTEXAI_PROJECT`, `VERTEXAI_LOCATION`,
    /// `GOOGLE_CLOUD_LOCATION`) so their env windows cannot
    /// interleave. The isolated starting point points
    /// `GOOGLE_APPLICATION_CREDENTIALS` at a nonexistent temp file:
    /// Go's `FindDefaultCredentials` errors on an unreadable env
    /// file without falling through to the well-known file, so no
    /// developer ADC file can leak into these tests (and `HOME` is
    /// never mutated). Tests needing credentials overwrite the var
    /// with a fixture path while holding the guard.
    static VERTEX_ENV_LOCK: Mutex<()> = Mutex::new(());

    fn lock_vertex_env() -> std::sync::MutexGuard<'static, ()> {
        let guard = VERTEX_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let missing = std::env::temp_dir().join(format!(
            "crush-sup-vertex-missing-sa-{}",
            std::process::id()
        ));
        unsafe {
            std::env::set_var("GOOGLE_APPLICATION_CREDENTIALS", &missing);
            std::env::remove_var("VERTEXAI_PROJECT");
            std::env::remove_var("VERTEXAI_LOCATION");
            std::env::remove_var("GOOGLE_CLOUD_LOCATION");
        }
        guard
    }

    #[test]
    fn resolve_provider_bedrock_region_precedence_and_default_base() {
        let _bedrock_env_guard = lock_bedrock_env();
        // One sequential test owns the AWS_* env mutations:
        // region precedence is base host > AWS_REGION >
        // AWS_DEFAULT_REGION > us-east-1, and a bearer token in
        // the environment satisfies the credentials gate.
        let aws_vars = [
            "AWS_BEARER_TOKEN_BEDROCK",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
        ];
        for name in aws_vars {
            unsafe { std::env::remove_var(name) }
        }
        unsafe { std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-1") }

        // Region from the base-URL host wins over the env.
        unsafe { std::env::set_var("AWS_REGION", "ap-ne-1") }
        let snap = snapshot(serde_json::json!({
            "bd": {"type": "bedrock",
                   "base_url": "https://bedrock-runtime.eu-west-1.amazonaws.com"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("bedrock entry resolves");
        assert!(cfg.bedrock);
        assert_eq!(cfg.bedrock_region, "eu-west-1");
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.eu-west-1.amazonaws.com"
        );
        assert!(resolve_provider(&snap, &selected("bd", "claude-x")).is_ok());

        // No explicit base: AWS_REGION names the default host.
        let snap = snapshot(serde_json::json!({
            "bd": {"type": "bedrock"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("bedrock entry resolves");
        assert_eq!(cfg.bedrock_region, "ap-ne-1");
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.ap-ne-1.amazonaws.com"
        );

        // AWS_DEFAULT_REGION is the next fallback.
        unsafe {
            std::env::remove_var("AWS_REGION");
            std::env::set_var("AWS_DEFAULT_REGION", "sa-east-1");
        }
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("bedrock entry resolves");
        assert_eq!(cfg.bedrock_region, "sa-east-1");

        // Neither env var: us-east-1.
        unsafe { std::env::remove_var("AWS_DEFAULT_REGION") }
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("bedrock entry resolves");
        assert_eq!(cfg.bedrock_region, "us-east-1");
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.us-east-1.amazonaws.com"
        );

        for name in aws_vars {
            unsafe { std::env::remove_var(name) }
        }
    }

    #[test]
    fn resolve_provider_bedrock_europe_defaults_to_eu_west_1_without_base() {
        let _bedrock_env_guard = lock_bedrock_env();
        // No-base case: the bedrock-europe id defaults to
        // eu-west-1 (no region env set), naming the default host.
        unsafe {
            std::env::remove_var("AWS_REGION");
            std::env::remove_var("AWS_DEFAULT_REGION");
            std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-1");
        }
        let snap = snapshot(serde_json::json!({
            "bedrock-europe": {"id": "bedrock-europe", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bedrock-europe", "claude-x"))
            .expect("bedrock-europe entry resolves");
        assert!(cfg.bedrock);
        assert_eq!(cfg.bedrock_region, "eu-west-1");
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.eu-west-1.amazonaws.com"
        );

        // A base-host region still wins over the id default.
        let snap = snapshot(serde_json::json!({
            "bedrock-europe": {"id": "bedrock-europe", "type": "completions",
                               "base_url": "https://bedrock-runtime.us-west-2.amazonaws.com"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bedrock-europe", "claude-x"))
            .expect("bedrock-europe entry resolves");
        assert_eq!(cfg.bedrock_region, "us-west-2");
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.us-west-2.amazonaws.com"
        );
        unsafe { std::env::remove_var("AWS_BEARER_TOKEN_BEDROCK") }
    }

    /// RAII isolation for `aws_isolated_home`: restores every
    /// saved env var and removes the temp dir on drop.
    struct AwsIsolatedHome {
        dir: std::path::PathBuf,
        saved: Vec<(&'static str, Option<String>)>,
    }

    /// Every env var `aws_isolated_home` saves and clears.
    const AWS_ISOLATED_VARS: [&str; 13] = [
        "HOME",
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_BEARER_TOKEN_BEDROCK",
        "AWS_ACCESS_KEY_ID",
        "AWS_ACCESS_KEY",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SECRET_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
    ];

    impl Drop for AwsIsolatedHome {
        fn drop(&mut self) {
            unsafe {
                for (name, value) in &self.saved {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// Points `HOME` and the AWS shared-file env vars at a fresh
    /// temp dir (and clears every AWS credential/region/profile
    /// env var) so resolution can never read a developer
    /// `~/.aws`. The returned guard restores the environment
    /// and removes the temp dir on drop; callers write
    /// `config` / `credentials` fixtures into `guard.dir`.
    /// Callers hold [`lock_bedrock_env`].
    fn aws_isolated_home(tag: &str) -> AwsIsolatedHome {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-bedrock-{}-{tag}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp aws home");
        let saved = AWS_ISOLATED_VARS
            .iter()
            .map(|name| (*name, std::env::var(name).ok()))
            .collect::<Vec<_>>();
        let config = dir.join("config");
        let credentials = dir.join("credentials");
        unsafe {
            std::env::set_var("HOME", &dir);
            std::env::set_var("AWS_CONFIG_FILE", &config);
            std::env::set_var("AWS_SHARED_CREDENTIALS_FILE", &credentials);
            for name in AWS_ISOLATED_VARS {
                if !matches!(
                    name,
                    "HOME" | "AWS_CONFIG_FILE" | "AWS_SHARED_CREDENTIALS_FILE"
                ) {
                    std::env::remove_var(name);
                }
            }
        }
        AwsIsolatedHome { dir, saved }
    }

    #[test]
    fn resolve_provider_bedrock_snapshot_api_key_satisfies_credentials() {
        let _bedrock_env_guard = lock_bedrock_env();
        // A snapshot `api_key` is the bearer (Go
        // `buildBedrockProvider` passes the resolved apiKey to
        // `WithAPIKey`, `provider_bedrock.go:33-34`, and
        // `resolveBedrockAuth` bearer-wins it, `bedrock.go:63`),
        // even with no AWS environment credentials at all.
        let _home = aws_isolated_home("snapshot-bearer");
        let snap = snapshot(serde_json::json!({
            "bd": {"type": "bedrock", "api_key": "snap-token"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("snapshot bearer resolves bedrock");
        assert!(cfg.bedrock);
        assert_eq!(
            cfg.bedrock_credentials,
            Some(BedrockCredentials::Bearer("snap-token".to_string()))
        );
        assert!(resolve_provider(&snap, &selected("bd", "claude-x")).is_ok());
    }

    #[test]
    fn resolve_provider_bedrock_profile_credentials_and_region() {
        let _bedrock_env_guard = lock_bedrock_env();
        // Shared-file profile (Go `awsconfig.LoadDefaultConfig`
        // chain): credentials from the credentials file, region
        // from the config file's profile section.
        let home = aws_isolated_home("profile");
        std::fs::write(
            home.dir.join("config"),
            "[profile dev]\nregion = eu-central-1\n",
        )
        .expect("write config fixture");
        std::fs::write(
            home.dir.join("credentials"),
            "[dev]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = profile-secret\n",
        )
        .expect("write credentials fixture");
        unsafe { std::env::set_var("AWS_PROFILE", "dev") }
        let snap = snapshot(serde_json::json!({
            "bd": {"type": "bedrock"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bd", "claude-x"))
            .expect("profile credentials resolve bedrock");
        assert_eq!(cfg.bedrock_region, "eu-central-1");
        assert_eq!(
            cfg.bedrock_credentials,
            Some(BedrockCredentials::SigV4(
                crate::bedrock_provider::SigV4Credentials {
                    access_key_id: "AKIDPROFILE".to_string(),
                    secret_access_key: "profile-secret".to_string(),
                    session_token: None,
                }
            ))
        );
        assert_eq!(
            cfg.base_url,
            "https://bedrock-runtime.eu-central-1.amazonaws.com"
        );
        assert!(resolve_provider(&snap, &selected("bd", "claude-x")).is_ok());
        unsafe { std::env::remove_var("AWS_PROFILE") }
    }

    #[test]
    fn resolve_provider_bedrock_europe_option_beats_region_env() {
        let _bedrock_env_guard = lock_bedrock_env();
        // Go passes `WithBedrock("eu-west-1")` as the option
        // region for bedrock-europe (`provider_bedrock.go:42-43`)
        // and `resolveBedrockRegion` checks the option before
        // `AWS_REGION` (`bedrock.go:97`): eu-west-1 wins.
        let _home = aws_isolated_home("europe-option");
        unsafe {
            std::env::set_var("AWS_REGION", "ap-ne-1");
            std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-1");
        }
        let snap = snapshot(serde_json::json!({
            "bedrock-europe": {"id": "bedrock-europe", "type": "completions"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("bedrock-europe", "claude-x"))
            .expect("bedrock-europe resolves");
        assert_eq!(cfg.bedrock_region, "eu-west-1");
        unsafe {
            std::env::remove_var("AWS_REGION");
            std::env::remove_var("AWS_BEARER_TOKEN_BEDROCK");
        }
    }

    #[test]
    fn resolve_provider_kind_matrix_covers_every_kind() {
        let _azure_env_guard = lock_azure_env();
        let _vertex_env_guard = lock_vertex_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        // Real snapshot fixtures: the provider ID selects the client
        // first (Go `buildProvider` dispatch order); `type` carries
        // the catwalk v3 wire type and must not misroute known ids.
        //
        // anthropic + messages -> Anthropic client, default base.
        let snap = snapshot(serde_json::json!({
            "anthropic": {"id": "anthropic", "type": "messages", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("anthropic", "claude-x"))
            .expect("anthropic row resolves");
        assert!(cfg.anthropic && !cfg.google && !cfg.azure && !cfg.bedrock && !cfg.responses);
        assert_eq!(cfg.base_url, "https://api.anthropic.com");
        assert!(resolve_provider(&snap, &selected("anthropic", "claude-x")).is_ok());

        // gemini + completions -> Google client (API key), AI Studio
        // default base; the completions wire type must not misroute.
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "completions", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect("gemini row resolves");
        assert!(cfg.google && !cfg.anthropic && !cfg.azure && !cfg.bedrock && !cfg.responses);
        assert_eq!(cfg.base_url, GOOGLE_DEFAULT_BASE_URL);
        assert!(resolve_provider(&snap, &selected("gemini", "gemini-x")).is_ok());

        // Contradictory id+type: the ID wins (Go parity).
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "anthropic", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect("contradictory gemini row resolves");
        assert!(
            cfg.google && !cfg.anthropic,
            "gemini id beats anthropic type"
        );

        // gemini oauth-only (no projects/ base) -> not-configured.
        let snap = snapshot(serde_json::json!({
            "gemini": {"id": "gemini", "type": "completions", "oauth": {"access_token": "tok"}}
        }));
        let err = resolve_provider_config(&snap, &selected("gemini", "gemini-x"))
            .expect_err("gemini oauth-only row must not resolve");
        assert_eq!(err, ProviderError::provider_not_configured_for("gemini"));

        // vertexai -> Vertex mode: without service-account
        // credentials (env-isolated by lock_vertex_env above) it
        // fails fast as not-configured naming the credential gap,
        // with or without a Vertex-shaped base. The SA-present
        // positive resolution is pinned by
        // `resolve_provider_vertexai_resolves_with_sa_env_file`.
        for entry in [
            serde_json::json!({"id": "vertexai", "type": "completions", "api_key": "k"}),
            serde_json::json!({
                "id": "vertexai", "type": "completions", "api_key": "k",
                "base_url": "https://us-central1-aiplatform.googleapis.com/v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x"
            }),
        ] {
            let snap = snapshot(serde_json::json!({"vertexai": entry}));
            let err = resolve_provider_config(&snap, &selected("vertexai", "gemini-x"))
                .expect_err("vertexai without SA credentials must not resolve");
            assert_eq!(err.title, "Provider not configured");
            assert!(
                err.message.contains("vertexai"),
                "names the provider: {}",
                err.message
            );
            assert!(
                err.message.contains("GOOGLE_APPLICATION_CREDENTIALS"),
                "names the credential gap: {}",
                err.message
            );
        }

        // azure + completions -> Azure OpenAI chat variant for a chat
        // model: Go canonical /openai/v1 base (deployment-as-model
        // in the body only) and no api-version query (env unset
        // under the azure env lock; the env case is pinned by
        // resolve_provider_azure_chat_api_version_comes_from_env_only).
        let snap = snapshot(serde_json::json!({
            "azure": {"id": "azure", "type": "completions", "api_key": "k",
                      "base_url": "myres.openai.azure.com"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("azure", "gpt-3.5"))
            .expect("azure chat row resolves");
        assert!(cfg.azure && !cfg.responses && !cfg.anthropic && !cfg.google && !cfg.bedrock);
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert!(
            cfg.query.is_empty(),
            "azure chat carries no api-version without the env var: {:?}",
            cfg.query
        );
        assert!(resolve_provider(&snap, &selected("azure", "gpt-3.5")).is_ok());

        // azure + Responses selection -> Go parseAzureURL canonical
        // base (`/openai/v1` on the resource host) with NO api-version
        // query; the Responses client appends `/responses` exactly
        // once downstream.
        let cfg = resolve_provider_config(&snap, &selected("azure", "gpt-5"))
            .expect("azure responses row resolves");
        assert!(cfg.azure && cfg.responses);
        assert_eq!(cfg.base_url, "https://myres.openai.azure.com/openai/v1");
        assert!(
            cfg.query.is_empty(),
            "azure Responses carries no api-version query: {:?}",
            cfg.query
        );
        assert!(resolve_provider(&snap, &selected("azure", "gpt-5")).is_ok());

        // openai + responses -> Responses client (wire type pins the
        // selection even for a chat-named model).
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "responses", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-4o-mini"))
            .expect("openai responses row resolves");
        assert!(cfg.responses && !cfg.azure && !cfg.anthropic);
        assert_eq!(cfg.base_url, OPENAI_DEFAULT_BASE_URL);
        assert!(resolve_provider(&snap, &selected("openai", "gpt-4o-mini")).is_ok());

        // openai legacy type is a present non-`responses` wire
        // value: it pins Chat for any id (dedicated tests pin the
        // override matrix and the wire-absent port fallback).
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-4o-mini"))
            .expect("openai chat row resolves");
        assert!(!cfg.anthropic && !cfg.google && !cfg.azure && !cfg.bedrock && !cfg.responses);
        assert_eq!(cfg.base_url, OPENAI_DEFAULT_BASE_URL);
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-5"))
            .expect("openai legacy row resolves");
        assert!(!cfg.responses, "present legacy wire pins Chat over gpt-5");

        // bedrock + completions -> Bedrock client (env-only
        // credentials; the default base names the us-east-1 host with
        // no region env), and bedrock-europe by id.
        {
            let _bedrock_env_guard = lock_bedrock_env();
            unsafe {
                std::env::remove_var("AWS_REGION");
                std::env::remove_var("AWS_DEFAULT_REGION");
                std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-1");
            }
            let snap = snapshot(serde_json::json!({
                "bedrock": {"id": "bedrock", "type": "completions"}
            }));
            let cfg = resolve_provider_config(&snap, &selected("bedrock", "claude-x"))
                .expect("bedrock row resolves");
            assert!(cfg.bedrock && !cfg.anthropic && !cfg.google && !cfg.azure && !cfg.responses);
            assert_eq!(cfg.bedrock_region, "us-east-1");
            assert_eq!(
                cfg.base_url,
                "https://bedrock-runtime.us-east-1.amazonaws.com"
            );
            assert!(resolve_provider(&snap, &selected("bedrock", "claude-x")).is_ok());

            let snap = snapshot(serde_json::json!({
                "bedrock-europe": {"id": "bedrock-europe", "type": "completions",
                                   "base_url": "https://bedrock-runtime.eu-west-1.amazonaws.com"}
            }));
            let cfg = resolve_provider_config(&snap, &selected("bedrock-europe", "claude-x"))
                .expect("bedrock-europe row resolves");
            assert!(cfg.bedrock);
            assert_eq!(cfg.bedrock_region, "eu-west-1");
            unsafe { std::env::remove_var("AWS_BEARER_TOKEN_BEDROCK") }
        }

        // openrouter + completions -> OpenAI-compat chat with the
        // OpenRouter default base; even a gpt-5 model stays on chat
        // completions (gateways never select Responses).
        let snap = snapshot(serde_json::json!({
            "openrouter": {"id": "openrouter", "type": "completions", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openrouter", "gpt-5"))
            .expect("openrouter row resolves");
        assert!(!cfg.anthropic && !cfg.google && !cfg.azure && !cfg.bedrock && !cfg.responses);
        assert_eq!(cfg.base_url, "https://openrouter.ai/api/v1");
        assert!(resolve_provider(&snap, &selected("openrouter", "gpt-5")).is_ok());

        // vercel + completions -> OpenAI-compat chat with the Vercel
        // default base.
        let snap = snapshot(serde_json::json!({
            "vercel": {"id": "vercel", "type": "completions", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vercel", "gpt-5"))
            .expect("vercel row resolves");
        assert!(!cfg.anthropic && !cfg.google && !cfg.azure && !cfg.bedrock && !cfg.responses);
        assert_eq!(cfg.base_url, "https://ai-gateway.vercel.sh/v1");
        assert!(resolve_provider(&snap, &selected("vercel", "gpt-5")).is_ok());

        // Legacy client names in `type` under unknown ids keep
        // working as aliases (hand-written snapshots).
        let snap = snapshot(serde_json::json!({
            "legacy-g": {"type": "google", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("legacy-g", "gemini-x"))
            .expect("legacy google alias resolves");
        assert!(cfg.google);
        assert_eq!(cfg.base_url, GOOGLE_DEFAULT_BASE_URL);

        // Wire-type fallback for unknown ids: messages -> Anthropic,
        // responses -> Responses (compat base, Bearer downstream),
        // completions -> OpenAI-compat chat.
        let snap = snapshot(serde_json::json!({
            "custom-a": {"type": "messages", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("custom-a", "claude-x"))
            .expect("wire messages row resolves");
        assert!(cfg.anthropic && !cfg.responses);
        assert_eq!(cfg.base_url, ANTHROPIC_DEFAULT_BASE_URL.to_string());

        let snap = snapshot(serde_json::json!({
            "custom-r": {"type": "responses", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("custom-r", "gpt-4o-mini"))
            .expect("wire responses row resolves");
        assert!(cfg.responses && !cfg.azure && !cfg.anthropic);
        assert_eq!(cfg.base_url, OPENAI_DEFAULT_BASE_URL);

        let snap = snapshot(serde_json::json!({
            "custom-c": {"type": "completions", "api_key": "k",
                         "base_url": "http://localhost:9/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("custom-c", "m"))
            .expect("wire completions row resolves");
        assert!(!cfg.responses && !cfg.anthropic && !cfg.azure);
        assert_eq!(cfg.base_url, "http://localhost:9/v1");

        // Unknown-id completions without a base_url must NOT
        // silently route to the OpenAI default base (M1): the
        // OpenAI default serves only the openai kind and
        // responses-wire cases, so this fails fast by name.
        let snap = snapshot(serde_json::json!({
            "custom-c2": {"type": "completions", "api_key": "k"}
        }));
        let err = resolve_provider_config(&snap, &selected("custom-c2", "gpt-5"))
            .expect_err("wire completions without a base must not resolve");
        assert_eq!(err, ProviderError::provider_not_configured_for("custom-c2"));

        // unknown id with no base_url -> not-configured naming it.
        let snap = snapshot(serde_json::json!({
            "mystery": {"type": "mystery-kind", "api_key": "k"}
        }));
        let err = resolve_provider_config(&snap, &selected("mystery", "m"))
            .expect_err("unknown id without a base must not resolve");
        assert_eq!(err, ProviderError::provider_not_configured_for("mystery"));
    }

    #[test]
    fn resolve_provider_openrouter_vercel_defaults_by_id_or_type() {
        // By provider id alone (no type): the id defaults apply.
        let snap = snapshot(serde_json::json!({
            "openrouter": {"api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openrouter", "anthropic/claude-x"))
            .expect("id-only openrouter resolves");
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://openrouter.ai/api/v1");

        let snap = snapshot(serde_json::json!({
            "vercel": {"api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vercel", "anthropic/claude-x"))
            .expect("id-only vercel resolves");
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://ai-gateway.vercel.sh/v1");

        // By type under a custom id (legacy snapshots carry the
        // gateway name in `type`): the same defaults apply.
        let snap = snapshot(serde_json::json!({
            "my-or": {"type": "openrouter", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("my-or", "gpt-5"))
            .expect("type-carried openrouter resolves");
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://openrouter.ai/api/v1");

        let snap = snapshot(serde_json::json!({
            "my-vc": {"type": "vercel", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("my-vc", "gpt-5"))
            .expect("type-carried vercel resolves");
        assert!(!cfg.responses);
        assert_eq!(cfg.base_url, "https://ai-gateway.vercel.sh/v1");

        // An explicit base_url wins over every default.
        let snap = snapshot(serde_json::json!({
            "openrouter": {"type": "openrouter", "api_key": "k",
                           "base_url": "http://localhost:9/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openrouter", "gpt-5"))
            .expect("explicit openrouter base resolves");
        assert_eq!(cfg.base_url, "http://localhost:9/v1");

        let snap = snapshot(serde_json::json!({
            "vercel": {"api_key": "k", "base_url": "http://localhost:9/v1"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("vercel", "gpt-5"))
            .expect("explicit vercel base resolves");
        assert_eq!(cfg.base_url, "http://localhost:9/v1");
        assert!(!cfg.responses, "vercel by id stays on chat completions");
    }

    #[test]
    fn resolve_provider_responses_selection_override_matrix() {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        // provider_options.api wins over the prefix heuristic in
        // both directions, at resolution time.
        let snap = snapshot(serde_json::json!({
            "openai": {"type": "openai", "api_key": "k"}
        }));
        let mut sel = selected("openai", "gpt-4o-mini");
        sel["provider_options"] = serde_json::json!({"api": "responses"});
        let cfg = resolve_provider_config(&snap, &sel).expect("openai entry resolves");
        assert!(cfg.responses, "api=responses wins over a chat model id");

        let mut sel = selected("openai", "gpt-5");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("openai entry resolves");
        assert!(!cfg.responses, "api=chat wins over the gpt-5 heuristic");

        // The responses wire type under the openai id selects
        // Responses even for a chat-named model, but an explicit
        // provider_options.api=chat still wins over the wire type.
        let snap = snapshot(serde_json::json!({
            "openai": {"id": "openai", "type": "responses", "api_key": "k"}
        }));
        let cfg = resolve_provider_config(&snap, &selected("openai", "gpt-4o-mini"))
            .expect("openai wire-responses entry resolves");
        assert!(cfg.responses, "wire responses pins Responses");
        let mut sel = selected("openai", "gpt-4o-mini");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("openai entry resolves");
        assert!(!cfg.responses, "api=chat wins over the responses wire type");

        // The azure kind follows the same selection.
        let snap = snapshot(serde_json::json!({
            "az": {"type": "azure", "api_key": "k", "base_url": "myres.openai.azure.com"}
        }));
        let cfg =
            resolve_provider_config(&snap, &selected("az", "gpt-5")).expect("azure entry resolves");
        assert!(cfg.azure && cfg.responses, "azure gpt-5 selects Responses");

        let mut sel = selected("az", "gpt-5");
        sel["provider_options"] = serde_json::json!({"api": "chat"});
        let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
        assert!(
            cfg.azure && !cfg.responses,
            "azure api=chat wins over gpt-5"
        );

        let mut sel = selected("az", "gpt-4o-mini");
        sel["provider_options"] = serde_json::json!({"api": "responses"});
        let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
        assert!(
            cfg.azure && cfg.responses,
            "azure api=responses wins over chat id"
        );
    }
}
