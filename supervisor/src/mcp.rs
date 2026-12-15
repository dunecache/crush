//! MCP stdio client and per-workspace session lifecycle.
//!
//! Port of the stdio subset of Go's `internal/agent/tools/mcp`
//! (`init.go`, `lifecycle.go`, `tools.go`, `resources.go`,
//! `prompts.go`, `process_unix.go`):
//!
//! - Servers spawn per workspace from the snapshot `mcp` map
//!   (`command`/`args`/`env`, Go `config.MCPConfig` tags) in their
//!   own process group (`Setpgid`, Go `configureStdioProcess`), so
//!   teardown can kill the whole group and grandchildren cannot be
//!   orphaned with PPID 1. Cancellation/shutdown closes stdin, then
//!   escalates SIGTERM -> SIGKILL to the group within the caller's
//!   timeout (process-group patterns from the P3 shell core).
//! - The JSON-RPC lifecycle is the legacy `initialize` handshake.
//!   Protocol/capabilities mirror the Go SDK client as Crush
//!   configures it (`mcp.NewClient` with Implementation
//!   crush/Crush/version and no sampling/elicitation handlers):
//!   the SDK first probes `server/discover` at 2026-07-28 and falls
//!   back to `initialize` at 2025-11-25 for legacy servers; this
//!   client implements that fallback path directly (the discover
//!   path is a documented deferral). Capabilities therefore
//!   advertise the SDK default `{"roots":{"listChanged":true}}`,
//!   followed by the `notifications/initialized` notification.
//! - Requests correlate by id over newline-delimited JSON; server
//!   notifications are forwarded to subscribers, server requests
//!   answer `ping` and `-32601` otherwise, and server stderr is
//!   passed through to supervisor logs (eprintln, like the rest of
//!   the supervisor) and retained in a bounded tail for diagnostics.
//! - Session states mirror Go `ClientInfo.State` semantics under
//!   the brief's names: Connecting (Go starting), Ready (connected),
//!   Failed (error), Disabled. Init waits are bounded by
//!   [`INIT_WAIT_BUDGET`] (Go `InitWaitBudget`, 10s), anchored at
//!   arming time so sequential waiters share one deadline.
//! - The streamable HTTP transport (Go `MCPHttp`) is implemented
//!   over the same session core (see [`McpTransport`]): POSTs with
//!   session-id capture/echo, protocol-version header, JSON or SSE
//!   responses feeding the shared incoming dispatch, a standalone
//!   GET stream for server-initiated messages, and a best-effort
//!   DELETE on teardown. The legacy SSE transport (`type:"sse"`,
//!   Go `MCPSSE`) is implemented on the same trait: a hanging GET
//!   whose first `endpoint` event names the POST target (relative
//!   values resolve against the configured URL), `message` events
//!   feed the shared incoming dispatch, POSTs expect 202, and
//!   teardown cancels the GET stream (no DELETE — the legacy
//!   protocol has none).
//! - Tools/list filtering (enabled/disabled lists) and
//!   `toolResultFromCall` media folding mirror Go (`tools.go`).
//! - Channels (Go `channel.go`): a server that both declares the
//!   `claude/channel` experimental capability and is opted in
//!   (`channel_enabled`) may push `notifications/claude/channel`
//!   events. The reader intercepts them (never forwarding to the
//!   generic notification stream), buffers them while negotiation
//!   is undecided behind a per-session gate, validates and renders
//!   them fail-closed (size caps, meta key/value rules, XML
//!   escaping with the trusted server name as `source`), and hands
//!   them to the supervisor's channel router over a bounded
//!   must-deliver queue (drops counted, never blocking the
//!   reader). Only the supervisor's server-side
//!   injection path can turn a push into a session turn; nothing
//!   on the client wire can.
//! - OAuth (HTTP/SSE, Go `internal/oauth/mcp` + the go-sdk
//!   `AuthorizationCodeHandler`): protected-resource metadata and
//!   authorization-server discovery from the `WWW-Authenticate`
//!   challenge / well-known URL candidates, dynamic client
//!   registration (or a pre-registered `oauth_client_id`/`secret`),
//!   PKCE (S256) authorization-code flow against a loopback
//!   callback receiver (single-flight, fixed `oauth_callback_port`
//!   or ephemeral), and token persistence to the snapshot
//!   `mcp.<name>.oauth_token` through the manager's saver (the
//!   registry store in production). Background connects never
//!   discover or open a browser (Go `ErrInteractiveAuthRequired`):
//!   they park in `NeedsAuth` until the user-triggered auth flight
//!   (`POST .../mcp/auth`, browser suppressed server-side exactly
//!   as Go's `BeginAuth`) records the URL for `auth-url` and waits
//!   for the callback. Expired tokens refresh silently (persisted
//!   only when the access token changes); a 401 refreshes/authorizes
//!   once and a second 401 parks `NeedsAuth` — never a retry storm.
//!   Non-OAuth HTTP configs authenticate via config `headers`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::Digest;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast, mpsc, oneshot, watch};

use crate::config_sync::ConfigSnapshot;
use crate::supervisor::CancellationToken;

#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt as _, BufReader};
#[cfg(unix)]
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Bounded queue between request writers and the single stdout
/// writer task. Cancellation while queued or mid-write tears the
/// transport down (see `request`), so framing is never left
/// half-written into a live pipe.
pub const WRITER_QUEUE_CAPACITY: usize = 64;

/// Bounded queue between transports (stdio reader, HTTP POST/GET
/// tasks) and the session-core dispatcher (Go SDK `incoming`
/// channel, buffered 10; this queue is deeper so a burst of SSE
/// frames cannot stall a POST stream behind one server-request
/// reply).
pub const INCOMING_QUEUE_CAPACITY: usize = 64;

/// Bounds the wait for response headers on handshake-class HTTP
/// POSTs only (`initialize` and `ping` — the methods the session
/// layer already bounds with `mcpTimeout`). All other methods are
/// token-bound only, like stdio calls: a slow JSON tool call whose
/// server delays response headers must not be cut here, and Go's
/// default HTTP client has no such bound either. Overridable per
/// manager via [`McpManager::set_http_handshake_timeout`] (test
/// seam, mirroring `set_init_budget`).
pub const HTTP_POST_TIMEOUT: Duration = Duration::from_secs(30);

/// First protocol version without a standalone GET SSE stream
/// (Go SDK `sessionUpdated` skip, `streamable.go:2143-2148`):
/// date-based version strings compare lexicographically.
pub const STANDALONE_SSE_REMOVED_VERSION: &str = "2026-07-28";

/// True when the standalone GET SSE stream exists for a negotiated
/// protocol version (removed at [`STANDALONE_SSE_REMOVED_VERSION`]).
fn standalone_sse_supported(negotiated_version: &str) -> bool {
    negotiated_version < STANDALONE_SSE_REMOVED_VERSION
}

/// TCP connect timeout for HTTP transports (`oauth_exchange`
/// builder pattern: explicit client timeouts).
pub const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Bound on one interactive OAuth authorization flight (the wait
/// for the AS redirect on the loopback callback listener). Go binds
/// the wait to the caller's context (the connect/request context);
/// the supervisor's auth endpoint has no such deadline, so the
/// flight carries this named bound instead — tests shrink it via
/// [`McpManager::set_oauth_flight_timeout`].
pub const OAUTH_FLIGHT_TIMEOUT: Duration = Duration::from_secs(120);

/// Persists a minted/refreshed MCP OAuth token (Go handler
/// `onTokenRefresh` saver): production writes snapshot
/// `mcp.<name>.oauth_token` through the registry store and
/// publishes the config change; tests install a spy.
pub type McpOAuthSaver = Arc<dyn Fn(&str, McpOAuthToken) + Send + Sync>;
/// Removes a stored MCP OAuth token known to be invalid (Go
/// `clearOAuthToken`): production removes the snapshot field.
pub type McpOAuthClearer = Arc<dyn Fn(&str) + Send + Sync>;

/// Bounds the best-effort session-termination DELETE on teardown
/// (Go SDK `closeDeleteTimeout`, 5s): a peer that accepts the
/// connection but never answers must not hold teardown open.
pub const HTTP_DELETE_TIMEOUT: Duration = Duration::from_secs(5);

/// Protocol version sent in `initialize`: the Go SDK (v1.8.0)
/// legacy-fallback version, used after its 2026-07-28
/// `server/discover` probe fails (see module docs).
pub const PROTOCOL_VERSION: &str = "2025-11-25";

/// Protocol versions accepted in the server's initialize result
/// (Go SDK `supportedProtocolVersions`, newest first).
pub const SUPPORTED_PROTOCOL_VERSIONS: [&str; 5] = [
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

/// How long a turn/tool call waits for MCP initialization before
/// proceeding (Go `InitWaitBudget`).
pub const INIT_WAIT_BUDGET: Duration = Duration::from_secs(10);

/// Default per-server handshake/request timeout when `timeout` is
/// unset or non-positive (Go `mcpTimeout` without OAuth).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// JSON-RPC error code for unknown methods (Go SDK
/// `CodeMethodNotFound`).
pub const CODE_METHOD_NOT_FOUND: i64 = -32601;

/// Bounded stderr tail retained per session for diagnostics.
pub const STDERR_TAIL_CAPACITY: usize = 50;

/// Reserved server name for the Docker MCP gateway (Go
/// `config.DockerMCPName`).
pub const DOCKER_MCP_NAME: &str = "docker";

/// JSON-RPC notification method channel servers push events on
/// (Go `channelNotificationMethod`).
pub const CHANNEL_NOTIFICATION_METHOD: &str = "notifications/claude/channel";

/// Experimental capability key a server declares to become a
/// channel (Go `channelCapability`).
pub const CHANNEL_CAPABILITY: &str = "claude/channel";

/// Cap on one channel payload body; oversized payloads are
/// rejected outright, never truncated (Go
/// `maxChannelContentBytes`). Payloads are untrusted,
/// server-initiated input landing in model context.
pub const MAX_CHANNEL_CONTENT_BYTES: usize = 64 * 1024;

/// Cap on meta entries per channel payload; extras drop (Go
/// `maxChannelMetaEntries`).
pub const MAX_CHANNEL_META_ENTRIES: usize = 32;

/// Cap on one meta attribute value; longer values drop the entry
/// (Go `maxChannelMetaValueBytes`).
pub const MAX_CHANNEL_META_VALUE_BYTES: usize = 1024;

/// Bound on notifications buffered behind an undecided channel
/// gate (negotiation window). Go's buffer is unbounded; this
/// hardening cap drops beyond it so a hostile server cannot grow
/// memory before the handshake resolves.
pub const CHANNEL_GATE_BUFFER_CAP: usize = 256;

/// Capacity of the bounded must-deliver push queue between the
/// transport reader and the supervisor's channel router (Go
/// `PublishMustDeliver` parity: bounded buffer + drop counting;
/// Go blocks up to 50ms for space, this queue drops immediately
/// via `try_send` and counts the drop — see
/// [`McpManager::channel_dropped_count`]).
pub const CHANNEL_QUEUE_CAPACITY: usize = 256;

/// Client name advertised in `initialize` (Go `mcp.Implementation`).
pub const CLIENT_NAME: &str = "crush";
/// Client title advertised in `initialize`.
pub const CLIENT_TITLE: &str = "Crush";

/// Lifecycle state of one MCP server session, mirroring Go
/// `ClientInfo.State` (starting/connected/error/disabled).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum McpState {
    /// Server is disabled in config; never spawned.
    Disabled,
    /// Handshake in flight (Go `StateStarting`).
    Connecting,
    /// Handshake complete; calls may proceed (Go `StateConnected`).
    Ready,
    /// Spawn/handshake/transport failure (Go `StateError`).
    Failed,
    /// OAuth HTTP server awaiting user authentication (Go
    /// `StateNeedsAuth`). The OAuth flow is deferred (Task 3 on
    /// top of the streamable HTTP transport); oauth servers land
    /// here instead of Failed so the pending-auth management
    /// surface can list them, with the reason named in the error.
    NeedsAuth,
    /// Manager shut this session down.
    Closed,
}

impl McpState {
    /// Go `State.String()` spelling.
    pub fn as_str(&self) -> &'static str {
        match self {
            McpState::Disabled => "disabled",
            McpState::Connecting => "starting",
            McpState::Ready => "connected",
            McpState::Failed => "error",
            McpState::NeedsAuth => "needs auth",
            McpState::Closed => "closed",
        }
    }
}

impl std::fmt::Display for McpState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Errors from MCP client operations, mirroring Go error texts
/// where the Go code pins them.
#[derive(Debug, Clone, PartialEq)]
pub enum McpError {
    /// Server name not present in the workspace config.
    UnknownServer(String),
    /// Server known but has no live session (Go `getOrRenewClient`).
    NotAvailable(String),
    /// Server is disabled in config.
    Disabled(String),
    /// Session exists but is not ready (connecting/failed).
    NotReady {
        server: String,
        state: McpState,
        error: Option<String>,
    },
    /// Transport type other than stdio (HTTP/SSE deferred).
    UnsupportedTransport { server: String, transport: String },
    /// Invalid per-server configuration.
    InvalidConfig(String),
    /// Request exceeded the server timeout (Go `maybeTimeoutErr`).
    Timeout { server: String, timeout: Duration },
    /// Transport failure: spawn, EOF, server exit, broken pipe.
    Transport(String),
    /// Protocol failure: malformed messages, unsupported version.
    Protocol(String),
    /// JSON-RPC error object returned by the server.
    Rpc {
        code: i64,
        message: String,
        data: Option<Value>,
    },
    /// Caller cancellation token fired.
    Cancelled,
    /// OAuth authorization is required but unavailable
    /// (Go `ErrInteractiveAuthRequired` on background connects, or
    /// a token that can no longer be refreshed): the session parks
    /// in `NeedsAuth` instead of `Failed` (Go `isOAuthInitErr`
    /// mapping in `initClient`).
    OAuthRequired(String),
    /// An interactive OAuth flight failed cleanly (callback error,
    /// state mismatch, bind conflict, discovery/exchange failure):
    /// the session parks in `NeedsAuth` with this reason.
    OAuthFailed(String),
}

impl McpError {
    /// True for JSON-RPC `-32601` (method not found), which some
    /// Go call sites treat as "server answered; feature absent".
    pub fn is_method_not_found(&self) -> bool {
        matches!(self, McpError::Rpc { code, .. } if *code == CODE_METHOD_NOT_FOUND)
    }
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            McpError::UnknownServer(name) => {
                write!(f, "mcp '{name}' not found in configuration")
            }
            McpError::NotAvailable(name) => write!(f, "mcp '{name}' not available"),
            McpError::Disabled(name) => write!(f, "mcp '{name}' is disabled"),
            McpError::NotReady {
                server,
                state,
                error,
            } => {
                write!(f, "mcp '{server}' not ready (state={state})")?;
                if let Some(err) = error {
                    write!(f, ": {err}")?;
                }
                Ok(())
            }
            McpError::UnsupportedTransport { server, transport } => {
                write!(
                    f,
                    "unsupported mcp type: {transport} for server '{server}' (stdio, http and sse supported)"
                )
            }
            McpError::InvalidConfig(msg) => write!(f, "{msg}"),
            McpError::Timeout { server, timeout } => {
                let _ = server;
                write!(f, "timed out after {}", format_go_duration(*timeout))
            }
            McpError::Transport(msg) => write!(f, "{msg}"),
            McpError::Protocol(msg) => write!(f, "{msg}"),
            McpError::Rpc { code, message, .. } => {
                write!(f, "JSON-RPC error {code}: {message}")
            }
            McpError::Cancelled => write!(f, "context canceled"),
            McpError::OAuthRequired(msg) | McpError::OAuthFailed(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for McpError {}

/// Formats a duration the way Go's `%s` on `time.Duration` does for
/// the whole-second values MCP timeouts take (`10s`, `1s`).
fn format_go_duration(d: Duration) -> String {
    if d == Duration::ZERO {
        return "0s".to_string();
    }
    let secs = d.as_secs();
    let millis = d.subsec_millis();
    if millis == 0 {
        format!("{secs}s")
    } else {
        format!("{}.{}s", secs, format!("{millis:03}").trim_end_matches('0'))
    }
}

/// One MCP server's config, mirroring Go `config.MCPConfig` JSON
/// tags (`internal/config/config.go`).
#[derive(Debug, Clone, Default)]
pub struct McpServerConfig {
    /// `command`: executable for stdio servers.
    pub command: String,
    /// `args`: arguments for `command`.
    pub args: Vec<String>,
    /// `env`: environment entries for stdio servers.
    pub env: BTreeMap<String, String>,
    /// `type`: `stdio` (default when empty), `http`, or `sse`.
    pub transport: String,
    /// `url`: endpoint for HTTP/SSE servers.
    pub url: String,
    /// `headers`: HTTP headers for HTTP/SSE servers.
    pub headers: BTreeMap<String, String>,
    /// `disabled`: whether this server is disabled.
    pub disabled: bool,
    /// `disabled_tools`: deny list applied to tools/list.
    pub disabled_tools: Vec<String>,
    /// `enabled_tools`: allow list applied to tools/list.
    pub enabled_tools: Vec<String>,
    /// `timeout`: timeout in seconds; 0 means the default.
    pub timeout: i64,
    /// `sessionless`: accepted for parity; HTTP sessions are
    /// sessionless by construction when the server never issues
    /// an `Mcp-Session-Id` (no echo, no DELETE — Go SDK parity).
    pub sessionless: Option<bool>,
    /// `oauth`: enables OAuth for HTTP/SSE transports (see module
    /// docs; without a usable token the server parks in
    /// `NeedsAuth`).
    pub oauth: bool,
    /// `oauth_client_id`: pre-registered OAuth client id (env
    /// expanded at transport construction, Go parity).
    pub oauth_client_id: String,
    /// `oauth_client_secret`: paired pre-registered secret.
    pub oauth_client_secret: String,
    /// `oauth_callback_port`: fixed loopback callback port for the
    /// OAuth redirect listener (Go `OAuthCallbackPort`); 0 picks an
    /// ephemeral port per flight.
    pub oauth_callback_port: i64,
    /// `oauth_token`: persisted OAuth token (Go `OAuthToken`,
    /// `internal/oauth/token.go` shape), written back by the token
    /// saver to snapshot `mcp.<name>.oauth_token`. Excluded from
    /// equality and from [`session_key`] (Go excludes it too), so a
    /// token write never restarts a session by itself.
    pub oauth_token: Option<McpOAuthToken>,
    /// `channel_enabled`: opts this server in as a channel (push
    /// source); the gate also requires the declared capability.
    pub channel_enabled: bool,
    /// `channel_reply`: deterministic reply routing for turns
    /// originating from this channel (Go `MCPChannelReply`).
    /// Excluded from the session key (Go `sessionKey` parity).
    pub channel_reply: Option<McpChannelReply>,
}

impl PartialEq for McpServerConfig {
    /// Compares every field EXCEPT `oauth_token`: Go's `sessionKey`
    /// excludes the internally-managed token, so a saver write-back
    /// alone must not tear down and replace a live session. The
    /// live token rides the session instead (see
    /// `SessionInner::oauth_token`).
    fn eq(&self, other: &Self) -> bool {
        self.command == other.command
            && self.args == other.args
            && self.env == other.env
            && self.transport == other.transport
            && self.url == other.url
            && self.headers == other.headers
            && self.disabled == other.disabled
            && self.disabled_tools == other.disabled_tools
            && self.enabled_tools == other.enabled_tools
            && self.timeout == other.timeout
            && self.sessionless == other.sessionless
            && self.oauth == other.oauth
            && self.oauth_client_id == other.oauth_client_id
            && self.oauth_client_secret == other.oauth_client_secret
            && self.oauth_callback_port == other.oauth_callback_port
            && self.channel_enabled == other.channel_enabled
            && self.channel_reply == other.channel_reply
    }
}

/// Persisted OAuth client registration + endpoints (Go
/// `oauth.OAuthClient`, `internal/oauth/token.go`): captured on the
/// first successful authorization so later starts refresh without
/// rediscovery. `auth_style` is the `golang.org/x/oauth2` style
/// number (0 = auto-detect, 1 = in-header, 2 = in-params).
#[derive(Clone, PartialEq, Default)]
pub struct McpOAuthClient {
    /// `client_id`.
    pub client_id: String,
    /// `client_secret`.
    pub client_secret: String,
    /// `auth_url` (discovered authorization endpoint).
    pub auth_url: String,
    /// `token_url` (discovered token endpoint).
    pub token_url: String,
    /// `auth_style`.
    pub auth_style: i64,
}

/// Manual `Debug`: the client secret is a credential and must never
/// reach logs via `{:?}` formatting.
impl std::fmt::Debug for McpOAuthClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpOAuthClient")
            .field("client_id", &self.client_id)
            .field(
                "client_secret",
                &if self.client_secret.is_empty() {
                    ""
                } else {
                    "<redacted>"
                },
            )
            .field("auth_url", &self.auth_url)
            .field("token_url", &self.token_url)
            .field("auth_style", &self.auth_style)
            .finish()
    }
}

impl McpOAuthClient {
    fn parse(value: &Value) -> Option<McpOAuthClient> {
        let obj = value.as_object()?;
        Some(McpOAuthClient {
            client_id: obj
                .get("client_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            client_secret: obj
                .get("client_secret")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            auth_url: obj
                .get("auth_url")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            token_url: obj
                .get("token_url")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            auth_style: obj.get("auth_style").and_then(Value::as_i64).unwrap_or(0),
        })
    }

    fn to_value(&self) -> Value {
        let mut m = serde_json::Map::new();
        if !self.client_id.is_empty() {
            m.insert("client_id".to_string(), json!(self.client_id));
        }
        if !self.client_secret.is_empty() {
            m.insert("client_secret".to_string(), json!(self.client_secret));
        }
        if !self.auth_url.is_empty() {
            m.insert("auth_url".to_string(), json!(self.auth_url));
        }
        if !self.token_url.is_empty() {
            m.insert("token_url".to_string(), json!(self.token_url));
        }
        if self.auth_style != 0 {
            m.insert("auth_style".to_string(), json!(self.auth_style));
        }
        Value::Object(m)
    }
}

/// Persisted MCP OAuth token (Go `oauth.Token` shape): `access_token`,
/// `expires_in`, and `expires_at` always serialize; the rest are
/// `omitempty`, mirroring the Go struct tags.
#[derive(Clone, PartialEq, Default)]
pub struct McpOAuthToken {
    /// `access_token`.
    pub access_token: String,
    /// `refresh_token`.
    pub refresh_token: String,
    /// `id_token`.
    pub id_token: String,
    /// `account_id`.
    pub account_id: String,
    /// `expires_in` (seconds; drives the `IsExpired` buffer).
    pub expires_in: i64,
    /// `expires_at` (unix seconds; 0 = no expiry was granted, which
    /// the MCP token path treats as never-expired — see
    /// `is_expired_at`).
    pub expires_at: i64,
    /// `client`: registration + endpoints captured at authorization.
    pub client: Option<McpOAuthClient>,
}

/// Manual `Debug`: access/refresh/id tokens are credentials and must
/// never reach logs via `{:?}` formatting.
impl std::fmt::Debug for McpOAuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted = |s: &str| if s.is_empty() { "" } else { "<redacted>" };
        f.debug_struct("McpOAuthToken")
            .field("access_token", &redacted(&self.access_token))
            .field("refresh_token", &redacted(&self.refresh_token))
            .field("id_token", &redacted(&self.id_token))
            .field("account_id", &self.account_id)
            .field("expires_in", &self.expires_in)
            .field("expires_at", &self.expires_at)
            .field("client", &self.client)
            .finish()
    }
}

impl McpOAuthToken {
    /// Tolerant snapshot parse (wrongly-typed fields fall back to
    /// defaults, like the other snapshot parsers in this module).
    /// A non-object value parses to `None`.
    pub fn parse(value: &Value) -> Option<McpOAuthToken> {
        let obj = value.as_object()?;
        let str_field = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        Some(McpOAuthToken {
            access_token: str_field("access_token"),
            refresh_token: str_field("refresh_token"),
            id_token: str_field("id_token"),
            account_id: str_field("account_id"),
            expires_in: obj.get("expires_in").and_then(Value::as_i64).unwrap_or(0),
            expires_at: obj.get("expires_at").and_then(Value::as_i64).unwrap_or(0),
            client: obj.get("client").and_then(McpOAuthClient::parse),
        })
    }

    /// Go `oauth.Token` JSON shape (struct field order, omitempty
    /// semantics) — the value the saver writes to the snapshot.
    pub fn to_value(&self) -> Value {
        let mut m = serde_json::Map::new();
        m.insert("access_token".to_string(), json!(self.access_token));
        if !self.refresh_token.is_empty() {
            m.insert("refresh_token".to_string(), json!(self.refresh_token));
        }
        if !self.id_token.is_empty() {
            m.insert("id_token".to_string(), json!(self.id_token));
        }
        if !self.account_id.is_empty() {
            m.insert("account_id".to_string(), json!(self.account_id));
        }
        m.insert("expires_in".to_string(), json!(self.expires_in));
        m.insert("expires_at".to_string(), json!(self.expires_at));
        if let Some(client) = &self.client {
            m.insert("client".to_string(), client.to_value());
        }
        Value::Object(m)
    }

    /// Go `hasUsableToken`: a non-empty access token can be used or
    /// refreshed; an empty one is structurally invalid (treated as
    /// missing, and cleared from the snapshot at park time).
    pub fn has_usable(&self) -> bool {
        !self.access_token.is_empty()
    }

    /// Go `hasRefreshableToken`: access token plus the token
    /// endpoint captured at authorization — enough to use and
    /// silently refresh without a browser round-trip.
    pub fn has_refreshable(&self) -> bool {
        self.has_usable()
            && self
                .client
                .as_ref()
                .is_some_and(|c| !c.token_url.is_empty())
    }

    /// Go `oauth.Token.IsExpired`: buffer of
    /// `max(expires_in/10, 30s)` before `expires_at`.
    pub fn is_expired(&self) -> bool {
        self.is_expired_at(now_unix_secs())
    }

    fn is_expired_at(&self, now: i64) -> bool {
        // Go `oauth2.Token.expired` (x/oauth2): a zero Expiry is
        // never expired. Tokens minted without `expires_in` carry
        // `expires_at = 0` (`build_grant_token`); without this guard
        // they read permanently expired and every request would
        // re-exchange/re-refresh. MCP path only — the provider
        // token check (`provider::oauth_token_is_expired`) keeps
        // Go `oauth.Token.IsExpired` semantics for provider tokens.
        if self.expires_at == 0 {
            return false;
        }
        let buffer = (self.expires_in / 10).max(30);
        now >= self.expires_at - buffer
    }
}

fn now_unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// One channel reply route (Go `config.MCPChannelReplyRoute`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct McpChannelReplyRoute {
    /// Bare MCP tool name that sends the reply.
    pub tool: String,
    /// Tool argument receiving the reply target.
    pub target_param: String,
    /// `<channel>` meta attribute carrying the target; empty
    /// defaults to `sender` (user) or `group` (group).
    pub target_meta: String,
}

/// Deterministic channel reply routing config (Go
/// `config.MCPChannelReply`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct McpChannelReply {
    /// Reply route for direct pushes.
    pub user: Option<McpChannelReplyRoute>,
    /// Reply route for group pushes (preferred when its meta
    /// attribute is present).
    pub group: Option<McpChannelReplyRoute>,
    /// Tool argument receiving the reply text (`message`).
    pub message_param: String,
    /// Extra tool names that count as "already replied".
    pub suppress_tools: Vec<String>,
}

fn parse_channel_reply_route(value: &Value) -> Option<McpChannelReplyRoute> {
    if !value.is_object() {
        return None;
    }
    Some(McpChannelReplyRoute {
        tool: get_str(value, "tool").to_string(),
        target_param: get_str(value, "target_param").to_string(),
        target_meta: get_str(value, "target_meta").to_string(),
    })
}

/// Parses a `channel_reply` config value tolerantly.
pub fn parse_channel_reply(value: &Value) -> Option<McpChannelReply> {
    if !value.is_object() {
        return None;
    }
    Some(McpChannelReply {
        user: value.get("user").and_then(parse_channel_reply_route),
        group: value.get("group").and_then(parse_channel_reply_route),
        message_param: get_str(value, "message_param").to_string(),
        suppress_tools: get_str_vec(value, "suppress_tools"),
    })
}

impl McpServerConfig {
    /// Effective transport: empty defaults to stdio.
    pub fn effective_transport(&self) -> &str {
        if self.transport.is_empty() {
            "stdio"
        } else {
            &self.transport
        }
    }

    /// True when this config names a stdio server.
    pub fn is_stdio(&self) -> bool {
        let t = self.effective_transport();
        t == "stdio"
    }

    /// True when this config names a streamable HTTP server.
    pub fn is_http(&self) -> bool {
        self.effective_transport() == "http"
    }

    /// True when this config names a legacy SSE server.
    pub fn is_sse(&self) -> bool {
        self.effective_transport() == "sse"
    }

    /// Per-server timeout, mirroring Go `mcpTimeout`: configured
    /// seconds when positive, 30s for OAuth, else 10s.
    pub fn timeout_duration(&self) -> Duration {
        if self.timeout > 0 {
            Duration::from_secs(self.timeout as u64)
        } else if self.oauth {
            Duration::from_secs(30)
        } else {
            DEFAULT_TIMEOUT
        }
    }
}

fn get_str<'a>(obj: &'a Value, key: &str) -> &'a str {
    obj.get(key).and_then(Value::as_str).unwrap_or("")
}

fn get_str_vec(obj: &Value, key: &str) -> Vec<String> {
    obj.get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn get_str_map(obj: &Value, key: &str) -> BTreeMap<String, String> {
    obj.get(key)
        .and_then(Value::as_object)
        .map(|map| {
            map.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

fn get_bool(obj: &Value, key: &str) -> bool {
    obj.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn get_i64(obj: &Value, key: &str) -> i64 {
    obj.get(key).and_then(Value::as_i64).unwrap_or(0)
}

/// Parses one server's config value tolerantly (wrongly-typed
/// fields fall back to defaults, as a JSON round-trip through the
/// Go struct would leave them zero).
pub fn parse_server_config(value: &Value) -> McpServerConfig {
    McpServerConfig {
        command: get_str(value, "command").to_string(),
        args: get_str_vec(value, "args"),
        env: get_str_map(value, "env"),
        transport: get_str(value, "type").to_string(),
        url: get_str(value, "url").to_string(),
        headers: get_str_map(value, "headers"),
        disabled: get_bool(value, "disabled"),
        disabled_tools: get_str_vec(value, "disabled_tools"),
        enabled_tools: get_str_vec(value, "enabled_tools"),
        timeout: get_i64(value, "timeout"),
        sessionless: value.get("sessionless").and_then(Value::as_bool),
        oauth: get_bool(value, "oauth"),
        oauth_client_id: get_str(value, "oauth_client_id").to_string(),
        oauth_client_secret: get_str(value, "oauth_client_secret").to_string(),
        oauth_callback_port: get_i64(value, "oauth_callback_port"),
        oauth_token: value.get("oauth_token").and_then(McpOAuthToken::parse),
        channel_enabled: get_bool(value, "channel_enabled"),
        channel_reply: value.get("channel_reply").and_then(parse_channel_reply),
    }
}

/// Parses the workspace snapshot `mcp` servers map (Go
/// `MCPs map[string]MCPConfig` under the `mcp` key).
pub fn parse_mcp_configs(root: &Value) -> BTreeMap<String, McpServerConfig> {
    let mut out = BTreeMap::new();
    if let Some(map) = root.get("mcp").and_then(Value::as_object) {
        for (name, cfg) in map {
            out.insert(name.clone(), parse_server_config(cfg));
        }
    }
    out
}

/// Parses server configs from a [`ConfigSnapshot`].
pub fn mcp_configs_from_snapshot(snapshot: &ConfigSnapshot) -> BTreeMap<String, McpServerConfig> {
    parse_mcp_configs(snapshot.as_value())
}

/// Session key identifying a server's effective config (Go
/// `sessionKey`): name plus canonical config JSON excluding the
/// internally-managed OAuth token, the `channel_reply` routing
/// config (Go nils it the same way), and the disabled flag.
pub fn session_key(name: &str, config: &McpServerConfig) -> String {
    let canonical = json!({
        "command": config.command,
        "args": config.args,
        "env": config.env,
        "type": config.effective_transport(),
        "url": config.url,
        "headers": config.headers,
        "disabled_tools": config.disabled_tools,
        "enabled_tools": config.enabled_tools,
        "timeout": config.timeout,
        "sessionless": config.sessionless,
        "oauth": config.oauth,
        "oauth_client_id": config.oauth_client_id,
        "oauth_client_secret": config.oauth_client_secret,
        "oauth_callback_port": config.oauth_callback_port,
        "channel_enabled": config.channel_enabled,
    });
    format!("{name}\u{0}{canonical}")
}

/// One advertised MCP tool definition. `input_schema` and `raw`
/// keep the server's `tools/list` entry verbatim.
#[derive(Debug, Clone, PartialEq)]
pub struct McpToolDef {
    /// Tool name as advertised by the server.
    pub name: String,
    /// Optional display title from the server.
    pub title: Option<String>,
    /// Optional description from the server.
    pub description: Option<String>,
    /// `inputSchema`, verbatim.
    pub input_schema: Value,
    /// The full `tools/list` entry, verbatim.
    pub raw: Value,
}

impl McpToolDef {
    /// Parses one `tools/list` entry.
    pub fn from_value(value: &Value) -> McpToolDef {
        McpToolDef {
            name: get_str(value, "name").to_string(),
            title: value
                .get("title")
                .and_then(Value::as_str)
                .map(str::to_string),
            description: value
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_string),
            input_schema: value.get("inputSchema").cloned().unwrap_or(Value::Null),
            raw: value.clone(),
        }
    }
}

/// Go `filterTools`: `enabled_tools` allow list first, then
/// `disabled_tools` deny list.
fn filter_tools(config: &McpServerConfig, tools: Vec<McpToolDef>) -> Vec<McpToolDef> {
    let mut tools = tools;
    if !config.enabled_tools.is_empty() {
        tools.retain(|t| config.enabled_tools.iter().any(|n| n == &t.name));
    }
    if !config.disabled_tools.is_empty() {
        tools.retain(|t| !config.disabled_tools.iter().any(|n| n == &t.name));
    }
    tools
}

/// Result of an MCP `tools/call`, mirroring Go `mcp.ToolResult`:
/// text content joined with newlines, at most one image or audio
/// payload kept (`toolResultFromCall`). Result capping/spilling
/// is the T2 wiring layer's job, as in Go (`RunTool` caps).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct McpToolResult {
    /// `"text"`, `"image"`, or `"media"` (Go `ToolResult.Type`).
    pub type_: String,
    /// Joined text content blocks.
    pub content: String,
    /// Decoded image/audio bytes, when present.
    pub data: Vec<u8>,
    /// Media MIME type, when `data` is present.
    pub media_type: String,
    /// The server's `isError` flag.
    pub is_error: bool,
}

/// Decodes base64 media data into raw bytes (`ensureRawBytes`
/// parity): base64-looking ASCII is decoded (padded or raw);
/// anything else is already raw bytes and returned unchanged.
/// Shared with the tools registry's resource-blob decoding.
pub(crate) fn ensure_raw_bytes(data: &str) -> Vec<u8> {
    use base64::{
        Engine as _,
        engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
    };
    let normalized: String = data.chars().filter(|c| !c.is_whitespace()).collect();
    if normalized.is_empty() {
        return Vec::new();
    }
    if normalized.is_ascii() {
        if let Ok(decoded) = STANDARD.decode(&normalized) {
            return decoded;
        }
        if let Ok(decoded) = STANDARD_NO_PAD.decode(&normalized) {
            return decoded;
        }
    }
    data.as_bytes().to_vec()
}

#[derive(Default)]
struct MediaPayload {
    data: Vec<u8>,
    mime_type: String,
    seen: bool,
}

impl MediaPayload {
    fn offer(&mut self, data: &str, mime_type: &str) {
        if self.seen && !self.data.is_empty() {
            return;
        }
        *self = MediaPayload {
            data: ensure_raw_bytes(data),
            mime_type: mime_type.to_string(),
            seen: true,
        };
    }
}

/// Folds a `tools/call` result object into [`McpToolResult`]
/// (Go `toolResultFromCall`).
pub fn tool_result_from_call(result: &Value) -> McpToolResult {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let Some(content) = result.get("content").and_then(Value::as_array) else {
        return McpToolResult {
            type_: "text".to_string(),
            is_error,
            ..Default::default()
        };
    };
    if content.is_empty() {
        return McpToolResult {
            type_: "text".to_string(),
            is_error,
            ..Default::default()
        };
    }
    let mut text_parts: Vec<String> = Vec::new();
    let mut image = MediaPayload::default();
    let mut audio = MediaPayload::default();
    for block in content {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                text_parts.push(get_str(block, "text").to_string());
            }
            Some("image") => {
                image.offer(get_str(block, "data"), get_str(block, "mimeType"));
            }
            Some("audio") => {
                audio.offer(get_str(block, "data"), get_str(block, "mimeType"));
            }
            _ => text_parts.push(block.to_string()),
        }
    }
    let text_content = text_parts.join("\n");
    if image.seen && (!image.data.is_empty() || !audio.seen) {
        McpToolResult {
            type_: "image".to_string(),
            content: text_content,
            data: image.data,
            media_type: image.mime_type,
            is_error,
        }
    } else if audio.seen {
        McpToolResult {
            type_: "media".to_string(),
            content: text_content,
            data: audio.data,
            media_type: audio.mime_type,
            is_error,
        }
    } else {
        McpToolResult {
            type_: "text".to_string(),
            content: text_content,
            is_error,
            ..Default::default()
        }
    }
}

/// Result of `prompts/get`: raw messages preserved.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct McpPromptResult {
    /// Optional prompt description from the server.
    pub description: Option<String>,
    /// Raw message objects (`{role, content}`).
    pub messages: Vec<Value>,
}

/// Point-in-time snapshot of one server's session state.
#[derive(Debug, Clone, PartialEq)]
pub struct McpServerState {
    /// Server name.
    pub name: String,
    /// Current lifecycle state.
    pub state: McpState,
    /// Failure detail for the Failed state.
    pub error: Option<String>,
    /// Negotiated protocol version.
    pub protocol_version: Option<String>,
    /// Server `serverInfo` from initialize.
    pub server_info: Value,
    /// Server capabilities from initialize.
    pub capabilities: Value,
    /// Number of cached (filtered) tools.
    pub tool_count: usize,
    /// Number of cached prompts.
    pub prompt_count: usize,
    /// Number of cached resources.
    pub resource_count: usize,
    /// Child pid when a stdio process is (or was) spawned.
    pub pid: Option<u32>,
    /// Anchored init deadline for the current/last connect episode
    /// (arm time + init budget); all init waiters share it.
    pub connect_deadline: Option<Instant>,
    /// RFC3339 stamp of the last transition to Ready (Go
    /// `ClientInfo.ConnectedAt`, set on every Connected update and
    /// retained afterwards); `None` until first connected.
    pub connected_at: Option<String>,
    /// Whether this server is opted in as a channel (config
    /// `channel_enabled` OR a matching `--channels` override);
    /// cleared on the wire while Disabled, mirroring Go's
    /// `StateDisabled` handling.
    pub channel_opt_in: bool,
    /// Whether the server declared the `claude/channel`
    /// experimental capability at handshake.
    pub channel_capable: bool,
    /// Whether this server is an active channel (opted in AND
    /// capable, Go `ClientSession.channel` / `ClientInfo.Channel`).
    pub channel_active: bool,
}

/// Go zero `time.Time` wire form, emitted for servers that have
/// never connected (`connected_at` has no `omitempty` in Go).
pub const ZERO_TIME_RFC3339: &str = "0001-01-01T00:00:00Z";

/// Wire form of one server state: Go `proto.MCPClientInfo`
/// (`{name, state, error?, tool_count?, prompt_count?,
/// resource_count?, connected_at, channel?, channel_opt_in?,
/// channel_capable?}`). The manager-local Closed state has no Go
/// counterpart and surfaces as `disabled`.
pub fn client_info_value(state: &McpServerState) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("name".to_string(), Value::String(state.name.clone()));
    let wire_state = match state.state {
        McpState::Closed => "disabled",
        other => other.as_str(),
    };
    obj.insert("state".to_string(), Value::String(wire_state.to_string()));
    if let Some(err) = &state.error
        && !err.is_empty()
    {
        obj.insert("error".to_string(), Value::String(err.clone()));
    }
    if state.tool_count > 0 {
        obj.insert(
            "tool_count".to_string(),
            Value::Number(state.tool_count.into()),
        );
    }
    if state.prompt_count > 0 {
        obj.insert(
            "prompt_count".to_string(),
            Value::Number(state.prompt_count.into()),
        );
    }
    if state.resource_count > 0 {
        obj.insert(
            "resource_count".to_string(),
            Value::Number(state.resource_count.into()),
        );
    }
    obj.insert(
        "connected_at".to_string(),
        Value::String(
            state
                .connected_at
                .clone()
                .unwrap_or_else(|| ZERO_TIME_RFC3339.to_string()),
        ),
    );
    if state.state != McpState::Disabled {
        if state.channel_active {
            obj.insert("channel".to_string(), Value::Bool(true));
        }
        if state.channel_opt_in {
            obj.insert("channel_opt_in".to_string(), Value::Bool(true));
        }
        if state.channel_capable {
            obj.insert("channel_capable".to_string(), Value::Bool(true));
        }
    }
    Value::Object(obj)
}

/// Wire form of one cached prompt definition: Go
/// `proto.MCPPrompt` (`{id: "<server>:<name>", title?,
/// description?, prompt_id, client_id, arguments?}`), with
/// argument `title` falling back to the argument name (Go
/// `LoadMCPPrompts`).
pub fn prompt_wire_value(server: &str, prompt: &Value) -> Value {
    let name = get_str(prompt, "name");
    let mut obj = serde_json::Map::new();
    obj.insert("id".to_string(), Value::String(format!("{server}:{name}")));
    let title = get_str(prompt, "title");
    if !title.is_empty() {
        obj.insert("title".to_string(), Value::String(title.to_string()));
    }
    let description = get_str(prompt, "description");
    if !description.is_empty() {
        obj.insert(
            "description".to_string(),
            Value::String(description.to_string()),
        );
    }
    obj.insert("prompt_id".to_string(), Value::String(name.to_string()));
    obj.insert("client_id".to_string(), Value::String(server.to_string()));
    if let Some(args) = prompt.get("arguments").and_then(Value::as_array)
        && !args.is_empty()
    {
        let arguments: Vec<Value> = args
            .iter()
            .map(|arg| {
                let arg_name = get_str(arg, "name");
                let arg_title = get_str(arg, "title");
                let mut arg_obj = serde_json::Map::new();
                arg_obj.insert("id".to_string(), Value::String(arg_name.to_string()));
                arg_obj.insert(
                    "title".to_string(),
                    Value::String(if arg_title.is_empty() {
                        arg_name.to_string()
                    } else {
                        arg_title.to_string()
                    }),
                );
                let arg_desc = get_str(arg, "description");
                if !arg_desc.is_empty() {
                    arg_obj.insert(
                        "description".to_string(),
                        Value::String(arg_desc.to_string()),
                    );
                }
                if arg.get("required").and_then(Value::as_bool) == Some(true) {
                    arg_obj.insert("required".to_string(), Value::Bool(true));
                }
                Value::Object(arg_obj)
            })
            .collect();
        obj.insert("arguments".to_string(), Value::Array(arguments));
    }
    Value::Object(obj)
}

/// Wire form of `resources/read` contents: Go backend
/// `MCPResourceContents` (`{uri, mime_type?, text?, blob?}`),
/// mapped from the server's raw content objects (`mimeType`).
pub fn resource_contents_wire(contents: &[Value]) -> Vec<Value> {
    contents
        .iter()
        .map(|content| {
            let mut obj = serde_json::Map::new();
            obj.insert(
                "uri".to_string(),
                Value::String(get_str(content, "uri").to_string()),
            );
            let mime = get_str(content, "mimeType");
            if !mime.is_empty() {
                obj.insert("mime_type".to_string(), Value::String(mime.to_string()));
            }
            let text = get_str(content, "text");
            if !text.is_empty() {
                obj.insert("text".to_string(), Value::String(text.to_string()));
            }
            if let Some(blob) = content.get("blob").and_then(Value::as_str)
                && !blob.is_empty()
            {
                obj.insert("blob".to_string(), Value::String(blob.to_string()));
            }
            Value::Object(obj)
        })
        .collect()
}

/// Boxed future returned by [`McpTransport`] methods (dyn-compatible
/// without an async-trait dependency).
type TransportFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Byte transport under the transport-independent session core.
///
/// The core owns request/response correlation (pending map), the
/// incoming dispatch loop (server requests, channel gate,
/// notifications), ping/renew, and watcher subscriptions. A
/// transport only moves bytes:
///
/// - outgoing: [`McpTransport::send_jsonrpc`] takes one serialized
///   JSON-RPC message (no framing — stdio appends the newline
///   framing itself, HTTP POSTs it as the request body) and
///   returns once the message is queued (stdio) or its POST
///   response headers are processed and any response stream is
///   spawned (HTTP). Response bodies feed the incoming channel;
///   the dispatcher correlates by id, so a caller-cancelled
///   request's late response is discarded by pending-map miss.
/// - incoming: transports feed parsed JSON-RPC values into an
///   `mpsc` channel whose receiver the dispatcher owns.
/// - teardown: [`McpTransport::teardown`] (async paths: stdio
///   process-group kill, HTTP DELETE + GET-stream cancel) and
///   [`McpTransport::teardown_sync`] (plain-thread paths).
///
/// Advanced Go SDK streamable features intentionally skipped in
/// Task 1 (documented divergence): SSE resumability via
/// `Last-Event-ID` replay, GET-stream reconnect with backoff
/// (`MaxRetries`), and SEP-2575 per-request metadata. The Go
/// client defaults that ARE ported: session-id capture/echo,
/// protocol-version header after initialize, JSON-or-SSE POST
/// responses, standalone GET stream (405/4xx = POST-only mode),
/// and DELETE on close.
trait McpTransport: Send + Sync {
    /// Sends one serialized JSON-RPC message.
    fn send_jsonrpc<'a>(&'a self, bytes: Vec<u8>) -> TransportFuture<'a, Result<(), McpError>>;
    /// Tears the transport down within `timeout` (stdio:
    /// stdin close then SIGTERM -> SIGKILL escalation, or
    /// immediate SIGKILL; HTTP: best-effort DELETE, then cancel
    /// the GET stream).
    fn teardown<'a>(
        &'a self,
        session: &'a ServerSession,
        timeout: Duration,
        immediate_kill: bool,
    ) -> TransportFuture<'a, ()>;
    /// Synchronous twin of [`McpTransport::teardown`] for
    /// plain-thread teardown (no runtime): stdio signals the
    /// process group with waitpid polling; HTTP sends the bounded
    /// DELETE on a spawned blocking-client thread, then cancels
    /// its streams.
    fn teardown_sync(&self, session: &ServerSession, timeout: Duration);
    /// Records the negotiated protocol version (HTTP sends it as
    /// `Mcp-Protocol-Version` on subsequent requests).
    fn set_protocol_version(&self, _version: String) {}
    /// Fired once the initialize result is recorded (HTTP opens
    /// the standalone GET stream here, Go `sessionUpdated`).
    fn on_initialized(&self) {}
    /// True while a send is mid-frame (stdio writer inside
    /// write_all/flush); a caller cancel in that window tears
    /// the transport down so framing is never left corrupt.
    fn send_busy(&self) -> bool {
        false
    }
    /// True when cancelling a send mid-flight must tear the
    /// transport down (stdio: the frame may be partly written;
    /// HTTP: each POST is independent, nothing to corrupt).
    fn cancel_tears_down(&self) -> bool {
        false
    }
}

struct SessionInner {
    state: McpState,
    error: Option<String>,
    /// Transport generation (reader/writer/waiter retirement);
    /// bumped by `spawn_transport`/`terminate_transport`.
    generation: u64,
    /// Lifecycle (connect-episode) generation, Go `gens` parity
    /// (`init.go`): `connect` bumps+ captures it at episode entry;
    /// teardown paths (disable, forced replace, start-pass
    /// replace/remove, shutdown) bump it to invalidate any
    /// in-flight connect on this session. A connect commits
    /// Ready/Failed only when its captured episode is still
    /// current; on mismatch the commit is discarded and the
    /// transport terminated, so a disable landing mid-handshake
    /// can never resurrect a Disabled session.
    episode: u64,
    next_id: u64,
    pending: HashMap<u64, oneshot::Sender<Result<Value, McpError>>>,
    tools: Vec<McpToolDef>,
    resources: Vec<Value>,
    prompts: Vec<Value>,
    server_info: Value,
    capabilities: Value,
    protocol_version: Option<String>,
    pid: Option<u32>,
    exited: bool,
    shutdown: bool,
    connect_deadline: Option<Instant>,
    connected_at: Option<String>,
    stderr_tail: VecDeque<String>,
    /// Channel gate for this session (reset per connect episode).
    channel_gate_state: ChannelGateState,
    channel_gate_pending: Vec<Value>,
    /// Live OAuth token for this session (seeded from the snapshot
    /// config at park/spawn time, updated by the handler saver on
    /// every exchange/refresh so renews after a config-equal start
    /// pass still see the minted token). Token-only snapshot
    /// changes do not replace the session (config equality
    /// excludes the token), so this is the token's home.
    oauth_token: Option<McpOAuthToken>,
    /// Access token last minted by a refresh grant on this
    /// session (survives handler recreation across connects, so
    /// the 401 refresh-once bound holds per token, not per
    /// handler instance).
    oauth_refreshed_access: String,
    /// The stored token was cleared as dead (revoked/`invalid_grant`
    /// — Go `clearOAuthToken`): handler spawns must not resurrect
    /// it from the session's stale config copy on renew. Set by
    /// the handler clearer path, cleared when a token is persisted
    /// or re-seeded from a fresh snapshot pass.
    oauth_token_cleared: bool,
}

impl SessionInner {
    fn new() -> Self {
        SessionInner {
            state: McpState::Connecting,
            error: None,
            generation: 0,
            episode: 0,
            next_id: 1,
            pending: HashMap::new(),
            tools: Vec::new(),
            resources: Vec::new(),
            prompts: Vec::new(),
            server_info: Value::Null,
            capabilities: Value::Null,
            protocol_version: None,
            pid: None,
            exited: false,
            shutdown: false,
            connect_deadline: None,
            connected_at: None,
            stderr_tail: VecDeque::new(),
            channel_gate_state: ChannelGateState::Undecided,
            channel_gate_pending: Vec::new(),
            oauth_token: None,
            oauth_refreshed_access: String::new(),
            oauth_token_cleared: false,
        }
    }
}

struct ServerSession {
    name: String,
    config: McpServerConfig,
    inner: Mutex<SessionInner>,
    /// Live transport for this session generation (stdio child
    /// pipes or streamable HTTP), taken by teardown paths. The
    /// session core above the transport — pending-map correlation,
    /// incoming dispatch (server requests, channel gate,
    /// notifications), ping/renew, watcher subscriptions — is
    /// transport-independent; see [`McpTransport`].
    transport: AsyncMutex<Option<Arc<dyn McpTransport>>>,
    /// Cancel token of a transport still connecting (legacy SSE
    /// GET/endpoint wait) before it is installed in `transport`.
    /// Teardown paths that find `transport` empty take and cancel
    /// this slot so the in-flight connect unwinds promptly
    /// instead of running to its bound. Cleared at install.
    pending_cancel: Mutex<Option<CancellationToken>>,
    /// Shared HTTP handshake/ping POST bound (manager seam,
    /// [`McpManager::set_http_handshake_timeout`]).
    http_handshake_timeout_ms: Arc<AtomicU64>,
    /// Set only by `fail_session_after_refresh`: this session was
    /// closed out by a failed refresh and must not lazily renew
    /// (Go removes it from the sessions registry). Distinct from
    /// `shutdown`, which mid-write cancellation teardowns also
    /// leave set — those sessions renew on the next call. Cleared
    /// when a new connect episode starts (`connect`).
    refresh_killed: AtomicBool,
    renew_lock: AsyncMutex<()>,
    /// User-triggered `authenticate` admission for this server
    /// (Go `BeginAuth`'s per-server suppress lock): TryLock-only —
    /// a second concurrent caller fails immediately with
    /// `already has an authentication in progress`.
    auth_lock: AsyncMutex<()>,
    /// Live OAuth handler built at transport spawn (any state);
    /// `auth_url` reads its recorded flight URL (Go `MCPAuthURL`).
    oauth_handler: Mutex<Option<Arc<McpOAuthHandler>>>,
    /// Manager-shared OAuth saver/clearer slots (production:
    /// registry snapshot write-back; tests: spies). Shared Arcs so
    /// sessions created before wiring still observe the saver.
    oauth_saver: Arc<Mutex<Option<McpOAuthSaver>>>,
    oauth_clearer: Arc<Mutex<Option<McpOAuthClearer>>>,
    /// Manager-shared OAuth flight timeout (test seam; default
    /// [`OAUTH_FLIGHT_TIMEOUT`]).
    oauth_flight_timeout_ms: Arc<AtomicU64>,
    exit_notify: Notify,
    notifications: broadcast::Sender<Value>,
    /// Must-deliver queue for validated channel pushes (Go
    /// `PublishMustDeliver`): bounded, single consumer (the
    /// supervisor's channel router, or a test subscriber).
    channel_tx: mpsc::Sender<ChannelPush>,
    /// Workspace `--channels` overrides shared with the manager
    /// (seeded at Supervisor construction from the create payload).
    channel_overrides: Arc<Mutex<Vec<String>>>,
    /// Count of pushes dropped because the bounded queue was full
    /// or closed (shared with the manager for stats).
    channel_dropped: Arc<AtomicU64>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl ServerSession {
    #[allow(clippy::too_many_arguments)]
    fn new(
        name: String,
        config: McpServerConfig,
        channel_tx: mpsc::Sender<ChannelPush>,
        channel_overrides: Arc<Mutex<Vec<String>>>,
        channel_dropped: Arc<AtomicU64>,
        http_handshake_timeout_ms: Arc<AtomicU64>,
        oauth_saver: Arc<Mutex<Option<McpOAuthSaver>>>,
        oauth_clearer: Arc<Mutex<Option<McpOAuthClearer>>>,
        oauth_flight_timeout_ms: Arc<AtomicU64>,
    ) -> Self {
        ServerSession {
            name,
            config,
            inner: Mutex::new(SessionInner::new()),
            transport: AsyncMutex::new(None),
            pending_cancel: Mutex::new(None),
            http_handshake_timeout_ms,
            refresh_killed: AtomicBool::new(false),
            renew_lock: AsyncMutex::new(()),
            auth_lock: AsyncMutex::new(()),
            oauth_handler: Mutex::new(None),
            oauth_saver,
            oauth_clearer,
            oauth_flight_timeout_ms,
            exit_notify: Notify::new(),
            notifications: broadcast::channel(64).0,
            channel_tx,
            channel_overrides,
            channel_dropped,
        }
    }

    /// Whether this session's server is channel-opted-in via
    /// config or the workspace `--channels` overrides (Go
    /// `ChannelOptIn`).
    fn channel_opt_in(&self) -> bool {
        channel_opt_in(&self.config, &lock(&self.channel_overrides), &self.name)
    }

    /// Starts a fresh connect episode's channel gate: undecided,
    /// buffer cleared (Go `newChannelGate` per connect).
    fn gate_reset(&self) {
        let mut inner = lock(&self.inner);
        inner.channel_gate_state = ChannelGateState::Undecided;
        inner.channel_gate_pending.clear();
    }

    /// Offers one channel notification's params to the gate (Go
    /// `channelGate.accept`): returns them for publication when
    /// open, buffers while undecided, drops when closed.
    fn gate_accept(&self, params: &Value) -> Option<Value> {
        let mut inner = lock(&self.inner);
        match inner.channel_gate_state {
            ChannelGateState::Open => Some(params.clone()),
            ChannelGateState::Closed => None,
            ChannelGateState::Undecided => {
                if inner.channel_gate_pending.len() < CHANNEL_GATE_BUFFER_CAP {
                    inner.channel_gate_pending.push(params.clone());
                }
                None
            }
        }
    }

    /// Resolves the gate after negotiation (Go `channelGate.
    /// resolve`): open drains the buffer for publication, closed
    /// discards it. Already-resolved gates are a no-op.
    fn gate_resolve(&self, open: bool) -> Vec<Value> {
        let mut inner = lock(&self.inner);
        if inner.channel_gate_state != ChannelGateState::Undecided {
            return Vec::new();
        }
        let pending = std::mem::take(&mut inner.channel_gate_pending);
        inner.channel_gate_state = if open {
            ChannelGateState::Open
        } else {
            ChannelGateState::Closed
        };
        if open { pending } else { Vec::new() }
    }

    fn state_info(&self) -> (McpState, Option<String>) {
        let inner = lock(&self.inner);
        (inner.state, inner.error.clone())
    }

    /// Clone of the live transport handle, if one is installed.
    async fn transport_arc(&self) -> Option<Arc<dyn McpTransport>> {
        self.transport.lock().await.clone()
    }

    /// True for a session closed after a failed refresh (Go
    /// `updateState(StateError)` removes the session from the
    /// registry): the entry stays visible in states as Failed,
    /// but calls report not-available instead of renewing, until
    /// a fresh start pass replaces it. Keyed on the dedicated
    /// `refresh_killed` flag, NOT `shutdown`: mid-write
    /// cancellation teardowns also leave `shutdown` set (nothing
    /// clears it there), and those sessions must renew on the
    /// next call as they did pre-fix.
    fn is_dead(&self) -> bool {
        lock(&self.inner).state == McpState::Failed && self.refresh_killed.load(Ordering::SeqCst)
    }

    fn set_state(&self, state: McpState, error: Option<String>) {
        let mut inner = lock(&self.inner);
        inner.state = state;
        inner.error = error;
    }

    /// Transitions to Failed unless a terminal lifecycle state
    /// (Disabled/Closed) has already landed. A disable/shutdown
    /// parked concurrently owns the final state; failure
    /// close-outs racing it must not overwrite the park.
    fn set_failed_unless_terminal(&self, error: String) {
        let mut inner = lock(&self.inner);
        if !matches!(inner.state, McpState::Disabled | McpState::Closed) {
            inner.state = McpState::Failed;
            inner.error = Some(error);
        }
    }

    /// Bumps the lifecycle episode generation, invalidating any
    /// in-flight `connect` commit on this session (Go teardown
    /// generation bump). Callers invoke this synchronously at
    /// teardown entry, before any await, so a racing handshake
    /// observes the mismatch at its commit point.
    fn bump_episode(&self) {
        lock(&self.inner).episode += 1;
    }

    fn snapshot(&self) -> McpServerState {
        let opt_in = self.channel_opt_in();
        let inner = lock(&self.inner);
        McpServerState {
            name: self.name.clone(),
            state: inner.state,
            error: inner.error.clone(),
            protocol_version: inner.protocol_version.clone(),
            server_info: inner.server_info.clone(),
            capabilities: inner.capabilities.clone(),
            tool_count: inner.tools.len(),
            prompt_count: inner.prompts.len(),
            resource_count: inner.resources.len(),
            pid: inner.pid,
            connect_deadline: inner.connect_deadline,
            connected_at: inner.connected_at.clone(),
            channel_opt_in: opt_in,
            channel_capable: has_channel_capability(&inner.capabilities),
            channel_active: opt_in && has_channel_capability(&inner.capabilities),
        }
    }
}

/// Whether `name` was opted in via the `--channels` override
/// list (Go `ChannelEnabled`): entries are trimmed, then match
/// either the bare server name exactly (case-sensitive) or
/// `server:<name>` case-insensitively.
pub fn channel_enabled(overrides: &[String], name: &str) -> bool {
    for entry in overrides {
        let entry = entry.trim();
        if entry == name {
            return true;
        }
        if entry.eq_ignore_ascii_case(&format!("server:{name}")) {
            return true;
        }
    }
    false
}

/// Whether a server should be treated as a channel, considering
/// both enablement sources (Go `ChannelOptIn`): persistent
/// `channel_enabled` config OR the `--channels` overrides.
pub fn channel_opt_in(config: &McpServerConfig, overrides: &[String], name: &str) -> bool {
    config.channel_enabled || channel_enabled(overrides, name)
}

/// True when the server declared the `claude/channel`
/// experimental capability (Go `hasChannelCapability`).
fn has_channel_capability(capabilities: &Value) -> bool {
    capabilities
        .get("experimental")
        .and_then(|e| e.get(CHANNEL_CAPABILITY))
        .is_some()
}

/// Validated channel payload (Go `channelParams` after
/// `parseChannelParams` sanitization).
#[derive(Debug, Clone, PartialEq)]
pub struct ChannelParams {
    /// Payload body, size-bounded.
    pub content: String,
    /// Sanitized meta attributes (reserved/invalid/oversized
    /// entries already dropped), keyed sorted.
    pub meta: BTreeMap<String, String>,
}

impl ChannelParams {
    /// Meta map handed to reply routing: the sanitized attributes
    /// plus the trusted `source` (Go `parseChannelMeta` reads the
    /// rendered element back, `source` included).
    pub fn meta_with_source(&self, source: &str) -> BTreeMap<String, String> {
        let mut meta = self.meta.clone();
        meta.insert("source".to_string(), source.to_string());
        meta
    }
}

/// One validated, rendered channel push ready for server-side
/// injection (Go `EventChannelMessage` payload). Produced only by
/// the reader/interception path in this module — no client wire
/// type can construct or mark one.
#[derive(Debug, Clone, PartialEq)]
pub struct ChannelPush {
    /// Originating server name (trusted config key).
    pub server: String,
    /// The rendered, escaped `<channel>` element to inject.
    pub rendered: String,
    /// Validated payload body.
    pub content: String,
    /// Reply-routing meta (sanitized attributes + `source`).
    pub meta: BTreeMap<String, String>,
}

/// Meta keys must be valid XML names (Go `metaKeyPattern`): a
/// letter or underscore followed by letters, digits, underscores.
fn valid_channel_meta_key(key: &str) -> bool {
    let mut chars = key.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Attribute names the client controls; a server must not override
/// them via meta (Go `reservedMetaKeys`).
const RESERVED_CHANNEL_META_KEYS: [&str; 3] = ["source", "xmlns", "xml"];

/// Validates and sanitizes raw `notifications/claude/channel`
/// params (Go `parseChannelParams`). Fails closed: any structural
/// problem (non-object, unknown fields, empty/oversized content,
/// non-object or non-string-valued meta) returns `None` and the
/// caller drops the notification.
pub fn parse_channel_params(params: &Value) -> Option<ChannelParams> {
    let obj = params.as_object()?;
    for key in obj.keys() {
        if key != "content" && key != "meta" {
            return None;
        }
    }
    let content = obj.get("content")?.as_str()?;
    if content.is_empty() || content.len() > MAX_CHANNEL_CONTENT_BYTES {
        return None;
    }
    let mut meta = BTreeMap::new();
    if let Some(raw_meta) = obj.get("meta") {
        let meta_obj = raw_meta.as_object()?;
        // Go decodes into map[string]string first: any non-string
        // value fails the whole payload, before entry filtering.
        for value in meta_obj.values() {
            if !value.is_string() {
                return None;
            }
        }
        for (key, value) in meta_obj {
            if meta.len() >= MAX_CHANNEL_META_ENTRIES {
                break;
            }
            if !valid_channel_meta_key(key) || RESERVED_CHANNEL_META_KEYS.contains(&key.as_str()) {
                continue;
            }
            let value = value.as_str().expect("string-checked above");
            if value.len() > MAX_CHANNEL_META_VALUE_BYTES {
                continue;
            }
            meta.insert(key.clone(), value.to_string());
        }
    }
    Some(ChannelParams {
        content: content.to_string(),
        meta,
    })
}

/// Escapes text the way Go's `encoding/xml` element/attribute
/// writer does (`EscapeText`): markup-significant characters and
/// quotes become entities, as do tab/newline/CR.
fn escape_xml_text(text: &str, out: &mut String) {
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            _ => out.push(ch),
        }
    }
}

/// Builds the safe `<channel>` element injected into the session
/// (Go `renderChannel`): `source` from the trusted server name,
/// meta attributes in sorted order, body and attribute values
/// escaped so content cannot break out of the element or forge
/// attributes.
pub fn render_channel(source: &str, params: &ChannelParams) -> String {
    let mut out = String::with_capacity(params.content.len() + 64);
    out.push_str("<channel source=\"");
    escape_xml_text(source, &mut out);
    out.push('"');
    for (key, value) in &params.meta {
        out.push(' ');
        out.push_str(key);
        out.push_str("=\"");
        escape_xml_text(value, &mut out);
        out.push('"');
    }
    out.push('>');
    escape_xml_text(&params.content, &mut out);
    out.push_str("</channel>");
    out
}

/// Lifecycle state of one session's channel gate (Go
/// `channelGate`): undecided during capability negotiation
/// (notifications buffered), then open (publish) or closed
/// (drop, fail closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChannelGateState {
    Undecided,
    Open,
    Closed,
}

/// Current time as RFC3339 UTC with millisecond precision, in the
/// shape Go's `time.Time` JSON marshaling produces for
/// `ClientInfo.ConnectedAt` (fraction omitted at zero).
fn now_rfc3339() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format_rfc3339(now.as_secs(), now.subsec_millis())
}

/// Formats unix seconds + milliseconds as RFC3339 UTC
/// (`YYYY-MM-DDTHH:MM:SS[.fff]Z`), the Go `time.Time` wire form.
fn format_rfc3339(secs: u64, millis: u32) -> String {
    let days = (secs / 86_400) as i64;
    let day_secs = secs % 86_400;
    // Civil-from-days (Howard Hinnant's algorithm), epoch shifted
    // so the era starts 0000-03-01.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    let (hour, minute, second) = (day_secs / 3600, (day_secs % 3600) / 60, day_secs % 60);
    if millis == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
    }
}

/// Marks a session's transport exited: fails every pending request
/// with `reason`, wakes exit waiters, and moves the session to
/// Failed unless it is Closed/Disabled. Stale reader/waiter tasks
/// from a previous generation are ignored.
fn mark_exited(session: &ServerSession, generation: u64, reason: String) {
    let pending: Vec<oneshot::Sender<Result<Value, McpError>>> = {
        let mut inner = lock(&session.inner);
        if inner.generation != generation {
            return;
        }
        inner.exited = true;
        if !matches!(inner.state, McpState::Closed | McpState::Disabled) && !inner.shutdown {
            inner.state = McpState::Failed;
            if inner.error.is_none() {
                inner.error = Some(reason.clone());
            }
        }
        inner.pending.drain().map(|(_, tx)| tx).collect()
    };
    for tx in pending {
        let _ = tx.send(Err(McpError::Transport(reason.clone())));
    }
    session.exit_notify.notify_waiters();
}

#[cfg(unix)]
fn signal_target(target: i32, signal: i32) -> std::io::Result<()> {
    if target == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid signal target",
        ));
    }
    // SAFETY: `kill` takes plain ints; no memory is dereferenced.
    let rc = unsafe { libc::kill(target, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(unix)]
fn signal_group(pid: u32, signal: i32) -> std::io::Result<()> {
    let pid_i = i32::try_from(pid)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "pid out of range"))?;
    if pid_i <= 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid pid",
        ));
    }
    signal_target(-pid_i, signal)
}

#[cfg(unix)]
async fn wait_child_exit(
    session: &ServerSession,
    child: &Option<Arc<AsyncMutex<Child>>>,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        // Reap before trusting the exited flag: the reader sets it
        // at EOF while the child may still be an unreaped zombie,
        // and kill(pid, 0) still succeeds on a zombie.
        if let Some(child) = child {
            let mut guard = child.lock().await;
            match guard.try_wait() {
                Ok(Some(_)) => {
                    lock(&session.inner).exited = true;
                    return true;
                }
                Ok(None) => {}
                Err(_) => {
                    lock(&session.inner).exited = true;
                    return true;
                }
            }
        } else if lock(&session.inner).exited || lock(&session.inner).pid.is_none() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Terminates a session's transport: fails pending requests, then
/// delegates the transport-specific teardown (stdio: stdin close
/// then SIGTERM -> SIGKILL the process group, or immediate
/// SIGKILL; HTTP: best-effort DELETE bounded, then GET-stream
/// cancel). Bounded by `timeout` plus a short reap allowance.
async fn terminate_transport(
    session: &Arc<ServerSession>,
    timeout: Duration,
    immediate_kill: bool,
    reason: &str,
) {
    terminate_transport_inner(session, timeout, immediate_kill, reason, None).await;
}

/// [`terminate_transport`] with an optional episode guard on the
/// OAuth handler close (I4): a losing connect episode must not
/// close the handler a winning episode registered meanwhile —
/// that would settle the winner's in-flight flight with
/// `OAuth callback listener closed`. Only when the session's
/// current episode is still `expected_episode` (or no guard is
/// given) is the currently-registered handler closed.
async fn terminate_transport_inner(
    session: &Arc<ServerSession>,
    timeout: Duration,
    immediate_kill: bool,
    reason: &str,
    expected_episode: Option<u64>,
) {
    let pending: Vec<oneshot::Sender<Result<Value, McpError>>> = {
        let mut inner = lock(&session.inner);
        inner.shutdown = true;
        inner.pending.drain().map(|(_, tx)| tx).collect()
    };
    for tx in pending {
        let _ = tx.send(Err(McpError::Transport(reason.to_string())));
    }
    let transport = session.transport.lock().await.take();
    if let Some(transport) = transport {
        transport.teardown(session, timeout, immediate_kill).await;
    }
    // A transport still connecting (no install yet) is cancelled
    // via its pre-install slot so its connect unwinds now.
    if let Some(token) = lock(&session.pending_cancel).take() {
        token.cancel();
    }
    // Settle any in-flight OAuth flight (Go `clearMCPData` closes
    // the handler): the callback listener drops promptly. Guarded
    // on the connect-error path (see `terminate_transport_inner`):
    // a superseded episode leaves the winner's handler alone.
    let close_handler = match expected_episode {
        None => true,
        Some(episode) => lock(&session.inner).episode == episode,
    };
    if close_handler && let Some(handler) = lock(&session.oauth_handler).clone() {
        handler.close();
    }
    // Retire reader/waiter/dispatcher tasks from this generation.
    {
        let mut inner = lock(&session.inner);
        inner.generation += 1;
        inner.exited = true;
    }
    session.exit_notify.notify_waiters();
}

/// Synchronous twin of the async transport teardown (see
/// [`McpManager::terminate_all_sync`]): same pending-drain and
/// generation retirement, then process-group SIGTERM -> SIGKILL
/// with `waitpid` polling instead of the async child waiter. The
/// async reader/waiter tasks observe the bumped generation and
/// stand down; an externally reaped child surfaces there as a
/// waiter error, which that path already treats as exited.
fn terminate_session_sync(session: &Arc<ServerSession>, timeout: Duration) {
    let pending: Vec<oneshot::Sender<Result<Value, McpError>>> = {
        let mut inner = lock(&session.inner);
        inner.shutdown = true;
        inner.state = McpState::Closed;
        // Synchronous teardown cannot take `start_lock`; the
        // episode bump fences in-flight connects instead (their
        // commits discard, their error paths reap transports).
        inner.episode += 1;
        inner.pending.drain().map(|(_, tx)| tx).collect()
    };
    for tx in pending {
        let _ = tx.send(Err(McpError::Transport("server terminated".to_string())));
    }
    // Transport-specific sync teardown (stdio: stdin close +
    // process-group signals with waitpid polling; HTTP: stream
    // cancel). The tokio mutex try-works without a runtime when
    // uncontended; a contended transport is left to its async
    // tasks, which observe the bumped generation below.
    let transport = session
        .transport
        .try_lock()
        .ok()
        .and_then(|mut guard| guard.take());
    if let Some(transport) = transport {
        transport.teardown_sync(session, timeout);
    }
    if let Ok(mut slot) = session.pending_cancel.try_lock()
        && let Some(token) = slot.take()
    {
        token.cancel();
    }
    if let Ok(handler) = session.oauth_handler.try_lock()
        && let Some(handler) = handler.as_ref()
    {
        handler.close();
    }
    {
        let mut inner = lock(&session.inner);
        inner.generation += 1;
        inner.exited = true;
    }
    session.exit_notify.notify_waiters();
}

/// Polls until `pid` is reaped or within `timeout` elapses:
/// `waitpid(WNOHANG)` reaps a zombie we own; `ECHILD` means the
/// async waiter already reaped it (the process is gone either
/// way); `kill(pid, 0)` ESRCH covers the reused-pid gap. Plain
/// `std::thread::sleep` pacing — no runtime involved.
#[cfg(unix)]
fn pid_gone_sync(pid: u32, timeout: Duration) -> bool {
    let Ok(pid_i) = i32::try_from(pid) else {
        return true;
    };
    if pid_i <= 0 {
        return true;
    }
    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: `waitpid` takes plain ints; `status` is a plain
        // int out-param. WNOHANG never blocks.
        let mut status: libc::c_int = 0;
        let rc = unsafe { libc::waitpid(pid_i, &mut status, libc::WNOHANG) };
        if rc == pid_i {
            return true;
        }
        if rc == -1 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ECHILD) {
                return true;
            }
        }
        // SAFETY: signal 0 probes existence only.
        if unsafe { libc::kill(pid_i, 0) } != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ESRCH) {
                return true;
            }
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Sends one message through the live transport, racing the send
/// against the caller token (biased: cancellation wins ties). A
/// cancelled send returns [`McpError::Cancelled`]; the caller
/// (`request`) tears the transport down only when the transport
/// says a mid-flight cancel can corrupt framing (stdio). For HTTP
/// each POST is independent — the token drops the pending waiter
/// and a late response is discarded by pending-map miss.
async fn write_line(
    session: &ServerSession,
    value: &Value,
    token: Option<&CancellationToken>,
) -> Result<(), McpError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|e| McpError::Protocol(format!("failed to serialize message: {e}")))?;
    let Some(transport) = session.transport_arc().await else {
        return Err(McpError::Transport(format!(
            "mcp server '{}' transport is closed",
            session.name
        )));
    };
    let send = transport.send_jsonrpc(bytes);
    tokio::select! {
        biased;
        _ = async {
            match token {
                Some(t) => t.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        } => Err(McpError::Cancelled),
        sent = send => sent,
    }
}

/// Sends one JSON-RPC request and awaits the correlated response.
/// `timeout` bounds only handshake/connect and ping traffic (Go
/// `mcpTimeout` scoping); user-facing calls pass `None` and are
/// bounded solely by the caller token. Cancellation racing the
/// write — or arriving while the writer task is mid-write —
/// tears the transport down so a half-written frame cannot
/// corrupt the session.
async fn request(
    session: &Arc<ServerSession>,
    method: &str,
    params: Value,
    token: Option<&CancellationToken>,
    timeout: Option<Duration>,
) -> Result<Value, McpError> {
    if let Some(token) = token
        && token.is_cancelled()
    {
        return Err(McpError::Cancelled);
    }
    let (id, mut rx) = {
        let mut inner = lock(&session.inner);
        if inner.exited {
            let reason = inner
                .error
                .clone()
                .unwrap_or_else(|| "connection closed".to_string());
            return Err(McpError::Transport(reason));
        }
        let id = inner.next_id;
        inner.next_id += 1;
        let (tx, rx) = oneshot::channel();
        inner.pending.insert(id, tx);
        (id, rx)
    };
    let message = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    // The write phase races the request timeout too (connect-phase
    // list calls carry the session init-budget timeout): a server
    // stalling response headers must not hang the write past the
    // bound. On timeout the pending entry is dropped; stdio also
    // tears down (a queued frame may be partial), HTTP just drops
    // the aborted POST future.
    let write_result = match timeout {
        Some(d) => {
            tokio::select! {
                biased;
                _ = tokio::time::sleep(d) => {
                    lock(&session.inner).pending.remove(&id);
                    let tears = session
                        .transport_arc()
                        .await
                        .is_some_and(|t| t.cancel_tears_down());
                    if tears {
                        session.set_failed_unless_terminal(
                            "call timed out mid-write; transport torn down".to_string(),
                        );
                        terminate_transport(
                            session,
                            Duration::from_secs(1),
                            true,
                            "call timed out mid-write",
                        )
                        .await;
                    }
                    return Err(McpError::Timeout {
                        server: session.name.clone(),
                        timeout: d,
                    });
                }
                r = write_line(session, &message, token) => r,
            }
        }
        None => write_line(session, &message, token).await,
    };
    if let Err(err) = write_result {
        lock(&session.inner).pending.remove(&id);
        if matches!(err, McpError::Cancelled) {
            // Stdio: the frame may be queued or partly written:
            // kill the transport rather than leave corrupt framing
            // live. HTTP: the POST is independent; nothing tears.
            let tears = session
                .transport_arc()
                .await
                .is_some_and(|t| t.cancel_tears_down());
            if tears {
                session.set_failed_unless_terminal(
                    "call cancelled mid-write; transport torn down".to_string(),
                );
                terminate_transport(session, Duration::from_secs(1), true, "write cancelled").await;
            }
        } else if matches!(err, McpError::Transport(_)) {
            // A transport-level send failure (stdio stdin closed,
            // HTTP POST error) closes the session like a stdio
            // exit: pending waiters fail and state lands Failed.
            // (HTTP JSON-RPC error bodies surface as `Rpc` per-call
            // rejections above and do not reach this branch.)
            let generation = lock(&session.inner).generation;
            mark_exited(session, generation, err.to_string());
        }
        return Err(err);
    }
    let response = tokio::select! {
        biased;
        _ = async {
            match token {
                Some(t) => t.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        } => {
            lock(&session.inner).pending.remove(&id);
            let writer_busy = session
                .transport_arc()
                .await
                .is_some_and(|t| t.send_busy());
            if writer_busy {
                // Writer is mid-frame (e.g. blocked on a full pipe
                // to a server that stopped reading): tear the
                // transport down instead of leaving a partial
                // frame queued in the live pipe.
                session.set_failed_unless_terminal(
                    "call cancelled mid-write; transport torn down".to_string(),
                );
                terminate_transport(
                    session,
                    Duration::from_secs(1),
                    true,
                    "call cancelled mid-write",
                )
                .await;
            }
            return Err(McpError::Cancelled);
        }
        _ = async {
            match timeout {
                Some(d) => tokio::time::sleep(d).await,
                None => std::future::pending::<()>().await,
            }
        } => {
            lock(&session.inner).pending.remove(&id);
            return Err(McpError::Timeout {
                server: session.name.clone(),
                timeout: timeout.expect("timeout branch only fires when set"),
            });
        }
        _ = session.exit_notify.notified() => {
            lock(&session.inner).pending.remove(&id);
            // The exit path also fails pending senders; prefer the
            // receiver's transport error when it is already queued.
            match rx.await {
                Ok(Err(err)) => return Err(err),
                _ => {
                    return Err(McpError::Transport(
                        lock(&session.inner)
                            .error
                            .clone()
                            .unwrap_or_else(|| "connection closed".to_string()),
                    ));
                }
            }
        }
        result = &mut rx => {
            match result {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    return Err(McpError::Transport(format!(
                        "connection closed while awaiting '{method}' response"
                    )));
                }
            }
        }
    };
    if let Some(error) = response.get("error") {
        return Err(McpError::Rpc {
            code: error.get("code").and_then(Value::as_i64).unwrap_or(0),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            data: error.get("data").cloned(),
        });
    }
    match response.get("result") {
        Some(result) => Ok(result.clone()),
        None => Err(McpError::Protocol(format!(
            "malformed response to '{method}': missing result"
        ))),
    }
}

struct InitState {
    started: bool,
    armed_at: Option<Instant>,
    in_flight: usize,
    done: watch::Sender<bool>,
    // Kept alive so `send` always has a receiver: a watch send
    // with no receivers fails and does not update the value.
    _done_template: watch::Receiver<bool>,
}

struct ManagerInner {
    sessions: Mutex<HashMap<String, Arc<ServerSession>>>,
    init: Mutex<InitState>,
    /// Init-wait budget in milliseconds (seam for tests; default
    /// [`INIT_WAIT_BUDGET`]). One budget anchors every waiter.
    init_budget_ms: AtomicU64,
    /// HTTP handshake/ping POST header bound in milliseconds
    /// (seam for tests; default [`HTTP_POST_TIMEOUT`]). Shared
    /// Arc with every session this manager creates.
    http_handshake_timeout_ms: Arc<AtomicU64>,
    /// Serializes every mutating lifecycle op (start passes,
    /// `start_single_forced`, `disable_single`, `shutdown_all`):
    /// concurrent callers wait, then re-run only if their configs
    /// differ from the completed pass (single-flight, Go
    /// `Reinitialize`).
    ///
    /// Lock ordering: `start_lock` -> per-session `renew_lock` ->
    /// `SessionInner` mutex (leaf, never held across an await).
    /// `authenticate` takes `auth_lock` (TryLock) before
    /// `start_lock`; no other path takes `auth_lock`, so that
    /// order is uncontended.
    /// `connect` itself acquires neither async lock — start
    /// passes hold `start_lock` across their connect tasks and
    /// the renew path holds `renew_lock` across its connect — and
    /// no path acquires `start_lock` while holding `renew_lock`
    /// (ready/refresh never touch `start_lock`), so the
    /// start-then-renew order cannot deadlock. In-flight renew
    /// connects racing a `start_lock` lifecycle op are fenced by
    /// the episode generation bump instead of lock exclusion.
    start_lock: AsyncMutex<()>,
    /// Fan-out end of the bounded must-deliver channel-push queue
    /// shared by every session of this manager.
    channel_tx: mpsc::Sender<ChannelPush>,
    /// The queue's single receiver, taken by
    /// `subscribe_channel_pushes` (the supervisor's router).
    channel_rx: Mutex<Option<mpsc::Receiver<ChannelPush>>>,
    /// Workspace `--channels` overrides (shared Arc with sessions).
    channel_overrides: Arc<Mutex<Vec<String>>>,
    /// Shared drop counter for full/closed push queue (stats).
    channel_dropped: Arc<AtomicU64>,
    /// Configs of the last completed start_all pass.
    last_started: Mutex<Option<BTreeMap<String, McpServerConfig>>>,
    /// OAuth token saver slot shared with every session (see
    /// [`McpManager::set_oauth_token_saver`]).
    oauth_saver: Arc<Mutex<Option<McpOAuthSaver>>>,
    /// OAuth token clearer slot (see
    /// [`McpManager::set_oauth_token_clearer`]).
    oauth_clearer: Arc<Mutex<Option<McpOAuthClearer>>>,
    /// OAuth flight timeout in milliseconds (test seam; default
    /// [`OAUTH_FLIGHT_TIMEOUT`]). Shared Arc with sessions.
    oauth_flight_timeout_ms: Arc<AtomicU64>,
}

/// Per-workspace MCP manager: owns every server session spawned
/// from the workspace snapshot. Clone shares the same sessions
/// (spawn `start_all` in a background task and call `call_tool`
/// concurrently, as Go's coordinator does).
#[derive(Clone)]
pub struct McpManager {
    workspace_dir: PathBuf,
    inner: Arc<ManagerInner>,
}

impl std::fmt::Debug for McpManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpManager")
            .field("workspace_dir", &self.workspace_dir)
            .field("servers", &self.server_names())
            .finish()
    }
}

impl McpManager {
    /// Creates a manager whose stdio servers run in `workspace_dir`.
    pub fn new(workspace_dir: impl Into<PathBuf>) -> Self {
        let (done, done_template) = watch::channel(false);
        let (channel_tx, channel_rx) = mpsc::channel(CHANNEL_QUEUE_CAPACITY);
        McpManager {
            workspace_dir: workspace_dir.into(),
            inner: Arc::new(ManagerInner {
                sessions: Mutex::new(HashMap::new()),
                init: Mutex::new(InitState {
                    started: false,
                    armed_at: None,
                    in_flight: 0,
                    done,
                    _done_template: done_template,
                }),
                init_budget_ms: AtomicU64::new(INIT_WAIT_BUDGET.as_millis() as u64),
                http_handshake_timeout_ms: Arc::new(AtomicU64::new(
                    HTTP_POST_TIMEOUT.as_millis() as u64
                )),
                start_lock: AsyncMutex::new(()),
                channel_tx,
                channel_rx: Mutex::new(Some(channel_rx)),
                channel_overrides: Arc::new(Mutex::new(Vec::new())),
                channel_dropped: Arc::new(AtomicU64::new(0)),
                last_started: Mutex::new(None),
                oauth_saver: Arc::new(Mutex::new(None)),
                oauth_clearer: Arc::new(Mutex::new(None)),
                oauth_flight_timeout_ms: Arc::new(AtomicU64::new(
                    OAUTH_FLIGHT_TIMEOUT.as_millis() as u64
                )),
            }),
        }
    }

    /// The directory stdio servers are spawned in.
    pub fn workspace_dir(&self) -> &Path {
        &self.workspace_dir
    }

    /// Names of all known servers (any state), sorted.
    pub fn server_names(&self) -> Vec<String> {
        let mut names: Vec<String> = lock(&self.inner.sessions).keys().cloned().collect();
        names.sort();
        names
    }

    fn session(&self, name: &str) -> Option<Arc<ServerSession>> {
        lock(&self.inner.sessions).get(name).cloned()
    }

    /// Current state of a server, if known.
    pub fn state(&self, name: &str) -> Option<McpState> {
        self.session(name).map(|s| s.state_info().0)
    }

    /// Full state snapshot of a server, if known.
    pub fn server_state(&self, name: &str) -> Option<McpServerState> {
        self.session(name).map(|s| s.snapshot())
    }

    /// Whether `name` is currently an active channel server
    /// (Go `ClientInfo.Channel`): opted in via config/`--channels`
    /// AND declared the `claude/channel` capability, excluding
    /// terminal Disabled/Closed sessions (Go clears the recorded
    /// channel flag on disable). Unknown servers are not channels.
    pub fn is_channel_active(&self, name: &str) -> bool {
        self.server_state(name).is_some_and(|state| {
            state.channel_active && !matches!(state.state, McpState::Disabled | McpState::Closed)
        })
    }

    /// Snapshots of every known server, keyed by name.
    pub fn states(&self) -> BTreeMap<String, McpServerState> {
        lock(&self.inner.sessions)
            .iter()
            .map(|(name, s)| (name.clone(), s.snapshot()))
            .collect()
    }

    /// Spawned child pid for a server, if any.
    pub fn pid(&self, name: &str) -> Option<u32> {
        self.session(name).and_then(|s| lock(&s.inner).pid)
    }

    /// Cached (filtered) tool definitions for a server.
    pub fn tools(&self, name: &str) -> Vec<McpToolDef> {
        self.session(name)
            .map(|s| lock(&s.inner).tools.clone())
            .unwrap_or_default()
    }

    /// Cached resource definitions for a server.
    pub fn resources(&self, name: &str) -> Vec<Value> {
        self.session(name)
            .map(|s| lock(&s.inner).resources.clone())
            .unwrap_or_default()
    }

    /// Cached prompt definitions for a server.
    pub fn prompts(&self, name: &str) -> Vec<Value> {
        self.session(name)
            .map(|s| lock(&s.inner).prompts.clone())
            .unwrap_or_default()
    }

    /// Bounded stderr tail retained for a server.
    pub fn stderr_tail(&self, name: &str) -> Vec<String> {
        self.session(name)
            .map(|s| lock(&s.inner).stderr_tail.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Subscribes to server notifications (raw JSON-RPC objects)
    /// for one server. Buffer is broadcast(64); lagging receivers
    /// observe an error and should resubscribe. Channel pushes
    /// (`notifications/claude/channel`) never appear here: the
    /// reader intercepts them for the channel path (Go filters
    /// them from the SDK stream).
    pub fn subscribe_notifications(&self, name: &str) -> Option<broadcast::Receiver<Value>> {
        self.session(name).map(|s| s.notifications.subscribe())
    }

    /// Takes the manager's channel-push receiver (single
    /// consumer): validated pushes from every opted-in, capable
    /// server, in arrival order, over the bounded must-deliver
    /// queue ([`CHANNEL_QUEUE_CAPACITY`]). Returns `None` once
    /// taken — the supervisor's channel router is the consumer;
    /// tests subscribe directly.
    pub fn subscribe_channel_pushes(&self) -> Option<mpsc::Receiver<ChannelPush>> {
        lock(&self.inner.channel_rx).take()
    }

    /// Sets the workspace `--channels` overrides (Go
    /// `Overrides().EnabledChannels`): bare server names or
    /// `server:<name>` entries, ORed with per-server
    /// `channel_enabled` config for opt-in. Seeded by the
    /// Supervisor from the workspace create payload.
    pub fn set_channel_overrides(&self, overrides: Vec<String>) {
        *lock(&self.inner.channel_overrides) = overrides;
    }

    /// Number of channel pushes dropped because the bounded push
    /// queue was full (or its receiver closed) since manager
    /// creation (Go `mustDeliverDropCount` parity).
    pub fn channel_dropped_count(&self) -> u64 {
        self.inner.channel_dropped.load(Ordering::SeqCst)
    }

    // --- Init arming / waiting (Go ArmInit/WaitForInitBudget) ---

    /// Marks initialization expected so waits block until it
    /// completes. Call synchronously before launching `start_all`
    /// in a background task.
    pub fn arm_init(&self) {
        let mut init = lock(&self.inner.init);
        init.started = true;
        init.armed_at = Some(Instant::now());
        let _ = init.done.send(false);
    }

    fn begin_init(&self) {
        let mut init = lock(&self.inner.init);
        if init.in_flight == 0 {
            // A pass starting with nothing in flight is a new
            // episode: re-arm the anchor so its deadline is this
            // pass's start + budget, never a stale armed_at from a
            // previous pass (which would already be in the past
            // once a later config change lands >budget after the
            // first arm and spuriously fail Connecting sessions).
            init.started = true;
            init.armed_at = Some(Instant::now());
            if *init.done.borrow() {
                let _ = init.done.send(false);
            }
        } else if !init.started {
            init.started = true;
            init.armed_at = Some(Instant::now());
        }
        init.in_flight += 1;
    }

    fn end_init(&self) {
        let mut init = lock(&self.inner.init);
        init.in_flight = init.in_flight.saturating_sub(1);
        if init.in_flight == 0 {
            let _ = init.done.send(true);
        }
    }

    /// Overrides the init-wait budget for this manager (seam for
    /// tests; production default is [`INIT_WAIT_BUDGET`]). The
    /// budget anchors one shared deadline per connect episode —
    /// arming/connect time plus this budget — for every waiter.
    pub fn set_init_budget(&self, budget: Duration) {
        self.inner.init_budget_ms.store(
            budget.as_millis().min(u128::from(u64::MAX)) as u64,
            Ordering::SeqCst,
        );
    }

    /// Current init-wait budget.
    pub fn init_budget(&self) -> Duration {
        Duration::from_millis(self.inner.init_budget_ms.load(Ordering::SeqCst))
    }

    /// Overrides the HTTP handshake/ping POST header bound for
    /// sessions created from now on (seam for tests; production
    /// default is [`HTTP_POST_TIMEOUT`]).
    pub fn set_http_handshake_timeout(&self, bound: Duration) {
        self.inner.http_handshake_timeout_ms.store(
            bound.as_millis().min(u128::from(u64::MAX)) as u64,
            Ordering::SeqCst,
        );
    }

    /// Current HTTP handshake/ping POST header bound.
    pub fn http_handshake_timeout(&self) -> Duration {
        Duration::from_millis(self.inner.http_handshake_timeout_ms.load(Ordering::SeqCst))
    }

    /// Waits for in-flight initialization, bounded by `budget`
    /// measured from arming (Go `WaitForInitBudget`): returns Ok
    /// when init completes, when it was never armed, or when the
    /// budget elapses (callers proceed with whatever registered).
    /// Caller cancellation is an error.
    pub async fn wait_for_init_budget(
        &self,
        token: &CancellationToken,
        budget: Duration,
    ) -> Result<(), McpError> {
        let (started, armed_at, mut done_rx) = {
            let init = lock(&self.inner.init);
            (init.started, init.armed_at, init.done.subscribe())
        };
        if !started {
            return Ok(());
        }
        if token.is_cancelled() {
            return Err(McpError::Cancelled);
        }
        if *done_rx.borrow() {
            return Ok(());
        }
        let deadline = armed_at.unwrap_or_else(Instant::now) + budget;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = token.cancelled() => Err(McpError::Cancelled),
            waited = tokio::time::timeout(remaining, done_rx.wait_for(|done| *done)) => {
                match waited {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(_)) => Ok(()),
                    Err(_) => Ok(()),
                }
            }
        }
    }

    /// Waits for initialization with no budget of its own (Go
    /// `WaitForInit`); still bounded by caller cancellation.
    pub async fn wait_for_init(&self, token: &CancellationToken) -> Result<(), McpError> {
        self.wait_for_init_budget(token, Duration::from_secs(3600))
            .await
    }

    // --- Lifecycle ---

    /// Starts every server in the snapshot's `mcp` map: disabled
    /// servers are recorded Disabled, unsupported transports
    /// (e.g. legacy SSE) Failed, OAuth HTTP servers parked in
    /// NeedsAuth, and stdio/HTTP servers connected and
    /// handshaked concurrently. Per-server failures land in the
    /// server's Failed state and do not stop the others (Go
    /// `Initialize` semantics). Servers removed from the snapshot
    /// are torn down; servers whose config changed are restarted;
    /// unchanged Ready servers keep their sessions.
    pub async fn start_all(&self, snapshot: &ConfigSnapshot) {
        self.start_all_with_configs(&mcp_configs_from_snapshot(snapshot))
            .await;
    }

    /// [`McpManager::start_all`] from pre-parsed configs.
    ///
    /// Single-flighted (Go `Reinitialize` in `lifecycle.go`): an
    /// async lock serializes passes, so a concurrent caller waits
    /// for the running pass; it then re-runs only if its configs
    /// differ from the completed pass (or a session is not in its
    /// expected terminal state). Identical concurrent starts
    /// coalesce into one spawn per server.
    pub async fn start_all_with_configs(&self, configs: &BTreeMap<String, McpServerConfig>) {
        let _guard = self.inner.start_lock.lock().await;
        let already = lock(&self.inner.last_started).as_ref() == Some(configs);
        if already && self.all_sessions_satisfied(configs) {
            return;
        }
        self.start_all_inner(configs).await;
        *lock(&self.inner.last_started) = Some(configs.clone());
    }

    /// True when every configured server is in the state a
    /// completed start pass would leave it in (Ready for stdio,
    /// Disabled for disabled, Failed for unsupported transports).
    fn all_sessions_satisfied(&self, configs: &BTreeMap<String, McpServerConfig>) -> bool {
        for (name, config) in configs {
            let Some(session) = self.session(name) else {
                return false;
            };
            let state = session.state_info().0;
            let satisfied = if config.disabled {
                state == McpState::Disabled
            } else if config.is_stdio() {
                state == McpState::Ready
            } else if config.oauth {
                // Parked when no usable token exists anywhere;
                // a usable (even expired) token connects and must
                // land Ready — Go `initClient` parity.
                let usable = config.oauth_token.as_ref().is_some_and(|t| t.has_usable())
                    || lock(&session.inner)
                        .oauth_token
                        .as_ref()
                        .is_some_and(|t| t.has_usable());
                if usable {
                    state == McpState::Ready
                } else {
                    state == McpState::NeedsAuth
                }
            } else if config.is_http() || config.is_sse() {
                state == McpState::Ready
            } else {
                state == McpState::Failed
            };
            if !satisfied {
                return false;
            }
        }
        true
    }

    async fn start_all_inner(&self, configs: &BTreeMap<String, McpServerConfig>) {
        self.begin_init();
        let manager = self.clone();

        // Tear down sessions whose server vanished from config.
        let removed: Vec<Arc<ServerSession>> = {
            let mut sessions = lock(&manager.inner.sessions);
            let names: Vec<String> = sessions
                .keys()
                .filter(|name| !configs.contains_key(*name))
                .cloned()
                .collect();
            names
                .iter()
                .filter_map(|name| sessions.remove(name))
                .collect()
        };
        for session in &removed {
            // Invalidate any in-flight connect on the removed Arc
            // before the first await (episode bump, Go teardown).
            session.bump_episode();
            lock(&session.inner).state = McpState::Closed;
            terminate_transport(session, Duration::from_secs(2), false, "server removed").await;
        }

        let mut handles = Vec::new();
        for (name, config) in configs {
            if let Some(existing) = manager.session(name) {
                let unchanged = existing.config == *config;
                let (state, _) = existing.state_info();
                if unchanged
                    && matches!(
                        state,
                        McpState::Ready | McpState::Connecting | McpState::Disabled
                    )
                {
                    // Token-only snapshot change (config equality
                    // excludes the token): refresh the session's
                    // live token so a later renew sees it.
                    if config.oauth_token.is_some() {
                        let mut inner = lock(&existing.inner);
                        if inner.oauth_token != config.oauth_token {
                            inner.oauth_token.clone_from(&config.oauth_token);
                        }
                        // A fresh snapshot token supersedes an
                        // earlier in-session clear.
                        inner.oauth_token_cleared = false;
                    }
                    continue;
                }
                // Changed config, or a failed session: replace it.
                // Bump the episode first so an in-flight renew
                // connect on the old Arc discards (and reaps) its
                // handshake instead of committing Ready off-map.
                existing.bump_episode();
                lock(&existing.inner).state = McpState::Closed;
                terminate_transport(
                    &existing,
                    Duration::from_secs(2),
                    false,
                    "server restarting",
                )
                .await;
            }

            let session = Arc::new(ServerSession::new(
                name.clone(),
                config.clone(),
                manager.inner.channel_tx.clone(),
                manager.inner.channel_overrides.clone(),
                manager.inner.channel_dropped.clone(),
                manager.inner.http_handshake_timeout_ms.clone(),
                manager.inner.oauth_saver.clone(),
                manager.inner.oauth_clearer.clone(),
                manager.inner.oauth_flight_timeout_ms.clone(),
            ));
            lock(&manager.inner.sessions).insert(name.clone(), Arc::clone(&session));

            if config.disabled {
                session.set_state(McpState::Disabled, None);
                continue;
            }
            if !config.is_stdio() && !config.is_http() && !config.is_sse() {
                let transport = config.effective_transport().to_string();
                let err = McpError::UnsupportedTransport {
                    server: name.clone(),
                    transport,
                };
                if config.oauth {
                    // Go `initClient`: an OAuth server without a
                    // usable token parks in StateNeedsAuth for the
                    // UI to prompt. The OAuth flow is deferred
                    // (module docs), so every OAuth HTTP server is
                    // pending; the transport error stays attached
                    // so the state is never a silent stub.
                    session.set_state(McpState::NeedsAuth, Some(err.to_string()));
                } else {
                    session.set_state(McpState::Failed, Some(err.to_string()));
                }
                eprintln!(
                    "MCP server {name}: unsupported transport (stdio, streamable http and legacy sse are supported)"
                );
                continue;
            }
            if (config.is_http() || config.is_sse()) && config.oauth {
                // Go `initClient`: OAuth without a usable token
                // parks StateNeedsAuth (a structurally invalid
                // stored token is cleared first); a usable token —
                // even expired — connects so the transport can
                // refresh silently or surface NeedsAuth on 401.
                lock(&session.inner)
                    .oauth_token
                    .clone_from(&config.oauth_token);
                let usable = config.oauth_token.as_ref().is_some_and(|t| t.has_usable());
                if !usable {
                    if config.oauth_token.is_some() {
                        self.clear_oauth_token_stored(name);
                    }
                    session.set_state(McpState::NeedsAuth, None);
                    continue;
                }
            }
            if config.is_stdio() && config.command.trim().is_empty() {
                session.set_state(
                    McpState::Failed,
                    Some("mcp stdio config requires a non-empty 'command' field".to_string()),
                );
                continue;
            }
            if (config.is_http() || config.is_sse()) && config.url.trim().is_empty() {
                // Go `init.go` texts: http branch mirrors the stdio
                // command wording; sse is Go's exact MCPSSE error.
                let msg = if config.is_sse() {
                    "mcp sse config requires a non-empty 'url' field"
                } else {
                    "mcp http config requires a non-empty 'url' field"
                };
                session.set_state(McpState::Failed, Some(msg.to_string()));
                continue;
            }

            let connect_session = Arc::clone(&session);
            let dir = manager.workspace_dir.clone();
            let budget = manager.init_budget();
            handles.push(tokio::spawn(async move {
                let token = CancellationToken::new();
                if let Err(err) = connect(&connect_session, &dir, &token, budget, false).await {
                    eprintln!(
                        "MCP server {} failed to initialize: {err}",
                        connect_session.name
                    );
                }
            }));
        }
        for handle in handles {
            let _ = handle.await;
        }
        manager.end_init();
    }

    /// Shuts down every session: closes stdin and escalates
    /// SIGTERM -> SIGKILL to each process group within `timeout`
    /// (concurrently), reaping every child before returning.
    /// Sessions end in the Closed state.
    pub async fn shutdown_all(&self, timeout: Duration) {
        // Serialized with start passes/forced starts: a pass in
        // flight lands (and registers) its sessions first, then
        // shutdown drains every one of them — no session can be
        // inserted after the drain and orphan its process.
        let _guard = self.inner.start_lock.lock().await;
        let sessions: Vec<Arc<ServerSession>> = {
            let mut map = lock(&self.inner.sessions);
            map.drain().map(|(_, s)| s).collect()
        };
        // Stash drained sessions under Closed state for post-hoc
        // inspection via server_state on a cloned manager? The
        // map is the registry; keep entries but closed so callers
        // can still read pid/state after shutdown.
        {
            let mut map = lock(&self.inner.sessions);
            for session in &sessions {
                map.insert(session.name.clone(), Arc::clone(session));
            }
        }
        let mut handles = Vec::new();
        for session in sessions {
            session.bump_episode();
            lock(&session.inner).state = McpState::Closed;
            handles.push(tokio::spawn(async move {
                terminate_transport(&session, timeout, false, "server shut down").await;
            }));
        }
        for handle in handles {
            let _ = handle.await;
        }
        *lock(&self.inner.last_started) = None;
        let mut init = lock(&self.inner.init);
        init.started = false;
        let _ = init.done.send(true);
    }

    /// Synchronous bounded teardown of every session, callable
    /// from a plain thread with no async runtime (workspace
    /// delete/teardown must reap owned subprocesses even when no
    /// runtime is current to spawn the async shutdown on). Fails
    /// pending requests, best-effort closes stdin, then escalates
    /// SIGTERM -> SIGKILL to each process group, polling
    /// `waitpid(WNOHANG)` with `std::thread::sleep` until the
    /// child is reaped (or already reaped by the async waiter).
    /// Sessions end Closed; bounded by `timeout` plus a short
    /// reap allowance, like [`McpManager::shutdown_all`].
    pub fn terminate_all_sync(&self, timeout: Duration) {
        let sessions: Vec<Arc<ServerSession>> =
            lock(&self.inner.sessions).values().cloned().collect();
        for session in &sessions {
            terminate_session_sync(session, timeout);
        }
        *lock(&self.inner.last_started) = None;
        let mut init = lock(&self.inner.init);
        init.started = false;
        let _ = init.done.send(true);
    }

    // --- Ready gate with init wait + lazy renew ---

    async fn ready_session(
        &self,
        name: &str,
        token: &CancellationToken,
    ) -> Result<Arc<ServerSession>, McpError> {
        // Go `getOrRenewClient` parity: no registered session (or
        // a refresh-killed dead one) is not-available immediately,
        // without spending the init budget waiting.
        let Some(session) = self.session(name) else {
            return Err(McpError::NotAvailable(name.to_string()));
        };
        if session.is_dead() {
            return Err(McpError::NotAvailable(name.to_string()));
        }
        // One anchored deadline for this whole wait: the init
        // budget measured from arming/connect start, never a fresh
        // budget per stage (generation/I2).
        self.wait_for_init_budget(token, self.init_budget()).await?;
        let Some(session) = self.session(name) else {
            return Err(McpError::NotAvailable(name.to_string()));
        };
        if session.is_dead() {
            return Err(McpError::NotAvailable(name.to_string()));
        }
        let entry_generation = lock(&session.inner).generation;
        loop {
            let (state, error) = session.state_info();
            match state {
                McpState::Ready => {
                    // Fast path (Go getOrRenewClient): ping the
                    // live session bounded by mcpTimeout; a failed
                    // ping falls through to the single renew below.
                    match ping_session(&session, token).await {
                        Ok(()) => return Ok(session),
                        Err(_) if token.is_cancelled() => return Err(McpError::Cancelled),
                        Err(_) => break,
                    }
                }
                McpState::Disabled => return Err(McpError::Disabled(name.to_string())),
                McpState::NeedsAuth => {
                    return Err(McpError::NotReady {
                        server: name.to_string(),
                        state,
                        error,
                    });
                }
                McpState::Closed => return Err(McpError::NotAvailable(name.to_string())),
                McpState::Connecting => {
                    if token.is_cancelled() {
                        return Err(McpError::Cancelled);
                    }
                    let deadline = lock(&session.inner)
                        .connect_deadline
                        .unwrap_or_else(|| Instant::now() + self.init_budget());
                    if Instant::now() >= deadline {
                        return Err(McpError::NotReady {
                            server: name.to_string(),
                            state,
                            error,
                        });
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                McpState::Failed => break,
            }
        }
        // Renew once (Go getOrRenewClient), serialized per server
        // so concurrent callers cannot race a rebuild. Lock
        // acquisition races the caller token.
        if session.is_dead() {
            return Err(McpError::NotAvailable(name.to_string()));
        }
        // OAuth sessions renew through connect too (the handler
        // refreshes/parks NeedsAuth as needed); NeedsAuth itself
        // returned above, so this never storms a parked server.
        let connectable =
            session.config.is_stdio() || session.config.is_http() || session.config.is_sse();
        if !connectable || session.config.disabled {
            let (state, error) = session.state_info();
            return Err(McpError::NotReady {
                server: name.to_string(),
                state,
                error,
            });
        }
        let _guard = tokio::select! {
            biased;
            _ = token.cancelled() => {
                return Err(McpError::Cancelled);
            }
            guard = session.renew_lock.lock() => guard,
        };
        // Recheck under the lock: another caller may have renewed
        // (new generation, healthy ping) while we waited.
        let state = session.state_info().0;
        match state {
            McpState::Disabled => return Err(McpError::Disabled(name.to_string())),
            McpState::Failed if session.is_dead() => {
                return Err(McpError::NotAvailable(name.to_string()));
            }
            McpState::Closed => return Err(McpError::NotAvailable(name.to_string())),
            McpState::Ready if lock(&session.inner).generation != entry_generation => {
                match ping_session(&session, token).await {
                    Ok(()) => return Ok(Arc::clone(&session)),
                    Err(_) if token.is_cancelled() => return Err(McpError::Cancelled),
                    Err(_) => {}
                }
            }
            McpState::Connecting => {
                // A connect we do not own (start_all) is in flight:
                // wait it out under its anchored deadline, then
                // fall through to renew if it did not land Ready.
                let deadline = lock(&session.inner)
                    .connect_deadline
                    .unwrap_or_else(|| Instant::now() + self.init_budget());
                while session.state_info().0 == McpState::Connecting
                    && Instant::now() < deadline
                    && !token.is_cancelled()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if token.is_cancelled() {
                    return Err(McpError::Cancelled);
                }
                if session.state_info().0 == McpState::Ready
                    && matches!(ping_session(&session, token).await, Ok(()))
                {
                    return Ok(Arc::clone(&session));
                }
            }
            _ => {}
        }
        // Replace the transport: kill the old process group first
        // (a wedged-but-alive server must not survive the renew),
        // then reconnect under a fresh anchored deadline.
        terminate_transport(&session, Duration::from_secs(1), true, "session renew").await;
        connect(
            &session,
            &self.workspace_dir,
            token,
            self.init_budget(),
            false,
        )
        .await?;
        let (state, error) = session.state_info();
        if state == McpState::Ready {
            Ok(Arc::clone(&session))
        } else {
            Err(McpError::NotReady {
                server: name.to_string(),
                state,
                error,
            })
        }
    }

    // --- MCP surfaces ---

    /// Calls a tool on a server. Waits for init within
    /// [`INIT_WAIT_BUDGET`], lazily renews a failed session once,
    /// and returns the folded result (Go `RunTool` minus the T2
    /// cap/registry layers).
    pub async fn call_tool(
        &self,
        server: &str,
        tool: &str,
        args: &Value,
        token: &CancellationToken,
    ) -> Result<McpToolResult, McpError> {
        let session = self.ready_session(server, token).await?;
        let arguments = match args {
            Value::Null => json!({}),
            Value::Object(_) => args.clone(),
            _ => {
                return Err(McpError::Protocol(
                    "error parsing parameters: arguments must be a JSON object".to_string(),
                ));
            }
        };
        let params = json!({"name": tool, "arguments": arguments});
        let result = request(&session, "tools/call", params, Some(token), None).await?;
        Ok(tool_result_from_call(&result))
    }

    /// Lists tools fresh from the server, updates the filtered
    /// cache, and returns the advertised definitions.
    pub async fn list_tools(
        &self,
        server: &str,
        token: &CancellationToken,
    ) -> Result<Vec<McpToolDef>, McpError> {
        let session = self.ready_session(server, token).await?;
        fetch_tools(&session, token).await
    }

    /// Lists resources, updating the cache. Servers that do not
    /// advertise resources (or answer method-not-found) yield an
    /// empty list, mirroring Go `getResources`.
    pub async fn list_resources(
        &self,
        server: &str,
        token: &CancellationToken,
    ) -> Result<Vec<Value>, McpError> {
        let session = self.ready_session(server, token).await?;
        fetch_resources(&session, token).await
    }

    /// Reads one resource's contents (raw content objects).
    pub async fn read_resource(
        &self,
        server: &str,
        uri: &str,
        token: &CancellationToken,
    ) -> Result<Vec<Value>, McpError> {
        let session = self.ready_session(server, token).await?;
        let result = request(
            &session,
            "resources/read",
            json!({"uri": uri}),
            Some(token),
            None,
        )
        .await?;
        parse_array(&result, "contents")
    }

    /// Lists prompts, updating the cache. Servers that do not
    /// advertise prompts yield an empty list (Go `getPrompts`).
    pub async fn list_prompts(
        &self,
        server: &str,
        token: &CancellationToken,
    ) -> Result<Vec<Value>, McpError> {
        let session = self.ready_session(server, token).await?;
        fetch_prompts(&session, token).await
    }

    /// Gets one prompt with JSON-object arguments (raw result).
    pub async fn get_prompt(
        &self,
        server: &str,
        prompt: &str,
        args: &Value,
        token: &CancellationToken,
    ) -> Result<McpPromptResult, McpError> {
        let session = self.ready_session(server, token).await?;
        let arguments = match args {
            Value::Null => json!({}),
            Value::Object(_) => args.clone(),
            _ => {
                return Err(McpError::Protocol(
                    "error parsing parameters: arguments must be a JSON object".to_string(),
                ));
            }
        };
        let result = request(
            &session,
            "prompts/get",
            json!({"name": prompt, "arguments": arguments}),
            Some(token),
            None,
        )
        .await?;
        Ok(McpPromptResult {
            description: result
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_string),
            messages: parse_array(&result, "messages")?,
        })
    }

    /// Gets one prompt with string arguments and returns only the
    /// user-role text messages (Go `GetPromptMessages`).
    pub async fn get_prompt_messages_text(
        &self,
        server: &str,
        prompt: &str,
        args: &Value,
        token: &CancellationToken,
    ) -> Result<Vec<String>, McpError> {
        let result = self.get_prompt(server, prompt, args, token).await?;
        let mut texts = Vec::new();
        for message in &result.messages {
            if message.get("role").and_then(Value::as_str) != Some("user") {
                continue;
            }
            if let Some(content) = message.get("content")
                && content.get("type").and_then(Value::as_str) == Some("text")
            {
                texts.push(get_str(content, "text").to_string());
            }
        }
        Ok(texts)
    }

    // --- Management surface (Task 3) ---

    /// Refreshes one server's tools cache from its live session
    /// (Go `RefreshTools`): serialized with session renewal under
    /// the per-server renew lock; no live session is a silent
    /// no-op. Success re-stamps `connected_at` (Go
    /// `updateState(StateConnected)`); failure closes the session
    /// out (see `fail_session_after_refresh`). Errors never
    /// propagate (the Go endpoint answers 200 for every known
    /// workspace).
    pub async fn refresh_tools(&self, server: &str, token: &CancellationToken) {
        let Some(session) = self.session(server) else {
            return;
        };
        if session.state_info().0 != McpState::Ready {
            return;
        }
        let _guard = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            guard = session.renew_lock.lock() => guard,
        };
        if self
            .session(server)
            .is_none_or(|current| !Arc::ptr_eq(&session, &current))
            || session.state_info().0 != McpState::Ready
        {
            return;
        }
        match fetch_tools(&session, token).await {
            Ok(_) => lock(&session.inner).connected_at = Some(now_rfc3339()),
            Err(err) => {
                eprintln!("MCP server {server} failed to refresh tools: {err}");
                fail_session_after_refresh(&session, &err).await;
            }
        }
    }

    /// Refreshes one server's prompts cache (Go `RefreshPrompts`);
    /// see [`McpManager::refresh_tools`] for the no-op/error
    /// contract.
    pub async fn refresh_prompts(&self, server: &str, token: &CancellationToken) {
        let Some(session) = self.session(server) else {
            return;
        };
        if session.state_info().0 != McpState::Ready {
            return;
        }
        let _guard = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            guard = session.renew_lock.lock() => guard,
        };
        if self
            .session(server)
            .is_none_or(|current| !Arc::ptr_eq(&session, &current))
            || session.state_info().0 != McpState::Ready
        {
            return;
        }
        match fetch_prompts(&session, token).await {
            Ok(_) => lock(&session.inner).connected_at = Some(now_rfc3339()),
            Err(err) => {
                eprintln!("MCP server {server} failed to refresh prompts: {err}");
                fail_session_after_refresh(&session, &err).await;
            }
        }
    }

    /// Refreshes one server's resources cache (Go
    /// `RefreshResources`); see [`McpManager::refresh_tools`] for
    /// the no-op/error contract.
    pub async fn refresh_resources(&self, server: &str, token: &CancellationToken) {
        let Some(session) = self.session(server) else {
            return;
        };
        if session.state_info().0 != McpState::Ready {
            return;
        }
        let _guard = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            guard = session.renew_lock.lock() => guard,
        };
        if self
            .session(server)
            .is_none_or(|current| !Arc::ptr_eq(&session, &current))
            || session.state_info().0 != McpState::Ready
        {
            return;
        }
        match fetch_resources(&session, token).await {
            Ok(_) => lock(&session.inner).connected_at = Some(now_rfc3339()),
            Err(err) => {
                eprintln!("MCP server {server} failed to refresh resources: {err}");
                fail_session_after_refresh(&session, &err).await;
            }
        }
    }

    /// Starts one server even when its config entry is disabled
    /// (Go `InitializeSingleForced`; the stored session config
    /// carries `disabled: false` so the ready gate and later
    /// renewals accept it). An already-Ready session with the
    /// same effective config is left running; any other existing
    /// session is torn down and replaced. OAuth HTTP servers
    /// park in NeedsAuth and report Ok (Go's no-token path);
    /// other non-stdio transports and empty stdio commands fail
    /// with the session left in Failed.
    pub async fn start_single_forced(
        &self,
        name: &str,
        config: &McpServerConfig,
        token: &CancellationToken,
    ) -> Result<(), McpError> {
        // Serialized with start passes for the whole
        // check->terminate->replace->connect sequence: a
        // concurrent start_all pass either completes first (and
        // this call sees its Ready session) or waits and sees
        // this call's session — never two live processes for one
        // server slot, never an off-map orphan (the loser Arc
        // keeps running unreachable in the pre-fix race).
        let _guard = self.inner.start_lock.lock().await;
        let mut forced = config.clone();
        forced.disabled = false;
        if let Some(existing) = self.session(name) {
            if existing.config == forced && existing.state_info().0 == McpState::Ready {
                return Ok(());
            }
            // Fence any in-flight renew connect on the old Arc
            // before tearing it down.
            existing.bump_episode();
            lock(&existing.inner).state = McpState::Closed;
            terminate_transport(
                &existing,
                Duration::from_secs(2),
                false,
                "server restarting",
            )
            .await;
            // Remove only if the map still points at this Arc.
            let mut sessions = lock(&self.inner.sessions);
            if sessions
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(current, &existing))
            {
                sessions.remove(name);
            }
        }
        let session = Arc::new(ServerSession::new(
            name.to_string(),
            forced.clone(),
            self.inner.channel_tx.clone(),
            self.inner.channel_overrides.clone(),
            self.inner.channel_dropped.clone(),
            self.inner.http_handshake_timeout_ms.clone(),
            self.inner.oauth_saver.clone(),
            self.inner.oauth_clearer.clone(),
            self.inner.oauth_flight_timeout_ms.clone(),
        ));
        lock(&self.inner.sessions).insert(name.to_string(), Arc::clone(&session));
        if !forced.is_stdio() && !forced.is_http() && !forced.is_sse() {
            let err = McpError::UnsupportedTransport {
                server: name.to_string(),
                transport: forced.effective_transport().to_string(),
            };
            if forced.oauth {
                session.set_state(McpState::NeedsAuth, Some(err.to_string()));
                return Ok(());
            }
            session.set_state(McpState::Failed, Some(err.to_string()));
            return Err(err);
        }
        if (forced.is_http() || forced.is_sse()) && forced.oauth {
            // Go's no-token path: park NeedsAuth and report Ok;
            // a usable token falls through to the connect below.
            lock(&session.inner)
                .oauth_token
                .clone_from(&forced.oauth_token);
            let usable = forced.oauth_token.as_ref().is_some_and(|t| t.has_usable());
            if !usable {
                if forced.oauth_token.is_some() {
                    self.clear_oauth_token_stored(name);
                }
                session.set_state(McpState::NeedsAuth, None);
                return Ok(());
            }
        }
        if (forced.is_http() || forced.is_sse()) && forced.url.trim().is_empty() {
            let msg = if forced.is_sse() {
                "mcp sse config requires a non-empty 'url' field"
            } else {
                "mcp http config requires a non-empty 'url' field"
            };
            let err = McpError::InvalidConfig(msg.to_string());
            session.set_state(McpState::Failed, Some(err.to_string()));
            return Err(err);
        }
        if forced.is_stdio() && forced.command.trim().is_empty() {
            let err = McpError::InvalidConfig(
                "mcp stdio config requires a non-empty 'command' field".to_string(),
            );
            session.set_state(McpState::Failed, Some(err.to_string()));
            return Err(err);
        }
        connect(
            &session,
            &self.workspace_dir,
            token,
            self.init_budget(),
            false,
        )
        .await?;
        Ok(())
    }

    /// Disables one server (Go `DisableSingle`): tears its
    /// transport down, clears the tools/prompts/resources
    /// caches, and parks it in Disabled. Unknown names get a
    /// Disabled placeholder session (Go records the state too),
    /// so the states endpoint shows the toggle.
    pub async fn disable_single(&self, name: &str) {
        // Serialized with start passes/forced starts (the whole
        // check->teardown->park sequence), and the episode bump
        // below fences renew connects that hold no start_lock:
        // Go `DisableSingle` teardown bumps the generation so an
        // in-flight init cannot resurrect the server. The bump
        // lands synchronously before the first await.
        let _guard = self.inner.start_lock.lock().await;
        let session = self.session(name).unwrap_or_else(|| {
            let session = Arc::new(ServerSession::new(
                name.to_string(),
                McpServerConfig::default(),
                self.inner.channel_tx.clone(),
                self.inner.channel_overrides.clone(),
                self.inner.channel_dropped.clone(),
                self.inner.http_handshake_timeout_ms.clone(),
                self.inner.oauth_saver.clone(),
                self.inner.oauth_clearer.clone(),
                self.inner.oauth_flight_timeout_ms.clone(),
            ));
            lock(&self.inner.sessions).insert(name.to_string(), Arc::clone(&session));
            session
        });
        // Park Disabled synchronously with the episode bump,
        // BEFORE the terminate await (Go `DisableSingle`:
        // teardown + `StateDisabled` with no await between, as
        // every other fence here already does). A renew connect
        // entering during the terminate window then sees the
        // terminal state at episode entry and refuses — it can
        // no longer bump itself into currency after our bump
        // and commit Ready over the park (or strand a live pid
        // the snapshot-pid terminate below never sees). Cache
        // clears ride the same lock hold so defs vanish with
        // the park.
        {
            let mut inner = lock(&session.inner);
            inner.episode += 1;
            inner.state = McpState::Disabled;
            inner.error = None;
            inner.shutdown = false;
            inner.tools.clear();
            inner.prompts.clear();
            inner.resources.clear();
        }
        terminate_transport(&session, Duration::from_secs(2), false, "server disabled").await;
        // Preserve the pre-fix final flag semantics (parked
        // Disabled with shutdown cleared); the terminal state
        // above — not this flag — is the fence during the
        // terminate window.
        lock(&session.inner).shutdown = false;
    }

    /// Servers parked in NeedsAuth, as `(name, config url)` pairs
    /// sorted by name (Go `PendingAuthMCPs`).
    pub fn pending_auth(&self) -> Vec<(String, String)> {
        let mut pending: Vec<(String, String)> = lock(&self.inner.sessions)
            .iter()
            .filter(|(_, s)| s.state_info().0 == McpState::NeedsAuth)
            .map(|(name, s)| (name.clone(), s.config.url.clone()))
            .collect();
        pending.sort();
        pending
    }

    /// Current OAuth authorization URL for a server (Go
    /// `MCPAuthURL`): the URL recorded by the in-progress flight,
    /// empty when no flight is running. The supervisor never opens
    /// it (Go's server topology suppresses the browser the same
    /// way) — the TUI opens it on the user's machine.
    pub fn auth_url(&self, name: &str) -> String {
        self.session(name)
            .and_then(|s| lock(&s.oauth_handler).clone())
            .map(|h| h.auth_url())
            .unwrap_or_default()
    }

    /// Installs the OAuth token saver shared by every session
    /// (production: the supervisor wires the registry snapshot
    /// write-back `mcp.<name>.oauth_token` + config-changed
    /// publish; tests install a spy).
    pub fn set_oauth_token_saver(&self, saver: McpOAuthSaver) {
        *lock(&self.inner.oauth_saver) = Some(saver);
    }

    /// Installs the OAuth token clearer (removes the stored token
    /// known to be invalid; production: snapshot field removal).
    pub fn set_oauth_token_clearer(&self, clearer: McpOAuthClearer) {
        *lock(&self.inner.oauth_clearer) = Some(clearer);
    }

    /// Overrides the OAuth flight timeout (test seam; default
    /// [`OAUTH_FLIGHT_TIMEOUT`]).
    pub fn set_oauth_flight_timeout(&self, timeout: Duration) {
        self.inner
            .oauth_flight_timeout_ms
            .store(timeout.as_millis() as u64, Ordering::SeqCst);
    }

    /// Removes the stored token for `name` through the clearer
    /// slot (Go `clearOAuthToken`), if one is wired.
    fn clear_oauth_token_stored(&self, name: &str) {
        if let Some(clearer) = lock(&self.inner.oauth_clearer).clone() {
            clearer(name);
        }
    }

    /// Runs the user-triggered OAuth flow for one server (Go
    /// `BeginAuth`): an interactive connect whose 401 starts the
    /// single authorization flight (browser suppressed — the
    /// caller surfaces `auth_url`), persists the token through
    /// the saver, and lands Ready without a restart.
    ///
    /// Concurrency parity with Go: acquisition is a TryLock — a
    /// second concurrent caller fails immediately with
    /// `mcp '<name>' already has an authentication in progress`
    /// (never waits, never starts a second flight). There is no
    /// Ready shortcut: Go always runs `runAuthFlow`, so a
    /// Ready-but-revoked server re-authenticates here too. The
    /// flow also holds `start_lock`, serializing it against
    /// start passes so a racing pass cannot replace the session
    /// (and close this flight's handler) mid-authentication.
    /// Errors carry Go's `mcp '<name>' ...` texts for the auth
    /// endpoint validation; flight failures park `NeedsAuth`.
    pub async fn authenticate(
        &self,
        name: &str,
        token: &CancellationToken,
    ) -> Result<(), McpError> {
        let session = match self.session(name) {
            Some(session) => session,
            None => {
                let config = lock(&self.inner.last_started)
                    .as_ref()
                    .and_then(|configs| configs.get(name).cloned())
                    .ok_or_else(|| McpError::UnknownServer(name.to_string()))?;
                let session = Arc::new(ServerSession::new(
                    name.to_string(),
                    config,
                    self.inner.channel_tx.clone(),
                    self.inner.channel_overrides.clone(),
                    self.inner.channel_dropped.clone(),
                    self.inner.http_handshake_timeout_ms.clone(),
                    self.inner.oauth_saver.clone(),
                    self.inner.oauth_clearer.clone(),
                    self.inner.oauth_flight_timeout_ms.clone(),
                ));
                lock(&self.inner.sessions).insert(name.to_string(), Arc::clone(&session));
                session
            }
        };
        if !(session.config.oauth && (session.config.is_http() || session.config.is_sse())) {
            return Err(McpError::InvalidConfig(format!(
                "mcp '{name}' does not use OAuth authentication"
            )));
        }
        if token.is_cancelled() {
            return Err(McpError::Cancelled);
        }
        // Go `BeginAuth` TryLock (`init.go:893-895`): a concurrent
        // authentication is an immediate error, not a wait and not
        // a silent second flight. Taken before `start_lock` so a
        // concurrent second caller errors immediately even though
        // the winner must still serialize against start passes;
        // no other path takes both locks, so the order cannot
        // deadlock.
        let _auth_guard = match session.auth_lock.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                return Err(McpError::InvalidConfig(format!(
                    "mcp '{name}' already has an authentication in progress"
                )));
            }
        };
        let _start_guard = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(McpError::Cancelled),
            guard = self.inner.start_lock.lock() => guard,
        };
        if session.config.disabled {
            // Go AuthenticateMCP connects through a fresh
            // forced-style session; mirror by swapping in a
            // disabled=false twin under the same name.
            let mut forced = session.config.clone();
            forced.disabled = false;
            forced
                .oauth_token
                .clone_from(&lock(&session.inner).oauth_token);
            let replacement = Arc::new(ServerSession::new(
                name.to_string(),
                forced,
                self.inner.channel_tx.clone(),
                self.inner.channel_overrides.clone(),
                self.inner.channel_dropped.clone(),
                self.inner.http_handshake_timeout_ms.clone(),
                self.inner.oauth_saver.clone(),
                self.inner.oauth_clearer.clone(),
                self.inner.oauth_flight_timeout_ms.clone(),
            ));
            lock(&self.inner.sessions).insert(name.to_string(), Arc::clone(&replacement));
            return connect(
                &replacement,
                &self.workspace_dir,
                token,
                self.init_budget(),
                true,
            )
            .await;
        }
        connect(
            &session,
            &self.workspace_dir,
            token,
            self.init_budget(),
            true,
        )
        .await
    }
}

/// Closes a session out after a failed refresh, mirroring Go
/// `updateState(StateError, err, session, Counts{})`: every
/// cache (tools/prompts/resources) is cleared so counts read
/// zero, the transport is killed (process group reaped), and the
/// session parks in Failed with the fetch error — still visible
/// in states, but dead for calls (`session.is_dead()`, matching
/// Go's removal from the sessions registry) until a fresh start
/// pass replaces it.
async fn fail_session_after_refresh(session: &Arc<ServerSession>, err: &McpError) {
    // Never overwrite a terminal lifecycle state: a disable (or
    // shutdown) that landed while the refresh fetch was in flight
    // owns the session state — this close-out must not resurrect
    // it as Failed (the pre-fix unconditional `set_state` did).
    // Checked both before tearing down and again at the commit,
    // since the state can move during the terminate await.
    if !matches!(
        lock(&session.inner).state,
        McpState::Ready | McpState::Connecting
    ) {
        return;
    }
    {
        let mut inner = lock(&session.inner);
        inner.tools.clear();
        inner.prompts.clear();
        inner.resources.clear();
    }
    // Dedicated dead marker (see `ServerSession::refresh_killed`):
    // set here and nowhere else, so write-cancel teardowns that
    // also set `shutdown` still renew on the next call.
    session.refresh_killed.store(true, Ordering::SeqCst);
    terminate_transport(session, Duration::from_secs(1), true, "refresh failed").await;
    {
        let mut inner = lock(&session.inner);
        if matches!(inner.state, McpState::Ready | McpState::Connecting) {
            inner.state = McpState::Failed;
            inner.error = Some(err.to_string());
        }
    }
}

/// Lists tools on a live session (no ready/renew gate: the
/// caller owns readiness) and refreshes the filtered cache.
async fn fetch_tools(
    session: &Arc<ServerSession>,
    token: &CancellationToken,
) -> Result<Vec<McpToolDef>, McpError> {
    let result = request(session, "tools/list", json!({}), Some(token), None).await?;
    let tools = parse_defs(&result, "tools")?;
    let tools = filter_tools(&session.config, tools);
    lock(&session.inner).tools = tools.clone();
    Ok(tools)
}

/// Lists resources on a live session, updating the cache.
/// Servers without the resources capability (or answering
/// method-not-found) yield an empty list.
async fn fetch_resources(
    session: &Arc<ServerSession>,
    token: &CancellationToken,
) -> Result<Vec<Value>, McpError> {
    if lock(&session.inner).capabilities.get("resources").is_none() {
        return Ok(Vec::new());
    }
    let result = match request(session, "resources/list", json!({}), Some(token), None).await {
        Ok(v) => v,
        Err(e) if e.is_method_not_found() => {
            eprintln!(
                "MCP server {} does not support resources/list: {e}",
                session.name
            );
            return Ok(Vec::new());
        }
        Err(e) => return Err(e),
    };
    let resources = parse_array(&result, "resources")?;
    lock(&session.inner).resources = resources.clone();
    Ok(resources)
}

/// Lists prompts on a live session, updating the cache. Servers
/// without the prompts capability yield an empty list.
async fn fetch_prompts(
    session: &Arc<ServerSession>,
    token: &CancellationToken,
) -> Result<Vec<Value>, McpError> {
    if lock(&session.inner).capabilities.get("prompts").is_none() {
        return Ok(Vec::new());
    }
    let result = request(session, "prompts/list", json!({}), Some(token), None).await?;
    let prompts = parse_array(&result, "prompts")?;
    lock(&session.inner).prompts = prompts.clone();
    Ok(prompts)
}

fn parse_array(result: &Value, key: &str) -> Result<Vec<Value>, McpError> {
    match result.get(key) {
        Some(Value::Array(items)) => Ok(items.clone()),
        Some(_) => Err(McpError::Protocol(format!(
            "malformed response: '{key}' is not an array"
        ))),
        None => Ok(Vec::new()),
    }
}

fn parse_defs(result: &Value, key: &str) -> Result<Vec<McpToolDef>, McpError> {
    Ok(parse_array(result, key)?
        .iter()
        .map(McpToolDef::from_value)
        .collect())
}

// --- Connection establishment (spawn + initialize handshake) ---

#[cfg(unix)]
fn expand_tilde(command: &str) -> String {
    // Go spawns `home.Long(command)`: a leading `~/` expands to the
    // user's home directory.
    if let Some(rest) = command.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty())
    {
        return Path::new(&home).join(rest).display().to_string();
    }
    command.to_string()
}

#[cfg(unix)]
fn nul_error(command: &str, args: &[String], env: &BTreeMap<String, String>) -> Option<String> {
    if command.contains('\0') {
        return Some("command contains a NUL byte".to_string());
    }
    for arg in args {
        if arg.contains('\0') {
            return Some("argument contains a NUL byte".to_string());
        }
    }
    for (key, value) in env {
        if key.contains('\0') || value.contains('\0') {
            return Some(format!("environment variable {key:?} contains a NUL byte"));
        }
    }
    None
}

/// Expands `$VAR`/`${VAR}` references from the process
/// environment for a spawn field (command, an arg, an env value),
/// mirroring Go's shell variable resolver
/// (`internal/config/resolve.go`) for the resolvable subset:
///
/// - `$VAR` and `${VAR}` expand from the process env; unresolved
///   variables expand to the empty string (lenient nounset).
/// - `${VAR:-word}`/`${VAR-word}` use `word` (itself expanded)
///   when unset (or empty for `:-`); `${VAR:+word}`/`${VAR+word}`
///   use `word` when set (non-empty for `:+`).
/// - `${VAR:?msg}` (and `${VAR?msg}`) fail with an
///   [`McpError::InvalidConfig`] mentioning `msg` when the
///   variable is unset (or empty for `:?`) — Go's opt-in
///   strictness for required credentials.
/// - `$(...)` command substitution is **not executed**: the `$`
///   passes through literally, so `$(echo x)` reaches the child
///   verbatim. This deliberately diverges from Go's shell
///   resolver, which would run the command; it matches the
///   supervisor's pinned `provider::expand_env` choice (never
///   execute config text as a command). A lone `$`, an invalid
///   braced name, and an unterminated `${` likewise stay literal.
pub fn expand_value(template: &str) -> Result<String, McpError> {
    expand_value_inner(template)
}

fn env_lookup(name: &str) -> Option<String> {
    std::env::var_os(name).map(|v| v.to_string_lossy().into_owned())
}

fn expand_value_inner(template: &str) -> Result<String, McpError> {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '$' {
            out.push(ch);
            continue;
        }
        match chars.peek().copied() {
            // Command substitution is deliberately not executed.
            Some('(') => out.push('$'),
            Some('{') => {
                chars.next();
                let mut content = String::new();
                let mut closed = false;
                for c in chars.by_ref() {
                    if c == '}' {
                        closed = true;
                        break;
                    }
                    content.push(c);
                }
                if !closed {
                    out.push_str("${");
                    out.push_str(&content);
                    continue;
                }
                match expand_braced(&content, template)? {
                    Some(expanded) => out.push_str(&expanded),
                    None => {
                        out.push_str("${");
                        out.push_str(&content);
                        out.push('}');
                    }
                }
            }
            Some(first) if first.is_ascii_alphabetic() || first == '_' => {
                let mut name = String::new();
                while matches!(chars.peek(), Some(&c) if c.is_ascii_alphanumeric() || c == '_') {
                    name.push(chars.next().expect("peeked char exists"));
                }
                out.push_str(&env_lookup(&name).unwrap_or_default());
            }
            _ => out.push('$'),
        }
    }
    Ok(out)
}

/// Expands one `${...}` body. Returns None for a body that is not
/// a valid variable reference (the caller then keeps it literal).
fn expand_braced(content: &str, template: &str) -> Result<Option<String>, McpError> {
    // Split name from operator: the name is the leading run of
    // [A-Za-z0-9_]; what follows is '', ':-', '-', ':+', '+',
    // ':?', '?', ':=', or '=' plus a word.
    let name_len = content
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(content.len());
    let (name, rest) = content.split_at(name_len);
    let valid_start = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if name.is_empty() || !valid_start {
        return Ok(None);
    }
    let (op, word): (&str, String) = if let Some(w) = rest.strip_prefix(":-") {
        (":-", w.to_string())
    } else if let Some(w) = rest.strip_prefix(":+") {
        (":+", w.to_string())
    } else if let Some(w) = rest.strip_prefix(":?") {
        (":?", w.to_string())
    } else if let Some(w) = rest.strip_prefix(":=") {
        (":=", w.to_string())
    } else if let Some(w) = rest.strip_prefix('-') {
        ("-", w.to_string())
    } else if let Some(w) = rest.strip_prefix('+') {
        ("+", w.to_string())
    } else if let Some(w) = rest.strip_prefix('?') {
        signed_word(w)
    } else if let Some(w) = rest.strip_prefix('=') {
        ("=", w.to_string())
    } else if rest.is_empty() {
        ("", String::new())
    } else {
        return Ok(None);
    };
    let value = env_lookup(name);
    let is_set = value.is_some();
    let non_empty = value.as_deref().is_some_and(|v| !v.is_empty());
    let expanded = match op {
        "" => value.unwrap_or_default(),
        ":-" | ":=" => {
            if non_empty {
                value.expect("set and non-empty")
            } else {
                expand_value_inner(&word)?
            }
        }
        "-" | "=" => {
            if is_set {
                value.expect("set")
            } else {
                expand_value_inner(&word)?
            }
        }
        ":+" => {
            if non_empty {
                expand_value_inner(&word)?
            } else {
                String::new()
            }
        }
        "+" => {
            if is_set {
                expand_value_inner(&word)?
            } else {
                String::new()
            }
        }
        ":?" => {
            if non_empty {
                value.expect("set and non-empty")
            } else {
                return Err(strict_var_error(template, name, &word));
            }
        }
        "?" => {
            if is_set {
                value.expect("set")
            } else {
                return Err(strict_var_error(template, name, &word));
            }
        }
        _ => unreachable!("operator set is exhaustive above"),
    };
    Ok(Some(expanded))
}

fn signed_word(w: &str) -> (&'static str, String) {
    ("?", w.to_string())
}

fn strict_var_error(template: &str, name: &str, msg: &str) -> McpError {
    // Go sanitizes resolver errors as `resolving "<template>": …`
    // with the inner shell error carrying the :? message.
    let detail = if msg.is_empty() {
        format!("{name}: parameter not set")
    } else {
        format!("{name}: {msg}")
    };
    McpError::InvalidConfig(format!("resolving {template:?}: {detail}"))
}

/// Installs a transport on the session and starts its incoming
/// dispatcher (session-core routing loop).
async fn install_transport(
    session: &Arc<ServerSession>,
    transport: Arc<dyn McpTransport>,
    incoming_rx: mpsc::Receiver<Value>,
    generation: u64,
) {
    *session.transport.lock().await = Some(transport);
    spawn_dispatcher(Arc::clone(session), generation, incoming_rx);
}

/// Stdio transport: adapts the pre-refactor spawn/writer/reader
/// machinery (bounded writer queue to the child's stdin, NDJSON
/// reader feeding the incoming channel, process-group kill on
/// teardown) without behavior change.
#[cfg(unix)]
struct StdioTransport {
    name: String,
    writer: AsyncMutex<Option<mpsc::Sender<Vec<u8>>>>,
    writer_busy: Arc<AtomicBool>,
    child: Option<Arc<AsyncMutex<Child>>>,
    pid: Option<u32>,
}

#[cfg(unix)]
impl McpTransport for StdioTransport {
    fn send_jsonrpc<'a>(&'a self, mut bytes: Vec<u8>) -> TransportFuture<'a, Result<(), McpError>> {
        Box::pin(async move {
            bytes.push(b'\n');
            let sender = self.writer.lock().await.clone();
            match sender {
                Some(sender) => sender.send(bytes).await.map_err(|_| {
                    McpError::Transport(format!("mcp server '{}' stdin is closed", self.name))
                }),
                None => Err(McpError::Transport(format!(
                    "mcp server '{}' stdin is closed",
                    self.name
                ))),
            }
        })
    }

    fn teardown<'a>(
        &'a self,
        session: &'a ServerSession,
        timeout: Duration,
        immediate_kill: bool,
    ) -> TransportFuture<'a, ()> {
        Box::pin(async move {
            // Closing stdin gives well-behaved servers their EOF exit.
            let writer = self.writer.lock().await.take();
            drop(writer);
            if immediate_kill {
                if let Some(pid) = self.pid {
                    let _ = signal_group(pid, libc::SIGKILL);
                }
                wait_child_exit(session, &self.child, timeout.max(Duration::from_secs(1))).await;
            } else {
                let phase = if timeout.is_zero() {
                    Duration::ZERO
                } else {
                    (timeout / 3).max(Duration::from_millis(10))
                };
                if !wait_child_exit(session, &self.child, phase).await {
                    if let Some(pid) = self.pid {
                        let _ = signal_group(pid, libc::SIGTERM);
                    }
                    if !wait_child_exit(session, &self.child, phase).await {
                        if let Some(pid) = self.pid {
                            let _ = signal_group(pid, libc::SIGKILL);
                        }
                        wait_child_exit(session, &self.child, phase + Duration::from_secs(1)).await;
                    }
                }
            }
        })
    }

    fn teardown_sync(&self, _session: &ServerSession, timeout: Duration) {
        // Best-effort stdin close so well-behaved servers see EOF;
        // the tokio mutex try-works without a runtime when uncontended.
        if let Ok(mut writer) = self.writer.try_lock() {
            *writer = None;
        }
        if let Some(pid) = self.pid {
            let phase = if timeout.is_zero() {
                Duration::ZERO
            } else {
                (timeout / 3).max(Duration::from_millis(10))
            };
            if !pid_gone_sync(pid, phase) {
                let _ = signal_group(pid, libc::SIGTERM);
                if !pid_gone_sync(pid, phase) {
                    let _ = signal_group(pid, libc::SIGKILL);
                    pid_gone_sync(pid, phase + Duration::from_secs(1));
                }
            }
        }
    }

    fn send_busy(&self) -> bool {
        self.writer_busy.load(Ordering::SeqCst)
    }

    fn cancel_tears_down(&self) -> bool {
        true
    }
}

// --- MCP OAuth handler (Task 3) ---
//
// Port of Go `internal/oauth/mcp/handler.go` over the go-sdk
// `AuthorizationCodeHandler` (`auth/authorization_code.go`):
// discovery (PRM → AS metadata), client registration order
// (pre-registered → DCR), PKCE S256 authorization URL, single-flight
// loopback callback (`/callback`, state single-use via the flight),
// code exchange, and the saving token source (persist on access
// change). Deviations forced by the supervisor topology, each
// pinned in the Task 3 report: discovery+registration run after
// the listener binds (ephemeral port must be known for the
// redirect URI; Go pre-pins a probed candidate port), the flight
// is in-process (no cross-process flock), the browser is never
// opened here (Go server topology suppresses it too — the TUI
// opens the `auth-url` value), and step-up scope union is kept
// per-handler only.

const OAUTH_CALLBACK_PATH: &str = "/callback";
/// `oauth2.AuthStyleInHeader`.
const OAUTH_STYLE_HEADER: i64 = 1;
/// `oauth2.AuthStyleInParams`.
const OAUTH_STYLE_PARAMS: i64 = 2;

/// Random 32-byte base64url token (PKCE verifier / state material).
/// `oauth2.GenerateVerifier` is 32 random bytes, base64url-encoded.
/// RNG failure is an error, never a silently weak zero verifier/state.
fn random_b64url() -> Result<String, String> {
    use base64::Engine;
    use ring::rand::SecureRandom;
    let mut buf = [0u8; 32];
    ring::rand::SystemRandom::new()
        .fill(&mut buf)
        .map_err(|_| "failed to generate random bytes for OAuth verifier/state".to_string())?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf))
}

fn pkce_s256_challenge(verifier: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(sha2::Sha256::digest(verifier.as_bytes()))
}

/// The `WWW-Authenticate` Bearer parameters the SDK flow consumes
/// (`resource_metadata`, `scope`, `error`, `authorization_code.go`).
#[derive(Debug, Default, Clone)]
struct WwwAuthenticate {
    metadata_url: String,
    scopes: Vec<String>,
    error: String,
}

/// Minimal challenge scanner: first `key="value"` (or token value)
/// per known key across all header values. The SDK parses full
/// RFC 9110 challenges; for the three consumed params a scan is
/// equivalent on well-formed Bearer challenges.
fn parse_www_authenticate(values: &[String]) -> WwwAuthenticate {
    let mut out = WwwAuthenticate::default();
    for header in values {
        if out.metadata_url.is_empty()
            && let Some(value) = scan_challenge_param(header, "resource_metadata")
        {
            out.metadata_url = value;
        }
        if out.scopes.is_empty()
            && let Some(value) = scan_challenge_param(header, "scope")
        {
            out.scopes = value.split_whitespace().map(str::to_string).collect();
        }
        if out.error.is_empty()
            && let Some(value) = scan_challenge_param(header, "error")
        {
            out.error = value;
        }
    }
    out
}

fn scan_challenge_param(header: &str, key: &str) -> Option<String> {
    let needle = format!("{key}=");
    let bytes = header.as_bytes();
    let mut i = 0;
    while i + needle.len() <= bytes.len() {
        let at_start = i == 0 || bytes[i - 1] == b' ' || bytes[i - 1] == b',';
        if at_start && header[i..].starts_with(&needle) {
            let rest = &header[i + needle.len()..];
            if let Some(quoted) = rest.strip_prefix('"') {
                let mut value = String::new();
                let mut chars = quoted.chars();
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => {
                            if let Some(next) = chars.next() {
                                value.push(next);
                            }
                        }
                        '"' => return Some(value),
                        _ => value.push(c),
                    }
                }
                return None;
            }
            let end = rest
                .find(|c: char| c == ',' || c.is_whitespace())
                .unwrap_or(rest.len());
            let value = rest[..end].trim().to_string();
            return if value.is_empty() { None } else { Some(value) };
        }
        i += 1;
    }
    None
}

/// SDK endpoint validation: HTTPS, or HTTP on a loopback host
/// (`checkHTTPSOrLoopback`, `oauthex`).
fn is_https_or_loopback(url: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    if parsed.scheme() == "https" {
        return true;
    }
    if parsed.scheme() != "http" {
        return false;
    }
    match parsed.host_str() {
        Some("localhost") => true,
        Some(host) => host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    }
}

fn issuers_equal(a: &str, b: &str) -> bool {
    a.trim_end_matches('/') == b.trim_end_matches('/')
}

/// GET JSON with a 1MiB cap; non-2xx is an error naming the status.
async fn fetch_json_capped(
    client: &reqwest::Client,
    url: &str,
) -> Result<(u16, Result<Value, String>), String> {
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| format!("get {url}: {e}"))?;
    let status = resp.status().as_u16();
    let mut buf: Vec<u8> = Vec::new();
    let mut stream = resp.bytes_stream();
    use futures_util::StreamExt;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("read {url}: {e}"))?;
        if buf.len() + chunk.len() > 1 << 20 {
            buf.extend_from_slice(&chunk[..(1 << 20) - buf.len()]);
            break;
        }
        buf.extend_from_slice(&chunk);
    }
    if !(200..300).contains(&status) {
        return Ok((status, Err(format!("http {status}"))));
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    Ok((
        status,
        serde_json::from_str(&text).map_err(|e| e.to_string()),
    ))
}

#[derive(Debug, Clone)]
struct ProtectedResource {
    resource: String,
    authorization_servers: Vec<String>,
    scopes_supported: Vec<String>,
}

/// SDK `protectedResourceMetadataURLs`
/// (`authorization_code.go:465-492`): challenge URL first
/// (resource = request URL, untrimmed), then the path-inserted
/// well-known (`TrimLeft(path, "/")` only — a trailing slash in the
/// server path survives into both the candidate URL and the
/// expected resource), then the root well-known (resource = the
/// request URL with an empty path, i.e. the bare origin).
fn protected_resource_metadata_urls(
    metadata_url: &str,
    resource_url: &str,
) -> Vec<(String, String)> {
    let mut urls: Vec<(String, String)> = Vec::new();
    if !metadata_url.is_empty() {
        urls.push((metadata_url.to_string(), resource_url.to_string()));
    }
    let Ok(parsed) = reqwest::Url::parse(resource_url) else {
        return urls;
    };
    let origin = parsed.origin().ascii_serialization();
    let path = parsed.path().trim_start_matches('/');
    urls.push((
        format!("{origin}/.well-known/oauth-protected-resource/{path}"),
        resource_url.to_string(),
    ));
    urls.push((
        format!("{origin}/.well-known/oauth-protected-resource"),
        origin,
    ));
    urls
}

/// PRM discovery in SDK order (`getProtectedResourceMetadata`):
/// challenge `resource_metadata` URL, path-inserted well-known,
/// root well-known — first response whose `resource` matches the
/// candidate wins; a found PRM with no authorization servers is a
/// hard error; total failure falls back to the 2025-03-26 shape
/// (server origin as the authorization server).
async fn fetch_protected_resource(
    client: &reqwest::Client,
    server_url: &str,
    challenge: &WwwAuthenticate,
) -> Result<ProtectedResource, String> {
    let Ok(parsed) = reqwest::Url::parse(server_url) else {
        return Err(format!("failed to parse MCP server URL: {server_url:?}"));
    };
    let origin = parsed.origin().ascii_serialization();
    let candidates = protected_resource_metadata_urls(&challenge.metadata_url, server_url);
    for (url, resource) in &candidates {
        if !is_https_or_loopback(url) {
            continue;
        }
        let Ok((_, Ok(value))) = fetch_json_capped(client, url).await else {
            continue;
        };
        let meta_resource = value
            .get("resource")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if meta_resource != resource.as_str() {
            continue;
        }
        let authorization_servers: Vec<String> = value
            .get("authorization_servers")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        // SDK validates every AS URL (dangerous schemes rejected).
        let mut valid = true;
        for u in &authorization_servers {
            let scheme_ok =
                reqwest::Url::parse(u).is_ok_and(|p| p.scheme() == "http" || p.scheme() == "https");
            if !scheme_ok || !is_https_or_loopback(u) {
                valid = false;
                break;
            }
        }
        if !valid {
            continue;
        }
        if authorization_servers.is_empty() {
            return Err(
                "protected resource metadata has no authorization servers specified".to_string(),
            );
        }
        let scopes_supported = value
            .get("scopes_supported")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        return Ok(ProtectedResource {
            resource: meta_resource.to_string(),
            authorization_servers,
            scopes_supported,
        });
    }
    Ok(ProtectedResource {
        resource: server_url.to_string(),
        authorization_servers: vec![origin],
        scopes_supported: Vec::new(),
    })
}

#[derive(Debug, Clone)]
struct AuthServerMeta {
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    registration_endpoint: String,
    scopes_supported: Vec<String>,
    token_endpoint_auth_methods_supported: Vec<String>,
    iss_supported: bool,
}

fn string_list(value: &Value, key: &str) -> Vec<String> {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// SDK `authorizationServerMetadataURLs` (`auth/shared.go:40-72`):
/// a root issuer tries the bare well-knowns; a path issuer tries
/// path-insertion for both documents (`TrimLeft(path, "/")` — a
/// trailing slash survives), then the path-appended OIDC document
/// (`Trim(path, "/")` both sides). Rust `Url` reports an empty
/// path as `/`, so `/` reads as root here (Go's insertion branch
/// for a literal `/` path is indistinguishable through `Url`).
fn authorization_server_metadata_urls(issuer_url: &str) -> Vec<String> {
    let Ok(parsed) = reqwest::Url::parse(issuer_url) else {
        return Vec::new();
    };
    let origin = parsed.origin().ascii_serialization();
    let path_left = parsed.path().trim_start_matches('/');
    if path_left.is_empty() {
        return vec![
            format!("{origin}/.well-known/oauth-authorization-server"),
            format!("{origin}/.well-known/openid-configuration"),
        ];
    }
    let path_both = parsed.path().trim_matches('/');
    vec![
        format!("{origin}/.well-known/oauth-authorization-server/{path_left}"),
        format!("{origin}/.well-known/openid-configuration/{path_left}"),
        format!("{origin}/{path_both}/.well-known/openid-configuration"),
    ]
}

/// AS metadata discovery (`GetAuthServerMetadata`): well-known
/// candidates per issuer path shape; 4xx tries the next candidate,
/// issuer mismatch / missing PKCE / dangerous endpoint URLs are
/// hard errors; all-404 falls back to predefined `/authorize`,
/// `/token`, `/register` endpoints (2025-03-26).
async fn fetch_auth_server_meta(
    client: &reqwest::Client,
    issuer: &str,
) -> Result<AuthServerMeta, String> {
    let fallback = |issuer: &str| AuthServerMeta {
        issuer: issuer.to_string(),
        authorization_endpoint: format!("{issuer}/authorize"),
        token_endpoint: format!("{issuer}/token"),
        registration_endpoint: format!("{issuer}/register"),
        scopes_supported: Vec::new(),
        token_endpoint_auth_methods_supported: Vec::new(),
        iss_supported: false,
    };
    // An unparseable issuer yields no candidates and the
    // predefined-endpoint fallback below (Go parity).
    let candidates = authorization_server_metadata_urls(issuer);
    for url in &candidates {
        if !is_https_or_loopback(url) {
            return Err(format!("metadataURL: {url} is not https or loopback"));
        }
        let (status, parsed_json) = fetch_json_capped(client, url).await?;
        if (400..500).contains(&status) {
            continue;
        }
        let value = parsed_json?;
        let meta_issuer = value
            .get("issuer")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !issuers_equal(meta_issuer, issuer) {
            return Err(format!(
                "metadata issuer {meta_issuer:?} does not match issuer URL {issuer:?}"
            ));
        }
        if string_list(&value, "code_challenge_methods_supported").is_empty() {
            return Err(format!(
                "authorization server at {issuer} does not implement PKCE"
            ));
        }
        let asm = AuthServerMeta {
            issuer: meta_issuer.to_string(),
            authorization_endpoint: value
                .get("authorization_endpoint")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            token_endpoint: value
                .get("token_endpoint")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            registration_endpoint: value
                .get("registration_endpoint")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            scopes_supported: string_list(&value, "scopes_supported"),
            token_endpoint_auth_methods_supported: string_list(
                &value,
                "token_endpoint_auth_methods_supported",
            ),
            iss_supported: value
                .get("authorization_response_iss_parameter_supported")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        };
        for (field, endpoint) in [
            ("authorization_endpoint", &asm.authorization_endpoint),
            ("token_endpoint", &asm.token_endpoint),
            ("registration_endpoint", &asm.registration_endpoint),
        ] {
            if !endpoint.is_empty()
                && (!endpoint.starts_with("http://") && !endpoint.starts_with("https://")
                    || !is_https_or_loopback(endpoint))
            {
                return Err(format!("{field}: {endpoint} is not https or loopback"));
            }
        }
        return Ok(asm);
    }
    Ok(fallback(issuer))
}

#[derive(Debug, Clone)]
struct ResolvedClient {
    client_id: String,
    client_secret: String,
    auth_style: i64,
}

/// SDK `selectTokenAuthMethod`: prefer `client_secret_post`, then
/// `client_secret_basic`, else auto-detect.
fn select_token_auth_style(supported: &[String]) -> i64 {
    if supported.iter().any(|m| m == "client_secret_post") {
        OAUTH_STYLE_PARAMS
    } else if supported.iter().any(|m| m == "client_secret_basic") {
        OAUTH_STYLE_HEADER
    } else {
        0
    }
}

/// SDK `authMethodToStyle` for a DCR response method.
fn dcr_auth_style(method: &str) -> i64 {
    match method {
        "client_secret_post" | "none" => OAUTH_STYLE_PARAMS,
        _ => OAUTH_STYLE_HEADER,
    }
}

/// Dynamic client registration (RFC 7591; SDK `RegisterClient`
/// with Crush's metadata: name `Crush`, the loopback redirect,
/// `authorization_code` + `refresh_token` grants, `native` app
/// type inferred from the loopback redirect URI).
async fn register_dynamic_client(
    client: &reqwest::Client,
    endpoint: &str,
    redirect_uri: &str,
) -> Result<ResolvedClient, String> {
    let payload = json!({
        "redirect_uris": [redirect_uri],
        "grant_types": ["authorization_code", "refresh_token"],
        "client_name": "Crush",
        "application_type": "native",
    })
    .to_string();
    let resp = client
        .post(endpoint)
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .body(payload)
        .send()
        .await
        .map_err(|e| format!("registration request failed: {e}"))?;
    let status = resp.status().as_u16();
    let (_, body) = ((), resp.text().await.unwrap_or_default());
    if status == 200 || status == 201 {
        let value: Value =
            serde_json::from_str(&body).map_err(|e| format!("decode registration: {e}"))?;
        let client_id = value
            .get("client_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if client_id.is_empty() {
            return Err("registration response is missing required 'client_id' field".to_string());
        }
        let method = value
            .get("token_endpoint_auth_method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        return Ok(ResolvedClient {
            client_id,
            client_secret: value
                .get("client_secret")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            auth_style: dcr_auth_style(method),
        });
    }
    if status == 400 {
        let value: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let desc = value
            .get("error_description")
            .and_then(Value::as_str)
            .unwrap_or_default();
        return Err(format!("registration failed: {error} ({desc})"));
    }
    Err(format!("registration failed with status {status}: {body}"))
}

#[derive(Debug)]
struct TokenGrantResponse {
    access_token: String,
    refresh_token: String,
    id_token: String,
    expires_in: i64,
}

#[derive(Debug)]
enum TokenGrantError {
    /// `invalid_grant` / `invalid_client` (or a 401 from the token
    /// endpoint): the credential itself is rejected — Go
    /// `isOAuthInitErr` territory → `NeedsAuth` + clear.
    Invalid(String),
    Other(String),
}

impl std::fmt::Display for TokenGrantError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenGrantError::Invalid(m) | TokenGrantError::Other(m) => f.write_str(m),
        }
    }
}

/// One form grant against the token endpoint (code exchange and
/// refresh share the client-auth application). Auto-detect
/// (`auth_style == 0`) with a secret probes like `x/oauth2`
/// `RetrieveToken` (`token.go:215-245`): try Basic in the header
/// first, and on any failure retry with the credentials in the
/// form params — post-only endpoints reject the header attempt.
async fn post_token_grant(
    client: &reqwest::Client,
    token_url: &str,
    resolved: &ResolvedClient,
    form: &[(String, String)],
) -> Result<TokenGrantResponse, TokenGrantError> {
    // Attempts as (extra form pairs, use Basic header): the
    // auto-detect probe gets both entries, every pinned style one.
    let params_pairs = |include_secret: bool| {
        let mut extra = vec![("client_id".to_string(), resolved.client_id.clone())];
        if include_secret && !resolved.client_secret.is_empty() {
            extra.push(("client_secret".to_string(), resolved.client_secret.clone()));
        }
        extra
    };
    let attempts: Vec<(Vec<(String, String)>, bool)> = match resolved.auth_style {
        x if x == OAUTH_STYLE_HEADER => vec![(Vec::new(), true)],
        x if x == OAUTH_STYLE_PARAMS => vec![(params_pairs(true), false)],
        _ if resolved.client_secret.is_empty() => vec![(params_pairs(false), false)],
        _ => vec![(Vec::new(), true), (params_pairs(true), false)],
    };
    let mut last_err: Option<TokenGrantError> = None;
    for (extra, basic) in attempts {
        match post_token_grant_once(client, token_url, resolved, form, &extra, basic).await {
            Ok(resp) => return Ok(resp),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err
        .unwrap_or_else(|| TokenGrantError::Other("token request made no attempt".to_string())))
}

/// One token-endpoint attempt with a fixed client-auth style.
/// Split out of `post_token_grant` so the auto-detect probe can
/// retry the other style without duplicating the wire handling.
async fn post_token_grant_once(
    client: &reqwest::Client,
    token_url: &str,
    resolved: &ResolvedClient,
    form: &[(String, String)],
    extra: &[(String, String)],
    basic: bool,
) -> Result<TokenGrantResponse, TokenGrantError> {
    let mut pairs: Vec<(String, String)> = form.to_vec();
    pairs.extend(extra.iter().cloned());
    let mut body = String::new();
    for (k, v) in &pairs {
        if !body.is_empty() {
            body.push('&');
        }
        body.push_str(&crate::oauth_exchange::form_encode(k));
        body.push('=');
        body.push_str(&crate::oauth_exchange::form_encode(v));
    }
    let mut req = client
        .post(token_url)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body);
    if basic {
        use base64::Engine;
        let raw = format!("{}:{}", resolved.client_id, resolved.client_secret);
        let encoded = base64::engine::general_purpose::STANDARD.encode(raw.as_bytes());
        req = req.header("authorization", format!("Basic {encoded}"));
    }
    let resp = req
        .send()
        .await
        .map_err(|e| TokenGrantError::Other(format!("token request failed: {e}")))?;
    let status = resp.status().as_u16();
    let text = resp.text().await.unwrap_or_default();
    if status != 200 {
        let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let error = value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if status == 401 || error == "invalid_grant" || error == "invalid_client" {
            return Err(TokenGrantError::Invalid(format!(
                "token endpoint rejected the grant: {error} (status {status})"
            )));
        }
        return Err(TokenGrantError::Other(format!(
            "token endpoint answered http {status}: {error}"
        )));
    }
    let value: Value = serde_json::from_str(&text)
        .map_err(|e| TokenGrantError::Other(format!("decode token response: {e}")))?;
    let access_token = value
        .get("access_token")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if access_token.is_empty() {
        return Err(TokenGrantError::Other(
            "token response contained no access token".to_string(),
        ));
    }
    Ok(TokenGrantResponse {
        access_token,
        refresh_token: value
            .get("refresh_token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        id_token: value
            .get("id_token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        expires_in: value.get("expires_in").and_then(Value::as_i64).unwrap_or(0),
    })
}

fn build_grant_token(
    resp: TokenGrantResponse,
    client: McpOAuthClient,
    keep_refresh: &str,
) -> McpOAuthToken {
    let refresh_token = if resp.refresh_token.is_empty() {
        keep_refresh.to_string()
    } else {
        resp.refresh_token
    };
    let expires_at = if resp.expires_in > 0 {
        now_unix_secs() + resp.expires_in
    } else {
        0
    };
    McpOAuthToken {
        access_token: resp.access_token,
        refresh_token,
        id_token: resp.id_token,
        account_id: String::new(),
        expires_in: resp.expires_in,
        expires_at,
        client: Some(client),
    }
}

/// SDK `validateIssuerResponse` with Crush's
/// `AcceptUnadvertisedIss: true`.
fn validate_issuer_response(iss: &str, asm: &AuthServerMeta) -> Result<(), String> {
    if asm.iss_supported {
        if iss.is_empty() {
            return Err(
                "authorization server advertises RFC 9207 iss parameter support but none was received in the authorization response"
                    .to_string(),
            );
        }
        if !issuers_equal(iss, &asm.issuer) {
            return Err(format!(
                "authorization response issuer {iss:?} does not match expected issuer {:?}",
                asm.issuer
            ));
        }
        return Ok(());
    }
    if !iss.is_empty() && !issuers_equal(iss, &asm.issuer) {
        return Err(format!(
            "authorization response issuer {iss:?} does not match expected issuer {:?}",
            asm.issuer
        ));
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct CallbackOutcome {
    code: String,
    state: String,
    iss: String,
}

/// One authorization flight (Go `authFlight`): settles exactly
/// once per phase. The callback phase settles when the redirect
/// lands; the finished phase settles when the creator's exchange
/// completes (joiners wait on finished, not on the raw callback).
struct OAuthFlight {
    callback: Mutex<Option<Result<CallbackOutcome, String>>>,
    callback_notify: Notify,
    finished: Mutex<Option<Result<(), String>>>,
    finished_notify: Notify,
    joined: AtomicU64,
    /// Flight-scoped cancellation (Go creator-context cancel
    /// settles the receiver): cancelled by the creator guard when
    /// the flight-creator future drops, and by nothing else. The
    /// detached flight task races its callback wait against this
    /// token; the listener loop observes it and releases the port.
    cancel: CancellationToken,
}

impl OAuthFlight {
    fn new() -> Arc<Self> {
        Arc::new(OAuthFlight {
            callback: Mutex::new(None),
            callback_notify: Notify::new(),
            finished: Mutex::new(None),
            finished_notify: Notify::new(),
            joined: AtomicU64::new(0),
            cancel: CancellationToken::new(),
        })
    }

    fn settle_callback(&self, outcome: Result<CallbackOutcome, String>) {
        let mut slot = lock(&self.callback);
        if slot.is_none() {
            *slot = Some(outcome);
            drop(slot);
            self.callback_notify.notify_waiters();
        }
    }

    fn settle_finished(&self, outcome: Result<(), String>) {
        let mut slot = lock(&self.finished);
        if slot.is_none() {
            *slot = Some(outcome);
            drop(slot);
            self.finished_notify.notify_waiters();
        }
    }

    fn callback_outcome(&self) -> Option<Result<CallbackOutcome, String>> {
        lock(&self.callback).clone()
    }

    fn finished_outcome(&self) -> Option<Result<(), String>> {
        lock(&self.finished).clone()
    }

    fn is_finished(&self) -> bool {
        lock(&self.finished).is_some()
    }
}

/// Drops the flight-creator future's claim: cancelling the
/// flight-scoped token settles the detached flight task (listener
/// released, port freed, waiters errored) — Go's receiver settle on
/// creator-context cancellation. Held only by the creator's
/// `authorize` future while it awaits the finished outcome.
struct FlightCreatorGuard {
    cancel: CancellationToken,
}

impl Drop for FlightCreatorGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

struct OAuthHandlerState {
    cached: Option<McpOAuthToken>,
    auth_url: String,
    /// Access token last handed to the saver (Go saving source
    /// seed): refreshes persist only on change.
    last_saved_access: String,
    /// Access token last minted by a refresh grant: a 401 carrying
    /// exactly this token must not trigger a second refresh.
    refreshed_access: String,
    /// Scopes granted by earlier flights on this handler (SDK
    /// step-up union, SEP-2350).
    granted_scopes: Vec<String>,
}

/// MCP OAuth handler port (Go `internal/oauth/mcp.Handler`): the
/// token source the transports inject, with discovery/DCR/PKCE
/// behind `authorize` and silent refresh behind `token_for_request`.
/// The browser is never opened here: interactive flights record
/// the URL (`auth_url`) and wait for the callback, exactly Go's
/// server-side suppressed mode.
struct McpOAuthHandler {
    name: String,
    server_url: String,
    interactive: bool,
    /// Pinned callback port (Go `receiver.fixedPort`): resolved at
    /// handler construction (config port, else the first free
    /// 40704-40713 candidate) so every flight's redirect URI is
    /// stable — a persisted DCR client's registered redirect URI
    /// stays valid across flights and restarts of the handler.
    callback_port: u16,
    preregistered: Option<McpOAuthClient>,
    saver: Option<McpOAuthSaver>,
    clearer: Option<McpOAuthClearer>,
    session: std::sync::Weak<ServerSession>,
    client: reqwest::Client,
    state: Mutex<OAuthHandlerState>,
    flight: Mutex<Option<Arc<OAuthFlight>>>,
    /// Serializes flight creation (check → bind → insert) so a
    /// fixed-port bind race cannot fail a would-be joiner.
    flight_lock: AsyncMutex<()>,
    refresh_lock: AsyncMutex<()>,
    closed: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
    flight_timeout_ms: Arc<AtomicU64>,
}

impl McpOAuthHandler {
    #[allow(clippy::too_many_arguments)]
    fn new(
        name: String,
        server_url: String,
        interactive: bool,
        callback_port: u16,
        preregistered: Option<McpOAuthClient>,
        saved: Option<McpOAuthToken>,
        refreshed_access: String,
        saver: Option<McpOAuthSaver>,
        clearer: Option<McpOAuthClearer>,
        session: std::sync::Weak<ServerSession>,
        flight_timeout_ms: Arc<AtomicU64>,
    ) -> Arc<Self> {
        // Go seeds the initial token source only from a refreshable
        // saved token (access token + captured token endpoint).
        let cached = saved.filter(|t| t.has_refreshable());
        let last_saved_access = cached
            .as_ref()
            .map(|t| t.access_token.clone())
            .unwrap_or_default();
        let client = reqwest::Client::builder()
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Arc::new(McpOAuthHandler {
            name,
            server_url,
            interactive,
            callback_port,
            preregistered,
            saver,
            clearer,
            session,
            client,
            state: Mutex::new(OAuthHandlerState {
                cached,
                auth_url: String::new(),
                last_saved_access,
                refreshed_access,
                granted_scopes: Vec::new(),
            }),
            flight: Mutex::new(None),
            flight_lock: AsyncMutex::new(()),
            refresh_lock: AsyncMutex::new(()),
            closed: Arc::new(AtomicBool::new(false)),
            close_notify: Arc::new(Notify::new()),
            flight_timeout_ms,
        })
    }

    fn auth_url(&self) -> String {
        lock(&self.state).auth_url.clone()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(flight) = lock(&self.flight).clone() {
            flight.settle_callback(Err("OAuth callback listener closed".to_string()));
            flight.settle_finished(Err("OAuth callback listener closed".to_string()));
        }
        self.close_notify.notify_waiters();
    }

    fn cached_token(&self) -> Option<McpOAuthToken> {
        lock(&self.state).cached.clone()
    }

    /// Synchronous peek for teardown DELETEs (never refreshes on
    /// the teardown path).
    fn cached_access_token(&self) -> Option<String> {
        lock(&self.state)
            .cached
            .as_ref()
            .map(|t| t.access_token.clone())
            .filter(|a| !a.is_empty())
    }

    fn persist(&self, tok: McpOAuthToken) {
        {
            let mut state = lock(&self.state);
            state.last_saved_access = tok.access_token.clone();
            state.cached = Some(tok.clone());
        }
        if let Some(session) = self.session.upgrade() {
            let mut inner = lock(&session.inner);
            inner.oauth_token = Some(tok.clone());
            inner.oauth_token_cleared = false;
        }
        if let Some(saver) = &self.saver {
            saver(&self.name, tok);
        }
    }

    fn clear_stored(&self) {
        {
            let mut state = lock(&self.state);
            state.cached = None;
            state.last_saved_access.clear();
            state.refreshed_access.clear();
        }
        if let Some(session) = self.session.upgrade() {
            let mut inner = lock(&session.inner);
            inner.oauth_token = None;
            inner.oauth_refreshed_access.clear();
            inner.oauth_token_cleared = true;
        }
        if let Some(clearer) = &self.clearer {
            clearer(&self.name);
        }
    }

    fn flight_timeout(&self) -> Duration {
        Duration::from_millis(self.flight_timeout_ms.load(Ordering::SeqCst))
    }

    /// Bearer token for one outgoing request (Go SDK
    /// `setMCPHeaders` + `InitialTokenSource`): the cached token,
    /// refreshed first when expired and refreshable. No usable
    /// token yields `Ok(None)` (headerless — the transport's 401
    /// handling decides); `invalid_grant` refresh failures clear
    /// the stored token and park `NeedsAuth`.
    async fn token_for_request(&self) -> Result<Option<McpOAuthToken>, McpError> {
        let Some(tok) = self.cached_token() else {
            return Ok(None);
        };
        if !tok.has_usable() {
            return Ok(None);
        }
        if !tok.is_expired() {
            return Ok(Some(tok));
        }
        if tok.refresh_token.is_empty() || !tok.has_refreshable() {
            return Ok(None);
        }
        match self.refresh_grant().await {
            Ok(fresh) => Ok(Some(fresh)),
            Err(TokenGrantError::Invalid(e)) => {
                self.clear_stored();
                if self.interactive {
                    // Go streamable/SSE parity: an `invalid_grant`
                    // on refresh skips the header and the transport's
                    // own 401 drives `Authorize` in the same call —
                    // surfacing OAuthRequired here would force the
                    // caller to retry the whole request.
                    Ok(None)
                } else {
                    Err(McpError::OAuthRequired(format!(
                        "oauth token refresh failed: {e}"
                    )))
                }
            }
            Err(TokenGrantError::Other(e)) => Err(McpError::Transport(format!(
                "oauth token refresh failed: {e}"
            ))),
        }
    }

    /// The 401/403 retry decision shared by both transports (Go
    /// SDK streamable: Authorize then retry once; Go SSE
    /// `oauthRoundTripper`: same). Interactive handlers run the
    /// authorization flight; background handlers refresh once.
    /// `Ok(None)` means "fall through to existing error handling"
    /// (a 403 that is not `insufficient_scope` step-up, per the
    /// SDK); a second 401 after a fresh token is the caller's
    /// error outcome, never another retry.
    async fn bearer_after_401(
        self: &Arc<Self>,
        status: u16,
        www_authenticate: &[String],
        cancel: &CancellationToken,
    ) -> Result<Option<String>, McpError> {
        let challenge = parse_www_authenticate(www_authenticate);
        if status == 403 && challenge.error != "insufficient_scope" {
            return Ok(None);
        }
        if self.interactive {
            self.authorize(&challenge, cancel).await?;
            return match self.token_for_request().await? {
                Some(tok) => Ok(Some(tok.access_token)),
                None => Err(McpError::OAuthRequired(
                    "oauth authorization did not yield a token".to_string(),
                )),
            };
        }
        match self.refresh_for_retry().await? {
            Some(tok) => Ok(Some(tok.access_token)),
            None => {
                // Background revoke (no refresh token, or the
                // just-refreshed token still draws 401): the stored
                // token is dead — clear it before parking NeedsAuth
                // (Go `clearOAuthToken` on ErrInteractiveAuthRequired).
                if self.cached_token().is_some() {
                    self.clear_stored();
                }
                Err(McpError::OAuthRequired(
                    "interactive OAuth authorization required".to_string(),
                ))
            }
        }
    }

    /// One refresh attempt in response to a 401 (never storms: a
    /// token minted by an earlier refresh that still draws 401 is
    /// not refreshed again).
    async fn refresh_for_retry(&self) -> Result<Option<McpOAuthToken>, McpError> {
        let Some(tok) = self.cached_token() else {
            return Ok(None);
        };
        if !tok.has_usable() || tok.refresh_token.is_empty() || !tok.has_refreshable() {
            return Ok(None);
        }
        if lock(&self.state).refreshed_access == tok.access_token && !tok.access_token.is_empty() {
            return Ok(None);
        }
        match self.refresh_grant().await {
            Ok(fresh) => Ok(Some(fresh)),
            Err(TokenGrantError::Invalid(e)) => {
                self.clear_stored();
                Err(McpError::OAuthRequired(format!(
                    "oauth token refresh failed: {e}"
                )))
            }
            Err(TokenGrantError::Other(e)) => Err(McpError::Transport(format!(
                "oauth token refresh failed: {e}"
            ))),
        }
    }

    async fn refresh_grant(&self) -> Result<McpOAuthToken, TokenGrantError> {
        let before = self
            .cached_token()
            .ok_or_else(|| TokenGrantError::Other("no token available".to_string()))?;
        let _guard = self.refresh_lock.lock().await;
        // Recheck under the lock: a concurrent refresh may already
        // have minted a fresh token.
        let current = self
            .cached_token()
            .ok_or_else(|| TokenGrantError::Other("no token available".to_string()))?;
        if current.access_token != before.access_token && !current.is_expired() {
            return Ok(current);
        }
        let client_info = current
            .client
            .clone()
            .ok_or_else(|| TokenGrantError::Other("no token available".to_string()))?;
        let resolved = ResolvedClient {
            client_id: client_info.client_id.clone(),
            client_secret: client_info.client_secret.clone(),
            auth_style: client_info.auth_style,
        };
        let resp = post_token_grant(
            &self.client,
            &client_info.token_url,
            &resolved,
            &[
                ("grant_type".to_string(), "refresh_token".to_string()),
                ("refresh_token".to_string(), current.refresh_token.clone()),
            ],
        )
        .await?;
        let fresh = build_grant_token(resp, client_info, &current.refresh_token);
        let changed = fresh.access_token != lock(&self.state).last_saved_access;
        lock(&self.state)
            .refreshed_access
            .clone_from(&fresh.access_token);
        if let Some(session) = self.session.upgrade() {
            lock(&session.inner)
                .oauth_refreshed_access
                .clone_from(&fresh.access_token);
        }
        if changed {
            // Go saving token source: persist only on change.
            self.persist(fresh.clone());
        } else {
            lock(&self.state).cached = Some(fresh.clone());
        }
        Ok(fresh)
    }

    /// The authorization flight (Go `Handler.Authorize` + SDK
    /// `Authorize`): discovery → registration → PKCE URL → callback
    /// wait → exchange → persist. Background handlers refuse
    /// instantly (Go `ErrInteractiveAuthRequired`); interactive
    /// ones join or create the single flight.
    ///
    /// The creator's flight runs in a supervised detached task
    /// (the item-1 singleflight finisher pattern): the creator
    /// handler future only awaits the shared finished outcome, so
    /// a dropped/disconnected creator future cannot strand the
    /// listener — its [`FlightCreatorGuard`] cancels the
    /// flight-scoped token on drop, the task settles (releasing
    /// the pinned callback port), and every waiter errors. Normal
    /// completion drops the guard after settlement, which is a
    /// no-op.
    async fn authorize(
        self: &Arc<Self>,
        challenge: &WwwAuthenticate,
        cancel: &CancellationToken,
    ) -> Result<(), McpError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(McpError::OAuthFailed(
                "OAuth callback listener closed".to_string(),
            ));
        }
        if !self.interactive {
            if self.cached_token().is_some() {
                self.clear_stored();
            }
            return Err(McpError::OAuthRequired(
                "interactive OAuth authorization required".to_string(),
            ));
        }
        let (flight, creator, port) = self.begin_flight().await?;
        if !creator {
            return match self.await_finished(&flight, cancel).await {
                Ok(()) => Ok(()),
                Err(e) => Err(McpError::OAuthFailed(e)),
            };
        }
        // Dropping this future (client disconnect, authenticate
        // task abort) cancels the flight for every waiter — Go's
        // creator-context-cancel receiver settle.
        let _creator_guard = FlightCreatorGuard {
            cancel: flight.cancel.clone(),
        };
        let handler = Arc::clone(self);
        let flight_t = Arc::clone(&flight);
        let challenge = challenge.clone();
        let flight_cancel = flight.cancel.clone();
        tokio::spawn(async move {
            let inner = tokio::spawn({
                let handler = Arc::clone(&handler);
                let flight_inner = Arc::clone(&flight_t);
                let challenge = challenge.clone();
                let flight_cancel = flight_cancel.clone();
                async move {
                    handler
                        .run_flight(&flight_inner, port, &challenge, &flight_cancel)
                        .await
                }
            });
            let outcome = match inner.await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(e)) => Err(e.to_string()),
                Err(e) if e.is_panic() => Err("oauth flight panicked".to_string()),
                Err(_) => Err("oauth flight lost".to_string()),
            };
            flight_t.settle_finished(outcome);
            let mut slot = lock(&handler.flight);
            if slot.as_ref().is_some_and(|f| Arc::ptr_eq(f, &flight_t)) {
                *slot = None;
            }
        });
        match self.await_finished(&flight, cancel).await {
            Ok(()) => Ok(()),
            Err(e) => Err(McpError::OAuthFailed(e)),
        }
    }

    async fn begin_flight(&self) -> Result<(Arc<OAuthFlight>, bool, u16), McpError> {
        let _guard = self.flight_lock.lock().await;
        {
            let slot = lock(&self.flight);
            if let Some(flight) = slot.as_ref() {
                flight.joined.fetch_add(1, Ordering::SeqCst);
                return Ok((Arc::clone(flight), false, 0));
            }
        }
        // The port is pinned at handler construction (never 0), so
        // the redirect URI is stable across flights — including
        // reauth flights reusing a persisted DCR client.
        let bind_port: u16 = self.callback_port;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", bind_port))
            .await
            .map_err(|e| {
                McpError::OAuthFailed(format!(
                    "failed to bind OAuth callback port {bind_port}: {e}"
                ))
            })?;
        let actual_port = listener.local_addr().map(|a| a.port()).unwrap_or(bind_port);
        let flight = OAuthFlight::new();
        {
            let mut slot = lock(&self.flight);
            if let Some(existing) = slot.as_ref() {
                existing.joined.fetch_add(1, Ordering::SeqCst);
                return Ok((Arc::clone(existing), false, 0));
            }
            *slot = Some(Arc::clone(&flight));
        }
        spawn_callback_listener(
            Arc::clone(&flight),
            listener,
            self.name.clone(),
            Arc::clone(&self.close_notify),
            Arc::clone(&self.closed),
        );
        Ok((flight, true, actual_port))
    }

    async fn run_flight(
        &self,
        flight: &Arc<OAuthFlight>,
        port: u16,
        challenge: &WwwAuthenticate,
        cancel: &CancellationToken,
    ) -> Result<CallbackOutcome, McpError> {
        let redirect_uri = format!("http://127.0.0.1:{port}{OAUTH_CALLBACK_PATH}");
        let prepared = self
            .prepare_authorize(challenge, &redirect_uri)
            .await
            .map_err(McpError::OAuthFailed)?;
        lock(&self.state).auth_url.clone_from(&prepared.auth_url);
        let outcome = self.await_callback(flight, cancel).await?;
        if outcome.state != prepared.state {
            return Err(McpError::OAuthFailed("state mismatch".to_string()));
        }
        validate_issuer_response(&outcome.iss, &prepared.asm).map_err(McpError::OAuthFailed)?;
        if cancel.is_cancelled() {
            return Err(McpError::OAuthFailed("context canceled".to_string()));
        }
        let exchange_client = McpOAuthClient {
            client_id: prepared.client.client_id.clone(),
            client_secret: prepared.client.client_secret.clone(),
            auth_url: prepared.asm.authorization_endpoint.clone(),
            token_url: prepared.asm.token_endpoint.clone(),
            auth_style: prepared.client.auth_style,
        };
        let resp = {
            let _guard = self.refresh_lock.lock().await;
            post_token_grant(
                &self.client,
                &prepared.asm.token_endpoint.clone(),
                &prepared.client,
                &[
                    ("grant_type".to_string(), "authorization_code".to_string()),
                    ("code".to_string(), outcome.code.clone()),
                    ("redirect_uri".to_string(), redirect_uri.clone()),
                    ("code_verifier".to_string(), prepared.verifier.clone()),
                    ("resource".to_string(), prepared.resource.clone()),
                ],
            )
            .await
            .map_err(|e| McpError::OAuthFailed(format!("token exchange failed: {e}")))?
        };
        let tok = build_grant_token(resp, exchange_client, "");
        {
            let mut state = lock(&self.state);
            state.granted_scopes.clone_from(&prepared.scopes);
        }
        self.persist(tok);
        Ok(outcome)
    }

    async fn prepare_authorize(
        &self,
        challenge: &WwwAuthenticate,
        redirect_uri: &str,
    ) -> Result<PreparedAuthorize, String> {
        let prm = fetch_protected_resource(&self.client, &self.server_url, challenge).await?;
        let asm = fetch_auth_server_meta(&self.client, &prm.authorization_servers[0])
            .await
            .map_err(|e| format!("failed to get authorization server metadata: {e}"))?;
        let client = self.resolve_client(&asm, redirect_uri).await?;
        let mut scopes: Vec<String> = if !challenge.scopes.is_empty() {
            challenge.scopes.clone()
        } else {
            prm.scopes_supported.clone()
        };
        if asm.scopes_supported.iter().any(|s| s == "offline_access")
            && !scopes.iter().any(|s| s == "offline_access")
        {
            scopes.push("offline_access".to_string());
        }
        for granted in lock(&self.state).granted_scopes.clone() {
            if !scopes.contains(&granted) {
                scopes.push(granted);
            }
        }
        let verifier = random_b64url()?;
        let state_value = random_b64url()?;
        let mut url = reqwest::Url::parse(&asm.authorization_endpoint)
            .map_err(|e| format!("invalid authorization endpoint: {e}"))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("response_type", "code");
            pairs.append_pair("client_id", &client.client_id);
            pairs.append_pair("redirect_uri", redirect_uri);
            if !scopes.is_empty() {
                pairs.append_pair("scope", &scopes.join(" "));
            }
            pairs.append_pair("state", &state_value);
            pairs.append_pair("code_challenge", &pkce_s256_challenge(&verifier));
            pairs.append_pair("code_challenge_method", "S256");
            // The SDK adds `resource` here; Crush's receiver strips
            // it from the browser URL (`stripResourceParam`) while
            // keeping it on the token exchange — net effect: absent.
        }
        Ok(PreparedAuthorize {
            auth_url: url.to_string(),
            verifier,
            state: state_value,
            resource: prm.resource,
            scopes,
            asm,
            client,
        })
    }

    async fn resolve_client(
        &self,
        asm: &AuthServerMeta,
        redirect_uri: &str,
    ) -> Result<ResolvedClient, String> {
        if let Some(pre) = &self.preregistered
            && !pre.client_id.is_empty()
        {
            return Ok(ResolvedClient {
                client_id: pre.client_id.clone(),
                client_secret: pre.client_secret.clone(),
                auth_style: select_token_auth_style(&asm.token_endpoint_auth_methods_supported),
            });
        }
        if !asm.registration_endpoint.is_empty() {
            return register_dynamic_client(&self.client, &asm.registration_endpoint, redirect_uri)
                .await
                .map_err(|e| format!("failed to register client: {e}"));
        }
        Err(format!(
            "{} does not support automatic OAuth client registration; register an OAuth app with the provider and set oauth_client_id (and oauth_client_secret if required) for this MCP server: no configured client registration methods are supported by the authorization server",
            crate::oauth_exchange::go_quote_str(&self.server_url)
        ))
    }

    async fn await_callback(
        &self,
        flight: &Arc<OAuthFlight>,
        cancel: &CancellationToken,
    ) -> Result<CallbackOutcome, McpError> {
        let timeout = self.flight_timeout();
        let wait = async {
            loop {
                let notified = flight.callback_notify.notified();
                tokio::pin!(notified);
                if let Some(outcome) = flight.callback_outcome() {
                    return outcome;
                }
                notified.await;
            }
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                flight.settle_callback(Err("context canceled".to_string()));
                Err(McpError::OAuthFailed("context canceled".to_string()))
            }
            _ = self.close_notify.notified() => {
                Err(McpError::OAuthFailed("OAuth callback listener closed".to_string()))
            }
            waited = tokio::time::timeout(timeout, wait) => {
                match waited {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(e)) => Err(McpError::OAuthFailed(e)),
                    Err(_) => {
                        flight.settle_callback(Err("oauth authorization timed out".to_string()));
                        Err(McpError::OAuthFailed("oauth authorization timed out".to_string()))
                    }
                }
            }
        }
    }

    async fn await_finished(
        &self,
        flight: &Arc<OAuthFlight>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        let timeout = self.flight_timeout();
        let wait = async {
            loop {
                let notified = flight.finished_notify.notified();
                tokio::pin!(notified);
                if let Some(outcome) = flight.finished_outcome() {
                    return outcome;
                }
                notified.await;
            }
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("context canceled".to_string()),
            _ = self.close_notify.notified() => Err("OAuth callback listener closed".to_string()),
            waited = tokio::time::timeout(timeout, wait) => {
                match waited {
                    Ok(outcome) => outcome,
                    Err(_) => Err("oauth authorization timed out".to_string()),
                }
            }
        }
    }
}

struct PreparedAuthorize {
    auth_url: String,
    verifier: String,
    state: String,
    resource: String,
    scopes: Vec<String>,
    asm: AuthServerMeta,
    client: ResolvedClient,
}

/// Callback ports probed (in order) when no fixed
/// `oauth_callback_port` is configured (Go `callbackPorts`,
/// `handler.go:138-155`).
const OAUTH_CALLBACK_PORT_CANDIDATES: [u16; 10] = [
    40704, 40705, 40706, 40707, 40708, 40709, 40710, 40711, 40712, 40713,
];

/// Resolves the pinned callback port at handler construction
/// (Go `NewHandler`): a fixed config port wins; otherwise the
/// first free candidate from 40704-40713 is probed (bind, learn,
/// drop — not a reservation) and pinned for the handler's
/// lifetime, so every flight's redirect URI is identical —
/// including reauth flights reusing a persisted DCR client whose
/// registered `redirect_uris` name this port. All candidates
/// busy is the Go construction error.
fn resolve_callback_port(config_port: i64) -> Result<u16, McpError> {
    if config_port > 0 {
        return Ok(config_port.min(65_535) as u16);
    }
    for port in OAUTH_CALLBACK_PORT_CANDIDATES {
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return Ok(port);
        }
    }
    Err(McpError::OAuthFailed(
        "failed to start OAuth callback listener: all candidate ports in use".to_string(),
    ))
}

/// Installs a transport spawn's handler into the session slot,
/// closing the previous handler first (C1): an overwritten
/// handler's in-flight flight settles `OAuth callback listener
/// closed` and its listener releases the pinned port instead of
/// orphaning it unreachable in a dropped slot.
fn install_oauth_handler(session: &Arc<ServerSession>, handler: Arc<McpOAuthHandler>) {
    let old = {
        let mut slot = lock(&session.oauth_handler);
        slot.replace(handler)
    };
    if let Some(old) = old {
        old.close();
    }
}

/// Builds the handler for one transport spawn (Go `createTransport`
/// OAuth branches): pre-registered credentials resolved through the
/// existing env expansion (`$(...)` stays literal under the pinned
/// `expand_value` subset), saved-client fallback, saver/clearer
/// slots, and the session's live token.
fn make_oauth_handler(
    session: &Arc<ServerSession>,
    url: &str,
    interactive: bool,
) -> Result<Arc<McpOAuthHandler>, McpError> {
    let config = &session.config;
    // A token cleared as dead this session must not be resurrected
    // from the config copy on renew (the snapshot field was
    // removed by the clearer; the session config is stale).
    let saved = {
        let inner = lock(&session.inner);
        inner.oauth_token.clone().or_else(|| {
            (!inner.oauth_token_cleared)
                .then(|| config.oauth_token.clone())
                .flatten()
        })
    };
    if lock(&session.inner).oauth_token.is_none()
        && let Some(tok) = &saved
    {
        lock(&session.inner).oauth_token = Some(tok.clone());
    }
    let mut preregistered: Option<McpOAuthClient> = None;
    if !config.oauth_client_id.trim().is_empty() {
        let client_id = expand_value(&config.oauth_client_id)
            .map_err(|e| McpError::InvalidConfig(format!("oauth_client_id: {e}")))?
            .trim()
            .to_string();
        let client_secret = expand_value(&config.oauth_client_secret)
            .map_err(|e| McpError::InvalidConfig(format!("oauth_client_secret: {e}")))?
            .trim()
            .to_string();
        preregistered = Some(McpOAuthClient {
            client_id,
            client_secret,
            ..Default::default()
        });
    }
    if preregistered.is_none()
        && let Some(client) = saved.as_ref().and_then(|t| t.client.clone())
        && !client.client_id.is_empty()
    {
        preregistered = Some(client);
    }
    // The server URL flows into PRM discovery untrimmed (Go
    // `resource` expectation = the request URL as configured,
    // trailing slash included).
    let server_url = url.to_string();
    let callback_port = resolve_callback_port(config.oauth_callback_port)?;
    Ok(McpOAuthHandler::new(
        session.name.clone(),
        server_url,
        interactive,
        callback_port,
        preregistered,
        saved,
        lock(&session.inner).oauth_refreshed_access.clone(),
        lock(&session.oauth_saver).clone(),
        lock(&session.oauth_clearer).clone(),
        Arc::downgrade(session),
        Arc::clone(&session.oauth_flight_timeout_ms),
    ))
}

/// Runs the loopback callback listener for one flight (Go
/// `callbackReceiver.serve`): accepts on 127.0.0.1 only, answers
/// non-`/callback` paths with 404 without settling, renders the
/// result page BEFORE settling (so listener release cannot
/// truncate the response), then exits and drops the listener.
fn spawn_callback_listener(
    flight: Arc<OAuthFlight>,
    listener: tokio::net::TcpListener,
    server_name: String,
    close_notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        loop {
            if flight.is_finished()
                || flight.callback_outcome().is_some()
                || flight.cancel.is_cancelled()
                || closed.load(Ordering::SeqCst)
            {
                break;
            }
            let accepted =
                tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
            let (mut sock, _) = match accepted {
                Ok(Ok(conn)) => conn,
                Ok(Err(_)) => break,
                Err(_) => {
                    // Timeout branch MUST re-check the close/cancel
                    // signals: without this the loop only exits on a
                    // settled callback, and a dropped flight-creator
                    // future (which never settles the callback from
                    // the handler side) would leak the listener —
                    // and the pinned port — forever.
                    let _ = &close_notify;
                    if flight.is_finished()
                        || flight.callback_outcome().is_some()
                        || flight.cancel.is_cancelled()
                        || closed.load(Ordering::SeqCst)
                    {
                        break;
                    }
                    continue;
                }
            };
            let target = match read_request_target(&mut sock).await {
                Ok(Some(t)) => t,
                Ok(None) => {
                    let _ = write_http_response(&mut sock, 400, "bad request").await;
                    continue;
                }
                Err(_) => {
                    flight
                        .settle_callback(Err("failed to read OAuth callback request".to_string()));
                    break;
                }
            };
            let (path, query_pairs) = split_target(&target);
            if path != OAUTH_CALLBACK_PATH {
                let _ = write_http_response(&mut sock, 404, "not found").await;
                continue;
            }
            let get = |k: &str| form_lookup_local(&query_pairs, k);
            if form_lookup_local(&query_pairs, "error").is_empty() {
                let page = format!(
                    "<html><body><h1>You&rsquo;re all set</h1><p>Authorization for {server_name} completed. You can close this tab.</p></body></html>"
                );
                let _ = write_http_response(&mut sock, 200, &page).await;
                flight.settle_callback(Ok(CallbackOutcome {
                    code: get("code"),
                    state: get("state"),
                    iss: get("iss"),
                }));
            } else {
                let error = get("error");
                let description = get("error_description");
                let page = format!(
                    "<html><body><h1>Authorization failed</h1><p>{server_name}: {}: {}</p></body></html>",
                    escape_html(&error),
                    escape_html(&description)
                );
                let _ = write_http_response(&mut sock, 400, &page).await;
                flight.settle_callback(Err(format!("OAuth error: {error}: {description}")));
            }
            break;
        }
    });
}

fn form_lookup_local(pairs: &[(String, String)], key: &str) -> String {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

fn split_target(target: &str) -> (String, Vec<(String, String)>) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut pairs = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        pairs.push((percent_decode_local(k), percent_decode_local(v)));
    }
    (path.to_string(), pairs)
}

fn percent_decode_local(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(v) => {
                        out.push(v);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn read_request_target(sock: &mut tokio::net::TcpStream) -> Result<Option<String>, ()> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 2048];
    let head = async {
        loop {
            match sock.read(&mut chunk).await {
                Ok(0) | Err(_) => return None,
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 16_384 {
                        break;
                    }
                }
            }
        }
        let text = String::from_utf8_lossy(&buf).into_owned();
        text.lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1).map(str::to_string))
    };
    match tokio::time::timeout(Duration::from_secs(10), head).await {
        Ok(target) => Ok(target),
        Err(_) => Err(()),
    }
}

async fn write_http_response(
    sock: &mut tokio::net::TcpStream,
    status: u16,
    body: &str,
) -> Result<(), ()> {
    let resp = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(resp.as_bytes()).await.map_err(|_| ())?;
    sock.flush().await.map_err(|_| ())
}

/// Streamable HTTP transport (Go SDK `StreamableClientTransport`
/// subset — see the [`McpTransport`] doc for skipped features).
///
/// - Session id: captured from the first `Mcp-Session-Id` POST
///   response header (Go captures on any POST response, first
///   wins, mismatch is an error); echoed on all subsequent POSTs,
///   the GET stream, and the teardown DELETE. Stateless servers
///   that never send one simply run headerless (no DELETE).
/// - Protocol version: `Mcp-Protocol-Version` sent only after
///   initialize records the negotiated version (Go
///   `setMCPHeaders` via `initializedResult`).
/// - POST responses: JSON bodies feed the incoming channel
///   directly; SSE bodies parse `data:` frames until the
///   originating call's response id arrives (interleaved
///   notifications feed the same channel). Non-call POSTs expect
///   202/204 with no body read (Go parity).
/// - Errors: HTTP error responses carrying a JSON-RPC error body
///   surface as per-call `Rpc` rejections (session survives,
///   Go `checkResponse` default); other HTTP errors are
///   transport failures that close the session (Failed parity
///   with stdio exit). A 404 for a known session marks it gone
///   server-side and skips the DELETE (Go `ErrSessionMissing`).
/// - GET stream: opened at initialize (Go `sessionUpdated`).
///   405/404/401/other 4xx or a non-SSE content type means
///   POST-only mode (Go non-strict tolerance); 5xx closes the
///   session. No reconnect/resumability (documented skip).
/// - Auth: config `headers` only (Task 1); OAuth is Task 3.
struct HttpTransport {
    client: reqwest::Client,
    url: String,
    /// Config headers after env expansion (empty-resolved values
    /// omitted, Go parity); reserved MCP headers filtered out at
    /// apply time so they are never sent twice.
    headers: Vec<(String, String)>,
    session_id: Mutex<Option<String>>,
    session_missing: AtomicBool,
    protocol_version: Mutex<Option<String>>,
    incoming_tx: mpsc::Sender<Value>,
    cancel: CancellationToken,
    session: std::sync::Weak<ServerSession>,
    generation: u64,
    /// Header-response bound applied ONLY to `initialize`/`ping`
    /// POSTs (see [`HTTP_POST_TIMEOUT`]); other methods unbounded.
    handshake_timeout: Duration,
    get_started: AtomicBool,
    /// Weak self-reference set at spawn (the installed
    /// `Arc<dyn McpTransport>` is the strong owner) so
    /// `on_initialized` can spawn the GET stream task.
    self_weak: Mutex<Option<std::sync::Weak<HttpTransport>>>,
    /// OAuth handler when `oauth: true` (Task 3): bearer injection
    /// per request plus the bounded 401 retry. `None` keeps the
    /// Task 1 headers-only behavior byte-identical.
    oauth: Option<Arc<McpOAuthHandler>>,
}

const HTTP_SESSION_ID_HEADER: &str = "mcp-session-id";
const HTTP_PROTOCOL_VERSION_HEADER: &str = "mcp-protocol-version";

/// Header names the transport owns; config values under these
/// names are not applied (they would duplicate the transport's).
fn is_reserved_http_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "content-type"
            | "accept"
            | HTTP_SESSION_ID_HEADER
            | HTTP_PROTOCOL_VERSION_HEADER
            | "authorization-x-mcp-managed"
    ) || lower == "host"
}

impl HttpTransport {
    fn session_id(&self) -> Option<String> {
        lock(&self.session_id).clone()
    }

    fn fail_session(&self, reason: String) {
        if let Some(session) = self.session.upgrade() {
            mark_exited(&session, self.generation, reason);
        }
    }

    /// Final header pairs for one request: non-reserved config
    /// headers, then Accept (when given), session id, and
    /// protocol version. Shared by the async builder path and the
    /// blocking sync-teardown DELETE.
    fn resolved_headers(&self, accept: Option<&str>) -> Vec<(String, String)> {
        let mut pairs: Vec<(String, String)> = self
            .headers
            .iter()
            .filter(|(name, _)| !is_reserved_http_header(name))
            // Go's oauth layers `Set` the bearer after config
            // headers, replacing any config Authorization value.
            .filter(|(name, _)| self.oauth.is_none() || !name.eq_ignore_ascii_case("authorization"))
            .cloned()
            .collect();
        if let Some(accept) = accept {
            pairs.push(("accept".to_string(), accept.to_string()));
        }
        if let Some(sid) = self.session_id() {
            pairs.push((HTTP_SESSION_ID_HEADER.to_string(), sid));
        }
        if let Some(pv) = lock(&self.protocol_version).clone() {
            pairs.push((HTTP_PROTOCOL_VERSION_HEADER.to_string(), pv));
        }
        pairs
    }

    /// Applies config + MCP headers to a request builder. Invalid
    /// header names/values (from expansion) are skipped with a log.
    fn apply_headers(
        &self,
        req: reqwest::RequestBuilder,
        accept: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut req = req;
        for (name, value) in self.resolved_headers(accept) {
            match (
                reqwest::header::HeaderName::from_bytes(name.as_bytes()),
                reqwest::header::HeaderValue::from_str(&value),
            ) {
                (Ok(n), Ok(v)) => req = req.header(n, v),
                _ => eprintln!("MCP http: skipping invalid config header {name:?}"),
            }
        }
        req
    }

    /// Current bearer access token (refreshing first when the
    /// cached token expired); `None` for non-OAuth transports or
    /// when no usable token exists (headerless send — the 401 path
    /// decides what happens next).
    async fn oauth_bearer(&self) -> Result<Option<String>, McpError> {
        match &self.oauth {
            None => Ok(None),
            Some(handler) => Ok(handler
                .token_for_request()
                .await?
                .map(|tok| tok.access_token)),
        }
    }

    fn apply_bearer(req: reqwest::RequestBuilder, bearer: Option<&str>) -> reqwest::RequestBuilder {
        match bearer {
            Some(token) => req.header("authorization", format!("Bearer {token}")),
            None => req,
        }
    }

    /// One POST attempt with the handshake bound + cancel races
    /// (shared by the first send and the single OAuth retry).
    async fn send_post_once(
        &self,
        body: Vec<u8>,
        bearer: Option<&str>,
        handshake_bounded: bool,
    ) -> Result<reqwest::Response, McpError> {
        let mut req = self.client.post(&self.url).body(body);
        req = self.apply_headers(req, Some("application/json, text/event-stream"));
        req = req.header(reqwest::header::CONTENT_TYPE, "application/json");
        req = Self::apply_bearer(req, bearer);
        let send_fut = req.send();
        let sent = if handshake_bounded {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    return Err(McpError::Transport(
                        "http post cancelled: transport torn down".to_string(),
                    ));
                }
                waited = tokio::time::timeout(self.handshake_timeout, send_fut) => {
                    match waited {
                        Ok(sent) => sent,
                        Err(_) => {
                            return Err(McpError::Transport(format!(
                                "http post timed out after {}",
                                format_go_duration(self.handshake_timeout)
                            )));
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    return Err(McpError::Transport(
                        "http post cancelled: transport torn down".to_string(),
                    ));
                }
                sent = send_fut => sent,
            }
        };
        match sent {
            Ok(r) => Ok(r),
            Err(e) => Err(McpError::Transport(format!(
                "failed to send mcp request: {e}"
            ))),
        }
    }

    fn spawn_get_stream(self: &Arc<Self>) {
        let transport = Arc::clone(self);
        tokio::spawn(async move {
            transport.run_get_stream().await;
        });
    }

    async fn run_get_stream(&self) {
        // Bearer first (Go `setMCPHeaders` on the GET stream too);
        // a token failure leaves the stream POST-only rather than
        // failing a session whose POSTs still work.
        let bearer = match self.oauth_bearer().await {
            Ok(bearer) => bearer,
            Err(e) => {
                eprintln!("MCP http: standalone SSE stream skipped (oauth token unavailable): {e}");
                return;
            }
        };
        let mut req = self.client.get(&self.url);
        req = self.apply_headers(req, Some("text/event-stream"));
        req = Self::apply_bearer(req, bearer.as_deref());
        let resp = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return,
            sent = req.send() => sent,
        };
        let mut resp = match resp {
            Ok(r) => r,
            Err(e) => {
                if self.cancel.is_cancelled() {
                    return;
                }
                self.fail_session(format!("standalone SSE request failed: {e}"));
                return;
            }
        };
        let status = resp.status();
        // Go non-strict tolerance: 405 (spec), 404, 401, and other
        // 4xx — plus a non-SSE content type — mean the server
        // offers no standalone stream: run POST-only.
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let base_ct = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if status == reqwest::StatusCode::METHOD_NOT_ALLOWED
            || (status.is_client_error())
            || base_ct != "text/event-stream"
        {
            eprintln!(
                "MCP http: standalone SSE stream unavailable (status {status}, content-type {content_type:?}); running POST-only"
            );
            return;
        }
        if !status.is_success() {
            self.fail_session(format!("standalone SSE stream failed: http {status}"));
            return;
        }
        let mut parser = SseParser::default();
        loop {
            let chunk = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return,
                next = resp.chunk() => next,
            };
            match chunk {
                Ok(Some(bytes)) => {
                    for data in parser.feed(&bytes) {
                        match serde_json::from_str::<Value>(&data) {
                            Ok(value) => {
                                if self.feed_incoming(value).await.is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                self.fail_session(format!("standalone SSE decode failed: {e}"));
                                return;
                            }
                        }
                    }
                }
                Ok(None) => {
                    // Stream ended. Go reconnects (5 tries, then
                    // fails the session); Task 1 documents the
                    // skip: POST-only continues and the next POST
                    // surfaces any real outage.
                    eprintln!(
                        "MCP http: standalone SSE stream ended; continuing POST-only (no resumability in this build)"
                    );
                    return;
                }
                Err(e) => {
                    if self.cancel.is_cancelled() {
                        return;
                    }
                    eprintln!("MCP http: standalone SSE stream read error: {e}");
                    return;
                }
            }
        }
    }

    async fn feed_incoming(&self, value: Value) -> Result<(), mpsc::error::SendError<Value>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(mpsc::error::SendError(Value::Null)),
            sent = self.incoming_tx.send(value) => sent,
        }
    }

    /// Strong self-reference (the installed `Arc<dyn _>` is the
    /// owner); `None` only before spawn completes/after teardown.
    fn self_arc(&self) -> Option<Arc<Self>> {
        lock(&self.self_weak).as_ref().and_then(|w| w.upgrade())
    }

    /// JSON POST response: read the whole body, decode one
    /// message, feed it to the dispatcher (Go `handleJSON`). A
    /// decode failure is terminal for the session.
    fn spawn_json_response_task(self: &Arc<Self>, resp: reqwest::Response, _call_id: Option<u64>) {
        let transport = Arc::clone(self);
        tokio::spawn(async move {
            let mut resp = resp;
            let mut body: Vec<u8> = Vec::new();
            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = transport.cancel.cancelled() => return,
                    next = resp.chunk() => next,
                };
                match chunk {
                    Ok(Some(bytes)) => body.extend_from_slice(&bytes),
                    Ok(None) => break,
                    Err(e) => {
                        if transport.cancel.is_cancelled() {
                            return;
                        }
                        transport.fail_session(format!("failed to read mcp POST response: {e}"));
                        return;
                    }
                }
            }
            match serde_json::from_slice::<Value>(&body) {
                Ok(value) => {
                    let _ = transport.feed_incoming(value).await;
                }
                Err(e) => {
                    transport.fail_session(format!("failed to decode mcp POST response: {e}"));
                }
            }
        });
    }

    /// SSE POST response: parse `data:` frames, feeding each
    /// decoded message to the dispatcher until the originating
    /// call's response id arrives (Go `processStream`). EOF
    /// before that response synthesizes Go's "request terminated
    /// without response" error so the pending waiter resolves
    /// instead of hanging.
    fn spawn_sse_response_task(self: &Arc<Self>, resp: reqwest::Response, call_id: Option<u64>) {
        let transport = Arc::clone(self);
        tokio::spawn(async move {
            let mut resp = resp;
            let mut parser = SseParser::default();
            let mut responded = false;
            'outer: loop {
                let chunk = tokio::select! {
                    biased;
                    _ = transport.cancel.cancelled() => return,
                    next = resp.chunk() => next,
                };
                match chunk {
                    Ok(Some(bytes)) => {
                        for data in parser.feed(&bytes) {
                            let value: Value = match serde_json::from_str(&data) {
                                Ok(v) => v,
                                Err(e) => {
                                    transport.fail_session(format!(
                                        "failed to decode mcp SSE event: {e}"
                                    ));
                                    return;
                                }
                            };
                            let is_response = call_id.is_some()
                                && value.get("method").is_none()
                                && value.get("id").and_then(Value::as_u64) == call_id;
                            if transport.feed_incoming(value).await.is_err() {
                                return;
                            }
                            if is_response {
                                responded = true;
                                break 'outer;
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(_) => {
                        if transport.cancel.is_cancelled() {
                            return;
                        }
                        break;
                    }
                }
            }
            if !responded
                && !transport.cancel.is_cancelled()
                && let Some(id) = call_id
            {
                let synthetic = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32000,
                        "message": "request terminated without response",
                    },
                });
                let _ = transport.feed_incoming(synthetic).await;
            }
        });
    }
}

/// Incremental SSE frame parser (one POST/GET response stream).
/// Buffers bytes across chunks (a frame may split anywhere),
/// dispatches on blank lines, joins multi-line `data:` fields,
/// and ignores comments, `id:`/`retry:` fields (resumability is a
/// documented skip), unknown fields, and non-`message` events.
/// Empty-data priming events dispatch nothing.
#[derive(Default)]
struct SseParser {
    buffer: Vec<u8>,
    data_lines: Vec<String>,
    event: String,
}

impl SseParser {
    /// Message payloads only (streamable HTTP paths): unnamed or
    /// `message` events with non-empty joined data. Empty-data
    /// events (priming frames) dispatch nothing — Go skips them
    /// (`streamable.go` processStream); feeding "" would fail decode.
    fn feed(&mut self, chunk: &[u8]) -> Vec<String> {
        self.feed_events(chunk)
            .into_iter()
            .filter(|(name, data)| (name.is_empty() || name == "message") && !data.is_empty())
            .map(|(_, data)| data)
            .collect()
    }

    /// All dispatched `(event-name, data)` pairs, including empty
    /// data and non-message names (legacy SSE needs the leading
    /// `endpoint` event verbatim).
    fn feed_events(&mut self, chunk: &[u8]) -> Vec<(String, String)> {
        self.buffer.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some(pos) = self.buffer.iter().position(|&b| b == b'\n') {
            let mut line: Vec<u8> = self.buffer.drain(..=pos).collect();
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = String::from_utf8_lossy(&line).into_owned();
            if line.is_empty() {
                if !self.data_lines.is_empty() {
                    out.push((self.event.clone(), self.data_lines.join("\n")));
                }
                self.data_lines.clear();
                self.event.clear();
                continue;
            }
            if line.starts_with(':') {
                continue;
            }
            if let Some(rest) = line.strip_prefix("data:") {
                self.data_lines
                    .push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
            } else if let Some(rest) = line.strip_prefix("event:") {
                self.event = rest.trim().to_string();
            }
            // id:/retry:/unknown fields ignored (documented skip).
        }
        out
    }
}

/// Legacy SSE transport (2024-11-05; Go `SSEClientTransport`,
/// `sse.go:407-565`): a hanging GET streams server→client
/// `message` events, its first event must be `endpoint` naming
/// the POST target, and client→server messages POST there
/// expecting 202. Differences from streamable HTTP, per the Go
/// oracle: no session-id/protocol-version headers (config headers
/// ride every request via Go's `headerRoundTripper`), no DELETE
/// on close (teardown cancels the GET body close, `sse.go:556-565`),
/// and any 2xx POST status is success (`sse.go:550-552`).
/// Endpoint values resolve against the configured URL with
/// `Url::join` (Go `parsedURL.Parse`, `sse.go:452`) — relative
/// values like `?sessionid=…` or `/messages?…` work. Stream EOF
/// or a decode failure fails the session (Go's stream goroutine
/// closes the connection, `sse.go:468-481`); empty-data frames are
/// skipped (T1 priming parity). No reconnect (Go client has none).
struct SseTransport {
    client: reqwest::Client,
    /// Announced POST endpoint (set once the endpoint event lands,
    /// before the transport is installed).
    endpoint: Mutex<reqwest::Url>,
    headers: Vec<(String, String)>,
    incoming_tx: mpsc::Sender<Value>,
    cancel: CancellationToken,
    session: std::sync::Weak<ServerSession>,
    generation: u64,
    handshake_timeout: Duration,
    /// OAuth handler when `oauth: true` (Go `oauthRoundTripper`):
    /// bearer on GET + POSTs, one refresh/authorize retry on 401.
    oauth: Option<Arc<McpOAuthHandler>>,
}

impl SseTransport {
    fn fail_session(&self, reason: String) {
        if let Some(session) = self.session.upgrade() {
            mark_exited(&session, self.generation, reason);
        }
    }

    /// Config headers (reserved names filtered) plus optional
    /// Accept, applied to an async request builder.
    fn apply_headers(
        &self,
        req: reqwest::RequestBuilder,
        accept: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut req = req;
        let mut pairs: Vec<(String, String)> = self
            .headers
            .iter()
            .filter(|(name, _)| !is_reserved_http_header(name))
            .filter(|(name, _)| self.oauth.is_none() || !name.eq_ignore_ascii_case("authorization"))
            .cloned()
            .collect();
        if let Some(accept) = accept {
            pairs.push(("accept".to_string(), accept.to_string()));
        }
        for (name, value) in pairs {
            match (
                reqwest::header::HeaderName::from_bytes(name.as_bytes()),
                reqwest::header::HeaderValue::from_str(&value),
            ) {
                (Ok(n), Ok(v)) => req = req.header(n, v),
                _ => eprintln!("MCP sse: skipping invalid config header {name:?}"),
            }
        }
        req
    }

    async fn oauth_bearer(&self) -> Result<Option<String>, McpError> {
        match &self.oauth {
            None => Ok(None),
            Some(handler) => Ok(handler
                .token_for_request()
                .await?
                .map(|tok| tok.access_token)),
        }
    }

    /// One POST attempt (handshake bound + cancel races shared by
    /// the first send and the single OAuth retry).
    async fn send_post_once(
        &self,
        body: Vec<u8>,
        bearer: Option<&str>,
        handshake_bounded: bool,
    ) -> Result<reqwest::Response, McpError> {
        let endpoint = lock(&self.endpoint).clone();
        let mut req = self.client.post(endpoint).body(body);
        req = self.apply_headers(req, None);
        req = req.header(reqwest::header::CONTENT_TYPE, "application/json");
        if let Some(token) = bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let send_fut = req.send();
        let sent = if handshake_bounded {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    return Err(McpError::Transport(
                        "http post cancelled: transport torn down".to_string(),
                    ));
                }
                waited = tokio::time::timeout(self.handshake_timeout, send_fut) => {
                    match waited {
                        Ok(sent) => sent,
                        Err(_) => {
                            return Err(McpError::Transport(format!(
                                "http post timed out after {}",
                                format_go_duration(self.handshake_timeout)
                            )));
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    return Err(McpError::Transport(
                        "http post cancelled: transport torn down".to_string(),
                    ));
                }
                sent = send_fut => sent,
            }
        };
        match sent {
            Ok(r) => Ok(r),
            Err(e) => Err(McpError::Transport(format!(
                "failed to send mcp request: {e}"
            ))),
        }
    }

    async fn feed_incoming(&self, value: Value) -> Result<(), mpsc::error::SendError<Value>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(mpsc::error::SendError(Value::Null)),
            sent = self.incoming_tx.send(value) => sent,
        }
    }

    /// Routes one dispatched SSE event; false stops the read loop.
    async fn handle_event(&self, name: &str, data: &str) -> bool {
        if !(name.is_empty() || name == "message") {
            return true; // later endpoint/custom events: ignore
        }
        if data.is_empty() {
            return true; // priming frame: skip (T1 parity)
        }
        match serde_json::from_str::<Value>(data) {
            Ok(value) => self.feed_incoming(value).await.is_ok(),
            Err(e) => {
                self.fail_session(format!("failed to decode sse event: {e}"));
                false
            }
        }
    }

    fn spawn_run_loop(
        self: &Arc<Self>,
        resp: reqwest::Response,
        parser: SseParser,
        queued: Vec<(String, String)>,
    ) {
        let transport = Arc::clone(self);
        tokio::spawn(async move {
            let mut resp = resp;
            let mut parser = parser;
            for (name, data) in &queued {
                if !transport.handle_event(name, data).await {
                    return;
                }
            }
            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = transport.cancel.cancelled() => return,
                    next = resp.chunk() => next,
                };
                match chunk {
                    Ok(Some(bytes)) => {
                        for (name, data) in parser.feed_events(&bytes) {
                            if !transport.handle_event(&name, &data).await {
                                return;
                            }
                        }
                    }
                    Ok(None) => {
                        if !transport.cancel.is_cancelled() {
                            transport.fail_session(
                                "sse stream ended: connection closed (EOF)".to_string(),
                            );
                        }
                        return;
                    }
                    Err(e) => {
                        if !transport.cancel.is_cancelled() {
                            transport.fail_session(format!("sse stream read failed: {e}"));
                        }
                        return;
                    }
                }
            }
        });
    }
}

impl McpTransport for SseTransport {
    fn send_jsonrpc<'a>(&'a self, bytes: Vec<u8>) -> TransportFuture<'a, Result<(), McpError>> {
        Box::pin(async move {
            let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            // Same T1 scoping: header bound for initialize/ping only.
            let handshake_bounded = matches!(
                parsed.get("method").and_then(Value::as_str),
                Some("initialize" | "ping")
            );
            let mut bearer = self.oauth_bearer().await?;
            let mut resp = self
                .send_post_once(bytes.clone(), bearer.as_deref(), handshake_bounded)
                .await?;
            // Go `oauthRoundTripper`: on 401/403 authorize (or, for
            // background sessions here, refresh) once and retry the
            // POST once; a second refusal surfaces as the plain
            // `failed to write` transport error below.
            if let Some(handler) = &self.oauth {
                let status_code = resp.status().as_u16();
                if status_code == 401 || status_code == 403 {
                    let www: Vec<String> = resp
                        .headers()
                        .get_all("www-authenticate")
                        .iter()
                        .filter_map(|v| v.to_str().ok().map(str::to_string))
                        .collect();
                    if let Some(fresh) = handler
                        .bearer_after_401(status_code, &www, &self.cancel)
                        .await?
                    {
                        bearer = Some(fresh);
                        resp = self
                            .send_post_once(bytes.clone(), bearer.as_deref(), handshake_bounded)
                            .await?;
                    }
                }
            }
            let status = resp.status();
            if status.is_success() {
                Ok(())
            } else {
                // Go `Write`: "failed to write: {resp.Status}"
                // (`sse.go:550-552`); the session core closes the
                // session on this Transport error.
                Err(McpError::Transport(format!("failed to write: {status}")))
            }
        })
    }

    fn teardown<'a>(
        &'a self,
        _session: &'a ServerSession,
        _timeout: Duration,
        _immediate_kill: bool,
    ) -> TransportFuture<'a, ()> {
        Box::pin(async move {
            // Legacy protocol has no DELETE: cancelling the token
            // drops the hanging GET (Go `Close` closes the body).
            self.cancel.cancel();
        })
    }

    fn teardown_sync(&self, _session: &ServerSession, _timeout: Duration) {
        self.cancel.cancel();
    }
}

/// Resolves an announced endpoint value against the configured
/// URL (Go `parsedURL.Parse`, `sse.go:452` — RFC 3986 reference
/// resolution via `Url::join`).
fn resolve_sse_endpoint(base: &reqwest::Url, announced: &str) -> Result<reqwest::Url, String> {
    base.join(announced).map_err(|e| e.to_string())
}

/// Connects the hanging GET, waits (bounded by the handshake
/// bound) for the leading `endpoint` event, resolves the POST
/// endpoint, installs the transport, and starts the read loop.
/// The wait races the caller token and the transport's own cancel
/// token (published in the session's pre-install slot before the
/// GET starts, so teardowns not holding `start_lock` can cancel
/// it); a post-await generation/shutdown/state recheck fences a
/// teardown that landed during the wait — stale connects abort
/// before install and drop the just-opened stream, so no POST is
/// ever sent from a dead episode. Any failure returns before
/// install: no dispatcher, no session state change beyond the
/// caller's Failed recording.
async fn spawn_sse_transport(
    session: &Arc<ServerSession>,
    caller_token: &CancellationToken,
    interactive: bool,
) -> Result<(), McpError> {
    let config = &session.config;
    let (url, headers) =
        resolve_url_and_headers(config, "mcp sse config requires a non-empty 'url' field")?;
    let oauth = if config.oauth {
        let handler = make_oauth_handler(session, &url, interactive)?;
        install_oauth_handler(session, Arc::clone(&handler));
        // Refresh-before-GET (Go roundTripper `TokenSource` call):
        // an invalid_grant here parks NeedsAuth via the caller.
        let bearer = handler.token_for_request().await?.map(|t| t.access_token);
        Some((handler, bearer))
    } else {
        None
    };
    let base_url = reqwest::Url::parse(&url)
        .map_err(|e| McpError::InvalidConfig(format!("invalid mcp url {url:?}: {e}")))?;
    let client = reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let handshake_timeout =
        Duration::from_millis(session.http_handshake_timeout_ms.load(Ordering::SeqCst));
    // An interactive OAuth spawn waits for the endpoint behind a
    // possible authorization flight, so the GET+endpoint wait is
    // bounded by the flight timeout, not the 30s handshake bound
    // (HTTP flights get OAUTH_FLIGHT_TIMEOUT the same way). A
    // timeout there parks NeedsAuth (OAuthRequired) below instead
    // of surfacing as a generic missing-endpoint transport error.
    let oauth_interactive = config.oauth && interactive;
    let endpoint_timeout = if oauth_interactive {
        Duration::from_millis(session.oauth_flight_timeout_ms.load(Ordering::SeqCst))
    } else {
        handshake_timeout
    };
    let generation = {
        let mut inner = lock(&session.inner);
        inner.generation += 1;
        inner.exited = false;
        inner.shutdown = false;
        inner.pid = None;
        inner.generation
    };
    let (incoming_tx, incoming_rx) = mpsc::channel(INCOMING_QUEUE_CAPACITY);
    let transport = Arc::new(SseTransport {
        client: client.clone(),
        endpoint: Mutex::new(base_url.clone()),
        headers,
        incoming_tx,
        cancel: CancellationToken::new(),
        session: Arc::downgrade(session),
        generation,
        handshake_timeout,
        oauth: oauth.as_ref().map(|(h, _)| Arc::clone(h)),
    });

    // GET + first-event acquisition (Go `Connect`, `sse.go:408-484`).
    let initial_bearer = oauth.as_ref().and_then(|(_, b)| b.clone());
    let connect = async {
        let mut bearer = initial_bearer;
        let mut req = client.get(base_url.as_str());
        req = transport.apply_headers(req, Some("text/event-stream"));
        if let Some(token) = &bearer {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let mut resp = req
            .send()
            .await
            .map_err(|e| McpError::Transport(format!("failed to connect: {e}")))?;
        // Go `oauthRoundTripper`: a refused GET authorizes (or, on
        // background sessions here, refreshes) once and retries.
        if let Some(handler) = &oauth {
            let status_code = resp.status().as_u16();
            if status_code == 401 || status_code == 403 {
                let www: Vec<String> = resp
                    .headers()
                    .get_all("www-authenticate")
                    .iter()
                    .filter_map(|v| v.to_str().ok().map(str::to_string))
                    .collect();
                if let Some(fresh) = handler
                    .0
                    .bearer_after_401(status_code, &www, &transport.cancel)
                    .await?
                {
                    bearer = Some(fresh);
                    let mut retry = client.get(base_url.as_str());
                    retry = transport.apply_headers(retry, Some("text/event-stream"));
                    if let Some(token) = &bearer {
                        retry = retry.header("authorization", format!("Bearer {token}"));
                    }
                    resp = retry
                        .send()
                        .await
                        .map_err(|e| McpError::Transport(format!("failed to connect: {e}")))?;
                }
            }
        }
        let status = resp.status();
        if !status.is_success() {
            return Err(McpError::Transport(format!("failed to connect: {status}")));
        }
        let mut parser = SseParser::default();
        let mut first: Option<(String, String)> = None;
        let mut queued: Vec<(String, String)> = Vec::new();
        while first.is_none() {
            let chunk = resp
                .chunk()
                .await
                .map_err(|e| McpError::Transport(format!("missing endpoint: {e}")))?;
            let Some(bytes) = chunk else {
                return Err(McpError::Transport(
                    "missing endpoint: stream ended before endpoint event".to_string(),
                ));
            };
            for event in parser.feed_events(&bytes) {
                if first.is_none() {
                    first = Some(event);
                } else {
                    queued.push(event);
                }
            }
        }
        let (name, data) = first.expect("loop exits only with a first event");
        if name != "endpoint" {
            return Err(McpError::Transport(format!(
                "missing endpoint: first event is {name:?}, want \"endpoint\""
            )));
        }
        let endpoint = resolve_sse_endpoint(&base_url, &data)
            .map_err(|e| McpError::Transport(format!("missing endpoint: {e}")))?;
        Ok::<_, McpError>((endpoint, resp, parser, queued))
    };
    // Publish the cancel token BEFORE the GET starts: teardowns
    // that find no installed transport cancel through this slot.
    *lock(&session.pending_cancel) = Some(transport.cancel.clone());
    let outcome = tokio::select! {
        biased;
        _ = caller_token.cancelled() => Err(McpError::Cancelled),
        _ = transport.cancel.cancelled() => Err(McpError::Transport(
            "missing endpoint: transport cancelled".to_string(),
        )),
        waited = tokio::time::timeout(endpoint_timeout, connect) => {
            match waited {
                Ok(result) => result,
                Err(_) => {
                    let msg = format!(
                        "missing endpoint: timed out waiting for endpoint event after {}",
                        format_go_duration(endpoint_timeout)
                    );
                    if oauth_interactive {
                        Err(McpError::OAuthRequired(msg))
                    } else {
                        Err(McpError::Transport(msg))
                    }
                }
            }
        }
    };
    // Clear the pre-install slot (teardown may already have taken
    // it — either way this connect no longer owns it).
    let _ = lock(&session.pending_cancel).take();
    let (endpoint, resp, parser, queued) = match outcome {
        Ok(acquired) => acquired,
        Err(err) => {
            transport.cancel.cancel();
            return Err(err);
        }
    };
    // Fence: a teardown that raced the wait (disable parked,
    // shutdown flag set, generation retired) must not see this
    // transport installed — drop the stream, send nothing.
    let stale = {
        let inner = lock(&session.inner);
        inner.generation != generation
            || inner.shutdown
            || matches!(inner.state, McpState::Disabled | McpState::Closed)
    };
    if stale {
        transport.cancel.cancel();
        drop(resp);
        return Err(McpError::Transport("connection closed".to_string()));
    }
    *lock(&transport.endpoint) = endpoint;
    let concrete = Arc::clone(&transport);
    let dyn_transport: Arc<dyn McpTransport> = transport;
    install_transport(session, dyn_transport, incoming_rx, generation).await;
    concrete.spawn_run_loop(resp, parser, queued);
    Ok(())
}

/// Env-expands an HTTP/SSE config URL and headers (shared by the
/// streamable HTTP and legacy SSE spawns; Go `ResolvedURL`/
/// `ResolvedHeaders` parity — see `spawn_http_transport`).
/// Returns the trimmed expanded URL and the expanded,
/// non-empty header pairs. An empty expanded URL fails with
/// `empty_url_msg` (wording differs per transport) before any
/// header expansion runs.
fn resolve_url_and_headers(
    config: &McpServerConfig,
    empty_url_msg: &'static str,
) -> Result<(String, Vec<(String, String)>), McpError> {
    let url = expand_value(&config.url)
        .map_err(|e| McpError::InvalidConfig(format!("invalid mcp url: {e}")))?
        .trim()
        .to_string();
    // Empty-URL error precedes header expansion (Go construction
    // order, `init.go` MCPSSE/MCPHttp branches): a config with an
    // empty URL *and* a bad header var reports the URL.
    if url.is_empty() {
        return Err(McpError::InvalidConfig(empty_url_msg.to_string()));
    }
    reqwest::Url::parse(&url)
        .map_err(|e| McpError::InvalidConfig(format!("invalid mcp url {url:?}: {e}")))?;
    let mut headers: Vec<(String, String)> = Vec::new();
    for (key, value) in &config.headers {
        let expanded = expand_value(value)
            .map_err(|e| McpError::InvalidConfig(format!("header {key}: {e}")))?;
        if !expanded.is_empty() {
            headers.push((key.clone(), expanded));
        }
    }
    Ok((url, headers))
}

/// Creates the streamable HTTP transport for a session and starts
/// its dispatcher. The URL and config headers are env-expanded
/// via [`resolve_url_and_headers`] (the existing `expand_value`
/// subset — same semantics as stdio command expansion, `$(...)`
/// stays literal per the pinned divergence documented on
/// `expand_value`; Go `ResolvedURL`/`ReresolvedHeaders` parity);
/// headers whose expansion is empty are omitted (Go
/// `config.MCPConfig` parity). Expansion or parse failure fails
/// the connect cleanly with no transport installed.
async fn spawn_http_transport(
    session: &Arc<ServerSession>,
    interactive: bool,
) -> Result<(), McpError> {
    let config = &session.config;
    let (url, headers) =
        resolve_url_and_headers(config, "mcp http config requires a non-empty 'url' field")?;
    let oauth = if config.oauth {
        let handler = make_oauth_handler(session, &url, interactive)?;
        install_oauth_handler(session, Arc::clone(&handler));
        Some(handler)
    } else {
        None
    };
    let client = reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let generation = {
        let mut inner = lock(&session.inner);
        inner.generation += 1;
        inner.exited = false;
        inner.shutdown = false;
        inner.pid = None;
        inner.generation
    };
    let (incoming_tx, incoming_rx) = mpsc::channel(INCOMING_QUEUE_CAPACITY);
    let transport = Arc::new(HttpTransport {
        client,
        url,
        headers,
        session_id: Mutex::new(None),
        session_missing: AtomicBool::new(false),
        protocol_version: Mutex::new(None),
        incoming_tx,
        cancel: CancellationToken::new(),
        session: Arc::downgrade(session),
        generation,
        handshake_timeout: Duration::from_millis(
            session.http_handshake_timeout_ms.load(Ordering::SeqCst),
        ),
        get_started: AtomicBool::new(false),
        self_weak: Mutex::new(None),
        oauth,
    });
    *lock(&transport.self_weak) = Some(Arc::downgrade(&transport));
    let dyn_transport: Arc<dyn McpTransport> = transport;
    install_transport(session, dyn_transport, incoming_rx, generation).await;
    Ok(())
}

/// Dispatches transport creation by config type. `token` is the
/// connect caller's token (only legacy SSE races it during its
/// pre-install GET/endpoint wait).
async fn spawn_transport(
    session: &Arc<ServerSession>,
    workspace_dir: &Path,
    token: &CancellationToken,
    interactive: bool,
) -> Result<(), McpError> {
    match session.config.effective_transport() {
        "stdio" => spawn_stdio_transport(session, workspace_dir).await,
        "http" => spawn_http_transport(session, interactive).await,
        "sse" => spawn_sse_transport(session, token, interactive).await,
        other => Err(McpError::UnsupportedTransport {
            server: session.name.clone(),
            transport: other.to_string(),
        }),
    }
}

impl McpTransport for HttpTransport {
    fn send_jsonrpc<'a>(&'a self, bytes: Vec<u8>) -> TransportFuture<'a, Result<(), McpError>> {
        Box::pin(async move {
            let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let is_call = parsed.get("method").is_some() && parsed.get("id").is_some();
            let call_id = parsed.get("id").and_then(Value::as_u64);

            // Header bound applies ONLY to handshake-class methods
            // (initialize/ping — the session layer bounds those
            // with mcpTimeout too). Tool calls and everything else
            // are token-bound only, like stdio: a slow JSON-mode
            // server that delays response headers past the bound
            // must not fail the call or the session.
            let handshake_bounded = matches!(
                parsed.get("method").and_then(Value::as_str),
                Some("initialize" | "ping")
            );
            let mut bearer = self.oauth_bearer().await?;
            let mut resp = self
                .send_post_once(bytes.clone(), bearer.as_deref(), handshake_bounded)
                .await?;
            // OAuth 401 handling (Go SDK streamable): authorize or
            // refresh ONCE, retry ONCE; a second 401 parks
            // NeedsAuth via OAuthRequired — never a retry storm.
            // Non-OAuth transports keep the Task 1 error paths.
            if let Some(handler) = &self.oauth {
                let status_code = resp.status().as_u16();
                if status_code == 401 || status_code == 403 {
                    let www: Vec<String> = resp
                        .headers()
                        .get_all("www-authenticate")
                        .iter()
                        .filter_map(|v| v.to_str().ok().map(str::to_string))
                        .collect();
                    if let Some(fresh) = handler
                        .bearer_after_401(status_code, &www, &self.cancel)
                        .await?
                    {
                        bearer = Some(fresh);
                        resp = self
                            .send_post_once(bytes.clone(), bearer.as_deref(), handshake_bounded)
                            .await?;
                        let retry_status = resp.status();
                        let retry_code = retry_status.as_u16();
                        if retry_code == 401
                            || (retry_code == 403
                                && parse_www_authenticate(&www).error == "insufficient_scope")
                        {
                            // Background revoke: refresh succeeded
                            // but the retry still draws 401 — the
                            // stored token is dead; clear it before
                            // parking NeedsAuth (Go parity).
                            if !handler.interactive {
                                handler.clear_stored();
                            }
                            return Err(McpError::OAuthRequired(format!(
                                "http {retry_status} from mcp server: unauthorized after oauth retry"
                            )));
                        }
                    }
                }
            }
            let status = resp.status();
            let resp_session_id = resp
                .headers()
                .get(HTTP_SESSION_ID_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
                .filter(|s| !s.is_empty());

            if status == reqwest::StatusCode::NOT_FOUND && self.session_id().is_some() {
                // Go ErrSessionMissing: session already gone
                // server-side; teardown skips the DELETE.
                self.session_missing.store(true, Ordering::SeqCst);
                return Err(McpError::Transport(format!(
                    "mcp session not found (http 404, session id: {})",
                    self.session_id().unwrap_or_default()
                )));
            }
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                if let Ok(value) = serde_json::from_str::<Value>(&body)
                    && let Some(error) = value.get("error")
                {
                    // Go checkResponse default: surface the
                    // JSON-RPC error as a per-call rejection; the
                    // session itself survives.
                    return Err(McpError::Rpc {
                        code: error.get("code").and_then(Value::as_i64).unwrap_or(0),
                        message: error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        data: error.get("data").cloned(),
                    });
                }
                let snippet: String = body.chars().take(200).collect();
                return Err(McpError::Transport(format!(
                    "http {status} from mcp server: {snippet}"
                )));
            }

            // Capture session id (first wins; mismatch errors).
            if let Some(new_id) = resp_session_id {
                let mut guard = lock(&self.session_id);
                match &*guard {
                    None => *guard = Some(new_id),
                    Some(existing) if *existing == new_id => {}
                    Some(existing) => {
                        return Err(McpError::Transport(format!(
                            "mismatching session IDs {existing:?} and {new_id:?}"
                        )));
                    }
                }
            }

            if !is_call {
                // Notification/response POST: 202/204 expected, no
                // response body to read (Go parity; a stray 200
                // body is drained and ignored).
                let mut resp = resp;
                let _ = resp.chunk().await;
                return Ok(());
            }

            let content_type = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let base_ct = content_type
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            match base_ct.as_str() {
                "application/json" => match self.self_arc() {
                    Some(transport) => {
                        transport.spawn_json_response_task(resp, call_id);
                        Ok(())
                    }
                    None => Err(McpError::Transport("http transport closed".to_string())),
                },
                "text/event-stream" => match self.self_arc() {
                    Some(transport) => {
                        transport.spawn_sse_response_task(resp, call_id);
                        Ok(())
                    }
                    None => Err(McpError::Transport("http transport closed".to_string())),
                },
                other => Err(McpError::Transport(format!(
                    "unsupported content type {other:?} in mcp POST response"
                ))),
            }
        })
    }

    fn teardown<'a>(
        &'a self,
        _session: &'a ServerSession,
        timeout: Duration,
        _immediate_kill: bool,
    ) -> TransportFuture<'a, ()> {
        Box::pin(async move {
            // Best-effort DELETE first (Go Close order), bounded;
            // errors are logged and ignored.
            if !self.session_missing.load(Ordering::SeqCst) && self.session_id().is_some() {
                let bound = timeout
                    .min(HTTP_DELETE_TIMEOUT)
                    .max(Duration::from_millis(500));
                let mut req = self.client.delete(&self.url);
                req = self.apply_headers(req, None);
                if let Some(handler) = &self.oauth
                    && let Some(access) = handler.cached_access_token()
                {
                    req = req.header("authorization", format!("Bearer {access}"));
                }
                match tokio::time::timeout(bound, req.send()).await {
                    Ok(Ok(resp)) => {
                        if !resp.status().is_success() {
                            eprintln!("MCP http: session DELETE answered http {}", resp.status());
                        }
                    }
                    Ok(Err(e)) => {
                        eprintln!("MCP http: session DELETE failed (ignored): {e}");
                    }
                    Err(_) => {
                        eprintln!("MCP http: session DELETE timed out (ignored)");
                    }
                }
            }
            // Cancel the GET stream (and any POST body reads).
            self.cancel.cancel();
        })
    }

    fn teardown_sync(&self, _session: &ServerSession, timeout: Duration) {
        // Bounded best-effort DELETE before cancel (same order as
        // the async path), driven on a spawned std thread with a
        // reqwest blocking client (bedrock `remote_client`
        // pattern: blocking reqwest never runs on an async runtime
        // thread — this thread only recv_timeouts). The bound is
        // min(caller budget, HTTP_DELETE_TIMEOUT) with NO floor:
        // the sync caller's budget always wins. Errors ignored.
        if !self.session_missing.load(Ordering::SeqCst) && self.session_id().is_some() {
            let bound = timeout.min(HTTP_DELETE_TIMEOUT);
            if bound.is_zero() {
                eprintln!("MCP http: session DELETE skipped (zero teardown budget)");
            } else {
                let url = self.url.clone();
                let mut headers = self.resolved_headers(None);
                if let Some(handler) = &self.oauth
                    && let Some(access) = handler.cached_access_token()
                {
                    headers.push(("authorization".to_string(), format!("Bearer {access}")));
                }
                let (tx, rx) = std::sync::mpsc::channel::<Result<u16, String>>();
                std::thread::spawn(move || {
                    let result = (|| -> Result<u16, String> {
                        let client = reqwest::blocking::Client::builder()
                            .timeout(bound)
                            .build()
                            .map_err(|e| e.to_string())?;
                        let mut req = client.delete(&url);
                        for (name, value) in &headers {
                            if let (Ok(n), Ok(v)) = (
                                reqwest::header::HeaderName::from_bytes(name.as_bytes()),
                                reqwest::header::HeaderValue::from_str(value),
                            ) {
                                req = req.header(n, v);
                            }
                        }
                        let resp = req.send().map_err(|e| e.to_string())?;
                        Ok(resp.status().as_u16())
                    })();
                    let _ = tx.send(result);
                });
                match rx.recv_timeout(bound) {
                    Ok(Ok(status)) => {
                        if !(200..300).contains(&status) {
                            eprintln!("MCP http: session DELETE answered http {status}");
                        }
                    }
                    Ok(Err(e)) => {
                        eprintln!("MCP http: session DELETE failed (ignored): {e}");
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        eprintln!("MCP http: session DELETE timed out (ignored)");
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        eprintln!("MCP http: session DELETE worker exited (ignored)");
                    }
                }
            }
        }
        self.cancel.cancel();
    }

    fn set_protocol_version(&self, version: String) {
        *lock(&self.protocol_version) = Some(version);
    }

    fn on_initialized(&self) {
        // Go `sessionUpdated`: protocol >= 2026-07-28 removed the
        // standalone GET stream — stay POST-only.
        if let Some(version) = lock(&self.protocol_version).clone()
            && !standalone_sse_supported(&version)
        {
            eprintln!(
                "MCP http: standalone SSE stream skipped for protocol version {version} (removed in {STANDALONE_SSE_REMOVED_VERSION})"
            );
            return;
        }
        if self.get_started.swap(true, Ordering::SeqCst) {
            return;
        }
        // The installed Arc<dyn McpTransport> is the strong owner;
        // upgrade the weak self-reference (set at spawn) to run
        // the GET stream. After teardown takes the transport the
        // upgrade fails and nothing starts — correct by design.
        let weak = lock(&self.self_weak).clone();
        if let Some(weak) = weak
            && let Some(transport) = weak.upgrade()
        {
            transport.spawn_get_stream();
        }
    }
}

#[cfg(unix)]
async fn spawn_stdio_transport(
    session: &Arc<ServerSession>,
    workspace_dir: &Path,
) -> Result<(), McpError> {
    let config = &session.config;
    // Go resolves command/args/env through the shell resolver at
    // spawn (createTransport/ResolvedArgs/ResolvedEnv); mirror its
    // error prefixes so failures identify the offending field.
    let command = expand_value(&config.command)
        .map_err(|e| McpError::InvalidConfig(format!("invalid mcp command: {e}")))?;
    let mut args = Vec::with_capacity(config.args.len());
    for (index, arg) in config.args.iter().enumerate() {
        args.push(
            expand_value(arg).map_err(|e| McpError::InvalidConfig(format!("arg {index}: {e}")))?,
        );
    }
    let mut env = BTreeMap::new();
    for (key, value) in &config.env {
        let expanded =
            expand_value(value).map_err(|e| McpError::InvalidConfig(format!("env {key}: {e}")))?;
        env.insert(key.clone(), expanded);
    }
    if let Some(err) = nul_error(&command, &args, &env) {
        return Err(McpError::InvalidConfig(err));
    }
    let mut cmd = Command::new(expand_tilde(&command));
    cmd.args(&args)
        .envs(&env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if !workspace_dir.as_os_str().is_empty() {
        cmd.current_dir(workspace_dir);
    }
    // Own process group (Go `Setpgid=true`, `process_unix.go`):
    // pgid == pid, so `kill(-pid, ...)` reaps grandchildren too.
    //
    // SAFETY: `pre_exec` runs in the child after fork, before exec.
    // `setpgid` touches no memory and is async-signal-safe.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut child = cmd.spawn().map_err(|e| {
        McpError::Transport(format!(
            "failed to start MCP server '{}': {e}",
            session.name
        ))
    })?;
    let pid = child.id();
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        let _ = child.kill().await;
        let _ = child.wait().await;
        return Err(McpError::Transport(format!(
            "mcp server '{}' pipes unavailable",
            session.name
        )));
    };
    let child_arc = Arc::new(AsyncMutex::new(child));
    let generation = {
        let mut inner = lock(&session.inner);
        inner.generation += 1;
        inner.exited = false;
        inner.shutdown = false;
        inner.pid = pid;
        inner.generation
    };
    let (writer_tx, writer_rx) = mpsc::channel(WRITER_QUEUE_CAPACITY);
    let (incoming_tx, incoming_rx) = mpsc::channel(INCOMING_QUEUE_CAPACITY);
    let busy = Arc::new(AtomicBool::new(false));
    let transport: Arc<dyn McpTransport> = Arc::new(StdioTransport {
        name: session.name.clone(),
        writer: AsyncMutex::new(Some(writer_tx)),
        writer_busy: Arc::clone(&busy),
        child: Some(Arc::clone(&child_arc)),
        pid,
    });
    install_transport(session, transport, incoming_rx, generation).await;

    spawn_writer(Arc::clone(session), generation, stdin, writer_rx, busy);
    spawn_stderr_pump(Arc::clone(session), stderr);
    spawn_reader(session.name.clone(), incoming_tx, stdout);
    spawn_waiter(Arc::clone(session), generation, child_arc);
    Ok(())
}

/// Single writer task owning the child's stdin: every frame
/// (requests, notifications, server-request replies) goes through
/// this queue, so a blocked pipe write never stalls the reader
/// and cancellation can be raced against queueing.
#[cfg(unix)]
fn spawn_writer(
    session: Arc<ServerSession>,
    generation: u64,
    mut stdin: ChildStdin,
    mut rx: mpsc::Receiver<Vec<u8>>,
    busy: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            busy.store(true, Ordering::SeqCst);
            let result = stdin.write_all(&bytes).await;
            let result = match result {
                Ok(()) => stdin.flush().await,
                Err(e) => Err(e),
            };
            busy.store(false, Ordering::SeqCst);
            if let Err(e) = result {
                mark_exited(
                    &session,
                    generation,
                    format!("failed to write to mcp server '{}': {e}", session.name),
                );
                break;
            }
        }
        busy.store(false, Ordering::SeqCst);
    });
}

#[cfg(not(unix))]
async fn spawn_stdio_transport(
    _session: &Arc<ServerSession>,
    _workspace_dir: &Path,
) -> Result<(), McpError> {
    Err(McpError::Transport(
        "stdio transport unavailable on this platform".to_string(),
    ))
}

#[cfg(unix)]
fn spawn_stderr_pump(session: Arc<ServerSession>, stderr: tokio::process::ChildStderr) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            {
                let mut inner = lock(&session.inner);
                inner.stderr_tail.push_back(line.clone());
                while inner.stderr_tail.len() > STDERR_TAIL_CAPACITY {
                    inner.stderr_tail.pop_front();
                }
            }
            eprintln!("MCP server {}: {line}", session.name);
        }
    });
}

/// Validates, renders, and queues one channel notification for
/// server-side injection (Go `publishChannelMessageScoped` with
/// must-deliver semantics). Malformed payloads are dropped (fail
/// closed). A failed send means the consumer went away
/// (workspace teardown); the push is dropped with it.
fn publish_channel_push(session: &ServerSession, params: &Value) {
    let Some(parsed) = parse_channel_params(params) else {
        eprintln!(
            "Dropping malformed channel notification (server {})",
            session.name
        );
        return;
    };
    let push = ChannelPush {
        server: session.name.clone(),
        rendered: render_channel(&session.name, &parsed),
        content: parsed.content.clone(),
        meta: parsed.meta_with_source(&session.name),
    };
    // Bounded must-deliver: never block the reader; a full queue
    // drops + counts (Go PublishMustDeliver drop-count parity;
    // Go waits up to 50ms for space, we drop immediately).
    match session.channel_tx.try_send(push) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(_)) => {
            let dropped = session.channel_dropped.fetch_add(1, Ordering::SeqCst) + 1;
            eprintln!(
                "Channel push dropped: queue full (server {}) dropped={dropped}",
                session.name
            );
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            session.channel_dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Stdio reader bridge: parses NDJSON lines off the child's
/// stdout and feeds values into the session-core incoming
/// channel. Routing (server requests, channel gate, pending
/// correlation) lives in the dispatcher — the reader no longer
/// blocks on server-request replies, and FIFO ordering through
/// the single dispatcher preserves the previous wire semantics.
/// EOF drops the sender; the dispatcher marks the session exited.
#[cfg(unix)]
fn spawn_reader(name: String, incoming_tx: mpsc::Sender<Value>, stdout: ChildStdout) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.trim().is_empty() {
                continue;
            }
            let value: Value = match serde_json::from_str(&line) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("MCP server {name} sent invalid JSON: {e}: {line}");
                    continue;
                }
            };
            if incoming_tx.send(value).await.is_err() {
                break;
            }
        }
    });
}

/// Session-core dispatch loop: consumes the transport incoming
/// channel and routes each message (server requests answered via
/// the send path, channel pushes gated/published, notifications
/// broadcast, responses correlated into the pending map — a miss
/// discards late responses for cancelled calls). Channel close
/// marks the session exited for this generation.
fn spawn_dispatcher(session: Arc<ServerSession>, generation: u64, mut rx: mpsc::Receiver<Value>) {
    tokio::spawn(async move {
        while let Some(value) = rx.recv().await {
            route_incoming(&session, value).await;
        }
        mark_exited(
            &session,
            generation,
            "server exited: connection closed (EOF)".to_string(),
        );
    });
}

async fn route_incoming(session: &ServerSession, value: Value) {
    if let Some(method) = value.get("method").and_then(Value::as_str) {
        let method = method.to_string();
        if let Some(id) = value.get("id").cloned() {
            // Server -> client request. Crush installs no
            // sampling/elicitation handlers: answer ping,
            // refuse the rest as method-not-found.
            let response = if method == "ping" {
                json!({"jsonrpc": "2.0", "id": id, "result": {}})
            } else {
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": CODE_METHOD_NOT_FOUND,
                        "message": format!("Method not found: {method}"),
                    }
                })
            };
            let _ = write_line(session, &response, None).await;
        } else if method == CHANNEL_NOTIFICATION_METHOD {
            // Channel push: intercepted at the session core
            // (Go `channelConn.Read`), never forwarded to the
            // generic notification stream. The gate decides
            // publish/buffer/drop; publication is validate +
            // render + queue.
            let params = value.get("params").cloned().unwrap_or(Value::Null);
            if let Some(params) = session.gate_accept(&params) {
                publish_channel_push(session, &params);
            }
        } else {
            // Server notification: forward to subscribers
            // (list-changed, logging).
            let _ = session.notifications.send(value);
        }
        return;
    }
    if let Some(id) = value.get("id").and_then(Value::as_u64) {
        let sender = lock(&session.inner).pending.remove(&id);
        if let Some(sender) = sender {
            let _ = sender.send(Ok(value));
        }
        // Pending miss: late response for a cancelled call (or a
        // duplicate) — discard, session unaffected.
    }
}

#[cfg(unix)]
fn spawn_waiter(session: Arc<ServerSession>, generation: u64, child: Arc<AsyncMutex<Child>>) {
    tokio::spawn(async move {
        loop {
            // Reap first: try_wait reaps a zombie even if this
            // generation was already retired by terminate_transport.
            let exited = {
                let mut guard = child.lock().await;
                match guard.try_wait() {
                    Ok(Some(status)) => Some(format!("server exited ({status})")),
                    Ok(None) => None,
                    Err(e) => Some(format!("server exited: failed to wait: {e}")),
                }
            };
            if let Some(reason) = exited {
                // Only the current generation may flag the session
                // exited: a stale waiter reaping the previous
                // process must not poison a fresh transport.
                if lock(&session.inner).generation == generation {
                    lock(&session.inner).exited = true;
                }
                mark_exited(&session, generation, reason);
                return;
            }
            // Retire when this transport generation is replaced.
            if lock(&session.inner).generation != generation {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });
}

/// Pings a session bounded by mcpTimeout (Go `pingSession`):
/// method-not-found means the server answered and just lacks
/// `ping`, which counts as healthy.
async fn ping_session(
    session: &Arc<ServerSession>,
    token: &CancellationToken,
) -> Result<(), McpError> {
    match request(
        session,
        "ping",
        json!({}),
        Some(token),
        Some(session.config.timeout_duration()),
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(e) if e.is_method_not_found() => Ok(()),
        Err(e) => Err(e),
    }
}

/// Spawns the transport and runs the initialize handshake, then
/// populates the tools/prompts caches and marks the session Ready.
/// Any failure kills the process group (Go cancel parity), lands
/// the session in Failed, and returns the error.
async fn connect(
    session: &Arc<ServerSession>,
    workspace_dir: &Path,
    token: &CancellationToken,
    budget: Duration,
    interactive: bool,
) -> Result<(), McpError> {
    // Episode entry (Go `goInitClient` generation capture): bump
    // + capture the lifecycle generation and stamp Connecting
    // under one lock hold. A disable/replace/shutdown that
    // already landed (terminal Disabled/Closed) refuses the
    // episode outright — never stamp Connecting over it. A
    // teardown landing AFTER this point bumps the episode, and
    // the commit points below discard this episode's result.
    let episode = {
        let mut inner = lock(&session.inner);
        if matches!(inner.state, McpState::Disabled | McpState::Closed) {
            return Err(McpError::NotReady {
                server: session.name.clone(),
                state: inner.state,
                error: inner.error.clone(),
            });
        }
        inner.episode += 1;
        // Stamp this session's episode deadline at connect start:
        // every waiter on this Connecting episode (ready_session
        // calls) shares this one deadline — never re-derived from
        // a stale manager arm time, and never stacked fresh per
        // call. Repeated ready_session calls during the episode
        // all bound by this same instant.
        inner.state = McpState::Connecting;
        inner.error = None;
        inner.connect_deadline = Some(Instant::now() + budget);
        inner.episode
    };
    // Fresh gate per connect episode (Go `newChannelGate`):
    // pushes arriving during negotiation buffer until resolve.
    session.gate_reset();
    // A new connect episode is alive by definition; clear the
    // refresh-kill marker alongside the shutdown reset
    // `spawn_transport` performs for the fresh transport.
    session.refresh_killed.store(false, Ordering::SeqCst);
    match connect_inner(session, workspace_dir, token, episode, interactive).await {
        Ok(()) => Ok(()),
        Err(err) => {
            // Go: session context cancel SIGKILLs the whole group.
            // Always reap the transport (a discarded episode must
            // not orphan its process), but commit Failed only when
            // this episode is still current and no terminal
            // lifecycle state has landed meanwhile — a mid-handshake
            // disable keeps its Disabled state. The handler close
            // inside terminate is episode-guarded so a losing
            // episode cannot kill a winner's in-flight flight.
            terminate_transport_inner(
                session,
                Duration::from_secs(1),
                true,
                "connection closed",
                Some(episode),
            )
            .await;
            {
                let mut inner = lock(&session.inner);
                if inner.episode == episode
                    && !matches!(inner.state, McpState::Disabled | McpState::Closed)
                {
                    // terminate sets shutdown; clear it so lazy renew
                    // is allowed, then record the failure.
                    inner.shutdown = false;
                    // Go `initClient` OAuth mapping (`isOAuthInitErr`):
                    // a token that is missing/unrefreshable parks
                    // NeedsAuth (prompting re-auth) instead of
                    // Failed — interactive-flight failures park the
                    // same way so `pending-auth` keeps listing the
                    // server and a retry never storms.
                    if session.config.oauth
                        && matches!(err, McpError::OAuthRequired(_) | McpError::OAuthFailed(_))
                    {
                        inner.state = McpState::NeedsAuth;
                    } else {
                        inner.state = McpState::Failed;
                    }
                    inner.error = Some(err.to_string());
                }
            }
            Err(err)
        }
    }
}

async fn connect_inner(
    session: &Arc<ServerSession>,
    workspace_dir: &Path,
    token: &CancellationToken,
    episode: u64,
    interactive: bool,
) -> Result<(), McpError> {
    spawn_transport(session, workspace_dir, token, interactive).await?;
    let timeout = session.config.timeout_duration();

    let params = json!({
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {"roots": {"listChanged": true}},
        "clientInfo": {
            "name": CLIENT_NAME,
            "title": CLIENT_TITLE,
            "version": env!("CARGO_PKG_VERSION"),
        },
    });
    let init = request(session, "initialize", params, Some(token), Some(timeout)).await?;

    let protocol_version = init
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if !SUPPORTED_PROTOCOL_VERSIONS.contains(&protocol_version.as_str()) {
        return Err(McpError::Protocol(format!(
            "unsupported protocol version: {protocol_version:?}"
        )));
    }
    {
        let mut inner = lock(&session.inner);
        inner.protocol_version = Some(protocol_version.clone());
        inner.server_info = init.get("serverInfo").cloned().unwrap_or(Value::Null);
        inner.capabilities = init.get("capabilities").cloned().unwrap_or(Value::Null);
    }
    // Transport hook (Go `sessionUpdated`): record the negotiated
    // version for the protocol-version header and, for HTTP, open
    // the standalone GET stream before `notifications/initialized`
    // so the header/stream exist from the first post-init POST.
    if let Some(transport) = session.transport_arc().await {
        transport.set_protocol_version(protocol_version);
        transport.on_initialized();
    }

    write_line(
        session,
        &json!({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}),
        Some(token),
    )
    .await?;

    // Resolve the channel gate (Go `initClient`): open only when
    // the server both declared the claude/channel capability and
    // was opted in (`channel_enabled`). Resolving drains pushes
    // buffered during negotiation so a fast server does not lose
    // early events; otherwise the buffer is discarded (fail
    // closed).
    let is_channel =
        session.channel_opt_in() && has_channel_capability(&lock(&session.inner).capabilities);
    let buffered = session.gate_resolve(is_channel);
    if is_channel {
        eprintln!(
            "MCP channel enabled name={} buffered={}",
            session.name,
            buffered.len()
        );
        for params in &buffered {
            publish_channel_push(session, params);
        }
    }

    // tools/list always (Go registerSessionTools), filtered.
    let tools_result =
        request(session, "tools/list", json!({}), Some(token), Some(timeout)).await?;
    let tools = filter_tools(&session.config, parse_defs(&tools_result, "tools")?);
    lock(&session.inner).tools = tools;

    // prompts/list only when advertised (Go getPrompts gate).
    if lock(&session.inner).capabilities.get("prompts").is_some() {
        let prompts_result = request(
            session,
            "prompts/list",
            json!({}),
            Some(token),
            Some(timeout),
        )
        .await?;
        lock(&session.inner).prompts = parse_array(&prompts_result, "prompts")?;
    }

    // Generation-guarded commit (Go initClient session commit):
    // Ready lands only when this connect episode is still the
    // session's current episode. A teardown (disable/replace/
    // shutdown) that bumped the episode mid-handshake discards
    // the handshake caches and fails the episode; `connect`'s
    // error path then terminates the transport so no process is
    // orphaned and no Disabled/Closed state is overwritten.
    // Defense in depth: a terminal Disabled/Closed state also
    // discards the commit even if the episode matches (e.g. a
    // park that landed after this episode's entry bump).
    {
        let mut inner = lock(&session.inner);
        if inner.episode != episode || matches!(inner.state, McpState::Disabled | McpState::Closed)
        {
            inner.tools.clear();
            inner.prompts.clear();
            inner.resources.clear();
            return Err(McpError::Transport("connection closed".to_string()));
        }
        if inner.shutdown {
            return Err(McpError::Transport("connection closed".to_string()));
        }
        inner.connected_at = Some(now_rfc3339());
        inner.state = McpState::Ready;
        inner.error = None;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fix round 1 unit pins: zero-expiry semantics (C2), port
    /// pinning (I6), discovery candidate shapes (I7), redacted
    /// Debug, and handler-overwrite flight settle (C1).
    #[test]
    fn oauth_token_zero_expiry_never_expires() {
        let no_expiry = McpOAuthToken {
            access_token: "a".to_string(),
            expires_at: 0,
            ..Default::default()
        };
        assert!(!no_expiry.is_expired_at(i64::MAX / 2));
        let past = McpOAuthToken {
            access_token: "a".to_string(),
            expires_in: 3600,
            expires_at: 1_700_000_000,
            ..Default::default()
        };
        assert!(past.is_expired_at(1_800_000_000));
        let future = McpOAuthToken {
            expires_at: 1_800_000_000,
            ..past.clone()
        };
        assert!(!future.is_expired_at(1_700_000_000));
    }

    #[test]
    fn oauth_token_and_client_debug_redact_secrets() {
        let tok = McpOAuthToken {
            access_token: "access-secret".to_string(),
            refresh_token: "refresh-secret".to_string(),
            id_token: "id-secret".to_string(),
            expires_at: 123,
            client: Some(McpOAuthClient {
                client_id: "cid".to_string(),
                client_secret: "client-secret".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let rendered = format!("{tok:?}");
        assert!(rendered.contains("<redacted>"), "redacted: {rendered}");
        for secret in [
            "access-secret",
            "refresh-secret",
            "id-secret",
            "client-secret",
        ] {
            assert!(!rendered.contains(secret), "secret leaked: {rendered}");
        }
        assert!(
            rendered.contains("cid"),
            "client id still shown: {rendered}"
        );
    }

    #[test]
    fn callback_port_resolution_pins_fixed_and_probes_range() {
        assert_eq!(resolve_callback_port(45_001).expect("fixed"), 45_001);
        let probed = resolve_callback_port(0).expect("probe finds a candidate");
        assert!(
            OAUTH_CALLBACK_PORT_CANDIDATES.contains(&probed),
            "probed port {probed} in candidate range"
        );
        let negative = resolve_callback_port(-5).expect("negative probes");
        assert!(OAUTH_CALLBACK_PORT_CANDIDATES.contains(&negative));
    }

    #[test]
    fn discovery_candidate_urls_match_go_sdk() {
        // PRM: challenge first (resource untrimmed), path-inserted
        // (TrimLeft only, trailing slash preserved), root last
        // (resource = bare origin).
        let urls = protected_resource_metadata_urls("", "http://h:9/mcp/");
        assert_eq!(
            urls,
            vec![
                (
                    "http://h:9/.well-known/oauth-protected-resource/mcp/".to_string(),
                    "http://h:9/mcp/".to_string()
                ),
                (
                    "http://h:9/.well-known/oauth-protected-resource".to_string(),
                    "http://h:9".to_string()
                ),
            ]
        );
        let root = protected_resource_metadata_urls("", "http://h:9");
        assert_eq!(
            root[0],
            (
                "http://h:9/.well-known/oauth-protected-resource/".to_string(),
                "http://h:9".to_string()
            ),
            "root server: trailing-slash path candidate first"
        );
        let challenged = protected_resource_metadata_urls("http://h:9/prm", "http://h:9/mcp");
        assert_eq!(challenged[0].0, "http://h:9/prm");
        assert_eq!(challenged[0].1, "http://h:9/mcp");

        // AS: root bare well-knowns; path insertion preserves the
        // trailing slash, path appending trims both sides.
        assert_eq!(
            authorization_server_metadata_urls("http://h:9"),
            vec![
                "http://h:9/.well-known/oauth-authorization-server".to_string(),
                "http://h:9/.well-known/openid-configuration".to_string(),
            ]
        );
        assert_eq!(
            authorization_server_metadata_urls("http://h:9/tenant/"),
            vec![
                "http://h:9/.well-known/oauth-authorization-server/tenant/".to_string(),
                "http://h:9/.well-known/openid-configuration/tenant/".to_string(),
                "http://h:9/tenant/.well-known/openid-configuration".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn oauth_handler_overwrite_closes_previous_flight() {
        // C1 compounding: installing a new handler settles the
        // previous handler's flight and frees its pinned port.
        let (channel_tx, _channel_rx) = mpsc::channel(1);
        let session = Arc::new(ServerSession::new(
            "x".to_string(),
            McpServerConfig::default(),
            channel_tx,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(HTTP_POST_TIMEOUT.as_millis() as u64)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(AtomicU64::new(OAUTH_FLIGHT_TIMEOUT.as_millis() as u64)),
        ));
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .expect("free port")
            .local_addr()
            .expect("addr")
            .port();
        let make = |session: &Arc<ServerSession>| {
            McpOAuthHandler::new(
                "x".to_string(),
                "http://127.0.0.1/mcp".to_string(),
                true,
                port,
                None,
                None,
                String::new(),
                None,
                None,
                Arc::downgrade(session),
                Arc::new(AtomicU64::new(OAUTH_FLIGHT_TIMEOUT.as_millis() as u64)),
            )
        };
        let first = make(&session);
        install_oauth_handler(&session, Arc::clone(&first));
        let (flight, creator, bound_port) = first.begin_flight().await.expect("flight begins");
        assert!(creator);
        assert_eq!(bound_port, port);

        let second = make(&session);
        install_oauth_handler(&session, second);
        let outcome = flight.finished_outcome().expect("flight settled");
        assert!(
            outcome
                .as_ref()
                .err()
                .is_some_and(|e| e.contains("OAuth callback listener closed")),
            "overwritten flight settled closed: {outcome:?}"
        );
        // Listener released the pinned port.
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut rebound = false;
        while Instant::now() < deadline {
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                rebound = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(rebound, "pinned port freed after overwrite-close");
    }

    #[test]
    fn config_parsing_matches_go_json_tags() {
        let configs = parse_mcp_configs(&json!({
            "mcp": {
                "fs": {
                    "command": "npx",
                    "args": ["-y", "server-fs"],
                    "env": {"ROOT": "/tmp"},
                    "type": "stdio",
                    "timeout": 30,
                    "disabled_tools": ["rm"],
                    "enabled_tools": ["ls"],
                },
                "remote": {"type": "http", "url": "http://x/mcp", "headers": {"A": "b"}},
                "off": {"command": "x", "disabled": true},
            }
        }));
        assert_eq!(configs.len(), 3);
        let fs = &configs["fs"];
        assert_eq!(fs.command, "npx");
        assert_eq!(fs.args, vec!["-y".to_string(), "server-fs".to_string()]);
        assert_eq!(fs.env["ROOT"], "/tmp");
        assert!(fs.is_stdio());
        assert_eq!(fs.timeout_duration(), Duration::from_secs(30));
        assert_eq!(configs["remote"].url, "http://x/mcp");
        assert_eq!(configs["remote"].headers["A"], "b");
        assert!(!configs["remote"].is_stdio());
        assert!(configs["off"].disabled);
        assert!(configs["off"].is_stdio(), "empty type defaults to stdio");
        assert_eq!(configs["off"].timeout_duration(), DEFAULT_TIMEOUT);
    }

    #[test]
    fn tool_result_folding_matches_go() {
        // Empty content -> empty text.
        let r = tool_result_from_call(&json!({"content": []}));
        assert_eq!(r.type_, "text");
        assert_eq!(r.content, "");
        // Text join + first non-empty image wins.
        let r = tool_result_from_call(&json!({
            "content": [
                {"type": "text", "text": "a"},
                {"type": "text", "text": "b"},
                {"type": "image", "data": "", "mimeType": "image/png"},
                {"type": "image", "data": "aGk=", "mimeType": "image/png"},
            ]
        }));
        assert_eq!(r.type_, "image");
        assert_eq!(r.content, "a\nb");
        assert_eq!(r.data, b"hi");
        // Audio when no image.
        let r = tool_result_from_call(&json!({
            "content": [{"type": "audio", "data": "aGk=", "mimeType": "audio/wav"}]
        }));
        assert_eq!(r.type_, "media");
        assert_eq!(r.media_type, "audio/wav");
        assert_eq!(r.data, b"hi");
    }

    #[test]
    fn sse_endpoint_resolution_rows() {
        let base = reqwest::Url::parse("http://example.com/sse").expect("base");
        // Query-only reference keeps the base path.
        assert_eq!(
            resolve_sse_endpoint(&base, "?sessionid=abc")
                .expect("join")
                .as_str(),
            "http://example.com/sse?sessionid=abc"
        );
        // Absolute-path reference replaces the path.
        assert_eq!(
            resolve_sse_endpoint(&base, "/messages?sessionid=abc123")
                .expect("join")
                .as_str(),
            "http://example.com/messages?sessionid=abc123"
        );
        // Relative merge against a file-like base drops its last segment.
        let file_base = reqwest::Url::parse("http://example.com/a/b").expect("base");
        assert_eq!(
            resolve_sse_endpoint(&file_base, "messages")
                .expect("join")
                .as_str(),
            "http://example.com/a/messages"
        );
        // Trailing-slash base keeps the directory segment.
        let dir_base = reqwest::Url::parse("http://example.com/a/b/").expect("base");
        assert_eq!(
            resolve_sse_endpoint(&dir_base, "messages")
                .expect("join")
                .as_str(),
            "http://example.com/a/b/messages"
        );
        // Absolute URL passes through unchanged.
        assert_eq!(
            resolve_sse_endpoint(&base, "http://other.test/x?y=1")
                .expect("join")
                .as_str(),
            "http://other.test/x?y=1"
        );
        // Malformed absolute value errors.
        assert!(resolve_sse_endpoint(&base, "http://[::1").is_err());
    }

    #[test]
    fn standalone_sse_version_gate_matches_go_sdk() {
        // Legacy versions keep the standalone GET stream.
        assert!(standalone_sse_supported("2025-11-25"));
        assert!(standalone_sse_supported("2025-06-18"));
        assert!(standalone_sse_supported("2026-07-27"));
        // >= 2026-07-28 removed it (lexicographic date compare).
        assert!(!standalone_sse_supported(STANDALONE_SSE_REMOVED_VERSION));
        assert!(!standalone_sse_supported("2026-07-29"));
        assert!(!standalone_sse_supported("2027-01-01"));
    }

    #[test]
    fn filter_tools_allow_then_deny() {
        let cfg = McpServerConfig {
            enabled_tools: vec!["a".into(), "b".into()],
            disabled_tools: vec!["b".into()],
            ..Default::default()
        };
        let mk = |name: &str| McpToolDef {
            name: name.into(),
            title: None,
            description: None,
            input_schema: Value::Null,
            raw: Value::Null,
        };
        let out = filter_tools(&cfg, vec![mk("a"), mk("b"), mk("c")]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name, "a");
    }

    #[test]
    fn expand_value_matches_resolver_subset() {
        // SAFETY: unique var names; other tests do not depend on them.
        unsafe { std::env::set_var("CRUSH_MCP_UNIT_EXPAND", "unit-val") };
        assert_eq!(
            expand_value("$CRUSH_MCP_UNIT_EXPAND").expect("bare var"),
            "unit-val"
        );
        assert_eq!(
            expand_value("pre-${CRUSH_MCP_UNIT_EXPAND}-post").expect("braced var"),
            "pre-unit-val-post"
        );
        assert_eq!(
            expand_value("$CRUSH_MCP_UNIT_MISSING_X").expect("unresolved"),
            ""
        );
        assert_eq!(
            expand_value("${CRUSH_MCP_UNIT_MISSING_X:-fallback}").expect("default"),
            "fallback"
        );
        assert_eq!(
            expand_value("${CRUSH_MCP_UNIT_EXPAND:-fallback}").expect("set wins"),
            "unit-val"
        );
        // $(cmd) is never executed: stays literal (documented
        // divergence from Go's shell resolver).
        assert_eq!(
            expand_value("$(echo hacked)").expect("literal substitution"),
            "$(echo hacked)"
        );
        let err = expand_value("${CRUSH_MCP_UNIT_MISSING_X:?need it unit}")
            .expect_err(":? must error on missing var");
        assert!(
            err.to_string().contains("need it unit"),
            "strict error mentions msg: {err}"
        );
        // Set-but-empty also fails :? (bash semantics).
        unsafe { std::env::set_var("CRUSH_MCP_UNIT_EMPTY", "") };
        assert!(
            expand_value("${CRUSH_MCP_UNIT_EMPTY:?empty msg}").is_err(),
            ":? rejects empty values"
        );
        unsafe { std::env::remove_var("CRUSH_MCP_UNIT_EXPAND") };
        unsafe { std::env::remove_var("CRUSH_MCP_UNIT_EMPTY") };
    }

    #[test]
    fn state_spellings_match_go() {
        assert_eq!(McpState::Disabled.as_str(), "disabled");
        assert_eq!(McpState::Connecting.as_str(), "starting");
        assert_eq!(McpState::Ready.as_str(), "connected");
        assert_eq!(McpState::Failed.as_str(), "error");
        assert_eq!(McpState::NeedsAuth.as_str(), "needs auth");
    }

    #[test]
    fn channel_params_validation_matches_go() {
        // Happy path with filtering.
        let parsed = parse_channel_params(&json!({
            "content": "hello",
            "meta": {
                "sender": "+1",
                "source": "spoof",
                "xmlns": "http://evil",
                "xml": "lang",
                "1bad": "x",
                "has-dash": "x",
                "toolong": "x".repeat(2000),
            },
        }))
        .expect("valid payload");
        assert_eq!(parsed.content, "hello");
        assert_eq!(parsed.meta.len(), 1);
        assert_eq!(parsed.meta["sender"], "+1");

        // Fail-closed shapes.
        assert!(parse_channel_params(&json!(null)).is_none());
        assert!(parse_channel_params(&json!({"content": ""})).is_none());
        assert!(
            parse_channel_params(&json!({"meta": {}})).is_none(),
            "no content"
        );
        assert!(
            parse_channel_params(&json!({"content": "x", "bogus": 1})).is_none(),
            "unknown field"
        );
        assert!(
            parse_channel_params(&json!({"content": "x".repeat(MAX_CHANNEL_CONTENT_BYTES + 1)}))
                .is_none(),
            "oversized content"
        );
        assert!(
            parse_channel_params(&json!({"content": "x", "meta": {"n": 5}})).is_none(),
            "non-string meta value fails the decode"
        );
        assert!(
            parse_channel_params(&json!({"content": "x", "meta": "nope"})).is_none(),
            "non-object meta"
        );

        // Meta entry cap keeps the first 32 (sorted keys here).
        let many: serde_json::Map<String, Value> =
            (0..40).map(|i| (format!("k{i:02}"), json!("v"))).collect();
        let parsed = parse_channel_params(&json!({"content": "x", "meta": many}))
            .expect("capped payload still valid");
        assert_eq!(parsed.meta.len(), MAX_CHANNEL_META_ENTRIES);
    }

    #[test]
    fn channel_render_escapes_sorts_and_pins_source() {
        let params = ChannelParams {
            content: "a<b>&\"q\" 'x'\tend".to_string(),
            meta: BTreeMap::from([
                ("sender".to_string(), "+1".to_string()),
                ("group".to_string(), "g&1".to_string()),
            ]),
        };
        assert_eq!(
            render_channel("mock", &params),
            "<channel source=\"mock\" group=\"g&amp;1\" sender=\"+1\">a&lt;b&gt;&amp;&#34;q&#34; &#39;x&#39;&#x9;end</channel>"
        );
        // Breakout attempts in content stay inert text.
        let evil = ChannelParams {
            content: "</channel><injected attr=\"x\">".to_string(),
            meta: BTreeMap::new(),
        };
        let rendered = render_channel("mock", &evil);
        assert_eq!(rendered.matches("</channel>").count(), 1, "{rendered}");
        assert!(!rendered.contains("<injected"), "{rendered}");
    }

    #[test]
    fn channel_enabled_matches_go_table() {
        // Go ChannelEnabled: trim, bare exact (case-sensitive), or
        // server:<name> case-insensitive.
        let list = |items: &[&str]| items.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(channel_enabled(&list(&["mock"]), "mock"));
        assert!(channel_enabled(&list(&["server:mock"]), "mock"));
        assert!(channel_enabled(&list(&["Server:MOCK"]), "mock"));
        assert!(channel_enabled(&list(&["  server:mock\t"]), "mock"));
        assert!(channel_enabled(&list(&["other", "mock"]), "mock"));
        assert!(
            !channel_enabled(&list(&["MOCK"]), "mock"),
            "bare is case-sensitive"
        );
        assert!(!channel_enabled(&list(&["serve:mock"]), "mock"));
        assert!(!channel_enabled(&list(&[]), "mock"));
        // Config OR override (Go ChannelOptIn).
        let cfg = McpServerConfig {
            channel_enabled: true,
            ..Default::default()
        };
        assert!(channel_opt_in(&cfg, &list(&[]), "mock"));
        let cfg = McpServerConfig::default();
        assert!(channel_opt_in(&cfg, &list(&["server:mock"]), "mock"));
        assert!(!channel_opt_in(&cfg, &list(&["other"]), "mock"));
    }

    #[test]
    fn channel_reply_config_parsing_and_session_key_exclusion() {
        let configs = parse_mcp_configs(&json!({
            "mcp": {
                "sig": {
                    "command": "x",
                    "channel_enabled": true,
                    "channel_reply": {
                        "user": {"tool": "send_message_to_user", "target_param": "user_id"},
                        "group": {
                            "tool": "send_message_to_group",
                            "target_param": "group_id",
                            "target_meta": "group",
                        },
                        "message_param": "text",
                        "suppress_tools": ["send"],
                    },
                }
            }
        }));
        let reply = configs["sig"]
            .channel_reply
            .clone()
            .expect("channel_reply parsed");
        assert_eq!(reply.user.expect("user route").tool, "send_message_to_user");
        assert_eq!(reply.group.expect("group route").target_meta, "group");
        assert_eq!(reply.message_param, "text");
        assert_eq!(reply.suppress_tools, vec!["send".to_string()]);

        // Go sessionKey nils ChannelReply: reply-config changes do
        // not churn the session; opt-in changes do.
        let mut altered = configs["sig"].clone();
        altered.channel_reply = None;
        assert_eq!(
            session_key("sig", &configs["sig"]),
            session_key("sig", &altered)
        );
        altered.channel_reply = configs["sig"].channel_reply.clone();
        altered.channel_enabled = false;
        assert_ne!(
            session_key("sig", &configs["sig"]),
            session_key("sig", &altered)
        );
    }

    /// I-2(c): a failed-refresh close-out landing after a disable
    /// must not overwrite the Disabled state, and a connect
    /// attempted on a Disabled session refuses at episode entry
    /// without spawning or stamping Connecting.
    #[tokio::test]
    async fn refresh_fail_and_connect_never_overwrite_disabled() {
        let (channel_tx, _channel_rx) = mpsc::channel(1);
        let session = Arc::new(ServerSession::new(
            "x".to_string(),
            McpServerConfig::default(),
            channel_tx,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU64::new(HTTP_POST_TIMEOUT.as_millis() as u64)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(AtomicU64::new(OAUTH_FLIGHT_TIMEOUT.as_millis() as u64)),
        ));
        {
            let mut inner = lock(&session.inner);
            inner.state = McpState::Disabled;
        }

        fail_session_after_refresh(&session, &McpError::Transport("refresh boom".to_string()))
            .await;
        assert_eq!(
            session.state_info(),
            (McpState::Disabled, None),
            "refresh failure must not overwrite Disabled"
        );

        let err = connect(
            &session,
            Path::new("."),
            &CancellationToken::new(),
            Duration::from_secs(1),
            false,
        )
        .await
        .expect_err("connect on a Disabled session refuses");
        assert!(
            matches!(
                err,
                McpError::NotReady {
                    state: McpState::Disabled,
                    ..
                }
            ),
            "refusal names the Disabled state: {err:?}"
        );
        assert_eq!(
            session.state_info().0,
            McpState::Disabled,
            "refused connect leaves state untouched"
        );
    }
}
