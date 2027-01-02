//! In-memory workspace registry and lifecycle.
//!
//! Mirrors the execution-subset semantics of Go's `internal/backend`:
//! workspaces are first-wins on duplicate create (keyed by resolved
//! path), clients hold claims on the workspaces they created, and the
//! server only shuts down when idle (no live workspaces and no
//! creates in flight). Agent runs do not exist yet; the teardown path
//! already runs the per-workspace cancel hook later tasks will wire
//! runs into, and closes the workspace's DB handle.
//!
//! Each workspace's DB lives in its own resolved data directory
//! (see `resolve_data_dir`), and workspaces that resolve to the
//! same directory share one pooled, flock-locked connection via
//! [`crate::db::DbPool`] — mirroring Go's per-workspace
//! `db.Connect(..., WithDataDirLock(true))` over its refcounted
//! pool. The server-level data directory carried by the registry
//! is never a workspace DB fallback.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use crate::config_sync::ConfigSnapshot;
use crate::db::{self, Db, DbPool};
use crate::proto;

/// Typed outcome of one refresh-oauth flight, shared verbatim by
/// the leader's supervised task and every joiner (Go
/// `singleflight.Group` semantics in `RefreshOAuthToken`,
/// `store.go:888`). Write-back persistence failures stay typed so
/// the server handler can map them through its
/// `registry_err_response` (InvalidConfig → 400, NotFound → 404, …)
/// exactly like the sibling config endpoints; the `failed to
/// persist refreshed token: %w` wrap (Go `store.go:973`) is applied
/// to the message at that boundary. Entry/exchange failures are the
/// Go texts (`provider %s not found`, `provider %s does not have an
/// OAuth token`, `failed to refresh OAuth token for provider %s:
/// %w`) and map to 500 via `handleError` parity — except the
/// workspace arm, which is 404.
#[derive(Debug, Clone)]
pub enum RefreshOutcome {
    /// Exchange succeeded and the token was written back.
    Ok,
    /// Workspace missing (backend `GetWorkspace` 404).
    WorkspaceNotFound,
    /// Provider/entry/exchange failure text (500).
    Failed(String),
    /// Write-back store failure (mapped via `registry_err_response`
    /// with the persist wrap on its message).
    Persist(RegistryError),
}

/// Shared outcome of one in-flight refresh-oauth attempt.
pub type RefreshFlightResult = RefreshOutcome;

/// The single-flight cell one refresh attempt publishes into. The
/// leader fills it once; joiners wait on it.
pub type RefreshFlightCell = Arc<RefreshFlightCellInner>;

/// One in-flight attempt's shared slot: the outcome plus the
/// notification joiners wait on (set by the supervised flight task
/// at completion — see `Registry::refresh_flight_begin`).
pub struct RefreshFlightCellInner {
    result: std::sync::Mutex<Option<RefreshFlightResult>>,
    ready: tokio::sync::Notify,
}

impl RefreshFlightCellInner {
    fn new() -> Self {
        Self {
            result: std::sync::Mutex::new(None),
            ready: tokio::sync::Notify::new(),
        }
    }

    /// Publishes the attempt outcome and wakes every joiner.
    fn publish(&self, result: RefreshFlightResult) {
        *self.result.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
        self.ready.notify_waiters();
    }

    /// Waits for the supervised task's outcome. The notification is
    /// enabled *before* the slot is re-checked (pin the `Notified`
    /// future first, then read the slot, then await): a publish
    /// racing the check can then neither be missed nor park the
    /// waiter, since `enable` registers interest before the value
    /// is read. Always resolves to the published outcome — the task
    /// publishes on completion, on panic/cancel, and on drop-abort
    /// alike (see `Registry::refresh_flight_finish` callers).
    pub async fn wait_result(&self) -> RefreshFlightResult {
        loop {
            let notified = self.ready.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(r) = self
                .result
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
            {
                return r;
            }
            notified.await;
        }
    }
}

/// How long a client has to open its first SSE stream after creating
/// a workspace before the creation hold expires (Go
/// `DefaultCreateGrace`).
pub const DEFAULT_CREATE_GRACE: Duration = Duration::from_secs(30);
/// How long a claim survives after its last SSE stream drops without
/// an explicit release (Go `DefaultDetachGrace`; overridable via
/// `CRUSH_SERVER_DETACH_GRACE` seconds).
pub const DEFAULT_DETACH_GRACE: Duration = Duration::from_secs(10);
/// How long the server lingers after its last workspace closes before
/// shutting itself down (Go `DefaultIdleShutdownDelay`; overridable
/// via `CRUSH_SERVER_IDLE_TIMEOUT` seconds).
pub const DEFAULT_IDLE_SHUTDOWN_DELAY: Duration = Duration::from_secs(60);

/// Reads a whole-seconds duration from env var `name`, mirroring
/// Go's `durationFromEnv`: unset, unparseable, or negative falls
/// back to `def`; zero is accepted (it disables the window).
fn duration_from_env_secs(name: &str, def: Duration) -> Duration {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => match v.parse::<i64>() {
            Ok(secs) if secs >= 0 => Duration::from_secs(secs as u64),
            _ => def,
        },
        _ => def,
    }
}

/// Why a registry operation failed. `Display` strings mirror the Go
/// backend error texts so HTTP handlers can forward them verbatim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryError {
    /// Create refused because the server is shutting down.
    Closing,
    /// `path` was empty on create.
    PathRequired,
    /// Client id empty or not a UUID.
    InvalidClientId,
    /// Client previously retired via `DELETE /v1/clients/{id}`.
    ClientRetired,
    /// A duplicate create disagrees on channels.
    ChannelMismatch,
    /// A duplicate create disagrees on prompts.
    PromptMismatch,
    /// No workspace with that id.
    NotFound,
    /// No session with that id.
    SessionNotFound,
    /// The client holds no live stream claim on the workspace.
    ClientNotAttached,
    /// Opening the workspace DB failed.
    Db(String),
    /// A server-side filesystem operation failed (init flag writes,
    /// reading a configured prompt override).
    Io(String),
    /// A synced-config mutation failed validation (currently: an
    /// invalid hook matcher regex, mirroring Go `ValidateHooks`).
    /// The string names the bad pattern; the mutation is not
    /// persisted.
    InvalidConfig(String),
    /// A host theme failed validation (Go `backend.ErrInvalidTheme`,
    /// `internal/backend/backend.go:47`): the message names every
    /// offending color, or the base theme that could not be resolved.
    InvalidTheme(String),
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryError::Closing => write!(f, "server is shutting down"),
            RegistryError::PathRequired => write!(f, "path is required"),
            RegistryError::InvalidClientId => write!(f, "client_id is not a valid UUID"),
            RegistryError::ClientRetired => write!(f, "client has been retired"),
            RegistryError::ChannelMismatch => write!(
                f,
                "requested channels differ from the existing workspace; channels are an explicit opt-in and are not shared across duplicate creates"
            ),
            RegistryError::PromptMismatch => write!(
                f,
                "another Crush session already has this directory open with different prompts; --prompt only applies to the session that opens it, so close the others and try again"
            ),
            RegistryError::NotFound => write!(f, "workspace not found"),
            RegistryError::SessionNotFound => write!(f, "session not found"),
            RegistryError::ClientNotAttached => write!(f, "client not attached"),
            RegistryError::Db(msg) => write!(f, "{msg}"),
            RegistryError::Io(msg) => write!(f, "{msg}"),
            RegistryError::InvalidConfig(msg) => write!(f, "{msg}"),
            RegistryError::InvalidTheme(msg) => write!(f, "invalid host theme: {msg}"),
        }
    }
}

impl std::error::Error for RegistryError {}

/// Failure of the read-decide phase of a refresh-oauth attempt,
/// mirroring the entry errors of Go's `refreshOAuthTokenLocked`
/// (`store.go:902`): the texts are the Go handler's verbatim
/// (`provider %s not found`, `provider %s does not have an OAuth
/// token`); the HTTP status mapping (404 for the workspace arm,
/// 500 for the rest) happens in the server handler, as Go's
/// `handleError` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefreshOAuthError {
    /// No workspace with that id (Go backend `GetWorkspace` 404,
    /// before any scope handling — `internal/backend/config.go:225`).
    WorkspaceNotFound,
    /// No `providers.<id>` entry in the snapshot.
    ProviderNotFound(String),
    /// The provider entry carries no `oauth` token object.
    NoOAuthToken(String),
}

impl std::fmt::Display for RefreshOAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RefreshOAuthError::WorkspaceNotFound => write!(f, "workspace not found"),
            RefreshOAuthError::ProviderNotFound(id) => write!(f, "provider {id} not found"),
            RefreshOAuthError::NoOAuthToken(id) => {
                write!(f, "provider {id} does not have an OAuth token")
            }
        }
    }
}

impl std::error::Error for RefreshOAuthError {}

impl From<db::DbError> for RegistryError {
    fn from(e: db::DbError) -> Self {
        RegistryError::Db(e.to_string())
    }
}

/// Credential decoded from a `POST .../config/provider-key` request,
/// mirroring Go's `proto.ConfigProviderKeyRequest.DecodeAPIKey`
/// (`internal/proto/requests.go:64`): a plain string API key, or an
/// `oauth.Token`. The server handler performs the wire decode (and
/// its Go error texts); this registry applies the store semantics.
#[derive(Debug, Clone, PartialEq)]
pub enum ProviderCredential {
    /// Plain string API key (Go `APIKeyKindString`).
    ApiKey(String),
    /// OAuth token (Go `APIKeyKindOAuth`): the token JSON stored
    /// verbatim at `providers.<id>.oauth`, plus the extracted
    /// `access_token` Go mirrors into `providers.<id>.api_key` for
    /// every provider except OpenAI.
    OAuth {
        /// Token JSON value, stored as sent.
        token: Value,
        /// The token's `access_token` field (empty when absent).
        access_token: String,
    },
}

/// One client's claim on a workspace.
#[derive(Debug, Clone, Default)]
struct ClientState {
    /// Live SSE streams. SSE arrives in Task 6; until then creates
    /// register a hold with `streams == 0` and `attach_client` (called
    /// by the streams endpoint) bumps it.
    streams: i64,
    /// Session this client is viewing; empty means none selected.
    current_session_id: String,
    /// Whether the client ever reported a current session.
    session_reported: bool,
    /// The client gave up its claim explicitly (`DELETE` workspace)
    /// while streams were still open. Mirrors Go's `released`: the
    /// workspace survives until the final stream detaches, which then
    /// forgets the entry immediately (skipping the detach grace).
    released: bool,
    /// Present while the claim is timer-held (creation hold before
    /// the first stream, or detach grace), mirroring Go's
    /// `holdTimer != nil`. Armed and cancelled together with
    /// `hold_gen`.
    hold: bool,
    /// Generation of the currently armed hold timer. Every arm and
    /// every cancel bumps it, so a timer task spawned for an older
    /// arm finds a mismatched generation on expiry and no-ops —
    /// the Rust analogue of Go's timer-identity check in
    /// `expireHold` (a re-armed claim installs a fresh state rather
    /// than resetting the old timer).
    hold_gen: u64,
}

/// One armed hold-timer expiry to spawn after the registry lock is
/// released (never while holding it: the task sleeps first, then
/// takes the lock to expire).
struct HoldTimerArm {
    workspace_id: String,
    client_id: String,
    generation: u64,
    delay: Duration,
}

/// A hosted workspace: its wire description plus runtime state.
pub struct Workspace {
    /// Wire representation handed to clients.
    proto: proto::Workspace,
    /// Resolved absolute path; the dedup key.
    resolved_path: String,
    /// Synced config snapshot (the `config` wire value, mutable).
    config: ConfigSnapshot,
    /// Per-client claims.
    clients: HashMap<String, ClientState>,
    /// Host context set by the hosting application.
    host_context: proto::HostContext,
    /// Host theme set through the theme endpoints (Go
    /// `backend.Workspace.hostTheme`): validated on the way in, echoed on
    /// every read, and never persisted — it lives as long as the
    /// workspace does, exactly as in Go.
    host_theme: Option<proto::HostTheme>,
    /// Pool key of this workspace's resolved data directory; the
    /// shared pooled connection is released (last ref closes it
    /// and drops the directory lock) when the workspace shuts down.
    db_dir: Option<PathBuf>,
    /// The registry's DB pool, held so `shutdown` can release this
    /// workspace's reference without registry access.
    db_pool: Option<Arc<DbPool>>,
    /// Cancel hooks for runs hosted by this workspace. Runs arrive in
    /// Task 8; delete fires every hook before closing the DB handle.
    pub run_cancels: Vec<Box<dyn FnOnce() + Send>>,
    /// Claim-ended hooks fired (after the registry lock is dropped)
    /// when a departed client's viewed session became unwatched
    /// while the workspace survives (Go `cancelUnwatchedRun`). A vec
    /// like `run_cancels`: a racing loser registers on its orphaned
    /// supervisor, whose cancel is a harmless no-op.
    claim_ended_hooks: Vec<ClaimEndedHook>,
    /// Sessions whose permission requests are granted without
    /// prompting (`POST .../sessions/{sid}/auto-approve`). The
    /// permission service that consults this set lands with the P4
    /// tool port; the flag is recorded now so `crush run` attach
    /// matches the Go server contract.
    auto_approved_sessions: HashSet<String>,
    /// Config file watcher (file-mode workspaces only): cancelled and
    /// abort-joined in `shutdown` so no task leaks past teardown.
    config_watch: Option<ConfigWatchHandle>,
    /// One-shot background catalog/discovery refresh (file-mode
    /// workspaces only): cancelled in `shutdown` so a refresh that
    /// completes late never reloads a torn-down workspace.
    config_refresh: Option<ConfigRefreshHandle>,
    /// File-side context for config mutations (file-mode workspaces
    /// only): the paths Go's store writes and the environments its
    /// follow-up reload re-derives from. `None` in snapshot mode,
    /// where there is no config file to write.
    config_io: Option<ConfigIo>,
    /// Counts config writes this process made, shared with the file
    /// watcher: a tick that observes one of our own writes adopts the
    /// new fingerprint instead of reloading and announcing a second
    /// time (Go `updateLocked` → `captureStalenessSnapshot`,
    /// `internal/config/store.go:492`).
    config_self_writes: Arc<AtomicU64>,
    /// Model choices made in this instance via `config_apply_model`,
    /// re-applied over reloaded snapshots (Go `pinPreferredModelLocked`
    /// parity in `ReloadFromDisk`).
    pinned_models: Arc<Mutex<HashMap<String, Value>>>,
    /// Skill discovery snapshot for this workspace (Go's per-workspace
    /// `skills.Manager`): the full and active sets plus per-file states.
    /// `proto.skills` mirrors `states` on the wire, and reloads refresh
    /// both (see [`Registry::refresh_skills`]).
    skills: crate::skills::Discovery,
}

/// Handle to one workspace's config-watch task.
struct ConfigWatchHandle {
    cancel: crate::supervisor::CancellationToken,
    handle: tokio::task::JoinHandle<()>,
    /// Set when the task exits (test observability for leak checks).
    #[cfg_attr(not(test), allow(dead_code))]
    finished: Arc<std::sync::atomic::AtomicBool>,
    /// Ticks that observed a changed config file (a reload or a
    /// kept-last-good), so a test can wait for the attempt instead of
    /// sleeping and hoping (test observability).
    #[cfg_attr(not(test), allow(dead_code))]
    attempts: Arc<std::sync::atomic::AtomicU64>,
}

/// Handle to one workspace's background catalog refresh task.
struct ConfigRefreshHandle {
    cancel: crate::supervisor::CancellationToken,
}

/// Everything one workspace's config watcher needs to re-run the
/// enriched load on each poll.
#[derive(Clone)]
struct ConfigWatchCtx {
    working: PathBuf,
    data_dir: PathBuf,
    discovery: crate::config_file::DiscoveryEnv,
    enrich: crate::config_enrich::EnrichEnv,
    /// Shared with the workspace's `config_self_writes`; see there.
    self_writes: Arc<AtomicU64>,
    discovered_paths: Vec<PathBuf>,
    /// Shared pinned-model map (same Arc as the Workspace's); each
    /// tick snapshots it so resolution validates current pins.
    pinned_models: Arc<Mutex<HashMap<String, Value>>>,
    /// Fingerprint seeded synchronously at create time, so an edit
    /// landing before the task's first poll is still detected.
    fingerprint: Vec<crate::config_file::FileFingerprint>,
}

#[derive(Clone)]
struct ConfigRefreshCtx {
    working: PathBuf,
    data_dir: PathBuf,
    discovery: crate::config_file::DiscoveryEnv,
    enrich: crate::config_enrich::EnrichEnv,
    pinned_models: Arc<Mutex<HashMap<String, Value>>>,
}

/// What a persisted config mutation needs (file-mode workspaces): the
/// workspace root and request data directory the reload re-loads from,
/// the resolved `options.data_directory` whose `crush.json` is the
/// workspace-scope file (Go `ConfigStore.workspacePath`,
/// `internal/config/store.go:259`), and the discovery/enrichment
/// environments the reload derives paths and providers from.
#[derive(Clone)]
struct ConfigIo {
    working: PathBuf,
    data_dir: PathBuf,
    data_directory: PathBuf,
    discovery: crate::config_file::DiscoveryEnv,
    enrich: crate::config_enrich::EnrichEnv,
}

/// One config-file mutation, mirroring the Go store primitives: a
/// `sjson.Set` per key (`SetConfigFields`) or a `sjson.Delete`
/// (`RemoveConfigField`).
enum ConfigOp<'a> {
    Set(&'a str, Value),
    Remove(&'a str),
}

/// `proto.ConfigScope` workspace value (`internal/config/store.go:250`).
/// `0` is the global data config (`GlobalConfigData()`).
const SCOPE_WORKSPACE: i64 = 1;

impl std::fmt::Debug for Workspace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Workspace")
            .field("id", &self.proto.id)
            .field("path", &self.proto.path)
            .finish_non_exhaustive()
    }
}

impl Workspace {
    /// Registers (or refreshes) a client's hold claim without a stream.
    /// A duplicate create from a timer-held claim re-arms it (fresh
    /// generation, full create grace) and supersedes any earlier
    /// explicit release: the client is coming back. Live stream
    /// counts are left alone and arm nothing. Returns the timer to
    /// spawn after the registry lock is released, when armed.
    fn register_client(&mut self, client_id: &str, create_grace: Duration) -> Option<HoldTimerArm> {
        let workspace_id = self.proto.id.clone();
        let entry = self.clients.entry(client_id.to_string()).or_default();
        entry.released = false;
        if entry.streams > 0 {
            return None;
        }
        entry.hold = true;
        entry.hold_gen += 1;
        Some(HoldTimerArm {
            workspace_id,
            client_id: client_id.to_string(),
            generation: entry.hold_gen,
            delay: create_grace,
        })
    }

    /// Forgets a client's claim entry entirely (mirrors Go's
    /// `forgetClient` minus the SSE publish, which is Task 6).
    fn forget_client(&mut self, client_id: &str) {
        self.clients.remove(client_id);
    }

    /// Number of clients with at least one live stream viewing
    /// `session_id` (creation holds do not count), as in Go's
    /// `AttachedClientsForSession`.
    pub fn attached_clients_for_session(&self, session_id: &str) -> i64 {
        self.clients
            .values()
            .filter(|c| c.streams > 0 && c.current_session_id == session_id)
            .count() as i64
    }

    /// Cancels hosted runs and releases this workspace's pooled DB
    /// reference. Called once when the workspace leaves the
    /// registry; the last release for a data directory closes the
    /// shared connection and releases its lock.
    pub fn shutdown(&mut self) {
        if let Some(watch) = self.config_watch.take() {
            watch.cancel.cancel();
            watch.handle.abort();
        }
        if let Some(refresh) = self.config_refresh.take() {
            refresh.cancel.cancel();
        }
        let cancels: Vec<Box<dyn FnOnce() + Send>> = std::mem::take(&mut self.run_cancels);
        for cancel in cancels {
            cancel();
        }
        if let Some(key) = self.db_dir.take()
            && let Some(pool) = self.db_pool.take()
        {
            pool.release(&key);
        }
    }

    /// Returns the workspace's proto view, with the synced config
    /// snapshot reflected into the `config` field. The creator's
    /// `env` is stripped (Go parity: proto responses must not leak
    /// workspace Env); the internal copy is kept for first-wins
    /// mismatch logging on duplicate creates.
    pub fn to_proto(&self) -> proto::Workspace {
        let mut out = self.proto.clone();
        out.env.clear();
        // Go's `workspaceToProto` reports the mode the permission service
        // enforces (normal until something sets it), not the create-time
        // seed, and carries nothing that belongs to the creator: no
        // `client_id` and no `agents` snapshot. Cloning the create request
        // instead is what the Go/Rust differential caught.
        if out.permission_mode.is_empty() {
            out.permission_mode = crate::gate::PermissionMode::default().as_str().to_string();
        }
        out.client_id.clear();
        // Go `workspaceToProto`: `Debug: cfg.Options.Debug`, a top-level
        // field of the workspace response (not a config field).
        out.debug = self
            .config
            .as_value()
            .get("options")
            .and_then(|options| options.get("debug"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let snapshot_nonempty = match self.config.as_value() {
            Value::Object(map) => !map.is_empty(),
            Value::Null => false,
            _ => true,
        };
        if out.config.is_some() || snapshot_nonempty {
            // The *internal* view keeps the snapshot verbatim. Go's typed
            // marshal is a wire concern, and several internal consumers
            // resolve against this value (`Supervisor::config_snapshot_value`
            // reads `agents` out of it for custom-agent discovery, and the
            // config watcher compares unmodelled keys). Projecting here
            // stripped `agents` from a value nothing had put on the wire.
            // [`Workspace::to_wire`] is what projects.
            out.config = Some(self.config.as_value().clone());
        }
        out
    }

    /// The wire view: [`Workspace::to_proto`] without the agent snapshot.
    ///
    /// Go never puts agents on the wire — its config carries them
    /// internally and the client's `agents` field is ignored — while Rust
    /// keeps them in the create proto because `Config.Agents` is
    /// `json:"-"`. Responses therefore use this view; the internal one
    /// stays intact for discovery.
    pub fn to_wire(&self) -> proto::Workspace {
        let mut out = self.to_proto();
        out.agents = None;
        // The projection through Go's typed structs happens here, on the
        // way out: unmodelled keys and `omitempty` zeros never reach a
        // client, while the internal snapshot keeps them.
        out.config = out.config.as_ref().map(wire_config);
        out
    }
}

/// The workspace config as Go puts it on the wire.
///
/// The internal snapshot is the file shape: `models`, `recent_models`,
/// `providers`, `mcp`, `hooks` and `env` are materialized even when
/// empty because the loader writes them back. Go's `config.Config`
/// tags every one of them `omitempty`, so an empty one never reaches a
/// client, and its provider models are typed catwalk structs whose
/// `reasoning` (`{thinking}`) and `capabilities` (`{vision, audio}`)
/// always serialize, zero values included. Applying both rules at the
/// boundary keeps the file faithful and the response in step — the
/// Go/Rust differential caught the raw snapshot leaking `{}` where Go
/// omits the key and omitting the two model sub-objects Go always
/// sends.
pub fn wire_config(value: &Value) -> Value {
    // Go's response is the marshal of typed structs, so anything those
    // structs do not declare — and every field sitting at its `omitempty`
    // zero — is absent from it. `config_schema` carries those structs as
    // data; the differential suite is what proved the raw snapshot was
    // answering with keys (`options.tui.max_items`) and `null`s Go never
    // produces.
    let mut out = crate::config_schema::project_config(value);
    let Some(root) = out.as_object_mut() else {
        return out;
    };
    for key in ["models", "recent_models", "providers", "mcp", "hooks", "env"] {
        if matches!(root.get(key), Some(Value::Object(map)) if map.is_empty()) {
            root.remove(key);
        }
    }
    let Some(providers) = root.get_mut("providers").and_then(Value::as_object_mut) else {
        return out;
    };
    for provider in providers.values_mut() {
        let Some(fields) = provider.as_object_mut() else {
            continue;
        };
        for list_key in ["models", "chatgpt_models", "grok_models"] {
            let Some(models) = fields.get_mut(list_key).and_then(Value::as_array_mut) else {
                continue;
            };
            for model in models.iter_mut() {
                let Some(model) = model.as_object_mut() else {
                    continue;
                };
                let reasoning = model
                    .entry("reasoning")
                    .or_insert_with(|| Value::Object(Default::default()));
                if !reasoning.is_object() {
                    *reasoning = Value::Object(Default::default());
                }
                if let Some(reasoning) = reasoning.as_object_mut() {
                    reasoning
                        .entry("thinking")
                        .or_insert_with(|| Value::String(String::new()));
                }
                let capabilities = model
                    .entry("capabilities")
                    .or_insert_with(|| Value::Object(Default::default()));
                if !capabilities.is_object() {
                    *capabilities = Value::Object(Default::default());
                }
                if let Some(capabilities) = capabilities.as_object_mut() {
                    for flag in ["vision", "audio"] {
                        capabilities
                            .entry(flag)
                            .or_insert(Value::Bool(false));
                    }
                }
            }
        }
    }
    out
}

struct RegistryInner {
    workspaces: HashMap<String, Workspace>,
    /// Resolved path -> workspace id, for first-wins dedup.
    path_index: HashMap<String, String>,
    /// Retired client ids; never pruned (see Go's Backend).
    retired: HashMap<String, ()>,
    /// Creates committed to the slow path but not yet registered.
    pending: usize,
    /// Latched once shutdown is committed.
    closing: bool,
    /// False on an explicitly started server (`crush server`): idle
    /// shutdown is refused outright, mirroring Go's `idleShutdown`.
    /// Spawned servers keep the default true.
    idle_shutdown: bool,
    /// False on an explicitly started server: claims ending do not
    /// tear workspaces down (headless work continues). Mirrors Go's
    /// `autoClose`.
    auto_close: bool,
    /// Creation-hold window (Go `createGrace`).
    create_grace: Duration,
    /// Detach-grace window (Go `detachGrace`).
    detach_grace: Duration,
    /// Idle-shutdown linger (Go `lingerDelay`).
    idle_shutdown_delay: Duration,
    /// Generation of the armed idle-shutdown timer; bumped on every
    /// arm and cancel so stale expiries no-op (Go stops the timer).
    idle_gen: u64,
    /// Whether an idle-shutdown timer task is currently armed.
    idle_armed: bool,
    /// Config-watch poll interval (tests override; production default
    /// is `config_file::CONFIG_WATCH_INTERVAL`, 2s).
    config_watch_interval: Duration,
}

/// What scheduling the idle shutdown decided, to act on after the
/// registry lock is released.
enum IdleAction {
    None,
    Arm { generation: u64, delay: Duration },
    FireNow,
}

/// The graceful-shutdown callback the idle timer invokes.
type ShutdownCallback = Arc<dyn Fn() + Send + Sync>;

/// Claim-ended hook: called with the session id a departed client
/// was viewing once no remaining client views it.
type ClaimEndedHook = Arc<dyn Fn(String) + Send + Sync>;

/// Thread-safe workspace registry shared by the HTTP server.
#[derive(Clone)]
pub struct Registry {
    inner: Arc<Mutex<RegistryInner>>,
    /// Server-level data directory from `--data-dir`. Retained for
    /// constructor compatibility only: workspace DBs resolve their
    /// directory per workspace (see `resolve_data_dir`), never
    /// from this value.
    data_dir: PathBuf,
    /// Refcounted pool of locked, shared DB connections keyed by
    /// resolved per-workspace data directory.
    db_pool: Arc<DbPool>,
    /// Busy-session probe set: `(workspace_id, session_id)` pairs a
    /// run supervisor currently reports busy (active or accepted).
    /// A leaf lock: it is never held while acquiring another lock,
    /// so supervisors may mirror into it under their own lock.
    session_busy: Arc<Mutex<HashSet<(String, String)>>>,
    /// THE per-provider credential refresh lock (Go
    /// `withRefreshLock`): one `tokio` mutex per provider id,
    /// created on demand by [`Registry::refresh_lock_for`], shared
    /// by *both* credential writers — the provider-key oauth write
    /// and the refresh-oauth exchange+write-back — so neither can
    /// present or overwrite the other's token mid-cycle. A leaf
    /// lock map: the map guard is dropped before the per-provider
    /// mutex is taken.
    refresh_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    /// In-flight refresh-oauth attempts, keyed by
    /// `workspace\0scope\0provider` (Go's singleflight key,
    /// `store.go:889`, widened with the workspace id because the
    /// supervisor hosts many workspaces in one store). A leaf lock
    /// map: the guard is held only to insert/look up/remove the
    /// cell, never across the exchange.
    refresh_flights: Arc<Mutex<HashMap<String, RefreshFlightCell>>>,
    /// Graceful-shutdown callback invoked when the idle timer fires
    /// (Go `shutdownFn`); `None` disables idle scheduling entirely,
    /// as in Go. Set by the server at startup; a leaf lock, never
    /// held while acquiring the registry lock.
    shutdown_fn: Arc<Mutex<Option<ShutdownCallback>>>,
    /// Publishes `config_changed` after a background reload (Go
    /// `announceConfigChanged`); wired by the server to its broker.
    config_changed_callback: Arc<Mutex<Option<ConfigChangedCallback>>>,
    /// Directory moves requested while a session was busy, keyed by
    /// `(workspace_id, session_id)` (Go `app.pendingMoves`). The newest
    /// destination wins and the move is applied when the turn ends
    /// (`Supervisor::publish_run_complete` drains it). A leaf lock.
    pending_moves: Arc<Mutex<HashMap<(String, String), String>>>,
}

/// Callback used to announce a workspace config change.
type ConfigChangedCallback = Arc<dyn Fn(&str) + Send + Sync>;

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry").finish_non_exhaustive()
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new(PathBuf::new())
    }
}

impl Registry {
    /// Creates an empty registry. `data_dir` is the server-level
    /// directory (kept for compatibility); workspace DBs resolve
    /// per workspace at create time.
    pub fn new(data_dir: PathBuf) -> Self {
        Self::for_data_dir(data_dir, true, true)
    }

    /// Creates a registry for an explicitly started server: idle
    /// shutdown refused and workspace auto-close disabled, mirroring
    /// Go's `DisableIdleShutdown`/`DisableWorkspaceAutoClose`.
    pub fn explicit(data_dir: PathBuf) -> Self {
        Self::for_data_dir(data_dir, false, false)
    }

    fn for_data_dir(data_dir: PathBuf, idle_shutdown: bool, auto_close: bool) -> Self {
        Registry {
            inner: Arc::new(Mutex::new(RegistryInner {
                workspaces: HashMap::new(),
                path_index: HashMap::new(),
                retired: HashMap::new(),
                pending: 0,
                closing: false,
                idle_shutdown,
                auto_close,
                create_grace: DEFAULT_CREATE_GRACE,
                detach_grace: duration_from_env_secs(
                    "CRUSH_SERVER_DETACH_GRACE",
                    DEFAULT_DETACH_GRACE,
                ),
                idle_shutdown_delay: duration_from_env_secs(
                    "CRUSH_SERVER_IDLE_TIMEOUT",
                    DEFAULT_IDLE_SHUTDOWN_DELAY,
                ),
                idle_gen: 0,
                idle_armed: false,
                config_watch_interval: crate::config_file::CONFIG_WATCH_INTERVAL,
            })),
            data_dir,
            db_pool: Arc::new(DbPool::new()),
            session_busy: Arc::new(Mutex::new(HashSet::new())),
            refresh_locks: Arc::new(Mutex::new(HashMap::new())),
            refresh_flights: Arc::new(Mutex::new(HashMap::new())),
            shutdown_fn: Arc::new(Mutex::new(None)),
            config_changed_callback: Arc::new(Mutex::new(None)),
            pending_moves: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RegistryInner> {
        self.inner.lock().expect("registry mutex poisoned")
    }

    fn admit_locked(inner: &RegistryInner, client_id: &str) -> Result<(), RegistryError> {
        if inner.closing {
            return Err(RegistryError::Closing);
        }
        if inner.retired.contains_key(client_id) {
            return Err(RegistryError::ClientRetired);
        }
        Ok(())
    }

    /// The registered graceful-shutdown callback, if any.
    fn shutdown_fn(&self) -> Option<ShutdownCallback> {
        self.shutdown_fn
            .lock()
            .expect("shutdown callback mutex poisoned")
            .clone()
    }

    fn has_shutdown_fn(&self) -> bool {
        self.shutdown_fn().is_some()
    }

    /// Registers the callback invoked to publish `config_changed` for
    /// a workspace after a background config reload.
    pub fn set_config_changed_callback<F>(&self, callback: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        *self
            .config_changed_callback
            .lock()
            .expect("config changed callback mutex poisoned") = Some(Arc::new(callback));
    }

    fn config_changed_callback(&self) -> Option<ConfigChangedCallback> {
        self.config_changed_callback
            .lock()
            .expect("config changed callback mutex poisoned")
            .clone()
    }

    /// Registers the graceful-shutdown callback the idle timer
    /// invokes on expiry (Go `shutdownFn`). The server wires this to
    /// the same signal the control `shutdown` command fires.
    pub fn set_idle_shutdown_callback<F>(&self, callback: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self
            .shutdown_fn
            .lock()
            .expect("shutdown callback mutex poisoned") = Some(Arc::new(callback));
    }

    /// Overrides the creation-hold window (tests).
    pub fn set_create_grace(&self, grace: Duration) {
        self.lock().create_grace = grace;
    }

    /// Overrides the detach-grace window (tests). Zero restores
    /// tear-down-immediately on the last stream drop.
    pub fn set_detach_grace(&self, grace: Duration) {
        self.lock().detach_grace = grace;
    }

    /// Overrides the idle-shutdown linger (tests). Zero restores
    /// shut-down-immediately when the registry goes idle.
    pub fn set_idle_shutdown_delay(&self, delay: Duration) {
        self.lock().idle_shutdown_delay = delay;
    }

    /// Overrides the config-watch poll interval (tests).
    pub fn set_config_watch_interval(&self, interval: Duration) {
        self.lock().config_watch_interval = interval;
    }

    /// The creation-hold window.
    pub fn create_grace(&self) -> Duration {
        self.lock().create_grace
    }

    /// The detach-grace window.
    pub fn detach_grace(&self) -> Duration {
        self.lock().detach_grace
    }

    /// The idle-shutdown linger.
    pub fn idle_shutdown_delay(&self) -> Duration {
        self.lock().idle_shutdown_delay
    }

    /// Cancels any armed idle-shutdown timer (generation bump; the
    /// spawned task no-ops when it wakes). Caller holds the lock.
    fn cancel_idle_locked(inner: &mut RegistryInner) {
        inner.idle_gen += 1;
        inner.idle_armed = false;
    }

    /// Decides the idle shutdown after the registry may have gone
    /// idle, mirroring Go's `scheduleShutdownIfIdleLocked`: nothing
    /// when disabled, closing, already armed, unhosted callback-less,
    /// or not idle; fire-now (latching closing) when lingering is
    /// disabled; otherwise arm one timer. Caller holds the lock.
    fn schedule_idle_locked(inner: &mut RegistryInner, has_shutdown_fn: bool) -> IdleAction {
        if !inner.idle_shutdown
            || inner.closing
            || inner.idle_armed
            || !has_shutdown_fn
            || !inner.workspaces.is_empty()
            || inner.pending > 0
        {
            return IdleAction::None;
        }
        if inner.idle_shutdown_delay.is_zero() {
            inner.closing = true;
            return IdleAction::FireNow;
        }
        inner.idle_gen += 1;
        inner.idle_armed = true;
        IdleAction::Arm {
            generation: inner.idle_gen,
            delay: inner.idle_shutdown_delay,
        }
    }

    /// Spawns one hold-timer expiry task. Returns false when no
    /// tokio runtime is current (synchronous embedders): the arm is
    /// dropped and the hold simply never expires on its own.
    fn spawn_hold_timer(&self, arm: HoldTimerArm) -> bool {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let registry = self.clone();
        handle.spawn(async move {
            tokio::time::sleep(arm.delay).await;
            registry.expire_hold(&arm.workspace_id, &arm.client_id, arm.generation);
        });
        true
    }

    fn spawn_hold_arms(&self, arms: Vec<HoldTimerArm>) {
        for arm in arms {
            self.spawn_hold_timer(arm);
        }
    }

    /// Spawns one idle-timer expiry task; false without a runtime.
    fn spawn_idle_timer(&self, generation: u64, delay: Duration) -> bool {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let registry = self.clone();
        handle.spawn(async move {
            tokio::time::sleep(delay).await;
            registry.idle_timer_expired(generation);
        });
        true
    }

    /// Acts on an [`IdleAction`] decided under the lock, now that it
    /// is released.
    fn apply_idle_action(&self, action: IdleAction) {
        match action {
            IdleAction::None => {}
            IdleAction::Arm { generation, delay } => {
                self.spawn_idle_timer(generation, delay);
            }
            IdleAction::FireNow => {
                if let Some(callback) = self.shutdown_fn() {
                    callback();
                }
            }
        }
    }

    /// Body of a hold-timer expiry (Go `expireHold`): valid only
    /// while the claim is still timer-held at the armed generation
    /// with no live streams; forgets that claim, and tears the
    /// workspace down when it was the last claim and auto-close is
    /// on. Stale fires (re-armed, attached, released) no-op.
    fn expire_hold(&self, workspace_id: &str, client_id: &str, generation: u64) {
        let mut removed: Option<Workspace> = None;
        let mut claim_ended: Vec<(ClaimEndedHook, String)> = Vec::new();
        let mut action = IdleAction::None;
        {
            let mut inner = self.lock();
            let valid = inner.workspaces.get(workspace_id).is_some_and(|ws| {
                ws.clients.get(client_id).is_some_and(|entry| {
                    entry.hold && entry.hold_gen == generation && entry.streams == 0
                })
            });
            if !valid {
                return;
            }
            let auto_close = inner.auto_close;
            let key = inner
                .workspaces
                .get_mut(workspace_id)
                .expect("checked above")
                .resolved_path
                .clone();
            let ws = inner
                .workspaces
                .get_mut(workspace_id)
                .expect("checked above");
            let viewing = ws
                .clients
                .get(client_id)
                .map(|entry| entry.current_session_id.clone())
                .unwrap_or_default();
            ws.forget_client(client_id);
            let last_claim = auto_close && ws.clients.is_empty();
            if last_claim && let Some(ws) = inner.workspaces.remove(workspace_id) {
                if inner.path_index.get(&key).map(|v| v.as_str()) == Some(workspace_id) {
                    inner.path_index.remove(&key);
                }
                removed = Some(ws);
            }
            if removed.is_some() {
                action = Self::schedule_idle_locked(&mut inner, self.has_shutdown_fn());
            } else if auto_close {
                // Go `claimEnded`: auto-close on and the workspace
                // survives — cancel the run the departed client was
                // viewing if nobody else views it now.
                if let Some(ws) = inner.workspaces.get(workspace_id) {
                    claim_ended = Self::unwatched_claim_hooks(ws, &viewing);
                }
            }
        }
        Self::fire_claim_ended_hooks(claim_ended);
        if let Some(mut ws) = removed {
            ws.shutdown();
        }
        self.apply_idle_action(action);
    }

    /// Body of the idle-shutdown timer (Go `maybeShutdown`):
    /// shuts down only if still idle at expiry, latching closing
    /// under the lock so a racing create is refused.
    fn idle_timer_expired(&self, generation: u64) {
        let fire = {
            let mut inner = self.lock();
            if generation != inner.idle_gen || !inner.idle_armed {
                return;
            }
            inner.idle_armed = false;
            if inner.closing
                || !inner.idle_shutdown
                || !inner.workspaces.is_empty()
                || inner.pending > 0
            {
                return;
            }
            inner.closing = true;
            true
        };
        if fire && let Some(callback) = self.shutdown_fn() {
            callback();
        }
    }

    /// Starts the idle-shutdown timer on a registry hosting nothing
    /// yet (Go `ArmIdleShutdown`, called by the server once its
    /// listener is bound). With lingering disabled the create grace
    /// stands in, so a fresh server cannot exit before its client
    /// creates anything. No-op on explicit servers, when closing,
    /// already armed, busy, or callback-less.
    pub fn arm_idle_shutdown(&self) {
        let action = {
            let mut inner = self.lock();
            if !inner.idle_shutdown
                || inner.closing
                || inner.idle_armed
                || !self.has_shutdown_fn()
                || !inner.workspaces.is_empty()
                || inner.pending > 0
            {
                IdleAction::None
            } else {
                let delay = if inner.idle_shutdown_delay.is_zero() {
                    inner.create_grace
                } else {
                    inner.idle_shutdown_delay
                };
                inner.idle_gen += 1;
                inner.idle_armed = true;
                IdleAction::Arm {
                    generation: inner.idle_gen,
                    delay,
                }
            }
        };
        self.apply_idle_action(action);
    }

    /// Creates a workspace from `args`, or returns the existing one
    /// for the same resolved path (first-wins: the new request's
    /// flags are logged and ignored, except that channel or prompt
    /// disagreements are refused outright, as in Go).
    ///
    /// `args.id` is ignored: the server mints the id, again as in Go.
    pub fn create(&self, args: proto::Workspace) -> Result<proto::Workspace, RegistryError> {
        if args.path.is_empty() {
            return Err(RegistryError::PathRequired);
        }
        let client_id = validate_client_id(&args.client_id)?;
        let key = resolve_key(&args.path);

        // The carried config snapshot is validated before the
        // duplicate-create first-wins join below, mirroring Go's
        // load-time `ValidateHooks` (`internal/config/load.go:287`):
        // a duplicate create carrying a different snapshot with an
        // invalid hook matcher regex fails loudly with the same
        // `InvalidConfig` error as a fresh create (which revalidates
        // the same snapshot in `create_slow` — same function, so the
        // two checks cannot disagree) instead of silently joining
        // and discarding the bad snapshot. Bounded impact noted in
        // review: the discarded snapshot was never stored or fired,
        // the Go client pre-validates, and the gate's runtime
        // skip-with-warning is the backstop — but loud admission
        // beats a silent 200. Valid duplicates still join
        // first-wins unchanged, snapshot discarded as before.
        // Step 1a cutover: in file mode the carried snapshot is
        // ignored entirely (the Rust loader validates the files
        // it loads), so it is not pre-validated here either.
        let file_mode = crate::config_file::config_file_mode_enabled_for_workspace_env(&args.env);
        let carried = ConfigSnapshot::new(args.config.clone());
        if !file_mode && let Err(msg) = crate::gate::validate_hook_matchers(carried.as_value()) {
            return Err(RegistryError::InvalidConfig(msg));
        }

        let mut arms: Vec<HoldTimerArm> = Vec::new();
        {
            let mut inner = self.lock();
            Self::admit_locked(&inner, &client_id)?;
            // A client is arriving: cancel any pending idle shutdown
            // so we never hand back a workspace on a server that is
            // about to tear itself down (Go `cancelShutdownLocked`).
            Self::cancel_idle_locked(&mut inner);
            if let Some(existing_id) = inner.path_index.get(&key).cloned() {
                let grace = inner.create_grace;
                let existing = inner
                    .workspaces
                    .get_mut(&existing_id)
                    .expect("path index points at a live workspace");
                join_mismatch(&existing.proto, &args)?;
                log_first_wins_mismatch(&existing.proto, &args);
                if let Some(arm) = existing.register_client(&client_id, grace) {
                    arms.push(arm);
                }
                let out = existing.to_proto();
                drop(inner);
                self.spawn_hold_arms(arms);
                return Ok(out);
            }
            inner.pending += 1;
        }

        // Slow path: open the DB outside the lock. A teardown racing
        // this create observes `pending > 0` and declines to reap the
        // server out from under the workspace being born.
        let (outcome, slow_arms) = self.create_slow(&args, &client_id, &key);
        arms.extend(slow_arms);

        let action = {
            let mut inner = self.lock();
            inner.pending = inner.pending.saturating_sub(1);
            // Go's deferred settle: schedule unconditionally — it
            // no-ops unless the registry is now genuinely idle. This
            // covers a create that failed, and one that deduped onto
            // a workspace retired/deleted while this create was
            // pending (that teardown's own scheduling was declined
            // with `pending > 0`, so only the settle can re-arm).
            Self::schedule_idle_locked(&mut inner, self.has_shutdown_fn())
        };
        self.spawn_hold_arms(arms);
        self.apply_idle_action(action);
        outcome
    }

    fn create_slow(
        &self,
        args: &proto::Workspace,
        client_id: &str,
        key: &str,
    ) -> (Result<proto::Workspace, RegistryError>, Vec<HoldTimerArm>) {
        // Config source selection (step 1a cutover): file mode
        // (`CRUSH_SUPERVISOR_CONFIG_FILE=1`) loads and validates
        // crush.json from disk here and ignores any carried
        // snapshot; the default snapshot mode keeps the carried
        // snapshot, validated before anything is admitted,
        // mirroring Go's load-time `ValidateHooks`
        // (`internal/config/load.go:287`): an invalid hook matcher
        // regex fails the create loudly, naming the bad pattern,
        // rather than reaching the gate. The Go client pre-validates
        // its own config; this guards direct proto entry.
        let mut effective_args = args.clone();
        let file_mode = crate::config_file::config_file_mode_enabled_for_workspace_env(&args.env);
        let mut watch_ctx: Option<ConfigWatchCtx> = None;
        let mut refresh_ctx: Option<ConfigRefreshCtx> = None;
        let mut refresh_plan: Option<crate::config_enrich::RefreshPlan> = None;
        let mut config_io: Option<ConfigIo> = None;
        let config_self_writes: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
        let pinned_models: Arc<Mutex<HashMap<String, Value>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let config = if file_mode {
            let discovery = crate::config_file::DiscoveryEnv::from_process_env();
            let enrich = crate::config_enrich::EnrichEnv::from_process(&args.env, &discovery);
            let (loaded, plan) = match crate::config_enrich::load_workspace_config_enriched_with_plan(
                Path::new(key),
                Path::new(&args.data_dir),
                &discovery,
                &enrich,
                &HashMap::new(),
                true,
            ) {
                Ok(pair) => pair,
                Err(e) => return (Err(RegistryError::InvalidConfig(e.to_string())), Vec::new()),
            };
            for warning in &loaded.warnings {
                eprintln!("Config warning: {warning}");
            }
            refresh_ctx = Some(ConfigRefreshCtx {
                working: PathBuf::from(key),
                data_dir: PathBuf::from(&args.data_dir),
                discovery: discovery.clone(),
                enrich: enrich.clone(),
                pinned_models: pinned_models.clone(),
            });
            refresh_plan = Some(plan);
            // Retained for config mutations: Go's store writes
            // `GlobalConfigData()` or `<data_directory>/crush.json`
            // and then reloads this same chain.
            config_io = Some(ConfigIo {
                working: PathBuf::from(key),
                data_dir: PathBuf::from(&args.data_dir),
                data_directory: loaded.data_directory.clone(),
                discovery: discovery.clone(),
                enrich: enrich.clone(),
            });
            watch_ctx = Some(ConfigWatchCtx {
                working: PathBuf::from(key),
                data_dir: PathBuf::from(&args.data_dir),
                self_writes: config_self_writes.clone(),
                discovery,
                enrich,
                discovered_paths: loaded.discovered_paths.clone(),
                fingerprint: crate::config_file::fingerprint_paths(&loaded.discovered_paths),
                pinned_models: pinned_models.clone(),
            });
            // (pinned_models Arc shared with the Workspace below)
            effective_args.config = Some(loaded.value.clone());
            effective_args.agents = loaded.agents.clone();
            ConfigSnapshot::from_value(loaded.value)
        } else {
            let config = ConfigSnapshot::new(args.config.clone());
            if let Err(msg) = crate::gate::validate_hook_matchers(config.as_value()) {
                return (Err(RegistryError::InvalidConfig(msg)), Vec::new());
            }
            config
        };
        // An unreadable configured prompt file fails the create, exactly as
        // Go's eager coordinator build inside `CreateWorkspace` does; nothing
        // is registered, so a corrected config can create the workspace.
        if let Err(e) = validate_prompt_files(
            &effective_args,
            config.as_value(),
            Path::new(key),
            process_home().as_deref(),
        ) {
            return (Err(e), Vec::new());
        }
        // Skill discovery (Go `skills.DiscoverFromConfig` in
        // `backend.CreateWorkspace`): the supervisor owns discovery
        // because the client sends no skill snapshot in the default
        // file-config mode, so the discovered states become the
        // workspace's states (Go reports `ws.Skills.States()` on the
        // wire and never reads the request's field). A create request
        // that *does* carry states wins: that is the explicit seeding
        // path (harnesses, embedded hosts) and is documented as such.
        let skills = discover_workspace_skills(config.as_value(), key);
        if effective_args.skills.is_empty() {
            effective_args.skills = skills.proto_states();
        }
        // Per-workspace data directory (Go parity: `config.Init`
        // resolves it from the workspace path, the client's
        // `--data-dir`, and the config snapshot). Opening goes
        // through the refcounted pool, which takes the directory
        // flock on first use — a `DataDirLocked` failure (with the
        // owner pid) surfaces verbatim as the create error.
        let resolved_dir = resolve_data_dir(&effective_args, key);
        let db_key = match self.db_pool.acquire(&resolved_dir) {
            Ok(key) => key,
            Err(e) => return (Err(RegistryError::Db(e.to_string())), Vec::new()),
        };
        let id = new_uuid();
        let mut proto_ws = effective_args;
        proto_ws.id = id.clone();
        proto_ws.data_dir = resolved_dir.display().to_string();
        if proto_ws.version.is_empty() {
            proto_ws.version = env!("CARGO_PKG_VERSION").to_string();
        }
        // The snapshot is the source of truth for later config reads;
        // keep an explicit config value on the wire view only when the
        // client sent one (or later mutations create one).
        let ws = Workspace {
            proto: proto_ws,
            resolved_path: key.to_string(),
            config,
            clients: HashMap::new(),
            host_context: proto::HostContext::default(),
            host_theme: None,
            skills,
            db_dir: Some(db_key),
            db_pool: Some(self.db_pool.clone()),
            run_cancels: Vec::new(),
            claim_ended_hooks: Vec::new(),
            auto_approved_sessions: HashSet::new(),
            config_watch: None,
            config_refresh: None,
            config_io,
            config_self_writes,
            pinned_models: pinned_models.clone(),
        };

        let mut inner = self.lock();
        // Re-check admission and the index: the client may have
        // retired, or a concurrent create may have won, while the DB
        // was opening above.
        if let Err(e) = Self::admit_locked(&inner, client_id) {
            drop(inner);
            let mut ws = ws;
            ws.shutdown();
            return (Err(e), Vec::new());
        }
        if let Some(existing_id) = inner.path_index.get(key).cloned() {
            let grace = inner.create_grace;
            let existing = inner
                .workspaces
                .get_mut(&existing_id)
                .expect("path index points at a live workspace");
            let mismatch = join_mismatch(&existing.proto, args);
            match mismatch {
                Ok(()) => {
                    log_first_wins_mismatch(&existing.proto, args);
                    let arm = existing.register_client(client_id, grace);
                    let out = existing.to_proto();
                    drop(inner);
                    let mut ws = ws;
                    ws.shutdown();
                    return (Ok(out), arm.into_iter().collect());
                }
                Err(e) => {
                    drop(inner);
                    let mut ws = ws;
                    ws.shutdown();
                    return (Err(e), Vec::new());
                }
            }
        }
        let grace = inner.create_grace;
        let watch_interval = inner.config_watch_interval;
        let mut ws = ws;
        let arm = ws.register_client(client_id, grace);
        let out = ws.to_proto();
        inner.path_index.insert(key.to_string(), out.id.clone());
        inner.workspaces.insert(out.id.clone(), ws);
        let workspace_id = out.id.clone();
        drop(inner);
        if let Some(ctx) = watch_ctx {
            self.spawn_config_watcher(&workspace_id, ctx, watch_interval);
        }
        if let (Some(ctx), Some(plan)) = (refresh_ctx, refresh_plan) {
            self.spawn_config_refresh(&workspace_id, ctx, plan);
        }
        (Ok(out), arm.into_iter().collect())
    }

    /// Starts the one-shot background catalog/discovery refresh for a
    /// file-mode workspace (Go `app.refreshCatalogs` parity): the
    /// initial load served cache/embedded/local immediately, and this
    /// task revalidates catalogs and cached discovery in the
    /// background. When something changed it reloads the workspace
    /// config and announces `config_changed`.
    fn spawn_config_refresh(
        &self,
        workspace_id: &str,
        ctx: ConfigRefreshCtx,
        plan: crate::config_enrich::RefreshPlan,
    ) {
        if !ctx.enrich.allow_network || !plan.has_work() {
            return;
        }
        // Only in a running server (tokio context); synchronous
        // embedders/tests skip the background network pass.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let token = crate::supervisor::CancellationToken::new();
        let registry = self.clone();
        let ws_id = workspace_id.to_string();
        let token2 = token.clone();
        // A detached OS thread, not a tokio blocking task: the pass
        // may wait up to the catalog timeout on an unreachable host,
        // and must never hold up runtime shutdown. Workspace teardown
        // cancels `token`, which gates the reload.
        let spawned = std::thread::Builder::new()
            .name("crush-config-refresh".to_string())
            .spawn(move || {
                let enrich = ctx.enrich.clone();
                let changed = crate::config_enrich::revalidate_refresh_plan(&enrich, &plan);
                if !changed || token2.is_cancelled() {
                    return;
                }
                let pins = ctx
                    .pinned_models
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let reloaded = crate::config_enrich::load_workspace_config_enriched(
                    &ctx.working,
                    &ctx.data_dir,
                    &ctx.discovery,
                    &ctx.enrich,
                    &pins,
                    false,
                );
                if token2.is_cancelled() {
                    return;
                }
                match reloaded {
                    Ok(loaded) => {
                        let current_pins = ctx
                            .pinned_models
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clone();
                        if current_pins == pins {
                            registry.apply_config_reload_and_announce(&ws_id, loaded);
                        }
                    }
                    Err(e) => {
                        eprintln!("Config warning: catalog refresh reload failed: {e}");
                    }
                }
            });
        if spawned.is_err() {
            return;
        }
        let mut inner = self.lock();
        if let Some(ws) = inner.workspaces.get_mut(workspace_id) {
            ws.config_refresh = Some(ConfigRefreshHandle { cancel: token });
        }
    }

    /// Starts the per-workspace config file watcher (file mode only):
    /// polls the discovered config paths every `interval`, hot-applies
    /// valid edits, and keeps the last-good config on invalid ones
    /// (warning on stderr, Go `ReloadFromDisk` parity). The task is
    /// cancelled+aborted by `Workspace::shutdown`; without a tokio
    /// runtime no task is spawned (synchronous embedders).
    fn spawn_config_watcher(&self, workspace_id: &str, ctx: ConfigWatchCtx, interval: Duration) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let token = crate::supervisor::CancellationToken::new();
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let attempts = Arc::new(std::sync::atomic::AtomicU64::new(0));
        struct FinishGuard(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for FinishGuard {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let registry = self.clone();
        let ws_id = workspace_id.to_string();
        let token2 = token.clone();
        let finished2 = finished.clone();
        let attempts2 = attempts.clone();
        let join = handle.spawn(async move {
            let _guard = FinishGuard(finished2);
            let mut paths = ctx.discovered_paths.clone();
            let mut fingerprint = ctx.fingerprint.clone();
            let self_writes = ctx.self_writes.clone();
            loop {
                tokio::select! {
                    biased;
                    _ = token2.cancelled() => break,
                    _ = tokio::time::sleep(interval) => {}
                }
                if token2.is_cancelled() {
                    break;
                }
                let working = ctx.working.clone();
                let data_dir = ctx.data_dir.clone();
                let discovery = ctx.discovery.clone();
                let enrich = ctx.enrich.clone();
                let pinned_models = ctx.pinned_models.clone();
                let prev = fingerprint.clone();
                let tick_paths = paths.clone();
                // Snapshot the pins inside the blocking tick, as
                // close to the file read as possible: snapshotting
                // before `spawn_blocking` lets a queued closure read
                // a file edited after a concurrent `config_apply_set`
                // while still resolving against the pre-set pins.
                let polled = tokio::task::spawn_blocking(move || {
                    let pins = pinned_models
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone();
                    let pair = crate::config_file::config_watch_tick(
                        &working,
                        &data_dir,
                        &discovery,
                        &enrich,
                        &pins,
                        &prev,
                        &tick_paths,
                    );
                    (pair, pins)
                })
                .await;
                let ((tick, next), pins_used) = match polled {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                fingerprint = next;
                // Our own config write (config_persist) already reloaded
                // the snapshot and announced the change; adopting the new
                // fingerprint without a second reload is Go's
                // `captureStalenessSnapshot` at write time. A write that
                // raced this tick is swallowed exactly as Go swallows it.
                if self_writes.swap(0, Ordering::SeqCst) > 0 {
                    continue;
                }
                // Pin drift during the load (a model choice landed
                // after our snapshot): discard a reload resolved
                // against the stale pins instead of applying it, and
                // force one more tick so the fresh pins re-resolve
                // instead of waiting for the next file edit. Go
                // serializes this via writeMu; the drift check is
                // the supervisor equivalent. Applying the stale
                // reload would expose new file content resolved
                // against superseded pins until the corrective tick.
                let current_pins = ctx
                    .pinned_models
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if !matches!(tick, crate::config_file::ConfigWatchTick::Unchanged) {
                    attempts2.fetch_add(1, Ordering::SeqCst);
                }
                match tick {
                    crate::config_file::ConfigWatchTick::Reloaded(loaded) => {
                        if current_pins == pins_used {
                            paths = loaded.discovered_paths.clone();
                            registry.apply_config_reload(&ws_id, *loaded);
                        }
                    }
                    crate::config_file::ConfigWatchTick::KeptLastGood(e) => {
                        eprintln!("Config warning: reload failed, keeping previous config: {e}");
                    }
                    crate::config_file::ConfigWatchTick::Unchanged => {}
                }
                if current_pins != pins_used {
                    fingerprint = Vec::new();
                }
            }
        });
        let mut inner = self.lock();
        if let Some(ws) = inner.workspaces.get_mut(workspace_id) {
            ws.config_watch = Some(ConfigWatchHandle {
                cancel: token,
                handle: join,
                finished,
                attempts,
            });
        }
    }

    /// Applies one watcher reload: swaps the snapshot and agents map,
    /// re-applying model choices pinned in this instance (Go
    /// `ReloadFromDisk` override overlay). A workspace that has
    /// already been torn down ignores the reload.
    pub fn apply_config_reload(
        &self,
        workspace_id: &str,
        loaded: crate::config_file::LoadedConfig,
    ) {
        for warning in &loaded.warnings {
            eprintln!("Config warning: {warning}");
        }
        {
            let mut inner = self.lock();
            if let Some(ws) = inner.workspaces.get_mut(workspace_id) {
                // Pins were already applied pre-resolution during the
                // reload's enrichment (Go `maps.Copy` before
                // `resolveSelectedModels`); no post-hoc overlay here.
                ws.config = ConfigSnapshot::from_value(loaded.value);
                ws.proto.agents = loaded.agents.clone();
            }
        }
        // Rediscovery walks the filesystem, so it runs outside the
        // registry lock (see [`Registry::refresh_skills`]).
        let _ = self.refresh_skills(workspace_id);
    }

    /// Applies one background reload and announces `config_changed`
    /// when the workspace is still live (Go `announceConfigChanged`).
    pub fn apply_config_reload_and_announce(
        &self,
        workspace_id: &str,
        loaded: crate::config_file::LoadedConfig,
    ) {
        let applied = {
            let mut inner = self.lock();
            if let Some(ws) = inner.workspaces.get_mut(workspace_id) {
                ws.config = ConfigSnapshot::from_value(loaded.value);
                ws.proto.agents = loaded.agents.clone();
                true
            } else {
                false
            }
        };
        if applied {
            let _ = self.refresh_skills(workspace_id);
        }
        if applied
            && let Some(callback) = self.config_changed_callback()
        {
            callback(workspace_id);
        }
    }

    /// The retained file-side context of a file-mode workspace
    /// (`None` in snapshot mode, where there is no config file).
    fn config_io_for(&self, workspace_id: &str) -> Result<Option<ConfigIo>, RegistryError> {
        let inner = self.lock();
        Ok(inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?
            .config_io
            .clone())
    }

    /// The file Go's store writes for `scope`: `GlobalConfigData()`
    /// (`$CRUSH_GLOBAL_DATA/crush.json`, `internal/config/load.go:1338`)
    /// for the global scope, the resolved `options.data_directory`'s
    /// `crush.json` for the workspace scope (`store.go:259`). The
    /// handler rejects an out-of-range scope before this is reached;
    /// the global file is the fallback Go's own `configPath` uses.
    fn config_file_path(io: &ConfigIo, scope: i64) -> PathBuf {
        if scope == SCOPE_WORKSPACE {
            io.data_directory.join("crush.json")
        } else {
            io.discovery.global_data.clone()
        }
    }

    /// Writes one config mutation to disk in a single atomic write,
    /// without touching the snapshot. Atomicity, `0o600` mode and the
    /// read-modify-write come from [`crate::config_file`]'s writer
    /// (Go `ConfigStore.atomicWrite`, `store.go:1576`'s counterpart).
    /// Snapshot-mode workspaces have no file and report success.
    fn config_write(
        &self,
        workspace_id: &str,
        scope: i64,
        ops: &[ConfigOp<'_>],
    ) -> Result<(), RegistryError> {
        let Some(io) = self.config_io_for(workspace_id)? else {
            return Ok(());
        };
        let path = Self::config_file_path(&io, scope);
        let written = match ops {
            [ConfigOp::Remove(key)] => crate::config_file::remove_config_field(&path, key),
            [ConfigOp::Set(key, value)] => {
                crate::config_file::write_config_field(&path, key, value)
            }
            _ => {
                let fields: Vec<(&str, &Value)> = ops
                    .iter()
                    .filter_map(|op| match op {
                        ConfigOp::Set(key, value) => Some((*key, value)),
                        ConfigOp::Remove(_) => None,
                    })
                    .collect();
                crate::config_file::write_config_fields(&path, &fields)
            }
        };
        written.map_err(|e| {
            RegistryError::Io(format!(
                "failed to write config file {}: {e}",
                path.display()
            ))
        })?;
        let inner = self.lock();
        if let Some(ws) = inner.workspaces.get(workspace_id) {
            ws.config_self_writes.fetch_add(1, Ordering::SeqCst);
        }
        drop(inner);
        Ok(())
    }

    /// Persists `ops` at `scope` and then refreshes the snapshot from
    /// the config chain, mirroring Go's `autoReload` after a successful
    /// write (`store.go:1576`): the reload replaces the in-memory
    /// config, re-applying this instance's pinned model choices, and
    /// announces `config_changed`. A failed reload is a warning, never
    /// an error — the write already landed, exactly as Go logs and
    /// returns success there.
    fn config_persist(
        &self,
        workspace_id: &str,
        scope: i64,
        ops: &[ConfigOp<'_>],
    ) -> Result<(), RegistryError> {
        self.config_write(workspace_id, scope, ops)?;
        let Some(io) = self.config_io_for(workspace_id)? else {
            return Ok(());
        };
        let pins = {
            let inner = self.lock();
            let ws = inner
                .workspaces
                .get(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            ws.pinned_models
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        };
        match crate::config_enrich::load_workspace_config_enriched(
            &io.working,
            &io.data_dir,
            &io.discovery,
            &io.enrich,
            &pins,
            false,
        ) {
            // The route handler publishes `config_changed` after this
            // returns (one event, as in Go's backend), so the reload
            // only swaps the snapshot and refreshes skills.
            Ok(loaded) => self.apply_config_reload(workspace_id, loaded),
            Err(e) => {
                eprintln!("Config warning: config file updated but failed to reload: {e}");
            }
        }
        Ok(())
    }

    /// Test observability: the watch task's finished flag, when a
    /// watcher is running for `workspace_id`.
    #[cfg(test)]
    fn config_watch_finished_flag(
        &self,
        workspace_id: &str,
    ) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        self.lock()
            .workspaces
            .get(workspace_id)
            .and_then(|ws| ws.config_watch.as_ref().map(|w| w.finished.clone()))
    }

    /// Test observability: how many watcher ticks observed a changed
    /// config file, when a watcher is running for `workspace_id`.
    #[cfg(test)]
    fn config_watch_attempts(
        &self,
        workspace_id: &str,
    ) -> Option<Arc<std::sync::atomic::AtomicU64>> {
        self.lock()
            .workspaces
            .get(workspace_id)
            .and_then(|ws| ws.config_watch.as_ref().map(|w| w.attempts.clone()))
    }

    /// The provider catalog the workspace's `/providers` route answers with
    /// (Go `config.Providers(ws.Cfg.Config())`, `internal/config/provider.go:137`).
    /// An unknown workspace is a 404, as in Go's backend lookup. The
    /// catalog itself is process-wide data, so the workspace only decides
    /// *which* cache directory and env to read it through.
    pub fn provider_catalog(&self, workspace_id: &str) -> Result<Vec<Value>, RegistryError> {
        let enrich = {
            let inner = self.lock();
            let ws = inner
                .workspaces
                .get(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            match &ws.config_io {
                Some(io) => io.enrich.clone(),
                None => crate::config_enrich::EnrichEnv::from_process(
                    &ws.proto.env,
                    &crate::config_file::DiscoveryEnv::from_process_env(),
                ),
            }
        };
        Ok(crate::config_enrich::provider_catalog(&enrich))
    }

    /// The user theme directory a host theme's `base` may resolve against:
    /// `styles.ThemeDirs()` is `<dir of GlobalConfig()>/themes`
    /// (`internal/ui/styles/theme_file.go:96`), so the discovery env's
    /// global config path is the anchor.
    fn host_theme_dir(inner: &RegistryInner, workspace_id: &str) -> Option<PathBuf> {
        let ws = inner.workspaces.get(workspace_id)?;
        let global_config = match &ws.config_io {
            Some(io) => io.discovery.global_config.clone(),
            None => crate::config_file::DiscoveryEnv::from_process_env().global_config,
        };
        global_config.parent().map(|dir| dir.join("themes"))
    }

    /// The workspace's host theme (Go `backend.GetHostTheme`,
    /// `internal/backend/theme.go:22`); an unknown workspace is a 404.
    pub fn get_host_theme(
        &self,
        workspace_id: &str,
    ) -> Result<proto::HostThemeState, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(proto::HostThemeState {
            workspace_id: workspace_id.to_string(),
            theme: ws.host_theme.clone(),
        })
    }

    /// Sets (or, with `None`, clears) the workspace's host theme, mirroring
    /// Go `backend.SetHostTheme` (`internal/backend/theme.go:38`): the theme
    /// is validated *before* the workspace lock is taken (validation may
    /// read user theme files), an equal theme is a no-op that reports no
    /// change, and the returned state is what the caller announces.
    ///
    /// Returns `(state, changed)`: `changed` tells the caller whether to
    /// publish a `host_theme` event (Go publishes updated/deleted only when
    /// the stored theme actually changed).
    pub fn set_host_theme(
        &self,
        workspace_id: &str,
        theme: Option<proto::HostTheme>,
    ) -> Result<(proto::HostThemeState, bool), RegistryError> {
        let theme_dir = {
            let inner = self.lock();
            if !inner.workspaces.contains_key(workspace_id) {
                return Err(RegistryError::NotFound);
            }
            Self::host_theme_dir(&inner, workspace_id)
        };
        if let Some(theme) = &theme {
            crate::theme::validate_host_theme(theme, theme_dir.as_deref())
                .map_err(RegistryError::InvalidTheme)?;
        }
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let same = match (&ws.host_theme, &theme) {
            (None, None) => true,
            (Some(current), Some(new)) => current.same(new),
            _ => false,
        };
        if same {
            // Go reports the *stored* theme and publishes nothing.
            return Ok((
                proto::HostThemeState {
                    workspace_id: workspace_id.to_string(),
                    theme: ws.host_theme.clone(),
                },
                false,
            ));
        }
        ws.host_theme = theme.clone();
        Ok((
            proto::HostThemeState {
                workspace_id: workspace_id.to_string(),
                theme,
            },
            true,
        ))
    }

    /// Returns the proto view of workspace `id`.
    pub fn get(&self, id: &str) -> Result<proto::Workspace, RegistryError> {
        let inner = self.lock();
        match inner.workspaces.get(id) {
            Some(ws) => Ok(ws.to_proto()),
            None => Err(RegistryError::NotFound),
        }
    }

    /// Returns one workspace's wire view (no agent snapshot).
    pub fn get_wire(&self, id: &str) -> Result<proto::Workspace, RegistryError> {
        let inner = self.lock();
        match inner.workspaces.get(id) {
            Some(ws) => Ok(ws.to_wire()),
            None => Err(RegistryError::NotFound),
        }
    }

    /// Returns every live workspace's proto view.
    pub fn list(&self) -> Vec<proto::Workspace> {
        let inner = self.lock();
        inner.workspaces.values().map(Workspace::to_wire).collect()
    }

    /// Deletes workspace `id` on behalf of `client_id`, mirroring
    /// Go's `DeleteWorkspace`/`releaseHoldLocked`: a hold-only claim
    /// is forgotten (tearing the workspace down if it was the last
    /// claim); a client with live streams is merely marked released
    /// and the workspace survives until its streams drain. With
    /// auto-close disabled, a delete against an unclaimed workspace
    /// tears it down.
    pub fn delete(&self, id: &str, client_id: &str) -> Result<(), RegistryError> {
        validate_client_id(client_id)?;
        let mut removed: Option<Workspace> = None;
        let mut claim_ended: Vec<(ClaimEndedHook, String)> = Vec::new();
        let mut action = IdleAction::None;
        let mut survives = false;
        {
            let mut inner = self.lock();
            let auto_close = inner.auto_close;
            let Some(ws) = inner.workspaces.get_mut(id) else {
                return Ok(());
            };
            match ws.clients.get(client_id) {
                None => {
                    if auto_close || !ws.clients.is_empty() {
                        return Ok(());
                    }
                }
                Some(entry) if entry.streams > 0 => {
                    // Explicit release while streams are live: stop
                    // any hold timer and remember the release so the
                    // final detach tears down immediately, skipping
                    // the detach grace (Go `releaseHoldLocked`).
                    let entry = ws.clients.get_mut(client_id).expect("just read");
                    entry.released = true;
                    entry.hold_gen += 1;
                    return Ok(());
                }
                Some(_) => {
                    // Hold-only (or detach-grace) claim: forget it
                    // now — explicit release skips every grace.
                    let viewing = ws
                        .clients
                        .get(client_id)
                        .map(|entry| entry.current_session_id.clone())
                        .unwrap_or_default();
                    ws.forget_client(client_id);
                    if !ws.clients.is_empty() {
                        // Go `releaseHoldLocked` cancels the unwatched
                        // run unconditionally on this path (no
                        // auto-close gate, unlike `claimEnded`).
                        claim_ended = Self::unwatched_claim_hooks(ws, &viewing);
                        survives = true;
                    }
                }
            }
            if !survives {
                let key = ws.resolved_path.clone();
                if let Some(ws) = inner.workspaces.remove(id) {
                    if inner.path_index.get(&key).map(|v| v.as_str()) == Some(id) {
                        inner.path_index.remove(&key);
                    }
                    removed = Some(ws);
                }
                if removed.is_some() {
                    action = Self::schedule_idle_locked(&mut inner, self.has_shutdown_fn());
                }
            }
        }
        Self::fire_claim_ended_hooks(claim_ended);
        if let Some(mut ws) = removed {
            ws.shutdown();
        }
        self.apply_idle_action(action);
        Ok(())
    }

    /// Registers one live stream for `client_id` on workspace `id`,
    /// converting a creation hold into a stream claim. Used by the
    /// events endpoint (Task 6).
    pub fn attach_client(&self, workspace_id: &str, client_id: &str) -> Result<(), RegistryError> {
        validate_client_id(client_id)?;
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let entry = ws.clients.entry(client_id.to_string()).or_default();
        // First (or reconnecting) stream cancels any armed hold
        // timer: generation bump makes its expiry a no-op.
        entry.hold = false;
        entry.hold_gen += 1;
        entry.streams += 1;
        Ok(())
    }

    /// Releases one live stream for `client_id`, mirroring Go's
    /// `detachStream`: when the last stream drops and no hold is
    /// pending, an unreleased claim enters the detach grace (a
    /// momentary drop must not lose the workspace); a released
    /// claim, a zero grace, or a runtime-less caller forgets the
    /// claim immediately. A workspace left with no claims is torn
    /// down unless auto-close is disabled.
    pub fn detach_client(&self, workspace_id: &str, client_id: &str) {
        let mut removed: Option<Workspace> = None;
        let mut arm: Option<HoldTimerArm> = None;
        let mut claim_ended: Vec<(ClaimEndedHook, String)> = Vec::new();
        let mut action = IdleAction::None;
        {
            let mut inner = self.lock();
            let auto_close = inner.auto_close;
            let grace = inner.detach_grace;
            let has_runtime = tokio::runtime::Handle::try_current().is_ok();
            let Some(ws) = inner.workspaces.get_mut(workspace_id) else {
                return;
            };
            let mut forget = false;
            let mut viewing = String::new();
            if let Some(entry) = ws.clients.get_mut(client_id) {
                if entry.streams > 0 {
                    entry.streams -= 1;
                }
                if entry.streams == 0 && !entry.hold {
                    if !grace.is_zero() && !entry.released && has_runtime {
                        entry.hold = true;
                        entry.hold_gen += 1;
                        arm = Some(HoldTimerArm {
                            workspace_id: workspace_id.to_string(),
                            client_id: client_id.to_string(),
                            generation: entry.hold_gen,
                            delay: grace,
                        });
                    } else {
                        forget = true;
                        viewing = entry.current_session_id.clone();
                    }
                }
            }
            if forget {
                ws.forget_client(client_id);
                if auto_close && ws.clients.is_empty() {
                    let key = ws.resolved_path.clone();
                    if let Some(ws) = inner.workspaces.remove(workspace_id) {
                        if inner.path_index.get(&key).map(|v| v.as_str()) == Some(workspace_id) {
                            inner.path_index.remove(&key);
                        }
                        removed = Some(ws);
                    }
                }
            }
            if removed.is_some() {
                action = Self::schedule_idle_locked(&mut inner, self.has_shutdown_fn());
            } else if forget && auto_close {
                // Go `claimEnded` (forget path only; an armed detach
                // grace keeps the claim — and its viewer — alive).
                if let Some(ws) = inner.workspaces.get(workspace_id) {
                    claim_ended = Self::unwatched_claim_hooks(ws, &viewing);
                }
            }
        }
        Self::fire_claim_ended_hooks(claim_ended);
        if let Some(arm) = arm {
            self.spawn_hold_timer(arm);
        }
        if let Some(mut ws) = removed {
            ws.shutdown();
        }
        self.apply_idle_action(action);
    }

    /// Records the session `client_id` is viewing in workspace
    /// `workspace_id`. The client must hold a live stream claim. Returns
    /// whether the value *changed*, which is what decides whether Go
    /// publishes the `client_session` event.
    pub fn set_current_session(
        &self,
        workspace_id: &str,
        client_id: &str,
        session_id: &str,
    ) -> Result<bool, RegistryError> {
        validate_client_id(client_id)?;
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let entry = ws
            .clients
            .get_mut(client_id)
            .filter(|c| c.streams > 0)
            .ok_or(RegistryError::ClientNotAttached)?;
        // Go publishes a `client_session` event only when the value
        // actually changes (`internal/backend/backend.go:1240`), so a
        // repeated report is silent; the flag is how the caller knows.
        let changed = entry.current_session_id != session_id;
        entry.current_session_id = session_id.to_string();
        entry.session_reported = true;
        Ok(changed)
    }

    /// The session each attached client of the workspace views: Go
    /// `ClientSessions` (`internal/backend/backend.go:1010`), which the
    /// event stream replays to a client that just connected
    /// (`replayClientSessions`, `internal/server/proto.go:86`). Only clients
    /// with a session are listed. Sorted by client id, so the replay order
    /// does not depend on a map's iteration order (Go iterates
    /// `ws.clients`, a map) — the wire order is unspecified there, the
    /// supervisor's is stable.
    pub fn client_sessions(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<(String, String)>, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let mut out: Vec<(String, String)> = ws
            .clients
            .iter()
            .filter(|(_, client)| !client.current_session_id.is_empty())
            .map(|(id, client)| (id.clone(), client.current_session_id.clone()))
            .collect();
        out.sort();
        Ok(out)
    }

    /// Returns the session `client_id` is viewing, plus whether it
    /// ever reported one. Unknown clients report `(None, false)`.
    pub fn client_current_session(
        &self,
        workspace_id: &str,
        client_id: &str,
    ) -> (Option<String>, bool) {
        let inner = self.lock();
        let Some(ws) = inner.workspaces.get(workspace_id) else {
            return (None, false);
        };
        match ws.clients.get(client_id) {
            Some(entry) => (
                Some(entry.current_session_id.clone()),
                entry.session_reported,
            ),
            None => (None, false),
        }
    }

    /// Distinct sessions currently being viewed by attached
    /// clients with at least one live stream, sorted for
    /// determinism (Go backend `viewedSessions`): hold-only
    /// clients and clients on the landing screen (no reported
    /// session) do not contribute.
    pub fn viewed_sessions(&self, workspace_id: &str) -> Vec<String> {
        let inner = self.lock();
        let Some(ws) = inner.workspaces.get(workspace_id) else {
            return Vec::new();
        };
        let mut set = std::collections::BTreeSet::new();
        for entry in ws.clients.values() {
            if entry.streams > 0 && !entry.current_session_id.is_empty() {
                set.insert(entry.current_session_id.clone());
            }
        }
        set.into_iter().collect()
    }

    /// Resolves the root (topmost) session id for `session_id` by
    /// walking `parent_session_id` links in the workspace DB. The
    /// walk is capped at 4 hops (Go `maxSessionAncestryDepth`), and a
    /// missing session anywhere in the chain is an error so callers
    /// fail open, mirroring Go's `RootSessionID` error arm.
    pub fn root_session_id(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<String, RegistryError> {
        const MAX_SESSION_ANCESTRY_DEPTH: usize = 4;
        if session_id.is_empty() {
            return Ok(session_id.to_string());
        }
        self.with_db(workspace_id, |db| {
            let mut cur = session_id.to_string();
            for _ in 0..MAX_SESSION_ANCESTRY_DEPTH {
                let sess = db
                    .get_session(&cur)
                    .map_err(|e| RegistryError::Db(e.to_string()))?
                    .ok_or(RegistryError::SessionNotFound)?;
                match sess.parent_session_id {
                    Some(parent) if !parent.is_empty() && parent != cur => {
                        cur = parent;
                    }
                    _ => return Ok(cur),
                }
            }
            Ok(cur)
        })
    }

    /// Runs `f` with workspace `workspace_id`'s pooled DB handle.
    /// The registry lock is held first, then the pool lock, so
    /// lock ordering is always registry -> pool.
    pub fn with_db<R>(
        &self,
        workspace_id: &str,
        f: impl FnOnce(&Db) -> Result<R, RegistryError>,
    ) -> Result<R, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let key = ws.db_dir.as_ref().ok_or(RegistryError::NotFound)?;
        self.db_pool
            .with_db(key, f)
            .ok_or(RegistryError::NotFound)?
    }

    /// The workspace's resolved absolute path (its dedup key): the
    /// working directory shell commands run in.
    pub fn workspace_path(&self, workspace_id: &str) -> Result<PathBuf, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(PathBuf::from(&ws.resolved_path))
    }

    /// The workspace's resolved data directory (the DB pool key):
    /// oversized shell output spills under it.
    pub fn workspace_data_dir(&self, workspace_id: &str) -> Result<PathBuf, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.db_dir.clone().ok_or(RegistryError::NotFound)
    }

    /// The workspace's stored creator env entries parsed as
    /// `(key, value)` pairs (entries without `=` or with an empty
    /// key are skipped), for shell commands — Go appends
    /// `ws.Env` over the inherited environment. Unknown workspaces
    /// report no entries. The internal copy is read directly;
    /// [`Workspace::to_proto`] stripping never applies here.
    pub fn workspace_env(&self, workspace_id: &str) -> Vec<(String, String)> {
        let inner = self.lock();
        let Some(ws) = inner.workspaces.get(workspace_id) else {
            return Vec::new();
        };
        ws.proto
            .env
            .iter()
            .filter_map(|entry| {
                let (key, value) = entry.split_once('=')?;
                if key.is_empty() {
                    return None;
                }
                Some((key.to_string(), value.to_string()))
            })
            .collect()
    }

    /// Applies a `config/set` mutation to the workspace snapshot.
    /// The mutated snapshot is validated the way Go revalidates on
    /// reload (`internal/config/store.go:1506`): an invalid hook
    /// matcher regex rejects the set loudly, naming the bad
    /// pattern, and the previous snapshot stays in place.
    pub fn config_apply_set(
        &self,
        workspace_id: &str,
        key: &str,
        value: Value,
    ) -> Result<(), RegistryError> {
        self.config_apply_set_at(workspace_id, None, key, value)
    }

    /// [`Registry::config_apply_set`] for the `config/set` route: with
    /// `scope` set the mutation is persisted to that scope's config
    /// file and the snapshot is reloaded from it (Go
    /// `ConfigStore.SetConfigFields` → `autoReload`,
    /// `internal/config/store.go:402`, `:1576`). Internal callers pass
    /// `None` and keep the snapshot-only behaviour.
    pub fn config_apply_set_at(
        &self,
        workspace_id: &str,
        scope: Option<i64>,
        key: &str,
        value: Value,
    ) -> Result<(), RegistryError> {
        let write_value = if scope.is_some() {
            Some(value.clone())
        } else {
            None
        };
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let pin: Vec<(String, Value)> = match key {
            "models.large" | "models.small" if value.is_object() => {
                vec![(key["models.".len()..].to_string(), value.clone())]
            }
            "models" => ["large", "small"]
                .into_iter()
                .filter_map(|kind| {
                    let v = value.get(kind).filter(|v| v.is_object())?;
                    Some((kind.to_string(), v.clone()))
                })
                .collect(),
            _ => Vec::new(),
        };
        let previous = ws.config.clone();
        ws.config.apply_set(key, value);
        if let Err(msg) = crate::gate::validate_hook_matchers(ws.config.as_value()) {
            ws.config = previous;
            return Err(RegistryError::InvalidConfig(msg));
        }
        // A model choice made in this instance pins like Go's
        // `pinPreferredModelLocked` (store.go:511/576) so the next
        // reload re-validates it instead of clobbering the choice.
        if !pin.is_empty() {
            let mut pins = ws.pinned_models.lock().unwrap_or_else(|e| e.into_inner());
            for (kind, model) in pin {
                pins.insert(kind, model);
            }
        }
        drop(inner);
        if let (Some(scope), Some(write_value)) = (scope, write_value) {
            self.config_persist(workspace_id, scope, &[ConfigOp::Set(key, write_value)])?;
        }
        Ok(())
    }

    /// Marks `session_id` auto-approved: every permission request it
    /// raises is granted without prompting, mirroring Go's
    /// `Backend.AutoApproveSession`.
    pub fn auto_approve_session(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.auto_approved_sessions.insert(session_id.to_string());
        Ok(())
    }

    /// Sets the workspace's reported permission mode (the wire
    /// `permission_mode` field), keeping `GET workspace` in step
    /// with the enforced mode the permission broker holds.
    pub fn set_permission_mode(&self, workspace_id: &str, mode: &str) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.proto.permission_mode = mode.to_string();
        Ok(())
    }

    /// Reports whether `session_id` was auto-approved for
    /// `workspace_id`. Unknown workspaces report false.
    pub fn is_session_auto_approved(&self, workspace_id: &str, session_id: &str) -> bool {
        let inner = self.lock();
        inner
            .workspaces
            .get(workspace_id)
            .is_some_and(|ws| ws.auto_approved_sessions.contains(session_id))
    }

    /// Applies a `config/remove` mutation to the workspace snapshot.
    pub fn config_apply_remove(&self, workspace_id: &str, key: &str) -> Result<(), RegistryError> {
        self.config_apply_remove_at(workspace_id, None, key)
    }

    /// [`Registry::config_apply_remove`] for the `config/remove` route:
    /// with `scope` set the key is deleted from that scope's config file
    /// (Go `ConfigStore.RemoveConfigField`, `store.go:534`) and the
    /// snapshot is reloaded from it. Removing a key the file does not
    /// carry is not an error in Go (`sjson.Delete` is a no-op) and is
    /// not one here.
    pub fn config_apply_remove_at(
        &self,
        workspace_id: &str,
        scope: Option<i64>,
        key: &str,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.config.apply_remove(key);
        drop(inner);
        if let Some(scope) = scope {
            self.config_persist(workspace_id, scope, &[ConfigOp::Remove(key)])?;
        }
        Ok(())
    }

    /// The ONE per-provider credential refresh lock (Go
    /// `withRefreshLock` / `refreshLockPath` in
    /// `internal/config/store.go`): one `tokio` mutex per provider
    /// id, created on demand and shared by every clone of this
    /// registry. Both credential writers take it:
    ///
    /// - the OAuth-token branch of
    ///   [`Registry::config_apply_provider_key`] — acquired by the
    ///   async server handler before the sync registry write (the
    ///   handler *is* the async context; nothing blocks a runtime
    ///   thread on a `std` mutex);
    /// - the refresh-oauth exchange+write-back cycle — held across
    ///   read–exchange–write by the supervised flight task.
    ///
    /// One shared instance means a provider-key oauth write cannot
    /// land mid-exchange (the reuse/revocation hazard Go's
    /// `withRefreshLock` exists to prevent): the write waits for the
    /// exchange, or the exchange waits for the write and then reads
    /// the fresh token. Lock ordering: the refresh lock is always
    /// taken BEFORE the registry lock (refresh-before-config-write);
    /// the snapshot read/write themselves are registry-internal and
    /// brief. A leaf lock map: the map guard is dropped before the
    /// per-provider mutex is taken; poisoned map mutexes recover via
    /// `into_inner`.
    ///
    /// Unlike Go's cross-process flock (best-effort deadlines: 10s on
    /// credential writes, 45s on refresh, running the write anyway on
    /// timeout) this is process-local coordination only: it blocks
    /// until acquired and no other supervisor process participates.
    /// Cross-process flock parity is not claimed: Go's lock path
    /// derives from the global config data path (`refreshLockPath`,
    /// `store.go:1181`: `Dir(globalDataPath)/locks/<provider>.refresh.lock`),
    /// but the supervisor's persisted-config store does not exist
    /// (snapshot-only, see `config_apply_provider_key`), so there is
    /// no cross-process disk token to adopt and no peer to exclude.
    /// Documented divergence.
    pub fn refresh_lock_for(&self, provider_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.refresh_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(provider_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Joins (or starts) the single flight for one
    /// `(workspace, scope, provider)` refresh attempt, mirroring
    /// Go's `refreshSF.Do` key (`fmt.Sprintf("%d\x00%s", scope,
    /// providerID)`, `store.go:889`) widened with the workspace id.
    /// Returns `(cell, is_leader)`: the leader runs the attempt and
    /// publishes the outcome with
    /// [`Registry::refresh_flight_finish`]; joiners await the cell
    /// and observe the same result. Scope is part of the key exactly
    /// as in Go, even though both scopes land in the one snapshot
    /// here (the T1 provider-key divergence).
    pub fn refresh_flight_begin(
        &self,
        workspace_id: &str,
        scope: i64,
        provider_id: &str,
    ) -> (RefreshFlightCell, bool) {
        let key = format!("{workspace_id}\0{scope}\0{provider_id}");
        let mut flights = self
            .refresh_flights
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cell) = flights.get(&key) {
            return (cell.clone(), false);
        }
        let cell: RefreshFlightCell = Arc::new(RefreshFlightCellInner::new());
        flights.insert(key, cell.clone());
        (cell, true)
    }

    /// Publishes one flight's outcome and removes its cell so later
    /// callers start a fresh attempt (Go's `singleflight` forgets
    /// the key on completion). The cell is removed only if it is
    /// still the registered one. Joiners already holding a clone
    /// still observe the published result.
    pub fn refresh_flight_finish(
        &self,
        workspace_id: &str,
        scope: i64,
        provider_id: &str,
        cell: &RefreshFlightCell,
        result: RefreshFlightResult,
    ) {
        let key = format!("{workspace_id}\0{scope}\0{provider_id}");
        {
            let mut flights = self
                .refresh_flights
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if flights
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, cell))
            {
                flights.remove(&key);
            }
        }
        // Publish after removal so a caller racing in right now
        // starts a new flight instead of joining a finished one;
        // existing joiners hold their own clone and still wake.
        cell.publish(result);
    }

    /// Reads the stored refresh token for one provider from the
    /// workspace snapshot, mirroring the entry checks at the top of
    /// Go's `refreshOAuthTokenLocked` (`store.go:900`): missing
    /// provider entry errors `provider %s not found`; an entry
    /// without an `oauth` object (or with a non-object `oauth`)
    /// errors `provider %s does not have an OAuth token`. The
    /// `refresh_token` string field is extracted (empty when absent
    /// or mistyped, as Go would decode it to `""`).
    pub fn config_oauth_refresh_token(
        &self,
        workspace_id: &str,
        provider_id: &str,
    ) -> Result<String, RefreshOAuthError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RefreshOAuthError::WorkspaceNotFound)?;
        let entry = ws
            .config
            .get_path(&format!("providers.{provider_id}"))
            .ok_or_else(|| RefreshOAuthError::ProviderNotFound(provider_id.to_string()))?;
        let oauth = entry
            .as_object()
            .and_then(|o| o.get("oauth"))
            .filter(|v| v.is_object())
            .ok_or_else(|| RefreshOAuthError::NoOAuthToken(provider_id.to_string()))?;
        Ok(oauth
            .as_object()
            .and_then(|o| o.get("refresh_token"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string())
    }

    /// Reports whether the snapshot already carries a Copilot
    /// credential — `providers.copilot.api_key` or
    /// `providers.copilot.oauth` present as a key (a null value
    /// counts, as Go's `gjson … .Exists()` counts an explicit
    /// null). This is the `ConfigStore.ImportCopilot` guard
    /// (`internal/config/store.go:1293`): with either field set,
    /// import short-circuits to not-found before any disk read or
    /// exchange. Unknown workspace errors [`RegistryError::NotFound`]
    /// (Go's backend `GetWorkspace` 404 precedes the store guard).
    ///
    /// Divergence (same snapshot-only note as
    /// [`Registry::config_apply_provider_key`]): Go's
    /// `HasConfigField` reads the global config *file*, while
    /// here both scopes land in the one workspace snapshot — a
    /// credential present only in a global file the supervisor
    /// never loaded does not trip this guard.
    pub fn config_has_copilot_credential(&self, workspace_id: &str) -> Result<bool, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.config.get_path("providers.copilot.api_key").is_some()
            || ws.config.get_path("providers.copilot.oauth").is_some())
    }

    /// Reports whether the snapshot carries an OAuth token for
    /// `provider_id` — `providers.<id>.oauth` present and not JSON
    /// null. This is the Task 4 login already-logged-in check,
    /// mirroring Go's `pc.OAuthToken != nil` tests in
    /// `internal/cmd/login.go` (presence only, no expiry check: an
    /// expired-but-present token still counts as logged in, as in
    /// Go). Unknown workspace errors [`RegistryError::NotFound`].
    pub fn config_has_oauth_token(
        &self,
        workspace_id: &str,
        provider_id: &str,
    ) -> Result<bool, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws
            .config
            .get_path(&format!("providers.{provider_id}.oauth"))
            .is_some_and(|v| !v.is_null()))
    }

    /// Writes a refreshed token back to the snapshot, mirroring
    /// Go's `applyToken` + `tokenFields` write-back
    /// (`store.go:968`, `store.go:978`): `providers.<id>.oauth` is
    /// replaced with the new token value; for every provider except
    /// openai, `providers.<id>.api_key` mirrors the new
    /// `access_token`; openai leaves any existing `api_key` alone
    /// (a manually entered key coexists with the ChatGPT login —
    /// `applyToken` only *clears* the in-memory key in Go while the
    /// persisted field set never removes it). No other fields are
    /// touched: `applyToken` performs no removals and no
    /// `chatgpt_models`/`grok_models` handling (those belong to the
    /// post-login refetches). Hook-matcher validation with rollback,
    /// mirroring `config_apply_provider_key`.
    ///
    /// The caller holds the per-provider refresh lock (the one
    /// shared [`Registry::refresh_lock_for`] instance) across
    /// read–exchange–write, so this runs as the last step of that
    /// cycle (refresh-before-config-write ordering as in
    /// `config_apply_provider_key`).
    pub fn config_apply_refreshed_token(
        &self,
        workspace_id: &str,
        provider_id: &str,
        token: &Value,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let previous = ws.config.clone();
        ws.config
            .apply_set(&format!("providers.{provider_id}.oauth"), token.clone());
        if provider_id != "openai" {
            let access = token
                .as_object()
                .and_then(|o| o.get("access_token"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            ws.config.apply_set(
                &format!("providers.{provider_id}.api_key"),
                Value::String(access),
            );
        }
        if let Err(msg) = crate::gate::validate_hook_matchers(ws.config.as_value()) {
            ws.config = previous;
            return Err(RegistryError::InvalidConfig(msg));
        }
        Ok(())
    }

    /// Applies a `config/provider-key` credential to the workspace
    /// snapshot, mirroring Go's `ConfigStore.SetProviderAPIKey`
    /// (`internal/config/store.go:611`) field-for-field:
    ///
    /// - string kind: writes `providers.<id>.api_key`; for OpenAI
    ///   also removes `oauth` + `chatgpt_models`, for xAI also
    ///   removes `oauth` + `grok_models` (either credential, never
    ///   both). Other providers keep any existing `oauth`.
    /// - oauth kind: writes `providers.<id>.oauth` verbatim and,
    ///   for every provider except OpenAI, mirrors `access_token`
    ///   into `providers.<id>.api_key`; for OpenAI instead removes
    ///   the prior `api_key` (Go's token branch does *not* remove
    ///   `chatgpt_models` — the post-login catalog refetch owns
    ///   that field). The write runs under the per-provider
    ///   refresh lock (`withRefreshLock` parity), acquired by the
    ///   caller (the async server handler) before this call — the
    ///   lock is a `tokio` mutex, so the sync write here must not
    ///   take it itself.
    ///
    /// Lock ordering: workspace existence is probed first (Go's
    /// backend `GetWorkspace` 404s before the store write), then
    /// the caller's refresh lock (oauth branch) is already held
    /// BEFORE the registry lock taken for the write itself
    /// (refresh-before-config-write); the snapshot write is
    /// registry-internal, and no path acquires a refresh lock
    /// while holding the registry lock. A workspace deleted
    /// between probe and write still 404s at the write.
    ///
    /// Scope semantics (Go `SetConfigField(s)`/`RemoveConfigField`
    /// `store.go:402`): Go persists each field to the scope's
    /// config file (global `~/.local/share/crush/crush.json`,
    /// workspace `.crush/crush.json`) under an in-process mutex
    /// plus cross-process flock, then reloads. The supervisor has
    /// no config-file loader and no persisted config store: the
    /// per-workspace snapshot (seeded from the client's create
    /// payload, first-wins on duplicate create) is the single
    /// source of truth for config reads and provider resolution,
    /// so both scopes write that one snapshot — a global-scope
    /// key is snapshot-local here, not shared via a global file.
    /// Same divergence as `config/set` (see
    /// `config_sync::SCOPE_GLOBAL`).
    ///
    /// Provider existence: Go synthesizes a missing provider entry
    /// from its known-provider catalog, or errors `provider with
    /// ID %s not found in known providers` (500) when the id is
    /// unknown there. The snapshot carries no catalog, so a
    /// missing `providers.<id>` entry is created by the write
    /// itself, matching `config/set` behavior for new paths.
    ///
    /// Deliberately not ported (best-effort Go side effects with
    /// no supervisor counterpart yet): the post-login model
    /// catalog refetches (Hyper/OpenAI/xAI) and Copilot's
    /// in-memory-only `SetupGitHubCopilot` header copy.
    pub fn config_apply_provider_key(
        &self,
        workspace_id: &str,
        provider_id: &str,
        credential: ProviderCredential,
    ) -> Result<(), RegistryError> {
        // Lock-after-lookup ordering: probe workspace existence
        // first (404 before any lock or scope handling, as in
        // Go's backend). The per-provider refresh lock (oauth
        // branch only, as in Go) is held by the caller across this
        // call — see [`Registry::refresh_lock_for`].
        {
            let inner = self.lock();
            if !inner.workspaces.contains_key(workspace_id) {
                return Err(RegistryError::NotFound);
            }
        }
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let previous = ws.config.clone();
        match &credential {
            ProviderCredential::ApiKey(api_key) => {
                ws.config.apply_set(
                    &format!("providers.{provider_id}.api_key"),
                    Value::String(api_key.clone()),
                );
                if provider_id == "openai" {
                    ws.config.apply_remove("providers.openai.oauth");
                    ws.config.apply_remove("providers.openai.chatgpt_models");
                }
                if provider_id == "xai" {
                    ws.config.apply_remove("providers.xai.oauth");
                    ws.config.apply_remove("providers.xai.grok_models");
                }
            }
            ProviderCredential::OAuth {
                token,
                access_token,
            } => {
                ws.config
                    .apply_set(&format!("providers.{provider_id}.oauth"), token.clone());
                if provider_id == "openai" {
                    ws.config.apply_remove("providers.openai.api_key");
                } else {
                    ws.config.apply_set(
                        &format!("providers.{provider_id}.api_key"),
                        Value::String(access_token.clone()),
                    );
                }
            }
        }
        if let Err(msg) = crate::gate::validate_hook_matchers(ws.config.as_value()) {
            ws.config = previous;
            return Err(RegistryError::InvalidConfig(msg));
        }
        Ok(())
    }

    /// Writes a minted/refreshed MCP OAuth token back to the
    /// snapshot at `mcp.<name>.oauth_token` (Go
    /// `ConfigStore.SetConfigField(ScopeGlobal, "mcp.<name>.oauth_token",
    /// tok)` from the MCP token saver in `init.go`): the value is
    /// the Go `oauth.Token` shape (access/refresh/expires/client).
    /// Scope mapping follows the item-1 ruling: Go's global scope
    /// lands in the one workspace snapshot here (no persisted
    /// global config store exists). Hook-matcher validation with
    /// rollback, mirroring `config_apply_refreshed_token`.
    pub fn config_apply_mcp_oauth_token(
        &self,
        workspace_id: &str,
        name: &str,
        token: &Value,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let previous = ws.config.clone();
        ws.config
            .apply_set(&format!("mcp.{name}.oauth_token"), token.clone());
        if let Err(msg) = crate::gate::validate_hook_matchers(ws.config.as_value()) {
            ws.config = previous;
            return Err(RegistryError::InvalidConfig(msg));
        }
        Ok(())
    }

    /// Removes the stored MCP OAuth token at
    /// `mcp.<name>.oauth_token` (Go `clearOAuthToken` →
    /// `RemoveConfigField(ScopeGlobal, ...)`), so a known-bad
    /// refresh token is not retried on the next start.
    pub fn config_remove_mcp_oauth_token(
        &self,
        workspace_id: &str,
        name: &str,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.config.apply_remove(&format!("mcp.{name}.oauth_token"));
        Ok(())
    }

    /// Applies a `config/model` mutation to the workspace snapshot at
    /// `models.<model_type>`.
    pub fn config_apply_model(
        &self,
        workspace_id: &str,
        model_type: &str,
        model: &Value,
    ) -> Result<(), RegistryError> {
        self.config_apply_model_at(workspace_id, None, model_type, model)
    }

    /// [`Registry::config_apply_model`] for the `config/model` route:
    /// with `scope` set, `models.<type>` and the `recent_models.<type>`
    /// list are written together in one config write (Go
    /// `UpdatePreferredModel` → `updatePreferredModelFields`,
    /// `store.go:568`, which deliberately skips the reload). No reload
    /// here either: the snapshot already carries the chosen model.
    pub fn config_apply_model_at(
        &self,
        workspace_id: &str,
        scope: Option<i64>,
        model_type: &str,
        model: &Value,
    ) -> Result<(), RegistryError> {
        let (chosen, recent) = {
            let mut inner = self.lock();
            let ws = inner
                .workspaces
                .get_mut(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            ws.pinned_models
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(model_type.to_string(), model.clone());
            ws.config.apply_model(model_type, model);
            (
                ws.config
                    .get_path(&format!("models.{model_type}"))
                    .cloned(),
                ws.config
                    .get_path(&format!("recent_models.{model_type}"))
                    .cloned(),
            )
        };
        if let Some(scope) = scope {
            let model_key = format!("models.{model_type}");
            let recent_key = format!("recent_models.{model_type}");
            let mut ops: Vec<ConfigOp<'_>> = Vec::new();
            if let Some(value) = chosen {
                ops.push(ConfigOp::Set(&model_key, value));
            }
            if let Some(value) = recent {
                ops.push(ConfigOp::Set(&recent_key, value));
            }
            if !ops.is_empty() {
                self.config_write(workspace_id, scope, &ops)?;
            }
        }
        Ok(())
    }

    /// Lists the workspace's repository-scoped disabled MCP
    /// servers (Go `MCPDisabledServers`), ordered by name.
    pub fn mcp_disabled_servers(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_mcp_disabled_servers()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Lists the workspace's repository-scoped enabled-override
    /// MCP servers (Go `MCPServersEnabled`), ordered by name.
    pub fn mcp_enabled_servers(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_mcp_enabled_servers()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Applies a repository-scoped MCP override to the workspace
    /// DB (Go `session.SetMCPServerDisabled`): disabling inserts
    /// into the disabled set and drops any enabled override;
    /// enabling drops the disabled entry and records an enabled
    /// override unconditionally.
    pub fn set_mcp_server_disabled(
        &self,
        workspace_id: &str,
        name: &str,
        disabled: bool,
    ) -> Result<(), RegistryError> {
        self.with_db(workspace_id, |db| {
            if disabled {
                db.insert_mcp_disabled_server(name)
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
                db.delete_mcp_enabled_server(name)
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
            } else {
                db.delete_mcp_disabled_server(name)
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
                db.insert_mcp_enabled_server(name)
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
            }
            Ok(())
        })
    }

    /// Reports whether `name` has a repository-scoped MCP
    /// override (disabled or enabled), which takes precedence
    /// over the config entry (Go `session.HasMCPOverride`).
    pub fn has_mcp_override(&self, workspace_id: &str, name: &str) -> Result<bool, RegistryError> {
        let disabled = self.mcp_disabled_servers(workspace_id)?;
        if disabled.iter().any(|n| n == name) {
            return Ok(true);
        }
        let enabled = self.mcp_enabled_servers(workspace_id)?;
        Ok(enabled.iter().any(|n| n == name))
    }

    /// Returns the workspace's host context.
    pub fn host_context(&self, workspace_id: &str) -> Result<proto::HostContext, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.host_context.clone())
    }

    /// Replaces the workspace's host context.
    pub fn set_host_context(
        &self,
        workspace_id: &str,
        ctx: proto::HostContext,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.host_context = ctx;
        Ok(())
    }

    /// Mirrors one session's busy state into the probe set. Called
    /// by the workspace's run supervisor whenever its active or
    /// accepted counts change; a no-op for unknown workspaces.
    pub fn set_session_busy(&self, workspace_id: &str, session_id: &str, busy: bool) {
        let mut set = self.session_busy.lock().expect("busy probe mutex poisoned");
        if busy {
            set.insert((workspace_id.to_string(), session_id.to_string()));
        } else {
            set.remove(&(workspace_id.to_string(), session_id.to_string()));
        }
    }

    /// Reports whether the busy probe marks the session busy
    /// (active or accepted run), mirroring `IsSessionBusy`.
    pub fn is_session_busy(&self, workspace_id: &str, session_id: &str) -> bool {
        self.session_busy
            .lock()
            .expect("busy probe mutex poisoned")
            .contains(&(workspace_id.to_string(), session_id.to_string()))
    }

    /// Registers a cancel hook fired when the workspace is torn
    /// down (its `run_cancels` list). Used to cancel a workspace's
    /// runs on shutdown.
    pub fn register_run_cancel(
        &self,
        workspace_id: &str,
        hook: Box<dyn FnOnce() + Send>,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.run_cancels.push(hook);
        Ok(())
    }

    /// Registers a claim-ended hook fired when a departed client's
    /// viewed session becomes unwatched while this workspace
    /// survives (Go `cancelUnwatchedRun`): the server wires the
    /// workspace supervisor's session cancel here so a run nobody
    /// views does not wait headless on permission/question prompts
    /// only viewers can answer. Hooks are invoked after the registry
    /// lock is dropped.
    pub fn register_claim_ended_hook(
        &self,
        workspace_id: &str,
        hook: ClaimEndedHook,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.claim_ended_hooks.push(hook);
        Ok(())
    }

    /// Decides the claim-ended hooks for a just-forgotten claim whose
    /// client was viewing `viewing`: fires only when no remaining
    /// client views that session (a client inside its detach grace
    /// still counts as a viewer, Go parity). Caller holds the lock;
    /// the returned hooks are invoked after it is dropped.
    fn unwatched_claim_hooks(ws: &Workspace, viewing: &str) -> Vec<(ClaimEndedHook, String)> {
        if viewing.is_empty() || ws.clients.values().any(|c| c.current_session_id == viewing) {
            return Vec::new();
        }
        ws.claim_ended_hooks
            .iter()
            .map(|hook| (hook.clone(), viewing.to_string()))
            .collect()
    }

    /// Fires collected claim-ended hooks (never under the registry
    /// lock: a hook cancels a supervisor session, which mirrors busy
    /// state back through the registry's leaf probe lock).
    fn fire_claim_ended_hooks(hooks: Vec<(ClaimEndedHook, String)>) {
        for (hook, session_id) in hooks {
            hook(session_id);
        }
    }

    /// Computes `is_busy`/`attached_clients` for a session read, as
    /// in Go: busy comes from the supervisor's probe set (active or
    /// accepted run) and attached counts live-stream viewers.
    /// Returns (is_busy, attached_clients).
    pub fn session_flags(&self, workspace_id: &str, session_id: &str) -> (bool, i64) {
        let busy = self.is_session_busy(workspace_id, session_id);
        let inner = self.lock();
        match inner.workspaces.get(workspace_id) {
            Some(ws) => (busy, ws.attached_clients_for_session(session_id)),
            None => (false, 0),
        }
    }

    /// Retires `client_id`: releases every claim it holds across all
    /// workspaces and refuses later creates from it. Workspaces left
    /// with no clients are removed. Idempotent.
    pub fn retire_client(&self, client_id: &str) -> Result<(), RegistryError> {
        validate_client_id(client_id)?;
        let mut removed: Vec<Workspace> = Vec::new();
        let mut claim_ended: Vec<(ClaimEndedHook, String)> = Vec::new();
        let mut action = IdleAction::None;
        {
            let mut inner = self.lock();
            inner.retired.insert(client_id.to_string(), ());
            let auto_close = inner.auto_close;
            let ids: Vec<String> = inner.workspaces.keys().cloned().collect();
            for id in ids {
                let mut drop_ws = false;
                if let Some(ws) = inner.workspaces.get_mut(&id) {
                    let viewing = ws
                        .clients
                        .get(client_id)
                        .map(|entry| entry.current_session_id.clone())
                        .unwrap_or_default();
                    // Forgetting the entry also invalidates any armed
                    // hold timer for it (expiry finds no claim).
                    ws.forget_client(client_id);
                    drop_ws = auto_close && ws.clients.is_empty();
                    // Go `RetireClient`: with auto-close on, a
                    // surviving workspace cancels the retired
                    // client's unwatched run; with it off, headless
                    // work carries on untouched.
                    if auto_close && !drop_ws {
                        claim_ended.extend(Self::unwatched_claim_hooks(ws, &viewing));
                    }
                }
                if drop_ws && let Some(ws) = inner.workspaces.remove(&id) {
                    let key = ws.resolved_path.clone();
                    if inner.path_index.get(&key).map(|v| v.as_str()) == Some(id.as_str()) {
                        inner.path_index.remove(&key);
                    }
                    removed.push(ws);
                }
            }
            if !removed.is_empty() {
                action = Self::schedule_idle_locked(&mut inner, self.has_shutdown_fn());
            }
        }
        Self::fire_claim_ended_hooks(claim_ended);
        for mut ws in removed {
            ws.shutdown();
        }
        self.apply_idle_action(action);
        Ok(())
    }

    // --- Skills -----------------------------------------------------------

    /// The workspace view with its current config snapshot applied
    /// (the same value `GET .../workspaces/{id}` returns).
    pub fn workspace_view(&self, workspace_id: &str) -> Result<proto::Workspace, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let mut view = ws.proto.clone();
        view.config = Some(ws.config.as_value().clone());
        Ok(view)
    }

    /// The workspace's current skill discovery snapshot (Go's
    /// per-workspace `skills.Manager`). Unknown workspaces 404.
    pub fn skills_snapshot(
        &self,
        workspace_id: &str,
    ) -> Result<crate::skills::Discovery, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.skills.clone())
    }

    /// Re-discovers the workspace's skills from its current config
    /// snapshot and returns the states now in effect, so the caller can
    /// publish a `skills_event`.
    pub fn refresh_skills(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<proto::SkillState>, RegistryError> {
        // Discovery walks the filesystem, so it must not hold the
        // registry lock: snapshot the inputs, walk, then store (the
        // workspace may have been deleted in between — that is the same
        // race Go's reload has with workspace teardown).
        let (config, resolved_path) = {
            let inner = self.lock();
            let ws = inner
                .workspaces
                .get(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            (ws.config.as_value().clone(), ws.resolved_path.clone())
        };
        let discovery = discover_workspace_skills(&config, &resolved_path);
        let states = discovery.proto_states();
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.proto.skills = states.clone();
        ws.skills = discovery;
        Ok(states)
    }

    /// Skill names disabled for the workspace's repository (Go
    /// `Backend.SkillsDisabled`, a repository-scoped DB override).
    pub fn skills_disabled(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_skills_disabled()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Skill names with a repository-scoped enabled override (Go
    /// `Backend.SkillsEnabled`).
    pub fn skills_enabled(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_skills_enabled()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Toggles a repository-scoped skill override (Go
    /// `Backend.SetSkillDisabled`): disabling records a disabled row,
    /// enabling removes it and — when the config disables the skill —
    /// records an enabled override so the choice survives restarts.
    /// Discovery itself only consults `options.disabled_skills`, as in
    /// Go; the overrides are frontend toggle state.
    pub fn set_skill_disabled(
        &self,
        workspace_id: &str,
        name: &str,
        disabled: bool,
    ) -> Result<(), RegistryError> {
        let config_disabled = {
            let inner = self.lock();
            let ws = inner
                .workspaces
                .get(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            skill_config_disabled(ws.config.as_value(), name)
        };
        self.with_db(workspace_id, |db| {
            db.set_skill_disabled_row(name, disabled)
                .map_err(|e| RegistryError::Db(e.to_string()))?;
            db.set_skill_enabled_row(name, !disabled && config_disabled)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Toggles a skill's `options.disabled_skills` entry (Go
    /// `Backend.SetSkillConfigDisabled`), re-discovers the workspace's
    /// skills, and returns the resulting states for a `skills_event`.
    pub fn set_skill_config_disabled(
        &self,
        workspace_id: &str,
        name: &str,
        disabled: bool,
    ) -> Result<Vec<proto::SkillState>, RegistryError> {
        self.update_config_list(workspace_id, "options.disabled_skills", name, disabled)?;
        // Go `SetSkillDisabledConfig(ScopeGlobal, …)` persists the list to the
        // global config file and reloads (`internal/config/skills.go:25`), so
        // a later reload of the workspace snapshot keeps it. Without this the
        // toggle lived only in memory and the next `config/set` — which
        // reloads from disk — silently dropped it; the differential caught
        // that as `options.disabled_skills` going missing.
        let list = self
            .lock()
            .workspaces
            .get(workspace_id)
            .map(|ws| {
                ws.config
                    .as_value()
                    .get("options")
                    .and_then(|options| options.get("disabled_skills"))
                    .cloned()
                    .unwrap_or_else(|| Value::Array(Vec::new()))
            })
            .ok_or(RegistryError::NotFound)?;
        self.config_persist(
            workspace_id,
            crate::config_sync::SCOPE_GLOBAL,
            &[ConfigOp::Set("options.disabled_skills", list)],
        )?;
        self.refresh_skills(workspace_id)
    }

    /// Applies `options.tui.compact_mode` (Go `SetCompactMode`, which
    /// writes exactly this key and persists it).
    pub fn set_compact_mode(
        &self,
        workspace_id: &str,
        scope: i64,
        enabled: bool,
    ) -> Result<(), RegistryError> {
        {
            let mut inner = self.lock();
            let ws = inner
                .workspaces
                .get_mut(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            ws.config
                .apply_set("options.tui.compact_mode", Value::Bool(enabled));
        }
        // Go `SetCompactMode` persists the value at the request's scope
        // (`internal/config/store.go:592`) and reloads; the supervisor had
        // been keeping it in memory only, which the next reload discarded.
        self.config_persist(
            workspace_id,
            scope,
            &[ConfigOp::Set("options.tui.compact_mode", Value::Bool(enabled))],
        )
    }

    /// Adds `name` to or removes it from the string list at `key` in
    /// the workspace snapshot, preserving the rest of the list.
    fn update_config_list(
        &self,
        workspace_id: &str,
        key: &str,
        name: &str,
        present: bool,
    ) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let mut list: Vec<String> = ws
            .config
            .as_value()
            .get("options")
            .and_then(|options| {
                options.get(key.rsplit('.').next().unwrap_or_default())
            })
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        list.retain(|entry| entry != name);
        if present {
            list.push(name.to_string());
        }
        // Go sorts the list before writing it (`slices.Sort`), so the wire
        // order does not depend on the order the toggles happened.
        list.sort();
        let value = Value::Array(list.into_iter().map(Value::String).collect());
        ws.config.apply_set(key, value);
        Ok(())
    }

    // --- Sessions, directories, and file tracking -------------------------

    /// The directory a session operates in (Go `SessionDir`): the
    /// session row's `directory` when set, else the workspace path.
    pub fn session_dir(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<PathBuf, RegistryError> {
        let workspace_dir = self.workspace_path(workspace_id)?;
        let session = self.with_db(workspace_id, |db| {
            db.get_session(session_id)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })?;
        Ok(match session.and_then(|s| s.directory) {
            Some(dir) if !dir.trim().is_empty() => PathBuf::from(dir),
            _ => workspace_dir,
        })
    }

    /// Queues a directory move for a busy session, newest wins (Go
    /// `App.queuePendingMove`). The move is applied by
    /// [`Registry::take_pending_move`]'s caller when the turn ends.
    pub fn queue_pending_move(&self, workspace_id: &str, session_id: &str, dir: &str) {
        if session_id.is_empty() || dir.is_empty() {
            return;
        }
        if let Ok(mut moves) = self.pending_moves.lock() {
            moves.insert(
                (workspace_id.to_string(), session_id.to_string()),
                dir.to_string(),
            );
        }
    }

    /// Removes and returns a queued directory move (Go
    /// `App.takePendingMove`).
    pub fn take_pending_move(&self, workspace_id: &str, session_id: &str) -> Option<String> {
        self.pending_moves
            .lock()
            .ok()?
            .remove(&(workspace_id.to_string(), session_id.to_string()))
    }

    /// Whether a directory move is queued for the session (Go
    /// `App.peekPendingMove`).
    pub fn has_pending_move(&self, workspace_id: &str, session_id: &str) -> bool {
        match self.pending_moves.lock() {
            Ok(moves) => moves.contains_key(&(workspace_id.to_string(), session_id.to_string())),
            Err(_) => false,
        }
    }

    /// Moves one session to another directory (Go
    /// `Backend.SetSessionDirectory` / `App.SetSessionDirectory`): an
    /// empty directory moves it back to the workspace base, a move that
    /// changes the location records a hidden user message so the model
    /// learns about it, and the updated row is returned.
    pub fn set_session_directory(
        &self,
        workspace_id: &str,
        session_id: &str,
        directory: &str,
    ) -> Result<db::Session, RegistryError> {
        let workspace_dir = self.workspace_path(workspace_id)?;
        let target = if directory.trim().is_empty() {
            workspace_dir.clone()
        } else {
            absolutize_path(Path::new(directory))
        };
        let current = self.session_dir(workspace_id, session_id)?;
        // Go's `SetSessionDirectory` returns early when the target *is*
        // the current directory, and queues the move when the session is
        // busy (a live turn's tool base must not move underneath it).
        if crate::git::clean_dir(&current.display().to_string())
            == crate::git::clean_dir(&target.display().to_string())
        {
            return self.with_db(workspace_id, |db| {
                db.get_session(session_id)
                    .map_err(|e| RegistryError::Db(e.to_string()))?
                    .ok_or(RegistryError::SessionNotFound)
            });
        }
        if self.is_session_busy(workspace_id, session_id) {
            self.queue_pending_move(
                workspace_id,
                session_id,
                &target.display().to_string(),
            );
            return self.with_db(workspace_id, |db| {
                db.get_session(session_id)
                    .map_err(|e| RegistryError::Db(e.to_string()))?
                    .ok_or(RegistryError::SessionNotFound)
            });
        }
        let stored = if target == workspace_dir {
            None
        } else {
            Some(target.display().to_string())
        };
        let session = self.with_db(workspace_id, |db| {
            db.set_session_directory(session_id, stored.as_deref())
                .map_err(|e| RegistryError::Db(e.to_string()))
        })?;
        if current != target && stored.is_some() {
            self.record_directory_switch(workspace_id, session_id, &target);
        }
        Ok(session)
    }

    /// Writes the hidden `system_reminder` message Go's
    /// `recordDirectorySwitch` appends on a real location change.
    fn record_directory_switch(&self, workspace_id: &str, session_id: &str, dir: &Path) {
        let text = format!(
            "<system_reminder>The session working directory changed to {}. File and shell tools now operate there; use paths relative to this directory.</system_reminder>",
            dir.display()
        );
        let parts = serde_json::json!([{ "type": "text", "text": text, "hidden": true }]);
        let params = db::CreateMessageParams {
            id: new_uuid(),
            session_id: session_id.to_string(),
            role: "user".to_string(),
            parts: parts.to_string(),
            model: None,
            model_name: None,
            provider: None,
            is_summary_message: 0,
        };
        // Best effort, like Go: a failure logs and the move stands.
        let _ = self.with_db(workspace_id, |db| {
            db.create_message(&params)
                .map_err(|e| RegistryError::Db(e.to_string()))
        });
    }

    /// A session's user-role messages, newest first (Go
    /// `Backend.ListUserMessages`).
    pub fn list_user_messages(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<db::Message>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_user_messages(session_id)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Every top-level session's user-role messages, newest first (Go
    /// `Backend.ListAllUserMessages`).
    pub fn list_all_user_messages(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<db::Message>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_all_user_messages()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Records a file read for a session, stored relative to the
    /// session's directory (Go `filetracker.RecordRead`).
    pub fn file_tracker_record_read(
        &self,
        workspace_id: &str,
        session_id: &str,
        path: &str,
    ) -> Result<(), RegistryError> {
        let dir = self.session_dir(workspace_id, session_id)?;
        let relative = relative_to(&dir, Path::new(path));
        self.with_db(workspace_id, |db| {
            db.record_file_read(session_id, &relative)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Records a read against an explicit base directory, used by the
    /// tool dispatcher (which already resolved the session's directory
    /// for the tool call) so a read never re-reads the session row.
    pub fn file_tracker_record_read_from(
        &self,
        workspace_id: &str,
        session_id: &str,
        base_dir: &Path,
        path: &str,
    ) -> Result<(), RegistryError> {
        let relative = relative_to(base_dir, Path::new(path));
        self.with_db(workspace_id, |db| {
            db.record_file_read(session_id, &relative)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// The files read in a session, absolute and newest first (Go
    /// `filetracker.ListReadFiles`).
    pub fn file_tracker_read_files(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<String>, RegistryError> {
        let dir = self.session_dir(workspace_id, session_id)?;
        let rows = self.with_db(workspace_id, |db| {
            db.list_session_read_files(session_id)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })?;
        Ok(rows
            .into_iter()
            .map(|(path, _)| join_to_dir(&dir, &path))
            .collect())
    }

    /// When `path` was last read in a session, as the RFC3339 string
    /// Go's `time.Time` marshals to (zero time when never read) — Go
    /// `filetracker.LastReadTime`.
    pub fn file_tracker_last_read(
        &self,
        workspace_id: &str,
        session_id: &str,
        path: &str,
    ) -> Result<String, RegistryError> {
        let dir = self.session_dir(workspace_id, session_id)?;
        let relative = relative_to(&dir, Path::new(path));
        let read_at = self.with_db(workspace_id, |db| {
            db.file_read_at(session_id, &relative)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })?;
        Ok(rfc3339_utc(read_at.unwrap_or(0)))
    }

    // --- Git --------------------------------------------------------------

    /// The current branch of `dir` (or of the workspace base when `dir`
    /// is empty), empty outside a repository or on a detached HEAD —
    /// Go `Backend.GitBranch`. Read from the filesystem, not by running
    /// Git, as in Go.
    pub fn git_branch(&self, workspace_id: &str, dir: &str) -> Result<String, RegistryError> {
        let base = if dir.trim().is_empty() {
            self.workspace_path(workspace_id)?
        } else {
            PathBuf::from(dir)
        };
        Ok(crate::git::current_branch(&base.display().to_string()))
    }

    // --- Project lifecycle ------------------------------------------------

    /// Whether the workspace's project still needs initialization (Go
    /// `config.ProjectNeedsInitialization`): no `init` flag in the data
    /// directory, no context file at the workspace root, and at least
    /// one non-ignored entry to document.
    pub fn project_needs_initialization(
        &self,
        workspace_id: &str,
    ) -> Result<bool, RegistryError> {
        let (data_dir, workspace_dir) = self.project_dirs(workspace_id)?;
        if data_dir.join(PROJECT_INIT_FLAG).exists() {
            return Ok(false);
        }
        if context_file_exists(&workspace_dir) {
            return Ok(false);
        }
        // Go returns true here: with a flag absent, no context file, and
        // at least one non-ignored entry there is something to document.
        // Rust had the emptiness test inverted, so it asked for
        // onboarding exactly on the empty projects Go skips — the
        // Go/Rust differential read `true` on one side and `false` on
        // the other.
        Ok(dir_has_visible_entries(&workspace_dir))
    }

    /// Creates the `init` flag in the workspace's data directory (Go
    /// `config.MarkProjectInitialized`).
    pub fn mark_project_initialized(&self, workspace_id: &str) -> Result<(), RegistryError> {
        let (data_dir, _) = self.project_dirs(workspace_id)?;
        std::fs::create_dir_all(&data_dir).map_err(|e| {
            RegistryError::Io(format!(
                "failed to create init flag file: {} ({e})",
                data_dir.join(PROJECT_INIT_FLAG).display()
            ))
        })?;
        let flag = data_dir.join(PROJECT_INIT_FLAG);
        std::fs::File::create(&flag).map_err(|e| {
            RegistryError::Io(format!(
                "failed to create init flag file: {} ({e})",
                flag.display()
            ))
        })?;
        Ok(())
    }

    /// The rendered project-initialization prompt (Go
    /// `agent.InitializePrompt`): a configured override file when one is
    /// set, else the built-in `initialize` prompt with `initialize_as`
    /// substituted.
    pub fn initialize_prompt(&self, workspace_id: &str) -> Result<String, RegistryError> {
        let (override_path, prompts, initialize_as) = {
            let inner = self.lock();
            let ws = inner
                .workspaces
                .get(workspace_id)
                .ok_or(RegistryError::NotFound)?;
            let override_path = ws
                .proto
                .prompts
                .get("initialize")
                .filter(|path| !path.trim().is_empty())
                .cloned();
            let prompts = ws
                .config
                .as_value()
                .get("options")
                .and_then(|options| options.get("prompts"))
                .cloned();
            (override_path, prompts, initialize_as(ws.config.as_value()))
        };
        let working_dir = self.workspace_path(workspace_id)?;
        let path = prompt_file_path(
            override_path.as_deref(),
            prompts.as_ref(),
            "initialize",
            &working_dir,
            process_home().as_deref(),
        );
        let template = match path {
            Some(path) => std::fs::read_to_string(&path).map_err(|e| {
                RegistryError::Io(format!(
                    "reading initialize prompt: {} ({e})",
                    path.display()
                ))
            })?,
            None => INITIALIZE_PROMPT.to_string(),
        };
        Ok(crate::prompt::render_initialize_prompt(&template, &initialize_as))
    }

    /// The workspace's data and working directories.
    fn project_dirs(&self, workspace_id: &str) -> Result<(PathBuf, PathBuf), RegistryError> {
        let data_dir = self.workspace_data_dir(workspace_id)?;
        let workspace_dir = self.workspace_path(workspace_id)?;
        Ok((data_dir, workspace_dir))
    }

    pub fn shutdown_all(&self) {
        let owned: Vec<Workspace> = {
            let mut inner = self.lock();
            inner.closing = true;
            Self::cancel_idle_locked(&mut inner);
            inner.path_index.clear();
            inner.workspaces.drain().map(|(_, ws)| ws).collect()
        };
        for mut ws in owned {
            ws.shutdown();
        }
    }

    /// Whether the server may shut down: no live workspaces and no
    /// creates in flight. Granting it latches closing so later
    /// creates are refused, mirroring Go's `ShutdownIfIdle`.
    pub fn shutdown_if_idle(&self) -> bool {
        let mut inner = self.lock();
        if !inner.idle_shutdown {
            eprintln!("Refusing shutdown request: the server was started explicitly");
            return false;
        }
        if !inner.workspaces.is_empty() || inner.pending > 0 {
            eprintln!(
                "Refusing shutdown request: server is not idle workspaces={} pending_creates={}",
                inner.workspaces.len(),
                inner.pending
            );
            return false;
        }
        Self::cancel_idle_locked(&mut inner);
        inner.closing = true;
        true
    }

    /// Whether idle shutdown is enabled (false on an explicitly
    /// started server).
    pub fn idle_shutdown_enabled(&self) -> bool {
        self.lock().idle_shutdown
    }

    /// Whether shutdown has been committed.
    pub fn closing(&self) -> bool {
        self.lock().closing
    }

    /// Latches closing without tearing anything down.
    pub fn latch_closing(&self) {
        self.lock().closing = true;
    }

    /// Number of live workspaces.
    pub fn len(&self) -> usize {
        self.lock().workspaces.len()
    }

    /// Whether no workspace is hosted.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Server-level data directory carried by the registry. Not
    /// used to open workspace DBs (those resolve per workspace).
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }
}

/// Validates a client id the way Go's `validateClientID` does: it
/// must be a parseable UUID. Returns the trimmed id.
pub fn validate_client_id(id: &str) -> Result<String, RegistryError> {
    let trimmed = id.trim();
    if trimmed.is_empty() || !looks_like_uuid(trimmed) {
        return Err(RegistryError::InvalidClientId);
    }
    Ok(trimmed.to_string())
}

/// Reports whether `s` has UUID shape: 8-4-4-4-12 hex digits with
/// dashes, optionally braced or URN-prefixed as Go's `uuid.Parse`
/// accepts.
fn looks_like_uuid(s: &str) -> bool {
    let text = s
        .strip_prefix("urn:uuid:")
        .map(|r| r.to_lowercase())
        .unwrap_or_else(|| s.trim_matches(['{', '}']).to_string());
    let text = text.to_ascii_lowercase();
    let parts: Vec<&str> = text.split('-').collect();
    let expected = [8usize, 4, 4, 4, 12];
    if parts.len() != expected.len() {
        return false;
    }
    parts
        .iter()
        .zip(expected.iter())
        .all(|(part, len)| part.len() == *len && part.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Mints an RFC 4122 version-4 UUID from OS randomness.
pub fn new_uuid() -> String {
    let mut bytes = [0u8; 16];
    fill_random(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format_uuid(&bytes)
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

fn fill_random(buf: &mut [u8]) {
    use std::io::Read;
    if let Ok(mut f) = std::fs::File::open("/dev/urandom")
        && f.read_exact(buf).is_ok()
    {
        return;
    }
    // Fallback: time + pid mixing. Only reached where /dev/urandom is
    // unavailable; uniqueness is best-effort there.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut seed = now ^ (std::process::id() as u64) << 32;
    for b in buf.iter_mut() {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (seed >> 56) as u8;
    }
}

/// Resolves a workspace path to its dedup key: absolute, with
/// symlinks evaluated when the path exists (Go's `resolveWorkspaceKey`).
pub fn resolve_key(path: &str) -> String {
    let abs = if Path::new(path).is_absolute() {
        PathBuf::from(path)
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    match std::fs::canonicalize(&abs) {
        Ok(resolved) => resolved.display().to_string(),
        Err(_) => clean_lexically(&abs).display().to_string(),
    }
}

pub(crate) fn clean_lexically(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(Path::new("/")),
            Component::CurDir => {}
            Component::ParentDir => {
                if out.as_os_str() != "/" && !out.as_os_str().is_empty() {
                    out.pop();
                }
            }
            Component::Normal(c) => out.push(c),
        }
    }
    out
}

/// Mirrors Go's `filepathext.SmartJoin`: an absolute second path
/// wins as-is; a relative one is joined onto the first. The result
/// is lexically cleaned, as Go's `filepath.Clean(SmartJoin(...))`.
pub(crate) fn smart_join(one: &Path, two: &str) -> PathBuf {
    let two_path = Path::new(two);
    if two_path.is_absolute() {
        clean_lexically(two_path)
    } else {
        clean_lexically(&one.join(two_path))
    }
}

/// Resolves a workspace's DB directory the way Go does
/// (`config.Init(args.Path, args.DataDir)` then
/// `Clean(SmartJoin(workingDir, dataDir))`): the client snapshot's
/// `options.data_directory` when present (the Go client sends it
/// already resolved absolute), else `SmartJoin(path, args.data_dir)`
/// when the client passed one, else `<path>/.crush`. `key` is the
/// resolved absolute workspace path used as the join base.
/// Go `config.InitFlagFilename`: the marker file that records a
/// workspace project as initialized.
const PROJECT_INIT_FLAG: &str = "init";

/// The built-in `initialize` prompt (Go
/// `internal/agent/templates/initialize.md.tpl`, embedded in the Go
/// binary the same way).
/// Go `filepathext.SmartJoin(working_dir, prompt.ExpandPath(configured))`,
/// the pair every prompt file is opened through. Pure but for the environment
/// lookup the caller resolves: `home` and the expansion of a leading `$` are
/// injected, so the function itself reads no process state.
fn resolve_prompt_file(configured: &str, working_dir: &Path, home: Option<&Path>) -> PathBuf {
    let expanded = match home {
        Some(home) => expand_home(configured, home),
        None => configured.to_string(),
    };
    // Go only resolves a leading `$` (`prompt.ExpandPath`); anything else is
    // left alone, so a `$` later in the path stays literal on both sides.
    let expanded = if expanded.starts_with('$') {
        crate::provider::expand_env(&expanded)
    } else {
        expanded
    };
    // Go's `SmartJoin` returns an absolute path untouched and cleans a joined
    // one (`filepath.Join` collapses `.`/`..`), which also decides the path an
    // error message names.
    let path = Path::new(&expanded);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        clean_lexically(&working_dir.join(path))
    }
}

/// The file a configured prompt is read from, or `None` for the built-in.
///
/// Go's `promptPath` (`internal/agent/prompts.go:65-74`) treats the two sources
/// differently, and the difference is observable: a `--prompt`/workspace
/// override is returned **verbatim** (the flag is documented to carry absolute
/// paths, so nothing is expanded or joined), while a config `options.prompts`
/// entry goes through `SmartJoin(store.WorkingDir(), ExpandPath(path))`.
fn prompt_file_path(
    override_path: Option<&str>,
    // The config's `options.prompts` object.
    prompts: Option<&Value>,
    name: &str,
    working_dir: &Path,
    home: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(path) = override_path.filter(|path| !path.trim().is_empty()) {
        return Some(PathBuf::from(path));
    }
    let configured = prompts
        .and_then(|prompts| prompts.get(name))
        .and_then(Value::as_str)
        .filter(|path| !path.trim().is_empty())?;
    Some(resolve_prompt_file(configured, working_dir, home))
}

/// The process home directory Go's `home.Long` expands `~` with, when set.
fn process_home() -> Option<PathBuf> {
    std::env::var("HOME")
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Go reads every configured prompt file while it builds the coordinator
/// *inside the workspace create* (`internal/backend/backend.go:560` →
/// `internal/app/app.go:297` `InitCoderAgent` → `internal/agent/coordinator.go:265`
/// `loadPromptTexts` → `internal/agent/prompts.go:79-94`), so an unreadable
/// prompt file fails the create rather than the request that later needs it.
/// `InitCoderAgent` only runs for a configured config (`app.go:292`), so an
/// unconfigured snapshot reads nothing.
///
/// Reads only: Go also constructs each templated prompt here, whose parse
/// failures are not reproduced (registered in the ledger).
fn validate_prompt_files(
    args: &proto::Workspace,
    config: &Value,
    working_dir: &Path,
    home: Option<&Path>,
) -> Result<(), RegistryError> {
    if !crate::config_enrich::is_configured(config) {
        return Ok(());
    }
    let prompts = config
        .get("options")
        .and_then(|options| options.get("prompts"));
    for &name in crate::config_file::PROMPT_NAMES {
        let Some(path) = prompt_file_path(
            args.prompts.get(name).map(String::as_str),
            prompts,
            name,
            working_dir,
            home,
        ) else {
            continue;
        };
        if let Err(e) = std::fs::read(&path) {
            return Err(RegistryError::Io(format!(
                "failed to create app workspace: failed to initialize coder agent: \
                 reading {name} prompt: {} ({e})",
                path.display()
            )));
        }
    }
    Ok(())
}

/// Go `home.Long` (`internal/home/home.go:71`): `~` alone is the home
/// directory, `~/…` is rewritten to it, and `~user/…` is left untouched.
fn expand_home(path: &str, home: &Path) -> String {
    if home.as_os_str().is_empty() || !path.starts_with('~') {
        return path.to_string();
    }
    let Some(rest) = path.strip_prefix('~') else {
        return path.to_string();
    };
    if rest.is_empty() {
        return home.display().to_string();
    }
    let separator = rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\'));
    if !separator {
        return path.to_string();
    }
    format!("{}{}", home.display(), rest)
}

const INITIALIZE_PROMPT: &str =
    include_str!("../../internal/agent/templates/initialize.md.tpl");

/// Default value of `options.initialize_as`, matching Go exactly
/// (`internal/config/config.go:30` `defaultInitializeAs`, applied by
/// `load.go:819`): the context file the initialization prompt asks the model to
/// write. This is the fallback for a snapshot that carries no defaulted value;
/// the loader normalizes the field itself.
const DEFAULT_INITIALIZE_AS: &str = "AGENTS.md";

/// Go `config.defaultContextPaths`: the context files whose presence at
/// a workspace root means the project already documents itself. Only
/// the file name matters for the containment check, exactly as Go
/// compares base names.
const DEFAULT_CONTEXT_PATHS: &[&str] = &[
    ".github/copilot-instructions.md",
    ".cursorrules",
    ".cursor/rules/",
    "CLAUDE.md",
    "CLAUDE.local.md",
    "GEMINI.md",
    "gemini.md",
    "crush.md",
    "crush.local.md",
    "Crush.md",
    "Crush.local.md",
    "CRUSH.md",
    "CRUSH.local.md",
    "AGENTS.md",
    "agents.md",
    "Agents.md",
];

/// Directory names Go's file lister always ignores
/// (`fsext.fastIgnoreDirs`), so a repository containing only these is
/// still "empty" for the initialization probe.
const IGNORED_ENTRY_NAMES: &[&str] = &[
    ".git",
    ".svn",
    ".hg",
    ".bzr",
    ".vscode",
    ".idea",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".cache",
    ".tmp",
    ".Trash",
    ".Spotlight-V100",
    ".fseventsd",
    ".crush",
    "OrbStack",
    ".local",
    ".share",
];

/// Whether `options.disabled_skills` contains `name` in the given config
/// snapshot (Go `Cfg.SkillConfigDisabled`).
fn skill_config_disabled(config: &Value, name: &str) -> bool {
    config
        .get("options")
        .and_then(|options| options.get("disabled_skills"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .any(|entry| entry == name)
        })
        .unwrap_or(false)
}

/// `options.initialize_as`, defaulting to [`DEFAULT_INITIALIZE_AS`].
fn initialize_as(config: &Value) -> String {
    config
        .get("options")
        .and_then(|options| options.get("initialize_as"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(DEFAULT_INITIALIZE_AS)
        .to_string()
}

/// Renders the built-in initialization prompt. Go renders it as a Go
/// template whose only data-dependent field is
/// `{{.Config.Options.InitializeAs}}`; any other template action a
/// custom override carries is emitted verbatim (documented residual,
/// consistent with the supervisor's other prompt sequences).
/// Whether any default context file exists at `dir` (Go
/// `contextPathsExist`): a case-insensitive comparison of the
/// directory's regular-file names against the base names of
/// [`DEFAULT_CONTEXT_PATHS`].
fn context_file_exists(dir: &Path) -> bool {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return false,
    };
    let mut names: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        names.push(entry.file_name().to_string_lossy().to_lowercase());
    }
    DEFAULT_CONTEXT_PATHS.iter().any(|path| {
        let base = path.rsplit('/').next().unwrap_or(path).to_lowercase();
        names.contains(&base)
    })
}

/// Whether `dir` has any entry that survives Go's default ignore rules
/// (Go `dirHasNoVisibleFiles`, without gitignore pattern matching — see
/// the module-level residual note).
fn dir_has_visible_entries(dir: &Path) -> bool {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return false,
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if IGNORED_ENTRY_NAMES.iter().any(|ignored| *ignored == name) {
            continue;
        }
        return true;
    }
    false
}

/// Discovers a workspace's skills from its effective config snapshot
/// (Go `skills.DiscoverFromConfig` fed by `backend.skillsDiscoveryConfig`):
/// `options.skills_paths` and `options.disabled_skills`, anchored at the
/// workspace directory.
fn discover_workspace_skills(config: &Value, working_dir: &str) -> crate::skills::Discovery {
    let options = config.get("options");
    let string_list = |key: &str| -> Vec<String> {
        options
            .and_then(|options| options.get(key))
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .filter(|entry| !entry.trim().is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    let cfg = crate::skills::DiscoveryConfig {
        skills_paths: string_list("skills_paths"),
        disabled_skills: string_list("disabled_skills"),
        working_dir: working_dir.to_string(),
        home_dir: home_dir(),
    };
    crate::skills::discover_from_config(&cfg)
}

/// `$HOME` for `~` expansion in configured paths (Go `home.Dir`). A
/// missing or empty variable leaves `~` unexpanded, matching Go's
/// fallback of using the path verbatim.
fn home_dir() -> Option<String> {
    std::env::var("HOME")
        .ok()
        .filter(|home| !home.trim().is_empty())
}

/// Lexically absolute path (Go `filepath.Abs` without symlink
/// resolution) against the process working directory.
fn absolutize_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        return path.to_path_buf();
    }
    match std::env::current_dir() {
        Ok(cwd) => cwd.join(path),
        Err(_) => path.to_path_buf(),
    }
}

/// Lexical `filepath.Rel(base, target)`, returning `target` verbatim
/// when the two do not share a root. Mirrors Go's filetracker
/// `relpath`, which warns and keeps the path on failure.
fn relative_to(base: &Path, target: &Path) -> String {
    let base = absolutize_path(base);
    let target = absolutize_path(target);
    match target.strip_prefix(&base) {
        Ok(rest) => {
            let text = rest.display().to_string();
            if text.is_empty() {
                ".".to_string()
            } else {
                text
            }
        }
        Err(_) => target.display().to_string(),
    }
}

/// Joins a stored relative read path back onto the session directory
/// (Go filetracker `ListReadFiles`), leaving absolute paths alone.
fn join_to_dir(dir: &Path, stored: &str) -> String {
    let path = Path::new(stored);
    if path.is_absolute() {
        return stored.to_string();
    }
    dir.join(path).display().to_string()
}

/// RFC3339 rendering of a unix timestamp in UTC, matching the shape of
/// Go's `time.Time` JSON (`ReadFileRead` timestamps are unix seconds).
/// A zero timestamp renders Go's zero time.
fn rfc3339_utc(secs: i64) -> String {
    if secs == 0 {
        return "0001-01-01T00:00:00Z".to_string();
    }
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (hour, minute, second) = (rem / 3_600, (rem % 3_600) / 60, rem % 60);
    // Howard Hinnant's civil_from_days: days since 1970-01-01 to a
    // proleptic Gregorian date.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096).div_euclid(365);
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2).div_euclid(153);
    let day = doy - (153 * mp + 2).div_euclid(5) + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn resolve_data_dir(args: &proto::Workspace, key: &str) -> PathBuf {
    let base = Path::new(key);
    let snapshot_dir = args
        .config
        .as_ref()
        .and_then(|cfg| cfg.get("options"))
        .and_then(|opts| opts.get("data_directory"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty());
    if let Some(dir) = snapshot_dir {
        return smart_join(base, dir);
    }
    if !args.data_dir.trim().is_empty() {
        return smart_join(base, &args.data_dir);
    }
    base.join(".crush")
}

/// Reports why a duplicate create may not join `existing`: channels
/// must match exactly, and prompts must match when the caller asked
/// for some. Mirrors Go's `joinMismatch`.
fn join_mismatch(
    existing: &proto::Workspace,
    args: &proto::Workspace,
) -> Result<(), RegistryError> {
    if existing.channels != args.channels {
        return Err(RegistryError::ChannelMismatch);
    }
    if !args.prompts.is_empty() && existing.prompts != args.prompts {
        return Err(RegistryError::PromptMismatch);
    }
    Ok(())
}

/// Logs (stderr) when a duplicate create's flags differ from the
/// existing workspace's: first wins, the incoming flags are ignored.
fn log_first_wins_mismatch(existing: &proto::Workspace, args: &proto::Workspace) {
    let differs = existing.permission_mode != args.permission_mode
        || existing.debug != args.debug
        || existing.data_dir != args.data_dir
        || existing.env != args.env
        || existing.channels != args.channels
        || existing.prompts != args.prompts;
    if differs {
        eprintln!(
            "Workspace flag mismatch on duplicate create; first wins workspace_id={} path={}",
            existing.id, existing.path
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_validation_matches_go_shape() {
        assert!(validate_client_id("550e8400-e29b-41d4-a716-446655440000").is_ok());
        assert!(validate_client_id("{550e8400-e29b-41d4-a716-446655440000}").is_ok());
        assert!(validate_client_id("nope").is_err());
        assert!(validate_client_id("").is_err());
        assert!(validate_client_id("550e8400e29b41d4a716446655440000").is_err());
    }

    #[test]
    fn resolve_key_absolutizes() {
        let key = resolve_key("relative/dir");
        assert!(Path::new(&key).is_absolute(), "key must be absolute: {key}");
        assert!(!key.contains(".."), "key must be clean: {key}");
    }

    #[test]
    fn resolve_data_dir_precedence_matches_go() {
        let base = "/proj";
        // Snapshot absolute wins over args.data_dir.
        let args = proto::Workspace {
            config: Some(serde_json::json!({"options": {"data_directory": "/abs/state"}})),
            data_dir: "custom".to_string(),
            ..Default::default()
        };
        assert_eq!(resolve_data_dir(&args, base), PathBuf::from("/abs/state"));
        // Snapshot relative joins onto the workspace path.
        let args = proto::Workspace {
            config: Some(serde_json::json!({"options": {"data_directory": "state"}})),
            data_dir: "custom".to_string(),
            ..Default::default()
        };
        assert_eq!(resolve_data_dir(&args, base), PathBuf::from("/proj/state"));
        // Empty snapshot value falls through to args.data_dir.
        let args = proto::Workspace {
            config: Some(serde_json::json!({"options": {"data_directory": ""}})),
            data_dir: "custom".to_string(),
            ..Default::default()
        };
        assert_eq!(resolve_data_dir(&args, base), PathBuf::from("/proj/custom"));
        // Absolute args.data_dir is used as-is (SmartJoin).
        let args = proto::Workspace {
            data_dir: "/elsewhere/data".to_string(),
            ..Default::default()
        };
        assert_eq!(
            resolve_data_dir(&args, base),
            PathBuf::from("/elsewhere/data")
        );
        // Neither: <path>/.crush.
        let args = proto::Workspace::default();
        assert_eq!(resolve_data_dir(&args, base), PathBuf::from("/proj/.crush"));
        // Non-string snapshot value is ignored.
        let args = proto::Workspace {
            config: Some(serde_json::json!({"options": {"data_directory": 42}})),
            ..Default::default()
        };
        assert_eq!(resolve_data_dir(&args, base), PathBuf::from("/proj/.crush"));
    }

    #[test]
    fn config_file_mode_create_loads_from_disk_snapshot_mode_unchanged() {
        // Step 1a cutover: with CRUSH_SUPERVISOR_CONFIG_FILE=1 (sent
        // in the create request env), workspace create loads
        // crush.json from disk and ignores any carried snapshot;
        // with the switch off (the default), the carried snapshot
        // stays the source of truth, unchanged.
        let _guard = crate::test_env::blocking_lock_path_env();
        let unique = format!(
            "crush-sup-cfgfile-decision-{}-{}",
            std::process::id(),
            new_uuid()
        );
        let root = std::env::temp_dir().join(&unique);
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).expect("project dir");
        std::fs::write(project.join("crush.json"), r#"{"marker":"from-disk"}"#)
            .expect("project crush.json");

        // Isolate global discovery from the developer's real config.
        let keys = [
            "HOME",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "CRUSH_GLOBAL_CONFIG",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_DATA_DIR",
            "CRUSH_SUPERVISOR_CONFIG_FILE",
        ];
        let saved: Vec<(&str, Option<String>)> =
            keys.iter().map(|k| (*k, std::env::var(k).ok())).collect();
        let set = |k: &str, v: &Path| unsafe { std::env::set_var(k, v) };
        set("HOME", &home);
        set("XDG_CONFIG_HOME", &root.join("xdg-config"));
        set("XDG_DATA_HOME", &root.join("xdg-data"));
        set("CRUSH_GLOBAL_CONFIG", &root.join("global-cfg"));
        set("CRUSH_GLOBAL_DATA", &root.join("global-data"));
        unsafe { std::env::remove_var("CRUSH_DATA_DIR") };
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_CONFIG_FILE") };

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());

        // Explicit =0 restores snapshot mode: carried snapshot wins.
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                config: Some(serde_json::json!({"marker": "from-snapshot"})),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                ..Default::default()
            })
            .expect("snapshot-mode create");
        assert_eq!(
            created.config.as_ref().and_then(|c| c.get("marker")),
            Some(&serde_json::json!("from-snapshot"))
        );
        registry
            .delete(&created.id, client_id)
            .expect("delete snapshot-mode workspace");

        // Switch on: disk wins, carried snapshot ignored.
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                config: Some(serde_json::json!({"marker": "from-snapshot"})),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=1".to_string()],
                ..Default::default()
            })
            .expect("file-mode create");
        assert_eq!(
            created.config.as_ref().and_then(|c| c.get("marker")),
            Some(&serde_json::json!("from-disk")),
            "file mode must load crush.json from disk: {:?}",
            created.config
        );
        assert_eq!(
            created
                .config
                .as_ref()
                .and_then(|c| c.get("options"))
                .and_then(|o| o.get("data_directory"))
                .and_then(Value::as_str),
            Some(project.join(".crush").display().to_string()).as_deref()
        );

        registry
            .delete(&created.id, client_id)
            .expect("delete file-mode workspace");

        // Step-1b cutover flip: no env entry at all now defaults to
        // file mode (disk wins over the carried snapshot).
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                config: Some(serde_json::json!({"marker": "from-snapshot"})),
                ..Default::default()
            })
            .expect("default file-mode create");
        assert_eq!(
            created.config.as_ref().and_then(|c| c.get("marker")),
            Some(&serde_json::json!("from-disk")),
            "default must be file mode after the flip: {:?}",
            created.config
        );
        registry
            .delete(&created.id, client_id)
            .expect("delete default-mode workspace");

        for (key, old) in saved {
            match old {
                Some(v) => unsafe { std::env::set_var(key, v) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    // The shared path-environment guard spans the whole test
    // (including every await) so the env mutations below stay in
    // effect for the test's full duration; the async-aware tokio
    // mutex keeps holding it across await points legal (no blocked
    // worker). It is crate-wide (`crate::test_env`) because `HOME`
    // and the `CRUSH_*` path keys are process state: a module-local
    // mutex let other modules' tests move them mid-run, which is how
    // this test failed intermittently in CI.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops() {
    // The environment is process state: every module's env-mutating
    // tests share one lock (see `crate::test_env`). A module-local mutex
    // only excluded the tests printed next to it.

        let _guard = crate::test_env::lock_path_env().await;
        let unique = format!("crush-sup-cfgwatch-{}-{}", std::process::id(), new_uuid());
        let root = std::env::temp_dir().join(&unique);
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).expect("project dir");
        let cfg = project.join("crush.json");
        std::fs::write(&cfg, r#"{"marker":"v1"}"#).expect("seed config");

        let keys = [
            "HOME",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "CRUSH_GLOBAL_CONFIG",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_DATA_DIR",
            "CRUSH_SUPERVISOR_CONFIG_FILE",
            "CRUSH_DISABLE_PROVIDER_AUTO_UPDATE",
        ];
        let saved: Vec<(&str, Option<String>)> =
            keys.iter().map(|k| (*k, std::env::var(k).ok())).collect();
        let set = |k: &str, v: &Path| unsafe { std::env::set_var(k, v) };
        set("HOME", &home);
        set("XDG_CONFIG_HOME", &root.join("xdg-config"));
        set("XDG_DATA_HOME", &root.join("xdg-data"));
        set("CRUSH_GLOBAL_CONFIG", &root.join("global-cfg"));
        set("CRUSH_GLOBAL_DATA", &root.join("global-data"));
        unsafe { std::env::remove_var("CRUSH_DATA_DIR") };
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_CONFIG_FILE") };
        // Offline-deterministic: embedded catalog, no sync fetch stall.
        unsafe { std::env::set_var("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1") };

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());
        registry.set_config_watch_interval(Duration::from_millis(10));
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=1".to_string()],
                ..Default::default()
            })
            .expect("file-mode create spawns watcher");
        let ws_id = created.id.clone();
        let finished = registry
            .config_watch_finished_flag(&ws_id)
            .expect("watch task running");

        let marker_of = |id: &str| -> Option<String> {
            registry
                .get(id)
                .ok()?
                .config?
                .get("marker")?
                .as_str()
                .map(str::to_string)
        };
        async fn wait_marker(registry: &Registry, ws_id: &str, want: &str) -> Option<String> {
            for _ in 0..2000 {
                if let Ok(ws) = registry.get(ws_id)
                    && let Some(config) = &ws.config
                    && config.get("marker").and_then(Value::as_str) == Some(want)
                {
                    return Some(want.to_string());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            None
        }
        assert_eq!(marker_of(&ws_id).as_deref(), Some("v1"));

        // Pin a model choice in this instance, then a valid edit must
        // hot-apply without losing the pin (Go reload overlay parity).
        registry
            .config_apply_model(
                &ws_id,
                "large",
                &serde_json::json!({"provider": "pinned", "model": "choice"}),
            )
            .expect("pin model");
        // Write atomically (stage + rename). `fs::write` truncates first, and a
        // watcher tick that samples the resulting 0-byte window legitimately
        // reloads an *empty* config: the loader skips empty files
        // (`config_file.rs`, matching Go `config/load.go`), so the reload
        // succeeds and installs `{}`. That is a real transient state, not a
        // last-good violation, and only an atomic write keeps it unobservable.
        fn write_atomic(path: &std::path::Path, body: &str) {
            let staged = path.with_extension("json.staged");
            std::fs::write(&staged, body).expect("stage config");
            std::fs::rename(&staged, path).expect("commit config");
        }
        write_atomic(&cfg, r#"{"marker":"v2"}"#);
        assert_eq!(
            wait_marker(&registry, &ws_id, "v2").await.as_deref(),
            Some("v2"),
            "valid edit hot-reloads"
        );
        let after = registry.get(&ws_id).expect("get after reload");
        assert_eq!(
            after
                .config
                .as_ref()
                .and_then(|c| c["models"]["large"]["model"].as_str()),
            Some("choice"),
            "pinned model survives reload: {:?}",
            after.config
        );

        // Invalid edit keeps the last-good config. The assertion is about
        // what a *failed* reload attempt does, so wait for the watcher to
        // observe the edit rather than sleeping and hoping it did: the
        // registry counts the ticks that saw a change.
        let attempts = registry
            .config_watch_attempts(&ws_id)
            .expect("watch attempts");
        let before = attempts.load(std::sync::atomic::Ordering::SeqCst);
        write_atomic(&cfg, "{broken");
        let mut observed = before;
        for _ in 0..2000 {
            observed = attempts.load(std::sync::atomic::Ordering::SeqCst);
            if observed > before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            observed > before,
            "the watcher never observed the broken edit ({} ticks)",
            observed
        );
        assert_eq!(
            marker_of(&ws_id).as_deref(),
            Some("v2"),
            "invalid edit keeps last-good"
        );

        // Teardown cancels the watch task (no leaked tasks).
        registry
            .delete(&ws_id, client_id)
            .expect("delete workspace");
        let mut stopped = false;
        for _ in 0..2000 {
            if finished.load(std::sync::atomic::Ordering::SeqCst) {
                stopped = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(stopped, "watch task must finish after teardown");
        // Let any in-flight blocking reload settle so the test runtime
        // drops cleanly (abort does not kill blocking work).
        tokio::time::sleep(Duration::from_millis(300)).await;

        for (key, old) in saved {
            match old {
                Some(v) => unsafe { std::env::set_var(key, v) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    // The shared path-environment guard spans the whole test
    // (including every await) so the env mutations below stay in
    // effect for the test's full duration; the async-aware tokio
    // mutex keeps holding it across await points legal (no blocked
    // worker). It is crate-wide (`crate::test_env`) because `HOME`
    // and the `CRUSH_*` path keys are process state: a module-local
    // mutex let other modules' tests move them mid-run, which is how
    // this test failed intermittently in CI.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_enrich_config_set_pin_survives_reload_ghost_falls_back() {
    // The environment is process state: every module's env-mutating
    // tests share one lock (see `crate::test_env`). A module-local mutex
    // only excluded the tests printed next to it.

        let _guard = crate::test_env::lock_path_env().await;
        let unique = format!("crush-sup-cfgpin-{}-{}", std::process::id(), new_uuid());
        let root = std::env::temp_dir().join(&unique);
        let project = root.join("project");
        let home = root.join("home");
        std::fs::create_dir_all(&project).expect("project dir");
        let cfg = project.join("crush.json");
        // `disable_provider_auto_update` in the fixture file itself
        // (not only the env flag) keeps enrichment offline even if
        // a parallel test stomps the process env before create.
        std::fs::write(
            &cfg,
            r#"{"marker":"v1","options":{"disable_provider_auto_update":true}}"#,
        )
        .expect("seed config");
        // Catalog cache fixture in the global-data dir.
        let global_data = root.join("global-data");
        std::fs::create_dir_all(&global_data).expect("global data dir");
        std::fs::write(
            global_data.join("providers.json"),
            r#"[{"name":"Test AI","id":"testai","api_key":"$TESTAI_API_KEY","api_endpoint":"http://127.0.0.1:9/v1","type":"responses","default_large_model_id":"test-large","default_small_model_id":"test-small","models":[{"id":"test-large","name":"Test Large","context_window":200000,"default_max_tokens":4096,"reasoning":{"thinking":"never"},"capabilities":{"vision":false,"audio":false}},{"id":"test-small","name":"Test Small","context_window":100000,"default_max_tokens":2048,"reasoning":{"thinking":"never"},"capabilities":{"vision":false,"audio":false}}]}]"#,
        )
        .expect("catalog cache fixture");

        let keys = [
            "HOME",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "CRUSH_GLOBAL_CONFIG",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_DATA_DIR",
            "CRUSH_SUPERVISOR_CONFIG_FILE",
            "CRUSH_DISABLE_PROVIDER_AUTO_UPDATE",
            "TESTAI_API_KEY",
            "CATWALK_URL",
            "HYPER_URL",
        ];
        let saved: Vec<(&str, Option<String>)> =
            keys.iter().map(|k| (*k, std::env::var(k).ok())).collect();
        let set = |k: &str, v: &Path| unsafe { std::env::set_var(k, v) };
        set("HOME", &home);
        set("XDG_CONFIG_HOME", &root.join("xdg-config"));
        set("XDG_DATA_HOME", &root.join("xdg-data"));
        set("CRUSH_GLOBAL_CONFIG", &root.join("global-cfg"));
        set("CRUSH_GLOBAL_DATA", &global_data);
        unsafe { std::env::remove_var("CRUSH_DATA_DIR") };
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_CONFIG_FILE") };
        unsafe { std::env::set_var("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1") };
        unsafe { std::env::set_var("TESTAI_API_KEY", "sekrit") };
        // Loopback discard endpoint: any catalog/hyper fetch that
        // somehow runs hits 127.0.0.1 only, never the network.
        unsafe { std::env::set_var("CATWALK_URL", "http://127.0.0.1:9") };
        unsafe { std::env::set_var("HYPER_URL", "http://127.0.0.1:9") };

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());
        registry.set_config_watch_interval(Duration::from_millis(10));
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=1".to_string()],
                ..Default::default()
            })
            .expect("file-mode create");
        let ws_id = created.id.clone();

        async fn wait_for<F: Fn(&Value) -> bool>(registry: &Registry, ws_id: &str, pred: F) {
            for _ in 0..2000 {
                if let Ok(ws) = registry.get(ws_id)
                    && let Some(config) = &ws.config
                    && pred(config)
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("condition not met within budget");
        }
        let large_model = |registry: &Registry| -> Option<String> {
            registry
                .get(&ws_id)
                .ok()?
                .config?
                .get("models")?
                .get("large")?
                .get("model")?
                .as_str()
                .map(str::to_string)
        };
        // White-box pin-map read: localizes a failure to pin
        // recording (`config_apply_set`) vs reload adoption (watcher).
        let pinned_model = |registry: &Registry, kind: &str| -> Option<String> {
            let inner = registry.lock();
            inner
                .workspaces
                .get(&ws_id)?
                .pinned_models
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(kind)?
                .get("model")?
                .as_str()
                .map(str::to_string)
        };

        // config/set choice pins like config_apply_model (Go
        // pinPreferredModelLocked): a reload must not clobber it.
        registry
            .config_apply_set(
                &ws_id,
                "models.large",
                serde_json::json!({"provider": "testai", "model": "test-small"}),
            )
            .expect("config/set pin");
        assert_eq!(
            pinned_model(&registry, "large").as_deref(),
            Some("test-small"),
            "config/set records the pin synchronously"
        );
        std::fs::write(
            &cfg,
            r#"{"marker":"v2","options":{"disable_provider_auto_update":true}}"#,
        )
        .expect("edit v2");
        wait_for(&registry, &ws_id, |c| {
            c.get("marker").and_then(Value::as_str) == Some("v2")
        })
        .await;
        assert_eq!(
            large_model(&registry).as_deref(),
            Some("test-small"),
            "config/set pin survives reload"
        );

        // A pinned model that no longer resolves falls back to the
        // resolved default — no ghost survives (Go copies overrides
        // into cfg.Models BEFORE resolveSelectedModels).
        registry
            .config_apply_set(
                &ws_id,
                "models.large",
                serde_json::json!({"provider": "testai", "model": "ghost"}),
            )
            .expect("config/set ghost pin");
        assert_eq!(
            pinned_model(&registry, "large").as_deref(),
            Some("ghost"),
            "config/set records the ghost pin synchronously"
        );
        std::fs::write(
            &cfg,
            r#"{"marker":"v3","options":{"disable_provider_auto_update":true}}"#,
        )
        .expect("edit v3");
        wait_for(&registry, &ws_id, |c| {
            c.get("marker").and_then(Value::as_str) == Some("v3")
        })
        .await;
        assert_eq!(
            large_model(&registry).as_deref(),
            Some("test-large"),
            "ghost pin falls back to resolved default"
        );

        registry
            .delete(&ws_id, client_id)
            .expect("delete workspace");
        tokio::time::sleep(Duration::from_millis(300)).await;
        for (key, old) in saved {
            match old {
                Some(v) => unsafe { std::env::set_var(key, v) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn to_proto_strips_creator_env_but_keeps_internal_copy() {
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-envstrip-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create temp workspace");
        let registry = Registry::new(PathBuf::new());
        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec![
                    "SECRET=hunter2".to_string(),
                    "CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string(),
                ],
                ..Default::default()
            })
            .expect("create workspace");
        assert!(
            created.env.is_empty(),
            "create response must not leak creator Env: {:?}",
            created.env
        );
        let got = registry.get(&created.id).expect("get workspace");
        assert!(got.env.is_empty(), "get must not leak Env: {:?}", got.env);
        for listed in registry.list() {
            assert!(listed.env.is_empty(), "list must not leak Env");
        }
        // The internal copy survives for mismatch logging: a
        // duplicate create joins first-wins and still strips.
        let dup = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec![
                    "OTHER=1".to_string(),
                    "CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string(),
                ],
                ..Default::default()
            })
            .expect("duplicate create joins");
        assert_eq!(dup.id, created.id);
        assert!(dup.env.is_empty());
        let inner = registry.lock();
        let ws = inner.workspaces.get(&created.id).expect("live workspace");
        assert_eq!(
            ws.proto.env,
            vec![
                "SECRET=hunter2".to_string(),
                "CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()
            ]
        );
        drop(inner);
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hook_matcher_invalid_pattern_rejected_at_create_and_config_set() {
        // Go ValidateHooks parity: an invalid hook matcher fails
        // loudly at ingestion (workspace create carrying a config
        // snapshot, and `config/set`), naming the bad pattern,
        // instead of being stored silently to fail (or skip) at
        // gate time.
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-hookmatcher-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create temp workspace");
        let registry = Registry::new(PathBuf::new());
        let client_id = "550e8400-e29b-41d4-a716-446655440002";
        let bad_hooks = serde_json::json!({
            "hooks": {"PreToolUse": [{"command": "echo x", "matcher": "["}]}
        });
        let create_err = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(bad_hooks),
                ..Default::default()
            })
            .expect_err("invalid matcher must fail workspace create");
        assert!(
            create_err.to_string().contains('['),
            "error names the bad pattern: {create_err}"
        );

        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({
                    "hooks": {"PreToolUse": [{"command": "echo ok", "matcher": "^shell$"}]}
                })),
                ..Default::default()
            })
            .expect("valid matcher creates");
        let set_err = registry
            .config_apply_set(
                &created.id,
                "hooks.PreToolUse",
                serde_json::json!([{"command": "echo x", "matcher": "["}]),
            )
            .expect_err("invalid matcher must fail config/set");
        assert!(
            set_err.to_string().contains('['),
            "error names the bad pattern: {set_err}"
        );
        // The rejected set must not persist: the snapshot still
        // holds the previously valid hook.
        let got = registry.get(&created.id).expect("get workspace");
        let cfg = got.config.expect("config present");
        assert_eq!(cfg["hooks"]["PreToolUse"][0]["matcher"], "^shell$");
        // A valid set still applies.
        registry
            .config_apply_set(
                &created.id,
                "hooks.PreToolUse",
                serde_json::json!([{"command": "echo y", "matcher": "(?i)SHELL"}]),
            )
            .expect("valid matcher set applies");
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hook_matcher_duplicate_create_validates_before_join() {
        // The duplicate-create first-wins join must not bypass
        // hook-matcher validation: a duplicate create carrying a
        // different snapshot with an invalid matcher fails loudly
        // with the same InvalidConfig shape as a fresh create, and
        // the existing workspace is untouched. A duplicate create
        // with a valid (even different) snapshot still joins
        // first-wins unchanged.
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-hookmatcherdup-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create temp workspace");
        let registry = Registry::new(PathBuf::new());
        let client_id = "550e8400-e29b-41d4-a716-446655440003";
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({
                    "hooks": {"PreToolUse": [{"command": "echo ok", "matcher": "^shell$"}]}
                })),
                ..Default::default()
            })
            .expect("valid matcher creates");

        // Duplicate create with an invalid matcher: refused before
        // the join, naming the bad pattern.
        let dup_err = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({
                    "hooks": {"PreToolUse": [{"command": "echo x", "matcher": "["}]}
                })),
                ..Default::default()
            })
            .expect_err("duplicate create with invalid matcher must fail");
        assert!(
            matches!(&dup_err, RegistryError::InvalidConfig(_)),
            "expected InvalidConfig, got {dup_err}"
        );
        assert!(
            dup_err.to_string().contains('['),
            "error names the bad pattern: {dup_err}"
        );
        // The existing workspace is untouched: still the only
        // workspace, still holding the original valid hook.
        assert_eq!(registry.list().len(), 1, "no duplicate workspace");
        let got = registry.get(&created.id).expect("get workspace");
        let cfg = got.config.expect("config present");
        assert_eq!(cfg["hooks"]["PreToolUse"][0]["matcher"], "^shell$");

        // Duplicate create with a valid but different snapshot
        // still joins first-wins: same id, original config kept.
        let dup = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({
                    "hooks": {"PreToolUse": [{"command": "echo y", "matcher": "(?i)SHELL"}]}
                })),
                ..Default::default()
            })
            .expect("valid duplicate create joins");
        assert_eq!(dup.id, created.id);
        let cfg = dup.config.expect("config present");
        assert_eq!(
            cfg["hooks"]["PreToolUse"][0]["matcher"], "^shell$",
            "first-wins snapshot is kept"
        );
        assert_eq!(registry.list().len(), 1, "no duplicate workspace");
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- Lifecycle timer tests (Task 2 / P5) -------------------------------

    const LIFECYCLE_CLIENT: &str = "550e8400-e29b-41d4-a716-446655440001";

    fn lifecycle_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-lifecycle-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create lifecycle temp workspace");
        dir
    }

    /// Registry with 50ms grace windows, a 60ms idle delay, and a
    /// counting idle-shutdown callback.
    fn lifecycle_registry(
        explicit: bool,
    ) -> (Registry, PathBuf, Arc<std::sync::atomic::AtomicUsize>) {
        let dir = lifecycle_dir();
        let registry = if explicit {
            Registry::explicit(PathBuf::new())
        } else {
            Registry::new(PathBuf::new())
        };
        registry.set_create_grace(std::time::Duration::from_millis(50));
        registry.set_detach_grace(std::time::Duration::from_millis(50));
        registry.set_idle_shutdown_delay(std::time::Duration::from_millis(60));
        let fires = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = fires.clone();
        registry.set_idle_shutdown_callback(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        });
        (registry, dir, fires)
    }

    fn lifecycle_create(registry: &Registry, dir: &Path) -> proto::Workspace {
        registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: LIFECYCLE_CLIENT.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                ..Default::default()
            })
            .expect("create lifecycle workspace")
    }

    async fn lifecycle_wait_until(what: &str, mut pred: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        while !pred() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    fn lifecycle_cleanup(registry: &Registry, dir: &Path) {
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn lifecycle_create_grace_expires_without_attach() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        let ws = lifecycle_create(&registry, &dir);
        assert!(registry.get(&ws.id).is_ok(), "workspace live before grace");
        lifecycle_wait_until("create-grace teardown", || registry.get(&ws.id).is_err()).await;
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_attach_within_create_grace_survives() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        registry.set_create_grace(std::time::Duration::from_millis(80));
        let ws = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach within grace");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            registry.get(&ws.id).is_ok(),
            "attached workspace must survive past the create-grace deadline"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_detach_grace_expires_after_stream_drop() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        let ws = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach");
        registry.detach_client(&ws.id, LIFECYCLE_CLIENT);
        assert!(
            registry.get(&ws.id).is_ok(),
            "workspace survives immediately after detach (grace window)"
        );
        lifecycle_wait_until("detach-grace teardown", || registry.get(&ws.id).is_err()).await;
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_reattach_within_detach_grace_survives() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        registry.set_detach_grace(std::time::Duration::from_millis(80));
        let ws = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach");
        registry.detach_client(&ws.id, LIFECYCLE_CLIENT);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("reattach within grace");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            registry.get(&ws.id).is_ok(),
            "reattached workspace must survive past the detach-grace deadline"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_explicit_release_skips_detach_grace() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        let ws = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach");
        registry
            .delete(&ws.id, LIFECYCLE_CLIENT)
            .expect("explicit release");
        registry.detach_client(&ws.id, LIFECYCLE_CLIENT);
        assert!(
            registry.get(&ws.id).is_err(),
            "explicitly released claim tears down immediately on final detach"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_retire_client_tears_down_immediately() {
        let (registry, dir, _fires) = lifecycle_registry(false);
        let ws = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach");
        registry.detach_client(&ws.id, LIFECYCLE_CLIENT);
        assert!(
            registry.get(&ws.id).is_ok(),
            "in detach grace before retire"
        );
        registry
            .retire_client(LIFECYCLE_CLIENT)
            .expect("retire client");
        assert!(
            registry.get(&ws.id).is_err(),
            "retired client's workspace is gone immediately, no grace wait"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_idle_shutdown_fires_after_last_workspace_closes() {
        let (registry, dir, fires) = lifecycle_registry(false);
        let ws = lifecycle_create(&registry, &dir);
        registry
            .delete(&ws.id, LIFECYCLE_CLIENT)
            .expect("delete hold-only workspace");
        assert!(
            registry.get(&ws.id).is_err(),
            "workspace torn down by delete"
        );
        lifecycle_wait_until("idle shutdown callback", || {
            fires.load(std::sync::atomic::Ordering::SeqCst) >= 1
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        assert_eq!(
            fires.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "idle callback fires exactly once"
        );
        assert!(registry.closing(), "idle expiry latches closing");
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_idle_shutdown_disarmed_by_new_workspace() {
        let (registry, dir, fires) = lifecycle_registry(false);
        registry.set_idle_shutdown_delay(std::time::Duration::from_millis(120));
        let ws1 = lifecycle_create(&registry, &dir);
        registry
            .delete(&ws1.id, LIFECYCLE_CLIENT)
            .expect("delete first workspace");
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let ws2 = lifecycle_create(&registry, &dir);
        registry
            .attach_client(&ws2.id, LIFECYCLE_CLIENT)
            .expect("attach second workspace");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            fires.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "new workspace disarms the pending idle shutdown"
        );
        assert!(registry.get(&ws2.id).is_ok(), "second workspace still live");
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_arm_idle_shutdown_on_empty_registry_fires() {
        let (registry, dir, fires) = lifecycle_registry(false);
        registry.arm_idle_shutdown();
        lifecycle_wait_until("armed idle shutdown", || {
            fires.load(std::sync::atomic::Ordering::SeqCst) >= 1
        })
        .await;
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_idle_shutdown_never_fires_on_explicit_registry() {
        let (registry, dir, fires) = lifecycle_registry(true);
        registry.arm_idle_shutdown();
        let ws = lifecycle_create(&registry, &dir);
        registry
            .delete(&ws.id, LIFECYCLE_CLIENT)
            .expect("delete hold-only workspace");
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert_eq!(
            fires.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "explicit-mode registry never arms idle shutdown"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[tokio::test]
    async fn lifecycle_explicit_create_grace_keeps_workspace_hosted() {
        let (registry, dir, _fires) = lifecycle_registry(true);
        let ws = lifecycle_create(&registry, &dir);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            registry.get(&ws.id).is_ok(),
            "explicit server keeps workspaces hosted past the create grace"
        );
        lifecycle_cleanup(&registry, &dir);
    }

    /// I1 (deterministic): the pending-decrement settle re-arms idle
    /// shutdown unconditionally (Go's deferred
    /// `scheduleShutdownIfIdleLocked`, backend.go:500-515), covering
    /// a slow create that dedupes onto a workspace which then goes
    /// away while the create is still pending: the teardown's own
    /// scheduling was declined (`pending > 0`) and only the settle
    /// can re-arm. An err-only settle leaks the empty server and
    /// this test times out.
    ///
    /// Staging (condition gates, no retry loop): a spawned create
    /// runs on a fresh directory (its DB open + migrations keep
    /// `pending == 1` observable); while it is pending, a workspace
    /// X holding client A's detach-grace claim is inserted directly
    /// (white-box: X needs no live DB handle for the registry paths
    /// under test). The create's re-check then dedups onto X and
    /// registers client B. The test spin-polls the registry lock
    /// until B's registration is observable and KEEPS the lock —
    /// the create's settle needs the same lock, so the settle is
    /// now gated. Under the held lock the test performs exactly
    /// what X's timer expiries would serialize to (`expire_hold`'s
    /// forget + removal + `schedule_idle_locked`, which must
    /// decline while pending), then releases the lock: the real
    /// settle runs next, with no further workspace removals to arm
    /// idle through any other path.
    #[tokio::test(flavor = "multi_thread")]
    async fn lifecycle_idle_rearm_after_deduped_create_settle() {
        const CLIENT_B: &str = "550e8400-e29b-41d4-a716-446655440002";
        let (registry, dir, fires) = lifecycle_registry(false);
        registry.set_create_grace(std::time::Duration::from_secs(30));
        registry.set_idle_shutdown_delay(std::time::Duration::from_millis(60));
        let key = resolve_key(&dir.to_string_lossy());
        let x_id = new_uuid();

        // Slow create for the same path on a fresh directory: its
        // DB open + migrations keep `pending == 1` observable.
        let reg_b = registry.clone();
        let dir_b = dir.clone();
        let create_b = tokio::spawn(async move {
            reg_b.create(proto::Workspace {
                path: dir_b.display().to_string(),
                client_id: CLIENT_B.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                ..Default::default()
            })
        });

        // Gate 1: wait until the create is admitted and pending.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            {
                let inner = registry.lock();
                if inner.pending == 1 {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "slow create never became pending"
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }

        // Insert X (client A's detach-grace claim) — the workspace
        // the pending create will dedup onto at its re-check.
        {
            let mut inner = registry.lock();
            assert!(
                inner.path_index.is_empty(),
                "staging missed the pending window: create already registered"
            );
            let mut proto_ws = proto::Workspace {
                path: dir.display().to_string(),
                client_id: LIFECYCLE_CLIENT.to_string(),
                ..Default::default()
            };
            proto_ws.id = x_id.clone();
            let mut clients = HashMap::new();
            clients.insert(
                LIFECYCLE_CLIENT.to_string(),
                ClientState {
                    streams: 0,
                    current_session_id: "s1".to_string(),
                    session_reported: true,
                    released: false,
                    hold: true,
                    hold_gen: 7,
                },
            );
            let ws = Workspace {
                proto: proto_ws,
                resolved_path: key.clone(),
                config: ConfigSnapshot::new(None),
                clients,
                host_context: proto::HostContext::default(),
                host_theme: None,
                skills: crate::skills::Discovery::default(),
                db_dir: None,
                db_pool: None,
                run_cancels: Vec::new(),
                claim_ended_hooks: Vec::new(),
                auto_approved_sessions: HashSet::new(),
                config_watch: None,
                config_refresh: None,
                config_io: None,
                config_self_writes: Arc::new(AtomicU64::new(0)),
                pinned_models: Arc::new(Mutex::new(HashMap::new())),
            };
            inner.path_index.insert(key.clone(), x_id.clone());
            inner.workspaces.insert(x_id.clone(), ws);
        }

        // Gate 2: spin-poll until B's dedup registration on X is
        // observable, keeping the lock from that moment — the
        // create's settle cannot proceed until we release it.
        let has_fn = registry.has_shutdown_fn();
        assert!(has_fn, "lifecycle registry registers a callback");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        // Scoped block: the registry guard ends before any await.
        {
            let mut inner = loop {
                let guard = registry.lock();
                let registered = guard
                    .workspaces
                    .get(&x_id)
                    .is_some_and(|ws| ws.clients.contains_key(CLIENT_B));
                if registered {
                    break guard;
                }
                drop(guard);
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "pending create never deduped onto the staged workspace"
                );
                std::thread::yield_now();
            };

            // Staged expiries under the held lock: both claims end, X is
            // removed, and idle scheduling must decline (pending > 0) —
            // exactly `expire_hold`'s serialized effect.
            assert_eq!(
                inner.pending, 1,
                "staging window missed: create settled before expiries staged"
            );
            {
                let ws = inner.workspaces.get_mut(&x_id).expect("staged workspace");
                ws.forget_client(LIFECYCLE_CLIENT);
                ws.forget_client(CLIENT_B);
                assert!(ws.clients.is_empty());
            }
            let removed = inner.workspaces.remove(&x_id).expect("staged workspace");
            assert_eq!(
                inner.path_index.get(&key).map(|v| v.as_str()),
                Some(x_id.as_str())
            );
            inner.path_index.remove(&key);
            drop(removed);
            let declined = Registry::schedule_idle_locked(&mut inner, has_fn);
            assert!(
                matches!(declined, IdleAction::None),
                "expiry-time scheduling must decline while a create is pending"
            );
            assert_eq!(
                fires.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "idle callback must not have fired before the settle"
            );
        }

        // The real settle runs now: Ok (deduped), pending -> 0, and
        // the unconditional schedule must arm idle shutdown. No
        // further removals occur after this point.
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), create_b)
            .await
            .expect("deduped create settles")
            .expect("create task joins");
        let deduped = outcome.expect("create dedups Ok");
        assert_eq!(deduped.id, x_id, "create returned the deduped workspace");

        lifecycle_wait_until("idle shutdown after deduped settle", || {
            fires.load(std::sync::atomic::Ordering::SeqCst) >= 1
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(
            fires.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "idle callback fires exactly once, armed by the settle"
        );
        assert!(registry.is_empty(), "no workspace remains");
        assert!(registry.closing(), "idle expiry latches closing");
        lifecycle_cleanup(&registry, &dir);
    }

    /// I5 (registry decision): a claim ending while another client
    /// still views the same session must NOT fire the claim-ended
    /// hook (Go `cancelUnwatchedRun` viewer check).
    #[tokio::test]
    async fn lifecycle_claim_ended_hook_skips_still_viewed_session() {
        const CLIENT_B: &str = "550e8400-e29b-41d4-a716-446655440002";
        let (registry, dir, _fires) = lifecycle_registry(false);
        registry.set_create_grace(std::time::Duration::from_secs(30));
        registry.set_detach_grace(std::time::Duration::from_millis(50));
        let ws = lifecycle_create(&registry, &dir);
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_hook = seen.clone();
        registry
            .register_claim_ended_hook(
                &ws.id,
                Arc::new(move |session_id: String| {
                    seen_hook.lock().expect("seen mutex").push(session_id);
                }),
            )
            .expect("register claim-ended hook");
        registry
            .attach_client(&ws.id, LIFECYCLE_CLIENT)
            .expect("attach a");
        registry
            .set_current_session(&ws.id, LIFECYCLE_CLIENT, "s1")
            .expect("a views s1");
        registry.attach_client(&ws.id, CLIENT_B).expect("attach b");
        registry
            .set_current_session(&ws.id, CLIENT_B, "s1")
            .expect("b views s1");
        registry.detach_client(&ws.id, LIFECYCLE_CLIENT);
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            seen.lock().expect("seen mutex").is_empty(),
            "hook must not fire while another client still views s1: {:?}",
            seen.lock().expect("seen mutex")
        );
        lifecycle_cleanup(&registry, &dir);
    }

    #[test]
    fn mcp_oauth_token_writeback_round_trips_snapshot() {
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-mcpoauth-token-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create temp workspace");
        let registry = Registry::new(PathBuf::new());
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440003".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({
                    "mcp": {"remote": {"type": "http", "url": "http://127.0.0.1:9/mcp", "oauth": true}}
                })),
                ..Default::default()
            })
            .expect("create workspace");
        let token = serde_json::json!({
            "access_token": "acc",
            "refresh_token": "ref",
            "expires_in": 3600,
            "expires_at": 4102444800i64,
            "client": {"client_id": "cid", "token_url": "http://127.0.0.1:9/token"},
        });
        registry
            .config_apply_mcp_oauth_token(&created.id, "remote", &token)
            .expect("token write-back");
        let read_token = |registry: &Registry| {
            let inner = registry.lock();
            let ws = inner.workspaces.get(&created.id).expect("live workspace");
            ws.config.get_path("mcp.remote.oauth_token").cloned()
        };
        assert_eq!(read_token(&registry), Some(token));
        registry
            .config_remove_mcp_oauth_token(&created.id, "remote")
            .expect("token removal");
        assert_eq!(read_token(&registry), None);
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- Skill discovery, project init, filetracker helpers --------------

    #[test]
    fn rfc3339_utc_matches_go_time_json_shape() {
        // Go marshals a zero `time.Time` as its zero instant.
        assert_eq!(rfc3339_utc(0), "0001-01-01T00:00:00Z");
        // Epoch and a known instant.
        assert_eq!(rfc3339_utc(86_400), "1970-01-02T00:00:00Z");
        assert_eq!(rfc3339_utc(1_700_000_000), "2023-11-14T22:13:20Z");
        // A leap day in a leap year, and the day after.
        assert_eq!(rfc3339_utc(1_709_164_800), "2024-02-29T00:00:00Z");
        assert_eq!(rfc3339_utc(1_709_251_200), "2024-03-01T00:00:00Z");
    }

    #[test]
    fn relative_and_join_round_trip_for_filetracker_paths() {
        let base = Path::new("/work/project");
        assert_eq!(
            relative_to(base, Path::new("/work/project/internal/app.go")),
            "internal/app.go"
        );
        // Outside the base: the absolute path is kept verbatim, as Go's
        // filetracker does when `filepath.Rel` fails.
        assert_eq!(relative_to(base, Path::new("/elsewhere/x.go")), "/elsewhere/x.go");
        assert_eq!(
            join_to_dir(base, "internal/app.go"),
            "/work/project/internal/app.go"
        );
        assert_eq!(join_to_dir(base, "/abs/x.go"), "/abs/x.go");
    }

    #[test]
    fn project_init_probe_matches_go_rules() {
        let unique = format!("crush-sup-init-{}-{}", std::process::id(), new_uuid());
        let root = std::env::temp_dir().join(&unique);
        let workspace = root.join("project");
        let data_dir = root.join("data");
        std::fs::create_dir_all(&workspace).expect("workspace dir");

        // Only ignored entries: still "uninitialized".
        std::fs::create_dir_all(workspace.join(".git")).expect(".git");
        assert!(!dir_has_visible_entries(&workspace));

        // A real entry makes the project initializable-looking.
        std::fs::write(workspace.join("main.go"), "package main").expect("main.go");
        assert!(dir_has_visible_entries(&workspace));

        // A context file suppresses the probe regardless of entries.
        assert!(!context_file_exists(&workspace));
        std::fs::write(workspace.join("CRUSH.md"), "# context").expect("context file");
        assert!(context_file_exists(&workspace));

        // The init flag lives in the data directory.
        std::fs::create_dir_all(&data_dir).expect("data dir");
        assert!(!data_dir.join(PROJECT_INIT_FLAG).exists());
        std::fs::write(data_dir.join(PROJECT_INIT_FLAG), "").expect("init flag");
        assert!(data_dir.join(PROJECT_INIT_FLAG).exists());

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn initialize_prompt_substitutes_initialize_as_only() {
        let rendered = crate::prompt::render_initialize_prompt(INITIALIZE_PROMPT, "AGENTS.md");
        assert!(
            !rendered.contains("{{.Config.Options.InitializeAs}}"),
            "the template variable must be substituted"
        );
        assert!(rendered.contains("AGENTS.md"));
        // The default is Go's `options.initialize_as` default (AGENTS.md,
        // `internal/config/config.go:30`). The earlier CRUSH.md here was a
        // divergence: a snapshot without the defaulted field rendered the wrong
        // context file name into the prompt.
        assert_eq!(initialize_as(&serde_json::json!({})), "AGENTS.md");
        assert_eq!(
            initialize_as(&serde_json::json!({"options": {"initialize_as": "AGENTS.md"}})),
            "AGENTS.md"
        );
    }

    /// Go `promptPath` for a prompt file, transcribed case by case from
    /// `internal/agent/prompts.go:65-74`, `internal/agent/prompt/prompt.go:235`
    /// and `internal/home/home.go:71`. The two sources differ on purpose: an
    /// override verbatim, a config entry expanded and joined.
    #[test]
    fn prompt_file_paths_mirror_go_expand_and_smart_join() {
        let working = Path::new("/workspace/project");
        let home = Path::new("/home/tester");

        // An override is used verbatim: Go returns it untouched, so a relative
        // one stays relative (the client is documented to send absolute paths).
        assert_eq!(
            prompt_file_path(Some("relative-init.md"), None, "initialize", working, Some(home)),
            Some(PathBuf::from("relative-init.md"))
        );
        assert_eq!(
            prompt_file_path(Some("~/o.md"), None, "initialize", working, Some(home)),
            Some(PathBuf::from("~/o.md")),
            "an override is never expanded"
        );
        // An override wins over the config entry.
        let from_config = json!({ "initialize": "/abs/config.md" });
        assert_eq!(
            prompt_file_path(
                Some("/abs/override.md"),
                Some(&from_config),
                "initialize",
                working,
                Some(home)
            ),
            Some(PathBuf::from("/abs/override.md"))
        );

        // A config entry is `SmartJoin(WorkingDir, ExpandPath(path))`.
        let prompts = json!({
            "initialize": "/abs/init.md",
            "coder": "data/coder.md",
            "title": "~/title.md",
            "plan": "~",
            "task": "~tester/task.md",
            "summary": "data/$HOME/summary.md",
        });
        let config_path = |name: &str, home: Option<&Path>| {
            prompt_file_path(None, Some(&prompts), name, working, home)
        };
        assert_eq!(
            config_path("initialize", Some(home)),
            Some(PathBuf::from("/abs/init.md")),
            "an anchored absolute config path is used as given"
        );
        assert_eq!(
            config_path("coder", Some(home)),
            Some(PathBuf::from("/workspace/project/data/coder.md")),
            "a relative config path joins onto the workspace"
        );
        assert_eq!(
            config_path("title", Some(home)),
            Some(PathBuf::from("/home/tester/title.md")),
            "`~/…` expands to the home directory"
        );
        assert_eq!(
            config_path("plan", Some(home)),
            Some(PathBuf::from("/home/tester")),
            "`~` alone is the home directory"
        );
        assert_eq!(
            config_path("task", Some(home)),
            Some(PathBuf::from("/workspace/project/~tester/task.md")),
            "`~user/…` is not expanded, so it stays relative and joins"
        );
        assert_eq!(
            config_path("title", None),
            Some(PathBuf::from("/workspace/project/~/title.md")),
            "without a home directory `~` stays literal, as Go's `homedir == \"\"` does"
        );
        assert_eq!(
            config_path("summary", Some(home)),
            Some(PathBuf::from("/workspace/project/data/$HOME/summary.md")),
            "a `$` that is not leading is literal: Go only resolves a leading one"
        );
        // Nothing configured: the built-in prompt.
        assert_eq!(
            prompt_file_path(None, None, "initialize", working, Some(home)),
            None
        );
        assert_eq!(
            prompt_file_path(None, Some(&json!({})), "initialize", working, Some(home)),
            None
        );
    }

    /// The create-time read: an unreadable configured prompt fails the create
    /// with Go's wrapper chain, and an unconfigured snapshot reads nothing
    /// (Go `app.InitCoderAgent` only runs for a configured config).
    #[test]
    fn create_validation_reads_every_configured_prompt_file() {
        let root = std::env::temp_dir().join(format!(
            "crush-sup-prompt-validate-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        let working = root.join("project");
        std::fs::create_dir_all(&working).expect("project dir");
        let home = root.join("home");
        std::fs::create_dir_all(&home).expect("home dir");

        let configured = json!({
            "providers": { "diff": { "name": "Diff", "type": "completions" } },
            "options": { "prompts": { "initialize": "missing-init.md" } }
        });
        let args = proto::Workspace::default();
        let err = validate_prompt_files(&args, &configured, &working, Some(&home))
            .expect_err("the configured prompt file does not exist");
        let message = err.to_string();
        assert!(
            message.starts_with(
                "failed to create app workspace: failed to initialize coder agent: \
                 reading initialize prompt: "
            ),
            "go's wrapper chain: {message}"
        );
        assert!(
            message.contains(&working.join("missing-init.md").display().to_string()),
            "the message names the resolved path: {message}"
        );

        // The same config with the file in place validates.
        std::fs::write(
            working.join("missing-init.md"),
            "custom {{.Config.Options.InitializeAs}}\n",
        )
        .expect("write the prompt");
        validate_prompt_files(&args, &configured, &working, Some(&home))
            .expect("a readable prompt validates");

        // An override is validated too, verbatim.
        let mut with_override = proto::Workspace::default();
        with_override
            .prompts
            .insert("title".to_string(), "relative-title.md".to_string());
        let err = validate_prompt_files(&with_override, &configured, &working, Some(&home))
            .expect_err("the override does not exist");
        assert!(
            err.to_string()
                .contains("reading title prompt: relative-title.md"),
            "an override is read verbatim: {err}"
        );

        // An unconfigured snapshot reads nothing at all (Go skips the agent).
        let unconfigured = json!({ "options": { "prompts": { "initialize": "missing-init.md" } } });
        validate_prompt_files(
            &proto::Workspace::default(),
            &unconfigured,
            &working,
            Some(&home),
        )
        .expect("an unconfigured config initializes no agent");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn workspace_skill_discovery_honours_paths_and_disabled_list() {
        let unique = format!("crush-sup-skills-{}-{}", std::process::id(), new_uuid());
        let root = std::env::temp_dir().join(&unique);
        let workspace = root.join("project");
        let skills_dir = root.join("skills");
        let skill_dir = skills_dir.join("review");
        std::fs::create_dir_all(&skill_dir).expect("skill dir");
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: review\ndescription: Reviews code changes\n---\n\nReview carefully.\n",
        )
        .expect("SKILL.md");

        let config = serde_json::json!({
            "options": {"skills_paths": [skills_dir.display().to_string()]},
        });
        let discovery = discover_workspace_skills(&config, &workspace.display().to_string());
        assert!(
            discovery.all.iter().any(|skill| skill.name == "review"),
            "configured skill must be discovered: {:?}",
            discovery.all.iter().map(|s| s.name.clone()).collect::<Vec<_>>()
        );
        assert!(
            discovery
                .states
                .iter()
                .any(|state| state.name == "review" && state.state == crate::skills::STATE_NORMAL),
            "a valid skill reports the normal state"
        );

        // `options.disabled_skills` removes it from the active set only.
        let config = serde_json::json!({
            "options": {
                "skills_paths": [skills_dir.display().to_string()],
                "disabled_skills": ["review"],
            },
        });
        let discovery = discover_workspace_skills(&config, &workspace.display().to_string());
        assert!(discovery.all.iter().any(|skill| skill.name == "review"));
        assert!(!discovery.active.iter().any(|skill| skill.name == "review"));
        assert!(skill_config_disabled(&config, "review"));

        let _ = std::fs::remove_dir_all(&root);
    }
}
