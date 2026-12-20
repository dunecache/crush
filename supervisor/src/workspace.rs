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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use crate::broker::Broker;
use crate::config_sync::ConfigSnapshot;
use crate::db::{self, Db, DbPool};
use crate::events;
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

/// What changed in a workspace's host theme.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeChange {
    Updated,
    Deleted,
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
    /// A synced-config mutation failed validation (currently: an
    /// invalid hook matcher regex, mirroring Go `ValidateHooks`).
    /// The string names the bad pattern; the mutation is not
    /// persisted.
    InvalidConfig(String),
    /// A config-file write or read failed (Go `SetSkillDisabledConfig`
    /// and other file-backed config mutations).
    Config(String),
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryError::Closing => write!(f, "server is shutting down"),
            RegistryError::PathRequired => write!(f, "path is required"),
            RegistryError::InvalidClientId => write!(f, "invalid client_id"),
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
            RegistryError::InvalidConfig(msg) => write!(f, "{msg}"),
            RegistryError::Config(msg) => write!(f, "{msg}"),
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
    /// Host theme supplied by the hosting application. Never persisted;
    /// lives with the workspace until cleared or torn down.
    theme: Mutex<Option<proto::HostTheme>>,
    /// Discovered skill catalog for this workspace (Go `Workspace.Skills`).
    skills: crate::skills::Catalog,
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
    /// Queued session-directory moves for busy sessions, newest
    /// destination wins (Go `App.pendingMoves`).
    pending_moves: Mutex<HashMap<String, String>>,
    /// Config file watcher (file-mode workspaces only): cancelled and
    /// abort-joined in `shutdown` so no task leaks past teardown.
    config_watch: Option<ConfigWatchHandle>,
    /// Model choices made in this instance via `config_apply_model`,
    /// re-applied over reloaded snapshots (Go `pinPreferredModelLocked`
    /// parity in `ReloadFromDisk`).
    pinned_models: Arc<Mutex<HashMap<String, Value>>>,
}

/// Handle to one workspace's config-watch task.
struct ConfigWatchHandle {
    cancel: crate::supervisor::CancellationToken,
    /// Wakes the task for an immediate forced reload (SIGHUP parity
    /// with Go's `ReloadConfig`).
    reload: Arc<tokio::sync::Notify>,
    handle: tokio::task::JoinHandle<()>,
    /// Set when the task exits (test observability for leak checks).
    #[cfg_attr(not(test), allow(dead_code))]
    finished: Arc<std::sync::atomic::AtomicBool>,
}

/// Everything one workspace's config watcher needs to re-run the
/// enriched load on each poll.
struct ConfigWatchCtx {
    working: PathBuf,
    data_dir: PathBuf,
    discovery: crate::config_file::DiscoveryEnv,
    enrich: crate::config_enrich::EnrichEnv,
    discovered_paths: Vec<PathBuf>,
    /// Shared pinned-model map (same Arc as the Workspace's); each
    /// tick snapshots it so resolution validates current pins.
    pinned_models: Arc<Mutex<HashMap<String, Value>>>,
    /// Fingerprint seeded synchronously at create time, so an edit
    /// landing before the task's first poll is still detected.
    fingerprint: Vec<crate::config_file::FileFingerprint>,
}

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
        out.skills = self.skills.proto_states();
        let snapshot_nonempty = match self.config.as_value() {
            Value::Object(map) => !map.is_empty(),
            Value::Null => false,
            _ => true,
        };
        if out.config.is_some() || snapshot_nonempty {
            out.config = Some(self.config.as_value().clone());
        }
        out
    }

    /// Returns the workspace's current host theme state.
    pub fn host_theme_state(&self) -> proto::HostThemeState {
        let theme = self.theme.lock().unwrap_or_else(|e| e.into_inner()).clone();
        proto::HostThemeState {
            workspace_id: self.proto.id.clone(),
            theme,
        }
    }

    /// Sets or clears the workspace's host theme, publishing the change
    /// while holding the theme lock so concurrent sets reach subscribers
    /// in the order they were stored. Setting an equal theme returns the
    /// current state without calling `publish`.
    pub fn set_host_theme(
        &self,
        theme: Option<proto::HostTheme>,
        publish: impl FnOnce(ThemeChange, &proto::HostThemeState),
    ) -> proto::HostThemeState {
        let mut current = self.theme.lock().unwrap_or_else(|e| e.into_inner());
        let state = proto::HostThemeState {
            workspace_id: self.proto.id.clone(),
            theme,
        };
        if *current == state.theme {
            return proto::HostThemeState {
                workspace_id: self.proto.id.clone(),
                theme: current.clone(),
            };
        }
        let change = if state.theme.is_none() {
            ThemeChange::Deleted
        } else {
            ThemeChange::Updated
        };
        *current = state.theme.clone();
        publish(change, &state);
        state
    }

    /// Reports whether the merged config disables `name` (Go
    /// `ConfigStore.SkillConfigDisabled`).
    pub fn skill_config_disabled(&self, name: &str) -> bool {
        disabled_skill_names(self.config.as_value())
            .iter()
            .any(|disabled| disabled == name)
    }

    /// The create-time active skills minus names currently disabled
    /// in the config snapshot (Go prompt's `skills.Filter` over the
    /// current `Options.DisabledSkills`). The catalog snapshot itself
    /// stays create-time, so repository overrides never rewrite it.
    pub fn active_skills(&self) -> Vec<crate::skills::Skill> {
        let disabled: HashSet<String> = disabled_skill_names(self.config.as_value())
            .into_iter()
            .collect();
        self.skills
            .active()
            .iter()
            .filter(|skill| !disabled.contains(&skill.name))
            .cloned()
            .collect()
    }
}

/// `options.disabled_skills` from a config value.
fn disabled_skill_names(value: &Value) -> Vec<String> {
    value
        .get("options")
        .and_then(|options| options.get("disabled_skills"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Rewrites `options.disabled_skills` in the global config file
/// (Go `SetSkillDisabledConfig`): remove `name`, append it when
/// disabling, sort, and preserve every other key. Returns the new
/// sorted list for the in-memory snapshot.
fn set_skill_disabled_config(
    path: &Path,
    name: &str,
    disabled: bool,
) -> Result<Vec<String>, crate::config_file::ConfigError> {
    let root = match std::fs::read(path) {
        Ok(bytes) if bytes.iter().all(u8::is_ascii_whitespace) => Value::Object(Default::default()),
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes).map_err(|_| {
            crate::config_file::ConfigError::InvalidJson {
                path: path.to_path_buf(),
            }
        })?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Value::Object(Default::default()),
        Err(e) => {
            return Err(crate::config_file::ConfigError::Write {
                path: path.to_path_buf(),
                message: e.to_string(),
            });
        }
    };
    if !root.is_object() {
        return Err(crate::config_file::ConfigError::Write {
            path: path.to_path_buf(),
            message: "config root is not a JSON object".to_string(),
        });
    }
    let mut list = disabled_skill_names(&root);
    list.retain(|existing| existing != name);
    if disabled {
        list.push(name.to_string());
    }
    list.sort();
    crate::config_file::write_config_field(
        path,
        "options.disabled_skills",
        &Value::Array(list.iter().cloned().map(Value::String).collect()),
    )?;
    Ok(list)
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
    /// Test-only discovery environment override so unit tests do not
    /// read the developer's real home/global config.
    discovery_override: Option<crate::config_file::DiscoveryEnv>,
    /// Broker used by events originating inside the registry (queued
    /// session-directory moves). Installed by the server when it
    /// pairs a registry with its broker.
    broker: Arc<Mutex<Option<Broker>>>,
}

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
            discovery_override: None,
            broker: Arc::new(Mutex::new(None)),
        }
    }

    /// Unit-test constructor whose config/skill discovery ignores
    /// the process environment and developer home directories.
    #[cfg(test)]
    pub(crate) fn new_isolated(data_dir: PathBuf) -> Self {
        let mut registry = Self::new(data_dir.clone());
        let home = data_dir.join(".crush-test-home");
        registry.discovery_override = Some(crate::config_file::DiscoveryEnv {
            system_config: None,
            global_config: data_dir.join(".crush-test-global/crush.json"),
            global_data: data_dir.join(".crush-test-global/data.json"),
            home_dir: home.clone(),
            config_home: home.join(".config"),
            data_dir_env: None,
            disable_provider_auto_update_env: Some("true".to_string()),
            disable_default_providers_env: None,
            skills_dir_env: None,
            agents_dir_env: None,
            term_program: None,
        });
        registry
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

        // Carried config snapshot: accepted for wire
        // compatibility and ignored — workspace create always
        // loads crush.json from disk (the Rust loader validates
        // the files it loads, including hook matchers).
        if args.config.as_ref().is_some_and(|c| !c.is_null()) {
            eprintln!(
                "Ignoring carried config snapshot in workspace create; loading config from files"
            );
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
        // Config source: always load and validate crush.json
        // from disk here. Any carried snapshot on the request was
        // accepted-and-ignored in `create`; the loader's
        // validators (hook matchers included, Go `ValidateHooks`
        // parity) fail the create loudly on invalid config.
        let mut effective_args = args.clone();
        let pinned_models: Arc<Mutex<HashMap<String, Value>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let discovery = self
            .discovery_override
            .clone()
            .unwrap_or_else(crate::config_file::DiscoveryEnv::from_process_env);
        let enrich = crate::config_enrich::EnrichEnv::from_process(&args.env, &discovery);
        let loaded = match crate::config_enrich::load_workspace_config_enriched(
            Path::new(key),
            Path::new(&args.data_dir),
            &discovery,
            &enrich,
            &HashMap::new(),
            true,
        ) {
            Ok(loaded) => loaded,
            Err(e) => return (Err(RegistryError::InvalidConfig(e.to_string())), Vec::new()),
        };
        let (skill_paths, disabled_skills) = {
            let options = loaded.value.get("options");
            let list = |key: &str| -> Vec<String> {
                options
                    .and_then(|o| o.get(key))
                    .and_then(Value::as_array)
                    .map(|list| {
                        list.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default()
            };
            (list("skills_paths"), list("disabled_skills"))
        };
        let skills = crate::skills::Catalog::discover_from_config(
            &skill_paths,
            &disabled_skills,
            Path::new(key),
            &enrich.vars,
        );
        for warning in &loaded.warnings {
            eprintln!("Config warning: {warning}");
        }
        let watch_ctx = Some(ConfigWatchCtx {
            working: PathBuf::from(key),
            data_dir: PathBuf::from(&args.data_dir),
            discovery,
            enrich,
            discovered_paths: loaded.discovered_paths.clone(),
            fingerprint: crate::config_file::fingerprint_paths(&loaded.discovered_paths),
            pinned_models: pinned_models.clone(),
        });
        // (pinned_models Arc shared with the Workspace below)
        effective_args.config = Some(loaded.value.clone());
        effective_args.agents = loaded.agents.clone();
        let config = ConfigSnapshot::from_value(loaded.value);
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
        proto_ws.skills = skills.proto_states();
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
            theme: Mutex::new(None),
            skills,
            db_dir: Some(db_key),
            db_pool: Some(self.db_pool.clone()),
            run_cancels: Vec::new(),
            claim_ended_hooks: Vec::new(),
            auto_approved_sessions: HashSet::new(),
            pending_moves: Mutex::new(HashMap::new()),
            config_watch: None,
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
        (Ok(out), arm.into_iter().collect())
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
        let reload = Arc::new(tokio::sync::Notify::new());
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct FinishGuard(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for FinishGuard {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let registry = self.clone();
        let ws_id = workspace_id.to_string();
        let token2 = token.clone();
        let reload2 = reload.clone();
        let finished2 = finished.clone();
        let join = handle.spawn(async move {
            let _guard = FinishGuard(finished2);
            let mut paths = ctx.discovered_paths.clone();
            let mut fingerprint = ctx.fingerprint.clone();
            loop {
                tokio::select! {
                    biased;
                    _ = token2.cancelled() => break,
                    // SIGHUP parity: force one immediate reload by
                    // clearing the fingerprint, then fall through to
                    // the poll below.
                    _ = reload2.notified() => {
                        fingerprint = Vec::new();
                    }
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
                reload,
                handle: join,
                finished,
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
        let mut inner = self.lock();
        if let Some(ws) = inner.workspaces.get_mut(workspace_id) {
            // Pins were already applied pre-resolution during the
            // reload's enrichment (Go `maps.Copy` before
            // `resolveSelectedModels`); no post-hoc overlay here.
            ws.config = ConfigSnapshot::from_value(loaded.value);
            ws.proto.agents = loaded.agents.clone();
        }
    }

    /// Forces every workspace's config watcher to reload immediately,
    /// without waiting for the next poll (SIGHUP parity with Go's
    /// `ReloadConfig`). Workspaces without a watcher (in-memory or
    /// test workspaces) are skipped.
    pub fn reload_configs(&self) {
        let inner = self.lock();
        for ws in inner.workspaces.values() {
            if let Some(watch) = &ws.config_watch {
                watch.reload.notify_one();
            }
        }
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

    /// Returns the proto view of workspace `id`.
    pub fn get(&self, id: &str) -> Result<proto::Workspace, RegistryError> {
        let inner = self.lock();
        match inner.workspaces.get(id) {
            Some(ws) => Ok(ws.to_proto()),
            None => Err(RegistryError::NotFound),
        }
    }

    /// Returns every live workspace's proto view.
    pub fn list(&self) -> Vec<proto::Workspace> {
        let inner = self.lock();
        inner.workspaces.values().map(Workspace::to_proto).collect()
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
    /// `workspace_id`. The client must hold a live stream claim.
    pub fn set_current_session(
        &self,
        workspace_id: &str,
        client_id: &str,
        session_id: &str,
    ) -> Result<(), RegistryError> {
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
        entry.current_session_id = session_id.to_string();
        entry.session_reported = true;
        Ok(())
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

    /// Clone of a workspace's discovered skill catalog.
    pub fn skills_catalog(
        &self,
        workspace_id: &str,
    ) -> Result<crate::skills::Catalog, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.skills.clone())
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
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        ws.config.apply_remove(key);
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

    /// Lists the workspace's repository-scoped disabled skills (Go
    /// `SkillsDisabled`), ordered by name.
    pub fn skills_disabled(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_skills_disabled()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Lists the workspace's repository-scoped enabled-override skills
    /// (Go `SkillsEnabled`), ordered by name.
    pub fn skills_enabled(&self, workspace_id: &str) -> Result<Vec<String>, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.list_skills_enabled()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Applies a repository-scoped skill override to the workspace DB
    /// (Go `session.SetSkillDisabled`).
    pub fn set_skill_disabled(
        &self,
        workspace_id: &str,
        name: &str,
        disabled: bool,
        config_disabled: bool,
    ) -> Result<(), RegistryError> {
        self.with_db(workspace_id, |db| {
            db.set_skill_disabled(name, disabled, config_disabled)
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
    }

    /// Reports whether the workspace's current config disables `name`
    /// (Go `Backend.SetSkillDisabled`'s `ws.Cfg.SkillConfigDisabled`).
    pub fn skill_config_disabled(
        &self,
        workspace_id: &str,
        name: &str,
    ) -> Result<bool, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.skill_config_disabled(name))
    }

    /// The workspace's active skills after applying the current
    /// config's `options.disabled_skills` (see
    /// [`Workspace::active_skills`]).
    pub fn active_skills(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<crate::skills::Skill>, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.active_skills())
    }

    /// Toggles a skill's entry in the global config's
    /// `options.disabled_skills` list and refreshes the workspace
    /// snapshot (Go `SetSkillDisabledConfig` + reload).
    pub fn set_skill_config_disabled(
        &self,
        workspace_id: &str,
        name: &str,
        disabled: bool,
    ) -> Result<(), RegistryError> {
        let path = self
            .discovery_override
            .clone()
            .unwrap_or_else(crate::config_file::DiscoveryEnv::from_process_env)
            .global_data;
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        let list = set_skill_disabled_config(&path, name, disabled)
            .map_err(|e| RegistryError::Config(e.to_string()))?;
        ws.config.apply_set(
            "options.disabled_skills",
            Value::Array(list.into_iter().map(Value::String).collect()),
        );
        Ok(())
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

    /// Returns the workspace's current host theme state.
    pub fn host_theme(&self, workspace_id: &str) -> Result<proto::HostThemeState, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.host_theme_state())
    }

    /// Sets or clears the workspace's host theme, calling `publish` under
    /// the workspace's theme lock when the theme actually changes.
    pub fn set_host_theme<P>(
        &self,
        workspace_id: &str,
        theme: Option<proto::HostTheme>,
        publish: P,
    ) -> Result<proto::HostThemeState, RegistryError>
    where
        P: FnOnce(ThemeChange, &proto::HostThemeState),
    {
        let mut inner = self.lock();
        let ws = inner
            .workspaces
            .get_mut(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.set_host_theme(theme, publish))
    }

    /// Installs the broker used for events originating inside the
    /// registry (queued session-directory moves). Server construction
    /// and broker/registry swaps keep this paired with `AppState`'s
    /// broker so queued moves never publish into a stale broker.
    pub fn set_broker(&self, broker: Broker) {
        *self.broker.lock().expect("registry broker mutex poisoned") = Some(broker);
    }

    fn publish(&self, workspace_id: &str, payload_type: &str, inner_type: &str, value: Value) {
        let broker = self
            .broker
            .lock()
            .expect("registry broker mutex poisoned")
            .clone();
        if let Some(broker) = broker {
            broker.publish(workspace_id, payload_type, inner_type, value);
        }
    }

    /// Remembers a directory move for a busy session, replacing any
    /// earlier request so the newest destination wins (Go
    /// `queuePendingMove`).
    pub fn queue_pending_move(&self, workspace_id: &str, session_id: &str, dir: &str) {
        if session_id.is_empty() || dir.is_empty() {
            return;
        }
        let inner = self.lock();
        let Some(ws) = inner.workspaces.get(workspace_id) else {
            return;
        };
        let mut pending = ws.pending_moves.lock().unwrap_or_else(|e| e.into_inner());
        pending.insert(session_id.to_string(), dir.to_string());
    }

    fn peek_pending_move(&self, workspace_id: &str, session_id: &str) -> Option<String> {
        let inner = self.lock();
        let ws = inner.workspaces.get(workspace_id)?;
        let pending = ws.pending_moves.lock().unwrap_or_else(|e| e.into_inner());
        pending.get(session_id).cloned()
    }

    fn take_pending_move(&self, workspace_id: &str, session_id: &str) -> Option<String> {
        let inner = self.lock();
        let ws = inner.workspaces.get(workspace_id)?;
        let mut pending = ws.pending_moves.lock().unwrap_or_else(|e| e.into_inner());
        pending.remove(session_id)
    }

    /// Applies a queued move once a session goes idle. If the session
    /// is still busy (another turn started first), the move stays
    /// queued; a failure is logged and never propagated (Go
    /// `applyPendingMove`).
    pub fn apply_pending_move(&self, workspace_id: &str, session_id: &str) {
        if self.peek_pending_move(workspace_id, session_id).is_none() {
            return;
        }
        if self.is_session_busy(workspace_id, session_id) {
            return;
        }
        let Some(dir) = self.take_pending_move(workspace_id, session_id) else {
            return;
        };
        if let Err(err) = self.move_session_directory(workspace_id, session_id, &dir) {
            eprintln!(
                "Failed to apply queued session move: session_id={session_id} directory={dir} error={err}"
            );
        }
    }

    fn read_session_row(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<db::Session, RegistryError> {
        self.with_db(workspace_id, |db| {
            db.get_session(session_id)
                .map_err(|e| RegistryError::Db(e.to_string()))?
                .ok_or_else(|| RegistryError::Db("sql: no rows in result set".to_string()))
        })
    }

    /// Moves one session to `requested` (empty means the workspace
    /// base directory), queuing the move while the session is busy
    /// (Go `SetSessionDirectory`). Returns the current session row.
    pub fn set_session_directory(
        &self,
        workspace_id: &str,
        session_id: &str,
        requested: &str,
    ) -> Result<db::Session, RegistryError> {
        let base = self.workspace_base_dir(workspace_id)?;
        let dir = if requested.is_empty() {
            base.clone()
        } else {
            requested.to_string()
        };
        let abs = absolute_clean(&dir).map_err(|e| {
            RegistryError::Config(format!(
                "resolving session directory {}: {e}",
                crate::gate::go_quote(&dir)
            ))
        })?;
        let abs_str = abs.to_string_lossy().into_owned();
        let current = self.read_session_row(workspace_id, session_id)?;
        let current_dir = current
            .directory
            .clone()
            .filter(|d| !d.is_empty())
            .unwrap_or(base);
        if same_dir(&current_dir, &abs_str) {
            return Ok(current);
        }
        if self.is_session_busy(workspace_id, session_id) {
            self.queue_pending_move(workspace_id, session_id, &abs_str);
            // Close the idle-transition race: if the turn finished
            // between the probe and the enqueue, apply it now.
            if !self.is_session_busy(workspace_id, session_id) {
                self.apply_pending_move(workspace_id, session_id);
            }
            return self.read_session_row(workspace_id, session_id);
        }
        self.move_session_directory(workspace_id, session_id, &abs_str)
    }

    /// Updates the session row and records the switch as a hidden
    /// user message for the model; publishes the session updated and
    /// message created events (Go `moveSessionDirectory` +
    /// `recordDirectorySwitch`).
    fn move_session_directory(
        &self,
        workspace_id: &str,
        session_id: &str,
        dir: &str,
    ) -> Result<db::Session, RegistryError> {
        let base = self.workspace_base_dir(workspace_id)?;
        let (updated, hidden_message) = self.with_db(workspace_id, |db| {
            let previous = db
                .get_session(session_id)
                .map_err(|e| RegistryError::Db(e.to_string()))?
                .ok_or_else(|| RegistryError::Db("sql: no rows in result set".to_string()))?;
            let previous_dir = previous
                .directory
                .clone()
                .filter(|d| !d.is_empty())
                .unwrap_or_else(|| base.clone());
            let updated = db
                .set_session_directory(session_id, dir)
                .map_err(|e| RegistryError::Db(e.to_string()))?;
            let new_dir = updated.directory.clone().unwrap_or_default();
            let hidden = if !same_dir(&previous_dir, &new_dir) {
                let text = format!(
                    "<system_reminder>The session working directory changed to {new_dir}. File and shell tools now operate there; use paths relative to this directory.</system_reminder>"
                );
                let parts = vec![
                    proto::ContentPart::Text(proto::TextContent {
                        text,
                        hidden: true,
                    }),
                    proto::ContentPart::Finish(proto::Finish {
                        reason: "stop".to_string(),
                        time: 0,
                        message: String::new(),
                        details: String::new(),
                    }),
                ];
                let parts_json = serde_json::to_string(&parts)
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
                let params = db::CreateMessageParams {
                    id: new_uuid(),
                    session_id: session_id.to_string(),
                    role: "user".to_string(),
                    parts: parts_json,
                    model: None,
                    model_name: None,
                    provider: None,
                    is_summary_message: 0,
                };
                match db.create_message(&params) {
                    Ok(row) => Some(message_row_to_proto(row)),
                    Err(err) => {
                        eprintln!(
                            "Failed to record session directory switch: session_id={session_id} directory={new_dir} error={err}"
                        );
                        None
                    }
                }
            } else {
                None
            };
            Ok((updated, hidden))
        })?;
        if let Ok(value) = serde_json::to_value(session_row_to_proto(&updated)) {
            self.publish(
                workspace_id,
                events::payload_type::SESSION,
                events::event_type::UPDATED,
                value,
            );
        }
        if let Some(message) = hidden_message
            && let Ok(value) = serde_json::to_value(&message)
        {
            self.publish(
                workspace_id,
                events::payload_type::MESSAGE,
                events::event_type::CREATED,
                value,
            );
        }
        self.read_session_row(workspace_id, session_id)
    }

    fn workspace_base_dir(&self, workspace_id: &str) -> Result<String, RegistryError> {
        let inner = self.lock();
        let ws = inner
            .workspaces
            .get(workspace_id)
            .ok_or(RegistryError::NotFound)?;
        Ok(ws.resolved_path.clone())
    }

    /// Mirrors one session's busy state into the probe set. Called
    /// by the workspace's run supervisor whenever its active or
    /// accepted counts change; a no-op for unknown workspaces. The
    /// busy-to-idle transition applies any queued directory move.
    pub fn set_session_busy(&self, workspace_id: &str, session_id: &str, busy: bool) {
        let became_idle = {
            let mut set = self.session_busy.lock().expect("busy probe mutex poisoned");
            if busy {
                set.insert((workspace_id.to_string(), session_id.to_string()));
                false
            } else {
                set.remove(&(workspace_id.to_string(), session_id.to_string()))
            }
        };
        if became_idle {
            self.apply_pending_move(workspace_id, session_id);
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

    /// Tears down every hosted workspace and latches closing.
    /// Internal: only process-exit paths (explicit server stop) call
    /// this; the control endpoint routes both spellings through
    /// [`Registry::shutdown_if_idle`] as Go does.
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

/// Resolves `path` to a lexically cleaned absolute path (Go
/// `filepath.Abs` + `filepath.Clean`).
fn absolute_clean(path: &str) -> Result<PathBuf, String> {
    let p = Path::new(path);
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().map_err(|e| e.to_string())?.join(p)
    };
    Ok(clean_lexically(&abs))
}

fn lexical_canonical(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    match absolute_clean(path) {
        Ok(p) => p.to_string_lossy().into_owned(),
        Err(_) => clean_lexically(Path::new(path))
            .to_string_lossy()
            .into_owned(),
    }
}

/// Compares two directory paths lexically (Go `sameDir`).
fn same_dir(a: &str, b: &str) -> bool {
    lexical_canonical(a) == lexical_canonical(b)
}

fn session_row_to_proto(s: &db::Session) -> proto::Session {
    proto::Session {
        id: s.id.clone(),
        parent_session_id: s.parent_session_id.clone().unwrap_or_default(),
        title: s.title.clone(),
        message_count: s.message_count,
        prompt_tokens: s.prompt_tokens,
        completion_tokens: s.completion_tokens,
        estimated_usage: false,
        summary_message_id: s.summary_message_id.clone().unwrap_or_default(),
        cost: s.cost,
        channel: s.channel.clone().unwrap_or_default(),
        directory: s.directory.clone().unwrap_or_default(),
        created_at: s.created_at,
        updated_at: s.updated_at,
        is_busy: false,
        attached_clients: 0,
    }
}

fn message_row_to_proto(m: db::Message) -> proto::Message {
    let parts: Vec<proto::ContentPart> = serde_json::from_str(&m.parts).unwrap_or_default();
    proto::Message {
        id: m.id,
        role: m.role,
        session_id: m.session_id,
        parts,
        model: m.model.unwrap_or_default(),
        model_name: m.model_name.unwrap_or_default(),
        provider: m.provider.unwrap_or_default(),
        prism_model_id: m.prism_model_id.unwrap_or_default(),
        prism_model_name: m.prism_model_name.unwrap_or_default(),
        prism_hypercredit_savings: m.prism_hypercredit_savings,
        prism_dollar_savings: m.prism_dollar_savings,
        created_at: m.created_at,
        updated_at: m.updated_at,
        is_summary_message: m.is_summary_message != 0,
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
    fn config_file_mode_create_loads_from_disk_ignores_carried_snapshot() {
        // Workspace create always loads crush.json from disk; a
        // carried config snapshot on the request is accepted for
        // wire compatibility and ignored.
        use std::sync::Mutex;
        static ENV_LOCK: Mutex<()> = Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());

        // Carried snapshot is accepted and ignored: disk wins.
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                config: Some(serde_json::json!({"marker": "from-snapshot"})),
                ..Default::default()
            })
            .expect("carried-snapshot create");
        assert_eq!(
            created.config.as_ref().and_then(|c| c.get("marker")),
            Some(&serde_json::json!("from-disk")),
            "carried snapshot must be ignored: {:?}",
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
            .expect("delete carried-snapshot workspace");

        // Snapshot-free create loads the same file.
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

    // The ENV_LOCK guard spans the whole test (including every
    // await) so the env mutations below stay in effect for the
    // test's full duration; the async-aware tokio mutex keeps
    // holding it across await points legal (no blocked worker).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops() {
        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = ENV_LOCK.lock().await;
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
        // Offline-deterministic: embedded catalog, no sync fetch stall.
        unsafe { std::env::set_var("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1") };

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());
        registry.set_config_watch_interval(Duration::from_millis(10));
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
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
        std::fs::write(&cfg, r#"{"marker":"v2"}"#).expect("edit v2");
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

        // Invalid edit keeps the last-good config.
        std::fs::write(&cfg, "{broken").expect("break config");
        tokio::time::sleep(Duration::from_millis(300)).await;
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

    // `Registry::reload_configs` (SIGHUP parity) forces an immediate
    // reload instead of waiting for the poll interval. The watcher
    // interval is set to one hour so only the notify can produce the
    // reload within the test's window.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reload_configs_forces_immediate_reload_without_waiting_for_poll() {
        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = ENV_LOCK.lock().await;
        let unique = format!("crush-sup-cfgreload-{}-{}", std::process::id(), new_uuid());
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
        unsafe { std::env::set_var("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1") };

        let client_id = "550e8400-e29b-41d4-a716-446655440000";
        let registry = Registry::new(PathBuf::new());
        registry.set_config_watch_interval(Duration::from_secs(3600));
        let created = registry
            .create(proto::Workspace {
                path: project.display().to_string(),
                client_id: client_id.to_string(),
                ..Default::default()
            })
            .expect("file-mode create spawns watcher");
        let ws_id = created.id.clone();
        let marker_of = |id: &str| -> Option<String> {
            registry
                .get(id)
                .ok()?
                .config?
                .get("marker")?
                .as_str()
                .map(str::to_string)
        };
        assert_eq!(marker_of(&ws_id).as_deref(), Some("v1"));

        std::fs::write(&cfg, r#"{"marker":"v2"}"#).expect("edit v2");
        // Well below the one-hour poll interval: no reload yet.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            marker_of(&ws_id).as_deref(),
            Some("v1"),
            "poll interval must not have fired"
        );

        registry.reload_configs();
        let mut reloaded = None;
        for _ in 0..200 {
            if marker_of(&ws_id).as_deref() == Some("v2") {
                reloaded = Some("v2");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            reloaded,
            Some("v2"),
            "reload_configs must force an immediate reload"
        );

        registry
            .delete(&ws_id, client_id)
            .expect("delete workspace");
        // Let any in-flight blocking reload settle before restoring env.
        tokio::time::sleep(Duration::from_millis(300)).await;

        for (key, old) in saved {
            match old {
                Some(v) => unsafe { std::env::set_var(key, v) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    // The ENV_LOCK guard spans the whole test (including every
    // await) so the env mutations below stay in effect for the
    // test's full duration; the async-aware tokio mutex keeps
    // holding it across await points legal (no blocked worker).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_enrich_config_set_pin_survives_reload_ghost_falls_back() {
        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = ENV_LOCK.lock().await;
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
                    "CRUSH_TEST_CREATOR_ENV=0".to_string(),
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
                    "CRUSH_TEST_CREATOR_ENV=0".to_string(),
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
                "CRUSH_TEST_CREATOR_ENV=0".to_string()
            ]
        );
        drop(inner);
        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hook_matcher_invalid_pattern_rejected_at_create_and_config_set() {
        // Go ValidateHooks parity: an invalid hook matcher fails
        // loudly at ingestion (file-mode workspace create loading
        // crush.json, and `config/set`), naming the bad pattern,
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
        std::fs::write(
            dir.join("crush.json"),
            serde_json::to_string(&bad_hooks).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let create_err = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                ..Default::default()
            })
            .expect_err("invalid matcher must fail workspace create");
        assert!(
            create_err.to_string().contains('['),
            "error names the bad pattern: {create_err}"
        );

        std::fs::write(
            dir.join("crush.json"),
            r#"{"hooks":{"PreToolUse":[{"command":"echo ok","matcher":"^shell$"}]}}"#,
        )
        .expect("write config fixture");
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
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
    fn hook_matcher_duplicate_create_joins_first_wins_without_reload() {
        // File-mode create: hook-matcher validation happens in the
        // file loader on fresh creates. A duplicate create joins
        // first-wins without reloading crush.json, so a disk edit
        // (valid or invalid) does not disturb the live workspace;
        // the config watcher owns reload admission and keeps
        // last-good on invalid edits.
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-hookmatcherdup-{}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&dir).expect("create temp workspace");
        std::fs::write(
            dir.join("crush.json"),
            r#"{"hooks":{"PreToolUse":[{"command":"echo ok","matcher":"^shell$"}]}}"#,
        )
        .expect("write config fixture");
        let registry = Registry::new(PathBuf::new());
        let client_id = "550e8400-e29b-41d4-a716-446655440003";
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                ..Default::default()
            })
            .expect("valid matcher creates");

        // Disk edit introducing an invalid matcher: the duplicate
        // create still joins first-wins (no reload on the join
        // path), and the live workspace is untouched.
        std::fs::write(
            dir.join("crush.json"),
            r#"{"hooks":{"PreToolUse":[{"command":"echo x","matcher":"["}]}}"#,
        )
        .expect("rewrite config fixture");
        let dup = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                ..Default::default()
            })
            .expect("duplicate create joins without reload");
        assert_eq!(dup.id, created.id);
        assert_eq!(registry.list().len(), 1, "no duplicate workspace");
        let got = registry.get(&created.id).expect("get workspace");
        let cfg = got.config.expect("config present");
        assert_eq!(cfg["hooks"]["PreToolUse"][0]["matcher"], "^shell$");

        // Duplicate create after a valid (but different) disk edit
        // also joins first-wins: same id, original config kept.
        std::fs::write(
            dir.join("crush.json"),
            r#"{"hooks":{"PreToolUse":[{"command":"echo y","matcher":"(?i)SHELL"}]}}"#,
        )
        .expect("rewrite config fixture");
        let dup = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: client_id.to_string(),
                ..Default::default()
            })
            .expect("valid duplicate create joins");
        assert_eq!(dup.id, created.id);
        let cfg = dup.config.expect("config present");
        assert_eq!(
            cfg["hooks"]["PreToolUse"][0]["matcher"], "^shell$",
            "first-wins config is kept"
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
                theme: Mutex::new(None),
                skills: crate::skills::Catalog::default(),
                db_dir: None,
                db_pool: None,
                run_cancels: Vec::new(),
                claim_ended_hooks: Vec::new(),
                auto_approved_sessions: HashSet::new(),
                pending_moves: Mutex::new(HashMap::new()),
                config_watch: None,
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
        std::fs::write(
            dir.join("crush.json"),
            r#"{"mcp":{"remote":{"type":"http","url":"http://127.0.0.1:9/mcp","oauth":true}}}"#,
        )
        .expect("write config fixture");
        let registry = Registry::new(PathBuf::new());
        let created = registry
            .create(proto::Workspace {
                path: dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440003".to_string(),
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

    fn session_dir_fixture(tag: &str) -> (Registry, proto::Workspace, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "crush-sup-sessdir-{}-{tag}-{}",
            std::process::id(),
            new_uuid()
        ));
        std::fs::create_dir_all(&root).expect("create session dir temp");
        let registry = Registry::new_isolated(root.clone());
        let ws = registry
            .create(proto::Workspace {
                path: root.display().to_string(),
                client_id: LIFECYCLE_CLIENT.to_string(),
                ..Default::default()
            })
            .expect("create session dir workspace");
        registry
            .with_db(&ws.id, |db| {
                db.create_session(&db::CreateSessionParams::new("s1", "T"))
                    .map_err(|e| RegistryError::Db(e.to_string()))?;
                Ok(())
            })
            .expect("insert session");
        (registry, ws, root)
    }

    #[test]
    fn pending_move_newest_wins_applies_on_idle_and_clears() {
        let (registry, ws, root) = session_dir_fixture("pending");
        let other1 = root.join("other1");
        let other2 = root.join("other2");
        std::fs::create_dir_all(&other1).expect("create other1");
        std::fs::create_dir_all(&other2).expect("create other2");
        let other1_str = other1.display().to_string();
        let other2_str = other2.display().to_string();
        let base = registry.workspace_path(&ws.id).expect("base");

        registry.set_session_busy(&ws.id, "s1", true);
        registry.queue_pending_move(&ws.id, "s1", &other1_str);
        registry.queue_pending_move(&ws.id, "s1", &other2_str);
        assert_eq!(
            registry.peek_pending_move(&ws.id, "s1").as_deref(),
            Some(other2_str.as_str()),
            "newest queued move wins"
        );

        // Still busy: apply leaves the move queued and the row alone.
        registry.apply_pending_move(&ws.id, "s1");
        assert_eq!(
            registry.peek_pending_move(&ws.id, "s1").as_deref(),
            Some(other2_str.as_str()),
            "busy session keeps its queued move"
        );
        let before = registry
            .read_session_row(&ws.id, "s1")
            .expect("read session before move");
        assert_eq!(
            before.directory.as_deref(),
            None,
            "no move while busy: {before:?}"
        );

        // Idle transition applies the queued move and clears it.
        registry.set_session_busy(&ws.id, "s1", false);
        assert_eq!(
            registry.peek_pending_move(&ws.id, "s1"),
            None,
            "queued move is cleared after applying"
        );
        let after = registry
            .read_session_row(&ws.id, "s1")
            .expect("read session after move");
        assert_eq!(
            after.directory.as_deref(),
            Some(other2_str.as_str()),
            "queued destination applied"
        );
        let messages = registry
            .with_db(&ws.id, |db| {
                db.list_messages("s1")
                    .map_err(|e| RegistryError::Db(e.to_string()))
            })
            .expect("list messages");
        assert_eq!(messages.len(), 1, "one hidden switch message");
        let expected = format!(
            "<system_reminder>The session working directory changed to {other2_str}. File and shell tools now operate there; use paths relative to this directory.</system_reminder>"
        );
        let parts: Vec<proto::ContentPart> =
            serde_json::from_str(&messages[0].parts).expect("message parts parse");
        assert_eq!(
            parts,
            vec![
                proto::ContentPart::Text(proto::TextContent {
                    text: expected,
                    hidden: true,
                }),
                proto::ContentPart::Finish(proto::Finish {
                    reason: "stop".to_string(),
                    time: 0,
                    message: String::new(),
                    details: String::new(),
                }),
            ]
        );
        assert_eq!(messages[0].role, "user");

        // A second apply after the queue was taken is a no-op.
        registry.apply_pending_move(&ws.id, "s1");
        let messages_after = registry
            .with_db(&ws.id, |db| {
                db.list_messages("s1")
                    .map_err(|e| RegistryError::Db(e.to_string()))
            })
            .expect("list messages after second apply");
        assert_eq!(messages_after.len(), 1, "no extra message on no-op apply");
        assert_ne!(
            base.display().to_string(),
            other2_str,
            "fixture dirs differ"
        );

        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn set_session_directory_same_dir_noop_unknown_and_reset() {
        let (registry, ws, root) = session_dir_fixture("move");
        let other = root.join("other");
        std::fs::create_dir_all(&other).expect("create other");
        let other_str = other.display().to_string();
        let base = registry.workspace_path(&ws.id).expect("base");
        let base_str = base.display().to_string();

        // Same as the effective base directory: no write, no message.
        let same = registry
            .set_session_directory(&ws.id, "s1", "")
            .expect("same-dir reset");
        assert_eq!(same.directory.as_deref(), None, "no write on same dir");
        let count_messages = || {
            registry
                .with_db(&ws.id, |db| {
                    db.list_messages("s1")
                        .map_err(|e| RegistryError::Db(e.to_string()))
                })
                .expect("list messages")
                .len()
        };
        assert_eq!(count_messages(), 0, "same dir records no message");

        // Unknown session yields Go's exact DB error.
        let err = registry
            .set_session_directory(&ws.id, "missing", &other_str)
            .expect_err("unknown session must fail");
        assert_eq!(err.to_string(), "sql: no rows in result set");

        // Unknown workspace yields NotFound.
        let err = registry
            .set_session_directory("nope", "s1", &other_str)
            .expect_err("unknown workspace must fail");
        assert!(matches!(err, RegistryError::NotFound), "{err:?}");

        // Move to another absolute directory.
        let moved = registry
            .set_session_directory(&ws.id, "s1", &other_str)
            .expect("move session");
        assert_eq!(moved.directory.as_deref(), Some(other_str.as_str()));
        assert_eq!(count_messages(), 1);

        // Repeating the same target is a no-op.
        let again = registry
            .set_session_directory(&ws.id, "s1", &other_str)
            .expect("same target again");
        assert_eq!(again.directory.as_deref(), Some(other_str.as_str()));
        assert_eq!(count_messages(), 1, "same target records no new message");

        // Empty destination resets to the workspace base directory.
        let reset = registry
            .set_session_directory(&ws.id, "s1", "")
            .expect("reset to base");
        assert_eq!(reset.directory.as_deref(), Some(base_str.as_str()));
        assert_eq!(count_messages(), 2, "reset records a second message");

        registry.shutdown_all();
        let _ = std::fs::remove_dir_all(&root);
    }
}
