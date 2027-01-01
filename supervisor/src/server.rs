use std::collections::{BTreeMap, HashMap};
use std::io;
use std::net::{IpAddr, Ipv6Addr};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, HOST, HeaderName, ORIGIN};
use axum::middleware;
use axum::middleware::Next;
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::Value;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::oneshot;

use crate::cli::Host;
use crush_supervisor::background::BackgroundShellManager;
use crush_supervisor::broker::{Broker, Subscription};
use crush_supervisor::db::{self, CreateSessionParams, UpdateSessionParams};
use crush_supervisor::events::{self, Payload};
use crush_supervisor::gate::PermissionMode;
use crush_supervisor::login_flow::{LoginError, LoginFlows};
use crush_supervisor::mcp::{McpError, McpState};
use crush_supervisor::pinentry::{DEFAULT_PROMPT_TIMEOUT, PinentryIntegration, ServicesProvider};
use crush_supervisor::prompt_service::PromptService;
use crush_supervisor::proto::{self, VersionInfo};
use crush_supervisor::provider::{self, Provider};
use crush_supervisor::sshaskpass::{REQUEST_TIMEOUT, SshAskpassIntegration};
use crush_supervisor::supervisor::{CompactTrigger, Supervisor, validate_call};
use crush_supervisor::workspace::{
    ProviderCredential, RefreshOAuthError, RefreshOutcome, Registry, RegistryError,
};

/// Message carried by every 501 fallback response.
/// The body of a `501` for a route the port has not migrated. No route
/// returns it any more — every Go route is implemented — but a future
/// migration can use it to keep "not ported" distinguishable from "does not
/// exist", which is what it existed for.
#[allow(dead_code)]
pub const NOT_IMPLEMENTED: &str = "not implemented in rust supervisor";

/// Message carried by a declined idle shutdown. Mirrors the Go
/// backend's not-idle error text.
pub const ERR_NOT_IDLE: &str = "server is hosting live workspaces";

/// Message carried by a health response once shutdown is committed.
/// Mirrors the Go backend's shutting-down error text.
pub const ERR_SHUTTING_DOWN: &str = "server is shutting down";

/// Message carried by a rejected unrecognized-Host request. Mirrors
/// `internal/server/cross_origin.go`.
pub const ERR_HOST_NOT_ALLOWED: &str =
    "host not allowed: connect via localhost, an IP address, or the host the server listens on";

/// Message carried by a rejected cross-origin request. Mirrors
/// `internal/server/cross_origin.go`.
pub const ERR_CROSS_ORIGIN: &str = "cross-origin requests are not allowed";

/// Message carried when an agent endpoint needs an initialized
/// agent. Mirrors Go's `ErrAgentNotInitialized`.
pub const ERR_AGENT_NOT_INITIALIZED: &str = "agent coordinator not initialized";

/// Message carried when switching the main agent mid-run. Mirrors
/// Go's `ErrAgentBusy`.
pub const ERR_AGENT_BUSY: &str = "agent is busy with a run";

/// Message carried when dispatching to a closing workspace.
/// Mirrors Go's `ErrWorkspaceClosing`.
pub const ERR_WORKSPACE_CLOSING: &str = "workspace closing";

/// Message carried by a rejected unauthenticated TCP request.
pub const ERR_UNAUTHORIZED: &str = "unauthorized";

/// Bounds the wait for another process binding the same socket path,
/// mirroring the Go server's socket lock timeout.
const SOCKET_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Bounds the dial probe that detects a live listener behind a socket
/// file, mirroring the Go server's stale socket dial timeout.
const STALE_SOCKET_DIAL_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(200);

/// Shared server state: shared closing/shutdown slot in `inner`,
/// per-clone listener binding (`network`/`addr`) for the guard.
#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
    network: String,
    addr: String,
    registry: Registry,
    broker: Broker,
    /// Task 4 login initiation flows (copilot/openai/grok),
    /// single-flight per (workspace, provider).
    login_flows: LoginFlows,
    provider: Arc<dyn Provider>,
    /// Per-workspace run supervisors, created lazily on agent init
    /// or first dispatch. A workspace's entry is dropped from the
    /// process only by replacement; teardown cancels its runs via
    /// the registry hook registered at creation.
    supervisors: Arc<Mutex<HashMap<String, Supervisor>>>,
    /// Bearer token required on TCP listeners when set (unix
    /// listeners never consult it). Shared across clones/rebinds.
    tcp_token: Option<Arc<str>>,
}

struct AppStateInner {
    closing: AtomicBool,
    shutdown_tx: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    /// Process-global integrated pinentry (Go's refcounted
    /// `StartIntegration`): started once per server process by the
    /// first enabled workspace, torn down at serve exit.
    pinentry: std::sync::Mutex<Option<Arc<PinentryIntegration>>>,
    /// Process-global integrated ssh askpass (Go's refcounted
    /// `StartIntegration`, unconditional): started once per server
    /// process by the first workspace, torn down at serve exit.
    sshaskpass: std::sync::Mutex<Option<Arc<SshAskpassIntegration>>>,
}

/// The one graceful-shutdown signal, shared by the control
/// `shutdown` command and the registry idle timer: latch closing
/// and fire the serving loop's shutdown channel exactly once.
fn fire_shutdown_inner(inner: &AppStateInner) {
    inner.closing.store(true, Ordering::SeqCst);
    let tx = inner.shutdown_tx.lock().expect("shutdown mutex").take();
    if let Some(tx) = tx {
        let _ = tx.send(());
    }
}

/// Retires a race-loser supervisor candidate that was never
/// served (issue #124), in order:
///
/// 1. Cancel its workspace token — the retained sweeper, the
///    channel router, the list-changed watchers, and the
///    token-gated MCP start task all observe it and exit, so no
///    new work spawns during teardown.
/// 2. Detach the runtime's attached-supervisor slot — this is
///    the step that actually breaks the
///    Supervisor → tool registry → SubagentRuntime → slot →
///    Supervisor Arc cycle. Token cancellation alone does NOT
///    free the pair: the slot's clone keeps the supervisor
///    (and vice versa) alive for the process lifetime.
/// 3. Terminate the candidate's OWN MCP manager synchronously
///    (bounded 3s, the `cancel_all` pattern) — reaps started
///    and connecting server processes. Deliberately NOT
///    `Supervisor::cancel_all`: the candidate was never served,
///    and `cancel_all` reaches shared state keyed by workspace
///    id (the process-global background-shell manager would
///    cancel the winner's shells tagged with the same id). The
///    manager is per-supervisor, so this touches only the
///    loser's sessions. Order vs. step 2 is irrelevant to the
///    manager instance (detach does not touch the candidate's
///    own fields); detach first so the cycle is broken even if
///    the terminate blocks for its full bound.
/// 4. Drop the candidate (end of fn) — releases its clones;
///    after the sweeper task observes the token and drops its
///    runtime clone, both objects actually free.
fn retire_loser_candidate(candidate: Supervisor) {
    candidate.workspace_token().cancel();
    candidate.subagent_runtime().detach_supervisor();
    candidate
        .mcp_manager()
        .terminate_all_sync(std::time::Duration::from_secs(3));
}

impl AppState {
    /// Creates unbound state with no shutdown requested yet.
    /// Fail-closed for the cross-origin guard: the network is "tcp"
    /// with an empty listen address, so `isAllowedHost` admits no
    /// listen-host match (an unbound `AppState::new()` can never
    /// silently bypass on a TCP listener). `serve` rebinds the
    /// network/addr from its `Host` regardless (see `for_host`), so a
    /// mismatched state cannot unguard a TCP listener; direct
    /// `router(AppState::new())` testing resolves to the guarded path.
    pub fn new() -> Self {
        Self::for_network("tcp", "")
    }

    fn for_network(network: &str, addr: &str) -> Self {
        Self::for_network_data_dir(network, addr, PathBuf::new())
    }

    fn for_network_data_dir(network: &str, addr: &str, data_dir: PathBuf) -> Self {
        let registry = Registry::new(data_dir);
        let broker = Broker::new();
        attach_config_changed(&registry, &broker);
        AppState {
            inner: Arc::new(AppStateInner {
                closing: AtomicBool::new(false),
                shutdown_tx: std::sync::Mutex::new(None),
                pinentry: std::sync::Mutex::new(None),
                sshaskpass: std::sync::Mutex::new(None),
            }),
            network: network.to_string(),
            addr: addr.to_string(),
            login_flows: LoginFlows::new(registry.clone(), broker.clone()),
            registry,
            broker,
            provider: provider::provider_from_env(),
            supervisors: Arc::new(Mutex::new(HashMap::new())),
            tcp_token: None,
        }
    }

    /// Creates state bound to `host` for the cross-origin guard:
    /// TCP hosts carry the listen address; unix/abstract hosts bypass.
    pub fn for_host(host: &Host) -> Self {
        Self::for_host_with_data_dir(host, PathBuf::new())
    }

    /// Creates state bound to `host` whose workspace registry opens
    /// DBs under `data_dir`.
    pub fn for_host_with_data_dir(host: &Host, data_dir: PathBuf) -> Self {
        match host {
            Host::Unix(_) => Self::for_network_data_dir("unix", "", data_dir),
            Host::Abstract(_) => Self::for_network_data_dir("unix", "", data_dir),
            Host::Tcp(addr) => Self::for_network_data_dir("tcp", &addr.to_string(), data_dir),
        }
    }

    /// Explicit-server state: idle shutdown refused and workspace
    /// auto-close disabled (Go's `crush server` without
    /// `CRUSH_SPAWNED_SERVER`), keeping headless work hosted.
    pub fn explicit_for_host_with_data_dir(host: &Host, data_dir: PathBuf) -> Self {
        let mut state = Self::for_host_with_data_dir(host, data_dir);
        state.registry = Registry::explicit(state.registry.data_dir().to_path_buf());
        attach_config_changed(&state.registry, &state.broker);
        state.rebuild_login_flows();
        state
    }

    /// Rebuilds the login flows against the CURRENT registry +
    /// broker. LoginFlows holds clones of both, so every swap of
    /// either must go through here — a stale pair silently reads
    /// a dead registry (the explicit-server 404 bug).
    fn rebuild_login_flows(&mut self) {
        self.login_flows = LoginFlows::new(self.registry.clone(), self.broker.clone());
    }

    /// Creates state with an explicit registry (tests, embeddings).
    #[allow(dead_code)]
    pub fn with_registry(mut self, registry: Registry) -> Self {
        self.registry = registry;
        attach_config_changed(&self.registry, &self.broker);
        self.rebuild_login_flows();
        self
    }

    /// Creates state with an explicit broker (tests, embeddings).
    #[allow(dead_code)]
    pub fn with_broker(mut self, broker: Broker) -> Self {
        self.broker = broker;
        attach_config_changed(&self.registry, &self.broker);
        self.rebuild_login_flows();
        self
    }

    /// Sets the bearer token required on TCP listeners. Empty or
    /// whitespace-only tokens mean no authentication (previous
    /// behavior). Unix listeners never consult the token.
    pub fn with_tcp_token(mut self, token: Option<String>) -> Self {
        self.tcp_token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .map(Arc::from);
        self
    }

    /// Whether a TCP bearer token is configured.
    pub fn has_tcp_token(&self) -> bool {
        self.tcp_token.is_some()
    }

    /// Creates state with an explicit provider (tests, embeddings).
    #[allow(dead_code)]
    pub fn with_provider(mut self, provider: Arc<dyn Provider>) -> Self {
        self.provider = provider;
        self
    }

    /// Installs `candidate` for `workspace_id` when no supervisor
    /// is installed yet and returns the installed supervisor. On
    /// a lost insert race the candidate is retired via
    /// `retire_loser_candidate` (token cancel + runtime detach +
    /// own-MCP terminate, then drop) so its sweeper stops waking
    /// every sweep interval forever, its Arc cycle actually
    /// breaks, and any MCP processes it started are reaped —
    /// without touching the winner's state (see the helper).
    fn insert_supervisor_candidate(&self, workspace_id: &str, candidate: Supervisor) -> Supervisor {
        let (inserted, installed) = {
            let mut map = self.supervisors.lock().expect("supervisors mutex");
            match map.get(workspace_id) {
                Some(existing) => (existing.clone(), false),
                None => {
                    map.insert(workspace_id.to_string(), candidate.clone());
                    (candidate.clone(), true)
                }
            }
        };
        if !installed {
            retire_loser_candidate(candidate);
        }
        inserted
    }

    /// Returns the supervisor for `workspace_id`, creating it (and
    /// registering its teardown cancel hook) on first use. Every
    /// client of the workspace shares this one supervisor.
    fn supervisor_for(&self, workspace_id: &str) -> Supervisor {
        {
            let map = self.supervisors.lock().expect("supervisors mutex");
            if let Some(supervisor) = map.get(workspace_id) {
                return supervisor.clone();
            }
        }
        let supervisor = Supervisor::new(
            workspace_id.to_string(),
            self.registry.clone(),
            self.broker.clone(),
            self.provider.clone(),
        );
        // Install this candidate (or lose the race to an
        // already-installed winner, whose token stays live; the
        // loser is retired inside the helper).
        let inserted = self.insert_supervisor_candidate(workspace_id, supervisor);
        // Go starts the integrated pinentry per workspace app
        // (refcounted, process-global under the hood,
        // `app.go:204-215`); Rust starts it once per server process
        // under the first enabled workspace's config.
        self.ensure_pinentry_integration(&inserted);
        // Go likewise starts the integrated ssh askpass per
        // workspace app (refcounted, `app.go:222-231`), but with no
        // config toggle; Rust starts it once per server process.
        self.ensure_sshaskpass_integration();
        // Register the teardown hook for the winning entry.
        let hook_supervisor = inserted.clone();
        let _ = self
            .registry
            .register_run_cancel(workspace_id, Box::new(move || hook_supervisor.cancel_all()));
        // Claim-ended hook (Go `cancelUnwatchedRun`): when a client's
        // claim ends and its viewed session becomes unwatched while
        // the workspace survives, cancel that session's run.
        let claim_supervisor = inserted.clone();
        let _ = self.registry.register_claim_ended_hook(
            workspace_id,
            Arc::new(move |session_id: String| claim_supervisor.cancel(&session_id)),
        );
        inserted
    }

    /// Prompt services an answer/cancel arriving on `primary_id`'s
    /// route may resolve: the route workspace's service first, then
    /// every other installed supervisor's. Mirrors Go's backend,
    /// which gates only on the route workspace existing
    /// (`internal/backend/pinentry.go:12-17`) and then resolves
    /// against the process-global prompt singleton — resolution is
    /// not workspace-scoped in Go, so a prompt pending under one
    /// workspace resolves through another workspace's route too.
    /// Registration and SSE publish stay scoped to the owning
    /// workspace (see `prompt_service` module docs).
    fn prompt_services_for(&self, primary_id: &str) -> Vec<Arc<PromptService>> {
        let mut services = vec![self.supervisor_for(primary_id).prompt_service()];
        let others: Vec<Supervisor> = {
            let map = self.supervisors.lock().expect("supervisors mutex");
            map.iter()
                .filter(|(id, _)| id.as_str() != primary_id)
                .map(|(_, supervisor)| supervisor.clone())
                .collect()
        };
        services.extend(others.iter().map(|s| s.prompt_service()));
        services
    }

    /// Starts the process-global integrated pinentry on first use
    /// (Go `pinentry.StartIntegration`, `server.go:46-69`, refcounted
    /// across workspace apps): reads this workspace's snapshot
    /// options (`pinentry_integrated` default true,
    /// `pinentry_cache_timeout` seconds default 0), serves prompt
    /// connections routed over every installed supervisor's prompt
    /// service (workspace-id order), and publishes the integration
    /// globally for shell env injection. Start failure logs a
    /// warning and continues strip-only (Go `app.go:205-208`).
    /// Idempotent; a disabled workspace does not block a later
    /// enabled one from starting it.
    fn ensure_pinentry_integration(&self, supervisor: &Supervisor) {
        if self
            .inner
            .pinentry
            .lock()
            .expect("pinentry mutex")
            .is_some()
        {
            return;
        }
        let (enabled, cache_timeout) = supervisor.pinentry_options();
        if !enabled {
            return;
        }
        let executable = match std::env::current_exe() {
            Ok(path) => path,
            Err(e) => {
                eprintln!("Integrated pinentry unavailable: {e}");
                return;
            }
        };
        let provider = self.prompt_services_provider();
        match PinentryIntegration::start(
            &executable,
            cache_timeout,
            provider,
            DEFAULT_PROMPT_TIMEOUT,
        ) {
            Ok(integration) => {
                let mut slot = self.inner.pinentry.lock().expect("pinentry mutex");
                if slot.is_none() {
                    *slot = Some(integration.clone());
                    drop(slot);
                    crush_supervisor::pinentry::set_global_integration(Some(integration));
                }
                // Lost a start race: the duplicate drops here and
                // its Drop removes its own wrapper/socket dirs; the
                // winner stays published.
            }
            Err(e) => eprintln!("Integrated pinentry unavailable: {e}"),
        }
    }

    /// Tears down the integrated pinentry at serve exit (Go cleanup
    /// stops the socket, removes the wrapper, disables integration).
    fn clear_pinentry_integration(&self) {
        let integration = self.inner.pinentry.lock().expect("pinentry mutex").take();
        if let Some(integration) = integration {
            integration.shutdown();
        }
        crush_supervisor::pinentry::set_global_integration(None);
    }

    /// Supplies every installed supervisor's prompt service in
    /// workspace-id order, per socket connection (shared by the
    /// pinentry and ssh askpass hosts).
    fn prompt_services_provider(&self) -> ServicesProvider {
        let supervisors = self.supervisors.clone();
        Arc::new(move || {
            let map = supervisors.lock().expect("supervisors mutex");
            let mut ids: Vec<&String> = map.keys().collect();
            ids.sort();
            ids.into_iter()
                .filter_map(|id| map.get(id))
                .map(|s| s.prompt_service())
                .collect()
        })
    }

    /// Starts the process-global integrated ssh askpass on first
    /// use (Go `sshaskpass.StartIntegration`, `server.go:53-76`,
    /// refcounted across workspace apps): unlike pinentry there is
    /// no config toggle (`app.go:222-231` starts it unconditionally),
    /// so this runs on the first workspace regardless of snapshot
    /// options. Start failure logs a warning and continues
    /// strip-only (Go `app.go:222-225`). Idempotent.
    fn ensure_sshaskpass_integration(&self) {
        if self
            .inner
            .sshaskpass
            .lock()
            .expect("sshaskpass mutex")
            .is_some()
        {
            return;
        }
        let executable = match std::env::current_exe() {
            Ok(path) => path,
            Err(e) => {
                eprintln!("Integrated ssh prompts unavailable: {e}");
                return;
            }
        };
        let provider = self.prompt_services_provider();
        match SshAskpassIntegration::start(&executable, provider, REQUEST_TIMEOUT) {
            Ok(integration) => {
                let mut slot = self.inner.sshaskpass.lock().expect("sshaskpass mutex");
                if slot.is_none() {
                    *slot = Some(integration.clone());
                    drop(slot);
                    crush_supervisor::sshaskpass::set_global_integration(Some(integration));
                }
                // Lost a start race: the duplicate drops here and
                // its Drop removes its own wrapper/socket dirs; the
                // winner stays published.
            }
            Err(e) => eprintln!("Integrated ssh prompts unavailable: {e}"),
        }
    }

    /// Tears down the integrated ssh askpass at serve exit (Go
    /// cleanup stops the socket, removes the wrapper, disables
    /// integration).
    fn clear_sshaskpass_integration(&self) {
        let integration = self
            .inner
            .sshaskpass
            .lock()
            .expect("sshaskpass mutex")
            .take();
        if let Some(integration) = integration {
            integration.shutdown();
        }
        crush_supervisor::sshaskpass::set_global_integration(None);
    }

    /// Answers a pinentry prompt through [`Self::prompt_services_for`];
    /// the first service holding the id wins (duplicate answers find
    /// no slot anywhere and report false).
    fn answer_pinentry(&self, primary_id: &str, req: &proto::PinentryAnswer) -> bool {
        self.prompt_services_for(primary_id)
            .iter()
            .any(|svc| svc.answer_pinentry(&req.request_id, &req.secret))
    }

    /// Cancels a pinentry prompt through [`Self::prompt_services_for`].
    fn cancel_pinentry(&self, primary_id: &str, req: &proto::PinentryCancel) -> bool {
        self.prompt_services_for(primary_id)
            .iter()
            .any(|svc| svc.cancel_pinentry(&req.request_id))
    }

    /// Answers an SSH prompt through [`Self::prompt_services_for`].
    fn answer_ssh(&self, primary_id: &str, req: &proto::SSHAnswer) -> bool {
        self.prompt_services_for(primary_id)
            .iter()
            .any(|svc| svc.answer_ssh(&req.request_id, &req.secret))
    }

    /// Cancels an SSH prompt through [`Self::prompt_services_for`].
    fn cancel_ssh(&self, primary_id: &str, req: &proto::SSHCancel) -> bool {
        self.prompt_services_for(primary_id)
            .iter()
            .any(|svc| svc.cancel_ssh(&req.request_id))
    }

    /// Returns the supervisor for `workspace_id` only when one was
    /// already created (agent init must precede main-agent reads).
    fn peek_supervisor(&self, workspace_id: &str) -> Option<Supervisor> {
        self.supervisors
            .lock()
            .expect("supervisors mutex")
            .get(workspace_id)
            .cloned()
    }

    /// Returns the event broker.
    #[allow(dead_code)]
    pub fn broker(&self) -> &Broker {
        &self.broker
    }

    /// Returns the workspace registry.
    #[allow(dead_code)]
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Returns the process-shared background shell manager for
    /// `workspace_id`'s supervisor, for server handlers that start
    /// or inspect background jobs. Jobs stay owner-tagged with the
    /// workspace id, and the teardown hook registered with the
    /// supervisor stops them on workspace close.
    #[allow(dead_code)]
    pub fn background_manager_for(&self, workspace_id: &str) -> Arc<BackgroundShellManager> {
        self.supervisor_for(workspace_id).background_manager()
    }

    /// Snapshots the listener binding (network, addr) this state
    /// claims, for `serve` to confront with its `Host`.
    pub fn binding(&self) -> (String, String) {
        (self.network.clone(), self.addr.clone())
    }

    /// Returns a clone re-bound to `host`'s listener, sharing the
    /// closing flag and shutdown slot with the original, so a state
    /// built for the wrong transport can never unguard `serve`
    /// (see `serve`).
    pub fn rebound_to(&self, host: &Host) -> Self {
        let (network, addr) = Self::for_host(host).binding();
        AppState {
            inner: self.inner.clone(),
            network,
            addr,
            registry: self.registry.clone(),
            broker: self.broker.clone(),
            provider: self.provider.clone(),
            supervisors: self.supervisors.clone(),
            login_flows: self.login_flows.clone(),
            tcp_token: self.tcp_token.clone(),
        }
    }

    /// Registers the signal that starts graceful shutdown. Called once
    /// by the serving loop before it begins accepting connections.
    pub fn register_shutdown(&self, tx: oneshot::Sender<()>) {
        let mut slot = self.inner.shutdown_tx.lock().expect("shutdown mutex");
        *slot = Some(tx);
    }

    /// Reports whether shutdown has been committed. The decision is
    /// final: once true, it always will be.
    pub fn closing(&self) -> bool {
        self.inner.closing.load(Ordering::SeqCst)
    }

    /// Whether graceful shutdown may proceed. Both spellings route
    /// through the registry's idle check, exactly as Go's
    /// `handlePostControl` sends both `shutdown` and
    /// `shutdown_if_idle` to `Backend.ShutdownIfIdle`: granted only
    /// when idle (no live workspaces, no creates in flight) and never
    /// on an explicitly started server; granting latches closing so
    /// later creates are refused.
    fn shutdown_if_idle(&self, _command: &str) -> bool {
        if self.registry.shutdown_if_idle() {
            self.inner.closing.store(true, Ordering::SeqCst);
            true
        } else {
            false
        }
    }

    /// Fires the graceful-shutdown signal exactly once.
    fn fire_shutdown(&self) {
        let tx = self
            .inner
            .shutdown_tx
            .lock()
            .expect("shutdown mutex")
            .take();
        if let Some(tx) = tx {
            let _ = tx.send(());
        }
    }

    /// The registry idle-shutdown callback: the same
    /// latch-and-signal the control shutdown path performs, over
    /// this state's shared inner slot (no whole-state capture, so
    /// the registry callback never keeps the state alive).
    fn idle_shutdown_callback(&self) -> impl Fn() + Send + Sync + 'static {
        let inner = self.inner.clone();
        move || fire_shutdown_inner(&inner)
    }

    /// Reports whether `host` (a request Host header value) names the
    /// server in a way DNS rebinding cannot forge: localhost, an IP
    /// literal, or the host the server listens on. Mirrors
    /// `isAllowedHost` in `internal/server/cross_origin.go`.
    fn is_allowed_host(&self, host: &str) -> bool {
        let name = hostname_of(host);
        if name.eq_ignore_ascii_case("localhost") {
            return true;
        }
        if name.parse::<IpAddr>().is_ok() || parse_addr_go(&name) {
            return true;
        }
        name.eq_ignore_ascii_case(&hostname_of(&self.addr))
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

/// Builds the router: the three skeleton routes plus the supervisor
/// 501 fallback for everything else, including wrong-method requests
/// to a known path. The cross-origin guard wraps the whole router so
/// it runs before routing and the 501 fallback on TCP listeners;
/// unix listeners bypass it (identity), as in Go.
pub fn router(state: AppState) -> Router {
    let cross_origin_state = state.clone();
    Router::new()
        .route("/v1/health", get(handle_health))
        .route("/v1/version", get(handle_version))
        .route("/v1/control", post(handle_control))
        .route(
            "/v1/workspaces",
            get(list_workspaces).post(create_workspace),
        )
        .route(
            "/v1/workspaces/{id}",
            get(get_workspace).delete(delete_workspace),
        )
        .route(
            "/v1/workspaces/{id}/current-session",
            post(set_current_session_handler),
        )
        .route(
            "/v1/workspaces/{id}/host-context",
            get(get_host_context).post(set_host_context),
        )
        .route("/v1/workspaces/{id}/config", get(get_config))
        .route("/v1/workspaces/{id}/config/set", post(post_config_set))
        .route(
            "/v1/workspaces/{id}/config/remove",
            post(post_config_remove),
        )
        .route("/v1/workspaces/{id}/config/model", post(post_config_model))
        .route(
            "/v1/workspaces/{id}/config/provider-key",
            post(post_config_provider_key),
        )
        .route(
            "/v1/workspaces/{id}/config/refresh-oauth",
            post(post_config_refresh_oauth),
        )
        .route(
            "/v1/workspaces/{id}/config/import-copilot",
            post(post_config_import_copilot),
        )
        .route(
            "/v1/workspaces/{id}/login/{provider}",
            post(post_login_initiate).get(get_login_status),
        )
        .route(
            "/v1/workspaces/{id}/login/{provider}/cancel",
            post(post_login_cancel),
        )
        .route(
            "/v1/workspaces/{id}/login/{provider}/code",
            post(post_login_code),
        )
        .route(
            "/v1/workspaces/{id}/sessions",
            get(list_sessions).post(create_session_handler),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}",
            get(get_session_handler)
                .put(put_session_handler)
                .delete(delete_session_handler),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/messages",
            get(list_messages).post(create_message_handler),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/auto-approve",
            post(post_session_auto_approve),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/directory",
            post(post_session_directory),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/messages/user",
            get(list_session_user_messages),
        )
        .route(
            "/v1/workspaces/{id}/messages/user",
            get(list_all_user_messages),
        )
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/filetracker/files",
            get(list_session_file_tracker_files),
        )
        .route(
            "/v1/workspaces/{id}/filetracker/read",
            post(post_file_tracker_read),
        )
        .route(
            "/v1/workspaces/{id}/filetracker/lastread",
            get(get_file_tracker_last_read),
        )
        .route("/v1/workspaces/{id}/skills", get(get_workspace_skills))
        .route(
            "/v1/workspaces/{id}/skills/read",
            post(post_workspace_skill_read),
        )
        .route(
            "/v1/workspaces/{id}/skills/disabled",
            get(get_skills_disabled).post(post_skill_disabled),
        )
        .route(
            "/v1/workspaces/{id}/skills/enabled",
            get(get_skills_enabled),
        )
        .route(
            "/v1/workspaces/{id}/skills/config-disabled",
            post(post_skill_config_disabled),
        )
        .route("/v1/workspaces/{id}/git/branch", get(get_git_branch))
        .route(
            "/v1/workspaces/{id}/project/needs-init",
            get(get_project_needs_init),
        )
        .route("/v1/workspaces/{id}/project/init", post(post_project_init))
        .route(
            "/v1/workspaces/{id}/project/init-prompt",
            get(get_project_init_prompt),
        )
        .route(
            "/v1/workspaces/{id}/config/compact",
            post(post_config_compact),
        )
        .route(
            "/v1/workspaces/{id}/worktrees",
            get(get_worktrees)
                .post(post_worktrees)
                .delete(delete_worktrees),
        )
        .route(
            "/v1/workspaces/{id}/permissions/mode",
            post(post_permissions_mode),
        )
        .route(
            "/v1/workspaces/{id}/permissions/grant",
            post(post_permissions_grant),
        )
        .route(
            "/v1/workspaces/{id}/questions/answer",
            post(post_questions_answer),
        )
        .route(
            "/v1/workspaces/{id}/questions/cancel",
            post(post_questions_cancel),
        )
        .route(
            "/v1/workspaces/{id}/pinentry/answer",
            post(post_pinentry_answer),
        )
        .route(
            "/v1/workspaces/{id}/pinentry/cancel",
            post(post_pinentry_cancel),
        )
        .route("/v1/workspaces/{id}/ssh/answer", post(post_ssh_answer))
        .route("/v1/workspaces/{id}/ssh/cancel", post(post_ssh_cancel))
        .route(
            "/v1/workspaces/{id}/sessions/{session_id}/history",
            get(list_session_history),
        )
        .route("/v1/workspaces/{id}/events", get(handle_workspace_events))
        .route(
            "/v1/workspaces/{id}/agent",
            get(get_agent_info).post(post_agent_message),
        )
        .route("/v1/workspaces/{id}/agent/init", post(post_agent_init))
        .route("/v1/workspaces/{id}/agent/main", post(post_agent_main))
        .route("/v1/workspaces/{id}/agent/update", post(post_agent_update))
        .route(
            "/v1/workspaces/{id}/agent/default-small-model",
            get(get_agent_default_small_model),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}",
            get(get_agent_session),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/cancel",
            post(post_agent_cancel),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/background",
            post(post_agent_background),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/shell",
            post(post_agent_shell_command),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/summarize",
            post(post_agent_summarize),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/prompts/queued",
            get(get_queued_prompts),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/prompts/list",
            get(get_queued_prompts_list),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/prompts/clear",
            post(post_prompts_clear),
        )
        .route(
            "/v1/workspaces/{id}/agent/sessions/{session_id}/notes",
            post(post_agent_note),
        )
        .route(
            "/v1/workspaces/{id}/mcp/refresh-tools",
            post(mcp_refresh_tools),
        )
        .route(
            "/v1/workspaces/{id}/mcp/read-resource",
            post(mcp_read_resource),
        )
        .route("/v1/workspaces/{id}/mcp/prompts", get(mcp_prompts))
        .route("/v1/workspaces/{id}/mcp/get-prompt", post(mcp_get_prompt))
        .route("/v1/workspaces/{id}/mcp/states", get(mcp_states))
        .route(
            "/v1/workspaces/{id}/mcp/pending-auth",
            get(mcp_pending_auth),
        )
        .route("/v1/workspaces/{id}/mcp/auth-url", get(mcp_auth_url))
        .route("/v1/workspaces/{id}/mcp/auth", post(mcp_auth))
        .route(
            "/v1/workspaces/{id}/mcp/refresh-prompts",
            post(mcp_refresh_prompts),
        )
        .route(
            "/v1/workspaces/{id}/mcp/refresh-resources",
            post(mcp_refresh_resources),
        )
        .route(
            "/v1/workspaces/{id}/mcp/docker/enable",
            post(mcp_docker_enable),
        )
        .route(
            "/v1/workspaces/{id}/mcp/docker/disable",
            post(mcp_docker_disable),
        )
        .route(
            "/v1/workspaces/{id}/mcp/disabled",
            get(mcp_servers_disabled).post(mcp_set_server_disabled),
        )
        .route("/v1/workspaces/{id}/mcp/enabled", get(mcp_servers_enabled))
        .route(
            "/v1/workspaces/{id}/mcp/config-disabled",
            post(mcp_set_server_config_disabled),
        )
        .route("/v1/workspaces/{id}/mcp/start", post(mcp_start_server))
        .route("/v1/clients/{client_id}", delete(delete_client))
        // Routes that exist in Go and have no Rust implementation yet stay
        // explicitly 501 rather than falling through to 404: the path is
        // part of the contract, and a client can tell "not ported" from
        // "does not exist". Everything below answers the Go fallback.
        .route("/v1/config", get(get_global_config))
        .route(
            "/v1/workspaces/{id}/theme",
            get(get_workspace_theme).post(post_workspace_theme),
        )
        .route("/v1/workspaces/{id}/providers", get(get_workspace_providers))
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(
            cross_origin_state,
            cross_origin,
        ))
        .with_state(state)
}

/// Cross-origin guard ported line-for-line from
/// `internal/server/cross_origin.go`'s `crossOriginHandler`:
/// unix/npipe listeners pass through untouched; otherwise the Host
/// must be allowed, then Sec-Fetch-Site/Origin must not mark the
/// request cross-origin. Browsers cannot reach a unix socket, so on
/// those transports nothing below runs.
/// Constant-time-ish bearer comparison: length mismatch still
/// compares against a zeroed buffer of the expected length so the
/// common prefix length is not leaked by early exit.
fn bearer_matches(provided: Option<&str>, expected: &str) -> bool {
    let expected = format!("Bearer {expected}");
    let provided = provided.unwrap_or("");
    let mut diff: u8 = if provided.len() == expected.len() {
        0
    } else {
        1
    };
    for i in 0..expected.len() {
        let a = provided.as_bytes().get(i).copied().unwrap_or(0);
        diff |= a ^ expected.as_bytes()[i];
    }
    diff == 0
}

async fn cross_origin(State(state): State<AppState>, req: Request, next: Next) -> Response {
    if state.network == "unix" || state.network == "npipe" {
        return next.run(req).await;
    }
    // Bearer auth (TCP only, when a token is configured) runs before
    // the cross-origin checks so unauthenticated probes learn
    // nothing about host policy.
    if let Some(token) = &state.tcp_token {
        let auth = header_str(req.headers(), &AUTHORIZATION);
        if !bearer_matches(auth.as_deref(), token) {
            return error_response(StatusCode::UNAUTHORIZED, ERR_UNAUTHORIZED);
        }
    }
    let host = header_str(req.headers(), &HOST);
    let host_ref = host.as_deref().unwrap_or("");
    if !state.is_allowed_host(host_ref) {
        eprintln!("Rejected request with an unrecognized Host header host={host_ref}");
        return error_response(StatusCode::FORBIDDEN, ERR_HOST_NOT_ALLOWED);
    }
    if is_cross_origin(&req) {
        let origin = header_str(req.headers(), &ORIGIN).unwrap_or_default();
        let sec_fetch_site = header_str(req.headers(), &HeaderName::from_static("sec-fetch-site"))
            .unwrap_or_default();
        eprintln!("Rejected cross-origin request origin={origin} sec_fetch_site={sec_fetch_site}");
        return error_response(StatusCode::FORBIDDEN, ERR_CROSS_ORIGIN);
    }
    next.run(req).await
}

/// Reports whether a browser marked `req` as sent by a page from
/// another origin. Mirrors `isCrossOrigin` in cross_origin.go: fetch
/// metadata where the browser sends it, Origin for older browsers.
fn is_cross_origin(req: &Request) -> bool {
    let sec_fetch_site = header_str(req.headers(), &HeaderName::from_static("sec-fetch-site"));
    match sec_fetch_site.as_deref() {
        None | Some("") | Some("same-origin") | Some("none") => {}
        Some(_) => return true,
    }
    let Some(origin) = header_str(req.headers(), &ORIGIN) else {
        return false;
    };
    if origin.is_empty() {
        return false;
    }
    let host = header_str(req.headers(), &HOST).unwrap_or_default();
    origin_host(&origin).as_deref() != Some(host.as_str())
}

/// Mirrors Go's `url.validOptionalPort`: the port is either empty or
/// /^:\d*$/ (a bare ":" with no digits is valid).
fn valid_optional_port(port: &str) -> bool {
    if port.is_empty() {
        return true;
    }
    let Some(digits) = port.strip_prefix(':') else {
        return false;
    };
    digits.bytes().all(|b| b.is_ascii_digit())
}

/// Mirrors Go's `url.splitHostPort` + `URL.Hostname()`: split at the
/// last ':' only when what follows is a valid optional port, then
/// strip surrounding brackets iff the result still starts with '['
/// and ends with ']'. If the port is invalid, the entire input is the
/// host and no bracket stripping happens beyond that check — so
/// `[::1]evil` yields `[::1]evil` whole (not `::1`), and `localhost:`
/// (empty port) yields `localhost`.
fn split_host_port(host_port: &str) -> (String, String) {
    let mut host = host_port.to_string();
    let mut port = String::new();
    if let Some(colon) = host.rfind(':')
        && valid_optional_port(&host[colon..])
    {
        port = host[colon + 1..].to_string();
        host.truncate(colon);
    }
    if host.starts_with('[') && host.ends_with(']') && host.len() >= 2 {
        host = host[1..host.len() - 1].to_string();
    }
    (host, port)
}

/// Extracts the hostname from a Host-header-style value, mirroring
/// Go's `(&url.URL{Host: host}).Hostname()` (see `split_host_port`).
fn hostname_of(host: &str) -> String {
    split_host_port(host).0
}

/// Reports whether `s` parses as an IP literal the way Go's
/// `netip.ParseAddr` does for hostnames: plain IPv4/IPv6, or an IPv6
/// scoped zone (`fe80::1%lo`, Go accepts any non-empty zone after the
/// last '%' — Rust's `IpAddr` rejects zones, so strip and validate).
/// IPv4 with a zone is not a Go IP.
fn parse_addr_go(s: &str) -> bool {
    if s.parse::<IpAddr>().is_ok() {
        return true;
    }
    let Some((addr, zone)) = s.rsplit_once('%') else {
        return false;
    };
    !zone.is_empty() && addr.parse::<Ipv6Addr>().is_ok()
}

/// Mirrors Go's `url.parseHost` (scheme == "") for an Origin authority
/// host: bracketed hosts must have a ']' with a valid optional port
/// after it and parse as IPv6 (zone `%25` form accepted); bare hosts
/// with a single ':' must have a valid optional port after it; hosts
/// with multiple colons fall through Go's lenient path (strict colons
/// only for http/https); '%' escapes must be well-formed. Returns
/// false on any Go parse error, which the caller treats as the Go
/// `isCrossOrigin` error arm.
fn parse_host_ok(host: &str) -> bool {
    if host.starts_with('[') {
        return parse_host_bracket_ok(host);
    }
    if host.contains('[') {
        return false;
    }
    match (host.find(':'), host.rfind(':')) {
        (Some(first), Some(last)) if first == last => {
            if !valid_optional_port(&host[first..]) {
                return false;
            }
        }
        (Some(_), Some(_)) => {
            // Multiple colons: Go's non-strict path checks the port
            // after the LAST colon only.
            let last = host.rfind(':').unwrap();
            if !valid_optional_port(&host[last..]) {
                return false;
            }
        }
        _ => {}
    }
    percent_decode(host).is_ok()
}

/// Mirrors Go's `url.parseHost` bracket validation for the authority
/// host in an Origin: a host starting with '[' must have a ']' with a
/// valid optional port after it, the bracketed part must unescape to
/// a valid IPv6 address (zone `%25` form accepted), and unescaping
/// must succeed. Returns false on any Go parse error, which the
/// caller treats as the Go `isCrossOrigin` error arm.
fn parse_host_bracket_ok(host: &str) -> bool {
    let Some(rest) = host.strip_prefix('[') else {
        // Go also rejects a '[' later in the host ("invalid
        // IP-literal" when LastIndex("[") > 0); bracketed forms are
        // the only ones reaching here from bracketed authorities, so
        // a bare host with a mid-string '[' is rejected too.
        return !host.contains('[');
    };
    let Some(close) = rest.rfind(']') else {
        return false;
    };
    let colon_port = &rest[close + 1..];
    if !valid_optional_port(colon_port) {
        return false;
    }
    let inner = &rest[..close];
    // Go unescapes the bracketed host (encodeHost) with the `%25`
    // zone split handled specially: "%25" decodes to '%' so the zone
    // separator survives, then netip-parse (Go rejects bracketed
    // IPv4-literals, zone form accepted).
    let Ok(decoded) = percent_decode(inner) else {
        return false;
    };
    let decoded = decoded.replace("%25", "%");
    decoded.parse::<Ipv6Addr>().is_ok() || parse_addr_go(&decoded)
}

/// Percent-decodes a host component, mirroring Go's `unescape(...,
/// encodeHost)`: '%' must be followed by two hex digits. Returns Err
/// on a malformed escape.
fn percent_decode(s: &str) -> Result<String, ()> {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(());
            }
            let hi = hex_val(bytes[i + 1]).ok_or(())?;
            let lo = hex_val(bytes[i + 2]).ok_or(())?;
            out.push(hi * 16 + lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Extracts the `Host` (with userinfo stripped) from an Origin header
/// value, mirroring Go's `url.Parse(origin)` + `parseAuthority`:
/// the authority is introduced by `//` after an optional scheme, or
/// at the start (scheme-relative `//localhost`); userinfo before the
/// last '@' is dropped; the authority ends at '/', '?' or '#'.
/// Returns None when Go would report a parse error or an empty Host,
/// which the caller treats as cross-origin (the Go error arm).
fn origin_host(origin: &str) -> Option<String> {
    let rest = match origin.split_once("://") {
        Some((_, after)) => after,
        None => origin.strip_prefix("//")?,
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..end];
    let host_part = match authority.rfind('@') {
        Some(at) => &authority[at + 1..],
        None => authority,
    };
    if host_part.is_empty() {
        return None;
    }
    if !parse_host_ok(host_part) {
        return None;
    }
    Some(host_part.to_string())
}

fn header_str(headers: &axum::http::HeaderMap, name: &HeaderName) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_string)
}

#[derive(Debug, Deserialize, Default)]
struct ClientIdQuery {
    #[serde(default, rename = "client_id")]
    client_id: String,
}

/// `config.Scope` on the wire: Go marshals the int enum.
fn valid_scope(scope: i64) -> bool {
    matches!(scope, 0 | 1)
}

/// Go `maxHostThemeBody` (`internal/server/theme.go:14`): a complete theme
/// is a few KiB; the cap keeps a hostile body from being buffered.
const MAX_HOST_THEME_BODY: usize = 64 << 10;

/// `GET /v1/config` — Go `handleGetConfig` (`internal/server/proto.go:66`)
/// marshals `backend.Config()`, a `*config.ConfigStore`. Every field of that
/// struct is unexported and it has no `MarshalJSON`, so Go's response body is
/// the empty object. The differential suite pins that agreement; the
/// per-workspace `…/config` endpoint is the one that carries configuration.
async fn get_global_config() -> Response {
    json_response(StatusCode::OK, &serde_json::json!({}))
}

/// `GET …/providers` — Go `handleGetWorkspaceProviders`
/// (`internal/server/proto.go:199`): `config.Providers(ws.Cfg.Config())`,
/// Hyper's provider first and then the Catwalk catalog, served from the
/// cache or the embedded copy (`CRUSH_DISABLE_PROVIDER_AUTO_UPDATE`). The
/// workspace lookup 404s before any catalog work, as in Go.
async fn get_workspace_providers(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.provider_catalog(&id) {
        Ok(catalog) => json_response(StatusCode::OK, &Value::Array(catalog)),
        Err(e) => registry_err_response(e),
    }
}

/// `GET …/theme` — Go `handleGetWorkspaceTheme`
/// (`internal/server/theme.go:19`). A `null` theme means none is set.
async fn get_workspace_theme(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.get_host_theme(&id) {
        Ok(st) => json_response(StatusCode::OK, &st),
        Err(e) => registry_err_response(e),
    }
}

/// `POST …/theme` — Go `handlePostWorkspaceTheme`
/// (`internal/server/theme.go:30`). The order of checks is Go's:
/// body cap (413), JSON decode (400), missing `theme` key (400 with the
/// explicit-null hint), theme decode (400), then validation in the
/// registry (400 naming every bad color or the unresolvable base). A `null`
/// theme clears it. An unknown key is ignored, not an error, so a host
/// written for a newer Crush keeps working.
async fn post_workspace_theme(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let bytes = match axum::body::to_bytes(req.into_body(), MAX_HOST_THEME_BODY).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "theme request is too large",
            );
        }
    };
    let raw: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    let Some(object) = raw.as_object() else {
        // A non-object body fails Go's decode into the request struct.
        return error_response(StatusCode::BAD_REQUEST, "failed to decode request");
    };
    let Some(theme_value) = object.get("theme") else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "missing theme; send {\"theme\": null} to clear it",
        );
    };
    let theme: Option<proto::HostTheme> = match serde_json::from_value(theme_value.clone()) {
        Ok(theme) => theme,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    match state.registry.set_host_theme(&id, theme) {
        Ok((st, changed)) => {
            if changed {
                publish_host_theme(&state, &id, &st);
            }
            json_response(StatusCode::OK, &st)
        }
        Err(e) => registry_err_response(e),
    }
}

/// Publishes one `host_theme` event: `updated` when a theme was set,
/// `deleted` when it was cleared (Go `SetHostTheme`'s `SendEvent`).
fn publish_host_theme(state: &AppState, workspace_id: &str, st: &proto::HostThemeState) {
    let event_type = if st.theme.is_none() {
        events::event_type::DELETED
    } else {
        events::event_type::UPDATED
    };
    let payload = serde_json::to_value(st).unwrap_or(Value::Null);
    state.broker.publish(
        workspace_id,
        events::payload_type::HOST_THEME,
        event_type,
        payload,
    );
}

#[derive(Debug, Deserialize)]
struct ConfigSetRequest {
    #[serde(default)]
    scope: i64,
    #[serde(default)]
    key: String,
    #[serde(default)]
    value: Value,
}

#[derive(Debug, Deserialize)]
struct ConfigRemoveRequest {
    #[serde(default)]
    scope: i64,
    #[serde(default)]
    key: String,
}

/// `proto.AgentInitRequest`: whether the attaching client is
/// interactive. Recorded on the workspace supervisor at init
/// (first init wins, as in Go): a non-interactive client's
/// subagent calls block inline instead of backgrounding.
#[derive(Debug, Deserialize, Default)]
struct AgentInitRequest {
    #[serde(default)]
    interactive: bool,
}

/// `proto.AgentSetMainRequest` body.
#[derive(Debug, Deserialize)]
struct AgentSetMainRequest {
    #[serde(default, rename = "agent_id")]
    agent_id: String,
}

/// Query for `GET .../agent/default-small-model`.
#[derive(Debug, Deserialize, Default)]
struct DefaultSmallModelQuery {
    #[serde(default, rename = "provider_id")]
    provider_id: String,
}

/// `proto.SessionNote` body.
#[derive(Debug, Deserialize)]
struct SessionNoteRequest {
    #[serde(default)]
    text: String,
}

/// `proto.MCPNameRequest` body.
#[derive(Debug, Deserialize, Default)]
struct McpNameRequest {
    #[serde(default)]
    name: String,
}

/// `proto.MCPSetServerDisabledRequest` body.
#[derive(Debug, Deserialize, Default)]
struct McpSetServerDisabledRequest {
    #[serde(default)]
    name: String,
    #[serde(default)]
    disabled: bool,
}

/// `proto.MCPReadResourceRequest` body.
#[derive(Debug, Deserialize, Default)]
struct McpReadResourceRequest {
    #[serde(default)]
    name: String,
    #[serde(default)]
    uri: String,
}

/// `proto.MCPGetPromptRequest` body. `args` is
/// `map[string]string` in Go, so non-string values fail the
/// decode (400), exactly as here.
#[derive(Debug, Deserialize, Default)]
struct McpGetPromptRequest {
    #[serde(default, rename = "client_id")]
    client_id: String,
    #[serde(default, rename = "prompt_id")]
    prompt_id: String,
    #[serde(default)]
    args: BTreeMap<String, String>,
}

/// Query for `GET .../mcp/auth-url`.
#[derive(Debug, Deserialize, Default)]
struct McpAuthUrlQuery {
    #[serde(default)]
    name: String,
}

#[derive(Debug, Deserialize)]
struct ConfigModelRequest {
    #[serde(default)]
    scope: i64,
    #[serde(default, rename = "model_type")]
    model_type: String,
    #[serde(default)]
    model: proto::SelectedModel,
}

/// `proto.ConfigProviderKeyRequest` core fields: `kind` selects
/// how the raw `api_key` JSON decodes (`string` or `oauth`),
/// mirroring Go's `APIKeyKind`. The `api_key` member itself is not
/// decoded here: Go carries it as `json.RawMessage`, where an
/// absent field (nil message, fails both kinds' unmarshal) differs
/// from an explicit `"api_key":null` (present message, unmarshals
/// to the zero value). The handler therefore decodes the body as a
/// raw `Value` first and reads `api_key` presence off it.
/// `proto.ConfigRefreshOAuthRequest` (`internal/proto/requests.go:84`):
/// `{scope, provider_id}` — the stored token comes from the snapshot,
/// so no credential field rides the wire.
#[derive(Debug, Deserialize)]
struct ConfigRefreshOAuthRequest {
    /// Decoded for type parity only (a non-integer fails the body
    /// decode); the value itself is never range-checked — see the
    /// handler's scope note.
    #[serde(default, rename = "scope")]
    _scope: i64,
    #[serde(default, rename = "provider_id")]
    provider_id: String,
}

#[derive(Debug, Deserialize)]
struct ConfigProviderKeyRequest {
    /// Decoded for type parity only (a non-integer fails the body
    /// decode); the value itself is never range-checked — see the
    /// handler's scope note.
    #[serde(default, rename = "scope")]
    _scope: i64,
    #[serde(default, rename = "provider_id")]
    provider_id: String,
    #[serde(default)]
    kind: String,
}

/// `oauth.Token` wire shape (`internal/oauth/token.go:29`), used
/// only to validate an oauth-kind payload the way Go's
/// `json.Unmarshal` into `oauth.Token` does: a wrong-typed known
/// field is a decode error, an explicit `null` on a known field is
/// a no-op zero value (hence the `Option`s), and unknown fields are
/// ignored by both decoders. The stored snapshot value is the
/// payload verbatim, so only `access_token` is ever read back.
#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct OAuthTokenWire {
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    id_token: Option<String>,
    #[serde(default)]
    account_id: Option<String>,
    #[serde(default)]
    expires_in: Option<i64>,
    #[serde(default)]
    expires_at: Option<i64>,
    #[serde(default)]
    client: Option<OAuthClientWire>,
}

/// `oauth.OAuthClient` (`internal/oauth/token.go:20`): typed so a
/// non-object `client` (or a wrong-typed client field) fails the
/// oauth decode as Go's `*OAuthClient` unmarshal does, while an
/// explicit `null` client or client field stays a zero value.
#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct OAuthClientWire {
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    client_secret: Option<String>,
    #[serde(default)]
    auth_url: Option<String>,
    #[serde(default)]
    token_url: Option<String>,
    #[serde(default)]
    auth_style: Option<i64>,
}

/// Go `%q` quoting for a string (`strconv.Quote`): double-quoted
/// with Go escapes — `\"`, `\\`, `\n`, `\r`, `\t`, `\xNN` for
/// control bytes (where Rust's `{:?}` would emit `\u{…}`),
/// `\uXXXX`/`\UXXXXXXXX` for other non-printable runes, printable
/// runes as-is. Used by `unsupported api key kind %q`.
fn go_quote(value: &str) -> String {
    crush_supervisor::oauth_exchange::go_quote_str(value)
}

/// `ConfigProviderKeyRequest.DecodeAPIKey`
/// (`internal/proto/requests.go:64`): string kind decodes a JSON
/// string, oauth kind an `oauth.Token`; any other kind is
/// `unsupported api key kind %q`. Error texts keep Go's prefixes
/// (`decode api key string: …`, `decode api key oauth token: …`);
/// the wrapped detail is this decoder's, where Go wraps
/// `encoding/json`'s. `api_key` presence is the caller's raw
/// extraction: `None` is an absent field (Go's nil `RawMessage`,
/// which fails both kinds' unmarshal), while an explicit JSON
/// `null` arrives as `Some(Value::Null)` and decodes to Go's zero
/// value (empty string / zero token, which Go marshals back as
/// the always-present token fields).
fn decode_provider_credential(
    kind: &str,
    api_key: Option<Value>,
) -> Result<ProviderCredential, String> {
    match kind {
        "string" => {
            let Some(value) = api_key else {
                return Err("decode api key string: unexpected end of JSON input".to_string());
            };
            if value.is_null() {
                return Ok(ProviderCredential::ApiKey(String::new()));
            }
            serde_json::from_value::<String>(value)
                .map(ProviderCredential::ApiKey)
                .map_err(|e| format!("decode api key string: {e}"))
        }
        "oauth" => {
            let Some(value) = api_key else {
                return Err("decode api key oauth token: unexpected end of JSON input".to_string());
            };
            if value.is_null() {
                return Ok(ProviderCredential::OAuth {
                    token: serde_json::json!({
                        "access_token": "",
                        "expires_in": 0,
                        "expires_at": 0,
                    }),
                    access_token: String::new(),
                });
            }
            let wire: OAuthTokenWire = serde_json::from_value(value.clone())
                .map_err(|e| format!("decode api key oauth token: {e}"))?;
            Ok(ProviderCredential::OAuth {
                token: value,
                access_token: wire.access_token.unwrap_or_default(),
            })
        }
        other => Err(format!("unsupported api key kind {}", go_quote(other))),
    }
}

fn registry_err_response(err: RegistryError) -> Response {
    let (status, message) = match &err {
        RegistryError::Closing => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()),
        RegistryError::PathRequired => (StatusCode::BAD_REQUEST, err.to_string()),
        RegistryError::InvalidClientId => (StatusCode::BAD_REQUEST, err.to_string()),
        RegistryError::ClientRetired => (StatusCode::FORBIDDEN, err.to_string()),
        RegistryError::ChannelMismatch | RegistryError::PromptMismatch => {
            (StatusCode::CONFLICT, err.to_string())
        }
        RegistryError::NotFound | RegistryError::SessionNotFound => {
            (StatusCode::NOT_FOUND, err.to_string())
        }
        RegistryError::ClientNotAttached => (StatusCode::CONFLICT, err.to_string()),
        RegistryError::Db(msg) | RegistryError::Io(msg) => {
            (StatusCode::INTERNAL_SERVER_ERROR, msg.clone())
        }
        RegistryError::InvalidConfig(msg) => (StatusCode::BAD_REQUEST, msg.clone()),
        RegistryError::InvalidTheme(msg) => (
            StatusCode::BAD_REQUEST,
            format!("invalid host theme: {msg}"),
        ),
    };
    error_response(status, &message)
}

fn json_response<T: serde::Serialize>(status: StatusCode, value: &T) -> Response {
    let body = serde_json::to_string(value).expect("response serializes");
    let mut res = Response::new(Body::from(body));
    *res.status_mut() = status;
    res.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    res
}

async fn read_json<T: serde::de::DeserializeOwned>(req: Request) -> Result<T, Response> {
    let bytes = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "failed to decode request"))?;
    serde_json::from_slice(&bytes)
        .map_err(|_| error_response(StatusCode::BAD_REQUEST, "failed to decode request"))
}

async fn list_workspaces(State(state): State<AppState>) -> Response {
    json_response(StatusCode::OK, &state.registry.list())
}

async fn create_workspace(State(state): State<AppState>, req: Request) -> Response {
    let args: proto::Workspace = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    match state.registry.create(args) {
        // The response is the wire view: no agent snapshot, matching Go.
        Ok(ws) => json_response(StatusCode::OK, &wire_workspace(&state, &ws)),
        Err(e) => registry_err_response(e),
    }
}

async fn get_workspace(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    match state.registry.get(&id) {
        Ok(ws) => json_response(StatusCode::OK, &wire_workspace(&state, &ws)),
        Err(e) => registry_err_response(e),
    }
}

/// Re-reads a workspace through the registry to get its wire view, so a
/// response never carries the create request's agent snapshot.
fn wire_workspace(state: &AppState, ws: &proto::Workspace) -> proto::Workspace {
    state.registry.get_wire(&ws.id).unwrap_or_else(|_| {
        let mut fallback = ws.clone();
        fallback.agents = None;
        fallback
    })
}

async fn delete_workspace(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<ClientIdQuery>,
) -> Response {
    if let Some(rejection) = require_client_id(&q) {
        return rejection;
    }
    match state.registry.delete(&id, &q.client_id) {
        Ok(()) => {
            // Once the workspace is actually gone, cancel and
            // evict its login flows: listeners/polls stop (ports
            // freed), a gated finisher aborts before writing,
            // and terminal entries cannot accumulate.
            if state.registry.get(&id).is_err() {
                state.login_flows.cancel_workspace(&id);
            }
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

async fn set_current_session_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<ClientIdQuery>,
    req: Request,
) -> Response {
    if let Some(rejection) = require_client_id(&q) {
        return rejection;
    }
    let body: proto::CurrentSession = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // Go reads client_id from the query; the body only carries the
    // session id.
    match state
        .registry
        .set_current_session(&id, &q.client_id, &body.session_id)
    {
        Ok(changed) => {
            // Go `SetCurrentSession` publishes the changed session to the
            // workspace's client-session broker (`backend.go:1240`), which
            // is what the event stream's connect-time replay and the live
            // stream both carry; a client that re-reports the same session
            // publishes nothing.
            if changed {
                state.broker.publish(
                    &id,
                    events::payload_type::CLIENT_SESSION,
                    events::event_type::UPDATED,
                    serde_json::json!({
                        "client_id": q.client_id,
                        "session_id": body.session_id,
                    }),
                );
            }
            // Republishing matches Go's switch handling: a prompt
            // raised while this client viewed another session is
            // republished now that it views the owning (or root)
            // session, so it becomes visible and answerable. The
            // per-client SSE filter still scopes delivery.
            if !body.session_id.is_empty() {
                state
                    .supervisor_for(&id)
                    .republish_pending_prompts(&body.session_id);
            }
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

async fn get_host_context(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.host_context(&id) {
        Ok(ctx) => json_response(StatusCode::OK, &ctx),
        Err(e) => registry_err_response(e),
    }
}

async fn set_host_context(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let ctx: proto::HostContext = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    match state.registry.set_host_context(&id, ctx) {
        Ok(()) => Response::new(Body::empty()),
        Err(e) => registry_err_response(e),
    }
}

async fn get_config(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    match state.registry.get(&id) {
        Ok(ws) => {
            let cfg = ws
                .config
                .unwrap_or_else(|| Value::Object(Default::default()));
            json_response(StatusCode::OK, &crush_supervisor::workspace::wire_config(&cfg))
        }
        Err(e) => registry_err_response(e),
    }
}

async fn post_config_set(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: ConfigSetRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !valid_scope(body.scope) {
        return error_response(StatusCode::BAD_REQUEST, "invalid scope");
    }
    match state
        .registry
        .config_apply_set_at(&id, Some(body.scope), &body.key, body.value)
    {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

async fn post_config_remove(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: ConfigRemoveRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !valid_scope(body.scope) {
        return error_response(StatusCode::BAD_REQUEST, "invalid scope");
    }
    match state
        .registry
        .config_apply_remove_at(&id, Some(body.scope), &body.key)
    {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

async fn post_config_model(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: ConfigModelRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !valid_scope(body.scope) {
        return error_response(StatusCode::BAD_REQUEST, "invalid scope");
    }
    if body.model_type.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "model_type is required");
    }
    let value = match serde_json::to_value(&body.model) {
        Ok(v) => v,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    match state
        .registry
        .config_apply_model_at(&id, Some(body.scope), &body.model_type, &value)
    {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

async fn post_config_provider_key(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    // Go validation order (`handlePostWorkspaceConfigProviderKey`,
    // `internal/server/config.go:83`): decode the body (400
    // "failed to decode request"), then `DecodeAPIKey` (400 with
    // its text), then the backend op (workspace lookup 404s there,
    // before any scope handling — `internal/backend/config.go:198`).
    //
    // The body decodes as a raw `Value` first so `api_key`
    // *presence* survives: Go's `json.RawMessage` distinguishes an
    // absent field (nil, fails both kinds' unmarshal) from an
    // explicit `"api_key":null` (unmarshals to the zero value),
    // which a typed `Option<Value>` field would collapse. The
    // typed core decode then reproduces Go's body-decode failures
    // (e.g. a non-integer `scope` fails the whole decode).
    let raw: Value = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let body: ConfigProviderKeyRequest = match serde_json::from_value(raw.clone()) {
        Ok(v) => v,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    let api_key = raw.get("api_key").cloned();
    let credential = match decode_provider_credential(&body.kind, api_key) {
        Ok(c) => c,
        Err(msg) => return error_response(StatusCode::BAD_REQUEST, &msg),
    };
    // Scope mirrors Go exactly for this endpoint: `config.Scope`
    // is a plain int with no unmarshal validation
    // (`internal/config/scope.go:6`), and `configPath`
    // (`store.go:373`) routes every non-`ScopeWorkspace` (1) int to
    // the global file — so `scope:99` writes and answers 200, and
    // an unknown workspace 404s in the op regardless of scope.
    // Both scopes land in the one snapshot here (documented
    // accepted divergence); a *non-integer* scope already failed
    // the body decode above. The sibling config endpoints keep
    // their `valid_scope` 400 (pre-existing divergence, unchanged).
    //
    // The oauth branch takes the ONE shared per-provider refresh
    // lock here, async (this handler is the async context; the sync
    // registry write must not block on it), held across the write —
    // the same lock instance the refresh-oauth exchange holds, so
    // the two credential writers exclude each other exactly as Go's
    // `withRefreshLock` flock does. Probe order is preserved: the
    // registry op 404s an unknown workspace *after* the decode
    // steps above, as Go's backend does; the guard is simply taken
    // before the op runs (Go takes its flock inside the store op,
    // after the backend's `GetWorkspace`).
    let refresh_lock_arc;
    let _refresh_guard = match &credential {
        ProviderCredential::OAuth { .. } => {
            refresh_lock_arc = state.registry.refresh_lock_for(&body.provider_id);
            Some(refresh_lock_arc.lock().await)
        }
        ProviderCredential::ApiKey(_) => None,
    };
    match state
        .registry
        .config_apply_provider_key(&id, &body.provider_id, credential)
    {
        Ok(()) => {
            // Success-only side effects, mirroring Go's
            // `Backend.SetProviderAPIKey` (`internal/backend/config.go:197`):
            // signal auth completion, then publish `config_changed`.
            // The supervisor has no `WaitForTokenChange` re-auth
            // waiter (Go's sits in the agent coordinator's
            // interactive-reauth path) yet, so the publish is the
            // whole signal here.
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

/// [`RefreshOutcome`] → HTTP response. Publish-on-success stays
/// the caller's job; `Ok` here is the empty 200 the handler then
/// publishes over. Persist failures keep their typed status via
/// `registry_err_response`, message carrying the Go
/// `failed to persist refreshed token: ` wrap.
fn refresh_outcome_response(outcome: RefreshOutcome) -> Response {
    match outcome {
        RefreshOutcome::Ok => Response::new(Body::empty()),
        RefreshOutcome::WorkspaceNotFound => {
            error_response(StatusCode::NOT_FOUND, "workspace not found")
        }
        RefreshOutcome::Failed(msg) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg),
        RefreshOutcome::Persist(err) => {
            let wrapped = match &err {
                RegistryError::InvalidConfig(msg) => RegistryError::InvalidConfig(format!(
                    "failed to persist refreshed token: {msg}"
                )),
                RegistryError::Db(msg) => {
                    RegistryError::Db(format!("failed to persist refreshed token: {msg}"))
                }
                // A unit variant carries no message to wrap; keep
                // its typed status (a NotFound mid-write-back is a
                // workspace deleted between read and write — still
                // a 404).
                RegistryError::NotFound => RegistryError::NotFound,
                other => RegistryError::Db(format!("failed to persist refreshed token: {other}")),
            };
            registry_err_response(wrapped)
        }
    }
}

/// One refresh-oauth attempt (the supervised flight task body):
/// read the stored refresh token, run the provider exchange, write
/// the new token back — the whole cycle under the ONE shared
/// per-provider refresh lock (Go holds its cross-process flock
/// across the same cycle, `refreshOAuthTokenLocked` `store.go:899`;
/// here the lock is in-process only, see `Registry::refresh_lock_for`).
/// Nothing is written on entry/exchange error paths; the handler
/// publishes only after a shared `Ok`.
async fn run_refresh_oauth_exchange(
    registry: &Registry,
    workspace_id: &str,
    provider_id: &str,
) -> RefreshOutcome {
    let lock = registry.refresh_lock_for(provider_id);
    let _guard = lock.lock().await;
    let refresh_token = match registry.config_oauth_refresh_token(workspace_id, provider_id) {
        Ok(t) => t,
        Err(RefreshOAuthError::WorkspaceNotFound) => return RefreshOutcome::WorkspaceNotFound,
        Err(e) => return RefreshOutcome::Failed(e.to_string()),
    };
    let token =
        match crush_supervisor::oauth_exchange::exchange_with_provider(provider_id, &refresh_token)
            .await
        {
            Ok(t) => t,
            Err(inner) => {
                return RefreshOutcome::Failed(format!(
                    "failed to refresh OAuth token for provider {provider_id}: {inner}"
                ));
            }
        };
    match registry.config_apply_refreshed_token(workspace_id, provider_id, &token) {
        Ok(()) => RefreshOutcome::Ok,
        Err(e) => RefreshOutcome::Persist(e),
    }
}

async fn post_config_refresh_oauth(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    // Go validation order (`handlePostWorkspaceConfigRefreshOAuth`,
    // `internal/server/config.go:119`): decode the body (400
    // "failed to decode request"), then the backend op (workspace
    // lookup 404s there, before any scope handling —
    // `internal/backend/config.go:225`). A non-integer `scope`
    // fails the body decode, exactly as Go's `config.Scope` int
    // decode does; an out-of-range integer is accepted (plain int,
    // no unmarshal validation) and lands in the one snapshot —
    // the T1 provider-key ruling for this endpoint too. Both
    // scopes write the single snapshot (documented divergence).
    let body: ConfigRefreshOAuthRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // In-process single-flight (Go `refreshSF.Do`, `store.go:888`):
    // concurrent calls for the same (workspace, scope, provider)
    // share one exchange; the leader publishes the shared outcome
    // and every caller maps it the same way.
    //
    // The leader runs the attempt in a *supervised* task that
    // outlives the leader's own handler future: a leader client
    // disconnecting mid-exchange does NOT cancel the exchange for
    // joiners (Go's `singleflight.Do` has no abandonment path at
    // all — the caller's goroutine runs the fn to completion). The
    // task publishes its outcome into the shared cell and removes
    // the map entry on every exit path — normal completion, panic,
    // or abort (a finisher awaiting the JoinHandle converts panic /
    // cancellation into a shared `Err` outcome) — so joiners always
    // wake and the key is always freed. The detached leader caller
    // simply observes its own disconnect; joiners and later callers
    // see the completed attempt (or start a fresh flight).
    let scope = body._scope;
    let (cell, is_leader) = state
        .registry
        .refresh_flight_begin(&id, scope, &body.provider_id);
    if is_leader {
        let registry = state.registry.clone();
        let ws_id = id.clone();
        let provider_id = body.provider_id.clone();
        let cell_t = cell.clone();
        tokio::spawn(async move {
            let join = tokio::spawn({
                let registry = registry.clone();
                let ws_id = ws_id.clone();
                let provider_id = provider_id.clone();
                async move { run_refresh_oauth_exchange(&registry, &ws_id, &provider_id).await }
            });
            let outcome = match join.await {
                Ok(outcome) => outcome,
                Err(e) if e.is_panic() => RefreshOutcome::Failed(
                    "failed to refresh OAuth token for provider (exchange panicked)".to_string(),
                ),
                Err(_) => RefreshOutcome::Failed("refresh attempt lost".to_string()),
            };
            registry.refresh_flight_finish(&ws_id, scope, &provider_id, &cell_t, outcome);
        });
    }
    let outcome = cell.wait_result().await;
    match outcome {
        RefreshOutcome::Ok => {
            // Success-only side effect, mirroring Go's
            // `Backend.RefreshOAuthToken` (`internal/backend/config.go:224`):
            // publish `config_changed` (Go also signals auth
            // completion; the supervisor has no re-auth waiter yet —
            // same publish-only note as provider-key). No publish
            // and no writes on error (`handleError` 500 texts above).
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        other => refresh_outcome_response(other),
    }
}

/// `POST …/config/import-copilot` (Go
/// `handlePostWorkspaceConfigImportCopilot`,
/// `internal/server/config.go:108`; route
/// `internal/server/endpoints.go:552`). The handler takes no body
/// (Go decodes none; the client posts empty).
///
/// Go flow (`ConfigStore.ImportCopilot`, `internal/config/store.go:1292`,
/// behind backend `ImportCopilot`, `internal/backend/config.go:211`):
/// unknown workspace 404s first (`handleError` on
/// `ErrWorkspaceNotFound`); an already-configured copilot credential
/// (`providers.copilot.api_key`/`oauth` in scope) short-circuits to
/// not-found; the disk GitHub token
/// (`oauth_exchange::copilot_refresh_token_from_disk`) is minted through the
/// copilot exchange — any failure is logged there and answered
/// not-found; on success the token is stored through the
/// `SetProviderAPIKey` oauth branch (oauth write + `api_key`
/// mirror for copilot; Go writes both fields again afterwards and
/// merely logs a failure there, so the one atomic snapshot write
/// here carries the same net effect) under the shared per-provider
/// refresh lock, exactly as the item-1 provider-key oauth write.
/// `SetupGitHubCopilot` header stamping needs no snapshot write:
/// resolution merges the copilot headers from oauth presence.
///
/// Response is always 200 `{token, success}` (Go
/// `proto.ImportCopilotResponse`, no omitempty: `token:null` when
/// none) except the workspace 404. `config_changed` publishes only
/// when the import landed (`ok`), Go backend parity — including
/// Go's odd arm where the exchange succeeded but the store write
/// failed: that answers `{token: <minted token>, success: false}`
/// with no publish (`store.go:1310`).
async fn post_config_import_copilot(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let not_found = || {
        json_response(
            StatusCode::OK,
            &serde_json::json!({ "token": null, "success": false }),
        )
    };
    let already_configured = match state.registry.config_has_copilot_credential(&id) {
        Ok(v) => v,
        Err(e) => return registry_err_response(e),
    };
    if already_configured {
        return not_found();
    }
    let Some(disk_token) = crush_supervisor::oauth_exchange::copilot_refresh_token_from_disk()
    else {
        return not_found();
    };
    let token = match crush_supervisor::oauth_exchange::exchange_with_provider(
        "copilot",
        &disk_token,
    )
    .await
    {
        Ok(t) => t,
        Err(_) => return not_found(),
    };
    let access_token = token
        .get("access_token")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    // The oauth-branch store write takes the ONE shared per-provider
    // refresh lock (Go `withRefreshLock` inside the token branch of
    // `SetProviderAPIKey`), held across the write only — Go runs the
    // guard, disk read, and exchange outside the lock.
    let lock = state.registry.refresh_lock_for("copilot");
    let _guard = lock.lock().await;
    match state.registry.config_apply_provider_key(
        &id,
        "copilot",
        ProviderCredential::OAuth {
            token: token.clone(),
            access_token,
        },
    ) {
        Ok(()) => {
            publish_config_changed(&state, &id);
            json_response(
                StatusCode::OK,
                &serde_json::json!({ "token": token, "success": true }),
            )
        }
        Err(_) => json_response(
            StatusCode::OK,
            &serde_json::json!({ "token": token, "success": false }),
        ),
    }
}

/// `POST …/login/{provider}` body: `{force}` (Go `--force`
/// semantics: skip the already-logged-in short-circuit).
#[derive(Debug, Deserialize, Default)]
struct LoginInitiateRequest {
    #[serde(default)]
    force: bool,
}

/// `POST …/login/{provider}/code` body (Grok paste fallback).
#[derive(Debug, Deserialize, Default)]
struct LoginCodeRequest {
    #[serde(default)]
    code: String,
}

/// Maps a [`LoginError`] to its HTTP shape. All login routes sit
/// behind the same cross-origin/bearer middleware as every other
/// route (TCP bearer when configured, identity on unix sockets).
fn login_error_response(err: LoginError) -> Response {
    match err {
        LoginError::WorkspaceNotFound => {
            error_response(StatusCode::NOT_FOUND, "workspace not found")
        }
        LoginError::AlreadyInProgress(provider) => error_response(
            StatusCode::CONFLICT,
            &format!("login already in progress for provider {provider}"),
        ),
        LoginError::HyperUnsupported => error_response(
            StatusCode::NOT_IMPLEMENTED,
            "hyper login is not supported by the Rust supervisor; Hyper login runs in the Go client",
        ),
        LoginError::UnknownPlatform(arg) => {
            error_response(StatusCode::BAD_REQUEST, &format!("unknown platform: {arg}"))
        }
        LoginError::NoFlow(provider) => error_response(
            StatusCode::NOT_FOUND,
            &format!("no login in progress for provider {provider}"),
        ),
        LoginError::BadRequest(msg) => error_response(StatusCode::BAD_REQUEST, &msg),
        LoginError::Upstream(msg) => error_response(StatusCode::BAD_GATEWAY, &msg),
    }
}

/// `POST /v1/workspaces/{id}/login/{provider}`: initiate a login
/// flow (copilot device, openai browser callback, grok browser
/// with device fallback). Hyper answers 501 (Go in-process flow
/// in every mode — task-4 builder ruling).
async fn post_login_initiate(
    State(state): State<AppState>,
    AxumPath((id, provider)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: LoginInitiateRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    match state.login_flows.initiate(&id, &provider, body.force).await {
        Ok(resp) => json_response(StatusCode::OK, &resp),
        Err(e) => login_error_response(e),
    }
}

/// `GET /v1/workspaces/{id}/login/{provider}`: poll flow status.
async fn get_login_status(
    State(state): State<AppState>,
    AxumPath((id, provider)): AxumPath<(String, String)>,
) -> Response {
    match state.login_flows.status(&id, &provider).await {
        Ok(resp) => json_response(StatusCode::OK, &resp),
        Err(e) => login_error_response(e),
    }
}

/// `POST /v1/workspaces/{id}/login/{provider}/cancel`: abandon.
async fn post_login_cancel(
    State(state): State<AppState>,
    AxumPath((id, provider)): AxumPath<(String, String)>,
) -> Response {
    match state.login_flows.cancel(&id, &provider).await {
        Ok(resp) => json_response(StatusCode::OK, &resp),
        Err(e) => login_error_response(e),
    }
}

/// `POST /v1/workspaces/{id}/login/{provider}/code`: Grok paste.
async fn post_login_code(
    State(state): State<AppState>,
    AxumPath((id, provider)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: LoginCodeRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    match state
        .login_flows
        .complete_with_code(&id, &provider, &body.code)
        .await
    {
        Ok(resp) => json_response(StatusCode::OK, &resp),
        Err(e) => login_error_response(e),
    }
}

async fn delete_client(
    State(state): State<AppState>,
    AxumPath(client_id): AxumPath<String>,
) -> Response {
    match state.registry.retire_client(&client_id) {
        Ok(()) => {
            // Fix round 2: retire removes workspaces left with no
            // clients (auto-close path); cancel + evict the login
            // flows of exactly those workspaces (registry.get
            // errors), mirroring the workspace-delete handler.
            // Surviving workspaces keep their flows untouched.
            for ws_id in state.login_flows.workspace_ids() {
                if state.registry.get(&ws_id).is_err() {
                    state.login_flows.cancel_workspace(&ws_id);
                }
            }
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

fn db_session_to_proto(s: &db::Session, is_busy: bool, attached_clients: i64) -> proto::Session {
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
        is_busy,
        attached_clients,
    }
}

fn db_message_to_proto(m: db::Message) -> proto::Message {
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

async fn list_sessions(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.list_sessions()
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(rows) => {
            let out: Vec<proto::Session> = rows
                .iter()
                .map(|s| {
                    let (busy, attached) = state.registry.session_flags(&id, &s.id);
                    db_session_to_proto(s, busy, attached)
                })
                .collect();
            json_response(StatusCode::OK, &out)
        }
        Err(e) => registry_err_response(e),
    }
}

async fn create_session_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::Session = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // Every Go session carries the directory it runs in: the create
    // request's `directory` when given, otherwise the workspace's base
    // working directory (`App.CreateSession` passes
    // `config.BaseWorkingDir()`). Rust used to store whatever the
    // request had — usually nothing — and Go's `directory` showed up
    // only on one side of the differential.
    let workspace_dir = match state.registry.workspace_path(&id) {
        Ok(path) => path.display().to_string(),
        Err(e) => return registry_err_response(e),
    };
    let sid = if body.id.is_empty() {
        crush_supervisor::workspace::new_uuid()
    } else {
        body.id.clone()
    };
    let params = CreateSessionParams {
        id: sid.clone(),
        parent_session_id: if body.parent_session_id.is_empty() {
            None
        } else {
            Some(body.parent_session_id.clone())
        },
        title: body.title.clone(),
        message_count: body.message_count,
        prompt_tokens: body.prompt_tokens,
        completion_tokens: body.completion_tokens,
        cost: body.cost,
        directory: if body.directory.is_empty() {
            Some(workspace_dir)
        } else {
            Some(body.directory.clone())
        },
    };
    let result = state.registry.with_db(&id, |db| {
        db.create_session(&params)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(s) => {
            let (busy, attached) = state.registry.session_flags(&id, &s.id);
            json_response(StatusCode::OK, &db_session_to_proto(&s, busy, attached))
        }
        Err(e) => registry_err_response(e),
    }
}

async fn get_session_handler(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.get_session(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(Some(s)) => {
            let (busy, attached) = state.registry.session_flags(&id, &s.id);
            json_response(StatusCode::OK, &db_session_to_proto(&s, busy, attached))
        }
        Ok(None) => registry_err_response(RegistryError::NotFound),
        Err(e) => registry_err_response(e),
    }
}

async fn put_session_handler(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: proto::Session = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let existing = match state.registry.with_db(&id, |db| {
        db.get_session(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    }) {
        Ok(Some(s)) => s,
        Ok(None) => return registry_err_response(RegistryError::NotFound),
        Err(e) => return registry_err_response(e),
    };
    let params = UpdateSessionParams {
        id: session_id.clone(),
        parent_session_id: if body.parent_session_id.is_empty() {
            existing.parent_session_id.clone()
        } else {
            Some(body.parent_session_id.clone())
        },
        title: if body.title.is_empty() {
            existing.title.clone()
        } else {
            body.title.clone()
        },
        message_count: body.message_count,
        prompt_tokens: body.prompt_tokens,
        completion_tokens: body.completion_tokens,
        cost: body.cost,
        summary_message_id: if body.summary_message_id.is_empty() {
            existing.summary_message_id.clone()
        } else {
            Some(body.summary_message_id.clone())
        },
        channel: if body.channel.is_empty() {
            existing.channel.clone()
        } else {
            Some(body.channel.clone())
        },
        directory: if body.directory.is_empty() {
            existing.directory.clone()
        } else {
            Some(body.directory.clone())
        },
    };
    let result = state.registry.with_db(&id, |db| {
        db.update_session(&params)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(s) => {
            let (busy, attached) = state.registry.session_flags(&id, &s.id);
            json_response(StatusCode::OK, &db_session_to_proto(&s, busy, attached))
        }
        Err(e) => registry_err_response(e),
    }
}

async fn delete_session_handler(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.delete_session(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(()) => Response::new(Body::empty()),
        Err(e) => registry_err_response(e),
    }
}

async fn list_messages(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.list_messages(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(rows) => {
            let out: Vec<proto::Message> = rows.into_iter().map(db_message_to_proto).collect();
            json_response(StatusCode::OK, &out)
        }
        Err(e) => registry_err_response(e),
    }
}

fn db_file_to_proto(f: db::SessionFile) -> proto::File {
    proto::File {
        id: f.id,
        session_id: f.session_id,
        path: f.path,
        content: f.content,
        version: f.version,
        created_at: f.created_at,
        updated_at: f.updated_at,
    }
}

/// `GET .../sessions/{sid}/history` returns the session's tracked
/// history files (`[]proto.File`), mirroring Go's
/// `handleGetWorkspaceSessionHistory` — not messages.
async fn list_session_history(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.list_session_files(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(rows) => {
            let out: Vec<proto::File> = rows.into_iter().map(db_file_to_proto).collect();
            json_response(StatusCode::OK, &out)
        }
        Err(e) => registry_err_response(e),
    }
}

async fn create_message_handler(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: proto::CreateMessageParams = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let parts_json = serde_json::to_string(&body.parts).unwrap_or_else(|_| "[]".to_string());
    let params = db::CreateMessageParams {
        id: crush_supervisor::workspace::new_uuid(),
        session_id: session_id.clone(),
        role: body.role.clone(),
        parts: parts_json,
        model: if body.model.is_empty() {
            None
        } else {
            Some(body.model.clone())
        },
        model_name: if body.model_name.is_empty() {
            None
        } else {
            Some(body.model_name.clone())
        },
        provider: if body.provider.is_empty() {
            None
        } else {
            Some(body.provider.clone())
        },
        is_summary_message: 0,
    };
    let result = state.registry.with_db(&id, |db| {
        db.create_message(&params)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(m) => json_response(StatusCode::OK, &db_message_to_proto(m)),
        Err(e) => registry_err_response(e),
    }
}

/// `POST /v1/workspaces/{id}/agent`: validates, accepts, and
/// dispatches the run detached from this connection, answering
/// 202 immediately (mirrors Go's `handlePostWorkspaceAgent` /
/// `dispatchRun`). The run's terminal event reaches subscribers on
/// the SSE stream; only the explicit cancel endpoint ends it.
async fn post_agent_message(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let msg: proto::AgentMessage = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    if let Err(err) = validate_call(&msg.session_id, &msg.prompt, &msg.attachments) {
        return error_response(StatusCode::BAD_REQUEST, &err.to_string());
    }
    let supervisor = state.supervisor_for(&id);
    if supervisor.workspace_token().is_cancelled() {
        return error_response(StatusCode::CONFLICT, ERR_WORKSPACE_CLOSING);
    }
    let accepted = supervisor.begin_accepted(&msg.session_id);
    let token = supervisor.workspace_token();
    let session_id = msg.session_id.clone();
    let run_id = msg.run_id.clone();
    tokio::spawn(async move {
        supervisor
            .run_accepted(
                &token,
                accepted,
                &session_id,
                &msg.prompt,
                &run_id,
                msg.hidden_user_message,
                msg.attachments,
            )
            .await;
    });
    let mut res = Response::new(Body::empty());
    *res.status_mut() = StatusCode::ACCEPTED;
    res
}

/// `POST /v1/workspaces/{id}/agent/init`: creates the workspace's
/// supervisor on first use; the body is optional.
async fn post_agent_init(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let bytes = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    let mut interactive: Option<bool> = None;
    if !bytes.is_empty() {
        match serde_json::from_slice::<AgentInitRequest>(&bytes) {
            Ok(init) => {
                interactive = Some(init.interactive);
            }
            Err(_) => {
                return error_response(StatusCode::BAD_REQUEST, "failed to decode request");
            }
        }
    }
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let supervisor = state.supervisor_for(&id);
    if let Some(interactive) = interactive {
        supervisor.set_interactive(interactive);
    }
    Response::new(Body::empty())
}

/// `POST /v1/workspaces/{id}/agent/main`: switches the shared main
/// agent. Refused while a run is live (409), as in Go.
async fn post_agent_main(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: AgentSetMainRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let Some(supervisor) = state.peek_supervisor(&id) else {
        return error_response(StatusCode::BAD_REQUEST, ERR_AGENT_NOT_INITIALIZED);
    };
    if supervisor.is_any_busy() {
        return error_response(StatusCode::CONFLICT, ERR_AGENT_BUSY);
    }
    match supervisor.set_main_agent(&body.agent_id) {
        Ok(()) => Response::new(Body::empty()),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

/// `POST /v1/workspaces/{id}/agent/update`: reloads the agent model
/// configuration (Go `UpdateAgent` -> coordinator `UpdateModels`).
/// The Rust supervisor resolves providers per run from the synced
/// config snapshot, and the config/model endpoints already mutated
/// that snapshot, so there is nothing to reload: success is 200
/// once an agent was initialized, mirroring Go's
/// missing-coordinator error before init.
async fn post_agent_update(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    if state.peek_supervisor(&id).is_none() {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "agent configuration is missing",
        );
    }
    Response::new(Body::empty())
}

/// `GET /v1/workspaces/{id}/agent/default-small-model?provider_id=...`:
/// the configured small model for the provider, else the large
/// model. Go additionally resolves catalogued providers' default
/// small model via the Catwalk catalog; the supervisor has no
/// catalog snapshot, so the configured-models fallback (Go's own
/// unknown-provider path) is the port.
async fn get_agent_default_small_model(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<DefaultSmallModelQuery>,
) -> Response {
    let ws = match state.registry.get(&id) {
        Ok(ws) => ws,
        Err(_) => return registry_err_response(RegistryError::NotFound),
    };
    let selected = |kind: &str| -> Option<proto::SelectedModel> {
        ws.config
            .as_ref()?
            .get("models")?
            .as_object()?
            .get(kind)
            .and_then(|v| serde_json::from_value::<proto::SelectedModel>(v.clone()).ok())
    };
    let model = match selected("small") {
        Some(small) if small.provider == q.provider_id => small,
        _ => selected("large").unwrap_or_default(),
    };
    json_response(StatusCode::OK, &model)
}

/// `GET /v1/workspaces/{id}/agent`: model/busy/main-agent info. A
/// workspace with no supervisor yet reports the zero info, exactly
/// as Go does before its coordinator exists.
async fn get_agent_info(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let Some(supervisor) = state.peek_supervisor(&id) else {
        return json_response(StatusCode::OK, &proto::AgentInfo::default());
    };
    let model_cfg = state
        .registry
        .get(&id)
        .ok()
        .and_then(|ws| ws.config)
        .and_then(|cfg| {
            cfg.get("models")
                .and_then(Value::as_object)
                .and_then(|models| models.get("large").cloned())
        })
        .and_then(|v| serde_json::from_value::<proto::SelectedModel>(v).ok())
        .unwrap_or_default();
    let info = proto::AgentInfo {
        is_busy: supervisor.is_any_busy(),
        is_ready: true,
        model: proto::Model::default(),
        model_cfg,
        main_agent: supervisor.main_agent(),
    };
    json_response(StatusCode::OK, &info)
}

/// `GET .../agent/sessions/{sid}`: the session with its computed
/// busy flag.
async fn get_agent_session(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let result = state.registry.with_db(&id, |db| {
        db.get_session(&session_id)
            .map_err(|e| RegistryError::Db(e.to_string()))
    });
    match result {
        Ok(Some(s)) => {
            let (busy, attached) = state.registry.session_flags(&id, &s.id);
            json_response(StatusCode::OK, &db_session_to_proto(&s, busy, attached))
        }
        Ok(None) => registry_err_response(RegistryError::SessionNotFound),
        Err(e) => registry_err_response(e),
    }
}

/// `POST .../sessions/{sid}/auto-approve`: grants every permission
/// request the session raises from now on, mirroring Go's
/// `handlePostWorkspaceSessionAutoApprove`.
async fn post_session_auto_approve(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    match state.registry.auto_approve_session(&id, &session_id) {
        Ok(()) => {
            // The broker consults the registry set, but record the
            // approval there too so a broker built before the
            // endpoint call (or consulted without the registry)
            // agrees.
            state
                .supervisor_for(&id)
                .permission_broker()
                .auto_approve_session(&session_id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

/// `POST /v1/workspaces/{id}/permissions/mode`: sets the workspace
/// permission mode, mirroring Go's
/// `handlePostWorkspacePermissionsMode`. Unknown mode spellings
/// map to normal (Go `ProtoModeToPermission` default).
async fn post_permissions_mode(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::PermissionSetModeRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let mode = PermissionMode::parse(&body.mode);
    state.supervisor_for(&id).set_permission_mode(mode);
    Response::new(Body::empty())
}

/// `POST /v1/workspaces/{id}/permissions/grant`: grants, denies,
/// or persistently grants a pending permission request, mirroring
/// Go's `handlePostWorkspacePermissionsGrant`. Resolving an
/// unknown or already-resolved id answers `{"resolved": false}`,
/// not an error; an unrecognized action is a 400.
async fn post_permissions_grant(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::PermissionGrant = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let broker = state.supervisor_for(&id).permission_broker();
    let resolved = match body.action.as_str() {
        proto::PERMISSION_ALLOW => broker.grant(&body.permission.id),
        proto::PERMISSION_ALLOW_FOR_SESSION => broker.grant_persistent(&body.permission.id),
        proto::PERMISSION_DENY => broker.deny(&body.permission.id),
        _ => {
            return error_response(StatusCode::BAD_REQUEST, "invalid permission action");
        }
    };
    json_response(StatusCode::OK, &proto::PermissionGrantResponse { resolved })
}

/// `POST /v1/workspaces/{id}/questions/answer`: submits answers for
/// a batch question, mirroring Go's
/// `handlePostWorkspaceQuestionsAnswer`. Resolving an unknown or
/// already-resolved batch answers `{"resolved": false}`, not an
/// error; an unknown workspace is a 404 and a malformed body a 400.
async fn post_questions_answer(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::QuestionAnswer = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state
        .supervisor_for(&id)
        .question_broker()
        .answer(&body.batch_request_id, body.responses);
    json_response(StatusCode::OK, &proto::QuestionAnswerResponse { resolved })
}

/// `POST /v1/workspaces/{id}/questions/cancel`: cancels a pending
/// question batch, mirroring Go's
/// `handlePostWorkspaceQuestionsCancel`. Clients that predate batch
/// ids send no body; an empty body (or empty id) cancels the only
/// pending batch, and nothing when several are pending.
async fn post_questions_cancel(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let bytes = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    let body: proto::QuestionCancel = if bytes.iter().all(|byte| byte.is_ascii_whitespace()) {
        proto::QuestionCancel::default()
    } else {
        match serde_json::from_slice(&bytes) {
            Ok(body) => body,
            Err(_) => {
                return error_response(StatusCode::BAD_REQUEST, "failed to decode request");
            }
        }
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state
        .supervisor_for(&id)
        .question_broker()
        .cancel(&body.batch_request_id);
    json_response(StatusCode::OK, &proto::QuestionAnswerResponse { resolved })
}

/// `POST /v1/workspaces/{id}/pinentry/answer`: resolves the pending
/// integrated pinentry prompt with the user's secret, mirroring Go's
/// `handlePostWorkspacePinentryAnswer`. Resolving an unknown, wrong,
/// or already-resolved id answers `{"resolved": false}` (200, not an
/// error); an unknown workspace is a 404 and a malformed body a 400.
/// Resolution reaches every workspace's prompt service (Go's global
/// singleton), gated only on this workspace existing.
async fn post_pinentry_answer(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::PinentryAnswer = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state.answer_pinentry(&id, &body);
    json_response(StatusCode::OK, &proto::PinentryResponse { resolved })
}

/// `POST /v1/workspaces/{id}/pinentry/cancel`: dismisses the pending
/// integrated pinentry prompt, mirroring Go's
/// `handlePostWorkspacePinentryCancel` (`{"resolved": bool}`; false
/// when nothing matched, never an error).
async fn post_pinentry_cancel(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::PinentryCancel = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state.cancel_pinentry(&id, &body);
    json_response(StatusCode::OK, &proto::PinentryResponse { resolved })
}

/// `POST /v1/workspaces/{id}/ssh/answer`: resolves the pending
/// integrated SSH prompt with the user's secret, mirroring Go's
/// `handlePostWorkspaceSSHAnswer` (`{"resolved": bool}`; false when
/// nothing matched, never an error).
async fn post_ssh_answer(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::SSHAnswer = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state.answer_ssh(&id, &body);
    json_response(StatusCode::OK, &proto::SSHResponse { resolved })
}

/// `POST /v1/workspaces/{id}/ssh/cancel`: dismisses the pending
/// integrated SSH prompt, mirroring Go's
/// `handlePostWorkspaceSSHCancel` (`{"resolved": bool}`; false when
/// nothing matched, never an error).
async fn post_ssh_cancel(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::SSHCancel = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let resolved = state.cancel_ssh(&id, &body);
    json_response(StatusCode::OK, &proto::SSHResponse { resolved })
}

/// `POST .../agent/sessions/{sid}/cancel`: cancels the session's
/// run, pending accepts, and queue.
async fn post_agent_cancel(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    if let Some(supervisor) = state.peek_supervisor(&id) {
        supervisor.cancel(&session_id);
    }
    Response::new(Body::empty())
}

/// `POST .../agent/sessions/{sid}/background`: asks a running
/// foreground shell tool call to keep running as a background job
/// (Go `BackgroundShell`): `200 {"moved": bool}`, never a 501.
async fn post_agent_background(
    State(state): State<AppState>,
    AxumPath((id, _session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: Result<proto::AgentBackgroundShellRequest, Response> = read_json(req).await;
    let body = match body {
        Ok(v) if !v.tool_call_id.is_empty() => v,
        _ => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let moved = state
        .background_manager_for(&id)
        .request_detach(&body.tool_call_id);
    json_response(
        StatusCode::OK,
        &proto::AgentBackgroundShellResponse { moved },
    )
}

/// `POST .../agent/sessions/{sid}/summarize`: compacts the session
/// (Go `SummarizeSession`): 200 empty on success, the compaction
/// error text (blocked-by-hook included) as a 500 otherwise, and
/// 400 when no agent was initialized for the workspace — Go's
/// `handleError` mapping.
async fn post_agent_summarize(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let Some(supervisor) = state.peek_supervisor(&id) else {
        return error_response(StatusCode::BAD_REQUEST, ERR_AGENT_NOT_INITIALIZED);
    };
    match supervisor
        .summarize(&session_id, CompactTrigger::Manual)
        .await
    {
        Ok(()) => Response::new(Body::empty()),
        Err(err) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

/// `POST .../agent/sessions/{sid}/shell`: runs a bang-mode shell
/// command in the workspace, persists its result as a user message,
/// and answers `{output, exit_code}` (Go `RunShellCommand`).
/// `term_width` is accepted and ignored — the supervisor runs a
/// resolved real shell (`-c`, non-login) without a PTY.
/// First-message titling sets the
/// `"$ <command>"` placeholder title and spawns the detached
/// small-model title generation (Go `GenerateTitle` with
/// `"$ "+command`), which overwrites the placeholder when the
/// model answers and keeps it otherwise.
///
/// Client disconnect needs no handler-side guard: dropping this
/// handler future drops the `exec_foreground` future inside it,
/// whose own drop guard cancels the job's run token directly
/// (cancelling the token passed here would never be observed —
/// the dropped future is not polled again).
async fn post_agent_shell_command(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: proto::ShellCommandRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.command.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "command is required");
    }
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let supervisor = state.supervisor_for(&id);
    let token = supervisor.workspace_token().child();
    let outcome = supervisor
        .exec_foreground(
            &session_id,
            "",
            &body.command,
            "",
            &token,
            std::time::Duration::ZERO,
        )
        .await;
    match outcome {
        crush_supervisor::supervisor::ForegroundOutcome::Completed {
            stdout,
            stderr,
            exit_code,
        } => {
            let data_dir = state.registry.workspace_data_dir(&id).unwrap_or_default();
            let output =
                crush_supervisor::supervisor::format_output(&stdout, &stderr, exit_code, &data_dir);
            if let Err(err) =
                supervisor.persist_shell_command(&session_id, &body.command, &output, exit_code)
            {
                eprintln!("Failed to persist shell command output: {err}");
            }
            if body.is_first_message {
                let _ =
                    supervisor.title_session_if_empty(&session_id, &format!("$ {}", body.command));
                // Go `coord.GenerateTitle(ws.ctx, sid, "$ "+cmd)`:
                // detached, overwriting the bang placeholder when
                // the model answers (kept as fallback otherwise).
                supervisor.spawn_generate_title(&session_id, &format!("$ {}", body.command));
            }
            json_response(
                StatusCode::OK,
                &proto::ShellCommandResponse {
                    output,
                    exit_code: i64::from(exit_code),
                },
            )
        }
        crush_supervisor::supervisor::ForegroundOutcome::Cancelled => {
            error_response(StatusCode::INTERNAL_SERVER_ERROR, "shell command cancelled")
        }
        crush_supervisor::supervisor::ForegroundOutcome::Failed { error } => {
            error_response(StatusCode::INTERNAL_SERVER_ERROR, &error)
        }
        crush_supervisor::supervisor::ForegroundOutcome::Backgrounded { .. } => {
            // Unreachable: no auto-background timer and no detach
            // registration on this path.
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "shell command backgrounded unexpectedly",
            )
        }
    }
}

/// `GET .../prompts/queued`: the queued-prompt count as a bare
/// JSON number, as in Go.
async fn get_queued_prompts(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let queued = state
        .peek_supervisor(&id)
        .map_or(0, |s| s.queued_prompts(&session_id));
    json_response(StatusCode::OK, &queued)
}

/// `GET .../prompts/list`: queued prompt texts.
async fn get_queued_prompts_list(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let list = state
        .peek_supervisor(&id)
        .map_or_else(Vec::new, |s| s.queued_prompts_list(&session_id));
    json_response(StatusCode::OK, &list)
}

/// `POST .../prompts/clear`: drops the queue (settling run-id
/// waiters with cancelled terminals).
async fn post_prompts_clear(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    if let Some(supervisor) = state.peek_supervisor(&id) {
        supervisor.clear_queue(&session_id);
    }
    Response::new(Body::empty())
}

/// `POST .../prompts/notes`: keeps text for the session's next
/// prompt. Starts no run.
async fn post_agent_note(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: SessionNoteRequest = match read_json::<SessionNoteRequest>(req).await {
        Ok(v) if !v.text.is_empty() => v,
        _ => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    state.supervisor_for(&id).add_note(&session_id, &body.text);
    Response::new(Body::empty())
}

// --- MCP management endpoints (Go `internal/server/config.go`) ---
//
// Status/text parity notes: handlers that validate `name` answer
// 400 `name is required`; malformed bodies answer 400 `failed to
// decode request`; unknown workspaces answer 404 `workspace not
// found` except where Go swallows the lookup (states, auth-url,
// refresh-prompts, refresh-resources). All other backend errors
// fall through Go's `handleError` default: 500 with the error
// text. Refresh failures never surface (handlers answer 200).

/// Maps a manager error to the wire response, mirroring Go's
/// `handleError` default (500 + error text) with the
/// `getOrRenewClient` unknown/disabled/pending-auth text
/// (`mcp '<name>' not available`) for the paths that resolve a
/// live session in Go.
fn mcp_error_response(err: &McpError) -> Response {
    let message = match err {
        McpError::UnknownServer(name) | McpError::Disabled(name) => {
            format!("mcp '{name}' not available")
        }
        McpError::NotReady {
            server,
            state: McpState::NeedsAuth,
            ..
        } => format!("mcp '{server}' not available"),
        other => other.to_string(),
    };
    error_response(StatusCode::INTERNAL_SERVER_ERROR, &message)
}

/// `GET .../mcp/states`: Go answers the per-server
/// `MCPClientInfo` map and `{}` for an unknown workspace (the
/// backend swallows the lookup error).
async fn mcp_states(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    if state.registry.get(&id).is_err() {
        return json_response(StatusCode::OK, &serde_json::json!({}));
    }
    let manager = state.supervisor_for(&id).mcp_manager();
    let result: BTreeMap<String, Value> = manager
        .states()
        .iter()
        .map(|(name, st)| (name.clone(), crush_supervisor::mcp::client_info_value(st)))
        .collect();
    json_response(StatusCode::OK, &result)
}

/// `GET .../mcp/pending-auth`: servers parked awaiting OAuth,
/// sorted by name.
async fn mcp_pending_auth(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let pending = state.supervisor_for(&id).mcp_manager().pending_auth();
    let result: Vec<Value> = pending
        .iter()
        .map(|(name, url)| serde_json::json!({"name": name, "url": url}))
        .collect();
    json_response(StatusCode::OK, &result)
}

/// `GET .../mcp/auth-url?name=`: the in-progress OAuth URL, or
/// `{}` when no flow is running. Go does not 404 unknown
/// workspaces here.
async fn mcp_auth_url(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<McpAuthUrlQuery>,
) -> Response {
    if q.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    let url = state
        .peek_supervisor(&id)
        .map_or_else(String::new, |s| s.mcp_manager().auth_url(&q.name));
    if url.is_empty() {
        json_response(StatusCode::OK, &serde_json::json!({}))
    } else {
        json_response(StatusCode::OK, &serde_json::json!({"auth_url": url}))
    }
}

/// `POST .../mcp/auth`: runs the OAuth flow for a named server
/// (Go `handlePostWorkspaceMCPAuth` → `Backend.MCPAuthenticate` →
/// `BeginAuth`): the browser stays suppressed server-side, the
/// client polls `pending-auth` / `auth-url` to open the URL on the
/// user's machine, and the call blocks until the flight completes
/// or fails (bounded by the flight timeout, the supervisor-side
/// mirror of Go's request-context bound). Validation errors keep
/// Go's exact texts at 500; success answers `{}` (Go
/// `MCPAuthResponse{}` with the URL field omitted).
async fn mcp_auth(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpNameRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let ws = match state.registry.get(&id) {
        Ok(ws) => ws,
        Err(e) => return registry_err_response(e),
    };
    let configs = crush_supervisor::mcp::parse_mcp_configs(&ws.config.unwrap_or(Value::Null));
    match configs.get(&body.name) {
        None => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("mcp '{}' not found in configuration", body.name),
        ),
        Some(config) if !(config.oauth && (config.is_http() || config.is_sse())) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("mcp '{}' does not use OAuth authentication", body.name),
        ),
        Some(_) => {
            let supervisor = state.supervisor_for(&id);
            let token = supervisor.workspace_token().child();
            match supervisor
                .mcp_manager()
                .authenticate(&body.name, &token)
                .await
            {
                Ok(()) => json_response(StatusCode::OK, &serde_json::json!({})),
                Err(err) => mcp_error_response(&err),
            }
        }
    }
}

/// `GET .../mcp/prompts`: every configured server's cached
/// prompts in Go `proto.MCPPrompt` shape.
async fn mcp_prompts(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let manager = state.supervisor_for(&id).mcp_manager();
    let mut result = Vec::new();
    for name in manager.server_names() {
        for prompt in manager.prompts(&name) {
            result.push(crush_supervisor::mcp::prompt_wire_value(&name, &prompt));
        }
    }
    json_response(StatusCode::OK, &result)
}

/// `POST .../mcp/get-prompt`: user-role prompt texts joined with
/// a space (Go `commands.GetMCPPrompt`).
async fn mcp_get_prompt(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpGetPromptRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let supervisor = state.supervisor_for(&id);
    let token = supervisor.workspace_token().child();
    let args = Value::Object(
        body.args
            .into_iter()
            .map(|(k, v)| (k, Value::String(v)))
            .collect(),
    );
    match supervisor
        .mcp_manager()
        .get_prompt_messages_text(&body.client_id, &body.prompt_id, &args, &token)
        .await
    {
        Ok(texts) => json_response(
            StatusCode::OK,
            &serde_json::json!({"prompt": texts.join(" ")}),
        ),
        Err(err) => mcp_error_response(&err),
    }
}

/// `POST .../mcp/read-resource`: raw contents mapped to the Go
/// backend `MCPResourceContents` wire shape.
async fn mcp_read_resource(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpReadResourceRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let supervisor = state.supervisor_for(&id);
    let token = supervisor.workspace_token().child();
    match supervisor
        .mcp_manager()
        .read_resource(&body.name, &body.uri, &token)
        .await
    {
        Ok(contents) => json_response(
            StatusCode::OK,
            &crush_supervisor::mcp::resource_contents_wire(&contents),
        ),
        Err(err) => mcp_error_response(&err),
    }
}

/// `POST .../mcp/refresh-tools`: Go refreshes tools and always
/// answers 200 for a known workspace (unknown server included).
async fn mcp_refresh_tools(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpNameRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let supervisor = state.supervisor_for(&id);
    let token = supervisor.workspace_token().child();
    supervisor
        .mcp_manager()
        .refresh_tools(&body.name, &token)
        .await;
    Response::new(Body::empty())
}

/// `POST .../mcp/refresh-prompts`: Go answers 200 unconditionally
/// (the backend swallows workspace and refresh errors).
async fn mcp_refresh_prompts(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpNameRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if let Some(supervisor) = state.peek_supervisor(&id) {
        let token = supervisor.workspace_token().child();
        supervisor
            .mcp_manager()
            .refresh_prompts(&body.name, &token)
            .await;
    }
    Response::new(Body::empty())
}

/// `POST .../mcp/refresh-resources`: see `mcp_refresh_prompts`.
async fn mcp_refresh_resources(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpNameRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if let Some(supervisor) = state.peek_supervisor(&id) {
        let token = supervisor.workspace_token().child();
        supervisor
            .mcp_manager()
            .refresh_resources(&body.name, &token)
            .await;
    }
    Response::new(Body::empty())
}

/// `POST .../mcp/docker/enable`.
async fn mcp_docker_enable(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.supervisor_for(&id).enable_docker_mcp().await {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(msg) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg),
    }
}

/// `POST .../mcp/docker/disable`.
async fn mcp_docker_disable(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.supervisor_for(&id).disable_docker_mcp().await {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(msg) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg),
    }
}

/// `GET .../mcp/disabled`: repository-scoped disabled overrides.
async fn mcp_servers_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.mcp_disabled_servers(&id) {
        Ok(servers) => json_response(StatusCode::OK, &servers),
        Err(e) => registry_err_response(e),
    }
}

/// `GET .../mcp/enabled`: repository-scoped enabled overrides.
async fn mcp_servers_enabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.mcp_enabled_servers(&id) {
        Ok(servers) => json_response(StatusCode::OK, &servers),
        Err(e) => registry_err_response(e),
    }
}

/// `POST .../mcp/disabled`: records the repository override in
/// the DB first (Go order), then applies it to the running
/// client; a failed forced start surfaces at 500 with the
/// override already persisted.
async fn mcp_set_server_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpSetServerDisabledRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    if let Err(e) = state
        .registry
        .set_mcp_server_disabled(&id, &body.name, body.disabled)
    {
        return registry_err_response(e);
    }
    match state
        .supervisor_for(&id)
        .mcp_set_local_disabled(&body.name, body.disabled)
        .await
    {
        Ok(()) => Response::new(Body::empty()),
        Err(msg) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg),
    }
}

/// `POST .../mcp/config-disabled`: persists the config entry's
/// disabled flag (unknown names fail like Go), then applies it
/// to the running client unless a repository override exists.
async fn mcp_set_server_config_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpSetServerDisabledRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    let ws = match state.registry.get(&id) {
        Ok(ws) => ws,
        Err(e) => return registry_err_response(e),
    };
    let configs = crush_supervisor::mcp::parse_mcp_configs(&ws.config.unwrap_or(Value::Null));
    if !configs.contains_key(&body.name) {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("mcp {:?} is not configured", body.name),
        );
    }
    let has_override = match state.registry.has_mcp_override(&id, &body.name) {
        Ok(v) => v,
        Err(e) => return registry_err_response(e),
    };
    let key = format!("mcp.{}.disabled", body.name);
    if let Err(e) = state
        .registry
        .config_apply_set(&id, &key, Value::Bool(body.disabled))
    {
        return registry_err_response(e);
    }
    if !has_override
        && let Err(msg) = state
            .supervisor_for(&id)
            .mcp_set_local_disabled(&body.name, body.disabled)
            .await
    {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg);
    }
    publish_config_changed(&state, &id);
    Response::new(Body::empty())
}

/// `POST .../mcp/start`: force-starts a configured server even
/// when its config entry is disabled.
async fn mcp_start_server(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: McpNameRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.supervisor_for(&id).mcp_forced_start(&body.name).await {
        Ok(()) => Response::new(Body::empty()),
        Err(msg) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &msg),
    }
}

// --- Skills -------------------------------------------------------------

/// `GET .../skills`: the workspace's effective visible skills (Go
/// `handleGetWorkspaceSkills` over `skills.Catalog`). Served from the
/// supervisor's own discovery snapshot, which it refreshes on config
/// reloads.
async fn get_workspace_skills(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let snapshot = match state.registry.skills_snapshot(&id) {
        Ok(snapshot) => snapshot,
        Err(e) => return registry_err_response(e),
    };
    let entries = crush_supervisor::skills::catalog(
        &snapshot.active,
        &snapshot.resolved_paths,
        &snapshot.working_dir,
    );
    let out: Vec<proto::SkillInfo> = entries.into_iter().map(proto::SkillInfo::from).collect();
    json_response(StatusCode::OK, &out)
}

/// `POST .../skills/read`: a skill's raw content plus metadata (Go
/// `handlePostWorkspaceSkillRead` over `skills.ReadContent`). Go's
/// `Content []byte` marshals as a base64 string.
async fn post_workspace_skill_read(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::ReadSkillRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let snapshot = match state.registry.skills_snapshot(&id) {
        Ok(snapshot) => snapshot,
        Err(e) => return registry_err_response(e),
    };
    let outcome = crush_supervisor::skills::read_content(
        &snapshot.active,
        &snapshot.resolved_paths,
        &snapshot.working_dir,
        &body.skill_id,
    );
    match outcome {
        Ok((content, result)) => {
            use base64::Engine as _;
            let response = proto::ReadSkillResponse {
                content: base64::engine::general_purpose::STANDARD.encode(content),
                result: proto::SkillReadResult {
                    name: result.name,
                    description: result.description,
                    source: result.source.as_str().to_string(),
                    builtin: result.builtin,
                },
            };
            json_response(StatusCode::OK, &response)
        }
        // Go returns the `skills.ReadContent` error text with a 500
        // (`handleError` has no not-found arm for skills).
        Err(message) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &message),
    }
}

async fn get_skills_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.skills_disabled(&id) {
        Ok(names) => json_response(StatusCode::OK, &names),
        Err(e) => registry_err_response(e),
    }
}

async fn get_skills_enabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.skills_enabled(&id) {
        Ok(names) => json_response(StatusCode::OK, &names),
        Err(e) => registry_err_response(e),
    }
}

async fn post_skill_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::SkillSetDisabledRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    match state
        .registry
        .set_skill_disabled(&id, &body.name, body.disabled)
    {
        Ok(()) => Response::new(Body::empty()),
        Err(e) => registry_err_response(e),
    }
}

/// `POST .../skills/config-disabled`: toggles a skill in
/// `options.disabled_skills`, re-discovers, and announces both the
/// config change (Go `announceConfigChanged`) and the new states.
async fn post_skill_config_disabled(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::SkillSetDisabledRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.name.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    }
    match state
        .registry
        .set_skill_config_disabled(&id, &body.name, body.disabled)
    {
        Ok(states) => {
            publish_config_changed(&state, &id);
            publish_skills_event(&state, &id, &states);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

// --- Git ----------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct GitBranchQuery {
    #[serde(default)]
    dir: String,
}

/// `GET .../git/branch`: the workspace's (or `dir`'s) current branch
/// (Go `handleGetWorkspaceGitBranch`).
async fn get_git_branch(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<GitBranchQuery>,
) -> Response {
    match state.registry.git_branch(&id, &q.dir) {
        Ok(branch) => json_response(StatusCode::OK, &proto::GitBranchResponse { branch }),
        Err(e) => registry_err_response(e),
    }
}

// --- Sessions, directories, file tracking -------------------------------

/// `POST .../sessions/{sid}/directory`: moves one session to another
/// directory (Go `handlePostWorkspaceSessionDirectory`), returning the
/// updated session.
async fn post_session_directory(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
    req: Request,
) -> Response {
    let body: proto::SessionDirectoryRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state
        .registry
        .set_session_directory(&id, &session_id, &body.directory)
    {
        Ok(session) => {
            let (busy, attached) = state.registry.session_flags(&id, &session.id);
            json_response(StatusCode::OK, &db_session_to_proto(&session, busy, attached))
        }
        Err(e) => registry_err_response(e),
    }
}

/// `GET .../sessions/{sid}/messages/user`: the session's prompt history,
/// newest first (Go `ListUserMessages`).
async fn list_session_user_messages(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.registry.list_user_messages(&id, &session_id) {
        Ok(rows) => {
            let out: Vec<proto::Message> = rows.into_iter().map(db_message_to_proto).collect();
            json_response(StatusCode::OK, &out)
        }
        Err(e) => registry_err_response(e),
    }
}

/// `GET .../messages/user`: prompt history across the workspace's
/// top-level sessions, newest first (Go `ListAllUserMessages`).
async fn list_all_user_messages(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.registry.list_all_user_messages(&id) {
        Ok(rows) => {
            let out: Vec<proto::Message> = rows.into_iter().map(db_message_to_proto).collect();
            json_response(StatusCode::OK, &out)
        }
        Err(e) => registry_err_response(e),
    }
}

/// `GET .../sessions/{sid}/filetracker/files`: files read in the session,
/// absolute and newest first (Go `FileTrackerListReadFiles`).
async fn list_session_file_tracker_files(
    State(state): State<AppState>,
    AxumPath((id, session_id)): AxumPath<(String, String)>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state.registry.file_tracker_read_files(&id, &session_id) {
        Ok(files) => json_response(StatusCode::OK, &files),
        Err(e) => registry_err_response(e),
    }
}

/// `POST .../filetracker/read`: records a file read for a session (Go
/// `FileTrackerRecordRead`).
async fn post_file_tracker_read(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::FileTrackerReadRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if body.session_id.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "session_id is required");
    }
    if body.path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "path is required");
    }
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state
        .registry
        .file_tracker_record_read(&id, &body.session_id, &body.path)
    {
        Ok(()) => Response::new(Body::empty()),
        Err(e) => registry_err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct FileTrackerLastReadQuery {
    #[serde(default, rename = "session_id")]
    session_id: String,
    #[serde(default)]
    path: String,
}

/// `GET .../filetracker/lastread`: when a file was last read in a session
/// (Go `FileTrackerLastReadTime`; a zero `time.Time` when never read).
async fn get_file_tracker_last_read(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FileTrackerLastReadQuery>,
) -> Response {
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    match state
        .registry
        .file_tracker_last_read(&id, &q.session_id, &q.path)
    {
        Ok(timestamp) => json_response(StatusCode::OK, &timestamp),
        Err(e) => registry_err_response(e),
    }
}

// --- Project lifecycle --------------------------------------------------

/// `GET .../project/needs-init`: whether onboarding should offer to
/// document the project (Go `handleGetWorkspaceProjectNeedsInit`).
async fn get_project_needs_init(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.project_needs_initialization(&id) {
        Ok(needs_init) => {
            json_response(StatusCode::OK, &proto::ProjectNeedsInitResponse { needs_init })
        }
        Err(e) => registry_err_response(e),
    }
}

/// `POST .../project/init`: records that the project was initialized and
/// announces the config change, as Go does.
async fn post_project_init(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.mark_project_initialized(&id) {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

/// `GET .../project/init-prompt`: the rendered initialization prompt (Go
/// `handleGetWorkspaceProjectInitPrompt`).
async fn get_project_init_prompt(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.registry.initialize_prompt(&id) {
        Ok(prompt) => json_response(StatusCode::OK, &proto::ProjectInitPromptResponse { prompt }),
        Err(e) => registry_err_response(e),
    }
}

// --- Compact mode -------------------------------------------------------

/// `POST .../config/compact`: applies `options.tui.compact_mode` (Go
/// `handlePostWorkspaceConfigCompact`).
async fn post_config_compact(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::ConfigCompactRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !valid_scope(body.scope) {
        return error_response(StatusCode::BAD_REQUEST, "invalid scope");
    }
    match state
        .registry
        .set_compact_mode(&id, body.scope, body.enabled)
    {
        Ok(()) => {
            publish_config_changed(&state, &id);
            Response::new(Body::empty())
        }
        Err(e) => registry_err_response(e),
    }
}

// --- Worktrees ----------------------------------------------------------

#[derive(Debug, Deserialize)]
struct WorktreeQuery {
    #[serde(default)]
    path: String,
    #[serde(default)]
    force: String,
}

/// `GET .../worktrees`: the repository's worktrees, reconciled with the
/// persisted inventory (Go `handleGetWorkspaceWorktrees` over
/// `worktree.Service.List`). When Git cannot be reached the stored
/// inventory is returned instead, as in Go.
async fn get_worktrees(State(state): State<AppState>, AxumPath(id): AxumPath<String>) -> Response {
    let base = match state.registry.workspace_path(&id) {
        Ok(path) => path.display().to_string(),
        Err(e) => return registry_err_response(e),
    };
    let live = async {
        let root = crush_supervisor::git::repo_root(&base).await?;
        crush_supervisor::git::list_worktrees(&root).await
    }
    .await;
    let entries = match live {
        Ok(entries) => match sync_worktree_inventory(&state, &id, &entries) {
            Ok(()) => entries,
            // Go's `discover` fails the whole listing when the inventory
            // sync fails, and `List` then answers from the stored rows.
            Err(err) => match stored_worktrees(&state, &id, &base) {
                Some(stored) => stored,
                None => return registry_err_response(err),
            },
        },
        Err(err) => match stored_worktrees(&state, &id, &base) {
            Some(stored) => stored,
            None => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &err),
        },
    };
    json_response(StatusCode::OK, &entries)
}

/// `POST .../worktrees`: creates a worktree for a branch name, recording
/// it in the inventory (Go `handlePostWorkspaceWorktrees` over
/// `worktree.Service.Create`).
async fn post_worktrees(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    req: Request,
) -> Response {
    let body: proto::WorktreeCreateRequest = match read_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let base = match state.registry.workspace_path(&id) {
        Ok(path) => path.display().to_string(),
        Err(e) => return registry_err_response(e),
    };
    if !crush_supervisor::git::valid_branch_name(&body.name) {
        // Go's gitutil.ValidBranchName failure is an untyped error, so
        // `handleError` maps it to 500 rather than 400.
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "invalid branch name");
    }
    let outcome = async {
        let root = crush_supervisor::git::repo_root(&base).await?;
        for entry in crush_supervisor::git::list_worktrees(&root).await? {
            if entry.branch == body.name {
                return Err(format!(
                    "branch {:?} already has a worktree at {}",
                    body.name, entry.path
                ));
            }
        }
        let exists = crush_supervisor::git::branch_exists(&root, &body.name).await?;
        let path = format!("{}/{}", crush_supervisor::git::default_worktree_dir(&root), body.name);
        if std::path::Path::new(&path).exists() {
            return Err(format!("worktree path {path:?} already exists"));
        }
        crush_supervisor::git::add_worktree(&root, &path, &body.name, !exists).await?;
        Ok::<String, String>(path)
    }
    .await;
    match outcome {
        Ok(path) => {
            let inventory = state.registry.with_db(&id, |db| {
                db.insert_worktree(&crush_supervisor::git::clean_dir(&path), WORKTREE_STRATEGY)
                    .map_err(|e| RegistryError::Db(e.to_string()))
            });
            if let Err(e) = inventory {
                return registry_err_response(e);
            }
            json_response(
                StatusCode::OK,
                &proto::WorktreeCreateResponse { directory: path },
            )
        }
        Err(message) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &message),
    }
}

/// `DELETE .../worktrees?path=...&force=...`: removes a worktree and its
/// inventory row (Go `handleDeleteWorkspaceWorktrees`).
async fn delete_worktrees(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<WorktreeQuery>,
) -> Response {
    if q.path.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "missing worktree path");
    }
    let base = match state.registry.workspace_path(&id) {
        Ok(path) => path.display().to_string(),
        Err(e) => return registry_err_response(e),
    };
    let force = q.force == "true";
    let outcome = async {
        let root = crush_supervisor::git::repo_root(&base).await?;
        crush_supervisor::git::remove_worktree(&root, &q.path, force).await
    }
    .await;
    if let Err(message) = outcome {
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, &message);
    }
    match state.registry.with_db(&id, |db| {
        db.delete_worktree(&crush_supervisor::git::clean_dir(&q.path))
            .map_err(|e| RegistryError::Db(e.to_string()))
    }) {
        Ok(()) => Response::new(Body::empty()),
        Err(e) => registry_err_response(e),
    }
}

/// Go `worktree.StrategyGit`.
const WORKTREE_STRATEGY: &str = "git";

/// Records every live worktree in the inventory and drops rows Git no
/// longer reports (Go `worktree.service.sync`).
fn sync_worktree_inventory(
    state: &AppState,
    workspace_id: &str,
    entries: &[proto::Worktree],
) -> Result<(), RegistryError> {
    let cleaned: Vec<String> = entries
        .iter()
        .map(|entry| crush_supervisor::git::clean_dir(&entry.path))
        .collect();
    state.registry.with_db(workspace_id, |db| {
        for directory in &cleaned {
            db.insert_worktree(directory, WORKTREE_STRATEGY)
                .map_err(|e| RegistryError::Db(e.to_string()))?;
        }
        for (directory, _) in db
            .list_worktrees()
            .map_err(|e| RegistryError::Db(e.to_string()))?
        {
            if cleaned.contains(&directory) {
                continue;
            }
            db.delete_worktree(&directory)
                .map_err(|e| RegistryError::Db(e.to_string()))?;
        }
        Ok(())
    })
}

/// The stored worktree inventory as wire entries, or `None` when the
/// workspace has no inventory rows (Go `worktree.Service.List`'s Git
/// fallback arm).
fn stored_worktrees(
    state: &AppState,
    workspace_id: &str,
    workspace_dir: &str,
) -> Option<Vec<proto::Worktree>> {
    let rows = state
        .registry
        .with_db(workspace_id, |db| {
            db.list_worktrees()
                .map_err(|e| RegistryError::Db(e.to_string()))
        })
        .ok()?;
    if rows.is_empty() {
        return None;
    }
    let base = crush_supervisor::git::clean_dir(workspace_dir);
    Some(
        rows.into_iter()
            .map(|(directory, _)| proto::Worktree {
                main: directory == base,
                path: directory,
                ..proto::Worktree::default()
            })
            .collect(),
    )
}

/// Publishes the workspace's skill states after a rediscovery.
fn publish_skills_event(state: &AppState, workspace_id: &str, states: &[proto::SkillState]) {
    state.broker.publish(
        workspace_id,
        events::payload_type::SKILLS_EVENT,
        events::event_type::UPDATED,
        events::skills_event_payload(states),
    );
}

async fn handle_health(State(state): State<AppState>) -> Response {
    if state.closing() {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, ERR_SHUTTING_DOWN);
    }
    Response::new(Body::empty())
}

async fn handle_version() -> Json<VersionInfo> {
    Json(VersionInfo::current())
}

async fn handle_control(State(state): State<AppState>, req: Request) -> Response {
    // Parse the body manually so a malformed payload answers with the
    // Go handler's 400 shape instead of axum's rejection text.
    let bytes = match axum::body::to_bytes(req.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    let req: proto::ServerControl = match serde_json::from_slice(&bytes) {
        Ok(req) => req,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "failed to decode request"),
    };
    match req.command.as_str() {
        proto::COMMAND_SHUTDOWN | proto::COMMAND_SHUTDOWN_IF_IDLE => {
            if !state.shutdown_if_idle(&req.command) {
                return error_response(StatusCode::CONFLICT, ERR_NOT_IDLE);
            }
            // Answer before draining so the requester sees acceptance.
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                state.fire_shutdown();
            });
            Response::new(Body::empty())
        }
        _ => error_response(StatusCode::BAD_REQUEST, "unknown command"),
    }
}

/// Unrouted path: `404 page not found` in Go's `http.NotFound` shape.
/// The 501 fallback above belongs to the routes the port has not migrated;
/// a path that exists on neither side is simply not found, and the
/// Go/Rust differential compares the two.
async fn not_found(_req: Request) -> Response {
    plain_error(StatusCode::NOT_FOUND, "404 page not found")
}

/// Known path, unsupported method: Go's router answers 405 with the
/// status text, not a 501.
async fn method_not_allowed(_req: Request) -> Response {
    plain_error(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed")
}

/// Mirrors Go's `http.Error`: the message, a newline, `text/plain;
/// charset=utf-8`, and `nosniff`.
fn plain_error(status: StatusCode, message: &str) -> Response {
    let mut res = Response::new(Body::from(format!("{message}\n")));
    *res.status_mut() = status;
    let headers = res.headers_mut();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::header::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        axum::http::header::HeaderValue::from_static("nosniff"),
    );
    res
}

/// Mirrors Go's `requireClientID`: a missing query parameter has its own
/// message, distinct from a malformed one, and both are rejected before the
/// registry is touched.
fn require_client_id(q: &ClientIdQuery) -> Option<Response> {
    if q.client_id.is_empty() {
        return Some(error_response(
            StatusCode::BAD_REQUEST,
            "client_id is required",
        ));
    }
    if crush_supervisor::workspace::validate_client_id(&q.client_id).is_err() {
        return Some(error_response(
            StatusCode::BAD_REQUEST,
            "client_id is not a valid UUID",
        ));
    }
    None
}

fn error_response(status: StatusCode, message: &str) -> Response {
    let body = serde_json::to_string(&proto::Error {
        message: message.to_string(),
    })
    .expect("static error body serializes");
    let mut res = Response::new(Body::from(body));
    *res.status_mut() = status;
    res.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    res
}

fn publish_config_changed_broker(broker: &Broker, workspace_id: &str) {
    let payload = events::ConfigChanged {
        workspace_id: workspace_id.to_string(),
    }
    .as_value();
    broker.publish(
        workspace_id,
        events::payload_type::CONFIG_CHANGED,
        events::event_type::UPDATED,
        payload,
    );
}

/// Wires the registry's background config reloads to publish
/// `config_changed` on the server's event broker.
///
/// A `skills_event` follows **only when the reload actually changed what
/// skill discovery produced**. Go publishes one from the discovery path
/// (`internal/skills/manager.go:146`), not from a config change:
/// `reloadConfig` "does not publish" (`internal/backend/config.go:117`) and
/// `announceConfigChanged` (`config.go:75`) sends `config_changed` alone.
/// Publishing on every reload put a frame on the stream that a Go server
/// writing the same key never sends — the SSE differential compares frames,
/// so that extra frame is a divergence, not a nicety. The cache is what
/// keeps the two apart: the first observation is recorded silently (Go had
/// nothing to announce either), and a reload whose states differ from the
/// recorded ones announces the rediscovery it caused.
fn attach_config_changed(registry: &Registry, broker: &Broker) {
    let broker = broker.clone();
    // One clone registers the callback, the other is moved into it: the
    // receiver cannot also be the value the closure captures.
    let callback_registry = registry.clone();
    let last_states: Arc<Mutex<HashMap<String, Vec<proto::SkillState>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    registry.set_config_changed_callback(move |workspace_id| {
        publish_config_changed_broker(&broker, workspace_id);
        let Ok(snapshot) = callback_registry.skills_snapshot(workspace_id) else {
            return;
        };
        let states = snapshot.proto_states();
        let announce = {
            let mut cache = match last_states.lock() {
                Ok(cache) => cache,
                Err(poisoned) => poisoned.into_inner(),
            };
            match cache.get(workspace_id) {
                Some(previous) if previous == &states => false,
                Some(_) => {
                    cache.insert(workspace_id.to_string(), states.clone());
                    true
                }
                // First observation: recorded, not announced.
                None => {
                    cache.insert(workspace_id.to_string(), states.clone());
                    false
                }
            }
        };
        if announce {
            broker.publish(
                workspace_id,
                events::payload_type::SKILLS_EVENT,
                events::event_type::UPDATED,
                events::skills_event_payload(&states),
            );
        }
    });
}

/// Publishes `config_changed` for a workspace after a successful
/// config mutation, mirroring Go's `announceConfigChanged`.
fn publish_config_changed(state: &AppState, workspace_id: &str) {
    publish_config_changed_broker(&state.broker, workspace_id);
}

/// Registry-backed root-session resolver for [`events::deliver_to_client`].
struct RegistryRootResolver<'a> {
    registry: &'a Registry,
    workspace_id: &'a str,
}

impl events::RootResolver for RegistryRootResolver<'_> {
    fn root_session_id(&self, session_id: &str) -> Result<String, events::RootResolveError> {
        self.registry
            .root_session_id(self.workspace_id, session_id)
            .map_err(|_| events::RootResolveError)
    }
}

/// One SSE frame: `data: {json}\n\n`. Frames are flushed per event by
/// the transport once the stream yields them (axum/hyper writes each
/// yielded chunk immediately for HTTP/1.1 streamed bodies).
fn sse_frame(payload: &Payload) -> Vec<u8> {
    let data = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string());
    format!("data: {data}\n\n").into_bytes()
}

/// Hand-rolled `Stream` over a broker [`Subscription`] that applies
/// Go's per-client delivery filter before yielding frames. Overflow
/// or broker close ends the stream (returns `None`), matching Go's
/// overflow arm in `handleGetWorkspaceEvents`.
struct EventStream {
    sub: Subscription,
    registry: Registry,
    workspace_id: String,
    client_id: String,
}

impl futures_core::Stream for EventStream {
    type Item = Result<bytes::Bytes, std::io::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            match this.sub.poll_recv(cx) {
                std::task::Poll::Ready(Some(payload)) => {
                    let (current, reported) = this
                        .registry
                        .client_current_session(&this.workspace_id, &this.client_id);
                    let resolver = RegistryRootResolver {
                        registry: &this.registry,
                        workspace_id: &this.workspace_id,
                    };
                    if events::deliver_to_client(
                        &payload.payload_type,
                        &payload.payload,
                        current.as_deref(),
                        reported,
                        &resolver,
                    ) {
                        return std::task::Poll::Ready(Some(Ok(bytes::Bytes::from(sse_frame(
                            &payload,
                        )))));
                    }
                    // Scoped out for this client: keep polling for
                    // the next event.
                    continue;
                }
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

/// `GET /v1/workspaces/{id}/events`: streams workspace events as
/// Server-Sent Events, mirroring Go's `handleGetWorkspaceEvents`:
/// subscribe before attach, headers flushed on connect (the body
/// stream's first poll yields the headers chunk immediately via the
/// empty priming yield below — axum writes response headers as soon
/// as the handler returns, before any body chunk), replay hooks are
/// no-ops in Rust mode, and the stream ends on overflow.
async fn handle_workspace_events(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<ClientIdQuery>,
) -> Response {
    // requireClientID parity: empty or non-UUID `client_id` is a 400.
    if q.client_id.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "client_id is required");
    }
    if crush_supervisor::workspace::validate_client_id(&q.client_id).is_err() {
        return error_response(StatusCode::BAD_REQUEST, "client_id is not a valid UUID");
    }
    let client_id = q.client_id.clone();

    // Subscribe to the event broker BEFORE attaching the client so
    // that once the client appears attached, any published event is
    // delivered rather than dropped on a not-yet-registered stream.
    // A missing workspace errors before attaching, as in Go.
    if state.registry.get(&id).is_err() {
        return registry_err_response(RegistryError::NotFound);
    }
    let sub = state.broker.subscribe(&id);
    if let Err(e) = state.registry.attach_client(&id, &client_id) {
        return registry_err_response(e);
    }

    // Host-theme replay (Go `replayHostTheme`,
    // `internal/server/theme.go:74`): a client that attaches after the
    // host set its theme would otherwise keep its own colors until the
    // next change. It runs after the subscribe/attach above, so a theme
    // set while attaching is also delivered by the stream (clients drop
    // the duplicate).
    let theme_replay = state
        .registry
        .get_host_theme(&id)
        .ok()
        .filter(|st| st.theme.is_some())
        .map(|st| {
            let payload = events::wrap(
                events::payload_type::HOST_THEME,
                events::event_type::UPDATED,
                serde_json::to_value(&st).unwrap_or(Value::Null),
            );
            sse_frame(&payload)
        });

    // Client-session replay (Go `replayClientSessions`,
    // `internal/server/proto.go:86`): one `client_session` frame per client
    // of the workspace that is viewing a session, so a client attaching
    // late learns what the others are looking at. Go replays it after the
    // theme and iterates a map; the supervisor sorts, so its order is
    // stable (the wire contract leaves the order open).
    let session_replay: Vec<bytes::Bytes> = state
        .registry
        .client_sessions(&id)
        .unwrap_or_default()
        .into_iter()
        .map(|(session_client, session_id)| {
            let payload = events::wrap(
                events::payload_type::CLIENT_SESSION,
                events::event_type::UPDATED,
                serde_json::json!({
                    "client_id": session_client,
                    "session_id": session_id,
                }),
            );
            bytes::Bytes::from(sse_frame(&payload))
        })
        .collect();

    let stream = EventStream {
        sub,
        registry: state.registry.clone(),
        workspace_id: id.clone(),
        client_id: client_id.clone(),
    };
    let registry = state.registry.clone();
    let ws_id = id.clone();
    let cid = client_id.clone();
    struct DetachGuard {
        registry: Registry,
        ws: String,
        cid: String,
    }
    impl Drop for DetachGuard {
        fn drop(&mut self) {
            self.registry.detach_client(&self.ws, &self.cid);
        }
    }
    // Construct the detach guard BEFORE the priming yield (and
    // before the stream future is ever polled): a client disconnect
    // while suspended at the priming yield must still detach.
    let _guard = DetachGuard {
        registry: registry.clone(),
        ws: ws_id.clone(),
        cid: cid.clone(),
    };
    let _guard = Arc::new(_guard);
    let body = Body::from_stream(async_stream::stream! {
        // Captured by the stream future: keeping `_guard` itself
        // alive here (i.e. constructed BEFORE the priming yield
        // above) means dropping this future — on disconnect at any
        // suspension point, including before the first poll — runs
        // the detach.
        let _hold = _guard.clone();
        // Priming chunk: forces axum/hyper to send the response
        // headers immediately on connect, before any event. It is
        // empty, so clients see only the 200 + headers flush.
        yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::new());
        if let Some(frame) = theme_replay {
            yield Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(frame));
        }
        for frame in session_replay {
            yield Ok::<bytes::Bytes, std::io::Error>(frame);
        }
        let mut stream = stream;
        use futures_util::StreamExt as _;
        while let Some(r) = stream.next().await {
            yield r;
        }
        drop(stream);
    });

    let mut res = Response::new(body);
    *res.status_mut() = StatusCode::OK;
    res.headers_mut().insert(
        HeaderName::from_static("content-type"),
        axum::http::HeaderValue::from_static("text/event-stream"),
    );
    res.headers_mut().insert(
        HeaderName::from_static("cache-control"),
        axum::http::HeaderValue::from_static("no-cache"),
    );
    res.headers_mut().insert(
        HeaderName::from_static("connection"),
        axum::http::HeaderValue::from_static("keep-alive"),
    );
    res
}

/// Bounded shell-kill wait for a signal drain: Go's server
/// shutdown budget for the HTTP drain is 15s; the shell kills
/// themselves are bounded by `KILL_WAIT_TIMEOUT` inside the
/// supervisor's cancel machinery.
const SIGNAL_DRAIN_SHELL_WAIT: std::time::Duration =
    crush_supervisor::background::KILL_WAIT_TIMEOUT;

/// Drains the server on a termination signal (SIGINT/SIGTERM):
/// latch the registry closing, tear down every hosted workspace
/// (`shutdown_all` — cancels runs and detached subagents and
/// token-cancels their shell jobs through the supervisor's
/// `cancel_all` machinery, which also spawns the bounded
/// shell-kill waiter), wait bounded for those shell jobs to
/// finish dying, then fire the serving loop's graceful shutdown
/// so `serve` returns and the socket is cleaned up.
async fn drain_on_signal(state: &AppState, signal_name: &str) {
    eprintln!("Received {signal_name}, shutting down...");
    let manager = BackgroundShellManager::global();
    let shells: Vec<_> = manager
        .list()
        .iter()
        .filter_map(|job_id| manager.get(job_id))
        .collect();
    state.registry.latch_closing();
    state.registry.shutdown_all();
    crush_supervisor::background::await_cancelled_shells(&shells, SIGNAL_DRAIN_SHELL_WAIT).await;
    state.fire_shutdown();
}

/// Spawns the process signal task: SIGINT/SIGTERM drain via
/// [`drain_on_signal`]; SIGHUP is logged and ignored (Go's server
/// reloads its config on SIGHUP — config reload is not ported to
/// the Rust supervisor, whose config arrives synced over the
/// wire, so there is nothing to reload into).
fn spawn_signal_drain(state: AppState) {
    use tokio::signal::unix::{SignalKind, signal};
    let int = match signal(SignalKind::interrupt()) {
        Ok(sig) => sig,
        Err(err) => {
            eprintln!("Failed to install SIGINT handler: {err}");
            return;
        }
    };
    let term = match signal(SignalKind::terminate()) {
        Ok(sig) => sig,
        Err(err) => {
            eprintln!("Failed to install SIGTERM handler: {err}");
            return;
        }
    };
    let mut hup = match signal(SignalKind::hangup()) {
        Ok(sig) => sig,
        Err(err) => {
            eprintln!("Failed to install SIGHUP handler: {err}");
            return;
        }
    };
    let mut int = int;
    let mut term = term;
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = int.recv() => {
                    drain_on_signal(&state, "SIGINT").await;
                    return;
                }
                _ = term.recv() => {
                    drain_on_signal(&state, "SIGTERM").await;
                    return;
                }
                _ = hup.recv() => {
                    eprintln!("Received SIGHUP; ignoring (config reload is not ported to the Rust supervisor)");
                }
            }
        }
    });
}

/// Serves the router on `host`'s listener until shutdown is signaled.
/// Returns once graceful shutdown has completed.
///
/// Fail-closed binding: the router is built from `state` re-bound to
/// `host` ([`AppState::rebound_to`]), so `serve(Host::Tcp(..),
/// AppState::new())` (or any unix-bound state) cannot silently run
/// unguarded — the network/addr always match the actual listener via
/// `for_host`. The caller's state handles (health/clossing checks,
/// shutdown registration) remain valid because re-binding shares the
/// inner closing/shutdown-slot.
pub async fn serve(host: Host, state: AppState) -> io::Result<()> {
    // TCP bind gate at the serving seam too (the binary's main
    // checks it first): a non-loopback bind without the
    // unauthenticated-TCP opt-in is refused here regardless of
    // the caller.
    // Resolve the TCP bearer token when the caller did not set one
    // explicitly (embedded/test callers get env/file behavior too).
    let mut state = state;
    if state.tcp_token.is_none()
        && let Some(token) = crate::cli::resolve_supervisor_token(state.registry.data_dir())
    {
        state = state.with_tcp_token(Some(token));
    }
    if let Err(err) = crate::cli::check_tcp_bind_gate(
        &host,
        crate::cli::allow_unauthenticated_tcp_from_env(),
        state.has_tcp_token(),
    ) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            err.to_string(),
        ));
    }
    let state = state.rebound_to(&host);
    let app = router(state.clone());
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    state.register_shutdown(shutdown_tx);
    spawn_signal_drain(state.clone());
    // Idle expiry drives the same graceful shutdown as the control
    // `shutdown` command (latch closing, drain, exit). Explicit
    // registries never arm, so this is inert there.
    state
        .registry
        .set_idle_shutdown_callback(state.idle_shutdown_callback());

    // The whole bind+serve match runs inside one async block so the
    // `?` exits on bind errors propagate as `serve_result` errors
    // instead of bypassing the pinentry/sshaskpass teardown below
    // (previously those early returns skipped the integration
    // teardown).
    let serve_result: io::Result<()> = async {
        match host {
            Host::Unix(path) => {
                ensure_parent_dir(&path)?;
                let bound = bind_unix_locked(&path).await?;
                if bound.removed_stale {
                    eprintln!("Removed stale socket before binding: {}", path.display());
                }
                let bound_meta = bound.bound;
                // Start the idle clock now that clients can reach us
                // (Go `ArmIdleShutdown` in `ListenAndServe`).
                state.registry.arm_idle_shutdown();
                let serve_result = axum::serve(bound.listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
                // Remove the socket file only while the path still refers
                // to the socket this listener bound, so a replacement
                // server's socket is never deleted.
                remove_bound_socket(&path, &bound_meta);
                serve_result
            }
            Host::Abstract(name) => {
                let listener = bind_abstract(&name).await?;
                state.registry.arm_idle_shutdown();
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
            }
            Host::Tcp(addr) => {
                let listener = TcpListener::bind(addr).await?;
                state.registry.arm_idle_shutdown();
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await
            }
        }
    }
    .await;
    state.clear_pinentry_integration();
    state.clear_sshaskpass_integration();
    serve_result
}

fn ensure_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

/// A bound filesystem unix listener plus the metadata of the socket
/// file it created, for same-file checks on cleanup.
struct BoundUnix {
    listener: UnixListener,
    removed_stale: bool,
    bound: std::fs::Metadata,
}

/// Binds a filesystem unix listener under an exclusive lock on
/// `{path}.lock`, self-healing from a stale socket file: a path that
/// exists but refuses connections with ECONNREFUSED holds no live
/// listener and is removed before binding. The probe, removal, bind,
/// and permission restriction all run under the lock, so servers
/// starting at once on the same path take turns and one can never
/// unlink a socket another has just bound. The lock file is never
/// removed, because the lock is keyed by inode rather than path.
async fn bind_unix_locked(path: &Path) -> io::Result<BoundUnix> {
    let lock_path = lock_path_for(path);
    let _lock = acquire_file_lock(&lock_path)?;

    let mut removed_stale = false;
    if std::fs::metadata(path).is_ok() && probe_stale(path).await {
        match std::fs::remove_file(path) {
            Ok(()) => removed_stale = true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }

    let listener = UnixListener::bind(path)?;
    // The socket is created with the process umask, which may let
    // other users connect when it lives in a shared directory such as
    // /tmp. Restrict it to its owner; a failure fails the bind, as in
    // the Go server.
    if let Err(e) = chmod_owner_only(path) {
        drop(listener);
        return Err(e);
    }
    let bound = std::fs::metadata(path)?;
    Ok(BoundUnix {
        listener,
        removed_stale,
        bound,
    })
}

fn lock_path_for(path: &Path) -> std::path::PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(".lock");
    std::path::PathBuf::from(os)
}

/// Acquires an exclusive advisory lock on the file at `lock_path`,
/// blocking with a bounded wait. The lock file is created if absent
/// and never unlinked. The returned guard releases the lock on drop.
fn acquire_file_lock(lock_path: &Path) -> io::Result<FileLockGuard> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .map_err(|e| io::Error::new(e.kind(), format!("lock socket path: {e}")))?;
    // SAFETY: flock on our own fd; no aliasing concerns.
    let deadline = std::time::Instant::now() + SOCKET_LOCK_TIMEOUT;
    loop {
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(FileLockGuard { file });
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(io::Error::new(
                err.kind(),
                format!("lock socket path: flock failed: {err}"),
            ));
        }
        if std::time::Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "lock socket path: timed out after {:?} waiting for {}",
                    SOCKET_LOCK_TIMEOUT,
                    lock_path.display()
                ),
            ));
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

struct FileLockGuard {
    file: std::fs::File,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        // SAFETY: unlocking our own fd; errors are not actionable.
        unsafe {
            libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Probes whether the socket file at `path` is stale: it exists, is a
/// socket, and a short dial either fails with a stale-classified error
/// (ECONNREFUSED or ENOENT) or times out as not stale. A successful
/// dial means a live listener owns the socket.
async fn probe_stale(path: &Path) -> bool {
    match std::fs::metadata(path) {
        Ok(meta) if meta.file_type().is_socket() => {}
        _ => return false,
    }
    match tokio::time::timeout(
        STALE_SOCKET_DIAL_TIMEOUT,
        tokio::net::UnixStream::connect(path),
    )
    .await
    {
        Ok(Ok(_stream)) => false,
        Ok(Err(e)) => is_stale_socket_err(&e),
        Err(_) => false,
    }
}

fn is_stale_socket_err(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::ECONNREFUSED) || err.kind() == io::ErrorKind::NotFound
}

fn chmod_owner_only(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(path)?.permissions();
    perms.set_mode(0o600);
    std::fs::set_permissions(path, perms)
}

/// Removes the socket file at `path` only while it still refers to the
/// same file (inode and device) the listener bound. Checked while the
/// listener is still bound by the caller sequence in `serve`, so the
/// inode cannot have been reused by another file.
fn remove_bound_socket(path: &Path, bound: &std::fs::Metadata) {
    if let Ok(meta) = std::fs::metadata(path)
        && meta.dev() == bound.dev()
        && meta.ino() == bound.ino()
    {
        let _ = std::fs::remove_file(path);
    }
}

/// Binds a Linux abstract unix listener on a raw fd, then converts it
/// to a tokio listener. The fd is made nonblocking before conversion:
/// tokio's `from_std` requires it and panics otherwise.
async fn bind_abstract(name: &str) -> io::Result<UnixListener> {
    let (addr, addrlen) = socket_addr_abstract(name);
    // SAFETY: plain socket/bind syscalls with no aliasing concerns.
    let fd = unsafe {
        let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let rc = libc::bind(
            fd,
            &addr as *const libc::sockaddr_un as *const libc::sockaddr,
            addrlen,
        );
        if rc != 0 {
            let err = io::Error::last_os_error();
            libc::close(fd);
            return Err(err);
        }
        if libc::listen(fd, 128) != 0 {
            let err = io::Error::last_os_error();
            libc::close(fd);
            return Err(err);
        }
        let flags = libc::fcntl(fd, libc::F_GETFL, 0);
        if flags < 0 {
            let err = io::Error::last_os_error();
            libc::close(fd);
            return Err(err);
        }
        if libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) != 0 {
            let err = io::Error::last_os_error();
            libc::close(fd);
            return Err(err);
        }
        fd
    };
    let std_listener = {
        use std::os::unix::io::FromRawFd;
        // SAFETY: fd is a listening, nonblocking socket created above
        // and not used elsewhere.
        unsafe { std::os::unix::net::UnixListener::from_raw_fd(fd) }
    };
    UnixListener::from_std(std_listener)
}

/// Builds an abstract `sockaddr_un` (leading NUL byte, then the name)
/// and its exact length: offsetof(sun_path) + 1 + name length.
fn socket_addr_abstract(name: &str) -> (libc::sockaddr_un, libc::socklen_t) {
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    let bytes = name.as_bytes();
    let len = bytes.len().min(addr.sun_path.len() - 1);
    addr.sun_path[0] = 0;
    for (dst, src) in addr.sun_path.iter_mut().skip(1).zip(bytes.iter().take(len)) {
        *dst = *src as libc::c_char;
    }
    let offset = addr.sun_path.as_ptr() as usize - &addr as *const libc::sockaddr_un as usize;
    let addrlen = (offset + 1 + len) as libc::socklen_t;
    (addr, addrlen)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #124 item 3: when two `supervisor_for` racers both
    /// construct a candidate, the insert loser gets its workspace
    /// token cancelled (its retained sweeper exits instead of
    /// waking forever on the orphaned runtime/supervisor cycle),
    /// while the installed winner's token stays live.
    #[test]
    fn supervisor_insert_loser_candidate_token_cancelled_winner_untouched() {
        let state = AppState::new();
        let winner = Supervisor::new(
            "ws-race".to_string(),
            state.registry.clone(),
            state.broker.clone(),
            state.provider.clone(),
        );
        let loser = Supervisor::new(
            "ws-race".to_string(),
            state.registry.clone(),
            state.broker.clone(),
            state.provider.clone(),
        );
        let winner_token = winner.workspace_token();
        let loser_token = loser.workspace_token();
        let loser_runtime = loser.subagent_runtime().clone();
        assert!(
            loser_runtime.supervisor().is_some(),
            "candidate runtime slot holds the attached supervisor pre-retire"
        );
        // Winner installs first; its token stays live.
        let inserted = state.insert_supervisor_candidate("ws-race", winner.clone());
        assert!(!inserted.workspace_token().is_cancelled());
        assert!(!winner_token.is_cancelled());
        // Loser insert: the returned supervisor is the winner, the
        // loser token is cancelled, its runtime slot is detached
        // (Arc cycle broken), and the winner is untouched.
        let loser_inserted = state.insert_supervisor_candidate("ws-race", loser);
        assert!(
            loser_token.is_cancelled(),
            "loser candidate workspace token must be cancelled"
        );
        assert!(
            loser_runtime.supervisor().is_none(),
            "loser runtime slot must be detached by retire"
        );
        assert!(
            !winner_token.is_cancelled(),
            "winner token must be untouched by the loser cancel"
        );
        assert!(
            !loser_inserted.workspace_token().is_cancelled(),
            "the returned supervisor is the live winner"
        );
        let installed = state
            .peek_supervisor("ws-race")
            .expect("winner installed in the map");
        assert!(!installed.workspace_token().is_cancelled());
    }

    /// Issue #124 fix round 1: retiring a race loser that started
    /// MCP servers reaps its own mock server process, cancels its
    /// token, detaches its runtime slot, frees the runtime Arc
    /// once the sweeper task exits, and leaves the winner's
    /// token live.
    #[cfg(unix)]
    #[tokio::test]
    async fn supervisor_retire_loser_reaps_mcp_process_and_detaches() {
        let python_ok = std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !python_ok {
            return;
        }
        let aux = std::env::temp_dir().join(format!(
            "crush-sup-retire-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        ));
        std::fs::create_dir_all(&aux).expect("aux dir");
        let script =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_mcp_server.py");
        let config = serde_json::json!({
            "mcp": {
                "mock": {
                    "type": "stdio",
                    "command": "python3",
                    "args": [script],
                    "env": {
                        "MOCK_MCP_MODE": "normal",
                        "MOCK_MCP_LOG": aux.join("requests.jsonl").display().to_string(),
                        "MOCK_MCP_PIDFILE": aux.join("server.pid").display().to_string(),
                    },
                    "timeout": 5,
                }
            }
        });
        let registry = Registry::new(aux.clone());
        let ws = registry
            .create(proto::Workspace {
                path: aux.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(config),
                ..Default::default()
            })
            .expect("create workspace");
        let state = AppState::new();
        let winner = Supervisor::new(
            ws.id.clone(),
            registry.clone(),
            Broker::new(),
            state.provider.clone(),
        );
        let loser = Supervisor::new(
            ws.id.clone(),
            registry.clone(),
            Broker::new(),
            state.provider.clone(),
        );
        // Wait for the loser's mock server to become Ready (its
        // pidfile write lands before the initialize reply).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if loser.mcp_manager().state("mock") == Some(McpState::Ready) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "loser mock MCP server never became Ready: {:?}",
                loser.mcp_manager().server_state("mock")
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        // Per-manager pid (deterministic — the shared pidfile
        // races between the winner's and loser's mock processes).
        let pid: i32 = loser
            .mcp_manager()
            .pid("mock")
            .expect("loser mock pid recorded by its manager")
            .try_into()
            .expect("mock pid fits i32");
        // SAFETY: signal 0 probes existence only; no memory dereferenced.
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0, "mock alive pre-retire");
        let loser_token = loser.workspace_token();
        let winner_token = winner.workspace_token();
        let loser_runtime = loser.subagent_runtime().clone();

        retire_loser_candidate(loser);

        assert!(loser_token.is_cancelled(), "loser token cancelled");
        assert!(
            loser_runtime.supervisor().is_none(),
            "loser runtime slot detached"
        );
        // The loser's own mock process must die (bounded poll).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            // SAFETY: signal 0 probes existence only.
            if unsafe { libc::kill(pid, 0) } != 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "loser mock MCP pid {pid} survived retire"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            !winner_token.is_cancelled(),
            "winner token untouched by loser retire"
        );
        // Runtime Arc frees to the test's clone once the sweeper
        // task observes the token and exits (bounded poll).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if Arc::strong_count(&loser_runtime) == 1 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "loser runtime not freed after retire (strong_count={})",
                Arc::strong_count(&loser_runtime)
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // Cleanup: retire the winner too (reaps its mock server).
        retire_loser_candidate(winner);
        let _ = std::fs::remove_dir_all(&aux);
    }

    /// Fix round 1 (IMPORTANT): a refresh write-back store failure
    /// maps through `registry_err_response` (InvalidConfig → 400)
    /// with Go's `failed to persist refreshed token: %w` wrap
    /// (store.go:973) — not a stringified 500. The e2e ingress
    /// paths all validate first, so this branch is pinned here at
    /// the mapper construction site.
    #[tokio::test]
    async fn refresh_persist_failure_maps_typed_with_wrap() {
        let resp = refresh_outcome_response(RefreshOutcome::Persist(RegistryError::InvalidConfig(
            "hook PreToolUse[0]: invalid matcher regex \"[\": error parsing regexp: missing closing ]: `[`"
                .to_string(),
        )));
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&bytes);
        assert!(
            body.contains("failed to persist refreshed token: hook PreToolUse[0]:"),
            "persist wrap text: {body}"
        );

        let resp = refresh_outcome_response(RefreshOutcome::Persist(RegistryError::NotFound));
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let resp = refresh_outcome_response(RefreshOutcome::WorkspaceNotFound);
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    /// `serve` re-binding: an unbound (fail-closed `new()`) state must
    /// guard a TCP listener; raw `router(new())` must already reject
    /// an evil Host (never the old unix-bypass default).
    #[tokio::test]
    async fn rebound_state_guards_tcp_and_new_is_fail_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router(AppState::new().rebound_to(&Host::Tcp(addr))),
            )
            .await
            .unwrap();
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        use tokio::io::AsyncWriteExt;
        stream
            .write_all(
                b"GET /v1/health HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut out = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stream, &mut out)
            .await
            .unwrap();
        assert!(out.contains("403"), "rebound state must guard TCP: {out}");
        server.abort();

        // Fail-closed default: binding is tcp, never unix-bypass.
        assert_eq!(AppState::new().binding().0, "tcp");
        assert_eq!(AppState::new().binding().1, "");
        assert!(!AppState::new().is_allowed_host("evil.example"));
        assert!(AppState::new().is_allowed_host("localhost"));
        // serve(Host::Tcp, AppState::new()) path: rebound binding matches host.
        let host = Host::Tcp("127.0.0.1:8080".parse().unwrap());
        assert_eq!(
            AppState::new().rebound_to(&host).binding(),
            ("tcp".to_string(), "127.0.0.1:8080".to_string())
        );
        // And a unix-bound state rebound to TCP is tcp (mismatch impossible).
        let unix = Host::Unix(std::path::PathBuf::from("/tmp/x.sock"));
        assert_eq!(
            AppState::for_host(&unix).rebound_to(&host).binding().0,
            "tcp"
        );
    }

    /// Zone-strip accept must stay exact: IPv4+zone and empty zone are
    /// not Go IPs; IPv6+zone is.
    #[test]
    fn parse_addr_go_zone_rules() {
        assert!(parse_addr_go("fe80::1%lo"));
        assert!(parse_addr_go("::1%eth0"));
        assert!(!parse_addr_go("127.0.0.1%lo"));
        assert!(!parse_addr_go("fe80::1%"));
        // "%25" in a raw Host is literal '%'+zone text for netip (zone
        // "25lo" after the '%'), which Go accepts as a scoped addr.
        assert!(parse_addr_go("fe80::1%25lo"));
    }

    /// `split_host_port`/`hostname_of` mirror Go's `URL.Hostname()`.
    #[test]
    fn split_host_port_matches_go() {
        // Post-']' remainder must be empty or :port; junk stays whole.
        assert_eq!(hostname_of("[::1]evil"), "[::1]evil");
        assert_eq!(hostname_of("[::1]:8080"), "::1");
        assert_eq!(hostname_of("[::1]:"), "::1");
        assert_eq!(hostname_of("[::1]:abc"), "[::1]:abc");
        assert_eq!(hostname_of("[fe80::1%lo]:8080"), "fe80::1%lo");
        // Empty port strips; non-numeric port does not.
        assert_eq!(hostname_of("localhost:"), "localhost");
        assert_eq!(hostname_of("localhost:abc"), "localhost:abc");
        assert_eq!(hostname_of("127.0.0.1:8080"), "127.0.0.1");
        assert_eq!(hostname_of("127.0.0.1"), "127.0.0.1");
    }

    /// `is_allowed_host` end-to-end for the review's divergence cases.
    #[test]
    fn is_allowed_host_divergence_cases() {
        let state = AppState::for_host(&Host::Tcp("127.0.0.1:8080".parse().unwrap()));
        // Over-allow fixed: junk after ']' is not the bracketed IP.
        assert!(!state.is_allowed_host("[::1]evil"));
        // Zone accepted (Go netip.ParseAddr), bare and bracketed.
        assert!(state.is_allowed_host("fe80::1%lo"));
        assert!(state.is_allowed_host("[fe80::1%lo]:8080"));
        assert!(state.is_allowed_host("[fe80::1%lo]"));
        // Empty port accepted as Go's validOptionalPort.
        assert!(state.is_allowed_host("localhost:"));
        assert!(state.is_allowed_host("127.0.0.1:"));
        // Non-numeric port: whole string is host -> rejected.
        assert!(!state.is_allowed_host("localhost:abc"));
        assert!(!state.is_allowed_host("evil.example"));
        assert!(state.is_allowed_host("LOCALHOST"));
        assert!(state.is_allowed_host("127.0.0.1:9999"));
    }

    /// `origin_host` mirrors Go `url.Parse(...).Host`.
    #[test]
    fn origin_host_matches_go() {
        // Userinfo stripped (last '@').
        assert_eq!(
            origin_host("http://user@localhost").as_deref(),
            Some("localhost")
        );
        assert_eq!(
            origin_host("http://user:pass@localhost:8080/x").as_deref(),
            Some("localhost:8080")
        );
        // Scheme-relative authority.
        assert_eq!(
            origin_host("//localhost:8080/p").as_deref(),
            Some("localhost:8080")
        );
        assert_eq!(
            origin_host("//user@localhost").as_deref(),
            Some("localhost")
        );
        // Bracket junk / invalid port / non-IP brackets are Go errors.
        assert_eq!(origin_host("http://[::1]evil"), None);
        assert_eq!(origin_host("http://[::1]:abc"), None);
        assert_eq!(origin_host("http://[localhost]/"), None);
        assert_eq!(
            origin_host("http://[::1]:8080/x").as_deref(),
            Some("[::1]:8080")
        );
        assert_eq!(origin_host("foo"), None);
        // Empty port is Go-valid; non-numeric port is a Go error.
        assert_eq!(
            origin_host("http://localhost:").as_deref(),
            Some("localhost:")
        );
        assert_eq!(origin_host("http://localhost:abc"), None);
    }

    // --- Task 4 login initiation endpoints (red first) ---------------------

    static LOGIN_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    static LOGIN_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    const LOGIN_ENV_VARS: &[&str] = &[
        "HOME",
        "CRUSH_GLOBAL_DATA",
        "CRUSH_COPILOT_DEVICE_CODE_URL",
        "CRUSH_COPILOT_ACCESS_TOKEN_URL",
        "CRUSH_COPILOT_TOKEN_URL",
        "CRUSH_OPENAI_TOKEN_URL",
        "CRUSH_OPENAI_AUTHORIZE_URL",
        "CRUSH_OPENAI_CALLBACK_PORTS",
        "CRUSH_XAI_TOKEN_URL",
        "CRUSH_XAI_AUTHORIZE_URL",
        "CRUSH_XAI_DEVICE_CODE_URL",
        "CRUSH_XAI_FORCE_DEVICE",
        "CRUSH_LOGIN_POLL_INTERVAL_MS",
        "CRUSH_LOGIN_FLOW_TIMEOUT_MS",
        "CRUSH_LOGIN_PERSIST_GATE_PATH",
    ];

    struct LoginMock {
        base: String,
        requests: std::sync::Arc<std::sync::Mutex<Vec<(String, String, String)>>>,
    }

    impl LoginMock {
        fn paths(&self) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .map(|(_, p, _)| p.clone())
                .collect()
        }
        fn count_path(&self, path: &str) -> usize {
            self.paths().iter().filter(|p| *p == path).count()
        }
        fn body_for(&self, idx: usize) -> String {
            self.requests.lock().unwrap()[idx].2.clone()
        }
    }

    async fn spawn_login_mock(routes: Vec<(&str, Vec<(u16, &str)>)>) -> LoginMock {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests: std::sync::Arc<std::sync::Mutex<Vec<(String, String, String)>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let reqs = requests.clone();
        let routes: Vec<(String, Vec<(u16, String)>)> = routes
            .into_iter()
            .map(|(p, rs)| {
                (
                    p.to_string(),
                    rs.into_iter().map(|(s, b)| (s, b.to_string())).collect(),
                )
            })
            .collect();
        tokio::spawn(async move {
            let mut counts: HashMap<String, usize> = HashMap::new();
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                // Read head + content-length body.
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        sock.read(&mut chunk),
                    )
                    .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break None,
                        Ok(Ok(n)) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break Some(pos + 4);
                            }
                            if buf.len() > 65536 {
                                break None;
                            }
                        }
                    }
                };
                let Some(head_end) = head_end else { continue };
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let content_len: usize = head
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .map(|v| v.trim().parse().unwrap_or(0))
                    })
                    .unwrap_or(0);
                while buf.len() < head_end + content_len {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let body = String::from_utf8_lossy(&buf[head_end..]).into_owned();
                let mut parts = head.split_whitespace();
                let _method = parts.next().unwrap_or_default().to_string();
                let target = parts.next().unwrap_or_default().to_string();
                let path = target.split('?').next().unwrap_or("").to_string();
                reqs.lock()
                    .unwrap()
                    .push((_method.clone(), path.clone(), body));
                let script = routes
                    .iter()
                    .find(|(p, _)| *p == path)
                    .map(|(_, rs)| rs.clone())
                    .unwrap_or_else(|| vec![(404, "{}".to_string())]);
                let idx = {
                    let c = counts.entry(path.clone()).or_insert(0);
                    let i = (*c).min(script.len() - 1);
                    *c += 1;
                    i
                };
                let (status, resp_body) = script[idx].clone();
                let status_text = match status {
                    200 => "OK",
                    400 => "Bad Request",
                    401 => "Unauthorized",
                    403 => "Forbidden",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {status_text}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.flush().await;
            }
        });
        LoginMock {
            base: format!("http://{addr}"),
            requests,
        }
    }

    struct LoginHarness {
        base: String,
        workspace_id: String,
        root: PathBuf,
        saved_env: Vec<(String, Option<String>)>,
        _env_guard: tokio::sync::MutexGuard<'static, ()>,
    }

    impl LoginHarness {
        fn global_file(&self) -> PathBuf {
            self.root.join("globaldata").join("crush.json")
        }
        fn global_json(&self) -> Value {
            let data = std::fs::read_to_string(self.global_file())
                .unwrap_or_else(|e| panic!("global file unreadable: {e}"));
            serde_json::from_str(&data).unwrap()
        }
        fn restore_env(&self) {
            for (k, v) in &self.saved_env {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        }
    }

    impl Drop for LoginHarness {
        fn drop(&mut self) {
            self.restore_env();
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    async fn login_harness(
        config: Value,
        mock_routes: Vec<(&str, Vec<(u16, &str)>)>,
        extra_env: &[(&str, &str)],
        pre_seed_global: Option<&str>,
    ) -> (LoginHarness, LoginMock) {
        login_harness_impl(config, mock_routes, extra_env, pre_seed_global, false).await
    }

    /// Harness with an explicit-server state
    /// (`AppState::explicit_for_host_with_data_dir`, the
    /// `crush server` path) instead of `with_registry` — the C1
    /// regression shape.
    async fn login_harness_explicit(
        config: Value,
        mock_routes: Vec<(&str, Vec<(u16, &str)>)>,
        extra_env: &[(&str, &str)],
        pre_seed_global: Option<&str>,
    ) -> (LoginHarness, LoginMock) {
        login_harness_impl(config, mock_routes, extra_env, pre_seed_global, true).await
    }

    async fn login_harness_impl(
        config: Value,
        mock_routes: Vec<(&str, Vec<(u16, &str)>)>,
        extra_env: &[(&str, &str)],
        pre_seed_global: Option<&str>,
        explicit: bool,
    ) -> (LoginHarness, LoginMock) {
        let guard = LOGIN_ENV_LOCK.lock().await;
        let saved_env: Vec<(String, Option<String>)> = LOGIN_ENV_VARS
            .iter()
            .map(|k| (k.to_string(), std::env::var(k).ok()))
            .collect();
        let n = LOGIN_COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "crush-login-test-{}-{nanos}-{n}",
            std::process::id()
        ));
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(root.join("home")).unwrap();
        std::fs::create_dir_all(root.join("globaldata")).unwrap();
        if let Some(seed) = pre_seed_global {
            std::fs::write(root.join("globaldata").join("crush.json"), seed).unwrap();
        }
        let mock = spawn_login_mock(mock_routes).await;
        let set = |k: &str, v: &str| unsafe { std::env::set_var(k, v) };
        set("HOME", root.join("home").to_str().unwrap());
        set(
            "CRUSH_GLOBAL_DATA",
            root.join("globaldata").to_str().unwrap(),
        );
        set(
            "CRUSH_COPILOT_DEVICE_CODE_URL",
            &format!("{}/login/device/code", mock.base),
        );
        set(
            "CRUSH_COPILOT_ACCESS_TOKEN_URL",
            &format!("{}/login/oauth/access_token", mock.base),
        );
        set(
            "CRUSH_COPILOT_TOKEN_URL",
            &format!("{}/copilot_internal/v2/token", mock.base),
        );
        set(
            "CRUSH_OPENAI_TOKEN_URL",
            &format!("{}/oauth/token", mock.base),
        );
        set(
            "CRUSH_OPENAI_AUTHORIZE_URL",
            &format!("{}/oauth/authorize", mock.base),
        );
        set("CRUSH_OPENAI_CALLBACK_PORTS", "0");
        set(
            "CRUSH_XAI_TOKEN_URL",
            &format!("{}/oauth2/token", mock.base),
        );
        set(
            "CRUSH_XAI_AUTHORIZE_URL",
            &format!("{}/oauth2/authorize", mock.base),
        );
        set(
            "CRUSH_XAI_DEVICE_CODE_URL",
            &format!("{}/oauth2/device/code", mock.base),
        );
        set("CRUSH_LOGIN_POLL_INTERVAL_MS", "10");
        set("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "20000");
        for (k, v) in extra_env {
            set(k, v);
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = if explicit {
            AppState::explicit_for_host_with_data_dir(&Host::Tcp(addr), root.clone())
        } else {
            AppState::new().with_registry(Registry::new(root.clone()))
        };
        let ws = state
            .registry
            .create(proto::Workspace {
                path: work.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(config),
                ..Default::default()
            })
            .expect("create login test workspace");
        tokio::spawn(async move {
            let host = Host::Tcp(addr);
            let _ = axum::serve(listener, router(state.rebound_to(&host))).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        (
            LoginHarness {
                base: format!("http://{addr}"),
                workspace_id: ws.id,
                root,
                saved_env,
                _env_guard: guard,
            },
            mock,
        )
    }

    async fn login_http(method: &str, url: &str, body: Option<Value>) -> (StatusCode, Value) {
        let client = reqwest::Client::new();
        let req = match method {
            "GET" => client.get(url),
            "DELETE" => client.delete(url),
            _ => client.post(url),
        };
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(serde_json::to_string(&b).unwrap()),
            None => req,
        };
        let resp = req.send().await.unwrap();
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        let json = serde_json::from_str(&text).unwrap_or(Value::Null);
        (StatusCode::from_u16(status.as_u16()).unwrap(), json)
    }

    async fn login_poll_status(h: &LoginHarness, provider: &str) -> Value {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        loop {
            let (status, body) = login_http(
                "GET",
                &format!(
                    "{}/v1/workspaces/{}/login/{}",
                    h.base, h.workspace_id, provider
                ),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "status poll: {body}");
            let st = body.get("status").and_then(Value::as_str).unwrap_or("");
            if st != "pending" {
                return body;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "login flow never settled: {body}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }

    fn login_query_param(url: &str, key: &str) -> String {
        let query = url.split('?').nth(1).unwrap_or_default();
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=')
                && k == key
            {
                return v.to_string();
            }
        }
        String::new()
    }

    fn login_jwt(payload_json: &str) -> String {
        use base64::Engine;
        let enc = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        format!(
            "{}.{}.sig",
            enc.encode(b"{\"alg\":\"none\"}"),
            enc.encode(payload_json.as_bytes())
        )
    }

    #[tokio::test]
    async fn login_copilot_device_flow_persists_and_completes() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![
                (
                    "/login/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"dc-1","user_code":"ABCD-1234","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#,
                    )],
                ),
                (
                    "/login/oauth/access_token",
                    vec![
                        (200, r#"{"error":"authorization_pending"}"#),
                        (200, r#"{"access_token":"gho-token"}"#),
                    ],
                ),
                (
                    "/copilot_internal/v2/token",
                    vec![(200, r#"{"token":"cop-access","expires_at":4102444800}"#)],
                ),
            ],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        assert_eq!(body["status"], "pending", "initiate: {body}");
        assert_eq!(body["provider"], "copilot");
        assert_eq!(body["user_code"], "ABCD-1234");
        assert_eq!(body["url"], "https://github.com/login/device");
        assert!(
            body["instructions"]
                .as_str()
                .unwrap_or_default()
                .contains("ABCD-1234"),
            "instructions carry the code: {body}"
        );
        assert!(
            mock.body_for(0).contains("client_id=Iv1.b507a08c87ecfe98"),
            "device request client_id: {}",
            mock.body_for(0)
        );
        let final_body = login_poll_status(&h, "copilot").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        let global = h.global_json();
        assert_eq!(
            global["providers"]["copilot"]["oauth"]["access_token"], "cop-access",
            "persisted oauth: {global}"
        );
        assert_eq!(
            global["providers"]["copilot"]["oauth"]["refresh_token"], "gho-token",
            "github token is the refresh token: {global}"
        );
        assert_eq!(
            global["providers"]["copilot"]["oauth"]["expires_at"].as_i64(),
            Some(4102444800),
            "expires_at persisted: {global}"
        );
        assert_eq!(
            global["providers"]["copilot"]["api_key"], "cop-access",
            "api_key mirror (Go SetProviderAPIKey oauth branch): {global}"
        );
        let (status, cfg) = login_http(
            "GET",
            &format!("{}/v1/workspaces/{}/config", h.base, h.workspace_id),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            cfg["providers"]["copilot"]["oauth"]["access_token"],
            "cop-access"
        );
    }

    #[tokio::test]
    async fn login_openai_browser_flow_persists_oauth_only() {
        let id_token = login_jwt(r#"{"chatgpt_account_id":"acct-123"}"#);
        let token_body = format!(
            r#"{{"access_token":"oa-access","refresh_token":"oa-refresh","id_token":"{id_token}","expires_in":3600}}"#
        );
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth/token",
                vec![(200, Box::leak(token_body.into_boxed_str()) as &str)],
            )],
            &[],
            Some(r#"{"providers":{"openai":{"api_key":"old-key"}}}"#),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/openai", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        assert_eq!(body["status"], "pending", "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        assert!(url.contains("/auth/start"), "handoff url: {url}");
        assert!(
            auth_url.contains("/oauth/authorize"),
            "auth url: {auth_url}"
        );
        assert!(
            auth_url.contains("code_challenge="),
            "pkce in auth url: {auth_url}"
        );
        let state = login_query_param(&auth_url, "state");
        assert!(!state.is_empty(), "state in auth url: {auth_url}");
        // Drive the loopback callback on the handoff origin.
        let origin = url
            .split("/auth/start")
            .next()
            .unwrap_or_default()
            .to_string();
        let cb = reqwest::Client::new()
            .get(format!(
                "{origin}/auth/callback?code=test-code&state={state}"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(cb.status().as_u16(), 200, "callback page");
        let final_body = login_poll_status(&h, "openai").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        let captured = mock
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.2.clone())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            captured.contains("grant_type=authorization_code"),
            "exchange grant: {captured}"
        );
        assert!(
            captured.contains("code=test-code"),
            "exchange code: {captured}"
        );
        assert!(
            captured.contains("code_verifier="),
            "exchange verifier: {captured}"
        );
        let global = h.global_json();
        assert_eq!(
            global["providers"]["openai"]["oauth"]["access_token"], "oa-access",
            "persisted oauth: {global}"
        );
        assert_eq!(
            global["providers"]["openai"]["oauth"]["account_id"], "acct-123",
            "account from id_token claims: {global}"
        );
        assert!(
            global["providers"]["openai"]
                .as_object()
                .and_then(|o| o.get("api_key"))
                .is_none(),
            "openai oauth login removes api_key (either/or): {global}"
        );
    }

    #[tokio::test]
    async fn login_grok_browser_flow_persists_and_completes() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![(
                    200,
                    r#"{"access_token":"xai-access","refresh_token":"xai-refresh","id_token":"","expires_in":3600}"#,
                )],
            )],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        assert_eq!(body["status"], "pending", "initiate: {body}");
        assert_eq!(body["provider"], "xai");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        assert!(url.contains("/auth/start"), "handoff url: {url}");
        assert!(auth_url.contains("nonce="), "nonce in auth url: {auth_url}");
        let state = login_query_param(&auth_url, "state");
        let origin = url
            .split("/auth/start")
            .next()
            .unwrap_or_default()
            .to_string();
        // CORS preflight from accounts.x.ai must not settle the flow.
        let preflight = reqwest::Client::new()
            .request(reqwest::Method::OPTIONS, format!("{origin}/callback"))
            .send()
            .await
            .unwrap();
        assert_eq!(preflight.status().as_u16(), 204, "preflight");
        assert_eq!(
            preflight
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("https://accounts.x.ai"),
            "preflight ACAO"
        );
        let cb = reqwest::Client::new()
            .get(format!("{origin}/callback?code=grok-code&state={state}"))
            .send()
            .await
            .unwrap();
        assert_eq!(cb.status().as_u16(), 200, "callback page");
        let final_body = login_poll_status(&h, "grok").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        assert_eq!(mock.count_path("/oauth2/token"), 1);
        let global = h.global_json();
        assert_eq!(
            global["providers"]["xai"]["oauth"]["access_token"], "xai-access",
            "persisted under xai: {global}"
        );
        assert_eq!(
            global["providers"]["xai"]["api_key"], "xai-access",
            "api_key mirror: {global}"
        );
        assert!(
            global
                .get("providers")
                .and_then(|p| p.get("grok"))
                .is_none(),
            "no grok provider key: {global}"
        );
    }

    #[tokio::test]
    async fn login_grok_device_fallback_completes() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![
                (
                    "/oauth2/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"gdc-1","user_code":"WXYZ-9876","verification_uri":"https://x.ai/device","expires_in":900,"interval":1}"#,
                    )],
                ),
                (
                    "/oauth2/token",
                    vec![
                        (400, r#"{"error":"authorization_pending"}"#),
                        (
                            200,
                            r#"{"access_token":"xai-dev-access","refresh_token":"xai-dev-refresh","id_token":"","expires_in":3600}"#,
                        ),
                    ],
                ),
            ],
            &[("CRUSH_XAI_FORCE_DEVICE", "1")],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/xai", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        assert_eq!(body["user_code"], "WXYZ-9876", "initiate: {body}");
        assert_eq!(body["url"], "https://x.ai/device");
        let final_body = login_poll_status(&h, "xai").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        assert!(mock.count_path("/oauth2/device/code") >= 1);
        let global = h.global_json();
        assert_eq!(
            global["providers"]["xai"]["oauth"]["access_token"], "xai-dev-access",
            "persisted: {global}"
        );
    }

    #[tokio::test]
    async fn login_already_logged_in_messages_per_provider() {
        let oauth =
            serde_json::json!({"access_token":"tok","expires_in":3600,"expires_at":4102444800i64});
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{
                "copilot":{"oauth":oauth},
                "openai":{"oauth":oauth},
                "xai":{"oauth":oauth}
            }}),
            vec![],
            &[],
            Some("{}"),
        )
        .await;
        let cases = [
            (
                "copilot",
                "You are already logged in to GitHub Copilot.\nUse --force to re-authenticate.",
            ),
            (
                "openai",
                "You are already logged in to OpenAI with a ChatGPT account.\nUse --force to re-authenticate.",
            ),
            (
                "grok",
                "You are already logged in to xAI with a Grok account.\nUse --force to re-authenticate.",
            ),
        ];
        for (provider, message) in cases {
            let (status, body) = login_http(
                "POST",
                &format!(
                    "{}/v1/workspaces/{}/login/{}",
                    h.base, h.workspace_id, provider
                ),
                Some(serde_json::json!({})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{provider}: {body}");
            assert_eq!(body["status"], "already_logged_in", "{provider}: {body}");
            assert_eq!(body["message"], message, "{provider}");
        }
        assert_eq!(mock.paths().len(), 0, "no upstream calls when logged in");
    }

    #[tokio::test]
    async fn login_force_replaces_existing_credential() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{"copilot":{"oauth":{
                "access_token":"old-access","refresh_token":"old-gh","expires_in":3600,"expires_at":4102444800i64
            }}}}),
            vec![
                (
                    "/login/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"dc-2","user_code":"ZZZZ-1111","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#,
                    )],
                ),
                (
                    "/login/oauth/access_token",
                    vec![(200, r#"{"access_token":"gho-new"}"#)],
                ),
                (
                    "/copilot_internal/v2/token",
                    vec![(200, r#"{"token":"cop-new","expires_at":4102444800}"#)],
                ),
            ],
            &[],
            Some(r#"{"providers":{"copilot":{"api_key":"old-access"}}}"#),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            Some(serde_json::json!({"force":true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "force initiate: {body}");
        assert_eq!(
            body["status"], "pending",
            "force skips short-circuit: {body}"
        );
        assert!(
            mock.count_path("/login/device/code") >= 1,
            "device flow ran"
        );
        let final_body = login_poll_status(&h, "copilot").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        let global = h.global_json();
        assert_eq!(
            global["providers"]["copilot"]["oauth"]["access_token"], "cop-new",
            "replaced: {global}"
        );
    }

    #[tokio::test]
    async fn login_concurrent_initiation_single_flight() {
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![
                (
                    "/login/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"dc-3","user_code":"CCCC-2222","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#,
                    )],
                ),
                (
                    "/login/oauth/access_token",
                    vec![(200, r#"{"error":"authorization_pending"}"#)],
                ),
            ],
            &[],
            Some("{}"),
        )
        .await;
        let url = format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id);
        let (status, body) = login_http("POST", &url, Some(serde_json::json!({}))).await;
        assert_eq!(status, StatusCode::OK, "first: {body}");
        assert_eq!(body["status"], "pending");
        let (status, body) = login_http("POST", &url, Some(serde_json::json!({}))).await;
        assert_eq!(status, StatusCode::CONFLICT, "second single-flight: {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("login already in progress"),
            "single-flight text: {body}"
        );
        let (status, body) = login_http(
            "POST",
            &format!("{url}/cancel"),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "cleanup cancel: {body}");
    }

    #[tokio::test]
    async fn login_cancel_abandons_and_file_untouched() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![("/oauth2/token", vec![(200, "{}")])],
            &[],
            Some(sentinel),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "cancel: {body}");
        assert_eq!(body["status"], "cancelled");
        let (status, body) = login_http(
            "GET",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "pending cleaned: {body}");
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "config file untouched on abandon");
        // A fresh initiation succeeds after abandon.
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "re-initiate: {body}");
        assert_eq!(body["status"], "pending");
        let _ = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
    }

    #[tokio::test]
    async fn login_denied_cleans_pending_and_file_untouched() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![
                (
                    "/login/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"dc-4","user_code":"DDDD-3333","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#,
                    )],
                ),
                (
                    "/login/oauth/access_token",
                    vec![(200, r#"{"error":"access_denied"}"#)],
                ),
            ],
            &[],
            Some(sentinel),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let final_body = login_poll_status(&h, "copilot").await;
        assert_eq!(final_body["status"], "failed", "final: {final_body}");
        assert!(
            final_body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("authorization failed: access_denied"),
            "deny text: {final_body}"
        );
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "config file untouched on deny");
        // Terminal state does not block a fresh initiation.
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "re-initiate: {body}");
        assert_eq!(body["status"], "pending");
        let _ = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/copilot/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
    }

    #[tokio::test]
    async fn login_timeout_cleans_pending_and_file_untouched() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![("/oauth2/token", vec![(200, "{}")])],
            &[("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "300")],
            Some(sentinel),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        assert_eq!(body["status"], "pending");
        let final_body = login_poll_status(&h, "grok").await;
        assert_eq!(final_body["status"], "failed", "final: {final_body}");
        assert!(
            final_body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("timed out"),
            "timeout text: {final_body}"
        );
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "config file untouched on timeout");
    }

    #[tokio::test]
    async fn login_grok_pasted_code_completes() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![(
                    200,
                    r#"{"access_token":"xai-paste-access","refresh_token":"xai-paste-refresh","id_token":"","expires_in":3600}"#,
                )],
            )],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        let state = login_query_param(&auth_url, "state");
        // State mismatch paste is rejected and the flow keeps waiting.
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/code",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({
                "code": format!("http://127.0.0.1/callback?code=pasted&state=wrong-{state}")
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "bad state: {body}");
        // Full callback URL paste completes (Go CompleteWithCode).
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/code",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({
                "code": format!("http://127.0.0.1/callback?code=pasted-code&state={state}")
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "code complete: {body}");
        assert_eq!(body["status"], "complete", "code complete: {body}");
        let final_body = login_poll_status(&h, "grok").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        assert_eq!(mock.count_path("/oauth2/token"), 1);
        let global = h.global_json();
        assert_eq!(
            global["providers"]["xai"]["oauth"]["access_token"], "xai-paste-access",
            "persisted: {global}"
        );
    }

    #[tokio::test]
    async fn login_hyper_unsupported_and_unknown_platform() {
        let (h, _mock) =
            login_harness(serde_json::json!({"providers":{}}), vec![], &[], Some("{}")).await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/hyper", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "hyper: {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("not supported"),
            "hyper text: {body}"
        );
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/bogus", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "bogus: {body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("unknown platform: bogus"),
            "unknown text: {body}"
        );
        let (status, _) = login_http(
            "POST",
            &format!("{}/v1/workspaces/nope/login/copilot", h.base),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "unknown workspace 404s");
    }

    // --- Fix round 1: C1 / I1 / I2 / I3 -----------------------------------

    /// C1: the explicit-server state (`crush server`) swaps in a
    /// fresh explicit registry; login_flows must be rebuilt
    /// against it or every login 404s against the empty original
    /// registry.
    #[tokio::test]
    async fn login_explicit_registry_state_resolves_workspace() {
        let (h, _mock) = login_harness_explicit(
            serde_json::json!({"providers":{}}),
            vec![
                (
                    "/login/device/code",
                    vec![(
                        200,
                        r#"{"device_code":"dc-x","user_code":"EXPL-0001","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#,
                    )],
                ),
                (
                    "/login/oauth/access_token",
                    vec![(200, r#"{"error":"authorization_pending"}"#)],
                ),
            ],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "explicit initiate: {body}");
        assert_eq!(body["status"], "pending", "explicit initiate: {body}");
        let (status, body) = login_http(
            "GET",
            &format!("{}/v1/workspaces/{}/login/copilot", h.base, h.workspace_id),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "explicit status: {body}");
        assert_eq!(body["status"], "pending");
        let _ = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/copilot/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
    }

    /// I1: callback finisher fails (token endpoint 500) ⇒ flow
    /// Failed; a later paste sees the ACTUAL failed outcome and
    /// runs NO second exchange.
    #[tokio::test]
    async fn login_paste_after_callback_failure_no_second_exchange() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![
                    (500, r#"{"error":"server_error"}"#),
                    (
                        200,
                        r#"{"access_token":"xai-second","refresh_token":"r2","id_token":"","expires_in":3600}"#,
                    ),
                ],
            )],
            &[],
            Some(sentinel),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        let state = login_query_param(&auth_url, "state");
        let origin = url
            .split("/auth/start")
            .next()
            .unwrap_or_default()
            .to_string();
        let cb = reqwest::Client::new()
            .get(format!("{origin}/callback?code=cb-code&state={state}"))
            .send()
            .await
            .unwrap();
        assert_eq!(cb.status().as_u16(), 200, "callback page");
        let failed = login_poll_status(&h, "grok").await;
        assert_eq!(failed["status"], "failed", "failed: {failed}");
        assert_eq!(
            mock.count_path("/oauth2/token"),
            1,
            "one exchange by callback"
        );
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/code",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({"code":"pasted-code"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "paste after failure: {body}");
        assert_eq!(
            body["status"], "failed",
            "paste sees actual outcome: {body}"
        );
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("exchange authorization code"),
            "stored failure text: {body}"
        );
        assert_eq!(
            mock.count_path("/oauth2/token"),
            1,
            "paste ran no second exchange"
        );
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "file untouched");
    }

    /// I1 race: callback and paste finish concurrently — exactly
    /// one persist lands (joint pair consistent) and the paste
    /// caller observes the winner's complete outcome.
    #[tokio::test]
    async fn login_concurrent_callback_and_paste_single_persist() {
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![
                    (
                        200,
                        r#"{"access_token":"race-a","refresh_token":"ra","id_token":"","expires_in":3600}"#,
                    ),
                    (
                        200,
                        r#"{"access_token":"race-b","refresh_token":"rb","id_token":"","expires_in":3600}"#,
                    ),
                ],
            )],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        let state = login_query_param(&auth_url, "state");
        let origin = url
            .split("/auth/start")
            .next()
            .unwrap_or_default()
            .to_string();
        let paste_url = format!(
            "{}/v1/workspaces/{}/login/grok/code",
            h.base, h.workspace_id
        );
        let cb_url = format!("{origin}/callback?code=cb-code&state={state}");
        let (cb, paste) = tokio::join!(
            async {
                reqwest::Client::new()
                    .get(&cb_url)
                    .send()
                    .await
                    .unwrap()
                    .status()
                    .as_u16()
            },
            login_http(
                "POST",
                &paste_url,
                Some(serde_json::json!({"code":"pasted-code"})),
            ),
        );
        assert_eq!(cb, 200, "callback page");
        assert_eq!(paste.0, StatusCode::OK, "paste: {}", paste.1);
        assert_eq!(
            paste.1["status"], "complete",
            "paste sees winner: {}",
            paste.1
        );
        let final_body = login_poll_status(&h, "grok").await;
        assert_eq!(final_body["status"], "complete", "final: {final_body}");
        let exchanges = mock.count_path("/oauth2/token");
        assert!(
            (1..=2).contains(&exchanges),
            "exchanges bounded by racers: {exchanges}"
        );
        let global = h.global_json();
        let oauth = global["providers"]["xai"]["oauth"]["access_token"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        assert!(
            oauth == "race-a" || oauth == "race-b",
            "one persisted token: {global}"
        );
        assert_eq!(
            global["providers"]["xai"]["api_key"], oauth,
            "joint pair consistent (single persist): {global}"
        );
    }

    /// Shared gated-persist driver for I2/I3: initiate grok,
    /// install the persist gate, drive the callback (exchange
    /// lands, finisher holds at the gate), and return the
    /// callback origin. The caller then cancels or deletes,
    /// releases the gate, and asserts the file.
    async fn login_gated_grok_finisher(h: &LoginHarness, mock: &LoginMock) -> String {
        let gate = h.root.join("persist-gate");
        unsafe { std::env::set_var("CRUSH_LOGIN_PERSIST_GATE_PATH", gate.to_str().unwrap()) };
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let auth_url = body["auth_url"].as_str().unwrap_or_default().to_string();
        let state = login_query_param(&auth_url, "state");
        let origin = url
            .split("/auth/start")
            .next()
            .unwrap_or_default()
            .to_string();
        let cb = reqwest::Client::new()
            .get(format!("{origin}/callback?code=cb-code&state={state}"))
            .send()
            .await
            .unwrap();
        assert_eq!(cb.status().as_u16(), 200, "callback page");
        // Exchange landed; the finisher now holds at the gate
        // (or is between exchange and claim — either way the
        // cancel/delete below must win before any write).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while mock.count_path("/oauth2/token") < 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "exchange never landed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        origin
    }

    /// I2: cancel landing while the finisher is gated mid-persist
    /// aborts the writes — file byte-identical, slot freed.
    #[tokio::test]
    async fn login_cancel_during_persist_gate_file_untouched() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![(
                    200,
                    r#"{"access_token":"gated-access","refresh_token":"gated-refresh","id_token":"","expires_in":3600}"#,
                )],
            )],
            &[],
            Some(sentinel),
        )
        .await;
        let _origin = login_gated_grok_finisher(&h, &mock).await;
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "cancel: {body}");
        assert_eq!(body["status"], "cancelled");
        std::fs::write(h.root.join("persist-gate"), b"open").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "abandoned persist wrote nothing");
        // Slot freed: a fresh initiation succeeds.
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "re-initiate: {body}");
        assert_eq!(body["status"], "pending");
        let _ = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/cancel",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({})),
        )
        .await;
    }

    /// I3: deleting the workspace mid-flow cancels its login
    /// flows — the loopback listener port is freed for rebind.
    #[tokio::test]
    async fn login_workspace_delete_midflow_frees_listener() {
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![("/oauth2/token", vec![(200, "{}")])],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let port: u16 = url
            .split("127.0.0.1:")
            .nth(1)
            .and_then(|rest| rest.split('/').next())
            .and_then(|p| p.parse().ok())
            .expect("callback port in start url");
        let (status, _) = login_http(
            "DELETE",
            &format!(
                "{}/v1/workspaces/{}?client_id=550e8400-e29b-41d4-a716-446655440000",
                h.base, h.workspace_id
            ),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "delete workspace");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(_bound) => break,
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "callback listener port {port} never freed after workspace delete"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// I3: a flow whose finisher is gated mid-persist when the
    /// workspace is deleted must not persist credentials.
    #[tokio::test]
    async fn login_completing_after_delete_does_not_persist() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![(
                    200,
                    r#"{"access_token":"gated-access","refresh_token":"gated-refresh","id_token":"","expires_in":3600}"#,
                )],
            )],
            &[],
            Some(sentinel),
        )
        .await;
        let _origin = login_gated_grok_finisher(&h, &mock).await;
        let (status, _) = login_http(
            "DELETE",
            &format!(
                "{}/v1/workspaces/{}?client_id=550e8400-e29b-41d4-a716-446655440000",
                h.base, h.workspace_id
            ),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "delete workspace");
        std::fs::write(h.root.join("persist-gate"), b"open").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "post-delete completion wrote nothing");
    }

    // --- Fix round 2: N1 loser bound / N2 retire eviction ---------------

    /// N1: a paste loser waiting on a gated (wedged) claimer is
    /// bounded by the flow timeout — it settles the entry
    /// Failed(timeout) and returns that outcome instead of
    /// spinning behind Completing forever.
    #[tokio::test]
    async fn login_loser_wait_bounded_by_flow_timeout() {
        let sentinel = r#"{"providers":{}}"#;
        let (h, mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![(
                "/oauth2/token",
                vec![(
                    200,
                    r#"{"access_token":"gated-access","refresh_token":"gated-refresh","id_token":"","expires_in":3600}"#,
                )],
            )],
            &[("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "400")],
            Some(sentinel),
        )
        .await;
        let _origin = login_gated_grok_finisher(&h, &mock).await;
        // Let the callback claimer park at the persist gate so
        // the paste below is deterministically a loser.
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let (status, body) = login_http(
            "POST",
            &format!(
                "{}/v1/workspaces/{}/login/grok/code",
                h.base, h.workspace_id
            ),
            Some(serde_json::json!({"code":"pasted-code"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "bounded loser: {body}");
        assert_eq!(body["status"], "failed", "bounded loser outcome: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("timed out"),
            "timeout text: {body}"
        );
        assert_eq!(mock.count_path("/oauth2/token"), 1, "loser never exchanged");
        let (status, body) = login_http(
            "GET",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "status: {body}");
        assert_eq!(body["status"], "failed", "settled, not pending: {body}");
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "file untouched");
        // Release the gate: the late claimer rechecks and writes
        // nothing (stored Failed outcome stands).
        std::fs::write(h.root.join("persist-gate"), b"open").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let on_disk = std::fs::read_to_string(h.global_file()).unwrap();
        assert_eq!(on_disk, sentinel, "late claimer wrote nothing");
    }

    /// N2: retiring the workspace's last client removes the
    /// workspace and evicts its login flows (listener freed),
    /// mirroring the workspace-delete path.
    #[tokio::test]
    async fn login_client_retire_frees_listener() {
        let (h, _mock) = login_harness(
            serde_json::json!({"providers":{}}),
            vec![("/oauth2/token", vec![(200, "{}")])],
            &[],
            Some("{}"),
        )
        .await;
        let (status, body) = login_http(
            "POST",
            &format!("{}/v1/workspaces/{}/login/grok", h.base, h.workspace_id),
            Some(serde_json::json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "initiate: {body}");
        let url = body["url"].as_str().unwrap_or_default().to_string();
        let port: u16 = url
            .split("127.0.0.1:")
            .nth(1)
            .and_then(|rest| rest.split('/').next())
            .and_then(|p| p.parse().ok())
            .expect("callback port in start url");
        let (status, _) = login_http(
            "DELETE",
            &format!("{}/v1/clients/550e8400-e29b-41d4-a716-446655440000", h.base),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "retire client");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(_bound) => break,
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "callback listener port {port} never freed after client retire"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    }
}
