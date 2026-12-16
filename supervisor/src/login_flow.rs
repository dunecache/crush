//! Login initiation flows for the `login/{provider}` endpoints
//! (Task 4): GitHub Copilot device flow, OpenAI (ChatGPT) browser
//! callback flow, and xAI (Grok) browser/device flows, mirroring
//! `internal/cmd/login.go` + `internal/login/` + `internal/oauth/`
//! on the Rust supervisor side.
//!
//! Endpoint surface (shapes pinned by the Task 4 builder):
//!
//! - `POST /v1/workspaces/{id}/login/{provider}` `{force}` —
//!   immediate user-action payload (`url`, plus `user_code` /
//!   `auth_url` / `instructions` where the provider has them), or a
//!   terminal `already_logged_in` / `complete` (Copilot disk-token
//!   shortcut) payload. One pending flow per (workspace, provider):
//!   a concurrent initiation is a 409.
//! - `GET /v1/workspaces/{id}/login/{provider}` — poll the flow:
//!   `pending` / `complete` / `failed` (+ Go-shaped `error` text).
//!   Terminal states stay readable until the next initiation.
//! - `POST .../login/{provider}/cancel` — abandon: pending entry
//!   removed, listeners/polls stop, config file untouched.
//! - `POST .../login/{provider}/code` `{code}` — Grok browser-flow
//!   paste fallback only (Go `CompleteWithCode`): a bare code or a
//!   full callback URL; exchange failure keeps the flow pending,
//!   exactly as Go's TUI paste failure keeps waiting.
//!
//! Completion persists ONLY on success, through
//! `config_file::write_config_field` to the global-data config
//! (Go `ScopeGlobal`, `DiscoveryEnv::global_data`) with the exact
//! `SetProviderAPIKey` oauth-branch field set
//! (`providers.<id>.oauth` always; `providers.<id>.api_key` mirror
//! except OpenAI, whose login removes `api_key`), then applies the
//! same write to the workspace snapshot so serve-time resolution
//! sees the credential immediately. Deny/timeout/abandon never
//! touch the file.
//!
//! Hyper is deliberately NOT served here: the Rust endpoint answers
//! an unsupported error and the Go thin client keeps the in-process
//! Hyper flow in every mode (see task-4 report).
//!
//! Provider endpoint URLs resolve from env overrides so tests can
//! point flows at loopback mocks (the `oauth_exchange` seam
//! pattern): `CRUSH_COPILOT_DEVICE_CODE_URL`,
//! `CRUSH_COPILOT_ACCESS_TOKEN_URL`, `CRUSH_OPENAI_AUTHORIZE_URL`,
//! `CRUSH_OPENAI_CALLBACK_PORTS`, `CRUSH_XAI_AUTHORIZE_URL`,
//! `CRUSH_XAI_DEVICE_CODE_URL`, `CRUSH_XAI_FORCE_DEVICE` (test seam
//! for the Grok device fallback), `CRUSH_LOGIN_POLL_INTERVAL_MS`
//! and `CRUSH_LOGIN_FLOW_TIMEOUT_MS` (test seams; absent ⇒ Go
//! defaults: provider interval / 10 minutes).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use base64::Engine;
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify, oneshot};

use crate::broker::Broker;
use crate::config_file::{
    DiscoveryEnv, remove_config_field, write_config_field, write_config_fields,
};
use crate::oauth_exchange::{
    COPILOT_CLIENT_ID, OPENAI_CLIENT_ID, OPENAI_ISSUER, XAI_CLIENT_ID, copilot_exchange,
    copilot_refresh_token_from_disk, exchange_authorization_code, form_encode, go_quote_str,
    read_body, token_value, xai_token_endpoint,
};
use crate::workspace::{ProviderCredential, Registry, RegistryError};

/// Whole-flow deadline, mirroring Go's 10-minute login contexts
/// (`internal/login/login.go:87` runCLI, `tui.go:446` waitCmd).
pub const LOGIN_FLOW_TIMEOUT: Duration = Duration::from_secs(600);

const OPENAI_SCOPE: &str = "openid profile email offline_access";
const XAI_SCOPE: &str = "openid profile email offline_access grok-cli:access \
api:access conversations:read conversations:write workspaces:read workspaces:write";
const COPILOT_USER_AGENT: &str = "GitHubCopilotChat/0.32.4";

fn flow_timeout() -> Duration {
    match std::env::var("CRUSH_LOGIN_FLOW_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        Some(ms) => Duration::from_millis(ms),
        None => LOGIN_FLOW_TIMEOUT,
    }
}

fn poll_interval_override() -> Option<Duration> {
    std::env::var("CRUSH_LOGIN_POLL_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
}

fn env_truthy(name: &str) -> bool {
    match std::env::var(name) {
        Ok(v) => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"),
        Err(_) => false,
    }
}

fn env_or(name: &str, default: &str) -> String {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => v,
        _ => default.to_string(),
    }
}

fn random_b64url(n: usize) -> Result<String, String> {
    use ring::rand::SecureRandom;
    let mut buf = vec![0u8; n];
    ring::rand::SystemRandom::new()
        .fill(&mut buf)
        .map_err(|_| "failed to generate random bytes for OAuth flow".to_string())?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buf))
}

fn pkce_s256_challenge(verifier: &str) -> String {
    use sha2::Digest;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(sha2::Sha256::digest(verifier.as_bytes()))
}

fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// One of the three Rust-served login providers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderKind {
    Copilot,
    OpenAI,
    Xai,
}

impl ProviderKind {
    /// Persisted provider id (Go `SetProviderAPIKey` providerID:
    /// grok login persists under `xai`).
    pub fn persisted(self) -> &'static str {
        match self {
            ProviderKind::Copilot => "copilot",
            ProviderKind::OpenAI => "openai",
            ProviderKind::Xai => "xai",
        }
    }

    /// The exact already-logged-in lines `internal/cmd/login.go`
    /// prints per provider.
    fn already_logged_in_message(self) -> &'static str {
        match self {
            ProviderKind::Copilot => {
                "You are already logged in to GitHub Copilot.\nUse --force to re-authenticate."
            }
            ProviderKind::OpenAI => {
                "You are already logged in to OpenAI with a ChatGPT account.\nUse --force to re-authenticate."
            }
            ProviderKind::Xai => {
                "You are already logged in to xAI with a Grok account.\nUse --force to re-authenticate."
            }
        }
    }
}

/// Result of parsing a `{provider}` path segment with Go's
/// `loginCmd` alias table (`internal/cmd/login.go:64`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedProvider {
    Kind(ProviderKind),
    Hyper,
}

/// Parses a provider argument; `Err` carries the raw argument for
/// Go's `unknown platform: %s` text.
pub fn parse_provider(arg: &str) -> Result<ParsedProvider, String> {
    match arg {
        "copilot" | "github" | "github-copilot" => Ok(ParsedProvider::Kind(ProviderKind::Copilot)),
        "openai" | "chatgpt" => Ok(ParsedProvider::Kind(ProviderKind::OpenAI)),
        "grok" | "xai" => Ok(ParsedProvider::Kind(ProviderKind::Xai)),
        "hyper" => Ok(ParsedProvider::Hyper),
        other => Err(other.to_string()),
    }
}

/// Errors mapped to HTTP by the server handlers.
#[derive(Debug)]
pub enum LoginError {
    WorkspaceNotFound,
    AlreadyInProgress(&'static str),
    HyperUnsupported,
    UnknownPlatform(String),
    NoFlow(&'static str),
    BadRequest(String),
    Upstream(String),
}

/// Immediate payload of a successful initiation.
#[derive(Debug, Serialize)]
pub struct LoginInitiateResponse {
    pub status: String,
    pub provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in: Option<i64>,
}

/// Poll payload for an existing flow.
#[derive(Debug, Serialize)]
pub struct LoginStatusResponse {
    pub status: String,
    pub provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
enum FlowState {
    Pending,
    Completing,
    Complete,
    Failed(String),
    Cancelled,
}

impl FlowState {
    fn label(&self) -> &'static str {
        match self {
            FlowState::Pending | FlowState::Completing => "pending",
            FlowState::Complete => "complete",
            FlowState::Failed(_) => "failed",
            FlowState::Cancelled => "cancelled",
        }
    }
    fn is_terminal(&self) -> bool {
        matches!(
            self,
            FlowState::Complete | FlowState::Failed(_) | FlowState::Cancelled
        )
    }
}

/// Outcome of a completion attempt, reported to the caller as the
/// entry's ACTUAL terminal state (claim-wins arbitration: losers
/// observe the winner's outcome, never a fabricated success).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompleteOutcome {
    Complete,
    Failed(String),
    Cancelled,
}

/// Sentinel error text carrying a gated cancel out of the persist
/// block (compared by equality, never surfaced to clients).
const CANCELLED_MARKER: &str = "\u{1}login-cancelled";

#[derive(Debug, Clone, Default)]
struct CallbackQuery {
    code: String,
    state: String,
    error: String,
    error_description: String,
}

struct FlowEntry {
    id: String,
    kind: ProviderKind,
    state: Mutex<FlowState>,
    /// Woken on every state transition so completion losers
    /// re-check promptly (claim-wins arbitration waits).
    state_notify: Notify,
    cancelled: AtomicBool,
    cancel_notify: Notify,
    browser_tx: Mutex<Option<oneshot::Sender<CallbackQuery>>>,
    browser_rx: Mutex<Option<oneshot::Receiver<CallbackQuery>>>,
    /// Grok browser-flow paste-fallback material (Go
    /// `CompleteWithCode`): verifier/redirect/state of the pending
    /// browser flow; `None` for every other flow shape. Set once
    /// at browser start under the lock, read by the paste endpoint.
    paste: Mutex<Option<(String, String, String)>>,
    /// Ownership token of the current Completing claimer (fix
    /// round 2): the claim-settle drop guard only settles the
    /// entry when the token still matches its own claim.
    claim_token: Mutex<Option<u64>>,
    claim_seq: std::sync::atomic::AtomicU64,
}

impl FlowEntry {
    fn new(id: String, kind: ProviderKind) -> Self {
        FlowEntry {
            id,
            kind,
            state: Mutex::new(FlowState::Pending),
            state_notify: Notify::new(),
            cancelled: AtomicBool::new(false),
            cancel_notify: Notify::new(),
            browser_tx: Mutex::new(None),
            browser_rx: Mutex::new(None),
            paste: Mutex::new(None),
            claim_token: Mutex::new(None),
            claim_seq: std::sync::atomic::AtomicU64::new(0),
        }
    }
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Drop guard for a reserved single-flight slot (fix round 1,
/// mirroring prompt_service's pending-guard pattern): if the
/// initiate future is dropped before the poll/listener tasks are
/// spawned (client disconnect mid-initiation), the reservation
/// is released — entry cancelled and evicted — instead of
/// blocking re-login with a phantom pending slot until restart.
/// Disarmed on every normal return path once ownership passes
/// to the spawned tasks (or the flow completes synchronously).
struct LoginReserveGuard {
    flows: LoginFlows,
    workspace_id: String,
    persisted: &'static str,
    entry: Arc<FlowEntry>,
    armed: bool,
}

impl LoginReserveGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LoginReserveGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.entry.cancelled.store(true, Ordering::SeqCst);
        self.entry.cancel_notify.notify_waiters();
        if let Ok(mut state) = self.entry.state.try_lock()
            && matches!(&*state, FlowState::Pending)
        {
            *state = FlowState::Cancelled;
        }
        if let Ok(mut paste) = self.entry.paste.try_lock() {
            *paste = None;
        }
        self.entry.state_notify.notify_waiters();
        self.flows
            .remove_entry(&self.workspace_id, self.persisted, &self.entry);
    }
}

/// Settle-on-drop guard for a completion claimer (fix round 2):
/// droppable claimers (paste `/code` handler, copilot-disk
/// initiate handler) arm this after winning the
/// Pending→Completing claim. If their future is dropped
/// (client disconnect) while they still own the claim, Drop
/// settles the entry `Failed("authentication canceled")` —
/// claim-token checked, terminal-immutable otherwise — instead
/// of leaving Completing wedged forever (losers would spin and
/// the slot would 409 until restart). Disarmed once the
/// claimer itself sets the terminal state. Spawned browser/
/// device claimers also arm it: a task abort settles the same
/// way. Drop is synchronous (`try_lock` only); a contended
/// lock simply skips the settle and the bounded loser wait
/// (below) is the backstop.
struct LoginClaimGuard {
    entry: Arc<FlowEntry>,
    token: u64,
    armed: bool,
}

impl LoginClaimGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LoginClaimGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut transitioned = false;
        if let Ok(mut state) = self.entry.state.try_lock()
            && matches!(&*state, FlowState::Completing)
        {
            let owns = self
                .entry
                .claim_token
                .try_lock()
                .is_ok_and(|tok| *tok == Some(self.token));
            if owns {
                *state = FlowState::Failed("authentication canceled".to_string());
                transitioned = true;
            }
        }
        if transitioned {
            if let Ok(mut paste) = self.entry.paste.try_lock() {
                *paste = None;
            }
            self.entry.state_notify.notify_waiters();
        }
    }
}

struct PendingInfo {
    url: String,
    auth_url: Option<String>,
    user_code: Option<String>,
    instructions: String,
    expires_in: Option<i64>,
}

type FlowMap = HashMap<(String, String), Arc<FlowEntry>>;

/// Per-server login flow registry: one pending flow per
/// (workspace, persisted provider), terminal states retained for
/// polling until the next initiation replaces them.
#[derive(Clone)]
pub struct LoginFlows {
    flows: Arc<std::sync::Mutex<FlowMap>>,
    registry: Registry,
    broker: Broker,
}

impl LoginFlows {
    pub fn new(registry: Registry, broker: Broker) -> Self {
        LoginFlows {
            flows: Arc::new(std::sync::Mutex::new(HashMap::new())),
            registry,
            broker,
        }
    }

    fn key(workspace_id: &str, provider: &str) -> (String, String) {
        (workspace_id.to_string(), provider.to_string())
    }

    fn lookup(&self, workspace_id: &str, provider: &str) -> Option<Arc<FlowEntry>> {
        self.flows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&Self::key(workspace_id, provider))
            .cloned()
    }

    fn remove_entry(&self, workspace_id: &str, provider: &str, entry: &Arc<FlowEntry>) {
        let mut map = self.flows.lock().unwrap_or_else(|e| e.into_inner());
        let key = Self::key(workspace_id, provider);
        if map.get(&key).is_some_and(|cur| Arc::ptr_eq(cur, entry)) {
            map.remove(&key);
        }
    }

    /// Starts (or short-circuits) a login flow. See the module
    /// docs for the response shapes and side effects.
    pub async fn initiate(
        &self,
        workspace_id: &str,
        provider_arg: &str,
        force: bool,
    ) -> Result<LoginInitiateResponse, LoginError> {
        let kind = match parse_provider(provider_arg) {
            Ok(ParsedProvider::Kind(k)) => k,
            Ok(ParsedProvider::Hyper) => return Err(LoginError::HyperUnsupported),
            Err(raw) => return Err(LoginError::UnknownPlatform(raw)),
        };
        let persisted = kind.persisted();
        // Already-logged-in short-circuit (Go presence check,
        // `pc.OAuthToken != nil`; no expiry evaluation).
        let has_oauth = match self
            .registry
            .config_has_oauth_token(workspace_id, persisted)
        {
            Ok(v) => v,
            Err(RegistryError::NotFound) => return Err(LoginError::WorkspaceNotFound),
            Err(e) => return Err(LoginError::Upstream(e.to_string())),
        };
        if has_oauth && !force {
            return Ok(LoginInitiateResponse {
                status: "already_logged_in".to_string(),
                provider: persisted.to_string(),
                flow_id: None,
                url: None,
                auth_url: None,
                user_code: None,
                instructions: None,
                message: Some(kind.already_logged_in_message().to_string()),
                expires_in: None,
            });
        }
        // Reserve the single-flight slot before any upstream call
        // so a concurrent initiation sees the pending flow.
        let flow_id = random_b64url(16).map_err(LoginError::Upstream)?;
        let entry = Arc::new(FlowEntry::new(flow_id, kind));
        {
            let mut map = self.flows.lock().unwrap_or_else(|e| e.into_inner());
            let key = Self::key(workspace_id, persisted);
            if let Some(existing) = map.get(&key) {
                let pending = {
                    // sync read of the tokio mutex via try_lock is
                    // not available; states only change under this
                    // map's protection plus task writes, and a
                    // blocking lock here would stall a runtime
                    // thread — instead peek with try_lock and
                    // treat locked as pending (conservative).
                    match existing.state.try_lock() {
                        Ok(guard) => !guard.is_terminal(),
                        Err(_) => true,
                    }
                };
                if pending {
                    return Err(LoginError::AlreadyInProgress(persisted));
                }
            }
            map.insert(key, entry.clone());
        }
        let mut guard = LoginReserveGuard {
            flows: self.clone(),
            workspace_id: workspace_id.to_string(),
            persisted,
            entry: entry.clone(),
            armed: true,
        };
        // Copilot desktop-token shortcut (Go `loginCopilot`):
        // a disk GitHub token mints directly, before any device
        // prompt; mint failure is terminal for this initiation
        // (Go returns the wrapped error, no device fallback).
        if kind == ProviderKind::Copilot
            && let Some(disk_token) = copilot_refresh_token_from_disk()
        {
            let outcome = match copilot_exchange(&disk_token).await {
                Ok(token) => {
                    let outcome = self.complete_token(&entry, workspace_id, token).await;
                    match outcome {
                        CompleteOutcome::Complete => Ok(LoginInitiateResponse {
                            status: "complete".to_string(),
                            provider: persisted.to_string(),
                            flow_id: Some(entry.id.clone()),
                            url: None,
                            auth_url: None,
                            user_code: None,
                            instructions: None,
                            message: Some(
                                "Found existing GitHub Copilot token on disk. Using it to authenticate..."
                                    .to_string(),
                            ),
                            expires_in: None,
                        }),
                        CompleteOutcome::Failed(msg) => {
                            self.remove_entry(workspace_id, persisted, &entry);
                            Err(LoginError::Upstream(msg))
                        }
                        CompleteOutcome::Cancelled => {
                            Err(LoginError::Upstream("authentication canceled".to_string()))
                        }
                    }
                }
                Err(inner) => {
                    self.remove_entry(workspace_id, persisted, &entry);
                    Err(LoginError::Upstream(format!(
                        "unable to refresh token from disk: {inner}"
                    )))
                }
            };
            guard.disarm();
            return outcome;
        }
        let start = match self.start_upstream(&entry, workspace_id, kind).await {
            Ok(info) => info,
            Err(e) => {
                self.remove_entry(workspace_id, persisted, &entry);
                guard.disarm();
                return Err(LoginError::Upstream(e));
            }
        };
        // Poll/listener tasks now own the entry lifecycle.
        guard.disarm();
        Ok(LoginInitiateResponse {
            status: "pending".to_string(),
            provider: persisted.to_string(),
            flow_id: Some(entry.id.clone()),
            url: Some(start.url),
            auth_url: start.auth_url,
            user_code: start.user_code,
            instructions: Some(start.instructions),
            message: None,
            expires_in: start.expires_in,
        })
    }

    /// Polls a flow's status.
    pub async fn status(
        &self,
        workspace_id: &str,
        provider_arg: &str,
    ) -> Result<LoginStatusResponse, LoginError> {
        let kind = match parse_provider(provider_arg) {
            Ok(ParsedProvider::Kind(k)) => k,
            Ok(ParsedProvider::Hyper) => return Err(LoginError::HyperUnsupported),
            Err(raw) => return Err(LoginError::UnknownPlatform(raw)),
        };
        let persisted = kind.persisted();
        // Unknown workspace 404s before flow lookup (backend
        // GetWorkspace parity with the sibling config endpoints).
        match self
            .registry
            .config_has_oauth_token(workspace_id, persisted)
        {
            Ok(_) => {}
            Err(RegistryError::NotFound) => return Err(LoginError::WorkspaceNotFound),
            Err(e) => return Err(LoginError::Upstream(e.to_string())),
        }
        let entry = self
            .lookup(workspace_id, persisted)
            .ok_or(LoginError::NoFlow(persisted))?;
        let state = entry.state.lock().await;
        Ok(match &*state {
            FlowState::Failed(msg) => LoginStatusResponse {
                status: "failed".to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: Some(msg.clone()),
            },
            other => LoginStatusResponse {
                status: other.label().to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: None,
            },
        })
    }

    /// Abandons a pending flow: entry removed, tasks observe the
    /// cancel flag, config file untouched.
    pub async fn cancel(
        &self,
        workspace_id: &str,
        provider_arg: &str,
    ) -> Result<LoginStatusResponse, LoginError> {
        let kind = match parse_provider(provider_arg) {
            Ok(ParsedProvider::Kind(k)) => k,
            Ok(ParsedProvider::Hyper) => return Err(LoginError::HyperUnsupported),
            Err(raw) => return Err(LoginError::UnknownPlatform(raw)),
        };
        let persisted = kind.persisted();
        match self
            .registry
            .config_has_oauth_token(workspace_id, persisted)
        {
            Ok(_) => {}
            Err(RegistryError::NotFound) => return Err(LoginError::WorkspaceNotFound),
            Err(e) => return Err(LoginError::Upstream(e.to_string())),
        }
        let entry = self
            .lookup(workspace_id, persisted)
            .ok_or(LoginError::NoFlow(persisted))?;
        entry.cancelled.store(true, Ordering::SeqCst);
        entry.cancel_notify.notify_waiters();
        // Pending settles Cancelled here; a Completing entry is
        // owned by its finisher, whose persist gates observe the
        // cancel flag and settle Cancelled without writing.
        self.set_terminal(&entry, FlowState::Cancelled, true).await;
        self.remove_entry(workspace_id, persisted, &entry);
        Ok(LoginStatusResponse {
            status: "cancelled".to_string(),
            provider: persisted.to_string(),
            flow_id: Some(entry.id.clone()),
            error: None,
        })
    }

    /// Grok browser-flow paste fallback (Go `CompleteWithCode`):
    /// accepts a full callback URL or a bare code. Only the Grok
    /// browser flow opts in; anything else is a 400. Exchange
    /// failure leaves the flow pending (the loopback callback may
    /// still arrive), exactly as Go's paste failure keeps waiting.
    pub async fn complete_with_code(
        &self,
        workspace_id: &str,
        provider_arg: &str,
        input: &str,
    ) -> Result<LoginStatusResponse, LoginError> {
        let kind = match parse_provider(provider_arg) {
            Ok(ParsedProvider::Kind(k)) => k,
            Ok(ParsedProvider::Hyper) => return Err(LoginError::HyperUnsupported),
            Err(raw) => return Err(LoginError::UnknownPlatform(raw)),
        };
        let persisted = kind.persisted();
        let entry = self
            .lookup(workspace_id, persisted)
            .ok_or(LoginError::NoFlow(persisted))?;
        // Claim-wins: a terminal (or completing) entry answers
        // with its ACTUAL outcome and never runs a second
        // exchange — paste material is cleared on terminal
        // transitions, and a Completing finisher's outcome is
        // awaited rather than raced. The Completing wait is
        // BOUNDED by the flow timeout (fix round 2): on expiry
        // the entry settles Failed(timeout) instead of spinning
        // behind a wedged/dropped claimer forever.
        let wait_deadline = std::time::Instant::now() + flow_timeout();
        loop {
            let state = entry.state.lock().await.clone();
            match &state {
                FlowState::Pending => break,
                FlowState::Completing => {
                    if std::time::Instant::now() >= wait_deadline {
                        self.set_terminal(
                            &entry,
                            FlowState::Failed("authorization timed out".to_string()),
                            false,
                        )
                        .await;
                        return Ok(self.outcome_response(&entry, persisted).await);
                    }
                    let _ = tokio::time::timeout(
                        Duration::from_millis(50),
                        entry.state_notify.notified(),
                    )
                    .await;
                }
                _ => return Ok(self.outcome_response(&entry, persisted).await),
            }
        }
        let paste = entry.paste.lock().await.clone();
        let Some((verifier, redirect_uri, expected_state)) = paste else {
            return Err(LoginError::BadRequest(
                "code entry not supported for this flow".to_string(),
            ));
        };
        let input = input.trim();
        if input.is_empty() {
            return Err(LoginError::BadRequest("no code entered".to_string()));
        }
        let code = if input.contains("://") {
            let pairs = parse_query_pairs(input.split('?').nth(1).unwrap_or_default());
            let get = |k: &str| query_get(&pairs, k);
            if !get("error").is_empty() {
                return Err(LoginError::BadRequest(format!(
                    "authorization failed: {}: {}",
                    get("error"),
                    get("error_description")
                )));
            }
            let code = get("code");
            if code.is_empty() {
                return Err(LoginError::BadRequest(
                    "pasted URL contained no code".to_string(),
                ));
            }
            let state = get("state");
            if !state.is_empty() && state != expected_state {
                return Err(LoginError::BadRequest(
                    "authorization state mismatch".to_string(),
                ));
            }
            code
        } else {
            input.to_string()
        };
        let token = exchange_authorization_code(persisted, &code, &redirect_uri, &verifier)
            .await
            .map_err(LoginError::Upstream)?;
        // The finisher race arbitrates here: losing to a
        // concurrent callback finisher returns ITS actual
        // terminal outcome (complete only if it completed).
        match self.complete_token(&entry, workspace_id, token).await {
            CompleteOutcome::Complete => Ok(LoginStatusResponse {
                status: "complete".to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: None,
            }),
            CompleteOutcome::Failed(msg) => Ok(LoginStatusResponse {
                status: "failed".to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: Some(msg),
            }),
            CompleteOutcome::Cancelled => Ok(LoginStatusResponse {
                status: "cancelled".to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: None,
            }),
        }
    }

    /// Sets a terminal state (claim-wins: terminal states are
    /// immutable once set), clears paste material, and wakes any
    /// completion losers waiting on the transition. When
    /// `only_from_pending` is set the transition is refused
    /// unless the entry is still Pending — a running finisher
    /// that claimed Completing owns the terminal transition, so
    /// poll/waiter failures can never flip its outcome.
    async fn set_terminal(
        &self,
        entry: &Arc<FlowEntry>,
        terminal: FlowState,
        only_from_pending: bool,
    ) -> bool {
        let transitioned = {
            let mut state = entry.state.lock().await;
            let allowed = !state.is_terminal()
                && (!only_from_pending || matches!(&*state, FlowState::Pending));
            if allowed {
                *state = terminal;
                true
            } else {
                false
            }
        };
        if transitioned {
            *entry.paste.lock().await = None;
            entry.state_notify.notify_waiters();
        }
        transitioned
    }

    /// The entry's stored outcome iff it is already terminal
    /// (fix round 3): persist-path rechecks treat a settled
    /// entry exactly like a cancelled one — abort remaining
    /// writes and return the stored outcome.
    async fn settled_outcome(&self, entry: &Arc<FlowEntry>) -> Option<CompleteOutcome> {
        match &*entry.state.lock().await {
            FlowState::Complete => Some(CompleteOutcome::Complete),
            FlowState::Failed(msg) => Some(CompleteOutcome::Failed(msg.clone())),
            FlowState::Cancelled => Some(CompleteOutcome::Cancelled),
            FlowState::Pending | FlowState::Completing => None,
        }
    }

    /// Test seam: when `CRUSH_LOGIN_PERSIST_GATE_PATH` names a
    /// path, the claiming finisher waits until that file exists
    /// before the persist gates/writes (tests hold a completion
    /// mid-persist to race cancel/delete against it). Unset in
    /// production: a no-op.
    async fn persist_gate(entry: &Arc<FlowEntry>) {
        let Ok(path) = std::env::var("CRUSH_LOGIN_PERSIST_GATE_PATH") else {
            return;
        };
        if path.is_empty() {
            return;
        }
        let path = std::path::PathBuf::from(path);
        loop {
            if path.exists() || entry.is_cancelled() {
                return;
            }
            // A loser bound-expiry may have settled the entry
            // terminal while the claimer waited: stop gating so
            // the post-gate recheck can return the stored
            // outcome without writing.
            if entry
                .state
                .try_lock()
                .is_ok_and(|state| state.is_terminal())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Claim-wins completion (fix round 1): exactly one finisher
    /// claims Pending -> Completing and owns the terminal
    /// transition; concurrent finishers wait for and return the
    /// winner's actual outcome (never a fabricated success, and
    /// never a second persist). The claimer re-checks the cancel
    /// flag before the persist gate, after the gate, and between
    /// the openai sequential writes; a cancel landing before the
    /// writes aborts them with no `config_changed` publish.
    /// Copilot/xai persist as ONE joint rename
    /// (`write_config_fields`, Go `SetConfigFields` parity);
    /// openai keeps the Go sequential shape (oauth write, then
    /// api_key removal).
    async fn complete_token(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
        token: Value,
    ) -> CompleteOutcome {
        // Claim loop: Pending -> Completing wins; Completing
        // waits for the claimer's terminal transition; terminal
        // states answer immediately with the stored outcome.
        // The wait is BOUNDED by the flow timeout (fix round 2):
        // on expiry a still-Completing entry settles
        // Failed("authorization timed out") so a wedged/dropped
        // claimer can never spin losers forever (its late
        // terminal transition is refused afterwards, and its
        // post-gate recheck then writes nothing). The
        // claim-settle drop guard armed below is the primary
        // mechanism; this bound is the backstop.
        let claim_deadline = std::time::Instant::now() + flow_timeout();
        let claim_token: u64;
        loop {
            {
                let mut state = entry.state.lock().await;
                match &*state {
                    FlowState::Pending => {
                        *state = FlowState::Completing;
                        claim_token = entry.claim_seq.fetch_add(1, Ordering::SeqCst) + 1;
                        break;
                    }
                    FlowState::Completing => {}
                    FlowState::Complete => return CompleteOutcome::Complete,
                    FlowState::Failed(msg) => {
                        return CompleteOutcome::Failed(msg.clone());
                    }
                    FlowState::Cancelled => return CompleteOutcome::Cancelled,
                }
            }
            if std::time::Instant::now() >= claim_deadline {
                self.set_terminal(
                    entry,
                    FlowState::Failed("authorization timed out".to_string()),
                    false,
                )
                .await;
                return match &*entry.state.lock().await {
                    FlowState::Failed(msg) => CompleteOutcome::Failed(msg.clone()),
                    FlowState::Complete => CompleteOutcome::Complete,
                    _ => CompleteOutcome::Failed("authorization timed out".to_string()),
                };
            }
            let _ = tokio::time::timeout(Duration::from_millis(50), entry.state_notify.notified())
                .await;
        }
        *entry.claim_token.lock().await = Some(claim_token);
        let mut claim_guard = LoginClaimGuard {
            entry: entry.clone(),
            token: claim_token,
            armed: true,
        };
        let persisted = entry.kind.persisted();
        let access_token = token
            .get("access_token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        // Persist gate (test seam), then re-checks: a loser
        // bound-expiry (or any other settler) may have terminated
        // the entry while we waited — a late claimer writes
        // nothing and reports the stored outcome.
        Self::persist_gate(entry).await;
        {
            let state = entry.state.lock().await;
            match &*state {
                FlowState::Completing | FlowState::Pending => {}
                FlowState::Complete => {
                    claim_guard.disarm();
                    return CompleteOutcome::Complete;
                }
                FlowState::Failed(msg) => {
                    let msg = msg.clone();
                    claim_guard.disarm();
                    return CompleteOutcome::Failed(msg);
                }
                FlowState::Cancelled => {
                    claim_guard.disarm();
                    return CompleteOutcome::Cancelled;
                }
            }
        }
        if entry.is_cancelled() {
            self.set_terminal(entry, FlowState::Cancelled, false).await;
            claim_guard.disarm();
            return CompleteOutcome::Cancelled;
        }
        let persist: Result<(), String> = async {
            let lock = self.registry.refresh_lock_for(persisted);
            let _guard = lock.lock().await;
            // Fix round 3: a loser bound-expiry may have settled
            // the entry while this claimer waited on the lock —
            // terminal state aborts exactly like the cancel flag.
            if entry.is_cancelled() || self.settled_outcome(entry).await.is_some() {
                return Err(CANCELLED_MARKER.to_string());
            }
            let global = DiscoveryEnv::from_process_env().global_data;
            if persisted == "openai" {
                write_config_field(&global, &format!("providers.{persisted}.oauth"), &token)
                    .map_err(|e| e.to_string())?;
                if entry.is_cancelled() || self.settled_outcome(entry).await.is_some() {
                    return Err(CANCELLED_MARKER.to_string());
                }
                // Either OAuth or an API key, never both (Go
                // store.go:678).
                remove_config_field(&global, "providers.openai.api_key")
                    .map_err(|e| e.to_string())?;
            } else {
                write_config_fields(
                    &global,
                    &[
                        (&format!("providers.{persisted}.oauth"), &token),
                        (
                            &format!("providers.{persisted}.api_key"),
                            &Value::String(access_token.clone()),
                        ),
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
            self.registry
                .config_apply_provider_key(
                    workspace_id,
                    persisted,
                    ProviderCredential::OAuth {
                        token: token.clone(),
                        access_token,
                    },
                )
                .map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        }
        .await;
        match persist {
            Ok(()) => {
                if !self.set_terminal(entry, FlowState::Complete, false).await {
                    // A terminal state won the race (cancelled
                    // while the sync writes landed): the entry's
                    // stored outcome stands and nothing publishes.
                    claim_guard.disarm();
                    return match &*entry.state.lock().await {
                        FlowState::Failed(msg) => CompleteOutcome::Failed(msg.clone()),
                        _ => CompleteOutcome::Cancelled,
                    };
                }
                let payload = crate::events::ConfigChanged {
                    workspace_id: workspace_id.to_string(),
                }
                .as_value();
                self.broker.publish(
                    workspace_id,
                    crate::events::payload_type::CONFIG_CHANGED,
                    crate::events::event_type::UPDATED,
                    payload,
                );
                claim_guard.disarm();
                CompleteOutcome::Complete
            }
            Err(e) if e == CANCELLED_MARKER => {
                // Cancel flag settles Cancelled here; a terminal
                // state settled by a loser bound-expiry stands
                // (set_terminal refuses) and its stored outcome
                // is what the caller observes.
                self.set_terminal(entry, FlowState::Cancelled, false).await;
                claim_guard.disarm();
                self.settled_outcome(entry)
                    .await
                    .unwrap_or(CompleteOutcome::Cancelled)
            }
            Err(e) => {
                let msg = format!("failed to save token: {e}");
                self.set_terminal(entry, FlowState::Failed(msg.clone()), false)
                    .await;
                claim_guard.disarm();
                CompleteOutcome::Failed(msg)
            }
        }
    }

    /// Fails a still-Pending flow. A Completing entry is owned by
    /// its finisher (claim-wins): this is a no-op there, so a
    /// poll/waiter error can never flip a running completion.
    async fn fail(&self, entry: &Arc<FlowEntry>, message: String) {
        self.set_terminal(entry, FlowState::Failed(message), true)
            .await;
    }

    /// Distinct workspace ids holding flow entries (fix round 2:
    /// the client-retire handler intersects this with registry
    /// survivors to evict flows of workspaces retire removed).
    pub fn workspace_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .flows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .keys()
            .map(|(ws, _)| ws.clone())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    /// Cancels every flow of a workspace and evicts its entries
    /// (pending and terminal): listeners/polls observe the cancel
    /// flag and exit, a claiming finisher aborts at its persist
    /// gates without writing. Called by the workspace-delete
    /// handler once the workspace is actually gone, keeping the
    /// map bounded by live workspaces.
    pub fn cancel_workspace(&self, workspace_id: &str) {
        let entries: Vec<Arc<FlowEntry>> = {
            let mut map = self.flows.lock().unwrap_or_else(|e| e.into_inner());
            let keys: Vec<(String, String)> = map
                .keys()
                .filter(|(ws, _)| ws == workspace_id)
                .cloned()
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        for entry in entries {
            entry.cancelled.store(true, Ordering::SeqCst);
            entry.cancel_notify.notify_waiters();
            if let Ok(mut state) = entry.state.try_lock()
                && matches!(&*state, FlowState::Pending)
            {
                *state = FlowState::Cancelled;
            }
            if let Ok(mut paste) = entry.paste.try_lock() {
                *paste = None;
            }
            entry.state_notify.notify_waiters();
        }
    }

    /// Maps an entry's current state to the wire status response.
    async fn outcome_response(
        &self,
        entry: &Arc<FlowEntry>,
        persisted: &str,
    ) -> LoginStatusResponse {
        let state = entry.state.lock().await;
        match &*state {
            FlowState::Failed(msg) => LoginStatusResponse {
                status: "failed".to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: Some(msg.clone()),
            },
            other => LoginStatusResponse {
                status: other.label().to_string(),
                provider: persisted.to_string(),
                flow_id: Some(entry.id.clone()),
                error: None,
            },
        }
    }

    async fn start_upstream(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
        kind: ProviderKind,
    ) -> Result<PendingInfo, String> {
        match kind {
            ProviderKind::Copilot => self.start_copilot(entry, workspace_id).await,
            ProviderKind::OpenAI => self.start_openai_browser(entry, workspace_id).await,
            ProviderKind::Xai => {
                if env_truthy("CRUSH_XAI_FORCE_DEVICE") {
                    return self.start_grok_device(entry, workspace_id).await;
                }
                match self.start_grok_browser(entry, workspace_id).await {
                    Ok(info) => Ok(info),
                    Err(browser_err) => {
                        // Go grokFlow.Start falls back to the
                        // device flow when the browser flow cannot
                        // start, and reports the browser error if
                        // the device start also fails.
                        match self.start_grok_device(entry, workspace_id).await {
                            Ok(info) => Ok(info),
                            Err(_) => Err(browser_err),
                        }
                    }
                }
            }
        }
    }

    async fn start_copilot(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
    ) -> Result<PendingInfo, String> {
        let url = env_or(
            "CRUSH_COPILOT_DEVICE_CODE_URL",
            "https://github.com/login/device/code",
        );
        let (status, body) = form_post(
            &url,
            &[("client_id", COPILOT_CLIENT_ID), ("scope", "read:user")],
            &[
                ("Accept", "application/json"),
                ("User-Agent", COPILOT_USER_AGENT),
            ],
        )
        .await?;
        if status.as_u16() != 200 {
            return Err(format!("device code request failed: {status} - {body}"));
        }
        let v: Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
        let device_code = str_field(&v, "device_code");
        let user_code = str_field(&v, "user_code");
        let verification_uri = str_field(&v, "verification_uri");
        let expires_in = v.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
        let interval = v.get("interval").and_then(Value::as_i64).unwrap_or(0);
        let flows = self.clone();
        let ws_entry = entry.clone();
        let ws_id = workspace_id.to_string();
        tokio::spawn(async move {
            flows
                .copilot_poll(ws_entry, ws_id, device_code, expires_in, interval)
                .await;
        });
        Ok(PendingInfo {
            instructions: format!(
                "Your code: {user_code}\nOpen this URL and enter the code: {verification_uri}"
            ),
            url: verification_uri,
            auth_url: None,
            user_code: Some(user_code),
            expires_in: Some(expires_in),
        })
    }

    async fn copilot_poll(
        &self,
        entry: Arc<FlowEntry>,
        workspace_id: String,
        device_code: String,
        expires_in: i64,
        interval_secs: i64,
    ) {
        let mut interval = poll_interval_override()
            .unwrap_or_else(|| Duration::from_secs(interval_secs.max(5) as u64));
        let budget = if expires_in > 0 {
            Duration::from_secs(expires_in as u64).min(flow_timeout())
        } else {
            flow_timeout()
        };
        let deadline = std::time::Instant::now() + budget;
        let access_url = env_or(
            "CRUSH_COPILOT_ACCESS_TOKEN_URL",
            "https://github.com/login/oauth/access_token",
        );
        loop {
            if entry.is_cancelled() {
                return;
            }
            if sleep_or_cancel(&entry, interval).await {
                return;
            }
            if std::time::Instant::now() >= deadline {
                self.fail(&entry, "authorization timed out".to_string())
                    .await;
                return;
            }
            let resp = form_post(
                &access_url,
                &[
                    ("client_id", COPILOT_CLIENT_ID),
                    ("device_code", &device_code),
                    ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ],
                &[
                    ("Accept", "application/json"),
                    ("User-Agent", COPILOT_USER_AGENT),
                ],
            )
            .await;
            let body = match resp {
                Ok((_, b)) => b,
                Err(e) => {
                    self.fail(&entry, e).await;
                    return;
                }
            };
            let v: Value = match serde_json::from_str(&body) {
                Ok(v) => v,
                Err(e) => {
                    self.fail(&entry, e.to_string()).await;
                    return;
                }
            };
            let error = str_field(&v, "error");
            let access_token = str_field(&v, "access_token");
            match error.as_str() {
                "" if !access_token.is_empty() => {
                    match copilot_exchange(&access_token).await {
                        Ok(token) => {
                            let _ = self.complete_token(&entry, &workspace_id, token).await;
                        }
                        Err(e) => self.fail(&entry, e).await,
                    }
                    return;
                }
                "" | "authorization_pending" => {}
                "slow_down" => interval += Duration::from_secs(5),
                other => {
                    self.fail(&entry, format!("authorization failed: {other}"))
                        .await;
                    return;
                }
            }
        }
    }

    async fn start_openai_browser(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
    ) -> Result<PendingInfo, String> {
        // Go pins ports 1455 then 1457 on 127.0.0.1 (flow.go:16).
        let ports_spec = env_or("CRUSH_OPENAI_CALLBACK_PORTS", "1455,1457");
        let mut ports: Vec<u16> = ports_spec
            .split(',')
            .filter_map(|p| p.trim().parse::<u16>().ok())
            .collect();
        if ports.is_empty() {
            ports = vec![1455, 1457];
        }
        let mut bound: Option<(TcpListener, u16)> = None;
        let mut last_err = String::new();
        for port in ports {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(listener) => {
                    let actual = listener.local_addr().map(|a| a.port()).unwrap_or(port);
                    bound = Some((listener, actual));
                    break;
                }
                Err(e) => last_err = e.to_string(),
            }
        }
        let (listener, port) =
            bound.ok_or_else(|| format!("open OAuth callback port: {last_err}"))?;
        let verifier = random_b64url(64)?;
        let challenge = pkce_s256_challenge(&verifier);
        let state = random_b64url(32)?;
        let redirect_uri = format!("http://localhost:{port}/auth/callback");
        let authorize_base = env_or(
            "CRUSH_OPENAI_AUTHORIZE_URL",
            &format!("{OPENAI_ISSUER}/oauth/authorize"),
        );
        let auth_url = build_url(
            &authorize_base,
            &[
                ("response_type", "code"),
                ("client_id", OPENAI_CLIENT_ID),
                ("redirect_uri", &redirect_uri),
                ("scope", OPENAI_SCOPE),
                ("code_challenge", &challenge),
                ("code_challenge_method", "S256"),
                ("id_token_add_organizations", "true"),
                ("codex_cli_simplified_flow", "true"),
                ("state", &state),
                ("originator", "crush"),
            ],
        );
        let start_url = format!("http://localhost:{port}/auth/start");
        self.spawn_browser(
            entry,
            workspace_id,
            listener,
            BrowserCfg {
                start_path: "/auth/start",
                callback_path: "/auth/callback",
                subject: "OpenAI",
                auth_url: auth_url.clone(),
                cors_accounts_origin: None,
            },
            verifier,
            redirect_uri,
            state,
            false,
        )
        .await;
        Ok(PendingInfo {
            instructions: format!("Open this URL to authorize: {start_url}"),
            url: start_url,
            auth_url: Some(auth_url),
            user_code: None,
            expires_in: None,
        })
    }

    async fn start_grok_browser(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
    ) -> Result<PendingInfo, String> {
        let listener = TcpListener::bind(("127.0.0.1", 0u16))
            .await
            .map_err(|e| format!("listen OAuth callback: {e}"))?;
        let port = listener.local_addr().map(|a| a.port()).unwrap_or(0);
        let verifier = random_b64url(64)?;
        let challenge = pkce_s256_challenge(&verifier);
        let state = random_b64url(32)?;
        let nonce = random_b64url(32)?;
        let redirect_uri = format!("http://127.0.0.1:{port}/callback");
        let authorize_base = env_or(
            "CRUSH_XAI_AUTHORIZE_URL",
            "https://auth.x.ai/oauth2/authorize",
        );
        let auth_url = build_url(
            &authorize_base,
            &[
                ("response_type", "code"),
                ("client_id", XAI_CLIENT_ID),
                ("redirect_uri", &redirect_uri),
                ("scope", XAI_SCOPE),
                ("code_challenge", &challenge),
                ("code_challenge_method", "S256"),
                ("state", &state),
                ("nonce", &nonce),
                ("referrer", "crush"),
            ],
        );
        let start_url = format!("http://127.0.0.1:{port}/auth/start");
        self.spawn_browser(
            entry,
            workspace_id,
            listener,
            BrowserCfg {
                start_path: "/auth/start",
                callback_path: "/callback",
                subject: "Grok",
                auth_url: auth_url.clone(),
                cors_accounts_origin: Some("https://accounts.x.ai"),
            },
            verifier,
            redirect_uri,
            state,
            true,
        )
        .await;
        Ok(PendingInfo {
            instructions: format!("Open this URL to authorize: {start_url}"),
            url: start_url,
            auth_url: Some(auth_url),
            user_code: None,
            expires_in: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_browser(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
        listener: TcpListener,
        cfg: BrowserCfg,
        verifier: String,
        redirect_uri: String,
        expected_state: String,
        paste_enabled: bool,
    ) {
        let (tx, rx) = oneshot::channel::<CallbackQuery>();
        *entry.browser_tx.lock().await = Some(tx);
        *entry.browser_rx.lock().await = Some(rx);
        if paste_enabled {
            *entry.paste.lock().await = Some((
                verifier.clone(),
                redirect_uri.clone(),
                expected_state.clone(),
            ));
        }
        spawn_browser_listener(entry.clone(), listener, cfg);
        let flows = self.clone();
        let waiter_entry = entry.clone();
        let ws_id = workspace_id.to_string();
        tokio::spawn(async move {
            flows
                .browser_wait(waiter_entry, ws_id, verifier, redirect_uri, expected_state)
                .await;
        });
    }

    async fn browser_wait(
        &self,
        entry: Arc<FlowEntry>,
        workspace_id: String,
        verifier: String,
        redirect_uri: String,
        expected_state: String,
    ) {
        if entry.is_cancelled() {
            return;
        }
        let rx = {
            let mut slot = entry.browser_rx.lock().await;
            slot.take()
        };
        let Some(rx) = rx else {
            self.fail(&entry, "OAuth callback listener closed".to_string())
                .await;
            return;
        };
        let outcome = tokio::time::timeout(flow_timeout(), async {
            tokio::select! {
                _ = entry.cancel_notify.notified() => None,
                res = rx => Some(res),
            }
        })
        .await;
        let query = match outcome {
            Err(_) => {
                self.fail(&entry, "authorization timed out".to_string())
                    .await;
                return;
            }
            Ok(None) => return,
            Ok(Some(Err(_))) => {
                self.fail(&entry, "OAuth callback listener closed".to_string())
                    .await;
                return;
            }
            Ok(Some(Ok(q))) => q,
        };
        if !query.error.is_empty() {
            self.fail(
                &entry,
                format!(
                    "authorization failed: {}: {}",
                    query.error, query.error_description
                ),
            )
            .await;
            return;
        }
        if query.state != expected_state {
            self.fail(&entry, "authorization state mismatch".to_string())
                .await;
            return;
        }
        if query.code.is_empty() {
            self.fail(
                &entry,
                "authorization response contained no code".to_string(),
            )
            .await;
            return;
        }
        match exchange_authorization_code(
            entry.kind.persisted(),
            &query.code,
            &redirect_uri,
            &verifier,
        )
        .await
        {
            Ok(token) => {
                let _ = self.complete_token(&entry, &workspace_id, token).await;
            }
            Err(e) => self.fail(&entry, e).await,
        }
    }

    async fn start_grok_device(
        &self,
        entry: &Arc<FlowEntry>,
        workspace_id: &str,
    ) -> Result<PendingInfo, String> {
        let url = env_or(
            "CRUSH_XAI_DEVICE_CODE_URL",
            "https://auth.x.ai/oauth2/device/code",
        );
        let (status, body) = form_post(
            &url,
            &[
                ("client_id", XAI_CLIENT_ID),
                ("scope", XAI_SCOPE),
                ("referrer", "crush"),
            ],
            &[],
        )
        .await?;
        if status.as_u16() != 200 {
            return Err(format!(
                "request device code: status {} body {}",
                status.as_u16(),
                go_quote_str(&body)
            ));
        }
        let v: Value =
            serde_json::from_str(&body).map_err(|e| format!("decode device code response: {e}"))?;
        let device_code = str_field(&v, "device_code");
        let user_code = str_field(&v, "user_code");
        if device_code.is_empty() || user_code.is_empty() {
            return Err("device code response contained no device or user code".to_string());
        }
        let verification_uri = str_field(&v, "verification_uri");
        let expires_in = v.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
        let flows = self.clone();
        let poll_entry = entry.clone();
        let ws_id = workspace_id.to_string();
        tokio::spawn(async move {
            flows
                .grok_poll(poll_entry, ws_id, device_code, expires_in)
                .await;
        });
        Ok(PendingInfo {
            instructions: format!(
                "Your code: {user_code}\nOpen this URL and enter the code: {verification_uri}"
            ),
            url: verification_uri,
            auth_url: None,
            user_code: Some(user_code),
            expires_in: Some(expires_in),
        })
    }

    async fn grok_poll(
        &self,
        entry: Arc<FlowEntry>,
        workspace_id: String,
        device_code: String,
        expires_in: i64,
    ) {
        let mut interval = poll_interval_override().unwrap_or_else(|| Duration::from_secs(5));
        let budget = if expires_in > 0 {
            Duration::from_secs(expires_in as u64)
        } else {
            Duration::from_secs(900)
        }
        .min(flow_timeout());
        let deadline = std::time::Instant::now() + budget;
        let token_url = xai_token_endpoint();
        loop {
            if entry.is_cancelled() {
                return;
            }
            let resp = form_post(
                &token_url,
                &[
                    ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                    ("device_code", &device_code),
                    ("client_id", XAI_CLIENT_ID),
                ],
                &[],
            )
            .await;
            let (status, body) = match resp {
                Ok(v) => v,
                Err(e) => {
                    self.fail(&entry, e).await;
                    return;
                }
            };
            if status.as_u16() == 200 {
                let v: Value = match serde_json::from_str(&body) {
                    Ok(v) => v,
                    Err(e) => {
                        self.fail(&entry, format!("decode token response: {e}"))
                            .await;
                        return;
                    }
                };
                let access_token = str_field(&v, "access_token");
                if access_token.is_empty() {
                    self.fail(
                        &entry,
                        "token response contained no access token".to_string(),
                    )
                    .await;
                    return;
                }
                let expires_in = v.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
                let expires_at = if expires_in > 0 {
                    now_unix() + expires_in
                } else {
                    0
                };
                let token = token_value(
                    &access_token,
                    &str_field(&v, "refresh_token"),
                    &str_field(&v, "id_token"),
                    "",
                    expires_in,
                    expires_at,
                );
                let _ = self.complete_token(&entry, &workspace_id, token).await;
                return;
            }
            let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            match str_field(&parsed, "error").as_str() {
                "authorization_pending" => {}
                "slow_down" => interval += Duration::from_secs(5),
                "expired_token" => {
                    self.fail(&entry, "device code expired, please try again".to_string())
                        .await;
                    return;
                }
                "access_denied" => {
                    self.fail(&entry, "authorization was denied".to_string())
                        .await;
                    return;
                }
                _ => {
                    self.fail(
                        &entry,
                        format!(
                            "token exchange failed: status {} body {}",
                            status.as_u16(),
                            go_quote_str(&body)
                        ),
                    )
                    .await;
                    return;
                }
            }
            if std::time::Instant::now() >= deadline {
                self.fail(&entry, "device code expired, please try again".to_string())
                    .await;
                return;
            }
            if sleep_or_cancel(&entry, interval).await {
                return;
            }
        }
    }
}

struct BrowserCfg {
    start_path: &'static str,
    callback_path: &'static str,
    subject: &'static str,
    auth_url: String,
    cors_accounts_origin: Option<&'static str>,
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn build_url(base: &str, pairs: &[(&str, &str)]) -> String {
    let mut out = String::from(base);
    out.push('?');
    for (i, (k, v)) in pairs.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(&form_encode(k));
        out.push('=');
        out.push_str(&form_encode(v));
    }
    out
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

async fn form_post(
    url: &str,
    pairs: &[(&str, &str)],
    headers: &[(&str, &str)],
) -> Result<(reqwest::StatusCode, String), String> {
    let mut form = String::new();
    for (k, v) in pairs {
        if !form.is_empty() {
            form.push('&');
        }
        form.push_str(&form_encode(k));
        form.push('=');
        form.push_str(&form_encode(v));
    }
    let mut req = http_client()
        .post(url)
        .header("Content-Type", "application/x-www-form-urlencoded");
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = req.body(form).send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let body = read_body(resp).await?;
    Ok((status, body))
}

/// Sleeps `dur`, returning `true` when the entry was cancelled
/// (flag checked before, during via the notify, and after).
async fn sleep_or_cancel(entry: &Arc<FlowEntry>, dur: Duration) -> bool {
    if entry.is_cancelled() {
        return true;
    }
    tokio::select! {
        _ = entry.cancel_notify.notified() => true,
        _ = tokio::time::sleep(dur) => entry.is_cancelled(),
    }
}

fn parse_query_pairs(query: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        pairs.push((pct_decode(k), pct_decode(v)));
    }
    pairs
}

fn query_get(pairs: &[(String, String)], key: &str) -> String {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

fn pct_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(b) => out.push(b),
                    Err(_) => {
                        out.push(b'%');
                        out.extend_from_slice(&bytes[i + 1..i + 3]);
                    }
                }
                i += 2;
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn read_request_head(sock: &mut TcpStream) -> Result<Option<(String, String)>, ()> {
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
        let mut parts = text.lines().next().unwrap_or_default().split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let target = parts.next().unwrap_or_default().to_string();
        if method.is_empty() || target.is_empty() {
            None
        } else {
            Some((method, target))
        }
    };
    match tokio::time::timeout(Duration::from_secs(10), head).await {
        Ok(v) => Ok(v),
        Err(_) => Err(()),
    }
}

async fn write_response(
    sock: &mut TcpStream,
    status: u16,
    status_text: &str,
    content_type: &str,
    extra_headers: &[(String, String)],
    body: &str,
) -> Result<(), ()> {
    let mut resp = format!(
        "HTTP/1.1 {status} {status_text}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\ncache-control: no-store\r\nconnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    resp.push_str(body);
    sock.write_all(resp.as_bytes()).await.map_err(|_| ())?;
    sock.flush().await.map_err(|_| ())
}

/// Runs one browser flow's loopback listener (Go openai/grok
/// `BrowserFlow` serve loops): handoff page on the start path,
/// result page on the callback path, then settle + exit. The
/// pages are minimal plain-HTML equivalents of the embedded
/// callback page outcomes (handoff / success / failure), without
/// the bundled assets.
fn spawn_browser_listener(entry: Arc<FlowEntry>, listener: TcpListener, cfg: BrowserCfg) {
    tokio::spawn(async move {
        loop {
            if entry.is_cancelled() {
                break;
            }
            {
                let state = entry.state.lock().await;
                if state.is_terminal() {
                    break;
                }
            }
            let accepted =
                tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
            let (mut sock, _) = match accepted {
                Ok(Ok(conn)) => conn,
                Ok(Err(_)) => break,
                Err(_) => continue,
            };
            let (method, target) = match read_request_head(&mut sock).await {
                Ok(Some(v)) => v,
                Ok(None) => {
                    let _ = write_response(
                        &mut sock,
                        400,
                        "Bad Request",
                        "text/plain",
                        &[],
                        "bad request",
                    )
                    .await;
                    continue;
                }
                Err(_) => {
                    settle_browser(
                        &entry,
                        Err("failed to read OAuth callback request".to_string()),
                    )
                    .await;
                    break;
                }
            };
            let (path, query) = target.split_once('?').unwrap_or((&target, ""));
            let pairs = parse_query_pairs(query);
            let get = |k: &str| query_get(&pairs, k);
            if path == cfg.start_path {
                let page = format!(
                    "<html><head><title>Authorize — Crush</title></head><body><h1>One more click</h1><p>Continue to the authorization page for {}</p><p><a href=\"{}\">Continue</a></p><p>The authorization page will close itself when you&rsquo;re done.</p></body></html>",
                    escape_html(cfg.subject),
                    escape_html(&cfg.auth_url)
                );
                let _ =
                    write_response(&mut sock, 200, "OK", "text/html; charset=utf-8", &[], &page)
                        .await;
                continue;
            }
            if path != cfg.callback_path {
                let _ = write_response(&mut sock, 404, "Not Found", "text/plain", &[], "not found")
                    .await;
                continue;
            }
            let mut cors_headers: Vec<(String, String)> = Vec::new();
            if let Some(origin) = cfg.cors_accounts_origin {
                cors_headers.push((
                    "access-control-allow-origin".to_string(),
                    origin.to_string(),
                ));
                cors_headers.push((
                    "access-control-allow-private-network".to_string(),
                    "true".to_string(),
                ));
                if method == "OPTIONS" {
                    cors_headers.push((
                        "access-control-allow-methods".to_string(),
                        "GET, OPTIONS".to_string(),
                    ));
                    let _ = write_response(
                        &mut sock,
                        204,
                        "No Content",
                        "text/plain",
                        &cors_headers,
                        "",
                    )
                    .await;
                    continue;
                }
            }
            let error = get("error");
            let description = get("error_description");
            let (page, status, status_text) = if error.is_empty() {
                (
                    format!(
                        "<html><head><title>Authorized — Crush</title></head><body><h1>You&rsquo;re all set</h1><p>Crush is now connected to {}</p><p>You can close this tab.</p></body></html>",
                        escape_html(cfg.subject)
                    ),
                    200u16,
                    "OK",
                )
            } else {
                (
                    format!(
                        "<html><head><title>Authorization failed — Crush</title></head><body><h1>Authorization failed</h1><p>{}: {}: {}</p><p>Close this tab and try again from Crush.</p></body></html>",
                        escape_html(cfg.subject),
                        escape_html(&error),
                        escape_html(&description)
                    ),
                    400u16,
                    "Bad Request",
                )
            };
            let _ = write_response(
                &mut sock,
                status,
                status_text,
                "text/html; charset=utf-8",
                &cors_headers,
                &page,
            )
            .await;
            settle_browser(
                &entry,
                Ok(CallbackQuery {
                    code: get("code"),
                    state: get("state"),
                    error,
                    error_description: description,
                }),
            )
            .await;
            break;
        }
    });
}

async fn settle_browser(entry: &Arc<FlowEntry>, outcome: Result<CallbackQuery, String>) {
    let tx = {
        let mut slot = entry.browser_tx.lock().await;
        slot.take()
    };
    if let Some(tx) = tx {
        match outcome {
            Ok(q) => {
                let _ = tx.send(q);
            }
            Err(_) => {
                // Dropping the sender settles the waiter with a
                // closed-channel error (handled as listener-closed).
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn login_parse_provider_aliases_match_go_cmd() {
        for arg in ["copilot", "github", "github-copilot"] {
            assert_eq!(
                parse_provider(arg),
                Ok(ParsedProvider::Kind(ProviderKind::Copilot)),
                "{arg}"
            );
        }
        for arg in ["openai", "chatgpt"] {
            assert_eq!(
                parse_provider(arg),
                Ok(ParsedProvider::Kind(ProviderKind::OpenAI)),
                "{arg}"
            );
        }
        for arg in ["grok", "xai"] {
            assert_eq!(
                parse_provider(arg),
                Ok(ParsedProvider::Kind(ProviderKind::Xai)),
                "{arg}"
            );
        }
        assert_eq!(parse_provider("hyper"), Ok(ParsedProvider::Hyper));
        assert_eq!(parse_provider("bogus"), Err("bogus".to_string()));
        assert_eq!(ProviderKind::Xai.persisted(), "xai");
    }

    #[test]
    fn login_pkce_s256_rfc7636_vector() {
        assert_eq!(
            pkce_s256_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    static LOGIN_DROP_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Fix round 1 (I3a): dropping the initiate future before the
    /// poll task spawns (client disconnect mid-initiation) must
    /// release the single-flight reservation — a second initiate
    /// succeeds instead of 409ing on a phantom pending slot.
    #[tokio::test]
    async fn login_dropped_initiate_future_frees_slot() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _guard = LOGIN_DROP_ENV_LOCK.lock().await;
        let env_vars = [
            "HOME",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_COPILOT_DEVICE_CODE_URL",
            "CRUSH_COPILOT_ACCESS_TOKEN_URL",
            "CRUSH_COPILOT_TOKEN_URL",
            "CRUSH_LOGIN_POLL_INTERVAL_MS",
            "CRUSH_LOGIN_FLOW_TIMEOUT_MS",
        ];
        let saved: Vec<(String, Option<String>)> = env_vars
            .iter()
            .map(|k| (k.to_string(), std::env::var(k).ok()))
            .collect();
        let restore = |saved: &Vec<(String, Option<String>)>| {
            for (k, v) in saved {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        };

        // Delayed-first device mock: request 1 sleeps 500 ms,
        // later requests answer immediately.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                if first {
                    first = false;
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                let body = r#"{"device_code":"dc-drop","user_code":"DROP-0001","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.flush().await;
            }
        });

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "crush-login-drop-test-{}-{nanos}",
            std::process::id()
        ));
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(root.join("home")).unwrap();
        std::fs::create_dir_all(root.join("globaldata")).unwrap();
        let set = |k: &str, v: &str| unsafe { std::env::set_var(k, v) };
        set("HOME", root.join("home").to_str().unwrap());
        set(
            "CRUSH_GLOBAL_DATA",
            root.join("globaldata").to_str().unwrap(),
        );
        set(
            "CRUSH_COPILOT_DEVICE_CODE_URL",
            &format!("http://{addr}/login/device/code"),
        );
        set(
            "CRUSH_COPILOT_ACCESS_TOKEN_URL",
            &format!("http://{addr}/login/oauth/access_token"),
        );
        set(
            "CRUSH_COPILOT_TOKEN_URL",
            &format!("http://{addr}/copilot_internal/v2/token"),
        );
        set("CRUSH_LOGIN_POLL_INTERVAL_MS", "10");
        set("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "20000");

        let registry = Registry::new(root.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: work.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({"providers":{}})),
                ..Default::default()
            })
            .expect("create workspace");
        let flows = LoginFlows::new(registry, Broker::new());

        // First initiate: dropped mid-start (device mock delay).
        let mut fut = Box::pin(flows.initiate(&ws.id, "copilot", false));
        if let Ok(result) = tokio::time::timeout(Duration::from_millis(75), &mut fut).await {
            panic!("initiate finished before drop point: {result:?}");
        }
        drop(fut);

        // The guard must have freed the slot: re-initiate works.
        let second = tokio::time::timeout(
            Duration::from_secs(10),
            flows.initiate(&ws.id, "copilot", false),
        )
        .await
        .expect("second initiate timed out")
        .expect("slot freed after dropped initiate");
        assert_eq!(second.status, "pending");
        let _ = flows.cancel(&ws.id, "copilot").await;
        restore(&saved);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Fix round 2 (N1): dropping the paste claimer future
    /// mid-persist (gated) settles the entry via the claim
    /// drop-guard — Failed("authentication canceled"), never
    /// Completing-forever; the slot is reusable afterwards.
    #[tokio::test]
    async fn login_dropped_paste_claimer_settles_failed() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _guard = LOGIN_DROP_ENV_LOCK.lock().await;
        let env_vars = [
            "HOME",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_XAI_TOKEN_URL",
            "CRUSH_XAI_AUTHORIZE_URL",
            "CRUSH_LOGIN_PERSIST_GATE_PATH",
            "CRUSH_LOGIN_POLL_INTERVAL_MS",
            "CRUSH_LOGIN_FLOW_TIMEOUT_MS",
        ];
        let saved: Vec<(String, Option<String>)> = env_vars
            .iter()
            .map(|k| (k.to_string(), std::env::var(k).ok()))
            .collect();
        let restore = |saved: &Vec<(String, Option<String>)>| {
            for (k, v) in saved {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        };

        // Token mock: count exchanges, answer a token JSON.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let exchanges = Arc::new(AtomicUsize::new(0));
        let counter = exchanges.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                let body = r#"{"access_token":"paste-access","refresh_token":"paste-refresh","id_token":"","expires_in":3600}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.flush().await;
            }
        });

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "crush-login-drop-paste-test-{}-{nanos}",
            std::process::id()
        ));
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(root.join("home")).unwrap();
        std::fs::create_dir_all(root.join("globaldata")).unwrap();
        let sentinel = r#"{"providers":{}}"#;
        std::fs::write(root.join("globaldata/crush.json"), sentinel).unwrap();
        let set = |k: &str, v: &str| unsafe { std::env::set_var(k, v) };
        set("HOME", root.join("home").to_str().unwrap());
        set(
            "CRUSH_GLOBAL_DATA",
            root.join("globaldata").to_str().unwrap(),
        );
        set(
            "CRUSH_XAI_TOKEN_URL",
            &format!("http://{addr}/oauth2/token"),
        );
        set(
            "CRUSH_XAI_AUTHORIZE_URL",
            &format!("http://{addr}/oauth2/authorize"),
        );
        set(
            "CRUSH_LOGIN_PERSIST_GATE_PATH",
            root.join("persist-gate").to_str().unwrap(),
        );
        set("CRUSH_LOGIN_POLL_INTERVAL_MS", "10");
        set("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "20000");

        let registry = Registry::new(root.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: work.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({"providers":{}})),
                ..Default::default()
            })
            .expect("create workspace");
        let flows = LoginFlows::new(registry, Broker::new());
        let initiated = flows
            .initiate(&ws.id, "grok", false)
            .await
            .expect("grok browser initiate");
        assert_eq!(initiated.status, "pending");

        // Paste claimer: exchange lands, then parks at the gate.
        let mut fut = Box::pin(flows.complete_with_code(&ws.id, "grok", "pasted-code"));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while exchanges.load(AtomicOrdering::SeqCst) < 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "paste exchange never landed"
            );
            if let Ok(result) = tokio::time::timeout(Duration::from_millis(25), &mut fut).await {
                panic!("paste finished before gate: {result:?}");
            }
        }
        // Deterministic park at the persist gate (claim armed).
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(fut);

        let status = flows
            .status(&ws.id, "grok")
            .await
            .expect("status after claimer drop");
        assert_eq!(status.status, "failed", "settled by drop guard: {status:?}");
        assert!(
            status
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("authentication canceled"),
            "drop-settle text: {status:?}"
        );
        let on_disk = std::fs::read_to_string(root.join("globaldata/crush.json")).unwrap();
        assert_eq!(on_disk, sentinel, "dropped claimer persisted nothing");
        // Slot reusable: terminal entry is replaced on initiate.
        let again = flows
            .initiate(&ws.id, "grok", false)
            .await
            .expect("re-initiate after drop-settle");
        assert_eq!(again.status, "pending");
        let _ = flows.cancel(&ws.id, "grok").await;
        restore(&saved);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Fix round 3: a loser bound-expiry settling the entry
    /// while the claimer waits on the refresh lock must abort
    /// the claimer's writes (terminal recheck inside the lock) —
    /// the claimer returns the stored Failed outcome and the
    /// config file stays byte-identical.
    #[tokio::test]
    async fn login_expiry_settle_during_lock_wait_aborts_writes() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let _guard = LOGIN_DROP_ENV_LOCK.lock().await;
        let env_vars = [
            "HOME",
            "CRUSH_GLOBAL_DATA",
            "CRUSH_XAI_TOKEN_URL",
            "CRUSH_XAI_AUTHORIZE_URL",
            "CRUSH_LOGIN_PERSIST_GATE_PATH",
            "CRUSH_LOGIN_POLL_INTERVAL_MS",
            "CRUSH_LOGIN_FLOW_TIMEOUT_MS",
        ];
        let saved: Vec<(String, Option<String>)> = env_vars
            .iter()
            .map(|k| (k.to_string(), std::env::var(k).ok()))
            .collect();
        let restore = |saved: &Vec<(String, Option<String>)>| {
            for (k, v) in saved {
                unsafe {
                    match v {
                        Some(val) => std::env::set_var(k, val),
                        None => std::env::remove_var(k),
                    }
                }
            }
        };

        // Token mock: count exchanges, answer a token JSON.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let exchanges = Arc::new(AtomicUsize::new(0));
        let counter = exchanges.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                counter.fetch_add(1, AtomicOrdering::SeqCst);
                let body = r#"{"access_token":"paste-access","refresh_token":"paste-refresh","id_token":"","expires_in":3600}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.flush().await;
            }
        });

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "crush-login-lockwait-test-{}-{nanos}",
            std::process::id()
        ));
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(root.join("home")).unwrap();
        std::fs::create_dir_all(root.join("globaldata")).unwrap();
        let sentinel = r#"{"providers":{}}"#;
        std::fs::write(root.join("globaldata/crush.json"), sentinel).unwrap();
        let set = |k: &str, v: &str| unsafe { std::env::set_var(k, v) };
        set("HOME", root.join("home").to_str().unwrap());
        set(
            "CRUSH_GLOBAL_DATA",
            root.join("globaldata").to_str().unwrap(),
        );
        set(
            "CRUSH_XAI_TOKEN_URL",
            &format!("http://{addr}/oauth2/token"),
        );
        set(
            "CRUSH_XAI_AUTHORIZE_URL",
            &format!("http://{addr}/oauth2/authorize"),
        );
        set("CRUSH_LOGIN_POLL_INTERVAL_MS", "10");
        set("CRUSH_LOGIN_FLOW_TIMEOUT_MS", "20000");

        let registry = Registry::new(root.clone());
        let flows = LoginFlows::new(registry.clone(), Broker::new());
        let ws = registry
            .create(crate::proto::Workspace {
                path: work.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config: Some(serde_json::json!({"providers":{}})),
                ..Default::default()
            })
            .expect("create workspace");
        let initiated = flows
            .initiate(&ws.id, "grok", false)
            .await
            .expect("grok browser initiate");
        assert_eq!(initiated.status, "pending");
        let entry = flows.lookup(&ws.id, "xai").expect("flow entry");

        // Hold the per-provider refresh lock so the paste
        // claimer blocks inside persist, after its claim.
        let lock = registry.refresh_lock_for("xai");
        let lock_guard = lock.lock().await;

        let mut fut = Box::pin(flows.complete_with_code(&ws.id, "grok", "pasted-code"));
        // Exchange lands and the claimer parks on the lock.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let claimed = entry
                .state
                .try_lock()
                .is_ok_and(|s| matches!(&*s, FlowState::Completing));
            if claimed && exchanges.load(AtomicOrdering::SeqCst) >= 1 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "claimer never reached the lock wait"
            );
            if let Ok(result) = tokio::time::timeout(Duration::from_millis(25), &mut fut).await {
                panic!("paste finished before lock wait: {result:?}");
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Loser bound-expiry settles the entry while the claimer
        // is still queued on the lock (no cancel flag set).
        flows
            .set_terminal(
                &entry,
                FlowState::Failed("authorization timed out".to_string()),
                false,
            )
            .await;
        drop(lock_guard);

        let result = tokio::time::timeout(Duration::from_secs(10), &mut fut)
            .await
            .expect("claimer never returned after lock release")
            .expect("paste outcome");
        assert_eq!(
            result.status, "failed",
            "claimer sees stored outcome: {result:?}"
        );
        assert!(
            result
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("timed out"),
            "stored timeout text: {result:?}"
        );
        let on_disk = std::fs::read_to_string(root.join("globaldata/crush.json")).unwrap();
        assert_eq!(on_disk, sentinel, "claimer wrote nothing after settle");
        restore(&saved);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn login_already_logged_in_messages_match_go() {
        assert_eq!(
            ProviderKind::Copilot.already_logged_in_message(),
            "You are already logged in to GitHub Copilot.\nUse --force to re-authenticate."
        );
        assert_eq!(
            ProviderKind::OpenAI.already_logged_in_message(),
            "You are already logged in to OpenAI with a ChatGPT account.\nUse --force to re-authenticate."
        );
        assert_eq!(
            ProviderKind::Xai.already_logged_in_message(),
            "You are already logged in to xAI with a Grok account.\nUse --force to re-authenticate."
        );
    }
}
