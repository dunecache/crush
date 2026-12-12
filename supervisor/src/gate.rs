//! PreToolUse hooks and the permission broker gating tool dispatch.
//!
//! Ports Go's hook runner (`internal/hooks/runner.go`, `input.go`,
//! `hooks.go` aggregation) and permission service
//! (`internal/permission/permission.go`) semantics that the brief
//! pins for the supervisor's dispatch path:
//!
//! - Hooks run sequentially in config order (Go runs them in
//!   parallel and aggregates in config order; sequential execution
//!   keeps side effects ordered and is observably equivalent for
//!   the decisions). Aggregation mirrors Go: deny wins over allow,
//!   halt is sticky, reasons/context concatenate in order,
//!   `updated_input` patches shallow-merge in order.
//! - Exit-code semantics mirror Go's `runOne` exactly: exit 0 uses
//!   the parsed stdout JSON; exit 2 denies with the stderr reason;
//!   exit 49 denies and halts; any other non-zero exit still counts
//!   when stdout carried a valid JSON object, and is otherwise no
//!   opinion. A timeout or parent cancellation is also no opinion
//!   (Go `DecisionNone` after abandoning the goroutine) — the call
//!   proceeds to the permission gate, which remains the fail-closed
//!   layer for anything unapproved. This pins the brief's "hook
//!   exec failure/timeout" question to Go's runner semantics.
//! - Stdout parsing accepts the Crush envelope
//!   (`{decision, reason, halt, context, updated_input}`) and the
//!   Claude Code forms (`decision: "block"`, `continue: false` +
//!   `stopReason`, `hookSpecificOutput.permissionDecision`).
//! - The permission broker mirrors Go's `Request`/`resolve`:
//!   mode short-circuits, hook-approval and session grants publish
//!   a granted notification, a prompt publishes a request and
//!   waits on a oneshot raced against the run token (cancel
//!   publishes a cancelled notification and frees the prompt), and
//!   the first resolver wins — later grants find nothing pending.
//!   One deviation, per the brief: yolo mode refuses dangerous
//!   calls here (Go refuses them in the shell tool before calling
//!   `Request`; the brief folds that refusal into the broker).
//! - The question broker mirrors Go's question service
//!   (`internal/question`): one pending batch per ask, published as
//!   `question_batch_request`, resolved by the answer/cancel
//!   endpoints naming the batch id (an empty id names the only
//!   pending batch), with a drop guard freeing the pending entry
//!   when the waiting future is aborted — the same lesson as the
//!   permission pending guard above.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use crate::broker::Broker;
use crate::capped_buffer::{CappedBuffer, MAX_KEPT_OUTPUT};
use crate::config_sync::as_go_int;
use crate::events;
use crate::proto;
use crate::shell::Shell;
use crate::supervisor::CancellationToken;
use crate::workspace::{Registry, new_uuid};

/// One configured hook (`internal/hooks.HookConfig`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HookConfig {
    pub name: String,
    pub matcher: String,
    pub command: String,
    pub timeout_secs: i64,
}

impl HookConfig {
    /// Per-hook timeout: the configured seconds, defaulting to 30s
    /// when unset or non-positive (Go `TimeoutDuration`).
    pub fn timeout_duration(&self) -> Duration {
        if self.timeout_secs <= 0 {
            Duration::from_secs(30)
        } else {
            Duration::from_secs(self.timeout_secs as u64)
        }
    }
}

/// Outcome of the PreToolUse hooks for one tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookOutcome {
    /// No hook blocked the call (no opinion, or an explicit allow).
    Allow,
    /// A hook denied the call; the string is the reason.
    Deny(String),
    /// A hook halted the turn; the string is the reason.
    Halt(String),
}

/// Detailed PreToolUse result: the outcome plus the side channels Go
/// carries (explicit-allow pre-approval, input rewrite, context).
#[derive(Debug, Clone, PartialEq)]
pub struct PreToolUseOutcome {
    pub outcome: HookOutcome,
    pub hook_approved: bool,
    pub updated_input: Option<Value>,
    pub context: String,
}

impl Default for PreToolUseOutcome {
    fn default() -> Self {
        PreToolUseOutcome {
            outcome: HookOutcome::Allow,
            hook_approved: false,
            updated_input: None,
            context: String::new(),
        }
    }
}

/// Runs the snapshot's `PreToolUse` hooks for tool calls.
#[derive(Debug, Clone, Default)]
pub struct HookRunner {
    hooks: Vec<HookConfig>,
    /// Workspace base directory reported as `CRUSH_PROJECT_DIR` /
    /// `CLAUDE_PROJECT_DIR` (Go's runner `projectDir`, the base
    /// working directory — distinct from the per-session hook
    /// cwd). Empty falls back to the hook cwd.
    project_dir: PathBuf,
}

impl HookRunner {
    pub fn new(hooks: Vec<HookConfig>) -> Self {
        HookRunner {
            hooks,
            project_dir: PathBuf::new(),
        }
    }

    /// Sets the workspace base directory reported as
    /// `CRUSH_PROJECT_DIR` (see the field docs); the hook process
    /// cwd and payload `cwd` stay the per-session directory.
    pub fn with_project_dir(mut self, project_dir: impl Into<PathBuf>) -> Self {
        self.project_dir = project_dir.into();
        self
    }

    /// Builds a runner from a config snapshot value (`hooks` map):
    /// the snapshot's `PreToolUse` hooks, read fresh per dispatch so
    /// config reloads apply without recreating the supervisor.
    pub fn from_snapshot(snapshot: &Value) -> Self {
        HookRunner {
            hooks: Self::hooks_for_event(snapshot, "PreToolUse"),
            project_dir: PathBuf::new(),
        }
    }

    /// Builds a runner holding `event`'s hooks from a config
    /// snapshot (the lifecycle-event counterpart of
    /// [`HookRunner::from_snapshot`], for `PreCompact`/`PostCompact`):
    /// read fresh per firing so config reloads apply.
    pub fn for_event(snapshot: &Value, event: &str) -> Self {
        HookRunner {
            hooks: Self::hooks_for_event(snapshot, event),
            project_dir: PathBuf::new(),
        }
    }

    /// The hooks configured for `event` in `snapshot`'s top-level
    /// `hooks` map. Event keys resolve case- and
    /// underscore-insensitively (Go `NormalizeEvent`: `pre_tool_use`
    /// and `PRETOOLUSE` both name `PreToolUse`); entries without a
    /// string `command` are skipped.
    pub fn hooks_for_event(snapshot: &Value, event: &str) -> Vec<HookConfig> {
        let Some(map) = snapshot.get("hooks").and_then(Value::as_object) else {
            return Vec::new();
        };
        let folded = fold_event(event);
        let Some((_, list)) = map
            .iter()
            .find(|(key, _)| fold_event(key) == folded)
            .and_then(|(key, value)| Some((key, value.as_array()?)))
        else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity(list.len());
        for item in list {
            let Some(command) = item.get("command").and_then(Value::as_str) else {
                continue;
            };
            if command.is_empty() {
                continue;
            }
            out.push(HookConfig {
                name: item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                matcher: item
                    .get("matcher")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                command: command.to_string(),
                timeout_secs: item.get("timeout").and_then(as_go_int).unwrap_or_default(),
            });
        }
        out
    }

    /// Matching hooks for `tool_name`: matcher-filtered and
    /// deduplicated by command, first occurrence wins (Go
    /// `matchingHooks`). A matcher that fails to compile skips its
    /// hook rather than matching everything.
    fn matching_hooks(&self, tool_name: &str) -> Vec<&HookConfig> {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut matched = Vec::new();
        for hook in &self.hooks {
            if seen.contains(hook.command.as_str()) {
                continue;
            }
            if !hook.matcher.is_empty() && !matcher_matches(&hook.matcher, tool_name) {
                continue;
            }
            seen.insert(hook.command.as_str());
            matched.push(hook);
        }
        matched
    }

    /// Runs the `PreToolUse` hooks for one call and returns the
    /// aggregated outcome (see the module docs for the Go exit-code
    /// and aggregation semantics this mirrors).
    pub async fn run_pre_tool_use(
        &self,
        session_id: &str,
        tool_name: &str,
        tool_call_id: &str,
        tool_input: Value,
        cwd: &Path,
        token: &CancellationToken,
    ) -> HookOutcome {
        self.run_pre_tool_use_detailed(session_id, tool_name, tool_call_id, tool_input, cwd, token)
            .await
            .outcome
    }

    /// Detailed variant of [`HookRunner::run_pre_tool_use`]: also
    /// reports the explicit-allow pre-approval, the merged
    /// `updated_input` rewrite, and concatenated hook context.
    pub async fn run_pre_tool_use_detailed(
        &self,
        session_id: &str,
        tool_name: &str,
        tool_call_id: &str,
        tool_input: Value,
        cwd: &Path,
        token: &CancellationToken,
    ) -> PreToolUseOutcome {
        let hooks = self.matching_hooks(tool_name);
        if hooks.is_empty() {
            return PreToolUseOutcome::default();
        }
        let payload = build_payload(session_id, tool_name, tool_call_id, &tool_input, cwd);
        let project_dir = if self.project_dir.as_os_str().is_empty() {
            cwd
        } else {
            &self.project_dir
        };
        let env = build_env(session_id, tool_name, &tool_input, cwd, project_dir);

        // Aggregate in config order (Go `aggregate`): deny wins
        // over allow, halt is sticky, reasons and context join in
        // order, updated_input patches shallow-merge in order.
        let mut decision = HookDecision::None;
        let mut halt = false;
        let mut reasons: Vec<String> = Vec::new();
        let mut contexts: Vec<String> = Vec::new();
        let mut merged_running = if tool_input.is_null() {
            serde_json::json!({})
        } else {
            tool_input.clone()
        };
        let mut any_patch = false;
        for hook in hooks {
            let result = run_one(hook, cwd, &env, &payload, token).await;
            match result.decision {
                HookDecision::Deny => {
                    decision = HookDecision::Deny;
                    if !result.reason.is_empty() {
                        reasons.push(result.reason.clone());
                    }
                }
                HookDecision::Allow => {
                    if decision != HookDecision::Deny {
                        decision = HookDecision::Allow;
                    }
                }
                HookDecision::None => {}
            }
            if result.halt {
                halt = true;
                if !result.reason.is_empty() && result.decision != HookDecision::Deny {
                    reasons.push(result.reason.clone());
                }
            }
            if !result.context.is_empty() {
                contexts.push(result.context.clone());
            }
            if let Some(patch) = &result.updated_input
                && let Some(merged) = shallow_merge_patch(&merged_running, patch)
            {
                merged_running = merged;
                any_patch = true;
            }
        }
        PreToolUseOutcome {
            context: contexts.join("\n"),
            updated_input: any_patch.then_some(merged_running),
            outcome: if halt {
                HookOutcome::Halt(reasons.join("\n"))
            } else if decision == HookDecision::Deny {
                HookOutcome::Deny(reasons.join("\n"))
            } else {
                HookOutcome::Allow
            },
            hook_approved: decision == HookDecision::Allow,
        }
    }

    /// Runs this runner's hooks for one lifecycle event
    /// (`PreCompact` / `PostCompact`, Go `hooks.Run` with a
    /// tool-less `Event`): every configured hook runs (lifecycle
    /// events carry no tool call, so no matcher applies; duplicate
    /// commands are deduplicated like `matchingHooks`), with the
    /// `trigger` compaction reason in the payload. Aggregation
    /// mirrors Go: deny wins, halt is sticky, reasons join in
    /// order — a deny or a halt both block (Go `Blocked()`), which
    /// the caller surfaces as [`HookOutcome::Deny`] /
    /// [`HookOutcome::Halt`] with the reason.
    pub async fn run_lifecycle_event(
        &self,
        event: &str,
        session_id: &str,
        trigger: &str,
        cwd: &Path,
        token: &CancellationToken,
    ) -> HookOutcome {
        let mut seen: HashSet<&str> = HashSet::new();
        let hooks: Vec<&HookConfig> = self
            .hooks
            .iter()
            .filter(|hook| seen.insert(hook.command.as_str()))
            .collect();
        if hooks.is_empty() {
            return HookOutcome::Allow;
        }
        let payload = build_lifecycle_payload(event, session_id, trigger, cwd);
        let project_dir = if self.project_dir.as_os_str().is_empty() {
            cwd
        } else {
            &self.project_dir
        };
        let env = build_lifecycle_env(event, session_id, cwd, project_dir);

        let mut decision = HookDecision::None;
        let mut halt = false;
        let mut reasons: Vec<String> = Vec::new();
        for hook in hooks {
            let result = run_one(hook, cwd, &env, &payload, token).await;
            match result.decision {
                HookDecision::Deny => {
                    decision = HookDecision::Deny;
                    if !result.reason.is_empty() {
                        reasons.push(result.reason.clone());
                    }
                }
                HookDecision::Allow => {
                    if decision != HookDecision::Deny {
                        decision = HookDecision::Allow;
                    }
                }
                HookDecision::None => {}
            }
            if result.halt {
                halt = true;
                if !result.reason.is_empty() && result.decision != HookDecision::Deny {
                    reasons.push(result.reason.clone());
                }
            }
        }
        if halt {
            HookOutcome::Halt(reasons.join("\n"))
        } else if decision == HookDecision::Deny {
            HookOutcome::Deny(reasons.join("\n"))
        } else {
            HookOutcome::Allow
        }
    }
}

/// Permission enforcement level for a workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PermissionMode {
    #[default]
    Normal,
    Yolo,
    Sysadmin,
}

impl PermissionMode {
    /// Parses a wire mode string; unknown values are Normal (Go
    /// `ProtoModeToPermission` default arm).
    pub fn parse(s: &str) -> Self {
        match s {
            "yolo" => PermissionMode::Yolo,
            "sysadmin" => PermissionMode::Sysadmin,
            _ => PermissionMode::Normal,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            PermissionMode::Normal => "normal",
            PermissionMode::Yolo => "yolo",
            PermissionMode::Sysadmin => "sysadmin",
        }
    }

    /// Whether the mode answers requests without asking (Go
    /// `PermissionMode.SkipsPrompts`): yolo and sysadmin.
    pub fn skips_prompts(&self) -> bool {
        matches!(self, PermissionMode::Yolo | PermissionMode::Sysadmin)
    }
}

/// One permission check handed to the broker by the dispatch wrapper.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PermissionCheckReq {
    pub session_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub description: String,
    pub action: String,
    pub params: Value,
    pub path: String,
    pub danger: String,
    /// Narrows a session grant to one specific operation (Go
    /// `CreatePermissionRequest.GrantKey`); empty when `path`
    /// already identifies the target.
    pub grant_key: String,
    /// The tool classified the call safe (no prompt needed).
    pub safe: bool,
    /// The tool classified the call dangerous (yolo refuses it).
    pub dangerous: bool,
    /// A PreToolUse hook explicitly allowed this call.
    pub hook_approved: bool,
}

/// Decision returned by [`PermissionBroker::check`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    Allow,
    /// Refused without a user prompt (yolo-mode dangerous call):
    /// the model sees the reason and may try something else (Go's
    /// shell-tool yolo refusal carries no StopTurn).
    Deny(String),
    /// The user refused the prompt (Go
    /// `NewPermissionDeniedResponse`): the turn stops after this
    /// step, with no further provider call.
    DenyStopTurn(String),
    Cancelled,
}

/// Session-grant lookup key (Go `permission.PermissionKey`):
/// the session, tool, and action plus the normalized path and the
/// grant-narrowing key (the command for shell calls, where the
/// path is only the working directory).
type SessionGrantKey = (String, String, String, String, String);

struct PendingRequest {
    request: proto::PermissionRequest,
    grant_key: String,
    sender: tokio::sync::oneshot::Sender<bool>,
}

/// Drop guard for one pending prompt, mirroring Go's
/// `defer s.pendingRequests.Del(permission.ID)` in `Request`: if the
/// waiting future is aborted or unwinds (panic) before a resolution
/// or a token cancel takes the entry, dropping the guard removes it,
/// so no dead request stays resolvable and the broker stays usable.
/// Removal is idempotent: the cancel and resolve paths take the
/// entry first, and the guard's later remove finds nothing.
struct PendingGuard {
    inner: Arc<Mutex<BrokerInner>>,
    id: String,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        match self.inner.lock() {
            Ok(mut inner) => {
                inner.pending.remove(&self.id);
            }
            Err(poisoned) => {
                poisoned.into_inner().pending.remove(&self.id);
            }
        }
    }
}

impl PendingRequest {
    fn session_grant_key(&self) -> SessionGrantKey {
        (
            self.request.session_id.clone(),
            self.request.tool_name.clone(),
            self.request.action.clone(),
            self.request.path.clone(),
            self.grant_key.clone(),
        )
    }
}

#[derive(Default)]
struct BrokerInner {
    mode: PermissionMode,
    pending: HashMap<String, PendingRequest>,
    session_grants: HashSet<SessionGrantKey>,
    auto_approved: HashSet<String>,
    /// Snapshot `permissions.allowed_tools` (`tool` or `tool:action`
    /// entries, Go `Request`'s allowlist): listed calls skip the
    /// prompt entirely.
    allowed_tools: HashSet<String>,
}

/// Session-scoped permission prompts: mode enforcement, session
/// grants, and the pending-request map behind the grant endpoint.
/// One broker serves one workspace supervisor; every prompt is an
/// entry in the pending map until resolved or cancelled.
pub struct PermissionBroker {
    inner: Arc<Mutex<BrokerInner>>,
    workspace_id: String,
    broker: Broker,
    cwd: PathBuf,
    registry: Option<Registry>,
}

impl PermissionBroker {
    pub fn new(
        workspace_id: impl Into<String>,
        broker: Broker,
        cwd: PathBuf,
        mode: PermissionMode,
    ) -> Self {
        PermissionBroker {
            inner: Arc::new(Mutex::new(BrokerInner {
                mode,
                ..BrokerInner::default()
            })),
            workspace_id: workspace_id.into(),
            broker,
            cwd,
            registry: None,
        }
    }

    /// Also consults the registry's auto-approved session set (the
    /// `POST .../sessions/{sid}/auto-approve` endpoint records
    /// there), so that endpoint and [`PermissionBroker::auto_approve_session`]
    /// converge on the same answer.
    pub fn with_registry(mut self, registry: Registry) -> Self {
        self.registry = Some(registry);
        self
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BrokerInner> {
        self.inner.lock().expect("permission broker mutex")
    }

    /// The current permission mode.
    pub fn mode(&self) -> PermissionMode {
        self.lock().mode
    }

    /// Sets the mode and publishes `permission_mode_changed`
    /// (inner type `updated`, payload `{mode}`), mirroring Go's
    /// `SetPermissionMode` mode-broker publish.
    pub fn set_mode(&self, mode: PermissionMode) {
        self.lock().mode = mode;
        let value = serde_json::to_value(proto::PermissionModeEvent {
            mode: mode.as_str().to_string(),
        })
        .expect("mode event serializes");
        self.broker.publish(
            &self.workspace_id,
            events::payload_type::PERMISSION_MODE_CHANGED,
            events::event_type::UPDATED,
            value,
        );
    }

    /// Replaces the allowed-tools allowlist (snapshot
    /// `permissions.allowed_tools`), read fresh per dispatch by the
    /// supervisor so config reloads apply without recreating the
    /// broker. Entries are tool names or `tool:action` pairs (Go
    /// `Request` matches both spellings).
    pub fn set_allowed_tools(&self, tools: impl IntoIterator<Item = String>) {
        self.lock().allowed_tools = tools.into_iter().collect();
    }

    /// Marks `session_id` auto-approved in the broker's own set
    /// (see [`PermissionBroker::with_registry`] for the registry
    /// set the endpoint also writes).
    pub fn auto_approve_session(&self, session_id: &str) {
        self.lock().auto_approved.insert(session_id.to_string());
    }

    pub(crate) fn is_auto_approved(&self, session_id: &str) -> bool {
        if self.lock().auto_approved.contains(session_id) {
            return true;
        }
        self.registry.as_ref().is_some_and(|registry| {
            registry.is_session_auto_approved(&self.workspace_id, session_id)
        })
    }

    /// Requests currently awaiting a decision.
    pub fn pending_count(&self) -> usize {
        self.lock().pending.len()
    }

    /// Requests currently awaiting a decision (mirrors
    /// [`QuestionBroker::pending`]; the supervisor republishes
    /// these when a client switches to their session).
    pub fn pending(&self) -> Vec<proto::PermissionRequest> {
        self.lock()
            .pending
            .values()
            .map(|pending| pending.request.clone())
            .collect()
    }

    fn publish_notification(
        &self,
        session_id: &str,
        tool_call_id: &str,
        granted: bool,
        denied: bool,
        cancelled: bool,
    ) {
        let value = serde_json::to_value(proto::PermissionNotification {
            session_id: session_id.to_string(),
            tool_call_id: tool_call_id.to_string(),
            granted,
            denied,
            cancelled,
        })
        .expect("permission notification serializes");
        self.broker.publish(
            &self.workspace_id,
            events::payload_type::PERMISSION_NOTIFICATION,
            events::event_type::CREATED,
            value,
        );
    }

    /// Checks one tool call against the mode, session state, and —
    /// when none of those decide — the user, publishing a
    /// `permission_request` and awaiting the grant endpoint. The
    /// wait races `token`: cancellation publishes a cancelled
    /// notification, frees the prompt, and returns
    /// [`GateDecision::Cancelled`].
    pub async fn check(&self, req: PermissionCheckReq, token: &CancellationToken) -> GateDecision {
        match self.mode() {
            PermissionMode::Sysadmin => return GateDecision::Allow,
            PermissionMode::Yolo => {
                return if req.dangerous {
                    GateDecision::Deny(yolo_blocked_message(&req))
                } else {
                    GateDecision::Allow
                };
            }
            PermissionMode::Normal => {}
        }
        // Go `Request`: after the mode short-circuit, an
        // `allowed_tools` hit (`tool:action` or bare `tool`) allows
        // silently — no prompt, no notification. In yolo mode the
        // dangerous refusal above already returned, matching Go's
        // shell tool refusing before it ever calls `Request`.
        {
            let inner = self.lock();
            if inner.allowed_tools.contains(&req.tool_name)
                || inner
                    .allowed_tools
                    .contains(&format!("{}:{}", req.tool_name, req.action))
            {
                return GateDecision::Allow;
            }
        }
        if req.safe {
            return GateDecision::Allow;
        }
        if req.hook_approved {
            self.publish_notification(&req.session_id, &req.tool_call_id, true, false, false);
            return GateDecision::Allow;
        }
        let path = normalize_dir(&req.path, &self.cwd);
        let key: SessionGrantKey = (
            req.session_id.clone(),
            req.tool_name.clone(),
            req.action.clone(),
            path.clone(),
            req.grant_key.clone(),
        );
        if self.is_auto_approved(&req.session_id) || self.lock().session_grants.contains(&key) {
            // Go publishes the prompt-shown notification before
            // these short-circuits, then the granted one.
            self.publish_notification(&req.session_id, &req.tool_call_id, false, false, false);
            self.publish_notification(&req.session_id, &req.tool_call_id, true, false, false);
            return GateDecision::Allow;
        }

        let request = proto::PermissionRequest {
            id: new_uuid(),
            session_id: req.session_id.clone(),
            tool_call_id: req.tool_call_id.clone(),
            tool_name: req.tool_name.clone(),
            description: req.description.clone(),
            action: req.action.clone(),
            params: req.params.clone(),
            path,
            danger: req.danger.clone(),
        };
        let id = request.id.clone();
        let (sender, receiver) = tokio::sync::oneshot::channel::<bool>();
        self.lock().pending.insert(
            id.clone(),
            PendingRequest {
                request: request.clone(),
                grant_key: req.grant_key.clone(),
                sender,
            },
        );
        // Go's `defer Del`: an abort or panic unwinding this future
        // drops the guard and frees the pending entry (see
        // `PendingGuard`). Normal paths take the entry first, so
        // the guard's remove is then a no-op.
        let _pending_guard = PendingGuard {
            inner: self.inner.clone(),
            id: id.clone(),
        };
        self.publish_notification(&req.session_id, &req.tool_call_id, false, false, false);
        let value = serde_json::to_value(&request).expect("permission request serializes");
        self.broker.publish(
            &self.workspace_id,
            events::payload_type::PERMISSION_REQUEST,
            events::event_type::CREATED,
            value,
        );

        let mut receiver = receiver;
        tokio::select! {
            biased;
            _ = token.cancelled() => {
                // Taking the pending entry decides the cancel vs
                // resolve race (Go's `pendingRequests.Take`):
                // only the winner publishes a notification.
                if self.lock().pending.remove(&id).is_some() {
                    self.publish_notification(
                        &req.session_id,
                        &req.tool_call_id,
                        false,
                        false,
                        true,
                    );
                }
                GateDecision::Cancelled
            }
            answer = &mut receiver => match answer {
                Ok(true) => GateDecision::Allow,
                // A closed channel means the sender vanished
                // without a decision; treat it as a denial rather
                // than an approval. A prompt denial stops the turn
                // (Go `NewPermissionDeniedResponse` StopTurn).
                Ok(false) | Err(_) => {
                    GateDecision::DenyStopTurn("User denied permission".to_string())
                }
            },
        }
    }

    /// Resolves a pending request by id (the first caller wins;
    /// unknown or already-resolved ids return false). Only the id
    /// is taken from the caller: the notification and any session
    /// grant are recorded against the request the server issued.
    pub fn resolve(&self, id: &str, granted: bool, denied: bool) -> bool {
        self.resolve_inner(id, granted, denied, false)
    }

    /// Grants a request and records the session grant for its key.
    pub fn grant(&self, id: &str) -> bool {
        self.resolve_inner(id, true, false, false)
    }

    /// Grants a request for the rest of the session (`allow_session`).
    pub fn grant_persistent(&self, id: &str) -> bool {
        self.resolve_inner(id, true, false, true)
    }

    /// Denies a pending request.
    pub fn deny(&self, id: &str) -> bool {
        self.resolve_inner(id, false, true, false)
    }

    fn resolve_inner(&self, id: &str, granted: bool, denied: bool, persistent: bool) -> bool {
        let pending = {
            let mut inner = self.lock();
            inner.pending.remove(id)
        };
        let Some(pending) = pending else {
            return false;
        };
        if persistent {
            self.lock()
                .session_grants
                .insert(pending.session_grant_key());
        }
        self.publish_notification(
            &pending.request.session_id,
            &pending.request.tool_call_id,
            granted,
            denied,
            false,
        );
        let _ = pending.sender.send(granted);
        true
    }
}

// --- Question broker ----------------------------------------------------------

/// Go `question.MaxQuestions`.
pub const MAX_QUESTIONS: usize = 5;
/// Go `question.MaxQuestionLength` (bytes, like Go `len`).
const MAX_QUESTION_LENGTH: usize = 240;
/// Go `question.MaxDescriptionLength`.
const MAX_QUESTION_DESCRIPTION_LENGTH: usize = 600;
/// Go `question.MaxChoices`.
const MAX_CHOICES: usize = 5;
/// Go `question.MaxChoiceLabelLength`.
const MAX_CHOICE_LABEL_LENGTH: usize = 200;
/// Go `question.MaxChoiceDescriptionLength`.
const MAX_CHOICE_DESCRIPTION_LENGTH: usize = 200;

/// How [`QuestionBroker::ask`] failed. Mirrors Go's three `Ask`
/// outcomes: a validation error, `ErrCancelled` (the user cancelled
/// via the endpoint), or the context error (the run token fired).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuestionAskError {
    /// Validation (or duplicate-batch) failure; the string is the
    /// exact Go error text.
    Message(String),
    /// The user cancelled the batch (Go `question.ErrCancelled`).
    Cancelled,
    /// The run token was cancelled while pending (Go `ctx.Err()`).
    TokenCancelled,
}

impl std::fmt::Display for QuestionAskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QuestionAskError::Message(message) => write!(f, "{message}"),
            QuestionAskError::Cancelled => write!(f, "question cancelled by user"),
            QuestionAskError::TokenCancelled => write!(f, "context canceled"),
        }
    }
}

impl std::error::Error for QuestionAskError {}

/// Resolution delivered to a waiting `ask` by the answer/cancel
/// endpoints (the first resolver wins; see [`QuestionBroker::take`]).
enum QuestionResolution {
    Answers(Vec<proto::QuestionResponse>),
    Cancelled,
}

struct PendingQuestionBatch {
    request: proto::QuestionRequest,
    sender: tokio::sync::oneshot::Sender<QuestionResolution>,
    /// Per-insert generation: distinguishes batches that reuse the
    /// same id after an earlier one resolved (Go compares pending
    ///Batch pointers for the same reason).
    generation: u64,
}

/// Removes the pending entry for `id` only when it still carries
/// `generation` — Go's pointer-identity check in `Ask`'s deferred
/// delete (`s.pending[req.ID] == p`), so a batch re-asked under a
/// reused id is never freed by its predecessor's guard or cancel.
fn remove_pending_if_mine(inner: &mut QuestionBrokerInner, id: &str, generation: u64) {
    if inner
        .pending
        .get(id)
        .is_some_and(|batch| batch.generation == generation)
    {
        inner.pending.remove(id);
    }
}

/// Drop guard for one pending question batch, mirroring Go's
/// `defer delete(s.pending, req.ID)` in `Ask`: if the waiting future
/// is aborted or unwinds before a resolution takes the entry, the
/// guard removes it, so no dead batch stays resolvable. Removal is
/// conditional on identity (Go compares pointers): an entry since
/// replaced under the same id is left alone.
struct QuestionPendingGuard {
    inner: Arc<Mutex<QuestionBrokerInner>>,
    id: String,
    generation: u64,
}

impl Drop for QuestionPendingGuard {
    fn drop(&mut self) {
        match self.inner.lock() {
            Ok(mut inner) => {
                remove_pending_if_mine(&mut inner, &self.id, self.generation);
            }
            Err(poisoned) => {
                remove_pending_if_mine(&mut poisoned.into_inner(), &self.id, self.generation);
            }
        }
    }
}

#[derive(Default)]
struct QuestionBrokerInner {
    pending: HashMap<String, PendingQuestionBatch>,
    /// Generation source for pending batches (see
    /// `PendingQuestionBatch::generation`); bumped per insert.
    next_generation: u64,
}

/// Session-scoped question prompts: the pending-batch map behind
/// the question tool and the answer/cancel endpoints. One broker
/// serves one workspace supervisor; several sessions can each have
/// a batch pending at once.
pub struct QuestionBroker {
    inner: Arc<Mutex<QuestionBrokerInner>>,
    workspace_id: String,
    broker: Broker,
}

impl QuestionBroker {
    pub fn new(workspace_id: impl Into<String>, broker: Broker) -> Self {
        QuestionBroker {
            inner: Arc::new(Mutex::new(QuestionBrokerInner::default())),
            workspace_id: workspace_id.into(),
            broker,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QuestionBrokerInner> {
        self.inner.lock().expect("question broker mutex")
    }

    /// Batches currently awaiting an answer.
    pub fn pending_count(&self) -> usize {
        self.lock().pending.len()
    }

    /// Requests currently awaiting an answer (Go `Pending`).
    pub fn pending(&self) -> Vec<proto::QuestionRequest> {
        self.lock()
            .pending
            .values()
            .map(|batch| batch.request.clone())
            .collect()
    }

    fn publish_notification(&self, batch_id: &str, session_id: &str) {
        let value = serde_json::to_value(proto::QuestionNotification {
            batch_id: batch_id.to_string(),
            session_id: session_id.to_string(),
        })
        .expect("question notification serializes");
        self.broker.publish(
            &self.workspace_id,
            events::payload_type::QUESTION_NOTIFICATION,
            events::event_type::CREATED,
            value,
        );
    }

    /// Publishes one batch and blocks until the user answers,
    /// cancels it via the endpoint, or `token` fires — mirroring Go
    /// `questionService.Ask` (ids and multi-question confirm
    /// defaults are assigned here, then the request is validated).
    pub async fn ask(
        &self,
        mut request: proto::QuestionRequest,
        token: &CancellationToken,
    ) -> Result<Vec<proto::QuestionResponse>, QuestionAskError> {
        if request.id.is_empty() {
            request.id = new_uuid();
        }
        for question in &mut request.questions {
            if question.id.is_empty() {
                question.id = new_uuid();
            }
        }
        if request.questions.len() >= 2 {
            if request.confirm_title.is_empty() {
                request.confirm_title = "Ready to go?".to_string();
            }
            if request.confirm_description.is_empty() {
                request.confirm_description = "Review your answers above and confirm.".to_string();
            }
        }
        validate_question_request(&request).map_err(QuestionAskError::Message)?;

        let (sender, mut receiver) = tokio::sync::oneshot::channel::<QuestionResolution>();
        let generation = {
            let mut inner = self.lock();
            if inner.pending.contains_key(&request.id) {
                return Err(QuestionAskError::Message(format!(
                    "question batch {} is already pending",
                    go_quote(&request.id)
                )));
            }
            let generation = inner.next_generation.wrapping_add(1);
            inner.next_generation = generation;
            inner.pending.insert(
                request.id.clone(),
                PendingQuestionBatch {
                    request: request.clone(),
                    sender,
                    generation,
                },
            );
            generation
        };
        // Go's deferred delete: an abort or panic unwinding this
        // future drops the guard and frees the pending entry (see
        // `QuestionPendingGuard`). Normal paths take the entry
        // first, so the guard's identity-checked remove is then a
        // no-op — as is any removal attempt after the id was reused
        // by a newer batch.
        let _pending_guard = QuestionPendingGuard {
            inner: self.inner.clone(),
            id: request.id.clone(),
            generation,
        };

        let value = serde_json::to_value(&request).expect("question request serializes");
        self.broker.publish(
            &self.workspace_id,
            events::payload_type::QUESTION_REQUEST,
            events::event_type::CREATED,
            value,
        );

        tokio::select! {
            biased;
            _ = token.cancelled() => {
                // Go's ctx.Done arm: free the batch, no notification.
                // Identity-checked like the guard: a newer batch
                // reusing this id must survive our cancel.
                remove_pending_if_mine(&mut self.lock(), &request.id, generation);
                Err(QuestionAskError::TokenCancelled)
            }
            resolution = &mut receiver => match resolution {
                Ok(QuestionResolution::Answers(answers)) => Ok(answers),
                // A closed channel (sender dropped with the entry)
                // reads as a user cancellation, never an answer.
                Ok(QuestionResolution::Cancelled) | Err(_) => {
                    Err(QuestionAskError::Cancelled)
                }
            },
        }
    }

    /// Removes the pending batch `batch_id` names and returns it.
    /// An empty id takes the only pending batch; with several
    /// pending it is ambiguous and takes none (Go `take`).
    fn take(&self, batch_id: &str) -> Option<PendingQuestionBatch> {
        let mut inner = self.lock();
        let key = if batch_id.is_empty() && inner.pending.len() == 1 {
            inner.pending.keys().next().cloned()
        } else {
            Some(batch_id.to_string())
        };
        key.and_then(|key| inner.pending.remove(&key))
    }

    /// Delivers answers to the pending batch `batch_id` names. The
    /// first resolver wins; returns false when nothing was pending.
    pub fn answer(&self, batch_id: &str, answers: Vec<proto::QuestionResponse>) -> bool {
        let Some(batch) = self.take(batch_id) else {
            return false;
        };
        self.publish_notification(&batch.request.id, &batch.request.session_id);
        let _ = batch.sender.send(QuestionResolution::Answers(answers));
        true
    }

    /// Cancels the pending batch `batch_id` names. The first
    /// resolver wins; returns false when nothing was pending.
    pub fn cancel(&self, batch_id: &str) -> bool {
        let Some(batch) = self.take(batch_id) else {
            return false;
        };
        self.publish_notification(&batch.request.id, &batch.request.session_id);
        let _ = batch.sender.send(QuestionResolution::Cancelled);
        true
    }
}

/// Validates a question request (Go `question.Request.Validate`).
fn validate_question_request(request: &proto::QuestionRequest) -> Result<(), String> {
    if request.questions.is_empty() {
        return Err("at least one question is required".to_string());
    }
    if request.questions.len() > MAX_QUESTIONS {
        return Err(format!(
            "questions exceed maximum of {MAX_QUESTIONS} (got {})",
            request.questions.len()
        ));
    }
    for (index, question) in request.questions.iter().enumerate() {
        validate_question(question).map_err(|err| format!("question {}: {err}", index + 1))?;
    }
    Ok(())
}

/// Validates one question (Go `question.Question.Validate`); lengths
/// are byte counts, like Go `len`.
fn validate_question(question: &proto::QuestionItem) -> Result<(), String> {
    let label = question_identifier(question);
    if question.question.is_empty() {
        return Err(format!("{label}: question text is required"));
    }
    if question.question.len() > MAX_QUESTION_LENGTH {
        return Err(format!(
            "{label}: text exceeds {MAX_QUESTION_LENGTH} characters (got {})",
            question.question.len()
        ));
    }
    if question.description.len() > MAX_QUESTION_DESCRIPTION_LENGTH {
        return Err(format!(
            "{label}: description exceeds {MAX_QUESTION_DESCRIPTION_LENGTH} characters (got {})",
            question.description.len()
        ));
    }
    match question.question_type.as_str() {
        "yes_no" | "free_text" => Ok(()),
        "single_choice" | "multi_choice" => {
            if question.choices.is_empty() {
                return Err(format!(
                    "{label}: {} requires at least 1 choice in the \"options\" array (got {})",
                    question.question_type,
                    question.choices.len()
                ));
            }
            if question.choices.len() > MAX_CHOICES {
                return Err(format!(
                    "{label}: choices exceed maximum of {MAX_CHOICES} (got {})",
                    question.choices.len()
                ));
            }
            let mut seen: HashSet<&str> = HashSet::new();
            for (index, choice) in question.choices.iter().enumerate() {
                if choice.id.is_empty() {
                    return Err(format!(
                        "{label}: choice {} must have an \"id\" field",
                        index + 1
                    ));
                }
                if !seen.insert(choice.id.as_str()) {
                    return Err(format!(
                        "{label}: choice {} has duplicate id {}",
                        index + 1,
                        go_quote(&choice.id)
                    ));
                }
                if choice.label.is_empty() {
                    return Err(format!(
                        "{label}: choice {} ({}) must have a \"label\" field",
                        index + 1,
                        choice.id
                    ));
                }
                if choice.label.len() > MAX_CHOICE_LABEL_LENGTH {
                    return Err(format!(
                        "{label}: choice {} label exceeds {MAX_CHOICE_LABEL_LENGTH} characters (got {})",
                        index + 1,
                        choice.label.len()
                    ));
                }
                if choice.description.len() > MAX_CHOICE_DESCRIPTION_LENGTH {
                    return Err(format!(
                        "{label}: choice {} description exceeds {MAX_CHOICE_DESCRIPTION_LENGTH} characters (got {})",
                        index + 1,
                        choice.description.len()
                    ));
                }
            }
            Ok(())
        }
        other => Err(format!(
            "{label}: unknown type {} (must be yes_no, single_choice, multi_choice, or free_text)",
            go_quote(other)
        )),
    }
}

/// The human-readable label for validation errors (Go
/// `Question.identifier`): the label, else a 40-byte text excerpt
/// with an ellipsis, else a fallback.
fn question_identifier(question: &proto::QuestionItem) -> String {
    if !question.label.is_empty() {
        return format!("[{}]", question.label);
    }
    if !question.question.is_empty() {
        if question.question.len() > 40 {
            let excerpt = String::from_utf8_lossy(&question.question.as_bytes()[..40]);
            return format!("[{excerpt}…]");
        }
        return format!("[{}]", question.question);
    }
    "[unnamed question]".to_string()
}

/// Go `%q` quoting for the common cases (printable text passes
/// through; quotes, backslashes, and control characters escape the
/// way `strconv.Quote` escapes them).
pub(crate) fn go_quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\u{b}' => out.push_str("\\v"),
            ch if (ch as u32) < 0x20 || ch == '\u{7f}' => {
                out.push_str(&format!("\\x{:02x}", ch as u32));
            }
            ch => out.push(ch),
        }
    }
    out.push('"');
    out
}

/// The yolo refusal text, mirroring Go's shell-tool
/// `yoloBlockedMessage` (the brief folds the refusal into the
/// broker): it names the way out so the model does not retry
/// variations of the same dangerous command.
fn yolo_blocked_message(req: &PermissionCheckReq) -> String {
    let subject = if !req.danger.is_empty() {
        req.danger.as_str()
    } else if !req.description.is_empty() {
        req.description.as_str()
    } else if !req.action.is_empty() {
        req.action.as_str()
    } else {
        req.tool_name.as_str()
    };
    format!(
        "blocked: {subject} is a dangerous command, and yolo mode blocks dangerous commands without asking. Tell the user: they can switch to normal mode to be asked about it, use sysadmin mode to allow it, or mark it safe with `permissions safe`."
    )
}

/// Normalizes a request path the way Go's permission service does:
/// a file path collapses to its directory, a directory stays, a
/// missing path stays verbatim, and `"."` resolves to the session
/// working directory.
fn normalize_dir(path: &str, cwd: &Path) -> String {
    if path == "." {
        return cwd.display().to_string();
    }
    match std::fs::metadata(path) {
        Ok(info) if info.is_dir() => path.to_string(),
        Ok(_) => Path::new(path)
            .parent()
            .map(|parent| parent.display().to_string())
            .unwrap_or_else(|| cwd.display().to_string()),
        Err(_) => path.to_string(),
    }
}

/// Folds an event name for case/underscore-insensitive comparison
/// (Go `foldEvent`).
fn fold_event(name: &str) -> String {
    name.chars()
        .filter(|c| *c != '_')
        .flat_map(char::to_lowercase)
        .collect()
}

/// The stdin payload for one PreToolUse event (Go `BuildPayload`):
/// the event, session, cwd, and the tool call as parsed JSON
/// (invalid or null input becomes `{}`).
fn build_payload(
    session_id: &str,
    tool_name: &str,
    tool_call_id: &str,
    tool_input: &Value,
    cwd: &Path,
) -> Vec<u8> {
    let tool_input = if tool_input.is_null() {
        serde_json::json!({})
    } else {
        tool_input.clone()
    };
    let payload = serde_json::json!({
        "event": "PreToolUse",
        "hook_event_name": "PreToolUse",
        "session_id": session_id,
        "cwd": cwd.display().to_string(),
        "tool_name": tool_name,
        "tool_input": tool_input,
        "tool_use_id": tool_call_id,
    });
    serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec())
}

/// The stdin payload for one tool-less lifecycle event (Go
/// `BuildPayload` with a nil `Tool`): the event, session, cwd, and
/// the compaction `trigger`; the remaining omitempty fields stay
/// absent.
fn build_lifecycle_payload(event: &str, session_id: &str, trigger: &str, cwd: &Path) -> Vec<u8> {
    let payload = serde_json::json!({
        "event": event,
        "hook_event_name": event,
        "session_id": session_id,
        "cwd": cwd.display().to_string(),
        "trigger": trigger,
    });
    serde_json::to_vec(&payload).unwrap_or_else(|_| b"{}".to_vec())
}

/// Hook environment entries for a tool-less lifecycle event (Go
/// `BuildEnv` with a nil `Tool`): the event, session, cwd, and
/// project vars only — no tool name/command/path entries.
fn build_lifecycle_env(
    event: &str,
    session_id: &str,
    cwd: &Path,
    project_dir: &Path,
) -> Vec<(String, String)> {
    vec![
        ("CRUSH_EVENT".to_string(), event.to_string()),
        ("CRUSH_SESSION_ID".to_string(), session_id.to_string()),
        ("CRUSH_CWD".to_string(), cwd.display().to_string()),
        (
            "CRUSH_PROJECT_DIR".to_string(),
            project_dir.display().to_string(),
        ),
        (
            "CLAUDE_PROJECT_DIR".to_string(),
            project_dir.display().to_string(),
        ),
    ]
}

/// Scalars the way gjson's `String()` renders them in the hook env
/// vars: strings verbatim, numbers/bools in JSON spelling, null
/// and composites empty.
fn go_scalar_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null | Value::Array(_) | Value::Object(_) => String::new(),
    }
}

/// Hook environment entries (Go `BuildEnv`): the `CRUSH_*` event,
/// session, cwd, and project vars, plus the tool name and the
/// command/file-path tool inputs when present. `cwd` is the
/// session working directory; `project_dir` is the workspace
/// base (Go's runner is constructed with the base as its project
/// dir and a per-session cwd function). The shell core adds the
/// inherited process env and the forced Crush markers.
fn build_env(
    session_id: &str,
    tool_name: &str,
    tool_input: &Value,
    cwd: &Path,
    project_dir: &Path,
) -> Vec<(String, String)> {
    let cwd = cwd.display().to_string();
    let project_dir = project_dir.display().to_string();
    let mut env: Vec<(String, String)> = vec![
        ("CRUSH_EVENT".to_string(), "PreToolUse".to_string()),
        ("CRUSH_SESSION_ID".to_string(), session_id.to_string()),
        ("CRUSH_CWD".to_string(), cwd),
        ("CRUSH_PROJECT_DIR".to_string(), project_dir.clone()),
        ("CLAUDE_PROJECT_DIR".to_string(), project_dir),
        ("CRUSH_TOOL_NAME".to_string(), tool_name.to_string()),
    ];
    if let Some(command) = tool_input.get("command") {
        env.push((
            "CRUSH_TOOL_INPUT_COMMAND".to_string(),
            go_scalar_string(command),
        ));
    }
    let file_path = tool_input
        .get("path")
        .or_else(|| tool_input.get("file_path"));
    if let Some(path) = file_path {
        env.push((
            "CRUSH_TOOL_INPUT_FILE_PATH".to_string(),
            go_scalar_string(path),
        ));
    }
    env
}

/// One hook's decision (Go `Decision` ordering none < allow < deny).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum HookDecision {
    #[default]
    None,
    Allow,
    Deny,
}

/// One hook execution's parsed result (Go `HookResult`, PreToolUse
/// fields only — `updated_output` is parsed for completeness but
/// the PreToolUse outcome does not carry it).
#[derive(Debug, Clone, Default)]
struct HookResult {
    decision: HookDecision,
    halt: bool,
    reason: String,
    context: String,
    updated_input: Option<Value>,
}

/// Executes one hook command with the payload on stdin and the
/// hook env, applying Go `runOne`'s exit-code semantics (see the
/// module docs). The per-hook timeout races the execution; on
/// timeout or parent cancellation the child token cancels the
/// process group and the future is abandoned after a 1s grace
/// (Go `abandonGrace`), yielding no opinion.
async fn run_one(
    hook: &HookConfig,
    cwd: &Path,
    env: &[(String, String)],
    payload: &[u8],
    token: &CancellationToken,
) -> HookResult {
    let child_token = token.child();
    let stdout = Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT));
    let stderr = Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT));
    let shell = Shell::new();
    let exec = shell.exec_stream_with_stdin(
        &child_token,
        &hook.command,
        cwd,
        env,
        Some(payload),
        stdout.clone(),
        stderr.clone(),
    );
    tokio::pin!(exec);

    enum End {
        Done(i32),
        Interrupted,
    }
    let end = tokio::select! {
        biased;
        _ = token.cancelled() => End::Interrupted,
        _ = tokio::time::sleep(hook.timeout_duration()) => {
            child_token.cancel();
            End::Interrupted
        }
        outcome = &mut exec => End::Done(outcome.exit_code),
    };
    let exit_code = match end {
        End::Interrupted => {
            // Grace for the escalation to land or the future to
            // yield; dropping the future afterwards kills the
            // leader (`kill_on_drop`) while the escalation task
            // finishes the group.
            let _ = tokio::time::timeout(Duration::from_secs(1), &mut exec).await;
            let _ = child_token.is_cancelled();
            return HookResult::default();
        }
        End::Done(code) => code,
    };

    let (mut result, has_json) = parse_stdout(&stdout.string());
    let stderr_text = stderr.string();
    if exit_code == 0 {
        return result;
    }
    // Exit 2 blocks and 49 halts; stderr is the reason, falling
    // back to any reason the JSON carried. Any other non-zero
    // exit is no opinion unless stdout carried a JSON object.
    let mut reason = stderr_text.trim().to_string();
    if reason.is_empty() {
        reason = result.reason.clone();
    }
    match exit_code {
        2 => {
            if reason.is_empty() {
                reason = "blocked by hook".to_string();
            }
            result.decision = HookDecision::Deny;
            result.reason = reason;
            result
        }
        49 => {
            if reason.is_empty() {
                reason = "turn halted by hook".to_string();
            }
            result.decision = HookDecision::Deny;
            result.halt = true;
            result.reason = reason;
            result
        }
        _ => {
            if has_json {
                result
            } else {
                HookResult::default()
            }
        }
    }
}

/// Parses a hook's stdout (Go `parseStdout`): the Crush envelope
/// plus the Claude Code forms. The bool is false when stdout is
/// not a JSON object.
fn parse_stdout(stdout: &str) -> (HookResult, bool) {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return (HookResult::default(), false);
    }
    let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(trimmed) else {
        return (HookResult::default(), false);
    };
    let get_str = |key: &str| {
        obj.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let mut result = HookResult {
        decision: parse_decision_str(&get_str("decision")),
        halt: obj.get("halt").and_then(Value::as_bool).unwrap_or(false),
        reason: get_str("reason"),
        context: parse_context_value(obj.get("context")),
        updated_input: obj.get("updated_input").filter(|v| !v.is_null()).cloned(),
    };
    if obj.get("continue").and_then(Value::as_bool) == Some(false) {
        result.halt = true;
        let stop_reason = get_str("stopReason");
        if !stop_reason.is_empty() {
            result.reason = stop_reason;
        }
    }
    if let Some(hso) = obj.get("hookSpecificOutput").filter(|v| !v.is_null()) {
        apply_claude_code_output(&mut result, hso);
    }
    (result, true)
}

/// Folds a Claude Code `hookSpecificOutput` object into the
/// result (Go `applyClaudeCodeOutput`).
fn apply_claude_code_output(result: &mut HookResult, hso: &Value) {
    let Some(obj) = hso.as_object() else {
        return;
    };
    let decision = obj
        .get("permissionDecision")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if let decision @ (HookDecision::Allow | HookDecision::Deny) = parse_decision_str(decision) {
        result.decision = decision;
    }
    let reason = obj
        .get("permissionDecisionReason")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !reason.is_empty() {
        result.reason = reason.to_string();
    }
    let additional = obj
        .get("additionalContext")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !additional.is_empty() {
        result.context = format!("{}\n{}", result.context, additional)
            .trim()
            .to_string();
    }
    if let Some(updated) = obj.get("updatedInput").filter(|v| !v.is_null()) {
        result.updated_input = Some(updated.clone());
    }
}

/// Parses the `context` field: a string, or an array of strings
/// joined with newlines (empties dropped).
fn parse_context_value(raw: Option<&Value>) -> String {
    match raw {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// Maps Crush (`allow`/`deny`) and Claude Code (`block`,
/// deprecated `approve`) spellings onto a decision.
fn parse_decision_str(s: &str) -> HookDecision {
    match s.to_ascii_lowercase().as_str() {
        "allow" | "approve" => HookDecision::Allow,
        "deny" | "block" => HookDecision::Deny,
        _ => HookDecision::None,
    }
}

/// Shallow-merges an `updated_input` patch over `base` (both must
/// resolve to JSON objects; a JSON-string patch is parsed first,
/// as Go's `rawToString` + `shallowMerge` accept stringified
/// patches). Returns None when either side is not an object —
/// Go logs and ignores such patches.
fn shallow_merge_patch(base: &Value, patch: &Value) -> Option<Value> {
    let patch_value = match patch {
        Value::String(s) => serde_json::from_str::<Value>(s).ok()?,
        other => other.clone(),
    };
    let (Value::Object(mut merged), Value::Object(patch_obj)) = (base.clone(), patch_value) else {
        return None;
    };
    for (key, value) in patch_obj {
        merged.insert(key, value);
    }
    Some(Value::Object(merged))
}

// --- Hook matcher: a Thompson-NFA subset of RE2 -------------------
//
// The supervisor carries no regex crate dep, so matcher patterns
// compile to a small NFA program supporting the constructs hook
// configs use: literals, `.`, anchors, character classes (ranges
// and negation), `\d\w\s\D\W\S` escapes, groups, alternation, and
// `*`/`+`/`?`/`{m,n}` repetition. Anything outside that subset
// (or malformed) fails to compile and the hook is skipped, which
// is Go's behavior for a matcher that does not compile.

/// Whether `pattern` matches `text` (unanchored search, Go
/// `Regexp.MatchString`); an empty pattern matches everything.
/// Returns false when the pattern does not compile.
fn matcher_matches(pattern: &str, text: &str) -> bool {
    if pattern.is_empty() {
        return true;
    }
    regex_is_match(pattern, text).unwrap_or_default()
}

/// Compiles `pattern` and reports whether it matches `text`
/// anywhere; `None` when the pattern does not compile under the
/// supported subset.
fn regex_is_match(pattern: &str, text: &str) -> Option<bool> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut parser = ReParser { chars, pos: 0 };
    let node = parser.parse_alt().ok()?;
    if parser.pos != parser.chars.len() {
        return None;
    }
    let mut compiler = ReCompiler { prog: Vec::new() };
    compiler.emit(&node);
    compiler.prog.push(ReInst::Match);
    let text_chars: Vec<char> = text.chars().collect();
    Some(re_vm(&compiler.prog, &text_chars))
}

#[derive(Debug, Clone)]
enum ReNode {
    Empty,
    Char(char),
    AnyChar,
    Class(ReClass),
    BeginText,
    EndText,
    Concat(Vec<ReNode>),
    Alt(Vec<ReNode>),
    Star(Box<ReNode>),
    Plus(Box<ReNode>),
    Quest(Box<ReNode>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReKind {
    Digit,
    Word,
    Space,
}

#[derive(Debug, Clone)]
struct ReClass {
    negated: bool,
    ranges: Vec<(char, char)>,
    /// `(negated, kind)` predicates such as `\d` or `\D`.
    kinds: Vec<(bool, ReKind)>,
}

impl ReClass {
    fn single_kind(negated: bool, kind: ReKind) -> Self {
        ReClass {
            negated: false,
            ranges: Vec::new(),
            kinds: vec![(negated, kind)],
        }
    }

    fn matches(&self, c: char) -> bool {
        let mut hit = self.ranges.iter().any(|(lo, hi)| *lo <= c && c <= *hi);
        if !hit {
            for (negated, kind) in &self.kinds {
                let kind_hit = match kind {
                    ReKind::Digit => c.is_ascii_digit(),
                    ReKind::Word => c.is_ascii_alphanumeric() || c == '_',
                    ReKind::Space => c.is_whitespace(),
                };
                if kind_hit != *negated {
                    hit = true;
                    break;
                }
            }
        }
        hit != self.negated
    }
}

struct ReParser {
    chars: Vec<char>,
    pos: usize,
}

impl ReParser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += 1;
        Some(c)
    }

    fn parse_alt(&mut self) -> Result<ReNode, ()> {
        let mut branches = vec![self.parse_concat()?];
        while self.peek() == Some('|') {
            self.bump();
            branches.push(self.parse_concat()?);
        }
        if branches.len() == 1 {
            Ok(branches.pop().expect("one branch"))
        } else {
            Ok(ReNode::Alt(branches))
        }
    }

    fn parse_concat(&mut self) -> Result<ReNode, ()> {
        let mut nodes = Vec::new();
        while let Some(c) = self.peek() {
            if c == '|' || c == ')' {
                break;
            }
            nodes.push(self.parse_repeat()?);
        }
        Ok(match nodes.len() {
            0 => ReNode::Empty,
            1 => nodes.pop().expect("one node"),
            _ => ReNode::Concat(nodes),
        })
    }

    fn parse_repeat(&mut self) -> Result<ReNode, ()> {
        let mut node = self.parse_atom()?;
        loop {
            match self.peek() {
                Some('*') => {
                    self.bump();
                    self.skip_lazy();
                    node = ReNode::Star(Box::new(node));
                }
                Some('+') => {
                    self.bump();
                    self.skip_lazy();
                    node = ReNode::Plus(Box::new(node));
                }
                Some('?') => {
                    self.bump();
                    self.skip_lazy();
                    node = ReNode::Quest(Box::new(node));
                }
                Some('{') => {
                    let saved = self.pos;
                    match self.parse_bounds() {
                        Ok((min, max)) => {
                            self.skip_lazy();
                            node = expand_repeat(node, min, max)?;
                        }
                        Err(()) => {
                            // Not a valid quantifier: `{` is a
                            // literal in RE2 when it does not form
                            // a counted repetition.
                            self.pos = saved;
                            break;
                        }
                    }
                }
                _ => break,
            }
        }
        Ok(node)
    }

    /// Consumes a lazy suffix (`*?`, `+?`, `??`): greediness is
    /// irrelevant to an existence match.
    fn skip_lazy(&mut self) {
        if self.peek() == Some('?') {
            self.bump();
        }
    }

    fn parse_bounds(&mut self) -> Result<(usize, Option<usize>), ()> {
        // At '{'.
        self.bump();
        let min = self.parse_number()?;
        if self.peek() == Some('}') {
            self.bump();
            return Ok((min, Some(min)));
        }
        if self.bump() != Some(',') {
            return Err(());
        }
        if self.peek() == Some('}') {
            self.bump();
            return Ok((min, None));
        }
        let max = self.parse_number()?;
        if self.bump() != Some('}') || max < min {
            return Err(());
        }
        Ok((min, Some(max)))
    }

    fn parse_number(&mut self) -> Result<usize, ()> {
        let start = self.pos;
        let mut value: usize = 0;
        while let Some(c) = self.peek() {
            if !c.is_ascii_digit() {
                break;
            }
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add(c as usize - '0' as usize))
                .ok_or(())?;
            self.pos += 1;
        }
        if self.pos == start {
            Err(())
        } else {
            Ok(value)
        }
    }

    fn parse_atom(&mut self) -> Result<ReNode, ()> {
        match self.bump().ok_or(())? {
            '(' => {
                // `(?:...` non-capturing; named/flag groups are
                // outside the subset.
                if self.peek() == Some('?') {
                    self.bump();
                    if self.bump() != Some(':') {
                        return Err(());
                    }
                }
                let node = self.parse_alt()?;
                if self.bump() != Some(')') {
                    return Err(());
                }
                Ok(node)
            }
            '[' => self.parse_class().map(ReNode::Class),
            '.' => Ok(ReNode::AnyChar),
            '^' => Ok(ReNode::BeginText),
            '$' => Ok(ReNode::EndText),
            '\\' => self.parse_escape(),
            c => Ok(ReNode::Char(c)),
        }
    }

    fn parse_escape(&mut self) -> Result<ReNode, ()> {
        match self.bump().ok_or(())? {
            'd' => Ok(ReNode::Class(ReClass::single_kind(false, ReKind::Digit))),
            'D' => Ok(ReNode::Class(ReClass::single_kind(true, ReKind::Digit))),
            'w' => Ok(ReNode::Class(ReClass::single_kind(false, ReKind::Word))),
            'W' => Ok(ReNode::Class(ReClass::single_kind(true, ReKind::Word))),
            's' => Ok(ReNode::Class(ReClass::single_kind(false, ReKind::Space))),
            'S' => Ok(ReNode::Class(ReClass::single_kind(true, ReKind::Space))),
            'n' => Ok(ReNode::Char('\n')),
            't' => Ok(ReNode::Char('\t')),
            'r' => Ok(ReNode::Char('\r')),
            c => Ok(ReNode::Char(c)),
        }
    }

    fn parse_class(&mut self) -> Result<ReClass, ()> {
        let mut negated = false;
        if self.peek() == Some('^') {
            self.bump();
            negated = true;
        }
        let mut ranges = Vec::new();
        let mut kinds = Vec::new();
        let mut first = true;
        loop {
            let c = self.bump().ok_or(())?;
            if c == ']' && !first {
                break;
            }
            first = false;
            if c == '\\' {
                match self.bump().ok_or(())? {
                    'd' => kinds.push((false, ReKind::Digit)),
                    'D' => kinds.push((true, ReKind::Digit)),
                    'w' => kinds.push((false, ReKind::Word)),
                    'W' => kinds.push((true, ReKind::Word)),
                    's' => kinds.push((false, ReKind::Space)),
                    'S' => kinds.push((true, ReKind::Space)),
                    'n' => ranges.push(('\n', '\n')),
                    't' => ranges.push(('\t', '\t')),
                    'r' => ranges.push(('\r', '\r')),
                    other => ranges.push((other, other)),
                }
                continue;
            }
            // Range when '-' follows and is not the closer.
            if self.peek() == Some('-')
                && self
                    .chars
                    .get(self.pos + 1)
                    .is_some_and(|next| *next != ']')
            {
                self.bump();
                let hi = self.bump().ok_or(())?;
                let hi = if hi == '\\' {
                    match self.bump().ok_or(())? {
                        'n' => '\n',
                        't' => '\t',
                        'r' => '\r',
                        other => other,
                    }
                } else {
                    hi
                };
                if hi < c {
                    return Err(());
                }
                ranges.push((c, hi));
            } else {
                ranges.push((c, c));
            }
        }
        Ok(ReClass {
            negated,
            ranges,
            kinds,
        })
    }
}

/// Expands `{min,max}` repetition into copies (existence
/// semantics make sequential optional copies equivalent). Counts
/// are capped so a hostile pattern cannot blow up compilation.
fn expand_repeat(node: ReNode, min: usize, max: Option<usize>) -> Result<ReNode, ()> {
    const MAX_EXPANDED: usize = 200;
    if min > MAX_EXPANDED || max.is_some_and(|m| m > MAX_EXPANDED) {
        return Err(());
    }
    let mut nodes: Vec<ReNode> = Vec::new();
    for _ in 0..min {
        nodes.push(node.clone());
    }
    match max {
        None => nodes.push(ReNode::Star(Box::new(node))),
        Some(limit) => {
            for _ in min..limit {
                nodes.push(ReNode::Quest(Box::new(node.clone())));
            }
        }
    }
    Ok(match nodes.len() {
        0 => ReNode::Empty,
        1 => nodes.pop().expect("one node"),
        _ => ReNode::Concat(nodes),
    })
}

#[derive(Debug, Clone)]
enum ReInst {
    Char(char),
    AnyChar,
    Class(ReClass),
    BeginText,
    EndText,
    Split(usize, usize),
    Jmp(usize),
    Match,
}

struct ReCompiler {
    prog: Vec<ReInst>,
}

impl ReCompiler {
    fn emit(&mut self, node: &ReNode) {
        match node {
            ReNode::Empty => {}
            ReNode::Char(c) => self.prog.push(ReInst::Char(*c)),
            ReNode::AnyChar => self.prog.push(ReInst::AnyChar),
            ReNode::Class(class) => self.prog.push(ReInst::Class(class.clone())),
            ReNode::BeginText => self.prog.push(ReInst::BeginText),
            ReNode::EndText => self.prog.push(ReInst::EndText),
            ReNode::Concat(nodes) => {
                for node in nodes {
                    self.emit(node);
                }
            }
            ReNode::Alt(branches) => {
                // Chain of splits with jumps over later branches.
                let mut jmp_slots = Vec::new();
                for (i, branch) in branches.iter().enumerate() {
                    if i + 1 == branches.len() {
                        self.emit(branch);
                    } else {
                        let split_pos = self.prog.len();
                        self.prog.push(ReInst::Split(split_pos + 1, usize::MAX));
                        self.emit(branch);
                        let jmp_pos = self.prog.len();
                        self.prog.push(ReInst::Jmp(usize::MAX));
                        jmp_slots.push(jmp_pos);
                        let next_branch = self.prog.len();
                        self.prog[split_pos] = ReInst::Split(split_pos + 1, next_branch);
                    }
                }
                let end = self.prog.len();
                for slot in jmp_slots {
                    self.prog[slot] = ReInst::Jmp(end);
                }
            }
            ReNode::Star(inner) => {
                let split_pos = self.prog.len();
                self.prog.push(ReInst::Split(split_pos + 1, usize::MAX));
                self.emit(inner);
                self.prog.push(ReInst::Jmp(split_pos));
                let end = self.prog.len();
                self.prog[split_pos] = ReInst::Split(split_pos + 1, end);
            }
            ReNode::Plus(inner) => {
                let body = self.prog.len();
                self.emit(inner);
                self.prog.push(ReInst::Split(body, self.prog.len() + 1));
            }
            ReNode::Quest(inner) => {
                let split_pos = self.prog.len();
                self.prog.push(ReInst::Split(split_pos + 1, usize::MAX));
                self.emit(inner);
                let end = self.prog.len();
                self.prog[split_pos] = ReInst::Split(split_pos + 1, end);
            }
        }
    }
}

/// Thompson NFA simulation (Russ Cox's algorithm): unanchored
/// search by seeding the start state at every position.
fn re_vm(prog: &[ReInst], text: &[char]) -> bool {
    fn add_state(
        prog: &[ReInst],
        pc: usize,
        pos: usize,
        text_len: usize,
        list: &mut Vec<usize>,
        visited: &mut HashSet<usize>,
    ) {
        if !visited.insert(pc) {
            return;
        }
        match &prog[pc] {
            ReInst::Split(a, b) => {
                add_state(prog, *a, pos, text_len, list, visited);
                add_state(prog, *b, pos, text_len, list, visited);
            }
            ReInst::Jmp(target) => add_state(prog, *target, pos, text_len, list, visited),
            ReInst::BeginText => {
                if pos == 0 {
                    add_state(prog, pc + 1, pos, text_len, list, visited);
                }
            }
            ReInst::EndText => {
                if pos == text_len {
                    add_state(prog, pc + 1, pos, text_len, list, visited);
                }
            }
            _ => list.push(pc),
        }
    }

    let mut clist: Vec<usize> = Vec::new();
    let mut visited: HashSet<usize> = HashSet::new();
    for pos in 0..=text.len() {
        // Seed a fresh start state at each position (unanchored).
        let mut seed: Vec<usize> = Vec::new();
        let mut seed_visited: HashSet<usize> = HashSet::new();
        add_state(prog, 0, pos, text.len(), &mut seed, &mut seed_visited);
        for pc in seed {
            if visited.insert(pc) {
                clist.push(pc);
            }
        }
        if clist.iter().any(|pc| matches!(prog[*pc], ReInst::Match)) {
            return true;
        }
        if pos == text.len() {
            break;
        }
        let c = text[pos];
        let mut nlist: Vec<usize> = Vec::new();
        let mut nvisited: HashSet<usize> = HashSet::new();
        for pc in std::mem::take(&mut clist) {
            let matched = match &prog[pc] {
                ReInst::Char(want) => *want == c,
                ReInst::AnyChar => c != '\n',
                ReInst::Class(class) => class.matches(c),
                _ => false,
            };
            if matched {
                add_state(prog, pc + 1, pos + 1, text.len(), &mut nlist, &mut nvisited);
            }
        }
        clist = nlist;
        visited = nvisited;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    use crate::events;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-gate-{}-{tag}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn snapshot(hooks: Value) -> Value {
        json!({ "hooks": hooks })
    }

    #[cfg(unix)]
    async fn run_hook(
        snap: &Value,
        dir: &Path,
        tool_name: &str,
        input: Value,
    ) -> PreToolUseOutcome {
        let runner = HookRunner::from_snapshot(snap);
        let token = CancellationToken::new();
        runner
            .run_pre_tool_use_detailed("sess-1", tool_name, "call-1", input, dir, &token)
            .await
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_deny_json_blocks_with_reason() {
        let dir = temp_dir("deny");
        let snap = snapshot(json!({
            "PreToolUse": [
                {"command": "cat >/dev/null; echo '{\"decision\":\"deny\",\"reason\":\"nope\"}'"}
            ]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({"command": "ls"})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Deny(r) if r.contains("nope")),
            "expected Deny(nope), got {:?}",
            out.outcome
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_allow_json_proceeds_and_marks_hook_approved() {
        let dir = temp_dir("allow");
        let snap = snapshot(json!({
            "PreToolUse": [
                {"command": "echo '{\"decision\":\"allow\"}'"}
            ]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({"command": "ls"})).await;
        assert_eq!(out.outcome, HookOutcome::Allow);
        assert!(out.hook_approved, "explicit allow pre-approves: {out:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_payload_on_stdin_and_env_vars() {
        let dir = temp_dir("payload");
        let snap = snapshot(json!({
            "PreToolUse": [
                {"command": "cat > payload.json; printf '%s|%s|%s|%s' \"$CRUSH_TOOL_NAME\" \"$CRUSH_TOOL_INPUT_COMMAND\" \"$CRUSH_EVENT\" \"$CRUSH_SESSION_ID\" > env.txt"}
            ]
        }));
        let out = run_hook(
            &snap,
            &dir,
            "shell",
            json!({"command": "ls -la", "path": "/somewhere"}),
        )
        .await;
        assert_eq!(out.outcome, HookOutcome::Allow, "{out:?}");
        let payload: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join("payload.json")).expect("payload"),
        )
        .expect("payload parses");
        assert_eq!(payload["event"], "PreToolUse");
        assert_eq!(payload["hook_event_name"], "PreToolUse");
        assert_eq!(payload["session_id"], "sess-1");
        assert_eq!(payload["tool_name"], "shell");
        assert_eq!(payload["tool_use_id"], "call-1");
        assert_eq!(payload["tool_input"]["command"], "ls -la");
        assert_eq!(
            payload["cwd"].as_str(),
            Some(dir.display().to_string()).as_deref(),
            "cwd is the run dir"
        );
        let env = std::fs::read_to_string(dir.join("env.txt")).expect("env file");
        assert_eq!(env, "shell|ls -la|PreToolUse|sess-1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_exit2_denies_with_stderr_reason() {
        let dir = temp_dir("exit2");
        let snap = snapshot(json!({
            "PreToolUse": [{"command": "echo blocked-out >&2; exit 2"}]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Deny(r) if r.contains("blocked-out")),
            "expected Deny(stderr), got {:?}",
            out.outcome
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_exit49_halts_with_stderr_reason() {
        let dir = temp_dir("exit49");
        let snap = snapshot(json!({
            "PreToolUse": [{"command": "echo halt-reason >&2; exit 49"}]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Halt(r) if r.contains("halt-reason")),
            "expected Halt(stderr), got {:?}",
            out.outcome
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_timeout_is_no_opinion_and_returns_promptly() {
        // Go runner pin: a hook that times out (or is cancelled)
        // yields DecisionNone — the call proceeds to permission.
        let dir = temp_dir("timeout");
        let snap = snapshot(json!({
            "PreToolUse": [{"command": "sleep 30", "timeout": 1}]
        }));
        let started = std::time::Instant::now();
        let out = run_hook(&snap, &dir, "shell", json!({})).await;
        assert_eq!(out.outcome, HookOutcome::Allow, "{out:?}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "timeout hook must not hang: {:?}",
            started.elapsed()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_nonzero_exit_with_json_still_counts() {
        let dir = temp_dir("nonzero");
        let snap = snapshot(json!({
            "PreToolUse": [{"command": "echo '{\"decision\":\"deny\",\"reason\":\"jsondeny\"}'; exit 3"}]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Deny(r) if r.contains("jsondeny")),
            "got {:?}",
            out.outcome
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_claude_compat_block_and_continue_false() {
        let dir = temp_dir("claude");
        let snap_block = snapshot(json!({
            "PreToolUse": [{"command": "echo '{\"decision\":\"block\",\"reason\":\"cb\"}'"}]
        }));
        let out = run_hook(&snap_block, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Deny(r) if r.contains("cb")),
            "block maps to deny: {:?}",
            out.outcome
        );
        let snap_stop = snapshot(json!({
            "PreToolUse": [{"command": "echo '{\"continue\":false,\"stopReason\":\"stop-why\"}'"}]
        }));
        let out = run_hook(&snap_stop, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Halt(r) if r.contains("stop-why")),
            "continue:false maps to halt: {:?}",
            out.outcome
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_updated_input_shallow_merges() {
        let dir = temp_dir("rewrite");
        let snap = snapshot(json!({
            "PreToolUse": [{"command": "echo '{\"decision\":\"allow\",\"updated_input\":{\"command\":\"whoami\"}}'"}]
        }));
        let out = run_hook(&snap, &dir, "shell", json!({"command": "ls", "timeout": 5})).await;
        let merged = out.updated_input.expect("updated input present");
        assert_eq!(merged["command"], "whoami", "patch wins: {merged}");
        assert_eq!(merged["timeout"], 5, "other keys preserved: {merged}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn hook_matcher_filters_by_tool_name() {
        let dir = temp_dir("matcher");
        let snap = snapshot(json!({
            "PreToolUse": [
                {"command": "echo shell-only > shell.txt; echo '{\"decision\":\"deny\",\"reason\":\"shellno\"}'", "matcher": "^shell$"},
                {"command": "touch read.txt", "matcher": "^read$"}
            ]
        }));
        let out = run_hook(&snap, &dir, "read", json!({})).await;
        assert_eq!(out.outcome, HookOutcome::Allow, "{out:?}");
        assert!(dir.join("read.txt").exists(), "read hook ran");
        assert!(!dir.join("shell.txt").exists(), "shell hook filtered out");
        let out = run_hook(&snap, &dir, "shell", json!({})).await;
        assert!(
            matches!(&out.outcome, HookOutcome::Deny(r) if r.contains("shellno")),
            "got {:?}",
            out.outcome
        );
        assert!(dir.join("shell.txt").exists(), "shell hook ran");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn compact_hook_payload_carries_trigger_and_deny_blocks() {
        let dir = temp_dir("compactpayload");
        let snap = snapshot(json!({
            "PreCompact": [
                {"command": "cat > payload.json; echo '{\"decision\":\"deny\",\"reason\":\"no compact\"}'"}
            ]
        }));
        let runner = HookRunner::for_event(&snap, "PreCompact");
        let token = CancellationToken::new();
        let outcome = runner
            .run_lifecycle_event("PreCompact", "sess-9", "manual", &dir, &token)
            .await;
        assert!(
            matches!(&outcome, HookOutcome::Deny(r) if r.contains("no compact")),
            "deny blocks compaction: {outcome:?}"
        );
        let payload: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join("payload.json")).expect("payload"),
        )
        .expect("payload parses");
        assert_eq!(payload["event"], "PreCompact");
        assert_eq!(payload["hook_event_name"], "PreCompact");
        assert_eq!(payload["session_id"], "sess-9");
        assert_eq!(payload["trigger"], "manual", "trigger rides the payload");
        assert!(
            payload.get("tool_name").is_none(),
            "lifecycle events carry no tool fields: {payload}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hooks_for_event_reads_snapshot_variants() {
        // Exact, snake_case, and folded keys all resolve; malformed
        // entries are skipped.
        assert_eq!(
            HookRunner::hooks_for_event(
                &snapshot(json!({"PreToolUse": [{"command": "a"}]})),
                "PreToolUse"
            )
            .len(),
            1
        );
        assert_eq!(
            HookRunner::hooks_for_event(
                &snapshot(json!({"pre_tool_use": [{"command": "b", "timeout": 7}]})),
                "PreToolUse"
            )[0]
            .command,
            "b"
        );
        assert_eq!(
            HookRunner::hooks_for_event(
                &snapshot(json!({"PreToolUse": [{"name": "x"}]})),
                "PreToolUse"
            )
            .len(),
            0,
            "commandless entries are skipped"
        );
        let cfg = HookConfig {
            timeout_secs: 0,
            ..Default::default()
        };
        assert_eq!(cfg.timeout_duration(), Duration::from_secs(30));
    }

    #[test]
    fn hook_env_cwd_is_session_dir_project_dir_is_workspace_base() {
        // Go `BuildEnv(ev, dir, projectDir)`: the hook cwd is the
        // session working directory while `CRUSH_PROJECT_DIR`
        // (and its Claude mirror) stay the workspace base.
        let env = build_env(
            "s1",
            "shell",
            &serde_json::json!({}),
            Path::new("/ws/sub"),
            Path::new("/ws"),
        );
        let get = |key: &str| {
            env.iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
                .expect("env key present")
        };
        assert_eq!(get("CRUSH_CWD"), "/ws/sub");
        assert_eq!(get("CRUSH_PROJECT_DIR"), "/ws");
        assert_eq!(get("CLAUDE_PROJECT_DIR"), "/ws");
        assert_eq!(get("CRUSH_SESSION_ID"), "s1");
    }

    // --- PermissionBroker ---------------------------------------------------

    fn broker_with(mode: PermissionMode) -> (PermissionBroker, Broker, PathBuf) {
        let dir = temp_dir("broker");
        let broker = Broker::new();
        let pb = PermissionBroker::new("ws1", broker.clone(), dir.clone(), mode);
        (pb, broker, dir)
    }

    fn unsafe_req(session: &str) -> PermissionCheckReq {
        PermissionCheckReq {
            session_id: session.to_string(),
            tool_call_id: "call-1".to_string(),
            tool_name: "shell".to_string(),
            description: "run ls".to_string(),
            action: "execute".to_string(),
            params: json!({"command": "ls"}),
            path: ".".to_string(),
            danger: String::new(),
            grant_key: "ls".to_string(),
            safe: false,
            dangerous: false,
            hook_approved: false,
        }
    }

    /// Drains broker events until `pred` accepts or the deadline passes.
    async fn collect_until(
        sub: &mut crate::broker::Subscription,
        timeout: Duration,
        pred: impl Fn(&[crate::events::Payload]) -> bool,
    ) -> Vec<crate::events::Payload> {
        let mut out = Vec::new();
        let deadline = std::time::Instant::now() + timeout;
        while !pred(&out) {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, sub.recv()).await {
                Ok(Some(p)) => out.push(p),
                _ => break,
            }
        }
        out
    }

    fn payloads_of<'a>(events: &'a [crate::events::Payload], ty: &str) -> Vec<&'a Value> {
        events
            .iter()
            .filter(|e| e.payload_type == ty)
            .map(|e| &e.payload["payload"])
            .collect()
    }

    #[tokio::test]
    async fn sysadmin_allows_everything_without_prompt() {
        let (pb, broker, dir) = broker_with(PermissionMode::Sysadmin);
        let mut sub = broker.subscribe("ws1");
        let mut req = unsafe_req("s1");
        req.dangerous = true;
        let token = CancellationToken::new();
        let decision = pb.check(req, &token).await;
        assert_eq!(decision, GateDecision::Allow);
        assert_eq!(pb.pending_count(), 0);
        let events = collect_until(&mut sub, Duration::from_millis(50), |_| false).await;
        assert!(
            payloads_of(&events, events::payload_type::PERMISSION_REQUEST).is_empty(),
            "sysadmin must not prompt: {events:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn yolo_denies_dangerous_allows_rest_without_prompt() {
        let (pb, broker, dir) = broker_with(PermissionMode::Yolo);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let mut req = unsafe_req("s1");
        req.dangerous = true;
        req.description = "rm -rf /".to_string();
        let decision = pb.check(req, &token).await;
        assert!(
            matches!(&decision, GateDecision::Deny(r) if r.contains("yolo")),
            "yolo dangerous must deny naming yolo: {decision:?}"
        );
        let decision = pb.check(unsafe_req("s1"), &token).await;
        assert_eq!(decision, GateDecision::Allow);
        assert_eq!(pb.pending_count(), 0);
        let events = collect_until(&mut sub, Duration::from_millis(50), |_| false).await;
        assert!(
            payloads_of(&events, events::payload_type::PERMISSION_REQUEST).is_empty(),
            "yolo must not prompt: {events:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn normal_safe_and_hook_approved_allow_without_prompt() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let token = CancellationToken::new();
        let mut req = unsafe_req("s1");
        req.safe = true;
        assert_eq!(pb.check(req, &token).await, GateDecision::Allow);
        assert_eq!(pb.pending_count(), 0);

        let mut sub = broker.subscribe("ws1");
        let mut req = unsafe_req("s1");
        req.hook_approved = true;
        assert_eq!(pb.check(req, &token).await, GateDecision::Allow);
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_NOTIFICATION).is_empty()
        })
        .await;
        let notifs = payloads_of(&events, events::payload_type::PERMISSION_NOTIFICATION);
        assert!(
            notifs.iter().any(|n| n["granted"] == true),
            "hook approval publishes a granted notification: {notifs:?}"
        );
        assert!(
            payloads_of(&events, events::payload_type::PERMISSION_REQUEST).is_empty(),
            "hook approval must not prompt"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn normal_prompt_grant_allows_and_notifies() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(unsafe_req("s1"), &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        let requests = payloads_of(&events, events::payload_type::PERMISSION_REQUEST);
        assert_eq!(requests.len(), 1, "one prompt published: {events:?}");
        let id = requests[0]["id"].as_str().expect("request id").to_string();
        assert_eq!(requests[0]["session_id"], "s1");
        assert_eq!(requests[0]["tool_call_id"], "call-1");
        assert_eq!(pb2.pending_count(), 1);
        assert!(pb2.grant(&id), "grant resolves the pending request");
        let decision = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("check resolves")
            .expect("task ok");
        assert_eq!(decision, GateDecision::Allow);
        assert_eq!(pb2.pending_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn normal_prompt_deny_blocks() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(unsafe_req("s1"), &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        let id = payloads_of(&events, events::payload_type::PERMISSION_REQUEST)[0]["id"]
            .as_str()
            .expect("request id")
            .to_string();
        assert!(pb2.deny(&id));
        let decision = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("check resolves")
            .expect("task ok");
        assert!(
            matches!(&decision, GateDecision::DenyStopTurn(r) if r.contains("denied")),
            "prompt denial stops the turn: {decision:?}"
        );
        assert_eq!(pb2.pending_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn aborted_waiter_frees_pending_and_grant_fails() {
        // Go `defer Del` parity: aborting the waiting future must
        // free the pending entry so a later grant cannot resolve a
        // dead request, and the broker stays usable.
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(unsafe_req("s1"), &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        let id = payloads_of(&events, events::payload_type::PERMISSION_REQUEST)[0]["id"]
            .as_str()
            .expect("request id")
            .to_string();
        assert_eq!(pb2.pending_count(), 1, "prompt pending before abort");
        task.abort();
        let joined = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("aborted waiter joins without timing out");
        assert!(joined.is_err(), "aborted waiter joins as cancelled");
        assert_eq!(pb2.pending_count(), 0, "drop guard frees the prompt");
        assert!(
            !pb2.grant(&id),
            "late grant must not resolve a dead request"
        );
        // The broker is reusable afterwards.
        let mut req = unsafe_req("s1");
        req.safe = true;
        assert_eq!(pb2.check(req, &token).await, GateDecision::Allow);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn allowed_tools_skip_prompt_by_name_and_tool_action() {
        // Go `Request` allowlist: bare `tool` and `tool:action`
        // entries both allow without prompting; anything else
        // still prompts, and yolo-dangerous still refuses.
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        pb.set_allowed_tools(["shell".to_string()]);
        assert_eq!(
            pb.check(unsafe_req("s1"), &token).await,
            GateDecision::Allow,
            "bare tool name in allowed_tools skips the prompt"
        );
        assert_eq!(pb.pending_count(), 0);

        pb.set_allowed_tools(["write:execute".to_string()]);
        let mut req = unsafe_req("s1");
        req.tool_name = "write".to_string();
        assert_eq!(pb.check(req, &token).await, GateDecision::Allow);
        assert_eq!(pb.pending_count(), 0);

        // A non-matching action still prompts (then cancel).
        let mut req = unsafe_req("s1");
        req.tool_name = "write".to_string();
        req.action = "delete".to_string();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(req, &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        assert_eq!(
            payloads_of(&events, events::payload_type::PERMISSION_REQUEST).len(),
            1,
            "only the non-matching call prompts: {events:?}"
        );
        token.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cancel_while_pending_cancels_and_frees_prompt() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(unsafe_req("s1"), &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        let id = payloads_of(&events, events::payload_type::PERMISSION_REQUEST)[0]["id"]
            .as_str()
            .expect("request id")
            .to_string();
        token.cancel();
        let decision = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("check resolves after cancel")
            .expect("task ok");
        assert_eq!(decision, GateDecision::Cancelled);
        assert_eq!(pb2.pending_count(), 0, "prompt freed after cancel");
        assert!(!pb2.grant(&id), "late grant must not resolve");
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            payloads_of(evs, events::payload_type::PERMISSION_NOTIFICATION)
                .iter()
                .any(|n| n["cancelled"] == true)
        })
        .await;
        assert!(
            payloads_of(&events, events::payload_type::PERMISSION_NOTIFICATION)
                .iter()
                .any(|n| n["cancelled"] == true),
            "cancelled notification published: {events:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn session_grant_persistent_skips_later_prompt_same_key() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let pb2 = Arc::new(pb);
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(unsafe_req("s1"), &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        let id = payloads_of(&events, events::payload_type::PERMISSION_REQUEST)[0]["id"]
            .as_str()
            .expect("request id")
            .to_string();
        assert!(pb2.grant_persistent(&id));
        let decision = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("check resolves")
            .expect("task ok");
        assert_eq!(decision, GateDecision::Allow);

        // Same key again: allows immediately, never pending.
        let decision =
            tokio::time::timeout(Duration::from_secs(2), pb2.check(unsafe_req("s1"), &token))
                .await
                .expect("session grant must not prompt");
        assert_eq!(decision, GateDecision::Allow);
        assert_eq!(pb2.pending_count(), 0);

        // Different grant key (different program): prompts again.
        let mut other = unsafe_req("s1");
        other.grant_key = "sudo ls".to_string();
        let task = tokio::spawn({
            let pb = pb2.clone();
            let token = token.clone();
            async move { pb.check(other, &token).await }
        });
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_REQUEST).is_empty()
        })
        .await;
        assert_eq!(pb2.pending_count(), 1, "different key prompts: {events:?}");
        token.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn auto_approved_session_skips_prompt() {
        let (pb, _broker, dir) = broker_with(PermissionMode::Normal);
        pb.auto_approve_session("s1");
        let token = CancellationToken::new();
        let decision =
            tokio::time::timeout(Duration::from_secs(2), pb.check(unsafe_req("s1"), &token))
                .await
                .expect("auto-approve must not prompt");
        assert_eq!(decision, GateDecision::Allow);
        assert_eq!(pb.pending_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn set_mode_publishes_mode_changed_event() {
        let (pb, broker, dir) = broker_with(PermissionMode::Normal);
        let mut sub = broker.subscribe("ws1");
        pb.set_mode(PermissionMode::Yolo);
        assert_eq!(pb.mode(), PermissionMode::Yolo);
        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::PERMISSION_MODE_CHANGED).is_empty()
        })
        .await;
        let modes = payloads_of(&events, events::payload_type::PERMISSION_MODE_CHANGED);
        assert_eq!(modes.len(), 1, "one mode event: {events:?}");
        assert_eq!(modes[0]["mode"], "yolo");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mode_parse_roundtrip_and_unknown_is_normal() {
        assert_eq!(PermissionMode::parse("yolo"), PermissionMode::Yolo);
        assert_eq!(PermissionMode::parse("sysadmin"), PermissionMode::Sysadmin);
        assert_eq!(PermissionMode::parse("normal"), PermissionMode::Normal);
        assert_eq!(PermissionMode::parse("bogus"), PermissionMode::Normal);
        assert_eq!(PermissionMode::Yolo.as_str(), "yolo");
        assert_eq!(PermissionMode::Sysadmin.as_str(), "sysadmin");
        assert_eq!(PermissionMode::Normal.as_str(), "normal");
    }

    // --- Question broker ------------------------------------------------------

    fn question_request(text: &str) -> proto::QuestionRequest {
        proto::QuestionRequest {
            id: String::new(),
            session_id: "s1".to_string(),
            tool_call_id: "call-1".to_string(),
            questions: vec![proto::QuestionItem {
                id: String::new(),
                question_type: "single_choice".to_string(),
                label: "Database".to_string(),
                question: text.to_string(),
                description: String::new(),
                choices: vec![proto::QuestionChoice {
                    id: "PostgreSQL".to_string(),
                    label: "PostgreSQL".to_string(),
                    description: String::new(),
                }],
            }],
            confirm_title: String::new(),
            confirm_description: String::new(),
        }
    }

    /// Polls until the broker holds `count` pending batches.
    async fn wait_pending(qb: &QuestionBroker, count: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while qb.pending_count() != count {
            assert!(
                std::time::Instant::now() < deadline,
                "pending never reached {count} (at {})",
                qb.pending_count()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn question_answer_resolves_publishes_and_frees() {
        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let qb = Arc::new(QuestionBroker::new("ws1", broker));
        let token = CancellationToken::new();
        let ask_qb = qb.clone();
        let ask_token = token.clone();
        let handle = tokio::spawn(async move {
            ask_qb
                .ask(question_request("Which database?"), &ask_token)
                .await
        });
        wait_pending(&qb, 1).await;
        let pending = qb.pending();
        assert_eq!(pending.len(), 1);
        let batch_id = pending[0].id.clone();
        assert!(!batch_id.is_empty(), "id assigned: {pending:?}");
        assert!(!pending[0].questions[0].id.is_empty(), "{pending:?}");

        // Wrong id resolves nothing; the batch stays pending.
        assert!(!qb.answer("no-such-batch", Vec::new()));
        assert_eq!(qb.pending_count(), 1);

        assert!(qb.answer(
            &batch_id,
            vec![proto::QuestionResponse {
                question_id: pending[0].questions[0].id.clone(),
                selected_ids: vec!["PostgreSQL".to_string()],
                ..Default::default()
            }],
        ));
        assert!(!qb.answer(&batch_id, Vec::new()), "first resolver wins");
        let answers = handle.await.expect("ask task").expect("answered");
        assert_eq!(answers[0].selected_ids, vec!["PostgreSQL".to_string()]);
        assert_eq!(qb.pending_count(), 0);

        let events = collect_until(&mut sub, Duration::from_secs(2), |evs| {
            !payloads_of(evs, events::payload_type::QUESTION_REQUEST).is_empty()
                && !payloads_of(evs, events::payload_type::QUESTION_NOTIFICATION).is_empty()
        })
        .await;
        let requests = payloads_of(&events, events::payload_type::QUESTION_REQUEST);
        assert_eq!(requests[0]["id"], batch_id, "{requests:?}");
        assert_eq!(requests[0]["session_id"], "s1", "{requests:?}");
        let notifs = payloads_of(&events, events::payload_type::QUESTION_NOTIFICATION);
        assert_eq!(notifs[0]["batch_id"], batch_id, "{notifs:?}");
        assert_eq!(notifs[0]["session_id"], "s1", "{notifs:?}");
    }

    #[tokio::test]
    async fn question_cancel_resolves_cancelled() {
        let qb = Arc::new(QuestionBroker::new("ws1", Broker::new()));
        let token = CancellationToken::new();
        let ask_qb = qb.clone();
        let handle = tokio::spawn(async move {
            ask_qb
                .ask(question_request("Which database?"), &token)
                .await
        });
        wait_pending(&qb, 1).await;
        let batch_id = qb.pending()[0].id.clone();
        assert!(qb.cancel(&batch_id));
        assert!(!qb.cancel(&batch_id));
        let err = handle.await.expect("ask task").expect_err("cancelled");
        assert_eq!(err, QuestionAskError::Cancelled);
        assert_eq!(qb.pending_count(), 0);
    }

    #[tokio::test]
    async fn question_token_cancel_frees_pending_and_second_ask_works() {
        let qb = Arc::new(QuestionBroker::new("ws1", Broker::new()));
        let token = CancellationToken::new();
        let ask_qb = qb.clone();
        let ask_token = token.clone();
        let handle = tokio::spawn(async move {
            ask_qb
                .ask(question_request("Which database?"), &ask_token)
                .await
        });
        wait_pending(&qb, 1).await;
        token.cancel();
        let err = handle.await.expect("ask task").expect_err("token");
        assert_eq!(err, QuestionAskError::TokenCancelled);
        assert_eq!(err.to_string(), "context canceled");
        assert_eq!(qb.pending_count(), 0, "pending freed on token cancel");

        let token = CancellationToken::new();
        let ask_qb = qb.clone();
        let handle = tokio::spawn(async move {
            ask_qb
                .ask(question_request("Which database?"), &token)
                .await
        });
        wait_pending(&qb, 1).await;
        assert!(qb.answer(&qb.pending()[0].id.clone(), Vec::new()));
        assert!(handle.await.expect("ask task").is_ok());
    }

    #[tokio::test]
    async fn question_aborted_waiter_frees_pending() {
        let qb = Arc::new(QuestionBroker::new("ws1", Broker::new()));
        let token = CancellationToken::new();
        let ask_qb = qb.clone();
        let handle = tokio::spawn(async move {
            let _ = ask_qb
                .ask(question_request("Which database?"), &token)
                .await;
        });
        wait_pending(&qb, 1).await;
        handle.abort();
        // The drop guard frees the entry once the task unwinds.
        wait_pending(&qb, 0).await;
        assert!(!qb.answer("", Vec::new()), "nothing resolvable after abort");
    }

    #[tokio::test]
    async fn question_dropped_first_guard_does_not_free_reused_id() {
        // Go Ask compares pending-batch identity because an id may be
        // reused after resolution: dropping the first ask's guard
        // after a second ask took the same id must spare the second.
        use std::future::Future as _;
        let qb = QuestionBroker::new("ws1", Broker::new());
        let token = CancellationToken::new();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        let mut first = question_request("Which database?");
        first.id = "batch-fixed".to_string();
        let mut first_fut = Box::pin(qb.ask(first, &token));
        assert!(
            matches!(first_fut.as_mut().poll(&mut cx), std::task::Poll::Pending),
            "first ask pends"
        );
        assert_eq!(qb.pending_count(), 1);
        assert!(qb.answer("batch-fixed", Vec::new()), "first batch resolved");

        let mut second = question_request("Which database?");
        second.id = "batch-fixed".to_string();
        let mut second_fut = Box::pin(qb.ask(second, &token));
        assert!(
            matches!(second_fut.as_mut().poll(&mut cx), std::task::Poll::Pending),
            "second ask pends under the reused id"
        );
        assert_eq!(qb.pending_count(), 1);

        // The first future was never resumed after its answer, so its
        // guard drops only now — identity must spare the second batch.
        drop(first_fut);
        assert_eq!(qb.pending_count(), 1, "second batch survives first guard");

        assert!(
            qb.answer(
                "batch-fixed",
                vec![proto::QuestionResponse {
                    question_id: "q1".to_string(),
                    selected_ids: vec!["PostgreSQL".to_string()],
                    ..Default::default()
                }],
            ),
            "second batch still resolvable"
        );
        match second_fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(Ok(answers)) => {
                assert_eq!(answers[0].selected_ids, vec!["PostgreSQL".to_string()]);
            }
            other => panic!("second ask must resolve with answers, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn question_token_cancel_does_not_free_reused_id() {
        use std::future::Future as _;
        let qb = QuestionBroker::new("ws1", Broker::new());
        let token1 = CancellationToken::new();
        let token2 = CancellationToken::new();
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        let mut first = question_request("Which database?");
        first.id = "batch-fixed".to_string();
        let mut first_fut = Box::pin(qb.ask(first, &token1));
        assert!(
            matches!(first_fut.as_mut().poll(&mut cx), std::task::Poll::Pending),
            "first ask pends"
        );
        assert!(qb.answer("batch-fixed", Vec::new()), "first batch resolved");

        let mut second = question_request("Which database?");
        second.id = "batch-fixed".to_string();
        let mut second_fut = Box::pin(qb.ask(second, &token2));
        assert!(
            matches!(second_fut.as_mut().poll(&mut cx), std::task::Poll::Pending),
            "second ask pends under the reused id"
        );

        // Resume the first ask via its token (biased select prefers
        // the cancel branch): freeing must be identity-checked too.
        token1.cancel();
        match first_fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(Err(QuestionAskError::TokenCancelled)) => {}
            other => panic!("first ask must end token-cancelled, got {other:?}"),
        }
        assert_eq!(
            qb.pending_count(),
            1,
            "second batch survives first token cancel"
        );
        assert!(
            qb.answer("batch-fixed", Vec::new()),
            "second still resolvable"
        );
        assert!(
            matches!(
                second_fut.as_mut().poll(&mut cx),
                std::task::Poll::Ready(Ok(_))
            ),
            "second ask resolves"
        );
    }

    #[tokio::test]
    async fn question_empty_id_takes_only_sole_pending() {
        let qb = Arc::new(QuestionBroker::new("ws1", Broker::new()));
        let token = CancellationToken::new();
        let mut handles = Vec::new();
        for text in ["First?", "Second?"] {
            let ask_qb = qb.clone();
            let ask_token = token.clone();
            handles.push(tokio::spawn(async move {
                ask_qb.ask(question_request(text), &ask_token).await
            }));
        }
        wait_pending(&qb, 2).await;
        assert!(!qb.answer("", Vec::new()), "ambiguous with two pending");
        assert!(!qb.cancel(""), "ambiguous cancel takes none");
        let first_id = qb.pending()[0].id.clone();
        assert!(qb.cancel(&first_id));
        // Now sole pending: the empty id resolves it.
        assert!(qb.answer("", Vec::new()));
        assert_eq!(qb.pending_count(), 0);
        for handle in handles {
            let _ = handle.await;
        }
    }

    #[tokio::test]
    async fn question_ask_validation_and_confirm_defaults() {
        let qb = QuestionBroker::new("ws1", Broker::new());
        let token = CancellationToken::new();

        // Empty text (and empty label): the unnamed identifier.
        let mut no_text = question_request("");
        no_text.questions[0].label.clear();
        let err = qb.ask(no_text, &token).await.expect_err("empty text");
        assert_eq!(
            err,
            QuestionAskError::Message(
                "question 1: [unnamed question]: question text is required".to_string()
            )
        );
        assert_eq!(qb.pending_count(), 0);

        // Unknown type.
        let mut bad_type = question_request("Which database?");
        bad_type.questions[0].question_type = "bogus".to_string();
        let err = qb.ask(bad_type, &token).await.expect_err("bad type");
        assert_eq!(
            err,
            QuestionAskError::Message(
                "question 1: [Database]: unknown type \"bogus\" (must be yes_no, single_choice, multi_choice, or free_text)"
                    .to_string()
            )
        );

        // Two questions: confirm defaults land on the published batch.
        let qb = Arc::new(qb);
        let mut two = question_request("First?");
        let mut second = two.questions[0].clone();
        second.question = "Second?".to_string();
        two.questions.push(second);
        let ask_token = token.clone();
        let ask_qb = qb.clone();
        let handle = tokio::spawn(async move {
            let _ = ask_qb.ask(two, &ask_token).await;
            Ok::<(), QuestionAskError>(())
        });
        wait_pending(&qb, 1).await;
        let pending = qb.pending();
        assert_eq!(pending[0].confirm_title, "Ready to go?");
        assert_eq!(
            pending[0].confirm_description,
            "Review your answers above and confirm."
        );
        assert!(qb.cancel(&pending[0].id.clone()));
        let _ = handle.await;
    }

    #[test]
    fn go_quote_escapes_like_go() {
        assert_eq!(go_quote("plain"), "\"plain\"");
        assert_eq!(go_quote("say \"hi\""), "\"say \\\"hi\\\"\"");
        assert_eq!(go_quote("a\nb"), "\"a\\nb\"");
        assert_eq!(go_quote("back\\slash"), "\"back\\\\slash\"");
    }
}
