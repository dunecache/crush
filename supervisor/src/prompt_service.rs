//! Credential prompt relay service (pinentry + SSH askpass).
//!
//! Mirrors Go's `internal/pinentry/prompt.go` and
//! `internal/sshaskpass/prompt.go` prompt services:
//!
//! - One prompt is pending at a time per kind (Go's `turn` token plus
//!   single `pending`/`pendingID` slot, `prompt.go:100-106`); concurrent
//!   callers queue for their turn instead of failing. Responses are
//!   correlated by the pending request id.
//! - An empty request id is stamped with a fresh uuid; an empty kind
//!   defaults to `passphrase` (pinentry) or `password` (ssh). No
//!   timeout is built in: the wait ends on answer, cancel, or the
//!   caller's cancellation token (Go's `ctx.Done()` arms return
//!   `ctx.Err()` and publish a resolution notification so clients
//!   dismiss the stale dialog).
//! - The prompt request is published with must-deliver semantics
//!   (`pubsub.CreatedEvent`); the resolved secret is delivered only to
//!   the single waiting caller on a oneshot and is never published on
//!   the broker, logged, or `Debug`-formatted.
//! - `Respond`/`Cancel` resolve at most once: the pending slot is
//!   taken on resolve, so unknown, wrong, or duplicate ids answer
//!   `false` (the REST `{"resolved": false}`), and exactly one
//!   resolution notification is published per prompt. Notification
//!   inner types differ per service exactly as in Go: pinentry
//!   publishes `CreatedEvent` (`pinentry/prompt.go:194`, `:234`),
//!   sshaskpass publishes through `notify()` with `UpdatedEvent`
//!   (`sshaskpass/prompt.go:215-217`).
//!
//! Deliberate deviations from Go, both pinned by the wiring brief:
//!
//! - Go's `ErrNoPrompter` fast-fail (`prompt.go:153-155` pinentry,
//!   `:204-207` sshaskpass stamp) fires when the app fan-in has no
//!   subscriber. Rust publishes straight to the SSE broker (the
//!   supervisor *is* the fan-in), so there is no subscriber to count:
//!   prompts register server-side even with no SSE client connected
//!   and still resolve via REST. [`PinentryAnswerOutcome::NoPrompter`]
//!   / [`SSHAnswerOutcome::NoPrompter`] keep the Go outcome in the API
//!   type for parity; the Rust entry points never produce them.
//!   Producers that want Go's fallback gate sample
//!   [`PromptService::subscriber_count`] (or `Supervisor`'s
//!   `prompt_subscriber_count`) before calling in: zero subscribers
//!   at prompt time is the Go `ErrNoPrompter` condition.
//! - Go's services are process-global singletons
//!   (`DefaultPrompts()`), so a prompt raised in one workspace can be
//!   answered through any other workspace's route (the backend only
//!   checks the route workspace exists,
//!   `internal/backend/pinentry.go:12-17`). Rust mirrors the
//!   *resolution* reach (the REST handlers try every installed
//!   workspace's service) but scopes *registration and SSE publish*
//!   to the owning workspace's supervisor, whose broker Go's
//!   fan-in would otherwise broadcast across workspaces.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::sync::oneshot;

use crate::broker::Broker;
use crate::events;
use crate::proto::{
    PINENTRY_KIND_PASSPHRASE, PinentryPromptRequest, PinentryResolvedNotification,
    SSH_KIND_PASSWORD, SSHPromptRequest, SSHResolvedNotification,
};
use crate::supervisor::CancellationToken;
use crate::workspace::new_uuid;

/// How a pinentry prompt ended. Mirrors Go `pinentry.Prompts.Prompt`'s
/// returns (`prompt.go:150-202`): `(secret, nil)` on answer,
/// `ErrCancelled` on user cancel, `ctx.Err()` when the caller's
/// context ends, `ErrNoPrompter` with no listener (never produced by
/// the Rust entry points — see the module docs).
#[derive(Clone, PartialEq, Eq)]
pub enum PinentryAnswerOutcome {
    /// The user answered; the string is the credential. Redacted from
    /// `Debug` output.
    Secret(String),
    /// The user dismissed the prompt (Go `ErrCancelled`).
    Cancelled,
    /// The caller's token was cancelled while queued or pending (Go
    /// `ctx.Err()`; covers cancellation and deadlines alike).
    ContextCancelled,
    /// No listener could answer (Go `ErrNoPrompter`); reserved for
    /// parity — Rust prompts register server-side unconditionally.
    NoPrompter,
}

impl std::fmt::Debug for PinentryAnswerOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PinentryAnswerOutcome::Secret(_) => f.write_str("Secret(<redacted>)"),
            PinentryAnswerOutcome::Cancelled => f.write_str("Cancelled"),
            PinentryAnswerOutcome::ContextCancelled => f.write_str("ContextCancelled"),
            PinentryAnswerOutcome::NoPrompter => f.write_str("NoPrompter"),
        }
    }
}

/// How an SSH prompt ended. Mirrors Go `sshaskpass.Prompts.Prompt`'s
/// returns (`prompt.go:137-185`); see [`PinentryAnswerOutcome`] for
/// the variant-by-variant correspondence.
#[derive(Clone, PartialEq, Eq)]
pub enum SSHAnswerOutcome {
    /// The user answered (or confirmed with `"yes"`); the string is
    /// the credential. Redacted from `Debug` output.
    Secret(String),
    /// The user dismissed the prompt (Go `ErrCancelled`).
    Cancelled,
    /// The caller's token was cancelled while queued or pending (Go
    /// `ctx.Err()`).
    ContextCancelled,
    /// No listener could answer (Go `ErrNoPrompter`); reserved for
    /// parity — Rust prompts register server-side unconditionally.
    NoPrompter,
}

impl std::fmt::Debug for SSHAnswerOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SSHAnswerOutcome::Secret(_) => f.write_str("Secret(<redacted>)"),
            SSHAnswerOutcome::Cancelled => f.write_str("Cancelled"),
            SSHAnswerOutcome::ContextCancelled => f.write_str("ContextCancelled"),
            SSHAnswerOutcome::NoPrompter => f.write_str("NoPrompter"),
        }
    }
}

/// Resolution delivered to a waiting prompt by the answer/cancel
/// endpoints (the first resolver wins; see
/// [`PromptService::resolve_kind`]).
#[derive(Clone, PartialEq, Eq)]
enum PromptResolution {
    Secret(String),
    Cancelled,
}

impl std::fmt::Debug for PromptResolution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromptResolution::Secret(_) => f.write_str("Secret(<redacted>)"),
            PromptResolution::Cancelled => f.write_str("Cancelled"),
        }
    }
}

/// Internal prompt outcome shared by both kinds before conversion to
/// the public per-kind enums.
#[derive(Clone, PartialEq, Eq)]
enum PromptOutcome {
    Secret(String),
    Cancelled,
    ContextCancelled,
}

/// Which prompt service a slot belongs to; the two Go services keep
/// independent pending slots and turns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromptKind {
    Pinentry,
    Ssh,
}

struct PendingSlot {
    id: String,
    /// Per-insert generation: distinguishes a slot from a later slot
    /// reusing the same id (the identity check on drop/cancel, as in
    /// Go's pending-channel replacement).
    generation: u64,
    pinentry_request: Option<PinentryPromptRequest>,
    ssh_request: Option<SSHPromptRequest>,
    sender: oneshot::Sender<PromptResolution>,
}

#[derive(Default)]
struct PromptInner {
    pinentry: Option<PendingSlot>,
    ssh: Option<PendingSlot>,
    /// Live ssh notices (`Notice` touch warnings) by request id →
    /// generation. Notices take no pending slot and no turn; this map
    /// exists only so a dropped/aborted notice future can publish its
    /// dismissal notification exactly once (see `NoticeGuard`).
    notices: HashMap<String, u64>,
    next_generation: u64,
}

impl PromptInner {
    fn slot_mut(&mut self, kind: PromptKind) -> &mut Option<PendingSlot> {
        match kind {
            PromptKind::Pinentry => &mut self.pinentry,
            PromptKind::Ssh => &mut self.ssh,
        }
    }

    /// Removes the pending slot for `kind` only when it still carries
    /// `generation` — a slot since replaced under the same id survives
    /// its predecessor's cleanup (Go compares the pending channel for
    /// the same reason).
    fn take_if_mine(&mut self, kind: PromptKind, generation: u64) -> bool {
        let slot = self.slot_mut(kind);
        if slot.as_ref().is_some_and(|s| s.generation == generation) {
            slot.take();
            true
        } else {
            false
        }
    }

    /// Mints the next slot/notice generation (monotonic across kinds).
    fn mint_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        self.next_generation
    }

    /// Removes the live notice `id` only when it still carries
    /// `generation` (the identity check on drop/cancel; a notice
    /// re-registered under the same id survives its predecessor).
    fn take_notice_if_mine(&mut self, id: &str, generation: u64) -> bool {
        if self.notices.get(id) == Some(&generation) {
            self.notices.remove(id);
            true
        } else {
            false
        }
    }

    /// Removes and returns the pending slot for `kind` when its id
    /// matches `id`; unknown and wrong ids leave the slot untouched.
    fn take_if_id(&mut self, kind: PromptKind, id: &str) -> Option<PendingSlot> {
        let slot = self.slot_mut(kind);
        if slot.as_ref().is_some_and(|s| s.id == id) {
            slot.take()
        } else {
            None
        }
    }
}

/// Drop guard for one pending prompt, mirroring Go's deferred
/// pending-clear in `Prompt` (`prompt.go:178-183`): if the waiting
/// future is aborted or unwinds before a resolution or a token cancel
/// takes the slot, dropping the guard removes it — and, like Go's
/// `ctx.Done()` arm, publishes a resolution notification so clients
/// dismiss the stale dialog. Removal is identity-checked by
/// generation, and idempotent: the resolve/cancel paths take the slot
/// first, so the guard's later removal finds nothing and the single
/// notification stays single.
struct PromptPendingGuard {
    inner: Arc<Mutex<PromptInner>>,
    kind: PromptKind,
    id: String,
    generation: u64,
    notify: PromptNotifier,
}

/// Cloned handles a [`PromptPendingGuard`] needs to publish its
/// abandonment notification without holding the whole service.
#[derive(Clone)]
struct PromptNotifier {
    broker: Broker,
    workspace_id: String,
}

impl PromptNotifier {
    fn publish(&self, kind: PromptKind, id: &str) {
        let (payload_type, inner_type, value) = match kind {
            PromptKind::Pinentry => (
                events::payload_type::PINENTRY_PROMPT_NOTIFICATION,
                events::event_type::CREATED,
                serde_json::to_value(PinentryResolvedNotification {
                    request_id: id.to_string(),
                })
                .expect("pinentry notification serializes"),
            ),
            PromptKind::Ssh => (
                events::payload_type::SSH_PROMPT_NOTIFICATION,
                // Go sshaskpass notify() publishes UpdatedEvent.
                events::event_type::UPDATED,
                serde_json::to_value(SSHResolvedNotification {
                    request_id: id.to_string(),
                })
                .expect("ssh notification serializes"),
            ),
        };
        self.broker
            .publish(&self.workspace_id, payload_type, inner_type, value);
    }
}

impl Drop for PromptPendingGuard {
    fn drop(&mut self) {
        let removed = match self.inner.lock() {
            Ok(mut inner) => inner.take_if_mine(self.kind, self.generation),
            Err(poisoned) => poisoned
                .into_inner()
                .take_if_mine(self.kind, self.generation),
        };
        if removed {
            self.notify.publish(self.kind, &self.id);
        }
    }
}

/// Drop guard for one live ssh notice. Go's `Notice` has no such
/// hazard (it only exits via `ctx.Done()`, after which it notifies);
/// Rust callers can abort the holding task instead, so dropping this
/// guard without the token path having taken the notice publishes the
/// dismissal notification — exactly once, generation-checked like
/// [`PromptPendingGuard`]. The token path takes the notice first and
/// publishes itself, so the guard's later removal finds nothing.
struct NoticeGuard {
    inner: Arc<Mutex<PromptInner>>,
    id: String,
    generation: u64,
    notify: PromptNotifier,
}

impl Drop for NoticeGuard {
    fn drop(&mut self) {
        let removed = match self.inner.lock() {
            Ok(mut inner) => inner.take_notice_if_mine(&self.id, self.generation),
            Err(poisoned) => poisoned
                .into_inner()
                .take_notice_if_mine(&self.id, self.generation),
        };
        if removed {
            self.notify.publish(PromptKind::Ssh, &self.id);
        }
    }
}

/// The workspace's pinentry/ssh prompt relay: pending slots, turn
/// queues, and SSE publish/resolve wiring over the workspace broker.
/// One service serves one workspace supervisor (like
/// `PermissionBroker`/`QuestionBroker`); the REST handlers reach
/// across supervisors to mirror Go's global-singleton resolution
/// (see the module docs).
pub struct PromptService {
    workspace_id: String,
    broker: Broker,
    inner: Arc<Mutex<PromptInner>>,
    pinentry_turn: Arc<tokio::sync::Mutex<()>>,
    ssh_turn: Arc<tokio::sync::Mutex<()>>,
    /// Invoked after a pinentry prompt registers pending (the
    /// owning workspace's pinentry watcher poke, wired by
    /// `Supervisor::new`); `None` in isolated uses.
    pending_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl PromptService {
    /// Creates an empty service publishing to `workspace_id`'s broker
    /// namespace (the same `Broker` the supervisor's SSE handler
    /// subscribes).
    pub fn new(workspace_id: impl Into<String>, broker: Broker) -> Self {
        PromptService {
            workspace_id: workspace_id.into(),
            broker,
            inner: Arc::new(Mutex::new(PromptInner::default())),
            pinentry_turn: Arc::new(tokio::sync::Mutex::new(())),
            ssh_turn: Arc::new(tokio::sync::Mutex::new(())),
            pending_hook: Mutex::new(None),
        }
    }

    /// Installs the hook invoked right after a pinentry prompt
    /// registers pending (see the field docs). Replaces any prior
    /// hook.
    pub fn set_pending_hook(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self
            .pending_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(hook);
    }

    /// The workspace id this service publishes under.
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PromptInner> {
        // Recover a poisoned mutex the way the drop guards do: the
        // inner state stays structurally sound (slots are taken, never
        // partially mutated), so a panicked holder must not wedge the
        // service.
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Live SSE subscriptions on this workspace's broker namespace.
    ///
    /// Go's prompt services fast-fail with `ErrNoPrompter` when their
    /// broker has zero subscribers at prompt time
    /// (`pinentry/prompt.go:153-155`, `sshaskpass/prompt.go:204-207`),
    /// and callers fall back (plain GPG execution / clean abort). Rust
    /// registers prompts unconditionally (see the module docs), so
    /// this accessor is the gate a producer (T2 pinentry watcher, T3
    /// askpass) samples *before* calling `pinentry_prompt`/`ssh_prompt`
    /// when it wants Go's fallback semantics: zero here (the Rust
    /// condition — no live SSE subscriber on this workspace's broker,
    /// where Go counts its app fan-in subscription instead; spec
    /// residual D4) means map to [`PinentryAnswerOutcome::NoPrompter`] /
    /// [`SSHAnswerOutcome::NoPrompter`] without registering.
    pub fn subscriber_count(&self) -> usize {
        self.broker.subscriber_count(&self.workspace_id)
    }

    /// Whether any SSE client is subscribed to this workspace's
    /// prompts right now (see [`Self::subscriber_count`]).
    pub fn has_subscribers(&self) -> bool {
        self.subscriber_count() > 0
    }

    fn turn(&self, kind: PromptKind) -> &Arc<tokio::sync::Mutex<()>> {
        match kind {
            PromptKind::Pinentry => &self.pinentry_turn,
            PromptKind::Ssh => &self.ssh_turn,
        }
    }

    fn notifier(&self) -> PromptNotifier {
        PromptNotifier {
            broker: self.broker.clone(),
            workspace_id: self.workspace_id.clone(),
        }
    }

    /// Publishes the resolution notification for `kind`/`id`
    /// (pinentry `created`, ssh `updated` — see the module docs).
    fn publish_notification(&self, kind: PromptKind, id: &str) {
        self.notifier().publish(kind, id);
    }

    /// Shared prompt flow: queue for the turn, register the pending
    /// slot, must-deliver-publish the request, then wait on the
    /// oneshot raced against `token`. A token cancel while queued
    /// returns before anything is published (Go's turn-select
    /// `ctx.Done()` arm); a token cancel while pending publishes the
    /// resolution notification (Go's pending-select arm).
    #[allow(clippy::too_many_arguments)]
    async fn prompt_flow(
        &self,
        kind: PromptKind,
        id: String,
        pinentry_request: Option<PinentryPromptRequest>,
        ssh_request: Option<SSHPromptRequest>,
        payload_type: &str,
        request_value: Value,
        token: &CancellationToken,
    ) -> PromptOutcome {
        let (sender, mut receiver) = oneshot::channel::<PromptResolution>();
        // Go queues concurrent prompts on the turn token instead of
        // failing; a context death while queued returns ctx.Err()
        // with no publish and no notification.
        let _turn_guard = tokio::select! {
            biased;
            _ = token.cancelled() => return PromptOutcome::ContextCancelled,
            guard = self.turn(kind).lock() => guard,
        };
        let generation = {
            let mut inner = self.lock();
            let generation = inner.mint_generation();
            *inner.slot_mut(kind) = Some(PendingSlot {
                id: id.clone(),
                generation,
                pinentry_request,
                ssh_request,
                sender,
            });
            generation
        };
        // Pinentry-pending poke: the owning workspace's watcher must
        // not stay asleep on the closure-only activity signal when a
        // prompt registers between turns. Fired after the slot is
        // visible (lock released) and before the request publishes.
        if kind == PromptKind::Pinentry
            && let Some(hook) = self
                .pending_hook
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        {
            hook();
        }
        // Go's deferred pending-clear: an abort or panic unwinding
        // this future drops the guard, frees the slot, and notifies.
        let _pending_guard = PromptPendingGuard {
            inner: self.inner.clone(),
            kind,
            id: id.clone(),
            generation,
            notify: self.notifier(),
        };
        // Credential prompts are terminal events; losing one to a full
        // buffer would hang the GPG/ssh operation (Go
        // `PublishMustDeliver`).
        self.broker
            .publish_must_deliver(
                &self.workspace_id,
                payload_type,
                events::event_type::CREATED,
                request_value,
            )
            .await;
        tokio::select! {
            biased;
            _ = token.cancelled() => {
                // The biased token arm can win the poll after a REST
                // answer already took the slot and sent its resolution
                // (publishing the notification in `resolve_kind`).
                // Drain that delivery first: a `resolved: true` answer
                // is a hard delivery guarantee and must never be
                // discarded as a context cancellation.
                match receiver.try_recv() {
                    Ok(PromptResolution::Secret(secret)) => PromptOutcome::Secret(secret),
                    Ok(PromptResolution::Cancelled) => PromptOutcome::Cancelled,
                    Err(_) => {
                        // Taking the slot decides the cancel vs resolve
                        // race: only the winner publishes a notification.
                        if self.lock().take_if_mine(kind, generation) {
                            self.publish_notification(kind, &id);
                            PromptOutcome::ContextCancelled
                        } else {
                            // A resolver took the slot but has not sent
                            // yet (publish-then-send in `resolve_kind`);
                            // its send is imminent — await it instead of
                            // discarding the answer.
                            match (&mut receiver).await {
                                Ok(PromptResolution::Secret(secret)) => {
                                    PromptOutcome::Secret(secret)
                                }
                                Ok(PromptResolution::Cancelled) | Err(_) => {
                                    PromptOutcome::Cancelled
                                }
                            }
                        }
                    }
                }
            }
            resolution = &mut receiver => match resolution {
                Ok(PromptResolution::Secret(secret)) => PromptOutcome::Secret(secret),
                // A closed channel (sender dropped with the slot)
                // reads as a user cancellation, never an answer.
                Ok(PromptResolution::Cancelled) | Err(_) => PromptOutcome::Cancelled,
            },
        }
    }

    /// Publishes a pinentry credential request and blocks until the
    /// user answers, cancels, or `token` fires — mirroring Go
    /// `pinentry.Prompts.Prompt`. An empty `id` is stamped with a
    /// fresh uuid and an empty `kind` defaults to `passphrase`.
    pub async fn pinentry_prompt(
        &self,
        mut req: PinentryPromptRequest,
        token: &CancellationToken,
    ) -> PinentryAnswerOutcome {
        if req.id.is_empty() {
            req.id = new_uuid();
        }
        if req.kind.is_empty() {
            req.kind = PINENTRY_KIND_PASSPHRASE.to_string();
        }
        let value = serde_json::to_value(&req).expect("pinentry prompt serializes");
        match self
            .prompt_flow(
                PromptKind::Pinentry,
                req.id.clone(),
                Some(req),
                None,
                events::payload_type::PINENTRY_PROMPT_REQUEST,
                value,
                token,
            )
            .await
        {
            PromptOutcome::Secret(secret) => PinentryAnswerOutcome::Secret(secret),
            PromptOutcome::Cancelled => PinentryAnswerOutcome::Cancelled,
            PromptOutcome::ContextCancelled => PinentryAnswerOutcome::ContextCancelled,
        }
    }

    /// Publishes an SSH credential/confirmation request and blocks
    /// until the user answers, cancels, or `token` fires — mirroring
    /// Go `sshaskpass.Prompts.Prompt`. An empty `id` is stamped with a
    /// fresh uuid and an empty `kind` defaults to `password`.
    pub async fn ssh_prompt(
        &self,
        mut req: SSHPromptRequest,
        token: &CancellationToken,
    ) -> SSHAnswerOutcome {
        if req.id.is_empty() {
            req.id = new_uuid();
        }
        if req.kind.is_empty() {
            req.kind = SSH_KIND_PASSWORD.to_string();
        }
        let value = serde_json::to_value(&req).expect("ssh prompt serializes");
        match self
            .prompt_flow(
                PromptKind::Ssh,
                req.id.clone(),
                None,
                Some(req),
                events::payload_type::SSH_PROMPT_REQUEST,
                value,
                token,
            )
            .await
        {
            PromptOutcome::Secret(secret) => SSHAnswerOutcome::Secret(secret),
            PromptOutcome::Cancelled => SSHAnswerOutcome::Cancelled,
            PromptOutcome::ContextCancelled => SSHAnswerOutcome::ContextCancelled,
        }
    }

    /// Publishes an SSH request that needs no answer (a security key
    /// touch warning) and holds it until `token` fires, then publishes
    /// the resolution notification — mirroring Go
    /// `sshaskpass.Prompts.Notice`. Notices take no turn and no
    /// pending slot, so a pending touch never holds up (or is
    /// resolvable as) a credential prompt. The kind is *not*
    /// defaulted, exactly as in Go (`stamp` only assigns the id).
    /// Dropping/aborting this future without firing `token` first
    /// still publishes the dismissal notification exactly once (the
    /// `NoticeGuard` drop path).
    pub async fn ssh_notice(&self, mut req: SSHPromptRequest, token: &CancellationToken) {
        if req.id.is_empty() {
            req.id = new_uuid();
        }
        // Register before publishing so an abort at any later await
        // (including inside must-deliver) still dismisses the dialog
        // via `NoticeGuard`. Go needs no guard — `Notice` only exits
        // via `ctx.Done()` — but Rust callers may abort the task.
        let generation = {
            let mut inner = self.lock();
            let generation = inner.mint_generation();
            inner.notices.insert(req.id.clone(), generation);
            generation
        };
        let _notice_guard = NoticeGuard {
            inner: self.inner.clone(),
            id: req.id.clone(),
            generation,
            notify: self.notifier(),
        };
        let value = serde_json::to_value(&req).expect("ssh notice serializes");
        self.broker
            .publish_must_deliver(
                &self.workspace_id,
                events::payload_type::SSH_PROMPT_REQUEST,
                events::event_type::CREATED,
                value,
            )
            .await;
        token.cancelled().await;
        // Token path takes the notice and publishes itself; the
        // guard's drop afterwards finds nothing (exactly once).
        if self.lock().take_notice_if_mine(&req.id, generation) {
            self.publish_notification(PromptKind::Ssh, &req.id);
        }
    }

    /// Whether a pinentry prompt is currently awaiting an answer.
    /// The per-workspace pinentry watcher's activity probe samples
    /// this so polling stays awake while a prompt is active.
    pub fn has_pending_pinentry(&self) -> bool {
        self.lock().pinentry.is_some()
    }

    /// The pinentry prompt currently awaiting an answer, if any.
    pub fn pending_pinentry(&self) -> Option<PinentryPromptRequest> {
        self.lock()
            .pinentry
            .as_ref()
            .and_then(|slot| slot.pinentry_request.clone())
    }

    /// The SSH prompt currently awaiting an answer, if any.
    pub fn pending_ssh(&self) -> Option<SSHPromptRequest> {
        self.lock()
            .ssh
            .as_ref()
            .and_then(|slot| slot.ssh_request.clone())
    }

    /// Resolves the pending pinentry prompt with `secret`. Returns
    /// false when no prompt with that id is pending (unknown, wrong,
    /// or already-resolved id — Go `Respond`).
    pub fn answer_pinentry(&self, request_id: &str, secret: &str) -> bool {
        self.resolve_kind(
            PromptKind::Pinentry,
            request_id,
            PromptResolution::Secret(secret.to_string()),
        )
    }

    /// Dismisses the pending pinentry prompt. Returns false when no
    /// prompt with that id is pending (Go `Cancel`).
    pub fn cancel_pinentry(&self, request_id: &str) -> bool {
        self.resolve_kind(
            PromptKind::Pinentry,
            request_id,
            PromptResolution::Cancelled,
        )
    }

    /// Resolves the pending SSH prompt with `secret` (`"yes"` for
    /// confirmations). Returns false when no prompt with that id is
    /// pending (Go `Respond`).
    pub fn answer_ssh(&self, request_id: &str, secret: &str) -> bool {
        self.resolve_kind(
            PromptKind::Ssh,
            request_id,
            PromptResolution::Secret(secret.to_string()),
        )
    }

    /// Dismisses the pending SSH prompt. Returns false when no prompt
    /// with that id is pending (Go `Cancel`).
    pub fn cancel_ssh(&self, request_id: &str) -> bool {
        self.resolve_kind(PromptKind::Ssh, request_id, PromptResolution::Cancelled)
    }

    /// Takes the pending slot naming `request_id`, publishes its
    /// resolution notification, and delivers `resolution` to the
    /// waiting caller. The take decides the race: only the first
    /// resolver (answer, cancel, token cancel, or drop guard) wins,
    /// so exactly one notification is published per prompt and every
    /// later answer reports false.
    fn resolve_kind(
        &self,
        kind: PromptKind,
        request_id: &str,
        resolution: PromptResolution,
    ) -> bool {
        let slot = self.lock().take_if_id(kind, request_id);
        let Some(slot) = slot else {
            return false;
        };
        self.publish_notification(kind, &slot.id);
        let _ = slot.sender.send(resolution);
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::broker::Broker;
    use crate::events;
    use crate::proto::{
        PinentryAnswer, PinentryKey, PinentryPromptRequest, SSHAnswer, SSHPromptRequest,
    };
    use crate::supervisor::CancellationToken;

    use super::{PinentryAnswerOutcome, PromptService, SSHAnswerOutcome};

    fn service() -> (Arc<PromptService>, Broker) {
        let broker = Broker::new();
        (Arc::new(PromptService::new("ws1", broker.clone())), broker)
    }

    async fn recv_timeout(sub: &mut crate::broker::Subscription) -> crate::events::Payload {
        tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event within timeout")
            .expect("subscription open")
    }

    #[tokio::test]
    async fn prompt_service_pinentry_wire_shape_answer_and_notification() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: String::new(),
                        prompt: "Please enter the passphrase for your GPG key:".to_string(),
                        key: PinentryKey {
                            card_number: "D2760001240103040006123456780000".to_string(),
                            key_id: "ABC1234567890DEF".to_string(),
                            holder: "Test Key <test@example.com>".to_string(),
                            ..Default::default()
                        },
                        kind: String::new(),
                        retry_count: 1,
                        error: "bad passphrase".to_string(),
                        cache_key: String::new(),
                    },
                    &token,
                )
                .await
        });

        let ev = recv_timeout(&mut sub).await;
        assert_eq!(
            ev.payload_type,
            events::payload_type::PINENTRY_PROMPT_REQUEST
        );
        assert_eq!(ev.payload["type"], "created");
        let inner = &ev.payload["payload"];
        let id = inner["id"].as_str().expect("stamped id").to_string();
        assert!(!id.is_empty(), "empty id is stamped with a uuid: {inner}");
        assert_eq!(
            inner["prompt"],
            "Please enter the passphrase for your GPG key:"
        );
        assert_eq!(
            inner["kind"], "passphrase",
            "empty kind defaults to passphrase"
        );
        assert_eq!(
            inner["key"]["card_number"],
            "D2760001240103040006123456780000"
        );
        assert_eq!(inner["key"]["key_id"], "ABC1234567890DEF");
        assert_eq!(inner["key"]["holder"], "Test Key <test@example.com>");
        assert!(
            inner["key"].get("fingerprint").is_none(),
            "empty key fields omitted: {inner}"
        );
        assert_eq!(inner["retry_count"], 1);
        assert_eq!(inner["error"], "bad passphrase");
        assert!(
            inner.get("secret").is_none(),
            "no secret field on the wire: {inner}"
        );
        assert!(
            inner.get("session_id").is_none(),
            "proto wire drops session_id: {inner}"
        );

        assert!(svc.answer_pinentry(&id, "s3cret"), "first answer resolves");
        let outcome = handle.await.expect("prompt task");
        assert_eq!(outcome, PinentryAnswerOutcome::Secret("s3cret".to_string()));

        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::PINENTRY_PROMPT_NOTIFICATION
        );
        assert_eq!(notif.payload["type"], "created");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": id })
        );

        assert!(
            !svc.answer_pinentry(&id, "again"),
            "duplicate answer is a no-op"
        );
        assert!(!svc.cancel_pinentry(&id), "cancel after resolve is a no-op");
    }

    #[tokio::test]
    async fn prompt_service_ssh_wire_shape_and_cancel() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .ssh_prompt(
                    SSHPromptRequest {
                        id: "ssh-1".to_string(),
                        prompt: "user@host's password: ".to_string(),
                        key_info: "user@host".to_string(),
                        kind: String::new(),
                        title: "SSH Password".to_string(),
                        message: String::new(),
                    },
                    &token,
                )
                .await
        });

        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload_type, events::payload_type::SSH_PROMPT_REQUEST);
        assert_eq!(ev.payload["type"], "created");
        let inner = &ev.payload["payload"];
        assert_eq!(inner["id"], "ssh-1");
        assert_eq!(inner["prompt"], "user@host's password: ");
        assert_eq!(inner["key_info"], "user@host");
        assert_eq!(inner["kind"], "password", "empty kind defaults to password");
        assert_eq!(inner["title"], "SSH Password");
        assert!(
            inner.get("message").is_none(),
            "empty message omitted: {inner}"
        );
        assert!(
            inner.get("secret").is_none(),
            "no secret field on the wire: {inner}"
        );

        assert!(svc.cancel_ssh("ssh-1"), "cancel resolves");
        assert_eq!(
            handle.await.expect("prompt task"),
            SSHAnswerOutcome::Cancelled
        );

        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::SSH_PROMPT_NOTIFICATION
        );
        // Go sshaskpass notify() publishes UpdatedEvent (prompt.go:216).
        assert_eq!(notif.payload["type"], "updated");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "ssh-1" })
        );
        assert!(!svc.cancel_ssh("ssh-1"), "duplicate cancel is a no-op");
    }

    #[tokio::test]
    async fn prompt_service_unknown_and_wrong_ids_do_not_resolve() {
        let (svc, _broker) = service();
        assert!(!svc.answer_pinentry("nope", "x"), "unknown pinentry answer");
        assert!(!svc.cancel_pinentry("nope"), "unknown pinentry cancel");
        assert!(!svc.answer_ssh("nope", "x"), "unknown ssh answer");
        assert!(!svc.cancel_ssh("nope"), "unknown ssh cancel");

        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "p1".to_string(),
                        prompt: "unlock".to_string(),
                        ..Default::default()
                    },
                    &token,
                )
                .await
        });
        // Wait until registered.
        while svc.pending_pinentry().is_none() {
            tokio::task::yield_now().await;
        }
        assert!(
            !svc.answer_pinentry("wrong", "x"),
            "wrong id does not resolve"
        );
        assert!(
            !svc.answer_ssh("p1", "x"),
            "ssh answer does not resolve pinentry"
        );
        assert!(
            !svc.cancel_ssh("p1"),
            "ssh cancel does not resolve pinentry"
        );
        assert!(
            svc.pending_pinentry().is_some(),
            "still pending after wrong ids"
        );
        assert!(svc.answer_pinentry("p1", "pw"));
        assert_eq!(
            handle.await.expect("prompt task"),
            PinentryAnswerOutcome::Secret("pw".to_string())
        );
    }

    #[tokio::test]
    async fn prompt_service_token_cancel_publishes_notification() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "p1".to_string(),
                        prompt: "unlock".to_string(),
                        ..Default::default()
                    },
                    &task_token,
                )
                .await
        });
        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload["payload"]["id"], "p1");
        // Go: empty key struct still serializes (omitempty never omits
        // structs), so `key` is present as {}.
        assert_eq!(ev.payload["payload"]["key"], serde_json::json!({}));

        token.cancel();
        assert_eq!(
            handle.await.expect("prompt task"),
            PinentryAnswerOutcome::ContextCancelled
        );
        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::PINENTRY_PROMPT_NOTIFICATION
        );
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "p1" })
        );
        assert!(
            !svc.answer_pinentry("p1", "late"),
            "abandoned prompt cannot resolve"
        );
    }

    #[tokio::test]
    async fn prompt_service_queues_second_prompt_until_first_resolves() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let first_svc = svc.clone();
        let first_token = token.clone();
        let first = tokio::spawn(async move {
            first_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "first".to_string(),
                        prompt: "first".to_string(),
                        ..Default::default()
                    },
                    &first_token,
                )
                .await
        });
        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload["payload"]["id"], "first");

        let second_svc = svc.clone();
        let second_token = token.clone();
        let second = tokio::spawn(async move {
            second_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "second".to_string(),
                        prompt: "second".to_string(),
                        ..Default::default()
                    },
                    &second_token,
                )
                .await
        });
        // Go: only one prompt pending at a time; the second queues.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), sub.recv())
                .await
                .is_err(),
            "second prompt must not publish while first is pending"
        );
        assert!(svc.answer_pinentry("first", "one"));
        // The first prompt's resolution notification lands ahead of
        // the queued second request (published synchronously by the
        // answer, before the turn frees).
        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::PINENTRY_PROMPT_NOTIFICATION
        );
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "first" })
        );
        let ev2 = recv_timeout(&mut sub).await;
        assert_eq!(ev2.payload["payload"]["id"], "second");
        assert!(svc.answer_pinentry("second", "two"));
        assert_eq!(
            first.await.expect("first task"),
            PinentryAnswerOutcome::Secret("one".to_string())
        );
        assert_eq!(
            second.await.expect("second task"),
            PinentryAnswerOutcome::Secret("two".to_string())
        );
    }

    #[tokio::test]
    async fn prompt_service_token_cancel_while_queued_never_publishes() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let first_svc = svc.clone();
        let first_token = token.clone();
        let first = tokio::spawn(async move {
            first_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "first".to_string(),
                        prompt: "first".to_string(),
                        ..Default::default()
                    },
                    &first_token,
                )
                .await
        });
        let _ = recv_timeout(&mut sub).await;

        let queued_token = CancellationToken::new();
        let second_svc = svc.clone();
        let second_token = queued_token.clone();
        let second = tokio::spawn(async move {
            second_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "second".to_string(),
                        prompt: "second".to_string(),
                        ..Default::default()
                    },
                    &second_token,
                )
                .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        queued_token.cancel();
        assert_eq!(
            second.await.expect("second task"),
            PinentryAnswerOutcome::ContextCancelled,
            "queued cancel returns the context error (Go ctx.Err())"
        );
        assert!(svc.answer_pinentry("first", "one"));
        assert_eq!(
            first.await.expect("first task"),
            PinentryAnswerOutcome::Secret("one".to_string())
        );
        // Drain: only first's notification may arrive; never second's request.
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(30), sub.recv()).await {
            assert_ne!(
                ev.payload["payload"]["id"],
                serde_json::json!("second"),
                "queued-cancelled prompt must never publish: {ev:?}"
            );
            assert_ne!(
                ev.payload["payload"]["request_id"],
                serde_json::json!("second"),
                "queued-cancelled prompt must never notify: {ev:?}"
            );
        }
    }

    #[tokio::test]
    async fn prompt_service_no_sse_subscriber_still_resolves_via_rest() {
        // No broker subscription at all: the server-side registry slot
        // still accepts the prompt and REST-style answer resolves it.
        let (svc, _broker) = service();
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .ssh_prompt(
                    SSHPromptRequest {
                        id: "ssh-9".to_string(),
                        prompt: "pw:".to_string(),
                        ..Default::default()
                    },
                    &token,
                )
                .await
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.pending_ssh().is_none() {
            assert!(std::time::Instant::now() < deadline, "prompt registered");
            tokio::task::yield_now().await;
        }
        assert!(svc.answer_ssh("ssh-9", "hunter2"));
        assert_eq!(
            handle.await.expect("prompt task"),
            SSHAnswerOutcome::Secret("hunter2".to_string())
        );
    }

    #[tokio::test]
    async fn prompt_service_ssh_notice_notifies_on_token_end() {
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .ssh_notice(
                    SSHPromptRequest {
                        id: "touch-1".to_string(),
                        prompt: "Confirm user presence".to_string(),
                        kind: "touch".to_string(),
                        ..Default::default()
                    },
                    &task_token,
                )
                .await
        });
        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload_type, events::payload_type::SSH_PROMPT_REQUEST);
        assert_eq!(ev.payload["payload"]["id"], "touch-1");
        assert_eq!(ev.payload["payload"]["kind"], "touch");
        assert!(
            !svc.answer_ssh("touch-1", "yes"),
            "notices take no pending slot"
        );

        token.cancel();
        handle.await.expect("notice task");
        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::SSH_PROMPT_NOTIFICATION
        );
        assert_eq!(notif.payload["type"], "updated");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "touch-1" })
        );
    }

    #[tokio::test]
    async fn prompt_service_ssh_notice_abort_still_notifies_once() {
        // Aborting the holding task without cancelling the token must
        // still dismiss the touch dialog exactly once (NoticeGuard);
        // Go cannot hit this path (`Notice` only exits via ctx done).
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .ssh_notice(
                    SSHPromptRequest {
                        id: "touch-abort".to_string(),
                        prompt: "Confirm user presence".to_string(),
                        kind: "touch".to_string(),
                        ..Default::default()
                    },
                    &task_token,
                )
                .await
        });
        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload["payload"]["id"], "touch-abort");

        handle.abort();
        let joined = handle.await;
        assert!(joined.is_err(), "aborted notice task reports cancellation");

        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::SSH_PROMPT_NOTIFICATION
        );
        assert_eq!(notif.payload["type"], "updated");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "touch-abort" })
        );
        // Exactly once: no second dismissal follows.
        assert!(
            tokio::time::timeout(Duration::from_millis(50), sub.recv())
                .await
                .is_err(),
            "abort dismissal must publish exactly one notification"
        );
    }

    #[test]
    fn prompt_service_subscriber_count_tracks_broker_subscriptions() {
        // The Go `ErrNoPrompter` gate samples the subscriber count at
        // prompt time; T2 producers gate on this accessor (T1 itself
        // registers unconditionally).
        let (svc, broker) = service();
        assert_eq!(svc.subscriber_count(), 0, "no subscribers initially");
        assert!(!svc.has_subscribers());
        let sub = broker.subscribe("ws1");
        assert_eq!(svc.subscriber_count(), 1);
        assert!(svc.has_subscribers());
        let other = broker.subscribe("ws2");
        assert_eq!(
            svc.subscriber_count(),
            1,
            "other workspaces' subscriptions do not count"
        );
        drop(other);
        drop(sub);
        assert_eq!(
            svc.subscriber_count(),
            0,
            "dropped subscriptions stop counting"
        );
        assert!(!svc.has_subscribers());
    }

    #[tokio::test]
    async fn prompt_service_token_arm_drains_delivered_answer() {
        // Answer first (slot taken, resolution sent, notification
        // published), token second, with no await between them: the
        // biased token arm may win the next poll, but the delivered
        // secret must survive — `resolved: true` is a hard guarantee.
        let (svc, broker) = service();
        let mut sub = broker.subscribe("ws1");
        let token = CancellationToken::new();
        let task_svc = svc.clone();
        let task_token = token.clone();
        let handle = tokio::spawn(async move {
            task_svc
                .pinentry_prompt(
                    PinentryPromptRequest {
                        id: "drain-1".to_string(),
                        prompt: "unlock".to_string(),
                        ..Default::default()
                    },
                    &task_token,
                )
                .await
        });
        let ev = recv_timeout(&mut sub).await;
        assert_eq!(ev.payload["payload"]["id"], "drain-1");

        assert!(svc.answer_pinentry("drain-1", "pw"), "answer resolves");
        token.cancel();
        assert_eq!(
            handle.await.expect("prompt task"),
            PinentryAnswerOutcome::Secret("pw".to_string()),
            "delivered secret is drained, never discarded as cancelled"
        );
        // Exactly one notification (the resolver's); the drained
        // token arm must not publish a second.
        let notif = recv_timeout(&mut sub).await;
        assert_eq!(
            notif.payload_type,
            events::payload_type::PINENTRY_PROMPT_NOTIFICATION
        );
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "drain-1" })
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), sub.recv())
                .await
                .is_err(),
            "drained answer publishes no second notification"
        );
    }

    #[test]
    fn prompt_service_debug_redacts_secrets() {
        let answer = PinentryAnswer {
            request_id: "p1".to_string(),
            secret: "s3cret-value".to_string(),
        };
        let rendered = format!("{answer:?}");
        assert!(
            !rendered.contains("s3cret-value"),
            "PinentryAnswer debug leaks: {rendered}"
        );
        let rendered = format!(
            "{:?}",
            PinentryAnswerOutcome::Secret("s3cret-value".to_string())
        );
        assert!(
            !rendered.contains("s3cret-value"),
            "outcome debug leaks: {rendered}"
        );
        let rendered = format!("{:?}", SSHAnswerOutcome::Secret("s3cret-value".to_string()));
        assert!(
            !rendered.contains("s3cret-value"),
            "ssh outcome debug leaks: {rendered}"
        );
        let ssh_answer = SSHAnswer {
            request_id: "s1".to_string(),
            secret: "s3cret-value".to_string(),
        };
        let rendered = format!("{ssh_answer:?}");
        assert!(
            !rendered.contains("s3cret-value"),
            "SSHAnswer debug leaks: {rendered}"
        );
    }
}
