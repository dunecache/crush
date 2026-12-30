//! Pinentry terminal watcher: /proc-table polling + dialog / closing /
//! touch-pending state machine.
//!
//! Ports Go's `internal/pinentry/pinentry.go` + `proc.go` + `flavor.go`:
//! gpg-agent spawns the pinentry dialog itself (not a child of the shell
//! command), so the only reliable detection is watching the process
//! table while Crush runs shell commands (or a dialog/touch wait is in
//! flight). State changes publish as `pinentry_watcher` SSE events in
//! the exact Go `pinentry.Event` JSON shape.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::broker::Broker;
use crate::events;
use crate::proto::PinentryWatcherEvent;
use crate::supervisor::CancellationToken;

/// Go `defaultPollInterval` (100ms).
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Go `defaultReopenWindow` (300ms).
pub const DEFAULT_REOPEN_WINDOW: Duration = Duration::from_millis(300);
/// Go `defaultTouchGrace` (800ms).
pub const DEFAULT_TOUCH_GRACE: Duration = Duration::from_millis(800);
/// Go `defaultTouchMax` (3 minutes).
pub const DEFAULT_TOUCH_MAX: Duration = Duration::from_secs(180);

/// One process-table snapshot entry (Go `Proc`, `proc.go:33-41`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Proc {
    /// Process id.
    pub pid: i32,
    /// Basename of the process executable.
    pub name: String,
    /// Full executable path when the table provides one (macOS ps),
    /// empty otherwise.
    pub path: String,
}

/// How a pinentry program uses the terminal (Go `flavor`, `flavor.go`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    /// GUI flavor: draws its own window, never touches the terminal.
    Gui,
    /// ncurses flavor: owns the terminal, redraws on Ctrl-L.
    Curses,
    /// Line-based flavor: owns the terminal, Ctrl-L would corrupt input.
    Tty,
}

/// Parses `ps -eo pid=,comm=` output (Go `parsePS`, `proc.go:63-82`).
pub fn parse_ps(out: &str) -> Vec<Proc> {
    let mut procs = Vec::new();
    for line in out.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 2 {
            continue;
        }
        let Ok(pid) = fields[0].parse::<i32>() else {
            continue;
        };
        let comm = fields[1..].join(" ");
        let mut p = Proc {
            pid,
            name: path_base(&comm),
            path: String::new(),
        };
        if comm.contains('/') {
            p.path = comm;
        }
        procs.push(p);
    }
    procs
}

/// Go `path.Base` for our inputs (comm never ends in a slash except
/// the degenerate root case, which keeps the whole string).
fn path_base(s: &str) -> String {
    match Path::new(s).file_name() {
        Some(name) => name.to_string_lossy().into_owned(),
        None => s.to_string(),
    }
}

/// Sleep/recheck windows for the state machine (Go Service fields).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatcherConfig {
    pub poll_interval: Duration,
    pub reopen_window: Duration,
    pub touch_grace: Duration,
    pub touch_max: Duration,
}

impl Default for WatcherConfig {
    fn default() -> Self {
        WatcherConfig {
            poll_interval: DEFAULT_POLL_INTERVAL,
            reopen_window: DEFAULT_REOPEN_WINDOW,
            touch_grace: DEFAULT_TOUCH_GRACE,
            touch_max: DEFAULT_TOUCH_MAX,
        }
    }
}

/// Idle/dialog/closing (Go `watcherState`, `pinentry.go:49-58`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WatcherPhase {
    #[default]
    Idle,
    Dialog,
    Closing,
}

/// Pure state machine (Go `Service.tick` without the publish).
#[derive(Debug, Clone)]
pub struct WatcherState {
    phase: WatcherPhase,
    closing_at: Option<Instant>,
    gpg_wait: Option<Instant>,
    ctrl_l: bool,
    last: PinentryWatcherEvent,
    reopen_window: Duration,
    touch_grace: Duration,
    touch_max: Duration,
}

impl Default for WatcherState {
    fn default() -> Self {
        Self::new()
    }
}

fn elapsed(now: Instant, since: Instant) -> Duration {
    now.checked_duration_since(since).unwrap_or(Duration::ZERO)
}

impl WatcherState {
    pub fn new() -> Self {
        Self::with_windows(
            DEFAULT_REOPEN_WINDOW,
            DEFAULT_TOUCH_GRACE,
            DEFAULT_TOUCH_MAX,
        )
    }

    pub fn with_windows(
        reopen_window: Duration,
        touch_grace: Duration,
        touch_max: Duration,
    ) -> Self {
        WatcherState {
            phase: WatcherPhase::Idle,
            closing_at: None,
            gpg_wait: None,
            ctrl_l: false,
            last: PinentryWatcherEvent::default(),
            reopen_window,
            touch_grace,
            touch_max,
        }
    }

    pub fn phase(&self) -> WatcherPhase {
        self.phase
    }

    pub fn last(&self) -> PinentryWatcherEvent {
        self.last.clone()
    }

    /// Whether the loop must keep polling on internal state alone
    /// (Go: `state != stateIdle || !gpgWait.IsZero()`).
    pub fn is_busy(&self) -> bool {
        self.phase != WatcherPhase::Idle || self.gpg_wait.is_some()
    }

    /// Advances the machine with one snapshot (Go `tick`,
    /// `pinentry.go:205-265`); returns the event only when it changed
    /// vs the last published one.
    pub fn on_snapshot(&mut self, procs: &[Proc], now: Instant) -> Option<PinentryWatcherEvent> {
        let (pin, ctrl_l_new, gpg) = classify(procs);

        // `justReleased` marks the tick in which the handover is
        // released; a slow poll can expire the reopen window and the
        // touch grace in the same tick, and the release must still be
        // published on its own before any touch hint.
        let mut just_released = false;
        match self.phase {
            WatcherPhase::Idle => {
                if pin {
                    self.phase = WatcherPhase::Dialog;
                }
            }
            WatcherPhase::Dialog => {
                if !pin {
                    self.phase = WatcherPhase::Closing;
                    self.closing_at = Some(now);
                }
            }
            WatcherPhase::Closing => {
                if pin {
                    self.phase = WatcherPhase::Dialog;
                } else if self
                    .closing_at
                    .is_some_and(|at| elapsed(now, at) >= self.reopen_window)
                {
                    self.phase = WatcherPhase::Idle;
                    just_released = true;
                }
            }
        }

        if pin {
            self.ctrl_l = ctrl_l_new;
        }
        if self.phase == WatcherPhase::Idle {
            self.ctrl_l = false;
        }

        if !gpg {
            self.gpg_wait = None;
        } else if self.phase != WatcherPhase::Idle || self.gpg_wait.is_none() {
            // While a dialog is open (or may reopen), gpg waiting is
            // explained by the dialog itself: keep resetting the touch
            // clock so the grace starts when the last dialog closes.
            // When no dialog is involved, the clock starts at the
            // first gpg sighting.
            self.gpg_wait = Some(now);
        }

        let waiting = self.gpg_wait.is_some_and(|wait| {
            let waited = elapsed(now, wait);
            waited >= self.touch_grace && waited <= self.touch_max
        });
        let ev = PinentryWatcherEvent {
            active: self.phase != WatcherPhase::Idle,
            touch_pending: self.phase == WatcherPhase::Idle && !just_released && gpg && waiting,
            ctrl_l_redraw: self.phase != WatcherPhase::Idle && self.ctrl_l,
        };
        if ev != self.last {
            self.last = ev.clone();
            Some(ev)
        } else {
            None
        }
    }
}

/// GUI pinentry basenames (Go `guiPinentryNames`, `flavor.go:26-37`).
const GUI_PINENTRY_NAMES: [&str; 10] = [
    "pinentry-mac",
    "pinentry-qt",
    "pinentry-qt5",
    "pinentry-qt6",
    "pinentry-gnome3",
    "pinentry-gtk",
    "pinentry-gtk2",
    "pinentry-fltk",
    "pinentry-efl",
    "pinentry-w32",
];

/// Terminal pinentry basenames (Go `terminalPinentryNames`,
/// `proc.go:19-23`); GUI flavors are deliberately excluded by
/// `classify` before flavor resolution.
const TERMINAL_PINENTRY_NAMES: [&str; 3] = ["pinentry", "pinentry-curses", "pinentry-tty"];

/// Resolves a process's pinentry flavor (Go `resolveFlavor`,
/// `flavor.go:43-72`).
pub fn resolve_flavor(p: &Proc) -> Flavor {
    match p.name.as_str() {
        "pinentry-curses" => return Flavor::Curses,
        "pinentry-tty" => return Flavor::Tty,
        _ => {}
    }
    if GUI_PINENTRY_NAMES.contains(&p.name.as_str()) {
        return Flavor::Gui;
    }
    if let Some(target) = resolve_exe(p) {
        let base = Path::new(&target)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        match base.as_str() {
            "pinentry-curses" => return Flavor::Curses,
            "pinentry-tty" => return Flavor::Tty,
            _ => {}
        }
        if GUI_PINENTRY_NAMES.contains(&base.as_str()) {
            return Flavor::Gui;
        }
    }
    // A plain "pinentry" that does not resolve to a known flavor is
    // commonly the curses build itself (e.g. Homebrew).
    Flavor::Curses
}

/// Go `resolveExe` (`flavor.go:78-94`): the full path from the table
/// when present, else `/proc/<pid>/exe` (Linux/Android; the attempt
/// simply fails where `/proc` does not exist, as on macOS), following
/// symlinks via canonicalization.
fn resolve_exe(p: &Proc) -> Option<String> {
    let target = if !p.path.is_empty() {
        p.path.clone()
    } else if p.pid > 0 {
        format!("/proc/{}/exe", p.pid)
    } else {
        return None;
    };
    let resolved = std::fs::canonicalize(&target).ok()?;
    Some(resolved.to_string_lossy().into_owned())
}

/// Classifies a snapshot: (handover, ctrl_l, gpg) — Go `classify`
/// (`proc.go:89-109`). Note the preserved quirk: a TTY flavor never
/// clears a `ctrl_l` already set by a curses flavor in the same
/// snapshot.
pub fn classify(procs: &[Proc]) -> (bool, bool, bool) {
    let (mut handover, mut ctrl_l, mut gpg) = (false, false, false);
    for p in procs {
        if matches!(p.name.as_str(), "gpg" | "gpg2") {
            gpg = true;
        }
        if !TERMINAL_PINENTRY_NAMES.contains(&p.name.as_str()) {
            continue;
        }
        match resolve_flavor(p) {
            Flavor::Curses => {
                handover = true;
                ctrl_l = true;
            }
            Flavor::Tty => {
                handover = true;
            }
            Flavor::Gui => {}
        }
    }
    (handover, ctrl_l, gpg)
}

/// Process-table snapshot source (Go `Lister`).
pub type ListerFn = Arc<dyn Fn() -> Result<Vec<Proc>, String> + Send + Sync>;

/// Activity probe supplied by the owning supervisor (shell jobs /
/// pending prompts of this workspace).
pub type ActivityFn = Arc<dyn Fn() -> bool + Send + Sync>;

/// Production lister: `ps -eo pid=,comm=` (Go `psLister`,
/// `proc.go:48-57`). On non-Unix (Windows) it returns nothing, per
/// Go: pinentry flavors there are GUI programs.
#[cfg(unix)]
pub fn ps_lister() -> Result<Vec<Proc>, String> {
    use std::process::{Command, Stdio};
    let output = Command::new("ps")
        .args(["-eo", "pid=,comm="])
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("failed to list processes: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "failed to list processes: ps exited with {}",
            output.status
        ));
    }
    Ok(parse_ps(&String::from_utf8_lossy(&output.stdout)))
}

/// Non-Unix stub: no watcher processes to find (Go Windows parity).
#[cfg(not(unix))]
pub fn ps_lister() -> Result<Vec<Proc>, String> {
    Ok(Vec::new())
}

/// RAII tracked-command guard (Go `TrackCommand`'s returned func):
/// dropping (or `release`) decrements the tracked count exactly once.
pub struct TrackCommandGuard {
    watcher: PinentryWatcher,
    released: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for TrackCommandGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackCommandGuard")
            .field(
                "released",
                &self.released.load(std::sync::atomic::Ordering::SeqCst),
            )
            .finish_non_exhaustive()
    }
}

impl TrackCommandGuard {
    /// Marks the tracked command finished. Idempotent, like Go's
    /// `sync.Once`-wrapped returned func (`pinentry.go:138-147`).
    pub fn release(&self) {
        if !self
            .released
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let mut shared = self.watcher.lock_shared();
            shared.tracked = shared.tracked.saturating_sub(1);
        }
    }
}

impl Drop for TrackCommandGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct SharedState {
    state: WatcherState,
    tracked: usize,
}

struct RunningTask {
    handle: tokio::task::JoinHandle<()>,
    token: CancellationToken,
}

struct PinentryWatcherInner {
    workspace_id: String,
    broker: Broker,
    lister: ListerFn,
    activity: ActivityFn,
    config: WatcherConfig,
    shared: Mutex<SharedState>,
    wake: tokio::sync::Notify,
    running: Mutex<Option<RunningTask>>,
}

/// Per-workspace watcher service (one per supervisor; Go's
/// process-global `Service` adapted per workspace — see module docs).
#[derive(Clone)]
pub struct PinentryWatcher {
    inner: Arc<PinentryWatcherInner>,
}

impl std::fmt::Debug for PinentryWatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinentryWatcher")
            .field("workspace_id", &self.inner.workspace_id)
            .field("running", &self.is_running())
            .finish_non_exhaustive()
    }
}

impl PinentryWatcher {
    /// Watcher with the production ps lister, no external activity
    /// probe (tracked commands only), and Go's default windows.
    pub fn new(workspace_id: impl Into<String>, broker: Broker) -> Self {
        Self::with_config(
            workspace_id,
            broker,
            Arc::new(|| false),
            Arc::new(ps_lister),
            WatcherConfig::default(),
        )
    }

    /// Watcher with an injected activity probe, lister, and windows.
    pub fn with_config(
        workspace_id: impl Into<String>,
        broker: Broker,
        activity: ActivityFn,
        lister: ListerFn,
        config: WatcherConfig,
    ) -> Self {
        let state =
            WatcherState::with_windows(config.reopen_window, config.touch_grace, config.touch_max);
        PinentryWatcher {
            inner: Arc::new(PinentryWatcherInner {
                workspace_id: workspace_id.into(),
                broker,
                lister,
                activity,
                config,
                shared: Mutex::new(SharedState { state, tracked: 0 }),
                wake: tokio::sync::Notify::new(),
                running: Mutex::new(None),
            }),
        }
    }

    fn lock_shared(&self) -> std::sync::MutexGuard<'_, SharedState> {
        self.inner
            .shared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Marks the start of a shell command, keeping the watcher
    /// polling while it runs (Go `TrackCommand`).
    pub fn track_command(&self) -> TrackCommandGuard {
        self.lock_shared().tracked += 1;
        self.inner.wake.notify_one();
        TrackCommandGuard {
            watcher: self.clone(),
            released: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Number of tracked commands currently running.
    pub fn tracked_count(&self) -> usize {
        self.lock_shared().tracked
    }

    /// Wakes a sleeping watch loop so it re-samples activity on its
    /// next pass (production pokes: shell-job starts via the manager
    /// start hook, pinentry prompt registration). Harmless when the
    /// loop is already polling or not running (the Notify permit is
    /// consumed by the next idle wait).
    pub fn wake(&self) {
        self.inner.wake.notify_one();
    }

    /// Launches the watch loop under `token` (a child token is taken,
    /// so [`shutdown`](Self::shutdown) can stop this loop without
    /// cancelling the workspace). No-op when already running or when
    /// no tokio runtime is current (callers re-ensure on later passes,
    /// mirroring `ensure_channel_router`).
    pub fn start(&self, token: &CancellationToken) {
        let mut running = self
            .inner
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if running
            .as_ref()
            .is_some_and(|task| !task.handle.is_finished())
        {
            // Already running: poke so a dormant loop re-samples
            // activity now instead of waiting out its idle timeout.
            drop(running);
            self.wake();
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let child = token.child();
        let watcher = self.clone();
        let loop_token = child.clone();
        let join = handle.spawn(async move {
            watcher.run_loop(loop_token).await;
        });
        *running = Some(RunningTask {
            handle: join,
            token: child,
        });
    }

    /// Whether the watch loop is currently running.
    pub fn is_running(&self) -> bool {
        self.inner
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|task| !task.handle.is_finished())
    }

    /// Cancels the loop's own token and awaits its exit. Idempotent.
    pub async fn shutdown(&self) {
        let running = self
            .inner
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = running {
            task.token.cancel();
            let _ = task.handle.await;
        }
    }

    fn is_busy(&self) -> bool {
        let internal = {
            let shared = self.lock_shared();
            shared.tracked > 0 || shared.state.is_busy()
        };
        internal || (self.inner.activity)()
    }

    /// Go `loop` (`pinentry.go:174-201`): poll at `poll_interval`
    /// only while busy, sleep on the wake signal otherwise. The idle
    /// wait additionally times out after `poll_interval` and simply
    /// re-samples `is_busy` (no lister call while idle), so activity
    /// that starts without a poke (a closure-only signal flipping
    /// between turns) is noticed within one poll interval at most —
    /// defense in depth alongside the production pokes.
    async fn run_loop(self, token: CancellationToken) {
        loop {
            if token.is_cancelled() {
                break;
            }
            if !self.is_busy() {
                let notified = self.inner.wake.notified();
                tokio::pin!(notified);
                let _ = notified.as_mut().enable();
                if token.is_cancelled() {
                    break;
                }
                if self.is_busy() {
                    continue;
                }
                tokio::select! {
                    biased;
                    _ = token.cancelled() => break,
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(self.inner.config.poll_interval) => {}
                }
                continue;
            }

            tokio::select! {
                biased;
                _ = token.cancelled() => break,
                _ = tokio::time::sleep(self.inner.config.poll_interval) => {}
            }

            let lister = self.inner.lister.clone();
            let procs = match tokio::task::spawn_blocking(move || lister()).await {
                Ok(Ok(procs)) => procs,
                Ok(Err(_err)) => {
                    // Go logs at debug and skips the tick.
                    continue;
                }
                Err(_) => continue,
            };
            let changed = {
                let mut shared = self.lock_shared();
                shared.state.on_snapshot(&procs, Instant::now())
            };
            if let Some(ev) = changed {
                let value = serde_json::to_value(&ev).expect("pinentry watcher event serializes");
                self.inner
                    .broker
                    .publish_must_deliver(
                        &self.inner.workspace_id,
                        events::payload_type::PINENTRY_WATCHER,
                        events::event_type::UPDATED,
                        value,
                    )
                    .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn proc(pid: i32, name: &str) -> Proc {
        Proc {
            pid,
            name: name.to_string(),
            path: String::new(),
        }
    }

    fn test_state() -> WatcherState {
        WatcherState::with_windows(
            Duration::from_millis(300),
            Duration::from_millis(800),
            Duration::from_secs(180),
        )
    }

    fn tick_all(
        s: &mut WatcherState,
        start: Instant,
        procs: &[Proc],
        interval: Duration,
        n: usize,
    ) -> Instant {
        let mut now = start;
        for _ in 0..n {
            s.on_snapshot(procs, now);
            now += interval;
        }
        now
    }

    fn active_ctrl_l() -> PinentryWatcherEvent {
        PinentryWatcherEvent {
            active: true,
            touch_pending: false,
            ctrl_l_redraw: true,
        }
    }

    #[test]
    fn pinentry_watcher_parse_ps() {
        let out = "    1 /sbin/launchd\n  338 /usr/libexec/logd\n 1337 /opt/homebrew/bin/pinentry-curses\n 1442 gpg\n 2499 gpg-agent\n 3000 /usr/bin/Google Chrome Helper\nbad line here\n";
        let procs = parse_ps(out);
        assert_eq!(procs.len(), 6);
        assert_eq!(
            procs[0],
            Proc {
                pid: 1,
                name: "launchd".to_string(),
                path: "/sbin/launchd".to_string()
            }
        );
        assert_eq!(
            procs[2],
            Proc {
                pid: 1337,
                name: "pinentry-curses".to_string(),
                path: "/opt/homebrew/bin/pinentry-curses".to_string()
            }
        );
        // Bare names (Linux ps style) carry no path.
        assert_eq!(procs[3], proc(1442, "gpg"));
        // gpg-agent must not be confused with gpg.
        assert_eq!(procs[4], proc(2499, "gpg-agent"));
        // Commands with spaces keep the full remainder as their name.
        assert_eq!(
            procs[5],
            Proc {
                pid: 3000,
                name: "Google Chrome Helper".to_string(),
                path: "/usr/bin/Google Chrome Helper".to_string()
            }
        );
    }

    #[test]
    fn pinentry_watcher_classify() {
        let (handover, ctrl_l, gpg) = classify(&[proc(1, "pinentry-curses"), proc(2, "gpg")]);
        assert!(handover);
        assert!(ctrl_l);
        assert!(gpg);

        let (handover, ctrl_l, gpg) = classify(&[proc(1, "pinentry-tty")]);
        assert!(handover);
        assert!(
            !ctrl_l,
            "pinentry-tty reads raw bytes; Ctrl-L would corrupt the passphrase"
        );
        assert!(!gpg);

        // Nonexistent pid: exe resolution fails, plain pinentry
        // defaults to the curses behavior (Go row used pid 1).
        let (handover, ctrl_l, _) = classify(&[proc(999_999, "pinentry")]);
        assert!(handover);
        assert!(ctrl_l, "an unresolvable plain pinentry defaults to curses");

        // GUI flavors never need the terminal.
        let (handover, ctrl_l, gpg) = classify(&[proc(1, "pinentry-mac"), proc(2, "pinentry-qt")]);
        assert!(!handover);
        assert!(!ctrl_l);
        assert!(!gpg);

        // gpg-agent is not gpg.
        let (handover, ctrl_l, gpg) = classify(&[proc(1, "gpg-agent")]);
        assert!(!handover);
        assert!(!ctrl_l);
        assert!(!gpg);
    }

    #[test]
    fn pinentry_watcher_resolve_flavor_direct_names() {
        assert_eq!(resolve_flavor(&proc(1, "pinentry-curses")), Flavor::Curses);
        assert_eq!(resolve_flavor(&proc(1, "pinentry-tty")), Flavor::Tty);
        assert_eq!(resolve_flavor(&proc(1, "pinentry-mac")), Flavor::Gui);
        assert_eq!(resolve_flavor(&proc(999_999, "pinentry")), Flavor::Curses);
    }

    #[cfg(unix)]
    #[test]
    fn pinentry_watcher_resolve_flavor_symlinks() {
        let dir = std::env::temp_dir().join(format!(
            "crush-pinwatch-flavor-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let cleanup = |dir: &std::path::Path| {
            let _ = std::fs::remove_dir_all(dir);
        };

        // symlink to curses
        let real = dir.join("pinentry-curses");
        std::fs::write(&real, b"").expect("real curses");
        let link = dir.join("pinentry");
        std::os::unix::fs::symlink(&real, &link).expect("link curses");
        assert_eq!(
            resolve_flavor(&Proc {
                pid: 1,
                name: "pinentry".to_string(),
                path: link.to_string_lossy().into_owned(),
            }),
            Flavor::Curses
        );

        // alternatives chain to gui: pinentry -> alt-pinentry -> pinentry-qt
        let qt = dir.join("pinentry-qt");
        std::fs::write(&qt, b"").expect("real qt");
        let alt = dir.join("alt-pinentry");
        std::os::unix::fs::symlink(&qt, &alt).expect("alt link");
        let link2 = dir.join("pinentry-qt-link");
        std::os::unix::fs::symlink(&alt, &link2).expect("chain link");
        assert_eq!(
            resolve_flavor(&Proc {
                pid: 1,
                name: "pinentry".to_string(),
                path: link2.to_string_lossy().into_owned(),
            }),
            Flavor::Gui
        );

        // real binary defaults to curses
        let plain = dir.join("pinentry-real");
        std::fs::write(&plain, b"").expect("plain file");
        // A file literally named pinentry resolves to itself -> curses.
        let real_plain = dir.join("pinentry");
        let _ = std::fs::remove_file(&real_plain);
        std::fs::write(&real_plain, b"").expect("real plain");
        assert_eq!(
            resolve_flavor(&Proc {
                pid: 1,
                name: "pinentry".to_string(),
                path: real_plain.to_string_lossy().into_owned(),
            }),
            Flavor::Curses
        );
        cleanup(&dir);
    }

    #[test]
    fn pinentry_watcher_passphrase_flow() {
        let mut s = test_state();
        let mut now = Instant::now();
        let pin = vec![proc(10, "pinentry-curses"), proc(20, "gpg")];

        assert_eq!(s.on_snapshot(&pin, now), Some(active_ctrl_l()));
        // No change -> no event (dedup).
        assert_eq!(s.on_snapshot(&pin, now), None);

        // Dialog closes and gpg finishes: reopen window keeps handover.
        now += Duration::from_millis(100);
        assert_eq!(s.on_snapshot(&[], now), None);
        assert_eq!(s.last(), active_ctrl_l(), "reopen window keeps handover");

        let _ = tick_all(&mut s, now, &[], Duration::from_millis(100), 4);
        assert_eq!(s.last(), PinentryWatcherEvent::default());
        assert_eq!(s.phase(), WatcherPhase::Idle);
    }

    #[test]
    fn pinentry_watcher_dialog_reopen_debounce() {
        let mut s = test_state();
        let mut now = Instant::now();
        let pin = vec![proc(10, "pinentry")];

        assert_eq!(s.on_snapshot(&pin, now), Some(active_ctrl_l()));
        now += Duration::from_millis(100);
        assert_eq!(s.on_snapshot(&[], now), None);
        now += Duration::from_millis(100);
        assert_eq!(
            s.on_snapshot(&pin, now),
            None,
            "no release while a follow-up dialog opens"
        );
        assert_eq!(s.last(), active_ctrl_l());
        assert_eq!(s.phase(), WatcherPhase::Dialog);
    }

    #[cfg(unix)]
    #[test]
    fn pinentry_watcher_gui_pinentry_ignored() {
        let dir = std::env::temp_dir().join(format!(
            "crush-pinwatch-gui-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let real = dir.join("pinentry-mac");
        std::fs::write(&real, b"").expect("gui real");
        let link = dir.join("pinentry");
        std::os::unix::fs::symlink(&real, &link).expect("gui link");

        let mut s = test_state();
        let got = s.on_snapshot(
            &[Proc {
                pid: 10,
                name: "pinentry".to_string(),
                path: link.to_string_lossy().into_owned(),
            }],
            Instant::now(),
        );
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(got, None);
        assert_eq!(s.last(), PinentryWatcherEvent::default());
        assert_eq!(s.phase(), WatcherPhase::Idle);
    }

    #[test]
    fn pinentry_watcher_touch_after_passphrase() {
        let mut s = test_state();
        let mut now = Instant::now();
        let pin_and_gpg = vec![proc(10, "pinentry-curses"), proc(20, "gpg")];
        let gpg_only = vec![proc(20, "gpg")];

        assert_eq!(s.on_snapshot(&pin_and_gpg, now), Some(active_ctrl_l()));

        now += Duration::from_millis(100);
        assert_eq!(s.on_snapshot(&gpg_only, now), None);
        now = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 4);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent::default(),
            "handover released, touch hint still within grace"
        );

        let _ = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 10);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            }
        );

        assert_eq!(
            s.on_snapshot(&[], now),
            Some(PinentryWatcherEvent::default()),
            "touch happened, gpg exited: hint cleared"
        );
        assert_eq!(s.phase(), WatcherPhase::Idle);
    }

    #[test]
    fn pinentry_watcher_touch_with_cached_credentials() {
        let mut s = test_state();
        let now = Instant::now();
        let gpg_only = vec![proc(20, "gpg2")];

        let now = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 7);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent::default(),
            "no hint before grace"
        );

        let _ = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 2);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            }
        );
    }

    #[test]
    fn pinentry_watcher_touch_expiry() {
        let mut s = WatcherState::with_windows(
            Duration::from_millis(300),
            Duration::from_millis(100),
            Duration::from_millis(500),
        );
        let now = Instant::now();
        let gpg_only = vec![proc(20, "gpg")];

        let now = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 2);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            }
        );

        // Past the maximum wait, drop the hint.
        let _ = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 5);
        assert_eq!(s.last(), PinentryWatcherEvent::default());
    }

    #[test]
    fn pinentry_watcher_dialog_reappears_during_touch_wait() {
        let mut s = WatcherState::with_windows(
            Duration::from_millis(300),
            Duration::from_millis(100),
            Duration::from_secs(180),
        );
        let mut now = Instant::now();
        let gpg_only = vec![proc(20, "gpg")];
        let pin_and_gpg = vec![proc(10, "pinentry-tty"), proc(20, "gpg")];

        now = tick_all(&mut s, now, &gpg_only, Duration::from_millis(100), 2);
        assert_eq!(
            s.last(),
            PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            }
        );

        // Dialog appears: hand over, clear touch hint; tty has no Ctrl-L.
        assert_eq!(
            s.on_snapshot(&pin_and_gpg, now),
            Some(PinentryWatcherEvent {
                active: true,
                ..Default::default()
            })
        );
    }

    #[test]
    fn pinentry_watcher_release_precedes_touch_hint() {
        let mut s = WatcherState::with_windows(
            Duration::from_millis(100),
            Duration::from_millis(100),
            Duration::from_secs(180),
        );
        let mut now = Instant::now();
        let pin_and_gpg = vec![proc(10, "pinentry-curses"), proc(20, "gpg")];
        let gpg_only = vec![proc(20, "gpg")];

        assert_eq!(s.on_snapshot(&pin_and_gpg, now), Some(active_ctrl_l()));

        now += Duration::from_millis(20);
        assert_eq!(s.on_snapshot(&gpg_only, now), None);
        assert_eq!(s.last(), active_ctrl_l());

        // Slow poll: reopen window and touch grace expire in one tick;
        // the release must still publish on its own first.
        now += Duration::from_millis(300);
        assert_eq!(
            s.on_snapshot(&gpg_only, now),
            Some(PinentryWatcherEvent::default()),
            "release published even when grace expires in same tick"
        );

        assert_eq!(
            s.on_snapshot(&gpg_only, now + Duration::from_millis(20)),
            Some(PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            })
        );
    }

    #[test]
    fn pinentry_watcher_track_command() {
        let watcher = PinentryWatcher::new("ws1", Broker::new());
        let guard = watcher.track_command();
        assert_eq!(watcher.tracked_count(), 1);
        guard.release();
        assert_eq!(watcher.tracked_count(), 0);
        // Idempotent release (Go sync.Once parity).
        guard.release();
        assert_eq!(watcher.tracked_count(), 0);
        drop(guard);
        assert_eq!(watcher.tracked_count(), 0);
    }

    #[test]
    fn pinentry_watcher_wire_shape() {
        let v = serde_json::to_value(active_ctrl_l()).expect("ser");
        assert_eq!(
            v,
            serde_json::json!({"active": true, "touch_pending": false, "ctrl_l_redraw": true})
        );
        let v = serde_json::to_value(PinentryWatcherEvent {
            touch_pending: true,
            ..Default::default()
        })
        .expect("ser");
        assert_eq!(
            v,
            serde_json::json!({"active": false, "touch_pending": true})
        );
        let v = serde_json::to_value(PinentryWatcherEvent::default()).expect("ser");
        assert_eq!(
            v,
            serde_json::json!({"active": false, "touch_pending": false})
        );
    }

    fn watcher_with(
        broker: Broker,
        activity: ActivityFn,
        lister: ListerFn,
        config: WatcherConfig,
    ) -> PinentryWatcher {
        PinentryWatcher::with_config("ws1", broker, activity, lister, config)
    }

    #[tokio::test]
    async fn pinentry_watcher_publishes_on_start() {
        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let lister: ListerFn = Arc::new(move || {
            let n = calls2.fetch_add(1, Ordering::SeqCst);
            if n > 2 {
                Ok(vec![proc(10, "pinentry-curses")])
            } else {
                Ok(Vec::new())
            }
        });
        let watcher = watcher_with(
            broker.clone(),
            Arc::new(|| false),
            lister,
            WatcherConfig {
                poll_interval: Duration::from_millis(5),
                ..WatcherConfig::default()
            },
        );
        let token = CancellationToken::new();
        watcher.start(&token);
        let _guard = watcher.track_command();

        let payload = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("pinentry event arrives")
            .expect("subscription open");
        assert_eq!(payload.payload_type, events::payload_type::PINENTRY_WATCHER);
        assert_eq!(payload.payload["type"], "updated");
        assert_eq!(
            serde_json::from_value::<PinentryWatcherEvent>(payload.payload["payload"].clone())
                .expect("inner decodes"),
            active_ctrl_l()
        );
        watcher.shutdown().await;
    }

    #[tokio::test]
    async fn pinentry_watcher_sleeps_without_activity() {
        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let lister: ListerFn = Arc::new(|| Ok(vec![proc(10, "pinentry-curses")]));
        let watcher = watcher_with(
            broker.clone(),
            Arc::new(|| false),
            lister,
            WatcherConfig {
                poll_interval: Duration::from_millis(1),
                ..WatcherConfig::default()
            },
        );
        let token = CancellationToken::new();
        watcher.start(&token);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), sub.recv())
                .await
                .is_err(),
            "no event without tracked commands / activity"
        );

        let _guard = watcher.track_command();
        let payload = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event after track")
            .expect("subscription open");
        assert_eq!(
            serde_json::from_value::<PinentryWatcherEvent>(payload.payload["payload"].clone())
                .expect("inner decodes"),
            active_ctrl_l()
        );
        watcher.shutdown().await;
    }

    #[tokio::test]
    async fn pinentry_watcher_activity_flip_wakes_dormant_watcher_without_poke() {
        // C1 regression: the watcher is proven dormant (no event, no
        // lister call would publish), then the activity closure flips
        // with NO poke of any kind — no track_command, no wake() —
        // and the dialog snapshot must still publish, bounded by the
        // idle re-sample timeout (<= poll_interval) plus one poll.
        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let active = Arc::new(AtomicBool::new(false));
        let active2 = active.clone();
        let activity: ActivityFn = Arc::new(move || active2.load(Ordering::SeqCst));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let lister: ListerFn = Arc::new(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Ok(vec![proc(10, "pinentry-tty")])
        });
        let watcher = watcher_with(
            broker.clone(),
            activity,
            lister,
            WatcherConfig {
                poll_interval: Duration::from_millis(5),
                ..WatcherConfig::default()
            },
        );
        let token = CancellationToken::new();
        watcher.start(&token);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), sub.recv())
                .await
                .is_err(),
            "idle watcher stays asleep"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "dormant watcher must not call the lister while idle"
        );

        // NO poke: neither track_command() nor wake().
        active.store(true, Ordering::SeqCst);
        let payload = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event after activity flip, no poke")
            .expect("subscription open");
        assert_eq!(
            serde_json::from_value::<PinentryWatcherEvent>(payload.payload["payload"].clone())
                .expect("inner decodes"),
            PinentryWatcherEvent {
                active: true,
                ..Default::default()
            }
        );
        watcher.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pinentry_watcher_manager_job_start_wakes_dormant_watcher() {
        // C1 production-path regression: dormant watcher (proven by
        // zero lister calls), then a real background-manager job
        // starts for this workspace — the exact signal the shell
        // tool / bang / background paths produce — with no manual
        // poke from the test. The manager start hook wired the way
        // `Supervisor::new` wires it fires the wake; the bounded
        // idle re-sample is the backstop.
        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let manager = Arc::new(crate::background::BackgroundShellManager::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let lister: ListerFn = Arc::new(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Ok(vec![proc(10, "pinentry-curses")])
        });
        let activity_manager = manager.clone();
        let activity: ActivityFn =
            Arc::new(move || activity_manager.running_count_for_owner("ws1") > 0);
        let watcher = watcher_with(
            broker.clone(),
            activity,
            lister,
            WatcherConfig {
                poll_interval: Duration::from_millis(5),
                ..WatcherConfig::default()
            },
        );
        // Same registration `Supervisor::new` performs.
        let watcher_for_hook = watcher.clone();
        manager.register_start_hook("ws1", Arc::new(move || watcher_for_hook.wake()));

        let token = CancellationToken::new();
        watcher.start(&token);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "watcher proven dormant before the job starts"
        );

        let dir = std::env::temp_dir().join(format!(
            "crush-pinwatch-job-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        // Production signal only: a manager job for ws1. No
        // track_command, no watcher.wake() from the test.
        let job = manager
            .start("ws1", &dir, &crate::shell::sigint_default_sleep(30), "", 50)
            .expect("start job");

        let payload = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event after manager job start, no manual poke")
            .expect("subscription open");
        assert_eq!(payload.payload_type, events::payload_type::PINENTRY_WATCHER);
        assert_eq!(
            serde_json::from_value::<PinentryWatcherEvent>(payload.payload["payload"].clone())
                .expect("inner decodes"),
            active_ctrl_l()
        );

        manager
            .kill(job.id(), crate::background::KILL_WAIT_TIMEOUT)
            .await
            .expect("kill job");
        watcher.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pinentry_watcher_stops_cleanly_on_cancel() {
        let broker = Broker::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let lister: ListerFn = Arc::new(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Ok(vec![proc(10, "pinentry-curses")])
        });
        let watcher = watcher_with(
            broker,
            Arc::new(|| false),
            lister,
            WatcherConfig {
                poll_interval: Duration::from_millis(1),
                ..WatcherConfig::default()
            },
        );
        let token = CancellationToken::new();
        watcher.start(&token);
        // Starting twice is a no-op (one poller).
        watcher.start(&token);
        let _guard = watcher.track_command();

        // Wait until polling actually happens.
        let deadline = Instant::now() + Duration::from_secs(5);
        while calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            calls.load(Ordering::SeqCst) > 0,
            "watcher must poll while tracked"
        );

        // Teardown is the token alone (the `cancel_all` path cancels
        // the workspace token): the loop must exit and polling must
        // freeze WITHOUT watcher.shutdown() being called first.
        token.cancel();
        let deadline = Instant::now() + Duration::from_secs(5);
        while watcher.is_running() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            !watcher.is_running(),
            "loop must exit on token cancel alone"
        );
        let settled = calls.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            settled,
            "no leaked poller after token cancel"
        );
        // Hygiene only: reap the finished handle. Every assertion
        // above already passed without it.
        watcher.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pinentry_watcher_detects_real_process() {
        // Probe: this platform's ps must surface our own process via
        // ps_lister; otherwise skip (Go skips on Windows likewise).
        let Ok(procs) = ps_lister() else {
            return;
        };
        let me = std::process::id() as i32;
        if !procs.iter().any(|p| p.pid == me) {
            return;
        }
        // Build a tiny argv0-independent sleeper (a copied `sleep`
        // may be a multicall binary that dispatches on argv0 and
        // exits as an unknown applet under a fake name).
        let Some(rustc) = find_on_path("rustc") else {
            return;
        };
        let dir = std::env::temp_dir().join(format!(
            "crush-pinwatch-real-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let src = dir.join("fakeproc.rs");
        std::fs::write(
            &src,
            "fn main() { std::thread::sleep(std::time::Duration::from_secs(30)); }\n",
        )
        .expect("write fake source");
        let fake_pin = dir.join("pinentry-curses");
        let built = std::process::Command::new(&rustc)
            .args(["-O", "-o"])
            .arg(&fake_pin)
            .arg(&src)
            .output()
            .expect("run rustc");
        if !built.status.success() {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        let fake_gpg = dir.join("gpg");
        std::fs::copy(&fake_pin, &fake_gpg).expect("copy gpg");
        make_executable(&fake_pin);
        make_executable(&fake_gpg);

        let broker = Broker::new();
        let mut sub = broker.subscribe("ws1");
        let watcher = watcher_with(
            broker.clone(),
            Arc::new(|| false),
            Arc::new(ps_lister),
            WatcherConfig {
                poll_interval: Duration::from_millis(20),
                reopen_window: Duration::from_millis(50),
                touch_grace: Duration::from_millis(100),
                touch_max: Duration::from_secs(180),
            },
        );
        let token = CancellationToken::new();
        watcher.start(&token);
        let _guard = watcher.track_command();

        let mut gpg_cmd = std::process::Command::new(&fake_gpg)
            .arg("30")
            .spawn()
            .expect("spawn fake gpg");
        let mut pin_cmd = std::process::Command::new(&fake_pin)
            .arg("30")
            .spawn()
            .expect("spawn fake pinentry");

        async fn expect_event(sub: &mut crate::broker::Subscription, want: PinentryWatcherEvent) {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let payload = tokio::time::timeout(remaining, sub.recv())
                    .await
                    .expect("event within bound")
                    .expect("subscription open");
                let got: PinentryWatcherEvent =
                    serde_json::from_value(payload.payload["payload"].clone())
                        .expect("inner decodes");
                if got == want {
                    return;
                }
                assert!(Instant::now() < deadline, "timed out waiting for {want:?}");
            }
        }

        expect_event(&mut sub, active_ctrl_l()).await;

        let _ = pin_cmd.kill();
        let _ = pin_cmd.wait();
        expect_event(&mut sub, PinentryWatcherEvent::default()).await;
        expect_event(
            &mut sub,
            PinentryWatcherEvent {
                touch_pending: true,
                ..Default::default()
            },
        )
        .await;

        let _ = gpg_cmd.kill();
        let _ = gpg_cmd.wait();
        expect_event(&mut sub, PinentryWatcherEvent::default()).await;

        watcher.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    fn find_on_path(name: &str) -> Option<std::path::PathBuf> {
        let path = std::env::var_os("PATH")?;
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
        None
    }

    #[cfg(unix)]
    fn make_executable(path: &std::path::Path) {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755));
    }
}
