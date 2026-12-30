//! Background shell manager: long-running shell jobs keyed by an
//! owner (workspace id), with detachable foreground calls.
//!
//! Port of Go's `internal/shell/background.go`:
//!
//! - Jobs run through [`Shell::exec_stream`] under a per-job
//!   cancellation token; killing cancels the token and awaits the
//!   job's task to completion (bounded by the caller's timeout) —
//!   the task handle is never aborted bare, so the shell core's
//!   SIGINT-to-SIGKILL escalation always gets to run.
//! - `prune` (run on every `start`) drops finished jobs past the
//!   retention window or beyond the finished-job cap (oldest first)
//!   and reports the running count the ceiling check compares
//!   against `max_jobs`.
//! - Detach registrations mirror Go's channel map: registering
//!   returns a token the foreground caller waits on, requesting a
//!   detach cancels it (once), unregistering drops it silently.
//! - One manager serves the whole supervisor process (Go's
//!   `GetBackgroundShellManager` singleton); [`global`](BackgroundShellManager::global)
//!   hands out the shared instance. `Supervisor::new` captures it,
//!   so server handlers reach it via the workspace supervisor and
//!   workspace teardown reaches it via `Supervisor::cancel_all`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::capped_buffer::{CappedBuffer, MAX_KEPT_OUTPUT};
use crate::shell::Shell;
use crate::supervisor::CancellationToken;

/// Maximum number of finished jobs that keep their output readable
/// (Go `MaxFinishedJobs`). The oldest are dropped first.
pub const MAX_FINISHED_JOBS: usize = 250;

/// How long a finished job's output stays readable
/// (Go `CompletedJobRetention`).
pub const COMPLETED_JOB_RETENTION: Duration = Duration::from_secs(8 * 60 * 60);

/// Retention window in unix seconds, for the prune cutoff.
const COMPLETED_JOB_RETENTION_SECS: i64 = 8 * 60 * 60;

/// Default bound for kill waits (Go `killWaitTimeout`, 5s). Kill
/// callers pass their own timeout; tests shorten it. Distinct from
/// the shell core's `EXEC_GRACE` (Go `defaultKillTimeout`, 2s): the
/// grace SIGKILL lands well inside this wait, so even a
/// SIGINT-ignoring job completes a kill issued with this bound.
pub const KILL_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Process-wide job id source (Go `idCounter`).
static ID_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Current unix time in seconds (0 before the epoch).
fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// One background shell job. Share via `Arc` (the manager's map and
/// callers both hold clones; the runner task holds one too until it
/// finishes).
pub struct BackgroundShell {
    id: String,
    command: String,
    description: String,
    working_dir: PathBuf,
    owner: String,
    run_token: CancellationToken,
    done_token: CancellationToken,
    stdout: Arc<CappedBuffer>,
    stderr: Arc<CappedBuffer>,
    exit_code: Mutex<i32>,
    completed_at: AtomicI64,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for BackgroundShell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundShell")
            .field("id", &self.id)
            .field("command", &self.command)
            .field("description", &self.description)
            .field("working_dir", &self.working_dir)
            .field("owner", &self.owner)
            .field("done", &self.is_done())
            .finish_non_exhaustive()
    }
}

impl BackgroundShell {
    fn buffer_lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Job id (Go `BackgroundShell.ID`).
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Command text the job runs under the resolved shell (`-c`).
    pub fn command(&self) -> &str {
        &self.command
    }

    /// Caller-supplied description.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// Working directory the job runs in.
    pub fn working_dir(&self) -> &Path {
        &self.working_dir
    }

    /// Owner (workspace id) that started the job.
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Current output: `(stdout, stderr, done, exit_code)`. While
    /// running, `done` is false and `exit_code` is 0 (Go parity:
    /// a nil error until the job finishes).
    pub fn get_output(&self) -> (String, String, bool, i32) {
        let done = self.is_done();
        let exit_code = *Self::buffer_lock(&self.exit_code);
        (self.stdout.string(), self.stderr.string(), done, exit_code)
    }

    /// At most the last `max_bytes` of stdout and stderr.
    pub fn get_output_tail(&self, max_bytes: usize) -> (String, String) {
        (self.stdout.tail(max_bytes), self.stderr.tail(max_bytes))
    }

    /// Counter that increments whenever stdout or stderr receives
    /// bytes, so pollers can skip unchanged output (Go
    /// `OutputSeq`).
    pub fn output_seq(&self) -> u64 {
        self.stdout.seq() + self.stderr.seq()
    }

    /// Whether the job has finished execution.
    pub fn is_done(&self) -> bool {
        self.done_token.is_cancelled()
    }

    /// Cancels the job's run token: the shell core escalates
    /// SIGINT→SIGKILL against the process group. Synchronous —
    /// safe to call from a drop guard; completion is observed via
    /// [`done_token`](Self::done_token).
    pub fn cancel_run(&self) {
        self.run_token.cancel();
    }

    /// Token cancelled when the job completes (after its output
    /// and exit code are final). Await it in select loops.
    pub fn done_token(&self) -> CancellationToken {
        self.done_token.clone()
    }

    /// Token to wait on for completion in select loops (same token
    /// as [`done_token`](Self::done_token)).
    pub fn wait_token(&self) -> CancellationToken {
        self.done_token.clone()
    }

    /// Blocks (asynchronously) until the job completes.
    pub async fn wait(&self) {
        self.done_token.cancelled().await;
    }
}

/// Drop guard for the runner task: if the job never recorded
/// completion (panic inside `exec_stream`, or the runner future is
/// dropped/aborted), completing the job here — `completed_at` set,
/// exit code `-1` when none was recorded, `done_token` fired —
/// guarantees no job can wedge forever with waiters (e.g. the bang
/// handler) blocked on a token that never fires. On the normal path
/// the runner sets `completed_at` first, so dropping the guard is a
/// no-op.
struct JobCompletionGuard {
    shell: Arc<BackgroundShell>,
}

impl Drop for JobCompletionGuard {
    fn drop(&mut self) {
        if self.shell.completed_at.load(Ordering::SeqCst) == 0 {
            {
                let mut exit_code = BackgroundShell::buffer_lock(&self.shell.exit_code);
                if *exit_code == 0 {
                    *exit_code = -1;
                }
            }
            self.shell
                .completed_at
                .store(unix_now_secs(), Ordering::SeqCst);
            self.shell.done_token.cancel();
        }
    }
}

/// Notified synchronously after a job for the keyed owner starts
/// (the owning workspace's pinentry watcher poke).
pub type StartHook = Arc<dyn Fn() + Send + Sync>;

struct ManagerState {
    shells: HashMap<String, Arc<BackgroundShell>>,
    detach: HashMap<String, CancellationToken>,
    start_hooks: HashMap<String, StartHook>,
}

/// Manages background shell instances. One instance serves the
/// whole supervisor process (see
/// [`global`](BackgroundShellManager::global)); `new()` creates an
/// isolated one (tests). Cloneable; all clones share one state, so
/// an `Arc<BackgroundShellManager>` also works wherever a shared
/// handle is wanted.
#[derive(Clone)]
pub struct BackgroundShellManager {
    state: Arc<Mutex<ManagerState>>,
}

impl std::fmt::Debug for BackgroundShellManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundShellManager")
            .field("shells", &self.lock().shells.len())
            .finish_non_exhaustive()
    }
}

impl Default for BackgroundShellManager {
    fn default() -> Self {
        Self::new()
    }
}

impl BackgroundShellManager {
    /// Creates an empty manager.
    pub fn new() -> Self {
        BackgroundShellManager {
            state: Arc::new(Mutex::new(ManagerState {
                shells: HashMap::new(),
                detach: HashMap::new(),
                start_hooks: HashMap::new(),
            })),
        }
    }

    /// The process-wide manager (Go `GetBackgroundShellManager`):
    /// one manager per supervisor process, shared by every
    /// workspace supervisor.
    pub fn global() -> Arc<Self> {
        static GLOBAL: LazyLock<Arc<BackgroundShellManager>> =
            LazyLock::new(|| Arc::new(BackgroundShellManager::new()));
        GLOBAL.clone()
    }

    fn lock(&self) -> MutexGuard<'_, ManagerState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Creates and starts a background shell running `command`,
    /// unless `max_jobs` jobs are already running (finished jobs
    /// are pruned first). The job is tagged with `owner` (a
    /// workspace id) so [`kill_owned`](Self::kill_owned) can stop
    /// it with that owner's other jobs. Spawns the runner task, so
    /// callers must be inside a tokio runtime.
    pub fn start(
        &self,
        owner: &str,
        cwd: &Path,
        command: &str,
        description: &str,
        max_jobs: usize,
    ) -> Result<Arc<BackgroundShell>, String> {
        self.start_with_env(owner, cwd, command, description, max_jobs, &[])
    }

    /// Like [`start`](Self::start) with extra environment entries
    /// applied over the inherited environment (the resolved shell
    /// runs with the supervisor's env plus these, later wins — Go
    /// `RunShellCommand` workspace-env parity).
    pub fn start_with_env(
        &self,
        owner: &str,
        cwd: &Path,
        command: &str,
        description: &str,
        max_jobs: usize,
        env: &[(String, String)],
    ) -> Result<Arc<BackgroundShell>, String> {
        let shell = {
            let mut state = self.lock();
            if prune(&mut state.shells) >= max_jobs {
                return Err(format!(
                    "maximum number of running background jobs ({max_jobs}) reached. \
                     Please terminate or wait for some jobs to complete"
                ));
            }
            let id = format!("{:03X}", ID_COUNTER.fetch_add(1, Ordering::SeqCst) + 1);
            let shell = Arc::new(BackgroundShell {
                command: command.to_string(),
                description: description.to_string(),
                working_dir: cwd.to_path_buf(),
                owner: owner.to_string(),
                run_token: CancellationToken::new(),
                done_token: CancellationToken::new(),
                stdout: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
                stderr: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
                exit_code: Mutex::new(0),
                completed_at: AtomicI64::new(0),
                task: Mutex::new(None),
                id,
            });
            state.shells.insert(shell.id.clone(), shell.clone());
            shell
        };

        let runner = shell.clone();
        let env: Vec<(String, String)> = env.to_vec();
        let handle = tokio::spawn(async move {
            // Armed first so a panic (or abort) anywhere below still
            // completes the job instead of wedging its waiters.
            let _completion = JobCompletionGuard {
                shell: runner.clone(),
            };
            let outcome = Shell::production()
                .exec_stream(
                    &runner.run_token,
                    &runner.command,
                    &runner.working_dir,
                    &env,
                    runner.stdout.clone(),
                    runner.stderr.clone(),
                )
                .await;
            *BackgroundShell::buffer_lock(&runner.exit_code) = outcome.exit_code;
            runner.completed_at.store(unix_now_secs(), Ordering::SeqCst);
            runner.done_token.cancel();
        });
        *BackgroundShell::buffer_lock(&shell.task) = Some(handle);

        // Owner start hook (pinentry watcher poke): fired after the
        // job is tracked and its runner spawned, outside the state
        // lock. `Supervisor::new` registers one per workspace so
        // shell activity wakes that workspace's watcher even between
        // turns, when no tracked-command guard is held.
        let hook = self.lock().start_hooks.get(owner).cloned();
        if let Some(hook) = hook {
            hook();
        }

        Ok(shell)
    }

    /// Registers (or replaces) the start hook for `owner`'s jobs:
    /// invoked synchronously after each of owner's jobs starts (see
    /// [`start_with_env`](Self::start_with_env)). One hook per owner;
    /// the process-global manager routes by owner tag, so workspaces
    /// never poke each other's watchers.
    pub fn register_start_hook(&self, owner: impl Into<String>, hook: StartHook) {
        self.lock().start_hooks.insert(owner.into(), hook);
    }

    /// Retrieves a background shell by ID.
    pub fn get(&self, id: &str) -> Option<Arc<BackgroundShell>> {
        self.lock().shells.get(id).cloned()
    }

    /// All background shell IDs currently tracked.
    pub fn list(&self) -> Vec<String> {
        self.lock().shells.keys().cloned().collect()
    }

    /// How many of `owner`'s jobs are still running (started but not
    /// completed). The per-workspace pinentry watcher's activity
    /// probe samples this: Go's watcher polls while shell commands
    /// tracked for the workspace execute.
    pub fn running_count_for_owner(&self, owner: &str) -> usize {
        self.lock()
            .shells
            .values()
            .filter(|shell| shell.owner == owner && shell.completed_at.load(Ordering::SeqCst) == 0)
            .count()
    }

    /// Removes and returns the shell with the given ID.
    fn take(&self, id: &str) -> Result<Arc<BackgroundShell>, String> {
        self.lock()
            .shells
            .remove(id)
            .ok_or_else(|| format!("background shell not found: {id}"))
    }

    /// Stops tracking a background shell without terminating it
    /// (the job keeps running under its token).
    pub fn remove(&self, id: &str) -> Result<(), String> {
        self.take(id).map(|_| ())
    }

    /// Registers a foreground tool call as detachable and returns
    /// the token that fires when a detach is requested for it. The
    /// caller must unregister once it stops waiting.
    pub fn register_detach(&self, tool_call_id: &str) -> CancellationToken {
        let token = CancellationToken::new();
        self.lock()
            .detach
            .insert(tool_call_id.to_string(), token.clone());
        token
    }

    /// Stops accepting background requests for the tool call,
    /// without firing its detach token.
    pub fn unregister_detach(&self, tool_call_id: &str) {
        self.lock().detach.remove(tool_call_id);
    }

    /// Asks a foreground tool call to move its shell to the
    /// background: fires (and drops) its detach token. Reports
    /// whether a running call was waiting.
    pub fn request_detach(&self, tool_call_id: &str) -> bool {
        let token = self.lock().detach.remove(tool_call_id);
        match token {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }

    /// Terminates a background shell by ID: cancels its run token
    /// and awaits completion for at most `timeout` (the shell
    /// core's own SIGINT-to-SIGKILL escalation continues past a
    /// timeout; the task itself is never aborted). On timeout the
    /// kill signal has been sent but the process may still be
    /// exiting.
    pub async fn kill(&self, id: &str, timeout: Duration) -> Result<(), String> {
        let shell = self.take(id)?;
        shell.run_token.cancel();
        if wait_completion(&shell, timeout).await {
            Ok(())
        } else {
            Err("kill signal sent, process may still be exiting".to_string())
        }
    }

    /// Terminates all background shells, waiting concurrently for
    /// each to exit up to `timeout`.
    pub async fn kill_all(&self, timeout: Duration) {
        let shells: Vec<Arc<BackgroundShell>> = std::mem::take(&mut self.lock().shells)
            .into_values()
            .collect();
        kill_shells(shells, timeout).await;
    }

    /// Terminates the background shells started on behalf of
    /// `owner`, leaving every other owner's shells running,
    /// waiting concurrently for each to exit up to `timeout`.
    pub async fn kill_owned(&self, owner: &str, timeout: Duration) {
        let shells = self.extract_owned(owner);
        kill_shells(shells, timeout).await;
    }

    /// Removes `owner`'s shells from tracking and cancels their
    /// run tokens without waiting — the synchronous teardown path
    /// (`Supervisor::cancel_all`); each shell core escalates its
    /// own kill. Returns how many shells were cancelled.
    pub fn cancel_owned(&self, owner: &str) -> usize {
        self.take_owned_cancelled(owner).len()
    }

    /// Synchronously extracts `owner`'s shells and cancels their
    /// run tokens, returning the shells for a bounded waiter. The
    /// cancel lands before this returns — no fire-and-forget window
    /// where teardown has reported done but the kill has not been
    /// issued; callers spawn only the wait (see
    /// [`await_cancelled_shells`]).
    pub fn take_owned_cancelled(&self, owner: &str) -> Vec<Arc<BackgroundShell>> {
        let shells = self.extract_owned(owner);
        for shell in &shells {
            shell.run_token.cancel();
        }
        shells
    }

    /// Takes `owner`'s shells out of the map.
    fn extract_owned(&self, owner: &str) -> Vec<Arc<BackgroundShell>> {
        let mut state = self.lock();
        let mut owned = Vec::new();
        state.shells.retain(|_, shell| {
            if shell.owner == owner {
                owned.push(shell.clone());
                false
            } else {
                true
            }
        });
        owned
    }
}

/// Drops finished jobs past retention or beyond
/// [`MAX_FINISHED_JOBS`] (oldest first) and reports how many jobs
/// are still running.
fn prune(shells: &mut HashMap<String, Arc<BackgroundShell>>) -> usize {
    let cutoff = unix_now_secs() - COMPLETED_JOB_RETENTION_SECS;
    let mut running = 0usize;
    let mut finished: Vec<Arc<BackgroundShell>> = Vec::new();
    shells.retain(|_, shell| match shell.completed_at.load(Ordering::SeqCst) {
        0 => {
            running += 1;
            true
        }
        at if at < cutoff => false,
        _ => {
            finished.push(shell.clone());
            true
        }
    });

    if finished.len() > MAX_FINISHED_JOBS {
        finished.sort_by_key(|shell| shell.completed_at.load(Ordering::SeqCst));
        let over = finished.len() - MAX_FINISHED_JOBS;
        for shell in &finished[..over] {
            shells.remove(&shell.id);
        }
    }
    running
}

/// Cancels every shell's run token, then waits concurrently for
/// each to complete, bounded per shell by `timeout`.
async fn kill_shells(shells: Vec<Arc<BackgroundShell>>, timeout: Duration) {
    for shell in &shells {
        shell.run_token.cancel();
    }
    await_cancelled_shells(&shells, timeout).await;
}

/// Waits concurrently for shells whose run tokens were already
/// cancelled (see [`BackgroundShellManager::take_owned_cancelled`])
/// to complete, bounded per shell by `timeout`. Spawned by sync
/// teardown paths as the bounded waiter half of a kill.
pub async fn await_cancelled_shells(shells: &[Arc<BackgroundShell>], timeout: Duration) {
    let waits = shells.iter().map(|shell| wait_completion(shell, timeout));
    futures_util::future::join_all(waits).await;
}

/// Awaits a cancelled job's completion up to `timeout`, then
/// awaits its task handle (which the done token trails by a hair)
/// so no exec future is ever dropped un-awaited on the happy
/// path. On timeout the handle is left in place: the task keeps
/// running under the shell core"s escalation, never aborted.
async fn wait_completion(shell: &BackgroundShell, timeout: Duration) -> bool {
    let done = shell.done_token();
    if tokio::time::timeout(timeout, done.cancelled())
        .await
        .is_err()
    {
        return false;
    }
    let handle = BackgroundShell::buffer_lock(&shell.task).take();
    if let Some(handle) = handle {
        let _ = handle.await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-bg-{}-{tag}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    async fn wait_done(shell: &BackgroundShell, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, shell.done_token().cancelled())
            .await
            .is_ok()
    }

    /// Registers a fake job with the manager. When `completed_at`
    /// is zero the job counts as still running (Go `track` port).
    fn track(manager: &BackgroundShellManager, id: &str, completed_at: i64) {
        let done_token = CancellationToken::new();
        if completed_at > 0 {
            done_token.cancel();
        }
        let shell = Arc::new(BackgroundShell {
            id: id.to_string(),
            command: String::new(),
            description: String::new(),
            working_dir: PathBuf::new(),
            owner: String::new(),
            run_token: CancellationToken::new(),
            done_token,
            stdout: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
            stderr: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
            exit_code: Mutex::new(0),
            completed_at: AtomicI64::new(completed_at),
            task: Mutex::new(None),
        });
        manager.lock().shells.insert(id.to_string(), shell);
    }

    #[cfg(unix)]
    fn pid_alive(pid: i32) -> bool {
        // SAFETY: signal 0 probes existence; no memory is dereferenced.
        (unsafe { libc::kill(pid, 0) }) == 0
    }

    #[cfg(unix)]
    async fn read_pid_file(path: &Path) -> Option<i32> {
        for _ in 0..500 {
            if let Ok(text) = std::fs::read_to_string(path)
                && let Ok(pid) = text.trim().parse::<i32>()
            {
                return Some(pid);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }

    /// Polls `pid_alive` until the pid disappears or `timeout`
    /// passes; a killed orphan lingers as a zombie until init
    /// reaps it, so disappearance must tolerate that lag.
    #[cfg(unix)]
    async fn wait_pid_gone(pid: i32, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if !pid_alive(pid) {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[cfg(unix)]
    fn kill_pid_best_effort(pid: i32) {
        if pid_alive(pid) {
            // SAFETY: signalling an int pid; no memory is dereferenced.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
    }

    /// Go parity pin: the manager kill wait (5s, `killWaitTimeout`)
    /// must exceed the shell SIGINT→SIGKILL grace (2s,
    /// `defaultKillTimeout`) so a stubborn job's escalation lands
    /// inside a kill issued with the default bound. Conflating the
    /// two at 5s was the historical kill-test flake.
    #[cfg(unix)]
    #[test]
    fn exec_grace_fits_inside_kill_wait() {
        assert_eq!(crate::shell::EXEC_GRACE, Duration::from_secs(2));
        assert_eq!(KILL_WAIT_TIMEOUT, Duration::from_secs(5));
        assert!(
            crate::shell::EXEC_GRACE < KILL_WAIT_TIMEOUT,
            "SIGKILL escalation must land inside the manager kill wait"
        );
    }

    #[test]
    fn detach_register_request_unregister() {
        let manager = BackgroundShellManager::new();
        let token = manager.register_detach("call-1");
        assert!(!token.is_cancelled());
        assert!(manager.request_detach("call-1"));
        assert!(token.is_cancelled());
        assert!(
            !manager.request_detach("call-1"),
            "second request finds nobody"
        );

        let token2 = manager.register_detach("call-2");
        manager.unregister_detach("call-2");
        assert!(!manager.request_detach("call-2"));
        assert!(!token2.is_cancelled(), "unregister must not fire the token");
    }

    #[tokio::test]
    async fn kill_nonexistent_errors() {
        let manager = BackgroundShellManager::new();
        let err = manager
            .kill("non-existent-id", Duration::from_millis(10))
            .await
            .unwrap_err();
        assert!(
            err.contains("background shell not found: non-existent-id"),
            "{err}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn start_sleep_echo_captures_output_and_exit_zero() {
        let dir = temp_dir("basic");
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start("ws-a", &dir, "sleep 0.2; echo done", "basic", 50)
            .expect("start");
        assert!(!shell.id().is_empty());
        assert!(
            wait_done(&shell, Duration::from_secs(10)).await,
            "never finished"
        );
        let (stdout, stderr, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, 0, "stderr: {stderr}");
        assert!(stdout.contains("done"), "stdout: {stdout}");
        assert!(stderr.is_empty(), "stderr: {stderr}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn start_propagates_exit_code() {
        let dir = temp_dir("exitcode");
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start("ws-a", &dir, "echo out; exit 3", "", 50)
            .expect("start");
        assert!(wait_done(&shell, Duration::from_secs(10)).await);
        let (stdout, _, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, 3);
        assert!(stdout.contains("out"), "stdout: {stdout}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ceiling_blocks_second_start_while_running() {
        let dir = temp_dir("ceiling");
        let manager = BackgroundShellManager::new();
        // SIGINT-responsive sleep (see `sigint_default_sleep`): the
        // kill below must complete inside KILL_WAIT_TIMEOUT in
        // every harness disposition — instantly via SIGINT when
        // the reset wins, via the EXEC_GRACE SIGKILL otherwise.
        let first = manager
            .start("ws-a", &dir, &crate::shell::sigint_default_sleep(30), "", 1)
            .expect("first start");
        let err = manager.start("ws-a", &dir, "echo hi", "", 1).unwrap_err();
        assert!(
            err.contains("maximum number of running background jobs (1) reached."),
            "{err}"
        );
        manager
            .kill(first.id(), KILL_WAIT_TIMEOUT)
            .await
            .expect("kill");
        assert!(first.is_done());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn get_list_remove_without_killing() {
        let dir = temp_dir("getlist");
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start(
                "ws-a",
                &dir,
                &crate::shell::sigint_default_sleep(30),
                "",
                50,
            )
            .expect("start");

        let retrieved = manager.get(shell.id()).expect("get finds the shell");
        assert_eq!(retrieved.id(), shell.id());
        assert!(manager.list().contains(&shell.id().to_string()));

        manager.remove(shell.id()).expect("remove");
        assert!(manager.get(shell.id()).is_none());
        let err = manager.remove(shell.id()).unwrap_err();
        assert!(err.contains("background shell not found"), "{err}");
        assert!(!shell.is_done(), "remove must not terminate the job");

        // Cleanup: cancel the run token directly (no longer tracked).
        shell.run_token.cancel();
        assert!(
            wait_done(&shell, crate::shell::EXEC_GRACE + Duration::from_secs(5)).await,
            "cancelled job wedged past grace + slack"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kill_owned_isolates_owners() {
        let dir = temp_dir("killowned");
        let manager = BackgroundShellManager::new();
        // SIGINT-responsive sleeps (see `sigint_default_sleep`):
        // kill_owned's KILL_WAIT_TIMEOUT wait must observe owner
        // a's completion in every harness disposition.
        let sleep = crate::shell::sigint_default_sleep(30);
        let shell_a = manager
            .start("ws-a", &dir, &sleep, "", 50)
            .expect("start a");
        let shell_b = manager
            .start("ws-b", &dir, &sleep, "", 50)
            .expect("start b");

        manager.kill_owned("ws-a", KILL_WAIT_TIMEOUT).await;

        assert!(shell_a.is_done(), "owner a job should be done");
        assert!(!shell_b.is_done(), "owner b job should keep running");
        assert_eq!(manager.list(), vec![shell_b.id().to_string()]);
        assert!(manager.get(shell_a.id()).is_none());

        manager
            .kill(shell_b.id(), KILL_WAIT_TIMEOUT)
            .await
            .expect("kill b");
        assert!(shell_b.is_done());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn kill_stubborn_times_out_then_escalation_sigkills() {
        let dir = temp_dir("stubborn");
        let pidfile = dir.join("sleep.pid");
        // Both the leader and the backgrounded sleeper ignore
        // SIGINT/SIGTERM, so only the shell core's SIGKILL
        // escalation (after its grace) can end them.
        let command = format!(
            "trap '' INT TERM; (trap '' INT TERM; exec sleep 30) & echo $! > {}; wait",
            pidfile.display()
        );
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start("ws-a", &dir, &command, "stubborn", 50)
            .expect("start");
        let pid = read_pid_file(&pidfile).await.expect("sleeper pid file");
        assert!(pid_alive(pid), "sleeper {pid} should be running");

        let timeout = Duration::from_millis(500);
        let started = std::time::Instant::now();
        let result = manager.kill(shell.id(), timeout).await;
        let elapsed = started.elapsed();

        let err = result.expect_err("kill of a stubborn job must time out");
        assert!(
            err.contains("kill signal sent, process may still be exiting"),
            "{err}"
        );
        assert!(
            elapsed < timeout + Duration::from_secs(2),
            "kill blocked past its timeout: {elapsed:?}"
        );

        // The SIGKILL lands at EXEC_GRACE after the kill's cancel;
        // anything wedged past grace + slack means the escalation
        // never fired and the assertions must fail.
        let bound = crate::shell::EXEC_GRACE + Duration::from_secs(5);
        let gone = wait_pid_gone(pid, bound).await;
        kill_pid_best_effort(pid);
        assert!(gone, "stubborn sleeper {pid} survived SIGKILL escalation");
        assert!(
            wait_done(&shell, bound).await,
            "stubborn job never completed after SIGKILL"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_seq_increases_while_writing_and_tail_bounds() {
        let dir = temp_dir("seq");
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start(
                "ws-a",
                &dir,
                "echo one; sleep 0.4; echo two; sleep 0.4; echo three",
                "",
                50,
            )
            .expect("start");

        let mut seqs = vec![shell.output_seq()];
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !shell.is_done() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            seqs.push(shell.output_seq());
        }
        assert!(wait_done(&shell, Duration::from_secs(5)).await);
        assert!(
            seqs.windows(2).any(|w| w[1] > w[0]),
            "output_seq never increased while writing: {seqs:?}"
        );

        let (stdout, _, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, 0);
        for piece in ["one", "two", "three"] {
            assert!(stdout.contains(piece), "stdout missing {piece}: {stdout}");
        }
        let (tail, _) = shell.get_output_tail(5);
        assert!(tail.len() <= 5, "tail {tail:?} exceeds 5 bytes");
        assert!(
            stdout.ends_with(&tail),
            "tail {tail:?} is not a suffix of {stdout:?}"
        );
        let (whole, _) = shell.get_output_tail(1 << 20);
        assert_eq!(whole, stdout);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prune_drops_stale_finished_on_start() {
        let dir = temp_dir("prune-stale");
        let manager = BackgroundShellManager::new();
        let now = unix_now_secs();
        track(&manager, "stale", now - COMPLETED_JOB_RETENTION_SECS - 1);
        track(&manager, "fresh", now);

        let shell = manager
            .start("ws-a", &dir, "echo hi", "", 50)
            .expect("start triggers prune");
        assert!(wait_done(&shell, Duration::from_secs(10)).await);

        assert!(
            manager.get("stale").is_none(),
            "stale job should be dropped"
        );
        assert!(
            manager.get("fresh").is_some(),
            "fresh job should stay readable"
        );
        let _ = manager.kill(shell.id(), KILL_WAIT_TIMEOUT).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prune_drops_oldest_finished_beyond_cap() {
        let dir = temp_dir("prune-cap");
        let manager = BackgroundShellManager::new();
        let now = unix_now_secs();
        for i in 0..=MAX_FINISHED_JOBS {
            track(&manager, &format!("done-{i}"), now + i as i64);
        }
        track(&manager, "running", 0);

        let shell = manager
            .start("ws-a", &dir, &crate::shell::sigint_default_sleep(1), "", 50)
            .expect("start triggers prune");

        assert_eq!(manager.list().len(), MAX_FINISHED_JOBS + 2);
        assert!(
            manager.get("done-0").is_none(),
            "oldest finished job dropped"
        );
        assert!(
            manager.get("done-1").is_some(),
            "only the excess is dropped"
        );
        assert!(
            manager.get("running").is_some(),
            "running jobs are never dropped"
        );

        manager
            .kill(shell.id(), KILL_WAIT_TIMEOUT)
            .await
            .expect("kill");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I2: a NUL byte in the command must complete the job promptly
    /// with exit -1 (spawn-failure surfacing), not panic the runner
    /// and wedge `done_token` forever.
    #[cfg(unix)]
    #[tokio::test]
    async fn start_with_nul_in_command_completes_promptly_with_minus_one() {
        let dir = temp_dir("nulcmd");
        let manager = BackgroundShellManager::new();
        let shell = manager
            .start("ws-a", &dir, "echo hi\u{0}there", "", 50)
            .expect("start");
        assert!(
            wait_done(&shell, Duration::from_secs(2)).await,
            "NUL command job wedged: done never fired"
        );
        let (_, stderr, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, -1, "stderr: {stderr}");
        assert!(stderr.contains("NUL"), "stderr: {stderr}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I2: a NUL byte in an env entry (value, then key) likewise
    /// completes promptly with exit -1 instead of wedging the job.
    #[cfg(unix)]
    #[tokio::test]
    async fn start_with_nul_in_env_completes_promptly_with_minus_one() {
        let dir = temp_dir("nulenv");
        let manager = BackgroundShellManager::new();

        let env_value = vec![("CRUSH_NUL_VALUE".to_string(), "a\u{0}b".to_string())];
        let shell = manager
            .start_with_env("ws-a", &dir, "echo hi", "", 50, &env_value)
            .expect("start with NUL env value");
        assert!(
            wait_done(&shell, Duration::from_secs(2)).await,
            "NUL env value job wedged: done never fired"
        );
        let (_, stderr, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, -1, "stderr: {stderr}");
        assert!(stderr.contains("NUL"), "stderr: {stderr}");

        let env_key = vec![("CRUSH_NUL\u{0}KEY".to_string(), "value".to_string())];
        let shell = manager
            .start_with_env("ws-a", &dir, "echo hi", "", 50, &env_key)
            .expect("start with NUL env key");
        assert!(
            wait_done(&shell, Duration::from_secs(2)).await,
            "NUL env key job wedged: done never fired"
        );
        let (_, stderr, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, -1, "stderr: {stderr}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I2 guard: dropping the completion guard without a recorded
    /// completion (the panic/abort path) completes the job — sets
    /// `completed_at`, marks exit -1, fires `done_token`.
    #[test]
    fn completion_guard_drop_completes_unfinished_job() {
        let shell = Arc::new(BackgroundShell {
            id: "guard-1".to_string(),
            command: String::new(),
            description: String::new(),
            working_dir: PathBuf::new(),
            owner: String::new(),
            run_token: CancellationToken::new(),
            done_token: CancellationToken::new(),
            stdout: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
            stderr: Arc::new(CappedBuffer::new(MAX_KEPT_OUTPUT)),
            exit_code: Mutex::new(0),
            completed_at: AtomicI64::new(0),
            task: Mutex::new(None),
        });
        assert!(!shell.is_done());
        assert_eq!(shell.completed_at.load(Ordering::SeqCst), 0);
        drop(JobCompletionGuard {
            shell: shell.clone(),
        });
        assert!(shell.is_done(), "done_token must fire on guard drop");
        assert!(
            shell.completed_at.load(Ordering::SeqCst) > 0,
            "completed_at must be set on guard drop"
        );
        let (_, _, done, exit_code) = shell.get_output();
        assert!(done);
        assert_eq!(exit_code, -1, "unrecorded exit must become -1");
    }
}
