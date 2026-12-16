//! Shell process core: spawn resolved-shell `-c` children in their
//! own sessions, stream output into capped buffers, and escalate
//! kills. The shell binary is resolved from the child's effective
//! PATH (`bash`, then absolute fallbacks, then `sh`; see
//! `resolve_shell`) and always run non-login with `-c`, so no
//! profile/rc files execute (the caller's `BASH_ENV` is stripped —
//! Go's interpreter never sources startup files; when the
//! integrated pinentry is enabled, `BASH_ENV` instead points at
//! the integration's own `gpg` function shim, see `apply_child_env`)
//! — Go parity with the non-interactive interpreter
//! (`interp.Interactive(false)`, `internal/shell/run.go`).
//!
//! Port of the Go `internal/shell` execution path (`ExecStream`,
//! `exec_unix.go` escalation, `truncate.go` persist bounding):
//!
//! - The child runs under the resolved shell with `-c`, stdin null
//!   and piped stdio in its own session (`pre_exec` `setsid`, Go
//!   `Setsid=true` parity in
//!   `exec_unix.go`): the new session drops the supervisor's
//!   controlling terminal, so tty-reading commands (`sudo`, `ssh`,
//!   interactive shells) cannot stop on SIGTTIN, and the child leads
//!   its own process group (`pgid == pid`), so the whole group can be
//!   signalled by negative PID.
//! - Two reader tasks stream 64KiB chunks into capped buffers.
//! - Cancellation sends SIGINT to the group, waits [`EXEC_GRACE`]
//!   (even if the leader exits first, while group members survive),
//!   then SIGKILLs the group — mirroring Go's `context.AfterFunc` in
//!   `processGroupExecHandler`.
//! - After the leader exits, reader tasks are joined with
//!   [`READER_JOIN_TIMEOUT`] (Go `WaitDelay = killTimeout + 1s`
//!   parity) and aborted, so a descendant holding a stdio pipe open
//!   cannot hang completion.
//! - The group SIGINT retries briefly on ESRCH: `setsid` runs
//!   pre-exec, so a group signal can race session/group formation when
//!   the token is already cancelled. During the retry window the leader
//!   pid is signalled directly as a fallback.
//! - Dropping the `exec_stream` future does not orphan the kill path:
//!   the child is `kill_on_drop`, the escalation task keeps watching the
//!   run token itself (the stop watch only ends it on normal completion,
//!   never on sender drop), and reader tasks stop when the token fires.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::capped_buffer::CappedBuffer;
use crate::supervisor::CancellationToken;

#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
#[cfg(unix)]
use tokio::process::Command;

/// Grace between SIGINT and SIGKILL to the process group on cancel
/// (Go `defaultKillTimeout`, `internal/shell/exec.go`: 2s). This is
/// deliberately distinct from the background manager's
/// `KILL_WAIT_TIMEOUT` (Go `killWaitTimeout`, 5s): the SIGKILL
/// escalation must land well inside the manager's kill wait, so a
/// SIGINT-ignoring process still completes a `kill` in time.
#[cfg(unix)]
pub const EXEC_GRACE: Duration = Duration::from_secs(2);

/// Slack past [`EXEC_GRACE`] for reader draining after cancel and
/// for the reader join after leader exit (Go's `+1s` in
/// `WaitDelay = killTimeout + 1s`).
#[cfg(unix)]
pub const READER_DRAIN_SLACK: Duration = Duration::from_secs(1);

/// How long completion waits for reader tasks after the leader exits
/// before aborting them (Go `WaitDelay = killTimeout + 1s`).
#[cfg(unix)]
pub const READER_JOIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Reader chunk size.
#[cfg(unix)]
const READ_CHUNK_BYTES: usize = 64 * 1024;

/// Lines kept whole when persisting output (Go `maxPersistedLines`).
pub const MAX_PERSISTED_LINES: usize = 2000;

/// Bytes kept whole when persisting output (Go `maxPersistedBytes`).
pub const MAX_PERSISTED_BYTES: usize = 50 << 10;

/// Subdirectory of the spill data dir holding spilled output.
pub const SPILL_SUBDIR: &str = "shell-output";

/// File name shape of spill files; pruning is limited to this shape so a
/// misconfigured directory cannot lose unrelated files.
pub const SPILL_PATTERN_PREFIX: &str = "output-";
pub const SPILL_PATTERN_SUFFIX: &str = ".log";

/// How long a spill file outlives the command that wrote it.
pub const SPILL_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Cap on the spill directory; oldest files go first past this size.
pub const SPILL_DIR_LIMIT: u64 = 256 << 20;

/// Minimum interval between spill sweeps of one directory. The
/// first spill in a directory always sweeps; later spills within
/// the interval skip the directory scan.
pub const SPILL_SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// Env markers forced on every child (Go `CrushEnvMarkers`,
/// `internal/shell/shell.go`): tools can detect "am I being invoked by
/// an AI agent?" via any of these. They always win over the inherited
/// environment and over caller-supplied entries.
pub const CRUSH_ENV_MARKERS: [(&str, &str); 3] =
    [("CRUSH", "1"), ("AGENT", "crush"), ("AI_AGENT", "crush")];

/// Noninteractive env forced on every child (Go
/// `nonInteractiveEnvVars`, `internal/shell/run.go`): Crush shells are
/// never interactive, so editors/pagers are neutralised instead of
/// hanging on a nonexistent TTY. Always wins over inherited and
/// caller-supplied values. The pinentry/ssh-askpass keys Go unions into
/// `withNonInteractiveEnv`'s override set are stripped outright here
/// (see `PINENTRY_ASKPASS_ENV_KEYS`), then re-set from the live
/// integrations when enabled (see `apply_child_env`).
pub const NONINTERACTIVE_ENV: [(&str, &str); 8] = [
    ("TERM", "xterm-256color"),
    ("GIT_EDITOR", "false"),
    ("EDITOR", "false"),
    ("VISUAL", "false"),
    ("JJ_EDITOR", "false"),
    ("JJ_PAGER", "cat"),
    ("GIT_PAGER", "cat"),
    ("PAGER", "cat"),
];

/// True for `HERDR_*` keys, stripped from every child environment.
/// Go strips its three known herdr keys (`HERDR_ENV`,
/// `HERDR_SOCKET_PATH`, `HERDR_PANE_ID`, `withoutHerdrEnv`); stripping
/// the prefix also covers any current or future herdr vars (e.g.
/// `HERDR_FOO`), so a child process can never attach to — or release —
/// the parent pane's agent authority.
#[cfg(unix)]
fn is_herdr_key(key: &str) -> bool {
    key.starts_with("HERDR_")
}

/// Env keys Go emits to redirect git/OpenSSH credential prompts to the
/// integrated pinentry/askpass wrappers: `pinentry.GitWrapperEnv`
/// (`internal/pinentry/integration.go:80-92`) and
/// `sshaskpass.AskpassEnv` (`internal/sshaskpass/integration.go:57-68`).
/// Go `withNonInteractiveEnv` (`internal/shell/run.go:281-313`) unions
/// exactly these keys into its override set, so only the indexed `_0`
/// pair is ever replaced; `GIT_CONFIG_KEY_1`/`GIT_CONFIG_VALUE_1` and
/// other higher indexes are untouched there and survive here too
/// (inert without `GIT_CONFIG_COUNT`, which is stripped). The Rust
/// supervisor strips these keys outright; when either integrated
/// pinentry or ssh askpass is enabled, its vars are then re-set from
/// the live integration (see `apply_child_env`). Deleting rather than
/// blanking matters when an integration is disabled — blanking would
/// leave empty redirects (`SSH_ASKPASS=`) that ssh would still
/// attempt to honour.
#[cfg(unix)]
const PINENTRY_ASKPASS_ENV_KEYS: [&str; 7] = [
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_KEY_0",
    "GIT_CONFIG_VALUE_0",
    "CRUSH_PINENTRY_SOCK",
    "SSH_ASKPASS",
    "SSH_ASKPASS_REQUIRE",
    "CRUSH_SSH_SOCK",
];

#[cfg(unix)]
fn is_pinentry_askpass_key(key: &str) -> bool {
    PINENTRY_ASKPASS_ENV_KEYS.contains(&key)
}

/// Validates `command` and `env` for NUL bytes. `Command::arg` and
/// `Command::env` panic on NUL, and a panic inside the background
/// runner would wedge the job forever, so invalid input is rejected
/// here with an error string instead. `None` means valid.
fn nul_validation_error(command: &str, env: &[(String, String)]) -> Option<String> {
    if command.contains('\0') {
        return Some("command contains a NUL byte".to_string());
    }
    for (key, value) in env {
        if key.contains('\0') {
            return Some("environment variable key contains a NUL byte".to_string());
        }
        if value.contains('\0') {
            return Some(format!(
                "environment variable {key} contains a NUL byte in its value"
            ));
        }
    }
    None
}

/// Outcome of one shell execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShellOutcome {
    /// Process exit code, or `128 + signo` when killed by a signal,
    /// or `-1` when the outcome is unknown (spawn failure, non-Unix).
    pub exit_code: i32,
}

/// Shell executor. Stateless apart from the optional integrated
/// pinentry/ssh-askpass (Go's process-global `integrationCfg`s): when
/// set, their wrapper vars replace stale inherited values; when
/// unset, the strip-only behavior applies exactly.
#[derive(Debug, Default, Clone)]
pub struct Shell {
    pinentry: Option<std::sync::Arc<crate::pinentry::PinentryIntegration>>,
    sshaskpass: Option<std::sync::Arc<crate::sshaskpass::SshAskpassIntegration>>,
}

impl Shell {
    /// Creates a new shell executor (no pinentry/askpass injection).
    pub fn new() -> Self {
        Shell {
            pinentry: None,
            sshaskpass: None,
        }
    }

    /// Creates an executor injecting `pinentry`'s git-wrapper env
    /// (Go `withNonInteractiveEnv` replacement when enabled).
    pub fn with_pinentry(
        pinentry: Option<std::sync::Arc<crate::pinentry::PinentryIntegration>>,
    ) -> Self {
        Shell {
            pinentry,
            sshaskpass: None,
        }
    }

    /// Creates an executor injecting `sshaskpass`'s askpass env
    /// (Go `withNonInteractiveEnv` replacement when enabled).
    pub fn with_ssh_askpass(
        sshaskpass: Option<std::sync::Arc<crate::sshaskpass::SshAskpassIntegration>>,
    ) -> Self {
        Shell {
            pinentry: None,
            sshaskpass,
        }
    }

    /// Production executor: adopts the process-global integrations
    /// when the server started them (strip-only otherwise).
    pub fn production() -> Self {
        Shell {
            pinentry: crate::pinentry::global_integration(),
            sshaskpass: crate::sshaskpass::global_integration(),
        }
    }
}

#[cfg(unix)]
impl Shell {
    /// Runs `command` under a resolved non-login shell (`-c`; see
    /// `resolve_shell`) in `cwd` with `env` entries applied
    /// over the inherited environment, streaming stdout/stderr into the
    /// capped buffers until the leader process exits or `token` cancels
    /// (SIGINT to the process group, [`EXEC_GRACE`], then SIGKILL).
    /// The child's stdin is null.
    pub async fn exec_stream(
        &self,
        token: &CancellationToken,
        command: &str,
        cwd: &Path,
        env: &[(String, String)],
        stdout: Arc<CappedBuffer>,
        stderr: Arc<CappedBuffer>,
    ) -> ShellOutcome {
        self.exec_stream_with_stdin(token, command, cwd, env, None, stdout, stderr)
            .await
    }

    /// Like [`Shell::exec_stream`], but feeds `stdin` bytes to the
    /// child's stdin (which is piped instead of null) for callers
    /// with a payload to deliver, such as PreToolUse hook commands.
    /// `None` keeps the null stdin. The bytes are written from a
    /// task that is aborted once the leader exits, so a command
    /// that never reads its stdin cannot wedge completion on a
    /// full pipe.
    #[allow(clippy::too_many_arguments)]
    pub async fn exec_stream_with_stdin(
        &self,
        token: &CancellationToken,
        command: &str,
        cwd: &Path,
        env: &[(String, String)],
        stdin: Option<&[u8]>,
        stdout: Arc<CappedBuffer>,
        stderr: Arc<CappedBuffer>,
    ) -> ShellOutcome {
        // Reject NUL bytes up front: `Command::arg`/`env` would panic
        // on them below, and a panic inside the background runner
        // wedges the job forever. Surface like a spawn failure.
        if let Some(err) = nul_validation_error(command, env) {
            stderr.write(format!("failed to start shell: {err}\n").as_bytes());
            return ShellOutcome { exit_code: -1 };
        }

        // Resolve the shell from the child's effective PATH (the
        // single-source computation `apply_child_env` also applies),
        // never a login shell: Go runs commands in a non-interactive
        // interpreter that loads no profile (`run.go` `newRunner`).
        let inherited_path =
            std::env::var_os("PATH").map(|value| value.to_string_lossy().into_owned());
        let effective_path = effective_path_env(inherited_path.as_deref(), env);
        let path_env: &str = effective_path.as_deref().unwrap_or("");
        let Some(shell) = resolve_shell(path_env, cwd) else {
            stderr.write(NO_SHELL_ERROR.as_bytes());
            return ShellOutcome { exit_code: -1 };
        };

        let mut cmd = Command::new(&shell);
        cmd.arg("-c")
            .arg(command)
            .current_dir(cwd)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // If the exec future is dropped, SIGKILL the leader instead
            // of orphaning it; the token-driven escalation task (which
            // outlives this future) handles the rest of the group.
            .kill_on_drop(true);
        // Own session (Go `Setsid=true`, `exec_unix.go`): `setsid` in
        // the child pre-exec makes the leader a session leader
        // (`sid == pid`) detached from the supervisor's controlling
        // terminal, so tty-reading commands cannot stop on SIGTTIN.
        // A new session also leads a new process group
        // (`pgid == pid`), so `kill(-pid, ...)` reaches every
        // descendant exactly as with `process_group(0)`.
        //
        // SAFETY: `pre_exec` registers the closure to run in the child
        // after fork, before exec. `setsid` is async-signal-safe and
        // touches no memory, satisfying the pre-exec constraints.
        unsafe {
            cmd.pre_exec(|| {
                // `setsid` takes no memory arguments and is
                // async-signal-safe; the enclosing `unsafe` block
                // covers this call.
                if libc::setsid() == -1 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
        apply_child_env(
            &mut cmd,
            env,
            effective_path.as_deref(),
            self.pinentry.as_deref(),
            self.sshaskpass.as_deref(),
        );

        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                stderr.write(format!("failed to start shell: {err}\n").as_bytes());
                return ShellOutcome { exit_code: -1 };
            }
        };

        let (Some(out_pipe), Some(err_pipe)) = (child.stdout.take(), child.stderr.take()) else {
            stderr.write(b"shell pipes unavailable\n");
            let _ = child.kill().await;
            let _ = child.wait().await;
            return ShellOutcome { exit_code: -1 };
        };

        // Stdin writer: feeds the payload, then closes the pipe.
        // Aborted after the leader exits (below) so a command that
        // exits without reading cannot leave it blocked forever.
        let stdin_abort = match (stdin, child.stdin.take()) {
            (Some(bytes), Some(mut inp)) => {
                let bytes = bytes.to_vec();
                Some(
                    tokio::spawn(async move {
                        let _ = inp.write_all(&bytes).await;
                        let _ = inp.shutdown().await;
                    })
                    .abort_handle(),
                )
            }
            _ => None,
        };

        // Completion watches shared with the reader and escalation
        // tasks. `leader` fires when the leader exits; `stop` fires on
        // normal completion (and its sender dropping means this future
        // was dropped — readers treat that as stop, the escalation task
        // does not: it keeps honouring the token).
        let (leader_tx, leader_rx) = tokio::sync::watch::channel(false);
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);

        // Reader tasks also stop when the token fires, so after this
        // future is dropped they cannot pump into the buffers forever.
        let out_task = tokio::spawn(pump(
            out_pipe,
            stdout.clone(),
            token.clone(),
            stop_rx.clone(),
        ));
        let out_abort = out_task.abort_handle();
        let err_task = tokio::spawn(pump(
            err_pipe,
            stderr.clone(),
            token.clone(),
            stop_rx.clone(),
        ));
        let err_abort = err_task.abort_handle();

        // Kill-escalation task (Go `context.AfterFunc`): watches the
        // token, SIGINTs the group, then SIGKILLs after the grace even
        // if the leader has already exited but members survive. It
        // outlives this future if the future is dropped.
        let pid = child.id().and_then(|id| i32::try_from(id).ok());
        let escalation = pid.map(|pid| {
            let task_token = token.clone();
            tokio::spawn(async move { escalate(task_token, pid, leader_rx, stop_rx).await })
        });

        let wait_result = child.wait().await;
        let _ = leader_tx.send(true);
        let exit_code = match &wait_result {
            Ok(status) => match status.code() {
                Some(code) => code,
                None => match status.signal() {
                    Some(signo) => 128 + signo,
                    None => -1,
                },
            },
            Err(err) => {
                stderr.write(format!("failed to wait for shell: {err}\n").as_bytes());
                -1
            }
        };

        // Join readers with a bounded wait: a descendant holding a pipe
        // open past leader exit must not hang completion (WaitDelay).
        let joined = tokio::time::timeout(READER_JOIN_TIMEOUT, async move {
            let _ = out_task.await;
            let _ = err_task.await;
        })
        .await;
        if joined.is_err() {
            out_abort.abort();
            err_abort.abort();
        }
        if let Some(abort) = stdin_abort {
            abort.abort();
        }

        // Release the escalation task (no-op if it already fired; if a
        // cancel is mid-grace it finishes the SIGKILL first, as Go's
        // handler stays tracked until cleanup completes).
        let _ = stop_tx.send(true);
        if let Some(handle) = escalation {
            let _ = handle.await;
        }

        ShellOutcome { exit_code }
    }
}

#[cfg(not(unix))]
impl Shell {
    /// Non-Unix stub: reports the shell as unavailable without panicking.
    pub async fn exec_stream(
        &self,
        token: &CancellationToken,
        command: &str,
        cwd: &Path,
        env: &[(String, String)],
        stdout: Arc<CappedBuffer>,
        stderr: Arc<CappedBuffer>,
    ) -> ShellOutcome {
        self.exec_stream_with_stdin(token, command, cwd, env, None, stdout, stderr)
            .await
    }

    /// Non-Unix stub for the stdin variant; see [`Shell::exec_stream`].
    pub async fn exec_stream_with_stdin(
        &self,
        _token: &CancellationToken,
        command: &str,
        _cwd: &Path,
        env: &[(String, String)],
        _stdin: Option<&[u8]>,
        _stdout: Arc<CappedBuffer>,
        stderr: Arc<CappedBuffer>,
    ) -> ShellOutcome {
        if let Some(err) = nul_validation_error(command, env) {
            stderr.write(format!("failed to start shell: {err}\n").as_bytes());
            return ShellOutcome { exit_code: -1 };
        }
        stderr.write(b"shell unavailable on this platform\n");
        ShellOutcome { exit_code: -1 }
    }
}

/// Applies the child environment: inherited env minus `HERDR_*` keys
/// and pinentry/askpass redirect keys, then caller entries (also minus
/// both), then the forced Crush markers and noninteractive vars (which
/// always win). Go parity: `withoutHerdrEnv` + `CrushEnvMarkers`
/// (`shell.go`) and `withNonInteractiveEnv` (`run.go`). When the
/// integrated pinentry is enabled, its git-wrapper vars are forced
/// last (replacing the stripped stale values, exactly like Go's
/// override set) and `BASH_ENV` is set to its `gpg` function shim
/// (the direct-shell interception seam); likewise the integrated
/// ssh askpass vars when it is enabled. Absent integrations leave
/// the strip-only result.
///
/// `PATH` is applied separately from `effective_path` (computed once
/// by the caller via [`effective_path_env`], the same value shell
/// resolution searches), and caller `PATH` entries are skipped in the
/// loop below, so the child's PATH and the resolution PATH can never
/// disagree. When `effective_path` is `None` (PATH unset in both
/// inherited and caller env) the child inherits that absence.
#[cfg(unix)]
fn apply_child_env(
    cmd: &mut Command,
    env: &[(String, String)],
    effective_path: Option<&str>,
    pinentry: Option<&crate::pinentry::PinentryIntegration>,
    sshaskpass: Option<&crate::sshaskpass::SshAskpassIntegration>,
) {
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("HERDR_") {
            cmd.env_remove(&key);
        }
    }
    for key in PINENTRY_ASKPASS_ENV_KEYS {
        cmd.env_remove(key);
    }
    // `bash -c` sources `$BASH_ENV` even non-interactively; Go's
    // interpreter never sources startup files.
    cmd.env_remove("BASH_ENV");
    if let Some(path) = effective_path {
        cmd.env("PATH", path);
    }
    for (key, value) in env {
        if key != "PATH" && key != "BASH_ENV" && !is_herdr_key(key) && !is_pinentry_askpass_key(key)
        {
            cmd.env(key, value);
        }
    }
    for (key, value) in CRUSH_ENV_MARKERS.iter().chain(NONINTERACTIVE_ENV.iter()) {
        cmd.env(key, value);
    }
    // Enabled integration replaces (never appends to) the stripped
    // stale redirects — Go `withNonInteractiveEnv` override keys.
    // Disabled/absent leaves the strip-only result exactly unchanged.
    if let Some(integration) = pinentry {
        for (key, value) in integration.git_wrapper_env() {
            cmd.env(key, value);
        }
        // Direct shell `gpg` interception seam (Go `gpgHandler`
        // middleware parity): bash sources this shim for `-c`
        // children, defining `gpg`/`gpg2` functions that exec the
        // `__pinentry-gpg` relay under Go's interception conditions
        // and run plain gpg otherwise. Only set when the
        // integration is enabled; the caller's `BASH_ENV` stays
        // stripped (filtered above), so no user startup file can
        // replace the shim — and with no integration the strip-only
        // behavior is unchanged.
        cmd.env("BASH_ENV", integration.gpg_shim_path());
    }
    if let Some(integration) = sshaskpass {
        for (key, value) in integration.askpass_env() {
            cmd.env(key, value);
        }
    }
}

/// Spawn failure written when no shell can be resolved. Shape matches
/// the other `failed to start shell: ...` strings at the spawn site.
#[cfg(unix)]
const NO_SHELL_ERROR: &str = "failed to start shell: no bash or sh found on PATH\n";

/// Absolute `bash` fallbacks tried after the PATH search, in order.
#[cfg(unix)]
const SHELL_BASH_FALLBACKS: [&str; 3] =
    ["/bin/bash", "/usr/local/bin/bash", "/opt/homebrew/bin/bash"];

/// Absolute `sh` fallbacks tried after the PATH `sh` search, in order.
#[cfg(unix)]
const SHELL_SH_FALLBACKS: [&str; 2] = ["/bin/sh", "/usr/bin/sh"];

/// The PATH the child will run with: the caller's last `PATH` entry
/// (subject to the same `HERDR_*`/pinentry-askpass filtering as the
/// caller loop in [`apply_child_env`]) when one is provided, else the
/// inherited process PATH. `None` means PATH is unset in both — the
/// child inherits that absence, while resolution treats it like the
/// empty list (see [`find_executable_in_path`]). Single source for
/// both child-env application and shell resolution.
#[cfg(unix)]
fn effective_path_env(inherited: Option<&str>, caller: &[(String, String)]) -> Option<String> {
    caller
        .iter()
        .rfind(|(key, _)| key == "PATH" && !is_herdr_key(key) && !is_pinentry_askpass_key(key))
        .map(|(_, value)| value.clone())
        .or_else(|| inherited.map(str::to_string))
}

/// True when `path` is an executable regular file (symlinks followed,
/// matching Go `os.Stat` in mvdan's `checkStat`): a regular file with
/// any execute bit set.
#[cfg(unix)]
fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

/// First executable regular file named `name` on `path_env`, in entry
/// order. Empty-entry semantics mirror Go `interp.LookPathDir`
/// (mvdan/sh `handler.go` `lookPathDir`, the lookup
/// `internal/shell/exec_unix.go` uses against the child env): an
/// empty PATH yields a single empty entry, and empty or `.` entries
/// mean `./<name>` in the child's cwd. Other relative entries also
/// resolve against the cwd (Go `checkStat` joins the handler dir).
#[cfg(unix)]
fn find_executable_in_path(path_env: &str, cwd: &Path, name: &str) -> Option<PathBuf> {
    // `split(':')` on "" yields one empty entry, matching mvdan's
    // empty-list fallback to `[""]`.
    for entry in path_env.split(':') {
        let candidate = if entry.is_empty() || entry == "." {
            cwd.join(name)
        } else {
            let dir = Path::new(entry);
            if dir.is_absolute() {
                dir.join(name)
            } else {
                cwd.join(dir).join(name)
            }
        };
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

/// Resolves the shell to spawn: `bash` on `path_env`, then the
/// `bash_fallbacks` in order, then `sh` on `path_env`, then the
/// `sh_fallbacks` in order. Fallbacks must be executable regular
/// files too. `None` when nothing matches.
#[cfg(unix)]
fn resolve_shell_with_fallbacks(
    path_env: &str,
    cwd: &Path,
    bash_fallbacks: &[PathBuf],
    sh_fallbacks: &[PathBuf],
) -> Option<PathBuf> {
    if let Some(bash) = find_executable_in_path(path_env, cwd, "bash") {
        return Some(bash);
    }
    if let Some(bash) = bash_fallbacks.iter().find(|p| is_executable_file(p)) {
        return Some(bash.clone());
    }
    if let Some(sh) = find_executable_in_path(path_env, cwd, "sh") {
        return Some(sh);
    }
    sh_fallbacks.iter().find(|p| is_executable_file(p)).cloned()
}

/// Production resolution: the child's effective PATH plus the default
/// absolute fallbacks. `$SHELL` is deliberately ignored — Go's
/// interpreter grammar is bash-like regardless of the user's shell.
#[cfg(unix)]
fn resolve_shell(path_env: &str, cwd: &Path) -> Option<PathBuf> {
    let bash_fallbacks: Vec<PathBuf> = SHELL_BASH_FALLBACKS.iter().map(PathBuf::from).collect();
    let sh_fallbacks: Vec<PathBuf> = SHELL_SH_FALLBACKS.iter().map(PathBuf::from).collect();
    resolve_shell_with_fallbacks(path_env, cwd, &bash_fallbacks, &sh_fallbacks)
}

/// Streams one pipe into a capped buffer in 64KiB chunks until EOF, the
/// run token fires, or the owning future goes away (`stop` sender drop).
/// On token cancel it keeps draining until EOF or the
/// `EXEC_GRACE + READER_DRAIN_SLACK` deadline measured from the cancel:
/// a trap handler may print for a while after SIGINT before exiting,
/// and a SIGINT-ignoring process is SIGKILLed at the grace deadline,
/// after which its final output must still be captured. (The previous
/// fixed 200ms drain window lost trap output slower than that.)
/// Dropping a pending `read` future here is safe: the only branch that
/// abandons one also stops reading for good.
#[cfg(unix)]
async fn pump<R>(
    mut reader: R,
    buffer: Arc<CappedBuffer>,
    token: CancellationToken,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin,
{
    let mut chunk = vec![0u8; READ_CHUNK_BYTES];
    loop {
        tokio::select! {
            biased;
            _ = token.cancelled() => {
                let deadline =
                    tokio::time::Instant::now() + EXEC_GRACE + READER_DRAIN_SLACK;
                loop {
                    let remaining =
                        deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _stopped = async { stop_rx.wait_for(|done| *done).await.is_ok() } => break,
                        result = tokio::time::timeout(remaining, reader.read(&mut chunk)) => match result {
                            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                            Ok(Ok(n)) => buffer.write(&chunk[..n]),
                        },
                    }
                }
                break;
            }
            // Map to `bool` so the watch `Ref` (not `Send`) never
            // reaches the select output held across the drain await.
            _stopped = async { stop_rx.wait_for(|done| *done).await.is_ok() } => break,
            result = reader.read(&mut chunk) => match result {
                Ok(0) => break,
                Ok(n) => buffer.write(&chunk[..n]),
                Err(_) => break,
            },
        }
    }
}

/// Sends `signal` to the process group led by `pid` (negative target).
#[cfg(unix)]
fn signal_group(pid: i32, signal: i32) -> io::Result<()> {
    if pid <= 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid pid"));
    }
    signal_target(-pid, signal)
}

/// Sends `signal` to the single process `pid`.
#[cfg(unix)]
fn signal_pid(pid: i32, signal: i32) -> io::Result<()> {
    if pid <= 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid pid"));
    }
    signal_target(pid, signal)
}

#[cfg(unix)]
fn signal_target(target: i32, signal: i32) -> io::Result<()> {
    // SAFETY: `kill` takes plain ints; no memory is dereferenced.
    let rc = unsafe { libc::kill(target, signal) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Current process-group id of `pid`, or -1 on error.
#[cfg(unix)]
fn process_group_id(pid: i32) -> i32 {
    if pid <= 0 {
        return -1;
    }
    // SAFETY: `getpgid` takes a plain int; no memory is dereferenced.
    unsafe { libc::getpgid(pid) }
}

/// True when `err` is ESRCH ("no such process/group").
#[cfg(unix)]
fn is_esrch(err: &io::Error) -> bool {
    err.raw_os_error() == Some(libc::ESRCH)
}

/// SIGINTs the process group, retrying briefly on ESRCH. ESRCH right
/// after spawn usually means the pre-exec `setsid` has not run yet
/// rather than that the group is gone: while the leader still exists
/// but its pgid is not set, signal the leader pid directly and retry
/// the group signal until the group forms. Returns `true` when the
/// leader process itself is gone (nothing left to signal).
#[cfg(unix)]
async fn sigint_group_with_retry(pid: i32) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
    loop {
        match signal_group(pid, libc::SIGINT) {
            Ok(()) => return false,
            Err(err) if !is_esrch(&err) => return false,
            Err(_) => {
                if matches!(signal_pid(pid, 0), Err(err) if is_esrch(&err)) {
                    return true;
                }
                if process_group_id(pid) != pid {
                    let _ = signal_pid(pid, libc::SIGINT);
                }
                if tokio::time::Instant::now() >= deadline {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

/// Cancellation escalation for one child process group. Runs as its own
/// task so it keeps honouring the token even if the `exec_stream`
/// future is dropped mid-run.
#[cfg(unix)]
async fn escalate(
    token: CancellationToken,
    pid: i32,
    mut leader_rx: tokio::sync::watch::Receiver<bool>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
) {
    // Wait for the run token itself. The stop watch only ends this task
    // on normal completion (value `true` sent by `exec_stream`); its
    // sender being dropped means the exec future was dropped, in which
    // case the token remains authoritative and we keep watching it —
    // a later cancel must still kill the group.
    tokio::select! {
        biased;
        _ = token.cancelled() => {}
        // Map to `bool` so the watch `Ref` (not `Send`) is dropped
        // before the `token.cancelled()` await below.
        stopped = async { stop_rx.wait_for(|done| *done).await.is_ok() } => {
            if stopped {
                return;
            }
            token.cancelled().await;
        }
    }
    if sigint_group_with_retry(pid).await {
        return;
    }
    let deadline = tokio::time::Instant::now() + EXEC_GRACE;
    tokio::select! {
        // Map to `bool` inside the branch future so the watch `Ref`
        // (not `Send`) is dropped before the sleep below.
        leader_done = async {
            leader_rx.wait_for(|done| *done).await.is_ok()
        } => {
            // The leader may exit on SIGINT while descendants live on;
            // stay until the grace expires unless the group is gone.
            if leader_done
                && matches!(signal_group(pid, 0), Err(err) if is_esrch(&err))
            {
                return;
            }
            tokio::time::sleep_until(deadline).await;
        }
        _ = tokio::time::sleep_until(deadline) => {}
    }
    let _ = signal_group(pid, libc::SIGKILL);
}

/// Test-only shell snippet that execs `sleep <secs>` after resetting
/// SIGINT to `SIG_DFL`.
///
/// Why not `trap - INT; exec sleep`: a signal ignored on entry to a
/// non-interactive bash cannot be trapped or reset by that shell
/// (POSIX), so under a harness that launches the test binary with
/// SIGINT ignored, `sleep` inherits the ignore and only the grace
/// SIGKILL ends it — the historical flake in the kill-timing tests.
/// A python3 resetter explicitly sets `SIG_DFL` before exec, which
/// works regardless of the inherited disposition. Where python3 is
/// unavailable the snippet falls back to plain `sleep`, which the
/// constant-derived test bounds still cover via the SIGKILL path.
#[cfg(test)]
pub(crate) fn sigint_default_sleep(secs: u32) -> String {
    format!(
        "if command -v python3 >/dev/null 2>&1; then \
         exec python3 -c 'import signal,os,sys; \
         signal.signal(signal.SIGINT, signal.SIG_DFL); \
         os.execvp(\"sleep\", [\"sleep\", sys.argv[1]])' {secs}; \
         else exec sleep {secs}; fi"
    )
}

// --- Truncate-for-persist + spill-to-file (port of truncate.go) -----------

/// Bounds shell output before it is stored in the session. Output inside
/// the limits (2000 lines / 50KiB) is returned unchanged. Anything larger
/// is written in full to a file under `<spill_dir>/shell-output/` and
/// replaced by its head and tail plus a pointer to that file. Truncated
/// output is stripped of ANSI sequences.
pub fn truncate_for_persist(output: &str, spill_dir: &Path) -> String {
    if within_budget(output) {
        return output.to_string();
    }
    let plain = strip_ansi(output);
    if within_budget(&plain) {
        return output.to_string();
    }

    let (head, tail) = head_and_tail(&plain);
    let omitted = plain
        .matches('\n')
        .count()
        .saturating_sub(head.matches('\n').count() + tail.matches('\n').count());
    let mut note = if omitted > 0 {
        format!("{omitted} lines omitted")
    } else {
        "output truncated".to_string()
    };
    if let Ok(path) = spill_output(&plain, spill_dir) {
        note += &format!(", full output: {}", path.display());
    }
    format!("{head}\n\n{note}\n\n{tail}")
}

fn within_budget(output: &str) -> bool {
    output.len() <= MAX_PERSISTED_BYTES
        && output.bytes().filter(|b| *b == b'\n').count() < MAX_PERSISTED_LINES
}

/// Splits output into leading and trailing parts, each bounded by both
/// the line and byte budget (half each side).
fn head_and_tail(output: &str) -> (String, String) {
    let lines: Vec<&str> = output.split('\n').collect();
    let half_lines = MAX_PERSISTED_LINES / 2;
    let half_bytes = MAX_PERSISTED_BYTES / 2;

    let (mut first, mut last) = (0usize, lines.len());
    let (mut head_bytes, mut tail_bytes) = (0usize, 0usize);
    while first < last {
        if first < half_lines && head_bytes + lines[first].len() < half_bytes {
            head_bytes += lines[first].len() + 1;
            first += 1;
            continue;
        }
        if lines.len() - last < half_lines && tail_bytes + lines[last - 1].len() < half_bytes {
            tail_bytes += lines[last - 1].len() + 1;
            last -= 1;
            continue;
        }
        break;
    }

    let mut head = lines[..first].join("\n");
    let mut tail = lines[last..].join("\n");
    // A line wider than the budget fits in neither end; keep as much of
    // it as the budget allows rather than returning nothing.
    if head.is_empty() {
        head = clip_head(lines[0], half_bytes).to_string();
    }
    if tail.is_empty() {
        tail = clip_tail(lines[lines.len() - 1], half_bytes).to_string();
    }
    (head, tail)
}

/// At most `n` bytes from the start of `s`, cut on a rune boundary.
fn clip_head(s: &str, n: usize) -> &str {
    if s.len() <= n {
        return s;
    }
    let bytes = s.as_bytes();
    let mut end = n;
    while end > 0 && !is_rune_start(bytes[end]) {
        end -= 1;
    }
    &s[..end]
}

/// At most `n` bytes from the end of `s`, cut on a rune boundary.
fn clip_tail(s: &str, n: usize) -> &str {
    if s.len() <= n {
        return s;
    }
    let bytes = s.as_bytes();
    let mut start = s.len() - n;
    while start < s.len() && !is_rune_start(bytes[start]) {
        start += 1;
    }
    &s[start..]
}

/// Go `utf8.RuneStart`: true when `b` is not a continuation byte.
fn is_rune_start(b: u8) -> bool {
    b & 0b1100_0000 != 0b1000_0000
}

/// Minimal ANSI stripper. Scope: CSI sequences (`ESC[` params/intermediates
/// then one final byte 0x40–0x7E, covering the common `m`/`K`/`H` forms),
/// OSC sequences (`ESC]` ... terminated by BEL or `ESC\`), ESC followed by
/// a charset designator (`ESC(` / `ESC)` / `ESC*` / `ESC+` plus one byte),
/// and any other two-byte escape. This is not a full VT parser.
pub(crate) fn strip_ansi(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != 0x1b {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        if i + 1 >= bytes.len() {
            break;
        }
        match bytes[i + 1] {
            b'[' => {
                let mut j = i + 2;
                while j < bytes.len() && (0x30..=0x3f).contains(&bytes[j]) {
                    j += 1;
                }
                while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                    j += 1;
                }
                if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                    j += 1;
                }
                i = j;
            }
            b']' => {
                let mut j = i + 2;
                while j < bytes.len() {
                    if bytes[j] == 0x07 {
                        j += 1;
                        break;
                    }
                    if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                        j += 2;
                        break;
                    }
                    j += 1;
                }
                i = j;
            }
            b'(' | b')' | b'*' | b'+' => {
                i = (i + 3).min(bytes.len());
            }
            _ => {
                i += 2;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Writes command output that was too large to keep in context to a file
/// the agent can read back, and returns that file's path. Files land in
/// `<spill_dir>/shell-output/output-<rand>.log`; an empty `spill_dir`
/// falls back to the system temp directory (no pruning there).
pub fn spill_output(plain: &str, spill_dir: &Path) -> io::Result<PathBuf> {
    let dir = if spill_dir.as_os_str().is_empty() {
        std::env::temp_dir()
    } else {
        let dir = spill_dir.join(SPILL_SUBDIR);
        let existed = dir.exists();
        std::fs::create_dir_all(&dir)?;
        if !existed {
            restrict_dir_permissions(&dir);
        }
        prune_spills(&dir);
        dir
    };

    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let mut last_exists: Option<io::Error> = None;
    for _ in 0..64 {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let n = SEQUENCE.fetch_add(1, Ordering::SeqCst);
        let name = format!(
            "{}{:x}-{}-{:x}{}",
            SPILL_PATTERN_PREFIX,
            nanos,
            std::process::id(),
            n,
            SPILL_PATTERN_SUFFIX
        );
        let path = dir.join(name);
        match create_spill_file(&path) {
            Ok(mut file) => {
                file.write_all(plain.as_bytes())?;
                return Ok(path);
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_exists = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_exists.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::AlreadyExists, "could not create spill file")
    }))
}

/// Creates a spill file with mode 0o600 where supported (Go `CreateTemp`).
fn create_spill_file(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }
    #[cfg(not(unix))]
    {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
    }
}

/// Tightens a freshly created spill directory to 0o700 on Unix.
fn restrict_dir_permissions(dir: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

/// Last spill sweep per directory in this process, throttling
/// sweeps to at most one per [`SPILL_SWEEP_INTERVAL`] per directory
/// (the first spill in a directory always sweeps).
static LAST_SPILL_SWEEP: LazyLock<Mutex<HashMap<PathBuf, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether a directory last swept at `last` is due for another
/// sweep at `now`: never swept, or swept at least
/// [`SPILL_SWEEP_INTERVAL`] ago.
fn spill_sweep_due(last: Option<Instant>, now: Instant) -> bool {
    last.is_none_or(|prev| now.duration_since(prev) >= SPILL_SWEEP_INTERVAL)
}

/// Deletes spill files older than the retention window, then the oldest
/// of what remains until the directory fits the size cap. Only files
/// matching `output-*.log` are touched. Sweeps are throttled per
/// directory (see [`LAST_SPILL_SWEEP`]).
fn prune_spills(dir: &Path) {
    {
        let mut swept = LAST_SPILL_SWEEP.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if !spill_sweep_due(swept.get(dir).copied(), now) {
            return;
        }
        swept.insert(dir.to_path_buf(), now);
    }

    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return,
    };
    let cutoff = SystemTime::now()
        .checked_sub(SPILL_RETENTION)
        .unwrap_or(UNIX_EPOCH);

    let mut kept: Vec<(PathBuf, SystemTime, u64)> = Vec::new();
    let mut kept_bytes: u64 = 0;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let matches = name
            .strip_prefix(SPILL_PATTERN_PREFIX)
            .is_some_and(|rest| rest.ends_with(SPILL_PATTERN_SUFFIX));
        if !matches {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
        if modified < cutoff {
            let _ = std::fs::remove_file(entry.path());
            continue;
        }
        kept_bytes += metadata.len();
        kept.push((entry.path(), modified, metadata.len()));
    }

    kept.sort_by_key(|entry| entry.1);
    for (path, _, size) in kept {
        if kept_bytes <= SPILL_DIR_LIMIT {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            kept_bytes -= size;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-shell-{}-{}-{n}",
            std::process::id(),
            tag
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn buffers() -> (Arc<CappedBuffer>, Arc<CappedBuffer>) {
        (
            Arc::new(CappedBuffer::new(crate::capped_buffer::MAX_KEPT_OUTPUT)),
            Arc::new(CappedBuffer::new(crate::capped_buffer::MAX_KEPT_OUTPUT)),
        )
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

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_captures_output_and_exit_code() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("basic");
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "echo out; echo err >&2; exit 3",
                &dir,
                &[],
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 3);
        assert!(out.string().contains("out"), "stdout: {}", out.string());
        assert!(err.string().contains("err"), "stderr: {}", err.string());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_passes_env() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("env");
        let env = vec![("CRUSH_TASK1_ENV".to_string(), "visible-1".to_string())];
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "printf %s \"$CRUSH_TASK1_ENV\"",
                &dir,
                &env,
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            out.string().contains("visible-1"),
            "stdout: {}",
            out.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Stdin bytes reach the child when supplied (hook payloads),
    /// and the plain `exec_stream` keeps null stdin (immediate EOF).
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_with_stdin_feeds_payload() {
        let dir = temp_dir("stdin");
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let outcome = Shell::new()
            .exec_stream_with_stdin(
                &token,
                "read -r line; printf 'got:%s' \"$line\"",
                &dir,
                &[],
                Some(b"payload-line\n"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert_eq!(out.string(), "got:payload-line");

        let (out, err) = buffers();
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "read -r line || printf eof",
                &dir,
                &[],
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert_eq!(out.string(), "eof", "null stdin reads as EOF");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I1: the child must lead its own session (`setsid`, Go
    /// `Setsid=true`), so `sid == pid` — and, as a new session leader,
    /// `pgrp == pid` too, which is what `kill(-pid)` signalling relies
    /// on. Deterministic without a ctty: `$$` is the resolved shell leader.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_child_leads_own_session() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("setsid");
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "ps -o pid=,sid=,pgrp= -p $$",
                &dir,
                &[],
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        let fields: Vec<&str> = printed.split_whitespace().collect();
        assert_eq!(fields.len(), 3, "ps output: {printed}");
        assert_eq!(
            fields[1], fields[0],
            "child sid {} must equal pid {} (own session): {printed}",
            fields[1], fields[0]
        );
        assert_eq!(
            fields[2], fields[0],
            "child pgrp {} must equal pid {} (own group): {printed}",
            fields[2], fields[0]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Writes `content` to `path` and marks it executable (0o755).
    #[cfg(unix)]
    fn write_executable(path: &Path, content: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, content).expect("write fake executable");
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake executable");
    }

    /// Non-login spawn: a login profile must not run (Go parity:
    /// `interp.Interactive(false)` in `newRunner`, `run.go:228-237`,
    /// loads no profile/rc). Regression test for the old `bash -lc`
    /// spawn, which sourced `~/.bash_profile` and leaked its marker.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_non_login_skips_bash_profile() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("nonlogin-cwd");
        let home = temp_dir("nonlogin-home");
        std::fs::write(
            home.join(".bash_profile"),
            "echo PROFILE_MARKER_SHOULD_NOT_APPEAR\n",
        )
        .expect("write .bash_profile");
        let bash_env = home.join("env.sh");
        std::fs::write(&bash_env, "echo BASH_ENV_MARKER_SHOULD_NOT_APPEAR\n")
            .expect("write BASH_ENV file");
        let env = vec![
            ("HOME".to_string(), home.to_string_lossy().into_owned()),
            (
                "BASH_ENV".to_string(),
                bash_env.to_string_lossy().into_owned(),
            ),
        ];
        let outcome = Shell::new()
            .exec_stream(&token, "echo hi", &dir, &env, out.clone(), err.clone())
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(out.string().contains("hi"), "stdout: {}", out.string());
        assert!(
            !out.string().contains("PROFILE_MARKER_SHOULD_NOT_APPEAR")
                && !err.string().contains("PROFILE_MARKER_SHOULD_NOT_APPEAR"),
            "login profile marker leaked into non-login spawn: stdout={} stderr={}",
            out.string(),
            err.string()
        );
        assert!(
            !out.string().contains("BASH_ENV_MARKER_SHOULD_NOT_APPEAR")
                && !err.string().contains("BASH_ENV_MARKER_SHOULD_NOT_APPEAR"),
            "BASH_ENV startup file leaked into non-login spawn: stdout={} stderr={}",
            out.string(),
            err.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Resolution follows the child's effective PATH, not the
    /// supervisor process PATH: the fake `bash` exists only in the
    /// caller-supplied PATH dir (the process PATH has no such dir),
    /// so only child-PATH resolution can run it. The fake records
    /// its first argument, pinning the non-login `-c` spawn (the old
    /// `-lc` would record `-lc`).
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_resolves_shell_via_caller_path_not_process_path() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("callerpath-cwd");
        let fake_bin = temp_dir("callerpath-bin");
        write_executable(
            &fake_bin.join("bash"),
            "#!/bin/sh\necho \"FAKE_BASH_MARKER args=$1\"\nexec /bin/sh \"$@\"\n",
        );
        let env = vec![("PATH".to_string(), fake_bin.to_string_lossy().into_owned())];
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "echo real-output",
                &dir,
                &env,
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            out.string().contains("FAKE_BASH_MARKER"),
            "fake bash from caller PATH did not run: stdout={} stderr={}",
            out.string(),
            err.string()
        );
        assert!(
            out.string().contains("real-output"),
            "command did not run under fake bash: {}",
            out.string()
        );
        assert!(
            out.string().contains("args=-c"),
            "fake bash must be spawned non-login with -c: {}",
            out.string()
        );
        assert!(
            !out.string().contains("args=-lc"),
            "fake bash spawned with login -lc: {}",
            out.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&fake_bin);
    }

    /// Single-source effective PATH: caller entries beat inherited,
    /// the last caller PATH wins (matching `Command::env` last-wins),
    /// and unset-everywhere stays `None` (distinct from empty).
    #[cfg(unix)]
    #[test]
    fn effective_path_env_caller_wins_last_wins() {
        let caller = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect()
        };
        assert_eq!(
            effective_path_env(Some("/inherited"), &[]),
            Some("/inherited".to_string())
        );
        assert_eq!(
            effective_path_env(Some("/inherited"), &caller(&[("PATH", "/caller")])),
            Some("/caller".to_string())
        );
        assert_eq!(
            effective_path_env(
                Some("/inherited"),
                &caller(&[("PATH", "/first"), ("PATH", "/second")])
            ),
            Some("/second".to_string())
        );
        assert_eq!(effective_path_env(None, &[]), None);
        assert_eq!(
            effective_path_env(Some(""), &[]),
            Some(String::new()),
            "present-but-empty inherited PATH stays Some(empty)"
        );
        assert_eq!(
            effective_path_env(Some("/inherited"), &caller(&[("PATH", "")])),
            Some(String::new()),
            "empty caller PATH overrides inherited"
        );
    }

    /// Resolution order, PATH leg: entries are searched in order for
    /// an executable regular file named `bash`; directories and
    /// non-executable files named `bash` are skipped.
    #[cfg(unix)]
    #[test]
    fn resolve_shell_searches_path_bash_in_order_skipping_nonexecutables() {
        use std::os::unix::fs::PermissionsExt;
        let base = temp_dir("resolve-path");
        let dir_dir = base.join("dir-entry");
        std::fs::create_dir_all(dir_dir.join("bash")).expect("mkdir bash dir");
        let dir_noexec = base.join("noexec");
        std::fs::create_dir_all(&dir_noexec).expect("mkdir noexec");
        std::fs::write(dir_noexec.join("bash"), "not executable\n").expect("write noexec bash");
        std::fs::set_permissions(
            dir_noexec.join("bash"),
            std::fs::Permissions::from_mode(0o644),
        )
        .expect("chmod 644");
        let dir_exec = base.join("exec");
        std::fs::create_dir_all(&dir_exec).expect("mkdir exec");
        write_executable(&dir_exec.join("bash"), "#!/bin/sh\n");
        let dir_later = base.join("later");
        std::fs::create_dir_all(&dir_later).expect("mkdir later");
        write_executable(&dir_later.join("bash"), "#!/bin/sh\n");

        let path_env = format!(
            "{}:{}:{}:{}",
            dir_dir.display(),
            dir_noexec.display(),
            dir_exec.display(),
            dir_later.display()
        );
        assert_eq!(
            resolve_shell_with_fallbacks(&path_env, &base, &[], &[]),
            Some(dir_exec.join("bash"))
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Resolution order, fallback legs: absolute `bash` fallbacks
    /// beat a PATH `sh`; a PATH `sh` beats the `sh` fallbacks.
    #[cfg(unix)]
    #[test]
    fn resolve_shell_fallback_order_bash_absolutes_then_path_sh() {
        let base = temp_dir("resolve-fallbacks");
        let path_dir = base.join("pathbin");
        std::fs::create_dir_all(&path_dir).expect("mkdir pathbin");
        write_executable(&path_dir.join("sh"), "#!/bin/sh\n");
        let fb_bash_missing = base.join("missing-bash");
        let fb_bash = base.join("fallback-bash");
        write_executable(&fb_bash, "#!/bin/sh\n");
        let fb_sh = base.join("fallback-sh");
        write_executable(&fb_sh, "#!/bin/sh\n");
        let path_env = path_dir.to_string_lossy().into_owned();

        // Absolute bash fallback wins over PATH sh; missing fallback
        // entries are skipped in order.
        assert_eq!(
            resolve_shell_with_fallbacks(
                &path_env,
                &base,
                &[fb_bash_missing.clone(), fb_bash.clone()],
                std::slice::from_ref(&fb_sh)
            ),
            Some(fb_bash.clone())
        );
        // No bash anywhere: PATH sh wins over sh fallbacks.
        assert_eq!(
            resolve_shell_with_fallbacks(&path_env, &base, &[], std::slice::from_ref(&fb_sh)),
            Some(path_dir.join("sh"))
        );
        // No PATH sh either: sh fallbacks in order, missing skipped.
        assert_eq!(
            resolve_shell_with_fallbacks(
                &base.join("empty").to_string_lossy(),
                &base,
                &[],
                &[fb_bash_missing.clone(), fb_sh.clone()]
            ),
            Some(fb_sh)
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Empty search: no PATH hit and no fallback roots resolves to
    /// `None`, and the spawn error string names the failure in the
    /// existing `failed to start shell: ...` shape.
    #[cfg(unix)]
    #[test]
    fn resolve_shell_no_match_returns_none_with_spawn_error_string() {
        let base = temp_dir("resolve-none");
        assert_eq!(
            resolve_shell_with_fallbacks("", &base, &[], &[]),
            None,
            "empty PATH + empty roots must not resolve (cwd has no shell)"
        );
        assert_eq!(
            NO_SHELL_ERROR,
            "failed to start shell: no bash or sh found on PATH\n"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Empty PATH entries mean the child's cwd, per Go
    /// `interp.LookPathDir` (`mvdan/sh` `handler.go` `lookPathDir`:
    /// an empty PATH list becomes `[""]`, and `""`/`"."` entries map
    /// to `./file` resolved against the handler dir). Relative
    /// entries likewise resolve against the cwd, matching Go
    /// `checkStat` joining the handler dir.
    #[cfg(unix)]
    #[test]
    fn resolve_shell_empty_and_dot_entries_mean_cwd() {
        let base = temp_dir("resolve-cwd");
        write_executable(&base.join("bash"), "#!/bin/sh\n");
        let missing = base.join("missing").to_string_lossy().into_owned();
        for path_env in [
            String::new(),
            format!("{missing}:."),
            format!("{missing}::also-missing"),
        ] {
            assert_eq!(
                resolve_shell_with_fallbacks(&path_env, &base, &[], &[]),
                Some(base.join("bash")),
                "PATH {path_env:?} must find cwd bash"
            );
        }
        assert_eq!(
            resolve_shell_with_fallbacks(&missing, &base, &[], &[]),
            None,
            "plain missing PATH entry must not find cwd bash"
        );

        let rel_bin = base.join("sub").join("bin");
        std::fs::create_dir_all(&rel_bin).expect("mkdir sub bin");
        write_executable(&rel_bin.join("bash"), "#!/bin/sh\n");
        std::fs::remove_file(base.join("bash")).expect("remove cwd bash");
        assert_eq!(
            resolve_shell_with_fallbacks("sub/bin", &base, &[], &[]),
            Some(rel_bin.join("bash")),
            "relative PATH entry resolves against cwd"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    /// I2: a NUL byte in the command must fail fast with exit -1 and
    /// stderr text (spawn-failure surfacing), never panic.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_rejects_nul_in_command() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("nulcmd");
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            Shell::new().exec_stream(&token, "echo hi\u{0}there", &dir, &[], out, err.clone()),
        )
        .await
        .expect("NUL command must fail promptly, not hang");
        assert_eq!(outcome.exit_code, -1);
        assert!(
            err.string().contains("NUL"),
            "stderr names the problem: {}",
            err.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I2: a NUL byte in an env entry (value or key) must likewise
    /// fail fast with exit -1 instead of panicking in `Command::env`.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_rejects_nul_in_env() {
        let token = CancellationToken::new();
        let dir = temp_dir("nulenv");

        let (out, err) = buffers();
        let env_value = vec![("CRUSH_NUL_VALUE".to_string(), "a\u{0}b".to_string())];
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            Shell::new().exec_stream(&token, "echo hi", &dir, &env_value, out, err.clone()),
        )
        .await
        .expect("NUL env value must fail promptly, not hang");
        assert_eq!(outcome.exit_code, -1);
        assert!(
            err.string().contains("NUL"),
            "stderr names the problem: {}",
            err.string()
        );

        let (out, err) = buffers();
        let env_key = vec![("CRUSH_NUL\u{0}KEY".to_string(), "value".to_string())];
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            Shell::new().exec_stream(&token, "echo hi", &dir, &env_key, out, err.clone()),
        )
        .await
        .expect("NUL env key must fail promptly, not hang");
        assert_eq!(outcome.exit_code, -1);
        assert!(
            err.string().contains("NUL"),
            "stderr names the problem: {}",
            err.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I3: forced markers + noninteractive vars win over parent and
    /// caller env; `HERDR_*` keys from the parent (and caller) env
    /// never reach the child; unrelated caller vars survive.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_forces_env_hygiene_and_strips_herdr() {
        // SAFETY: this test binary's other tests do not read
        // `HERDR_FOO`, and every shell child strips `HERDR_*` anyway,
        // so mutating it for the duration of this one spawn is safe.
        unsafe { std::env::set_var("HERDR_FOO", "leaked") };

        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("envhygiene");
        let env = vec![
            ("GIT_EDITOR".to_string(), "nvim".to_string()),
            ("CRUSH".to_string(), "nope".to_string()),
            ("HERDR_BAR".to_string(), "caller-leaked".to_string()),
            ("CRUSH_KEEP_ME".to_string(), "keep".to_string()),
        ];
        let outcome = Shell::new()
            .exec_stream(&token, "printenv", &dir, &env, out.clone(), err.clone())
            .await;

        // SAFETY: see the set above; restore the original absence.
        unsafe { std::env::remove_var("HERDR_FOO") };

        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        for want in [
            "CRUSH=1\n",
            "AGENT=crush\n",
            "AI_AGENT=crush\n",
            "TERM=xterm-256color\n",
            "GIT_EDITOR=false\n",
            "EDITOR=false\n",
            "VISUAL=false\n",
            "JJ_EDITOR=false\n",
            "JJ_PAGER=cat\n",
            "GIT_PAGER=cat\n",
            "PAGER=cat\n",
            "CRUSH_KEEP_ME=keep\n",
        ] {
            assert!(
                printed.contains(want),
                "child env missing {want:?}: {printed}"
            );
        }
        assert!(
            !printed.contains("HERDR_FOO"),
            "parent HERDR_FOO leaked to child: {printed}"
        );
        assert!(
            !printed.contains("HERDR_BAR"),
            "caller HERDR_BAR leaked to child: {printed}"
        );
        assert!(
            !printed.contains("GIT_EDITOR=nvim"),
            "caller GIT_EDITOR must be overridden: {printed}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Pinentry/askpass redirect keys emitted by Go
    /// `pinentry.GitWrapperEnv` (`internal/pinentry/integration.go:80-92`)
    /// and `sshaskpass.AskpassEnv` (`internal/sshaskpass/integration.go:57-68`)
    /// must never reach a shell child, from inherited or caller env.
    /// Go `withNonInteractiveEnv` (`internal/shell/run.go:281-313`) strips
    /// exactly those keys before appending its own values; the Rust
    /// supervisor has no wrapper injection yet, so the keys are removed
    /// outright. Indexed `GIT_CONFIG_*_1` keys are not emitted by Go, so
    /// they survive (inert without `GIT_CONFIG_COUNT`).
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_strips_pinentry_and_askpass_env() {
        const KEYS: [&str; 7] = [
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "CRUSH_PINENTRY_SOCK",
            "SSH_ASKPASS",
            "SSH_ASKPASS_REQUIRE",
            "CRUSH_SSH_SOCK",
        ];
        // SAFETY: same rationale as the HERDR test above; restored below.
        for key in KEYS {
            unsafe { std::env::set_var(key, "leaked-parent") };
        }
        unsafe { std::env::set_var("GIT_CONFIG_KEY_1", "user.key1") };
        unsafe { std::env::set_var("GIT_CONFIG_VALUE_1", "user-value-1") };

        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("pinentry");
        let mut env: Vec<(String, String)> = KEYS
            .iter()
            .map(|k| ((*k).to_string(), "leaked-caller".to_string()))
            .collect();
        env.push(("GIT_EDITOR".to_string(), "nvim".to_string()));
        env.push(("GIT_CONFIG_KEY_1".to_string(), "caller.key1".to_string()));
        env.push((
            "GIT_CONFIG_VALUE_1".to_string(),
            "caller-value-1".to_string(),
        ));
        let outcome = Shell::new()
            .exec_stream(&token, "printenv", &dir, &env, out.clone(), err.clone())
            .await;

        // SAFETY: see the set above; restore the original absence.
        for key in KEYS {
            unsafe { std::env::remove_var(key) };
        }
        unsafe { std::env::remove_var("GIT_CONFIG_KEY_1") };
        unsafe { std::env::remove_var("GIT_CONFIG_VALUE_1") };

        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        for key in KEYS {
            assert!(
                !printed
                    .lines()
                    .any(|line| line == format!("{key}=leaked-parent")
                        || line == format!("{key}=leaked-caller")
                        || line.starts_with(&format!("{key}="))),
                "pinentry/askpass key {key} leaked to child: {printed}"
            );
        }
        assert!(
            printed.contains("GIT_CONFIG_VALUE_1=caller-value-1\n"),
            "indexed GIT_CONFIG_VALUE_1 must survive per Go parity: {printed}"
        );
        assert!(
            printed.contains("GIT_CONFIG_KEY_1=caller.key1\n"),
            "indexed GIT_CONFIG_KEY_1 must survive per Go parity: {printed}"
        );
        assert!(
            printed.contains("GIT_EDITOR=false\n"),
            "forced noninteractive vars must still win: {printed}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Enabled integration: the four git-wrapper vars replace any
    /// inherited/caller stale values (Go `withNonInteractiveEnv`
    /// override semantics), while the ssh askpass keys stay stripped.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_injects_pinentry_env_when_enabled() {
        use std::time::Duration;

        use crate::pinentry::PinentryIntegration;

        let integ = PinentryIntegration::start(
            std::path::Path::new("/bin/crush"),
            Duration::ZERO,
            std::sync::Arc::new(Vec::new),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let wrapper = integ.wrapper_path().display().to_string();
        let socket = integ.socket_path().display().to_string();

        // SAFETY: same rationale as the strip test above; restored below.
        unsafe {
            std::env::set_var("GIT_CONFIG_COUNT", "9");
            std::env::set_var("CRUSH_PINENTRY_SOCK", "/stale/parent.sock");
            std::env::set_var("SSH_ASKPASS", "/stale/askpass");
        }

        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("pinentry-enabled");
        let env: Vec<(String, String)> = vec![
            ("GIT_CONFIG_COUNT".to_string(), "7".to_string()),
            (
                "GIT_CONFIG_VALUE_0".to_string(),
                "/stale/wrapper".to_string(),
            ),
            ("CRUSH_PINENTRY_SOCK".to_string(), "/stale.sock".to_string()),
            ("SSH_ASKPASS".to_string(), "/stale-askpass".to_string()),
        ];
        let outcome = Shell::with_pinentry(Some(integ.clone()))
            .exec_stream(&token, "printenv", &dir, &env, out.clone(), err.clone())
            .await;

        // SAFETY: see the set above; restore the original absence.
        unsafe {
            std::env::remove_var("GIT_CONFIG_COUNT");
            std::env::remove_var("CRUSH_PINENTRY_SOCK");
            std::env::remove_var("SSH_ASKPASS");
        }

        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        assert!(
            printed.contains("GIT_CONFIG_COUNT=1\n"),
            "wrapper count replaces stale: {printed}"
        );
        assert!(
            printed.contains("GIT_CONFIG_KEY_0=gpg.program\n"),
            "gpg.program key injected: {printed}"
        );
        assert!(
            printed.contains(&format!("GIT_CONFIG_VALUE_0={wrapper}\n")),
            "wrapper value injected: {printed}"
        );
        assert!(
            printed.contains(&format!("CRUSH_PINENTRY_SOCK={socket}\n")),
            "socket injected: {printed}"
        );
        assert!(
            !printed.contains("/stale"),
            "no stale redirect survives: {printed}"
        );
        assert!(
            !printed.lines().any(|l| l.starts_with("SSH_ASKPASS=")),
            "ssh askpass still stripped without the ssh integration: {printed}"
        );
        drop(integ);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Enabled ssh askpass: the three `AskpassEnv` vars replace any
    /// inherited/caller stale values (Go `withNonInteractiveEnv`
    /// override semantics), while the pinentry git-wrapper keys stay
    /// stripped without the pinentry integration.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_injects_ssh_askpass_env_when_enabled() {
        use std::time::Duration;

        use crate::sshaskpass::SshAskpassIntegration;

        let integ = SshAskpassIntegration::start(
            std::path::Path::new("/bin/crush"),
            std::sync::Arc::new(Vec::new),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let wrapper = integ.wrapper_path().display().to_string();
        let socket = integ.socket_path().display().to_string();

        // SAFETY: same rationale as the strip test above; restored below.
        unsafe {
            std::env::set_var("SSH_ASKPASS", "/stale/parent-askpass");
            std::env::set_var("SSH_ASKPASS_REQUIRE", "never");
            std::env::set_var("CRUSH_SSH_SOCK", "/stale/parent.sock");
        }

        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("sshaskpass-enabled");
        let env: Vec<(String, String)> = vec![
            ("SSH_ASKPASS".to_string(), "/stale-askpass".to_string()),
            ("SSH_ASKPASS_REQUIRE".to_string(), "never".to_string()),
            ("CRUSH_SSH_SOCK".to_string(), "/stale.sock".to_string()),
        ];
        let outcome = Shell::with_ssh_askpass(Some(integ.clone()))
            .exec_stream(&token, "printenv", &dir, &env, out.clone(), err.clone())
            .await;

        // SAFETY: see the set above; restore the original absence.
        unsafe {
            std::env::remove_var("SSH_ASKPASS");
            std::env::remove_var("SSH_ASKPASS_REQUIRE");
            std::env::remove_var("CRUSH_SSH_SOCK");
        }

        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        assert!(
            printed.contains(&format!("SSH_ASKPASS={wrapper}\n")),
            "wrapper replaces stale askpass: {printed}"
        );
        assert!(
            printed.contains("SSH_ASKPASS_REQUIRE=force\n"),
            "require mode forced: {printed}"
        );
        assert!(
            printed.contains(&format!("CRUSH_SSH_SOCK={socket}\n")),
            "socket injected: {printed}"
        );
        assert!(
            !printed.contains("/stale"),
            "no stale redirect survives: {printed}"
        );
        assert!(
            !printed.lines().any(|l| l.starts_with("GIT_CONFIG_COUNT=")),
            "pinentry keys still stripped without pinentry integration: {printed}"
        );
        assert_eq!(
            printed.matches("SSH_ASKPASS=").count(),
            1,
            "exactly one SSH_ASKPASS (SSH_ASKPASS_REQUIRE excluded by =): {printed}"
        );
        drop(integ);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Both integrations enabled: all seven redirect vars are present
    /// with live values (Go `withNonInteractiveEnv` unions both env
    /// sets), replacing every stale inherited/caller value exactly
    /// once.
    #[cfg(unix)]
    #[tokio::test]
    async fn exec_stream_injects_both_integrations_env_when_enabled() {
        use std::time::Duration;

        use crate::pinentry::PinentryIntegration;
        use crate::sshaskpass::SshAskpassIntegration;

        let pin = PinentryIntegration::start(
            std::path::Path::new("/bin/crush"),
            Duration::ZERO,
            std::sync::Arc::new(Vec::new),
            Duration::from_secs(10),
        )
        .expect("pinentry integration starts");
        let ssh = SshAskpassIntegration::start(
            std::path::Path::new("/bin/crush"),
            std::sync::Arc::new(Vec::new),
            Duration::from_secs(10),
        )
        .expect("ssh askpass integration starts");
        let pin_wrapper = pin.wrapper_path().display().to_string();
        let pin_socket = pin.socket_path().display().to_string();
        let ssh_wrapper = ssh.wrapper_path().display().to_string();
        let ssh_socket = ssh.socket_path().display().to_string();

        const STALE_KEYS: [&str; 7] = [
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "CRUSH_PINENTRY_SOCK",
            "SSH_ASKPASS",
            "SSH_ASKPASS_REQUIRE",
            "CRUSH_SSH_SOCK",
        ];
        // SAFETY: same rationale as the strip test above; restored below.
        unsafe {
            for key in STALE_KEYS {
                std::env::set_var(key, "/stale-parent");
            }
        }

        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("both-enabled");
        let env: Vec<(String, String)> = STALE_KEYS
            .iter()
            .map(|k| ((*k).to_string(), "/stale-caller".to_string()))
            .collect();
        let shell = Shell {
            pinentry: Some(pin.clone()),
            sshaskpass: Some(ssh.clone()),
        };
        let outcome = shell
            .exec_stream(&token, "printenv", &dir, &env, out.clone(), err.clone())
            .await;

        // SAFETY: see the set above; restore the original absence.
        unsafe {
            for key in STALE_KEYS {
                std::env::remove_var(key);
            }
        }

        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let printed = out.string();
        for want in [
            "GIT_CONFIG_COUNT=1\n".to_string(),
            "GIT_CONFIG_KEY_0=gpg.program\n".to_string(),
            format!("GIT_CONFIG_VALUE_0={pin_wrapper}\n"),
            format!("CRUSH_PINENTRY_SOCK={pin_socket}\n"),
            format!("SSH_ASKPASS={ssh_wrapper}\n"),
            "SSH_ASKPASS_REQUIRE=force\n".to_string(),
            format!("CRUSH_SSH_SOCK={ssh_socket}\n"),
        ] {
            assert!(
                printed.contains(&want),
                "both-enabled env missing {want:?}: {printed}"
            );
            let key = want.split('=').next().expect("key");
            assert_eq!(
                printed
                    .lines()
                    .filter(|line| line.starts_with(&format!("{key}=")))
                    .count(),
                1,
                "exactly one {key} (no stale dupes): {printed}"
            );
        }
        assert!(
            !printed.contains("/stale"),
            "no stale value from either integration survives: {printed}"
        );
        drop(pin);
        drop(ssh);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Fake plain `gpg`: echoes argv to stdout, drains stdin into
    /// `$FAKE_GPG_STDIN_LOG`, prints a stderr line, exits
    /// `$FAKE_GPG_EXIT`. Lets shell-seam tests assert byte-level
    /// passthrough (argv/exit/stderr/stdin) for condition misses.
    #[cfg(unix)]
    const FAKE_GPG_SHELL: &str = r#"#!/bin/sh
printf 'GPG'
for a in "$@"; do printf ' <%s>' "$a"; done
printf '\n'
printf 'GNUPGHOME=<%s>\n' "${GNUPGHOME:-}" >> "${FAKE_GPG_ENV_LOG:-/dev/null}"
cat > "${FAKE_GPG_STDIN_LOG:-/dev/null}"
printf 'gpg-stderr\n' >&2
exit "${FAKE_GPG_EXIT:-0}"
"#;

    /// Fake `__pinentry-gpg` relay: logs every argv to
    /// `$FAKE_RELAY_LOG`, exits `$FAKE_RELAY_EXIT`. The real relay's
    /// loopback/cancel semantics are covered by the pinentry unit
    /// tests; the shell seam only needs to prove the shim execs it
    /// with verbatim argv and propagates its exit status.
    #[cfg(unix)]
    const FAKE_RELAY_SHELL: &str = r#"#!/bin/sh
{
  printf 'RELAY'
  for a in "$@"; do printf ' <%s>' "$a"; done
  printf '\n'
  printf 'ENV argv0=<%s> gnupghome=<%s>\n' "${CRUSH_GPG_ARGV0:-}" "${GNUPGHOME:-}"
} >> "${FAKE_RELAY_LOG:-/dev/null}"
exit "${FAKE_RELAY_EXIT:-0}"
"#;

    /// Seam fixture: a root with `bin/gpg` + `bin/gpg2` fakes and a
    /// fake relay binary, plus a started integration whose
    /// executable is the fake relay (so the shim execs it).
    #[cfg(unix)]
    struct GpgInterceptFixture {
        dir: PathBuf,
        relay_log: PathBuf,
        stdin_log: PathBuf,
        gpg_env_log: PathBuf,
        integ: std::sync::Arc<crate::pinentry::PinentryIntegration>,
    }

    #[cfg(unix)]
    fn gpg_intercept_fixture(tag: &str) -> GpgInterceptFixture {
        use std::time::Duration;

        use crate::pinentry::PinentryIntegration;

        let dir = temp_dir(tag);
        let bin = dir.join("bin");
        std::fs::create_dir_all(&bin).expect("bin dir");
        write_executable(&bin.join("gpg"), FAKE_GPG_SHELL);
        write_executable(&bin.join("gpg2"), FAKE_GPG_SHELL);
        let relay = dir.join("fake-relay");
        write_executable(&relay, FAKE_RELAY_SHELL);
        let integ = PinentryIntegration::start(
            &relay,
            Duration::ZERO,
            std::sync::Arc::new(Vec::new),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        GpgInterceptFixture {
            relay_log: dir.join("relay.log"),
            stdin_log: dir.join("stdin.log"),
            gpg_env_log: dir.join("gpg-env.log"),
            dir,
            integ,
        }
    }

    /// Caller env prefixing the fake bin dir on PATH plus the fake
    /// knobs; `gpg_exit`/`relay_exit` steer the fakes.
    #[cfg(unix)]
    fn gpg_intercept_env(
        fx: &GpgInterceptFixture,
        gpg_exit: &str,
        relay_exit: &str,
    ) -> Vec<(String, String)> {
        let path = format!(
            "{}:{}",
            fx.dir.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        vec![
            ("PATH".to_string(), path),
            ("FAKE_GPG_EXIT".to_string(), gpg_exit.to_string()),
            ("FAKE_RELAY_EXIT".to_string(), relay_exit.to_string()),
            (
                "FAKE_RELAY_LOG".to_string(),
                fx.relay_log.display().to_string(),
            ),
            (
                "FAKE_GPG_STDIN_LOG".to_string(),
                fx.stdin_log.display().to_string(),
            ),
            (
                "FAKE_GPG_ENV_LOG".to_string(),
                fx.gpg_env_log.display().to_string(),
            ),
        ]
    }

    #[cfg(unix)]
    fn gpg_intercept_relay_log(fx: &GpgInterceptFixture) -> String {
        std::fs::read_to_string(&fx.relay_log).unwrap_or_default()
    }

    /// Go-parity condition table, hit rows (credential ops without
    /// own pinentry management — `gpg.go:515-563`): the shim must
    /// run the relay with verbatim argv and never run plain gpg.
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_shim_hits_exec_relay_with_verbatim_argv() {
        let fx = gpg_intercept_fixture("gpg-intercept-hits");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let env = gpg_intercept_env(&fx, "7", "5");
        let token = CancellationToken::new();

        // The shim unsets BASH_ENV while sourcing (functions stay
        // defined in this shell, descendant bashes do not re-source
        // it, and the variable never leaks into child env).
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "printenv BASH_ENV",
                &fx.dir,
                &env,
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(
            outcome.exit_code,
            1,
            "BASH_ENV unset by shim (printenv misses): stderr {}",
            err.string()
        );
        assert!(
            out.string().is_empty(),
            "BASH_ENV must not leak: {}",
            out.string()
        );

        let hits: [(&str, &str); 11] = [
            ("gpg --sign f", "RELAY <__pinentry-gpg> <--sign> <f>"),
            ("gpg -s f", "RELAY <__pinentry-gpg> <-s> <f>"),
            ("gpg -bsau KEYID", "RELAY <__pinentry-gpg> <-bsau> <KEYID>"),
            (
                "gpg --clearsign f",
                "RELAY <__pinentry-gpg> <--clearsign> <f>",
            ),
            (
                "gpg --clear-sign f",
                "RELAY <__pinentry-gpg> <--clear-sign> <f>",
            ),
            (
                "gpg --detach-sign f",
                "RELAY <__pinentry-gpg> <--detach-sign> <f>",
            ),
            (
                "gpg --decrypt f.gpg",
                "RELAY <__pinentry-gpg> <--decrypt> <f.gpg>",
            ),
            ("gpg -d f.gpg", "RELAY <__pinentry-gpg> <-d> <f.gpg>"),
            ("gpg -c f", "RELAY <__pinentry-gpg> <-c> <f>"),
            (
                "gpg --symmetric f",
                "RELAY <__pinentry-gpg> <--symmetric> <f>",
            ),
            ("gpg2 -s f", "RELAY <__pinentry-gpg> <-s> <f>"),
        ];
        for (command, want_log) in hits {
            let _ = std::fs::write(&fx.relay_log, "");
            let (out, err) = buffers();
            let outcome = shell
                .exec_stream(&token, command, &fx.dir, &env, out.clone(), err.clone())
                .await;
            assert_eq!(
                outcome.exit_code,
                5,
                "relay exit propagates for {command:?}: stderr {}",
                err.string()
            );
            assert_eq!(
                gpg_intercept_relay_log(&fx)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .trim(),
                want_log,
                "relay argv verbatim for {command:?}"
            );
            assert!(
                !out.string().contains("GPG <"),
                "plain gpg must not run on hit {command:?}: {}",
                out.string()
            );
        }
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// Go-parity condition table, miss rows: plain gpg runs
    /// byte-identical (argv/exit/stderr/stdin) and the relay is
    /// never exec'd. (Regression guard: passes before the seam
    /// lands because plain exec is today's behavior; the hit test
    /// above is the red-first driver.)
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_shim_misses_run_plain_gpg_verbatim() {
        let fx = gpg_intercept_fixture("gpg-intercept-misses");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let env = gpg_intercept_env(&fx, "7", "5");
        let token = CancellationToken::new();

        let misses: [(&str, &str); 9] = [
            ("gpg --list-keys", "GPG <--list-keys>"),
            ("gpg --verify sig f", "GPG <--verify> <sig> <f>"),
            ("gpg", "GPG"),
            ("gpg -e f", "GPG <-e> <f>"),
            (
                "gpg --passphrase-fd 0 -s f",
                "GPG <--passphrase-fd> <0> <-s> <f>",
            ),
            (
                "gpg --passphrase=secret -s f",
                "GPG <--passphrase=secret> <-s> <f>",
            ),
            (
                "gpg --pinentry-mode loopback -s f",
                "GPG <--pinentry-mode> <loopback> <-s> <f>",
            ),
            (
                "gpg --pinentry-mode=loopback -s f",
                "GPG <--pinentry-mode=loopback> <-s> <f>",
            ),
            ("gpg2 --list-keys", "GPG <--list-keys>"),
        ];
        for (command, want_out) in misses {
            let _ = std::fs::write(&fx.relay_log, "");
            let (out, err) = buffers();
            let outcome = shell
                .exec_stream(&token, command, &fx.dir, &env, out.clone(), err.clone())
                .await;
            assert_eq!(
                outcome.exit_code, 7,
                "plain gpg exit passthrough for {command:?}"
            );
            assert_eq!(
                out.string().trim(),
                want_out,
                "plain argv verbatim for {command:?}"
            );
            assert!(
                err.string().contains("gpg-stderr"),
                "plain stderr passthrough for {command:?}: {}",
                err.string()
            );
            assert!(
                gpg_intercept_relay_log(&fx).is_empty(),
                "relay must not run on miss {command:?}"
            );
        }

        // Stdin reaches plain gpg unspooled on a miss.
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream_with_stdin(
                &token,
                "gpg --list-keys",
                &fx.dir,
                &env,
                Some(b"payload-bytes"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 7, "stderr: {}", err.string());
        assert_eq!(
            std::fs::read(&fx.stdin_log)
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default(),
            "payload-bytes",
            "stdin passthrough on miss"
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// Relay exit codes propagate through the bash `exec`: cancel
    /// surfaces as gpg's exit 2 (`wrapper_exit_code` parity — the
    /// relay's own cancel→2 mapping is unit-tested in pinentry.rs).
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_relay_exit_code_propagates_through_bash() {
        let fx = gpg_intercept_fixture("gpg-intercept-exit");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();

        let (out, err) = buffers();
        let env = gpg_intercept_env(&fx, "7", "2");
        let outcome = shell
            .exec_stream(
                &token,
                "gpg --detach-sign --local-user KEYID123",
                &fx.dir,
                &env,
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 2, "relay cancel exit 2 propagates");
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// Without the integration there is no shim: `BASH_ENV` stays
    /// stripped and even a credential op runs plain gpg.
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_absent_without_integration() {
        let fx = gpg_intercept_fixture("gpg-intercept-absent");
        let env = gpg_intercept_env(&fx, "7", "5");
        let token = CancellationToken::new();

        let (out, err) = buffers();
        let outcome = Shell::new()
            .exec_stream(&token, "gpg -s f", &fx.dir, &env, out.clone(), err.clone())
            .await;
        assert_eq!(outcome.exit_code, 7, "plain gpg: stderr {}", err.string());
        assert_eq!(out.string().trim(), "GPG <-s> <f>", "plain argv verbatim");
        assert!(
            gpg_intercept_relay_log(&fx).is_empty(),
            "no relay without integration"
        );

        let (out, err) = buffers();
        let outcome = Shell::new()
            .exec_stream(
                &token,
                "printenv BASH_ENV; echo rc=$?",
                &fx.dir,
                &env,
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            !out.string().contains("gpg-shim"),
            "BASH_ENV stripped without integration: {}",
            out.string()
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// The shim must NOT `exec` the relay (round-1 C1): the calling
    /// shell survives a hit, so compound commands continue exactly
    /// as under Go's middleware (which returns an exit status to
    /// the script, `gpg.go:39-56`).
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_compound_commands_continue_after_hit_and_miss() {
        let fx = gpg_intercept_fixture("gpg-intercept-compound");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();

        // Hit, relay succeeds: `;` continuation runs.
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "gpg -s f; echo done",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "0"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            out.string().contains("done"),
            "script continues after hit: {}",
            out.string()
        );

        // Hit, relay fails: `&&` short-circuits, `;` still runs.
        let _ = std::fs::write(&fx.relay_log, "");
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "gpg -s f && echo yes; echo done",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "5"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            !out.string().contains("yes"),
            "&& must short-circuit on relay failure: {}",
            out.string()
        );
        assert!(
            out.string().contains("done"),
            "script continues after failed hit: {}",
            out.string()
        );
        assert!(
            gpg_intercept_relay_log(&fx).contains("RELAY <__pinentry-gpg> <-s> <f>"),
            "hit reached the relay: {}",
            gpg_intercept_relay_log(&fx)
        );

        // Miss: plain gpg failure does not truncate the script either.
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "gpg --list-keys; echo done",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "5"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            out.string().contains("GPG <--list-keys>") && out.string().contains("done"),
            "script continues after miss: {}",
            out.string()
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// EXIT traps fire after a shim hit (the pre-fix `exec` replaced
    /// the shell, so the trap never ran).
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_exit_trap_fires_after_hit() {
        let fx = gpg_intercept_fixture("gpg-intercept-trap");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "trap 'echo trapped' EXIT; gpg -s f",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "0"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            out.string().contains("trapped"),
            "EXIT trap must fire after hit: {}",
            out.string()
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// Descendant non-interactive bashes do NOT re-source the shim
    /// (it unsets BASH_ENV): `bash -c 'gpg …'` inside a spawned
    /// shell runs plain gpg — Go's middleware likewise cannot see
    /// child processes (`run.go:368-373`).
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_nested_bash_not_intercepted() {
        let fx = gpg_intercept_fixture("gpg-intercept-nested");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "bash -c 'gpg -s f'",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "5"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(
            outcome.exit_code,
            7,
            "plain nested gpg exit: {}",
            err.string()
        );
        assert_eq!(
            out.string().trim(),
            "GPG <-s> <f>",
            "nested bash runs plain gpg: {}",
            out.string()
        );
        assert!(
            gpg_intercept_relay_log(&fx).is_empty(),
            "nested bash must not intercept"
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// Env-prefixed invocations (`GNUPGHOME=… gpg …`, Go passes the
    /// prefix env to its runner): bash exports prefix assignments
    /// for the duration of a function call (verified empirically,
    /// `declare -x` inside the function, bash 5.3 default+POSIX
    /// modes), so the prefix reaches both the relay (hit) and plain
    /// gpg (miss) child environments. Pinned here on the harness
    /// bash; see report for the allexport alternative considered
    /// and rejected (it would export every unexported shell var).
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_env_prefix_reaches_relay_and_plain() {
        let fx = gpg_intercept_fixture("gpg-intercept-envprefix");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();

        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "GNUPGHOME=/fake/gnupg gpg -s f",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "0"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            gpg_intercept_relay_log(&fx).contains("gnupghome=</fake/gnupg>"),
            "prefix env reaches relay child: {}",
            gpg_intercept_relay_log(&fx)
        );

        let _ = std::fs::write(&fx.gpg_env_log, "");
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "GNUPGHOME=/fake/gnupg gpg --list-keys",
                &fx.dir,
                &gpg_intercept_env(&fx, "0", "5"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        let env_log = std::fs::read_to_string(&fx.gpg_env_log).unwrap_or_default();
        assert!(
            env_log.contains("GNUPGHOME=</fake/gnupg>"),
            "prefix env reaches plain gpg child: {env_log}"
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    /// The `gpg2` shim function conveys argv0 intent to the relay
    /// via `CRUSH_GPG_ARGV0` (relay-side resolution is unit-tested
    /// in pinentry.rs); plain `gpg` conveys none.
    #[cfg(unix)]
    #[tokio::test]
    async fn gpg_intercept_gpg2_conveys_argv0_intent() {
        let fx = gpg_intercept_fixture("gpg-intercept-gpg2");
        let shell = Shell::with_pinentry(Some(fx.integ.clone()));
        let token = CancellationToken::new();

        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "gpg2 -s f",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "0"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            gpg_intercept_relay_log(&fx).contains("argv0=<gpg2>"),
            "gpg2 intent conveyed: {}",
            gpg_intercept_relay_log(&fx)
        );

        let _ = std::fs::write(&fx.relay_log, "");
        let (out, err) = buffers();
        let outcome = shell
            .exec_stream(
                &token,
                "gpg -s f",
                &fx.dir,
                &gpg_intercept_env(&fx, "7", "0"),
                out.clone(),
                err.clone(),
            )
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(
            gpg_intercept_relay_log(&fx).contains("argv0=<>"),
            "plain gpg conveys no argv0 intent: {}",
            gpg_intercept_relay_log(&fx)
        );
        let _ = std::fs::remove_dir_all(&fx.dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_kills_grandchild_within_grace() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("cancel");
        let pidfile = dir.join("grandchild.pid");
        let command = format!("sleep 30 & echo $! > {}; wait", pidfile.display());

        let shell = Shell::new();
        let task_token = token.clone();
        let task_out = out.clone();
        let task_err = err.clone();
        let task_dir = dir.clone();
        let handle = tokio::spawn(async move {
            shell
                .exec_stream(&task_token, &command, &task_dir, &[], task_out, task_err)
                .await
        });

        let pid = read_pid_file(&pidfile).await.expect("grandchild pid file");
        assert!(pid_alive(pid), "grandchild {pid} should be running");

        // Bash backgrounds `sleep` with SIGINT ignored (no job
        // control), so the grandchild dies on the grace SIGKILL in
        // every disposition — the bound derives from EXEC_GRACE and
        // a wedged escalation (grandchild runs to natural exit)
        // still blows past it.
        let bound = EXEC_GRACE + Duration::from_secs(4);
        let started = std::time::Instant::now();
        token.cancel();
        let outcome = tokio::time::timeout(bound, handle)
            .await
            .expect("cancelled run exceeded bound")
            .expect("exec task panicked");
        let elapsed = started.elapsed();
        // A killed grandchild whose parent already exited becomes a
        // zombie orphaned to init; `kill(pid, 0)` still succeeds until
        // init reaps it, which can lag under load. Poll briefly for the
        // pid to disappear entirely (ESRCH).
        let mut alive_after = pid_alive(pid);
        for _ in 0..50 {
            if !alive_after {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            alive_after = pid_alive(pid);
        }
        if alive_after {
            // Best-effort cleanup so a regression cannot leak the sleep.
            // SAFETY: signalling an int pid; no memory is dereferenced.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        assert!(elapsed < bound, "took {elapsed:?}, bound {bound:?}");
        assert!(!alive_after, "grandchild {pid} survived cancel");
        assert_ne!(outcome.exit_code, 0, "stdout: {}", out.string());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Polls `pid_alive` until the pid disappears or `timeout` passes.
    /// A killed orphan lingers as a zombie until init reaps it, so the
    /// disappearance check must tolerate that lag.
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

    #[cfg(unix)]
    #[tokio::test]
    async fn precancelled_token_kills_sleep_promptly() {
        // Regression: with the token already cancelled before the call,
        // the escalation SIGINT can race the pre-exec `setsid` (the
        // child's own group does not exist yet, ESRCH). It must
        // retry/fall back, not give up and let `sleep 30` run to
        // natural exit.
        let (out, err) = buffers();
        let token = CancellationToken::new();
        token.cancel();
        let dir = temp_dir("precancel");
        // SIGINT-responsive sleep (SIGINT reset to SIG_DFL before
        // exec; see `sigint_default_sleep`): under a harness that
        // ignores SIGINT the reset makes the SIGINT path fire, and
        // where the precancel races the reset the grace SIGKILL
        // still lands inside the bound.
        let command = sigint_default_sleep(30);
        let bound = EXEC_GRACE + Duration::from_secs(3);
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            bound + Duration::from_secs(3),
            Shell::new().exec_stream(&token, &command, &dir, &[], out, err),
        )
        .await
        .expect("pre-cancelled run exceeded timeout");
        let elapsed = started.elapsed();
        // Inside grace+slack also proves the pipe reached EOF (the
        // sleep died): a surviving sleep holding stdout would take
        // the READER_JOIN_TIMEOUT path instead.
        assert!(elapsed < bound, "took {elapsed:?}, bound {bound:?}");
        assert!(
            matches!(outcome.exit_code, 130 | 137),
            "exit_code {}",
            outcome.exit_code
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_exec_future_then_cancelling_token_kills_process() {
        // Regression: dropping the exec future must not orphan the run.
        // `kill_on_drop` takes the leader, and the escalation task —
        // which keeps watching the token itself — must still kill the
        // grandchild when the token fires afterwards.
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("dropfuture");
        let pidfile = dir.join("grandchild.pid");
        let command = format!("sleep 30 & echo $! > {}; wait", pidfile.display());

        let shell = Shell::new();
        let task_token = token.clone();
        let task_out = out.clone();
        let task_err = err.clone();
        let task_dir = dir.clone();
        let handle = tokio::spawn(async move {
            shell
                .exec_stream(&task_token, &command, &task_dir, &[], task_out, task_err)
                .await
        });

        let pid = read_pid_file(&pidfile).await.expect("grandchild pid file");
        assert!(pid_alive(pid), "grandchild {pid} should be running");

        // Drop the exec future (task abort drops it mid-await), then
        // cancel the token it was running under.
        handle.abort();
        token.cancel();

        // The backgrounded sleeper ignores SIGINT (bash background
        // semantics), so it dies on the grace SIGKILL; the bound
        // derives from EXEC_GRACE plus zombie-reaping slack.
        let gone = wait_pid_gone(pid, EXEC_GRACE + Duration::from_secs(5)).await;
        kill_pid_best_effort(pid);
        assert!(gone, "grandchild {pid} survived drop + token cancel");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pipe_holding_descendant_does_not_hang_completion() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("pipehold");
        let pidfile = dir.join("holder.pid");
        let command = format!(
            "sleep 30 & echo $! > {}; echo done; exit 0",
            pidfile.display()
        );
        let started = std::time::Instant::now();
        let outcome = Shell::new()
            .exec_stream(&token, &command, &dir, &[], out.clone(), err.clone())
            .await;
        let elapsed = started.elapsed();
        if let Some(pid) = read_pid_file(&pidfile).await
            && pid_alive(pid)
        {
            // SAFETY: signalling an int pid; no memory is dereferenced.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(out.string().contains("done"), "stdout: {}", out.string());
        assert!(
            elapsed < READER_JOIN_TIMEOUT + Duration::from_secs(4),
            "completion hung on pipe holder: {elapsed:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Reader drain regression: on cancel the pumps used to stop
    /// after a fixed 200ms, losing output a SIGINT trap prints
    /// slower than that. The handler here prints 500ms after the
    /// SIGINT and exits 42; the output must be retained and the run
    /// must complete inside EXEC_GRACE + slack. The python3 branch
    /// resets SIGINT to SIG_DFL before installing the handler (a
    /// shell cannot trap a signal ignored on entry); the fallback
    /// is the equivalent bash trap.
    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_drain_retains_slow_trap_output() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("drain");
        let command = concat!(
            "if command -v python3 >/dev/null 2>&1; then ",
            "exec python3 -c 'import signal,sys,time\n",
            "def handler(sig,frm):\n",
            "    time.sleep(0.5)\n",
            "    print(\"trapped-out\", flush=True)\n",
            "    sys.exit(42)\n",
            "signal.signal(signal.SIGINT, signal.SIG_DFL)\n",
            "signal.signal(signal.SIGINT, handler)\n",
            "print(\"ready\", flush=True)\n",
            "while True:\n",
            "    time.sleep(0.05)\n",
            "'; else trap 'sleep 0.5; echo trapped-out; exit 42' INT; ",
            "echo ready; while :; do sleep 0.05; done; fi",
        );

        let shell = Shell::new();
        let task_token = token.clone();
        let task_out = out.clone();
        let task_err = err.clone();
        let task_dir = dir.clone();
        let handle = tokio::spawn(async move {
            shell
                .exec_stream(&task_token, command, &task_dir, &[], task_out, task_err)
                .await
        });

        // Wait until the handler is installed before cancelling.
        let mut ready = false;
        for _ in 0..500 {
            if out.string().contains("ready") {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready, "handler never became ready: {}", out.string());

        let bound = EXEC_GRACE + Duration::from_secs(4);
        let started = std::time::Instant::now();
        token.cancel();
        let outcome = tokio::time::timeout(bound, handle)
            .await
            .expect("cancelled drain run exceeded bound")
            .expect("exec task panicked");
        let elapsed = started.elapsed();

        assert!(elapsed < bound, "took {elapsed:?}, bound {bound:?}");
        assert_eq!(outcome.exit_code, 42, "stdout: {}", out.string());
        assert!(
            out.string().contains("trapped-out"),
            "slow trap output lost in drain: stdout={} stderr={}",
            out.string(),
            err.string()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Go parity pin: EXEC_GRACE is `defaultKillTimeout` (2s) and
    /// the reader join is WaitDelay (grace + 1s). Splitting these
    /// from the manager's 5s kill wait is what lets a
    /// SIGINT-ignoring process still die inside a manager kill.
    #[cfg(unix)]
    #[test]
    fn exec_grace_matches_go_default_kill_timeout() {
        assert_eq!(EXEC_GRACE, Duration::from_secs(2));
        assert_eq!(READER_DRAIN_SLACK, Duration::from_secs(1));
        assert_eq!(READER_JOIN_TIMEOUT, EXEC_GRACE + READER_DRAIN_SLACK);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn flood_output_is_capped() {
        let (out, err) = buffers();
        let token = CancellationToken::new();
        let dir = temp_dir("flood");
        let outcome = Shell::new()
            .exec_stream(&token, "seq 1 200000", &dir, &[], out.clone(), err.clone())
            .await;
        assert_eq!(outcome.exit_code, 0, "stderr: {}", err.string());
        assert!(out.dropped() > 0, "expected dropped bytes under flood");
        assert!(
            out.string().len() <= crate::capped_buffer::MAX_KEPT_OUTPUT + 64,
            "retained {} bytes exceeds cap + marker",
            out.string().len()
        );
        assert!(out.seq() > 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncate_within_budget_unchanged() {
        let dir = temp_dir("within");
        let output = "hello\nworld\n";
        assert_eq!(truncate_for_persist(output, &dir), output);
        let spilled = dir.join(SPILL_SUBDIR);
        assert!(
            !spilled.exists() || std::fs::read_dir(&spilled).expect("read").next().is_none(),
            "nothing should spill for in-budget output"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncate_over_budget_spills_and_keeps_head_tail() {
        let dir = temp_dir("over");
        let mut output = String::new();
        for i in 1..=3000 {
            output.push_str(&format!("line-{i}\n"));
        }
        let result = truncate_for_persist(&output, &dir);
        assert!(result.contains("line-1\n"), "head missing: {result:.80}");
        assert!(result.contains("line-3000"), "tail missing");
        assert!(
            result.contains("lines omitted, full output: "),
            "{result:.200}"
        );

        let note_start = result.find("\n\n").expect("note separator") + 2;
        let note_end = result[note_start..]
            .find("\n\n")
            .map(|i| i + note_start)
            .expect("note terminator");
        let note = &result[note_start..note_end];
        let path_text = note
            .split(", full output: ")
            .nth(1)
            .expect("spill path in note");
        let path = PathBuf::from(path_text);
        assert!(path.starts_with(dir.join(SPILL_SUBDIR)), "path {path:?}");
        let spilled = std::fs::read_to_string(&path).expect("read spill file");
        assert_eq!(spilled, output);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncate_ansi_only_over_budget_stays_whole() {
        let dir = temp_dir("ansi-budget");
        let mut output = String::new();
        for _ in 0..200 {
            output.push_str(&"\x1b[31m".repeat(100));
            output.push_str("hello\n");
        }
        assert!(output.len() > MAX_PERSISTED_BYTES);
        assert_eq!(truncate_for_persist(&output, &dir), output);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn strip_ansi_removes_common_sequences() {
        assert_eq!(
            strip_ansi(
                "\x1b[1;31mred\x1b[0m plain\x1b[2K\x1b[Hp\x1b]8;;http://x\x07link\x1b]8;;\x07 end"
            ),
            "red plainplink end"
        );
        assert_eq!(strip_ansi("no escapes"), "no escapes");
        assert_eq!(strip_ansi("trailing\x1b"), "trailing");
    }

    #[cfg(unix)]
    fn set_mtime(path: &Path, age: Duration) {
        use std::ffi::CString;
        let when = SystemTime::now() - age;
        let since_epoch = when.duration_since(UNIX_EPOCH).expect("mtime before epoch");
        let times = [
            libc::timespec {
                tv_sec: since_epoch.as_secs() as _,
                tv_nsec: since_epoch.subsec_nanos() as _,
            },
            libc::timespec {
                tv_sec: since_epoch.as_secs() as _,
                tv_nsec: since_epoch.subsec_nanos() as _,
            },
        ];
        let cpath = CString::new(path.as_os_str().as_encoded_bytes()).expect("path nul");
        let rc = unsafe { libc::utimensat(libc::AT_FDCWD, cpath.as_ptr(), times.as_ptr(), 0) };
        assert_eq!(rc, 0, "utimensat failed for {path:?}");
    }

    #[cfg(unix)]
    #[test]
    fn spill_prunes_old_and_oversized_keeps_junk() {
        let dir = temp_dir("prune");
        let spill_dir = dir.join(SPILL_SUBDIR);
        std::fs::create_dir_all(&spill_dir).expect("create spill dir");

        let old = spill_dir.join("output-old.log");
        std::fs::write(&old, b"stale").expect("write old");
        set_mtime(&old, Duration::from_secs(8 * 24 * 60 * 60));

        let junk = spill_dir.join("keep.txt");
        std::fs::write(&junk, b"keep me").expect("write junk");
        set_mtime(&junk, Duration::from_secs(30 * 24 * 60 * 60));

        // Two sparse 200MiB survivors: together over the 256MiB cap, so
        // the older must be dropped and the newer kept.
        let older_big = spill_dir.join("output-older-big.log");
        let newer_big = spill_dir.join("output-newer-big.log");
        for (path, age_days) in [(&older_big, 2u64), (&newer_big, 1u64)] {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(path)
                .expect("create sparse");
            file.set_len(200 << 20).expect("sparse len");
            drop(file);
            set_mtime(path, Duration::from_secs(age_days * 24 * 60 * 60));
        }

        let path = spill_output("spilled body", &dir).expect("spill");
        assert!(path.starts_with(&spill_dir), "path {path:?}");
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "spilled body"
        );
        assert!(!old.exists(), "retention-expired spill survived");
        assert!(junk.exists(), "unrelated file was pruned");
        assert!(!older_big.exists(), "oldest oversized spill survived");
        assert!(newer_big.exists(), "newer spill wrongly pruned");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Sweep throttle decision: first sweep always due, then not
    /// due until the full interval has elapsed (boundary inclusive).
    #[test]
    fn spill_sweep_due_gates_on_interval() {
        let t0 = Instant::now();
        assert!(spill_sweep_due(None, t0), "never swept must be due");
        assert!(!spill_sweep_due(Some(t0), t0), "just swept is not due");
        assert!(
            !spill_sweep_due(Some(t0), t0 + SPILL_SWEEP_INTERVAL - Duration::from_secs(1)),
            "inside the interval is not due"
        );
        assert!(
            spill_sweep_due(Some(t0), t0 + SPILL_SWEEP_INTERVAL),
            "interval elapsed is due"
        );
    }

    /// Throttle wiring: the first spill in a directory sweeps, a
    /// second spill inside the interval does not re-sweep (an
    /// expired file created after the first sweep survives it).
    /// The re-sweep-after-interval half is covered by
    /// `spill_sweep_due_gates_on_interval` (instants cannot be
    /// backdated past a fresh boot's monotonic origin).
    #[cfg(unix)]
    #[test]
    fn spill_sweep_throttled_per_dir() {
        let dir = temp_dir("sweep-throttle");
        let spill_dir = dir.join(SPILL_SUBDIR);
        spill_output("first body", &dir).expect("first spill sweeps");

        let stale = spill_dir.join("output-stale.log");
        std::fs::write(&stale, b"stale").expect("write stale");
        set_mtime(&stale, Duration::from_secs(8 * 24 * 60 * 60));

        spill_output("second body", &dir).expect("second spill");
        assert!(
            stale.exists(),
            "second spill inside the sweep interval must not re-sweep"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spill_empty_dir_falls_back_to_temp() {
        let path = spill_output("fallback body", Path::new("")).expect("spill");
        let existed = path.exists();
        let contents = std::fs::read(&path).ok();
        let _ = std::fs::remove_file(&path);
        assert!(existed);
        assert_eq!(contents.as_deref(), Some(b"fallback body" as &[u8]));
    }
}
