//! Integrated pinentry: loopback GPG runner, host prompt socket server,
//! and the `__pinentry-gpg` wrapper relay.
//!
//! Ports Go's `internal/pinentry` integrated path (`gpg.go` Runner,
//! `server.go` socket host, `integration.go` wrapper/env, `prompt.go`
//! cache). Go has no Assuan server: gpg runs with
//! `--pinentry-mode loopback --passphrase-fd 3`, and the credential is
//! collected over a JSON unix-socket round trip between the wrapper
//! subprocess and the host process.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

use crate::prompt_service::{PinentryAnswerOutcome, PromptService};
use crate::proto::{
    PINENTRY_KIND_PASSPHRASE, PINENTRY_KIND_PIN, PinentryKey, PinentryPromptRequest,
};
use crate::supervisor::CancellationToken;
use crate::workspace::new_uuid;

/// Go `ErrCancelled` message (`prompt.go:82`).
pub const ERR_CANCELLED_MESSAGE: &str = "pinentry prompt cancelled by user";
/// Go `ErrNoPrompter` message (`prompt.go:86`); the socket server puts
/// this in the response `error` field and the wrapper client maps it
/// back to [`PromptError::NoPrompter`].
pub const ERR_NO_PROMPTER_MESSAGE: &str = "no pinentry prompt listener available";
/// Go `context.Canceled` string, carried in the socket response
/// `error` field when the prompt wait dies (disconnect/timeout).
const CONTEXT_CANCELLED_MESSAGE: &str = "context canceled";
/// Go `maxPassphraseAttempts` (`gpg.go:20`).
pub const MAX_PASSPHRASE_ATTEMPTS: usize = 3;
/// Go socket host prompt bound (`server.go:165`, 10 minutes).
pub const DEFAULT_PROMPT_TIMEOUT: Duration = Duration::from_secs(600);
/// Go `statusCaptureLimit` (`gpg.go:350`).
const STATUS_CAPTURE_LIMIT: usize = 8192;

/// How collecting a credential failed, mirroring Go's prompt returns:
/// `(secret, nil)`, `ErrCancelled`, `ErrNoPrompter`, or any other
/// error (context death, socket failure). The `Message` variant
/// carries the Go error string the socket protocol puts in its
/// `error` field; it never carries a secret.
#[derive(Clone, PartialEq, Eq)]
pub enum PromptError {
    /// The user dismissed the prompt (Go `ErrCancelled`).
    Cancelled,
    /// No listener could answer (Go `ErrNoPrompter`): the caller
    /// falls back to plain GPG execution.
    NoPrompter,
    /// Any other failure (Go's remaining `error` returns).
    Message(String),
}

impl std::fmt::Debug for PromptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromptError::Cancelled => f.write_str("Cancelled"),
            PromptError::NoPrompter => f.write_str("NoPrompter"),
            PromptError::Message(m) => write!(f, "Message({m:?})"),
        }
    }
}

impl std::fmt::Display for PromptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PromptError::Cancelled => f.write_str(ERR_CANCELLED_MESSAGE),
            PromptError::NoPrompter => f.write_str(ERR_NO_PROMPTER_MESSAGE),
            PromptError::Message(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for PromptError {}

/// Supplies every installed workspace's prompt service for one socket
/// connection (server layer builds it from the supervisor map).
pub type ServicesProvider = Arc<dyn Fn() -> Vec<Arc<PromptService>> + Send + Sync>;

/// Boxed prompt future returned by a [`PrompterFn`].
pub type Pinball<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Collects one credential (Go `pinentry.Prompter`, `gpg.go:65`).
pub type PrompterFn = Arc<
    dyn Fn(
            PinentryPromptRequest,
            CancellationToken,
        ) -> Pinball<'static, Result<String, PromptError>>
        + Send
        + Sync,
>;

/// Asks the installed workspace services for one credential,
/// mirroring Go's process-global singleton (`prompt.go`): the
/// zero-subscriber gate is sampled *before* registering — when no
/// service has an SSE subscriber the prompt is not registered at all
/// and [`PromptError::NoPrompter`] fires (Go `ErrNoPrompter`,
/// `prompt.go:153-155`). Registration routes to the first subscribed
/// service (map order is the caller's); with no subscriber anywhere
/// the gate fails before any routing decision matters.
/// Single subscriber sample across `services`: one pass records the
/// first service and stops at the first subscribed one, sampling each
/// `has_subscribers` exactly once — re-sampling the chosen service
/// could race a subscriber dropping and spuriously fail the gate even
/// when another service stayed subscribed. Returns the chosen service
/// plus whether it had subscribers (false when none did, with the
/// first service as the would-be registrant), or `None` when no
/// services are installed. Shared by the pinentry and ssh askpass
/// socket hosts (Go's process-global prompt singletons).
pub(crate) fn choose_prompt_service(
    services: &[Arc<PromptService>],
) -> Option<(Arc<PromptService>, bool)> {
    let mut first: Option<Arc<PromptService>> = None;
    for svc in services {
        let has_subscribers = svc.has_subscribers();
        if first.is_none() {
            first = Some(svc.clone());
        }
        if has_subscribers {
            return Some((svc.clone(), true));
        }
    }
    first.map(|svc| (svc, false))
}

pub async fn prompt_via_services(
    services: &[Arc<PromptService>],
    req: PinentryPromptRequest,
    token: &CancellationToken,
) -> Result<String, PromptError> {
    let (chosen, has_subscribers) = match choose_prompt_service(services) {
        Some(pair) => pair,
        None => return Err(PromptError::NoPrompter),
    };
    if !has_subscribers {
        return Err(PromptError::NoPrompter);
    }
    match chosen.pinentry_prompt(req, token).await {
        PinentryAnswerOutcome::Secret(secret) => Ok(secret),
        PinentryAnswerOutcome::Cancelled => Err(PromptError::Cancelled),
        PinentryAnswerOutcome::ContextCancelled => {
            Err(PromptError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()))
        }
        PinentryAnswerOutcome::NoPrompter => Err(PromptError::NoPrompter),
    }
}

/// JSON the wrapper subprocess sends the host socket
/// (`server.go:19-21`): one `{"request": {...}}` per connection.
#[derive(Serialize)]
struct SocketRequest<'a> {
    request: &'a PinentryPromptRequest,
}

/// Server-side decode of [`SocketRequest`].
#[derive(Deserialize)]
struct SocketRequestWire {
    request: PinentryPromptRequest,
}

/// JSON the host sends back (`server.go:24-28`).
#[derive(Clone, Default, Serialize, Deserialize)]
struct SocketResponse {
    #[serde(default, skip_serializing_if = "str_is_empty_wire")]
    secret: String,
    #[serde(default, skip_serializing_if = "is_false_wire")]
    cancelled: bool,
    #[serde(default, skip_serializing_if = "str_is_empty_wire")]
    error: String,
}

fn str_is_empty_wire(s: &str) -> bool {
    s.is_empty()
}

fn is_false_wire(b: &bool) -> bool {
    !*b
}

/// Asks the host process at `socket_path` for one credential
/// (Go `AskCredentialOverSocket`, `server.go:203-246`). An empty
/// request id is stamped with a fresh uuid before sending. The
/// response `error` equal to Go's `ErrNoPrompter` message maps back
/// to [`PromptError::NoPrompter`] — Go loses that sentinel over the
/// socket (`errors.New`, `server.go:241`), so its wrapper exits 1
/// where the documented plain-GPG fallback (`gpg.go:156-158`,
/// `cmd/pinentry_gpg.go:44-46`) was intended; the port restores the
/// sentinel so the fallback fires.
#[cfg(unix)]
pub async fn ask_credential_over_socket(
    socket_path: &Path,
    mut req: PinentryPromptRequest,
    token: &CancellationToken,
) -> Result<String, PromptError> {
    if req.id.is_empty() {
        req.id = new_uuid();
    }
    let mut stream = tokio::select! {
        biased;
        _ = token.cancelled() => {
            return Err(PromptError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()));
        }
        conn = UnixStream::connect(socket_path) => conn
            .map_err(|e| PromptError::Message(format!("pinentry: connect to host socket: {e}")))?,
    };
    let mut line =
        serde_json::to_string(&SocketRequest { request: &req }).expect("prompt serializes");
    line.push('\n');
    stream
        .write_all(line.as_bytes())
        .await
        .map_err(|e| PromptError::Message(format!("pinentry: write request: {e}")))?;
    let mut reader = tokio::io::BufReader::new(stream);
    let mut buf: Vec<u8> = Vec::new();
    let read = tokio::select! {
        biased;
        _ = token.cancelled() => {
            return Err(PromptError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()));
        }
        r = reader.read_until(b'\n', &mut buf) => r,
    };
    let n = read.map_err(|e| PromptError::Message(format!("pinentry: read response: {e}")))?;
    if n == 0 {
        return Err(PromptError::Message(
            "pinentry: read response: EOF".to_string(),
        ));
    }
    let resp: SocketResponse = serde_json::from_slice(&buf)
        .map_err(|e| PromptError::Message(format!("pinentry: read response: {e}")))?;
    if resp.cancelled {
        Err(PromptError::Cancelled)
    } else if resp.error == ERR_NO_PROMPTER_MESSAGE {
        Err(PromptError::NoPrompter)
    } else if !resp.error.is_empty() {
        Err(PromptError::Message(resp.error))
    } else {
        Ok(resp.secret)
    }
}

/// Non-Unix stub: integrated pinentry needs a unix socket.
#[cfg(not(unix))]
pub async fn ask_credential_over_socket(
    _socket_path: &Path,
    _req: PinentryPromptRequest,
    _token: &CancellationToken,
) -> Result<String, PromptError> {
    Err(PromptError::Message(
        "pinentry: unavailable on this platform".to_string(),
    ))
}

/// Builds a [`PrompterFn`] that forwards prompts to the host socket
/// at `socket_path` (Go `SocketPrompter`, `server.go:195-199`).
#[cfg(unix)]
pub fn socket_prompter(socket_path: PathBuf) -> PrompterFn {
    Arc::new(move |req, token| {
        let socket_path = socket_path.clone();
        Box::pin(async move { ask_credential_over_socket(&socket_path, req, &token).await })
    })
}

/// Optional in-memory credential cache (Go `passphraseCache`,
/// `prompt.go:244-318`), enabled when the TTL is positive. Entries
/// are zeroed on replace, forget, expiry, and clear; an empty key is
/// never stored (Go `set`).
pub struct PassphraseCache {
    ttl: Duration,
    entries: Mutex<HashMap<String, CacheEntry>>,
}

struct CacheEntry {
    secret: Vec<u8>,
    expires: Instant,
}

impl PassphraseCache {
    /// Creates a cache with `ttl` (zero disables it, per Go:
    /// `Runner.cache` stays nil unless `CacheTimeout > 0`).
    pub fn new(ttl: Duration) -> Self {
        PassphraseCache {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, CacheEntry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Cached credential for `key`, if present and unexpired (Go
    /// `get`): expired entries are zeroed and dropped.
    pub fn get(&self, key: &str) -> Option<String> {
        if self.ttl.is_zero() {
            return None;
        }
        let mut entries = self.lock();
        let entry = entries.get_mut(key)?;
        if Instant::now() > entry.expires {
            entry.secret.fill(0);
            entries.remove(key);
            return None;
        }
        Some(String::from_utf8_lossy(&entry.secret).into_owned())
    }

    /// Stores `secret` under `key`, zeroing any replaced entry (Go
    /// `set`). Empty keys and a zero TTL are no-ops.
    pub fn set(&self, key: &str, secret: &str) {
        if self.ttl.is_zero() || key.is_empty() {
            return;
        }
        let mut entries = self.lock();
        if let Some(old) = entries.get_mut(key) {
            old.secret.fill(0);
        }
        let expires = Instant::now() + self.ttl;
        entries.insert(
            key.to_string(),
            CacheEntry {
                secret: secret.as_bytes().to_vec(),
                expires,
            },
        );
    }

    /// Zeroes and drops `key`'s entry, if any (Go `forget`): a secret
    /// GPG rejected is never replayed from the cache.
    pub fn forget(&self, key: &str) {
        let mut entries = self.lock();
        if let Some(mut entry) = entries.remove(key) {
            entry.secret.fill(0);
        }
    }

    /// Zeroes and drops every entry (Go `clear`, the integration
    /// shutdown hook).
    pub fn clear(&self) {
        let mut entries = self.lock();
        for entry in entries.values_mut() {
            entry.secret.fill(0);
        }
        entries.clear();
    }
}

/// How a [`Runner::run`] obtains the command's stdin. Every variant
/// is spooled to a rewritable temp file first (Go `spoolStdin`,
/// `gpg.go:568-589`) so retry attempts can re-read it.
pub enum StdinSource {
    /// Empty stdin.
    Null,
    /// In-memory bytes (tests, captured payloads).
    Bytes(Vec<u8>),
    /// This process's stdin, read to EOF during spooling.
    Inherit,
}

/// Where a finished attempt's captured output is replayed (Go
/// `attemptIO.replay`, deferred to the end of `Run`).
pub enum OutputSink {
    /// Append to an in-memory buffer (tests).
    Memory(Arc<Mutex<Vec<u8>>>),
    /// This process's stdout.
    Stdout,
    /// This process's stderr.
    Stderr,
}

impl OutputSink {
    pub(crate) fn write_all(&self, bytes: &[u8]) {
        use std::io::Write as _;
        match self {
            OutputSink::Memory(buf) => {
                buf.lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .extend_from_slice(bytes);
            }
            OutputSink::Stdout => {
                let _ = std::io::stdout().lock().write_all(bytes);
            }
            OutputSink::Stderr => {
                let _ = std::io::stderr().lock().write_all(bytes);
            }
        }
    }
}

/// Everything one GPG invocation needs (Go `RunOptions`, `gpg.go:47-62`).
pub struct RunOptions {
    /// Full argv including the gpg executable as argv[0].
    pub args: Vec<String>,
    /// Environment for the gpg process (full replacement, not overlay).
    pub env: Vec<(String, String)>,
    /// Working directory.
    pub dir: PathBuf,
    /// Command stdin (spooled for retries).
    pub stdin: StdinSource,
    /// Final-attempt stdout destination.
    pub stdout: OutputSink,
    /// Final-attempt stderr destination.
    pub stderr: OutputSink,
}

/// How a [`Runner::run`] failed (Go's `ErrCancelled`, `*ExitError`,
/// and remaining errors).
#[derive(Clone, PartialEq, Eq)]
pub enum RunnerError {
    /// The user cancelled the prompt (Go `ErrCancelled`).
    Cancelled,
    /// GPG exited non-zero (Go `ExitError`): process exit code plus
    /// the trimmed stderr/status excerpt. A signal death carries
    /// code -1, matching Go's `ExitError.ExitCode()`.
    Exit { code: i32, stderr: String },
    /// Any other failure (spawn, spool, socket, context).
    Message(String),
}

impl RunnerError {
    /// Process exit status for the wrapper subcommand (Go
    /// `exitWithStatus`, `cmd/pinentry_gpg.go:76-91`): cancelled → 2,
    /// gpg exit → its code, anything else → 1 (after printing).
    pub fn wrapper_exit_code(&self) -> i32 {
        match self {
            RunnerError::Cancelled => 2,
            RunnerError::Exit { code, .. } => *code,
            RunnerError::Message(_) => 1,
        }
    }
}

impl std::fmt::Debug for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunnerError::Cancelled => f.write_str("Cancelled"),
            RunnerError::Exit { code, stderr } => f
                .debug_struct("Exit")
                .field("code", code)
                .field("stderr", stderr)
                .finish(),
            RunnerError::Message(m) => write!(f, "Message({m:?})"),
        }
    }
}

impl std::fmt::Display for RunnerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunnerError::Cancelled => f.write_str(ERR_CANCELLED_MESSAGE),
            RunnerError::Exit { code, stderr } => {
                if stderr.is_empty() {
                    write!(f, "gpg exited with status {code}")
                } else {
                    write!(f, "gpg exited with status {code}: {stderr}")
                }
            }
            RunnerError::Message(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for RunnerError {}

/// Outcome of one gpg process execution.
struct AttemptOutcome {
    exit_code: Option<i32>,
    signal: Option<i32>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    /// stderr + status-fd lines, capped like Go's status recorder.
    status_raw: String,
    spawn_error: Option<String>,
}

impl AttemptOutcome {
    fn spawn_error(message: String) -> Self {
        AttemptOutcome {
            exit_code: None,
            signal: None,
            stdout: Vec::new(),
            stderr: Vec::new(),
            status_raw: String::new(),
            spawn_error: Some(message),
        }
    }

    fn succeeded(&self) -> bool {
        self.spawn_error.is_none() && self.exit_code == Some(0)
    }

    /// Go `*ExitError` for a failed attempt (stderr excerpt trimmed).
    fn exit_error(&self) -> RunnerError {
        if let Some(message) = &self.spawn_error {
            return RunnerError::Message(message.clone());
        }
        RunnerError::Exit {
            code: self.exit_code.unwrap_or(-1),
            stderr: self.status_raw.trim().to_string(),
        }
    }
}

/// Loopback wiring for one attempt (Go `Runner.exec`, `gpg.go:222-267`).
#[cfg(unix)]
struct LoopbackSpec {
    passphrase: String,
    want_status_fd: bool,
}

/// Drives GPG invocations through loopback pinentry (Go `Runner`,
/// `gpg.go:67-179`): probe with an empty passphrase, prompt and retry
/// on a bad credential (at most [`MAX_PASSPHRASE_ATTEMPTS`]), and
/// fall back to plain GPG when loopback is unsupported or no prompter
/// can answer. Only the final attempt's output reaches the caller.
pub struct Runner {
    /// Collects credentials; `None` means they cannot be collected
    /// in-process, so a needed credential falls back to plain GPG.
    pub prompter: Option<PrompterFn>,
    /// Enables the in-memory cache when positive.
    pub cache_timeout: Duration,
    /// Resolved gpg binary; overrides PATH lookup when set.
    pub gpg_path: Option<String>,
    cache: Arc<PassphraseCache>,
}

impl Runner {
    /// Creates a runner prompting via `prompter` with the cache TTL
    /// `cache_timeout` (zero disables the cache).
    pub fn new(
        prompter: Option<PrompterFn>,
        cache_timeout: Duration,
        gpg_path: Option<String>,
    ) -> Self {
        Runner {
            prompter,
            cache_timeout,
            gpg_path,
            cache: Arc::new(PassphraseCache::new(cache_timeout)),
        }
    }

    /// Creates a runner with PATH-resolved gpg (see [`Runner::new`]).
    pub fn with_prompter(prompter: Option<PrompterFn>, cache_timeout: Duration) -> Self {
        Runner::new(prompter, cache_timeout, None)
    }

    /// Zeroes and drops any cached credentials (Go `ClearCache`).
    pub fn clear_cache(&self) {
        self.cache.clear();
    }

    /// Executes one GPG command per Go `Runner.Run`.
    #[cfg(unix)]
    pub async fn run(
        &self,
        token: &CancellationToken,
        opts: RunOptions,
    ) -> Result<(), RunnerError> {
        if opts.args.is_empty() {
            return Err(RunnerError::Message("pinentry: empty gpg argv".to_string()));
        }
        let bin = match &self.gpg_path {
            Some(path) => PathBuf::from(path),
            None => look_path(&opts.args[0], &env_path(&opts.env)).ok_or_else(|| {
                RunnerError::Message(format!(
                    "exec: {:?}: executable file not found in $PATH",
                    opts.args[0]
                ))
            })?,
        };
        let spool = spool_stdin(&opts.stdin).await?;
        let mut io = AttemptIo {
            stdout: Vec::new(),
            stderr: Vec::new(),
        };
        let result = self
            .run_attempts(token, &opts, &bin, &spool.0, &mut io)
            .await;
        // Go `defer aio.replay(...)`: only the final attempt's output
        // reaches the caller, on success and failure alike.
        opts.stdout.write_all(&io.stdout);
        opts.stderr.write_all(&io.stderr);
        result
    }

    /// Non-Unix stub: loopback execution needs unix fd plumbing.
    #[cfg(not(unix))]
    pub async fn run(
        &self,
        _token: &CancellationToken,
        _opts: RunOptions,
    ) -> Result<(), RunnerError> {
        Err(RunnerError::Message(
            "pinentry: unavailable on this platform".to_string(),
        ))
    }

    #[cfg(unix)]
    async fn run_attempts(
        &self,
        token: &CancellationToken,
        opts: &RunOptions,
        bin: &Path,
        spool_path: &Path,
        io: &mut AttemptIo,
    ) -> Result<(), RunnerError> {
        let want_status = !has_status_fd(&opts.args);
        // Probe: empty passphrase succeeds at once when the agent has
        // the credential cached or the key is unprotected.
        let probe = exec_attempt(
            bin,
            &opts.args[1..],
            &opts.env,
            &opts.dir,
            spool_path,
            Some(LoopbackSpec {
                passphrase: String::new(),
                want_status_fd: want_status,
            }),
            token,
        )
        .await;
        io.record(&probe);
        if probe.succeeded() {
            return Ok(());
        }
        if !credential_required(&probe.status_raw) {
            if unsupported(&probe.status_raw) {
                return self.plain(token, opts, bin, spool_path, io).await;
            }
            return Err(probe.exit_error());
        }

        // The probe error is deliberately not carried into the first
        // prompt (it reflects the empty-passphrase probe, not a user
        // attempt); only genuine retries surface an error.
        let mut last_err: Option<RunnerError> = None;
        // Status of the most recent attempt: attempt 1's prompt reads
        // the probe's status; later prompts read the status of the
        // attempt that just failed (Go threads its `st` the same way).
        let mut last_status = probe.status_raw.clone();
        for attempt in 1..=MAX_PASSPHRASE_ATTEMPTS {
            let secret = match self
                .collect_credential(&last_status, attempt, last_err.as_ref(), &opts.args, token)
                .await
            {
                Ok(secret) => secret,
                Err(PromptError::NoPrompter) => {
                    return self.plain(token, opts, bin, spool_path, io).await;
                }
                Err(PromptError::Cancelled) => return Err(RunnerError::Cancelled),
                Err(PromptError::Message(m)) => return Err(RunnerError::Message(m)),
            };
            let outcome = exec_attempt(
                bin,
                &opts.args[1..],
                &opts.env,
                &opts.dir,
                spool_path,
                Some(LoopbackSpec {
                    passphrase: secret.clone(),
                    want_status_fd: want_status,
                }),
                token,
            )
            .await;
            io.record(&outcome);
            if outcome.succeeded() {
                self.cache
                    .set(&cache_key(&status_key(&outcome.status_raw)), &secret);
                return Ok(());
            }
            last_status = outcome.status_raw.clone();
            if unsupported(&outcome.status_raw) && !credential_required(&outcome.status_raw) {
                return self.plain(token, opts, bin, spool_path, io).await;
            }
            if !credential_required(&outcome.status_raw) {
                return Err(outcome.exit_error());
            }
            // Never replay a rejected secret from the cache: a stale
            // security key PIN would burn the card's retry counter.
            self.cache
                .forget(&cache_key(&status_key(&outcome.status_raw)));
            last_err = Some(outcome.exit_error());
        }
        Err(last_err.expect("at least one attempt ran"))
    }

    /// Plain execution (Go `attemptIO.plain`): gpg exactly as invoked,
    /// so the agent's own pinentry collects the credential.
    #[cfg(unix)]
    async fn plain(
        &self,
        token: &CancellationToken,
        opts: &RunOptions,
        bin: &Path,
        spool_path: &Path,
        io: &mut AttemptIo,
    ) -> Result<(), RunnerError> {
        let outcome = exec_attempt(
            bin,
            &opts.args[1..],
            &opts.env,
            &opts.dir,
            spool_path,
            None,
            token,
        )
        .await;
        io.record(&outcome);
        if outcome.succeeded() {
            Ok(())
        } else {
            Err(outcome.exit_error())
        }
    }

    /// One credential for `attempt`, preferring the cache on the
    /// first attempt (Go `collectCredential`, `gpg.go:183-209`).
    #[cfg(unix)]
    async fn collect_credential(
        &self,
        status_raw: &str,
        attempt: usize,
        last_err: Option<&RunnerError>,
        args: &[String],
        token: &CancellationToken,
    ) -> Result<String, PromptError> {
        let key = status_key(status_raw);
        if attempt == 1 {
            let cached_key = cache_key(&key);
            if !cached_key.is_empty()
                && let Some(secret) = self.cache.get(&cached_key)
            {
                return Ok(secret);
            }
        }
        let kind = classify_kind(status_raw);
        // Go cache identity comes from the status lines alone
        // (`status.cacheKey()`, `gpg.go:394-397`); the `-u` fallback
        // below folds into the DISPLAY key only and must not become
        // the cache key. Convey the status key to the socket host
        // so its cache keys match Go's.
        let status_cache_key = cache_key(&key);
        let mut req_key = key;
        // Security keys report no key ID in the status output, so
        // fall back to the key the caller asked to sign with.
        if req_key.key_id.is_empty() && req_key.fingerprint.is_empty() {
            req_key.key_id = local_user(args);
        }
        let req = PinentryPromptRequest {
            id: String::new(),
            prompt: prompt_message(kind).to_string(),
            key: req_key,
            kind: kind.to_string(),
            retry_count: (attempt - 1) as i64,
            error: last_err.map(|e| e.to_string()).unwrap_or_default(),
            cache_key: status_cache_key,
        };
        match &self.prompter {
            None => Err(PromptError::NoPrompter),
            Some(prompter) => prompter(req, token.clone()).await,
        }
    }
}

/// Latest attempt's captured output (Go `attemptIO` buffers).
#[cfg(unix)]
#[derive(Default)]
struct AttemptIo {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[cfg(unix)]
impl AttemptIo {
    fn record(&mut self, outcome: &AttemptOutcome) {
        self.stdout = outcome.stdout.clone();
        self.stderr = outcome.stderr.clone();
    }
}

/// Spooled stdin file; removed on drop (Go `spoolStdin` cleanup).
struct SpoolGuard(PathBuf);

impl Drop for SpoolGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Copies the command stdin into a temp file positioned for re-reads
/// (Go `spoolStdin`, `gpg.go:568-589`).
async fn spool_stdin(source: &StdinSource) -> Result<SpoolGuard, RunnerError> {
    let path = std::env::temp_dir().join(format!("crush-gpg-stdin-{}", new_uuid()));
    let bytes: Vec<u8> = match source {
        StdinSource::Null => Vec::new(),
        StdinSource::Bytes(bytes) => bytes.clone(),
        StdinSource::Inherit => tokio::task::spawn_blocking(|| {
            use std::io::Read as _;
            let mut buf = Vec::new();
            std::io::stdin()
                .lock()
                .read_to_end(&mut buf)
                .map_err(|e| e.to_string())?;
            Ok::<Vec<u8>, String>(buf)
        })
        .await
        .map_err(|e| RunnerError::Message(format!("pinentry: spool stdin: {e}")))?
        .map_err(|e| RunnerError::Message(format!("pinentry: spool stdin: {e}")))?,
    };
    write_spool_file(&path, &bytes)
        .map_err(|e| RunnerError::Message(format!("pinentry: spool stdin: {e}")))?;
    Ok(SpoolGuard(path))
}

/// Writes the spooled stdin payload with owner-only permissions
/// (Go `os.CreateTemp` creates `0600`, `gpg.go:569`): the file holds
/// the full plaintext payload in a shared temp dir for the
/// operation's duration, so it must never be group/world-readable
/// under the process umask.
fn write_spool_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        // Open failure (collision, unwritable dir) means the file is
        // not ours — propagate without touching anything. Once we
        // created it, a mid-write failure (ENOSPC) must remove the
        // partial plaintext payload, never orphan it in the shared
        // temp dir (Go `spoolStdin` cleanup, `gpg.go:573-587`).
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        write_spool_to(file, path, bytes)
    }
    #[cfg(not(unix))]
    {
        match std::fs::write(path, bytes) {
            Ok(()) => Ok(()),
            Err(e) => {
                let _ = std::fs::remove_file(path);
                Err(e)
            }
        }
    }
}

/// Writes `bytes` to an already-created spool file, removing the
/// (partial) file at `path` on any write error (Go `cleanup()`
/// parity). Split from [`write_spool_file`] so tests can inject a
/// failing writer mid-write.
fn write_spool_to<W: std::io::Write>(
    mut writer: W,
    path: &Path,
    bytes: &[u8],
) -> std::io::Result<()> {
    match writer.write_all(bytes) {
        Ok(()) => Ok(()),
        Err(e) => {
            drop(writer);
            let _ = std::fs::remove_file(path);
            Err(e)
        }
    }
}

/// The `PATH` an exec should search: the child's last `PATH` entry,
/// else the inherited one.
fn env_path(env: &[(String, String)]) -> String {
    env.iter()
        .rfind(|(key, _)| key == "PATH")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("PATH").ok())
        .unwrap_or_default()
}

fn is_executable_file(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::metadata(path)
            .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        path.is_file()
    }
}

/// Go `exec.LookPath` equivalent for our spawn sites: a name
/// containing `/` is used directly; otherwise PATH entries are
/// searched (empty/relative entries resolve against the cwd).
fn look_path(name: &str, path_env: &str) -> Option<PathBuf> {
    if name.contains('/') {
        let path = PathBuf::from(name);
        return is_executable_file(&path).then_some(path);
    }
    for entry in path_env.split(':') {
        let candidate = if entry.is_empty() || entry == "." {
            std::env::current_dir().ok()?.join(name)
        } else {
            let dir = Path::new(entry);
            if dir.is_absolute() {
                dir.join(name)
            } else {
                std::env::current_dir().ok()?.join(dir).join(name)
            }
        };
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

/// Whether a gpg argv already routes status lines somewhere (Go
/// `hasStatusFD`, `gpg.go:271-279`).
fn has_status_fd(args: &[String]) -> bool {
    args.iter().any(|a| {
        a == "--status-fd"
            || a == "--status-file"
            || a.starts_with("--status-fd=")
            || a.starts_with("--status-file=")
    })
}

/// Parses the key details GPG reported (Go `status.key`,
/// `gpg.go:403-439`): USERID_HINT, NEED_PASSPHRASE, KEY_CONSIDERED /
/// DECRYPTION_KEY, CARDCTRL.
fn status_key(raw: &str) -> PinentryKey {
    let mut key = PinentryKey::default();
    for line in raw.trim().lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 3 {
            continue;
        }
        match fields[1] {
            "USERID_HINT" => {
                if key.key_id.is_empty() {
                    key.key_id = fields[2].to_string();
                }
                if fields.len() > 3 {
                    key.holder = fields[3..].join(" ");
                }
            }
            "NEED_PASSPHRASE" => {
                if key.key_id.is_empty() {
                    key.key_id = fields[2].to_string();
                }
            }
            "ENC_TO" => {
                if key.key_id.is_empty() {
                    key.key_id = fields[2].to_string();
                }
            }
            "KEY_CONSIDERED" | "DECRYPTION_KEY" => {
                if key.fingerprint.is_empty() || fields[1] == "KEY_CONSIDERED" {
                    key.fingerprint = fields[2].to_string();
                }
            }
            "CARDCTRL" if fields.len() > 3 => {
                key.card_number = fields[3].to_string();
            }
            _ => {}
        }
    }
    key
}

/// Stable cache identity (Go `status.cacheKey`, `gpg.go:394-397`):
/// fingerprint first, then key ID, then holder.
fn cache_key(key: &PinentryKey) -> String {
    if !key.fingerprint.is_empty() {
        key.fingerprint.clone()
    } else if !key.key_id.is_empty() {
        key.key_id.clone()
    } else {
        key.holder.clone()
    }
}

/// Whether the attempt failed for a missing/bad credential (Go
/// `credentialRequired`, `gpg.go:465-482`).
fn credential_required(raw: &str) -> bool {
    let low = raw.to_lowercase();
    [
        "[gnupg:] need_passphrase",
        "[gnupg:] missing_passphrase",
        "[gnupg:] bad_passphrase",
        "bad passphrase",
        "bad pin",
        "invalid pin",
        "no passphrase given",
        "no passphrase was given",
    ]
    .iter()
    .any(|m| low.contains(m))
}

/// Whether the agent cannot do loopback pinentry (Go `unsupported`,
/// `gpg.go:486-500`), so plain execution must take over.
fn unsupported(raw: &str) -> bool {
    let low = raw.to_lowercase();
    [
        "inappropriate ioctl",
        "no pinentry",
        "not allowed",
        "unknown option",
        "not supported",
    ]
    .iter()
    .any(|m| low.contains(m))
}

/// `pin` when the output mentions a PIN but not a passphrase,
/// otherwise `passphrase` (Go `classifyKind`, `gpg.go:504-510`).
fn classify_kind(raw: &str) -> &'static str {
    let lower = raw.to_lowercase();
    if lower.contains("pin") && !lower.contains("passphrase") {
        PINENTRY_KIND_PIN
    } else {
        PINENTRY_KIND_PASSPHRASE
    }
}

/// Human prompt text per kind (Go `promptMessage`, `message.go:5-10`).
fn prompt_message(kind: &str) -> &'static str {
    if kind == PINENTRY_KIND_PIN {
        "Please enter the PIN for your security key:"
    } else {
        "Please enter the passphrase for your GPG key:"
    }
}

/// The key named by `-u`/`--local-user`/`--default-key` in a gpg argv,
/// including bundled short flags ending in `u` (Go `localUser`,
/// `gpg.go:443-461`).
fn local_user(args: &[String]) -> String {
    for (i, arg) in args.iter().enumerate() {
        match arg.as_str() {
            "--local-user" | "--default-key" => {
                if let Some(next) = args.get(i + 1) {
                    return next.clone();
                }
            }
            _ => {
                if let Some(v) = arg.strip_prefix("--local-user=") {
                    return v.to_string();
                }
                if let Some(v) = arg.strip_prefix("--default-key=") {
                    return v.to_string();
                }
                if arg.starts_with('-')
                    && !arg.starts_with("--")
                    && arg.ends_with('u')
                    && arg.len() > 1
                    && let Some(next) = args.get(i + 1)
                {
                    return next.clone();
                }
            }
        }
    }
    String::new()
}

/// Runs one gpg attempt off the async runtime (blocking pipe I/O).
#[cfg(unix)]
async fn exec_attempt(
    bin: &Path,
    args: &[String],
    env: &[(String, String)],
    dir: &Path,
    spool_path: &Path,
    loopback: Option<LoopbackSpec>,
    token: &CancellationToken,
) -> AttemptOutcome {
    let bin = bin.to_path_buf();
    let args: Vec<String> = match &loopback {
        Some(spec) => {
            let mut full: Vec<String> = vec![
                "--batch".to_string(),
                "--pinentry-mode".to_string(),
                "loopback".to_string(),
                "--passphrase-fd".to_string(),
                "3".to_string(),
            ];
            if spec.want_status_fd {
                full.push("--status-fd".to_string());
                full.push("4".to_string());
            }
            full.extend(args.iter().cloned());
            full
        }
        None => args.to_vec(),
    };
    let env: Vec<(String, String)> = env.to_vec();
    let dir = dir.to_path_buf();
    let spool_path = spool_path.to_path_buf();
    let token = token.clone();
    tokio::task::spawn_blocking(move || {
        exec_attempt_blocking(&bin, &args, &env, &dir, &spool_path, loopback, &token)
    })
    .await
    .unwrap_or_else(|_| AttemptOutcome::spawn_error("pinentry: attempt task panicked".to_string()))
}

/// Blocking attempt execution: own session/process group (Go
/// `prepareProcess` Setsid), passphrase pipe on fd 3, status pipe on
/// fd 4, token cancel kills the group (Go `watchCancel`).
#[cfg(unix)]
fn exec_attempt_blocking(
    bin: &Path,
    args: &[String],
    env: &[(String, String)],
    dir: &Path,
    spool_path: &Path,
    loopback: Option<LoopbackSpec>,
    token: &CancellationToken,
) -> AttemptOutcome {
    use std::io::Read as _;
    use std::os::unix::io::FromRawFd as _;
    use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
    use std::process::{Command, Stdio};

    // Pipes: passphrase in on fd 3, status out on fd 4.
    let mut pw_read: i32 = -1;
    let mut pw_write: i32 = -1;
    let mut st_read: i32 = -1;
    let mut st_write: i32 = -1;
    if loopback.is_some() {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a valid out-array for pipe2.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return AttemptOutcome::spawn_error(format!(
                "pinentry: passphrase pipe: {}",
                std::io::Error::last_os_error()
            ));
        }
        pw_read = fds[0];
        pw_write = fds[1];
    }
    let want_status = loopback.as_ref().is_some_and(|s| s.want_status_fd);
    if want_status {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a valid out-array for pipe2.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            close_fd(pw_read);
            close_fd(pw_write);
            return AttemptOutcome::spawn_error(format!(
                "pinentry: status pipe: {}",
                std::io::Error::last_os_error()
            ));
        }
        st_read = fds[0];
        st_write = fds[1];
    }

    let stdin_file = match std::fs::File::open(spool_path) {
        Ok(file) => file,
        Err(e) => {
            close_fd(pw_read);
            close_fd(pw_write);
            close_fd(st_read);
            close_fd(st_write);
            return AttemptOutcome::spawn_error(format!("pinentry: open spooled stdin: {e}"));
        }
    };

    let mut cmd = Command::new(bin);
    cmd.args(args)
        .current_dir(dir)
        .stdin(stdin_file)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    // SAFETY: `pre_exec` runs in the child after fork, before exec.
    // `setsid` and `dup2` with the captured small-integer fds touch
    // no memory and are async-signal-safe.
    unsafe {
        cmd.pre_exec(move || {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            // Clear CLOEXEC before dup2: when pipe2 hands back fd 3
            // (or 4) itself, dup2 is a no-op that leaves CLOEXEC set,
            // and exec would close the very fd gpg must read.
            if pw_read >= 0 {
                libc::fcntl(pw_read, libc::F_SETFD, 0);
                if libc::dup2(pw_read, 3) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            if st_write >= 0 {
                libc::fcntl(st_write, libc::F_SETFD, 0);
                if libc::dup2(st_write, 4) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            close_fd(pw_read);
            close_fd(pw_write);
            close_fd(st_read);
            close_fd(st_write);
            return AttemptOutcome::spawn_error(e.to_string());
        }
    };
    // Parent copies of the child ends are no longer needed.
    close_fd(pw_read);
    close_fd(st_write);

    // Passphrase writer (best-effort, Go `Runner.exec` goroutine).
    let pw_writer = match (&loopback, pw_write) {
        (Some(spec), fd) if fd >= 0 => {
            let passphrase = spec.passphrase.clone();
            Some(std::thread::spawn(move || {
                let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
                use std::io::Write as _;
                let _ = file.write_all(format!("{passphrase}\n").as_bytes());
            }))
        }
        _ => None,
    };

    // Status-fd reader: drain fully, keep the first
    // STATUS_CAPTURE_LIMIT bytes like Go's recorder.
    let status_reader = (st_read >= 0).then(|| {
        std::thread::spawn(move || {
            let mut file = unsafe { std::fs::File::from_raw_fd(st_read) };
            let mut kept: Vec<u8> = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match file.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if kept.len() < STATUS_CAPTURE_LIMIT {
                            let room = STATUS_CAPTURE_LIMIT - kept.len();
                            kept.extend_from_slice(&buf[..n.min(room)]);
                        }
                    }
                }
            }
            kept
        })
    });

    let mut out_pipe = child.stdout.take();
    let mut err_pipe = child.stderr.take();
    let out_task = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(pipe) = out_pipe.as_mut() {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });
    let err_task = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(pipe) = err_pipe.as_mut() {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });

    // Token watcher: SIGKILL the child's process group (Go
    // `watchCancel`; the child leads its own group via setsid).
    let pid = child.id() as i32;
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let done = done.clone();
        let token = token.clone();
        std::thread::spawn(move || {
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                if token.is_cancelled() {
                    // SAFETY: negative pid targets the group; the
                    // pid was just spawned by this thread's parent.
                    unsafe {
                        libc::kill(-pid, libc::SIGKILL);
                    }
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };

    let wait = child.wait();
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = watcher.join();
    if let Some(writer) = pw_writer {
        let _ = writer.join();
    }
    let stdout = out_task.join().unwrap_or_default();
    let stderr = err_task.join().unwrap_or_default();
    let status_bytes: Vec<u8> = match status_reader {
        Some(handle) => handle.join().unwrap_or_default(),
        None => Vec::new(),
    };

    let (exit_code, signal) = match &wait {
        Ok(status) => (status.code(), status.signal()),
        Err(_) => (None, None),
    };
    let mut raw = stderr.clone();
    raw.extend_from_slice(&status_bytes);
    raw.truncate(STATUS_CAPTURE_LIMIT);
    AttemptOutcome {
        exit_code,
        signal,
        stdout,
        stderr,
        status_raw: String::from_utf8_lossy(&raw).into_owned(),
        spawn_error: wait.err().map(|e| e.to_string()),
    }
}

#[cfg(unix)]
fn close_fd(fd: i32) {
    if fd >= 0 {
        // SAFETY: `fd` is an open pipe end owned by this call.
        unsafe {
            libc::close(fd);
        }
    }
}

/// Single-quotes `s` for POSIX sh, escaping embedded quotes
/// (Go `shellQuote`, `integration.go:120-122`).
pub fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Creates a `0700` temp directory `temp_dir()/<prefix><uuid>`
/// (Go `os.MkdirTemp` creates `0700` dirs).
#[cfg(unix)]
pub(crate) fn make_temp_dir_0700(prefix: &str) -> std::io::Result<PathBuf> {
    make_temp_dir_0700_at(&std::env::temp_dir(), prefix)
}

/// Creates a `0700` directory `<base>/<prefix><uuid>` (see
/// [`make_temp_dir_0700`]); the ssh askpass integration's
/// start-failure path is exercised against an unwritable base.
#[cfg(unix)]
pub(crate) fn make_temp_dir_0700_at(base: &Path, prefix: &str) -> std::io::Result<PathBuf> {
    use std::os::unix::fs::DirBuilderExt as _;
    let mut last_err: Option<std::io::Error> = None;
    for _ in 0..16 {
        let path = base.join(format!("{prefix}{}", new_uuid()));
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                last_err = Some(e);
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.expect("loop ran"))
}

/// Writes the POSIX sh gpg wrapper invoking the hidden
/// `__pinentry-gpg` subcommand of `executable` (Go `WriteGPGWrapper`,
/// `integration.go:101-117`): `0700` temp dir, `0755` script
/// `#![sh] exec '<exe>' __pinentry-gpg "$@"`. Returns
/// `(wrapper_path, wrapper_dir)`; the caller owns cleanup.
#[cfg(unix)]
pub fn write_gpg_wrapper(executable: &Path) -> std::io::Result<(PathBuf, PathBuf)> {
    let dir = make_temp_dir_0700("crush-pinentry-")?;
    let path = dir.join("gpg-wrapper");
    let script = format!(
        "#!/bin/sh\nexec {} __pinentry-gpg \"$@\"\n",
        shell_quote(&executable.to_string_lossy())
    );
    match std::fs::write(&path, script) {
        Ok(()) => {}
        Err(e) => {
            let _ = std::fs::remove_dir_all(&dir);
            return Err(e);
        }
    }
    use std::os::unix::fs::PermissionsExt as _;
    if let Err(e) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(e);
    }
    Ok((path, dir))
}

/// Non-Unix stub: no POSIX shell wrapper (Go disables on Windows).
#[cfg(not(unix))]
pub fn write_gpg_wrapper(_executable: &Path) -> std::io::Result<(PathBuf, PathBuf)> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "integrated pinentry requires a POSIX shell",
    ))
}

/// Process-global integrated pinentry (Go `integrationCfg`,
/// `integration.go:28-32`): wrapper script + prompt socket owned by
/// the server process, started once (not per workspace).
pub struct PinentryIntegration {
    wrapper_dir: PathBuf,
    socket_dir: PathBuf,
    socket_path: PathBuf,
    wrapper_path: PathBuf,
    gpg_shim_path: PathBuf,
    cache_timeout: Duration,
    /// Server-side credential cache (the single cross-call
    /// authority, spec ruling for #126): the wrapper relay is a
    /// per-invocation process with a zero-TTL `Runner` cache (Go
    /// wrapper parity, `pinentry_gpg.go:47-49`), so the TTL from
    /// `pinentry_cache_timeout` is consumed here in the long-lived
    /// host — mirroring Go, where the cache lives in the long-lived
    /// in-process runner feeding the shell middleware. Disabled
    /// when `cache_timeout` is zero (Go nil-cache parity).
    cache: Arc<PassphraseCache>,
    shutdown: CancellationToken,
    accept_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for PinentryIntegration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinentryIntegration")
            .field("socket_path", &self.socket_path)
            .field("wrapper_path", &self.wrapper_path)
            .field("gpg_shim_path", &self.gpg_shim_path)
            .field("cache_timeout", &self.cache_timeout)
            .finish_non_exhaustive()
    }
}

/// Shell function-shim script sourced via `BASH_ENV` in
/// supervisor-spawned shells (the Rust real-bash seam for Go's
/// in-process `gpgHandler` middleware, `internal/shell/gpg.go`).
/// Implements Go's `ShouldIntercept`/`hasCredentialOperation`
/// (`gpg.go:515-563`) in POSIX shell: credential operations without
/// their own pinentry management run the `__pinentry-gpg` relay
/// with verbatim argv; everything else falls through to
/// `command gpg` (plain exec, byte-identical argv/exit/stderr).
/// The relay runs WITHOUT `exec` (plain function-tail command), so
/// the calling shell survives: compound commands continue and EXIT
/// traps fire, exactly as under Go's middleware, which returns an
/// exit status to the script (`gpg.go:39-56`). The script ends by
/// unsetting `BASH_ENV`: the functions stay defined in this shell,
/// but descendant non-interactive bashes no longer re-source the
/// shim (Go's middleware cannot see child processes either,
/// `run.go:368-373`), and `BASH_ENV` does not leak into the child
/// environment. `__CRUSH_EXE__` is replaced with the shell-quoted
/// supervisor binary path.
#[cfg(unix)]
const GPG_SHIM_SCRIPT: &str = r#"# Crush integrated-pinentry gpg interception shim, sourced via
# BASH_ENV in supervisor-spawned shells. Mirrors Go's
# pinentry.ShouldIntercept/hasCredentialOperation (gpg.go:515-563):
# credential ops without own pinentry management run the
# __pinentry-gpg relay; everything else runs plain gpg.
__crush_gpg_cred_op() {
  local a rest ch cred=0
  for a in "$@"; do
    case "$a" in
      --passphrase*|--pinentry-mode|--pinentry-mode=*) return 1 ;;
    esac
    case "$a" in
      --sign|--clearsign|--clear-sign|--detach-sign|--decrypt|--symmetric)
        cred=1 ;;
      -[!-]*)
        rest=${a#-}
        while [ -n "$rest" ]; do
          ch=${rest%"${rest#?}"}
          case "$ch" in
            s|b|c|d) cred=1; break ;;
          esac
          rest=${rest#?}
        done
        ;;
    esac
  done
  [ "$cred" = 1 ]
}
gpg() {
  if __crush_gpg_cred_op "$@"; then
    __CRUSH_EXE__ __pinentry-gpg "$@"
    return $?
  fi
  command gpg "$@"
}
gpg2() {
  if __crush_gpg_cred_op "$@"; then
    CRUSH_GPG_ARGV0=gpg2 __CRUSH_EXE__ __pinentry-gpg "$@"
    return $?
  fi
  command gpg2 "$@"
}
# Functions stay defined in this shell; BASH_ENV must not leak to
# descendant shells (they would re-source the shim) or child env.
unset BASH_ENV
"#;

/// Writes the `gpg`/`gpg2` BASH_ENV function shim (see
/// [`GPG_SHIM_SCRIPT`]) to `path` with mode `0644` (sourced, never
/// exec'd; the enclosing `0700` temp dir restricts access).
#[cfg(unix)]
fn write_gpg_shim(path: &Path, executable: &Path) -> std::io::Result<()> {
    let script =
        GPG_SHIM_SCRIPT.replace("__CRUSH_EXE__", &shell_quote(&executable.to_string_lossy()));
    std::fs::write(path, script)?;
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644))
}

static GLOBAL_INTEGRATION: Mutex<Option<Arc<PinentryIntegration>>> = Mutex::new(None);

/// The process-global integration, if started (Go
/// `IntegrationEnabled`/`GitWrapperEnv` source).
pub fn global_integration() -> Option<Arc<PinentryIntegration>> {
    GLOBAL_INTEGRATION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// Installs/clears the process-global integration (server startup
/// and shutdown).
pub fn set_global_integration(integration: Option<Arc<PinentryIntegration>>) {
    *GLOBAL_INTEGRATION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = integration;
}

impl PinentryIntegration {
    /// Starts the integration (Go `StartIntegration` /
    /// `startIntegration`, `server.go:46-139`): writes the wrapper,
    /// binds `pinentry.sock` (`0600`) in a `0700` temp dir, and
    /// serves prompt connections until [`Self::shutdown`] or drop.
    /// `provider` supplies the installed workspaces' prompt services
    /// per connection; `prompt_timeout` bounds one wait (Go: 10m).
    #[cfg(unix)]
    pub fn start(
        executable: &Path,
        cache_timeout: Duration,
        provider: ServicesProvider,
        prompt_timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        let (wrapper_path, wrapper_dir) = write_gpg_wrapper(executable)?;
        let gpg_shim_path = wrapper_dir.join("gpg-shim.sh");
        if let Err(e) = write_gpg_shim(&gpg_shim_path, executable) {
            let _ = std::fs::remove_dir_all(&wrapper_dir);
            return Err(e);
        }
        let cache = Arc::new(PassphraseCache::new(cache_timeout));
        let socket_dir = match make_temp_dir_0700("crush-pinentry-sock-") {
            Ok(dir) => dir,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        };
        let socket_path = socket_dir.join("pinentry.sock");
        let listener = match UnixListener::bind(&socket_path) {
            Ok(listener) => listener,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&socket_dir);
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        };
        {
            use std::os::unix::fs::PermissionsExt as _;
            if let Err(e) =
                std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))
            {
                let _ = std::fs::remove_dir_all(&socket_dir);
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        }
        let shutdown = CancellationToken::new();
        let accept_task = {
            let shutdown = shutdown.clone();
            let cache = cache.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        accepted = listener.accept() => match accepted {
                            Ok((stream, _)) => {
                                let provider = provider.clone();
                                let conn_shutdown = shutdown.clone();
                                let conn_cache = cache.clone();
                                tokio::spawn(async move {
                                    handle_connection(stream, provider, prompt_timeout, conn_shutdown, conn_cache).await;
                                });
                            }
                            Err(_) => break,
                        },
                    }
                }
            })
        };
        Ok(Arc::new(PinentryIntegration {
            wrapper_dir,
            socket_dir,
            socket_path,
            wrapper_path,
            gpg_shim_path,
            cache_timeout,
            cache,
            shutdown,
            accept_task: Mutex::new(Some(accept_task)),
        }))
    }

    /// Non-Unix stub: integrated pinentry is unix-only.
    #[cfg(not(unix))]
    pub fn start(
        _executable: &Path,
        _cache_timeout: Duration,
        _provider: ServicesProvider,
        _prompt_timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "integrated pinentry requires unix",
        ))
    }

    /// Prompt socket path (`CRUSH_PINENTRY_SOCK` value).
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Wrapper script path (`gpg.program` value).
    pub fn wrapper_path(&self) -> &Path {
        &self.wrapper_path
    }

    /// BASH_ENV function-shim path for direct shell `gpg`
    /// interception (see [`GPG_SHIM_SCRIPT`]).
    pub fn gpg_shim_path(&self) -> &Path {
        &self.gpg_shim_path
    }

    /// Configured credential-cache TTL (snapshot
    /// `pinentry_cache_timeout`; zero disables).
    pub fn cache_timeout(&self) -> Duration {
        self.cache_timeout
    }

    /// Environment redirecting git's gpg program to the wrapper for
    /// spawned processes (Go `GitWrapperEnv`, `integration.go:80-92`).
    pub fn git_wrapper_env(&self) -> Vec<(String, String)> {
        vec![
            ("GIT_CONFIG_COUNT".to_string(), "1".to_string()),
            ("GIT_CONFIG_KEY_0".to_string(), "gpg.program".to_string()),
            (
                "GIT_CONFIG_VALUE_0".to_string(),
                self.wrapper_path.to_string_lossy().into_owned(),
            ),
            (
                "CRUSH_PINENTRY_SOCK".to_string(),
                self.socket_path.to_string_lossy().into_owned(),
            ),
        ]
    }

    /// Stops accepting: cancels the shutdown token and aborts the
    /// accept task (it does not join it). Per-connection tasks are
    /// untracked; in-flight prompts end via their token, a child of
    /// the shutdown token.
    pub fn shutdown(&self) {
        // Go `DisableIntegration` zeroes cached credentials on
        // teardown (`integration.go:51-59` via `ClearCache`).
        self.cache.clear();
        self.shutdown.cancel();
        if let Some(task) = self
            .accept_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            task.abort();
        }
    }
}

impl Drop for PinentryIntegration {
    fn drop(&mut self) {
        self.shutdown();
        let _ = std::fs::remove_dir_all(&self.socket_dir);
        let _ = std::fs::remove_dir_all(&self.wrapper_dir);
    }
}

/// Serves one wrapper connection (Go `handleConnection`,
/// `server.go:156-189`): decode one JSON request, prompt until
/// answered/cancelled/timed out, answer with one JSON response.
/// The wrapper sends nothing after its request, so the read side
/// only returns at hangup — that cancels the prompt (Go's watcher
/// goroutine), never resolving it with a fabricated answer.
///
/// Server-side credential cache (#126): consulted before prompting
/// (attempt-1 / `retry_count == 0` requests only, Go
/// `collectCredential` parity) and populated on a successful prompt
/// answer; a retry request proves the previous secret was rejected
/// by gpg, so its entry is forgotten first (Go `Runner.Run`
/// forget-on-reject parity). Cancelled prompts never populate.
#[cfg(unix)]
async fn handle_connection(
    stream: UnixStream,
    provider: ServicesProvider,
    prompt_timeout: Duration,
    shutdown: CancellationToken,
    cache: Arc<PassphraseCache>,
) {
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::new(read_half);
    let mut line: Vec<u8> = Vec::new();
    match reader.read_until(b'\n', &mut line).await {
        Ok(0) | Err(_) => return,
        Ok(_) => {}
    }
    let wire: SocketRequestWire = match serde_json::from_slice(&line) {
        Ok(wire) => wire,
        Err(_) => return,
    };

    // Cache identity is the relay-conveyed status key (Go
    // `status.cacheKey()`), NOT the request's display key with its
    // `-u` fallback folded in; empty means gpg status named no key
    // and Go would never cache (set/get on "" are no-ops there).
    let cache_key_str = wire.request.cache_key.clone();
    if wire.request.retry_count > 0 {
        if !cache_key_str.is_empty() {
            cache.forget(&cache_key_str);
        }
    } else if !cache_key_str.is_empty()
        && let Some(cached_secret) = cache.get(&cache_key_str)
    {
        let resp = SocketResponse {
            secret: cached_secret,
            cancelled: false,
            error: String::new(),
        };
        let mut out = serde_json::to_string(&resp).expect("socket response serializes");
        out.push('\n');
        let _ = write_half.write_all(out.as_bytes()).await;
        let _ = write_half.shutdown().await;
        return;
    }

    // Child of server shutdown: cancelling the server token cancels
    // every in-flight prompt, exactly like Go's ctx tree.
    let token = shutdown.child();
    {
        let timer = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(prompt_timeout).await;
            timer.cancel();
        });
    }
    {
        let watcher_token = token.clone();
        let mut rest = reader.into_inner();
        tokio::spawn(async move {
            let mut buf = [0u8; 1];
            loop {
                match rest.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        watcher_token.cancel();
                        break;
                    }
                    Ok(_) => {}
                }
            }
        });
    }

    let services = provider();
    // The conveyed cache key is Rust relay↔host plumbing, not part
    // of the published prompt (Go's wire has no such field): strip
    // it before the request reaches the prompt service/SSE.
    let mut request = wire.request;
    request.cache_key.clear();
    let resp = match prompt_via_services(&services, request, &token).await {
        Ok(secret) => {
            // Populate before answering (cancelled/error outcomes
            // below never reach this arm, so cancelled is never
            // cached); the next attempt-1 request for this key is
            // served from cache without prompting.
            cache.set(&cache_key_str, &secret);
            SocketResponse {
                secret,
                cancelled: false,
                error: String::new(),
            }
        }
        Err(PromptError::Cancelled) => SocketResponse {
            secret: String::new(),
            cancelled: true,
            error: String::new(),
        },
        Err(PromptError::NoPrompter) => SocketResponse {
            secret: String::new(),
            cancelled: false,
            error: ERR_NO_PROMPTER_MESSAGE.to_string(),
        },
        Err(PromptError::Message(m)) => SocketResponse {
            secret: String::new(),
            cancelled: false,
            error: m,
        },
    };
    let mut out = serde_json::to_string(&resp).expect("socket response serializes");
    out.push('\n');
    let _ = write_half.write_all(out.as_bytes()).await;
    let _ = write_half.shutdown().await;
}

/// Runs the hidden `__pinentry-gpg` wrapper body (Go
/// `runPinentryGpg`, `cmd/pinentry_gpg.go:35-58`): with no socket
/// env it execs plain `gpg`; otherwise it drives the real gpg
/// through loopback pinentry, collecting the passphrase over the
/// host socket. Returns the process exit code (Go `exitWithStatus`:
/// cancelled → 2, gpg exit → its code, other → message + 1).
pub async fn run_pinentry_gpg(
    args: Vec<String>,
    socket: Option<PathBuf>,
    env: Vec<(String, String)>,
    stdin: StdinSource,
    stdout: OutputSink,
    stderr: OutputSink,
    token: &CancellationToken,
) -> i32 {
    // The shell shim's `gpg2` function passes its argv0 intent via
    // env (the relay's own argv is fixed by dispatch); the git
    // wrapper route never sets it and keeps Go's hardcoded `gpg`.
    // Stripped from the env handed to the real gpg below.
    let argv0 = env
        .iter()
        .find(|(key, _)| key == "CRUSH_GPG_ARGV0")
        .map(|(_, value)| value.clone())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "gpg".to_string());
    let env: Vec<(String, String)> = env
        .into_iter()
        .filter(|(key, _)| key != "CRUSH_GPG_ARGV0")
        .collect();
    let mut gpg_args = vec![argv0];
    gpg_args.extend(args);
    let Some(socket_path) = socket.filter(|p| !p.as_os_str().is_empty()) else {
        return plain_gpg(&gpg_args, &env, &stdin, &stdout, &stderr, token).await;
    };
    #[cfg(unix)]
    {
        let runner = Runner::with_prompter(Some(socket_prompter(socket_path)), Duration::ZERO);
        let dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        match runner
            .run(
                token,
                RunOptions {
                    args: gpg_args,
                    env,
                    dir,
                    stdin,
                    stdout,
                    stderr,
                },
            )
            .await
        {
            Ok(()) => 0,
            Err(e) => {
                let code = e.wrapper_exit_code();
                if matches!(e, RunnerError::Message(_)) {
                    eprintln!("{e}");
                }
                code
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (env, stdin, stdout, stderr);
        plain_gpg(&gpg_args, &env, &StdinSource::Null, &stdout, &stderr, token).await
    }
}

/// Plain gpg exactly as invoked (Go `runPlainGpg`,
/// `cmd/pinentry_gpg.go:62-72`), preserving stdio and exit status.
/// With inherited stdio it spawns directly; with captured sinks it
/// spools stdin and captures output like a Runner attempt.
async fn plain_gpg(
    args: &[String],
    env: &[(String, String)],
    stdin: &StdinSource,
    stdout: &OutputSink,
    stderr: &OutputSink,
    token: &CancellationToken,
) -> i32 {
    let Some(bin) = look_path(&args[0], &env_path(env)) else {
        eprintln!("exec: {:?}: executable file not found in $PATH", args[0]);
        return 1;
    };
    #[cfg(unix)]
    let inherit_stdio = matches!(stdin, StdinSource::Inherit)
        && matches!(stdout, OutputSink::Stdout)
        && matches!(stderr, OutputSink::Stderr);
    #[cfg(unix)]
    if inherit_stdio {
        return plain_gpg_inherited(&bin, &args[1..], env, token);
    }
    #[cfg(unix)]
    {
        let spool = match spool_stdin(stdin).await {
            Ok(spool) => spool,
            Err(e) => {
                eprintln!("{e}");
                return 1;
            }
        };
        let outcome = exec_attempt(
            &bin,
            &args[1..],
            env,
            &std::env::current_dir().unwrap_or_default(),
            &spool.0,
            None,
            token,
        )
        .await;
        stdout.write_all(&outcome.stdout);
        stderr.write_all(&outcome.stderr);
        if let Some(message) = &outcome.spawn_error {
            eprintln!("{message}");
            return 1;
        }
        outcome
            .exit_code
            .unwrap_or_else(|| outcome.signal.map(|s| 128 + s).unwrap_or(1))
    }
    #[cfg(not(unix))]
    {
        let _ = (stdin, stdout, stderr, token);
        1
    }
}

/// Inherited-stdio plain spawn: token cancel kills the group.
#[cfg(unix)]
fn plain_gpg_inherited(
    bin: &Path,
    args: &[String],
    env: &[(String, String)],
    token: &CancellationToken,
) -> i32 {
    use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
    let mut cmd = std::process::Command::new(bin);
    cmd.args(args)
        .env_clear()
        .envs(env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    // SAFETY: setsid is async-signal-safe (see exec_attempt_blocking).
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            eprintln!("{e}");
            return 1;
        }
    };
    let pid = child.id() as i32;
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let watcher = {
        let done = done.clone();
        let token = token.clone();
        std::thread::spawn(move || {
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                if token.is_cancelled() {
                    // SAFETY: pid just spawned above; negative = group.
                    unsafe {
                        libc::kill(-pid, libc::SIGKILL);
                    }
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };
    let status = child.wait();
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = watcher.join();
    match status {
        Ok(s) => s.code().unwrap_or_else(|| match s.signal() {
            Some(sig) => 128 + sig,
            None => 1,
        }),
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::io::AsyncWriteExt as _;
    use tokio::net::UnixStream;

    use crate::broker::Broker;
    use crate::prompt_service::PromptService;
    use crate::proto::{PinentryKey, PinentryPromptRequest};
    use crate::supervisor::CancellationToken;

    use super::{
        OutputSink, PassphraseCache, PinentryIntegration, PromptError, PrompterFn, Runner,
        RunnerError, StdinSource, ask_credential_over_socket, cache_key, prompt_via_services,
        run_pinentry_gpg, shell_quote, write_gpg_wrapper,
    };

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "crush-pinentry-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn service(ws: &str) -> (Arc<PromptService>, Broker) {
        let broker = Broker::new();
        (Arc::new(PromptService::new(ws, broker.clone())), broker)
    }

    fn provider(
        services: Vec<Arc<PromptService>>,
    ) -> Arc<dyn Fn() -> Vec<Arc<PromptService>> + Send + Sync> {
        Arc::new(move || services.clone())
    }

    fn prompt_req(id: &str) -> PinentryPromptRequest {
        PinentryPromptRequest {
            id: id.to_string(),
            prompt: "Please enter the passphrase for your GPG key:".to_string(),
            key: PinentryKey {
                fingerprint: "FPR123".to_string(),
                ..Default::default()
            },
            kind: "passphrase".to_string(),
            retry_count: 0,
            error: String::new(),
            // Status-derived cache identity (matches the
            // fingerprint above, as the relay would convey).
            cache_key: "FPR123".to_string(),
        }
    }

    /// Prompter answering/tests recording every request it sees.
    fn recording_prompter(
        answers: Vec<Result<String, PromptError>>,
        calls: Arc<Mutex<Vec<PinentryPromptRequest>>>,
    ) -> PrompterFn {
        let answers = Arc::new(Mutex::new(answers.into_iter()));
        Arc::new(move |req, _token| {
            let calls = calls.clone();
            let answers = answers.clone();
            Box::pin(async move {
                calls.lock().expect("calls").push(req);
                answers
                    .lock()
                    .expect("answers")
                    .next()
                    .expect("scripted answer left")
            })
        })
    }

    const FAKE_GPG: &str = r#"#!/bin/sh
mode=${FAKE_GPG_MODE:-need}
expect=${FAKE_GPG_EXPECT:-good}
log=${FAKE_GPG_LOG:-/dev/null}
{
  printf 'INVOCATION'
  for a in "$@"; do printf ' <%s>' "$a"; done
  printf '\n'
} >> "$log"
loopback=0
pwfd=""
sfd=""
prev=""
for a in "$@"; do
  case "$prev" in
    --passphrase-fd) pwfd=$a ;;
    --status-fd) sfd=$a ;;
  esac
  case "$a" in --pinentry-mode) loopback=1 ;; esac
  prev=$a
done
case "$pwfd" in ''|*[!0-9]*) pwfd="" ;; esac
case "$sfd" in ''|*[!0-9]*) sfd="" ;; esac
pw=""
if [ -n "$pwfd" ]; then
  eval "IFS= read -r pw <&$pwfd" || pw=""
fi
printf 'PW:<%s>\n' "$pw" >> "$log"
if [ -n "$sfd" ]; then
  eval "printf '[GNUPG:] KEY_CONSIDERED %s 0\\n' \"${FAKE_GPG_FPR:-FPR123}\" >&$sfd"
  eval "printf '[GNUPG:] USERID_HINT KEYID123 Holder Name\\n' >&$sfd"
fi
case "$mode" in
  unprotected)
    printf 'signed-output\n'
    exit 0
    ;;
  unsupported)
    if [ "$loopback" = "1" ]; then
      printf 'gpg: unknown option --pinentry-mode\n' >&2
      exit 2
    fi
    printf 'signed-output\n'
    exit 0
    ;;
  failhard)
    printf 'gpg: signing failed\n' >&2
    exit 7
    ;;
  hang)
    sleep 30
    printf 'signed-output\n'
    exit 0
    ;;
  need|*)
    if [ "$pw" = "$expect" ]; then
      printf 'signed-output\n'
      exit 0
    fi
    if [ -z "$pw" ]; then
      printf '[GNUPG:] NEED_PASSPHRASE KEYID123\n' >&2
    else
      printf 'gpg: BAD_PASSPHRASE (try again)\n' >&2
      printf '[GNUPG:] BAD_PASSPHRASE KEYID123\n' >&2
    fi
    exit 2
    ;;
esac
"#;

    struct FakeGpg {
        dir: PathBuf,
        log: PathBuf,
    }

    fn write_fake_gpg(root: &Path) -> FakeGpg {
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).expect("bin dir");
        let script = bin.join("gpg");
        std::fs::write(&script, FAKE_GPG).expect("fake gpg");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake");
        }
        FakeGpg {
            log: root.join("fake-gpg.log"),
            dir: bin,
        }
    }

    fn fake_env(fake: &FakeGpg, mode: &str) -> Vec<(String, String)> {
        let path = format!(
            "{}:{}",
            fake.dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        vec![
            ("PATH".to_string(), path),
            ("FAKE_GPG_MODE".to_string(), mode.to_string()),
            ("FAKE_GPG_EXPECT".to_string(), "good".to_string()),
            ("FAKE_GPG_LOG".to_string(), fake.log.display().to_string()),
            ("FAKE_GPG_FPR".to_string(), "FPR123".to_string()),
        ]
    }

    fn mem_sink() -> (OutputSink, Arc<Mutex<Vec<u8>>>) {
        let buf = Arc::new(Mutex::new(Vec::new()));
        (OutputSink::Memory(buf.clone()), buf)
    }

    fn run_opts(
        fake: &FakeGpg,
        mode: &str,
        stdout: OutputSink,
        stderr: OutputSink,
    ) -> super::RunOptions {
        super::RunOptions {
            args: vec![
                "gpg".to_string(),
                "--detach-sign".to_string(),
                "--local-user".to_string(),
                "KEYID123".to_string(),
            ],
            env: fake_env(fake, mode),
            dir: fake.log.parent().expect("root").to_path_buf(),
            stdin: StdinSource::Bytes(b"payload".to_vec()),
            stdout,
            stderr,
        }
    }

    fn log_text(fake: &FakeGpg) -> String {
        std::fs::read_to_string(&fake.log).unwrap_or_default()
    }

    #[test]
    fn pinentry_shell_quote_and_wrapper_script() {
        assert_eq!(shell_quote("/plain/path/crush"), "'/plain/path/crush'");
        assert_eq!(shell_quote("/with space/crush"), "'/with space/crush'");
        assert_eq!(shell_quote("/it's/crush"), r"'/it'\''s/crush'");

        let root = temp_root("wrapper");
        let (path, dir) =
            write_gpg_wrapper(Path::new("/opt/crush bin/crush")).expect("wrapper writes");
        let content = std::fs::read_to_string(&path).expect("read wrapper");
        assert_eq!(
            content,
            "#!/bin/sh\nexec '/opt/crush bin/crush' __pinentry-gpg \"$@\"\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let file_mode = std::fs::metadata(&path)
                .expect("stat wrapper")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(file_mode, 0o755, "wrapper file mode");
            let dir_mode = std::fs::metadata(&dir)
                .expect("stat wrapper dir")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700, "wrapper dir mode");
        }
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pinentry_passphrase_cache_expiry_forget_clear() {
        let cache = PassphraseCache::new(Duration::from_millis(30));
        cache.set("k1", "secret-one");
        assert_eq!(cache.get("k1"), Some("secret-one".to_string()));
        cache.set("k1", "secret-two");
        assert_eq!(cache.get("k1"), Some("secret-two".to_string()));
        cache.forget("k1");
        assert_eq!(cache.get("k1"), None);
        cache.set("k2", "secret-three");
        cache.clear();
        assert_eq!(cache.get("k2"), None);
        cache.set("k3", "secret-four");
        std::thread::sleep(Duration::from_millis(45));
        assert_eq!(cache.get("k3"), None, "expired entry misses");
        let empty = PassphraseCache::new(Duration::ZERO);
        empty.set("", "ignored");
        assert_eq!(empty.get(""), None, "empty key never stored (Go set)");
    }

    /// The spooled stdin payload sits in the shared temp dir for the
    /// operation's duration; Go `os.CreateTemp` makes it `0600`.
    #[cfg(unix)]
    #[tokio::test]
    async fn pinentry_spool_stdin_file_mode_0600() {
        use std::os::unix::fs::PermissionsExt as _;

        for source in [
            super::StdinSource::Null,
            super::StdinSource::Bytes(b"payload".to_vec()),
        ] {
            let guard = super::spool_stdin(&source).await.expect("spool");
            let mode = std::fs::metadata(&guard.0)
                .expect("stat spool")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "spool file must be owner-only");
            let content = std::fs::read(&guard.0).expect("read spool");
            let want: &[u8] = match &source {
                super::StdinSource::Bytes(bytes) => bytes,
                _ => b"",
            };
            assert_eq!(content, want);
            let path = guard.0.clone();
            drop(guard);
            assert!(!path.exists(), "spool removed on drop");
        }
    }

    /// Mid-write failure (ENOSPC) must not orphan the partial
    /// plaintext spool file (Go `spoolStdin` cleanup,
    /// `gpg.go:573-587`): the writer seam fails after a partial
    /// write, and the file must be gone with the error propagated.
    #[cfg(unix)]
    #[test]
    fn pinentry_spool_write_failure_removes_partial_file() {
        use std::os::unix::fs::OpenOptionsExt as _;

        struct FailingWriter(std::fs::File);
        impl std::io::Write for FailingWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                // Partial write lands, then the disk "fills".
                let n = self.0.write(&buf[..buf.len().min(2)])?;
                let _ = n;
                Err(std::io::Error::from_raw_os_error(libc::ENOSPC))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let root = temp_root("spoolpartial");
        let path = root.join("crush-gpg-stdin-partial");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .expect("create spool");
        let result = super::write_spool_to(FailingWriter(file), &path, b"payload-bytes");
        assert!(result.is_err(), "write error propagates");
        assert_eq!(
            result.expect_err("err").raw_os_error(),
            Some(libc::ENOSPC),
            "original error preserved"
        );
        assert!(!path.exists(), "partial spool file removed: {path:?}");

        // Open-side failures are not ours to clean: a pre-existing
        // file at the spool path survives a create_new collision
        // untouched, and an unwritable parent leaves nothing behind.
        let sentinel = root.join("crush-gpg-stdin-sentinel");
        std::fs::write(&sentinel, b"keep me").expect("sentinel");
        assert!(
            super::write_spool_file(&sentinel, b"payload").is_err(),
            "create_new collision errors"
        );
        assert_eq!(
            std::fs::read(&sentinel).expect("read sentinel"),
            b"keep me",
            "pre-existing file untouched on open failure"
        );
        let missing = root.join("no-such-dir").join("crush-gpg-stdin-x");
        assert!(
            super::write_spool_file(&missing, b"payload").is_err(),
            "unwritable parent errors"
        );
        assert!(!missing.exists(), "nothing created on open failure");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_socket_server_secret_and_cancel_roundtrip() {
        let root = temp_root("sockround");
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::ZERO,
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        // Secret round trip.
        let task_svc = svc.clone();
        let answerer = tokio::spawn(async move {
            // Wait until the prompt registers, then answer it.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while task_svc.pending_pinentry().is_none() {
                assert!(std::time::Instant::now() < deadline, "prompt registered");
                tokio::task::yield_now().await;
            }
            let req = task_svc.pending_pinentry().expect("pending");
            assert!(task_svc.answer_pinentry(&req.id, "s3cret-val"));
        });
        let secret = ask_credential_over_socket(&sock, prompt_req("req-1"), &token)
            .await
            .expect("secret over socket");
        assert_eq!(secret, "s3cret-val");
        answerer.await.expect("answerer");

        // Cancel round trip.
        let task_svc = svc.clone();
        let canceller = tokio::spawn(async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while task_svc.pending_pinentry().is_none() {
                assert!(std::time::Instant::now() < deadline, "prompt registered");
                tokio::task::yield_now().await;
            }
            let req = task_svc.pending_pinentry().expect("pending");
            assert!(task_svc.cancel_pinentry(&req.id));
        });
        let cancelled = ask_credential_over_socket(&sock, prompt_req("req-2"), &token).await;
        assert_eq!(cancelled, Err(PromptError::Cancelled));
        canceller.await.expect("canceller");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_socket_server_no_subscriber_no_prompter() {
        let root = temp_root("nosub");
        let (svc, _broker) = service("ws1");
        // No subscription kept alive: Go ErrNoPrompter gate.
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::ZERO,
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let token = CancellationToken::new();
        let outcome =
            ask_credential_over_socket(integ.socket_path(), prompt_req("req-x"), &token).await;
        assert_eq!(outcome, Err(PromptError::NoPrompter));
        assert!(
            svc.pending_pinentry().is_none(),
            "no-subscriber gate must not register a prompt"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_prompt_via_services_routes_to_subscribed() {
        let (svc1, _b1) = service("ws1");
        let (svc2, broker2) = service("ws2");
        let _sub2 = broker2.subscribe("ws2");
        let token = CancellationToken::new();
        let task_svc = svc2.clone();
        let answerer = tokio::spawn(async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while task_svc.pending_pinentry().is_none() {
                assert!(std::time::Instant::now() < deadline, "prompt registered");
                tokio::task::yield_now().await;
            }
            let req = task_svc.pending_pinentry().expect("pending");
            assert!(task_svc.answer_pinentry(&req.id, "routed-secret"));
        });
        let out = prompt_via_services(
            &[svc1, svc2],
            PinentryPromptRequest {
                id: "route-1".to_string(),
                prompt: "unlock".to_string(),
                ..Default::default()
            },
            &token,
        )
        .await;
        assert_eq!(out, Ok("routed-secret".to_string()));
        answerer.await.expect("answerer");
    }

    #[tokio::test]
    async fn pinentry_socket_server_disconnect_cancels_pending() {
        let root = temp_root("disconnect");
        let (svc, broker) = service("ws1");
        let mut sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::ZERO,
            provider(vec![svc.clone()]),
            Duration::from_secs(30),
        )
        .expect("integration starts");

        let mut stream = UnixStream::connect(integ.socket_path())
            .await
            .expect("connect");
        let wire = serde_json::json!({ "request": prompt_req("disc-1") }).to_string() + "\n";
        stream.write_all(wire.as_bytes()).await.expect("write req");

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.pending_pinentry().is_none() {
            assert!(std::time::Instant::now() < deadline, "prompt registered");
            tokio::task::yield_now().await;
        }
        // Client hangs up: server cancels the pending prompt token.
        drop(stream);

        let ev = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event")
            .expect("request event");
        assert_eq!(ev.payload["payload"]["id"], "disc-1");
        let notif = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("notification")
            .expect("notification event");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "disc-1" }),
            "disconnect publishes the resolution notification"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.pending_pinentry().is_some() {
            assert!(std::time::Instant::now() < deadline, "pending cleared");
            tokio::task::yield_now().await;
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_probe_success_needs_no_prompt() {
        let root = temp_root("probe");
        let fake = write_fake_gpg(&root);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(vec![], calls.clone())),
            Duration::ZERO,
        );
        let (so, so_buf) = mem_sink();
        let (se, _se_buf) = mem_sink();
        let token = CancellationToken::new();
        runner
            .run(&token, run_opts(&fake, "unprotected", so, se))
            .await
            .expect("probe succeeds");
        assert!(calls.lock().expect("calls").is_empty(), "no prompt");
        let log = log_text(&fake);
        assert_eq!(log.matches("INVOCATION").count(), 1, "one exec: {log}");
        assert!(log.contains("<--pinentry-mode>"), "loopback probe: {log}");
        assert!(log.contains("PW:<>"), "empty probe passphrase: {log}");
        let out = String::from_utf8(so_buf.lock().expect("out").clone()).expect("utf8");
        assert!(
            out.contains("signed-output"),
            "final output replayed: {out}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_retries_then_caches() {
        let root = temp_root("retry");
        let fake = write_fake_gpg(&root);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(
                vec![
                    Ok("bad-one".to_string()),
                    Ok("bad-two".to_string()),
                    Ok("good".to_string()),
                ],
                calls.clone(),
            )),
            Duration::from_secs(60),
        );
        let token = CancellationToken::new();
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        runner
            .run(&token, run_opts(&fake, "need", so, se))
            .await
            .expect("third attempt succeeds");
        {
            let calls = calls.lock().expect("calls");
            assert_eq!(calls.len(), 3, "three prompts");
            assert_eq!(calls[0].retry_count, 0);
            assert_eq!(calls[1].retry_count, 1);
            assert_eq!(calls[2].retry_count, 2);
            assert!(calls[0].error.is_empty(), "probe error not carried");
            assert!(!calls[1].error.is_empty(), "retry carries last error");
            assert!(!calls[2].error.is_empty());
            assert_eq!(calls[0].key.fingerprint, "FPR123");
            assert_eq!(
                calls[0].prompt,
                "Please enter the passphrase for your GPG key:"
            );
        }
        // Cache hit: a fresh Run prompts zero times (attempt-1 collect).
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        runner
            .run(&token, run_opts(&fake, "need", so, se))
            .await
            .expect("cached credential succeeds");
        assert_eq!(
            calls.lock().expect("calls").len(),
            3,
            "cache hit: no prompt"
        );
        let log = log_text(&fake);
        assert!(log.contains("PW:<good>"), "good pw reached gpg: {log}");
        assert!(log.contains("PW:<bad-one>"), "bad pw reached gpg: {log}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_forgets_rejected_cached_secret() {
        let root = temp_root("forget");
        let fake = write_fake_gpg(&root);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(
                vec![Ok("good".to_string())],
                calls.clone(),
            )),
            Duration::from_secs(60),
        );
        runner.cache.set("FPR123", "stale-secret");
        let token = CancellationToken::new();
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        runner
            .run(&token, run_opts(&fake, "need", so, se))
            .await
            .expect("re-prompt after rejecting stale succeeds");
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 1, "exactly one fresh prompt");
        assert_eq!(
            calls[0].retry_count, 1,
            "rejected cache counts as attempt 1"
        );
        drop(calls);
        assert_eq!(
            runner.cache.get("FPR123"),
            Some("good".to_string()),
            "cache holds the accepted secret, never the rejected one"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_no_prompter_falls_back_plain() {
        let root = temp_root("noprompt");
        let fake = write_fake_gpg(&root);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(
                vec![Err(super::PromptError::NoPrompter)],
                calls,
            )),
            Duration::ZERO,
        );
        let token = CancellationToken::new();
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let err = runner
            .run(&token, run_opts(&fake, "need", so, se))
            .await
            .expect_err("plain gpg still needs the credential");
        assert!(matches!(err, RunnerError::Exit { code: 2, .. }), "{err:?}");
        let log = log_text(&fake);
        let invocations: Vec<&str> = log
            .lines()
            .filter(|l| l.starts_with("INVOCATION"))
            .collect();
        assert_eq!(invocations.len(), 2, "probe + plain: {log}");
        assert!(
            !invocations[1].contains("--pinentry-mode"),
            "second invocation is plain gpg: {log}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_unsupported_falls_back_plain() {
        let root = temp_root("unsupported");
        let fake = write_fake_gpg(&root);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(Some(recording_prompter(vec![], calls)), Duration::ZERO);
        let token = CancellationToken::new();
        let (so, so_buf) = mem_sink();
        let (se, _) = mem_sink();
        runner
            .run(&token, run_opts(&fake, "unsupported", so, se))
            .await
            .expect("plain fallback succeeds");
        let out = String::from_utf8(so_buf.lock().expect("out").clone()).expect("utf8");
        assert!(
            out.contains("signed-output"),
            "plain output replayed: {out}"
        );
        let log = log_text(&fake);
        assert_eq!(
            log.matches("INVOCATION").count(),
            2,
            "loopback + plain: {log}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_exit_error_and_cancel_mapping() {
        let root = temp_root("exitmap");
        let fake = write_fake_gpg(&root);
        let token = CancellationToken::new();

        let runner = Runner::with_prompter(None, Duration::ZERO);
        let (so, _) = mem_sink();
        let (se, se_buf) = mem_sink();
        let err = runner
            .run(&token, run_opts(&fake, "failhard", so, se))
            .await
            .expect_err("hard failure");
        match &err {
            RunnerError::Exit { code, stderr } => {
                assert_eq!(*code, 7);
                assert!(stderr.contains("signing failed"), "{stderr}");
            }
            other => panic!("expected Exit, got {other:?}"),
        }
        // Final attempt stderr still replays to the caller (Go replay).
        let replayed = String::from_utf8(se_buf.lock().expect("err").clone()).expect("utf8");
        assert!(replayed.contains("signing failed"), "{replayed}");

        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(
                vec![Err(super::PromptError::Cancelled)],
                calls,
            )),
            Duration::ZERO,
        );
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let err = runner
            .run(&token, run_opts(&fake, "need", so, se))
            .await
            .expect_err("cancelled prompt");
        assert_eq!(err, RunnerError::Cancelled);
        assert_eq!(RunnerError::wrapper_exit_code(&err), 2);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_runner_token_cancel_kills_attempt() {
        let root = temp_root("hang");
        let fake = write_fake_gpg(&root);
        let runner = Runner::with_prompter(None, Duration::ZERO);
        let token = CancellationToken::new();
        let canceller = {
            let token = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(150)).await;
                token.cancel();
            })
        };
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            runner.run(&token, run_opts(&fake, "hang", so, se)),
        )
        .await
        .expect("attempt must end promptly after cancel");
        canceller.await.expect("canceller");
        assert!(outcome.is_err(), "killed attempt errors: {outcome:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_wrapper_relay_end_to_end() {
        let root = temp_root("relay");
        let fake = write_fake_gpg(&root);
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::ZERO,
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");

        let task_svc = svc.clone();
        let answerer = tokio::spawn(async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while task_svc.pending_pinentry().is_none() {
                assert!(std::time::Instant::now() < deadline, "prompt registered");
                tokio::task::yield_now().await;
            }
            let req = task_svc.pending_pinentry().expect("pending");
            assert!(task_svc.answer_pinentry(&req.id, "good"));
        });

        let (so, so_buf) = mem_sink();
        let (se, _) = mem_sink();
        let token = CancellationToken::new();
        let code = run_pinentry_gpg(
            vec![
                "--detach-sign".to_string(),
                "--local-user".to_string(),
                "KEYID123".to_string(),
            ],
            Some(integ.socket_path().to_path_buf()),
            fake_env(&fake, "need"),
            StdinSource::Bytes(b"payload".to_vec()),
            so,
            se,
            &token,
        )
        .await;
        answerer.await.expect("answerer");
        assert_eq!(code, 0, "wrapper exit");
        let out = String::from_utf8(so_buf.lock().expect("out").clone()).expect("utf8");
        assert!(out.contains("signed-output"), "signed output: {out}");
        let log = log_text(&fake);
        assert!(log.contains("PW:<good>"), "secret relayed to gpg: {log}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_wrapper_plain_without_socket() {
        let root = temp_root("plainwrap");
        let fake = write_fake_gpg(&root);
        let (so, so_buf) = mem_sink();
        let (se, _) = mem_sink();
        let token = CancellationToken::new();
        let code = run_pinentry_gpg(
            vec!["--detach-sign".to_string()],
            None,
            fake_env(&fake, "unsupported"),
            StdinSource::Null,
            so,
            se,
            &token,
        )
        .await;
        assert_eq!(code, 0, "plain gpg exit");
        let out = String::from_utf8(so_buf.lock().expect("out").clone()).expect("utf8");
        assert!(out.contains("signed-output"), "{out}");
        let log = log_text(&fake);
        assert!(
            !log.contains("--pinentry-mode"),
            "no loopback flags on plain path: {log}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn pinentry_integration_env_modes_and_cleanup() {
        let root = temp_root("integ");
        let (_svc, _broker) = service("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(300),
            provider(vec![]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let env: HashMap<String, String> = integ.git_wrapper_env().into_iter().collect();
        assert_eq!(env.get("GIT_CONFIG_COUNT").map(String::as_str), Some("1"));
        assert_eq!(
            env.get("GIT_CONFIG_KEY_0").map(String::as_str),
            Some("gpg.program")
        );
        assert_eq!(
            env.get("GIT_CONFIG_VALUE_0").map(String::as_str),
            Some(integ.wrapper_path().to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("CRUSH_PINENTRY_SOCK").map(String::as_str),
            Some(integ.socket_path().to_string_lossy().as_ref())
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let sock_mode = std::fs::metadata(integ.socket_path())
                .expect("stat socket")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(sock_mode, 0o600, "socket mode");
        }
        let wrapper_path = integ.wrapper_path().to_path_buf();
        let socket_path = integ.socket_path().to_path_buf();
        drop(integ);
        assert!(!wrapper_path.exists(), "wrapper removed on drop");
        assert!(!socket_path.exists(), "socket removed on drop");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Spawns a task that answers the next prompt `svc` registers
    /// with `secret` (or cancels it when `secret` is `None`).
    fn spawn_pinentry_answerer(
        svc: Arc<PromptService>,
        secret: Option<&'static str>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while svc.pending_pinentry().is_none() {
                assert!(std::time::Instant::now() < deadline, "prompt registered");
                tokio::task::yield_now().await;
            }
            let req = svc.pending_pinentry().expect("pending");
            match secret {
                Some(secret) => assert!(svc.answer_pinentry(&req.id, secret)),
                None => assert!(svc.cancel_pinentry(&req.id)),
            }
        })
    }

    /// #126 close-out: a second request for the same key within the
    /// TTL is answered from the host cache WITHOUT publishing a
    /// prompt (Go `collectCredential` attempt-1 cache consult,
    /// `gpg.go:184-190`).
    #[tokio::test]
    async fn pinentry_cache_host_hit_skips_second_prompt() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let answerer = spawn_pinentry_answerer(svc.clone(), Some("s1-secret"));
        let first = ask_credential_over_socket(&sock, prompt_req("cache-1"), &token)
            .await
            .expect("first request prompts");
        assert_eq!(first, "s1-secret");
        answerer.await.expect("answerer");

        // No answerer spawned: a cache miss would publish a prompt
        // and hang, so the timeout makes a miss fail loudly.
        let second = tokio::time::timeout(
            Duration::from_secs(3),
            ask_credential_over_socket(&sock, prompt_req("cache-2"), &token),
        )
        .await
        .expect("cache hit answers without prompting (no hang)")
        .expect("second request served from cache");
        assert_eq!(second, "s1-secret", "cached secret returned verbatim");
        assert!(
            svc.pending_pinentry().is_none(),
            "cache hit must not register a prompt"
        );
    }

    /// After the TTL expires the host prompts again (Go `get` drops
    /// expired entries, `prompt.go:262-278`).
    #[tokio::test]
    async fn pinentry_cache_host_expiry_reprompts() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_millis(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let answerer = spawn_pinentry_answerer(svc.clone(), Some("first-secret"));
        let first = ask_credential_over_socket(&sock, prompt_req("exp-1"), &token)
            .await
            .expect("first request prompts");
        assert_eq!(first, "first-secret");
        answerer.await.expect("answerer");

        tokio::time::sleep(Duration::from_millis(150)).await;

        let answerer = spawn_pinentry_answerer(svc.clone(), Some("second-secret"));
        let second = ask_credential_over_socket(&sock, prompt_req("exp-2"), &token)
            .await
            .expect("expired entry re-prompts");
        assert_eq!(second, "second-secret", "fresh prompt after expiry");
        answerer.await.expect("answerer");
    }

    /// A cancelled prompt is never cached (Go: no successful exec →
    /// no `storeCredential`): the next request for the same key
    /// prompts afresh.
    #[tokio::test]
    async fn pinentry_cache_host_cancel_never_cached() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let canceller = spawn_pinentry_answerer(svc.clone(), None);
        let cancelled = ask_credential_over_socket(&sock, prompt_req("can-1"), &token).await;
        assert_eq!(cancelled, Err(PromptError::Cancelled));
        canceller.await.expect("canceller");

        // Timeout-wrapped: if the cancel had populated the cache the
        // ask would return instantly with a bogus secret instead of
        // the freshly answered one asserted here.
        let answerer = spawn_pinentry_answerer(svc.clone(), Some("fresh-secret"));
        let second = tokio::time::timeout(
            Duration::from_secs(3),
            ask_credential_over_socket(&sock, prompt_req("can-2"), &token),
        )
        .await
        .expect("post-cancel request prompts (no hang)")
        .expect("post-cancel request answered");
        assert_eq!(second, "fresh-secret");
        answerer.await.expect("answerer");
    }

    /// A retry request (`retry_count > 0`) means the previous secret
    /// was rejected by gpg: the host forgets the cached entry before
    /// prompting (Go `Runner.Run` forget-on-reject, `gpg.go:173-175`),
    /// and the newly accepted secret replaces it.
    #[tokio::test]
    async fn pinentry_cache_host_retry_forgets_cached() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let answerer = spawn_pinentry_answerer(svc.clone(), Some("bad-secret"));
        let first = ask_credential_over_socket(&sock, prompt_req("rej-1"), &token)
            .await
            .expect("first request prompts");
        assert_eq!(first, "bad-secret");
        answerer.await.expect("answerer");

        // Retry: must prompt (not replay the rejected cache entry).
        let mut retry_req = prompt_req("rej-2");
        retry_req.retry_count = 1;
        let answerer = spawn_pinentry_answerer(svc.clone(), Some("good-secret"));
        let second = ask_credential_over_socket(&sock, retry_req, &token)
            .await
            .expect("retry request prompts");
        assert_eq!(second, "good-secret", "rejected secret forgotten");
        answerer.await.expect("answerer");

        // Fresh attempt now serves the accepted secret from cache.
        let third = tokio::time::timeout(
            Duration::from_secs(3),
            ask_credential_over_socket(&sock, prompt_req("rej-3"), &token),
        )
        .await
        .expect("accepted secret cached (no hang)")
        .expect("third request served from cache");
        assert_eq!(third, "good-secret");
    }

    /// Zero TTL disables the host cache entirely (Go: cache exists
    /// only when `CacheTimeout > 0`, `gpg.go:81-85`): every request
    /// prompts.
    #[tokio::test]
    async fn pinentry_cache_host_zero_ttl_prompts_every_time() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::ZERO,
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        for (id, secret) in [("zero-1", "secret-one"), ("zero-2", "secret-two")] {
            let answerer = spawn_pinentry_answerer(svc.clone(), Some(secret));
            let got = ask_credential_over_socket(&sock, prompt_req(id), &token)
                .await
                .expect("zero TTL always prompts");
            assert_eq!(got, secret);
            answerer.await.expect("answerer");
        }
    }

    /// Go `status.cacheKey()` precedence (`gpg.go:394-397`):
    /// fingerprint ‖ key_id ‖ holder, first non-empty.
    #[test]
    fn pinentry_cache_key_precedence_rows() {
        let key = |fingerprint: &str, key_id: &str, holder: &str| PinentryKey {
            fingerprint: fingerprint.to_string(),
            key_id: key_id.to_string(),
            holder: holder.to_string(),
            ..Default::default()
        };
        assert_eq!(cache_key(&key("FPR", "KID", "Holder")), "FPR");
        assert_eq!(cache_key(&key("", "KID", "Holder")), "KID");
        assert_eq!(cache_key(&key("", "", "Holder Name")), "Holder Name");
        assert_eq!(cache_key(&key("", "", "")), "");
    }

    /// The relay conveys the STATUS-derived cache key (Go
    /// `status.cacheKey()`), never the `-u`-folded display key:
    /// with no key status lines the conveyed key is empty while the
    /// prompt request still folds `localUser` into `key.key_id`
    /// for display (`gpg.go:198-200`).
    #[cfg(unix)]
    #[tokio::test]
    async fn pinentry_cache_relay_conveys_status_key_not_localuser() {
        const NO_KEY_GPG: &str = r#"#!/bin/sh
pw=""
eval "IFS= read -r pw <&3" || pw=""
printf '[GNUPG:] CARDCTRL 3 SERIAL123\n' >&2
if [ -n "$pw" ]; then
  printf 'signed-output\n'
  exit 0
fi
printf 'gpg: signing failed: Bad PIN\n' >&2
exit 2
"#;
        let root = temp_root("statuskey");
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).expect("bin dir");
        let script = bin.join("gpg");
        std::fs::write(&script, NO_KEY_GPG).expect("fake gpg");
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
                .expect("chmod");
        }
        let path = format!(
            "{}:{}",
            bin.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let runner = Runner::with_prompter(
            Some(recording_prompter(
                vec![Ok("good".to_string())],
                calls.clone(),
            )),
            Duration::ZERO,
        );
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let token = CancellationToken::new();
        runner
            .run(
                &token,
                super::RunOptions {
                    args: vec![
                        "gpg".to_string(),
                        "--detach-sign".to_string(),
                        "--local-user".to_string(),
                        "LOCALKEY999".to_string(),
                    ],
                    env: vec![("PATH".to_string(), path)],
                    dir: root.clone(),
                    stdin: StdinSource::Null,
                    stdout: so,
                    stderr: se,
                },
            )
            .await
            .expect("second attempt succeeds");
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 1, "one prompt");
        assert_eq!(
            calls[0].key.key_id, "LOCALKEY999",
            "-u folds into the DISPLAY key (Go parity)"
        );
        assert_eq!(
            calls[0].cache_key, "",
            "status key empty (CARDCTRL only) => conveyed cache key empty, never the -u value"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Host cache is keyed ONLY on the conveyed status key: a
    /// second request with a different `-u`-folded display key but
    /// the same status key hits; the same display key with a
    /// different status key misses (Go `status.cacheKey()` parity).
    #[tokio::test]
    async fn pinentry_cache_host_keyed_on_conveyed_status_key() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let mut req1 = prompt_req("sk-1");
        req1.cache_key = "STATUSFPR".to_string();
        req1.key.key_id = "LOCALUSER1".to_string();
        req1.key.fingerprint.clear();
        let answerer = spawn_pinentry_answerer(svc.clone(), Some("s1-secret"));
        assert_eq!(
            ask_credential_over_socket(&sock, req1, &token)
                .await
                .expect("first prompts"),
            "s1-secret"
        );
        answerer.await.expect("answerer");

        // Same status key, different folded -u display key: hit.
        let mut req2 = prompt_req("sk-2");
        req2.cache_key = "STATUSFPR".to_string();
        req2.key.key_id = "LOCALUSER2".to_string();
        req2.key.fingerprint.clear();
        let hit = tokio::time::timeout(
            Duration::from_secs(3),
            ask_credential_over_socket(&sock, req2, &token),
        )
        .await
        .expect("same status key hits without prompting")
        .expect("served from cache");
        assert_eq!(hit, "s1-secret");

        // Same display key, different status key: miss, prompts.
        let mut req3 = prompt_req("sk-3");
        req3.cache_key = "OTHERFPR".to_string();
        req3.key.key_id = "LOCALUSER1".to_string();
        req3.key.fingerprint.clear();
        let answerer = spawn_pinentry_answerer(svc.clone(), Some("s2-secret"));
        assert_eq!(
            ask_credential_over_socket(&sock, req3, &token)
                .await
                .expect("different status key prompts"),
            "s2-secret"
        );
        answerer.await.expect("answerer");
    }

    /// Empty conveyed status key => host never caches (Go: cache
    /// key "" is never stored, `set` no-op) even within TTL.
    #[tokio::test]
    async fn pinentry_cache_host_empty_status_key_never_caches() {
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = PinentryIntegration::start(
            Path::new("/bin/crush"),
            Duration::from_secs(60),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        for (id, secret) in [("nokey-1", "secret-a"), ("nokey-2", "secret-b")] {
            let mut req = prompt_req(id);
            req.cache_key.clear();
            let answerer = spawn_pinentry_answerer(svc.clone(), Some(secret));
            let got = ask_credential_over_socket(&sock, req, &token)
                .await
                .expect("empty status key always prompts");
            assert_eq!(got, secret);
            answerer.await.expect("answerer");
        }
    }

    /// `CRUSH_GPG_ARGV0=gpg2` (shim `gpg2` function) makes the relay
    /// resolve/spawn `gpg2`: with only `gpg2` on PATH the probe-run
    /// succeeds; with only `gpg` it fails LookPath like Go
    /// (`gpg.go:110` uses `argv[0]`). Default (var unset) is `gpg`.
    #[cfg(unix)]
    #[tokio::test]
    async fn pinentry_gpg2_argv0_relay_resolves_intended_binary() {
        let root = temp_root("gpg2argv0");
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).expect("bin dir");
        for name in ["gpg", "gpg2"] {
            let script = bin.join(name);
            std::fs::write(&script, FAKE_GPG).expect("fake gpg");
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
                .expect("chmod");
        }
        let only2 = root.join("only2");
        std::fs::create_dir_all(&only2).expect("only2 dir");
        std::fs::rename(bin.join("gpg2"), only2.join("gpg2")).expect("move gpg2");
        let only_gpg = root.join("onlygpg");
        std::fs::create_dir_all(&only_gpg).expect("onlygpg dir");
        std::fs::rename(bin.join("gpg"), only_gpg.join("gpg")).expect("move gpg");
        let log = root.join("fake.log");

        let env_for = |dir: &Path, argv0: Option<&str>| {
            let mut env = vec![
                ("PATH".to_string(), dir.display().to_string()),
                ("FAKE_GPG_MODE".to_string(), "unprotected".to_string()),
                ("FAKE_GPG_LOG".to_string(), log.display().to_string()),
            ];
            if let Some(argv0) = argv0 {
                env.push(("CRUSH_GPG_ARGV0".to_string(), argv0.to_string()));
            }
            env
        };
        let token = CancellationToken::new();
        let sock = Some(PathBuf::from("/nonexistent-pinentry.sock"));

        // gpg2 intent + only gpg2 on PATH: probe succeeds.
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let code = run_pinentry_gpg(
            vec!["--detach-sign".to_string()],
            sock.clone(),
            env_for(&only2, Some("gpg2")),
            StdinSource::Null,
            so,
            se,
            &token,
        )
        .await;
        assert_eq!(code, 0, "gpg2-only PATH resolves gpg2 via argv0 intent");

        // gpg2 intent + only gpg on PATH: LookPath fails => exit 1.
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let code = run_pinentry_gpg(
            vec!["--detach-sign".to_string()],
            sock.clone(),
            env_for(&only_gpg, Some("gpg2")),
            StdinSource::Null,
            so,
            se,
            &token,
        )
        .await;
        assert_eq!(code, 1, "gpg2 intent must not fall back to gpg");

        // Default argv0 (no env intent) + only gpg2: LookPath fails.
        let (so, _) = mem_sink();
        let (se, _) = mem_sink();
        let code = run_pinentry_gpg(
            vec!["--detach-sign".to_string()],
            sock,
            env_for(&only2, None),
            StdinSource::Null,
            so,
            se,
            &token,
        )
        .await;
        assert_eq!(code, 1, "default argv0 is gpg (git-wrapper parity)");
        let _ = std::fs::remove_dir_all(&root);
    }
}
