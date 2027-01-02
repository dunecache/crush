//! Differential **event-stream** parity harness: `GET …/events` against two
//! real servers — the Go server (`crush server`) and the Rust supervisor —
//! compared frame by frame.
//!
//! # Why a second harness
//!
//! `parity_http.rs` compares request/response pairs. An event stream is not
//! a request/response pair: the frames arrive over time, they depend on what
//! *other* requests did, and a client that connects late sees replay frames
//! it did not trigger. Rust-only SSE tests (`sse_inprocess.rs`) show the
//! supervisor is self-consistent; they cannot show it agrees with Go. This
//! file runs both and compares what each actually wrote to the socket.
//!
//! # What is compared
//!
//! * the stream's status and its `content-type`/`cache-control` headers;
//! * the frames each client receives, in order, as JSON — both the envelope
//!   (`type`, `payload.type`) and the payload;
//! * connect-time replay (`replayHostTheme`, `replayClientSessions`) for a
//!   client that attaches after another client reported a session and after
//!   the host set a theme;
//! * live delivery to two concurrently attached clients;
//! * the errors a stream refuses with *before* it opens (missing
//!   `client_id`, malformed `client_id`, unknown workspace);
//! * that dropping one client's socket leaves the workspace serving the
//!   other client;
//! * that `POST /v1/control {"command":"shutdown"}` ends the process while a
//!   client is still attached.
//!
//! # What is normalized, and why it cannot hide a defect
//!
//! Generated workspace and session ids become `<ws1>`/`<s1>` by
//! *correspondence*: the token is bound when the script reads the id out of
//! the response that created it. Timestamp-valued keys become `<time>`.
//! Nothing else: frame types, payload types, payload keys and values, frame
//! counts and frame order are compared verbatim. A missing frame, an extra
//! frame, a reordered pair, or a changed payload is a failure.
//!
//! # Documented divergences
//!
//! **`update_available`.** Go publishes one of these on a workspace stream
//! when its own release check finds a newer version
//! (`app.UpdateAvailableMsg` → `PayloadTypeUpdateAvailable`,
//! `internal/server/events.go:210`). The supervisor has no release check and
//! no such payload type, so a client never sees an update banner from it.
//! The frame is excluded from the frame comparison and *re-asserted*: the
//! supervisor must publish none, and a Go frame, when there is one, must
//! still carry `current_version`/`latest_version`/`is_development` under an
//! `updated` payload. Whether Go emits it at all depends on the reference
//! binary's version (a `0.0.0-<timestamp>` dev build always sees one), which
//! is why the assertion is "the supervisor never does", not "Go always
//! does". If the supervisor grows an update check, the assertion fails and
//! this entry has to go with it.
//!
//! **The bearer token** is a supervisor feature with no Go counterpart
//! (recorded in the ledger, same as the HTTP harness's auth exchange): a Go server
//! configured with `CRUSH_SUPERVISOR_TOKEN` serves the stream
//! unauthenticated, the supervisor answers 401. The
//! `go_and_rust_event_streams_diverge_on_the_bearer_token` test holds that
//! expectation as an assertion, and it fails if either side moves.
//!
//! # Coverage this file does not have
//!
//! A *run*'s frames (`message`, `agent_event`, `tool_progress`, `run_complete`)
//! need a model provider. The fixture points at `https://diff.invalid/v1`, so
//! neither server can produce a completed run and its terminal
//! `run_complete`; producing one would need a stub provider on the Go side
//! that does not exist. The ledger records those frames as **unverified by
//! differential evidence**, covered instead by the Rust-only SSE tests and
//! Go's own tests. Pretending otherwise (for example by comparing only the
//! frames both sides happen to emit before an error) would be exactly the
//! kind of claim this harness exists to prevent.

use serde_json::{Map, Value, json};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

// --- implementation selection -------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Implementation {
    Go,
    Rust,
}

impl Implementation {
    fn label(self) -> &'static str {
        match self {
            Implementation::Go => "go",
            Implementation::Rust => "rust",
        }
    }
}

const GO_BIN_ENV: &str = "CRUSH_SUPERVISOR_GO_BIN";
const REQUIRE_ENV: &str = "CRUSH_DIFF_REQUIRE";

/// Three valid UUIDs, because Go validates `client_id` as one.
const CLIENT_A: &str = "11111111-1111-4111-8111-111111111111";
const CLIENT_B: &str = "22222222-2222-4222-8222-222222222222";
const CLIENT_C: &str = "33333333-3333-4333-8333-333333333333";
const UNKNOWN_ID: &str = "99999999-9999-4999-8999-999999999999";

static RUN_COUNTER: AtomicU64 = AtomicU64::new(0);

fn go_binary() -> PathBuf {
    match std::env::var(GO_BIN_ENV) {
        Ok(value) if !value.trim().is_empty() => PathBuf::from(value),
        _ => panic!(
            "{GO_BIN_ENV} is unset: build it with `go build -o /tmp/crush-go .` and point \
             {GO_BIN_ENV} at the result"
        ),
    }
}

fn differential_enabled() -> bool {
    if std::env::var_os(GO_BIN_ENV).is_some_and(|v| !v.is_empty()) {
        return true;
    }
    assert!(
        std::env::var(REQUIRE_ENV).is_err(),
        "{REQUIRE_ENV} is set but {GO_BIN_ENV} is not: the differential suite \
         would silently skip, which is the failure mode this variable exists to prevent"
    );
    eprintln!(
        "skipping the Go/Rust SSE differential suite: {GO_BIN_ENV} is unset \
         (CI sets it; see the `supervisor` workflow)"
    );
    false
}

fn supervisor_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_crush-supervisor"))
}

fn select(cmd: &mut Command, implementation: Implementation) {
    cmd.env("CRUSH_SUPERVISOR", implementation.label());
    if implementation == Implementation::Rust {
        cmd.env("CRUSH_SUPERVISOR_BIN", supervisor_binary());
    }
}

fn scratch_root(label: &str) -> PathBuf {
    let n = RUN_COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "crush-sse-diff-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create scratch root");
    root
}

// --- fixture -------------------------------------------------------------

/// The same provider fixture the HTTP harness uses: with default providers
/// disabled, one configured provider is what lets either server start.
const PROVIDER_FIXTURE: &str = r#"{
  "providers": {
    "diff": {
      "name": "Diff Provider",
      "id": "diff",
      "type": "completions",
      "base_url": "https://diff.invalid/v1",
      "api_key": "diff-key",
      "models": [
        {
          "id": "diff-model",
          "name": "Diff Model",
          "context_window": 8000,
          "default_max_tokens": 1024,
          "pricing": { "input": 0, "output": 0 }
        }
      ]
    }
  },
  "models": {
    "large": { "provider": "diff", "model": "diff-model" },
    "small": { "provider": "diff", "model": "diff-model" }
  },
  "options": {
    "disable_default_providers": true,
    "disable_provider_auto_update": true,
    "disable_metrics": true
  }
}"#;

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn build(root: &Path) -> Fixture {
        let _ = std::fs::remove_dir_all(root);
        let fixture = Fixture {
            root: root.to_path_buf(),
        };
        for sub in [
            "home",
            "xdg-config",
            "xdg-data",
            "global-cfg",
            "global-data",
            "data",
        ] {
            std::fs::create_dir_all(fixture.root.join(sub)).expect("create isolation dir");
        }
        std::fs::write(
            fixture.root.join("global-cfg").join("crush.json"),
            PROVIDER_FIXTURE,
        )
        .expect("write the shared provider fixture");
        let project = fixture.project();
        std::fs::create_dir_all(&project).expect("create project dir");
        std::fs::write(project.join("README.md"), "# sse diff fixture\n").expect("write README");
        fixture.git(&["init", "-q", "-b", "main"]);
        fixture.git(&["add", "."]);
        fixture.git(&[
            "-c",
            "user.name=Diff Fixture",
            "-c",
            "user.email=diff@example.com",
            "commit",
            "-q",
            "-m",
            "fixture",
        ]);
        fixture
    }

    fn project(&self) -> PathBuf {
        self.root.join("project")
    }

    fn data_dir(&self) -> PathBuf {
        self.root.join("data")
    }

    fn git(&self, args: &[&str]) {
        let status = Command::new("git")
            .current_dir(self.project())
            .args(args)
            .env("GIT_AUTHOR_DATE", "2020-01-01T00:00:00 +0000")
            .env("GIT_COMMITTER_DATE", "2020-01-01T00:00:00 +0000")
            .env("GIT_AUTHOR_NAME", "Diff Fixture")
            .env("GIT_AUTHOR_EMAIL", "diff@example.com")
            .env("GIT_COMMITTER_NAME", "Diff Fixture")
            .env("GIT_COMMITTER_EMAIL", "diff@example.com")
            .env("HOME", self.root.join("home"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("run git for the fixture");
        assert!(
            status.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
    }
}

/// Points the process at the fixture and away from the machine's own config,
/// providers and data — the same isolation the HTTP harness applies.
fn isolate(cmd: &mut Command, fixture: &Fixture) {
    let root = &fixture.root;
    cmd.env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("xdg-data"))
        .env("CRUSH_GLOBAL_CONFIG", root.join("global-cfg"))
        .env("CRUSH_GLOBAL_DATA", root.join("global-data"))
        .env("CRUSH_SPAWNED_SERVER", "1")
        .env("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1")
        .env_remove("CRUSH_DATA_DIR")
        .env_remove("CRUSH_SUPERVISOR")
        .env_remove("CRUSH_SUPERVISOR_BIN")
        .env_remove("CRUSH_SUPERVISOR_CONFIG_FILE")
        .env_remove("CRUSH_SUPERVISOR_TOKEN")
        .env_remove("CRUSH_SUPERVISOR_TOKEN_FILE")
        .env_remove("CRUSH_ALLOW_UNAUTHENTICATED_TCP")
        .env_remove("CRUSH_SKILLS_DIR")
        .env_remove("CRUSH_AGENTS_DIR")
        .env_remove("CATWALK_URL")
        .env_remove("HYPER_URL")
        .env_remove("TERM_PROGRAM");
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
}

// --- http ----------------------------------------------------------------

#[derive(Debug, Clone)]
struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).trim().to_string()
    }
}

fn request(
    addr: SocketAddr,
    method: &str,
    target: &str,
    body: Option<&str>,
    headers: &[(&str, &str)],
) -> Result<HttpResponse, String> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("read timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("write timeout: {e}"))?;

    let bytes = body.unwrap_or("").as_bytes().to_vec();
    let mut head = format!("{method} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if body.is_some() {
        head.push_str("Content-Type: application/json\r\n");
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", bytes.len()));

    stream
        .write_all(head.as_bytes())
        .map_err(|e| format!("write head: {e}"))?;
    if body.is_some() {
        stream
            .write_all(&bytes)
            .map_err(|e| format!("write body: {e}"))?;
    }
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    parse_response(&raw)
}

/// Reads only the response head, for a request whose body is an open stream
/// that never ends on its own (an authorized SSE connect).
fn request_status(addr: SocketAddr, target: &str, headers: &[(&str, &str)]) -> Result<u16, String> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| format!("read timeout: {e}"))?;
    let mut head = format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    stream
        .write_all(head.as_bytes())
        .map_err(|e| format!("write head: {e}"))?;
    let mut raw = Vec::new();
    let mut chunk = [0u8; 512];
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if raw.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "no response head within the deadline: {:?}",
                String::from_utf8_lossy(&raw)
            ));
        }
        match stream.read(&mut chunk) {
            Ok(0) => return Err("connection closed before a response head".to_string()),
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                return Err("timed out waiting for a response head".to_string());
            }
            Err(e) => return Err(format!("read response head: {e}")),
        }
    }
    parse_response(&raw).map(|response| response.status)
}

fn parse_response(raw: &[u8]) -> Result<HttpResponse, String> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| format!("malformed response: {:?}", String::from_utf8_lossy(raw)))?;
    let head = String::from_utf8_lossy(&raw[..split]).to_string();
    let mut body = raw[split + 4..].to_vec();

    let mut lines = head.split("\r\n");
    let status_line = lines.next().ok_or("empty response")?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("malformed status line {status_line:?}"))?
        .parse()
        .map_err(|_| format!("malformed status line {status_line:?}"))?;

    let mut headers = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
        }
    }

    let chunked = headers
        .iter()
        .any(|(k, v)| k == "transfer-encoding" && v.to_ascii_lowercase().contains("chunked"));
    // A head-only read (`request_status`) may have no body yet, and an
    // empty body is not the same thing as a malformed chunked one.
    if chunked && !body.is_empty() {
        body = dechunk(&body)?;
    }

    Ok(HttpResponse { status, body })
}

fn dechunk(mut body: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let Some(end) = body.windows(2).position(|w| w == b"\r\n") else {
            return Err("truncated chunk header".to_string());
        };
        let header = String::from_utf8_lossy(&body[..end]).to_string();
        let size = usize::from_str_radix(header.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| format!("malformed chunk size {header:?}"))?;
        body = &body[end + 2..];
        if size == 0 {
            return Ok(out);
        }
        if body.len() < size + 2 {
            return Err("truncated chunk body".to_string());
        }
        out.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
}

// --- server --------------------------------------------------------------

struct Server {
    child: Child,
    addr: SocketAddr,
    log_dir: PathBuf,
    implementation: Implementation,
    token: Option<String>,
}

impl Server {
    fn start(implementation: Implementation, fixture: &Fixture, extra_env: &[(&str, &str)]) -> Server {
        let addr = free_addr();
        let log_dir = fixture
            .root
            .join(format!("logs-{}", implementation.label()));
        std::fs::create_dir_all(&log_dir).expect("create log dir");
        let stdout = std::fs::File::create(log_dir.join("stdout.log")).expect("create stdout log");
        let stderr = std::fs::File::create(log_dir.join("stderr.log")).expect("create stderr log");

        let mut cmd = Command::new(go_binary());
        cmd.arg("server")
            .arg("--host")
            .arg(format!("tcp://{addr}"))
            .arg("--data-dir")
            .arg(fixture.data_dir());
        isolate(&mut cmd, fixture);
        select(&mut cmd, implementation);
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        cmd.arg("--debug")
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr));

        let token = extra_env
            .iter()
            .find(|(key, _)| *key == "CRUSH_SUPERVISOR_TOKEN")
            .map(|(_, value)| (*value).to_string());
        let child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {} server: {e}", implementation.label()));
        let mut server = Server {
            child,
            addr,
            log_dir,
            implementation,
            token,
        };
        server.wait_ready();
        server
    }

    fn wait_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            if let Some(status) = self
                .child
                .try_wait()
                .unwrap_or(None)
                .map(|status| status.to_string())
            {
                panic!(
                    "{} server exited before becoming ready ({status})\n--- logs ---\n{}",
                    self.implementation.label(),
                    self.logs()
                );
            }
            let auth;
            let headers: &[(&str, &str)] = match self.token.as_deref() {
                Some(token) => {
                    auth = format!("Bearer {token}");
                    &[("Authorization", auth.as_str())]
                }
                None => &[],
            };
            match request(self.addr, "GET", "/v1/health", None, headers) {
                Ok(response) if response.status == 200 => return,
                Ok(response) => panic!(
                    "{} health answered {} before ready\n{}",
                    self.implementation.label(),
                    response.status,
                    self.logs()
                ),
                Err(_) => {
                    assert!(
                        Instant::now() < deadline,
                        "{} server never became ready on {}\n--- logs ---\n{}",
                        self.implementation.label(),
                        self.addr,
                        self.logs()
                    );
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }

    fn logs(&self) -> String {
        let stderr = std::fs::read_to_string(self.log_dir.join("stderr.log")).unwrap_or_default();
        let stdout = std::fs::read_to_string(self.log_dir.join("stdout.log")).unwrap_or_default();
        format!("{stdout}\n{stderr}")
    }

    /// Issues one request with the server's bearer token, if it has one.
    fn call(
        &self,
        method: &str,
        target: &str,
        body: Option<Value>,
    ) -> Result<HttpResponse, String> {
        let encoded = body
            .as_ref()
            .map(|b| serde_json::to_string(b).expect("encode body"));
        let auth;
        let headers: &[(&str, &str)] = match self.token.as_deref() {
            Some(token) => {
                auth = format!("Bearer {token}");
                &[("Authorization", auth.as_str())]
            }
            None => &[],
        };
        request(self.addr, method, target, encoded.as_deref(), headers)
    }

    fn control(&self, command: &str) -> Result<HttpResponse, String> {
        self.call("POST", "/v1/control", Some(json!({ "command": command })))
    }

    /// Waits for the process to exit on its own.
    fn wait_exit(&mut self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return true,
                Ok(None) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(_) => return false,
            }
        }
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

// --- event stream --------------------------------------------------------

/// One `data:` frame, as written.
type Frame = Value;

/// An attached event-stream client. Reads incrementally, decodes chunked
/// transfer framing, and returns whole frames only — a frame split across
/// TCP reads is never compared half-parsed.
struct SseClient {
    stream: TcpStream,
    chunked: bool,
    /// Undecoded body bytes still inside the current chunk.
    remaining: usize,
    /// Decoded body text not yet terminated by `\n\n`.
    pending: String,
    status: u16,
    headers: Vec<(String, String)>,
}

impl SseClient {
    fn open(addr: SocketAddr, target: &str) -> Result<SseClient, String> {
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
            .map_err(|e| format!("connect {addr}: {e}"))?;
        stream
            .set_read_timeout(Some(Duration::from_millis(250)))
            .map_err(|e| format!("read timeout: {e}"))?;
        let head = format!(
            "GET {target} HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n"
        );
        stream
            .write_all(head.as_bytes())
            .map_err(|e| format!("write head: {e}"))?;

        let mut raw = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "no SSE response head within the deadline: {:?}",
                String::from_utf8_lossy(&raw)
            );
            let mut chunk = [0u8; 1024];
            match stream.read(&mut chunk) {
                Ok(0) => return Err("connection closed before the SSE head".to_string()),
                Ok(n) => raw.extend_from_slice(&chunk[..n]),
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(e) => return Err(format!("read SSE head: {e}")),
            }
        }
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or("no SSE head")?;
        let head_text = String::from_utf8_lossy(&raw[..split]).to_string();
        let mut lines = head_text.split("\r\n");
        let status_line = lines.next().unwrap_or_default();
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .ok_or_else(|| format!("malformed status line {status_line:?}"))?
            .parse()
            .map_err(|_| format!("malformed status line {status_line:?}"))?;
        let mut headers = Vec::new();
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
            }
        }
        let chunked = headers
            .iter()
            .any(|(k, v)| k == "transfer-encoding" && v.contains("chunked"));
        let mut client = SseClient {
            stream,
            chunked,
            remaining: 0,
            pending: String::new(),
            status,
            headers,
        };
        client.feed(&raw[split + 4..]);
        Ok(client)
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Decodes newly read body bytes into `pending`, following the chunked
    /// framing when the response uses it.
    fn feed(&mut self, mut bytes: &[u8]) {
        if !self.chunked {
            self.pending.push_str(&String::from_utf8_lossy(bytes));
            return;
        }
        while !bytes.is_empty() {
            if self.remaining == 0 {
                // A chunk header: hex size, optional extensions, CRLF.
                let Some(end) = bytes.windows(2).position(|w| w == b"\r\n") else {
                    return;
                };
                let header = String::from_utf8_lossy(&bytes[..end]).to_string();
                let size = usize::from_str_radix(header.split(';').next().unwrap_or("").trim(), 16)
                    .unwrap_or(0);
                bytes = &bytes[end + 2..];
                self.remaining = size;
                if size == 0 {
                    return;
                }
                continue;
            }
            let take = bytes.len().min(self.remaining);
            self.pending
                .push_str(&String::from_utf8_lossy(&bytes[..take]));
            self.remaining -= take;
            bytes = &bytes[take..];
            if self.remaining == 0 {
                // The CRLF that terminates a chunk body.
                if bytes.len() >= 2 {
                    bytes = &bytes[2..];
                } else {
                    bytes = &[];
                }
            }
        }
    }

    /// Collects whole frames until `window` elapses with nothing new.
    fn frames(&mut self, window: Duration) -> Vec<Frame> {
        let deadline = Instant::now() + window;
        let mut out = Vec::new();
        loop {
            self.drain_frames(&mut out);
            if Instant::now() >= deadline {
                return out;
            }
            let mut chunk = [0u8; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => return out,
                Ok(n) => self.feed(&chunk[..n]),
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => return out,
            }
        }
    }

    fn drain_frames(&mut self, out: &mut Vec<Frame>) {
        while let Some(end) = self.pending.find("\n\n") {
            let block: String = self.pending[..end].to_string();
            self.pending = self.pending[end + 2..].to_string();
            let mut data = String::new();
            for line in block.lines() {
                if let Some(rest) = line.strip_prefix("data:") {
                    if !data.is_empty() {
                        data.push('\n');
                    }
                    data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
                }
            }
            if data.is_empty() {
                continue;
            }
            match serde_json::from_str::<Value>(&data) {
                Ok(value) => out.push(value),
                Err(e) => panic!("SSE frame is not JSON ({e}): {data:?}"),
            }
        }
    }
}

// --- normalization -------------------------------------------------------

struct Normalizer {
    subs: Vec<(String, String)>,
}

impl Normalizer {
    fn new() -> Normalizer {
        Normalizer { subs: Vec::new() }
    }

    fn bind(&mut self, raw: &str, token: &str) {
        if !raw.is_empty() {
            self.subs.push((raw.to_string(), token.to_string()));
        }
    }

    fn text(&self, input: &str) -> String {
        let mut out = input.to_string();
        for (raw, token) in &self.subs {
            out = out.replace(raw, token);
        }
        out
    }

    fn json(&self, value: &Value) -> Value {
        match value {
            Value::String(s) => Value::String(self.text(s)),
            Value::Array(items) => Value::Array(items.iter().map(|v| self.json(v)).collect()),
            Value::Object(map) => {
                let mut out = Map::new();
                for (key, item) in map {
                    out.insert(key.clone(), self.field(key, item));
                }
                Value::Object(out)
            }
            other => other.clone(),
        }
    }

    fn field(&self, key: &str, value: &Value) -> Value {
        match key {
            "created_at" | "updated_at" | "expires_at" | "accessed_at" | "time" | "timestamp" => {
                match value {
                    Value::Number(_) | Value::String(_) => json!("<time>"),
                    other => self.json(other),
                }
            }
            _ => self.json(value),
        }
    }
}

/// The update check's frame type. Not part of the event stream's delivery
/// contract; see the module docs for why it is excluded and how it is
/// re-asserted.
const UPDATE_AVAILABLE: &str = "update_available";

fn is_update_frame(frame: &Value) -> bool {
    frame.get("type").and_then(Value::as_str) == Some(UPDATE_AVAILABLE)
}

/// Normalizes a stream's frames and separates the update-check frames out.
fn normalize_stream(norm: &Normalizer, frames: Vec<Frame>) -> (Vec<Frame>, Vec<Frame>) {
    let mut kept = Vec::new();
    let mut updates = Vec::new();
    for frame in frames {
        let frame = norm.json(&frame);
        if is_update_frame(&frame) {
            updates.push(frame);
        } else {
            kept.push(frame);
        }
    }
    (kept, updates)
}

// --- the script ----------------------------------------------------------

/// Everything one run observed, in the order it observed it.
#[derive(Debug, Clone, Default, PartialEq)]
struct Record {
    create_status: u16,
    stream_status: u16,
    stream_content_type: String,
    stream_cache_control: String,
    initial: Vec<Frame>,
    session_create_status: u16,
    session_report_status: u16,
    session_frame: Vec<Frame>,
    replay: Vec<Frame>,
    concurrent_a: Vec<Frame>,
    concurrent_b: Vec<Frame>,
    theme_status: u16,
    theme_a: Vec<Frame>,
    theme_b: Vec<Frame>,
    late: Vec<Frame>,
    theme_delete_status: u16,
    delete_a: Vec<Frame>,
    delete_b: Vec<Frame>,
    config_set_status: u16,
    config_frames: Vec<Frame>,
    config_b: Vec<Frame>,
    health_after_disconnect: u16,
    after_disconnect_b: Vec<Frame>,
    missing_client_id: (u16, String),
    bad_client_id: (u16, String),
    unknown_workspace: (u16, String),
    shutdown_status: u16,
    shutdown_exited: bool,
    /// `update_available` frames, set aside from every stream's window and
    /// asserted on their own (see the module docs).
    update_frames: Vec<Frame>,
}

fn id_of(value: &HttpResponse) -> String {
    value
        .json()
        .and_then(|v| v.get("id").and_then(|id| id.as_str()).map(str::to_string))
        .unwrap_or_default()
}

fn events_target(workspace: &str, client: &str) -> String {
    format!("/v1/workspaces/{workspace}/events?client_id={client}")
}

fn run_script(implementation: Implementation, root: &Path) -> Record {
    let fixture = Fixture::build(root);
    let project = fixture.project().display().to_string();
    let mut server = Server::start(implementation, &fixture, &[]);
    let mut norm = Normalizer::new();
    let mut record = Record::default();

    // --- workspace ------------------------------------------------------
    let created = server
        .call(
            "POST",
            "/v1/workspaces",
            Some(json!({ "path": project, "client_id": CLIENT_A })),
        )
        .unwrap_or_else(|e| panic!("[{}] create workspace: {e}\n{}", implementation.label(), server.logs()));
    record.create_status = created.status;
    let workspace = id_of(&created);
    assert!(
        !workspace.is_empty(),
        "[{}] workspace create returned no id: {}",
        implementation.label(),
        created.text()
    );
    norm.bind(&workspace, "<ws1>");

    // The session is created before a stream is attached, so the
    // `session` creation event does not sit in the frames compared below:
    // this script is about the event stream's delivery and replay, and a
    // frame neither side can replay is noise in a replay comparison.
    let session = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/sessions"),
            Some(json!({ "title": "sse diff session" })),
        )
        .expect("create session");
    record.session_create_status = session.status;
    let session_id = id_of(&session);
    assert!(
        !session_id.is_empty(),
        "[{}] session create returned no id: {}",
        implementation.label(),
        session.text()
    );
    norm.bind(&session_id, "<s1>");

    // --- a quiet stream: nothing to replay yet ---------------------------
    let mut client_a = SseClient::open(server.addr, &events_target(&workspace, CLIENT_A))
        .unwrap_or_else(|e| panic!("[{}] open client A: {e}\n{}", implementation.label(), server.logs()));
    record.stream_status = client_a.status;
    record.stream_content_type = client_a.header("content-type").unwrap_or("").to_string();
    record.stream_cache_control = client_a.header("cache-control").unwrap_or("").to_string();
    record.initial = client_a.frames(Duration::from_millis(300));

    // --- A reports a session: the live frame, then a new client's replay --
    let report = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/current-session?client_id={CLIENT_A}"),
            Some(json!({ "session_id": session_id })),
        )
        .expect("report current session");
    record.session_report_status = report.status;
    record.session_frame = client_a.frames(Duration::from_millis(400));

    // A client that attaches now must be told which session A views.
    let mut client_b = SseClient::open(server.addr, &events_target(&workspace, CLIENT_B))
        .unwrap_or_else(|e| panic!("[{}] open client B: {e}\n{}", implementation.label(), server.logs()));
    record.replay = client_b.frames(Duration::from_millis(300));

    // --- a host theme: live on both streams, then replayed to a late one --
    let themed = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/theme"),
            Some(json!({ "theme": { "base": "charmtone-panther" } })),
        )
        .expect("set theme");
    record.theme_status = themed.status;
    record.theme_a = client_a.frames(Duration::from_millis(500));
    record.theme_b = client_b.frames(Duration::from_millis(400));

    // Attaching now replays the theme and the one reported session, in
    // Go's order: theme first (`replayHostTheme`), sessions after
    // (`replayClientSessions`). One reported session keeps the replay
    // order defined on both sides — Go iterates a map, so two entries
    // would have no order to compare.
    let mut client_c = SseClient::open(server.addr, &events_target(&workspace, CLIENT_C))
        .unwrap_or_else(|e| panic!("[{}] open client C: {e}\n{}", implementation.label(), server.logs()));
    record.late = client_c.frames(Duration::from_millis(400));

    // B reports its own session: every attached client sees it.
    let report_b = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/current-session?client_id={CLIENT_B}"),
            Some(json!({ "session_id": session_id })),
        )
        .expect("report current session for B");
    assert_eq!(report_b.status, 200, "[{}] B report: {}", implementation.label(), report_b.text());
    record.concurrent_a = client_a.frames(Duration::from_millis(400));
    record.concurrent_b = client_b.frames(Duration::from_millis(400));

    let cleared = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/theme"),
            Some(json!({ "theme": Value::Null })),
        )
        .expect("clear theme");
    record.theme_delete_status = cleared.status;
    record.delete_a = client_a.frames(Duration::from_millis(500));
    record.delete_b = client_b.frames(Duration::from_millis(400));

    // --- a config change: the workspace announces it ---------------------
    let config_set = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/config/set"),
            Some(json!({ "scope": 1, "key": "options.retry_initial_delay", "value": 5 })),
        )
        .expect("config set");
    record.config_set_status = config_set.status;
    record.config_frames = client_a.frames(Duration::from_millis(500));
    record.config_b = client_b.frames(Duration::from_millis(400));

    // --- one client disappears: the workspace keeps serving --------------
    drop(client_a);
    record.health_after_disconnect = server
        .call("GET", "/v1/health", None)
        .expect("health after disconnect")
        .status;
    let after = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/theme"),
            Some(json!({ "theme": { "base": "charmtone-panther" } })),
        )
        .expect("theme after disconnect");
    assert_eq!(after.status, 200, "[{}] theme after disconnect", implementation.label());
    record.after_disconnect_b = client_b.frames(Duration::from_millis(500));

    // --- refusals, before any stream opens -------------------------------
    let refused = server
        .call(
            "GET",
            &format!("/v1/workspaces/{workspace}/events"),
            None,
        )
        .expect("events without client_id");
    record.missing_client_id = (refused.status, refused.text());

    let malformed = server
        .call(
            "GET",
            &format!("/v1/workspaces/{workspace}/events?client_id=nope"),
            None,
        )
        .expect("events with a malformed client_id");
    record.bad_client_id = (malformed.status, malformed.text());

    let unknown = server
        .call("GET", &events_target(UNKNOWN_ID, CLIENT_A), None)
        .expect("events for an unknown workspace");
    record.unknown_workspace = (unknown.status, unknown.text());

    // --- shutdown with a client still attached ---------------------------
    let shutdown = server.control("shutdown").expect("control shutdown");
    record.shutdown_status = shutdown.status;
    // A client is still attached: the server has to end the stream and the
    // process, not wait for the stream to end.
    record.shutdown_exited = server.wait_exit(Duration::from_secs(20));
    drop(client_b);
    drop(client_c);
    drop(server);

    // Normalize the frames last: the ids they carry are only known now.
    // `update_available` frames are set aside here, from every window, and
    // asserted separately in `compare`.
    macro_rules! normalize {
        ($field:ident) => {{
            let (kept, updates) = normalize_stream(&norm, std::mem::take(&mut record.$field));
            record.$field = kept;
            record.update_frames.extend(updates);
        }};
    }
    normalize!(initial);
    normalize!(session_frame);
    normalize!(replay);
    normalize!(concurrent_a);
    normalize!(concurrent_b);
    normalize!(theme_a);
    normalize!(theme_b);
    normalize!(late);
    normalize!(delete_a);
    normalize!(delete_b);
    normalize!(config_frames);
    normalize!(config_b);
    normalize!(after_disconnect_b);
    record
}

/// The bearer token is a supervisor feature with no Go counterpart: Go
/// ignores it and opens the stream, the supervisor answers 401. Recorded in
/// the ledger, exactly like the HTTP harness's auth exchanges; this
/// assertion is the pin, and it fails if either side changes.
fn run_auth_case(implementation: Implementation, root: &Path) -> u16 {
    let fixture = Fixture::build(root);
    let project = fixture.project().display().to_string();
    let server = Server::start(
        implementation,
        &fixture,
        &[("CRUSH_SUPERVISOR_TOKEN", "diff-token")],
    );
    let created = server
        .call(
            "POST",
            "/v1/workspaces",
            Some(json!({ "path": project, "client_id": CLIENT_A })),
        )
        .expect("create workspace");
    let workspace = id_of(&created);
    assert!(!workspace.is_empty(), "[{}] workspace id", implementation.label());
    // No Authorization header on purpose.
    request_status(server.addr, &events_target(&workspace, CLIENT_B), &[])
        .unwrap_or_else(|e| panic!("[{}] unauthenticated stream: {e}", implementation.label()))
}

// --- comparison ----------------------------------------------------------

fn compare(go: &Record, rust: &Record) -> Result<(), String> {
    let mut problems: Vec<String> = Vec::new();
    macro_rules! same {
        ($field:ident) => {
            if go.$field != rust.$field {
                problems.push(format!(
                    "{}: go = {:?} | rust = {:?}",
                    stringify!($field),
                    go.$field,
                    rust.$field
                ));
            }
        };
    }
    same!(create_status);
    same!(stream_status);
    same!(stream_content_type);
    same!(stream_cache_control);
    same!(initial);
    same!(session_create_status);
    same!(session_report_status);
    same!(session_frame);
    same!(replay);
    same!(concurrent_a);
    same!(concurrent_b);
    same!(theme_status);
    same!(theme_a);
    same!(theme_b);
    same!(late);
    same!(theme_delete_status);
    same!(delete_a);
    same!(delete_b);
    same!(config_set_status);
    same!(config_frames);
    same!(config_b);
    same!(health_after_disconnect);
    same!(after_disconnect_b);
    same!(missing_client_id);
    same!(bad_client_id);
    same!(unknown_workspace);
    same!(shutdown_status);
    same!(shutdown_exited);

    // The pinned `update_available` divergence: the supervisor must publish
    // none (it has no release check), and a Go frame, when the reference
    // build decides to send one, must still have its documented shape.
    if !rust.update_frames.is_empty() {
        problems.push(format!(
            "the supervisor now publishes `{UPDATE_AVAILABLE}` ({} frame(s): {:?}); \
             that is the documented gap — remove the exclusion and update the ledger",
            rust.update_frames.len(),
            rust.update_frames
        ));
    }
    for frame in &go.update_frames {
        let inner = &frame["payload"]["payload"];
        let shaped = frame["payload"]["type"] == json!("updated")
            && inner.get("current_version").is_some()
            && inner.get("latest_version").is_some()
            && inner.get("is_development").is_some();
        if !shaped {
            problems.push(format!(
                "go `{UPDATE_AVAILABLE}` frame has an unexpected shape: {frame}"
            ));
        }
    }

    if problems.is_empty() {
        Ok(())
    } else {
        let mut block = String::from("Go/Rust SSE differential found divergences:\n");
        for problem in problems {
            block.push_str(&format!("  {problem}\n"));
        }
        Err(block)
    }
}

#[test]
fn go_and_rust_event_streams_deliver_the_same_frames() {
    if !differential_enabled() {
        return;
    }
    let go_root = scratch_root("go");
    let rust_root = scratch_root("rust");
    let go = run_script(Implementation::Go, &go_root);
    let rust = run_script(Implementation::Rust, &rust_root);
    if let Err(problems) = compare(&go, &rust) {
        panic!("{problems}\n--- go record ---\n{go:#?}\n--- rust record ---\n{rust:#?}");
    }
}

#[test]
fn go_and_rust_event_streams_diverge_on_the_bearer_token() {
    if !differential_enabled() {
        return;
    }
    let go = run_auth_case(Implementation::Go, &scratch_root("go-auth"));
    let rust = run_auth_case(Implementation::Rust, &scratch_root("rust-auth"));
    // Documented: the token is a supervisor feature. Go serves an
    // unauthenticated stream; the supervisor refuses it. If either side
    // moves, this assertion and the ledger entry have to change together.
    assert_eq!(
        (go, rust),
        (200, 401),
        "the documented bearer-token divergence on the event stream no longer holds \
         (go = {go}, rust = {rust}); update `SSE_DIVERGENCES`-style expectations and the ledger"
    );
}
