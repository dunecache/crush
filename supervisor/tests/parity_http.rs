//! Differential HTTP parity harness: executes the *same request script*
//! against two real servers — the Go server (`crush server`) and the Rust
//! supervisor (`crush-supervisor`) — and compares what comes back.
//!
//! # What this is for
//!
//! Until this file existed, parity between the implementations was
//! established three ways: Rust wire tests (the Rust server observed
//! alone), shared golden fixtures (pure functions compared across
//! languages), and source review. None of them executed the Go server.
//! This harness does: both servers start from an identical fixture tree
//! and receive an identical sequence of requests, and the recorded
//! exchanges are compared field by field — status, behaviorally
//! significant headers, parsed JSON, and the state visible to later
//! requests in the same script.
//!
//! # Selection
//!
//! The implementation under test comes from the same switch production
//! uses: `CRUSH_SUPERVISOR=go|rust`. Both runs launch the *same* command
//! line — `crush server --host … --data-dir …` — and only the mode
//! changes; in `rust` mode the launcher replaces itself with the
//! supervised implementation (`CRUSH_SUPERVISOR_BIN` points at
//! `CARGO_BIN_EXE_crush-supervisor`), so the process the harness talks to
//! is the Rust supervisor reached exactly the way a user reaches it. The
//! executable is the Go `crush` binary from `CRUSH_SUPERVISOR_GO_BIN`.
//!
//! # Why one path, run twice
//!
//! Both runs use the *same absolute fixture path*, sequentially, wiping
//! the tree between them. Several wire values are derived from that path
//! — per-workspace data directories, session directories, git worktree
//! paths — and they must be compared, not masked, or the harness would
//! stop checking exactly the behavior that path handling is about.
//! Running sequentially also means the two servers cannot interfere
//! through a shared database, socket, or config file.
//!
//! # What is normalized, and why it cannot hide a defect
//!
//! * Generated UUIDs become `<ws1>`, `<session1>`, … by *correspondence*:
//!   the token is attached when the script reads the id out of the create
//!   response, so the same resource is the same token on both sides and a
//!   wrong id still fails the comparison.
//! * Timestamps become `<time>`: they are wall-clock values that cannot
//!   agree between two runs minutes apart. Only the values of timestamp
//!   keys are substituted; their presence and type are still compared.
//! # The provider fixture
//!
//! Both servers start with default providers disabled, because the harness
//! compares configuration through the API and a 42-provider catalog would
//! dwarf everything else — but a server with defaults disabled and none
//! configured refuses to start. The fixture therefore writes one custom
//! provider and the model selection that points at it into
//! `CRUSH_GLOBAL_CONFIG`, the same file for both runs, so what the servers
//! load is identical input rather than two snapshots being compared.
//!
//! * Build identity (`version`, `commit`, `build_id`, `go_version`) becomes
//!   `<identity>`: these name the binary, and a Go build and a Rust build
//!   are supposed to differ there. `/v1/version` is still compared for its
//!   key set, `platform`, and the documented `supervisor` divergence.
//!
//! Nothing else is normalized: counts, ordering, empty vs missing, error
//! text, nulls, booleans and configuration values are compared verbatim.
//!
//! # Lifecycle
//!
//! Four things are checked around the comparison: the server becomes ready
//! within a deadline (polled, never slept for), an invalid `--host` ends
//! the process instead of leaving half a server, an idle server honours
//! `POST /v1/control shutdown` and exits, and every run leaves no process
//! behind — including the runs that fail.
//!
//! # Documented divergences
//!
//! A divergence is a `Mask`: a JSON pointer that is excluded from the
//! comparison *and* re-asserted afterwards. A mask whose pointers have
//! stopped differing fails the test, so masks cannot rot into silent
//! exclusions; each one names the ledger entry it belongs to.

use serde_json::{Map, Value, json};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

// --- implementation selection -------------------------------------------

/// Which server implementation a run exercises.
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

/// Path to the Go `crush` executable. Unset means "skip the differential
/// suite" — CI sets `CRUSH_DIFF_REQUIRE=1` alongside it so a missing
/// binary is a hard failure there instead of a silent skip.
const GO_BIN_ENV: &str = "CRUSH_SUPERVISOR_GO_BIN";
const REQUIRE_ENV: &str = "CRUSH_DIFF_REQUIRE";

fn go_binary() -> PathBuf {
    match std::env::var(GO_BIN_ENV) {
        Ok(value) if !value.trim().is_empty() => PathBuf::from(value),
        _ => panic!(
            "{GO_BIN_ENV} is unset: build it with `go build -o /tmp/crush-go .` and point \
             {GO_BIN_ENV} at the result"
        ),
    }
}

/// Returns false when the differential suite should skip: the Go binary
/// is not configured and this is not a required run.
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
        "skipping the Go/Rust HTTP differential suite: {GO_BIN_ENV} is unset \
         (CI sets it; see the `supervisor` workflow)"
    );
    false
}

/// The executable both runs launch: `crush`, which execs the selected
/// implementation. Using one executable for both is deliberate — the
/// selection is what varies, not the way the server is started.
fn executable() -> PathBuf {
    go_binary()
}

/// The Rust supervisor the launcher execs in `rust` mode.
fn supervisor_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_crush-supervisor"))
}

/// Applies the selection switch, after `isolate` has cleared the
/// environment: `CRUSH_SUPERVISOR=go` for the reference, and in `rust`
/// mode an explicit `CRUSH_SUPERVISOR_BIN` so the launcher cannot fall
/// back to an embedded or sibling build instead of the one under test.
fn select(cmd: &mut Command, implementation: Implementation) {
    cmd.env("CRUSH_SUPERVISOR", implementation.label());
    if implementation == Implementation::Rust {
        cmd.env("CRUSH_SUPERVISOR_BIN", supervisor_binary());
    }
}

static RUN_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A unique scratch root for one A/B pair.
fn scratch_root(label: &str) -> PathBuf {
    let n = RUN_COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "crush-diff-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create scratch root");
    root
}

// --- fixture -------------------------------------------------------------

/// The shared provider fixture both servers load. One custom provider and
/// the selection that points at it: with default providers disabled, this
/// is what lets either server start, and both parse the same bytes.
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

/// The fixture tree both implementations see at the same absolute path.
struct Fixture {
    root: PathBuf,
}

impl Fixture {
    /// Writes the fixture into `root` (which is wiped first, so a second
    /// call for the other implementation starts from identical bytes).
    fn build(root: &Path) -> Fixture {
        let _ = std::fs::remove_dir_all(root);
        let fixture = Fixture {
            root: root.to_path_buf(),
        };
        for sub in ["home", "xdg-config", "xdg-data", "global-cfg", "global-data", "data"] {
            std::fs::create_dir_all(fixture.root.join(sub)).expect("create isolation dir");
        }
        // `CRUSH_GLOBAL_CONFIG` names a directory holding `crush.json`.
        std::fs::write(
            fixture.root.join("global-cfg").join("crush.json"),
            PROVIDER_FIXTURE,
        )
        .expect("write the shared provider fixture");
        let project = fixture.project();
        std::fs::create_dir_all(&project).expect("create project dir");
        std::fs::write(project.join("README.md"), "# diff fixture\n").expect("write README");
        std::fs::write(project.join("a.txt"), "alpha\n").expect("write a.txt");
        std::fs::create_dir_all(fixture.root.join("not-a-repo")).expect("create non-repo dir");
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

    fn non_repo(&self) -> PathBuf {
        self.root.join("not-a-repo")
    }

    fn data_dir(&self) -> PathBuf {
        self.root.join("data")
    }

    /// Runs git in the project with a pinned clock, so both runs produce
    /// the same commit id and `/git/branch` can be compared exactly.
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
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&status.stderr)
        );
    }
}

// --- server --------------------------------------------------------------

/// A running server process, killed on drop.
struct Server {
    child: Child,
    addr: SocketAddr,
    log_dir: PathBuf,
    implementation: Implementation,
    /// The token the server was started with, if any. Readiness has to
    /// present it: a supervisor with a token answers 401 to an
    /// unauthenticated probe, which is readiness, not failure.
    token: Option<String>,
}

impl Server {
    /// Starts the selected implementation through the production launcher:
    /// identical command line for both, `CRUSH_SUPERVISOR` deciding which
    /// implementation answers (in `rust` mode the launcher execs, so there
    /// is one process from start to shutdown).
    fn start(implementation: Implementation, fixture: &Fixture, extra_env: &[(&str, &str)]) -> Server {
        let addr = free_addr();
        let log_dir = fixture.root.join(format!("logs-{}", implementation.label()));
        std::fs::create_dir_all(&log_dir).expect("create log dir");
        let stdout = std::fs::File::create(log_dir.join("stdout.log")).expect("create stdout log");
        let stderr = std::fs::File::create(log_dir.join("stderr.log")).expect("create stderr log");

        let mut cmd = Command::new(executable());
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

    /// Points the process at the fixture and away from the machine's own
    /// config, providers and data, exactly as the wire tests do.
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
                    "{} server exited before becoming ready ({status})\n--- stderr ---\n{}",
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
                        "{} server never became ready on {}\n--- stderr ---\n{}",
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

    /// Sends a control command, presenting the bearer token when the
    /// server was started with one.
    fn control(&self, command: &str) -> Result<HttpResponse, String> {
        let body = format!("{{\"command\":\"{command}\"}}");
        let auth;
        let headers: &[(&str, &str)] = match self.token.as_deref() {
            Some(token) => {
                auth = format!("Bearer {token}");
                &[("Authorization", auth.as_str())]
            }
            None => &[],
        };
        request(self.addr, "POST", "/v1/control", Some(&body), headers)
    }

    /// Waits for the process to exit on its own. Returns whether it did.
    fn wait_exit(&mut self, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return true,
                Ok(None) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(_) => return false,
            }
        }
    }

    /// Tears a script run down without requiring any particular exit path.
    ///
    /// Both implementations treat `shutdown` as conditional — the script
    /// registers a client when it creates a workspace, so the server is
    /// entitled to answer 409 and keep running — which means the harness
    /// asks, then escalates, and only insists on the property that
    /// actually matters: the process is gone, so no run leaves an orphan
    /// behind for the next one.
    fn stop(mut self) {
        let _ = self.control("shutdown");
        if !self.wait_exit(Duration::from_secs(10)) {
            let _ = self.child.kill();
        }
        assert!(
            self.wait_exit(Duration::from_secs(10)),
            "{} server survived being killed\n--- stderr ---\n{}",
            self.implementation.label(),
            self.logs()
        );
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Environment every spawn gets: isolated config/data roots, no ambient
/// provider discovery, and the flags a parent client would set.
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
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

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
    if chunked {
        body = dechunk(&body)?;
    }

    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

/// Decodes a chunked body. Go buffers small responses and sets
/// `Content-Length`, but a response that grows past its buffer (a skill
/// file, a config snapshot) is chunked, and the harness must not compare
/// chunk framing as if it were payload.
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

// --- normalization -------------------------------------------------------

/// Rewrites the only values that cannot agree between two runs, and
/// nothing else. See the module docs for why each rule is safe.
struct Normalizer {
    subs: Vec<(String, String)>,
}

impl Normalizer {
    fn new() -> Normalizer {
        Normalizer { subs: Vec::new() }
    }

    /// Binds a raw generated id to a stable token. Called as the script
    /// reads each id out of the response that created it, so the mapping
    /// follows *correspondence* rather than position.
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

    /// Key-aware rules: a timestamp is `<time>` and a build identity is
    /// `<identity>`. Everything else keeps its value.
    fn field(&self, key: &str, value: &Value) -> Value {
        match key {
            "created_at" | "updated_at" | "expires_at" | "accessed_at" | "time" | "timestamp" => {
                match value {
                    Value::Number(_) => json!("<time>"),
                    Value::String(_) => json!("<time>"),
                    other => self.json(other),
                }
            }
            "version" | "commit" | "build_id" | "go_version" => match value {
                Value::String(_) => json!("<identity>"),
                other => self.json(other),
            },
            _ => self.json(value),
        }
    }
}

// --- exchanges -----------------------------------------------------------

/// One request/response pair as it will be compared.
#[derive(Debug, Clone)]
struct Exchange {
    case: String,
    method: String,
    target: String,
    request: Option<Value>,
    status: u16,
    content_type: String,
    headers: Vec<(String, String)>,
    body: Value,
    /// Set when the body is not JSON, so the comparison reports text
    /// instead of pretending it parsed.
    raw_body: String,
}

/// Records exchanges for one server, normalizing as it goes.
struct Runner<'a> {
    server: &'a Server,
    normalizer: Normalizer,
    exchanges: Vec<Exchange>,
}

impl<'a> Runner<'a> {
    fn new(server: &'a Server) -> Runner<'a> {
        Runner {
            server,
            normalizer: Normalizer::new(),
            exchanges: Vec::new(),
        }
    }

    /// Issues one request and records it. Returns the *unnormalized* JSON
    /// body so the script can read ids out of it and bind them.
    fn call(
        &mut self,
        case: &str,
        method: &str,
        target: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> Option<Value> {
        self.call_binding(case, method, target, body, headers, None)
    }

    /// As [`Runner::call`], but binds the response's `id` to `token`
    /// *before* the exchange is normalized, so the resource that was just
    /// created carries the same token on both sides.
    fn call_binding(
        &mut self,
        case: &str,
        method: &str,
        target: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
        bind: Option<&str>,
    ) -> Option<Value> {
        let encoded = body.as_ref().map(|b| serde_json::to_string(b).expect("encode body"));
        let response = request(
            self.server.addr,
            method,
            target,
            encoded.as_deref(),
            headers,
        )
        .unwrap_or_else(|e| panic!("[{case}] {method} {target} failed: {e}"));
        let parsed = response.json();
        if let (Some(token), Some(id)) = (
            bind,
            parsed.as_ref().and_then(|v| v.get("id")).and_then(|v| v.as_str()),
        ) {
            self.normalizer.bind(id, token);
        }
        let raw_body = response.text();
        if bind.is_some() && parsed.as_ref().and_then(|v| v.get("id")).is_none() {
            panic!(
                "[{case}] {} {} did not return an id\\n  status {}\\n  content-type {:?}\\n  body {}\\n--- server stderr ---\\n{}",
                method,
                target,
                response.status,
                response.header("content-type").unwrap_or(""),
                raw_body,
                self.server.logs()
            );
        }
        self.exchanges.push(Exchange {
            case: case.to_string(),
            method: method.to_string(),
            target: self.normalizer.text(target),
            request: encoded
                .as_deref()
                .and_then(|b| serde_json::from_str::<Value>(b).ok())
                .map(|v| self.normalizer.json(&v)),
            status: response.status,
            content_type: response.header("content-type").unwrap_or("").to_string(),
            headers: comparable_headers(&response),
            body: match &parsed {
                Some(value) => self.normalizer.json(value),
                None => json!("<not-json>"),
            },
            raw_body: self.normalizer.text(&raw_body),
        });
        parsed
    }

    fn get(&mut self, case: &str, target: &str) -> Option<Value> {
        self.call(case, "GET", target, None, &[])
    }

    fn post(&mut self, case: &str, target: &str, body: Value) -> Option<Value> {
        self.call(case, "POST", target, Some(body), &[])
    }

    fn post_binding(
        &mut self,
        case: &str,
        target: &str,
        body: Value,
        token: &str,
    ) -> Option<Value> {
        self.call_binding(case, "POST", target, Some(body), &[], Some(token))
    }

    fn put(&mut self, case: &str, target: &str, body: Value) -> Option<Value> {
        self.call(case, "PUT", target, Some(body), &[])
    }

    fn delete(&mut self, case: &str, target: &str) -> Option<Value> {
        self.call(case, "DELETE", target, None, &[])
    }
}

/// Headers worth comparing: the ones a client branches on. Connection
/// metadata, `Date`, and `Content-Length` are transport detail and differ
/// by body encoding rather than by behavior.
///
/// `Allow` is compared as the method list it is: net/http writes
/// `GET, HEAD, POST` and axum writes `GET,HEAD,POST`. The optional space
/// after the comma is `#( OWS "," OWS )` in RFC 9110 and neither side's
/// parser can tell them apart, so the comma spacing is dropped rather
/// than demanded. The set and its order still have to match.
fn comparable_headers(response: &HttpResponse) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, value) in &response.headers {
        let comparable = matches!(
            name.as_str(),
            "content-type" | "cache-control" | "www-authenticate" | "retry-after" | "allow"
        ) || name.starts_with("x-");
        if !comparable {
            continue;
        }
        let value = if name == "allow" {
            value.split(',').map(str::trim).collect::<Vec<_>>().join(",")
        } else {
            value.clone()
        };
        out.push((name.clone(), value));
    }
    out.sort();
    out
}

fn id_of(value: &Option<Value>) -> String {
    value
        .as_ref()
        .and_then(|v| v.get("id"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string()
}

fn string_at(value: &Option<Value>, key: &str) -> String {
    value
        .as_ref()
        .and_then(|v| v.get(key))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string()
}

/// The workspace-scoped URL prefix, bound once the workspace exists.
struct Urls {
    workspace: String,
}

impl Urls {
    fn base(&self) -> String {
        format!("/v1/workspaces/{}", self.workspace)
    }
    fn at(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.base())
    }
}

// --- the script ----------------------------------------------------------

/// A fixed client id for the routes that key per-client state.
const CLIENT_ID: &str = "11111111-1111-4111-8111-111111111111";
/// An id that cannot exist, for the missing-resource cases.
const UNKNOWN_ID: &str = "00000000-0000-0000-0000-000000000000";

/// Runs the whole script against one implementation and returns the
/// recorded exchanges. Both sides call *this function*; the only thing
/// that changes is which executable answers.
///
/// The return values are read only where an id has to be picked up; every
/// other exchange is compared through the recording, so discarding them
/// is the point rather than an oversight.
#[allow(unused_must_use)]
fn run_script(implementation: Implementation, root: &Path, env: &[(&str, &str)]) -> Vec<Exchange> {
    let fixture = Fixture::build(root);
    let project = fixture.project().display().to_string();
    let non_repo = fixture.non_repo().display().to_string();
    let readme = fixture.project().join("a.txt").display().to_string();
    let server = Server::start(implementation, &fixture, env);

    let exchanges = {
        let mut runner = Runner::new(&server);

        // --- system ---
        runner.get("health", "/v1/health");
        runner.get("version", "/v1/version");
        runner.get("unknown_route", "/v1/nope");
        runner.call("wrong_method", "DELETE", "/v1/workspaces", None, &[]);
        runner.post("control_bad_command", "/v1/control", json!({"command": "nope"}));
        // A valid JSON document of the wrong shape: the decoder must reject it.
        runner.call(
            "workspace_create_wrong_shape",
            "POST",
            "/v1/workspaces",
            Some(json!("not-a-workspace")),
            &[],
        );

        // --- workspaces ---
        runner.get("workspaces_empty", "/v1/workspaces");
        // `client_id` is not optional: the Go backend validates it as a
        // UUID before it admits a workspace, and the supervisor must do
        // the same, so both are given the same client.
        let created = runner.post_binding(
            "workspace_create",
            "/v1/workspaces",
            json!({"path": project, "client_id": CLIENT_ID}),
            "<ws1>",
        );
        let workspace = id_of(&created);
        assert!(!workspace.is_empty(), "workspace create must return an id");
        let urls = Urls {
            workspace: workspace.clone(),
        };

        runner.get("workspaces_list", "/v1/workspaces");
        runner.get("workspace_get", &urls.base());
        runner.get(
            "workspace_unknown",
            &format!("/v1/workspaces/{UNKNOWN_ID}"),
        );
        runner.get("workspace_bad_id", "/v1/workspaces/not-a-uuid");

        // --- sessions ---
        let session = id_of(&runner.post_binding(
            "session_create",
            &urls.at("/sessions"),
            json!({"title": "diff session"}),
            "<session1>",
        ));
        assert!(!session.is_empty(), "session create must return an id");
        runner.get("sessions_list", &urls.at("/sessions"));
        runner.get("session_get", &urls.at(&format!("/sessions/{session}")));
        runner.put(
            "session_update",
            &urls.at(&format!("/sessions/{session}")),
            json!({"id": session.clone(), "title": "renamed session"}),
        );
        runner.get(
            "session_unknown",
            &urls.at(&format!("/sessions/{UNKNOWN_ID}")),
        );
        runner.get("session_history", &urls.at(&format!("/sessions/{session}/history")));
        runner.get("session_messages", &urls.at(&format!("/sessions/{session}/messages")));
        runner.get("user_messages", &urls.at("/messages/user"));
        runner.get(
            "session_user_messages",
            &urls.at(&format!("/sessions/{session}/messages/user")),
        );

        // --- skills ---
        runner.get("skills", &urls.at("/skills"));
        runner.post(
            "skill_read_builtin",
            &urls.at("/skills/read"),
            json!({"skill_id": "crush://skills/crush-config/SKILL.md"}),
        );
        runner.post(
            "skill_read_unknown",
            &urls.at("/skills/read"),
            json!({"skill_id": "crush://skills/no-such-skill/SKILL.md"}),
        );
        runner.post(
            "skill_read_bad_id",
            &urls.at("/skills/read"),
            json!({"skill_id": "../../etc/passwd"}),
        );
        runner.get("skills_disabled", &urls.at("/skills/disabled"));
        runner.get("skills_enabled", &urls.at("/skills/enabled"));
        runner.post(
            "skill_disable",
            &urls.at("/skills/config-disabled"),
            json!({"name": "crush-hooks", "disabled": true}),
        );
        runner.get("skills_after_disable", &urls.at("/skills"));
        runner.get("skills_disabled_after", &urls.at("/skills/disabled"));

        // --- git and worktrees ---
        runner.get("git_branch", &urls.at("/git/branch"));
        runner.get(
            "git_branch_dir",
            &urls.at(&format!("/git/branch?dir={project}")),
        );
        runner.get(
            "git_branch_non_repo",
            &urls.at(&format!("/git/branch?dir={non_repo}")),
        );
        runner.get("worktrees", &urls.at("/worktrees"));
        let created_tree = runner.post(
            "worktree_create",
            &urls.at("/worktrees"),
            json!({"name": "diff-branch"}),
        );
        let tree_dir = string_at(&created_tree, "directory");
        runner.get("worktrees_after_create", &urls.at("/worktrees"));
        runner.post(
            "worktree_create_duplicate",
            &urls.at("/worktrees"),
            json!({"name": "diff-branch"}),
        );
        runner.post(
            "worktree_create_bad_name",
            &urls.at("/worktrees"),
            json!({"name": "bad name"}),
        );
        runner.delete(
            "worktree_delete",
            &urls.at(&format!("/worktrees?path={tree_dir}&force=true")),
        );
        runner.get("worktrees_after_delete", &urls.at("/worktrees"));

        // --- project lifecycle ---
        runner.get("project_needs_init", &urls.at("/project/needs-init"));
        runner.get("project_init_prompt", &urls.at("/project/init-prompt"));
        runner.post("project_init", &urls.at("/project/init"), json!({}));
        runner.get("project_needs_init_after", &urls.at("/project/needs-init"));

        // --- filetracker ---
        runner.post(
            "filetracker_read",
            &urls.at("/filetracker/read"),
            json!({"session_id": session.clone(), "path": readme}),
        );
        runner.get(
            "filetracker_lastread",
            &urls.at(&format!("/filetracker/lastread?session_id={session}")),
        );
        runner.get(
            "filetracker_files",
            &urls.at(&format!("/sessions/{session}/filetracker/files")),
        );
        // Ledger divergence 1: the supervisor validates the request and
        // answers 400 where Go records an empty path and answers 200.
        runner.post(
            "filetracker_read_empty_path",
            &urls.at("/filetracker/read"),
            json!({"session_id": session.clone(), "path": ""}),
        );

        // --- config ---
        runner.get("config_get", &urls.at("/config"));
        runner.post(
            "config_set",
            &urls.at("/config/set"),
            json!({"scope": 1, "key": "options.debug", "value": true}),
        );
        runner.get("config_get_after_set", &urls.at("/config"));
        // A second write at a different known key must not disturb the
        // first: both land in the workspace config file, and each write
        // reloads the chain before the next read.
        runner.post(
            "config_set_unrelated",
            &urls.at("/config/set"),
            json!({"scope": 1, "key": "options.tui.max_items", "value": 42}),
        );
        runner.get("config_get_after_second_set", &urls.at("/config"));
        // Removal followed by a read: the key is gone from the file.
        runner.post(
            "config_remove",
            &urls.at("/config/remove"),
            json!({"scope": 1, "key": "options.debug"}),
        );
        runner.get("config_get_after_remove", &urls.at("/config"));
        // Removing a key neither side ever set is a no-op, not an error.
        runner.post(
            "config_remove_missing",
            &urls.at("/config/remove"),
            json!({"scope": 1, "key": "options.auto_lsp"}),
        );
        runner.get("config_get_after_remove_missing", &urls.at("/config"));
        // A nested key set to JSON null: Go's typed reload drops the key,
        // the supervisor's JSON snapshot keeps it (pinned divergence).
        runner.post(
            "config_set_null",
            &urls.at("/config/set"),
            json!({"scope": 1, "key": "options.debug", "value": null}),
        );
        runner.get("config_get_after_set_null", &urls.at("/config"));
        // A key outside the Go config schema: preserved here, dropped by
        // Go's typed reload (pinned divergence).
        runner.post(
            "config_set_unknown_key",
            &urls.at("/config/set"),
            json!({"scope": 1, "key": "options.differential_probe", "value": "probe"}),
        );
        runner.get("config_get_after_unknown_key", &urls.at("/config"));
        // Preferred model: `models.<type>` and `recent_models.<type>` in
        // one write, and no reload on either side.
        runner.post(
            "config_model",
            &urls.at("/config/model"),
            json!({"scope": 1, "model_type": "large",
                   "model": {"provider": "diff", "model": "diff-model"}}),
        );
        runner.get("config_get_after_model", &urls.at("/config"));
        // Global scope writes the global data config, which the reload
        // chain reads back for both implementations.
        runner.post(
            "config_set_global",
            &urls.at("/config/set"),
            json!({"scope": 0, "key": "options.tui.max_items", "value": 7}),
        );
        runner.get("config_get_after_global_set", &urls.at("/config"));
        runner.post(
            "config_compact",
            &urls.at("/config/compact"),
            json!({"scope": 1, "enabled": true}),
        );
        runner.post(
            "config_set_bad_scope",
            &urls.at("/config/set"),
            json!({"scope": 9, "key": "options.debug", "value": true}),
        );
        runner.post(
            "config_remove_bad_scope",
            &urls.at("/config/remove"),
            json!({"scope": 9, "key": "options.debug"}),
        );
        // Malformed bodies: the decoder rejects both before any state
        // change, with the same 400 text.
        runner.call(
            "config_set_malformed",
            "POST",
            &urls.at("/config/set"),
            Some(json!({"scope": 1, "key": 7, "value": true})),
            &[],
        );
        runner.call(
            "config_remove_malformed",
            "POST",
            &urls.at("/config/remove"),
            Some(json!([1, 2, 3])),
            &[],
        );
        runner.call(
            "config_model_malformed",
            "POST",
            &urls.at("/config/model"),
            Some(json!({"scope": 1, "model_type": 5})),
            &[],
        );

        // --- global config, providers, host theme ---
        // `GET /v1/config` marshals Go's `*config.ConfigStore`, whose fields
        // are all unexported: the body is an empty object on both sides.
        runner.get("global_config", "/v1/config");
        // The provider catalog: Hyper first, then Catwalk, from the embedded
        // copies because the fixture disables provider auto-update.
        runner.get("providers", &urls.at("/providers"));
        // Host theme lifecycle: none set, set, read back, replace, clear.
        runner.get("theme_get_empty", &urls.at("/theme"));
        runner.post(
            "theme_set",
            &urls.at("/theme"),
            json!({"theme": {
                "name": "parity",
                "source": "differential",
                "base": "gruvbox-dark",
                "palette": {"primary": "#ff8800", "bg_base": "pepper", "not_a_field": "#000000"},
                "syntax": {"keyword": "12", "not_a_token": "#fff"},
                "transparent": false
            }}),
        );
        runner.get("theme_get_after_set", &urls.at("/theme"));
        runner.post(
            "theme_set_replacement",
            &urls.at("/theme"),
            json!({"theme": {"base": "charmtone-panther", "palette": {"accent": "#abc"}}}),
        );
        runner.get("theme_get_after_replace", &urls.at("/theme"));
        runner.post("theme_clear", &urls.at("/theme"), json!({"theme": null}));
        runner.get("theme_get_after_clear", &urls.at("/theme"));
        // Rejection arms: missing key, invalid color, unknown base, shapes.
        runner.post("theme_missing_key", &urls.at("/theme"), json!({}));
        runner.post(
            "theme_invalid_color",
            &urls.at("/theme"),
            json!({"theme": {"palette": {"primary": "nope", "accent": "#ff"}}}),
        );
        runner.post(
            "theme_unknown_base",
            &urls.at("/theme"),
            json!({"theme": {"base": "no-such-theme"}}),
        );
        runner.call(
            "theme_mistyped",
            "POST",
            &urls.at("/theme"),
            Some(json!({"theme": {"palette": {"primary": 5}}})),
            &[],
        );
        runner.call(
            "theme_not_an_object",
            "POST",
            &urls.at("/theme"),
            Some(json!(["theme"])),
            &[],
        );
        runner.get("theme_get_after_rejections", &urls.at("/theme"));
        // The theme routes 404 for an unknown workspace, like their
        // siblings; the API surface distinguishes that from an unknown path.
        runner.get(
            "theme_unknown_workspace",
            &format!("/v1/workspaces/{UNKNOWN_ID}/theme"),
        );
        runner.get(
            "providers_unknown_workspace",
            &format!("/v1/workspaces/{UNKNOWN_ID}/providers"),
        );

        // --- host context, current session, permissions ---
        runner.get("host_context_get", &urls.at("/host-context"));
        runner.post(
            "host_context_set",
            &urls.at("/host-context"),
            json!({"open_files": ["a.txt", "README.md"], "active_file": "a.txt", "line": 7}),
        );
        runner.get("host_context_after", &urls.at("/host-context"));
        runner.post(
            "current_session",
            &urls.at(&format!("/current-session?client_id={CLIENT_ID}")),
            json!({"session_id": session.clone()}),
        );
        runner.post(
            "current_session_no_client",
            &urls.at("/current-session"),
            json!({"session_id": session.clone()}),
        );
        runner.post(
            "permissions_mode",
            &urls.at("/permissions/mode"),
            json!({"mode": "yolo"}),
        );

        // --- teardown ---
        // Deleting requires the client that owns a claim, exactly as
        // creating does, so the delete is asked twice: once without a
        // client (rejected) and once with the one the script created the
        // workspace as.
        runner.delete("workspace_delete_no_client", &urls.base());
        runner.delete(
            "workspace_delete",
            &format!("{}?client_id={CLIENT_ID}", urls.base()),
        );
        runner.get("workspace_get_after_delete", &urls.base());

        runner.exchanges
    };

    server.stop();
    exchanges
}

/// The persistence script: write at both config scopes, stop the server,
/// start a fresh one on the same directories, and read the config back.
/// Go's store writes the workspace scope to `<options.data_directory>/crush.json`
/// and the global scope to `GlobalConfigData()`; a second process must see
/// both, which is the part a single-process exchange cannot prove.
#[allow(unused_must_use)]
fn run_persistence_script(
    implementation: Implementation,
    root: &Path,
    env: &[(&str, &str)],
) -> Vec<Exchange> {
    let fixture = Fixture::build(root);
    let project = fixture.project().display().to_string();
    let mut exchanges = Vec::new();

    // Pass 1: create, write at both scopes, read back, shut down.
    {
        let server = Server::start(implementation, &fixture, env);
        let pass = {
            let mut runner = Runner::new(&server);
            let created = runner.post_binding(
                "persist_workspace_create",
                "/v1/workspaces",
                json!({"path": project, "client_id": CLIENT_ID}),
                "<ws1>",
            );
            let workspace = id_of(&created);
            assert!(!workspace.is_empty(), "workspace create must return an id");
            let base = format!("/v1/workspaces/{workspace}");
            runner.get("persist_config_before", &format!("{base}/config"));
            runner.post(
                "persist_config_set_workspace",
                &format!("{base}/config/set"),
                json!({"scope": 1, "key": "options.debug", "value": true}),
            );
            runner.post(
                "persist_config_set_global",
                &format!("{base}/config/set"),
                json!({"scope": 0, "key": "options.tui.max_items", "value": 42}),
            );
            // Named for the shared `config_get_after_*` divergence row:
            // this read follows the same reload sequence as the main
            // script's reads, so Go's twice-decorated path lists show up
            // here too.
            runner.get(
                "config_get_after_persist_write",
                &format!("{base}/config"),
            );
            runner.exchanges
        };
        server.stop();
        exchanges.extend(pass);
    }

    // Pass 2: a fresh process on the same directories must see both writes.
    {
        let server = Server::start(implementation, &fixture, env);
        let pass = {
            let mut runner = Runner::new(&server);
            let created = runner.post_binding(
                "persist_workspace_recreate",
                "/v1/workspaces",
                json!({"path": project, "client_id": CLIENT_ID}),
                "<ws2>",
            );
            let workspace = id_of(&created);
            assert!(!workspace.is_empty(), "workspace recreate must return an id");
            let base = format!("/v1/workspaces/{workspace}");
            runner.get("persist_config_after_restart", &format!("{base}/config"));
            // The removal has to survive a restart too.
            runner.post(
                "persist_config_remove",
                &format!("{base}/config/remove"),
                json!({"scope": 1, "key": "options.debug"}),
            );
            runner.exchanges
        };
        server.stop();
        exchanges.extend(pass);
    }

    // Pass 3: the removed key stays removed; the global-scope value stays.
    {
        let server = Server::start(implementation, &fixture, env);
        let pass = {
            let mut runner = Runner::new(&server);
            let created = runner.post_binding(
                "persist_workspace_recreate_after_remove",
                "/v1/workspaces",
                json!({"path": project, "client_id": CLIENT_ID}),
                "<ws3>",
            );
            let workspace = id_of(&created);
            assert!(
                !workspace.is_empty(),
                "workspace recreate must return an id"
            );
            let base = format!("/v1/workspaces/{workspace}");
            runner.get(
                "persist_config_after_removal_restart",
                &format!("{base}/config"),
            );
            runner.exchanges
        };
        server.stop();
        exchanges.extend(pass);
    }

    exchanges
}

#[test]
fn differential_config_persistence_across_restart() {
    if !differential_enabled() {
        return;
    }
    let root = scratch_root("parity-persist");
    let go = run_persistence_script(Implementation::Go, &root, &[]);
    let rust = run_persistence_script(Implementation::Rust, &root, &[]);
    let _ = std::fs::remove_dir_all(&root);
    if let Err(report) = compare(&go, &rust) {
        panic!("{report}");
    }
}

/// The authentication script: same server, token configured on both.
#[allow(unused_must_use)]
fn run_auth_script(implementation: Implementation, root: &Path) -> Vec<Exchange> {
    let fixture = Fixture::build(root);
    let server = Server::start(
        implementation,
        &fixture,
        &[("CRUSH_SUPERVISOR_TOKEN", "diff-token")],
    );

    let exchanges = {
        let mut runner = Runner::new(&server);
        runner.get("auth_health_no_token", "/v1/health");
        runner.call(
            "auth_health_wrong_token",
            "GET",
            "/v1/health",
            None,
            &[("Authorization", "Bearer wrong-token")],
        );
        runner.call(
            "auth_health_good_token",
            "GET",
            "/v1/health",
            None,
            &[("Authorization", "Bearer diff-token")],
        );
        runner.call(
            "auth_workspaces_no_token",
            "GET",
            "/v1/workspaces",
            None,
            &[],
        );
        runner.exchanges
    };

    server.stop();
    exchanges
}

// --- documented divergences ---------------------------------------------

/// A divergence the migration ledger records on purpose.
///
/// `ignore` is subtracted from the body comparison and then re-asserted,
/// so a divergence that stops diverging fails the suite: masks cannot rot
/// into silent exclusions. `ledger` names the entry it belongs to.
struct Divergence {
    case: &'static str,
    /// JSON pointers excluded from the body comparison. `"/"` excludes
    /// the whole body — used only where the two sides answer different
    /// statuses, so there is no body to compare.
    ignore: &'static [&'static str],
    /// When present, the status each side must answer. This is the
    /// divergence *itself*: if the two ever agree, the test fails and the
    /// entry must be removed from the ledger.
    statuses: Option<(u16, u16)>,
    /// `(pointer, go_present, rust_present)` re-checked after ignoring.
    presence: &'static [(&'static str, bool, bool)],
    /// Array pointers whose *length* mismatch is forgiven while the
    /// elements the two sides share are still compared. Used where one
    /// entry legitimately exists on one side only and every later index
    /// therefore lines up against a different entry.
    ignore_length: &'static [&'static str],
    /// Array pointers compared after removing repeated entries, for a
    /// side that appends the same value twice. The pin also requires the
    /// repetition to still be there: if the two sides ever carry the
    /// same entries *and* the same count, the test fails and the entry
    /// must be removed from the ledger.
    dedup_arrays: &'static [&'static str],
    ledger: &'static str,
}

const DIVERGENCES: &[Divergence] = &[
    Divergence {
        case: "providers",
        // Go `config.Providers(cfg)` (`internal/config/provider.go:137`,
        // reached from `handleGetWorkspaceProviders`,
        // `internal/server/proto.go:199`) answers the *configured* provider
        // set plus its catalogues, which on a workspace with no provider
        // configured marshals as `null`. The supervisor serves the vendored
        // Hyper+Catwalk catalog because a client cannot offer a provider
        // without it and Go's UI never needs the route on an empty config.
        // An intentional product decision, recorded in the ledger; the
        // whole body is exempt but the pin below still requires Go to carry
        // no first entry and the supervisor to carry one, so the divergence
        // cannot rot into a blanket exemption.
        ignore: &["/"],
        statuses: Some((200, 200)),
        presence: &[("/0", false, true)],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: `/providers` serves the vendored catalog where Go \
                 answers the configured set, so on an unconfigured workspace \
                 Go answers `null` and the supervisor answers an array",
    },
    Divergence {
        case: "version",
        ignore: &["/supervisor"],
        statuses: None,
        presence: &[("/supervisor", false, true)],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: the Rust supervisor reports an additive supervisor identity \
                 (`/v1/version` `supervisor`), which the Go server omits",
    },
    Divergence {
        case: "auth_health_no_token",
        ignore: &["/"],
        statuses: Some((200, 401)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: the bearer token is a supervisor feature with no Go \
                 counterpart, so a Go server configured with \
                 CRUSH_SUPERVISOR_TOKEN serves unauthenticated where the \
                 supervisor answers 401",
    },
    Divergence {
        case: "auth_health_wrong_token",
        ignore: &["/"],
        statuses: Some((200, 401)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: the bearer token is a supervisor feature with no Go \
                 counterpart, so Go ignores a wrong bearer token where the \
                 supervisor answers 401",
    },
    Divergence {
        case: "auth_workspaces_no_token",
        ignore: &["/"],
        statuses: Some((200, 401)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: the bearer token is a supervisor feature with no Go \
                 counterpart, so Go serves a workspace list unauthenticated \
                 where the supervisor answers 401",
    },
    Divergence {
        case: "session_unknown",
        ignore: &["/"],
        statuses: Some((500, 404)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: Go answers 500 with the raw `sql: no rows in result \
                 set` for an unknown session where the supervisor answers \
                 404; the Go behaviour is a defect (leaked internal error, \
                 wrong status) and is recorded, not reproduced — approval \
                 for the divergence is requested in the PR",
    },
    Divergence {
        case: "config_set_bad_scope",
        ignore: &["/"],
        statuses: Some((200, 400)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: Go accepts an out-of-range config scope and answers \
                 200 where the supervisor rejects it with `invalid scope`; \
                 the Go behaviour is recorded, not reproduced",
    },
    Divergence {
        case: "config_remove_bad_scope",
        ignore: &["/"],
        statuses: Some((200, 400)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger: the `config/set` scope mismatch on its `config/remove` \
                 counterpart: Go's `RemoveConfigField` accepts scope 9, resolves \
                 it to the global config file and answers 200, where the \
                 supervisor rejects it with `invalid scope`. The Go behaviour is \
                 recorded, not reproduced",
    },
    Divergence {
        case: "config_get_after_set",
        ignore: &[],
        ignore_length: &[],
        dedup_arrays: &["/options/skills_paths", "/options/agents_paths"],
        statuses: None,
        presence: &[],
        ledger: "ledger: Go's config write re-runs its load, and `Load` appends \
                 the project skill/agent directories unconditionally; the merge \
                 step of `reloadFromDiskLocked` then runs `setDefaults` a second \
                 time (`internal/config/store.go:1486`, `:1499`), so after \
                 `POST …/config/set` Go lists the project block twice (12 skills \
                 paths where 8 are distinct, 3 agent paths where 2 are). The \
                 supervisor persists the write and reloads the same chain \
                 synchronously, deriving the defaults once, so its lists carry \
                 the 8 distinct entries. The lists are compared after collapsing \
                 repeats, so a missing, extra, or reordered entry still fails",
    },
    Divergence {
        case: "config_get_after_*",
        ignore: &[],
        ignore_length: &[],
        dedup_arrays: &["/options/skills_paths", "/options/agents_paths"],
        statuses: None,
        presence: &[],
        ledger: "ledger: the same project-block duplication as \
                 `config_get_after_set`, on every later config read: Go's store \
                 keeps the twice-decorated lists in memory from its last reload, \
                 so each read after a write carries them until the next reload. \
                 The explicit `config_get_after_set` row pins the first read; \
                 this row pins the same root cause for the rest, with the same \
                 repetition-honesty check and element comparison",
    },
    Divergence {
        case: "skills_after_disable",
        ignore: &["/1"],
        ignore_length: &[""],
        dedup_arrays: &[],
        statuses: None,
        presence: &[],
        ledger: "ledger: a `config-disabled` write reaches the two listings on \
                 different clocks. Go writes the file and schedules its config \
                 reload, so `/skills` still shows the skill until that refresh \
                 lands; the supervisor derives the list per request and drops \
                 it immediately. `/skills/disabled` — the view that carries the \
                 toggle itself — agrees on both sides in the same run, and the \
                 length is forgiven here only because the extra entry shifts \
                 every later index",
    },
    Divergence {
        case: "filetracker_read_empty_path",
        ignore: &["/"],
        statuses: Some((200, 400)),
        presence: &[],
        ignore_length: &[],
        dedup_arrays: &[],
        ledger: "ledger divergence 1: the supervisor validates the filetracker \
                 request and rejects an empty path, where Go records it and answers 200",
    },
];

/// The divergence recorded for one exchange case, if any. A row whose
/// `case` ends in `*` matches every case with that prefix: used where one
/// root cause shows up on every read of the same family (each config read
/// after a write), so the normalisation and its honesty pin live in one
/// place instead of being copied per case name.
fn divergence_for(case: &str) -> Option<&'static Divergence> {
    DIVERGENCES.iter().find(|d| match d.case.strip_suffix('*') {
        Some(prefix) => case.starts_with(prefix),
        None => d.case == case,
    })
}

// --- comparison ----------------------------------------------------------

/// Renders one value compactly, so a config-sized object cannot drown the
/// report but its first differing leaf is still visible.
fn render(value: &Value) -> String {
    let text = match value {
        Value::String(s) => format!("{s:?}"),
        other => other.to_string(),
    };
    if text.chars().count() > 240 {
        let head: String = text.chars().take(240).collect();
        format!("{head}… ({} chars)", text.chars().count())
    } else {
        text
    }
}

/// Length of the array at `pointer`, or 0 when it is absent or not one.
fn array_len(body: &Value, pointer: &str) -> usize {
    body.pointer(pointer)
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0)
}

/// Removes repeated entries from the array at `pointer`, keeping the
/// first occurrence of each and the original order.
fn collapse_repeats(body: &mut Value, pointer: &str) {
    let Some(items) = body
        .pointer_mut(pointer)
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    let mut seen: Vec<Value> = Vec::with_capacity(items.len());
    for item in items.iter() {
        if !seen.contains(item) {
            seen.push(item.clone());
        }
    }
    *items = seen;
}

/// Renders a whole array on one line, for the length-mismatch report.
fn render_list(items: &[Value]) -> String {
    let parts: Vec<String> = items.iter().map(render).collect();
    let text = format!("[{}]", parts.join(", "));
    if text.chars().count() > 1200 {
        let head: String = text.chars().take(1200).collect();
        return format!("{head}… ({} chars)", text.chars().count());
    }
    text
}

fn diff_value(
    pointer: &str,
    go: &Value,
    rust: &Value,
    ignore: &[&str],
    ignore_length: &[&str],
    out: &mut Vec<String>,
) {
    if ignore.contains(&pointer) {
        return;
    }
    match (go, rust) {
        (Value::Object(go_map), Value::Object(rust_map)) => {
            let mut keys: Vec<&String> = go_map.keys().chain(rust_map.keys()).collect();
            keys.sort();
            keys.dedup();
            for key in keys {
                let child = format!("{pointer}/{key}");
                // Ignored before the presence branches below, so a field
                // that exists on one side only is masked on purpose.
                if ignore.contains(&child.as_str()) {
                    continue;
                }
                match (go_map.get(key), rust_map.get(key)) {
                    (Some(a), Some(b)) => diff_value(&child, a, b, ignore, ignore_length, out),
                    (Some(a), None) => out.push(format!(
                        "{child}: go = {} | rust = <missing field>",
                        render(a)
                    )),
                    (None, Some(b)) => out.push(format!(
                        "{child}: go = <missing field> | rust = {}",
                        render(b)
                    )),
                    (None, None) => {}
                }
            }
        }
        (Value::Array(go_items), Value::Array(rust_items)) => {
            if go_items.len() != rust_items.len() && !ignore_length.contains(&pointer) {
                out.push(format!(
                    "{pointer}: length go = {} | rust = {}",
                    go_items.len(),
                    rust_items.len()
                ));
                // Name the tail the longer side carries: a bare length
                // mismatch says nothing about *which* entries are missing,
                // which is exactly what a reader has to fix.
                let (longer, side) = if go_items.len() > rust_items.len() {
                    (go_items, "go")
                } else {
                    (rust_items, "rust")
                };
                let shared = go_items.len().min(rust_items.len());
                for (index, item) in longer.iter().enumerate().skip(shared) {
                    out.push(format!(
                        "{pointer}/{index}: only {side} has {}",
                        render(item)
                    ));
                }
                // Both lists in full: a shorter list says what is missing,
                // not whether the other side grew, shrank, or reordered.
                out.push(format!(
                    "{pointer}: go = {}",
                    render_list(go_items)
                ));
                out.push(format!(
                    "{pointer}: rust = {}",
                    render_list(rust_items)
                ));
            }
            for index in 0..go_items.len().min(rust_items.len()) {
                let child = format!("{pointer}/{index}");
                diff_value(&child, &go_items[index], &rust_items[index], ignore, ignore_length, out);
            }
        }
        (Value::Number(a), Value::Number(b)) => {
            // Go's encoder writes float64(0) as `0`, Rust's as `0.0`: the
            // same number spelled two ways. Requiring textual identity
            // would demand Rust reproduce Go's float formatting rather
            // than its numbers, so numbers compare by value; field types
            // stay pinned by the shared proto tests on both sides.
            let same = match (a.as_f64(), b.as_f64()) {
                (Some(x), Some(y)) => x == y,
                _ => a == b,
            };
            if !same {
                out.push(format!("{pointer}: go = {a} | rust = {b}"));
            }
        }
        (a, b) if a == b => {}
        (a, b) => out.push(format!(
            "{pointer}: go = {} | rust = {}",
            render(a),
            render(b)
        )),
    }
}

/// Compares one exchange, returning a readable block when they differ.
fn compare_exchange(go: &Exchange, rust: &Exchange) -> Option<String> {
    let mut problems: Vec<String> = Vec::new();
    let divergence = divergence_for(&go.case);

    if go.case != rust.case {
        problems.push(format!("case name: go = {:?} | rust = {:?}", go.case, rust.case));
    }
    if go.method != rust.method || go.target != rust.target {
        problems.push(format!(
            "request: go = {} {} | rust = {} {}",
            go.method, go.target, rust.method, rust.target
        ));
    }
    if go.request != rust.request {
        problems.push(format!(
            "request body: go = {} | rust = {}",
            go.request.as_ref().map(render).unwrap_or_else(|| "<none>".into()),
            rust.request.as_ref().map(render).unwrap_or_else(|| "<none>".into())
        ));
    }

    // Status: compared exactly, unless this case records a divergence in
    // the status itself — in which case both sides are pinned.
    match divergence.and_then(|d| d.statuses) {
        Some((go_status, rust_status)) => {
            if go.status != go_status || rust.status != rust_status {
                problems.push(format!(
                    "status: go = {} | rust = {} (ledger says go = {go_status} | rust = {rust_status})",
                    go.status, rust.status
                ));
            }
        }
        None => {
            if go.status != rust.status {
                problems.push(format!("status: go = {} | rust = {}", go.status, rust.status));
            }
        }
    }

    // Response metadata describes a response, so it is only comparable
    // when both sides answer the same status. A pinned status divergence
    // means these are two different responses, not two encodings of one.
    if go.status == rust.status {
        if go.content_type != rust.content_type {
            problems.push(format!(
                "content-type: go = {:?} | rust = {:?}",
                go.content_type, rust.content_type
            ));
        }
        if go.headers != rust.headers {
            problems.push(format!(
                "headers: go = {:?} | rust = {:?}",
                go.headers, rust.headers
            ));
        }
    }

    let ignore: &[&str] = divergence.map(|d| d.ignore).unwrap_or(&[]);
    let ignore_length: &[&str] = divergence.map(|d| d.ignore_length).unwrap_or(&[]);
    let dedup_arrays: &[&str] = divergence.map(|d| d.dedup_arrays).unwrap_or(&[]);
    // A side may repeat an entry (see the ledger): compare the entries,
    // not the repetition, but keep the repetition honest.
    let mut go_body = go.body.clone();
    let mut rust_body = rust.body.clone();
    for pointer in dedup_arrays {
        let go_raw = array_len(&go_body, pointer);
        let rust_raw = array_len(&rust_body, pointer);
        collapse_repeats(&mut go_body, pointer);
        collapse_repeats(&mut rust_body, pointer);
        let go_distinct = array_len(&go_body, pointer);
        if go_raw > 0 && go_distinct == go_raw {
            problems.push(format!(
                "documented repetition at {pointer} no longer holds (go = {go_raw} \
                 entries, none repeated; rust = {rust_raw}). Remove the entry and \
                 update the ledger."
            ));
        }
    }
    // "/" means the whole body, which only makes sense when the statuses
    // themselves differ and the bodies are therefore incomparable.
    if !ignore.contains(&"/") {
        diff_value(
            "",
            &go_body,
            &rust_body,
            ignore,
            ignore_length,
            &mut problems,
        );
    }
    if !ignore.contains(&"/")
        && go.raw_body != rust.raw_body
        && (go.body == json!("<not-json>") || rust.body == json!("<not-json>"))
    {
        problems.push(format!(
            "text body: go = {:?} | rust = {:?}",
            go.raw_body, rust.raw_body
        ));
    }

    // A masked divergence has to still be there.
    if let Some(divergence) = divergence {
        for (pointer, go_present, rust_present) in divergence.presence {
            let go_has = go.body.pointer(pointer).is_some();
            let rust_has = rust.body.pointer(pointer).is_some();
            if go_has != *go_present || rust_has != *rust_present {
                problems.push(format!(
                    "documented divergence at {pointer} no longer holds \
                     (go present = {go_has}, rust present = {rust_has}; {}). \
                     Remove the entry and update the ledger.",
                    divergence.ledger
                ));
            }
        }
    }

    if problems.is_empty() {
        return None;
    }
    let mut block = String::new();
    block.push_str(&format!(
        "── {} ─ {} {}\n",
        go.case, go.method, go.target
    ));
    block.push_str(&format!("   status      go = {} | rust = {}\n", go.status, rust.status));
    if let Some(divergence) = divergence {
        block.push_str(&format!("   note        {}\n", divergence.ledger));
    }
    for problem in problems {
        block.push_str(&format!("   {problem}\n"));
    }
    Some(block)
}

/// Compares two scripts exchange by exchange.
fn compare(go: &[Exchange], rust: &[Exchange]) -> Result<(), String> {
    if go.len() != rust.len() {
        return Err(format!(
            "the two runs recorded a different number of exchanges: go = {}, rust = {}",
            go.len(),
            rust.len()
        ));
    }
    let mut blocks = Vec::new();
    for (go_exchange, rust_exchange) in go.iter().zip(rust.iter()) {
        if let Some(block) = compare_exchange(go_exchange, rust_exchange) {
            blocks.push(block);
        }
    }
    if blocks.is_empty() {
        return Ok(());
    }
    let mut report = format!(
        "\n{} of {} exchanges differ between the Go server and the Rust supervisor\n",
        blocks.len(),
        go.len()
    );
    report.push_str(&"═".repeat(72));
    report.push('\n');
    for block in blocks {
        report.push_str(&block);
    }
    report.push_str(&"═".repeat(72));
    report.push('\n');
    Err(report)
}

// --- lifecycle -----------------------------------------------------------

/// Asks an *idle* server to shut down through the control route and
/// reports what it answered and whether it then exited on its own. This is
/// the only place a clean shutdown is required: the scripts leave a client
/// registered, where a refusal is legitimate.
fn graceful_shutdown(implementation: Implementation, root: &Path) -> (u16, bool) {
    let fixture = Fixture::build(root);
    let mut server = Server::start(implementation, &fixture, &[]);
    let response = server
        .control("shutdown")
        .unwrap_or_else(|e| panic!("control shutdown on {}: {e}", implementation.label()));
    let status = response.status;
    let body = response.text();
    let exited = server.wait_exit(Duration::from_secs(20));
    let logs = server.logs();
    // Drop reaps the process whether or not it honoured the request.
    drop(server);
    assert!(
        exited,
        "{} answered {status} ({body:?}) but kept running\n--- stderr ---\n{logs}",
        implementation.label()
    );
    (status, exited)
}

/// Both implementations must refuse an unusable `--host` instead of
/// hanging or leaving a half-started server behind.
fn startup_failure(implementation: Implementation, root: &Path) -> (bool, String) {
    let fixture = Fixture::build(root);
    let log = root.join(format!("startup-{}.log", implementation.label()));
    let stderr = std::fs::File::create(&log).expect("create startup log");
    let mut cmd = Command::new(executable());
    cmd.arg("server")
        .arg("--host")
        .arg("tcp://127.0.0.1:not-a-port")
        .arg("--data-dir")
        .arg(fixture.data_dir());
    isolate(&mut cmd, &fixture);
    select(&mut cmd, implementation);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr));
    let mut child = cmd
        .spawn()
        .unwrap_or_else(|e| panic!("spawn {} for startup failure: {e}", implementation.label()));

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let text = std::fs::read_to_string(&log).unwrap_or_default();
                return (status.success(), text);
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!(
                        "{} server did not refuse an invalid --host within 30s\n{}",
                        implementation.label(),
                        std::fs::read_to_string(&log).unwrap_or_default()
                    );
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("waiting for {} startup failure: {e}", implementation.label()),
        }
    }
}

// --- tests ---------------------------------------------------------------

/// The main differential run: one script, both servers, every exchange
/// compared.
#[test]
fn differential_http_parity() {
    if !differential_enabled() {
        return;
    }
    let root = scratch_root("parity");
    let go = run_script(Implementation::Go, &root, &[]);
    let rust = run_script(Implementation::Rust, &root, &[]);
    let _ = std::fs::remove_dir_all(&root);
    if let Err(report) = compare(&go, &rust) {
        panic!("{report}");
    }
}

/// The same comparison with a bearer token configured: this is where the
/// two implementations are known to differ, and the difference is pinned
/// rather than skipped.
#[test]
fn differential_http_auth_parity() {
    if !differential_enabled() {
        return;
    }
    let root = scratch_root("auth");
    let go = run_auth_script(Implementation::Go, &root);
    let rust = run_auth_script(Implementation::Rust, &root);
    let _ = std::fs::remove_dir_all(&root);
    if let Err(report) = compare(&go, &rust) {
        panic!("{report}");
    }
}

/// An idle server must honour a shutdown request and exit.
#[test]
fn differential_graceful_shutdown() {
    if !differential_enabled() {
        return;
    }
    let root = scratch_root("shutdown");
    let go = graceful_shutdown(Implementation::Go, &root);
    let rust = graceful_shutdown(Implementation::Rust, &root);
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(
        go, rust,
        "graceful shutdown differs: go = {go:?} | rust = {rust:?} (status, exited)"
    );
}

/// Startup refusal is part of the observable contract: an invalid host
/// must end the process, not leave a server running.
#[test]
fn differential_startup_refusal() {
    if !differential_enabled() {
        return;
    }
    let root = scratch_root("startup");
    let (go_ok, go_log) = startup_failure(Implementation::Go, &root);
    let (rust_ok, rust_log) = startup_failure(Implementation::Rust, &root);
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        !go_ok,
        "go server accepted an invalid --host and kept running\n{go_log}"
    );
    assert!(
        !rust_ok,
        "rust supervisor accepted an invalid --host and kept running\n{rust_log}"
    );
    assert!(
        !go_log.trim().is_empty(),
        "go server refused the host without explaining why"
    );
    assert!(
        !rust_log.trim().is_empty(),
        "rust supervisor refused the host without explaining why"
    );
}
