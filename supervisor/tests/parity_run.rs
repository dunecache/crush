//! Differential **run-stream** harness: one deterministic model provider, two
//! real servers, the same prompts, and the frames each writes to its event
//! stream compared.
//!
//! # Why a mock provider
//!
//! `parity_sse.rs` compares the event stream's own delivery contract — replay,
//! theme and config events, disconnects. It cannot compare a *run*
//! (`message`, `agent_event`, `tool_progress`, `run_complete`) because that
//! needs a model provider, and neither a real API nor an unreachable host is
//! deterministic. This file adds one: [`MockModel`], a loopback
//! OpenAI-compatible endpoint with canned streams, that both servers reach
//! through the same fixture config (`base_url = http://127.0.0.1:<port>/v1`).
//!
//! The mock picks its behaviour from the **last user turn** of the request it
//! receives (session history is resent every turn, so matching on the whole
//! body would pick a mode from an earlier prompt):
//!
//! * `hello` — content deltas, then `stop`;
//! * `boom` — HTTP 400 with an OpenAI-shaped error body: the run ends on
//!   the first attempt, no backoff clock involved;
//! * `retry` — a rate-limited first attempt (`429`, `Retry-After: 1`), then
//!   a normal stream: the retry path, both sides' attempt bookkeeping;
//! * `tool` — a `read` tool call, then a final answer once the tool result
//!   is in the conversation;
//! * `slow` — deltas spread out, so a cancel can land mid-run.
//!
//! Nothing outside the sandbox is contacted. Production behaviour is
//! unchanged: the mock is only reachable through a config the production
//! provider code already supports (`type: "completions"`, custom `base_url`),
//! and it is started by the test, not by the server.
//!
//! # What is compared
//!
//! * the frames of a successful run on the observing client, in order;
//! * the same run's frames on a second client attached to the same workspace;
//! * a run whose provider refuses the request outright;
//! * a run whose first attempt is rate limited and whose retry succeeds;
//! * a cancelled run (`POST …/agent/sessions/{sid}/cancel`);
//! * what both servers persist afterwards: the session's message list
//!   (roles, finish reasons, text), which is the run's durable record;
//! * that the mock saw the requests both servers are supposed to make.
//!
//! # Normalization, and why it cannot hide a defect
//!
//! Two things cannot agree between two runs: wall-clock timestamps and
//! generated identifiers. Timestamps become `<time>`. Every generated UUID or
//! opaque id becomes `<id:N>` by **first appearance in the compared script** —
//! the same token for the same position, so a missing or extra id still
//! changes the comparison. Frame types, payload types, payload keys, payload
//! values, ordering and frame counts are compared verbatim. Prompt text, model
//! text, error strings, finish reasons and cancellations are all compared.
//!
//! The run id is *supplied* by the script rather than generated, so
//! `run_complete` frames can be selected by it on both sides.
//!
//! # The divergence register
//!
//! Differences that are *known* and pinned on both sides live in
//! [`KNOWN_DIVERGENCES`], each with an id that the ledger's register
//! references. A registered divergence strips exactly the frames it names from
//! both sides, its usage is counted and reported, and an entry that matches
//! nothing fails the run — so a fixed divergence cannot stay in the table as a
//! standing permission. Everything not named there is compared strictly.
//!
//! One registered difference is not a frame at all and therefore has no entry:
//! RUN-6, the auto-continue nudge. Go re-drives a top-level turn that ends on a
//! short narration after tool work (`shouldAutoContinue`,
//! `internal/agent/agent.go`; `AutoContinue: !isSubAgent`,
//! `internal/agent/coordinator.go`) even when the workspace was initialized
//! `interactive: false`, while the supervisor gates the same nudge on its
//! interactive flag. Go re-drives *inside* the run and the supervisor queues a
//! follow-up run, so the two produce different frame streams for the same
//! prompt — the scenarios below therefore report a completion-token count that
//! neither side calls short, and the nudge path stays untested here until that
//! protocol difference is settled in the ledger.

use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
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

const CLIENT_A: &str = "11111111-1111-4111-8111-111111111111";
const CLIENT_B: &str = "22222222-2222-4222-8222-222222222222";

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
        "skipping the Go/Rust run-stream differential suite: {GO_BIN_ENV} is unset \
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
        "crush-run-diff-{label}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("create scratch root");
    root
}

// --- the deterministic model provider ------------------------------------

/// What the mock answers, chosen by the prompt the agent sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MockMode {
    /// Three content deltas, then a normal stop.
    Hello,
    /// HTTP 500 with an OpenAI-shaped error body.
    /// A 4xx the provider refuses outright: no retry, the run ends at once.
    Boom,
    /// A rate-limited first attempt, then a normal stream on the retry.
    Retry,
    /// Deltas spread out, so a cancel can land mid-run.
    Slow,
    /// A tool call, then a final answer once the tool result comes back.
    Tool,
}

impl MockMode {
    fn label(self) -> &'static str {
        match self {
            MockMode::Hello => "hello",
            MockMode::Boom => "boom",
            MockMode::Retry => "retry",
            MockMode::Slow => "slow",
            MockMode::Tool => "tool",
        }
    }
}

/// One request the mock answered, for the "both sides asked for the same
/// thing" assertion.
///
/// `body` is the parsed request body as the server serialized it. The
/// prompt-request differential reads it to compare what each implementation
/// actually sent to the provider; the run-stream differential ignores it.
#[derive(Debug, Clone, PartialEq)]
struct MockCall {
    method: String,
    path: String,
    mode: String,
    body: Value,
}

/// A loopback OpenAI-compatible endpoint serving canned, deterministic
/// streams. Dropped (and its listener woken) when the test ends.
struct MockModel {
    addr: SocketAddr,
    calls: Arc<Mutex<Vec<MockCall>>>,
    stop: Arc<Mutex<bool>>,
}

impl MockModel {
    fn start() -> MockModel {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the mock provider");
        let addr = listener.local_addr().expect("mock addr");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(HashMap::new()));
        let stop = Arc::new(Mutex::new(false));
        let thread_calls = Arc::clone(&calls);
        let thread_attempts = Arc::clone(&attempts);
        let thread_stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if *thread_stop.lock().expect("mock stop flag") {
                    return;
                }
                let Ok(mut stream) = stream else { continue };
                let calls = Arc::clone(&thread_calls);
                let attempts = Arc::clone(&thread_attempts);
                std::thread::spawn(move || {
                    let _ = serve_mock(&mut stream, &calls, &attempts);
                });
            }
        });
        MockModel { addr, calls, stop }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn calls(&self) -> Vec<MockCall> {
        self.calls.lock().expect("mock calls").clone()
    }
}

impl Drop for MockModel {
    fn drop(&mut self) {
        *self.stop.lock().expect("mock stop flag") = true;
        // Wake the accept loop so its thread can observe the flag.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(50));
    }
}

/// The last user turn's text. Session history is sent with every request, so
/// matching on the whole body would select a mode from an earlier prompt; the
/// run under test is always the last user message.
fn last_user_text(body: &Value) -> String {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return String::new();
    };
    for message in messages.iter().rev() {
        if message.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        return match message.get("content") {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join(""),
            _ => String::new(),
        };
    }
    String::new()
}

fn serve_mock(
    stream: &mut TcpStream,
    calls: &Arc<Mutex<Vec<MockCall>>>,
    attempts: &Arc<Mutex<HashMap<String, u32>>>,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut raw = Vec::new();
    let mut chunk = [0u8; 4096];
    // Head first.
    let head_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(()),
            Ok(n) => raw.extend_from_slice(&chunk[..n]),
            Err(_) => return Ok(()),
        }
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default().to_string();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut body = raw[head_end + 4..].to_vec();
    while body.len() < content_length {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
            Err(_) => break,
        }
    }
    let body_text = String::from_utf8_lossy(&body).to_string();

    if !path.ends_with("/chat/completions") {
        // Anything else is a mismatch worth surfacing rather than serving.
        calls.lock().expect("mock calls").push(MockCall {
            method,
            path,
            mode: "unexpected".to_string(),
            body: Value::Null,
        });
        let body = r#"{"error":{"message":"mock: unexpected path","type":"mock_error"}}"#;
        write!(
            stream,
            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )?;
        return Ok(());
    }

    let body_json: Value = serde_json::from_str(&body_text).unwrap_or(Value::Null);
    let prompt = last_user_text(&body_json);
    let mode = if prompt.contains("boom") {
        MockMode::Boom
    } else if prompt.contains("retry") {
        MockMode::Retry
    } else if prompt.contains("slow") {
        MockMode::Slow
    } else if prompt.contains("tool") {
        MockMode::Tool
    } else {
        MockMode::Hello
    };
    // A tool turn needs two answers: the tool call, then the text once the
    // tool's result is in the conversation. The fixture README's only line is
    // the marker, so the second request is recognisable on both sides.
    let tool_turn_complete = body_text.contains("run diff fixture");
    let attempt = {
        let mut attempts = attempts.lock().expect("mock attempts");
        let counter = attempts.entry(mode.label().to_string()).or_insert(0);
        *counter += 1;
        *counter
    };
    let mode_label = match mode {
        MockMode::Tool if tool_turn_complete => "tool-final".to_string(),
        MockMode::Retry if attempt == 1 => "retry-limited".to_string(),
        MockMode::Retry => "retry-answer".to_string(),
        MockMode::Tool => "tool-call".to_string(),
        other => other.label().to_string(),
    };
    calls.lock().expect("mock calls").push(MockCall {
        method,
        path,
        mode: mode_label,
        body: body_json.clone(),
    });

    if mode == MockMode::Boom {
        // A 4xx the provider refuses outright. Retry classification is
        // message-based on both sides (`internal/agent/retry.go`), and
        // nothing here says "rate limit", so the run ends on the first
        // attempt without any backoff clock in the comparison.
        let body = r#"{"error":{"message":"mock provider failure","type":"invalid_request_error","code":"mock_bad_request"}}"#;
        write!(
            stream,
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )?;
        return Ok(());
    }
    if mode == MockMode::Retry && attempt == 1 {
        // One rate-limited attempt: retryable on both sides, with a
        // one-second `Retry-After` so the check does not need the default
        // backoff. The second attempt answers normally.
        let body = r#"{"error":{"message":"mock provider: rate limit exceeded","type":"rate_limit_error","code":"mock_rate_limit"}}"#;
        write!(
            stream,
            "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )?;
        return Ok(());
    }

    // A deterministic OpenAI-style stream.
    let delay = if mode == MockMode::Slow {
        Duration::from_millis(400)
    } else {
        Duration::from_millis(0)
    };
    // `completion_tokens` is what both sides read when deciding whether a
    // finished turn was a short narration (RUN-6): the tool scenario reports a
    // large completion so neither implementation re-drives the turn.
    let text_chunks = |text: &str, completion_tokens: u32| -> Vec<Value> {
        let mut chunks = vec![json!({
            "id": "chatcmpl-mock",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": "diff-model",
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": ""}, "finish_reason": null}]
        })];
        for delta in text.split_inclusive(' ') {
            chunks.push(json!({
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": "diff-model",
                "choices": [{"index": 0, "delta": {"content": delta}, "finish_reason": null}]
            }));
        }
        chunks.push(json!({
            "id": "chatcmpl-mock",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": "diff-model",
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {
                "prompt_tokens": 7,
                "completion_tokens": completion_tokens,
                "total_tokens": 7 + completion_tokens
            }
        }));
        chunks
    };
    let chunks: Vec<Value> = if mode == MockMode::Tool && !tool_turn_complete {
        vec![
            json!({
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": "diff-model",
                "choices": [{
                    "index": 0,
                    "delta": {
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{
                            "index": 0,
                            "id": "call_mock_1",
                            "type": "function",
                            "function": {"name": "read", "arguments": "{\"path\":\"README.md\"}"}
                        }]
                    },
                    "finish_reason": null
                }]
            }),
            json!({
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": 1700000000,
                "model": "diff-model",
                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                "usage": {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}
            }),
        ]
    } else if mode == MockMode::Tool {
        text_chunks("Tool done", 200)
    } else if mode == MockMode::Retry {
        text_chunks("Retried fine", 3)
    } else {
        text_chunks("Hello, world", 3)
    };

    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n"
    )?;
    for chunk in chunks {
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        write!(
            stream,
            "data: {}\n\n",
            serde_json::to_string(&chunk).expect("encode mock chunk")
        )?;
        stream.flush()?;
    }
    write!(stream, "data: [DONE]\n\n")?;
    stream.flush()?;
    Ok(())
}

// --- fixture -------------------------------------------------------------

/// The fixture both implementations load: one custom OpenAI-compatible
/// provider pointing at the mock, and the model selection that uses it.
/// The fixture with the provider's `system_prompt_prefix` set (empty for the
/// run-stream scenarios, which do not look at the provider request). Both
/// implementations read that field, so a run's request shows what each one does
/// with it: Go prepends it as a system message (`agent.go:1168`), the supervisor
/// composes it through `prompt::compose`.
/// The fixture with optional initialize settings: `options.initialize_as` and an
/// `options.prompts.initialize` override file (already written by the caller,
/// which is the only way to know its absolute path).
fn provider_fixture_full(
    base_url: &str,
    system_prompt_prefix: &str,
    initialize_as: Option<&str>,
    initialize_prompt_path: Option<&Path>,
) -> String {
    let prefix = serde_json::to_string(system_prompt_prefix).expect("encode the fixture prefix");
    let initialize = match (initialize_as, initialize_prompt_path) {
        (None, None) => String::new(),
        (as_name, override_path) => {
            let mut fields: Vec<String> = Vec::new();
            if let Some(name) = as_name {
                fields.push(format!(
                    "\"initialize_as\": {}",
                    serde_json::to_string(name).expect("encode initialize_as")
                ));
            }
            if let Some(path) = override_path {
                fields.push(format!(
                    "\"prompts\": {{\"initialize\": {}}}",
                    serde_json::to_string(&path.display().to_string()).expect("encode prompt path")
                ));
            }
            // A leading newline and a trailing comma so the inserted fields sit
            // between `{` and the first fixed option as valid JSON.
            format!("\n    {},\n", fields.join(",\n    "))
        }
    };
    format!(
        r#"{{
  "providers": {{
    "diff": {{
      "name": "Diff Provider",
      "id": "diff",
      "type": "completions",
      "base_url": "{base_url}",
      "api_key": "diff-key",
      "system_prompt_prefix": {prefix},
      "models": [
        {{
          "id": "diff-model",
          "name": "Diff Model",
          "context_window": 8000,
          "default_max_tokens": 1024,
          "pricing": {{ "input": 0, "output": 0 }}
        }}
      ]
    }}
  }},
  "models": {{
    "large": {{ "provider": "diff", "model": "diff-model" }},
    "small": {{ "provider": "diff", "model": "diff-model" }}
  }},
  "permissions": {{
    "allowed_tools": ["read"]
  }},
  "options": {{{initialize}
    "disable_default_providers": true,
    "disable_provider_auto_update": true,
    "disable_metrics": true
  }}
}}"#
    )
}

struct Fixture {
    root: PathBuf,
    /// Consumers of the fixture URL: the mock's port has to reach the config
    /// file both servers read.
    base_url: String,
}

impl Fixture {
    fn build(root: &Path, base_url: &str) -> Fixture {
        Fixture::build_with_prefix(root, base_url, "")
    }

    fn build_with_prefix(root: &Path, base_url: &str, system_prompt_prefix: &str) -> Fixture {
        Fixture::build_initialize(root, base_url, system_prompt_prefix, None, None)
    }

    /// Builds the fixture with initialize settings. `initialize_prompt` is file
    /// *content*: it is written into the data dir and referenced from
    /// `options.prompts.initialize`, which is how both implementations find a
    /// custom initialize prompt.
    fn build_initialize(
        root: &Path,
        base_url: &str,
        system_prompt_prefix: &str,
        initialize_as: Option<&str>,
        initialize_prompt: Option<&str>,
    ) -> Fixture {
        let _ = std::fs::remove_dir_all(root);
        let fixture = Fixture {
            root: root.to_path_buf(),
            base_url: base_url.to_string(),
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
        let override_path = initialize_prompt.map(|content| {
            let path = fixture.root.join("data").join("initialize-override.md");
            std::fs::write(&path, content).expect("write the initialize override prompt");
            path
        });
        std::fs::write(
            fixture.root.join("global-cfg").join("crush.json"),
            provider_fixture_full(
                &fixture.base_url,
                system_prompt_prefix,
                initialize_as,
                override_path.as_deref(),
            ),
        )
        .expect("write the shared provider fixture");
        let project = fixture.project();
        std::fs::create_dir_all(&project).expect("create project dir");
        std::fs::write(project.join("README.md"), "# run diff fixture\n").expect("write README");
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
/// providers and data.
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
        .env_remove("CRUSH_SUPERVISOR_STUB")
        .env_remove("CRUSH_SUPERVISOR_STUB_SCRIPT")
        .env_remove("CRUSH_SUPERVISOR_STUB_DELAY_MS")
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
    /// `(lowercased name, value)`, in the order the server sent them.
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    fn header(&self, name: &str) -> Option<&str> {
        let wanted = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(key, _)| *key == wanted)
            .map(|(_, value)| value.as_str())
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
        .set_read_timeout(Some(Duration::from_secs(60)))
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
    if chunked && !body.is_empty() {
        body = dechunk(&body)?;
    }

    Ok(HttpResponse {
        status,
        headers,
        body,
    })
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
    fn start(
        implementation: Implementation,
        fixture: &Fixture,
        extra_env: &[(&str, &str)],
    ) -> Server {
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

    fn call(&self, method: &str, target: &str, body: Option<Value>) -> Result<HttpResponse, String> {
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

type Frame = Value;

/// An attached event-stream client: incremental reads, chunked-transfer
/// decoding, whole frames only.
struct SseClient {
    stream: TcpStream,
    chunked: bool,
    /// Undecoded chunked-transfer bytes.
    raw: Vec<u8>,
    remaining: usize,
    pending: String,
    status: u16,
    headers: Vec<(String, String)>,
}

impl SseClient {
    fn open(addr: SocketAddr, target: &str) -> Result<SseClient, String> {
        let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
            .map_err(|e| format!("connect {addr}: {e}"))?;
        stream
            .set_read_timeout(Some(Duration::from_millis(200)))
            .map_err(|e| format!("read timeout: {e}"))?;
        let head =
            format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\n\r\n");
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
            raw: Vec::new(),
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

    /// Appends wire bytes and decodes as much chunked framing as is complete.
    ///
    /// Chunk headers and chunk bodies can be split across reads, so the
    /// undecoded tail is kept in `raw` rather than dropped: an earlier
    /// version discarded a partial piece here, which corrupted frames whose
    /// boundaries fell on a read boundary.
    fn feed(&mut self, bytes: &[u8]) {
        if !self.chunked {
            self.pending.push_str(&String::from_utf8_lossy(bytes));
            return;
        }
        self.raw.extend_from_slice(bytes);
        loop {
            if self.remaining == 0 {
                let Some(end) = self.raw.windows(2).position(|w| w == b"\r\n") else {
                    return;
                };
                let header = String::from_utf8_lossy(&self.raw[..end]).to_string();
                let size = usize::from_str_radix(header.split(';').next().unwrap_or("").trim(), 16)
                    .unwrap_or(0);
                self.raw.drain(..end + 2);
                if size == 0 {
                    return;
                }
                self.remaining = size;
            }
            if self.raw.len() < self.remaining + 2 {
                return;
            }
            let body: Vec<u8> = self.raw[..self.remaining].to_vec();
            self.pending.push_str(&String::from_utf8_lossy(&body));
            self.raw.drain(..self.remaining + 2);
            self.remaining = 0;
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

    /// Collects frames until `done` matches the accumulated list, or the
    /// deadline passes. Returns everything read, so a timeout shows what
    /// arrived instead of nothing.
    fn frames_until(
        &mut self,
        within: Duration,
        done: impl Fn(&[Frame]) -> bool,
    ) -> Vec<Frame> {
        let deadline = Instant::now() + within;
        let mut out = Vec::new();
        loop {
            self.drain_frames(&mut out);
            if done(&out) || Instant::now() >= deadline {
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

/// Rewrites the only values that cannot agree between two runs: timestamps,
/// and generated identifiers by first appearance.
struct Normalizer {
    ids: HashMap<String, String>,
    next: usize,
    /// The fixture root, whose absolute path appears in directory and file
    /// metadata and cannot agree between two scratch directories.
    root: String,
}

impl Normalizer {
    fn new(root: &Path) -> Normalizer {
        // `/tmp` is a symlink on some hosts and the servers report resolved
        // paths, so normalize against the resolved spelling.
        let root = std::fs::canonicalize(root)
            .map(|path| path.display().to_string())
            .unwrap_or_else(|_| root.display().to_string());
        Normalizer {
            ids: HashMap::new(),
            next: 0,
            root,
        }
    }

    /// A UUID-shaped or `chatcmpl`-ish value is a generated id.
    fn is_generated_id(value: &str) -> bool {
        if value.len() == 36 {
            let bytes = value.as_bytes();
            let shaped = bytes.iter().enumerate().all(|(i, b)| match i {
                8 | 13 | 18 | 23 => *b == b'-',
                _ => b.is_ascii_hexdigit(),
            });
            if shaped {
                return true;
            }
        }
        false
    }

    fn json(&mut self, value: &Value) -> Value {
        match value {
            Value::String(s) => {
                let root = if self.root.is_empty() || !s.contains(&self.root) {
                    None
                } else {
                    Some(s.replace(&self.root, "<root>"))
                };
                let s = root.as_deref().unwrap_or(s.as_str());
                // A few fields carry encoded JSON (a tool result's
                // `metadata`, for one). Compare that structurally: the
                // object's key order is an encoding detail of whichever map
                // the implementation happened to build, and the fields
                // themselves are what the comparison is about.
                let encoded = if s.starts_with('{') || s.starts_with('[') {
                    serde_json::from_str::<Value>(s).ok()
                } else {
                    None
                };
                if let Some(parsed) = encoded {
                    return self.json(&parsed);
                }
                if !Self::is_generated_id(s) {
                    return Value::String(s.to_string());
                }
                if let Some(existing) = self.ids.get(s) {
                    return Value::String(existing.clone());
                }
                let token = format!("<id:{}>", self.next);
                self.next += 1;
                self.ids.insert(s.to_string(), token.clone());
                Value::String(token)
            }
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

    fn field(&mut self, key: &str, value: &Value) -> Value {
        let is_time = key.ends_with("_at")
            || key.ends_with("_at_ms")
            || key.ends_with("_ms")
            || matches!(key, "time" | "timestamp" | "created" | "retry_next");
        if is_time && matches!(value, Value::Number(_) | Value::String(_)) {
            return json!("<time>");
        }
        self.json(value)
    }
}

/// Collects one run's window: everything up to `run_complete` for `run_id`,
/// then whatever the turn still emits while it settles.
///
/// The terminal's *position* relative to the turn's last message update is not
/// synchronized on either side — Go coalesces streamed message updates on a
/// timer, so its final update can land before or after `run_complete`. The
/// window is therefore stably reordered so `run_complete` sorts last; every
/// other frame keeps its relative order, and the frames themselves are
/// compared verbatim.
fn run_window(client: &mut SseClient, run_id: &str) -> Vec<Frame> {
    let mut frames = client.frames_until(Duration::from_secs(60), |frames| {
        run_complete_for(frames, run_id)
    });
    frames.extend(client.frames(Duration::from_millis(400)));
    frames.sort_by_key(|frame| run_complete_for(std::slice::from_ref(frame), run_id));
    frames
}

// --- the script ----------------------------------------------------------

/// Everything one run of the script observed.
#[derive(Debug, Clone, Default, PartialEq)]
struct Record {
    create_status: u16,
    init_status: u16,
    stream_status: u16,
    stream_content_type: String,
    session_status: u16,
    /// The successful run's frames on client A.
    hello_a: Vec<Frame>,
    /// The same run's frames on client B, attached to the same workspace.
    hello_b: Vec<Frame>,
    /// The frames after a provider that answers 500.
    boom_a: Vec<Frame>,
    /// The frames of a run whose first attempt is rate limited and whose
    /// retry succeeds.
    retry_a: Vec<Frame>,
    /// The frames of a run that calls a tool and then answers.
    tool_a: Vec<Frame>,
    /// The frames after a cancel mid-run.
    cancel_a: Vec<Frame>,
    /// The session's persisted messages after the runs.
    messages: Value,
    /// The distinct behaviours the mock was asked for, sorted. Title
    /// generation runs concurrently on both sides and is not ordered against
    /// the turn's own request, so the comparison is over the set, not the
    /// sequence.
    mock_modes: Vec<String>,
    /// Requests the mock could not serve because they did not target
    /// `/chat/completions`. Must be empty on both sides.
    mock_unexpected: Vec<String>,
}

fn id_of(value: &HttpResponse) -> String {
    value
        .json()
        .and_then(|v| v.get("id").and_then(|id| id.as_str()).map(str::to_string))
        .unwrap_or_default()
}

/// A `run_complete` for `run_id`: Go wraps it as
/// `{"type":"run_complete","payload":{"type":<event>,"payload":{...}}}`
/// (`internal/server/events.go`), and the Rust supervisor mirrors that
/// envelope, so both levels are checked.
fn run_complete_for(frames: &[Frame], run_id: &str) -> bool {
    frames.iter().any(|frame| {
        let outer = frame.get("type").and_then(Value::as_str);
        let inner = frame
            .get("payload")
            .and_then(|p| p.get("type"))
            .and_then(Value::as_str);
        let matches_type = outer == Some("run_complete")
            || inner == Some("run_complete")
            || outer == Some("message") && inner == Some("run_complete");
        let matches_run = frame
            .pointer("/payload/payload/run_id")
            .and_then(Value::as_str)
            == Some(run_id)
            || frame.pointer("/payload/run_id").and_then(Value::as_str) == Some(run_id);
        matches_type && matches_run
    })
}

fn run_script(implementation: Implementation, root: &Path) -> Record {
    let mock = MockModel::start();
    let fixture = Fixture::build(root, &mock.base_url());
    let project = fixture.project().display().to_string();
    let mut server = Server::start(implementation, &fixture, &[]);
    let mut norm = Normalizer::new(&fixture.root);
    let mut record = Record::default();

    let created = server
        .call(
            "POST",
            "/v1/workspaces",
            Some(json!({ "path": project, "client_id": CLIENT_A })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] create workspace: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    record.create_status = created.status;
    let workspace = id_of(&created);
    assert!(
        !workspace.is_empty(),
        "[{}] workspace create returned no id: {}",
        implementation.label(),
        created.text()
    );

    let session = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/sessions"),
            Some(json!({ "title": "run diff session" })),
        )
        .expect("create session");
    record.session_status = session.status;
    let session_id = id_of(&session);
    assert!(
        !session_id.is_empty(),
        "[{}] session create returned no id: {}",
        implementation.label(),
        session.text()
    );

    // The run lifecycle starts with `agent/init`, as a client does.
    let init = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent/init"),
            Some(json!({ "interactive": false })),
        )
        .expect("init agent");
    record.init_status = init.status;

    let mut client_a = SseClient::open(
        server.addr,
        &format!("/v1/workspaces/{workspace}/events?client_id={CLIENT_A}"),
    )
    .unwrap_or_else(|e| {
        panic!(
            "[{}] open client A: {e}\n{}",
            implementation.label(),
            server.logs()
        )
    });
    record.stream_status = client_a.status;
    record.stream_content_type = client_a.header("content-type").unwrap_or("").to_string();

    // A second client on the same workspace, so a run's frames are compared
    // on two observers and not just the one that prompted it.
    let mut client_b = SseClient::open(
        server.addr,
        &format!("/v1/workspaces/{workspace}/events?client_id={CLIENT_B}"),
    )
    .unwrap_or_else(|e| {
        panic!(
            "[{}] open client B: {e}\n{}",
            implementation.label(),
            server.logs()
        )
    });
    // Drain the connect-time replay so it does not land in a run's window.
    let _ = client_a.frames(Duration::from_millis(250));
    let _ = client_b.frames(Duration::from_millis(250));

    // --- a successful run ------------------------------------------------
    let dispatch = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-hello",
                "prompt": "hello",
            })),
        )
        .expect("dispatch hello run");
    assert_eq!(
        dispatch.status,
        202,
        "[{}] dispatch accepted: {} {}",
        implementation.label(),
        dispatch.status,
        dispatch.text()
    );
    record.hello_a = run_window(&mut client_a, "run-hello");
    record.hello_b = run_window(&mut client_b, "run-hello");

    // --- a provider that fails -------------------------------------------
    let boom = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-boom",
                "prompt": "boom",
            })),
        )
        .expect("dispatch boom run");
    assert_eq!(
        boom.status,
        202,
        "[{}] boom accepted: {}",
        implementation.label(),
        boom.text()
    );
    record.boom_a = run_window(&mut client_a, "run-boom");
    let _ = client_b.frames(Duration::from_millis(250));

    // --- a run whose first attempt is rate limited ------------------------
    let retry = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-retry",
                "prompt": "retry",
            })),
        )
        .expect("dispatch retry run");
    assert_eq!(
        retry.status,
        202,
        "[{}] retry accepted: {}",
        implementation.label(),
        retry.text()
    );
    record.retry_a = run_window(&mut client_a, "run-retry");
    let _ = client_b.frames(Duration::from_millis(250));

    // --- a run that calls a tool ------------------------------------------
    let tool = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-tool",
                "prompt": "tool",
            })),
        )
        .expect("dispatch tool run");
    assert_eq!(
        tool.status,
        202,
        "[{}] tool accepted: {}",
        implementation.label(),
        tool.text()
    );
    record.tool_a = run_window(&mut client_a, "run-tool");
    let _ = client_b.frames(Duration::from_millis(250));

    // --- a cancelled run --------------------------------------------------
    let slow = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-cancel",
                "prompt": "slow",
            })),
        )
        .expect("dispatch slow run");
    assert_eq!(
        slow.status,
        202,
        "[{}] slow accepted: {}",
        implementation.label(),
        slow.text()
    );
    std::thread::sleep(Duration::from_millis(600));
    let cancel = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent/sessions/{session_id}/cancel"),
            None,
        )
        .expect("cancel run");
    assert_eq!(
        cancel.status,
        200,
        "[{}] cancel accepted: {} {}",
        implementation.label(),
        cancel.status,
        cancel.text()
    );
    record.cancel_a = run_window(&mut client_a, "run-cancel");
    let _ = client_b.frames(Duration::from_millis(250));

    // --- the durable record ----------------------------------------------
    let messages = server
        .call(
            "GET",
            &format!("/v1/workspaces/{workspace}/sessions/{session_id}/messages"),
            None,
        )
        .expect("list messages");
    record.messages = messages.json().unwrap_or(Value::Null);

    std::thread::sleep(Duration::from_millis(300));
    let mut modes: Vec<String> = mock
        .calls()
        .into_iter()
        .filter(|call| call.mode != "unexpected")
        .map(|call| call.mode)
        .collect();
    modes.sort();
    modes.dedup();
    record.mock_modes = modes;
    record.mock_unexpected = mock
        .calls()
        .into_iter()
        .filter(|call| call.mode == "unexpected")
        .map(|call| format!("{} {}", call.method, call.path))
        .collect();

    drop(client_a);
    drop(client_b);
    server.stop();

    // Normalize last: ids are only known here.
    let bind = |norm: &mut Normalizer, frames: Vec<Frame>| -> Vec<Frame> {
        frames.iter().map(|f| norm.json(f)).collect()
    };
    record.hello_a = bind(&mut norm, record.hello_a);
    record.hello_b = bind(&mut norm, record.hello_b);
    record.boom_a = bind(&mut norm, record.boom_a);
    record.tool_a = bind(&mut norm, record.tool_a);
    record.retry_a = bind(&mut norm, record.retry_a);
    record.cancel_a = bind(&mut norm, record.cancel_a);
    record.messages = norm.json(&record.messages);
    record
}

// --- the divergence register ---------------------------------------------

/// A difference this suite has found between the two servers, keyed to the
/// register in `docs/plans/rust-execution-supervisor.md`. Each entry strips
/// the frames it covers from **both** sides before the strict comparison, and
/// every entry must strip at least one frame: an entry that matches nothing
/// fails the run, so a divergence that is later fixed cannot linger here as
/// dead permission.
///
/// This is deliberately narrow. It cannot hide anything else: a stripped frame
/// is counted and reported, the remaining frames are compared byte-for-byte
/// after normalization, and frames only become strippable by naming the exact
/// condition that produces them.
struct KnownDivergence {
    id: &'static str,
    /// What differs, in one line.
    what: &'static str,
    matches: fn(&Frame) -> bool,
}

/// The type of the *event* an `agent_event` envelope carries.
///
/// The envelope is `{type: "agent_event", payload: {type: "created"|"updated",
/// payload: {type: "agent_finished"|...}}}`: `payload.type` is the
/// created/updated kind, and the notification's own type sits one level
/// deeper, inside the second `payload`.
fn inner_event_type(frame: &Frame) -> Option<&str> {
    frame
        .pointer("/payload/payload/type")
        .and_then(Value::as_str)
}

/// The created/updated kind of an enveloped frame (`payload.type`).
fn envelope_kind(frame: &Frame) -> Option<&str> {
    frame
        .pointer("/payload/type")
        .and_then(Value::as_str)
}

fn is_agent_event(frame: &Frame, wanted: &[&str]) -> bool {
    frame.get("type").and_then(Value::as_str) == Some("agent_event")
        && inner_event_type(frame).is_some_and(|inner| wanted.contains(&inner))
}

/// The divergence register, in one place.
const KNOWN_DIVERGENCES: &[KnownDivergence] = &[
    KnownDivergence {
        id: "RUN-1",
        what: "Go publishes `session` created/updated events during a run; the supervisor publishes none",
        matches: |frame| frame.get("type").and_then(Value::as_str) == Some("session"),
    },
    KnownDivergence {
        id: "RUN-2",
        what: "Go publishes an `agent_event` of type `agent_finished` when a turn ends; the supervisor publishes none, and its position relative to `run_complete` is not synchronized even on the Go side",
        matches: |frame| is_agent_event(frame, &["agent_finished"]),
    },
    KnownDivergence {
        id: "RUN-3",
        what: "Go publishes an `agent_event` of type `error` on a failed turn; the supervisor reports the failure only through the errored `run_complete` and the message's finish part",
        matches: |frame| is_agent_event(frame, &["error", "agent_error"]),
    },
    KnownDivergence {
        id: "RUN-4",
        what: "The retry notification's created/updated pair is published in the opposite order, with the payload split between the two frames differently",
        matches: |frame| is_agent_event(frame, &["agent_retry"]),
    },
    KnownDivergence {
        id: "RUN-5",
        what: "Go publishes a tool call part with an empty `input` as soon as the call streams in, then updates it; the supervisor publishes the part only once complete",
        matches: |frame| {
            frame.get("type").and_then(Value::as_str) == Some("message")
                && frame
                    .pointer("/payload/payload/parts")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part.get("type").and_then(Value::as_str) == Some("tool_call")
                                && part
                                    .get("data")
                                    .and_then(|data| data.get("input"))
                                    .and_then(Value::as_str)
                                    == Some("")
                        })
                    })
        },
    },
    KnownDivergence {
        id: "RUN-7",
        what: "Go coalesces a streaming assistant message's updates on a timer and publishes one settled update (text and finish part together); the supervisor publishes every delta as its own update, so its in-progress updates carry no finish part at all",
        matches: |frame| {
            frame.get("type").and_then(Value::as_str) == Some("message")
                && envelope_kind(frame) == Some("updated")
                && frame
                    .pointer("/payload/payload/role")
                    .and_then(Value::as_str)
                    == Some("assistant")
                && frame
                    .pointer("/payload/payload/parts")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        !parts.iter().any(|part| {
                            part.get("type").and_then(Value::as_str) == Some("finish")
                        })
                    })
        },
    },
];

/// Strips every registered divergence from `frames`: the frames that survive,
/// and how many frames each register entry removed.
fn strip_known(frames: &[Frame], label: &str) -> (Vec<Frame>, Vec<usize>) {
    let mut counts = vec![0usize; KNOWN_DIVERGENCES.len()];
    let remaining: Vec<Frame> = frames
        .iter()
        .filter(|frame| {
            for (index, divergence) in KNOWN_DIVERGENCES.iter().enumerate() {
                if (divergence.matches)(frame) {
                    counts[index] += 1;
                    return false;
                }
            }
            true
        })
        .cloned()
        .collect();
    if std::env::var_os("CRUSH_DIFF_VERBOSE").is_some() {
        for (index, count) in counts.iter().enumerate() {
            eprintln!(
                "{label}: stripped {count} frame(s) for {} ({})",
                KNOWN_DIVERGENCES[index].id, KNOWN_DIVERGENCES[index].what
            );
        }
    }
    (remaining, counts)
}

// --- comparison ----------------------------------------------------------

/// Compares one run's window: strips the registered divergences from both
/// sides, then requires the rest to match frame for frame, in order.
fn compare_frames(
    go: &[Frame],
    rust: &[Frame],
    label: &str,
    used: &mut Vec<(&'static str, usize, usize)>,
    problems: &mut Vec<String>,
) {
    let (go, go_counts) = strip_known(go, &format!("{label}/go"));
    let (rust, rust_counts) = strip_known(rust, &format!("{label}/rust"));
    for (index, divergence) in KNOWN_DIVERGENCES.iter().enumerate() {
        let (go_count, rust_count) = (go_counts[index], rust_counts[index]);
        if go_count != 0 || rust_count != 0 {
            used.push((divergence.id, go_count, rust_count));
        }
    }
    if go.len() != rust.len() {
        problems.push(format!(
            "{label}: frame count go = {} | rust = {} (after stripping registered divergences)",
            go.len(),
            rust.len()
        ));
    }
    for (index, (a, b)) in go.iter().zip(rust.iter()).enumerate() {
        if a != b {
            problems.push(format!("{label}/{index}: go = {a} | rust = {b}"));
        }
    }
}

fn compare(go: &Record, rust: &Record) -> Result<(), String> {
    let mut problems: Vec<String> = Vec::new();
    let mut used: Vec<(&'static str, usize, usize)> = Vec::new();
    if go.create_status != rust.create_status {
        problems.push(format!(
            "create_status: go = {} | rust = {}",
            go.create_status, rust.create_status
        ));
    }
    if go.init_status != rust.init_status {
        problems.push(format!(
            "init_status: go = {} | rust = {}",
            go.init_status, rust.init_status
        ));
    }
    if go.stream_status != rust.stream_status {
        problems.push(format!(
            "stream_status: go = {} | rust = {}",
            go.stream_status, rust.stream_status
        ));
    }
    if go.stream_content_type != rust.stream_content_type {
        problems.push(format!(
            "stream_content_type: go = {:?} | rust = {:?}",
            go.stream_content_type, rust.stream_content_type
        ));
    }
    if go.session_status != rust.session_status {
        problems.push(format!(
            "session_status: go = {} | rust = {}",
            go.session_status, rust.session_status
        ));
    }
    compare_frames(&go.hello_a, &rust.hello_a, "hello_a", &mut used, &mut problems);
    compare_frames(&go.hello_b, &rust.hello_b, "hello_b", &mut used, &mut problems);
    compare_frames(&go.boom_a, &rust.boom_a, "boom_a", &mut used, &mut problems);
    compare_frames(&go.tool_a, &rust.tool_a, "tool_a", &mut used, &mut problems);
    compare_frames(&go.retry_a, &rust.retry_a, "retry_a", &mut used, &mut problems);
    compare_frames(&go.cancel_a, &rust.cancel_a, "cancel_a", &mut used, &mut problems);
    if go.messages != rust.messages {
        problems.push(format!(
            "messages: go = {} | rust = {}",
            go.messages, rust.messages
        ));
    }
    if go.mock_modes != rust.mock_modes {
        problems.push(format!(
            "mock_modes: go = {:?} | rust = {:?}",
            go.mock_modes, rust.mock_modes
        ));
    }
    if go.mock_unexpected != rust.mock_unexpected {
        problems.push(format!(
            "mock_unexpected: go = {:?} | rust = {:?}",
            go.mock_unexpected, rust.mock_unexpected
        ));
    }
    for divergence in KNOWN_DIVERGENCES {
        if !used.iter().any(|(id, _, _)| *id == divergence.id) {
            problems.push(format!(
                "divergence {} ({}) matched no frame on either side: either the two \
                 implementations now agree here, or the run never reached it. Remove the \
                 entry or extend the script; do not leave a stale permission behind.",
                divergence.id, divergence.what
            ));
        }
    }
    let mut register = String::from("registered divergences exercised:\n");
    for (id, go_count, rust_count) in &used {
        register.push_str(&format!("  {id}: go {go_count} frame(s), rust {rust_count}\n"));
    }
    if problems.is_empty() {
        eprintln!("{register}");
        Ok(())
    } else {
        let mut block = format!("Go/Rust run-stream differential found divergences:\n{register}");
        for problem in problems {
            block.push_str(&format!("  {problem}\n"));
        }
        Err(block)
    }
}

#[test]
fn go_and_rust_run_streams_match_against_a_deterministic_provider() {
    if !differential_enabled() {
        return;
    }
    let go = run_script(Implementation::Go, &scratch_root("go"));
    let rust = run_script(Implementation::Rust, &scratch_root("rust"));
    if let Err(problems) = compare(&go, &rust) {
        panic!("{problems}\n--- go record ---\n{go:#?}\n--- rust record ---\n{rust:#?}");
    }
}

// --- prompt-request differential -----------------------------------------
//
// The run-stream differential compares frames. This section compares the other
// end of the same run: the **provider request** each implementation serializes
// and sends. Both servers are real, both reach the same loopback mock through
// the fixture's `base_url`, and the mock records the body it received — so the
// bytes under comparison are the bytes each implementation actually produced,
// not a structure assembled by the test.

/// The prompt both implementations are asked to run. It carries unicode and a
/// newline so a mangled encoding or a truncated message shows up as a
/// difference instead of a silent match.
const PROMPT_TEXT: &str = "hello ünïcode ✓\nsecond line of the prompt";

/// The configured `system_prompt_prefix`. Go prepends it verbatim as a system
/// message (`internal/agent/agent.go:1168`), so byte equality is the
/// requirement, not "both mention it".
const PROMPT_PREFIX: &str = "DIFF-PREFIX-🚀\nprefixed instructions, line two";

/// Known prompt divergences, pinned so neither side can drift silently.
///
/// An entry must still describe reality: the assertions next to it check the
/// exact shape each side produces, so when an implementation changes the test
/// fails and the register has to be updated deliberately instead of the
/// comparison quietly following along.
const KNOWN_PROMPT_DIVERGENCES: &[(&str, &str)] = &[
    (
        "P-D1",
        "Rust composes only the provider prefix as a system message and folds the \
         scaffold (environment, MCP instructions, agent instructions) into the user \
         prompt; Go sends the scaffold as a second system message.",
    ),
    (
        "P-D2",
        "On the title call Go sends the prefix and the title prompt as two separate \
         system messages and the title instruction as the user turn; the supervisor \
         folds prefix, title prompt and instruction into one prompt, because its \
         collection path carries no system channel.",
    ),
    (
        "P-E1",
        "When the configured initialize prompt file cannot be read both sides fail \
         the same operation with the same 500 envelope and the same wrapper chain \
         naming the same path, but the wording after the path differs: Go renders \
         the os.ReadFile error (`open <path>: no such file or directory`, `read \
         <path>: is a directory`), the supervisor its own io::Error (`<path> (No \
         such file or directory (os error 2))`). The divergence shows up both on \
         the workspace create, where Go reads every prompt while building the \
         agent, and on `GET /project/init-prompt`, which both sides read lazily.",
    ),
    (
        "F-Q2",
        "An unknown name in the create-time `prompts` map is rejected by Go \
         (`unknown prompt \"bogus\", expected one of …`, 500) and accepted by the \
         supervisor, which stores the workspace and ignores the key.",
    ),
];

/// One message's text: a string body, or its text parts joined.
fn message_text(message: &Value) -> String {
    match message.get("content") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(""),
        _ => String::new(),
    }
}

fn request_messages(body: &Value) -> Vec<&Value> {
    body.get("messages")
        .and_then(Value::as_array)
        .map(|messages| messages.iter().collect())
        .unwrap_or_default()
}

fn request_roles(body: &Value) -> Vec<String> {
    request_messages(body)
        .iter()
        .map(|message| {
            message
                .get("role")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn system_texts(body: &Value) -> Vec<String> {
    request_messages(body)
        .iter()
        .filter(|message| message.get("role").and_then(Value::as_str) == Some("system"))
        .map(|message| message_text(message))
        .collect()
}

fn all_text(body: &Value) -> String {
    request_messages(body)
        .iter()
        .map(|message| message_text(message))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The first `limit` characters of `text` (never a partial char boundary), for
/// failure messages that would otherwise dump a whole prompt.
fn head(text: &str, limit: usize) -> &str {
    match text.char_indices().nth(limit) {
        Some((index, _)) => &text[..index],
        None => text,
    }
}

fn count_occurrences(haystack: &str, needle: &str) -> usize {
    if needle.is_empty() {
        return 0;
    }
    haystack.matches(needle).count()
}

/// Waits for the provider request that carries tools, i.e. the agent step.
///
/// A server can call the provider before the run's first step: Go generates a
/// session title on the first prompt, and that request has no tools. Selecting
/// by tools picks the step request on both implementations regardless of which
/// of them happens to issue a title request first.
fn wait_for_step_request(mock: &MockModel, label: &str, server: &Server) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let calls = mock.calls();
        if let Some(call) = calls.iter().find(|call| {
            call.body
                .get("tools")
                .and_then(Value::as_array)
                .is_some_and(|tools| !tools.is_empty())
        }) {
            return call.body.clone();
        }
        if Instant::now() >= deadline {
            let observed: Vec<String> = calls
                .iter()
                .map(|call| {
                    format!(
                        "{} {} roles={:?} tools={}",
                        call.method,
                        call.path,
                        request_roles(&call.body),
                        call.body
                            .get("tools")
                            .and_then(Value::as_array)
                            .map(Vec::len)
                            .unwrap_or(0)
                    )
                })
                .collect();
            panic!(
                "[{label}] no provider request carried tools within 30s; observed requests: \
                 {observed:?}\nserver log:\n{}",
                server.logs()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// One live prompt run: the mock (with every request it received) and the
/// server that dispatched the prompt. Both stay alive on return so a test can
/// look for requests that arrive after the first one.
struct PromptRun {
    implementation: Implementation,
    mock: MockModel,
    server: Server,
}

impl PromptRun {
    fn label(&self) -> &'static str {
        self.implementation.label()
    }

    fn bodies(&self) -> Vec<Value> {
        self.mock.calls().into_iter().map(|call| call.body).collect()
    }

    /// Waits for the provider request that carries tools (the agent step) and
    /// returns that request body.
    fn step_request(&self) -> Value {
        wait_for_step_request(&self.mock, self.label(), &self.server)
    }
}

/// Starts a real server, creates a workspace and a session, and dispatches one
/// prompt against the loopback mock provider.
///
/// `session_title` is what the session is created with: `""` leaves the title
/// unset, which is the only state in which the supervisor generates one (Go
/// generates for any first prompt — see `F-Q1` in the migration ledger).
fn start_prompt_run(
    implementation: Implementation,
    root: &Path,
    system_prompt_prefix: &str,
    session_title: &str,
) -> PromptRun {
    let mock = MockModel::start();
    let fixture = Fixture::build_with_prefix(root, &mock.base_url(), system_prompt_prefix);
    let project = fixture.project().display().to_string();
    let server = Server::start(implementation, &fixture, &[]);

    let created = server
        .call(
            "POST",
            "/v1/workspaces",
            Some(json!({ "path": project, "client_id": CLIENT_A })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] create workspace: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    let workspace = id_of(&created);
    assert!(
        !workspace.is_empty(),
        "[{}] workspace create returned no id: {}",
        implementation.label(),
        created.text()
    );

    let session = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/sessions"),
            Some(json!({ "title": session_title })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] create session: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    let session_id = id_of(&session);
    assert!(
        !session_id.is_empty(),
        "[{}] session create returned no id: {}",
        implementation.label(),
        session.text()
    );

    let init = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent/init"),
            Some(json!({ "interactive": false })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] init agent: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    assert!(
        init.status == 200 || init.status == 204,
        "[{}] init agent status {}: {}",
        implementation.label(),
        init.status,
        init.text()
    );

    let dispatch = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-prompt-capture",
                "prompt": PROMPT_TEXT,
            })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] dispatch prompt: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    assert_eq!(
        dispatch.status,
        202,
        "[{}] dispatch accepted: {} {}",
        implementation.label(),
        dispatch.status,
        dispatch.text()
    );

    PromptRun {
        implementation,
        mock,
        server,
    }
}

/// Runs one real server, dispatches one prompt, and returns the body of the
/// step provider request the loopback endpoint received.
///
/// The request is the evidence: it is waited for rather than for the run to
/// finish, so a provider refusal still leaves the request under comparison.
fn capture_prompt_request(
    implementation: Implementation,
    root: &Path,
    system_prompt_prefix: &str,
) -> Value {
    start_prompt_run(
        implementation,
        root,
        system_prompt_prefix,
        "prompt capture",
    )
    .step_request()
}

#[test]
fn go_and_rust_prompt_requests_carry_the_configured_prefix() {
    if !differential_enabled() {
        return;
    }
    let go = capture_prompt_request(
        Implementation::Go,
        &scratch_root("go-prompt-prefix"),
        PROMPT_PREFIX,
    );
    let rust = capture_prompt_request(
        Implementation::Rust,
        &scratch_root("rust-prompt-prefix"),
        PROMPT_PREFIX,
    );

    for (label, body) in [("go", &go), ("rust", &rust)] {
        assert!(
            !request_messages(body).is_empty(),
            "[{label}] the captured request has no messages: {body}"
        );
        assert_eq!(
            request_roles(body).first().map(String::as_str),
            Some("system"),
            "[{label}] a system message must lead the request: {:?}",
            request_roles(body)
        );
        let roles = request_roles(body);
        let first_non_system = roles.iter().position(|role| role != "system");
        if let Some(index) = first_non_system {
            assert!(
                roles[index..].iter().all(|role| role != "system"),
                "[{label}] system messages must precede the transcript, got {roles:?}"
            );
        }
        assert_eq!(
            count_occurrences(&all_text(body), PROMPT_PREFIX),
            1,
            "[{label}] the prefix must appear exactly once (no double-prefixing): {body}"
        );
        assert!(
            last_user_text(body).contains("hello"),
            "[{label}] the run prompt must be the last user turn: {}",
            last_user_text(body)
        );
    }

    let go_systems = system_texts(&go);
    let rust_systems = system_texts(&rust);
    assert_eq!(
        go_systems.first().map(String::as_str),
        Some(PROMPT_PREFIX),
        "go's first system message is the configured prefix verbatim: {go_systems:#?}"
    );
    assert_eq!(
        rust_systems.first().map(String::as_str),
        Some(PROMPT_PREFIX),
        "rust's first system message is the configured prefix verbatim: {rust_systems:#?}"
    );
    assert_eq!(
        go_systems[0], rust_systems[0],
        "the prefix is byte-identical on both sides"
    );

    // P-D1, pinned: exact shapes, not a tolerant comparison.
    assert_eq!(
        go_systems.len(),
        2,
        "P-D1: go sends the prefix and the scaffold as two system messages. If this changed, \
         update KNOWN_PROMPT_DIVERGENCES: {go_systems:#?}"
    );
    assert!(
        go_systems[1].contains("<env>"),
        "P-D1: go's second system message is the scaffold, which carries the <env> block: {go_systems:#?}"
    );
    assert_eq!(
        rust_systems.len(),
        1,
        "P-D1: rust composes only the prefix. If rust started sending the scaffold, \
         remove P-D1: {rust_systems:#?}"
    );
    assert!(
        !rust_systems[0].contains("<env>"),
        "P-D1: rust's system text carries no scaffold: {rust_systems:#?}"
    );
    assert!(
        !KNOWN_PROMPT_DIVERGENCES.is_empty(),
        "the register describes the divergence the assertions above pin"
    );
}

#[test]
fn go_and_rust_prompt_requests_without_a_prefix_keep_the_transcript_intact() {
    if !differential_enabled() {
        return;
    }
    let go = capture_prompt_request(Implementation::Go, &scratch_root("go-prompt-plain"), "");
    let rust = capture_prompt_request(Implementation::Rust, &scratch_root("rust-prompt-plain"), "");

    for (label, body) in [("go", &go), ("rust", &rust)] {
        assert!(
            !request_messages(body).is_empty(),
            "[{label}] the captured request has no messages: {body}"
        );
        assert!(
            last_user_text(body).contains("hello"),
            "[{label}] the run prompt must be the last user turn: {}",
            last_user_text(body)
        );
    }

    // P-D1 without a prefix: Go still sends the scaffold system message, the
    // supervisor composes nothing.
    let go_systems = system_texts(&go);
    let rust_systems = system_texts(&rust);
    assert_eq!(
        go_systems.len(),
        1,
        "P-D1: without a prefix go sends only the scaffold system message: {go_systems:#?}"
    );
    assert!(
        go_systems[0].contains("<env>"),
        "P-D1: go's system message is the scaffold: {go_systems:#?}"
    );
    assert!(
        rust_systems.is_empty(),
        "P-D1: without a prefix the supervisor composes no system section (register update \
         required if this changed): {rust_systems:#?}"
    );
    assert_eq!(
        request_roles(&rust).first().map(String::as_str),
        Some("user"),
        "without a prefix rust's transcript starts on the user turn: {:?}",
        request_roles(&rust)
    );
}

// --- title capture -------------------------------------------------------

/// The lead of the instruction both implementations send as the title *turn*
/// (`internal/agent/agent.go:2201`): the title request is recognisable by it,
/// and it is the only text the two shapes share.
const TITLE_INSTRUCTION_LEAD: &str = "Generate a concise title for the following content:";

/// Waits for the provider request that carries the title instruction.
///
/// The title call is dispatched in the background from the first run and races
/// the step call, so neither "first request" nor "no tools" selects it
/// reliably. The instruction text does, on both implementations, whichever of
/// the two requests happens to arrive first.
fn wait_for_title_request(run: &PromptRun) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let bodies = run.bodies();
        if let Some(body) = bodies.iter().find(|body| {
            body.get("tools")
                .and_then(Value::as_array)
                .is_none_or(|tools| tools.is_empty())
                && last_user_text(body).contains(TITLE_INSTRUCTION_LEAD)
        }) {
            // `body` is `&&Value` here: clone the value, not the reference.
            return (*body).clone();
        }
        if Instant::now() >= deadline {
            let observed: Vec<String> = bodies
                .iter()
                .map(|body| {
                    format!(
                        "roles={:?} tools={} last_user={:?}",
                        request_roles(body),
                        body.get("tools")
                            .and_then(Value::as_array)
                            .map(Vec::len)
                            .unwrap_or(0),
                        head(&last_user_text(body), 60)
                    )
                })
                .collect();
            panic!(
                "[{}] no provider request carried the title instruction within 30s; \
                 observed requests: {observed:?}\nserver log:\n{}",
                run.label(),
                run.server.logs()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The title call, compared on both sides.
///
/// This is `P-D2` pinned exactly: the text the two implementations send is the
/// same, the shape is not. Go puts the prefix and the title prompt in two
/// system messages and the instruction in a user turn; the supervisor folds all
/// three into one prompt. The scenario creates the session with an **empty**
/// title, which is the only state where the supervisor generates a title at all
/// (Go generates one for any session without a user text message yet — `F-Q1`
/// in the ledger); pinning here is what keeps that difference from silently
/// becoming "the supervisor titles sessions too".
#[test]
fn go_and_rust_title_requests_send_the_same_text_in_different_shapes() {
    if !differential_enabled() {
        return;
    }
    let go_run = start_prompt_run(
        Implementation::Go,
        &scratch_root("go-title"),
        PROMPT_PREFIX,
        "",
    );
    let rust_run = start_prompt_run(
        Implementation::Rust,
        &scratch_root("rust-title"),
        PROMPT_PREFIX,
        "",
    );
    let go = wait_for_title_request(&go_run);
    let rust = wait_for_title_request(&rust_run);

    // The turn itself is byte-identical on both sides (Go formats it in
    // `generateTitle`, the supervisor in `generate_title`).
    let instruction = format!(
        "{TITLE_INSTRUCTION_LEAD}\n\n{PROMPT_TEXT}\n <think>\n\n</think>"
    );
    assert_eq!(
        last_user_text(&go),
        instruction,
        "go's title turn is the instruction verbatim: {:?}",
        head(&last_user_text(&go), 120)
    );

    // P-D2: Go's shape, exactly.
    let go_systems = system_texts(&go);
    assert_eq!(
        go_systems.len(),
        2,
        "P-D2: go sends the prefix and the title prompt as two system messages: {go_systems:#?}"
    );
    assert_eq!(
        go_systems[0], PROMPT_PREFIX,
        "P-D2: go's first system message is the configured prefix verbatim: {:?}",
        head(&go_systems[0], 120)
    );
    let title_prompt = go_systems[1]
        .strip_suffix("\n /no_think")
        .unwrap_or_else(|| {
            panic!(
                "P-D2: go's second system message is the title prompt with `\\n /no_think` \
                 appended: {:?}",
                head(&go_systems[1], 120)
            )
        })
        .to_string();
    assert!(
        title_prompt.starts_with("You will generate a short title"),
        "P-D2: go's second system message is the built-in title prompt: {:?}",
        head(&title_prompt, 120)
    );

    // P-D2: the supervisor's shape, exactly — no system channel, everything in
    // the prompt, in Go's order.
    let rust_systems = system_texts(&rust);
    assert!(
        rust_systems.is_empty(),
        "P-D2: the supervisor's collection path carries no system channel: {rust_systems:#?}"
    );
    let rust_text = last_user_text(&rust);
    let expected = format!("{PROMPT_PREFIX}\n\n{title_prompt}\n /no_think\n\n{instruction}");
    assert_eq!(
        rust_text,
        expected,
        "P-D2: the supervisor folds prefix, title prompt and instruction into one prompt. \
         If the two sides now agree on shape, remove P-D2 from KNOWN_PROMPT_DIVERGENCES. \
         got: {:?}",
        head(&rust_text, 200)
    );
    assert_eq!(
        count_occurrences(&rust_text, TITLE_INSTRUCTION_LEAD),
        1,
        "P-D2: the instruction appears once, not once per section: {:?}",
        head(&rust_text, 200)
    );
    assert!(
        !KNOWN_PROMPT_DIVERGENCES.is_empty(),
        "the register describes the divergence the assertions above pin"
    );
}

// --- initialize error cases ----------------------------------------------
//
// The initialize prompt is *data*, but resolving and reading it is behaviour:
// both implementations read the configured file, and Go reads it **inside the
// workspace create** (its eager `app.InitCoderAgent` builds the coordinator,
// `internal/backend/backend.go:560` -> `internal/app/app.go:297` ->
// `internal/agent/coordinator.go:265`), so an unreadable file fails the create
// before a client can even ask for the prompt. Every scenario below boots both
// real servers on isolated fixture roots and compares the actual HTTP answers,
// the persisted state, and whether the provider was touched at all.

/// Go's wrapper chain around a prompt-file read failure at create time
/// (`backend.go:561`, `app.go:298`, `prompts.go:56`).
const INIT_CREATE_PREFIX: &str = "failed to create app workspace: failed to initialize coder \
                                 agent: reading initialize prompt: ";

/// One workspace created with an explicit `prompts` override (or none, when a
/// scenario configures the prompt through the config file instead), plus the
/// loopback mock that proves nothing reached a provider.
struct PromptPathProbe {
    implementation: Implementation,
    workspace: String,
    project: PathBuf,
    /// The fixture's `HOME`, which `isolate` hands both servers.
    home: PathBuf,
    /// The fixture's global config file, which `options.prompts` scenarios edit.
    global_config: PathBuf,
    server: Server,
    mock: MockModel,
}

impl PromptPathProbe {
    /// Boots the fixture and the server. `config_prompts` is applied to the
    /// global config **before** the server starts, so it goes through the same
    /// load-time anchoring (`anchorPromptPaths`) a real config does.
    fn start(
        implementation: Implementation,
        root: &Path,
        config_prompts: Option<(&str, &str)>,
    ) -> PromptPathProbe {
        let mock = MockModel::start();
        let fixture = Fixture::build_with_prefix(root, &mock.base_url(), "");
        let project = fixture.project();
        let global_config = root.join("global-cfg").join("crush.json");
        if let Some((name, value)) = config_prompts {
            let text = std::fs::read_to_string(&global_config).expect("read the fixture config");
            let mut parsed: Value = serde_json::from_str(&text).expect("parse the fixture config");
            parsed["options"]["prompts"][name] = Value::String(value.to_string());
            std::fs::write(
                &global_config,
                serde_json::to_string_pretty(&parsed).expect("encode the fixture config"),
            )
            .expect("write the fixture config");
        }
        let server = Server::start(implementation, &fixture, &[]);
        PromptPathProbe {
            implementation,
            workspace: String::new(),
            project,
            home: root.join("home"),
            global_config,
            server,
            mock,
        }
    }

    fn label(&self) -> &'static str {
        self.implementation.label()
    }

    /// `POST /v1/workspaces`, optionally with Go's `proto.Workspace.Prompts`
    /// override map. Records the workspace id when the create succeeded.
    fn create(&mut self, prompts: Option<Value>) -> HttpResponse {
        let mut body = json!({
            "path": self.project.display().to_string(),
            "client_id": CLIENT_A,
        });
        if let Some(prompts) = prompts {
            body["prompts"] = prompts;
        }
        let created = self
            .server
            .call("POST", "/v1/workspaces", Some(body))
            .unwrap_or_else(|e| {
                panic!(
                    "[{}] create workspace: {e}\n{}",
                    self.label(),
                    self.server.logs()
                )
            });
        if created.status == 200 {
            self.workspace = id_of(&created);
            assert!(
                !self.workspace.is_empty(),
                "[{}] workspace create returned no id: {}",
                self.label(),
                created.text()
            );
        }
        created
    }

    fn get(&self, target: &str) -> HttpResponse {
        self.server.call("GET", target, None).unwrap_or_else(|e| {
            panic!(
                "[{}] GET {target}: {e}\n{}",
                self.label(),
                self.server.logs()
            )
        })
    }

    fn init_prompt(&self) -> HttpResponse {
        self.get(&format!(
            "/v1/workspaces/{}/project/init-prompt",
            self.workspace
        ))
    }

    fn needs_init(&self) -> bool {
        let response = self.get(&format!(
            "/v1/workspaces/{}/project/needs-init",
            self.workspace
        ));
        assert_eq!(
            response.status,
            200,
            "[{}] needs-init: {}",
            self.label(),
            response.text()
        );
        response
            .json()
            .and_then(|body| body.get("needs_init").and_then(Value::as_bool))
            .unwrap_or_else(|| {
                panic!(
                    "[{}] needs-init carried no `needs_init`: {}",
                    self.label(),
                    response.text()
                )
            })
    }

    fn provider_requests(&self) -> usize {
        self.mock.calls().len()
    }
}

/// The prompt text out of a `200` init-prompt answer.
fn init_prompt_text(case: &str, label: &str, response: &HttpResponse) -> String {
    assert_eq!(
        response.status,
        200,
        "[{case}/{label}] init prompt: {}",
        response.text()
    );
    response
        .json()
        .and_then(|body| body.get("prompt").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_else(|| {
            panic!(
                "[{case}/{label}] the answer carried no `prompt`: {}",
                response.text()
            )
        })
}

/// The error envelope both implementations use for a prompt file they cannot
/// read (a Go `proto.Error`, `{"message": …}`, with the JSON content type).
/// Returns the message so a scenario can pin its wording against the register.
fn prompt_file_error(case: &str, label: &str, response: &HttpResponse, status: u16) -> String {
    assert_eq!(
        response.status,
        status,
        "[{case}/{label}] status (body: {})",
        response.text()
    );
    assert!(
        response
            .header("content-type")
            .unwrap_or("")
            .starts_with("application/json"),
        "[{case}/{label}] content type must be JSON, got {:?}",
        response.header("content-type")
    );
    let body = response.json().unwrap_or_else(|| {
        panic!(
            "[{case}/{label}] the error body is not JSON: {}",
            response.text()
        )
    });
    let object = body
        .as_object()
        .unwrap_or_else(|| panic!("[{case}/{label}] the error body is not an object: {body}"));
    assert_eq!(
        object.len(),
        1,
        "[{case}/{label}] the error body carries exactly one field: {body}"
    );
    object
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("[{case}/{label}] the error body carries no message: {body}"))
        .to_string()
}

/// The `io::Error` text a read of `path` produces on this machine, as the
/// supervisor's messages embed it. Deriving it here keeps the per-side pins
/// exact without hard-coding a platform's `strerror` wording.
fn io_detail(path: &Path) -> String {
    std::fs::read(path)
        .expect_err("the fixture path is unreadable")
        .to_string()
}

/// Scenario A: a configured override that does not exist fails the workspace
/// create on both sides, with the same status, shape, prefix and path — and no
/// workspace, run or provider call behind it.
#[test]
fn initialize_prompt_with_a_missing_absolute_path_fails_the_create_on_both_sides() {
    if !differential_enabled() {
        return;
    }
    let mut messages = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-missing-abs"),
        (Implementation::Rust, "rust-init-missing-abs"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let missing = probe.project.join("no-such-init.md");
        let created = probe.create(Some(json!({ "initialize": missing.display().to_string() })));
        let message = prompt_file_error(tag, probe.label(), &created, 500);
        assert!(
            message.starts_with(INIT_CREATE_PREFIX),
            "[{}] go's wrapper chain leads the message: {message:?}",
            probe.label()
        );
        assert!(
            message.contains(&missing.display().to_string()),
            "[{}] the message names the configured path: {message:?}",
            probe.label()
        );
        // A failed create registers nothing: no workspace, no provider call.
        assert!(
            probe.workspace.is_empty(),
            "[{}] a failed create must not register a workspace",
            probe.label()
        );
        assert_eq!(
            probe.provider_requests(),
            0,
            "[{}] resolving the prompt must not call a provider",
            probe.label()
        );
        messages.push((probe.label().to_string(), missing, message));
    }

    let (go_label, go_path, go_message) = &messages[0];
    let (rust_label, rust_path, rust_message) = &messages[1];
    // P-E1, pinned exactly on both sides: the tails differ, everything before
    // them agrees.
    assert_eq!(
        go_message,
        &format!(
            "{INIT_CREATE_PREFIX}open {}: no such file or directory",
            go_path.display()
        ),
        "[{go_label}] P-E1: go renders its os.ReadFile path error"
    );
    assert_eq!(
        rust_message,
        &format!(
            "{INIT_CREATE_PREFIX}{} ({})",
            rust_path.display(),
            io_detail(rust_path)
        ),
        "[{rust_label}] P-E1: the supervisor renders its io::Error"
    );
    assert_ne!(
        go_message, rust_message,
        "P-E1 no longer describes reality: the two sides agree on the wording now, so the \
         register entry and this pin must be removed"
    );
}

/// Scenario B: an override path is used **verbatim** (Go's `promptPath` returns
/// `store.Overrides().Prompts[name]` untouched), so a relative one is not
/// joined onto the workspace on either side.
#[test]
fn initialize_prompt_uses_an_override_path_verbatim() {
    if !differential_enabled() {
        return;
    }
    const RELATIVE: &str = "relative-init.md";
    let mut messages = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-verbatim"),
        (Implementation::Rust, "rust-init-verbatim"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let created = probe.create(Some(json!({ "initialize": RELATIVE })));
        let message = prompt_file_error(tag, probe.label(), &created, 500);
        assert!(
            message.contains(&format!("reading initialize prompt: {RELATIVE}")),
            "[{}] the override is named verbatim: {message:?}",
            probe.label()
        );
        assert!(
            !message.contains(&probe.project.display().to_string()),
            "[{}] an override is not joined onto the workspace: {message:?}",
            probe.label()
        );
        assert_eq!(
            probe.provider_requests(),
            0,
            "[{}] no provider call",
            probe.label()
        );
        messages.push((probe.label().to_string(), message));
    }
    let (go_label, go_message) = &messages[0];
    let (rust_label, rust_message) = &messages[1];
    assert_eq!(
        go_message,
        &format!("{INIT_CREATE_PREFIX}open {RELATIVE}: no such file or directory"),
        "[{go_label}] P-E1: go's verbatim override failure"
    );
    assert_eq!(
        rust_message,
        &format!(
            "{INIT_CREATE_PREFIX}{RELATIVE} ({})",
            io_detail(Path::new(RELATIVE))
        ),
        "[{rust_label}] P-E1: the supervisor's verbatim override failure"
    );
}

/// Scenario C: a config `options.prompts.initialize` entry is the *other*
/// source, and Go resolves it as `SmartJoin(WorkingDir, ExpandPath(path))`
/// (`internal/agent/prompts.go:65-74`). Two cases, both of which must end in
/// the same rendered prompt on both sides:
///
/// - `$HOME/…`, left un-anchored by the loader and expanded at read time;
/// - a relative path, anchored to the config file's own directory by the
///   loader (`anchorPromptPaths`) before either side reads it.
#[test]
fn initialize_prompt_resolves_config_paths_like_go() {
    if !differential_enabled() {
        return;
    }
    const CONTENT: &str = "Config override: write {{.Config.Options.InitializeAs}}.\n";

    // Case 1: `$HOME/home-init.md`, expanded at read time.
    let mut home_prompts = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-home"),
        (Implementation::Rust, "rust-init-home"),
    ] {
        let root = scratch_root(tag);
        let mut probe =
            PromptPathProbe::start(implementation, &root, Some(("initialize", "$HOME/home-init.md")));
        std::fs::write(probe.home.join("home-init.md"), CONTENT).expect("write the $HOME prompt");
        let created = probe.create(None);
        assert_eq!(
            created.status,
            200,
            "[{}] create with a `$HOME` prompt: {}",
            probe.label(),
            created.text()
        );
        let prompt = init_prompt_text(tag, probe.label(), &probe.init_prompt());
        home_prompts.push((probe.label(), prompt, probe.provider_requests()));
    }
    assert_eq!(
        home_prompts[0].1, home_prompts[1].1,
        "the `$HOME` override renders byte-identically"
    );
    assert_eq!(
        home_prompts[0].1.trim_end(),
        "Config override: write AGENTS.md.",
        "the `$HOME` override was rendered, not the built-in prompt"
    );
    for (label, _, requests) in &home_prompts {
        assert_eq!(*requests, 0, "[{label}] resolving the prompt calls no provider");
    }

    // Case 2: a relative config path, anchored to the config file's directory
    // by both loaders (`anchorPromptPaths`) and read from there.
    let mut anchored = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-anchored"),
        (Implementation::Rust, "rust-init-anchored"),
    ] {
        let root = scratch_root(tag);
        let mut probe = PromptPathProbe::start(
            implementation,
            &root,
            Some(("initialize", "anchored-init.md")),
        );
        let written = probe
            .global_config
            .parent()
            .expect("global config dir")
            .join("anchored-init.md");
        std::fs::write(&written, CONTENT).expect("write the anchored prompt");
        let created = probe.create(None);
        assert_eq!(
            created.status,
            200,
            "[{}] create with a relative config prompt: {}",
            probe.label(),
            created.text()
        );
        let prompt = init_prompt_text(tag, probe.label(), &probe.init_prompt());
        anchored.push((probe.label(), prompt));
    }
    assert_eq!(
        anchored[0].1, anchored[1].1,
        "the anchored relative config path renders byte-identically"
    );
    assert_eq!(
        anchored[0].1.trim_end(),
        "Config override: write AGENTS.md.",
        "the anchored relative config path was read, not the built-in prompt"
    );
}

/// Scenario C, a directory where a file is expected: a deterministic unreadable
/// path, and the second shape Go's `os.ReadFile` reports (`read`, not `open`).
#[test]
fn initialize_prompt_pointing_at_a_directory_fails_the_create_on_both_sides() {
    if !differential_enabled() {
        return;
    }
    let mut messages = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-directory"),
        (Implementation::Rust, "rust-init-directory"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let directory = probe.project.display().to_string();
        let created = probe.create(Some(json!({ "initialize": directory })));
        let message = prompt_file_error(tag, probe.label(), &created, 500);
        assert!(
            message.starts_with(INIT_CREATE_PREFIX),
            "[{}] wrapper chain: {message:?}",
            probe.label()
        );
        assert_eq!(
            probe.provider_requests(),
            0,
            "[{}] no provider call",
            probe.label()
        );
        messages.push((probe.label().to_string(), directory, message));
    }
    let (go_label, go_dir, go_message) = &messages[0];
    let (rust_label, rust_dir, rust_message) = &messages[1];
    assert_eq!(
        go_message,
        &format!("{INIT_CREATE_PREFIX}read {go_dir}: is a directory"),
        "[{go_label}] P-E1: go reports a directory read"
    );
    assert_eq!(
        rust_message,
        &format!(
            "{INIT_CREATE_PREFIX}{rust_dir} ({})",
            io_detail(Path::new(rust_dir))
        ),
        "[{rust_label}] P-E1: the supervisor reports a directory read"
    );
}

/// Scenario C, an existing file the process may not read. The assertion is the
/// *comparison*, not a fixed outcome: CI may run as root (where both sides read
/// the file) or as a normal user (where both fail), and either way the two
/// implementations must agree.
#[cfg(unix)]
#[test]
fn initialize_prompt_with_an_unreadable_file_agrees_on_both_sides() {
    use std::os::unix::fs::PermissionsExt;

    if !differential_enabled() {
        return;
    }
    const CONTENT: &str = "Restricted override: write {{.Config.Options.InitializeAs}}.\n";

    let mut runs = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-unreadable"),
        (Implementation::Rust, "rust-init-unreadable"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let path = probe.project.join("restricted-init.md");
        std::fs::write(&path, CONTENT).expect("write the restricted prompt");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000))
            .expect("restrict the prompt file");

        let created = probe.create(Some(json!({ "initialize": path.display().to_string() })));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
            .expect("restore the prompt file permissions");
        assert_eq!(
            probe.provider_requests(),
            0,
            "[{}] no provider call",
            probe.label()
        );

        let (status, prompt, message) = match created.status {
            200 => (
                200,
                init_prompt_text(tag, probe.label(), &probe.init_prompt()),
                String::new(),
            ),
            status => {
                assert!(
                    status >= 500,
                    "[{}] an unreadable prompt must fail loudly, got {status}: {}",
                    probe.label(),
                    created.text()
                );
                (
                    status,
                    String::new(),
                    prompt_file_error(tag, probe.label(), &created, status),
                )
            }
        };
        runs.push((probe.label().to_string(), status, prompt, message));
    }

    let (go_label, go_status, go_prompt, go_message) = &runs[0];
    let (rust_label, rust_status, rust_prompt, rust_message) = &runs[1];
    assert_eq!(
        go_status, rust_status,
        "[{go_label} vs {rust_label}] an unreadable prompt file must agree on both sides \
         (go: {go_message:?}, rust: {rust_message:?})"
    );
    if *go_status == 200 {
        // Enough privilege to read the file: both hand back the same text.
        assert_eq!(
            go_prompt, rust_prompt,
            "when both sides can read the file the prompt is byte-identical"
        );
        assert_eq!(
            go_prompt.trim_end(),
            "Restricted override: write AGENTS.md.",
            "the restricted override was rendered"
        );
    } else {
        assert!(
            go_message.starts_with(INIT_CREATE_PREFIX)
                && rust_message.starts_with(INIT_CREATE_PREFIX),
            "both sides answer the prompt-file wrapper chain (go: {go_message:?}, \
             rust: {rust_message:?})"
        );
    }
}

/// Scenario D, recovery: a failed create leaves nothing behind, the corrected
/// create succeeds, and the initialization then completes end to end — prompt,
/// dispatch, flag, needs-init.
#[test]
fn initialize_prompt_recovers_after_a_failed_create() {
    if !differential_enabled() {
        return;
    }
    const CONTENT: &str = "Recovered override: write {{.Config.Options.InitializeAs}}.\n";

    let mut prompts = Vec::new();
    let mut states = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-recovery"),
        (Implementation::Rust, "rust-init-recovery"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let path = probe.project.join("recovered-init.md");
        let configured = path.display().to_string();

        // 1. The create fails while the file is missing, and registers nothing.
        let failed = probe.create(Some(json!({ "initialize": configured })));
        prompt_file_error(tag, probe.label(), &failed, 500);
        assert!(
            probe.workspace.is_empty(),
            "[{}] a failed create registers no workspace",
            probe.label()
        );

        // 2. The file appears; the same create now succeeds.
        std::fs::write(&path, CONTENT).expect("write the recovered prompt");
        let created = probe.create(Some(json!({ "initialize": configured })));
        assert_eq!(
            created.status,
            200,
            "[{}] the corrected create succeeds: {}",
            probe.label(),
            created.text()
        );
        assert!(
            probe.needs_init(),
            "[{}] the new workspace starts uninitialized",
            probe.label()
        );

        // 3. The prompt is served, and it is a real run.
        let prompt = init_prompt_text(tag, probe.label(), &probe.init_prompt());
        prompts.push((probe.label(), prompt.clone()));

        let session = probe
            .server
            .call(
                "POST",
                &format!("/v1/workspaces/{}/sessions", probe.workspace),
                Some(json!({ "title": "" })),
            )
            .unwrap_or_else(|e| {
                panic!(
                    "[{}] create session: {e}\n{}",
                    probe.label(),
                    probe.server.logs()
                )
            });
        assert_eq!(
            session.status,
            200,
            "[{}] session create: {}",
            probe.label(),
            session.text()
        );
        let session_id = id_of(&session);
        assert!(!session_id.is_empty(), "[{}] session id", probe.label());
        let init_agent = probe
            .server
            .call(
                "POST",
                &format!("/v1/workspaces/{}/agent/init", probe.workspace),
                Some(json!({ "interactive": false })),
            )
            .unwrap_or_else(|e| {
                panic!(
                    "[{}] agent init: {e}\n{}",
                    probe.label(),
                    probe.server.logs()
                )
            });
        assert!(
            init_agent.status == 200 || init_agent.status == 204,
            "[{}] agent init status {}: {}",
            probe.label(),
            init_agent.status,
            init_agent.text()
        );
        let dispatch = probe
            .server
            .call(
                "POST",
                &format!("/v1/workspaces/{}/agent", probe.workspace),
                Some(json!({
                    "session_id": session_id,
                    "run_id": "run-initialize-recovery",
                    "prompt": prompt,
                })),
            )
            .unwrap_or_else(|e| {
                panic!(
                    "[{}] dispatch the recovered prompt: {e}\n{}",
                    probe.label(),
                    probe.server.logs()
                )
            });
        assert_eq!(
            dispatch.status,
            202,
            "[{}] the recovered prompt is dispatched: {}",
            probe.label(),
            dispatch.text()
        );

        // 4. The persistence transition (Go `MarkProjectInitialized`).
        let marked = probe
            .server
            .call(
                "POST",
                &format!("/v1/workspaces/{}/project/init", probe.workspace),
                Some(json!({})),
            )
            .unwrap_or_else(|e| {
                panic!(
                    "[{}] project init: {e}\n{}",
                    probe.label(),
                    probe.server.logs()
                )
            });
        assert_eq!(
            marked.status,
            200,
            "[{}] project init: {}",
            probe.label(),
            marked.text()
        );
        assert!(
            !probe.needs_init(),
            "[{}] the flag file the route writes is what needs-init reads",
            probe.label()
        );
        states.push(probe.label());
    }

    assert_eq!(
        prompts[0].1, prompts[1].1,
        "the recovered prompt is byte-identical on both sides"
    );
    assert_eq!(
        prompts[0].1.trim_end(),
        "Recovered override: write AGENTS.md.",
        "the recovered prompt is the configured override"
    );
    assert_eq!(states, ["go", "rust"], "both sides completed the transition");
}

/// The prompt is read *lazily* on both sides: Go's create-time read only builds
/// the agent, while `GET /project/init-prompt` re-reads the file
/// (`initializePrompt` -> `agent.InitializePrompt` -> `loadPrompt` ->
/// `promptText`). A file deleted after the create therefore fails the request
/// with the same envelope and wrapper chain on both sides, and writing it back
/// recovers the same workspace without another create.
#[test]
fn initialize_prompt_fails_the_request_when_the_file_disappears_after_create() {
    if !differential_enabled() {
        return;
    }
    const CONTENT: &str = "Late override: write {{.Config.Options.InitializeAs}}.\n";

    let mut messages = Vec::new();
    let mut recovered = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-vanished"),
        (Implementation::Rust, "rust-init-vanished"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let path = probe.project.join("vanishing-init.md");
        std::fs::write(&path, CONTENT).expect("write the prompt");
        let configured = path.display().to_string();
        let created = probe.create(Some(json!({ "initialize": configured })));
        assert_eq!(
            created.status,
            200,
            "[{}] create with a readable prompt: {}",
            probe.label(),
            created.text()
        );
        assert_eq!(
            init_prompt_text(tag, probe.label(), &probe.init_prompt()).trim_end(),
            "Late override: write AGENTS.md.",
            "[{}] the override is served while it exists",
            probe.label()
        );

        // The file goes away: the request now fails, and says so the way each
        // side words a read error (P-E1).
        std::fs::remove_file(&path).expect("remove the prompt");
        let missing = probe.init_prompt();
        let message = prompt_file_error(tag, probe.label(), &missing, 500);
        assert!(
            message.starts_with("reading initialize prompt: "),
            "[{}] the request-time read is not wrapped in the create chain: {message:?}",
            probe.label()
        );
        assert!(
            !message.contains("failed to create app workspace"),
            "[{}] the create already succeeded: {message:?}",
            probe.label()
        );
        assert_eq!(
            probe.provider_requests(),
            0,
            "[{}] a failed prompt read calls no provider",
            probe.label()
        );
        assert!(
            probe.needs_init(),
            "[{}] a failed prompt read leaves the workspace uninitialized",
            probe.label()
        );
        messages.push((probe.label().to_string(), configured, message));

        // Writing it back recovers the same workspace, no new create.
        std::fs::write(&path, CONTENT).expect("restore the prompt");
        recovered.push((
            probe.label(),
            init_prompt_text(tag, probe.label(), &probe.init_prompt()),
        ));
    }

    let (go_label, go_path, go_message) = &messages[0];
    let (rust_label, rust_path, rust_message) = &messages[1];
    assert_eq!(
        go_message,
        &format!("reading initialize prompt: open {go_path}: no such file or directory"),
        "[{go_label}] P-E1 at request time: go's os.ReadFile error"
    );
    assert_eq!(
        rust_message,
        &format!(
            "reading initialize prompt: {rust_path} ({})",
            io_detail(Path::new(rust_path))
        ),
        "[{rust_label}] P-E1 at request time: the supervisor's io::Error"
    );
    assert_eq!(
        recovered[0].1, recovered[1].1,
        "the recovered prompt is byte-identical on both sides"
    );
    assert_eq!(
        recovered[0].1.trim_end(),
        "Late override: write AGENTS.md.",
        "the same workspace recovered without a new create"
    );
}

/// Scenario C, invalid configuration: an unknown name in the create-time
/// `prompts` map. Registered as `F-Q2` — Go rejects the create, the supervisor
/// accepts it and ignores the unknown key — so the pin fails if either side
/// changes.
#[test]
fn workspace_create_with_an_unknown_prompt_name_is_registered_as_a_divergence() {
    if !differential_enabled() {
        return;
    }
    let mut responses = Vec::new();
    for (implementation, tag) in [
        (Implementation::Go, "go-init-unknown-name"),
        (Implementation::Rust, "rust-init-unknown-name"),
    ] {
        let mut probe = PromptPathProbe::start(implementation, &scratch_root(tag), None);
        let created = probe.create(Some(json!({ "bogus": "/nowhere.md" })));
        responses.push((probe.label().to_string(), created));
    }
    let (go_label, go) = &responses[0];
    let (rust_label, rust) = &responses[1];

    // F-Q2: Go validates the names (`config.ValidatePromptNames` on the create
    // path) and answers the generic 500 envelope; the supervisor accepts the
    // workspace and drops the unknown key.
    assert_eq!(
        go.status, 500,
        "[{go_label}] F-Q2: go rejects an unknown prompt name: {}",
        go.text()
    );
    assert_eq!(
        rust.status, 200,
        "[{rust_label}] F-Q2: the supervisor accepts it (register update required if this \
         changed): {}",
        rust.text()
    );
    let message = prompt_file_error("unknown-name", go_label, go, 500);
    assert_eq!(
        message,
        "unknown prompt \"bogus\", expected one of coder, task, plan, summary, title, initialize",
        "F-Q2: go's create-time validation message"
    );
    assert_ne!(
        go.status, rust.status,
        "F-Q2 no longer describes reality: both sides reject the name now, so the register \
         entry and this pin must be removed"
    );
}

// --- initialize capture --------------------------------------------------
//
// Initialize is its own behaviour: the prompt is *data* the client fetches
// (`GET .../project/init-prompt`) and then dispatches as an ordinary run. So the
// contract has two halves, and both are compared here: the rendered prompt text
// (byte for byte) and the provider request the dispatched run produces.

/// The result of one initialize capture: the rendered prompt both servers hand a
/// client, and the first provider request of the run that prompt started.
struct InitCapture {
    prompt: String,
    request: Value,
}

fn capture_initialize_run(
    implementation: Implementation,
    root: &Path,
    initialize_as: Option<&str>,
    override_prompt: Option<&str>,
) -> InitCapture {
    let mock = MockModel::start();
    let fixture =
        Fixture::build_initialize(root, &mock.base_url(), "", initialize_as, override_prompt);
    let project = fixture.project().display().to_string();
    let server = Server::start(implementation, &fixture, &[]);

    let created = server
        .call(
            "POST",
            "/v1/workspaces",
            Some(json!({ "path": project, "client_id": CLIENT_A })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] create workspace: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    let workspace = id_of(&created);
    assert!(
        !workspace.is_empty(),
        "[{}] workspace create returned no id: {}",
        implementation.label(),
        created.text()
    );

    let prompt_response = server
        .call(
            "GET",
            &format!("/v1/workspaces/{workspace}/project/init-prompt"),
            None,
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] project init prompt: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    assert_eq!(
        prompt_response.status,
        200,
        "[{}] init prompt status {}: {}",
        implementation.label(),
        prompt_response.status,
        prompt_response.text()
    );
    let prompt = prompt_response
        .json()
        .and_then(|body| body.get("prompt").and_then(Value::as_str).map(str::to_string))
        .unwrap_or_else(|| {
            panic!(
                "[{}] init prompt response carried no `prompt` field: {}",
                implementation.label(),
                prompt_response.text()
            )
        });

    let session = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/sessions"),
            Some(json!({ "title": "initialize capture" })),
        )
        .unwrap_or_else(|e| {
            panic!(
                "[{}] create session: {e}\n{}",
                implementation.label(),
                server.logs()
            )
        });
    let session_id = id_of(&session);
    assert!(
        !session_id.is_empty(),
        "[{}] session create returned no id: {}",
        implementation.label(),
        session.text()
    );

    let init = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent/init"),
            Some(json!({ "interactive": false })),
        )
        .unwrap_or_else(|e| {
            panic!("[{}] init agent: {e}\n{}", implementation.label(), server.logs())
        });
    assert!(
        init.status == 200 || init.status == 204,
        "[{}] init agent status {}: {}",
        implementation.label(),
        init.status,
        init.text()
    );

    // Initialize is an ordinary run once the client has the prompt.
    let dispatch = server
        .call(
            "POST",
            &format!("/v1/workspaces/{workspace}/agent"),
            Some(json!({
                "session_id": session_id,
                "run_id": "run-initialize-capture",
                "prompt": prompt,
            })),
        )
        .unwrap_or_else(|e| {
            panic!("[{}] dispatch initialize: {e}\n{}", implementation.label(), server.logs())
        });
    assert_eq!(
        dispatch.status,
        202,
        "[{}] initialize dispatch accepted: {} {}",
        implementation.label(),
        dispatch.status,
        dispatch.text()
    );

    InitCapture {
        prompt,
        request: wait_for_step_request(&mock, implementation.label(), &server),
    }
}

/// The shared assertions for an initialize scenario: the prompts agree byte for
/// byte, the prompt is a rendered template (no action left over) and the run the
/// prompt starts keeps the P-D1 shape.
fn assert_initialize_parity(
    case: &str,
    go: &InitCapture,
    rust: &InitCapture,
    expected_name: &str,
) {
    assert!(!go.prompt.is_empty(), "[{case}] go rendered an empty init prompt");
    assert_eq!(
        go.prompt, rust.prompt,
        "[{case}] the rendered initialize prompt must be identical byte for byte"
    );
    assert!(
        go.prompt.contains(expected_name),
        "[{case}] the prompt names the configured context file {expected_name}: {}",
        head(&go.prompt, 240)
    );
    assert!(
        !rust.prompt.contains("{{.Config.Options.InitializeAs}}"),
        "[{case}] the template action is substituted in rust"
    );

    // The dispatched prompt is the one under comparison, so the marker is taken
    // from the captured prompt rather than from a built-in phrase: a custom
    // override does not contain the built-in wording.
    let marker = head(&go.prompt, 40).to_string();
    assert!(
        !marker.trim().is_empty(),
        "[{case}] the captured initialize prompt has no text to dispatch"
    );
    for (label, capture) in [("go", go), ("rust", rust)] {
        assert!(
            last_user_text(&capture.request).contains(&marker),
            "[{label}] the initialize prompt is the run's last user turn: {}",
            head(&last_user_text(&capture.request), 160)
        );
    }
    let go_systems = system_texts(&go.request);
    let rust_systems = system_texts(&rust.request);
    assert_eq!(
        go_systems.len(),
        1,
        "[{case}] P-D1: no prefix configured, so go sends only the scaffold: {go_systems:#?}"
    );
    assert!(
        go_systems[0].contains("<env>"),
        "[{case}] P-D1: go's system message is the scaffold: {go_systems:#?}"
    );
    assert!(
        rust_systems.is_empty(),
        "[{case}] P-D1: the supervisor composes no section without a prefix: {rust_systems:#?}"
    );
}

#[test]
fn initialize_prompt_and_run_match_with_the_default_settings() {
    if !differential_enabled() {
        return;
    }
    let go = capture_initialize_run(Implementation::Go, &scratch_root("go-init"), None, None);
    let rust = capture_initialize_run(Implementation::Rust, &scratch_root("rust-init"), None, None);
    // The default is Go's `defaultInitializeAs` (`internal/config/config.go:30`).
    assert_initialize_parity("default", &go, &rust, "AGENTS.md");
}

#[test]
fn initialize_prompt_and_run_match_with_a_configured_context_file() {
    if !differential_enabled() {
        return;
    }
    let go = capture_initialize_run(
        Implementation::Go,
        &scratch_root("go-init-as"),
        Some("docs/LLMs.md"),
        None,
    );
    let rust = capture_initialize_run(
        Implementation::Rust,
        &scratch_root("rust-init-as"),
        Some("docs/LLMs.md"),
        None,
    );
    assert_initialize_parity("initialize_as", &go, &rust, "docs/LLMs.md");
}

#[test]
fn initialize_prompt_and_run_match_with_a_custom_override_prompt() {
    if !differential_enabled() {
        return;
    }
    // Only the documented action is used, so Go's template engine and the
    // supervisor's substitution must agree on the rendered text.
    let override_prompt = "Custom initialize: write {{.Config.Options.InitializeAs}} now.\n";
    let go = capture_initialize_run(
        Implementation::Go,
        &scratch_root("go-init-override"),
        None,
        Some(override_prompt),
    );
    let rust = capture_initialize_run(
        Implementation::Rust,
        &scratch_root("rust-init-override"),
        None,
        Some(override_prompt),
    );
    assert!(
        go.prompt.starts_with("Custom initialize: write AGENTS.md now."),
        "the override file replaces the built-in template: {}",
        head(&go.prompt, 160)
    );
    assert_initialize_parity("override", &go, &rust, "AGENTS.md");
}
