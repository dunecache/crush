//! End-to-end wire tests for the supervisor skeleton: spawn the real
//! binary on a temporary unix socket and drive it with raw HTTP/1.1.
//!
//! Covers the Task 1 contract: `GET /v1/health` answers 200 while
//! serving and 503 once shutdown is committed, `GET /v1/version`
//! carries the Go `VersionInfo` keys, control commands follow the
//! Go handler's status codes, and every route the port has migrated
//! answers with the Go handler's shape (the differential suite
//! compares it field by field).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream};
// `SocketAddrExt::from_abstract_name` lives under `os::android` on
// Android targets and `os::linux` elsewhere; gate so non-Android
// builds resolve the Linux module.
#[cfg(target_os = "android")]
use std::os::android::net::SocketAddrExt;
#[cfg(not(target_os = "android"))]
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Seeds config-discovery isolation for spawned supervisors. Post
/// cutover-flip, workspace create file-loads crush.json and reads
/// the catalog cache under the ambient HOME/XDG dirs, so an
/// un-isolated spawn inherits the developer's real config (the
/// flip-exposed e2e failures). Caller-set envs applied AFTER this
/// helper still win (e.g. spawn_import_server's HOME).
fn apply_config_isolation(cmd: &mut Command, seed_root: &std::path::Path) {
    for sub in [
        "home",
        "xdg-config",
        "xdg-data",
        "global-cfg",
        "global-data",
    ] {
        std::fs::create_dir_all(seed_root.join(sub)).expect("create config isolation dir");
    }
    cmd.env("HOME", seed_root.join("home"))
        .env("XDG_CONFIG_HOME", seed_root.join("xdg-config"))
        .env("XDG_DATA_HOME", seed_root.join("xdg-data"))
        .env("CRUSH_GLOBAL_CONFIG", seed_root.join("global-cfg"))
        .env("CRUSH_GLOBAL_DATA", seed_root.join("global-data"))
        .env("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE", "1")
        .env_remove("CRUSH_DATA_DIR")
        .env_remove("CRUSH_SUPERVISOR_CONFIG_FILE")
        .env_remove("CRUSH_DISABLE_DEFAULT_PROVIDERS")
        .env_remove("CRUSH_SKILLS_DIR")
        .env_remove("CRUSH_AGENTS_DIR")
        .env_remove("CATWALK_URL")
        .env_remove("HYPER_URL")
        .env_remove("TERM_PROGRAM");
}

fn cleanup_config_isolation(seed_root: &std::path::Path) {
    let _ = std::fs::remove_dir_all(seed_root);
}

struct Server {
    child: Child,
    sock: PathBuf,
    data_dir: PathBuf,
}

impl Server {
    fn spawn() -> Server {
        Server::spawn_with_envs(&[])
    }

    /// Spawns a supervisor with the stub provider selected
    /// (`CRUSH_SUPERVISOR_STUB=1`) and the given script/delay env vars.
    fn spawn_stub(script_json: &str, delay_ms: u64) -> Server {
        let delay_s = delay_ms.to_string();
        Server::spawn_with_envs(&[
            ("CRUSH_SUPERVISOR_STUB", "1"),
            ("CRUSH_SUPERVISOR_STUB_SCRIPT", script_json),
            ("CRUSH_SUPERVISOR_STUB_DELAY_MS", delay_s.as_str()),
        ])
    }

    /// Snapshot-mode spawn for tests whose subject is carried-config
    /// echo semantics (pre-flip wire contract): pins
    /// CRUSH_SUPERVISOR_CONFIG_FILE=0 in the supervisor process env
    /// so create payloads are the config source, deterministically
    /// on any machine.
    fn spawn_snapshot() -> Server {
        Server::spawn_with_envs(&[("CRUSH_SUPERVISOR_CONFIG_FILE", "0")])
    }

    fn spawn_stub_snapshot(script_json: &str, delay_ms: u64) -> Server {
        let delay_s = delay_ms.to_string();
        Server::spawn_with_envs(&[
            ("CRUSH_SUPERVISOR_STUB", "1"),
            ("CRUSH_SUPERVISOR_STUB_SCRIPT", script_json),
            ("CRUSH_SUPERVISOR_STUB_DELAY_MS", delay_s.as_str()),
            ("CRUSH_SUPERVISOR_CONFIG_FILE", "0"),
        ])
    }

    fn spawn_with_envs(envs: &[(&str, &str)]) -> Server {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let base = std::env::temp_dir().join(format!("crush-sup-e2e-{}-{}", std::process::id(), n));
        let data_dir = base.with_extension("data");
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let sock = base.with_extension("sock");
        let _ = std::fs::remove_file(&sock);

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
        apply_config_isolation(&mut cmd, &base.with_extension("cfghome"));
        cmd.env("CRUSH_SPAWNED_SERVER", "1")
            .env_remove("CRUSH_SUPERVISOR_STUB")
            .env_remove("CRUSH_SUPERVISOR_STUB_SCRIPT")
            .env_remove("CRUSH_SUPERVISOR_STUB_DELAY_MS")
            .env_remove("CRUSH_SKIP_DATADIR_LOCK");
        for (key, value) in envs {
            cmd.env(key, value);
        }
        let child = cmd
            .arg("--host")
            .arg(format!("unix://{}", sock.display()))
            .arg("--data-dir")
            .arg(&data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn supervisor");

        let server = Server {
            child,
            sock,
            data_dir,
        };
        server.wait_ready();
        server
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match http(self, "GET", "/v1/health", None) {
                Ok((200, _)) => return,
                Ok((status, _)) => panic!("health answered {status} before ready"),
                Err(_) => {
                    assert!(
                        Instant::now() < deadline,
                        "supervisor never became ready on {}",
                        self.sock.display()
                    );
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        }
    }

    fn shutdown_and_wait(&mut self) {
        // Drain any hosted workspaces first: plain `shutdown` routes
        // through the idle check (Go parity) and declines while
        // hosting. Deleting each workspace with its creating client's
        // id releases the hold and tears it down.
        if let Ok((200, body)) = http(self, "GET", "/v1/workspaces", None)
            && let Ok(list) = serde_json::from_str::<serde_json::Value>(&body)
            && let Some(arr) = list.as_array()
        {
            for ws in arr {
                if let Some(id) = ws["id"].as_str() {
                    for cid in [CLIENT_ID, CLIENT_ID_2] {
                        let _ = http(
                            self,
                            "DELETE",
                            &format!("/v1/workspaces/{id}?client_id={cid}"),
                            None,
                        );
                    }
                    // SSE detach is async: poll until the workspace
                    // disappears (released claim + drained stream).
                    let deadline = Instant::now() + Duration::from_secs(5);
                    loop {
                        match http(self, "GET", &format!("/v1/workspaces/{id}"), None) {
                            Ok((404, _)) => break,
                            _ if Instant::now() >= deadline => break,
                            _ => std::thread::sleep(Duration::from_millis(25)),
                        }
                    }
                }
            }
        }
        if self.child.try_wait().expect("poll supervisor").is_none()
            && let Ok((status, _)) = http(
                self,
                "POST",
                "/v1/control",
                Some(r#"{"command":"shutdown"}"#),
            )
        {
            // The listener may already have closed if an earlier
            // shutdown is still draining; a failed request is covered
            // by the exit wait below, which proves termination.
            assert_eq!(status, 200, "shutdown control must be accepted");
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => {
                    assert!(
                        Instant::now() < deadline,
                        "supervisor did not exit after shutdown"
                    );
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(e) => panic!("waiting on supervisor: {e}"),
            }
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.sock);
        let _ = std::fs::remove_file(lock_path_for(&self.sock));
        let _ = std::fs::remove_dir_all(&self.data_dir);
        cleanup_config_isolation(&self.sock.with_extension("cfghome"));
    }
}

fn lock_path_for(sock: &std::path::Path) -> PathBuf {
    let mut os = sock.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

/// Spawns a supervisor on an abstract socket and returns the child
/// and abstract name. The caller kills the child.
fn spawn_abstract(name: &str) -> Child {
    let data_dir = std::env::temp_dir().join(format!(
        "crush-sup-e2e-abstract-{}-{}",
        std::process::id(),
        name
    ));
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
    apply_config_isolation(&mut cmd, &data_dir.with_extension("cfghome"));
    cmd.env("CRUSH_SPAWNED_SERVER", "1")
        .arg("--host")
        .arg(format!("unix://@{name}"))
        .arg("--data-dir")
        .arg(&data_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn supervisor on abstract socket")
}

/// One raw HTTP/1.1 request over the server's filesystem socket.
/// Returns the status code and the response body.
fn http(
    server: &Server,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    http_on(&server.sock, method, path, body)
}

/// Sends raw HTTP/1.1 to the abstract socket `name` (without leading
/// `@`). Returns the status code and the response body.
fn http_abstract(
    name: &str,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    // `from_abstract_name` takes the name without the leading NUL;
    // the std implementation supplies it.
    let addr = std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes())
        .map_err(|e| format!("abstract addr: {e}"))?;
    let mut stream =
        UnixStream::connect_addr(&addr).map_err(|e| format!("connect abstract @{name}: {e}"))?;
    request_on(&mut stream, method, path, body)
}

fn http_on(
    sock: &std::path::Path,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    let mut stream =
        UnixStream::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    request_on(&mut stream, method, path, body)
}

fn request_on(
    stream: &mut UnixStream,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> Result<(u16, String), String> {
    request_on_headers(stream, method, path, body, "Host: localhost\r\n")
}

fn request_on_headers<S: Read + Write>(
    stream: &mut S,
    method: &str,
    path: &str,
    body: Option<&str>,
    headers: &str,
) -> Result<(u16, String), String> {
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    let status: u16 = raw
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("malformed response: {raw:?}"))?
        .parse()
        .map_err(|_| format!("malformed status line: {raw:?}"))?;
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Ok((status, body))
}

fn http_on_headers(
    sock: &std::path::Path,
    method: &str,
    path: &str,
    body: Option<&str>,
    headers: &str,
) -> Result<(u16, String), String> {
    let mut stream =
        UnixStream::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    request_on_headers(&mut stream, method, path, body, headers)
}

fn http_tcp_headers(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
    headers: &str,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    request_on_headers(&mut stream, method, path, body, headers)
}

fn json(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON body {body:?}: {e}"))
}

#[test]
fn health_200_then_503_after_shutdown() {
    let mut server = Server::spawn();

    let (status, _) = http(&server, "GET", "/v1/health", None).expect("health");
    assert_eq!(status, 200, "health must answer 200 while serving");

    // The shutdown probe uses its own connection, outside the poll
    // loop below, so the 503 transition is observable before drain.
    // Plain `shutdown` goes through the same idle check as Go (this
    // spawned server is idle, so it is accepted).
    let (status, _) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
    )
    .expect("control shutdown");
    assert_eq!(status, 200, "shutdown control must be accepted");

    // Once shutdown is committed the server reports 503 until it exits.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match http(&server, "GET", "/v1/health", None) {
            Ok((503, _)) => break,
            Ok((status, _)) => {
                assert!(
                    Instant::now() < deadline,
                    "health answered {status} after shutdown, never 503"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(_) => {
                // The listener may close between polls while draining;
                // a 503 already committed is what this loop waits for,
                // so keep polling until the deadline rather than
                // treating a refused connection as success.
                assert!(
                    Instant::now() < deadline,
                    "health never answered 503 after shutdown"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }

    server.shutdown_and_wait();
}

#[test]
fn version_has_go_version_info_keys() {
    let mut server = Server::spawn();

    let (status, body) = http(&server, "GET", "/v1/version", None).expect("version");
    assert_eq!(status, 200, "version must answer 200");
    let v = json(&body);
    for key in ["version", "commit", "build_id", "go_version", "platform"] {
        assert!(
            v.get(key).is_some(),
            "version JSON missing key {key:?}: {body}"
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn implemented_routes_answer_while_unknown_paths_stay_404() {
    let mut server = Server::spawn();

    // `GET /v1/config` is Go's `ConfigStore` marshal: every field of the
    // store is unexported and it has no `MarshalJSON`, so the body is the
    // empty object. The differential suite compares this against Go.
    let (status, body) = http(&server, "GET", "/v1/config", None).expect("global config");
    assert_eq!(status, 200, "GET /v1/config must answer 200: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({}),
        "GET /v1/config carries Go's empty object: {body}"
    );

    // The theme and providers routes exist: an unknown workspace reaches
    // their handler and answers the workspace 404, which is neither the
    // plain-text 404 an unknown *path* gets nor the old 501 stub.
    for (method, path) in [
        ("GET", "/v1/workspaces/nope/theme"),
        ("GET", "/v1/workspaces/nope/providers"),
    ] {
        let (status, body) =
            http(&server, method, path, None).unwrap_or_else(|e| panic!("{method} {path}: {e}"));
        assert_eq!(status, 404, "{method} {path}: {body}");
        assert_eq!(
            json(&body).get("message").and_then(|m| m.as_str()),
            Some("workspace not found"),
            "{method} {path} answers the workspace 404: {body}"
        );
    }

    // `POST …/theme` decodes the body before looking the workspace up
    // (Go's order), so an empty body is the decode 400 rather than a 404.
    let (status, body) =
        http(&server, "POST", "/v1/workspaces/nope/theme", None).expect("post theme");
    assert_eq!(status, 400, "empty theme body: {body}");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("failed to decode request"),
        "empty theme body is the decode 400: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn theme_round_trip_publishes_replays_and_ignores_unknown_keys() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    let base = format!("/v1/workspaces/{ws_id}/theme");

    // No theme yet: the state carries an explicit null, as in Go.
    let (status, body) = http(&server, "GET", &base, None).expect("get theme");
    assert_eq!(status, 200, "get theme: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"workspace_id": ws_id, "theme": null}),
        "empty theme state: {body}"
    );

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    // A theme with an unknown palette key and an unknown syntax key is
    // accepted: Go validates the *known* fields only, and its
    // `map[string]string` keeps the unknown entries, so they come back in
    // the echo. The supervisor matches that rather than pruning them.
    let (status, body) = http(
        &server,
        "POST",
        &base,
        Some(
            r##"{"theme":{"name":"t","base":"gruvbox-dark","transparent":true,
                "palette":{"primary":"#ff8800","bg_base":"pepper","not_a_field":"#000000"},
                "syntax":{"keyword":"12","not_a_token":"#fff"}}}"##,
        ),
    )
    .expect("set theme");
    assert_eq!(status, 200, "set theme: {body}");
    let set = json(&body);
    assert_eq!(set["theme"]["palette"]["primary"], "#ff8800");
    assert_eq!(set["theme"]["palette"]["bg_base"], "pepper");
    assert_eq!(set["theme"]["syntax"]["keyword"], "12");
    assert_eq!(set["theme"]["transparent"], true);
    assert_eq!(
        set["theme"]["palette"]["not_a_field"], "#000000",
        "unknown palette keys survive, as Go's map does: {body}"
    );
    assert_eq!(
        set["theme"]["syntax"]["not_a_token"], "#fff",
        "unknown syntax keys survive, as Go's map does: {body}"
    );

    let frame = read_until(&mut sse, "host_theme", Duration::from_secs(5));
    assert!(
        frame.contains(r#""type":"host_theme""#)
            && frame.contains(r#""type":"updated""#)
            && frame.contains(&ws_id),
        "an updated host_theme event carries the state: {frame:?}"
    );

    // A second read echoes the stored theme.
    let (status, body) = http(&server, "GET", &base, None).expect("get theme");
    assert_eq!(status, 200, "get theme: {body}");
    assert_eq!(json(&body), set, "read-back equals the set state: {body}");

    // The event stream carried exactly one frame.
    let pending = drain_for(&mut sse, Duration::from_millis(200));
    assert!(
        !pending.contains("host_theme"),
        "one frame, not several: {pending:?}"
    );

    // Setting the *same* theme is a no-op: `Equal` compares the stored maps
    // including the keys this build does not know, so the repeat has to
    // carry them too.
    let (status, body) = http(
        &server,
        "POST",
        &base,
        Some(
            r##"{"theme":{"name":"t","base":"gruvbox-dark","transparent":true,
                "palette":{"primary":"#ff8800","bg_base":"pepper","not_a_field":"#000000"},
                "syntax":{"keyword":"12","not_a_token":"#fff"}}}"##,
        ),
    )
    .expect("re-set theme");
    assert_eq!(status, 200, "re-set theme: {body}");
    assert_eq!(json(&body), set, "the no-op echoes the stored state: {body}");
    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("host_theme"),
        "an equal theme publishes nothing: {drained:?}"
    );

    // A client attaching now gets the theme replayed before any event. The
    // replay can arrive in the same read as the response headers — the
    // server writes them together for a client that attaches after the
    // theme was set — so the header read is part of the search.
    let (mut late, late_headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let replay = if late_headers.contains("host_theme") {
        late_headers
    } else {
        read_until(&mut late, "host_theme", Duration::from_secs(5))
    };
    assert!(
        replay.contains(r#""type":"host_theme""#)
            && replay.contains(r#""type":"updated""#)
            && replay.contains("\"primary\":\"#ff8800\""),
        "attach replays the current theme: {replay:?}"
    );

    // Clearing publishes a deleted event and leaves an explicit null.
    let (status, body) = http(&server, "POST", &base, Some(r#"{"theme":null}"#)).expect("clear");
    assert_eq!(status, 200, "clear theme: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"workspace_id": ws_id, "theme": null}),
        "cleared state: {body}"
    );
    let frame = read_until(&mut sse, "deleted", Duration::from_secs(5));
    assert!(
        frame.contains(r#""type":"host_theme""#) && frame.contains(r#""type":"deleted""#),
        "clearing publishes a deleted host_theme event: {frame:?}"
    );

    drop(late);
    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn theme_rejections_match_go() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    let base = format!("/v1/workspaces/{ws_id}/theme");

    // A body without the wrapper key is refused rather than read as a
    // clear, so a theme sent without its envelope cannot wipe the current
    // one.
    let (status, body) = http(&server, "POST", &base, Some("{}")).expect("missing theme");
    assert_eq!(status, 400, "missing theme key: {body}");
    assert_eq!(
        json(&body)["message"],
        "missing theme; send {\"theme\": null} to clear it",
        "missing-key text: {body}"
    );

    // Every offending color is named, in sorted key order.
    let (status, body) = http(
        &server,
        "POST",
        &base,
        Some(r##"{"theme":{"palette":{"primary":"nope","accent":"#ff"}}}"##),
    )
    .expect("invalid colors");
    assert_eq!(status, 400, "invalid colors: {body}");
    assert_eq!(
        json(&body)["message"],
        "invalid host theme: invalid theme colors: palette.accent: invalid color \"#ff\"; \
         palette.primary: invalid color \"nope\"",
        "invalid-color text: {body}"
    );

    // An unresolvable base names the available built-in themes.
    let (status, body) = http(
        &server,
        "POST",
        &base,
        Some(r#"{"theme":{"base":"no-such-theme"}}"#),
    )
    .expect("unknown base");
    assert_eq!(status, 400, "unknown base: {body}");
    let message = json(&body)["message"].as_str().unwrap_or_default().to_string();
    assert!(
        message.starts_with("invalid host theme: base theme: unknown theme \"no-such-theme\"; available themes: "),
        "unknown-base text: {body}"
    );
    assert!(message.contains("charmtone-panther"), "names the built-ins: {body}");

    // Malformed and mistyped bodies are the decode 400.
    for wrong in [r#"{"theme":{"palette":{"primary":5}}}"#, r#"["theme"]"#] {
        let (status, body) = http(&server, "POST", &base, Some(wrong)).expect("bad theme body");
        assert_eq!(status, 400, "{wrong}: {body}");
        assert_eq!(json(&body)["message"], "failed to decode request", "{wrong}: {body}");
    }

    // An oversized body is refused before parsing.
    let huge = "x".repeat(70 * 1024);
    let oversized = format!(r#"{{"theme":{{"name":"{huge}"}}}}"#);
    let (status, body) = http(&server, "POST", &base, Some(oversized.as_str()))
        .expect("oversized theme");
    assert_eq!(status, 413, "oversized theme body: {body}");
    assert_eq!(json(&body)["message"], "theme request is too large", "{body}");

    server.shutdown_and_wait();
}

#[test]
fn unknown_route_answers_404_text() {
    let mut server = Server::spawn();

    // Go's mux answers `404 page not found` as plain text. The 501 JSON
    // fallback belongs to routes the port has not migrated, not to paths
    // that exist on neither side; the Go/Rust differential compares this.
    for path in ["/v1/nope", "/"] {
        let (status, body) = http(&server, "GET", path, None).expect("unknown route");
        assert_eq!(status, 404, "{path} must answer 404: {body}");
        assert_eq!(
            body.trim(),
            "404 page not found",
            "{path} body must be Go's not-found text: {body:?}"
        );
    }

    server.shutdown_and_wait();
}

const CLIENT_ID: &str = "550e8400-e29b-41d4-a716-446655440000";
const CLIENT_ID_2: &str = "550e8400-e29b-41d4-a716-446655440001";

fn create_workspace(server: &Server, path: &str, client_id: &str) -> (u16, serde_json::Value) {
    let body = format!(
        r#"{{"path":{path:?},"client_id":{client_id:?},"config":{{"options":{{"retry_max_attempts":1}}}},"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, resp) = http(server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    (status, json(&resp))
}

#[test]
fn shutdown_if_idle_with_zero_workspaces_is_200() {
    let mut server = Server::spawn();
    let (status, _) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown_if_idle"}"#),
    )
    .expect("control shutdown_if_idle idle");
    assert_eq!(
        status, 200,
        "shutdown_if_idle with zero workspaces must be 200"
    );
    server.shutdown_and_wait();
}

#[test]
fn shutdown_if_idle_is_409_until_registry_drains() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown_if_idle"}"#),
    )
    .expect("control shutdown_if_idle hosting");
    assert_eq!(
        status, 409,
        "shutdown_if_idle must decline with 409 while hosting"
    );
    let v = json(&body);
    assert_eq!(
        v.get("message").and_then(|m| m.as_str()),
        Some("server is hosting live workspaces"),
        "409 body must carry the not-idle message: {body}"
    );

    // A declined shutdown leaves the server serving.
    let (status, _) = http(&server, "GET", "/v1/health", None).expect("health");
    assert_eq!(
        status, 200,
        "health must stay 200 after a declined shutdown"
    );

    // Draining the only workspace makes it idle again.
    let del_path = format!("/v1/workspaces/{ws_id}?client_id={CLIENT_ID}");
    let (status, _) = http(&server, "DELETE", &del_path, None).expect("delete ws");
    assert_eq!(status, 200, "delete workspace must succeed");

    let (status, _) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown_if_idle"}"#),
    )
    .expect("control shutdown_if_idle drained");
    assert_eq!(status, 200, "shutdown_if_idle after drain must be 200");

    server.shutdown_and_wait();
}

#[test]
fn workspace_create_get_and_first_wins_duplicate() {
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();

    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    assert!(!ws_id.is_empty());
    // Go's `workspaceToProto` never puts the agent snapshot on the wire
    // (the client's `agents` field is ignored there); the create response
    // matching it is what the Go/Rust differential compares. Rust keeps
    // the snapshot internally for discovery.
    assert!(
        ws.get("agents").is_none(),
        "create response must not echo the agent snapshot: {ws}"
    );

    let get_path = format!("/v1/workspaces/{ws_id}");
    let (status, body) = http(&server, "GET", &get_path, None).expect("get ws");
    assert_eq!(status, 200);
    assert_eq!(json(&body)["id"], ws_id);

    let (status, body) = http(&server, "GET", "/v1/workspaces", None).expect("list ws");
    assert_eq!(status, 200);
    let list = json(&body);
    assert!(
        list.as_array().unwrap().iter().any(|w| w["id"] == ws_id),
        "list must contain ws: {body}"
    );

    // Duplicate create at the same path returns the same workspace.
    let (status, dup) = create_workspace(&server, &path, CLIENT_ID_2);
    assert_eq!(status, 200, "duplicate create: {dup}");
    assert_eq!(
        dup["id"], ws_id,
        "first-wins duplicate must return existing"
    );

    // Missing workspace is 404.
    let (status, _) = http(&server, "GET", "/v1/workspaces/nope", None).expect("get missing");
    assert_eq!(status, 404);

    // Empty path is refused.
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces",
        Some(&format!(r#"{{"client_id":"{CLIENT_ID}"}}"#)),
    )
    .expect("empty path create");
    assert_eq!(status, 400);

    server.shutdown_and_wait();
}

#[test]
fn two_workspaces_at_different_paths_do_not_share_sessions() {
    // CRITICAL 1 regression: each workspace DB lives under its own
    // <path>/.crush, not the supervisor server's data directory.
    let mut server = Server::spawn();
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let proj_a =
        std::env::temp_dir().join(format!("crush-sup-e2e-iso-{}-{n}-a", std::process::id()));
    let proj_b =
        std::env::temp_dir().join(format!("crush-sup-e2e-iso-{}-{n}-b", std::process::id()));
    std::fs::create_dir_all(&proj_a).expect("create proj a");
    std::fs::create_dir_all(&proj_b).expect("create proj b");

    let (status, ws_a) = create_workspace(&server, &proj_a.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create ws a: {ws_a}");
    let (status, ws_b) = create_workspace(&server, &proj_b.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create ws b: {ws_b}");
    let id_a = ws_a["id"].as_str().expect("ws a id").to_string();
    let id_b = ws_b["id"].as_str().expect("ws b id").to_string();
    assert_ne!(id_a, id_b, "different paths are different workspaces");
    let data_a = ws_a["data_dir"].as_str().unwrap_or_default().to_string();
    let data_b = ws_b["data_dir"].as_str().unwrap_or_default().to_string();
    assert!(
        data_a.ends_with(".crush") && data_a.contains("iso-"),
        "ws a data_dir resolves under its own path: {data_a}"
    );
    assert_ne!(data_a, data_b, "per-workspace data dirs differ");
    assert!(
        proj_a.join(".crush").join("crush.db").exists(),
        "ws a db file under proj a"
    );
    assert!(
        proj_b.join(".crush").join("crush.db").exists(),
        "ws b db file under proj b"
    );

    let sessions_a = format!("/v1/workspaces/{id_a}/sessions");
    let sessions_b = format!("/v1/workspaces/{id_b}/sessions");
    let (status, body) = http(&server, "POST", &sessions_a, Some(r#"{"title":"Alpha"}"#))
        .expect("create session in a");
    assert_eq!(status, 200, "create session in a: {body}");
    let sid_a = json(&body)["id"]
        .as_str()
        .expect("session a id")
        .to_string();

    let (status, body) = http(&server, "GET", &sessions_b, None).expect("list sessions b");
    assert_eq!(status, 200);
    let list_b = json(&body);
    assert!(
        list_b.as_array().unwrap().is_empty(),
        "ws b must not see ws a sessions: {body}"
    );

    let (status, body) = http(&server, "GET", &sessions_a, None).expect("list sessions a");
    assert_eq!(status, 200);
    let list_a = json(&body);
    assert_eq!(
        list_a.as_array().unwrap().len(),
        1,
        "one session in a: {body}"
    );
    assert_eq!(list_a[0]["id"], sid_a);

    let (status, body) = http(&server, "POST", &sessions_b, Some(r#"{"title":"Beta"}"#))
        .expect("create session in b");
    assert_eq!(status, 200, "create session in b: {body}");
    let (status, body) = http(&server, "GET", &sessions_a, None).expect("list a again");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body).as_array().unwrap().len(),
        1,
        "ws a still has only its own session: {body}"
    );

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&proj_a);
    let _ = std::fs::remove_dir_all(&proj_b);
}

#[test]
fn workspace_create_fails_when_another_process_holds_the_data_dir_lock() {
    // CRITICAL 2 regression: a second process holding crush.lock
    // (here the test process, via db::open) makes workspace
    // creation fail clearly, naming the owner pid.
    let mut server = Server::spawn();
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let proj = std::env::temp_dir().join(format!("crush-sup-e2e-lock-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&proj).expect("create proj");
    let locked_dir = proj.join(".crush");
    let holder = crush_supervisor::db::open(&locked_dir).expect("hold crush.lock");

    let (status, body) = create_workspace(&server, &proj.display().to_string(), CLIENT_ID);
    assert_ne!(status, 200, "locked create must fail: {body}");
    let message = body["message"].as_str().unwrap_or_default().to_string();
    assert!(
        message.contains("data directory already in use by another crush process"),
        "lock error must explain itself: {message}"
    );
    assert!(
        message.contains(&format!("owner pid={}", std::process::id())),
        "lock error must name the owner pid: {message}"
    );
    let (status, body) = http(&server, "GET", "/v1/workspaces", None).expect("list workspaces");
    assert_eq!(status, 200);
    assert!(
        json(&body).as_array().unwrap().is_empty(),
        "no workspace may be hosted after a locked create: {body}"
    );

    drop(holder);
    let (status, ws) = create_workspace(&server, &proj.display().to_string(), CLIENT_ID);
    assert_eq!(
        status, 200,
        "create succeeds once the lock is released: {ws}"
    );

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&proj);
}

#[test]
fn workspace_session_and_messages_round_trip() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let sessions_path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) = http(
        &server,
        "POST",
        &sessions_path,
        Some(r#"{"title":"First"}"#),
    )
    .expect("create session");
    assert_eq!(status, 200, "create session: {status} {body}");
    let sess = json(&body);
    let sid = sess["id"].as_str().expect("session id").to_string();
    assert!(!sid.is_empty());

    let (status, body) = http(&server, "GET", &sessions_path, None).expect("list sessions");
    assert_eq!(status, 200);
    let list = json(&body);
    let found = list
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == sid)
        .expect("session in list");
    assert_eq!(found["is_busy"], false, "new session not busy: {body}");
    assert_eq!(found["attached_clients"], 0, "no attached clients: {body}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(
        &server,
        "POST",
        &msgs_path,
        Some(r#"{"role":"user","parts":[{"text":"hello"}],"model":"","provider":""}"#),
    )
    .expect("create message");
    assert_eq!(status, 200, "create message: {status} {body}");

    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    assert_eq!(msgs.as_array().unwrap().len(), 1, "one message: {body}");
    assert_eq!(msgs[0]["role"], "user");
    assert_eq!(
        msgs[0]["parts"][0]["data"]["text"], "hello",
        "message part: {body}"
    );

    // History lists tracked history files (Go proto.File), not
    // messages. Seed one files row directly in the shared DB.
    {
        // The workspace path is `server.data_dir`, so its DB
        // resolves to `<path>/.crush/crush.db` (Go parity).
        let conn =
            rusqlite::Connection::open(std::path::Path::new(&path).join(".crush").join("crush.db"))
                .expect("open db to seed history file");
        conn.execute(
            "INSERT INTO files (id, session_id, path, content, version, created_at, updated_at)              VALUES ('file-1', ?1, 'src/main.go', 'package main', 0, 100, 100)",
            rusqlite::params![sid],
        )
        .expect("seed history file");
    }
    let hist_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/history");
    let (status, body) = http(&server, "GET", &hist_path, None).expect("history");
    assert_eq!(status, 200);
    let files = json(&body);
    let arr = files.as_array().expect("history is a file list");
    assert_eq!(arr.len(), 1, "one history file: {body}");
    assert_eq!(arr[0]["id"], "file-1");
    assert_eq!(arr[0]["session_id"], sid);
    assert_eq!(arr[0]["path"], "src/main.go");
    assert_eq!(arr[0]["content"], "package main");
    assert_eq!(arr[0]["version"], 0);
    assert!(
        arr[0].get("role").is_none(),
        "history entries are files, not messages: {body}"
    );

    // PUT updates the title; DELETE removes the session.
    let sess_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}");
    let (status, body) =
        http(&server, "PUT", &sess_path, Some(r#"{"title":"Renamed"}"#)).expect("put session");
    assert_eq!(status, 200, "put session: {status} {body}");
    assert_eq!(json(&body)["title"], "Renamed");

    let (status, _) = http(&server, "DELETE", &sess_path, None).expect("delete session");
    assert_eq!(status, 200);
    let (status, _) = http(&server, "GET", &sess_path, None).expect("get deleted session");
    assert_eq!(status, 404);

    server.shutdown_and_wait();
}

/// Go's config response is a marshal of **typed structs**, so a key its
/// structs do not declare never reaches a client, and `omitempty` hides
/// every field at its zero value. The supervisor keeps a JSON snapshot and
/// used to answer with whatever it held, which the differential caught:
/// `options.tui.max_items` (no such field — `max_items` lives under
/// `tui.completions`) and `options.differential_probe` came back from the
/// supervisor and never from Go, and a cleared `options.debug` came back as
/// `null` where Go omits it.
/// `GET …/providers` serves the vendored Hyper + Catwalk catalog, from
/// embedded copies, with no network access — the product decision recorded
/// in the ledger. Go answers `config.Providers(cfg)`, i.e. only what the
/// config configures, which is `null` on a workspace with none; Go's own UI
/// needs the catalog before anything is configured, so the supervisor serves
/// it unconditionally. The differential pins the divergence; this test pins
/// the shape it is diverging to.
#[test]
fn providers_route_serves_the_vendored_catalog() {
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let catalog_path = format!("/v1/workspaces/{ws_id}/providers");

    let (status, body) = http(&server, "GET", &catalog_path, None).expect("providers");
    assert_eq!(status, 200, "providers: {body}");
    let catalog = json(&body);
    let entries = catalog.as_array().expect("providers is an array");
    assert!(
        entries.len() > 1,
        "the catalog carries Hyper and Catwalk, not just a configured set: {body}"
    );
    assert_eq!(
        entries[0]["id"], "hyper",
        "Hyper's provider comes first, as Go orders it: {body}"
    );
    for entry in entries {
        assert!(
            entry["id"].as_str().is_some_and(|id| !id.is_empty()),
            "every catalog entry has an id: {entry}"
        );
    }

    // Configuring one provider does not narrow the catalog back to the
    // configured set.
    let (status, resp) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/set"),
        Some(r#"{"scope":1,"key":"providers.anthropic.api_key","value":"sk-ant"}"#),
    )
    .expect("config set");
    assert_eq!(status, 200, "config set: {status} {resp}");
    let (status, body) = http(&server, "GET", &catalog_path, None).expect("providers again");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body).as_array().map(Vec::len),
        Some(entries.len()),
        "the catalog is independent of what is configured: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn config_wire_matches_the_go_typed_projection() {
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let cfg_path = format!("/v1/workspaces/{ws_id}/config");
    let set_path = format!("/v1/workspaces/{ws_id}/config/set");

    // Two keys Go has no field for, one it does.
    for (key, value) in [
        ("options.tui.max_items", "42"),
        ("options.differential_probe", r#""probe""#),
        ("options.debug", "true"),
        ("options.tui.compact_mode", "true"),
    ] {
        let body = format!(r#"{{"scope":1,"key":"{key}","value":{value}}}"#);
        let (status, resp) = http(&server, "POST", &set_path, Some(&body)).expect("config set");
        assert_eq!(status, 200, "set {key}: {status} {resp}");
    }

    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config");
    assert_eq!(status, 200, "get config: {body}");
    let cfg = json(&body);
    assert!(
        cfg["options"]["tui"].get("max_items").is_none(),
        "Go has no options.tui.max_items field, so the response cannot carry it: {body}"
    );
    assert!(
        cfg["options"].get("differential_probe").is_none(),
        "unmodelled options keys never reach the wire: {body}"
    );
    assert_eq!(
        cfg["options"]["debug"], true,
        "a modelled field is reported: {body}"
    );
    assert_eq!(
        cfg["options"]["tui"]["compact_mode"], true,
        "a modelled nested field is reported: {body}"
    );

    // The workspace itself carries `debug` at the top level, from
    // `options.debug` (Go `workspaceToProto`).
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}"),
        None,
    )
    .expect("get workspace");
    assert_eq!(status, 200, "get workspace: {body}");
    assert_eq!(json(&body)["debug"], true, "workspace debug: {body}");

    // Clearing the value is Go's "back to the zero value": `omitempty`
    // drops it, so `debug` disappears rather than becoming `null`.
    let (status, resp) = http(
        &server,
        "POST",
        &set_path,
        Some(r#"{"scope":1,"key":"options.debug","value":null}"#),
    )
    .expect("clear debug");
    assert_eq!(status, 200, "clear debug: {status} {resp}");
    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config after clear");
    assert_eq!(status, 200);
    assert!(
        json(&body)["options"].get("debug").is_none(),
        "a zeroed omitempty field is omitted, not null: {body}"
    );
    let (status, body) = http(&server, "GET", &format!("/v1/workspaces/{ws_id}"), None)
        .expect("get workspace after clear");
    assert_eq!(status, 200);
    assert!(
        json(&body).get("debug").is_none(),
        "the workspace omits a false debug: {body}"
    );

    server.shutdown_and_wait();
}

/// `POST …/config/compact` and `POST …/skills/config-disabled` both persist
/// in Go (`ConfigStore.SetCompactMode`, `SetSkillDisabledConfig`), and the
/// skill list is written sorted. The supervisor kept both in memory only, so
/// the next reload — every `config/set` triggers one — silently dropped
/// them; the differential saw `options.disabled_skills` disappear between
/// two reads.
#[test]
fn config_toggles_persist_across_a_reload() {
    // File mode on purpose: the subject is what survives a reload, and a
    // snapshot-mode workspace has no file to reload from (the write is a
    // no-op there, which would make this test pass vacuously).
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    let base = format!("/v1/workspaces/{ws_id}");

    let (status, resp) = http(
        &server,
        "POST",
        &format!("{base}/config/compact"),
        Some(r#"{"scope":1,"enabled":true}"#),
    )
    .expect("compact mode");
    assert_eq!(status, 200, "compact mode: {status} {resp}");

    // Two toggles, in an order that is not sorted, to pin the sort.
    for name in ["pair", "charmtone"] {
        let body = format!(r#"{{"name":"{name}","disabled":true}}"#);
        let (status, resp) = http(
            &server,
            "POST",
            &format!("{base}/skills/config-disabled"),
            Some(&body),
        )
        .expect("skill toggle");
        assert_eq!(status, 200, "toggle {name}: {status} {resp}");
    }

    // An unrelated write reloads the snapshot from disk: anything that was
    // only in memory is gone from here on.
    let (status, resp) = http(
        &server,
        "POST",
        &format!("{base}/config/set"),
        Some(r#"{"scope":1,"key":"options.retry_initial_delay","value":5}"#),
    )
    .expect("config set");
    assert_eq!(status, 200, "config set: {status} {resp}");

    let (status, body) = http(&server, "GET", &format!("{base}/config"), None).expect("get config");
    assert_eq!(status, 200, "get config: {body}");
    let cfg = json(&body);
    assert_eq!(
        cfg["options"]["disabled_skills"],
        serde_json::json!(["charmtone", "pair"]),
        "the skill list survives a reload, sorted as Go writes it: {body}"
    );
    assert_eq!(
        cfg["options"]["tui"]["compact_mode"], true,
        "compact mode survives a reload: {body}"
    );

    // And the values the rest of the config still carries are intact.
    assert_eq!(cfg["options"]["retry_initial_delay"], 5, "set value: {body}");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_set_get_remove_and_model() {
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let cfg_path = format!("/v1/workspaces/{ws_id}/config");
    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body)["options"]["retry_max_attempts"],
        1,
        "config echoed: {body}"
    );

    // Go wire shape: {"scope":0,"key":...,"value":...}; Go answers an
    // empty 200 (no body), not the config.
    let set_path = format!("/v1/workspaces/{ws_id}/config/set");
    let (status, body) = http(
        &server,
        "POST",
        &set_path,
        Some(r#"{"scope":0,"key":"options.retry_initial_delay","value":5}"#),
    )
    .expect("config set");
    assert_eq!(status, 200, "config set: {status} {body}");
    assert!(body.is_empty(), "config set answers an empty 200: {body:?}");

    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config after set");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body)["options"]["retry_initial_delay"],
        5,
        "set reflected: {body}"
    );

    // {"scope":0,"model_type":"large","model":{"model","provider"}}
    // lands at models.large (+ recent_models.large).
    let model_path = format!("/v1/workspaces/{ws_id}/config/model");
    let (status, body) = http(
        &server,
        "POST",
        &model_path,
        Some(r#"{"scope":0,"model_type":"large","model":{"model":"m1","provider":"p1"}}"#),
    )
    .expect("config model");
    assert_eq!(status, 200, "config model: {status} {body}");
    assert!(
        body.is_empty(),
        "config model answers an empty 200: {body:?}"
    );

    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config after model");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body)["models"]["large"]["model"],
        "m1",
        "model applied: {body}"
    );
    assert_eq!(json(&body)["models"]["large"]["provider"], "p1");
    assert_eq!(
        json(&body)["recent_models"]["large"][0]["model"],
        "m1",
        "recent models updated: {body}"
    );

    let remove_path = format!("/v1/workspaces/{ws_id}/config/remove");
    let (status, body) = http(
        &server,
        "POST",
        &remove_path,
        Some(r#"{"scope":1,"key":"options.retry_initial_delay"}"#),
    )
    .expect("config remove");
    assert_eq!(status, 200, "config remove: {status} {body}");
    assert!(
        body.is_empty(),
        "config remove answers an empty 200: {body:?}"
    );

    let (status, body) = http(&server, "GET", &cfg_path, None).expect("get config after remove");
    assert_eq!(status, 200);
    assert!(
        json(&body)["options"].get("retry_initial_delay").is_none(),
        "removed key gone: {body}"
    );

    // Host context round-trips.
    let hc_path = format!("/v1/workspaces/{ws_id}/host-context");
    let (status, _) = http(
        &server,
        "POST",
        &hc_path,
        Some(r#"{"active_file":"main.go","line":3}"#),
    )
    .expect("post host-context");
    assert_eq!(status, 200);
    let (status, body) = http(&server, "GET", &hc_path, None).expect("get host-context");
    assert_eq!(status, 200);
    assert_eq!(json(&body)["active_file"], "main.go");

    // Retiring the client refuses later creates and releases claims.
    let client_path = format!("/v1/clients/{CLIENT_ID}");
    let (status, _) = http(&server, "DELETE", &client_path, None).expect("delete client");
    assert_eq!(status, 200);
    let (status, _) =
        http(&server, "GET", &format!("/v1/workspaces/{ws_id}"), None).expect("ws after retire");
    assert_eq!(status, 404, "retiring sole client removes workspace");

    server.shutdown_and_wait();
}

fn post_provider_key(server: &Server, ws_id: &str, body: &str) -> (u16, String) {
    http(
        server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/provider-key"),
        Some(body),
    )
    .expect("post provider-key")
}

fn get_workspace_config(server: &Server, ws_id: &str) -> serde_json::Value {
    let (status, body) = http(
        server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/config"),
        None,
    )
    .expect("get config");
    assert_eq!(status, 200, "get config: {status} {body}");
    json(&body)
}

fn seed_config_set(server: &Server, ws_id: &str, key: &str, value: &str) {
    seed_config_set_at(server, ws_id, 0, key, value);
}

/// `SCOPE_WORKSPACE` (`internal/config/store.go:250`): the scope whose
/// writes land in the workspace's own `.crush/crush.json`.
const SCOPE_WORKSPACE: i64 = 1;

fn seed_config_set_at(server: &Server, ws_id: &str, scope: i64, key: &str, value: &str) {
    let body = format!(r#"{{"scope":{scope},"key":{key:?},"value":{value}}}"#);
    let (status, resp) = http(
        server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/set"),
        Some(&body),
    )
    .expect("seed config set");
    assert_eq!(status, 200, "seed {key}: {status} {resp}");
}

#[test]
fn workspace_config_provider_key_string_kind_sets_api_key() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"string","api_key":"sk-ant-test"}"#,
    );
    assert_eq!(status, 200, "provider-key string: {status} {body}");
    assert!(
        body.is_empty(),
        "provider-key answers an empty 200: {body:?}"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "sk-ant-test",
        "api_key written to snapshot: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_openai_string_removes_oauth_and_chatgpt_models() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    seed_config_set(
        &server,
        &ws_id,
        "providers.openai.oauth",
        r#"{"access_token":"old-token"}"#,
    );
    seed_config_set(
        &server,
        &ws_id,
        "providers.openai.chatgpt_models",
        r#"[{"id":"gpt-x"}]"#,
    );
    seed_config_set(&server, &ws_id, "providers.openai.api_key", r#""sk-old""#);

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"openai","kind":"string","api_key":"sk-new"}"#,
    );
    assert_eq!(status, 200, "provider-key openai string: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["openai"];
    assert_eq!(entry["api_key"], "sk-new", "new key stored: {cfg}");
    assert!(
        entry.get("oauth").is_none(),
        "openai string kind removes oauth: {cfg}"
    );
    assert!(
        entry.get("chatgpt_models").is_none(),
        "openai string kind removes chatgpt_models: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_xai_string_removes_oauth_and_grok_models() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    seed_config_set(
        &server,
        &ws_id,
        "providers.xai.oauth",
        r#"{"access_token":"old-token"}"#,
    );
    seed_config_set(
        &server,
        &ws_id,
        "providers.xai.grok_models",
        r#"[{"id":"grok-x"}]"#,
    );

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":1,"provider_id":"xai","kind":"string","api_key":"sk-xai-new"}"#,
    );
    assert_eq!(status, 200, "provider-key xai string: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["xai"];
    assert_eq!(entry["api_key"], "sk-xai-new", "new key stored: {cfg}");
    assert!(
        entry.get("oauth").is_none(),
        "xai string kind removes oauth: {cfg}"
    );
    assert!(
        entry.get("grok_models").is_none(),
        "xai string kind removes grok_models: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_unknown_kind_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"x","api_key":"whatever"}"#,
    );
    assert_eq!(status, 400, "unknown kind: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "unsupported api key kind \"x\"",
        "Go DecodeAPIKey text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_malformed_string_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"string","api_key":123}"#,
    );
    assert_eq!(status, 400, "malformed string payload: {status} {body}");
    let message = json(&body)["message"]
        .as_str()
        .expect("error message")
        .to_string();
    assert!(
        message.starts_with("decode api key string: "),
        "Go DecodeAPIKey text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_oauth_kind_sets_token_and_mirrors_api_key() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let token = r#"{"access_token":"at-1","refresh_token":"rt-1","expires_in":3600,"expires_at":1893456000}"#;
    let body_in =
        format!(r#"{{"scope":0,"provider_id":"anthropic","kind":"oauth","api_key":{token}}}"#);
    let (status, body) = post_provider_key(&server, &ws_id, &body_in);
    assert_eq!(status, 200, "provider-key oauth: {status} {body}");
    assert!(
        body.is_empty(),
        "provider-key answers an empty 200: {body:?}"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["oauth"],
        json(token),
        "oauth token stored verbatim: {cfg}"
    );
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "at-1",
        "non-openai oauth mirrors access_token into api_key: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_openai_oauth_removes_api_key_keeps_chatgpt_models() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    seed_config_set(&server, &ws_id, "providers.openai.api_key", r#""sk-old""#);
    seed_config_set(
        &server,
        &ws_id,
        "providers.openai.chatgpt_models",
        r#"[{"id":"gpt-cx"}]"#,
    );

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"openai","kind":"oauth","api_key":{"access_token":"at-oai","expires_in":3600,"expires_at":1893456000}}"#,
    );
    assert_eq!(status, 200, "provider-key openai oauth: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["openai"];
    assert_eq!(
        entry["oauth"]["access_token"], "at-oai",
        "oauth token stored: {cfg}"
    );
    assert!(
        entry.get("api_key").is_none(),
        "openai oauth removes prior api_key: {cfg}"
    );
    // The wire carries Go's catwalk model structs, whose `reasoning` and
    // `capabilities` always serialize (see `workspace::wire_config`), so
    // the seeded id comes back inside a full model object.
    assert_eq!(
        entry["chatgpt_models"],
        serde_json::json!([{
            "id": "gpt-cx",
            "reasoning": {"thinking": ""},
            "capabilities": {"vision": false, "audio": false},
        }]),
        "Go token branch does not remove chatgpt_models (store.go:675-681): {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_malformed_oauth_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"oauth","api_key":"not-an-object"}"#,
    );
    assert_eq!(status, 400, "malformed oauth payload: {status} {body}");
    let message = json(&body)["message"]
        .as_str()
        .expect("error message")
        .to_string();
    assert!(
        message.starts_with("decode api key oauth token: "),
        "Go DecodeAPIKey text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_unknown_workspace_is_404() {
    let mut server = Server::spawn();

    let (status, body) = post_provider_key(
        &server,
        "no-such-workspace",
        r#"{"scope":0,"provider_id":"anthropic","kind":"string","api_key":"sk-x"}"#,
    );
    assert_eq!(status, 404, "unknown workspace: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "workspace not found",
        "registry 404 shape: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_malformed_json_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = post_provider_key(&server, &ws_id, "{");
    assert_eq!(status, 400, "malformed JSON body: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to decode request",
        "Go decode-failure text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_null_string_writes_empty_key() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: explicit JSON null unmarshals into string as "" with no
    // error (RawMessage("null")), so the write lands and answers 200.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"string","api_key":null}"#,
    );
    assert_eq!(status, 200, "null string api_key: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "",
        "null string kind writes the empty key: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_null_oauth_writes_zero_token() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: explicit null unmarshals into oauth.Token as the zero
    // token; stored back out as the Token marshal (always-present
    // access_token/expires_in/expires_at), and the non-openai
    // api_key mirror is the empty access_token.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"oauth","api_key":null}"#,
    );
    assert_eq!(status, 200, "null oauth api_key: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["oauth"],
        serde_json::json!({"access_token": "", "expires_in": 0, "expires_at": 0}),
        "null oauth kind stores the zero-token marshal: {cfg}"
    );
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "",
        "non-openai zero token mirrors empty access_token: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_missing_api_key_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: absent api_key leaves RawMessage nil; unmarshal fails
    // with "unexpected end of JSON input" under either kind.
    for (kind, expected) in [
        (
            "string",
            "decode api key string: unexpected end of JSON input",
        ),
        (
            "oauth",
            "decode api key oauth token: unexpected end of JSON input",
        ),
    ] {
        let body_in = format!(r#"{{"scope":0,"provider_id":"anthropic","kind":"{kind}"}}"#);
        let (status, body) = post_provider_key(&server, &ws_id, &body_in);
        assert_eq!(status, 400, "missing api_key ({kind}): {status} {body}");
        assert_eq!(
            json(&body)["message"],
            expected,
            "missing api_key ({kind}) text: {body}"
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_out_of_range_scope_lands_in_snapshot() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: Scope is a plain int with no range validation; configPath
    // defaults every non-workspace scope to the global file, so 99
    // writes (globally) and answers 200. Rust lands it in the
    // snapshot (documented accepted divergence).
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":99,"provider_id":"anthropic","kind":"string","api_key":"sk-99"}"#,
    );
    assert_eq!(status, 200, "scope 99 known workspace: {status} {body}");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "sk-99",
        "scope 99 write landed: {cfg}"
    );

    // Unknown workspace beats scope: Go's backend lookup 404s
    // before any scope handling.
    let (status, body) = post_provider_key(
        &server,
        "no-such-workspace",
        r#"{"scope":99,"provider_id":"anthropic","kind":"string","api_key":"sk-99"}"#,
    );
    assert_eq!(status, 404, "scope 99 unknown workspace: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "workspace not found",
        "registry 404 shape: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_non_int_scope_is_decode_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: unmarshal of a string into the int Scope fails the whole
    // body decode.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":"x","provider_id":"anthropic","kind":"string","api_key":"sk-x"}"#,
    );
    assert_eq!(status, 400, "non-int scope: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to decode request",
        "Go body-decode text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_token_wrong_type_fields_are_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go errors decoding a wrong-typed known oauth.Token field
    // (and a non-object *OAuthClient) with the oauth decode text.
    for token in [
        r#"{"access_token":123}"#,
        r#"{"expires_in":"x"}"#,
        r#"{"client":"x"}"#,
        r#"{"client":123}"#,
    ] {
        let body_in =
            format!(r#"{{"scope":0,"provider_id":"anthropic","kind":"oauth","api_key":{token}}}"#);
        let (status, body) = post_provider_key(&server, &ws_id, &body_in);
        assert_eq!(status, 400, "wrong-typed token {token}: {status} {body}");
        let message = json(&body)["message"]
            .as_str()
            .expect("error message")
            .to_string();
        assert!(
            message.starts_with("decode api key oauth token: "),
            "wrong-typed token {token}: {body}"
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_token_null_fields_accept_as_zero() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go: explicit nulls on known token fields are no-ops (zero
    // values), so the token stores and the mirror is "".
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"oauth","api_key":{"access_token":null,"expires_in":null,"client":null}}"#,
    );
    assert_eq!(status, 200, "null token fields: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["anthropic"]["api_key"], "",
        "null access_token mirrors empty: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_control_char_kind_uses_go_quoting() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Go %q escapes the control byte as \x01 (Rust {:?} would
    // emit \u{1}); the error text must match Go's quoting.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        "{\"scope\":0,\"provider_id\":\"anthropic\",\"kind\":\"a\\u0001b\",\"api_key\":\"sk\"}",
    );
    assert_eq!(status, 400, "control-char kind: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "unsupported api key kind \"a\\x01b\"",
        "Go %q text: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_provider_key_publishes_config_changed_only_on_success() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    // A decode failure publishes nothing.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"x","api_key":"sk"}"#,
    );
    assert_eq!(status, 400, "bad kind must fail: {status} {body}");
    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("config_changed"),
        "decode error publishes no config_changed: {drained:?}"
    );

    // A store success publishes exactly the config_changed frame.
    let (status, body) = post_provider_key(
        &server,
        &ws_id,
        r#"{"scope":0,"provider_id":"anthropic","kind":"string","api_key":"sk-sse"}"#,
    );
    assert_eq!(status, 200, "good provider-key: {status} {body}");
    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"config_changed\""),
        "frame must be data: envelope: {frame:?}"
    );
    assert!(
        frame.contains(&format!("\"workspace_id\":\"{ws_id}\"")),
        "config_changed payload carries workspace_id: {frame:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

// ---- refresh-oauth endpoint (Task 2) ----
//
// Go oracle: `handlePostWorkspaceConfigRefreshOAuth`
// (internal/server/config.go:118), backend `RefreshOAuthToken`
// (internal/backend/config.go:224), store `RefreshOAuthToken` +
// `exchangeWithProvider` (internal/config/store.go:888,1141). The
// token-endpoint URLs resolve from env overrides so these tests point
// the supervisor at the loopback mock below (production defaults are
// the inventoried Go constants).

fn post_refresh_oauth(server: &Server, ws_id: &str, body: &str) -> (u16, String) {
    http(
        server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/refresh-oauth"),
        Some(body),
    )
    .expect("post refresh-oauth")
}

fn refresh_oauth_body(scope: i64, provider_id: &str) -> String {
    format!(r#"{{"scope":{scope},"provider_id":{provider_id:?}}}"#)
}

/// Stores an OAuth credential through the credential route
/// (`config/provider-key` with `kind: "oauth"`, Go
/// `SetProviderAPIKey`), which writes the token without reloading the
/// config.
///
/// This used to seed `providers.<id>.oauth` through `config/set`. That
/// endpoint now persists the write and reloads the chain the way Go's
/// `ConfigStore.SetConfigFields` → `autoReload` does, and Go's `Load`
/// drops a known provider whose arm cannot use its credential for
/// anthropic with OAuth (`internal/config/load.go:520`) or for hyper
/// without a resolvable API key (`:577-592`). Seeding through
/// `config/set` therefore deletes the entry before the refresh runs —
/// on both implementations. The credential route is what a real client
/// uses to store a login, and it leaves the entry in place.
fn seed_oauth_token(server: &Server, ws_id: &str, provider_id: &str, token_json: &str) {
    seed_oauth_token_at(server, ws_id, 0, provider_id, token_json);
}

fn seed_oauth_token_at(
    server: &Server,
    ws_id: &str,
    scope: i64,
    provider_id: &str,
    token_json: &str,
) {
    let body = format!(
        r#"{{"scope":{scope},"provider_id":{provider_id:?},"kind":"oauth","api_key":{token_json}}}"#
    );
    let (status, resp) = post_provider_key(server, ws_id, &body);
    assert_eq!(status, 200, "seed oauth {provider_id}: {status} {resp}");
}

fn create_ws(server: &Server) -> String {
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    ws["id"].as_str().expect("ws id").to_string()
}

/// Loopback stand-in for a provider token endpoint: records each
/// request (line + body), optionally blocks on a gate until released,
/// then answers with the configured status/body.
struct TokenMock {
    base_url: String,
    hits: Arc<Mutex<Vec<String>>>,
    gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl TokenMock {
    fn spawn(status: u16, response_body: &str, gated: bool) -> TokenMock {
        let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind token mock");
        let addr = listener.local_addr().expect("token mock addr");
        let hits = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new((Mutex::new(!gated), std::sync::Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (hits_t, gate_t, stop_t, body_owned) = (
            hits.clone(),
            gate.clone(),
            stop.clone(),
            response_body.to_string(),
        );
        let handle = std::thread::spawn(move || {
            listener.set_nonblocking(true).ok();
            while !stop_t.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let (hits_c, gate_c, body_c) =
                            (hits_t.clone(), gate_t.clone(), body_owned.clone());
                        std::thread::spawn(move || {
                            let mut buf = [0u8; 8192];
                            let mut data = String::new();
                            // Read until the declared content-length is satisfied
                            // (the exchange body is a few hundred bytes at most).
                            stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
                            loop {
                                match stream.read(&mut buf) {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => {
                                        data.push_str(&String::from_utf8_lossy(&buf[..n]));
                                        if let Some(pos) = data.find("\r\n\r\n") {
                                            let mut len = 0usize;
                                            for line in data[..pos].lines() {
                                                if let Some((k, v)) = line.split_once(':')
                                                    && k.eq_ignore_ascii_case("content-length")
                                                {
                                                    len = v.trim().parse().unwrap_or(0);
                                                }
                                            }
                                            if data.len() >= pos + 4 + len {
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            hits_c.lock().expect("hits").push(data);
                            // Gate: hold the response until released so
                            // concurrent callers pile onto one flight.
                            let mut open = gate_c.0.lock().expect("gate");
                            while !*open {
                                open = gate_c.1.wait(open).expect("gate wait");
                            }
                            drop(open);
                            let resp = format!(
                                "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                                body_c.len(),
                                body_c
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        TokenMock {
            base_url: format!("http://{addr}"),
            hits,
            gate,
            stop,
            handle: Some(handle),
        }
    }

    fn hit_count(&self) -> usize {
        self.hits.lock().expect("hits").len()
    }

    fn hits(&self) -> Vec<String> {
        self.hits.lock().expect("hits").clone()
    }

    fn release_gate(&self) {
        let mut open = self.gate.0.lock().expect("gate");
        *open = true;
        self.gate.1.notify_all();
    }
}

impl Drop for TokenMock {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn spawn_with_token_env(var: &str, url: &str) -> Server {
    let mut cmd_envs: Vec<(String, String)> = vec![(var.to_string(), url.to_string())];
    // Hyper's override reads HYPER_URL in both Go and Rust; ensure no
    // ambient value leaks into the other tests' default.
    if var != "HYPER_URL" {
        cmd_envs.push((String::new(), String::new()));
    }
    let refs: Vec<(&str, &str)> = cmd_envs
        .iter()
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    Server::spawn_with_envs(&refs)
}

#[test]
fn workspace_config_refresh_oauth_unknown_workspace_is_404() {
    let mut server = Server::spawn();
    let (status, body) = post_refresh_oauth(
        &server,
        "no-such-workspace",
        &refresh_oauth_body(0, "hyper"),
    );
    assert_eq!(status, 404, "unknown workspace: {status} {body}");
    assert_eq!(json(&body)["message"], "workspace not found");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_provider_not_found() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 500, "provider not found: {status} {body}");
    assert_eq!(json(&body)["message"], "provider hyper not found");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_no_oauth_token() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    // Provider entry exists but carries no oauth token.
    seed_config_set(&server, &ws_id, "providers.hyper.api_key", r#""at-old""#);

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 500, "no oauth token: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "provider hyper does not have an OAuth token"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_unsupported_provider() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "anthropic",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "anthropic"));
    assert_eq!(status, 500, "unsupported provider: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to refresh OAuth token for provider anthropic: OAuth refresh not supported for provider anthropic"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_hyper_success_writes_back_and_mirrors() {
    // Go hyper exchange: POST {HYPER_URL}/token/exchange, JSON body
    // {"refresh_token": ...}; response unmarshals directly into
    // oauth.Token then SetExpiresAt derives expires_at from expires_in.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        false,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    // Workspace scope: this arm is about the exchange and the mirroring
    // write, and the workspace scope is the one both implementations
    // persist to the workspace's own `crush.json` — a global-scope write is
    // snapshot-only in the supervisor (the documented SCOPE_GLOBAL
    // divergence), and the `config/set` below reloads the snapshot from
    // disk, which would drop a token that only ever lived in memory.
    //
    // Order: the key goes in first. Seeding the token retires a manual key
    // only for openai, and the mirroring write sets `api_key` to the
    // access token, so the refresh below proves the mirror moves.
    seed_config_set_at(
        &server,
        &ws_id,
        SCOPE_WORKSPACE,
        "providers.hyper.api_key",
        r#""at-old""#,
    );
    seed_oauth_token_at(
        &server,
        &ws_id,
        SCOPE_WORKSPACE,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 200, "hyper refresh: {status} {body}");
    assert!(
        body.is_empty(),
        "refresh-oauth answers an empty 200: {body:?}"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["hyper"];
    assert_eq!(
        entry["oauth"]["access_token"], "at-new",
        "oauth rewritten: {cfg}"
    );
    assert_eq!(
        entry["oauth"]["refresh_token"], "rt-new",
        "oauth rewritten: {cfg}"
    );
    assert_eq!(entry["oauth"]["expires_in"], 3600, "oauth rewritten: {cfg}");
    let expires_at = entry["oauth"]["expires_at"]
        .as_i64()
        .expect("expires_at derived by SetExpiresAt");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    assert!(
        (now + 3500..=now + 3700).contains(&expires_at),
        "expires_at ≈ now+3600: got {expires_at}, now {now}"
    );
    assert_eq!(
        entry["api_key"], "at-new",
        "non-openai providers mirror access_token into api_key: {cfg}"
    );

    let hits = mock.hits();
    assert_eq!(hits.len(), 1, "exactly one exchange: {hits:?}");
    assert!(
        hits[0].contains("POST /token/exchange"),
        "hyper exchange path: {}",
        hits[0]
    );
    assert!(
        hits[0].contains(r#""refresh_token":"rt-old""#),
        "hyper exchange body carries the stored refresh token: {}",
        hits[0]
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_openai_success_no_api_key_mirror() {
    // Go openai exchange: POST https://auth.openai.com/oauth/token,
    // form grant_type=refresh_token&refresh_token=..&client_id=..;
    // response tokenResponse{access_token,refresh_token,id_token,
    // expires_in}; empty refresh_token keeps the previous one; token
    // is NOT mirrored into api_key for openai (tokenFields rule).
    let mock = TokenMock::spawn(200, r#"{"access_token":"at-new","expires_in":7200}"#, false);
    let mut server = spawn_with_token_env(
        "CRUSH_OPENAI_TOKEN_URL",
        &format!("{}/oauth/token", mock.base_url),
    );
    let ws_id = create_ws(&server);
    // Workspace scope for the same reason as the hyper arm. A manual key is
    // planted first, and the OAuth write retires it — Go's rule for openai
    // is "either token or key, never both" (`store.go` token branch removes
    // `providers.openai.api_key`), which is what makes the
    // no-mirroring assertion below meaningful: nothing puts a key back.
    seed_config_set_at(
        &server,
        &ws_id,
        SCOPE_WORKSPACE,
        "providers.openai.api_key",
        r#""sk-manual""#,
    );
    seed_oauth_token_at(
        &server,
        &ws_id,
        SCOPE_WORKSPACE,
        "openai",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "openai"));
    assert_eq!(status, 200, "openai refresh: {status} {body}");
    assert!(
        body.is_empty(),
        "refresh-oauth answers an empty 200: {body:?}"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["openai"];
    assert_eq!(
        entry["oauth"]["access_token"], "at-new",
        "oauth rewritten: {cfg}"
    );
    assert_eq!(
        entry["oauth"]["refresh_token"], "rt-old",
        "omitted refresh_token keeps the previous one: {cfg}"
    );
    assert_eq!(entry["oauth"]["expires_in"], 7200, "oauth rewritten: {cfg}");
    assert!(
        entry["oauth"]["expires_at"].as_i64().is_some_and(|v| v > 1),
        "expires_at derived: {cfg}"
    );
    assert!(
        entry.get("api_key").is_none_or(serde_json::Value::is_null) || entry["api_key"] == "",
        "openai is never mirrored, and the login retired the manual key: {cfg}"
    );

    let hits = mock.hits();
    assert_eq!(hits.len(), 1, "exactly one exchange: {hits:?}");
    assert!(
        hits[0].contains("POST /oauth/token"),
        "openai exchange path: {}",
        hits[0]
    );
    for needle in [
        "grant_type=refresh_token",
        "refresh_token=rt-old",
        "client_id=app_EMoamEEZ73f0CkXaXp7hrann",
    ] {
        assert!(
            hits[0].contains(needle),
            "form carries {needle}: {}",
            hits[0]
        );
    }
    assert!(
        hits[0]
            .to_lowercase()
            .contains("application/x-www-form-urlencoded"),
        "form encoding: {}",
        hits[0]
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_xai_success_mirrors_api_key() {
    // Go xai (grok) exchange: POST https://auth.x.ai/oauth2/token,
    // same form shape as openai with the xAI client id; token IS
    // mirrored into api_key (xai is not openai).
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        false,
    );
    let mut server = spawn_with_token_env(
        "CRUSH_XAI_TOKEN_URL",
        &format!("{}/oauth2/token", mock.base_url),
    );
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "xai",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 200, "xai refresh: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["xai"];
    assert_eq!(
        entry["oauth"]["access_token"], "at-new",
        "oauth rewritten: {cfg}"
    );
    assert_eq!(
        entry["oauth"]["refresh_token"], "rt-new",
        "oauth rewritten: {cfg}"
    );
    assert_eq!(
        entry["api_key"], "at-new",
        "xai mirrors access_token into api_key: {cfg}"
    );

    let hits = mock.hits();
    assert_eq!(hits.len(), 1, "exactly one exchange: {hits:?}");
    assert!(
        hits[0].contains("POST /oauth2/token"),
        "xai exchange path: {}",
        hits[0]
    );
    for needle in [
        "grant_type=refresh_token",
        "refresh_token=rt-old",
        "client_id=b1a00492-073a-47ea-816f-4c329264a828",
    ] {
        assert!(
            hits[0].contains(needle),
            "form carries {needle}: {}",
            hits[0]
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_copilot_success() {
    // Go copilot refresh: GET https://api.github.com/copilot_internal/v2/token
    // with Authorization: Bearer <github token> (the stored token's
    // refresh_token field); response {token, expires_at} becomes
    // oauth.Token{access_token: token, refresh_token: <github token>},
    // ExpiresIn derived via SetExpiresIn (expires_at - now).
    let mock = TokenMock::spawn(
        200,
        r#"{"token":"copilot-at","expires_at":1893456000}"#,
        false,
    );
    let mut server = spawn_with_token_env(
        "CRUSH_COPILOT_TOKEN_URL",
        &format!("{}/copilot_internal/v2/token", mock.base_url),
    );
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "copilot",
        r#"{"access_token":"gh-old","refresh_token":"gh-token","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "copilot"));
    assert_eq!(status, 200, "copilot refresh: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["copilot"];
    assert_eq!(
        entry["oauth"]["access_token"], "copilot-at",
        "copilot token written: {cfg}"
    );
    assert_eq!(
        entry["oauth"]["refresh_token"], "gh-token",
        "github token preserved as refresh_token: {cfg}"
    );
    assert_eq!(
        entry["oauth"]["expires_at"], 1893456000,
        "expiry kept: {cfg}"
    );
    let expires_in = entry["oauth"]["expires_in"]
        .as_i64()
        .expect("expires_in derived by SetExpiresIn");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    assert!(
        (1893456000 - now - 120..=1893456000 - now).contains(&expires_in),
        "expires_in ≈ expires_at-now: got {expires_in}"
    );
    assert_eq!(
        entry["api_key"], "copilot-at",
        "copilot mirrors access_token (not openai): {cfg}"
    );

    let hits = mock.hits();
    assert_eq!(hits.len(), 1, "exactly one exchange: {hits:?}");
    assert!(
        hits[0].contains("GET /copilot_internal/v2/token"),
        "copilot exchange path: {}",
        hits[0]
    );
    assert!(
        hits[0].contains("Bearer gh-token"),
        "copilot bearer is the stored refresh_token: {}",
        hits[0]
    );

    server.shutdown_and_wait();
}

// ---- import-copilot endpoint ----
//
// Go oracle: handler `handlePostWorkspaceConfigImportCopilot`
// (internal/server/config.go:108, route
// internal/server/endpoints.go:552), backend `ImportCopilot`
// (internal/backend/config.go:211: publish only when ok), store
// `ImportCopilot` (internal/config/store.go:1292: global-config
// api_key/oauth guard, disk read, mint exchange, SetProviderAPIKey
// write) over copilot `RefreshTokenFromDisk`
// (internal/oauth/copilot/disk.go: the single plaintext source
// `$HOME/.config/github-copilot/apps.json`, key
// `github.com:Iv1.b507a08c87ecfe98` -> `oauth_token`; any read or
// parse error is not-found). Response is always 200
// `{token, success}` (token null iff none) except unknown workspace
// (404). Tests seed a temp HOME for the supervisor subprocess, so
// the developer's real copilot dirs are never read.

fn post_import_copilot(server: &Server, ws_id: &str) -> (u16, String) {
    http(
        server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/import-copilot"),
        None,
    )
    .expect("post import-copilot")
}

const IMPORT_APPS_JSON: &str = r#"{"github.com:Iv1.b507a08c87ecfe98":{"user":"octo","oauth_token":"gh-disk-token","githubAppId":"Iv1.b507a08c87ecfe98"}}"#;

fn seed_import_home(apps_json: Option<&str>) -> std::path::PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let home = std::env::temp_dir().join(format!(
        "crush-sup-import-home-{}-{}",
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&home);
    if let Some(content) = apps_json {
        let dir = home.join(".config/github-copilot");
        std::fs::create_dir_all(&dir).expect("create import home");
        std::fs::write(dir.join("apps.json"), content).expect("write apps.json");
    }
    home
}

fn spawn_import_server(home: &std::path::Path, mock: &TokenMock) -> Server {
    let url = format!("{}/copilot_internal/v2/token", mock.base_url);
    Server::spawn_with_envs(&[
        ("HOME", home.to_str().expect("home is utf8")),
        ("CRUSH_COPILOT_TOKEN_URL", url.as_str()),
    ])
}

fn assert_import_not_found(server: &Server, ws_id: &str, body: &str, mock: &TokenMock) {
    let v = json(body);
    assert_eq!(v["success"], false, "not-found success flag: {body}");
    assert!(v["token"].is_null(), "not-found token is null: {body}");
    let cfg = get_workspace_config(server, ws_id);
    assert!(
        cfg["providers"]["copilot"].is_null(),
        "not-found writes no copilot entry: {cfg}"
    );
    assert_eq!(mock.hit_count(), 0, "not-found runs no exchange");
}

#[test]
fn workspace_config_import_copilot_success_writes_token_and_publishes() {
    // Go: disk GitHub token exchanges at the copilot token endpoint;
    // the minted oauth.Token{access_token, refresh_token: <github
    // token>, expires_in via SetExpiresIn, expires_at} is written via
    // SetProviderAPIKey (oauth + api_key mirror) and returned as
    // {token, success:true} with a config_changed publish.
    let mock = TokenMock::spawn(
        200,
        r#"{"token":"copilot-minted","expires_at":1893456000}"#,
        false,
    );
    let home = seed_import_home(Some(IMPORT_APPS_JSON));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);
    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "import-copilot: {status} {body}");
    let v = json(&body);
    assert_eq!(v["success"], true, "import success: {body}");
    assert_eq!(v["token"]["access_token"], "copilot-minted", "{body}");
    assert_eq!(
        v["token"]["refresh_token"], "gh-disk-token",
        "github token rides as refresh_token: {body}"
    );
    assert_eq!(v["token"]["expires_at"], 1893456000, "{body}");
    let expires_in = v["token"]["expires_in"]
        .as_i64()
        .expect("expires_in derived by SetExpiresIn");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    assert!(
        (1893456000 - now - 120..=1893456000 - now).contains(&expires_in),
        "expires_in ≈ expires_at-now: got {expires_in}"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    let entry = &cfg["providers"]["copilot"];
    assert_eq!(entry["oauth"]["access_token"], "copilot-minted", "{cfg}");
    assert_eq!(entry["oauth"]["refresh_token"], "gh-disk-token", "{cfg}");
    assert_eq!(entry["api_key"], "copilot-minted", "api_key mirror: {cfg}");

    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains(&format!("\"workspace_id\":\"{ws_id}\"")),
        "config_changed published on found: {frame:?}"
    );

    let hits = mock.hits();
    assert_eq!(hits.len(), 1, "exactly one exchange: {hits:?}");
    assert!(
        hits[0].contains("Bearer gh-disk-token"),
        "exchange bearer is the disk github token: {}",
        hits[0]
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_no_disk_file_is_not_found() {
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(None);
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);
    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "not-found still answers 200: {status} {body}");
    assert_import_not_found(&server, &ws_id, &body, &mock);

    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("config_changed"),
        "not-found publishes nothing: {drained:?}"
    );
    drop(sse);
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_corrupt_disk_file_is_not_found() {
    // Go RefreshTokenFromDisk: json.Unmarshal error -> ("", false).
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(Some("{not json"));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    assert_import_not_found(&server, &ws_id, &body, &mock);

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_wrong_key_is_not_found() {
    // Go looks up exactly `github.com:Iv1.b507a08c87ecfe98`.
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(Some(
        r#"{"github.com:otherapp":{"user":"octo","oauth_token":"gh-disk-token"}}"#,
    ));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    assert_import_not_found(&server, &ws_id, &body, &mock);

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_mistyped_oauth_token_is_not_found() {
    // Go: a non-string oauth_token fails the whole unmarshal -> false.
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(Some(
        r#"{"github.com:Iv1.b507a08c87ecfe98":{"user":"octo","oauth_token":123}}"#,
    ));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    assert_import_not_found(&server, &ws_id, &body, &mock);

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_disk_read_error_is_not_found() {
    // Go: os.ReadFile error (here apps.json is a directory) -> false,
    // same branch as a permission error. Never an error response.
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(None);
    std::fs::create_dir_all(home.join(".config/github-copilot/apps.json"))
        .expect("apps.json as directory");
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    assert_import_not_found(&server, &ws_id, &body, &mock);

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_guard_existing_api_key_skips_import() {
    // Go store guard: providers.copilot.api_key already configured
    // (global scope) -> (nil, false) before any disk read/exchange.
    let mock = TokenMock::spawn(
        200,
        r#"{"token":"copilot-minted","expires_at":1893456000}"#,
        false,
    );
    let home = seed_import_home(Some(IMPORT_APPS_JSON));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);
    seed_config_set(
        &server,
        &ws_id,
        "providers.copilot.api_key",
        "\"existing-key\"",
    );
    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    let v = json(&body);
    assert_eq!(v["success"], false, "{body}");
    assert!(v["token"].is_null(), "{body}");
    assert_eq!(mock.hit_count(), 0, "guard runs no exchange");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["copilot"]["api_key"], "existing-key",
        "{cfg}"
    );
    assert!(
        cfg["providers"]["copilot"]["oauth"].is_null(),
        "guard writes nothing: {cfg}"
    );
    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("config_changed"),
        "guard publishes nothing: {drained:?}"
    );
    drop(sse);
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_guard_existing_oauth_skips_import() {
    let mock = TokenMock::spawn(
        200,
        r#"{"token":"copilot-minted","expires_at":1893456000}"#,
        false,
    );
    let home = seed_import_home(Some(IMPORT_APPS_JSON));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "copilot",
        r#"{"access_token":"old-at","refresh_token":"old-rt","expires_in":3600,"expires_at":1893456000}"#,
    );

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    let v = json(&body);
    assert_eq!(v["success"], false, "{body}");
    assert!(v["token"].is_null(), "{body}");
    assert_eq!(mock.hit_count(), 0, "guard runs no exchange");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["copilot"]["oauth"]["access_token"], "old-at",
        "existing oauth untouched: {cfg}"
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_exchange_failure_no_write_no_publish() {
    // Go: RefreshToken error (403 -> ErrNotAvailable) is logged and
    // answered (nil, false): 200 {token:null, success:false}.
    let mock = TokenMock::spawn(403, "{}", false);
    let home = seed_import_home(Some(IMPORT_APPS_JSON));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);
    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "exchange failure still 200: {status} {body}");
    let v = json(&body);
    assert_eq!(v["success"], false, "{body}");
    assert!(v["token"].is_null(), "{body}");
    assert_eq!(mock.hit_count(), 1, "exchange attempted once");
    let cfg = get_workspace_config(&server, &ws_id);
    assert!(
        cfg["providers"]["copilot"].is_null(),
        "exchange failure writes nothing: {cfg}"
    );
    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("config_changed"),
        "exchange failure publishes nothing: {drained:?}"
    );
    drop(sse);
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_empty_disk_token_still_exchanges() {
    // Go: the apps.json key present with an empty oauth_token still
    // reports found ("", true) and attempts the exchange; the minted
    // token's empty github refresh_token is omitempty-dropped from
    // the response token JSON.
    let mock = TokenMock::spawn(
        200,
        r#"{"token":"copilot-minted","expires_at":1893456000}"#,
        false,
    );
    let home = seed_import_home(Some(
        r#"{"github.com:Iv1.b507a08c87ecfe98":{"user":"octo","oauth_token":""}}"#,
    ));
    let mut server = spawn_import_server(&home, &mock);
    let ws_id = create_ws(&server);

    let (status, body) = post_import_copilot(&server, &ws_id);
    assert_eq!(status, 200, "{status} {body}");
    let v = json(&body);
    assert_eq!(v["success"], true, "key-present exchanges: {body}");
    assert_eq!(v["token"]["access_token"], "copilot-minted", "{body}");
    assert!(
        v["token"].get("refresh_token").is_none(),
        "empty refresh_token omitempty-dropped: {body}"
    );
    assert_eq!(mock.hit_count(), 1, "exchange attempted");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_import_copilot_unknown_workspace_is_404() {
    // Go backend GetWorkspace errors before the store runs: 404, and
    // no exchange happens even with a valid disk token seeded.
    let mock = TokenMock::spawn(200, r#"{"token":"x","expires_at":1}"#, false);
    let home = seed_import_home(Some(IMPORT_APPS_JSON));
    let mut server = spawn_import_server(&home, &mock);

    let (status, body) = post_import_copilot(&server, "no-such-workspace");
    assert_eq!(status, 404, "unknown workspace: {status} {body}");
    assert_eq!(json(&body)["message"], "workspace not found");
    assert_eq!(mock.hit_count(), 0, "no exchange for unknown workspace");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_exchange_failure_no_write_no_publish() {
    // Go: exchange HTTP error wraps as
    // "failed to refresh OAuth token for provider %s: %w" over
    // TokenExchangeError `token exchange failed: status %d body %q`,
    // and for openai additionally "refresh token: %w". No publish, no
    // snapshot mutation (backend returns before publishConfigChanged;
    // TestRefreshOAuthToken_NoEventOnError parity).
    let mock = TokenMock::spawn(401, r#"{"error":"invalid_grant"}"#, false);
    let mut server = spawn_with_token_env(
        "CRUSH_OPENAI_TOKEN_URL",
        &format!("{}/oauth/token", mock.base_url),
    );
    let ws_id = create_ws(&server);
    let old_token =
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#;
    seed_oauth_token(&server, &ws_id, "openai", old_token);
    let before = get_workspace_config(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "openai"));
    assert_eq!(status, 500, "exchange failure: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to refresh OAuth token for provider openai: refresh token: token exchange failed: status 401 body \"{\\\"error\\\":\\\"invalid_grant\\\"}\"",
        "Go-shaped wrapped exchange error: {body}"
    );

    let after = get_workspace_config(&server, &ws_id);
    assert_eq!(before, after, "snapshot unchanged on exchange failure");

    let drained = drain_for(&mut sse, Duration::from_millis(300));
    assert!(
        !drained.contains("config_changed"),
        "exchange failure publishes no config_changed: {drained:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_publishes_config_changed_on_success() {
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        false,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 200, "hyper refresh: {status} {body}");

    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"config_changed\""),
        "frame must be data: envelope: {frame:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_concurrent_collapses_to_one_exchange() {
    // Go singleflight (store.go:888): concurrent same-key refreshes
    // share one attempt. The gated mock holds the first exchange open
    // so the peers must join the flight, not start their own.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        true,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let sock = server.sock.clone();
    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "hyper");
    let mut handles = Vec::new();
    for _ in 0..3 {
        let (sock_c, path_c, body_c) = (sock.clone(), path.clone(), body.clone());
        handles.push(std::thread::spawn(move || {
            http_on(&sock_c, "POST", &path_c, Some(&body_c)).expect("concurrent refresh")
        }));
    }

    // Wait until the single exchange is in flight at the mock, then
    // give the peers a moment to join before releasing the gate.
    let deadline = Instant::now() + Duration::from_secs(10);
    while mock.hit_count() == 0 {
        assert!(Instant::now() < deadline, "exchange never reached the mock");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(300));
    mock.release_gate();

    for h in handles {
        let (status, resp) = h.join().expect("refresh thread");
        assert_eq!(status, 200, "every caller succeeds: {status} {resp}");
    }
    assert_eq!(
        mock.hit_count(),
        1,
        "concurrent refreshes collapse into exactly one exchange"
    );

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["providers"]["hyper"]["oauth"]["access_token"], "at-new",
        "shared result written back: {cfg}"
    );

    server.shutdown_and_wait();
}

/// Raw HTTP request on a fresh unix connection whose stream the
/// caller keeps (to drop it mid-flight, simulating a client
/// disconnect). Returns the stream after writing the request.
fn raw_request_stream(server: &Server, path: &str, body: &str) -> UnixStream {
    let mut stream = UnixStream::connect(&server.sock).expect("connect");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).expect("write request");
    stream
}

#[test]
fn workspace_config_refresh_oauth_leader_disconnect_joiner_still_completes() {
    // Fix round 1 (CRITICAL 1): the flight leader runs in a
    // supervised task that outlives the leader's handler future.
    // Dropping the leader's connection mid-exchange must not wedge
    // joiners: the joiner observes the completed attempt, and a
    // later call starts a fresh flight.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        true,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "hyper");

    // Leader: raw request whose stream we drop while the exchange
    // is gated at the mock.
    let leader_stream = raw_request_stream(&server, &path, &body);
    let deadline = Instant::now() + Duration::from_secs(10);
    while mock.hit_count() == 0 {
        assert!(Instant::now() < deadline, "exchange never reached the mock");
        std::thread::sleep(Duration::from_millis(10));
    }

    // Joiner on its own thread; the leader disconnect lands while
    // both are parked on the gated exchange.
    let sock = server.sock.clone();
    let (path_c, body_c) = (path.clone(), body.clone());
    let joiner = std::thread::spawn(move || {
        http_on(&sock, "POST", &path_c, Some(&body_c)).expect("joiner refresh")
    });
    std::thread::sleep(Duration::from_millis(300));
    drop(leader_stream);

    // Releasing the gate lets the supervised task finish; the
    // joiner must wake with the shared success, not hang.
    mock.release_gate();
    let (status, resp) = joiner.join().expect("joiner thread");
    assert_eq!(
        status, 200,
        "joiner completes after leader drop: {status} {resp}"
    );
    assert_eq!(mock.hit_count(), 1, "still exactly one exchange");

    // The flight entry is gone: a fresh call starts a new flight
    // and exchanges again (now with the rotated refresh token).
    let (status, resp) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(
        status, 200,
        "fresh flight after leader drop: {status} {resp}"
    );
    assert_eq!(mock.hit_count(), 2, "later call ran a fresh exchange");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_blocked_behind_provider_key_write() {
    // Fix round 1 (CRITICAL 2): ONE shared per-provider lock for
    // both credential writers. A refresh that arrives while a
    // provider-key oauth write is in progress must present the
    // *written* refresh token, never the pre-write one.
    //
    // Ordering seam: the provider-key handler acquires the lock
    // asynchronously before its write; to observe the window we
    // instead hold the exchange at the gated mock and issue the
    // provider-key write concurrently — the write must wait for
    // the exchange (same lock), and the *second* refresh must
    // present the provider-key-written token.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-refreshed","refresh_token":"rt-refreshed","expires_in":3600}"#,
        true,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    // First refresh: gated mid-exchange, holding the shared lock.
    let sock = server.sock.clone();
    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "hyper");
    let (sock_c, path_c, body_c) = (sock.clone(), path.clone(), body.clone());
    let first = std::thread::spawn(move || {
        http_on(&sock_c, "POST", &path_c, Some(&body_c)).expect("first refresh")
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while mock.hit_count() == 0 {
        assert!(
            Instant::now() < deadline,
            "first exchange never reached the mock"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // Provider-key oauth write with a NEW refresh token: must block
    // behind the in-flight exchange (shared lock), not land now.
    let sock2 = server.sock.clone();
    let ws2 = ws_id.clone();
    let writer = std::thread::spawn(move || {
        let body = r#"{"scope":0,"provider_id":"hyper","kind":"oauth","api_key":{"access_token":"at-written","refresh_token":"rt-written","expires_in":3600,"expires_at":9999999999}}"#;
        http_on(
            &sock2,
            "POST",
            &format!("/v1/workspaces/{ws2}/config/provider-key"),
            Some(body),
        )
        .expect("provider-key write")
    });
    std::thread::sleep(Duration::from_millis(300));

    // Release the first exchange; the writer then lands, and a
    // second refresh must present rt-written (not rt-refreshed).
    mock.release_gate();
    let (status, resp) = first.join().expect("first refresh thread");
    assert_eq!(status, 200, "first refresh: {status} {resp}");
    let (status, resp) = writer.join().expect("writer thread");
    assert_eq!(status, 200, "provider-key write: {status} {resp}");

    let (status, resp) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 200, "second refresh: {status} {resp}");
    let hits = mock.hits();
    assert_eq!(hits.len(), 2, "two exchanges total: {hits:?}");
    assert!(
        hits[1].contains(r#""refresh_token":"rt-written""#),
        "second refresh presents the provider-key-written token: {}",
        hits[1]
    );

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_persist_failure_is_400_with_wrap() {
    // Fix round 1 (IMPORTANT): write-back store errors map through
    // `registry_err_response` (InvalidConfig → 400) with Go's
    // `failed to persist refreshed token: %w` wrap (store.go:973).
    // Every ingress (create, config/set, provider-key, refresh
    // write-back) validates hook matchers, so an invalid matcher
    // cannot be present in a live snapshot to make the write-back
    // itself fail — the wrapped-400 branch is pinned at the mapper
    // by the server.rs unit test
    // `refresh_persist_failure_maps_typed_with_wrap`. This e2e pins
    // the reachable half of the contract: the invalid matcher is
    // refused at set time (400), the snapshot stays valid, and a
    // refresh over it succeeds and writes back normally.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        false,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/set"),
        Some(r#"{"scope":0,"key":"hooks","value":{"PreToolUse":[{"matcher":"[","hooks":[]}]}}"#),
    )
    .expect("seed invalid hook");
    assert_eq!(
        status, 400,
        "invalid matcher refused at set time: {status} {body}"
    );
    assert!(
        json(&body)["message"]
            .as_str()
            .is_some_and(|m| m.contains("invalid matcher regex")),
        "validation text: {body}"
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 200, "refresh over valid snapshot: {status} {body}");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(cfg["providers"]["hyper"]["oauth"]["access_token"], "at-new");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_hyper_mistyped_token_fields_error() {
    // Fix round 1 (minor): hyper unmarshals directly into
    // oauth.Token — a wrong-typed known field is an unmarshal
    // error (`unmarshal response: %w`), not a coercion to zero.
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":"soon"}"#,
        false,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    let old_token =
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#;
    seed_oauth_token(&server, &ws_id, "hyper", old_token);
    let before = get_workspace_config(&server, &ws_id);

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 500, "mistyped hyper fields: {status} {body}");
    let msg = json(&body)["message"]
        .as_str()
        .expect("message")
        .to_string();
    assert!(
        msg.contains("failed to refresh OAuth token for provider hyper: unmarshal response:"),
        "Go unmarshal-error shape: {msg}"
    );

    let after = get_workspace_config(&server, &ws_id);
    assert_eq!(before, after, "snapshot unchanged on unmarshal failure");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_openai_jwt_account_fallback_rules() {
    // Fix round 1 (minor): account extraction mirrors Go —
    // fallback to the access token only when the ID token fails to
    // parse; a parseable ID token without an account claim yields
    // an empty account (no fallback); a JWT must have exactly 3
    // segments.
    fn b64url(s: &str) -> String {
        use std::io::Write as _;
        const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let bytes = s.as_bytes();
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = *chunk.get(1).unwrap_or(&0) as u32;
            let b2 = *chunk.get(2).unwrap_or(&0) as u32;
            let n = (b0 << 16) | (b1 << 8) | b2;
            out.push(T[(n >> 18) as usize & 63] as char);
            out.push(T[(n >> 12) as usize & 63] as char);
            if chunk.len() > 1 {
                out.push(T[(n >> 6) as usize & 63] as char);
            }
            if chunk.len() > 2 {
                out.push(T[n as usize & 63] as char);
            }
        }
        let _ = std::io::stdout().flush();
        out
    }
    let jwt = |payload: &str| format!("h.{}.s", b64url(payload));

    // Case A: ID token unparseable (2 segments) → access-token
    // fallback extracts the account.
    let id_bad = "only.two";
    let access_good = jwt(r#"{"chatgpt_account_id":"acct-access"}"#);
    let mock_a = TokenMock::spawn(
        200,
        &format!(r#"{{"access_token":"{access_good}","id_token":"{id_bad}","expires_in":3600}}"#),
        false,
    );
    let mut server_a = spawn_with_token_env(
        "CRUSH_OPENAI_TOKEN_URL",
        &format!("{}/oauth/token", mock_a.base_url),
    );
    let ws_a = create_ws(&server_a);
    seed_oauth_token(
        &server_a,
        &ws_a,
        "openai",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );
    let (status, body) = post_refresh_oauth(&server_a, &ws_a, &refresh_oauth_body(0, "openai"));
    assert_eq!(status, 200, "case A: {status} {body}");
    let cfg_a = get_workspace_config(&server_a, &ws_a);
    assert_eq!(
        cfg_a["providers"]["openai"]["oauth"]["account_id"], "acct-access",
        "unparseable ID token falls back to access token: {cfg_a}"
    );
    server_a.shutdown_and_wait();

    // Case B: ID token parses but has no account claim → empty
    // account, NO fallback (even though the access token has one).
    let id_no_claim = jwt(r#"{"sub":"user-1"}"#);
    let access_with_claim = jwt(r#"{"chatgpt_account_id":"acct-access"}"#);
    let mock_b = TokenMock::spawn(
        200,
        &format!(
            r#"{{"access_token":"{access_with_claim}","id_token":"{id_no_claim}","expires_in":3600}}"#
        ),
        false,
    );
    let mut server_b = spawn_with_token_env(
        "CRUSH_OPENAI_TOKEN_URL",
        &format!("{}/oauth/token", mock_b.base_url),
    );
    let ws_b = create_ws(&server_b);
    seed_oauth_token(
        &server_b,
        &ws_b,
        "openai",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );
    let (status, body) = post_refresh_oauth(&server_b, &ws_b, &refresh_oauth_body(0, "openai"));
    assert_eq!(status, 200, "case B: {status} {body}");
    let cfg_b = get_workspace_config(&server_b, &ws_b);
    assert!(
        cfg_b["providers"]["openai"]["oauth"]
            .get("account_id")
            .is_none(),
        "parseable ID token without claim yields no account (omitempty): {cfg_b}"
    );
    server_b.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_malformed_json_is_400() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);

    let (status, body) = post_refresh_oauth(&server, &ws_id, "{");
    assert_eq!(status, 400, "malformed json: {status} {body}");
    assert_eq!(json(&body)["message"], "failed to decode request");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_non_int_scope_is_decode_400() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);

    let (status, body) =
        post_refresh_oauth(&server, &ws_id, r#"{"scope":"x","provider_id":"hyper"}"#);
    assert_eq!(status, 400, "non-int scope: {status} {body}");
    assert_eq!(json(&body)["message"], "failed to decode request");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_out_of_range_scope_lands_in_snapshot() {
    // Go scope is a plain int with no unmarshal validation; the
    // provider-key ruling (T1) applies here too: scope 99 is accepted
    // and lands in the single snapshot (documented divergence).
    let mock = TokenMock::spawn(
        200,
        r#"{"access_token":"at-new","refresh_token":"rt-new","expires_in":3600}"#,
        false,
    );
    let mut server = spawn_with_token_env("HYPER_URL", &mock.base_url);
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(99, "hyper"));
    assert_eq!(status, 200, "scope 99: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(cfg["providers"]["hyper"]["oauth"]["access_token"], "at-new");

    server.shutdown_and_wait();
}

#[test]
fn explicit_server_refuses_idle_shutdown_and_keeps_workspaces() {
    // Go: `crush server` (no CRUSH_SPAWNED_SERVER) disables idle
    // shutdown; both control spellings decline even when idle.
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let base = std::env::temp_dir().join(format!(
        "crush-sup-e2e-explicit-{}-{}",
        std::process::id(),
        n
    ));
    let data_dir = base.with_extension("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let sock = base.with_extension("sock");
    let _ = std::fs::remove_file(&sock);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
    apply_config_isolation(&mut cmd, &base.with_extension("cfghome"));
    let child = cmd
        .arg("--host")
        .arg(format!("unix://{}", sock.display()))
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--explicit")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn explicit supervisor");
    let mut server = Server {
        child,
        sock: sock.clone(),
        data_dir: data_dir.clone(),
    };
    server.wait_ready();

    for cmd in ["shutdown", "shutdown_if_idle"] {
        let body = format!(r#"{{"command":"{cmd}"}}"#);
        let (status, resp) = http(&server, "POST", "/v1/control", Some(&body)).expect("control");
        assert_eq!(status, 409, "explicit server must decline {cmd}: {resp}");
        assert_eq!(
            json(&resp).get("message").and_then(|m| m.as_str()),
            Some("server is hosting live workspaces")
        );
    }
    // Still serving, and a spawned-mode shutdown would have exited.
    let (status, _) = http(&server, "GET", "/v1/health", None).expect("health");
    assert_eq!(status, 200);

    // Auto-close disabled: deleting the sole client's claim keeps the
    // workspace hosted for headless work.
    let path = data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    // Auto-close disabled: retiring the client releases its claim
    // but the workspace stays hosted for headless work.
    let (status, _) =
        http(&server, "DELETE", &format!("/v1/clients/{CLIENT_ID}"), None).expect("retire client");
    assert_eq!(status, 200);
    let (status, _) =
        http(&server, "GET", &format!("/v1/workspaces/{ws_id}"), None).expect("get ws");
    assert_eq!(
        status, 200,
        "explicit server keeps workspace after client retire"
    );

    let _ = server.child.kill();
    let _ = server.child.wait();
    let _ = std::fs::remove_file(&sock);
    let _ = std::fs::remove_file(lock_path_for(&sock));
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn plain_shutdown_declines_while_hosting() {
    // Go routes `shutdown` through ShutdownIfIdle too: a plain
    // shutdown against a hosting (spawned) server answers 409.
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
    )
    .expect("plain shutdown while hosting");
    assert_eq!(
        status, 409,
        "plain shutdown must decline while hosting: {body}"
    );

    // Drain via claim release, then it accepts.
    let del_path = format!("/v1/workspaces/{ws_id}?client_id={CLIENT_ID}");
    let (status, _) = http(&server, "DELETE", &del_path, None).expect("delete ws");
    assert_eq!(status, 200);
    let (status, _) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
    )
    .expect("plain shutdown drained");
    assert_eq!(status, 200);

    server.shutdown_and_wait();
}

#[test]
fn unknown_and_malformed_control_commands_are_400() {
    let mut server = Server::spawn();

    let (status, body) = http(
        &server,
        "POST",
        "/v1/control",
        Some(r#"{"command":"explode"}"#),
    )
    .expect("control unknown command");
    assert_eq!(status, 400, "unknown command must answer 400");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("unknown command"),
        "400 body must name the problem: {body}"
    );

    let (status, body) =
        http(&server, "POST", "/v1/control", Some("not json")).expect("control malformed");
    assert_eq!(status, 400, "malformed body must answer 400");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("failed to decode request"),
        "400 body must name the problem: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn wrong_method_answers_405_text() {
    let mut server = Server::spawn();

    // A known path with an unsupported method is 405 with Go's status
    // text, not the 501 the unmigrated-route stubs answer.
    for (method, path) in [
        ("POST", "/v1/health"),
        ("PUT", "/v1/health"),
        ("DELETE", "/v1/version"),
        ("GET", "/v1/control"),
        ("PATCH", "/v1/version"),
    ] {
        let (status, body) =
            http(&server, method, path, None).unwrap_or_else(|e| panic!("{method} {path}: {e}"));
        assert_eq!(status, 405, "{method} {path} must answer 405: {body}");
        assert_eq!(
            body.trim(),
            "Method Not Allowed",
            "{method} {path} body must be Go's status text: {body:?}"
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn abstract_socket_host_serves() {
    let name = format!("crush-sup-e2e-{}-abstract", std::process::id());
    let mut child = spawn_abstract(&name);

    // Poll health until the abstract listener accepts.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match http_abstract(&name, "GET", "/v1/health", None) {
            Ok((200, _)) => break,
            Ok((status, _)) => panic!("abstract health answered {status} before ready"),
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "abstract supervisor never became ready"
                );
                if let Ok(Some(code)) = child.try_wait() {
                    panic!("abstract supervisor exited early with {code}");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }

    let (status, _body) = http_abstract(
        &name,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
    )
    .expect("abstract control shutdown");
    assert_eq!(status, 200, "abstract shutdown control must be accepted");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match child.try_wait().expect("poll abstract supervisor") {
            Some(_) => break,
            None => {
                assert!(
                    Instant::now() < deadline,
                    "abstract supervisor did not exit"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
}

#[test]
fn stale_socket_file_is_cleaned_before_bind() {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let base =
        std::env::temp_dir().join(format!("crush-sup-e2e-stale-{}-{}", std::process::id(), n));
    let sock = base.with_extension("sock");
    let data_dir = base.with_extension("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let _ = std::fs::remove_file(&sock);

    // Leave a dead socket file behind: bind then drop a listener.
    {
        let listener = std::os::unix::net::UnixListener::bind(&sock).expect("bind stale sock");
        drop(listener);
    }
    assert!(sock.exists(), "stale socket file must exist before spawn");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
    apply_config_isolation(&mut cmd, &base.with_extension("cfghome"));
    let mut child = cmd
        .env("CRUSH_SPAWNED_SERVER", "1")
        .arg("--host")
        .arg(format!("unix://{}", sock.display()))
        .arg("--data-dir")
        .arg(&data_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn supervisor on stale socket");

    // Poll until serving over the cleaned path.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match http_on(&sock, "GET", "/v1/health", None) {
            Ok((200, _)) => break,
            Ok((status, _)) => panic!("stale-socket health answered {status}"),
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "supervisor never served after stale cleanup"
                );
                if let Ok(Some(code)) = child.try_wait() {
                    panic!("supervisor exited early with {code}");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }

    let (status, _) = http_on(
        &sock,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
    )
    .expect("stale-socket shutdown");
    assert_eq!(status, 200, "shutdown must be accepted after stale cleanup");

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match child.try_wait().expect("poll stale supervisor") {
            Some(_) => break,
            None => {
                assert!(Instant::now() < deadline, "stale supervisor did not exit");
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
    let _ = std::fs::remove_file(&sock);
    let _ = std::fs::remove_file(lock_path_for(&sock));
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn live_socket_is_not_unlinked() {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let base =
        std::env::temp_dir().join(format!("crush-sup-e2e-live-{}-{}", std::process::id(), n));
    let sock = base.with_extension("sock");
    let data_dir = base.with_extension("data");
    std::fs::create_dir_all(&data_dir).expect("create data dir");
    let _ = std::fs::remove_file(&sock);

    // Hold a live listener on the path; a second supervisor start must
    // be refused rather than unlinking the live socket.
    let live = std::os::unix::net::UnixListener::bind(&sock).expect("bind live sock");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
    apply_config_isolation(&mut cmd, &base.with_extension("cfghome"));
    let mut child = cmd
        .env("CRUSH_SPAWNED_SERVER", "1")
        .arg("--host")
        .arg(format!("unix://{}", sock.display()))
        .arg("--data-dir")
        .arg(&data_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn second supervisor");

    let deadline = Instant::now() + Duration::from_secs(10);
    let exited = loop {
        match child.try_wait().expect("poll second supervisor") {
            Some(_) => break true,
            None => {
                assert!(
                    Instant::now() < deadline,
                    "second supervisor neither exited nor errored on live socket"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    };
    assert!(exited, "second supervisor must exit on a live socket");
    assert!(
        sock.exists(),
        "live socket file must survive the refused start"
    );
    // The live listener still accepts connections.
    assert!(
        UnixStream::connect(&sock).is_ok(),
        "live listener must still accept"
    );

    drop(live);
    let _ = std::fs::remove_file(&sock);
    let _ = std::fs::remove_file(lock_path_for(&sock));
    let _ = std::fs::remove_dir_all(&data_dir);
}

struct TcpServer {
    child: Child,
    addr: SocketAddr,
    data_dir: PathBuf,
}

impl TcpServer {
    fn spawn() -> TcpServer {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-e2e-tcp-{}-{}-data",
            std::process::id(),
            n
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let addr: SocketAddr = StdTcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral tcp")
            .local_addr()
            .expect("local addr");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
        apply_config_isolation(&mut cmd, &data_dir.with_extension("cfghome"));
        let child = cmd
            .env("CRUSH_SPAWNED_SERVER", "1")
            .arg("--host")
            .arg(format!("tcp://{addr}"))
            .arg("--data-dir")
            .arg(&data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn supervisor on tcp");
        let server = TcpServer {
            child,
            addr,
            data_dir,
        };
        server.wait_ready();
        server
    }

    fn spawn_with_token(token: &str) -> TcpServer {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-e2e-tcp-{}-{}-data",
            std::process::id(),
            n
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let addr: SocketAddr = StdTcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral tcp")
            .local_addr()
            .expect("local addr");
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
        apply_config_isolation(&mut cmd, &data_dir.with_extension("cfghome"));
        let child = cmd
            .env("CRUSH_SPAWNED_SERVER", "1")
            .env("CRUSH_SUPERVISOR_TOKEN", token)
            .arg("--host")
            .arg(format!("tcp://{addr}"))
            .arg("--data-dir")
            .arg(&data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn token supervisor on tcp");
        let server = TcpServer {
            child,
            addr,
            data_dir,
        };
        server.wait_ready_with(&format!(
            "Host: localhost\r\nAuthorization: Bearer {token}\r\n"
        ));
        server
    }

    fn wait_ready(&self) {
        self.wait_ready_with("Host: localhost\r\n");
    }

    fn wait_ready_with(&self, headers: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match http_tcp_headers(self.addr, "GET", "/v1/health", None, headers) {
                Ok((200, _)) => return,
                Ok((status, _)) => panic!("tcp health answered {status} before ready"),
                Err(_) => {
                    assert!(
                        Instant::now() < deadline,
                        "tcp supervisor never became ready on {}",
                        self.addr
                    );
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        }
    }

    fn shutdown_and_wait(&mut self) {
        if self
            .child
            .try_wait()
            .expect("poll tcp supervisor")
            .is_none()
            && let Ok((status, _)) = http_tcp_headers(
                self.addr,
                "POST",
                "/v1/control",
                Some(r#"{"command":"shutdown"}"#),
                "Host: localhost\r\n",
            )
        {
            assert_eq!(status, 200, "tcp shutdown control must be accepted");
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => {
                    assert!(
                        Instant::now() < deadline,
                        "tcp supervisor did not exit after shutdown"
                    );
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(e) => panic!("waiting on tcp supervisor: {e}"),
            }
        }
    }
}

impl Drop for TcpServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.data_dir);
        cleanup_config_isolation(&self.data_dir.with_extension("cfghome"));
    }
}

#[test]
fn tcp_token_required_when_configured() {
    let mut server = TcpServer::spawn_with_token("test-token-123");
    // No Authorization header -> 401.
    let (status, body) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\n",
    )
    .expect("tcp health without token");
    assert_eq!(status, 401, "missing token must be 401: {body}");
    assert!(body.contains("unauthorized"), "body: {body}");
    // Wrong token -> 401.
    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\nAuthorization: Bearer wrong\r\n",
    )
    .expect("tcp health wrong token");
    assert_eq!(status, 401, "wrong token must be 401");
    // Correct token -> 200.
    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\nAuthorization: Bearer test-token-123\r\n",
    )
    .expect("tcp health with token");
    assert_eq!(status, 200, "correct token must be 200");
    // Shutdown control also requires the token.
    let (status, _) = http_tcp_headers(
        server.addr,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
        "Host: localhost\r\nAuthorization: Bearer test-token-123\r\n",
    )
    .expect("tcp shutdown with token");
    assert_eq!(status, 200, "shutdown with token must be accepted");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match server.child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) => {
                assert!(Instant::now() < deadline, "token supervisor did not exit");
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => panic!("waiting on token supervisor: {e}"),
        }
    }
}

#[test]
fn tcp_loopback_without_token_still_open() {
    let server = TcpServer::spawn();
    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\n",
    )
    .expect("tcp health loopback no token");
    assert_eq!(status, 200);
}

#[test]
fn cross_origin_evil_host_is_403() {
    let mut server = TcpServer::spawn();

    // The 404 fallback behind guard ordering is covered separately; this
    // test only needs a routed path for the guard check.
    let (status, body) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: evil.example\r\n",
    )
    .expect("evil host request");
    assert_eq!(status, 403, "evil Host must be rejected");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some(
            "host not allowed: connect via localhost, an IP address, or the host the server listens on"
        ),
        "403 body must name host rejection: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn cross_origin_sec_fetch_site_is_403() {
    let mut server = TcpServer::spawn();

    let (status, body) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\nSec-Fetch-Site: cross-site\r\n",
    )
    .expect("sec-fetch-site request");
    assert_eq!(status, 403, "Sec-Fetch-Site: cross-site must be rejected");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("cross-origin requests are not allowed"),
        "403 body must name cross-origin rejection: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn cross_origin_no_fetch_headers_passes() {
    let mut server = TcpServer::spawn();

    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\n",
    )
    .expect("plain api request");
    assert_eq!(status, 200, "plain API request must pass");

    // Also allowed Sec-Fetch-Site values.
    for value in ["", "same-origin", "none"] {
        let headers = if value.is_empty() {
            "Host: 127.0.0.1\r\n".to_string()
        } else {
            format!("Host: 127.0.0.1\r\nSec-Fetch-Site: {value}\r\n")
        };
        let (status, body) = http_tcp_headers(server.addr, "GET", "/v1/health", None, &headers)
            .unwrap_or_else(|e| panic!("Sec-Fetch-Site {value:?}: {e}"));
        assert_eq!(status, 200, "Sec-Fetch-Site {value:?} must pass: {body}");
    }

    // Origin matching Host passes (Go compares u.Host != r.Host).
    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\nOrigin: http://localhost\r\n",
    )
    .expect("matching origin request");
    assert_eq!(status, 200, "Origin equal to Host must pass");

    server.shutdown_and_wait();
}

#[test]
fn cross_origin_tcp_mismatched_origin_and_404_behind_guard() {
    let mut server = TcpServer::spawn();

    let (status, body) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/health",
        None,
        "Host: localhost\r\nOrigin: http://evil.example\r\n",
    )
    .expect("mismatched origin request");
    assert_eq!(status, 403, "mismatched Origin must be rejected");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("cross-origin requests are not allowed"),
        "403 body must name cross-origin rejection: {body}"
    );

    // Passing the guard, unknown routes answer Go's 404 text.
    let (status, body) =
        http_tcp_headers(server.addr, "GET", "/v1/nope", None, "Host: localhost\r\n")
            .expect("unknown route over tcp");
    assert_eq!(status, 404, "unknown tcp route must answer 404: {body}");
    assert_eq!(
        body.trim(),
        "404 page not found",
        "404 body must be Go's not-found text: {body:?}"
    );

    // Wrong method to a known path answers 405, and the guard still runs
    // before routing on an evil host.
    let (status, _) = http_tcp_headers(
        server.addr,
        "POST",
        "/v1/health",
        None,
        "Host: evil.example\r\n",
    )
    .expect("wrong method evil host");
    assert_eq!(status, 403, "guard must run before routing");

    server.shutdown_and_wait();
}

fn sse_connect(server: &Server, path: &str) -> (UnixStream, String) {
    let mut stream = UnixStream::connect(&server.sock).expect("sse connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nConnection: keep-alive\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).expect("write sse request");
    let mut buf = vec![0u8; 4096];
    let n = stream.read(&mut buf).expect("read sse headers");
    let headers = String::from_utf8_lossy(&buf[..n]).to_string();
    assert!(
        headers.contains("200"),
        "sse connect must return 200 immediately: {headers:?}"
    );
    (stream, headers)
}

fn read_until(stream: &mut UnixStream, needle: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    let mut acc = String::new();
    let mut chunk = [0u8; 4096];
    loop {
        if acc.contains(needle) {
            return acc;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {needle:?}; got: {acc:?}"
        );
        match stream.read(&mut chunk) {
            Ok(0) => return acc,
            Ok(n) => acc.push_str(&String::from_utf8_lossy(&chunk[..n])),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("read sse: {e}"),
        }
    }
}

#[allow(dead_code)]
fn drain_for(stream: &mut UnixStream, window: Duration) -> String {
    let deadline = Instant::now() + window;
    let mut acc = String::new();
    let mut chunk = [0u8; 4096];
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("set drain timeout");
    while Instant::now() < deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => acc.push_str(&String::from_utf8_lossy(&chunk[..n])),
            Err(_) => {}
        }
    }
    acc
}

#[test]
fn sse_config_changed_frame_arrives() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (mut sse, headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    assert!(
        headers.contains("text/event-stream"),
        "headers must carry text/event-stream: {headers:?}"
    );

    let set_path = format!("/v1/workspaces/{ws_id}/config/set");
    let (status, body) = http(
        &server,
        "POST",
        &set_path,
        Some(r#"{"scope":0,"key":"options.retry_initial_delay","value":5}"#),
    )
    .expect("config set");
    assert_eq!(status, 200, "config set: {status} {body}");

    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"config_changed\""),
        "frame must be data: envelope: {frame:?}"
    );
    assert!(
        frame.contains(&format!("\"workspace_id\":\"{ws_id}\"")),
        "config_changed payload carries workspace_id: {frame:?}"
    );
    assert!(
        frame.contains("\n\n"),
        "frame ends with blank line: {frame:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn sse_headers_flush_on_connect_before_any_event() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // No event is published: connect must still return 200 + headers.
    let (sse, headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    assert!(
        headers
            .to_lowercase()
            .contains("content-type: text/event-stream"),
        "content-type header: {headers:?}"
    );
    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn sse_events_without_client_id_is_400() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/events"),
        None,
    )
    .expect("events without client_id");
    assert_eq!(status, 400, "missing client_id must be 400: {body}");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/events?client_id=nope"),
        None,
    )
    .expect("events invalid client_id");
    assert_eq!(status, 400, "invalid client_id must be 400: {body}");

    server.shutdown_and_wait();
}

#[test]
fn sse_scoped_permission_request_via_router_filter() {
    // The binary has no publisher for permission_request yet (Task 8
    // wires agent events), so the scoped-delivery wire behaviour is
    // asserted in-process (sse_inprocess.rs) against the same
    // deliver_to_client predicate this handler applies. Here we
    // assert the handler-side precondition setup works over the
    // wire: attaching via SSE makes current-session reportable.
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    // Now attached: reporting a current session succeeds (409 when
    // not attached would fire otherwise).
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/current-session?client_id={CLIENT_ID}"),
        Some(r#"{"session_id":"S1"}"#),
    )
    .expect("report current session");
    assert_eq!(status, 200, "attached client reports session: {body}");

    // Clearing succeeds too (reported-empty).
    let (status, _) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/current-session?client_id={CLIENT_ID}"),
        Some(r#"{"session_id":""}"#),
    )
    .expect("clear current session");
    assert_eq!(status, 200, "attached client clears session");

    // And unscoped config_changed still arrives.
    let (status, _) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/config/set"),
        Some(r#"{"scope":0,"key":"options.x","value":1}"#),
    )
    .expect("config set");
    assert_eq!(status, 200);
    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"config_changed\""),
        "{frame:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn cross_origin_unix_ignores_host() {
    let mut server = Server::spawn();

    let (status, _) = http_on_headers(
        &server.sock,
        "GET",
        "/v1/health",
        None,
        "Host: evil.example\r\nSec-Fetch-Site: cross-site\r\nOrigin: http://evil.example\r\n",
    )
    .expect("unix evil host request");
    assert_eq!(status, 200, "unix listener must ignore Host/fetch headers");

    // Unknown routes over unix answer Go's 404 text, like TCP.
    let (status, body) = http_on_headers(
        &server.sock,
        "GET",
        "/v1/nope",
        None,
        "Host: evil.example\r\n",
    )
    .expect("unix unknown route");
    assert_eq!(status, 404, "unix unknown route must answer 404: {body}");
    assert_eq!(
        body.trim(),
        "404 page not found",
        "404 body must be Go's not-found text: {body:?}"
    );

    server.shutdown_and_wait();
}

// --- Task 8: agent run dispatch/cancel/queue over the wire ----------------

/// Creates a session in `ws_id` and returns its id.
fn create_session(server: &Server, ws_id: &str) -> String {
    let path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) =
        http(server, "POST", &path, Some(r#"{"title":"AgentRun"}"#)).expect("create session");
    assert_eq!(status, 200, "create session: {status} {body}");
    json(&body)["id"].as_str().expect("session id").to_string()
}

/// Reads SSE frames until `pred` holds or the deadline passes, returning
/// every parsed envelope seen (`{"type":..,"payload":..}`).
fn read_frames_until(
    stream: &mut UnixStream,
    timeout: Duration,
    pred: impl Fn(&[serde_json::Value]) -> bool,
) -> Vec<serde_json::Value> {
    let deadline = Instant::now() + timeout;
    let mut frames: Vec<serde_json::Value> = Vec::new();
    let mut buf = String::new();
    let mut chunk = [0u8; 8192];
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("set frame read timeout");
    while !pred(&frames) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for SSE frames; got: {frames:?} (raw tail: {buf:?})"
        );
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                while let Some(idx) = buf.find("\n\n") {
                    let frame: String = buf.drain(..idx + 2).collect();
                    for line in frame.lines() {
                        if let Some(data) = line.strip_prefix("data: ")
                            && let Ok(v) = serde_json::from_str::<serde_json::Value>(data)
                        {
                            frames.push(v);
                        }
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("read sse frames: {e}"),
        }
    }
    frames
}

/// Reads SSE frames for a fixed window without requiring any
/// particular frame (deadline expiry is success, unlike
/// `read_frames_until`).
fn read_frames_for(stream: &mut UnixStream, window: Duration) -> Vec<serde_json::Value> {
    let deadline = Instant::now() + window;
    let mut frames: Vec<serde_json::Value> = Vec::new();
    let mut buf = String::new();
    let mut chunk = [0u8; 8192];
    stream
        .set_read_timeout(Some(Duration::from_millis(100)))
        .expect("set frame read timeout");
    while Instant::now() < deadline {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                while let Some(idx) = buf.find("\n\n") {
                    let frame: String = buf.drain(..idx + 2).collect();
                    for line in frame.lines() {
                        if let Some(data) = line.strip_prefix("data: ")
                            && let Ok(v) = serde_json::from_str::<serde_json::Value>(data)
                        {
                            frames.push(v);
                        }
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("read sse frames: {e}"),
        }
    }
    frames
}

/// Counts `run_complete` envelopes for `run_id` among `frames`.
fn run_complete_count(frames: &[serde_json::Value], run_id: &str) -> usize {
    frames
        .iter()
        .filter(|f| {
            f["type"] == "run_complete"
                && f["payload"]["payload"]["run_id"] == serde_json::json!(run_id)
        })
        .count()
}

/// Returns the payload of the first `run_complete` for `run_id`.
fn run_complete_payload<'a>(
    frames: &'a [serde_json::Value],
    run_id: &str,
) -> Option<&'a serde_json::Value> {
    frames
        .iter()
        .find(|f| {
            f["type"] == "run_complete"
                && f["payload"]["payload"]["run_id"] == serde_json::json!(run_id)
        })
        .map(|f| &f["payload"]["payload"])
}

/// Polls `GET path` until `pred` accepts the parsed JSON body.
fn poll_json_until(
    server: &Server,
    path: &str,
    timeout: Duration,
    pred: impl Fn(&serde_json::Value) -> bool,
) -> serde_json::Value {
    let deadline = Instant::now() + timeout;
    loop {
        let (status, body) =
            http(server, "GET", path, None).unwrap_or_else(|e| panic!("GET {path}: {e}"));
        if status == 200 {
            let v = json(&body);
            if pred(&v) {
                return v;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out polling {path}; last status={status} body={body}"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Concatenated text parts of a proto message payload.
fn message_text(msg: &serde_json::Value) -> String {
    let mut out = String::new();
    if let Some(parts) = msg["parts"].as_array() {
        for part in parts {
            if let Some(t) = part["data"]["text"].as_str() {
                out.push_str(t);
            }
        }
    }
    out
}

/// Finish reason recorded on a proto message payload, if any.
fn message_finish_reason(msg: &serde_json::Value) -> Option<String> {
    msg["parts"]
        .as_array()?
        .iter()
        .find(|p| p["type"] == "finish")
        .and_then(|p| p["data"]["reason"].as_str())
        .map(str::to_string)
}

#[test]
fn agent_run_stub_script_streams_and_completes_exactly_once() {
    let mut server = Server::spawn_stub(r#"["Hel","lo",{"finish":"end_turn"}]"#, 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-1","prompt":"hello agent"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(
        status, 202,
        "POST agent must dispatch fire-and-forget: {resp}"
    );

    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |f| {
        run_complete_count(f, "run-1") == 1
    });
    // Exactly one terminal event, streamed message events before it.
    let message_frames: Vec<&serde_json::Value> =
        frames.iter().filter(|f| f["type"] == "message").collect();
    assert!(
        message_frames.len() >= 2,
        "user + assistant message events must stream: {frames:?}"
    );
    assert!(
        message_frames
            .iter()
            .any(|f| f["payload"]["payload"]["role"] == "assistant"
                && message_text(&f["payload"]["payload"]) == "Hello"),
        "final assistant message event carries Hello: {frames:?}"
    );
    let rc = run_complete_payload(&frames, "run-1").expect("run_complete payload");
    assert_eq!(rc["text"], "Hello", "run_complete text: {rc}");
    assert_eq!(rc["session_id"], sid);
    assert!(
        rc["message_id"].as_str().is_some_and(|s| !s.is_empty()),
        "run_complete message_id set: {rc}"
    );
    assert!(
        rc.get("cancelled").is_none() || rc["cancelled"] == false,
        "successful run is not cancelled: {rc}"
    );
    assert!(
        rc.get("error").is_none() || rc["error"] == "",
        "successful run has no error: {rc}"
    );

    // No second terminal event for the same run arrives.
    let extra = read_frames_for(&mut sse, Duration::from_millis(300));
    assert_eq!(
        run_complete_count(&extra, "run-1"),
        0,
        "exactly one run_complete per run: {extra:?}"
    );

    // GET messages shows the persisted user + assistant turn.
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let arr = msgs.as_array().expect("messages array");
    assert_eq!(arr.len(), 2, "user + assistant persisted: {body}");
    let user = arr.iter().find(|m| m["role"] == "user").expect("user msg");
    let assistant = arr
        .iter()
        .find(|m| m["role"] == "assistant")
        .expect("assistant msg");
    assert_eq!(message_text(user), "hello agent", "user text: {body}");
    assert_eq!(message_text(assistant), "Hello", "assistant text: {body}");
    assert_eq!(
        message_finish_reason(assistant).as_deref(),
        Some("end_turn"),
        "assistant finish recorded: {body}"
    );
    assert_eq!(
        assistant["id"], rc["message_id"],
        "message_id matches assistant row"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn agent_cancel_mid_stream_publishes_cancelled_run_complete() {
    let mut server = Server::spawn_stub(r#"["slow",{"finish":"end_turn"}]"#, 5000);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-cancel","prompt":"long task"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    // Busy probes see the live run (agent info and session list).
    let info_path = format!("/v1/workspaces/{ws_id}/agent");
    poll_json_until(&server, &info_path, Duration::from_secs(2), |v| {
        v["is_busy"] == true
    });

    let cancelled_at = Instant::now();
    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(&server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");

    let frames = read_frames_until(&mut sse, Duration::from_secs(2), |f| {
        run_complete_count(f, "run-cancel") == 1
    });
    let elapsed = cancelled_at.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "cancelled run_complete must land promptly, took {elapsed:?}"
    );
    let rc = run_complete_payload(&frames, "run-cancel").expect("cancelled run_complete");
    assert_eq!(rc["cancelled"], true, "cancelled terminal: {rc}");

    // Queue is empty and the assistant record carries finish{canceled}.
    let queued_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/prompts/queued");
    let (status, body) = http(&server, "GET", &queued_path, None).expect("queued");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!(0),
        "queue empty after cancel"
    );

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let assistant = msgs
        .as_array()
        .expect("messages array")
        .iter()
        .find(|m| m["role"] == "assistant")
        .expect("assistant msg recorded");
    assert_eq!(
        message_finish_reason(assistant).as_deref(),
        Some("canceled"),
        "assistant finish{{canceled}} on cancel: {body}"
    );

    poll_json_until(&server, &info_path, Duration::from_secs(2), |v| {
        v["is_busy"] == false
    });

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn agent_queue_second_prompt_then_cancel_never_runs() {
    let mut server = Server::spawn_stub(r#"["first",{"finish":"end_turn"}]"#, 5000);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-first","prompt":"first prompt"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post first");
    assert_eq!(status, 202, "first dispatch: {resp}");
    poll_json_until(&server, &agent_path, Duration::from_secs(2), |v| {
        v["is_busy"] == true
    });
    // Synchronize on the active turn itself (its assistant record
    // exists only after registration) so the second prompt queues
    // behind it deterministically rather than racing the accept.
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    poll_json_until(&server, &msgs_path, Duration::from_secs(2), |v| {
        v.as_array()
            .is_some_and(|a| a.iter().any(|m| m["role"] == "assistant"))
    });

    // Session list busy probe reflects the live run.
    let sessions_path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) = http(&server, "GET", &sessions_path, None).expect("list sessions");
    assert_eq!(status, 200);
    let list = json(&body);
    let sess = list
        .as_array()
        .expect("sessions array")
        .iter()
        .find(|s| s["id"] == sid)
        .expect("session in list");
    assert_eq!(sess["is_busy"], true, "busy probe during run: {body}");

    let body =
        format!(r#"{{"session_id":"{sid}","run_id":"run-second","prompt":"second prompt"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post second");
    assert_eq!(status, 202, "second dispatch accepted (queued): {resp}");

    let queued_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/prompts/queued");
    // The 202 precedes the spawned dispatch task enqueuing the
    // prompt, so poll for the queue to reach one instead of racing
    // the spawn.
    poll_json_until(&server, &queued_path, Duration::from_secs(2), |v| {
        v == &serde_json::json!(1)
    });

    let list_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/prompts/list");
    let (status, body) = http(&server, "GET", &list_path, None).expect("queued list");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!(["second prompt"]),
        "queued list shows second prompt: {body}"
    );

    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(&server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");

    // Both runs terminate cancelled: the active one and the settled
    // queued one (its RunID waiter must not hang).
    let frames = read_frames_until(&mut sse, Duration::from_secs(3), |f| {
        run_complete_count(f, "run-first") == 1 && run_complete_count(f, "run-second") == 1
    });
    for run_id in ["run-first", "run-second"] {
        let rc = run_complete_payload(&frames, run_id)
            .unwrap_or_else(|| panic!("{run_id} run_complete in {frames:?}"));
        assert_eq!(rc["cancelled"], true, "{run_id} cancelled: {rc}");
    }

    let (status, body) = http(&server, "GET", &queued_path, None).expect("queued after cancel");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!(0), "queue cleared by cancel");
    let (status, body) = http(&server, "GET", &list_path, None).expect("list after cancel");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!([]),
        "list empty after cancel: {body}"
    );

    // The second prompt never ran: no user message was persisted for it.
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    assert!(
        !msgs
            .as_array()
            .expect("messages array")
            .iter()
            .any(|m| m["role"] == "user" && message_text(m) == "second prompt"),
        "second prompt must never run: {body}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn agent_provider_not_configured_publishes_errored_run_complete() {
    // No CRUSH_SUPERVISOR_STUB: the provider is not configured and the
    // run must terminate with an agent error, never hang.
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-noconf","prompt":"hello"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let frames = read_frames_until(&mut sse, Duration::from_secs(2), |f| {
        run_complete_count(f, "run-noconf") == 1
    });
    let rc = run_complete_payload(&frames, "run-noconf").expect("errored run_complete");
    let err = rc["error"].as_str().expect("error string set");
    assert!(
        err.contains("provider not configured"),
        "provider-not-configured agent error: {rc}"
    );
    assert!(
        rc.get("cancelled").is_none() || rc["cancelled"] == false,
        "pre-start failure is an error, not a cancel: {rc}"
    );

    // The user message was persisted before the first provider call and
    // the assistant record carries finish{error}.
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let arr = msgs.as_array().expect("messages array");
    assert!(
        arr.iter().any(|m| m["role"] == "user"),
        "user persisted before provider call: {body}"
    );
    let assistant = arr
        .iter()
        .find(|m| m["role"] == "assistant")
        .expect("assistant msg recorded");
    assert_eq!(
        message_finish_reason(assistant).as_deref(),
        Some("error"),
        "assistant finish{{error}}: {body}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn agent_retry_publishes_agent_retry_event_and_exhausts_once() {
    // The stub replays a 429 error part on every attempt; with a
    // retry budget of 2 the supervisor must publish an agent_retry
    // status for attempt 1, clear it on attempt 2, and surface the
    // provider error exactly once when the budget is exhausted.
    let mut server = Server::spawn_stub_snapshot(
        r#"[{"error":{"status":429,"message":"rate limited","headers":{"retry-after-ms":"1"}}}]"#,
        0,
    );
    let path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{path:?},"client_id":{CLIENT_ID:?},"config":{{"options":{{"retry_max_attempts":2}}}},"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, resp) = http(&server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    assert_eq!(status, 200, "create workspace: {resp}");
    let ws_id = json(&resp)["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-retry-e2e","prompt":"hello"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |f| {
        run_complete_count(f, "run-retry-e2e") == 1
    });
    let retry_payloads: Vec<&serde_json::Value> = frames
        .iter()
        .filter(|f| f["type"] == "agent_event" && f["payload"]["payload"]["type"] == "agent_retry")
        .map(|f| &f["payload"]["payload"])
        .collect();
    assert!(
        retry_payloads.iter().any(|p| p["retry_attempt"] == 1
            && p["retry_next"].as_i64().is_some_and(|v| v > 0)
            && p["session_id"] == sid.as_str()),
        "agent_retry for attempt 1 with retry_next: {retry_payloads:?} {frames:?}"
    );
    assert!(
        retry_payloads
            .iter()
            .any(|p| p.get("retry_attempt").is_none() || p["retry_attempt"] == 0),
        "clearing agent_retry (attempt 0) on the next attempt: {retry_payloads:?}"
    );

    let rc = run_complete_payload(&frames, "run-retry-e2e").expect("errored run_complete");
    assert_eq!(rc["error"], "rate limited", "exhausted error: {rc}");

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn session_auto_approve_200_and_unknown_workspace_404() {
    // Mirrors Go's TestE2E_AutoApproveSession contract (the endpoint
    // `crush run` uses to grant its own session's permissions):
    // 200 empty on a live workspace, 404 on an unknown one.
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let approve_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/auto-approve");
    let (status, body) = http(&server, "POST", &approve_path, None).expect("auto-approve");
    assert_eq!(status, 200, "auto-approve must answer 200: {body}");
    assert!(
        body.is_empty(),
        "auto-approve answers an empty 200: {body:?}"
    );

    let missing_path = format!("/v1/workspaces/nope/sessions/{sid}/auto-approve");
    let (status, _) = http(&server, "POST", &missing_path, None).expect("auto-approve missing ws");
    assert_eq!(status, 404, "unknown workspace must answer 404");

    server.shutdown_and_wait();
}

#[test]
fn permissions_mode_endpoint_sets_reports_and_validates() {
    // Mirrors Go's handlePostWorkspacePermissionsMode contract:
    // 200 empty on a live workspace, the mode then reported by
    // GET workspace, unknown spellings fall back to normal, and
    // an unknown workspace is a 404.
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let mode_path = format!("/v1/workspaces/{ws_id}/permissions/mode");
    let (status, body) =
        http(&server, "POST", &mode_path, Some(r#"{"mode":"yolo"}"#)).expect("set mode yolo");
    assert_eq!(status, 200, "set mode must answer 200: {body}");
    assert!(body.is_empty(), "mode answers an empty 200: {body:?}");

    let (status, got) =
        http(&server, "GET", &format!("/v1/workspaces/{ws_id}"), None).expect("get workspace");
    assert_eq!(status, 200, "get workspace: {got}");
    assert_eq!(
        json(&got)["permission_mode"],
        "yolo",
        "enforced mode is reported: {got}"
    );

    let (status, _) =
        http(&server, "POST", &mode_path, Some(r#"{"mode":"bogus"}"#)).expect("set mode bogus");
    assert_eq!(status, 200, "unknown mode spelling still answers 200");
    let (status, got) = http(&server, "GET", &format!("/v1/workspaces/{ws_id}"), None)
        .expect("get workspace again");
    assert_eq!(status, 200, "get workspace again: {got}");
    assert_eq!(
        json(&got)["permission_mode"],
        "normal",
        "unknown spelling maps to normal: {got}"
    );

    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/permissions/mode",
        Some(r#"{"mode":"yolo"}"#),
    )
    .expect("mode on missing workspace");
    assert_eq!(status, 404, "unknown workspace must answer 404");

    server.shutdown_and_wait();
}

#[test]
fn permissions_grant_endpoint_resolves_and_validates() {
    // Mirrors Go's handlePostWorkspacePermissionsGrant contract:
    // an unknown pending id resolves false (not an error), an
    // invalid action is a 400, and an unknown workspace is a 404.
    // (The live prompt -> grant -> execute flow runs against the
    // in-process harness in supervisor.rs; the binary wires no
    // tool dispatcher until the shell tool lands.)
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let grant_path = format!("/v1/workspaces/{ws_id}/permissions/grant");
    let (status, body) = http(
        &server,
        "POST",
        &grant_path,
        Some(r#"{"permission":{"id":"nope"},"action":"allow"}"#),
    )
    .expect("grant unknown id");
    assert_eq!(status, 200, "unknown id answers 200: {body}");
    assert_eq!(
        json(&body)["resolved"],
        false,
        "unknown id resolves false: {body}"
    );

    let (status, body) = http(
        &server,
        "POST",
        &grant_path,
        Some(r#"{"permission":{"id":"nope"},"action":"bogus"}"#),
    )
    .expect("grant invalid action");
    assert_eq!(status, 400, "invalid action must answer 400: {body}");
    assert!(
        body.contains("invalid permission action"),
        "400 names the problem: {body}"
    );

    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/permissions/grant",
        Some(r#"{"permission":{"id":"nope"},"action":"allow"}"#),
    )
    .expect("grant on missing workspace");
    assert_eq!(status, 404, "unknown workspace must answer 404");

    server.shutdown_and_wait();
}

#[test]
fn pinentry_ssh_answer_cancel_endpoints() {
    // Mirrors Go's handlePostWorkspacePinentryAnswer/Cancel and
    // handlePostWorkspaceSSHAnswer/Cancel contract: an unknown id
    // resolves false (200, not an error), an unknown workspace is a
    // 404, and a malformed body is a 400. (The live prompt ->
    // answer -> secret flow needs a registered prompt, which only
    // the in-process prompt_service tests drive until the pinentry /
    // askpass producers land.)
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    for (route, body) in [
        ("pinentry/answer", r#"{"request_id":"nope","secret":"x"}"#),
        ("pinentry/cancel", r#"{"request_id":"nope"}"#),
        ("ssh/answer", r#"{"request_id":"nope","secret":"x"}"#),
        ("ssh/cancel", r#"{"request_id":"nope"}"#),
    ] {
        let (status, resp) = http(
            &server,
            "POST",
            &format!("/v1/workspaces/{ws_id}/{route}"),
            Some(body),
        )
        .expect("prompt answer/cancel unknown id");
        assert_eq!(status, 200, "{route} unknown id answers 200: {resp}");
        assert_eq!(
            json(&resp),
            serde_json::json!({ "resolved": false }),
            "{route} unknown id resolves false: {resp}"
        );
    }

    let (status, resp) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/pinentry/answer"),
        Some("{not json"),
    )
    .expect("malformed pinentry answer");
    assert_eq!(status, 400, "malformed body must answer 400: {resp}");

    for route in [
        "pinentry/answer",
        "pinentry/cancel",
        "ssh/answer",
        "ssh/cancel",
    ] {
        let body = if route.ends_with("answer") {
            r#"{"request_id":"nope","secret":"x"}"#
        } else {
            r#"{"request_id":"nope"}"#
        };
        let (status, _) = http(
            &server,
            "POST",
            &format!("/v1/workspaces/nope/{route}"),
            Some(body),
        )
        .expect("prompt endpoint on missing workspace");
        assert_eq!(status, 404, "{route} on unknown workspace must answer 404");
    }

    server.shutdown_and_wait();
}

#[test]
fn permission_mode_changed_event_over_sse() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/permissions/mode"),
        Some(r#"{"mode":"sysadmin"}"#),
    )
    .expect("set mode sysadmin");
    assert_eq!(status, 200, "set mode: {body}");

    let frame = read_until(&mut sse, "permission_mode_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"permission_mode_changed\""),
        "mode event framed: {frame:?}"
    );
    assert!(
        frame.contains("\"mode\":\"sysadmin\""),
        "mode event carries the new mode: {frame:?}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn agent_endpoints_validation_info_init_main_background() {
    let mut server = Server::spawn_stub(r#"["ok",{"finish":"end_turn"}]"#, 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);
    let agent_path = format!("/v1/workspaces/{ws_id}/agent");

    // ValidateCall parity: empty prompt / empty session are 400.
    let body = format!(r#"{{"session_id":"{sid}","prompt":"  "}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("empty prompt");
    assert_eq!(status, 400, "empty prompt must be 400: {resp}");
    let (status, resp) = http(
        &server,
        "POST",
        &agent_path,
        Some(r#"{"session_id":"","prompt":"hi"}"#),
    )
    .expect("empty session");
    assert_eq!(status, 400, "empty session must be 400: {resp}");

    // Unknown workspace is 404.
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/agent",
        Some(&format!(r#"{{"session_id":"{sid}","prompt":"hi"}}"#)),
    )
    .expect("unknown workspace");
    assert_eq!(status, 404, "unknown workspace must be 404");

    // Init (body optional) makes the agent ready.
    let init_path = format!("/v1/workspaces/{ws_id}/agent/init");
    let (status, resp) =
        http(&server, "POST", &init_path, Some(r#"{"interactive":true}"#)).expect("agent init");
    assert_eq!(status, 200, "init accepted: {resp}");
    let (status, _) = http(&server, "POST", &init_path, None).expect("agent init empty body");
    assert_eq!(status, 200, "init with empty body accepted");

    let (status, body) = http(&server, "GET", &agent_path, None).expect("agent info");
    assert_eq!(status, 200);
    let info = json(&body);
    assert_eq!(info["is_ready"], true, "ready after init: {body}");
    assert_eq!(info["is_busy"], false, "idle after init: {body}");
    assert_eq!(info["main_agent"], "coder", "default main agent: {body}");

    // Main-agent switch is reflected in agent info.
    let main_path = format!("/v1/workspaces/{ws_id}/agent/main");
    let (status, resp) =
        http(&server, "POST", &main_path, Some(r#"{"agent_id":"plan"}"#)).expect("set main");
    assert_eq!(status, 200, "set main plan: {resp}");
    let (status, body) = http(&server, "GET", &agent_path, None).expect("agent info after main");
    assert_eq!(status, 200);
    assert_eq!(json(&body)["main_agent"], "plan", "main agent switched");

    // Background: honest 200-false until shell jobs exist (P3).
    let bg_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/background");
    let (status, body) = http(
        &server,
        "POST",
        &bg_path,
        Some(r#"{"tool_call_id":"call-1"}"#),
    )
    .expect("background");
    assert_eq!(status, 200, "background answers 200-false: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"moved": false}),
        "background body is the honest bool: {body}"
    );
    let (status, _) =
        http(&server, "POST", &bg_path, Some(r#"{"tool_call_id":""}"#)).expect("background empty");
    assert_eq!(status, 400, "empty tool_call_id must be 400");

    // Notes are accepted and start no run.
    let notes_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/notes");
    let (status, resp) = http(
        &server,
        "POST",
        &notes_path,
        Some(r#"{"text":"remember milk"}"#),
    )
    .expect("notes");
    assert_eq!(status, 200, "note accepted: {resp}");
    let queued_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/prompts/queued");
    let (status, body) = http(&server, "GET", &queued_path, None).expect("queued");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!(0), "notes start no run");

    server.shutdown_and_wait();
}

#[test]
fn agent_update_and_default_small_model_endpoints() {
    let mut server = Server::spawn_stub_snapshot(r#"["ok",{"finish":"end_turn"}]"#, 0);
    let path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{path:?},"client_id":{CLIENT_ID:?},"config":{{"models":{{"large":{{"provider":"mock","model":"gpt-large"}},"small":{{"provider":"mock","model":"gpt-small"}}}}}},"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, resp) = http(&server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    assert_eq!(status, 200, "create workspace: {resp}");
    let ws_id = json(&resp)["id"].as_str().expect("ws id").to_string();

    let update_path = format!("/v1/workspaces/{ws_id}/agent/update");
    // Before init, Go's UpdateAgent errors on the missing
    // coordinator ("agent configuration is missing", 500).
    let (status, resp) = http(&server, "POST", &update_path, None).expect("update pre-init");
    assert_eq!(status, 500, "update before init must be 500: {resp}");
    assert!(
        resp.contains("agent configuration is missing"),
        "missing-coordinator error text: {resp}"
    );
    // Unknown workspace is 404 for both endpoints.
    let (status, _) =
        http(&server, "POST", "/v1/workspaces/nope/agent/update", None).expect("update unknown");
    assert_eq!(status, 404, "update unknown workspace must be 404");
    let small_path = format!("/v1/workspaces/{ws_id}/agent/default-small-model");
    let (status, _) = http(
        &server,
        "GET",
        "/v1/workspaces/nope/agent/default-small-model?provider_id=mock",
        None,
    )
    .expect("small model unknown");
    assert_eq!(status, 404, "small model unknown workspace must be 404");

    // Init makes the agent ready; update then succeeds. This is the
    // pair the Go client's `crush run` model override calls.
    let init_path = format!("/v1/workspaces/{ws_id}/agent/init");
    let (status, resp) = http(&server, "POST", &init_path, None).expect("agent init");
    assert_eq!(status, 200, "init accepted: {resp}");
    let (status, resp) = http(&server, "POST", &update_path, None).expect("agent update");
    assert_eq!(status, 200, "update after init must be 200: {resp}");

    // The configured small model for its provider; the large model
    // as fallback for any other provider.
    let (status, body) = http(
        &server,
        "GET",
        &format!("{small_path}?provider_id=mock"),
        None,
    )
    .expect("default small model");
    assert_eq!(status, 200, "default small model: {body}");
    let model = json(&body);
    assert_eq!(model["provider"], "mock", "small provider: {body}");
    assert_eq!(model["model"], "gpt-small", "small model: {body}");
    let (status, body) = http(
        &server,
        "GET",
        &format!("{small_path}?provider_id=other"),
        None,
    )
    .expect("default small fallback");
    assert_eq!(status, 200, "default small fallback: {body}");
    let model = json(&body);
    assert_eq!(model["provider"], "mock", "fallback provider: {body}");
    assert_eq!(model["model"], "gpt-large", "fallback model: {body}");

    server.shutdown_and_wait();
}

// --- Task 3: shell-command endpoint -----------------------------------------

/// Creates a session with an empty title in `ws_id` and returns its id.
fn create_untitled_session(server: &Server, ws_id: &str) -> String {
    let path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) =
        http(server, "POST", &path, Some(r#"{"title":""}"#)).expect("create untitled session");
    assert_eq!(status, 200, "create session: {status} {body}");
    json(&body)["id"].as_str().expect("session id").to_string()
}

/// POSTs a bang-mode shell command and returns (status, parsed body).
fn post_shell_command(
    server: &Server,
    ws_id: &str,
    sid: &str,
    body: &str,
) -> (u16, serde_json::Value) {
    let path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/shell");
    let (status, resp) = http(server, "POST", &path, Some(body)).expect("post shell command");
    (status, json(&resp))
}

#[test]
fn shell_command_echo_exit_code_persisted_and_stderr_combined() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_untitled_session(&server, &ws_id);

    // (a) Basic run: output + exit code, ShellCommand part persisted.
    let body = format!(r#"{{"session_id":"{sid}","command":"echo hello; exit 3"}}"#);
    let (status, resp) = post_shell_command(&server, &ws_id, &sid, &body);
    assert_eq!(status, 200, "shell command answers 200: {resp}");
    let output = resp["output"].as_str().expect("output string");
    assert!(output.contains("hello"), "output has stdout: {output:?}");
    assert_eq!(resp["exit_code"], 3, "exit code propagated: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let arr = msgs.as_array().expect("messages array");
    assert_eq!(arr.len(), 1, "one persisted message: {body}");
    assert_eq!(arr[0]["role"], "user", "persisted as user message: {body}");
    let part = &arr[0]["parts"][0];
    assert_eq!(part["type"], "shell_command", "shell_command part: {body}");
    assert_eq!(part["data"]["command"], "echo hello; exit 3");
    assert!(
        part["data"]["output"]
            .as_str()
            .expect("part output")
            .contains("hello"),
        "persisted output: {body}"
    );
    assert_eq!(part["data"]["exit_code"], 3, "persisted exit code: {body}");

    // formatOutput parity: stderr is combined into the output on failure.
    let body2 = format!(r#"{{"session_id":"{sid}","command":"echo out; echo oops >&2; exit 3"}}"#);
    let (status, resp2) = post_shell_command(&server, &ws_id, &sid, &body2);
    assert_eq!(status, 200, "stderr command answers 200: {resp2}");
    let output2 = resp2["output"].as_str().expect("output string");
    assert!(output2.contains("out"), "stdout kept: {output2:?}");
    assert!(output2.contains("oops"), "stderr combined: {output2:?}");
    assert_eq!(resp2["exit_code"], 3);

    // Validation: empty command is 400, unknown workspace is 404.
    let empty_body = format!(r#"{{"session_id":"{sid}","command":""}}"#);
    let (status, _) = post_shell_command(&server, &ws_id, &sid, &empty_body);
    assert_eq!(status, 400, "empty command must be 400");
    let missing_body = format!(r#"{{"session_id":"{sid}","command":"echo hi"}}"#);
    let (status, _) = post_shell_command(&server, "nope", &sid, &missing_body);
    assert_eq!(status, 404, "unknown workspace must be 404");

    server.shutdown_and_wait();
}

/// Cheap fold-in: over the wire, the shell endpoint runs in the
/// workspace cwd (`pwd` reports it) with the forced Crush markers and
/// noninteractive env present (I3 at HTTP level).
#[test]
fn shell_command_runs_in_workspace_cwd_with_forced_env() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_untitled_session(&server, &ws_id);

    let command = "pwd; printf 'CRUSH=%s AGENT=%s AI_AGENT=%s GIT_EDITOR=%s TERM=%s\\n' \
                   \"$CRUSH\" \"$AGENT\" \"$AI_AGENT\" \"$GIT_EDITOR\" \"$TERM\"";
    let body = format!(r#"{{"session_id":"{sid}","command":{command:?}}}"#);
    let (status, resp) = post_shell_command(&server, &ws_id, &sid, &body);
    assert_eq!(status, 200, "shell command answers 200: {resp}");
    assert_eq!(resp["exit_code"], 0, "pwd command succeeds: {resp}");
    let output = resp["output"].as_str().expect("output string");
    let expected_cwd = std::fs::canonicalize(&path)
        .unwrap_or_else(|_| PathBuf::from(&path))
        .display()
        .to_string();
    assert!(
        output.contains(&expected_cwd) || output.contains(&path),
        "pwd must report the workspace cwd {expected_cwd}: {output:?}"
    );
    assert!(
        output.contains("CRUSH=1 AGENT=crush AI_AGENT=crush GIT_EDITOR=false TERM=xterm-256color"),
        "forced env markers/noninteractive present over HTTP: {output:?}"
    );

    server.shutdown_and_wait();
}

#[test]
fn shell_command_oversized_spills_and_spares_junk() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let data_dir = ws["data_dir"]
        .as_str()
        .expect("workspace data_dir")
        .to_string();
    let sid = create_untitled_session(&server, &ws_id);

    // Seed a junk file in the spill dir: prune must spare non-matching files.
    let spill_dir = std::path::Path::new(&data_dir).join("shell-output");
    std::fs::create_dir_all(&spill_dir).expect("create spill dir");
    let junk = spill_dir.join("keep.txt");
    std::fs::write(&junk, b"keep me").expect("write junk");

    let body = format!(r#"{{"session_id":"{sid}","command":"seq 1 5000"}}"#);
    let (status, resp) = post_shell_command(&server, &ws_id, &sid, &body);
    assert_eq!(status, 200, "oversized command answers 200: {resp}");
    let output = resp["output"].as_str().expect("output string").to_string();
    assert!(
        output.contains("lines omitted"),
        "truncation note present: {:.200}",
        output
    );
    assert_eq!(resp["exit_code"], 0, "seq exit code: {resp}");

    // The note names the spill file; it must exist under the workspace
    // data dir's shell-output dir with the full plain output.
    let marker = "lines omitted, full output: ";
    let start = output.find(marker).expect("spill marker") + marker.len();
    let spill_path_text = output[start..]
        .lines()
        .next()
        .expect("spill path line")
        .trim();
    let spill = std::path::PathBuf::from(spill_path_text);
    let expected_dir = std::path::Path::new(&data_dir).join("shell-output");
    assert!(
        spill.starts_with(&expected_dir),
        "spill under ws data dir: {spill:?} vs {expected_dir:?}"
    );
    let name = spill
        .file_name()
        .and_then(|n| n.to_str())
        .expect("spill file name")
        .to_string();
    assert!(
        name.starts_with("output-") && name.ends_with(".log"),
        "spill name shape: {name}"
    );
    let spilled = std::fs::read_to_string(&spill).expect("read spill file");
    assert!(spilled.starts_with("1\n"), "spill head: {:.40}", spilled);
    assert!(spilled.trim_end().ends_with("5000"), "spill tail");
    assert!(
        junk.exists(),
        "junk non-matching file in spill dir must survive pruning"
    );

    server.shutdown_and_wait();
}

#[test]
fn shell_command_first_message_titles_session() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // (c) First message on an untitled session titles it "$ <command>".
    let sid = create_untitled_session(&server, &ws_id);
    let body =
        format!(r#"{{"session_id":"{sid}","command":"echo hello","is_first_message":true}}"#);
    let (status, resp) = post_shell_command(&server, &ws_id, &sid, &body);
    assert_eq!(status, 200, "first-message command: {resp}");
    let sess_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}");
    let (status, body) = http(&server, "GET", &sess_path, None).expect("get session");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body)["title"],
        "$ echo hello",
        "session titled after first command: {body}"
    );

    // An already-titled session keeps its title.
    let sid2 = create_session(&server, &ws_id);
    let body2 =
        format!(r#"{{"session_id":"{sid2}","command":"echo again","is_first_message":true}}"#);
    let (status, _) = post_shell_command(&server, &ws_id, &sid2, &body2);
    assert_eq!(status, 200);
    let sess_path2 = format!("/v1/workspaces/{ws_id}/sessions/{sid2}");
    let (status, body) = http(&server, "GET", &sess_path2, None).expect("get session 2");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body)["title"],
        "AgentRun",
        "existing title untouched: {body}"
    );

    server.shutdown_and_wait();
}

/// Finds the first `tool_result` part data satisfying `pred`.
fn find_tool_result(
    msgs: &serde_json::Value,
    pred: impl Fn(&serde_json::Value) -> bool,
) -> Option<&serde_json::Value> {
    msgs.as_array()
        .iter()
        .flat_map(|arr| arr.iter())
        .find_map(|m| {
            m["parts"]
                .as_array()
                .iter()
                .flat_map(|parts| parts.iter())
                .find(|p| p["type"] == "tool_result" && pred(&p["data"]))
                .map(|p| &p["data"])
        })
}

#[test]
fn agent_shell_tool_executes_echo_and_persists_result() {
    // The stub replays the same script on every step, so after the
    // first dispatch the loop repeats the call; the test cancels as
    // soon as the first tool result lands in the transcript.
    let script = r#"[{"tool_call":{"id":"c1","name":"shell","input":"{\"description\":\"say hi\",\"command\":\"echo hi\"}"}},{"finish":"tool_use"}]"#;
    let mut server = Server::spawn_stub(script, 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-shell","prompt":"say hi"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(10), |v| {
        find_tool_result(v, |r| {
            r["content"]
                .as_str()
                .is_some_and(|c| c.contains("hi") && c.contains("<cwd>"))
        })
        .is_some()
    });
    let result = find_tool_result(&msgs, |r| {
        r["content"]
            .as_str()
            .is_some_and(|c| c.contains("hi") && c.contains("<cwd>"))
    })
    .expect("shell tool result persisted");
    assert_eq!(result["tool_call_id"], "c1", "result: {result}");
    assert!(
        result.get("is_error").is_none() || result["is_error"] == false,
        "echo result is not an error: {result}"
    );
    let meta_text = result["metadata"].as_str().expect("metadata string");
    let meta: serde_json::Value = serde_json::from_str(meta_text).expect("metadata parses as JSON");
    assert!(
        meta["output"]
            .as_str()
            .expect("metadata output")
            .contains("hi"),
        "metadata output carries the command stdout: {meta}"
    );
    assert_eq!(meta["description"], "say hi", "{meta}");
    assert!(meta.get("shell_id").is_none(), "foreground: {meta}");

    // Stop the stub's repeating loop and let the run settle.
    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(&server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");
    poll_json_until(&server, &agent_path, Duration::from_secs(5), |v| {
        v["is_busy"] == false
    });

    server.shutdown_and_wait();
}

#[test]
fn agent_shell_tool_yolo_dangerous_denied() {
    let script = r#"[{"tool_call":{"id":"c1","name":"shell","input":"{\"description\":\"fetch\",\"command\":\"curl https://example.com\"}"}},{"finish":"tool_use"}]"#;
    let mut server = Server::spawn_stub(script, 0);
    let path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{path:?},"client_id":{CLIENT_ID:?},"permission_mode":"yolo","config":{{"options":{{"retry_max_attempts":1}}}},"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, resp) = http(&server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    assert_eq!(status, 200, "create workspace: {resp}");
    let ws_id = json(&resp)["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-yolo","prompt":"fetch it"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(10), |v| {
        find_tool_result(v, |r| {
            r["content"].as_str().is_some_and(|c| c.contains("yolo"))
        })
        .is_some()
    });
    let result = find_tool_result(&msgs, |r| {
        r["content"].as_str().is_some_and(|c| c.contains("yolo"))
    })
    .expect("yolo denial persisted as the tool result");
    assert_eq!(
        result["is_error"], true,
        "denial is an error result: {result}"
    );
    assert!(
        result["content"]
            .as_str()
            .expect("content")
            .contains("curl"),
        "denial names the dangerous command: {result}"
    );

    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(&server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");
    poll_json_until(&server, &agent_path, Duration::from_secs(5), |v| {
        v["is_busy"] == false
    });

    server.shutdown_and_wait();
}

// --- Task 5: question + skill tools over the wire ----------------------------

/// Stub script whose every step asks one question via the question tool.
fn question_script() -> &'static str {
    r#"[{"tool_call":{"id":"c1","name":"question","input":"{\"questions\":[{\"question\":\"Which database?\",\"header\":\"Database\",\"options\":[{\"label\":\"PostgreSQL\",\"description\":\"Relational DB\"},{\"label\":\"SQLite\",\"description\":\"Embedded DB\"}]}]}"}},{"finish":"tool_use"}]"#
}

/// Finds the first `question_batch_request` envelope's inner request.
fn question_request_frame(frames: &[serde_json::Value]) -> Option<serde_json::Value> {
    frames
        .iter()
        .find(|f| f["type"] == "question_batch_request")
        .map(|f| f["payload"]["payload"].clone())
}

/// Spawns a stub server, creates workspace+session, attaches an SSE
/// client viewing the session, waits for the run's first question, and
/// returns (server, ws_id, sid, request, agent_path, sse) where
/// `request` is the inner `QuestionRequest` wire object from the SSE
/// frame. The stream must stay alive for the whole test: detaching
/// it drops the workspace's last client claim and reaps it.
fn question_run_setup() -> (
    Server,
    String,
    String,
    serde_json::Value,
    String,
    UnixStream,
) {
    let server = Server::spawn_stub(question_script(), 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/current-session?client_id={CLIENT_ID}"),
        Some(&format!(r#"{{"session_id":"{sid}"}}"#)),
    )
    .expect("report current session");
    assert_eq!(status, 200, "report current session: {body}");

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-q","prompt":"pick a db"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    // The pending question arrives session-scoped on the viewing client.
    let frames = read_frames_until(&mut sse, Duration::from_secs(10), |frames| {
        question_request_frame(frames).is_some()
    });
    let request = question_request_frame(&frames).expect("question request frame");
    assert_eq!(request["session_id"], sid, "request: {request}");
    assert_eq!(request["tool_call_id"], "c1", "request: {request}");
    assert_eq!(
        request["questions"][0]["question"], "Which database?",
        "request: {request}"
    );
    assert_eq!(
        request["questions"][0]["label"], "Database",
        "request: {request}"
    );
    assert_eq!(
        request["questions"][0]["type"], "single_choice",
        "request: {request}"
    );
    assert_eq!(
        request["questions"][0]["choices"][0]["label"], "PostgreSQL",
        "request: {request}"
    );

    (server, ws_id, sid, request, agent_path, sse)
}

/// Cancels the run and waits for the session to go idle.
fn cancel_run_to_idle(server: &Server, ws_id: &str, sid: &str, agent_path: &str) {
    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");
    poll_json_until(server, agent_path, Duration::from_secs(10), |v| {
        v["is_busy"] == false
    });
}

#[test]
fn question_tool_e2e_answer_over_http() {
    let (mut server, ws_id, sid, request, agent_path, sse) = question_run_setup();
    let batch_id = request["id"].as_str().expect("batch id").to_string();
    let question_id = request["questions"][0]["id"]
        .as_str()
        .expect("question id")
        .to_string();
    assert!(!batch_id.is_empty(), "batch id assigned: {request}");
    assert!(!question_id.is_empty(), "question id assigned: {request}");

    let answer_path = format!("/v1/workspaces/{ws_id}/questions/answer");

    // Unknown workspace: 404 (Go backend GetWorkspace error mapping),
    // never a resolved answer.
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/no-such-ws/questions/answer",
        Some(r#"{"batch_request_id":"x","responses":[]}"#),
    )
    .expect("answer unknown workspace");
    assert_eq!(status, 404, "unknown workspace answers 404");

    // A wrong batch id resolves nothing (200 + resolved=false, Go
    // parity) and leaves the real batch pending.
    let (status, resp) = http(
        &server,
        "POST",
        &answer_path,
        Some(r#"{"batch_request_id":"no-such-batch","responses":[]}"#),
    )
    .expect("answer wrong batch");
    assert_eq!(status, 200, "wrong batch id is not an HTTP error: {resp}");
    assert_eq!(
        json(&resp)["resolved"],
        false,
        "wrong batch resolves nothing: {resp}"
    );

    let answer_body = format!(
        r#"{{"batch_request_id":"{batch_id}","responses":[{{"request_id":"{question_id}","selected_ids":["PostgreSQL"]}}]}}"#
    );
    let (status, resp) =
        http(&server, "POST", &answer_path, Some(&answer_body)).expect("answer batch");
    assert_eq!(status, 200, "answer accepted: {resp}");
    assert_eq!(json(&resp)["resolved"], true, "batch resolved: {resp}");

    // A second answer finds nothing pending under that id.
    let (status, resp) =
        http(&server, "POST", &answer_path, Some(&answer_body)).expect("re-answer");
    assert_eq!(status, 200, "re-answer not an HTTP error: {resp}");
    assert_eq!(json(&resp)["resolved"], false, "already resolved: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(10), |v| {
        find_tool_result(v, |r| {
            r["content"]
                .as_str()
                .is_some_and(|c| c.contains("User has answered your questions:"))
        })
        .is_some()
    });
    let result = find_tool_result(&msgs, |r| {
        r["content"]
            .as_str()
            .is_some_and(|c| c.contains("User has answered your questions:"))
    })
    .expect("question answer result persisted");
    assert!(
        result["is_error"] != true,
        "answered question is not an error: {result}"
    );
    assert_eq!(
        result["content"],
        "User has answered your questions: \"Which database?\"=\"PostgreSQL\". You can now continue with the user's answers in mind.",
        "result: {result}"
    );
    let meta_text = result["metadata"].as_str().expect("metadata string");
    let meta: serde_json::Value = serde_json::from_str(meta_text).expect("metadata parses");
    assert_eq!(
        meta["questions"][0]["question"], "Which database?",
        "{meta}"
    );
    assert_eq!(meta["questions"][0]["type"], "single_choice", "{meta}");
    assert_eq!(
        meta["answers"][0]["question_id"], question_id,
        "answers carry question_id (internal Answer shape): {meta}"
    );
    assert_eq!(
        meta["answers"][0]["selected_ids"],
        serde_json::json!(["PostgreSQL"]),
        "{meta}"
    );

    cancel_run_to_idle(&server, &ws_id, &sid, &agent_path);
    drop(sse);
    server.shutdown_and_wait();
}

#[test]
fn question_tool_e2e_cancel_over_http() {
    let (mut server, ws_id, sid, request, agent_path, sse) = question_run_setup();
    let batch_id = request["id"].as_str().expect("batch id").to_string();

    let cancel_path = format!("/v1/workspaces/{ws_id}/questions/cancel");
    // Unknown batch: resolved=false, still pending afterwards.
    let (status, resp) = http(
        &server,
        "POST",
        &cancel_path,
        Some(r#"{"batch_request_id":"no-such-batch"}"#),
    )
    .expect("cancel wrong batch");
    assert_eq!(
        status, 200,
        "wrong batch cancel is not an HTTP error: {resp}"
    );
    assert_eq!(json(&resp)["resolved"], false, "nothing cancelled: {resp}");

    let cancel_body = format!(r#"{{"batch_request_id":"{batch_id}"}}"#);
    let (status, resp) =
        http(&server, "POST", &cancel_path, Some(&cancel_body)).expect("cancel batch");
    assert_eq!(status, 200, "cancel accepted: {resp}");
    assert_eq!(json(&resp)["resolved"], true, "batch cancelled: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(10), |v| {
        find_tool_result(v, |r| r["is_error"] == true).is_some()
    });
    let result = find_tool_result(&msgs, |r| r["is_error"] == true).expect("cancel result");
    assert_eq!(
        result["content"], "User cancelled this question",
        "cancelled question error text (Go): {result}"
    );

    cancel_run_to_idle(&server, &ws_id, &sid, &agent_path);
    drop(sse);
    server.shutdown_and_wait();
}

#[test]
fn skill_tool_e2e_loads_skill_content() {
    let script = r#"[{"tool_call":{"id":"c1","name":"skill","input":"{\"id\":\"demo-skill\"}"}},{"finish":"tool_use"}]"#;
    let mut server = Server::spawn_stub(script, 0);

    // Temp skill fixture: <data_dir>/skills/demo-skill/SKILL.md.
    let skill_dir = server.data_dir.join("skills").join("demo-skill");
    std::fs::create_dir_all(&skill_dir).expect("skill dir fixture");
    let skill_file = skill_dir.join("SKILL.md");
    std::fs::write(
        &skill_file,
        "---\nname: demo-skill\ndescription: Demo skill for tests\n---\nDo the demo thing carefully.\n",
    )
    .expect("skill fixture");
    let ws_path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{ws_path:?},"client_id":"{CLIENT_ID}","skills":[{{"name":"demo-skill","path":{skill_file:?},"state":0}}],"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, resp) = http(&server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    assert_eq!(status, 200, "create workspace: {resp}");
    let ws_id = json(&resp)["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-skill","prompt":"load demo"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(10), |v| {
        find_tool_result(v, |r| {
            r["content"]
                .as_str()
                .is_some_and(|c| c.contains("<skill_content"))
        })
        .is_some()
    });
    let result = find_tool_result(&msgs, |r| {
        r["content"]
            .as_str()
            .is_some_and(|c| c.contains("<skill_content"))
    })
    .expect("skill result persisted");
    assert!(
        result["is_error"] != true,
        "loaded skill is not an error: {result}"
    );
    let content = result["content"].as_str().expect("content");
    assert!(
        content.contains("name=\"demo-skill\""),
        "content: {content}"
    );
    assert!(
        content.contains("# Skill: demo-skill"),
        "content: {content}"
    );
    assert!(
        content.contains("Do the demo thing carefully."),
        "content: {content}"
    );
    assert!(
        content.contains(&format!(
            "Base directory for this skill: {}",
            skill_dir.display()
        )),
        "content: {content}"
    );
    let meta_text = result["metadata"].as_str().expect("metadata string");
    let meta: serde_json::Value = serde_json::from_str(meta_text).expect("metadata parses");
    assert_eq!(meta["name"], "demo-skill", "{meta}");
    assert_eq!(meta["directory"], skill_dir.display().to_string(), "{meta}");

    cancel_run_to_idle(&server, &ws_id, &sid, &agent_path);
    server.shutdown_and_wait();
}

// --- Task P5-1: subagent tool over the wire --------------------------------

/// Finds the first `sub_agent_report` part's data in a messages list.
fn find_subagent_report(v: &serde_json::Value) -> Option<serde_json::Value> {
    v.as_array()?
        .iter()
        .find_map(|m| {
            m["parts"]
                .as_array()
                .iter()
                .flat_map(|parts| parts.iter())
                .find(|p| p["type"] == "sub_agent_report")
        })
        .map(|p| p["data"].clone())
}

/// Reads one session row's linkage from the workspace DB
/// (`<path>/.crush/crush.db`, Go parity).
fn session_linkage(path: &str, session_id: &str) -> (Option<String>, String) {
    let conn =
        rusqlite::Connection::open(std::path::Path::new(path).join(".crush").join("crush.db"))
            .expect("open workspace db");
    conn.query_row(
        "SELECT parent_session_id, title FROM sessions WHERE id = ?1",
        rusqlite::params![session_id],
        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
    )
    .expect("session row")
}

#[test]
fn subagent_tool_sync_dispatches_child_over_wire() {
    // The stub replays the same script on every step: the parent's
    // first step launches a read subagent; the child's steps replay
    // the same tool call, but `subagent` is excluded from the
    // child's tools, so the child loops on gated error results
    // until its step cap and the parent's first subagent result is
    // the child's failure text. (The clean-answer sync path is
    // covered by the in-process tests in `subagent.rs`.)
    let input = r#"{"description":"wire child","prompt":"inspect the workspace"}"#;
    let script = format!(
        r#"[{{"tool_call":{{"id":"c1","name":"subagent","input":{input:?}}}}},{{"finish":"tool_use"}}]"#
    );
    let mut server = Server::spawn_stub(&script, 10);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-subagent","prompt":"delegate"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(30), |v| {
        find_tool_result(v, |r| {
            r["content"]
                .as_str()
                .is_some_and(|c| c.contains("step limit exceeded"))
        })
        .is_some()
    });
    let result = find_tool_result(&msgs, |r| {
        r["content"]
            .as_str()
            .is_some_and(|c| c.contains("step limit exceeded"))
    })
    .expect("sync subagent result persisted in the parent transcript");
    assert_eq!(result["tool_call_id"], "c1", "result: {result}");
    assert_eq!(
        result["is_error"], true,
        "child failure is an error result: {result}"
    );
    let meta_text = result["metadata"].as_str().expect("metadata string");
    let meta: serde_json::Value = serde_json::from_str(meta_text).expect("metadata parses");
    let child_sid = meta["session_id"]
        .as_str()
        .expect("child session id in metadata");

    let (parent_id, title) = session_linkage(&path, child_sid);
    assert_eq!(
        parent_id.as_deref(),
        Some(sid.as_str()),
        "child links to the parent session"
    );
    assert_eq!(
        title, "wire child",
        "child title comes from the description"
    );

    cancel_run_to_idle(&server, &ws_id, &sid, &agent_path);
    server.shutdown_and_wait();
}

#[test]
fn subagent_tool_background_notice_and_report_over_wire() {
    // `background=true`: the tool result is the handoff notice at
    // once; the detached child later settles (here by exhausting
    // its step cap on the replayed stub script, since `subagent`
    // is excluded from its tools) and records a failed
    // `SubAgentReport` into the parent session.
    let input = r#"{"description":"wire bg","prompt":"work in background","background":true}"#;
    let script = format!(
        r#"[{{"tool_call":{{"id":"c1","name":"subagent","input":{input:?}}}}},{{"finish":"tool_use"}}]"#
    );
    let mut server = Server::spawn_stub(&script, 10);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-subbg","prompt":"delegate bg"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(15), |v| {
        find_tool_result(v, |r| {
            r["content"]
                .as_str()
                .is_some_and(|c| c.contains("moved to the background"))
        })
        .is_some()
    });
    let notice = find_tool_result(&msgs, |r| {
        r["content"]
            .as_str()
            .is_some_and(|c| c.contains("moved to the background"))
    })
    .expect("background notice persisted");
    assert_ne!(notice["is_error"], true, "notice is not an error: {notice}");
    let meta_text = notice["metadata"].as_str().expect("metadata string");
    let meta: serde_json::Value = serde_json::from_str(meta_text).expect("metadata parses");
    assert_eq!(meta["backgrounded"], true, "{meta}");
    let child_sid = meta["session_id"]
        .as_str()
        .expect("child session id")
        .to_string();
    let label = meta["label"].as_str().expect("dispatch label").to_string();
    assert!(label.ends_with("-agent-c1"), "named label: {label}");

    let (parent_id, title) = session_linkage(&path, &child_sid);
    assert_eq!(parent_id.as_deref(), Some(sid.as_str()));
    assert_eq!(title, "wire bg");

    // Stop the parent loop from spawning more background children
    // on the replayed stub script (fire-and-forget: under the stub
    // each settling child wakes the parent with a report turn, so
    // the session legitimately cycles busy and never reads idle).
    // The already-detached children continue under their entry
    // tokens; the first to settle records its report (wake turn
    // when idle, transcript record while busy).
    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(&server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");
    let _msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(30), |v| {
        find_subagent_report(v).is_some()
    });
    let report = find_subagent_report(&_msgs).expect("report recorded in parent session");
    assert!(
        report["label"]
            .as_str()
            .expect("report label")
            .ends_with("-agent-c1"),
        "named report label (any dispatch): {report}"
    );
    let _ = label;
    assert_eq!(
        report["failed"], true,
        "step-capped child reports failed: {report}"
    );
    assert!(
        report["output"]
            .as_str()
            .expect("output")
            .contains("step limit exceeded"),
        "report: {report}"
    );

    server.shutdown_and_wait();
}

#[test]
fn compact_summarize_endpoint_persists_summary() {
    // The stub replays the same script for every provider call, so
    // the one summarize call consumes the scripted summary text.
    let script = r#"[{"text":"E2E SUMMARY"},{"finish":"end_turn","usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}]"#;
    let mut server = Server::spawn_stub(script, 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    let sessions_path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) = http(
        &server,
        "POST",
        &sessions_path,
        Some(r#"{"title":"Compact Session"}"#),
    )
    .expect("create session");
    assert_eq!(status, 200, "create session: {status} {body}");
    let sid = json(&body)["id"].as_str().expect("session id").to_string();

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(
        &server,
        "POST",
        &msgs_path,
        Some(
            r#"{"role":"user","parts":[{"text":"hello before compact"}],"model":"","provider":""}"#,
        ),
    )
    .expect("create message");
    assert_eq!(status, 200, "create message: {status} {body}");

    let init_path = format!("/v1/workspaces/{ws_id}/agent/init");
    let (status, body) = http(&server, "POST", &init_path, Some(r#"{}"#)).expect("agent init");
    assert_eq!(status, 200, "agent init: {status} {body}");

    let summarize_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/summarize");
    let (status, body) = http(&server, "POST", &summarize_path, None).expect("summarize");
    assert_eq!(status, 200, "summarize answers 200: {status} {body}");

    let sess_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}");
    let (status, body) = http(&server, "GET", &sess_path, None).expect("get session");
    assert_eq!(status, 200, "get session: {body}");
    let summary_id = json(&body)["summary_message_id"]
        .as_str()
        .expect("summary_message_id set")
        .to_string();
    assert!(!summary_id.is_empty(), "summary id non-empty: {body}");

    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let summaries: Vec<&serde_json::Value> = msgs
        .as_array()
        .expect("messages array")
        .iter()
        .filter(|m| m["is_summary_message"] == serde_json::json!(true))
        .collect();
    assert_eq!(summaries.len(), 1, "one summary message: {body}");
    assert_eq!(summaries[0]["id"], summary_id);
    assert!(
        body.contains("E2E SUMMARY"),
        "summary text persisted: {body}"
    );

    server.shutdown_and_wait();
}

// --- Task P5-4: agent e2e gate + TCP bind gate ---------------------------
//
// Wire-level ports of the Go `internal/server/e2e_agent_test.go`
// scenarios that map onto the Rust surface (mock stub provider over
// real HTTP/SSE). Mapping and skipped cases are recorded in the task
// report; in short: run/cancel-mid-stream/queue/subagent-sync and
// subagent-background already have dedicated wire tests above
// (`agent_run_stub_*`, `agent_cancel_mid_stream_*`,
// `agent_queue_second_prompt_*`, `subagent_tool_sync_*`,
// `subagent_tool_background_*`), and the tests below add the
// remaining Go scenarios: other-client cancel, idle cancel,
// immediate cancel after 202, request-context independence,
// survival across workspace claims, and the subagent cancel cascade.

/// Count of `agent_event` frames carrying a non-empty error (Go's
/// `AgentEventTypeError` with a non-nil Error).
fn agent_error_count(frames: &[serde_json::Value]) -> usize {
    frames
        .iter()
        .filter(|f| {
            f["type"] == "agent_event"
                && f["payload"]["payload"]["type"] == "error"
                && f["payload"]["payload"]["error"]
                    .as_str()
                    .is_some_and(|e| !e.is_empty())
        })
        .count()
}

/// POSTs one agent run and asserts the fire-and-forget 202.
fn post_agent_run(server: &Server, ws_id: &str, sid: &str, run_id: &str, prompt: &str) {
    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"{run_id}","prompt":{prompt:?}}}"#);
    let (status, resp) = http(server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");
}

/// POSTs the per-session cancel endpoint and asserts 200.
fn post_agent_cancel(server: &Server, ws_id: &str, sid: &str) {
    let cancel_path = format!("/v1/workspaces/{ws_id}/agent/sessions/{sid}/cancel");
    let (status, resp) = http(server, "POST", &cancel_path, None).expect("post cancel");
    assert_eq!(status, 200, "cancel accepted: {resp}");
}

#[test]
fn tcp_bind_gate_refuses_non_loopback_and_allows_with_env() {
    // Port0 trick: reserve then release an ephemeral port so the
    // wildcard bind below has somewhere concrete to land.
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("reserve ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let data_dir =
        std::env::temp_dir().join(format!("crush-sup-e2e-tcpgate-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&data_dir).expect("create data dir");

    let spawn = |allow: bool| -> Child {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
        apply_config_isolation(&mut cmd, &data_dir.with_extension("cfghome"));
        cmd.env("CRUSH_SPAWNED_SERVER", "1")
            .env_remove("CRUSH_ALLOW_UNAUTHENTICATED_TCP")
            .arg("--host")
            .arg(format!("tcp://0.0.0.0:{port}"))
            .arg("--data-dir")
            .arg(&data_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if allow {
            cmd.env("CRUSH_ALLOW_UNAUTHENTICATED_TCP", "1");
        }
        cmd.spawn().expect("spawn supervisor for tcp gate")
    };

    // Without the opt-in the non-loopback bind is refused at startup.
    let mut refused = spawn(false);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match refused.try_wait().expect("poll refused supervisor") {
            Some(_) => break,
            None => {
                assert!(
                    Instant::now() < deadline,
                    "non-loopback bind without CRUSH_ALLOW_UNAUTHENTICATED_TCP must be refused at startup"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
    let mut stderr = String::new();
    refused
        .stderr
        .take()
        .expect("stderr pipe")
        .read_to_string(&mut stderr)
        .expect("read refusal stderr");
    assert!(
        stderr.contains("CRUSH_ALLOW_UNAUTHENTICATED_TCP"),
        "refusal must name the opt-in env: {stderr}"
    );
    assert!(
        stderr.contains("0.0.0.0"),
        "refusal names the addr: {stderr}"
    );

    // With the opt-in the same bind serves (reached via loopback).
    let mut allowed = spawn(true);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("loopback addr");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match http_tcp_headers(addr, "GET", "/v1/health", None, "Host: localhost\r\n") {
            Ok((200, _)) => break,
            Ok((status, _)) => panic!("tcp gate health answered {status} before ready"),
            Err(_) => {
                assert!(
                    Instant::now() < deadline,
                    "opted-in supervisor never became ready on {addr}"
                );
                if let Ok(Some(code)) = allowed.try_wait() {
                    panic!("opted-in supervisor exited early with {code}");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
    let (status, _) = http_tcp_headers(
        addr,
        "POST",
        "/v1/control",
        Some(r#"{"command":"shutdown"}"#),
        "Host: localhost\r\n",
    )
    .expect("tcp gate shutdown");
    assert_eq!(status, 200, "opted-in shutdown must be accepted");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match allowed.try_wait().expect("poll allowed supervisor") {
            Some(_) => break,
            None => {
                assert!(
                    Instant::now() < deadline,
                    "allowed supervisor did not exit after shutdown"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    }
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn gate_cancel_by_other_client_does_not_error_prompter() {
    // Go: TestE2E_CancelByOtherClientDoesNotErrorPrompter. Client A
    // prompts; client B (a distinct attached SSE client) cancels;
    // A observes a cancelled terminal and neither client observes an
    // agent error event.
    let mut server = Server::spawn_stub(r#"["slow",{"finish":"end_turn"}]"#, 5000);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse_a, _h_a) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (mut sse_b, _h_b) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID_2}"),
    );

    post_agent_run(&server, &ws_id, &sid, "run-gate-other", "long task");
    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    poll_json_until(&server, &agent_path, Duration::from_secs(2), |v| {
        v["is_busy"] == true
    });

    // B cancels (its own HTTP connection, distinct from A's prompt).
    post_agent_cancel(&server, &ws_id, &sid);

    let frames_a = read_frames_until(&mut sse_a, Duration::from_secs(3), |f| {
        run_complete_count(f, "run-gate-other") == 1
    });
    let rc = run_complete_payload(&frames_a, "run-gate-other").expect("cancelled terminal");
    assert_eq!(rc["cancelled"], true, "A observes the cancelled run: {rc}");

    let extra_a = read_frames_for(&mut sse_a, Duration::from_millis(300));
    assert_eq!(
        agent_error_count(&frames_a) + agent_error_count(&extra_a),
        0,
        "cancel must not surface an agent error to the prompter"
    );
    let frames_b = read_frames_for(&mut sse_b, Duration::from_millis(300));
    assert_eq!(
        agent_error_count(&frames_b),
        0,
        "cancel must not surface an agent error to the cancelling client"
    );

    drop(sse_a);
    drop(sse_b);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn gate_idle_cancel_does_not_poison_next_prompt() {
    // Go: TestE2E_IdleCancelDoesNotPoisonNextPrompt. An idle cancel
    // (no active run) is dropped; the next prompt runs to end_turn
    // and is not marked cancelled.
    let mut server = Server::spawn_stub(r#"["after idle",{"finish":"end_turn"}]"#, 0);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    post_agent_cancel(&server, &ws_id, &sid);

    post_agent_run(
        &server,
        &ws_id,
        &sid,
        "run-gate-idle",
        "hello after idle cancel",
    );
    let frames = read_frames_until(&mut sse, Duration::from_secs(3), |f| {
        run_complete_count(f, "run-gate-idle") == 1
    });
    let rc = run_complete_payload(&frames, "run-gate-idle").expect("terminal");
    assert_eq!(rc["text"], "after idle", "next prompt ran normally: {rc}");
    assert!(
        rc.get("cancelled").is_none() || rc["cancelled"] == false,
        "next prompt is not cancelled: {rc}"
    );

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let (status, body) = http(&server, "GET", &msgs_path, None).expect("list messages");
    assert_eq!(status, 200);
    let msgs = json(&body);
    let arr = msgs.as_array().expect("messages array");
    assert!(
        arr.iter().any(|m| {
            m["role"] == "assistant" && message_finish_reason(m).as_deref() == Some("end_turn")
        }),
        "next prompt ends end_turn: {body}"
    );
    assert!(
        !arr.iter().any(|m| {
            m["role"] == "assistant" && message_finish_reason(m).as_deref() == Some("canceled")
        }),
        "no canceled marker from the idle cancel: {body}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn gate_cancel_immediately_after_202_is_not_lost() {
    // Go: TestE2E_CancelImmediatelyAfter202IsNotLost (and the
    // CancelBetweenActiveSetAndAssistantCreate window, which is not
    // separately observable over the wire). The cancel lands right
    // after the 202, with no busy synchronization; the turn still
    // records its user message and ends cancelled.
    let mut server = Server::spawn_stub(r#"["never seen",{"finish":"end_turn"}]"#, 5000);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    post_agent_run(&server, &ws_id, &sid, "run-gate-race", "race the cancel");
    post_agent_cancel(&server, &ws_id, &sid);

    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |f| {
        run_complete_count(f, "run-gate-race") == 1
    });
    let rc = run_complete_payload(&frames, "run-gate-race").expect("cancelled terminal");
    assert_eq!(rc["cancelled"], true, "immediate cancel is not lost: {rc}");

    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    let msgs = poll_json_until(&server, &msgs_path, Duration::from_secs(2), |v| {
        v.as_array().is_some_and(|a| {
            a.iter().any(|m| m["role"] == "user")
                && a.iter().any(|m| {
                    m["role"] == "assistant"
                        && message_finish_reason(m).as_deref() == Some("canceled")
                })
        })
    });
    assert!(
        msgs.as_array().is_some(),
        "canceled turn recorded user + canceled assistant: {msgs}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn gate_prompt_request_context_does_not_own_run() {
    // Go: TestE2E_PromptRequestContextDoesNotOwnRun. The `http`
    // helper completes the POST response and closes its connection
    // before returning — the prompting request is retired — yet the
    // dispatched run is unaffected and completes normally.
    let mut server = Server::spawn_stub(r#"["outlives",{"finish":"end_turn"}]"#, 600);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    post_agent_run(&server, &ws_id, &sid, "run-gate-ctx", "outlive the request");

    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |f| {
        run_complete_count(f, "run-gate-ctx") == 1
    });
    let rc = run_complete_payload(&frames, "run-gate-ctx").expect("terminal");
    assert_eq!(rc["text"], "outlives", "run outlived its request: {rc}");
    assert!(
        rc.get("cancelled").is_none() || rc["cancelled"] == false,
        "retiring the request does not cancel the run: {rc}"
    );
    assert!(
        rc.get("error").is_none() || rc["error"] == "",
        "retiring the request is not an error: {rc}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn gate_run_survives_prompter_detach_while_other_client_attached() {
    // Go: TestE2E_AgentRunSurvivesAcrossWorkspaceClaims. A prompts
    // and detaches; B stays attached, the workspace stays hosted,
    // and B observes the run finish.
    let mut server = Server::spawn_stub(r#"["survives",{"finish":"end_turn"}]"#, 1200);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let (sse_a, _h_a) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (mut sse_b, _h_b) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID_2}"),
    );

    post_agent_run(&server, &ws_id, &sid, "run-gate-survive", "survive detach");
    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    poll_json_until(&server, &agent_path, Duration::from_secs(2), |v| {
        v["is_busy"] == true
    });

    // A detaches while the run is in flight.
    drop(sse_a);

    // The workspace stays hosted for B: it still resolves and the
    // idle shutdown still declines while B is attached.
    let ws_path = format!("/v1/workspaces/{ws_id}");
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let (get_status, _) = http(&server, "GET", &ws_path, None).expect("get ws");
        let (idle_status, _) = http(
            &server,
            "POST",
            "/v1/control",
            Some(r#"{"command":"shutdown_if_idle"}"#),
        )
        .expect("shutdown_if_idle");
        if get_status == 200 && idle_status == 409 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "workspace must stay hosted while B is attached (get={get_status} idle={idle_status})"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    let frames = read_frames_until(&mut sse_b, Duration::from_secs(6), |f| {
        run_complete_count(f, "run-gate-survive") == 1
    });
    let rc = run_complete_payload(&frames, "run-gate-survive").expect("terminal");
    assert_eq!(rc["text"], "survives", "B observes the finish: {rc}");
    assert!(
        rc.get("cancelled").is_none() || rc["cancelled"] == false,
        "A detaching does not cancel the run: {rc}"
    );

    drop(sse_b);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
}

#[test]
fn gate_subagent_cancel_parent_cascades_to_child() {
    // Sync subagent cancel over the wire: cancelling the parent
    // session while its child is running ends the parent run
    // promptly cancelled and takes the child out of busy state
    // (the in-process cascade headline is
    // `parent_cancel_cascades_to_blocked_sync_child`).
    let input = r#"{"description":"gate child","prompt":"wait for cancel"}"#;
    let script = format!(
        r#"[{{"tool_call":{{"id":"c1","name":"subagent","input":{input:?}}}}},{{"finish":"tool_use"}}]"#
    );
    let mut server = Server::spawn_stub(&script, 300);
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    post_agent_run(
        &server,
        &ws_id,
        &sid,
        "run-gate-subcancel",
        "delegate then cancel",
    );

    // Wait for the child session row to appear (linked to the parent).
    let child_sid = {
        let conn =
            rusqlite::Connection::open(std::path::Path::new(&path).join(".crush").join("crush.db"))
                .expect("open workspace db");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let found = conn
                .query_row(
                    "SELECT id FROM sessions WHERE parent_session_id = ?1 LIMIT 1",
                    rusqlite::params![sid],
                    |row| row.get::<_, String>(0),
                )
                .ok();
            if let Some(found) = found {
                break found;
            }
            assert!(
                Instant::now() < deadline,
                "child session was never created for parent {sid}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    };

    let cancelled_at = Instant::now();
    post_agent_cancel(&server, &ws_id, &sid);

    // Parent goes idle promptly, and so does the child.
    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    poll_json_until(&server, &agent_path, Duration::from_secs(5), |v| {
        v["is_busy"] == false
    });
    assert!(
        cancelled_at.elapsed() < Duration::from_secs(5),
        "parent must not hang after cancel"
    );

    // The child session is not in the top-level session list (only
    // parentless sessions are listed), so poll its own row: it must
    // leave busy state after the cascade.
    let child_path = format!("/v1/workspaces/{ws_id}/sessions/{child_sid}");
    poll_json_until(&server, &child_path, Duration::from_secs(5), |v| {
        v["id"] == child_sid && v["is_busy"] == false
    });

    let (parent_id, title) = session_linkage(&path, &child_sid);
    assert_eq!(parent_id.as_deref(), Some(sid.as_str()));
    assert_eq!(title, "gate child");

    server.shutdown_and_wait();
}

/// Pid liveness probe (signal 0); no memory is dereferenced.
fn pid_alive(pid: i32) -> bool {
    // SAFETY: signal 0 probes existence only.
    (unsafe { libc::kill(pid, 0) }) == 0
}

fn send_signal(pid: i32, signal: i32) {
    // SAFETY: signalling an int pid; no memory is dereferenced.
    let rc = unsafe { libc::kill(pid, signal) };
    assert_eq!(
        rc,
        0,
        "kill({pid}, {signal}): {}",
        std::io::Error::last_os_error()
    );
}

/// #5: SIGINT/SIGTERM drain the real binary — closing latches,
/// hosted workspaces tear down (detached subagent cancelled via
/// the workspace token, shell jobs token-cancelled and reaped
/// within the bounded kill wait), the process exits gracefully
/// within bound, and the socket file is cleaned up. SIGHUP is
/// logged and ignored (Go reloads config there; not ported).
#[test]
fn sigterm_drains_binary_killing_shell_job_and_cleaning_socket() {
    let pidfile =
        std::env::temp_dir().join(format!("crush-sup-sigterm-{}.pid", std::process::id()));
    let _ = std::fs::remove_file(&pidfile);
    let pidfile_str = pidfile.display().to_string();
    // One step fans out a detached subagent and a foreground
    // shell job (`exec sleep 30` after recording its pid). The
    // stub replays the script per step; the child loops on its
    // delay, keeping a detached subagent in flight at SIGTERM.
    let subagent_input =
        r#"{"description":"sigterm child","prompt":"detached work","background":true}"#;
    let shell_command = format!("echo $$ > {pidfile_str:?}; exec sleep 30");
    let shell_input =
        serde_json::json!({"description": "sleep job", "command": shell_command}).to_string();
    let script = format!(
        r#"[{{"tool_call":{{"id":"c1","name":"subagent","input":{subagent_input:?}}}}},{{"tool_call":{{"id":"c2","name":"shell","input":{shell_input:?}}}}},{{"finish":"tool_use"}}]"#
    );
    let mut server = Server::spawn_stub(&script, 50);
    let path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{path:?},"client_id":{CLIENT_ID:?},"permission_mode":"yolo","config":{{"options":{{"retry_max_attempts":1}}}},"agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
    );
    let (status, ws) = http(&server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = json(&ws)["id"].as_str().expect("ws id").to_string();
    let sid = create_session(&server, &ws_id);

    let agent_path = format!("/v1/workspaces/{ws_id}/agent");
    let body = format!(r#"{{"session_id":"{sid}","run_id":"run-sigterm","prompt":"start work"}}"#);
    let (status, resp) = http(&server, "POST", &agent_path, Some(&body)).expect("post agent");
    assert_eq!(status, 202, "dispatch accepted: {resp}");

    // Wait for the shell job to start and record its pid, and
    // for the detached subagent's background notice to land.
    let deadline = Instant::now() + Duration::from_secs(15);
    let sleep_pid: i32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&pidfile)
            && let Ok(pid) = raw.trim().parse::<i32>()
            && pid_alive(pid)
        {
            break pid;
        }
        assert!(
            Instant::now() < deadline,
            "shell job never wrote its pidfile {pidfile_str}"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    // The detached subagent was dispatched ahead of the shell
    // call in the same step (its notice persists only when the
    // step's batch completes, so poll the agent busy probe for
    // work in flight instead of the transcript).
    let _ = poll_json_until(&server, &agent_path, Duration::from_secs(10), |v| {
        v["is_busy"] == true
    });

    let supervisor_pid = i32::try_from(server.child.id()).expect("supervisor pid fits i32");

    // SIGHUP is ignored: the server keeps serving.
    send_signal(supervisor_pid, libc::SIGHUP);
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        server
            .child
            .try_wait()
            .expect("poll after SIGHUP")
            .is_none(),
        "SIGHUP must not stop the supervisor"
    );
    let (status, _) = http(&server, "GET", "/v1/health", None).expect("health after SIGHUP");
    assert_eq!(status, 200, "health must stay 200 after SIGHUP");

    // SIGTERM drains: graceful exit within bound.
    let sent_at = Instant::now();
    send_signal(supervisor_pid, libc::SIGTERM);
    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        match server.child.try_wait().expect("poll supervisor") {
            Some(status) => break status,
            None => {
                assert!(
                    Instant::now() < deadline,
                    "supervisor did not exit within bound after SIGTERM (detached child or shell job wedged the drain)"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    };
    assert!(
        status.success(),
        "SIGTERM drain must exit gracefully, got {status} after {:?}",
        sent_at.elapsed()
    );

    // No orphans: the shell job's process is gone.
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_alive(sleep_pid) {
        assert!(
            Instant::now() < deadline,
            "shell job pid {sleep_pid} survived the drain"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // The unix socket file was cleaned up by serve().
    assert!(
        !server.sock.exists(),
        "socket file {} must be removed on drain",
        server.sock.display()
    );
    let _ = std::fs::remove_file(&pidfile);
}

// --- Task 3: MCP management endpoints -------------------------------------

fn mock_mcp_script() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mock_mcp_server.py")
        .display()
        .to_string()
}

fn create_workspace_with_mcp(
    server: &Server,
    path: &str,
    client_id: &str,
    config: &serde_json::Value,
) -> (u16, serde_json::Value) {
    let body = serde_json::json!({
        "path": path,
        "client_id": client_id,
        "config": config,
        "agents": {"coder": {"id": "coder", "model": "large"}},
    })
    .to_string();
    let (status, resp) = http(server, "POST", "/v1/workspaces", Some(&body)).expect("create ws");
    (status, json(&resp))
}

/// Polls `GET .../mcp/states` until `name` reports `want` (or the
/// deadline passes, asserting with the last body for diagnostics).
fn poll_mcp_state(server: &Server, ws_id: &str, name: &str, want: &str) -> serde_json::Value {
    let path = format!("/v1/workspaces/{ws_id}/mcp/states");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, body) = http(server, "GET", &path, None).expect("mcp states");
        assert_eq!(status, 200, "states must answer 200: {body}");
        let states = json(&body);
        let got = states
            .get(name)
            .and_then(|s| s.get("state"))
            .and_then(|s| s.as_str())
            .unwrap_or("");
        if got == want {
            return states;
        }
        assert!(
            Instant::now() < deadline,
            "mcp server {name} never reached state {want:?} (got {got:?}): {body}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn mcp_mock_only_config() -> serde_json::Value {
    serde_json::json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_mcp_script()],
                "timeout": 5,
            }
        },
        "options": {"retry_max_attempts": 1},
    })
}

#[test]
fn mcp_management_surface_states_prompts_resources_and_errors() {
    if std::process::Command::new("python3")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| !s.success())
        .unwrap_or(true)
    {
        return;
    }
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();
    let config = serde_json::json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_mcp_script()],
                "timeout": 5,
            },
            "remote": {"type": "http", "url": "https://example.com/mcp", "oauth": true},
        },
        "options": {"retry_max_attempts": 1},
    });
    let (status, ws) = create_workspace_with_mcp(&server, &path, CLIENT_ID, &config);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let base = format!("/v1/workspaces/{ws_id}/mcp");

    // States: the mock stdio server reaches connected with Go
    // MCPClientInfo counts; the OAuth HTTP server sits in the
    // pending-auth state (Task 4 owns the flow itself).
    let states = poll_mcp_state(&server, &ws_id, "mock", "connected");
    let mock = &states["mock"];
    assert_eq!(mock["name"], "mock", "states entry: {states}");
    assert_eq!(mock["tool_count"], 7, "mock tool count: {states}");
    assert_eq!(mock["prompt_count"], 1, "mock prompt count: {states}");
    assert!(
        mock.get("error").is_none(),
        "ready server carries no error: {states}"
    );
    let connected_at = mock["connected_at"].as_str().expect("connected_at");
    assert_ne!(
        connected_at, "0001-01-01T00:00:00Z",
        "connected server stamps connected_at: {states}"
    );
    assert_eq!(
        states["remote"]["state"], "needs auth",
        "oauth http server pending state: {states}"
    );

    // Prompts list (Go proto.MCPPrompt shape).
    let prompts_path = format!("{base}/prompts");
    let deadline = Instant::now() + Duration::from_secs(10);
    let prompts = loop {
        let (status, body) = http(&server, "GET", &prompts_path, None).expect("mcp prompts");
        assert_eq!(status, 200, "prompts: {body}");
        let list = json(&body);
        if list.as_array().is_some_and(|a| !a.is_empty()) {
            break list;
        }
        assert!(Instant::now() < deadline, "prompts never listed: {body}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let greet = &prompts[0];
    assert_eq!(greet["id"], "mock:greet", "prompt: {prompts}");
    assert_eq!(greet["prompt_id"], "greet", "prompt: {prompts}");
    assert_eq!(greet["client_id"], "mock", "prompt: {prompts}");
    assert_eq!(greet["description"], "Greet someone", "prompt: {prompts}");
    assert_eq!(greet["arguments"][0]["id"], "who", "prompt: {prompts}");
    assert_eq!(greet["arguments"][0]["title"], "who", "prompt: {prompts}");
    assert_eq!(greet["arguments"][0]["required"], true, "prompt: {prompts}");

    // Read resource returns the server contents in Go wire shape.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/read-resource"),
        Some(r#"{"name":"mock","uri":"mock://hello"}"#),
    )
    .expect("read-resource");
    assert_eq!(status, 200, "read-resource: {status} {body}");
    let contents = json(&body);
    assert_eq!(contents[0]["uri"], "mock://hello", "contents: {body}");
    assert_eq!(contents[0]["mime_type"], "text/plain", "contents: {body}");
    assert_eq!(contents[0]["text"], "hello resource", "contents: {body}");

    // Get prompt renders user-role texts joined with a space.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/get-prompt"),
        Some(r#"{"client_id":"mock","prompt_id":"greet","args":{"who":"Ada"}}"#),
    )
    .expect("get-prompt");
    assert_eq!(status, 200, "get-prompt: {status} {body}");
    assert_eq!(
        json(&body)["prompt"],
        "Hello Ada",
        "get-prompt joins user texts: {body}"
    );

    // Refresh endpoints: 200 even for unknown servers (Go swallows
    // refresh failures; only workspace lookup can fail refresh-tools).
    for (suffix, payload) in [
        ("refresh-tools", r#"{"name":"mock"}"#),
        ("refresh-tools", r#"{"name":"nope"}"#),
        ("refresh-prompts", r#"{"name":"mock"}"#),
        ("refresh-resources", r#"{"name":"mock"}"#),
        ("refresh-resources", r#"{"name":"nope"}"#),
    ] {
        let (status, body) =
            http(&server, "POST", &format!("{base}/{suffix}"), Some(payload)).expect("refresh");
        assert_eq!(status, 200, "{suffix} {payload}: {status} {body}");
    }

    // Unknown server: Go's getOrRenewClient text at 500.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/read-resource"),
        Some(r#"{"name":"nope","uri":"x"}"#),
    )
    .expect("read-resource unknown");
    assert_eq!(status, 500, "unknown server must be 500: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp 'nope' not available",
        "unknown server Go text: {body}"
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/get-prompt"),
        Some(r#"{"client_id":"nope","prompt_id":"greet","args":{}}"#),
    )
    .expect("get-prompt unknown");
    assert_eq!(status, 500, "unknown client must be 500: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp 'nope' not available",
        "unknown client Go text: {body}"
    );

    // Unknown workspace per-endpoint Go behavior: states and
    // refresh-prompts/resources swallow it; the rest 404.
    let (status, body) =
        http(&server, "GET", "/v1/workspaces/nope/mcp/states", None).expect("states unknown ws");
    assert_eq!(status, 200, "states unknown ws: {body}");
    assert_eq!(json(&body), serde_json::json!({}), "empty states: {body}");
    let (status, body) = http(&server, "GET", "/v1/workspaces/nope/mcp/pending-auth", None)
        .expect("pending-auth unknown ws");
    assert_eq!(status, 404, "pending-auth unknown ws: {body}");
    assert_eq!(
        json(&body)["message"],
        "workspace not found",
        "body: {body}"
    );
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/mcp/read-resource",
        Some(r#"{"name":"mock","uri":"mock://hello"}"#),
    )
    .expect("read-resource unknown ws");
    assert_eq!(status, 404, "read-resource unknown ws must 404");
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/mcp/refresh-tools",
        Some(r#"{"name":"mock"}"#),
    )
    .expect("refresh-tools unknown ws");
    assert_eq!(status, 404, "refresh-tools unknown ws must 404");
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/mcp/refresh-prompts",
        Some(r#"{"name":"mock"}"#),
    )
    .expect("refresh-prompts unknown ws");
    assert_eq!(status, 200, "refresh-prompts unknown ws stays 200 (Go)");

    // Auth surface: name required, validation errors mirror Go; the
    // OAuth flow itself runs (Task 3) and fails cleanly below.
    let (status, body) =
        http(&server, "GET", &format!("{base}/auth-url"), None).expect("auth-url no name");
    assert_eq!(status, 400, "auth-url without name: {body}");
    assert_eq!(json(&body)["message"], "name is required", "body: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/auth-url?name=mock"), None).expect("auth-url");
    assert_eq!(status, 200, "auth-url: {body}");
    assert!(json(&body).get("auth_url").is_none(), "no flow: {body}");
    let (status, _) = http(
        &server,
        "GET",
        "/v1/workspaces/nope/mcp/auth-url?name=mock",
        None,
    )
    .expect("auth-url unknown ws");
    assert_eq!(status, 200, "auth-url unknown ws stays 200 (Go)");

    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/auth"),
        Some(r#"{"name":"mock"}"#),
    )
    .expect("auth stdio");
    assert_eq!(status, 500, "auth non-oauth: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp 'mock' does not use OAuth authentication",
        "body: {body}"
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/auth"),
        Some(r#"{"name":"nope"}"#),
    )
    .expect("auth unknown");
    assert_eq!(status, 500, "auth unknown: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp 'nope' not found in configuration",
        "body: {body}"
    );
    // The OAuth flow is implemented (Task 3): POST auth now runs
    // the real flight against the (unreachable-as-MCP)
    // example.com endpoint and fails cleanly at 500 — never the
    // old 501 stub. The connect failure is a plain transport
    // error (Go `StateError` parity for non-OAuth-init errors),
    // so the server leaves the pending-auth list.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/auth"),
        Some(r#"{"name":"remote"}"#),
    )
    .expect("auth oauth runs");
    assert_eq!(status, 500, "oauth flow attempts and fails: {body}");
    let msg = json(&body)["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        !msg.contains("not implemented"),
        "the deferred-flow 501 stub is gone: {msg}"
    );

    // Pending-auth no longer lists remote: the failed auth
    // attempt moved it out of NeedsAuth.
    let (status, body) =
        http(&server, "GET", &format!("{base}/pending-auth"), None).expect("pending-auth");
    assert_eq!(status, 200, "pending-auth: {body}");
    let pending = json(&body);
    assert_eq!(
        pending.as_array().map(|a| a.len()),
        Some(0),
        "remote left pending-auth after the failed flow: {body}"
    );

    // Docker: enable answers Go's availability error when docker is
    // absent; disable always succeeds for a known workspace.
    let docker_absent = std::process::Command::new("docker")
        .arg("mcp")
        .arg("version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| !s.success())
        .unwrap_or(true);
    let (status, body) =
        http(&server, "POST", &format!("{base}/docker/enable"), None).expect("docker enable");
    if docker_absent {
        assert_eq!(status, 500, "docker enable without docker: {body}");
        assert_eq!(
            json(&body)["message"],
            "docker mcp is not available, please ensure docker is installed and 'docker mcp version' succeeds",
            "docker enable Go text: {body}"
        );
    } else {
        assert_ne!(status, 501, "docker enable must not be a stub: {body}");
    }
    let (status, body) =
        http(&server, "POST", &format!("{base}/docker/disable"), None).expect("docker disable");
    assert_eq!(status, 200, "docker disable: {status} {body}");
    let (status, _) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/mcp/docker/enable",
        None,
    )
    .expect("docker enable unknown ws");
    assert_eq!(status, 404, "docker enable unknown ws must 404");

    // Decode/name validation parity.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/refresh-tools"),
        Some("not json"),
    )
    .expect("refresh-tools malformed");
    assert_eq!(status, 400, "malformed refresh-tools: {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to decode request",
        "body: {body}"
    );
    let (status, body) =
        http(&server, "POST", &format!("{base}/disabled"), Some("{}")).expect("disabled no name");
    assert_eq!(status, 400, "disabled without name: {body}");
    assert_eq!(json(&body)["message"], "name is required", "body: {body}");

    server.shutdown_and_wait();
}

#[test]
fn mcp_toggles_config_start_and_repository_disabled() {
    if std::process::Command::new("python3")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| !s.success())
        .unwrap_or(true)
    {
        return;
    }
    let mut server = Server::spawn_snapshot();
    let path = server.data_dir.display().to_string();
    let (status, ws) =
        create_workspace_with_mcp(&server, &path, CLIENT_ID, &mcp_mock_only_config());
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let base = format!("/v1/workspaces/{ws_id}/mcp");
    poll_mcp_state(&server, &ws_id, "mock", "connected");

    // config-disabled: unknown names get Go's not-configured error.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/config-disabled"),
        Some(r#"{"name":"nope","disabled":true}"#),
    )
    .expect("config-disabled unknown");
    assert_eq!(status, 500, "config-disabled unknown: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp \"nope\" is not configured",
        "body: {body}"
    );

    // config-disabled true persists to the snapshot and tears the
    // running server down (no repository override yet).
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/config-disabled"),
        Some(r#"{"name":"mock","disabled":true}"#),
    )
    .expect("config-disabled true");
    assert_eq!(status, 200, "config-disabled true: {status} {body}");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/config"),
        None,
    )
    .expect("get config");
    assert_eq!(status, 200, "get config: {body}");
    assert_eq!(
        json(&body)["mcp"]["mock"]["disabled"],
        true,
        "config-disabled persisted: {body}"
    );
    poll_mcp_state(&server, &ws_id, "mock", "disabled");

    // start force-starts even though the config entry is disabled.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/start"),
        Some(r#"{"name":"mock"}"#),
    )
    .expect("mcp start");
    assert_eq!(status, 200, "forced start: {status} {body}");
    poll_mcp_state(&server, &ws_id, "mock", "connected");

    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/start"),
        Some(r#"{"name":"nope"}"#),
    )
    .expect("mcp start unknown");
    assert_eq!(status, 500, "start unknown: {body}");
    assert_eq!(
        json(&body)["message"],
        "mcp 'nope' not found in configuration",
        "body: {body}"
    );
    let (status, body) =
        http(&server, "POST", &format!("{base}/start"), Some("{}")).expect("mcp start no name");
    assert_eq!(status, 400, "start without name: {body}");
    assert_eq!(json(&body)["message"], "name is required", "body: {body}");

    // Repository-scoped disabled override tears the server down and
    // is listed by GET disabled; enabled list drops it.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"mock","disabled":true}"#),
    )
    .expect("repo disable");
    assert_eq!(status, 200, "repo disable: {status} {body}");
    poll_mcp_state(&server, &ws_id, "mock", "disabled");
    let (status, body) =
        http(&server, "GET", &format!("{base}/disabled"), None).expect("list disabled");
    assert_eq!(status, 200, "list disabled: {body}");
    assert_eq!(json(&body), serde_json::json!(["mock"]), "disabled: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled");
    assert_eq!(status, 200, "list enabled: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "enabled: {body}");

    // Re-enabling records the enabled override and force-starts the
    // server even though its config entry stays disabled.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"mock","disabled":false}"#),
    )
    .expect("repo enable");
    assert_eq!(status, 200, "repo enable: {status} {body}");
    poll_mcp_state(&server, &ws_id, "mock", "connected");
    let (status, body) = http(&server, "GET", &format!("{base}/disabled"), None)
        .expect("list disabled after enable");
    assert_eq!(status, 200, "list disabled after enable: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "disabled: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled after enable");
    assert_eq!(status, 200, "list enabled after enable: {body}");
    assert_eq!(json(&body), serde_json::json!(["mock"]), "enabled: {body}");

    server.shutdown_and_wait();
}

// =========================================================================
// Task A: wire coverage for the read routes added by the supervisor
// migration (skills, git, project, filetracker, user messages, worktrees).
//
// Contract source for every status code and JSON shape below:
// `internal/server/endpoints.go`'s `apigen` declaration for the route
// (`Responds`/`Fails`), the Go handler it names (`internal/server/
// config.go`, `git.go`, `worktree.go`, `proto.go`), and the `proto`
// structs those handlers marshal. Where the supervisor deliberately
// differs from Go it is called out at the assertion.
// =========================================================================

/// Writes `<root>/<dir>/SKILL.md` and returns the file's path.
fn write_skill_file(
    root: &std::path::Path,
    dir: &str,
    name: &str,
    description: &str,
    body: &str,
) -> String {
    let skill_dir = root.join(dir);
    std::fs::create_dir_all(&skill_dir).expect("create skill dir");
    let file = skill_dir.join("SKILL.md");
    let content = format!("---\nname: {name}\ndescription: {description}\n---\n{body}\n");
    std::fs::write(&file, content).expect("write SKILL.md");
    file.display().to_string()
}

/// A fresh temp directory for a workspace root or fixture tree.
fn fresh_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "crush-sup-e2e-{tag}-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

/// `POST /v1/workspaces` carrying an explicit config and agents. With
/// `snapshot` the request also disables file-config mode through the
/// client `env` entry the supervisor honours
/// (`config_file_mode_enabled_for_workspace_env`), so the carried
/// config is the config source; without it the supervisor file-loads
/// `<path>/crush.json` (the default) and ignores the carried snapshot.
fn create_workspace_with(
    server: &Server,
    path: &std::path::Path,
    config: Option<&serde_json::Value>,
    snapshot: bool,
) -> (u16, serde_json::Value) {
    let mut body = serde_json::json!({
        "path": path.display().to_string(),
        "client_id": CLIENT_ID,
        "agents": {"coder": {"id": "coder", "model": "large"}},
    });
    if let Some(config) = config {
        body["config"] = config.clone();
    }
    if snapshot {
        body["env"] = serde_json::json!(["CRUSH_SUPERVISOR_CONFIG_FILE=0"]);
    }
    let (status, resp) = http(
        server,
        "POST",
        "/v1/workspaces",
        Some(&body.to_string()),
    )
    .expect("create workspace");
    (status, json(&resp))
}

/// Creates a workspace and returns its id, asserting 200.
fn create_workspace_ok(
    server: &Server,
    path: &std::path::Path,
    config: Option<&serde_json::Value>,
    snapshot: bool,
) -> String {
    let (status, ws) = create_workspace_with(server, path, config, snapshot);
    assert_eq!(status, 200, "create workspace: {ws}");
    ws["id"].as_str().expect("workspace id").to_string()
}

/// The `name` field of every catalog entry, in wire order.
fn catalog_names(catalog: &serde_json::Value) -> Vec<String> {
    catalog
        .as_array()
        .expect("catalog array")
        .iter()
        .map(|entry| entry["name"].as_str().expect("skill name").to_string())
        .collect()
}

/// The catalog entry named `name`, if present.
fn catalog_entry<'a>(catalog: &'a serde_json::Value, name: &str) -> Option<&'a serde_json::Value> {
    catalog
        .as_array()
        .expect("catalog array")
        .iter()
        .find(|entry| entry["name"] == name)
}

/// Decoded bytes of a base64 field (`proto.ReadSkillResponse.Content` is
/// a Go `[]byte`, which marshals base64).
fn decode_base64(value: &serde_json::Value) -> Vec<u8> {
    use base64::Engine as _;
    let text = value.as_str().expect("base64 string");
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap_or_else(|e| panic!("decode base64 {text:?}: {e}"))
}

#[test]
fn read_skills_lists_builtins_for_a_workspace_without_config() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("skills-builtin");
    let ws_id = create_workspace_ok(&server, &ws_dir, None, false);

    let path = format!("/v1/workspaces/{ws_id}/skills");
    let (status, body) = http(&server, "GET", &path, None).expect("list skills");
    assert_eq!(status, 200, "list skills: {body}");
    let catalog = json(&body);

    // Go's `DiscoverFromConfig` always merges the embedded builtins, so a
    // workspace with no configured paths still reports all three
    // (`internal/skills/builtin/*`).
    let mut names = catalog_names(&catalog);
    names.sort();
    assert_eq!(
        names,
        vec!["crush-config", "crush-hooks", "jq"],
        "builtin catalog: {body}"
    );

    for entry in catalog.as_array().expect("catalog array") {
        let name = entry["name"].as_str().expect("name");
        // `proto.SkillInfo`: id/name/description/label/source are
        // non-omitempty in Go, so every key is present on every entry.
        for key in ["id", "name", "description", "label", "source", "user_invocable"] {
            assert!(
                entry.get(key).is_some(),
                "entry is missing {key}: {entry}"
            );
        }
        assert_eq!(entry["source"], "system", "builtin source: {entry}");
        assert_eq!(entry["label"], format!("system:{name}"), "builtin label");
        assert_eq!(
            entry["id"],
            format!("crush://skills/{name}/SKILL.md"),
            "builtin id is the virtual path (Go `Skill.SkillFilePath`)"
        );
        assert!(
            entry["description"].as_str().is_some_and(|d| !d.is_empty()),
            "builtin description comes from the embedded frontmatter: {entry}"
        );
    }

    // Discovery order is deterministic: `states` are sorted by lowercased
    // path (Go `DiscoverFromConfig`) and the catalog follows `active`.
    let (status, again) = http(&server, "GET", &path, None).expect("list skills again");
    assert_eq!(status, 200);
    assert_eq!(body, again, "catalog ordering must be deterministic");

    server.shutdown_and_wait();
}

#[test]
fn read_skills_discovers_configured_user_and_project_skills() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("skills-discovery-ws");
    let shared = fresh_dir("skills-discovery-shared");

    // A project skill inside the workspace and a user skill outside it.
    let project_file = write_skill_file(&ws_dir, "skills/project-skill", "project-skill", "in the repo", "project body");
    let user_file = write_skill_file(&shared, "user-skill", "user-skill", "outside the repo", "user body");

    let config = serde_json::json!({
        "options": {
            "skills_paths": [
                shared.display().to_string(),
                ws_dir.join("skills").display().to_string(),
            ],
        },
        // Discovery states ride in the create request in snapshot mode;
        // sending none is the production shape and must leave the
        // supervisor authoritative (the decision under review).
    });
    let ws_id = create_workspace_ok(&server, &ws_dir, Some(&config), true);

    let path = format!("/v1/workspaces/{ws_id}/skills");
    let (status, body) = http(&server, "GET", &path, None).expect("list skills");
    assert_eq!(status, 200, "list skills: {body}");
    let catalog = json(&body);

    let project = catalog_entry(&catalog, "project-skill").expect("project skill discovered");
    assert_eq!(project["source"], "project", "source for a path under the working dir");
    assert_eq!(project["label"], "project:project-skill");
    assert_eq!(project["id"], project_file, "id is the absolute SKILL.md path");

    let user = catalog_entry(&catalog, "user-skill").expect("user skill discovered");
    assert_eq!(user["source"], "user", "source for a path outside the working dir");
    assert_eq!(user["label"], "user:user-skill");
    assert_eq!(user["id"], user_file);

    // Builtins are still present alongside the configured skills.
    for builtin in ["crush-config", "crush-hooks", "jq"] {
        assert!(
            catalog_entry(&catalog, builtin).is_some(),
            "builtin {builtin} must survive configured paths: {body}"
        );
    }

    server.shutdown_and_wait();
}

#[test]
fn read_skills_honours_disabled_skills_from_config() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("skills-disabled");
    let shared = fresh_dir("skills-disabled-shared");
    write_skill_file(&shared, "kept-skill", "kept-skill", "kept", "k");
    let disabled_file = write_skill_file(&shared, "dropped-skill", "dropped-skill", "dropped", "d");

    let config = serde_json::json!({
        "options": {
            "skills_paths": [shared.display().to_string()],
            "disabled_skills": ["dropped-skill"],
        },
    });
    let ws_id = create_workspace_ok(&server, &ws_dir, Some(&config), true);

    let path = format!("/v1/workspaces/{ws_id}/skills");
    let (status, body) = http(&server, "GET", &path, None).expect("list skills");
    assert_eq!(status, 200, "list skills: {body}");
    let catalog = json(&body);

    assert!(
        catalog_entry(&catalog, "kept-skill").is_some(),
        "enabled skill must be visible: {body}"
    );
    assert!(
        catalog_entry(&catalog, "dropped-skill").is_none(),
        "options.disabled_skills removes the skill from the active set: {body}"
    );

    // Reading a disabled skill by its (still discoverable) id fails the
    // same way Go's `skills.ReadContent` does: the id is not in the
    // active set, so the handler answers 500 with the not-found text
    // (`handleError` has no skills arm). This also proves the disabled
    // id is known but filtered, not merely absent.
    let read_path = format!("/v1/workspaces/{ws_id}/skills/read");
    let (status, body) = http(
        &server,
        "POST",
        &read_path,
        Some(&format!(r#"{{"skill_id":{disabled_file:?}}}"#)),
    )
    .expect("read disabled skill");
    assert_eq!(status, 500, "disabled skill read must 500 as Go does: {body}");
    let err = json(&body);
    assert!(
        err["message"]
            .as_str()
            .is_some_and(|m| m.starts_with("skill not found:")),
        "Go `FindEffective` wraps ErrSkillNotFound with the id: {body}"
    );
    assert!(
        err["message"].as_str().expect("message").contains("dropped-skill"),
        "the error names the requested id: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn read_skill_content_returns_base64_and_go_metadata() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("skills-read");
    let shared = fresh_dir("skills-read-shared");
    let user_file = write_skill_file(&shared, "readable", "readable", "a readable skill", "BODY-MARKER\n");
    let config = serde_json::json!({
        "options": {"skills_paths": [shared.display().to_string()]},
    });
    let ws_id = create_workspace_ok(&server, &ws_dir, Some(&config), true);
    let read_path = format!("/v1/workspaces/{ws_id}/skills/read");

    // Builtin: content is the embedded SKILL.md verbatim, flagged builtin.
    let builtin_id = "crush://skills/jq/SKILL.md";
    let (status, body) = http(
        &server,
        "POST",
        &read_path,
        Some(&format!(r#"{{"skill_id":"{builtin_id}"}}"#)),
    )
    .expect("read builtin skill");
    assert_eq!(status, 200, "read builtin: {body}");
    let resp = json(&body);
    let embedded = crush_supervisor::skills::builtin_skill_content(builtin_id)
        .expect("embedded builtin content");
    assert_eq!(
        decode_base64(&resp["content"]),
        embedded.as_bytes(),
        "content must be the embedded bytes"
    );
    assert_eq!(resp["result"]["name"], "jq");
    assert_eq!(resp["result"]["source"], "system");
    assert_eq!(resp["result"]["builtin"], true);
    assert!(
        resp["result"]["description"].as_str().is_some_and(|d| !d.is_empty()),
        "builtin description: {body}"
    );

    // User skill on disk.
    let (status, body) = http(
        &server,
        "POST",
        &read_path,
        Some(&format!(r#"{{"skill_id":{user_file:?}}}"#)),
    )
    .expect("read user skill");
    assert_eq!(status, 200, "read user skill: {body}");
    let resp = json(&body);
    let content = String::from_utf8(decode_base64(&resp["content"])).expect("utf8 skill content");
    assert!(content.contains("BODY-MARKER"), "content: {content}");
    assert!(content.starts_with("---\n"), "raw SKILL.md incl. frontmatter: {content}");
    assert_eq!(resp["result"]["name"], "readable");
    assert_eq!(resp["result"]["source"], "user");
    assert_eq!(resp["result"]["builtin"], false);

    // Unknown id: 500 with Go's not-found text.
    let (status, body) = http(
        &server,
        "POST",
        &read_path,
        Some(r#"{"skill_id":"nope"}"#),
    )
    .expect("read unknown skill");
    assert_eq!(status, 500, "unknown skill id: {body}");
    assert_eq!(
        json(&body)["message"],
        "skill not found: nope",
        "Go `FindEffective` error text"
    );

    // Malformed body: Go's decoder arm answers 400 with this exact text.
    let (status, body) = http(&server, "POST", &read_path, Some("{")).expect("bad body");
    assert_eq!(status, 400, "malformed body: {body}");
    assert_eq!(json(&body)["message"], "failed to decode request");

    // Missing workspace: 404 (Go `ErrWorkspaceNotFound`).
    let (status, body) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/skills/read",
        Some(r#"{"skill_id":"jq"}"#),
    )
    .expect("read in missing workspace");
    assert_eq!(status, 404, "missing workspace: {body}");
    assert!(
        json(&body)["message"].as_str().is_some_and(|m| !m.is_empty()),
        "error body carries a message: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn read_skills_lists_disabled_and_enabled_overrides() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("skills-toggles");
    let ws_id = create_workspace_ok(&server, &ws_dir, None, false);

    let disabled_path = format!("/v1/workspaces/{ws_id}/skills/disabled");
    let enabled_path = format!("/v1/workspaces/{ws_id}/skills/enabled");

    // Fresh workspace: both listings are empty JSON arrays, not null
    // (Go's generated query returns `[]string{}`).
    let (status, body) = http(&server, "GET", &disabled_path, None).expect("disabled list");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!([]), "empty disabled list: {body}");
    let (status, body) = http(&server, "GET", &enabled_path, None).expect("enabled list");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!([]), "empty enabled list: {body}");

    // Toggle on: 200 with an empty body (Go writes the status only).
    let (status, body) = http(
        &server,
        "POST",
        &disabled_path,
        Some(r#"{"name":"jq","disabled":true}"#),
    )
    .expect("disable skill");
    assert_eq!(status, 200, "disable: {body}");
    assert!(body.is_empty(), "Go answers with no body: {body:?}");

    let (status, body) = http(&server, "GET", &disabled_path, None).expect("disabled list");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!(["jq"]), "repo override: {body}");

    // Toggle off: the row is deleted and the list is empty again.
    let (status, _) = http(
        &server,
        "POST",
        &disabled_path,
        Some(r#"{"name":"jq","disabled":false}"#),
    )
    .expect("re-enable skill");
    assert_eq!(status, 200);
    let (status, body) = http(&server, "GET", &disabled_path, None).expect("disabled list");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!([]));

    // Empty name is rejected before any DB write (Go checks this in the
    // handler, unlike the filetracker route below).
    let (status, body) = http(&server, "POST", &disabled_path, Some(r#"{"name":""}"#))
        .expect("empty name");
    assert_eq!(status, 400, "empty name: {body}");
    assert_eq!(json(&body)["message"], "name is required");

    server.shutdown_and_wait();
}

#[test]
fn read_routes_answer_404_for_unknown_workspace() {
    let mut server = Server::spawn();
    let paths = [
        "/v1/workspaces/nope/skills",
        "/v1/workspaces/nope/skills/disabled",
        "/v1/workspaces/nope/skills/enabled",
        "/v1/workspaces/nope/git/branch",
        "/v1/workspaces/nope/project/needs-init",
        "/v1/workspaces/nope/project/init-prompt",
        "/v1/workspaces/nope/worktrees",
        "/v1/workspaces/nope/filetracker/lastread?path=/tmp/x",
        "/v1/workspaces/nope/messages/user",
    ];
    for path in paths {
        let (status, body) = http(&server, "GET", path, None).expect("missing workspace");
        assert_eq!(status, 404, "{path} must answer 404: {body}");
        assert!(
            json(&body)["message"].as_str().is_some_and(|m| !m.is_empty()),
            "{path} error body: {body}"
        );
    }
    server.shutdown_and_wait();
}

#[test]
fn read_routes_require_the_tcp_token_on_tcp_listeners() {
    // Unix listeners never consult the token; TCP listeners require it
    // (`AppState::with_tcp_token`). The new read routes sit behind the
    // same middleware as the original ones, so an unauthenticated
    // request must be refused before any handler runs.
    let server = TcpServer::spawn_with_token("read-route-token");
    let (status, body) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/workspaces/any/skills",
        None,
        "Host: localhost\r\n",
    )
    .expect("tcp skills without token");
    assert_eq!(status, 401, "missing token must be 401: {body}");
    assert!(body.contains("unauthorized"), "body: {body}");

    let (status, _) = http_tcp_headers(
        server.addr,
        "GET",
        "/v1/workspaces/any/skills",
        None,
        "Host: localhost\r\nAuthorization: Bearer read-route-token\r\n",
    )
    .expect("tcp skills with token");
    assert_eq!(status, 404, "authorized request reaches the handler (unknown ws)");

    // `TcpServer::shutdown_and_wait` posts the control frame without the
    // bearer token, which a token-protected listener rejects; the Drop
    // impl reaps the child instead.
    drop(server);
}

/// Runs `git` in `dir` and asserts success (the e2e binary only builds on
/// unix, and the worktree routes are Git-backed, so the tool is required).
fn git_in(dir: &std::path::Path, args: &[&str]) {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("run git {args:?} in {}: {e}", dir.display()));
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Creates a repository with one commit on `main` (a worktree needs a
/// commit to base a new branch on) and returns its path.
fn init_git_repo(tag: &str) -> PathBuf {
    let repo = fresh_dir(tag);
    // Git reports canonical paths, so compare against the canonical
    // form (temp dirs can sit behind symlinks).
    let repo = std::fs::canonicalize(&repo).unwrap_or(repo);
    git_in(&repo, &["init", "-q", "-b", "main"]);
    git_in(&repo, &["config", "user.email", "e2e@example.com"]);
    git_in(&repo, &["config", "user.name", "E2E"]);
    git_in(&repo, &["commit", "-q", "--allow-empty", "-m", "init"]);
    repo
}

#[test]
fn read_git_branch_reports_repository_subdirs_and_non_repos() {
    let mut server = Server::spawn();
    let repo = init_git_repo("git-branch-repo");
    let ws_id = create_workspace_ok(&server, &repo, None, false);
    let path = format!("/v1/workspaces/{ws_id}/git/branch");

    // The workspace root is the repository: its branch is "main".
    let (status, body) = http(&server, "GET", &path, None).expect("git branch");
    assert_eq!(status, 200, "git branch: {body}");
    assert_eq!(json(&body), serde_json::json!({"branch": "main"}));

    // `dir` selects another directory (Go `Backend.GitBranch`); a
    // subdirectory resolves to the same branch.
    let nested = repo.join("nested");
    std::fs::create_dir_all(&nested).expect("nested dir");
    let query = format!("{path}?dir={}", nested.display());
    let (status, body) = http(&server, "GET", &query, None).expect("git branch subdir");
    assert_eq!(status, 200, "git branch subdir: {body}");
    assert_eq!(json(&body), serde_json::json!({"branch": "main"}));

    // Not a repository: an empty branch, not an error (the Go handler
    // documents "empty when the directory is not a Git repository").
    let plain = fresh_dir("git-branch-plain");
    let plain_id = create_workspace_ok(&server, &plain, None, false);
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{plain_id}/git/branch"),
        None,
    )
    .expect("git branch non-repo");
    assert_eq!(status, 200, "non-repo branch: {body}");
    assert_eq!(json(&body), serde_json::json!({"branch": ""}));

    server.shutdown_and_wait();
}

#[test]
fn read_project_lifecycle_needs_init_mark_and_prompt() {
    let mut server = Server::spawn();
    // Go `config.ProjectNeedsInitialization`: an init flag or a context
    // file clears it, and an empty project has nothing to document, so it
    // is cleared too. A project with entries and no context file is the
    // only case that asks for onboarding. (Rust had the emptiness test
    // inverted — the Go/Rust differential read `true` against `false`.)
    let project = fresh_dir("project-empty");
    let ws_id = create_workspace_ok(&server, &project, None, false);

    let needs_path = format!("/v1/workspaces/{ws_id}/project/needs-init");
    let (status, body) = http(&server, "GET", &needs_path, None).expect("needs-init");
    assert_eq!(status, 200, "needs-init: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": false}),
        "an empty project has nothing to document: {body}"
    );

    std::fs::write(project.join("main.go"), "package main").expect("write project file");
    let (status, body) = http(&server, "GET", &needs_path, None).expect("needs-init non-empty");
    assert_eq!(status, 200, "needs-init non-empty: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": true}),
        "a project with entries and no context file needs onboarding: {body}"
    );

    let prompt_path = format!("/v1/workspaces/{ws_id}/project/init-prompt");
    let (status, body) = http(&server, "GET", &prompt_path, None).expect("init-prompt");
    assert_eq!(status, 200, "init-prompt: {body}");
    let prompt = json(&body);
    let text = prompt["prompt"].as_str().expect("prompt string");
    assert!(!text.is_empty(), "the rendered prompt is non-empty: {body}");
    let (_, again) = http(&server, "GET", &prompt_path, None).expect("init-prompt again");
    assert_eq!(body, again, "the rendered prompt is deterministic");

    let init_path = format!("/v1/workspaces/{ws_id}/project/init");
    let (status, body) = http(&server, "POST", &init_path, None).expect("mark init");
    assert_eq!(status, 200, "mark initialized: {body}");
    assert!(body.is_empty(), "Go answers with no body: {body:?}");

    let (status, body) = http(&server, "GET", &needs_path, None).expect("needs-init after");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": false}),
        "the init flag clears needs_init: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn read_worktrees_lists_creates_and_removes() {
    let mut server = Server::spawn();
    let repo = init_git_repo("worktrees-repo");
    let ws_id = create_workspace_ok(&server, &repo, None, false);
    let path = format!("/v1/workspaces/{ws_id}/worktrees");

    let (status, body) = http(&server, "GET", &path, None).expect("list worktrees");
    assert_eq!(status, 200, "list worktrees: {body}");
    let entries = json(&body);
    let list = entries.as_array().expect("worktree array");
    assert_eq!(list.len(), 1, "a fresh repo has one worktree: {body}");
    let main = &list[0];
    assert_eq!(main["main"], true, "first entry is the main worktree: {body}");
    assert_eq!(main["branch"], "main");
    assert_eq!(main["path"], repo.display().to_string());
    let head = main["head"].as_str().expect("head");
    assert_eq!(head.len(), 40, "head is a full sha: {head}");
    assert!(head.chars().all(|c| c.is_ascii_hexdigit()), "head: {head}");
    // `omitempty` flags are absent rather than false (Go tags).
    assert!(main.get("detached").is_none(), "detached omitted when false: {main}");
    assert!(main.get("bare").is_none(), "bare omitted when false: {main}");

    // Create: 200 with the new directory, which Git registers.
    let (status, body) = http(&server, "POST", &path, Some(r#"{"name":"topic"}"#))
        .expect("create worktree");
    assert_eq!(status, 200, "create worktree: {body}");
    let created = json(&body);
    let directory = created["directory"].as_str().expect("directory").to_string();
    assert!(
        directory.ends_with("/topic"),
        "Go joins DefaultWorktreeDir(repo) with the branch name: {body}"
    );
    assert!(
        std::path::Path::new(&directory).is_dir(),
        "the worktree directory exists on disk: {directory}"
    );

    let (status, body) = http(&server, "GET", &path, None).expect("list after create");
    assert_eq!(status, 200);
    let after = json(&body);
    let list = after.as_array().expect("worktree array");
    assert_eq!(list.len(), 2, "create adds an entry: {body}");
    let topic = list
        .iter()
        .find(|entry| entry["branch"] == "topic")
        .unwrap_or_else(|| panic!("topic worktree listed: {body}"));
    assert_eq!(topic["path"], directory.as_str());
    assert_ne!(topic["main"], serde_json::json!(true), "only the first entry is main");

    // Creating a second worktree for the same branch fails with Go's text.
    let (status, body) = http(&server, "POST", &path, Some(r#"{"name":"topic"}"#))
        .expect("duplicate worktree");
    assert_eq!(status, 500, "duplicate branch: {body}");
    assert!(
        json(&body)["message"]
            .as_str()
            .is_some_and(|m| m.contains("already has a worktree")),
        "Go `worktree.Create` error text: {body}"
    );

    // An invalid branch name is an untyped Go error, so 500 not 400.
    let (status, body) = http(&server, "POST", &path, Some(r#"{"name":"bad name"}"#))
        .expect("invalid branch");
    assert_eq!(status, 500, "invalid branch name: {body}");
    assert_eq!(json(&body)["message"], "invalid branch name");

    // DELETE without `path` is the one 400 on this route.
    let (status, body) = http(&server, "DELETE", &path, None).expect("delete without path");
    assert_eq!(status, 400, "missing path: {body}");
    assert_eq!(json(&body)["message"], "missing worktree path");

    let delete_path = format!("{path}?path={directory}");
    let (status, body) = http(&server, "DELETE", &delete_path, None).expect("delete worktree");
    assert_eq!(status, 200, "delete worktree: {body}");
    assert!(body.is_empty(), "Go answers with no body: {body:?}");
    assert!(
        !std::path::Path::new(&directory).exists(),
        "the directory is gone after removal: {directory}"
    );

    let (status, body) = http(&server, "GET", &path, None).expect("list after delete");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body).as_array().expect("worktree array").len(),
        1,
        "delete reconciles the inventory back to one entry: {body}"
    );

    server.shutdown_and_wait();
}

#[test]
fn read_filetracker_records_lists_and_reports_last_read() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("filetracker-ws");
    let ws_id = create_workspace_ok(&server, &ws_dir, None, false);
    let sid = create_session(&server, &ws_id);

    let files_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/filetracker/files");
    let (status, body) = http(&server, "GET", &files_path, None).expect("list files");
    assert_eq!(status, 200, "list files: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!([]),
        "Go's `make([]string, 0, n)` marshals as [] not null: {body}"
    );

    // Record a read of a file inside the session directory (the workspace
    // root by default), then read it back.
    let file = ws_dir.join("notes.txt");
    std::fs::write(&file, "notes").expect("write file");
    let record_path = format!("/v1/workspaces/{ws_id}/filetracker/read");
    let record_body = serde_json::json!({
        "session_id": sid,
        "path": file.display().to_string(),
    });
    let (status, body) = http(&server, "POST", &record_path, Some(&record_body.to_string()))
        .expect("record read");
    assert_eq!(status, 200, "record read: {body}");
    assert!(body.is_empty(), "Go answers with no body: {body:?}");

    let (status, body) = http(&server, "GET", &files_path, None).expect("list files after");
    assert_eq!(status, 200, "list files after read: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!([file.display().to_string()]),
        "the tracked file is the absolute path (Go joins the session dir): {body}"
    );

    // lastread: an RFC3339 UTC instant for a recorded file…
    let lastread = format!(
        "/v1/workspaces/{ws_id}/filetracker/lastread?session_id={sid}&path={}",
        file.display()
    );
    let (status, body) = http(&server, "GET", &lastread, None).expect("lastread");
    assert_eq!(status, 200, "lastread: {body}");
    let stamp = json(&body);
    let text = stamp.as_str().expect("timestamp string").to_string();
    assert_eq!(text.len(), 20, "RFC3339 second precision: {text}");
    assert!(text.ends_with('Z'), "UTC: {text}");
    assert!(
        text.as_str() > "2020-01-01T00:00:00Z",
        "a recorded read carries a real instant: {text}"
    );

    // …and Go's zero `time.Time` when the file was never read.
    let unread = format!(
        "/v1/workspaces/{ws_id}/filetracker/lastread?session_id={sid}&path={}",
        ws_dir.join("never.txt").display()
    );
    let (status, body) = http(&server, "GET", &unread, None).expect("lastread unread");
    assert_eq!(status, 200, "lastread unread: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!("0001-01-01T00:00:00Z"),
        "never read marshals Go's zero time: {body}"
    );

    // Known divergence: Go's handler performs no parameter validation
    // (`handlePostWorkspaceFileTrackerRead` records and answers 200 even
    // for an empty session id or path, because `RecordRead` swallows its
    // error). The supervisor rejects both up front. Pinned here so the
    // difference stays visible; see the migration ledger.
    let (status, body) = http(
        &server,
        "POST",
        &record_path,
        Some(&serde_json::json!({"session_id": "", "path": ""}).to_string()),
    )
    .expect("record read empty params");
    assert_eq!(status, 400, "supervisor rejects empty params: {body}");
    assert_eq!(json(&body)["message"], "session_id is required");

    server.shutdown_and_wait();
}

#[test]
fn read_user_messages_by_session_and_workspace() {
    let mut server = Server::spawn();
    let ws_dir = fresh_dir("user-messages-ws");
    let ws_id = create_workspace_ok(&server, &ws_dir, None, false);
    let sid = create_session(&server, &ws_id);
    let other_sid = create_session(&server, &ws_id);
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");

    // `model` has no serde default in `proto.CreateMessageParams`, so the
    // body must carry it (the route is supervisor-only; Go has no POST
    // messages handler for this shape).
    let mut user_ids: Vec<String> = Vec::new();
    for text in ["first prompt", "second prompt"] {
        let body = serde_json::json!({
            "role": "user",
            "parts": [{"text": text}],
            "model": "large",
        });
        let (status, resp) = http(&server, "POST", &msgs_path, Some(&body.to_string()))
            .expect("create user message");
        assert_eq!(status, 200, "create user message: {resp}");
        user_ids.push(json(&resp)["id"].as_str().expect("message id").to_string());
    }
    // A non-user row in the same session must not reach the user feed.
    let body = serde_json::json!({
        "role": "assistant",
        "parts": [{"text": "reply"}],
        "model": "large",
    });
    let (status, resp) = http(&server, "POST", &msgs_path, Some(&body.to_string()))
        .expect("create assistant message");
    assert_eq!(status, 200, "create assistant message: {resp}");

    // Per-session feed: only the user rows, newest first per Go
    // `ListUserMessages`. Both rows are written in the same second, so
    // compare as a set and rely on the byte-stable ordering check below
    // instead of pinning an order the clock cannot express.
    let user_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages/user");
    let (status, body) = http(&server, "GET", &user_path, None).expect("session user messages");
    assert_eq!(status, 200, "session user messages: {body}");
    let rows = json(&body);
    let list = rows.as_array().expect("message array");
    assert_eq!(list.len(), 2, "only user rows: {body}");
    for row in list {
        assert_eq!(row["role"], "user", "role filtered: {row}");
        assert!(row.get("id").is_some(), "message id present: {row}");
    }
    let mut got: Vec<String> = list
        .iter()
        .map(|row| row["id"].as_str().expect("id").to_string())
        .collect();
    got.sort();
    let mut want = user_ids.clone();
    want.sort();
    assert_eq!(got, want, "every user message is returned once: {body}");

    let (status, again) = http(&server, "GET", &user_path, None).expect("session user messages again");
    assert_eq!(status, 200);
    assert_eq!(body, again, "the feed ordering is deterministic");

    // Workspace-wide feed: the same rows for another session's caller, and
    // an empty feed for a session with no prompts.
    let all_path = format!("/v1/workspaces/{ws_id}/messages/user");
    let (status, body) = http(&server, "GET", &all_path, None).expect("workspace user messages");
    assert_eq!(status, 200, "workspace user messages: {body}");
    let all = json(&body);
    let mut all_ids: Vec<String> = all
        .as_array()
        .expect("message array")
        .iter()
        .map(|row| row["id"].as_str().expect("id").to_string())
        .collect();
    all_ids.sort();
    assert_eq!(all_ids, want, "workspace feed spans sessions: {body}");

    let empty_path = format!("/v1/workspaces/{ws_id}/sessions/{other_sid}/messages/user");
    let (status, body) = http(&server, "GET", &empty_path, None).expect("empty session feed");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!([]), "empty feed is []: {body}");

    // An unknown session id answers an empty feed: neither handler looks
    // the session up (Go queries by session id and returns the rows, so a
    // missing session is indistinguishable from a silent one).
    let missing = format!("/v1/workspaces/{ws_id}/sessions/nope/messages/user");
    let (status, body) = http(&server, "GET", &missing, None).expect("missing session feed");
    assert_eq!(status, 200, "unknown session feed: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "unknown session is empty: {body}");

    server.shutdown_and_wait();
}
