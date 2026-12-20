//! End-to-end wire tests for the supervisor skeleton: spawn the real
//! binary on a temporary unix socket and drive it with raw HTTP/1.1.
//!
//! Covers the Task 1 contract: `GET /v1/health` answers 200 while
//! serving and 503 once shutdown is committed, `GET /v1/version`
//! carries the Go `VersionInfo` keys, control commands follow the
//! Go handler's status codes, and every unimplemented route answers
//! the supervisor 501 JSON.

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
        .env_remove("CRUSH_DISABLE_DEFAULT_PROVIDERS")
        .env_remove("CRUSH_SKILLS_DIR")
        .env_remove("CRUSH_AGENTS_DIR")
        .env_remove("CATWALK_URL")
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

impl Server {
    /// Isolated config-discovery root seeded by [`apply_config_isolation`].
    fn config_root(&self) -> PathBuf {
        self.sock.with_extension("cfghome")
    }

    /// Global-data config file (`CRUSH_GLOBAL_DATA/crush.json`).
    fn global_config_path(&self) -> PathBuf {
        self.config_root().join("global-data").join("crush.json")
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
fn unknown_route_answers_501_json() {
    let mut server = Server::spawn();

    for path in ["/v1/nope", "/"] {
        let (status, body) = http(&server, "GET", path, None).expect("unknown route");
        assert_eq!(status, 501, "{path} must answer 501 before implementation");
        let v = json(&body);
        assert_eq!(
            v.get("message").and_then(|m| m.as_str()),
            Some("not implemented in rust supervisor"),
            "{path} 501 body must carry the supervisor message: {body}"
        );
    }

    server.shutdown_and_wait();
}

const CLIENT_ID: &str = "550e8400-e29b-41d4-a716-446655440000";
const CLIENT_ID_2: &str = "550e8400-e29b-41d4-a716-446655440001";

/// Writes `config` as the workspace's crush.json fixture (the
/// file-mode config source at `server.data_dir`, the path these
/// tests create at) before workspace create.
fn write_workspace_config_fixture(server: &Server, config: &serde_json::Value) {
    std::fs::write(server.data_dir.join("crush.json"), config.to_string())
        .expect("write workspace crush.json fixture");
}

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
    let mut server = Server::spawn();
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({"options": {"retry_max_attempts": 1}}),
    );
    let path = server.data_dir.display().to_string();

    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    assert!(!ws_id.is_empty());
    // File-mode create: the loaded crush.json fixture is the
    // config source (retry_max_attempts arrives from disk, not
    // from the carried create payload the helper still sends).
    assert_eq!(
        ws["config"]["options"]["retry_max_attempts"], 1,
        "fixture config loaded: {ws}"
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

#[test]
fn workspace_config_set_get_remove_and_model() {
    let mut server = Server::spawn();
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({"options": {"retry_max_attempts": 1}}),
    );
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

#[test]
fn global_config_compact_user_messages_and_filetracker() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();

    // Global server config marshals as `{}` (Go's ConfigStore has no
    // exported fields).
    let (status, body) = http(&server, "GET", "/v1/config", None).expect("global config");
    assert_eq!(status, 200);
    assert_eq!(json(&body), serde_json::json!({}), "global config: {body}");

    // Compact mode writes options.tui.compact_mode and publishes
    // config_changed.
    let compact_path = format!("/v1/workspaces/{ws_id}/config/compact");
    let (status, body) = http(
        &server,
        "POST",
        &compact_path,
        Some(r#"{"scope":0,"enabled":true}"#),
    )
    .expect("compact on");
    assert_eq!(status, 200, "compact on: {status} {body}");
    assert!(body.is_empty(), "compact answers empty 200: {body:?}");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["options"]["tui"]["compact_mode"], true,
        "compact enabled: {cfg}"
    );
    let (status, _) = http(
        &server,
        "POST",
        &compact_path,
        Some(r#"{"scope":0,"enabled":false}"#),
    )
    .expect("compact off");
    assert_eq!(status, 200);
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(
        cfg["options"]["tui"]["compact_mode"], false,
        "compact disabled: {cfg}"
    );
    let (status, _) = http(
        &server,
        "POST",
        &compact_path,
        Some(r#"{"scope":9,"enabled":true}"#),
    )
    .expect("compact bad scope");
    assert_eq!(status, 400, "bad scope rejected");

    // Session and workspace user-message listings filter role=user.
    let sessions_path = format!("/v1/workspaces/{ws_id}/sessions");
    let (status, body) =
        http(&server, "POST", &sessions_path, Some(r#"{"title":"One"}"#)).expect("create session");
    assert_eq!(status, 200, "create session: {status} {body}");
    let sid = json(&body)["id"].as_str().expect("session id").to_string();
    let msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages");
    for role in ["user", "assistant", "user"] {
        let body =
            format!(r#"{{"role":"{role}","parts":[{{"text":"hi"}}],"model":"","provider":""}}"#);
        let (status, resp) =
            http(&server, "POST", &msgs_path, Some(&body)).expect("create message");
        assert_eq!(status, 200, "create {role} message: {status} {resp}");
    }
    let user_msgs_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}/messages/user");
    let (status, body) = http(&server, "GET", &user_msgs_path, None).expect("session user msgs");
    assert_eq!(status, 200);
    let arr = json(&body);
    let arr = arr.as_array().expect("message array");
    assert_eq!(arr.len(), 2, "two user messages: {body}");
    assert!(arr.iter().all(|m| m["role"] == "user"), "only user: {body}");

    let all_user_path = format!("/v1/workspaces/{ws_id}/messages/user");
    let (status, body) = http(&server, "GET", &all_user_path, None).expect("all user msgs");
    assert_eq!(status, 200);
    let arr = json(&body);
    let arr = arr.as_array().expect("message array");
    assert_eq!(arr.len(), 2, "two user messages across sessions: {body}");
    assert!(arr.iter().all(|m| m["role"] == "user"), "only user: {body}");

    // Filetracker stores paths relative to the session directory,
    // lists them joined back to that directory, and reports the last
    // read time (zero time when never read).
    let subdir = server.data_dir.join("sub");
    std::fs::create_dir_all(&subdir).expect("create session subdir");
    let subdir_s = subdir.display().to_string();
    let body = format!(r#"{{"title":"Dir","directory":{subdir_s:?}}}"#);
    let (status, body) = http(&server, "POST", &sessions_path, Some(&body)).expect("dir session");
    assert_eq!(status, 200, "create dir session: {status} {body}");
    let dir_sid = json(&body)["id"]
        .as_str()
        .expect("dir session id")
        .to_string();

    let file_path = format!("{subdir_s}/nested/a.txt");
    let read_path = format!("/v1/workspaces/{ws_id}/filetracker/read");
    let body = format!(r#"{{"session_id":{dir_sid:?},"path":{file_path:?}}}"#);
    let (status, resp) = http(&server, "POST", &read_path, Some(&body)).expect("record read");
    assert_eq!(status, 200, "record read: {status} {resp}");
    assert!(resp.is_empty(), "record read empty 200: {resp:?}");

    let files_path = format!("/v1/workspaces/{ws_id}/sessions/{dir_sid}/filetracker/files");
    let (status, body) = http(&server, "GET", &files_path, None).expect("list files");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!([file_path]),
        "files joined with session dir: {body}"
    );

    let lastread = format!(
        "/v1/workspaces/{ws_id}/filetracker/lastread?session_id={dir_sid}&path={file_path}"
    );
    let (status, body) = http(&server, "GET", &lastread, None).expect("lastread");
    assert_eq!(status, 200);
    let ts = json(&body);
    let ts = ts.as_str().expect("timestamp string");
    assert!(
        ts.ends_with('Z') && ts.starts_with("20"),
        "recorded read timestamp: {ts}"
    );

    let never = format!(
        "/v1/workspaces/{ws_id}/filetracker/lastread?session_id={dir_sid}&path={subdir_s}/never.txt"
    );
    let (status, body) = http(&server, "GET", &never, None).expect("never lastread");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        "0001-01-01T00:00:00Z",
        "never-read file yields Go zero time: {body}"
    );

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
    let body = format!(r#"{{"scope":0,"key":{key:?},"value":{value}}}"#);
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
    assert_eq!(
        entry["chatgpt_models"],
        serde_json::json!([{"id": "gpt-cx"}]),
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

fn seed_oauth_token(server: &Server, ws_id: &str, provider_id: &str, token_json: &str) {
    seed_config_set(
        server,
        ws_id,
        &format!("providers.{provider_id}.oauth"),
        token_json,
    );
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
    Server::spawn_with_envs(&[(var, url)])
}

#[test]
fn workspace_config_refresh_oauth_unknown_workspace_is_404() {
    let mut server = Server::spawn();
    let (status, body) =
        post_refresh_oauth(&server, "no-such-workspace", &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 404, "unknown workspace: {status} {body}");
    assert_eq!(json(&body)["message"], "workspace not found");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_provider_not_found() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 500, "provider not found: {status} {body}");
    assert_eq!(json(&body)["message"], "provider xai not found");

    server.shutdown_and_wait();
}

#[test]
fn workspace_config_refresh_oauth_no_oauth_token() {
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    // Provider entry exists but carries no oauth token.
    seed_config_set(&server, &ws_id, "providers.xai.api_key", r#""at-old""#);

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 500, "no oauth token: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "provider xai does not have an OAuth token"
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
fn workspace_config_refresh_oauth_hyper_unsupported() {
    // Hyper is dropped from the Rust supervisor: even a stored oauth
    // token for the `hyper` id answers the generic unsupported
    // provider error, and no exchange is attempted.
    let mut server = Server::spawn();
    let ws_id = create_ws(&server);
    seed_oauth_token(
        &server,
        &ws_id,
        "hyper",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "hyper"));
    assert_eq!(status, 500, "hyper refresh: {status} {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to refresh OAuth token for provider hyper: OAuth refresh not supported for provider hyper"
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
    seed_oauth_token(
        &server,
        &ws_id,
        "openai",
        r#"{"access_token":"at-old","refresh_token":"rt-old","expires_in":3600,"expires_at":1}"#,
    );
    seed_config_set(
        &server,
        &ws_id,
        "providers.openai.api_key",
        r#""sk-manual""#,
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
    assert_eq!(
        entry["api_key"], "sk-manual",
        "openai is never mirrored (a manual key coexists): {cfg}"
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

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 200, "xai refresh: {status} {body}");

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

    let sock = server.sock.clone();
    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "xai");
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
        cfg["providers"]["xai"]["oauth"]["access_token"], "at-new",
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

    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "xai");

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
    let (status, resp) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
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

    // First refresh: gated mid-exchange, holding the shared lock.
    let sock = server.sock.clone();
    let path = format!("/v1/workspaces/{ws_id}/config/refresh-oauth");
    let body = refresh_oauth_body(0, "xai");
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
        let body = r#"{"scope":0,"provider_id":"xai","kind":"oauth","api_key":{"access_token":"at-written","refresh_token":"rt-written","expires_in":3600,"expires_at":9999999999}}"#;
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

    let (status, resp) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 200, "second refresh: {status} {resp}");
    let hits = mock.hits();
    assert_eq!(hits.len(), 2, "two exchanges total: {hits:?}");
    assert!(
        hits[1].contains("refresh_token=rt-written"),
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

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(0, "xai"));
    assert_eq!(status, 200, "refresh over valid snapshot: {status} {body}");
    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(cfg["providers"]["xai"]["oauth"]["access_token"], "at-new");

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
        post_refresh_oauth(&server, &ws_id, r#"{"scope":"x","provider_id":"xai"}"#);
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

    let (status, body) = post_refresh_oauth(&server, &ws_id, &refresh_oauth_body(99, "xai"));
    assert_eq!(status, 200, "scope 99: {status} {body}");

    let cfg = get_workspace_config(&server, &ws_id);
    assert_eq!(cfg["providers"]["xai"]["oauth"]["access_token"], "at-new");

    server.shutdown_and_wait();
}

// --- providers ---

#[test]
fn workspace_providers_lists_enriched_entries_sorted_without_hyper() {
    let mut server = Server::spawn();
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({
            "providers": {
                "xai": {"api_key": "xai-key"},
                "anthropic": {"api_key": "sk-ant-test"}
            }
        }),
    );
    let ws_id = create_ws(&server);

    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/providers"),
        None,
    )
    .expect("get providers");
    assert_eq!(status, 200, "providers: {status} {body}");
    let providers = json(&body);
    let list = providers.as_array().expect("providers array");
    assert!(!list.is_empty(), "providers non-empty: {body}");
    let mut ids: Vec<String> = list
        .iter()
        .map(|item| {
            item["id"]
                .as_str()
                .expect("provider id is a string")
                .to_string()
        })
        .collect();
    let sorted = {
        let mut copy = ids.clone();
        copy.sort();
        copy
    };
    assert_eq!(ids, sorted, "ids sorted ascending: {body}");
    ids.dedup();
    assert!(
        ids.iter().any(|id| id == "anthropic"),
        "anthropic listed: {body}"
    );
    assert!(
        !ids.iter().any(|id| id == "hyper"),
        "hyper never listed: {body}"
    );

    let (status, body) = http(
        &server,
        "GET",
        "/v1/workspaces/no-such-workspace/providers",
        None,
    )
    .expect("unknown workspace providers");
    assert_eq!(status, 404, "unknown workspace: {status} {body}");
    assert_eq!(json(&body)["message"], "workspace not found");

    server.shutdown_and_wait();
}

#[test]
fn workspace_providers_empty_config_is_empty_array() {
    let mut server = Server::spawn();
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({"options": {"retry_max_attempts": 1}}),
    );
    let ws_id = create_ws(&server);

    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/providers"),
        None,
    )
    .expect("get providers");
    assert_eq!(status, 200, "providers: {status} {body}");
    assert_eq!(json(&body), serde_json::json!([]), "empty array: {body}");

    server.shutdown_and_wait();
}

// --- docs ---

/// Sends a raw GET and returns `(status, response head, body)` so tests
/// can inspect response headers such as Content-Type and Location.
fn raw_get(server: &Server, path: &str) -> (u16, String, String) {
    let mut stream = UnixStream::connect(&server.sock).expect("connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .expect("write raw GET request");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read raw response");
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");
    (status, head.to_string(), body.to_string())
}

#[test]
fn docs_routes_serve_html_redirect_and_openapi() {
    let mut server = Server::spawn();

    let (status, head, body) = raw_get(&server, "/v1/docs");
    assert_eq!(status, 301, "docs redirect: {head} {body}");
    assert!(
        head.to_ascii_lowercase().contains("location: /v1/docs/"),
        "Location header: {head}"
    );

    let (status, head, body) = raw_get(&server, "/v1/docs/");
    assert_eq!(status, 200, "docs html: {head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: text/html; charset=utf-8"),
        "html content type: {head}"
    );
    assert!(body.contains("<title>Crush API</title>"), "title: {body}");
    for path in [
        "/v1/health",
        "/v1/workspaces/{id}/theme",
        "/v1/workspaces/{id}/providers",
        "/v1/workspaces/{id}/events",
    ] {
        assert!(body.contains(path), "html missing known path {path}");
    }

    let (status, head, body) = raw_get(&server, "/v1/docs/openapi.json");
    assert_eq!(status, 200, "openapi: {head}");
    assert!(
        head.to_ascii_lowercase()
            .contains("content-type: application/json"),
        "json content type: {head}"
    );
    assert!(
        !body.ends_with('\n'),
        "raw spec body has no trailing newline"
    );
    let doc = json(&body);
    assert_eq!(doc["openapi"], "3.2.1");
    let paths = doc["paths"].as_object().expect("paths object");
    let distinct: std::collections::HashSet<&str> = crush_supervisor::endpoints::V1_ENDPOINTS
        .iter()
        .map(|e| e.path)
        .collect();
    assert_eq!(
        paths.len(),
        distinct.len(),
        "one spec path per distinct path"
    );
    let operations: usize = paths
        .values()
        .map(|item| item.as_object().expect("path item").len())
        .sum();
    assert_eq!(
        operations,
        crush_supervisor::endpoints::V1_ENDPOINTS.len(),
        "one operation per v1 endpoint"
    );

    let (status, _) = http(&server, "GET", "/v1/not-a-route", None).expect("unknown route");
    assert_eq!(status, 501, "unknown route hits the 501 fallback");
    let (status, _) = http(&server, "POST", "/v1/docs/", Some("{}")).expect("wrong method");
    assert_eq!(status, 501, "wrong method hits the 501 fallback");

    server.shutdown_and_wait();
}

#[test]
fn workspace_routes_never_answer_501() {
    let mut server = Server::spawn();
    for e in crush_supervisor::endpoints::V1_ENDPOINTS {
        if !e.path.starts_with("/v1/workspaces/") {
            continue;
        }
        if e.response == crush_supervisor::endpoints::ResponseKind::Sse {
            continue;
        }
        let path = dummy_workspace_path(e.path);
        let body = e.request.then_some("{}");
        let (status, response_body) = http(&server, e.method, &path, body)
            .unwrap_or_else(|err| panic!("{} {}: {err}", e.method, e.path));
        assert_ne!(
            status, 501,
            "{} {} answered 501: {response_body}",
            e.method, e.path
        );
    }
    server.shutdown_and_wait();
}

fn dummy_workspace_path(path: &str) -> String {
    let mut out = String::new();
    let mut chars = path.chars();
    while let Some(ch) = chars.next() {
        if ch == '{' {
            let name: String = chars.by_ref().take_while(|c| *c != '}').collect();
            out.push_str(match name.as_str() {
                "id" => "missing-ws",
                "sid" => "missing-session",
                _ => "x",
            });
        } else {
            out.push(ch);
        }
    }
    out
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
fn wrong_method_answers_501_json() {
    let mut server = Server::spawn();

    for (method, path) in [
        ("POST", "/v1/health"),
        ("PUT", "/v1/health"),
        ("DELETE", "/v1/version"),
        ("GET", "/v1/control"),
        ("PATCH", "/v1/version"),
    ] {
        let (status, body) =
            http(&server, method, path, None).unwrap_or_else(|e| panic!("{method} {path}: {e}"));
        assert_eq!(status, 501, "{method} {path} must answer 501, not 405");
        assert_eq!(
            json(&body).get("message").and_then(|m| m.as_str()),
            Some("not implemented in rust supervisor"),
            "{method} {path} 501 body must carry the supervisor message: {body}"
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

    // Non-strict path that also exercises 501 fallback behind guard
    // ordering will be covered elsewhere; use health for guard check.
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
fn cross_origin_tcp_mismatched_origin_and_501_behind_guard() {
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

    // Passing the guard, unknown routes still 501 with supervisor JSON.
    let (status, body) =
        http_tcp_headers(server.addr, "GET", "/v1/nope", None, "Host: localhost\r\n")
            .expect("unknown route over tcp");
    assert_eq!(status, 501, "unknown tcp route must answer 501");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("not implemented in rust supervisor"),
        "501 body must carry supervisor message: {body}"
    );

    // Wrong method to known path also 501 (method_not_allowed fallback),
    // and guard still runs first on evil host.
    let (status, _) = http_tcp_headers(
        server.addr,
        "POST",
        "/v1/health",
        None,
        "Host: evil.example\r\n",
    )
    .expect("wrong method evil host");
    assert_eq!(status, 403, "guard must run before 501 fallback");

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
    // Read only through the header terminator so any immediately
    // flushed SSE frames (attach replay) stay queued on the stream
    // for the frame readers instead of being consumed here.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut raw = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
        assert!(Instant::now() < deadline, "timed out reading sse headers");
        match stream.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => raw.push(byte[0]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("read sse headers: {e}"),
        }
    }
    let headers = String::from_utf8_lossy(&raw).to_string();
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

// --- host theme ---

#[test]
fn host_theme_get_set_clear_and_validation_wire() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let theme_path = format!("/v1/workspaces/{ws_id}/theme");

    // Fresh workspace: no theme.
    let (status, body) = http(&server, "GET", &theme_path, None).expect("get theme");
    assert_eq!(status, 200, "fresh get theme: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"workspace_id": ws_id, "theme": null}),
        "fresh theme state: {body}"
    );

    // Set a theme; unknown keys are ignored, known palette/syntax echo.
    let first_body = r##"{"theme":{"base":"","palette":{"primary":"#ff0000"},"syntax":{"keyword":"Sash"},"unknown":1}}"##;
    let (status, body) = http(&server, "POST", &theme_path, Some(first_body)).expect("post theme");
    assert_eq!(status, 200, "post theme: {status} {body}");
    let state = json(&body);
    assert_eq!(state["workspace_id"], ws_id, "state: {body}");
    assert_eq!(state["theme"]["palette"]["primary"], "#ff0000", "{body}");
    assert_eq!(state["theme"]["syntax"]["keyword"], "Sash", "{body}");
    assert!(
        state["theme"].get("unknown").is_none(),
        "unknown keys are dropped: {body}"
    );
    let (status, get_body) = http(&server, "GET", &theme_path, None).expect("get theme");
    assert_eq!(status, 200, "get set theme: {get_body}");
    assert_eq!(json(&get_body), state, "GET echoes the set state");

    // Host informational keys round-trip.
    let named_body = r##"{"theme":{"name":"custom","source":"superjoy","palette":{"primary":"#00ff00"},"transparent":true}}"##;
    let (status, body) =
        http(&server, "POST", &theme_path, Some(named_body)).expect("post named theme");
    assert_eq!(status, 200, "post named theme: {status} {body}");
    let state = json(&body);
    assert_eq!(state["theme"]["name"], "custom", "{body}");
    assert_eq!(state["theme"]["source"], "superjoy", "{body}");
    assert_eq!(state["theme"]["transparent"], true, "{body}");

    // Alpha hex is rejected with Go's wrapped invalid-theme text.
    let (status, body) = http(
        &server,
        "POST",
        &theme_path,
        Some(r##"{"theme":{"palette":{"primary":"#ff0000ff"}}}"##),
    )
    .expect("post invalid color");
    assert_eq!(status, 400, "invalid color: {body}");
    let message = json(&body)["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        message.starts_with(
            r##"invalid host theme: invalid theme colors: palette.primary: invalid color "#ff0000ff""##
        ),
        "invalid color message: {message}"
    );

    // Unknown base theme is rejected after color validation.
    let (status, body) = http(
        &server,
        "POST",
        &theme_path,
        Some(r#"{"theme":{"base":"nope"}}"#),
    )
    .expect("post unknown base");
    assert_eq!(status, 400, "unknown base: {body}");
    let message = json(&body)["message"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    assert!(
        message.contains(r##"base theme: unknown theme "nope"; available themes:"##),
        "unknown base message: {message}"
    );

    // Missing theme key (including `{}`) is rejected rather than cleared.
    let (status, body) = http(&server, "POST", &theme_path, Some("{}")).expect("post empty object");
    assert_eq!(status, 400, "missing theme: {body}");
    assert_eq!(
        json(&body)["message"],
        r#"missing theme; send {"theme": null} to clear it"#,
        "missing theme message: {body}"
    );

    // Oversized body is rejected with 413.
    let oversized = format!(r#"{{"theme":{{"name":"{}"}}}}"#, "x".repeat(65_536));
    assert!(oversized.len() > 65_536, "oversized body length");
    let (status, body) =
        http(&server, "POST", &theme_path, Some(&oversized)).expect("post oversized theme");
    assert_eq!(status, 413, "oversized theme: {body}");
    assert_eq!(
        json(&body)["message"],
        "theme request is too large",
        "oversized message: {body}"
    );

    // Rejected requests did not store anything: the named theme remains.
    let (status, body) = http(&server, "GET", &theme_path, None).expect("get theme after errors");
    assert_eq!(status, 200, "get after errors: {body}");
    assert_eq!(json(&body)["theme"]["name"], "custom", "unchanged: {body}");

    // Explicit null clears it.
    let (status, body) =
        http(&server, "POST", &theme_path, Some(r#"{"theme":null}"#)).expect("clear theme");
    assert_eq!(status, 200, "clear theme: {body}");
    let cleared = json(&body);
    assert_eq!(cleared["workspace_id"], ws_id, "{body}");
    assert!(
        cleared.as_object().is_some_and(|o| o.contains_key("theme")) && cleared["theme"].is_null(),
        "cleared state has theme:null: {body}"
    );
    let (status, body) = http(&server, "GET", &theme_path, None).expect("get cleared theme");
    assert_eq!(status, 200);
    assert_eq!(
        json(&body),
        serde_json::json!({"workspace_id": ws_id, "theme": null}),
        "cleared state: {body}"
    );

    // Unknown workspace is 404 on both methods.
    let (status, body) =
        http(&server, "GET", "/v1/workspaces/nope/theme", None).expect("get unknown ws theme");
    assert_eq!(status, 404, "unknown ws get: {body}");
    assert_eq!(json(&body)["message"], "workspace not found", "{body}");
    let (status, body) = http(
        &server,
        "POST",
        "/v1/workspaces/nope/theme",
        Some(r##"{"theme":{"palette":{"primary":"#ff0000"}}}"##),
    )
    .expect("post unknown ws theme");
    assert_eq!(status, 404, "unknown ws post: {body}");
    assert_eq!(json(&body)["message"], "workspace not found", "{body}");

    server.shutdown_and_wait();
}

#[test]
fn host_theme_events_and_attach_replay_wire() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let theme_path = format!("/v1/workspaces/{ws_id}/theme");

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );

    // A set broadcasts one updated event carrying the state.
    let first = r##"{"theme":{"name":"first","palette":{"primary":"#ff0000"}}}"##;
    let (status, body) = http(&server, "POST", &theme_path, Some(first)).expect("set theme");
    assert_eq!(status, 200, "set theme: {status} {body}");
    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |frames| {
        frames.iter().any(|f| f["type"] == "host_theme")
    });
    let ev = frames
        .iter()
        .find(|f| f["type"] == "host_theme")
        .expect("host_theme event");
    assert_eq!(ev["payload"]["type"], "updated", "event: {ev}");
    assert_eq!(
        ev["payload"]["payload"]["workspace_id"], ws_id,
        "event state: {ev}"
    );
    assert_eq!(
        ev["payload"]["payload"]["theme"]["name"], "first",
        "event theme: {ev}"
    );

    // Setting an equal theme is a no-op and publishes nothing.
    let (status, body) = http(&server, "POST", &theme_path, Some(first)).expect("repeat theme");
    assert_eq!(status, 200, "repeat set: {status} {body}");
    let quiet = read_frames_for(&mut sse, Duration::from_millis(300));
    assert!(
        quiet.iter().all(|f| f["type"] != "host_theme"),
        "equal set must not publish: {quiet:?}"
    );

    // A changed theme publishes updated again.
    let second = r##"{"theme":{"name":"second","syntax":{"keyword":"#00a4ff"}}}"##;
    let (status, body) = http(&server, "POST", &theme_path, Some(second)).expect("set second");
    assert_eq!(status, 200, "set second: {status} {body}");
    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |frames| {
        frames.iter().any(|f| {
            f["type"] == "host_theme" && f["payload"]["payload"]["theme"]["name"] == "second"
        })
    });
    assert!(
        frames.iter().any(|f| f["payload"]["type"] == "updated"),
        "second theme updated: {frames:?}"
    );

    // Clearing publishes a deleted event with a null theme.
    let (status, body) =
        http(&server, "POST", &theme_path, Some(r#"{"theme":null}"#)).expect("clear theme");
    assert_eq!(status, 200, "clear: {status} {body}");
    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |frames| {
        frames
            .iter()
            .any(|f| f["type"] == "host_theme" && f["payload"]["type"] == "deleted")
    });
    let ev = frames
        .iter()
        .find(|f| f["type"] == "host_theme" && f["payload"]["type"] == "deleted")
        .expect("deleted host_theme event");
    assert_eq!(ev["payload"]["payload"]["workspace_id"], ws_id, "{ev}");
    assert!(ev["payload"]["payload"]["theme"].is_null(), "{ev}");

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));

    // A late attach after the clear receives no replay.
    let (mut late, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID_2}"),
    );
    let quiet = read_frames_for(&mut late, Duration::from_millis(300));
    assert!(
        quiet.iter().all(|f| f["type"] != "host_theme"),
        "cleared theme must not replay: {quiet:?}"
    );

    // Setting a theme before attach is replayed first to the next client.
    let early = r##"{"theme":{"name":"early","syntax":{"keyword":"#00a4ff"}}}"##;
    let (status, body) = http(&server, "POST", &theme_path, Some(early)).expect("set early theme");
    assert_eq!(status, 200, "set early: {status} {body}");
    let third_client = "550e8400-e29b-41d4-a716-446655440002";
    let (mut replay, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={third_client}"),
    );
    let frames = read_frames_until(&mut replay, Duration::from_secs(5), |frames| {
        frames.iter().any(|f| f["type"] == "host_theme")
    });
    assert_eq!(
        frames[0]["type"], "host_theme",
        "replay must be the first frame: {frames:?}"
    );
    assert_eq!(frames[0]["payload"]["type"], "updated", "{frames:?}");
    assert_eq!(
        frames[0]["payload"]["payload"]["theme"]["name"], "early",
        "replay theme: {frames:?}"
    );
    assert_eq!(frames[0]["payload"]["payload"]["workspace_id"], ws_id);

    let (status, _) = http(
        &server,
        "DELETE",
        &format!("/v1/workspaces/{ws_id}?client_id={third_client}"),
        None,
    )
    .expect("release third client");
    assert_eq!(status, 200, "release third client");
    drop(replay);
    drop(late);
    std::thread::sleep(Duration::from_millis(50));
    server.shutdown_and_wait();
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

    // Unknown routes over unix still 501.
    let (status, body) = http_on_headers(
        &server.sock,
        "GET",
        "/v1/nope",
        None,
        "Host: evil.example\r\n",
    )
    .expect("unix unknown route");
    assert_eq!(status, 501, "unix unknown route must answer 501");
    assert_eq!(
        json(&body).get("message").and_then(|m| m.as_str()),
        Some("not implemented in rust supervisor"),
        "401 body must carry supervisor message: {body}"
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
    let mut server = Server::spawn_stub(
        r#"[{"error":{"status":429,"message":"rate limited","headers":{"retry-after-ms":"1"}}}]"#,
        0,
    );
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({"options": {"retry_max_attempts": 2}}),
    );
    let path = server.data_dir.display().to_string();
    let body = format!(r#"{{"path":{path:?},"client_id":{CLIENT_ID:?}}}"#);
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
    let mut server = Server::spawn_stub(r#"["ok",{"finish":"end_turn"}]"#, 0);
    write_workspace_config_fixture(
        &server,
        &serde_json::json!({"models": {"large": {"provider": "mock", "model": "gpt-large"}, "small": {"provider": "mock", "model": "gpt-small"}}}),
    );
    let path = server.data_dir.display().to_string();
    let body = format!(r#"{{"path":{path:?},"client_id":{CLIENT_ID:?}}}"#);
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

    // Temp skill fixture: <workspace>/.agents/skills/demo-skill/SKILL.md.
    let skill_dir = server
        .data_dir
        .join(".agents")
        .join("skills")
        .join("demo-skill");
    std::fs::create_dir_all(&skill_dir).expect("skill dir fixture");
    let skill_file = skill_dir.join("SKILL.md");
    std::fs::write(
        &skill_file,
        "---\nname: demo-skill\ndescription: Demo skill for tests\n---\nDo the demo thing carefully.\n",
    )
    .expect("skill fixture");
    let ws_path = server.data_dir.display().to_string();
    let body = format!(
        r#"{{"path":{ws_path:?},"client_id":"{CLIENT_ID}","agents":{{"coder":{{"id":"coder","model":"large"}}}}}}"#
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
/// within bound, and the socket file is cleaned up. SIGHUP forces a
/// config reload but keeps the server serving (Go `ReloadConfig`).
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

    // SIGHUP forces a config reload (no watcher here, so it is a
    // no-op): the server keeps serving.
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
    let mut server = Server::spawn();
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
    write_workspace_config_fixture(&server, &config);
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
    let mut server = Server::spawn();
    write_workspace_config_fixture(&server, &mcp_mock_only_config());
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

// --- session directory ---

#[test]
fn session_directory_move_records_hidden_message_and_publishes_events() {
    let mut server = Server::spawn();
    let path = server.data_dir.display().to_string();
    let (status, ws) = create_workspace(&server, &path, CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let base = std::fs::canonicalize(&server.data_dir)
        .expect("canonical workspace base")
        .display()
        .to_string();

    let sid = create_session(&server, &ws_id);
    let session_path = format!("/v1/workspaces/{ws_id}/sessions/{sid}");
    let dir_path = format!("{session_path}/directory");
    let (status, body) = http(&server, "GET", &session_path, None).expect("get session");
    assert_eq!(status, 200, "get session: {body}");
    assert_eq!(
        json(&body)["directory"],
        base,
        "new session defaults to the workspace base: {body}"
    );

    let other = wire_temp_dir("sessdir-other");
    let other_str = other.display().to_string();

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/current-session?client_id={CLIENT_ID}"),
        Some(&format!(r#"{{"session_id":{sid:?}}}"#)),
    )
    .expect("report current session");
    assert_eq!(status, 200, "report current session: {body}");

    let (status, body) = http(
        &server,
        "POST",
        &dir_path,
        Some(&format!(r#"{{"directory":{other_str:?}}}"#)),
    )
    .expect("move session");
    assert_eq!(status, 200, "move session: {status} {body}");
    let moved = json(&body);
    assert_eq!(moved["directory"], other_str, "moved directory: {body}");
    assert_eq!(moved["is_busy"], false, "move is not busy: {body}");
    assert_eq!(
        moved["attached_clients"], 1,
        "attached SSE client counted: {body}"
    );

    // The move is persisted and visible on a fresh read.
    let (status, body) = http(&server, "GET", &session_path, None).expect("get moved session");
    assert_eq!(status, 200, "get moved session: {body}");
    assert_eq!(json(&body)["directory"], other_str, "{body}");

    // A hidden user message records the switch for the model.
    let expected = format!(
        "<system_reminder>The session working directory changed to {other_str}. File and shell tools now operate there; use paths relative to this directory.</system_reminder>"
    );
    let messages_path = format!("{session_path}/messages");
    let (status, body) = http(&server, "GET", &messages_path, None).expect("get messages");
    assert_eq!(status, 200, "get messages: {body}");
    let messages = json(&body);
    assert_eq!(
        messages.as_array().map(Vec::len),
        Some(1),
        "one hidden switch message: {body}"
    );
    assert_eq!(messages[0]["role"], "user", "{body}");
    assert_eq!(messages[0]["parts"][0]["type"], "text", "{body}");
    assert_eq!(messages[0]["parts"][0]["data"]["text"], expected, "{body}");
    assert_eq!(
        messages[0]["parts"][0]["data"]["hidden"], true,
        "switch message is hidden: {body}"
    );
    assert_eq!(messages[0]["parts"][1]["type"], "finish", "{body}");
    assert_eq!(messages[0]["parts"][1]["data"]["reason"], "stop", "{body}");

    // The attached client sees the session update and message create.
    let frames = read_frames_until(&mut sse, Duration::from_secs(5), |frames| {
        frames.iter().any(|f| {
            f["type"] == "session"
                && f["payload"]["type"] == "updated"
                && f["payload"]["payload"]["directory"] == other_str
        }) && frames
            .iter()
            .any(|f| f["type"] == "message" && f["payload"]["type"] == "created")
    });
    let session_ev = frames
        .iter()
        .find(|f| f["type"] == "session" && f["payload"]["type"] == "updated")
        .expect("session updated event");
    assert_eq!(session_ev["payload"]["payload"]["id"], sid, "{session_ev}");
    let message_ev = frames
        .iter()
        .find(|f| f["type"] == "message" && f["payload"]["type"] == "created")
        .expect("message created event");
    assert_eq!(
        message_ev["payload"]["payload"]["role"], "user",
        "{message_ev}"
    );
    assert_eq!(
        message_ev["payload"]["payload"]["parts"][0]["data"]["text"], expected,
        "{message_ev}"
    );
    assert_eq!(
        message_ev["payload"]["payload"]["parts"][0]["data"]["hidden"], true,
        "{message_ev}"
    );

    // An empty directory resets the session to the workspace base.
    let (status, body) = http(&server, "POST", &dir_path, Some(r#"{"directory":""}"#))
        .expect("reset session directory");
    assert_eq!(status, 200, "reset session directory: {status} {body}");
    assert_eq!(json(&body)["directory"], base, "reset directory: {body}");
    let (status, body) = http(&server, "GET", &messages_path, None).expect("get reset messages");
    assert_eq!(status, 200, "get reset messages: {body}");
    let messages = json(&body);
    assert_eq!(
        messages.as_array().map(Vec::len),
        Some(2),
        "reset records a second switch message: {body}"
    );
    let reset_expected = format!(
        "<system_reminder>The session working directory changed to {base}. File and shell tools now operate there; use paths relative to this directory.</system_reminder>"
    );
    assert_eq!(
        messages[1]["parts"][0]["data"]["text"], reset_expected,
        "{body}"
    );

    // Repeating the same directory is a no-op: no new message.
    let (status, body) = http(&server, "POST", &dir_path, Some(r#"{"directory":""}"#))
        .expect("repeat session directory");
    assert_eq!(status, 200, "repeat same directory: {status} {body}");
    assert_eq!(json(&body)["directory"], base, "{body}");
    assert_eq!(
        json(&body)["message_count"],
        2,
        "same directory records no message: {body}"
    );

    // Error parity: unknown session, unknown workspace, malformed body.
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{ws_id}/sessions/nope/directory"),
        Some(&format!(r#"{{"directory":{other_str:?}}}"#)),
    )
    .expect("unknown session move");
    assert_eq!(status, 500, "unknown session must be 500: {body}");
    assert_eq!(
        json(&body)["message"],
        "sql: no rows in result set",
        "unknown session error: {body}"
    );
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/nope/sessions/{sid}/directory"),
        Some(&format!(r#"{{"directory":{other_str:?}}}"#)),
    )
    .expect("unknown workspace move");
    assert_eq!(status, 404, "unknown workspace must be 404: {body}");
    let (status, body) =
        http(&server, "POST", &dir_path, Some("{")).expect("malformed directory move");
    assert_eq!(status, 400, "malformed body must be 400: {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to decode request",
        "malformed body error: {body}"
    );

    drop(sse);
    std::thread::sleep(Duration::from_millis(50));
    let _ = std::fs::remove_dir_all(&other);
    server.shutdown_and_wait();
}

// --- git branch ---

fn wire_temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("crush-sup-e2e-{tag}-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create wire temp dir");
    dir
}

fn run_wire_git(dir: &std::path::Path, args: &[&str]) {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn init_wire_git_repo(dir: &std::path::Path) {
    run_wire_git(dir, &["init", "-q"]);
    run_wire_git(dir, &["symbolic-ref", "HEAD", "refs/heads/main"]);
    std::fs::write(dir.join("tracked.txt"), "hello\n").expect("write tracked file");
    run_wire_git(dir, &["add", "tracked.txt"]);
    run_wire_git(
        dir,
        &[
            "-c",
            "user.email=a@b",
            "-c",
            "user.name=a",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "-m",
            "init",
        ],
    );
}

#[test]
fn git_branch_endpoint_wire() {
    let repo = wire_temp_dir("git-branch-repo");
    init_wire_git_repo(&repo);
    let sub = repo.join("sub");
    std::fs::create_dir_all(&sub).expect("create repo subdir");
    let plain = wire_temp_dir("git-branch-plain");

    let mut server = Server::spawn();
    let (status, ws) = create_workspace(&server, &repo.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create repo workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let path = format!("/v1/workspaces/{ws_id}/git/branch");

    let (status, body) = http(&server, "GET", &path, None).expect("get git branch");
    assert_eq!(status, 200, "get git branch: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"branch": "main"}),
        "branch body: {body}"
    );

    let sub_url = format!("{path}?dir={}", sub.display());
    let (status, body) = http(&server, "GET", &sub_url, None).expect("get git branch subdir");
    assert_eq!(status, 200, "get git branch subdir: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"branch": "main"}),
        "subdir branch body: {body}"
    );

    let (status, plain_ws) = create_workspace(&server, &plain.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create plain workspace: {plain_ws}");
    let plain_id = plain_ws["id"].as_str().expect("plain ws id");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{plain_id}/git/branch"),
        None,
    )
    .expect("get plain branch");
    assert_eq!(status, 200, "get plain branch: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"branch": ""}),
        "plain branch body: {body}"
    );

    let (status, body) = http(
        &server,
        "GET",
        "/v1/workspaces/missing-workspace-id/git/branch",
        None,
    )
    .expect("get unknown branch");
    assert_eq!(status, 404, "unknown workspace must be 404: {body}");

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&plain);
}

// --- worktrees ---

#[test]
fn worktrees_endpoints_wire() {
    let repo = wire_temp_dir("worktrees-repo");
    init_wire_git_repo(&repo);
    let plain = wire_temp_dir("worktrees-plain");

    let mut server = Server::spawn();
    let (status, ws) = create_workspace(&server, &repo.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create repo workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let base = format!("/v1/workspaces/{ws_id}/worktrees");

    let (status, body) = http(&server, "GET", &base, None).expect("list worktrees");
    assert_eq!(status, 200, "list worktrees: {body}");
    let list = json(&body);
    let entries = list.as_array().expect("worktree array");
    assert_eq!(entries.len(), 1, "initial worktrees: {body}");
    let main_entry = &entries[0];
    assert_eq!(
        main_entry["main"],
        serde_json::Value::Bool(true),
        "main worktree: {body}"
    );
    assert_eq!(main_entry["branch"], "main", "main branch: {body}");
    assert!(
        main_entry["head"]
            .as_str()
            .is_some_and(|head| !head.is_empty()),
        "main head: {body}"
    );
    let main_path = main_entry["path"].as_str().expect("main path");
    assert_eq!(
        std::fs::canonicalize(main_path).expect("canonicalize main path"),
        std::fs::canonicalize(&repo).expect("canonicalize repo"),
    );

    let main_path = std::path::Path::new(main_path);
    let worktrees_root = main_path.parent().expect("repo parent").join(format!(
        "{}-worktrees",
        main_path.file_name().expect("repo name").to_string_lossy()
    ));
    let expected_dir = worktrees_root.join("feat-x");
    let expected = expected_dir.to_string_lossy().into_owned();

    let (status, body) =
        http(&server, "POST", &base, Some(r#"{"name":"feat-x"}"#)).expect("create worktree");
    assert_eq!(status, 200, "create worktree: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"directory": expected}),
        "create body: {body}"
    );
    assert!(expected_dir.exists(), "worktree directory created");

    let (status, body) = http(&server, "GET", &base, None).expect("list worktrees after create");
    assert_eq!(status, 200, "list after create: {body}");
    let list = json(&body);
    let entries = list.as_array().expect("worktree array");
    assert_eq!(entries.len(), 2, "worktrees after create: {body}");
    let created = entries
        .iter()
        .find(|entry| entry["path"].as_str() == Some(expected.as_str()))
        .unwrap_or_else(|| panic!("created worktree listed: {body}"));
    assert_eq!(created["branch"], "feat-x", "created branch: {body}");
    assert!(
        !created["main"].as_bool().unwrap_or(false),
        "created worktree is not main: {body}"
    );

    let (status, body) =
        http(&server, "POST", &base, Some(r#"{"name":"feat-x"}"#)).expect("duplicate worktree");
    assert_eq!(status, 500, "duplicate worktree: {body}");
    assert!(
        json(&body)["message"]
            .as_str()
            .is_some_and(|message| message.contains("already has a worktree")),
        "duplicate message: {body}"
    );

    let (status, body) = http(&server, "POST", &base, Some(r#"{"name":"bad name"}"#))
        .expect("invalid worktree name");
    assert_eq!(status, 500, "invalid branch name: {body}");
    assert_eq!(
        json(&body)["message"],
        "invalid branch name",
        "invalid branch body: {body}"
    );

    let (status, body) = http(&server, "POST", &base, Some("{")).expect("malformed create");
    assert_eq!(status, 400, "malformed create: {body}");
    assert_eq!(
        json(&body)["message"],
        "failed to decode request",
        "malformed create body: {body}"
    );

    let (status, body) = http(&server, "DELETE", &base, None).expect("delete without path");
    assert_eq!(status, 400, "delete without path: {body}");
    assert_eq!(
        json(&body)["message"],
        "missing worktree path",
        "missing path body: {body}"
    );

    std::fs::write(expected_dir.join("dirty.txt"), "dirty\n").expect("make worktree dirty");
    let delete_url = format!("{base}?path={expected}");
    let (status, body) = http(&server, "DELETE", &delete_url, None).expect("dirty delete");
    assert_eq!(status, 500, "dirty delete without force: {body}");
    let (status, body) = http(&server, "GET", &base, None).expect("list after failed delete");
    assert_eq!(status, 200, "list after failed delete: {body}");
    assert!(
        json(&body)
            .as_array()
            .is_some_and(|entries| entries.len() == 2),
        "failed delete keeps worktree: {body}"
    );

    let force_url = format!("{base}?path={expected}&force=true");
    let (status, body) = http(&server, "DELETE", &force_url, None).expect("forced delete");
    assert_eq!(status, 200, "forced delete: {body}");
    assert_eq!(body, "", "forced delete body empty: {body:?}");
    assert!(!expected_dir.exists(), "forced delete removed directory");
    let (status, body) = http(&server, "GET", &base, None).expect("list after delete");
    assert_eq!(status, 200, "list after delete: {body}");
    let list = json(&body);
    let entries = list.as_array().expect("worktree array");
    assert_eq!(entries.len(), 1, "worktrees after delete: {body}");
    assert_eq!(
        entries[0]["path"].as_str(),
        main_path.to_str(),
        "only main remains: {body}"
    );

    let (status, plain_ws) = create_workspace(&server, &plain.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create plain workspace: {plain_ws}");
    let plain_id = plain_ws["id"].as_str().expect("plain ws id");
    let plain_base = format!("/v1/workspaces/{plain_id}/worktrees");
    let (status, body) = http(&server, "GET", &plain_base, None).expect("plain list");
    assert_eq!(status, 500, "non-git list: {body}");
    assert!(
        json(&body)["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("not a git repository:")),
        "non-git list message: {body}"
    );
    let (status, body) =
        http(&server, "POST", &plain_base, Some(r#"{"name":"x"}"#)).expect("plain create");
    assert_eq!(status, 500, "non-git create: {body}");
    assert!(
        json(&body)["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("not a git repository:")),
        "non-git create message: {body}"
    );

    let (status, body) = http(
        &server,
        "GET",
        "/v1/workspaces/missing-workspace-id/worktrees",
        None,
    )
    .expect("unknown get");
    assert_eq!(status, 404, "unknown get: {body}");
    let (status, body) = http(
        &server,
        "POST",
        "/v1/workspaces/missing-workspace-id/worktrees",
        Some(r#"{"name":"x"}"#),
    )
    .expect("unknown post");
    assert_eq!(status, 404, "unknown post: {body}");
    let (status, body) = http(
        &server,
        "DELETE",
        "/v1/workspaces/missing-workspace-id/worktrees?path=/tmp/x",
        None,
    )
    .expect("unknown delete");
    assert_eq!(status, 404, "unknown delete: {body}");

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&worktrees_root);
    let _ = std::fs::remove_dir_all(&repo);
    let _ = std::fs::remove_dir_all(&plain);
}

// --- project init ---

#[test]
fn project_init_endpoints_wire() {
    let visible = wire_temp_dir("project-init-visible");
    std::fs::write(visible.join("main.go"), "package main\n").expect("write main.go");
    let only_ctx = wire_temp_dir("project-init-ctx");
    std::fs::write(only_ctx.join("AGENTS.md"), "# context\n").expect("write AGENTS.md");
    let empty = wire_temp_dir("project-init-empty");

    let mut server = Server::spawn();
    let (status, ws) = create_workspace(&server, &visible.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create visible workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let data_dir = ws["data_dir"].as_str().expect("ws data dir").to_string();
    let needs_url = format!("/v1/workspaces/{ws_id}/project/needs-init");
    let init_url = format!("/v1/workspaces/{ws_id}/project/init");
    let prompt_url = format!("/v1/workspaces/{ws_id}/project/init-prompt");

    let (status, body) = http(&server, "GET", &needs_url, None).expect("needs-init before");
    assert_eq!(status, 200, "needs-init before: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": true}),
        "visible project needs init: {body}"
    );

    let (mut sse, _headers) = sse_connect(
        &server,
        &format!("/v1/workspaces/{ws_id}/events?client_id={CLIENT_ID}"),
    );
    let (status, body) = http(&server, "POST", &init_url, None).expect("post init");
    assert_eq!(status, 200, "post init: {body}");
    assert!(body.is_empty(), "post init answers empty 200: {body:?}");
    let marker = std::path::Path::new(&data_dir).join("init");
    assert!(
        marker.exists(),
        "init marker created at {} (data_dir {data_dir})",
        marker.display()
    );
    let frame = read_until(&mut sse, "config_changed", Duration::from_secs(5));
    assert!(
        frame.contains("data: {\"type\":\"config_changed\""),
        "init publishes config_changed: {frame:?}"
    );
    assert!(
        frame.contains(&format!("\"workspace_id\":\"{ws_id}\"")),
        "config_changed payload carries workspace_id: {frame:?}"
    );
    drop(sse);

    let (status, body) = http(&server, "GET", &needs_url, None).expect("needs-init after");
    assert_eq!(status, 200, "needs-init after: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": false}),
        "marker skips init: {body}"
    );

    let (status, body) = http(&server, "GET", &prompt_url, None).expect("init prompt");
    assert_eq!(status, 200, "init prompt: {body}");
    let prompt = json(&body)["prompt"]
        .as_str()
        .unwrap_or_else(|| panic!("prompt string: {body}"))
        .to_string();
    assert!(
        prompt.contains("AGENTS.md"),
        "prompt names AGENTS.md: {body}"
    );
    assert!(
        prompt.contains(
            "Analyze this codebase and create/update **AGENTS.md** to help future agents work effectively in this repository."
        ),
        "prompt carries the opening sentence: {body}"
    );

    let (status, ctx_ws) = create_workspace(&server, &only_ctx.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create context workspace: {ctx_ws}");
    let ctx_id = ctx_ws["id"].as_str().expect("ctx ws id");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ctx_id}/project/needs-init"),
        None,
    )
    .expect("ctx needs-init");
    assert_eq!(status, 200, "ctx needs-init: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": false}),
        "context file skips init: {body}"
    );

    let (status, empty_ws) = create_workspace(&server, &empty.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create empty workspace: {empty_ws}");
    let empty_id = empty_ws["id"].as_str().expect("empty ws id");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{empty_id}/project/needs-init"),
        None,
    )
    .expect("empty needs-init");
    assert_eq!(status, 200, "empty needs-init: {body}");
    assert_eq!(
        json(&body),
        serde_json::json!({"needs_init": false}),
        "empty workspace skips init: {body}"
    );

    for (method, path, body) in [
        (
            "GET",
            "/v1/workspaces/missing-workspace-id/project/needs-init",
            None,
        ),
        (
            "POST",
            "/v1/workspaces/missing-workspace-id/project/init",
            None,
        ),
        (
            "GET",
            "/v1/workspaces/missing-workspace-id/project/init-prompt",
            None,
        ),
    ] {
        let (status, resp) = http(&server, method, path, body).expect("unknown workspace");
        assert_eq!(status, 404, "{method} {path}: {resp}");
    }

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&visible);
    let _ = std::fs::remove_dir_all(&only_ctx);
    let _ = std::fs::remove_dir_all(&empty);
}

// --- skills ---

#[test]
fn skills_endpoints_wire() {
    use base64::Engine as _;

    let fresh = wire_temp_dir("skills-fresh");
    let project = wire_temp_dir("skills-project");
    let project_skill_file = project
        .join(".agents")
        .join("skills")
        .join("my-skill")
        .join("SKILL.md");
    std::fs::create_dir_all(project_skill_file.parent().unwrap()).expect("project skill dir");
    let project_skill_text = "---\nname: my-skill\ndescription: Project skill for tests.\nuser-invocable: true\n---\nProject body.\n";
    std::fs::write(&project_skill_file, project_skill_text).expect("project skill");
    let bad_skill_file = project
        .join(".agents")
        .join("skills")
        .join("bad-skill")
        .join("SKILL.md");
    std::fs::create_dir_all(bad_skill_file.parent().unwrap()).expect("bad skill dir");
    std::fs::write(&bad_skill_file, "---\nname: bad-skill\n---\nBad body.\n").expect("bad skill");

    let collision = wire_temp_dir("skills-collision");
    let collision_file = collision
        .join(".agents")
        .join("skills")
        .join("crush-config")
        .join("SKILL.md");
    std::fs::create_dir_all(collision_file.parent().unwrap()).expect("collision skill dir");
    std::fs::write(
        &collision_file,
        "---\nname: crush-config\ndescription: Project override.\n---\nOverride body.\n",
    )
    .expect("collision skill");

    let user_work = wire_temp_dir("skills-user-work");
    let user_root = wire_temp_dir("skills-user-root");
    let user_skill_file = user_root.join("extra-skill").join("SKILL.md");
    std::fs::create_dir_all(user_skill_file.parent().unwrap()).expect("user skill dir");
    let user_skill_text =
        "---\nname: extra-skill\ndescription: User skill for tests.\n---\nUser body.\n";
    std::fs::write(&user_skill_file, user_skill_text).expect("user skill");
    std::fs::write(
        user_work.join("crush.json"),
        serde_json::json!({"options": {"skills_paths": [user_root.to_string_lossy()]}}).to_string(),
    )
    .expect("user workspace config");

    let mut server = Server::spawn();

    let read_skill = |server: &Server, ws_id: &str, skill_id: &str| -> (u16, serde_json::Value) {
        let body = serde_json::json!({"skill_id": skill_id}).to_string();
        let (status, body) = http(
            server,
            "POST",
            &format!("/v1/workspaces/{ws_id}/skills/read"),
            Some(&body),
        )
        .expect("read skill");
        (status, json(&body))
    };

    // Fresh workspace: exactly the three builtins, in order.
    let (status, fresh_ws) = create_workspace(&server, &fresh.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create fresh workspace: {fresh_ws}");
    let fresh_id = fresh_ws["id"].as_str().expect("fresh id").to_string();
    let fresh_skills = fresh_ws["skills"].as_array().expect("create skills states");
    assert_eq!(fresh_skills.len(), 3, "create states: {fresh_ws}");
    for (name, entry) in fresh_skills
        .iter()
        .zip(["crush-config", "crush-hooks", "jq"])
    {
        assert_eq!(name["name"], entry, "create state name/order: {fresh_ws}");
        assert_eq!(name["state"], 0, "create state normal: {fresh_ws}");
        assert_eq!(
            name["path"],
            format!("crush://skills/{entry}/SKILL.md"),
            "create state path: {fresh_ws}"
        );
    }

    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{fresh_id}/skills"),
        None,
    )
    .expect("list fresh skills");
    assert_eq!(status, 200, "list fresh skills: {body}");
    let fresh_list = json(&body);
    let fresh_entries = fresh_list.as_array().expect("fresh skills array");
    assert_eq!(fresh_entries.len(), 3, "fresh list: {body}");
    for (entry, name) in fresh_entries
        .iter()
        .zip(["crush-config", "crush-hooks", "jq"])
    {
        assert_eq!(
            entry["id"],
            format!("crush://skills/{name}/SKILL.md"),
            "{body}"
        );
        assert_eq!(entry["name"], name, "{body}");
        assert_eq!(entry["label"], format!("system:{name}"), "{body}");
        assert_eq!(entry["source"], "system", "{body}");
        assert_eq!(entry["user_invocable"], false, "{body}");
        assert!(
            entry["description"].as_str().is_some_and(|d| !d.is_empty()),
            "{body}"
        );
    }

    // Read a builtin: base64 decodes to the embedded file bytes.
    let (status, read_builtin) =
        read_skill(&server, &fresh_id, "crush://skills/crush-config/SKILL.md");
    assert_eq!(status, 200, "read builtin: {read_builtin}");
    let encoded = read_builtin["content"].as_str().expect("base64 content");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .expect("base64 decode");
    let expected_builtin = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src")
            .join("builtin_skills")
            .join("crush-config")
            .join("SKILL.md"),
    )
    .expect("builtin fixture");
    assert_eq!(decoded, expected_builtin, "builtin bytes");
    assert_eq!(read_builtin["result"]["name"], "crush-config");
    assert_eq!(read_builtin["result"]["source"], "system");
    assert_eq!(read_builtin["result"]["builtin"], true);

    // Read errors: unknown ID is 500, malformed body 400, unknown
    // workspace 404.
    let (status, body) = read_skill(&server, &fresh_id, "nope");
    assert_eq!(status, 500, "unknown skill: {body}");
    assert_eq!(body["message"], "skill not found: nope", "{body}");
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{fresh_id}/skills/read"),
        Some("{"),
    )
    .expect("malformed read");
    assert_eq!(status, 400, "malformed read: {body}");
    assert_eq!(json(&body)["message"], "failed to decode request");
    let (status, body) = http(
        &server,
        "POST",
        &format!("/v1/workspaces/{fresh_id}/skills/read"),
        Some(r#"{"skill_id":1}"#),
    )
    .expect("typed read");
    assert_eq!(status, 400, "typed read: {body}");
    let (status, body) = http(
        &server,
        "GET",
        "/v1/workspaces/missing-workspace-id/skills",
        None,
    )
    .expect("unknown workspace skills");
    assert_eq!(status, 404, "unknown workspace skills: {body}");
    let (status, body) = read_skill(&server, "missing-workspace-id", "nope");
    assert_eq!(status, 404, "unknown workspace read: {body}");

    // Project skills: listed, read from disk; invalid skill state appears
    // on create but is not listed.
    let (status, project_ws) = create_workspace(&server, &project.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create project workspace: {project_ws}");
    let project_id = project_ws["id"].as_str().expect("project id").to_string();
    let project_states = project_ws["skills"].as_array().expect("project states");
    let bad_state = project_states
        .iter()
        .find(|state| {
            state["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("bad-skill/SKILL.md"))
        })
        .unwrap_or_else(|| panic!("bad skill state missing: {project_ws}"));
    assert_eq!(bad_state["name"], "bad-skill", "{bad_state}");
    assert_eq!(bad_state["state"], 1, "{bad_state}");
    assert!(
        bad_state["error"]
            .as_str()
            .is_some_and(|e| e.contains("description is required")),
        "{bad_state}"
    );
    assert!(
        project_states
            .iter()
            .any(|state| state["name"] == "my-skill" && state["state"] == 0),
        "{project_ws}"
    );

    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{project_id}/skills"),
        None,
    )
    .expect("list project skills");
    assert_eq!(status, 200, "list project skills: {body}");
    let project_list = json(&body);
    let project_entries = project_list.as_array().expect("project entries");
    assert_eq!(project_entries.len(), 4, "project list: {body}");
    assert!(
        !project_entries.iter().any(|e| e["name"] == "bad-skill"),
        "invalid skill must not be listed: {body}"
    );
    let my_skill = project_entries
        .iter()
        .find(|e| e["name"] == "my-skill")
        .unwrap_or_else(|| panic!("my-skill missing: {body}"));
    let my_skill_id = my_skill["id"].as_str().expect("my-skill id");
    assert!(
        std::path::Path::new(my_skill_id).is_absolute(),
        "project skill id absolute: {my_skill_id}"
    );
    assert!(
        my_skill_id.ends_with(".agents/skills/my-skill/SKILL.md"),
        "project skill id path: {my_skill_id}"
    );
    assert_eq!(my_skill["label"], "project:my-skill", "{my_skill}");
    assert_eq!(my_skill["source"], "project", "{my_skill}");
    assert_eq!(my_skill["user_invocable"], true, "{my_skill}");

    let (status, read_project) = read_skill(&server, &project_id, my_skill_id);
    assert_eq!(status, 200, "read project skill: {read_project}");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(read_project["content"].as_str().expect("project content"))
        .expect("project base64");
    assert_eq!(decoded, project_skill_text.as_bytes(), "project bytes");
    assert_eq!(read_project["result"]["name"], "my-skill");
    assert_eq!(
        read_project["result"]["description"],
        "Project skill for tests."
    );
    assert_eq!(read_project["result"]["source"], "project");
    assert_eq!(read_project["result"]["builtin"], false);

    // Project skill named crush-config overrides the builtin (single entry).
    let (status, collision_ws) =
        create_workspace(&server, &collision.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create collision workspace: {collision_ws}");
    let collision_id = collision_ws["id"].as_str().expect("collision id");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{collision_id}/skills"),
        None,
    )
    .expect("list collision skills");
    assert_eq!(status, 200, "list collision skills: {body}");
    let collision_entries = json(&body);
    let collision_list = collision_entries.as_array().expect("collision entries");
    assert_eq!(collision_list.len(), 3, "collision dedup: {body}");
    let config_entries: Vec<&serde_json::Value> = collision_list
        .iter()
        .filter(|e| e["name"] == "crush-config")
        .collect();
    assert_eq!(config_entries.len(), 1, "single crush-config: {body}");
    assert_eq!(config_entries[0]["source"], "project", "{body}");
    assert_eq!(config_entries[0]["label"], "project:crush-config", "{body}");
    assert_eq!(
        config_entries[0]["id"].as_str().expect("override id"),
        collision_file
            .parent()
            .unwrap()
            .join("SKILL.md")
            .to_string_lossy()
            .as_ref(),
        "override id: {body}"
    );

    // User-configured skill path: labelled user:<dir>.
    let (status, user_ws) = create_workspace(&server, &user_work.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create user workspace: {user_ws}");
    let user_ws_id = user_ws["id"].as_str().expect("user ws id");
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{user_ws_id}/skills"),
        None,
    )
    .expect("list user skills");
    assert_eq!(status, 200, "list user skills: {body}");
    let user_body = json(&body);
    let user_entries = user_body.as_array().expect("user entries");
    let extra = user_entries
        .iter()
        .find(|e| e["name"] == "extra-skill")
        .unwrap_or_else(|| panic!("extra-skill missing: {body}"));
    assert_eq!(extra["label"], "user:extra-skill", "{extra}");
    assert_eq!(extra["source"], "user", "{extra}");
    let extra_id = extra["id"].as_str().expect("extra id").to_string();
    assert_eq!(
        extra_id,
        user_skill_file.to_string_lossy(),
        "user skill id: {extra}"
    );
    let (status, read_user) = read_skill(&server, user_ws_id, &extra_id);
    assert_eq!(status, 200, "read user skill: {read_user}");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(read_user["content"].as_str().expect("user content"))
        .expect("user base64");
    assert_eq!(decoded, user_skill_text.as_bytes(), "user bytes");
    assert_eq!(read_user["result"]["source"], "user");
    assert_eq!(read_user["result"]["builtin"], false);

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&fresh);
    let _ = std::fs::remove_dir_all(&project);
    let _ = std::fs::remove_dir_all(&collision);
    let _ = std::fs::remove_dir_all(&user_work);
    let _ = std::fs::remove_dir_all(&user_root);
}

// --- skills overrides ---

#[test]
fn skills_overrides_wire() {
    let mut server = Server::spawn();
    let cfg_path = server.global_config_path();
    std::fs::create_dir_all(cfg_path.parent().unwrap()).expect("global config dir");
    std::fs::write(
        &cfg_path,
        r#"{"options":{"disabled_skills":["zzz","aaa"]},"theme":"x"}"#,
    )
    .expect("seed global config");

    let work = wire_temp_dir("skills-overrides");
    let (status, ws) = create_workspace(&server, &work.display().to_string(), CLIENT_ID);
    assert_eq!(status, 200, "create workspace: {ws}");
    let ws_id = ws["id"].as_str().expect("ws id").to_string();
    let base = format!("/v1/workspaces/{ws_id}/skills");

    // Repository-scoped overrides start empty.
    let (status, body) =
        http(&server, "GET", &format!("{base}/disabled"), None).expect("list disabled skills");
    assert_eq!(status, 200, "list disabled: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "disabled: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled skills");
    assert_eq!(status, 200, "list enabled: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "enabled: {body}");

    // Disable then re-enable a repository override.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"s","disabled":true}"#),
    )
    .expect("disable skill");
    assert_eq!(status, 200, "disable skill: {status} {body}");
    assert!(body.is_empty(), "empty 200 body: {body:?}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/disabled"), None).expect("list disabled");
    assert_eq!(status, 200, "list disabled: {body}");
    assert_eq!(json(&body), serde_json::json!(["s"]), "disabled: {body}");
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"s","disabled":false}"#),
    )
    .expect("enable skill");
    assert_eq!(status, 200, "enable skill: {status} {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/disabled"), None).expect("list disabled after");
    assert_eq!(status, 200, "list disabled after: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "disabled: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled after");
    assert_eq!(status, 200, "list enabled after: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "enabled: {body}");

    // Config-disabled: global file rewrite sorts, appends/removes, and
    // preserves unrelated keys.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/config-disabled"),
        Some(r#"{"name":"mmm","disabled":true}"#),
    )
    .expect("config disable");
    assert_eq!(status, 200, "config disable: {status} {body}");
    assert!(body.is_empty(), "empty 200 body: {body:?}");
    let file: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cfg_path).expect("global config")).expect("json");
    assert_eq!(
        file["options"]["disabled_skills"],
        serde_json::json!(["aaa", "mmm", "zzz"]),
        "sorted list: {file}"
    );
    assert_eq!(file["theme"], "x", "other keys preserved: {file}");

    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/config-disabled"),
        Some(r#"{"name":"aaa","disabled":false}"#),
    )
    .expect("config enable");
    assert_eq!(status, 200, "config enable: {status} {body}");
    let file: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cfg_path).expect("global config")).expect("json");
    assert_eq!(
        file["options"]["disabled_skills"],
        serde_json::json!(["mmm", "zzz"]),
        "removed list: {file}"
    );
    let (status, body) = http(
        &server,
        "GET",
        &format!("/v1/workspaces/{ws_id}/config"),
        None,
    )
    .expect("get config after toggle");
    assert_eq!(status, 200, "get config: {body}");
    assert_eq!(
        json(&body)["options"]["disabled_skills"],
        serde_json::json!(["mmm", "zzz"]),
        "snapshot refreshed: {body}"
    );

    // A repository enable of a config-disabled skill records an enabled
    // override; disabling drops it again.
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"mmm","disabled":false}"#),
    )
    .expect("repo enable config-disabled");
    assert_eq!(status, 200, "repo enable: {status} {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled override");
    assert_eq!(status, 200, "list enabled override: {body}");
    assert_eq!(json(&body), serde_json::json!(["mmm"]), "enabled: {body}");
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"other","disabled":false}"#),
    )
    .expect("repo enable config-enabled");
    assert_eq!(status, 200, "repo enable other: {status} {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled override 2");
    assert_eq!(status, 200, "list enabled override 2: {body}");
    assert_eq!(json(&body), serde_json::json!(["mmm"]), "enabled: {body}");
    let (status, body) = http(
        &server,
        "POST",
        &format!("{base}/disabled"),
        Some(r#"{"name":"mmm","disabled":true}"#),
    )
    .expect("repo disable config-disabled");
    assert_eq!(status, 200, "repo disable: {status} {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/enabled"), None).expect("list enabled cleared");
    assert_eq!(status, 200, "list enabled cleared: {body}");
    assert_eq!(json(&body), serde_json::json!([]), "enabled: {body}");
    let (status, body) =
        http(&server, "GET", &format!("{base}/disabled"), None).expect("list repo disabled");
    assert_eq!(status, 200, "list repo disabled: {body}");
    assert_eq!(json(&body), serde_json::json!(["mmm"]), "disabled: {body}");

    // Validation parity on both POSTs.
    for path in ["disabled", "config-disabled"] {
        let (status, body) = http(&server, "POST", &format!("{base}/{path}"), Some("{"))
            .expect("malformed skills toggle");
        assert_eq!(status, 400, "malformed {path}: {body}");
        assert_eq!(
            json(&body)["message"],
            "failed to decode request",
            "{path}: {body}"
        );
        let (status, body) = http(&server, "POST", &format!("{base}/{path}"), Some("{}"))
            .expect("skills toggle missing name");
        assert_eq!(status, 400, "missing name {path}: {body}");
        assert_eq!(json(&body)["message"], "name is required", "{path}: {body}");
    }

    // Unknown workspace.
    for (method, path, body) in [
        (
            "GET",
            "/v1/workspaces/missing-workspace-id/skills/disabled",
            None,
        ),
        (
            "GET",
            "/v1/workspaces/missing-workspace-id/skills/enabled",
            None,
        ),
        (
            "POST",
            "/v1/workspaces/missing-workspace-id/skills/config-disabled",
            Some(r#"{"name":"s","disabled":true}"#),
        ),
    ] {
        let (status, resp) = http(&server, method, path, body).expect("unknown workspace");
        assert_eq!(status, 404, "{method} {path}: {resp}");
    }

    server.shutdown_and_wait();
    let _ = std::fs::remove_dir_all(&work);
}
