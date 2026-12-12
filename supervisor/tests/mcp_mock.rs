//! MCP stdio client + session lifecycle tests against a scripted
//! Python JSON-RPC server fixture (`tests/fixtures/mock_mcp_server.py`).

#![cfg(unix)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use crush_supervisor::config_sync::ConfigSnapshot;
use crush_supervisor::mcp::{McpError, McpManager, McpState};
use crush_supervisor::supervisor::CancellationToken;
use serde_json::{Value, json};

fn mock_script() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_mcp_server.py")
}

fn python3_available() -> bool {
    std::process::Command::new("python3")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn snapshot(mode: &str, tag: &str, timeout: i64) -> (ConfigSnapshot, PathBuf, PathBuf) {
    let base = std::env::temp_dir().join(format!(
        "crush-sup-mcp-mock-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&base).expect("create temp dir");
    let log = base.join("requests.jsonl");
    let pidfile = base.join("server.pid");
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_script()],
                "env": {
                    "MOCK_MCP_MODE": mode,
                    "MOCK_MCP_LOG": log.display().to_string(),
                    "MOCK_MCP_PIDFILE": pidfile.display().to_string(),
                },
                "timeout": timeout,
            }
        }
    }));
    (snap, log, pidfile)
}

fn pid_alive(pid: i32) -> bool {
    // SAFETY: signal 0 probes existence; no memory is dereferenced.
    (unsafe { libc::kill(pid, 0) }) == 0
}

async fn wait_pid_gone(pid: i32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !pid_alive(pid) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn read_log(path: &PathBuf) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    text.lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

#[tokio::test]
async fn handshake_tools_call_and_resources_round_trip() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot("normal", "basic", 5);
    let dir = std::env::temp_dir();
    let manager = McpManager::new(dir);
    manager.start_all(&snap).await;
    let token = CancellationToken::new();

    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let info = manager.server_state("mock").expect("server state");
    assert_eq!(info.protocol_version.as_deref(), Some("2025-11-25"));
    assert_eq!(
        info.server_info["name"], "mock",
        "serverInfo: {}",
        info.server_info
    );
    let pid = manager.pid("mock").expect("mock pid recorded");
    assert!(pid > 0 && pid_alive(pid as i32), "mock pid {pid} alive");

    // Initialize handshake mirrors the Go client (SDK fallback values).
    let requests = read_log(&log);
    let init = requests
        .iter()
        .find(|r| r["method"] == "initialize")
        .expect("initialize request captured in mock log");
    assert_eq!(init["params"]["protocolVersion"], "2025-11-25");
    assert_eq!(init["params"]["clientInfo"]["name"], "crush");
    assert_eq!(init["params"]["clientInfo"]["title"], "Crush");
    assert_eq!(
        init["params"]["capabilities"]["roots"]["listChanged"], true,
        "capabilities: {}",
        init["params"]["capabilities"]
    );
    assert!(
        requests
            .iter()
            .any(|r| r["method"] == "notifications/initialized"),
        "initialized notification sent: {requests:?}"
    );

    // tools/list defs are cached with inputSchema verbatim.
    let tools = manager.tools("mock");
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, vec!["echo", "boom", "picture", "notify"]);
    let echo = &tools[0];
    assert_eq!(echo.description.as_deref(), Some("Echo text back"));
    assert_eq!(echo.input_schema["properties"]["text"]["type"], "string");

    // stderr passthrough is retained for diagnostics.
    let stderr = manager.stderr_tail("mock");
    assert!(
        stderr.iter().any(|l| l.contains("mock mcp server ready")),
        "stderr tail: {stderr:?}"
    );

    // call_tool round-trip.
    let result = manager
        .call_tool("mock", "echo", &json!({"text": "hello mcp"}), &token)
        .await
        .expect("echo call");
    assert_eq!(result.type_, "text");
    assert_eq!(result.content, "hello mcp");
    assert!(!result.is_error);

    // Image content folds into media data (Go toolResultFromCall).
    let picture = manager
        .call_tool("mock", "picture", &json!({}), &token)
        .await
        .expect("picture call");
    assert_eq!(picture.type_, "image");
    assert_eq!(picture.content, "pic");
    assert_eq!(picture.data, b"fakepng");
    assert_eq!(picture.media_type, "image/png");

    // IsError tool results surface, not as transport errors.
    let failed = manager
        .call_tool("mock", "fail", &json!({}), &token)
        .await
        .expect("fail tool call still returns a result");
    assert!(failed.is_error);
    assert_eq!(failed.content, "tool failed");

    // Resources + prompts surfaces.
    let resources = manager
        .list_resources("mock", &token)
        .await
        .expect("list_resources");
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0]["uri"], "mock://hello");
    let contents = manager
        .read_resource("mock", "mock://hello", &token)
        .await
        .expect("read_resource");
    assert_eq!(contents[0]["text"], "hello resource");

    let prompts = manager
        .list_prompts("mock", &token)
        .await
        .expect("list_prompts");
    assert_eq!(prompts[0]["name"], "greet");
    let prompt = manager
        .get_prompt("mock", "greet", &json!({"who": "supervisor"}), &token)
        .await
        .expect("get_prompt");
    assert_eq!(prompt.messages.len(), 2);
    let texts = manager
        .get_prompt_messages_text("mock", "greet", &json!({"who": "supervisor"}), &token)
        .await
        .expect("get_prompt_messages_text");
    assert_eq!(texts, vec!["Hello supervisor".to_string()]);

    // Shutdown reaps the subprocess (process-group kill parity).
    manager.shutdown_all(Duration::from_secs(3)).await;
    assert!(
        wait_pid_gone(pid as i32, Duration::from_secs(3)).await,
        "mock pid {pid} survived shutdown"
    );
    assert_ne!(manager.state("mock"), Some(McpState::Ready));
}

#[tokio::test]
async fn server_exit_mid_call_is_clean_error() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("die-on-call", "die", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    let token = CancellationToken::new();
    assert_eq!(manager.state("mock"), Some(McpState::Ready));

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("mock", "boom", &json!({}), &token),
    )
    .await
    .expect("call must not hang when the server exits mid-call");
    let err = result.expect_err("boom call must error after server exit");
    let message = err.to_string();
    assert!(
        message.contains("exited") || message.contains("closed") || message.contains("EOF"),
        "clean exit error, got: {message}"
    );

    // The session is marked failed, not left ready.
    for _ in 0..50 {
        if manager.state("mock") == Some(McpState::Failed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(manager.state("mock"), Some(McpState::Failed));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn call_before_init_completes_waits_within_budget() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("slow-init", "slow", 5);
    let manager = McpManager::new(std::env::temp_dir());
    let started = manager.clone();
    let handle = tokio::spawn(async move {
        started.start_all(&snap).await;
    });
    // Let start_all get connecting, then call while still initializing.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let token = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("mock", "echo", &json!({"text": "late"}), &token),
    )
    .await
    .expect("call waiting on init must not hang");
    handle.await.expect("start_all task");
    let result = result.expect("call waited for init and succeeded");
    assert_eq!(result.content, "late");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn server_notifications_are_forwarded() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("normal", "notify", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    let token = CancellationToken::new();
    let mut rx = manager
        .subscribe_notifications("mock")
        .expect("notification subscription");
    let result = manager
        .call_tool("mock", "notify", &json!({}), &token)
        .await
        .expect("notify call");
    assert_eq!(result.content, "notified");
    let note = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("notification arrives")
        .expect("notification channel open");
    assert_eq!(note["method"], "notifications/mock_ping");
    assert_eq!(note["params"]["n"], 1);
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn disabled_unknown_and_unsupported_servers_error_cleanly() {
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "off": {"type": "stdio", "command": "python3", "disabled": true},
            "remote": {"type": "http", "url": "http://127.0.0.1:9/mcp"},
            "weird": {"type": "carrier-pigeon"},
            "nocmd": {"type": "stdio", "command": ""}
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    let token = CancellationToken::new();

    assert_eq!(manager.state("off"), Some(McpState::Disabled));
    assert_eq!(manager.state("remote"), Some(McpState::Failed));
    assert_eq!(manager.state("weird"), Some(McpState::Failed));
    assert_eq!(manager.state("nocmd"), Some(McpState::Failed));
    assert!(
        manager
            .server_state("remote")
            .and_then(|s| s.error)
            .is_some_and(|e| e.contains("unsupported mcp type")),
        "remote error: {:?}",
        manager.server_state("remote")
    );

    let err = manager
        .call_tool("off", "echo", &json!({}), &token)
        .await
        .expect_err("disabled server must not be callable");
    assert!(matches!(err, McpError::Disabled(_)), "got {err:?}");

    let err = manager
        .call_tool("ghost", "echo", &json!({}), &token)
        .await
        .expect_err("unknown server must error");
    assert!(matches!(err, McpError::UnknownServer(_)), "got {err:?}");
    assert_eq!(err.to_string(), "mcp 'ghost' not found in configuration");

    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn wait_for_init_budget_bounds_the_wait() {
    let manager = McpManager::new(std::env::temp_dir());
    // Never armed: returns immediately (Go WaitForInitBudget parity).
    let token = CancellationToken::new();
    manager
        .wait_for_init_budget(&token, Duration::from_secs(5))
        .await
        .expect("unarmed wait returns");
    // Armed but never finished: budget elapses and the wait returns nil
    // (callers proceed with whatever servers registered so far).
    manager.arm_init();
    let started = Instant::now();
    manager
        .wait_for_init_budget(&token, Duration::from_millis(60))
        .await
        .expect("budget-elapsed wait returns nil");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(50) && elapsed < Duration::from_secs(2),
        "budget wait elapsed {elapsed:?}"
    );
    // Caller cancellation still wins.
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let err = manager
        .wait_for_init_budget(&cancelled, Duration::from_secs(5))
        .await
        .expect_err("cancelled token must error");
    assert!(matches!(err, McpError::Cancelled), "got {err:?}");
}

#[tokio::test]
async fn hanging_handshake_fails_with_timeout_state() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("hang-init", "hang", 1);
    let manager = McpManager::new(std::env::temp_dir());
    let started = Instant::now();
    manager.start_all(&snap).await;
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "hanging handshake bounded by server timeout, took {:?}",
        started.elapsed()
    );
    assert_eq!(manager.state("mock"), Some(McpState::Failed));
    let error = manager
        .server_state("mock")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        error.contains("timed out after"),
        "timeout error text: {error}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}
