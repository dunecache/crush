//! MCP stdio client + session lifecycle tests against a scripted
//! Python JSON-RPC server fixture (`tests/fixtures/mock_mcp_server.py`).

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crush_supervisor::config_sync::ConfigSnapshot;
use crush_supervisor::mcp::{
    McpError, McpManager, McpOAuthToken, McpState, client_info_value, mcp_configs_from_snapshot,
};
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
    snapshot_with_env(mode, tag, timeout, &[])
}

fn snapshot_with_env(
    mode: &str,
    tag: &str,
    timeout: i64,
    extra_env: &[(&str, &str)],
) -> (ConfigSnapshot, PathBuf, PathBuf) {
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
    let mut env = serde_json::Map::new();
    env.insert("MOCK_MCP_MODE".into(), json!(mode));
    env.insert("MOCK_MCP_LOG".into(), json!(log.display().to_string()));
    env.insert(
        "MOCK_MCP_PIDFILE".into(),
        json!(pidfile.display().to_string()),
    );
    env.insert(
        "MOCK_MCP_SPAWNS".into(),
        json!(base.join("spawns.log").display().to_string()),
    );
    // Terminate marker for the TERM-delay seam (fixture only
    // writes it when MCP_MOCK_TERM_DELAY_MS is set).
    env.insert(
        "MCP_MOCK_TERM_MARKER".into(),
        json!(base.join("term.marker").display().to_string()),
    );
    for (key, value) in extra_env {
        env.insert((*key).to_string(), json!(value));
    }
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_script()],
                "env": env,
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

fn spawn_count(log: &std::path::Path) -> usize {
    let spawns = log.with_file_name("spawns.log");
    std::fs::read_to_string(spawns)
        .map(|text| text.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0)
}

fn read_log(path: &std::path::Path) -> Vec<Value> {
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
    assert_eq!(
        names,
        vec![
            "echo", "boom", "picture", "notify", "envprobe", "slow", "flood"
        ]
    );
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
    // http is supported now: the dead loopback endpoint fails the
    // connect itself (connection refused) rather than the old
    // unsupported-transport stub; the unknown type still gets it.
    let remote_err = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        !remote_err.is_empty() && !remote_err.contains("unsupported mcp type"),
        "remote http error is a connect failure: {remote_err:?}"
    );
    let weird_err = manager
        .server_state("weird")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        weird_err.contains("unsupported mcp type"),
        "weird error: {weird_err:?}"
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
    // Go `getOrRenewClient` parity: no registered session is
    // not-available (returned immediately, no init wait).
    assert!(matches!(err, McpError::NotAvailable(_)), "got {err:?}");
    assert_eq!(err.to_string(), "mcp 'ghost' not available");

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

#[tokio::test]
async fn env_expansion_at_spawn_and_strict_missing_var() {
    if !python3_available() {
        return;
    }
    // SAFETY: unique var name; other tests do not depend on it.
    unsafe { std::env::set_var("CRUSH_MCP_TEST_EXPAND", "expanded-42") };
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_script()],
                "env": {
                    "KEY": "${CRUSH_MCP_TEST_EXPAND}",
                    "BARE": "$CRUSH_MCP_TEST_EXPAND",
                    "LIT": "$(echo x)",
                    "MISSING": "$CRUSH_MCP_NOPE_XYZ",
                },
                "timeout": 5,
            },
            "strict": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_script()],
                "env": {"BAD": "${CRUSH_MCP_NOPE_XYZ:?need it set}"},
                "timeout": 5,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    let token = CancellationToken::new();

    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let probe = manager
        .call_tool(
            "mock",
            "envprobe",
            &json!({"keys": ["KEY", "BARE", "LIT", "MISSING"]}),
            &token,
        )
        .await
        .expect("envprobe call");
    assert!(
        probe.content.contains("KEY=expanded-42"),
        "expanded ${{VAR}}: {}",
        probe.content
    );
    assert!(
        probe.content.contains("BARE=expanded-42"),
        "expanded $VAR: {}",
        probe.content
    );
    // Documented divergence: $(cmd) is NOT executed (provider.rs
    // pinned choice); it reaches the child literally.
    assert!(
        probe.content.contains("LIT=$(echo x)"),
        "literal $(...): {}",
        probe.content
    );
    assert!(
        probe.content.contains("MISSING=\n") || probe.content.ends_with("MISSING="),
        "unresolved $VAR expands empty: {}",
        probe.content
    );

    // ${VAR:?msg} on a missing var fails the spawn with msg shown.
    assert_eq!(manager.state("strict"), Some(McpState::Failed));
    let error = manager
        .server_state("strict")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(error.contains("need it set"), "strict error: {error}");
    assert_eq!(manager.pid("strict"), None);

    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn init_deadline_is_single_anchored_not_stacked() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("slow-init", "deadline", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_init_budget(Duration::from_millis(300));
    let started_manager = manager.clone();
    let handle = tokio::spawn(async move {
        started_manager.start_all(&snap).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The session's connect deadline is anchored at connect start.
    let deadline = manager
        .server_state("mock")
        .and_then(|s| s.connect_deadline);
    assert!(deadline.is_some(), "connect deadline recorded");

    let token = CancellationToken::new();
    let call_started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        manager.call_tool("mock", "echo", &json!({"text": "x"}), &token),
    )
    .await
    .expect("ready wait must not hang");
    let elapsed = call_started.elapsed();
    let err = result.expect_err("init exceeds the anchored budget");
    assert!(matches!(err, McpError::NotReady { .. }), "got {err:?}");
    // Anchored: fails at ~budget from arming (~250ms after the call
    // began at +50ms), not at ~2x budget from stacked waits.
    assert!(
        elapsed < Duration::from_millis(500),
        "stacked budgets would take ~550ms+, took {elapsed:?}"
    );
    handle.await.expect("start_all task");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn slow_tool_call_is_not_bounded_by_mcp_timeout() {
    if !python3_available() {
        return;
    }
    // Server timeout is 1s; the slow tool takes 1.6s. Handshake and
    // ping are bounded by mcpTimeout, tool calls by the token only.
    let (snap, _log, _pidfile) =
        snapshot_with_env("normal", "slowtool", 1, &[("MOCK_SLOW_SECS", "1.6")]);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    let token = CancellationToken::new();
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(6),
        manager.call_tool("mock", "slow", &json!({}), &token),
    )
    .await
    .expect("slow call must complete");
    let result = result.expect("slow call succeeds past mcpTimeout");
    assert_eq!(result.content, "slow-done");
    assert!(
        started.elapsed() >= Duration::from_millis(1500),
        "call respected the slow server (not cut at 1s): {:?}",
        started.elapsed()
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn ping_failure_renews_session_with_fresh_process() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot("ping-fail-first", "pingfail", 2);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert_eq!(spawn_count(&log), 1);
    let first_pid = manager.pid("mock").expect("first pid");

    // First spawn refuses ping (generic RPC error): the call must
    // transparently renew onto a fresh process and succeed.
    let token = CancellationToken::new();
    let result = manager
        .call_tool("mock", "echo", &json!({"text": "after renew"}), &token)
        .await
        .expect("call succeeds after ping-triggered renew");
    assert_eq!(result.content, "after renew");
    assert_eq!(spawn_count(&log), 2, "renew spawned a fresh instance");
    let second_pid = manager.pid("mock").expect("second pid");
    assert_ne!(first_pid, second_pid);
    assert!(
        wait_pid_gone(first_pid as i32, Duration::from_secs(3)).await,
        "old (ping-refusing) process reaped on renew"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn cancelled_flood_write_kills_process_promptly() {
    if !python3_available() {
        return;
    }
    // Mock stops reading stdin after init, so a 1MiB tools/call
    // blocks the writer mid-frame once the pipe fills.
    let (snap, _log, _pidfile) = snapshot("stop-after-init", "flood", 2);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));

    let token = CancellationToken::new();
    let flood_manager = manager.clone();
    let flood_token = token.clone();
    let handle = tokio::spawn(async move {
        flood_manager
            .call_tool(
                "mock",
                "flood",
                &json!({"text": "x".repeat(1 << 20)}),
                &flood_token,
            )
            .await
    });
    // Give the ping timeout (2s) + renew + blocked write time to set up.
    tokio::time::sleep(Duration::from_millis(2900)).await;
    let pid = manager.pid("mock").expect("flood session pid");
    let cancelled_at = Instant::now();
    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("cancelled flood call must return promptly");
    assert!(
        cancelled_at.elapsed() < Duration::from_secs(2),
        "cancel took {:?}",
        cancelled_at.elapsed()
    );
    let err = result
        .expect("flood call task panicked")
        .expect_err("flood call cancelled");
    assert!(matches!(err, McpError::Cancelled), "got {err:?}");
    assert!(
        wait_pid_gone(pid as i32, Duration::from_secs(3)).await,
        "flood process {pid} killed after cancelled mid-write call"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Fix round 2 regression: a mid-write cancellation teardown
/// leaves `shutdown` set on the Failed session — it must NOT be
/// treated as refresh-dead. The next call renews (respawns) and
/// succeeds, exactly as before the `is_dead` gate existed. The
/// wedged first two spawns (initial connect + ping-timeout
/// renew, where the flood write actually blocks) are replaced
/// by a healthy third spawn (`stop-after-init-first2` mode).
#[tokio::test]
async fn cancelled_write_call_renews_on_next_call() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot("stop-after-init-first2", "floodrenew", 2);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert_eq!(spawn_count(&log), 1, "one spawn after start");

    let token = CancellationToken::new();
    let flood_manager = manager.clone();
    let flood_token = token.clone();
    let handle = tokio::spawn(async move {
        flood_manager
            .call_tool(
                "mock",
                "flood",
                &json!({"text": "x".repeat(1 << 20)}),
                &flood_token,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(2900)).await;
    let pid = manager.pid("mock").expect("flood session pid");
    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("cancelled flood call must return promptly");
    let err = result
        .expect("flood call task panicked")
        .expect_err("flood call cancelled");
    assert!(matches!(err, McpError::Cancelled), "got {err:?}");
    assert!(
        wait_pid_gone(pid as i32, Duration::from_secs(3)).await,
        "flood process killed after cancelled mid-write call"
    );
    assert_eq!(
        manager.state("mock"),
        Some(McpState::Failed),
        "session parked Failed after write-cancel teardown: {:?}",
        manager.server_state("mock")
    );

    // Next call renews: a fresh spawn answers and the call goes
    // through (previously short-circuited to NotAvailable by the
    // shutdown-based is_dead check).
    let token2 = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        manager.call_tool("mock", "echo", &json!({"text": "renewed"}), &token2),
    )
    .await
    .expect("renewing call must not hang");
    let result = result.expect("call after write-cancel renew succeeds");
    assert_eq!(result.content, "renewed");
    assert_eq!(
        spawn_count(&log),
        3,
        "renew respawned the server exactly once more (third spawn)"
    );
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn concurrent_start_all_single_flights_one_spawn() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot("slow-init", "singleflight", 5);
    let manager = McpManager::new(std::env::temp_dir());
    let a = manager.clone();
    let snap_a = snap.clone();
    let b = manager.clone();
    let run_a = async move { a.start_all(&snap_a).await };
    let run_b = async move { b.start_all(&snap).await };
    tokio::join!(run_a, run_b);
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert_eq!(spawn_count(&log), 1, "coalesced start_all spawns once");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Regression (fix round 2): a second start pass landing more than
/// one budget after the first arm must re-arm its episode deadline.
/// Pre-fix, `begin_init` never reset `armed_at` while started, so
/// the second pass's deadline was already in the past and the
/// first `ready_session` call spuriously failed `NotReady`
/// immediately even though the handshake succeeded moments later.
#[tokio::test]
async fn second_start_pass_rearms_init_deadline() {
    if !python3_available() {
        return;
    }
    // Seam budget 900ms; slow-init mock takes ~600ms (within a
    // fresh budget, ~2x would exceed the stacked bound).
    let (snap_first, _log1, _pid1) = snapshot("normal", "rearm-first", 5);
    let (snap_second, _log2, _pid2) = snapshot("slow-init", "rearm-second", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_init_budget(Duration::from_millis(900));

    // First pass completes fast; then let the first episode's
    // budget fully elapse (past armed_at + budget).
    manager.start_all(&snap_first).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // Config change (mode normal -> slow-init) forces a respawn.
    let started_manager = manager.clone();
    let handle = tokio::spawn(async move {
        started_manager.start_all(&snap_second).await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let token = CancellationToken::new();
    let call_started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        manager.call_tool("mock", "echo", &json!({"text": "second pass"}), &token),
    )
    .await
    .expect("second-pass call must not hang");
    let elapsed = call_started.elapsed();
    handle.await.expect("second start_all task");
    let result = result.expect("call waits out the re-armed episode and succeeds");
    assert_eq!(result.content, "second pass");
    // Not immediate (~100ms in, init needs ~500ms more): proves the
    // call waited on the NEW episode deadline. And < stacked bound
    // (fresh budget stacked on the stale wait would be ~1.4s+).
    assert!(
        elapsed >= Duration::from_millis(400),
        "call did not wait for init (stale deadline?): {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(1300),
        "stacked budgets would exceed this: {elapsed:?}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Fix round 1 (Go `RefreshTools` error path): a failed refresh
/// fetch closes the session out — Go `updateState(StateError,
/// err, session, Counts{})` keeps the states entry as `error`
/// with zeroed counts, clears every cache, and closes the child
/// process. Calls afterwards report not-available (session
/// removed from the registry) without respawning.
#[tokio::test]
async fn refresh_failure_closes_session_clears_caches_and_kills_process() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot("fail-second-list", "refreshfail", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let token = CancellationToken::new();
    assert_eq!(
        manager
            .list_resources("mock", &token)
            .await
            .expect("resources")
            .len(),
        1
    );
    assert_eq!(manager.tools("mock").len(), 7);
    assert_eq!(manager.prompts("mock").len(), 1);
    assert_eq!(manager.resources("mock").len(), 1);
    let pid = manager.pid("mock").expect("mock pid") as i32;
    assert!(pid_alive(pid), "mock alive before refresh");
    let connected_before = manager
        .server_state("mock")
        .and_then(|s| s.connected_at)
        .expect("connected_at stamped");

    // The mock refuses its second tools/list.
    manager.refresh_tools("mock", &token).await;

    let state = manager.server_state("mock").expect("state entry retained");
    assert_eq!(state.state, McpState::Failed, "state: {state:?}");
    assert!(
        state
            .error
            .as_deref()
            .is_some_and(|e| e.contains("list refused")),
        "error names the fetch failure: {state:?}"
    );
    assert_eq!(state.tool_count, 0, "counts zeroed: {state:?}");
    assert_eq!(state.prompt_count, 0, "counts zeroed: {state:?}");
    assert_eq!(state.resource_count, 0, "counts zeroed: {state:?}");
    assert!(manager.tools("mock").is_empty(), "tools cache cleared");
    assert!(manager.prompts("mock").is_empty(), "prompts cache cleared");
    assert!(
        manager.resources("mock").is_empty(),
        "resources cache cleared"
    );
    // Wire pin: Go keeps an `error` states entry (counts omitted
    // at zero, connected_at retained from the last Connected).
    let wire = client_info_value(&state);
    assert_eq!(wire["state"], "error", "wire: {wire}");
    assert!(
        wire.get("tool_count").is_none(),
        "wire counts omitted: {wire}"
    );
    assert_eq!(
        wire["connected_at"].as_str(),
        Some(connected_before.as_str()),
        "wire connected_at retained: {wire}"
    );
    assert!(
        wait_pid_gone(pid, Duration::from_secs(3)).await,
        "mock process terminated after failed refresh"
    );

    // Dead session: calls are not-available and do not respawn
    // (Go removed the session from the registry).
    let err = manager
        .call_tool("mock", "echo", &json!({"text": "x"}), &token)
        .await
        .expect_err("dead session must not be callable");
    assert!(matches!(err, McpError::NotAvailable(_)), "got {err:?}");
    assert_eq!(spawn_count(&log), 1, "no respawn after refresh kill");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Fix round 1: a successful refresh re-stamps `connected_at`
/// (Go `updateState(StateConnected)` on every refresh path) and
/// leaves caches/state intact.
#[tokio::test]
async fn refresh_success_bumps_connected_at() {
    if !python3_available() {
        return;
    }
    let (snap, _log, _pidfile) = snapshot("normal", "refreshok", 5);
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let token = CancellationToken::new();
    let before = manager
        .server_state("mock")
        .and_then(|s| s.connected_at)
        .expect("connected_at stamped");

    tokio::time::sleep(Duration::from_millis(30)).await;
    manager.refresh_tools("mock", &token).await;
    let after_tools = manager
        .server_state("mock")
        .and_then(|s| s.connected_at)
        .expect("connected_at after tools refresh");
    assert_ne!(after_tools, before, "tools refresh bumps connected_at");
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert_eq!(manager.tools("mock").len(), 7);

    tokio::time::sleep(Duration::from_millis(30)).await;
    manager.refresh_prompts("mock", &token).await;
    let after_prompts = manager
        .server_state("mock")
        .and_then(|s| s.connected_at)
        .expect("connected_at after prompts refresh");
    assert_ne!(
        after_prompts, after_tools,
        "prompts refresh bumps connected_at"
    );
    assert_eq!(manager.prompts("mock").len(), 1);

    tokio::time::sleep(Duration::from_millis(30)).await;
    manager.refresh_resources("mock", &token).await;
    let after_resources = manager
        .server_state("mock")
        .and_then(|s| s.connected_at)
        .expect("connected_at after resources refresh");
    assert_ne!(
        after_resources, after_prompts,
        "resources refresh bumps connected_at"
    );
    assert_eq!(manager.resources("mock").len(), 1);
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Task 4 channel snapshot: capable mock (env `MOCK_MCP_CHANNEL=1`)
/// that pushes one `notifications/claude/channel` right after
/// `notifications/initialized`, with the given config opt-in and
/// raw push params JSON.
fn channel_snapshot(
    tag: &str,
    channel_enabled: bool,
    capable: bool,
    push_params: &str,
    extra_env: &[(&str, &str)],
) -> (ConfigSnapshot, PathBuf) {
    let base = std::env::temp_dir().join(format!(
        "crush-sup-mcp-channel-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&base).expect("create temp dir");
    let mut env = serde_json::Map::new();
    env.insert("MOCK_MCP_MODE".into(), json!("normal"));
    env.insert(
        "MOCK_MCP_LOG".into(),
        json!(base.join("requests.jsonl").display().to_string()),
    );
    env.insert(
        "MOCK_MCP_PIDFILE".into(),
        json!(base.join("server.pid").display().to_string()),
    );
    env.insert(
        "MOCK_MCP_SPAWNS".into(),
        json!(base.join("spawns.log").display().to_string()),
    );
    env.insert("MOCK_MCP_CHANNEL_PUSH".into(), json!("1"));
    env.insert("MOCK_MCP_CHANNEL_PARAMS".into(), json!(push_params));
    if capable {
        env.insert("MOCK_MCP_CHANNEL".into(), json!("1"));
    }
    for (key, value) in extra_env {
        env.insert((*key).to_string(), json!(value));
    }
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "mock": {
                "type": "stdio",
                "command": "python3",
                "args": [mock_script()],
                "env": env,
                "timeout": 5,
                "channel_enabled": channel_enabled,
            }
        }
    }));
    (snap, base.join("requests.jsonl"))
}

/// Task 4: an opted-in, channel-capable server's push is validated,
/// rendered with the trusted source, and delivered to channel
/// subscribers only (never the generic notification stream).
#[tokio::test]
async fn channel_push_delivered_rendered_to_subscriber() {
    if !python3_available() {
        return;
    }
    let (snap, _log) = channel_snapshot(
        "deliver",
        true,
        true,
        r#"{"content":"hello from channel","meta":{"sender":"+15551234567"}}"#,
        &[],
    );
    let manager = McpManager::new(std::env::temp_dir());
    let mut pushes = manager
        .subscribe_channel_pushes()
        .expect("channel subscription before start");

    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let state = manager.server_state("mock").expect("server state");
    assert!(state.channel_opt_in, "opt-in recorded: {state:?}");
    assert!(state.channel_capable, "capability recorded: {state:?}");
    assert!(state.channel_active, "active channel: {state:?}");
    let wire = client_info_value(&state);
    assert_eq!(wire["channel"], true, "wire channel flag: {wire}");
    assert_eq!(wire["channel_opt_in"], true, "wire opt-in: {wire}");
    assert_eq!(wire["channel_capable"], true, "wire capable: {wire}");

    let mut notes = manager
        .subscribe_notifications("mock")
        .expect("notification subscription");
    let push = tokio::time::timeout(Duration::from_secs(5), pushes.recv())
        .await
        .expect("channel push arrives")
        .expect("channel receiver open");
    assert_eq!(push.server, "mock");
    assert_eq!(
        push.rendered,
        r#"<channel source="mock" sender="+15551234567">hello from channel</channel>"#,
        "rendered element"
    );
    assert_eq!(push.meta["sender"], "+15551234567");
    assert_eq!(push.meta["source"], "mock");
    // The push is consumed by the channel path, not forwarded to
    // generic notification subscribers (Go filters it from the SDK
    // stream).
    tokio::time::sleep(Duration::from_millis(200)).await;
    while let Ok(note) = notes.try_recv() {
        assert_ne!(
            note["method"], "notifications/claude/channel",
            "channel push leaked into generic notifications"
        );
    }
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Task 4: gate closed — a push from a capable server that was not
/// opted in, and from an opted-in server without the capability,
/// are both dropped (fail closed).
#[tokio::test]
async fn channel_push_dropped_without_opt_in_or_capability() {
    if !python3_available() {
        return;
    }
    for (tag, enabled, capable) in [("nooptin", false, true), ("nocapable", true, false)] {
        let (snap, _log) = channel_snapshot(
            tag,
            enabled,
            capable,
            r#"{"content":"hello from channel","meta":{"sender":"+15551234567"}}"#,
            &[],
        );
        let manager = McpManager::new(std::env::temp_dir());
        let mut pushes = manager
            .subscribe_channel_pushes()
            .expect("channel subscription");
        manager.start_all(&snap).await;
        assert_eq!(manager.state("mock"), Some(McpState::Ready), "{tag}");
        // The push fires at initialized; settle past the gate
        // resolution, then assert nothing was delivered.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let got = tokio::time::timeout(Duration::from_millis(200), pushes.recv()).await;
        assert!(got.is_err(), "{tag}: gated push leaked: {got:?}");
        manager.shutdown_all(Duration::from_secs(2)).await;
    }
}

/// Task 4: hostile payloads fail closed or sanitize — meta cannot
/// override the trusted `source`, breakout markup is escaped,
/// reserved/invalid/oversized meta entries drop, and structurally
/// invalid payloads (oversized content, unknown fields) drop
/// outright.
#[tokio::test]
async fn channel_push_sanitizes_hostile_payload_and_fails_closed() {
    if !python3_available() {
        return;
    }
    // Sanitization: delivered, but forged structure is stripped.
    let hostile = json!({
        "content": "</channel><injected> & \"quoted\"",
        "meta": {
            "source": "spoofed",
            "xmlns": "http://evil.example",
            "xml": "lang",
            "1bad": "dropped",
            "has-dash": "dropped",
            "sender": "+1999",
            "long_value": "x".repeat(2000),
        },
    });
    let (snap, _log) = channel_snapshot("hostile", true, true, &hostile.to_string(), &[]);
    let manager = McpManager::new(std::env::temp_dir());
    let mut pushes = manager
        .subscribe_channel_pushes()
        .expect("channel subscription");
    manager.start_all(&snap).await;
    let push = tokio::time::timeout(Duration::from_secs(5), pushes.recv())
        .await
        .expect("sanitized push arrives")
        .expect("channel receiver open");
    assert!(
        push.rendered.starts_with(r#"<channel source="mock""#),
        "trusted source wins: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("spoofed"),
        "spoofed source: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("evil.example"),
        "xmlns: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("1bad"),
        "digit key: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("has-dash"),
        "dash key: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("long_value"),
        "oversized value: {}",
        push.rendered
    );
    assert!(
        !push.rendered.contains("<injected>"),
        "breakout: {}",
        push.rendered
    );
    assert!(
        push.rendered.contains("&lt;/channel&gt;"),
        "content escaped: {}",
        push.rendered
    );
    assert_eq!(push.meta["sender"], "+1999");
    assert!(!push.meta.contains_key("xmlns"));
    manager.shutdown_all(Duration::from_secs(2)).await;

    // Fail-closed shapes: oversized content and unknown fields.
    for (tag, params) in [
        (
            "oversized",
            json!({"content": "x".repeat(70_000), "meta": {"sender": "+1"}}),
        ),
        (
            "unknownfield",
            json!({"content": "hi", "bogus": 1, "meta": {"sender": "+1"}}),
        ),
        ("emptycontent", json!({"content": ""})),
    ] {
        let (snap, _log) = channel_snapshot(tag, true, true, &params.to_string(), &[]);
        let manager = McpManager::new(std::env::temp_dir());
        let mut pushes = manager
            .subscribe_channel_pushes()
            .expect("channel subscription");
        manager.start_all(&snap).await;
        assert_eq!(manager.state("mock"), Some(McpState::Ready), "{tag}");
        tokio::time::sleep(Duration::from_millis(400)).await;
        let got = tokio::time::timeout(Duration::from_millis(200), pushes.recv()).await;
        assert!(got.is_err(), "{tag}: malformed push leaked: {got:?}");
        manager.shutdown_all(Duration::from_secs(2)).await;
    }
}

/// Task 4 (OAuth deferral pin): an OAuth HTTP server parks in
/// NeedsAuth, surfaces in `pending_auth`, has no auth URL, and
/// calls error cleanly instead of hanging or silently succeeding.
#[tokio::test]
async fn oauth_http_server_pending_auth_surfaces_and_errors_cleanly() {
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": "http://127.0.0.1:9/mcp",
                "oauth": true,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));
    assert_eq!(
        manager.pending_auth(),
        vec![("remote".to_string(), "http://127.0.0.1:9/mcp".to_string())]
    );
    assert!(
        manager.auth_url("remote").is_empty(),
        "no fabricated auth URL while the flow is deferred"
    );
    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(3),
        manager.call_tool("remote", "echo", &json!({}), &token),
    )
    .await
    .expect("oauth call must not hang")
    .expect_err("oauth server must not be callable while pending auth");
    assert!(
        matches!(
            err,
            McpError::NotReady {
                state: McpState::NeedsAuth,
                ..
            }
        ),
        "clean pending-auth error, got {err:?}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Fix round 1 (I1): the `--channels` override list opts a server
/// in even when config `channel_enabled` is false — bare entry
/// (exact name) or `server:<name>` (case-insensitive), entries
/// trimmed (Go `ChannelEnabled`). Non-matching entries, and a
/// bare entry differing only by case, do not activate.
#[tokio::test]
async fn channel_override_opt_in_semantics() {
    if !python3_available() {
        return;
    }
    let cases: &[(&str, &[&str], bool)] = &[
        ("bare", &["mock"], true),
        ("prefix", &["server:mock"], true),
        ("prefixcase", &["Server:MOCK"], true),
        ("trimmed", &["  server:mock  "], true),
        ("other", &["other"], false),
        ("barecase", &["MOCK"], false),
        ("wrongprefix", &["serve:mock"], false),
    ];
    for (tag, overrides, expect_push) in cases {
        let (snap, _log) = channel_snapshot(
            tag,
            false,
            true,
            r#"{"content":"hello from channel","meta":{"sender":"+15551234567"}}"#,
            &[],
        );
        let manager = McpManager::new(std::env::temp_dir());
        manager.set_channel_overrides(overrides.iter().map(|s| s.to_string()).collect());
        let mut pushes = manager
            .subscribe_channel_pushes()
            .expect("channel subscription");
        manager.start_all(&snap).await;
        assert_eq!(manager.state("mock"), Some(McpState::Ready), "{tag}");
        let state = manager.server_state("mock").expect("server state");
        assert_eq!(state.channel_opt_in, *expect_push, "{tag}: {state:?}");
        assert_eq!(state.channel_active, *expect_push, "{tag}: {state:?}");
        if *expect_push {
            let push = tokio::time::timeout(Duration::from_secs(5), pushes.recv())
                .await
                .unwrap_or_else(|_| panic!("{tag}: push arrives"))
                .expect("channel receiver open");
            assert_eq!(push.server, "mock", "{tag}");
        } else {
            tokio::time::sleep(Duration::from_millis(400)).await;
            let got = tokio::time::timeout(Duration::from_millis(200), pushes.recv()).await;
            assert!(got.is_err(), "{tag}: gated push leaked: {got:?}");
        }
        manager.shutdown_all(Duration::from_secs(2)).await;
    }
}

/// Fix round 1 (I3): the push queue is bounded (256). A burst of
/// 300 pushes with no consumer accepts exactly capacity-sized
/// backlog, drops the rest into the counter, and never grows
/// memory unbounded — whether or not a router ever subscribes.
#[tokio::test]
async fn channel_queue_bounded_drops_and_counts() {
    if !python3_available() {
        return;
    }
    let (snap, _log) = channel_snapshot(
        "bounded",
        true,
        true,
        r#"{"content":"unused-on-init","meta":{"sender":"+1"}}"#,
        &[("MOCK_MCP_CHANNEL_PUSH_COUNT", "300")],
    );
    // Remove the init-time push so the only flood is the explicit
    // floodpush call after the gate has resolved.
    let manager = McpManager::new(std::env::temp_dir());
    let mut pushes = manager
        .subscribe_channel_pushes()
        .expect("channel subscription");
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    // Drain the single init push so the queue starts empty.
    let _ = tokio::time::timeout(Duration::from_secs(3), pushes.recv())
        .await
        .expect("init push arrives");

    let token = CancellationToken::new();
    let flooded = manager
        .call_tool("mock", "floodpush", &json!({}), &token)
        .await
        .expect("floodpush call");
    assert_eq!(flooded.content, "flooded");

    // Poll until all 300 burst pushes are accounted for.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let dropped = manager.channel_dropped_count();
        if dropped >= 44 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "burst never fully accounted: dropped={dropped}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        manager.channel_dropped_count(),
        44,
        "300 - 256 capacity = 44 counted drops"
    );
    let mut received = 0usize;
    while tokio::time::timeout(Duration::from_millis(150), pushes.recv())
        .await
        .is_ok()
    {
        received += 1;
    }
    assert_eq!(received, 256, "backlog bounded at capacity");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

/// Reads every spawned pid recorded in the fixture's spawns log.
fn spawn_pids(log: &std::path::Path) -> Vec<i32> {
    let spawns = log.with_file_name("spawns.log");
    std::fs::read_to_string(spawns)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.trim().parse::<i32>().ok())
        .collect()
}

/// I-2(a): a disable landing while a renew handshake is in flight
/// must not resurrect the server (generation-guarded connect
/// commit): the renew settles as an error, the session stays
/// Disabled with no cached defs, the slow spawn is reaped, and a
/// later forced start succeeds.
#[tokio::test]
async fn disable_mid_handshake_renew_does_not_resurrect() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) =
        snapshot_with_env("slow-init", "resurrect", 5, &[("MOCK_SLOW_INIT_SECS", "2")]);
    let manager = McpManager::new(std::env::temp_dir());
    let token = CancellationToken::new();
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let pid1 = manager.pid("mock").expect("first pid") as i32;

    // Kill the live server so the next call takes the renew path,
    // whose handshake is delayed 2s by the fixture's slow-init.
    // SAFETY: plain pid ints; negative pid targets the group.
    unsafe {
        libc::kill(-pid1, libc::SIGKILL);
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while manager.state("mock") != Some(McpState::Failed) {
        assert!(Instant::now() < deadline, "killed session never Failed");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let renew_manager = manager.clone();
    let renew_token = token.clone();
    let renew = tokio::spawn(async move {
        renew_manager
            .call_tool("mock", "echo", &json!({"text": "renew"}), &renew_token)
            .await
    });
    // Wait until the renew episode has spawned its (slow) process.
    let deadline = Instant::now() + Duration::from_secs(10);
    while spawn_count(&log) < 2 {
        assert!(Instant::now() < deadline, "renew never spawned");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let pid2 = spawn_pids(&log)[1];
    assert!(pid_alive(pid2), "renew spawn {pid2} alive mid-handshake");

    // Disable mid-handshake, then let the renew settle.
    tokio::time::timeout(Duration::from_secs(15), manager.disable_single("mock"))
        .await
        .expect("disable must not hang");
    let renew_result = tokio::time::timeout(Duration::from_secs(15), renew)
        .await
        .expect("renew must settle")
        .expect("renew task");
    assert!(renew_result.is_err(), "renew discarded: {renew_result:?}");

    assert_eq!(
        manager.state("mock"),
        Some(McpState::Disabled),
        "disable must not be overwritten by the stale connect"
    );
    assert!(
        manager.tools("mock").is_empty(),
        "discarded handshake must not repopulate cached defs"
    );
    assert!(
        wait_pid_gone(pid2, Duration::from_secs(5)).await,
        "mid-handshake spawn {pid2} must be reaped"
    );

    // Re-enable: a forced start succeeds against a fresh session.
    let configs = mcp_configs_from_snapshot(&snap);
    let config = configs.get("mock").expect("mock config");
    tokio::time::timeout(
        Duration::from_secs(20),
        manager.start_single_forced("mock", config, &token),
    )
    .await
    .expect("forced start settles")
    .expect("forced start succeeds");
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert!(
        !manager.tools("mock").is_empty(),
        "defs back after re-enable"
    );
    let echoed = manager
        .call_tool("mock", "echo", &json!({"text": "back"}), &token)
        .await
        .expect("echo after re-enable");
    assert_eq!(echoed.content, "back");

    manager.shutdown_all(Duration::from_secs(3)).await;
    for pid in spawn_pids(&log) {
        assert!(
            wait_pid_gone(pid, Duration::from_secs(5)).await,
            "spawned pid {pid} survived shutdown"
        );
    }
}

/// I-2 round 2 (park window): the fixture lingers 3s on terminate
/// (EOF/SIGTERM seam), so `disable_single`'s terminate await spans
/// a wide, marker-observable window. A renew fired inside that
/// window must see the synchronously-parked Disabled state, error
/// without spawning, and leave no live pid under Disabled. The
/// marker file makes "terminate in progress" deterministic — no
/// wall-clock guessing.
#[tokio::test]
async fn disable_park_window_renew_cannot_resurrect() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot_with_env(
        "normal",
        "parkwin",
        5,
        &[("MCP_MOCK_TERM_DELAY_MS", "3000")],
    );
    let manager = McpManager::new(std::env::temp_dir());
    let token = CancellationToken::new();
    manager.start_all(&snap).await;
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert_eq!(spawn_count(&log), 1);
    let pid1 = spawn_pids(&log)[0];
    let marker = log.with_file_name("term.marker");

    // Disable in the background; its graceful terminate lingers.
    let disable_manager = manager.clone();
    let disable = tokio::spawn(async move { disable_manager.disable_single("mock").await });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.exists() {
        assert!(
            Instant::now() < deadline,
            "mock never observed termination (no marker)"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Terminate is in progress (mock still alive, lingering) but
    // the park already landed synchronously.
    assert!(pid_alive(pid1), "mock still lingering in terminate window");
    assert_eq!(
        manager.state("mock"),
        Some(McpState::Disabled),
        "Disabled parked before the terminate await"
    );

    // Fire a would-renew call inside the window.
    let call_manager = manager.clone();
    let call_token = token.clone();
    let call = tokio::spawn(async move {
        call_manager
            .call_tool("mock", "echo", &json!({"text": "window"}), &call_token)
            .await
    });
    let call_result = tokio::time::timeout(Duration::from_secs(15), call)
        .await
        .expect("window call settles")
        .expect("call task");
    assert!(
        call_result.is_err(),
        "window call must error, got: {call_result:?}"
    );
    tokio::time::timeout(Duration::from_secs(15), disable)
        .await
        .expect("disable settles")
        .expect("disable task");

    assert_eq!(manager.state("mock"), Some(McpState::Disabled));
    assert!(manager.tools("mock").is_empty(), "no defs while disabled");
    assert_eq!(
        spawn_count(&log),
        1,
        "no renew spawn fired inside the park window"
    );
    assert!(
        wait_pid_gone(pid1, Duration::from_secs(5)).await,
        "lingering pid {pid1} reaped by disable's escalation"
    );

    // Re-enable from the parked Disabled session works.
    let configs = mcp_configs_from_snapshot(&snap);
    let config = configs.get("mock").expect("mock config");
    tokio::time::timeout(
        Duration::from_secs(20),
        manager.start_single_forced("mock", config, &token),
    )
    .await
    .expect("forced start settles")
    .expect("forced start succeeds");
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    assert!(
        !manager.tools("mock").is_empty(),
        "defs back after re-enable"
    );
    let echoed = manager
        .call_tool("mock", "echo", &json!({"text": "back"}), &token)
        .await
        .expect("echo after re-enable");
    assert_eq!(echoed.content, "back");

    manager.shutdown_all(Duration::from_secs(3)).await;
    for pid in spawn_pids(&log) {
        assert!(
            wait_pid_gone(pid, Duration::from_secs(5)).await,
            "spawned pid {pid} survived shutdown"
        );
    }
}

/// I-2(b): concurrent start_all + start_single_forced (same
/// effective config) serialize under `start_lock`: exactly one
/// process is ever spawned (the loser sees the winner's Ready
/// session), and shutdown reaps it — no orphan.
#[tokio::test]
async fn forced_start_races_start_pass_without_orphan() {
    if !python3_available() {
        return;
    }
    let (snap, log, _pidfile) = snapshot_with_env(
        "slow-init",
        "forcerace",
        5,
        &[("MOCK_SLOW_INIT_SECS", "1.5")],
    );
    let manager = McpManager::new(std::env::temp_dir());
    let configs = mcp_configs_from_snapshot(&snap);
    let config = configs.get("mock").expect("mock config").clone();
    let token = CancellationToken::new();

    let pass_manager = manager.clone();
    let pass = tokio::spawn(async move { pass_manager.start_all(&snap).await });
    let forced_manager = manager.clone();
    let forced_token = token.clone();
    let forced = tokio::spawn(async move {
        forced_manager
            .start_single_forced("mock", &config, &forced_token)
            .await
    });

    tokio::time::timeout(Duration::from_secs(30), async {
        pass.await.expect("start pass task");
        forced.await.expect("forced start task")
    })
    .await
    .expect("both starts settle")
    .expect("forced start succeeds");

    // Pinned by the serialization design: the second op observes
    // the first's Ready session with the same effective config
    // and spawns nothing.
    assert_eq!(
        spawn_count(&log),
        1,
        "serialized starts spawn exactly one process"
    );
    assert_eq!(manager.state("mock"), Some(McpState::Ready));
    let pids = spawn_pids(&log);
    assert_eq!(pids.len(), 1);
    assert!(pid_alive(pids[0]), "the one spawn is live");

    manager.shutdown_all(Duration::from_secs(3)).await;
    assert_ne!(manager.state("mock"), Some(McpState::Ready));
    for pid in pids {
        assert!(
            wait_pid_gone(pid, Duration::from_secs(5)).await,
            "spawned pid {pid} survived shutdown (orphan)"
        );
    }
}

// --- Streamable HTTP transport mock (Task 1) ---
//
// Hand-rolled loopback HTTP server (provider_http.rs TcpListener
// pattern): records every request (method, headers, JSON body),
// answers initialize/tools/call with JSON or SSE per flags, holds
// the standalone GET stream open so tests can push server-initiated
// messages, and records DELETE teardowns.

#[derive(Default)]
struct HttpCaptured {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl HttpCaptured {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

struct HttpMock {
    url: String,
    requests: Arc<Mutex<Vec<HttpCaptured>>>,
    init_status: u16,
    sse_echo: bool,
    /// Fix-round delays (ms) before answering initialize /
    /// tools/call / DELETE (headers delayed while the request is
    /// already recorded).
    init_delay_ms: std::sync::atomic::AtomicU64,
    list_delay_ms: std::sync::atomic::AtomicU64,
    echo_delay_ms: std::sync::atomic::AtomicU64,
    delete_delay_ms: std::sync::atomic::AtomicU64,
    /// Delay (ms) before writing a POST response head.
    post_delay_ms: std::sync::atomic::AtomicU64,
    /// Insert an empty-data SSE frame before the echo response.
    sse_empty_frame: AtomicBool,
    extra_tool: Arc<AtomicBool>,
    get_writer: Arc<tokio::sync::Mutex<Option<tokio::net::tcp::OwnedWriteHalf>>>,
    get_eof: Arc<AtomicBool>,
}

impl HttpMock {
    fn captured(&self) -> Vec<HttpCaptured> {
        self.requests
            .lock()
            .expect("captures")
            .iter()
            .map(|c| HttpCaptured {
                method: c.method.clone(),
                path: c.path.clone(),
                headers: c.headers.clone(),
                body: c.body.clone(),
            })
            .collect()
    }

    fn find(&self, method: &str) -> Option<HttpCaptured> {
        self.captured()
            .into_iter()
            .find(|c| c.body["method"] == method)
    }

    async fn push_get(&self, value: &Value) {
        let frame = format!("event: message\ndata: {value}\n\n");
        let mut guard = self.get_writer.lock().await;
        let writer = guard.as_mut().expect("GET stream open");
        writer
            .write_all(frame.as_bytes())
            .await
            .expect("push GET frame");
        writer.flush().await.expect("flush GET frame");
    }

    async fn wait_get_open(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if self.get_writer.lock().await.is_some() {
                return;
            }
            assert!(Instant::now() < deadline, "mock GET stream never opened");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn http_tools(extra: bool) -> Value {
    let mut tools = vec![json!({
        "name": "echo",
        "description": "Echo text back",
        "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
    })];
    if extra {
        tools.push(json!({
            "name": "extra",
            "description": "Appears after list_changed",
            "inputSchema": {"type": "object", "properties": {}},
        }));
    }
    json!(tools)
}

async fn spawn_http_mock(init_status: u16, sse_echo: bool) -> Arc<HttpMock> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http mock");
    let addr = listener.local_addr().expect("mock addr");
    let state = Arc::new(HttpMock {
        url: format!("http://{addr}/mcp"),
        requests: Arc::new(Mutex::new(Vec::new())),
        init_status,
        sse_echo,
        init_delay_ms: std::sync::atomic::AtomicU64::new(0),
        list_delay_ms: std::sync::atomic::AtomicU64::new(0),
        echo_delay_ms: std::sync::atomic::AtomicU64::new(0),
        delete_delay_ms: std::sync::atomic::AtomicU64::new(0),
        post_delay_ms: std::sync::atomic::AtomicU64::new(0),
        sse_empty_frame: AtomicBool::new(false),
        extra_tool: Arc::new(AtomicBool::new(false)),
        get_writer: Arc::new(tokio::sync::Mutex::new(None)),
        get_eof: Arc::new(AtomicBool::new(false)),
    });
    let shared = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let conn = Arc::clone(&shared);
            tokio::spawn(async move {
                // Read request head, then content-length body.
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = (0..buf.len().saturating_sub(3))
                                .find(|&i| &buf[i..i + 4] == b"\r\n\r\n")
                            {
                                break pos + 4;
                            }
                        }
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let mut method = String::new();
                let mut path = String::new();
                let mut headers: Vec<(String, String)> = Vec::new();
                let mut content_length = 0usize;
                for (i, line) in head.lines().enumerate() {
                    if i == 0 {
                        method = line
                            .split_whitespace()
                            .next()
                            .unwrap_or_default()
                            .to_string();
                        path = line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or_default()
                            .to_string();
                    } else if let Some((k, v)) = line.split_once(':') {
                        let name = k.trim().to_ascii_lowercase();
                        let value = v.trim().to_string();
                        if name == "content-length" {
                            content_length = value.parse().unwrap_or(0);
                        }
                        headers.push((name, value));
                    }
                }
                while buf.len() < head_end + content_length {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let body_bytes = &buf[head_end..(head_end + content_length).min(buf.len())];
                let body: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                conn.requests.lock().expect("captures").push(HttpCaptured {
                    method: method.clone(),
                    path: path.clone(),
                    headers,
                    body: body.clone(),
                });

                let respond = |status: u16, ct: &str, extra: &[(&str, &str)], payload: &[u8]| {
                    let mut resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: {ct}\r\ncontent-length: {}\r\nconnection: close\r\n",
                        payload.len()
                    );
                    for (k, v) in extra {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    let mut out = resp.into_bytes();
                    out.extend_from_slice(payload);
                    out
                };

                if method == "DELETE" {
                    let delay = conn.delete_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    let _ = sock.write_all(&respond(204, "text/plain", &[], b"")).await;
                    return;
                }
                if method == "GET" {
                    let head_resp = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n: ok\n\n";
                    if sock.write_all(head_resp.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = sock.flush().await;
                    let (mut read_half, write_half) = sock.into_split();
                    *conn.get_writer.lock().await = Some(write_half);
                    let eof = Arc::clone(&conn.get_eof);
                    tokio::spawn(async move {
                        let mut b = [0u8; 1024];
                        loop {
                            match read_half.read(&mut b).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {}
                            }
                        }
                        eof.store(true, Ordering::SeqCst);
                    });
                    return;
                }
                // POST.
                let m = body["method"].as_str().unwrap_or_default().to_string();
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                let session_hdr = [("mcp-session-id", "test-session-1")];
                let json_result = |result: Value| {
                    let payload = json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string();
                    respond(200, "application/json", &session_hdr, payload.as_bytes())
                };
                if m == "initialize" {
                    let delay = conn.init_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                }
                if m == "tools/call" {
                    let delay = conn.echo_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                }
                if m == "tools/list" {
                    let delay = conn.list_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                }
                let out: Vec<u8> = if m == "initialize" {
                    if conn.init_status != 200 {
                        respond(
                            conn.init_status,
                            "text/plain",
                            &[],
                            b"mock refuses initialize",
                        )
                    } else {
                        json_result(json!({
                            "protocolVersion": "2025-11-25",
                            "capabilities": {
                                "tools": {"listChanged": true},
                                "prompts": {},
                                "resources": {},
                            },
                            "serverInfo": {"name": "httpmock", "version": "1.0.0"},
                        }))
                    }
                } else if m.is_empty() {
                    // Notification or response: 202 like the Go SDK server.
                    respond(202, "text/plain", &session_hdr, b"")
                } else if m == "ping" && id == Value::Null {
                    respond(202, "text/plain", &session_hdr, b"")
                } else if m == "ping" {
                    json_result(json!({}))
                } else if m == "tools/list" {
                    json_result(
                        json!({"tools": http_tools(conn.extra_tool.load(Ordering::SeqCst))}),
                    )
                } else if m == "tools/call" {
                    let text = body["params"]["arguments"]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    let result = json!({
                        "content": [{"type": "text", "text": text}],
                        "isError": false,
                    });
                    if conn.sse_echo {
                        let note = json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/logging/message",
                            "params": {"level": "info", "data": "working"},
                        });
                        let resp = json!({"jsonrpc": "2.0", "id": id, "result": result});
                        let empty = if conn.sse_empty_frame.load(Ordering::SeqCst) {
                            "event: message\ndata:\n\n"
                        } else {
                            ""
                        };
                        let payload = format!(
                            "event: message\ndata: {note}\n\n{empty}event: message\ndata: {resp}\n\n"
                        );
                        respond(200, "text/event-stream", &session_hdr, payload.as_bytes())
                    } else {
                        json_result(result)
                    }
                } else if m == "prompts/list" {
                    json_result(json!({"prompts": []}))
                } else if m == "resources/list" {
                    json_result(json!({"resources": []}))
                } else {
                    let payload = json!({
                        "jsonrpc": "2.0", "id": id,
                        "error": {"code": -32601, "message": format!("Method not found: {m}")},
                    })
                    .to_string();
                    respond(200, "application/json", &session_hdr, payload.as_bytes())
                };
                if method == "POST" {
                    let delay = conn.post_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                }
                let _ = sock.write_all(&out).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    state
}

fn http_snapshot(mock: &HttpMock, headers: &Value) -> ConfigSnapshot {
    ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": mock.url,
                "headers": headers,
                "timeout": 5,
            }
        }
    }))
}

async fn wait_requests(
    mock: &HttpMock,
    pred: impl Fn(&HttpCaptured) -> bool,
    what: &str,
) -> HttpCaptured {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(found) = mock.captured().into_iter().find(|c| pred(c)) {
            return found;
        }
        assert!(Instant::now() < deadline, "mock never observed {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn mcp_http_initialize_json_and_echo_headers() {
    // SAFETY: unique var name for this test.
    unsafe { std::env::set_var("CRUSH_MCP_HTTP_TEST_TOKEN", "tok-42") };
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(
        &mock,
        &json!({
            "Authorization": "Bearer ${CRUSH_MCP_HTTP_TEST_TOKEN}",
            "X-Empty": "$CRUSH_MCP_HTTP_TEST_MISSING_XYZ",
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    let token = CancellationToken::new();
    let result = manager
        .call_tool("remote", "echo", &json!({"text": "hello http"}), &token)
        .await
        .expect("http echo call");
    assert_eq!(result.content, "hello http");

    // initialize carried neither session id nor protocol version;
    // config headers expanded (Authorization) on every request.
    let init = mock.find("initialize").expect("initialize POST");
    assert!(
        init.header("mcp-session-id").is_none(),
        "init headers: {:?}",
        init.headers
    );
    assert!(
        init.header("mcp-protocol-version").is_none(),
        "init headers: {:?}",
        init.headers
    );
    assert_eq!(init.header("authorization"), Some("Bearer tok-42"));
    assert!(
        init.header("x-empty").is_none(),
        "empty header omitted: {:?}",
        init.headers
    );
    assert_eq!(
        init.header("accept"),
        Some("application/json, text/event-stream")
    );
    assert_eq!(init.header("content-type"), Some("application/json"));

    // 2nd+ requests echo session id + negotiated protocol version.
    let tools_list = wait_requests(&mock, |c| c.body["method"] == "tools/list", "tools/list").await;
    assert_eq!(
        tools_list.header("mcp-session-id"),
        Some("test-session-1"),
        "tools/list headers: {:?}",
        tools_list.headers
    );
    assert_eq!(
        tools_list.header("mcp-protocol-version"),
        Some("2025-11-25"),
        "tools/list headers: {:?}",
        tools_list.headers
    );
    let get = wait_requests(&mock, |c| c.method == "GET", "standalone GET").await;
    assert_eq!(get.header("mcp-session-id"), Some("test-session-1"));
    assert_eq!(get.header("mcp-protocol-version"), Some("2025-11-25"));
    assert_eq!(get.header("accept"), Some("text/event-stream"));

    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_sse_post_response_interleaved_notification() {
    let mock = spawn_http_mock(200, true).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let mut rx = manager
        .subscribe_notifications("remote")
        .expect("subscription");

    let token = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({"text": "sse hello"}), &token),
    )
    .await
    .expect("sse call must not hang")
    .expect("sse echo call");
    assert_eq!(result.content, "sse hello");

    let note = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("interleaved notification arrives")
        .expect("open");
    assert_eq!(
        note["method"], "notifications/logging/message",
        "note: {note}"
    );
    assert_eq!(note["params"]["data"], "working");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_get_stream_list_changed_refreshes_tools() {
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let names: Vec<String> = manager
        .tools("remote")
        .iter()
        .map(|t| t.name.clone())
        .collect();
    assert_eq!(names, vec!["echo".to_string()]);

    // Supervisor-style watcher: list_changed -> list_tools refresh.
    let watcher_manager = manager.clone();
    let mut rx = manager
        .subscribe_notifications("remote")
        .expect("subscription");
    let watcher = tokio::spawn(async move {
        while let Ok(note) = rx.recv().await {
            if note["method"] == "notifications/tools/list_changed" {
                let token = CancellationToken::new();
                let _ = watcher_manager.list_tools("remote", &token).await;
            }
        }
    });

    mock.wait_get_open().await;
    mock.extra_tool.store(true, Ordering::SeqCst);
    mock.push_get(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
        "params": {},
    }))
    .await;

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let names: Vec<String> = manager
            .tools("remote")
            .iter()
            .map(|t| t.name.clone())
            .collect();
        if names.iter().any(|n| n == "extra") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "defs never refreshed via GET stream: {names:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Same session: exactly one initialize, still Ready.
    let inits = mock
        .captured()
        .iter()
        .filter(|c| c.body["method"] == "initialize")
        .count();
    assert_eq!(inits, 1, "refresh reused the session");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    watcher.abort();
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_get_stream_server_ping_answered_by_post() {
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    mock.wait_get_open().await;
    mock.push_get(&json!({
        "jsonrpc": "2.0",
        "id": 77,
        "method": "ping",
        "params": {},
    }))
    .await;

    // The reply arrives as a POSTed JSON-RPC response (id 77, result).
    let reply = wait_requests(
        &mock,
        |c| {
            c.method == "POST"
                && c.body.get("id") == Some(&json!(77))
                && c.body.get("result").is_some()
        },
        "ping reply POST",
    )
    .await;
    assert!(
        reply.body.get("method").is_none(),
        "reply is a response: {}",
        reply.body
    );
    assert_eq!(reply.header("mcp-session-id"), Some("test-session-1"));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_teardown_sends_delete_and_cancels_get() {
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    mock.wait_get_open().await;

    manager.shutdown_all(Duration::from_secs(2)).await;

    let delete = wait_requests(&mock, |c| c.method == "DELETE", "DELETE teardown").await;
    assert_eq!(
        delete.header("mcp-session-id"),
        Some("test-session-1"),
        "DELETE headers: {:?}",
        delete.headers
    );
    assert_eq!(delete.header("mcp-protocol-version"), Some("2025-11-25"));

    let deadline = Instant::now() + Duration::from_secs(5);
    while !mock.get_eof.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "GET stream was not cancelled on teardown"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn mcp_http_initialize_500_fails_cleanly() {
    let mock = spawn_http_mock(500, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(err_text.contains("500"), "500 named in failure: {err_text}");

    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({}), &token),
    )
    .await
    .expect("call must not hang")
    .expect_err("500 server must not be callable");
    assert!(!err.to_string().is_empty());
    let inits = mock
        .captured()
        .iter()
        .filter(|c| c.body["method"] == "initialize")
        .count();
    assert!(
        inits <= 2,
        "no retry storm on 500 initialize: {inits} attempts"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_initialize_401_fails_cleanly() {
    let mock = spawn_http_mock(401, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(err_text.contains("401"), "401 named in failure: {err_text}");

    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({}), &token),
    )
    .await
    .expect("call must not hang")
    .expect_err("401 server must not be callable");
    assert!(!err.to_string().is_empty());
    let inits = mock
        .captured()
        .iter()
        .filter(|c| c.body["method"] == "initialize")
        .count();
    assert!(
        inits <= 2,
        "no retry storm on 401 initialize: {inits} attempts"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

// --- Fix round 1 (sync DELETE, POST timeout scoping, URL expansion) ---

#[tokio::test]
async fn mcp_http_sync_teardown_sends_delete() {
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let token = CancellationToken::new();
    let result = manager
        .call_tool("remote", "echo", &json!({"text": "sync"}), &token)
        .await
        .expect("echo");
    assert_eq!(result.content, "sync");

    // Plain-thread teardown path (workspace delete / process exit):
    // DELETE must still be sent with the session id.
    manager.terminate_all_sync(Duration::from_secs(3));
    let delete = wait_requests(&mock, |c| c.method == "DELETE", "sync DELETE teardown").await;
    assert_eq!(
        delete.header("mcp-session-id"),
        Some("test-session-1"),
        "DELETE headers: {:?}",
        delete.headers
    );
    assert_eq!(delete.header("mcp-protocol-version"), Some("2025-11-25"));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_sync_teardown_delete_bounded_by_caller_budget() {
    let mock = spawn_http_mock(200, false).await;
    mock.delete_delay_ms.store(3000, Ordering::SeqCst);
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    // Caller budget (300ms) wins over the DELETE const and over the
    // async path's 500ms floor: teardown returns within the bound
    // even though the mock delays its DELETE response by 3s.
    let started = Instant::now();
    manager.terminate_all_sync(Duration::from_millis(300));
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(1500),
        "sync teardown exceeded caller budget: {elapsed:?}"
    );
    let delete = wait_requests(&mock, |c| c.method == "DELETE", "delayed DELETE recorded").await;
    assert_eq!(delete.header("mcp-session-id"), Some("test-session-1"));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_slow_echo_completes_beyond_handshake_bound() {
    let mock = spawn_http_mock(200, false).await;
    mock.echo_delay_ms.store(1200, Ordering::SeqCst);
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    // Handshake-class bound 300ms: initialize/ping are instant on
    // the mock, but the 1.2s-delayed JSON echo must NOT be cut.
    manager.set_http_handshake_timeout(Duration::from_millis(300));
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    let token = CancellationToken::new();
    let started = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(6),
        manager.call_tool("remote", "echo", &json!({"text": "slow echo"}), &token),
    )
    .await
    .expect("slow echo must not hang")
    .expect("slow echo completes past handshake bound");
    assert_eq!(result.content, "slow echo");
    assert!(
        started.elapsed() >= Duration::from_millis(1000),
        "echo really was delayed: {:?}",
        started.elapsed()
    );
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "session survives slow echo"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_slow_initialize_fails_within_handshake_bound() {
    let mock = spawn_http_mock(200, false).await;
    mock.init_delay_ms.store(3000, Ordering::SeqCst);
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_millis(300));
    let started = Instant::now();
    manager.start_all(&snap).await;
    let elapsed = started.elapsed();
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    assert!(
        elapsed < Duration::from_millis(2500),
        "slow initialize bounded by handshake timeout: {elapsed:?}"
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("http post timed out"),
        "handshake bound named: {err_text}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_stalled_tools_list_fails_connect_within_init_budget() {
    // Connect-phase list calls carry the session timeout on the
    // WRITE phase too: a server stalling tools/list headers
    // past the init budget fails the connect inside the bound
    // (start_lock freed — disable completes promptly after).
    let mock = spawn_http_mock(200, false).await;
    mock.list_delay_ms.store(4000, Ordering::SeqCst);
    // Per-config request timeout (1s) drives the connect-phase
    // list call timeout; the write phase races it.
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": mock.url,
                "headers": {},
                "timeout": 1,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    let started = Instant::now();
    manager.start_all(&snap).await;
    let elapsed = started.elapsed();
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    assert!(
        elapsed < Duration::from_millis(2500),
        "stalled tools/list bounded by init budget: {elapsed:?}"
    );
    let disable_started = Instant::now();
    manager.disable_single("remote").await;
    assert!(
        disable_started.elapsed() < Duration::from_millis(2500),
        "disable after stalled connect is prompt (start_lock freed): {:?}",
        disable_started.elapsed()
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_url_env_expansion_connects() {
    let mock = spawn_http_mock(200, false).await;
    let addr = mock
        .url
        .trim_start_matches("http://")
        .trim_end_matches("/mcp")
        .to_string();
    // SAFETY: unique var name for this test.
    unsafe { std::env::set_var("CRUSH_MCP_HTTP_MOCK_ADDR", &addr) };
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": "http://${CRUSH_MCP_HTTP_MOCK_ADDR}/mcp",
                "timeout": 5,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let token = CancellationToken::new();
    let result = manager
        .call_tool("remote", "echo", &json!({"text": "expanded"}), &token)
        .await
        .expect("echo via expanded url");
    assert_eq!(result.content, "expanded");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_url_expansion_error_fails_cleanly() {
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": "http://${CRUSH_MCP_HTTP_MISSING_URL_XYZ:?need the url set}/mcp",
                "timeout": 5,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("need the url set"),
        "strict expansion error named: {err_text}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_sse_empty_data_frame_skipped() {
    let mock = spawn_http_mock(200, true).await;
    mock.sse_empty_frame.store(true, Ordering::SeqCst);
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let mut rx = manager
        .subscribe_notifications("remote")
        .expect("subscription");

    let token = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({"text": "empty frame"}), &token),
    )
    .await
    .expect("call with empty SSE frame must not hang")
    .expect("call completes past empty frame");
    assert_eq!(result.content, "empty frame");
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "empty frame did not fail the session"
    );
    let note = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("notification arrives")
        .expect("open");
    assert_eq!(note["method"], "notifications/logging/message");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

// --- Legacy SSE transport mock (Task 2) ---
//
// Loopback server speaking the 2024-11-05 SSE transport: GET opens
// the stream and announces a relative endpoint
// (`event: endpoint`, data `/messages?sessionid=abc123`); POSTs to
// that endpoint get 202 and their JSON-RPC responses are pushed as
// `event: message` frames on the GET stream.

#[derive(Clone, Copy, PartialEq)]
enum SseMockMode {
    Normal,
    BadFirstEvent,
    BadEndpointUrl,
}

struct SseMock {
    url: String,
    requests: Arc<Mutex<Vec<HttpCaptured>>>,
    mode: SseMockMode,
    post_status: std::sync::atomic::AtomicU64,
    /// Delay (ms) before writing the GET head + endpoint frame.
    endpoint_delay_ms: std::sync::atomic::AtomicU64,
    /// Delay (ms) before writing a POST response head.
    post_delay_ms: std::sync::atomic::AtomicU64,
    extra_tool: Arc<AtomicBool>,
    get_writer: Arc<tokio::sync::Mutex<Option<tokio::net::tcp::OwnedWriteHalf>>>,
    get_eof: Arc<AtomicBool>,
}

impl SseMock {
    fn captured(&self) -> Vec<HttpCaptured> {
        self.requests
            .lock()
            .expect("captures")
            .iter()
            .map(|c| HttpCaptured {
                method: c.method.clone(),
                path: c.path.clone(),
                headers: c.headers.clone(),
                body: c.body.clone(),
            })
            .collect()
    }

    /// Drops the GET writer half (server-side stream close).
    async fn close_get(&self) {
        let writer = self.get_writer.lock().await.take();
        drop(writer);
    }

    async fn push_frame(&self, frame: &str) {
        let mut guard = self.get_writer.lock().await;
        let writer = guard.as_mut().expect("GET stream open");
        writer
            .write_all(frame.as_bytes())
            .await
            .expect("push frame");
        writer.flush().await.expect("flush frame");
    }

    async fn push_value(&self, value: &Value) {
        self.push_frame(&format!("event: message\ndata: {value}\n\n"))
            .await;
    }

    async fn wait_get_open(&self) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if self.get_writer.lock().await.is_some() {
                return;
            }
            assert!(Instant::now() < deadline, "mock SSE GET never opened");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

async fn wait_sse_requests(
    mock: &SseMock,
    pred: impl Fn(&HttpCaptured) -> bool,
    what: &str,
) -> HttpCaptured {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(found) = mock.captured().into_iter().find(|c| pred(c)) {
            return found;
        }
        assert!(Instant::now() < deadline, "sse mock never observed {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn spawn_sse_mock(mode: SseMockMode) -> Arc<SseMock> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind sse mock");
    let addr = listener.local_addr().expect("mock addr");
    let state = Arc::new(SseMock {
        url: format!("http://{addr}/sse"),
        requests: Arc::new(Mutex::new(Vec::new())),
        mode,
        post_status: std::sync::atomic::AtomicU64::new(202),
        endpoint_delay_ms: std::sync::atomic::AtomicU64::new(0),
        post_delay_ms: std::sync::atomic::AtomicU64::new(0),
        extra_tool: Arc::new(AtomicBool::new(false)),
        get_writer: Arc::new(tokio::sync::Mutex::new(None)),
        get_eof: Arc::new(AtomicBool::new(false)),
    });
    let shared = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let conn = Arc::clone(&shared);
            tokio::spawn(async move {
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = (0..buf.len().saturating_sub(3))
                                .find(|&i| &buf[i..i + 4] == b"\r\n\r\n")
                            {
                                break pos + 4;
                            }
                        }
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let mut method = String::new();
                let mut path = String::new();
                let mut headers: Vec<(String, String)> = Vec::new();
                let mut content_length = 0usize;
                for (i, line) in head.lines().enumerate() {
                    if i == 0 {
                        method = line
                            .split_whitespace()
                            .next()
                            .unwrap_or_default()
                            .to_string();
                        path = line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or_default()
                            .to_string();
                    } else if let Some((k, v)) = line.split_once(':') {
                        let name = k.trim().to_ascii_lowercase();
                        let value = v.trim().to_string();
                        if name == "content-length" {
                            content_length = value.parse().unwrap_or(0);
                        }
                        headers.push((name, value));
                    }
                }
                while buf.len() < head_end + content_length {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let body_bytes = &buf[head_end..(head_end + content_length).min(buf.len())];
                let body: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
                conn.requests.lock().expect("captures").push(HttpCaptured {
                    method: method.clone(),
                    path: path.clone(),
                    headers,
                    body: body.clone(),
                });

                if method == "GET" {
                    // Split + EOF watcher BEFORE the endpoint delay
                    // so a client disconnect during the wait is
                    // observable immediately.
                    let (mut read_half, mut write_half) = sock.into_split();
                    let eof = Arc::clone(&conn.get_eof);
                    tokio::spawn(async move {
                        let mut b = [0u8; 1024];
                        loop {
                            match read_half.read(&mut b).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {}
                            }
                        }
                        eof.store(true, Ordering::SeqCst);
                    });
                    let delay = conn.endpoint_delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    let first = match conn.mode {
                        SseMockMode::BadFirstEvent => {
                            "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/x\",\"params\":{}}\n\n"
                        }
                        SseMockMode::BadEndpointUrl => "event: endpoint\ndata: http://[::1\n\n",
                        SseMockMode::Normal => {
                            "event: endpoint\ndata: /messages?sessionid=abc123\n\n"
                        }
                    };
                    let head_resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n{first}"
                    );
                    if write_half.write_all(head_resp.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = write_half.flush().await;
                    *conn.get_writer.lock().await = Some(write_half);
                    return;
                }

                // POST to the announced endpoint.
                let delay = conn.post_delay_ms.load(Ordering::SeqCst);
                if delay > 0 {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
                let status = conn.post_status.load(Ordering::SeqCst) as u16;
                let resp_head = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: text/plain\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                );
                let _ = sock.write_all(resp_head.as_bytes()).await;
                let _ = sock.shutdown().await;
                if status != 202 {
                    return;
                }
                let m = body["method"].as_str().unwrap_or_default().to_string();
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                if m.is_empty() || id == Value::Null {
                    return; // notification/response: no reply frame
                }
                let result: Value = match m.as_str() {
                    "initialize" => json!({
                        "protocolVersion": "2025-11-25",
                        "capabilities": {
                            "tools": {"listChanged": true},
                            "prompts": {},
                            "resources": {},
                        },
                        "serverInfo": {"name": "ssemock", "version": "1.0.0"},
                    }),
                    "tools/list" => json!({
                        "tools": http_tools(conn.extra_tool.load(Ordering::SeqCst))
                    }),
                    "tools/call" => json!({
                        "content": [{
                            "type": "text",
                            "text": body["params"]["arguments"]["text"].as_str().unwrap_or_default(),
                        }],
                        "isError": false,
                    }),
                    "ping" => json!({}),
                    "prompts/list" => json!({"prompts": []}),
                    "resources/list" => json!({"resources": []}),
                    _ => json!({}),
                };
                conn.push_value(&json!({"jsonrpc": "2.0", "id": id, "result": result}))
                    .await;
            });
        }
    });
    state
}

fn sse_snapshot(mock: &SseMock, headers: &Value) -> ConfigSnapshot {
    ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "headers": headers,
                "timeout": 5,
            }
        }
    }))
}

#[tokio::test]
async fn mcp_sse_endpoint_relative_and_echo_call() {
    // SAFETY: unique var name for this test.
    unsafe { std::env::set_var("CRUSH_MCP_SSE_TEST_TOKEN", "tok-sse") };
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    let snap = sse_snapshot(
        &mock,
        &json!({"Authorization": "Bearer ${CRUSH_MCP_SSE_TEST_TOKEN}"}),
    );
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    let token = CancellationToken::new();
    let result = manager
        .call_tool("remote", "echo", &json!({"text": "hello sse"}), &token)
        .await
        .expect("sse echo call");
    assert_eq!(result.content, "hello sse");

    // GET carried config headers + SSE accept.
    let get = wait_sse_requests(&mock, |c| c.method == "GET", "GET stream").await;
    assert_eq!(
        get.header("authorization"),
        Some("Bearer tok-sse"),
        "GET headers: {:?}",
        get.headers
    );
    assert_eq!(get.header("accept"), Some("text/event-stream"));

    // POSTs went to the announced endpoint resolved against the
    // configured URL, carrying config headers + JSON content type.
    let init = wait_sse_requests(
        &mock,
        |c| c.body["method"] == "initialize",
        "initialize POST",
    )
    .await;
    assert_eq!(
        init.path, "/messages?sessionid=abc123",
        "POSTs go to the announced endpoint (relative resolved against configured URL)"
    );
    assert_eq!(
        init.header("authorization"),
        Some("Bearer tok-sse"),
        "POST headers: {:?}",
        init.headers
    );
    assert_eq!(init.header("content-type"), Some("application/json"));
    let captured = mock.captured();
    for post in captured.iter().filter(|c| c.method == "POST") {
        assert_eq!(
            post.header("authorization"),
            Some("Bearer tok-sse"),
            "POST headers: {:?}",
            post.headers
        );
    }
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_sse_get_notification_list_changed_refreshes() {
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    let names: Vec<String> = manager
        .tools("remote")
        .iter()
        .map(|t| t.name.clone())
        .collect();
    assert_eq!(names, vec!["echo".to_string()]);

    let watcher_manager = manager.clone();
    let mut rx = manager
        .subscribe_notifications("remote")
        .expect("subscription");
    let watcher = tokio::spawn(async move {
        while let Ok(note) = rx.recv().await {
            if note["method"] == "notifications/tools/list_changed" {
                let token = CancellationToken::new();
                let _ = watcher_manager.list_tools("remote", &token).await;
            }
        }
    });

    mock.wait_get_open().await;
    mock.extra_tool.store(true, Ordering::SeqCst);
    mock.push_value(&json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
        "params": {},
    }))
    .await;

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let names: Vec<String> = manager
            .tools("remote")
            .iter()
            .map(|t| t.name.clone())
            .collect();
        if names.iter().any(|n| n == "extra") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "defs never refreshed over SSE: {names:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Same session: exactly one GET stream, still Ready.
    let gets = mock.captured().iter().filter(|c| c.method == "GET").count();
    assert_eq!(gets, 1, "refresh reused the SSE stream");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    watcher.abort();
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_sse_teardown_cancels_get_stream() {
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    mock.wait_get_open().await;
    let token = CancellationToken::new();
    let result = manager
        .call_tool("remote", "echo", &json!({"text": "bye"}), &token)
        .await
        .expect("echo");
    assert_eq!(result.content, "bye");
    let posts_before = mock
        .captured()
        .iter()
        .filter(|c| c.method == "POST")
        .count();

    let started = Instant::now();
    manager.shutdown_all(Duration::from_secs(2)).await;
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "teardown bounded: {:?}",
        started.elapsed()
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while !mock.get_eof.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "GET stream was not cancelled on teardown"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let posts_after = mock
        .captured()
        .iter()
        .filter(|c| c.method == "POST")
        .count();
    assert_eq!(posts_before, posts_after, "no POSTs after teardown");
    let deletes = mock
        .captured()
        .iter()
        .filter(|c| c.method == "DELETE")
        .count();
    assert_eq!(deletes, 0, "legacy SSE has no DELETE");
}

#[tokio::test]
async fn mcp_sse_malformed_first_event_fails_cleanly() {
    let mock = spawn_sse_mock(SseMockMode::BadFirstEvent).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    let started = Instant::now();
    manager.start_all(&snap).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "no hang on malformed first event"
    );
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("missing endpoint"),
        "endpoint error named: {err_text}"
    );
    // A follow-up call errors cleanly rather than hanging.
    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({}), &token),
    )
    .await
    .expect("call must not hang")
    .expect_err("malformed-endpoint server must not be callable");
    assert!(!err.to_string().is_empty());
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_sse_bad_endpoint_url_fails_cleanly() {
    let mock = spawn_sse_mock(SseMockMode::BadEndpointUrl).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("missing endpoint"),
        "endpoint error named: {err_text}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_sse_post_non202_fails_cleanly() {
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    mock.post_status.store(500, Ordering::SeqCst);
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("failed to write"),
        "POST failure named: {err_text}"
    );
    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        manager.call_tool("remote", "echo", &json!({}), &token),
    )
    .await
    .expect("call must not hang")
    .expect_err("500-POST server must not be callable");
    assert!(!err.to_string().is_empty());
    let inits = mock
        .captured()
        .iter()
        .filter(|c| c.body["method"] == "initialize")
        .count();
    assert!(inits <= 2, "no retry storm on POST 500: {inits} attempts");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

// --- Fix round 1 (cancellable SSE spawn, send cancel race, minors) ---

#[tokio::test]
async fn mcp_sse_teardown_during_endpoint_wait_cancels_get() {
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_secs(30));
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    // Server closes the stream: session fails, next call renews.
    mock.close_get().await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while manager.state("remote") != Some(McpState::Failed) {
        assert!(
            Instant::now() < deadline,
            "session never failed after stream close"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Renew connect now blocks in the endpoint wait (4s delay).
    mock.endpoint_delay_ms.store(4000, Ordering::SeqCst);
    mock.get_eof.store(false, Ordering::SeqCst);
    let token = CancellationToken::new();
    let call_manager = manager.clone();
    let call_token = token.clone();
    let call = tokio::spawn(async move {
        call_manager
            .call_tool("remote", "echo", &json!({"text": "x"}), &call_token)
            .await
    });
    // Wait until the renew GET is recorded (connect in flight).
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let gets = mock.captured().iter().filter(|c| c.method == "GET").count();
        if gets >= 2 {
            break;
        }
        assert!(Instant::now() < deadline, "renew GET never opened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let posts_before = mock
        .captured()
        .iter()
        .filter(|c| c.method == "POST")
        .count();

    // Disable during the endpoint wait: must cancel promptly.
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(2), manager.disable_single("remote"))
        .await
        .expect("disable_single must return promptly during endpoint wait");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "disable bounded: {:?}",
        started.elapsed()
    );

    // GET stream closed at the mock promptly (not after the 4s delay).
    let deadline = Instant::now() + Duration::from_millis(1500);
    while !mock.get_eof.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "GET stream not cancelled promptly after disable"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Disabled),
        "no resurrection: {:?}",
        manager.server_state("remote")
    );

    let call_result = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .expect("renew call settles promptly")
        .expect("call task");
    assert!(
        call_result.is_err(),
        "renew call must error after disable: {call_result:?}"
    );
    let posts_after = mock
        .captured()
        .iter()
        .filter(|c| c.method == "POST")
        .count();
    assert_eq!(posts_before, posts_after, "no POST from the stale connect");
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Disabled),
        "still Disabled after settle"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_sse_send_cancelled_by_teardown() {
    let mock = spawn_sse_mock(SseMockMode::Normal).await;
    let snap = sse_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_secs(10));
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    // Gate every POST response head for 4s; the call's ping POST
    // will be in flight when teardown lands.
    mock.post_delay_ms.store(4000, Ordering::SeqCst);
    let token = CancellationToken::new();
    let call_manager = manager.clone();
    let call_token = token.clone();
    let call = tokio::spawn(async move {
        call_manager
            .call_tool("remote", "echo", &json!({"text": "gated"}), &call_token)
            .await
    });
    // Wait until the ping POST is recorded (send in flight).
    let _ = wait_sse_requests(
        &mock,
        |c| c.method == "POST" && c.body["method"] == "ping",
        "gated ping POST",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    manager.shutdown_all(Duration::from_secs(2)).await;
    let call_result = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .expect("gated call must settle promptly after teardown")
        .expect("call task");
    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "teardown+settle bounded: {:?}",
        started.elapsed()
    );
    assert!(
        call_result.is_err(),
        "gated call must not complete after teardown: {call_result:?}"
    );
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Closed),
        "state: {:?}",
        manager.server_state("remote")
    );
}

#[tokio::test]
async fn mcp_http_send_cancelled_by_teardown() {
    let mock = spawn_http_mock(200, false).await;
    let snap = http_snapshot(&mock, &json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_secs(10));
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    mock.post_delay_ms.store(4000, Ordering::SeqCst);

    // Gate POST response heads; call's ping is in flight at teardown.
    let token = CancellationToken::new();
    let call_manager = manager.clone();
    let call_token = token.clone();
    let call = tokio::spawn(async move {
        call_manager
            .call_tool("remote", "echo", &json!({"text": "gated"}), &call_token)
            .await
    });
    let _ = wait_requests(
        &mock,
        |c| c.method == "POST" && c.body["method"] == "ping",
        "gated ping POST",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    manager.shutdown_all(Duration::from_secs(2)).await;
    let call_result = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .expect("gated call must settle promptly after teardown")
        .expect("call task");
    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "teardown+settle bounded: {:?}",
        started.elapsed()
    );
    assert!(
        call_result.is_err(),
        "gated call must not complete after teardown: {call_result:?}"
    );
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Closed),
        "state: {:?}",
        manager.server_state("remote")
    );
}

#[tokio::test]
async fn mcp_sse_empty_url_precedes_header_error() {
    // URL expands to empty; the bad header var would also fail.
    // The empty-URL error must win (Go construction order).
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": "$CRUSH_MCP_SSE_EMPTY_URL_XYZ",
                "headers": {"X-Bad": "${CRUSH_MCP_SSE_MISSING_HDR_XYZ:?need header set}"},
                "timeout": 5,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("mcp sse config requires a non-empty 'url' field"),
        "empty-url error wins: {err_text}"
    );
    assert!(
        !err_text.contains("need header set"),
        "header error must not surface first: {err_text}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_http_empty_url_precedes_header_error() {
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "http",
                "url": "$CRUSH_MCP_HTTP_EMPTY_URL_XYZ",
                "headers": {"X-Bad": "${CRUSH_MCP_HTTP_MISSING_HDR_XYZ:?need header set}"},
                "timeout": 5,
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "state: {:?}",
        manager.server_state("remote")
    );
    let err_text = manager
        .server_state("remote")
        .and_then(|s| s.error)
        .unwrap_or_default();
    assert!(
        err_text.contains("mcp http config requires a non-empty 'url' field"),
        "empty-url error wins: {err_text}"
    );
    assert!(
        !err_text.contains("need header set"),
        "header error must not surface first: {err_text}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

// --- MCP OAuth mock (Task 3) ---
//
// One loopback server speaking protected-resource metadata, AS
// metadata, dynamic registration, the authorize redirect, the token
// endpoint (code exchange + refresh grants), and a bearer-gated MCP
// endpoint. Captures every request for form/header assertions.

#[derive(Debug, Default, Clone)]
struct OAuthCaptured {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl OAuthCaptured {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn bearer(&self) -> Option<&str> {
        self.header("authorization")
    }

    fn path_only(&self) -> &str {
        self.path.split('?').next().unwrap_or(&self.path)
    }

    fn query_pairs(&self) -> Vec<(String, String)> {
        let query = self.path.split_once('?').map(|(_, q)| q).unwrap_or("");
        parse_form_pairs(query)
    }

    fn query_get(&self, key: &str) -> String {
        form_lookup(&self.query_pairs(), key)
    }

    fn form_pairs(&self) -> Vec<(String, String)> {
        parse_form_pairs(&self.body)
    }

    fn form_get(&self, key: &str) -> String {
        form_lookup(&self.form_pairs(), key)
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                match u8::from_str_radix(hex, 16) {
                    Ok(v) => {
                        out.push(v);
                        i += 3;
                    }
                    Err(_) => {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_form_pairs(s: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in s.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((percent_decode(k), percent_decode(v)));
    }
    out
}

fn form_lookup(pairs: &[(String, String)], key: &str) -> String {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

struct OAuthMock {
    base: String,
    url: String,
    captured: Arc<Mutex<Vec<OAuthCaptured>>>,
    accepted: Arc<Mutex<Vec<String>>>,
    /// Tokens the mock refuses even though accepted (revocation
    /// tests remove authorization without losing the ability to
    /// re-allow by clearing the rejection mid-flight).
    rejected: Arc<Mutex<Vec<String>>>,
    always_401: AtomicBool,
    invalid_grant_refresh: AtomicBool,
    sse_mode: AtomicBool,
    /// Token responses omit `expires_in` entirely (C2).
    omit_expires_in: AtomicBool,
    /// Token endpoint rejects Basic-auth attempts with 400
    /// `invalid_client` (I8 probe-retry).
    reject_basic_auth: AtomicBool,
    /// 401 challenges omit `resource_metadata` (discovery must
    /// derive the PRM URL from the server URL, I7).
    bare_challenge: AtomicBool,
    /// Path-inserted PRM answers with a mismatched `resource`, so
    /// discovery falls through to the root PRM candidate (I7).
    path_prm_wrong_resource: AtomicBool,
    /// Delay before the SSE `endpoint` event is written (I2).
    sse_endpoint_delay_ms: AtomicU64,
    sse_get_writer: Arc<tokio::sync::Mutex<Option<tokio::net::tcp::OwnedWriteHalf>>>,
}

impl OAuthMock {
    fn captured(&self) -> Vec<OAuthCaptured> {
        self.captured.lock().expect("captures").clone()
    }

    fn hits(&self, path_only: &str) -> usize {
        self.captured()
            .iter()
            .filter(|c| c.path_only() == path_only)
            .count()
    }

    fn find_all(&self, path_only: &str) -> Vec<OAuthCaptured> {
        self.captured()
            .into_iter()
            .filter(|c| c.path_only() == path_only)
            .collect()
    }

    fn mcp_posts(&self) -> Vec<OAuthCaptured> {
        self.captured()
            .into_iter()
            .filter(|c| c.method == "POST" && c.path_only() == "/mcp")
            .collect()
    }

    /// A bearer is accepted when listed and not currently rejected.
    fn token_accepted(&self, bearer: &str) -> bool {
        self.accepted
            .lock()
            .expect("accepted")
            .iter()
            .any(|t| t == bearer)
            && !self
                .rejected
                .lock()
                .expect("rejected")
                .iter()
                .any(|t| t == bearer)
    }

    fn reject_token(&self, token: &str) {
        self.rejected
            .lock()
            .expect("rejected")
            .push(token.to_string());
    }

    fn allow_token(&self, token: &str) {
        self.rejected
            .lock()
            .expect("rejected")
            .retain(|t| t != token);
    }

    /// 401 challenge header; with `bare_challenge` the
    /// `resource_metadata` param is omitted (I7) and `extra`
    /// (e.g. scope) is appended when given.
    fn challenge(&self, extra: &str) -> String {
        if self.bare_challenge.load(Ordering::SeqCst) {
            if extra.is_empty() {
                "Bearer".to_string()
            } else {
                format!("Bearer {extra}")
            }
        } else if extra.is_empty() {
            format!(
                "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/mcp\"",
                self.base
            )
        } else {
            format!(
                "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/mcp\", {extra}",
                self.base
            )
        }
    }
}

async fn spawn_oauth_mock() -> Arc<OAuthMock> {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind oauth mock");
    let addr = listener.local_addr().expect("oauth mock addr");
    let base = format!("http://{addr}");
    let state = Arc::new(OAuthMock {
        url: format!("{base}/mcp"),
        base,
        captured: Arc::new(Mutex::new(Vec::new())),
        accepted: Arc::new(Mutex::new(Vec::new())),
        rejected: Arc::new(Mutex::new(Vec::new())),
        always_401: AtomicBool::new(false),
        invalid_grant_refresh: AtomicBool::new(false),
        sse_mode: AtomicBool::new(false),
        omit_expires_in: AtomicBool::new(false),
        reject_basic_auth: AtomicBool::new(false),
        bare_challenge: AtomicBool::new(false),
        path_prm_wrong_resource: AtomicBool::new(false),
        sse_endpoint_delay_ms: AtomicU64::new(0),
        sse_get_writer: Arc::new(tokio::sync::Mutex::new(None)),
    });
    let shared = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let conn = Arc::clone(&shared);
            tokio::spawn(async move {
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                let head_end = loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = (0..buf.len().saturating_sub(3))
                                .find(|&i| &buf[i..i + 4] == b"\r\n\r\n")
                            {
                                break pos + 4;
                            }
                        }
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let mut method = String::new();
                let mut path = String::new();
                let mut headers: Vec<(String, String)> = Vec::new();
                let mut content_length = 0usize;
                for (i, line) in head.lines().enumerate() {
                    if i == 0 {
                        method = line
                            .split_whitespace()
                            .next()
                            .unwrap_or_default()
                            .to_string();
                        path = line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or_default()
                            .to_string();
                    } else if let Some((k, v)) = line.split_once(':') {
                        let name = k.trim().to_ascii_lowercase();
                        let value = v.trim().to_string();
                        if name == "content-length" {
                            content_length = value.parse().unwrap_or(0);
                        }
                        headers.push((name, value));
                    }
                }
                while buf.len() < head_end + content_length {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let body = String::from_utf8_lossy(
                    &buf[head_end..(head_end + content_length).min(buf.len())],
                )
                .into_owned();
                let captured = OAuthCaptured {
                    method: method.clone(),
                    path: path.clone(),
                    headers,
                    body: body.clone(),
                };
                conn.captured
                    .lock()
                    .expect("captures")
                    .push(captured.clone());
                let base = conn.base.clone();
                let path_only = captured.path_only().to_string();
                if path_only == "/mcp" && method == "GET" && conn.sse_mode.load(Ordering::SeqCst) {
                    let bearer = captured
                        .bearer()
                        .unwrap_or_default()
                        .strip_prefix("Bearer ")
                        .unwrap_or_default()
                        .to_string();
                    if conn.always_401.load(Ordering::SeqCst) || !conn.token_accepted(&bearer) {
                        let challenge = conn.challenge("");
                        let out = format!(
                            "HTTP/1.1 401 X\r\ncontent-type: text/plain\r\ncontent-length: 12\r\nwww-authenticate: {challenge}\r\nconnection: close\r\n\r\nunauthorized"
                        );
                        let _ = sock.write_all(out.as_bytes()).await;
                        return;
                    }
                    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n";
                    if sock.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    let _ = sock.flush().await;
                    let (mut read_half, mut write_half) = sock.into_split();
                    let endpoint_delay_ms = conn.sse_endpoint_delay_ms.load(Ordering::SeqCst);
                    if endpoint_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(endpoint_delay_ms)).await;
                    }
                    if write_half
                        .write_all(b"event: endpoint\ndata: /mcp\n\n")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = write_half.flush().await;
                    *conn.sse_get_writer.lock().await = Some(write_half);
                    tokio::spawn(async move {
                        let mut b = [0u8; 1024];
                        loop {
                            match read_half.read(&mut b).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {}
                            }
                        }
                    });
                    return;
                }

                let respond = |status: u16, ct: &str, extra: &[(&str, &str)], payload: &[u8]| {
                    let mut resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: {ct}\r\ncontent-length: {}\r\nconnection: close\r\n",
                        payload.len()
                    );
                    for (k, v) in extra {
                        resp.push_str(&format!("{k}: {v}\r\n"));
                    }
                    resp.push_str("\r\n");
                    let mut out = resp.into_bytes();
                    out.extend_from_slice(payload);
                    out
                };
                let json_out = |status: u16, value: &Value| {
                    let payload = value.to_string();
                    respond(status, "application/json", &[], payload.as_bytes())
                };

                let out: Vec<u8> = if path_only == "/.well-known/oauth-protected-resource/mcp" {
                    let resource = if conn.path_prm_wrong_resource.load(Ordering::SeqCst) {
                        format!("{base}/other")
                    } else {
                        format!("{base}/mcp")
                    };
                    json_out(
                        200,
                        &json!({
                            "resource": resource,
                            "authorization_servers": [base],
                            "scopes_supported": ["read"],
                        }),
                    )
                } else if path_only == "/.well-known/oauth-protected-resource" {
                    json_out(
                        200,
                        &json!({
                            "resource": base,
                            "authorization_servers": [base],
                            "scopes_supported": ["read"],
                        }),
                    )
                } else if path_only == "/.well-known/oauth-authorization-server" {
                    json_out(
                        200,
                        &json!({
                            "issuer": base,
                            "authorization_endpoint": format!("{base}/authorize"),
                            "token_endpoint": format!("{base}/token"),
                            "registration_endpoint": format!("{base}/register"),
                            "code_challenge_methods_supported": ["S256"],
                            "scopes_supported": ["offline_access"],
                            "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic"],
                        }),
                    )
                } else if path_only == "/register" {
                    json_out(
                        201,
                        &json!({
                            "client_id": "dcr-client",
                            "token_endpoint_auth_method": "none",
                        }),
                    )
                } else if path_only == "/token" {
                    let form = captured.form_pairs();
                    let grant = form_lookup(&form, "grant_type");
                    let token_json = |access: &str, refresh: &str| {
                        let mut value = json!({
                            "access_token": access,
                            "refresh_token": refresh,
                            "token_type": "Bearer",
                        });
                        if !conn.omit_expires_in.load(Ordering::SeqCst) {
                            value["expires_in"] = json!(3600);
                        }
                        value
                    };
                    let basic_rejected = conn.reject_basic_auth.load(Ordering::SeqCst)
                        && captured
                            .header("authorization")
                            .is_some_and(|h| h.starts_with("Basic "));
                    if basic_rejected {
                        json_out(
                            400,
                            &json!({"error": "invalid_client", "error_description": "basic auth not accepted"}),
                        )
                    } else if grant == "refresh_token"
                        && conn.invalid_grant_refresh.load(Ordering::SeqCst)
                    {
                        json_out(
                            400,
                            &json!({"error": "invalid_grant", "error_description": "revoked"}),
                        )
                    } else if grant == "refresh_token" {
                        json_out(200, &token_json("refreshed-access", "next-refresh"))
                    } else {
                        json_out(200, &token_json("minted-access", "minted-refresh"))
                    }
                } else if path_only == "/authorize" {
                    let pairs = captured.query_pairs();
                    let redirect = form_lookup(&pairs, "redirect_uri");
                    let state = form_lookup(&pairs, "state");
                    let sep = if redirect.contains('?') { '&' } else { '?' };
                    let location = format!("{redirect}{sep}code=authcode-1&state={state}");
                    respond(302, "text/plain", &[("location", &location)], b"")
                } else if path_only == "/mcp" && method == "DELETE" {
                    respond(204, "text/plain", &[], b"")
                } else if path_only == "/mcp" && method == "GET" {
                    respond(405, "text/plain", &[], b"")
                } else if path_only == "/mcp" {
                    let bearer = captured
                        .bearer()
                        .unwrap_or_default()
                        .strip_prefix("Bearer ")
                        .unwrap_or_default()
                        .to_string();
                    if conn.always_401.load(Ordering::SeqCst) || !conn.token_accepted(&bearer) {
                        let challenge = conn.challenge("scope=\"read\"");
                        respond(
                            401,
                            "text/plain",
                            &[("www-authenticate", &challenge)],
                            b"unauthorized",
                        )
                    } else {
                        let body_value: Value =
                            serde_json::from_str(&captured.body).unwrap_or(Value::Null);
                        let m = body_value["method"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string();
                        let id = body_value.get("id").cloned().unwrap_or(Value::Null);
                        let session_hdr = [("mcp-session-id", "oauth-session-1")];
                        let json_result = |result: Value| {
                            let payload =
                                json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string();
                            respond(200, "application/json", &session_hdr, payload.as_bytes())
                        };
                        if conn.sse_mode.load(Ordering::SeqCst) {
                            if !m.is_empty() && id != Value::Null {
                                let result = if m == "initialize" {
                                    json!({
                                        "protocolVersion": "2025-11-25",
                                        "capabilities": {
                                            "tools": {"listChanged": true},
                                            "prompts": {},
                                            "resources": {},
                                        },
                                        "serverInfo": {"name": "oauthmock", "version": "1.0.0"},
                                    })
                                } else if m == "ping" {
                                    json!({})
                                } else if m == "tools/list" {
                                    json!({"tools": http_tools(false)})
                                } else if m == "tools/call" {
                                    let text = body_value["params"]["arguments"]["text"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_string();
                                    json!({
                                        "content": [{"type": "text", "text": text}],
                                        "isError": false,
                                    })
                                } else if m == "prompts/list" {
                                    json!({"prompts": []})
                                } else if m == "resources/list" {
                                    json!({"resources": []})
                                } else {
                                    json!({})
                                };
                                let resp = json!({"jsonrpc": "2.0", "id": id, "result": result});
                                let frame = format!("event: message\ndata: {resp}\n\n");
                                let mut guard = conn.sse_get_writer.lock().await;
                                if let Some(writer) = guard.as_mut() {
                                    let _ = writer.write_all(frame.as_bytes()).await;
                                    let _ = writer.flush().await;
                                }
                            }
                            respond(202, "text/plain", &session_hdr, b"")
                        } else if m == "initialize" {
                            json_result(json!({
                                "protocolVersion": "2025-11-25",
                                "capabilities": {
                                    "tools": {"listChanged": true},
                                    "prompts": {},
                                    "resources": {},
                                },
                                "serverInfo": {"name": "oauthmock", "version": "1.0.0"},
                            }))
                        } else if m.is_empty() {
                            respond(202, "text/plain", &session_hdr, b"")
                        } else if m == "ping" {
                            json_result(json!({}))
                        } else if m == "tools/list" {
                            json_result(json!({"tools": http_tools(false)}))
                        } else if m == "tools/call" {
                            let text = body_value["params"]["arguments"]["text"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string();
                            json_result(json!({
                                "content": [{"type": "text", "text": text}],
                                "isError": false,
                            }))
                        } else if m == "prompts/list" {
                            json_result(json!({"prompts": []}))
                        } else if m == "resources/list" {
                            json_result(json!({"resources": []}))
                        } else {
                            let payload = json!({
                                "jsonrpc": "2.0", "id": id,
                                "error": {"code": -32601, "message": format!("Method not found: {m}")},
                            })
                            .to_string();
                            respond(200, "application/json", &session_hdr, payload.as_bytes())
                        }
                    }
                } else {
                    respond(404, "text/plain", &[], b"not found")
                };
                let _ = sock.write_all(&out).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    state
}

/// Minimal loopback HTTP GET for driving the authorize redirect and the
/// OAuth callback receiver (connection: close, content-length body).
async fn http_get(url: &str) -> (u16, Vec<(String, String)>, String) {
    let parsed = reqwest::Url::parse(url).expect("absolute url");
    let host = parsed.host_str().expect("host").to_string();
    let port = parsed.port().unwrap_or(80);
    let target = if parsed.query().is_some() {
        format!("{}?{}", parsed.path(), parsed.query().unwrap_or(""))
    } else {
        parsed.path().to_string()
    };
    let target = if target.is_empty() {
        "/".to_string()
    } else {
        target
    };
    let mut stream = tokio::net::TcpStream::connect((host.as_str(), port))
        .await
        .expect("connect callback");
    let req = format!("GET {target} HTTP/1.1\r\nhost: {host}:{port}\r\nconnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut headers = Vec::new();
    for line in text.lines().skip(1) {
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
        }
    }
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, headers, body)
}

fn oauth_snapshot(mock: &OAuthMock, extra: Value) -> ConfigSnapshot {
    let mut server = json!({
        "type": "http",
        "url": mock.url,
        "oauth": true,
        "timeout": 5,
    });
    if let (Some(dst), Some(src)) = (server.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    ConfigSnapshot::from_value(json!({"mcp": {"remote": server}}))
}

fn saved_token_value(
    base: &str,
    access: &str,
    refresh: &str,
    expires_at: i64,
    client_id: &str,
) -> Value {
    json!({
        "access_token": access,
        "refresh_token": refresh,
        "expires_in": 3600,
        "expires_at": expires_at,
        "client": {
            "client_id": client_id,
            "auth_url": format!("{base}/authorize"),
            "token_url": format!("{base}/token"),
        },
    })
}

struct SaverSpy {
    saved: Arc<Mutex<Vec<(String, McpOAuthToken)>>>,
    cleared: Arc<Mutex<Vec<String>>>,
}

impl SaverSpy {
    fn new() -> Arc<Self> {
        Arc::new(SaverSpy {
            saved: Arc::new(Mutex::new(Vec::new())),
            cleared: Arc::new(Mutex::new(Vec::new())),
        })
    }

    fn wire(&self, manager: &McpManager) {
        let saved = Arc::clone(&self.saved);
        manager.set_oauth_token_saver(Arc::new(move |name: &str, tok: McpOAuthToken| {
            saved.lock().expect("spy").push((name.to_string(), tok));
        }));
        let cleared = Arc::clone(&self.cleared);
        manager.set_oauth_token_clearer(Arc::new(move |name: &str| {
            cleared.lock().expect("spy").push(name.to_string());
        }));
    }
}

async fn wait_auth_url(manager: &McpManager, name: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let url = manager.auth_url(name);
        if !url.is_empty() {
            return url;
        }
        assert!(
            Instant::now() < deadline,
            "oauth flight never published an auth URL (state {:?})",
            manager.state(name)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A currently-free loopback port to pin as `oauth_callback_port`
/// for one flight-driving test (parallel tests must not collide on
/// the probed 40704 default while their flights overlap).
fn free_callback_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("addr")
        .port()
}

fn auth_url_params(auth_url: &str) -> Vec<(String, String)> {
    let parsed = reqwest::Url::parse(auth_url).expect("auth url");
    parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

fn callback_port_of(auth_url: &str) -> u16 {
    let params = auth_url_params(auth_url);
    let redirect_uri = form_lookup(&params, "redirect_uri");
    reqwest::Url::parse(&redirect_uri)
        .expect("redirect uri")
        .port()
        .expect("callback port")
}

/// Drives the browser leg for a published auth URL: authorize
/// endpoint 302s into the loopback callback, which settles the
/// flight. Returns the callback port the flight pinned.
async fn drive_auth_callback(auth_url: &str) -> u16 {
    let port = callback_port_of(auth_url);
    let (status, headers, _) = http_get(auth_url).await;
    assert_eq!(status, 302, "authorize redirects: {headers:?}");
    let location = headers
        .iter()
        .find(|(k, _)| k == "location")
        .map(|(_, v)| v.clone())
        .expect("redirect location");
    let (cb_status, _, _) = http_get(&location).await;
    assert_eq!(cb_status, 200, "callback page succeeds");
    port
}

fn b64url_nopad(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

#[tokio::test]
async fn mcp_oauth_full_flow_dcr_pkce_persist_connect() {
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));
    assert_eq!(
        manager.pending_auth(),
        vec![("remote".to_string(), mock.url.clone())]
    );
    assert_eq!(mock.hits("/mcp"), 0, "no connect attempt without a token");
    assert_eq!(
        mock.hits("/.well-known/oauth-protected-resource/mcp"),
        0,
        "no discovery on the background park"
    );

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    let parsed = reqwest::Url::parse(&auth_url).expect("auth url");
    let params: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    assert_eq!(form_lookup(&params, "response_type"), "code");
    assert_eq!(form_lookup(&params, "client_id"), "dcr-client");
    assert!(
        !form_lookup(&params, "state").is_empty(),
        "state param present: {auth_url}"
    );
    let challenge = form_lookup(&params, "code_challenge");
    assert!(!challenge.is_empty(), "code_challenge present: {auth_url}");
    assert_eq!(form_lookup(&params, "code_challenge_method"), "S256");
    let redirect_uri = form_lookup(&params, "redirect_uri");
    assert!(
        redirect_uri.starts_with("http://127.0.0.1:") && redirect_uri.ends_with("/callback"),
        "loopback callback: {redirect_uri}"
    );

    // Drive the browser leg: authorize endpoint 302s to the callback,
    // which completes the flight and triggers the code exchange.
    let (status, headers, _) = http_get(&auth_url).await;
    assert_eq!(status, 302, "authorize redirects: {headers:?}");
    let location = headers
        .iter()
        .find(|(k, _)| k == "location")
        .map(|(_, v)| v.clone())
        .expect("redirect location");
    let (cb_status, _, _) = http_get(&location).await;
    assert_eq!(cb_status, 200, "callback page succeeds");

    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "authenticate: {result:?}");
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );

    // DCR ran exactly once; token exchange sent the verifier matching
    // the S256 challenge from the authorize leg.
    assert_eq!(mock.hits("/register"), 1, "one DCR registration");
    let authorize_hits = mock.find_all("/authorize");
    assert_eq!(authorize_hits.len(), 1);
    assert_eq!(
        authorize_hits[0].query_get("code_challenge"),
        challenge,
        "the authorize leg carried the same challenge"
    );
    let token_hits = mock.find_all("/token");
    assert_eq!(token_hits.len(), 1, "one code exchange: {token_hits:?}");
    let exchange = &token_hits[0];
    assert_eq!(exchange.form_get("grant_type"), "authorization_code");
    assert_eq!(exchange.form_get("code"), "authcode-1");
    assert_eq!(exchange.form_get("client_id"), "dcr-client");
    assert!(
        exchange.header("authorization").is_none(),
        "public DCR client sends no basic auth"
    );
    let verifier = exchange.form_get("code_verifier");
    assert!(!verifier.is_empty(), "code_verifier sent");
    use sha2::Digest;
    let recomputed = b64url_nopad(&sha2::Sha256::digest(verifier.as_bytes()));
    assert_eq!(
        recomputed, challenge,
        "S256(verifier) matches the authorize challenge"
    );

    // The saver persisted the token with the DCR client + endpoints.
    let saved = spy.saved.lock().expect("spy").clone();
    assert_eq!(saved.len(), 1, "saver fired once: {saved:?}");
    let (name, tok) = &saved[0];
    assert_eq!(name, "remote");
    assert_eq!(tok.access_token, "minted-access");
    assert_eq!(tok.refresh_token, "minted-refresh");
    let client = tok.client.as_ref().expect("persisted client");
    assert_eq!(client.client_id, "dcr-client");
    assert_eq!(client.token_url, format!("{}/token", mock.base));
    assert_eq!(client.auth_url, format!("{}/authorize", mock.base));

    // The MCP endpoint only accepted requests carrying the minted token.
    assert!(
        mock.mcp_posts().iter().any(|c| {
            c.body.contains("\"initialize\"") && c.bearer() == Some("Bearer minted-access")
        }),
        "initialize posted with the minted bearer"
    );

    // Tools work against the authenticated session.
    let token = CancellationToken::new();
    let call = manager
        .call_tool("remote", "echo", &json!({"text": "hi"}), &token)
        .await;
    assert!(call.is_ok(), "tool call after auth: {call:?}");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_preregistered_client_skips_dcr() {
    // SAFETY: unique var name for this test.
    unsafe { std::env::set_var("CRUSH_MCP_OAUTH_TEST_CLIENT", "cfg-client") };
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_client_id": "$CRUSH_MCP_OAUTH_TEST_CLIENT",
            "oauth_client_secret": "cfg-secret",
            "oauth_callback_port": free_callback_port(),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    let (status, headers, _) = http_get(&auth_url).await;
    assert_eq!(status, 302);
    let location = headers
        .iter()
        .find(|(k, _)| k == "location")
        .map(|(_, v)| v.clone())
        .expect("redirect location");
    assert_eq!(http_get(&location).await.0, 200);
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "authenticate: {result:?}");
    assert_eq!(mock.hits("/register"), 0, "preregistered client skips DCR");
    let token_hits = mock.find_all("/token");
    assert_eq!(token_hits.len(), 1);
    assert_eq!(token_hits[0].form_get("client_id"), "cfg-client");
    assert_eq!(
        token_hits[0].form_get("client_secret"),
        "cfg-secret",
        "client_secret_post per AS metadata preference"
    );
    let saved = spy.saved.lock().expect("spy").clone();
    assert_eq!(saved.len(), 1);
    assert_eq!(
        saved[0].1.client.as_ref().expect("client").client_id,
        "cfg-client"
    );
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_expired_token_refreshes_before_request() {
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("refreshed-access".to_string());
    let past = 1_700_000_000i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "state: {:?}",
        manager.server_state("remote")
    );
    // Refresh grant ran before any MCP request; no authorize flight.
    let token_hits = mock.find_all("/token");
    assert_eq!(token_hits.len(), 1, "one refresh: {token_hits:?}");
    assert_eq!(token_hits[0].form_get("grant_type"), "refresh_token");
    assert_eq!(token_hits[0].form_get("refresh_token"), "old-refresh");
    assert_eq!(token_hits[0].form_get("client_id"), "saved-client");
    assert_eq!(mock.hits("/authorize"), 0, "no authorize flight on refresh");
    assert_eq!(mock.hits("/register"), 0, "saved client: no DCR");
    let init = mock
        .mcp_posts()
        .into_iter()
        .find(|c| c.body.contains("\"initialize\""))
        .expect("initialize posted");
    assert_eq!(init.bearer(), Some("Bearer refreshed-access"));
    // Refreshed token persisted exactly once (access changed).
    let saved = spy.saved.lock().expect("spy").clone();
    assert_eq!(saved.len(), 1, "saver: {saved:?}");
    assert_eq!(saved[0].1.access_token, "refreshed-access");
    assert_eq!(saved[0].1.refresh_token, "next-refresh");
    assert!(
        manager.auth_url("remote").is_empty(),
        "no flight URL after silent refresh"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_refresh_invalid_grant_parks_needs_auth_and_clears() {
    let mock = spawn_oauth_mock().await;
    mock.invalid_grant_refresh.store(true, Ordering::SeqCst);
    let past = 1_700_000_000i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::NeedsAuth),
        "invalid_grant parks NeedsAuth, not Failed: {:?}",
        manager.server_state("remote")
    );
    assert_eq!(mock.find_all("/token").len(), 1, "one refresh attempt");
    assert_eq!(mock.hits("/authorize"), 0, "background never discovers");
    assert_eq!(mock.hits("/.well-known/oauth-protected-resource/mcp"), 0);
    let cleared = spy.cleared.lock().expect("spy").clone();
    assert_eq!(cleared, vec!["remote".to_string()], "stale token cleared");
    assert!(spy.saved.lock().expect("spy").is_empty());
    // No retry storm on a follow-up call.
    let token = CancellationToken::new();
    let err = manager
        .call_tool("remote", "echo", &json!({"text": "x"}), &token)
        .await
        .expect_err("pending-auth server not callable");
    assert!(matches!(
        err,
        McpError::NotReady {
            state: McpState::NeedsAuth,
            ..
        }
    ));
    assert_eq!(mock.find_all("/token").len(), 1, "no second refresh storm");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_mid_session_401_parks_needs_auth_bounded() {
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("saved-access".to_string());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("now")
        .as_secs() as i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_token": saved_token_value(&mock.base, "saved-access", "good-refresh", now + 3600, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    let token = CancellationToken::new();
    assert!(
        manager
            .call_tool("remote", "echo", &json!({"text": "before"}), &token)
            .await
            .is_ok(),
        "call works before revocation"
    );
    let mcp_before = mock.mcp_posts().len();
    // Revoke server-side: every MCP request now 401s, refresh would
    // mint a token the endpoint still refuses.
    mock.always_401.store(true, Ordering::SeqCst);
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        manager.call_tool("remote", "echo", &json!({"text": "after"}), &token),
    )
    .await
    .expect("call settles bounded")
    .expect_err("revoked token must fail the call");
    let hits_after = mock.mcp_posts().len() - mcp_before;
    assert!(
        hits_after <= 6,
        "401 handling bounded (no retry storm): {hits_after} MCP posts, err {err:?}"
    );
    assert!(
        mock.find_all("/token").len() <= 1,
        "at most one refresh attempt: {:?}",
        mock.find_all("/token").len()
    );
    assert_eq!(mock.hits("/register"), 0);
    assert_eq!(mock.hits("/authorize"), 0, "background session: no flight");
    assert_eq!(
        manager.state("remote"),
        Some(McpState::NeedsAuth),
        "revoked mid-session parks NeedsAuth: {:?}",
        manager.server_state("remote")
    );
    assert!(
        manager.pending_auth().iter().any(|(n, _)| n == "remote"),
        "pending-auth lists the revoked server"
    );
    // I5: refresh-then-401 clears the stored token before parking.
    let cleared = spy.cleared.lock().expect("spy").clone();
    assert!(
        cleared.iter().filter(|n| *n == "remote").count() >= 1,
        "background revoke cleared the stored token: {cleared:?}"
    );
    let _ = err;
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_callback_state_mismatch_and_error_fail_clean() {
    let mock = spawn_oauth_mock().await;
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    // Flight 1: forged state.
    let auth_manager = manager.clone();
    let task1 = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    let parsed = reqwest::Url::parse(&auth_url).expect("auth url");
    let params: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let redirect_uri = form_lookup(&params, "redirect_uri");
    let (status, _, _) = http_get(&format!("{redirect_uri}?code=whatever&state=forged")).await;
    assert_eq!(status, 200, "receiver still renders its page");
    let result = tokio::time::timeout(Duration::from_secs(15), task1)
        .await
        .expect("authenticate settles")
        .expect("task join");
    let err = result.expect_err("state mismatch must fail the flight");
    assert!(
        err.to_string().contains("state mismatch"),
        "state mismatch named: {err}"
    );
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));
    assert_eq!(mock.hits("/token"), 0, "no exchange on forged state");

    // Flight 2: AS returns an OAuth error. The recorded URL still
    // holds flight 1's value (Go `AuthURL` keeps the last URL), so
    // wait for the new flight's URL to replace it.
    let auth_manager = manager.clone();
    let task2 = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url2 = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let url = manager.auth_url("remote");
            if !url.is_empty() && url != auth_url {
                break url;
            }
            assert!(Instant::now() < deadline, "second flight never published");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let parsed2 = reqwest::Url::parse(&auth_url2).expect("auth url");
    let params2: Vec<(String, String)> = parsed2
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let redirect2 = form_lookup(&params2, "redirect_uri");
    let (status2, _, _) = http_get(&format!(
        "{redirect2}?error=access_denied&error_description=user+said+no"
    ))
    .await;
    assert_eq!(status2, 400, "denied callback renders failure page");
    let result2 = tokio::time::timeout(Duration::from_secs(15), task2)
        .await
        .expect("authenticate settles")
        .expect("task join");
    let err2 = result2.expect_err("denied consent must fail the flight");
    assert!(
        err2.to_string().contains("access_denied"),
        "oauth error named: {err2}"
    );
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));
    assert_eq!(mock.hits("/token"), 0, "no exchange after denial");
    assert!(
        spy.saved.lock().expect("spy").is_empty(),
        "nothing persisted on failed flights"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_background_park_never_discovers_or_spawns_browser() {
    // Non-interactive semantics (Go `ErrInteractiveAuthRequired`):
    // startup with no token parks in NeedsAuth without discovery and
    // without opening a browser; the auth URL only appears once the
    // user-triggered flight runs, and the supervisor never spawns a
    // browser process itself (the URL is data for the TUI to open).
    let mock = spawn_oauth_mock().await;
    let snap = oauth_snapshot(&mock, json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));
    assert!(manager.auth_url("remote").is_empty());
    assert_eq!(mock.captured().len(), 0, "background park hits nothing");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_sse_expired_token_refreshes_on_get() {
    let mock = spawn_oauth_mock().await;
    mock.sse_mode.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("refreshed-access".to_string());
    let past = 1_700_000_000i64;
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "oauth": true,
                "timeout": 5,
                "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    let token_hits = mock.find_all("/token");
    assert_eq!(
        token_hits.len(),
        1,
        "refresh before SSE GET: {token_hits:?}"
    );
    assert_eq!(token_hits[0].form_get("grant_type"), "refresh_token");
    let gets = mock
        .captured()
        .into_iter()
        .filter(|c| c.method == "GET" && c.path_only() == "/mcp")
        .collect::<Vec<_>>();
    assert_eq!(gets.len(), 1, "one SSE GET");
    assert_eq!(gets[0].bearer(), Some("Bearer refreshed-access"));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

// --- Fix round 1 (findings C1/C2, I1-I8) ---

#[tokio::test]
async fn mcp_oauth_no_expires_in_token_usable_no_reexchange() {
    // C2: a token endpoint that omits `expires_in` must not loop
    // the authorization flight — Go x/oauth2: zero Expiry is never
    // expired, so the minted token stays usable for later requests.
    let mock = spawn_oauth_mock().await;
    mock.omit_expires_in.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "authenticate: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    let saved = spy.saved.lock().expect("spy").clone();
    assert_eq!(saved.len(), 1, "saver fired once: {saved:?}");
    assert_eq!(saved[0].1.expires_in, 0);
    assert_eq!(saved[0].1.expires_at, 0, "no expires_in -> expires_at 0");
    assert_eq!(mock.find_all("/token").len(), 1, "one exchange");

    // Second request rides the zero-expiry token: no re-exchange,
    // no refresh grant.
    let token = CancellationToken::new();
    assert!(
        manager
            .call_tool("remote", "echo", &json!({"text": "again"}), &token)
            .await
            .is_ok(),
        "second call works on the no-expires_in token"
    );
    assert_eq!(
        mock.find_all("/token").len(),
        1,
        "no re-exchange/re-refresh loop on later requests"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_no_expires_in_refresh_no_loop() {
    // C2 (refresh leg): a refresh response without `expires_in`
    // must not re-refresh on every request.
    let mock = spawn_oauth_mock().await;
    mock.omit_expires_in.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("refreshed-access".to_string());
    let past = 1_700_000_000i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.find_all("/token").len(), 1, "one refresh at connect");
    let saved = spy.saved.lock().expect("spy").clone();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].1.expires_at, 0, "refresh without expires_in -> 0");

    let token = CancellationToken::new();
    for text in ["one", "two"] {
        assert!(
            manager
                .call_tool("remote", "echo", &json!({"text": text}), &token)
                .await
                .is_ok(),
            "call {text} works"
        );
    }
    assert_eq!(
        mock.find_all("/token").len(),
        1,
        "no per-request refresh loop"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_interactive_invalid_grant_flights_same_call() {
    // I1: interactive `invalid_grant` on refresh is swallowed to a
    // headerless send; the transport 401 drives the authorize
    // flight inside the SAME authenticate call (no 500 + retry).
    let mock = spawn_oauth_mock().await;
    mock.invalid_grant_refresh.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let past = 1_700_000_000i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_callback_port": free_callback_port(),
            "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    // Background start: refresh invalid_grant parks NeedsAuth.
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    // Re-seed the expired token the background park cleared, so
    // the interactive call itself hits the invalid_grant path.
    let snap2 = oauth_snapshot(
        &mock,
        json!({
            "oauth_callback_port": free_callback_port(),
            "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
        }),
    );
    manager.start_all(&snap2).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(
        result.is_ok(),
        "one authenticate call flights through invalid_grant: {result:?}"
    );
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.hits("/authorize"), 1, "the 401 drove one flight");
    assert!(
        mock.find_all("/token")
            .iter()
            .any(|c| c.form_get("grant_type") == "authorization_code"),
        "exchange ran: {:?}",
        mock.find_all("/token").len()
    );
    // The headerless first send carried no bearer.
    let posts = mock.mcp_posts();
    assert!(
        posts.iter().any(|c| c.bearer().is_none()),
        "headerless send after swallowed invalid_grant: {posts:?}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_sse_interactive_invalid_grant_flights_same_call() {
    // I1 (SSE spawn leg): the pre-GET token fetch swallows
    // interactive invalid_grant to headerless; the GET 401 drives
    // the flight in the same authenticate call.
    let mock = spawn_oauth_mock().await;
    mock.sse_mode.store(true, Ordering::SeqCst);
    mock.invalid_grant_refresh.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let past = 1_700_000_000i64;
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "oauth": true,
                "timeout": 5,
                "oauth_callback_port": free_callback_port(),
                "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::NeedsAuth),
        "background invalid_grant parks: {:?}",
        manager.server_state("remote")
    );

    // Re-seed for the interactive leg (background park cleared it).
    let snap2 = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "oauth": true,
                "timeout": 5,
                "oauth_callback_port": free_callback_port(),
                "oauth_token": saved_token_value(&mock.base, "stale-access", "old-refresh", past, "saved-client"),
            }
        }
    }));
    manager.start_all(&snap2).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "SSE interactive flight: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.hits("/authorize"), 1);
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_sse_interactive_endpoint_within_flight_bound_connects() {
    // I2: a delayed SSE endpoint beyond the handshake seam but
    // within the OAuth flight bound still connects.
    let mock = spawn_oauth_mock().await;
    mock.sse_mode.store(true, Ordering::SeqCst);
    mock.sse_endpoint_delay_ms.store(700, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("saved-access".to_string());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("now")
        .as_secs() as i64;
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "oauth": true,
                "timeout": 5,
                "oauth_token": saved_token_value(&mock.base, "saved-access", "good-refresh", now + 3600, "saved-client"),
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_millis(150));
    manager.set_oauth_flight_timeout(Duration::from_secs(15));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    // Background spawn is handshake-bound (150ms < 700ms delay):
    // the endpoint wait times out before the endpoint arrives.
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Failed),
        "background delayed endpoint misses the handshake bound: {:?}",
        manager.server_state("remote")
    );

    // Interactive authenticate gets the flight bound: connects.
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        manager.authenticate("remote", &CancellationToken::new()),
    )
    .await
    .expect("authenticate settles");
    assert!(result.is_ok(), "interactive delayed endpoint: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_sse_interactive_endpoint_beyond_flight_bound_parks_needs_auth() {
    // I2: an endpoint delayed beyond even the flight bound parks
    // NeedsAuth (OAuthRequired), not Failed.
    let mock = spawn_oauth_mock().await;
    mock.sse_mode.store(true, Ordering::SeqCst);
    mock.sse_endpoint_delay_ms.store(4_000, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("saved-access".to_string());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("now")
        .as_secs() as i64;
    let snap = ConfigSnapshot::from_value(json!({
        "mcp": {
            "remote": {
                "type": "sse",
                "url": mock.url,
                "oauth": true,
                "timeout": 5,
                "oauth_token": saved_token_value(&mock.base, "saved-access", "good-refresh", now + 3600, "saved-client"),
            }
        }
    }));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_http_handshake_timeout(Duration::from_millis(150));
    manager.set_oauth_flight_timeout(Duration::from_millis(400));
    manager.start_all(&snap).await;
    assert_ne!(
        manager.state("remote"),
        Some(McpState::Ready),
        "background spawn misses the delayed endpoint"
    );
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        manager.authenticate("remote", &CancellationToken::new()),
    )
    .await
    .expect("authenticate settles");
    let err = result.expect_err("beyond flight bound must fail");
    assert!(
        err.to_string().contains("timed out waiting for endpoint"),
        "endpoint timeout named: {err}"
    );
    assert_eq!(
        manager.state("remote"),
        Some(McpState::NeedsAuth),
        "parks NeedsAuth, not Failed: {:?}",
        manager.server_state("remote")
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_authenticate_concurrent_second_errors_immediately() {
    // I3: Go TryLock semantics — a second POST /mcp/auth while a
    // flight is in progress errors immediately; no second flight.
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let first = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;

    let second = tokio::time::timeout(
        Duration::from_secs(5),
        manager.authenticate("remote", &CancellationToken::new()),
    )
    .await
    .expect("second authenticate returns immediately, never waits");
    let err = second.expect_err("concurrent authenticate must error");
    assert!(
        err.to_string()
            .contains("mcp 'remote' already has an authentication in progress"),
        "Go TryLock text: {err}"
    );

    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), first)
        .await
        .expect("first settles")
        .expect("task join");
    assert!(result.is_ok(), "first flight completes: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.hits("/authorize"), 1, "exactly one flight ran");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_authenticate_ready_but_revoked_flights() {
    // I3: no Ready shortcut — Go always runs runAuthFlow, so a
    // Ready server whose token was revoked re-authenticates.
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .extend(["saved-access".to_string(), "minted-access".to_string()]);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("now")
        .as_secs() as i64;
    let snap = oauth_snapshot(
        &mock,
        json!({
            "oauth_callback_port": free_callback_port(),
            "oauth_token": saved_token_value(&mock.base, "saved-access", "good-refresh", now + 3600, "saved-client"),
        }),
    );
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::Ready));

    // Revoke the saved token server-side; Ready must not shortcut.
    mock.reject_token("saved-access");
    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "revoked-but-Ready flights: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.hits("/authorize"), 1, "a flight ran despite Ready");
    let saved = spy.saved.lock().expect("spy").clone();
    assert!(
        saved.iter().any(|(_, t)| t.access_token == "minted-access"),
        "minted token persisted: {saved:?}"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_authenticate_serializes_with_start_pass() {
    // I4: authenticate holds start_lock, so a racing start pass
    // cannot replace the session and kill the winner's flight;
    // the outcome is one coherent Ready.
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let port = free_callback_port();
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": port}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;

    // Racing start pass with identical configs: must serialize
    // behind the authenticate, not tear its session down.
    let start_manager = manager.clone();
    let snap2 = oauth_snapshot(&mock, json!({"oauth_callback_port": port}));
    let start_task = tokio::spawn(async move { start_manager.start_all(&snap2).await });

    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(
        result.is_ok(),
        "winner flight not killed by racing start pass: {result:?}"
    );
    tokio::time::timeout(Duration::from_secs(15), start_task)
        .await
        .expect("start pass settles")
        .expect("task join");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(mock.hits("/authorize"), 1, "one flight, one exchange");
    assert_eq!(
        mock.find_all("/token")
            .iter()
            .filter(|c| c.form_get("grant_type") == "authorization_code")
            .count(),
        1,
        "exactly one code exchange"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_dropped_flight_releases_fixed_port() {
    // C1: dropping the authenticate future mid-flight (client
    // disconnect) settles the flight: the pinned callback port is
    // rebindable and a second flight succeeds.
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let port = free_callback_port();
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": port}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let dropped = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    assert_eq!(callback_port_of(&auth_url), port, "fixed port pinned");

    // Client disconnect: abort drops the handler future.
    dropped.abort();
    let _ = dropped.await;

    // The detached flight must release the listener promptly.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut rebound = false;
    while Instant::now() < deadline {
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            rebound = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(rebound, "fixed callback port {port} rebindable after drop");

    // Second flight on the same session/port succeeds.
    let auth_manager = manager.clone();
    let second = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url2 = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let url = manager.auth_url("remote");
            if !url.is_empty() && url != auth_url {
                break url;
            }
            assert!(Instant::now() < deadline, "second flight never published");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    drive_auth_callback(&auth_url2).await;
    let result = tokio::time::timeout(Duration::from_secs(15), second)
        .await
        .expect("second authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "second flight succeeds: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_callback_port_pinned_across_flights_and_dcr() {
    // I6: with no configured port, the handler pins a probed
    // 40704-40713 port for its lifetime; redirect URIs are stable
    // across flights, including a reauth flight reusing the
    // persisted DCR client (no second registration).
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let first = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    let port1 = callback_port_of(&auth_url);
    assert!(
        (40704..=40713).contains(&port1),
        "probed pin in 40704-40713: {port1}"
    );
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), first)
        .await
        .expect("first settles")
        .expect("task join");
    assert!(result.is_ok(), "first flight: {result:?}");
    assert_eq!(mock.hits("/register"), 1, "DCR once");
    let register_hits = mock.find_all("/register");
    let registered: Value =
        serde_json::from_str(&register_hits[0].body).expect("register body json");
    let redirect_uris = registered["redirect_uris"]
        .as_array()
        .expect("redirect_uris array");
    assert_eq!(redirect_uris.len(), 1);
    let dcr_uri = redirect_uris[0].as_str().expect("redirect uri");
    assert_eq!(
        reqwest::Url::parse(dcr_uri).expect("dcr uri").port(),
        Some(port1),
        "DCR registered the pinned port: {dcr_uri}"
    );

    // Second flight on the SAME handler: revoke the minted
    // token, then a tool call 401s into a fresh flight on the
    // live transport's handler. The persisted DCR client is
    // reused (no new registration) and the redirect URI port is
    // identical. Re-allow minted once the flight is published so
    // the post-exchange retry is accepted deterministically.
    mock.reject_token("minted-access");
    let call_manager = manager.clone();
    let call_token = CancellationToken::new();
    let call_task = tokio::spawn(async move {
        call_manager
            .call_tool("remote", "echo", &json!({"text": "reauth"}), &call_token)
            .await
    });
    let auth_url2 = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let url = manager.auth_url("remote");
            if !url.is_empty() && url != auth_url {
                break url;
            }
            assert!(Instant::now() < deadline, "reauth flight never published");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let port2 = callback_port_of(&auth_url2);
    assert_eq!(port2, port1, "redirect port stable across flights");
    mock.allow_token("minted-access");
    drive_auth_callback(&auth_url2).await;
    let result = tokio::time::timeout(Duration::from_secs(15), call_task)
        .await
        .expect("call settles")
        .expect("task join");
    assert!(result.is_ok(), "call reauthenticates: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));

    // Reauth on a NEW handler (via authenticate): the persisted
    // DCR client captured in the saved token acts pre-registered,
    // so registration does not run again. (The same-handler leg
    // above re-registers because that handler captured no client
    // at construction; pinning, not reuse, is its assertion.)
    let registers_before = mock.hits("/register");
    mock.reject_token("minted-access");
    let auth_manager = manager.clone();
    let third = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url3 = {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let url = manager.auth_url("remote");
            if !url.is_empty() && url != auth_url2 {
                break url;
            }
            assert!(Instant::now() < deadline, "reauth flight never published");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    mock.allow_token("minted-access");
    drive_auth_callback(&auth_url3).await;
    let result = tokio::time::timeout(Duration::from_secs(15), third)
        .await
        .expect("third settles")
        .expect("task join");
    assert!(result.is_ok(), "reauth authenticate: {result:?}");
    assert_eq!(
        mock.hits("/register"),
        registers_before,
        "saved DCR client reused on new handler (no re-registration)"
    );
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_background_revoke_without_refresh_clears_stored() {
    // I5: background 401 with no refresh token clears the stored
    // token before parking NeedsAuth.
    let mock = spawn_oauth_mock().await;
    mock.accepted
        .lock()
        .expect("accepted")
        .push("saved-access".to_string());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("now")
        .as_secs() as i64;
    let token = json!({
        "access_token": "saved-access",
        "expires_in": 3600,
        "expires_at": now + 3600,
        "client": {
            "client_id": "saved-client",
            "auth_url": format!("{}/authorize", mock.base),
            "token_url": format!("{}/token", mock.base),
        },
    });
    let snap = oauth_snapshot(&mock, json!({"oauth_token": token}));
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::Ready));

    mock.reject_token("saved-access");
    let token = CancellationToken::new();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        manager.call_tool("remote", "echo", &json!({"text": "x"}), &token),
    )
    .await
    .expect("call settles")
    .expect_err("revoked no-refresh token must fail");
    let _ = err;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::NeedsAuth),
        "parks NeedsAuth: {:?}",
        manager.server_state("remote")
    );
    let cleared = spy.cleared.lock().expect("spy").clone();
    assert_eq!(
        cleared,
        vec!["remote".to_string()],
        "stored token cleared on background revoke"
    );
    assert_eq!(mock.find_all("/token").len(), 0, "no refresh attempted");
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_discovery_path_prm_without_challenge_metadata() {
    // I7: with no `resource_metadata` in the challenge, discovery
    // derives the path-inserted PRM URL from the server URL.
    let mock = spawn_oauth_mock().await;
    mock.bare_challenge.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "path-mounted PRM discovery: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert!(
        mock.hits("/.well-known/oauth-protected-resource/mcp") >= 1,
        "path-inserted PRM candidate fetched"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_discovery_root_prm_fallback() {
    // I7: path PRM with a mismatched resource falls through to the
    // root PRM candidate (resource = origin).
    let mock = spawn_oauth_mock().await;
    mock.bare_challenge.store(true, Ordering::SeqCst);
    mock.path_prm_wrong_resource.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("minted-access".to_string());
    let snap = oauth_snapshot(&mock, json!({"oauth_callback_port": free_callback_port()}));
    let manager = McpManager::new(std::env::temp_dir());
    manager.set_oauth_flight_timeout(Duration::from_secs(20));
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(manager.state("remote"), Some(McpState::NeedsAuth));

    let auth_manager = manager.clone();
    let auth_task = tokio::spawn(async move {
        auth_manager
            .authenticate("remote", &CancellationToken::new())
            .await
    });
    let auth_url = wait_auth_url(&manager, "remote").await;
    drive_auth_callback(&auth_url).await;
    let result = tokio::time::timeout(Duration::from_secs(15), auth_task)
        .await
        .expect("authenticate settles")
        .expect("task join");
    assert!(result.is_ok(), "root PRM fallback: {result:?}");
    assert_eq!(manager.state("remote"), Some(McpState::Ready));
    assert_eq!(
        mock.hits("/.well-known/oauth-protected-resource/mcp"),
        1,
        "path candidate tried (and rejected on resource mismatch)"
    );
    assert_eq!(
        mock.hits("/.well-known/oauth-protected-resource"),
        1,
        "root candidate then matched"
    );
    manager.shutdown_all(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn mcp_oauth_autodetect_probe_retries_in_params() {
    // I8: persisted auth_style=0 with a secret probes Basic first;
    // a post-only token endpoint rejects it and the retry with
    // in-params credentials succeeds (x/oauth2 `RetrieveToken`).
    let mock = spawn_oauth_mock().await;
    mock.reject_basic_auth.store(true, Ordering::SeqCst);
    mock.accepted
        .lock()
        .expect("accepted")
        .push("refreshed-access".to_string());
    let past = 1_700_000_000i64;
    let token = json!({
        "access_token": "stale-access",
        "refresh_token": "old-refresh",
        "expires_in": 3600,
        "expires_at": past,
        "client": {
            "client_id": "saved-client",
            "client_secret": "s3cret",
            "auth_url": format!("{}/authorize", mock.base),
            "token_url": format!("{}/token", mock.base),
            "auth_style": 0,
        },
    });
    let snap = oauth_snapshot(&mock, json!({"oauth_token": token}));
    let manager = McpManager::new(std::env::temp_dir());
    let spy = SaverSpy::new();
    spy.wire(&manager);
    manager.start_all(&snap).await;
    assert_eq!(
        manager.state("remote"),
        Some(McpState::Ready),
        "probe retry refreshes: {:?}",
        manager.server_state("remote")
    );
    let token_hits = mock.find_all("/token");
    assert_eq!(
        token_hits.len(),
        2,
        "header attempt + params retry: {token_hits:?}"
    );
    assert!(
        token_hits[0]
            .header("authorization")
            .is_some_and(|h| h.starts_with("Basic ")),
        "first attempt probes Basic"
    );
    assert!(
        token_hits[1].header("authorization").is_none(),
        "retry sends no Basic header"
    );
    assert_eq!(token_hits[1].form_get("client_id"), "saved-client");
    assert_eq!(token_hits[1].form_get("client_secret"), "s3cret");
    assert_eq!(token_hits[1].form_get("grant_type"), "refresh_token");
    manager.shutdown_all(Duration::from_secs(2)).await;
}
