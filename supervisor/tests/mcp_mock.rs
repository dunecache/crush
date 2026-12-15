//! MCP stdio client + session lifecycle tests against a scripted
//! Python JSON-RPC server fixture (`tests/fixtures/mock_mcp_server.py`).

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crush_supervisor::config_sync::ConfigSnapshot;
use crush_supervisor::mcp::{
    McpError, McpManager, McpState, client_info_value, mcp_configs_from_snapshot,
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
