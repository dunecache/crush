//! Direct GPG shell interception, including compound commands that execute
//! through the PATH shim and the supervisor binary's hidden relay.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crush_supervisor::capped_buffer::CappedBuffer;
use crush_supervisor::pinentry::PinentryIntegration;
use crush_supervisor::shell::Shell;
use crush_supervisor::supervisor::CancellationToken;

fn fixture() -> (PathBuf, PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "crush-pinentry-shell-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let script = r#"#!/bin/sh
printf '%s' "${0##*/}" >> "$GPG_LOG"
for arg in "$@"; do printf ' <%s>' "$arg" >> "$GPG_LOG"; done
printf '\n' >> "$GPG_LOG"
case "$*" in
  *--list-keys*) printf 'listed\n'; exit 0 ;;
  *--pinentry-mode*) printf '[GNUPG:] NEED_PASSPHRASE KEYID\n' >&2; exit 2 ;;
  *) printf 'plain\n'; exit 2 ;;
esac
"#;
    for name in ["gpg", "gpg2"] {
        let path = bin.join(name);
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    (root, bin)
}

#[tokio::test]
async fn compound_shell_gpg_uses_host_middleware_and_plain_noncredential_bypasses_it() {
    let (root, bin) = fixture();
    let log = root.join("gpg.log");
    let integration = PinentryIntegration::start(
        std::path::Path::new(env!("CARGO_BIN_EXE_crush-supervisor")),
        Duration::from_secs(300),
        Arc::new(Vec::new),
        Duration::from_secs(10),
    )
    .unwrap();
    let shell = Shell::with_pinentry(Some(integration.clone()));
    let token = CancellationToken::new();
    let env = vec![
        (
            "PATH".into(),
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        ),
        ("GPG_LOG".into(), log.display().to_string()),
    ];
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let result = shell
        .exec_stream(
            &token,
            "printf 'before:'; gpg --sign payload",
            &root,
            &env,
            out.clone(),
            err.clone(),
        )
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "before:plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.lines().next().unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    assert!(
        !calls.lines().nth(1).unwrap().contains("--pinentry-mode"),
        "{calls}"
    );

    std::fs::write(&log, "").unwrap();
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let result = shell
        .exec_stream(
            &token,
            "gpg --sign standalone",
            &root,
            &env,
            out.clone(),
            err.clone(),
        )
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.lines().next().unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    assert!(
        !calls.lines().nth(1).unwrap().contains("--pinentry-mode"),
        "{calls}"
    );

    std::fs::write(&log, "").unwrap();
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let result = shell
        .exec_stream(
            &token,
            r"printf 'escaped:'; g\pg --sign payload",
            &root,
            &env,
            out.clone(),
            err.clone(),
        )
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "escaped:plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.lines().next().unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    assert!(
        !calls.lines().nth(1).unwrap().contains("--pinentry-mode"),
        "{calls}"
    );

    std::fs::write(&log, "").unwrap();
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let result = shell
        .exec_stream(
            &token,
            "gpg2 --list-keys",
            &root,
            &env,
            out.clone(),
            err.clone(),
        )
        .await;
    assert_eq!(result.exit_code, 0, "{}", err.string());
    assert_eq!(out.string(), "listed\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 1, "{calls}");
    assert!(calls.contains("gpg2 <--list-keys>"), "{calls}");
    assert!(!calls.contains("--pinentry-mode"), "{calls}");

    // A compound command mentioning gpg can still invoke Git's separate
    // wrapper; that wrapper must bypass the direct shims instead of
    // recursively launching itself.
    std::fs::write(&log, "").unwrap();
    let mut git_env = env.clone();
    git_env.push((
        "GPG_WRAPPER".into(),
        integration.wrapper_path().display().to_string(),
    ));
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let result = shell
        .exec_stream(
            &token,
            "printf 'gpg:'; \"$GPG_WRAPPER\" --sign payload",
            &root,
            &git_env,
            out.clone(),
            err.clone(),
        )
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "gpg:plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.lines().next().unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    assert!(
        !calls.lines().nth(1).unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    std::fs::write(&log, "").unwrap();
    let explicit = bin.join("gpg2");
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let command = format!(
        "printf 'explicit:'; '{}' --sign payload",
        explicit.display()
    );
    let result = shell
        .exec_stream(&token, &command, &root, &env, out.clone(), err.clone())
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "explicit:plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 2, "{calls}");
    assert!(
        calls.lines().next().unwrap().contains("--pinentry-mode"),
        "{calls}"
    );
    assert!(
        !calls.lines().nth(1).unwrap().contains("--pinentry-mode"),
        "{calls}"
    );

    std::fs::write(&log, "").unwrap();
    let out = Arc::new(CappedBuffer::new(4096));
    let err = Arc::new(CappedBuffer::new(4096));
    let command = format!(
        "printf 'managed:'; '{}' --passphrase-fd 0 --sign payload",
        explicit.display()
    );
    let result = shell
        .exec_stream(&token, &command, &root, &env, out.clone(), err.clone())
        .await;
    assert_eq!(result.exit_code, 2, "{}", err.string());
    assert_eq!(out.string(), "managed:plain\n");
    let calls = std::fs::read_to_string(&log).unwrap();
    assert_eq!(calls.lines().count(), 1, "{calls}");
    assert!(calls.contains("--passphrase-fd"), "{calls}");
    assert!(!calls.contains("--pinentry-mode"), "{calls}");
    integration.shutdown();
    let _ = std::fs::remove_dir_all(root);
}
