//! Binary-level test for the hidden `__pinentry-gpg` wrapper
//! subcommand dispatch (Go `internal/cmd/pinentry_gpg.go`).

#![cfg(unix)]

use std::process::Command;

/// The hidden subcommand must dispatch before server arg parsing
/// and, with no socket env, run plain gpg (Go `runPlainGpg`),
/// inheriting stdio and propagating the exit status.
#[test]
fn pinentry_gpg_subcommand_plain_dispatch() {
    let root = std::env::temp_dir().join(format!(
        "crush-pinentry-dispatch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let bin = root.join("bin");
    std::fs::create_dir_all(&bin).expect("bin dir");
    let fake = bin.join("gpg");
    std::fs::write(&fake, "#!/bin/sh\nprintf 'fake-gpg:%s\\n' \"$*\"\nexit 3\n").expect("fake gpg");
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake");
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"))
        .args(["__pinentry-gpg", "--detach-sign"])
        .env("PATH", &path)
        .env_remove("CRUSH_PINENTRY_SOCK")
        .output()
        .expect("spawn supervisor");
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(
        out.status.code(),
        Some(3),
        "plain gpg exit propagates: stderr {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("fake-gpg:--detach-sign"),
        "plain gpg inherited stdout: {stdout}"
    );
}
