//! Binary-level test for the hidden `__ssh-askpass` wrapper
//! subcommand dispatch (Go `internal/cmd/ssh_askpass.go`).

#![cfg(unix)]

use std::process::{Command, Stdio};

/// The hidden subcommand must dispatch before server arg parsing.
/// With no socket env and no controlling terminal (fresh `setsid`
/// session, so the driver-terminal (`/dev/tty`) path cannot open),
/// Go's `Answer` fails with `ErrNoSocket`: the program prints
/// nothing to stdout and exits non-zero (ssh aborts the attempt).
#[test]
fn ssh_askpass_subcommand_no_socket_dispatch() {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_crush-supervisor"));
    cmd.args(["__ssh-askpass", "deploy@example.com's", "password:"])
        .env_remove("CRUSH_SSH_SOCK")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Fresh session with no controlling terminal: /dev/tty must not
    // open, regardless of the test harness's own tty.
    unsafe {
        use std::os::unix::process::CommandExt as _;
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let out = cmd.output().expect("spawn supervisor");
    assert_eq!(
        out.status.code(),
        Some(1),
        "no-socket askpass exits 1: stderr {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stdout.is_empty(),
        "nothing on stdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("no ssh prompt socket configured (askpass unavailable)"),
        "ErrNoSocket message on stderr: {stderr}"
    );
}
