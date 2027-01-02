mod cli;
mod server;
// `server` is compiled into both crate roots (the library and this binary),
// so the test-only environment lock has to exist in both for
// `crate::test_env` to resolve in each. The two are separate processes, so
// they are separate locks by construction.
#[cfg(test)]
mod test_env;

use std::process::ExitCode;

/// A shell cancellation signals the helper's process group before killing
/// it. Propagate that signal to detached GPG/SSH processes or host RPCs.
fn hidden_pinentry_token() -> crush_supervisor::supervisor::CancellationToken {
    let token = crush_supervisor::supervisor::CancellationToken::new();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let (Ok(mut interrupt), Ok(mut terminate)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) {
            let watcher = token.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = interrupt.recv() => watcher.cancel(),
                    _ = terminate.recv() => watcher.cancel(),
                }
            });
        }
    }
    token
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();

    // Hidden gpg-wrapper relay (Go `__pinentry-gpg`,
    // `internal/cmd/pinentry_gpg.go`): git execs the wrapper script as
    // its gpg.program; every argument belongs to gpg, and the exit
    // status must mirror what plain gpg would have produced.
    if argv.first().map(String::as_str) == Some("__pinentry-gpg") {
        let token = hidden_pinentry_token();
        let socket = std::env::var_os("CRUSH_PINENTRY_SOCK")
            .filter(|v| !v.is_empty())
            .map(std::path::PathBuf::from);
        let env: Vec<(String, String)> = std::env::vars().collect();
        let code = crush_supervisor::pinentry::run_pinentry_gpg(
            argv[1..].to_vec(),
            socket,
            env,
            crush_supervisor::pinentry::StdinSource::Inherit,
            crush_supervisor::pinentry::OutputSink::Stdout,
            crush_supervisor::pinentry::OutputSink::Stderr,
            &token,
        )
        .await;
        return ExitCode::from((code & 0xff) as u8);
    }

    // Direct shell GPG shim (compound commands): the host owns the
    // production credential cache; Git's `__pinentry-gpg` stays separate.
    if argv.first().map(String::as_str) == Some("__pinentry-gpg-direct") {
        #[cfg(unix)]
        {
            let token = hidden_pinentry_token();
            let socket = std::env::var_os("CRUSH_PINENTRY_SOCK")
                .filter(|v| !v.is_empty())
                .map(std::path::PathBuf::from);
            let env = std::env::vars().collect();
            let code = crush_supervisor::pinentry::run_direct_gpg(
                argv[1..].to_vec(),
                socket,
                env,
                crush_supervisor::pinentry::StdinSource::Inherit,
                crush_supervisor::pinentry::OutputSink::Stdout,
                crush_supervisor::pinentry::OutputSink::Stderr,
                &token,
            )
            .await;
            return ExitCode::from((code & 0xff) as u8);
        }
        #[cfg(not(unix))]
        return ExitCode::FAILURE;
    }

    // Hidden ssh askpass program (Go `__ssh-askpass`,
    // `internal/cmd/ssh_askpass.go`): OpenSSH execs the wrapper
    // script with the prompt text as argv; every argument belongs
    // to the prompt, the answer goes to stdout, and a non-zero exit
    // aborts the ssh authentication attempt.
    if argv.first().map(String::as_str) == Some("__ssh-askpass") {
        let token = hidden_pinentry_token();
        let socket = std::env::var_os("CRUSH_SSH_SOCK")
            .filter(|v| !v.is_empty())
            .map(std::path::PathBuf::from);
        let code = crush_supervisor::sshaskpass::run_ssh_askpass(
            argv[1..].to_vec(),
            socket,
            std::path::Path::new("/dev/tty"),
            &crush_supervisor::pinentry::OutputSink::Stdout,
            &token,
        )
        .await;
        return ExitCode::from((code & 0xff) as u8);
    }
    let args = match cli::parse_args(&argv) {
        Ok(cli::ParseOutcome::Help) => {
            print!("{}", cli::USAGE);
            return ExitCode::SUCCESS;
        }
        Ok(cli::ParseOutcome::Run(args)) => args,
        Err(e) => {
            eprintln!("crush-supervisor: {e}");
            eprintln!();
            eprint!("{}", cli::USAGE);
            return ExitCode::from(2);
        }
    };

    let host = match cli::parse_host(&args.host) {
        Ok(host) => host,
        Err(e) => {
            eprintln!("invalid server host: {e}");
            return ExitCode::FAILURE;
        }
    };

    // Server-level --data-dir only; workspace DBs resolve their
    // directory per workspace at create time, never from the
    // supervisor's cwd (`.crush` here would put every DB in the
    // cache server's directory).
    let data_dir = args.data_dir.clone().unwrap_or_default();

    // TCP gate: refuse unauthenticated non-loopback binds at startup
    // unless CRUSH_ALLOW_UNAUTHENTICATED_TCP opts in or a bearer
    // token is configured (env/file — see cli::resolve_supervisor_token).
    let tcp_token = cli::resolve_supervisor_token(std::path::Path::new(&data_dir));
    if let Err(e) = cli::check_tcp_bind_gate(
        &host,
        cli::allow_unauthenticated_tcp_from_env(),
        tcp_token.is_some(),
    ) {
        eprintln!("{e}");
        return ExitCode::FAILURE;
    }

    if let Some(dir) = &args.data_dir
        && let Err(e) = std::fs::create_dir_all(dir)
    {
        eprintln!("failed to create data directory {}: {e}", dir.display());
        return ExitCode::FAILURE;
    }

    if args.debug {
        eprintln!("Debug logging enabled");
    }
    eprintln!("Starting Crush supervisor... addr={host}");

    let state = if args.explicit {
        eprintln!("Explicit server: idle shutdown disabled, workspaces stay hosted");
        server::AppState::explicit_for_host_with_data_dir(&host, data_dir)
    } else {
        server::AppState::for_host_with_data_dir(&host, data_dir)
    }
    .with_tcp_token(tcp_token);
    match server::serve(host, state).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if e.kind() == std::io::ErrorKind::Interrupted {
                ExitCode::SUCCESS
            } else {
                eprintln!("Server error: {e}");
                ExitCode::FAILURE
            }
        }
    }
}

// The binary-level `__pinentry-gpg` / `__ssh-askpass` dispatch
// tests live in `tests/pinentry_dispatch.rs` and
// `tests/ssh_askpass_dispatch.rs` (CARGO_BIN_EXE is only set there).
