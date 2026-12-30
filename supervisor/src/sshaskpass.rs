//! Integrated SSH askpass: prompt classification, host socket server,
//! and the `__ssh-askpass` wrapper program.
//!
//! Ports Go's `internal/sshaskpass` (`ssh.go` classification,
//! `server.go` socket host, `integration.go` wrapper/env, `answer.go`
//! program semantics) and `internal/cmd/ssh_askpass.go`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};

use crate::pinentry::{
    OutputSink, ServicesProvider, choose_prompt_service, make_temp_dir_0700_at, shell_quote,
};
use crate::prompt_service::{PromptService, SSHAnswerOutcome};
use crate::proto::{SSH_KIND_CONFIRM, SSH_KIND_PASSWORD, SSH_KIND_TOUCH, SSHPromptRequest};
use crate::supervisor::CancellationToken;
use crate::workspace::new_uuid;

/// Go `ErrCancelled` message (`prompt.go:69`).
pub const ERR_CANCELLED_MESSAGE: &str = "ssh prompt cancelled by user";
/// Go `ErrNoPrompter` message (`prompt.go:73`); the socket server puts
/// this in the response `error` field and the wrapper client maps it
/// back to [`AskpassError::NoPrompter`].
pub const ERR_NO_PROMPTER_MESSAGE: &str = "no ssh prompt listener available";
/// Go `ErrNoSocket` message (`answer.go:16`).
pub const ERR_NO_SOCKET_MESSAGE: &str = "no ssh prompt socket configured (askpass unavailable)";
/// Go socket host prompt bound (`server.go:20`, 10 minutes).
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(600);
/// Go `context.Canceled` string, carried in the socket response
/// `error` field when the prompt wait dies (disconnect/timeout).
const CONTEXT_CANCELLED_MESSAGE: &str = "context canceled";

/// How answering one askpass prompt failed, mirroring Go's returns:
/// `(secret, nil)`, `ErrCancelled`, `ErrNoPrompter`, `ErrNoSocket`, or
/// any other error. The `Message` variant carries the Go error string
/// the socket protocol puts in its `error` field; it never carries a
/// secret.
#[derive(Clone, PartialEq, Eq)]
pub enum AskpassError {
    /// The user dismissed the prompt (Go `ErrCancelled`).
    Cancelled,
    /// No listener could answer (Go `ErrNoPrompter`).
    NoPrompter,
    /// No prompt socket configured and no driver terminal (Go
    /// `ErrNoSocket`).
    NoSocket,
    /// Any other failure (context death, socket failure, EOF).
    Message(String),
}

impl std::fmt::Debug for AskpassError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AskpassError::Cancelled => f.write_str("Cancelled"),
            AskpassError::NoPrompter => f.write_str("NoPrompter"),
            AskpassError::NoSocket => f.write_str("NoSocket"),
            AskpassError::Message(m) => write!(f, "Message({m:?})"),
        }
    }
}

impl std::fmt::Display for AskpassError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AskpassError::Cancelled => f.write_str(ERR_CANCELLED_MESSAGE),
            AskpassError::NoPrompter => f.write_str(ERR_NO_PROMPTER_MESSAGE),
            AskpassError::NoSocket => f.write_str(ERR_NO_SOCKET_MESSAGE),
            AskpassError::Message(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for AskpassError {}

/// The coarse credential kind for a lowercased prompt (Go
/// `promptKind`, `ssh.go:25-34`).
fn prompt_kind(lower: &str) -> &'static str {
    if is_touch_prompt(lower) {
        SSH_KIND_TOUCH
    } else if is_confirm_prompt(lower) {
        SSH_KIND_CONFIRM
    } else {
        SSH_KIND_PASSWORD
    }
}

/// Whether the prompt is a passive security-key touch instruction
/// (Go `isTouchPrompt`, `ssh.go:220-232`).
fn is_touch_prompt(lower: &str) -> bool {
    [
        "confirm user presence",
        "touch the device",
        "touch your security key",
        "touch the key",
    ]
    .iter()
    .any(|m| lower.contains(m))
}

/// Whether the prompt is a decision question (Go `isConfirmPrompt`,
/// `ssh.go:237-248`): host key acceptance or ssh-add key use.
fn is_confirm_prompt(lower: &str) -> bool {
    [
        "are you sure you want to continue connecting",
        "yes/no",
        "allow use of key",
    ]
    .iter()
    .any(|m| lower.contains(m))
}

/// Maps an OpenSSH askpass prompt to its kind and, for secret prompts,
/// a short key/account hint (Go `ClassifyPrompt`, `ssh.go:16-22`).
pub fn classify_prompt(prompt: &str) -> (&'static str, String) {
    let kind = prompt_kind(&prompt.trim().to_lowercase());
    let key_info = if kind == SSH_KIND_PASSWORD {
        key_info_from_prompt(prompt)
    } else {
        String::new()
    };
    (kind, key_info)
}

/// The finer-grained shape of a prompt (Go `promptStyle`, `ssh.go:93-120`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromptStyle {
    Password,
    Passphrase,
    Pin,
    HostKey,
    KeyUse,
    Touch,
}

fn pin_word_regex() -> &'static regex::Regex {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| regex::Regex::new(r"(?-u)\bpin\b").expect("pin regex"))
}

fn classify_style(lower: &str, kind: &str) -> PromptStyle {
    if kind == SSH_KIND_TOUCH {
        PromptStyle::Touch
    } else if kind == SSH_KIND_CONFIRM {
        if lower.contains("allow use of key") {
            PromptStyle::KeyUse
        } else {
            PromptStyle::HostKey
        }
    } else if lower.contains("passphrase") {
        PromptStyle::Passphrase
    } else if pin_word_regex().is_match(lower) {
        PromptStyle::Pin
    } else {
        PromptStyle::Password
    }
}

/// The current user's login name (Go `user.Current().Username`):
/// the passwd entry for our uid on unix, else `$USER`.
fn current_username() -> Option<String> {
    #[cfg(unix)]
    {
        let uid = unsafe { libc::getuid() };
        if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
            for line in passwd.lines() {
                let mut fields = line.split(':');
                if let (Some(name), Some(_pw), Some(uid_field)) =
                    (fields.next(), fields.next(), fields.next())
                    && uid_field.parse::<u32>().is_ok_and(|u| u == uid)
                {
                    return Some(name.to_string());
                }
            }
        }
    }
    std::env::var("USER").ok().filter(|u| !u.is_empty())
}

/// Strips the trailing colon (and spaces) OpenSSH leaves on prompt
/// text and abbreviates home directories to `~` (Go `tidy`,
/// `ssh.go:126-135`).
fn tidy(s: &str) -> String {
    let trimmed = s.trim().trim_end_matches([':', ' ']);
    let mut out = trimmed.to_string();
    if let Some(user) = current_username() {
        out = replace_prefixed(&out, &format!("/Users/{user}"));
        out = replace_prefixed(&out, &format!("/home/{user}"));
    }
    if let Ok(home) = std::env::var("HOME") {
        out = replace_prefixed(&out, &home);
    }
    out
}

/// Replaces `dir` with `~` wherever it starts a path (Go
/// `replacePrefixed`, `ssh.go:138-144`).
fn replace_prefixed(s: &str, dir: &str) -> String {
    if dir.is_empty() || dir == "/" {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(idx) = rest.find(dir) {
        let after = &rest[idx + dir.len()..];
        let prev_ok = idx == 0
            || rest[..idx]
                .chars()
                .last()
                .is_some_and(|c| c.is_whitespace() || c == '\'' || c == '"');
        let next_ok = after.is_empty()
            || after
                .chars()
                .next()
                .is_some_and(|c| c == '/' || c.is_whitespace() || c == '\'' || c == '"');
        out.push_str(&rest[..idx]);
        if prev_ok && next_ok {
            out.push('~');
        } else {
            out.push_str(dir);
        }
        rest = after;
    }
    out.push_str(rest);
    out
}

fn host_key_host_regex() -> &'static regex::Regex {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        regex::Regex::new(r"authenticity of host '([^']+)'").expect("host key host regex")
    })
}

fn host_key_fingerprint_regex() -> &'static regex::Regex {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| {
        regex::Regex::new(r"(?m)^(\S+) key fingerprint is:?\s+(\S+?)\.?\s*$")
            .expect("host key fingerprint regex")
    })
}

/// Extracts host, key type, and fingerprint from an unknown-host-key
/// prompt (Go `hostKeyFromPrompt`, `ssh.go:278-286`).
fn host_key_from_prompt(prompt: &str) -> (String, String, String) {
    let host = host_key_host_regex()
        .captures(prompt)
        .and_then(|c| c.get(1).map(|m| m.as_str().to_string()))
        .unwrap_or_default();
    let (key_type, fingerprint) = host_key_fingerprint_regex()
        .captures(prompt)
        .map(|c| {
            (
                c.get(1).map(|m| m.as_str().to_string()).unwrap_or_default(),
                c.get(2).map(|m| m.as_str().to_string()).unwrap_or_default(),
            )
        })
        .unwrap_or_default();
    (host, key_type, fingerprint)
}

/// Cleans the remainder of a prompt naming a key (Go `keyPath`,
/// `ssh.go:291-302`).
fn key_path(rest: &str) -> String {
    let rest = rest.trim();
    if let Some((_, after_first_quote)) = rest.split_once('\'')
        && let Some((key, _)) = after_first_quote.split_once('\'')
        && !key.is_empty()
    {
        return key.to_string();
    }
    let end = rest.find(['?', '\n']).unwrap_or(rest.len());
    rest[..end]
        .trim()
        .trim_end_matches(['\'', ':'])
        .trim()
        .to_string()
}

/// Maps a byte offset in `lower` (the lowercased `prompt`) to the
/// corresponding byte offset in `prompt` by character position.
fn lower_offset_to_prompt_offset(prompt: &str, lower: &str, offset: usize) -> usize {
    let char_pos = lower[..offset].chars().count();
    prompt
        .char_indices()
        .nth(char_pos)
        .map(|(byte, _)| byte)
        .unwrap_or(prompt.len())
}

/// Extracts a short identifying hint from an askpass prompt (Go
/// `keyInfoFromPrompt`, `ssh.go:254-268`).
fn key_info_from_prompt(prompt: &str) -> String {
    let lower = prompt.to_lowercase();
    for prefix in [
        "passphrase for key",
        "passphrase for",
        "pin for key",
        "pin for",
        "allow use of key",
    ] {
        if let Some(i) = lower.find(prefix) {
            let start = lower_offset_to_prompt_offset(prompt, &lower, i + prefix.len());
            return tidy(&key_path(&prompt[start..]));
        }
    }
    if let Some(i) = lower.find("'s password") {
        let end = lower_offset_to_prompt_offset(prompt, &lower, i);
        return tidy(&prompt[..end]);
    }
    if let Some(i) = lower.find("password for ") {
        let start = lower_offset_to_prompt_offset(prompt, &lower, i + "password for ".len());
        return tidy(&prompt[start..]);
    }
    String::new()
}

impl PromptStyle {
    /// The short dialog heading (Go `ssh.go:147-162`).
    fn title(&self) -> &'static str {
        match self {
            PromptStyle::Touch => "Touch Your Security Key",
            PromptStyle::HostKey => "New Host",
            PromptStyle::KeyUse => "Use SSH Key",
            PromptStyle::Passphrase => "SSH Passphrase",
            PromptStyle::Pin => "Security Key PIN",
            PromptStyle::Password => "SSH Password",
        }
    }

    /// The hint shown under the message (Go `ssh.go:167-177`).
    fn key_info(&self, prompt: &str) -> String {
        match self {
            PromptStyle::Touch => String::new(),
            PromptStyle::HostKey => host_key_from_prompt(prompt).2,
            _ => key_info_from_prompt(prompt),
        }
    }

    /// Friendly description of what OpenSSH is asking (Go
    /// `ssh.go:181-215`); unrecognized phrasing falls back to the raw
    /// prompt text.
    fn message(&self, prompt: &str, key_info: &str) -> String {
        match self {
            PromptStyle::Touch => "Tap your security key to continue.".to_string(),
            PromptStyle::HostKey => {
                let (host, key_type, _) = host_key_from_prompt(prompt);
                if !host.is_empty() {
                    format!(
                        "OpenSSH has not seen {host} before. Trust its {}?",
                        format!("{key_type} key").trim()
                    )
                } else {
                    "OpenSSH has not seen this host before. Trust its key?".to_string()
                }
            }
            PromptStyle::KeyUse => {
                if !key_info.is_empty() {
                    format!("Something wants to use the SSH key at {key_info}.")
                } else {
                    "Something wants to use one of your SSH keys.".to_string()
                }
            }
            PromptStyle::Passphrase => {
                if !key_info.is_empty() {
                    format!("Unlock the SSH key at {key_info}.")
                } else {
                    "Unlock your SSH key.".to_string()
                }
            }
            PromptStyle::Pin => "Please enter the PIN for your security key:".to_string(),
            PromptStyle::Password => {
                if !key_info.is_empty() {
                    format!("OpenSSH needs the password for {key_info}.")
                } else if !tidy(prompt).is_empty() {
                    let mut trimmed = tidy(prompt);
                    if !(trimmed.ends_with('?') || trimmed.ends_with('.')) {
                        trimmed.push('.');
                    }
                    trimmed
                } else {
                    "OpenSSH needs your input.".to_string()
                }
            }
        }
    }
}

/// Classifies an OpenSSH askpass prompt and fills in the friendly
/// dialog copy (title/message/key-info), preserving the raw prompt
/// (Go `ParsePrompt`, `ssh.go:40-52`). The id is left empty for the
/// socket client/service to stamp.
pub fn parse_prompt(prompt: &str) -> SSHPromptRequest {
    let lower = prompt.to_lowercase();
    let kind = prompt_kind(&lower);
    let style = classify_style(&lower, kind);
    let key_info = style.key_info(prompt);
    let message = style.message(prompt, &key_info);
    SSHPromptRequest {
        id: String::new(),
        prompt: prompt.to_string(),
        key_info,
        kind: kind.to_string(),
        title: style.title().to_string(),
        message,
    }
}

/// Asks the installed workspace services for one credential,
/// mirroring Go's process-global singleton (`server.go` +
/// `prompt.go`): the zero-subscriber gate is sampled *before*
/// registering through the shared T2 selection helper — when no
/// service has an SSE subscriber the prompt is not registered at all
/// and [`AskpassError::NoPrompter`] fires (Go `ErrNoPrompter`).
pub async fn ssh_prompt_via_services(
    services: &[Arc<PromptService>],
    req: SSHPromptRequest,
    token: &CancellationToken,
) -> Result<String, AskpassError> {
    let (chosen, has_subscribers) = match choose_prompt_service(services) {
        Some(pair) => pair,
        None => return Err(AskpassError::NoPrompter),
    };
    if !has_subscribers {
        return Err(AskpassError::NoPrompter);
    }
    match chosen.ssh_prompt(req, token).await {
        SSHAnswerOutcome::Secret(secret) => Ok(secret),
        SSHAnswerOutcome::Cancelled => Err(AskpassError::Cancelled),
        SSHAnswerOutcome::ContextCancelled => {
            Err(AskpassError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()))
        }
        SSHAnswerOutcome::NoPrompter => Err(AskpassError::NoPrompter),
    }
}

/// Shows a touch notice through the first subscribed service, holding
/// it until `token` fires. With no subscriber anywhere the notice
/// returns immediately without registering (Go `Notice` stamp
/// fast-fail, `prompt.go:192-200`).
pub async fn ssh_notice_via_services(
    services: &[Arc<PromptService>],
    req: SSHPromptRequest,
    token: &CancellationToken,
) {
    let (chosen, has_subscribers) = match choose_prompt_service(services) {
        Some(pair) => pair,
        None => return,
    };
    if !has_subscribers {
        return;
    }
    chosen.ssh_notice(req, token).await;
}

/// JSON the askpass wrapper subprocess sends the host socket
/// (`server.go:24-26`): one `{"request": {...}}` per connection.
#[derive(Serialize)]
struct SocketRequest<'a> {
    request: &'a SSHPromptRequest,
}

/// Server-side decode of [`SocketRequest`].
#[derive(Deserialize)]
struct SocketRequestWire {
    request: SSHPromptRequest,
}

/// JSON the host sends back (`server.go:29-33`).
#[derive(Clone, Default, Serialize, Deserialize)]
struct SocketResponse {
    #[serde(default, skip_serializing_if = "str_is_empty_wire")]
    secret: String,
    #[serde(default, skip_serializing_if = "is_false_wire")]
    cancelled: bool,
    #[serde(default, skip_serializing_if = "str_is_empty_wire")]
    error: String,
}

fn str_is_empty_wire(s: &str) -> bool {
    s.is_empty()
}

fn is_false_wire(b: &bool) -> bool {
    !*b
}

/// Sends one prompt request to the host socket and returns the
/// answer (Go `AskCredentialOverSocket`, `server.go:200-243`). An
/// empty request id is stamped with a fresh uuid before sending.
/// Touch requests are never answered: this call blocks reading until
/// the host closes the connection (ssh kills the helper when the
/// touch lands, so in practice the process dies here) and then
/// reports the Go decode EOF error. The response `error` equal to
/// Go's `ErrNoPrompter` message maps back to
/// [`AskpassError::NoPrompter`] (Go loses that sentinel over the
/// socket; the distinction only matters to typed callers).
#[cfg(unix)]
pub async fn ask_credential_over_socket(
    socket_path: &Path,
    mut req: SSHPromptRequest,
    token: &CancellationToken,
) -> Result<String, AskpassError> {
    if req.id.is_empty() {
        req.id = new_uuid();
    }
    let is_touch = req.kind == SSH_KIND_TOUCH;
    let mut stream = tokio::select! {
        biased;
        _ = token.cancelled() => {
            return Err(AskpassError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()));
        }
        conn = UnixStream::connect(socket_path) => conn
            .map_err(|e| AskpassError::Message(format!("sshaskpass: connect to host socket: {e}")))?,
    };
    let mut line =
        serde_json::to_string(&SocketRequest { request: &req }).expect("prompt serializes");
    line.push('\n');
    stream
        .write_all(line.as_bytes())
        .await
        .map_err(|e| AskpassError::Message(format!("sshaskpass: write request: {e}")))?;
    let mut reader = tokio::io::BufReader::new(stream);
    if is_touch {
        // Host sends no response for a notice (server.go:182-185):
        // wait for EOF (host close / helper kill), then the decode
        // error Go's client would report.
        let mut buf = [0u8; 64];
        loop {
            let read = tokio::select! {
                biased;
                _ = token.cancelled() => {
                    return Err(AskpassError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()));
                }
                r = reader.read(&mut buf) => r,
            };
            match read {
                Ok(0) => {
                    return Err(AskpassError::Message(
                        "sshaskpass: read response: EOF".to_string(),
                    ));
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(AskpassError::Message(format!(
                        "sshaskpass: read response: {e}"
                    )));
                }
            }
        }
    }
    let mut buf: Vec<u8> = Vec::new();
    let read = tokio::select! {
        biased;
        _ = token.cancelled() => {
            return Err(AskpassError::Message(CONTEXT_CANCELLED_MESSAGE.to_string()));
        }
        r = reader.read_until(b'\n', &mut buf) => r,
    };
    let n = read.map_err(|e| AskpassError::Message(format!("sshaskpass: read response: {e}")))?;
    if n == 0 {
        return Err(AskpassError::Message(
            "sshaskpass: read response: EOF".to_string(),
        ));
    }
    let resp: SocketResponse = serde_json::from_slice(&buf)
        .map_err(|e| AskpassError::Message(format!("sshaskpass: read response: {e}")))?;
    if resp.cancelled {
        Err(AskpassError::Cancelled)
    } else if resp.error == ERR_NO_PROMPTER_MESSAGE {
        Err(AskpassError::NoPrompter)
    } else if !resp.error.is_empty() {
        Err(AskpassError::Message(resp.error))
    } else {
        Ok(resp.secret)
    }
}

/// Non-Unix stub: integrated askpass needs a unix socket.
#[cfg(not(unix))]
pub async fn ask_credential_over_socket(
    _socket_path: &Path,
    _req: SSHPromptRequest,
    _token: &CancellationToken,
) -> Result<String, AskpassError> {
    Err(AskpassError::Message(
        "sshaskpass: unavailable on this platform".to_string(),
    ))
}

/// Resolves one askpass prompt (Go `Answer`, `answer.go:20-34`): on
/// the driver terminal (`tty_path`, e.g. sshpass-owned `/dev/tty`)
/// when one is open and the prompt is not a touch, otherwise through
/// the host socket. No socket and no terminal is
/// [`AskpassError::NoSocket`].
pub async fn answer(
    prompt: &str,
    socket_path: Option<&Path>,
    tty_path: &Path,
    token: &CancellationToken,
) -> Result<String, AskpassError> {
    let req = parse_prompt(prompt);
    #[cfg(unix)]
    if req.kind != SSH_KIND_TOUCH
        && let Some(tty) = driver_terminal(tty_path)
    {
        return ask_terminal(tty, prompt, &req.kind).await;
    }
    let Some(socket_path) = socket_path.filter(|p| !p.as_os_str().is_empty()) else {
        return Err(AskpassError::NoSocket);
    };
    ask_credential_over_socket(socket_path, req, token).await
}

/// Opens the driver terminal read/write (Go `driverTerminal`,
/// `answer.go:39-45`); touch prompts never use it.
#[cfg(unix)]
fn driver_terminal(tty_path: &Path) -> Option<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tty_path)
        .ok()
}

/// Asks on the driver terminal the way OpenSSH would (Go
/// `askTerminal`, `answer.go:49-68`): secrets without echo,
/// confirmations with it.
#[cfg(unix)]
async fn ask_terminal(
    tty: std::fs::File,
    prompt: &str,
    kind: &str,
) -> Result<String, AskpassError> {
    let prompt = prompt.to_string();
    let kind = kind.to_string();
    tokio::task::spawn_blocking(move || ask_terminal_blocking(tty, &prompt, &kind))
        .await
        .unwrap_or_else(|_| {
            Err(AskpassError::Message(
                "sshaskpass: terminal prompt task panicked".to_string(),
            ))
        })
}

#[cfg(unix)]
fn ask_terminal_blocking(
    tty: std::fs::File,
    prompt: &str,
    kind: &str,
) -> Result<String, AskpassError> {
    use std::io::{BufRead as _, Write as _};
    use std::os::unix::io::AsRawFd as _;

    let mut writer = tty
        .try_clone()
        .map_err(|e| AskpassError::Message(e.to_string()))?;
    writer
        .write_all(prompt.as_bytes())
        .map_err(|e| AskpassError::Message(e.to_string()))?;

    let mut reader = std::io::BufReader::new(tty);
    if kind == SSH_KIND_CONFIRM {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) if line.is_empty() => Err(AskpassError::Message("EOF".to_string())),
            Ok(_) => Ok(line.trim_end_matches(['\r', '\n']).to_string()),
            Err(e) => Err(AskpassError::Message(e.to_string())),
        }
    } else {
        // Secret: echo off (canonical line editing stays), restore
        // afterwards, then a newline like Go writes after
        // `term.ReadPassword`.
        let fd = reader.get_ref().as_raw_fd();
        // SAFETY: `termios` is a plain C struct; zero-initializing it
        // for tcgetattr is the documented pattern.
        let mut original: libc::termios = unsafe { std::mem::zeroed() };
        let have_termios = unsafe { libc::tcgetattr(fd, &mut original) } == 0;
        if have_termios {
            let mut quiet = original;
            quiet.c_lflag &= !libc::ECHO;
            // SAFETY: fd is the open terminal; termios copies are POD.
            unsafe {
                libc::tcsetattr(fd, libc::TCSANOW, &quiet);
            }
        }
        let mut line = String::new();
        let result = match reader.read_line(&mut line) {
            Ok(0) if line.is_empty() && have_termios => {
                Err(AskpassError::Message("EOF".to_string()))
            }
            Ok(_) => Ok(trim_one_line_end(&line).to_string()),
            Err(e) => Err(AskpassError::Message(e.to_string())),
        };
        if have_termios {
            // SAFETY: restoring the termios captured above.
            unsafe {
                libc::tcsetattr(fd, libc::TCSANOW, &original);
            }
        }
        let _ = writer.write_all(b"\n");
        result
    }
}

#[cfg(unix)]
fn trim_one_line_end(line: &str) -> &str {
    let without_lf = line.strip_suffix('\n').unwrap_or(line);
    without_lf.strip_suffix('\r').unwrap_or(without_lf)
}

/// Runs the hidden `__ssh-askpass` program body (Go
/// `runSSHAskpass`, `internal/cmd/ssh_askpass.go:39-51`): the prompt
/// is argv joined with spaces; the answer (secret, or `"yes"` for a
/// confirm) is printed to stdout with one trailing newline and exit
/// 0. Any error prints nothing to stdout, reports on stderr, and
/// exits 1 (ssh aborts the authentication attempt). Secrets never
/// reach stderr.
pub async fn run_ssh_askpass(
    args: Vec<String>,
    socket: Option<PathBuf>,
    tty_path: &Path,
    stdout: &OutputSink,
    token: &CancellationToken,
) -> i32 {
    let prompt = args.join(" ");
    match answer(&prompt, socket.as_deref(), tty_path, token).await {
        Ok(secret) => {
            let mut out = secret;
            out.push('\n');
            stdout.write_all(out.as_bytes());
            0
        }
        Err(e) => {
            eprintln!("crush: ssh askpass: {e}");
            1
        }
    }
}

/// Writes the POSIX sh wrapper invoking the hidden `__ssh-askpass`
/// subcommand of `executable` (Go `WriteAskpassWrapper`,
/// `integration.go:78-91`): `0700` temp dir, `0755` script
/// `#!/bin/sh exec '<exe>' __ssh-askpass "$@"`. Returns
/// `(wrapper_path, wrapper_dir)`; the caller owns cleanup.
#[cfg(unix)]
pub fn write_ssh_askpass_wrapper(executable: &Path) -> std::io::Result<(PathBuf, PathBuf)> {
    write_ssh_askpass_wrapper_at(executable, &std::env::temp_dir())
}

#[cfg(unix)]
fn write_ssh_askpass_wrapper_at(
    executable: &Path,
    base: &Path,
) -> std::io::Result<(PathBuf, PathBuf)> {
    let dir = make_temp_dir_0700_at(base, "crush-sshaskpass-")?;
    let path = dir.join("ssh-askpass");
    let script = format!(
        "#!/bin/sh\nexec {} __ssh-askpass \"$@\"\n",
        shell_quote(&executable.to_string_lossy())
    );
    match std::fs::write(&path, script) {
        Ok(()) => {}
        Err(e) => {
            let _ = std::fs::remove_dir_all(&dir);
            return Err(e);
        }
    }
    use std::os::unix::fs::PermissionsExt as _;
    if let Err(e) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)) {
        let _ = std::fs::remove_dir_all(&dir);
        return Err(e);
    }
    Ok((path, dir))
}

/// Non-Unix stub: no POSIX shell wrapper (Go disables on Windows).
#[cfg(not(unix))]
pub fn write_ssh_askpass_wrapper(_executable: &Path) -> std::io::Result<(PathBuf, PathBuf)> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "integrated ssh askpass requires a POSIX shell",
    ))
}

/// Process-global integrated ssh askpass (Go `integrationCfg`,
/// `integration.go:20-23`): wrapper script + prompt socket owned by
/// the server process, in dirs separate from pinentry's, started
/// once (not per workspace).
pub struct SshAskpassIntegration {
    wrapper_dir: PathBuf,
    socket_dir: PathBuf,
    socket_path: PathBuf,
    wrapper_path: PathBuf,
    shutdown: CancellationToken,
    accept_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for SshAskpassIntegration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SshAskpassIntegration")
            .field("socket_path", &self.socket_path)
            .field("wrapper_path", &self.wrapper_path)
            .finish_non_exhaustive()
    }
}

static GLOBAL_INTEGRATION: Mutex<Option<Arc<SshAskpassIntegration>>> = Mutex::new(None);

/// The process-global integration, if started (Go
/// `IntegrationEnabled`/`AskpassEnv` source).
pub fn global_integration() -> Option<Arc<SshAskpassIntegration>> {
    GLOBAL_INTEGRATION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// Installs/clears the process-global integration (server startup
/// and shutdown).
pub fn set_global_integration(integration: Option<Arc<SshAskpassIntegration>>) {
    *GLOBAL_INTEGRATION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = integration;
}

impl SshAskpassIntegration {
    /// Starts the integration (Go `StartIntegration` /
    /// `startIntegration`, `server.go:53-138`): writes the wrapper,
    /// binds `ssh.sock` (`0600`) in a `0700` temp dir, and serves
    /// prompt connections until [`Self::shutdown`] or drop.
    /// `provider` supplies the installed workspaces' prompt services
    /// per connection; `prompt_timeout` bounds one wait (Go: 10m).
    #[cfg(unix)]
    pub fn start(
        executable: &Path,
        provider: ServicesProvider,
        prompt_timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        Self::start_at(executable, &std::env::temp_dir(), provider, prompt_timeout)
    }

    /// [`Self::start`] with an explicit temp base (start-failure
    /// tests point it at an unwritable location).
    #[cfg(unix)]
    pub(crate) fn start_at(
        executable: &Path,
        temp_base: &Path,
        provider: ServicesProvider,
        prompt_timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        let (wrapper_path, wrapper_dir) = write_ssh_askpass_wrapper_at(executable, temp_base)?;
        let socket_dir = match make_temp_dir_0700_at(temp_base, "crush-sshaskpass-sock-") {
            Ok(dir) => dir,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        };
        let socket_path = socket_dir.join("ssh.sock");
        let listener = match UnixListener::bind(&socket_path) {
            Ok(listener) => listener,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&socket_dir);
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        };
        {
            use std::os::unix::fs::PermissionsExt as _;
            if let Err(e) =
                std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))
            {
                let _ = std::fs::remove_dir_all(&socket_dir);
                let _ = std::fs::remove_dir_all(&wrapper_dir);
                return Err(e);
            }
        }
        let shutdown = CancellationToken::new();
        let accept_task = {
            let shutdown = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        accepted = listener.accept() => match accepted {
                            Ok((stream, _)) => {
                                let provider = provider.clone();
                                let conn_shutdown = shutdown.clone();
                                tokio::spawn(async move {
                                    handle_connection(stream, provider, prompt_timeout, conn_shutdown).await;
                                });
                            }
                            Err(_) => break,
                        },
                    }
                }
            })
        };
        Ok(Arc::new(SshAskpassIntegration {
            wrapper_dir,
            socket_dir,
            socket_path,
            wrapper_path,
            shutdown,
            accept_task: Mutex::new(Some(accept_task)),
        }))
    }

    /// Non-Unix stub: integrated askpass is unix-only.
    #[cfg(not(unix))]
    pub fn start(
        _executable: &Path,
        _provider: ServicesProvider,
        _prompt_timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "integrated ssh askpass requires unix",
        ))
    }

    /// Prompt socket path (`CRUSH_SSH_SOCK` value).
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Wrapper script path (`SSH_ASKPASS` value).
    pub fn wrapper_path(&self) -> &Path {
        &self.wrapper_path
    }

    /// Environment redirecting OpenSSH prompts to the wrapper for
    /// spawned processes (Go `AskpassEnv`, `integration.go:57-68`).
    pub fn askpass_env(&self) -> Vec<(String, String)> {
        vec![
            (
                "SSH_ASKPASS".to_string(),
                self.wrapper_path.to_string_lossy().into_owned(),
            ),
            ("SSH_ASKPASS_REQUIRE".to_string(), "force".to_string()),
            (
                "CRUSH_SSH_SOCK".to_string(),
                self.socket_path.to_string_lossy().into_owned(),
            ),
        ]
    }

    /// Stops accepting: cancels the shutdown token and aborts the
    /// accept task (it does not join it). Per-connection tasks are
    /// untracked; in-flight prompts end via their token, a child of
    /// the shutdown token.
    pub fn shutdown(&self) {
        self.shutdown.cancel();
        if let Some(task) = self
            .accept_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            task.abort();
        }
    }
}

impl Drop for SshAskpassIntegration {
    fn drop(&mut self) {
        self.shutdown();
        let _ = std::fs::remove_dir_all(&self.socket_dir);
        let _ = std::fs::remove_dir_all(&self.wrapper_dir);
    }
}

/// Serves one wrapper connection (Go `handleConnection`,
/// `server.go:155-194`): decode one JSON request; a touch kind is
/// shown as a notice held until the connection dies (ssh kills the
/// helper when the touch lands) with no response; any other kind
/// prompts until answered/cancelled/timed out and answers with one
/// JSON response. The wrapper sends nothing after its request, so
/// the read side only returns at hangup — that cancels the prompt
/// token (Go's watcher goroutine).
#[cfg(unix)]
async fn handle_connection(
    stream: UnixStream,
    provider: ServicesProvider,
    prompt_timeout: Duration,
    shutdown: CancellationToken,
) {
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::new(read_half);
    let mut line: Vec<u8> = Vec::new();
    match reader.read_until(b'\n', &mut line).await {
        Ok(0) | Err(_) => return,
        Ok(_) => {}
    }
    let wire: SocketRequestWire = match serde_json::from_slice(&line) {
        Ok(wire) => wire,
        Err(_) => return,
    };

    // Child of server shutdown: cancelling the server token cancels
    // every in-flight prompt, exactly like Go's ctx tree.
    let token = shutdown.child();
    {
        let timer = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(prompt_timeout).await;
            timer.cancel();
        });
    }
    {
        let watcher_token = token.clone();
        let mut rest = reader.into_inner();
        tokio::spawn(async move {
            let mut buf = [0u8; 1];
            loop {
                match rest.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        watcher_token.cancel();
                        break;
                    }
                    Ok(_) => {}
                }
            }
        });
    }

    let services = provider();
    if wire.request.kind == SSH_KIND_TOUCH {
        // Never answered: ssh ignores the helper's output and kills
        // it when the touch lands, ending the token above.
        ssh_notice_via_services(&services, wire.request, &token).await;
        return;
    }
    let resp = match ssh_prompt_via_services(&services, wire.request, &token).await {
        Ok(secret) => SocketResponse {
            secret,
            cancelled: false,
            error: String::new(),
        },
        Err(AskpassError::Cancelled) => SocketResponse {
            secret: String::new(),
            cancelled: true,
            error: String::new(),
        },
        Err(AskpassError::NoPrompter) => SocketResponse {
            secret: String::new(),
            cancelled: false,
            error: ERR_NO_PROMPTER_MESSAGE.to_string(),
        },
        Err(AskpassError::NoSocket) => SocketResponse {
            secret: String::new(),
            cancelled: false,
            error: ERR_NO_SOCKET_MESSAGE.to_string(),
        },
        Err(AskpassError::Message(m)) => SocketResponse {
            secret: String::new(),
            cancelled: false,
            error: m,
        },
    };
    let mut out = serde_json::to_string(&resp).expect("socket response serializes");
    out.push('\n');
    let _ = write_half.write_all(out.as_bytes()).await;
    let _ = write_half.shutdown().await;
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::UnixStream;

    use crate::broker::Broker;
    use crate::pinentry::{OutputSink, ServicesProvider};
    use crate::prompt_service::PromptService;
    use crate::proto::SSHPromptRequest;
    use crate::supervisor::CancellationToken;

    use super::{
        AskpassError, SshAskpassIntegration, answer, ask_credential_over_socket, classify_prompt,
        current_username, parse_prompt, run_ssh_askpass, ssh_prompt_via_services, tidy,
        write_ssh_askpass_wrapper,
    };

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "crush-sshaskpass-test-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn service(ws: &str) -> (Arc<PromptService>, Broker) {
        let broker = Broker::new();
        (Arc::new(PromptService::new(ws, broker.clone())), broker)
    }

    fn provider(services: Vec<Arc<PromptService>>) -> ServicesProvider {
        Arc::new(move || services.clone())
    }

    fn mem_sink() -> (OutputSink, Arc<Mutex<Vec<u8>>>) {
        let buf = Arc::new(Mutex::new(Vec::new()));
        (OutputSink::Memory(buf.clone()), buf)
    }

    fn no_tty(root: &Path) -> PathBuf {
        root.join("no-such-tty")
    }

    async fn wait_pending(svc: &PromptService) -> SSHPromptRequest {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while svc.pending_ssh().is_none() {
            assert!(std::time::Instant::now() < deadline, "prompt registered");
            tokio::task::yield_now().await;
        }
        svc.pending_ssh().expect("pending")
    }

    fn spawn_answer(
        svc: Arc<PromptService>,
        secret: &str,
    ) -> tokio::task::JoinHandle<SSHPromptRequest> {
        let secret = secret.to_string();
        tokio::spawn(async move {
            let req = wait_pending(&svc).await;
            assert!(svc.answer_ssh(&req.id, &secret), "answer resolves");
            req
        })
    }

    fn spawn_cancel(svc: Arc<PromptService>) -> tokio::task::JoinHandle<SSHPromptRequest> {
        tokio::spawn(async move {
            let req = wait_pending(&svc).await;
            assert!(svc.cancel_ssh(&req.id), "cancel resolves");
            req
        })
    }

    #[test]
    fn sshaskpass_tidy_abbreviates_current_home() {
        if let Some(user) = current_username() {
            assert_eq!(
                tidy(&format!("/home/{user}/.ssh/id_ed25519")),
                "~/.ssh/id_ed25519"
            );
        }
    }

    #[test]
    fn sshaskpass_classify_prompt_rows() {
        let cases: &[(&str, &str, &str)] = &[
            (
                "deploy@example.com's password: ",
                "password",
                "deploy@example.com",
            ),
            (
                "Deploy@Example.com's password: ",
                "password",
                "Deploy@Example.com",
            ),
            (
                "Enter passphrase for key '/srv/crush-test-keys/.ssh/id_ed25519': ",
                "password",
                "/srv/crush-test-keys/.ssh/id_ed25519",
            ),
            (
                "Confirm user presence for key ECDSA-SK SHA256:abcdef",
                "touch",
                "",
            ),
            (
                "Please touch the device. Confirm user presence for key ECDSA-SK SHA256:abcdef",
                "touch",
                "",
            ),
            (
                "Are you sure you want to continue connecting (yes/no/[fingerprint])?",
                "confirm",
                "",
            ),
            (
                "Allow use of key /srv/crush-test-keys/.ssh/id_ed25519?\nKey fingerprint: SHA256:abcdef",
                "confirm",
                "",
            ),
            ("Verification code: ", "password", ""),
        ];
        for (prompt, want_kind, want_key_info) in cases {
            let (kind, key_info) = classify_prompt(prompt);
            assert_eq!(kind, *want_kind, "kind for {prompt:?}");
            assert_eq!(key_info, *want_key_info, "key_info for {prompt:?}");
        }
    }

    #[test]
    fn sshaskpass_parse_prompt_rows() {
        struct Row {
            prompt: &'static str,
            kind: &'static str,
            key_info: &'static str,
            title: &'static str,
            message: &'static str,
        }
        let rows: &[Row] = &[
            Row {
                prompt: "deploy@example.com's password: ",
                kind: "password",
                key_info: "deploy@example.com",
                title: "SSH Password",
                message: "OpenSSH needs the password for deploy@example.com.",
            },
            Row {
                prompt: "Enter passphrase for key '/srv/crush-test-keys/.ssh/id_ed25519': ",
                kind: "password",
                key_info: "/srv/crush-test-keys/.ssh/id_ed25519",
                title: "SSH Passphrase",
                message: "Unlock the SSH key at /srv/crush-test-keys/.ssh/id_ed25519.",
            },
            Row {
                prompt: "Enter PIN for key '/srv/crush-test-keys/.ssh/id_ed25519_sk': ",
                kind: "password",
                key_info: "/srv/crush-test-keys/.ssh/id_ed25519_sk",
                title: "Security Key PIN",
                message: "Please enter the PIN for your security key:",
            },
            Row {
                prompt: "Are you sure you want to continue connecting (yes/no/[fingerprint])?",
                kind: "confirm",
                key_info: "",
                title: "New Host",
                message: "OpenSSH has not seen this host before. Trust its key?",
            },
            Row {
                prompt: "The authenticity of host 'beef (100.64.0.3)' can't be established.\n\
                        ED25519 key fingerprint is SHA256:Kx3nZ0h1nqk8m3QYV9Z5Qk2b0dF7Yw3sXo4n0eJt6aE.\n\
                        This key is not known by any other names.\n\
                        Are you sure you want to continue connecting (yes/no/[fingerprint])? ",
                kind: "confirm",
                key_info: "SHA256:Kx3nZ0h1nqk8m3QYV9Z5Qk2b0dF7Yw3sXo4n0eJt6aE",
                title: "New Host",
                message: "OpenSSH has not seen beef (100.64.0.3) before. Trust its ED25519 key?",
            },
            Row {
                prompt: "The authenticity of host 'github.com (140.82.114.3)' can't be established.\n\
                        ED25519 key fingerprint is: SHA256:+DiY3wvvV6TuJJhbpZisF/zLDA0zPMSvHdkr4UvCOqU\n\
                        This key is not known by any other names.\n\
                        Are you sure you want to continue connecting (yes/no/[fingerprint])? ",
                kind: "confirm",
                key_info: "SHA256:+DiY3wvvV6TuJJhbpZisF/zLDA0zPMSvHdkr4UvCOqU",
                title: "New Host",
                message: "OpenSSH has not seen github.com (140.82.114.3) before. Trust its ED25519 key?",
            },
            Row {
                prompt: "Allow use of key /srv/crush-test-keys/.ssh/id_ed25519?\nKey fingerprint: SHA256:abcdef",
                kind: "confirm",
                key_info: "/srv/crush-test-keys/.ssh/id_ed25519",
                title: "Use SSH Key",
                message: "Something wants to use the SSH key at /srv/crush-test-keys/.ssh/id_ed25519.",
            },
            Row {
                prompt: "Confirm user presence for key ECDSA-SK SHA256:abcdef",
                kind: "touch",
                key_info: "",
                title: "Touch Your Security Key",
                message: "Tap your security key to continue.",
            },
            Row {
                prompt: "Verification code: ",
                kind: "password",
                key_info: "",
                title: "SSH Password",
                message: "Verification code.",
            },
        ];
        for row in rows {
            let req = parse_prompt(row.prompt);
            assert_eq!(req.prompt, row.prompt, "raw prompt preserved");
            assert_eq!(req.kind, row.kind, "kind for {:?}", row.prompt);
            assert_eq!(req.key_info, row.key_info, "key_info for {:?}", row.prompt);
            assert_eq!(req.title, row.title, "title for {:?}", row.prompt);
            assert_eq!(req.message, row.message, "message for {:?}", row.prompt);
            assert!(
                req.id.is_empty(),
                "parse leaves id empty for socket stamping"
            );
        }
    }

    #[tokio::test]
    async fn sshaskpass_wrapper_script_and_integration_env() {
        let root = temp_root("wrapper");
        let (path, dir) =
            write_ssh_askpass_wrapper(Path::new("/path/to/crush app")).expect("wrapper writes");
        let content = std::fs::read_to_string(&path).expect("read wrapper");
        assert_eq!(
            content,
            "#!/bin/sh\nexec '/path/to/crush app' __ssh-askpass \"$@\"\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&path)
                    .expect("stat wrapper")
                    .permissions()
                    .mode()
                    & 0o777,
                0o755,
                "wrapper file mode"
            );
            assert_eq!(
                std::fs::metadata(&dir)
                    .expect("stat wrapper dir")
                    .permissions()
                    .mode()
                    & 0o777,
                0o700,
                "wrapper dir mode"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);

        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let env = integ.askpass_env();
        assert_eq!(
            env,
            vec![
                (
                    "SSH_ASKPASS".to_string(),
                    integ.wrapper_path().to_string_lossy().into_owned()
                ),
                ("SSH_ASKPASS_REQUIRE".to_string(), "force".to_string()),
                (
                    "CRUSH_SSH_SOCK".to_string(),
                    integ.socket_path().to_string_lossy().into_owned()
                ),
            ]
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(integ.socket_path())
                    .expect("stat socket")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600,
                "socket mode"
            );
        }
        let wrapper_path = integ.wrapper_path().to_path_buf();
        let socket_path = integ.socket_path().to_path_buf();
        drop(integ);
        assert!(!wrapper_path.exists(), "wrapper removed on drop");
        assert!(!socket_path.exists(), "socket removed on drop");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sshaskpass_socket_server_secret_and_cancel_roundtrip() {
        let root = temp_root("sockround");
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let token = CancellationToken::new();

        let answerer = spawn_answer(svc.clone(), "socket-secret");
        let req = parse_prompt("deploy@example.com's password: ");
        let secret = ask_credential_over_socket(&sock, req, &token)
            .await
            .expect("secret over socket");
        assert_eq!(secret, "socket-secret");
        let seen = answerer.await.expect("answerer");
        assert_eq!(seen.prompt, "deploy@example.com's password: ");
        assert_eq!(seen.kind, "password");
        assert_eq!(seen.key_info, "deploy@example.com");
        assert_eq!(seen.title, "SSH Password");
        assert_eq!(
            seen.message,
            "OpenSSH needs the password for deploy@example.com."
        );
        assert!(!seen.id.is_empty(), "client stamps a uuid id");

        let canceller = spawn_cancel(svc.clone());
        let cancelled = ask_credential_over_socket(&sock, parse_prompt("prompt"), &token).await;
        assert_eq!(cancelled, Err(AskpassError::Cancelled));
        canceller.await.expect("canceller");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sshaskpass_socket_no_subscriber_no_prompter() {
        let (svc, _broker) = service("ws1");
        // No subscription kept alive: Go ErrNoPrompter gate.
        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let token = CancellationToken::new();
        let outcome =
            ask_credential_over_socket(integ.socket_path(), parse_prompt("pw: "), &token).await;
        assert_eq!(outcome, Err(AskpassError::NoPrompter));
        assert!(
            svc.pending_ssh().is_none(),
            "no-subscriber gate must not register a prompt"
        );
    }

    #[tokio::test]
    async fn sshaskpass_prompt_via_services_routes_to_subscribed() {
        let (svc1, _b1) = service("ws1");
        let (svc2, broker2) = service("ws2");
        let _sub2 = broker2.subscribe("ws2");
        let token = CancellationToken::new();
        let answerer = spawn_answer(svc2.clone(), "routed-secret");
        let out = ssh_prompt_via_services(
            &[svc1.clone(), svc2],
            parse_prompt("user@host's password: "),
            &token,
        )
        .await;
        assert_eq!(out, Ok("routed-secret".to_string()));
        answerer.await.expect("answerer");
        assert!(
            svc1.pending_ssh().is_none(),
            "unsubscribed service untouched"
        );
    }

    #[tokio::test]
    async fn sshaskpass_program_prints_answer_and_confirm_yes() {
        let root = temp_root("program");
        let (svc, broker) = service("ws1");
        let _sub = broker.subscribe("ws1");
        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![svc.clone()]),
            Duration::from_secs(10),
        )
        .expect("integration starts");
        let sock = integ.socket_path().to_path_buf();
        let tty = no_tty(&root);
        let token = CancellationToken::new();

        // Password: argv is joined with spaces (Go strings.Join), the
        // secret is printed to stdout with one trailing newline.
        let answerer = spawn_answer(svc.clone(), "hunter2");
        let (stdout_sink, out_buf) = mem_sink();
        let code = run_ssh_askpass(
            vec!["deploy@example.com's".to_string(), "password:".to_string()],
            Some(sock.clone()),
            &tty,
            &stdout_sink,
            &token,
        )
        .await;
        answerer.await.expect("answerer");
        assert_eq!(code, 0, "answered password exits 0");
        assert_eq!(
            String::from_utf8(out_buf.lock().expect("out").clone()).expect("utf8"),
            "hunter2\n",
            "exactly secret + newline on stdout"
        );

        // Confirm: the UI answers "yes"; the program prints it verbatim.
        let answerer = spawn_answer(svc.clone(), "yes");
        let (stdout_sink, out_buf) = mem_sink();
        let code = run_ssh_askpass(
            vec![
                "Are you sure you want to continue connecting (yes/no/[fingerprint])?".to_string(),
            ],
            Some(sock.clone()),
            &tty,
            &stdout_sink,
            &token,
        )
        .await;
        let seen = answerer.await.expect("answerer");
        assert_eq!(seen.kind, "confirm", "host-key prompt routes as confirm");
        assert_eq!(code, 0, "answered confirm exits 0");
        assert_eq!(
            String::from_utf8(out_buf.lock().expect("out").clone()).expect("utf8"),
            "yes\n"
        );

        // Cancelled: nothing on stdout, exit 1 (ssh aborts the attempt).
        let canceller = spawn_cancel(svc.clone());
        let (stdout_sink, out_buf) = mem_sink();
        let code = run_ssh_askpass(
            vec!["deploy@example.com's password: ".to_string()],
            Some(sock.clone()),
            &tty,
            &stdout_sink,
            &token,
        )
        .await;
        canceller.await.expect("canceller");
        assert_eq!(code, 1, "cancelled prompt exits non-zero");
        assert!(
            out_buf.lock().expect("out").is_empty(),
            "cancel prints nothing to stdout"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sshaskpass_program_no_socket_no_tty_errors() {
        let root = temp_root("nosock");
        let tty = no_tty(&root);
        let token = CancellationToken::new();

        // No socket env and no driver terminal: Go ErrNoSocket.
        let err = answer("user@host's password: ", None, &tty, &token)
            .await
            .expect_err("no socket configured");
        assert_eq!(err, AskpassError::NoSocket);
        assert_eq!(
            err.to_string(),
            "no ssh prompt socket configured (askpass unavailable)"
        );

        // An empty socket path is the same as unset (Go `socketPath == ""`).
        let err = answer("user@host's password: ", Some(Path::new("")), &tty, &token)
            .await
            .expect_err("empty socket path");
        assert_eq!(err, AskpassError::NoSocket);

        // Touch prompts never use the driver terminal (Go driverTerminal):
        // even with an existing tty file and no socket, the outcome is
        // ErrNoSocket, never a terminal read.
        let tty_file = root.join("tty");
        std::fs::write(&tty_file, "").expect("tty file");
        let err = answer(
            "Confirm user presence for key ECDSA-SK SHA256:abcdef",
            None,
            &tty_file,
            &token,
        )
        .await
        .expect_err("touch goes to the UI socket only");
        assert_eq!(err, AskpassError::NoSocket);

        // Program level: exit 1, nothing on stdout.
        let (stdout_sink, out_buf) = mem_sink();
        let code = run_ssh_askpass(
            vec!["user@host's password: ".to_string()],
            None,
            &tty,
            &stdout_sink,
            &token,
        )
        .await;
        assert_eq!(code, 1);
        assert!(
            out_buf.lock().expect("out").is_empty(),
            "no stdout on error"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sshaskpass_touch_notice_holds_until_disconnect() {
        let root = temp_root("touch");
        let (svc, broker) = service("ws1");
        let mut sub = broker.subscribe("ws1");
        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![svc.clone()]),
            Duration::from_secs(30),
        )
        .expect("integration starts");

        let mut stream = UnixStream::connect(integ.socket_path())
            .await
            .expect("connect");
        let mut req = parse_prompt("Confirm user presence for key ECDSA-SK SHA256:abcdef");
        req.id = "touch-1".to_string();
        let wire = serde_json::json!({ "request": req }).to_string() + "\n";
        stream.write_all(wire.as_bytes()).await.expect("write req");

        // The host shows the notice (must-deliver) but sends no answer:
        // ssh kills the helper when the touch lands, which is what ends
        // the notice (Go server.go touch branch).
        let ev = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event")
            .expect("request event");
        assert_eq!(
            ev.payload_type,
            crate::events::payload_type::SSH_PROMPT_REQUEST
        );
        assert_eq!(ev.payload["payload"]["id"], "touch-1");
        assert_eq!(ev.payload["payload"]["kind"], "touch");
        assert!(
            svc.pending_ssh().is_none(),
            "notices take no pending slot (unanswerable)"
        );

        let mut buf = [0u8; 16];
        let waiting = tokio::time::timeout(Duration::from_millis(150), stream.read(&mut buf)).await;
        assert!(
            waiting.is_err(),
            "host sends no response for a touch notice"
        );

        // Helper disconnect (ssh killed it after the touch): the host's
        // read watcher cancels the notice token and dismisses the dialog.
        drop(stream);
        let notif = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("notification")
            .expect("notification event");
        assert_eq!(
            notif.payload_type,
            crate::events::payload_type::SSH_PROMPT_NOTIFICATION
        );
        assert_eq!(notif.payload["type"], "updated");
        assert_eq!(
            notif.payload["payload"],
            serde_json::json!({ "request_id": "touch-1" })
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn sshaskpass_touch_client_waits_for_eof() {
        // The wrapper program for a touch prompt blocks reading the
        // socket until the host closes it (or ssh kills the helper);
        // token cancellation drops the connection, which is the
        // disconnect that ends the host-side notice.
        let root = temp_root("toucheof");
        let (svc, broker) = service("ws1");
        let mut sub = broker.subscribe("ws1");
        let integ = SshAskpassIntegration::start(
            Path::new("/bin/crush"),
            provider(vec![svc.clone()]),
            Duration::from_secs(30),
        )
        .expect("integration starts");
        let tty = no_tty(&root);
        let token = CancellationToken::new();
        let sock = integ.socket_path().to_path_buf();
        let client_token = token.clone();
        let client = tokio::spawn(async move {
            answer(
                "Confirm user presence for key ECDSA-SK SHA256:abcdef",
                Some(&sock),
                &tty,
                &client_token,
            )
            .await
        });

        let ev = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("event")
            .expect("notice event");
        assert_eq!(ev.payload["payload"]["kind"], "touch");
        let notice_id = ev.payload["payload"]["id"]
            .as_str()
            .expect("notice id")
            .to_string();
        assert!(
            !client.is_finished(),
            "touch client still waiting while the notice is held"
        );

        token.cancel();
        let outcome = client.await.expect("client task");
        assert_eq!(
            outcome,
            Err(AskpassError::Message("context canceled".to_string()))
        );

        let notif = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("notification")
            .expect("dismissal event");
        assert_eq!(
            notif.payload["payload"]["request_id"],
            serde_json::json!(notice_id),
            "dismissal carries the notice id: {notif:?}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn sshaskpass_start_failure_leaves_no_partial_dirs() {
        let root = temp_root("startfail");
        // Socket/wrapper temp base is a regular file: dir creation fails
        // (Go app.go: warn + continue strip-only). No partial dirs leak.
        let base = root.join("not-a-dir");
        std::fs::write(&base, "x").expect("base file");
        let before: Vec<_> = std::fs::read_dir(&root)
            .expect("root")
            .map(|e| e.expect("entry").file_name())
            .collect();

        let result = SshAskpassIntegration::start_at(
            Path::new("/bin/crush"),
            &base,
            provider(vec![]),
            Duration::from_secs(10),
        );
        assert!(result.is_err(), "start failure surfaces as an error");

        let after: Vec<_> = std::fs::read_dir(&root)
            .expect("root")
            .map(|e| e.expect("entry").file_name())
            .collect();
        assert_eq!(before, after, "failed start leaves no partial temp dirs");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn sshaskpass_error_debug_redacts_and_messages_match_go() {
        assert_eq!(
            AskpassError::Cancelled.to_string(),
            "ssh prompt cancelled by user"
        );
        assert_eq!(
            AskpassError::NoPrompter.to_string(),
            "no ssh prompt listener available"
        );
        let rendered = format!("{:?}", AskpassError::Cancelled);
        assert!(!rendered.contains("secret"), "{rendered}");
    }
}
