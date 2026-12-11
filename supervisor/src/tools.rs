//! Tool registry and the shell tool.
//!
//! Ports Go's `internal/agent/tools/shell.go` execution flow, its
//! safe-command list (`tools/safe.go`) and deny list
//! (`tools/shell.go` `defaultBlockedCommands` + `blockFuncs`, matched
//! through `internal/shell/shell.go` `CheckCommand` and
//! `internal/shell/wrappers.go` `ResolveArgv`): the `shell` registry
//! entry registers a `permission_check` (fail-closed gate input:
//! safe-list / dangerous-blocklist classification) and dispatches
//! through the P3 background manager + foreground runner. Output is
//! formatted by a tool-side port of Go's `formatOutput` /
//! `TruncateOutput` / `shell.Describe` (distinct from the bang
//! endpoint's `supervisor::format_output`).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

use crate::background::BackgroundShellManager;
use crate::broker::Broker;
use crate::config_sync::ConfigSnapshot;
use crate::gate::PermissionCheckReq;
use crate::proto;
use crate::provider::{ToolCall, ToolCtx, ToolDef, ToolDispatcher};
use crate::supervisor::{ForegroundOutcome, INTERRUPTED_TOOL_CALL_RESULT, Supervisor};
use crate::workspace::Registry;

/// Go `ShellToolName`.
pub const SHELL_TOOL_NAME: &str = "shell";
/// Go `MaxOutputLength`: per-stream output width kept in a result.
pub const MAX_OUTPUT_LENGTH: usize = 30_000;
/// Go `ShellNoOutput`: result content for a command with no output.
pub const SHELL_NO_OUTPUT: &str = "no output";
/// Go `DefaultAutoBackgroundAfter`, in seconds.
const DEFAULT_AUTO_BACKGROUND_AFTER_SECS: i64 = 60;

// --- Shell parameters ---------------------------------------------------------

/// Parsed `shell` tool parameters (Go `ShellParams`).
#[derive(Debug, Clone, Default)]
struct ShellParams {
    description: String,
    command: String,
    workdir: Option<String>,
    background: bool,
    timeout: i64,
}

/// Parses and type-checks the call input JSON. Every failure names
/// the offending field (the brief's parse-error contract); an empty
/// `command` parses fine and is rejected by the caller with Go's
/// `missing command` text.
fn parse_shell_params(input: &str) -> Result<ShellParams, String> {
    let value: Value =
        serde_json::from_str(input).map_err(|e| format!("invalid shell parameters: {e}"))?;
    let Some(obj) = value.as_object() else {
        return Err("invalid shell parameters: expected a JSON object".to_string());
    };
    let required_string = |field: &str| -> Result<String, String> {
        match obj.get(field) {
            Some(Value::String(s)) => Ok(s.clone()),
            Some(_) => Err(format!("invalid shell parameter: {field} must be a string")),
            None => Err(format!("missing required parameter: {field}")),
        }
    };
    let description = required_string("description")?;
    let command = required_string("command")?;
    let workdir = match obj.get("workdir") {
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => {
            return Err("invalid shell parameter: workdir must be a string".to_string());
        }
        None => None,
    };
    let background = match obj.get("background") {
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err("invalid shell parameter: background must be a boolean".to_string());
        }
        None => false,
    };
    let timeout = match obj.get("timeout") {
        Some(v) => shell_timeout_value(v)
            .ok_or_else(|| "invalid shell parameter: timeout must be an integer".to_string())?,
        None => 0,
    };
    Ok(ShellParams {
        description,
        command,
        workdir,
        background,
        timeout,
    })
}

fn shell_timeout_value(value: &Value) -> Option<i64> {
    if let Some(n) = value.as_i64() {
        return Some(n);
    }
    if let Some(u) = value.as_u64() {
        return i64::try_from(u).ok();
    }
    let f = value.as_f64()?;
    if f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
        Some(f as i64)
    } else {
        None
    }
}

// --- Registry -----------------------------------------------------------------

/// The production tool registry: every tool entry with its schema,
/// permission check, and executor. Currently the `shell` tool (file
/// tools follow in P4 Task 4 behind the same dispatcher shape).
pub struct ToolRegistry {
    workspace_id: String,
    registry: Registry,
    background: Arc<BackgroundShellManager>,
    broker: Broker,
}

impl std::fmt::Debug for ToolRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRegistry")
            .field("workspace_id", &self.workspace_id)
            .field("tool", &SHELL_TOOL_NAME)
            .finish_non_exhaustive()
    }
}

impl ToolRegistry {
    /// Builds the registry for one workspace over the shared
    /// registry, background manager, and event broker.
    pub fn new(
        workspace_id: impl Into<String>,
        registry: Registry,
        background: Arc<BackgroundShellManager>,
        broker: Broker,
    ) -> Self {
        ToolRegistry {
            workspace_id: workspace_id.into(),
            registry,
            background,
            broker,
        }
    }

    /// The workspace's synced config snapshot, read fresh per call
    /// so permission config reloads apply without recreating the
    /// dispatcher (mirrors the supervisor's per-dispatch reads).
    fn workspace_snapshot(&self) -> Value {
        self.registry
            .get(&self.workspace_id)
            .ok()
            .and_then(|ws| ws.config)
            .unwrap_or(Value::Null)
    }

    fn workspace_dir(&self) -> PathBuf {
        self.registry
            .workspace_path(&self.workspace_id)
            .unwrap_or_else(|_| PathBuf::from("."))
    }

    /// Resolves the `workdir` parameter: absent/empty is the
    /// workspace directory, a relative path joins it, an absolute
    /// path stands alone.
    fn resolve_workdir(&self, workdir: Option<&str>) -> PathBuf {
        let base = self.workspace_dir();
        match workdir {
            Some(raw) if !raw.trim().is_empty() => {
                let path = PathBuf::from(raw);
                if path.is_absolute() {
                    path
                } else {
                    base.join(path)
                }
            }
            _ => base,
        }
    }

    fn spill_dir(&self) -> PathBuf {
        self.registry
            .workspace_data_dir(&self.workspace_id)
            .unwrap_or_else(|_| std::env::temp_dir())
    }

    fn max_background_jobs(&self) -> usize {
        let n = ConfigSnapshot::from_value(self.workspace_snapshot()).max_background_jobs();
        if n > 0 { n as usize } else { 50 }
    }

    fn workspace_env(&self) -> Vec<(String, String)> {
        self.registry.workspace_env(&self.workspace_id)
    }

    async fn execute_one(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        if call.name != SHELL_TOOL_NAME {
            return error_result(call, &format!("unknown tool: {}", call.name));
        }
        let params = match parse_shell_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.command.is_empty() {
            return error_result(call, "missing command");
        }
        let cwd = self.resolve_workdir(params.workdir.as_deref());
        let start_ms = now_millis();
        if params.background {
            self.execute_background(call, &params, &cwd, start_ms).await
        } else {
            self.execute_foreground(ctx, call, &params, &cwd, start_ms)
                .await
        }
    }

    /// `background=true` (Go `executeShellCommand` background arm):
    /// start detached, wait 1s for fast failures, then either return
    /// the finished output synchronously (job removed) or report the
    /// still-running job by id.
    async fn execute_background(
        &self,
        call: &ToolCall,
        params: &ShellParams,
        cwd: &Path,
        start_ms: i64,
    ) -> proto::ToolResult {
        let shell = match self.background.start_with_env(
            &self.workspace_id,
            cwd,
            &params.command,
            &params.description,
            self.max_background_jobs(),
            &self.workspace_env(),
        ) {
            Ok(shell) => shell,
            Err(err) => {
                return error_result(call, &format!("Failed to start background shell: {err}"));
            }
        };
        // Fast-failure detection window (Go sleeps a flat second).
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (stdout, stderr, done, exit_code) = shell.get_output();
        let working_dir = shell.working_dir().to_path_buf();
        if done {
            let _ = self.background.remove(shell.id());
            let formatted = format_tool_output(
                &stdout,
                &stderr,
                &describe_command_end(exit_code, false),
                &self.spill_dir(),
            );
            let metadata = shell_metadata(
                start_ms,
                now_millis(),
                &formatted,
                &params.description,
                &working_dir,
                true,
                None,
            );
            return text_result(call, content_with_cwd(&formatted, &working_dir), metadata);
        }
        let metadata = shell_metadata(
            start_ms,
            now_millis(),
            "",
            &params.description,
            &working_dir,
            true,
            Some(shell.id()),
        );
        let content = format!(
            "Background shell started with ID: {}\n\nRead the shell's full output from the file named in the response below; truncate markers always name it. The command keeps running in the background.",
            shell.id()
        );
        text_result(call, content, metadata)
    }

    /// Foreground arm: run through the supervisor's foreground
    /// runner with the auto-background threshold from `timeout`
    /// (default 60s, Go `DefaultAutoBackgroundAfter`).
    async fn execute_foreground(
        &self,
        ctx: &ToolCtx,
        call: &ToolCall,
        params: &ShellParams,
        cwd: &Path,
        start_ms: i64,
    ) -> proto::ToolResult {
        let auto_background_after = match params.timeout {
            n if n < 0 => Duration::from_millis(1),
            0 => Duration::from_secs(DEFAULT_AUTO_BACKGROUND_AFTER_SECS as u64),
            n => Duration::from_secs(n as u64),
        };
        let outcome = Supervisor::exec_foreground_in(
            &self.background,
            &self.broker,
            &self.workspace_id,
            cwd,
            &self.workspace_env(),
            self.max_background_jobs(),
            &ctx.session_id,
            &call.id,
            &params.command,
            &params.description,
            &ctx.run_token,
            auto_background_after,
        )
        .await;
        match outcome {
            ForegroundOutcome::Completed {
                stdout,
                stderr,
                exit_code,
            } => {
                let formatted = format_tool_output(
                    &stdout,
                    &stderr,
                    &describe_command_end(exit_code, false),
                    &self.spill_dir(),
                );
                let metadata = shell_metadata(
                    start_ms,
                    now_millis(),
                    &formatted,
                    &params.description,
                    cwd,
                    false,
                    None,
                );
                text_result(call, content_with_cwd(&formatted, cwd), metadata)
            }
            ForegroundOutcome::Backgrounded { job_id, detached } => {
                let reason = if detached {
                    "Command was moved to the background at your request."
                } else {
                    "Command is taking longer than expected and has been moved to background."
                };
                let metadata = shell_metadata(
                    start_ms,
                    now_millis(),
                    "",
                    &params.description,
                    cwd,
                    true,
                    Some(&job_id),
                );
                let content = format!(
                    "{reason}\n\nBackground shell ID: {job_id}\n\nThe command keeps running. Its full output is in the file named in the response below."
                );
                text_result(call, content, metadata)
            }
            // Go surfaces the context error from the tool; the agent
            // layer rewrites an error result recorded under a
            // cancelled generation to the interrupted text.
            ForegroundOutcome::Cancelled => error_result(call, INTERRUPTED_TOOL_CALL_RESULT),
            ForegroundOutcome::Failed { error } => {
                let message = if error.starts_with("Failed to start") {
                    error
                } else {
                    format!("Failed to start shell: {error}")
                };
                error_result(call, &message)
            }
        }
    }
}

impl ToolDispatcher for ToolRegistry {
    fn dispatch<'a>(
        &'a self,
        ctx: &'a ToolCtx,
        calls: &'a [ToolCall],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<proto::ToolResult>> + Send + 'a>>
    {
        Box::pin(async move {
            let mut results = Vec::with_capacity(calls.len());
            for call in calls {
                results.push(self.execute_one(ctx, call).await);
            }
            results
        })
    }

    fn tool_defs(&self) -> Vec<ToolDef> {
        vec![shell_tool_def_with_blocked(&resolve_blocked_commands(
            &self.workspace_snapshot(),
        ))]
    }

    fn permission_check(&self, ctx: &ToolCtx, call: &ToolCall) -> Option<PermissionCheckReq> {
        if call.name != SHELL_TOOL_NAME {
            return None;
        }
        let snapshot = self.workspace_snapshot();
        let input: Value = serde_json::from_str(&call.input).unwrap_or(Value::Null);
        let command = input
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let workdir = input
            .get("workdir")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Mirror Go: a safe read-only command skips the dangerous
        // check entirely (the classes cannot overlap by construction).
        let safe = is_safe_read_only(&command, &user_safe_commands(&snapshot));
        let check = if safe {
            CommandCheck::default()
        } else {
            check_command(&command, &resolve_blocked_commands(&snapshot))
        };
        let grant_key = shell_grant_key(&command, check.matched);
        let mut description = format!("Execute command: {command}");
        let mut params = serde_json::json!({
            "description": input.get("description").and_then(Value::as_str).unwrap_or_default(),
            "command": command,
            "workdir": workdir.clone().unwrap_or_default(),
            "background": input.get("background").and_then(Value::as_bool).unwrap_or(false),
            "timeout": input.get("timeout").and_then(Value::as_i64).unwrap_or(0),
        });
        if grant_key != command {
            params["session_program"] = Value::String(grant_key.clone());
            description.push_str(&format!(
                " (allow for session allows every `{grant_key}` command)"
            ));
        }
        Some(PermissionCheckReq {
            session_id: ctx.session_id.clone(),
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            description,
            action: "execute".to_string(),
            params,
            path: self
                .resolve_workdir(workdir.as_deref())
                .display()
                .to_string(),
            danger: check.reason,
            grant_key,
            safe,
            dangerous: check.matched,
            hook_approved: false,
        })
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn text_result(call: &ToolCall, content: String, metadata: String) -> proto::ToolResult {
    proto::ToolResult {
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        content,
        data: String::new(),
        mime_type: String::new(),
        metadata,
        is_error: false,
        finished_at_ms: now_millis(),
    }
}

fn error_result(call: &ToolCall, content: &str) -> proto::ToolResult {
    proto::ToolResult {
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        content: content.to_string(),
        data: String::new(),
        mime_type: String::new(),
        metadata: String::new(),
        is_error: true,
        finished_at_ms: now_millis(),
    }
}

/// Go `ShellResponseMetadata` as JSON (in the proto `metadata`
/// string): `background`/`shell_id` omit when unset, as in Go.
#[allow(clippy::too_many_arguments)]
fn shell_metadata(
    start_ms: i64,
    end_ms: i64,
    output: &str,
    description: &str,
    working_dir: &Path,
    background: bool,
    shell_id: Option<&str>,
) -> String {
    let mut map = Map::new();
    map.insert("start_time".to_string(), Value::from(start_ms));
    map.insert("end_time".to_string(), Value::from(end_ms));
    map.insert("output".to_string(), Value::String(output.to_string()));
    map.insert(
        "description".to_string(),
        Value::String(description.to_string()),
    );
    map.insert(
        "working_directory".to_string(),
        Value::String(working_dir.display().to_string()),
    );
    if background {
        map.insert("background".to_string(), Value::Bool(true));
    }
    if let Some(id) = shell_id {
        map.insert("shell_id".to_string(), Value::String(id.to_string()));
    }
    Value::Object(map).to_string()
}

/// Go result content for a completed command: the formatted output
/// plus the `<cwd>` suffix, or `ShellNoOutput` when empty (no suffix).
fn content_with_cwd(formatted: &str, working_dir: &Path) -> String {
    if formatted.is_empty() {
        SHELL_NO_OUTPUT.to_string()
    } else {
        format!(
            "{formatted}\n\n<cwd>{}</cwd>",
            normalize_working_dir(working_dir)
        )
    }
}

#[allow(unused_mut)]
fn normalize_working_dir(path: &Path) -> String {
    let mut rendered = path.display().to_string();
    #[cfg(windows)]
    {
        if rendered.len() >= 2 && rendered.as_bytes()[1] == b':' {
            rendered.drain(..2);
        }
        rendered = rendered.replace('\\', "/");
    }
    rendered
}

// --- Tool definition ------------------------------------------------------------

/// The `shell` entry's model-facing definition (Go `NewShellTool`
/// schema from `ShellParams` + `shell.md.tpl` core text), with the
/// deny list resolved from the current config snapshot.
fn shell_tool_def_with_blocked(blocked: &[String]) -> ToolDef {
    ToolDef {
        name: SHELL_TOOL_NAME.to_string(),
        description: shell_description(blocked),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "description": "A brief description of what the command does, try to keep it under 30 characters or so"
                },
                "command": {
                    "type": "string",
                    "description": "The command to execute"
                },
                "workdir": {
                    "type": "string",
                    "description": "The working directory to execute the command in (defaults to current directory)"
                },
                "background": {
                    "type": "boolean",
                    "description": "Set to true (boolean) to run this command in the background. The response names the file holding its full output."
                },
                "timeout": {
                    "type": "integer",
                    "description": "Seconds to wait before automatically moving the command to a background job (default: 60)"
                }
            },
            "required": ["description", "command"]
        }),
    }
}

fn shell_description(blocked: &[String]) -> String {
    format!(
        "Execute shell commands; long-running commands automatically move to background and return a shell ID.\n\n\
<execution_steps>\n\
1. Directory Verification: If creating directories/files, use `ls` to verify the parent exists\n\
2. Security Check: Dangerous commands ({}) require explicit user approval with a warning popup in normal mode; YOLO mode blocks them without asking; Sysadmin mode approves them without asking. Safe read-only commands always execute without prompts\n\
3. Command Execution: Execute with proper quoting, capture output\n\
4. Auto-Background: Commands exceeding 1 minute (default, configurable via `timeout`) automatically move to background and return shell ID\n\
5. Output Processing: Truncate if exceeds {} characters. The truncation marker names a file holding the complete output - read it with the read tool when the omitted middle matters\n\
6. Return Result: Include errors, metadata with <cwd></cwd> tags\n\
</execution_steps>\n\n\
<usage_notes>\n\
- Command required, workdir optional (defaults to current directory)\n\
- IMPORTANT: Use the grep and glob tools instead of 'find'/'grep'. Use the read tool instead of 'cat'/'head'/'tail'. Use the subagent tool to delegate broad research\n\
- Chain with ';' or '&&', avoid newlines except in quoted strings\n\
- Each command runs in independent shell (no state persistence between calls)\n\
- Prefer absolute paths over 'cd' (use 'cd' only if user explicitly requests)\n\
- Run privileged commands with plain `sudo`, never `sudo -n`: the user can approve with Touch ID or another PAM method, and without one sudo fails at once (\"a terminal is required\") instead of hanging. Each command authenticates separately\n\
</usage_notes>\n\n\
<background_execution>\n\
- Set background=true to run commands in a separate background shell\n\
- Returns a shell ID for managing the background process\n\
- A background command's output is not streamed back to you. Its full output lands in the file named in the tool response, so read that file once the result is the next thing you need\n\
- IMPORTANT: NEVER use `&` at the end of commands to run in background - use the background parameter instead\n\
</background_execution>",
        blocked.join(", "),
        MAX_OUTPUT_LENGTH
    )
}

// --- Command-name normalization and wrapper peeling -----------------------------

/// Go `shell.NormalizeCommandName`: trim, strip any directory
/// prefix, lowercase, and drop a Windows executable extension.
fn normalize_command(cmd: &str) -> String {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let base = trimmed
        .rsplit('/')
        .next()
        .unwrap_or(trimmed)
        .rsplit('\\')
        .next()
        .unwrap_or(trimmed);
    let mut name = base.to_lowercase();
    for ext in [".exe", ".bat", ".cmd"] {
        if name.len() > ext.len() && name.ends_with(ext) {
            name.truncate(name.len() - ext.len());
            break;
        }
    }
    name
}

fn flag_name(tok: &str) -> &str {
    tok.split('=').next().unwrap_or(tok)
}

fn is_flag_token(tok: &str) -> bool {
    tok.len() > 1 && tok.starts_with('-') && tok != "--"
}

struct CommandWrapper {
    name: &'static str,
    value_flags: &'static [&'static str],
    skip_operands: usize,
}

const COMMAND_WRAPPERS: &[CommandWrapper] = &[
    CommandWrapper {
        name: "env",
        value_flags: &["-u", "--unset", "-C", "--chdir", "-S", "--split-string"],
        skip_operands: 0,
    },
    CommandWrapper {
        name: "nohup",
        value_flags: &[],
        skip_operands: 0,
    },
    CommandWrapper {
        name: "nice",
        value_flags: &["-n", "--adjustment"],
        skip_operands: 0,
    },
    CommandWrapper {
        name: "timeout",
        value_flags: &["-s", "--signal", "-k", "--kill-after"],
        skip_operands: 1,
    },
];

const MAX_WRAPPER_DEPTH: usize = 4;

/// Go `shell.ResolveArgv`: peel command wrappers (`env`, `nohup`,
/// `nice`, `timeout`) so the command actually run is what lists
/// match against.
fn resolve_argv(argv: &[String]) -> Vec<String> {
    let mut current = argv.to_vec();
    for _ in 0..MAX_WRAPPER_DEPTH {
        match peel_wrapper(&current) {
            Some(inner) => current = inner,
            None => break,
        }
    }
    current
}

fn peel_wrapper(argv: &[String]) -> Option<Vec<String>> {
    let first = argv.first()?;
    let wrapper = COMMAND_WRAPPERS
        .iter()
        .find(|w| w.name == normalize_command(first))?;
    let mut rest = &argv[1..];
    let mut operands_skipped = 0usize;
    while !rest.is_empty() {
        let tok = &rest[0];
        if tok == "--" {
            let inner = &rest[1..];
            return (!inner.is_empty()).then(|| inner.to_vec());
        }
        if is_flag_token(tok) {
            let consumes_value =
                wrapper.value_flags.iter().any(|f| *f == flag_name(tok)) && !tok.contains('=');
            rest = &rest[1..];
            if consumes_value {
                if rest.is_empty() {
                    return None;
                }
                rest = &rest[1..];
            }
        } else if operands_skipped < wrapper.skip_operands {
            operands_skipped += 1;
            rest = &rest[1..];
        } else {
            return Some(rest.to_vec());
        }
    }
    None
}

// --- Safe-command list (port of tools/safe.go) ----------------------------------

/// One read-only command form that may run without a prompt
/// (Go `safeCommand`).
#[derive(Debug, Clone)]
struct SafeCommand {
    argv: Vec<String>,
    restrict_flags: bool,
    allow_flags: Vec<String>,
    deny_flags: Vec<String>,
    require_flag: bool,
    allow_operands: bool,
}

fn flag_denied(tok: &str, deny: &[String]) -> bool {
    if deny.iter().any(|d| d == flag_name(tok)) {
        return true;
    }
    if tok.starts_with("--") {
        return false;
    }
    // Clustered short flags: every character is checked (`date -us`).
    tok[1..]
        .chars()
        .any(|c| deny.iter().any(|d| d == &format!("-{c}")))
}

impl SafeCommand {
    fn matches(&self, argv: &[String]) -> bool {
        if argv.len() < self.argv.len() || argv[..self.argv.len()] != self.argv[..] {
            return false;
        }
        let mut operands_only = false;
        let mut saw_flag = false;
        for arg in &argv[self.argv.len()..] {
            if arg == "--" {
                operands_only = true;
                continue;
            }
            if !operands_only && is_flag_token(arg) {
                if self.restrict_flags {
                    if !self.allow_flags.iter().any(|f| f == flag_name(arg)) {
                        return false;
                    }
                } else if flag_denied(arg, &self.deny_flags) {
                    return false;
                }
                saw_flag = true;
                continue;
            }
            if !self.allow_operands {
                return false;
            }
        }
        saw_flag || !self.require_flag
    }
}

fn safe_entry(argv: &[&str], deny_flags: &[&str], allow_operands: bool) -> SafeCommand {
    SafeCommand {
        argv: argv.iter().map(|s| s.to_string()).collect(),
        restrict_flags: false,
        allow_flags: Vec::new(),
        deny_flags: deny_flags.iter().map(|s| s.to_string()).collect(),
        require_flag: false,
        allow_operands,
    }
}

fn safe_restricted(
    argv: &[&str],
    allow_flags: &[&str],
    require_flag: bool,
    allow_operands: bool,
) -> SafeCommand {
    SafeCommand {
        argv: argv.iter().map(|s| s.to_string()).collect(),
        restrict_flags: true,
        allow_flags: allow_flags.iter().map(|s| s.to_string()).collect(),
        deny_flags: Vec::new(),
        require_flag,
        allow_operands,
    }
}

/// Go `gitCodeExecFlags`: flags that make a read-only git subcommand
/// run a program or write a file.
const GIT_CODE_EXEC_FLAGS: &[&str] = &[
    "--ext-diff",
    "--textconv",
    "--open-files-in-pager",
    "-O",
    "--output",
    "--output-indicator-new",
    "--upload-pack",
    "--receive-pack",
    "--exec",
];

/// The built-in safe list (Go `safeCommands`, mirrored entry for
/// entry; the Windows-only additions are cfg-gated the same way).
fn builtin_safe_commands() -> Vec<SafeCommand> {
    let git = |sub: &str| safe_entry(&["git", sub], GIT_CODE_EXEC_FLAGS, true);
    #[allow(unused_mut)]
    let mut commands: Vec<SafeCommand> = vec![
        safe_entry(&["cal"], &[], true),
        safe_entry(&["date"], &["-s", "--set"], true),
        safe_entry(&["df"], &[], true),
        safe_entry(&["du"], &[], true),
        safe_entry(&["echo"], &[], true),
        safe_entry(&["free"], &[], true),
        safe_entry(&["groups"], &[], true),
        safe_restricted(
            &["hostname"],
            &[
                "-a",
                "--alias",
                "-A",
                "--all-fqdns",
                "-d",
                "--domain",
                "-f",
                "--fqdn",
                "--long",
                "-i",
                "--ip-address",
                "-I",
                "--all-ip-addresses",
                "-s",
                "--short",
                "-y",
                "--yp",
                "--nis",
            ],
            false,
            false,
        ),
        safe_entry(&["id"], &[], true),
        safe_entry(&["ls"], &[], true),
        safe_entry(&["printenv"], &[], true),
        safe_entry(&["ps"], &[], true),
        safe_entry(&["pwd"], &[], false),
        safe_entry(&["top"], &[], true),
        safe_entry(&["type"], &[], true),
        safe_entry(&["uname"], &[], true),
        safe_entry(&["uptime"], &[], true),
        safe_entry(&["whatis"], &[], true),
        safe_entry(&["whereis"], &[], true),
        safe_entry(&["which"], &[], true),
        safe_entry(&["whoami"], &[], false),
        git("blame"),
        git("describe"),
        git("diff"),
        git("grep"),
        git("log"),
        git("ls-files"),
        git("rev-parse"),
        git("shortlog"),
        git("show"),
        git("status"),
        safe_restricted(
            &["git", "branch"],
            &[
                "-l",
                "--list",
                "-a",
                "--all",
                "-r",
                "--remotes",
                "-v",
                "-vv",
                "--verbose",
                "--show-current",
                "--format",
                "--sort",
            ],
            false,
            false,
        ),
        safe_restricted(
            &["git", "tag"],
            &[
                "-l",
                "--list",
                "-n",
                "--contains",
                "--no-contains",
                "--merged",
                "--no-merged",
                "--points-at",
                "--format",
                "--sort",
            ],
            false,
            false,
        ),
        safe_restricted(
            &["git", "branch"],
            &[
                "--contains",
                "--no-contains",
                "--merged",
                "--no-merged",
                "--points-at",
            ],
            true,
            true,
        ),
        safe_restricted(
            &["git", "tag"],
            &[
                "--contains",
                "--no-contains",
                "--merged",
                "--no-merged",
                "--points-at",
            ],
            true,
            true,
        ),
        safe_restricted(&["git", "remote"], &["-v", "--verbose"], false, false),
        safe_restricted(&["git", "remote", "show"], &["-n"], true, true),
        safe_entry(&["git", "remote", "get-url"], &[], true),
        safe_restricted(
            &["git", "config"],
            &["--get", "--get-all", "--list", "-l"],
            true,
            true,
        ),
        safe_restricted(&["env"], &[], false, false),
    ];
    #[cfg(windows)]
    {
        commands.push(safe_entry(&["ipconfig"], &[], true));
        commands.push(safe_entry(&["systeminfo"], &[], true));
        commands.push(safe_entry(&["tasklist"], &[], true));
        commands.push(safe_entry(&["where"], &[], true));
    }
    commands
}

/// Go `userSafeCommands`: configured exact command lines become
/// entries with no extra flags or operands allowed.
fn user_safe_commands(snapshot: &Value) -> Vec<SafeCommand> {
    let Some(list) = snapshot
        .get("permissions")
        .and_then(|p| p.get("safe_commands"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in list {
        let Some(entry) = entry.as_str() else {
            continue;
        };
        let fields: Vec<String> = entry.split_whitespace().map(str::to_string).collect();
        if fields.is_empty() {
            continue;
        }
        let mut argv = resolve_argv(&fields);
        if argv.is_empty() {
            continue;
        }
        argv[0] = normalize_command(&argv[0]);
        out.push(SafeCommand {
            argv,
            restrict_flags: true,
            allow_flags: Vec::new(),
            deny_flags: Vec::new(),
            require_flag: false,
            allow_operands: false,
        });
    }
    out
}

/// Reports whether `command` consists entirely of safe read-only
/// commands (Go `isSafeReadOnly`), failing closed on anything the
/// lexer cannot prove literal: redirections, backgrounding,
/// negation, assignments, dynamic words, or a non-matching argv.
fn is_safe_read_only(command: &str, extra: &[SafeCommand]) -> bool {
    let Ok(stmts) = lex_command(command) else {
        return false;
    };
    if stmts.is_empty() {
        return false;
    }
    let builtin = builtin_safe_commands();
    stmts.iter().all(|stmt| {
        if stmt.has_redirection
            || stmt.background
            || stmt.negated
            || stmt.header_only
            || !stmt.assigns.is_empty()
        {
            return false;
        }
        if stmt.words.is_empty() {
            return false;
        }
        if stmt.words.iter().any(|w| w.dynamic || w.backslash) {
            return false;
        }
        let argv: Vec<String> = stmt.words.iter().map(|w| w.text.clone()).collect();
        let resolved = resolve_argv(&argv);
        !resolved.is_empty()
            && builtin
                .iter()
                .chain(extra.iter())
                .any(|sc| sc.matches(&resolved))
    })
}

// --- Dangerous-command check (Go shell.CheckCommand + blockFuncs) ---------------

/// Go `defaultBlockedCommands`.
const DEFAULT_BLOCKED_COMMANDS: &[&str] = &[
    "alias",
    "aria2c",
    "axel",
    "chrome",
    "curl",
    "curlie",
    "firefox",
    "http-prompt",
    "httpie",
    "links",
    "lynx",
    "nc",
    "safari",
    "scp",
    "ssh",
    "telnet",
    "w3m",
    "wget",
    "xh",
    "doas",
    "su",
    "sudo",
    "env",
    "eval",
    "nohup",
    "xargs",
    "apk",
    "apt",
    "apt-cache",
    "apt-get",
    "dnf",
    "dpkg",
    "emerge",
    "home-manager",
    "makepkg",
    "opkg",
    "pacman",
    "paru",
    "pkg",
    "pkg_add",
    "pkg_delete",
    "portage",
    "rpm",
    "yay",
    "yum",
    "zypper",
    "at",
    "batch",
    "chkconfig",
    "crontab",
    "fdisk",
    "mkfs",
    "mount",
    "parted",
    "service",
    "systemctl",
    "umount",
    "firewall-cmd",
    "ifconfig",
    "ip",
    "iptables",
    "netstat",
    "pfctl",
    "route",
    "ufw",
];

/// Go `resolveBlockedCommands`: defaults plus
/// `permissions.blocked_commands`, minus `permissions.allowed_commands`,
/// normalized and deduplicated in order.
fn resolve_blocked_commands(snapshot: &Value) -> Vec<String> {
    let perms = snapshot.get("permissions");
    let allowed: HashSet<String> = perms
        .and_then(|p| p.get("allowed_commands"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(normalize_command)
                .collect()
        })
        .unwrap_or_default();
    let mut out: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut push = |name: String| {
        if !name.is_empty() && !allowed.contains(&name) && seen.insert(name.clone()) {
            out.push(name);
        }
    };
    for name in DEFAULT_BLOCKED_COMMANDS {
        push((*name).to_string());
    }
    if let Some(list) = perms
        .and_then(|p| p.get("blocked_commands"))
        .and_then(Value::as_array)
    {
        for entry in list {
            if let Some(s) = entry.as_str() {
                push(normalize_command(s));
            }
        }
    }
    out
}

/// One argument-shape blocker (Go `shell.ArgumentsBlocker` / `Rule`):
/// command name plus leading positional args plus required flags.
struct ArgRule {
    command: &'static str,
    args: &'static [&'static str],
    flags: &'static [&'static str],
}

const ARG_RULES: &[ArgRule] = &[
    ArgRule {
        command: "apk",
        args: &["add"],
        flags: &[],
    },
    ArgRule {
        command: "apt",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "apt-get",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "dnf",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "pacman",
        args: &[],
        flags: &["-S"],
    },
    ArgRule {
        command: "pkg",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "yum",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "zypper",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "brew",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "cargo",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "gem",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "go",
        args: &["install"],
        flags: &[],
    },
    ArgRule {
        command: "npm",
        args: &["install"],
        flags: &["--global"],
    },
    ArgRule {
        command: "npm",
        args: &["install"],
        flags: &["-g"],
    },
    ArgRule {
        command: "pip",
        args: &["install"],
        flags: &["--user"],
    },
    ArgRule {
        command: "pip3",
        args: &["install"],
        flags: &["--user"],
    },
    ArgRule {
        command: "pnpm",
        args: &["add"],
        flags: &["--global"],
    },
    ArgRule {
        command: "pnpm",
        args: &["add"],
        flags: &["-g"],
    },
    ArgRule {
        command: "yarn",
        args: &["global", "add"],
        flags: &[],
    },
    ArgRule {
        command: "go",
        args: &["test"],
        flags: &["-exec"],
    },
];

/// Go `splitArgsFlags`: positional args vs flags, `--` handling,
/// `--flag=value` reduced to `--flag`, short clusters expanded.
fn split_args_flags(parts: &[String]) -> (Vec<String>, Vec<String>) {
    let mut args = Vec::new();
    let mut flags = Vec::new();
    let mut end_of_flags = false;
    for part in parts {
        if end_of_flags || part == "-" || !part.starts_with('-') {
            args.push(part.clone());
            continue;
        }
        if part == "--" {
            end_of_flags = true;
            continue;
        }
        let name = flag_name(part).to_string();
        flags.push(name.clone());
        if !name.starts_with("--") && name.chars().count() > 2 {
            for c in name[1..].chars() {
                flags.push(format!("-{c}"));
            }
        }
    }
    (args, flags)
}

impl ArgRule {
    fn matches(&self, argv: &[String]) -> bool {
        let resolved = resolve_argv(argv);
        let Some((first, rest)) = resolved.split_first() else {
            return false;
        };
        if normalize_command(first) != normalize_command(self.command) {
            return false;
        }
        let (pos, flags) = split_args_flags(rest);
        if pos.len() < self.args.len()
            || pos[..self.args.len()]
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                != self.args
        {
            return false;
        }
        self.flags.iter().all(|f| flags.iter().any(|x| x == f))
    }
}

/// Go `shell.CommandCheck`: `matched` names a deny-listed command;
/// `reason` otherwise carries the first vaguer finding.
#[derive(Debug, Clone, Default)]
struct CommandCheck {
    matched: bool,
    reason: String,
}

/// Reason for a fail-closed match on pathological substitution
/// nesting (see `MAX_SUBSTITUTION_DEPTH`).
const DEEPLY_NESTED_REASON: &str = "deeply nested substitution";

/// Recursion bound for the substitution inner scan: a crafted
/// command nesting substitutions thousands deep (`$( $( … ) )`)
/// must fail closed, never overflow the stack in-process.
const MAX_SUBSTITUTION_DEPTH: usize = 32;

/// Static dangerous-command scan (Go `shell.CheckCommand` with
/// `blockFuncs`): every simple command is expanded with an empty
/// environment for matching; dynamic command names fail closed as
/// vague reasons, substitutions fail closed as vague unless a
/// blocked command is statically named inside them (see the
/// inner scan below), and pure arithmetic expansions neither
/// fail closed nor preempt a named match on other words.
fn check_command(command: &str, blocked: &[String]) -> CommandCheck {
    check_command_at_depth(command, blocked, 0)
}

fn check_command_at_depth(command: &str, blocked: &[String], depth: usize) -> CommandCheck {
    let Ok(stmts) = lex_command(command) else {
        // Go returns an empty check for unparseable input: the shell
        // will refuse it too, so there is no danger to name.
        return CommandCheck::default();
    };
    let blocked_set: HashSet<String> = blocked.iter().map(|b| normalize_command(b)).collect();
    let mut vague: Option<String> = None;
    for stmt in &stmts {
        // Fail closed on over-deep nesting harvested at lex time:
        // never safe, never a crash (the word is dynamic already,
        // so the safe list rejects the statement too).
        if stmt
            .assigns
            .iter()
            .chain(stmt.words.iter())
            .any(|w| w.deep_nesting)
        {
            return CommandCheck {
                matched: true,
                reason: DEEPLY_NESTED_REASON.to_string(),
            };
        }
        if stmt.redirect_substitution {
            vague.get_or_insert_with(|| "process substitution in redirect position".to_string());
        }
        // Named scan of substitution inners first: a blocked
        // command run inside `$(…)` / backticks / `<(…)` is named
        // wherever the substitution sits — assignment values
        // (`x=$(curl …)`, whose statement has no words at all),
        // arguments, the command name, and for/case headers.
        // (Go's AST walk prunes several of these to a vague
        // reason; the inner argv0 is statically known here, so
        // name it — a named match outranks vague findings, as in
        // Go.) Pure arithmetic `$((…))` records only inners of
        // substitutions nested inside it (`$(( $(curl …) ))`).
        for word in stmt.assigns.iter().chain(stmt.words.iter()) {
            for inner in &word.substitution_inners {
                if depth >= MAX_SUBSTITUTION_DEPTH {
                    return CommandCheck {
                        matched: true,
                        reason: DEEPLY_NESTED_REASON.to_string(),
                    };
                }
                let inner_check = check_command_at_depth(inner, blocked, depth + 1);
                if inner_check.matched {
                    return CommandCheck {
                        matched: true,
                        reason: inner_check.reason,
                    };
                }
            }
        }
        if stmt.header_only {
            // `for`/`select`/`case` header: not an invocation, so
            // no argv0 matching (its substitutions were scanned
            // above); a real substitution still fails closed as
            // vague.
            if stmt
                .assigns
                .iter()
                .chain(stmt.words.iter())
                .any(|w| w.substitution)
            {
                vague.get_or_insert_with(|| "substitution in arguments".to_string());
            }
            continue;
        }
        let Some(first) = stmt.words.first() else {
            continue;
        };
        if first.dynamic {
            vague.get_or_insert_with(|| "expansion in command name".to_string());
            continue;
        }
        if stmt.words.iter().any(|w| w.substitution) {
            vague.get_or_insert_with(|| "substitution in arguments".to_string());
            continue;
        }
        // Expanded argv: unquoted words that expanded to nothing
        // (a bare `$VAR`) drop out, as in Go's `expand.Fields`.
        let argv: Vec<String> = stmt
            .words
            .iter()
            .filter(|w| !(w.text.is_empty() && w.dynamic && !w.quoted))
            .map(|w| w.text.clone())
            .collect();
        let resolved = resolve_argv(&argv);
        let Some(argv0) = resolved.first() else {
            continue;
        };
        let name = normalize_command(argv0);
        if blocked_set.contains(&name) || ARG_RULES.iter().any(|r| r.matches(&resolved)) {
            return CommandCheck {
                matched: true,
                reason: name,
            };
        }
    }
    CommandCheck {
        matched: false,
        reason: vague.unwrap_or_default(),
    }
}

// --- Session grant key (Go shellGrantKey) ---------------------------------------

/// Go `codeRunners`: programs whose arguments are code, so a
/// session grant for the program alone would be too broad.
const CODE_RUNNERS: &[&str] = &[
    "sh",
    "bash",
    "zsh",
    "dash",
    "ksh",
    "mksh",
    "csh",
    "tcsh",
    "fish",
    "pwsh",
    "powershell",
    "cmd",
    "busybox",
    "eval",
    "exec",
    "source",
    ".",
    "command",
    "builtin",
    "trap",
    "python",
    "python2",
    "python3",
    "pypy",
    "pypy3",
    "node",
    "nodejs",
    "deno",
    "bun",
    "ruby",
    "irb",
    "perl",
    "php",
    "lua",
    "luajit",
    "tclsh",
    "osascript",
    "java",
    "jshell",
    "groovy",
    "scala",
    "kotlin",
    "R",
    "rscript",
    "julia",
    "awk",
    "gawk",
    "mawk",
    "nawk",
    "sed",
    "jq",
    "go",
    "cargo",
    "dotnet",
    "swift",
    "npm",
    "npx",
    "pnpm",
    "pnpx",
    "yarn",
    "uv",
    "uvx",
    "pip",
    "pip3",
    "pipx",
    "poetry",
    "bundle",
    "rake",
    "gradle",
    "gradlew",
    "mvn",
    "make",
    "gmake",
    "just",
    "task",
    "ninja",
    "cmake",
    "xargs",
    "find",
    "parallel",
    "watch",
    "time",
    "sudo",
    "doas",
    "su",
    "ssh",
    "env",
    "nohup",
    "nice",
    "timeout",
    "strace",
    "ltrace",
    "gdb",
    "script",
    "flock",
    "chroot",
    "nsenter",
    "unshare",
    "setsid",
    "stdbuf",
    "systemd-run",
    "docker",
    "podman",
    "kubectl",
];

fn runs_arbitrary_code(name: &str) -> bool {
    if CODE_RUNNERS.iter().any(|r| r.eq_ignore_ascii_case(name)) {
        return true;
    }
    let base = name.trim_end_matches(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '.', '-']);
    base != name && !base.is_empty() && CODE_RUNNERS.iter().any(|r| r.eq_ignore_ascii_case(base))
}

fn code_runner_flags(name: &str) -> &'static [&'static str] {
    match name {
        "rsync" => &["-e", "--rsh", "--rsync-path"],
        "tar" => &[
            "-I",
            "-F",
            "--use-compress-program",
            "--to-command",
            "--checkpoint-action",
            "--info-script",
            "--new-volume-script",
        ],
        "fd" => &["-x", "-X", "--exec", "--exec-batch"],
        "rg" => &["--pre"],
        "sort" => &["--compress-program"],
        "scp" => &["-S"],
        _ => &[],
    }
}

fn has_run_flag(args: &[String], run: &[&str]) -> bool {
    args.iter().filter(|a| is_flag_token(a)).any(|arg| {
        if flag_denied(arg, &run.iter().map(|s| s.to_string()).collect::<Vec<_>>()) {
            return true;
        }
        let name = flag_name(arg);
        name.starts_with("--") && run.iter().any(|r| r.starts_with(name) && *r != name)
    })
}

fn runs_code_via_args(name: &str, args: &[String]) -> bool {
    if name != "git" {
        return has_run_flag(args, code_runner_flags(name));
    }
    const GLOBAL_RUN_FLAGS: &[&str] = &["-c", "--config-env", "--exec-path"];
    const GLOBAL_VALUE_FLAGS: &[&str] = &[
        "-C",
        "-c",
        "--git-dir",
        "--work-tree",
        "--namespace",
        "--super-prefix",
        "--attr-source",
    ];
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if is_flag_token(arg) {
            if GLOBAL_RUN_FLAGS.contains(&flag_name(arg)) {
                return true;
            }
            if GLOBAL_VALUE_FLAGS.contains(&arg.as_str()) {
                i += 1;
            }
            i += 1;
            continue;
        }
        let rest = &args[i + 1..];
        match arg.as_str() {
            "config" | "filter-branch" | "difftool" | "mergetool" => return true,
            "bisect" => return rest.iter().any(|a| a == "run"),
            "submodule" => return rest.iter().any(|a| a == "foreach"),
            _ => {}
        }
        let mut git_run_flags: Vec<&str> = GIT_CODE_EXEC_FLAGS.to_vec();
        git_run_flags.extend(["-x", "--extcmd"]);
        return has_run_flag(rest, &git_run_flags);
    }
    false
}

/// Go `shellGrantKey`: what "allow for session" covers. A single
/// plain command by bare name collapses to the program; anything
/// else (dangerous, chained, redirected, assigned, dynamic, a path,
/// a code runner) keys by the exact command text.
fn shell_grant_key(command: &str, dangerous: bool) -> String {
    if dangerous {
        return command.to_string();
    }
    let Ok(stmts) = lex_command(command) else {
        return command.to_string();
    };
    if stmts.len() != 1 {
        return command.to_string();
    }
    let stmt = &stmts[0];
    if stmt.has_redirection
        || stmt.background
        || stmt.negated
        || stmt.header_only
        || !stmt.assigns.is_empty()
        || stmt.words.is_empty()
        || stmt.words.iter().any(|w| w.dynamic || w.backslash)
    {
        return command.to_string();
    }
    let argv: Vec<String> = stmt.words.iter().map(|w| w.text.clone()).collect();
    let resolved = resolve_argv(&argv);
    let Some(first) = resolved.first() else {
        return command.to_string();
    };
    if first.is_empty() || first.contains(['/', '\\', '=']) || first.starts_with('-') {
        return command.to_string();
    }
    let name = normalize_command(first);
    if runs_arbitrary_code(&name) || runs_code_via_args(&name, &resolved[1..]) {
        return command.to_string();
    }
    name
}

// --- Shell lexer ------------------------------------------------------------------
//
// A deliberately small tokenizer sufficient for the classification
// scans: it splits a command into simple commands with literal
// (quote-removed, parameter-expanded-to-empty) words plus the
// dynamic/substitution/backslash facts the Go AST analysis keys on.
// It fails closed (`Err`) on unterminated quotes/substitutions;
// anything it cannot model (heredoc bodies, exotic quoting) simply
// scans conservatively — safe costs a prompt, danger stays vague.

#[derive(Debug, Clone, Default)]
struct Word {
    text: String,
    dynamic: bool,
    substitution: bool,
    /// Raw inner command text of each `$(...)` / backtick /
    /// process substitution in this word, so the dangerous scan
    /// can name a blocked command run inside a substitution
    /// wherever the substitution sits (`x=$(curl …)`, arguments,
    /// command name). Pure arithmetic `$((…))` records only
    /// substitutions nested inside it: the arithmetic itself
    /// runs no command and must not preempt named matching.
    substitution_inners: Vec<String>,
    /// Set when substitution nesting inside this word exceeded
    /// the harvest depth cap: the scan fails closed (a generic
    /// `dangerous` match) instead of recursing without bound on
    /// a crafted command.
    deep_nesting: bool,
    backslash: bool,
    quoted: bool,
    starts_quoted: bool,
}

#[derive(Debug, Clone, Default)]
struct SimpleCommand {
    words: Vec<Word>,
    assigns: Vec<Word>,
    has_redirection: bool,
    redirect_substitution: bool,
    background: bool,
    negated: bool,
    /// A `for`/`select`/`case` header: the words are a loop
    /// variable, subject, and list/pattern items, not a command
    /// invocation, so argv0 matching skips the statement (its
    /// substitutions are still scanned).
    header_only: bool,
}

fn is_assignment_word(word: &Word) -> bool {
    if word.dynamic || word.starts_quoted {
        return false;
    }
    let Some(eq) = word.text.find('=') else {
        return false;
    };
    let name = &word.text[..eq];
    !name.is_empty()
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

struct Lexer {
    chars: Vec<char>,
    pos: usize,
    stmts: Vec<SimpleCommand>,
    cur: SimpleCommand,
    word: Word,
    word_active: bool,
    assign_open: bool,
    expect_redirect: bool,
    /// Statement index at which each open subshell's inner
    /// statements begin (innermost last).
    subshell_starts: Vec<usize>,
    /// `[start, end)` statement range of the subshell most
    /// recently closed by `)`, pending a following `&` (which
    /// backgrounds the whole subshell) — cleared by any other
    /// meaningful token.
    closed_subshell: Option<(usize, usize)>,
}

impl Lexer {
    fn new(command: &str) -> Lexer {
        Lexer {
            chars: command.chars().collect(),
            pos: 0,
            stmts: Vec::new(),
            cur: SimpleCommand::default(),
            word: Word::default(),
            word_active: false,
            assign_open: true,
            expect_redirect: false,
            subshell_starts: Vec::new(),
            closed_subshell: None,
        }
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<char> {
        self.chars.get(self.pos + offset).copied()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += 1;
        Some(c)
    }

    fn begin_word(&mut self) {
        self.word_active = true;
    }

    fn begin_quoted(&mut self) {
        if !self.word_active {
            self.word.starts_quoted = true;
        }
        self.begin_word();
        self.word.quoted = true;
    }

    fn finish_word(&mut self) {
        if !self.word_active {
            return;
        }
        let word = std::mem::take(&mut self.word);
        self.word_active = false;
        if self.expect_redirect {
            if word.substitution {
                self.cur.redirect_substitution = true;
            }
            self.expect_redirect = false;
            return;
        }
        if self.assign_open && is_assignment_word(&word) {
            self.cur.assigns.push(word);
            return;
        }
        self.assign_open = false;
        self.cur.words.push(word);
    }

    /// Strips leading shell keywords so the wrapped command's
    /// argv0 is what the scans judge: negation (`!`), `time`
    /// (with its `-p` flag), and the compound-command keywords
    /// that precede a condition or body (`if`/`elif`/`while`/
    /// `until` conditions, `then`/`else`/`do` bodies). Closing
    /// keywords (`fi`/`done`/`esac`/`}`) and `{` likewise unwrap
    /// (a lone closing keyword leaves an empty statement the
    /// caller discards). `for`/`select`/`case` headers are not
    /// invocations: the keyword (plus the loop variable for
    /// `for`/`select`) is dropped and the statement is marked
    /// `header_only` so argv0 matching skips it while
    /// substitution scanning still sees its words. Quoted or
    /// dynamic first words are never keywords (a quoted `"if"`
    /// is a program name).
    fn strip_leading_shell_keywords(&mut self) {
        loop {
            let Some(first) = self.cur.words.first() else {
                return;
            };
            if first.quoted || first.dynamic {
                return;
            }
            let keyword = first.text.clone();
            match keyword.as_str() {
                "!" => {
                    if self.cur.words.len() <= 1 {
                        return;
                    }
                    self.cur.words.remove(0);
                    self.cur.negated = true;
                }
                "time" => {
                    if self.cur.words.len() <= 1 {
                        return;
                    }
                    self.cur.words.remove(0);
                    if self
                        .cur
                        .words
                        .first()
                        .is_some_and(|w| w.text == "-p" && !w.quoted && !w.dynamic)
                    {
                        self.cur.words.remove(0);
                    }
                }
                "if" | "then" | "elif" | "else" | "while" | "until" | "do" | "{" | "}" | "fi"
                | "done" | "esac" => {
                    self.cur.words.remove(0);
                }
                "for" | "select" => {
                    self.cur.header_only = true;
                    self.cur.words.remove(0);
                    // The loop variable name (`for NAME in …`):
                    // the remaining words are the in-list (or
                    // empty), never an argv0.
                    if !self.cur.words.is_empty() {
                        self.cur.words.remove(0);
                    }
                    return;
                }
                "case" => {
                    self.cur.header_only = true;
                    self.cur.words.remove(0);
                    return;
                }
                _ => return,
            }
        }
    }

    fn finish_stmt(&mut self) {
        self.finish_word();
        self.strip_leading_shell_keywords();
        if !self.cur.words.is_empty() || !self.cur.assigns.is_empty() || self.cur.has_redirection {
            self.stmts.push(std::mem::take(&mut self.cur));
        } else {
            // A segment emptied by closing-keyword stripping
            // (`}`, `fi`, `done`, `esac`) may still carry the
            // group's `&` (`{ ls; } &`): propagate it to the
            // last pushed statement — the group's final body
            // command — instead of discarding it with the
            // segment, so the backgrounded compound fails the
            // safe check closed (conservatively, an empty group
            // following an unrelated command also trips this;
            // that costs a prompt, never silent approval).
            if self.cur.background
                && let Some(prev) = self.stmts.last_mut()
            {
                prev.background = true;
            }
            self.cur = SimpleCommand::default();
        }
        self.assign_open = true;
        self.expect_redirect = false;
    }

    /// Consumes a balanced `(...)` group (the opening paren is
    /// current) and returns its inner text (outer parens
    /// excluded, nested parens kept). Quotes inside are skipped
    /// naively for balancing but preserved in the capture.
    fn consume_balanced_parens(&mut self) -> Result<String, ()> {
        let mut depth = 0usize;
        let mut inner = String::new();
        while let Some(c) = self.bump() {
            match c {
                '(' => {
                    depth += 1;
                    if depth > 1 {
                        inner.push(c);
                    }
                }
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(inner);
                    }
                    inner.push(c);
                }
                '\'' => {
                    inner.push(c);
                    while let Some(q) = self.bump() {
                        inner.push(q);
                        if q == '\'' {
                            break;
                        }
                    }
                }
                '"' => {
                    inner.push(c);
                    while let Some(q) = self.bump() {
                        inner.push(q);
                        if q == '\\' {
                            if let Some(next) = self.bump() {
                                inner.push(next);
                            }
                        } else if q == '"' {
                            break;
                        }
                    }
                }
                _ => inner.push(c),
            }
        }
        Err(())
    }

    /// Parses one `$...` expansion at the cursor (`$` current).
    /// `in_double` suppresses the `$'…'`/`$"…"` forms. Parameter
    /// expansions append nothing (empty-environment expansion).
    fn parse_dollar(&mut self, in_double: bool) -> Result<(), ()> {
        self.bump(); // consume '$'
        self.begin_word();
        match self.peek() {
            Some('(') => {
                if self.peek_at(1) == Some('(') {
                    // `$((…))` arithmetic expansion: dynamic (its
                    // value depends on runtime state), and pure
                    // arithmetic runs no command, so it must not
                    // preempt named matching on the statement's
                    // other words (`curl $((1+1))` still names
                    // curl). A *nested* substitution inside the
                    // arithmetic does run a command, though
                    // (`$(( $(curl …) ))`, `$(( `curl …` ))`), so
                    // harvest only those nested inners for the
                    // named inner scan — never the arithmetic
                    // text itself (`$((curl))` is the variable
                    // `curl`, evaluating to 0).
                    let inner = self.consume_balanced_parens()?;
                    self.word.dynamic = true;
                    // Iterative textual harvest (never a recursive
                    // re-lex): substitutions nested at any
                    // position — after `<`/`>`/`<<`/`>>` operators
                    // too — contribute their inners; exceeding
                    // the depth cap marks the word so the scan
                    // fails closed instead of recursing unbounded.
                    let (inners, exceeded) = harvest_arithmetic_inners(&inner);
                    self.word.substitution_inners.extend(inners);
                    if exceeded {
                        self.word.deep_nesting = true;
                    }
                } else {
                    let inner = self.consume_balanced_parens()?;
                    self.word.dynamic = true;
                    self.word.substitution = true;
                    self.word.substitution_inners.push(inner);
                }
            }
            Some('{') => {
                self.bump();
                let mut closed = false;
                while let Some(c) = self.bump() {
                    if c == '}' {
                        closed = true;
                        break;
                    }
                }
                if !closed {
                    return Err(());
                }
                self.word.dynamic = true;
            }
            Some('\'') if !in_double => {
                // `$'…'`: Go rejects it as non-literal.
                self.word.quoted = true;
                self.bump();
                while let Some(c) = self.bump() {
                    if c == '\'' {
                        break;
                    }
                }
                self.word.dynamic = true;
            }
            Some('"') if !in_double => {
                // `$"…"`: likewise non-literal.
                self.word.quoted = true;
                self.parse_double_quoted()?;
                self.word.dynamic = true;
            }
            Some(c) if c.is_ascii_alphabetic() || c == '_' => {
                while matches!(self.peek(), Some(d) if d.is_ascii_alphanumeric() || d == '_') {
                    self.bump();
                }
                self.word.dynamic = true;
            }
            Some(c) if c.is_ascii_digit() => {
                self.bump();
                self.word.dynamic = true;
            }
            Some('@' | '*' | '#' | '?' | '$' | '!' | '-') => {
                self.bump();
                self.word.dynamic = true;
            }
            _ => {
                self.word.text.push('$');
            }
        }
        Ok(())
    }

    /// Consumes a backtick substitution segment (opening backtick
    /// current).
    fn parse_backticks(&mut self) -> Result<(), ()> {
        self.bump();
        self.begin_word();
        let mut inner = String::new();
        while let Some(c) = self.bump() {
            match c {
                '\\' => {
                    inner.push(c);
                    if let Some(next) = self.bump() {
                        inner.push(next);
                    }
                }
                '`' => {
                    self.word.dynamic = true;
                    self.word.substitution = true;
                    self.word.substitution_inners.push(inner);
                    return Ok(());
                }
                _ => inner.push(c),
            }
        }
        Err(())
    }

    /// Runs the double-quoted state until the closing quote (the
    /// opening quote is current on entry).
    fn parse_double_quoted(&mut self) -> Result<(), ()> {
        self.bump(); // consume opening '"'
        loop {
            match self.bump() {
                None => return Err(()),
                Some('"') => return Ok(()),
                Some('\\') => {
                    self.begin_word();
                    self.word.backslash = true;
                    match self.bump() {
                        Some(next) => self.word.text.push(next),
                        None => return Err(()),
                    }
                }
                Some('$') => {
                    self.pos -= 1;
                    self.parse_dollar(true)?;
                }
                Some('`') => {
                    self.pos -= 1;
                    self.parse_backticks()?;
                }
                Some(c) => {
                    self.begin_word();
                    self.word.text.push(c);
                }
            }
        }
    }

    fn parse_single_quoted(&mut self) -> Result<(), ()> {
        self.bump(); // consume opening '\''
        loop {
            match self.bump() {
                None => return Err(()),
                Some('\'') => return Ok(()),
                Some(c) => {
                    self.begin_word();
                    self.word.text.push(c);
                }
            }
        }
    }

    /// A redirection operator at the cursor (`>`/`<` current, or
    /// `&>`): flush any preceding word (dropping a bare fd digit),
    /// consume the operator run, and mark the next word as the
    /// redirect target.
    fn parse_redirection(&mut self) {
        if self.word_active
            && !self.word.text.is_empty()
            && self.word.text.chars().all(|c| c.is_ascii_digit())
            && !self.word.quoted
            && !self.word.dynamic
        {
            // `2>file`: the digit is the fd, not an argv word.
            self.word = Word::default();
            self.word_active = false;
        } else {
            self.finish_word();
        }
        // Consume the operator run (`>`, `>>`, `>&`, `<<`, `&>`...).
        while matches!(self.peek(), Some('>' | '<' | '&')) {
            self.bump();
        }
        self.cur.has_redirection = true;
        self.expect_redirect = true;
    }

    fn run(mut self) -> Result<Vec<SimpleCommand>, ()> {
        while let Some(c) = self.peek() {
            // A just-closed subshell only stays backgroundable
            // across whitespace until its `&`; any other
            // meaningful token (`;`, `|`, a word, …) spends it.
            if !matches!(c, ' ' | '\t' | '\r' | '&' | ')') {
                self.closed_subshell = None;
            }
            match c {
                ' ' | '\t' | '\r' => {
                    self.bump();
                    self.finish_word();
                }
                '\n' | ';' => {
                    self.bump();
                    self.finish_stmt();
                }
                '#' if !self.word_active => {
                    // Comment: skip to (not past) the newline.
                    while let Some(d) = self.peek() {
                        if d == '\n' {
                            break;
                        }
                        self.bump();
                    }
                }
                '(' => {
                    // Subshell boundary: inner commands lex as their
                    // own statements (Go judges them by their parts).
                    // Remember where they start so a following `&`
                    // can background the whole subshell.
                    self.bump();
                    self.finish_stmt();
                    self.subshell_starts.push(self.stmts.len());
                }
                ')' => {
                    self.bump();
                    self.finish_stmt();
                    let start = self
                        .subshell_starts
                        .pop()
                        .unwrap_or_else(|| self.stmts.len().saturating_sub(1));
                    let end = self.stmts.len();
                    self.closed_subshell = (start < end).then_some((start, end));
                }
                '&' => {
                    if self.peek_at(1) == Some('&') {
                        self.bump();
                        self.bump();
                        self.closed_subshell = None;
                        self.finish_stmt();
                    } else if self.peek_at(1) == Some('>') {
                        self.parse_redirection();
                    } else {
                        self.bump();
                        self.finish_word();
                        if !self.cur.words.is_empty()
                            || !self.cur.assigns.is_empty()
                            || self.cur.has_redirection
                        {
                            self.cur.background = true;
                            self.closed_subshell = None;
                            self.finish_stmt();
                        } else if let Some((start, end)) = self.closed_subshell.take() {
                            // `(cmd) &`: the `)` already pushed the
                            // inner statements, so the background
                            // flag lands on that range instead of
                            // an empty statement that would be
                            // discarded (`(ls) &` is not safe).
                            let end = end.min(self.stmts.len());
                            for stmt in &mut self.stmts[start..end] {
                                stmt.background = true;
                            }
                            self.finish_stmt();
                        } else {
                            self.cur.background = true;
                            self.finish_stmt();
                        }
                    }
                }
                '|' => {
                    self.bump();
                    if matches!(self.peek(), Some('|' | '&')) {
                        self.bump();
                    }
                    self.finish_stmt();
                }
                '<' | '>' if self.peek_at(1) == Some('(') => {
                    // Process substitution segment.
                    self.bump();
                    self.begin_word();
                    let inner = self.consume_balanced_parens()?;
                    self.word.dynamic = true;
                    self.word.substitution = true;
                    self.word.substitution_inners.push(inner);
                }
                '<' | '>' => {
                    self.parse_redirection();
                }
                '\'' => {
                    self.begin_quoted();
                    self.parse_single_quoted()?;
                }
                '"' => {
                    self.begin_quoted();
                    self.parse_double_quoted()?;
                }
                '$' => {
                    self.parse_dollar(false)?;
                }
                '`' => {
                    self.parse_backticks()?;
                }
                '\\' => {
                    self.bump();
                    self.begin_word();
                    self.word.backslash = true;
                    match self.bump() {
                        Some('\n') => {
                            // Line continuation: contributes nothing.
                            self.word.backslash = false;
                        }
                        Some(next) => self.word.text.push(next),
                        None => return Err(()),
                    }
                }
                _ => {
                    self.bump();
                    self.begin_word();
                    self.word.text.push(c);
                }
            }
        }
        self.finish_stmt();
        Ok(self.stmts)
    }
}

fn lex_command(command: &str) -> Result<Vec<SimpleCommand>, ()> {
    Lexer::new(command).run()
}

/// Arithmetic-nesting bound for the harvest below (mirrors
/// `MAX_SUBSTITUTION_DEPTH`): deeper arithmetic nesting fails
/// closed via `Word::deep_nesting` instead of recursing.
const MAX_ARITHMETIC_NESTING: usize = 32;

/// Upper bound on harvested inners per arithmetic body; past it
/// the harvest fails closed the same way.
const MAX_HARVESTED_INNERS: usize = 4096;

/// Iteratively harvests the inner texts of substitutions nested
/// in an arithmetic-expansion body (`text` is expression, not
/// commands — only the nested substitutions run anything).
///
/// A single left-to-right walk with an explicit frame stack —
/// no recursive re-lex, so crafted nesting cannot overflow the
/// stack at parse time. `$(…)` and `<(…)`/`>(…)` bodies are
/// captured raw (balanced parens, quoting skipped) and pushed
/// as inners for the scan's single-level inner path (whose own
/// recursion is depth-capped in `check_command_at_depth`);
/// backtick bodies are captured to their closing backtick;
/// nested `$((…))` bodies are descended into with the stack
/// rather than extracted, so substitutions after `<`, `>`,
/// `<<`, `>>` operators are found textually. Nesting past
/// `MAX_ARITHMETIC_NESTING` (or inners past
/// `MAX_HARVESTED_INNERS`) stops the walk and reports
/// `exceeded`, which the caller turns into a fail-closed word.
fn harvest_arithmetic_inners(text: &str) -> (Vec<String>, bool) {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum FrameKind {
        /// The arithmetic body's top level (never popped).
        Root,
        /// A nested `$((…))` body (descended into, not captured).
        Arith,
        /// A `$(…)` body, captured raw.
        Cmd,
        /// A `<(…)` / `>(…)` body, captured raw.
        Proc,
    }
    struct Frame {
        kind: FrameKind,
        buf: String,
        paren_depth: usize,
    }
    let chars: Vec<char> = text.chars().collect();
    let n = chars.len();
    let mut out: Vec<String> = Vec::new();
    let mut exceeded = false;
    let mut arith_depth = 0usize;
    let mut stack: Vec<Frame> = vec![Frame {
        kind: FrameKind::Root,
        buf: String::new(),
        paren_depth: 0,
    }];
    let mut i = 0usize;
    'scan: while i < n {
        let c = chars[i];
        let kind = stack.last().expect("root frame always present").kind;
        match kind {
            FrameKind::Cmd | FrameKind::Proc => {
                match c {
                    '\\' => {
                        let frame = stack.last_mut().expect("frame present");
                        frame.buf.push(c);
                        i += 1;
                        if i < n {
                            frame.buf.push(chars[i]);
                            i += 1;
                        }
                    }
                    '\'' | '"' | '`' => {
                        // Quoted span: capture raw so parens inside
                        // do not affect balancing. Backslash escapes
                        // the next char in double quotes and
                        // backticks, but NOT in single quotes
                        // (where backslash is literal and `'x\'`
                        // closes at the second `'`) — treating it
                        // as an escape there would swallow the
                        // closing quote, run the span to the end
                        // of the body, and lose the capture's
                        // inner entirely.
                        let quote = c;
                        let frame = stack.last_mut().expect("frame present");
                        frame.buf.push(c);
                        i += 1;
                        while i < n {
                            let q = chars[i];
                            frame.buf.push(q);
                            i += 1;
                            if q == '\\' && quote != '\'' {
                                if i < n {
                                    frame.buf.push(chars[i]);
                                    i += 1;
                                }
                            } else if q == quote {
                                break;
                            }
                        }
                    }
                    '(' => {
                        let frame = stack.last_mut().expect("frame present");
                        frame.paren_depth += 1;
                        frame.buf.push(c);
                        i += 1;
                    }
                    ')' => {
                        let closed_buf = {
                            let frame = stack.last_mut().expect("frame present");
                            frame.paren_depth -= 1;
                            if frame.paren_depth == 0 {
                                Some(std::mem::take(&mut frame.buf))
                            } else {
                                frame.buf.push(c);
                                None
                            }
                        };
                        i += 1;
                        if let Some(buf) = closed_buf {
                            stack.pop();
                            out.push(buf);
                            if out.len() > MAX_HARVESTED_INNERS {
                                exceeded = true;
                                break 'scan;
                            }
                        }
                    }
                    _ => {
                        stack.last_mut().expect("frame present").buf.push(c);
                        i += 1;
                    }
                }
            }
            FrameKind::Root | FrameKind::Arith => {
                match c {
                    '\\' => {
                        // Escaped char cannot start a substitution.
                        i += 2;
                    }
                    '`' => {
                        i += 1;
                        let mut inner = String::new();
                        while i < n {
                            let q = chars[i];
                            i += 1;
                            if q == '\\' {
                                inner.push(q);
                                if i < n {
                                    inner.push(chars[i]);
                                    i += 1;
                                }
                            } else if q == '`' {
                                break;
                            } else {
                                inner.push(q);
                            }
                        }
                        out.push(inner);
                        if out.len() > MAX_HARVESTED_INNERS {
                            exceeded = true;
                            break 'scan;
                        }
                    }
                    '$' if i + 1 < n && chars[i + 1] == '(' => {
                        if i + 2 < n && chars[i + 2] == '(' {
                            // Nested arithmetic: descend into its
                            // body with the explicit stack.
                            arith_depth += 1;
                            if arith_depth > MAX_ARITHMETIC_NESTING {
                                exceeded = true;
                                break 'scan;
                            }
                            stack.push(Frame {
                                kind: FrameKind::Arith,
                                buf: String::new(),
                                paren_depth: 0,
                            });
                            i += 3;
                        } else {
                            stack.push(Frame {
                                kind: FrameKind::Cmd,
                                buf: String::new(),
                                paren_depth: 1,
                            });
                            i += 2;
                        }
                    }
                    '<' | '>' if i + 1 < n && chars[i + 1] == '(' => {
                        stack.push(Frame {
                            kind: FrameKind::Proc,
                            buf: String::new(),
                            paren_depth: 1,
                        });
                        i += 2;
                    }
                    '(' => {
                        stack.last_mut().expect("frame present").paren_depth += 1;
                        i += 1;
                    }
                    ')' => {
                        let close_arith = kind == FrameKind::Arith
                            && stack.last().expect("frame present").paren_depth == 0;
                        if close_arith {
                            // Consume the body's closing `))` (both
                            // parens of the `$((` opener).
                            i += 1;
                            if i < n && chars[i] == ')' {
                                i += 1;
                            }
                            stack.pop();
                            arith_depth -= 1;
                        } else {
                            let frame = stack.last_mut().expect("frame present");
                            if frame.paren_depth > 0 {
                                frame.paren_depth -= 1;
                            }
                            i += 1;
                        }
                    }
                    _ => {
                        i += 1;
                    }
                }
            }
        }
    }
    (out, exceeded)
}

// --- Tool output formatting (port of Go formatOutput/TruncateOutput/Describe) ---

/// Go `shell.Describe` over this supervisor's outcome shape: an
/// interrupted command gets the aborted line, a nonzero exit (other
/// than the `-1` spawn/wait failure, whose reason already landed in
/// stderr) gets `Exit code N`.
pub(crate) fn describe_command_end(exit_code: i32, interrupted: bool) -> String {
    if interrupted {
        return "Command was aborted before completion".to_string();
    }
    if exit_code == 0 || exit_code == -1 {
        return String::new();
    }
    format!("Exit code {exit_code}")
}

/// Go tool `formatOutput`: truncate each stream, then stdout first,
/// then the error section (stderr plus the describe line).
pub(crate) fn format_tool_output(
    stdout: &str,
    stderr: &str,
    describe: &str,
    spill_dir: &Path,
) -> String {
    let stdout = truncate_tool_output(stdout, spill_dir);
    let stderr = truncate_tool_output(stderr, spill_dir);
    let mut error_message = stderr.clone();
    if !describe.is_empty() {
        if !error_message.is_empty() {
            error_message.push('\n');
        }
        error_message.push_str(describe);
    }
    let has_both_outputs = !stdout.is_empty() && !stderr.is_empty();
    let mut out = stdout;
    if has_both_outputs {
        out.push('\n');
    }
    if !error_message.is_empty() {
        out.push('\n');
        out.push_str(&error_message);
    }
    out
}

/// Go `TruncateOutput`: keep head and tail at half the width budget
/// each, with the dropped middle spilled to a file under `spill_dir`
/// and named in the marker.
pub(crate) fn truncate_tool_output(content: &str, spill_dir: &Path) -> String {
    if display_width(content) <= MAX_OUTPUT_LENGTH {
        return content.to_string();
    }
    let half = MAX_OUTPUT_LENGTH / 2;
    let start = truncate_width(content, half);
    let end = truncate_width_left(content, half);
    let truncated_lines = content
        .matches('\n')
        .count()
        .saturating_sub(start.matches('\n').count() + end.matches('\n').count());
    let marker = match crate::shell::spill_output(&crate::shell::strip_ansi(content), spill_dir) {
        Ok(path) => format!(
            "... [{truncated_lines} lines truncated, full output: {}] ...",
            path.display()
        ),
        Err(_) => format!("... [{truncated_lines} lines truncated] ..."),
    };
    format!("{start}\n\n{marker}\n\n{end}")
}

fn display_width(s: &str) -> usize {
    crate::shell::strip_ansi(s).chars().map(char_width).sum()
}

fn char_width(c: char) -> usize {
    if (c as u32) < 0x20 || c == '\u{7f}' {
        0
    } else if is_wide_char(c) {
        2
    } else {
        1
    }
}

fn is_wide_char(c: char) -> bool {
    let cp = c as u32;
    (0x1100..=0x115f).contains(&cp)
        || (0x2e80..=0xa4cf).contains(&cp)
        || (0xac00..=0xd7a3).contains(&cp)
        || (0xf900..=0xfaff).contains(&cp)
        || (0xfe30..=0xfe4f).contains(&cp)
        || (0xff00..=0xff60).contains(&cp)
        || (0xffe0..=0xffe6).contains(&cp)
        || (0x20000..=0x2fffd).contains(&cp)
        || (0x30000..=0x3fffd).contains(&cp)
}

/// Byte length of the ANSI escape sequence at `bytes[start] == ESC`
/// (mirrors the `strip_ansi` scanner's consumption rules).
fn ansi_sequence_len(bytes: &[u8], start: usize) -> usize {
    let remaining = bytes.len() - start;
    if remaining < 2 {
        return remaining;
    }
    match bytes[start + 1] {
        b'[' => {
            let mut j = start + 2;
            while j < bytes.len() && (0x30..=0x3f).contains(&bytes[j]) {
                j += 1;
            }
            while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                j += 1;
            }
            if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                j += 1;
            }
            j - start
        }
        b']' => {
            let mut j = start + 2;
            while j < bytes.len() {
                if bytes[j] == 0x07 {
                    j += 1;
                    break;
                }
                if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                    j += 2;
                    break;
                }
                j += 1;
            }
            j - start
        }
        b'(' | b')' | b'*' | b'+' => remaining.min(3),
        _ => remaining.min(2),
    }
}

/// The first `max_width` display columns of `s` (ANSI sequences are
/// copied verbatim and count zero).
fn truncate_width(s: &str, max_width: usize) -> String {
    let bytes = s.as_bytes();
    let mut width = 0usize;
    let mut i = 0usize;
    let mut end = s.len();
    while i < s.len() {
        if bytes[i] == 0x1b {
            i += ansi_sequence_len(bytes, i);
            continue;
        }
        let Some(ch) = s[i..].chars().next() else {
            break;
        };
        let w = char_width(ch);
        if width + w > max_width {
            end = i;
            break;
        }
        width += w;
        i += ch.len_utf8();
    }
    s[..end].to_string()
}

/// The last `max_width` display columns of `s` (ANSI sequences are
/// copied verbatim and count zero).
fn truncate_width_left(s: &str, max_width: usize) -> String {
    let bytes = s.as_bytes();
    let mut segments: Vec<(usize, usize)> = Vec::new();
    let mut i = 0usize;
    while i < s.len() {
        if bytes[i] == 0x1b {
            let len = ansi_sequence_len(bytes, i);
            segments.push((i, 0));
            i += len;
            continue;
        }
        let Some(ch) = s[i..].chars().next() else {
            break;
        };
        segments.push((i, char_width(ch)));
        i += ch.len_utf8();
    }
    let mut width = 0usize;
    let mut start = s.len();
    for (seg_start, seg_width) in segments.iter().rev() {
        if width + seg_width > max_width {
            break;
        }
        width += seg_width;
        start = *seg_start;
    }
    s[start..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::{BackgroundShellManager, KILL_WAIT_TIMEOUT};
    use crate::broker::Broker;
    use crate::provider::{ToolCall, ToolCtx, ToolDispatcher};
    use crate::supervisor::CancellationToken;
    use crate::workspace::Registry;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    use std::sync::atomic::{AtomicU64, Ordering};

    const CLIENT_ID: &str = "550e8400-e29b-41d4-a716-446655440000";

    struct Harness {
        dispatcher: ToolRegistry,
        manager: Arc<BackgroundShellManager>,
        ws_path: PathBuf,
        ws_id: String,
    }

    fn harness(tag: &str) -> Harness {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-tools-{}-{tag}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create workspace dir");
        let registry = Registry::new(dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: dir.display().to_string(),
                client_id: CLIENT_ID.to_string(),
                ..Default::default()
            })
            .expect("create workspace");
        let manager = Arc::new(BackgroundShellManager::new());
        let dispatcher = ToolRegistry::new(ws.id.clone(), registry, manager.clone(), Broker::new());
        Harness {
            dispatcher,
            manager,
            ws_path: dir,
            ws_id: ws.id,
        }
    }

    fn ctx(h: &Harness) -> ToolCtx {
        ToolCtx {
            workspace_id: h.ws_id.clone(),
            session_id: "s1".to_string(),
            run_token: CancellationToken::new(),
        }
    }

    fn call(id: &str, input: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: "shell".to_string(),
            input: input.to_string(),
        }
    }

    fn shell_input(command: &str) -> serde_json::Value {
        serde_json::json!({"description": "test command", "command": command})
    }

    async fn dispatch_one(h: &Harness, input: serde_json::Value) -> crate::proto::ToolResult {
        let results = h.dispatcher.dispatch(&ctx(h), &[call("c1", input)]).await;
        assert_eq!(results.len(), 1, "one result: {results:?}");
        results.into_iter().next().expect("one result")
    }

    fn metadata(result: &crate::proto::ToolResult) -> serde_json::Value {
        serde_json::from_str(&result.metadata)
            .unwrap_or_else(|e| panic!("metadata must parse ({e}): {}", result.metadata))
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_echo_hi_result_and_metadata() {
        let h = harness("echo");
        let result = dispatch_one(&h, shell_input("echo hi")).await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.content.contains("hi"), "content: {}", result.content);
        let cwd = format!("<cwd>{}</cwd>", h.ws_path.display());
        assert!(
            result.content.contains(&cwd),
            "cwd suffix: {}",
            result.content
        );
        let meta = metadata(&result);
        assert_eq!(meta["description"], "test command", "{meta}");
        assert!(
            meta["output"].as_str().expect("output").contains("hi"),
            "{meta}"
        );
        assert_eq!(
            meta["working_directory"],
            h.ws_path.display().to_string(),
            "{meta}"
        );
        assert!(
            meta.get("shell_id").is_none(),
            "foreground has no shell id: {meta}"
        );
        let start = meta["start_time"].as_i64().expect("start_time");
        let end = meta["end_time"].as_i64().expect("end_time");
        assert!(start > 0 && end >= start, "{meta}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_exit_code_describe_text() {
        let h = harness("exitcode");
        let result = dispatch_one(&h, shell_input("echo out; echo oops >&2; exit 3")).await;
        assert!(
            !result.is_error,
            "exit codes are content, not tool errors: {result:?}"
        );
        assert!(result.content.contains("out"), "{}", result.content);
        assert!(result.content.contains("oops"), "{}", result.content);
        assert!(
            result.content.contains("Exit code 3"),
            "describe line: {}",
            result.content
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_empty_output_is_no_output() {
        let h = harness("empty");
        let result = dispatch_one(&h, shell_input("true")).await;
        assert_eq!(result.content, "no output", "{result:?}");
        let meta = metadata(&result);
        assert_eq!(meta["output"], "", "metadata output stays empty: {meta}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_background_sleep_returns_shell_id() {
        let h = harness("background");
        let started = std::time::Instant::now();
        let mut input = shell_input("sleep 2; echo bgdone");
        input["background"] = serde_json::json!(true);
        let result = dispatch_one(&h, input).await;
        // Go waits 1s for fast failures; a still-running job returns.
        assert!(
            started.elapsed() < Duration::from_millis(1800),
            "background=true must return after the 1s fast-fail wait, took {:?}",
            started.elapsed()
        );
        assert!(!result.is_error, "{result:?}");
        let meta = metadata(&result);
        let shell_id = meta["shell_id"]
            .as_str()
            .expect("shell_id in metadata")
            .to_string();
        assert_eq!(meta["background"], true, "{meta}");
        assert!(
            result
                .content
                .starts_with(&format!("Background shell started with ID: {shell_id}")),
            "backgrounded text parity: {}",
            result.content
        );
        // Later manager output is readable once the job finishes.
        let shell = h.manager.get(&shell_id).expect("job tracked in manager");
        let done =
            tokio::time::timeout(Duration::from_secs(5), shell.done_token().cancelled()).await;
        assert!(done.is_ok(), "background job finished");
        let (stdout, _, done, exit_code) = shell.get_output();
        assert!(done && exit_code == 0, "stdout={stdout}");
        assert!(stdout.contains("bgdone"), "stdout: {stdout}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_timeout_backgrounds() {
        let h = harness("timeoutbg");
        let started = std::time::Instant::now();
        let mut input = shell_input("echo early; sleep 3; echo later");
        input["timeout"] = serde_json::json!(1);
        let result = dispatch_one(&h, input).await;
        assert!(
            started.elapsed() < Duration::from_millis(2500),
            "timeout=1 must background at ~1s, took {:?}",
            started.elapsed()
        );
        assert!(!result.is_error, "{result:?}");
        let meta = metadata(&result);
        let shell_id = meta["shell_id"].as_str().expect("shell_id").to_string();
        assert_eq!(meta["background"], true, "{meta}");
        assert!(
            result.content.contains(
                "Command is taking longer than expected and has been moved to background."
            ),
            "{}",
            result.content
        );
        assert!(
            result
                .content
                .contains(&format!("Background shell ID: {shell_id}")),
            "{}",
            result.content
        );
        // Cleanup: kill the still-running job.
        h.manager
            .kill(&shell_id, KILL_WAIT_TIMEOUT)
            .await
            .expect("kill backgrounded job");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_oversized_output_truncated_with_marker() {
        let h = harness("truncate");
        // One 100k-wide line: Go truncation is width-based (newlines
        // count zero), so a single wide line bounds the byte length.
        let result = dispatch_one(&h, shell_input("printf '%100000s' '' | tr ' ' x")).await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            result.content.len() < 32_000,
            "truncated to ~30k + marker, got {} bytes",
            result.content.len()
        );
        assert!(
            result.content.contains("lines truncated, full output: "),
            "marker names the spill file: {}",
            &result.content[..result.content.len().min(200)]
        );
        assert!(result.content.starts_with("xxxx"), "head kept");
        assert!(result.content.ends_with("</cwd>"), "cwd suffix after tail");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shell_tool_workdir_relative_to_workspace() {
        let h = harness("workdir");
        let sub = h.ws_path.join("sub");
        std::fs::create_dir_all(&sub).expect("subdir");
        let mut input = shell_input("pwd");
        input["workdir"] = serde_json::json!("sub");
        let result = dispatch_one(&h, input).await;
        assert!(!result.is_error, "{result:?}");
        let meta = metadata(&result);
        assert_eq!(
            meta["working_directory"],
            sub.display().to_string(),
            "{meta}"
        );
        assert!(
            result
                .content
                .contains(&format!("<cwd>{}</cwd>", sub.display())),
            "{}",
            result.content
        );
    }

    #[tokio::test]
    async fn shell_tool_invalid_params_name_the_field() {
        let h = harness("badparams");
        let result =
            dispatch_one(&h, serde_json::json!({"description": "x", "command": 123})).await;
        assert!(result.is_error, "{result:?}");
        assert!(result.content.contains("command"), "{}", result.content);

        let mut timed = shell_input("echo hi");
        timed["timeout"] = serde_json::json!("soon");
        let result = dispatch_one(&h, timed).await;
        assert!(result.is_error, "{result:?}");
        assert!(result.content.contains("timeout"), "{}", result.content);

        let result = dispatch_one(&h, serde_json::json!({"command": "echo hi"})).await;
        assert!(result.is_error, "{result:?}");
        assert!(result.content.contains("description"), "{}", result.content);
    }

    #[tokio::test]
    async fn shell_tool_missing_command_go_text() {
        let h = harness("missingcmd");
        let result = dispatch_one(&h, shell_input("")).await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "missing command");
    }

    fn check(h: &Harness, command: &str) -> crate::gate::PermissionCheckReq {
        h.dispatcher
            .permission_check(&ctx(h), &call("c1", shell_input(command)))
            .expect("shell registers a permission check")
    }

    #[test]
    fn shell_permission_safe_list_matches() {
        let h = harness("safelist");
        let ls = check(&h, "ls -la");
        assert!(ls.safe && !ls.dangerous && ls.danger.is_empty(), "{ls:?}");
        assert_eq!(ls.grant_key, "ls");
        assert!(check(&h, "echo hi").safe);
        assert!(check(&h, "pwd").safe);
        assert!(check(&h, "git status").safe);
        assert!(check(&h, "git config --get user.name").safe);
        assert!(
            check(&h, "ls && pwd").safe,
            "chains of safe commands stay safe"
        );
        // Mutating forms stay off the safe list.
        assert!(!check(&h, "git branch -D main").safe);
        assert!(!check(&h, "git config user.name x").safe);
        assert!(!check(&h, "echo hi > out.txt").safe, "redirection writes");
        assert!(
            !check(&h, "ls $(whoami)").safe,
            "substitution is not literal"
        );
        assert!(
            !check(&h, "FOO=bar ls").safe,
            "env assignment steers the command"
        );
        assert!(!check(&h, "").safe);
    }

    #[test]
    fn shell_permission_dangerous_blocklist_matches() {
        let h = harness("dangerlist");
        let curl = check(&h, "curl https://example.com");
        assert!(curl.dangerous && curl.danger == "curl", "{curl:?}");
        assert_eq!(
            curl.grant_key, "curl https://example.com",
            "dangerous keeps the exact grant key"
        );
        assert!(check(&h, "sudo ls").dangerous);
        assert!(
            check(&h, "nice curl https://example.com").dangerous,
            "wrapper peel sees curl"
        );
        assert!(
            check(&h, "/usr/bin/curl https://example.com").dangerous,
            "path normalized"
        );
        assert!(
            check(&h, "ls && curl https://example.com").dangerous,
            "later statements scanned"
        );
        assert!(!check(&h, "ls && curl https://example.com").safe);
        // Argument blockers (Go blockFuncs).
        assert!(check(&h, "npm install -g left-pad").dangerous);
        assert!(!check(&h, "npm install left-pad").dangerous);
        assert!(check(&h, "cargo install x").dangerous);
        assert!(check(&h, "pacman -Syu vim").dangerous);
        assert!(check(&h, "go test -exec ./evil").dangerous);
    }

    #[test]
    fn shell_permission_dynamic_is_vague_not_named() {
        let h = harness("dynamic");
        let dyn_name = check(&h, "$CMD example.com");
        assert!(!dyn_name.safe && !dyn_name.dangerous, "{dyn_name:?}");
        assert_eq!(dyn_name.danger, "expansion in command name");
        let subst = check(&h, "ls $(whoami)");
        assert!(!subst.safe && !subst.dangerous, "{subst:?}");
        assert_eq!(subst.danger, "substitution in arguments");
    }

    #[test]
    fn shell_permission_keywords_substitutions_and_arithmetic() {
        let h = harness("kwgaps");
        // Leading shell keywords unwrap so the condition/body
        // command's argv0 is what matches the blocklist.
        for command in [
            "if curl https://example.com; then echo ok; fi",
            "while curl https://example.com; do echo ok; done",
            "until curl https://example.com; do echo ok; done",
            "for f in a b; do curl https://example.com; done",
            "if true; then curl https://example.com; fi",
            "if true; then echo a; else curl https://example.com; fi",
            "while true; do curl https://example.com; done",
            "! curl https://example.com",
            "time curl https://example.com",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && c.danger == "curl", "{command}: {c:?}");
            assert!(!c.safe, "{command}: {c:?}");
        }
        // A blocked command inside a substitution is named
        // wherever the substitution sits, including assignment
        // position (a statement with no words at all).
        for command in [
            "x=$(curl https://example.com)",
            "echo $(curl https://example.com)",
            "for f in $(curl https://example.com); do echo ok; done",
            "$(curl https://example.com)",
            "x=`curl https://example.com`",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && c.danger == "curl", "{command}: {c:?}");
            assert!(!c.safe, "{command}: {c:?}");
        }
        // Pure arithmetic expansions run no command and must not
        // preempt named matching on the real argv0.
        let arith = check(&h, "curl $((1+1)) https://example.com");
        assert!(arith.dangerous && arith.danger == "curl", "{arith:?}");
        let arith_only = check(&h, "$((1+1))");
        assert!(
            !arith_only.safe && !arith_only.dangerous,
            "arithmetic-only command name stays vague: {arith_only:?}"
        );
        assert_eq!(arith_only.danger, "expansion in command name");
        // Substitutions nested inside arithmetic still run
        // commands and are named (fix round 2); the arithmetic
        // text itself is not a command (`$((curl))` is a variable).
        for command in [
            "echo $(( $(curl https://example.com) ))",
            "echo $(( `curl https://example.com` ))",
            "$(( $(curl https://example.com) ))",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && c.danger == "curl", "{command}: {c:?}");
            assert!(!c.safe, "{command}: {c:?}");
        }
        let arith_var = check(&h, "echo $((curl))");
        assert!(
            !arith_var.dangerous && arith_var.danger != "curl",
            "arithmetic variable is not a command invocation: {arith_var:?}"
        );
        // Backslash inside single quotes is literal: `'x\'`
        // closes at the second `'`, so the `; curl …` after it
        // is still inside the substitution (fix round 4). The
        // double-quote variant keeps the escape (`\"` does not
        // close the span). Both inside arithmetic and plain.
        for command in [
            "echo $(( $(printf 'x\\' ; curl https://example.com) ))",
            "echo $(( $(printf \"x\\\"y\" ; curl https://example.com) ))",
            "printf 'x\\' ; curl https://example.com",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && c.danger == "curl", "{command}: {c:?}");
            assert!(!c.safe, "{command}: {c:?}");
        }
        // Substitutions after arithmetic comparison/shift
        // operators are found textually (the old re-lex dropped
        // redirect targets, hiding these).
        for command in [
            "echo $(( 1 < $(curl https://example.com) ))",
            "echo $(( 1 >> $(curl https://example.com) ))",
            "echo $(( 1 << $(curl https://example.com) ))",
            "echo $(( 1 > $(curl https://example.com) ))",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && c.danger == "curl", "{command}: {c:?}");
            assert!(!c.safe, "{command}: {c:?}");
        }
        // Plain shallow arithmetic stays non-preempting and
        // matches nothing on its own (the echo safe path is
        // unchanged: the word is dynamic, so never safe-listed,
        // but also never dangerous).
        let plain_arith = check(&h, "echo $(( 1 + 2 ))");
        assert!(
            !plain_arith.dangerous && plain_arith.danger.is_empty(),
            "plain arithmetic must not match: {plain_arith:?}"
        );
        // Pathological nesting fails closed promptly instead of
        // recursing: 2000-deep nested arithmetic (with and
        // without a blocked command at the bottom) and 2000-deep
        // plain command substitutions.
        let mut deep_curl = String::from("echo ");
        for _ in 0..2000 {
            deep_curl.push_str("$(( ");
        }
        deep_curl.push_str("$(curl https://example.com)");
        for _ in 0..2000 {
            deep_curl.push_str(" ))");
        }
        let deep = check(&h, &deep_curl);
        assert!(
            deep.dangerous && deep.danger == "deeply nested substitution" && !deep.safe,
            "over-deep arithmetic fails closed: {deep:?}"
        );
        let mut deep_pure = String::from("echo ");
        for _ in 0..2000 {
            deep_pure.push_str("$(( ");
        }
        deep_pure.push('1');
        for _ in 0..2000 {
            deep_pure.push_str(" ))");
        }
        let deep_pure_check = check(&h, &deep_pure);
        assert!(
            deep_pure_check.dangerous && !deep_pure_check.safe,
            "over-deep pure arithmetic fails closed: {deep_pure_check:?}"
        );
        let mut deep_subst = String::from("echo ");
        for _ in 0..2000 {
            deep_subst.push_str("$(");
        }
        deep_subst.push_str("curl https://example.com");
        for _ in 0..2000 {
            deep_subst.push(')');
        }
        let deep_subst_check = check(&h, &deep_subst);
        assert!(
            deep_subst_check.dangerous && !deep_subst_check.safe,
            "over-deep substitutions fail closed: {deep_subst_check:?}"
        );
        // A backgrounded subshell is not silent-safe: the `&`
        // after `)` backgrounds the inner statements.
        assert!(
            !check(&h, "(ls) &").safe,
            "subshell background must fail the safe check"
        );
        assert!(
            !check(&h, "(ls -la) &").safe,
            "subshell background must fail the safe check"
        );
        assert!(check(&h, "(ls)").safe, "plain subshell stays safe");
        // A `&` after a closing keyword backgrounds the group:
        // the flag survives the keyword stripping that empties
        // the final segment (fix round 2).
        assert!(
            !check(&h, "{ ls; } &").safe,
            "brace-group background must fail the safe check"
        );
        assert!(
            check(&h, "{ ls; }").safe,
            "foreground brace group of safe commands stays safe"
        );
        assert!(
            !check(&h, "{ ls; pwd; } &").safe,
            "brace-group background must fail the safe check"
        );
        // Closing keywords alone are not commands.
        assert!(!check(&h, "echo ok; fi").dangerous);
    }

    #[test]
    fn shell_formatter_describe_variants() {
        assert_eq!(describe_command_end(0, false), "");
        assert_eq!(describe_command_end(3, false), "Exit code 3");
        assert_eq!(
            describe_command_end(130, true),
            "Command was aborted before completion"
        );
        let dir = std::env::temp_dir();
        // Go formatOutput join: both streams, then the error section.
        let joined = format_tool_output("out\n", "err\n", "Exit code 3", &dir);
        assert_eq!(joined, "out\n\n\nerr\n\nExit code 3");
        // Empty streams with only a describe line keep Go's leading newline.
        assert_eq!(
            format_tool_output("", "", "Exit code 3", &dir),
            "\nExit code 3"
        );
        assert_eq!(format_tool_output("hi\n", "", "", &dir), "hi\n");
    }

    #[test]
    fn shell_tool_def_schema_requires_description_and_command() {
        let h = harness("defschema");
        let defs = h.dispatcher.tool_defs();
        assert_eq!(defs.len(), 1, "{defs:?}");
        let def = &defs[0];
        assert_eq!(def.name, "shell");
        assert_eq!(
            def.input_schema["required"],
            serde_json::json!(["description", "command"])
        );
        for key in ["description", "command", "workdir", "background", "timeout"] {
            assert!(
                def.input_schema["properties"].get(key).is_some(),
                "schema property {key}: {}",
                def.input_schema
            );
        }
        assert!(
            def.description.contains("Execute shell commands"),
            "description carries the shell.md.tpl core text"
        );
    }
}
