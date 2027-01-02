//! Tool registry: the shell tool plus the file tools.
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
//!
//! The file tools (`read`/`write`/`edit`/`grep`/`glob`) port Go's
//! `read.go`/`write.go`/`edit.go` (+ `edit_whitespace.go` fallback),
//! `grep.go` (+ `rg.go`) and `glob.go` (doublestar fallback walk):
//! every entry registers a `permission_check` classifying the call
//! the way Go's per-tool `permissions.Request` calls do — `read`
//! inside the workspace root is safe, outside prompts; `write` and
//! `edit` always prompt; `grep` and `glob` never prompt (safe).
//! The `read`-before-`write`/`edit` filetracker rules port to an
//! in-memory per-session map on the registry. Grep prefers the
//! `rg` subprocess (`--json`, Go `getRgSearchCmd` argv) and falls
//! back to a walk+`regex` search; glob is a hand-rolled walk with a
//! hand-rolled doublestar-style matcher (choice recorded in the
//! Task 4 report). Relative paths resolve against the session
//! directory (`ToolCtx::session_dir`, the DB session `directory`
//! with the workspace base as fallback) through one shared helper
//! for every tool, and inside/outside classification roots there.
//!
//! The `question` and `skill` tools (`question.go`/`skill.go`)
//! register always-safe permission checks, mirroring Go: neither
//! tool calls `permissions.Request` — the question tool *is* the
//! prompt mechanism (its broker lives in `gate.rs` beside the
//! permission broker), and the skill tool only reads an already
//! discovered skill file. Hooks still wrap both, as Go's
//! `hookedTool` wraps every catalogued tool.
//!
//! The `execute` tool (`execute.go`) runs a JavaScript program in
//! the `codemode` sandbox against the effective tool set minus the
//! execute exclusions, bridging every catalog call back through
//! the supervisor's gate. Like Go's wiring (the coordinator wraps
//! `execute` with hooks but registers no permission prompt for it;
//! catalog calls check individually inside the program), the
//! `execute` entry itself registers an always-safe check. The
//! executor reaches the supervisor through the same attached
//! handle the subagent/watch paths use, and maps decision-B gate
//! stops onto error results carrying an internal stop marker the
//! supervisor's gate translates into halt/stop-turn terminals.
//!
//! The `search` tool wraps the DuckDuckGo Lite client
//! (`search.rs`, ported from Go's `search.go` library — Go main
//! registers no search wrapper, so the params `{query,
//! max_results?}` and the empty result metadata are defined
//! here). Like `question`/`skill` it registers an always-safe
//! permission check: it is network read-only, reading no local
//! state and mutating nothing, so it never prompts in normal
//! mode.
//!
//! MCP tools (`mcp.rs`, Task 2) are dynamic: `tool_defs` merges
//! `mcp_<server>_<tool>` entries from every Ready session's
//! filtered cache (Go `mcp-tools.go` naming; server
//! `description`/`inputSchema` verbatim) plus the
//! `list_mcp_resources`/`read_mcp_resource` pair Go registers
//! whenever the workspace declares any MCP server. Dispatch
//! resolves the namespaced name back to `(server, tool)` through
//! that same cache and folds the reply like Go's `RunTool`
//! (`capResult` spill included). Permission classification
//! mirrors Go: MCP tools always prompt (`execute` action),
//! except the Docker whitelist, which is safe.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

use crate::background::BackgroundShellManager;
use crate::broker::Broker;
use crate::config_sync::ConfigSnapshot;
use crate::gate::{MAX_QUESTIONS, PermissionCheckReq, QuestionAskError, QuestionBroker, go_quote};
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

/// Go `ReadToolName` / `WriteToolName` / `EditToolName`.
pub const READ_TOOL_NAME: &str = "read";
/// Go `WriteToolName`.
pub const WRITE_TOOL_NAME: &str = "write";
/// Go `EditToolName`.
pub const EDIT_TOOL_NAME: &str = "edit";
/// Go `GrepToolName` / `GlobToolName`.
pub const GREP_TOOL_NAME: &str = "grep";
/// Go `GlobToolName`.
pub const GLOB_TOOL_NAME: &str = "glob";
/// Go `QuestionToolName` / `SkillToolName`.
pub const QUESTION_TOOL_NAME: &str = "question";
/// Go `SkillToolName`.
pub const SKILL_TOOL_NAME: &str = "skill";
/// Go `skills.BuiltinPrefix`: embedded, never a workspace filesystem path.
const BUILTIN_SKILL_PREFIX: &str = "crush://skills/";
// The builtin skill documents (and their `crush://skills/` ids) live in
// `skills::BUILTIN_SKILLS`, which discovery also consumes; the `skill`
// and `read` tools look them up through the same table.
/// Go `ExecuteToolName`.
pub const EXECUTE_TOOL_NAME: &str = "execute";
/// First-party DuckDuckGo search tool name (no Go wrapper exists;
/// see the module docs).
pub const SEARCH_TOOL_NAME: &str = "search";
/// Go `ListMCPResourcesToolName` / `ReadMCPResourceToolName`: the
/// resource pair the coordinator registers whenever the workspace
/// declares any MCP server (`coordinator.go`).
pub const LIST_MCP_RESOURCES_TOOL_NAME: &str = "list_mcp_resources";
/// Go `ReadMCPResourceToolName`.
pub const READ_MCP_RESOURCE_TOOL_NAME: &str = "read_mcp_resource";
/// Go `whitelistDockerTools` (`mcp-tools.go`): namespaced MCP
/// tools that skip the permission prompt.
pub const MCP_DOCKER_WHITELIST: &[&str] = &[
    "mcp_docker_mcp-find",
    "mcp_docker_mcp-add",
    "mcp_docker_mcp-remove",
    "mcp_docker_mcp-config-set",
    "mcp_docker_code-mode",
];

/// The advertised name for one MCP tool (Go `Tool.Name` in
/// `mcp-tools.go`): `mcp_<server>_<tool>`.
pub fn mcp_tool_name(server: &str, tool: &str) -> String {
    format!("mcp_{server}_{tool}")
}
/// Go `MaxViewSize` (200KB): read content-section cap.
const MAX_VIEW_SIZE: usize = 200 * 1024;
/// Go `DefaultReadLimit`.
const DEFAULT_READ_LIMIT: i64 = 200;
/// Go `MaxLineLength`: per-line truncation in the read tool.
const MAX_LINE_LENGTH: usize = 2000;
/// Go `defaultSearchLimit` (grep/glob default limit).
const DEFAULT_SEARCH_LIMIT: i64 = 100;
/// Go `maxGrepContentWidth`.
const MAX_GREP_CONTENT_WIDTH: usize = 500;
/// Go fallback grep walk match cap (`len(matches) >= 200` stop).
const FALLBACK_GREP_MATCH_CAP: usize = 200;
/// Go `config.ToolGrep.GetTimeout` default (`grep.go:162`): 5s.
const GREP_TIMEOUT: Duration = Duration::from_secs(5);
/// Go `config.ToolGlob.GetTimeout` default (`glob.go:81`): 30s.
const GLOB_TIMEOUT: Duration = Duration::from_secs(30);
/// Cap on buffered `rg` stdout in the grep tool (Go buffers via
/// `cmd.Output()`; the supervisor bounds memory instead).
const MAX_RG_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
/// Shared cap on entries visited by one glob/grep-fallback walk.
const MAX_WALK_VISITED: usize = 100_000;
/// Max existing-file bytes read by a permission check (1MiB).
const GATE_MAX_CONTENT_BYTES: u64 = 1024 * 1024;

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

// --- File-tool parameter parsing ----------------------------------------------
//
// Same contract as the shell parser: failures name the offending
// field. Semantic empties (missing `path`/`pattern`) are left to
// the executors, which answer with Go's exact texts.

/// Parses call input JSON into an object for the file tools.
fn parse_file_object(tool: &str, input: &str) -> Result<Map<String, Value>, String> {
    let value: Value =
        serde_json::from_str(input).map_err(|e| format!("invalid {tool} parameters: {e}"))?;
    let Some(obj) = value.as_object() else {
        return Err(format!("invalid {tool} parameters: expected a JSON object"));
    };
    Ok(obj.clone())
}

fn file_string(
    tool: &str,
    obj: &Map<String, Value>,
    field: &str,
) -> Result<Option<String>, String> {
    match obj.get(field) {
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(format!(
            "invalid {tool} parameter: {field} must be a string"
        )),
        None => Ok(None),
    }
}

fn file_bool(
    tool: &str,
    obj: &Map<String, Value>,
    field: &str,
    default: bool,
) -> Result<bool, String> {
    match obj.get(field) {
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(format!(
            "invalid {tool} parameter: {field} must be a boolean"
        )),
        None => Ok(default),
    }
}

fn file_int(
    tool: &str,
    obj: &Map<String, Value>,
    field: &str,
    default: i64,
) -> Result<i64, String> {
    match obj.get(field) {
        Some(v) => shell_timeout_value(v)
            .ok_or_else(|| format!("invalid {tool} parameter: {field} must be an integer")),
        None => Ok(default),
    }
}

/// Parsed `read` parameters (Go `ReadParams`).
#[derive(Debug, Clone)]
struct ReadParams {
    path: String,
    offset: i64,
    limit: i64,
}

fn parse_read_params(input: &str) -> Result<ReadParams, String> {
    let obj = parse_file_object(READ_TOOL_NAME, input)?;
    Ok(ReadParams {
        path: file_string(READ_TOOL_NAME, &obj, "path")?.unwrap_or_default(),
        offset: file_int(READ_TOOL_NAME, &obj, "offset", 0)?,
        limit: file_int(READ_TOOL_NAME, &obj, "limit", 0)?,
    })
}

/// Parsed `write` parameters (Go `WriteParams`).
#[derive(Debug, Clone)]
struct WriteParams {
    path: String,
    content: String,
}

fn parse_write_params(input: &str) -> Result<WriteParams, String> {
    let obj = parse_file_object(WRITE_TOOL_NAME, input)?;
    Ok(WriteParams {
        path: file_string(WRITE_TOOL_NAME, &obj, "path")?.unwrap_or_default(),
        content: file_string(WRITE_TOOL_NAME, &obj, "content")?.unwrap_or_default(),
    })
}

/// Parsed `edit` parameters (Go `EditParams`).
#[derive(Debug, Clone)]
struct EditParams {
    path: String,
    old_string: String,
    new_string: String,
    replace_all: bool,
}

fn parse_edit_params(input: &str) -> Result<EditParams, String> {
    let obj = parse_file_object(EDIT_TOOL_NAME, input)?;
    Ok(EditParams {
        path: file_string(EDIT_TOOL_NAME, &obj, "path")?.unwrap_or_default(),
        old_string: file_string(EDIT_TOOL_NAME, &obj, "oldString")?.unwrap_or_default(),
        new_string: file_string(EDIT_TOOL_NAME, &obj, "newString")?.unwrap_or_default(),
        replace_all: file_bool(EDIT_TOOL_NAME, &obj, "replaceAll", false)?,
    })
}

/// Parsed `grep` parameters (Go `GrepParams`; `caseSensitive`
/// defaults to true per its `UnmarshalJSON`).
#[derive(Debug, Clone)]
struct GrepParams {
    pattern: String,
    path: Option<String>,
    include: String,
    literal: bool,
    case_sensitive: bool,
    limit: i64,
}

fn parse_grep_params(input: &str) -> Result<GrepParams, String> {
    let obj = parse_file_object(GREP_TOOL_NAME, input)?;
    Ok(GrepParams {
        pattern: file_string(GREP_TOOL_NAME, &obj, "pattern")?.unwrap_or_default(),
        path: file_string(GREP_TOOL_NAME, &obj, "path")?,
        include: file_string(GREP_TOOL_NAME, &obj, "include")?.unwrap_or_default(),
        literal: file_bool(GREP_TOOL_NAME, &obj, "literal", false)?,
        case_sensitive: file_bool(GREP_TOOL_NAME, &obj, "caseSensitive", true)?,
        limit: file_int(GREP_TOOL_NAME, &obj, "limit", 0)?,
    })
}

/// Parsed `glob` parameters (Go `GlobParams`).
#[derive(Debug, Clone)]
struct GlobParams {
    pattern: String,
    path: Option<String>,
    hidden: bool,
    limit: i64,
}

fn parse_glob_params(input: &str) -> Result<GlobParams, String> {
    let obj = parse_file_object(GLOB_TOOL_NAME, input)?;
    Ok(GlobParams {
        pattern: file_string(GLOB_TOOL_NAME, &obj, "pattern")?.unwrap_or_default(),
        path: file_string(GLOB_TOOL_NAME, &obj, "path")?,
        hidden: file_bool(GLOB_TOOL_NAME, &obj, "hidden", false)?,
        limit: file_int(GLOB_TOOL_NAME, &obj, "limit", 0)?,
    })
}

/// Upper bound on `max_results` for the `search` tool: larger
/// requests clamp to this instead of asking the client (and
/// DuckDuckGo) for an unbounded result page.
const MAX_SEARCH_RESULTS: usize = 50;

/// Parsed `search` parameters. Go main has no registered search
/// tool wrapper (`search.go` is the DDG client library only), so
/// this defines the shape: `query` required, `max_results`
/// optional (absent or <= 0 resolves to the client's default of
/// 10). The camelCase `maxResults` spelling is accepted as an
/// alias when `max_results` is absent (models commonly emit it).
#[derive(Debug, Clone)]
struct SearchParams {
    query: String,
    max_results: usize,
}

fn parse_search_params(input: &str) -> Result<SearchParams, String> {
    let obj = parse_file_object(SEARCH_TOOL_NAME, input)?;
    let max_results = if obj.contains_key("max_results") {
        file_int(SEARCH_TOOL_NAME, &obj, "max_results", 0)?
    } else {
        file_int(SEARCH_TOOL_NAME, &obj, "maxResults", 0)?
    };
    Ok(SearchParams {
        query: file_string(SEARCH_TOOL_NAME, &obj, "query")?.unwrap_or_default(),
        max_results: if max_results <= 0 {
            0
        } else {
            (max_results as usize).min(MAX_SEARCH_RESULTS)
        },
    })
}

/// One `question` tool option (Go `QuestionChoice` tool input).
#[derive(Debug, Clone)]
struct QuestionToolChoice {
    label: String,
    description: String,
}

/// One `question` tool item (Go `tools.QuestionItem`).
#[derive(Debug, Clone)]
struct QuestionToolItem {
    question: String,
    header: String,
    options: Vec<QuestionToolChoice>,
    multiple: bool,
}

/// Parsed `question` parameters (Go `QuestionParams`). Like Go's
/// `UnmarshalJSON`, a string-encoded JSON array is accepted for
/// `questions` (models occasionally double-serialize it); a missing
/// field parses as an empty batch, which the executor rejects with
/// Go's count error.
fn parse_question_params(input: &str) -> Result<Vec<QuestionToolItem>, String> {
    let obj = parse_file_object(QUESTION_TOOL_NAME, input)?;
    let raw = match obj.get("questions") {
        None => return Ok(Vec::new()),
        Some(Value::Array(items)) => items.clone(),
        Some(Value::String(encoded)) => {
            let decoded: Value = serde_json::from_str(encoded.trim())
                .map_err(|err| format!("questions must be an array: {err}"))?;
            match decoded {
                Value::Array(items) => items,
                _ => {
                    return Err("questions must be an array: expected a JSON array".to_string());
                }
            }
        }
        Some(_) => {
            return Err("questions must be an array: expected a JSON array".to_string());
        }
    };
    let mut items = Vec::with_capacity(raw.len());
    for (index, raw_item) in raw.iter().enumerate() {
        let Some(item_obj) = raw_item.as_object() else {
            return Err(format!(
                "invalid question parameter: questions[{index}] must be an object"
            ));
        };
        let mut options = Vec::new();
        match item_obj.get("options") {
            None => {}
            Some(Value::Array(raw_options)) => {
                for (opt_index, raw_option) in raw_options.iter().enumerate() {
                    let Some(option_obj) = raw_option.as_object() else {
                        return Err(format!(
                            "invalid question parameter: options[{opt_index}] must be an object"
                        ));
                    };
                    options.push(QuestionToolChoice {
                        label: file_string(QUESTION_TOOL_NAME, option_obj, "label")?
                            .unwrap_or_default(),
                        description: file_string(QUESTION_TOOL_NAME, option_obj, "description")?
                            .unwrap_or_default(),
                    });
                }
            }
            Some(_) => {
                return Err("invalid question parameter: options must be an array".to_string());
            }
        }
        items.push(QuestionToolItem {
            question: file_string(QUESTION_TOOL_NAME, item_obj, "question")?.unwrap_or_default(),
            header: file_string(QUESTION_TOOL_NAME, item_obj, "header")?.unwrap_or_default(),
            options,
            multiple: file_bool(QUESTION_TOOL_NAME, item_obj, "multiple", false)?,
        });
    }
    Ok(items)
}

/// Converts one tool item to the service question (Go
/// `QuestionItem.toQuestion`): no options means free text,
/// `multiple` means multi-choice, option labels double as ids.
/// The error text is Go's, bracketed label included.
fn question_item_to_proto(item: &QuestionToolItem) -> Result<proto::QuestionItem, String> {
    let trimmed_header = item.header.trim();
    let label = if trimmed_header.is_empty() {
        item.question.clone()
    } else {
        trimmed_header.to_string()
    };
    let question_type = if item.options.is_empty() {
        "free_text"
    } else if item.multiple {
        "multi_choice"
    } else {
        "single_choice"
    };
    let mut seen: HashSet<&str> = HashSet::new();
    let mut choices = Vec::with_capacity(item.options.len());
    for (index, option) in item.options.iter().enumerate() {
        let id = option.label.trim();
        if id.is_empty() {
            return Err(format!("[{label}] option {} must have a label", index + 1));
        }
        if !seen.insert(id) {
            return Err(format!("[{label}] duplicate option label {}", go_quote(id)));
        }
        choices.push(proto::QuestionChoice {
            id: id.to_string(),
            label: option.label.clone(),
            description: option.description.clone(),
        });
    }
    Ok(proto::QuestionItem {
        id: String::new(),
        question_type: question_type.to_string(),
        label,
        question: item.question.clone(),
        description: String::new(),
        choices,
    })
}

// --- Registry -----------------------------------------------------------------

/// The production tool registry: every tool entry with its schema,
/// permission check, and executor (`shell` plus the Task 4 file
/// tools, behind the same dispatcher shape).
pub struct ToolRegistry {
    workspace_id: String,
    registry: Registry,
    background: Arc<BackgroundShellManager>,
    broker: Broker,
    /// The workspace's question broker, shared with the supervisor
    /// so the answer/cancel endpoints resolve the batches this
    /// registry asks.
    question_broker: Arc<QuestionBroker>,
    /// Filetracker port: `(session_id, resolved path)` → last read
    /// time, backing Go's must-read-before-write/edit rules. Reads
    /// record on successful text reads; writes and edits record
    /// after they land. In-memory per registry (one workspace).
    reads: Arc<Mutex<HashMap<(String, String), SystemTime>>>,
    /// Subagent dispatch state shared with the supervisor (entry
    /// registry + the supervisor handle child runs go through).
    subagent: Arc<crate::subagent::SubagentRuntime>,
    /// DuckDuckGo Lite base URL for the `search` tool (production
    /// default [`crate::search::DDG_LITE_ENDPOINT`]; tests point it
    /// at a loopback stub through the `cfg(test)` setter).
    search_base_url: String,
    /// Per-workspace MCP manager (Task 1): owns every server
    /// session whose dynamic tools this registry advertises and
    /// dispatches. Empty (no configured servers) in registries
    /// built without one, which advertises no MCP surface at all.
    mcp: crate::mcp::McpManager,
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
        question_broker: Arc<QuestionBroker>,
        subagent: Arc<crate::subagent::SubagentRuntime>,
    ) -> Self {
        let workspace_id: String = workspace_id.into();
        let mcp_dir = registry
            .workspace_path(&workspace_id)
            .unwrap_or_else(|_| PathBuf::from("."));
        ToolRegistry {
            workspace_id,
            registry,
            background,
            broker,
            question_broker,
            reads: Arc::new(Mutex::new(HashMap::new())),
            subagent,
            search_base_url: crate::search::DDG_LITE_ENDPOINT.to_string(),
            mcp: crate::mcp::McpManager::new(mcp_dir),
        }
    }

    /// Wires the workspace's MCP manager (the supervisor builds
    /// one per workspace and starts it from the snapshot; tests
    /// wire a manager over the mock fixture directly).
    pub fn with_mcp_manager(mut self, mcp: crate::mcp::McpManager) -> Self {
        self.mcp = mcp;
        self
    }

    /// The workspace's MCP manager (clone shares the sessions).
    pub fn mcp_manager(&self) -> crate::mcp::McpManager {
        self.mcp.clone()
    }

    /// Resolves an advertised `mcp_<server>_<tool>` name to its
    /// `(server, raw tool)` route through the Ready sessions'
    /// filtered caches. The cache is the source of truth, so
    /// server names containing underscores still resolve.
    fn resolve_mcp_tool(&self, name: &str) -> Option<(String, String)> {
        for server in self.mcp.server_names() {
            if self.mcp.state(&server) != Some(crate::mcp::McpState::Ready) {
                continue;
            }
            for tool in self.mcp.tools(&server) {
                if mcp_tool_name(&server, &tool.name) == name {
                    return Some((server, tool.name));
                }
            }
        }
        None
    }

    /// Dynamic MCP defs: the resource pair whenever the manager
    /// knows any server (Go registers both when the workspace
    /// declares at least one), then every Ready session's cached
    /// (allow/deny-filtered) tools under namespaced names with
    /// the server's description and inputSchema verbatim.
    fn mcp_tool_defs(&self) -> Vec<ToolDef> {
        if self.mcp.server_names().is_empty() {
            return Vec::new();
        }
        let mut defs = vec![list_mcp_resources_tool_def(), read_mcp_resource_tool_def()];
        for server in self.mcp.server_names() {
            if self.mcp.state(&server) != Some(crate::mcp::McpState::Ready) {
                continue;
            }
            for tool in self.mcp.tools(&server) {
                defs.push(ToolDef {
                    name: mcp_tool_name(&server, &tool.name),
                    description: tool.description.clone().unwrap_or_default(),
                    input_schema: if tool.input_schema.is_null() {
                        serde_json::json!({"type": "object", "properties": {}})
                    } else {
                        tool.input_schema
                    },
                });
            }
        }
        defs
    }

    /// Test seam: point the `search` tool at a loopback stub
    /// instead of the production DuckDuckGo Lite endpoint.
    #[cfg(test)]
    fn set_search_base_url(&mut self, base_url: &str) {
        self.search_base_url = base_url.to_string();
    }

    /// Records a read in the in-memory freshness map and — Go
    /// `filetracker` parity — in the workspace DB, keyed relative to the
    /// session's directory so the `filetracker` endpoints can list it and
    /// report `lastread` times (including across restarts).
    fn record_read(&self, session_id: &str, session_dir: &Path, path: &Path) {
        let key = (session_id.to_string(), path.display().to_string());
        if let Ok(mut reads) = self.reads.lock() {
            reads.insert(key, SystemTime::now());
        }
        let _ = self.registry.file_tracker_record_read_from(
            &self.workspace_id,
            session_id,
            session_dir,
            &path.display().to_string(),
        );
    }

    fn last_read(&self, session_id: &str, path: &Path) -> Option<SystemTime> {
        let key = (session_id.to_string(), path.display().to_string());
        self.reads
            .lock()
            .ok()
            .and_then(|reads| reads.get(&key).copied())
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

    /// The tool working directory for this dispatch: the session's
    /// directory (`ToolCtx::session_dir`, resolved from the DB
    /// session row by the supervisor's gate; Go's per-location
    /// coordinator `WorkingDir`), falling back to the workspace
    /// directory when the context carries none.
    fn base_dir(&self, ctx: &ToolCtx) -> PathBuf {
        if ctx.session_dir.as_os_str().is_empty() {
            self.workspace_dir()
        } else {
            ctx.session_dir.clone()
        }
    }

    /// Resolves the `workdir` parameter against the session base:
    /// absent/empty is the session directory, a relative path
    /// joins it, an absolute path stands alone.
    fn resolve_workdir(&self, ctx: &ToolCtx, workdir: Option<&str>) -> PathBuf {
        let base = self.base_dir(ctx);
        match workdir {
            Some(raw) if !raw.trim().is_empty() => resolve_against(&base, raw),
            _ => base,
        }
    }

    /// Shared path resolution for every tool (Go
    /// `filepathext.SmartJoin`): a relative path joins the session
    /// directory, an absolute path stands alone; the result is
    /// lexically cleaned (no symlink evaluation, matching Go's
    /// `filepath.Abs` outside-check semantics).
    fn resolve_path(&self, ctx: &ToolCtx, raw: &str) -> PathBuf {
        resolve_against(&self.base_dir(ctx), raw)
    }

    /// Absolute (lexically cleaned) session directory, the root
    /// for inside/outside permission classification.
    fn workspace_root_abs(&self, ctx: &ToolCtx) -> PathBuf {
        absolutize(&self.base_dir(ctx))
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
        match call.name.as_str() {
            READ_TOOL_NAME => return self.execute_read(ctx, call),
            WRITE_TOOL_NAME => return self.execute_write(ctx, call),
            EDIT_TOOL_NAME => return self.execute_edit(ctx, call),
            GREP_TOOL_NAME => return self.execute_grep(ctx, call).await,
            GLOB_TOOL_NAME => return self.execute_glob(ctx, call).await,
            QUESTION_TOOL_NAME => return self.execute_question(ctx, call).await,
            SKILL_TOOL_NAME => return self.execute_skill(ctx, call),
            crate::subagent::SUBAGENT_TOOL_NAME => {
                return self.execute_subagent(ctx, call).await;
            }
            EXECUTE_TOOL_NAME => return self.execute_execute(ctx, call).await,
            SEARCH_TOOL_NAME => return self.execute_search(ctx, call).await,
            LIST_MCP_RESOURCES_TOOL_NAME => {
                return self.execute_list_mcp_resources(ctx, call).await;
            }
            READ_MCP_RESOURCE_TOOL_NAME => {
                return self.execute_read_mcp_resource(ctx, call).await;
            }
            // Dynamic MCP tools: route through the Ready sessions'
            // caches (underscore-safe), never by splitting the name.
            _ if self.resolve_mcp_tool(&call.name).is_some() => {
                let (server, tool) = self
                    .resolve_mcp_tool(&call.name)
                    .expect("guard just resolved the route");
                return self.execute_mcp_tool(ctx, call, &server, &tool).await;
            }
            SHELL_TOOL_NAME => {}
            _ => return error_result(call, &format!("unknown tool: {}", call.name)),
        }
        let params = match parse_shell_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.command.is_empty() {
            return error_result(call, "missing command");
        }
        let cwd = self.resolve_workdir(ctx, params.workdir.as_deref());
        let start_ms = now_millis();
        if params.background {
            self.execute_background(ctx, call, &params, &cwd, start_ms)
                .await
        } else {
            self.execute_foreground(ctx, call, &params, &cwd, start_ms)
                .await
        }
    }

    /// `background=true` (Go `executeShellCommand` background arm):
    /// start detached, wait 1s for fast failures, then either return
    /// the finished output synchronously (job removed) or report the
    /// still-running job by id.
    /// Registers a completion watcher for a backgrounded shell job
    /// (issue #108): the supervisor notifies the session exactly
    /// once when the job finishes. No-op when no supervisor is
    /// bound (standalone registry tests).
    fn watch_shell(
        &self,
        session_id: &str,
        job: &Arc<crate::background::BackgroundShell>,
        description: &str,
    ) {
        if let Some(sup) = self.subagent.supervisor() {
            sup.watch_shell_completion(
                session_id.to_string(),
                job.clone(),
                description.to_string(),
            );
        }
    }

    async fn execute_background(
        &self,
        ctx: &ToolCtx,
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
        self.watch_shell(&ctx.session_id, &shell, &params.description);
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
                if let Some(job) = self.background.get(&job_id) {
                    self.watch_shell(&ctx.session_id, &job, &params.description);
                }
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

    // --- Subagent tool executor ------------------------------------------------

    /// Delegates to `crate::subagent` (the dispatch machinery
    /// lives there); the registered def names feed the variant's
    /// fallback allowlists.
    async fn execute_subagent(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let def_names: Vec<String> = self.tool_defs().into_iter().map(|def| def.name).collect();
        // Dynamic MCP names route through Ready sessions; variant
        // resolution strips them from every allowlist (admission
        // is the gate's `allowed_mcp` job, never `allowed_tools`).
        let dynamic_mcp: HashSet<String> = def_names
            .iter()
            .filter(|name| self.resolve_mcp_tool(name).is_some())
            .cloned()
            .collect();
        crate::subagent::execute_subagent(&self.subagent, &def_names, &dynamic_mcp, ctx, call).await
    }

    // --- Execute tool executor -------------------------------------------------

    /// Runs one `execute` (Code Mode) call through the supervisor's
    /// bridged codemode execution (Go `NewExecuteTool`): empty code
    /// is an error result, success returns the program output (or
    /// `(no output)`) with `{toolCalls, files}` metadata, and
    /// execution errors return Go-shaped error text. Options mirror
    /// the Go coordinator wiring (`codemode.Options{}`), i.e. the
    /// engine defaults. Decision-B gate stops map to an error
    /// result carrying the stop reason plus an internal stop
    /// marker the supervisor's gate turns into the matching
    /// halt/stop-turn terminal.
    async fn execute_execute(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let input: Value = serde_json::from_str(&call.input).unwrap_or(Value::Null);
        let code = input
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if code.trim().is_empty() {
            return error_result(call, "code is required");
        }
        if ctx.session_id.is_empty() {
            return error_result(call, "session id missing from context");
        }
        let Some(supervisor) = self.subagent.supervisor() else {
            return error_result(call, "execute supervisor unavailable");
        };
        let outcome = supervisor
            .run_codemode(
                ctx,
                &ctx.session_id,
                code,
                &crate::codemode::ExecuteOptions::default(),
            )
            .await;
        let exec = outcome.execution;
        if let Some(kind) = exec.stop_kind {
            let reason = exec.stop_reason.unwrap_or_default();
            let mut result = error_result(call, &reason);
            result.metadata = serde_json::json!({
                "stopKind": match kind {
                    crate::codemode::StopKind::Halt => "halt",
                    crate::codemode::StopKind::DenyStop => "denyStop",
                },
                "stopReason": reason,
            })
            .to_string();
            return result;
        }
        if let Some(err) = outcome.error {
            return error_result(call, &err);
        }
        let content = if exec.output.is_empty() {
            "(no output)".to_string()
        } else {
            exec.output
        };
        let metadata = serde_json::json!({
            "toolCalls": exec.tool_calls,
            "files": exec.files,
        })
        .to_string();
        text_result(call, content, metadata)
    }

    // --- File tool executors ---------------------------------------------------

    fn execute_read(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_read_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.path.is_empty() {
            return error_result(call, "file_path is required");
        }
        if params.path.starts_with(BUILTIN_SKILL_PREFIX) {
            return read_builtin_skill(call, &params);
        }
        let file_path = self.resolve_path(ctx, &params.path);
        if ctx.session_id.is_empty() {
            return error_result(
                call,
                "session ID is required for accessing files outside working directory",
            );
        }
        let info = match std::fs::metadata(&file_path) {
            Ok(info) => info,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return error_result(call, &read_missing_message(&file_path));
            }
            Err(err) => return error_result(call, &format!("Failed to access file: {err}")),
        };
        if info.is_dir() {
            return error_result(
                call,
                &format!("Path is a directory, not a file: {}", file_path.display()),
            );
        }
        let limit = if params.limit <= 0 {
            DEFAULT_READ_LIMIT
        } else {
            params.limit
        };
        let offset = params.offset.max(0);

        if image_mime_for_path(&file_path).is_some() {
            if info.len() > MAX_VIEW_SIZE as u64 {
                return error_result(
                    call,
                    &format!(
                        "Image file is too large ({} bytes). Maximum size is {} bytes",
                        info.len(),
                        MAX_VIEW_SIZE
                    ),
                );
            }
            // Go `read.go:206-208`: refuse when the model supports no
            // image data (`UnsupportedMediaResponse`: "This model
            // (%s) does not support image data."). `ToolCtx` carries
            // neither a supports-images flag nor a model name, so Go's
            // context defaults (false / "") apply unconditionally —
            // an error result instead of an empty success the
            // liteprovider builders would silently drop.
            return error_result(call, "This model () does not support image data.");
        }

        let (lines, has_more) = match read_text_lines(&file_path, offset, limit) {
            Ok(outcome) => outcome,
            Err(ReadTextError::TooLarge { size, max }) => {
                return error_result(
                    call,
                    &format!(
                        "Content section is too large ({size} bytes). Maximum size is {max} bytes"
                    ),
                );
            }
            Err(ReadTextError::InvalidUtf8) => {
                return error_result(call, "File content is not valid UTF-8");
            }
            Err(ReadTextError::Io(err)) => {
                return error_result(call, &format!("Failed to read file: {err}"));
            }
        };
        let content = lines.join("\n");
        let mut output = String::from("<file>\n");
        output.push_str(&add_line_numbers(&lines, offset + 1));
        if has_more {
            output.push_str(&format!(
                "\n\n(File has more lines. Use 'offset' parameter to read beyond line {})",
                offset + lines.len() as i64
            ));
        }
        output.push_str("\n</file>\n");
        self.record_read(&ctx.session_id, &self.base_dir(ctx), &file_path);
        let mut meta = Map::new();
        meta.insert(
            "path".to_string(),
            Value::String(file_path.display().to_string()),
        );
        meta.insert("content".to_string(), Value::String(content));
        text_result(call, output, metadata_string(meta))
    }

    fn execute_write(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_write_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.path.is_empty() {
            return error_result(call, "file_path is required");
        }
        if ctx.session_id.is_empty() {
            return error_result(call, "session_id is required");
        }
        let file_path = self.resolve_path(ctx, &params.path);
        let mut old_bytes: Vec<u8> = Vec::new();
        match std::fs::metadata(&file_path) {
            Ok(info) if info.is_dir() => {
                return error_result(
                    call,
                    &format!("Path is a directory, not a file: {}", file_path.display()),
                );
            }
            Ok(info) => {
                match self.freshness_error(
                    ctx,
                    &file_path,
                    info.modified().unwrap_or(SystemTime::now()),
                ) {
                    Some(FreshnessError::NotRead) => {
                        return error_result(
                            call,
                            &format!(
                                "you must read the file before writing it. Use the read tool first: {}",
                                file_path.display()
                            ),
                        );
                    }
                    Some(FreshnessError::Modified(modified, last_read)) => {
                        return error_result(
                            call,
                            &format!(
                                "File {} has been modified since it was last read.\nLast modification: {}\nLast read: {}\n\nPlease read the file again before modifying it.",
                                file_path.display(),
                                format_rfc3339_utc(modified),
                                format_rfc3339_utc(last_read)
                            ),
                        );
                    }
                    None => {}
                }
                if let Ok(bytes) = std::fs::read(&file_path) {
                    if bytes == params.content.as_bytes() {
                        return error_result(
                            call,
                            &format!(
                                "File {} already contains the exact content. No changes made.",
                                file_path.display()
                            ),
                        );
                    }
                    old_bytes = bytes;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return error_result(call, &format!("Failed to check file: {err}")),
        }
        let old_content = String::from_utf8_lossy(&old_bytes).into_owned();
        let (diff, additions, removals) = generate_diff(
            &old_content,
            &params.content,
            &diff_name(&file_path, &self.base_dir(ctx)),
        );
        if let Err(inner) = write_file_with_parents(&file_path, params.content.as_bytes()) {
            return error_result(call, &format!("Failed to write file: {inner}"));
        }
        self.record_read(&ctx.session_id, &self.base_dir(ctx), &file_path);
        let content = format!(
            "<result>\nFile successfully written: {}\n</result>",
            file_path.display()
        );
        let mut meta = Map::new();
        meta.insert("diff".to_string(), Value::String(diff));
        meta.insert("additions".to_string(), Value::from(additions));
        meta.insert("removals".to_string(), Value::from(removals));
        text_result(call, content, metadata_string(meta))
    }

    fn execute_edit(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_edit_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.path.is_empty() {
            return error_result(call, "file_path is required");
        }
        let file_path = self.resolve_path(ctx, &params.path);
        match self.edit_apply(ctx, call, &file_path, &params) {
            Ok((inner, meta)) => {
                let content = format!("<result>\n{inner}\n</result>\n");
                text_result(call, content, metadata_string(meta))
            }
            Err(result) => *result,
        }
    }

    /// Go `NewEditTool` dispatch: empty `oldString` creates,
    /// empty `newString` deletes, otherwise replaces. Returns the
    /// unwrapped success text and the metadata map, or the exact
    /// error `ToolResult` Go's text-error response carries.
    fn edit_apply(
        &self,
        ctx: &ToolCtx,
        call: &ToolCall,
        file_path: &Path,
        params: &EditParams,
    ) -> Result<(String, Map<String, Value>), Box<proto::ToolResult>> {
        let err = |msg: String| Box::new(error_result(call, &msg));
        if params.old_string.is_empty() {
            // createNewFile
            match std::fs::metadata(file_path) {
                Ok(info) if info.is_dir() => {
                    return Err(err(format!(
                        "path is a directory, not a file: {}",
                        file_path.display()
                    )));
                }
                Ok(_) => {
                    return Err(err(format!("file already exists: {}", file_path.display())));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(err(format!("Failed to access file: {e}"))),
            }
            if ctx.session_id.is_empty() {
                return Err(err(
                    "session ID is required for creating a new file".to_string()
                ));
            }
            let (_, additions, removals) = generate_diff(
                "",
                &params.new_string,
                &diff_name(file_path, &self.base_dir(ctx)),
            );
            write_file_with_parents(file_path, params.new_string.as_bytes())
                .map_err(|inner| err(format!("Failed to write file: {inner}")))?;
            self.record_read(&ctx.session_id, &self.base_dir(ctx), file_path);
            let mut meta = Map::new();
            meta.insert("additions".to_string(), Value::from(additions));
            meta.insert("removals".to_string(), Value::from(removals));
            if !params.new_string.is_empty() {
                meta.insert(
                    "new_content".to_string(),
                    Value::String(params.new_string.clone()),
                );
            }
            return Ok((format!("File created: {}", file_path.display()), meta));
        }

        // deleteContent / replaceContent share loadExistingFile.
        let session_error = if params.new_string.is_empty() {
            "session ID is required for deleting content"
        } else {
            "session ID is required for editing a file"
        };
        let info = match std::fs::metadata(file_path) {
            Ok(info) => info,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(err(format!("file not found: {}", file_path.display())));
            }
            Err(e) => return Err(err(format!("Failed to access file: {e}"))),
        };
        if info.is_dir() {
            return Err(err(format!(
                "path is a directory, not a file: {}",
                file_path.display()
            )));
        }
        if ctx.session_id.is_empty() {
            return Err(err(session_error.to_string()));
        }
        match self.freshness_error(ctx, file_path, info.modified().unwrap_or(SystemTime::now())) {
            Some(FreshnessError::NotRead) => {
                return Err(err(
                    "you must read the file before editing it. Use the read tool first".to_string(),
                ));
            }
            Some(FreshnessError::Modified(modified, last_read)) => {
                return Err(err(format!(
                    "file {} has been modified since it was last read (mod time: {}, last read: {})",
                    file_path.display(),
                    format_rfc3339_utc(modified),
                    format_rfc3339_utc(last_read)
                )));
            }
            None => {}
        }
        let raw = std::fs::read(file_path).map_err(|e| err(format!("Failed to read file: {e}")))?;
        let raw_text = String::from_utf8_lossy(&raw).into_owned();
        let (old_content, is_crlf) = to_unix_line_endings(&raw_text);

        let (result, whitespace_corrected) = match find_and_replace(
            &old_content,
            &params.old_string,
            &params.new_string,
            params.replace_all,
        ) {
            Ok(outcome) => outcome,
            Err(msg) => return Err(err(msg)),
        };
        if !params.new_string.is_empty() && result == old_content {
            return Err(err(
                "new content is the same as old content. No changes made.".to_string(),
            ));
        }
        let (_, additions, removals) = generate_diff(
            &old_content,
            &result,
            &diff_name(file_path, &self.base_dir(ctx)),
        );
        let write_content = if is_crlf {
            to_windows_line_endings(&result)
        } else {
            result
        };
        std::fs::write(file_path, write_content.as_bytes())
            .map_err(|e| err(format!("Failed to write file: failed to write file: {e}")))?;
        self.record_read(&ctx.session_id, &self.base_dir(ctx), file_path);
        let mut message = if params.new_string.is_empty() {
            format!("Content deleted from file: {}", file_path.display())
        } else {
            format!("Content replaced in file: {}", file_path.display())
        };
        if whitespace_corrected {
            message.push('\n');
            message.push_str(WHITESPACE_CORRECTED_NOTE);
        }
        let mut meta = Map::new();
        meta.insert("additions".to_string(), Value::from(additions));
        meta.insert("removals".to_string(), Value::from(removals));
        if !old_content.is_empty() {
            meta.insert("old_content".to_string(), Value::String(old_content));
        }
        if !write_content.is_empty() {
            meta.insert("new_content".to_string(), Value::String(write_content));
        }
        Ok((message, meta))
    }

    async fn execute_grep(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_grep_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.pattern.is_empty() {
            return error_result(call, "pattern is required");
        }
        let search_pattern = if params.literal {
            escape_regex_pattern(&params.pattern)
        } else {
            params.pattern.clone()
        };
        let limit = if params.limit <= 0 {
            DEFAULT_SEARCH_LIMIT as usize
        } else {
            params.limit as usize
        };
        let search_path = match &params.path {
            Some(raw) if !raw.is_empty() => self.resolve_path(ctx, raw),
            _ => self.base_dir(ctx),
        };
        let outcome = search_files(
            &search_pattern,
            &search_path,
            &params.include,
            limit,
            params.case_sensitive,
        )
        .await;
        let (matches, truncated) = match outcome {
            Ok(outcome) => outcome,
            Err(err) => return error_result(call, &format!("error searching files: {err}")),
        };
        let mut output = String::new();
        if matches.is_empty() {
            output.push_str("No files found");
        } else {
            output.push_str(&format!("Found {} matches\n", matches.len()));
            let mut current_file = String::new();
            for m in &matches {
                if current_file != m.path {
                    if !current_file.is_empty() {
                        output.push('\n');
                    }
                    current_file = m.path.clone();
                    output.push_str(&format!("{m_path}:\n", m_path = m.path));
                }
                if m.line_num > 0 {
                    let line_text = truncate_grep_line(&m.text);
                    if m.char_num > 0 {
                        output.push_str(&format!(
                            "  Line {}, Char {}: {}\n",
                            m.line_num, m.char_num, line_text
                        ));
                    } else {
                        output.push_str(&format!("  Line {}: {}\n", m.line_num, line_text));
                    }
                } else {
                    output.push_str(&format!("  {}\n", m.path));
                }
            }
            if truncated {
                output.push_str(
                    "\n(Results are truncated. Consider using a more specific path or pattern.)",
                );
            }
        }
        let mut meta = Map::new();
        meta.insert("number_of_matches".to_string(), Value::from(matches.len()));
        meta.insert("truncated".to_string(), Value::Bool(truncated));
        text_result(call, output, metadata_string(meta))
    }

    async fn execute_glob(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_glob_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.pattern.is_empty() {
            return error_result(call, "pattern is required");
        }
        let limit = if params.limit <= 0 {
            DEFAULT_SEARCH_LIMIT as usize
        } else {
            params.limit as usize
        };
        let search_path = match &params.path {
            Some(raw) if !raw.is_empty() => self.resolve_path(ctx, raw),
            _ => self.base_dir(ctx),
        };
        // Off-async walk with Go's 30s glob deadline (`glob.go:81`)
        // plus a visited cap inside; the outer timeout is a grace
        // belt so a stuck blocking walk cannot pin the executor.
        let pattern = params.pattern.clone();
        let hidden = params.hidden;
        let task = tokio::task::spawn_blocking(move || {
            glob_files_bounded(
                &pattern,
                &search_path,
                limit,
                hidden,
                GLOB_TIMEOUT,
                MAX_WALK_VISITED,
            )
        });
        let (files, truncated) =
            match tokio::time::timeout(GLOB_TIMEOUT + Duration::from_secs(1), task).await {
                Ok(Ok(Ok(outcome))) => outcome,
                Ok(Ok(Err(err))) => {
                    return error_result(call, &format!("error finding files: {err}"));
                }
                Ok(Err(err)) => {
                    return error_result(call, &format!("error finding files: {err}"));
                }
                Err(_) => {
                    return error_result(call, "error finding files: context deadline exceeded");
                }
            };
        let mut output = if files.is_empty() {
            "No files found".to_string()
        } else {
            let mut out = files.join("\n");
            if truncated {
                out.push_str(
                    "\n\n(Results are truncated. Consider using a more specific path or pattern.)",
                );
            }
            out
        };
        if output.is_empty() {
            output.push_str("No files found");
        }
        let mut meta = Map::new();
        meta.insert("number_of_files".to_string(), Value::from(files.len()));
        meta.insert("truncated".to_string(), Value::Bool(truncated));
        text_result(call, output, metadata_string(meta))
    }

    /// Runs one `search` call through the DuckDuckGo Lite client
    /// (`crate::search`, ported from Go's `search.go` library — Go
    /// has no registered wrapper, so there is no Go metadata shape
    /// and the result metadata stays empty). Failures are error
    /// results, never run errors: client errors (including the
    /// rate-limit text) pass through verbatim, and a run-token
    /// cancellation — during the client's throttle delay or the
    /// request itself — maps to the interrupted-result text like
    /// Go's cancelled tools.
    async fn execute_search(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let params = match parse_search_params(&call.input) {
            Ok(params) => params,
            Err(err) => return error_result(call, &err),
        };
        if params.query.trim().is_empty() {
            return error_result(call, "query is required");
        }
        let transport = crate::transport::Transport::shared();
        let outcome = crate::search::search_duckduckgo(
            &transport.client,
            &self.search_base_url,
            &params.query,
            params.max_results,
            &ctx.run_token,
        )
        .await;
        match outcome {
            Ok(results) => {
                text_result(call, crate::search::format_results(&results), String::new())
            }
            Err(_) if ctx.run_token.is_cancelled() => {
                error_result(call, INTERRUPTED_TOOL_CALL_RESULT)
            }
            Err(err) => error_result(call, &err),
        }
    }

    // --- MCP tool executors (Task 2) ---------------------------------------
    //
    // Ports Go `mcp-tools.go` `Tool.Run` (minus its permission
    // request, which the supervisor gate owns here) and
    // `RunTool`'s `capResult` spill, plus the
    // `list_mcp_resources.go` / `read_mcp_resource.go` resource
    // tools verbatim (param names, error texts, rendering).

    /// Runs one namespaced MCP call through the manager. Input
    /// syntax errors carry Go `RunTool`'s parse prefix; manager
    /// errors are text errors (Go `NewTextErrorResponse`); a run
    /// cancellation maps to the interrupted-result text like the
    /// other executors.
    async fn execute_mcp_tool(
        &self,
        ctx: &ToolCtx,
        call: &ToolCall,
        server: &str,
        tool: &str,
    ) -> proto::ToolResult {
        // Channel-scope refusal (Go `mcp-tools.go` `Tool.Run`:
        // `state.Channel && ch != "" && ch != mcpName`): a turn
        // originating on one channel may not invoke another
        // active-channel server's tools, even when the permission
        // gate auto-granted (yolo) — this is the execution-layer
        // backstop behind the defs/catalog filters, covering
        // direct calls, codemode bridge calls, and subagent
        // children (origin inherited via `ToolCtx`). The target
        // server is never invoked on refusal.
        if !ctx.channel_origin.is_empty()
            && ctx.channel_origin != server
            && self.mcp.is_channel_active(server)
        {
            return error_result(
                call,
                "This channel tool is only available for messages from its originating channel.",
            );
        }
        let args: Value = match serde_json::from_str(&call.input) {
            Ok(value) => value,
            Err(err) => {
                return error_result(call, &format!("error parsing parameters: {err}"));
            }
        };
        match self
            .mcp
            .call_tool(server, tool, &args, &ctx.run_token)
            .await
        {
            Ok(result) => mcp_result_to_proto(call, result, &self.spill_dir()),
            Err(crate::mcp::McpError::Cancelled) if ctx.run_token.is_cancelled() => {
                error_result(call, INTERRUPTED_TOOL_CALL_RESULT)
            }
            Err(err) => error_result(call, &err.to_string()),
        }
    }

    /// `list_mcp_resources` (Go `NewListMCPResourcesTool`): sorted
    /// `- title (uri): description [mime: …] [size: …]` lines, or
    /// `No resources found`.
    async fn execute_list_mcp_resources(
        &self,
        ctx: &ToolCtx,
        call: &ToolCall,
    ) -> proto::ToolResult {
        let obj = match parse_file_object(LIST_MCP_RESOURCES_TOOL_NAME, &call.input) {
            Ok(obj) => obj,
            Err(err) => return error_result(call, &err),
        };
        let mcp_name = match file_string(LIST_MCP_RESOURCES_TOOL_NAME, &obj, "mcp_name") {
            Ok(value) => value.unwrap_or_default().trim().to_string(),
            Err(err) => return error_result(call, &err),
        };
        if mcp_name.is_empty() {
            return error_result(call, "mcp_name parameter is required");
        }
        if ctx.session_id.is_empty() {
            return error_result(call, "session ID is required for listing MCP resources");
        }
        match self.mcp.list_resources(&mcp_name, &ctx.run_token).await {
            Ok(resources) => {
                if resources.is_empty() {
                    return text_result(call, "No resources found".to_string(), String::new());
                }
                let mut lines: Vec<String> = resources.iter().filter_map(resource_line).collect();
                lines.sort();
                text_result(call, lines.join("\n"), String::new())
            }
            Err(crate::mcp::McpError::Cancelled) if ctx.run_token.is_cancelled() => {
                error_result(call, INTERRUPTED_TOOL_CALL_RESULT)
            }
            Err(err) => error_result(call, &err.to_string()),
        }
    }

    /// `read_mcp_resource` (Go `NewReadMCPResourceTool`): text
    /// contents (blob contents decoded to text) joined with
    /// newlines; empty yields an empty text result.
    async fn execute_read_mcp_resource(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let obj = match parse_file_object(READ_MCP_RESOURCE_TOOL_NAME, &call.input) {
            Ok(obj) => obj,
            Err(err) => return error_result(call, &err),
        };
        let mcp_name = match file_string(READ_MCP_RESOURCE_TOOL_NAME, &obj, "mcp_name") {
            Ok(value) => value.unwrap_or_default().trim().to_string(),
            Err(err) => return error_result(call, &err),
        };
        if mcp_name.is_empty() {
            return error_result(call, "mcp_name parameter is required");
        }
        let uri = match file_string(READ_MCP_RESOURCE_TOOL_NAME, &obj, "uri") {
            Ok(value) => value.unwrap_or_default().trim().to_string(),
            Err(err) => return error_result(call, &err),
        };
        if uri.is_empty() {
            return error_result(call, "uri parameter is required");
        }
        if ctx.session_id.is_empty() {
            return error_result(call, "session ID is required for reading MCP resources");
        }
        match self
            .mcp
            .read_resource(&mcp_name, &uri, &ctx.run_token)
            .await
        {
            Ok(contents) => {
                let mut parts: Vec<String> = Vec::new();
                for content in &contents {
                    if content.is_null() {
                        continue;
                    }
                    let text = content
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if !text.is_empty() {
                        parts.push(text.to_string());
                        continue;
                    }
                    if let Some(blob) = content.get("blob").and_then(Value::as_str)
                        && !blob.is_empty()
                    {
                        let bytes = crate::mcp::ensure_raw_bytes(blob);
                        parts.push(String::from_utf8_lossy(&bytes).into_owned());
                    }
                }
                text_result(call, parts.join("\n"), String::new())
            }
            Err(crate::mcp::McpError::Cancelled) if ctx.run_token.is_cancelled() => {
                error_result(call, INTERRUPTED_TOOL_CALL_RESULT)
            }
            Err(err) => error_result(call, &err.to_string()),
        }
    }

    /// Filetracker freshness verdict for write/edit (Go
    /// `LastReadTime` checks): never read, or modified (truncated
    /// to seconds) after the last read.
    fn freshness_error(
        &self,
        ctx: &ToolCtx,
        file_path: &Path,
        modified: SystemTime,
    ) -> Option<FreshnessError> {
        match self.last_read(&ctx.session_id, file_path) {
            None => Some(FreshnessError::NotRead),
            Some(last_read) => {
                let modified = truncate_to_second(modified);
                (modified > last_read).then_some(FreshnessError::Modified(modified, last_read))
            }
        }
    }
}

/// Existing-file content for a permission check (bounded to
/// `GATE_MAX_CONTENT_BYTES`): larger files yield `TooLarge` so the
/// check's params carry neither old nor new content, while the
/// prompt path/description stay correct. Non-regular files (dirs,
/// FIFOs, …) are `Missing` — never opened here.
enum GateExisting {
    Missing,
    TooLarge,
    Content(String),
}

fn gate_existing_content(resolved: &Path) -> GateExisting {
    use std::io::Read as _;
    if !resolved.is_file() {
        return GateExisting::Missing;
    }
    let Ok(meta) = std::fs::metadata(resolved) else {
        return GateExisting::Missing;
    };
    if meta.len() > GATE_MAX_CONTENT_BYTES {
        return GateExisting::TooLarge;
    }
    let Ok(file) = std::fs::File::open(resolved) else {
        return GateExisting::Missing;
    };
    let mut bytes = Vec::new();
    if file
        .take(GATE_MAX_CONTENT_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
    {
        return GateExisting::Missing;
    }
    if bytes.len() as u64 > GATE_MAX_CONTENT_BYTES {
        return GateExisting::TooLarge;
    }
    GateExisting::Content(String::from_utf8_lossy(&bytes).into_owned())
}

impl ToolRegistry {
    // --- Question + skill tool executors ------------------------------------

    /// Asks the user a batch of questions and renders the answers
    /// (Go `NewQuestionTool` over `question.Service.Ask`): count and
    /// option checks run here with Go's tool-layer texts, the
    /// service-level validation runs in the broker, a user cancel
    /// is the `User cancelled this question` error result, and a
    /// run-token cancel is the context error, as in Go.
    async fn execute_question(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let items = match parse_question_params(&call.input) {
            Ok(items) => items,
            Err(err) => return error_result(call, &err),
        };
        if items.is_empty() {
            return error_result(call, "at least one question is required");
        }
        if items.len() > MAX_QUESTIONS {
            return error_result(
                call,
                &format!(
                    "exceeds maximum of {MAX_QUESTIONS} questions per batch (got {}). Split into multiple batches and tell the user there will be follow-up questions",
                    items.len()
                ),
            );
        }
        let mut questions = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            match question_item_to_proto(item) {
                Ok(mut question) => {
                    // Go's Ask assigns ids into the shared slice, so
                    // the result metadata carries them; assign here
                    // (the broker keeps caller-set ids).
                    question.id = crate::workspace::new_uuid();
                    questions.push(question);
                }
                Err(err) => {
                    return error_result(call, &format!("question {}: {err}", index + 1));
                }
            }
        }
        let request = proto::QuestionRequest {
            id: String::new(),
            session_id: ctx.session_id.clone(),
            tool_call_id: call.id.clone(),
            questions: questions.clone(),
            confirm_title: String::new(),
            confirm_description: String::new(),
        };
        match self.question_broker.ask(request, &ctx.run_token).await {
            Ok(answers) => format_question_answers(call, &questions, &answers),
            Err(QuestionAskError::Cancelled) => error_result(call, "User cancelled this question"),
            Err(QuestionAskError::TokenCancelled) => error_result(call, "context canceled"),
            Err(QuestionAskError::Message(message)) => error_result(call, &message),
        }
    }

    /// Loads a discovered skill's instructions into the
    /// conversation (Go `NewSkillTool`): the id resolves against the
    /// workspace's active skill states first by path (Go's catalog
    /// id), then by name (with Go's optional `crush:` prefix). The
    /// instructions are read from the skill file at dispatch time —
    /// Go pre-parses them at discovery, but the supervisor's
    /// snapshot carries only discovery states.
    fn execute_skill(&self, ctx: &ToolCtx, call: &ToolCall) -> proto::ToolResult {
        let obj = match parse_file_object(SKILL_TOOL_NAME, &call.input) {
            Ok(obj) => obj,
            Err(err) => return error_result(call, &err),
        };
        let raw_id = match file_string(SKILL_TOOL_NAME, &obj, "id") {
            Ok(value) => value.unwrap_or_default(),
            Err(err) => return error_result(call, &err),
        };
        let id = raw_id.trim();
        if id.is_empty() {
            return error_result(call, "id is required");
        }
        let active = self.active_skills();
        let stripped = id.strip_prefix("crush:").unwrap_or(id);
        let found = active.iter().find(|state| state.path == id).or_else(|| {
            active
                .iter()
                .find(|state| state.name == id || state.name == stripped)
        });
        let Some(state) = found else {
            return error_result(
                call,
                &format!(
                    "skill {} not found. Available skills: {}",
                    go_quote(id),
                    available_skill_names(&active)
                ),
            );
        };
        let (content, directory) = if state.path.starts_with(BUILTIN_SKILL_PREFIX) {
            let path = state.path.trim_end_matches('/');
            let file = if path.ends_with("/SKILL.md") {
                path.to_string()
            } else {
                format!("{path}/SKILL.md")
            };
            let Some(content) = builtin_skill(&file) else {
                return error_result(
                    call,
                    &format!(
                        "builtin skill {} is not available in the Rust supervisor",
                        go_quote(&state.name)
                    ),
                );
            };
            let dir = file.rsplit_once('/').map_or(path, |(dir, _)| dir);
            (content.to_string(), dir.to_string())
        } else {
            let resolved = self.resolve_path(ctx, &state.path);
            let (file, dir) = if resolved.is_dir() {
                (resolved.join("SKILL.md"), resolved.clone())
            } else {
                let parent = resolved.parent().map(Path::to_path_buf).unwrap_or_default();
                (resolved.clone(), parent)
            };
            match std::fs::read_to_string(&file) {
                Ok(content) => (content, dir.display().to_string()),
                Err(err) => {
                    return error_result(call, &format!("read skill {}: {err}", go_quote(id)));
                }
            }
        };
        let instructions = match skill_instructions(&content) {
            Ok(instructions) => instructions,
            Err(err) => return error_result(call, &err),
        };
        let text = format!(
            "<skill_content name={}>\n# Skill: {}\n\n{}\n\nBase directory for this skill: {}\nRelative paths in this skill (e.g., scripts/, reference/) are relative to this base directory.\n</skill_content>",
            go_quote(&state.name),
            state.name,
            instructions.trim(),
            directory
        );
        let mut map = Map::new();
        map.insert("name".to_string(), Value::String(state.name.clone()));
        map.insert("directory".to_string(), Value::String(directory));
        text_result(call, text, metadata_string(map))
    }

    /// The workspace's discovery states as synced on the wire view.
    fn workspace_skill_states(&self) -> Vec<proto::SkillState> {
        self.registry
            .get(&self.workspace_id)
            .map(|ws| ws.skills)
            .unwrap_or_default()
    }

    /// Skills the tool may load: discovery states that parsed
    /// cleanly (`state == 0`, Go `StateNormal`), minus names in
    /// `options.disabled_skills`, deduplicated by name with the
    /// last occurrence winning (Go `Filter` + `Deduplicate` over
    /// the active set). Error states never became skills in Go, so
    /// they are neither loadable nor listed as available.
    fn active_skills(&self) -> Vec<proto::SkillState> {
        let disabled = self.disabled_skill_names();
        let mut by_name: HashMap<String, proto::SkillState> = HashMap::new();
        for state in self.workspace_skill_states() {
            if state.state != 0 || state.name.is_empty() || disabled.contains(&state.name) {
                continue;
            }
            by_name.insert(state.name.clone(), state);
        }
        by_name.into_values().collect()
    }

    /// `options.disabled_skills` from the config snapshot.
    fn disabled_skill_names(&self) -> HashSet<String> {
        let snapshot = self.workspace_snapshot();
        snapshot
            .get("options")
            .and_then(|options| options.get("disabled_skills"))
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Permission metadata for one dynamic MCP call (Go
    /// `mcp-tools.go`: action `execute`, description
    /// `execute <name> with the following parameters:`, params
    /// the raw input, path the working directory). `safe` is
    /// false (prompts in normal mode) except for the Docker
    /// whitelist.
    fn mcp_permission_req(&self, ctx: &ToolCtx, call: &ToolCall, safe: bool) -> PermissionCheckReq {
        PermissionCheckReq {
            session_id: ctx.session_id.clone(),
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            description: format!("execute {} with the following parameters:", call.name),
            action: "execute".to_string(),
            params: serde_json::from_str(&call.input).unwrap_or(Value::Null),
            path: self.base_dir(ctx).display().to_string(),
            danger: String::new(),
            grant_key: String::new(),
            safe,
            dangerous: false,
            hook_approved: false,
        }
    }

    /// Permission classification for the file tools, mirroring
    /// each Go tool's `permissions.Request` calls:
    ///
    /// | tool  | prompts when                                   |
    /// |-------|----------------------------------------------|
    /// | read  | path is outside the workspace root only        |
    /// | write | always (any path)                              |
    /// | edit  | always (create/delete/replace arms alike)      |
    /// | grep  | never (safe)                                 |
    /// | glob  | never (safe)                                 |
    ///
    /// The gate remains fail-closed: a `safe=false` req prompts,
    /// and unparseable inputs still classify (lenient reads)
    /// rather than bypassing.
    fn file_permission_check(&self, ctx: &ToolCtx, call: &ToolCall) -> Option<PermissionCheckReq> {
        let input: Value = serde_json::from_str(&call.input).unwrap_or(Value::Null);
        let get_str = |key: &str| {
            input
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let get_bool =
            |key: &str, default: bool| input.get(key).and_then(Value::as_bool).unwrap_or(default);
        let get_int = |key: &str| input.get(key).and_then(Value::as_i64).unwrap_or(0);
        let make_req = |action: &str,
                        description: String,
                        params: Value,
                        path: String,
                        safe: bool|
         -> PermissionCheckReq {
            PermissionCheckReq {
                session_id: ctx.session_id.clone(),
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                description,
                action: action.to_string(),
                params,
                path,
                danger: String::new(),
                grant_key: String::new(),
                safe,
                dangerous: false,
                hook_approved: false,
            }
        };
        match call.name.as_str() {
            READ_TOOL_NAME => {
                let raw = get_str("path");
                let builtin = raw.starts_with(BUILTIN_SKILL_PREFIX);
                let resolved = self.resolve_path(ctx, &raw);
                let outside = !builtin
                    && is_outside_root(&self.workspace_root_abs(ctx), &absolutize(&resolved));
                let params = serde_json::json!({
                    "path": raw,
                    "offset": get_int("offset"),
                    "limit": get_int("limit"),
                });
                Some(make_req(
                    "read",
                    format!(
                        "Read file outside working directory: {}",
                        resolved.display()
                    ),
                    params,
                    if builtin {
                        raw.clone()
                    } else {
                        resolved.display().to_string()
                    },
                    !outside,
                ))
            }
            WRITE_TOOL_NAME => {
                let resolved = self.resolve_path(ctx, &get_str("path"));
                let (old_content, new_content) = match gate_existing_content(&resolved) {
                    GateExisting::Content(content) => (content, get_str("content")),
                    GateExisting::TooLarge => (String::new(), String::new()),
                    GateExisting::Missing => (String::new(), get_str("content")),
                };
                let params = content_params(&resolved, &old_content, &new_content);
                let prompt_path = path_or_prefix(&resolved, &self.base_dir(ctx));
                Some(make_req(
                    "write",
                    format!("Create file {}", resolved.display()),
                    params,
                    prompt_path.display().to_string(),
                    false,
                ))
            }
            EDIT_TOOL_NAME => {
                let resolved = self.resolve_path(ctx, &get_str("path"));
                let old_string = get_str("oldString");
                let new_string = get_str("newString");
                let (description, old_content, new_content) = if old_string.is_empty() {
                    (
                        format!("Create file {}", resolved.display()),
                        String::new(),
                        new_string.clone(),
                    )
                } else {
                    let description = if new_string.is_empty() {
                        format!("Delete content from file {}", resolved.display())
                    } else {
                        format!("Replace content in file {}", resolved.display())
                    };
                    match gate_existing_content(&resolved) {
                        GateExisting::Content(raw) => {
                            let (unix, is_crlf) = to_unix_line_endings(&raw);
                            // Cheap exact-substring gate only: no full
                            // find-and-replace (normalized fallback +
                            // diagnostics stay in the executor, which
                            // rechecks authoritatively before writing).
                            let replace_all = get_bool("replaceAll", false);
                            let count = unix.match_indices(&old_string).count();
                            let prospective = if count > 0 && (replace_all || count == 1) {
                                let replaced = if replace_all {
                                    unix.replace(&old_string, &new_string)
                                } else {
                                    unix.replacen(&old_string, &new_string, 1)
                                };
                                if is_crlf {
                                    to_windows_line_endings(&replaced)
                                } else {
                                    replaced
                                }
                            } else {
                                new_string.clone()
                            };
                            (description, unix, prospective)
                        }
                        GateExisting::TooLarge => (description, String::new(), String::new()),
                        GateExisting::Missing => (description, String::new(), new_string.clone()),
                    }
                };
                let params = content_params(&resolved, &old_content, &new_content);
                let prompt_path = path_or_prefix(&resolved, &self.base_dir(ctx));
                Some(make_req(
                    "write",
                    description,
                    params,
                    prompt_path.display().to_string(),
                    false,
                ))
            }
            GREP_TOOL_NAME => {
                let raw_path = get_str("path");
                let search_path = if raw_path.is_empty() {
                    self.base_dir(ctx)
                } else {
                    self.resolve_path(ctx, &raw_path)
                };
                let params = serde_json::json!({
                    "pattern": get_str("pattern"),
                    "path": raw_path,
                    "include": get_str("include"),
                    "literal": get_bool("literal", false),
                    "caseSensitive": get_bool("caseSensitive", true),
                    "limit": get_int("limit"),
                });
                Some(make_req(
                    "search",
                    format!("Search file contents: {}", get_str("pattern")),
                    params,
                    search_path.display().to_string(),
                    true,
                ))
            }
            GLOB_TOOL_NAME => {
                let raw_path = get_str("path");
                let search_path = if raw_path.is_empty() {
                    self.base_dir(ctx)
                } else {
                    self.resolve_path(ctx, &raw_path)
                };
                let params = serde_json::json!({
                    "pattern": get_str("pattern"),
                    "path": raw_path,
                    "hidden": get_bool("hidden", false),
                    "limit": get_int("limit"),
                });
                Some(make_req(
                    "find",
                    format!("Find files: {}", get_str("pattern")),
                    params,
                    search_path.display().to_string(),
                    true,
                ))
            }
            _ => None,
        }
    }
}

// --- Question answer rendering (Go formatAnswers/answerText) ------------------

/// Renders the answered batch as Go's tool response: the
/// OpenCode-shaped text plus structured metadata (Go
/// `QuestionResponseMetadata`, whose answers use the internal
/// `question_id` key, not the wire `request_id`).
fn format_question_answers(
    call: &ToolCall,
    questions: &[proto::QuestionItem],
    answers: &[proto::QuestionResponse],
) -> proto::ToolResult {
    let parts: Vec<String> = questions
        .iter()
        .enumerate()
        .map(|(index, question)| {
            format!(
                "{}={}",
                go_quote(&question.question),
                go_quote(&answer_text(answers, index))
            )
        })
        .collect();
    let content = format!(
        "User has answered your questions: {}. You can now continue with the user's answers in mind.",
        parts.join(", ")
    );
    let mut map = Map::new();
    map.insert(
        "questions".to_string(),
        serde_json::to_value(questions).unwrap_or(Value::Null),
    );
    map.insert(
        "answers".to_string(),
        Value::Array(answers.iter().map(internal_answer_value).collect()),
    );
    text_result(call, content, metadata_string(map))
}

/// One answer as comma-joined values: yes/no, selected ids, then
/// free text; `Unanswered` when absent or empty (Go `answerText`).
fn answer_text(answers: &[proto::QuestionResponse], index: usize) -> String {
    let Some(answer) = answers.get(index) else {
        return "Unanswered".to_string();
    };
    let mut values: Vec<&str> = Vec::new();
    if let Some(yes) = answer.yes {
        values.push(if yes { "Yes" } else { "No" });
    }
    values.extend(answer.selected_ids.iter().map(String::as_str));
    if !answer.fill_in_text.is_empty() {
        values.push(&answer.fill_in_text);
    }
    if values.is_empty() {
        "Unanswered".to_string()
    } else {
        values.join(", ")
    }
}

/// The internal `question.Answer` JSON for one wire response:
/// `question_id` key, empty fields omitted (Go `omitempty`).
fn internal_answer_value(answer: &proto::QuestionResponse) -> Value {
    let mut map = Map::new();
    map.insert(
        "question_id".to_string(),
        Value::String(answer.question_id.clone()),
    );
    if !answer.selected_ids.is_empty() {
        map.insert(
            "selected_ids".to_string(),
            serde_json::json!(answer.selected_ids),
        );
    }
    if !answer.fill_in_text.is_empty() {
        map.insert(
            "fill_in_text".to_string(),
            Value::String(answer.fill_in_text.clone()),
        );
    }
    if let Some(yes) = answer.yes {
        map.insert("yes".to_string(), Value::Bool(yes));
    }
    if let Some(notes) = &answer.notes
        && !notes.is_empty()
    {
        map.insert("notes".to_string(), serde_json::json!(notes));
    }
    Value::Object(map)
}

// --- Skill content parsing (Go splitFrontmatter body) -------------------------

/// Only exact embedded paths are exposed (Go `fs.ValidPath` also rejects
/// traversal); a URI never becomes a relative workspace filesystem path.
fn builtin_skill(path: &str) -> Option<&'static str> {
    // One source of truth for the embedded documents: discovery
    // (`crate::skills`) enumerates the same table, so a skill id the
    // catalog lists is always readable here too.
    crate::skills::builtin_skill_content(path)
}

/// Metadata fields for Go's builtin `ReadResourceSkill` response. Current
/// builtin frontmatters use plain scalar fields; quoted scalars are accepted
/// too, without interpreting user-supplied YAML as a path.
fn builtin_skill_field(content: &str, key: &str) -> Option<String> {
    let mut lines = content.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }
    for line in lines {
        if line.trim() == "---" {
            break;
        }
        let Some((field, value)) = line.split_once(':') else {
            continue;
        };
        if field.trim() != key {
            continue;
        }
        let value = value.trim();
        let value = if (value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\''))
        {
            &value[1..value.len() - 1]
        } else {
            value
        };
        return Some(value.to_string());
    }
    None
}

/// Go `readBuiltinFile`: embedded skill reads never prompt, preserve the
/// virtual path, and carry skill metadata. Offsets count raw newline splits,
/// including the final empty line when the file ends with a newline.
fn read_builtin_skill(call: &ToolCall, params: &ReadParams) -> proto::ToolResult {
    let Some(full_content) = builtin_skill(&params.path) else {
        return error_result(call, &format!("Builtin file not found: {}", params.path));
    };
    let limit = if params.limit <= 0 {
        1_000_000
    } else {
        params.limit
    } as usize;
    let lines: Vec<String> = full_content.split('\n').map(str::to_string).collect();
    let offset = params.offset.max(0) as usize;
    let offset = offset.min(lines.len());
    let remaining = &lines[offset..];
    let has_more = remaining.len() > limit;
    let selected = &remaining[..remaining.len().min(limit)];
    let content = selected.join("\n");
    let mut output = String::from("<file>\n");
    output.push_str(&add_line_numbers(selected, offset as i64 + 1));
    if has_more {
        output.push_str(&format!(
            "\n\n(File has more lines. Use 'offset' parameter to read beyond line {})",
            offset + selected.len()
        ));
    }
    output.push_str("\n</file>\n");
    let mut meta = Map::new();
    meta.insert("path".to_string(), Value::String(params.path.clone()));
    meta.insert("content".to_string(), Value::String(content));
    if let (Some(name), Some(description)) = (
        builtin_skill_field(full_content, "name"),
        builtin_skill_field(full_content, "description"),
    ) {
        meta.insert(
            "resource_type".to_string(),
            Value::String("skill".to_string()),
        );
        meta.insert("resource_name".to_string(), Value::String(name));
        meta.insert(
            "resource_description".to_string(),
            Value::String(description),
        );
    }
    text_result(call, output, metadata_string(meta))
}

/// The sorted names of the active skills, or `none` (Go
/// `availableSkillNames`).
fn available_skill_names(active: &[proto::SkillState]) -> String {
    if active.is_empty() {
        return "none".to_string();
    }
    let mut names: Vec<&str> = active.iter().map(|state| state.name.as_str()).collect();
    names.sort();
    names.join(", ")
}

/// Extracts the instruction body from SKILL.md content (Go
/// `splitFrontmatter` + trim): YAML frontmatter between `---`
/// fences is required, matching the discovery parse errors.
fn skill_instructions(content: &str) -> Result<String, String> {
    let content = content.strip_prefix('\u{FEFF}').unwrap_or(content);
    let normalized = content.replace("\r\n", "\n").replace('\r', "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let Some(start) = lines.iter().position(|line| !line.trim().is_empty()) else {
        return Err("no YAML frontmatter found".to_string());
    };
    if lines[start].trim() != "---" {
        return Err("no YAML frontmatter found".to_string());
    }
    let Some(end) = (start + 1..lines.len()).find(|&index| lines[index].trim() == "---") else {
        return Err("unclosed frontmatter".to_string());
    };
    Ok(lines[end + 1..].join("\n").trim().to_string())
}

/// Filetracker freshness verdict (Go `filetracker.LastReadTime`).
enum FreshnessError {
    NotRead,
    Modified(SystemTime, SystemTime),
}

// --- Read helpers (port of Go readTextFile/addLineNumbers) ----------------------

enum ReadTextError {
    TooLarge { size: usize, max: usize },
    InvalidUtf8,
    Io(std::io::Error),
}

/// Go `readTextFile`: skip `offset` lines, collect up to `limit`
/// (each `\n`/`\r`-trimmed, truncated past `MaxLineLength`),
/// enforce the content-size cap, and peek for one more line to
/// report `has_more`. Lines come back as strings; any line whose
/// (post-truncation) bytes are not valid UTF-8 fails the read the
/// way Go's `utf8.ValidString` check does.
fn read_text_lines(
    file_path: &Path,
    offset: i64,
    limit: i64,
) -> Result<(Vec<String>, bool), ReadTextError> {
    let file = std::fs::File::open(file_path).map_err(ReadTextError::Io)?;
    let mut reader = BufReader::new(file);
    let mut skipped: i64 = 0;
    let mut buf: Vec<u8> = Vec::new();
    while skipped < offset {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(ReadTextError::Io)?;
        if n == 0 {
            return Ok((Vec::new(), false));
        }
        skipped += 1;
    }
    let limit_usize = usize::try_from(limit).unwrap_or(0);
    let mut lines: Vec<String> = Vec::new();
    let mut invalid_utf8 = false;
    let mut content_size: usize = 0;
    // Whether the last line consumed was newline-terminated, which decides
    // whether end of file contributes one more (empty) line below.
    let mut last_terminated = false;
    loop {
        if lines.len() >= limit_usize {
            break;
        }
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(ReadTextError::Io)?;
        if n == 0 {
            // Go `readTextFile`: it appends whatever `ReadString` returned,
            // including the empty string it gets after a final newline. A
            // file ending in `\n` therefore ends with one empty line, which
            // is why the rendered output carries a numbered trailing blank
            // line and the metadata content keeps its trailing newline.
            if last_terminated {
                lines.push(String::new());
            }
            break;
        }
        let at_eof = !buf.ends_with(b"\n");
        let mut raw: &[u8] = &buf;
        if raw.ends_with(b"\n") {
            raw = &raw[..raw.len() - 1];
        }
        if raw.ends_with(b"\r") {
            raw = &raw[..raw.len() - 1];
        }
        let line_text: String = if raw.len() > MAX_LINE_LENGTH {
            // Truncate at a UTF-8 boundary (Go: valid-UTF8 prefix
            // of the first MaxLineLength bytes) and mark it.
            let mut end = MAX_LINE_LENGTH;
            while end > 0 && std::str::from_utf8(&raw[..end]).is_err() {
                end -= 1;
            }
            let mut text = String::from_utf8_lossy(&raw[..end]).into_owned();
            text.push_str("...");
            text
        } else {
            match std::str::from_utf8(raw) {
                Ok(s) => s.to_string(),
                Err(_) => {
                    invalid_utf8 = true;
                    String::from_utf8_lossy(raw).into_owned()
                }
            }
        };
        let mut projected = content_size + line_text.len();
        if !lines.is_empty() {
            projected += 1;
        }
        if projected > MAX_VIEW_SIZE {
            return Err(ReadTextError::TooLarge {
                size: projected,
                max: MAX_VIEW_SIZE,
            });
        }
        content_size = projected;
        lines.push(line_text);
        last_terminated = !at_eof;
        if at_eof {
            break;
        }
    }
    let mut has_more = false;
    if lines.len() == limit_usize && limit_usize > 0 {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .map_err(ReadTextError::Io)?;
        has_more = n > 0;
    }
    if invalid_utf8 {
        return Err(ReadTextError::InvalidUtf8);
    }
    Ok((lines, has_more))
}

/// Go `addLineNumbers`: `%6d|line` per line (wider numbers simply
/// overflow the padding), trailing `\r` trimmed.
fn add_line_numbers(lines: &[String], start_line: i64) -> String {
    lines
        .iter()
        .enumerate()
        .map(|(i, line)| {
            let line = line.strip_suffix('\r').unwrap_or(line);
            format!("{:>6}|{}", start_line + i as i64, line)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Go missing-file error: up to three similarly named neighbours
/// in the same directory (case-insensitive containment either way).
fn read_missing_message(file_path: &Path) -> String {
    let dir = file_path.parent().unwrap_or(Path::new(""));
    let base = file_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let base_lower = base.to_lowercase();
    let mut suggestions: Vec<String> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        let mut names: Vec<String> = entries
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        for name in names {
            let lower = name.to_lowercase();
            if lower.contains(&base_lower) || base_lower.contains(&lower) {
                suggestions.push(dir.join(&name).display().to_string());
                if suggestions.len() >= 3 {
                    break;
                }
            }
        }
    }
    if suggestions.is_empty() {
        format!("File not found: {}", file_path.display())
    } else {
        format!(
            "File not found: {}\n\nDid you mean one of these?\n{}",
            file_path.display(),
            suggestions.join("\n")
        )
    }
}

/// Go `getImageMimeType` by extension.
fn image_mime_for_path(path: &Path) -> Option<&'static str> {
    match path
        .extension()
        .map(|e| e.to_string_lossy().to_lowercase())
        .as_deref()
    {
        Some("jpg" | "jpeg") => Some("image/jpeg"),
        Some("png") => Some("image/png"),
        Some("gif") => Some("image/gif"),
        Some("webp") => Some("image/webp"),
        _ => None,
    }
}

/// Go `writeFileWithParents`: create missing parents (0755),
/// then write the file (0644 on create). Error strings carry
/// Go's inner wrappers; callers prefix `Failed to write file: `.
fn write_file_with_parents(path: &Path, data: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create parent directories: {e}"))?;
    }
    write_file_0644(path, data).map_err(|e| format!("failed to write file: {e}"))
}

fn write_file_0644(path: &Path, data: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o644)
            .open(path)?;
        file.write_all(data)
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, data)
    }
}

/// Go `diff.GenerateDiff` filename argument:
/// `strings.TrimPrefix(filePath, workingDir)` trimmed of a
/// leading `/`.
fn diff_name(file_path: &Path, working_dir: &Path) -> String {
    let rendered = file_path.display().to_string();
    let root = working_dir.display().to_string();
    let trimmed = rendered.strip_prefix(&root).unwrap_or(&rendered);
    trimmed.trim_start_matches('/').to_string()
}

/// Go `fsext.ToUnixLineEndings`.
fn to_unix_line_endings(content: &str) -> (String, bool) {
    if content.contains("\r\n") {
        (content.replace("\r\n", "\n"), true)
    } else {
        (content.to_string(), false)
    }
}

/// Go `fsext.ToWindowsLineEndings`.
fn to_windows_line_endings(content: &str) -> String {
    if content.contains("\r\n") {
        content.to_string()
    } else {
        content.replace('\n', "\r\n")
    }
}

// --- Diff (bounded port of Go diff.GenerateDiff) -------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiffOp {
    Context,
    Remove,
    Add,
}

/// Lines for diffing: a trailing newline terminates the last line
/// rather than producing an extra empty one.
fn diff_lines(content: &str) -> Vec<&str> {
    if content.is_empty() {
        return Vec::new();
    }
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.ends_with('\n') {
        lines.pop();
    }
    lines
}

/// Computes a unified diff (3 lines of context) plus the
/// additions/removals counts Go's `GenerateDiff` reports. Uses an
/// LCS alignment when the table is modest (≤ ~4M cells); larger
/// inputs fall back to a multiset alignment (counts stay exact for
/// the multiset difference). The filename loses a leading `/`,
/// matching Go.
fn generate_diff(old: &str, new: &str, file_name: &str) -> (String, i64, i64) {
    let file_name = file_name.trim_start_matches('/');
    let old_lines = diff_lines(old);
    let new_lines = diff_lines(new);
    let cells = (old_lines.len() + 1).saturating_mul(new_lines.len() + 1);
    let ops: Vec<(DiffOp, &str)> = if cells <= 4_000_000 {
        lcs_alignment(&old_lines, &new_lines)
    } else {
        multiset_alignment(&old_lines, &new_lines)
    };
    let additions = ops.iter().filter(|(op, _)| *op == DiffOp::Add).count() as i64;
    let removals = ops.iter().filter(|(op, _)| *op == DiffOp::Remove).count() as i64;
    if additions == 0 && removals == 0 {
        return (String::new(), 0, 0);
    }
    // Unified hunks with 3 context lines around each change run.
    let mut out = String::new();
    out.push_str(&format!("--- a/{file_name}\n+++ b/{file_name}\n"));
    // Line numbers of each op in old/new coordinates.
    let mut coords: Vec<(usize, usize)> = Vec::with_capacity(ops.len());
    let (mut old_no, mut new_no) = (0usize, 0usize);
    for (op, _) in &ops {
        coords.push((old_no, new_no));
        match op {
            DiffOp::Context => {
                old_no += 1;
                new_no += 1;
            }
            DiffOp::Remove => old_no += 1,
            DiffOp::Add => new_no += 1,
        }
    }
    let change_idx: Vec<usize> = ops
        .iter()
        .enumerate()
        .filter(|(_, (op, _))| *op != DiffOp::Context)
        .map(|(i, _)| i)
        .collect();
    let mut hunks: Vec<(usize, usize)> = Vec::new();
    for &idx in &change_idx {
        let start = idx.saturating_sub(3);
        let end = (idx + 3).min(ops.len() - 1);
        if let Some(last) = hunks.last_mut()
            && start <= last.1 + 1
        {
            last.1 = last.1.max(end);
        } else {
            hunks.push((start, end));
        }
    }
    for (start, end) in hunks {
        let (old_start, new_start) = coords[start];
        let old_count = ops[start..=end]
            .iter()
            .filter(|(op, _)| *op != DiffOp::Add)
            .count();
        let new_count = ops[start..=end]
            .iter()
            .filter(|(op, _)| *op != DiffOp::Remove)
            .count();
        out.push_str(&format!(
            "@@ -{},{} +{},{} @@\n",
            old_start + 1,
            old_count,
            new_start + 1,
            new_count
        ));
        for (op, line) in &ops[start..=end] {
            let prefix = match op {
                DiffOp::Context => ' ',
                DiffOp::Remove => '-',
                DiffOp::Add => '+',
            };
            out.push(prefix);
            out.push_str(line);
            out.push('\n');
        }
    }
    (out, additions, removals)
}

fn lcs_alignment<'a>(old: &[&'a str], new: &[&'a str]) -> Vec<(DiffOp, &'a str)> {
    let (n, m) = (old.len(), new.len());
    let mut table = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            table[i][j] = if old[i] == new[j] {
                table[i + 1][j + 1] + 1
            } else {
                table[i + 1][j].max(table[i][j + 1])
            };
        }
    }
    let mut ops = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < n && j < m {
        if old[i] == new[j] {
            ops.push((DiffOp::Context, old[i]));
            i += 1;
            j += 1;
        } else if table[i + 1][j] >= table[i][j + 1] {
            ops.push((DiffOp::Remove, old[i]));
            i += 1;
        } else {
            ops.push((DiffOp::Add, new[j]));
            j += 1;
        }
    }
    while i < n {
        ops.push((DiffOp::Remove, old[i]));
        i += 1;
    }
    while j < m {
        ops.push((DiffOp::Add, new[j]));
        j += 1;
    }
    ops
}

fn multiset_alignment<'a>(old: &[&'a str], new: &[&'a str]) -> Vec<(DiffOp, &'a str)> {
    let mut ops = Vec::new();
    // Common lines (multiset intersection) become context in old
    // order is not well-defined without an alignment; the fallback
    // emits removals then additions for the symmetric difference.
    let mut new_counts: HashMap<&str, usize> = HashMap::new();
    for &line in new {
        *new_counts.entry(line).or_default() += 1;
    }
    let mut old_counts: HashMap<&str, usize> = HashMap::new();
    for &line in old {
        *old_counts.entry(line).or_default() += 1;
    }
    for &line in old {
        let count = new_counts.get_mut(line).and_then(|c| {
            if *c > 0 {
                *c -= 1;
                Some(())
            } else {
                None
            }
        });
        if count.is_none() {
            ops.push((DiffOp::Remove, line));
        }
    }
    let mut remaining: Vec<(&str, usize)> = Vec::new();
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for &line in new {
        let used = seen.entry(line).or_default();
        let total_old = old_counts.get(line).copied().unwrap_or(0);
        if *used >= total_old {
            remaining.push((line, 1));
        }
        *used += 1;
    }
    for (line, _) in remaining {
        ops.push((DiffOp::Add, line));
    }
    ops
}

// --- Edit find-and-replace + whitespace fallback --------------------------------
//
// Bounded port of Go `edit.go` `findAndReplace` and all of
// `edit_whitespace.go` (normalized matching, indentation
// adaptation, mismatch diagnosis). Returns the new content and
// whether the whitespace-normalized fallback produced it.

const WHITESPACE_CORRECTED_NOTE: &str = "Note: old_string did not match exactly. The edit was applied to whitespace-equivalent text in the file and new_string was re-indented to match the file's style. Verify the result.";

fn find_and_replace(
    content: &str,
    old: &str,
    new: &str,
    replace_all: bool,
) -> Result<(String, bool), String> {
    if replace_all {
        if content.contains(old) {
            return Ok((content.replace(old, new), false));
        }
    } else {
        match content.find(old) {
            None => {}
            Some(index) => {
                if content.rfind(old) != Some(index) {
                    return Err("old_string appears multiple times in the file. Please provide more context to ensure a unique match, or set replace_all to true".to_string());
                }
                let mut out = String::with_capacity(content.len() + new.len());
                out.push_str(&content[..index]);
                out.push_str(new);
                out.push_str(&content[index + old.len()..]);
                return Ok((out, false));
            }
        }
    }
    if let Some(result) = normalized_replace(content, old, new, replace_all) {
        return Ok((result, true));
    }
    Err(not_found_error(content, old))
}

fn not_found_error(content: &str, old: &str) -> String {
    let mut msg =
        "old_string not found in file. Make sure it matches exactly, including whitespace and line breaks".to_string();
    if let Some(hint) = diagnose_mismatch(content, old) {
        msg.push_str("\n\n");
        msg.push_str(&hint);
    }
    msg
}

/// Collapse every whitespace run to a single space (Go
/// `normalizeWS` over `strings.Fields`).
fn normalize_ws(line: &str) -> String {
    line.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn join_normalized(lines: &[&str]) -> String {
    lines
        .iter()
        .map(|l| normalize_ws(l))
        .collect::<Vec<_>>()
        .join("\n")
}

struct NormMatch {
    start_line: usize,
    end_line: usize,
}

/// Smallest char boundary in `s` at or after `idx` (clamped to
/// `s.len()`): advancing a search cursor by one byte can land
/// inside a multibyte char, and slicing there panics.
fn next_char_boundary(s: &str, idx: usize) -> usize {
    let mut idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Go `findNormalizedMatches`: whole-line ranges whose
/// whitespace-collapsed text equals the collapsed search text.
fn find_normalized_matches(content: &str, old: &str) -> Vec<NormMatch> {
    let content_lines: Vec<&str> = content.split('\n').collect();
    let old_lines: Vec<&str> = old.split('\n').collect();
    let norm_old = join_normalized(&old_lines);
    if norm_old.trim().is_empty() {
        return Vec::new();
    }
    let norm_content_lines: Vec<String> = content_lines.iter().map(|l| normalize_ws(l)).collect();
    let norm_content = norm_content_lines.join("\n");
    let mut matches = Vec::new();
    let mut search_from = 0usize;
    while search_from <= norm_content.len() {
        let Some(rel) = norm_content[search_from..].find(&norm_old) else {
            break;
        };
        let abs_idx = search_from + rel;
        let end = abs_idx + norm_old.len();
        let bytes = norm_content.as_bytes();
        let at_line_start = abs_idx == 0 || bytes[abs_idx - 1] == b'\n';
        let at_line_end = end == norm_content.len() || bytes[end] == b'\n';
        if !at_line_start || !at_line_end {
            search_from = next_char_boundary(&norm_content, abs_idx + 1);
            continue;
        }
        let start_line = line_at_offset(&norm_content_lines, abs_idx);
        let end_line = start_line + old_lines.len() - 1;
        if end_line >= content_lines.len() {
            break;
        }
        matches.push(NormMatch {
            start_line,
            end_line,
        });
        search_from = next_char_boundary(&norm_content, end + 1);
    }
    matches
}

fn line_at_offset(lines: &[String], offset: usize) -> usize {
    let mut pos = 0usize;
    for (i, line) in lines.iter().enumerate() {
        if pos + line.len() >= offset {
            return i;
        }
        pos += line.len() + 1;
    }
    lines.len().saturating_sub(1)
}

/// Go `normalizedReplace`: unique (or all, with replaceAll)
/// normalized match, with `new` re-indented to the file's style.
fn normalized_replace(content: &str, old: &str, new: &str, replace_all: bool) -> Option<String> {
    let matches = find_normalized_matches(content, old);
    if matches.is_empty() {
        return None;
    }
    if !replace_all && matches.len() > 1 {
        return None;
    }
    let content_lines: Vec<&str> = content.split('\n').collect();
    let file_unit = detect_indent_unit(&content_lines);
    let mut result: Vec<String> = content_lines.iter().map(|s| s.to_string()).collect();
    for m in matches.iter().rev() {
        let actual = content_lines[m.start_line..=m.end_line].join("\n");
        let adapted = adapt_indentation(&actual, old, new, &file_unit);
        let adapted_lines: Vec<String> = adapted.split('\n').map(str::to_string).collect();
        let mut next: Vec<String> = Vec::with_capacity(
            result.len() - (m.end_line - m.start_line + 1) + adapted_lines.len(),
        );
        next.extend_from_slice(&result[..m.start_line]);
        next.extend(adapted_lines);
        next.extend_from_slice(&result[m.end_line + 1..]);
        result = next;
    }
    Some(result.join("\n"))
}

/// Go `adaptIndentation`.
fn adapt_indentation(actual: &str, old: &str, new: &str, file_unit: &str) -> String {
    if file_unit.is_empty() {
        return new.to_string();
    }
    let actual_lines: Vec<&str> = actual.split('\n').collect();
    let old_lines: Vec<&str> = old.split('\n').collect();
    let new_lines: Vec<&str> = new.split('\n').collect();
    let mut source_unit = detect_indent_unit(&old_lines);
    if source_unit.is_empty() {
        source_unit = detect_indent_unit(&new_lines);
    }
    if source_unit.is_empty() {
        source_unit = file_unit.to_string();
    }
    let base_depth = first_indent_depth(&actual_lines, file_unit);
    let old_base_depth = first_indent_depth(&old_lines, &source_unit);
    let depth_offset = base_depth - old_base_depth;
    if source_unit == file_unit && depth_offset == 0 {
        return new.to_string();
    }
    new_lines
        .iter()
        .map(|line| {
            let trimmed = line.trim_start_matches([' ', '\t']);
            if trimmed.is_empty() {
                return (*line).to_string();
            }
            let leading = &line[..line.len() - trimmed.len()];
            let depth = (measure_depth(leading, &source_unit) + depth_offset).max(0);
            format!("{}{}", file_unit.repeat(depth as usize), trimmed)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn first_indent_depth(lines: &[&str], unit: &str) -> i64 {
    for line in lines {
        let trimmed = line.trim_start_matches([' ', '\t']);
        if trimmed.is_empty() {
            continue;
        }
        let leading = &line[..line.len() - trimmed.len()];
        return measure_depth(leading, unit);
    }
    0
}

/// Go `detectIndentUnit`: tab wins; otherwise the smallest
/// leading-space run; empty when undeterminable.
fn detect_indent_unit(lines: &[&str]) -> String {
    let mut min_spaces: usize = 0;
    let mut has_tabs = false;
    for line in lines {
        let trimmed = line.trim_start_matches([' ', '\t']);
        if trimmed.is_empty() {
            continue;
        }
        let leading = &line[..line.len() - trimmed.len()];
        if leading.contains('\t') {
            has_tabs = true;
            break;
        }
        if !leading.is_empty() && (min_spaces == 0 || leading.len() < min_spaces) {
            min_spaces = leading.len();
        }
    }
    if has_tabs {
        return "\t".to_string();
    }
    if min_spaces > 0 {
        return " ".repeat(min_spaces);
    }
    String::new()
}

fn measure_depth(leading: &str, unit: &str) -> i64 {
    if unit.is_empty() {
        return 0;
    }
    if unit == "\t" {
        return leading.matches('\t').count() as i64;
    }
    (leading.matches(' ').count() / unit.len()) as i64
}

/// Go `visualizeWS`: tabs become `→`, leading spaces become `·`.
fn visualize_ws(line: &str) -> String {
    let replaced = line.replace('\t', "→");
    let leading = replaced.len() - replaced.trim_start_matches(' ').len();
    if leading > 0 {
        format!("{}{}", "·".repeat(leading), &replaced[leading..])
    } else {
        replaced
    }
}

fn format_whitespace_hint(content_lines: &[&str], start: usize, end: usize) -> String {
    let mut out = String::from(
        "A whitespace-normalized match was found, so the text exists but with different whitespace (tabs vs spaces, or different indentation).\n",
    );
    out.push_str(&format!(
        "Actual file content (lines {}-{}):\n",
        start + 1,
        end + 1
    ));
    let capped_end = end.min(content_lines.len().saturating_sub(1));
    if start <= capped_end {
        for (offset, line) in content_lines[start..=capped_end].iter().enumerate() {
            out.push_str(&format!(
                "{:>6}|{}\n",
                start + offset + 1,
                visualize_ws(line)
            ));
        }
    }
    out.push_str("Use the exact whitespace shown above (→ = tab, · = space).");
    out
}

/// Go `diagnoseMismatch`: whitespace hint first, then the
/// closest trimmed-line window when at least half its lines match.
fn diagnose_mismatch(content: &str, old: &str) -> Option<String> {
    let content_lines: Vec<&str> = content.split('\n').collect();
    let old_lines: Vec<&str> = old.split('\n').collect();
    if old_lines.is_empty() {
        return None;
    }
    let matches = find_normalized_matches(content, old);
    if let Some(first) = matches.first() {
        return Some(format_whitespace_hint(
            &content_lines,
            first.start_line,
            first.end_line,
        ));
    }
    diagnose_best_line_match(&content_lines, &old_lines)
}

fn diagnose_best_line_match(content_lines: &[&str], old_lines: &[&str]) -> Option<String> {
    let mut trimmed_old: Vec<String> = old_lines.iter().map(|l| l.trim().to_string()).collect();
    while trimmed_old.first().is_some_and(|l| l.is_empty()) {
        trimmed_old.remove(0);
    }
    while trimmed_old.last().is_some_and(|l| l.is_empty()) {
        trimmed_old.pop();
    }
    if trimmed_old.is_empty() || content_lines.len() < trimmed_old.len() {
        return None;
    }
    let window = trimmed_old.len();
    let mut best_score = 0usize;
    let mut best_start: Option<usize> = None;
    for start in 0..=(content_lines.len() - window) {
        let score = (0..window)
            .filter(|j| content_lines[start + j].trim() == trimmed_old[*j])
            .count();
        if score > best_score {
            best_score = score;
            best_start = Some(start);
        }
    }
    let best_start = best_start?;
    if best_score < window.div_ceil(2) {
        return None;
    }
    let end_line = best_start + window - 1;
    let ctx_start = best_start.saturating_sub(1);
    let ctx_end = (end_line + 1).min(content_lines.len() - 1);
    let mut out = format!(
        "No exact match found. Closest match at lines {}-{} ({}/{} lines match after trimming whitespace):\n",
        best_start + 1,
        end_line + 1,
        best_score,
        window
    );
    for (offset, line) in content_lines[ctx_start..=ctx_end].iter().enumerate() {
        out.push_str(&format!(
            "{:>6}|{}\n",
            ctx_start + offset + 1,
            visualize_ws(line)
        ));
    }
    out.push_str("Use the exact text shown above (→ = tab, · = space).");
    Some(out)
}

// --- Grep: rg subprocess with walk+regex fallback ------------------------------

#[derive(Debug, Clone)]
struct GrepMatch {
    path: String,
    modtime: SystemTime,
    line_num: i64,
    char_num: i64,
    text: String,
}

/// Go `escapeRegexPattern` (literal mode pre-escapes the pattern
/// for both backends; `rg` never sees `-F`).
fn escape_regex_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for c in pattern.chars() {
        if matches!(
            c,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '^' | '$' | '|'
        ) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Go `globToRegex` for the fallback include filter: `.`→`\.`,
/// `*`→`.*`, `?`→`.`, then `{a,b}`→`(a|b)`.
fn glob_to_regex(glob_pattern: &str) -> String {
    let mut out = glob_pattern
        .replace('.', "\\.")
        .replace('*', ".*")
        .replace('?', ".");
    while let Some(open) = out.find('{') {
        let Some(close_rel) = out[open..].find('}') else {
            break;
        };
        let close = open + close_rel;
        let inner = out[open + 1..close].replace(',', "|");
        out = format!("{}({}){}", &out[..open], inner, &out[close + 1..]);
    }
    out
}

/// Width-caps a grep line at Go's 500 columns with a `...` tail
/// (`ansi.Truncate` over display width).
fn truncate_grep_line(text: &str) -> String {
    if display_width(text) <= MAX_GREP_CONTENT_WIDTH {
        return text.to_string();
    }
    let budget = MAX_GREP_CONTENT_WIDTH - 3;
    let mut width = 0usize;
    let mut end = text.len();
    for (idx, c) in text.char_indices() {
        let w = char_width(c);
        if width + w > budget {
            end = idx;
            break;
        }
        width += w;
    }
    format!("{}...", &text[..end])
}

/// Go `searchFiles`: rg first, regex fallback on error, then a
/// stable newest-first sort and limit truncation.
async fn search_files(
    pattern: &str,
    root: &Path,
    include: &str,
    limit: usize,
    case_sensitive: bool,
) -> Result<(Vec<GrepMatch>, bool), String> {
    search_files_bounded(
        pattern,
        root,
        include,
        limit,
        case_sensitive,
        GREP_TIMEOUT,
        MAX_WALK_VISITED,
        MAX_RG_OUTPUT_BYTES,
    )
    .await
}

/// `search_files` with explicit bounds (timeout seam for tests):
/// one shared deadline (Go `grep.go:162`, default 5s) covers the
/// `rg` subprocess and the regex-fallback walk, so a slow tree
/// cannot outlive it on either path. A fallback walk stopped by
/// budget returns its partial matches flagged truncated.
#[allow(clippy::too_many_arguments)]
async fn search_files_bounded(
    pattern: &str,
    root: &Path,
    include: &str,
    limit: usize,
    case_sensitive: bool,
    timeout: Duration,
    max_visited: usize,
    max_rg_output: usize,
) -> Result<(Vec<GrepMatch>, bool), String> {
    let deadline = Instant::now() + timeout;
    let (mut matches, fallback_exceeded) = match search_with_rg_bounded(
        pattern,
        root,
        include,
        case_sensitive,
        deadline,
        max_rg_output,
    )
    .await
    {
        Ok(matches) => (matches, false),
        Err(_) => {
            let pattern = pattern.to_string();
            let root = root.to_path_buf();
            let include = include.to_string();
            let task = tokio::task::spawn_blocking(move || {
                search_files_with_regex_bounded(
                    &pattern,
                    &root,
                    &include,
                    case_sensitive,
                    WalkBudget::until(deadline, max_visited),
                )
            });
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining + Duration::from_secs(1), task).await {
                Ok(Ok(Ok(outcome))) => outcome,
                Ok(Ok(Err(err))) => return Err(err),
                Ok(Err(err)) => return Err(err.to_string()),
                // Grace elapsed with the blocking walk detached:
                // report no matches, truncated, rather than hang.
                Err(_) => (Vec::new(), true),
            }
        }
    };
    matches.sort_by_key(|m| std::cmp::Reverse(m.modtime));
    let truncated = matches.len() > limit || fallback_exceeded;
    matches.truncate(limit);
    Ok((matches, truncated))
}

/// Go `searchWithRipgrep` + `getRgSearchCmd`: `rg --json -H -n -0`
/// with `-i`, `--glob include`, search path, and `--ignore-file`
/// for root `.gitignore`/`.crushignore` when present. Exit 1 is an
/// empty result; every other failure falls back.
#[allow(dead_code)]
async fn search_with_rg(
    pattern: &str,
    path: &Path,
    include: &str,
    case_sensitive: bool,
) -> Result<Vec<GrepMatch>, String> {
    search_with_rg_bounded(
        pattern,
        path,
        include,
        case_sensitive,
        Instant::now() + GREP_TIMEOUT,
        MAX_RG_OUTPUT_BYTES,
    )
    .await
}

/// `search_with_rg` under an absolute deadline and a cap on
/// buffered stdout (Go's `cmd.Output()` is bounded only by its ctx
/// timeout; here memory is capped too). Timeout or cap overflow
/// kills the child and errors so the caller falls back.
async fn search_with_rg_bounded(
    pattern: &str,
    path: &Path,
    include: &str,
    case_sensitive: bool,
    deadline: Instant,
    max_output: usize,
) -> Result<Vec<GrepMatch>, String> {
    use tokio::io::AsyncReadExt as _;
    let mut args: Vec<String> = vec![
        "--json".to_string(),
        "-H".to_string(),
        "-n".to_string(),
        "-0".to_string(),
    ];
    if !case_sensitive {
        args.push("-i".to_string());
    }
    args.push(pattern.to_string());
    if !include.is_empty() {
        args.push("--glob".to_string());
        args.push(include.to_string());
    }
    args.push(path.display().to_string());
    for ignore in [".gitignore", ".crushignore"] {
        let ignore_path = path.join(ignore);
        if ignore_path.is_file() {
            args.push("--ignore-file".to_string());
            args.push(ignore_path.display().to_string());
        }
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err("ripgrep timed out: context deadline exceeded".to_string());
    }
    let mut child = tokio::process::Command::new("rg")
        .args(&args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|_| "ripgrep not found in $PATH".to_string())?;
    let Some(mut stdout) = child.stdout.take() else {
        let _ = child.kill().await;
        return Err("ripgrep output unavailable".to_string());
    };
    let mut output: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let read_outcome = tokio::time::timeout(remaining, async {
        loop {
            match stdout.read(&mut chunk).await {
                Ok(0) => break Ok::<(), String>(()),
                Ok(n) => {
                    if output.len() + n > max_output {
                        break Err(format!("ripgrep output exceeded {max_output} byte cap"));
                    }
                    output.extend_from_slice(&chunk[..n]);
                }
                Err(err) => break Err(format!("failed reading ripgrep output: {err}")),
            }
        }
    })
    .await;
    let status = match read_outcome {
        Ok(Ok(())) => {
            // stdout hit EOF; reap with a short grace (rg exits on
            // pipe close) so a wedged child cannot hang the caller.
            match tokio::time::timeout(Duration::from_secs(1), child.wait()).await {
                Ok(Ok(status)) => status,
                Ok(Err(err)) => return Err(format!("ripgrep exited {err}")),
                Err(_) => {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    return Err("ripgrep timed out: context deadline exceeded".to_string());
                }
            }
        }
        Ok(Err(err)) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(err);
        }
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err("ripgrep timed out: context deadline exceeded".to_string());
        }
    };
    if status.code() == Some(1) {
        return Ok(Vec::new());
    }
    if !status.success() {
        return Err(format!("ripgrep exited {status}"));
    }
    let text = String::from_utf8_lossy(&output);
    let mut matches = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("match") {
            continue;
        }
        let data = value.get("data").cloned().unwrap_or(Value::Null);
        let path_text = data
            .get("path")
            .and_then(|p| p.get("text"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let metadata = std::fs::metadata(&path_text);
        let Ok(metadata) = metadata else {
            continue;
        };
        let char_num = data
            .get("submatches")
            .and_then(Value::as_array)
            .and_then(|subs| subs.first())
            .and_then(|sub| sub.get("start"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            + 1;
        matches.push(GrepMatch {
            path: to_slash(Path::new(&path_text)),
            modtime: metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            line_num: data.get("line_number").and_then(Value::as_i64).unwrap_or(0),
            char_num,
            text: data
                .get("lines")
                .and_then(|l| l.get("text"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_string(),
        });
    }
    Ok(matches)
}

/// Go `searchFilesWithRegex`: walk + compiled regex, `.git` and
/// fast-ignore dirs pruned, dotfiles skipped, binary detection,
/// include filter, stop at 200 matches.
#[allow(dead_code)]
fn search_files_with_regex(
    pattern: &str,
    root: &Path,
    include: &str,
    case_sensitive: bool,
) -> Result<Vec<GrepMatch>, String> {
    Ok(search_files_with_regex_bounded(
        pattern,
        root,
        include,
        case_sensitive,
        WalkBudget::new(GREP_TIMEOUT, MAX_WALK_VISITED),
    )?
    .0)
}

/// `search_files_with_regex` under an explicit walk budget.
/// Returns the matches plus whether the budget (deadline or
/// visited cap, in the walk or mid-file) stopped the search.
/// Non-regular files are skipped before any open, so a FIFO in
/// the tree cannot hang the sniff or the read.
fn search_files_with_regex_bounded(
    pattern: &str,
    root: &Path,
    include: &str,
    case_sensitive: bool,
    mut budget: WalkBudget,
) -> Result<(Vec<GrepMatch>, bool), String> {
    let full_pattern = if case_sensitive {
        pattern.to_string()
    } else {
        format!("(?i){pattern}")
    };
    let regex =
        regex::Regex::new(&full_pattern).map_err(|e| format!("invalid regex pattern: {e}"))?;
    let include_regex = if include.is_empty() {
        None
    } else {
        Some(
            regex::Regex::new(&glob_to_regex(include))
                .map_err(|e| format!("invalid include pattern: {e}"))?,
        )
    };
    if std::fs::metadata(root).is_err() {
        return Ok((Vec::new(), false));
    }
    let deadline = budget.deadline;
    let mut file_deadline_hit = false;
    let mut matches: Vec<GrepMatch> = Vec::new();
    walk_entries(
        root,
        WalkMode::GrepFallback,
        &mut budget,
        &mut |full, _rel, is_dir, modified| {
            if is_dir {
                return true;
            }
            // Skip non-regular files before any open: opening a
            // FIFO for read blocks until a writer appears.
            if !std::fs::metadata(full)
                .map(|m| m.is_file())
                .unwrap_or(false)
            {
                return true;
            }
            if let Some(re) = &include_regex
                && !re.is_match(&full.display().to_string())
            {
                return true;
            }
            if !is_text_file(full) {
                return true;
            }
            let Ok(file) = std::fs::File::open(full) else {
                return true;
            };
            let mut reader = BufReader::new(file);
            let mut buf: Vec<u8> = Vec::new();
            let mut line_num: i64 = 0;
            loop {
                if line_num > 0 && line_num % 64 == 0 && Instant::now() >= deadline {
                    file_deadline_hit = true;
                    return false;
                }
                buf.clear();
                let Ok(n) = reader.read_until(b'\n', &mut buf) else {
                    break;
                };
                if n == 0 {
                    break;
                }
                line_num += 1;
                let mut raw: &[u8] = &buf;
                if raw.ends_with(b"\n") {
                    raw = &raw[..raw.len() - 1];
                }
                if raw.ends_with(b"\r") {
                    raw = &raw[..raw.len() - 1];
                }
                let line = String::from_utf8_lossy(raw).into_owned();
                if let Some(m) = regex.find(&line) {
                    matches.push(GrepMatch {
                        path: to_slash(full),
                        modtime: modified,
                        line_num,
                        char_num: m.start() as i64 + 1,
                        text: line,
                    });
                    if matches.len() >= FALLBACK_GREP_MATCH_CAP {
                        return false;
                    }
                }
            }
            true
        },
    );
    let exceeded = budget.exceeded.is_some() || file_deadline_hit;
    Ok((matches, exceeded))
}

/// Go `isTextFile`: content sniffing over the first 512 bytes.
/// Binary signatures (Go's `http.DetectContentType`) and control
/// bytes outside the text set end the search for that file.
fn is_text_file(path: &Path) -> bool {
    use std::io::Read;
    // Regular files only, checked before open: opening a FIFO
    // would block here. Symlinks to regular files still count.
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        _ => return false,
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut buffer = [0u8; 512];
    let n = match file.read(&mut buffer) {
        Ok(n) => n,
        Err(_) => return false,
    };
    let head = &buffer[..n];
    const BINARY_SIGNATURES: &[&[u8]] = &[
        b"\x89PNG\r\n\x1a\n",
        b"\xff\xd8\xff",
        b"GIF87a",
        b"GIF89a",
        b"%PDF-",
        b"PK\x03\x04",
        b"\x7fELF",
        b"\xfe\xed\xfa\xce",
        b"\xce\xfa\xed\xfe",
        b"\xfe\xed\xfa\xcf",
        b"\xcf\xfa\xed\xfe",
    ];
    for sig in BINARY_SIGNATURES {
        if head.starts_with(sig) {
            return false;
        }
    }
    head.iter()
        .all(|b| *b >= 0x20 || matches!(b, b'\n' | b'\r' | b'\t' | 0x0c) || *b >= 0x80)
}

// --- Glob matcher (doublestar-style, hand-rolled) -------------------------------

/// Splits off the literal directory prefix of a glob pattern
/// (Go `filepathext.SplitGlobPrefix`) so walks can start scoped.
fn split_glob_prefix(pattern: &str) -> (String, String) {
    let segments: Vec<&str> = pattern.split('/').collect();
    let mut literal: Vec<&str> = Vec::new();
    for (i, seg) in segments.iter().enumerate() {
        if seg.contains(['*', '?', '[', '{', '\\']) {
            return (literal.join("/"), segments[i..].join("/"));
        }
        literal.push(seg);
    }
    if literal.is_empty() {
        return (String::new(), pattern.to_string());
    }
    let parent = literal[..literal.len() - 1].join("/");
    (parent, literal[literal.len() - 1].to_string())
}

/// Expands `{a,b}` alternations (nested braces supported,
/// expansions capped) outside character classes.
fn expand_braces(pattern: &str) -> Vec<String> {
    const CAP: usize = 64;
    fn expand(pattern: &str, out: &mut Vec<String>) {
        if out.len() >= CAP {
            return;
        }
        let chars: Vec<char> = pattern.chars().collect();
        let mut in_class = false;
        let mut open: Option<usize> = None;
        let mut i = 0usize;
        while i < chars.len() {
            let c = chars[i];
            match c {
                '\\' => i += 1,
                '[' if !in_class => in_class = true,
                ']' if in_class => in_class = false,
                '{' if !in_class => {
                    open = Some(i);
                    break;
                }
                _ => {}
            }
            i += 1;
        }
        let Some(open) = open else {
            out.push(pattern.to_string());
            return;
        };
        // Find the matching close, splitting top-level commas.
        let mut depth = 0i32;
        let mut in_class = false;
        let mut alternatives: Vec<String> = Vec::new();
        let mut current = String::new();
        let mut close: Option<usize> = None;
        for (idx, &c) in chars.iter().enumerate().skip(open) {
            match c {
                '[' if !in_class => {
                    in_class = true;
                    if depth >= 1 {
                        current.push(c);
                    }
                }
                ']' if in_class => {
                    in_class = false;
                    if depth >= 1 {
                        current.push(c);
                    }
                }
                '{' if !in_class => {
                    depth += 1;
                    if depth > 1 {
                        current.push(c);
                    }
                }
                '}' if !in_class => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(idx);
                        break;
                    }
                    current.push(c);
                }
                ',' if !in_class && depth == 1 => {
                    alternatives.push(std::mem::take(&mut current));
                }
                _ => {
                    if depth >= 1 {
                        current.push(c);
                    }
                }
            }
        }
        let Some(close) = close else {
            out.push(pattern.to_string());
            return;
        };
        alternatives.push(current);
        let prefix: String = chars[..open].iter().collect();
        let suffix: String = chars[close + 1..].iter().collect();
        for alt in &alternatives {
            expand(&format!("{prefix}{alt}{suffix}"), out);
            if out.len() >= CAP {
                return;
            }
        }
    }
    let mut out = Vec::new();
    expand(pattern, &mut out);
    if out.is_empty() {
        out.push(pattern.to_string());
    }
    out
}

#[derive(Debug, Clone)]
enum SegTok {
    Star,
    Quest,
    Char(char),
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

/// Tokenizes one path segment (Go `path.Match` syntax: `*`, `?`,
/// `[...]` with `^`/`!` negation and ranges, `\` escapes).
/// `None` on a malformed class (Go `ErrBadPattern`).
fn tokenize_segment(pattern: &str) -> Option<Vec<SegTok>> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut toks: Vec<SegTok> = Vec::new();
    let mut i = 0usize;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                if !matches!(toks.last(), Some(SegTok::Star)) {
                    toks.push(SegTok::Star);
                }
                i += 1;
            }
            '?' => {
                toks.push(SegTok::Quest);
                i += 1;
            }
            '\\' => {
                if i + 1 < chars.len() {
                    toks.push(SegTok::Char(chars[i + 1]));
                    i += 2;
                } else {
                    // Trailing escape: Go `path.Match` ErrBadPattern.
                    return None;
                }
            }
            '[' => {
                let mut j = i + 1;
                let mut negated = false;
                if j < chars.len() && (chars[j] == '^' || chars[j] == '!') {
                    negated = true;
                    j += 1;
                }
                let mut ranges: Vec<(char, char)> = Vec::new();
                let mut first = true;
                let closed;
                loop {
                    if j >= chars.len() {
                        return None;
                    }
                    let c = chars[j];
                    if c == ']' && !first {
                        closed = true;
                        j += 1;
                        break;
                    }
                    first = false;
                    let lo = if c == '\\' && j + 1 < chars.len() {
                        j += 1;
                        chars[j]
                    } else {
                        c
                    };
                    j += 1;
                    if j < chars.len()
                        && chars[j] == '-'
                        && j + 1 < chars.len()
                        && chars[j + 1] != ']'
                    {
                        j += 1;
                        let hi = if chars[j] == '\\' && j + 1 < chars.len() {
                            j += 1;
                            chars[j]
                        } else {
                            chars[j]
                        };
                        j += 1;
                        if hi < lo {
                            return None;
                        }
                        ranges.push((lo, hi));
                    } else {
                        ranges.push((lo, lo));
                    }
                }
                let _ = closed;
                toks.push(SegTok::Class { negated, ranges });
                i = j;
            }
            c => {
                toks.push(SegTok::Char(c));
                i += 1;
            }
        }
    }
    Some(toks)
}

fn seg_tok_matches(tok: &SegTok, c: char) -> bool {
    match tok {
        SegTok::Quest => true,
        SegTok::Char(expected) => *expected == c,
        SegTok::Class { negated, ranges } => {
            let hit = ranges.iter().any(|(lo, hi)| *lo <= c && c <= *hi);
            hit != *negated
        }
        SegTok::Star => false,
    }
}

/// Matches one segment; `None` when the pattern is malformed.
fn segment_match(pattern: &str, text: &str) -> Option<bool> {
    let toks = tokenize_segment(pattern)?;
    let text_chars: Vec<char> = text.chars().collect();
    let (mut ti, mut si) = (0usize, 0usize);
    let (mut star_ti, mut star_si) = (usize::MAX, 0usize);
    while si < text_chars.len() {
        if ti < toks.len() && seg_tok_matches(&toks[ti], text_chars[si]) {
            ti += 1;
            si += 1;
        } else if ti < toks.len() && matches!(toks[ti], SegTok::Star) {
            star_ti = ti;
            star_si = si;
            ti += 1;
        } else if star_ti != usize::MAX {
            ti = star_ti + 1;
            star_si += 1;
            si = star_si;
        } else {
            return Some(false);
        }
    }
    while ti < toks.len() && matches!(toks[ti], SegTok::Star) {
        ti += 1;
    }
    Some(ti == toks.len())
}

/// Doublestar-style path match: `**` segments span zero or more
/// directories, every other segment matches exactly one.
fn glob_path_match(pattern: &str, rel: &str) -> bool {
    fn rec(pat: &[&str], path: &[&str], memo: &mut HashMap<(usize, usize), bool>) -> bool {
        if let Some(v) = memo.get(&(pat.len(), path.len())) {
            return *v;
        }
        let key = (pat.len(), path.len());
        let result = compute(pat, path, memo);
        memo.insert(key, result);
        result
    }
    fn compute(pat: &[&str], path: &[&str], memo: &mut HashMap<(usize, usize), bool>) -> bool {
        if pat.is_empty() {
            return path.is_empty();
        }
        if pat[0] == "**" {
            for skip in 0..=path.len() {
                if rec(&pat[1..], &path[skip..], memo) {
                    return true;
                }
            }
            return false;
        }
        if path.is_empty() {
            return false;
        }
        segment_match(pat[0], path[0]).unwrap_or(false) && rec(&pat[1..], &path[1..], memo)
    }
    let pat_segs: Vec<&str> = pattern.split('/').collect();
    let path_segs: Vec<&str> = rel.split('/').collect();
    let mut memo = HashMap::new();
    rec(&pat_segs, &path_segs, &mut memo)
}

// --- Ignore files (bounded port of fsext gitignore matching) --------------------

/// Directories the Go walker always prunes (`fastIgnoreDirs`).
const FAST_IGNORE_DIRS: &[&str] = &[
    ".git",
    ".svn",
    ".hg",
    ".bzr",
    ".vscode",
    ".idea",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".cache",
    ".tmp",
    ".Trash",
    ".Spotlight-V100",
    ".fseventsd",
    ".crush",
    "OrbStack",
    ".local",
    ".share",
];

/// Go `fsext.SkipHidden` common names, pruned by glob when
/// `hidden=false`.
const COMMON_IGNORED_DIRS: &[&str] = &[
    ".crush",
    "node_modules",
    "vendor",
    "dist",
    "build",
    "target",
    ".git",
    ".idea",
    ".vscode",
    "__pycache__",
    "bin",
    "obj",
    "out",
    "coverage",
    "logs",
    "generated",
    "bower_components",
    "jspm_packages",
];

#[derive(Debug, Clone)]
struct IgnorePattern {
    domain: Vec<String>,
    parts: Vec<String>,
    inclusion: bool,
    dir_only: bool,
    is_glob: bool,
}

fn parse_ignore_pattern(line: &str, domain: &[String]) -> IgnorePattern {
    let mut p = line;
    let mut inclusion = false;
    if let Some(rest) = p.strip_prefix('!') {
        inclusion = true;
        p = rest;
    }
    if !p.ends_with("\\ ") {
        p = p.trim_end_matches(' ');
    }
    let mut dir_only = false;
    if let Some(rest) = p.strip_suffix('/') {
        dir_only = true;
        p = rest;
    }
    let is_glob = p.contains('/');
    IgnorePattern {
        domain: domain.to_vec(),
        parts: p.split('/').map(str::to_string).collect(),
        inclusion,
        dir_only,
        is_glob,
    }
}

fn parse_ignore_content(content: &str, domain: &[String]) -> Vec<IgnorePattern> {
    let mut out = Vec::new();
    for line in content.split('\n') {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        out.push(parse_ignore_pattern(line, domain));
    }
    out
}

fn load_ignore_patterns(dir: &Path, domain: &[String]) -> Vec<IgnorePattern> {
    let mut out = Vec::new();
    for name in [".gitignore", ".crushignore"] {
        if let Ok(content) = std::fs::read_to_string(dir.join(name)) {
            out.extend(parse_ignore_content(&content, domain));
        }
    }
    out
}

/// 0 = no match, 1 = exclude, 2 = include (Go `matchResult`).
fn ignore_pattern_match(pat: &IgnorePattern, path: &[String], is_dir: bool) -> u8 {
    if path.len() <= pat.domain.len() {
        return 0;
    }
    if path[..pat.domain.len()] != pat.domain[..] {
        return 0;
    }
    let rest = &path[pat.domain.len()..];
    let matched = if pat.is_glob {
        ignore_glob_match(&pat.parts, rest, is_dir, pat.dir_only)
    } else {
        ignore_simple_match(&pat.parts, rest, is_dir, pat.dir_only)
    };
    if !matched {
        0
    } else if pat.inclusion {
        2
    } else {
        1
    }
}

fn ignore_simple_match(parts: &[String], path: &[String], is_dir: bool, dir_only: bool) -> bool {
    for (i, name) in path.iter().enumerate() {
        match segment_match(&parts[0], name) {
            None => return false,
            Some(false) => continue,
            Some(true) => {
                if dir_only && !is_dir && i == path.len() - 1 {
                    return false;
                }
                return true;
            }
        }
    }
    false
}

/// Port of Go `ignorePattern.globMatch` (`**` handling included).
fn ignore_glob_match(parts: &[String], path: &[String], is_dir: bool, dir_only: bool) -> bool {
    let mut matched = false;
    let mut can_traverse = false;
    let mut rest: &[String] = path;
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            can_traverse = false;
            continue;
        }
        if part == "**" {
            if i == parts.len() - 1 {
                break;
            }
            can_traverse = true;
            continue;
        }
        if part.contains("**") {
            return false;
        }
        if rest.is_empty() {
            return false;
        }
        if can_traverse {
            can_traverse = false;
            while !rest.is_empty() {
                let e = &rest[0];
                rest = &rest[1..];
                match segment_match(part, e) {
                    None => return false,
                    Some(true) => {
                        matched = true;
                        break;
                    }
                    Some(false) => {
                        if rest.is_empty() {
                            matched = false;
                        }
                    }
                }
            }
        } else {
            match segment_match(part, &rest[0]) {
                Some(true) => {}
                _ => return false,
            }
            matched = true;
            rest = &rest[1..];
        }
    }
    if matched && dir_only && !is_dir && rest.is_empty() {
        matched = false;
    }
    matched
}

fn is_ignored(patterns: &[IgnorePattern], path: &[String], is_dir: bool) -> bool {
    for pat in patterns.iter().rev() {
        let result = ignore_pattern_match(pat, path, is_dir);
        if result > 0 {
            return result == 1;
        }
    }
    false
}

// --- Shared tree walk -------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkMode {
    GrepFallback,
    Glob { include_hidden: bool },
}

/// Why a walk stopped early on budget grounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkExceeded {
    Deadline,
    VisitedCap,
}

/// Deadline + visited-entry budget for one tree walk (glob and the
/// grep regex fallback). `admit` runs per entry; once exceeded the
/// walk stops instead of enumerating an unbounded tree.
#[derive(Debug, Clone)]
struct WalkBudget {
    deadline: Instant,
    max_visited: usize,
    visited: usize,
    exceeded: Option<WalkExceeded>,
}

impl WalkBudget {
    fn new(timeout: Duration, max_visited: usize) -> Self {
        Self::until(Instant::now() + timeout, max_visited)
    }

    fn until(deadline: Instant, max_visited: usize) -> Self {
        WalkBudget {
            deadline,
            max_visited,
            visited: 0,
            exceeded: None,
        }
    }

    /// Counts one visited entry; false once the budget is blown
    /// (visited cap first, then the deadline instant).
    fn admit(&mut self) -> bool {
        if self.exceeded.is_some() {
            return false;
        }
        self.visited += 1;
        if self.visited > self.max_visited {
            self.exceeded = Some(WalkExceeded::VisitedCap);
            return false;
        }
        if Instant::now() >= self.deadline {
            self.exceeded = Some(WalkExceeded::Deadline);
            return false;
        }
        true
    }
}

/// Visits entries under `root` (files and directories; symlinked
/// directories are visited as leaves, never descended). The
/// visitor returns false to stop the walk. `rel` components are
/// relative to `root` (a file root reports its file name).
/// Pruning: fast-ignore dirs always; dot entries per mode;
/// `.gitignore`/`.crushignore` hierarchy (patterns from every
/// ancestor directory down from the root). Every entry is admitted
/// through `budget` first, so a huge tree stops at its cap/deadline.
fn walk_entries<F>(root: &Path, mode: WalkMode, budget: &mut WalkBudget, visit: &mut F)
where
    F: FnMut(&Path, &[String], bool, SystemTime) -> bool,
{
    let Ok(root_meta) = std::fs::symlink_metadata(root) else {
        return;
    };
    if !root_meta.is_dir() {
        if !budget.admit() {
            return;
        }
        let name = root
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let modified = root_meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let _ = visit(root, &[name], false, modified);
        return;
    }
    let mut patterns: Vec<IgnorePattern> = Vec::new();
    walk_dir(root, &[], &mut patterns, mode, budget, visit);
}

fn walk_dir<F>(
    dir: &Path,
    rel: &[String],
    patterns: &mut Vec<IgnorePattern>,
    mode: WalkMode,
    budget: &mut WalkBudget,
    visit: &mut F,
) -> bool
where
    F: FnMut(&Path, &[String], bool, SystemTime) -> bool,
{
    let checkpoint = patterns.len();
    patterns.extend(load_ignore_patterns(dir, rel));
    let Ok(read) = std::fs::read_dir(dir) else {
        patterns.truncate(checkpoint);
        return true;
    };
    let mut entries: Vec<(String, PathBuf)> = read
        .flatten()
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let mut cont = true;
    for (name, full) in &entries {
        if !cont {
            break;
        }
        if !budget.admit() {
            cont = false;
            break;
        }
        let mut child_rel: Vec<String> = rel.to_vec();
        child_rel.push(name.clone());
        let Ok(meta) = std::fs::symlink_metadata(full) else {
            continue;
        };
        let is_dir = meta.file_type().is_dir();
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        if FAST_IGNORE_DIRS.contains(&name.as_str()) && is_dir {
            continue;
        }
        match mode {
            WalkMode::GrepFallback => {
                if name.starts_with('.') {
                    continue;
                }
            }
            WalkMode::Glob {
                include_hidden: false,
            } => {
                let dot_component = child_rel.iter().any(|c| c.starts_with('.'));
                let common = child_rel
                    .iter()
                    .any(|c| COMMON_IGNORED_DIRS.contains(&c.as_str()));
                if dot_component || common {
                    continue;
                }
            }
            WalkMode::Glob {
                include_hidden: true,
            } => {}
        }
        if is_ignored(patterns, &child_rel, is_dir) {
            continue;
        }
        if !visit(full, &child_rel, is_dir, modified) {
            cont = false;
            break;
        }
        if is_dir {
            cont = walk_dir(full, &child_rel, patterns, mode, budget, visit);
        }
    }
    patterns.truncate(checkpoint);
    cont
}

// --- Glob ---------------------------------------------------------------------------

/// Go `globFiles` doublestar semantics over a scoped walk:
/// collect path matches (hidden rules per `include_hidden`),
/// newest-first, capped at the limit with truncation reported.
#[allow(dead_code)]
fn glob_files(
    pattern: &str,
    root: &Path,
    limit: usize,
    include_hidden: bool,
) -> Result<(Vec<String>, bool), String> {
    glob_files_bounded(
        pattern,
        root,
        limit,
        include_hidden,
        GLOB_TIMEOUT,
        MAX_WALK_VISITED,
    )
}

/// `glob_files` with an explicit walk budget (timeout seam for
/// tests). Absolute-looking patterns are scoped under `root` —
/// Go `filepath.Join(searchPath, prefix)` semantics with the
/// leading slashes stripped, never a walk from `/`. A malformed
/// pattern (bad character class, trailing backslash) fails loud
/// with Go's `ErrBadPattern` text instead of silently matching
/// nothing (documented divergence from Go, which surfaces it from
/// some backends only). Deadline expiry errors like Go's ctx walk;
/// the visited cap returns partial results marked truncated.
fn glob_files_bounded(
    pattern: &str,
    root: &Path,
    limit: usize,
    include_hidden: bool,
    timeout: Duration,
    max_visited: usize,
) -> Result<(Vec<String>, bool), String> {
    if let Err(e) = std::fs::symlink_metadata(root) {
        // Go doublestar fallback: "fastwalk error: lstat <path>: …".
        let reason = if e.kind() == std::io::ErrorKind::NotFound {
            "no such file or directory".to_string()
        } else {
            e.to_string()
        };
        return Err(format!(
            "fastwalk error: lstat {}: {reason}",
            root.display()
        ));
    }
    let trimmed = pattern.trim_start_matches('/');
    let (prefix, rest) = split_glob_prefix(trimmed);
    let walk_root = if prefix.is_empty() {
        root.to_path_buf()
    } else {
        normalize_lexical(&root.join(&prefix))
    };
    let patterns = expand_braces(&rest);
    for expanded in &patterns {
        for segment in expanded.split('/') {
            if tokenize_segment(segment).is_none() {
                return Err("syntax error in pattern".to_string());
            }
        }
    }
    let pool = (limit.saturating_mul(20)).max(1000);
    let mut found: Vec<(String, SystemTime)> = Vec::new();
    let mut stopped_early = false;
    let mut budget = WalkBudget::new(timeout, max_visited);
    walk_entries(
        &walk_root,
        WalkMode::Glob { include_hidden },
        &mut budget,
        &mut |full, rel, _is_dir, modified| {
            let rel_str = rel.join("/");
            if patterns.iter().any(|p| glob_path_match(p, &rel_str)) {
                found.push((to_slash(full), modified));
                if found.len() >= pool {
                    stopped_early = true;
                    return false;
                }
            }
            true
        },
    );
    if budget.exceeded == Some(WalkExceeded::Deadline) {
        return Err("context deadline exceeded".to_string());
    }
    let budget_capped = budget.exceeded == Some(WalkExceeded::VisitedCap);
    found.sort_by_key(|entry| std::cmp::Reverse(entry.1));
    let truncated = found.len() > limit || stopped_early || budget_capped;
    found.truncate(limit);
    Ok((found.into_iter().map(|(p, _)| p).collect(), truncated))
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
        let mut defs = vec![
            shell_tool_def_with_blocked(&resolve_blocked_commands(&self.workspace_snapshot())),
            read_tool_def(),
            write_tool_def(),
            edit_tool_def(),
            grep_tool_def(),
            glob_tool_def(),
            search_tool_def(),
            question_tool_def(),
            skill_tool_def(),
            crate::subagent::subagent_tool_def(),
            execute_tool_def(),
        ];
        // Dynamic MCP surface (Task 2): merged fresh per call from
        // the manager's Ready-session caches, so tools appear
        // after init and track list-changed refreshes. First
        // registration wins on any name collision.
        let mut seen: HashSet<String> = defs.iter().map(|def| def.name.clone()).collect();
        for def in self.mcp_tool_defs() {
            if seen.insert(def.name.clone()) {
                defs.push(def);
            }
        }
        defs
    }

    fn mcp_route(&self, name: &str) -> Option<(String, String)> {
        self.resolve_mcp_tool(name)
    }

    fn permission_check(&self, ctx: &ToolCtx, call: &ToolCall) -> Option<PermissionCheckReq> {
        match call.name.as_str() {
            READ_TOOL_NAME | WRITE_TOOL_NAME | EDIT_TOOL_NAME | GREP_TOOL_NAME | GLOB_TOOL_NAME => {
                return self.file_permission_check(ctx, call);
            }
            // The subagent tool itself never prompts (Go registers
            // no `permissions.Request` for delegation; the child's
            // own tools check individually inside its run). The
            // safe check keeps the fail-closed gate explicit.
            crate::subagent::SUBAGENT_TOOL_NAME => {
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description: "Run a subagent".to_string(),
                    action: "execute".to_string(),
                    params: serde_json::from_str(&call.input).unwrap_or(Value::Null),
                    path: String::new(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: true,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            // Go registers no permission prompt for either tool: the
            // question tool is itself the prompt, and the skill tool
            // only reads an already-discovered skill. The safe check
            // keeps the fail-closed gate explicit (never `None`).
            QUESTION_TOOL_NAME | SKILL_TOOL_NAME => {
                let (action, description) = if call.name == QUESTION_TOOL_NAME {
                    ("ask", "Ask user questions".to_string())
                } else {
                    ("load", "Load skill instructions".to_string())
                };
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description,
                    action: action.to_string(),
                    params: serde_json::from_str(&call.input).unwrap_or(Value::Null),
                    path: String::new(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: true,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            // Go registers no permission prompt for a search
            // wrapper (none exists on Go main; `search.go` is a
            // library). The tool is network read-only — it reads
            // no local state and mutates nothing — so it is safe
            // in normal mode, like the question/skill arms above.
            SEARCH_TOOL_NAME => {
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description: "Search the web".to_string(),
                    action: "search".to_string(),
                    params: serde_json::from_str(&call.input).unwrap_or(Value::Null),
                    path: String::new(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: true,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            // Go registers no permission prompt for `execute`
            // itself (the coordinator only wraps it with hooks;
            // catalog calls inside the program check individually).
            // The safe check keeps the fail-closed gate explicit,
            // mirroring the subagent arm above.
            EXECUTE_TOOL_NAME => {
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description: "Run a JavaScript program".to_string(),
                    action: "execute".to_string(),
                    params: serde_json::from_str(&call.input).unwrap_or(Value::Null),
                    path: String::new(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: true,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            SHELL_TOOL_NAME => {}
            LIST_MCP_RESOURCES_TOOL_NAME => {
                let mcp_name = mcp_input_string(&call.input, "mcp_name");
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description: format!("List MCP resources from {mcp_name}"),
                    action: "list".to_string(),
                    params: serde_json::json!({"mcp_name": mcp_name}),
                    path: self.resolve_path(ctx, &mcp_name).display().to_string(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: false,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            READ_MCP_RESOURCE_TOOL_NAME => {
                let mcp_name = mcp_input_string(&call.input, "mcp_name");
                let uri = mcp_input_string(&call.input, "uri");
                let path_key = if uri.is_empty() {
                    "mcp-resource".to_string()
                } else {
                    uri.clone()
                };
                return Some(PermissionCheckReq {
                    session_id: ctx.session_id.clone(),
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    description: format!("Read MCP resource from {mcp_name}"),
                    action: "read".to_string(),
                    params: serde_json::json!({"mcp_name": mcp_name, "uri": uri}),
                    path: self.resolve_path(ctx, &path_key).display().to_string(),
                    danger: String::new(),
                    grant_key: String::new(),
                    safe: false,
                    dangerous: false,
                    hook_approved: false,
                });
            }
            _ => {
                // Go `mcp-tools.go` Run: every MCP tool requests
                // permission (`execute` action, raw input params,
                // working-dir path) except the Docker whitelist,
                // which is safe by namespaced name alone.
                if MCP_DOCKER_WHITELIST.contains(&call.name.as_str()) {
                    return Some(self.mcp_permission_req(ctx, call, true));
                }
                if self.resolve_mcp_tool(&call.name).is_some() {
                    return Some(self.mcp_permission_req(ctx, call, false));
                }
                return None;
            }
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
                .resolve_workdir(ctx, workdir.as_deref())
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

/// Lexically cleans a path (Go `filepath.Clean`): `.` segments
/// drop out, `..` cancels the previous normal segment (kept at the
/// root of an absolute path and at the front of a relative one).
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::RootDir => out.push(Component::RootDir.as_os_str()),
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let last_normal =
                    matches!(out.components().next_back(), Some(Component::Normal(_)));
                if last_normal {
                    out.pop();
                } else if !out.is_absolute() {
                    out.push("..");
                }
            }
            Component::Normal(part) => out.push(part),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

/// Joins `raw` onto `base` when relative (Go `SmartJoin`), then
/// lexically cleans the result.
fn resolve_against(base: &Path, raw: &str) -> PathBuf {
    let path = PathBuf::from(raw);
    let joined = if path.is_absolute() {
        path
    } else {
        base.join(path)
    };
    normalize_lexical(&joined)
}

/// Makes `path` absolute against the process cwd and lexically
/// cleans it (Go `filepath.Abs`).
fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        normalize_lexical(path)
    } else {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        normalize_lexical(&cwd.join(path))
    }
}

/// Whether the absolute `path` escapes the absolute workspace
/// `root` (Go `filepath.Rel` starting with `..`).
fn is_outside_root(root_abs: &Path, path_abs: &Path) -> bool {
    !path_abs.starts_with(root_abs)
}

/// Go `fsext.PathOrPrefix`: the root itself when `path` is inside
/// it, otherwise the path.
fn path_or_prefix(path: &Path, root: &Path) -> PathBuf {
    if absolutize(path).starts_with(absolutize(root)) {
        root.to_path_buf()
    } else {
        path.to_path_buf()
    }
}

/// Formats a `SystemTime` as RFC 3339 in UTC (Go
/// `time.Format(time.RFC3339)` over a UTC time; the supervisor
/// carries no timezone database). The civil-date conversion is
/// Howard Hinnant's days-from-civil inverse.
fn format_rfc3339_utc(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let day_secs = secs.rem_euclid(86_400);
    let (hour, minute, second) = (day_secs / 3600, (day_secs % 3600) / 60, day_secs % 60);
    // Civil from days (epoch 1970-01-01), algorithm by Howard Hinnant.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

/// Go `modTime.Truncate(time.Second)`: drop sub-second precision.
fn truncate_to_second(time: SystemTime) -> SystemTime {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => UNIX_EPOCH + Duration::from_secs(d.as_secs()),
        Err(_) => time,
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

/// Folds a manager-level MCP result into the wire `ToolResult`
/// (Go `mcp-tools.go` Run over `RunTool`): text capped via
/// `capResult` parity (`shell::truncate_for_persist` into the
/// spill dir), media bytes base64-carried on the proto data path
/// with their MIME type, and the server's `isError` flag mapped
/// to `is_error`.
fn mcp_result_to_proto(
    call: &ToolCall,
    result: crate::mcp::McpToolResult,
    spill_dir: &Path,
) -> proto::ToolResult {
    use base64::Engine as _;
    let is_media = result.type_ == "image" || result.type_ == "media";
    proto::ToolResult {
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        content: crate::shell::truncate_for_persist(&result.content, spill_dir),
        data: if result.data.is_empty() {
            String::new()
        } else {
            base64::engine::general_purpose::STANDARD.encode(&result.data)
        },
        mime_type: if is_media {
            result.media_type
        } else {
            String::new()
        },
        metadata: String::new(),
        is_error: result.is_error,
        finished_at_ms: now_millis(),
    }
}

/// One `list_mcp_resources` output line (Go rendering): title
/// falls back title → name → uri; null entries are skipped.
fn resource_line(resource: &Value) -> Option<String> {
    if resource.is_null() {
        return None;
    }
    let text = |key: &str| {
        resource
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
    };
    let title = ["title", "name", "uri"]
        .iter()
        .map(|key| text(key))
        .find(|value| !value.is_empty())
        .unwrap_or_default();
    let mut line = format!("- {title}");
    let uri = text("uri");
    if !uri.is_empty() {
        line.push_str(&format!(" ({uri})"));
    }
    let description = text("description");
    if !description.is_empty() {
        line.push_str(&format!(": {description}"));
    }
    let mime = text("mimeType");
    if !mime.is_empty() {
        line.push_str(&format!(" [mime: {mime}]"));
    }
    let size = resource.get("size").and_then(Value::as_i64).unwrap_or(0);
    if size > 0 {
        line.push_str(&format!(" [size: {size}]"));
    }
    Some(line)
}

/// Lenient trimmed string field from raw call input for
/// permission classification (unparseable input classifies with
/// empty fields rather than bypassing the gate).
fn mcp_input_string(input: &str, field: &str) -> String {
    serde_json::from_str::<Value>(input)
        .ok()
        .and_then(|value| {
            value
                .get(field)
                .and_then(Value::as_str)
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_default()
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

/// Serializes a file-tool metadata map (Go's typed response
/// metadata structs) into the proto `metadata` JSON string.
fn metadata_string(map: Map<String, Value>) -> String {
    Value::Object(map).to_string()
}

/// Slashes a path the way Go `filepath.ToSlash` does on this
/// platform (separator → `/`; a no-op on Unix).
fn to_slash(path: &Path) -> String {
    #[cfg(windows)]
    {
        return path.display().to_string().replace('\\', "/");
    }
    #[allow(unreachable_code)]
    path.display().to_string()
}

/// Go `WritePermissionsParams`/`EditPermissionsParams` JSON:
/// `old_content`/`new_content` carry `omitempty`, empty strings
/// are dropped.
fn content_params(path: &Path, old_content: &str, new_content: &str) -> Value {
    let mut map = Map::new();
    map.insert(
        "path".to_string(),
        Value::String(path.display().to_string()),
    );
    if !old_content.is_empty() {
        map.insert(
            "old_content".to_string(),
            Value::String(old_content.to_string()),
        );
    }
    if !new_content.is_empty() {
        map.insert(
            "new_content".to_string(),
            Value::String(new_content.to_string()),
        );
    }
    Value::Object(map)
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

/// The `read` entry's model-facing definition (Go `NewReadTool`
/// schema from `ReadParams` + `read.md.tpl`).
fn read_tool_def() -> ToolDef {
    ToolDef {
        name: READ_TOOL_NAME.to_string(),
        description: "Read a file by path with line numbers; supports offset and line limit (default 200, max 200KB returned file content section); returns an error for directories, so use glob to list files.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "The path to the file to read"
                },
                "offset": {
                    "type": "integer",
                    "description": "The line number to start reading from (0-based)"
                },
                "limit": {
                    "type": "integer",
                    "description": "The number of lines to read (defaults to 200)"
                }
            },
            "required": ["path"]
        }),
    }
}

/// The `write` entry's model-facing definition (Go `write.md`).
fn write_tool_def() -> ToolDef {
    ToolDef {
        name: WRITE_TOOL_NAME.to_string(),
        description: "Create or overwrite a file with given content; auto-creates parent dirs. Cannot append. Read the file first to avoid conflicts. For surgical changes use edit.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "The path to the file to write"
                },
                "content": {
                    "type": "string",
                    "description": "The content to write to the file"
                }
            },
            "required": ["path", "content"]
        }),
    }
}

/// The `edit` entry's model-facing definition (Go `edit.md`).
fn edit_tool_def() -> ToolDef {
    ToolDef {
        name: EDIT_TOOL_NAME.to_string(),
        description: "Edit a file by exact find-and-replace; can also create or delete content. If oldString differs from the file only in whitespace, the matching lines are still edited and newString is re-indented to the file's style; the response says when this happened, so verify the result. For large edits use write.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "The absolute path to the file to modify"
                },
                "oldString": {
                    "type": "string",
                    "description": "The text to replace"
                },
                "newString": {
                    "type": "string",
                    "description": "The text to replace it with"
                },
                "replaceAll": {
                    "type": "boolean",
                    "description": "Replace all occurrences of old_string (default false)"
                }
            },
            "required": ["path", "oldString", "newString"]
        }),
    }
}

/// The `grep` entry's model-facing definition (Go `grep.md.tpl`).
fn grep_tool_def() -> ToolDef {
    ToolDef {
        name: GREP_TOOL_NAME.to_string(),
        description: "Search file contents by regex or literal text; returns matching file paths sorted by modification time (at most `limit` matches, default 100); respects .gitignore. Matching is case-sensitive by default; set `caseSensitive: false` to ignore case. Use glob to filter by filename, not contents.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "pattern": {
                    "type": "string",
                    "description": "Regular expression or literal text to match in file contents."
                },
                "path": {
                    "type": "string",
                    "description": "File or directory to search. Defaults to the current working directory."
                },
                "include": {
                    "type": "string",
                    "description": "Glob pattern to filter files (for example, \"*.js\" or \"*.{ts,tsx}\")"
                },
                "literal": {
                    "type": "boolean",
                    "description": "Treat pattern as exact text instead of a regular expression (default: false)."
                },
                "caseSensitive": {
                    "type": "boolean",
                    "description": "Use case-sensitive matching (default: true)."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum number of matching lines to return (default: 100)"
                }
            },
            "required": ["pattern"]
        }),
    }
}

/// The `glob` entry's model-facing definition (Go `glob.md.tpl`).
fn glob_tool_def() -> ToolDef {
    ToolDef {
        name: GLOB_TOOL_NAME.to_string(),
        description: "Find files by name/pattern (glob syntax), sorted by modification time. Returns at most `limit` results (default 100); set `hidden: true` to include hidden files and directories. Use grep to search file contents.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "pattern": {
                    "type": "string",
                    "description": "Glob pattern to match files against"
                },
                "path": {
                    "type": "string",
                    "description": "Directory to search. Defaults to the current working directory."
                },
                "hidden": {
                    "type": "boolean",
                    "description": "Include hidden files and directories (default: false)."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum number of matching files to return (default: 100)"
                }
            },
            "required": ["pattern"]
        }),
    }
}

/// The `search` entry's model-facing definition. Go main has no
/// registered search wrapper to mirror (`search.go` is the DDG
/// client library only), so the schema is defined here: `query`
/// required, `max_results` optional with the client's default of
/// 10 (the parser also accepts the `maxResults` spelling).
fn search_tool_def() -> ToolDef {
    ToolDef {
        name: SEARCH_TOOL_NAME.to_string(),
        description: "Search the web with DuckDuckGo Lite: returns formatted results (title, URL, summary) for `query`, at most `max_results` results (default 10). Use it to find current information; when it reports rate-limiting, do not retry or rephrase — fetch known URLs directly instead.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "The search query"
                },
                "max_results": {
                    "type": "integer",
                    "description": "Maximum number of results to return (default: 10)"
                }
            },
            "required": ["query"]
        }),
    }
}

/// The `question` entry's model-facing definition (Go
/// `NewQuestionTool` schema from `QuestionParams` + `question.md`).
fn question_tool_def() -> ToolDef {
    ToolDef {
        name: QUESTION_TOOL_NAME.to_string(),
        description: "Ask the user one or more questions during execution (at most 5 per batch) and wait for their answers: use choices to gather preferences, clarify ambiguous instructions, or get decisions; omit `options` for an open-ended question answered in free text. Set `multiple: true` to allow selecting more than one choice. A \"Type your own answer\" option is added automatically; if you recommend an option, put it first and end its label with \"(Recommended)\".".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "questions": {
                    "type": "array",
                    "description": "Questions to ask",
                    "items": {
                        "type": "object",
                        "properties": {
                            "question": {
                                "type": "string",
                                "description": "Complete question"
                            },
                            "header": {
                                "type": "string",
                                "description": "Very short label (max 30 chars)"
                            },
                            "options": {
                                "type": "array",
                                "description": "Available choices",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "label": {
                                            "type": "string",
                                            "description": "Display text (1-5 words, concise)"
                                        },
                                        "description": {
                                            "type": "string",
                                            "description": "Explanation of choice"
                                        }
                                    },
                                    "required": ["label", "description"]
                                }
                            },
                            "multiple": {
                                "type": "boolean",
                                "description": "Allow selecting multiple choices"
                            }
                        },
                        "required": ["question", "header", "options"]
                    }
                }
            },
            "required": ["questions"]
        }),
    }
}

/// The `skill` entry's model-facing definition (Go `NewSkillTool`
/// schema from `SkillParams` + `skill.md`).
fn skill_tool_def() -> ToolDef {
    ToolDef {
        name: SKILL_TOOL_NAME.to_string(),
        description: "Load a specialized skill's instructions and resources into the current conversation when the task at hand matches its description. The skill ID must match an available skill or a skill explicitly referenced by the user.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "id": {
                    "type": "string",
                    "description": "The ID of an available skill or a skill explicitly referenced by the user"
                }
            },
            "required": ["id"]
        }),
    }
}

/// The `execute` entry's model-facing definition (Go
/// `NewExecuteTool` schema from `ExecuteParams` + `execute.md`;
/// the description is the embedded file text verbatim).
fn execute_tool_def() -> ToolDef {
    ToolDef {
        name: EXECUTE_TOOL_NAME.to_string(),
        description: EXECUTE_TOOL_DESCRIPTION.to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "JavaScript code to run"
                }
            },
            "required": ["code"]
        }),
    }
}

/// The `list_mcp_resources` entry's model-facing definition
/// (Go `ListMCPResourcesParams` + `list_mcp_resources.md`).
fn list_mcp_resources_tool_def() -> ToolDef {
    ToolDef {
        name: LIST_MCP_RESOURCES_TOOL_NAME.to_string(),
        description:
            "List available resource URIs from an MCP server by name; use before read_mcp_resource."
                .to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "mcp_name": {
                    "type": "string",
                    "description": "The MCP server name"
                }
            },
            "required": ["mcp_name"]
        }),
    }
}

/// The `read_mcp_resource` entry's model-facing definition
/// (Go `ReadMCPResourceParams` + `read_mcp_resource.md`).
fn read_mcp_resource_tool_def() -> ToolDef {
    ToolDef {
        name: READ_MCP_RESOURCE_TOOL_NAME.to_string(),
        description: "Read a resource by URI from an MCP server; returns text content.".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "mcp_name": {
                    "type": "string",
                    "description": "The MCP server name"
                },
                "uri": {
                    "type": "string",
                    "description": "The resource URI to read"
                }
            },
            "required": ["mcp_name", "uri"]
        }),
    }
}

/// Go `executeDescription` (`tools/execute.md`, embedded verbatim;
/// the file carries no template conditionals).
const EXECUTE_TOOL_DESCRIPTION: &str = r#"Run JavaScript in a sandbox to orchestrate tools and HTTP requests in one
program. The code is freeform JavaScript and runs asynchronously inside the
Crush process.

The sandbox exposes two globals:

- `tools` — an object of the agent's other tools. Call them by name, for
  example `const out = tools.read({ path: "internal/main.go" })`. Arguments
  are passed as a plain object. Tool errors throw JavaScript errors, so wrap
  risky calls in `try`/`catch` when you want to continue.
- `fetch(url, init?)` — performs an HTTP request and resolves to a response
  object with `{ ok, status, statusText, headers, text(), json() }`.

`console.log` output is captured and returned alongside the program result.
There are no imports, no filesystem access, and no timers. Programs are
limited to a small amount of output and a short timeout, so keep them focused.

Use an explicit `return` for multi-statement programs. A lone expression is
returned automatically. For example:

```js
const files = tools.glob({ pattern: "internal/**/*.go" });
return tools.grep({ pattern: "TODO", path: "internal" });
```"#;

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

/// The word [`resolve_argv`] peels to as argv0, when at least one
/// wrapper peel (`env`/`nohup`/`nice`/`timeout`, see
/// [`peel_wrapper`]) applies: mirrors the string peel over the
/// filtered word list so callers can judge the target word's own
/// segments (expansion, literal value) instead of its text alone.
fn peeled_argv0_word<'a>(words: &[&'a Word]) -> Option<&'a Word> {
    let mut current: Vec<usize> = (0..words.len()).collect();
    let mut peeled_any = false;
    for _ in 0..MAX_WRAPPER_DEPTH {
        let &first_idx = current.first()?;
        let Some(wrapper) = COMMAND_WRAPPERS
            .iter()
            .find(|w| w.name == normalize_command(&words[first_idx].text))
        else {
            break;
        };
        let mut pos = 1usize;
        let mut operands_skipped = 0usize;
        let mut target_pos: Option<usize> = None;
        while pos < current.len() {
            let tok = &words[current[pos]].text;
            if tok == "--" {
                target_pos = (pos + 1 < current.len()).then_some(pos + 1);
                break;
            }
            if is_flag_token(tok) {
                let consumes_value =
                    wrapper.value_flags.iter().any(|f| *f == flag_name(tok)) && !tok.contains('=');
                pos += 1;
                if consumes_value {
                    if pos >= current.len() {
                        return None;
                    }
                    pos += 1;
                }
            } else if operands_skipped < wrapper.skip_operands {
                operands_skipped += 1;
                pos += 1;
            } else {
                target_pos = Some(pos);
                break;
            }
        }
        let target_pos = target_pos?;
        current = current[target_pos..].to_vec();
        peeled_any = true;
    }
    if peeled_any {
        current.first().map(|&idx| words[idx])
    } else {
        None
    }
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
        if stmt.words.first().is_some_and(word_has_expansion) {
            return false;
        }
        let argv: Vec<String> = stmt.words.iter().map(|w| w.text.clone()).collect();
        let resolved = resolve_argv(&argv);
        // The safe tables match against the bash literal values
        // too (segment-recomputed), mirroring the dangerous
        // check's dual matching.
        let literal_argv: Vec<String> = stmt.words.iter().map(|w| w.literal()).collect();
        let literal_resolved = resolve_argv(&literal_argv);
        (!resolved.is_empty()
            && builtin
                .iter()
                .chain(extra.iter())
                .any(|sc| sc.matches(&resolved)))
            || (!literal_resolved.is_empty()
                && builtin
                    .iter()
                    .chain(extra.iter())
                    .any(|sc| sc.matches(&literal_resolved)))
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

/// Generic reason for a command-position word carrying brace or
/// glob expansion (`cu{rl,}`, `cu?l`): the shell expands it to a
/// program name the static scan cannot see, so the check fails
/// closed as dangerous (yolo refuses it; normal mode prompts).
const EXPANSION_COMMAND_REASON: &str = "brace or glob expansion in command name";

/// Whether `text` contains a brace expansion (`{a,b}` alternation
/// or `{m..n}` range, nesting-aware). A bare `{a}` is literal in
/// bash and does not count.
fn has_brace_expansion(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        if chars[i] != '{' {
            i += 1;
            continue;
        }
        let mut depth = 0usize;
        let mut inner = String::new();
        let mut j = i;
        while j < chars.len() {
            match chars[j] {
                '{' => {
                    depth += 1;
                    if depth > 1 {
                        inner.push('{');
                    }
                }
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                    inner.push('}');
                }
                c => inner.push(c),
            }
            j += 1;
        }
        if depth == 0 && (inner.contains(',') || inner.contains("..")) {
            return true;
        }
        i = j + 1;
    }
    false
}

/// Whether `text` carries a glob metacharacter (`*`, `?`, `[`).
fn has_glob_meta(text: &str) -> bool {
    text.contains('*') || text.contains('?') || text.contains('[')
}

/// Text-level expansion test (brace alternation/range or glob
/// metacharacters).
fn text_has_expansion(text: &str) -> bool {
    has_brace_expansion(text) || has_glob_meta(text)
}

/// Whether this word, in command position, would undergo brace or
/// glob expansion at runtime. Detection runs over the word's
/// unquoted skeleton (literal segments placeholdered out), so
/// expansion counts only where bash performs it: `c\u{rl,}` still
/// expands its unquoted `{rl,}` even though the word contains an
/// escape, while `"cu{rl,}"` and `cu\{rl,\}` stay literal. (The
/// previous whole-word `quoted`/`backslash` flags missed exactly
/// the mixed-segment spellings.)
fn word_has_expansion(word: &Word) -> bool {
    text_has_expansion(&word.expansion_skeleton())
}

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
        // Brace/glob expansion in command position (`cu{rl,}`):
        // the lexer sees ordinary text, but the shell expands it
        // to a program name — fail closed as a generic dangerous
        // match instead of letting it slip past the blocklist.
        if word_has_expansion(first) {
            return CommandCheck {
                matched: true,
                reason: EXPANSION_COMMAND_REASON.to_string(),
            };
        }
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
        // Blocked-name matching consults both the lexer's text
        // argv and the per-word bash literal values recomputed
        // from the segments, so every spelling of a name
        // (`'cu'rl`, `"cu"rl`, `cu\rl`, `$'curl'`) names it.
        let words: Vec<&Word> = stmt
            .words
            .iter()
            .filter(|w| !(w.text.is_empty() && w.dynamic && !w.quoted))
            .collect();
        let argv: Vec<String> = words.iter().map(|w| w.text.clone()).collect();
        let literal_argv: Vec<String> = words.iter().map(|w| w.literal()).collect();
        let resolved = resolve_argv(&argv);
        let literal_resolved = resolve_argv(&literal_argv);
        let Some(argv0) = resolved.first() else {
            continue;
        };
        let name = normalize_command(argv0);
        let literal_name = literal_resolved
            .first()
            .map(|value| normalize_command(value))
            .unwrap_or_default();
        let blocked_name = if blocked_set.contains(&name) {
            Some(name.clone())
        } else if blocked_set.contains(&literal_name) {
            Some(literal_name.clone())
        } else {
            None
        };
        if blocked_name.is_some()
            || ARG_RULES
                .iter()
                .any(|r| r.matches(&resolved) || r.matches(&literal_resolved))
        {
            return CommandCheck {
                matched: true,
                reason: blocked_name.unwrap_or(name),
            };
        }
        // Wrapper-peeled argv0 (`nice cu{rl,}`): the peel exposes a
        // later word as the command, so re-test that word's own
        // segments for expansion (an unpeeled argv0 was already
        // judged, segment-aware, above).
        if let Some(target) = peeled_argv0_word(&words)
            && word_has_expansion(target)
        {
            return CommandCheck {
                matched: true,
                reason: EXPANSION_COMMAND_REASON.to_string(),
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

/// One lexed run of a word, by how bash would treat its characters
/// for the expansions the danger scan keys on: unquoted characters
/// undergo brace/glob expansion, escaped and quoted characters are
/// literal. `$'…'` (ANSI-C) decoded text lands in `DoubleQuoted`
/// segments: quoted, so never expansion, with the decoded literal
/// preserved for argv0 matching. Tracking is per segment, not
/// per word: `c\u{rl,}` mixes escaped and unquoted runs, and the
/// unquoted `{rl,}` still expands in bash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SegmentKind {
    Unquoted,
    Escaped,
    SingleQuoted,
    DoubleQuoted,
}

#[derive(Debug, Clone, Default)]
struct Word {
    text: String,
    /// Per-segment breakdown of `text` in lex order (consecutive
    /// same-kind runs merged by the lexer). Concatenating the
    /// segment texts yields the bash literal value of the word;
    /// `text` is kept in sync by the lexer's push helper.
    segments: Vec<(SegmentKind, String)>,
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
    /// Original character ranges for command/process substitutions so
    /// explicit GPG paths inside them can be rewritten without touching
    /// surrounding shell syntax.
    substitution_spans: Vec<(usize, usize)>,
    /// Set when substitution nesting inside this word exceeded
    /// the harvest depth cap: the scan fails closed (a generic
    /// `dangerous` match) instead of recursing without bound on
    /// a crafted command.
    deep_nesting: bool,
    backslash: bool,
    quoted: bool,
    starts_quoted: bool,
    /// Character offsets in the original shell input (for conservative
    /// explicit-path GPG rewriting without touching surrounding syntax).
    start: usize,
    end: usize,
}

impl Word {
    /// The bash literal value of this word: quote removal over
    /// every segment (single-quoted literal content, double-quoted
    /// with only `$ \`` `"` `\` newline treated as escapes —
    /// applied at lex time — unquoted `\<char>` collapsed to the
    /// char, `$'…'` decoded). For lexer-produced words this equals
    /// `text`; it is recomputed from the segments so matching can
    /// consult the literal independently of the raw spelling.
    fn literal(&self) -> String {
        if self.segments.is_empty() {
            return self.text.clone();
        }
        let mut out = String::new();
        for (_, segment) in &self.segments {
            out.push_str(segment);
        }
        out
    }

    /// The word with every non-unquoted character replaced by a
    /// placeholder: brace/glob metacharacters survive only where
    /// bash would expand them (unquoted runs), while a brace group
    /// spanning quoted segments (`c{u'r',l}`) still reads as one
    /// group. Escaped braces (`\{`) are placeholders, hence literal.
    fn expansion_skeleton(&self) -> String {
        if self.segments.is_empty() {
            return self.text.clone();
        }
        let mut out = String::new();
        for (kind, segment) in &self.segments {
            if *kind == SegmentKind::Unquoted {
                out.push_str(segment);
            } else {
                for _ in segment.chars() {
                    out.push('\u{1}');
                }
            }
        }
        out
    }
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
    /// Redirect targets can contain command substitutions; retain their
    /// ranges separately because they are not argv words.
    redirect_spans: Vec<(usize, usize)>,
    /// Here-doc bodies are text, not shell commands; explicit-path
    /// rewriting must leave them untouched.
    heredoc: bool,
    /// Statement index at which each open subshell's inner
    /// statements begin (innermost last).
    subshell_starts: Vec<usize>,
    /// `[start, end)` statement range of the subshell most
    /// recently closed by `)`, pending a following `&` (which
    /// backgrounds the whole subshell) — cleared by any other
    /// meaningful token.
    closed_subshell: Option<(usize, usize)>,
    /// Unquoted shell syntax that must retain bash's interpretation when
    /// deciding whether a standalone GPG command can run in-process.
    compound: bool,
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
            redirect_spans: Vec::new(),
            heredoc: false,
            subshell_starts: Vec::new(),
            closed_subshell: None,
            compound: false,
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

    /// Appends one literal character to the word under
    /// construction, recording its segment kind (merging into the
    /// trailing run of the same kind). Every lexer path that
    /// contributes a character to `word.text` goes through here so
    /// `text` and `segments` never drift.
    fn push_char(&mut self, kind: SegmentKind, c: char) {
        self.begin_word();
        self.word.text.push(c);
        match self.word.segments.last_mut() {
            Some((last_kind, segment)) if *last_kind == kind => segment.push(c),
            _ => self.word.segments.push((kind, c.to_string())),
        }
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
        self.word.end = self.pos;
        let word = std::mem::take(&mut self.word);
        self.word_active = false;
        if self.expect_redirect {
            if word.substitution {
                self.cur.redirect_substitution = true;
            }
            self.redirect_spans.extend(word.substitution_spans);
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
            if matches!(
                keyword.as_str(),
                "!" | "time"
                    | "coproc"
                    | "if"
                    | "then"
                    | "elif"
                    | "else"
                    | "while"
                    | "until"
                    | "do"
                    | "{"
                    | "}"
                    | "fi"
                    | "done"
                    | "esac"
                    | "for"
                    | "select"
                    | "case"
            ) {
                self.compound = true;
            }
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
                "coproc" => {
                    // `coproc curl …`: strip the keyword like `time`
                    // so the wrapped command's argv0 is judged.
                    if self.cur.words.len() <= 1 {
                        return;
                    }
                    self.cur.words.remove(0);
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
                let start = self.pos + 1;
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
                    self.word.substitution_spans.push((start + 1, self.pos - 2));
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
                    self.word.substitution_spans.push((start, self.pos - 1));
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
                // `$'…'` ANSI-C quoting: decode the escapes to the
                // literal value bash computes and segment-track it
                // as quoted text, so argv0 matching sees the real
                // name (`$'curl'`, `$'\x63url'` both name curl).
                // The word stays marked `backslash` so the safe
                // list still refuses it (Go rejects `$'…'` as
                // non-literal there); danger matching is unaffected.
                self.word.quoted = true;
                self.word.backslash = true;
                self.bump();
                // Bash truncates a `$'…'` segment at the first
                // decoded NUL (C-string semantics): `$'curl\0x'`
                // is exactly `curl`. Everything after the NUL in
                // this segment is consumed but dropped; later
                // segments of the word still append normally.
                let mut truncated = false;
                loop {
                    match self.bump() {
                        None => return Err(()),
                        Some('\'') => break,
                        Some('\\') => {
                            let decoded = self.consume_ansi_escape()?;
                            for c in decoded.chars() {
                                self.push_ansi_c_char(c, &mut truncated);
                            }
                        }
                        Some(c) => self.push_ansi_c_char(c, &mut truncated),
                    }
                }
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
                let kind = if in_double {
                    SegmentKind::DoubleQuoted
                } else {
                    SegmentKind::Unquoted
                };
                self.push_char(kind, '$');
            }
        }
        Ok(())
    }

    /// Decodes one ANSI-C escape inside a `$'…'` span (the
    /// backslash is consumed; the escape letter is current on
    /// entry) to the characters bash substitutes: the simple
    /// one-letter escapes, `\xHH` (≤2 hex), `\uHHHH` (≤4),
    /// `\UHHHHHHHH` (≤8), `\nnn` octal (≤3 digits total), `\cX`
    /// control, and `\<newline>` (line continuation, empty). An
    /// unrecognized escape keeps its backslash, as in bash
    /// (`$'\q'` is `\q`); a `\x`/`\u` with no hex digits likewise
    /// stays literal.
    /// The single push point for `$'…'` segment characters (raw
    /// and escape-decoded alike: `\0`/`\000` octal, `\x00`, `\u0`,
    /// `\c@` all decode to `'\0'`): at the first decoded NUL the
    /// segment truncates — the NUL and everything after it in this
    /// segment is dropped (input is still consumed to the closing
    /// quote by the caller), mirroring bash.
    fn push_ansi_c_char(&mut self, c: char, truncated: &mut bool) {
        if *truncated {
            return;
        }
        if c == '\0' {
            *truncated = true;
            return;
        }
        self.push_char(SegmentKind::DoubleQuoted, c);
    }

    fn consume_ansi_escape(&mut self) -> Result<String, ()> {
        let Some(c) = self.bump() else {
            return Err(());
        };
        let simple = match c {
            'a' => Some('\u{7}'),
            'b' => Some('\u{8}'),
            'e' | 'E' => Some('\u{1b}'),
            'f' => Some('\u{c}'),
            'n' => Some('\n'),
            'r' => Some('\r'),
            't' => Some('\t'),
            'v' => Some('\u{b}'),
            '\\' => Some('\\'),
            '\'' => Some('\''),
            '"' => Some('"'),
            '?' => Some('?'),
            '\n' => Some('\0'),
            _ => None,
        };
        if let Some(decoded) = simple {
            // `\0` here is only the line-continuation sentinel
            // (a real NUL escape is `\000`, handled by octal).
            return Ok(if decoded == '\0' && c == '\n' {
                String::new()
            } else {
                decoded.to_string()
            });
        }
        match c {
            'x' | 'u' | 'U' => {
                let max_digits = match c {
                    'x' => 2,
                    'u' => 4,
                    _ => 8,
                };
                let mut value: u32 = 0;
                let mut digits = 0usize;
                while digits < max_digits && matches!(self.peek(), Some(d) if d.is_ascii_hexdigit())
                {
                    value = value * 16
                        + self
                            .bump()
                            .expect("hex digit peeked")
                            .to_digit(16)
                            .expect("hex digit");
                    digits += 1;
                }
                if digits == 0 {
                    return Ok(format!("\\{c}"));
                }
                Ok(char::from_u32(value).unwrap_or('\u{fffd}').to_string())
            }
            'c' => {
                let Some(control) = self.bump() else {
                    return Err(());
                };
                let value = (control as u32) & 0x1f;
                Ok(char::from_u32(value).unwrap_or('\u{fffd}').to_string())
            }
            '0'..='7' => {
                let mut value = c.to_digit(8).expect("octal digit") as i64;
                let mut digits = 1usize;
                while digits < 3 && matches!(self.peek(), Some(d) if ('0'..='7').contains(&d)) {
                    value = value * 8
                        + self
                            .bump()
                            .expect("octal digit peeked")
                            .to_digit(8)
                            .expect("octal digit") as i64;
                    digits += 1;
                }
                Ok(char::from_u32(value as u32)
                    .unwrap_or('\u{fffd}')
                    .to_string())
            }
            _ => Ok(format!("\\{c}")),
        }
    }

    /// Consumes a backtick substitution segment (opening backtick
    /// current).
    fn parse_backticks(&mut self) -> Result<(), ()> {
        self.bump();
        let start = self.pos;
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
                    self.word.substitution_spans.push((start, self.pos - 1));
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
                        // Bash double quotes: backslash escapes only
                        // `$`, `` ` ``, `"`, `\`, and newline; before
                        // any other character it stays literal, so
                        // `"cu\rl"` is the literal name `cu\rl`, not
                        // `curl`. Segment-tracked either way.
                        Some('\n') => {}
                        Some(next @ ('$' | '`' | '"' | '\\')) => {
                            self.push_char(SegmentKind::DoubleQuoted, next);
                        }
                        Some(next) => {
                            self.push_char(SegmentKind::DoubleQuoted, '\\');
                            self.push_char(SegmentKind::DoubleQuoted, next);
                        }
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
                    self.push_char(SegmentKind::DoubleQuoted, c);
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
                    self.push_char(SegmentKind::SingleQuoted, c);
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
        if self.peek() == Some('<') && self.peek_at(1) == Some('<') {
            self.heredoc = true;
        }
        // Consume the operator run (`>`, `>>`, `>&`, `<<`, `&>`...).
        while matches!(self.peek(), Some('>' | '<' | '&')) {
            self.bump();
        }
        self.cur.has_redirection = true;
        self.expect_redirect = true;
    }

    fn run(&mut self) -> Result<Vec<SimpleCommand>, ()> {
        while let Some(c) = self.peek() {
            if !self.word_active
                && !matches!(
                    c,
                    ' ' | '\t' | '\r' | '\n' | ';' | '&' | '|' | '(' | ')' | '<' | '>' | '#'
                )
            {
                self.word.start = self.pos;
            }
            // A just-closed subshell only stays backgroundable
            // across whitespace until its `&`; any other
            // meaningful token (`;`, `|`, a word, …) spends it.
            if !matches!(c, ' ' | '\t' | '\r' | '&' | ')') {
                self.closed_subshell = None;
            }
            match c {
                ' ' | '\t' | '\r' => {
                    self.finish_word();
                    self.bump();
                }
                '\n' | ';' => {
                    self.compound = true;
                    self.finish_word();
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
                    self.compound = true;
                    self.finish_word();
                    self.bump();
                    self.finish_stmt();
                    self.subshell_starts.push(self.stmts.len());
                }
                ')' => {
                    self.compound = true;
                    self.finish_word();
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
                    self.compound = true;
                    if self.peek_at(1) == Some('&') {
                        self.finish_word();
                        self.bump();
                        self.bump();
                        self.closed_subshell = None;
                        self.finish_stmt();
                    } else if self.peek_at(1) == Some('>') {
                        self.parse_redirection();
                    } else {
                        self.finish_word();
                        self.bump();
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
                    self.compound = true;
                    self.finish_word();
                    self.bump();
                    if matches!(self.peek(), Some('|' | '&')) {
                        self.bump();
                    }
                    self.finish_stmt();
                }
                '<' | '>' if self.peek_at(1) == Some('(') => {
                    // Process substitution segment.
                    self.bump();
                    let start = self.pos + 1;
                    self.begin_word();
                    let inner = self.consume_balanced_parens()?;
                    self.word.dynamic = true;
                    self.word.substitution = true;
                    self.word.substitution_spans.push((start, self.pos - 1));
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
                        Some(next) => self.push_char(SegmentKind::Escaped, next),
                        None => return Err(()),
                    }
                }
                _ => {
                    self.bump();
                    self.push_char(SegmentKind::Unquoted, c);
                }
            }
        }
        self.finish_stmt();
        Ok(std::mem::take(&mut self.stmts))
    }
}

fn lex_command(command: &str) -> Result<Vec<SimpleCommand>, ()> {
    Lexer::new(command).run()
}

/// A conservative PATH-shim hint for compound shell commands. The raw
/// match preserves Git wrapper and explicitly named invocations; lexing
/// also recognizes shell quote removal (`g\pg`, `g"p"g`, `$'gpg'`) and
/// substitutions that hide a bare name from a simple substring search.
pub(crate) fn shell_may_invoke_gpg(command: &str) -> bool {
    fn scan(command: &str, depth: usize) -> bool {
        if command.to_ascii_lowercase().contains("gpg") {
            return true;
        }
        if depth >= MAX_SUBSTITUTION_DEPTH {
            return false;
        }
        let mut lexer = Lexer::new(command);
        let Ok(stmts) = lexer.run() else {
            return false;
        };
        let boundaries: Vec<usize> = command
            .char_indices()
            .map(|(index, _)| index)
            .chain(std::iter::once(command.len()))
            .collect();
        if lexer.redirect_spans.iter().any(|&(start, end)| {
            boundaries
                .get(start)
                .zip(boundaries.get(end))
                .is_some_and(|(&start, &end)| scan(&command[start..end], depth + 1))
        }) {
            return true;
        }
        stmts.iter().any(|stmt| {
            stmt.words.iter().chain(stmt.assigns.iter()).any(|word| {
                matches!(word.literal().as_str(), "gpg" | "gpg2")
                    || word
                        .substitution_inners
                        .iter()
                        .any(|inner| scan(inner, depth + 1))
            }) || stmt.words.first().is_some_and(|word| word.dynamic)
        })
    }
    scan(command, 0)
}

/// A literal, standalone GPG command can bypass bash so the shell uses the
/// in-process production runner (and its credential cache). Compound commands
/// still execute in bash; their external GPG invocations are handled by the
/// shell shim. Never reinterpret dynamic words, redirections, assignments or
/// pipelines as direct argv: bash must retain its own expansion semantics.
pub(crate) fn literal_direct_gpg(command: &str) -> Option<Vec<String>> {
    let mut lexer = Lexer::new(command);
    let stmts = lexer.run().ok()?;
    if lexer.compound || stmts.len() != 1 {
        return None;
    }
    let stmt = &stmts[0];
    if stmt.has_redirection
        || stmt.background
        || stmt.negated
        || stmt.header_only
        || !stmt.assigns.is_empty()
        || stmt.words.is_empty()
        || stmt
            .words
            .iter()
            .any(|word| word.dynamic || word.substitution || word_has_expansion(word))
    {
        return None;
    }
    let argv: Vec<String> = stmt.words.iter().map(Word::literal).collect();
    crate::pinentry::should_intercept(&argv).then_some(argv)
}

/// Rewrites literal explicit GPG paths in compound commands to a private
/// shim. PATH shims already cover bare names; explicit paths would otherwise
/// bypass them. The original path is passed as argv[0] so the host resolves
/// exactly what the shell would have executed, including relative paths.
pub(crate) fn rewrite_compound_gpg_paths(command: &str, shim_dir: &Path) -> Option<String> {
    rewrite_compound_gpg_paths_at(command, shim_dir, 0)
}

fn rewrite_compound_gpg_paths_at(command: &str, shim_dir: &Path, depth: usize) -> Option<String> {
    if depth >= MAX_SUBSTITUTION_DEPTH {
        return None;
    }
    let mut lexer = Lexer::new(command);
    let stmts = lexer.run().ok()?;
    // The lexer intentionally does not model case patterns or loop
    // headers as executable words. Leave those constructs to bash rather
    // than risk rewriting a pattern or declaration that resembles a path.
    if lexer.heredoc || stmts.iter().any(|stmt| stmt.header_only) {
        return None;
    }
    let boundaries: Vec<usize> = command
        .char_indices()
        .map(|(index, _)| index)
        .chain(std::iter::once(command.len()))
        .collect();
    let shim = shim_dir.join("gpg-path");
    let shim = crate::pinentry::shell_quote(&shim.to_string_lossy());
    let mut replacements = Vec::new();
    // Bash allows slash-containing function names. Do not replace their
    // invocations: the shell would call the function, not the executable.
    for stmt in &stmts {
        let Some(word) = stmt.words.first() else {
            continue;
        };
        if word.literal() == "function"
            && !word.quoted
            && !word.dynamic
            && stmt.words.get(1).is_some_and(|word| {
                matches!(
                    Path::new(&word.literal())
                        .file_name()
                        .and_then(|name| name.to_str()),
                    Some("gpg" | "gpg2")
                )
            })
        {
            return None;
        }
        if matches!(
            Path::new(&word.literal())
                .file_name()
                .and_then(|name| name.to_str()),
            Some("gpg" | "gpg2")
        ) && boundaries
            .get(word.end)
            .is_some_and(|&end| command[end..].trim_start().starts_with('('))
        {
            return None;
        }
    }
    for &(start, end) in &lexer.redirect_spans {
        let (Some(&start), Some(&end)) = (boundaries.get(start), boundaries.get(end)) else {
            continue;
        };
        if let Some(inner) =
            rewrite_compound_gpg_paths_at(&command[start..end], shim_dir, depth + 1)
        {
            replacements.push((start, end, inner));
        }
    }
    for stmt in &stmts {
        for word in stmt.words.iter().chain(stmt.assigns.iter()) {
            for &(start, end) in &word.substitution_spans {
                let (Some(&start), Some(&end)) = (boundaries.get(start), boundaries.get(end))
                else {
                    continue;
                };
                if let Some(inner) =
                    rewrite_compound_gpg_paths_at(&command[start..end], shim_dir, depth + 1)
                {
                    replacements.push((start, end, inner));
                }
            }
        }
        if stmt.header_only
            || stmt
                .words
                .first()
                .is_some_and(|word| word.literal() == "function")
        {
            continue;
        }
        let mut index = 0;
        if stmt.words.first().is_some_and(|word| {
            !word.dynamic && matches!(word.literal().as_str(), "command" | "exec")
        }) {
            index = 1;
            if stmt
                .words
                .get(index)
                .is_some_and(|word| !word.dynamic && matches!(word.literal().as_str(), "--" | "-p"))
            {
                index += 1;
            }
        }
        let Some(word) = stmt.words.get(index) else {
            continue;
        };
        if word.dynamic || word.substitution || word_has_expansion(word) {
            continue;
        }
        let path = word.literal();
        if !path.contains('/')
            || !matches!(
                Path::new(&path).file_name().and_then(|name| name.to_str()),
                Some("gpg" | "gpg2")
            )
            || Path::new(&path).parent() == Some(shim_dir)
        {
            continue;
        }
        let (Some(&start), Some(&end)) = (boundaries.get(word.start), boundaries.get(word.end))
        else {
            continue;
        };
        if command[end..].trim_start().starts_with('(') {
            continue;
        }
        replacements.push((
            start,
            end,
            format!("{shim} {}", crate::pinentry::shell_quote(&path)),
        ));
    }
    if replacements.is_empty() {
        return None;
    }
    replacements.sort_by_key(|(start, _, _)| *start);
    let mut rewritten = String::new();
    let mut previous = 0;
    for (start, end, replacement) in replacements {
        if start < previous || end <= start {
            return None;
        }
        rewritten.push_str(&command[previous..start]);
        rewritten.push_str(&replacement);
        previous = end;
    }
    rewritten.push_str(&command[previous..]);
    Some(rewritten)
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
        question_broker: Arc<QuestionBroker>,
        ws_path: PathBuf,
        ws_id: String,
    }

    fn harness(tag: &str) -> Harness {
        harness_with(tag, Vec::new(), None)
    }

    /// Harness whose workspace carries the given synced skill
    /// states and optional config snapshot (skill tool fixtures).
    fn harness_with(
        tag: &str,
        skills: Vec<crate::proto::SkillState>,
        config: Option<serde_json::Value>,
    ) -> Harness {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-tools-{}-{tag}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create workspace dir");
        let registry = Registry::new(dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: dir.display().to_string(),
                client_id: CLIENT_ID.to_string(),
                env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
                config,
                skills,
                ..Default::default()
            })
            .expect("create workspace");
        let manager = Arc::new(BackgroundShellManager::new());
        let broker = Broker::new();
        let question_broker = Arc::new(QuestionBroker::new(ws.id.clone(), broker.clone()));
        let dispatcher = ToolRegistry::new(
            ws.id.clone(),
            registry,
            manager.clone(),
            broker,
            question_broker.clone(),
            Arc::new(crate::subagent::SubagentRuntime::new()),
        );
        Harness {
            dispatcher,
            manager,
            question_broker,
            ws_path: dir,
            ws_id: ws.id,
        }
    }

    fn ctx(h: &Harness) -> ToolCtx {
        ToolCtx {
            workspace_id: h.ws_id.clone(),
            session_id: "s1".to_string(),
            run_token: CancellationToken::new(),
            session_dir: PathBuf::new(),
            agent_name: String::new(),
            tool_allow: None,
            allowed_mcp_override: None,
            message_id: String::new(),
            is_subagent: false,
            channel_origin: String::new(),
        }
    }

    /// A dispatch context rooted in `dir` (a session whose DB
    /// `directory` points there).
    fn ctx_in(h: &Harness, dir: &std::path::Path) -> ToolCtx {
        ToolCtx {
            session_dir: dir.to_path_buf(),
            ..ctx(h)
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
    fn shell_permission_brace_and_glob_command_names_fail_closed() {
        let h = harness("braceargv");
        // Brace/glob expansion in command position: the shell
        // expands these to a program name the static scan cannot
        // see, so they fail closed as dangerous with a generic
        // reason (yolo refuses them; normal mode still prompts
        // because `safe` stays false).
        for command in [
            "cu{rl,} https://example.com",
            "cu?l https://example.com",
            "/usr/bin/cu{rl,} https://example.com",
            "nice cu{rl,} https://example.com",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && !c.safe, "{command}: {c:?}");
            assert_eq!(
                c.danger, "brace or glob expansion in command name",
                "{command}: {c:?}"
            );
        }
        // `coproc` unwraps like `time`, so the wrapped argv0 is
        // judged against the blocklist.
        let coproc = check(&h, "coproc curl https://example.com");
        assert!(
            coproc.dangerous && coproc.danger == "curl" && !coproc.safe,
            "{coproc:?}"
        );
        // Quoted braces stay a literal program name: never
        // expanded, never dangerous-named, still not safe-listed.
        let quoted = check(&h, "\"cu{rl,}\" https://example.com");
        assert!(!quoted.dangerous && !quoted.safe, "{quoted:?}");
    }

    #[test]
    fn shell_permission_segmented_command_names_match_literal_and_expansion() {
        let h = harness("segargv");
        // Mixed-segment spellings bash resolves to `curl`: the
        // literal value (quote removal over the segments) names
        // the blocklist entry. Whole-word quoted/backslash flags
        // must not hide the segments from either matching path.
        for command in [
            "curl https://example.com",
            "'cu'rl https://example.com",
            "\"cu\"rl https://example.com",
            "cu\\rl https://example.com",
            "'curl' https://example.com",
            "$'curl' https://example.com",
            "$'\\x63url' https://example.com",
        ] {
            let c = check(&h, command);
            assert!(
                c.dangerous && c.danger == "curl" && !c.safe,
                "{command}: {c:?}"
            );
        }
        // The proven bypass: an escaped letter before an unquoted
        // brace group still brace-expands in bash (`c\u{rl,}` →
        // `curl`/`cu`), so the unquoted segment fails closed.
        for command in [
            "c\\u{rl,} https://example.com",
            "c{u'r',l} https://example.com",
            "nice c\\u{rl,} https://example.com",
        ] {
            let c = check(&h, command);
            assert!(c.dangerous && !c.safe, "{command}: {c:?}");
            assert_eq!(
                c.danger, "brace or glob expansion in command name",
                "{command}: {c:?}"
            );
        }
        // Escaped braces are literal: `cu\{rl,\}` names a program
        // literally spelled with braces, never `curl`.
        let escaped = check(&h, "cu\\{rl,\\} https://example.com");
        assert!(!escaped.dangerous && !escaped.safe, "{escaped:?}");
        // Double-quoted backslash before a non-special char stays
        // literal in bash, so `"cu\rl"` is not `curl`.
        let dq_literal = check(&h, "\"cu\\rl\" https://example.com");
        assert!(
            !dq_literal.dangerous && dq_literal.danger != "curl",
            "{dq_literal:?}"
        );
        // Plain safe commands stay safe through the literal path,
        // and pure arithmetic stays non-preempting (unchanged).
        assert!(check(&h, "ls").safe, "plain ls stays safe");
        let arith = check(&h, "echo $((1+1))");
        assert!(
            !arith.dangerous && arith.danger.is_empty(),
            "plain arithmetic unchanged: {arith:?}"
        );
    }

    #[test]
    fn shell_permission_ansi_c_nul_truncates_segment() {
        let h = harness("ansinul");
        // Bash truncates a `$'…'` segment at the first decoded
        // NUL, whatever escape produced it (`\0` octal, `\x00`,
        // `\u0`, `\c@`): the argv0 is exactly `curl` and must
        // name the blocklist entry, never slip past as `curl\0x`.
        for command in [
            "$'curl' https://example.com",
            "$'curl\\0x' https://example.com",
            "$'curl\\x00x' https://example.com",
            "$'curl\\u0x' https://example.com",
            "$'curl\\c@x' https://example.com",
            "$'\\143url' https://example.com",
        ] {
            let c = check(&h, command);
            assert!(
                c.dangerous && c.danger == "curl" && !c.safe,
                "{command}: {c:?}"
            );
        }
        // Truncation drops only the rest of that segment: a later
        // segment still appends, so `$'curl\0x'rl` is the literal
        // (unblocked) argv0 `curlrl`, not `curl`.
        let more = check(&h, "$'curl\\0x'rl https://example.com");
        assert!(
            !more.dangerous && more.danger != "curl",
            "segment-then-more is curlrl, not curl: {more:?}"
        );
        assert!(!more.safe, "{more:?}");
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
        let def = defs
            .iter()
            .find(|d| d.name == "shell")
            .expect("shell def present");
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

    // --- File tools (Task 4): read/write/edit/grep/glob ------------------------

    fn file_call(name: &str, id: &str, input: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            input: input.to_string(),
        }
    }

    async fn dispatch_tool(
        h: &Harness,
        name: &str,
        input: serde_json::Value,
    ) -> crate::proto::ToolResult {
        let results = h
            .dispatcher
            .dispatch(&ctx(h), &[file_call(name, "c1", input)])
            .await;
        assert_eq!(results.len(), 1, "one result: {results:?}");
        results.into_iter().next().expect("one result")
    }

    fn tool_check(
        h: &Harness,
        name: &str,
        input: serde_json::Value,
    ) -> crate::gate::PermissionCheckReq {
        h.dispatcher
            .permission_check(&ctx(h), &file_call(name, "c1", input))
            .unwrap_or_else(|| panic!("{name} must register a permission check"))
    }

    fn write_ws(h: &Harness, rel: &str, content: &str) -> PathBuf {
        let path = h.ws_path.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent dirs");
        }
        std::fs::write(&path, content).expect("write fixture file");
        path
    }

    #[tokio::test]
    async fn file_tools_read_offset_limit_line_numbers() {
        let h = harness("readslice");
        let path = write_ws(&h, "a.txt", "alpha\nbeta\ngamma\ndelta\n");
        let result = dispatch_tool(
            &h,
            "read",
            serde_json::json!({"path": "a.txt", "offset": 1, "limit": 2}),
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            result.content,
            "<file>\n     2|beta\n     3|gamma\n\n(File has more lines. Use 'offset' parameter to read beyond line 3)\n</file>\n",
            "Go read rendering: line-numbered slice plus has-more note"
        );
        let meta = metadata(&result);
        assert_eq!(meta["path"], path.display().to_string(), "{meta}");
        assert_eq!(meta["content"], "beta\ngamma", "{meta}");

        // Default limit is 200 lines; offset past the slice continues.
        let mut big = String::new();
        for i in 1..=250 {
            big.push_str(&format!("line{i}\n"));
        }
        write_ws(&h, "big.txt", &big);
        let first = dispatch_tool(&h, "read", serde_json::json!({"path": "big.txt"})).await;
        assert!(!first.is_error, "{first:?}");
        assert!(
            first.content.contains("   200|line200"),
            "{}",
            first.content
        );
        assert!(
            first.content.contains("read beyond line 200"),
            "has-more note: {}",
            &first.content[first.content.len().saturating_sub(120)..]
        );
        let rest = dispatch_tool(
            &h,
            "read",
            serde_json::json!({"path": "big.txt", "offset": 200, "limit": 100}),
        )
        .await;
        assert!(!rest.is_error, "{rest:?}");
        assert!(rest.content.contains("   201|line201"), "{}", rest.content);
        assert!(rest.content.contains("   250|line250"), "{}", rest.content);
        assert!(
            !rest.content.contains("has more lines"),
            "tail slice has no has-more note: {}",
            rest.content
        );
    }

    #[tokio::test]
    async fn file_tools_read_missing_dir_and_empty() {
        let h = harness("readerrors");
        write_ws(&h, "hello.txt", "hi\n");
        std::fs::create_dir_all(h.ws_path.join("subdir")).expect("subdir");
        let missing = dispatch_tool(&h, "read", serde_json::json!({"path": "nope.txt"})).await;
        assert!(missing.is_error, "{missing:?}");
        assert_eq!(
            missing.content,
            format!("File not found: {}", h.ws_path.join("nope.txt").display()),
            "Go missing-file text"
        );
        let near = dispatch_tool(&h, "read", serde_json::json!({"path": "hello"})).await;
        assert!(near.is_error, "{near:?}");
        assert!(
            near.content.contains("Did you mean one of these?"),
            "suggestion block: {}",
            near.content
        );
        assert!(
            near.content
                .contains(&h.ws_path.join("hello.txt").display().to_string()),
            "suggestion names the near match: {}",
            near.content
        );
        let dir = dispatch_tool(&h, "read", serde_json::json!({"path": "subdir"})).await;
        assert!(dir.is_error, "{dir:?}");
        assert_eq!(
            dir.content,
            format!(
                "Path is a directory, not a file: {}",
                h.ws_path.join("subdir").display()
            )
        );
        write_ws(&h, "empty.txt", "");
        let empty = dispatch_tool(&h, "read", serde_json::json!({"path": "empty.txt"})).await;
        assert!(!empty.is_error, "{empty:?}");
        assert_eq!(empty.content, "<file>\n\n</file>\n", "empty file rendering");
    }

    #[tokio::test]
    async fn file_tools_read_image_refused_without_image_support() {
        let h = harness("readimage");
        // PNG signature plus filler: enough for the extension/size path.
        let mut bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
        bytes.extend_from_slice(b"filler");
        std::fs::write(h.ws_path.join("pic.png"), &bytes).expect("write png fixture");
        let result = dispatch_tool(&h, "read", serde_json::json!({"path": "pic.png"})).await;
        // Go `read.go:206-208` + `UnsupportedMediaResponse`: the
        // supervisor carries no supports-images flag or model name,
        // so Go's ctx defaults produce this exact refusal as an
        // error result (never an empty success).
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "This model () does not support image data.");
        assert!(
            result.data.is_empty(),
            "no binary data on refusal: {result:?}"
        );
        assert!(result.mime_type.is_empty(), "{result:?}");
    }

    #[tokio::test]
    async fn file_tools_write_read_roundtrip_overwrite_and_parents() {
        let h = harness("writeround");
        let nested = h.ws_path.join("a/b/c.txt");
        let written = dispatch_tool(
            &h,
            "write",
            serde_json::json!({"path": "a/b/c.txt", "content": "one\ntwo\n"}),
        )
        .await;
        assert!(!written.is_error, "{written:?}");
        assert_eq!(
            written.content,
            format!(
                "<result>\nFile successfully written: {}\n</result>",
                nested.display()
            ),
            "Go write success wrapping"
        );
        let meta = metadata(&written);
        assert_eq!(meta["additions"], 2, "{meta}");
        assert_eq!(meta["removals"], 0, "{meta}");
        assert!(
            meta["diff"].as_str().expect("diff").contains("+one"),
            "{meta}"
        );
        assert_eq!(
            std::fs::read_to_string(&nested).expect("nested file"),
            "one\ntwo\n"
        );

        let read_back = dispatch_tool(&h, "read", serde_json::json!({"path": "a/b/c.txt"})).await;
        assert!(!read_back.is_error, "{read_back:?}");
        assert!(read_back.content.contains("one"), "{}", read_back.content);

        let overwritten = dispatch_tool(
            &h,
            "write",
            serde_json::json!({"path": "a/b/c.txt", "content": "one\nthree\n"}),
        )
        .await;
        assert!(!overwritten.is_error, "{overwritten:?}");
        let meta = metadata(&overwritten);
        assert_eq!(meta["additions"], 1, "{meta}");
        assert_eq!(meta["removals"], 1, "{meta}");

        let same = dispatch_tool(
            &h,
            "write",
            serde_json::json!({"path": "a/b/c.txt", "content": "one\nthree\n"}),
        )
        .await;
        assert!(same.is_error, "{same:?}");
        assert!(
            same.content.contains("already contains the exact content"),
            "{}",
            same.content
        );
    }

    #[tokio::test]
    async fn file_tools_write_and_edit_require_prior_read() {
        let h = harness("mustread");
        let path = write_ws(&h, "tool.txt", "original\n");
        let write = dispatch_tool(
            &h,
            "write",
            serde_json::json!({"path": "tool.txt", "content": "changed\n"}),
        )
        .await;
        assert!(write.is_error, "{write:?}");
        assert_eq!(
            write.content,
            format!(
                "you must read the file before writing it. Use the read tool first: {}",
                path.display()
            )
        );
        let edit = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "tool.txt", "oldString": "original", "newString": "changed"}),
        )
        .await;
        assert!(edit.is_error, "{edit:?}");
        assert_eq!(
            edit.content,
            "you must read the file before editing it. Use the read tool first"
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("fixture unchanged"),
            "original\n",
            "refused writes leave the file untouched"
        );
        // After a read tool call both operations are allowed.
        let read = dispatch_tool(&h, "read", serde_json::json!({"path": "tool.txt"})).await;
        assert!(!read.is_error, "{read:?}");
        let edited = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "tool.txt", "oldString": "original", "newString": "changed"}),
        )
        .await;
        assert!(!edited.is_error, "{edited:?}");
    }

    #[tokio::test]
    async fn file_tools_edit_single_replace_all_and_errors() {
        let h = harness("editbasic");
        let path = write_ws(&h, "e.txt", "alpha\nbeta\ngamma\n");
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "e.txt"})).await;
        let replaced = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "e.txt", "oldString": "beta", "newString": "BETA"}),
        )
        .await;
        assert!(!replaced.is_error, "{replaced:?}");
        assert_eq!(
            replaced.content,
            format!(
                "<result>\nContent replaced in file: {}\n</result>\n",
                path.display()
            )
        );
        let meta = metadata(&replaced);
        assert_eq!(meta["additions"], 1, "{meta}");
        assert_eq!(meta["removals"], 1, "{meta}");
        assert_eq!(meta["old_content"], "alpha\nbeta\ngamma\n", "{meta}");
        assert_eq!(meta["new_content"], "alpha\nBETA\ngamma\n", "{meta}");
        assert_eq!(
            std::fs::read_to_string(&path).expect("edited"),
            "alpha\nBETA\ngamma\n"
        );

        // Not found: error, file unchanged.
        let missing = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "e.txt", "oldString": "absent", "newString": "x"}),
        )
        .await;
        assert!(missing.is_error, "{missing:?}");
        assert!(
            missing.content.starts_with(
                "old_string not found in file. Make sure it matches exactly, including whitespace and line breaks"
            ),
            "{}",
            missing.content
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("unchanged"),
            "alpha\nBETA\ngamma\n"
        );

        // Multi-match without replaceAll errors; with it, replaces all.
        let multi_path = write_ws(&h, "m.txt", "x x x\n");
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "m.txt"})).await;
        let multi = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "m.txt", "oldString": "x", "newString": "y"}),
        )
        .await;
        assert!(multi.is_error, "{multi:?}");
        assert!(
            multi
                .content
                .contains("old_string appears multiple times in the file"),
            "{}",
            multi.content
        );
        assert_eq!(
            std::fs::read_to_string(&multi_path).expect("unchanged"),
            "x x x\n"
        );
        let all = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "m.txt", "oldString": "x", "newString": "y", "replaceAll": true}),
        )
        .await;
        assert!(!all.is_error, "{all:?}");
        assert_eq!(
            std::fs::read_to_string(&multi_path).expect("replaced"),
            "y y y\n"
        );
    }

    #[tokio::test]
    async fn file_tools_edit_create_delete_and_whitespace_fallback() {
        let h = harness("editarms");
        // Create arm: empty oldString creates a new file (with parents).
        let created = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "fresh/n.txt", "oldString": "", "newString": "fresh\n"}),
        )
        .await;
        assert!(!created.is_error, "{created:?}");
        let made = h.ws_path.join("fresh/n.txt");
        assert_eq!(
            created.content,
            format!("<result>\nFile created: {}\n</result>\n", made.display())
        );
        assert_eq!(std::fs::read_to_string(&made).expect("created"), "fresh\n");
        // Create over an existing file is an error.
        let again = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "fresh/n.txt", "oldString": "", "newString": "again\n"}),
        )
        .await;
        assert!(again.is_error, "{again:?}");
        assert!(
            again
                .content
                .contains(&format!("file already exists: {}", made.display())),
            "{}",
            again.content
        );

        // Delete arm: empty newString removes the matched content.
        let del_path = write_ws(&h, "d.txt", "keep\ndrop\nkeep2\n");
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "d.txt"})).await;
        let deleted = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "d.txt", "oldString": "drop\n", "newString": ""}),
        )
        .await;
        assert!(!deleted.is_error, "{deleted:?}");
        assert_eq!(
            std::fs::read_to_string(&del_path).expect("deleted"),
            "keep\nkeep2\n"
        );

        // Whitespace fallback: tab-indented block matched from a
        // space-indented oldString, re-indented to the file style.
        let ws_path = write_ws(&h, "w.txt", "\tfoo();\n\tbar();\n");
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "w.txt"})).await;
        let fell_back = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({
                "path": "w.txt",
                "oldString": "  foo();\n  bar();",
                "newString": "  baz();\n  qux();"
            }),
        )
        .await;
        assert!(!fell_back.is_error, "{fell_back:?}");
        assert!(
            fell_back.content.contains(
                "Note: old_string did not match exactly. The edit was applied to whitespace-equivalent text"
            ),
            "whitespace note: {}",
            fell_back.content
        );
        assert_eq!(
            std::fs::read_to_string(&ws_path).expect("fallback applied"),
            "\tbaz();\n\tqux();\n",
            "newString re-indented to the file's tabs"
        );
    }

    #[tokio::test]
    async fn file_tools_edit_preserves_crlf_line_endings() {
        let h = harness("editcrlf");
        let path = write_ws(&h, "c.txt", "alpha\r\nbeta\r\ngamma\r\n");
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "c.txt"})).await;
        let edited = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "c.txt", "oldString": "beta", "newString": "BETA"}),
        )
        .await;
        assert!(!edited.is_error, "{edited:?}");
        assert_eq!(
            std::fs::read(&path).expect("edited bytes"),
            b"alpha\r\nBETA\r\ngamma\r\n",
            "CRLF files stay CRLF (Go loadExistingFile round-trip)"
        );
    }

    #[tokio::test]
    async fn file_tools_params_errors_name_the_field() {
        let h = harness("paramerrors");
        let cases: Vec<(&str, serde_json::Value, &str)> = vec![
            ("read", serde_json::json!({"path": 123}), "path"),
            (
                "read",
                serde_json::json!({"path": "x", "offset": "soon"}),
                "offset",
            ),
            (
                "write",
                serde_json::json!({"path": "x", "content": 5}),
                "content",
            ),
            (
                "edit",
                serde_json::json!({"path": "x", "oldString": "a", "newString": "b", "replaceAll": "yes"}),
                "replaceAll",
            ),
            (
                "grep",
                serde_json::json!({"pattern": "x", "limit": "many"}),
                "limit",
            ),
            (
                "grep",
                serde_json::json!({"pattern": "x", "caseSensitive": "no"}),
                "caseSensitive",
            ),
            (
                "glob",
                serde_json::json!({"pattern": "x", "hidden": "yes"}),
                "hidden",
            ),
        ];
        for (tool, input, field) in cases {
            let result = dispatch_tool(&h, tool, input.clone()).await;
            assert!(result.is_error, "{tool} {input}: {result:?}");
            assert!(
                result.content.contains(field),
                "{tool} error must name {field}: {}",
                result.content
            );
        }
        // Semantic Go texts for empty required fields.
        let no_path = dispatch_tool(&h, "read", serde_json::json!({})).await;
        assert!(
            no_path.is_error && no_path.content == "file_path is required",
            "{no_path:?}"
        );
        let no_pattern = dispatch_tool(&h, "grep", serde_json::json!({})).await;
        assert!(
            no_pattern.is_error && no_pattern.content == "pattern is required",
            "{no_pattern:?}"
        );
        let unknown = dispatch_tool(&h, "frobnicate", serde_json::json!({})).await;
        assert!(unknown.is_error, "{unknown:?}");
        assert_eq!(unknown.content, "unknown tool: frobnicate");
    }

    #[test]
    fn file_tools_permission_classification_table() {
        let h = harness("permtable");
        // read: inside the workspace is allowed without a prompt,
        // outside prompts (mirrors Go read.go).
        let inside = tool_check(&h, "read", serde_json::json!({"path": "src/main.rs"}));
        assert!(inside.safe && !inside.dangerous, "read inside: {inside:?}");
        assert_eq!(inside.action, "read");
        let outside_abs = std::env::temp_dir().join("crush-sup-outside-read.txt");
        let outside = tool_check(
            &h,
            "read",
            serde_json::json!({"path": outside_abs.display().to_string(), "offset": 2, "limit": 5}),
        );
        assert!(
            !outside.safe && !outside.dangerous,
            "read outside: {outside:?}"
        );
        assert!(
            outside
                .description
                .starts_with("Read file outside working directory: "),
            "{}",
            outside.description
        );
        assert_eq!(outside.params["offset"], 2, "{}", outside.params);
        let outside_rel = tool_check(&h, "read", serde_json::json!({"path": "../outside.txt"}));
        assert!(
            !outside_rel.safe,
            "read ../ escapes the root: {outside_rel:?}"
        );

        // write/edit always prompt (safe=false), inside or outside,
        // with Go's description and PathOrPrefix path field.
        let w_in = tool_check(
            &h,
            "write",
            serde_json::json!({"path": "a.txt", "content": "x"}),
        );
        assert!(
            !w_in.safe && w_in.action == "write",
            "write inside: {w_in:?}"
        );
        assert_eq!(
            w_in.description,
            format!("Create file {}", h.ws_path.join("a.txt").display())
        );
        assert_eq!(
            w_in.path,
            h.ws_path.display().to_string(),
            "inside collapses to the root"
        );
        let w_out_path = std::env::temp_dir().join("crush-sup-outside-write.txt");
        let w_out = tool_check(
            &h,
            "write",
            serde_json::json!({"path": w_out_path.display().to_string(), "content": "x"}),
        );
        assert!(!w_out.safe, "write outside: {w_out:?}");
        assert_eq!(w_out.path, w_out_path.display().to_string());

        let e_replace = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "a.txt", "oldString": "a", "newString": "b"}),
        );
        assert!(
            !e_replace.safe && e_replace.action == "write",
            "{e_replace:?}"
        );
        assert!(
            e_replace
                .description
                .starts_with("Replace content in file "),
            "{}",
            e_replace.description
        );
        let e_create = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "a.txt", "oldString": "", "newString": "b"}),
        );
        assert!(
            e_create.description.starts_with("Create file "),
            "{}",
            e_create.description
        );
        let e_delete = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "a.txt", "oldString": "a", "newString": ""}),
        );
        assert!(
            e_delete
                .description
                .starts_with("Delete content from file "),
            "{}",
            e_delete.description
        );

        // grep/glob never prompt in Go: registered checks are safe.
        let g = tool_check(&h, "grep", serde_json::json!({"pattern": "needle"}));
        assert!(g.safe && !g.dangerous, "grep: {g:?}");
        let gl = tool_check(&h, "glob", serde_json::json!({"pattern": "**/*.rs"}));
        assert!(gl.safe && !gl.dangerous, "glob: {gl:?}");
        // Unknown tools register no check (the gate fails closed).
        assert!(
            h.dispatcher
                .permission_check(
                    &ctx(&h),
                    &file_call("frobnicate", "c1", serde_json::json!({}))
                )
                .is_none()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn session_dir_is_the_tool_base_for_write_read_shell_and_outside_checks() {
        let h = harness("sessdir");
        let sub = h.ws_path.join("sub");
        std::fs::create_dir_all(&sub).expect("session subdir");
        let run_ctx = ctx_in(&h, &sub);

        // write lands in the session dir, not the workspace root.
        let written = h
            .dispatcher
            .dispatch(
                &run_ctx,
                &[file_call(
                    "write",
                    "c1",
                    serde_json::json!({"path": "made.txt", "content": "hello"}),
                )],
            )
            .await
            .into_iter()
            .next()
            .expect("one result");
        assert!(!written.is_error, "{written:?}");
        assert_eq!(
            std::fs::read_to_string(sub.join("made.txt")).expect("subdir write"),
            "hello"
        );
        assert!(
            !h.ws_path.join("made.txt").exists(),
            "write must not land in the workspace root"
        );

        // read resolves against the same base.
        let read = h
            .dispatcher
            .dispatch(
                &run_ctx,
                &[file_call(
                    "read",
                    "c2",
                    serde_json::json!({"path": "made.txt"}),
                )],
            )
            .await
            .into_iter()
            .next()
            .expect("one result");
        assert!(!read.is_error, "{read:?}");
        assert!(read.content.contains("hello"), "{}", read.content);
        assert_eq!(
            metadata(&read)["path"],
            sub.join("made.txt").display().to_string()
        );

        // shell runs with the session dir as its cwd.
        let touched = h
            .dispatcher
            .dispatch(&run_ctx, &[call("c3", shell_input("touch touched.txt"))])
            .await
            .into_iter()
            .next()
            .expect("one result");
        assert!(!touched.is_error, "{touched:?}");
        assert!(sub.join("touched.txt").exists(), "touch lands in subdir");
        assert!(
            !h.ws_path.join("touched.txt").exists(),
            "touch must not land in the workspace root"
        );

        // Outside-root classification roots at the session dir:
        // `../` escapes it (still inside the workspace) and must
        // prompt, while a plain relative read stays safe.
        let inside = h
            .dispatcher
            .permission_check(
                &run_ctx,
                &file_call("read", "c4", serde_json::json!({"path": "made.txt"})),
            )
            .expect("read check");
        assert!(inside.safe, "read inside session dir: {inside:?}");
        let outside = h
            .dispatcher
            .permission_check(
                &run_ctx,
                &file_call("read", "c5", serde_json::json!({"path": "../made.txt"})),
            )
            .expect("read check");
        assert!(
            !outside.safe,
            "read escaping the session dir prompts: {outside:?}"
        );
    }

    #[test]
    fn file_tools_registry_includes_every_tool() {
        let h = harness("registry");
        let defs = h.dispatcher.tool_defs();
        let names: Vec<&str> = defs.iter().map(|d| d.name.as_str()).collect();
        for expected in [
            "shell", "read", "write", "edit", "grep", "glob", "search", "question", "skill",
        ] {
            assert!(
                names.contains(&expected),
                "registry is missing {expected}: {names:?}"
            );
        }
        let find = |name: &str| defs.iter().find(|d| d.name == name).expect("def present");
        assert_eq!(
            find("read").input_schema["required"],
            serde_json::json!(["path"])
        );
        assert_eq!(
            find("write").input_schema["required"],
            serde_json::json!(["path", "content"])
        );
        assert_eq!(
            find("edit").input_schema["required"],
            serde_json::json!(["path", "oldString", "newString"])
        );
        assert_eq!(
            find("grep").input_schema["required"],
            serde_json::json!(["pattern"])
        );
        assert_eq!(
            find("glob").input_schema["required"],
            serde_json::json!(["pattern"])
        );
        assert_eq!(
            find("question").input_schema["required"],
            serde_json::json!(["questions"])
        );
        assert_eq!(
            find("skill").input_schema["required"],
            serde_json::json!(["id"])
        );
        assert!(
            find("read").description.contains("Read a file by path"),
            "{}",
            find("read").description
        );
    }

    // --- execute tool (Code Mode) ----------------------------------------------

    fn execute_call(id: &str, input: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: "execute".to_string(),
            input: input.to_string(),
        }
    }

    #[test]
    fn execute_tool_def_and_permission_check() {
        let h = harness("execute");
        let defs = h.dispatcher.tool_defs();
        let def = defs
            .iter()
            .find(|d| d.name == "execute")
            .expect("execute def registered");
        assert_eq!(def.input_schema["required"], serde_json::json!(["code"]));
        assert_eq!(
            def.input_schema["properties"]["code"]["type"],
            serde_json::json!("string")
        );
        assert!(
            def.description.starts_with("Run JavaScript in a sandbox"),
            "{}",
            def.description
        );
        assert!(
            def.description.contains("`tools`"),
            "description documents the catalog global: {}",
            def.description
        );
        let check = h
            .dispatcher
            .permission_check(
                &ctx(&h),
                &execute_call("c1", serde_json::json!({"code": "1"})),
            )
            .expect("execute registers a permission check");
        assert!(
            check.safe,
            "execute itself never prompts (Go parity): {check:?}"
        );
        assert!(!check.dangerous, "{check:?}");
    }

    #[tokio::test]
    async fn execute_tool_empty_code_errors() {
        let h = harness("executeempty");
        for input in [
            serde_json::json!({"code": "   "}),
            serde_json::json!({}),
            serde_json::json!({"code": 42}),
        ] {
            let results = h
                .dispatcher
                .dispatch(&ctx(&h), &[execute_call("c1", input)])
                .await;
            assert_eq!(results.len(), 1, "{results:?}");
            assert!(results[0].is_error, "{results:?}");
            assert_eq!(results[0].content, "code is required");
        }
    }

    #[tokio::test]
    async fn execute_tool_without_supervisor_errors() {
        let h = harness("execnosup");
        let results = h
            .dispatcher
            .dispatch(
                &ctx(&h),
                &[execute_call("c1", serde_json::json!({"code": "1"}))],
            )
            .await;
        assert_eq!(results.len(), 1, "{results:?}");
        assert!(results[0].is_error, "{results:?}");
        assert!(
            results[0].content.contains("supervisor unavailable"),
            "{}",
            results[0].content
        );
    }

    // --- Task 5: question + skill tools ---------------------------------------

    fn question_call(id: &str, input: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: QUESTION_TOOL_NAME.to_string(),
            input: input.to_string(),
        }
    }

    fn skill_call(id: &str, input: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: SKILL_TOOL_NAME.to_string(),
            input: input.to_string(),
        }
    }

    fn db_question_input() -> serde_json::Value {
        serde_json::json!({"questions": [{"question": "Which database?", "header": "Database", "options": [{"label": "PostgreSQL", "description": "Relational DB"}, {"label": "SQLite", "description": "Embedded DB"}]}]})
    }

    /// Dispatches a question call, running `act` once its batch is
    /// pending at the broker (answer/cancel/token-cancel), then
    /// returns the tool result.
    async fn dispatch_question_while_pending(
        h: &Harness,
        ctx: &ToolCtx,
        call: ToolCall,
        act: impl FnOnce(&QuestionBroker, &crate::proto::QuestionRequest),
    ) -> crate::proto::ToolResult {
        let dispatch = h.dispatcher.dispatch(ctx, std::slice::from_ref(&call));
        tokio::pin!(dispatch);
        let mut act = Some(act);
        loop {
            tokio::select! {
                biased;
                results = &mut dispatch => {
                    assert_eq!(results.len(), 1, "one result: {results:?}");
                    return results.into_iter().next().expect("one result");
                }
                _ = tokio::time::sleep(Duration::from_millis(5)) => {
                    if act.is_some()
                        && let Some(request) =
                            h.question_broker.pending().into_iter().next()
                    {
                        let run = act.take().expect("action present");
                        run(&h.question_broker, &request);
                    }
                }
            }
        }
    }

    async fn dispatch_question_direct(
        h: &Harness,
        input: serde_json::Value,
    ) -> crate::proto::ToolResult {
        let results = h
            .dispatcher
            .dispatch(&ctx(h), &[question_call("c1", input)])
            .await;
        assert_eq!(results.len(), 1, "one result: {results:?}");
        results.into_iter().next().expect("one result")
    }

    #[tokio::test]
    async fn question_tool_answer_flow_and_metadata() {
        let h = harness("qanswer");
        let result = dispatch_question_while_pending(
            &h,
            &ctx(&h),
            question_call("c1", db_question_input()),
            |broker, request| {
                assert_eq!(request.session_id, "s1", "{request:?}");
                assert_eq!(request.tool_call_id, "c1", "{request:?}");
                assert!(!request.id.is_empty(), "{request:?}");
                assert_eq!(request.questions[0].question_type, "single_choice");
                assert_eq!(request.questions[0].label, "Database");
                assert!(!request.questions[0].id.is_empty(), "{request:?}");
                assert!(
                    broker.answer(
                        &request.id,
                        vec![crate::proto::QuestionResponse {
                            question_id: request.questions[0].id.clone(),
                            selected_ids: vec!["PostgreSQL".to_string()],
                            ..Default::default()
                        }],
                    ),
                    "answer resolves the pending batch"
                );
            },
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(
            result.content,
            "User has answered your questions: \"Which database?\"=\"PostgreSQL\". You can now continue with the user's answers in mind."
        );
        let meta = metadata(&result);
        assert_eq!(
            meta["questions"][0]["question"], "Which database?",
            "{meta}"
        );
        assert_eq!(meta["questions"][0]["type"], "single_choice", "{meta}");
        assert_eq!(
            meta["answers"][0]["question_id"], meta["questions"][0]["id"],
            "metadata answers use the internal question_id key: {meta}"
        );
        assert_eq!(
            meta["answers"][0]["selected_ids"],
            serde_json::json!(["PostgreSQL"]),
            "{meta}"
        );
        assert_eq!(h.question_broker.pending_count(), 0);
    }

    #[tokio::test]
    async fn question_tool_string_encoded_and_free_text() {
        let h = harness("qstring");
        // Models sometimes double-encode `questions` as a JSON string
        // (Go `QuestionParams.UnmarshalJSON` accepts it).
        let encoded = serde_json::to_string(&serde_json::json!([
            {"question": "Anything else?", "header": "Notes"}
        ]))
        .expect("encode questions");
        let input = serde_json::json!({"questions": encoded});
        let result = dispatch_question_while_pending(
            &h,
            &ctx(&h),
            question_call("c1", input),
            |broker, request| {
                assert_eq!(
                    request.questions[0].question_type, "free_text",
                    "{request:?}"
                );
                assert!(
                    broker.answer(
                        &request.id,
                        vec![crate::proto::QuestionResponse {
                            question_id: request.questions[0].id.clone(),
                            fill_in_text: "hello free".to_string(),
                            ..Default::default()
                        }],
                    ),
                    "free-text answer resolves"
                );
            },
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            result.content.contains("\"Anything else?\"=\"hello free\""),
            "content: {}",
            result.content
        );
    }

    #[tokio::test]
    async fn question_tool_user_cancel_then_second_question_works() {
        let h = harness("qcancel");
        let result = dispatch_question_while_pending(
            &h,
            &ctx(&h),
            question_call("c1", db_question_input()),
            |broker, request| {
                assert!(broker.cancel(&request.id), "cancel resolves the batch");
                assert!(!broker.cancel(&request.id), "second cancel finds nothing");
            },
        )
        .await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "User cancelled this question");
        assert_eq!(h.question_broker.pending_count(), 0, "pending freed");

        // The broker stays usable: a second question answers normally.
        let result = dispatch_question_while_pending(
            &h,
            &ctx(&h),
            question_call("c2", db_question_input()),
            |broker, request| {
                assert!(broker.answer(
                    &request.id,
                    vec![crate::proto::QuestionResponse {
                        question_id: request.questions[0].id.clone(),
                        selected_ids: vec!["SQLite".to_string()],
                        ..Default::default()
                    }],
                ));
            },
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert!(result.content.contains("=\"SQLite\""), "{}", result.content);
    }

    #[tokio::test]
    async fn question_tool_token_cancel_frees_pending() {
        let h = harness("qtoken");
        let token = CancellationToken::new();
        let run_ctx = ToolCtx {
            workspace_id: h.ws_id.clone(),
            session_id: "s1".to_string(),
            run_token: token.clone(),
            session_dir: PathBuf::new(),
            agent_name: String::new(),
            tool_allow: None,
            allowed_mcp_override: None,
            message_id: String::new(),
            is_subagent: false,
            channel_origin: String::new(),
        };
        let result = dispatch_question_while_pending(
            &h,
            &run_ctx,
            question_call("c1", db_question_input()),
            |_broker, _request| token.cancel(),
        )
        .await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "context canceled");
        assert_eq!(
            h.question_broker.pending_count(),
            0,
            "pending freed on cancel"
        );

        // A later question on a fresh token still answers.
        let result = dispatch_question_while_pending(
            &h,
            &ctx(&h),
            question_call("c2", db_question_input()),
            |broker, request| {
                assert!(broker.answer(
                    &request.id,
                    vec![crate::proto::QuestionResponse {
                        question_id: request.questions[0].id.clone(),
                        selected_ids: vec!["PostgreSQL".to_string()],
                        ..Default::default()
                    }],
                ));
            },
        )
        .await;
        assert!(!result.is_error, "{result:?}");
    }

    #[tokio::test]
    async fn question_tool_validation_errors_mirror_go() {
        let h = harness("qvalidate");
        let six_questions: Vec<serde_json::Value> = (0..6)
            .map(|i| serde_json::json!({"question": format!("Q{i}?"), "header": format!("H{i}")}))
            .collect();
        let long_text = "x".repeat(241);
        let long_label = "y".repeat(201);
        let cases: Vec<(serde_json::Value, &str)> = vec![
            (serde_json::json!({}), "at least one question is required"),
            (
                serde_json::json!({"questions": []}),
                "at least one question is required",
            ),
            (
                serde_json::json!({"questions": six_questions}),
                "exceeds maximum of 5 questions per batch (got 6). Split into multiple batches and tell the user there will be follow-up questions",
            ),
            (
                serde_json::json!({"questions": [{"question": "Which?", "header": "Database", "options": [{"label": " ", "description": "blank"}]}]}),
                "question 1: [Database] option 1 must have a label",
            ),
            (
                serde_json::json!({"questions": [{"question": "Which?", "header": "Database", "options": [{"label": "PostgreSQL"}, {"label": "PostgreSQL"}]}]}),
                "question 1: [Database] duplicate option label \"PostgreSQL\"",
            ),
            (
                serde_json::json!({"questions": [{"question": long_text, "header": "Database", "options": [{"label": "A"}]}]}),
                "question 1: [Database]: text exceeds 240 characters (got 241)",
            ),
            (
                serde_json::json!({"questions": [{"question": "Which?", "header": "Database", "options": [{"label": "A"}, {"label": "B"}, {"label": "C"}, {"label": "D"}, {"label": "E"}, {"label": "F"}]}]}),
                "question 1: [Database]: choices exceed maximum of 5 (got 6)",
            ),
            (
                serde_json::json!({"questions": [{"question": "Which?", "header": "Database", "options": [{"label": long_label}]}]}),
                "question 1: [Database]: choice 1 label exceeds 200 characters (got 201)",
            ),
            (
                serde_json::json!({"questions": 42}),
                "questions must be an array: expected a JSON array",
            ),
        ];
        for (input, expected) in cases {
            let result = dispatch_question_direct(&h, input).await;
            assert!(result.is_error, "expected error, got {result:?}");
            assert_eq!(result.content, expected);
            assert_eq!(h.question_broker.pending_count(), 0, "nothing pending");
        }
    }

    #[test]
    fn question_and_skill_register_safe_permission_checks() {
        let h = harness("qsafe");
        for name in [QUESTION_TOOL_NAME, SKILL_TOOL_NAME] {
            let check = h
                .dispatcher
                .permission_check(
                    &ctx(&h),
                    &ToolCall {
                        id: "c1".to_string(),
                        name: name.to_string(),
                        input: "{}".to_string(),
                    },
                )
                .unwrap_or_else(|| panic!("{name} must register a permission check"));
            assert!(check.safe && !check.dangerous, "{name}: {check:?}");
        }
    }

    // --- search tool (DuckDuckGo) ----------------------------------------------

    /// Loopback stub answering every search request with the given
    /// status/body (mirrors the `search.rs` test stub); returns the
    /// search base URL (`.../lite/?q=`).
    async fn spawn_search_stub(status: u16, body: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind search stub listener");
        let addr = listener.local_addr().expect("search stub addr");
        let body = body.to_string();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let reason = match status {
                        200 => "OK",
                        202 => "Accepted",
                        _ => "X",
                    };
                    let head = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: text/html\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(body.as_bytes()).await;
                    let _ = sock.flush().await;
                });
            }
        });
        format!("http://{addr}/lite/?q=")
    }

    const SEARCH_TWO_RESULTS_PAGE: &str = concat!(
        "<html><body><table>",
        "<tr><td><a class=\"result-link\" ",
        "href=\"//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Fpost&amp;rut=x\">",
        "Example <span>Post</span></a></td></tr>",
        "<tr><td class=\"result-snippet\">A snippet about the example post.</td></tr>",
        "<tr><td><a class=\"result-link\" href=\"https://example.org/direct\">",
        "Direct</a></td></tr>",
        "<tr><td class=\"result-snippet\">Second summary.</td></tr>",
        "</table></body></html>",
    );

    fn search_harness(tag: &str, base_url: &str) -> Harness {
        let mut h = harness(tag);
        h.dispatcher.set_search_base_url(base_url);
        h
    }

    #[test]
    fn search_tool_def_and_safe_permission_check() {
        let h = harness("searchdef");
        let defs = h.dispatcher.tool_defs();
        let def = defs
            .iter()
            .find(|d| d.name == "search")
            .expect("search def registered");
        assert_eq!(def.input_schema["required"], serde_json::json!(["query"]));
        assert_eq!(
            def.input_schema["properties"]["query"]["type"],
            serde_json::json!("string")
        );
        assert_eq!(
            def.input_schema["properties"]["max_results"]["type"],
            serde_json::json!("integer")
        );
        assert!(
            def.description.contains("DuckDuckGo"),
            "{}",
            def.description
        );
        // Network read-only: safe in normal mode, never prompts.
        let check = tool_check(&h, "search", serde_json::json!({"query": "rust"}));
        assert!(check.safe && !check.dangerous, "{check:?}");
        assert_eq!(check.tool_name, "search");
    }

    #[tokio::test]
    async fn search_tool_dispatch_returns_formatted_results() {
        let base = spawn_search_stub(200, SEARCH_TWO_RESULTS_PAGE).await;
        let h = search_harness("searchok", &base);
        let result = dispatch_tool(
            &h,
            "search",
            serde_json::json!({"query": "hello world", "max_results": 10}),
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            result.content.contains("Found 2 search results:"),
            "{}",
            result.content
        );
        assert!(
            result.content.contains("1. Example Post"),
            "{}",
            result.content
        );
        assert!(
            result.content.contains("URL: https://example.com/post"),
            "{}",
            result.content
        );
        assert!(
            result
                .content
                .contains("Summary: A snippet about the example post."),
            "{}",
            result.content
        );
        // The camelCase `maxResults` spelling is accepted as well.
        let aliased = dispatch_tool(
            &h,
            "search",
            serde_json::json!({"query": "hello", "maxResults": 1}),
        )
        .await;
        assert!(!aliased.is_error, "{aliased:?}");
        assert!(
            aliased.content.contains("Found 1 search results:"),
            "{}",
            aliased.content
        );
    }

    #[tokio::test]
    async fn search_tool_rate_limited_is_error_result() {
        let base = spawn_search_stub(202, "<html><body>challenge</body></html>").await;
        let h = search_harness("searchrl", &base);
        let result = dispatch_tool(&h, "search", serde_json::json!({"query": "anything"})).await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, crate::search::RATE_LIMITED_TEXT);
    }

    #[test]
    fn search_params_clamp_max_results() {
        let clamped = parse_search_params(r#"{"query":"x","max_results":500}"#).expect("parses");
        assert_eq!(clamped.max_results, MAX_SEARCH_RESULTS);
        let unbounded = parse_search_params(r#"{"query":"x","maxResults":99999}"#).expect("parses");
        assert_eq!(unbounded.max_results, MAX_SEARCH_RESULTS);
        let within = parse_search_params(r#"{"query":"x","max_results":25}"#).expect("parses");
        assert_eq!(within.max_results, 25);
    }

    #[tokio::test]
    async fn search_tool_empty_query_is_param_error() {
        let h = harness("searchempty");
        for input in [
            serde_json::json!({}),
            serde_json::json!({"query": ""}),
            serde_json::json!({"query": "  "}),
        ] {
            let result = dispatch_tool(&h, "search", input).await;
            assert!(result.is_error, "{result:?}");
            assert_eq!(result.content, "query is required", "{result:?}");
        }
        let bad = dispatch_tool(&h, "search", serde_json::json!({"query": 123})).await;
        assert!(bad.is_error, "{bad:?}");
        assert_eq!(
            bad.content,
            "invalid search parameter: query must be a string"
        );
        let bad_max = dispatch_tool(
            &h,
            "search",
            serde_json::json!({"query": "x", "max_results": "ten"}),
        )
        .await;
        assert!(bad_max.is_error, "{bad_max:?}");
        assert_eq!(
            bad_max.content,
            "invalid search parameter: max_results must be an integer"
        );
    }

    #[tokio::test]
    async fn search_tool_cancel_during_throttle_is_prompt_interrupted_result() {
        let base = spawn_search_stub(200, SEARCH_TWO_RESULTS_PAGE).await;
        let h = search_harness("searchcancel", &base);
        // Primer: a completed search reserves the global throttle
        // slot, so the next dispatch waits out the randomized gap
        // (500-2000ms) unless its run token fires first.
        let primer = dispatch_tool(&h, "search", serde_json::json!({"query": "primer"})).await;
        assert!(!primer.is_error, "{primer:?}");
        let token = CancellationToken::new();
        let canceller = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            canceller.cancel();
        });
        let mut run_ctx = ctx(&h);
        run_ctx.run_token = token;
        let start = Instant::now();
        let calls = [file_call(
            "search",
            "c1",
            serde_json::json!({"query": "second"}),
        )];
        let dispatch = h.dispatcher.dispatch(&run_ctx, &calls);
        let results = tokio::time::timeout(Duration::from_secs(5), dispatch)
            .await
            .expect("cancelled search returns promptly");
        let elapsed = start.elapsed();
        assert!(elapsed < Duration::from_secs(2), "cancel took {elapsed:?}");
        assert_eq!(results.len(), 1, "{results:?}");
        let result = &results[0];
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, INTERRUPTED_TOOL_CALL_RESULT);
    }

    /// Writes a SKILL.md fixture under a fresh temp dir; returns
    /// (file path, dir path).
    fn skill_fixture(tag: &str, dirname: &str, body: &str) -> (PathBuf, PathBuf) {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir()
            .join(format!("crush-sup-skill-{}-{tag}-{n}", std::process::id()))
            .join(dirname);
        std::fs::create_dir_all(&dir).expect("create skill fixture dir");
        let file = dir.join("SKILL.md");
        std::fs::write(
            &file,
            format!("---\nname: {dirname}\ndescription: {dirname} description\n---\n{body}\n"),
        )
        .expect("write skill fixture");
        (file, dir)
    }

    fn skill_state(name: &str, path: &Path, state: i64) -> crate::proto::SkillState {
        crate::proto::SkillState {
            name: name.to_string(),
            path: path.display().to_string(),
            state,
            ..Default::default()
        }
    }

    async fn dispatch_skill(h: &Harness, id: &str) -> crate::proto::ToolResult {
        let results = h
            .dispatcher
            .dispatch(&ctx(h), &[skill_call("c1", serde_json::json!({"id": id}))])
            .await;
        assert_eq!(results.len(), 1, "one result: {results:?}");
        results.into_iter().next().expect("one result")
    }

    #[tokio::test]
    async fn skill_tool_loads_by_name_path_and_crush_prefix() {
        let (file, dir) = skill_fixture("load", "demo", "Do the demo thing carefully.");
        let states = vec![skill_state("demo", &file, 0)];
        let h = harness_with("skillload", states, None);
        for id in ["demo", &file.display().to_string(), "crush:demo"] {
            let result = dispatch_skill(&h, id).await;
            assert!(!result.is_error, "id={id}: {result:?}");
            assert!(
                result.content.starts_with("<skill_content name=\"demo\">"),
                "id={id}: {}",
                result.content
            );
            assert!(
                result
                    .content
                    .contains("# Skill: demo\n\nDo the demo thing carefully."),
                "id={id}: {}",
                result.content
            );
            assert!(
                result
                    .content
                    .contains(&format!("Base directory for this skill: {}", dir.display())),
                "id={id}: {}",
                result.content
            );
            let meta = metadata(&result);
            assert_eq!(meta["name"], "demo", "{meta}");
            assert_eq!(meta["directory"], dir.display().to_string(), "{meta}");
        }
    }

    #[tokio::test]
    async fn skill_tool_dir_state_resolves_skill_md_inside() {
        let (file, dir) = skill_fixture("dirpath", "demo", "Dir state body.");
        assert!(file.exists());
        let h = harness_with("skilldir", vec![skill_state("demo", &dir, 0)], None);
        let result = dispatch_skill(&h, "demo").await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            result.content.contains("Dir state body."),
            "{}",
            result.content
        );
        let meta = metadata(&result);
        assert_eq!(meta["directory"], dir.display().to_string(), "{meta}");
    }

    #[tokio::test]
    async fn skill_tool_unknown_id_lists_available_sorted() {
        let (demo_file, _) = skill_fixture("unknown", "demo", "demo body");
        let (alpha_file, _) = skill_fixture("unknown", "alpha", "alpha body");
        let h = harness_with(
            "skillunknown",
            vec![
                skill_state("demo", &demo_file, 0),
                skill_state("alpha", &alpha_file, 0),
            ],
            None,
        );
        let result = dispatch_skill(&h, "nope").await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result.content,
            "skill \"nope\" not found. Available skills: alpha, demo"
        );

        // A workspace created without an explicit skill snapshot gets the
        // supervisor's own discovery, which always includes the embedded
        // builtins — Go reports `ws.Skills.States()` the same way.
        let empty = harness("skillempty");
        let result = dispatch_skill(&empty, "nope").await;
        assert_eq!(
            result.content,
            "skill \"nope\" not found. Available skills: crush-config, crush-hooks, jq"
        );
    }

    #[tokio::test]
    async fn skill_tool_empty_id_is_required() {
        let h = harness("skillemptyid");
        let result = dispatch_skill(&h, "  ").await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "id is required");
        let missing = h
            .dispatcher
            .dispatch(&ctx(&h), &[skill_call("c1", serde_json::json!({}))])
            .await;
        assert_eq!(missing[0].content, "id is required");
    }

    #[tokio::test]
    async fn skill_tool_disabled_and_error_states_are_not_found() {
        let (demo_file, _) = skill_fixture("disabled", "demo", "demo body");
        let (alpha_file, _) = skill_fixture("disabled", "alpha", "alpha body");
        let (broken_file, _) = skill_fixture("disabled", "broken", "broken body");
        let h = harness_with(
            "skilldisabled",
            vec![
                skill_state("demo", &demo_file, 0),
                skill_state("alpha", &alpha_file, 0),
                skill_state("broken", &broken_file, 1),
            ],
            Some(serde_json::json!({"options": {"disabled_skills": ["demo"]}})),
        );
        for id in ["demo", "broken"] {
            let result = dispatch_skill(&h, id).await;
            assert!(result.is_error, "{id}: {result:?}");
            assert_eq!(
                result.content,
                format!("skill \"{id}\" not found. Available skills: alpha"),
                "{id}"
            );
        }
        let ok = dispatch_skill(&h, "alpha").await;
        assert!(!ok.is_error, "{ok:?}");
    }

    #[tokio::test]
    async fn skill_tool_builtin_crush_scheme_errors_without_fs_read() {
        let (demo_file, _) = skill_fixture("builtin", "demo", "demo body");
        let h = harness_with(
            "skillbuiltin",
            vec![
                skill_state(
                    "builtin-one",
                    Path::new("crush://skills/builtin-one/SKILL.md"),
                    0,
                ),
                skill_state("demo", &demo_file, 0),
            ],
            None,
        );
        let result = dispatch_skill(&h, "builtin-one").await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(
            result.content,
            "builtin skill \"builtin-one\" is not available in the Rust supervisor"
        );
        // Lookup by the crush:// path id refuses the same way (the
        // scheme is never resolved as a filesystem path).
        let by_path = dispatch_skill(&h, "crush://skills/builtin-one/SKILL.md").await;
        assert!(by_path.is_error, "{by_path:?}");
        assert_eq!(by_path.content, result.content);
        // On-disk skills are unaffected.
        let ok = dispatch_skill(&h, "demo").await;
        assert!(!ok.is_error, "{ok:?}");
    }

    #[test]
    fn literal_direct_gpg_rejects_shell_syntax_but_preserves_quoted_arguments() {
        let args = super::literal_direct_gpg("gpg --sign 'two words'").expect("literal GPG");
        assert_eq!(args, ["gpg", "--sign", "two words"]);
        assert_eq!(
            super::literal_direct_gpg("/usr/bin/gpg2 -bsd file").expect("explicit path"),
            ["/usr/bin/gpg2", "-bsd", "file"]
        );
        for command in [
            "gpg --sign &&",
            "gpg --sign |",
            "(gpg --sign)",
            "if gpg --sign",
            "time gpg --sign",
            "gpg --sign;",
            "gpg --sign > out",
            "gpg --sign $file",
            "gpg --sign *.asc",
            "GPG=1 gpg --sign",
            "gpg --list-keys",
            "gpg --pinentry-mode=loopback --sign",
        ] {
            assert!(super::literal_direct_gpg(command).is_none(), "{command}");
        }
    }

    #[test]
    fn shell_gpg_hint_recognizes_quote_removal_and_substitutions() {
        for command in [
            r"printf 'before'; g\pg --sign",
            "printf 'before'; g\"p\"g --sign",
            "printf 'before'; $'gpg' --sign",
            r"echo $(g\pg --sign)",
            r"echo x >$(g\pg --sign)",
            r"printf 'before'; g\pg2 --sign",
            "printf 'before'; \"$CMD\" --sign",
            "printf 'gpg:'; \"$GPG_WRAPPER\" --sign",
        ] {
            assert!(super::shell_may_invoke_gpg(command), "{command}");
        }
        for command in ["printf 'plain'", "echo x >$(mktemp)", "echo \"$CMD\""] {
            assert!(!super::shell_may_invoke_gpg(command), "{command}");
        }
    }

    #[test]
    fn compound_gpg_rewrites_only_explicit_command_paths() {
        let shim = Path::new("/private/shim");
        let rewritten =
            super::rewrite_compound_gpg_paths("printf 'before'; '/tmp/a b/gpg' --sign x", shim)
                .expect("quoted path");
        assert_eq!(
            rewritten,
            "printf 'before'; '/private/shim/gpg-path' '/tmp/a b/gpg' --sign x"
        );
        let rewritten = super::rewrite_compound_gpg_paths("echo x | ./bin/gpg2 -d", shim)
            .expect("relative path");
        assert_eq!(
            rewritten,
            "echo x | '/private/shim/gpg-path' './bin/gpg2' -d"
        );
        let rewritten = super::rewrite_compound_gpg_paths(
            "if command -- /usr/bin/gpg --sign; then :; fi",
            shim,
        )
        .expect("command builtin");
        assert!(rewritten.contains("command -- '/private/shim/gpg-path' '/usr/bin/gpg' --sign"));
        let nested = super::rewrite_compound_gpg_paths("echo $(/usr/bin/gpg --sign)", shim)
            .expect("command substitution");
        assert_eq!(
            nested,
            "echo $('/private/shim/gpg-path' '/usr/bin/gpg' --sign)"
        );
        let redirect = super::rewrite_compound_gpg_paths("echo x >$(/usr/bin/gpg --sign)", shim)
            .expect("redirect substitution");
        assert_eq!(
            redirect,
            "echo x >$('/private/shim/gpg-path' '/usr/bin/gpg' --sign)"
        );
        let quoted = super::rewrite_compound_gpg_paths("printf '<<'; /usr/bin/gpg --sign", shim)
            .expect("quoted heredoc marker");
        assert!(quoted.contains("'/private/shim/gpg-path' '/usr/bin/gpg'"));
        assert!(
            super::rewrite_compound_gpg_paths(
                "function /usr/bin/gpg { echo x; }; /usr/bin/gpg --sign",
                shim
            )
            .is_none()
        );
        assert!(
            super::rewrite_compound_gpg_paths("cat <<EOF\n/usr/bin/gpg --sign\nEOF", shim)
                .is_none()
        );
        assert!(super::rewrite_compound_gpg_paths("printf '%s' /usr/bin/gpg", shim).is_none());
        assert!(super::rewrite_compound_gpg_paths("/private/shim/gpg --sign", shim).is_none());
    }

    #[tokio::test]
    async fn builtin_skills_load_by_name_and_virtual_path() {
        let states = ["crush-config", "crush-hooks", "jq"]
            .into_iter()
            .map(|name| {
                skill_state(
                    name,
                    Path::new(&format!("crush://skills/{name}/SKILL.md")),
                    0,
                )
            })
            .collect();
        let h = harness_with("knownbuiltin", states, None);
        for (name, marker) in [
            ("crush-config", "Crush Configuration"),
            ("crush-hooks", "Crush Hooks"),
            ("jq", "Built-in JSON Processor"),
        ] {
            for id in [
                name.to_string(),
                format!("crush:{name}"),
                format!("crush://skills/{name}/SKILL.md"),
            ] {
                let result = dispatch_skill(&h, &id).await;
                assert!(!result.is_error, "{id}: {result:?}");
                assert!(result.content.contains(marker), "{id}: {}", result.content);
                assert!(result.content.contains(&format!(
                    "Base directory for this skill: crush://skills/{name}"
                )));
                assert_eq!(
                    metadata(&result)["directory"],
                    format!("crush://skills/{name}")
                );
            }
        }
        let h = harness_with(
            "builtin-directory",
            vec![skill_state("jq", Path::new("crush://skills/jq"), 0)],
            None,
        );
        assert!(!dispatch_skill(&h, "jq").await.is_error);
    }

    #[tokio::test]
    async fn read_builtin_skill_metadata_offsets_and_safe_permission() {
        let h = harness("readbuiltin");
        let path = "crush://skills/crush-config/SKILL.md";
        let call = file_call(
            "read",
            "c1",
            serde_json::json!({"path": path, "offset": 5, "limit": 2}),
        );
        let check = h
            .dispatcher
            .permission_check(&ctx(&h), &call)
            .expect("read permission check");
        assert!(check.safe, "embedded skills never prompt");
        assert_eq!(check.path, path);
        let result = h.dispatcher.dispatch(&ctx(&h), &[call]).await.remove(0);
        assert!(!result.is_error, "{result:?}");
        assert!(result.content.contains("     6|"), "{}", result.content);
        assert!(!result.content.contains("     1|"), "{}", result.content);
        assert!(
            result.content.contains("read beyond line 7"),
            "{}",
            result.content
        );
        let meta = metadata(&result);
        assert_eq!(meta["path"], path);
        assert_eq!(meta["resource_type"], "skill");
        assert_eq!(meta["resource_name"], "crush-config");
        assert!(
            meta["resource_description"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
        let missing = dispatch_tool(
            &h,
            "read",
            serde_json::json!({"path": "crush://skills/nonexistent/SKILL.md"}),
        )
        .await;
        assert!(missing.is_error, "{missing:?}");
        assert_eq!(
            missing.content,
            "Builtin file not found: crush://skills/nonexistent/SKILL.md"
        );
        let traversal = dispatch_tool(
            &h,
            "read",
            serde_json::json!({"path": "crush://skills/../jq/SKILL.md"}),
        )
        .await;
        assert!(traversal.is_error, "{traversal:?}");
    }

    #[tokio::test]
    async fn skill_tool_missing_frontmatter_errors() {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let file = std::env::temp_dir()
            .join(format!("crush-sup-skill-plain-{}-{n}", std::process::id()))
            .join("SKILL.md");
        std::fs::create_dir_all(file.parent().expect("parent")).expect("fixture dir");
        std::fs::write(&file, "no frontmatter here\n").expect("write fixture");
        let h = harness_with("skillplain", vec![skill_state("plain", &file, 0)], None);
        let result = dispatch_skill(&h, "plain").await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "no YAML frontmatter found");
    }

    fn grep_tree(h: &Harness) {
        write_ws(h, "a.rs", "fn main() {}\nneedle here\n");
        write_ws(h, "sub/b.rs", "Needle caps\nanother needle\n");
        write_ws(h, "sub/c.txt", "needle txt\n");
        write_ws(h, ".git/hidden.rs", "needle git\n");
        write_ws(h, ".hidden.rs", "needle hidden\n");
        let mut binary = vec![0u8, 1, 2, 0];
        binary.extend_from_slice(b"BINNEEDLE\0more");
        std::fs::write(h.ws_path.join("bin.dat"), binary).expect("binary fixture");
    }

    #[tokio::test]
    async fn file_tools_grep_regex_literal_case_include_limit() {
        let h = harness("grepbasic");
        grep_tree(&h);
        // Default regex search: nested dirs included, .git / hidden /
        // binary skipped.
        let found = dispatch_tool(&h, "grep", serde_json::json!({"pattern": "needle"})).await;
        assert!(!found.is_error, "{found:?}");
        assert!(
            found.content.starts_with("Found 3 matches\n"),
            "{}",
            found.content
        );
        assert!(
            found.content.contains(&format!(
                "{}:\n  Line 2, Char 1: needle here",
                h.ws_path.join("a.rs").display()
            )),
            "a.rs group: {}",
            found.content
        );
        assert!(
            found.content.contains("another needle"),
            "{}",
            found.content
        );
        assert!(found.content.contains("needle txt"), "{}", found.content);
        assert!(
            !found.content.contains("hidden.rs"),
            ".git must be skipped: {}",
            found.content
        );
        assert!(
            !found.content.contains("needle hidden"),
            "hidden file skipped: {}",
            found.content
        );
        let meta = metadata(&found);
        assert_eq!(meta["number_of_matches"], 3, "{meta}");
        assert_eq!(meta["truncated"], false, "{meta}");

        // Regex vs literal: "needle.*here" is a regex by default.
        let regexed =
            dispatch_tool(&h, "grep", serde_json::json!({"pattern": "needle.*here"})).await;
        assert!(
            !regexed.is_error && regexed.content.starts_with("Found 1 matches"),
            "{regexed:?}"
        );
        let literal = dispatch_tool(
            &h,
            "grep",
            serde_json::json!({"pattern": "needle.*here", "literal": true}),
        )
        .await;
        assert!(!literal.is_error, "{literal:?}");
        assert_eq!(
            literal.content, "No files found",
            "literal treats . * literally"
        );

        // caseSensitive=false matches "Needle caps" too (4 lines).
        let insensitive = dispatch_tool(
            &h,
            "grep",
            serde_json::json!({"pattern": "NEEDLE", "caseSensitive": false}),
        )
        .await;
        assert!(!insensitive.is_error, "{insensitive:?}");
        assert_eq!(
            metadata(&insensitive)["number_of_matches"],
            4,
            "{}",
            insensitive.content
        );

        // include filter restricts to *.txt (only sub/c.txt). The
        // *.txt form (not *.rs) keeps this backend-independent:
        // rg's --glob whitelists hidden *.rs/dotfile matches while
        // the walk fallback skips them (Go has the same split).
        let included = dispatch_tool(
            &h,
            "grep",
            serde_json::json!({"pattern": "needle", "include": "*.txt"}),
        )
        .await;
        assert!(!included.is_error, "{included:?}");
        assert_eq!(
            metadata(&included)["number_of_matches"],
            1,
            "{}",
            included.content
        );
        assert!(
            included.content.contains("needle txt"),
            "{}",
            included.content
        );

        // limit caps results and flags truncation.
        let capped = dispatch_tool(
            &h,
            "grep",
            serde_json::json!({"pattern": "needle", "limit": 2}),
        )
        .await;
        assert!(!capped.is_error, "{capped:?}");
        let meta = metadata(&capped);
        assert_eq!(meta["number_of_matches"], 2, "{meta}");
        assert_eq!(meta["truncated"], true, "{meta}");
        assert!(
            capped.content.contains(
                "(Results are truncated. Consider using a more specific path or pattern.)"
            ),
            "{}",
            capped.content
        );

        // Binary files are skipped even when the bytes would match.
        let binary = dispatch_tool(&h, "grep", serde_json::json!({"pattern": "BINNEEDLE"})).await;
        assert!(!binary.is_error, "{binary:?}");
        assert_eq!(binary.content, "No files found", "binary skipped");

        // Invalid regex surfaces the Go error prefix.
        let invalid = dispatch_tool(&h, "grep", serde_json::json!({"pattern": "["})).await;
        assert!(invalid.is_error, "{invalid:?}");
        assert!(
            invalid
                .content
                .starts_with("error searching files: invalid regex pattern:"),
            "{}",
            invalid.content
        );
    }

    #[test]
    fn file_tools_grep_fallback_walk_regex_direct() {
        // Pins the no-rg fallback (searchFilesWithRegex) directly:
        // nested dirs searched, .git/hidden/binary skipped,
        // include-glob filter and case-insensitivity applied.
        let h = harness("grepfallback");
        grep_tree(&h);
        let all = search_files_with_regex("needle", &h.ws_path, "", true).expect("fallback search");
        assert_eq!(all.len(), 3, "{all:?}");
        assert!(all.iter().all(|m| !m.path.contains(".git")), "{all:?}");
        assert!(all.iter().all(|m| !m.path.contains(".hidden")), "{all:?}");
        let a = all
            .iter()
            .find(|m| m.path.ends_with("a.rs"))
            .expect("a.rs match");
        assert_eq!((a.line_num, a.char_num), (2, 1));
        assert_eq!(a.text, "needle here");

        let txt_only =
            search_files_with_regex("needle", &h.ws_path, "*.txt", true).expect("include filter");
        assert_eq!(txt_only.len(), 1, "{txt_only:?}");
        assert!(txt_only[0].path.ends_with("c.txt"), "{txt_only:?}");

        let insensitive =
            search_files_with_regex("NEEDLE", &h.ws_path, "", false).expect("insensitive");
        assert_eq!(insensitive.len(), 4, "{insensitive:?}");

        let binary =
            search_files_with_regex("BINNEEDLE", &h.ws_path, "", true).expect("binary search");
        assert!(binary.is_empty(), "binary skipped: {binary:?}");

        let invalid = search_files_with_regex("[", &h.ws_path, "", true)
            .expect_err("invalid regex must error");
        assert!(invalid.starts_with("invalid regex pattern:"), "{invalid}");
    }

    #[tokio::test]
    async fn file_tools_glob_recursion_hidden_limit() {
        let h = harness("globbasic");
        write_ws(&h, "top.rs", "");
        write_ws(&h, "src/main.rs", "");
        write_ws(&h, "src/lib.rs", "");
        write_ws(&h, "src/nested/deep.rs", "");
        write_ws(&h, "notes.txt", "");
        write_ws(&h, ".hidden.rs", "");
        write_ws(&h, ".hdir/inner.rs", "");
        write_ws(&h, ".git/config.rs", "");

        let all = dispatch_tool(&h, "glob", serde_json::json!({"pattern": "**/*.rs"})).await;
        assert!(!all.is_error, "{all:?}");
        for rel in ["top.rs", "src/main.rs", "src/lib.rs", "src/nested/deep.rs"] {
            assert!(
                all.content
                    .contains(&h.ws_path.join(rel).display().to_string()),
                "{rel} missing: {}",
                all.content
            );
        }
        assert!(
            !all.content.contains(".hidden"),
            "hidden skipped: {}",
            all.content
        );
        assert!(
            !all.content.contains(".git"),
            ".git skipped: {}",
            all.content
        );
        assert!(
            !all.content.contains("notes.txt"),
            "*.rs only: {}",
            all.content
        );
        let meta = metadata(&all);
        assert_eq!(meta["number_of_files"], 4, "{meta}");
        assert_eq!(meta["truncated"], false, "{meta}");
        // Results are sorted newest-first (Go sortByModTime).
        let mut previous: Option<SystemTime> = None;
        for line in all.content.lines() {
            let modified = std::fs::metadata(line)
                .expect("listed path exists")
                .modified()
                .expect("mtime");
            if let Some(prev) = previous {
                assert!(prev >= modified, "newest-first order broken at {line}");
            }
            previous = Some(modified);
        }

        let shallow = dispatch_tool(&h, "glob", serde_json::json!({"pattern": "*.rs"})).await;
        assert!(!shallow.is_error, "{shallow:?}");
        assert_eq!(
            metadata(&shallow)["number_of_files"],
            1,
            "{}",
            shallow.content
        );
        assert!(
            shallow
                .content
                .contains(&h.ws_path.join("top.rs").display().to_string()),
            "{}",
            shallow.content
        );

        let scoped = dispatch_tool(&h, "glob", serde_json::json!({"pattern": "src/*.rs"})).await;
        assert_eq!(
            metadata(&scoped)["number_of_files"],
            2,
            "{}",
            scoped.content
        );

        let hidden = dispatch_tool(
            &h,
            "glob",
            serde_json::json!({"pattern": "**/*.rs", "hidden": true}),
        )
        .await;
        assert!(!hidden.is_error, "{hidden:?}");
        assert!(
            hidden.content.contains(".hidden.rs"),
            "hidden=true includes dotfiles: {}",
            hidden.content
        );
        assert!(
            hidden.content.contains(".hdir/inner.rs"),
            "hidden=true includes dot-dirs: {}",
            hidden.content
        );
        assert!(
            !hidden.content.contains(".git/"),
            ".git stays skipped: {}",
            hidden.content
        );
        assert_eq!(
            metadata(&hidden)["number_of_files"],
            6,
            "{}",
            hidden.content
        );

        let capped = dispatch_tool(
            &h,
            "glob",
            serde_json::json!({"pattern": "**/*.rs", "limit": 2}),
        )
        .await;
        assert!(!capped.is_error, "{capped:?}");
        let meta = metadata(&capped);
        assert_eq!(meta["number_of_files"], 2, "{meta}");
        assert_eq!(meta["truncated"], true, "{meta}");
        assert!(
            capped.content.contains(
                "(Results are truncated. Consider using a more specific path or pattern.)"
            ),
            "{}",
            capped.content
        );

        let none = dispatch_tool(&h, "glob", serde_json::json!({"pattern": "zzz/**/*.qq"})).await;
        assert!(!none.is_error, "{none:?}");
        assert_eq!(none.content, "No files found");
    }

    #[tokio::test]
    async fn file_tools_edit_multibyte_normalized_no_panic() {
        let h = harness("mbnorm");
        // Line 1 holds a non-whole-line normalized candidate whose
        // match starts at the multibyte `é` (advancing by one byte
        // used to slice inside it and panic); line 2 is the real
        // whole-line whitespace-normalized match.
        let path = write_ws(&h, "m.txt", "xébc  def y\nébc  def\n");
        let check = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "m.txt", "oldString": "ébc def", "newString": "ébc NEW"}),
        );
        assert!(
            check.description.starts_with("Replace content in file "),
            "{check:?}"
        );
        assert_eq!(
            check.params["old_content"], "xébc  def y\nébc  def\n",
            "{}",
            check.params
        );
        assert_eq!(check.params["new_content"], "ébc NEW", "{}", check.params);
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "m.txt"})).await;
        let edited = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "m.txt", "oldString": "ébc def", "newString": "ébc NEW"}),
        )
        .await;
        assert!(!edited.is_error, "{edited:?}");
        assert!(
            edited.content.contains("did not match exactly"),
            "whitespace note: {}",
            edited.content
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("edited"),
            "xébc  def y\nébc NEW\n"
        );
    }

    #[tokio::test]
    async fn file_tools_edit_cjk_emoji_not_found_no_panic() {
        let h = harness("cjkemoji");
        // Double space in the file vs single in oldString: no exact
        // match, but the normalized candidate starts at the
        // multibyte `好` mid-line (the old +1 advance panicked).
        let content = "你好世界  🙂🙂\n第二行 text\n";
        let path = write_ws(&h, "c.txt", content);
        // Gate check on multibyte content must not panic either.
        let check = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "c.txt", "oldString": "好世界 🙂", "newString": "x"}),
        );
        assert!(
            check.description.starts_with("Replace content in file "),
            "{check:?}"
        );
        let _ = dispatch_tool(&h, "read", serde_json::json!({"path": "c.txt"})).await;
        let edited = dispatch_tool(
            &h,
            "edit",
            serde_json::json!({"path": "c.txt", "oldString": "好世界 🙂", "newString": "x"}),
        )
        .await;
        assert!(edited.is_error, "{edited:?}");
        assert!(
            edited.content.contains("old_string not found in file."),
            "{}",
            edited.content
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("unchanged"),
            content,
            "failed edit leaves file untouched"
        );
    }

    #[tokio::test]
    async fn file_tools_glob_absolute_pattern_scoped_and_invalid_fails_loud() {
        let h = harness("globabs");
        let fake = write_ws(&h, "etc/fake.rs", "");
        write_ws(&h, "src/main.rs", "");
        let abs = dispatch_tool(&h, "glob", serde_json::json!({"pattern": "/etc/*.rs"})).await;
        assert!(!abs.is_error, "{abs:?}");
        assert!(
            abs.content.contains(&fake.display().to_string()),
            "absolute-looking pattern scoped under root: {}",
            abs.content
        );
        for line in abs.content.lines() {
            assert!(
                line.starts_with(&h.ws_path.display().to_string()),
                "result escapes search root: {line}"
            );
        }
        for bad in ["[abc", "[z-a]", "foo\\"] {
            let result = dispatch_tool(&h, "glob", serde_json::json!({"pattern": bad})).await;
            assert!(result.is_error, "pattern {bad:?}: {result:?}");
            assert_eq!(
                result.content, "error finding files: syntax error in pattern",
                "pattern {bad:?}"
            );
        }
    }

    #[test]
    fn file_tools_gate_large_file_params_empty() {
        let h = harness("gatelarge");
        let path = h.ws_path.join("big.txt");
        std::fs::write(&path, "a".repeat(1024 * 1024 + 1)).expect("write big fixture");
        let w = tool_check(
            &h,
            "write",
            serde_json::json!({"path": "big.txt", "content": "x"}),
        );
        assert!(!w.safe, "write prompts: {w:?}");
        assert_eq!(w.description, format!("Create file {}", path.display()));
        assert_eq!(w.path, h.ws_path.display().to_string());
        assert!(w.params.get("old_content").is_none(), "{}", w.params);
        assert!(w.params.get("new_content").is_none(), "{}", w.params);
        let e = tool_check(
            &h,
            "edit",
            serde_json::json!({"path": "big.txt", "oldString": "a", "newString": "b"}),
        );
        assert!(!e.safe, "edit prompts: {e:?}");
        assert!(
            e.description.starts_with("Replace content in file "),
            "{}",
            e.description
        );
        assert_eq!(e.path, h.ws_path.display().to_string());
        assert!(e.params.get("old_content").is_none(), "{}", e.params);
        assert!(e.params.get("new_content").is_none(), "{}", e.params);
    }

    #[test]
    fn file_tools_glob_bounded_walk_seams() {
        let h = harness("globbound");
        for i in 0..20 {
            write_ws(&h, &format!("f{i:02}.txt"), "");
        }
        let start = Instant::now();
        let (files, truncated) = glob_files_bounded(
            "**/*.txt",
            &h.ws_path,
            100,
            false,
            Duration::from_secs(30),
            3,
        )
        .expect("visited-capped walk returns partial results");
        assert!(truncated, "visited cap reports truncation");
        assert!(files.len() <= 3, "cap bounds results: {files:?}");
        assert!(start.elapsed() < Duration::from_secs(2), "walk bounded");
        let start = Instant::now();
        let err = glob_files_bounded(
            "**/*.txt",
            &h.ws_path,
            100,
            false,
            Duration::from_nanos(1),
            MAX_WALK_VISITED,
        )
        .expect_err("expired deadline must error");
        assert!(err.contains("context deadline exceeded"), "{err}");
        assert!(start.elapsed() < Duration::from_secs(2), "walk bounded");
    }

    #[test]
    fn file_tools_grep_fallback_deadline_seam() {
        let h = harness("grepdeadline");
        write_ws(&h, "needle.txt", "needle here\n");
        let start = Instant::now();
        let (matches, exceeded) = search_files_with_regex_bounded(
            "needle",
            &h.ws_path,
            "",
            true,
            WalkBudget::new(Duration::from_nanos(1), 1000),
        )
        .expect("expired fallback returns partial");
        assert!(matches.is_empty(), "{matches:?}");
        assert!(exceeded, "deadline stop flagged");
        assert!(start.elapsed() < Duration::from_secs(2), "walk bounded");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_tools_grep_fifo_fallback_and_rg_bounds() {
        let h = harness("grepfifo");
        write_ws(&h, "real.txt", "needle here\n");
        let fifo = h.ws_path.join("pipe");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo failed: {status}");
        // Fallback walk: FIFO skipped before open, search completes.
        let root = h.ws_path.clone();
        let task = tokio::task::spawn_blocking(move || {
            search_files_with_regex_bounded(
                "needle",
                &root,
                "",
                true,
                WalkBudget::new(Duration::from_secs(5), MAX_WALK_VISITED),
            )
        });
        let (matches, exceeded) = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("fallback walk bounded")
            .expect("blocking task")
            .expect("fallback search");
        assert!(!exceeded, "normal fallback completes: {matches:?}");
        assert!(
            matches.iter().any(|m| m.path.ends_with("real.txt")),
            "needle found in regular file: {matches:?}"
        );
        // Tool dispatch over the same tree is bounded too (rg path
        // or fallback, each under the shared 5s deadline).
        let dispatched = tokio::time::timeout(
            Duration::from_secs(15),
            dispatch_tool(&h, "grep", serde_json::json!({"pattern": "needle"})),
        )
        .await
        .expect("grep dispatch bounded");
        assert!(!dispatched.is_error, "{dispatched:?}");
        assert!(
            dispatched.content.contains("real.txt"),
            "{}",
            dispatched.content
        );
        // rg with an already-expired deadline errors immediately.
        let err = search_with_rg_bounded(
            "needle",
            &h.ws_path,
            "",
            true,
            Instant::now(),
            MAX_RG_OUTPUT_BYTES,
        )
        .await
        .expect_err("expired rg deadline must error");
        assert!(err.contains("timed out"), "{err}");
        // rg output cap: 8 bytes cannot hold one JSON match line.
        // Skipped-by-assertion only when rg is absent entirely.
        match search_with_rg_bounded(
            "needle",
            &h.ws_path,
            "",
            true,
            Instant::now() + Duration::from_secs(5),
            8,
        )
        .await
        {
            Ok(matches) => panic!("output cap must error, got {matches:?}"),
            Err(err) => assert!(
                err.contains("cap") || err.contains("not found"),
                "cap error expected: {err}"
            ),
        }
    }

    // --- MCP tool surface (Task 2) -----------------------------------------
    //
    // Dynamic `mcp_<server>_<tool>` defs from the mock stdio server
    // fixture (same scripted server as `tests/mcp_mock.rs`), gated
    // dispatch, `capResult` spill parity, and the
    // `list_mcp_resources` / `read_mcp_resource` tools Go advertises
    // whenever the workspace declares any MCP server.

    #[cfg(unix)]
    fn mcp_mock_script_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mock_mcp_server.py")
    }

    #[cfg(unix)]
    fn mcp_python3_available() -> bool {
        std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    /// Starts a registry over a live mock MCP server named `mock`
    /// (plus any extra server configs merged in), returning the
    /// harness, the manager (for shutdown), and the mock request log.
    #[cfg(unix)]
    async fn mcp_harness(
        tag: &str,
        extra_servers: serde_json::Value,
        mock_overrides: serde_json::Value,
    ) -> (Harness, crate::mcp::McpManager, PathBuf) {
        let mut h = harness(tag);
        let log = h.ws_path.join("requests.jsonl");
        let mut mock = serde_json::json!({
            "type": "stdio",
            "command": "python3",
            "args": [mcp_mock_script_path()],
            "env": {
                "MOCK_MCP_LOG": log.display().to_string(),
                "MOCK_MCP_PIDFILE": h.ws_path.join("server.pid").display().to_string(),
            },
            "timeout": 5,
        });
        if let (Some(dst), Some(src)) = (mock.as_object_mut(), mock_overrides.as_object()) {
            for (key, value) in src {
                dst.insert(key.clone(), value.clone());
            }
        }
        let mut servers = serde_json::Map::new();
        servers.insert("mock".to_string(), mock);
        if let Some(extra) = extra_servers.as_object() {
            for (key, value) in extra {
                servers.insert(key.clone(), value.clone());
            }
        }
        let configs = crate::mcp::parse_mcp_configs(&serde_json::json!({"mcp": servers}));
        let manager = crate::mcp::McpManager::new(h.ws_path.clone());
        manager.start_all_with_configs(&configs).await;
        h.dispatcher.mcp = manager.clone();
        (h, manager, log)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_tools_advertised_namespaced_with_schema_and_resource_tools() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) =
            mcp_harness("mcpdefs", serde_json::json!({}), serde_json::json!({})).await;
        assert_eq!(
            manager.state("mock"),
            Some(crate::mcp::McpState::Ready),
            "mock server ready: {:?}",
            manager.server_state("mock")
        );
        let defs = h.dispatcher.tool_defs();
        let by_name: std::collections::HashMap<&str, &ToolDef> =
            defs.iter().map(|d| (d.name.as_str(), d)).collect();
        let echo = by_name
            .get("mcp_mock_echo")
            .expect("namespaced echo def advertised");
        assert_eq!(echo.description, "Echo text back");
        assert_eq!(echo.input_schema["properties"]["text"]["type"], "string");
        assert_eq!(echo.input_schema["required"], serde_json::json!(["text"]));
        assert!(
            by_name.contains_key("list_mcp_resources"),
            "resource list tool advertised"
        );
        assert!(
            by_name.contains_key("read_mcp_resource"),
            "resource read tool advertised"
        );
        assert!(
            by_name.contains_key("shell"),
            "static tools still advertised"
        );
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_tool_call_returns_text_and_permission_check_prompts() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) =
            mcp_harness("mpcall", serde_json::json!({}), serde_json::json!({})).await;
        let result = dispatch_tool(
            &h,
            "mcp_mock_echo",
            serde_json::json!({"text": "hello mcp"}),
        )
        .await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.content, "hello mcp");
        // Go `mcp-tools.go` Run: every MCP tool requests permission
        // (action `execute`) unless Docker-whitelisted.
        let req = tool_check(&h, "mcp_mock_echo", serde_json::json!({"text": "x"}));
        assert!(!req.safe, "MCP tools prompt in normal mode: {req:?}");
        assert_eq!(req.action, "execute");
        assert_eq!(req.tool_name, "mcp_mock_echo");
        assert_eq!(req.params["text"], "x");
        let docker = tool_check(&h, "mcp_docker_mcp-find", serde_json::json!({"q": "x"}));
        assert!(docker.safe, "Docker whitelist skips the prompt: {docker:?}");
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_tool_call_oversized_result_capped_with_spill_marker() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) =
            mcp_harness("mpcap", serde_json::json!({}), serde_json::json!({})).await;
        let big = "line\n".repeat(3000);
        let result = dispatch_tool(&h, "mcp_mock_flood", serde_json::json!({"text": big})).await;
        assert!(!result.is_error, "{result:?}");
        assert!(
            result.content.len() < 3000 * 5,
            "oversized result capped: {} bytes",
            result.content.len()
        );
        assert!(
            result.content.contains("full output:"),
            "spill marker names the spill file: {}",
            result.content
        );
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_media_result_uses_data_path() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) =
            mcp_harness("mpmedia", serde_json::json!({}), serde_json::json!({})).await;
        let result = dispatch_tool(&h, "mcp_mock_picture", serde_json::json!({})).await;
        assert!(!result.is_error, "{result:?}");
        assert_eq!(result.content, "pic");
        assert_eq!(result.mime_type, "image/png");
        use base64::Engine as _;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(result.data.as_str())
            .expect("media data is base64 on the proto path");
        assert_eq!(decoded, b"fakepng");
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_disabled_server_and_disabled_tools_absent_from_defs() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) = mcp_harness(
            "mpdisabled",
            serde_json::json!({
                "off": {"type": "stdio", "command": "python3", "disabled": true}
            }),
            serde_json::json!({"disabled_tools": ["boom"]}),
        )
        .await;
        let names: Vec<String> = h
            .dispatcher
            .tool_defs()
            .into_iter()
            .map(|d| d.name)
            .collect();
        assert!(names.iter().any(|n| n == "mcp_mock_echo"), "{names:?}");
        assert!(
            !names.iter().any(|n| n == "mcp_mock_boom"),
            "disabled_tools filter drops boom: {names:?}"
        );
        assert!(
            !names.iter().any(|n| n.starts_with("mcp_off_")),
            "disabled server contributes no tools: {names:?}"
        );
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_resource_tools_list_and_read() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, _log) =
            mcp_harness("mpres", serde_json::json!({}), serde_json::json!({})).await;
        let listed = dispatch_tool(
            &h,
            "list_mcp_resources",
            serde_json::json!({"mcp_name": "mock"}),
        )
        .await;
        assert!(!listed.is_error, "{listed:?}");
        assert_eq!(listed.content, "- Hello (mock://hello) [mime: text/plain]");
        let read = dispatch_tool(
            &h,
            "read_mcp_resource",
            serde_json::json!({"mcp_name": "mock", "uri": "mock://hello"}),
        )
        .await;
        assert!(!read.is_error, "{read:?}");
        assert_eq!(read.content, "hello resource");
        // Permission classification mirrors Go: both prompt.
        let list_req = tool_check(
            &h,
            "list_mcp_resources",
            serde_json::json!({"mcp_name": "mock"}),
        );
        assert!(!list_req.safe && list_req.action == "list", "{list_req:?}");
        assert_eq!(list_req.params["mcp_name"], "mock");
        let read_req = tool_check(
            &h,
            "read_mcp_resource",
            serde_json::json!({"mcp_name": "mock", "uri": "mock://hello"}),
        );
        assert!(!read_req.safe && read_req.action == "read", "{read_req:?}");
        // Missing params are text errors with Go's exact wording.
        let missing = dispatch_tool(&h, "list_mcp_resources", serde_json::json!({})).await;
        assert!(missing.is_error, "{missing:?}");
        assert_eq!(missing.content, "mcp_name parameter is required");
        manager.shutdown_all(Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[test]
    fn mcp_result_mapping_is_error_media_and_cap() {
        // Server `isError` surfaces as an error result carrying the
        // (capped) text; transport-level errors never reach here.
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-mcp-map-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        let call = file_call("mcp_mock_echo", "c1", serde_json::json!({}));
        let failed = mcp_result_to_proto(
            &call,
            crate::mcp::McpToolResult {
                type_: "text".to_string(),
                content: "tool failed".to_string(),
                is_error: true,
                ..Default::default()
            },
            &dir,
        );
        assert!(failed.is_error, "{failed:?}");
        assert_eq!(failed.content, "tool failed");
        let media = mcp_result_to_proto(
            &call,
            crate::mcp::McpToolResult {
                type_: "media".to_string(),
                content: "clip".to_string(),
                data: b"rawbytes".to_vec(),
                media_type: "audio/wav".to_string(),
                is_error: false,
            },
            &dir,
        );
        assert!(!media.is_error, "{media:?}");
        assert_eq!(media.mime_type, "audio/wav");
        assert!(!media.data.is_empty(), "{media:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mcp_unknown_namespaced_tool_errors_without_calling() {
        if !mcp_python3_available() {
            return;
        }
        let (h, manager, log) =
            mcp_harness("mpunknown", serde_json::json!({}), serde_json::json!({})).await;
        let result = dispatch_tool(&h, "mcp_mock_nope", serde_json::json!({})).await;
        assert!(result.is_error, "{result:?}");
        assert_eq!(result.content, "unknown tool: mcp_mock_nope");
        assert!(
            h.dispatcher
                .permission_check(
                    &ctx(&h),
                    &file_call("mcp_mock_nope", "c1", serde_json::json!({}))
                )
                .is_none(),
            "unadvertised names register no permission check"
        );
        let logged = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(
            !logged.contains("\"tools/call\""),
            "no tools/call reached the mock: {logged}"
        );
        manager.shutdown_all(Duration::from_secs(2)).await;
    }
}
