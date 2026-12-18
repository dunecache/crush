//! The `subagent` tool: synchronous and detached dispatch of child
//! runs (port of Go's `internal/agent/agent_tool.go`,
//! `agent_background.go`, and the dispatch entry registry in
//! `agent_dispatch.go`).
//!
//! A call resolves a variant (`read` default / `write` / custom id)
//! from the synced config snapshot's `agents` map, creates (or
//! resumes) a child session linked to the parent, and runs the
//! child turn through the supervisor's isolated-run machinery. The
//! child runs under an entry token: for a synchronous call the
//! token is a child of the parent run token, so cancelling the
//! parent turn cascades into the child through the token tree; a
//! call that goes to the background (`background=true`, or the
//! auto-background threshold) continues under the dispatched
//! entry's own token, detached from the parent turn. Detached
//! completion settles the entry generation once and records a
//! `SubAgentReport` message into the parent session (Go's
//! `recordDispatchReport` parity).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::proto;
use crate::provider::{Provider, ToolCall, ToolCtx, ToolDef};
use crate::supervisor::{CancellationToken, Supervisor};

/// Go `SubagentToolName`.
pub const SUBAGENT_TOOL_NAME: &str = "subagent";
/// Go `QuestionToolName` (stripped from every subagent's tools).
pub const QUESTION_TOOL_NAME: &str = "question";

/// Go `subAgentBackgroundAfter` (`agent_background.go`): how long a
/// blocking subagent call runs in the foreground before it is moved
/// to the background.
pub const SUBAGENT_BACKGROUND_AFTER: Duration = Duration::from_secs(60);

/// How long a mid-generation-stopped subagent keeps its retained
/// context (issue #120): after this the sweeper expires the entry
/// to Failed and frees the live dispatch state. The runtime TTL
/// field defaults to this value (tests override it).
pub(crate) const RETAINED_TTL_SECS: u64 = 600;

/// Sweeper cadence (issue #120): how often the retained-TTL task
/// scans for expirable or over-cap retained entries.
pub(crate) const RETAINED_SWEEP_INTERVAL_SECS: u64 = 30;

/// Maximum simultaneously retained entries per workspace (issue
/// #120): a tick expires the oldest beyond this cap through the
/// same expiry+delivery path as TTL expiry.
pub(crate) const RETAINED_CAP: usize = 8;

/// Go `subAgentNoOutput`: child finished without any text.
pub const SUBAGENT_NO_OUTPUT: &str = "Subagent completed but produced no text output.";
/// Go `subAgentRefused`: the provider's safety classifier cut the
/// child short.
pub const SUBAGENT_REFUSED: &str = "Subagent stopped early: the provider's safety classifier refused its response, so it never finished the task. The same task on the same model will likely be refused again; rephrase it or dispatch a new subagent on a different model.";
/// Go `subAgentTruncated`: the child ran out of output tokens.
pub const SUBAGENT_TRUNCATED: &str = "Subagent stopped early: it ran out of output tokens mid-response, so it never finished the task. Ask it to continue in smaller steps.";
/// Provider-emitted `"canceled"` finish (issue #124): Go has no
/// subagent arm for it (`subAgentResponse` only pins the refused
/// and truncated shapes), so this follows the same
/// stopped-early shape with the last-words suffix.
pub const SUBAGENT_CANCELED: &str = "Subagent stopped early: the provider canceled the response before it was complete, so it never finished the task.";

/// Go's `agent_tool.md` description, verbatim (the registry entry's
/// description).
pub const AGENT_TOOL_DESCRIPTION: &str = "Launch a `subagent` that works in its own context window and reports back a single result.\n\nUse this to:\n- Fan out independent work. Emit several `subagent` calls in one message and they run concurrently. Reviewing several aspects of a change, searching several subsystems, or checking several hypotheses are all a good fit.\n- Keep your own context clean. A subagent can read a large amount of material and hand back only the conclusion, which extends how long this session runs before it needs compaction.\n\nParameters:\n- `agent` — `read` (the default) lets it inspect the codebase and run commands but not change files; `write` also allows edits. Use `read` for review and investigation, `write` for self-contained changes with a scope that will not collide with other subagents. You may also pass the id of a custom subagent defined by the user.\n- `description` — a short label for this subagent's scope. It names the background task when the call is handed off.\n- `prompt` — a standalone brief: what to examine or do, and what shape the answer should take. Subagents cannot see your conversation, each other, or anything you did not put in the prompt.\n- `background` — start the subagent detached instead of waiting for it. Its report arrives later and wakes you.\n- `sessionID` — continue an existing subagent session, when resuming work.\n- `model` — optional model override for this subagent, as `provider/model` or `provider/model#effort`.\n\nSubagents cannot launch further subagents. You get one text response back per call; if the work needs a conversation, do it yourself.";

/// The registry definition for the `subagent` tool. The schema
/// mirrors Go's `AgentParams` field descriptions; `description` and
/// `prompt` are required (no `omitempty` in Go's tags), the rest
/// optional.
pub fn subagent_tool_def() -> ToolDef {
    let string_prop =
        |description: &str| serde_json::json!({"type": "string", "description": description});
    ToolDef {
        name: SUBAGENT_TOOL_NAME.to_string(),
        description: AGENT_TOOL_DESCRIPTION.to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {
                "agent": string_prop("Subagent type: \"read\" (default) inspects the codebase, \"write\" can also edit files, or the id of a custom subagent"),
                "description": string_prop("A short label for this subagent's scope"),
                "prompt": string_prop("The task for the agent to perform"),
                "sessionID": string_prop("An existing subagent session to continue, when resuming"),
                "background": {"type": "boolean", "description": "Start this subagent in the background and report its result later"},
                "model": string_prop("Model override for this subagent as provider/model or provider/model#effort"),
            },
            "required": ["description", "prompt"],
        }),
    }
}

// --- Parameters -------------------------------------------------------------

/// Parsed `subagent` parameters (Go `AgentParams`).
#[derive(Debug, Clone, Default)]
pub struct SubAgentParams {
    pub agent: String,
    pub description: String,
    pub prompt: String,
    pub session_id: String,
    pub background: bool,
    pub model: String,
}

fn sub_string(obj: &Map<String, Value>, field: &str) -> Result<String, String> {
    match obj.get(field) {
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(format!(
            "invalid subagent parameter: {field} must be a string"
        )),
        None => Ok(String::new()),
    }
}

/// Parses and type-checks the call input JSON. Every failure names
/// the offending field (the tools registry's parse-error contract);
/// an empty `prompt` parses fine and is rejected by the executor
/// with Go's `prompt is required` text.
pub fn parse_subagent_params(input: &str) -> Result<SubAgentParams, String> {
    let value: Value =
        serde_json::from_str(input).map_err(|e| format!("invalid subagent parameters: {e}"))?;
    let Some(obj) = value.as_object() else {
        return Err("invalid subagent parameters: expected a JSON object".to_string());
    };
    let background = match obj.get("background") {
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err("invalid subagent parameter: background must be a boolean".to_string());
        }
        None => false,
    };
    Ok(SubAgentParams {
        agent: sub_string(obj, "agent")?,
        description: sub_string(obj, "description")?,
        prompt: sub_string(obj, "prompt")?,
        session_id: sub_string(obj, "sessionID")?,
        background,
        model: sub_string(obj, "model")?,
    })
}

/// Parses a `provider/model#effort` reference (Go
/// `config.ParseModelRef`): provider and model split on the first
/// slash, effort splits from the model on the first hash, empty
/// segments are errors with Go's exact texts. Like Go, parsing
/// does not validate the effort against any enum; the parsed
/// effort rides into child provider resolution (see
/// `execute_subagent`).
pub fn parse_model_ref(s: &str) -> Result<(String, String, String), String> {
    let Some((provider, rest)) = s.split_once('/') else {
        return Err(format!(
            "model reference {s:?} is missing a provider/model separator"
        ));
    };
    if provider.is_empty() {
        return Err(format!("model reference {s:?} has an empty provider"));
    }
    let (model, effort) = match rest.split_once('#') {
        Some((model, effort)) => (model, effort),
        None => (rest, ""),
    };
    if model.is_empty() {
        return Err(format!("model reference {s:?} has an empty model"));
    }
    if rest.contains('#') && effort.is_empty() {
        return Err(format!("model reference {s:?} has an empty effort"));
    }
    Ok((provider.to_string(), model.to_string(), effort.to_string()))
}

// --- Background label / notice ----------------------------------------------

/// Go `backgroundLabel`: the call id's tail (after the last `_` or
/// `-`, capped at the last 6 chars) behind an `agent-` prefix. The
/// tail is taken by chars so a multibyte call id cannot slice on a
/// non-boundary.
pub fn background_label(call_id: &str) -> String {
    let mut id = call_id;
    if let Some(pos) = id.rfind(['_', '-'])
        && pos + 1 < id.len()
    {
        id = &id[pos + 1..];
    }
    let tail: String = id
        .chars()
        .rev()
        .take(6)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    if tail.is_empty() {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64 % 1_000_000)
            .unwrap_or(0);
        return format!("agent-{now_ms}");
    }
    format!("agent-{tail}")
}

/// Go `AgentToolSessionID` (`session.go`): the deterministic child
/// session id `messageID$$toolCallID` for one dispatched call.
pub fn agent_tool_session_id(message_id: &str, tool_call_id: &str) -> String {
    format!("{message_id}$${tool_call_id}")
}

// --- Subagent namer (Go `subagent_name.go`) ---------------------------------

/// First-name keys cycled in front of dispatch labels (borrowed
/// from charmbracelet/creeper, Go parity).
const SUBAGENT_FIRST_NAMES: &[&str] = &[
    "akiko",
    "andre",
    "amy",
    "alejandra",
    "alexander",
    "athena",
    "benedict",
    "benoit",
    "betty",
    "bianca",
    "bjorn",
    "boris",
    "candice",
    "candy",
    "celeste",
    "carlos",
    "chuck",
    "cindy",
    "cleo",
    "connie",
    "constance",
    "domina",
    "enzo",
    "emily",
    "felipe",
    "francis",
    "freddy",
    "geraldo",
    "gunnar",
    "gustavo",
    "jacopo",
    "jan",
    "javier",
    "joakim",
    "karen",
    "kieran",
    "linda",
    "luka",
    "madeline",
    "maria",
    "massimo",
    "mateus",
    "nancy",
    "noemie",
    "mindy",
    "nicolas",
    "paulo",
    "pepper",
    "rafael",
    "roberto",
    "sarah",
    "sasha",
    "saskia",
    "simon",
    "sofia",
    "tiago",
    "valentina",
    "xochitl",
];

struct NamerState {
    order: Vec<usize>,
    next: usize,
    shuffled: bool,
}

/// Go `subagentNamer`: cycles through one shuffle of the first
/// names, so a name never repeats until every other one was used.
/// The shuffle is a Fisher–Yates over a time-seeded xorshift (the
/// supervisor carries no RNG dependency).
pub struct SubagentNamer {
    state: Mutex<NamerState>,
}

impl Default for SubagentNamer {
    fn default() -> Self {
        SubagentNamer {
            state: Mutex::new(NamerState {
                order: Vec::new(),
                next: 0,
                shuffled: false,
            }),
        }
    }
}

impl SubagentNamer {
    /// Puts the next first name in front of `label` (Go `name`):
    /// `"agent-x"` becomes something like `"betty-agent-x"`. An
    /// empty label stays empty.
    pub fn name(&self, label: &str) -> String {
        let label = label.trim();
        if label.is_empty() {
            return String::new();
        }
        let mut state = self.state.lock().expect("namer mutex");
        if !state.shuffled {
            state.order = (0..SUBAGENT_FIRST_NAMES.len()).collect();
            let mut seed = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
                ^ (std::process::id() as u64) << 32
                ^ 0x9E37_79B9_7F4A_7C15;
            if seed == 0 {
                seed = 0x2545_F491_4F6C_DD1D;
            }
            let mut next_u64 = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };
            for i in (1..state.order.len()).rev() {
                let j = (next_u64() % (i as u64 + 1)) as usize;
                state.order.swap(i, j);
            }
            state.shuffled = true;
        }
        let first = SUBAGENT_FIRST_NAMES[state.order[state.next % state.order.len()]];
        state.next += 1;
        format!("{first}-{label}")
    }
}

/// Go `time.Duration.String()` for the magnitudes the background
/// notice carries (0, sub-second, whole seconds/minutes).
pub fn go_duration_string(d: Duration) -> String {
    if d.is_zero() {
        return "0s".to_string();
    }
    let total_ns = d.as_nanos();
    if total_ns < 1_000_000_000 {
        if total_ns >= 1_000_000 {
            let ms = total_ns as f64 / 1_000_000.0;
            return trim_duration_number(ms, "ms");
        }
        if total_ns >= 1_000 {
            let us = total_ns as f64 / 1_000.0;
            return trim_duration_number(us, "µs");
        }
        return format!("{total_ns}ns");
    }
    let total_secs = d.as_secs_f64();
    if total_secs < 60.0 {
        return trim_duration_number(total_secs, "s");
    }
    let hours = (total_secs / 3600.0).trunc();
    let minutes = ((total_secs - hours * 3600.0) / 60.0).trunc();
    let seconds = total_secs % 60.0;
    let mut out = String::new();
    if hours > 0.0 {
        out.push_str(&format!("{}h", hours as u64));
    }
    if minutes > 0.0 || hours > 0.0 {
        out.push_str(&format!("{}m", minutes as u64));
    }
    out.push_str(&trim_duration_number(seconds, "s"));
    out
}

fn trim_duration_number(value: f64, unit: &str) -> String {
    if value.fract() == 0.0 {
        format!("{}{unit}", value as u64)
    } else {
        let text = format!("{value:.9}");
        let trimmed = text.trim_end_matches('0').trim_end_matches('.');
        format!("{trimmed}{unit}")
    }
}

/// Go `backgroundNotice` text.
pub fn background_notice_text(label: &str, after: Duration) -> String {
    format!(
        "Still working after {}, so this subagent moved to the background as {label:?}. \
         Its report arrives under that label when it finishes and wakes you, so carry on \
         with anything that does not need it, then end your turn. Do not sleep or poll \
         to wait for it.",
        go_duration_string(after)
    )
}

// --- Variant resolution -----------------------------------------------------

/// The read-only default tool set for a `read` subagent when the
/// snapshot's `agents.task` carries no `allowed_tools` (Go
/// `resolveTaskTools`: the read-only set plus `shell`, plus the
/// `skill` surface `SetupAgents` keeps).
pub const READ_DEFAULT_TOOLS: &[&str] = &["read", "grep", "glob", "skill", "shell", "search"];

/// One resolved subagent variant (Go `resolveSubAgent` plus the
/// `taskAgentConfig`/`customSubagent` branches of `agentTool`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedVariant {
    /// Access level recorded on the dispatch entry ("read"/"write").
    pub access: String,
    /// Agent label used for tool-not-available diagnostics.
    pub agent_label: String,
    /// Child session title.
    pub title: String,
    /// Effective child tool allowlist (subagent/question and
    /// snapshot `disabled_tools` already stripped).
    pub allow: Vec<String>,
    /// The variant's own model reference (`provider/model#effort`)
    /// for a custom agent carrying a model selection; empty for
    /// the read/write variants and customs without one. An
    /// explicit dispatch `params.model` always wins over this.
    pub model: String,
    /// The custom agent's instructions body (Go
    /// `Agent.SystemPrompt`); empty unless the resolved entry
    /// carries one (discovered files always do).
    pub system_prompt: String,
    /// The resolved base scaffold id (`coder`/`task`/`plan`) for a
    /// custom variant (Go `Agent.BasePrompt`); empty for the
    /// read/write variants. The supervisor renders no scaffold
    /// templates today, so only the body suffix is wired into the
    /// child prompt (see `RunOptions::agent_instructions`).
    pub base_prompt: String,
    /// Resolved `allowed_mcp` for a custom variant, tri-state
    /// (see `crate::provider::AllowedMcpOverride`): outer `None`
    /// = no override, live snapshot lookup by label (the
    /// read/write builtin variants, unchanged); `Some(None)` =
    /// unrestricted (Go nil); `Some(Some(map))` = restricted map
    /// (empty map denies dynamic MCP tools). Threaded into
    /// `RunOptions` fresh on every dispatch so gate sites enforce
    /// the discovered/snapshot entry's map instead of re-reading
    /// a live snapshot that may carry no `agents` entry at all.
    pub allowed_mcp: crate::provider::AllowedMcpOverride,
}

fn snapshot_agent<'a>(snapshot: &'a Value, id: &str) -> Option<&'a Value> {
    snapshot.get("agents")?.get(id)
}

/// `allowed_tools` when present as an array (Go's non-nil slice);
/// absent or null is `None` (Go's nil), which reads as "every tool"
/// for custom agents and falls back for task variants.
fn agent_allowed_tools(agent: &Value) -> Option<Vec<String>> {
    match agent.get("allowed_tools") {
        Some(Value::Array(list)) => Some(
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        _ => None,
    }
}

fn snapshot_disabled_tools(snapshot: &Value) -> HashSet<String> {
    snapshot
        .get("options")
        .and_then(|options| options.get("disabled_tools"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Go `customCanWrite`: only an explicit write or edit tool grants
/// write access.
pub fn custom_can_write(allowed: Option<&[String]>) -> bool {
    allowed.is_some_and(|tools| tools.iter().any(|t| t == "write" || t == "edit"))
}

/// Go `customReadOnly` (`agent_tool.go`): a nil tool list (every
/// tool) is never read-only; otherwise every effective tool must
/// be in {glob, grep, read} (delegation/question names skipped).
/// Deliberate divergence from the read variant's surface: the
/// builtin `read` variant keeps `search` (Go task tools,
/// `READ_DEFAULT_TOOLS`), but a CUSTOM agent listing `search` is
/// not plan-safe under Go's custom gate — this fn is only used
/// for custom variants.
pub fn custom_read_only(allowed: Option<&[String]>) -> bool {
    let Some(tools) = allowed else {
        return false;
    };
    tools.iter().all(|name| {
        name == SUBAGENT_TOOL_NAME
            || name == QUESTION_TOOL_NAME
            || matches!(name.as_str(), "glob" | "grep" | "read")
    })
}

/// Strips the delegation surface and snapshot-disabled tools from an
/// allowlist (Go `effectiveToolNames(agent, isSubAgent=true)` plus
/// the supervisor's always-on disabled subtraction).
fn strip_subagent_surface(allow: Vec<String>, disabled: &HashSet<String>) -> Vec<String> {
    allow
        .into_iter()
        .filter(|name| {
            name != SUBAGENT_TOOL_NAME && name != QUESTION_TOOL_NAME && !disabled.contains(name)
        })
        .collect()
}

/// Resolves the variant a call asked for. `requested` is the `agent`
/// parameter (empty means `read`). On failure the `Err` text is the
/// exact tool-result text Go returns (`resolveSubAgent` refusals,
/// the plan-mode guard, `unknown subagent %q`, the plan-mode custom
/// refusal).
pub fn resolve_variant(
    snapshot: &Value,
    parent_agent: &str,
    requested: &str,
    description: &str,
    def_names: &[String],
) -> Result<ResolvedVariant, String> {
    resolve_variant_with_mcp(
        snapshot,
        parent_agent,
        requested,
        description,
        def_names,
        &HashSet::new(),
    )
}

/// The `model_selection` carried on a (discovered) custom entry,
/// rendered as a `provider/model#effort` reference (effort segment
/// omitted when empty) so dispatch can reuse the `params.model`
/// parse + strict-resolution block verbatim. Accepts the object
/// shape written by [`serialize_effective_agent`] and, for
/// snapshot-carried forward compatibility, a plain string (parsed
/// downstream, so an invalid string errors exactly like an
/// invalid `params.model`). A present-but-unusable value (number,
/// bool, array, or an object without non-empty provider/model) is
/// an invalid variant model: the `Err` uses `parse_model_ref`'s
/// error shape, so dispatch surfaces a tool error consistent
/// with an invalid string model instead of silently dropping it.
fn agent_model_ref(agent: &Value) -> Result<String, String> {
    match agent.get("model_selection") {
        None => Ok(String::new()),
        Some(Value::String(reference)) => Ok(reference.clone()),
        Some(selection @ Value::Object(_)) => {
            let provider = selection
                .get("provider")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let model = selection
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if provider.is_empty() || model.is_empty() {
                return Err(format!(
                    "invalid variant model {selection} is missing a provider/model separator"
                ));
            }
            let effort = selection
                .get("effort")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if effort.is_empty() {
                Ok(format!("{provider}/{model}"))
            } else {
                Ok(format!("{provider}/{model}#{effort}"))
            }
        }
        Some(other) => Err(format!(
            "invalid variant model {other} is missing a provider/model separator"
        )),
    }
}

/// [`resolve_variant`] with the dispatcher's dynamic MCP names:
/// those names are stripped from every variant allowlist —
/// fallbacks (write variant's coder tools / a custom agent's
/// unrestricted set) and explicit lists alike. Go admits MCP
/// tools solely through the agent's `AllowedMCP` (coordinator
/// MCP loop), never through `allowed_tools`; the supervisor
/// gate re-admits them per `allowed_mcp` in its tool_allow
/// branch, so stripping here cannot lose an admitted tool.
pub fn resolve_variant_with_mcp(
    snapshot: &Value,
    parent_agent: &str,
    requested: &str,
    description: &str,
    def_names: &[String],
    dynamic_mcp_names: &HashSet<String>,
) -> Result<ResolvedVariant, String> {
    let requested = if requested.is_empty() {
        "read"
    } else {
        requested
    };
    let read_only_parent = parent_agent == "plan";
    let disabled = snapshot_disabled_tools(snapshot);
    match requested {
        "read" | "write" => {
            if read_only_parent && requested == "write" {
                return Err(
                    "plan mode subagents are read-only; omit access or pass \"read\"".to_string(),
                );
            }
            let allow = if requested == "read" {
                // `agents.task.allowed_tools` when present, else the
                // read default surface.
                snapshot_agent(snapshot, "task")
                    .and_then(agent_allowed_tools)
                    .unwrap_or_else(|| {
                        READ_DEFAULT_TOOLS
                            .iter()
                            .map(|name| (*name).to_string())
                            .collect()
                    })
            } else {
                // Go `writeAgentConfig`: the task agent with the
                // coder's tools. Absent coder list = every tool.
                snapshot_agent(snapshot, "coder")
                    .and_then(agent_allowed_tools)
                    .unwrap_or_else(|| def_names.to_vec())
            };
            let allow: Vec<String> = allow
                .into_iter()
                .filter(|name| !dynamic_mcp_names.contains(name))
                .collect();
            Ok(ResolvedVariant {
                access: requested.to_string(),
                agent_label: "task".to_string(),
                title: if description.is_empty() {
                    "New Agent Session".to_string()
                } else {
                    description.to_string()
                },
                allow: strip_subagent_surface(allow, &disabled),
                model: String::new(),
                system_prompt: String::new(),
                base_prompt: String::new(),
                allowed_mcp: None,
            })
        }
        custom_id => {
            let Some(agent_cfg) = snapshot_agent(snapshot, custom_id) else {
                return Err(format!("unknown subagent {custom_id:?}"));
            };
            // Builtin agents are main agents, not custom subagents
            // (Go `customSubagent` rejects them: no source path) —
            // unless the snapshot explicitly marks the id custom.
            let builtin = matches!(custom_id, "coder" | "plan" | "task");
            let marked_custom = agent_cfg.get("mode").and_then(Value::as_str) == Some("custom");
            if builtin && !marked_custom {
                return Err(format!("unknown subagent {custom_id:?}"));
            }
            // Go `customSubagent` gates on source path + mode, both
            // `json:"-"` in Go and absent from the synced snapshot;
            // honor them when the snapshot does carry them, and the
            // disabled flag always. Discovered entries (serialized
            // by the dispatch refresh) always carry their true
            // mode + source path, so a primary (`agent`) custom is
            // rejected here with Go's `unknown subagent` text;
            // snapshot entries lacking `mode` (the real Go wire
            // shape) keep today's admissible behavior, as does the
            // legacy `custom` marker.
            let disabled_flag = agent_cfg
                .get("disabled")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mode_ok = match agent_cfg.get("mode").and_then(Value::as_str) {
                Some(mode) => mode == "subagent" || mode == "all" || mode == "custom",
                None => true,
            };
            let source_ok = match agent_cfg.get("source_path") {
                Some(Value::String(s)) => !s.is_empty(),
                _ => true,
            };
            if disabled_flag || !mode_ok || !source_ok {
                return Err(format!("unknown subagent {custom_id:?}"));
            }
            let allowed = agent_allowed_tools(agent_cfg);
            if read_only_parent && !custom_read_only(allowed.as_deref()) {
                return Err(format!(
                    "subagent {custom_id:?} is not read-only and cannot run in plan mode"
                ));
            }
            let can_write = custom_can_write(allowed.as_deref());
            let allow: Vec<String> = allowed
                .unwrap_or_else(|| def_names.to_vec())
                .into_iter()
                .filter(|name| !dynamic_mcp_names.contains(name))
                .collect();
            let name = agent_cfg
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            Ok(ResolvedVariant {
                access: if can_write { "write" } else { "read" }.to_string(),
                agent_label: custom_id.to_string(),
                title: if !description.is_empty() {
                    description.to_string()
                } else if !name.is_empty() {
                    name.to_string()
                } else {
                    "New Agent Session".to_string()
                },
                allow: strip_subagent_surface(allow, &disabled),
                model: agent_model_ref(agent_cfg)?,
                system_prompt: agent_cfg
                    .get("system_prompt")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                base_prompt: agent_cfg
                    .get("base_prompt")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                // Outer `Some`: a custom variant always carries
                // its entry's resolved map (discovered entries
                // serialize the base-effective map — task/plan
                // base `{}`, coder base absent/nil), enforced at
                // the child gate sites via `RunOptions`.
                allowed_mcp: Some(crate::supervisor::snapshot_allowed_mcp(snapshot, custom_id)),
            })
        }
    }
}

/// Serializes one discovered [`crate::agents::EffectiveAgent`] into
/// the internal snapshot-entry shape [`resolve_variant_with_mcp`]
/// consumes. Go's wire shape drops mode/source/body/model-selection
/// (`json:"-"`), so these keys exist only on this internal
/// serialization (never sent to clients):
///
/// - `id`, `name`, `description`: passthrough.
/// - `mode`: `agent|subagent|all` (the true parsed mode; primary
///   customs are then rejected by the custom gate).
/// - `source_path`: the file path (display string).
/// - `base_prompt`: the resolved scaffold id.
/// - `system_prompt`: the instructions body (Go `Agent.SystemPrompt`).
/// - `model_selection`: `{provider, model, effort}` when the file
///   carried a model; absent otherwise (the wire `model` enum is
///   not written — resolution reads only `model_selection`).
/// - `allowed_tools`: the effective list when restricted; absent
///   when unrestricted (Go nil), preserving today's semantics.
/// - `allowed_mcp`: the effective object when restricted
///   (including `{}` = no MCPs); absent when unrestricted.
/// - `context_paths`: passthrough (carried for parity; the child
///   prompt rendering does not consume it today).
pub(crate) fn serialize_effective_agent(agent: &crate::agents::EffectiveAgent) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(agent.id.clone()));
    obj.insert("name".to_string(), Value::String(agent.name.clone()));
    obj.insert(
        "description".to_string(),
        Value::String(agent.description.clone()),
    );
    obj.insert(
        "mode".to_string(),
        Value::String(agent.mode.as_str().to_string()),
    );
    obj.insert(
        "source_path".to_string(),
        Value::String(agent.source_path.display().to_string()),
    );
    obj.insert(
        "base_prompt".to_string(),
        Value::String(agent.base_prompt.clone()),
    );
    obj.insert(
        "system_prompt".to_string(),
        Value::String(agent.body.clone()),
    );
    if let Some(selection) = &agent.model {
        obj.insert(
            "model_selection".to_string(),
            serde_json::json!({
                "provider": selection.provider,
                "model": selection.model,
                "effort": selection.effort,
            }),
        );
    }
    if let Some(tools) = &agent.allowed_tools {
        obj.insert(
            "allowed_tools".to_string(),
            Value::Array(
                tools
                    .iter()
                    .map(|tool| Value::String(tool.clone()))
                    .collect(),
            ),
        );
    }
    if let Some(allowed_mcp) = &agent.allowed_mcp {
        obj.insert("allowed_mcp".to_string(), allowed_mcp.clone());
    }
    obj.insert(
        "context_paths".to_string(),
        Value::Array(
            agent
                .context_paths
                .iter()
                .map(|path| Value::String(path.clone()))
                .collect(),
        ),
    );
    Value::Object(obj)
}

// --- Child outcome ----------------------------------------------------------

/// What one finished child run produced, in tool-response terms
/// (Go's `fantasy.ToolResponse` + error pair reduced to fields).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildOutcome {
    pub content: String,
    pub is_error: bool,
    pub cancelled: bool,
    /// Whether the stopped child may be resumed in place: settle
    /// parks a retainable outcome in `DispatchState::Retained`
    /// (unless an explicit stop reason was recorded) instead of
    /// closing the entry terminally (issue #120).
    pub retainable: bool,
}

impl ChildOutcome {
    /// Maps an isolated run's terminal fields to the response text
    /// Go's `runSubAgent` + `subAgentResponse` produce.
    pub fn from_run(rc: &crate::supervisor::ChildRunOutcome) -> Self {
        if rc.cancelled {
            return ChildOutcome {
                content: "Failed to generate response: context canceled".to_string(),
                is_error: true,
                cancelled: true,
                retainable: true,
            };
        }
        match rc.finish_reason.as_str() {
            "content_filter" => ChildOutcome {
                content: with_last_words(SUBAGENT_REFUSED, &rc.text),
                is_error: true,
                cancelled: false,
                retainable: false,
            },
            "max_tokens" => ChildOutcome {
                content: with_last_words(SUBAGENT_TRUNCATED, &rc.text),
                is_error: true,
                cancelled: false,
                // A loop-synthesized terminal tag always wins over
                // the finish-reason taxonomy (#120).
                retainable: !rc.terminal_error,
            },
            // Provider-emitted "error"/"canceled" finishes (issue
            // #124): reach here only with `rc.cancelled == false`
            // (internal cancels took the early return above) and
            // fall through to the `rc.error` arm below when the
            // run also carries a specific error — Go's
            // `runSubAgent` checks the run error before
            // `subAgentResponse` (coordinator.go), so the specific
            // error surfaces exactly once, never double-wrapped.
            // The error arm's copy follows Go's provider-stop
            // banner (`turnFinish` in agent.go: title "Provider
            // stopped the response" plus its details sentence)
            // with the `withLastWords` shape. Retainable for
            // provider-emitted finishes; a loop-synthesized
            // terminal tag still wins (#120).
            "error" if rc.error.is_empty() => ChildOutcome {
                content: with_last_words(
                    &format!(
                        "Provider stopped the response: The provider ended this response before it was complete (finish_reason={}). Try again, or use a different model.",
                        rc.finish_reason
                    ),
                    &rc.text,
                ),
                is_error: true,
                cancelled: false,
                retainable: !rc.terminal_error,
            },
            "canceled" if rc.error.is_empty() => ChildOutcome {
                content: with_last_words(SUBAGENT_CANCELED, &rc.text),
                is_error: true,
                cancelled: false,
                retainable: !rc.terminal_error,
            },
            _ => {
                if !rc.error.is_empty() {
                    ChildOutcome {
                        content: format!("Failed to generate response: {}", rc.error),
                        is_error: true,
                        cancelled: false,
                        // Provider-origin failures (429/reset/
                        // timeout/EOF) retain; loop-synthesized
                        // deterministic errors (step-limit, hook
                        // halt/block, summarize-internal, setup/
                        // persist failures — tagged terminal_error
                        // by the loop) settle terminally as
                        // pre-#120 (#120 regression fix).
                        retainable: !rc.terminal_error,
                    }
                } else if rc.text.is_empty() {
                    ChildOutcome {
                        content: SUBAGENT_NO_OUTPUT.to_string(),
                        is_error: true,
                        cancelled: false,
                        retainable: !rc.terminal_error,
                    }
                } else {
                    ChildOutcome {
                        content: rc.text.clone(),
                        is_error: false,
                        cancelled: false,
                        retainable: false,
                    }
                }
            }
        }
    }
}

fn with_last_words(reason: &str, text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        reason.to_string()
    } else {
        format!("{reason}\n\nIts last output before stopping:\n\n{trimmed}")
    }
}

// --- Dispatch entry (Go `dispatchedAgent`) ----------------------------------

/// Where a dispatched subagent is in its life (Go `dispatchState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DispatchState {
    Running,
    Finished,
    Failed,
    Stopped,
    /// Stopped mid-generation with resumable context (issue #120):
    /// the outcome is preserved and no report has been delivered
    /// yet; a follow-up claim continues the same child session, or
    /// the TTL sweeper expires the entry to Failed.
    Retained,
}

struct EntryInner {
    generation: u64,
    state: DispatchState,
    token: Option<CancellationToken>,
    stop_reason: String,
    started: Option<Instant>,
    ended: Option<Instant>,
    inline: bool,
    outcome: Option<ChildOutcome>,
    /// When the entry entered `Retained` (the TTL anchor, equal to
    /// `ended` at that settle); `None` in every other state.
    retained_at: Option<Instant>,
    /// Whether a detached retained run still owes the parent its
    /// (failed) report on expiry; inline settles owe nothing (the
    /// inline caller already received the resumable result).
    retained_report_owed: bool,
    done: Arc<tokio::sync::Notify>,
    /// Child session cost already rolled up into the parent (Go
    /// `rolledUpCost`); each settle adds only the new delta.
    rolled_up_cost: f64,
}

impl Default for EntryInner {
    fn default() -> Self {
        EntryInner {
            generation: 0,
            state: DispatchState::Finished,
            token: None,
            stop_reason: String::new(),
            started: None,
            ended: None,
            inline: false,
            outcome: None,
            retained_at: None,
            retained_report_owed: false,
            done: Arc::new(tokio::sync::Notify::new()),
            rolled_up_cost: 0.0,
        }
    }
}

/// Transition snapshot of one retained expiry (issue #120, fix
/// round 1): everything expiry delivery needs to enrich its
/// report, captured at the transition instead of re-read live at
/// delivery time (a newer generation may have claimed the entry
/// and changed model/usage in between). The usage counters are
/// filled by the tick synchronously right after the transition,
/// before any await.
#[derive(Debug, Clone)]
pub(crate) struct RetainedExpiry {
    pub(crate) outcome: ChildOutcome,
    pub(crate) report_owed: bool,
    pub(crate) status: &'static str,
    pub(crate) duration_ms: i64,
    pub(crate) model_display: String,
    pub(crate) input_tokens: i64,
    pub(crate) output_tokens: i64,
    pub(crate) cached_tokens: i64,
    pub(crate) cost_usd: f64,
}

/// One detached-capable subagent across all of its runs (Go
/// `dispatchedAgent`): claim/settle/runInline/detach/stop.
pub struct DispatchedEntry {
    pub label: String,
    pub session_id: String,
    pub parent_session_id: String,
    pub access: String,
    /// `provider/model` display string for reports. Mutex-held so
    /// a resumed generation can refresh it post-claim (see
    /// `set_model_display`) without racing a prior report read.
    model_display: Mutex<String>,
    workspace_token: CancellationToken,
    inner: Mutex<EntryInner>,
    /// Child-run supervisor options captured at first dispatch
    /// (tool allowlist, agent label, provider override), reused on
    /// resume when the follow-up call carries no new resolution.
    run_opts: Mutex<Option<crate::supervisor::RunOptions>>,
}

impl DispatchedEntry {
    pub fn new(
        label: String,
        session_id: String,
        parent_session_id: String,
        access: String,
        model_display: String,
        workspace_token: CancellationToken,
    ) -> Self {
        DispatchedEntry {
            label,
            session_id,
            parent_session_id,
            access,
            model_display: Mutex::new(model_display),
            workspace_token,
            inner: Mutex::new(EntryInner::default()),
            run_opts: Mutex::new(None),
        }
    }

    pub fn set_run_opts(&self, opts: crate::supervisor::RunOptions) {
        *self.run_opts.lock().expect("entry opts mutex") = Some(opts);
    }

    pub fn run_opts(&self) -> Option<crate::supervisor::RunOptions> {
        self.run_opts.lock().expect("entry opts mutex").clone()
    }

    /// The current `provider/model` display string for reports.
    pub fn model_display(&self) -> String {
        self.model_display
            .lock()
            .expect("entry model mutex")
            .clone()
    }

    /// Refreshes the display model for a newly claimed generation
    /// (a resumed dispatch carrying a different params/variant
    /// model): reports of THIS generation read the new value,
    /// while a refused claim never reaches this write.
    pub fn set_model_display(&self, display: &str) {
        *self.model_display.lock().expect("entry model mutex") = display.to_string();
    }

    /// Starts a new run if idle (Go `claim`). The claim context is
    /// detached from whatever turn asked for the run — a child of
    /// the workspace root, always: a subagent outlives the turn
    /// that started it and is stopped only through `stop` (the
    /// synchronous inline wait stops it explicitly when the parent
    /// turn is cancelled). Returns the claim token and generation.
    pub fn claim(&self) -> Option<(CancellationToken, u64)> {
        let mut inner = self.inner.lock().expect("entry mutex");
        if inner.state == DispatchState::Running {
            return None;
        }
        let token = self.workspace_token.child();
        inner.generation += 1;
        inner.state = DispatchState::Running;
        inner.token = Some(token.clone());
        inner.stop_reason.clear();
        inner.started = Some(Instant::now());
        inner.ended = None;
        inner.inline = false;
        inner.outcome = None;
        inner.retained_at = None;
        inner.retained_report_owed = false;
        inner.done = Arc::new(tokio::sync::Notify::new());
        Some((token, inner.generation))
    }

    /// Records how run `generation` ended (Go `settle`): a stale generation
    /// is ignored. Returns the stop reason and whether the outcome
    /// should be reported rather than taken by an inline caller.
    pub fn settle(&self, generation: u64, out: ChildOutcome) -> (String, bool) {
        let mut inner = self.inner.lock().expect("entry mutex");
        if generation != inner.generation {
            return (String::new(), false);
        }
        let now = Instant::now();
        let retained = inner.stop_reason.is_empty() && out.retainable;
        inner.state = if !inner.stop_reason.is_empty() {
            DispatchState::Stopped
        } else if retained {
            DispatchState::Retained
        } else if out.is_error {
            DispatchState::Failed
        } else {
            DispatchState::Finished
        };
        inner.ended = Some(now);
        if retained {
            inner.retained_at = Some(now);
            inner.retained_report_owed = !inner.inline;
        }
        inner.outcome = Some(out);
        if let Some(token) = &inner.token {
            token.cancel();
        }
        let done = inner.done.clone();
        let stop_reason = inner.stop_reason.clone();
        // A retained settle delivers no report yet; expiry (or a
        // resumed generation's own settle) decides delivery later.
        // This flag is the ONLY delivery signal run_dispatched may
        // use: it is the snapshot of THIS generation at settle
        // time, taken under the lock — callers must not re-read
        // live entry state after settle, which a newer generation
        // may already have overwritten (generation-unsafe).
        let report = !inner.inline && inner.state != DispatchState::Retained;
        drop(inner);
        done.notify_waiters();
        (stop_reason, report)
    }

    /// Marks run `generation` as having an inline caller (Go `runInline`).
    pub fn run_inline(&self, generation: u64) {
        let mut inner = self.inner.lock().expect("entry mutex");
        if generation == inner.generation {
            inner.inline = true;
        }
    }

    /// Hands run `generation` to the report path (Go `detach`); false when
    /// the run already settled.
    pub fn detach(&self, generation: u64) -> bool {
        let mut inner = self.inner.lock().expect("entry mutex");
        if generation != inner.generation || inner.state != DispatchState::Running {
            return false;
        }
        inner.inline = false;
        true
    }

    /// Cancels the run in flight (Go `stop`); false when idle.
    pub fn stop(&self, reason: &str) -> bool {
        let mut inner = self.inner.lock().expect("entry mutex");
        if inner.state != DispatchState::Running {
            return false;
        }
        if inner.stop_reason.is_empty() {
            inner.stop_reason = reason.to_string();
        }
        if let Some(token) = &inner.token {
            token.cancel();
        }
        true
    }

    pub fn running(&self) -> bool {
        self.inner.lock().expect("entry mutex").state == DispatchState::Running
    }

    /// The entry's current dispatch state.
    pub(crate) fn state(&self) -> DispatchState {
        self.inner.lock().expect("entry mutex").state
    }

    /// The (generation, retained_at) pair while Retained, read
    /// under one lock so the sweeper can age-check and then call
    /// `expire_retained` with a generation that was current at
    /// snapshot time.
    pub(crate) fn retained_snapshot(&self) -> Option<(u64, Instant)> {
        let inner = self.inner.lock().expect("entry mutex");
        if inner.state != DispatchState::Retained {
            return None;
        }
        Some((inner.generation, inner.retained_at?))
    }

    /// Expires a retained generation (issue #120, TTL sweeper):
    /// `Retained -> Failed` under the generation guard, keeping the
    /// outcome and re-anchoring `ended` at the expiry instant.
    /// The reported duration therefore deliberately spans the
    /// retained idle time (stop → expiry), not just run wall time.
    /// Returns the transition snapshot (outcome, owed flag, and
    /// the enrichment fields as of the transition — the sweeper
    /// fills the usage counters synchronously before any await),
    /// or `None` when the generation is stale or the entry is not
    /// retained. Notifying waiters is harmless here (the
    /// generation already settled once), so the settle
    /// notification is repeated for late waiters.
    pub(crate) fn expire_retained(&self, generation: u64) -> Option<RetainedExpiry> {
        let (outcome, owed, duration_ms) = {
            let mut inner = self.inner.lock().expect("entry mutex");
            if generation != inner.generation || inner.state != DispatchState::Retained {
                return None;
            }
            let outcome = inner.outcome.clone()?;
            let owed = inner.retained_report_owed;
            inner.state = DispatchState::Failed;
            inner.retained_at = None;
            inner.retained_report_owed = false;
            let now = Instant::now();
            inner.ended = Some(now);
            let duration_ms = match (inner.started, inner.ended) {
                (Some(started), Some(ended)) => ended.duration_since(started).as_millis() as i64,
                _ => 0,
            };
            let done = inner.done.clone();
            drop(inner);
            done.notify_waiters();
            (outcome, owed, duration_ms)
        };
        Some(RetainedExpiry {
            outcome,
            report_owed: owed,
            status: "failed",
            duration_ms,
            model_display: self.model_display(),
            input_tokens: 0,
            output_tokens: 0,
            cached_tokens: 0,
            cost_usd: 0.0,
        })
    }

    /// Whether run `generation` still has an inline caller (the
    /// parent-cancel watcher stops only inline runs; a detached
    /// run outlives the parent turn).
    pub fn is_inline(&self, generation: u64) -> bool {
        let inner = self.inner.lock().expect("entry mutex");
        generation == inner.generation && inner.state == DispatchState::Running && inner.inline
    }

    /// Claims the child's not-yet-rolled-up cost delta (Go
    /// `rollUpDispatchCost`): the child's own total is cumulative
    /// across every run, so only the growth since the last rollup
    /// is added to the parent.
    pub fn take_rollup_delta(&self, child_cost: f64) -> f64 {
        let mut inner = self.inner.lock().expect("entry mutex");
        let delta = child_cost - inner.rolled_up_cost;
        if delta > 0.0 {
            inner.rolled_up_cost = child_cost;
            delta
        } else {
            0.0
        }
    }

    /// Run wall time in milliseconds (Go `enrichReport` duration).
    pub fn duration_ms(&self) -> i64 {
        let inner = self.inner.lock().expect("entry mutex");
        match (inner.started, inner.ended) {
            (Some(started), Some(ended)) => ended.duration_since(started).as_millis() as i64,
            _ => 0,
        }
    }

    /// The settled state's reported status string (Go
    /// `dispatchState.reported`).
    pub fn reported_status(&self) -> &'static str {
        match self.inner.lock().expect("entry mutex").state {
            DispatchState::Running => "running",
            DispatchState::Failed => "failed",
            DispatchState::Stopped => "stopped",
            DispatchState::Finished => "finished",
            DispatchState::Retained => "retained",
        }
    }

    pub fn outcome(&self) -> Option<ChildOutcome> {
        self.inner.lock().expect("entry mutex").outcome.clone()
    }

    /// Waits until run `generation` settles (or a newer generation claims).
    pub async fn wait_settled(&self, generation: u64) {
        loop {
            let (done, settled) = {
                let inner = self.inner.lock().expect("entry mutex");
                (
                    inner.done.clone(),
                    inner.generation != generation || inner.state != DispatchState::Running,
                )
            };
            if settled {
                return;
            }
            let notified = done.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            {
                let inner = self.inner.lock().expect("entry mutex");
                if inner.generation != generation || inner.state != DispatchState::Running {
                    return;
                }
            }
            notified.await;
        }
    }

    fn ended(&self) -> Option<Instant> {
        self.inner.lock().expect("entry mutex").ended
    }
}

// --- Runtime ----------------------------------------------------------------

/// Shared subagent state: the supervisor handle the executor runs
/// child turns through (attached after `Supervisor::new` builds
/// the tool registry), the dispatch registry keyed by
/// `(parent_session_id, label)`, and the auto-background threshold
/// (a field so tests can shorten it, Go parity).
pub struct SubagentRuntime {
    supervisor: Mutex<Option<Supervisor>>,
    entries: Mutex<HashMap<(String, String), Arc<DispatchedEntry>>>,
    background_after: Mutex<Duration>,
    /// Retained-context TTL (issue #120); the sweeper expires
    /// entries older than this. A field so tests can shorten it,
    /// mirroring `background_after`.
    retained_ttl: Mutex<Duration>,
    /// Sweeper cadence (issue #120); read once at spawn, so an
    /// override applies to the NEXT spawned loop. A field so
    /// tests can shorten it, mirroring `background_after`.
    sweep_interval: Mutex<Duration>,
    /// Sweeper-spawned flag (issue #124): set by the first
    /// successful spawn so construction-time and lazy-ensure
    /// calls spawn exactly one loop per runtime (mirrors the
    /// channel router's take-once receiver).
    sweeper_spawned: AtomicBool,
    /// Go `coordinator.names`: hands each new subagent its first
    /// name (`<first>-agent-<tail>` labels).
    namer: SubagentNamer,
}

impl Default for SubagentRuntime {
    fn default() -> Self {
        SubagentRuntime {
            supervisor: Mutex::new(None),
            entries: Mutex::new(HashMap::new()),
            background_after: Mutex::new(SUBAGENT_BACKGROUND_AFTER),
            retained_ttl: Mutex::new(Duration::from_secs(RETAINED_TTL_SECS)),
            sweep_interval: Mutex::new(Duration::from_secs(RETAINED_SWEEP_INTERVAL_SECS)),
            sweeper_spawned: AtomicBool::new(false),
            namer: SubagentNamer::default(),
        }
    }
}

impl SubagentRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    /// Attaches the supervisor child runs dispatch through. Called
    /// by `Supervisor::new` and its `with_*` builders so the handle
    /// always matches the derived supervisor (fixed provider,
    /// replaced dispatcher chain).
    pub fn attach(&self, supervisor: Supervisor) {
        *self.supervisor.lock().expect("runtime mutex") = Some(supervisor);
    }

    pub fn supervisor(&self) -> Option<Supervisor> {
        self.supervisor.lock().expect("runtime mutex").clone()
    }

    /// Clears the attached supervisor handle (issue #124): the
    /// runtime→supervisor slot edge of the Arc cycle
    /// (Supervisor → tool registry → runtime → slot →
    /// Supervisor), so dropping the supervisor's own clones
    /// actually frees both objects once the sweeper task (which
    /// holds a runtime clone until the workspace token fires)
    /// exits. Token cancellation alone does NOT break this
    /// cycle — the slot keeps its clone alive. Idempotent;
    /// used by the race-loser retire path in `server.rs`.
    pub fn detach_supervisor(&self) {
        let _ = self.supervisor.lock().expect("runtime mutex").take();
    }

    pub fn background_after(&self) -> Duration {
        *self.background_after.lock().expect("runtime mutex")
    }

    pub fn set_background_after(&self, after: Duration) {
        *self.background_after.lock().expect("runtime mutex") = after;
    }

    pub fn retained_ttl(&self) -> Duration {
        *self.retained_ttl.lock().expect("runtime mutex")
    }

    pub fn set_retained_ttl(&self, ttl: Duration) {
        *self.retained_ttl.lock().expect("runtime mutex") = ttl;
    }

    pub fn sweep_interval(&self) -> Duration {
        *self.sweep_interval.lock().expect("runtime mutex")
    }

    pub fn set_sweep_interval(&self, interval: Duration) {
        *self.sweep_interval.lock().expect("runtime mutex") = interval;
    }

    /// One retained-sweeper pass (issue #120): expire every entry
    /// whose retained age reached the TTL, plus the oldest beyond
    /// `RETAINED_CAP`, transitioning each through the
    /// generation-guarded `expire_retained` and delivering the
    /// failed report exactly once when still owed (a no-op for
    /// inline-origin entries). A second tick finds nothing to
    /// expire, so delivery is idempotent. Delivery goes through
    /// the same `deliver_report` tail as a normal detached settle,
    /// enriched from the transition snapshot. A workspace cancel
    /// observed between entries (or at the delivery decision
    /// point) stops the tick: remaining entries stay Retained and
    /// no further report is recorded by this pass.
    pub(crate) async fn expire_retained_tick(&self, supervisor: &Supervisor) {
        let ttl = self.retained_ttl();
        let workspace_token = supervisor.workspace_token();
        let now = Instant::now();
        let mut retained: Vec<(Arc<DispatchedEntry>, u64, Instant)> = self
            .entries
            .lock()
            .expect("registry mutex")
            .values()
            .filter_map(|entry| {
                entry
                    .retained_snapshot()
                    .map(|(generation, retained_at)| (entry.clone(), generation, retained_at))
            })
            .collect();
        retained.sort_by(|a, b| a.2.cmp(&b.2).then_with(|| a.0.label.cmp(&b.0.label)));
        let over_cap = retained.len().saturating_sub(RETAINED_CAP);
        for (index, (entry, generation, retained_at)) in retained.iter().enumerate() {
            // Mid-tick workspace cancel: stop at the next entry
            // boundary — entries not yet expired stay Retained
            // (a closing workspace delivers nothing further).
            if workspace_token.is_cancelled() {
                return;
            }
            // `now` was captured before the snapshot above, so
            // an entry that settled Retained in between carries a
            // future `retained_at`: saturate its age to zero
            // instead of panicking (issue #124).
            let ttl_expired = now.saturating_duration_since(*retained_at) >= ttl;
            if !ttl_expired && index >= over_cap {
                continue;
            }
            // The generation guard inside expire_retained is the
            // race mechanism: a claim since the snapshot bumped
            // the generation (Running), so this is a no-op and the
            // claimed generation owns delivery instead.
            if let Some(mut expiry) = entry.expire_retained(*generation) {
                // Usage counters join the transition snapshot
                // synchronously (no await since the transition,
                // so no newer generation can have run yet).
                let (input, output, cached, cost) = supervisor.child_usage(&entry.session_id);
                expiry.input_tokens = input;
                expiry.output_tokens = output;
                expiry.cached_tokens = cached;
                expiry.cost_usd = cost;
                if expiry.report_owed {
                    deliver_report(
                        supervisor,
                        entry,
                        &expiry.outcome,
                        "",
                        Some(&expiry),
                        Some(&workspace_token),
                    )
                    .await;
                }
            }
        }
        self.prune();
    }

    /// The label for a new dispatch from its tool call (Go
    /// `names.name(backgroundLabel(...))`).
    fn dispatch_label(&self, call_id: &str) -> String {
        self.namer.name(&background_label(call_id))
    }

    fn register(&self, entry: Arc<DispatchedEntry>) {
        self.entries.lock().expect("registry mutex").insert(
            (entry.parent_session_id.clone(), entry.label.clone()),
            entry,
        );
    }

    /// Whether this process has a dispatch registered for
    /// `(parent_session_id, label)` on `child_session_id`, or any
    /// running dispatch on that child session (the orphan sweep's
    /// live check, Go `dispatched.Get` parity: a registered
    /// dispatch's report is in flight and must not be duplicated).
    pub(crate) fn dispatch_registered(
        &self,
        parent_session_id: &str,
        label: &str,
        child_session_id: &str,
    ) -> bool {
        self.entries
            .lock()
            .expect("registry mutex")
            .values()
            .any(|entry| {
                entry.parent_session_id == parent_session_id
                    && entry.session_id == child_session_id
                    && (entry.label == label || entry.running())
            })
    }

    /// Stops every registered dispatch (workspace teardown: token
    /// cancel via the entry's stop reason; idle entries no-op).
    pub(crate) fn stop_all(&self, reason: &str) {
        let entries: Vec<Arc<DispatchedEntry>> = self
            .entries
            .lock()
            .expect("registry mutex")
            .values()
            .cloned()
            .collect();
        for entry in entries {
            entry.stop(reason);
        }
    }

    fn entry_by_session(
        &self,
        parent_session_id: &str,
        session_id: &str,
    ) -> Option<Arc<DispatchedEntry>> {
        self.entries
            .lock()
            .expect("registry mutex")
            .values()
            .find(|entry| {
                entry.parent_session_id == parent_session_id && entry.session_id == session_id
            })
            .cloned()
    }

    /// Go `pruneDispatched`: forget all but the most recently
    /// finished subagents (cap 8), never a running one and never a
    /// retained one (its context outlives the cap; the TTL sweeper
    /// owns retained eviction).
    fn prune(&self) {
        const KEPT_FINISHED: usize = 8;
        let mut entries = self.entries.lock().expect("registry mutex");
        let mut idle: Vec<((String, String), Option<Instant>)> = entries
            .iter()
            .filter(|(_, entry)| !entry.running() && entry.state() != DispatchState::Retained)
            .map(|(key, entry)| (key.clone(), entry.ended()))
            .collect();
        if idle.len() <= KEPT_FINISHED {
            return;
        }
        idle.sort_by_key(|(_, ended)| std::cmp::Reverse(*ended));
        for (key, _) in idle.into_iter().skip(KEPT_FINISHED) {
            entries.remove(&key);
        }
    }
}

// --- Execution --------------------------------------------------------------

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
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

/// Metadata JSON for a subagent result (Go
/// `AgentBackgroundMetadata`): the label names the dispatch, the
/// session id resumes it.
fn background_metadata(
    label: &str,
    backgrounded: bool,
    access: &str,
    task: &str,
    session_id: &str,
) -> String {
    let mut map = Map::new();
    map.insert("label".to_string(), Value::String(label.to_string()));
    map.insert("backgrounded".to_string(), Value::Bool(backgrounded));
    if !access.is_empty() {
        map.insert("access".to_string(), Value::String(access.to_string()));
    }
    if !task.is_empty() {
        map.insert("task".to_string(), Value::String(task.to_string()));
    }
    if !session_id.is_empty() {
        map.insert(
            "session_id".to_string(),
            Value::String(session_id.to_string()),
        );
    }
    Value::Object(map).to_string()
}

/// Stops an inline run when the parent turn is cancelled (Go
/// `runSubAgentMaybeBackground`'s `ctx.Done` arm). The claim token
/// itself is detached from the parent turn, so this watcher is
/// what makes a synchronous call cascade — and it disarms itself
/// the moment the run detaches, so a threshold-detached child
/// survives a later cancel of the parent turn.
fn spawn_parent_cancel_watcher(
    entry: Arc<DispatchedEntry>,
    generation: u64,
    parent_token: CancellationToken,
) {
    tokio::spawn(async move {
        tokio::select! {
            _ = parent_token.cancelled() => {
                if entry.is_inline(generation) {
                    entry.stop("the parent turn was cancelled");
                }
            }
            _ = entry.wait_settled(generation) => {}
        }
    });
}

/// Runs one unsettled generation in its own task, then settles the
/// entry and — when the run was detached — delivers the report
/// exactly once (Go `runDispatched` + `reportDispatchResult`):
/// rolls the child's cost delta into the parent first, enriches
/// the report, then wakes the parent with a report turn when it
/// is idle or queues the report into the busy parent's turn
/// (falling back to recording the report into the transcript
/// only when delivery is refused or the wake fails before
/// persisting; a stopped run records without waking, as in Go).
fn run_dispatched(
    runtime: Arc<SubagentRuntime>,
    supervisor: Supervisor,
    entry: Arc<DispatchedEntry>,
    generation: u64,
    token: CancellationToken,
    prompt: String,
    opts: crate::supervisor::RunOptions,
) {
    tokio::spawn(async move {
        let rc = supervisor
            .run_isolated_turn(&entry.session_id, &prompt, token, &opts)
            .await;
        // Cost rollup before settle (Go `rollUpDispatchCost` runs
        // ahead of `entry.settle`): only the child's growth since
        // the last generation is added to the parent.
        let (_, _, _, child_cost) = supervisor.child_usage(&entry.session_id);
        let delta = entry.take_rollup_delta(child_cost);
        if delta > 0.0 {
            supervisor.add_session_cost(&entry.parent_session_id, delta);
        }
        let outcome = ChildOutcome::from_run(&rc);
        // `report` is the generation-scoped snapshot captured by
        // settle under the entry lock: a retained settle always
        // returns false (no record, no wake — the entry stays
        // resumable until a follow-up claim or TTL expiry), and a
        // non-retained settle's delivery decision can never be
        // revisited by a later generation's live state. Do not
        // re-check `entry.state()` here: by the time this task
        // resumes, a resumed generation may already have claimed
        // and settled the entry again.
        let (stop_reason, report) = entry.settle(generation, outcome.clone());
        runtime.prune();
        if !report {
            return;
        }
        deliver_report(&supervisor, &entry, &outcome, &stop_reason, None, None).await;
    });
}

/// Delivers one settled run's report to its parent exactly once
/// (Go `reportDispatchResult` tail): enriches the report, then
/// wakes the parent with a report turn when it is idle or queues
/// the report into the busy parent's turn (falling back to
/// recording the report into the transcript only when delivery
/// is refused or the wake fails before persisting; a stopped run
/// records without waking, as in Go). Shared by the normal
/// settle path (`run_dispatched`) and retained-expiry delivery
/// (sweeper tick), so expiry reports ride identical dedup and
/// fallback semantics; expiry passes an empty stop reason (a
/// retained settle by construction has none).
async fn deliver_report(
    supervisor: &Supervisor,
    entry: &DispatchedEntry,
    outcome: &ChildOutcome,
    stop_reason: &str,
    expiry: Option<&RetainedExpiry>,
    workspace_token: Option<&CancellationToken>,
) {
    // Expiry path only (normal settle delivery passes no token
    // and is unchanged): a workspace cancelled before this
    // delivery starts loses the report — the entry is already
    // terminally Failed, and a closing workspace owes no further
    // delivery.
    if let Some(token) = workspace_token
        && token.is_cancelled()
    {
        return;
    }
    let mut report = report_for(entry, outcome, stop_reason);
    match expiry {
        // Expiry enrichment comes from the transition snapshot,
        // never live entry reads (a newer generation may own the
        // entry by delivery time).
        Some(snapshot) => {
            report.session_id = entry.session_id.clone();
            report.status = snapshot.status.to_string();
            report.duration_ms = snapshot.duration_ms;
            report.model = snapshot.model_display.clone();
            report.input_tokens = snapshot.input_tokens;
            report.output_tokens = snapshot.output_tokens;
            report.cached_tokens = snapshot.cached_tokens;
            report.cost_usd = snapshot.cost_usd;
        }
        None => enrich_report(supervisor, entry, &mut report),
    }
    if !stop_reason.is_empty() {
        // A stopped subagent's parent already knows it was
        // stopped: record the outcome without starting a turn.
        record_report(supervisor, entry, &report);
        return;
    }
    match supervisor
        .run_report_turn(&entry.parent_session_id, &report)
        .await
    {
        // The wake turn persisted the report as its user
        // message, or the parent was busy and the report
        // queued for the active turn's next step/handoff:
        // record only when delivery was refused (or the wake
        // failed before persisting) and the report is not
        // already in the transcript (Go `reportRecorded`
        // dedup between the wake and the record fallback).
        Ok(true) => {}
        _ => {
            // Expiry path: if the workspace cancelled while the
            // wake was in flight, the fallback record is skipped
            // too (accepted loss on a closing workspace; the
            // entry is already terminally Failed).
            let cancelled = workspace_token.is_some_and(|token| token.is_cancelled());
            if !cancelled && !supervisor.report_recorded(&entry.parent_session_id, &report) {
                record_report(supervisor, entry, &report);
            }
        }
    }
}

/// Spawns the retained-TTL sweeper task (issue #120) for one
/// workspace runtime, at most once per runtime (issue #124):
/// called at `Supervisor::new` (the runtime construction site)
/// and lazily ensured at the entry of every production turn
/// (`run_active`, via `Supervisor::ensure_retained_sweeper`) so
/// a supervisor constructed outside a tokio runtime still gets
/// its sweeper on the first turn inside one. Derived
/// supervisors share the runtime, and each tick re-reads the
/// attached supervisor handle, so the task always delivers
/// through the current derivation. The loop exits when the
/// workspace token is cancelled, delivering nothing further (a
/// closing workspace owes no expiry reports). No-op outside a
/// tokio runtime (the spawned flag stays clear for the next
/// ensure), like the other construction-time spawns.
pub(crate) fn spawn_retained_sweeper(
    runtime: Arc<SubagentRuntime>,
    workspace_token: CancellationToken,
) {
    if runtime.sweeper_spawned.swap(true, Ordering::SeqCst) {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        // No runtime to spawn on: clear the flag so a later
        // ensure inside a runtime can still spawn the loop.
        runtime.sweeper_spawned.store(false, Ordering::SeqCst);
        return;
    };
    handle.clone().spawn(async move {
        let mut interval = tokio::time::interval(runtime.sweep_interval());
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The first interval tick fires immediately; consume it so
        // the first real sweep lands one interval after startup.
        interval.tick().await;
        loop {
            tokio::select! {
                _ = workspace_token.cancelled() => break,
                _ = interval.tick() => {
                    if workspace_token.is_cancelled() {
                        break;
                    }
                    if let Some(supervisor) = runtime.supervisor() {
                        // Spawn + join each tick: a panic in one
                        // tick is logged and the loop continues
                        // with the next interval instead of dying.
                        // On workspace cancel the join is dropped
                        // and the loop exits; the orphaned tick
                        // self-stops at its next token check.
                        let tick_runtime = runtime.clone();
                        let join = handle.spawn(async move {
                            tick_runtime.expire_retained_tick(&supervisor).await;
                        });
                        tokio::pin!(join);
                        tokio::select! {
                            _ = workspace_token.cancelled() => break,
                            joined = join.as_mut() => {
                                if let Err(err) = joined {
                                    eprintln!("Retained sweeper tick failed: {err}");
                                }
                            }
                        }
                    }
                }
            }
        }
    });
}

/// Records one report into the parent session (Go
/// `recordDispatchReport`), logging failures without losing the
/// outcome silently.
fn record_report(supervisor: &Supervisor, entry: &DispatchedEntry, report: &proto::SubAgentReport) {
    if let Err(err) = supervisor.record_subagent_report(&entry.parent_session_id, report) {
        eprintln!(
            "Failed to record subagent report for {} in {}: {err}",
            entry.label, entry.parent_session_id
        );
    }
}

/// Fills the enrichment fields of a settled report (Go
/// `enrichReport` + `childUsage`): child session id, settled
/// status, wall-clock duration, and the child's token/cost totals.
fn enrich_report(
    supervisor: &Supervisor,
    entry: &DispatchedEntry,
    report: &mut proto::SubAgentReport,
) {
    report.session_id = entry.session_id.clone();
    report.status = entry.reported_status().to_string();
    report.duration_ms = entry.duration_ms();
    let (input, output, cached, cost) = supervisor.child_usage(&entry.session_id);
    report.input_tokens = input;
    report.output_tokens = output;
    report.cached_tokens = cached;
    report.cost_usd = cost;
}

/// Builds the `SubAgentReport` a settled detached run records
/// (Go `reportDispatchResult` body mapping + the stopped branch of
/// `runDispatched`).
fn report_for(
    entry: &DispatchedEntry,
    outcome: &ChildOutcome,
    stop_reason: &str,
) -> proto::SubAgentReport {
    if !stop_reason.is_empty() {
        return proto::SubAgentReport {
            label: entry.label.clone(),
            output: format!("Stopped: {stop_reason}."),
            failed: true,
            model: entry.model_display(),
            ..Default::default()
        };
    }
    let (body, failed) = if outcome.content.is_empty() {
        (SUBAGENT_NO_OUTPUT.to_string(), true)
    } else {
        (outcome.content.clone(), outcome.is_error)
    };
    proto::SubAgentReport {
        label: entry.label.clone(),
        output: body,
        failed,
        model: entry.model_display(),
        ..Default::default()
    }
}

/// Executes one `subagent` call (Go `agentTool` handler +
/// `runSubAgentMaybeBackground`).
pub async fn execute_subagent(
    runtime: &Arc<SubagentRuntime>,
    def_names: &[String],
    dynamic_mcp_names: &HashSet<String>,
    ctx: &ToolCtx,
    call: &ToolCall,
) -> proto::ToolResult {
    let params = match parse_subagent_params(&call.input) {
        Ok(params) => params,
        Err(err) => return error_result(call, &err),
    };
    if params.prompt.is_empty() {
        return error_result(call, "prompt is required");
    }
    if ctx.session_id.is_empty() {
        return error_result(call, "session id missing from context");
    }
    let Some(supervisor) = runtime.supervisor() else {
        return error_result(call, "subagent supervisor unavailable");
    };
    // Live-refresh custom agents from disk (stat fingerprint gated,
    // supervisor-held cache) and merge with the snapshot: discovered
    // definitions win same-id, previously-discovered deletions are
    // removed. Resolution below runs against the effective snapshot.
    let refresh = supervisor.refresh_custom_agents(&supervisor.snapshot_value());
    let snapshot = refresh.snapshot;
    // A malformed file whose derivable id matches this dispatch
    // names itself (path + parse message) instead of falling
    // through to `unknown subagent` — unless a valid discovered
    // definition for the id exists. Non-matching dispatches are
    // unaffected, and the global `<snapshot>` error key never
    // matches a dispatch. The path is printed once: discovery
    // messages already embed it (`parsing "<path>": …`), so the
    // `from <path>:` segment is added only when it does not.
    if !params.agent.is_empty()
        && !matches!(params.agent.as_str(), "read" | "write")
        && !refresh.discovered_ids.contains(&params.agent)
        && let Some(err) = refresh
            .errors
            .iter()
            .find(|err| err.key == params.agent && err.key != "<snapshot>")
    {
        let path_text = err.path.display().to_string();
        let text = if err.message.contains(&path_text) {
            format!(
                "custom agent {:?} failed to load: {}",
                params.agent, err.message
            )
        } else {
            format!(
                "custom agent {:?} failed to load from {}: {}",
                params.agent, path_text, err.message
            )
        };
        return error_result(call, &text);
    }
    let parent_agent = if ctx.agent_name.is_empty() {
        supervisor.main_agent()
    } else {
        ctx.agent_name.clone()
    };
    let resolved = match resolve_variant_with_mcp(
        &snapshot,
        &parent_agent,
        &params.agent,
        &params.description,
        def_names,
        dynamic_mcp_names,
    ) {
        Ok(resolved) => resolved,
        Err(text) => return error_result(call, &text),
    };

    // Model override: `provider/model#effort`. The parsed effort
    // rides into child resolution as the effort override (and onto
    // the child's `RunOptions`); resolution validates it against
    // the Go enum. With a fixed/stub provider the override only
    // changes the reported display model (resolution — and its
    // validation — is skipped, as before).
    let mut provider_override: Option<Arc<dyn Provider>> = None;
    let mut effort_override: Option<String> = None;
    // Copilot loop-mint id for this child (set when the resolved
    // kind is copilot with a stored oauth refresh token): rides
    // `RunOptions` so the step loop can force-mint on a 401 even
    // though the provider is pre-resolved here (Go mints per
    // agent run regardless of how the provider was built).
    let mut copilot_mint_provider: Option<String> = None;
    // The child's own selected-model value for 401-remint
    // provider rebuilds (set alongside the mint id above).
    let mut copilot_mint_selected: Option<Value> = None;
    // Catalog context window of the override model (real-resolution
    // path only; stub/fixed dispatch keeps `None`): the child's
    // budget trigger reads the override model's window, Go parity
    // (`call.Model.CatwalkCfg.ContextWindow`).
    let mut context_window: Option<i64> = None;
    // An explicit dispatch `params.model` always wins; otherwise
    // the resolved variant's own model (a custom agent's file
    // selection) becomes the override and runs through the same
    // parse + strict-resolution block. With a fixed/stub provider
    // it only changes the reported display model, as for params.
    let model_ref = if params.model.is_empty() {
        resolved.model.clone()
    } else {
        params.model.clone()
    };
    let mut model_display = if model_ref.is_empty() {
        supervisor.selected_model_display()
    } else {
        match parse_model_ref(&model_ref) {
            Ok((provider, model, effort)) => {
                if !effort.is_empty() {
                    effort_override = Some(effort.clone());
                }
                let display = format!("{provider}/{model}");
                if supervisor.fixed_or_stub_provider().is_none() {
                    let selected = serde_json::json!({
                        "provider": provider,
                        "model": model,
                    });
                    // Config-first resolution so a copilot entry
                    // can expiry-mint BEFORE the serving provider
                    // is built (Go `refreshTokenIfExpired` runs
                    // per agent run, children included); the
                    // minted token is written back and the
                    // config re-resolved so the built provider
                    // carries it.
                    let resolve_cfg = |snap: &Value| {
                        crate::provider::resolve_provider_config_with_effort(
                            snap,
                            &selected,
                            effort_override.as_deref(),
                        )
                    };
                    match resolve_cfg(&snapshot) {
                        Ok(mut cfg) => {
                            if cfg.copilot {
                                let oauth = snapshot
                                    .get("providers")
                                    .and_then(|providers| providers.get(&provider))
                                    .and_then(|entry| entry.get("oauth"))
                                    .cloned();
                                let mintable = oauth.as_ref().is_some_and(|oauth| {
                                    oauth
                                        .get("refresh_token")
                                        .and_then(Value::as_str)
                                        .is_some_and(|token| !token.is_empty())
                                });
                                if mintable {
                                    copilot_mint_provider = Some(provider.clone());
                                    copilot_mint_selected = Some(selected.clone());
                                    let expired = oauth.as_ref().is_some_and(|oauth| {
                                        crate::provider::oauth_token_is_expired(
                                            oauth,
                                            now_millis() / 1000,
                                        )
                                    });
                                    if expired {
                                        match supervisor.mint_copilot_token(&provider, false).await
                                        {
                                            // Re-resolve from the
                                            // registry snapshot (the
                                            // write-back already
                                            // landed there; the
                                            // dispatch-time clone
                                            // above is stale).
                                            Ok(_) => match resolve_cfg(
                                                &supervisor.config_snapshot_value(),
                                            ) {
                                                Ok(fresh) => cfg = fresh,
                                                Err(err) => {
                                                    return error_result(call, &err.message);
                                                }
                                            },
                                            Err(err) => return error_result(call, &err.message),
                                        }
                                    }
                                }
                            }
                            match crate::provider::provider_from_resolved_config(cfg) {
                                Ok(resolved_provider) => {
                                    provider_override = Some(resolved_provider)
                                }
                                Err(err) => return error_result(call, &err.message),
                            }
                        }
                        Err(err) => return error_result(call, &err.message),
                    }
                    context_window = Some(
                        crate::config_sync::ConfigSnapshot::from_value(snapshot.clone())
                            .context_window_for(&provider, &model),
                    );
                }
                display
            }
            Err(text) => return error_result(call, &text),
        }
    };

    // Child session: resume the named session when it links back to
    // this parent, else create a fresh linked session titled from
    // the description in the parent session's directory. The
    // existing-entry lookup runs first (linkage errors still surface
    // after model resolution, as before) so the reuse below can read
    // the resumed entry's stored run options before the opts
    // construction; fresh entries then seed from the (possibly
    // reused) locals.
    let resumed_entry = if !params.session_id.is_empty() {
        let linked = supervisor
            .child_session(&params.session_id)
            .is_some_and(|session| {
                session.parent_session_id.as_deref() == Some(ctx.session_id.as_str())
            });
        if !linked {
            return error_result(
                call,
                &format!("unknown subagent session {:?}", params.session_id),
            );
        }
        runtime.entry_by_session(&ctx.session_id, &params.session_id)
    } else {
        None
    };

    // Resume reuse: with no new model supplied, a resumed entry's
    // stored run options still carry the previous dispatch's
    // provider/effort overrides. Reuse each stored field only where
    // it is `Some`; a stored `None` stays `None`. The fields are not
    // independent fallbacks, though: a reused provider `Arc` was
    // resolved at dispatch time with that dispatch's effort already
    // baked into its client config, and it short-circuits the run's
    // own resolution (`step_provider`), so a stored effort of `None`
    // beside a `Some` provider loses nothing — the baked effort rides
    // the `Arc`. A stored provider of `None` beside a `Some` effort
    // instead leaves the run to resolve fresh from the snapshot's
    // selected model with the reused effort as its strict override.
    // The entry's stored model display is reused on the same
    // condition. An explicit `params.model` always wins (the
    // override block above already resolved it);
    // variant/permissions/tool-allow derivation is untouched. The
    // `set_run_opts` overwrite after a successful claim (below)
    // keeps the slot current for the next resume.
    // (A freshly resolved variant model outranks the stored reuse:
    // the override block above already resolved it for this
    // dispatch, so reuse applies only when neither the call nor
    // the variant carried a model.)
    if params.model.is_empty()
        && resolved.model.is_empty()
        && let Some(entry) = &resumed_entry
        && let Some(stored) = entry.run_opts()
    {
        if let Some(stored_provider) = stored.provider_override.clone() {
            provider_override = Some(stored_provider);
        }
        if let Some(stored_effort) = stored.effort_override.clone() {
            effort_override = Some(stored_effort);
        }
        if let Some(stored_cw) = stored.context_window {
            context_window = Some(stored_cw);
        }
        if let Some(stored_mint) = stored.copilot_mint_provider.clone() {
            copilot_mint_provider = Some(stored_mint);
        }
        if let Some(stored_selected) = stored.copilot_mint_selected.clone() {
            copilot_mint_selected = Some(stored_selected);
        }
        model_display = entry.model_display();
    }

    let entry = match resumed_entry {
        Some(entry) => entry,
        None if !params.session_id.is_empty() => {
            let entry = Arc::new(DispatchedEntry::new(
                runtime.dispatch_label(&call.id),
                params.session_id.clone(),
                ctx.session_id.clone(),
                resolved.access.clone(),
                model_display.clone(),
                supervisor.workspace_token(),
            ));
            runtime.register(entry.clone());
            entry
        }
        None => {
            let directory = supervisor.session_directory_for(&ctx.session_id);
            let directory_string = directory.display().to_string();
            // Deterministic child id from the parent assistant message
            // + this tool call (Go `CreateAgentToolSessionID`), so a
            // resume after restart re-derives the same session.
            let child_id = if ctx.message_id.is_empty() {
                crate::workspace::new_uuid()
            } else {
                agent_tool_session_id(&ctx.message_id, &call.id)
            };
            let child = match supervisor.create_child_session(
                &child_id,
                &ctx.session_id,
                &resolved.title,
                Some(&directory_string),
            ) {
                Ok(child) => child,
                Err(err) => return error_result(call, &format!("create session: {err}")),
            };
            let entry = Arc::new(DispatchedEntry::new(
                runtime.dispatch_label(&call.id),
                child.id.clone(),
                ctx.session_id.clone(),
                resolved.access.clone(),
                model_display.clone(),
                supervisor.workspace_token(),
            ));
            runtime.register(entry.clone());
            entry
        }
    };

    let opts = crate::supervisor::RunOptions {
        tool_allow: Some(resolved.allow.clone()),
        agent_label: resolved.agent_label.clone(),
        provider_override,
        effort_override,
        context_window,
        copilot_mint_provider,
        copilot_mint_selected,
        is_subagent: true,
        report_part: None,
        channel: None,
        // A child spawned from a channel turn inherits the turn's
        // origin (Go context inheritance): defs scoping and the
        // execution-layer refusal in `execute_mcp_tool` must cover
        // delegated runs, not just the top-level channel turn.
        channel_origin: ctx.channel_origin.clone(),
        agent_instructions: resolved.system_prompt.clone(),
        agent_base_prompt: resolved.base_prompt.clone(),
        // Fresh from THIS dispatch's resolution (never the stored
        // resume opts): a file edit changing base/`allowed_mcp`
        // between dispatch and resume takes effect on resume.
        // Pairing with a reused stored provider is coherent —
        // provider identity is independent of MCP admission.
        allowed_mcp_override: resolved.allowed_mcp.clone(),
    };

    let background_after = runtime.background_after();
    let Some((token, generation)) = entry.claim() else {
        return error_result(
            call,
            &format!("subagent {:?} is already running", entry.label),
        );
    };
    // Only a claimed generation may overwrite the stored opts: the
    // refused-claim return above must leave the slot untouched, or a
    // later model-less resume would silently inherit this refused
    // call's provider/model/effort instead of the running dispatch's.
    // Both dispatch branches below consume the local `opts`; the slot
    // is read only by a future resume's reuse.
    entry.set_run_opts(opts.clone());
    // Same post-claim discipline for the report display model: a
    // resumed generation dispatching with a different params or
    // variant model must report THIS generation's model, not the
    // entry's first-dispatch display.
    entry.set_model_display(&model_display);

    // Headless runs block (Go `runSubAgentMaybeBackground`: a
    // non-interactive run exits before a later report turn could
    // arrive, so the background request and the auto-background
    // threshold are both ignored and the call runs inline).
    let interactive = supervisor.is_interactive();

    if params.background && interactive {
        // Detached from the start: the notice returns immediately
        // and the report lands when the run settles.
        run_dispatched(
            runtime.clone(),
            supervisor.clone(),
            entry.clone(),
            generation,
            token,
            params.prompt.clone(),
            opts,
        );
        let metadata = background_metadata(
            &entry.label,
            true,
            &entry.access,
            &params.prompt,
            &entry.session_id,
        );
        return text_result(
            call,
            background_notice_text(&entry.label, Duration::ZERO),
            metadata,
        );
    }

    entry.run_inline(generation);
    // The claim token is detached from the parent turn; this
    // watcher is what cascades a parent cancel into the inline
    // run (and disarms at detach, so a backgrounded child
    // survives a later parent cancel).
    spawn_parent_cancel_watcher(entry.clone(), generation, ctx.run_token.clone());
    run_dispatched(
        runtime.clone(),
        supervisor.clone(),
        entry.clone(),
        generation,
        token,
        params.prompt.clone(),
        opts,
    );

    // Inline wait with the auto-background threshold (Go
    // `runSubAgentMaybeBackground`): finish first → take the
    // outcome; threshold first → detach and return the notice;
    // parent cancel first → stop the entry, surface cancellation,
    // write no report. A non-interactive run has no threshold
    // arm: it always blocks to settlement (or parent cancel).
    if !interactive {
        return tokio::select! {
            biased;
            _ = ctx.run_token.cancelled() => {
                entry.stop("the parent turn was cancelled");
                entry.wait_settled(generation).await;
                error_result(call, "context canceled")
            }
            _ = entry.wait_settled(generation) => {
                inline_result(call, &entry, runtime.retained_ttl())
            }
        };
    }
    tokio::select! {
        biased;
        _ = ctx.run_token.cancelled() => {
            entry.stop("the parent turn was cancelled");
            entry.wait_settled(generation).await;
            error_result(call, "context canceled")
        }
        _ = entry.wait_settled(generation) => {
            inline_result(call, &entry, runtime.retained_ttl())
        }
        _ = tokio::time::sleep(background_after) => {
            if entry.detach(generation) {
                let metadata = background_metadata(
                    &entry.label,
                    true,
                    &entry.access,
                    &params.prompt,
                    &entry.session_id,
                );
                text_result(
                    call,
                    background_notice_text(&entry.label, background_after),
                    metadata,
                )
            } else {
                inline_result(call, &entry, runtime.retained_ttl())
            }
        }
    }
}

/// The inline tool result for a settled run (Go `entry.result()` →
/// `subAgentResponse`): the child's text, or its failure text.
fn inline_result(
    call: &ToolCall,
    entry: &DispatchedEntry,
    retained_ttl: Duration,
) -> proto::ToolResult {
    let outcome = entry.outcome().unwrap_or(ChildOutcome {
        content: SUBAGENT_NO_OUTPUT.to_string(),
        is_error: true,
        cancelled: false,
        retainable: false,
    });
    let metadata = background_metadata(&entry.label, false, &entry.access, "", &entry.session_id);
    if entry.state() == DispatchState::Retained {
        let content = format!(
            "{}\n\nThe subagent stopped before finishing, but its context is \
             retained and resumable: continue it with sessionID \"{}\" within {} \
             seconds.",
            outcome.content,
            entry.session_id,
            retained_ttl.as_secs()
        );
        let mut result = error_result(call, &content);
        result.metadata = metadata;
        return result;
    }
    let mut result = if outcome.is_error {
        let mut result = error_result(call, &outcome.content);
        result.metadata = metadata;
        result
    } else {
        text_result(call, outcome.content.clone(), metadata)
    };
    result.is_error = outcome.is_error;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::Broker;
    use crate::db::{CreateSessionParams, Db};
    use crate::provider::{
        NotConfiguredProvider, Provider, ProviderCtx, ProviderError, ProviderPart, ProviderRequest,
        ProviderStream,
    };
    use crate::supervisor::Supervisor;
    use crate::workspace::Registry;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    // --- Pure helpers -------------------------------------------------------

    #[test]
    fn parse_model_ref_splits_provider_model_effort() {
        assert_eq!(
            parse_model_ref("openai/gpt-x#high").expect("parses"),
            ("openai".into(), "gpt-x".into(), "high".into())
        );
        assert_eq!(
            parse_model_ref("anthropic/claude-x").expect("parses"),
            ("anthropic".into(), "claude-x".into(), String::new())
        );
        // Model ids may carry further slashes (split on the first).
        assert_eq!(
            parse_model_ref("openai/org/model").expect("parses"),
            ("openai".into(), "org/model".into(), String::new())
        );
    }

    #[test]
    fn parse_model_ref_errors_are_go_texts() {
        assert_eq!(
            parse_model_ref("noslash").expect_err("no separator"),
            "model reference \"noslash\" is missing a provider/model separator"
        );
        assert_eq!(
            parse_model_ref("/model").expect_err("empty provider"),
            "model reference \"/model\" has an empty provider"
        );
        assert_eq!(
            parse_model_ref("prov/").expect_err("empty model"),
            "model reference \"prov/\" has an empty model"
        );
        assert_eq!(
            parse_model_ref("prov/model#").expect_err("empty effort"),
            "model reference \"prov/model#\" has an empty effort"
        );
    }

    #[test]
    fn background_label_takes_the_call_id_tail() {
        assert_eq!(background_label("toolcall123456"), "agent-123456");
        assert_eq!(background_label("call_abcdef99"), "agent-cdef99");
        assert_eq!(background_label("x"), "agent-x");
        assert!(background_label("").starts_with("agent-"));
    }

    #[test]
    fn go_duration_and_notice_texts_match_go() {
        assert_eq!(go_duration_string(Duration::ZERO), "0s");
        assert_eq!(go_duration_string(Duration::from_millis(100)), "100ms");
        assert_eq!(go_duration_string(Duration::from_secs(60)), "1m0s");
        assert_eq!(go_duration_string(Duration::from_secs(90)), "1m30s");
        assert_eq!(go_duration_string(Duration::from_secs(5)), "5s");
        assert_eq!(
            background_notice_text("agent-abc123", Duration::from_secs(60)),
            "Still working after 1m0s, so this subagent moved to the background as \
             \"agent-abc123\". Its report arrives under that label when it finishes and \
             wakes you, so carry on with anything that does not need it, then end your \
             turn. Do not sleep or poll to wait for it."
        );
    }

    #[test]
    fn resolve_read_defaults_and_strips_delegation_surface() {
        let snapshot = serde_json::json!({});
        let defs = vec![
            "shell".to_string(),
            "read".to_string(),
            "subagent".to_string(),
            "question".to_string(),
        ];
        let resolved =
            resolve_variant(&snapshot, "coder", "", "look around", &defs).expect("read resolves");
        assert_eq!(resolved.access, "read");
        assert_eq!(resolved.agent_label, "task");
        assert_eq!(resolved.title, "look around");
        assert_eq!(
            resolved.allow,
            vec!["read", "grep", "glob", "skill", "shell", "search"]
        );
    }

    #[test]
    fn resolve_read_uses_snapshot_task_allowlist_when_present() {
        let snapshot = serde_json::json!({
            "agents": {"task": {"allowed_tools": ["read", "shell", "subagent"]}}
        });
        let resolved = resolve_variant(&snapshot, "coder", "read", "", &[]).expect("resolves");
        assert_eq!(resolved.allow, vec!["read", "shell"]);
        assert_eq!(resolved.title, "New Agent Session");
    }

    #[test]
    fn resolve_write_uses_coder_allowlist_minus_subagent() {
        let snapshot = serde_json::json!({
            "agents": {"coder": {"allowed_tools": ["read", "write", "edit", "subagent", "question"]}}
        });
        let resolved =
            resolve_variant(&snapshot, "coder", "write", "fix it", &[]).expect("write resolves");
        assert_eq!(resolved.access, "write");
        assert_eq!(resolved.allow, vec!["read", "write", "edit"]);
    }

    #[test]
    fn resolve_plan_parent_refuses_write_verbatim() {
        let snapshot = serde_json::json!({});
        let err = resolve_variant(&snapshot, "plan", "write", "", &[]).expect_err("refused");
        assert_eq!(
            err,
            "plan mode subagents are read-only; omit access or pass \"read\""
        );
        // Read still resolves under plan.
        assert!(resolve_variant(&snapshot, "plan", "read", "", &[]).is_ok());
    }

    #[test]
    fn resolve_variant_fallbacks_and_explicit_lists_exclude_dynamic_mcp() {
        // Dynamic MCP names never enter a variant allowlist —
        // not via the write variant's every-defs fallback, not
        // via a custom agent's unrestricted fallback, and not
        // via an explicit list. The gate re-admits admitted
        // tools through `allowed_mcp` instead.
        let dynamic: HashSet<String> = ["mcp_mock_echo".to_string()].into_iter().collect();
        let defs: Vec<String> = ["shell", "read", "mcp_mock_echo", "subagent", "question"]
            .iter()
            .map(|name| (*name).to_string())
            .collect();
        let snapshot = serde_json::json!({
            "agents": {
                "coder": {},
                "open": {"name": "Open"},
                "listed": {"name": "Listed", "allowed_tools": ["read", "mcp_mock_echo"]},
            }
        });
        let write = resolve_variant_with_mcp(&snapshot, "coder", "write", "", &defs, &dynamic)
            .expect("write resolves");
        assert!(
            write.allow.iter().any(|name| name == "shell"),
            "fallback keeps static defs: {:?}",
            write.allow
        );
        assert!(
            !write.allow.iter().any(|name| name == "mcp_mock_echo"),
            "write fallback excludes dynamic: {:?}",
            write.allow
        );
        let open = resolve_variant_with_mcp(&snapshot, "coder", "open", "", &defs, &dynamic)
            .expect("custom resolves");
        assert!(
            !open.allow.iter().any(|name| name == "mcp_mock_echo"),
            "custom fallback excludes dynamic: {:?}",
            open.allow
        );
        let listed = resolve_variant_with_mcp(&snapshot, "coder", "listed", "", &defs, &dynamic)
            .expect("custom resolves");
        assert_eq!(listed.allow, vec!["read"], "explicit dynamic name stripped");
    }

    #[test]
    fn resolve_unknown_and_custom_rules() {
        let snapshot = serde_json::json!({
            "agents": {
                "reviewer": {"name": "Reviewer", "allowed_tools": ["read", "grep"]},
                "editor": {"name": "Editor", "allowed_tools": ["read", "edit"]},
                "gone": {"name": "Gone", "disabled": true, "allowed_tools": ["read"]},
            },
            "options": {"disabled_tools": ["grep"]},
        });
        let err = resolve_variant(&snapshot, "coder", "nope", "", &[]).expect_err("unknown");
        assert_eq!(err, "unknown subagent \"nope\"");
        let err = resolve_variant(&snapshot, "coder", "gone", "", &[]).expect_err("disabled");
        assert_eq!(err, "unknown subagent \"gone\"");

        let reviewer =
            resolve_variant(&snapshot, "coder", "reviewer", "", &[]).expect("custom resolves");
        assert_eq!(reviewer.access, "read");
        assert_eq!(reviewer.title, "Reviewer");
        assert_eq!(reviewer.allow, vec!["read"], "disabled_tools stripped");

        let editor =
            resolve_variant(&snapshot, "coder", "editor", "", &[]).expect("custom resolves");
        assert_eq!(editor.access, "write");

        // Plan parent: read-only custom passes, write-capable refuses.
        assert!(resolve_variant(&snapshot, "plan", "reviewer", "", &[]).is_ok());
        let err = resolve_variant(&snapshot, "plan", "editor", "", &[]).expect_err("plan refuse");
        assert_eq!(
            err,
            "subagent \"editor\" is not read-only and cannot run in plan mode"
        );
    }

    #[test]
    fn custom_read_only_and_can_write_mirror_go() {
        assert!(!custom_read_only(None), "nil list is every tool");
        assert!(custom_read_only(Some(&[])));
        assert!(custom_read_only(Some(&[
            "read".into(),
            "subagent".into(),
            "question".into(),
            "glob".into(),
            "grep".into()
        ])));
        // Go `customReadOnly` is exactly {glob, grep, read}: unlike
        // the builtin read variant's task surface, `search` does
        // not count read-only for a custom agent.
        assert!(!custom_read_only(Some(&["search".into()])));
        assert!(!custom_read_only(Some(&["skill".into()])));
        assert!(!custom_read_only(Some(&["read".into(), "shell".into()])));
        assert!(custom_can_write(Some(&["write".into()])));
        assert!(custom_can_write(Some(&["read".into(), "edit".into()])));
        assert!(!custom_can_write(Some(&["read".into()])));
        assert!(!custom_can_write(None));
    }

    #[test]
    fn params_parse_names_fields() {
        let ok = parse_subagent_params(
            r#"{"agent":"read","description":"d","prompt":"p","background":true,"model":"a/b#c","sessionID":"s9"}"#,
        )
        .expect("parses");
        assert_eq!(ok.agent, "read");
        assert!(ok.background);
        assert_eq!(ok.session_id, "s9");
        let err = parse_subagent_params(r#"{"prompt":3}"#).expect_err("wrong type");
        assert_eq!(err, "invalid subagent parameter: prompt must be a string");
        let err = parse_subagent_params(r#"{"background":"yes"}"#).expect_err("wrong type");
        assert_eq!(
            err,
            "invalid subagent parameter: background must be a boolean"
        );
    }

    #[test]
    fn tool_def_carries_template_and_required_fields() {
        let def = subagent_tool_def();
        assert_eq!(def.name, "subagent");
        assert!(
            def.description.contains("Launch a `subagent`"),
            "template core: {}",
            def.description
        );
        assert_eq!(
            def.input_schema["required"],
            serde_json::json!(["description", "prompt"])
        );
        for field in [
            "agent",
            "description",
            "prompt",
            "sessionID",
            "background",
            "model",
        ] {
            assert!(
                def.input_schema["properties"].get(field).is_some(),
                "schema carries {field}"
            );
        }
    }

    // --- Harness ------------------------------------------------------------

    enum ChildBehavior {
        Text(String),
        Block,
        Delayed {
            delay: Duration,
            text: String,
            usage: crate::provider::Usage,
        },
        /// Delayed reply echoing the child request's prompt, so
        /// parallel siblings stay distinguishable by their task.
        DelayedEcho {
            delay: Duration,
        },
    }

    /// Provider distinguishing parent requests (scripted steps from
    /// a queue, each with an optional pre-parts delay) from child
    /// requests (a scripted queue when set, else one behavior),
    /// recording every request.
    struct DistinguishingProvider {
        parent_session: String,
        parent_steps: Mutex<VecDeque<(Vec<ProviderPart>, Duration)>>,
        child_steps: Mutex<VecDeque<Vec<ProviderPart>>>,
        child: ChildBehavior,
        requests: Mutex<Vec<ProviderRequest>>,
    }

    impl DistinguishingProvider {
        fn requests(&self) -> Vec<ProviderRequest> {
            self.requests.lock().expect("requests mutex").clone()
        }

        fn child_requests(&self) -> Vec<ProviderRequest> {
            self.requests
                .lock()
                .expect("requests mutex")
                .iter()
                .filter(|req| req.session_id != self.parent_session)
                .cloned()
                .collect()
        }
    }

    impl Provider for DistinguishingProvider {
        fn stream<'a>(
            &'a self,
            ctx: &'a ProviderCtx,
            req: ProviderRequest,
        ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>>
        {
            self.requests
                .lock()
                .expect("requests mutex")
                .push(req.clone());
            let token = ctx.token.clone();
            if req.session_id == self.parent_session {
                let (parts, delay) = self
                    .parent_steps
                    .lock()
                    .expect("steps mutex")
                    .pop_front()
                    .unwrap_or_else(|| {
                        (
                            vec![
                                ProviderPart::Text("parent done".to_string()),
                                ProviderPart::finish("end_turn"),
                            ],
                            Duration::ZERO,
                        )
                    });
                Box::pin(async move {
                    let stream: ProviderStream = Box::pin(async_stream::stream! {
                        if delay > Duration::ZERO {
                            let elapsed = tokio::select! {
                                biased;
                                _ = token.cancelled() => false,
                                _ = tokio::time::sleep(delay) => true,
                            };
                            if !elapsed {
                                return;
                            }
                        }
                        for part in parts {
                            yield part;
                        }
                    });
                    Ok(stream)
                })
            } else if let Some(parts) = self
                .child_steps
                .lock()
                .expect("child steps mutex")
                .pop_front()
            {
                Box::pin(async move {
                    let stream: ProviderStream = Box::pin(futures_util::stream::iter(parts));
                    Ok(stream)
                })
            } else {
                match &self.child {
                    ChildBehavior::Text(text) => {
                        let text = text.clone();
                        Box::pin(async move {
                            let stream: ProviderStream = Box::pin(async_stream::stream! {
                                yield ProviderPart::Text(text);
                                yield ProviderPart::finish("end_turn");
                            });
                            Ok(stream)
                        })
                    }
                    ChildBehavior::Block => Box::pin(async move {
                        // Never yields: the run loop's token race is
                        // the only way out (the stream itself ignores
                        // the token, like a hung provider transport).
                        let stream: ProviderStream =
                            Box::pin(futures_util::stream::pending::<ProviderPart>());
                        Ok(stream)
                    }),
                    ChildBehavior::DelayedEcho { delay } => {
                        let delay = *delay;
                        let text = format!("echo:{}", req.prompt);
                        Box::pin(async move {
                            let stream: ProviderStream = Box::pin(async_stream::stream! {
                                let elapsed = tokio::select! {
                                    biased;
                                    _ = token.cancelled() => false,
                                    _ = tokio::time::sleep(delay) => true,
                                };
                                if elapsed {
                                    yield ProviderPart::Text(text);
                                    yield ProviderPart::Finish {
                                        reason: "end_turn".to_string(),
                                        usage: crate::provider::Usage::default(),
                                    };
                                }
                            });
                            Ok(stream)
                        })
                    }
                    ChildBehavior::Delayed { delay, text, usage } => {
                        let delay = *delay;
                        let text = text.clone();
                        let usage = usage.clone();
                        Box::pin(async move {
                            let stream: ProviderStream = Box::pin(async_stream::stream! {
                                let elapsed = tokio::select! {
                                    biased;
                                    _ = token.cancelled() => false,
                                    _ = tokio::time::sleep(delay) => true,
                                };
                                if elapsed {
                                    yield ProviderPart::Text(text);
                                    yield ProviderPart::Finish {
                                        reason: "end_turn".to_string(),
                                        usage,
                                    };
                                }
                            });
                            Ok(stream)
                        })
                    }
                }
            }
        }
    }

    struct Harness {
        supervisor: Supervisor,
        registry: Registry,
        broker: Broker,
        ws_id: String,
        data_dir: std::path::PathBuf,
        parent_session: String,
    }

    fn harness(tag: &str, provider: Arc<DistinguishingProvider>, config: Option<Value>) -> Harness {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-subagent-{}-{tag}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        if let Some(value) = &config {
            std::fs::write(
                data_dir.join("crush.json"),
                serde_json::to_string(value).expect("serialize config fixture"),
            )
            .expect("write config fixture");
        }
        let registry = Registry::new(data_dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                config: None,
                ..Default::default()
            })
            .expect("create workspace");
        let broker = Broker::new();
        let provider_dyn: Arc<dyn Provider> = provider.clone();
        let supervisor = Supervisor::new(
            ws.id.clone(),
            registry.clone(),
            broker.clone(),
            provider_dyn,
        )
        .with_fixed_provider();
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        Harness {
            supervisor,
            registry,
            broker,
            ws_id: ws.id,
            data_dir,
            parent_session,
        }
    }

    fn tool_call_step(id: &str, input: Value) -> Vec<ProviderPart> {
        vec![
            ProviderPart::ToolCall {
                id: id.to_string(),
                name: "subagent".to_string(),
                input: input.to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ]
    }

    fn db_messages(h: &Harness, session_id: &str) -> Vec<crate::db::Message> {
        h.registry
            .with_db(&h.ws_id, |db: &Db| {
                db.list_messages(session_id)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))
            })
            .expect("list messages")
    }

    fn parts_of(row: &crate::db::Message) -> Vec<Value> {
        serde_json::from_str::<Vec<Value>>(&row.parts).unwrap_or_default()
    }

    fn tool_results(h: &Harness, session_id: &str) -> Vec<Value> {
        let mut out = Vec::new();
        for row in db_messages(h, session_id) {
            for part in parts_of(&row) {
                if part["type"] == "tool_result" {
                    out.push(part["data"].clone());
                }
            }
        }
        out
    }

    fn subagent_reports(h: &Harness, session_id: &str) -> Vec<Value> {
        let mut out = Vec::new();
        for row in db_messages(h, session_id) {
            for part in parts_of(&row) {
                if part["type"] == "sub_agent_report" {
                    out.push(part["data"].clone());
                }
            }
        }
        out
    }

    async fn wait_until(mut pred: impl FnMut() -> bool, what: &str) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pred() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn distinguishing(
        parent_session: &str,
        steps: Vec<Vec<ProviderPart>>,
        child: ChildBehavior,
    ) -> Arc<DistinguishingProvider> {
        Arc::new(DistinguishingProvider {
            parent_session: parent_session.to_string(),
            parent_steps: Mutex::new(
                steps
                    .into_iter()
                    .map(|parts| (parts, Duration::ZERO))
                    .collect(),
            ),
            child_steps: Mutex::new(VecDeque::new()),
            child,
            requests: Mutex::new(Vec::new()),
        })
    }

    #[tokio::test]
    async fn sync_read_subagent_returns_child_text_and_links_session() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "investigate", "prompt": "look into it"}),
            )],
            ChildBehavior::Text("child answer".to_string()),
        );
        let h = harness("sync", provider.clone(), None);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-sync",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");

        // Child ran in its own session with parent linkage, title
        // from the description, and the parent's directory.
        let children = provider.child_requests();
        assert!(!children.is_empty(), "child provider saw a request");
        let child_session_id = children[0].session_id.clone();
        let child_row = h
            .registry
            .with_db(&h.ws_id, |db: &Db| {
                db.get_session(&child_session_id)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))
            })
            .expect("get child")
            .expect("child session row");
        assert_eq!(
            child_row.parent_session_id.as_deref(),
            Some(h.parent_session.as_str())
        );
        assert_eq!(child_row.title, "investigate");
        assert_eq!(
            child_row.directory.as_deref(),
            Some(h.data_dir.display().to_string().as_str())
        );
        // The child id is deterministic: parent assistant message
        // id + "$$" + tool call id (Go `CreateAgentToolSessionID`).
        let assistant_id = db_messages(&h, &h.parent_session)
            .into_iter()
            .find(|row| {
                parts_of(row)
                    .iter()
                    .any(|part| part["type"] == "tool_call" && part["data"]["id"] == "c1")
            })
            .expect("assistant message carrying c1")
            .id;
        assert_eq!(
            child_session_id,
            agent_tool_session_id(&assistant_id, "c1"),
            "deterministic child session id"
        );

        // The parent transcript carries the tool call and the
        // child's text as its result.
        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("subagent result persisted");
        assert_eq!(result["content"], "child answer", "{result}");
        assert_ne!(result["is_error"], Value::Bool(true), "{result}");

        // Recursive delegation: the child request offered no
        // `subagent` (or `question`) tool; the parent request did.
        let child_tools: Vec<String> = children[0].tools.iter().map(|t| t.name.clone()).collect();
        assert!(
            !child_tools.iter().any(|n| n == "subagent"),
            "{child_tools:?}"
        );
        assert!(
            !child_tools.iter().any(|n| n == "question"),
            "{child_tools:?}"
        );
        let parent_tools: Vec<String> = provider
            .requests()
            .iter()
            .find(|req| req.session_id == h.parent_session)
            .expect("parent request")
            .tools
            .iter()
            .map(|t| t.name.clone())
            .collect();
        assert!(
            parent_tools.iter().any(|n| n == "subagent"),
            "{parent_tools:?}"
        );
    }

    #[tokio::test]
    async fn plan_parent_write_variant_is_refused_without_child_session() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"agent": "write", "description": "edit things", "prompt": "change files"}),
            )],
            ChildBehavior::Text("must not run".to_string()),
        );
        let h = harness("planwrite", provider.clone(), None);
        h.supervisor.set_main_agent("plan").expect("plan agent");

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-plan",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");

        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("refusal persisted");
        assert_eq!(
            result["content"],
            "plan mode subagents are read-only; omit access or pass \"read\""
        );
        assert_eq!(result["is_error"], Value::Bool(true));
        assert!(
            provider.child_requests().is_empty(),
            "no child run happened: {:?}",
            provider.child_requests()
        );
    }

    #[tokio::test]
    async fn parent_cancel_cascades_to_blocked_sync_child() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "blocker", "prompt": "wait forever"}),
            )],
            ChildBehavior::Block,
        );
        let h = harness("cancel", provider.clone(), None);
        let mut sub = h.broker.subscribe(&h.ws_id);

        let sup = h.supervisor.clone();
        let parent_session = h.parent_session.clone();
        let handle = tokio::spawn(async move {
            sup.run(
                &sup.workspace_token(),
                &parent_session,
                "delegate",
                "run-cancel",
            )
            .await
        });

        // Wait until the child provider is blocked on its token.
        wait_until(
            || !provider.child_requests().is_empty(),
            "child request to arrive",
        )
        .await;
        let child_session_id = provider.child_requests()[0].session_id.clone();

        h.supervisor.cancel(&h.parent_session);

        let rc = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("parent run ends promptly after cancel (no hang)")
            .expect("task joins")
            .expect("terminal payload");
        assert!(rc.cancelled, "{rc:?}");

        // The child ends cancelled promptly too: no longer busy.
        wait_until(
            || !h.supervisor.is_busy(&child_session_id),
            "child session to leave busy state",
        )
        .await;
        assert!(
            !h.supervisor.is_busy(&child_session_id),
            "child must not stay busy"
        );

        // Exactly one parent terminal for the run.
        let mut terminals = 0;
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(50), sub.recv()).await {
                Ok(Some(payload))
                    if payload.payload_type == crate::events::payload_type::RUN_COMPLETE
                        && payload.payload["payload"]["run_id"] == "run-cancel" =>
                {
                    terminals += 1;
                }
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {}
            }
        }
        assert_eq!(terminals, 1, "exactly one parent terminal");
    }

    #[tokio::test]
    async fn detached_subagent_reports_into_parent_session_once() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "slow lookup", "prompt": "take your time"}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(400),
                text: "late answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        let h = harness("detach", provider.clone(), None);
        h.supervisor
            .set_subagent_background_after(Duration::from_millis(100));

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-detach",
            ),
        )
        .await
        .expect("parent run completes without waiting for the child")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");

        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("background notice persisted");
        let content = result["content"].as_str().expect("notice text");
        assert!(content.contains("moved to the background"), "{content}");
        assert!(content.contains("100ms"), "{content}");

        // The child later completes and records exactly one report.
        let parent_session = h.parent_session.clone();
        let registry = h.registry.clone();
        let ws_id = h.ws_id.clone();
        wait_until(
            || {
                registry
                    .with_db(&ws_id, |db: &Db| {
                        db.list_messages(&parent_session)
                            .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))
                    })
                    .map(|rows| {
                        rows.iter()
                            .flat_map(parts_of)
                            .filter(|part| part["type"] == "sub_agent_report")
                            .count()
                            == 1
                    })
                    .unwrap_or(false)
            },
            "subagent report to land in the parent session",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["output"], "late answer");
        assert_ne!(reports[0]["failed"], Value::Bool(true), "{reports:?}");
        assert!(
            reports[0]["label"]
                .as_str()
                .is_some_and(|l| l.ends_with("-agent-c1")),
            "named label: {reports:?}"
        );

        // The wake turn ran: a later parent request carries the
        // report as its prompt (Go `runReport` PromptText).
        wait_until(
            || {
                provider.requests().iter().any(|req| {
                    req.session_id == h.parent_session
                        && req.prompt.contains("<subagent-report")
                        && req.prompt.contains("late answer")
                })
            },
            "wake-turn provider request carrying the report",
        )
        .await;
        // Exactly one report part even after the wake turn.
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "wake turn to finish",
        )
        .await;
        assert_eq!(
            subagent_reports(&h, &h.parent_session).len(),
            1,
            "wake turn must not duplicate the report"
        );
    }

    #[tokio::test]
    async fn background_true_returns_notice_immediately_and_reports() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(200),
                text: "bg answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        let h = harness("bgtrue", provider.clone(), None);

        let started = Instant::now();
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-bg",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "background=true must not wait for the child ({:?})",
            started.elapsed()
        );

        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("notice persisted");
        let content = result["content"].as_str().expect("notice text");
        assert!(content.contains("0s"), "{content}");
        let meta: Value = serde_json::from_str(result["metadata"].as_str().expect("metadata"))
            .expect("meta json");
        assert_eq!(meta["backgrounded"], Value::Bool(true), "{meta}");
        let child_session_id = meta["session_id"].as_str().expect("session id").to_string();

        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "background report to land",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["output"], "bg answer");
        // The reported child session is the one named in metadata.
        assert_eq!(
            provider.child_requests()[0].session_id,
            child_session_id,
            "child ran in the metadata session"
        );
    }

    /// #1: a detached child settling while the parent turn is
    /// still running queues its report into that turn (folded at
    /// the step boundary / handed off as the successor turn), so
    /// the parent reacts to it with NO new user prompt — pre-fix
    /// the busy wake was refused and the report only recorded
    /// into the transcript, never waking the parent.
    #[tokio::test]
    async fn busy_parent_detached_report_wakes_parent_without_new_prompt() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg lookup", "prompt": "take your time", "background": true}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(400),
                text: "late report answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        // The parent's second step blocks for 3s, keeping the
        // first turn live and busy across the child's settle.
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_back((
                vec![
                    ProviderPart::Text("still working".to_string()),
                    ProviderPart::Finish {
                        reason: "end_turn".to_string(),
                        usage: crate::provider::Usage {
                            output_tokens: 500,
                            total_tokens: 500,
                            ..Default::default()
                        },
                    },
                ],
                Duration::from_secs(3),
            ));
        let h = harness("busyreport", provider.clone(), None);

        let sup = h.supervisor.clone();
        let parent_session = h.parent_session.clone();
        let handle = tokio::spawn(async move {
            sup.run(
                &sup.workspace_token(),
                &parent_session,
                "delegate",
                "run-busyreport",
            )
            .await
        });

        // The child settles while the parent is busy: its report
        // queues (hidden, so one queued prompt) instead of being
        // refused into a bare transcript record.
        wait_until(
            || h.supervisor.queued_prompts(&h.parent_session) == 1,
            "detached report to queue behind the busy parent",
        )
        .await;

        let rc = tokio::time::timeout(Duration::from_secs(15), handle)
            .await
            .expect("parent run completes")
            .expect("task joins")
            .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");

        // Exactly one report part landed, as the folded/handoff
        // user message (not a duplicate transcript record).
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["output"], "late report answer");

        // No new user prompt was submitted: the only text user
        // message is the original "delegate".
        let text_prompts: Vec<String> = db_messages(&h, &h.parent_session)
            .iter()
            .filter(|row| row.role == "user")
            .flat_map(parts_of)
            .filter(|part| part["type"] == "text")
            .map(|part| {
                part["data"]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert_eq!(
            text_prompts,
            vec!["delegate".to_string()],
            "{text_prompts:?}"
        );

        // The parent reacted with no new prompt: a later parent
        // provider request carries the report as its prompt (the
        // handoff successor wake turn).
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "report successor turn to finish",
        )
        .await;
        assert!(
            provider.requests().iter().any(|req| {
                req.session_id == h.parent_session
                    && req.prompt.contains("<subagent-report")
                    && req.prompt.contains("late report answer")
            }),
            "next parent provider request must carry the queued report: {:?}",
            provider
                .requests()
                .iter()
                .map(|r| (r.session_id.clone(), r.prompt.clone()))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            subagent_reports(&h, &h.parent_session).len(),
            1,
            "queued report must not duplicate"
        );
    }

    /// #2 (mirrors Go `runSubAgentMaybeBackground` +
    /// `delegation_mode_test.go`): a non-interactive (headless)
    /// supervisor ignores `background=true` and the
    /// auto-background threshold — the subagent call blocks
    /// inline and its result is the child's final text, never a
    /// background notice.
    #[tokio::test]
    async fn non_interactive_background_true_blocks_inline() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "headless", "prompt": "work", "background": true}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(300),
                text: "headless answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        let h = harness("headless", provider.clone(), None);
        h.supervisor.set_interactive(false);
        // Even a tiny threshold must not detach a headless call.
        h.supervisor
            .set_subagent_background_after(Duration::from_millis(10));

        let started = Instant::now();
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-headless",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "background=true in headless mode must wait for the child, took {:?}",
            started.elapsed()
        );

        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("inline result persisted");
        assert_eq!(result["content"], "headless answer", "{result}");
        assert_ne!(result["is_error"], Value::Bool(true), "{result}");
        let meta: Value = serde_json::from_str(result["metadata"].as_str().expect("metadata"))
            .expect("meta json");
        assert_ne!(
            meta["backgrounded"],
            Value::Bool(true),
            "headless result is no background handoff: {meta}"
        );
        assert!(
            subagent_reports(&h, &h.parent_session).is_empty(),
            "inline headless child writes no detached report"
        );
    }

    /// #4: two subagent calls in one step fan out concurrently —
    /// two ~300ms children finish well under the ~600ms a
    /// sequential dispatch would take — while results stay in
    /// call order.
    #[tokio::test]
    async fn parallel_subagent_calls_in_one_step_fan_out() {
        let step = vec![
            ProviderPart::ToolCall {
                id: "c1".to_string(),
                name: "subagent".to_string(),
                input: serde_json::json!({"description": "alpha task", "prompt": "task-alpha"})
                    .to_string(),
                provider_executed: false,
            },
            ProviderPart::ToolCall {
                id: "c2".to_string(),
                name: "subagent".to_string(),
                input: serde_json::json!({"description": "beta task", "prompt": "task-beta"})
                    .to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ];
        let provider = distinguishing(
            "parent-1",
            vec![
                step,
                vec![
                    ProviderPart::Text("parent done".to_string()),
                    ProviderPart::Finish {
                        reason: "end_turn".to_string(),
                        usage: crate::provider::Usage {
                            output_tokens: 500,
                            total_tokens: 500,
                            ..Default::default()
                        },
                    },
                ],
            ],
            ChildBehavior::DelayedEcho {
                delay: Duration::from_millis(300),
            },
        );
        let h = harness("fanout", provider.clone(), None);

        let started = Instant::now();
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate both",
                "run-fanout",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(250),
            "children actually ran: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(550),
            "two 300ms subagents in one step must overlap, took {elapsed:?}"
        );

        // Results preserved in call order, each carrying its own
        // child's answer.
        let results = tool_results(&h, &h.parent_session);
        let ordered: Vec<&Value> = results
            .iter()
            .filter(|r| r["tool_call_id"] == "c1" || r["tool_call_id"] == "c2")
            .collect();
        assert_eq!(ordered.len(), 2, "{results:?}");
        assert_eq!(ordered[0]["tool_call_id"], "c1", "{results:?}");
        assert_eq!(ordered[1]["tool_call_id"], "c2", "{results:?}");
        assert!(
            ordered[0]["content"]
                .as_str()
                .is_some_and(|c| c.contains("task-alpha")),
            "c1 carries alpha's answer: {results:?}"
        );
        assert!(
            ordered[1]["content"]
                .as_str()
                .is_some_and(|c| c.contains("task-beta")),
            "c2 carries beta's answer: {results:?}"
        );
        assert_eq!(
            provider.child_requests().len(),
            2,
            "both children ran: {:?}",
            provider.child_requests().len()
        );
    }

    #[tokio::test]
    async fn resume_with_session_id_continues_same_child_session() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "first", "prompt": "initial task"}),
            )],
            ChildBehavior::Text("child text".to_string()),
        );
        let h = harness("resume", provider.clone(), None);

        let first = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "first delegate",
                "run-1",
            ),
        )
        .await
        .expect("first run completes")
        .expect("terminal");
        assert!(!first.cancelled, "{first:?}");
        let results = tool_results(&h, &h.parent_session);
        let first_result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("first result");
        let meta: Value =
            serde_json::from_str(first_result["metadata"].as_str().expect("metadata"))
                .expect("meta json");
        let child_session_id = meta["session_id"]
            .as_str()
            .expect("child session id")
            .to_string();
        let child_msgs_before = db_messages(&h, &child_session_id).len();

        // Second parent run resumes via the returned session id; the
        // scripted step c2 carries it (the provider's step queue is
        // shared, so rewrite its input through a fresh provider
        // step is impossible — instead the second call rides the
        // queued c2 step whose input we patch by re-scripting).
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                tool_call_step(
                    "c2",
                    serde_json::json!({
                        "description": "follow",
                        "prompt": "follow up",
                        "sessionID": child_session_id,
                    }),
                ),
                Duration::ZERO,
            ));
        let second = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "second delegate",
                "run-2",
            ),
        )
        .await
        .expect("second run completes")
        .expect("terminal");
        assert!(!second.cancelled, "{second:?}");

        let child_msgs_after = db_messages(&h, &child_session_id).len();
        assert!(
            child_msgs_after > child_msgs_before,
            "same child session grew: {child_msgs_before} -> {child_msgs_after}"
        );
        let results = tool_results(&h, &h.parent_session);
        let second_result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c2")
            .expect("second result");
        assert_eq!(second_result["content"], "child text", "{second_result}");
    }

    // --- Stored model/effort override reuse on resume -----------------------
    //
    // Direct `execute_subagent` drives over real snapshot resolution
    // against a loopback capture server. The fabricated `ToolCtx`
    // message id makes the child session id deterministic upfront
    // (`agent_tool_session_id("msg-effort", "call-1")`), so the resume
    // call can name it without a scripted parent turn. The snapshot's
    // selected model deliberately carries NO `reasoning_effort`, so
    // effort on a captured child wire request can only come from the
    // `#effort` override (first dispatch) or its stored reuse
    // (resume). Captures are child requests only: a direct drive
    // issues no parent provider call, so every captured body is a
    // child request in dispatch order.

    #[derive(Clone)]
    struct EffortResumeDrive {
        runtime: Arc<SubagentRuntime>,
        ws_id: String,
        data_dir: std::path::PathBuf,
        parent_session: String,
        captured: Arc<Mutex<Vec<Value>>>,
    }

    /// Loopback server answering every request with one SSE text
    /// reply, capturing each request body in arrival order. When a
    /// gate is given, the FIRST request's reply waits on it (after
    /// capture), holding that child run in flight deterministically
    /// while the test drives a competing call.
    async fn spawn_child_capture_server(
        gate: Option<Arc<tokio::sync::Notify>>,
    ) -> (String, Arc<Mutex<Vec<Value>>>) {
        spawn_child_capture_server_usage(gate, None).await
    }

    /// Like [`spawn_child_capture_server`], but every reply also
    /// carries an OpenAI usage chunk (the `usage` object is sent
    /// verbatim) so step-boundary budget predicates driven by
    /// reported usage see the same counters on every call.
    async fn spawn_child_capture_server_usage(
        gate: Option<Arc<tokio::sync::Notify>>,
        usage: Option<Value>,
    ) -> (String, Arc<Mutex<Vec<Value>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind capture listener");
        let addr = listener.local_addr().expect("capture addr");
        let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = captured.clone();
        tokio::spawn(async move {
            let mut first = true;
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 8192];
                let head_end = loop {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break buf.len(),
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf
                                .windows(4)
                                .position(|window| window == b"\r\n\r\n")
                                .map(|pos| pos + 4)
                            {
                                break pos;
                            }
                        }
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
                let mut content_length = 0usize;
                for line in head.lines() {
                    if let Some((name, value)) = line.split_once(':')
                        && name.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
                while buf.len() < head_end.min(buf.len()) + content_length {
                    match sock.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let parsed: Value =
                    serde_json::from_slice(&buf[head_end.min(buf.len())..]).unwrap_or(Value::Null);
                cap.lock().expect("capture mutex").push(parsed);
                if first && let Some(gate) = &gate {
                    gate.notified().await;
                }
                first = false;
                let payload = serde_json::json!({
                    "choices": [{"delta": {"content": "child answer"}, "finish_reason": "stop"}]
                });
                let body = match &usage {
                    Some(usage) => {
                        format!(
                            "data: {payload}\n\ndata: {{\"usage\":{usage}}}\n\ndata: [DONE]\n\n"
                        )
                    }
                    None => format!("data: {payload}\n\ndata: [DONE]\n\n"),
                };
                let resp = format!(
                    "HTTP/1.1 200 X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.write_all(body.as_bytes()).await;
                let _ = sock.flush().await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), captured)
    }

    async fn effort_resume_drive(tag: &str) -> EffortResumeDrive {
        effort_resume_drive_impl(tag, false).await.0
    }

    async fn effort_resume_drive_impl(
        tag: &str,
        gated: bool,
    ) -> (EffortResumeDrive, Option<Arc<tokio::sync::Notify>>) {
        // Real resolution only: the stub env would pin steps to the
        // injected provider and skip resolution (and its effort
        // validation).
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_STUB") }
        let gate = gated.then(|| Arc::new(tokio::sync::Notify::new()));
        let (base, captured) = spawn_child_capture_server(gate.clone()).await;
        let config = serde_json::json!({
            "providers": {
                "mockprov": {"type": "completions", "api_key": "test-key", "base_url": base, "models": [{"id": "parent-model", "name": "Parent Model", "context_window": 200000}]}
            },
            "models": {
                "large": {"model": "parent-model", "provider": "mockprov"}
            },
        });
        assert!(
            config["models"]["large"].get("reasoning_effort").is_none(),
            "parent snapshot selected model carries no reasoning_effort: {config}"
        );
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-effort-resume-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::write(
            data_dir.join("crush.json"),
            serde_json::to_string(&config).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let registry = Registry::new(data_dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                ..Default::default()
            })
            .expect("create workspace");
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        // No `with_fixed_provider`: child steps resolve a real client
        // from the snapshot (or the stored provider override); the
        // injected provider fails fast if it is ever used.
        let injected: Arc<dyn Provider> = Arc::new(NotConfiguredProvider);
        let supervisor = Supervisor::new(ws.id.clone(), registry, Broker::new(), injected);
        // Non-interactive: a dispatch blocks to settlement, so the
        // drive returns only after the child run finished.
        supervisor.set_interactive(false);
        let runtime = Arc::new(SubagentRuntime::new());
        runtime.attach(supervisor);
        (
            EffortResumeDrive {
                runtime,
                ws_id: ws.id,
                data_dir,
                parent_session,
                captured,
            },
            gate,
        )
    }

    async fn drive_effort_call(
        h: &EffortResumeDrive,
        call_id: &str,
        input: Value,
    ) -> proto::ToolResult {
        let ctx = ToolCtx {
            workspace_id: h.ws_id.clone(),
            session_id: h.parent_session.clone(),
            run_token: CancellationToken::new(),
            session_dir: h.data_dir.clone(),
            agent_name: String::new(),
            tool_allow: None,
            allowed_mcp_override: None,
            message_id: "msg-effort".to_string(),
            is_subagent: false,
            channel_origin: String::new(),
        };
        let call = ToolCall {
            id: call_id.to_string(),
            name: "subagent".to_string(),
            input: input.to_string(),
        };
        let defs: Vec<String> = Vec::new();
        let dynamic: HashSet<String> = HashSet::new();
        tokio::time::timeout(
            Duration::from_secs(20),
            execute_subagent(&h.runtime, &defs, &dynamic, &ctx, &call),
        )
        .await
        .expect("subagent call completes within bound")
    }

    #[tokio::test]
    async fn resume_without_model_reuses_stored_effort_and_model_override() {
        let h = effort_resume_drive("reuse").await;
        let child_id = agent_tool_session_id("msg-effort", "call-1");

        let first = drive_effort_call(
            &h,
            "call-1",
            serde_json::json!({
                "description": "effort child",
                "prompt": "inspect the workspace",
                "model": "mockprov/child-model#high",
            }),
        )
        .await;
        assert!(!first.is_error, "first dispatch ok: {first:?}");
        assert!(first.content.contains("child answer"), "{first:?}");

        let second = drive_effort_call(
            &h,
            "call-2",
            serde_json::json!({
                "description": "follow up",
                "prompt": "continue the inspection",
                "sessionID": child_id,
            }),
        )
        .await;
        assert!(!second.is_error, "resume ok: {second:?}");
        assert!(second.content.contains("child answer"), "{second:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            2,
            "one child request per dispatch: {captured:?}"
        );
        // First dispatch: override model + effort on the wire.
        assert_eq!(captured[0]["model"], "child-model", "{}", captured[0]);
        assert_eq!(
            captured[0]["reasoning_effort"], "high",
            "first child body carries the override effort: {}",
            captured[0]
        );
        // Resume with no model: the stored override model and effort
        // are reused instead of falling back to the snapshot default.
        assert_eq!(
            captured[1]["model"], "child-model",
            "resume reuses the override model: {}",
            captured[1]
        );
        assert_eq!(
            captured[1]["reasoning_effort"], "high",
            "resume reuses the stored effort: {}",
            captured[1]
        );
        // Identity: the second request went to the SAME child session
        // (its transcript replays the first prompt and carries the
        // new one), not a freshly created session.
        let resumed = captured[1]["messages"].to_string();
        assert!(
            resumed.contains("inspect the workspace")
                && resumed.contains("continue the inspection"),
            "resume ran in the same child transcript: {resumed}"
        );
    }

    /// Copilot child dispatch mints an expired oauth token before
    /// the first request (Go pre-run `refreshTokenIfExpired`
    /// runs per agent, children included): one exchange hit, the
    /// minted token persisted (oauth + api_key mirror), and a
    /// no-model resume reuses it without a second exchange.
    #[tokio::test]
    async fn copilot_child_dispatch_mints_expired_token_before_first_request() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _copilot_env_guard = crate::oauth_exchange::COPILOT_TOKEN_ENV_LOCK.lock().await;
        // SAFETY: same rationale as the stub-env removal above;
        // restored at the end of the test.
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_STUB") }
        // Token-exchange mock: counts hits, captures Authorization.
        let hits = Arc::new(AtomicUsize::new(0));
        let auths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind exchange mock");
        let exchange_addr = listener.local_addr().expect("exchange addr");
        {
            let hits = hits.clone();
            let auths = auths.clone();
            tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                    hits.fetch_add(1, Ordering::SeqCst);
                    auths.lock().expect("auth mutex").push(head);
                    let expires = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs())
                        .unwrap_or(0)
                        + 1800;
                    let body = format!(r#"{{"token":"minted-tok","expires_at":{expires}}}"#);
                    let resp = format!(
                        "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                    let _ = sock.shutdown().await;
                }
            });
        }
        unsafe {
            std::env::set_var(
                "CRUSH_COPILOT_TOKEN_URL",
                format!("http://{exchange_addr}/token"),
            )
        }
        let (base, captured) = spawn_child_capture_server(None).await;
        let config = serde_json::json!({
            "providers": {
                "copilot": {
                    "id": "copilot", "type": "completions", "base_url": base,
                    "oauth": {"access_token": "stale-tok", "refresh_token": "gh-tok",
                              "expires_at": 1, "expires_in": 1800}
                },
                "openai": {"type": "completions", "api_key": "test-key", "base_url": base}
            },
            "models": {
                "large": {"model": "parent-model", "provider": "openai"}
            },
        });
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir =
            std::env::temp_dir().join(format!("crush-sup-copilot-mint-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::write(
            data_dir.join("crush.json"),
            serde_json::to_string(&config).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let registry = Registry::new(data_dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                ..Default::default()
            })
            .expect("create workspace");
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        let injected: Arc<dyn Provider> = Arc::new(NotConfiguredProvider);
        let supervisor = Supervisor::new(ws.id.clone(), registry, Broker::new(), injected);
        supervisor.set_interactive(false);
        let runtime = Arc::new(SubagentRuntime::new());
        runtime.attach(supervisor.clone());
        let drive = EffortResumeDrive {
            runtime,
            ws_id: ws.id.clone(),
            data_dir: data_dir.clone(),
            parent_session,
            captured,
        };
        let child_id = agent_tool_session_id("msg-effort", "call-1");
        let first = drive_effort_call(
            &drive,
            "call-1",
            serde_json::json!({
                "description": "copilot child",
                "prompt": "inspect the workspace",
                "model": "copilot/gpt-x",
            }),
        )
        .await;
        assert!(!first.is_error, "first dispatch ok: {first:?}");
        assert!(first.content.contains("child answer"), "{first:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "one exchange at dispatch");
        let seen_auth = auths.lock().expect("auth mutex").clone();
        assert!(
            seen_auth.len() == 1 && seen_auth[0].contains("gh-tok"),
            "exchange presented the stored GitHub token: {seen_auth:?}"
        );
        let snap = supervisor.config_snapshot_value();
        assert_eq!(
            snap["providers"]["copilot"]["api_key"], "minted-tok",
            "mint persisted to the api_key mirror: {snap}"
        );
        assert_eq!(
            snap["providers"]["copilot"]["oauth"]["access_token"], "minted-tok",
            "mint persisted to oauth.access_token: {snap}"
        );
        assert_eq!(
            snap["providers"]["copilot"]["oauth"]["refresh_token"], "gh-tok",
            "GitHub refresh token preserved: {snap}"
        );

        let second = drive_effort_call(
            &drive,
            "call-2",
            serde_json::json!({
                "description": "copilot child resume",
                "prompt": "continue the inspection",
                "sessionID": child_id,
            }),
        )
        .await;
        assert!(!second.is_error, "resume ok: {second:?}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "unexpired minted token is reused, no second exchange"
        );
        unsafe { std::env::remove_var("CRUSH_COPILOT_TOKEN_URL") }
        let _ = std::fs::remove_dir_all(&data_dir);
    }

    /// Copilot child 401 remint rebuilds the CHILD's selected
    /// model, not the workspace selection: an unexpired token
    /// gets a 401 on the first chat request, the loop force-mints
    /// once and retries on the rebuilt child provider.
    #[tokio::test]
    async fn copilot_child_401_remints_and_rebuilds_child_model() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _copilot_env_guard = crate::oauth_exchange::COPILOT_TOKEN_ENV_LOCK.lock().await;
        // SAFETY: same env-test rationale as above; restored below.
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_STUB") }
        // Exchange mock: mints minted-{n} per hit.
        let hits = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind exchange mock");
        let exchange_addr = listener.local_addr().expect("exchange addr");
        {
            let hits = hits.clone();
            tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    let expires = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs())
                        .unwrap_or(0)
                        + 1800;
                    let body = format!(r#"{{"token":"minted-{n}","expires_at":{expires}}}"#);
                    let resp = format!(
                        "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                    let _ = sock.shutdown().await;
                }
            });
        }
        unsafe {
            std::env::set_var(
                "CRUSH_COPILOT_TOKEN_URL",
                format!("http://{exchange_addr}/token"),
            )
        }
        // Chat capture with scripted statuses: 401 first, then SSE ok.
        let chat_hits = Arc::new(AtomicUsize::new(0));
        let chat_heads: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let chat_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let chat_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind chat mock");
        let chat_addr = chat_listener.local_addr().expect("chat addr");
        {
            let chat_hits = chat_hits.clone();
            let chat_heads = chat_heads.clone();
            let chat_bodies = chat_bodies.clone();
            tokio::spawn(async move {
                while let Ok((mut sock, _)) = chat_listener.accept().await {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut chunk = [0u8; 8192];
                    let head_end = loop {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => break buf.len(),
                            Ok(n) => {
                                buf.extend_from_slice(&chunk[..n]);
                                if let Some(pos) = buf
                                    .windows(4)
                                    .position(|window| window == b"\r\n\r\n")
                                    .map(|pos| pos + 4)
                                {
                                    break pos;
                                }
                            }
                        }
                    };
                    let head =
                        String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
                    let mut content_length = 0usize;
                    for line in head.lines() {
                        if let Some((name, value)) = line.split_once(':')
                            && name.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_length = value.trim().parse().unwrap_or(0);
                        }
                    }
                    while buf.len() < head_end.min(buf.len()) + content_length {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let hit = chat_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    chat_heads.lock().expect("heads mutex").push(head);
                    chat_bodies.lock().expect("bodies mutex").push(
                        serde_json::from_slice(&buf[head_end.min(buf.len())..])
                            .unwrap_or(Value::Null),
                    );
                    let resp = if hit == 1 {
                        let body = r#"{"error":{"message":"bad token"}}"#;
                        format!(
                            "HTTP/1.1 401 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else {
                        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"child answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                        format!(
                            "HTTP/1.1 200 X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    };
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.flush().await;
                    let _ = sock.shutdown().await;
                }
            });
        }
        let future_exp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
            + 1800;
        let config = serde_json::json!({
            "providers": {
                "copilot": {
                    "id": "copilot", "type": "completions",
                    "base_url": format!("http://{chat_addr}"),
                    "oauth": {"access_token": "stale-tok", "refresh_token": "gh-tok",
                              "expires_at": future_exp, "expires_in": 1800}
                },
                "openai": {"type": "completions", "api_key": "test-key",
                           "base_url": format!("http://{chat_addr}")}
            },
            "models": {
                "large": {"model": "parent-model", "provider": "openai"}
            },
        });
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir =
            std::env::temp_dir().join(format!("crush-sup-copilot-401-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::write(
            data_dir.join("crush.json"),
            serde_json::to_string(&config).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let registry = Registry::new(data_dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                ..Default::default()
            })
            .expect("create workspace");
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        let injected: Arc<dyn Provider> = Arc::new(NotConfiguredProvider);
        let supervisor = Supervisor::new(ws.id.clone(), registry, Broker::new(), injected);
        supervisor.set_interactive(false);
        let runtime = Arc::new(SubagentRuntime::new());
        runtime.attach(supervisor);
        let drive = EffortResumeDrive {
            runtime,
            ws_id: ws.id.clone(),
            data_dir: data_dir.clone(),
            parent_session,
            captured: Arc::new(Mutex::new(Vec::new())),
        };
        let first = drive_effort_call(
            &drive,
            "call-1",
            serde_json::json!({
                "description": "copilot child",
                "prompt": "inspect the workspace",
                "model": "copilot/gpt-x",
            }),
        )
        .await;
        assert!(
            !first.is_error,
            "child completes after 401 remint: {first:?}"
        );
        assert!(first.content.contains("child answer"), "{first:?}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "exactly one forced exchange for the 401"
        );
        assert_eq!(chat_hits.load(Ordering::SeqCst), 2, "chat retried once");
        let heads = chat_heads.lock().expect("heads mutex").clone();
        assert!(
            heads[1].contains("minted-1"),
            "retry carries the minted token: {}",
            heads[1]
        );
        let bodies = chat_bodies.lock().expect("bodies mutex").clone();
        assert_eq!(
            bodies[1]["model"], "gpt-x",
            "remint rebuilt the CHILD model, not the workspace selection: {}",
            bodies[1]
        );
        unsafe { std::env::remove_var("CRUSH_COPILOT_TOKEN_URL") }
        let _ = std::fs::remove_dir_all(&data_dir);
    }

    // --- Budget trigger uses the child run model's context window --
    //
    // Same real-resolution loopback drive as the effort-resume tests,
    // with snapshot catalog `context_window` entries. The child
    // session is pre-seeded (linked to the parent) with zero token
    // totals; the loopback replies report 9_000 prompt tokens per
    // call, so the step's last-step usage is exactly what the
    // step-boundary predicate sees.
    struct BudgetOverrideDrive {
        runtime: Arc<SubagentRuntime>,
        ws_id: String,
        data_dir: std::path::PathBuf,
        parent_session: String,
        captured: Arc<Mutex<Vec<Value>>>,
        registry: Registry,
    }

    async fn budget_override_drive(tag: &str, parent_cw: i64) -> BudgetOverrideDrive {
        unsafe { std::env::remove_var("CRUSH_SUPERVISOR_STUB") }
        let (base, captured) = spawn_child_capture_server_usage(
            None,
            Some(serde_json::json!({
                "prompt_tokens": 9_000,
                "completion_tokens": 1,
                "total_tokens": 9_001,
            })),
        )
        .await;
        let config = serde_json::json!({
            "providers": {
                "mockprov": {
                    "type": "completions", "api_key": "test-key", "base_url": base,
                    "models": [
                        {"id": "parent-model", "context_window": parent_cw},
                        {"id": "child-model", "context_window": 10_000}
                    ]
                }
            },
            "models": {
                "large": {"model": "parent-model", "provider": "mockprov"}
            },
        });
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-budget-override-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        std::fs::write(
            data_dir.join("crush.json"),
            serde_json::to_string(&config).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let registry = Registry::new(data_dir.clone());
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                ..Default::default()
            })
            .expect("create workspace");
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        let injected: Arc<dyn Provider> = Arc::new(NotConfiguredProvider);
        let supervisor = Supervisor::new(ws.id.clone(), registry.clone(), Broker::new(), injected);
        supervisor.set_interactive(false);
        let runtime = Arc::new(SubagentRuntime::new());
        runtime.attach(supervisor);
        BudgetOverrideDrive {
            runtime,
            ws_id: ws.id,
            data_dir,
            parent_session,
            captured,
            registry,
        }
    }

    fn seed_budget_child(h: &BudgetOverrideDrive, child_id: &str, prompt_tokens: i64) {
        h.registry
            .with_db(&h.ws_id, |db: &Db| {
                let mut params = CreateSessionParams::new(child_id, "Child");
                params.parent_session_id = Some(h.parent_session.clone());
                params.directory = Some(h.data_dir.display().to_string());
                params.prompt_tokens = prompt_tokens;
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed child session");
    }

    async fn drive_budget_call(
        h: &BudgetOverrideDrive,
        call_id: &str,
        input: Value,
    ) -> proto::ToolResult {
        let ctx = ToolCtx {
            workspace_id: h.ws_id.clone(),
            session_id: h.parent_session.clone(),
            run_token: CancellationToken::new(),
            session_dir: h.data_dir.clone(),
            agent_name: String::new(),
            tool_allow: None,
            allowed_mcp_override: None,
            message_id: "msg-effort".to_string(),
            is_subagent: false,
            channel_origin: String::new(),
        };
        let call = ToolCall {
            id: call_id.to_string(),
            name: "subagent".to_string(),
            input: input.to_string(),
        };
        let defs: Vec<String> = Vec::new();
        let dynamic: HashSet<String> = HashSet::new();
        tokio::time::timeout(
            Duration::from_secs(20),
            execute_subagent(&h.runtime, &defs, &dynamic, &ctx, &call),
        )
        .await
        .expect("subagent call completes within bound")
    }

    fn budget_child_row(h: &BudgetOverrideDrive, child_id: &str) -> crate::db::Session {
        h.registry
            .with_db(&h.ws_id, |db: &Db| {
                db.get_session(child_id)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?
                    .ok_or_else(|| crate::workspace::RegistryError::Db("child missing".into()))
            })
            .expect("child row")
    }

    #[tokio::test]
    async fn budget_child_uses_override_model_context_window() {
        // Workspace cw=300_000 (threshold 20_000) would never fire at
        // the step's 9_000 reported prompt tokens; the override
        // model's cw=10_000 (threshold 2_000, remaining 999) must
        // fire instead — Go reads cw from the run's model
        // (`call.Model`, agent.go:978, :1334), which for an
        // override child is the override model.
        let h = budget_override_drive("override", 300_000).await;
        let child_id = agent_tool_session_id("msg-effort", "call-1");
        seed_budget_child(&h, &child_id, 0);

        let result = drive_budget_call(
            &h,
            "call-1",
            serde_json::json!({
                "description": "budget child",
                "prompt": "inspect the workspace",
                "sessionID": child_id,
                "model": "mockprov/child-model",
            }),
        )
        .await;
        assert!(!result.is_error, "child dispatch ok: {result:?}");
        assert!(result.content.contains("child answer"), "{result:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            2,
            "child step + budget summarize call: {captured:?}"
        );
        assert_eq!(captured[0]["model"], "child-model", "{}", captured[0]);
        let row = budget_child_row(&h, &child_id);
        assert!(
            row.summary_message_id.is_some(),
            "budget compaction ran on the child session: {row:?}"
        );
        assert_eq!(row.prompt_tokens, 0, "summary rollup reset child totals");
        let has_summary = h
            .registry
            .with_db(&h.ws_id, |db: &Db| {
                db.list_messages(&child_id)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))
            })
            .expect("child messages")
            .iter()
            .any(|m| m.is_summary_message == 1);
        assert!(has_summary, "summary row persisted on the child session");
    }

    #[tokio::test]
    async fn budget_child_unknown_override_cw_never_triggers() {
        // Inverse: workspace cw=10_000 WOULD fire at the step's
        // 9_000 reported prompt tokens, but the override model has
        // no catalog entry (cw=0) — Some(0) semantics: never
        // trigger, no fallback to the workspace window.
        let h = budget_override_drive("unknown-override", 10_000).await;
        let child_id = agent_tool_session_id("msg-effort", "call-1");
        seed_budget_child(&h, &child_id, 0);

        let result = drive_budget_call(
            &h,
            "call-1",
            serde_json::json!({
                "description": "budget child",
                "prompt": "inspect the workspace",
                "sessionID": child_id,
                "model": "mockprov/unknown-model",
            }),
        )
        .await;
        assert!(!result.is_error, "child dispatch ok: {result:?}");
        assert!(result.content.contains("child answer"), "{result:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            1,
            "no summarize call consumed: {captured:?}"
        );
        let row = budget_child_row(&h, &child_id);
        assert!(
            row.summary_message_id.is_none(),
            "override cw=0 never compacts: {row:?}"
        );
        assert_eq!(
            row.prompt_tokens, 9_000,
            "step usage accumulated, no rollup"
        );
    }

    #[tokio::test]
    async fn resume_with_model_effort_override_wins_over_stored() {
        let h = effort_resume_drive("explicit-wins").await;
        let child_id = agent_tool_session_id("msg-effort", "call-1");

        let first = drive_effort_call(
            &h,
            "call-1",
            serde_json::json!({
                "description": "effort child",
                "prompt": "inspect the workspace",
                "model": "mockprov/child-model#high",
            }),
        )
        .await;
        assert!(!first.is_error, "first dispatch ok: {first:?}");

        let second = drive_effort_call(
            &h,
            "call-2",
            serde_json::json!({
                "description": "follow up",
                "prompt": "continue differently",
                "sessionID": child_id,
                "model": "mockprov/other-model#low",
            }),
        )
        .await;
        assert!(!second.is_error, "resume ok: {second:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            2,
            "one child request per dispatch: {captured:?}"
        );
        assert_eq!(captured[0]["model"], "child-model", "{}", captured[0]);
        assert_eq!(captured[0]["reasoning_effort"], "high", "{}", captured[0]);
        // Explicit resume model always wins over the stored override.
        assert_eq!(
            captured[1]["model"], "other-model",
            "explicit resume model wins: {}",
            captured[1]
        );
        assert_eq!(
            captured[1]["reasoning_effort"], "low",
            "explicit resume effort wins: {}",
            captured[1]
        );
    }

    #[tokio::test]
    async fn resume_without_model_after_default_dispatch_has_no_effort() {
        let h = effort_resume_drive("default").await;
        let child_id = agent_tool_session_id("msg-effort", "call-1");

        let first = drive_effort_call(
            &h,
            "call-1",
            serde_json::json!({
                "description": "plain child",
                "prompt": "inspect the workspace",
            }),
        )
        .await;
        assert!(!first.is_error, "first dispatch ok: {first:?}");

        let second = drive_effort_call(
            &h,
            "call-2",
            serde_json::json!({
                "description": "follow up",
                "prompt": "continue the inspection",
                "sessionID": child_id,
            }),
        )
        .await;
        assert!(!second.is_error, "resume ok: {second:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            2,
            "one child request per dispatch: {captured:?}"
        );
        for (index, body) in captured.iter().enumerate() {
            assert_eq!(
                body["model"], "parent-model",
                "dispatch {index} uses the snapshot default model: {body}"
            );
            assert!(
                body.get("reasoning_effort").is_none(),
                "dispatch {index} carries no effort (no spurious reuse): {body}"
            );
        }
    }

    #[tokio::test]
    async fn refused_resume_claim_does_not_poison_stored_effort_override() {
        // A dispatch refused because the child is already running must
        // not overwrite the entry's stored run opts: a later resume
        // without a model reuses the RUNNING dispatch's overrides, not
        // the refused call's.
        let (h, gate) = effort_resume_drive_impl("poison", true).await;
        let gate = gate.expect("gated drive carries its gate");
        let child_id = agent_tool_session_id("msg-effort", "call-1");

        // First dispatch (#high) runs in a spawned task and blocks on
        // the gated capture server, staying in flight.
        let first_drive = h.clone();
        let first_task = tokio::spawn(async move {
            drive_effort_call(
                &first_drive,
                "call-1",
                serde_json::json!({
                    "description": "effort child",
                    "prompt": "inspect the workspace",
                    "model": "mockprov/child-model#high",
                }),
            )
            .await
        });
        // Deterministic in-flight point: the child request was
        // captured (claim already happened) and the reply is gated.
        wait_until(
            || h.captured.lock().expect("capture mutex").len() == 1,
            "first child request captured",
        )
        .await;

        // Competing call for the same session with a different model:
        // refused, and it must produce no child provider request.
        let refused = drive_effort_call(
            &h,
            "call-2",
            serde_json::json!({
                "description": "competing follow up",
                "prompt": "continue differently",
                "sessionID": child_id,
                "model": "mockprov/other-model#low",
            }),
        )
        .await;
        assert!(refused.is_error, "refused dispatch errors: {refused:?}");
        assert!(
            refused.content.contains("already running"),
            "refusal names the running child: {refused:?}"
        );
        assert_eq!(
            h.captured.lock().expect("capture mutex").len(),
            1,
            "refused call produced no child provider request"
        );

        // Release the first run and let it settle.
        gate.notify_waiters();
        let first = tokio::time::timeout(Duration::from_secs(20), first_task)
            .await
            .expect("first dispatch completes within bound")
            .expect("first dispatch task");
        assert!(!first.is_error, "first dispatch ok: {first:?}");

        // Resume without a model: the stored #high overrides from the
        // settled first dispatch win — NOT the refused call's #low.
        let resumed = drive_effort_call(
            &h,
            "call-3",
            serde_json::json!({
                "description": "follow up",
                "prompt": "continue the inspection",
                "sessionID": child_id,
            }),
        )
        .await;
        assert!(!resumed.is_error, "resume ok: {resumed:?}");

        let captured = h.captured.lock().expect("capture mutex").clone();
        assert_eq!(
            captured.len(),
            2,
            "first dispatch + resume only (refused call sent nothing): {captured:?}"
        );
        assert_eq!(captured[0]["model"], "child-model", "{}", captured[0]);
        assert_eq!(captured[0]["reasoning_effort"], "high", "{}", captured[0]);
        assert_eq!(
            captured[1]["model"], "child-model",
            "resume reuses the settled dispatch's model, not the refused call's: {}",
            captured[1]
        );
        assert_eq!(
            captured[1]["reasoning_effort"], "high",
            "resume reuses the settled dispatch's effort, not the refused call's: {}",
            captured[1]
        );
    }

    #[tokio::test]
    async fn unknown_session_id_and_unknown_agent_are_error_results() {
        let provider = distinguishing(
            "parent-1",
            vec![
                tool_call_step(
                    "c1",
                    serde_json::json!({"description": "x", "prompt": "p", "sessionID": "no-such-session"}),
                ),
                tool_call_step(
                    "c2",
                    serde_json::json!({"agent": "nope", "description": "x", "prompt": "p"}),
                ),
            ],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("unknown", provider.clone(), None);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-unknown",
            ),
        )
        .await
        .expect("run completes")
        .expect("terminal");
        assert!(!rc.cancelled, "{rc:?}");

        let results = tool_results(&h, &h.parent_session);
        let first = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("session error persisted");
        assert_eq!(first["is_error"], Value::Bool(true), "{first}");
        assert!(
            first["content"]
                .as_str()
                .expect("content")
                .contains("unknown subagent session"),
            "{first}"
        );
        let second = results
            .iter()
            .find(|r| r["tool_call_id"] == "c2")
            .expect("agent error persisted");
        assert_eq!(second["content"], "unknown subagent \"nope\"");
        assert!(
            provider.child_requests().is_empty(),
            "neither call ran a child"
        );
    }

    #[tokio::test]
    async fn malformed_model_ref_is_an_error_result() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "x", "prompt": "p", "model": "noslash"}),
            )],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("badmodel", provider.clone(), None);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-badmodel",
            ),
        )
        .await
        .expect("run completes")
        .expect("terminal");
        assert!(!rc.cancelled, "{rc:?}");

        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("model error persisted");
        assert_eq!(
            result["content"],
            "model reference \"noslash\" is missing a provider/model separator"
        );
        assert!(provider.child_requests().is_empty());
    }

    // --- Fix round 1 --------------------------------------------------------

    #[test]
    fn background_label_never_slices_char_boundaries() {
        // 8 two-byte chars: a byte-based tail would panic here.
        let label = background_label("call-éééééééé");
        assert_eq!(label, format!("agent-{}", "é".repeat(6)), "{label}");
        assert_eq!(background_label("toolcall123456"), "agent-123456");
    }

    #[test]
    fn namer_cycles_unique_first_names_in_front_of_label() {
        let namer = SubagentNamer::default();
        let first = namer.name("agent-abc123");
        let second = namer.name("agent-abc123");
        assert_ne!(first, second, "consecutive names differ within a cycle");
        for label in [&first, &second] {
            assert!(label.ends_with("-agent-abc123"), "{label}");
            let head = label.split('-').next().expect("head");
            assert!(
                SUBAGENT_FIRST_NAMES.contains(&head),
                "head {head} is a known first name: {label}"
            );
        }
        assert_eq!(namer.name(""), "", "empty label stays empty");
    }

    #[test]
    fn agent_tool_session_id_format_is_go_shape() {
        assert_eq!(agent_tool_session_id("msg-1", "c1"), "msg-1$$c1");
    }

    #[test]
    fn resolve_rejects_builtin_ids_as_custom_subagents() {
        let snapshot = serde_json::json!({
            "agents": {
                "coder": {"allowed_tools": ["read"]},
                "task": {"allowed_tools": ["read"]},
                "plan": {"allowed_tools": ["read"]},
            }
        });
        for id in ["coder", "task", "plan"] {
            let err =
                resolve_variant(&snapshot, "coder", id, "", &[]).expect_err("builtin refused");
            assert_eq!(err, format!("unknown subagent {id:?}"));
        }
        // An explicit custom mode marker re-admits the id.
        let snapshot = serde_json::json!({
            "agents": {"task": {"allowed_tools": ["read"], "mode": "custom"}}
        });
        let resolved =
            resolve_variant(&snapshot, "coder", "task", "", &[]).expect("marked custom resolves");
        assert_eq!(resolved.agent_label, "task");
        assert_eq!(resolved.allow, vec!["read"]);
    }

    /// C1: a threshold-detached child survives a later cancel of the
    /// parent turn (the claim token hangs off the workspace root,
    /// not the parent run token) and still completes + reports.
    #[tokio::test]
    async fn threshold_detached_child_survives_parent_cancel_same_turn() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "slow", "prompt": "take your time"}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(500),
                text: "late answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        // The parent's second step blocks briefly, keeping the turn
        // live well past the detach so the cancel lands mid-turn.
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_back((
                vec![
                    ProviderPart::Text("after detach".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
                Duration::from_millis(900),
            ));
        let h = harness("survive", provider.clone(), None);
        h.supervisor
            .set_subagent_background_after(Duration::from_millis(100));

        let sup = h.supervisor.clone();
        let parent_session = h.parent_session.clone();
        let handle = tokio::spawn(async move {
            sup.run(
                &sup.workspace_token(),
                &parent_session,
                "delegate",
                "run-survive",
            )
            .await
        });

        // Wait for the background handoff notice, then cancel the
        // parent turn while the child is still running.
        wait_until(
            || {
                tool_results(&h, &h.parent_session).iter().any(|r| {
                    r["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("moved to the background"))
                })
            },
            "background notice",
        )
        .await;
        h.supervisor.cancel(&h.parent_session);

        let rc = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("parent run ends after cancel")
            .expect("task joins")
            .expect("terminal payload");
        assert!(rc.cancelled, "{rc:?}");

        // The child was NOT cancelled with the parent: it completes
        // with its real output and records a successful report.
        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "surviving child's report",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["output"], "late answer", "{reports:?}");
        assert_ne!(reports[0]["failed"], Value::Bool(true), "{reports:?}");
    }

    /// I2: PreToolUse hooks fire for the parent's calls but are
    /// suppressed inside the child run.
    #[tokio::test]
    async fn hooks_are_suppressed_inside_subagent_runs() {
        let config = serde_json::json!({
            "hooks": {"PreToolUse": [{
                "command": "echo '{\"decision\":\"deny\",\"reason\":\"read-denied\"}'",
                "matcher": "^read$"
            }]}
        });
        let provider = distinguishing(
            "parent-1",
            vec![
                vec![
                    ProviderPart::ToolCall {
                        id: "c1".to_string(),
                        name: "read".to_string(),
                        input: serde_json::json!({"path": "marker.txt"}).to_string(),
                        provider_executed: false,
                    },
                    ProviderPart::finish("tool_use"),
                ],
                tool_call_step(
                    "c2",
                    serde_json::json!({"description": "reader", "prompt": "read the marker"}),
                ),
            ],
            ChildBehavior::Text("child read it".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .extend([
                vec![
                    ProviderPart::ToolCall {
                        id: "cc1".to_string(),
                        name: "read".to_string(),
                        input: serde_json::json!({"path": "marker.txt"}).to_string(),
                        provider_executed: false,
                    },
                    ProviderPart::finish("tool_use"),
                ],
                vec![
                    ProviderPart::Text("child read it".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
            ]);
        let h = harness("hookchild", provider.clone(), Some(config));
        std::fs::write(h.data_dir.join("marker.txt"), "marker-content").expect("marker fixture");

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-hooks",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");

        // Parent read was hook-denied.
        let parent_results = tool_results(&h, &h.parent_session);
        let denied = parent_results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("parent read result");
        assert_eq!(denied["is_error"], Value::Bool(true), "{denied}");
        assert!(
            denied["content"]
                .as_str()
                .expect("content")
                .contains("read-denied"),
            "{denied}"
        );
        // The subagent call itself returned the child's text.
        let sub_result = parent_results
            .iter()
            .find(|r| r["tool_call_id"] == "c2")
            .expect("subagent result");
        assert_eq!(sub_result["content"], "child read it", "{sub_result}");

        // Inside the child run the same read executed (no hook).
        let child_session_id = provider.child_requests()[0].session_id.clone();
        let child_results = tool_results(&h, &child_session_id);
        let child_read = child_results
            .iter()
            .find(|r| r["tool_call_id"] == "cc1")
            .expect("child read result");
        assert_ne!(child_read["is_error"], Value::Bool(true), "{child_read}");
        assert!(
            child_read["content"]
                .as_str()
                .expect("content")
                .contains("marker-content"),
            "{child_read}"
        );
    }

    /// I3: a child session inherits the parent's automatic approval,
    /// so its write tool executes without a grant round-trip.
    #[tokio::test]
    async fn child_inherits_parent_auto_approval() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"agent": "write", "description": "writer", "prompt": "write the file"}),
            )],
            ChildBehavior::Text("unused".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .extend([
                vec![
                ProviderPart::ToolCall {
                    id: "cc1".to_string(),
                    name: "write".to_string(),
                    input:
                        serde_json::json!({"path": "child-out.txt", "content": "written by child"})
                            .to_string(),
                    provider_executed: false,
                },
                ProviderPart::finish("tool_use"),
            ],
                vec![
                    ProviderPart::Text("wrote it".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
            ]);
        let h = harness("autoinherit", provider.clone(), None);
        h.supervisor
            .permission_broker()
            .auto_approve_session(&h.parent_session);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-autoinherit",
            ),
        )
        .await
        .expect("parent run completes without a permission round-trip")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");

        let written = h.data_dir.join("child-out.txt");
        assert_eq!(
            std::fs::read_to_string(&written).expect("child wrote the file"),
            "written by child"
        );
        let child_session_id = provider.child_requests()[0].session_id.clone();
        assert!(
            h.registry
                .is_session_auto_approved(&h.ws_id, &child_session_id),
            "inheritance recorded for the child session"
        );
        let results = tool_results(&h, &h.parent_session);
        let sub_result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("subagent result");
        assert_eq!(sub_result["content"], "wrote it", "{sub_result}");
    }

    /// I4: the detached report carries enrichment (session, status,
    /// real token totals, cost) and the settle rollup moves the
    /// child's cost delta into the parent session.
    #[tokio::test]
    async fn detached_report_carries_usage_and_rolls_up_cost() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "metered", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(400),
                text: "metered answer".to_string(),
                usage: crate::provider::Usage {
                    input_tokens: 11,
                    output_tokens: 7,
                    total_tokens: 18,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                },
            },
        );
        let h = harness("usage", provider.clone(), None);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-usage",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");

        // While the child runs, stamp a cost onto its session row so
        // the rollup has a nonzero delta to move.
        wait_until(
            || !provider.child_requests().is_empty(),
            "child request to arrive",
        )
        .await;
        let child_session_id = provider.child_requests()[0].session_id.clone();
        h.registry
            .with_db(&h.ws_id, |db: &Db| {
                let session = db
                    .get_session(&child_session_id)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?
                    .expect("child session");
                db.update_session(&crate::db::UpdateSessionParams {
                    id: session.id.clone(),
                    parent_session_id: session.parent_session_id.clone(),
                    title: session.title.clone(),
                    message_count: session.message_count,
                    prompt_tokens: session.prompt_tokens,
                    completion_tokens: session.completion_tokens,
                    cost: 0.25,
                    summary_message_id: session.summary_message_id.clone(),
                    channel: session.channel.clone(),
                    directory: session.directory.clone(),
                })
                .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("stamp child cost");

        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "metered report to land",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        let report = &reports[0];
        assert_eq!(report["output"], "metered answer", "{report}");
        assert_eq!(report["session_id"], child_session_id, "{report}");
        assert_eq!(report["status"], "finished", "{report}");
        assert_eq!(report["input_tokens"], 11, "{report}");
        assert_eq!(report["output_tokens"], 7, "{report}");
        assert_eq!(report["cost_usd"], 0.25, "{report}");

        // The rollup moved the child's cost delta into the parent.
        let parent_session = h.parent_session.clone();
        wait_until(
            || {
                h.registry
                    .with_db(&h.ws_id, |db: &Db| {
                        db.get_session(&parent_session)
                            .map(|s| s.map(|s| s.cost).unwrap_or_default())
                            .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))
                    })
                    .map(|cost| (cost - 0.25).abs() < 1e-9)
                    .unwrap_or(false)
            },
            "parent cost to absorb the child delta",
        )
        .await;
    }

    /// A (fix round 2): a user prompt submitted during the wake turn
    /// queues behind it and executes through the handoff after the
    /// wake — one terminal for its run_id, report first, prompt
    /// second; nothing stranded.
    #[tokio::test]
    async fn user_prompt_during_wake_turn_executes_after_via_handoff() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(400),
                text: "late answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        let h = harness("wakequeue", provider.clone(), None);
        let mut sub = h.broker.subscribe(&h.ws_id);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-first",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");

        // Script the wake turn to block mid-step, then run the user
        // prompt into the queue behind it while it is live.
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                vec![
                    ProviderPart::Text("wake done".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
                Duration::from_millis(700),
            ));
        wait_until(
            || {
                provider.requests().iter().any(|req| {
                    req.session_id == h.parent_session && req.prompt.contains("<subagent-report")
                })
            },
            "wake turn to reach the provider",
        )
        .await;

        let accepted = h.supervisor.begin_accepted(&h.parent_session);
        let queued = h
            .supervisor
            .run_accepted(
                &h.supervisor.workspace_token(),
                accepted,
                &h.parent_session,
                "user prompt during wake",
                "run-user",
                false,
                Vec::new(),
            )
            .await;
        assert!(queued.is_none(), "user prompt queues behind the wake turn");

        // The wake turn ends, handoff executes the queued prompt,
        // and only then does the session go idle.
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "wake + queued successor to drain",
        )
        .await;

        // Exactly one terminal for the queued prompt's run_id.
        let mut terminals = 0;
        let deadline = Instant::now() + Duration::from_millis(300);
        while Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_millis(50), sub.recv()).await {
                Ok(Some(payload))
                    if payload.payload_type == crate::events::payload_type::RUN_COMPLETE
                        && payload.payload["payload"]["run_id"] == "run-user" =>
                {
                    terminals += 1;
                }
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {}
            }
        }
        assert_eq!(terminals, 1, "exactly one terminal for run-user");

        // Order preserved: report persisted first, user prompt second.
        let rows = db_messages(&h, &h.parent_session);
        let report_idx = rows
            .iter()
            .position(|row| {
                parts_of(row)
                    .iter()
                    .any(|part| part["type"] == "sub_agent_report")
            })
            .expect("report row");
        let user_idx = rows
            .iter()
            .position(|row| {
                parts_of(row).iter().any(|part| {
                    part["type"] == "text"
                        && part["data"]["text"]
                            .as_str()
                            .is_some_and(|t| t.contains("user prompt during wake"))
                })
            })
            .expect("user prompt row");
        assert!(
            report_idx < user_idx,
            "report (row {report_idx}) precedes user prompt (row {user_idx})"
        );
        assert_eq!(
            subagent_reports(&h, &h.parent_session).len(),
            1,
            "exactly one report part"
        );

        // Provider saw the wake request before the user prompt's turn.
        let requests = provider.requests();
        let wake_idx = requests
            .iter()
            .position(|req| req.prompt.contains("<subagent-report"))
            .expect("wake request");
        let user_req_idx = requests
            .iter()
            .position(|req| {
                req.session_id == h.parent_session && req.prompt.contains("user prompt during wake")
            })
            .expect("user prompt request");
        assert!(wake_idx < user_req_idx, "wake request precedes user turn");
    }

    // --- Custom-agent live refresh e2e (#121 task 2) ---------------------
    //
    // Snapshot fixture: builtin agents (coder/task/plan) in the REAL
    // wire shape (model is the large/small enum; no mode/source/body)
    // plus `options.agents_paths` as the RELATIVE entry "agents",
    // anchored at the workspace path (the harness workspace dir).

    fn custom_agents_config(extra_agents: Value) -> Value {
        let mut agents = serde_json::json!({
            "coder": {"id": "coder", "model": "large", "allowed_tools": ["read", "write", "edit", "grep", "glob", "shell", "search", "skill", "subagent"]},
            "task": {"id": "task", "model": "large", "allowed_tools": ["read", "grep", "glob", "shell", "search", "skill"]},
            "plan": {"id": "plan", "model": "large", "allowed_tools": ["read", "grep", "glob"]},
        });
        if let Some(extra) = extra_agents.as_object() {
            for (id, entry) in extra {
                agents[id] = entry.clone();
            }
        }
        serde_json::json!({
            "agents": agents,
            "options": {"agents_paths": ["agents"]},
        })
    }

    fn write_custom_agent(h: &Harness, filename: &str, content: &str) -> std::path::PathBuf {
        let dir = h.data_dir.join("agents");
        std::fs::create_dir_all(&dir).expect("agents dir");
        let path = dir.join(filename);
        std::fs::write(&path, content).expect("agent fixture");
        path
    }

    fn reviewer_file(model: &str, body: &str) -> String {
        format!(
            "---\nname: reviewer\ndescription: Reviews code\nmodel: {model}\ntools: [read, grep]\n---\n{body}\n"
        )
    }

    fn push_step(provider: &Arc<DistinguishingProvider>, parts: Vec<ProviderPart>) {
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_back((parts, Duration::ZERO));
    }

    async fn run_parent(h: &Harness, run_id: &str) {
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                run_id,
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled && rc.error.is_empty(), "{rc:?}");
    }

    fn result_value(h: &Harness, call_id: &str) -> Value {
        tool_results(h, &h.parent_session)
            .into_iter()
            .find(|r| r["tool_call_id"] == call_id)
            .unwrap_or_else(|| panic!("no result persisted for {call_id}"))
    }

    fn child_tool_names(req: &ProviderRequest) -> Vec<String> {
        req.tools.iter().map(|t| t.name.clone()).collect()
    }

    async fn wait_wake_done(h: &Harness, provider: &Arc<DistinguishingProvider>) {
        wait_until(
            || {
                provider.requests().iter().any(|req| {
                    req.session_id == h.parent_session && req.prompt.contains("<subagent-report")
                }) && !h.supervisor.is_busy(&h.parent_session)
            },
            "report wake turn to finish",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    /// (a) A valid file dropped into the agents dir after startup
    /// becomes invocable with its tools, its model, and its body in
    /// the child system prompt.
    #[tokio::test]
    async fn custom_agent_drop_invocable_with_tools_model_body() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("review done".to_string()),
        );
        let h = harness(
            "customdrop",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file(
                "mockprov/reviewer-model#high",
                "FILE-BODY-MARKER review thoroughly",
            ),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "review the code", "background": true}),
            ),
        );
        run_parent(&h, "run-custom-drop").await;
        let notice = result_value(&h, "c1");
        let notice_text = notice["content"].as_str().expect("notice text");
        assert!(
            notice_text.contains("moved to the background"),
            "dispatch accepted: {notice}"
        );

        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "child report",
        )
        .await;
        wait_wake_done(&h, &provider).await;

        let children = provider.child_requests();
        assert_eq!(children.len(), 1, "{children:?}");
        let tools = child_tool_names(&children[0]);
        assert!(tools.iter().any(|n| n == "read"), "{tools:?}");
        assert!(tools.iter().any(|n| n == "grep"), "{tools:?}");
        for denied in ["write", "edit", "shell"] {
            assert!(
                !tools.iter().any(|n| n == denied),
                "file tools exclude {denied}: {tools:?}"
            );
        }
        // Body rides the child prompt as the Go agent_instructions
        // suffix block, ahead of the task prompt.
        let prompt = &children[0].prompt;
        assert!(prompt.contains("<agent_instructions>"), "{prompt}");
        assert!(prompt.contains("FILE-BODY-MARKER"), "{prompt}");
        assert!(
            prompt.find("FILE-BODY-MARKER").expect("body idx")
                < prompt.find("review the code").expect("task idx"),
            "{prompt}"
        );
        // ...but not in the persisted child user message.
        let child_rows = db_messages(&h, &children[0].session_id);
        let user_texts: Vec<String> = child_rows
            .iter()
            .filter(|row| row.role == "user")
            .flat_map(parts_of)
            .filter(|part| part["type"] == "text")
            .map(|part| {
                part["data"]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert_eq!(user_texts, vec!["review the code".to_string()]);

        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[0]["model"], "mockprov/reviewer-model",
            "{reports:?}"
        );
    }

    /// (b) Editing the file's model changes the next dispatch's
    /// model without a restart.
    #[tokio::test]
    async fn custom_agent_edit_model_next_dispatch_uses_new_model() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("review done".to_string()),
        );
        let h = harness(
            "customedit",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/model-a", "BODY-A"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look", "background": true}),
            ),
        );
        run_parent(&h, "run-custom-edit-1").await;
        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "first report",
        )
        .await;
        wait_wake_done(&h, &provider).await;
        let first = subagent_reports(&h, &h.parent_session);
        assert_eq!(first[0]["model"], "mockprov/model-a", "{first:?}");

        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/model-b-longer", "BODY-A"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look again", "background": true}),
            ),
        );
        run_parent(&h, "run-custom-edit-2").await;
        wait_until(
            || subagent_reports(&h, &h.parent_session).len() == 2,
            "second report",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[1]["model"], "mockprov/model-b-longer",
            "{reports:?}"
        );
    }

    /// (c) Deleting the file removes the agent even though the
    /// creation snapshot still carries a stale same-id entry in the
    /// real wire shape (removal tracking, no resurrection).
    #[tokio::test]
    async fn custom_agent_delete_removes_stale_snapshot_entry() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("review done".to_string()),
        );
        let stale = serde_json::json!({
            "reviewer": {"id": "reviewer", "name": "Stale Reviewer", "description": "Reviews code", "model": "large", "allowed_tools": ["read", "grep"]}
        });
        let h = harness(
            "customdelete",
            provider.clone(),
            Some(custom_agents_config(stale)),
        );
        let file = write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/reviewer-model", "BODY"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look"}),
            ),
        );
        run_parent(&h, "run-custom-delete-1").await;
        assert_eq!(result_value(&h, "c1")["content"], "review done");
        assert_eq!(provider.child_requests().len(), 1);

        std::fs::remove_file(&file).expect("delete agent file");

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look again"}),
            ),
        );
        run_parent(&h, "run-custom-delete-2").await;
        let gone = result_value(&h, "c2");
        assert_eq!(gone["is_error"], Value::Bool(true), "{gone}");
        assert_eq!(gone["content"], "unknown subagent \"reviewer\"", "{gone}");

        // A later dispatch must not resurrect the stale snapshot
        // entry either.
        push_step(
            &provider,
            tool_call_step(
                "c3",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look once more"}),
            ),
        );
        run_parent(&h, "run-custom-delete-3").await;
        let still_gone = result_value(&h, "c3");
        assert_eq!(still_gone["content"], "unknown subagent \"reviewer\"");
        assert_eq!(provider.child_requests().len(), 1, "no new child ran");
    }

    /// (d) A malformed file dispatched by id errors naming the file;
    /// other agents and the default read variant are unaffected.
    #[tokio::test]
    async fn custom_agent_malformed_named_error_others_unaffected() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let h = harness(
            "custombroken",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        let broken = write_custom_agent(
            &h,
            "broken.md",
            "---\nname: broken\n---\nBody without a description.\n",
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/reviewer-model", "BODY"),
        );

        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "broken", "description": "broken", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-broken-1").await;
        let err = result_value(&h, "c1");
        assert_eq!(err["is_error"], Value::Bool(true), "{err}");
        let text = err["content"].as_str().expect("error text");
        assert!(
            text.contains(&broken.display().to_string()),
            "names the file: {text}"
        );
        assert!(text.contains("missing required description"), "{text}");
        // The file path is named exactly once (discovery messages
        // already embed it; no duplicated `from <path>:` segment).
        assert_eq!(
            text.matches(&broken.display().to_string()).count(),
            1,
            "path named once: {text}"
        );
        assert!(
            provider.child_requests().is_empty(),
            "malformed dispatch ran no child"
        );

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-broken-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "child answer");

        push_step(
            &provider,
            tool_call_step(
                "c3",
                serde_json::json!({"description": "default read", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-broken-3").await;
        assert_eq!(result_value(&h, "c3")["content"], "child answer");
        assert_eq!(provider.child_requests().len(), 2);

        // The global `<snapshot>` discovery-error key must never
        // match a dispatch: it falls through to unknown-subagent.
        push_step(
            &provider,
            tool_call_step(
                "c4",
                serde_json::json!({"agent": "<snapshot>", "description": "snap", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-broken-4").await;
        let snap = result_value(&h, "c4");
        assert_eq!(snap["content"], "unknown subagent \"<snapshot>\"", "{snap}");
        assert_eq!(provider.child_requests().len(), 2);
    }

    /// (e) Same-id file wins over the snapshot inline entry (Go
    /// load parity); a snapshot-only agent still works.
    #[tokio::test]
    async fn custom_agent_file_wins_over_snapshot_same_id() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let extra = serde_json::json!({
            "reviewer": {"id": "reviewer", "name": "Snapshot Reviewer", "description": "Reviews code", "model": "large", "allowed_tools": ["read"]},
            "inlineonly": {"id": "inlineonly", "name": "Inline Only", "description": "Inline agent", "model": "large", "allowed_tools": ["read"]},
        });
        let h = harness(
            "customprecedence",
            provider.clone(),
            Some(custom_agents_config(extra)),
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/file-model", "FILE-BODY-MARKER"),
        );

        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go", "background": true}),
            ),
        );
        run_parent(&h, "run-custom-prec-1").await;
        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "file-agent report",
        )
        .await;
        wait_wake_done(&h, &provider).await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[0]["model"], "mockprov/file-model",
            "file definition wins: {reports:?}"
        );
        let children = provider.child_requests();
        assert_eq!(children.len(), 1);
        let tools = child_tool_names(&children[0]);
        assert!(
            tools.iter().any(|n| n == "grep"),
            "file tools win over snapshot [read]: {tools:?}"
        );
        assert!(
            children[0].prompt.contains("FILE-BODY-MARKER"),
            "{prompt}",
            prompt = children[0].prompt
        );

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "inlineonly", "description": "inline", "prompt": "go inline"}),
            ),
        );
        run_parent(&h, "run-custom-prec-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "child answer");
        let children = provider.child_requests();
        assert_eq!(children.len(), 2);
        let inline_tools = child_tool_names(&children[1]);
        assert!(inline_tools.iter().any(|n| n == "read"), "{inline_tools:?}");
        assert!(
            !inline_tools.iter().any(|n| n == "grep"),
            "snapshot-only agent keeps its own tools: {inline_tools:?}"
        );
        // Prompt cleanliness (suffix-only assembly): a
        // snapshot-carried custom with no body produces NO
        // `<agent_instructions>` block in the child prompt.
        assert!(
            !children[1].prompt.contains("<agent_instructions>"),
            "empty body emits no suffix block: {}",
            children[1].prompt
        );
    }

    /// (f) Editing a file mid-run does not affect the in-flight
    /// child; the next dispatch sees the edit.
    #[tokio::test]
    async fn custom_agent_inflight_unaffected_by_midrun_edit() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Delayed {
                delay: Duration::from_millis(800),
                text: "slow answer".to_string(),
                usage: crate::provider::Usage::default(),
            },
        );
        let h = harness(
            "custominflight",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/model-a", "BODY-A-MARKER"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "slow review", "background": true}),
            ),
        );
        run_parent(&h, "run-custom-inflight-1").await;

        // Child is in flight (its request already recorded with the
        // original definition); edit the file mid-run.
        wait_until(
            || !provider.child_requests().is_empty(),
            "in-flight child request",
        )
        .await;
        write_custom_agent(
            &h,
            "reviewer.md",
            "---\nname: reviewer\ndescription: Reviews code\nmodel: mockprov/model-b-longer\ntools: [read]\n---\nBODY-B-MARKER\n",
        );

        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "in-flight report",
        )
        .await;
        wait_wake_done(&h, &provider).await;

        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[0]["model"], "mockprov/model-a",
            "in-flight child kept its original model: {reports:?}"
        );
        let first_child = provider.child_requests()[0].clone();
        assert!(
            first_child.prompt.contains("BODY-A-MARKER"),
            "in-flight child kept its original body: {}",
            first_child.prompt
        );
        assert!(
            !first_child.prompt.contains("BODY-B-MARKER"),
            "edit leaked into the running child"
        );
        let first_tools = child_tool_names(&first_child);
        assert!(
            first_tools.iter().any(|n| n == "grep"),
            "in-flight child kept its original tools: {first_tools:?}"
        );

        // The next dispatch sees the edit.
        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "second review"}),
            ),
        );
        run_parent(&h, "run-custom-inflight-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "slow answer");
        let children = provider.child_requests();
        assert_eq!(children.len(), 2);
        assert!(
            children[1].prompt.contains("BODY-B-MARKER"),
            "next dispatch sees the edit: {}",
            children[1].prompt
        );
        let second_tools = child_tool_names(&children[1]);
        assert!(
            !second_tools.iter().any(|n| n == "grep"),
            "edited tools apply to the next dispatch: {second_tools:?}"
        );
    }

    // --- Fix round 1 (I2/I3/I4, M1/M2/M5/M6) -------------------------------

    /// I2: changing builtin inheritance in the snapshot (files
    /// unchanged) forces rediscovery via the snapshot-agents hash
    /// in the cache key; the next dispatch inherits the NEW base.
    #[tokio::test]
    async fn custom_agent_snapshot_builtin_change_rediscoveries_inheritance() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let h = harness(
            "customcachekey",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        // No `tools:` in the file: allowed tools inherit the task
        // builtin's list from the snapshot.
        write_custom_agent(
            &h,
            "inheritor.md",
            "---\nname: inheritor\ndescription: Inherits task tools\n---\nINHERIT-BODY\n",
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "inheritor", "description": "inherit", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-cachekey-1").await;
        assert_eq!(result_value(&h, "c1")["content"], "child answer");
        let first_tools = child_tool_names(&provider.child_requests()[0]);
        assert!(
            first_tools.iter().any(|n| n == "grep"),
            "initial task inheritance includes grep: {first_tools:?}"
        );

        h.registry
            .config_apply_set(
                &h.ws_id,
                "agents.task.allowed_tools",
                serde_json::json!(["read"]),
            )
            .expect("change builtin task tools");

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "inheritor", "description": "inherit", "prompt": "go again"}),
            ),
        );
        run_parent(&h, "run-custom-cachekey-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "child answer");
        let second_tools = child_tool_names(&provider.child_requests()[1]);
        assert!(second_tools.iter().any(|n| n == "read"), "{second_tools:?}");
        assert!(
            !second_tools.iter().any(|n| n == "grep"),
            "changed builtin inheritance rediscovered: {second_tools:?}"
        );
    }

    /// I3: a resumed generation dispatching with a different
    /// params model reports the NEW model (post-claim display
    /// update), not the entry's first-dispatch display.
    #[tokio::test]
    async fn custom_agent_resume_report_shows_new_model() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let h = harness(
            "customresumemodel",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"description": "first", "prompt": "go", "background": true, "model": "mockprov/model-a"}),
            ),
        );
        run_parent(&h, "run-custom-resume-1").await;
        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "first report",
        )
        .await;
        wait_wake_done(&h, &provider).await;
        let first = subagent_reports(&h, &h.parent_session);
        assert_eq!(first[0]["model"], "mockprov/model-a", "{first:?}");
        let child_session = first[0]["session_id"]
            .as_str()
            .expect("child session id")
            .to_string();

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"description": "second", "prompt": "again", "background": true, "sessionID": child_session, "model": "mockprov/model-b-longer"}),
            ),
        );
        run_parent(&h, "run-custom-resume-2").await;
        wait_until(
            || subagent_reports(&h, &h.parent_session).len() == 2,
            "second report",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[1]["model"], "mockprov/model-b-longer",
            "resumed report carries the new display model: {reports:?}"
        );
        assert_eq!(reports[1]["session_id"], child_session);
    }

    /// I4a: a snapshot entry re-added (via config/set) with
    /// DIFFERENT content after its file was deleted stands — the
    /// tombstone only removes the exact stale copy it took.
    #[tokio::test]
    async fn custom_agent_readded_snapshot_entry_invalidates_tombstone() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("review done".to_string()),
        );
        let stale = serde_json::json!({
            "reviewer": {"id": "reviewer", "name": "Stale Reviewer", "description": "Reviews code", "model": "large", "allowed_tools": ["read"]}
        });
        let h = harness(
            "customtombstone",
            provider.clone(),
            Some(custom_agents_config(stale)),
        );
        let file = write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/reviewer-model", "BODY"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look"}),
            ),
        );
        run_parent(&h, "run-custom-tomb-1").await;
        assert_eq!(result_value(&h, "c1")["content"], "review done");

        std::fs::remove_file(&file).expect("delete agent file");
        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look again"}),
            ),
        );
        run_parent(&h, "run-custom-tomb-2").await;
        assert_eq!(
            result_value(&h, "c2")["content"],
            "unknown subagent \"reviewer\""
        );

        // Re-add the id in the snapshot with different content.
        h.registry
            .config_apply_set(
                &h.ws_id,
                "agents.reviewer",
                serde_json::json!({"id": "reviewer", "name": "Readded Reviewer", "description": "Reviews code", "model": "large", "allowed_tools": ["read", "grep"]}),
            )
            .expect("re-add snapshot reviewer");

        push_step(
            &provider,
            tool_call_step(
                "c3",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "look once more"}),
            ),
        );
        run_parent(&h, "run-custom-tomb-3").await;
        assert_eq!(
            result_value(&h, "c3")["content"],
            "review done",
            "re-added entry stands: {}",
            result_value(&h, "c3")
        );
        let children = provider.child_requests();
        assert_eq!(children.len(), 2);
        let tools = child_tool_names(&children[1]);
        assert!(
            tools.iter().any(|n| n == "grep"),
            "new entry's tools apply: {tools:?}"
        );
    }

    /// M1+M7: mode gating — a discovered primary (`primary`) file
    /// rejects Go-shaped (`unknown subagent`), `all` is invocable,
    /// and an unknown mode falls back to subagent (warned at
    /// discovery).
    #[tokio::test]
    async fn custom_agent_mode_gating_primary_rejected_all_and_unknown_ok() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let h = harness(
            "custommodes",
            provider.clone(),
            Some(custom_agents_config(serde_json::json!({}))),
        );
        write_custom_agent(
            &h,
            "primaryx.md",
            "---\nname: primaryx\ndescription: Primary only\nmode: primary\ntools: [read]\n---\nBODY-P\n",
        );
        write_custom_agent(
            &h,
            "allyx.md",
            "---\nname: allyx\ndescription: All modes\nmode: all\ntools: [read]\n---\nBODY-A2\n",
        );
        write_custom_agent(
            &h,
            "bananax.md",
            "---\nname: bananax\ndescription: Unknown mode\nmode: banana\ntools: [read]\n---\nBODY-B2\n",
        );

        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "primaryx", "description": "primary", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-modes-1").await;
        let rejected = result_value(&h, "c1");
        assert_eq!(rejected["is_error"], Value::Bool(true), "{rejected}");
        assert_eq!(rejected["content"], "unknown subagent \"primaryx\"");
        assert!(provider.child_requests().is_empty());

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "allyx", "description": "all", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-modes-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "child answer");
        assert!(
            provider.child_requests()[0].prompt.contains("BODY-A2"),
            "mode=all invocable with body"
        );

        push_step(
            &provider,
            tool_call_step(
                "c3",
                serde_json::json!({"agent": "bananax", "description": "banana", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-modes-3").await;
        assert_eq!(
            result_value(&h, "c3")["content"],
            "child answer",
            "unknown mode treats as subagent"
        );
        assert!(provider.child_requests()[1].prompt.contains("BODY-B2"));
    }

    /// M2: explicit `params.model` beats the variant model on the
    /// wire (detached report display); a present-but-non-string
    /// variant model errors instead of being silently ignored.
    #[tokio::test]
    async fn custom_agent_param_model_beats_and_invalid_variant_model_errors() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let extra = serde_json::json!({
            "badnum": {"id": "badnum", "name": "Bad Num", "description": "Bad", "model": "large", "allowed_tools": ["read"], "model_selection": 42},
            "badobj": {"id": "badobj", "name": "Bad Obj", "description": "Bad", "model": "large", "allowed_tools": ["read"], "model_selection": {}},
        });
        let h = harness(
            "custommodelprec",
            provider.clone(),
            Some(custom_agents_config(extra)),
        );
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/file-model", "BODY"),
        );

        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go", "background": true, "model": "mockprov/param-model"}),
            ),
        );
        run_parent(&h, "run-custom-modelprec-1").await;
        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "param-model report",
        )
        .await;
        wait_wake_done(&h, &provider).await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports[0]["model"], "mockprov/param-model",
            "params.model wins over variant model: {reports:?}"
        );

        for (call_id, agent, run_id) in [
            ("c2", "badnum", "run-custom-modelprec-2"),
            ("c3", "badobj", "run-custom-modelprec-3"),
        ] {
            push_step(
                &provider,
                tool_call_step(
                    call_id,
                    serde_json::json!({"agent": agent, "description": "bad", "prompt": "go"}),
                ),
            );
            run_parent(&h, run_id).await;
            let err = result_value(&h, call_id);
            assert_eq!(err["is_error"], Value::Bool(true), "{err}");
            let text = err["content"].as_str().expect("error text");
            assert!(text.contains("invalid variant model"), "{text}");
            assert!(
                text.contains("missing a provider/model separator"),
                "{text}"
            );
        }
        assert_eq!(
            provider.child_requests().len(),
            1,
            "invalid variant models ran no child"
        );
    }

    /// M5: an empty-string `agents_paths` entry is skipped, never
    /// anchored to (and walked as) the workspace root.
    #[tokio::test]
    async fn custom_agent_empty_agents_path_entry_skipped() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("child answer".to_string()),
        );
        let mut config = custom_agents_config(serde_json::json!({}));
        config["options"]["agents_paths"] = serde_json::json!(["", "agents"]);
        let h = harness("customemptypath", provider.clone(), Some(config));
        // A valid agent file at the workspace ROOT: discovered only
        // if the empty entry wrongly anchored to the workspace.
        std::fs::write(
            h.data_dir.join("rootagent.md"),
            "---\nname: rootagent\ndescription: At root\ntools: [read]\n---\nROOT-BODY\n",
        )
        .expect("root agent fixture");
        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/reviewer-model", "BODY"),
        );

        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "rootagent", "description": "root", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-empty-1").await;
        assert_eq!(
            result_value(&h, "c1")["content"],
            "unknown subagent \"rootagent\"",
            "workspace root must not be walked via the empty entry"
        );

        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-empty-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "child answer");
    }

    /// M6: production path — agents only on the registry's proto
    /// `agents` channel (snapshot config carries no `agents` key)
    /// still supply builtin bases for discovery overlay.
    #[tokio::test]
    async fn custom_agent_registry_only_agents_overlay() {
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("review done".to_string()),
        );
        // Harness variant seeding the proto AgentDef channel
        // (Go's Workspace.Agents), with a config snapshot that has
        // NO "agents" key.
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-subagent-{}-customregistry-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let registry = Registry::new(data_dir.clone());
        let agent_def = |id: &str, tools: &[&str]| crate::proto::AgentDef {
            id: id.to_string(),
            model: "large".to_string(),
            allowed_tools: tools.iter().map(|t| (*t).to_string()).collect(),
            ..Default::default()
        };
        let mut agents = std::collections::BTreeMap::new();
        agents.insert(
            "coder".to_string(),
            agent_def(
                "coder",
                &[
                    "read", "write", "edit", "grep", "glob", "shell", "search", "skill", "subagent",
                ],
            ),
        );
        agents.insert(
            "task".to_string(),
            agent_def(
                "task",
                &["read", "grep", "glob", "shell", "search", "skill"],
            ),
        );
        agents.insert(
            "plan".to_string(),
            agent_def("plan", &["read", "grep", "glob"]),
        );
        std::fs::write(
            data_dir.join("crush.json"),
            r#"{"options":{"agents_paths":["agents"]},"providers":{"mockprov":{"type":"completions","api_key":"test-key","base_url":"http://127.0.0.1:9/v1","models":[{"id":"parent-model","name":"Parent Model","context_window":200000}]}},"models":{"large":{"model":"parent-model","provider":"mockprov"}}}"#,
        )
        .expect("write config fixture");
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                agents: Some(agents),
                ..Default::default()
            })
            .expect("create workspace");
        let broker = Broker::new();
        let provider_dyn: Arc<dyn Provider> = provider.clone();
        let supervisor = Supervisor::new(
            ws.id.clone(),
            registry.clone(),
            broker.clone(),
            provider_dyn,
        )
        .with_fixed_provider();
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        let h = Harness {
            supervisor,
            registry,
            broker,
            ws_id: ws.id,
            data_dir,
            parent_session,
        };
        assert!(
            h.supervisor.snapshot_value().get("agents").is_none(),
            "config snapshot carries no agents key"
        );

        write_custom_agent(
            &h,
            "reviewer.md",
            &reviewer_file("mockprov/reviewer-model", "REGISTRY-BODY"),
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-registry-1").await;
        assert_eq!(result_value(&h, "c1")["content"], "review done");
        let children = provider.child_requests();
        assert_eq!(children.len(), 1);
        assert!(
            children[0].prompt.contains("REGISTRY-BODY"),
            "discovered overlay over registry agents: {}",
            children[0].prompt
        );
        let tools = child_tool_names(&children[0]);
        assert!(tools.iter().any(|n| n == "grep"), "{tools:?}");
    }

    /// I1 (final wave): discovered `allowed_mcp` is enforced at
    /// the child gate sites, production shape (agents only via the
    /// registry proto channel + discovered file; the config
    /// snapshot carries no `agents` key). Default task base
    /// (`allowed_mcp` {}) → mock MCP tools neither advertised to
    /// the child nor callable; editing the file to `base: coder`
    /// (unrestricted) → the next dispatch calls the mock tool.
    #[cfg(unix)]
    #[tokio::test]
    async fn custom_agent_mcp_admission_follows_discovered_base() {
        let python3_ok = std::process::Command::new("python3")
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !python3_ok {
            return;
        }
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let aux = std::env::temp_dir().join(format!(
            "crush-sup-subagent-{}-custommcpaux-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&aux).expect("aux dir");
        let log = aux.join("requests.jsonl");
        let pidfile = aux.join("server.pid");
        let script = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mock_mcp_server.py");

        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .extend([
                vec![
                    ProviderPart::ToolCall {
                        id: "cc1".to_string(),
                        name: "mcp_mock_echo".to_string(),
                        input: serde_json::json!({"text": "hello"}).to_string(),
                        provider_executed: false,
                    },
                    ProviderPart::finish("tool_use"),
                ],
                vec![
                    ProviderPart::Text("done-a".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
                vec![
                    ProviderPart::ToolCall {
                        id: "cc2".to_string(),
                        name: "mcp_mock_echo".to_string(),
                        input: serde_json::json!({"text": "hello"}).to_string(),
                        provider_executed: false,
                    },
                    ProviderPart::finish("tool_use"),
                ],
                vec![
                    ProviderPart::Text("done-b".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
            ]);

        // Registry-only agents + mock MCP config; the config
        // snapshot itself carries NO `agents` key (production).
        let data_dir = std::env::temp_dir().join(format!(
            "crush-sup-subagent-{}-custommcp-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&data_dir).expect("create data dir");
        let registry = Registry::new(data_dir.clone());
        let agent_def = |id: &str, tools: &[&str]| crate::proto::AgentDef {
            id: id.to_string(),
            model: "large".to_string(),
            allowed_tools: tools.iter().map(|t| (*t).to_string()).collect(),
            ..Default::default()
        };
        let mut agents = std::collections::BTreeMap::new();
        agents.insert(
            "coder".to_string(),
            agent_def(
                "coder",
                &[
                    "read", "write", "edit", "grep", "glob", "shell", "search", "skill", "subagent",
                ],
            ),
        );
        agents.insert(
            "task".to_string(),
            agent_def(
                "task",
                &["read", "grep", "glob", "shell", "search", "skill"],
            ),
        );
        agents.insert(
            "plan".to_string(),
            agent_def("plan", &["read", "grep", "glob"]),
        );
        let config = serde_json::json!({
            "providers": {"mockprov": {"type": "completions", "api_key": "test-key", "base_url": "http://127.0.0.1:9/v1", "models": [{"id": "parent-model", "name": "Parent Model", "context_window": 200000}]}},
            "models": {"large": {"model": "parent-model", "provider": "mockprov"}},
            "mcp": {"mock": {
                "type": "stdio",
                "command": "python3",
                "args": [script],
                "env": {
                    "MOCK_MCP_LOG": log.display().to_string(),
                    "MOCK_MCP_PIDFILE": pidfile.display().to_string(),
                },
                "timeout": 5,
            }},
            "options": {"agents_paths": ["agents"]},
        });
        std::fs::write(
            data_dir.join("crush.json"),
            serde_json::to_string(&config).expect("serialize config fixture"),
        )
        .expect("write config fixture");
        let ws = registry
            .create(crate::proto::Workspace {
                path: data_dir.display().to_string(),
                client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
                agents: Some(agents),
                ..Default::default()
            })
            .expect("create workspace");
        let broker = Broker::new();
        let provider_dyn: Arc<dyn Provider> = provider.clone();
        let supervisor = Supervisor::new(
            ws.id.clone(),
            registry.clone(),
            broker.clone(),
            provider_dyn,
        )
        .with_fixed_provider();
        supervisor.set_interactive(false);
        let parent_session = "parent-1".to_string();
        registry
            .with_db(&ws.id, |db: &Db| {
                let mut params = CreateSessionParams::new(parent_session.clone(), "Parent");
                params.directory = Some(data_dir.display().to_string());
                db.create_session(&params)
                    .map_err(|e| crate::workspace::RegistryError::Db(e.to_string()))?;
                Ok::<(), crate::workspace::RegistryError>(())
            })
            .expect("seed parent session");
        let h = Harness {
            supervisor,
            registry,
            broker,
            ws_id: ws.id,
            data_dir,
            parent_session,
        };

        // The child inherits the parent's automatic approval, so
        // an admitted MCP call executes without a grant round-trip
        // (mirrors `child_inherits_parent_auto_approval`).
        h.supervisor
            .permission_broker()
            .auto_approve_session(&h.parent_session);
        let sup = h.supervisor.clone();
        wait_until(
            move || sup.mcp_manager().state("mock") == Some(crate::mcp::McpState::Ready),
            "mock MCP server ready",
        )
        .await;

        // (a) Default task base: discovered allowed_mcp is {}.
        write_custom_agent(
            &h,
            "reviewer.md",
            "---\nname: reviewer\ndescription: Reviews code\ntools: [read]\n---\nBODY\n",
        );
        push_step(
            &provider,
            tool_call_step(
                "c1",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go"}),
            ),
        );
        run_parent(&h, "run-custom-mcp-1").await;
        assert_eq!(result_value(&h, "c1")["content"], "done-a");
        // Two provider requests for the one child (tool step +
        // text step); index 0 is its first step.
        let children = provider.child_requests();
        assert_eq!(children.len(), 2, "{children:?}");
        let tools_a = child_tool_names(&children[0]);
        assert!(
            !tools_a.iter().any(|name| name == "mcp_mock_echo"),
            "task-base child defs exclude dynamic MCP: {tools_a:?}"
        );
        let child_results_a = tool_results(&h, &children[0].session_id);
        let refused = child_results_a
            .iter()
            .find(|r| r["tool_call_id"] == "cc1")
            .expect("child mcp result");
        assert_eq!(refused["is_error"], Value::Bool(true), "{refused}");
        assert!(
            refused["content"]
                .as_str()
                .expect("refusal text")
                .contains("not available for agent reviewer"),
            "{refused}"
        );
        let logged = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(logged.contains("tools/list"), "server started: {logged}");
        assert!(
            !logged.contains("tools/call"),
            "task-base child never reached the mock: {logged}"
        );

        // (b) Edit base to coder: allowed_mcp becomes unrestricted.
        write_custom_agent(
            &h,
            "reviewer.md",
            "---\nname: reviewer\ndescription: Reviews code\nbase: coder\ntools: [read]\n---\nBODY\n",
        );
        push_step(
            &provider,
            tool_call_step(
                "c2",
                serde_json::json!({"agent": "reviewer", "description": "review", "prompt": "go again"}),
            ),
        );
        run_parent(&h, "run-custom-mcp-2").await;
        assert_eq!(result_value(&h, "c2")["content"], "done-b");
        let children = provider.child_requests();
        assert_eq!(children.len(), 4, "{children:?}");
        let tools_b = child_tool_names(&children[2]);
        assert!(
            tools_b.iter().any(|name| name == "mcp_mock_echo"),
            "coder-base child defs admit dynamic MCP: {tools_b:?}"
        );
        let child_results_b = tool_results(&h, &children[2].session_id);
        let called = child_results_b
            .iter()
            .find(|r| r["tool_call_id"] == "cc2")
            .expect("child mcp result");
        assert_ne!(
            called["is_error"],
            Value::Bool(true),
            "coder-base child calls the mock: {called}"
        );
        assert_eq!(called["content"], "hello", "{called}");
        let logged = std::fs::read_to_string(&log).unwrap_or_default();
        assert!(
            logged.contains("tools/call"),
            "coder-base child reached the mock: {logged}"
        );
        h.supervisor.cancel_all();
    }

    // --- Retained subagent state (#120) -------------------------------------

    fn retained_test_entry(label: &str) -> Arc<DispatchedEntry> {
        Arc::new(DispatchedEntry::new(
            label.to_string(),
            format!("child-{label}"),
            "parent-1".to_string(),
            "read".to_string(),
            "stub/model".to_string(),
            CancellationToken::new(),
        ))
    }

    fn retained_outcome(rc: crate::supervisor::ChildRunOutcome) -> ChildOutcome {
        ChildOutcome::from_run(&rc)
    }

    #[test]
    fn retained_outcome_taxonomy_flags() {
        use crate::supervisor::ChildRunOutcome;
        // Provider error: retainable.
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            error: "provider returned 429".to_string(),
            ..Default::default()
        });
        assert!(o.is_error && o.retainable, "{o:?}");
        // Content filter: never retainable (retrying the same task
        // on the same model is refused again by construction).
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "content_filter".to_string(),
            ..Default::default()
        });
        assert!(o.is_error && !o.retainable, "{o:?}");
        // Max tokens: retainable (resuming in smaller steps works).
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "max_tokens".to_string(),
            ..Default::default()
        });
        assert!(o.is_error && o.retainable, "{o:?}");
        // Cancelled run without an explicit stop reason: retainable
        // (settle's stop_reason gate excludes explicit stops).
        let o = retained_outcome(ChildRunOutcome {
            cancelled: true,
            ..Default::default()
        });
        assert!(o.is_error && o.cancelled && o.retainable, "{o:?}");
        // Empty output with no error: retainable.
        let o = retained_outcome(ChildRunOutcome::default());
        assert!(o.is_error && o.retainable, "{o:?}");
        // Clean success: not retainable.
        let o = retained_outcome(ChildRunOutcome {
            text: "done".to_string(),
            finish_reason: "end_turn".to_string(),
            ..Default::default()
        });
        assert!(!o.is_error && !o.retainable, "{o:?}");
    }

    /// Issue #124 item 3: a supervisor constructed outside a tokio
    /// runtime gets no sweeper at construction (the spawn attempt
    /// no-ops), but the first production turns inside a runtime
    /// spawn it via the `run_active` entry ensure, and a
    /// short-TTL retained entry then expires with no manual tick
    /// and exactly one delivery. (The sync-context no-op pin
    /// calls ensure directly because `run_active` is async and
    /// cannot run without a runtime at all.)
    #[test]
    fn retained_ensure_spawn_after_sync_construction_expires_without_manual_tick() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("retained-ensure", provider, None);
        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.set_retained_ttl(Duration::from_millis(30));
        runtime.set_sweep_interval(Duration::from_millis(10));
        // Plain #[test] thread: no runtime is current, so the
        // construction-time spawn (and this explicit retry) no-op
        // and the spawned flag stays clear for a later ensure.
        h.supervisor.ensure_retained_sweeper();
        assert!(
            !runtime.sweeper_spawned.load(Ordering::SeqCst),
            "no runtime current: sweeper must stay unspawned"
        );
        let entry = retained_test_entry("ensure");
        let (_token, generation) = entry.claim().expect("claim");
        entry.settle(
            generation,
            retained_outcome(ChildRunOutcome {
                error: "provider returned 429".to_string(),
                ..Default::default()
            }),
        );
        assert_eq!(entry.state(), DispatchState::Retained);
        runtime.register(entry.clone());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            // Drive two real parent turns through the production
            // choke point (`run` → `run_accepted` → `run_active`,
            // whose entry ensures the sweeper): the ensure runs
            // twice, the spawn happens exactly once.
            for i in 1..=2 {
                let rc = tokio::time::timeout(
                    Duration::from_secs(10),
                    h.supervisor.run(
                        &h.supervisor.workspace_token(),
                        &h.parent_session,
                        "ensure sweeper",
                        &format!("run-ensure-{i}"),
                    ),
                )
                .await
                .expect("parent run completes")
                .expect("terminal payload");
                assert!(!rc.cancelled, "{rc:?}");
            }
            assert!(
                runtime.sweeper_spawned.load(Ordering::SeqCst),
                "run_active ensure inside a runtime spawns the sweeper"
            );
            wait_until(
                || entry.state() == DispatchState::Failed,
                "ensured sweeper to expire the entry without a manual tick",
            )
            .await;
            wait_until(
                || subagent_reports(&h, &h.parent_session).len() == 1,
                "single expiry report to land",
            )
            .await;
            assert_eq!(
                subagent_reports(&h, &h.parent_session).len(),
                1,
                "exactly one expiry delivery"
            );
            // Let the loop observe the cancel and exit before the
            // runtime drops.
            h.supervisor.workspace_token().cancel();
            tokio::time::sleep(Duration::from_millis(100)).await;
        });
    }

    /// Issue #124 item 1: a tick whose `now` was captured before an
    /// entry settled Retained in between sees `retained_at > now`;
    /// the age must saturate to zero instead of panicking, and the
    /// future-dated entry must not expire.
    #[tokio::test]
    async fn retained_future_retained_at_tick_neither_panics_nor_expires() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("retained-future", provider, None);
        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.set_retained_ttl(Duration::from_millis(30));
        let entry = retained_test_entry("future");
        let (_token, generation) = entry.claim().expect("claim");
        entry.settle(
            generation,
            retained_outcome(ChildRunOutcome {
                error: "provider returned 429".to_string(),
                ..Default::default()
            }),
        );
        assert_eq!(entry.state(), DispatchState::Retained);
        {
            let mut inner = entry.inner.lock().expect("entry mutex");
            inner.retained_at = Some(Instant::now() + Duration::from_secs(60));
        }
        runtime.register(entry.clone());
        // Must not panic (pre-fix: duration_since on a future time).
        runtime.expire_retained_tick(&h.supervisor).await;
        assert_eq!(
            entry.state(),
            DispatchState::Retained,
            "future-dated retained_at ages as zero, never past the TTL"
        );
    }

    /// Issue #124 item 2: provider-emitted finish reasons `"error"`
    /// and `"canceled"` (with `cancelled=false` and no `rc.error`)
    /// must map to retainable error outcomes, not fall through to
    /// the success arm just because the child produced text.
    #[test]
    fn retained_finish_error_and_canceled_provider_arms() {
        use crate::supervisor::ChildRunOutcome;
        // Provider "error" finish (e.g. Google RECITATION mapped to
        // "error"): error outcome, retainable, last words kept.
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "error".to_string(),
            ..Default::default()
        });
        assert!(o.is_error && o.retainable && !o.cancelled, "{o:?}");
        assert_eq!(
            o.content,
            "Provider stopped the response: The provider ended this response before it was complete (finish_reason=error). Try again, or use a different model.\n\nIts last output before stopping:\n\npartial",
            "{o:?}"
        );
        // Provider-emitted "canceled" finish (cancelled=false): the
        // internal-cancel early return must not swallow it, and it
        // must not pass as success either.
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "canceled".to_string(),
            cancelled: false,
            ..Default::default()
        });
        assert!(o.is_error && o.retainable && !o.cancelled, "{o:?}");
        assert_eq!(
            o.content,
            "Subagent stopped early: the provider canceled the response before it was complete, so it never finished the task.\n\nIts last output before stopping:\n\npartial",
            "{o:?}"
        );
        // Internal cancel path unchanged: `rc.cancelled` early
        // return wins over every finish-reason arm.
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "canceled".to_string(),
            cancelled: true,
            ..Default::default()
        });
        assert!(o.is_error && o.cancelled && o.retainable, "{o:?}");
        assert_eq!(o.content, "Failed to generate response: context canceled");
        // `rc.error` precedence (Go `runSubAgent` checks the run
        // error before `subAgentResponse`): a provider-"error"
        // finish that also carries `rc.error` surfaces the specific
        // error exactly once — no double wrap, no retainable flip.
        let o = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            error: "provider returned 429".to_string(),
            finish_reason: "error".to_string(),
            ..Default::default()
        });
        assert!(o.is_error && o.retainable && !o.cancelled, "{o:?}");
        assert_eq!(
            o.content, "Failed to generate response: provider returned 429",
            "{o:?}"
        );
        // Settle of a provider-"error" child: Retained, no report.
        let entry = retained_test_entry("perrfinish");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "error".to_string(),
            ..Default::default()
        });
        let (stop_reason, report) = entry.settle(generation, outcome);
        assert!(stop_reason.is_empty() && !report);
        assert_eq!(entry.state(), DispatchState::Retained);
    }

    /// Regression (CI #120): loop-synthesized deterministic errors
    /// (step-limit exhaustion, hook halts/blocks) are tagged
    /// `terminal_error` by the run loop and must settle terminally
    /// Failed — never Retained — so the parent still receives the
    /// failed report as pre-#120.
    #[test]
    fn retained_terminal_loop_errors_are_not_retainable() {
        use crate::supervisor::ChildRunOutcome;
        for message in [
            "step limit exceeded after 50 steps",
            "compaction blocked by hook: denied",
            "hook halted the turn",
        ] {
            let outcome = retained_outcome(ChildRunOutcome {
                error: message.to_string(),
                terminal_error: true,
                finish_reason: "error".to_string(),
                ..Default::default()
            });
            assert!(outcome.is_error, "{message}: {outcome:?}");
            assert!(!outcome.retainable, "{message} must be terminal");
        }
        // The terminal tag wins over every finish-reason arm too
        // (cancelled/success paths are unaffected by construction).
        let outcome = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            error: "step limit exceeded after 50 steps".to_string(),
            terminal_error: true,
            finish_reason: "max_tokens".to_string(),
            ..Default::default()
        });
        assert!(outcome.is_error && !outcome.retainable, "{outcome:?}");
        // Step-limit settle: Failed (not Retained) and reportable.
        let entry = retained_test_entry("steplimit");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            error: "step limit exceeded after 50 steps".to_string(),
            terminal_error: true,
            finish_reason: "error".to_string(),
            ..Default::default()
        });
        let (_stop_reason, report) = entry.settle(generation, outcome);
        assert!(report, "terminal settle still reports when detached");
        assert_eq!(entry.state(), DispatchState::Failed);
    }

    #[test]
    fn retained_provider_error_settles_retained() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("perr");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            error: "provider returned 429".to_string(),
            ..Default::default()
        });
        let (stop_reason, report) = entry.settle(generation, outcome.clone());
        assert!(stop_reason.is_empty());
        assert!(!report, "a retained settle never reports");
        assert_eq!(entry.state(), DispatchState::Retained);
        assert_eq!(entry.reported_status(), "retained");
        assert_eq!(entry.outcome(), Some(outcome));
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(inner.retained_at.is_some(), "TTL anchor recorded");
        assert!(inner.retained_report_owed, "detached settle owes a report");
    }

    #[test]
    fn retained_content_filter_settles_failed() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("filter");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "content_filter".to_string(),
            ..Default::default()
        });
        let (_stop_reason, report) = entry.settle(generation, outcome);
        assert!(report, "non-retainable detached settle still reports");
        assert_eq!(entry.state(), DispatchState::Failed);
        assert_eq!(entry.reported_status(), "failed");
    }

    #[test]
    fn retained_max_tokens_settles_retained_inline_owes_no_report() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("maxtok");
        let (_token, generation) = entry.claim().expect("claim");
        entry.run_inline(generation);
        let outcome = retained_outcome(ChildRunOutcome {
            text: "partial".to_string(),
            finish_reason: "max_tokens".to_string(),
            ..Default::default()
        });
        let (_stop_reason, report) = entry.settle(generation, outcome);
        assert!(!report);
        assert_eq!(entry.state(), DispatchState::Retained);
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(!inner.retained_report_owed, "inline settle owes no report");
    }

    #[test]
    fn retained_success_settles_finished() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("ok");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            text: "done".to_string(),
            finish_reason: "end_turn".to_string(),
            ..Default::default()
        });
        let (_stop_reason, report) = entry.settle(generation, outcome);
        assert!(report);
        assert_eq!(entry.state(), DispatchState::Finished);
    }

    #[test]
    fn retained_stop_reason_beats_retainable() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("stopped");
        let (_token, generation) = entry.claim().expect("claim");
        assert!(entry.stop("the parent turn was cancelled"));
        let outcome = retained_outcome(ChildRunOutcome {
            error: "provider returned 429".to_string(),
            ..Default::default()
        });
        assert!(outcome.retainable);
        let (stop_reason, _report) = entry.settle(generation, outcome);
        assert_eq!(stop_reason, "the parent turn was cancelled");
        assert_eq!(entry.state(), DispatchState::Stopped);
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(inner.retained_at.is_none());
        assert!(!inner.retained_report_owed);
    }

    #[test]
    fn retained_stop_is_noop_and_expire_transitions() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("expire");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            error: "connection reset".to_string(),
            ..Default::default()
        });
        entry.settle(generation, outcome.clone());
        assert_eq!(entry.state(), DispatchState::Retained);

        // Parent-cancel of an already-stopped retained entry: no-op.
        assert!(!entry.stop("the parent turn was cancelled"));
        assert_eq!(entry.state(), DispatchState::Retained);
        assert_eq!(entry.outcome(), Some(outcome.clone()));

        // Wrong generation: no-op.
        assert!(entry.expire_retained(generation + 1).is_none());
        assert_eq!(entry.state(), DispatchState::Retained);

        // Expiry: Retained -> Failed, outcome kept, owed flag returned.
        let expired = entry
            .expire_retained(generation)
            .expect("retained generation expires");
        assert_eq!(expired.outcome, outcome.clone());
        assert!(expired.report_owed);
        assert_eq!(expired.status, "failed");
        assert_eq!(expired.model_display, "stub/model");
        assert_eq!(entry.state(), DispatchState::Failed);
        assert_eq!(entry.outcome(), Some(outcome));
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(inner.retained_at.is_none());
        assert!(!inner.retained_report_owed);
        drop(inner);
        // A second expiry is a no-op.
        assert!(entry.expire_retained(generation).is_none());
    }

    #[test]
    fn retained_claim_clears_retained_fields() {
        use crate::supervisor::ChildRunOutcome;
        let entry = retained_test_entry("reclaim");
        let (_token, generation) = entry.claim().expect("claim");
        let outcome = retained_outcome(ChildRunOutcome {
            error: "provider returned 429".to_string(),
            ..Default::default()
        });
        entry.settle(generation, outcome);
        assert_eq!(entry.state(), DispatchState::Retained);

        let (_token2, generation2) = entry.claim().expect("retained is claimable");
        assert_eq!(generation2, generation + 1);
        assert_eq!(entry.state(), DispatchState::Running);
        assert!(entry.outcome().is_none());
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(inner.retained_at.is_none());
        assert!(!inner.retained_report_owed);
    }

    #[test]
    fn retained_prune_skips_retained_entries() {
        use crate::supervisor::ChildRunOutcome;
        let runtime = Arc::new(SubagentRuntime::new());
        let retained_entry = retained_test_entry("kept");
        {
            let (_token, generation) = retained_entry.claim().expect("claim");
            retained_entry.settle(
                generation,
                retained_outcome(ChildRunOutcome {
                    error: "provider returned 429".to_string(),
                    ..Default::default()
                }),
            );
        }
        runtime.register(retained_entry);
        for i in 0..9 {
            let entry = retained_test_entry(&format!("done{i}"));
            let (_token, generation) = entry.claim().expect("claim");
            entry.settle(
                generation,
                retained_outcome(ChildRunOutcome {
                    text: "done".to_string(),
                    finish_reason: "end_turn".to_string(),
                    ..Default::default()
                }),
            );
            runtime.register(entry);
        }
        runtime.prune();
        let entries = runtime.entries.lock().expect("registry mutex");
        assert_eq!(entries.len(), 9, "8 finished kept + the retained entry");
        assert!(
            entries
                .values()
                .any(|e| e.state() == DispatchState::Retained),
            "retained entry survives prune"
        );
    }

    /// Sync e2e: the child reads a marker file (tool step), then the
    /// provider drops mid-generation → inline result is an error
    /// naming the resumable sessionID and the entry is Retained;
    /// resuming by sessionID continues the same child session with
    /// the step-1 tool result in the provider request.
    #[tokio::test]
    async fn retained_sync_error_is_resumable_and_resume_continues() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "investigate", "prompt": "read the marker"}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .extend([
                vec![
                    ProviderPart::ToolCall {
                        id: "cc1".to_string(),
                        name: "read".to_string(),
                        input: serde_json::json!({"path": "marker.txt"}).to_string(),
                        provider_executed: false,
                    },
                    ProviderPart::finish("tool_use"),
                ],
                vec![
                    ProviderPart::Text("partial findings".to_string()),
                    ProviderPart::Error(ProviderError::http(
                        429,
                        "Too Many Requests",
                        "provider returned 429 (Too Many Requests)",
                        vec![],
                    )),
                ],
                vec![
                    ProviderPart::Text("resumed and finished".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
            ]);
        let h = harness("retained-sync", provider.clone(), None);
        std::fs::write(h.data_dir.join("marker.txt"), "marker-content").expect("marker fixture");

        let first = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-retained-1",
            ),
        )
        .await
        .expect("first parent run completes")
        .expect("terminal payload");
        assert!(!first.cancelled, "{first:?}");

        let child_session_id = provider.child_requests()[0].session_id.clone();
        let results = tool_results(&h, &h.parent_session);
        let first_result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("first subagent result persisted");
        assert_eq!(
            first_result["is_error"],
            Value::Bool(true),
            "{first_result}"
        );
        let content = first_result["content"].as_str().expect("result content");
        assert!(content.contains("429"), "error text carried: {content}");
        assert!(
            content.contains(&child_session_id),
            "resumable sessionID named: {content}"
        );
        assert!(content.contains("resumable"), "resumable marker: {content}");
        assert!(content.contains("sessionID"), "sessionID marker: {content}");
        // No report was recorded against the parent for the retained stop.
        assert!(
            subagent_reports(&h, &h.parent_session).is_empty(),
            "retained settle records no report"
        );

        let runtime = h.supervisor.subagent_runtime().clone();
        let entry = runtime
            .entry_by_session(&h.parent_session, &child_session_id)
            .expect("entry registered");
        assert_eq!(entry.state(), DispatchState::Retained);
        assert!(!entry.stop("the parent turn was cancelled"));
        assert_eq!(entry.state(), DispatchState::Retained);

        // Resume by sessionID with no model: continues the same
        // child session and finishes.
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                tool_call_step(
                    "c2",
                    serde_json::json!({
                        "description": "follow",
                        "prompt": "continue",
                        "sessionID": child_session_id,
                    }),
                ),
                Duration::ZERO,
            ));
        let second = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "continue delegate",
                "run-retained-2",
            ),
        )
        .await
        .expect("second parent run completes")
        .expect("terminal payload");
        assert!(!second.cancelled, "{second:?}");

        let results = tool_results(&h, &h.parent_session);
        let second_result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c2")
            .expect("second subagent result persisted");
        assert_eq!(
            second_result["content"], "resumed and finished",
            "{second_result}"
        );
        assert_ne!(
            second_result["is_error"],
            Value::Bool(true),
            "{second_result}"
        );
        assert_eq!(entry.state(), DispatchState::Finished);

        // Continuity + protocol validity of the resumed generation's
        // first child request: the step-1 tool result is present and
        // every tool call in the transcript has its result.
        let child_requests = provider.child_requests();
        assert!(
            child_requests
                .iter()
                .all(|req| req.session_id == child_session_id),
            "no new child session was created"
        );
        let resume_request = child_requests.last().expect("resume request");
        let mut tool_call_ids: Vec<String> = Vec::new();
        let mut tool_result_ids: Vec<String> = Vec::new();
        let mut saw_marker_result = false;
        for message in &resume_request.messages {
            for part in &message.parts {
                match part {
                    proto::ContentPart::ToolCall(call) => {
                        tool_call_ids.push(call.id.clone());
                    }
                    proto::ContentPart::ToolResult(result) => {
                        tool_result_ids.push(result.tool_call_id.clone());
                        if result.tool_call_id == "cc1" && result.content.contains("marker-content")
                        {
                            saw_marker_result = true;
                        }
                    }
                    _ => {}
                }
            }
        }
        assert!(
            saw_marker_result,
            "resume request carries the step-1 tool result: calls={tool_call_ids:?} results={tool_result_ids:?}"
        );
        for call_id in &tool_call_ids {
            assert!(
                tool_result_ids.contains(call_id),
                "dangling tool_use {call_id} in resume request (results: {tool_result_ids:?})"
            );
        }
    }

    /// Detached suppression (fix round 1): a background dispatch
    /// whose child stops mid-generation settles Retained and the
    /// delivery path stands down entirely — no report part in the
    /// parent transcript and no wake-turn provider request — via
    /// settle's generation-scoped `report == false` snapshot.
    #[tokio::test]
    async fn retained_detached_error_suppresses_report_and_wake() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(vec![
                ProviderPart::Text("partial findings".to_string()),
                ProviderPart::Error(ProviderError::http(
                    429,
                    "Too Many Requests",
                    "provider returned 429 (Too Many Requests)",
                    vec![],
                )),
            ]);
        let h = harness("retained-detached", provider.clone(), None);

        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-retained-detached",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");

        // The background notice named the child session.
        let results = tool_results(&h, &h.parent_session);
        let notice = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("background notice persisted");
        let meta: Value =
            serde_json::from_str(notice["metadata"].as_str().expect("metadata")).expect("meta");
        assert_eq!(meta["backgrounded"], Value::Bool(true), "{meta}");
        let child_session_id = meta["session_id"].as_str().expect("session id").to_string();

        let entry = h
            .supervisor
            .subagent_runtime()
            .entry_by_session(&h.parent_session, &child_session_id)
            .expect("entry registered");
        // Deterministic settle seam: the entry reaches Retained,
        // which is recorded under the lock inside settle before
        // run_dispatched reads the returned report flag.
        wait_until(
            || entry.state() == DispatchState::Retained,
            "detached child to settle Retained",
        )
        .await;
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "parent idle after background notice",
        )
        .await;

        // A detached retained settle owes its (failed) report on
        // expiry, but must not record or wake now. The delivery
        // decision is synchronous after settle (prune + flag check,
        // no await), so any wrongful record/wake would land within
        // this bounded window anchored on the settle event.
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            assert!(
                subagent_reports(&h, &h.parent_session).is_empty(),
                "retained settle must record no report: {:?}",
                subagent_reports(&h, &h.parent_session)
            );
            assert!(
                !provider.requests().iter().any(|req| {
                    req.session_id == h.parent_session && req.prompt.contains("<subagent-report")
                }),
                "retained settle must not wake the parent"
            );
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(entry.reported_status(), "retained");
        let inner = entry.inner.lock().expect("entry mutex");
        assert!(inner.retained_at.is_some(), "TTL anchor recorded");
        assert!(inner.retained_report_owed, "detached settle owes a report");
    }

    // --- Retained TTL sweeper / expiry delivery / cap / races (#120 T2) -----

    fn retained_error_child_step(message: &str) -> Vec<ProviderPart> {
        vec![
            ProviderPart::Text("partial findings".to_string()),
            ProviderPart::Error(ProviderError::http(
                429,
                "Too Many Requests",
                message.to_string(),
                vec![],
            )),
        ]
    }

    /// Drives one detached (background=true) dispatch whose child
    /// stops on a provider error; returns the entry once it settles
    /// Retained. The caller queues the parent step (call_id) and
    /// the child error step beforehand.
    async fn drive_retained_detached_error(
        h: &Harness,
        call_id: &str,
        run_id: &str,
    ) -> Arc<DispatchedEntry> {
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                run_id,
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");
        let results = tool_results(h, &h.parent_session);
        let notice = results
            .iter()
            .find(|r| r["tool_call_id"] == call_id)
            .expect("background notice persisted");
        let meta: Value =
            serde_json::from_str(notice["metadata"].as_str().expect("metadata")).expect("meta");
        assert_eq!(meta["backgrounded"], Value::Bool(true), "{meta}");
        let child_session_id = meta["session_id"].as_str().expect("session id").to_string();
        let entry = h
            .supervisor
            .subagent_runtime()
            .entry_by_session(&h.parent_session, &child_session_id)
            .expect("entry registered");
        wait_until(
            || entry.state() == DispatchState::Retained,
            "detached child to settle Retained",
        )
        .await;
        entry
    }

    /// (a) A detached provider-error stop records nothing; a
    /// detached resume by sessionID completes and delivers exactly
    /// one report total (the success).
    #[tokio::test]
    async fn retained_detached_resume_after_error_reports_once() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-detached-resume", provider.clone(), None);
        let entry = drive_retained_detached_error(&h, "c1", "run-retained-a1").await;
        assert!(
            subagent_reports(&h, &h.parent_session).is_empty(),
            "no report while retained"
        );

        // Resume detached again with a scripted success.
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(vec![
                ProviderPart::Text("resumed detached success".to_string()),
                ProviderPart::finish("end_turn"),
            ]);
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                tool_call_step(
                    "c2",
                    serde_json::json!({
                        "description": "follow",
                        "prompt": "continue",
                        "sessionID": entry.session_id,
                        "background": true,
                    }),
                ),
                Duration::ZERO,
            ));
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "resume delegate",
                "run-retained-a2",
            ),
        )
        .await
        .expect("second parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");

        wait_until(
            || !subagent_reports(&h, &h.parent_session).is_empty(),
            "resumed success report to land",
        )
        .await;
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "wake turn to finish",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "exactly one report total: {reports:?}");
        assert_eq!(reports[0]["output"], "resumed detached success");
        assert_ne!(reports[0]["failed"], Value::Bool(true), "{reports:?}");
        assert_eq!(entry.state(), DispatchState::Finished);
    }

    /// (b) TTL expiry of a detached retained entry delivers exactly
    /// one failed report (original error content, status failed),
    /// settles the entry Failed, is idempotent under a second tick,
    /// and a post-expiry resume starts a fresh generation that
    /// completes.
    #[tokio::test]
    async fn retained_ttl_expiry_detached_delivers_failed_report_once() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-ttl-detached", provider.clone(), None);
        let entry = drive_retained_detached_error(&h, "c1", "run-retained-b1").await;
        assert!(subagent_reports(&h, &h.parent_session).is_empty());

        // Zero TTL: the retained entry is immediately expirable.
        h.supervisor.set_subagent_retained_ttl(Duration::ZERO);
        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.expire_retained_tick(&h.supervisor).await;

        assert_eq!(entry.state(), DispatchState::Failed);
        assert_eq!(entry.reported_status(), "failed");
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(
            reports.len(),
            1,
            "expiry delivers exactly one report: {reports:?}"
        );
        assert_eq!(reports[0]["status"], "failed", "{reports:?}");
        assert_eq!(reports[0]["failed"], Value::Bool(true), "{reports:?}");
        let output = reports[0]["output"].as_str().expect("report output");
        assert!(output.contains("429"), "original error carried: {output}");
        assert_eq!(
            reports[0]["session_id"],
            Value::String(entry.session_id.clone())
        );

        // Double-tick is idempotent: no second delivery.
        runtime.expire_retained_tick(&h.supervisor).await;
        assert_eq!(
            subagent_reports(&h, &h.parent_session).len(),
            1,
            "second tick must not redeliver"
        );

        // Post-expiry resume: today's settled-resume semantics — a
        // fresh generation on the same session completes.
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(vec![
                ProviderPart::Text("fresh generation done".to_string()),
                ProviderPart::finish("end_turn"),
            ]);
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                tool_call_step(
                    "c2",
                    serde_json::json!({
                        "description": "follow",
                        "prompt": "continue",
                        "sessionID": entry.session_id,
                        "background": true,
                    }),
                ),
                Duration::ZERO,
            ));
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "resume delegate",
                "run-retained-b2",
            ),
        )
        .await
        .expect("resume parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");
        wait_until(
            || subagent_reports(&h, &h.parent_session).len() == 2,
            "post-expiry resume report to land",
        )
        .await;
        wait_until(
            || !h.supervisor.is_busy(&h.parent_session),
            "wake turn to finish",
        )
        .await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 2, "{reports:?}");
        assert_eq!(reports[1]["output"], "fresh generation done", "{reports:?}");
        assert_ne!(reports[1]["failed"], Value::Bool(true), "{reports:?}");
        assert_eq!(entry.state(), DispatchState::Finished);
    }

    /// (c) TTL expiry of an inline-origin retained entry settles it
    /// Failed and records nothing (the inline caller already got
    /// the resumable result).
    #[tokio::test]
    async fn retained_ttl_expiry_inline_origin_records_nothing() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "investigate", "prompt": "go"}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-ttl-inline", provider.clone(), None);
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-retained-c1",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");
        let child_session_id = provider.child_requests()[0].session_id.clone();
        let runtime = h.supervisor.subagent_runtime().clone();
        let entry = runtime
            .entry_by_session(&h.parent_session, &child_session_id)
            .expect("entry registered");
        assert_eq!(entry.state(), DispatchState::Retained);

        runtime.set_retained_ttl(Duration::ZERO);
        runtime.expire_retained_tick(&h.supervisor).await;

        assert_eq!(entry.state(), DispatchState::Failed);
        assert!(
            subagent_reports(&h, &h.parent_session).is_empty(),
            "inline-origin expiry records no report"
        );
        // Idempotent: a second tick still records nothing.
        runtime.expire_retained_tick(&h.supervisor).await;
        assert!(subagent_reports(&h, &h.parent_session).is_empty());
    }

    /// (d) Retained cap: with 9 retained entries registered, one
    /// tick expires + delivers the oldest (by retained_at), leaving
    /// 8 Retained; prune still never removes a retained entry.
    #[tokio::test]
    async fn retained_cap_expires_oldest_and_delivers() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("retained-cap", provider.clone(), None);
        let runtime = h.supervisor.subagent_runtime().clone();
        let mut entries = Vec::new();
        for i in 0..9 {
            let entry = retained_test_entry(&format!("cap{i}"));
            let (_token, generation) = entry.claim().expect("claim");
            entry.settle(
                generation,
                retained_outcome(ChildRunOutcome {
                    error: format!("cap-error-{i}").to_string(),
                    ..Default::default()
                }),
            );
            assert_eq!(entry.state(), DispatchState::Retained);
            runtime.register(entry.clone());
            entries.push(entry);
        }

        // Large TTL: only the cap can expire anything.
        runtime.set_retained_ttl(Duration::from_secs(3600));
        runtime.expire_retained_tick(&h.supervisor).await;

        assert_eq!(entries[0].state(), DispatchState::Failed, "oldest expired");
        for entry in &entries[1..] {
            assert_eq!(entry.state(), DispatchState::Retained, "cap keeps 8");
        }
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "owed expiry delivers once: {reports:?}");
        let output = reports[0]["output"].as_str().expect("report output");
        assert!(output.contains("cap-error-0"), "oldest delivered: {output}");

        // Prune protection holds for the survivors.
        runtime.prune();
        for entry in &entries[1..] {
            assert_eq!(entry.state(), DispatchState::Retained);
            assert!(
                runtime
                    .entry_by_session(&h.parent_session, &entry.session_id)
                    .is_some(),
                "retained entry survives prune"
            );
        }
    }

    /// (e, claim-first arm): claiming the retained generation
    /// (Running) makes the tick's generation-guarded expiry a
    /// no-op — no report, no settle — and the claimed generation's
    /// own settle delivers exactly once.
    #[tokio::test]
    async fn retained_race_claim_before_tick_blocks_expiry() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-race-claim", provider.clone(), None);
        let entry = drive_retained_detached_error(&h, "c1", "run-retained-e1").await;

        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.set_retained_ttl(Duration::ZERO);
        let (_token2, generation2) = entry.claim().expect("retained is claimable");
        runtime.expire_retained_tick(&h.supervisor).await;
        assert_eq!(
            entry.state(),
            DispatchState::Running,
            "tick must not expire a running generation"
        );
        assert!(
            subagent_reports(&h, &h.parent_session).is_empty(),
            "tick after claim delivers nothing"
        );

        // The claimed generation completes detached: its settle
        // snapshot reports and the shared delivery lands once.
        let outcome = retained_outcome(ChildRunOutcome {
            text: "gen2 finished".to_string(),
            finish_reason: "end_turn".to_string(),
            ..Default::default()
        });
        let (stop_reason, report) = entry.settle(generation2, outcome.clone());
        assert!(report, "detached non-retained settle reports");
        deliver_report(&h.supervisor, &entry, &outcome, &stop_reason, None, None).await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert_eq!(reports[0]["output"], "gen2 finished");
        runtime.expire_retained_tick(&h.supervisor).await;
        assert_eq!(
            subagent_reports(&h, &h.parent_session).len(),
            1,
            "no second expiry delivery for the claimed generation"
        );
    }

    /// (e, tick-first arm): expiry wins generation 1 (exactly one
    /// failed report for it); a later claim starts a fresh
    /// generation whose success delivers its own single report —
    /// never two reports for generation 1.
    #[tokio::test]
    async fn retained_race_tick_before_claim_expires_first() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "bg", "prompt": "go", "background": true}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-race-tick", provider.clone(), None);
        let entry = drive_retained_detached_error(&h, "c1", "run-retained-e2").await;

        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.set_retained_ttl(Duration::ZERO);
        runtime.expire_retained_tick(&h.supervisor).await;
        assert_eq!(entry.state(), DispatchState::Failed);
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 1, "gen1 expiry delivers once: {reports:?}");
        assert_eq!(reports[0]["status"], "failed");

        let (_token2, generation2) = entry.claim().expect("post-expiry claim starts fresh");
        assert_eq!(entry.state(), DispatchState::Running);
        let outcome = retained_outcome(ChildRunOutcome {
            text: "gen2 after expiry".to_string(),
            finish_reason: "end_turn".to_string(),
            ..Default::default()
        });
        let (stop_reason, report) = entry.settle(generation2, outcome.clone());
        assert!(report);
        deliver_report(&h.supervisor, &entry, &outcome, &stop_reason, None, None).await;
        let reports = subagent_reports(&h, &h.parent_session);
        assert_eq!(reports.len(), 2, "one report per generation: {reports:?}");
        assert_eq!(reports[1]["output"], "gen2 after expiry");
        assert_ne!(reports[1]["failed"], Value::Bool(true));
    }

    /// Parent-gone expiry: a retained entry whose parent session
    /// does not exist settles Failed on tick expiry and delivery
    /// fails soft (logged) instead of panicking.
    #[tokio::test]
    async fn retained_expiry_parent_gone_settles_failed() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("retained-parent-gone", provider.clone(), None);
        let runtime = h.supervisor.subagent_runtime().clone();
        let entry = Arc::new(DispatchedEntry::new(
            "orphan-agent".to_string(),
            "child-orphan".to_string(),
            "parent-gone".to_string(),
            "read".to_string(),
            "stub/model".to_string(),
            h.supervisor.workspace_token(),
        ));
        let (_token, generation) = entry.claim().expect("claim");
        entry.settle(
            generation,
            retained_outcome(ChildRunOutcome {
                error: "provider returned 429".to_string(),
                ..Default::default()
            }),
        );
        assert_eq!(entry.state(), DispatchState::Retained);
        runtime.register(entry.clone());

        runtime.set_retained_ttl(Duration::ZERO);
        tokio::time::timeout(
            Duration::from_secs(10),
            runtime.expire_retained_tick(&h.supervisor),
        )
        .await
        .expect("tick completes against a gone parent");
        assert_eq!(entry.state(), DispatchState::Failed);
    }

    /// Fix round 1: a workspace cancel landing MID-TICK stops the
    /// tick at the next entry boundary — entries whose delivery
    /// had not started stay Retained with no report recorded.
    /// Entry A's expiry wake is gated behind a delayed parent
    /// provider step; the cancel lands inside that window.
    #[tokio::test]
    async fn retained_tick_cancel_mid_tick_leaves_later_entries_retained() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        // Gate the first wake turn's provider step behind a delay
        // long enough for the test to cancel inside it.
        provider
            .parent_steps
            .lock()
            .expect("steps mutex")
            .push_front((
                vec![
                    ProviderPart::Text("wake reply".to_string()),
                    ProviderPart::finish("end_turn"),
                ],
                Duration::from_millis(300),
            ));
        let h = harness("retained-tick-cancel", provider.clone(), None);
        let runtime = h.supervisor.subagent_runtime().clone();
        let mut entries = Vec::new();
        for label in ["gate-a", "gate-b"] {
            let entry = retained_test_entry(label);
            let (_token, generation) = entry.claim().expect("claim");
            entry.settle(
                generation,
                retained_outcome(ChildRunOutcome {
                    error: format!("{label}-error").to_string(),
                    ..Default::default()
                }),
            );
            assert_eq!(entry.state(), DispatchState::Retained);
            runtime.register(entry.clone());
            entries.push(entry);
        }
        runtime.set_retained_ttl(Duration::ZERO);

        let tick_runtime = runtime.clone();
        let tick_supervisor = h.supervisor.clone();
        let tick = tokio::spawn(async move {
            tick_runtime.expire_retained_tick(&tick_supervisor).await;
        });
        // Entry A expired (transition precedes its gated delivery);
        // cancel the workspace while that delivery is in flight.
        wait_until(
            || entries[0].state() == DispatchState::Failed,
            "first entry expiry transition",
        )
        .await;
        h.supervisor.workspace_token().cancel();
        tokio::time::timeout(Duration::from_secs(10), tick)
            .await
            .expect("tick finishes after cancel")
            .expect("tick task joins");

        // Semantics pinned: entry B's delivery never started, so B
        // is untouched — still Retained, still anchored, and no
        // report was recorded against it (the expiry fallback gate
        // also suppresses any post-cancel record).
        assert_eq!(entries[1].state(), DispatchState::Retained);
        {
            let inner = entries[1].inner.lock().expect("entry mutex");
            assert!(inner.retained_at.is_some(), "B still TTL-anchored");
            assert!(inner.retained_report_owed);
        }
        let reports = subagent_reports(&h, &h.parent_session);
        assert!(
            reports
                .iter()
                .all(|r| r["session_id"] != Value::String(entries[1].session_id.clone())),
            "no report recorded for the post-cancel entry: {reports:?}"
        );
    }

    /// Fix round 1: the inline resumable suffix renders the
    /// RUNTIME retained TTL (override 42s), not the 600s const.
    #[tokio::test]
    async fn retained_inline_suffix_renders_runtime_ttl() {
        let provider = distinguishing(
            "parent-1",
            vec![tool_call_step(
                "c1",
                serde_json::json!({"description": "investigate", "prompt": "go"}),
            )],
            ChildBehavior::Text("must not run directly".to_string()),
        );
        provider
            .child_steps
            .lock()
            .expect("child steps mutex")
            .push_back(retained_error_child_step(
                "provider returned 429 (Too Many Requests)",
            ));
        let h = harness("retained-suffix-ttl", provider.clone(), None);
        h.supervisor
            .set_subagent_retained_ttl(Duration::from_secs(42));
        let rc = tokio::time::timeout(
            Duration::from_secs(10),
            h.supervisor.run(
                &h.supervisor.workspace_token(),
                &h.parent_session,
                "delegate",
                "run-retained-suffix",
            ),
        )
        .await
        .expect("parent run completes")
        .expect("terminal payload");
        assert!(!rc.cancelled, "{rc:?}");
        let results = tool_results(&h, &h.parent_session);
        let result = results
            .iter()
            .find(|r| r["tool_call_id"] == "c1")
            .expect("inline result persisted");
        assert_eq!(result["is_error"], Value::Bool(true), "{result}");
        let content = result["content"].as_str().expect("result content");
        assert!(
            content.contains("within 42 seconds"),
            "runtime TTL rendered in suffix: {content}"
        );
        assert!(content.contains("resumable"), "{content}");
    }

    /// Fix round 1: the spawned sweeper loop expires entries on
    /// its own cadence (short interval override read at spawn, no
    /// manual tick) and stops expiring once its token cancels.
    #[tokio::test]
    async fn retained_sweeper_loop_expires_without_manual_tick() {
        use crate::supervisor::ChildRunOutcome;
        let provider = distinguishing(
            "parent-1",
            vec![],
            ChildBehavior::Text("unused".to_string()),
        );
        let h = harness("retained-loop", provider.clone(), None);
        let runtime = h.supervisor.subagent_runtime().clone();
        runtime.set_retained_ttl(Duration::from_millis(30));
        runtime.set_sweep_interval(Duration::from_millis(10));

        let make_retained = |label: &str| {
            let entry = retained_test_entry(label);
            let (_token, generation) = entry.claim().expect("claim");
            entry.settle(
                generation,
                retained_outcome(ChildRunOutcome {
                    error: format!("{label}-error").to_string(),
                    ..Default::default()
                }),
            );
            assert_eq!(entry.state(), DispatchState::Retained);
            runtime.register(entry.clone());
            entry
        };
        let first = make_retained("loop-a");

        // The harness supervisor's own construction-time sweeper
        // shares this runtime (its first poll may read the short
        // interval above), so the shutdown signal under test is
        // the ROOT workspace token both loops observe.
        spawn_retained_sweeper(runtime.clone(), h.supervisor.workspace_token());
        wait_until(
            || first.state() == DispatchState::Failed,
            "spawned sweeper to expire the entry without a manual tick",
        )
        .await;

        // Cancel: every loop exits and expires nothing further.
        h.supervisor.workspace_token().cancel();
        let second = make_retained("loop-b");
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            second.state(),
            DispatchState::Retained,
            "cancelled sweeper loop must not expire further entries"
        );
    }
}
