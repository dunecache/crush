//! Custom agent discovery from `agents_paths` directories.
//!
//! Rust port of Go `internal/agents` (`Parse`/`Discover`/`splitFrontmatter`)
//! plus the discovery/defaults half of `internal/config`
//! (`mergeCustomAgents` filters, `parseAgentMode`, `GlobalAgentsDirs`,
//! `ProjectAgentsDirs`, and the `load.go` `setDefaults` append order).
//! The YAML frontmatter parser is a hand-rolled subset (no new
//! dependencies): scalar strings (plain/single-/double-quoted), the
//! `disabled` bool, and `tools` as an inline-flow or block list.
//! Anything outside that subset (anchors, aliases, tags, block
//! scalars, nested/flow maps, tabs) is a per-file parse error — a
//! documented divergence from Go's yaml.v3.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use serde_json::Value;

use crate::subagent::parse_model_ref;

/// Total Markdown files scanned across all configured directories in one
/// discovery pass. Documented bound (Go has none): once the cap is hit,
/// scanning stops and one error names the directory being walked.
pub const MAX_FILES: usize = 512;

/// Maximum bytes read from a single agent file. Documented bound (Go
/// has none): an oversize file is skipped with a per-file error.
pub const MAX_FILE_BYTES: usize = 256 * 1024;

/// Built-in ids plus subagent shortcut names a custom agent may never
/// shadow (Go `reservedAgentIDs`, `internal/config/config.go`).
pub const RESERVED_AGENT_IDS: &[&str] = &["coder", "task", "plan", "read", "write"];

/// One parsed custom agent file (Go `agents.File`). `tools` keeps the
/// Go nil-vs-present distinction: `None` when the `tools` key is
/// absent (or null), `Some` when present — including `tools: []`,
/// which Go's merge treats as an explicit empty override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredAgent {
    pub id: String,
    pub name: String,
    pub description: String,
    pub body: String,
    pub base: String,
    pub model_raw: String,
    /// Raw frontmatter `mode` string (Go `agents.File.Mode`), already
    /// defaulted to `"subagent"` by `parse_file` when empty. Mapping
    /// to an [`AgentMode`] happens in the merge layer.
    pub mode: String,
    pub tools: Option<Vec<String>>,
    pub disabled: bool,
    pub source_path: PathBuf,
}

/// A parsed `provider/model#effort` selection (Go
/// `config.SelectedModel` as built by `mergeCustomAgents`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelSelection {
    pub provider: String,
    pub model: String,
    pub effort: String,
}

/// Go `config.AgentMode` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentMode {
    Agent,
    Subagent,
    All,
}

impl AgentMode {
    pub fn as_str(self) -> &'static str {
        match self {
            AgentMode::Agent => "agent",
            AgentMode::Subagent => "subagent",
            AgentMode::All => "all",
        }
    }
}

/// Go `parseAgentMode`: `""`/`subagent` → subagent, `primary`/`agent`
/// → agent, `all` → all (case-insensitive, trimmed). Unknown values
/// fall back to subagent with `false` (Go logs a warning).
pub fn parse_agent_mode(mode: &str) -> (AgentMode, bool) {
    match mode.trim().to_ascii_lowercase().as_str() {
        "" | "subagent" => (AgentMode::Subagent, true),
        "primary" | "agent" => (AgentMode::Agent, true),
        "all" => (AgentMode::All, true),
        _ => (AgentMode::Subagent, false),
    }
}

/// A custom agent after the Go `mergeCustomAgents` filters and base
/// resolution: `allowed_tools`/`allowed_mcp`/`context_paths` are the
/// effective (inherited-or-overridden) values, `base_prompt` is the
/// resolved scaffold id (`coder`/`task`/`plan`), and `body` is the
/// Markdown instructions body (Go `Agent.SystemPrompt`).
#[derive(Debug, Clone, PartialEq)]
pub struct EffectiveAgent {
    pub id: String,
    pub name: String,
    pub description: String,
    pub body: String,
    /// The file's `base` field verbatim (may be empty).
    pub base: String,
    /// Resolved scaffold prompt id inherited through the base chain.
    pub base_prompt: String,
    pub mode: AgentMode,
    pub model_raw: String,
    pub model: Option<ModelSelection>,
    /// The file's own `tools` when present (`None` = inherited).
    pub tools: Option<Vec<String>>,
    /// Effective tool allowlist (`None` = unrestricted, Go nil).
    pub allowed_tools: Option<Vec<String>>,
    /// Effective MCP allowlist object cloned from the snapshot base
    /// (`None` = unrestricted, Go nil map).
    pub allowed_mcp: Option<Value>,
    pub context_paths: Vec<String>,
    pub source_path: PathBuf,
}

/// One collected discovery error. `key` is the derivable agent id
/// (frontmatter `name` when parseable, else the filename stem; empty
/// for directory-level errors) so a dispatch for that id can surface
/// the failure by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryError {
    pub key: String,
    pub path: PathBuf,
    pub message: String,
}

/// Outcome of a full discovery+merge pass (Go `agents.Discover` plus
/// `mergeCustomAgents`).
#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveryOutcome {
    pub agents: Vec<EffectiveAgent>,
    pub errors: Vec<DiscoveryError>,
}

/// Stat fingerprint of the `.md` files under the configured
/// directories: sorted `(path, len, mtime)` entries. Compared at
/// dispatch time to decide whether a rediscovery is needed (the
/// cheap-trigger half of the live-refresh design; mirrors Go
/// `agentwatch.go`'s per-file size+mtime snapshot).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    entries: Vec<(PathBuf, u64, SystemTime)>,
}

impl Fingerprint {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

// --- Frontmatter split (Go `splitFrontmatter`) --------------------------

fn split_frontmatter(content: &str) -> Result<(String, String), String> {
    // Strip UTF-8 BOM; normalize CRLF/CR to LF (Go order matters:
    // CRLF first, then lone CR).
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let normalized = content.replace("\r\n", "\n").replace('\r', "\n");
    let lines: Vec<&str> = normalized.split('\n').collect();
    let start = lines
        .iter()
        .position(|line| !line.trim().is_empty())
        .ok_or_else(|| "no YAML frontmatter found".to_string())?;
    if lines[start].trim() != "---" {
        return Err("no YAML frontmatter found".to_string());
    }
    let end_offset = lines[start + 1..]
        .iter()
        .position(|line| line.trim() == "---")
        .ok_or_else(|| "unclosed frontmatter".to_string())?;
    let end = start + 1 + end_offset;
    Ok((
        lines[start + 1..end].join("\n"),
        lines[end + 1..].join("\n"),
    ))
}

fn filename_stem(path: &Path) -> String {
    let base = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    match base.rfind('.') {
        Some(idx) => base[..idx].to_string(),
        None => base,
    }
}

fn id_is_valid(id: &str) -> bool {
    let mut chars = id.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

// --- YAML-subset parser ---------------------------------------------------
//
// Supported: `key: scalar` lines (plain, single-quoted,
// double-quoted), `disabled` bools, `tools` inline-flow and block
// lists, blank lines, `#` comments. Everything else (anchors,
// aliases, tags, block scalars `|`/`>`, flow/nested maps, tabs,
// block-continuation lines) is a per-file error.

#[derive(Debug, Default)]
struct Frontmatter {
    name: String,
    description: String,
    base: String,
    model: String,
    mode: String,
    tools: Option<Vec<String>>,
    disabled: bool,
}

#[derive(Debug, PartialEq)]
enum Scalar {
    Null,
    Str(String),
}

fn is_null_token(token: &str) -> bool {
    matches!(token, "" | "~" | "null" | "Null" | "NULL")
}

/// Strips a trailing ` #...` comment from a plain (unquoted) token.
/// A token that is only a comment (`# ...` after trimming, i.e. the
/// value position after `key:`) strips to empty — YAML null
/// semantics (Go yaml.v3), so `description: # c` is a missing
/// description, not the literal string `"# c"`.
fn strip_plain_comment(token: &str) -> &str {
    if token.trim_start().starts_with('#') {
        return "";
    }
    let bytes = token.as_bytes();
    for i in 0..bytes.len() {
        if bytes[i] == b'#' && i > 0 && (bytes[i - 1] == b' ' || bytes[i - 1] == b'\t') {
            return token[..i].trim_end();
        }
    }
    token.trim_end()
}

fn check_quoted_tail(tail: &str) -> Result<(), String> {
    let tail = tail.trim_start();
    if tail.is_empty() || tail.starts_with('#') {
        Ok(())
    } else {
        Err(format!(
            "unexpected trailing characters {tail:?} after quoted scalar"
        ))
    }
}

fn parse_single_quoted(token: &str) -> Result<Scalar, String> {
    let mut out = String::new();
    let chars: Vec<char> = token.chars().collect();
    let mut i = 1; // skip opening '
    while i < chars.len() {
        if chars[i] == '\'' {
            if i + 1 < chars.len() && chars[i + 1] == '\'' {
                out.push('\'');
                i += 2;
                continue;
            }
            let tail: String = chars[i + 1..].iter().collect();
            check_quoted_tail(&tail)?;
            return Ok(Scalar::Str(out));
        }
        out.push(chars[i]);
        i += 1;
    }
    Err("unterminated single-quoted scalar".to_string())
}

fn parse_double_quoted(token: &str) -> Result<Scalar, String> {
    let chars: Vec<char> = token.chars().collect();
    let mut out = String::new();
    let mut i = 1; // skip opening "
    while i < chars.len() {
        let c = chars[i];
        if c == '"' {
            let tail: String = chars[i + 1..].iter().collect();
            check_quoted_tail(&tail)?;
            return Ok(Scalar::Str(out));
        }
        if c == '\\' {
            i += 1;
            let esc = *chars
                .get(i)
                .ok_or_else(|| "unterminated double-quoted scalar".to_string())?;
            i += 1;
            match esc {
                '0' => out.push('\0'),
                'a' => out.push('\u{7}'),
                'b' => out.push('\u{8}'),
                't' | '\t' => out.push('\t'),
                'n' => out.push('\n'),
                'v' => out.push('\u{b}'),
                'f' => out.push('\u{c}'),
                'r' => out.push('\r'),
                'e' => out.push('\u{1b}'),
                '"' => out.push('"'),
                '/' => out.push('/'),
                '\\' => out.push('\\'),
                ' ' => out.push(' '),
                '_' => out.push('\u{a0}'),
                'N' => out.push('\u{85}'),
                'L' => out.push('\u{2028}'),
                'P' => out.push('\u{2029}'),
                'x' | 'u' | 'U' => {
                    let n = match esc {
                        'x' => 2,
                        'u' => 4,
                        _ => 8,
                    };
                    let hex: String = chars
                        .get(i..i + n)
                        .ok_or_else(|| "truncated hex escape".to_string())?
                        .iter()
                        .collect();
                    let code = u32::from_str_radix(&hex, 16)
                        .map_err(|_| format!("invalid hex escape \\{esc}{hex}"))?;
                    out.push(
                        char::from_u32(code)
                            .ok_or_else(|| format!("invalid unicode escape \\{esc}{hex}"))?,
                    );
                    i += n;
                }
                other => return Err(format!("unsupported escape \\{other}")),
            }
            continue;
        }
        out.push(c);
        i += 1;
    }
    Err("unterminated double-quoted scalar".to_string())
}

/// Parses one scalar token (already separated from its key). The
/// caller handles flow collections and block scalars before calling.
fn parse_scalar(raw: &str) -> Result<Scalar, String> {
    let token = raw.trim();
    if token.starts_with('\'') {
        return parse_single_quoted(token);
    }
    if token.starts_with('"') {
        return parse_double_quoted(token);
    }
    let token = strip_plain_comment(token);
    if is_null_token(token) {
        return Ok(Scalar::Null);
    }
    let first = token.chars().next().unwrap_or_default();
    if matches!(
        first,
        '|' | '>' | '&' | '*' | '!' | '%' | '@' | '`' | '[' | ']' | '{' | '}' | ','
    ) {
        return Err(format!(
            "unsupported construct starting with {first:?} (outside the YAML subset)"
        ));
    }
    if token.contains(": ") {
        return Err(format!(
            "mapping value inside plain scalar {token:?} is outside the YAML subset"
        ));
    }
    Ok(Scalar::Str(token.to_string()))
}

fn scalar_to_string(scalar: Scalar) -> String {
    match scalar {
        Scalar::Null => String::new(),
        Scalar::Str(s) => s,
    }
}

fn parse_bool(raw: &str) -> Result<bool, String> {
    let token = strip_plain_comment(raw.trim());
    if is_null_token(token) {
        return Ok(false);
    }
    // Exactly the yaml.v3 enumerated bool spellings (no free
    // case-folding): anything else is a type error in Go.
    match token {
        "y" | "Y" | "yes" | "Yes" | "YES" | "true" | "True" | "TRUE" | "on" | "On" | "ON" => {
            Ok(true)
        }
        "n" | "N" | "no" | "No" | "NO" | "false" | "False" | "FALSE" | "off" | "Off" | "OFF" => {
            Ok(false)
        }
        _ => Err(format!("invalid boolean value {token:?}")),
    }
}

/// Parses an inline flow sequence `[a, "b", 'c']` (trailing comma
/// allowed). `token` includes the brackets.
fn parse_flow_list(token: &str) -> Result<Vec<String>, String> {
    let inner = token.trim();
    if !inner.starts_with('[') {
        return Err("expected flow sequence".to_string());
    }
    // Find the matching ] and split on top-level commas.
    let mut items: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut chars = inner[1..].chars().peekable();
    let mut closed = false;
    let mut saw_any = false;
    while let Some(c) = chars.next() {
        match c {
            ']' => {
                closed = true;
                break;
            }
            '[' | '{' => return Err("nested flow collection is outside the YAML subset".into()),
            ',' => {
                items.push(cur.trim().to_string());
                cur = String::new();
                saw_any = true;
            }
            '\'' => {
                // Copy quoted run verbatim (honoring '' escapes).
                cur.push(c);
                saw_any = true;
                loop {
                    match chars.next() {
                        None => return Err("unterminated single-quoted scalar".into()),
                        Some('\'') => {
                            cur.push('\'');
                            if chars.peek() == Some(&'\'') {
                                cur.push(chars.next().unwrap());
                                continue;
                            }
                            break;
                        }
                        Some(other) => cur.push(other),
                    }
                }
            }
            '"' => {
                cur.push(c);
                saw_any = true;
                loop {
                    match chars.next() {
                        None => return Err("unterminated double-quoted scalar".into()),
                        Some('\\') => {
                            cur.push('\\');
                            match chars.next() {
                                Some(esc) => cur.push(esc),
                                None => return Err("unterminated double-quoted scalar".into()),
                            }
                        }
                        Some('"') => {
                            cur.push('"');
                            break;
                        }
                        Some(other) => cur.push(other),
                    }
                }
            }
            _ => {
                cur.push(c);
                if !c.is_whitespace() {
                    saw_any = true;
                }
            }
        }
    }
    if !closed {
        return Err("unclosed flow sequence".to_string());
    }
    let tail = chars.collect::<String>();
    check_quoted_tail(&tail)?;
    let last = cur.trim().to_string();
    if !last.is_empty() || saw_any && items.is_empty() {
        items.push(last);
    } else if saw_any && !items.is_empty() {
        // Trailing comma ([a,]) — the empty tail is not an item.
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if item.is_empty() {
            return Err("empty item in flow sequence".to_string());
        }
        out.push(scalar_to_string(parse_scalar(&item)?));
    }
    Ok(out)
}

fn is_block_item(trimmed: &str) -> bool {
    trimmed == "-" || trimmed.starts_with("- ")
}

fn parse_frontmatter(front: &str) -> Result<Frontmatter, String> {
    let lines: Vec<&str> = front.split('\n').collect();
    let mut meta = Frontmatter::default();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        i += 1;
        if line.contains('\t') {
            return Err("tabs are outside the YAML subset".to_string());
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if line.starts_with(' ') || line.starts_with('-') && !line.contains(':') {
            return Err(format!(
                "indented line {trimmed:?} is outside the YAML subset (nested maps and continuations are unsupported)"
            ));
        }
        // Split key/value on the first ':' followed by space or EOL.
        let colon = line
            .find(':')
            .ok_or_else(|| format!("expected `key: value` line, got {trimmed:?}"))?;
        let (key_raw, rest) = line.split_at(colon);
        let key = key_raw.trim();
        if key.is_empty()
            || !key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(format!("unsupported frontmatter key {key:?}"));
        }
        let after = &rest[1..];
        if !after.is_empty() && !after.starts_with(' ') {
            return Err(format!("expected space after `:` in line {trimmed:?}"));
        }
        let value = after.trim_start();
        match key {
            "tools" => {
                let raw_value = value.trim();
                if raw_value.starts_with('[') {
                    // Flow path: do NOT pre-strip comments — a `#`
                    // inside a quoted flow item is data, and the
                    // flow parser itself validates the tail after
                    // the closing `]`.
                    meta.tools = Some(parse_flow_list(raw_value)?);
                    continue;
                }
                let plain = strip_plain_comment(value);
                if plain.is_empty() || is_null_token(plain) {
                    // Block list (possibly empty comment-only tail).
                    // Items may be indented OR indentless (column-0
                    // `- item`): Go yaml.v3 accepts both.
                    let mut items = Vec::new();
                    while i < lines.len() {
                        let next = lines[i];
                        if next.contains('\t') {
                            return Err("tabs are outside the YAML subset".to_string());
                        }
                        let ntrim = next.trim();
                        if ntrim.is_empty() || ntrim.starts_with('#') {
                            i += 1;
                            continue;
                        }
                        if !is_block_item(ntrim) {
                            if next.starts_with(' ') {
                                return Err(format!(
                                    "indented line {ntrim:?} under `tools` is outside the YAML subset"
                                ));
                            }
                            break;
                        }
                        let item_raw = ntrim[1..].trim_start();
                        items.push(scalar_to_string(parse_scalar(item_raw)?));
                        i += 1;
                    }
                    // A bare `tools:` is YAML null (Go nil = None);
                    // a block with items is present. (`tools: []`
                    // stays Some(empty) via the flow branch.) Indented
                    // non-item lines above already errored.
                    meta.tools = if items.is_empty() { None } else { Some(items) };
                } else {
                    return Err(format!("`tools` must be a list, got scalar {plain:?}"));
                }
            }
            "disabled" => {
                if value.starts_with('[') || value.starts_with('{') {
                    return Err("`disabled` must be a boolean".to_string());
                }
                meta.disabled = parse_bool(value)?;
            }
            "name" | "description" | "base" | "model" | "mode" => {
                let scalar = parse_scalar(value)?;
                let text = scalar_to_string(scalar);
                match key {
                    "name" => meta.name = text,
                    "description" => meta.description = text,
                    "base" => meta.base = text,
                    "model" => meta.model = text,
                    _ => meta.mode = text,
                }
            }
            _ => {
                // Unknown keys are ignored wholesale (Go warns at
                // `agents.go:73`, values never affect the parse):
                // skip the key's indented block lines (nested maps,
                // block lists/scalars — content lines belong to this
                // key in YAML), plus column-0 `- item` lines when the
                // value is empty/null (indentless sequence).
                let plain_empty = {
                    let p = strip_plain_comment(value);
                    p.is_empty() || is_null_token(p)
                };
                while i < lines.len() {
                    let next = lines[i];
                    if next.contains('\t') {
                        return Err("tabs are outside the YAML subset".to_string());
                    }
                    let ntrim = next.trim();
                    if ntrim.is_empty() || ntrim.starts_with('#') {
                        i += 1;
                        continue;
                    }
                    if next.starts_with(' ') {
                        i += 1;
                        continue;
                    }
                    if plain_empty && is_block_item(ntrim) {
                        i += 1;
                        continue;
                    }
                    break;
                }
            }
        }
    }
    Ok(meta)
}

/// Parses one custom agent file (Go `agents.Parse`).
pub fn parse_file(path: &Path, data: &[u8]) -> Result<DiscoveredAgent, String> {
    let content = String::from_utf8_lossy(data).into_owned();
    let (front, body) =
        split_frontmatter(&content).map_err(|e| format!("parsing frontmatter: {e}"))?;
    let meta = parse_frontmatter(&front).map_err(|e| format!("parsing frontmatter: {e}"))?;

    let name = meta.name.trim().to_string();
    let id = if name.is_empty() {
        filename_stem(path)
    } else {
        name.clone()
    };
    if !id_is_valid(&id) {
        return Err(format!("invalid agent id {id:?}"));
    }
    let description = meta.description.trim().to_string();
    if description.is_empty() {
        return Err("missing required description".to_string());
    }
    let body = body.trim().to_string();
    if body.is_empty() {
        return Err("missing required instructions body".to_string());
    }
    let mut mode = meta.mode.trim().to_string();
    if mode.is_empty() {
        mode = "subagent".to_string();
    }
    let display_name = if name.is_empty() { id.clone() } else { name };
    Ok(DiscoveredAgent {
        id,
        name: display_name,
        description,
        body,
        base: meta.base.trim().to_string(),
        model_raw: meta.model.trim().to_string(),
        mode,
        tools: meta.tools,
        disabled: meta.disabled,
        source_path: path.to_path_buf(),
    })
}

/// Best-effort derivable id for error keying: the frontmatter `name`
/// when a light scan finds a valid one, else the filename stem.
fn derive_error_key(path: &Path, data: Option<&[u8]>) -> String {
    if let Some(data) = data {
        let content = String::from_utf8_lossy(data).into_owned();
        if let Ok((front, _)) = split_frontmatter(&content) {
            for line in front.split('\n') {
                let trimmed = line.trim_start();
                if let Some(rest) = trimmed.strip_prefix("name:")
                    && (rest.is_empty() || rest.starts_with(' '))
                    && let Ok(scalar) = parse_scalar(rest.trim_start())
                {
                    let name = scalar_to_string(scalar).trim().to_string();
                    if id_is_valid(&name) {
                        return name;
                    }
                    break;
                }
            }
        }
    }
    filename_stem(path)
}

// --- Directory walk (Go `Discover` via fastwalk Follow) ----------------

fn is_md_name(name: &str) -> bool {
    name.to_ascii_lowercase().ends_with(".md")
}

fn push_file(
    path: PathBuf,
    base: &Path,
    cap_total: usize,
    remaining: &mut usize,
    out: &mut Vec<PathBuf>,
    errors: &mut Vec<DiscoveryError>,
    capped: &mut bool,
) {
    if *capped {
        return;
    }
    if *remaining == 0 {
        *capped = true;
        errors.push(DiscoveryError {
            key: String::new(),
            path: base.to_path_buf(),
            message: format!(
                "walking {:?}: maximum file count {} reached; remaining files skipped",
                base.display().to_string(),
                cap_total
            ),
        });
        return;
    }
    *remaining -= 1;
    out.push(path);
}

/// Recursively collects `.md` files under `base` (symlinks followed,
/// canonical-dir cycle guard per base). A nonexistent base is silent
/// (Go swallows the walk-root `IsNotExist`); other walk/read failures
/// are collected and walking continues.
fn walk_base(
    base: &Path,
    cap_total: usize,
    remaining: &mut usize,
    errors: &mut Vec<DiscoveryError>,
    capped: &mut bool,
) -> Vec<PathBuf> {
    let mut out = Vec::new();
    match std::fs::metadata(base) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return out,
        Err(e) => {
            errors.push(DiscoveryError {
                key: String::new(),
                path: base.to_path_buf(),
                message: format!("walking {:?}: {e}", base.display().to_string()),
            });
            return out;
        }
        Ok(md) => {
            if md.is_file() {
                let name = base
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                if is_md_name(&name) {
                    push_file(
                        base.to_path_buf(),
                        base,
                        cap_total,
                        remaining,
                        &mut out,
                        errors,
                        capped,
                    );
                }
                return out;
            }
            if !md.is_dir() {
                return out;
            }
        }
    }

    let mut visited: HashSet<PathBuf> = HashSet::new();
    let mut stack: Vec<PathBuf> = vec![base.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if *capped {
            break;
        }
        if let Ok(canon) = std::fs::canonicalize(&dir)
            && !visited.insert(canon)
        {
            continue;
        }
        let read = match std::fs::read_dir(&dir) {
            Ok(r) => r,
            Err(e) => {
                errors.push(DiscoveryError {
                    key: String::new(),
                    path: dir.clone(),
                    message: format!("walking {:?}: {e}", dir.display().to_string()),
                });
                continue;
            }
        };
        let mut entries: Vec<(String, PathBuf)> = Vec::new();
        for entry in read {
            match entry {
                Ok(entry) => entries.push((
                    entry.file_name().to_string_lossy().into_owned(),
                    entry.path(),
                )),
                Err(e) => errors.push(DiscoveryError {
                    key: String::new(),
                    path: dir.clone(),
                    message: format!("walking {:?}: {e}", dir.display().to_string()),
                }),
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (name, path) in entries {
            if *capped {
                break;
            }
            let md = match std::fs::metadata(&path) {
                Ok(md) => md,
                Err(e) => {
                    // Broken symlink / vanishing entry: a `.md` target
                    // is a collected per-file error, never fatal.
                    if is_md_name(&name) {
                        errors.push(DiscoveryError {
                            key: filename_stem(&path),
                            path: path.clone(),
                            message: format!("reading {:?}: {e}", path.display().to_string()),
                        });
                    }
                    continue;
                }
            };
            if md.is_dir() {
                stack.push(path);
            } else if md.is_file() && is_md_name(&name) {
                push_file(path, base, cap_total, remaining, &mut out, errors, capped);
            }
        }
    }
    out
}

fn discover_files_inner(
    dirs: &[PathBuf],
    max_files: usize,
    max_bytes: usize,
) -> (Vec<DiscoveredAgent>, Vec<DiscoveryError>) {
    let mut errors: Vec<DiscoveryError> = Vec::new();
    let mut order: Vec<String> = Vec::new();
    let mut by_id: HashMap<String, DiscoveredAgent> = HashMap::new();
    let mut remaining = max_files;
    let mut capped = false;

    for base in dirs {
        let mut paths = walk_base(base, max_files, &mut remaining, &mut errors, &mut capped);
        // Within-directory determinism (Go sorts by source path).
        paths.sort_by(|a, b| a.to_string_lossy().cmp(&b.to_string_lossy()));
        for path in paths {
            if let Ok(md) = std::fs::metadata(&path)
                && md.len() as usize > max_bytes
            {
                errors.push(DiscoveryError {
                    key: filename_stem(&path),
                    path: path.clone(),
                    message: format!(
                        "file size {} exceeds maximum of {} bytes",
                        md.len(),
                        max_bytes
                    ),
                });
                continue;
            }
            let data = match std::fs::read(&path) {
                Ok(d) => d,
                Err(e) => {
                    errors.push(DiscoveryError {
                        key: filename_stem(&path),
                        path: path.clone(),
                        message: format!("reading {:?}: {e}", path.display().to_string()),
                    });
                    continue;
                }
            };
            if data.len() > max_bytes {
                errors.push(DiscoveryError {
                    key: derive_error_key(&path, Some(&data)),
                    path: path.clone(),
                    message: format!(
                        "file size {} exceeds maximum of {} bytes",
                        data.len(),
                        max_bytes
                    ),
                });
                continue;
            }
            match parse_file(&path, &data) {
                Ok(file) => {
                    if !by_id.contains_key(&file.id) {
                        order.push(file.id.clone());
                    }
                    by_id.insert(file.id.clone(), file);
                }
                Err(msg) => errors.push(DiscoveryError {
                    key: derive_error_key(&path, Some(&data)),
                    path: path.clone(),
                    message: format!("parsing {:?}: {msg}", path.display().to_string()),
                }),
            }
        }
        if capped {
            break;
        }
    }

    let files = order
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    (files, errors)
}

/// Raw discovery layer (Go `agents.Discover` parity): recursively
/// walks each directory in order, parses every `.md` file, collects
/// per-file errors, later directories (and within a directory the
/// path-sorted later file) win duplicate ids. No filtering — disabled,
/// reserved, invalid-model, and base handling live in [`discover`].
pub fn discover_files(dirs: &[PathBuf]) -> (Vec<DiscoveredAgent>, Vec<DiscoveryError>) {
    discover_files_inner(dirs, MAX_FILES, MAX_FILE_BYTES)
}

// --- Merge layer (Go `mergeCustomAgents`) --------------------------------

#[derive(Debug, Clone)]
struct BaseInfo {
    allowed_tools: Option<Vec<String>>,
    allowed_mcp: Option<Value>,
    context_paths: Vec<String>,
    base_prompt: String,
}

fn string_list(value: Option<&Value>) -> Option<Vec<String>> {
    match value {
        Some(Value::Array(list)) => Some(
            list.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        _ => None,
    }
}

/// Builtin base info from a snapshot `agents` entry. The wire shape
/// carries no `base_prompt` (`json:"-"`), so the scaffold id is the
/// builtin id itself (Go `SetupAgents` sets it identically).
///
/// `allowed_mcp` needs care: the Go field is
/// `json:"allowed_mcp,omitempty"` (`internal/config/config.go`), and
/// `encoding/json` omits EMPTY maps just like nil ones — so
/// `task`/`plan`, whose Go value is the empty map ("no MCPs",
/// `SetupAgents`), arrive with the key ABSENT, indistinguishable on
/// the wire from `coder`'s nil ("all MCPs"). The Go values are
/// deterministic per builtin, so absent restores per-id: task/plan
/// → `Some({})`, coder → `None`. A present object is used verbatim.
fn builtin_base(id: &str, snapshot_agents: &Value) -> Option<BaseInfo> {
    let obj = snapshot_agents.get(id)?.as_object()?;
    let allowed_mcp = match obj.get("allowed_mcp").filter(|v| v.is_object()) {
        Some(v) => Some(v.clone()),
        None => match id {
            "task" | "plan" => Some(Value::Object(Default::default())),
            _ => None,
        },
    };
    Some(BaseInfo {
        allowed_tools: string_list(obj.get("allowed_tools")),
        allowed_mcp,
        context_paths: string_list(obj.get("context_paths")).unwrap_or_default(),
        base_prompt: id.to_string(),
    })
}

struct Candidate {
    file: DiscoveredAgent,
    mode: AgentMode,
    model: Option<ModelSelection>,
}

/// Full discovery: [`discover_files`] plus the Go `mergeCustomAgents`
/// filters (disabled, reserved ids, invalid model references skipped)
/// and recursive base resolution against the snapshot builtins in
/// `snapshot_agents` (the snapshot `agents` map, when present).
/// Custom-on-custom base chains resolve to the builtin scaffold;
/// cycles and unresolved bases skip the agent.
///
/// Contract: callers MUST pass `Some(snapshot["agents"])` — Go's
/// `SetupAgents` always provides the coder/task/plan builtins, and
/// base resolution is meaningless without them. With `None`, or a
/// map missing a builtin, the outcome carries a loud global
/// [`DiscoveryError`] (key `"<snapshot>"`) naming the missing
/// builtin(s), and candidates depending on a missing builtin are
/// skipped (mirroring Go `resolve` returning false given those
/// inputs); candidates on present builtins still resolve.
pub fn discover(dirs: &[PathBuf], snapshot_agents: Option<&Value>) -> DiscoveryOutcome {
    discover_inner(dirs, snapshot_agents, MAX_FILES, MAX_FILE_BYTES)
}

fn discover_inner(
    dirs: &[PathBuf],
    snapshot_agents: Option<&Value>,
    max_files: usize,
    max_bytes: usize,
) -> DiscoveryOutcome {
    let (files, mut errors) = discover_files_inner(dirs, max_files, max_bytes);

    // Loud contract check: builtins are guaranteed by Go SetupAgents,
    // so a snapshot missing any of them is a caller bug — surface it
    // as a global error instead of silently resolving nothing.
    let missing: Vec<&str> = ["coder", "task", "plan"]
        .into_iter()
        .filter(|id| snapshot_agents.is_none_or(|snapshot| builtin_base(id, snapshot).is_none()))
        .collect();
    if !missing.is_empty() {
        errors.insert(
            0,
            DiscoveryError {
                key: "<snapshot>".to_string(),
                path: PathBuf::new(),
                message: format!(
                    "snapshot agents missing builtin(s): {} — pass Some(snapshot[\"agents\"]); \
                     custom agents depending on a missing builtin are skipped",
                    missing.join(", ")
                ),
            },
        );
    }

    let mut candidates: HashMap<String, Candidate> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for file in files {
        if file.disabled {
            continue;
        }
        if RESERVED_AGENT_IDS.contains(&file.id.as_str()) {
            continue;
        }
        let (mode, mode_ok) = parse_agent_mode(&file.mode);
        if !mode_ok {
            // Go `slog.Warn("Custom agent has unknown mode;
            // treating as subagent", …)` (`config.go`). Discovery
            // passes run only on fingerprint change at dispatch,
            // so this warns once per rediscovery.
            eprintln!(
                "Failed to parse mode {:?} for custom agent {:?}; treating as subagent",
                file.mode, file.id
            );
        }
        let mut model = None;
        if !file.model_raw.is_empty() {
            match parse_model_ref(&file.model_raw) {
                Ok((provider, model_id, effort)) => {
                    model = Some(ModelSelection {
                        provider,
                        model: model_id,
                        effort,
                    });
                }
                Err(_) => continue,
            }
        }
        if !candidates.contains_key(&file.id) {
            order.push(file.id.clone());
        }
        candidates.insert(file.id.clone(), Candidate { file, mode, model });
    }

    let mut resolved: HashMap<String, EffectiveAgent> = HashMap::new();
    let mut visiting: HashSet<String> = HashSet::new();
    let mut agents = Vec::new();
    for id in &order {
        if let Some(agent) = resolve_candidate(
            id,
            &candidates,
            snapshot_agents,
            &mut resolved,
            &mut visiting,
        ) {
            agents.push(agent);
        }
    }
    DiscoveryOutcome { agents, errors }
}

fn resolve_candidate(
    id: &str,
    candidates: &HashMap<String, Candidate>,
    snapshot_agents: Option<&Value>,
    resolved: &mut HashMap<String, EffectiveAgent>,
    visiting: &mut HashSet<String>,
) -> Option<EffectiveAgent> {
    if let Some(agent) = resolved.get(id) {
        return Some(agent.clone());
    }
    let candidate = candidates.get(id)?;
    if !visiting.insert(id.to_string()) {
        return None; // base cycle
    }
    let result = (|| {
        let base_id = if !candidate.file.base.is_empty() {
            candidate.file.base.clone()
        } else if candidate.mode == AgentMode::Subagent {
            "task".to_string()
        } else {
            "coder".to_string()
        };
        let base = base_info(&base_id, candidates, snapshot_agents, resolved, visiting)?;
        Some(EffectiveAgent {
            id: candidate.file.id.clone(),
            name: candidate.file.name.clone(),
            description: candidate.file.description.clone(),
            body: candidate.file.body.clone(),
            base: candidate.file.base.clone(),
            base_prompt: base.base_prompt.clone(),
            mode: candidate.mode,
            model_raw: candidate.file.model_raw.clone(),
            model: candidate.model.clone(),
            tools: candidate.file.tools.clone(),
            allowed_tools: candidate.file.tools.clone().or(base.allowed_tools),
            allowed_mcp: base.allowed_mcp,
            context_paths: base.context_paths,
            source_path: candidate.file.source_path.clone(),
        })
    })();
    visiting.remove(id);
    if let Some(agent) = &result {
        resolved.insert(id.to_string(), agent.clone());
    }
    result
}

fn base_info(
    base_id: &str,
    candidates: &HashMap<String, Candidate>,
    snapshot_agents: Option<&Value>,
    resolved: &mut HashMap<String, EffectiveAgent>,
    visiting: &mut HashSet<String>,
) -> Option<BaseInfo> {
    // Builtins first (Go `resolve` checks the builtins map before
    // candidates). Only coder/task/plan are ever builtin bases.
    if matches!(base_id, "coder" | "task" | "plan") {
        if let Some(snapshot) = snapshot_agents
            && let Some(info) = builtin_base(base_id, snapshot)
        {
            return Some(info);
        }
        return None;
    }
    let agent = resolve_candidate(base_id, candidates, snapshot_agents, resolved, visiting)?;
    Some(BaseInfo {
        allowed_tools: agent.allowed_tools,
        allowed_mcp: agent.allowed_mcp,
        context_paths: agent.context_paths,
        base_prompt: agent.base_prompt,
    })
}

// --- Fingerprint ----------------------------------------------------------

/// Stats every `.md` file under `dirs` (same walk discipline as
/// discovery: recursive, symlinks followed with a cycle guard,
/// case-insensitive `.md`, capped at [`MAX_FILES`]) into a sorted
/// `(path, len, mtime)` fingerprint. Missing/unreadable dirs
/// contribute nothing; a file that appears mid-scan with a stat
/// failure records `(path, 0, epoch)` so the fingerprint still
/// changes when it settles.
pub fn fingerprint(dirs: &[PathBuf]) -> Fingerprint {
    let mut errors: Vec<DiscoveryError> = Vec::new();
    let mut remaining = MAX_FILES;
    let mut capped = false;
    let mut paths: Vec<PathBuf> = Vec::new();
    for base in dirs {
        paths.extend(walk_base(
            base,
            MAX_FILES,
            &mut remaining,
            &mut errors,
            &mut capped,
        ));
        if capped {
            break;
        }
    }
    let mut entries: Vec<(PathBuf, u64, SystemTime)> = paths
        .into_iter()
        .map(|p| match std::fs::metadata(&p) {
            Ok(md) => (p, md.len(), md.modified().unwrap_or(SystemTime::UNIX_EPOCH)),
            Err(_) => (p, 0, SystemTime::UNIX_EPOCH),
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries.dedup_by(|a, b| a.0 == b.0);
    Fingerprint { entries }
}

// --- Default directories (Go agents_paths.go + load.go setDefaults) ----

/// `home.Config()`: `XDG_CONFIG_HOME` when non-empty, else
/// `<home>/.config` (Go `internal/home.Config()`).
fn home_config_dir() -> PathBuf {
    if let Some(xdg) = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|v| !v.is_empty())
    {
        return PathBuf::from(xdg);
    }
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(home).join(".config")
}

/// Go `GlobalAgentsDirs`: `CRUSH_AGENTS_DIR` override, else
/// `<home.Config()>/crush/agents`. The env value is used verbatim
/// (no tilde expansion anywhere in the Go agents-paths pipeline).
pub fn global_agents_dirs() -> Vec<PathBuf> {
    if let Some(v) = std::env::var("CRUSH_AGENTS_DIR")
        .ok()
        .filter(|v| !v.is_empty())
    {
        return vec![PathBuf::from(v)];
    }
    vec![home_config_dir().join("crush").join("agents")]
}

/// `git rev-parse --show-toplevel` for `dir` (Go `worktreeRoot`),
/// absolute, or `None` outside a working tree / on any failure.
/// Not memoized (Go caches per-process); callers that poll should
/// cache the resulting directory list themselves.
pub(crate) fn worktree_root(dir: &Path) -> Option<PathBuf> {
    let out = std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .current_dir(dir)
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let root = text.trim();
    if root.is_empty() {
        return None;
    }
    let path = PathBuf::from(root);
    if path.is_absolute() {
        Some(path)
    } else {
        Some(std::path::absolute(&path).unwrap_or(path))
    }
}

fn within_root(root: &Path, path: &Path) -> bool {
    path == root || path.starts_with(root)
}

/// Go `ProjectAgentsDirs`: `.crush/agents` at every level from `cwd`
/// up to the git working-tree root inclusive (or just `cwd` when no
/// root), returned root-first so a later-wins merge gives the most
/// local definition precedence.
pub fn project_agents_dirs(cwd: &Path) -> Vec<PathBuf> {
    let abs = std::path::absolute(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let root = worktree_root(&abs).unwrap_or_else(|| abs.clone());
    let root = if within_root(&root, &abs) {
        root
    } else {
        abs.clone()
    };
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut dir = abs;
    loop {
        let path = dir.join(".crush").join("agents");
        if seen.insert(path.clone()) {
            dirs.push(path);
        }
        if dir == root {
            break;
        }
        match dir.parent() {
            Some(parent) if parent != dir => dir = parent.to_path_buf(),
            _ => break,
        }
    }
    dirs.reverse();
    dirs
}

/// The configured agent directories for a workspace, mirroring Go
/// `setDefaults` append order (`internal/config/load.go`): the
/// snapshot's `options.agents_paths` first (verbatim — Go never
/// expands `~` or anchors relative entries here), then the global
/// defaults appended only when not already present, then the
/// project directories appended unconditionally. Note a snapshot
/// produced by the Go loader already contains all three segments;
/// callers preferring it verbatim should not re-append (see the
/// task-1 report).
pub fn default_agents_dirs(
    workspace_path: &Path,
    snapshot_options: Option<&Value>,
) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = snapshot_options
        .and_then(|options| options.get("agents_paths"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(Value::as_str)
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();
    for global in global_agents_dirs() {
        if !dirs.contains(&global) {
            dirs.push(global);
        }
    }
    dirs.extend(project_agents_dirs(workspace_path));
    dirs
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-agents-{}-{tag}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn write(dir: &Path, rel: &str, content: &str) -> PathBuf {
        let path = dir.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent");
        }
        std::fs::write(&path, content).expect("write fixture");
        path
    }

    const VALID_ALL: &str = "\
---
name: reviewer
description: Reviews code carefully
base: coder
model: openai/gpt-x#high
mode: subagent
tools:
  - read
  - grep
disabled: false
---
You are a reviewer. Be thorough.
";

    fn effective_by_id<'a>(outcome: &'a DiscoveryOutcome, id: &str) -> &'a EffectiveAgent {
        outcome
            .agents
            .iter()
            .find(|a| a.id == id)
            .unwrap_or_else(|| panic!("{id} missing in {outcome:?}"))
    }

    fn parse(path: &Path, content: &str) -> Result<DiscoveredAgent, String> {
        parse_file(path, content.as_bytes())
    }

    // --- Parse ---------------------------------------------------------

    #[test]
    fn parse_valid_all_fields() {
        let got = parse(Path::new("/x/reviewer.md"), VALID_ALL).expect("valid file parses");
        assert_eq!(got.id, "reviewer");
        assert_eq!(got.name, "reviewer");
        assert_eq!(got.description, "Reviews code carefully");
        assert_eq!(got.body, "You are a reviewer. Be thorough.");
        assert_eq!(got.base, "coder");
        assert_eq!(got.model_raw, "openai/gpt-x#high");
        assert_eq!(got.mode, "subagent");
        assert_eq!(
            got.tools,
            Some(vec!["read".to_string(), "grep".to_string()])
        );
        assert!(!got.disabled);
        assert_eq!(got.source_path, Path::new("/x/reviewer.md"));
    }

    #[test]
    fn parse_filename_stem_id_and_default_mode() {
        let got = parse(
            Path::new("/x/my-agent.md"),
            "---\ndescription: Does things\n---\nBody text.\n",
        )
        .expect("stem id parses");
        assert_eq!(got.id, "my-agent");
        assert_eq!(got.name, "my-agent");
        assert_eq!(got.mode, "subagent");
        assert_eq!(got.tools, None);
        assert_eq!(got.base, "");
        assert_eq!(got.model_raw, "");
    }

    #[test]
    fn parse_bom_and_crlf_and_cr() {
        let crlf = "\u{feff}---\r\nname: bom\r\ndescription: D\r\n---\r\nBody\r\n";
        let got = parse(Path::new("/x/bom.md"), crlf).expect("BOM+CRLF parses");
        assert_eq!(got.id, "bom");
        assert_eq!(got.body, "Body");
        let cr = "---\rname: cr\rdescription: D\r---\rBody only CR\r";
        let got = parse(Path::new("/x/cr.md"), cr).expect("CR parses");
        assert_eq!(got.id, "cr");
        assert_eq!(got.body, "Body only CR");
    }

    #[test]
    fn parse_closing_fence_variants() {
        // Leading blank lines before the opening fence.
        let got = parse(Path::new("/x/a.md"), "\n\n---\ndescription: D\n---\nBody\n")
            .expect("leading blanks ok");
        assert_eq!(got.body, "Body");
        // Closing fence with surrounding whitespace, no trailing newline.
        let got = parse(
            Path::new("/x/b.md"),
            "---\ndescription: D\n  ---  \nBody no newline",
        )
        .expect("trimmed closing fence ok");
        assert_eq!(got.body, "Body no newline");
    }

    #[test]
    fn parse_missing_description_and_body_errors() {
        let err = parse(Path::new("/x/a.md"), "---\nname: a\n---\nBody\n").unwrap_err();
        assert!(err.contains("missing required description"), "{err}");
        let err = parse(
            Path::new("/x/a.md"),
            "---\nname: a\ndescription: D\n---\n  \n",
        )
        .unwrap_err();
        assert!(err.contains("missing required instructions body"), "{err}");
        let err = parse(Path::new("/x/a.md"), "no frontmatter here\n").unwrap_err();
        assert!(err.contains("no YAML frontmatter found"), "{err}");
        let err = parse(Path::new("/x/a.md"), "---\ndescription: D\nnever closed\n").unwrap_err();
        assert!(err.contains("unclosed frontmatter"), "{err}");
    }

    #[test]
    fn parse_bad_id_error() {
        let err = parse(
            Path::new("/x/a.md"),
            "---\nname: bad id!\ndescription: D\n---\nBody\n",
        )
        .unwrap_err();
        assert!(err.contains("invalid agent id"), "{err}");
    }

    #[test]
    fn parse_unknown_key_ignored_and_quoted_scalars() {
        let got = parse(
            Path::new("/x/a.md"),
            "---\nname: 'quoted-x'\ndescription: \"say \\\"hi\\\"\\tnow\"\nunknown_thing: whatever\n---\nBody\n",
        )
        .expect("unknown key ignored");
        assert_eq!(got.id, "quoted-x");
        assert_eq!(got.description, "say \"hi\"\tnow");
        // Single-quoted '' escape yields a literal apostrophe.
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: 'it''s fine'\n---\nBody\n",
        )
        .expect("single-quote escape");
        assert_eq!(got.description, "it's fine");
    }

    #[test]
    fn parse_tools_inline_flow_and_empty() {
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools: [read, \"write\", 'edit']\n---\nBody\n",
        )
        .expect("inline flow");
        assert_eq!(
            got.tools,
            Some(vec!["read".into(), "write".into(), "edit".into()])
        );
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools: []\n---\nBody\n",
        )
        .expect("empty flow");
        assert_eq!(got.tools, Some(Vec::new()));
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools:\n  - read\n---\nBody\n",
        )
        .expect("block list");
        assert_eq!(got.tools, Some(vec!["read".to_string()]));
    }

    #[test]
    fn parse_out_of_subset_constructs_error() {
        for (label, content) in [
            ("block scalar", "---\ndescription: |\n  multi\n---\nBody\n"),
            ("anchor", "---\nname: &a x\ndescription: D\n---\nBody\n"),
            ("alias", "---\nname: *a\ndescription: D\n---\nBody\n"),
            ("flow map", "---\ndescription: {a: b}\n---\nBody\n"),
            (
                "tab indent",
                "---\ndescription: D\ntools:\n\t- read\n---\nBody\n",
            ),
            (
                "scalar tools",
                "---\ndescription: D\ntools: read\n---\nBody\n",
            ),
            ("list name", "---\nname: [a]\ndescription: D\n---\nBody\n"),
        ] {
            let err = match parse(Path::new("/x/a.md"), content) {
                Ok(v) => panic!("{label} should error, got {v:?}"),
                Err(e) => e,
            };
            assert!(!err.is_empty(), "{label}");
        }
    }

    #[test]
    fn parse_disabled_true() {
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ndisabled: true\n---\nBody\n",
        )
        .expect("disabled parses");
        assert!(got.disabled);
    }

    #[test]
    fn parse_bool_yaml_variants_and_rejects_others() {
        for (spelling, want) in [
            ("y", true),
            ("Y", true),
            ("yes", true),
            ("Yes", true),
            ("YES", true),
            ("true", true),
            ("True", true),
            ("TRUE", true),
            ("on", true),
            ("On", true),
            ("ON", true),
            ("n", false),
            ("N", false),
            ("no", false),
            ("No", false),
            ("NO", false),
            ("false", false),
            ("False", false),
            ("FALSE", false),
            ("off", false),
            ("Off", false),
            ("OFF", false),
        ] {
            let content = format!("---\ndescription: D\ndisabled: {spelling}\n---\nBody\n");
            let got = parse(Path::new("/x/a.md"), &content)
                .unwrap_or_else(|e| panic!("{spelling} should parse: {e}"));
            assert_eq!(got.disabled, want, "{spelling}");
        }
        for spelling in ["tru", "yess", "1", "enabled", "tRue"] {
            let content = format!("---\ndescription: D\ndisabled: {spelling}\n---\nBody\n");
            let err = parse(Path::new("/x/a.md"), &content)
                .err()
                .unwrap_or_else(|| panic!("{spelling} should error"));
            assert!(err.contains("invalid boolean"), "{spelling}: {err}");
        }
    }

    #[test]
    fn parse_comment_only_values_are_null() {
        // I2: `key: # comment` is YAML null, per-field.
        // description -> missing-required error.
        let err = parse(
            Path::new("/x/a.md"),
            "---\ndescription: # just a note\n---\nBody\n",
        )
        .err()
        .unwrap_or_else(|| panic!("comment-only description should error"));
        assert!(err.contains("missing required description"), "{err}");
        // name -> null -> filename-stem id fallback.
        let got = parse(
            Path::new("/x/stem-id.md"),
            "---\nname: # c\ndescription: D\n---\nBody\n",
        )
        .expect("comment-only name falls back to stem");
        assert_eq!(got.id, "stem-id");
        // base/model -> empty strings (no unresolved-base, no
        // invalid-model filtering downstream).
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\nbase: # c\nmodel: # c\n---\nBody\n",
        )
        .expect("comment-only base/model parse empty");
        assert_eq!(got.base, "");
        assert_eq!(got.model_raw, "");
        // tools -> block list may still follow.
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools: # c\n  - read\n---\nBody\n",
        )
        .expect("comment-only tools then block items");
        assert_eq!(got.tools, Some(vec!["read".to_string()]));
    }

    #[test]
    fn parse_flow_list_quoted_hash_not_truncated() {
        // I2 minor: a `#` inside a quoted flow item is data; the
        // tools flow path must not pre-strip comments.
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools: [\"a # b\", 'c # d']\n---\nBody\n",
        )
        .expect("quoted # in flow items");
        assert_eq!(got.tools, Some(vec!["a # b".into(), "c # d".into()]));
        // Trailing comment after the closing bracket still works.
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools: [read] # tail\n---\nBody\n",
        )
        .expect("flow list with trailing comment");
        assert_eq!(got.tools, Some(vec!["read".into()]));
    }

    #[test]
    fn parse_indentless_tools_block_list() {
        // I1: Go yaml.v3 accepts column-0 block sequences.
        let got = parse(
            Path::new("/x/a.md"),
            "---\ndescription: D\ntools:\n- read\n- write\nname: after\n---\nBody\n",
        )
        .expect("indentless block list");
        assert_eq!(got.tools, Some(vec!["read".into(), "write".into()]));
        // The key after the indentless items is still parsed.
        assert_eq!(got.id, "after");
    }

    #[test]
    fn parse_unknown_key_nested_block_skipped() {
        // I4: unknown keys are ignored wholesale (Go warns only) —
        // nested maps, indentless/indented lists, and block-scalar
        // content under them must not error the file.
        let got = parse(
            Path::new("/x/keeper.md"),
            "---\ndescription: D\nmeta:\n  author: x\n  tags:\n    - a\n    - b\nnotes: |\n  hello\n  world\nother:\n- one\n- two\nname: keeper\n---\nBody\n",
        )
        .expect("unknown nested blocks skipped");
        assert_eq!(got.id, "keeper");
        assert_eq!(got.description, "D");
    }

    // --- Discover (raw walk layer) --------------------------------------

    #[test]
    fn discover_recursive_uppercase_md_and_non_md_ignored() {
        let dir = temp_dir("basic");
        write(&dir, "a/one.md", "---\ndescription: One\n---\nBody one\n");
        write(
            &dir,
            "b/deep/TWO.MD",
            "---\ndescription: Two\n---\nBody two\n",
        );
        write(&dir, "notes.txt", "---\ndescription: Nope\n---\nBody\n");
        let (files, errors) = discover_files(std::slice::from_ref(&dir));
        assert!(errors.is_empty(), "{errors:?}");
        let mut ids: Vec<&str> = files.iter().map(|f| f.id.as_str()).collect();
        ids.sort_unstable();
        // Stem case is preserved (Go filenameStem), so TWO.MD -> "TWO".
        assert_eq!(ids, ["TWO", "one"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_later_dir_wins_and_within_dir_deterministic() {
        let d1 = temp_dir("first");
        let d2 = temp_dir("second");
        write(
            &d1,
            "same.md",
            "---\ndescription: From first dir\n---\nBody\n",
        );
        write(
            &d2,
            "same.md",
            "---\ndescription: From second dir\n---\nBody\n",
        );
        let (files, errors) = discover_files(&[d1.clone(), d2.clone()]);
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].description, "From second dir");

        // Within one dir, Go sorts by source path and the later wins:
        // zzz.md sorts after aaa.md, so zzz's definition wins.
        let d3 = temp_dir("within");
        write(
            &d3,
            "aaa.md",
            "---\nname: dup\ndescription: AAA\n---\nBody\n",
        );
        write(
            &d3,
            "zzz.md",
            "---\nname: dup\ndescription: ZZZ\n---\nBody\n",
        );
        let (files, _) = discover_files(std::slice::from_ref(&d3));
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].description, "ZZZ");
        let _ = std::fs::remove_dir_all(&d1);
        let _ = std::fs::remove_dir_all(&d2);
        let _ = std::fs::remove_dir_all(&d3);
    }

    #[test]
    fn discover_per_file_error_continues_and_keyed_by_stem() {
        let dir = temp_dir("errors");
        write(&dir, "good.md", "---\ndescription: Good\n---\nBody\n");
        write(
            &dir,
            "broken.md",
            "---\nname: broken\n---\nBody without description\n",
        );
        write(&dir, "plain.md", "---\n---\nBody\n");
        let (files, errors) = discover_files(std::slice::from_ref(&dir));
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].id, "good");
        assert_eq!(errors.len(), 2, "{errors:?}");
        // `broken` carries a parseable frontmatter name, so it keys by
        // that name; `plain` has no name and keys by filename stem.
        assert!(errors.iter().any(|e| e.key == "broken"), "{errors:?}");
        assert!(errors.iter().any(|e| e.key == "plain"), "{errors:?}");
        assert!(errors.iter().all(|e| !e.message.is_empty()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn discover_symlink_follow_and_cycle_no_hang() {
        let dir = temp_dir("links");
        write(
            &dir,
            "real/target.md",
            "---\ndescription: Target\n---\nBody\n",
        );
        std::os::unix::fs::symlink(dir.join("real"), dir.join("linkdir")).expect("symlink dir");
        std::os::unix::fs::symlink(&dir, dir.join("real/loop")).expect("symlink cycle");
        std::os::unix::fs::symlink(dir.join("real/target.md"), dir.join("alias.md"))
            .expect("symlink file");
        let builtins = snapshot_builtins();
        let outcome = discover_inner(
            std::slice::from_ref(&dir),
            Some(&builtins),
            MAX_FILES,
            MAX_FILE_BYTES,
        );
        assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
        // target.md (real + via linkdir deduped by id) and alias (stem id).
        let mut ids: Vec<&str> = outcome.agents.iter().map(|a| a.id.as_str()).collect();
        ids.sort_unstable();
        assert!(ids.contains(&"target"), "{ids:?}");
        assert!(ids.contains(&"alias"), "{ids:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn discover_broken_symlink_md_is_collected_error() {
        let dir = temp_dir("brokenlink");
        write(&dir, "good.md", "---\ndescription: Good\n---\nBody\n");
        std::os::unix::fs::symlink(dir.join("nope.md"), dir.join("dangling.md"))
            .expect("dangling symlink");
        let (files, errors) = discover_files(std::slice::from_ref(&dir));
        assert_eq!(files.len(), 1);
        assert!(errors.iter().any(|e| e.key == "dangling"), "{errors:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_missing_dir_is_silent() {
        let missing = temp_dir("parent").join("does-not-exist");
        let (files, errors) = discover_files(&[missing]);
        assert!(files.is_empty());
        assert!(errors.is_empty(), "{errors:?}");
    }

    #[test]
    fn discover_caps_skip_oversize_and_excess_files() {
        assert_eq!(MAX_FILES, 512);
        assert_eq!(MAX_FILE_BYTES, 256 * 1024);
        let dir = temp_dir("caps");
        write(&dir, "a.md", "---\ndescription: A\n---\nBody\n");
        write(&dir, "b.md", "---\ndescription: B\n---\nBody\n");
        write(&dir, "c.md", "---\ndescription: C\n---\nBody\n");
        let builtins = snapshot_builtins();
        let outcome = discover_inner(
            std::slice::from_ref(&dir),
            Some(&builtins),
            2,
            MAX_FILE_BYTES,
        );
        assert_eq!(outcome.agents.len(), 2, "{outcome:?}");
        assert!(
            outcome.errors.iter().any(|e| e.message.contains("maximum")),
            "{:?}",
            outcome.errors
        );

        let big = format!("---\ndescription: D\n---\n{}\n", "x".repeat(64));
        write(&dir, "big.md", &big);
        let outcome = discover_inner(std::slice::from_ref(&dir), Some(&builtins), MAX_FILES, 10);
        assert!(outcome.agents.is_empty(), "{outcome:?}");
        assert!(
            outcome
                .errors
                .iter()
                .any(|e| e.key == "big" && e.message.contains("exceeds")),
            "{:?}",
            outcome.errors
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- Merge layer (discover with snapshot builtins) -------------------

    fn snapshot_builtins() -> Value {
        json!({
            "coder": {
                "allowed_tools": ["read", "write", "shell"],
                "context_paths": ["/ctx/coder.md"]
            },
            "task": {
                "allowed_tools": ["read", "grep"],
                "allowed_mcp": {"mock": []},
                "context_paths": ["/ctx/task.md"]
            },
            "plan": {"allowed_tools": ["read"]}
        })
    }

    #[test]
    fn discover_filters_disabled_reserved_and_invalid_model() {
        let dir = temp_dir("filters");
        write(
            &dir,
            "off.md",
            "---\ndescription: D\ndisabled: true\n---\nBody\n",
        );
        write(&dir, "coder.md", "---\ndescription: D\n---\nBody\n");
        write(&dir, "read.md", "---\ndescription: D\n---\nBody\n");
        write(
            &dir,
            "badmodel.md",
            "---\ndescription: D\nmodel: noslash\n---\nBody\n",
        );
        write(&dir, "good.md", "---\ndescription: D\n---\nBody\n");
        let builtins = snapshot_builtins();
        let outcome = discover(std::slice::from_ref(&dir), Some(&builtins));
        let ids: Vec<&str> = outcome.agents.iter().map(|a| a.id.as_str()).collect();
        assert_eq!(ids, ["good"], "{outcome:?}");
        // Raw layer still returns the filtered files (parse != merge).
        let (files, _) = discover_files(std::slice::from_ref(&dir));
        assert_eq!(files.len(), 5, "{files:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_base_inheritance_and_override() {
        let dir = temp_dir("bases");
        // Default subagent mode -> task base: tools/mcp/context inherited.
        write(&dir, "inh.md", "---\ndescription: D\n---\nBody\n");
        // File tools override, mcp/context still inherited.
        write(
            &dir,
            "ovr.md",
            "---\ndescription: D\ntools: [shell]\n---\nBody\n",
        );
        // Primary mode -> coder base.
        write(
            &dir,
            "prim.md",
            "---\ndescription: D\nmode: primary\n---\nBody\n",
        );
        let builtins = snapshot_builtins();
        let outcome = discover(std::slice::from_ref(&dir), Some(&builtins));
        let by_id = |id: &str| {
            outcome
                .agents
                .iter()
                .find(|a| a.id == id)
                .unwrap_or_else(|| panic!("{id} missing in {outcome:?}"))
        };
        let inh = by_id("inh");
        assert_eq!(inh.allowed_tools, Some(vec!["read".into(), "grep".into()]));
        assert_eq!(inh.allowed_mcp, Some(json!({"mock": []})));
        assert_eq!(inh.context_paths, ["/ctx/task.md"]);
        assert_eq!(inh.base_prompt, "task");
        assert_eq!(inh.mode, AgentMode::Subagent);
        let ovr = by_id("ovr");
        assert_eq!(ovr.allowed_tools, Some(vec!["shell".into()]));
        assert_eq!(ovr.allowed_mcp, Some(json!({"mock": []})));
        assert_eq!(ovr.context_paths, ["/ctx/task.md"]);
        let prim = by_id("prim");
        assert_eq!(prim.mode, AgentMode::Agent);
        assert_eq!(prim.base_prompt, "coder");
        assert_eq!(
            prim.allowed_tools,
            Some(vec!["read".into(), "write".into(), "shell".into()])
        );
        assert_eq!(prim.allowed_mcp, None);
        assert_eq!(prim.body, "Body");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_base_chain_cycle_and_unresolved_skip() {
        let dir = temp_dir("chains");
        write(
            &dir,
            "one.md",
            "---\ndescription: D\nbase: two\n---\nBody one\n",
        );
        write(
            &dir,
            "two.md",
            "---\ndescription: D\nbase: task\ntools: [read]\n---\nBody two\n",
        );
        write(
            &dir,
            "cy1.md",
            "---\ndescription: D\nbase: cy2\n---\nBody\n",
        );
        write(
            &dir,
            "cy2.md",
            "---\ndescription: D\nbase: cy1\n---\nBody\n",
        );
        write(
            &dir,
            "lost.md",
            "---\ndescription: D\nbase: nosuch\n---\nBody\n",
        );
        write(
            &dir,
            "self.md",
            "---\ndescription: D\nbase: self\n---\nBody\n",
        );
        let builtins = snapshot_builtins();
        let outcome = discover(std::slice::from_ref(&dir), Some(&builtins));
        let mut ids: Vec<&str> = outcome.agents.iter().map(|a| a.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["one", "two"], "{outcome:?}");
        let one = outcome.agents.iter().find(|a| a.id == "one").expect("one");
        // Scaffold prompt resolves through the custom chain to task.
        assert_eq!(one.base_prompt, "task");
        // Tools inherited through the chain from two's override.
        assert_eq!(one.allowed_tools, Some(vec!["read".into()]));
        assert_eq!(one.context_paths, ["/ctx/task.md"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_model_selection_parsed() {
        let dir = temp_dir("models");
        write(
            &dir,
            "m.md",
            "---\ndescription: D\nmodel: openai/gpt-x#high\n---\nBody\n",
        );
        let builtins = snapshot_builtins();
        let outcome = discover(std::slice::from_ref(&dir), Some(&builtins));
        assert_eq!(outcome.agents.len(), 1);
        assert_eq!(
            outcome.agents[0].model,
            Some(ModelSelection {
                provider: "openai".into(),
                model: "gpt-x".into(),
                effort: "high".into(),
            })
        );
        assert_eq!(outcome.agents[0].model_raw, "openai/gpt-x#high");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_without_snapshot_skips_customs() {
        // No builtin bases to inherit from: mode-default bases are
        // unresolved, so every candidate is skipped (Go `resolve`
        // returning false). Raw parse errors still surface. And the
        // missing builtins are LOUD (I3): one global error naming
        // them, not a silent empty outcome.
        let dir = temp_dir("nobase");
        write(&dir, "m.md", "---\ndescription: D\n---\nBody\n");
        let outcome = discover(std::slice::from_ref(&dir), None);
        assert!(outcome.agents.is_empty(), "{outcome:?}");
        assert_eq!(outcome.errors.len(), 1, "{outcome:?}");
        let err = &outcome.errors[0];
        assert_eq!(err.key, "<snapshot>");
        for id in ["coder", "task", "plan"] {
            assert!(err.message.contains(id), "{err:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_missing_one_builtin_loud_error_others_resolve() {
        // I3 partial: snapshot present but `plan` absent. The error
        // names only the missing builtin; a default subagent-mode
        // custom (base task, present) still resolves.
        let dir = temp_dir("partialfix");
        write(&dir, "m.md", "---\ndescription: D\n---\nBody\n");
        let snapshot = json!({
            "coder": {"allowed_tools": ["read"]},
            "task": {"allowed_tools": ["read"]}
        });
        let outcome = discover(std::slice::from_ref(&dir), Some(&snapshot));
        assert_eq!(outcome.agents.len(), 1, "{outcome:?}");
        assert_eq!(outcome.errors.len(), 1, "{outcome:?}");
        let err = &outcome.errors[0];
        assert_eq!(err.key, "<snapshot>");
        assert!(err.message.contains("plan"), "{err:?}");
        assert!(!err.message.contains("task"), "{err:?}");
        assert!(!err.message.contains("coder"), "{err:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_task_plan_absent_allowed_mcp_is_empty_object() {
        // C1 real-wire shape: Go `allowed_mcp,omitempty` omits BOTH
        // nil (coder: all MCPs) and empty map (task/plan: no MCPs),
        // so all three arrive with the key absent. task/plan must
        // restore to Some({}) (no MCPs), coder to None (unrestricted).
        let dir = temp_dir("mcpwire");
        write(&dir, "def.md", "---\ndescription: D\n---\nBody\n");
        write(
            &dir,
            "via-plan.md",
            "---\ndescription: D\nbase: plan\n---\nBody\n",
        );
        write(
            &dir,
            "prim.md",
            "---\ndescription: D\nmode: primary\n---\nBody\n",
        );
        let snapshot = json!({
            "coder": {"allowed_tools": ["read", "write"]},
            "task": {"allowed_tools": ["read"]},
            "plan": {"allowed_tools": ["read"]}
        });
        let outcome = discover(std::slice::from_ref(&dir), Some(&snapshot));
        assert!(outcome.errors.is_empty(), "{outcome:?}");
        assert_eq!(
            effective_by_id(&outcome, "def").allowed_mcp,
            Some(json!({})),
            "task base"
        );
        assert_eq!(
            effective_by_id(&outcome, "via-plan").allowed_mcp,
            Some(json!({})),
            "plan base"
        );
        assert_eq!(
            effective_by_id(&outcome, "prim").allowed_mcp,
            None,
            "coder base"
        );

        // Present values pass through verbatim (coder with a real
        // allowlist is NOT forced to None).
        let snapshot2 = json!({
            "coder": {"allowed_tools": ["read"], "allowed_mcp": {"mock": ["echo"]}},
            "task": {"allowed_tools": ["read"], "allowed_mcp": {"mock": []}},
            "plan": {"allowed_tools": ["read"]}
        });
        let outcome2 = discover(std::slice::from_ref(&dir), Some(&snapshot2));
        assert_eq!(
            effective_by_id(&outcome2, "prim").allowed_mcp,
            Some(json!({"mock": ["echo"]}))
        );
        assert_eq!(
            effective_by_id(&outcome2, "def").allowed_mcp,
            Some(json!({"mock": []}))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_agent_mode_mapping() {
        assert_eq!(parse_agent_mode(""), (AgentMode::Subagent, true));
        assert_eq!(parse_agent_mode("subagent"), (AgentMode::Subagent, true));
        assert_eq!(parse_agent_mode(" SubAgent "), (AgentMode::Subagent, true));
        assert_eq!(parse_agent_mode("primary"), (AgentMode::Agent, true));
        assert_eq!(parse_agent_mode("agent"), (AgentMode::Agent, true));
        assert_eq!(parse_agent_mode("all"), (AgentMode::All, true));
        assert_eq!(parse_agent_mode("bogus"), (AgentMode::Subagent, false));
        assert_eq!(AgentMode::Agent.as_str(), "agent");
        assert_eq!(AgentMode::Subagent.as_str(), "subagent");
        assert_eq!(AgentMode::All.as_str(), "all");
    }

    // --- Fingerprint -----------------------------------------------------

    #[test]
    fn fingerprint_stable_and_detects_change() {
        let dir = temp_dir("fp");
        write(&dir, "a.md", "---\ndescription: D\n---\nBody\n");
        let fp1 = fingerprint(std::slice::from_ref(&dir));
        let fp2 = fingerprint(std::slice::from_ref(&dir));
        assert_eq!(fp1, fp2);
        assert_eq!(fp1.len(), 1);
        write(&dir, "a.md", "---\ndescription: Longer now\n---\nBody\n");
        let fp3 = fingerprint(std::slice::from_ref(&dir));
        assert_ne!(fp1, fp3);
        write(&dir, "b.md", "---\ndescription: D\n---\nBody\n");
        let fp4 = fingerprint(std::slice::from_ref(&dir));
        assert_eq!(fp4.len(), 2);
        assert_ne!(fp3, fp4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- Defaults --------------------------------------------------------

    fn git_init(dir: &Path) -> bool {
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[test]
    fn defaults_env_override_and_home_config_rule() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let saved: Vec<(&str, Option<String>)> = ["CRUSH_AGENTS_DIR", "XDG_CONFIG_HOME", "HOME"]
            .iter()
            .map(|k| (*k, std::env::var(k).ok()))
            .collect();
        let restore = |saved: &[(&str, Option<String>)]| {
            for (k, v) in saved {
                match v {
                    Some(val) => unsafe { std::env::set_var(k, val) },
                    None => unsafe { std::env::remove_var(k) },
                }
            }
        };

        let override_dir = temp_dir("env-override");
        unsafe { std::env::set_var("CRUSH_AGENTS_DIR", &override_dir) };
        assert_eq!(global_agents_dirs(), vec![override_dir.clone()]);
        unsafe { std::env::set_var("CRUSH_AGENTS_DIR", "") };
        let xdg = temp_dir("xdg");
        unsafe { std::env::set_var("XDG_CONFIG_HOME", &xdg) };
        assert_eq!(global_agents_dirs(), vec![xdg.join("crush").join("agents")]);
        unsafe { std::env::remove_var("XDG_CONFIG_HOME") };
        let home = std::env::var("HOME").unwrap_or_default();
        let expected_config = if home.is_empty() {
            PathBuf::from(".config")
        } else {
            PathBuf::from(&home).join(".config")
        };
        assert_eq!(
            global_agents_dirs(),
            vec![expected_config.join("crush").join("agents")]
        );
        restore(&saved);
        let _ = std::fs::remove_dir_all(&override_dir);
        let _ = std::fs::remove_dir_all(&xdg);
    }

    #[test]
    fn defaults_project_walk_root_first() {
        let base = temp_dir("projwalk");
        let repo = base.join("repo");
        let cwd = repo.join("a").join("b").join("c");
        std::fs::create_dir_all(&cwd).expect("mkdir cwd");
        if git_init(&repo) {
            let dirs = project_agents_dirs(&cwd);
            let expected: Vec<PathBuf> = [
                repo.clone(),
                repo.join("a"),
                repo.join("a").join("b"),
                cwd.clone(),
            ]
            .iter()
            .map(|d| d.join(".crush").join("agents"))
            .collect();
            // git may resolve the root through symlinks; compare tail
            // shape when the canonical root differs textually.
            if dirs == expected {
                // exact pin
            } else {
                assert_eq!(dirs.len(), 4, "{dirs:?}");
                assert!(dirs.last().unwrap().ends_with(".crush/agents"));
            }
        } else {
            // No git: the walk stops at cwd itself.
            assert_eq!(
                project_agents_dirs(&cwd),
                vec![cwd.join(".crush").join("agents")]
            );
        }
        let plain = temp_dir("plain");
        let sub = plain.join("x").join("y");
        std::fs::create_dir_all(&sub).expect("mkdir sub");
        if !git_init(&plain) {
            assert_eq!(
                project_agents_dirs(&sub),
                vec![sub.join(".crush").join("agents")]
            );
        }
        let _ = std::fs::remove_dir_all(&base);
        let _ = std::fs::remove_dir_all(&plain);
    }

    #[test]
    fn defaults_order_configured_then_global_then_project() {
        let _guard = ENV_LOCK.lock().expect("env lock");
        let saved_global = std::env::var("CRUSH_AGENTS_DIR").ok();
        let global = temp_dir("def-global");
        unsafe { std::env::set_var("CRUSH_AGENTS_DIR", &global) };
        let workspace = temp_dir("def-ws");
        let user = temp_dir("def-user");
        let options = json!({"agents_paths": [user.to_string_lossy()]});
        let dirs = default_agents_dirs(&workspace, Some(&options));
        let mut expected = vec![user.clone(), global.clone()];
        expected.extend(project_agents_dirs(&workspace));
        assert_eq!(dirs, expected);

        // Global already configured: not appended twice.
        let options2 = json!({"agents_paths": [user.to_string_lossy(), global.to_string_lossy()]});
        let dirs2 = default_agents_dirs(&workspace, Some(&options2));
        let mut expected2 = vec![user.clone(), global.clone()];
        expected2.extend(project_agents_dirs(&workspace));
        assert_eq!(dirs2, expected2);

        // No snapshot options: global then project.
        let dirs3 = default_agents_dirs(&workspace, None);
        let mut expected3 = vec![global.clone()];
        expected3.extend(project_agents_dirs(&workspace));
        assert_eq!(dirs3, expected3);

        match saved_global {
            Some(v) => unsafe { std::env::set_var("CRUSH_AGENTS_DIR", v) },
            None => unsafe { std::env::remove_var("CRUSH_AGENTS_DIR") },
        }
        let _ = std::fs::remove_dir_all(&global);
        let _ = std::fs::remove_dir_all(&workspace);
        let _ = std::fs::remove_dir_all(&user);
    }
}
