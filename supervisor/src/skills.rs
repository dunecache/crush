//! Agent Skills discovery, catalog, and content reads.
//!
//! Port of Go `internal/skills` (`skills.go`, `embed.go`, `catalog.go`,
//! `manager.go`): the Agent Skills open standard as Crush implements it.
//! The supervisor must own this because the Go client no longer sends a
//! skill snapshot when it creates a workspace in the default (file)
//! config mode, and the Go server's discovery is exactly what this
//! module replaces: without it `proto.Workspace.Skills` would be empty,
//! the `skill` tool would have nothing to load, and the TUI skills menu
//! would be blank.
//!
//! Behavior kept from Go:
//!
//! * Discovery walks every configured skills directory recursively,
//!   following symlinked directories with a canonical-path cycle guard
//!   (Go `fastwalk` with `Follow: true`), and treats a missing base as
//!   empty (Go ignores the walk-root `IsNotExist`).
//! * A file is a skill when its name is exactly `SKILL.md`; parse and
//!   validation failures become error states (never fatal), with the
//!   name filled in only when the frontmatter parsed far enough to
//!   yield one.
//! * Builtin (`crush://skills/...`) skills are discovered first, then
//!   the configured paths; duplicates by name resolve last-wins, so a
//!   user skill overrides a builtin of the same name.
//! * `options.disabled_skills` filters the active set. Repository-scoped
//!   toggles (`disabled_skills`/`enabled_skills` rows) are *not* applied
//!   to discovery, matching Go, where they are frontend toggle state.
//!
//! Documented residuals (vs Go): the frontmatter reader is a YAML
//! subset (`key: value` scalars, `|`/`>` block scalars, nested maps
//! ignored) rather than full yaml.v3, so anchors/aliases/flow mappings
//! fail to parse, and scans are capped at [`MAX_SKILL_FILES`] files and
//! [`MAX_SKILL_BYTES`] per file instead of walking without bound.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

/// Go `skills.BuiltinPrefix`: embedded, never a workspace filesystem path.
pub const BUILTIN_PREFIX: &str = "crush://skills/";

/// Go `skills.SkillFileName`.
pub const SKILL_FILE_NAME: &str = "SKILL.md";

/// Go `skills.MaxNameLength`.
pub const MAX_NAME_LENGTH: usize = 64;
/// Go `skills.MaxDescriptionLength`.
pub const MAX_DESCRIPTION_LENGTH: usize = 1024;
/// Go `skills.MaxCompatibilityLength`.
pub const MAX_COMPATIBILITY_LENGTH: usize = 500;

/// Upper bound on files scanned per discovery pass (Go walks without
/// bound; a hostile or accidental tree must not stall workspace
/// creation). Files beyond the cap are skipped silently.
pub const MAX_SKILL_FILES: usize = 4096;
/// Upper bound on a single skill file read. A skill document is prose;
/// anything larger is a mistake, not a skill.
pub const MAX_SKILL_BYTES: u64 = 256 * 1024;

/// The Go skill documents are the single source of truth; embedding them
/// here keeps both the supervisor binary and the `skill` tool
/// self-contained without a second copy. Relative paths are relative to
/// the embedded root, exactly as Go's `filepath.Rel("builtin", path)`.
pub const BUILTIN_SKILLS: &[(&str, &str)] = &[
    (
        "crush-config/SKILL.md",
        include_str!("../../internal/skills/builtin/crush-config/SKILL.md"),
    ),
    (
        "crush-hooks/SKILL.md",
        include_str!("../../internal/skills/builtin/crush-hooks/SKILL.md"),
    ),
    (
        "jq/SKILL.md",
        include_str!("../../internal/skills/builtin/jq/SKILL.md"),
    ),
];

/// Go `skills.SourceType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceType {
    System,
    User,
    Project,
}

impl SourceType {
    /// The wire spelling Go emits (`json:"source"`).
    pub fn as_str(self) -> &'static str {
        match self {
            SourceType::System => "system",
            SourceType::User => "user",
            SourceType::Project => "project",
        }
    }
}

/// Go `skills.DiscoveryState`.
pub const STATE_NORMAL: i64 = 0;
/// Go `skills.StateError`.
pub const STATE_ERROR: i64 = 1;

/// One parsed `SKILL.md`, mirroring Go `skills.Skill`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub user_invocable: bool,
    pub disable_model_invocation: bool,
    pub license: String,
    pub compatibility: String,
    /// The skill's directory (`filepath.Dir(path)` in Go).
    pub path: String,
    /// The `SKILL.md` path: the catalog id and read key.
    pub skill_file_path: String,
    pub builtin: bool,
}

/// Per-file discovery outcome, mirroring Go `skills.SkillState`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillState {
    pub name: String,
    pub path: String,
    pub state: i64,
    pub error: String,
}

/// One catalog row, mirroring Go `skills.CatalogEntry`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogEntry {
    pub id: String,
    pub name: String,
    pub description: String,
    pub label: String,
    pub source: SourceType,
    pub user_invocable: bool,
}

/// Metadata returned with a skill's content, mirroring Go
/// `skills.SkillReadResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadResult {
    pub name: String,
    pub description: String,
    pub source: SourceType,
    pub builtin: bool,
}

/// Inputs to discovery, mirroring Go `skills.DiscoveryConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveryConfig {
    /// `options.skills_paths` from the effective config, unexpanded.
    pub skills_paths: Vec<String>,
    /// `options.disabled_skills`.
    pub disabled_skills: Vec<String>,
    /// The workspace directory, used for project/user labelling.
    pub working_dir: String,
    /// `$HOME`, used to expand a leading `~` in configured paths.
    pub home_dir: Option<String>,
}

/// A workspace's skill snapshot: everything the endpoints need after
/// discovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Discovery {
    /// All discovered skills, deduplicated by name (last wins).
    pub all: Vec<Skill>,
    /// `all` minus `options.disabled_skills`.
    pub active: Vec<Skill>,
    /// Per-file states in Go's sorted order (builtin first, then user
    /// paths, sorted by lowercase path).
    pub states: Vec<SkillState>,
    /// The expanded skills directories, kept for catalog labelling.
    pub resolved_paths: Vec<String>,
    pub working_dir: String,
}

impl Discovery {
    /// The wire form of [`Self::states`] (Go `skillStatesToProto`).
    pub fn proto_states(&self) -> Vec<crate::proto::SkillState> {
        self.states
            .iter()
            .map(|s| crate::proto::SkillState {
                name: s.name.clone(),
                path: s.path.clone(),
                state: s.state,
                error: s.error.clone(),
            })
            .collect()
    }
}

/// Go `skills.DiscoverFromConfig`: builtins, then the configured paths,
/// deduplicated by name and filtered by the disabled list.
pub fn discover_from_config(cfg: &DiscoveryConfig) -> Discovery {
    let (builtin, builtin_states) = discover_builtin();
    let resolved_paths = resolve_paths(&cfg.skills_paths, cfg.home_dir.as_deref());

    let mut discovered: Vec<Skill> = builtin;
    let mut user_states: Vec<SkillState> = Vec::new();
    if !resolved_paths.is_empty() {
        let (user_skills, states) = discover_with_states(&resolved_paths);
        discovered.extend(user_skills);
        user_states = states;
    }

    let all = deduplicate(discovered);
    let active = filter(&all, &cfg.disabled_skills);

    let mut states = builtin_states;
    states.extend(user_states);
    let mut states = deduplicate_states(states);
    states.sort_by(|a, b| a.path.to_lowercase().cmp(&b.path.to_lowercase()));

    Discovery {
        all,
        active,
        states,
        resolved_paths,
        working_dir: cfg.working_dir.clone(),
    }
}

/// Go `DiscoveryConfig.ResolvePaths`: expand a leading `~` (Go
/// `home.Long`) per configured path. `$VAR` references are resolved by
/// the config loader before discovery here, so an unresolvable one is
/// left verbatim exactly as Go leaves it when its resolver errors.
pub fn resolve_paths(paths: &[String], home_dir: Option<&str>) -> Vec<String> {
    let mut out = Vec::with_capacity(paths.len());
    for path in paths {
        out.push(expand_home(path, home_dir));
    }
    out
}

/// Expands a leading `~` or `~/` against `home_dir` (Go `home.Long`).
/// Any other spelling, and any path without a usable home, is returned
/// unchanged.
pub fn expand_home(path: &str, home_dir: Option<&str>) -> String {
    let Some(home) = home_dir.filter(|h| !h.is_empty()) else {
        return path.to_string();
    };
    if path == "~" {
        return home.to_string();
    }
    if let Some(rest) = path.strip_prefix("~/") {
        return format!("{home}/{rest}");
    }
    path.to_string()
}

/// Go `skills.DiscoverBuiltinWithStates`: embedded skills with their
/// `crush://` ids and per-file states.
pub fn discover_builtin() -> (Vec<Skill>, Vec<SkillState>) {
    let mut skills = Vec::new();
    let mut states = Vec::new();
    for (relative, content) in BUILTIN_SKILLS {
        let skill_file_path = format!("{BUILTIN_PREFIX}{relative}");
        let mut skill = match parse_skill_content(content) {
            Ok(skill) => skill,
            Err(e) => {
                states.push(SkillState {
                    name: String::new(),
                    path: relative.to_string(),
                    state: STATE_ERROR,
                    error: e,
                });
                continue;
            }
        };
        skill.skill_file_path = skill_file_path.clone();
        skill.path = format!("{BUILTIN_PREFIX}{}", parent_dir(relative));
        skill.builtin = true;
        if let Err(e) = skill.validate() {
            states.push(SkillState {
                name: skill.name.clone(),
                path: relative.to_string(),
                state: STATE_ERROR,
                error: e,
            });
            continue;
        }
        states.push(SkillState {
            name: skill.name.clone(),
            path: skill_file_path,
            state: STATE_NORMAL,
            error: String::new(),
        });
        skills.push(skill);
    }
    (skills, states)
}

/// The embedded `SKILL.md` for a `crush://skills/...` path, if any.
/// Only exact embedded paths resolve; traversal and unknown ids are
/// `None`, mirroring Go's `fs.ValidPath` + `ReadFile` combination.
pub fn builtin_skill_content(path: &str) -> Option<&'static str> {
    let relative = path.strip_prefix(BUILTIN_PREFIX)?;
    BUILTIN_SKILLS
        .iter()
        .find_map(|(name, content)| (*name == relative).then_some(*content))
}

/// Go `skills.DiscoverWithStates`: every valid skill below `paths`,
/// plus a per-file state for each parse/validation failure.
pub fn discover_with_states(paths: &[String]) -> (Vec<Skill>, Vec<SkillState>) {
    let mut skills: Vec<Skill> = Vec::new();
    let mut states: Vec<SkillState> = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut budget = MAX_SKILL_FILES;

    for base in paths {
        let base_path = Path::new(base);
        let mut stack: Vec<PathBuf> = Vec::new();
        let mut visited: HashSet<PathBuf> = HashSet::new();
        match std::fs::metadata(base_path) {
            Ok(md) if md.is_file() || md.is_dir() => stack.push(base_path.to_path_buf()),
            // Go swallows the walk-root `IsNotExist` and logs other
            // walk errors; both leave the base empty.
            _ => continue,
        }

        while let Some(current) = stack.pop() {
            if budget == 0 {
                break;
            }
            let metadata = match std::fs::metadata(&current) {
                Ok(md) => md,
                Err(e) => {
                    if current
                        .file_name()
                        .map(|n| n == std::ffi::OsStr::new(SKILL_FILE_NAME))
                        .unwrap_or(false)
                    {
                        states.push(SkillState {
                            name: String::new(),
                            path: display(&current),
                            state: STATE_ERROR,
                            error: format!("reading skill file: {e}"),
                        });
                    }
                    continue;
                }
            };

            if metadata.is_file() {
                let is_skill_file = current
                    .file_name()
                    .map(|n| n == std::ffi::OsStr::new(SKILL_FILE_NAME))
                    .unwrap_or(false);
                if !is_skill_file || !seen.insert(current.clone()) {
                    continue;
                }
                budget = budget.saturating_sub(1);
                load_skill_file(&current, &mut skills, &mut states);
                continue;
            }
            if !metadata.is_dir() {
                continue;
            }
            if let Ok(canon) = std::fs::canonicalize(&current)
                && !visited.insert(canon)
            {
                continue;
            }
            let read = match std::fs::read_dir(&current) {
                Ok(read) => read,
                Err(e) => {
                    states.push(SkillState {
                        name: String::new(),
                        path: display(&current),
                        state: STATE_ERROR,
                        error: format!("walking skills path: {e}"),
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
                    Err(e) => states.push(SkillState {
                        name: String::new(),
                        path: display(&current),
                        state: STATE_ERROR,
                        error: format!("walking skills path: {e}"),
                    }),
                }
            }
            // Sorted so a capped pass is deterministic; Go's fastwalk
            // order is arbitrary and it sorts the result afterwards.
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            for (_, path) in entries {
                stack.push(path);
            }
        }
    }

    // Go sorts by lowercase path, then lowercase name, stably.
    skills.sort_by(|a, b| {
        a.path
            .to_lowercase()
            .cmp(&b.path.to_lowercase())
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });
    (skills, states)
}

/// Reads and validates one `SKILL.md`, appending to `skills` on success
/// and to `states` either way (Go `DiscoverWithStates` per-file arm).
fn load_skill_file(path: &Path, skills: &mut Vec<Skill>, states: &mut Vec<SkillState>) {
    let shown = display(path);
    let metadata = match std::fs::metadata(path) {
        Ok(md) => md,
        Err(e) => {
            states.push(SkillState {
                name: String::new(),
                path: shown,
                state: STATE_ERROR,
                error: format!("reading skill file: {e}"),
            });
            return;
        }
    };
    if metadata.len() > MAX_SKILL_BYTES {
        states.push(SkillState {
            name: String::new(),
            path: shown,
            state: STATE_ERROR,
            error: format!("skill file exceeds {MAX_SKILL_BYTES} bytes"),
        });
        return;
    }
    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(e) => {
            states.push(SkillState {
                name: String::new(),
                path: shown,
                state: STATE_ERROR,
                error: format!("reading skill file: {e}"),
            });
            return;
        }
    };
    let mut skill = match parse_skill_content(&content) {
        Ok(skill) => skill,
        Err(e) => {
            states.push(SkillState {
                name: String::new(),
                path: shown,
                state: STATE_ERROR,
                error: e,
            });
            return;
        }
    };
    skill.path = path
        .parent()
        .map(display)
        .unwrap_or_else(|| shown.clone());
    skill.skill_file_path = shown.clone();
    if let Err(e) = skill.validate() {
        states.push(SkillState {
            name: skill.name.clone(),
            path: shown,
            state: STATE_ERROR,
            error: e,
        });
        return;
    }
    states.push(SkillState {
        name: skill.name.clone(),
        path: shown,
        state: STATE_NORMAL,
        error: String::new(),
    });
    skills.push(skill);
}

/// Go `skills.ParseContent`: split frontmatter from body, parse the
/// supported scalar fields, and keep the trimmed body as instructions.
pub fn parse_skill_content(content: &str) -> Result<Skill, String> {
    let (frontmatter, _body) = split_frontmatter(content)?;
    let fields = parse_frontmatter_fields(&frontmatter)?;
    let mut skill = Skill {
        name: String::new(),
        description: String::new(),
        user_invocable: false,
        disable_model_invocation: false,
        license: String::new(),
        compatibility: String::new(),
        path: String::new(),
        skill_file_path: String::new(),
        builtin: false,
    };
    for (key, value) in fields {
        match key.as_str() {
            "name" => skill.name = value,
            "description" => skill.description = value,
            "user-invocable" => skill.user_invocable = parse_bool(&value)?,
            "disable-model-invocation" => skill.disable_model_invocation = parse_bool(&value)?,
            "license" => skill.license = value,
            "compatibility" => skill.compatibility = value,
            // Go's decoder ignores unknown keys into the typed struct,
            // including nested `metadata` maps.
            _ => {}
        }
    }
    Ok(skill)
}

/// Go `skills.splitFrontmatter`: strip a BOM, normalize line endings,
/// and split on the first `---`-delimited block, which must be the
/// first non-empty content in the file.
pub fn split_frontmatter(content: &str) -> Result<(String, String), String> {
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
    let end = lines
        .iter()
        .enumerate()
        .skip(start + 1)
        .find(|(_, line)| line.trim() == "---")
        .map(|(index, _)| index)
        .ok_or_else(|| "unclosed frontmatter".to_string())?;
    let frontmatter = lines[start + 1..end].join("\n");
    let body = lines[end + 1..].join("\n");
    Ok((frontmatter, body))
}

/// Parses the top-level scalar keys of a SKILL.md frontmatter block.
///
/// Supported: `key: value` scalars (plain, single- or double-quoted),
/// `key: |` literal and `key: >` folded block scalars, and `true/false/
/// yes/no/on/off` booleans. Nested mappings and sequences (for example
/// `metadata:`) are skipped, matching Go only where the typed struct
/// has no such field anyway. Anchors, aliases, tags, flow mappings and
/// multi-line plain scalars are a parse error rather than a guess.
pub fn parse_frontmatter_fields(frontmatter: &str) -> Result<Vec<(String, String)>, String> {
    let lines: Vec<&str> = frontmatter.split('\n').collect();
    let mut out: Vec<(String, String)> = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let line = lines[index];
        index += 1;
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        // Indented lines belong to a block we do not model (nested
        // maps, sequences): ignore them, as Go's decoder ignores
        // unknown fields.
        if line.starts_with(' ') || line.starts_with('\t') {
            continue;
        }
        let Some((key, rest)) = line.split_once(':') else {
            return Err(format!("parsing frontmatter: invalid line {line:?}"));
        };
        let key = key.trim();
        if key.is_empty() {
            return Err(format!("parsing frontmatter: invalid line {line:?}"));
        }
        if key.starts_with('&') || key.starts_with('*') || key.starts_with('{') {
            return Err("parsing frontmatter: unsupported YAML construct".to_string());
        }
        let rest = rest.trim();
        if rest == "|" || rest == ">" || rest == "|-" || rest == ">-" || rest == "|+" || rest == ">+" {
            let folded = rest.starts_with('>');
            let chomp = rest.ends_with('-');
            let mut block: Vec<String> = Vec::new();
            let mut indent: Option<usize> = None;
            while index < lines.len() {
                let next = lines[index];
                if next.trim().is_empty() {
                    block.push(String::new());
                    index += 1;
                    continue;
                }
                let leading = next.len() - next.trim_start().len();
                if leading == 0 {
                    break;
                }
                if indent.is_none() {
                    indent = Some(leading);
                }
                let strip = indent.unwrap_or(leading).min(leading);
                block.push(next[strip..].to_string());
                index += 1;
            }
            let mut value = if folded {
                let mut joined = String::new();
                for (position, piece) in block.iter().enumerate() {
                    if position > 0 {
                        if piece.is_empty() {
                            joined.push('\n');
                        } else if !joined.ends_with('\n') {
                            joined.push(' ');
                        }
                    }
                    joined.push_str(piece);
                }
                joined
            } else {
                block.join("\n")
            };
            if !chomp {
                if !value.is_empty() && !value.ends_with('\n') {
                    value.push('\n');
                }
                value.pop();
            }
            out.push((key.to_string(), value));
            continue;
        }
        if rest.starts_with('[') || rest.starts_with('{') || rest.starts_with('&') || rest.starts_with('*') {
            return Err("parsing frontmatter: unsupported YAML construct".to_string());
        }
        out.push((key.to_string(), parse_scalar(rest)));
    }
    Ok(out)
}

/// Strips a trailing ` # comment` from a plain scalar and unquotes a
/// single- or double-quoted one. Anything else is taken verbatim, which
/// is what a YAML plain scalar means for the shapes skills use.
fn parse_scalar(value: &str) -> String {
    if let Some(rest) = value.strip_prefix('"') {
        if let Some(end) = rest.find('"') {
            return rest[..end]
                .replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n");
        }
        return value.to_string();
    }
    if let Some(rest) = value.strip_prefix('\'') {
        if let Some(end) = rest.find('\'') {
            return rest[..end].replace("''", "'");
        }
        return value.to_string();
    }
    // Comment only counts when preceded by whitespace.
    let mut cut = value.len();
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'#' && index > 0 && bytes[index - 1].is_ascii_whitespace() {
            cut = index;
            break;
        }
        index += 1;
    }
    value[..cut].trim().to_string()
}

fn parse_bool(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "yes" | "on" => Ok(true),
        "false" | "no" | "off" | "" => Ok(false),
        other => Err(format!("parsing frontmatter: invalid boolean {other:?}")),
    }
}

impl Skill {
    /// Go `(*Skill).Validate`: name presence/length/charset/directory
    /// match, description presence/length, compatibility length.
    pub fn validate(&self) -> Result<(), String> {
        let mut errors: Vec<String> = Vec::new();
        if self.name.is_empty() {
            errors.push("name is required".to_string());
        } else {
            if self.name.chars().count() > MAX_NAME_LENGTH {
                errors.push(format!("name exceeds {MAX_NAME_LENGTH} characters"));
            }
            if !valid_name(&self.name) {
                errors.push(
                    "name must be alphanumeric with hyphens, no leading/trailing/consecutive hyphens"
                        .to_string(),
                );
            }
            if !self.path.is_empty() {
                // Go `strings.EqualFold(filepath.Base(s.Path), s.Name)`:
                // `path` is the skill *directory*, so the comparison is
                // against its last component, not against the SKILL.md
                // file's parent.
                let dir = base_name(&self.path);
                if !dir.eq_ignore_ascii_case(&self.name) {
                    errors.push(format!(
                        "name {:?} must match directory {:?}",
                        self.name, dir
                    ));
                }
            }
        }
        if self.description.is_empty() {
            errors.push("description is required".to_string());
        } else if self.description.chars().count() > MAX_DESCRIPTION_LENGTH {
            errors.push(format!(
                "description exceeds {MAX_DESCRIPTION_LENGTH} characters"
            ));
        }
        if self.compatibility.chars().count() > MAX_COMPATIBILITY_LENGTH {
            errors.push(format!(
                "compatibility exceeds {MAX_COMPATIBILITY_LENGTH} characters"
            ));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }
}

/// Go `namePattern` (`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`) without a regex
/// dependency.
fn valid_name(name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let mut segment_len = 0usize;
    for ch in name.chars() {
        if ch == '-' {
            if segment_len == 0 {
                return false;
            }
            segment_len = 0;
            continue;
        }
        if !ch.is_ascii_alphanumeric() {
            return false;
        }
        segment_len += 1;
    }
    segment_len > 0
}

/// Go `Deduplicate`: last occurrence of a name wins, keeping input
/// order for the survivors.
pub fn deduplicate(skills: Vec<Skill>) -> Vec<Skill> {
    let mut last: HashMap<&str, usize> = HashMap::new();
    for (index, skill) in skills.iter().enumerate() {
        last.insert(skill.name.as_str(), index);
    }
    let mut out = Vec::with_capacity(last.len());
    for (index, skill) in skills.iter().enumerate() {
        if last.get(skill.name.as_str()) == Some(&index) {
            out.push(skill.clone());
        }
    }
    out
}

/// Go `DeduplicateStates`: duplicate names resolve last-wins; unnamed
/// (error) states are all kept.
pub fn deduplicate_states(states: Vec<SkillState>) -> Vec<SkillState> {
    let mut last: HashMap<&str, usize> = HashMap::new();
    for (index, state) in states.iter().enumerate() {
        if !state.name.is_empty() {
            last.insert(state.name.as_str(), index);
        }
    }
    let mut out = Vec::with_capacity(states.len());
    for (index, state) in states.iter().enumerate() {
        if state.name.is_empty() || last.get(state.name.as_str()) == Some(&index) {
            out.push(state.clone());
        }
    }
    out
}

/// Go `Filter`: drop skills named in `disabled`.
pub fn filter(skills: &[Skill], disabled: &[String]) -> Vec<Skill> {
    if disabled.is_empty() {
        return skills.to_vec();
    }
    let set: HashSet<&str> = disabled.iter().map(String::as_str).collect();
    skills
        .iter()
        .filter(|skill| !set.contains(skill.name.as_str()))
        .cloned()
        .collect()
}

/// Go `skills.Catalog`: the frontend-visible rows for the active set.
pub fn catalog(active: &[Skill], resolved_paths: &[String], working_dir: &str) -> Vec<CatalogEntry> {
    active
        .iter()
        .map(|skill| {
            let (label, source) = skill_label(resolved_paths, working_dir, skill);
            CatalogEntry {
                id: skill.skill_file_path.clone(),
                name: skill.name.clone(),
                description: skill.description.clone(),
                label,
                source,
                user_invocable: skill.user_invocable,
            }
        })
        .collect()
}

/// Go `skills.ReadContent`: the skill's raw file content plus metadata.
pub fn read_content(
    active: &[Skill],
    resolved_paths: &[String],
    working_dir: &str,
    skill_id: &str,
) -> Result<(Vec<u8>, ReadResult), String> {
    let skill = active
        .iter()
        .find(|skill| skill.skill_file_path == skill_id)
        .ok_or_else(|| format!("skill not found: {skill_id}"))?;
    let (_, source) = skill_label(resolved_paths, working_dir, skill);
    let result = ReadResult {
        name: skill.name.clone(),
        description: skill.description.clone(),
        source,
        builtin: skill.builtin,
    };
    if skill.builtin {
        let content = builtin_skill_content(&skill.skill_file_path)
            .ok_or_else(|| format!("read builtin skill {skill_id:?}: not embedded"))?;
        return Ok((content.as_bytes().to_vec(), result));
    }
    let content = std::fs::read(&skill.skill_file_path)
        .map_err(|e| format!("read skill {skill_id:?}: {e}"))?;
    Ok((content, result))
}

/// Go `skillLabel`: `system:<name>` for builtins, `<source>:<dirname>`
/// for discovered files, with project taking precedence over user when
/// the base path lives under the workspace.
pub fn skill_label(
    resolved_paths: &[String],
    working_dir: &str,
    skill: &Skill,
) -> (String, SourceType) {
    if skill.builtin {
        return (format!("system:{}", skill.name), SourceType::System);
    }
    let clean_file = clean_path(&skill.skill_file_path);
    for base in resolved_paths {
        let clean_base = clean_path(base);
        if let Some(rel) = relative_from(&clean_base, &clean_file)
            && !escapes_parent(&rel)
        {
            let (source, prefix) = if is_project_skill_path(&clean_base, working_dir) {
                (SourceType::Project, "project:")
            } else {
                (SourceType::User, "user:")
            };
            return (
                format!("{prefix}{}", parent_dir(&clean_file)),
                source,
            );
        }
    }
    (format!("user:{}", parent_dir(&clean_file)), SourceType::User)
}

/// Go `isProjectSkillPath`: whether `base` lives inside `working_dir`.
fn is_project_skill_path(base: &str, working_dir: &str) -> bool {
    if working_dir.is_empty() {
        return false;
    }
    let clean_base = clean_path(base);
    let clean_wd = clean_path(working_dir);
    match relative_from(&clean_wd, &clean_base) {
        Some(rel) => !escapes_parent(&rel),
        None => false,
    }
}

fn escapes_parent(rel: &str) -> bool {
    rel == ".." || rel.starts_with("../")
}

/// Lexical path cleaning (`filepath.Clean`), independent of whether the
/// path exists. Relative paths stay relative.
pub fn clean_path(path: &str) -> String {
    let absolute = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if matches!(parts.last(), Some(last) if *last != "..") {
                    parts.pop();
                } else if !absolute {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let joined = parts.join("/");
    if absolute {
        format!("/{joined}")
    } else if joined.is_empty() {
        ".".to_string()
    } else {
        joined
    }
}

/// Lexical `filepath.Rel(base, target)`; `None` when the paths are on
/// different roots (unreachable on unix, where everything is relative to
/// `/`).
fn relative_from(base: &str, target: &str) -> Option<String> {
    let base_abs = base.starts_with('/');
    let target_abs = target.starts_with('/');
    if base_abs != target_abs {
        return None;
    }
    let base_parts: Vec<&str> = base.split('/').filter(|p| !p.is_empty() && *p != ".").collect();
    let target_parts: Vec<&str> = target
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    let mut common = 0;
    while common < base_parts.len()
        && common < target_parts.len()
        && base_parts[common] == target_parts[common]
    {
        common += 1;
    }
    let mut parts: Vec<&str> = Vec::new();
    for _ in common..base_parts.len() {
        parts.push("..");
    }
    parts.extend_from_slice(&target_parts[common..]);
    if parts.is_empty() {
        Some(".".to_string())
    } else {
        Some(parts.join("/"))
    }
}

/// The directory name of a `SKILL.md` path (`filepath.Base(filepath.Dir(path))`),
/// used for catalog labels and the embedded ids.
fn parent_dir(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rsplit_once('/') {
        Some((parent, _)) => {
            if parent.is_empty() {
                "/".to_string()
            } else {
                parent.rsplit('/').next().unwrap_or(parent).to_string()
            }
        }
        None => trimmed.to_string(),
    }
}

/// The final path component of `path` (`filepath.Base`), including for
/// `crush://` ids: `crush://skills/jq` is `jq`.
fn base_name(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/".to_string();
    }
    match trimmed.rsplit_once('/') {
        Some((_, last)) => last.to_string(),
        None => trimmed.to_string(),
    }
}

fn display(path: &Path) -> String {
    path.display().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "crush-skills-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn write_skill(root: &Path, dir_name: &str, frontmatter: &str, body: &str) -> PathBuf {
        let dir = root.join(dir_name);
        std::fs::create_dir_all(&dir).expect("create skill dir");
        let path = dir.join(SKILL_FILE_NAME);
        std::fs::write(&path, format!("---\n{frontmatter}\n---\n{body}")).expect("write skill");
        path
    }

    #[test]
    fn split_frontmatter_matches_go() {
        let (fm, body) = split_frontmatter("\u{feff}\n---\nname: a\n---\nhello\n").expect("split");
        assert_eq!(fm, "name: a");
        assert_eq!(body, "hello\n");
        assert_eq!(
            split_frontmatter("no frontmatter").unwrap_err(),
            "no YAML frontmatter found"
        );
        assert_eq!(
            split_frontmatter("---\nname: a\n").unwrap_err(),
            "unclosed frontmatter"
        );
        // CRLF normalizes before parsing.
        let (fm, _) = split_frontmatter("---\r\nname: a\r\n---\r\nbody").expect("crlf");
        assert_eq!(fm, "name: a");
    }

    #[test]
    fn parse_skill_content_reads_scalar_fields() {
        let skill = parse_skill_content(
            "---\nname: my-skill\ndescription: \"Does things: well\"\nuser-invocable: true\ncompatibility: needs git\n---\nbody\n",
        )
        .expect("parse");
        assert_eq!(skill.name, "my-skill");
        assert_eq!(skill.description, "Does things: well");
        assert!(skill.user_invocable);
        assert!(!skill.disable_model_invocation);
        assert_eq!(skill.compatibility, "needs git");
    }

    #[test]
    fn parse_skill_content_handles_block_scalars_and_comments() {
        let skill = parse_skill_content(
            "---\nname: blocky\ndescription: >\n  folded text\n  continues here\nuser-invocable: false # trailing comment\nlicense: |\n  line one\n  line two\n---\nbody\n",
        )
        .expect("parse");
        assert_eq!(skill.description, "folded text continues here");
        assert!(!skill.user_invocable);
        assert_eq!(skill.license, "line one\nline two");
    }

    #[test]
    fn parse_skill_content_rejects_unsupported_yaml() {
        let err = parse_skill_content("---\nname: [a, b]\n---\nbody\n").unwrap_err();
        assert!(err.contains("unsupported YAML construct"), "{err}");
    }

    #[test]
    fn validates_name_and_directory_rules() {
        let mut skill = Skill {
            name: "my-skill".to_string(),
            description: "d".to_string(),
            path: "/tmp/other-dir".to_string(),
            ..Skill::default()
        };
        let err = skill.validate().unwrap_err();
        assert!(err.contains("must match directory"), "{err}");
        skill.path = "/tmp/my-skill".to_string();
        assert!(skill.validate().is_ok());
        skill.name = "bad--name".to_string();
        skill.path = String::new();
        assert!(skill.validate().unwrap_err().contains("alphanumeric with hyphens"));
    }

    #[test]
    fn discovers_skills_recursively_and_reports_errors() {
        let root = tempdir("discover");
        write_skill(&root, "alpha", "name: alpha\ndescription: first", "body");
        write_skill(&root.join("nested"), "beta", "name: beta\ndescription: second", "body");
        // Broken skill: name does not match its directory.
        write_skill(&root, "gamma-dir", "name: gamma", "body");
        // Not a skill file.
        std::fs::write(root.join("README.md"), "ignore me").expect("write readme");

        let (skills, states) = discover_with_states(&[root.display().to_string()]);
        let names: Vec<&str> = skills.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "beta"]);
        assert!(
            states
                .iter()
                .any(|s| s.state == STATE_ERROR && s.name == "gamma"),
            "{states:?}"
        );
    }

    #[test]
    fn missing_base_is_silent_and_symlink_cycles_terminate() {
        let root = tempdir("cycle");
        write_skill(&root, "alpha", "name: alpha\ndescription: d", "body");
        std::os::unix::fs::symlink(&root, root.join("loop")).expect("symlink cycle");
        let (skills, _) = discover_with_states(&[root.display().to_string()]);
        assert_eq!(skills.len(), 1);
        let (none, states) = discover_with_states(&["/nonexistent/crush-skills".to_string()]);
        assert!(none.is_empty());
        assert!(states.is_empty());
    }

    #[test]
    fn builtins_match_go_documents_and_ids() {
        let (skills, states) = discover_builtin();
        assert_eq!(skills.len(), BUILTIN_SKILLS.len());
        assert_eq!(states.len(), BUILTIN_SKILLS.len());
        for skill in &skills {
            assert!(skill.builtin);
            assert!(skill.skill_file_path.starts_with(BUILTIN_PREFIX));
            assert!(skill.skill_file_path.ends_with(SKILL_FILE_NAME));
            assert!(states.iter().any(|s| s.name == skill.name && s.state == STATE_NORMAL));
        }
        assert!(builtin_skill_content("crush://skills/jq/SKILL.md").is_some());
        assert!(builtin_skill_content("crush://skills/../etc/passwd").is_none());
        assert!(builtin_skill_content("crush://skills/jq/other.md").is_none());
    }

    #[test]
    fn discover_from_config_merges_builtins_and_filters_disabled() {
        let root = tempdir("merge");
        // A user skill overriding the builtin `jq` name wins last.
        write_skill(&root, "jq", "name: jq\ndescription: user jq", "body");
        // A skill the disabled list removes.
        write_skill(&root, "off", "name: off\ndescription: d", "body");
        let cfg = DiscoveryConfig {
            skills_paths: vec![root.display().to_string()],
            disabled_skills: vec!["off".to_string()],
            working_dir: root.display().to_string(),
            home_dir: None,
        };
        let discovery = discover_from_config(&cfg);
        assert!(
            discovery
                .all
                .iter()
                .any(|s| s.name == "jq" && !s.builtin && s.description == "user jq"),
            "user skill overrides builtin"
        );
        assert_eq!(
            discovery.all.iter().filter(|s| s.name == "jq").count(),
            1,
            "deduplicated by name"
        );
        assert!(discovery.active.iter().all(|s| s.name != "off"));
        assert_eq!(discovery.all.len(), discovery.active.len() + 1);
        // States stay sorted by lowercase path.
        let paths: Vec<String> = discovery.states.iter().map(|s| s.path.to_lowercase()).collect();
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted);
        // The wire conversion carries the same states.
        assert_eq!(discovery.proto_states().len(), discovery.states.len());
    }

    #[test]
    fn catalog_and_read_content_label_sources() {
        let root = tempdir("catalog");
        let file = write_skill(&root, "proj", "name: proj\ndescription: d", "body");
        let (skills, _) = discover_with_states(&[root.display().to_string()]);
        let paths = vec![root.display().to_string()];
        let entries = catalog(&skills, &paths, &root.display().to_string());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, file.display().to_string());
        assert_eq!(entries[0].source, SourceType::Project);
        assert_eq!(entries[0].label, "project:proj");

        let (content, result) = read_content(
            &skills,
            &paths,
            &root.display().to_string(),
            &file.display().to_string(),
        )
        .expect("read");
        assert!(String::from_utf8_lossy(&content).contains("name: proj"));
        assert_eq!(result.name, "proj");
        assert_eq!(result.source, SourceType::Project);
        assert!(!result.builtin);

        let err = read_content(&skills, &paths, "", "missing").unwrap_err();
        assert!(err.contains("skill not found"), "{err}");

        // Builtin reads come from the embedded documents.
        let (builtin, _) = discover_builtin();
        let jq = builtin
            .iter()
            .find(|s| s.name == "jq")
            .expect("jq builtin");
        let (content, result) = read_content(&builtin, &[], "", &jq.skill_file_path)
            .expect("read builtin");
        assert!(result.builtin);
        assert_eq!(result.source, SourceType::System);
        assert_eq!(
            String::from_utf8_lossy(&content),
            builtin_skill_content(&jq.skill_file_path).expect("embedded")
        );
    }

    #[test]
    fn user_and_project_labels_differ_for_outside_paths() {
        let home = tempdir("labels-home");
        let project = tempdir("labels-project");
        // Project skills live under a configured path *inside* the
        // working directory (discovery only walks configured paths).
        std::fs::create_dir_all(project.join("skills")).expect("create project skills dir");
        write_skill(
            &project.join("skills"),
            "projskill",
            "name: projskill\ndescription: d",
            "body",
        );

        let cfg = DiscoveryConfig {
            skills_paths: vec![
                "~/skills".to_string(),
                project.join("skills").display().to_string(),
            ],
            disabled_skills: Vec::new(),
            working_dir: project.display().to_string(),
            home_dir: Some(home.display().to_string()),
        };
        std::fs::create_dir_all(home.join("skills")).expect("create home skills dir");
        write_skill(&home.join("skills"), "userskill", "name: userskill\ndescription: d", "body");
        let discovery = discover_from_config(&cfg);
        let entries = catalog(
            &discovery.active,
            &discovery.resolved_paths,
            &discovery.working_dir,
        );
        let user_entry = entries
            .iter()
            .find(|e| e.name == "userskill")
            .expect("user skill");
        assert_eq!(user_entry.source, SourceType::User);
        assert_eq!(user_entry.label, "user:userskill");
        let project_entry = entries
            .iter()
            .find(|e| e.name == "projskill")
            .expect("project skill");
        assert_eq!(project_entry.source, SourceType::Project);
    }

    #[test]
    fn home_expansion_matches_go_home_long() {
        assert_eq!(expand_home("~/x", Some("/home/u")), "/home/u/x");
        assert_eq!(expand_home("~", Some("/home/u")), "/home/u");
        assert_eq!(expand_home("/abs/x", Some("/home/u")), "/abs/x");
        assert_eq!(expand_home("~/x", None), "~/x");
        assert_eq!(expand_home("$HOME/x", Some("/home/u")), "$HOME/x");
    }

    #[test]
    fn clean_and_relative_paths_match_filepath() {
        assert_eq!(clean_path("/a/b/../c/./d"), "/a/c/d");
        assert_eq!(clean_path("a//b"), "a/b");
        assert_eq!(clean_path("/.."), "/");
        assert_eq!(relative_from("/a/b", "/a/b/c/SKILL.md").as_deref(), Some("c/SKILL.md"));
        assert_eq!(relative_from("/a/b", "/a/c").as_deref(), Some("../c"));
        assert_eq!(relative_from("/a", "/a").as_deref(), Some("."));
        assert_eq!(parent_dir("/a/b/SKILL.md"), "b");
        // `parent_dir` is `Base(Dir(path))`, so a *directory* input names
        // its parent; `base_name` is the plain `Base` Go validates with.
        assert_eq!(parent_dir("crush://skills/jq"), "skills");
        assert_eq!(base_name("crush://skills/jq"), "jq");
        assert_eq!(base_name("/home/u/.config/crush/skills/review"), "review");
        assert_eq!(base_name("/home/u/.config/crush/skills/review/"), "review");
        assert!(escapes_parent(".."));
        assert!(escapes_parent("../x"));
        assert!(!escapes_parent("..x"));
    }
}
