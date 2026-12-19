//! Agent Skills discovery, catalog labelling and content reads,
//! porting Go's `internal/skills/{skills,manager,catalog,embed}.go`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::gate::go_quote;
use crate::workspace::{clean_lexically, smart_join};

/// Prefix for builtin skill locations (Go `BuiltinPrefix`).
pub const BUILTIN_PREFIX: &str = "crush://skills/";
/// Skill manifest filename (Go `SkillFileName`).
pub const SKILL_FILE_NAME: &str = "SKILL.md";
/// Maximum skill name length in bytes (Go `MaxNameLength`).
pub const MAX_NAME_LENGTH: usize = 64;
/// Maximum description length in runes (Go `MaxDescriptionLength`).
pub const MAX_DESCRIPTION_LENGTH: usize = 1024;
/// Maximum compatibility length in runes (Go `MaxCompatibilityLength`).
pub const MAX_COMPATIBILITY_LENGTH: usize = 500;

const BUILTIN_SKILLS: &[(&str, &str)] = &[
    (
        "crush-config",
        include_str!("builtin_skills/crush-config/SKILL.md"),
    ),
    (
        "crush-hooks",
        include_str!("builtin_skills/crush-hooks/SKILL.md"),
    ),
    ("jq", include_str!("builtin_skills/jq/SKILL.md")),
];

/// A parsed and validated skill.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub user_invocable: bool,
    pub disable_model_invocation: bool,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub instructions: String,
    pub path: String,
    pub skill_file_path: String,
    pub builtin: bool,
}

/// One visible catalog entry for frontend display.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogEntry {
    pub id: String,
    pub name: String,
    pub description: String,
    pub label: String,
    pub source: String,
    pub user_invocable: bool,
}

/// Metadata returned alongside a skill's raw content.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadResult {
    pub name: String,
    pub description: String,
    pub source: String,
    pub builtin: bool,
}

/// Outcome of discovering one skill file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveryState {
    pub name: String,
    pub path: String,
    pub state: u8,
    pub error: String,
}

/// Per-workspace discovered skill snapshot.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    all: Vec<Skill>,
    active: Vec<Skill>,
    states: Vec<DiscoveryState>,
    resolved_paths: Vec<String>,
    working_dir: String,
}

impl Catalog {
    /// Runs builtin and filesystem discovery over the workspace's
    /// configured skill paths and disabled-skill list.
    pub fn discover_from_config(
        skills_paths: &[String],
        disabled_skills: &[String],
        working_dir: &Path,
        vars: &HashMap<String, String>,
    ) -> Catalog {
        let resolved_paths = resolve_paths(skills_paths, working_dir, vars);
        let (builtin, builtin_states) = discover_builtin();
        let (user, user_states) = discover_paths(&resolved_paths);

        let mut combined = builtin;
        combined.extend(user);
        let all = deduplicate(combined);
        let active = filter_skills(all.clone(), disabled_skills);

        let mut all_states = builtin_states;
        all_states.extend(user_states);
        let mut states = deduplicate_states(all_states);
        states.sort_by_key(|a| a.path.to_lowercase());

        Catalog {
            all,
            active,
            states,
            resolved_paths,
            working_dir: working_dir.to_string_lossy().into_owned(),
        }
    }

    /// Builds a catalog directly from prepared discovery output.
    pub fn from_parts(
        all: Vec<Skill>,
        active: Vec<Skill>,
        states: Vec<DiscoveryState>,
        resolved_paths: Vec<String>,
        working_dir: String,
    ) -> Catalog {
        Catalog {
            all,
            active,
            states,
            resolved_paths,
            working_dir,
        }
    }

    /// All discovered (deduplicated, pre-filter) skills.
    pub fn all(&self) -> &[Skill] {
        &self.all
    }

    /// Visible skills after disabled filtering.
    pub fn active(&self) -> &[Skill] {
        &self.active
    }

    /// Discovery outcomes in wire-stable order.
    pub fn states(&self) -> &[DiscoveryState] {
        &self.states
    }

    /// Resolved, expanded skill search paths.
    pub fn resolved_paths(&self) -> &[String] {
        &self.resolved_paths
    }

    /// Workspace working directory used for source labelling.
    pub fn working_dir(&self) -> &str {
        &self.working_dir
    }

    /// Discovery states in the wire shape used by workspace snapshots.
    pub fn proto_states(&self) -> Vec<crate::proto::SkillState> {
        self.states
            .iter()
            .map(|state| crate::proto::SkillState {
                name: state.name.clone(),
                path: state.path.clone(),
                state: i64::from(state.state),
                error: state.error.clone(),
            })
            .collect()
    }

    /// Catalog entries for the active visible skill set.
    pub fn catalog(&self) -> Vec<CatalogEntry> {
        self.active
            .iter()
            .map(|skill| {
                let (label, source) = self.skill_label(skill);
                CatalogEntry {
                    id: skill.skill_file_path.clone(),
                    name: skill.name.clone(),
                    description: skill.description.clone(),
                    label,
                    source: source.to_string(),
                    user_invocable: skill.user_invocable,
                }
            })
            .collect()
    }

    /// Finds a visible skill by its stable ID.
    pub fn find_effective(&self, skill_id: &str) -> Result<&Skill, String> {
        self.active
            .iter()
            .find(|skill| skill.skill_file_path == skill_id)
            .ok_or_else(|| format!("skill not found: {skill_id}"))
    }

    /// Reads a visible skill's raw content by ID.
    pub fn read_content(&self, skill_id: &str) -> Result<(Vec<u8>, ReadResult), String> {
        let skill = self.find_effective(skill_id)?;
        let (_, source) = self.skill_label(skill);
        let result = ReadResult {
            name: skill.name.clone(),
            description: skill.description.clone(),
            source: source.to_string(),
            builtin: skill.builtin,
        };
        if skill.builtin {
            let content = BUILTIN_SKILLS
                .iter()
                .find(|(name, _)| *name == skill.name)
                .map(|(_, content)| content.as_bytes())
                .ok_or_else(|| {
                    format!(
                        "read builtin skill {}: file does not exist",
                        go_quote(skill_id)
                    )
                })?;
            return Ok((content.to_vec(), result));
        }
        let content = fs::read(&skill.skill_file_path)
            .map_err(|e| format!("read skill {}: {e}", go_quote(skill_id)))?;
        Ok((content, result))
    }

    fn skill_label(&self, skill: &Skill) -> (String, &'static str) {
        if skill.builtin {
            return (format!("system:{}", skill.name), "system");
        }
        let clean_file = clean_lexically(Path::new(&skill.skill_file_path));
        let dir_base = Path::new(&skill.path)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| {
                clean_file
                    .parent()
                    .and_then(|parent| parent.file_name())
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default()
            });
        for base in &self.resolved_paths {
            let clean_base = clean_lexically(Path::new(base));
            if path_contains(&clean_base, &clean_file) {
                let project = !self.working_dir.is_empty()
                    && path_contains(Path::new(&self.working_dir), &clean_base);
                let (prefix, source) = if project {
                    ("project:", "project")
                } else {
                    ("user:", "user")
                };
                return (format!("{prefix}{dir_base}"), source);
            }
        }
        (format!("user:{dir_base}"), "user")
    }
}

/// Expands `~`, `$VAR` references and relative entries for configured
/// skill paths (Go `DiscoveryConfig.ResolvePaths`).
pub fn resolve_paths(
    skills_paths: &[String],
    working_dir: &Path,
    vars: &HashMap<String, String>,
) -> Vec<String> {
    if skills_paths.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(skills_paths.len());
    for raw in skills_paths {
        if raw.is_empty() {
            continue;
        }
        let mut expanded = home_long(raw, vars);
        if expanded.starts_with('$')
            && let Ok(resolved) = crate::config_enrich::resolve_template(vars, &expanded)
        {
            expanded = resolved;
        }
        if expanded.is_empty() {
            continue;
        }
        let path = Path::new(&expanded);
        let cleaned = if path.is_relative() {
            smart_join(working_dir, &expanded)
        } else {
            clean_lexically(path)
        };
        out.push(cleaned.to_string_lossy().into_owned());
    }
    out
}

fn home_long(path: &str, vars: &HashMap<String, String>) -> String {
    if !path.starts_with('~') {
        return path.to_string();
    }
    let home = vars
        .get("HOME")
        .cloned()
        .or_else(|| std::env::var("HOME").ok())
        .unwrap_or_default();
    if home.is_empty() {
        return path.to_string();
    }
    if path.len() == 1 {
        return home;
    }
    let rest = &path[1..];
    let first = rest.chars().next().unwrap_or('\0');
    if first == '/' || (cfg!(windows) && first == '\\') {
        format!("{home}{rest}")
    } else {
        path.to_string()
    }
}

fn path_contains(base: &Path, target: &Path) -> bool {
    #[cfg(windows)]
    {
        let base = base.to_string_lossy().to_lowercase();
        let target = target.to_string_lossy().to_lowercase();
        Path::new(&target).strip_prefix(Path::new(&base)).is_ok()
    }
    #[cfg(not(windows))]
    {
        target.strip_prefix(base).is_ok()
    }
}

fn discover_builtin() -> (Vec<Skill>, Vec<DiscoveryState>) {
    let mut skills = Vec::new();
    let mut states = Vec::new();
    for (dir, content) in BUILTIN_SKILLS {
        let mut skill = match parse_content(content) {
            Ok(skill) => skill,
            Err(error) => {
                states.push(DiscoveryState {
                    name: String::new(),
                    path: format!("builtin/{dir}/{SKILL_FILE_NAME}"),
                    state: 1,
                    error,
                });
                continue;
            }
        };
        skill.path = format!("{BUILTIN_PREFIX}{dir}");
        skill.skill_file_path = format!("{BUILTIN_PREFIX}{dir}/{SKILL_FILE_NAME}");
        skill.builtin = true;
        if let Err(error) = validate(&skill) {
            states.push(DiscoveryState {
                name: skill.name.clone(),
                path: format!("builtin/{dir}/{SKILL_FILE_NAME}"),
                state: 1,
                error,
            });
            continue;
        }
        skills.push(skill.clone());
        states.push(DiscoveryState {
            name: skill.name,
            path: skill.skill_file_path,
            state: 0,
            error: String::new(),
        });
    }
    (skills, states)
}

fn discover_paths(paths: &[String]) -> (Vec<Skill>, Vec<DiscoveryState>) {
    let mut skills = Vec::new();
    let mut states = Vec::new();
    let mut seen = HashSet::new();
    for base in paths {
        let base_path = Path::new(base);
        if !base_path.exists() {
            continue;
        }
        let mut files = Vec::new();
        let mut visited = HashSet::new();
        walk_skills(base_path, &mut visited, &mut files, &mut states);
        files.sort();
        for file in files {
            let path_str = file.to_string_lossy().into_owned();
            if !seen.insert(path_str.clone()) {
                continue;
            }
            let content = match fs::read_to_string(&file) {
                Ok(content) => content,
                Err(error) => {
                    states.push(DiscoveryState {
                        name: String::new(),
                        path: path_str,
                        state: 1,
                        error: error.to_string(),
                    });
                    continue;
                }
            };
            let mut skill = match parse_content(&content) {
                Ok(skill) => skill,
                Err(error) => {
                    states.push(DiscoveryState {
                        name: String::new(),
                        path: path_str,
                        state: 1,
                        error,
                    });
                    continue;
                }
            };
            skill.path = file
                .parent()
                .map(|parent| parent.to_string_lossy().into_owned())
                .unwrap_or_default();
            skill.skill_file_path = path_str.clone();
            if let Err(error) = validate(&skill) {
                states.push(DiscoveryState {
                    name: skill.name.clone(),
                    path: path_str,
                    state: 1,
                    error,
                });
                continue;
            }
            states.push(DiscoveryState {
                name: skill.name.clone(),
                path: path_str,
                state: 0,
                error: String::new(),
            });
            skills.push(skill);
        }
    }
    skills.sort_by(|a, b| {
        a.path
            .to_lowercase()
            .cmp(&b.path.to_lowercase())
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });
    (skills, states)
}

fn walk_skills(
    dir: &Path,
    visited: &mut HashSet<PathBuf>,
    files: &mut Vec<PathBuf>,
    states: &mut Vec<DiscoveryState>,
) {
    if let Ok(canonical) = fs::canonicalize(dir)
        && !visited.insert(canonical)
    {
        return;
    }
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => {
            states.push(DiscoveryState {
                name: String::new(),
                path: dir.to_string_lossy().into_owned(),
                state: 1,
                error: error.to_string(),
            });
            return;
        }
    };
    let mut entries: Vec<_> = entries.filter_map(Result::ok).collect();
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) => {
                states.push(DiscoveryState {
                    name: String::new(),
                    path: path.to_string_lossy().into_owned(),
                    state: 1,
                    error: error.to_string(),
                });
                continue;
            }
        };
        if metadata.is_dir() {
            walk_skills(&path, visited, files, states);
        } else if entry.file_name() == SKILL_FILE_NAME {
            files.push(path);
        }
    }
}

fn deduplicate(all: Vec<Skill>) -> Vec<Skill> {
    let mut last_index = HashMap::with_capacity(all.len());
    for (index, skill) in all.iter().enumerate() {
        last_index.insert(skill.name.clone(), index);
    }
    all.into_iter()
        .enumerate()
        .filter(|(index, skill)| last_index.get(&skill.name) == Some(index))
        .map(|(_, skill)| skill)
        .collect()
}

fn filter_skills(all: Vec<Skill>, disabled: &[String]) -> Vec<Skill> {
    if disabled.is_empty() {
        return all;
    }
    let disabled: HashSet<&str> = disabled.iter().map(String::as_str).collect();
    all.into_iter()
        .filter(|skill| !disabled.contains(skill.name.as_str()))
        .collect()
}

fn deduplicate_states(all: Vec<DiscoveryState>) -> Vec<DiscoveryState> {
    let mut last_index = HashMap::with_capacity(all.len());
    for (index, state) in all.iter().enumerate() {
        if !state.name.is_empty() {
            last_index.insert(state.name.clone(), index);
        }
    }
    all.into_iter()
        .enumerate()
        .filter(|(index, state)| {
            state.name.is_empty() || last_index.get(&state.name) == Some(index)
        })
        .map(|(_, state)| state)
        .collect()
}

/// Validates a skill against the Agent Skills spec limits (Go
/// `Skill.Validate`).
pub fn validate(skill: &Skill) -> Result<(), String> {
    let mut errors = Vec::new();
    if skill.name.is_empty() {
        errors.push("name is required".to_string());
    } else {
        if skill.name.len() > MAX_NAME_LENGTH {
            errors.push(format!("name exceeds {MAX_NAME_LENGTH} characters"));
        }
        if !valid_name(&skill.name) {
            errors.push(
                "name must be alphanumeric with hyphens, no leading/trailing/consecutive hyphens"
                    .to_string(),
            );
        }
        if !skill.path.is_empty() {
            let base = Path::new(&skill.path)
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            if !base.to_lowercase().eq(&skill.name.to_lowercase()) {
                errors.push(format!(
                    "name {} must match directory {}",
                    go_quote(&skill.name),
                    go_quote(&base)
                ));
            }
        }
    }
    if skill.description.is_empty() {
        errors.push("description is required".to_string());
    } else if skill.description.chars().count() > MAX_DESCRIPTION_LENGTH {
        errors.push(format!(
            "description exceeds {MAX_DESCRIPTION_LENGTH} characters"
        ));
    }
    if let Some(compatibility) = &skill.compatibility
        && compatibility.chars().count() > MAX_COMPATIBILITY_LENGTH
    {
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

fn valid_name(name: &str) -> bool {
    if name.is_empty() || name.starts_with('-') || name.ends_with('-') {
        return false;
    }
    let mut previous_hyphen = false;
    for byte in name.bytes() {
        if byte == b'-' {
            if previous_hyphen {
                return false;
            }
            previous_hyphen = true;
        } else if byte.is_ascii_alphanumeric() {
            previous_hyphen = false;
        } else {
            return false;
        }
    }
    true
}

/// Parses `SKILL.md` content into a skill (Go `ParseContent`).
pub fn parse_content(content: &str) -> Result<Skill, String> {
    let (frontmatter, body) = split_frontmatter(content)?;
    let parsed =
        parse_frontmatter(&frontmatter).map_err(|e| format!("parsing frontmatter: {e}"))?;
    Ok(Skill {
        name: parsed.name,
        description: parsed.description,
        user_invocable: parsed.user_invocable,
        disable_model_invocation: parsed.disable_model_invocation,
        license: parsed.license,
        compatibility: parsed.compatibility,
        instructions: body.trim().to_string(),
        path: String::new(),
        skill_file_path: String::new(),
        builtin: false,
    })
}

fn split_frontmatter(content: &str) -> Result<(String, String), String> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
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
    Ok((
        lines[start + 1..end].join("\n"),
        lines[end + 1..].join("\n"),
    ))
}

#[derive(Default)]
struct ParsedFrontmatter {
    name: String,
    description: String,
    user_invocable: bool,
    disable_model_invocation: bool,
    license: Option<String>,
    compatibility: Option<String>,
}

enum Scalar {
    Quoted(String),
    Bare(String),
    Flow,
}

fn parse_frontmatter(text: &str) -> Result<ParsedFrontmatter, String> {
    let mut parsed = ParsedFrontmatter::default();
    let mut seen_key = false;
    for (index, raw) in text.split('\n').enumerate() {
        let line_no = index + 1;
        if raw.trim().is_empty() || raw.trim_start().starts_with('#') {
            continue;
        }
        if raw.starts_with(' ') || raw.starts_with('\t') {
            if !seen_key {
                return Err(format!("line {line_no}: invalid YAML indentation"));
            }
            continue;
        }
        if raw.trim() == "..." {
            continue;
        }
        let Some(colon) = raw.find(':') else {
            return Err(format!("line {line_no}: could not find expected ':'"));
        };
        let key = raw[..colon].trim();
        if key.is_empty() {
            return Err(format!("line {line_no}: empty mapping key"));
        }
        seen_key = true;
        let raw_value = raw[colon + 1..].trim();
        let scalar = parse_scalar(raw_value, line_no)?;
        match key {
            "name" => parsed.name = scalar_string(scalar, "string", line_no)?,
            "description" => parsed.description = scalar_string(scalar, "string", line_no)?,
            "license" => {
                let value = scalar_string(scalar, "string", line_no)?;
                parsed.license = if value.is_empty() { None } else { Some(value) };
            }
            "compatibility" => {
                let value = scalar_string(scalar, "string", line_no)?;
                parsed.compatibility = if value.is_empty() { None } else { Some(value) };
            }
            "user-invocable" => {
                parsed.user_invocable = scalar_bool(scalar, line_no)?;
            }
            "disable-model-invocation" => {
                parsed.disable_model_invocation = scalar_bool(scalar, line_no)?;
            }
            _ => {}
        }
    }
    Ok(parsed)
}

fn scalar_string(scalar: Scalar, kind: &str, line_no: usize) -> Result<String, String> {
    match scalar {
        Scalar::Quoted(value) => Ok(value),
        Scalar::Bare(value) => {
            if value.eq_ignore_ascii_case("null") || value == "~" {
                Ok(String::new())
            } else {
                Ok(value)
            }
        }
        Scalar::Flow => Err(format!(
            "line {line_no}: cannot unmarshal flow collection into {kind}"
        )),
    }
}

fn scalar_bool(scalar: Scalar, line_no: usize) -> Result<bool, String> {
    match scalar {
        Scalar::Quoted(_) => Err(format!("line {line_no}: cannot unmarshal !!str into bool")),
        Scalar::Bare(value) => {
            if value.is_empty() || value.eq_ignore_ascii_case("null") || value == "~" {
                Ok(false)
            } else if value.eq_ignore_ascii_case("true") {
                Ok(true)
            } else if value.eq_ignore_ascii_case("false") {
                Ok(false)
            } else {
                Err(format!(
                    "line {line_no}: cannot unmarshal {value:?} into bool"
                ))
            }
        }
        Scalar::Flow => Err(format!(
            "line {line_no}: cannot unmarshal flow collection into bool"
        )),
    }
}

fn parse_scalar(raw: &str, line_no: usize) -> Result<Scalar, String> {
    let raw = raw.trim();
    if raw.is_empty() || raw.starts_with('#') {
        return Ok(Scalar::Bare(String::new()));
    }
    if let Some(rest) = raw.strip_prefix('"') {
        let mut escaped = false;
        let mut end = None;
        for (offset, ch) in rest.char_indices() {
            if escaped {
                escaped = false;
                continue;
            }
            match ch {
                '\\' => escaped = true,
                '"' => {
                    end = Some(offset);
                    break;
                }
                _ => {}
            }
        }
        let Some(end) = end else {
            return Err(format!("line {line_no}: unterminated quoted string"));
        };
        let literal = &raw[..end + 2];
        let trailing = raw[end + 2..].trim();
        if !trailing.is_empty() && !trailing.starts_with('#') {
            return Err(format!(
                "line {line_no}: unexpected characters after quoted string"
            ));
        }
        let value: String =
            serde_json::from_str(literal).map_err(|e| format!("line {line_no}: {e}"))?;
        return Ok(Scalar::Quoted(value));
    }
    if let Some(rest) = raw.strip_prefix('\'') {
        let mut out = String::new();
        let mut chars = rest.char_indices().peekable();
        let mut closed_at = None;
        while let Some((offset, ch)) = chars.next() {
            if ch == '\'' {
                if let Some((_, '\'')) = chars.peek() {
                    chars.next();
                    out.push('\'');
                    continue;
                }
                closed_at = Some(offset + 1);
                break;
            }
            out.push(ch);
        }
        let Some(end) = closed_at else {
            return Err(format!("line {line_no}: unterminated quoted string"));
        };
        let trailing = raw[end + 1..].trim();
        if !trailing.is_empty() && !trailing.starts_with('#') {
            return Err(format!(
                "line {line_no}: unexpected characters after quoted string"
            ));
        }
        return Ok(Scalar::Quoted(out));
    }
    if raw.starts_with('[') || raw.starts_with('{') {
        if !flow_balanced(raw) {
            return Err(format!(
                "line {line_no}: did not find expected closing bracket"
            ));
        }
        return Ok(Scalar::Flow);
    }
    if raw.starts_with('|') || raw.starts_with('>') {
        return Ok(Scalar::Bare(String::new()));
    }
    let value = strip_inline_comment(raw).trim_end();
    Ok(Scalar::Bare(value.to_string()))
}

fn strip_inline_comment(raw: &str) -> &str {
    let mut previous_whitespace = false;
    for (index, ch) in raw.char_indices() {
        if ch == '#' && previous_whitespace {
            return &raw[..index];
        }
        previous_whitespace = ch.is_whitespace();
    }
    raw
}

fn flow_balanced(raw: &str) -> bool {
    let mut square = 0i32;
    let mut curly = 0i32;
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for ch in raw.chars() {
        if let Some(q) = quote {
            if q == '"' && escaped {
                escaped = false;
                continue;
            }
            if q == '"' && ch == '\\' {
                escaped = true;
                continue;
            }
            if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            '[' => square += 1,
            ']' => square -= 1,
            '{' => curly += 1,
            '}' => curly -= 1,
            _ => {}
        }
        if square < 0 || curly < 0 {
            return false;
        }
    }
    quote.is_none() && square == 0 && curly == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("crush-sup-skills-{}-{tag}-{n}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn write_skill(root: &Path, name: &str, content: &str) -> PathBuf {
        let dir = root.join(name);
        fs::create_dir_all(&dir).expect("create skill dir");
        let path = dir.join(SKILL_FILE_NAME);
        fs::write(&path, content).expect("write skill");
        path
    }

    fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn frontmatter_parsing_variants() {
        let content = "\u{feff}\r\n---   \r\nname: demo\r\ndescription: \"Quoted # value: yes\"\r\nuser-invocable: true\r\ndisable-model-invocation: false\r\nlicense: Apache-2.0 # trailing comment\r\ncompatibility: 'Requires ''x'''\r\nmetadata:\r\n  author: ignored\r\n---   \r\n\r\n# Body\r\n";
        let skill = parse_content(content).expect("parse");
        assert_eq!(skill.name, "demo");
        assert_eq!(skill.description, "Quoted # value: yes");
        assert!(skill.user_invocable);
        assert!(!skill.disable_model_invocation);
        assert_eq!(skill.license.as_deref(), Some("Apache-2.0"));
        assert_eq!(skill.compatibility.as_deref(), Some("Requires 'x'"));
        assert_eq!(skill.instructions, "# Body");

        assert_eq!(
            parse_content("# no frontmatter").expect_err("missing"),
            "no YAML frontmatter found"
        );
        assert_eq!(
            parse_content("---\nname: x\n").expect_err("unclosed"),
            "unclosed frontmatter"
        );
        let err = parse_content("---\nname: \"unterminated\n---\nbody").expect_err("quote");
        assert!(err.starts_with("parsing frontmatter:"), "{err}");
        let err = parse_content("---\nuser-invocable: maybe\n---\n").expect_err("bool");
        assert!(err.starts_with("parsing frontmatter:"), "{err}");
        let err = parse_content("---\nname: [unclosed\n---\n").expect_err("flow");
        assert!(err.starts_with("parsing frontmatter:"), "{err}");
    }

    #[test]
    fn validation_rules() {
        let base = Skill {
            name: "my-skill".to_string(),
            description: "A description.".to_string(),
            path: "/skills/my-skill".to_string(),
            ..Default::default()
        };
        assert!(validate(&base).is_ok());

        let mut bad = base.clone();
        bad.name = "-bad".to_string();
        assert!(
            validate(&bad)
                .expect_err("bad name")
                .contains("alphanumeric with hyphens")
        );
        bad.name = "a--b".to_string();
        assert!(validate(&bad).is_err());
        bad.name = "a".repeat(65);
        bad.path = "/skills".to_string();
        let err = validate(&bad).expect_err("too long");
        assert!(err.contains("name exceeds 64 characters"), "{err}");
        bad.name = "my-skill".to_string();
        bad.path = "/skills/other".to_string();
        let err = validate(&bad).expect_err("dir mismatch");
        assert!(err.contains("must match directory"), "{err}");
        bad.path = "/skills/my-skill".to_string();
        bad.description.clear();
        assert_eq!(
            validate(&bad).expect_err("no desc"),
            "description is required"
        );
        bad.description = "x".repeat(1025);
        assert!(
            validate(&bad)
                .expect_err("long desc")
                .contains("description exceeds 1024")
        );
        bad.description = "desc".to_string();
        bad.compatibility = Some("x".repeat(501));
        assert!(
            validate(&bad)
                .expect_err("long compat")
                .contains("compatibility exceeds 500")
        );
    }

    #[test]
    fn project_skill_discovery_dedup_and_filtering() {
        let work = temp_dir("work");
        let project_root = work.join(".agents").join("skills");
        let good = write_skill(
            &project_root,
            "my-skill",
            "---\nname: my-skill\ndescription: Mine.\n---\nBody.\n",
        );
        write_skill(
            &project_root,
            "crush-config",
            "---\nname: crush-config\ndescription: Override.\n---\nOverride body.\n",
        );
        write_skill(
            &project_root,
            "bad-skill",
            "---\nname: wrong-name\ndescription: Bad.\n---\n",
        );

        let paths = vec![project_root.to_string_lossy().into_owned()];
        let catalog = Catalog::discover_from_config(&paths, &[], &work, &HashMap::new());
        let names: Vec<&str> = catalog.active().iter().map(|s| s.name.as_str()).collect();
        assert!(names.contains(&"my-skill"));
        assert!(names.contains(&"crush-hooks"));
        assert!(names.contains(&"jq"));
        assert!(names.contains(&"crush-config"));
        assert!(!names.contains(&"wrong-name"));
        assert_eq!(names.iter().filter(|n| **n == "crush-config").count(), 1);

        let entries = catalog.catalog();
        let mine = entries.iter().find(|e| e.name == "my-skill").expect("mine");
        assert_eq!(mine.id, good.display().to_string());
        assert_eq!(mine.label, "project:my-skill");
        assert_eq!(mine.source, "project");
        let override_entry = entries
            .iter()
            .find(|e| e.name == "crush-config")
            .expect("override");
        assert_eq!(override_entry.source, "project");
        assert_eq!(override_entry.label, "project:crush-config");

        let states = catalog.states();
        assert!(states.iter().any(|s| s.name == "my-skill" && s.state == 0));
        assert!(
            states
                .iter()
                .any(|s| s.path.ends_with("bad-skill/SKILL.md") && s.state == 1)
        );
        let builtin_state = states
            .iter()
            .find(|s| s.path == "crush://skills/jq/SKILL.md")
            .expect("builtin state");
        assert_eq!(builtin_state.name, "jq");
        assert_eq!(builtin_state.state, 0);

        let disabled = Catalog::discover_from_config(
            &paths,
            &["my-skill".to_string()],
            &work,
            &HashMap::new(),
        );
        assert!(disabled.all().iter().any(|s| s.name == "my-skill"));
        assert!(!disabled.active().iter().any(|s| s.name == "my-skill"));
        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn user_and_builtin_labels_and_reads() {
        let work = temp_dir("work");
        let user_root = temp_dir("user-skills");
        let file = write_skill(
            &user_root,
            "user-skill",
            "---\nname: user-skill\ndescription: User.\nuser-invocable: true\n---\nUser instructions.\n",
        );
        let paths = vec![user_root.to_string_lossy().into_owned()];
        let catalog = Catalog::discover_from_config(&paths, &[], &work, &HashMap::new());
        let entries = catalog.catalog();

        let builtin = entries
            .iter()
            .find(|e| e.name == "crush-config")
            .expect("builtin entry");
        assert_eq!(builtin.id, "crush://skills/crush-config/SKILL.md");
        assert_eq!(builtin.label, "system:crush-config");
        assert_eq!(builtin.source, "system");
        assert!(!builtin.user_invocable);

        let user = entries
            .iter()
            .find(|e| e.name == "user-skill")
            .expect("user entry");
        assert_eq!(user.id, file.display().to_string());
        assert_eq!(user.label, "user:user-skill");
        assert_eq!(user.source, "user");
        assert!(user.user_invocable);

        let (bytes, result) = catalog
            .read_content("crush://skills/crush-config/SKILL.md")
            .expect("read builtin");
        let builtin_text = String::from_utf8(bytes).expect("utf8");
        assert!(builtin_text.contains("# Crush Configuration"));
        assert_eq!(result.name, "crush-config");
        assert_eq!(result.source, "system");
        assert!(result.builtin);

        let (bytes, result) = catalog
            .read_content(&file.display().to_string())
            .expect("read user");
        assert_eq!(
            String::from_utf8(bytes).expect("utf8"),
            fs::read_to_string(&file).expect("fixture")
        );
        assert_eq!(result.name, "user-skill");
        assert_eq!(result.source, "user");
        assert!(!result.builtin);

        let err = catalog.read_content("nope").expect_err("missing");
        assert_eq!(err, "skill not found: nope");

        let _ = fs::remove_dir_all(&work);
        let _ = fs::remove_dir_all(&user_root);
    }

    #[test]
    fn resolve_path_order_env_and_relative() {
        let work = temp_dir("work");
        let v = vars(&[("HOME", "/home/agent"), ("EXTRA", "/extra/skills")]);
        let resolved = resolve_paths(
            &[
                "~/one/skills".to_string(),
                "$EXTRA".to_string(),
                "rel/skills".to_string(),
                "/".to_string() + "abs/skills",
            ],
            &work,
            &v,
        );
        assert_eq!(resolved[0], "/home/agent/one/skills");
        assert_eq!(resolved[1], "/extra/skills");
        assert_eq!(resolved[2], work.join("rel/skills").display().to_string());
        assert_eq!(resolved[3], "/abs/skills");
        assert!(resolve_paths(&[], &work, &v).is_empty());
        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn sorting_and_state_dedup() {
        let work = temp_dir("work");
        let root = temp_dir("root");
        write_skill(
            &root,
            "b-skill",
            "---\nname: b-skill\ndescription: B.\n---\n",
        );
        write_skill(
            &root,
            "a-skill",
            "---\nname: a-skill\ndescription: A.\n---\n",
        );
        let catalog = Catalog::discover_from_config(
            &[root.to_string_lossy().into_owned()],
            &[],
            &work,
            &HashMap::new(),
        );
        let user_paths: Vec<&str> = catalog
            .active()
            .iter()
            .filter(|s| !s.builtin)
            .map(|s| s.skill_file_path.as_str())
            .collect();
        assert!(
            user_paths[0].ends_with("a-skill/SKILL.md"),
            "{user_paths:?}"
        );
        assert!(
            user_paths[1].ends_with("b-skill/SKILL.md"),
            "{user_paths:?}"
        );
        let state_paths: Vec<String> = catalog
            .states()
            .iter()
            .map(|s| s.path.to_lowercase())
            .collect();
        let mut sorted = state_paths.clone();
        sorted.sort();
        assert_eq!(state_paths, sorted);
        let _ = fs::remove_dir_all(&work);
        let _ = fs::remove_dir_all(&root);
    }
}
