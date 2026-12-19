//! `Load()` enrichment parity (step 1b): provider catalog, shell-var
//! resolution, `configureProviders`, model-selection resolution, and
//! `SetupAgents`, operating on the opaque snapshot `Value` the T2 loader
//! (`config_file.rs`) produces. Mirrors Go `internal/config/load.go`
//! stages after the pure-local core; see the task-3 report inventory.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Map, Value};

use crate::config_file::{ConfigError, DiscoveryEnv, LoadedConfig};

/// Default catwalk catalog URL (Go `defaultCatwalkURL`, `load.go:36`).
pub const DEFAULT_CATALOG_URL: &str = "https://catwalk.charm.land";
/// Default Hyper base URL (Go `hyper.defaultBaseURL`).
pub const DEFAULT_HYPER_URL: &str = "https://hyper.charm.land";
/// Catalog fetch client timeout (Go `newCatwalkClient`, `catwalk.go:21`).
pub const CATALOG_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Inline discovery probe deadline (Go `discoveryProbeTimeout`,
/// `discovery.go:19`).
pub const DISCOVERY_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// Environment inputs for enrichment. `vars` is the resolver base env
/// (supervisor process env overlaid with workspace-create env entries);
/// tests inject an explicit map so no process env is mutated.
#[derive(Debug, Clone)]
pub struct EnrichEnv {
    /// Resolver base environment.
    pub vars: HashMap<String, String>,
    /// Catalog base URL override (`CATWALK_URL`); `None` reads `vars`,
    /// then the Go default.
    pub catalog_url: Option<String>,
    /// Hyper base URL override (`HYPER_URL`); `None` reads `vars`, then
    /// the Go default.
    pub hyper_url: Option<String>,
    /// Catalog cache directory (`dir(GlobalConfigData())`).
    pub cache_dir: PathBuf,
    /// Global data config path (fallback persistence + anthropic oauth
    /// removal target).
    pub global_data_path: PathBuf,
    /// User home directory (AWS shared-credentials file probe).
    pub home_dir: PathBuf,
    /// Whether catalog/discovery network fetches are allowed. Go's cold
    /// `Get` never fetches (background `Revalidate` does); the Rust load
    /// fetches synchronously when allowed so a cold cache converges in
    /// one load. Tests set this false for offline determinism, or true
    /// against loopback mock servers.
    pub allow_network: bool,
    /// Catalog fetch timeout.
    pub catalog_timeout: Duration,
    /// Discovery probe timeout.
    pub discovery_timeout: Duration,
}

impl EnrichEnv {
    /// Builds the enrichment env from process env plus client-sent
    /// create `env` entries (entries win), mirroring Go's live
    /// `os.Environ` resolver base in the supervisor process.
    pub fn from_process(workspace_env_entries: &[String], discovery: &DiscoveryEnv) -> Self {
        let mut vars: HashMap<String, String> = std::env::vars().collect();
        for entry in workspace_env_entries {
            if let Some((k, v)) = entry.split_once('=') {
                vars.insert(k.to_string(), v.to_string());
            }
        }
        EnrichEnv {
            vars,
            catalog_url: None,
            hyper_url: None,
            cache_dir: discovery
                .global_data
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_default(),
            global_data_path: discovery.global_data.clone(),
            home_dir: discovery.home_dir.clone(),
            allow_network: true,
            catalog_timeout: CATALOG_FETCH_TIMEOUT,
            discovery_timeout: DISCOVERY_PROBE_TIMEOUT,
        }
    }

    fn catalog_base(&self) -> String {
        let url = self
            .catalog_url
            .clone()
            .or_else(|| self.vars.get("CATWALK_URL").cloned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_CATALOG_URL.to_string());
        url.trim_end_matches('/').to_string()
    }

    fn hyper_base(&self) -> String {
        let url = self
            .hyper_url
            .clone()
            .or_else(|| self.vars.get("HYPER_URL").cloned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_HYPER_URL.to_string());
        url.trim_end_matches('/').to_string()
    }
}

/// Loads and enriches: pure T2 load, then enrichment stages in Go
/// `Load` order. `data_dir` empty = unset (see
/// [`crate::config_file::load_workspace_config`]).
pub fn load_workspace_config_enriched(
    working_dir: &Path,
    data_dir: &Path,
    discovery: &DiscoveryEnv,
    enrich: &EnrichEnv,
    pinned_models: &HashMap<String, Value>,
    persist_fallbacks: bool,
) -> Result<LoadedConfig, ConfigError> {
    let mut loaded =
        crate::config_file::load_workspace_config_with_env(working_dir, data_dir, discovery)?;
    enrich_loaded_config(
        &mut loaded,
        discovery,
        enrich,
        pinned_models,
        persist_fallbacks,
    )?;
    Ok(loaded)
}

/// Applies Go `Load`'s post-pure-core stages to an already-loaded
/// config: typed deep gates, alias sanitization, catalog merge,
/// `applyEnv`, `configureProviders`, model selection, `SetupAgents`.
/// Warnings are appended to `loaded.warnings`.
pub fn enrich_loaded_config(
    loaded: &mut LoadedConfig,
    discovery: &DiscoveryEnv,
    enrich: &EnrichEnv,
    pinned_models: &HashMap<String, Value>,
    persist_fallbacks: bool,
) -> Result<(), ConfigError> {
    let _ = discovery;
    // Deep typed gates for every field enrichment reads (Go gates these
    // at `json.Unmarshal`, `load.go:1181`). Null entries/fields load as
    // Go zero values.
    deep_typed_gates(&loaded.value)?;
    // Warn-and-drop alias sanitization (Go `Load:306`), before catalog.
    sanitize_tool_aliases(&mut loaded.value, &mut loaded.warnings);

    let disable_defaults = opt_bool(&loaded.value, &["options", "disable_default_providers"]);
    let autoupdate = !opt_bool(&loaded.value, &["options", "disable_provider_auto_update"]);
    let catalog = if disable_defaults {
        Vec::new()
    } else {
        load_catalog(enrich, &loaded.value, autoupdate, &mut loaded.warnings)
    };

    // `applyEnv` (Go `load.go:353`): sorted keys resolved against the
    // live env map; failures warn+skip. Then `PushPopCrushEnv` overlay
    // for `configureProviders` (Go `load.go:439`).
    let mut vars = enrich.vars.clone();
    apply_env(&loaded.value, &mut vars, &mut loaded.warnings);
    push_pop_crush_env(&mut vars);

    configure_providers(
        &mut loaded.value,
        &catalog,
        &vars,
        enrich,
        &mut loaded.warnings,
    )?;

    // Pinned model choices enter resolution exactly like Go's
    // `maps.Copy(cfg.Models, overrides.Models)` before
    // `resolveSelectedModels` (store.go:1519): overlaid onto the
    // configured selections so applySelection validates them against
    // the catalog and falls back to defaults when a pin no longer
    // resolves (no ghost survives post-hoc overlay). When nothing is
    // configured the pins remain in the snapshot verbatim, matching
    // Go's unconditional copy.
    for (kind, model) in pinned_models {
        if (kind == "large" || kind == "small") && model.is_object() {
            crate::config_sync::apply_set(
                &mut loaded.value,
                &format!("models.{kind}"),
                model.clone(),
            );
        }
    }

    if !is_configured(&loaded.value) {
        loaded.agents = None;
        return Ok(());
    }
    resolve_selected_models(
        &mut loaded.value,
        &catalog,
        enrich,
        &mut loaded.warnings,
        persist_fallbacks,
    )?;
    setup_agents(loaded);
    Ok(())
}

// --- Small value helpers -----------------------------------------------------

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn tm(path: String, expected: &'static str, actual: &Value) -> ConfigError {
    ConfigError::TypeMismatch {
        path,
        expected,
        actual: kind_of(actual),
    }
}

fn str_field<'a>(obj: &'a Value, key: &str) -> &'a str {
    obj.get(key).and_then(Value::as_str).unwrap_or("")
}

fn opt_bool(value: &Value, path: &[&str]) -> bool {
    let mut cur = value;
    for key in path {
        match cur.get(*key) {
            Some(next) => cur = next,
            None => return false,
        }
    }
    cur.as_bool().unwrap_or(false)
}

fn obj_mut(value: &mut Value) -> Option<&mut Map<String, Value>> {
    value.as_object_mut()
}

fn providers_obj(value: &Value) -> Option<&Map<String, Value>> {
    value.get("providers").and_then(Value::as_object)
}

fn is_configured(value: &Value) -> bool {
    // Go `IsConfigured` = any enabled (non-disabled) provider.
    providers_obj(value).is_some_and(|providers| {
        providers.values().any(|entry| {
            !matches!(entry, Value::Object(map) if map.get("disable").and_then(Value::as_bool) == Some(true))
        })
    })
}

// --- Typed gates --------------------------------------------------------------

fn gate_string_field(obj: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    if let Some(v) = obj.get(key)
        && !v.is_null()
        && !v.is_string()
    {
        return Err(tm(format!("{path}.{key}"), "string", v));
    }
    Ok(())
}

fn gate_bool_field(obj: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    if let Some(v) = obj.get(key)
        && !v.is_null()
        && !v.is_boolean()
    {
        return Err(tm(format!("{path}.{key}"), "bool", v));
    }
    Ok(())
}

fn gate_int_field(obj: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    if let Some(v) = obj.get(key)
        && !v.is_null()
    {
        let ok = matches!(v, Value::Number(n) if n.as_i64().is_some() || n.as_u64().is_some());
        if !ok {
            return Err(tm(format!("{path}.{key}"), "integer", v));
        }
    }
    Ok(())
}

fn gate_number_field(obj: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    if let Some(v) = obj.get(key)
        && !v.is_null()
        && !v.is_number()
    {
        return Err(tm(format!("{path}.{key}"), "number", v));
    }
    Ok(())
}

fn gate_object_field<'a>(
    obj: &'a Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<Option<&'a Map<String, Value>>, ConfigError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        // Owners that may carry the object.
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(other) => Err(tm(format!("{path}.{key}"), "object", other)),
    }
}

fn gate_string_map(obj: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    if let Some(map) = gate_object_field(obj, key, path)? {
        for (k, v) in map {
            if !v.is_null() && !v.is_string() {
                return Err(tm(format!("{path}.{key}.{k}"), "string", v));
            }
        }
    }
    Ok(())
}

fn gate_model_row(map: &Map<String, Value>, path: &str) -> Result<(), ConfigError> {
    for key in ["id", "name", "type"] {
        gate_string_field(map, key, path)?;
    }
    for key in ["context_window", "default_max_tokens", "max_attachments"] {
        gate_int_field(map, key, path)?;
    }
    if let Some(pricing) = gate_object_field(map, "pricing", path)? {
        for key in ["input", "output", "cache_create", "cache_hit"] {
            gate_number_field(pricing, key, &format!("{path}.pricing"))?;
        }
    }
    if let Some(caps) = gate_object_field(map, "capabilities", path)? {
        for key in ["vision", "audio"] {
            gate_bool_field(caps, key, &format!("{path}.capabilities"))?;
        }
    }
    if let Some(reasoning) = gate_object_field(map, "reasoning", path)? {
        let rpath = format!("{path}.reasoning");
        for key in ["thinking", "default_effort_level"] {
            gate_string_field(reasoning, key, &rpath)?;
        }
        match reasoning.get("effort_levels") {
            None | Some(Value::Null) => {}
            Some(Value::Array(levels)) => {
                for (i, level) in levels.iter().enumerate() {
                    match level {
                        Value::Null => {}
                        Value::Object(lmap) => {
                            for key in ["value", "display"] {
                                gate_string_field(
                                    lmap,
                                    key,
                                    &format!("{rpath}.effort_levels[{i}]"),
                                )?;
                            }
                        }
                        other => {
                            return Err(tm(format!("{rpath}.effort_levels[{i}]"), "object", other));
                        }
                    }
                }
            }
            Some(other) => return Err(tm(format!("{rpath}.effort_levels"), "array", other)),
        }
    }
    if let Some(options) = gate_object_field(map, "options", path)? {
        let opath = format!("{path}.options");
        for key in [
            "temperature",
            "top_p",
            "frequency_penalty",
            "presence_penalty",
        ] {
            gate_number_field(options, key, &opath)?;
        }
        gate_int_field(options, "top_k", &opath)?;
        gate_object_field(options, "provider_options", &opath)?;
    }
    Ok(())
}

fn gate_model_list(parent: &Map<String, Value>, key: &str, path: &str) -> Result<(), ConfigError> {
    match parent.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(list)) => {
            for (i, entry) in list.iter().enumerate() {
                match entry {
                    Value::Null => {}
                    Value::Object(map) => gate_model_row(map, &format!("{path}.{key}[{i}]"))?,
                    other => return Err(tm(format!("{path}.{key}[{i}]"), "object", other)),
                }
            }
            Ok(())
        }
        Some(other) => Err(tm(format!("{path}.{key}"), "array", other)),
    }
}

fn gate_selection(map: &Map<String, Value>, path: &str) -> Result<(), ConfigError> {
    for key in ["model", "provider", "reasoning_effort"] {
        gate_string_field(map, key, path)?;
    }
    gate_bool_field(map, "think", path)?;
    gate_int_field(map, "max_tokens", path)?;
    gate_int_field(map, "top_k", path)?;
    for key in [
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
    ] {
        gate_number_field(map, key, path)?;
    }
    gate_object_field(map, "provider_options", path)?;
    Ok(())
}

pub(crate) fn deep_typed_gates(value: &Value) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };
    if let Some(providers) = root.get("providers").and_then(Value::as_object) {
        for (id, entry) in providers {
            let path = format!("providers.{id}");
            match entry {
                Value::Null => {}
                Value::Object(map) => {
                    for key in [
                        "id",
                        "name",
                        "base_url",
                        "type",
                        "api_key",
                        "system_prompt_prefix",
                        "aws_auth_refresh",
                    ] {
                        gate_string_field(map, key, &path)?;
                    }
                    for key in ["disable", "flat_rate"] {
                        gate_bool_field(map, key, &path)?;
                    }
                    gate_bool_field(map, "discover_models", &path)?;
                    gate_object_field(map, "oauth", &path)?;
                    gate_object_field(map, "extra_body", &path)?;
                    gate_object_field(map, "provider_options", &path)?;
                    gate_string_map(map, "extra_headers", &path)?;
                    gate_string_map(map, "tool_aliases", &path)?;
                    if let Some(params) = gate_object_field(map, "tool_param_aliases", &path)? {
                        for (alias, mapping) in params {
                            match mapping {
                                Value::Null => {}
                                Value::Object(imap) => {
                                    for (from, to) in imap {
                                        if !to.is_null() && !to.is_string() {
                                            return Err(tm(
                                                format!("{path}.tool_param_aliases.{alias}.{from}"),
                                                "string",
                                                to,
                                            ));
                                        }
                                    }
                                }
                                other => {
                                    return Err(tm(
                                        format!("{path}.tool_param_aliases.{alias}"),
                                        "object",
                                        other,
                                    ));
                                }
                            }
                        }
                    }
                    if let Some(caps) = gate_object_field(map, "default_capabilities", &path)? {
                        for key in ["vision", "audio"] {
                            gate_bool_field(caps, key, &format!("{path}.default_capabilities"))?;
                        }
                    }
                    for key in ["models", "chatgpt_models", "grok_models"] {
                        gate_model_list(map, key, &path)?;
                    }
                }
                other => return Err(tm(path, "object", other)),
            }
        }
    }
    if let Some(models) = root.get("models").and_then(Value::as_object) {
        for (name, sel) in models {
            match sel {
                Value::Null => {}
                Value::Object(map) => gate_selection(map, &format!("models.{name}"))?,
                other => return Err(tm(format!("models.{name}"), "object", other)),
            }
        }
    }
    if let Some(recent) = root.get("recent_models").and_then(Value::as_object) {
        for (name, list) in recent {
            match list {
                Value::Null => {}
                Value::Array(entries) => {
                    for (i, entry) in entries.iter().enumerate() {
                        match entry {
                            Value::Null => {}
                            Value::Object(map) => {
                                gate_selection(map, &format!("recent_models.{name}[{i}]"))?
                            }
                            other => {
                                return Err(tm(
                                    format!("recent_models.{name}[{i}]"),
                                    "object",
                                    other,
                                ));
                            }
                        }
                    }
                }
                other => return Err(tm(format!("recent_models.{name}"), "array", other)),
            }
        }
    }
    gate_string_map(root, "env", "")?;
    if let Some(options) = root.get("options").and_then(Value::as_object) {
        for key in [
            "disable_default_providers",
            "disable_provider_auto_update",
            "disable_subagents",
        ] {
            gate_bool_field(options, key, "options")?;
        }
        match options.get("disabled_tools") {
            None | Some(Value::Null) => {}
            Some(Value::Array(list)) => {
                for (i, entry) in list.iter().enumerate() {
                    if !entry.is_null() && !entry.is_string() {
                        return Err(tm(format!("options.disabled_tools[{i}]"), "string", entry));
                    }
                }
            }
            Some(other) => {
                return Err(tm(
                    "options.disabled_tools".to_string(),
                    "array of strings",
                    other,
                ));
            }
        }
    }
    Ok(())
}

// --- Alias sanitization (Go `SanitizeProviderToolAliases`) --------------------

const ALL_TOOL_NAMES: [&str; 13] = [
    "subagent",
    "shell",
    "edit",
    "glob",
    "grep",
    "question",
    "read",
    "write",
    "list_mcp_resources",
    "read_mcp_resource",
    "skill",
    "execute",
    "search",
];

fn valid_tool_alias_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 64 {
        return false;
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn sorted_keys(map: &Map<String, Value>) -> Vec<String> {
    let mut keys: Vec<String> = map.keys().cloned().collect();
    keys.sort();
    keys
}

fn sanitize_tool_aliases(value: &mut Value, warnings: &mut Vec<String>) {
    let Some(providers) = value.get_mut("providers").and_then(Value::as_object_mut) else {
        return;
    };
    for id in sorted_keys(providers) {
        let Some(provider) = providers.get_mut(&id).and_then(Value::as_object_mut) else {
            continue;
        };
        let Some(aliases) = provider.get("tool_aliases").cloned() else {
            continue;
        };
        let Some(aliases) = aliases.as_object() else {
            continue;
        };
        if aliases.is_empty() {
            continue;
        }
        let mut cleaned: Map<String, Value> = Map::new();
        for first in sorted_keys(aliases) {
            let second = aliases[&first].as_str().unwrap_or("");
            if !valid_tool_alias_name(&first) || !valid_tool_alias_name(second) {
                warnings.push(format!(
                    "Ignoring tool alias: invalid name (provider {id}, {first} -> {second})"
                ));
                continue;
            }
            let known = |n: &str| ALL_TOOL_NAMES.contains(&n);
            if first == second || (known(&first) && known(second)) {
                warnings.push(format!(
                    "Ignoring ambiguous tool alias (provider {id}, {first} -> {second})"
                ));
                continue;
            }
            cleaned.insert(first, Value::String(second.to_string()));
        }
        if cleaned.is_empty() {
            provider.remove("tool_aliases");
        } else {
            provider.insert("tool_aliases".to_string(), Value::Object(cleaned.clone()));
        }
        if let Some(param_aliases) = provider.get("tool_param_aliases").cloned()
            && let Some(param_map) = param_aliases.as_object()
            && !param_map.is_empty()
        {
            let mut params: Map<String, Value> = Map::new();
            for alias in sorted_keys(param_map) {
                if !cleaned.contains_key(&alias) {
                    continue;
                }
                let Some(mapping) = param_map[&alias].as_object() else {
                    continue;
                };
                if mapping.is_empty() {
                    continue;
                }
                let mut valid: Map<String, Value> = Map::new();
                for from in sorted_keys(mapping) {
                    let to = mapping[&from].as_str().unwrap_or("");
                    if !valid_tool_alias_name(&from)
                        || !valid_tool_alias_name(to)
                        || from == to
                        || valid.contains_key(&from)
                    {
                        warnings.push(format!(
                            "Ignoring parameter alias: invalid mapping (provider {id}, alias {alias}, {from} -> {to})"
                        ));
                        continue;
                    }
                    valid.insert(from, Value::String(to.to_string()));
                }
                if !valid.is_empty() {
                    params.insert(alias, Value::Object(valid));
                }
            }
            if params.is_empty() {
                provider.remove("tool_param_aliases");
            } else {
                provider.insert("tool_param_aliases".to_string(), Value::Object(params));
            }
        }
    }
}

// --- Shell-variable resolver ----------------------------------------------------

/// Resolves one config template against `vars` (Go
/// `shellVariableResolver.ResolveValue`): lone `$` is an error, unset
/// vars expand empty, `${VAR:?msg}` errors. `$(...)` is not executed
/// (deliberate divergence, matching the existing Rust expanders).
pub(crate) fn resolve_template(
    vars: &HashMap<String, String>,
    template: &str,
) -> Result<String, String> {
    if template == "$" {
        return Err("invalid value format: $".to_string());
    }
    expand_inner(vars, template).map_err(|msg| {
        format!(
            "resolving {}: {}",
            crate::gate::go_quote(template),
            scrub_error(&msg)
        )
    })
}

fn scrub_error(msg: &str) -> String {
    let truncated: String = msg.chars().take(512).collect();
    truncated
        .chars()
        .map(|c| {
            if c == '\t' || c == '\n' || (' '..='\u{7f}').contains(&c) && c != '\u{7f}' {
                c
            } else {
                '?'
            }
        })
        .collect()
}

#[derive(PartialEq, Clone, Copy)]
enum QuoteMode {
    Normal,
    Single,
    Double,
}

fn expand_inner(vars: &HashMap<String, String>, template: &str) -> Result<String, String> {
    let chars: Vec<char> = template.chars().collect();
    let mut out = String::new();
    let mut i = 0usize;
    let mut mode = QuoteMode::Normal;
    while i < chars.len() {
        let c = chars[i];
        match mode {
            QuoteMode::Single => {
                if c == '\'' {
                    mode = QuoteMode::Normal;
                } else {
                    out.push(c);
                }
                i += 1;
            }
            QuoteMode::Double => match c {
                '"' => {
                    mode = QuoteMode::Normal;
                    i += 1;
                }
                '\\' if i + 1 < chars.len() && matches!(chars[i + 1], '$' | '`' | '"' | '\\') => {
                    out.push(chars[i + 1]);
                    i += 2;
                }
                '$' => {
                    i = expand_dollar(vars, &chars, i, &mut out)?;
                }
                _ => {
                    out.push(c);
                    i += 1;
                }
            },
            QuoteMode::Normal => match c {
                '\'' => {
                    mode = QuoteMode::Single;
                    i += 1;
                }
                '"' => {
                    mode = QuoteMode::Double;
                    i += 1;
                }
                '\\' => {
                    if i + 1 < chars.len() {
                        out.push(chars[i + 1]);
                        i += 2;
                    } else {
                        out.push('\\');
                        i += 1;
                    }
                }
                '$' => {
                    i = expand_dollar(vars, &chars, i, &mut out)?;
                }
                _ => {
                    out.push(c);
                    i += 1;
                }
            },
        }
    }
    match mode {
        QuoteMode::Single => Err("unterminated single quote".to_string()),
        QuoteMode::Double => Err("unterminated double quoted string".to_string()),
        QuoteMode::Normal => Ok(out),
    }
}

/// Expands the `$` at `chars[i]`; returns the next index to process.
fn expand_dollar(
    vars: &HashMap<String, String>,
    chars: &[char],
    i: usize,
    out: &mut String,
) -> Result<usize, String> {
    let next = chars.get(i + 1).copied();
    match next {
        Some('(') => {
            Err("command substitution is not supported by the Rust config resolver".to_string())
        }
        Some('{') => {
            let mut j = i + 2;
            let mut name = String::new();
            while j < chars.len() && chars[j] != '}' {
                name.push(chars[j]);
                j += 1;
            }
            if j >= chars.len() {
                return Err("unterminated variable substitution".to_string());
            }
            let value = expand_braced(vars, &name)?;
            out.push_str(&value);
            Ok(j + 1)
        }
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {
            let mut j = i + 1;
            let mut name = String::new();
            while j < chars.len() && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                name.push(chars[j]);
                j += 1;
            }
            out.push_str(vars.get(&name).map(String::as_str).unwrap_or(""));
            Ok(j)
        }
        _ => {
            out.push('$');
            Ok(i + 1)
        }
    }
}

fn expand_braced(vars: &HashMap<String, String>, content: &str) -> Result<String, String> {
    let name_end = content
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(content.len());
    let (name, rest) = content.split_at(name_end);
    if name.is_empty()
        || !name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
    {
        return Err(format!("bad substitution: ${{{content}}}"));
    }
    let current = vars.get(name);
    let is_nonempty = current.is_some_and(|v| !v.is_empty());
    let op_len = |r: &str| -> usize {
        if r.starts_with(":-") || r.starts_with(":+") || r.starts_with(":?") {
            2
        } else if r.starts_with('-') || r.starts_with('+') || r.starts_with('?') {
            1
        } else {
            0
        }
    };
    let word_of = |vars: &HashMap<String, String>| -> Result<String, String> {
        expand_inner(vars, &rest[op_len(rest)..])
    };
    match &rest[..op_len(rest)] {
        "" if rest.is_empty() => Ok(current.cloned().unwrap_or_default()),
        ":-" => {
            if is_nonempty {
                Ok(current.cloned().unwrap_or_default())
            } else {
                word_of(vars)
            }
        }
        "-" => match current {
            Some(v) => Ok(v.clone()),
            None => word_of(vars),
        },
        ":+" => {
            if is_nonempty {
                word_of(vars)
            } else {
                Ok(String::new())
            }
        }
        "+" => {
            if current.is_some() {
                word_of(vars)
            } else {
                Ok(String::new())
            }
        }
        ":?" => {
            if is_nonempty {
                Ok(current.cloned().unwrap_or_default())
            } else {
                Err(err_word(vars, rest, 2, name))
            }
        }
        "?" => match current {
            Some(v) => Ok(v.clone()),
            None => Err(err_word(vars, rest, 1, name)),
        },
        _ => Err(format!("unsupported variable operation: ${{{content}}}")),
    }
}

fn err_word(vars: &HashMap<String, String>, rest: &str, oplen: usize, name: &str) -> String {
    let word = &rest[oplen..];
    let expanded = expand_inner(vars, word).unwrap_or_default();
    if expanded.is_empty() {
        format!("{name}: parameter not set")
    } else {
        expanded
    }
}

fn apply_env(value: &Value, vars: &mut HashMap<String, String>, warnings: &mut Vec<String>) {
    let Some(env_map) = value.get("env").and_then(Value::as_object) else {
        return;
    };
    for key in sorted_keys(env_map) {
        let template = env_map[&key].as_str().unwrap_or("");
        match resolve_template(vars, template) {
            Ok(resolved) => {
                vars.insert(key, resolved);
            }
            Err(e) => {
                warnings.push(format!(
                    "Skipping env var due to resolution failure (key {key}): {e}"
                ));
            }
        }
    }
}

fn push_pop_crush_env(vars: &mut HashMap<String, String>) {
    let overlay: Vec<(String, String)> = vars
        .iter()
        .filter_map(|(k, v)| {
            k.strip_prefix("CRUSH_")
                .filter(|s| !s.is_empty())
                .map(|s| (s.to_string(), v.clone()))
        })
        .collect();
    for (k, v) in overlay {
        vars.insert(k, v);
    }
}

// --- Catalog ---------------------------------------------------------------------

// Vendored embedded catalogs: generated from the Go oracle
// (`embedded.GetAll()` at catwalk v3.4.6 per go.mod, and
// `hyper.Embedded()` from internal/agent/hyper/provider.json) by
// marshaling them to JSON. Regenerate by re-running that marshal
// snippet when the catwalk/hyper pins move; see task-3-report.md.
fn embedded_providers() -> Vec<Value> {
    static CACHE: std::sync::OnceLock<Vec<Value>> = std::sync::OnceLock::new();
    CACHE
        .get_or_init(|| {
            serde_json::from_str(include_str!("embedded_providers.json")).unwrap_or_default()
        })
        .clone()
}

// See `embedded_providers` for provenance/regeneration.
fn embedded_hyper(enrich: &EnrichEnv) -> Value {
    static CACHE: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
    let mut value = CACHE
        .get_or_init(|| {
            serde_json::from_str(include_str!("embedded_hyper.json")).unwrap_or(Value::Null)
        })
        .clone();
    if let Some(url) = enrich.vars.get("HYPER_URL").filter(|s| !s.is_empty())
        && let Some(map) = value.as_object_mut()
    {
        map.insert(
            "api_endpoint".to_string(),
            Value::String(format!("{}/api/v1/fantasy", url.trim_end_matches('/'))),
        );
    }
    value
}

fn valid_catalog(value: &Value) -> bool {
    matches!(value, Value::Array(list) if !list.is_empty() && list.iter().all(|e| e.is_object()))
}

fn valid_hyper(value: &Value) -> bool {
    value
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
        && value
            .get("models")
            .and_then(Value::as_array)
            .is_some_and(|m| !m.is_empty())
}

fn fetch_bytes(
    url: &str,
    etag: Option<&str>,
    bearer: Option<&str>,
    timeout: Duration,
) -> Option<(u16, Vec<u8>)> {
    let mut headers: Vec<(String, String)> = Vec::new();
    if let Some(tag) = etag {
        headers.push(("If-None-Match".into(), tag.to_string()));
    }
    if let Some(key) = bearer.filter(|s| !s.is_empty()) {
        headers.push(("Authorization".into(), format!("Bearer {key}")));
    }
    http_get_threaded(url, &headers, timeout)
}

/// Blocking HTTP GET on a plain thread. `reqwest::blocking` builds an
/// internal runtime and panics when entered from any tokio context
/// (including the blocking pool the config watcher reloads on), so
/// enrichment fetches always run off-runtime.
fn http_get_threaded(
    url: &str,
    headers: &[(String, String)],
    timeout: Duration,
) -> Option<(u16, Vec<u8>)> {
    let url = url.to_string();
    let headers = headers.to_vec();

    std::thread::spawn(move || {
        let client = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .build()
            .ok()?;
        let mut req = client.get(&url);
        for (k, v) in &headers {
            req = req.header(k.as_str(), v.as_str());
        }
        let resp = req.send().ok()?;
        let status = resp.status().as_u16();
        let bytes = resp.bytes().ok()?.to_vec();
        Some((status, bytes))
    })
    .join()
    .ok()?
}

fn store_cache(path: &Path, bytes: &[u8], warnings: &mut Vec<String>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Err(e) = crate::config_file::atomic_write_file(path, bytes, 0o644) {
        warnings.push(format!(
            "Failed to cache provider data {}: {e}",
            path.display()
        ));
    }
}

fn cache_etag(bytes: &[u8]) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(bytes);
    format!(
        "\"{}\"",
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}

fn load_catalog(
    enrich: &EnrichEnv,
    config_value: &Value,
    autoupdate: bool,
    warnings: &mut Vec<String>,
) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    // Hyper first (Go `provider.go:182`).
    let hyper_cache = enrich.cache_dir.join("hyper.json");
    let hyper_cached = std::fs::read(&hyper_cache).ok();
    let hyper_from_cache = hyper_cached
        .as_deref()
        .and_then(|b| serde_json::from_slice::<Value>(b).ok())
        .filter(valid_hyper_ref);
    let hyper_value = match hyper_from_cache {
        Some(v) => v,
        None => {
            let fetched = if enrich.allow_network && autoupdate {
                let bearer = enrich
                    .vars
                    .get("HYPER_API_KEY")
                    .filter(|s| !s.is_empty())
                    .cloned()
                    .or_else(|| {
                        let raw = config_value["providers"]["hyper"]["api_key"]
                            .as_str()
                            .unwrap_or("");
                        (!raw.is_empty()).then(|| raw.to_string())
                    });
                let etag = hyper_cached.as_deref().map(cache_etag);
                let url = format!("{}/api/v1/provider/v3", enrich.hyper_base());
                fetch_bytes(
                    &url,
                    etag.as_deref(),
                    bearer.as_deref(),
                    enrich.catalog_timeout,
                )
                .and_then(|(status, bytes)| {
                    if status == 200 {
                        let parsed: Option<Value> =
                            serde_json::from_slice(&bytes).ok().filter(valid_hyper_ref);
                        if parsed.is_some() {
                            store_cache(&hyper_cache, &bytes, warnings);
                        }
                        parsed
                    } else {
                        None
                    }
                })
            } else {
                None
            };
            fetched.unwrap_or_else(|| embedded_hyper(enrich))
        }
    };
    if valid_hyper(&hyper_value) {
        out.push(hyper_value);
    }

    let providers_cache = enrich.cache_dir.join("providers.json");
    let catwalk_cached = std::fs::read(&providers_cache).ok();
    let catwalk_from_cache = catwalk_cached
        .as_deref()
        .and_then(|b| serde_json::from_slice::<Value>(b).ok())
        .filter(valid_catalog_ref);
    let catwalk_value = match catwalk_from_cache {
        Some(v) => v,
        None => {
            let fetched = if enrich.allow_network && autoupdate {
                let etag = catwalk_cached.as_deref().map(cache_etag);
                let url = format!("{}/v3/providers", enrich.catalog_base());
                fetch_bytes(&url, etag.as_deref(), None, enrich.catalog_timeout).and_then(
                    |(status, bytes)| {
                        if status == 200 {
                            let parsed: Option<Value> = serde_json::from_slice(&bytes)
                                .ok()
                                .filter(valid_catalog_ref);
                            if parsed.is_some() {
                                store_cache(&providers_cache, &bytes, warnings);
                            }
                            parsed
                        } else {
                            None
                        }
                    },
                )
            } else {
                None
            };
            fetched.unwrap_or_else(|| Value::Array(embedded_providers()))
        }
    };
    if let Some(list) = catwalk_value.as_array() {
        out.extend(list.iter().cloned());
    }
    out
}

fn valid_hyper_ref(value: &Value) -> bool {
    valid_hyper(value)
}

fn valid_catalog_ref(value: &Value) -> bool {
    valid_catalog(value)
}

// --- configureProviders ------------------------------------------------------------

const LEGACY_TYPE_MAP: [(&str, &str); 9] = [
    ("openai", "responses"),
    ("openai-compat", "completions"),
    ("openrouter", "completions"),
    ("vercel", "completions"),
    ("anthropic", "messages"),
    ("azure", "responses"),
    ("bedrock", "messages"),
    ("google", "completions"),
    ("google-vertex", "completions"),
];

fn normalize_provider_type(t: &str) -> String {
    for (legacy, mapped) in LEGACY_TYPE_MAP {
        if t == legacy {
            return mapped.to_string();
        }
    }
    t.to_string()
}

const ENRICHER_TYPES: [&str; 5] = ["litellm", "llamacpp", "lmstudio", "ollama", "omlx"];

fn has_aws_credentials(vars: &HashMap<String, String>, home: &Path) -> bool {
    let get = |k: &str| vars.get(k).is_some_and(|v| !v.is_empty());
    get("AWS_BEARER_TOKEN_BEDROCK")
        || (get("AWS_ACCESS_KEY_ID") && get("AWS_SECRET_ACCESS_KEY"))
        || get("AWS_PROFILE")
        || get("AWS_DEFAULT_PROFILE")
        || get("AWS_REGION")
        || get("AWS_DEFAULT_REGION")
        || get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        || get("AWS_CONTAINER_CREDENTIALS_FULL_URI")
        || home.join(".aws").join("credentials").exists()
        || home.join(".aws").join("login").exists()
}

fn resolve_headers(
    vars: &HashMap<String, String>,
    provider_id: &str,
    headers: &Map<String, Value>,
) -> Result<Map<String, Value>, ConfigError> {
    let mut out: Map<String, Value> = Map::new();
    let mut keys: Vec<&String> = headers.keys().collect();
    keys.sort();
    for key in keys {
        let template = headers[key].as_str().unwrap_or("");
        let resolved = resolve_template(vars, template).map_err(|e| {
            ConfigError::Validation(format!(
                "failed to configure providers: resolving provider {provider_id} header {}: {e}",
                crate::gate::go_quote(key)
            ))
        })?;
        if !resolved.is_empty() {
            out.insert(key.clone(), Value::String(resolved));
        }
    }
    Ok(out)
}

fn provider_obj_clone(entry: &Value) -> Map<String, Value> {
    match entry {
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    }
}

fn string_map_value(obj: &Value, key: &str) -> Map<String, Value> {
    obj.get(key)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

fn merge_user_catalog_models(user: &Value, catalog_models: &Value) -> Value {
    let user_list: Vec<Value> = user
        .get("models")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if user_list.is_empty() {
        return catalog_models.clone();
    }
    let fill_name = |model: &Value, seen: &mut HashSet<String>| -> Option<Value> {
        let id = model.get("id").and_then(Value::as_str);
        if let Some(id) = id {
            if !seen.insert(id.to_string()) {
                return None;
            }
            let mut map = provider_obj_clone(model);
            if str_field(&Value::Object(map.clone()), "name").is_empty() {
                map.insert("name".to_string(), Value::String(id.to_string()));
            }
            return Some(Value::Object(map));
        }
        Some(model.clone())
    };
    let mut seen: HashSet<String> = HashSet::new();
    let mut out: Vec<Value> = Vec::new();
    for model in &user_list {
        if let Some(m) = fill_name(model, &mut seen) {
            out.push(m);
        }
    }
    if let Some(catalog_list) = catalog_models.as_array() {
        for model in catalog_list {
            if let Some(m) = fill_name(model, &mut seen) {
                out.push(m);
            }
        }
    }
    Value::Array(out)
}

fn remove_global_provider(enrich: &EnrichEnv, provider_id: &str, warnings: &mut Vec<String>) {
    let path = &enrich.global_data_path;
    let Ok(bytes) = std::fs::read(path) else {
        return;
    };
    let Ok(mut root) = serde_json::from_slice::<Value>(&bytes) else {
        return;
    };
    if crate::config_sync::apply_remove(&mut root, &format!("providers.{provider_id}")) {
        let data = serde_json::to_vec(&root).unwrap_or_default();
        if let Err(e) = crate::config_file::atomic_write_file(path, &data, 0o600) {
            warnings.push(format!(
                "Failed to remove provider {provider_id} from global config: {e}"
            ));
        }
    }
}

fn configure_providers(
    value: &mut Value,
    catalog: &[Value],
    vars: &HashMap<String, String>,
    enrich: &EnrichEnv,
    warnings: &mut Vec<String>,
) -> Result<(), ConfigError> {
    let disable_defaults = opt_bool(value, &["options", "disable_default_providers"]);
    let known_entries: Vec<Value> = if disable_defaults {
        Vec::new()
    } else {
        catalog.to_vec()
    };
    let mut known_ids: HashSet<String> = HashSet::new();
    for entry in &known_entries {
        if let Some(id) = entry.get("id").and_then(Value::as_str) {
            known_ids.insert(id.to_string());
        }
    }

    // Ensure providers object exists (loader materializes it, but be safe).
    {
        let root = obj_mut(value).expect("config root object");
        let slot = root
            .entry("providers".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !slot.is_object() {
            *slot = Value::Object(Map::new());
        }
    }

    // Known-provider loop.
    for entry in &known_entries {
        let Some(id) = entry.get("id").and_then(Value::as_str) else {
            continue;
        };
        let id = id.to_string();
        let user_entry = value["providers"][&id].clone();
        let user_exists = providers_obj(value).is_some_and(|p| p.contains_key(&id));
        let mut user = provider_obj_clone(&user_entry);

        let endpoint = {
            let from_user = str_field(&user_entry, "base_url");
            if !from_user.is_empty() {
                from_user.to_string()
            } else {
                str_field(entry, "api_endpoint").to_string()
            }
        };
        let api_key = {
            let from_user = str_field(&user_entry, "api_key");
            if !from_user.is_empty() {
                from_user.to_string()
            } else {
                str_field(entry, "api_key").to_string()
            }
        };
        let models =
            merge_user_catalog_models(&user_entry, entry.get("models").unwrap_or(&Value::Null));

        let mut headers = string_map_value(entry, "default_headers");
        for (k, v) in string_map_value(&user_entry, "extra_headers") {
            headers.insert(k, v);
        }
        let resolved_headers = resolve_headers(vars, &id, &headers)?;

        user.remove("extra_params");
        user.insert("id".to_string(), Value::String(id.clone()));
        user.insert(
            "name".to_string(),
            Value::String(str_field(entry, "name").to_string()),
        );
        user.insert("base_url".to_string(), Value::String(endpoint.clone()));
        user.insert("api_key".to_string(), Value::String(api_key.clone()));
        user.insert(
            "type".to_string(),
            Value::String(str_field(entry, "type").to_string()),
        );
        user.insert("models".to_string(), models);
        if resolved_headers.is_empty() {
            user.remove("extra_headers");
        } else {
            user.insert(
                "extra_headers".to_string(),
                Value::Object(resolved_headers.clone()),
            );
        }

        let user_oauth = user_entry.get("oauth").is_some_and(|v| !v.is_null());
        if id == "anthropic" && user_oauth {
            remove_global_provider(enrich, "anthropic", warnings);
            if let Some(providers) = providers_obj_mut(value) {
                providers.remove(&id);
            }
            continue;
        }
        if id == "copilot" && user_oauth {
            let trained = user
                .get("extra_headers")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let mut merged = trained;
            for (k, v) in crate::provider::COPILOT_DEFAULT_HEADERS {
                merged.insert(k.to_string(), Value::String(v.to_string()));
            }
            user.insert("extra_headers".to_string(), Value::Object(merged));
        }

        let skip = match id.as_str() {
            "vertexai" => {
                vars.get("VERTEXAI_PROJECT").is_none_or(|s| s.is_empty())
                    || vars.get("VERTEXAI_LOCATION").is_none_or(|s| s.is_empty())
            }
            "azure" => match resolve_template(vars, &endpoint) {
                Ok(resolved) if !resolved.is_empty() => {
                    user.insert("base_url".to_string(), Value::String(resolved));
                    false
                }
                _ => true,
            },
            "bedrock" | "bedrock-europe" => {
                api_key.is_empty() && !has_aws_credentials(vars, &enrich.home_dir)
            }
            "hyper" => {
                if vars.get("HYPER_API_KEY").is_some_and(|s| !s.is_empty()) {
                    user.insert(
                        "api_key".to_string(),
                        Value::String(vars["HYPER_API_KEY"].clone()),
                    );
                    false
                } else {
                    !matches!(resolve_template(vars, &api_key), Ok(v) if !v.is_empty())
                }
            }
            _ => {
                if user_oauth {
                    false
                } else {
                    !matches!(resolve_template(vars, &api_key), Ok(v) if !v.is_empty())
                }
            }
        };
        if skip {
            if user_exists {
                warnings.push(format!("Skipping provider {id} due to missing credentials"));
            }
            if let Some(providers) = providers_obj_mut(value) {
                providers.remove(&id);
            }
            continue;
        }
        if let Some(providers) = providers_obj_mut(value) {
            providers.insert(id, Value::Object(user));
        }
    }

    // Model discovery for custom providers (Go `discovery.go`).
    let discovered = resolve_discovered(value, &known_ids, vars, enrich, warnings);

    // Custom-provider loop.
    let custom_ids: Vec<String> = {
        let mut ids: Vec<String> = providers_obj(value)
            .map(|p| {
                p.keys()
                    .filter(|id| !known_ids.contains(id.as_str()))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        ids.sort();
        ids
    };
    for id in custom_ids {
        let entry = value["providers"][&id].clone();
        let mut pc = provider_obj_clone(&entry);
        pc.insert("id".to_string(), Value::String(id.clone()));
        if str_field(&entry, "name").is_empty() {
            pc.insert("name".to_string(), Value::String(id.clone()));
        }
        let mut ptype = normalize_provider_type(str_field(&entry, "type"));
        if ptype.is_empty() {
            ptype = "completions".to_string();
        }
        pc.insert("type".to_string(), Value::String(ptype.clone()));
        let type_ok = matches!(
            ptype.as_str(),
            "completions" | "responses" | "messages" | "hyper"
        ) || ENRICHER_TYPES.contains(&ptype.as_str());
        if !type_ok {
            warnings.push(format!(
                "Skipping custom provider due to unsupported provider type (provider {id})"
            ));
            remove_provider(value, &id);
            continue;
        }
        if entry.get("disable").and_then(Value::as_bool) == Some(true) {
            remove_provider(value, &id);
            continue;
        }
        let api_key_template = str_field(&entry, "api_key").to_string();
        if !matches!(resolve_template(vars, &api_key_template), Ok(v) if !v.is_empty()) {
            warnings.push(format!(
                "Provider is missing API key, this might be OK for local providers (provider {id})"
            ));
        }
        let base_template = str_field(&entry, "base_url").to_string();
        match resolve_template(vars, &base_template) {
            Ok(v) if !v.is_empty() => {}
            _ => {
                warnings.push(format!(
                    "Skipping custom provider due to missing API endpoint (provider {id})"
                ));
                remove_provider(value, &id);
                continue;
            }
        }
        if let Some(found) = discovered.get(&id) {
            let merged = merge_model_lists(
                entry
                    .get("models")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default(),
                found.clone(),
            );
            pc.insert("models".to_string(), Value::Array(merged));
        }
        let has_models = pc
            .get("models")
            .and_then(Value::as_array)
            .is_some_and(|m| !m.is_empty());
        if !has_models {
            warnings.push(format!(
                "Skipping custom provider because the provider has no models (provider {id})"
            ));
            remove_provider(value, &id);
            continue;
        }
        let raw_headers = string_map_value(&entry, "extra_headers");
        let resolved_headers = resolve_headers(vars, &id, &raw_headers)?;
        pc.remove("extra_params");
        if resolved_headers.is_empty() {
            pc.remove("extra_headers");
        } else {
            pc.insert("extra_headers".to_string(), Value::Object(resolved_headers));
        }
        if let Some(providers) = providers_obj_mut(value) {
            providers.insert(id, Value::Object(pc));
        }
    }

    let remaining = providers_obj(value).map(|p| p.len()).unwrap_or(0);
    if remaining == 0 && disable_defaults {
        return Err(ConfigError::Validation(
            "failed to configure providers: default providers are disabled and there are no custom providers are configured"
                .to_string(),
        ));
    }
    Ok(())
}

fn providers_obj_mut(value: &mut Value) -> Option<&mut Map<String, Value>> {
    value.get_mut("providers").and_then(Value::as_object_mut)
}

fn remove_provider(value: &mut Value, id: &str) {
    if let Some(providers) = providers_obj_mut(value) {
        providers.remove(id);
    }
}

fn merge_model_lists(configured: Vec<Value>, discovered: Vec<Value>) -> Vec<Value> {
    let mut listed: HashSet<String> = HashSet::new();
    for m in &configured {
        if let Some(id) = m.get("id").and_then(Value::as_str) {
            listed.insert(id.to_string());
        }
    }
    let mut out = configured;
    for m in discovered {
        let id = m.get("id").and_then(Value::as_str).unwrap_or("");
        if !listed.contains(id) {
            out.push(m);
        }
    }
    out
}

// --- Discovery ---------------------------------------------------------------------

fn escape_path_segment(id: &str) -> String {
    let mut out = String::new();
    for b in id.bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn discovery_cache_path(enrich: &EnrichEnv, id: &str) -> PathBuf {
    enrich
        .cache_dir
        .join("discovered_models")
        .join(format!("{}.json", escape_path_segment(id)))
}

fn store_discovery_cache(
    enrich: &EnrichEnv,
    id: &str,
    base_url: &str,
    models: Option<&[Value]>,
    warnings: &mut Vec<String>,
) {
    let entry = serde_json::json!({
        "base_url": base_url,
        "models": models.map(|m| Value::Array(m.to_vec())).unwrap_or(Value::Null),
    });
    let bytes = serde_json::to_vec(&entry).unwrap_or_default();
    store_cache(&discovery_cache_path(enrich, id), &bytes, warnings);
}

fn resolve_discovered(
    value: &Value,
    known_ids: &HashSet<String>,
    vars: &HashMap<String, String>,
    enrich: &EnrichEnv,
    warnings: &mut Vec<String>,
) -> HashMap<String, Vec<Value>> {
    let mut found: HashMap<String, Vec<Value>> = HashMap::new();
    let Some(providers) = providers_obj(value) else {
        return found;
    };
    for (id, entry) in providers.iter() {
        if known_ids.contains(id) {
            continue;
        }
        if entry.get("disable").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let raw_base = str_field(entry, "base_url");
        if raw_base.is_empty() {
            continue;
        }
        let has_models = entry
            .get("models")
            .and_then(Value::as_array)
            .is_some_and(|m| !m.is_empty());
        let wanted = match entry.get("discover_models").and_then(Value::as_bool) {
            Some(flag) => flag,
            None => !has_models,
        };
        if !wanted {
            continue;
        }
        // Cache first (entry keyed by the raw, unresolved base_url).
        let cache_path = discovery_cache_path(enrich, id);
        if let Ok(bytes) = std::fs::read(&cache_path)
            && let Ok(entry_json) = serde_json::from_slice::<Value>(&bytes)
            && entry_json.get("base_url").and_then(Value::as_str) == Some(raw_base)
        {
            let models = entry_json
                .get("models")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            found.insert(id.clone(), models);
            continue;
        }
        if !enrich.allow_network {
            store_discovery_cache(enrich, id, raw_base, None, warnings);
            continue;
        }
        match probe_discovered(entry, vars, enrich) {
            Some(models) if !models.is_empty() => {
                store_discovery_cache(enrich, id, raw_base, Some(&models), warnings);
                found.insert(id.clone(), models);
            }
            _ => {
                store_discovery_cache(enrich, id, raw_base, None, warnings);
            }
        }
    }
    found
}

fn probe_discovered(
    entry: &Value,
    vars: &HashMap<String, String>,
    enrich: &EnrichEnv,
) -> Option<Vec<Value>> {
    let raw_base = str_field(entry, "base_url");
    let base = resolve_template(vars, raw_base).ok()?;
    if base.is_empty() {
        return None;
    }
    let url = format!("{}/models", base.trim_end_matches('/'));
    let key = resolve_template(vars, str_field(entry, "api_key")).unwrap_or_default();
    let mut headers: Vec<(String, String)> = Vec::new();
    if !key.is_empty() {
        headers.push(("Authorization".into(), format!("Bearer {key}")));
    }
    for (k, v) in string_map_value(entry, "extra_headers") {
        if let Ok(resolved) = resolve_template(vars, v.as_str().unwrap_or(""))
            && !resolved.is_empty()
        {
            headers.push((k, resolved));
        }
    }
    let (status, bytes) = http_get_threaded(&url, &headers, enrich.discovery_timeout)?;
    if !(200..300).contains(&status) {
        return None;
    }
    let body: Value = serde_json::from_slice(&bytes).ok()?;
    let data = body.get("data").and_then(Value::as_array)?;
    let existing: Vec<Value> = entry
        .get("models")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut existing_ids: HashSet<String> = HashSet::new();
    for m in &existing {
        if let Some(mid) = m.get("id").and_then(Value::as_str) {
            existing_ids.insert(mid.to_string());
        }
    }
    let mut out = existing;
    for discovered_entry in data {
        if !discovered_entry.is_object() {
            return None;
        }
        let mid = discovered_entry
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("");
        if existing_ids.contains(mid) {
            continue;
        }
        out.push(discovered_model(discovered_entry, entry));
    }
    Some(out)
}

fn entry_context_window(entry: &Value) -> i64 {
    for key in [
        "context_window",
        "context_length",
        "max_context_length",
        "max_context_tokens",
    ] {
        if let Some(n) = entry.get(key).and_then(Value::as_i64)
            && n > 0
        {
            return n;
        }
    }
    match entry.get("metadata") {
        Some(meta) => entry_context_window(meta),
        None => 0,
    }
}

fn entry_vision_flag(entry: &Value) -> Option<bool> {
    if let Some(v) = entry.get("vision").and_then(Value::as_bool) {
        return Some(v);
    }
    match entry.get("metadata") {
        Some(meta) => entry_vision_flag(meta),
        None => None,
    }
}

fn entry_modalities(entry: &Value) -> Vec<String> {
    if let Some(list) = entry.get("input_modalities").and_then(Value::as_array) {
        return list
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
    }
    if let Some(list) = entry
        .get("modalities")
        .and_then(|m| m.get("input"))
        .and_then(Value::as_array)
    {
        return list
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
    }
    match entry.get("metadata") {
        Some(meta) => entry_modalities(meta),
        None => Vec::new(),
    }
}

fn entry_display_name(entry: &Value) -> String {
    for key in ["name", "display_name"] {
        if let Some(s) = entry.get(key).and_then(Value::as_str)
            && !s.is_empty()
        {
            return s.to_string();
        }
    }
    match entry.get("metadata") {
        Some(meta) => entry_display_name(meta),
        None => String::new(),
    }
}

fn discovered_model(entry: &Value, provider: &Value) -> Value {
    let id = entry.get("id").and_then(Value::as_str).unwrap_or("");
    let name = {
        let reported = entry_display_name(entry);
        if !reported.is_empty() {
            reported
        } else {
            id.to_string()
        }
    };
    let mut vision = false;
    let mut audio = false;
    if let Some(flag) = entry_vision_flag(entry) {
        vision = flag;
    } else {
        for modality in entry_modalities(entry) {
            if modality == "image" {
                vision = true;
            }
            if modality == "audio" {
                audio = true;
            }
        }
    }
    if let Some(caps) = provider.get("default_capabilities") {
        if let Some(v) = caps.get("vision").and_then(Value::as_bool) {
            vision = v;
        }
        if let Some(v) = caps.get("audio").and_then(Value::as_bool) {
            audio = v;
        }
    }
    serde_json::json!({
        "id": id,
        "name": name,
        "pricing": {"input": 0, "output": 0},
        "context_window": entry_context_window(entry),
        "default_max_tokens": 0,
        "reasoning": {"thinking": ""},
        "capabilities": {"vision": vision, "audio": audio}
    })
}

// --- Model selection ---------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct Sel {
    provider: String,
    model: String,
    effort: String,
    think: bool,
    max_tokens: i64,
    temperature: Option<Value>,
    top_p: Option<Value>,
    top_k: Option<Value>,
    frequency_penalty: Option<Value>,
    presence_penalty: Option<Value>,
    provider_options: Option<Value>,
}

fn parse_sel(value: &Value) -> Sel {
    Sel {
        provider: str_field(value, "provider").to_string(),
        model: str_field(value, "model").to_string(),
        effort: str_field(value, "reasoning_effort").to_string(),
        think: value.get("think").and_then(Value::as_bool).unwrap_or(false),
        max_tokens: value.get("max_tokens").and_then(Value::as_i64).unwrap_or(0),
        temperature: value.get("temperature").cloned().filter(|v| !v.is_null()),
        top_p: value.get("top_p").cloned().filter(|v| !v.is_null()),
        top_k: value.get("top_k").cloned().filter(|v| !v.is_null()),
        frequency_penalty: value
            .get("frequency_penalty")
            .cloned()
            .filter(|v| !v.is_null()),
        presence_penalty: value
            .get("presence_penalty")
            .cloned()
            .filter(|v| !v.is_null()),
        provider_options: value
            .get("provider_options")
            .cloned()
            .filter(|v| !v.is_null()),
    }
}

fn sel_json(sel: &Sel) -> Value {
    let mut map: Map<String, Value> = Map::new();
    map.insert("model".to_string(), Value::String(sel.model.clone()));
    map.insert("provider".to_string(), Value::String(sel.provider.clone()));
    if !sel.effort.is_empty() {
        map.insert(
            "reasoning_effort".to_string(),
            Value::String(sel.effort.clone()),
        );
    }
    if sel.think {
        map.insert("think".to_string(), Value::Bool(true));
    }
    if sel.max_tokens != 0 {
        map.insert("max_tokens".to_string(), Value::from(sel.max_tokens));
    }
    if let Some(v) = &sel.temperature {
        map.insert("temperature".to_string(), v.clone());
    }
    if let Some(v) = &sel.top_p {
        map.insert("top_p".to_string(), v.clone());
    }
    if let Some(v) = &sel.top_k {
        map.insert("top_k".to_string(), v.clone());
    }
    if let Some(v) = &sel.frequency_penalty {
        map.insert("frequency_penalty".to_string(), v.clone());
    }
    if let Some(v) = &sel.presence_penalty {
        map.insert("presence_penalty".to_string(), v.clone());
    }
    if let Some(v) = &sel.provider_options {
        map.insert("provider_options".to_string(), v.clone());
    }
    Value::Object(map)
}

fn get_model(providers: &Map<String, Value>, provider: &str, model: &str) -> Option<Value> {
    let entry = providers.get(provider)?;
    for key in ["models", "chatgpt_models", "grok_models"] {
        if let Some(list) = entry.get(key).and_then(Value::as_array) {
            for candidate in list {
                if candidate.get("id").and_then(Value::as_str) == Some(model) {
                    return Some(candidate.clone());
                }
            }
        }
    }
    None
}

fn model_id(model: &Value) -> String {
    model
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn model_max_tokens(model: &Value) -> i64 {
    model
        .get("default_max_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

fn model_thinking(model: &Value) -> String {
    model
        .get("reasoning")
        .and_then(|r| r.get("thinking"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn model_effort_levels(model: &Value) -> Vec<String> {
    model
        .get("reasoning")
        .and_then(|r| r.get("effort_levels"))
        .and_then(Value::as_array)
        .map(|list| {
            list.iter()
                .filter_map(|level| {
                    level
                        .get("value")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn model_default_effort(model: &Value) -> String {
    model
        .get("reasoning")
        .and_then(|r| r.get("default_effort_level"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn default_selection(
    catalog: &[Value],
    providers: &Map<String, Value>,
) -> Result<(Sel, Sel), String> {
    let disabled = |entry: &Value| entry.get("disable").and_then(Value::as_bool) == Some(true);
    for entry in catalog {
        let id = str_field(entry, "id");
        if id.is_empty() {
            continue;
        }
        let Some(pc) = providers.get(id) else {
            continue;
        };
        if disabled(pc) {
            continue;
        }
        let pick = |default_id: &str, kind: &str| -> Result<(String, i64, String), String> {
            if let Some(model) = get_model(providers, id, default_id) {
                return Ok((
                    model_id(&model),
                    model_max_tokens(&model),
                    model_default_effort(&model),
                ));
            }
            let first = pc
                .get("models")
                .and_then(Value::as_array)
                .and_then(|m| m.first());
            match first {
                Some(model) if model.is_object() => Ok((
                    model_id(model),
                    model_max_tokens(model),
                    model_default_effort(model),
                )),
                _ => Err(format!(
                    "default {kind} model {default_id} not found for provider {id}"
                )),
            }
        };
        let (large_model, large_tokens, large_effort) =
            pick(str_field(entry, "default_large_model_id"), "large")?;
        let (small_model, small_tokens, small_effort) =
            pick(str_field(entry, "default_small_model_id"), "small")?;
        return Ok((
            Sel {
                provider: id.to_string(),
                model: large_model,
                max_tokens: large_tokens,
                effort: large_effort,
                ..Default::default()
            },
            Sel {
                provider: id.to_string(),
                model: small_model,
                max_tokens: small_tokens,
                effort: small_effort,
                ..Default::default()
            },
        ));
    }
    let mut enabled: Vec<(&String, &Value)> = providers
        .iter()
        .filter(|(_, entry)| !disabled(entry))
        .collect();
    enabled.sort_by(|a, b| a.0.cmp(b.0));
    let Some((id, pc)) = enabled.first() else {
        return Err("no providers configured, please configure at least one provider".to_string());
    };
    let first = pc
        .get("models")
        .and_then(Value::as_array)
        .and_then(|m| m.first());
    let Some(first) = first.filter(|m| m.is_object()) else {
        return Err(format!("provider {id} has no models configured"));
    };
    let sel = Sel {
        provider: id.to_string(),
        model: model_id(first),
        max_tokens: model_max_tokens(first),
        ..Default::default()
    };
    Ok((sel.clone(), sel))
}

fn apply_selection(
    def: &Sel,
    sel: &Sel,
    providers: &Map<String, Value>,
    warnings: &mut Vec<String>,
) -> (Sel, bool) {
    let mut out = def.clone();
    if !sel.model.is_empty() {
        out.model = sel.model.clone();
    }
    if !sel.provider.is_empty() {
        out.provider = sel.provider.clone();
    }
    let Some(model) = get_model(providers, &out.provider, &out.model) else {
        return (def.clone(), true);
    };
    out.max_tokens = model_max_tokens(&model);
    if sel.max_tokens > 0 {
        out.max_tokens = sel.max_tokens;
    }
    out.effort = String::new();
    out.think = false;
    let thinking = model_thinking(&model);
    let can_reason = !thinking.is_empty() && thinking != "never";
    if can_reason {
        let levels = model_effort_levels(&model);
        if !levels.is_empty() {
            let declared_default = model_default_effort(&model);
            out.effort = if levels.contains(&declared_default) {
                declared_default
            } else {
                levels[0].clone()
            };
            if levels.contains(&sel.effort) {
                out.effort = sel.effort.clone();
            }
        }
        out.think = sel.think;
    } else if sel.think || !sel.effort.is_empty() {
        warnings.push(format!(
            "Ignoring reasoning options for a model that does not declare reasoning support (provider {}, model {})",
            out.provider, out.model
        ));
    }
    out.temperature = sel.temperature.clone();
    out.top_p = sel.top_p.clone();
    out.top_k = sel.top_k.clone();
    out.frequency_penalty = sel.frequency_penalty.clone();
    out.presence_penalty = sel.presence_penalty.clone();
    out.provider_options = sel.provider_options.clone();
    (out, false)
}

fn resolve_selected_models(
    value: &mut Value,
    catalog: &[Value],
    enrich: &EnrichEnv,
    warnings: &mut Vec<String>,
    persist_fallbacks: bool,
) -> Result<(), ConfigError> {
    let providers = providers_obj(value).cloned().unwrap_or_default();
    let (default_large, default_small) = default_selection(catalog, &providers).map_err(|e| {
        ConfigError::Validation(format!(
            "failed to configure selected models: failed to select default models: {e}"
        ))
    })?;
    let configured = |kind: &str| -> Option<Sel> {
        value
            .get("models")
            .and_then(|m| m.get(kind))
            .filter(|v| v.is_object())
            .map(parse_sel)
    };
    let (large, large_fallback) = match configured("large") {
        Some(sel) => apply_selection(&default_large, &sel, &providers, warnings),
        None => (default_large.clone(), false),
    };
    let small_configured = configured("small");
    let (small, small_fallback) = match &small_configured {
        Some(sel) => apply_selection(&default_small, sel, &providers, warnings),
        None => (default_small.clone(), false),
    };
    let small = if small_configured.is_none()
        && !catalog
            .iter()
            .any(|entry| str_field(entry, "id") == small.provider)
    {
        warnings.push(format!(
            "Using large model as small model for unknown provider (provider {})",
            large.provider
        ));
        large.clone()
    } else {
        small
    };

    {
        let root = obj_mut(value).expect("config root object");
        let models = root
            .entry("models".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !models.is_object() {
            *models = Value::Object(Map::new());
        }
        let mmap = models.as_object_mut().expect("models object ensured");
        mmap.insert("large".to_string(), sel_json(&large));
        mmap.insert("small".to_string(), sel_json(&small));
    }

    // Go persists fallback corrections only in `Load`
    // (load.go:375-388), never in `ReloadFromDisk`
    // (store.go:1547-1554): watcher reloads pass false and converge
    // in memory without rewriting the stored fallback.
    if persist_fallbacks && large_fallback {
        persist_preferred_model(value, enrich, "large", &large).map_err(|e| {
            ConfigError::Validation(format!("failed to update preferred large model: {e}"))
        })?;
    }
    if persist_fallbacks && small_fallback {
        persist_preferred_model(value, enrich, "small", &small).map_err(|e| {
            ConfigError::Validation(format!("failed to update preferred small model: {e}"))
        })?;
    }
    Ok(())
}

fn persist_preferred_model(
    value: &mut Value,
    enrich: &EnrichEnv,
    kind: &str,
    sel: &Sel,
) -> Result<(), String> {
    crate::config_file::write_config_field(
        &enrich.global_data_path,
        &format!("models.{kind}"),
        &sel_json(sel),
    )
    .map_err(|e| e.to_string())?;
    // Recents (Go `nextRecentModels` via `updatePreferredModelFields`).
    if sel.provider.is_empty() || sel.model.is_empty() {
        return Ok(());
    }
    let current: Vec<Value> = value
        .get("recent_models")
        .and_then(|r| r.get(kind))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let entry = serde_json::json!({"model": sel.model, "provider": sel.provider});
    let mut updated = vec![entry];
    for existing in &current {
        let same = existing.get("provider").and_then(Value::as_str) == Some(sel.provider.as_str())
            && existing.get("model").and_then(Value::as_str) == Some(sel.model.as_str());
        if !same {
            updated.push(existing.clone());
        }
    }
    updated.truncate(5);
    if updated != current {
        crate::config_file::write_config_field(
            &enrich.global_data_path,
            &format!("recent_models.{kind}"),
            &Value::Array(updated.clone()),
        )
        .map_err(|e| e.to_string())?;
        let root = obj_mut(value).expect("config root object");
        let recent = root
            .entry("recent_models".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !recent.is_object() {
            *recent = Value::Object(Map::new());
        }
        recent
            .as_object_mut()
            .expect("recent object ensured")
            .insert(kind.to_string(), Value::Array(updated));
    }
    Ok(())
}

// --- SetupAgents ---------------------------------------------------------------------

fn string_list_field(value: &Value, path: &[&str]) -> Vec<String> {
    let mut cur = value;
    for key in path {
        match cur.get(*key) {
            Some(next) => cur = next,
            None => return Vec::new(),
        }
    }
    match cur {
        Value::Array(list) => list
            .iter()
            .filter_map(|entry| {
                if entry.is_null() {
                    Some(String::new())
                } else {
                    entry.as_str().map(str::to_string)
                }
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn setup_agents(loaded: &mut LoadedConfig) {
    let context_paths = string_list_field(&loaded.value, &["options", "context_paths"]);
    let mut disabled = string_list_field(&loaded.value, &["options", "disabled_tools"]);
    if opt_bool(&loaded.value, &["options", "disable_subagents"]) {
        disabled.push("subagent".to_string());
    }
    let allowed: Vec<String> = ALL_TOOL_NAMES
        .iter()
        .filter(|name| !disabled.iter().any(|d| d == *name))
        .map(|s| s.to_string())
        .collect();
    let task_tools: Vec<String> = allowed
        .iter()
        .filter(|t| ["glob", "grep", "read", "search", "shell"].contains(&t.as_str()))
        .cloned()
        .collect();
    let plan_tools: Vec<String> = allowed
        .iter()
        .filter(|t| {
            ["subagent", "glob", "grep", "question", "read", "search"].contains(&t.as_str())
        })
        .cloned()
        .collect();

    use std::collections::BTreeMap;
    let builtin =
        |id: &str, name: &str, description: &str, tools: Vec<String>| crate::proto::AgentDef {
            id: id.to_string(),
            name: name.to_string(),
            description: description.to_string(),
            disabled: false,
            model: "large".to_string(),
            allowed_tools: tools,
            allowed_mcp: BTreeMap::new(),
            context_paths: context_paths.clone(),
        };
    let mut agents: BTreeMap<String, crate::proto::AgentDef> = BTreeMap::new();
    agents.insert(
        "coder".to_string(),
        builtin(
            "coder",
            "Coder",
            "An agent that helps with executing coding tasks.",
            allowed.clone(),
        ),
    );
    agents.insert(
        "task".to_string(),
        builtin(
            "task",
            "Task",
            "An agent that helps with searching for context and finding implementation details.",
            task_tools,
        ),
    );
    agents.insert(
        "plan".to_string(),
        builtin(
            "plan",
            "Plan",
            "An agent that performs deep analysis and prepares implementation plans without modifying files.",
            plan_tools,
        ),
    );

    // Custom-agent merge against the builtins (Go `mergeCustomAgents`).
    let builtins_value = {
        let mut map: Map<String, Value> = Map::new();
        for (id, def) in &agents {
            let mut entry: Map<String, Value> = Map::new();
            entry.insert(
                "allowed_tools".to_string(),
                Value::Array(
                    def.allowed_tools
                        .iter()
                        .map(|t| Value::String(t.clone()))
                        .collect(),
                ),
            );
            entry.insert(
                "context_paths".to_string(),
                Value::Array(
                    def.context_paths
                        .iter()
                        .map(|t| Value::String(t.clone()))
                        .collect(),
                ),
            );
            if id == "task" || id == "plan" {
                entry.insert("allowed_mcp".to_string(), Value::Object(Map::new()));
            }
            map.insert(id.clone(), Value::Object(entry));
        }
        Value::Object(map)
    };
    let dirs: Vec<PathBuf> = string_list_field(&loaded.value, &["options", "agents_paths"])
        .iter()
        .map(PathBuf::from)
        .collect();
    let outcome = crate::agents::discover(&dirs, Some(&builtins_value));
    for error in &outcome.errors {
        loaded.warnings.push(format!(
            "Skipping custom agent file {}: {}",
            error.path.display(),
            error.message
        ));
    }
    for eff in outcome.agents {
        let mut allowed_mcp: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if let Some(Value::Object(map)) = &eff.allowed_mcp {
            for (server, tools) in map {
                let list = tools
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default();
                allowed_mcp.insert(server.clone(), list);
            }
        }
        agents.insert(
            eff.id.clone(),
            crate::proto::AgentDef {
                id: eff.id.clone(),
                name: eff.name.clone(),
                description: eff.description.clone(),
                disabled: false,
                model: "large".to_string(),
                allowed_tools: eff.allowed_tools.clone().unwrap_or_default(),
                allowed_mcp,
                context_paths: eff.context_paths.clone(),
            },
        );
    }
    loaded.agents = Some(agents);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    const TESTAI_CATALOG: &str = r#"[{
        "name": "Test AI", "id": "testai",
        "api_key": "$TESTAI_API_KEY",
        "api_endpoint": "https://api.testai.example/v1",
        "type": "responses",
        "default_large_model_id": "test-large",
        "default_small_model_id": "test-small",
        "default_headers": {"X-Base": "yes"},
        "models": [
            {"id": "test-large", "name": "Test Large",
             "pricing": {"input": 1, "output": 2},
             "context_window": 200000, "default_max_tokens": 4096,
             "reasoning": {"thinking": "toggleable",
                 "effort_levels": [{"value": "high", "display": "High"}],
                 "default_effort_level": "high"},
             "capabilities": {"vision": true, "audio": false}},
            {"id": "test-small", "name": "Test Small",
             "pricing": {"input": 0.5, "output": 1},
             "context_window": 100000, "default_max_tokens": 2048,
             "reasoning": {"thinking": "never"},
             "capabilities": {"vision": false, "audio": false}}
        ]
    }]"#;

    struct Fx {
        root: PathBuf,
        working: PathBuf,
        discovery: DiscoveryEnv,
    }

    impl Fx {
        fn data(&self) -> PathBuf {
            self.root.join("data").join("crush.json")
        }
        fn cache(&self, name: &str) -> PathBuf {
            self.root.join("data").join(name)
        }
        fn write(&self, path: &Path, content: &str) {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("fixture dir");
            }
            std::fs::write(path, content).expect("write fixture");
        }
        fn enrich_env(&self, vars: &[(&str, &str)], allow_network: bool) -> EnrichEnv {
            EnrichEnv {
                vars: vars
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                catalog_url: None,
                hyper_url: None,
                cache_dir: self.data().parent().expect("data parent").to_path_buf(),
                global_data_path: self.data(),
                home_dir: self.discovery.home_dir.clone(),
                allow_network,
                catalog_timeout: Duration::from_secs(5),
                discovery_timeout: Duration::from_secs(3),
            }
        }
        fn load(&self, vars: &[(&str, &str)]) -> Result<LoadedConfig, ConfigError> {
            self.load_pins(vars, &HashMap::new(), true)
        }
        fn load_pins(
            &self,
            vars: &[(&str, &str)],
            pins: &HashMap<String, Value>,
            persist: bool,
        ) -> Result<LoadedConfig, ConfigError> {
            load_workspace_config_enriched(
                &self.working,
                Path::new(""),
                &self.discovery,
                &self.enrich_env(vars, false),
                pins,
                persist,
            )
        }
    }

    fn fixture(tag: &str) -> Fx {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let root =
            std::env::temp_dir().join(format!("crush-sup-enrich-{}-{tag}-{n}", std::process::id()));
        let working = root.join("project");
        std::fs::create_dir_all(&working).expect("working dir");
        let home = root.join("home");
        Fx {
            discovery: DiscoveryEnv {
                system_config: Some(root.join("system").join("crush.json")),
                global_config: root.join("user").join("crush.json"),
                global_data: root.join("data").join("crush.json"),
                home_dir: home.clone(),
                config_home: home.join(".config"),
                data_dir_env: None,
                disable_provider_auto_update_env: None,
                disable_default_providers_env: None,
                skills_dir_env: None,
                agents_dir_env: None,
                term_program: None,
            },
            root,
            working,
        }
    }

    fn provider<'a>(loaded: &'a LoadedConfig, id: &str) -> &'a Value {
        &loaded.value["providers"][id]
    }

    /// One-shot loopback HTTP server: answers each request with the
    /// given status/body (any path), until dropped.
    struct MockServer {
        base: String,
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl MockServer {
        fn serve_delayed(status: u16, body: String, delay: Duration) -> Self {
            Self::serve_inner(status, body, delay)
        }

        fn serve(status: u16, body: String) -> Self {
            Self::serve_inner(status, body, Duration::ZERO)
        }

        fn serve_inner(status: u16, body: String, delay: Duration) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
            listener.set_nonblocking(true).expect("nonblocking");
            let base = format!("http://{}", listener.local_addr().expect("addr"));
            let stop = Arc::new(AtomicBool::new(false));
            let stop2 = stop.clone();
            let handle = std::thread::spawn(move || {
                while !stop2.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let mut buf = [0u8; 8192];
                            let _ = stream.read(&mut buf);
                            if delay > Duration::ZERO {
                                std::thread::sleep(delay);
                            }
                            let reason = if status == 200 { "OK" } else { "ERR" };
                            let resp = format!(
                                "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes());
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
            });
            MockServer {
                base,
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for MockServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    #[test]
    fn config_enrich_catalog_cache_hit_merges_and_selects_defaults() {
        let fx = fixture("cache-hit");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        let loaded = fx
            .load(&[("TESTAI_API_KEY", "sekrit")])
            .expect("enriched load");
        let p = provider(&loaded, "testai");
        assert_eq!(p["name"], json!("Test AI"));
        assert_eq!(p["type"], json!("responses"));
        assert_eq!(p["base_url"], json!("https://api.testai.example/v1"));
        // Template preserved, not resolved, in the snapshot (Go parity:
        // APIKeyTemplate is json:"-"; the wire api_key stays a template).
        assert_eq!(p["api_key"], json!("$TESTAI_API_KEY"));
        assert_eq!(p["extra_headers"]["X-Base"], json!("yes"));
        let ids: Vec<&str> = p["models"]
            .as_array()
            .expect("models array")
            .iter()
            .filter_map(|m| m["id"].as_str())
            .collect();
        assert_eq!(ids, vec!["test-large", "test-small"]);
        let large = &loaded.value["models"]["large"];
        assert_eq!(large["provider"], json!("testai"));
        assert_eq!(large["model"], json!("test-large"));
        assert_eq!(large["max_tokens"], json!(4096));
        assert_eq!(large["reasoning_effort"], json!("high"));
        let small = &loaded.value["models"]["small"];
        assert_eq!(small["model"], json!("test-small"));
        // Agents set up (configured).
        let agents = loaded.agents.expect("agents populated");
        assert!(agents.contains_key("coder"), "{agents:?}");
        assert!(agents.contains_key("task"));
        assert!(agents.contains_key("plan"));
    }

    #[test]
    fn config_enrich_catalog_miss_offline_uses_embedded_and_hyper() {
        let fx = fixture("embedded");
        // No cache file, no network: embedded catalog answers.
        let loaded = fx
            .load(&[
                ("ANTHROPIC_API_KEY", "sk-ant"),
                ("HYPER_API_KEY", "hyper-key"),
            ])
            .expect("offline embedded load");
        let anthropic = provider(&loaded, "anthropic");
        assert_eq!(anthropic["name"], json!("Anthropic"));
        assert_eq!(anthropic["type"], json!("messages"));
        assert!(!anthropic["models"].as_array().expect("models").is_empty());
        let hyper = provider(&loaded, "hyper");
        assert_eq!(hyper["api_key"], json!("hyper-key"), "env key written back");
        // Hyper precedes catwalk in catalog order and is first configured.
        let large = &loaded.value["models"]["large"];
        assert_eq!(large["provider"], json!("hyper"));
        assert_eq!(large["model"], json!("prism"));
    }

    #[test]
    fn config_enrich_catalog_fetch_loopback_stores_cache() {
        let fx = fixture("fetch");
        let server = MockServer::serve(200, TESTAI_CATALOG.to_string());
        let mut env = fx.enrich_env(&[("TESTAI_API_KEY", "sekrit")], true);
        env.catalog_url = Some(server.base.clone());
        // Hyper fetch must not escape to the real network in tests.
        env.hyper_url = Some("http://127.0.0.1:1".to_string());
        let loaded = load_workspace_config_enriched(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &env,
            &HashMap::new(),
            true,
        )
        .expect("fetch load");
        assert_eq!(
            provider(&loaded, "testai")["base_url"],
            json!("https://api.testai.example/v1")
        );
        let cached = std::fs::read_to_string(fx.cache("providers.json"))
            .expect("cache file stored after fetch");
        assert!(cached.contains("testai"), "{cached}");
    }

    #[test]
    fn config_enrich_shell_resolution_headers_resolve_and_gate() {
        // Resolve: $VAR and ${VAR:-default} inside a custom header.
        let fx = fixture("hdr-ok");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://localhost:9/v1","api_key":"k","models":[{"id":"m1"}],"extra_headers":{"Authorization":"Bearer ${TOK:-none}","X-Lit":"$TOK"}}}}"#,
        );
        let loaded = fx.load(&[("TOK", "abc")]).expect("headers resolve");
        let headers = &provider(&loaded, "local")["extra_headers"];
        assert_eq!(headers["Authorization"], json!("Bearer abc"));
        assert_eq!(headers["X-Lit"], json!("abc"));

        // Gate: ${VAR:?msg} with unset var fails the whole load with the
        // Go header-resolution message shape.
        let fx = fixture("hdr-gate");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://localhost:9/v1","api_key":"k","models":[{"id":"m1"}],"extra_headers":{"Authorization":"Bearer ${MISSING_TOK:?need tok}"}}}}"#,
        );
        let err = fx.load(&[]).expect_err("header gate");
        let msg = err.to_string();
        assert!(
            msg.contains("resolving provider local header \"Authorization\""),
            "{msg}"
        );
        assert!(msg.contains("need tok"), "{msg}");

        // Gate: lone "$" is malformed (Go resolve.go contract).
        let fx = fixture("hdr-lone");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://localhost:9/v1","api_key":"k","models":[{"id":"m1"}],"extra_headers":{"X":"$"}}}}"#,
        );
        let err = fx.load(&[]).expect_err("lone $ gate");
        assert!(
            err.to_string().contains("resolving provider local header"),
            "{err}"
        );
    }

    #[test]
    fn config_enrich_credential_filtering_and_special_kinds() {
        // Catalog providers without resolvable keys are skipped; an oauth
        // token counts as a credential.
        let fx = fixture("creds");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        let loaded = fx.load(&[]).expect("no creds load");
        assert!(
            loaded.value["providers"].get("testai").is_none(),
            "keyless catalog provider skipped: {}",
            loaded.value["providers"]
        );
        // User oauth keeps the provider even without an api key.
        let fx = fixture("creds-oauth");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"testai":{"oauth":{"access_token":"tok"}}}}"#,
        );
        let loaded = fx.load(&[]).expect("oauth load");
        assert_eq!(provider(&loaded, "testai")["id"], json!("testai"));

        // Vertex without env is skipped; bedrock without AWS creds skipped,
        // with AWS_PROFILE kept.
        let fx = fixture("creds-special");
        fx.write(
            &fx.cache("providers.json"),
            r#"[
              {"name":"Vertex AI","id":"vertexai","type":"completions","default_large_model_id":"g1","default_small_model_id":"g1","models":[{"id":"g1"}]},
              {"name":"Bedrock","id":"bedrock","type":"completions","default_large_model_id":"b1","default_small_model_id":"b1","models":[{"id":"b1"}]}
            ]"#,
        );
        let loaded = fx.load(&[]).expect("special kinds load");
        assert!(loaded.value["providers"].get("vertexai").is_none());
        assert!(loaded.value["providers"].get("bedrock").is_none());
        let fx2_vars = [("AWS_PROFILE", "dev")];
        let loaded = fx.load(&fx2_vars).expect("bedrock with profile");
        assert_eq!(provider(&loaded, "bedrock")["id"], json!("bedrock"));
        assert!(loaded.value["providers"].get("vertexai").is_none());
    }

    #[test]
    fn config_enrich_custom_provider_warn_drop_matrix() {
        let fx = fixture("custom");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{
                "badtype":{"type":"carrier-pigeon","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}]},
                "disabled-one":{"type":"completions","base_url":"http://x/v1","api_key":"k","disable":true,"models":[{"id":"m"}]},
                "noendpoint":{"type":"completions","api_key":"k","models":[{"id":"m"}]},
                "nokey":{"type":"completions","base_url":"http://x/v1","models":[{"id":"m"}]},
                "legacy":{"type":"openai-compat","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}]},
                "ollama-one":{"type":"ollama","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}]}
            }}"#,
        );
        let loaded = fx.load(&[]).expect("custom matrix load");
        let providers = loaded.value["providers"].as_object().expect("providers");
        for dropped in ["badtype", "disabled-one", "noendpoint"] {
            assert!(!providers.contains_key(dropped), "{dropped} must drop");
        }
        // Missing api key only warns (local providers): kept.
        assert!(providers.contains_key("nokey"), "nokey kept: {providers:?}");
        // Legacy type normalized onto the v3 wire type.
        assert_eq!(providers["legacy"]["type"], json!("completions"));
        assert_eq!(
            providers["legacy"]["name"],
            json!("legacy"),
            "name defaults to id"
        );
        // Registered enricher types are accepted.
        assert!(providers.contains_key("ollama-one"));
        assert!(
            loaded.warnings.iter().any(|w| w.contains("badtype")),
            "{:?}",
            loaded.warnings
        );
    }

    #[test]
    fn config_enrich_discovery_loopback_merges_models_and_caches() {
        let fx = fixture("discovery");
        let server = MockServer::serve(
            200,
            r#"{"data":[{"id":"m1","context_window":123000,"input_modalities":["text","image"]},{"id":"m2"}]}"#
                .to_string(),
        );
        fx.write(
            &fx.working.join("crush.json"),
            &format!(
                r#"{{"providers":{{"local":{{"type":"completions","base_url":"{}/v1","api_key":"k"}}}}}}"#,
                server.base
            ),
        );
        let net_env = fx.enrich_env(&[], true);
        let loaded = load_workspace_config_enriched(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &net_env,
            &HashMap::new(),
            true,
        )
        .expect("discovery load");
        let models = provider(&loaded, "local")["models"]
            .as_array()
            .expect("discovered models");
        let ids: Vec<&str> = models.iter().filter_map(|m| m["id"].as_str()).collect();
        assert_eq!(ids, vec!["m1", "m2"], "{models:?}");
        assert_eq!(models[0]["context_window"], json!(123000));
        assert_eq!(models[0]["capabilities"]["vision"], json!(true));
        drop(server);
        // Cache hit: second load (offline) reuses discovered models.
        let loaded = fx.load(&[]).expect("cached discovery load");
        let ids: Vec<&str> = provider(&loaded, "local")["models"]
            .as_array()
            .expect("cached models")
            .iter()
            .filter_map(|m| m["id"].as_str())
            .collect();
        assert_eq!(ids, vec!["m1", "m2"]);
    }

    #[test]
    fn config_enrich_discovery_failure_drops_model_less_custom() {
        let fx = fixture("discovery-fail");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://127.0.0.1:1/v1","api_key":"k"}}}"#,
        );
        let loaded = fx.load(&[]).expect("load tolerates discovery failure");
        assert!(
            loaded.value["providers"].get("local").is_none(),
            "model-less custom dropped after failed discovery"
        );
    }

    #[test]
    fn config_enrich_disable_default_providers_gate_and_custom_only() {
        let fx = fixture("disable-defaults");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"disable_default_providers":true}}"#,
        );
        let err = fx
            .load(&[("TESTAI_API_KEY", "k")])
            .expect_err("zero-provider gate");
        assert_eq!(
            err.to_string(),
            "failed to configure providers: default providers are disabled and there are no custom providers are configured"
        );
        // With a valid custom provider the gate passes and no catalog
        // provider leaks in.
        let fx = fixture("disable-defaults-custom");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"disable_default_providers":true},"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}]}}}"#,
        );
        let loaded = fx
            .load(&[("TESTAI_API_KEY", "k")])
            .expect("custom-only load");
        assert!(loaded.value["providers"].get("local").is_some());
        assert!(loaded.value["providers"].get("testai").is_none());
    }

    #[test]
    fn config_enrich_model_fallback_persisted_to_global_data() {
        let fx = fixture("model-fallback");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.data(),
            r#"{"models":{"large":{"provider":"testai","model":"ghost"}}}"#,
        );
        let loaded = fx.load(&[("TESTAI_API_KEY", "k")]).expect("fallback load");
        let large = &loaded.value["models"]["large"];
        assert_eq!(
            large["model"],
            json!("test-large"),
            "ghost falls back to default"
        );
        // Persisted to the global data file (ScopeGlobal), with recents.
        let persisted: Value =
            serde_json::from_str(&std::fs::read_to_string(fx.data()).expect("global data"))
                .expect("persisted parses");
        assert_eq!(persisted["models"]["large"]["model"], json!("test-large"));
        assert_eq!(persisted["models"]["large"]["provider"], json!("testai"));
        assert_eq!(
            persisted["recent_models"]["large"][0]["model"],
            json!("test-large")
        );
    }

    #[test]
    fn config_enrich_custom_only_small_equals_large() {
        let fx = fixture("small-eq-large");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"only","default_max_tokens":99}]}}}"#,
        );
        let loaded = fx.load(&[]).expect("custom-only load");
        assert_eq!(loaded.value["models"]["large"]["model"], json!("only"));
        assert_eq!(
            loaded.value["models"]["small"]["model"],
            json!("only"),
            "unknown-provider small falls back to large"
        );
    }

    #[test]
    fn config_enrich_agents_setup_builtins_and_custom() {
        let fx = fixture("agents");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"disabled_tools":["question"]},"providers":{"testai":{"api_key":"k"}}}"#,
        );
        let agents_dir = fx.working.join(".crush").join("agents");
        fx.write(
            &agents_dir.join("reviewer.md"),
            "---\nname: reviewer\ndescription: Reviews code\nmode: subagent\n---\nBe thorough.\n",
        );
        fx.write(
            &agents_dir.join("coder.md"),
            "---\nname: coder\ndescription: Shadow attempt\n---\nNope.\n",
        );
        let loaded = fx.load(&[("TESTAI_API_KEY", "k")]).expect("agents load");
        let agents = loaded.agents.expect("agents populated");
        let coder = &agents["coder"];
        assert_eq!(coder.name, "Coder");
        assert_eq!(coder.model, "large");
        assert!(
            !coder.allowed_tools.iter().any(|t| t == "question"),
            "disabled_tools removed: {:?}",
            coder.allowed_tools
        );
        assert!(coder.allowed_tools.iter().any(|t| t == "read"));
        // task: read-only surface, no MCP map (empty in the wire def).
        let task = &agents["task"];
        assert!(task.allowed_tools.iter().any(|t| t == "read"));
        assert!(!task.allowed_tools.iter().any(|t| t == "edit"));
        assert!(task.allowed_mcp.is_empty());
        // Custom subagent inherits task tools; reserved id skipped.
        let reviewer = agents.get("reviewer").expect("custom agent merged");
        assert_eq!(reviewer.description, "Reviews code");
        assert!(reviewer.allowed_tools.iter().any(|t| t == "read"));
        assert!(!reviewer.allowed_tools.iter().any(|t| t == "edit"));
    }

    #[test]
    fn config_enrich_sanitize_tool_aliases_warn_drop_and_typed_gate() {
        let fx = fixture("aliases");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}],
                "tool_aliases":{"mygrep":"grep","Bad Name":"read","same":"same","read":"grep"},
                "tool_param_aliases":{"mygrep":{"path":"pattern","x":"x","Bad Key":"y"},"ghost":{"a":"b"}}}}}"#,
        );
        let loaded = fx.load(&[]).expect("alias load");
        let aliases = &provider(&loaded, "local")["tool_aliases"];
        assert_eq!(aliases, &json!({"mygrep": "grep"}), "{aliases}");
        let params = &provider(&loaded, "local")["tool_param_aliases"];
        assert_eq!(params, &json!({"mygrep": {"path": "pattern"}}), "{params}");

        // Malformed (non-string) alias values gate as typed errors.
        let fx = fixture("aliases-typed");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}],"tool_aliases":{"a":5}}}}"#,
        );
        match fx.load(&[]) {
            Err(ConfigError::TypeMismatch { path, .. }) => {
                assert!(path.contains("tool_aliases"), "{path}");
            }
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
    }

    #[test]
    fn config_enrich_typed_gates_deep_fields() {
        let rows: Vec<(&str, &str)> = vec![
            ("hdr-type", r#"{"extra_headers":{"A":5}}"#),
            ("models-type", r#"{"models":"no"}"#),
            (
                "model-window-type",
                r#"{"models":[{"id":"m","context_window":"big"}]}"#,
            ),
            ("model-id-type", r#"{"models":[{"id":7}]}"#),
            ("discover-type", r#"{"discover_models":"yes"}"#),
            ("disable-flag-type", r#"{"disable":"yes"}"#),
        ];
        for (tag, fields) in rows {
            let fx = fixture(tag);
            let body = format!(
                r#"{{"providers":{{"local":{{"type":"completions","base_url":"http://x/v1","api_key":"k",{}}}}}}}"#,
                &fields[1..fields.len() - 1]
            );
            fx.write(&fx.working.join("crush.json"), &body);
            match fx.load(&[]) {
                Err(ConfigError::TypeMismatch { .. }) => {}
                other => panic!("{tag}: expected TypeMismatch, got {other:?}"),
            }
        }
        // Selection + env + options gates.
        let fx = fixture("sel-type");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"models":{"large":{"provider":"p","model":"m","max_tokens":"x"}}}"#,
        );
        assert!(matches!(
            fx.load(&[]),
            Err(ConfigError::TypeMismatch { .. })
        ));
        let fx = fixture("env-type");
        fx.write(&fx.working.join("crush.json"), r#"{"env":{"A":1}}"#);
        assert!(matches!(
            fx.load(&[]),
            Err(ConfigError::TypeMismatch { .. })
        ));
        let fx = fixture("opts-type");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"disable_subagents":"yes"}}"#,
        );
        assert!(matches!(
            fx.load(&[]),
            Err(ConfigError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn config_enrich_mcp_null_entry_survives_enrichment() {
        let fx = fixture("mcp-null");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"mcp":{"x":null},"providers":{"testai":{"api_key":"k"}}}"#,
        );
        let loaded = fx
            .load(&[("TESTAI_API_KEY", "k")])
            .expect("null mcp entry loads");
        assert_eq!(loaded.value["mcp"]["x"], Value::Null);
    }

    #[test]
    fn config_enrich_anthropic_oauth_provider_removed_and_unlinked() {
        let fx = fixture("anthropic-oauth");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"anthropic":{"oauth":{"access_token":"tok"}}}}"#,
        );
        fx.write(
            &fx.data(),
            r#"{"providers":{"anthropic":{"api_key":"k"},"otherkeep":{"api_key":"k2"}}}"#,
        );
        let loaded = fx
            .load(&[("ANTHROPIC_API_KEY", "sk")])
            .expect("anthropic oauth load");
        assert!(
            loaded.value["providers"].get("anthropic").is_none(),
            "anthropic dropped: {}",
            loaded.value["providers"]
        );
        let persisted: Value =
            serde_json::from_str(&std::fs::read_to_string(fx.data()).expect("global data"))
                .expect("persisted parses");
        assert!(
            persisted["providers"].get("anthropic").is_none(),
            "unlinked from global data file: {persisted}"
        );
    }

    #[test]
    fn config_enrich_apply_env_feeds_resolution() {
        let fx = fixture("apply-env");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"env":{"MYTOK":"$BASE_TOK","BROKEN":"${NOPE:?nope}"},"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}],"extra_headers":{"Authorization":"Bearer $MYTOK"}}}}"#,
        );
        let loaded = fx
            .load(&[("BASE_TOK", "zzz")])
            .expect("env-fed resolution load");
        assert_eq!(
            provider(&loaded, "local")["extra_headers"]["Authorization"],
            json!("Bearer zzz")
        );
    }

    #[test]
    fn config_enrich_watch_tick_reloads_valid_and_keeps_last_good() {
        use crate::config_file::{ConfigWatchTick, config_watch_tick, fingerprint_paths};
        let fx = fixture("watch-tick");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        let cfg_path = fx.working.join("crush.json");
        fx.write(
            &cfg_path,
            r#"{"marker":"v1","providers":{"testai":{"api_key":"k"}}}"#,
        );
        let enrich = fx.enrich_env(&[("TESTAI_API_KEY", "k")], false);
        let loaded = load_workspace_config_enriched(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            true,
        )
        .expect("initial load");
        let paths = loaded.discovered_paths.clone();
        let mut fingerprint = fingerprint_paths(&paths);
        let (tick, next) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &fingerprint,
            &paths,
        );
        assert!(matches!(tick, ConfigWatchTick::Unchanged), "{tick:?}");
        fingerprint = next;

        // Valid edit hot-reloads.
        std::fs::write(
            &cfg_path,
            r#"{"marker":"v2","providers":{"testai":{"api_key":"k"}}}"#,
        )
        .expect("edit v2");
        let (tick, next) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &fingerprint,
            &paths,
        );
        match tick {
            ConfigWatchTick::Reloaded(reloaded) => {
                assert_eq!(reloaded.value["marker"], json!("v2"));
            }
            other => panic!("expected reload, got {other:?}"),
        }
        fingerprint = next;

        // Invalid edit keeps last-good, and adopts the fingerprint so the
        // next poll does not hot-loop on the same broken file.
        std::fs::write(&cfg_path, "{not json").expect("break file");
        let (tick, next) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &fingerprint,
            &paths,
        );
        match &tick {
            ConfigWatchTick::KeptLastGood(msg) => {
                assert!(msg.contains("invalid JSON"), "{msg}");
            }
            other => panic!("expected kept-last-good, got {other:?}"),
        }
        let (tick2, _) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &next,
            &paths,
        );
        assert!(
            matches!(tick2, ConfigWatchTick::Unchanged),
            "broken file must not hot-loop: {tick2:?}"
        );
    }

    #[test]
    fn config_enrich_workspace_deep_type_error_keeps_prior() {
        // I1: a deep TypeMismatch confined to the workspace file
        // (`<data_dir>/crush.json`) keeps the pre-workspace config with
        // a warning (Go load.go:274-282 ignores the failed
        // loadFromBytes), instead of gating the whole enriched load.
        let fx = fixture("ws-deep-gate");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"marker":"project","providers":{"testai":{"api_key":"k"}}}"#,
        );
        fx.write(
            &fx.working.join(".crush").join("crush.json"),
            r#"{"marker":"workspace","providers":{"x":{"models":[{"id":7}]}}}"#,
        );
        let loaded = fx
            .load(&[("TESTAI_API_KEY", "k")])
            .expect("workspace deep type error keeps prior config");
        assert_eq!(loaded.value["marker"], json!("project"));
        assert!(
            loaded
                .warnings
                .iter()
                .any(|w| w.contains("ignoring workspace config")),
            "{:?}",
            loaded.warnings
        );

        // Main-file deep type errors still hard-fail (unmarshal gate).
        let fx = fixture("main-deep-gate");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"x":{"models":[{"id":7}]}}}"#,
        );
        match fx.load(&[]) {
            Err(ConfigError::TypeMismatch { path, .. }) => {
                assert!(path.contains("providers.x.models"), "{path}");
            }
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
    }

    #[test]
    fn config_enrich_pinned_ghost_model_falls_back_no_ghost() {
        // I2 pure level: pins overlay pre-resolution, so an unknown
        // pinned model validates to the resolved default.
        let fx = fixture("pin-ghost");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        let pins: HashMap<String, Value> = [(
            "large".to_string(),
            json!({"provider": "testai", "model": "ghost"}),
        )]
        .into_iter()
        .collect();
        let loaded = fx
            .load_pins(&[("TESTAI_API_KEY", "k")], &pins, true)
            .expect("pinned reload");
        assert_eq!(
            loaded.value["models"]["large"]["model"],
            json!("test-large"),
            "ghost pin falls back to default, none survives"
        );
    }

    #[test]
    fn config_enrich_fallback_not_persisted_on_reload() {
        // I6: initial load persists fallback corrections (Go Load);
        // reloads (persist=false, the watcher path) resolve the same
        // fallback in memory but never rewrite the stored file.
        let fx = fixture("no-persist-reload");
        fx.write(&fx.cache("providers.json"), TESTAI_CATALOG);
        fx.write(
            &fx.data(),
            r#"{"models":{"large":{"provider":"testai","model":"ghost"}}}"#,
        );
        let vars = [("TESTAI_API_KEY", "k")];
        let first = fx
            .load_pins(&vars, &HashMap::new(), true)
            .expect("initial load persists");
        assert_eq!(first.value["models"]["large"]["model"], json!("test-large"));
        let stored_before = std::fs::read(fx.data()).expect("stored fallback");
        // Change the catalog default: ghost resurfaces via the persisted
        // selection only if the catalog loses test-large — simpler: point
        // the persisted selection back at an unknown model by rewriting
        // the *project* selection, then reload with persist=false.
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"models":{"large":{"provider":"testai","model":"also-ghost"}}}"#,
        );
        let reloaded = fx
            .load_pins(&vars, &HashMap::new(), false)
            .expect("reload resolves fallback in memory");
        assert_eq!(
            reloaded.value["models"]["large"]["model"],
            json!("test-large")
        );
        let stored_after = std::fs::read(fx.data()).expect("stored fallback after reload");
        assert_eq!(
            stored_after, stored_before,
            "reload must not rewrite the stored fallback (Go ReloadFromDisk parity)"
        );
    }

    #[test]
    fn config_enrich_workspace_semantic_header_error_gates() {
        // I1 mapping: header-resolution failures are post-merge
        // configureProviders gates in Go (load.go:355), not
        // loadFromBytes errors — a workspace file introducing one
        // passes the trial, then gates the whole enriched load.
        let fx = fixture("ws-header-gate");
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        fx.write(
            &fx.working.join(".crush").join("crush.json"),
            r#"{"providers":{"local":{"type":"completions","base_url":"http://x/v1","api_key":"k","models":[{"id":"m"}],"extra_headers":{"Authorization":"Bearer ${MISSING_TOK:?need tok}"}}}}"#,
        );
        let err = fx.load(&[]).expect_err("workspace header gate");
        let msg = err.to_string();
        assert!(
            msg.contains("resolving provider local header \"Authorization\""),
            "{msg}"
        );
    }

    #[test]
    fn config_enrich_watch_tick_mid_load_write_not_lost() {
        // I1 regression (watcher × login seam): a login-shaped write
        // landing DURING a slow enriched reload (900ms discovery
        // probe) must be picked up by the next tick — the returned
        // fingerprint must be the pre-load one when drift is
        // detected, not the post-load one that absorbs the write.
        use crate::config_file::{
            ConfigWatchTick, config_watch_tick, fingerprint_paths, write_config_field,
        };
        let fx = fixture("watch-drift");
        let server = MockServer::serve_delayed(
            200,
            r#"{"data":[{"id":"m1"}]}"#.to_string(),
            Duration::from_millis(900),
        );
        let cfg_path = fx.working.join("crush.json");
        fx.write(&cfg_path, r#"{"marker":"v1"}"#);
        let mut enrich = fx.enrich_env(&[], true);
        enrich.catalog_url = Some("http://127.0.0.1:1".to_string());
        enrich.hyper_url = Some("http://127.0.0.1:1".to_string());
        enrich.discovery_timeout = Duration::from_secs(5);
        let loaded = load_workspace_config_enriched(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            false,
        )
        .expect("initial load");
        let paths = loaded.discovered_paths.clone();
        let fingerprint = fingerprint_paths(&paths);

        // Edit triggering the slow reload: custom provider whose
        // models come from the delayed loopback probe (cache miss).
        fx.write(
            &cfg_path,
            &format!(
                r#"{{"marker":"v2","providers":{{"local":{{"type":"completions","base_url":"{}/v1","api_key":"k"}}}}}}"#,
                server.base
            ),
        );
        let tick_thread = {
            let working = fx.working.clone();
            let discovery = fx.discovery.clone();
            let enrich = enrich.clone();
            let prev = fingerprint.clone();
            let tick_paths = paths.clone();
            std::thread::spawn(move || {
                config_watch_tick(
                    &working,
                    Path::new(""),
                    &discovery,
                    &enrich,
                    &HashMap::new(),
                    &prev,
                    &tick_paths,
                )
            })
        };
        // While the probe sleeps, a login-shaped write lands.
        std::thread::sleep(Duration::from_millis(250));
        write_config_field(
            &cfg_path,
            "providers.local.api_key",
            &serde_json::json!("login-token"),
        )
        .expect("login-shaped write");
        let (tick1, fp1) = tick_thread.join().expect("tick thread");
        let loaded1 = match tick1 {
            ConfigWatchTick::Reloaded(loaded) => loaded,
            other => panic!("expected first reload, got {other:?}"),
        };
        assert_eq!(loaded1.value["marker"], json!("v2"));
        assert_eq!(
            loaded1.value["providers"]["local"]["api_key"],
            json!("k"),
            "first reload read pre-login state"
        );

        // The drifted write must NOT be absorbed: next tick reloads
        // and the snapshot reflects BOTH edits.
        let (tick2, fp2) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &fp1,
            &loaded1.discovered_paths,
        );
        let loaded2 = match tick2 {
            ConfigWatchTick::Reloaded(loaded) => loaded,
            other => panic!("mid-load write lost: expected drift reload, got {other:?}"),
        };
        assert_eq!(loaded2.value["marker"], json!("v2"));
        assert_eq!(
            loaded2.value["providers"]["local"]["api_key"],
            json!("login-token"),
            "second reload picks up the mid-load login write"
        );

        // Settled: no hot loop.
        let (tick3, _) = config_watch_tick(
            &fx.working,
            Path::new(""),
            &fx.discovery,
            &enrich,
            &HashMap::new(),
            &fp2,
            &loaded2.discovered_paths,
        );
        assert!(
            matches!(tick3, ConfigWatchTick::Unchanged),
            "settled watcher must not hot-loop: {tick3:?}"
        );
    }
}
