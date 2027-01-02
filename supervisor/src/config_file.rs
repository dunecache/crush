//! Rust `crush.json` loader core (step 1a): discovery, parse, merge,
//! validation, pure defaults, and atomic config writes.
//!
//! Ports the pure-local portion of Go's `config.Load`
//! (`internal/config/load.go`): `lookupConfigs` discovery minus
//! `crushrc`, `loadFromConfigPaths`/`anchorPromptPaths`, the
//! `jsons.Merge` merge semantics, `loadFromBytes` migration
//! (catwalk v2 model fields, notification fields in-memory),
//! `setDefaults` pure fields, the four load-gating validators
//! (`ValidateHooks`, `ValidatePrompts`, `ValidateCoreutils`,
//! `ValidateKeybindings`), the workspace-file merge, and
//! `internal/config/atomicwrite.go` atomic writes (0o600 for config
//! field writes, mirroring `ConfigStore.atomicWrite`).
//!
//! Enrichment (provider catalog, `configureProviders`, model
//! selection, `SetupAgents`) lives in `config_enrich.rs`; the file
//! watcher helpers are at the bottom of this module. The `crushrc`
//! evaluator is deliberately not ported: the Rust loader reads
//! `crush.json` only. `migrateDisableNotifications` file rewrites
//! are also excluded: this loader never writes during load (the
//! catwalk migration is in-memory only here).
//!
//! Concurrency note: config writes use atomic temp-file-plus-rename
//! (never torn files) but take **no cross-process lock** — Go's
//! store layer additionally holds an flock (`lockConfig`,
//! `store.go:315-337`) around its read-modify-write cycle. The
//! lost-update window is therefore mixed-mode only (a Go process
//! and the Rust supervisor writing the same file concurrently);
//! single-writer use is unaffected.

use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::config_sync::ConfigSnapshot;

/// Env-derived locations the loader reads. Tests construct this
/// directly so parallel tests never mutate process env; production
/// code uses [`DiscoveryEnv::from_process_env`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryEnv {
    /// System-wide config (`/etc/crush/crush.json` off Windows);
    /// `None` on Windows, mirroring Go's `systemConfigPath = ""`.
    pub system_config: Option<PathBuf>,
    /// User config path (`$XDG_CONFIG_HOME/crush/crush.json` or
    /// `CRUSH_GLOBAL_CONFIG/crush.json`).
    pub global_config: PathBuf,
    /// Global data config (`$XDG_DATA_HOME/crush/crush.json`,
    /// `CRUSH_GLOBAL_DATA/crush.json`, or
    /// `~/.local/share/crush/crush.json`).
    pub global_data: PathBuf,
    /// User home directory.
    pub home_dir: PathBuf,
    /// User config home (`$XDG_CONFIG_HOME` or `~/.config`).
    pub config_home: PathBuf,
    /// `CRUSH_DATA_DIR` when set and non-empty.
    pub data_dir_env: Option<String>,
    /// Raw `CRUSH_DISABLE_PROVIDER_AUTO_UPDATE` when present.
    pub disable_provider_auto_update_env: Option<String>,
    /// Raw `CRUSH_DISABLE_DEFAULT_PROVIDERS` when present.
    pub disable_default_providers_env: Option<String>,
    /// `CRUSH_SKILLS_DIR` when set and non-empty.
    pub skills_dir_env: Option<String>,
    /// `CRUSH_AGENTS_DIR` when set and non-empty.
    pub agents_dir_env: Option<String>,
    /// `TERM_PROGRAM` when set.
    pub term_program: Option<String>,
}

impl DiscoveryEnv {
    /// Builds the discovery environment from process env, mirroring
    /// Go's `GlobalConfig`/`GlobalConfigData`/`home.Config` resolution.
    pub fn from_process_env() -> Self {
        #[cfg(windows)]
        let system_config = None;
        #[cfg(not(windows))]
        let system_config = Some(PathBuf::from("/etc/crush/crush.json"));
        let home_dir = PathBuf::from(std::env::var("HOME").unwrap_or_default());
        let config_home = std::env::var("XDG_CONFIG_HOME")
            .ok()
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home_dir.join(".config"));
        let global_config = std::env::var("CRUSH_GLOBAL_CONFIG")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|d| PathBuf::from(d).join("crush.json"))
            .unwrap_or_else(|| config_home.join("crush").join("crush.json"));
        let global_data = if let Some(d) = std::env::var("CRUSH_GLOBAL_DATA")
            .ok()
            .filter(|v| !v.is_empty())
        {
            PathBuf::from(d).join("crush.json")
        } else if let Some(d) = std::env::var("XDG_DATA_HOME")
            .ok()
            .filter(|v| !v.is_empty())
        {
            PathBuf::from(d).join("crush").join("crush.json")
        } else {
            home_dir
                .join(".local")
                .join("share")
                .join("crush")
                .join("crush.json")
        };
        let non_empty = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        DiscoveryEnv {
            system_config,
            global_config,
            global_data,
            home_dir,
            config_home,
            data_dir_env: non_empty("CRUSH_DATA_DIR"),
            disable_provider_auto_update_env: std::env::var("CRUSH_DISABLE_PROVIDER_AUTO_UPDATE")
                .ok(),
            disable_default_providers_env: std::env::var("CRUSH_DISABLE_DEFAULT_PROVIDERS").ok(),
            skills_dir_env: non_empty("CRUSH_SKILLS_DIR"),
            agents_dir_env: non_empty("CRUSH_AGENTS_DIR"),
            term_program: std::env::var("TERM_PROGRAM").ok(),
        }
    }
}

/// A loader diagnostic. `Display` strings mirror the Go messages in
/// `internal/config/load.go` (the outer Go wrap
/// `failed to load config from paths %v:` is not reproduced; the
/// loaded/discovered paths ride on [`LoadedConfig`] instead).
/// No variant ever carries config values such as API keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Syntactically invalid JSON (or a non-object top level) in
    /// `path`: Go `invalid JSON in config file %s`.
    InvalidJson { path: PathBuf },
    /// A config file exists but could not be read:
    /// Go `failed to open config file %s: %w`.
    Read { path: PathBuf, message: String },
    /// Deep-merge failure (Go `jsons.Merge` type mismatch):
    /// `field '<key>': type mismatch, expect <T>, incoming <T>`.
    Merge(String),
    /// A load-gating validator failure, already wrapped Go-style
    /// (`invalid hook configuration: ...`, etc.).
    Validation(String),
    /// A loader-read field carries the wrong JSON type. Go gates
    /// these at `json.Unmarshal` into the `Config` struct
    /// (`load.go:1181`) with Go-specific field-path text; Rust
    /// uses a clear field-pathed message instead (divergence in
    /// exact text only, pinned in the task report).
    TypeMismatch {
        path: String,
        expected: &'static str,
        actual: &'static str,
    },
    /// An atomic write failed; the original file is intact.
    Write { path: PathBuf, message: String },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::InvalidJson { path } => {
                write!(f, "invalid JSON in config file {}", path.display())
            }
            ConfigError::Read { path, message } => {
                write!(
                    f,
                    "failed to open config file {}: {message}",
                    path.display()
                )
            }
            ConfigError::TypeMismatch {
                path,
                expected,
                actual,
            } => write!(
                f,
                "invalid config field {path}: expected {expected}, got {actual}"
            ),
            ConfigError::Merge(message) => write!(f, "{message}"),
            ConfigError::Validation(message) => write!(f, "{message}"),
            ConfigError::Write { path, message } => {
                write!(
                    f,
                    "failed to write config file {}: {message}",
                    path.display()
                )
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// JSON kind name for a value, used in [`ConfigError::TypeMismatch`].
fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn type_mismatch(path: impl Into<String>, expected: &'static str, actual: &Value) -> ConfigError {
    ConfigError::TypeMismatch {
        path: path.into(),
        expected,
        actual: json_kind(actual),
    }
}

/// The result of a successful load: the merged, migrated,
/// defaulted, validated snapshot value plus the bookkeeping
/// Task 3's enrichment and watcher attach to.
pub struct LoadedConfig {
    /// The config snapshot (a JSON object), ready for
    /// [`ConfigSnapshot`]. Unknown fields are preserved (Go's
    /// struct unmarshal drops them; see the task report).
    pub value: Value,
    /// Resolved absolute data directory (`options.data_directory`).
    pub data_directory: PathBuf,
    /// Files that were read and merged, in merge order (lowest
    /// priority first), including the workspace file when present.
    pub loaded_paths: Vec<PathBuf>,
    /// Every candidate path probed, in merge order: the
    /// system/user/data globals, both project names per directory
    /// in the bounded chain, and the workspace `crush.json`.
    /// The Task 3 watcher seeds its fingerprint from this list.
    pub discovered_paths: Vec<PathBuf>,
    /// Non-fatal diagnostics (ignored `crushrc`, deprecated
    /// `options.working_dir`, an ignored workspace merge, ...).
    pub warnings: Vec<String>,
    /// Enriched agents map (`SetupAgents` wire shape), populated by
    /// Task 3 enrichment in file mode; `None` in the pure loader and
    /// whenever Go's `Load` returns before `SetupAgents` (no enabled
    /// provider configured).
    pub agents: Option<std::collections::BTreeMap<String, crate::proto::AgentDef>>,
}

impl std::fmt::Debug for LoadedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The value may carry credentials; never print it.
        f.debug_struct("LoadedConfig")
            .field("value", &"<redacted>")
            .field("data_directory", &self.data_directory)
            .field("loaded_paths", &self.loaded_paths)
            .field("discovered_paths", &self.discovered_paths)
            .field("warnings", &self.warnings)
            .field(
                "agents",
                &self
                    .agents
                    .as_ref()
                    .map(|agents| agents.keys().collect::<Vec<_>>()),
            )
            .finish()
    }
}

/// Poll interval of the per-workspace config file watcher (Task 3).
/// Mirrors Go `WatchAgents`' 2s default poll (`agentwatch.go:24`).
pub const CONFIG_WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

/// One tracked config path's stat fingerprint (Go
/// `captureStalenessSnapshot` parity: existence + size + mtime).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileFingerprint {
    pub path: PathBuf,
    /// `(len, mtime, sha256(content))` when the path exists as a
    /// file; `None` when it does not (or cannot be stat'ed/read).
    /// The content hash is a superset of Go's size+mtime fingerprint:
    /// it also catches same-size edits landing within one mtime tick.
    pub state: Option<(u64, std::time::SystemTime, [u8; 32])>,
}

/// Fingerprints `paths` in order (duplicate paths collapse to their
/// first occurrence, as Go's staleness snapshot dedups).
pub fn fingerprint_paths(paths: &[PathBuf]) -> Vec<FileFingerprint> {
    let mut seen: Vec<&Path> = Vec::new();
    let mut out = Vec::new();
    for path in paths {
        if seen.contains(&path.as_path()) {
            continue;
        }
        seen.push(path.as_path());
        let state = std::fs::metadata(path).ok().and_then(|md| {
            if !md.is_file() {
                return None;
            }
            let mtime = md.modified().ok()?;
            let bytes = std::fs::read(path).ok()?;
            use sha2::Digest;
            let hash: [u8; 32] = sha2::Sha256::digest(&bytes).into();
            Some((md.len(), mtime, hash))
        });
        out.push(FileFingerprint {
            path: path.clone(),
            state,
        });
    }
    out
}

/// Outcome of one watcher poll (see [`config_watch_tick`]).
#[derive(Debug)]
pub enum ConfigWatchTick {
    /// No tracked file changed.
    Unchanged,
    /// A valid edit reloaded and enriched; carries the fresh config.
    Reloaded(Box<LoadedConfig>),
    /// An edit failed to load; the last-good config stays live. The
    /// string is the loader error (Go parity: `ReloadFromDisk` error
    /// logged by the watcher callback, store state rolled back).
    KeptLastGood(String),
}

/// One watcher poll: fingerprint `paths`; when unchanged report
/// [`ConfigWatchTick::Unchanged`]. When changed, adopt the new
/// fingerprint **before** attempting the reload (Go `WatchAgents`:
/// a broken file cannot hot-loop), re-run the enriched load, and
/// report the outcome. Returns the fingerprint to compare against on
/// the next poll (the reloaded config's discovered paths on success).
pub fn config_watch_tick(
    working_dir: &Path,
    data_dir: &Path,
    discovery: &DiscoveryEnv,
    enrich: &crate::config_enrich::EnrichEnv,
    pinned_models: &std::collections::HashMap<String, Value>,
    previous: &[FileFingerprint],
    paths: &[PathBuf],
) -> (ConfigWatchTick, Vec<FileFingerprint>) {
    let current = fingerprint_paths(paths);
    if current == previous {
        return (ConfigWatchTick::Unchanged, previous.to_vec());
    }
    // Adopt the new fingerprint before reloading (Go `WatchAgents`:
    // a broken file must not hot-loop the reload on every tick).
    // Reloads never persist fallback corrections (Go: only `Load`
    // persists, `ReloadFromDisk` does not) — pins ride along so model
    // resolution validates them pre-resolution, as in Go.
    match crate::config_enrich::load_workspace_config_enriched(
        working_dir,
        data_dir,
        discovery,
        enrich,
        pinned_models,
        false,
    ) {
        Ok(loaded) => {
            // Post-load drift check (login seam): a file written
            // WHILE the slow enriched load ran (catalog fetch,
            // discovery probes) must not be absorbed into the
            // returned fingerprint — returning the pre-load
            // fingerprint forces the next tick to reload and pick
            // it up, instead of losing the write indefinitely
            // behind an already-advanced fingerprint.
            let post = fingerprint_paths(&loaded.discovered_paths);
            let drifted = fingerprint_paths(paths) != current;
            if drifted {
                (ConfigWatchTick::Reloaded(Box::new(loaded)), current)
            } else {
                (ConfigWatchTick::Reloaded(Box::new(loaded)), post)
            }
        }
        Err(e) => (ConfigWatchTick::KeptLastGood(e.to_string()), current),
    }
}

impl LoadedConfig {
    /// Wraps the loaded value as a workspace [`ConfigSnapshot`].
    pub fn into_snapshot(self) -> ConfigSnapshot {
        ConfigSnapshot::from_value(self.value)
    }
}

/// Loads the workspace config for `working_dir` from disk.
///
/// `data_dir` is the explicit data-directory override (the
/// client's `--data-dir`); an empty path means unset, in which
/// case `CRUSH_DATA_DIR` and then the merged
/// `options.data_directory` apply, exactly as in Go's
/// `Load`/`setDefaults`. Discovery/validation mirror Go minus
/// `crushrc` (see the module docs).
pub fn load_workspace_config(
    working_dir: &Path,
    data_dir: &Path,
) -> Result<LoadedConfig, ConfigError> {
    let env = DiscoveryEnv::from_process_env();
    load_workspace_config_with_env(working_dir, data_dir, &env)
}

/// [`load_workspace_config`] with an explicit discovery
/// environment (tests, and Task 3 callers that resolved env once).
pub fn load_workspace_config_with_env(
    working_dir: &Path,
    data_dir: &Path,
    env: &DiscoveryEnv,
) -> Result<LoadedConfig, ConfigError> {
    let working = absolutize(working_dir);
    let boundary = project_boundary(&working);
    let mut warnings: Vec<String> = Vec::new();

    // Discovery, lowest priority first (Go `lookupConfigs` minus
    // the crushrc entries): system, user config, global data
    // config, then the bounded project chain farthest-first with
    // crush.json before .crush.json inside each directory.
    let mut discovered_paths: Vec<PathBuf> = Vec::new();
    let mut globals: Vec<PathBuf> = Vec::new();
    if let Some(system) = &env.system_config {
        globals.push(system.clone());
    }
    globals.push(env.global_config.clone());
    globals.push(env.global_data.clone());

    let chain = project_chain(&working, &boundary);
    let mut project_candidates: Vec<PathBuf> = Vec::new();
    for dir in chain.iter().rev() {
        project_candidates.push(dir.join("crush.json"));
        project_candidates.push(dir.join(".crush.json"));
    }
    discovered_paths.extend(globals.iter().cloned());
    discovered_paths.extend(project_candidates.iter().cloned());

    // crushrc is ignored by the Rust loader (deprecation landed
    // Rust-first); warn once per directory that carries one.
    let mut rc_dirs: Vec<PathBuf> = Vec::new();
    if let Some(parent) = env.global_config.parent() {
        rc_dirs.push(parent.to_path_buf());
    }
    rc_dirs.extend(chain.iter().cloned());
    let mut seen_rc_dirs: Vec<PathBuf> = Vec::new();
    for dir in rc_dirs {
        if seen_rc_dirs.contains(&dir) {
            continue;
        }
        seen_rc_dirs.push(dir.clone());
        if dir.join("crushrc").exists() || dir.join(".crushrc").exists() {
            warnings.push(format!(
                "ignoring crushrc in {}: the Rust config loader reads crush.json only",
                dir.display()
            ));
        }
    }

    // Existing files in merge order: globals are probed by
    // existence only (Go reads them unconditionally and skips
    // missing); project files additionally pass Go's ownership
    // probe (`fsext.LookupBounded` skips foreign-owned files).
    let working_uid = owner_uid(&working);
    let mut existing: Vec<PathBuf> = Vec::new();
    for path in &globals {
        if path.exists() {
            existing.push(path.clone());
        }
    }
    for path in &project_candidates {
        if path.exists() && owner_matches(path, working_uid) {
            existing.push(path.clone());
        }
    }

    let mut merged = Value::Object(Map::new());
    let mut loaded_paths: Vec<PathBuf> = Vec::new();
    for path in &existing {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(ConfigError::Read {
                    path: path.clone(),
                    message: e.to_string(),
                });
            }
        };
        if bytes.is_empty() {
            continue;
        }
        let mut value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| ConfigError::InvalidJson { path: path.clone() })?;
        if !value.is_object() {
            return Err(ConfigError::InvalidJson { path: path.clone() });
        }
        if let Some(dir) = path.parent() {
            anchor_prompt_paths(&mut value, dir);
        }
        merge_into(&mut merged, value)?;
        loaded_paths.push(path.clone());
    }

    // In-memory migrations on the merged result (Go
    // `loadFromBytes`): catwalk v2 model fields and the
    // deprecated notification fields. Go also persists the
    // catwalk rewrite to each source file and rewrites the
    // notification fields in the global files; the Rust loader
    // never writes during load, so both stay in-memory here.
    migrate_catwalk_v2(&mut merged);
    migrate_notification_fields(&mut merged, &mut warnings);
    if let Some(value) = merged
        .get("options")
        .and_then(|o| o.get("working_dir"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        warnings.push(format!(
            "Ignoring deprecated options.working_dir ({value}); switch the session to a worktree instead"
        ));
    }

    let data_param = if !data_dir.as_os_str().is_empty() {
        data_dir.to_string_lossy().into_owned()
    } else {
        env.data_dir_env.clone().unwrap_or_default()
    };
    apply_pure_defaults(&mut merged, &working, &data_param, env, &boundary)?;
    let resolved_data_dir = data_directory_of(&merged);

    // The workspace file (`<data_directory>/crush.json`) merges
    // last with the highest priority (Go `Load`): read errors are
    // ignored entirely, malformed JSON is fatal, and a merge
    // type-mismatch silently keeps the pre-workspace config.
    let workspace_path = resolved_data_dir.join("crush.json");
    discovered_paths.push(workspace_path.clone());
    if let Ok(bytes) = std::fs::read(&workspace_path)
        && !bytes.is_empty()
    {
        let mut ws_value: Value =
            serde_json::from_slice(&bytes).map_err(|_| ConfigError::InvalidJson {
                path: workspace_path.clone(),
            })?;
        if !ws_value.is_object() {
            return Err(ConfigError::InvalidJson {
                path: workspace_path.clone(),
            });
        }
        if let Some(dir) = workspace_path.parent() {
            anchor_prompt_paths(&mut ws_value, dir);
        }
        migrate_catwalk_v2(&mut ws_value);
        let mut candidate = merged.clone();
        match merge_into(&mut candidate, ws_value) {
            Ok(()) => {
                // Preserve the resolved data directory across
                // the re-default (Go passes the saved value).
                // Trial-run defaults + the post-merge validators
                // on the candidate: a TypeMismatch keeps the
                // pre-workspace config, mirroring Go's ignored
                // `loadFromBytes` unmarshal error on this path
                // (load.go:274-282). Semantic Validation errors
                // (bad regex, unknown prompt, ...) gate the
                // whole load, in Go and here alike.
                // Error-class mapping (Go order): deep typed gates are
                // the `loadFromBytes` unmarshal class (load.go:1181) —
                // TypeMismatch keeps the pre-workspace config;
                // semantic Validation (validators here, header gates
                // and model resolution in later enrichment stages)
                // gates the whole load, as in Go (:287-301, :355).
                let trial = apply_pure_defaults(
                    &mut candidate,
                    &working,
                    &resolved_data_dir.display().to_string(),
                    env,
                    &boundary,
                )
                .and_then(|()| crate::config_enrich::deep_typed_gates(&candidate))
                .and_then(|()| run_validators(&mut candidate));
                match trial {
                    Ok(()) => {
                        merged = candidate;
                        loaded_paths.push(workspace_path.clone());
                    }
                    Err(e @ ConfigError::TypeMismatch { .. }) => {
                        warnings.push(format!(
                            "ignoring workspace config {}: {e}",
                            workspace_path.display()
                        ));
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(e) => {
                warnings.push(format!(
                    "ignoring workspace config {}: {e}",
                    workspace_path.display()
                ));
            }
        }
    }

    // Load-gating validators, in Go's order (load.go:287-301).
    run_validators(&mut merged)?;

    // Non-git walk limits and Apple Terminal transparency: the
    // pure-local tail of Go `Load` (load.go:312-323).
    if crate::agents::worktree_root(&working).is_none() {
        let completions = ensure_object_at(&mut merged, &["options", "tui", "completions"]);
        if let Some(map) = completions {
            map.entry("max_depth".to_string())
                .or_insert_with(|| Value::from(2));
            map.entry("max_items".to_string())
                .or_insert_with(|| Value::from(100));
        }
    }
    if env.term_program.as_deref() == Some("Apple_Terminal") {
        let tui = ensure_object_at(&mut merged, &["options", "tui"]);
        if let Some(map) = tui {
            map.entry("transparent".to_string())
                .or_insert_with(|| Value::Bool(true));
        }
    }

    Ok(LoadedConfig {
        data_directory: data_directory_of(&merged),
        value: merged,
        loaded_paths,
        discovered_paths,
        warnings,
        agents: None,
    })
}

/// Sets `dotted_key` to `value` in the JSON config file at `path`
/// atomically: read (missing file starts from `{}`), set, then
/// temp-file-plus-rename in the same directory with mode 0o600,
/// mirroring Go's `ConfigStore.atomicWrite` + `atomicWriteFile`.
/// On any failure the original file is left intact and no temp
/// file remains. The parent directory is created when missing
/// (Go's `lockConfig` `MkdirAll`).
pub fn write_config_field(path: &Path, dotted_key: &str, value: &Value) -> Result<(), ConfigError> {
    write_config_field_with_writer(path, dotted_key, value, &|p, b| {
        write_temp_file_create_new(p, b)
    })
}

/// Creates `path` with `create_new` (O_EXCL: never truncates a
/// pre-existing file, Go `os.CreateTemp` parity) and mode 0o600
/// at creation on Unix, so the temp file is never briefly
/// world-readable under the process umask. The caller's chmod
/// to the target perm still runs afterwards.
fn write_temp_file_create_new(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    file.write_all(data)?;
    file.flush()
}

/// Writes `data` to `path` atomically (temp file in the same
/// directory, `perm` applied, rename over the destination;
/// `internal/config/atomicwrite.go`). On failure the temp file
/// is removed and any pre-existing destination is untouched.
/// Unlike Go's store layer this does not create parent
/// directories — [`write_config_field`] does that itself.
pub fn atomic_write_file(path: &Path, data: &[u8], perm: u32) -> Result<(), ConfigError> {
    atomic_write_file_with_writer(path, data, perm, &|p, b| write_temp_file_create_new(p, b))
}

/// [`atomic_write_file`] with a forced temp file name (the
/// create_new collision seam for tests; production names are
/// generated unique per call).
#[cfg(test)]
fn atomic_write_file_with_tmp_name(
    path: &Path,
    data: &[u8],
    perm: u32,
    tmp_name: &str,
) -> Result<(), ConfigError> {
    atomic_write_file_impl(path, data, perm, tmp_name, &|p, b| {
        write_temp_file_create_new(p, b)
    })
}

fn generated_tmp_name(path: &Path) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let base = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "crush.json".to_string());
    let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or_default();
    format!(".{base}.{}-{unique}-{nanos}.tmp", std::process::id())
}

fn atomic_write_file_with_writer(
    path: &Path,
    data: &[u8],
    perm: u32,
    writer: &dyn Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<(), ConfigError> {
    let tmp_name = generated_tmp_name(path);
    atomic_write_file_impl(path, data, perm, &tmp_name, writer)
}

fn atomic_write_file_impl(
    path: &Path,
    data: &[u8],
    perm: u32,
    tmp_name: &str,
    writer: &dyn Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<(), ConfigError> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let tmp = dir.join(tmp_name);
    let attempt = (|| -> std::io::Result<()> {
        writer(&tmp, data)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(perm))?;
        }
        #[cfg(not(unix))]
        let _ = perm;
        std::fs::rename(&tmp, path)
    })();
    match attempt {
        Ok(()) => Ok(()),
        Err(e) => {
            // On an AlreadyExists collision the temp path is a
            // pre-existing file that is not ours: leave it alone
            // (create_new semantics). Every other failure removes
            // the temp we created.
            if e.kind() != std::io::ErrorKind::AlreadyExists {
                let _ = std::fs::remove_file(&tmp);
            }
            Err(ConfigError::Write {
                path: path.to_path_buf(),
                message: e.to_string(),
            })
        }
    }
}

/// Whether a `CRUSH_SUPERVISOR_CONFIG_FILE` value enables Rust
/// file loading. Step-1b cutover (Task 3): the default is **on** —
/// unset, empty, or unparseable enables file loading; only an
/// explicit ParseBool false (`0`, `f`, `F`, `FALSE`, `false`,
/// `False`) restores snapshot mode. Mirrors the Go gate in
/// `internal/cmd/root.go`.
pub fn config_file_mode_enabled_for_value(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(v) => parse_go_bool(v).unwrap_or(true),
    }
}

/// Removes `dotted_key` from the JSON config file at `path`
/// atomically (same temp-file-plus-rename discipline and 0o600
/// mode as [`write_config_field`]). Mirrors Go's
/// `ConfigStore.RemoveConfigField` file mutation, used by the
/// Task 4 login flow to retire `providers.openai.api_key` when an
/// OpenAI OAuth login lands (Go `store.go:678`).
pub fn remove_config_field(path: &Path, dotted_key: &str) -> Result<(), ConfigError> {
    mutate_config_file_with_writer(path, &[(dotted_key.to_string(), None)], &|p, b| {
        write_temp_file_create_new(p, b)
    })
}

/// Sets several fields in the JSON config file at `path` under
/// ONE atomic rename: read once, apply every field, one
/// temp-file-plus-rename (mode 0o600). Mirrors Go's joint
/// `SetConfigFields` oauth write (`store.go:664`: oauth +
/// api_key mirror land together or not at all) for the Task 4
/// login completion; a failure anywhere (including the injected
/// writer fault in tests) leaves the original pair intact.
pub fn write_config_fields(path: &Path, fields: &[(&str, &Value)]) -> Result<(), ConfigError> {
    let ops: Vec<(String, Option<Value>)> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), Some((*v).clone())))
        .collect();
    mutate_config_file_with_writer(path, &ops, &|p, b| write_temp_file_create_new(p, b))
}

/// [`write_config_field`] with an injectable temp-file writer
/// (the fault-injection seam for tests; production passes
/// [`write_temp_file_create_new`] via [`write_config_field`]).
pub(crate) fn write_config_field_with_writer(
    path: &Path,
    dotted_key: &str,
    value: &Value,
    writer: &dyn Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<(), ConfigError> {
    mutate_config_file_with_writer(
        path,
        &[(dotted_key.to_string(), Some(value.clone()))],
        writer,
    )
}

/// [`write_config_fields`] with an injectable temp-file writer
/// (fault-injection seam: a failing writer must leave the whole
/// field pair at its previous values).
#[cfg(test)]
pub(crate) fn write_config_fields_with_writer(
    path: &Path,
    fields: &[(&str, &Value)],
    writer: &dyn Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<(), ConfigError> {
    let ops: Vec<(String, Option<Value>)> = fields
        .iter()
        .map(|(k, v)| (k.to_string(), Some((*v).clone())))
        .collect();
    mutate_config_file_with_writer(path, &ops, writer)
}

/// Shared set/remove mutation for [`write_config_field`],
/// [`write_config_fields`], and [`remove_config_field`]: each op
/// is `(dotted_key, Some(value))` to set or `(dotted_key, None)`
/// to remove; all ops land in one atomic rename.
fn mutate_config_file_with_writer(
    path: &Path,
    ops: &[(String, Option<Value>)],
    writer: &dyn Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<(), ConfigError> {
    if ops.is_empty()
        || ops
            .iter()
            .any(|(k, _)| !k.split('.').any(|p| !p.is_empty()))
    {
        return Err(ConfigError::Write {
            path: path.to_path_buf(),
            message: "empty config key".to_string(),
        });
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| ConfigError::Write {
            path: path.to_path_buf(),
            message: e.to_string(),
        })?;
    }
    let mut root = match std::fs::read(path) {
        Ok(bytes) if bytes.iter().all(|b| b.is_ascii_whitespace()) => Value::Object(Map::new()),
        Ok(bytes) => {
            serde_json::from_slice::<Value>(&bytes).map_err(|_| ConfigError::InvalidJson {
                path: path.to_path_buf(),
            })?
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Value::Object(Map::new()),
        Err(e) => {
            return Err(ConfigError::Write {
                path: path.to_path_buf(),
                message: e.to_string(),
            });
        }
    };
    if !root.is_object() {
        return Err(ConfigError::Write {
            path: path.to_path_buf(),
            message: "config root is not a JSON object".to_string(),
        });
    }
    for (dotted_key, value) in ops {
        match value {
            Some(v) => {
                crate::config_sync::apply_set(&mut root, dotted_key, v.clone());
            }
            None => {
                crate::config_sync::apply_remove(&mut root, dotted_key);
            }
        }
    }
    let data = serde_json::to_vec(&root).map_err(|e| ConfigError::Write {
        path: path.to_path_buf(),
        message: e.to_string(),
    })?;
    // Go `ConfigStore.atomicWrite` always writes 0o600.
    atomic_write_file_with_writer(path, &data, 0o600, writer)
}

/// The cutover switch from process env.
pub fn config_file_mode_enabled() -> bool {
    config_file_mode_enabled_for_value(
        std::env::var("CRUSH_SUPERVISOR_CONFIG_FILE")
            .ok()
            .as_deref(),
    )
}

/// The cutover switch for a workspace-create request: the
/// client-sent `env` entries win when they name the variable;
/// otherwise the supervisor process env decides.
pub fn config_file_mode_enabled_for_workspace_env(env_entries: &[String]) -> bool {
    for entry in env_entries {
        if let Some((key, value)) = entry.split_once('=')
            && key == "CRUSH_SUPERVISOR_CONFIG_FILE"
        {
            return config_file_mode_enabled_for_value(Some(value));
        }
    }
    config_file_mode_enabled()
}

// --- Discovery helpers ---------------------------------------------------

fn absolutize(path: &Path) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    crate::workspace::clean_lexically(&abs)
}

fn canonicalize_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| absolutize(path))
}

#[cfg(unix)]
fn owner_uid(path: &Path) -> Option<u32> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| m.uid())
}

#[cfg(not(unix))]
fn owner_uid(_path: &Path) -> Option<u32> {
    None
}

fn owner_matches(path: &Path, working_uid: Option<u32>) -> bool {
    match working_uid {
        // Non-Unix (or an unstatable working dir): Go's probe
        // error path drops the project search entirely, but a
        // missing working dir cannot contain candidates anyway.
        None => true,
        Some(uid) => owner_uid(path) == Some(uid),
    }
}

/// Go `projectBoundary`: the git worktree root when detectable,
/// else the working directory itself.
fn project_boundary(working: &Path) -> PathBuf {
    crate::agents::worktree_root(working).unwrap_or_else(|| working.to_path_buf())
}

/// Directories from `working` up to `boundary` inclusive,
/// closest first (Go `traverseUpBounded` visit order). A
/// boundary that is not an ancestor ends the walk at the
/// filesystem root, as in Go.
fn project_chain(working: &Path, boundary: &Path) -> Vec<PathBuf> {
    let canon_boundary = canonicalize_path(boundary);
    let mut dirs = Vec::new();
    let mut dir = working.to_path_buf();
    loop {
        let is_boundary = canonicalize_path(&dir) == canon_boundary;
        dirs.push(dir.clone());
        if is_boundary {
            break;
        }
        match dir.parent() {
            Some(parent) if parent != dir => dir = parent.to_path_buf(),
            _ => break,
        }
    }
    dirs
}

// --- Merge (Go `jsons.Merge` default semantics) --------------------------

fn go_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "<nil>",
        Value::Bool(_) => "bool",
        Value::Number(_) => "float64",
        Value::String(_) => "string",
        Value::Array(_) => "[]interface {}",
        Value::Object(_) => "map[string]interface {}",
    }
}

fn merge_into(target: &mut Value, source: Value) -> Result<(), ConfigError> {
    merge_values(target, source, "")
}

fn merge_values(target: &mut Value, source: Value, key: &str) -> Result<(), ConfigError> {
    // A later null never overwrites (jsons mergeField), and an
    // existing null yields to any non-null source
    // (`mergeOrderedField`: `if target == nil { return source }`).
    if source.is_null() {
        return Ok(());
    }
    if target.is_null() {
        *target = source;
        return Ok(());
    }
    match (&mut *target, source) {
        (Value::Object(t), Value::Object(s)) => {
            for (k, v) in s {
                match t.get_mut(&k) {
                    Some(tv) => merge_values(tv, v, &k)?,
                    None => {
                        t.insert(k, v);
                    }
                }
            }
            Ok(())
        }
        (Value::Array(t), Value::Array(s)) => {
            t.extend(s);
            Ok(())
        }
        (t, s) if same_scalar_kind(t, &s) => {
            *t = s;
            Ok(())
        }
        (t, s) => Err(ConfigError::Merge(format!(
            "field '{key}': type mismatch, expect {}, incoming {}",
            go_type_name(t),
            go_type_name(&s)
        ))),
    }
}

fn same_scalar_kind(a: &Value, b: &Value) -> bool {
    matches!(
        (a, b),
        (Value::Bool(_), Value::Bool(_))
            | (Value::Number(_), Value::Number(_))
            | (Value::String(_), Value::String(_))
    )
}

/// Go `anchorPromptPaths`: relativize `options.prompts` paths
/// against the file's own directory before files merge.
fn anchor_prompt_paths(value: &mut Value, dir: &Path) {
    let Some(prompts) = value
        .get_mut("options")
        .and_then(|o| o.get_mut("prompts"))
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    for (_, entry) in prompts.iter_mut() {
        let Some(s) = entry.as_str() else { continue };
        if s.is_empty() || s.starts_with('~') || s.starts_with('$') || Path::new(s).is_absolute() {
            continue;
        }
        *entry = Value::String(absolutize(&dir.join(s)).display().to_string());
    }
}

// --- Migrations ------------------------------------------------------------

fn effort_display(value: &str) -> String {
    if value.is_empty() {
        return String::new();
    }
    if value == "xhigh" {
        return "X-High".to_string();
    }
    let mut chars = value.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn migrate_catwalk_model(model: &mut Map<String, Value>) {
    const LEGACY_PRICING: [(&str, &str); 4] = [
        ("cost_per_1m_in", "input"),
        ("cost_per_1m_out", "output"),
        ("cost_per_1m_in_cached", "cache_create"),
        ("cost_per_1m_out_cached", "cache_hit"),
    ];
    if !model.contains_key("pricing") {
        let mut pricing = Map::new();
        for (legacy, field) in LEGACY_PRICING {
            if let Some(v) = model.remove(legacy) {
                pricing.insert(field.to_string(), v);
            }
        }
        if !pricing.is_empty() {
            model.insert("pricing".to_string(), Value::Object(pricing));
        }
    } else {
        for (legacy, _) in LEGACY_PRICING {
            model.remove(legacy);
        }
    }
    if let Some(v) = model.remove("supports_attachments") {
        let caps = model
            .entry("capabilities".to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !caps.is_object() {
            *caps = Value::Object(Map::new());
        }
        if let Some(c) = caps.as_object_mut() {
            c.entry("vision".to_string()).or_insert(v);
        }
    }
    let can_reason = model.remove("can_reason");
    let levels = model.remove("reasoning_levels");
    let default_effort = model.remove("default_reasoning_effort");
    if !model.contains_key("reasoning")
        && (can_reason.is_some() || levels.is_some() || default_effort.is_some())
    {
        let mut reasoning = Map::new();
        if matches!(can_reason, Some(Value::Bool(false))) {
            reasoning.insert("thinking".to_string(), Value::String("never".to_string()));
        } else {
            reasoning.insert(
                "thinking".to_string(),
                Value::String("toggleable".to_string()),
            );
            if let Some(Value::Array(raw)) = levels {
                let values: Vec<&str> = raw.iter().filter_map(Value::as_str).collect();
                if !values.is_empty() {
                    let effort_levels: Vec<Value> = values
                        .iter()
                        .map(|v| {
                            serde_json::json!({
                                "value": v,
                                "display": effort_display(v),
                            })
                        })
                        .collect();
                    reasoning.insert("effort_levels".to_string(), Value::Array(effort_levels));
                    if let Some(effort) = default_effort
                        .as_ref()
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        reasoning.insert(
                            "default_effort_level".to_string(),
                            Value::String(effort.to_string()),
                        );
                    }
                }
            }
        }
        model.insert("reasoning".to_string(), Value::Object(reasoning));
    }
}

fn migrate_catwalk_v2(value: &mut Value) {
    let Some(providers) = value.get_mut("providers").and_then(Value::as_object_mut) else {
        return;
    };
    for (_, provider) in providers.iter_mut() {
        let Some(pmap) = provider.as_object_mut() else {
            continue;
        };
        for models_key in ["models", "chatgpt_models"] {
            let Some(models) = pmap.get_mut(models_key).and_then(Value::as_array_mut) else {
                continue;
            };
            for entry in models.iter_mut() {
                if let Some(mmap) = entry.as_object_mut() {
                    migrate_catwalk_model(mmap);
                }
            }
        }
    }
}

fn migrate_notification_fields(value: &mut Value, warnings: &mut Vec<String>) {
    let Some(opts) = value.get_mut("options").and_then(Value::as_object_mut) else {
        return;
    };
    let current = opts.get("notifications");
    let unset =
        matches!(current, None | Some(Value::Null)) || current.and_then(Value::as_str) == Some("");
    if !unset {
        return;
    }
    let style = opts
        .get("notification_style")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let disabled = opts
        .get("disable_notifications")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let migrated = style.or_else(|| disabled.then(|| "disabled".to_string()));
    if let Some(m) = migrated {
        opts.insert("notifications".to_string(), Value::String(m));
        warnings.push(
            "migrated deprecated notification fields to options.notifications (in-memory only)"
                .to_string(),
        );
    }
}

// --- Pure defaults (Go `setDefaults`, load.go:726-820) ---------------------

const DEFAULT_CONTEXT_PATHS: &[&str] = &[
    ".github/copilot-instructions.md",
    ".cursorrules",
    ".cursor/rules/",
    "CLAUDE.md",
    "CLAUDE.local.md",
    "GEMINI.md",
    "gemini.md",
    "crush.md",
    "crush.local.md",
    "Crush.md",
    "Crush.local.md",
    "CRUSH.md",
    "CRUSH.local.md",
    "AGENTS.md",
    "agents.md",
    "Agents.md",
];

fn parse_go_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

fn string_list(map: &Map<String, Value>, key: &str) -> Result<Vec<String>, ConfigError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(list)) => {
            let mut out = Vec::with_capacity(list.len());
            for (index, entry) in list.iter().enumerate() {
                // Go encoding/json unmarshals a null element into
                // a string slice as the zero value "" (no error).
                if entry.is_null() {
                    out.push(String::new());
                    continue;
                }
                match entry.as_str() {
                    Some(s) => out.push(s.to_string()),
                    None => {
                        return Err(type_mismatch(
                            format!("options.{key}[{index}]"),
                            "string",
                            entry,
                        ));
                    }
                }
            }
            Ok(out)
        }
        Some(other) => Err(type_mismatch(
            format!("options.{key}"),
            "array of strings",
            other,
        )),
    }
}

fn set_string_list(map: &mut Map<String, Value>, key: &str, list: Vec<String>) {
    map.insert(
        key.to_string(),
        Value::Array(list.into_iter().map(Value::String).collect()),
    );
}

/// Go zero-value check for a string field: absent, null, or "".
fn is_unset_or_empty(value: Option<&Value>) -> bool {
    matches!(value, None | Some(Value::Null)) || value.and_then(Value::as_str) == Some("")
}

fn sorted_dedup(mut list: Vec<String>) -> Vec<String> {
    list.sort();
    list.dedup();
    list
}

fn lookup_closest_crush(working: &Path, boundary: &Path, env: &DiscoveryEnv) -> Option<PathBuf> {
    let uid = owner_uid(working);
    for dir in project_chain(working, boundary) {
        let candidate = dir.join(".crush");
        if candidate.exists() && owner_matches(&candidate, uid) {
            // Go's home safeguard: a match AT $HOME is not adopted.
            if dir == env.home_dir {
                return None;
            }
            return Some(candidate);
        }
    }
    None
}

fn global_skills_dirs(env: &DiscoveryEnv) -> Vec<String> {
    if let Some(dir) = &env.skills_dir_env {
        return vec![dir.clone()];
    }
    vec![
        env.config_home
            .join("crush")
            .join("skills")
            .display()
            .to_string(),
        env.config_home
            .join("agents")
            .join("skills")
            .display()
            .to_string(),
        env.home_dir
            .join(".agents")
            .join("skills")
            .display()
            .to_string(),
        env.home_dir
            .join(".claude")
            .join("skills")
            .display()
            .to_string(),
    ]
}

fn project_skills_dirs(working: &Path) -> Vec<String> {
    const SUBDIRS: [&str; 4] = [
        ".agents/skills",
        ".crush/skills",
        ".claude/skills",
        ".cursor/skills",
    ];
    let mut dirs: Vec<String> = SUBDIRS
        .iter()
        .map(|s| working.join(s).display().to_string())
        .collect();
    if let Some(root) = crate::agents::worktree_root(working)
        && root != working
    {
        dirs.extend(SUBDIRS.iter().map(|s| root.join(s).display().to_string()));
    }
    dirs
}

fn global_agents_dirs(env: &DiscoveryEnv) -> Vec<String> {
    if let Some(dir) = &env.agents_dir_env {
        return vec![dir.clone()];
    }
    vec![
        env.config_home
            .join("crush")
            .join("agents")
            .display()
            .to_string(),
    ]
}

fn apply_pure_defaults(
    value: &mut Value,
    working: &Path,
    data_param: &str,
    env: &DiscoveryEnv,
    boundary: &Path,
) -> Result<(), ConfigError> {
    let Some(root) = value.as_object_mut() else {
        return Err(type_mismatch("config", "object", value));
    };
    for key in ["providers", "models", "recent_models", "mcp"] {
        match root.get(key) {
            None | Some(Value::Null) => {
                root.insert(key.to_string(), Value::Object(Map::new()));
            }
            Some(Value::Object(_)) => {}
            Some(other) => return Err(type_mismatch(key, "object", other)),
        }
    }
    // Prune orphaned MCP OAuth-only entries (Go `isOrphanedToken`).
    // Entries the prune reads must be objects with string
    // type/command/url fields (Go unmarshals MCPConfig); other
    // deep MCP fields are passthrough until Task 3 reads them.
    if let Some(mcp) = root.get_mut("mcp").and_then(Value::as_object_mut) {
        for (name, entry) in mcp.iter() {
            match entry {
                // Go unmarshals null into a zero MCPConfig with
                // no error; the retain below keeps it (no
                // oauth_token, so not an orphan).
                Value::Null => {}
                Value::Object(fields) => {
                    for field in ["type", "command", "url"] {
                        if let Some(v) = fields.get(field)
                            && !v.is_null()
                            && !v.is_string()
                        {
                            return Err(type_mismatch(format!("mcp.{name}.{field}"), "string", v));
                        }
                    }
                }
                other => return Err(type_mismatch(format!("mcp.{name}"), "object", other)),
            }
        }
        mcp.retain(|_, entry| {
            let text = |k: &str| entry.get(k).and_then(Value::as_str).unwrap_or("");
            let orphaned = text("type").is_empty()
                && text("command").is_empty()
                && text("url").is_empty()
                && matches!(entry.get("oauth_token"), Some(v) if !v.is_null());
            !orphaned
        });
    }

    match root.get_mut("options") {
        None | Some(Value::Null) => {
            root.insert("options".to_string(), Value::Object(Map::new()));
        }
        Some(v) if !v.is_object() => {
            // Borrow ends here; re-acquire after the match to report.
            let actual = json_kind(v);
            return Err(ConfigError::TypeMismatch {
                path: "options".to_string(),
                expected: "object",
                actual,
            });
        }
        Some(_) => {}
    }
    let options = root
        .get_mut("options")
        .and_then(Value::as_object_mut)
        .expect("options object ensured");

    match options.get_mut("tui") {
        None | Some(Value::Null) => {
            options.insert("tui".to_string(), Value::Object(Map::new()));
        }
        Some(Value::Object(_)) => {}
        Some(other) => return Err(type_mismatch("options.tui", "object", other)),
    }
    if let Some(tui) = options.get_mut("tui").and_then(Value::as_object_mut) {
        for key in ["scrollbar", "exit_banner"] {
            if let Some(v) = tui.get(key)
                && !v.is_null()
                && !v.is_string()
            {
                return Err(type_mismatch(format!("options.tui.{key}"), "string", v));
            }
            if is_unset_or_empty(tui.get(key)) {
                tui.insert(key.to_string(), Value::String("default".to_string()));
            }
        }
    }

    // Global context paths.
    let mut global_ctx = string_list(options, "global_context_paths")?;
    if global_ctx.is_empty() {
        let crush_config_dir = env
            .global_config
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        let parent = crush_config_dir
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        global_ctx = vec![
            crush_config_dir.join("CRUSH.md").display().to_string(),
            parent.join("AGENTS.md").display().to_string(),
        ];
    }
    set_string_list(options, "global_context_paths", sorted_dedup(global_ctx));

    // Data directory: explicit param, then configured value, then
    // the closest bounded `.crush`, then `<working>/.crush`.
    if let Some(v) = options.get("data_directory")
        && !v.is_null()
        && !v.is_string()
    {
        return Err(type_mismatch("options.data_directory", "string", v));
    }
    let data_value = if !data_param.is_empty() {
        data_param.to_string()
    } else {
        let existing = options
            .get("data_directory")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if !existing.is_empty() {
            existing
        } else {
            lookup_closest_crush(working, boundary, env)
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| working.join(".crush").display().to_string())
        }
    };
    let resolved = crate::workspace::smart_join(working, &data_value);
    options.insert(
        "data_directory".to_string(),
        Value::String(resolved.display().to_string()),
    );

    // Context paths: defaults prepended, then sorted + deduped.
    let mut context_paths: Vec<String> = DEFAULT_CONTEXT_PATHS
        .iter()
        .map(|s| s.to_string())
        .collect();
    context_paths.extend(string_list(options, "context_paths")?);
    set_string_list(options, "context_paths", sorted_dedup(context_paths));

    // Skills paths: globals appended when absent, project dirs
    // appended unconditionally (Go parity).
    let mut skills = string_list(options, "skills_paths")?;
    for dir in global_skills_dirs(env) {
        if !skills.contains(&dir) {
            skills.push(dir);
        }
    }
    skills.extend(project_skills_dirs(working));
    set_string_list(options, "skills_paths", skills);

    // Agents paths: same shape as skills.
    let mut agents = string_list(options, "agents_paths")?;
    for dir in global_agents_dirs(env) {
        if !agents.contains(&dir) {
            agents.push(dir);
        }
    }
    agents.extend(
        crate::agents::project_agents_dirs(working)
            .iter()
            .map(|p| p.display().to_string()),
    );
    set_string_list(options, "agents_paths", agents);

    // Env overrides: Go assigns ParseBool's result even on error
    // (an unparseable value clears the flag to false).
    if let Some(raw) = &env.disable_provider_auto_update_env {
        options.insert(
            "disable_provider_auto_update".to_string(),
            Value::Bool(parse_go_bool(raw).unwrap_or(false)),
        );
    }
    if let Some(raw) = &env.disable_default_providers_env {
        options.insert(
            "disable_default_providers".to_string(),
            Value::Bool(parse_go_bool(raw).unwrap_or(false)),
        );
    }

    // Attribution defaults and the co_authored_by migration.
    match options.get_mut("attribution") {
        None | Some(Value::Null) => {
            options.insert(
                "attribution".to_string(),
                serde_json::json!({
                    "trailer_style": "assisted-by",
                    "generated_with": true,
                }),
            );
        }
        Some(Value::Object(attr)) => {
            if let Some(v) = attr.get("trailer_style")
                && !v.is_null()
                && !v.is_string()
            {
                return Err(type_mismatch(
                    "options.attribution.trailer_style",
                    "string",
                    v,
                ));
            }
            if let Some(v) = attr.get("co_authored_by")
                && !v.is_null()
                && !v.is_boolean()
            {
                return Err(type_mismatch(
                    "options.attribution.co_authored_by",
                    "bool",
                    v,
                ));
            }
            if is_unset_or_empty(attr.get("trailer_style")) {
                let style = match attr.get("co_authored_by").and_then(Value::as_bool) {
                    Some(true) => "co-authored-by",
                    Some(false) => "none",
                    None => "assisted-by",
                };
                attr.insert(
                    "trailer_style".to_string(),
                    Value::String(style.to_string()),
                );
            }
        }
        Some(other) => {
            return Err(type_mismatch("options.attribution", "object", other));
        }
    }

    if let Some(v) = options.get("initialize_as")
        && !v.is_null()
        && !v.is_string()
    {
        return Err(type_mismatch("options.initialize_as", "string", v));
    }
    if is_unset_or_empty(options.get("initialize_as")) {
        options.insert(
            "initialize_as".to_string(),
            Value::String("AGENTS.md".to_string()),
        );
    }
    Ok(())
}

fn data_directory_of(value: &Value) -> PathBuf {
    let raw = value
        .get("options")
        .and_then(|o| o.get("data_directory"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    PathBuf::from(raw)
}

/// Walks a dotted path creating objects; returns the final object
/// map, or None when a non-null non-object blocks the way.
fn ensure_object_at<'a>(value: &'a mut Value, path: &[&str]) -> Option<&'a mut Map<String, Value>> {
    let mut cur = value;
    for key in path {
        if !cur.is_object() {
            return None;
        }
        let map = cur.as_object_mut()?;
        let entry = map
            .entry((*key).to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if entry.is_null() {
            *entry = Value::Object(Map::new());
        }
        if !entry.is_object() {
            return None;
        }
        cur = entry;
    }
    cur.as_object_mut()
}

// --- Load-gating validators (Go load.go:287-301) ----------------------------

/// Hook events with their tool-carrying flag (Go `internal/hooks/events.go`).
const HOOK_EVENTS: &[(&str, bool)] = &[
    ("PreToolUse", true),
    ("PostToolUse", true),
    ("PostToolUseFailure", true),
    ("PermissionRequest", true),
    ("PermissionResult", true),
    ("SessionStart", false),
    ("SessionEnd", false),
    ("TurnStart", false),
    ("TurnEnd", false),
    ("StopFailure", false),
    ("Interrupt", false),
    ("PreCompact", false),
    ("PostCompact", false),
];

pub(crate) const PROMPT_NAMES: &[&str] = &["coder", "task", "plan", "summary", "title", "initialize"];

const KEYBINDING_ACTIONS: &[&str] = &[
    "quit",
    "help",
    "commands",
    "models",
    "effort",
    "suspend",
    "sessions",
    "tab",
    "toggle_yolo",
    "shift_tab",
    "new_session",
    "add_attachment",
    "cancel",
    "background",
    "details",
    "toggle_pills",
    "toggle_sidebar",
    "copy",
    "expand",
    "open",
    "session_parent",
    "session_sibling_prev",
    "session_sibling_next",
    "session_children_picker",
    "session_back",
    "session_forward",
    "session_tab_next",
    "session_tab_prev",
    "session_tab_close",
    "session_tab_reopen",
    "focus_sidebar",
    "focus_chat",
    "editor_send",
    "editor_open_editor",
    "editor_newline",
    "editor_add_image",
    "editor_paste_image",
    "editor_paste_text",
    "editor_mention",
    "editor_commands",
    "editor_attachment_delete",
    "editor_escape",
    "editor_history_prev",
    "editor_history_next",
    "editor_copy_selection",
    "editor_cut_selection",
    "editor_select_all",
];

/// Actions that support leader chords: `KEYBINDING_ACTIONS` minus
/// `editor_send` (Go `keybind.LeaderActions`).
const LEADER_ACTIONS: &[&str] = &[
    "quit",
    "help",
    "commands",
    "models",
    "effort",
    "sessions",
    "suspend",
    "toggle_yolo",
    "shift_tab",
    "tab",
    "new_session",
    "details",
    "toggle_pills",
    "toggle_sidebar",
    "focus_sidebar",
    "focus_chat",
    "add_attachment",
    "cancel",
    "background",
    "copy",
    "expand",
    "open",
    "session_parent",
    "session_sibling_prev",
    "session_sibling_next",
    "session_children_picker",
    "session_back",
    "session_forward",
    "session_tab_next",
    "session_tab_prev",
    "session_tab_close",
    "session_tab_reopen",
    "editor_open_editor",
    "editor_newline",
    "editor_add_image",
    "editor_paste_image",
    "editor_paste_text",
    "editor_mention",
    "editor_commands",
    "editor_attachment_delete",
    "editor_escape",
    "editor_history_prev",
    "editor_history_next",
    "editor_copy_selection",
    "editor_cut_selection",
    "editor_select_all",
];

fn fold_event(name: &str) -> String {
    name.chars()
        .filter(|c| *c != '_')
        .flat_map(char::to_lowercase)
        .collect()
}

fn validation(message: String) -> ConfigError {
    ConfigError::Validation(message)
}

/// The four load-gating validators in Go's order
/// (load.go:287-301). Factored out so the workspace-file trial
/// merge runs the exact post-merge gate set on its candidate.
fn run_validators(value: &mut Value) -> Result<(), ConfigError> {
    validate_hooks(value)?;
    validate_prompts(value)?;
    validate_coreutils(value)?;
    validate_keybindings(value)
}

fn validate_hooks(value: &mut Value) -> Result<(), ConfigError> {
    let hooks = match value.get_mut("hooks") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Object(map)) => map,
        Some(_) => {
            return Err(validation(
                "invalid hook configuration: hooks must be an object".to_string(),
            ));
        }
    };
    // Pass 1: normalize event names (Go mutates the map keys).
    let mut keys: Vec<String> = hooks.keys().cloned().collect();
    keys.sort();
    let mut normalized = Map::new();
    for key in keys {
        let Some((canonical, _)) = HOOK_EVENTS
            .iter()
            .find(|(name, _)| fold_event(name) == fold_event(&key))
        else {
            return Err(validation(format!(
                "invalid hook configuration: hook {key}: unknown event"
            )));
        };
        let list = hooks.remove(&key).expect("key collected above");
        let Value::Array(items) = list else {
            return Err(validation(format!(
                "invalid hook configuration: hook {key}: expected a list of hooks"
            )));
        };
        match normalized.get_mut(*canonical) {
            Some(Value::Array(existing)) => existing.extend(items),
            _ => {
                normalized.insert(canonical.to_string(), Value::Array(items));
            }
        }
    }
    *hooks = normalized;

    // Pass 2: command required, matcher rules, regex compiles.
    let mut events: Vec<String> = hooks.keys().cloned().collect();
    events.sort();
    for event in events {
        let has_tool = HOOK_EVENTS
            .iter()
            .find(|(name, _)| name == &event)
            .map(|(_, tool)| *tool)
            .unwrap_or(false);
        let Some(list) = hooks.get(&event).and_then(Value::as_array) else {
            continue;
        };
        for (index, item) in list.iter().enumerate() {
            if !item.is_object() && !item.is_null() {
                return Err(type_mismatch(
                    format!("hooks.{event}[{index}]"),
                    "object",
                    item,
                ));
            }
            if let Some(v) = item.get("command")
                && !v.is_null()
                && !v.is_string()
            {
                return Err(type_mismatch(
                    format!("hooks.{event}[{index}].command"),
                    "string",
                    v,
                ));
            }
            let command = item.get("command").and_then(Value::as_str).unwrap_or("");
            if command.is_empty() {
                return Err(validation(format!(
                    "invalid hook configuration: hook {event}[{index}]: command is required"
                )));
            }
            if let Some(v) = item.get("matcher")
                && !v.is_null()
                && !v.is_string()
            {
                return Err(type_mismatch(
                    format!("hooks.{event}[{index}].matcher"),
                    "string",
                    v,
                ));
            }
            let matcher = item.get("matcher").and_then(Value::as_str).unwrap_or("");
            if matcher.is_empty() {
                continue;
            }
            if !has_tool {
                return Err(validation(format!(
                    "invalid hook configuration: hook {event}[{index}]: matcher is only supported on tool events"
                )));
            }
            if let Err(err) = regex::Regex::new(matcher) {
                return Err(validation(format!(
                    "invalid hook configuration: hook {event}[{index}]: invalid matcher regex {}: {err}",
                    crate::gate::go_quote(matcher)
                )));
            }
        }
    }
    Ok(())
}

fn options_map(value: &Value) -> Option<&Map<String, Value>> {
    value.get("options").and_then(Value::as_object)
}

fn validate_prompts(value: &Value) -> Result<(), ConfigError> {
    let Some(options) = options_map(value) else {
        return Ok(());
    };
    let Some(prompts) = options.get("prompts") else {
        return Ok(());
    };
    if prompts.is_null() {
        return Ok(());
    }
    let Some(prompts) = prompts.as_object() else {
        return Err(validation(
            "invalid prompt configuration: options.prompts must be an object".to_string(),
        ));
    };
    let mut names: Vec<&str> = prompts.keys().map(String::as_str).collect();
    names.sort();
    for name in names {
        if let Some(v) = prompts.get(name)
            && !v.is_null()
            && !v.is_string()
        {
            return Err(type_mismatch(
                format!("options.prompts.{name}"),
                "string",
                v,
            ));
        }
        if !PROMPT_NAMES.contains(&name) {
            return Err(validation(format!(
                "invalid prompt configuration: unknown prompt {}, expected one of {}",
                crate::gate::go_quote(name),
                PROMPT_NAMES.join(", ")
            )));
        }
    }
    Ok(())
}

fn validate_coreutils(value: &Value) -> Result<(), ConfigError> {
    let Some(options) = options_map(value) else {
        return Ok(());
    };
    let Some(mode_value) = options.get("coreutils") else {
        return Ok(());
    };
    if mode_value.is_null() {
        return Ok(());
    }
    let Some(mode) = mode_value.as_str() else {
        return Err(type_mismatch("options.coreutils", "string", mode_value));
    };
    match mode {
        "" | "turtle" | "system" | "auto" | "off" => Ok(()),
        other => Err(validation(format!(
            "invalid coreutils configuration: unknown coreutils mode {}, expected turtle, system, auto, or off",
            crate::gate::go_quote(other)
        ))),
    }
}

fn validate_keybindings(value: &Value) -> Result<(), ConfigError> {
    let Some(options) = options_map(value) else {
        return Ok(());
    };
    let tui = match options.get("tui") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Object(map)) => map,
        Some(other) => return Err(type_mismatch("options.tui", "object", other)),
    };
    if let Some(leader_value) = tui.get("leader")
        && !leader_value.is_null()
        && !leader_value.is_string()
    {
        return Err(type_mismatch("options.tui.leader", "string", leader_value));
    }
    if let Some(leader) = tui.get("leader").and_then(Value::as_str)
        && !leader.is_empty()
        && leader.trim().is_empty()
    {
        return Err(validation(
            "invalid keybinding configuration: leader key must not be empty".to_string(),
        ));
    }
    let bindings = match tui.get("keybindings") {
        None | Some(Value::Null) => return Ok(()),
        Some(Value::Object(map)) => map,
        Some(other) => {
            return Err(type_mismatch("options.tui.keybindings", "object", other));
        }
    };
    let mut actions: Vec<&str> = bindings.keys().map(String::as_str).collect();
    actions.sort();
    for action in actions {
        let spec_value = bindings.get(action);
        if let Some(v) = spec_value
            && !v.is_null()
            && !v.is_string()
        {
            return Err(type_mismatch(
                format!("options.tui.keybindings.{action}"),
                "string",
                v,
            ));
        }
        let spec = spec_value.and_then(Value::as_str).unwrap_or("");
        if !KEYBINDING_ACTIONS.contains(&action) {
            return Err(validation(format!(
                "invalid keybinding configuration: unknown keybinding action {}, expected one of {}",
                crate::gate::go_quote(action),
                KEYBINDING_ACTIONS.join(", ")
            )));
        }
        if spec.trim().is_empty() {
            return Err(validation(format!(
                "invalid keybinding configuration: keybinding for {} must not be empty",
                crate::gate::go_quote(action)
            )));
        }
        let tokens: Vec<&str> = spec.split_whitespace().collect();
        if tokens.first() == Some(&"leader") {
            if tokens.len() != 2 {
                return Err(validation(format!(
                    "invalid keybinding configuration: invalid keybinding for {}: leader keybinding requires exactly one key after leader, got {}",
                    crate::gate::go_quote(action),
                    tokens.len() - 1
                )));
            }
            if !LEADER_ACTIONS.contains(&action) {
                return Err(validation(format!(
                    "invalid keybinding configuration: keybinding action {} does not support leader chords",
                    crate::gate::go_quote(action)
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    struct Fixture {
        root: PathBuf,
        working: PathBuf,
        env: DiscoveryEnv,
    }

    impl Fixture {
        fn system(&self) -> PathBuf {
            self.root.join("system").join("crush.json")
        }
        fn user(&self) -> PathBuf {
            self.root.join("user").join("crush.json")
        }
        fn data(&self) -> PathBuf {
            self.root.join("data").join("crush.json")
        }
        fn write(&self, path: &Path, content: &str) {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("create fixture dir");
            }
            std::fs::write(path, content).expect("write fixture");
        }
        fn load(&self) -> Result<LoadedConfig, ConfigError> {
            load_workspace_config_with_env(&self.working, Path::new(""), &self.env)
        }
        fn load_data_dir(&self, dd: &str) -> Result<LoadedConfig, ConfigError> {
            load_workspace_config_with_env(&self.working, Path::new(dd), &self.env)
        }
    }

    fn fixture(tag: &str) -> Fixture {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let root = std::env::temp_dir().join(format!(
            "crush-sup-configfile-{}-{tag}-{n}",
            std::process::id()
        ));
        let working = root.join("project");
        std::fs::create_dir_all(&working).expect("create working dir");
        let home = root.join("home");
        Fixture {
            env: DiscoveryEnv {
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

    fn marker(loaded: &LoadedConfig) -> Option<String> {
        loaded
            .value
            .get("marker")
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    #[test]
    fn config_file_precedence_rows_match_go() {
        // Row A: .crush.json beats crush.json beats data beats user
        // beats system for a shared scalar; disjoint keys deep-merge.
        let fx = fixture("rows-a");
        fx.write(&fx.system(), r#"{"marker":"system","sys_only":1}"#);
        fx.write(&fx.user(), r#"{"marker":"user","user_only":2}"#);
        fx.write(&fx.data(), r#"{"marker":"data","data_only":3}"#);
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        fx.write(
            &fx.working.join(".crush.json"),
            r#"{"marker":"project-dot"}"#,
        );
        let loaded = fx.load().expect("load row A");
        assert_eq!(marker(&loaded).as_deref(), Some("project-dot"));
        assert_eq!(loaded.value["sys_only"], json!(1));
        assert_eq!(loaded.value["user_only"], json!(2));
        assert_eq!(loaded.value["data_only"], json!(3));

        // Row B: without .crush.json, project crush.json still wins.
        let fx = fixture("rows-b");
        fx.write(&fx.user(), r#"{"marker":"user"}"#);
        fx.write(&fx.data(), r#"{"marker":"data"}"#);
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        assert_eq!(
            marker(&fx.load().expect("load row B")).as_deref(),
            Some("project")
        );

        // Row C: no project file: the global data config beats the
        // user config (Go: GlobalConfigData is appended after
        // GlobalConfig in lookupConfigs, so it merges later).
        let fx = fixture("rows-c");
        fx.write(&fx.system(), r#"{"marker":"system"}"#);
        fx.write(&fx.user(), r#"{"marker":"user"}"#);
        fx.write(&fx.data(), r#"{"marker":"data"}"#);
        assert_eq!(
            marker(&fx.load().expect("load row C")).as_deref(),
            Some("data")
        );

        // Row D: user beats system.
        let fx = fixture("rows-d");
        fx.write(&fx.system(), r#"{"marker":"system"}"#);
        fx.write(&fx.user(), r#"{"marker":"user"}"#);
        assert_eq!(
            marker(&fx.load().expect("load row D")).as_deref(),
            Some("user")
        );
        let _ = std::fs::remove_dir_all(&fx.root);
    }

    #[test]
    fn config_file_merge_semantics_match_go_jsons() {
        // Arrays concatenate, objects deep-merge, a later null does
        // not overwrite, and a scalar type mismatch is an error.
        let fx = fixture("merge");
        fx.write(&fx.user(), r#"{"a":1,"arr":[1],"n":{"x":1}}"#);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"a":null,"arr":[2],"n":{"y":2}}"#,
        );
        let loaded = fx.load().expect("merge load");
        assert_eq!(loaded.value["a"], json!(1), "null must not overwrite");
        assert_eq!(loaded.value["arr"], json!([1, 2]), "arrays concatenate");
        assert_eq!(loaded.value["n"], json!({"x": 1, "y": 2}));

        // Reverse direction (fix I1): an existing null yields to a
        // later non-null source, as in Go's mergeOrderedField
        // (`if target == nil { return source }`).
        let fx = fixture("merge-null-target");
        fx.write(&fx.user(), r#"{"a":null,"n":null,"arr":null}"#);
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"a":5,"n":{"x":1},"arr":[2]}"#,
        );
        let loaded = fx.load().expect("null-target merge must succeed");
        assert_eq!(loaded.value["a"], json!(5));
        assert_eq!(loaded.value["n"], json!({"x": 1}));
        assert_eq!(loaded.value["arr"], json!([2]));

        let fx = fixture("merge-mismatch");
        fx.write(&fx.user(), r#"{"a":true}"#);
        fx.write(&fx.working.join("crush.json"), r#"{"a":3}"#);
        let err = fx.load().expect_err("type mismatch must fail");
        assert!(
            err.to_string().contains("type mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn config_file_dir_chain_stop_rules() {
        // Non-git: the boundary is the working dir itself, so a
        // crush.json in the parent is never adopted.
        let fx = fixture("chain-nogit");
        fx.write(&fx.root.join("crush.json"), r#"{"marker":"parent"}"#);
        let loaded = fx.load().expect("load");
        assert_eq!(marker(&loaded), None, "parent config must not be adopted");

        // Git: the walk climbs to the worktree root (inclusive) but
        // not above it; the closer file wins.
        let fx = fixture("chain-git");
        let root_ws = fx.root.join("repo");
        let sub = root_ws.join("pkg").join("sub");
        std::fs::create_dir_all(&sub).expect("create sub");
        let git_ok = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(&root_ws)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if git_ok {
            fx.write(&fx.root.join("crush.json"), r#"{"marker":"above-root"}"#);
            fx.write(&root_ws.join("crush.json"), r#"{"marker":"repo-root"}"#);
            fx.write(&sub.join("crush.json"), r#"{"marker":"sub"}"#);
            let loaded = load_workspace_config_with_env(&sub, Path::new(""), &fx.env)
                .expect("git chain load");
            assert_eq!(marker(&loaded).as_deref(), Some("sub"));

            std::fs::remove_file(sub.join("crush.json")).expect("remove sub config");
            let loaded = load_workspace_config_with_env(&sub, Path::new(""), &fx.env)
                .expect("git chain load root");
            assert_eq!(
                marker(&loaded).as_deref(),
                Some("repo-root"),
                "walk must reach the git root but not above it"
            );
        }
        let _ = std::fs::remove_dir_all(&fx.root);
    }

    #[test]
    fn config_file_malformed_json_is_typed_error() {
        let fx = fixture("bad-json");
        let bad = fx.working.join("crush.json");
        fx.write(&bad, "{not valid json}");
        let err = fx.load().expect_err("malformed JSON must fail");
        assert!(
            matches!(err, ConfigError::InvalidJson { .. }),
            "expected InvalidJson, got {err:?}"
        );
        let text = err.to_string();
        assert!(text.contains("invalid JSON in config file"), "{text}");
        assert!(text.contains("crush.json"), "{text}");

        // Trailing data is invalid too (Go json.Valid).
        let fx = fixture("trailing");
        fx.write(&fx.working.join("crush.json"), "{} {}");
        assert!(matches!(fx.load(), Err(ConfigError::InvalidJson { .. })));

        // Unknown fields and duplicate keys are tolerated (last wins),
        // as with Go's decoder.
        let fx = fixture("tolerant");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"unknown":{"x":1},"a":1,"a":2}"#,
        );
        let loaded = fx.load().expect("tolerant load");
        assert_eq!(loaded.value["a"], json!(2));
        assert_eq!(loaded.value["unknown"]["x"], json!(1));
    }

    #[test]
    fn config_file_validators_gate_load_with_go_messages() {
        let cases: Vec<(&str, &str, Vec<&str>)> = vec![
            (
                "hook unknown event",
                r#"{"hooks":{"TurnEnds":[{"command":"true"}]}}"#,
                vec!["invalid hook configuration: hook TurnEnds: unknown event"],
            ),
            (
                "hook empty command",
                r#"{"hooks":{"PreToolUse":[{"matcher":"x"}]}}"#,
                vec!["invalid hook configuration: hook PreToolUse[0]: command is required"],
            ),
            (
                "hook lifecycle matcher",
                r#"{"hooks":{"TurnEnd":[{"command":"true","matcher":"^bash$"}]}}"#,
                vec!["matcher is only supported on tool events"],
            ),
            (
                "hook bad regex",
                r#"{"hooks":{"PreToolUse":[{"command":"true","matcher":"[invalid"}]}}"#,
                vec!["invalid matcher regex"],
            ),
            (
                "prompt unknown",
                r#"{"options":{"prompts":{"bogus":"x.md"}}}"#,
                vec![
                    "invalid prompt configuration: unknown prompt \"bogus\", expected one of coder, task, plan, summary, title, initialize",
                ],
            ),
            (
                "coreutils unknown",
                r#"{"options":{"coreutils":"bogus"}}"#,
                vec![
                    "invalid coreutils configuration: unknown coreutils mode \"bogus\", expected turtle, system, auto, or off",
                ],
            ),
            (
                "keybinding unknown action",
                r#"{"options":{"tui":{"keybindings":{"bogus":"ctrl+q"}}}}"#,
                vec!["invalid keybinding configuration: unknown keybinding action \"bogus\""],
            ),
            (
                "keybinding empty spec",
                r#"{"options":{"tui":{"keybindings":{"quit":"  "}}}}"#,
                vec!["keybinding for \"quit\" must not be empty"],
            ),
            (
                "keybinding leader blank",
                r#"{"options":{"tui":{"leader":" "}}}"#,
                vec!["leader key must not be empty"],
            ),
            (
                "keybinding leader unsupported",
                r#"{"options":{"tui":{"keybindings":{"editor_send":"leader x"}}}}"#,
                vec!["keybinding action \"editor_send\" does not support leader chords"],
            ),
            (
                "keybinding leader arity",
                r#"{"options":{"tui":{"keybindings":{"quit":"leader a b"}}}}"#,
                vec!["leader keybinding requires exactly one key after leader, got 2"],
            ),
        ];
        for (index, (name, content, needles)) in cases.iter().enumerate() {
            let fx = fixture(&format!("validator-{index}"));
            fx.write(&fx.working.join("crush.json"), content);
            let err = match fx.load() {
                Err(e) => e,
                Ok(v) => panic!("case {name}: expected rejection, loaded {v:?}"),
            };
            let text = err.to_string();
            for needle in needles {
                assert!(text.contains(needle), "case {name}: {text} lacks {needle}");
            }
        }

        // Hook event names normalize to canonical form (Go mutates
        // the map keys), and a valid keybinding passes.
        let fx = fixture("validator-ok");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"hooks":{"pre_tool_use":[{"command":"true"}]},"options":{"tui":{"keybindings":{"quit":"leader q"}},"coreutils":"auto","prompts":{"coder":"p.md"}}}"#,
        );
        let loaded = fx.load().expect("valid config loads");
        assert!(
            loaded.value["hooks"].get("PreToolUse").is_some(),
            "event must normalize: {}",
            loaded.value["hooks"]
        );
        // Relative prompt paths anchor to the config file's dir.
        assert_eq!(
            loaded.value["options"]["prompts"]["coder"],
            json!(fx.working.join("p.md").display().to_string())
        );
    }

    #[test]
    fn config_file_pure_defaults_filled() {
        let fx = fixture("defaults");
        let loaded = fx.load().expect("defaults load");
        let opts = &loaded.value["options"];
        let expected_data = fx.working.join(".crush");
        assert_eq!(
            opts["data_directory"],
            json!(expected_data.display().to_string())
        );
        assert_eq!(loaded.data_directory, expected_data);
        assert_eq!(opts["initialize_as"], json!("AGENTS.md"));
        assert_eq!(opts["tui"]["scrollbar"], json!("default"));
        assert_eq!(opts["tui"]["exit_banner"], json!("default"));
        assert!(
            opts["tui"]
                .get("diff_mode")
                .is_none_or(|v| v.is_null() || v == &json!(""))
        );
        assert_eq!(
            opts["attribution"],
            json!({"trailer_style": "assisted-by", "generated_with": true})
        );
        // Global context paths derive from the global config dir
        // (Go: Dir(GlobalConfig()) + its parent), which in this
        // fixture is <root>/user, not config_home.
        let mut global_ctx: Vec<String> = opts["global_context_paths"]
            .as_array()
            .expect("global_context_paths")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        global_ctx.sort();
        assert_eq!(
            global_ctx,
            vec![
                fx.root.join("AGENTS.md").display().to_string(),
                fx.root.join("user").join("CRUSH.md").display().to_string()
            ]
        );
        let cfg_home = fx.env.config_home.display().to_string();
        // Context paths: all 16 Go defaults, sorted and deduped.
        let ctx: Vec<&str> = opts["context_paths"]
            .as_array()
            .expect("context_paths")
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        for required in [
            ".github/copilot-instructions.md",
            ".cursorrules",
            ".cursor/rules/",
            "CLAUDE.md",
            "CLAUDE.local.md",
            "GEMINI.md",
            "gemini.md",
            "crush.md",
            "crush.local.md",
            "Crush.md",
            "Crush.local.md",
            "CRUSH.md",
            "CRUSH.local.md",
            "AGENTS.md",
            "agents.md",
            "Agents.md",
        ] {
            assert!(ctx.contains(&required), "missing context path {required}");
        }
        let mut sorted = ctx.clone();
        sorted.sort();
        assert_eq!(ctx, sorted, "context paths sorted");
        // Skills and agents defaults.
        let strings_of = |key: &str| -> Vec<String> {
            opts[key]
                .as_array()
                .expect(key)
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect()
        };
        let skills = strings_of("skills_paths");
        assert!(
            skills.contains(&format!("{cfg_home}/crush/skills")),
            "{skills:?}"
        );
        assert!(skills.contains(&fx.working.join(".crush/skills").display().to_string()));
        let agents = strings_of("agents_paths");
        assert!(
            agents.contains(&format!("{cfg_home}/crush/agents")),
            "{agents:?}"
        );
        assert!(agents.contains(&fx.working.join(".crush/agents").display().to_string()));
        // Empty maps materialize as in Go's setDefaults.
        assert_eq!(loaded.value["providers"], json!({}));
        assert_eq!(loaded.value["mcp"], json!({}));
        assert_eq!(loaded.value["models"], json!({}));

        // Explicit relative data_dir resolves against working dir.
        let loaded = fx.load_data_dir("state").expect("data dir load");
        assert_eq!(loaded.data_directory, fx.working.join("state"));

        // Orphaned MCP oauth-only entries are pruned; real ones stay.
        let fx = fixture("defaults-orphan");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"mcp":{"orphan":{"oauth_token":{"access_token":"x"}},"real":{"type":"http","url":"https://example.com/mcp"}}}"#,
        );
        let loaded = fx.load().expect("orphan load");
        assert!(loaded.value["mcp"].get("orphan").is_none());
        assert!(loaded.value["mcp"].get("real").is_some());
    }

    #[test]
    fn config_file_workspace_file_merges_last() {
        let fx = fixture("workspace-file");
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        fx.write(
            &fx.working.join(".crush").join("crush.json"),
            r#"{"marker":"workspace"}"#,
        );
        let loaded = fx.load().expect("workspace merge load");
        assert_eq!(marker(&loaded).as_deref(), Some("workspace"));
        assert_eq!(loaded.data_directory, fx.working.join(".crush"));
        assert!(
            loaded
                .loaded_paths
                .iter()
                .any(|p| p.ends_with(".crush/crush.json")),
            "{:?}",
            loaded.loaded_paths
        );
    }

    #[test]
    fn config_file_catwalk_v2_migration_in_memory() {
        let fx = fixture("catwalk");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"providers":{"p":{"models":[{"id":"m","cost_per_1m_in":1,"cost_per_1m_out":2,"supports_attachments":true,"can_reason":true,"reasoning_levels":["low","xhigh"],"default_reasoning_effort":"low"}]}}}"#,
        );
        let loaded = fx.load().expect("catwalk load");
        let model = &loaded.value["providers"]["p"]["models"][0];
        assert_eq!(model["pricing"], json!({"input": 1, "output": 2}));
        assert!(model.get("cost_per_1m_in").is_none());
        assert_eq!(model["capabilities"]["vision"], json!(true));
        assert_eq!(
            model["reasoning"],
            json!({
                "thinking": "toggleable",
                "effort_levels": [
                    {"value": "low", "display": "Low"},
                    {"value": "xhigh", "display": "X-High"}
                ],
                "default_effort_level": "low"
            })
        );
    }

    #[test]
    fn config_file_crushrc_only_dir_defaults_and_warns() {
        let fx = fixture("crushrc-only");
        fx.write(
            &fx.working.join("crushrc"),
            "provider openai { api_key = \"ignored\" }\n",
        );
        let loaded = fx.load().expect("crushrc-only must load defaults");
        assert!(
            loaded.warnings.iter().any(|w| w.contains("crushrc")),
            "{:?}",
            loaded.warnings
        );
        assert_eq!(loaded.value["options"]["initialize_as"], json!("AGENTS.md"));

        // Both files: JSON loads, crushrc content is ignored entirely.
        fx.write(&fx.working.join(".crushrc"), "!!! not even evaluated !!!\n");
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"json-wins"}"#);
        let loaded = fx.load().expect("both files load");
        assert_eq!(marker(&loaded).as_deref(), Some("json-wins"));
    }

    #[test]
    fn config_file_cutover_switch_values() {
        for (value, expected) in [
            // Step-1b cutover: default ON; only explicit false is off.
            (None, true),
            (Some(""), true),
            (Some("0"), false),
            (Some("false"), false),
            (Some("False"), false),
            (Some("FALSE"), false),
            (Some("f"), false),
            (Some("F"), false),
            (Some("bogus"), true),
            (Some("1"), true),
            (Some("true"), true),
            (Some("True"), true),
            (Some("TRUE"), true),
            (Some("t"), true),
            (Some("T"), true),
        ] {
            assert_eq!(
                config_file_mode_enabled_for_value(value),
                expected,
                "{value:?}"
            );
        }
        // Client-sent env entries win over process env.
        assert!(config_file_mode_enabled_for_workspace_env(&[
            "CRUSH_SUPERVISOR_CONFIG_FILE=1".to_string()
        ]));
        assert!(!config_file_mode_enabled_for_workspace_env(&[
            "CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()
        ]));
    }

    #[test]
    fn config_file_atomic_write_success_perm_and_no_litter() {
        let fx = fixture("atomic-ok");
        let dir = fx.root.join("atomic-target");
        std::fs::create_dir_all(&dir).expect("target dir");
        let path = dir.join("crush.json");
        write_config_field(&path, "providers.openai.api_key", &json!("sekrit"))
            .expect("write new field");
        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read back"))
                .expect("parse");
        assert_eq!(parsed["providers"]["openai"]["api_key"], json!("sekrit"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).expect("stat").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "config writes are 0600 (Go store parity)");
        }

        write_config_field(&path, "options.debug", &json!(true)).expect("second write");
        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read back"))
                .expect("parse");
        assert_eq!(parsed["providers"]["openai"]["api_key"], json!("sekrit"));
        assert_eq!(parsed["options"]["debug"], json!(true));

        let entries: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .collect();
        assert_eq!(entries.len(), 1, "no temp litter: {entries:?}");
    }

    /// Task 4 fix (I4): the copilot/xai oauth+api_key pair lands
    /// under ONE rename — an injected writer failure leaves BOTH
    /// fields at their previous values (never a new oauth beside
    /// a stale api_key).
    #[test]
    fn config_file_write_config_fields_joint_atomic_pair() {
        let fx = fixture("atomic-fields");
        let dir = fx.root.join("atomic-target");
        std::fs::create_dir_all(&dir).expect("target dir");
        let path = dir.join("crush.json");
        std::fs::write(
            &path,
            r#"{"providers":{"copilot":{"oauth":{"access_token":"old"},"api_key":"old"}}}"#,
        )
        .expect("seed");
        let new_oauth = json!({"access_token":"new"});
        let fields: [(&str, &Value); 2] = [
            ("providers.copilot.oauth", &new_oauth),
            ("providers.copilot.api_key", &json!("new")),
        ];
        let result = write_config_fields_with_writer(&path, &fields, &|_, _| {
            Err(std::io::Error::other("injected joint write failure"))
        });
        assert!(result.is_err(), "injected failure surfaces");
        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read back"))
                .expect("parse");
        assert_eq!(
            parsed["providers"]["copilot"]["oauth"]["access_token"],
            json!("old"),
            "oauth unchanged on joint failure: {parsed}"
        );
        assert_eq!(
            parsed["providers"]["copilot"]["api_key"],
            json!("old"),
            "api_key unchanged on joint failure: {parsed}"
        );
        // Success path lands both fields together.
        write_config_fields(&path, &fields).expect("joint write");
        let parsed: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read back"))
                .expect("parse");
        assert_eq!(
            parsed["providers"]["copilot"]["oauth"]["access_token"],
            json!("new")
        );
        assert_eq!(parsed["providers"]["copilot"]["api_key"], json!("new"));
        let entries: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .collect();
        assert_eq!(entries.len(), 1, "no temp litter: {entries:?}");
    }

    #[test]
    fn config_file_atomic_write_failure_leaves_original_intact() {
        let fx = fixture("atomic-fail");
        let dir = fx.root.join("atomic-target");
        std::fs::create_dir_all(&dir).expect("target dir");
        let path = dir.join("crush.json");
        std::fs::write(&path, r#"{"orig":1}"#).expect("seed");
        let result = write_config_field_with_writer(&path, "orig", &json!(2), &|_, _| {
            Err(std::io::Error::other("injected write failure"))
        });
        assert!(result.is_err(), "injected failure must surface");
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            r#"{"orig":1}"#
        );
        let litter: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp"))
            .collect();
        assert!(litter.is_empty(), "temp litter: {litter:?}");
    }

    #[test]
    fn config_file_typed_field_gates_reject_malformed_known_fields() {
        // Fix I2: fields the loader reads must gate with a typed
        // error on type mismatch (Go json.Unmarshal parity,
        // load.go:1181), never silently load/default. Each row:
        // (case name, project config, expected field path).
        let cases: Vec<(&str, &str, &str)> = vec![
            (
                "options non-object",
                r#"{"options":"x"}"#,
                "options: expected object",
            ),
            (
                "tui non-object",
                r#"{"options":{"tui":"x"}}"#,
                "options.tui: expected object",
            ),
            (
                "coreutils non-string",
                r#"{"options":{"coreutils":123}}"#,
                "options.coreutils: expected string",
            ),
            (
                "context_paths non-array",
                r#"{"options":{"context_paths":"x"}}"#,
                "options.context_paths: expected array of strings",
            ),
            (
                "context_paths entry non-string",
                r#"{"options":{"context_paths":[1]}}"#,
                "options.context_paths[0]: expected string",
            ),
            (
                "skills_paths entry non-string",
                r#"{"options":{"skills_paths":[true]}}"#,
                "options.skills_paths[0]: expected string",
            ),
            (
                "agents_paths non-array",
                r#"{"options":{"agents_paths":5}}"#,
                "options.agents_paths: expected array of strings",
            ),
            (
                "global_context_paths entry non-string",
                r#"{"options":{"global_context_paths":[5]}}"#,
                "options.global_context_paths[0]: expected string",
            ),
            (
                "data_directory non-string",
                r#"{"options":{"data_directory":5}}"#,
                "options.data_directory: expected string",
            ),
            (
                "scrollbar non-string",
                r#"{"options":{"tui":{"scrollbar":5}}}"#,
                "options.tui.scrollbar: expected string",
            ),
            (
                "attribution non-object",
                r#"{"options":{"attribution":"x"}}"#,
                "options.attribution: expected object",
            ),
            (
                "initialize_as non-string",
                r#"{"options":{"initialize_as":5}}"#,
                "options.initialize_as: expected string",
            ),
            (
                "providers non-object",
                r#"{"providers":"x"}"#,
                "providers: expected object",
            ),
            (
                "mcp entry non-object",
                r#"{"mcp":{"bad":5}}"#,
                "mcp.bad: expected object",
            ),
            (
                "hook matcher non-string",
                r#"{"hooks":{"PreToolUse":[{"command":"true","matcher":123}]}}"#,
                "hooks.PreToolUse[0].matcher: expected string",
            ),
            (
                "hook command non-string",
                r#"{"hooks":{"PreToolUse":[{"command":123}]}}"#,
                "hooks.PreToolUse[0].command: expected string",
            ),
            (
                "hook entry non-object",
                r#"{"hooks":{"PreToolUse":[5]}}"#,
                "hooks.PreToolUse[0]: expected object",
            ),
            (
                "keybinding spec non-string",
                r#"{"options":{"tui":{"keybindings":{"quit":123}}}}"#,
                "options.tui.keybindings.quit: expected string",
            ),
            (
                "keybindings non-object",
                r#"{"options":{"tui":{"keybindings":"x"}}}"#,
                "options.tui.keybindings: expected object",
            ),
            (
                "leader non-string",
                r#"{"options":{"tui":{"leader":5}}}"#,
                "options.tui.leader: expected string",
            ),
            (
                "prompt value non-string",
                r#"{"options":{"prompts":{"coder":5}}}"#,
                "options.prompts.coder: expected string",
            ),
        ];
        for (index, (name, content, needle)) in cases.iter().enumerate() {
            let fx = fixture(&format!("typed-gate-{index}"));
            fx.write(&fx.working.join("crush.json"), content);
            let err = match fx.load() {
                Err(e) => e,
                Ok(_) => panic!("case {name}: expected typed rejection, loaded ok"),
            };
            assert!(
                matches!(err, ConfigError::TypeMismatch { .. }),
                "case {name}: expected TypeMismatch, got {err:?}"
            );
            let text = err.to_string();
            assert!(
                text.contains(&format!("invalid config field {needle}")),
                "case {name}: {text} lacks {needle}"
            );
        }
    }

    #[test]
    fn config_file_atomic_create_new_collision_preserves_sentinel() {
        // Fix I3+M4: temp creation is create_new (O_EXCL) at mode
        // 0o600; a same-name pre-existing temp is never truncated
        // or removed, and the destination stays intact.
        let fx = fixture("atomic-collision");
        let dir = fx.root.join("atomic-target");
        std::fs::create_dir_all(&dir).expect("target dir");
        let path = dir.join("crush.json");
        std::fs::write(&path, r#"{"orig":1}"#).expect("seed dest");
        let sentinel = dir.join(".crush.json.forced.tmp");
        std::fs::write(&sentinel, "sentinel").expect("seed sentinel");
        let result = atomic_write_file_with_tmp_name(
            &path,
            br#"{"orig":2}"#,
            0o600,
            ".crush.json.forced.tmp",
        );
        assert!(result.is_err(), "create_new collision must error");
        assert_eq!(
            std::fs::read_to_string(&sentinel).expect("read sentinel"),
            "sentinel",
            "pre-existing temp must not be truncated or removed"
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("read dest"),
            r#"{"orig":1}"#,
            "destination must stay intact"
        );
    }

    #[test]
    fn config_file_null_entries_load_as_go_zero_values() {
        // Fix round 2 Gap A: Go encoding/json unmarshals null
        // into a string/struct element as the zero value with no
        // error, so null array entries and null MCP entries load.
        let fx = fixture("null-context-entry");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"context_paths":[null]}}"#,
        );
        let loaded = fx.load().expect("null context entry must load");
        let ctx = loaded.value["options"]["context_paths"]
            .as_array()
            .expect("context_paths array");
        assert!(
            ctx.iter().any(|v| v == &json!("")),
            "null entry must become empty string: {ctx:?}"
        );

        let fx = fixture("null-mcp-entry");
        fx.write(&fx.working.join("crush.json"), r#"{"mcp":{"x":null}}"#);
        let loaded = fx.load().expect("null mcp entry must load");
        assert!(
            loaded.value["mcp"].get("x").is_some_and(Value::is_null),
            "zero MCP entry retained as null: {}",
            loaded.value["mcp"]
        );
    }

    #[test]
    fn config_file_workspace_type_error_keeps_prior_validation_gates() {
        // Fix round 2 Gap B, case 1: a TypeMismatch introduced by
        // the workspace file (validator-gated field, coreutils)
        // keeps the pre-workspace config with a warning, as Go's
        // ignored loadFromBytes unmarshal error does.
        let fx = fixture("ws-type-keep-prior");
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        fx.write(
            &fx.working.join(".crush").join("crush.json"),
            r#"{"marker":"workspace","options":{"coreutils":123}}"#,
        );
        let loaded = fx.load().expect("workspace type error must keep prior");
        assert_eq!(marker(&loaded).as_deref(), Some("project"));
        assert!(
            loaded
                .warnings
                .iter()
                .any(|w| w.contains("ignoring workspace config")),
            "{:?}",
            loaded.warnings
        );

        // Case 2: a semantic Validation error in the workspace
        // file still gates the whole load.
        let fx = fixture("ws-semantic-gates");
        fx.write(&fx.working.join("crush.json"), r#"{"marker":"project"}"#);
        fx.write(
            &fx.working.join(".crush").join("crush.json"),
            r#"{"options":{"prompts":{"bogus":"x.md"}}}"#,
        );
        let err = fx.load().expect_err("workspace semantic error must gate");
        assert!(
            matches!(err, ConfigError::Validation(_)),
            "expected Validation, got {err:?}"
        );
        assert!(
            err.to_string().contains("invalid prompt configuration"),
            "{err}"
        );

        // Case 3: the same type error in a main (non-workspace)
        // file still hard-fails with TypeMismatch.
        let fx = fixture("main-type-gates");
        fx.write(
            &fx.working.join("crush.json"),
            r#"{"options":{"coreutils":123}}"#,
        );
        let err = fx.load().expect_err("main-file type error must gate");
        assert!(
            matches!(err, ConfigError::TypeMismatch { .. }),
            "expected TypeMismatch, got {err:?}"
        );
    }
}
