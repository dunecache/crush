//! Project initialization checks and prompt rendering, mirroring Go's
//! `internal/config/init.go` and `internal/agent/prompts.go`
//! (`InitializePrompt`).

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::tools;
use crate::workspace::clean_lexically;

/// Marker file written into the workspace data directory once the
/// project has been marked initialized (Go `InitFlagFilename`).
pub const INIT_FLAG_FILENAME: &str = "init";

/// Context filename rendered into the default initialization prompt
/// when `options.initialize_as` is unset (Go `defaultInitializeAs`).
pub const DEFAULT_INITIALIZE_AS: &str = "AGENTS.md";

/// Lowercased basenames of Go's `defaultContextPaths` that can appear
/// as direct children of the working directory (`.cursor/rules/` is a
/// directory entry and contributes no bare filename).
const CONTEXT_FILE_NAMES: &[&str] = &[
    "copilot-instructions.md",
    ".cursorrules",
    "claude.md",
    "claude.local.md",
    "gemini.md",
    "crush.md",
    "crush.local.md",
    "agents.md",
];

/// Go `templates/initialize.md.tpl`, embedded verbatim. Only the
/// `{{.Config.Options.InitializeAs}}` action is substituted.
const DEFAULT_INITIALIZE_PROMPT: &str = r#"Analyze this codebase and create/update **{{.Config.Options.InitializeAs}}** to help future agents work effectively in this repository.

**First**: Check if directory is empty or contains only config files. If so, stop and say "Directory appears empty or only contains config. Add source code first, then run this command to generate {{.Config.Options.InitializeAs}}."

**Goal**: Document what an agent needs to know to work in this codebase - commands, patterns, conventions, gotchas, overall architecture, how components fit together

**Discovery process**:

1. Check directory contents with `ls`
2. Look for existing rule files (`.cursor/rules/*.md`, `.cursorrules`, `.github/copilot-instructions.md`, `claude.md`, `agents.md`) - only read if they exist
3. Identify project type from config files and directory structure
4. Find build/test/lint commands from config files, scripts, Makefiles, or CI configs
5. Read representative source files to understand code patterns, architecture, control/data flow
6. If {{.Config.Options.InitializeAs}} exists, read and improve it

**Content to include**:

- Essential commands (build, test, run, deploy, etc.) - whatever is relevant for this project
- Code organization and structure, application architecture and control/data flow
- Naming conventions and style patterns
- Testing approach and patterns
- Important gotchas or non-obvious patterns
- Any project-specific context from existing rule files

**Note:** LLM agents learn and adapt to their context as they obtain it, so mentioning obvious details they would immediately pick up from reading a file or two is actively detrimental. Keep the principles of progressive disclosure in mind and focus primarily on non-obvious knowledge that saves the agent from trial-and-error discovery: gotchas, implicit conventions, commands with surprising flags, and context that isn't self-evident from the code in a single file.

**Format**: Clear markdown sections. Use your judgment on structure based on what you find. Aim for completeness over brevity - include everything an agent would need to know.

**Critical**: Only document what you actually observe. Never invent commands, patterns, or conventions. If you can't find something, don't include it.
"#;

/// Reports whether `working_dir` needs project initialization: no
/// `init` marker in `data_dir`, no default context file in
/// `working_dir`, and at least one visible entry. Mirrors Go
/// `config.ProjectNeedsInitialization`.
pub fn needs_initialization(working_dir: &Path, data_dir: &Path) -> Result<bool, String> {
    let marker = data_dir.join(INIT_FLAG_FILENAME);
    match fs::metadata(&marker) {
        Ok(_) => return Ok(false),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(format!("failed to check init flag file: {e}")),
    }

    if context_paths_exist(working_dir)
        .map_err(|e| format!("failed to check for context files: {e}"))?
    {
        return Ok(false);
    }

    let empty = tools::dir_has_no_visible_files(working_dir)
        .map_err(|e| format!("failed to check if directory is empty: {e}"))?;
    if empty {
        return Ok(false);
    }

    Ok(true)
}

/// Reports whether any default context file exists as a direct child
/// of `dir` (case-insensitive, directories excluded). Mirrors Go
/// `contextPathsExist`.
fn context_paths_exist(dir: &Path) -> std::io::Result<bool> {
    let mut files: Vec<String> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        if !is_dir {
            files.push(entry.file_name().to_string_lossy().to_lowercase());
        }
    }
    Ok(CONTEXT_FILE_NAMES
        .iter()
        .any(|name| files.iter().any(|file| file == name)))
}

/// Creates (truncating) the `init` marker file in `data_dir`. Mirrors
/// Go `config.MarkProjectInitialized` (no directory creation).
pub fn mark_initialized(data_dir: &Path) -> Result<(), String> {
    fs::File::create(data_dir.join(INIT_FLAG_FILENAME))
        .map(|_| ())
        .map_err(|e| format!("failed to create init flag file: {e}"))
}

/// Builds the project initialization prompt for `working_dir` under
/// `config`. Mirrors Go `agent.InitializePrompt`: the template is
/// either `options.prompts.initialize` (a file path) or the built-in
/// template, with every `{{.Config.Options.InitializeAs}}` action
/// replaced by `options.initialize_as` (default `AGENTS.md`).
pub fn init_prompt(working_dir: &Path, config: &Value) -> Result<String, String> {
    let initialize_as = config
        .get("options")
        .and_then(|o| o.get("initialize_as"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_INITIALIZE_AS);

    let configured = config
        .get("options")
        .and_then(|o| o.get("prompts"))
        .and_then(|p| p.get("initialize"))
        .and_then(Value::as_str)
        .unwrap_or("");

    let template = if configured.is_empty() {
        DEFAULT_INITIALIZE_PROMPT.to_string()
    } else {
        let expanded = expand_tilde(configured);
        let path = smart_join(working_dir, &expanded);
        fs::read_to_string(&path).map_err(|e| format!("reading initialize prompt: {e}"))?
    };

    Ok(template.replace("{{.Config.Options.InitializeAs}}", initialize_as))
}

/// Mirrors Go `home.Long`: expand a leading `~` (alone or before a
/// path separator) to the user's home directory.
fn expand_tilde(path: &str) -> String {
    let Some(home) = std::env::var_os("HOME") else {
        return path.to_string();
    };
    let home = home.to_string_lossy();
    if !path.starts_with('~') {
        return path.to_string();
    }
    if path.len() == 1 {
        return home.into_owned();
    }
    let rest = &path[1..];
    let Some(first) = rest.chars().next() else {
        return home.into_owned();
    };
    let is_separator = first == '/' || (cfg!(windows) && first == '\\');
    if is_separator {
        format!("{home}{rest}")
    } else {
        path.to_string()
    }
}

/// Mirrors Go `filepathext.SmartJoin`: an absolute path wins as-is;
/// a relative one joins `working_dir`; the result is lexically cleaned.
fn smart_join(working_dir: &Path, path: &str) -> PathBuf {
    let path = Path::new(path);
    if path.is_absolute() {
        clean_lexically(path)
    } else {
        clean_lexically(&working_dir.join(path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-project-init-{}-{tag}-{n}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn marker_file_or_directory_skips_initialization() {
        let work = temp_dir("work");
        fs::write(work.join("main.go"), "package main\n").expect("write visible file");
        let data = temp_dir("data");
        assert!(
            needs_initialization(&work, &data).expect("needs init"),
            "visible file with no marker needs init"
        );

        fs::write(data.join(INIT_FLAG_FILENAME), "").expect("write marker");
        assert!(!needs_initialization(&work, &data).expect("marker file"));

        let data_dir_marker = temp_dir("marker-dir");
        fs::create_dir(data_dir_marker.join(INIT_FLAG_FILENAME)).expect("marker directory");
        assert!(
            !needs_initialization(&work, &data_dir_marker).expect("marker directory counts"),
            "stat succeeds on a marker directory"
        );

        let _ = fs::remove_dir_all(&work);
        let _ = fs::remove_dir_all(&data);
        let _ = fs::remove_dir_all(&data_dir_marker);
    }

    #[test]
    fn context_files_any_case_skip_initialization() {
        for name in ["agents.md", "AGENTS.MD", "Claude.MD", ".CURSORRULES"] {
            let work = temp_dir("ctx");
            let data = temp_dir("data");
            fs::write(work.join(name), "context").expect("write context file");
            assert!(
                !needs_initialization(&work, &data).expect("context file"),
                "{name} must count as a context file"
            );
            let _ = fs::remove_dir_all(&work);
            let _ = fs::remove_dir_all(&data);
        }
    }

    #[test]
    fn ignored_only_or_empty_dirs_need_no_initialization() {
        // Only a fast-ignored directory.
        let hidden = temp_dir("dotcrush");
        let data = temp_dir("data");
        fs::create_dir_all(hidden.join(".crush")).expect("create .crush");
        fs::create_dir_all(hidden.join(".git")).expect("create .git");
        assert!(!needs_initialization(&hidden, &data).expect("fast ignored dirs"));
        let _ = fs::remove_dir_all(&hidden);
        let _ = fs::remove_dir_all(&data);

        // Only files ignored by the common patterns and root .gitignore.
        let ignored = temp_dir("ignored");
        let data = temp_dir("data");
        fs::write(ignored.join("foo.log"), "log").expect("log file");
        fs::write(ignored.join("Cargo.lock"), "lock").expect("lock file");
        fs::write(ignored.join(".gitignore"), ".*\nbuild/\ncustom.txt\n").expect("gitignore");
        fs::write(ignored.join("custom.txt"), "ignored").expect("custom ignored");
        fs::create_dir_all(ignored.join("build")).expect("build dir");
        assert!(!needs_initialization(&ignored, &data).expect("ignored files"));
        let _ = fs::remove_dir_all(&ignored);
        let _ = fs::remove_dir_all(&data);

        // Only an empty directory (nothing at all).
        let empty = temp_dir("empty");
        let data = temp_dir("data");
        assert!(!needs_initialization(&empty, &data).expect("empty dir"));
        let _ = fs::remove_dir_all(&empty);
        let _ = fs::remove_dir_all(&data);

        // A visible source file still needs initialization.
        let visible = temp_dir("visible");
        let data = temp_dir("data");
        fs::write(visible.join("main.go"), "package main\n").expect("main.go");
        assert!(needs_initialization(&visible, &data).expect("visible file"));
        let _ = fs::remove_dir_all(&visible);
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn unreadable_or_missing_dir_reports_error_prefix() {
        let missing = temp_dir("missing").join("nope");
        let data = temp_dir("data");
        let err = needs_initialization(&missing, &data).expect_err("missing workdir");
        assert!(
            err.starts_with("failed to check for context files:"),
            "{err}"
        );
        let err = tools::dir_has_no_visible_files(&missing).expect_err("missing dir helper");
        assert_eq!(err.kind(), ErrorKind::NotFound);

        // Marker path whose parent is a file fails with the stat prefix.
        let work = temp_dir("work");
        let parent = temp_dir("file-parent");
        let marker_parent = parent.join("not-a-dir");
        fs::write(&marker_parent, "x").expect("write file");
        let err = needs_initialization(&work, &marker_parent).expect_err("marker under file");
        assert!(err.starts_with("failed to check init flag file:"), "{err}");

        let _ = fs::remove_dir_all(&work);
        let _ = fs::remove_dir_all(&data);
        let _ = fs::remove_dir_all(&parent);
    }

    #[test]
    fn mark_initialized_creates_empty_file_and_fails_without_data_dir() {
        let data = temp_dir("data");
        mark_initialized(&data).expect("mark initialized");
        let marker = data.join(INIT_FLAG_FILENAME);
        assert_eq!(fs::metadata(&marker).expect("marker metadata").len(), 0);

        let missing = data.join("missing-subdir");
        let err = mark_initialized(&missing).expect_err("missing data dir");
        assert!(err.starts_with("failed to create init flag file:"), "{err}");

        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn default_prompt_and_custom_initialize_as() {
        let work = temp_dir("work");
        let prompt = init_prompt(&work, &json!({})).expect("default prompt");
        assert!(prompt.contains("AGENTS.md"));
        assert!(
            prompt.contains(
                "Analyze this codebase and create/update **AGENTS.md** to help future agents work effectively in this repository."
            ),
            "{prompt}"
        );
        assert!(!prompt.contains("{{.Config.Options.InitializeAs}}"));

        let config = json!({"options": {"initialize_as": "CRUSH.md"}});
        let prompt = init_prompt(&work, &config).expect("custom initialize_as");
        assert!(prompt.contains("**CRUSH.md**"));
        assert_eq!(prompt.matches("CRUSH.md").count(), 3);
        assert!(!prompt.contains("AGENTS.md"));
        assert!(!prompt.contains("{{.Config.Options.InitializeAs}}"));

        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn override_prompt_reads_relative_to_workspace_and_substitutes() {
        let work = temp_dir("work");
        fs::write(
            work.join("init-prompt.md"),
            "Generate {{.Config.Options.InitializeAs}} now.\n",
        )
        .expect("write prompt override");

        let config = json!({
            "options": {
                "initialize_as": "CLAUDE.md",
                "prompts": {"initialize": "init-prompt.md"},
            }
        });
        let prompt = init_prompt(&work, &config).expect("override prompt");
        assert_eq!(prompt, "Generate CLAUDE.md now.\n");

        let config = json!({
            "options": {"prompts": {"initialize": "missing-prompt.md"}}
        });
        let err = init_prompt(&work, &config).expect_err("missing override");
        assert!(err.starts_with("reading initialize prompt:"), "{err}");

        let _ = fs::remove_dir_all(&work);
    }
}
