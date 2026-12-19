//! Git repository inspection helpers mirroring `internal/gitutil`.
//! Branch detection reads `.git/HEAD` directly rather than shelling out,
//! matching Go's tolerance for unusual repository layouts. Worktree
//! operations shell out to Git like Go's `internal/gitutil/worktree.go`.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::workspace::clean_lexically;

/// A failed Git invocation, mirroring Go `gitutil.Error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitError {
    pub operation: String,
    pub message: String,
}

impl fmt::Display for GitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            write!(f, "git worktree {} failed", self.operation)
        } else {
            f.write_str(&self.message)
        }
    }
}

impl std::error::Error for GitError {}

/// One entry of `git worktree list`, mirroring Go `gitutil.Worktree`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GitWorktree {
    pub path: String,
    pub head: String,
    pub branch: String,
    pub bare: bool,
    pub detached: bool,
    pub locked: bool,
    pub prunable: bool,
    pub main: bool,
}

/// Runs Git in `dir`, returning stdout on success. A non-zero exit
/// carries the trimmed stderr as its message, or Git's exit status
/// text when stderr is empty.
fn git(dir: &Path, args: &[&str]) -> Result<String, GitError> {
    let operation = args.join(" ");
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|e| GitError {
            operation: operation.clone(),
            message: e.to_string(),
        })?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).into_owned());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut message = stderr.trim().to_string();
    if message.is_empty() {
        message = exit_status_text(output.status);
    }
    Err(GitError { operation, message })
}

/// Go `exec.ExitError` text for a non-zero status (used when stderr
/// is empty).
fn exit_status_text(status: std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exit status {code}"),
        None => "signal".to_string(),
    }
}

/// Runs Git in `dir` and returns the exit code alongside stdout. A
/// non-zero exit is data, not an error; only failure to run Git at
/// all is an error. Mirrors Go `gitutil.gitExit`.
fn git_exit(dir: &Path, args: &[&str]) -> Result<(i32, String), GitError> {
    let operation = args.join(" ");
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .map_err(|e| GitError {
            operation: operation.clone(),
            message: e.to_string(),
        })?;
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    match output.status.code() {
        Some(code) => Ok((code, stdout)),
        None => Ok((-1, stdout)),
    }
}

/// Absolute root of the Git repository containing `dir`, cleaned
/// lexically. Mirrors Go `gitutil.RepoRoot`.
pub fn repo_root(dir: &Path) -> Result<PathBuf, String> {
    let out = git(dir, &["rev-parse", "--show-toplevel"])
        .map_err(|e| format!("not a git repository: {e}"))?;
    let root = out.trim();
    if root.is_empty() {
        return Err(format!("not a git repository: {}", dir.display()));
    }
    Ok(clean_lexically(Path::new(root)))
}

/// Lists the worktrees of the repository containing `dir`, parsed from
/// `git worktree list --porcelain`. The primary worktree is first and
/// marked [`GitWorktree::main`]. Mirrors Go `gitutil.ListWorktrees`.
pub fn list_worktrees(dir: &Path) -> Result<Vec<GitWorktree>, String> {
    let out = git(dir, &["worktree", "list", "--porcelain"]).map_err(|e| e.to_string())?;
    Ok(parse_worktree_porcelain(&out))
}

/// Parses `git worktree list --porcelain` output into worktree entries.
fn parse_worktree_porcelain(out: &str) -> Vec<GitWorktree> {
    let mut result: Vec<GitWorktree> = Vec::new();
    let mut current: Option<GitWorktree> = None;
    let flush = |current: &mut Option<GitWorktree>, result: &mut Vec<GitWorktree>| {
        if let Some(entry) = current.take() {
            result.push(entry);
        }
    };
    for raw in out.split('\n') {
        let line = raw.trim();
        if line.is_empty() {
            flush(&mut current, &mut result);
            continue;
        }
        let (key, value) = match line.split_once(' ') {
            Some((key, value)) => (key, value),
            None => (line, ""),
        };
        if key == "worktree" {
            flush(&mut current, &mut result);
            current = Some(GitWorktree {
                path: value.to_string(),
                ..Default::default()
            });
            continue;
        }
        let Some(entry) = current.as_mut() else {
            continue;
        };
        match key {
            "HEAD" => entry.head = value.to_string(),
            "branch" => {
                entry.branch = value
                    .strip_prefix("refs/heads/")
                    .unwrap_or(value)
                    .to_string()
            }
            "bare" => entry.bare = true,
            "detached" => entry.detached = true,
            "locked" => entry.locked = true,
            "prunable" => entry.prunable = true,
            _ => {}
        }
    }
    flush(&mut current, &mut result);
    if let Some(first) = result.first_mut() {
        first.main = true;
    }
    result
}

/// Adds a worktree at `path`. When `create` is true a new branch named
/// `branch` is created; otherwise `branch` (when non-empty) is checked
/// out as-is. Mirrors Go `gitutil.AddWorktree`.
pub fn add_worktree(dir: &Path, path: &Path, branch: &str, create: bool) -> Result<(), String> {
    let mut args: Vec<String> = vec!["worktree".to_string(), "add".to_string()];
    if create {
        if branch.is_empty() {
            return Err(GitError {
                operation: "worktree add".to_string(),
                message: "a branch name is required to create a worktree".to_string(),
            }
            .to_string());
        }
        args.push("-b".to_string());
        args.push(branch.to_string());
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|e| format!("creating worktree parent directory: {e}"))?;
    args.push(path.to_string_lossy().into_owned());
    if !create && !branch.is_empty() {
        args.push(branch.to_string());
    }
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    git(dir, &arg_refs).map(|_| ()).map_err(|e| e.to_string())
}

/// Removes the worktree at `path`; `force` is needed for dirty or
/// untracked worktrees. Mirrors Go `gitutil.RemoveWorktree`.
pub fn remove_worktree(dir: &Path, path: &Path, force: bool) -> Result<(), String> {
    let mut args: Vec<String> = vec!["worktree".to_string(), "remove".to_string()];
    if force {
        args.push("--force".to_string());
    }
    args.push(path.to_string_lossy().into_owned());
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    git(dir, &arg_refs).map(|_| ()).map_err(|e| e.to_string())
}

/// Reports whether a local branch named `branch` exists. Mirrors Go
/// `gitutil.BranchExists`.
pub fn branch_exists(dir: &Path, branch: &str) -> Result<bool, String> {
    if !valid_branch_name(branch) {
        return Err(format!("invalid branch name {branch:?}"));
    }
    let refname = format!("refs/heads/{branch}");
    let (code, _) =
        git_exit(dir, &["show-ref", "--verify", "--quiet", &refname]).map_err(|e| e.to_string())?;
    match code {
        0 => Ok(true),
        1 => Ok(false),
        other => Err(GitError {
            operation: "show-ref".to_string(),
            message: format!("git show-ref exited with status {other}"),
        }
        .to_string()),
    }
}

/// Rejects branch names that cannot be used as a branch or directory
/// name before Git is invoked. Mirrors Go `gitutil.ValidBranchName`.
pub fn valid_branch_name(name: &str) -> bool {
    if name.is_empty()
        || name.len() > 128
        || name.starts_with('-')
        || name.ends_with('/')
        || name.ends_with('.')
        || name.contains("..")
        || name.chars().any(|c| " ~^:?*[\\".contains(c))
    {
        return false;
    }
    for part in name.split('/') {
        if part.is_empty() || part.starts_with('.') || part.ends_with(".lock") {
            return false;
        }
    }
    if name.chars().any(|r| r <= ' ' || r == '\u{7f}') {
        return false;
    }
    true
}

/// Directory new worktrees for `root` are created in: a sibling
/// directory named after the repository. Mirrors Go
/// `gitutil.DefaultWorktreeDir`.
pub fn default_worktree_dir(root: &Path) -> PathBuf {
    let parent = root.parent().unwrap_or_else(|| Path::new(""));
    let base = root
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    parent.join(format!("{base}-worktrees"))
}

/// Current branch name for `dir`; empty when not in a Git repository,
/// HEAD is detached, or any error occurs.
pub fn current_branch(dir: &Path) -> String {
    let Some(git_dir) = find_git_dir(dir) else {
        return String::new();
    };
    let Ok(head) = fs::read(git_dir.join("HEAD")) else {
        return String::new();
    };
    let head = String::from_utf8_lossy(&head);
    head.trim()
        .strip_prefix("ref: refs/heads/")
        .unwrap_or_default()
        .to_string()
}

/// Walks up from `dir` looking for `.git`, resolving `gitdir:` pointer
/// files used by linked worktrees and submodules.
fn find_git_dir(dir: &Path) -> Option<PathBuf> {
    let mut dir = absolute(dir)?;
    loop {
        let git_path = dir.join(".git");
        if let Ok(meta) = fs::metadata(&git_path) {
            if meta.is_dir() {
                return Some(git_path);
            }
            let content = fs::read(&git_path).ok()?;
            let content = String::from_utf8_lossy(&content);
            let pointer = content.trim().strip_prefix("gitdir:")?;
            let target = Path::new(pointer.trim());
            if target.is_absolute() {
                return Some(clean_lexically(target));
            }
            return Some(clean_lexically(&dir.join(target)));
        }
        dir = dir.parent()?.to_path_buf();
    }
}

/// `filepath.Abs` parity: resolves relative paths against the process
/// working directory and cleans `.`/`..` lexically.
fn absolute(dir: &Path) -> Option<PathBuf> {
    let joined = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(dir)
    };
    Some(clean_lexically(&joined))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-gitutil-{}-{tag}-{n}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn git_available() -> bool {
        Command::new("git")
            .arg("--version")
            .output()
            .map(|out| out.status.success())
            .unwrap_or(false)
    }

    fn run_git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_SYSTEM", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn init_repo(dir: &Path) {
        run_git(dir, &["init", "-q"]);
        run_git(dir, &["symbolic-ref", "HEAD", "refs/heads/main"]);
        fs::write(dir.join("tracked.txt"), "hello\n").expect("write file");
        run_git(dir, &["add", "tracked.txt"]);
        run_git(
            dir,
            &[
                "-c",
                "user.email=a@b",
                "-c",
                "user.name=a",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-q",
                "-m",
                "init",
            ],
        );
    }

    #[test]
    fn current_branch_handles_repo_subdir_detached_and_errors() {
        if !git_available() {
            return;
        }
        let repo = temp_dir("repo");
        init_repo(&repo);
        assert_eq!(current_branch(&repo), "main");

        let sub = repo.join("sub");
        fs::create_dir_all(&sub).expect("create subdir");
        assert_eq!(current_branch(&sub), "main");

        run_git(&repo, &["checkout", "-q", "--detach"]);
        assert_eq!(current_branch(&repo), "");

        let plain = temp_dir("plain");
        assert_eq!(current_branch(&plain), "");

        let missing_head = temp_dir("missing-head");
        fs::create_dir_all(missing_head.join(".git")).expect("create .git dir");
        assert_eq!(current_branch(&missing_head), "");

        let garbage = temp_dir("garbage");
        fs::write(garbage.join(".git"), "garbage\n").expect("write .git file");
        assert_eq!(current_branch(&garbage), "");

        let _ = fs::remove_dir_all(&repo);
        let _ = fs::remove_dir_all(&plain);
        let _ = fs::remove_dir_all(&missing_head);
        let _ = fs::remove_dir_all(&garbage);
    }

    #[test]
    fn current_branch_follows_linked_worktree_and_relative_gitdir() {
        if !git_available() {
            return;
        }
        let repo = temp_dir("worktree-main");
        init_repo(&repo);
        let parent = temp_dir("worktree-parent");
        let linked = parent.join("linked");
        run_git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "linked-branch",
                linked.to_str().expect("utf-8 temp path"),
            ],
        );
        assert_eq!(current_branch(&linked), "linked-branch");

        let root = temp_dir("relative");
        let work = root.join("work");
        let real_git = root.join("realgit");
        fs::create_dir_all(&work).expect("create work dir");
        fs::create_dir_all(&real_git).expect("create real git dir");
        fs::write(real_git.join("HEAD"), "ref: refs/heads/relative-main\n").expect("write HEAD");
        fs::write(work.join(".git"), " gitdir: ../realgit \n").expect("write .git pointer");
        assert_eq!(current_branch(&work), "relative-main");

        let _ = fs::remove_dir_all(&repo);
        let _ = fs::remove_dir_all(&parent);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn valid_branch_name_rules() {
        for name in ["feature", "feature/new", "fix-123", "release.1"] {
            assert!(valid_branch_name(name), "{name}");
        }
        for name in [
            "",
            "-bad",
            "bad..name",
            "bad name",
            "a/.b",
            "a/",
            "foo.",
            "a//b",
            "a/b.lock",
            "head~1",
            "bad^name",
            "bad:name",
            "bad?name",
            "bad*name",
            "bad[0]",
            "bad\\name",
            "x.lock/",
            "line\nbreak",
            "del\u{7f}",
        ] {
            assert!(!valid_branch_name(name), "{name:?}");
        }
        let too_long = "a".repeat(129);
        assert!(!valid_branch_name(&too_long));
        assert!(valid_branch_name(&"a".repeat(128)));
    }

    #[test]
    fn porcelain_parser_reads_all_fields() {
        let out = "worktree /repo\nHEAD abc123\nbranch refs/heads/main\n\n\
worktree /wt\nHEAD def456\ndetached\nlocked reason here\nprunable gone\n\n\
worktree /bare\nbare\n\n";
        let entries = parse_worktree_porcelain(out);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].path, "/repo");
        assert_eq!(entries[0].head, "abc123");
        assert_eq!(entries[0].branch, "main");
        assert!(entries[0].main);
        assert!(!entries[0].bare && !entries[0].detached);
        assert_eq!(entries[1].path, "/wt");
        assert_eq!(entries[1].head, "def456");
        assert!(entries[1].branch.is_empty());
        assert!(entries[1].detached);
        assert!(entries[1].locked);
        assert!(entries[1].prunable);
        assert!(!entries[1].main);
        assert_eq!(entries[2].path, "/bare");
        assert!(entries[2].bare);
        assert!(!entries[2].main);
        assert!(parse_worktree_porcelain("").is_empty());
    }

    #[test]
    fn worktree_operations_roundtrip_and_errors() {
        if !git_available() {
            return;
        }
        let repo = temp_dir("wt-repo");
        init_repo(&repo);
        let sub = repo.join("sub");
        fs::create_dir_all(&sub).expect("create sub dir");
        let root = repo_root(&sub).expect("repo root from subdir");
        assert_eq!(root, clean_lexically(&repo));

        let entries = list_worktrees(&repo).expect("list initial");
        assert_eq!(entries.len(), 1);
        assert!(entries[0].main);
        assert_eq!(entries[0].branch, "main");
        assert!(!entries[0].head.is_empty());
        assert_eq!(
            clean_lexically(Path::new(&entries[0].path)),
            clean_lexically(&repo)
        );

        assert!(branch_exists(&repo, "main").expect("branch exists"));
        assert!(!branch_exists(&repo, "missing").expect("branch missing"));
        let err = branch_exists(&repo, "bad..name").expect_err("invalid branch");
        assert!(err.contains("invalid branch name"), "{err}");

        let default = default_worktree_dir(&repo);
        let expected = repo.parent().expect("repo parent").join(format!(
            "{}-worktrees",
            repo.file_name().expect("repo name").to_string_lossy()
        ));
        assert_eq!(default, expected);

        let feature = default.join("feature");
        add_worktree(&repo, &feature, "feature", true).expect("add feature");
        assert!(feature.join("tracked.txt").exists());
        assert!(branch_exists(&repo, "feature").expect("feature exists"));
        let entries = list_worktrees(&repo).expect("list with feature");
        assert_eq!(entries.len(), 2);
        let found = entries
            .iter()
            .find(|entry| clean_lexically(Path::new(&entry.path)) == clean_lexically(&feature))
            .expect("feature entry");
        assert_eq!(found.branch, "feature");
        assert!(!found.main);
        assert!(!found.detached);

        remove_worktree(&repo, &feature, false).expect("remove feature");
        let err = remove_worktree(&repo, &feature, false).expect_err("remove again");
        assert!(!err.is_empty());

        run_git(&repo, &["branch", "existing"]);
        let existing = default.join("existing");
        add_worktree(&repo, &existing, "existing", false).expect("add existing branch");
        let entries = list_worktrees(&repo).expect("list with existing");
        assert!(entries.iter().any(|entry| entry.branch == "existing"));
        remove_worktree(&repo, &existing, false).expect("remove existing");

        let err = add_worktree(&repo, &default.join("nobranch"), "", true)
            .expect_err("empty branch with create");
        assert!(
            err.contains("a branch name is required to create a worktree"),
            "{err}"
        );

        let plain = temp_dir("wt-plain");
        let err = repo_root(&plain).expect_err("plain dir is not a repo");
        assert!(err.starts_with("not a git repository:"), "{err}");

        let _ = fs::remove_dir_all(&default);
        let _ = fs::remove_dir_all(&repo);
        let _ = fs::remove_dir_all(&plain);
    }
}
