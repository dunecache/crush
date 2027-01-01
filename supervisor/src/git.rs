//! Git read/query helpers for the workspace endpoints.
//!
//! Ports the pieces of Go `internal/gitutil` the server needs — the
//! current-branch reader (`branch.go`), and the worktree operations
//! (`worktree.go`) — plus the small amount of path logic the worktree
//! inventory in `internal/worktree` relies on. The inventory itself
//! lives in the workspace database (`worktrees` table); this module never
//! touches it, so callers own reconciliation ordering.
//!
//! The branch reader stays a filesystem walk (Go's deliberate choice:
//! cheaper and more tolerant than opening the repository, and it works
//! for a detached HEAD, submodule, or worktree `.git` file). Worktree
//! operations shell out to `git`, exactly as Go does, and surface Git's
//! own stderr message so the caller can show something actionable.

use std::path::{Path, PathBuf};
use std::process::Stdio;

use crate::proto::Worktree;

/// The current branch name of `dir`, or an empty string when `dir` is
/// not inside a Git repository or HEAD is detached — Go
/// `gitutil.CurrentBranch`.
pub fn current_branch(dir: &str) -> String {
    let Some(git_dir) = find_git_dir(Path::new(dir)) else {
        return String::new();
    };
    let head = match std::fs::read_to_string(git_dir.join("HEAD")) {
        Ok(head) => head,
        Err(_) => return String::new(),
    };
    // HEAD is either a symbolic ref ("ref: refs/heads/<branch>") or,
    // when detached, a raw commit hash. Only the former names a branch.
    match head.trim().strip_prefix("ref: refs/heads/") {
        Some(name) => name.to_string(),
        None => String::new(),
    }
}

/// Walks up from `dir` looking for a `.git` entry, resolving the
/// `gitdir:` pointer a worktree or submodule `.git` file carries — Go
/// `findGitDir`. `None` when `dir` is not inside a repository.
pub fn find_git_dir(dir: &Path) -> Option<PathBuf> {
    let mut current: PathBuf = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(dir)
    };
    loop {
        let git_path = current.join(".git");
        match std::fs::metadata(&git_path) {
            Ok(md) if md.is_dir() => return Some(git_path),
            Ok(_) => {
                let content = std::fs::read_to_string(&git_path).ok()?;
                let pointer = content.trim().strip_prefix("gitdir:")?;
                let pointer = pointer.trim();
                if pointer.is_empty() {
                    return None;
                }
                let path = Path::new(pointer);
                return Some(if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    current.join(path)
                });
            }
            Err(_) => {}
        }
        let parent = current.parent()?.to_path_buf();
        if parent == current {
            return None;
        }
        current = parent;
    }
}

/// The absolute root of the repository containing `dir` — Go
/// `gitutil.RepoRoot`.
pub async fn repo_root(dir: &str) -> Result<String, String> {
    let out = git(dir, &["rev-parse", "--show-toplevel"]).await?;
    let root = out.trim();
    if root.is_empty() {
        return Err(format!("not a git repository: {dir}"));
    }
    Ok(clean_path(root))
}

/// The repository's worktrees, primary first — Go
/// `gitutil.ListWorktrees`. The first entry is flagged `main`.
pub async fn list_worktrees(dir: &str) -> Result<Vec<Worktree>, String> {
    let out = git(dir, &["worktree", "list", "--porcelain"]).await?;
    Ok(parse_worktree_list(&out))
}

/// Parses `git worktree list --porcelain` output. Extracted so the
/// parser can be tested without a repository.
pub fn parse_worktree_list(out: &str) -> Vec<Worktree> {
    let mut result: Vec<Worktree> = Vec::new();
    let mut current: Option<Worktree> = None;
    for raw in out.split('\n') {
        let line = raw.trim();
        if line.is_empty() {
            if let Some(entry) = current.take() {
                result.push(entry);
            }
            continue;
        }
        let (key, value) = match line.split_once(' ') {
            Some((key, value)) => (key, value),
            None => (line, ""),
        };
        if key == "worktree" {
            if let Some(entry) = current.take() {
                result.push(entry);
            }
            current = Some(Worktree {
                path: value.to_string(),
                ..Worktree::default()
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
    if let Some(entry) = current.take() {
        result.push(entry);
    }
    if let Some(first) = result.first_mut() {
        first.main = true;
    }
    result
}

/// Creates a worktree at `path`. When `create` is true a new branch
/// named `branch` is created; otherwise the existing branch is checked
/// out (an empty `branch` lets Git choose a detached HEAD) — Go
/// `gitutil.AddWorktree`.
pub async fn add_worktree(
    dir: &str,
    path: &str,
    branch: &str,
    create: bool,
) -> Result<(), String> {
    if create && branch.is_empty() {
        return Err("a branch name is required to create a worktree".to_string());
    }
    if let Some(parent) = Path::new(path).parent()
        && let Err(e) = std::fs::create_dir_all(parent)
    {
        return Err(format!("creating worktree parent directory: {e}"));
    }
    let mut args: Vec<&str> = vec!["worktree", "add"];
    if create {
        args.push("-b");
        args.push(branch);
    }
    args.push(path);
    if !create && !branch.is_empty() {
        args.push(branch);
    }
    git(dir, &args).await.map(|_| ())
}

/// Removes a worktree; `force` is needed for worktrees with uncommitted
/// changes or untracked files — Go `gitutil.RemoveWorktree`.
pub async fn remove_worktree(dir: &str, path: &str, force: bool) -> Result<(), String> {
    let mut args: Vec<&str> = vec!["worktree", "remove"];
    if force {
        args.push("--force");
    }
    args.push(path);
    git(dir, &args).await.map(|_| ())
}

/// Whether a local branch named `branch` exists — Go
/// `gitutil.BranchExists`. The exit code is data here, so a "no" is not
/// an error.
pub async fn branch_exists(dir: &str, branch: &str) -> Result<bool, String> {
    if !valid_branch_name(branch) {
        return Err(format!("invalid branch name {branch:?}"));
    }
    let reference = format!("refs/heads/{branch}");
    let status = tokio::process::Command::new("git")
        .current_dir(dir)
        .args(["show-ref", "--verify", "--quiet", &reference])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map_err(|e| format!("git show-ref: {e}"))?;
    match status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        Some(code) => Err(format!("git show-ref exited with status {code}")),
        None => Err("git show-ref was terminated by a signal".to_string()),
    }
}

/// Rejects names that cannot be used as a branch or directory name
/// before Git is invoked (Git performs the authoritative check too) —
/// Go `gitutil.ValidBranchName`.
pub fn valid_branch_name(name: &str) -> bool {
    if name.is_empty()
        || name.len() > 128
        || name.starts_with('-')
        || name.ends_with('/')
        || name.ends_with('.')
        || name.contains("..")
        || name.contains([' ', '~', '^', ':', '?', '*', '[', '\\'])
    {
        return false;
    }
    for part in name.split('/') {
        if part.is_empty() || part.starts_with('.') || part.ends_with(".lock") {
            return false;
        }
    }
    !name.chars().any(|c| c <= ' ' || c == '\u{7f}')
}

/// The directory new worktrees for `repo_root` are created in: a
/// sibling directory named after the repository — Go
/// `gitutil.DefaultWorktreeDir`.
pub fn default_worktree_dir(repo_root: &str) -> String {
    let path = Path::new(repo_root);
    let parent = path.parent().unwrap_or_else(|| Path::new("/"));
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    parent
        .join(format!("{name}-worktrees"))
        .display()
        .to_string()
}

/// Lexical path cleaning (`filepath.Clean`), matching the same helper in
/// the skills module so both compare paths identically. Used to key the
/// worktree inventory on Git's own path spelling.
pub fn clean_dir(path: &str) -> String {
    clean_path(path)
}

/// Lexical path cleaning (`filepath.Clean`).
fn clean_path(path: &str) -> String {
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

/// Runs Git in `dir` and returns stdout; a non-zero exit becomes an
/// error carrying Git's stderr, mirroring Go's `git` helper.
async fn git(dir: &str, args: &[&str]) -> Result<String, String> {
    let output = tokio::process::Command::new("git")
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| format!("git {}: {e}", args.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            format!("git worktree {} failed", args.join(" "))
        } else {
            stderr
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "crush-git-{}-{}-{}",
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

    /// Runs Git synchronously for fixtures. Returns false when Git is not
    /// installed, so the suite skips rather than fails in a bare sandbox.
    fn git_fixture(dir: &Path, args: &[&str]) -> bool {
        std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    fn init_repo(dir: &Path) -> bool {
        // `git worktree add -b <branch>` needs a commit to base the new
        // branch on, so the fixture commits once (an empty tree is
        // enough: nothing here exercises file content).
        git_fixture(dir, &["init", "-q", "-b", "main"])
            && git_fixture(dir, &["config", "user.email", "t@example.com"])
            && git_fixture(dir, &["config", "user.name", "Test"])
            && git_fixture(dir, &["commit", "-q", "--allow-empty", "-m", "init"])
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    #[test]
    fn current_branch_reads_head_and_handles_detached_and_missing() {
        let root = tempdir("branch");
        if !init_repo(&root) {
            eprintln!("skipping: git not available");
            return;
        }
        assert_eq!(current_branch(&root.display().to_string()), "main");
        // A nested directory resolves through the walk-up.
        let nested = root.join("a/b");
        std::fs::create_dir_all(&nested).expect("nested");
        assert_eq!(current_branch(&nested.display().to_string()), "main");
        // Detached HEAD (a raw hash in HEAD) names no branch.
        std::fs::write(root.join(".git/HEAD"), "0123456789abcdef\n").expect("detach");
        assert_eq!(current_branch(&root.display().to_string()), "");
        // A non-repository directory is empty, not an error.
        let outside = tempdir("branch-outside");
        assert_eq!(current_branch(&outside.display().to_string()), "");
    }

    #[test]
    fn find_git_dir_resolves_a_gitdir_pointer() {
        let root = tempdir("gitdir");
        std::fs::create_dir_all(root.join("real")).expect("real dir");
        std::fs::write(root.join(".git"), "gitdir: ./real\n").expect("pointer");
        let found = find_git_dir(&root).expect("git dir");
        assert!(found.ends_with("real"), "{found:?}");
    }

    #[test]
    fn parse_worktree_list_matches_git_porcelain_output() {
        let out = "worktree /repo\nHEAD abc123\nbranch refs/heads/main\n\nworktree /repo-worktrees/topic\nHEAD def456\ndetached\n\nworktree /repo-worktrees/locked\nHEAD 0\nbranch refs/heads/locked\nlocked\nprunable\n";
        let entries = parse_worktree_list(out);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].path, "/repo");
        assert!(entries[0].main);
        assert_eq!(entries[0].branch, "main");
        assert_eq!(entries[0].head, "abc123");
        assert!(entries[1].detached);
        assert!(entries[1].branch.is_empty());
        assert_eq!(entries[1].head, "def456");
        assert!(entries[2].locked);
        assert!(entries[2].prunable);
        assert!(!entries[2].main);
    }

    #[test]
    fn valid_branch_name_matches_go_rules() {
        assert!(valid_branch_name("topic"));
        assert!(valid_branch_name("feat/thing-1"));
        assert!(!valid_branch_name(""));
        assert!(!valid_branch_name("-x"));
        assert!(!valid_branch_name("a..b"));
        assert!(!valid_branch_name("a/b/"));
        assert!(!valid_branch_name("/a"));
        assert!(!valid_branch_name("a b"));
        assert!(!valid_branch_name("a/.hidden"));
        assert!(!valid_branch_name("a/x.lock"));
        assert!(!valid_branch_name(&"a".repeat(129)));
    }

    #[test]
    fn default_worktree_dir_is_a_sibling() {
        assert_eq!(default_worktree_dir("/home/u/repo"), "/home/u/repo-worktrees");
    }

    #[test]
    fn worktree_create_list_remove_round_trip() {
        let root = tempdir("worktrees");
        if !init_repo(&root) {
            eprintln!("skipping: git not available");
            return;
        }
        let base = root.display().to_string();
        let repo = block_on(repo_root(&base)).expect("repo root");
        assert_eq!(repo, clean_path(&base));
        let created = block_on(async {
            let listing = list_worktrees(&repo).await?;
            assert_eq!(listing.len(), 1);
            assert!(listing[0].main);
            let path = format!("{}/topic", default_worktree_dir(&repo));
            assert!(!branch_exists(&repo, "topic").await?);
            add_worktree(&repo, &path, "topic", true).await?;
            assert!(branch_exists(&repo, "topic").await?);
            let listing = list_worktrees(&repo).await?;
            Ok::<_, String>((path, listing))
        })
        .expect("create worktree");
        let (path, listing) = created;
        assert_eq!(listing.len(), 2);
        assert_eq!(listing[1].path, clean_path(&path));
        assert_eq!(listing[1].branch, "topic");
        block_on(remove_worktree(&repo, &path, true)).expect("remove worktree");
        let listing = block_on(list_worktrees(&repo)).expect("list after remove");
        assert_eq!(listing.len(), 1);
    }
}
