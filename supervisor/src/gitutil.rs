//! Git repository inspection helpers mirroring `internal/gitutil`.
//! Branch detection reads `.git/HEAD` directly rather than shelling out,
//! matching Go's tolerance for unusual repository layouts.

use std::fs;
use std::path::{Path, PathBuf};

use crate::workspace::clean_lexically;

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
}
