//! Persisted Git worktree inventory and lifecycle, mirroring Go's
//! `internal/worktree` package.
//!
//! The inventory lives in the workspace database so worktrees survive
//! restarts and are visible to every client of a workspace. Git remains
//! the source of truth for the live list: [`list`] reconciles the stored
//! rows with `git worktree list` and falls back to the stored rows when
//! Git cannot be reached.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::db::Db;
use crate::gitutil::{self, GitWorktree};
use crate::workspace::clean_lexically;

/// Names the Git worktree strategy stored with each managed worktree.
pub const STRATEGY_GIT: &str = "git";

/// Lists the repository's live worktrees, reconciling the persisted
/// inventory with Git. When Git is unavailable, returns the stored
/// inventory; with no stored rows, returns the original Git error.
pub fn list(db: &Db, base_dir: &Path) -> Result<Vec<GitWorktree>, String> {
    match discover(db, base_dir) {
        Ok(entries) => Ok(entries),
        Err(err) => {
            let stored = db.list_worktrees().map_err(|e| e.to_string());
            match stored {
                Ok(rows) if !rows.is_empty() => {
                    let base = base_dir.to_string_lossy();
                    Ok(rows
                        .into_iter()
                        .map(|row| GitWorktree {
                            path: row.directory.clone(),
                            main: same_dir(&row.directory, &base),
                            ..Default::default()
                        })
                        .collect())
                }
                _ => Err(err),
            }
        }
    }
}

/// Creates a worktree for branch `name` under the repository's default
/// worktree directory and records it in the inventory. An existing
/// branch without a worktree is checked out as-is instead of being
/// recreated.
pub fn create(db: &Db, base_dir: &Path, name: &str) -> Result<String, String> {
    if !gitutil::valid_branch_name(name) {
        return Err("invalid branch name".to_string());
    }
    let root = gitutil::repo_root(base_dir)?;
    let entries = gitutil::list_worktrees(&root)?;
    for entry in &entries {
        if entry.branch == name {
            return Err(format!(
                "branch {:?} already has a worktree at {}",
                name, entry.path
            ));
        }
    }
    let exists = gitutil::branch_exists(&root, name)?;
    let path = gitutil::default_worktree_dir(&root).join(name);
    if path.exists() {
        return Err(format!("worktree path {:?} already exists", path));
    }
    gitutil::add_worktree(&root, &path, name, !exists)?;
    let directory = clean_string(&path);
    db.upsert_worktree(&directory, STRATEGY_GIT)
        .map_err(|e| e.to_string())?;
    Ok(path.to_string_lossy().into_owned())
}

/// Removes a worktree from Git and from the inventory.
pub fn remove(db: &Db, base_dir: &Path, directory: &str, force: bool) -> Result<(), String> {
    let root = gitutil::repo_root(base_dir)?;
    gitutil::remove_worktree(&root, Path::new(directory), force)?;
    let cleaned = clean_string(Path::new(directory));
    db.delete_worktree(&cleaned).map_err(|e| e.to_string())
}

/// Lists the repository's worktrees and reconciles the inventory with
/// them.
fn discover(db: &Db, base_dir: &Path) -> Result<Vec<GitWorktree>, String> {
    let root = gitutil::repo_root(base_dir)?;
    let entries = gitutil::list_worktrees(&root)?;
    sync(db, &entries)?;
    Ok(entries)
}

/// Records every live worktree and drops rows for worktrees Git no
/// longer knows about.
fn sync(db: &Db, entries: &[GitWorktree]) -> Result<(), String> {
    let mut seen = HashSet::with_capacity(entries.len());
    for entry in entries {
        let directory = clean_string(Path::new(&entry.path));
        seen.insert(directory.clone());
        db.upsert_worktree(&directory, STRATEGY_GIT)
            .map_err(|e| e.to_string())?;
    }
    let stored = db.list_worktrees().map_err(|e| e.to_string())?;
    for row in stored {
        if seen.contains(&row.directory) {
            continue;
        }
        db.delete_worktree(&row.directory)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Lexically cleaned absolute path string, as stored in the inventory.
fn clean_string(path: &Path) -> String {
    clean_lexically(path).to_string_lossy().into_owned()
}

/// Reports whether two directory paths refer to the same location.
/// Existing paths are canonicalized like Go's `filepathext.SamePath`;
/// missing ones compare lexically. Windows spellings compare
/// case-insensitively.
fn same_dir(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() {
        return false;
    }
    canonical_for_compare(a) == canonical_for_compare(b)
}

#[cfg(not(windows))]
fn canonical_for_compare(path: &str) -> PathBuf {
    let path = Path::new(path);
    if let Ok(resolved) = std::fs::canonicalize(path) {
        return resolved;
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    clean_lexically(&absolute)
}

#[cfg(windows)]
fn canonical_for_compare(path: &str) -> PathBuf {
    let path = Path::new(path);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let cleaned = clean_lexically(&absolute);
    PathBuf::from(cleaned.to_string_lossy().to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-worktree-{}-{tag}-{n}",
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
        fs::write(dir.join("tracked.txt"), "hello\n").expect("write tracked file");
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
    fn service_creates_lists_and_removes_worktrees() {
        if !git_available() {
            return;
        }
        let repo = temp_dir("repo");
        init_repo(&repo);
        let data = temp_dir("data");
        let db = crate::db::open(&data).expect("open db");

        let entries = list(&db, &repo).expect("list initial");
        assert_eq!(entries.len(), 1);
        assert!(entries[0].main);
        let rows = db.list_worktrees().expect("stored rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].directory, clean_string(&repo));
        assert_eq!(rows[0].strategy, STRATEGY_GIT);

        let stale = clean_string(&temp_dir("stale"));
        db.upsert_worktree(&stale, STRATEGY_GIT).expect("stale row");
        let entries = list(&db, &repo).expect("list drops stale");
        assert_eq!(entries.len(), 1);
        let rows = db.list_worktrees().expect("stored rows after sync");
        assert!(rows.iter().all(|row| row.directory != stale));

        let feature = create(&db, &repo, "feature").expect("create feature");
        assert!(Path::new(&feature).exists());
        assert_eq!(
            PathBuf::from(&feature),
            gitutil::default_worktree_dir(&repo).join("feature")
        );
        assert_eq!(db.list_worktrees().expect("rows").len(), 2);

        run_git(&repo, &["branch", "existing"]);
        let existing = create(&db, &repo, "existing").expect("create existing branch");
        assert!(Path::new(&existing).exists());
        assert_eq!(db.list_worktrees().expect("rows").len(), 3);

        let err = create(&db, &repo, "feature").expect_err("duplicate branch");
        assert!(err.contains("already has a worktree"), "{err}");

        let err = create(&db, &repo, "bad..name").expect_err("invalid name");
        assert_eq!(err, "invalid branch name");

        let blocked = gitutil::default_worktree_dir(&repo).join("blocked");
        fs::create_dir_all(&blocked).expect("create blocked path");
        let err = create(&db, &repo, "blocked").expect_err("existing path");
        assert!(err.contains("already exists"), "{err}");
        fs::remove_dir_all(&blocked).expect("remove blocked path");

        remove(&db, &repo, &feature, false).expect("remove feature");
        assert!(!Path::new(&feature).exists());
        let entries = list(&db, &repo).expect("list after remove");
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|entry| entry.branch != "feature"));

        remove(&db, &repo, &existing, false).expect("remove existing");
        let entries = list(&db, &repo).expect("list after all removes");
        assert_eq!(entries.len(), 1);
        assert!(entries[0].main);

        drop(db);
        let _ = fs::remove_dir_all(gitutil::default_worktree_dir(&repo));
        let _ = fs::remove_dir_all(&repo);
        let _ = fs::remove_dir_all(&data);
    }

    #[test]
    fn service_falls_back_to_stored_inventory() {
        let plain = temp_dir("plain");
        let data = temp_dir("data");
        let db = crate::db::open(&data).expect("open db");
        let directory = clean_string(&plain);
        db.upsert_worktree(&directory, STRATEGY_GIT)
            .expect("stored row");

        let entries = list(&db, &plain).expect("fallback to stored rows");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, directory);
        assert!(entries[0].main);

        drop(db);
        let _ = fs::remove_dir_all(&plain);
        let _ = fs::remove_dir_all(&data);

        let plain = temp_dir("plain-empty");
        let data = temp_dir("data-empty");
        let db = crate::db::open(&data).expect("open empty db");
        let err = list(&db, &plain).expect_err("no stored rows");
        assert!(err.starts_with("not a git repository:"), "{err}");

        drop(db);
        let _ = fs::remove_dir_all(&plain);
        let _ = fs::remove_dir_all(&data);
    }
}
