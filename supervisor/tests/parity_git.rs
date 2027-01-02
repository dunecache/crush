//! Rust half of the gitutil parity contract. See
//! `internal/gitutil/parity_golden_test.go`: that test asserts the Go
//! implementation still produces the committed golden, this one asserts
//! the Rust port (`supervisor/src/git.rs`) produces the same values for
//! the same inputs — branch-name validation is a security-adjacent
//! surface (it gates `git worktree add -b`), so it is worth pinning on
//! both sides rather than trusting the port by inspection.

use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
struct ParityName {
    name: String,
    valid: bool,
}

#[derive(Serialize)]
struct ParityDir {
    root: String,
    dir: String,
}

#[derive(Serialize)]
struct ParityGitCanon {
    valid_branch_names: Vec<ParityName>,
    default_worktree_dir: Vec<ParityDir>,
}

/// Must stay byte-identical to `parityBranchNames` in the Go test.
fn branch_names() -> Vec<String> {
    vec![
        "main".into(),
        "feature/x".into(),
        "topic-1".into(),
        "release-1.2.3".into(),
        "feat/ümlaut/x".into(),
        "a.b".into(),
        "".into(),
        "-dash".into(),
        "trailing/".into(),
        "trailing.".into(),
        "a..b".into(),
        "a b".into(),
        "a~b".into(),
        "a^b".into(),
        "a:b".into(),
        "a?b".into(),
        "a*b".into(),
        "a[b".into(),
        "a\\b".into(),
        ".hidden".into(),
        "dir/.hidden".into(),
        "x.lock".into(),
        "dir/x.lock".into(),
        "double//slash".into(),
        "tab\there".into(),
        "a".repeat(128),
        "a".repeat(129),
    ]
}

/// `filepath.Clean`-equivalent roots, so both sides feed the same input
/// into `DefaultWorktreeDir`: `/repo/project`, `/project` and
/// `//repo//nested/name` cleaned to `/repo/nested/name`.
fn roots() -> Vec<String> {
    vec![
        "/repo/project".into(),
        "/project".into(),
        "/repo/nested/name".into(),
    ]
}

#[test]
fn rust_gitutil_rules_match_the_go_parity_golden() {
    let canon = ParityGitCanon {
        valid_branch_names: branch_names()
            .into_iter()
            .map(|name| ParityName {
                valid: crush_supervisor::git::valid_branch_name(&name),
                name,
            })
            .collect(),
        default_worktree_dir: roots()
            .into_iter()
            .map(|root| ParityDir {
                // Rendered POSIX-style exactly like the Go test, so the
                // golden pins the rule rather than the host separator.
                dir: crush_supervisor::git::default_worktree_dir(&root).replace(std::path::MAIN_SEPARATOR, "/"),
                root,
            })
            .collect(),
    };

    let got = serde_json::to_value(&canon).expect("serialize rust canon");
    let golden_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/parity/gitutil_rules.golden.json");
    let raw = std::fs::read_to_string(&golden_path)
        .unwrap_or_else(|e| panic!("read golden {}: {e}", golden_path.display()));
    let want: Value = serde_json::from_str(&raw).expect("parse golden");
    let pretty = serde_json::to_string_pretty(&got).expect("pretty canon");
    assert_eq!(
        got, want,
        "Rust gitutil rules differ from the Go-produced golden {}.\n\
         --- Rust now produces ---\n{pretty}\n",
        golden_path.display()
    );
}
