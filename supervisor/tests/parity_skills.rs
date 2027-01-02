//! Rust half of the skills parity contract. See
//! `internal/skills/parity_golden_test.go`: that test asserts the Go
//! implementation still produces the committed golden, this test asserts
//! the Rust port produces the same bytes-value from the same fixture
//! tree. A passing run of both is what makes a "differentially verified"
//! claim honest — neither side is normalized beyond the fixture root.

use std::path::{Path, PathBuf};

use crush_supervisor::skills::{DiscoveryConfig, catalog, discover_from_config};
use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
struct ParityState {
    name: String,
    path: String,
    state: i64,
    error: String,
}

#[derive(Serialize)]
struct ParitySkill {
    name: String,
    description: String,
    path: String,
    skill_file_path: String,
    builtin: bool,
}

#[derive(Serialize)]
struct ParityEntry {
    id: String,
    name: String,
    description: String,
    label: String,
    source: String,
    user_invocable: bool,
}

#[derive(Serialize)]
struct ParityCanon {
    resolved_paths: Vec<String>,
    states: Vec<ParityState>,
    /// Pins the *rule* (states ascend by lowercased raw path) rather than
    /// the permutation it produces, which depends on whether the fixture
    /// root starts with `/` or a drive letter. See the Go test's doc
    /// comment; the arrays are emitted sorted by normalized path.
    states_sorted_ascending: bool,
    all: Vec<ParitySkill>,
    active: Vec<String>,
    catalog: Vec<ParityEntry>,
}

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/parity/skills")
}

/// Replaces the absolute fixture root with `<root>`; builtin `crush://`
/// paths and everything else pass through unchanged.
fn normalize(root: &Path, path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    if path.starts_with(crush_supervisor::skills::BUILTIN_PREFIX) {
        return path.to_string();
    }
    // Both sides of the comparison are rendered with POSIX separators so
    // the golden pins the shape, not the host separator (the Go test does
    // the same with `filepath.ToSlash`). No-op on Unix.
    let path_slashed = path.replace(std::path::MAIN_SEPARATOR, "/");
    let path = path_slashed.as_str();
    let root_slashed = root.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
    let root = root_slashed.as_str();
    if path == root {
        return "<root>".to_string();
    }
    match path.strip_prefix(format!("{root}/").as_str()) {
        Some(rest) => format!("<root>/{rest}"),
        None => path.to_string(),
    }
}

#[test]
fn rust_skills_discovery_matches_the_go_parity_golden() {
    let root = std::fs::canonicalize(fixture_root()).expect("canonical fixture root");
    let cfg = DiscoveryConfig {
        skills_paths: vec![
            root.join("user").display().to_string(),
            root.join("project/skills").display().to_string(),
        ],
        disabled_skills: vec!["beta".to_string()],
        working_dir: root.join("project").display().to_string(),
        home_dir: None,
    };
    let discovery = discover_from_config(&cfg);
    let entries = catalog(
        &discovery.active,
        &discovery.resolved_paths,
        &discovery.working_dir,
    );

    let states_ascending = discovery
        .states
        .windows(2)
        .all(|pair| pair[0].path.to_lowercase() <= pair[1].path.to_lowercase());
    let mut states: Vec<ParityState> = discovery
        .states
        .iter()
        .map(|state| ParityState {
            name: state.name.clone(),
            path: normalize(&root, &state.path),
            state: state.state,
            error: state.error.clone(),
        })
        .collect();
    // Emitted in normalized-path order so one golden serves every host.
    states.sort_by(|a, b| a.path.cmp(&b.path));

    let canon = ParityCanon {
        states_sorted_ascending: states_ascending,
        resolved_paths: discovery
            .resolved_paths
            .iter()
            .map(|p| normalize(&root, p))
            .collect(),
        states,
        all: discovery
            .all
            .iter()
            .map(|skill| ParitySkill {
                name: skill.name.clone(),
                description: skill.description.clone(),
                path: normalize(&root, &skill.path),
                skill_file_path: normalize(&root, &skill.skill_file_path),
                builtin: skill.builtin,
            })
            .collect(),
        active: discovery
            .active
            .iter()
            .map(|skill| skill.name.clone())
            .collect(),
        catalog: entries
            .iter()
            .map(|entry| ParityEntry {
                id: normalize(&root, &entry.id),
                name: entry.name.clone(),
                description: entry.description.clone(),
                label: entry.label.clone(),
                source: entry.source.as_str().to_string(),
                user_invocable: entry.user_invocable,
            })
            .collect(),
    };

    let got = serde_json::to_value(&canon).expect("serialize rust canon");
    let golden_path = fixture_root()
        .parent()
        .expect("parity dir")
        .join("skills_catalog.golden.json");
    let raw = std::fs::read_to_string(&golden_path)
        .unwrap_or_else(|e| panic!("read golden {}: {e}", golden_path.display()));
    let want: Value = serde_json::from_str(&raw).expect("parse golden");
    let pretty = serde_json::to_string_pretty(&got).expect("pretty canon");
    assert_eq!(
        got, want,
        "Rust skill discovery differs from the Go-produced golden {}.\n\
         --- Rust now produces ---\n{pretty}\n",
        golden_path.display()
    );
}
