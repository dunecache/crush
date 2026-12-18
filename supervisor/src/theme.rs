//! Host theme validation mirroring `internal/ui/styles` (`host_theme.go`,
//! `palette.go`, `theme_file.go`, `themes.go`). Only validation and theme
//! file resolution live in the supervisor; rendering stays in the Go TUI
//! until the TUI port.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

pub const BUILTIN_THEMES: &[&str] = &[
    "charmtone-panther",
    "gruvbox-dark",
    "kanso-evening-zen",
    "kanso-morning-matcha",
    "keanu",
    "kitt",
    "murasaki-ink",
    "murasaki-ink-light",
    "rose-pine",
    "rose-pine-dawn",
    "rose-pine-moon",
];

pub const PALETTE_FIELDS: &[&str] = &[
    "primary",
    "secondary",
    "accent",
    "keyword",
    "fg_base",
    "fg_subtle",
    "fg_more_subtle",
    "fg_most_subtle",
    "bg_base",
    "bg_most_visible",
    "bg_less_visible",
    "bg_least_visible",
    "on_primary",
    "separator",
    "destructive",
    "destructive_subtle",
    "error",
    "warning",
    "warning_subtle",
    "attention",
    "busy",
    "info",
    "info_more_subtle",
    "info_most_subtle",
    "success",
    "success_more_subtle",
    "success_most_subtle",
    "diff_insert_fg",
    "diff_insert_code_bg",
    "diff_insert_gutter_bg",
    "diff_delete_fg",
    "diff_delete_code_bg",
    "diff_delete_gutter_bg",
    "yolo",
    "plan",
    "plan_more_subtle",
    "button",
    "button_subtle",
    "button_inactive",
    "button_hovered",
    "ansi_black",
    "ansi_red",
    "ansi_green",
    "ansi_yellow",
    "ansi_blue",
    "ansi_magenta",
    "ansi_cyan",
    "ansi_white",
    "ansi_bright_black",
    "ansi_bright_red",
    "ansi_bright_green",
    "ansi_bright_yellow",
    "ansi_bright_blue",
    "ansi_bright_magenta",
    "ansi_bright_cyan",
    "ansi_bright_white",
];

pub const SYNTAX_FIELDS: &[&str] = &[
    "text",
    "comment",
    "comment_preproc",
    "keyword",
    "keyword_reserved",
    "keyword_namespace",
    "keyword_type",
    "operator",
    "punctuation",
    "name",
    "name_builtin",
    "name_tag",
    "name_attribute",
    "name_class",
    "name_constant",
    "name_decorator",
    "name_exception",
    "name_function",
    "name_other",
    "literal",
    "literal_number",
    "literal_date",
    "literal_string",
    "literal_string_escape",
    "generic_deleted",
    "generic_emph",
    "generic_inserted",
    "generic_strong",
    "generic_subheading",
];

pub const CHARMTONE_NAMES: &[&str] = &[
    "anchovy", "ash", "bbq", "bengal", "blush", "bok", "butter", "char", "charcoal", "charple",
    "cheeky", "cherry", "chili", "citron", "coral", "cumin", "damson", "darple", "dolly",
    "flamingo", "gator", "grape", "guac", "guppy", "hazy", "ice", "iron", "jelly", "julep",
    "larple", "lichen", "lilac", "macaron", "malibu", "mauve", "mochi", "mustard", "oceania",
    "orchid", "ox", "oyster", "paprika", "pepper", "pickle", "plum", "pom", "pony", "prince",
    "salmon", "salt", "sapphire", "sardine", "sash", "smoke", "soda", "spinach", "squid",
    "sriracha", "steak", "steam", "steep", "tang", "thunder", "toast", "tuna", "turtle", "uni",
    "urchin", "violet", "yam", "zest", "zinc",
];

fn is_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn valid_host_hex(s: &str) -> bool {
    let Some(rest) = s.strip_prefix('#') else {
        return false;
    };
    is_hex(rest, 3) || is_hex(rest, 6)
}

fn valid_hex(s: &str) -> bool {
    let Some(rest) = s.strip_prefix('#') else {
        return false;
    };
    is_hex(rest, 3) || is_hex(rest, 4) || is_hex(rest, 6) || is_hex(rest, 8)
}

fn valid_ansi(s: &str) -> bool {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if s.len() > 1 && s.starts_with('0') {
        return false;
    }
    s.parse::<u16>().is_ok_and(|n| n <= 255)
}

fn is_charmtone_name(s: &str) -> bool {
    let lower = s.to_lowercase();
    CHARMTONE_NAMES.contains(&lower.as_str())
}

fn is_valid_host_color(s: &str) -> bool {
    if s.starts_with('#') {
        return valid_host_hex(s);
    }
    valid_ansi(s) || is_charmtone_name(s)
}

fn is_valid_color(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    if s.starts_with('#') {
        return valid_hex(s);
    }
    valid_ansi(s) || is_charmtone_name(s)
}

fn normalize_theme_name(name: &str) -> String {
    let key = name.to_lowercase();
    if key == "charmtone" {
        "charmtone-panther".to_string()
    } else {
        key
    }
}

fn is_builtin_theme(name: &str) -> bool {
    let key = normalize_theme_name(name);
    BUILTIN_THEMES.contains(&key.as_str())
}

fn valid_theme_name_format(name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let bytes = name.as_bytes();
    let mut expect_alnum = true;
    for (i, &b) in bytes.iter().enumerate() {
        let alnum = b.is_ascii_lowercase() || b.is_ascii_digit();
        if alnum {
            expect_alnum = false;
        } else if (b == b'-' || b == b'_') && !expect_alnum {
            expect_alnum = true;
        } else {
            return false;
        }
        if i == bytes.len() - 1 && expect_alnum {
            return false;
        }
    }
    true
}

struct ThemeFile {
    base: String,
    palette: BTreeMap<String, String>,
}

fn find_theme_filename(dir: &Path, name: &str) -> Option<String> {
    let entries = fs::read_dir(dir).ok()?;
    let target = format!("{}.json", name.to_lowercase());
    for entry in entries.flatten() {
        let file_name = entry.file_name().to_string_lossy().into_owned();
        if entry.path().is_file() && file_name.to_lowercase() == target {
            return Some(file_name);
        }
    }
    None
}

fn find_theme_file(global_dir: &Path, name: &str) -> Option<(PathBuf, String)> {
    let key = name.to_lowercase();
    if !valid_theme_name_format(&key) {
        return None;
    }
    let dir = global_dir.join("themes");
    let filename = find_theme_filename(&dir, &key)?;
    Some((dir.join(&filename), filename))
}

fn load_theme_file(path: &Path) -> Result<ThemeFile, String> {
    let data = fs::read_to_string(path).map_err(|e| format!("read theme file: {e}"))?;
    let value: Value = serde_json::from_str(&data).map_err(|e| format!("parse theme file: {e}"))?;
    let map = match value {
        Value::Null => serde_json::Map::new(),
        Value::Object(map) => map,
        _ => return Err("parse theme file: expected JSON object".to_string()),
    };
    let mut base = String::new();
    let mut palette = BTreeMap::new();
    for field in PALETTE_FIELDS {
        if let Some(v) = map.get(*field) {
            match v.as_str() {
                Some(s) => {
                    palette.insert((*field).to_string(), s.to_string());
                }
                None => {
                    return Err(format!("decode theme file: invalid type for field {field}"));
                }
            }
        }
    }
    if let Some(v) = map.get("base") {
        match v.as_str() {
            Some(s) => base = s.to_string(),
            None => return Err("decode theme file: invalid type for field base".to_string()),
        }
    }
    let mut errs = Vec::new();
    for field in PALETTE_FIELDS {
        if let Some(v) = palette.get(*field)
            && !v.is_empty()
            && !is_valid_color(v)
        {
            errs.push(format!("{field}: invalid color {v:?}"));
        }
    }
    if !errs.is_empty() {
        let base_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        return Err(format!(
            "theme file {base_name}: invalid palette colors: {}",
            errs.join("; ")
        ));
    }
    Ok(ThemeFile { base, palette })
}

fn resolve_theme_palette(
    global_dir: &Path,
    name: &str,
    visiting: &mut HashSet<String>,
) -> Result<(), String> {
    let name = if name.is_empty() {
        "charmtone-panther"
    } else {
        name
    };
    let key = normalize_theme_name(name);
    if visiting.contains(&key) {
        return Err(format!("theme inheritance cycle at {key:?}"));
    }
    visiting.insert(key.clone());

    if let Some((path, _)) = find_theme_file(global_dir, &key) {
        let tf = load_theme_file(&path)?;
        let base_name = if tf.base.is_empty() {
            "charmtone-panther".to_string()
        } else {
            tf.base.clone()
        };
        if !(base_name.eq_ignore_ascii_case(&key) && is_builtin_theme(&key)) {
            resolve_theme_palette(global_dir, &base_name, visiting)?;
        }
        // Validation already ran in load_theme_file; palette values are
        // not resolved further for name-only validation.
        let _ = tf.palette;
        visiting.remove(&key);
        return Ok(());
    }

    if BUILTIN_THEMES.contains(&key.as_str()) {
        visiting.remove(&key);
        return Ok(());
    }
    Err(format!(
        "unknown theme {name:?}; available themes: {}",
        BUILTIN_THEMES.join(", ")
    ))
}

/// Validates a host theme's palette, syntax colors, and base theme,
/// returning unknown keys in Go's order (palette then syntax, each sorted).
pub fn validate_host_theme(
    global_dir: &Path,
    base: &str,
    palette: &BTreeMap<String, String>,
    syntax: &BTreeMap<String, String>,
) -> Result<Vec<String>, String> {
    let mut ignored = Vec::new();
    let mut errs = Vec::new();

    for (k, v) in palette {
        if !PALETTE_FIELDS.contains(&k.as_str()) {
            ignored.push(format!("palette.{k}"));
            continue;
        }
        if v.is_empty() {
            continue;
        }
        if !is_valid_host_color(v) {
            errs.push(format!("palette.{k}: invalid color {v:?}"));
        }
    }
    for (k, v) in syntax {
        if !SYNTAX_FIELDS.contains(&k.as_str()) {
            ignored.push(format!("syntax.{k}"));
            continue;
        }
        if v.is_empty() {
            continue;
        }
        if !is_valid_host_color(v) {
            errs.push(format!("syntax.{k}: invalid color {v:?}"));
        }
    }
    if !errs.is_empty() {
        return Err(format!("invalid theme colors: {}", errs.join("; ")));
    }
    if !base.is_empty()
        && let Err(err) = resolve_theme_palette(global_dir, base, &mut HashSet::new())
    {
        return Err(format!("base theme: {err}"));
    }
    Ok(ignored)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn tables_have_expected_counts_and_spots() {
        assert_eq!(PALETTE_FIELDS.len(), 56);
        assert_eq!(SYNTAX_FIELDS.len(), 29);
        assert_eq!(PALETTE_FIELDS[0], "primary");
        assert!(PALETTE_FIELDS.contains(&"fg_base"));
        assert!(SYNTAX_FIELDS.contains(&"text"));
        assert!(SYNTAX_FIELDS.contains(&"keyword"));
        assert_eq!(SYNTAX_FIELDS[28], "generic_subheading");
        assert!(CHARMTONE_NAMES.contains(&"ash"));
        assert!(CHARMTONE_NAMES.contains(&"charcoal"));
        assert!(CHARMTONE_NAMES.contains(&"sriracha"));
    }

    #[test]
    fn host_colors_accept_and_reject_expected_forms() {
        for ok in [
            "#abc", "#A1B2C3", "0", "42", "255", "Sash", "sash", "charcoal",
        ] {
            assert!(is_valid_host_color(ok), "{ok} should be valid");
        }
        for bad in [
            "#abcd",
            "#aabbccdd",
            "256",
            "007",
            " 0",
            "#ggg",
            " ",
            "purple-ish",
            "00",
        ] {
            assert!(!is_valid_host_color(bad), "{bad} should be invalid");
        }
    }

    #[test]
    fn empty_values_are_skipped_and_unknown_keys_sorted() {
        let dir = Path::new("/nonexistent");
        let palette = map(&[("primary", "#112233"), ("hologram", "x"), ("secondary", "")]);
        let syntax = map(&[
            ("keyword", "#123456"),
            ("error", "#ff0000"),
            ("background", "#000000"),
            ("quantum", "x"),
        ]);
        let ignored = validate_host_theme(dir, "", &palette, &syntax).unwrap();
        assert_eq!(
            ignored,
            vec![
                "palette.hologram",
                "syntax.background",
                "syntax.error",
                "syntax.quantum"
            ]
        );
    }

    #[test]
    fn invalid_colors_are_joined() {
        let dir = Path::new("/nonexistent");
        let palette = map(&[("primary", "x"), ("bg_base", "y")]);
        let syntax = map(&[("comment", "z")]);
        let err = validate_host_theme(dir, "", &palette, &syntax).unwrap_err();
        assert_eq!(
            err,
            "invalid theme colors: palette.bg_base: invalid color \"y\"; palette.primary: invalid color \"x\"; syntax.comment: invalid color \"z\""
        );
    }

    #[test]
    fn builtin_base_resolution() {
        let dir = Path::new("/nonexistent");
        let empty = BTreeMap::new();
        assert!(validate_host_theme(dir, "Charmtone-Panther", &empty, &empty).is_ok());
        assert!(validate_host_theme(dir, "charmtone", &empty, &empty).is_ok());
        let err = validate_host_theme(dir, "nope", &empty, &empty).unwrap_err();
        assert_eq!(
            err,
            format!(
                "base theme: unknown theme \"nope\"; available themes: {}",
                BUILTIN_THEMES.join(", ")
            )
        );
    }

    #[test]
    fn user_theme_files_resolve_base_chain_and_errors() {
        let dir = std::env::temp_dir().join(format!(
            "crush-theme-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(dir.join("themes")).unwrap();
        fs::write(
            dir.join("themes/mine.json"),
            r##"{"base":"keanu","primary":"#ff0000"}"##,
        )
        .unwrap();
        let empty = BTreeMap::new();
        assert!(validate_host_theme(&dir, "mine", &empty, &empty).is_ok());
        fs::write(
            dir.join("themes/other.json"),
            r##"{"base":"mine","primary":"#00ff00"}"##,
        )
        .unwrap();
        assert!(validate_host_theme(&dir, "OTHER", &empty, &empty).is_ok());
        fs::write(dir.join("themes/loop-a.json"), r##"{"base":"loop-b"}"##).unwrap();
        fs::write(dir.join("themes/loop-b.json"), r##"{"base":"loop-a"}"##).unwrap();
        let err = validate_host_theme(&dir, "loop-a", &empty, &empty).unwrap_err();
        assert!(err.contains("theme inheritance cycle"), "{err}");
        fs::write(dir.join("themes/bad.json"), r#"{"primary": 5}"#).unwrap();
        let err = validate_host_theme(&dir, "bad", &empty, &empty).unwrap_err();
        assert!(err.contains("base theme: decode theme file"), "{err}");
        fs::write(
            dir.join("themes/badcolor.json"),
            r#"{"primary":"purple-ish"}"#,
        )
        .unwrap();
        let err = validate_host_theme(&dir, "badcolor", &empty, &empty).unwrap_err();
        assert!(
            err.contains("theme file badcolor.json: invalid palette colors"),
            "{err}"
        );
        fs::write(dir.join("themes/malformed.json"), "{").unwrap();
        let err = validate_host_theme(&dir, "malformed", &empty, &empty).unwrap_err();
        assert!(err.contains("base theme: parse theme file"), "{err}");
        fs::write(
            dir.join("themes/override-builtin.json"),
            r##"{"base":"keanu","primary":"#fffa"}"##,
        )
        .unwrap();
        assert!(validate_host_theme(&dir, "override-builtin", &empty, &empty).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }
}
