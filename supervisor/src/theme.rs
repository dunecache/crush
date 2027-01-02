//! Host theme validation, transcribed from Go's
//! `internal/ui/styles/host_theme.go`.
//!
//! A host application that runs Crush in one of its panes (`POST
//! /v1/workspaces/{id}/theme`) supplies a theme in Crush's own vocabulary:
//! `palette` keys are theme-file keys, `syntax` keys are code-highlighting
//! tokens, and `base` names the theme every omitted color comes from. The
//! supervisor validates and relays that theme; it never renders one.
//!
//! The rules here mirror `styles.ValidateHostTheme` field for field, so a
//! theme Go accepts is accepted and one Go rejects is rejected with the
//! same message:
//!
//! - an unknown palette/syntax key is *ignored* (`styles` logs it), never an
//!   error — a host written for a newer Crush keeps working;
//! - an empty color value means "leave this token alone";
//! - any other value must be `#rgb`, `#rrggbb`, an ANSI index 0-255, or a
//!   CharmTone name, and an invalid one fails the whole theme with every
//!   offending key named;
//! - a non-empty `base` must resolve to a built-in theme or a user theme
//!   file in `<config dir>/themes`, otherwise the theme fails.
//!
//! The field-name and color-name tables live in [`crate::theme_data`].

use crate::proto::HostTheme;
use crate::theme_data;

/// `validHostHexColor` (`host_theme.go:67`): the hex forms a *host* may
/// send. Note this is narrower than the theme-file grammar: no `#rgba` or
/// `#rrggbbaa`.
fn is_host_hex(color: &str) -> bool {
    let Some(rest) = color.strip_prefix('#') else {
        return false;
    };
    matches!(rest.len(), 3 | 6) && rest.chars().all(|c| c.is_ascii_hexdigit())
}

/// `validHexColor` (`palette.go:14`): the theme-file hex grammar, which
/// admits the four- and eight-digit alpha forms too.
fn is_theme_hex(color: &str) -> bool {
    let Some(rest) = color.strip_prefix('#') else {
        return false;
    };
    matches!(rest.len(), 3 | 4 | 6 | 8) && rest.chars().all(|c| c.is_ascii_hexdigit())
}

/// `validANSIColor` (`palette.go:17`): an ANSI index 0-255.
fn is_ansi_index(color: &str) -> bool {
    if color.is_empty() || color.len() > 3 || !color.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    // No leading zeros: `0` and `10` are valid, `01` is not.
    if color.len() > 1 && color.starts_with('0') {
        return false;
    }
    color.parse::<u16>().is_ok_and(|n| n <= 255)
}

/// `styles.IsValidColor` (`palette.go:328`).
fn is_valid_color(color: &str) -> bool {
    if color.is_empty() {
        return false;
    }
    if color.starts_with('#') {
        return is_theme_hex(color);
    }
    if is_ansi_index(color) {
        return true;
    }
    theme_data::is_charm_tone_name(color)
}

/// `styles.isValidHostColor` (`host_theme.go:73`).
fn is_valid_host_color(color: &str) -> bool {
    if color.starts_with('#') {
        return is_host_hex(color);
    }
    is_valid_color(color)
}

/// `styles.BuiltinThemeNames()` (`themes.go:1311`), sorted.
fn builtin_theme_names() -> Vec<&'static str> {
    let mut names = theme_data::BUILTIN_THEMES.to_vec();
    names.sort_unstable();
    names
}

/// One readable theme name: `normalizeThemeName` lowercases and keeps the
/// dashes, which is also the file stem a user theme file must carry.
fn normalize_theme_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Resolves a host theme's `base`, mirroring `resolveThemePalette`'s
/// *failure* paths (`palette.go:436-479`): a built-in name resolves
/// without touching the disk, a user theme file (`<dir>/themes/<name>.json`,
/// case-insensitively) resolves when it exists, and anything else fails
/// with Go's message.
///
/// Divergence, recorded in the ledger: Go also parses and validates the
/// user theme file it finds (`LoadThemeFile` + `ThemeFile.Validate`, plus
/// its own `base` chain). The supervisor accepts a user theme file's
/// presence without parsing it, so a malformed user theme that Go rejects
/// is accepted here. Host themes are normally based on a built-in.
pub fn resolve_base(base: &str, theme_dir: Option<&std::path::Path>) -> Result<(), String> {
    if base.is_empty() {
        return Ok(());
    }
    let key = normalize_theme_name(base);
    if theme_data::is_builtin_theme(&key) {
        return Ok(());
    }
    if let Some(dir) = theme_dir
        && user_theme_file(dir, &key).is_some()
    {
        return Ok(());
    }
    Err(format!(
        "unknown theme {:?}; available themes: {}",
        base,
        builtin_theme_names().join(", ")
    ))
}

/// The user theme file for `name`, matched case-insensitively like
/// `findThemeFilename` (`theme_file.go:119`).
fn user_theme_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    let target = format!("{name}.json");
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let file_name = entry.file_name();
        let file_name = file_name.to_string_lossy();
        if file_name.eq_ignore_ascii_case(&target) {
            return Some(entry.path());
        }
    }
    None
}

/// What `styles.ValidateHostTheme` reports: the keys it ignored because it
/// does not know them (logged, never sent to the client), or an error naming
/// every offending color / the unresolvable base.
///
/// Order matters for the error text: Go walks each map in sorted key order
/// and reports palette problems before syntax ones.
pub fn validate_host_theme(
    theme: &HostTheme,
    theme_dir: Option<&std::path::Path>,
) -> Result<Vec<String>, String> {
    let mut ignored: Vec<String> = Vec::new();
    let mut errors: Vec<String> = Vec::new();

    let mut palette: Vec<(&String, &String)> = theme.palette.iter().collect();
    palette.sort_by(|a, b| a.0.cmp(b.0));
    for (key, value) in palette {
        if !theme_data::is_palette_field(key) {
            ignored.push(format!("palette.{key}"));
            continue;
        }
        if value.is_empty() {
            continue;
        }
        if !is_valid_host_color(value) {
            errors.push(format!("palette.{key}: invalid color {:?}", value));
        }
    }

    let mut syntax: Vec<(&String, &String)> = theme.syntax.iter().collect();
    syntax.sort_by(|a, b| a.0.cmp(b.0));
    for (key, value) in syntax {
        if !theme_data::is_syntax_field(key) {
            ignored.push(format!("syntax.{key}"));
            continue;
        }
        if value.is_empty() {
            continue;
        }
        if !is_valid_host_color(value) {
            errors.push(format!("syntax.{key}: invalid color {:?}", value));
        }
    }

    if !errors.is_empty() {
        return Err(format!("invalid theme colors: {}", errors.join("; ")));
    }
    if let Err(e) = resolve_base(&theme.base, theme_dir) {
        return Err(format!("base theme: {e}"));
    }
    Ok(ignored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn theme(base: &str, palette: &[(&str, &str)], syntax: &[(&str, &str)]) -> HostTheme {
        HostTheme {
            name: String::new(),
            source: String::new(),
            base: base.to_string(),
            palette: palette
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<BTreeMap<_, _>>(),
            syntax: syntax
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<BTreeMap<_, _>>(),
            transparent: None,
        }
    }

    #[test]
    fn accepts_hex_ansi_and_charm_tone_colors() {
        for color in ["#abc", "#aabbcc", "0", "255", "pepper", "BBQ"] {
            assert!(
                is_valid_host_color(color),
                "{color} must be a valid host color"
            );
        }
        for color in ["#abcd", "#aabbccdd", "256", "01", "", "not-a-color", "#zzz"] {
            assert!(
                !is_valid_host_color(color),
                "{color} must not be a valid host color"
            );
        }
    }

    #[test]
    fn unknown_keys_are_ignored_not_errors() {
        let t = theme(
            "",
            &[("primary", "#fff"), ("not_a_key", "#000")],
            &[("not_a_token", "1")],
        );
        let ignored = validate_host_theme(&t, None).expect("unknown keys are ignored");
        assert_eq!(ignored, vec!["palette.not_a_key", "syntax.not_a_token"]);
    }

    #[test]
    fn empty_values_are_unset() {
        let t = theme("", &[("primary", "")], &[("keyword", "")]);
        assert_eq!(validate_host_theme(&t, None), Ok(Vec::new()));
    }

    #[test]
    fn invalid_colors_name_every_offender_in_sorted_order() {
        let t = theme(
            "",
            &[("primary", "nope"), ("secondary", "also-nope")],
            &[("keyword", "bad")],
        );
        let err = validate_host_theme(&t, None).expect_err("invalid colors fail");
        assert_eq!(
            err,
            "invalid theme colors: palette.primary: invalid color \"nope\"; \
             palette.secondary: invalid color \"also-nope\"; \
             syntax.keyword: invalid color \"bad\""
        );
    }

    #[test]
    fn unknown_base_names_go_error() {
        let t = theme("no-such-theme", &[], &[]);
        let err = validate_host_theme(&t, None).expect_err("unknown base fails");
        assert!(
            err.starts_with("base theme: unknown theme \"no-such-theme\"; available themes: "),
            "unexpected message: {err}"
        );
        assert!(err.contains("charmtone-panther"), "names the built-ins: {err}");
    }

    #[test]
    fn builtin_bases_resolve() {
        for base in ["", "charmtone-panther", "gruvbox-dark", "Rose-Pine"] {
            let t = theme(base, &[], &[]);
            assert_eq!(
                validate_host_theme(&t, None),
                Ok(Vec::new()),
                "base {base:?} must resolve"
            );
        }
    }

    #[test]
    fn user_theme_files_resolve_their_base() {
        let dir = std::env::temp_dir().join(format!("crush-theme-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create theme dir");
        std::fs::write(dir.join("My-Theme.json"), "{}").expect("write theme");
        let t = theme("my-theme", &[], &[]);
        assert_eq!(validate_host_theme(&t, Some(&dir)), Ok(Vec::new()));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
