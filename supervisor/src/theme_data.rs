//! Data tables for host-theme validation, transcribed from the Go
//! reference so the supervisor accepts and rejects exactly what Go does.
//!
//! - [`PALETTE_FIELDS`] is `styles.PaletteFields()` (the theme-file keys a
//!   `HostTheme.palette` map may name), `internal/ui/styles/palette.go:47`.
//! - [`SYNTAX_FIELDS`] is `styles.SyntaxFields()` (the code-highlighting
//!   tokens a `HostTheme.syntax` map may name, `host_theme.go:31`).
//! - [`CHARM_TONE_NAMES`] is the lowercased key set of `tone.Keys()`
//!   (`charm.land/tone` v0.1.0, the version this repo pins) plus the two
//!   aliases `palette.go:26-27` adds, so a named color is recognised
//!   exactly as `styles.IsValidColor` recognises it.
//! - [`BUILTIN_THEMES`] is `styles.builtinThemes` (`themes.go:1265`): the
//!   names `HostTheme.base` may resolve against without a user theme file.
//!
//! Nothing here renders a theme: the supervisor validates and relays host
//! themes, the client draws them.

/// `styles.PaletteFields()` names, in Go's order.
pub const PALETTE_FIELDS: &[&str] = &[
    "primary", "secondary", "accent", "keyword", "fg_base", "fg_subtle",
    "fg_more_subtle", "fg_most_subtle", "bg_base", "bg_most_visible", "bg_less_visible", "bg_least_visible",
    "on_primary", "separator", "destructive", "destructive_subtle", "error", "warning",
    "warning_subtle", "attention", "busy", "info", "info_more_subtle", "info_most_subtle",
    "success", "success_more_subtle", "success_most_subtle", "diff_insert_fg", "diff_insert_code_bg", "diff_insert_gutter_bg",
    "diff_delete_fg", "diff_delete_code_bg", "diff_delete_gutter_bg", "yolo", "plan", "plan_more_subtle",
    "button", "button_subtle", "button_inactive", "button_hovered", "ansi_black", "ansi_red",
    "ansi_green", "ansi_yellow", "ansi_blue", "ansi_magenta", "ansi_cyan", "ansi_white",
    "ansi_bright_black", "ansi_bright_red", "ansi_bright_green", "ansi_bright_yellow", "ansi_bright_blue", "ansi_bright_magenta",
    "ansi_bright_cyan", "ansi_bright_white",
];

/// `styles.SyntaxFields()` names, in Go's order.
pub const SYNTAX_FIELDS: &[&str] = &[
    "text", "comment", "comment_preproc", "keyword", "keyword_reserved", "keyword_namespace",
    "keyword_type", "operator", "punctuation", "name", "name_builtin", "name_tag",
    "name_attribute", "name_class", "name_constant", "name_decorator", "name_exception", "name_function",
    "name_other", "literal", "literal_number", "literal_date", "literal_string", "literal_string_escape",
    "generic_deleted", "generic_emph", "generic_inserted", "generic_strong", "generic_subheading",
];

/// Lowercased CharmTone color names (`tone.Keys()` + the `ash`/`charcoal`
/// aliases).
pub const CHARM_TONE_NAMES: &[&str] = &[
    "cumin", "tang", "yam", "paprika", "bengal", "uni",
    "sriracha", "coral", "salmon", "chili", "cherry", "tuna",
    "macaron", "pony", "cheeky", "flamingo", "dolly", "blush",
    "urchin", "mochi", "lilac", "prince", "violet", "mauve",
    "grape", "plum", "orchid", "jelly", "charple", "hazy",
    "ox", "sapphire", "guppy", "oceania", "thunder", "anchovy",
    "damson", "malibu", "sardine", "zinc", "turtle", "lichen",
    "guac", "julep", "bok", "mustard", "citron", "zest",
    "butter", "pepper", "bbq", "char", "iron", "oyster",
    "squid", "steam", "smoke", "steep", "sash", "salt",
    "soda", "darple", "larple", "pickle", "gator", "spinach",
    "pom", "steak", "toast", "ice", "ash", "charcoal",
];

/// Built-in theme names (`styles.builtinThemes`).
pub const BUILTIN_THEMES: &[&str] = &[
    "charmtone-panther", "gruvbox-dark", "keanu", "rose-pine", "rose-pine-moon", "rose-pine-dawn",
    "kitt", "kanso-morning-matcha", "kanso-evening-zen", "murasaki-ink", "murasaki-ink-light",
];

/// `styles.PaletteFields()` membership.
pub fn is_palette_field(name: &str) -> bool {
    PALETTE_FIELDS.contains(&name)
}

/// `styles.SyntaxFields()` membership.
pub fn is_syntax_field(name: &str) -> bool {
    SYNTAX_FIELDS.contains(&name)
}

/// `styles.IsValidColor`'s charm-tone arm: lowercased name lookup.
pub fn is_charm_tone_name(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    CHARM_TONE_NAMES.contains(&lowered.as_str())
}

/// `styles.builtinThemes` membership after `normalizeThemeName`.
pub fn is_builtin_theme(name: &str) -> bool {
    let key = name.to_ascii_lowercase().replace('_', "-");
    BUILTIN_THEMES.contains(&key.as_str())
}
