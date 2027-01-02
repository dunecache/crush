//! The JSON shape Go's `config.Config` actually serializes, as data.
//!
//! Go's config is a set of **typed structs**, not a JSON tree: `Load`
//! unmarshals the file into `Config`/`Options`/`TUIOptions`, so every key
//! those structs do not declare is dropped before anything can read it, and
//! `encoding/json`'s `omitempty` drops each field at its zero value. The
//! supervisor keeps a raw JSON snapshot instead, which is why the Go/Rust
//! differential caught it answering with keys Go never produces
//! (`options.tui.max_items`, `options.differential_probe`) and with a
//! literal `null` where Go omits the field entirely.
//!
//! The tables below are transcribed from `internal/config/config.go`
//! (`Config`, `Options`, `TUIOptions`, `Completions`, `Attribution`,
//! `ExperimentalOptions`): field JSON names and their Go types, because the
//! type decides *when* `omitempty` drops a value.
//!
//! - `bool`/`string`/slice/map drop at their zero value;
//! - a pointer field survives as long as it is non-nil, so an explicit `0`
//!   or `false` written to the file is still reported;
//! - a struct tagged `omitzero` (only `tools` and `tui.completions`) drops
//!   when every member is zero.
//!
//! `null` in the file is Go's "leave the field at its zero value", which is
//! why it never reaches the wire for these fields.
//!
//! Fields this module does not model (`permissions`, `tools`, `mcp`,
//! `providers`, `models`, `recent_models`, `hooks`, `env` — the top-level
//! keys other than `options`) pass through untouched: Go types those too,
//! but no exchange in the differential exercises an unmodelled key inside
//! them, and inventing a projection there would be guesswork. The ledger
//! records them as unverified.

/// How Go's type for a field behaves under `omitempty`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldKind {
    /// `bool`: dropped when `false`.
    Bool,
    /// `string` (including its named-string aliases): dropped when empty.
    Str,
    /// `*bool` / `*int`: dropped only when nil, so `0`/`false` survive.
    Ptr,
    /// `[]string`: dropped when empty.
    List,
    /// `map[...]...` (including `MCPs` and `PromptPaths`): dropped when empty.
    Map,
    /// A pointer to a typed object: dropped when nil, kept as `{}` when the
    /// object itself is empty (that is `omitempty` on a pointer).
    ObjNil,
    /// A struct tagged `omitzero`: dropped when the projection is empty.
    ObjZero,
}

fn kind_of(table: &[(&str, FieldKind)], name: &str) -> Option<FieldKind> {
    table
        .iter()
        .find(|(field, _)| *field == name)
        .map(|(_, kind)| *kind)
}

/// Projects `config.Config` the way Go marshals it: the top-level keys Go
/// models, then `options` through [`project_options`].
pub fn project_config(config: &serde_json::Value) -> serde_json::Value {
    project_fields(config, CONFIG_FIELDS, &|name, value| match name {
        "options" => Some(if value.is_object() {
            project_options(value)
        } else {
            value.clone()
        }),
        _ => None,
    })
}

/// Projects `options` the way Go marshals `config.Options`: unmodelled keys
/// go, `null` and Go's zero values go, and the typed sub-objects recurse.
pub fn project_options(options: &serde_json::Value) -> serde_json::Value {
    project_fields(options, OPTIONS_FIELDS, &|name, value| match name {
        "tui" => Some(if value.is_object() {
            project_fields(value, TUI_FIELDS, &|tui_name, tui_value| {
                (tui_name == "completions" && tui_value.is_object())
                    .then(|| project_fields(tui_value, COMPLETIONS_FIELDS, &|_, _| None))
            })
        } else {
            value.clone()
        }),
        "attribution" => Some(if value.is_object() {
            project_fields(value, ATTRIBUTION_FIELDS, &|_, _| None)
        } else {
            value.clone()
        }),
        "experimental" => Some(if value.is_object() {
            project_fields(value, EXPERIMENTAL_FIELDS, &|_, _| None)
        } else {
            value.clone()
        }),
        _ => None,
    })
}

fn project_fields(
    value: &serde_json::Value,
    table: &[(&str, FieldKind)],
    nested: &dyn Fn(&str, &serde_json::Value) -> Option<serde_json::Value>,
) -> serde_json::Value {
    let Some(map) = value.as_object() else {
        // Go's unmarshal would have failed long before the wire; keep what
        // the snapshot holds rather than inventing a shape.
        return value.clone();
    };
    let mut out = serde_json::Map::new();
    for (key, field) in map {
        let Some(kind) = kind_of(table, key) else {
            continue; // unmodelled in Go: dropped at load, never on the wire
        };
        let projected = match nested(key, field) {
            Some(inner) => inner,
            None => field.clone(),
        };
        let keep = match kind {
            FieldKind::Bool => projected.as_bool().unwrap_or(false),
            FieldKind::Str => projected.as_str().is_some_and(|s| !s.is_empty()),
            FieldKind::Ptr | FieldKind::ObjNil => !projected.is_null(),
            FieldKind::List => projected.as_array().is_some_and(|a| !a.is_empty()),
            FieldKind::Map => projected.as_object().is_some_and(|o| !o.is_empty()),
            FieldKind::ObjZero => {
                !projected.is_null() && projected.as_object().is_some_and(|o| !o.is_empty())
            }
        };
        if keep {
            out.insert(key.clone(), projected);
        }
    }
    serde_json::Value::Object(out)
}

/// `config.Config`'s JSON fields, in Go's order.
pub const CONFIG_FIELDS: &[(&str, FieldKind)] = &[
    ("$schema", FieldKind::Str), ("models", FieldKind::Map), ("recent_models", FieldKind::Map),
    ("providers", FieldKind::ObjNil), ("mcp", FieldKind::Map), ("options", FieldKind::ObjNil),
    ("permissions", FieldKind::ObjNil), ("tools", FieldKind::ObjZero), ("hooks", FieldKind::Map),
    ("env", FieldKind::Map),
];

/// `config.Options`'s JSON fields.
pub const OPTIONS_FIELDS: &[(&str, FieldKind)] = &[
    ("context_paths", FieldKind::List), ("global_context_paths", FieldKind::List), ("skills_paths", FieldKind::List),
    ("agents_paths", FieldKind::List), ("tui", FieldKind::ObjNil), ("debug", FieldKind::Bool),
    ("disable_auto_summarize", FieldKind::Bool), ("data_directory", FieldKind::Str), ("disabled_tools", FieldKind::List),
    ("disable_provider_auto_update", FieldKind::Bool), ("disable_subagents", FieldKind::Bool), ("disable_default_providers", FieldKind::Bool),
    ("attribution", FieldKind::ObjNil), ("disable_metrics", FieldKind::Bool), ("initialize_as", FieldKind::Str),
    ("progress", FieldKind::Ptr), ("notifications", FieldKind::Str), ("disabled_skills", FieldKind::List),
    ("request_timeout", FieldKind::Ptr), ("retry_max_attempts", FieldKind::Ptr), ("retry_initial_delay", FieldKind::Ptr),
    ("retry_max_delay", FieldKind::Ptr), ("max_background_jobs", FieldKind::Ptr), ("pinentry_integrated", FieldKind::Ptr),
    ("pinentry_cache_timeout", FieldKind::Ptr), ("prompts", FieldKind::Map), ("experimental", FieldKind::ObjNil),
    ("coreutils", FieldKind::Str),
];

/// `config.TUIOptions`'s JSON fields.
pub const TUI_FIELDS: &[(&str, FieldKind)] = &[
    ("compact_mode", FieldKind::Bool), ("diff_mode", FieldKind::Str), ("active_theme", FieldKind::Str),
    ("completions", FieldKind::ObjZero), ("transparent", FieldKind::Ptr), ("scrollbar", FieldKind::Str),
    ("mouse", FieldKind::Ptr), ("nerd_fonts", FieldKind::Ptr), ("exit_banner", FieldKind::Str),
    ("reduce_motion", FieldKind::Ptr), ("hide_thinking", FieldKind::Ptr), ("leader", FieldKind::Str),
    ("keybindings", FieldKind::Map),
];

/// `config.Completions`'s JSON fields.
pub const COMPLETIONS_FIELDS: &[(&str, FieldKind)] = &[
    ("max_depth", FieldKind::Ptr), ("max_items", FieldKind::Ptr),
];

/// `config.Attribution`'s JSON fields.
pub const ATTRIBUTION_FIELDS: &[(&str, FieldKind)] = &[
    ("trailer_style", FieldKind::Str), ("co_authored_by", FieldKind::Ptr), ("generated_with", FieldKind::Bool),
];

/// `config.ExperimentalOptions`'s JSON fields.
pub const EXPERIMENTAL_FIELDS: &[(&str, FieldKind)] = &[
    ("client_server", FieldKind::Ptr), ("server_ready_timeout", FieldKind::Ptr), ("server_idle_timeout", FieldKind::Ptr),
    ("server_detach_grace", FieldKind::Ptr), ("delegation_tree", FieldKind::Ptr),
];

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `options.tui.max_items` is not a field of Go's `TUIOptions`
    /// (`Completions.max_items` is, one level deeper), so `Load` drops it
    /// and the response cannot carry it. The differential found the
    /// supervisor echoing it back.
    #[test]
    fn unmodelled_option_keys_are_dropped() {
        let projected = project_options(&json!({
            "tui": {"max_items": 42, "compact_mode": true},
            "differential_probe": "probe",
            "debug": true,
        }));
        assert_eq!(projected, json!({"tui": {"compact_mode": true}, "debug": true}));
    }

    /// `null` is Go's "leave the field at its zero value", and every
    /// `Options` field is `omitempty`, so a `null` never reaches the wire.
    #[test]
    fn null_option_values_are_dropped() {
        let projected = project_options(&json!({
            "debug": null,
            "data_directory": "",
            "disabled_skills": [],
            "notifications": "auto",
        }));
        assert_eq!(projected, json!({"notifications": "auto"}));
    }

    /// A pointer field survives at its zero value: `*int` holding 0 is not
    /// nil, so Go reports 0 where a plain `int` field would drop.
    #[test]
    fn pointer_options_keep_their_zeros() {
        let projected = project_options(&json!({
            "request_timeout": 0,
            "progress": false,
            "tui": {"completions": {"max_items": 0, "max_depth": 3}},
        }));
        assert_eq!(
            projected,
            json!({
                "request_timeout": 0,
                "progress": false,
                // `completions` is `omitzero`, but `max_items: 0` makes it
                // non-zero, so the object stays.
                "tui": {"completions": {"max_items": 0, "max_depth": 3}},
            })
        );
    }

    /// `tui.completions` is a struct tagged `omitzero`: an empty one is
    /// omitted, a non-empty one is reported.
    #[test]
    fn omitzero_completions_drops_when_empty() {
        let projected = project_options(&json!({"tui": {"completions": {}}}));
        assert_eq!(projected, json!({"tui": {}}));
    }

    /// Only the top-level keys Go's `Config` declares survive, and a
    /// non-nil `options` pointer stays even when the projection empties it.
    #[test]
    fn config_drops_unmodelled_top_level_keys() {
        let projected = project_config(&json!({
            "options": {"differential_probe": "probe"},
            "not_a_config_key": 1,
            "$schema": "https://example.com/schema.json",
        }));
        assert_eq!(
            projected,
            json!({"options": {}, "$schema": "https://example.com/schema.json"})
        );
    }

    /// Untouched subtrees (providers, models, mcp, hooks, env) pass through
    /// with their shapes intact — the projection only models `options`.
    #[test]
    fn unmodelled_subtrees_pass_through() {
        let value = json!({
            "providers": {"hyper": {"api_key": "k", "models": [{"id": "prism"}]}},
            "env": {"A": "B"},
        });
        assert_eq!(project_config(&value), value);
    }
}
