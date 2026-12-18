# Rust Server Parity — P1 (17 endpoints + docs)

**Status:** ready for execution.
**Spec:** `docs/superpowers/specs/2026-12-18-full-rust-port-design.md` (P1).
**Goal:** the Rust supervisor answers every Go v1 endpoint plus the docs
surface, with Go-equivalent status codes, bodies, events, and side effects,
verified by wire tests that spawn the real binary.

**Step 0 commit:** `docs: add full Rust port design and P1 plan` — stage
only `docs/superpowers/specs/2026-12-18-full-rust-port-design.md` and this
file. Leave the other session's uncommitted docs/plans edits unstaged.

## Global Constraints

- **Working app at every commit.** Incremental builds only; never
  `cargo clean`.
- **No downloads.** Do not add crates. Use what is in `Cargo.toml` /
  `Cargo.lock` (tempfile, serde, serde_json, tokio, hyper, etc.).
- **Wire compatibility** with the Go TUI until the TUI port. Same paths,
  methods, JSON keys, status codes, SSE envelopes. Rust-only additions
  (login) stay untouched.
- **Error mapping** (Go `handleError`, `internal/server/proto.go`): 404
  workspace-not-found; 400 `ErrInvalidTheme`, bad JSON body, missing
  worktree path; 409 busy-class errors; 500 everything else **including
  all git errors, `invalid branch name`, `not a git repository`, `skill
  not found: <id>`, `worktrees are not available`, and SQL errors**.
  Error bodies use the existing `error_response` helper (same shape as
  Go `jsonError`). Success bodies use the existing `json_response`
  helper (trailing newline, `application/json`).
- **Test style:** port Go scenarios into Rust integration tests in
  `supervisor/tests/e2e_wire.rs` that spawn the built binary and drive
  it over HTTP/SSE. Pure logic gets in-module unit tests. Offline
  fixtures only. Use temp dirs, never the real home.
- **Uncommitted work from another session:** `docs/plans/README.md`,
  `docs/plans/rust-execution-supervisor.md`,
  `supervisor/src/{db,server,supervisor,workspace}.rs`,
  `supervisor/tests/e2e_wire.rs` have uncommitted edits. Build on top;
  never `git checkout`/`restore` them. Stage only what each commit owns.
- **Commands (every task):**
  - `cargo test --manifest-path supervisor/Cargo.toml`
  - `cargo clippy --locked --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`
  - `cargo fmt --manifest-path supervisor/Cargo.toml -- --check`
- **Migrations:** nothing new. `disabled_skills`, `enabled_skills`,
  `worktrees`, `sessions.directory` already exist in
  `supervisor/src/migrations/` (byte-identical to Go). Keep
  `diff -r internal/db/migrations supervisor/src/migrations` clean.
- **Commit format:** one-line semantic commits (`feat(supervisor): ...`).

## Review Focus

1. **Error-class parity:** every failure path returns the Go status
   code and verbatim message (traps listed in each task).
2. **Event shapes and replay:** `host_theme` envelopes and attach-time
   replay ordering match Go; session directory updates publish session
   `updated`.
3. **Side effects:** DB rows (`worktrees`, `disabled_skills`,
   `enabled_skills`, `sessions.directory`), global config writes
   (`options.disabled_skills`), git argv, marker files, hidden
   `<system_reminder>` messages.
4. **No 501 left** for any v1 route and the docs routes; unknown routes
   and wrong methods still answer 501.
5. **Module boundaries:** new logic lives in focused modules
   (`theme.rs`, `gitutil.rs`, `worktree.rs`, `project_init.rs`,
   `skills.rs`, `docs.rs`), each with unit tests; `server.rs` only wires
   routes and translates errors.

---

## T1 — Theme proto types and validation module

**Files:** `supervisor/src/proto.rs`, `supervisor/src/theme.rs` (new),
`supervisor/src/lib.rs`.

**Steps**

1. Generate the three static tables into `supervisor/src/theme.rs` from
   the Go source (module cache has `charm.land/tone`):
   - `PaletteFields()` names, in Go order: `PALETTE_FIELDS: &[&str]`
     (56 entries; first `primary`, last from the Go list).
   - `SyntaxFields()` names, in Go order: `SYNTAX_FIELDS: &[&str]`
     (29 entries; first `text`, includes `generic_subheading` last).
   - `tone.Keys()` lowercased names + aliases `ash`, `charcoal`:
     `CHARMTONE_NAMES: &[&str]` (sorted).
   Use a throwaway Go program (`env -u LD_PRELOAD go run` on device) to
   print the exact lists; commit only the Rust constants. Add a unit
   test asserting the counts 56 / 29 and spot values
   (`primary`, `fg_base`, `text`, `keyword`, `generic_subheading`,
   `ash`, `charcoal`, and one long CharmTone name).
2. Add proto types in `supervisor/src/proto.rs`:

   ```rust
   #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
   pub struct HostTheme {
       #[serde(default, skip_serializing_if = "String::is_empty")]
       pub name: String,
       #[serde(default, skip_serializing_if = "String::is_empty")]
       pub source: String,
       #[serde(default, skip_serializing_if = "String::is_empty")]
       pub base: String,
       #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
       pub palette: BTreeMap<String, String>,
       #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
       pub syntax: BTreeMap<String, String>,
       #[serde(default, skip_serializing_if = "Option::is_none")]
       pub transparent: Option<bool>,
   }

   #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
   pub struct HostThemeState {
       pub workspace_id: String,
       pub theme: Option<HostTheme>, // serialized as null when unset
   }
   ```

   Use `BTreeMap` (sorted iteration gives deterministic `ignored`
   order; Go sorts keys before iterating, so this matches).
   `HostTheme::equal`: derived `PartialEq` matches Go `Equal` (nil vs
   empty maps both deserialize to empty map; `Option<bool>` nil check
   matches).
3. Implement validation in `supervisor/src/theme.rs`:

   ```rust
   pub const BUILTIN_THEMES: &[&str] = &[
       "charmtone-panther", "gruvbox-dark", "kanso-evening-zen",
       "kanso-morning-matcha", "keanu", "kitt", "murasaki-ink",
       "murasaki-ink-light", "rose-pine", "rose-pine-dawn",
       "rose-pine-moon",
   ];

   pub fn validate_host_theme(
       global_dir: &Path,
       base: &str,
       palette: &BTreeMap<String, String>,
       syntax: &BTreeMap<String, String>,
   ) -> Result<Vec<String>, String>;
   ```

   Rules, ported verbatim from `internal/ui/styles/host_theme.go`
   (`parseHostTheme`, `ValidateHostTheme`, `hostThemeBase`) and
   `palette.go` / `theme_file.go`:
   - **Iterate palette then syntax, keys in sorted order.**
   - Unknown key → push `palette.<k>` / `syntax.<k>` to `ignored`
     (never an error).
   - Empty value (`""`) → skipped silently.
   - Invalid value → push error item
     `format!("{map}.{k}: invalid color {:?}", v)` (Go `%q`; for
     `\n`-free values Rust `{:?}` matches Go quoting). No trimming.
   - After both maps, if any error items:
     `Err(format!("invalid theme colors: {}", errs.join("; ")))`.
   - **Color acceptance for host themes** (`isValidHostColor`):
     - starts with `#`: must match `^#([0-9a-fA-F]{3}|[0-9a-fA-F]{6})$`
       (`#rgba` and `#rrggbbaa` rejected).
     - otherwise: ANSI index matching
       `^([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$` (no leading
       zeros: `"00"`, `"007"` rejected) **or** lowercase match in
       `CHARMTONE_NAMES` (case-insensitive, no trim).
   - **Base validation** runs after colors when `base != ""`: call
     `resolve_base(global_dir, base, &mut HashSet::new())`:
     - `key = base.to_lowercase()`, map deprecated `"charmtone"` →
       `"charmtone-panther"`.
     - Cycle: if `visiting.contains(&key)` → error
       `theme inheritance cycle at "<key>"`.
     - User theme file wins over a builtin of the same key: look in
       `<global_dir>/themes/<key>.json`, then case-insensitive scan of
       `<global_dir>/themes/` for `<key>.json`.
       - Parse file as JSON object. On read/parse failure the detail is
         `read theme file: ...` / `parse theme file: ...`; a file whose
         `palette` contains an invalid color fails with
         `theme file <basename>: invalid palette colors: ...`. Port the
         prefixes from `theme_file.go` (`LoadThemeFile`) and
         `palette.go` (`Palette.Validate`). User-theme palette colors
         accept the general hex forms (`#rgb`, `#rgba`, `#rrggbb`,
         `#rrggbbaa`) plus ANSI and CharmTone names.
       - Recurse into its `base` (empty → `charmtone-panther`), with the
         same self-reference rule as Go (`resolveThemePalette`: a theme
         file whose base equals its own key and names a builtin builds
         on that builtin).
     - Otherwise builtin lookup in `BUILTIN_THEMES`; miss → error
       `unknown theme "<base>"; available themes: <BUILTIN_THEMES joined ", ">`.
     - Any base error is wrapped once as `base theme: <detail>`.
   - `Ok(ignored)` on success.
4. Register `mod theme;` (via `lib.rs` `pub mod theme;`).
5. Unit tests (`#[cfg(test)] mod tests` in `theme.rs`):
   - colors: `#abc`, `#A1B2C3`, `0`, `42`, `255`, `Sash`/`sash`,
     `charcoal` accepted; `#abcd`, `#aabbccdd`, `256`, `007`, ` 0`,
     `#ggg`, `" "`, `""`-as-value handling (empty skipped, not error),
     unknown name rejected.
   - unknown keys ignored and returned sorted: palette sees
     `palette.zzz` before `syntax.aaa`? (palette loop first, then
     syntax, each sorted).
   - multiple bad colors joined with `"; "` under the
     `invalid theme colors: ` prefix.
   - base: builtin case-insensitive (`Charmtone-Panther`), deprecated
     `charmtone`, unknown base message exact with sorted list, user
     theme file in a temp `global_dir` overriding/adding a name,
     recursive user bases, cycle error, malformed JSON error, invalid
     palette color in file error.
6. Run the three commands; commit
   `feat(supervisor): add host theme validation`.

---

## T2 — Theme endpoints, workspace state, events, attach replay

**Files:** `supervisor/src/server.rs`, `supervisor/src/workspace.rs`,
`supervisor/src/events.rs`, `supervisor/tests/e2e_wire.rs`.

**Steps**

1. Replace the `Workspace.host_theme: String` placeholder with
   `theme: Mutex<Option<HostTheme>>` (or extend the existing lock that
   guards workspace in-memory state; no persistence — Go never persists
   host themes). Add on `Workspace`:

   ```rust
   pub fn host_theme_state(&self) -> HostThemeState;
   pub fn set_host_theme(
       &self,
       theme: Option<HostTheme>,
       publish: impl FnOnce(ThemeChange, &HostThemeState),
   ) -> HostThemeState;
   ```

   `ThemeChange` = `Updated | Deleted`. Behavior mirrors Go
   `SetHostTheme` (`internal/backend/theme.go`): compare with current
   using `HostTheme::equal` (None vs None equal; None vs Some never);
   on equal return current state without calling `publish`; otherwise
   store, build `HostThemeState { workspace_id, theme }`, call
   `publish` **while holding the lock** (ordering), return state.
   `publish` emits an SSE `host_theme` event.
2. Workspace lookup: use the existing registry lookup in `server.rs`
   (`Registry` / `AppState`). Unknown workspace → 404 with the same
   message other handlers produce (Go `workspace not found`).
3. Proto state already added in T1. Add routes:
   - `GET /v1/workspaces/{id}/theme` → 200
     `{"workspace_id":"<id>","theme":null|<HostTheme>}`.
   - `POST /v1/workspaces/{id}/theme`:
     - Body cap 65_536 bytes: reject with **413** and message
       `theme request is too large` (check `Content-Length` and use a
       capped read; do not read unbounded).
     - Parse as JSON value; malformed → **400** `failed to decode request`
       (match Go `theme.go` decode error path; verify verbatim in
       `internal/server/theme.go`).
     - Must be an object containing key `"theme"`; missing key → **400**
       `missing theme; send {"theme": null} to clear it`.
     - `theme: null` → clear (None). Present object → deserialize
       `HostTheme` (unknown JSON fields ignored, matching Go). Wrong
       types → 400 per Go decode path.
     - Validate with `theme::validate_host_theme(global_config_dir,
       &t.base, &t.palette, &t.syntax)`; `global_config_dir` comes from
       the workspace's discovery env/global config path (reuse
       `config_file::DiscoveryEnv::global_data` parent, same source as
       `ws.config.get_path("providers")` config dir). On validation
       error → **400** with `invalid theme: <detail>` (Go wraps
       `ErrInvalidTheme`; confirm exact prefix in
       `internal/backend/errors.go` and match it). Log ignored keys at
       debug level only.
     - Call `set_host_theme(clone, publish)`; respond 200 with the
       resulting state (workspace_id always the workspace id; cleared →
       `"theme":null`).
   - Publish shape:
     `{"type":"host_theme","payload":{"type":"updated"|"deleted","payload":{"workspace_id":"...","theme":...}}}`
     using `events::payload_type::HOST_THEME`, existing `wrap`, and the
     updated/deleted event-type constants (add `DELETED` if missing).
     `deleted` when cleared; `updated` when set.
4. Attach replay: in the SSE handler (`handle_workspace_events`),
   after subscribe/attach and following Go's replay order in
   `internal/server/proto.go` (`replayHostTheme`), if the workspace has
   a host theme, send one `host_theme` envelope with type `updated` and
   the current `HostThemeState` to the attaching client only. Unset
   theme sends nothing.
5. Wire tests in `e2e_wire.rs` (new section `// --- host theme ---`):
   - fresh workspace `GET .../theme` → 200
     `{"workspace_id":"<id>","theme":null}`.
   - `POST {"theme":{"base":"","palette":{"primary":"#ff0000"},"syntax":{"keyword":"Sash"},"unknown":1}}`
     → 200 with palette/syntax echoed and no unknown field; then GET
     returns the same.
   - immutable topic keys are not required (`name`/`source` echoed).
   - `POST {"theme":{"palette":{"primary":"#ff0000ff"}}}` → 400, body
     message starts `invalid theme: invalid theme colors: palette.primary: invalid color "#ff0000ff"`.
   - `POST {"theme":{"base":"nope"}}` → 400 containing
     `base theme: unknown theme "nope"; available themes:`.
   - `POST {}` → 400 exact
     `missing theme; send {"theme": null} to clear it`.
   - body of 65_537 bytes → 413 exact `theme request is too large`.
   - `POST {"theme":null}` after a set → 200 `"theme":null`.
   - SSE: attach (existing SSE helper), set theme → one `host_theme`
     event type `updated` with the state; setting an equal theme again
     produces no second event (read with short timeout); clearing →
     `deleted` event with `theme:null`.
   - attach after a theme is already set → first read is the replay
     `host_theme` `updated`; after clear, a new attach receives no
     theme frame (assert next frame of another event or timeout).
   - unknown workspace GET/POST → 404.
6. Run the three commands; commit
   `feat(supervisor): serve host theme endpoints with events`.

---

## T3 — `gitutil` branch reader and git branch endpoint

**Files:** `supervisor/src/gitutil.rs` (new), `supervisor/src/lib.rs`,
`supervisor/src/proto.rs`, `supervisor/src/server.rs`,
`supervisor/tests/e2e_wire.rs`.

**Steps**

1. Port `internal/gitutil/branch.go` to `supervisor/src/gitutil.rs`:

   ```rust
   /// Current branch name for `dir`; empty when not in a git repo,
   /// detached HEAD, or any error occurs.
   pub fn current_branch(dir: &Path) -> String;
   pub fn find_git_dir(dir: &Path) -> Option<PathBuf>; // private ok
   ```

   Rules: start from `dir` made absolute (via `std::path::absolute` /
   existing helper; clean `.`/`..` lexically when canonicalize fails);
   walk parents; if `<dir>/.git` exists and is a dir → return it; if it
   is a file, trim and strip `gitdir:` prefix (trim after), resolve
   relative paths against `<dir>`, return that path; if neither,
   continue to parent; stop at filesystem root. Read `<gitdir>/HEAD`;
   trim; strip `ref: refs/heads/` → branch name; anything else → "".
   Never returns an error.
2. Add `GitBranchResponse { branch: String }` (`json:"branch"`) to
   `proto.rs`.
3. Handler `GET /v1/workspaces/{id}/git/branch`: path id; query `dir`
   (optional). Look up workspace (404). Resolve the directory: `dir`
   query value when non-empty, else the workspace's base/working
   directory (use the same field/method existing tool handlers use for
   workspace path). Respond 200 `{"branch": current_branch(dir)}`. No
   error paths beyond workspace 404; empty dir never errors.
4. Unit tests in `gitutil.rs` with temp dirs and real `git` (available
   on device/CI; create repos with a small helper:
   `git init -q`, `git -c user.email=a@b -c user.name=a commit ...`,
   `git symbolic-ref` to pin branch name `main` for determinism):
   - plain repo → `main`; subdirectory → `main`;
   - detached HEAD (`git checkout --detach`) → "";
   - linked worktree (`git worktree add` → `.git` file with
     `gitdir: ...`) → branch name, including relative gitdir case
     (hand-write a repo layout with a relative `gitdir:` pointer);
   - non-repo temp dir → ""; missing HEAD → "";
   - garbage `.git` file without `gitdir:` → "".
5. Wire tests (`// --- git branch ---`): create workspace rooted at a
   temp git repo → GET returns `{"branch":"main"}`; `?dir=<subdir>` →
   `{"branch":"main"}`; workspace on a plain temp dir → `{"branch":""}`;
   unknown id → 404.
6. Run the three commands; commit
   `feat(supervisor): serve git branch endpoint`.

---

## T4 — Worktrees (git layer, DB inventory, endpoints)

**Files:** `supervisor/src/gitutil.rs` (extend),
`supervisor/src/worktree.rs` (new), `supervisor/src/db.rs`,
`supervisor/src/proto.rs`, `supervisor/src/server.rs`,
`supervisor/src/lib.rs`, `supervisor/tests/e2e_wire.rs`.

**Steps**

1. **Git command layer** in `gitutil.rs` (port
   `internal/gitutil/worktree.go` verbatim; blocking
   `std::process::Command`, `current_dir` = repo dir):
   - Error type `GitError { operation: String, message: String }`;
     `Display`: `message` when non-empty else
     `git worktree <operation> failed` (operation is the joined args
     for `git()` failures; for `BranchExists` coded failures the message
     is explicit). `git()`: on spawn failure message = io error string;
     on non-zero exit message = `trim(stderr)`, falling back to the
     spawn/exit error string when empty.
   - `repo_root(dir) -> Result<PathBuf, String>`:
     `git rev-parse --show-toplevel`; failure →
     `not a git repository: <git error>`; empty stdout →
     `not a git repository: <dir>`; result cleaned.
   - `list_worktrees(dir) -> Result<Vec<GitWorktree>, String>`:
     `git worktree list --porcelain`; parse blocks split on blank
     lines: `worktree <path>`, `HEAD <sha>`, `branch refs/heads/<x>`
     (strip prefix), flags `bare`, `detached`, `locked`,
     `prunable` (with optional trailing reason, presence matters);
     first entry `main = true`. Empty input → empty vec.
   - `add_worktree(dir, path, branch, create)`: create parent dirs of
     `path` (`create_dir_all`, error
     `creating worktree parent directory: <e>`); argv
     `worktree add -b <branch> <path>` when `create`, else
     `worktree add <path>` (+ `<branch>` when branch non-empty);
     empty branch with `create=true` → error
     `a branch name is required to create a worktree`.
   - `remove_worktree(dir, path, force)`: `worktree remove [--force]
     <path>`.
   - `branch_exists(dir, branch) -> Result<bool, String>`:
     `valid_branch_name(branch)` false → error `invalid branch name`
     (pre-check in create; `branch_exists` itself formats
     `invalid branch name "<name>"` like Go, but create pre-checks);
     run `git show-ref --verify --quiet refs/heads/<branch>`; exit 0
     true, exit 1 false, other →
     `git show-ref exited with status <code>`; spawn failure → git
     error.
   - `valid_branch_name(name) -> bool`: exact Go rules: non-empty,
     byte length <= 128, not starting `-`, not ending `/` or `.`, no
     `..`, none of ` ~^:?*[\\`, no component empty / starting `.` /
     ending `.lock` when split on `/`, no char `<= ' '` or `0x7f`.
   - `default_worktree_dir(root)`: sibling
     `<parent>/<basename>-worktrees`.
2. **DB helpers** in `db.rs` (table `worktrees` already migrated;
   match Go `internal/db/sql/worktrees.sql`):
   - `WorktreeRow { directory, strategy, created_at, updated_at }`.
   - `list_worktrees() -> Result<Vec<WorktreeRow>>` ordered
     `created_at DESC, directory ASC`.
   - `upsert_worktree(directory, strategy)`:
     `INSERT ... (directory, strategy, created_at, updated_at) VALUES
     (?, ?, strftime('%s','now'), strftime('%s','now')) ON
     CONFLICT(directory) DO UPDATE SET strategy=excluded.strategy,
     updated_at=strftime('%s','now')`.
   - `delete_worktree(directory)`.
3. **Service** in `supervisor/src/worktree.rs` (port
   `internal/worktree/worktree.go`):
   - `list(db, base_dir) -> Result<Vec<Worktree>, String>`:
     discover = `repo_root`, `list_worktrees`, sync (upsert every live
     entry cleaned with strategy `"git"`; delete stored rows whose
     directory is not in the live set); on discover error, fall back
     to stored rows: if listing stored fails or is empty return the
     original error, else map each row to
     `Worktree { path: directory, main: same_dir(directory, base_dir), ..default }`.
   - `create(db, base_dir, name) -> Result<String, String>`:
     pre-check `valid_branch_name(name)` → `invalid branch name`;
     `repo_root`; `list_worktrees`; if any entry branch == name →
     `branch "<name>" already has a worktree at <path>`; `branch_exists`;
     path = `<default_worktree_dir(root)>/<name>`; if exists →
     `worktree path "<path>" already exists`; `add_worktree(create =
     !exists)`; upsert `(clean(path), "git")`; return path string.
   - `remove(db, base_dir, directory, force)`: `repo_root`,
     `remove_worktree`, then `delete_worktree(clean(directory))`.
   - `same_dir(a, b)`: lexical absolute + clean compare.
4. **Proto** (`proto.rs`): `Worktree { path, head, branch, bare,
   detached, locked, prunable, main }` with Go json tags/omitempty
   (`path` always; rest skip when empty/false);
   `WorktreeCreateRequest { name }`;
   `WorktreeCreateResponse { directory }`.
5. **Handlers**:
   - `GET /v1/workspaces/{id}/worktrees`: workspace 404; list via
     service; empty list serializes as `null` (Go nil slice), non-empty
     as array of `Worktree`.
   - `POST /v1/workspaces/{id}/worktrees`: body decode failure → 400
     `failed to decode request`; create errors **all → 500** with the
     error message (including `invalid branch name`, `not a git
     repository: ...`, duplicate branch, existing path, git stderr);
     200 `{"directory":"<path>"}`.
   - `DELETE /v1/workspaces/{id}/worktrees`: query `path` decoded;
     missing/empty → 400 `missing worktree path`; `force` is true only
     when query value is exactly `"true"`; errors → 500; success → 200
     empty body (match existing status-only helper).
   - Worktrees are always available in Rust (DB exists), so no
     "worktrees are not available" path.
6. **Tests**
   - Unit (`gitutil.rs`, temp repos via `git init -q` + commit):
     `valid_branch_name` accept/reject table covering every rule;
     porcelain parsing incl. detached/locked/prunable/bare and main
     flag; add/list/remove roundtrip; branch_exists true/false;
     default dir; repo_root on non-repo error prefix
     `not a git repository:`.
   - Unit (`worktree.rs`, temp DB + repo): create new branch → dir
     exists and row stored; create existing branch (no worktree) checks
     it out; duplicate branch error; path exists error; sync drops
     stale rows and keeps live; list fallback to stored rows when repo
     missing (row present → entries with main computed, no rows →
     original `not a git repository` error); invalid name exact error.
   - Wire (`e2e_wire.rs`, `// --- worktrees ---`): workspace on a
     temp git repo; `GET` includes main worktree (`main: true`,
     `branch: "main"`, non-empty `head`); `POST {"name":"feat-x"}` →
     directory `<parent>/<repo>-worktrees/feat-x`; GET includes it;
     repeat POST → 500 containing `already has a worktree`;
     POST `{"name":"bad name"}` → 500 message `invalid branch name`;
     POST body `{` → 400 `failed to decode request`;
     `DELETE` without `path` → 400 `missing worktree path`;
     `DELETE ?path=...` → 200 empty body and GET no longer lists it;
     dirty worktree remove without force → 500 then `force=true` → 200;
     non-git workspace: GET → 500 message starts
     `not a git repository:` (unless stored rows exist), POST → 500;
     unknown workspace all methods → 404.
7. Run the three commands; commit
   `feat(supervisor): add worktree inventory and endpoints`.

---

## T5 — Project initialization module and endpoints

**Files:** `supervisor/src/project_init.rs` (new),
`supervisor/src/lib.rs`, `supervisor/src/proto.rs`,
`supervisor/src/server.rs`, `supervisor/tests/e2e_wire.rs`.

**Steps**

1. Port `internal/config/init.go` into `project_init.rs`:
   - `const INIT_FLAG_FILENAME: &str = "init";`
   - `const DEFAULT_INITIALIZE_AS: &str = "AGENTS.md";`
   - `needs_initialization(working_dir, data_dir) -> Result<bool, String>`:
     - marker = `data_dir/init`; `fs::metadata` ok → `Ok(false)`;
       error != NotFound →
       `failed to check init flag file: <e>`.
     - `context_file_exists(working_dir)`: `read_dir` error →
       `failed to check for context files: <e>`. Collect lowercase
       names of **non-directory** entries. Compare against the
       lowercased **basenames** of Go's `defaultContextPaths`
       (`internal/config/config.go`): effective set is
       `copilot-instructions.md`, `.cursorrules`, `claude.md`,
       `claude.local.md`, `gemini.md`, `crush.md`, `crush.local.md`,
       `agents.md` (verify programmatically against the Go list; the
       `.cursor/rules/` entry contributes no filename). Any match →
       false.
     - `dir_has_no_visible_files(working_dir)`: use the Rust ignore
       machinery in `tools.rs` (bounded fsext port: fast-ignore dirs
       including `.crush`, common ignore patterns, root
       `.gitignore`/`.crushignore`, depth 1) — expose a
       `pub(crate) fn dir_has_no_visible_files(dir: &Path) -> io::Result<bool>`
       helper in `tools.rs` (or a small shared module) reusing the
       exact existing matcher; error →
       `failed to check if directory is empty: <e>`. Empty → false.
     - otherwise `Ok(true)`.
   - `mark_initialized(data_dir) -> Result<(), String>`:
     `File::create(data_dir.join("init"))` (truncate-create, **no**
     `create_dir_all`); error → `failed to create init flag file: <e>`.
   - `init_prompt(working_dir, config) -> Result<String, String>`:
     - `initialize_as` = config `options.initialize_as` when non-empty,
       else `DEFAULT_INITIALIZE_AS`.
     - Prompt source: if `options.prompts.initialize` is a non-empty
       path: expand `~`, if still relative join with `working_dir`;
       `fs::read_to_string` error →
       `reading initialize prompt: <e>`; use file contents (templated
       like Go). Otherwise use the embedded default template copied
       verbatim from `internal/agent/templates/initialize.md.tpl`
       (as a Rust `const` with `{initialize_as}` placeholder).
     - Render: replace every `{{.Config.Options.InitializeAs}}` with
       `initialize_as` (Go templates this name too). Document in the
       plan-status file that other Go template actions are not
       interpreted (the default template uses only this action).
       Render errors cannot occur.
2. **Proto**: `ProjectNeedsInitResponse { needs_init: bool }` (tag
   `needs_init`); `ProjectInitPromptResponse { prompt: String }`.
3. **Handlers**:
   - `GET /v1/workspaces/{id}/project/needs-init`: workspace 404;
     errors → 500 message; 200 `{"needs_init":<bool>}`. Use the
     workspace's path, data dir (`ws.data_dir` / workspace data dir
     resolution) and config.
   - `POST /v1/workspaces/{id}/project/init`: 404; mark; on error 500;
     on success publish `config_changed` via existing
     `announceConfigChanged` equivalent (`events::ConfigChanged` +
     `publish_config_changed` helper in `server.rs` around line 3833,
     mirroring Go `publishConfigChanged`); respond **200 with empty
     body**.
   - `GET /v1/workspaces/{id}/project/init-prompt`: 404; errors 500;
     200 `{"prompt":"..."}`.
4. **Tests** (unit in `project_init.rs` + wire):
   - Unit: marker present → false; marker is directory? (stat ok →
     false, matches Go `os.Stat`); context file in any case (e.g.
     `agents.md`, `AGENTS.MD`) → false; dir containing only `.crush/`
     or ignored files (e.g. `foo.log` ignored by `.gitignore`, or
     `.git/` fast-ignore) → false; dir with a visible `main.go` → true;
     unreadable dir → error prefix; `mark_initialized` creates empty
     file and fails when data dir missing; prompt default contains
     `AGENTS.md`, custom `initialize_as` `CRUSH.md` replaces both
     occurrences, override file read relative to workspace and
     placeholder substituted, missing override file error prefix.
   - Wire (`// --- project init ---`): workspace with a visible file →
     `GET needs-init` `{"needs_init":true}`; POST init → 200 empty
     body and `<data_dir>/init` exists; GET needs-init → false; attach
     SSE before POST and assert `config_changed` event delivered;
     workspace with only `AGENTS.md` → false; empty workspace → false;
     init-prompt returns default containing
     `Create/update`/`**AGENTS.md**`? (assert contains `AGENTS.md` and
     the exact opening sentence from the template); unknown workspace
     404.
5. Run the three commands; commit
   `feat(supervisor): port project initialization endpoints`.

---

## T6 — Skills discovery, catalog, list/read endpoints

**Files:** `supervisor/src/skills.rs` (new),
`supervisor/src/builtin_skills/{crush-config,crush-hooks,jq}/SKILL.md`
(copied verbatim from `internal/skills/builtin/`),
`supervisor/src/lib.rs`, `supervisor/src/proto.rs`,
`supervisor/src/workspace.rs`, `supervisor/src/server.rs`,
`supervisor/tests/e2e_wire.rs`.

**Steps**

1. **Copy builtin skills** from Go into the Rust tree (three
   `SKILL.md` files, unchanged bytes) and embed with `include_str!`
   keyed by id `crush://skills/<dir>/SKILL.md`, `Path`
   `crush://skills/<dir>`, `Builtin = true`.
2. **Skills module** (`skills.rs`), porting
   `internal/skills/{skills,manager,catalog,embed}.go`:
   - Types:
     ```rust
     pub enum SkillSource { System, User, Project } // "system"|"user"|"project"
     pub struct Skill {
         pub name: String,
         pub description: String,
         pub user_invocable: bool,
         pub disable_model_invocation: bool,
         pub license: Option<String>,
         pub compatibility: Option<String>,
         pub instructions: String,
         pub path: String,           // directory (or crush://skills/<dir>)
         pub skill_file_path: String, // absolute SKILL.md path or builtin id
         pub builtin: bool,
     }
     pub struct CatalogEntry { id, name, description, label, source, user_invocable }
     pub struct ReadResult { name, description, source, builtin }
     pub struct DiscoveryState { name, path, state: u8 /* 0 normal, 1 error */ }
     pub struct Catalog { all: Vec<Skill>, active: Vec<Skill>, states: Vec<DiscoveryState>, resolved_paths: Vec<String>, working_dir: String }
     ```
   - **Path resolution** (`resolve_paths(skills_paths, working_dir, resolver)`):
     expand `~`/`~/` and `$VAR` style env references with the same
     expander the config loader uses; if the Rust loader already
     appends global/project defaults to `options.skills_paths`, consume
     them as-is; otherwise mirror Go exactly: `$CRUSH_SKILLS_DIR` if set
     else `~/.config/crush/skills`, `~/.config/agents/skills`,
     `~/.agents/skills`, `~/.claude/skills`, then
     `ProjectSkillsDir(working_dir)` = `.agents/skills`,
     `.crush/skills`, `.claude/skills`, `.cursor/skills` under
     `working_dir` and, when `working_dir` is inside a git worktree
     whose root differs, the same four under that root. Verify against
     the Rust config loader code and add whichever piece is missing;
     unit-test order.
   - **Discovery** (`discover_from_config(skills_paths, disabled_skills, working_dir)`):
     builtin skills first (order: crush-config, crush-hooks, jq);
     walk each resolved path recursively (following symlinked dirs;
     unreadable/missing base skipped) finding files named `SKILL.md`;
     skip duplicate paths already seen; parse + validate each; a
     failed file becomes an error state (name `""` unless parsed) and
     is not added; valid skills sorted by `(lowercase path,
     lowercase name)` stable; dedupe by name **last wins** (user/
     project skills override builtin); `active` =
     `all` minus names in `disabled_skills` (config-disabled list at
     discovery time); states = builtin states + user states, dedup by
     name (last wins, unnamed errors kept) sorted by
     `lowercase path`.
   - **Parsing** (`parse_content`): strip UTF-8 BOM, normalize
     `\r\n`/`\r` to `\n`; first non-empty trimmed line must be `---`
     else `no YAML frontmatter found`; find next trimmed `---` else
     `unclosed frontmatter`; parse frontmatter as simple YAML: keys
     `name`, `description`, `user-invocable` (bool), `disable-model-invocation`
     (bool), `license`, `compatibility`; quoted or bare scalars, `#`
     comments after values only when Go YAML would treat them as
     comments; unknown keys ignored; invalid YAML → `parsing
     frontmatter: ...`. `instructions` = trimmed body.
   - **Validation** (`validate`): name required; byte length <= 64;
     regex `^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`; when `path` is a
     filesystem path (non-builtin, non-empty) `file_name(parent)`
     must equal `name` case-insensitively, error text includes
     `name "<name>" must match directory "<base>"`; description
     required; description rune count <= 1024; compatibility rune
     count <= 500. Filesystem path store absolute joined path (do not
     resolve symlinks). Errors mirror Go's messages.
   - **Catalog/label/read** (port `catalog.go`):
     - `catalog()` → entries from `active` in order: `id =
       skill_file_path`, `label`: builtin `system:<name>`, source
       `system`; filesystem: find first resolved path base that
       contains the file (not escaping via `..`); if that base is
       inside `working_dir` → `project:<dir basename>`, source
       `project`; else `user:<dir basename>`, source `user`; fallback
       `user:<dir basename>`. `<dir basename>` = basename of the
       skill's parent directory.
     - `read_content(id)` → find in `active` by
       `skill_file_path == id` else error `skill not found: <id>`;
       builtin reads embedded content, error
       `read builtin skill "<id>": ...`; filesystem reads file, error
       `read skill "<id>": <e>`; returns bytes + result
       `{name, description, source, builtin}`.
   - **Base64** for wire content: use an existing dependency if
     present; otherwise implement a small standard base64 encoder in
     `skills.rs` with RFC 4648 test vectors.
3. **Workspace wiring**: at workspace creation (after config
   resolution), compute `Catalog` from `options.skills_paths`,
   `options.disabled_skills`, workspace base dir; store on `Workspace`
   (`OnceLock<Catalog>` or plain field) with accessor
   `pub fn skills_catalog(&self) -> &Catalog`. Populate the workspace
   create response `skills` field (`proto::SkillState` list) from the
   catalog states (`state` 0/1, `name`, `path`) instead of echoing
   client input; update existing tests that assumed client-sent skills
   are echoed.
4. **Proto**: `SkillInfo { id, name, description, label, source,
   user_invocable }` (tag `user_invocable`);
   `ReadSkillRequest { skill_id }`;
   `ReadSkillResponse { content: String /* base64 */, result:
   SkillReadResult }`; `SkillReadResult { name, description, source,
   builtin }`. (`SkillState` already exists.)
5. **Handlers**:
   - `GET /v1/workspaces/{id}/skills` → workspace 404; 200 array of
     `SkillInfo`; empty → `[]`.
   - `POST /v1/workspaces/{id}/skills/read` → decode failure 400
     `failed to decode request`; unknown id → **500** message
     `skill not found: <id>`; 200
     `{"content":"<base64>","result":{...}}`.
6. **Tests** (unit in `skills.rs` + wire):
   - Unit: frontmatter parsing (BOM, CRLF, missing/unclosed markers,
     quoted values, bools, comments, invalid), validation cases (bad
     name chars, length, dir mismatch, missing description, long
     compatibility), dedupe last-wins, disabled filter, sorting,
     labels for system/user/project, read builtin/user/project,
     resolve path order, base64 vectors.
   - Wire (`// --- skills ---`): fresh workspace with no skills →
     `GET /skills` returns exactly the three builtin entries in order
     with `source:"system"`, `label:"system:<name>"`,
     `id:"crush://skills/<dir>/SKILL.md"`, `user_invocable` matching
     frontmatter; add `.agents/skills/my-skill/SKILL.md` before
     creating workspace → list includes project entry
     (`id` absolute, `label:"project:my-skill"`, `source:"project"`);
     name collision with builtin (`crush-config`) project wins (single
     entry, source project); invalid skill not listed; workspace
     create response `skills` contains state entries; user
     `options.skills_paths` (absolute temp dir via workspace
     `crush.json`) entry has `source:"user"`, `label:"user:<dir>"`;
     read builtin returns base64 decoding to embedded file and result
     `builtin:true`; read project skill returns file bytes and
     `builtin:false`; read unknown → 500 body message
     `skill not found: nope`; malformed read body → 400; unknown
     workspace 404.
7. Run the three commands; commit
   `feat(supervisor): discover skills and serve list/read endpoints`.

---

## T7 — Skills overrides, config-disabled toggle, skill tool filtering

**Files:** `supervisor/src/db.rs`, `supervisor/src/server.rs`,
`supervisor/src/workspace.rs`, `supervisor/src/skills.rs`,
`supervisor/src/tools.rs`, `supervisor/tests/e2e_wire.rs`.

**Steps**

1. **DB helpers** (`db.rs`, mirror `internal/db/sql/skills_toggle.sql`):
   - `list_skills_disabled() -> Result<Vec<String>>` (`ORDER BY name`),
     `insert_skill_disabled(name)` (`INSERT OR IGNORE`),
     `delete_skill_disabled(name)`;
   - `list_skills_enabled()`, `insert_skill_enabled(name)`,
     `delete_skill_enabled(name)`.
   - `set_skill_disabled(name, disabled, config_disabled)` inside one
     transaction: the Go precedence from
     `internal/session/session.go:408`: if `disabled` insert into
     disabled (else delete); then if `!disabled && config_disabled`
     insert into enabled else delete from enabled.
2. **Config write** for `skills/config-disabled`: reuse the existing
   global config write path (`config_file::DiscoveryEnv::global_data`
   → parent dir → `crush.json`, or the exact global config path the
   Rust loader reads; use `config_file::write_config_field` /
   atomic write). Read current JSON (absent → `{}`), collect
   `options.disabled_skills` array, remove `name`, append if
   `disabled`, sort, write back preserving all other keys; after write,
   refresh the workspace's config snapshot using the same reload path
   as `config/set` (or update the in-memory `options.disabled_skills`
   if reload isn't exposed) so subsequent config-disabled checks see
   the new value. Failures → 500.
3. **Handlers** (ports of `internal/server/config.go` skills
   handlers):
   - `GET /v1/workspaces/{id}/skills/disabled` → 200 array (empty
     `[]`), workspace 404.
   - `POST /v1/workspaces/{id}/skills/disabled` body
     `SkillSetDisabledRequest { name, disabled }`; malformed → 400
     `failed to decode request`; call `set_skill_disabled` with
     `config_disabled` = current `options.disabled_skills` contains
     `name`; 200 empty body; errors 500.
   - `GET /v1/workspaces/{id}/skills/enabled` → 200 array (empty
     `[]`).
   - `POST /v1/workspaces/{id}/skills/config-disabled` same body;
     write global config; 200 empty body; errors 500.
4. **Skill tool / prompt filtering**:
   - Replace the skill tool's client-sent `SkillState` lookup with the
     workspace catalog: restore content from catalog
     (`active` skills minus currently disabled config names; builtin
     content embedded, user/project content read from disk).
   - Provide `Workspace::active_skills()` applying current
     `options.disabled_skills` (Go `prompt.go:344` `skills.Filter`)
     while the catalog snapshot itself stays create-time (matches Go
     server: `ListSkills` reads the create-time manager snapshot;
     config toggles do not rewrite it). Repo-scoped overrides
     (`disabled_skills`/`enabled_skills` rows) are returned by the
     endpoints only and do not filter the server catalog (Go parity).
   - Keep `disabled_skill_names` helper consistent with config options.
5. **Tests**
   - Unit/wire:
     - DB helper unit (temp DB): insert/delete/list ordering,
       idempotent inserts; precedence matrix for
       `set_skill_disabled`: (disabled=true, config_disabled either) →
       disabled row, no enabled row; (disabled=false,
       config_disabled=false) → neither; (disabled=false,
       config_disabled=true) → enabled row, no disabled row.
     - Wire (`// --- skills overrides ---`): GET disabled → `[]` ;
       POST disabled true → 200 empty and GET `["s"]`; POST false →
       GET `[]`; GET enabled empty `[]`.
     - Config-disabled: read global config file path via
       `CRUSH_GLOBAL_DATA` isolated env (or parse the isolated seed
       root path; add a `Server` helper exposing the seed root if
       needed — e2e `Server::spawn_with_envs` already isolates
       `CRUSH_GLOBAL_CONFIG`/`CRUSH_GLOBAL_DATA` to
       `<base>.cfghome`... check `apply_config_isolation` call site
       and expose the path on `Server`). Pre-write
       `{"options":{"disabled_skills":["zzz","aaa"]},"theme":"x"}` in
       the global config; POST config-disabled `{"name":"mmm","disabled":true}`
       → file has sorted `["aaa","mmm","zzz"]` and preserves `theme`;
       POST `{"name":"aaa","disabled":false}` → `["mmm","zzz"]`;
       after disabling, POST repo disabled false for the same
       config-disabled name → GET enabled contains it; POST repo
       disabled true → enabled empty.
     - Malformed JSON on both POSTs → 400 `failed to decode request`.
     - Skill tool: unit test that active skills skip
       config-disabled names; wire test if a skill tool call is
       feasible with the stub provider.
     - Update any existing tests that asserted old behavior (e.g.
       workspace skills echoed from create payload, skill tool reading
       client states).
6. Run the three commands; commit
   `feat(supervisor): add skill override endpoints and config toggle`.

---

## T8 — Session directory move endpoint

**Files:** `supervisor/src/db.rs`, `supervisor/src/workspace.rs`,
`supervisor/src/server.rs`, `supervisor/src/proto.rs`,
`supervisor/tests/e2e_wire.rs`.

**Steps**

1. **DB**: add `Db::set_session_directory(session_id, directory) ->
   Result<db::Session, String>`: `UPDATE sessions SET directory = ?,
   updated_at = <now> WHERE id = ?` then read the row back with the
   shared `SESSION_COLUMNS` projection (same timestamp helper the
   existing session update uses). Missing row → exact error string
   `sql: no rows in result set` (Go trap; parity test asserts 500 with
   that message). Empty directory is stored as the absolute workspace
   base dir (Go passes the resolved base, never NULL).
2. **Workspace/Registry state**:
   - Add per-workspace `pending_moves: Mutex<HashMap<String, String>>`
     in the registry's workspace record.
   - Add `Registry::queue_pending_move(workspace_id, session_id, dir)`
     (replace earlier entry — newest wins),
     `Registry::apply_pending_move(workspace_id, session_id)`:
     peek; if `is_session_busy` return (stays queued); else take and
     run the move (log warning on failure, never panic), reusing the
     same move routine as the handler.
   - Wire the trigger: `Registry::set_session_busy` (called from
     `SupervisorInner::sync_busy_flag*`, supervisor.rs ~471/480) is
     the busy probe. When a session transitions to **not busy**, call
     `apply_pending_move` for that workspace/session. This mirrors Go
     `applyPendingMove` after a turn finishes (if another turn started
     first the probe is busy again and the move stays queued).
   - Publishing needs the broker: store a `Broker` clone (or a
     publish callback) on `Registry` at construction in `AppState::new`
     (server.rs) so queued moves can publish events outside request
     handlers.
3. **Move routine** (shared by handler and queued apply), port of
   `internal/app/locations.go`:
   - `resolve_dir(workspace, requested) -> Result<PathBuf, String>`:
     empty → workspace base dir; else lexical absolute + clean; error →
     `resolving session directory "<requested>": <e>`.
   - Current session dir: DB row `directory` when non-empty else
     workspace base dir. DB read failure on unknown session → error
     `sql: no rows in result set` (see step 1; map the missing-row
     case explicitly even for the initial session read).
   - `same_dir(a, b)`: lexical absolute clean compare; equal → return
     current session unchanged (no DB write, no message, no event).
   - `move_session(workspace, session_id, abs_dir)`:
     1. read previous dir; `set_session_directory` (row update).
     2. If previous != new (same_dir): insert a hidden user message via
        the same message-creation path `create_message_handler` uses
        (including its message `created` event publish if it does
        that), role `user`, single text part, `hidden: true`, exact
        text:
        `<system_reminder>The session working directory changed to <dir>. File and shell tools now operate there; use paths relative to this directory.</system_reminder>`
        Message insert failure is logged and **not** returned (Go
        logs a warning and still succeeds).
     3. Publish session event: `payload_type::SESSION`,
        `event_type::UPDATED`, payload = fresh `proto::Session` for the
        row via `db_session_to_proto` (workspace-wide, envelope as
        existing broker events).
4. **Handler** `POST /v1/workspaces/{id}/sessions/{sid}/directory`:
   - Body `SessionDirectoryRequest { directory: String }` (tag
     `directory`); decode failure → 400 `failed to decode request`.
   - Workspace missing → 404.
   - Resolve dir; session busy (use
     `registry.is_session_busy`)? → queue pending move, respond with
     fresh session. Else move synchronously, errors → 500 with message;
     respond 200 with fresh session read: `db_session_to_proto` using
     `registry.session_flags(id, sid)` for `is_busy`/`attached_clients`
     (same helper the session GET uses). Note the response carries the
     post-move `directory`.
5. **Proto**: `SessionDirectoryRequest { directory }` (proto `Session`
   already has `directory`).
6. **Tests**
   - Wire (`// --- session directory ---`, port
     `internal/server/session_directory_test.go`):
     - create workspace + session; `POST {"directory":"<abs other
       dir>"}` → 200 body `directory` = that abs; `GET session` shows
       same; `GET messages` includes the hidden user message with
       exact reminder text (and hidden flag set); `GET session` still
       has message_count/fields unchanged apart from updated_at.
     - `POST {"directory":""}` → directory becomes absolute workspace
       base path; second hidden message referencing base path.
     - same directory again → 200 and message count does **not**
       grow.
     - unknown session id → 500 body message exactly
       `sql: no rows in result set`; unknown workspace → 404;
       malformed body `{` → 400 `failed to decode request`.
     - SSE attached client sees `session` `updated` event whose payload
       directory matches (and the hidden message `created` event if the
       create path publishes messages); response
       `attached_clients`/`is_busy` match the existing GET session
       semantics.
   - Unit (workspace.rs / registry): queue replaces with newest;
     `apply_pending_move` does nothing while busy, moves and clears
     when idle; second apply after take no-op. If a busy session can
     be produced deterministically through the stub provider, add a
     wire test that POSTs a move mid-turn, sees the old directory until
     turn end, then sees the move applied (else leave the unit test as
     the gate and note it).
7. Run the three commands; commit
   `feat(supervisor): support moving a session to another directory`.

---

## T9 — Providers endpoint and Hyper removal

**Files:** `supervisor/src/server.rs`, `supervisor/src/config_enrich.rs`,
`supervisor/src/embedded_hyper.json` (delete),
`supervisor/src/embedded_providers.json` (only if it contains Hyper),
`supervisor/src/login_flow.rs`, `supervisor/src/oauth_exchange.rs`,
`supervisor/tests/e2e_wire.rs` (and existing unit tests touched by
Hyper removal).

**Steps**

1. **Hyper removal (end-to-end)**:
   - Delete `supervisor/src/embedded_hyper.json` and remove the
     `embedded_hyper` function, `hyper_url` field/helper, hyper cache
     read/write and hyper catalog fetch branch from
     `config_enrich.rs`; keep the catwalk providers fetch/cache path.
   - Remove `"hyper"` entries from any embedded catalog if present.
   - Remove Hyper from `login_flow.rs` (`ParsedProvider::Hyper` and
     its parse arm/tests) and `oauth_exchange.rs` (`hyper_exchange`,
     `hyper_base_url`, its match arm/tests). Grep for `hyper` as a
     provider string (excluding the `hyper` HTTP crate paths) before
     and after; result should be only HTTP crate usage/imports.
   - Update any existing config/enrich/login tests that relied on
     Hyper.
2. **Providers endpoint** `GET /v1/workspaces/{id}/providers`:
   - Workspace missing → 404.
   - Read `ws.config.get_path("providers")`: object map keyed by id
     (enriched provider entries with `id`, `name`, `base_url`,
     `api_key`, `type`, `models`, `extra_headers`, ...). Missing/null →
     `[]`; if already an array return as-is; if object → array of its
     values sorted by `id` (string compare of the value's `id` field,
     falling back to map key).
   - 200 JSON array (Go returns `[]catwalk.Provider`).
   - Documented divergences (recorded in T11 docs): resolved config
     entries instead of the static catwalk catalog (field names
     `base_url`/`extra_headers` vs `api_endpoint`/`default_headers`),
     providers skipped by enrichment (missing credentials/endpoints)
     are absent, Hyper never listed, order sorted by id instead of Go
     catalog order.
3. **Tests**
   - Unit (`config_enrich.rs`): enrichment of a workspace config has
     no `hyper` provider key; catalog fetch path still works with the
     embedded providers.
   - Wire (`// --- providers ---`): `GET .../providers` → 200 JSON
     array; every item has string `id`; ids sorted ascending; no item
     with `id == "hyper"`; contains `anthropic` (default provider);
     unknown workspace → 404.
   - Existing tests updated for Hyper removal pass unchanged
     otherwise.
4. Run the three commands; commit
   `feat(supervisor): serve providers endpoint and drop Hyper`.

---

## T10 — Docs module and endpoints

**Files:** `supervisor/src/endpoints.rs` (new),
`supervisor/src/docs.rs` (new), `supervisor/src/lib.rs`,
`supervisor/src/server.rs`, `supervisor/tests/e2e_wire.rs`.

**Steps**

1. **Endpoint metadata** (`endpoints.rs`): port every entry of
   `internal/server/endpoints.go` (91 endpoints, excluding `login`
   routes which Go does not have) into a static table:
   ```rust
   pub struct ParamMeta { pub name: &'static str, pub location: &'static str, pub description: &'static str, pub required: bool, pub ty: &'static str }
   pub enum ResponseKind { None, Json, Sse }
   pub struct EndpointMeta {
       pub method: &'static str,      // uppercase GET/POST/...
       pub path: &'static str,        // full "/v1/..."
       pub summary: &'static str,
       pub description: &'static str, // "" when none
       pub tags: &'static [&'static str],
       pub params: &'static [ParamMeta],
       pub fails: &'static [u16],
       pub request: bool,
       pub response: ResponseKind,
   }
   pub const V1_ENDPOINTS: &[EndpointMeta];
   ```
   Port summary/description/tags/params/fails/request/response/sse
   verbatim from Go. Success status: port Go `Endpoint.Status()`
   (`internal/apigen/endpoint.go` — usually 200; use its exact rule).
   `status_text(code)` covers every code appearing in the table and
   fails (canonical Go `http.StatusText` phrases).
2. **Docs rendering** (`docs.rs`):
   - `render_docs_html() -> String`: self-contained HTML page
     (`<!DOCTYPE html>`, title `Crush API`), grouped by sorted tag
     names with `other` last (Go `newDocsModel` ordering), endpoints
     within a tag sorted by path; each endpoint shows method, path,
     summary, description (when non-empty), params (name, in, required,
     description), request present marker, response kind, success
     status, failure status codes, SSE marker. Escape HTML.
   - `render_openapi_json() -> String`: OpenAPI 3.2.1 document:
     `{"openapi":"3.2.1","info":{"title":"Crush API","version":"1.0"},"paths":{...}}`;
     paths relative to `/v1` (strip `/v1`); each method lowercase
     operation with `summary`, `description` omitted when empty,
     `tags` omitted when empty, `parameters` (each `{name,in,
     description (omit empty), required, schema:{type}}`), `requestBody`
     when `request` (`{required:true, content:{"application/json":{schema:{"type":"object"}}}}`),
     responses keyed by status string: success description =
     `status_text`, content `text/event-stream` `{"schema":{"type":"string"}}`
     for SSE, `application/json` `{"schema":{"type":"object"}}` for
     Json, no content for None; failure codes with description
     `status_text` and content `application/json` schema
     `{"type":"object","properties":{"error":{"type":"string"}},"required":["error"]}`
     (Go `apigen.errorSchema`). Serialize pretty (two-space indent),
     deterministic sorted keys (serde_json default map), no trailing
     newline.
   - Documented divergence: OpenAPI component schemas are generic
     objects rather than Go reflection-generated schemas.
3. **Handlers / routing**:
   - `GET /v1/docs/` → 200 `text/html; charset=utf-8` body from
     `render_docs_html()`.
   - `GET /v1/docs` → **301** with `Location: /v1/docs/` (exact path
     check, like Go `handleDocsIndex`).
   - `GET /v1/docs/openapi.json` → 200 `application/json` raw body
     (no extra trailing newline added).
   - Unknown routes and wrong methods still hit the 501 fallback.
4. **Tests**
   - Unit (`endpoints.rs`): `V1_ENDPOINTS.len() == 91`; unique
     method+path pairs; every path starts `/v1/`; every param location
     is path/query; `status_text` knows every success/fail code used.
   - Unit (`docs.rs`): HTML contains title, every tag, one spot
     endpoint block with method/path/summary/params; parses as text
     with escaped `<`/`>` in descriptions if any; OpenAPI JSON parses,
     `openapi == "3.2.1"`, `info` matches, `paths` count == number of
     distinct paths, spot-check `/workspaces/{id}/theme` has get+post,
     parameters include `id`, events endpoint response content has
     `text/event-stream`, theme POST has requestBody and 400/404/500
     responses, error schema uses `error`; output deterministic (render
     twice equal); no trailing newline.
   - Wire (`// --- docs ---`): `GET /v1/docs` → 301 Location
     `/v1/docs/`; `GET /v1/docs/` → 200 content-type
     `text/html; charset=utf-8`, body contains `Crush API` and a few
     known paths; `GET /v1/docs/openapi.json` → 200 content-type
     `application/json`, parses with 91-path inventory; unknown route
     still 501.
5. Run the three commands; commit
   `feat(supervisor): serve API docs and OpenAPI spec`.

---

## T11 — Parity gate, golden fixtures, status docs

**Files:** `supervisor/tests/fixtures/v1_endpoints.txt` (new),
`supervisor/tests/fixtures/p1_golden.json` (new),
`supervisor/tests/golden_proto.rs`, `supervisor/tests/e2e_wire.rs`,
`supervisor/src/endpoints.rs`, `docs/plans/rust-execution-supervisor.md`.

**Steps**

1. **Endpoint inventory fixture**: derive `METHOD PATH` lines (sorted)
   for the 91 endpoints from Go `internal/server/endpoints.go` (a
   throwaway script extracting `apigen.<Method>("<path>")` calls is
   fine; commit only the fixture). Unit test in `endpoints.rs`:
   `V1_ENDPOINTS` rendered as sorted `"<METHOD> <path>"` lines equals
   the fixture exactly (catches missing/extra metadata entries).
2. **No-501 sweep** (`e2e_wire.rs`): spawn server; for every
   `V1_ENDPOINTS` entry whose path starts `/v1/workspaces/`, substitute
   each `{...}` placeholder with a dummy value (`missing-ws` for `{id}`,
   `missing-session` for `{sid}`, `x` for any other), send the method
   with an empty `{}` body for body-bearing methods, and assert the
   response is **never 501** (404/400/500 are fine). Skip SSE endpoints
   (they would stream) and any control routes (already excluded since
   non-workspace). Restrict this sweep to the dummy-workspace path so
   nothing mutates real state.
3. **Golden proto fixtures**: generate `p1_golden.json` with a
   throwaway Go program using `encoding/json` on Go `proto` values:
   `HostTheme` full + minimal, `HostThemeState` set + cleared,
   `GitBranchResponse`, `Worktree` full + minimal,
   `WorktreeCreateRequest/Response`, `SkillInfo`,
   `ReadSkillResponse` (with non-empty `[]byte` content to pin
   base64), `ProjectNeedsInitResponse`, `ProjectInitPromptResponse`,
   `SessionDirectoryRequest`, `SkillSetDisabledRequest`. Store as
   `{"cases":[{"name":..., "json":...}]}`. Extend
   `golden_proto.rs` with a test that deserializes each case into the
   matching Rust type and re-serializes to the exact same JSON string
   (declare Rust struct fields in Go declaration order so key order
   matches).
4. **Docs**: update `docs/plans/rust-execution-supervisor.md` status:
   P1 endpoints implemented (list the 17 + docs), and add a short
   "P1 divergences" subsection: Hyper dropped (providers listing/
   catalog/login), providers listing shape sorted by id from enriched
   config rather than catwalk catalog, OpenAPI schema detail generic,
   initialize prompt custom templates only substitute
   `{{.Config.Options.InitializeAs}}`. Edit only the P1 status
   hunks — the file has uncommitted edits from another session, so
   stage selectively with `git add -p` (or create the patch and apply
   to index) and do not stage the other session's unrelated hunks.
   Leave `docs/plans/README.md` alone.
5. **Final gate** (all must pass):
   - `cargo test --manifest-path supervisor/Cargo.toml`
   - `cargo clippy --locked --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`
   - `cargo fmt --manifest-path supervisor/Cargo.toml -- --check`
   - `diff -r internal/db/migrations supervisor/src/migrations` clean
   - `git status` shows only intended P1 files staged/committed plus
     the untouched other-session files.
   Commit `test(supervisor): add P1 wire parity gate` then docs commit
   `docs(plans): record P1 server parity and divergences` (if not
   folded into T11's commit).
6. Optional temporary check during development only (do not commit
   Rust tests that depend on Go): with `CRUSH_SUPERVISOR`-style client
   harness unavailable in this device session, run
   `env -u LD_PRELOAD go test ./internal/server ./internal/backend ./internal/config`
   to confirm Go tests still pass alongside the ported expectations
   where applicable; keep Go tests as-is (deleted only in P4).

---

## Plan Self-Review

- **Spec coverage:** 17 endpoints mapped: theme GET/POST → T1/T2;
  providers GET → T9; sessions directory POST → T8; project
  needs-init/init/init-prompt → T5; git branch → T3; worktrees
  GET/POST/DELETE → T4; skills list/read/disabled/enabled/
  config-disabled → T6/T7; docs routes → T10; host_theme events +
  attach replay → T2; Hyper removal → T9; Go-confirmed error traps are
  called out in each task; migrations untouched.
- **Type consistency:** shared helper names used across tasks:
  `Registry`/`AppState` lookups + `error_response`/`json_response` in
  `server.rs`; `ws.config.get_path(...)`; `db_session_to_proto`;
  `events::payload_type` (`HOST_THEME`, `SESSION`, `CONFIG_CHANGED`)
  and updated/deleted event types; `ProjectNeedsInitResponse`,
  `ProjectInitPromptResponse`, `GitBranchResponse`, `Worktree*`,
  `SkillInfo`, `ReadSkillResponse`, `HostTheme*`,
  `SessionDirectoryRequest` defined once in `proto.rs`.
- **Verification:** every task has unit and/or wire tests with exact
  status/body assertions and a commit; T11 sweeps all 91 routes for
  no-501 and pins Go-marshaled JSON.
- **Proportion:** ~11 commits, each independently green; the heaviest
  are T4 (worktrees), T6 (skills discovery), T9 (Hyper removal) and
  T10 (docs metadata); T10 metadata is the largest mechanical port
  (818-line Go source) and can be split into two commits (metadata
  table, then rendering + routes) if review prefers.
