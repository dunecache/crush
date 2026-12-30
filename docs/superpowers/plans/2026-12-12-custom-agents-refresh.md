# Custom Subagent Discovery + Live Refresh Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Rust supervisor discovers user-defined custom subagents from `agents_paths` folders itself (Go `internal/agents.Discover` parity) and refreshes them at dispatch time — dropping/editing/deleting a `.md` file takes effect without app/workspace restart, with Go-load precedence and full frontmatter semantics (tools, model+effort, system-prompt body, mode, base).

**Architecture:** New `supervisor/src/agents.rs` mirrors Go's `Parse`/`Discover`/`mergeCustomAgents` pipeline (frontmatter split port, minimal YAML-subset parser since `serde_yaml` is not in the tree, recursive symlink-following walk, reserved/disabled/mode/model filtering, base-chain resolution). `execute_subagent` re-stats configured dirs per dispatch (fingerprint cache in supervisor state); effective agents = discovered (file wins same-id, Go load parity) merged over snapshot agents, minus previously-discovered-now-absent ids. `ResolvedVariant` gains model selection + system-prompt body so discovered (and any snapshot-carried) custom agents run with their frontmatter model/tools/body.

**Tech Stack:** Rust std fs walk (cycle-guarded), hand-rolled frontmatter/YAML-subset parser, existing snapshot/resolution plumbing.

**Spec:** Issue #121. Go oracles: `internal/agents/agents.go` (Parse/Discover/splitFrontmatter), `internal/config/config.go:822-850` Agent struct, `:1303-1450` reserved/parseAgentMode/mergeCustomAgents/resolve, `internal/config/agents_paths.go` defaults, `internal/config/load.go:784-791` SetDefaults order, `internal/cmd/root.go:631-665` snapshot builder, coordinator `customSubagent` prompt/model assembly (builder locates).

## Global Constraints

- No new dependencies (`serde_yaml` absent from `Cargo.lock` — verified). Hand-rolled parser supports the Go frontmatter schema subset: scalar strings (plain/single/double-quoted), `disabled` bool, `tools` inline-flow or block lists. Anything outside (anchors, block scalars, nested maps, tabs) → per-file parse error naming the file. Documented divergence from Go yaml.v3.
- Parse parity with Go `agents.Parse`: BOM strip, CRLF/CR normalize, first non-empty line `---`, closing `---` (trimmed), id = trimmed `name` else filename stem, id regex `^[a-zA-Z0-9][a-zA-Z0-9_-]*$`, description required, body required (trimmed), mode default `subagent`, unknown keys ignored (Go warns; Rust: ignore, no warn parity required).
- Discover parity: recursive walk, `.md` case-insensitive, symlinks followed with cycle guard (canonical-dir visited set — fastwalk Follow semantics minus cycles), directories in configured order, later dirs override earlier same-id, within-dir deterministic (Go sorts by source path before merge), per-file errors collected (never abort discovery).
- Merge parity (`mergeCustomAgents`): `disabled` skipped; reserved ids `{coder, task, plan, read, write}` skipped; mode via Go `parseAgentMode` (`""`/`subagent`→subagent, `primary`/`agent`→agent, `all`→all, unknown→subagent); `model` via `ParseModelRef` (invalid → file skipped, logged); base chain: `base` field else mode-default (`subagent`→task base, else coder), inherits base `allowed_tools`/`allowed_mcp`/`context_paths`, file `tools` overrides when present, cycles/unresolved base → agent skipped. AgentMode string values pinned from `config.go:74+` by builder.
- Paths: snapshot `options.agents_paths` when present/non-empty; else Go defaults mirrored exactly — `CRUSH_AGENTS_DIR` override or `<home.Config()>/crush/agents` (`internal/config/agents_paths.go:18-29`, builder pins `home.Config()` resolution), plus project `.crush/agents` walking cwd→git-root inclusive, root-first/later-wins order (`agents_paths.go:31+`, `load.go:784-791` append order + dedup semantics from `agents_paths_test.go` pins). Tilde expansion: builder pins Go behavior (Go does NOT expand `~` in agents_paths? verify — snapshot paths from Go load may already be absolute).
- Bounds (documented divergence, Go has none): cap total files scanned and per-file bytes (builder chooses sane values, tests pin); oversize/unreadable → per-file error, skip. Only configured/default dirs scanned; no traversal outside.
- Refresh: stat fingerprint (sorted `(path, mtime, len)` per dir) compared at EVERY `subagent` dispatch in `execute_subagent` before variant resolution; rediscover only on change. In-flight children unaffected by construction (resolution is per-dispatch).
- Precedence over snapshot agents: discovered (post-filter) wins same-id (Go load parity: `mergeCustomAgents` overwrites inline). Previously-Rust-discovered id now absent/disabled/reserved-filtered → removed from effective view even if snapshot carries a stale copy. Snapshot-only ids (never discovered) stand unchanged. (Snapshot wire reality: `mode`/`source_path`/`system_prompt`/`model_selection` are `json:"-"` on `config.Agent` — builder inventories what real snapshot entries contain vs Rust test fixtures before finalizing merge keys; T1 report must state the inventory.)
- Model honoring (new parity): custom variant's model selection (snapshot-carried if present, else discovered) becomes child default when `params.model` absent — parsed via existing `parse_model_ref` incl `#effort`, resolved through existing override path; explicit `params.model` always wins. Invalid variant model → tool error at dispatch (Go skips file at load; Rust discovered invalid-model files are filtered at discovery, snapshot-carried invalid models error at dispatch — builder pins from Go `customSubagent`).
- System prompt: discovered body wired as Go coordinator assembles it (base template + custom body semantics pinned from Go `customSubagent`/prompt assembly); snapshot-carried bodies honored identically if present.
- Malformed files: discovery errors keyed by derivable id (frontmatter `name` if parseable else filename stem); dispatch requesting that id → tool error naming file + parse error. Non-matching dispatches unaffected; discovery errors logged once per fingerprint change. No panic, no wedge.
- fmt+clippy clean; semantic commits; no Go-side changes in this plan (snapshot wire unchanged).

## Review Focus

1. **Snapshot-shape fiction** — Rust fixtures fabricate `mode:"custom"` snapshot entries the real Go wire never sends. Resolution changes must be pinned against the REAL snapshot shape (T1 inventory), or refresh works in tests and not in production.
2. **Deletion resurrection** — snapshot stale copy reappearing after file deletion defeats the acceptance criterion. Previously-discovered tracking must be exercised by the delete test.
3. **Refresh stat cost/pathology** — per-dispatch walk of user dirs: symlinked cycles, huge trees, unreadable dirs must degrade to cached/empty discovery with errors, never hang or panic dispatch.
4. **In-flight mutation** — a refresh landing mid-child-run must not alter the running child's tools/model/prompt (per-dispatch resolution only).

---

### Task 1: Discovery core (`agents.rs`) + snapshot inventory

**Files:**
- Create: `supervisor/src/agents.rs` (frontmatter split, YAML-subset parser, `Parse`, `Discover`, merge filters + base resolution, defaults paths, bounds)
- Modify: `supervisor/src/lib.rs` or `main.rs` module wiring (follow existing module pattern)
- Test: unit tests in `agents.rs` (tempdir fixtures via `t.TempDir`-equivalent `std::env::temp_dir` unique subdirs — follow existing Rust test tempdir patterns in repo)

**Interfaces:**
- Consumes: configured dir list (`Vec<PathBuf>`), Go parity rules above.
- Produces: `DiscoveredAgent { id, name, description, body, base, model_raw, mode, tools: Option<Vec<String>>, disabled, source_path }`, `DiscoveryOutcome { agents: Vec<DiscoveredAgent> (base-resolved effective tools/mcp/context inherited), errors: Vec<(key_id_or_stem, path, message)> }`, `fingerprint(dirs) -> Fingerprint`, `default_agents_dirs(workspace_path, snapshot_options) -> Vec<PathBuf>`, `discover(dirs) -> DiscoveryOutcome` (filtering + base resolution included, mirroring `mergeCustomAgents`).

- [ ] **Step 1: Inventory first (report section, no code).** Pin with `file:line`: Go snapshot builder + wire shape of `agents` entries (`internal/cmd/root.go:631-665`, `internal/proto/proto.go:51-55`, `config.Agent` json tags); Rust current custom branch behavior with that REAL shape (read `resolve_variant_with_mcp` custom path fully — mode gating, tools fallback, prompt assembly, model handling); Go coordinator `customSubagent` prompt/model/tool assembly; `home.Config()` resolution; `worktreeRoot` semantics; `parseAgentMode` target string values; `agentwatch.go` whether Go client pushes updated agents snapshots via config-set today (affects docs wording only).
- [ ] **Step 2: Write failing tests.** Parser: valid file (all fields), filename-stem id, BOM/CRLF, closing-fence variants, missing description/body errors, bad id, unknown key ignored, tools inline+block, quoted scalars, out-of-subset construct → error. Discover: recursive + symlink follow + cycle no-hang, later-dir-wins, within-dir determinism, `.MD` uppercase, non-md ignored, per-file error collection continues, disabled/reserved filtered, invalid model filtered, base inheritance (tools override + inherit, cycle skip, unresolved base skip), caps (oversize file skipped w/ error). Defaults: env override, project walk order root-first.
- [ ] **Step 3: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml agents` — Expected: FAIL (module missing).
- [ ] **Step 4: Implement** `agents.rs` per Global Constraints. Base resolution needs snapshot builtins' `allowed_tools`/`allowed_mcp` — accept a base-provider closure or snapshot `Value` param (builder chooses minimal; effective inherited fields resolved at discovery time from passed snapshot agents map).
- [ ] **Step 5: Run tests** targeted + full lib suite + clippy. **Commit** — `feat(supervisor): custom agent discovery core (frontmatter, walk, defaults)`

### Task 2: Dispatch wiring — stat-refresh, precedence merge, model/prompt honoring, e2e

**Files:**
- Modify: `supervisor/src/supervisor.rs` (discovery cache state + fingerprint slot), `supervisor/src/subagent.rs` (dispatch-time refresh, effective agents merge, `ResolvedVariant` model/prompt fields, custom gating per inventory, malformed-id error), `supervisor/src/config_sync.rs` (agents_paths getter if needed following existing `options.*` getters)
- Test: in-crate `subagent.rs`/`supervisor.rs` integration tests (tempdir agent folders + existing recording-provider harnesses)

**Interfaces:**
- Consumes: T1 `discover`/`fingerprint`/`default_agents_dirs`, snapshot `agents` map + `options.agents_paths`, `resolve_variant_with_mcp(snapshot, ...)`.
- Produces: effective-agents resolution where discovered wins same-id, previously-discovered-absent ids removed, malformed-matching-id tool errors; child runs honor variant model (params.model absent) and body prompt.

- [ ] **Step 1: Write failing e2e tests.** (a) Drop valid file into temp agents dir → invocable with its tools (capability observable: tool denied/included per tools list) + its model (recording provider model) + body in child system prompt (recording harness captures system prompt). (b) Edit file (change model) → next dispatch uses new model without restart. (c) Delete file → `unknown subagent` error (no snapshot resurrection: seed snapshot with stale same-id entry carrying source-ish fields per T1 inventory shape to prove removal rule). (d) Malformed file dispatch by id/stem → tool error naming file; other agents + default `read` dispatch unaffected. (e) Snapshot inline agent same-id as file → file wins (Go load parity); snapshot-only agent still works. (f) In-flight: dispatch child (gated/slow recording provider), edit file mid-run → running child completes with original tools/model (captured), next dispatch sees edit.
- [ ] **Step 2: Run to verify failure.** Expected: (a)-(f) fail today (no discovery wiring).
- [ ] **Step 3: Implement.** Cache: `Mutex<Option<(Fingerprint, DiscoveryOutcome)>>` in supervisor state + remember previously-discovered id set; refresh check at top of `execute_subagent` (before variant resolution) using snapshot `options.agents_paths` or defaults for workspace path; build effective snapshot (clone snapshot `Value`, replace `agents` with merged effective map in the shape resolution consumes per T1 inventory — discovered entries serialized with the extra fields resolution now reads: mode/model-selection/system-prompt/source-path as internal keys) and pass to existing resolution; extend `ResolvedVariant` with model selection + body and wire into child `RunOptions`/system-prompt construction per inventory; malformed-id lookup before unknown-subagent error.
- [ ] **Step 4: Run tests.** Targeted subagent/agents suites PASS; full suite + clippy + fmt.
- [ ] **Step 5: Commit** — `feat(supervisor): live-refresh custom subagents from agents_paths`

### Task 3: Spec limitations + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (creation-snapshot limitation bullet → discovered+refresh landed, residuals: YAML subset, catwalk-style n/a, bounds caps, snapshot wire unchanged)

- [ ] **Step 1: Update bullet** truthfully per shipped behavior (incl. precedence rule + previously-discovered removal + malformed-error surface).
- [ ] **Step 2: Full gate.** `cargo test` full + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 3: Commit** — `docs(plans): custom agent discovery + refresh landed`

## Self-Review

- Spec coverage: discovery (T1), refresh/precedence/model/body/errors/in-flight (T2 e2e a–f), docs (T3) — all issue acceptance items mapped.
- Review Focus mapping: snapshot-shape fiction → T1 Step 1 inventory gate before code; deletion resurrection → T2 test (c); stat pathology → T1 caps/cycle tests + T2 refresh error handling; in-flight → T2 test (f).
- Proportion: plan is long because parity surface is wide (Go merge pipeline), but tasks stay interface/data-driven; no transcripts of Go code.
