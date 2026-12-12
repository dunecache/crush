# Provider-Options Effort + Resume Override Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Fix the two standing-cost residuals from #118: mirror Go's `provider_options` reasoning-effort layer in Rust resolution, and reuse stored model/`#effort` overrides when a subagent is resumed without `params.model` (same-process only).

**Architecture:** Resolution gains one layer between the strict `#effort` override and the lenient snapshot field: snapshot `provider_options` effort (model layer > provider layer), keyed per serving kind exactly as Go's coordinator merge (`coordinator_options.go`), with Go's presence-blocks-fill + parse-drop semantics for invalid values. Resume reuse reads the already-stored `DispatchedEntry.run_opts` at the single opts-construction site in `execute_subagent` when no new model is supplied.

**Tech Stack:** Rust supervisor (`supervisor/src/provider.rs`, `supervisor/src/subagent.rs`), serde_json snapshot accessors, existing `provider_http` capture harness.

**Spec:** `docs/superpowers/specs/2026-12-12-provider-options-effort-resume-design.md`

## Global Constraints

- Precedence, highest first: explicit `#effort` override (strict) > merged `provider_options` effort (model-config layer > provider-config layer) > snapshot `ReasoningEffort` field (lenient union-or-none) > none. Go merges catwalk < provider < model (`internal/agent/coordinator_options.go:92-98`); the catwalk-defaults layer is not in the Rust snapshot and remains a documented residual.
- Per-kind provider-options keys mirror Go's coordinator switch: openai/azure/openaicompat read `reasoning_effort` (`coordinator_options.go:120,144,231`); anthropic/bedrock read `effort` (`:166,188`); openrouter/vercel read nested `reasoning.effort` (`:200-205,:213-218`) — Rust routes those through the shared chat client, so reading the nested object (when present) is in scope if the builder's Go read confirms it cheaply applies; google builder pins `applyGoogleOptions` (`coordinator_options.go:225-226`) first and supports only enum-valued keys (`thinking_level` shape) — numeric `thinking_budget` provider options remain an unsupported residual (Rust google client has never read them).
- Invalid `provider_options` effort mirrors Go exactly: presence blocks the field fill (`coordinator_options.go:120-123,166-188` — fill only when key absent), and liteprovider option parsing then fails silently dropping the options (`if err == nil` guards, `:129-137,194-197`). Rust equivalent: present-but-invalid provider-options effort → effort `None`, no fallback to the snapshot field, no resolution error. Never panic.
- Override layer unchanged: strict union validation with existing Go-shaped error, validation-last ordering preserved (`provider.rs` effort block).
- Absent everywhere → `None`; requests byte-identical to today.
- Resume reuse: only `provider_override` + `effort_override` (and display label) from stored `RunOptions`, only when `params.model` is empty; variant/permissions/tool-allow re-derived exactly as today. In-memory only; restart loss is the documented residual deferred to #120. No DB/schema changes.
- fmt + clippy `-D warnings` clean; semantic commits; no new dependencies.

## Review Focus

1. **Invalid provider-options effort silently disables effort** (Go parse-drop parity) — a reasonable person expects a loud error; Go drops all options silently. Pinned by test so the parity is deliberate, not accidental.
2. **Wrong-kind key bleed** — `provider_options.effort` on an OpenAI-kind model must be ignored (Go reads `reasoning_effort` there), and vice versa for Anthropic-kind. Per-kind key tests pin this.
3. **Stale override on resume** — stored `provider_override` Arc was built from the snapshot at dispatch time; a mid-process `config/set` does not refresh it. Reasonable expectation: resume continues the *same* subagent as dispatched (that's the point of resume); builder confirms Go resume intent and documents the edge in the report.
4. **Resume with a different `agent` variant but no model** — reused provider from the previous dispatch pairs with the new variant's allow-list. Builder documents behavior; allow-list re-derivation must remain today's.
5. **Stored opts staleness across generations** — `set_run_opts` overwrites the single slot every dispatch; reuse must read the latest stored opts, never a stale generation.

---

### Task 1: Provider-options effort layer in resolution

**Files:**
- Modify: `supervisor/src/provider.rs` (effort resolution block, currently `provider.rs:1168-1199`; snapshot accessors near `selected_provider_options_api` `provider.rs:~860`)
- Test: unit tests in `provider.rs` (`effort_*` names, filter `effort`)

**Interfaces:**
- Consumes: `resolve_provider_config`/`resolve_provider_with_effort` existing signature (`effort_override: Option<&str>`), `ResolvedProviderConfig.effort`, `REASONING_EFFORT_VALUES`, `invalid_effort_error`, snapshot `selected.provider_options` map (proto `SelectedModel.provider_options`, `proto.rs:1079`) and provider-level provider-options via the same snapshot accessors resolution already uses for provider config.
- Produces: precedence override(strict) > model-layer provider_options > provider-layer provider_options > snapshot field(lenient) > none, with per-kind keys and Go parse-drop semantics from Global Constraints.

- [ ] **Step 1: Pin Google + provider-layer keys from Go, then write failing tests.** Read `applyGoogleOptions` in `coordinator_options.go` (grep it) and the provider-level `providerCfgOpts` source feeding the merge (`coordinator_options.go:92-98` region). Write `effort_*` unit tests: override wins over all layers; model-layer beats provider-layer beats snapshot field; absent all → `None`; invalid model-layer value → `None` AND snapshot field blocked (no fallback); invalid provider-layer (model absent) → `None` blocked; anthropic-kind reads `effort` key (a `reasoning_effort` key there is ignored → field applies); chat-kind reads `reasoning_effort` (an `effort` key ignored → field applies); google-kind per pinned `applyGoogleOptions` enum keys.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml effort` — Expected: FAIL (provider-options layers unread today).
- [ ] **Step 3: Implement** the layer in the existing effort block: determine serving kind from already-resolved values in the function (follow existing kind branches); read model-layer then provider-layer keys per kind; valid union → `Some`; present-invalid → `None` with field blocked; absent → existing lenient field path. Update the layer comment block to document the full precedence + Go citations.
- [ ] **Step 4: Run tests.** `cargo test --manifest-path supervisor/Cargo.toml effort` PASS; then full lib suite + `cargo clippy --all-targets -- -D warnings`.
- [ ] **Step 5: Commit** — `feat(supervisor): provider_options effort layer in resolution`

### Task 2: Reuse stored overrides on subagent resume

**Files:**
- Modify: `supervisor/src/subagent.rs` (`execute_subagent`: model-override block `subagent.rs:1335-1364`, entry resolution `:1369-1426`, opts construction `:1428-1442`; `DispatchedEntry::run_opts` getter `:768`)
- Test: `supervisor/tests/provider_http.rs` (extend the T3 real-resolution capture harness pattern, `effort` in test names)

**Interfaces:**
- Consumes: stored `RunOptions` via `entry.run_opts()` (`provider_override: Option<Arc<dyn Provider>>`, `effort_override: Option<String>`), single opts-construction site feeding both sync inline runs and `run_dispatched`.
- Produces: when `params.model` is empty and the resumed entry has stored opts, the new generation's opts reuse stored provider/effort overrides (and the entry's stored model display); explicit `params.model` always wins; no stored opts → today's defaults.

- [ ] **Step 1: Write failing e2e tests** in the T3 harness style (real resolution, mock HTTP capture, parent snapshot without `reasoning_effort`): (a) dispatch child `model#high`, parent then calls subagent again with same `sessionID` and empty model → second child request still carries `reasoning_effort: "high"` and the override model; (b) resume with `model#low` → child request carries `low` (explicit wins); (c) first dispatch with no model, resume with no model → no effort fields anywhere (no spurious reuse).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml --test provider_http effort` — Expected: (a) FAILS today (resume falls back to default model, no effort); (b)/(c) pass as regression guards.
- [ ] **Step 3: Implement** at opts construction: after entry resolution, if `params.model.is_empty()`, read `entry.run_opts()`; when present, fill `provider_override`/`effort_override` from stored opts (only fields that are `Some` — a stored `None` stays `None`) and use the entry's stored model display for this run; variants/permissions/`tool_allow` untouched. `set_run_opts` overwrite afterward keeps the slot current for the next resume.
- [ ] **Step 4: Run tests.** Targeted `provider_http effort` PASS; subagent test suites (`cargo test --manifest-path supervisor/Cargo.toml subagent`) PASS; full suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): reuse stored model/effort overrides on subagent resume`

### Task 3: Spec limitations + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (effort limitation bullet, ~`:172-180`)

- [ ] **Step 1: Update the bullet** to truthful final state: `#effort` + snapshot field + `provider_options` layers applied per Go liteprovider/coordinator mappings (catwalk-defaults layer residual noted); invalid provider-options effort drops to no-effort per Go parse-drop parity; same-process resume retains override, restart resume still requires re-supplied `params.model` (deferred to #120).
- [ ] **Step 2: Full gate.** `cargo test` (full workspace) + `cargo clippy --all-targets -- -D warnings` + fmt check. Note any load flake with isolated rerun evidence; do not edit unrelated flaky tests.
- [ ] **Step 3: Commit** — `docs(plans): provider-options effort + resume retention landed`

## Self-Review

- Spec coverage: provider-options layer (T1), resume reuse (T2), limitations docs (T3) — all design acceptance items mapped. Catwalk residual + restart residual + numeric google `thinking_budget` residual explicitly documented, not silently dropped.
- Review Focus mapping: #1/#2 → T1 invalid/per-kind tests; #3/#4/#5 → T2 builder pin + report, reuse-scope limits in code.
- Type consistency: `effort_override: Option<&str>` in, `ResolvedProviderConfig.effort: Option<String>` out — unchanged from #118 T1; `run_opts()` getter and `RunOptions` fields named as in tree.
- Proportion: plan ~2x design length, no code bodies beyond signatures/tests anchors — decisions pinned, implementation left to builder.
