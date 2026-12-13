# Budget Trigger Assign-Semantics Counters Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Budget-compaction predicate inputs match Go's assign semantics: last-step prompt/completion counters (assigned per finished step, nonzero-only) instead of cumulative DB session totals, so long sessions no longer re-cross the threshold from accumulated history.

**Architecture:** `run_active_inner` tracks run-local `last_prompt_tokens`/`last_completion_tokens`, assigned at the existing usage-recording site with Go's nonzero-only rule (`contextTokens = Input + CacheRead + CacheCreation`; prompt assigned iff context ≠ 0, completion assigned iff output ≠ 0). `maybe_budget_compact` takes the locals instead of reading DB totals. After a successful compaction (budget or overflow), locals reset from the persisted rollup values so post-compact state mirrors Go's `updateSessionUsage` overwrite. DB cumulative totals (display/cost) untouched.

**Tech Stack:** Rust supervisor step loop (`supervisor/src/supervisor.rs`), in-crate tests.

**Spec:** Issue #123. Go oracles: `internal/agent/agent.go:2375-2389` (`contextTokens`, `updateSessionTokenCounters` nonzero-assign), `:1324` call order in OnStepFinish before StopWhen, `updateSessionUsage` summary-rollup overwrite + `summaryCompletionTokens` approx fallback (`agent.go:1846` area, builder pins exact lines).

## Global Constraints

- Assign rule verbatim: completion assigned iff step output ≠ 0; prompt assigned iff `input + cache_read + cache_creation` ≠ 0. Zero-usage steps leave prior counters intact (Go parity). Rust `Usage` cache fields inventoried by builder (exact field names/semantics; OpenAI-style providers already net cached tokens out of input per Go comment — builder verifies Rust provider usage mapping doesn't double-count).
- Predicate fn `budget_trigger(cw, prompt, completion, disabled)` unchanged (pure; inputs now last-step counters).
- `maybe_budget_compact` no longer reads session DB totals for the predicate (cw/disabled snapshot reads unchanged). Post-compact locals reset: read DB rollup (prompt=0, completion=summary output) once at the two compact-success sites (budget tool/final, overflow retry) and assign to locals before continuing.
- DB cumulative `prompt_tokens`/`completion_tokens` accumulation (`add_session_usage`) untouched — display/cost consumers unchanged.
- Overflow backstop, once-per-turn bound, PreCompact/cancel arms unchanged.
- Existing #117/#120 budget tests reworked from DB-seeded totals to usage-driven triggers (seed rationale per test in report); predicate unit table unchanged.

## Review Focus

1. **Zero-usage step staleness** — a zero-usage step after a huge step keeps huge counters (Go parity) and may fire next evaluation; pin with test (Go does the same).
2. **Cache-token double count** — if Rust provider usage already folds cache reads into `input_tokens`, adding cache fields again inflates prompt counters vs Go. Builder inventories each provider's Usage construction.
3. **Post-compact locals drift** — if rollup re-read is missed at any compact site (budget final site ends turn — moot; overflow+budget tool sites matter), next evaluation uses pre-compact counters and may immediately re-fire (bounded once-per-turn for budget; overflow flag separate — verify no double-compact loop).

---

### Task 1: Last-step assign counters for budget predicate

**Files:**
- Modify: `supervisor/src/supervisor.rs` (usage recording site ~`:6526`, loop locals, `maybe_budget_compact` signature/call sites, compact-success sites locals reset)
- Test: in-crate `supervisor.rs` budget tests (reworked seeds + new acceptance test)

**Interfaces:**
- Consumes: per-step `Usage` at recording point, `budget_trigger` pure fn, rollup persisted totals via `db.get_session` (post-compact only).
- Produces: predicate inputs = last-step counters per Go assign semantics; DB totals unchanged for display.

- [ ] **Step 1: Write failing tests.** (a) Acceptance: cw=100k, many steps each reporting prompt≈10k/output≈1k (cumulative DB prompt crosses 80k) → NO budget compaction (last-step remaining 89k > 20k threshold); fails today (cumulative triggers). (b) Trigger still fires pre-overflow: step reporting prompt≈85k (cw 100k) → compaction fires that boundary (rework of #117 seed-based test to usage-driven). (c) Zero-usage step keeps counters: huge step, then zero-usage step (usage all-zero stub) → predicate still due at next evaluation (bounded once/turn), pinning nonzero-only assign. (d) Cache tokens: step usage with cache_read/cache_creation fields (per Rust Usage shape inventoried) counts into prompt counter exactly once (test at assignment level or via trigger boundary arithmetic).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml --lib budget` — Expected: (a) fails today (spurious compaction), (b) passes only after rework to usage-driven form fails today under old seeds? Builder reports per-test red/green honestly (some reworked tests may pass pre-change for wrong reason — at minimum (a) must fail pre-change).
- [ ] **Step 3: Implement** per Global Constraints. Inventory Rust `Usage` fields per provider (input/cache_read/cache_creation/output mapping vs Go `contextTokens`) in report; if a provider already nets cache into input, prompt counter = input only for that provider (per-provider context computation behind one helper mirroring Go per-provider semantics as inventoried).
- [ ] **Step 4: Run tests.** Budget/retained/subagent suites + full lib suite + clippy.
- [ ] **Step 5: Commit** — `fix(supervisor): budget predicate uses last-step assign counters`

### Task 2: Spec bullet + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (budget bullet cumulative-inputs caveat → assign semantics landed, #123 closed)

- [ ] **Step 1: Update bullet.** Predicate inputs are last-step assigned counters (Go `updateSessionTokenCounters` parity incl nonzero-only assign + cache tokens); DB totals remain cumulative for display/cost.
- [ ] **Step 2: Full gate.** `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 3: Commit** — `docs(plans): budget trigger assign semantics landed`

## Self-Review

- Spec coverage: #123 acceptance (last-step inputs, no stale-cumulative re-trigger, display totals unchanged) mapped to T1 tests (a)–(d); docs T2.
- Review Focus mapping: zero-usage → (c); cache double-count → Step 3 inventory + (d); post-compact drift → locals reset at both sites + existing bound tests.
- Proportion: single implementation task; no schema change (run-local counters) — decision pinned here vs DB-column alternative (shared-schema migration avoided).
