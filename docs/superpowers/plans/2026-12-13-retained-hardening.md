# Retained-Sweeper Hardening + Finish-Reason Arms Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Close the three Minor hardening items from the #120 final review (#124): sweeper tick cannot panic on `retained_at > now`, provider-emitted `finish_reason="canceled"|"error"` child outcomes map to retainable errors instead of success, and sweeper spawn is lazy-ensured (no permanent loss outside a runtime) with race-loser orphan supervisors' tokens cancelled so their sweepers exit.

**Architecture:** `saturating_duration_since` at the tick age computation. `ChildOutcome::from_run` gains explicit `"error"`/`"canceled"` arms (provider-emitted only — internal cancels still take the `rc.cancelled` early return first). Sweeper spawn becomes ensure-style mirroring `ensure_channel_router` (atomic spawned flag in `SubagentRuntime`, called at construction and at async entry points), and `supervisor_for` cancels the losing candidate's workspace token when the insert race is lost.

**Tech Stack:** Rust supervisor (`supervisor/src/subagent.rs`, `supervisor/src/supervisor.rs`, `supervisor/src/server.rs`), in-crate tests.

**Spec:** Issue #124. Go oracles: `map_finish_reason` contract (`supervisor.rs:8967`), Google finish mapping (`google_provider.rs:694-701` RECITATION/LANGUAGE/MALFORMED→`"error"`), Go `subAgentResponse` error text handling (builder pins).

## Global Constraints

- Tick age: `saturating_duration_since` (pattern at `supervisor.rs:3913`); future-dated `retained_at` ages as 0 (not expired), never panics. Tick panic containment (spawn+join) stays as backstop.
- `from_run` arm order preserved: `rc.cancelled` early return FIRST (internal cancels unchanged, retainable per #120), then `content_filter`, `max_tokens`, then NEW `error`/`canceled` arms: `is_error=true`, `retainable=true`, content pins from Go subAgentResponse/provider-stop handling (builder cites; include last-words text via existing `with_last_words` shape if Go does). Success arms (`end_turn`/`tool_use`/default-with-text) unchanged.
- Sweeper ensure: spawned flag atomic in runtime; `ensure_retained_sweeper` idempotent; construction-time spawn attempt stays, async entry points (`run_active` top or `execute_subagent`) re-ensure — builder picks the single cheapest async choke point all production runs pass through and cites it. No behavior change when already spawned.
- Race loser: `supervisor_for` tracks insert outcome; loser candidate gets `cancel_all()` (token cancel → sweeper exits → runtime/supervisor cycle frees). Winner path byte-identical. `cancel_all` on a never-served candidate must be safe (builder verifies MCP/lifecycle no-ops on fresh supervisor; add test seam asserting sweeper/token cancelled for loser-construction pattern at unit level if harness allows, else code-inspected + existing loop-exit test).
- No other behavior changes; fmt+clippy clean; semantic commits.

## Review Focus

1. **Arm precedence regressions** — internal `"canceled"` finishes (rc.cancelled=true) must still early-return; provider `"error"` with `rc.error` also set must not double-wrap or flip retainable.
2. **Ensure-spawn double-spawn** — two concurrent first-dispatches racing ensure must spawn exactly one sweeper (atomic flag + lock discipline mirrors channel router).
3. **Loser cancel side effects** — `cancel_all` on loser must not touch the winner's registry/MCP state (candidate has own token/runtime; verify no shared-state mutation beyond its own).

---

### Task 1: Sweeper tick saturation + finish-reason arms + spawn edges

**Files:**
- Modify: `supervisor/src/subagent.rs` (tick age, `from_run` arms, ensure-spawn), `supervisor/src/supervisor.rs` (ensure call site at async choke point), `supervisor/src/server.rs` (`supervisor_for` loser cancel)
- Test: in-crate tests (`subagent.rs`/`supervisor.rs`/`server.rs` existing harnesses)

**Interfaces:**
- Consumes: #120 retained machinery, `ensure_channel_router` pattern (`supervisor.rs:1616`).
- Produces: panic-free tick, `"error"`/`"canceled"` provider finishes → retainable error outcomes, sweeper guaranteed spawned in async production paths, loser candidates token-cancelled.

- [ ] **Step 1: Write failing tests.** (a) Tick with `retained_at` in the future (in-crate field set): no panic, entry not expired. (b) `from_run` rows: finish `"error"` + text → is_error, retainable, content pin; finish `"canceled"` + text + `cancelled=false` → same; `cancelled=true` internal path unchanged; settle of provider-`"error"` child → Retained (in-crate settle assert). (c) Ensure-spawn: construct supervisor/runtime outside a tokio runtime (sync test), then enter runtime + run async choke point → sweeper eventually expires a short-TTL retained entry without manual tick. (d) Loser token: if harness allows constructing the race (two `Supervisor::new` candidates + insert sim) assert loser token cancelled; else assert via `supervisor_for` unit seam builder creates.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml retained` + relevant filters — Expected: (a) panic, (b) success-arm misclassification, (c) no expiry, (d) loser token alive.
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Run tests.** Targeted + full suite + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 5: Commit** — `fix(supervisor): retained-sweeper hardening + finish-reason error arms`

### Task 2: Docs + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (retained bullet: finish-reason error arms now map retainable-error; sweeper spawn guaranteed in async paths — one clause each, only if bullet currently implies otherwise)

- [ ] **Step 1: Update bullet** if wording overclaims (check provider-error taxonomy sentence vs new arms); otherwise no-op with report note.
- [ ] **Step 2: Full gate.** `cargo test` + clippy + fmt.
- [ ] **Step 3: Commit** — `docs(plans): retained hardening landed` (skip commit if Step 1 is no-op; report that instead).

## Self-Review

- Spec coverage: #124 items 1–3 mapped to T1 Steps 1–3 tests (a)–(d); docs in T2.
- Review Focus mapping: arm precedence → T1 test (b) rows incl. internal-cancelled guard; double-spawn → ensure flag design + (c); loser side-effects → T1 Step 3 verification + (d).
- Proportion: single implementation task; decisions pinned (saturating age, arm order, ensure pattern, loser token cancel), builder chooses exact seams with citations.
