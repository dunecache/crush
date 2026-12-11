# Budget-Based Auto-Compaction Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port Go's token-budget `StopWhen` auto-summarize trigger to the Rust supervisor so sessions compact proactively mid-turn (parity with `internal/agent/agent.go:1332-1352`), keeping the overflow-driven path as backstop.

**Architecture:** After each step in the supervisor step loop, evaluate Go's exact predicate against session token totals + selected model's context window (from snapshot model catalog data — builder finds where context_window lives in the synced config/models snapshot; if absent, cw=0 → never triggers, Go parity). On trigger: run the existing `summarize(Auto)` machinery once and continue the turn from the summary-onward transcript.

**Spec:** Issue #117. Go oracle: `internal/agent/agent.go:52-55` constants, `:1332-1352` StopWhen condition, `disable_auto_summarize` config (`internal/config/config.go:506`), summarize implementation (already ported P5).

## Global Constraints

- Constants verbatim: `largeContextWindowThreshold = 200_000`, `largeContextWindowBuffer = 20_000`, `smallContextWindowRatio = 0.2`.
- Predicate verbatim: `cw == 0` → never; `tokens = completion + prompt` (session totals as persisted by usage recording); `remaining = cw - tokens`; threshold = cw > 200_000 ? 20_000 : `cw * 0.2`; trigger iff `remaining <= threshold && !disable_auto_summarize`.
- `disable_auto_summarize` from snapshot options (`options.disable_auto_summarize`, default false).
- Trigger evaluation point mirrors Go: at step completion (StopWhen checked between steps), *before* the next provider call. One compaction per trigger crossing (no loop: after summarize, session totals reset per existing summary rollup semantics in `summarize()` — builder verifies against P5 implementation and Go's `updateSessionUsage` on summary).
- PreCompact hook denial blocks budget-compaction too (same gate as manual/auto-overflow paths); blocked → turn errors like Go (log + error finish), never silent continue-then-overflow.
- Overflow-driven backstop from P5 stays: provider overflow → summarize once → retry step; budget trigger does not remove it.
- fmt+clippy clean; semantic commits.

## Review Focus

1. **Compaction loop** — trigger fires, summarize doesn't reduce tokens below threshold (summary itself large / totals not reset) → infinite summarize loop. Must bound: one budget-compaction per turn (Go: StopWhen stops the *turn* then compaction continues it — read Go continuation `agent.go:1458+` and mirror the bound).
2. **Unknown context window** — cw=0 must never trigger (custom/local models).
3. **Trigger mid-tool-loop transcript validity** — summary replaces history between steps; pending tool calls from the just-finished step must be settled before summarizing (P4 settle machinery) so the summary input is protocol-valid.

### Task 1: Budget predicate + step-boundary trigger

**Files:**
- Modify: `supervisor/src/supervisor.rs` (step loop epilogue: evaluate trigger after usage recording, before next step), `supervisor/src/config_sync.rs` if `disable_auto_summarize` getter missing (add alongside retry getters)
- Test: unit tests for predicate (pure fn) in `supervisor.rs`; integration test with stub provider + seed session totals

**Interfaces:**
- Consumes: P5 `summarize(session, Auto)` + `messages_from_summary`; session totals from `session.prompt_tokens/completion_tokens` (persisted); selected model context window (builder locates snapshot source: models catalog entry for selected model — if the synced snapshot lacks it, cw=0 path with a documented note + test).
- Produces: `fn budget_trigger(cw: i64, prompt_tokens: i64, completion_tokens: i64, disabled: bool) -> bool` pure (exact Go arithmetic incl. float ratio cast truncation); step-loop integration: after a step's usage is recorded and before building the next request, if trigger and not yet budget-compacted this turn → `summarize(Auto)`; on success rebuild transcript from summary and continue loop; on PreCompact-blocked → error finish (Go parity text); on summarize error → error finish.

- [ ] **Step 1: Write failing tests** — predicate table: cw=0 never; cw=300k remaining 20_001 no / 20_000 yes; cw=100k threshold 20_000 (0.2×) boundary; disabled flag blocks; totals sum. Integration: seed session near threshold (set prompt/completion tokens via DB fixture), stub provider two-step script → after step 1, summary message exists (small-model stub call consumed), step 2 request transcript starts at summary.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml budget`. Expected: FAIL (predicate missing).
- [ ] **Step 3: Implement** predicate + loop hook (settle pending tool calls first via existing settle path before summarizing).
- [ ] **Step 4: Run tests** — targeted + full suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): budget-triggered auto-compaction at step boundaries`

### Task 2: Loop bound + backstop interaction + docs/gate

**Files:**
- Modify: `supervisor/src/supervisor.rs` (once-per-turn budget-compact flag interplay with overflow backstop), `docs/plans/rust-execution-supervisor.md`
- Test: supervisor integration tests

**Interfaces:**
- Consumes: Task 1 trigger; P5 overflow path.

- [ ] **Step 1: Write failing tests** — budget-compact fires once even if totals remain above threshold after summary (summary stub returns huge text): second trigger suppressed this turn, next turn may trigger again. Overflow after budget-compact: backstop still fires once. PreCompact deny on budget path: error terminal, no summary row, exactly one terminal.
- [ ] **Step 2: Run to verify failure**. Expected: FAIL for loop-bound case (pre-fix code would re-trigger unless builder's Task 1 already bounded — test pins requirement either way).
- [ ] **Step 3: Implement** bound + interactions; update spec limitations (budget compaction landed; overflow remains backstop).
- [ ] **Step 4: Run tests** — full cargo suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): bound budget compaction to once per turn` + docs commit; close #117 after push (controller).

## Self-Review

- Spec coverage: predicate (T1), bound/backstop (T2).
- Review Focus mapped: loop bound (T2), cw=0 (T1 table), settle-before-summarize (T1 integration asserts tool-call-free summary input via settled transcript).
