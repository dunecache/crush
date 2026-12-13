# Retained Subagent Context Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Subagents that stop mid-generation (provider error, truncation, cancel without explicit stop) enter a retained state instead of terminal-settling: no final report is recorded yet, the parent can force-continue the same child session by `sessionID`, successful completion settles/reports exactly once as today, and retained entries expire after a bounded TTL (settling as failed) so no resources are held indefinitely.

**Architecture:** `DispatchedEntry::settle` (single settle site, called from `run_dispatched`) gains a retained transition: retainable error outcomes (`ChildOutcome.retainable`, computed in `from_run` where `finish_reason` is known) with empty `stop_reason` land in new `DispatchState::Retained` instead of `Failed` — outcome stored, inline waiter still wakes (sync caller gets a resumable tool result naming the `sessionID`), detached report delivery is suppressed, prune protects retained entries. Resume is today's claim path (Retained is claimable; stored-opts reuse from #121/A+A applies). A runtime sweeper expires retained entries past TTL (and enforces a retained-count cap): expiry transitions to `Failed` and, if a report was owed (detached at settle time), delivers it exactly once through the existing delivery path.

**Tech Stack:** Rust supervisor (`supervisor/src/subagent.rs`, `supervisor/src/supervisor.rs` runtime wiring), existing claim/settle/report machinery, in-crate recording-provider tests.

**Spec:** Issue #120.

## Global Constraints

- Retainable taxonomy (pinned in `ChildOutcome::from_run`, builder verifies against `ChildRunOutcome` fields): provider/stream errors (`rc.error` non-empty) YES; `max_tokens` YES; empty-output error YES; cancelled-without-stop YES (settle's empty-`stop_reason` gate excludes explicit stops); `content_filter` NO (terminal immediately); success NO. Explicit `stop()` (stop_reason non-empty → `Stopped`) NEVER retained — today's stopped semantics byte-identical.
- Exactly-once reporting preserved per generation: retained settle records NO report and sends NO wake; completion settle after resume reports exactly once (detached) as today; TTL expiry of a report-owed entry records exactly one failed report through the existing delivery path (wake if idle / record fallback, dedup as today); expiry of inline-origin retained records nothing.
- Retained is not `Running`: inline waiter wakes and returns resumable result; `claim()` accepts Retained (new generation clears retained fields); `stop()` on Retained is the existing no-op (`false`); prune never evicts Retained.
- TTL: named const `RETAINED_TTL` = 600s, runtime field with test override following the `background_after` pattern; sweeper interval named const (≤60s), task exits on workspace token cancel. Retained-count cap 8 enforced by sweeper (oldest expelled first via same expiry transition).
- Transcript validity: resume after retained uses existing orphan-settle/transcript machinery — continuation requests must be protocol-valid (no dangling tool calls); tests assert.
- Completion discards retained state (claim clears it); resume-after-completion semantics byte-identical to today (fresh generation on settled entry, stored-override reuse rules from A+A unchanged).
- No DB schema changes (transcripts/reports already persisted; entry state stays in-memory — restart loses retained entries, documented residual). No Go changes.
- fmt+clippy clean; semantic commits.

## Review Focus

1. **Double-report on resume-after-retain** — detached retained generation later completing must record exactly one report total (not one for the stopped generation plus one for completion). Delivery suppression + expiry-once pinned by transcript report-part counts.
2. **Inline waiter wake semantics** — retained settle wakes `wait_settled` (state ≠ Running) but must not trigger auto-background detach or the threshold arm into delivering a report. Sync result must be the resumable error result, not background notice.
3. **Expiry vs resume race** — claim racing sweeper expiry on the same generation: generation guard (settle-style check) must make exactly one win; loser observes terminal/claimed state cleanly, no double report, no lost wake.
4. **Parent gone at expiry** — parent session deleted/cancelled before expiry: report delivery fails logged (existing `record_report` path), entry still terminally settles, no panic/wedge.
5. **Prune interplay** — finished-cap (8) prune must not evict Retained; retained cap enforcement must not expire a just-retained entry that a resume is about to claim (generation/state recheck under lock).

---

### Task 1: Retained settle state + sync resumable result + claim/TTL core

**Files:**
- Modify: `supervisor/src/subagent.rs` (`DispatchState::Retained`, `EntryInner` retained fields, `ChildOutcome.retainable`, `settle` transition, `claim` clearing, `reported_status`, `inline_result` retained suffix, prune protection + accessor)
- Test: in-crate `subagent.rs` tests

**Interfaces:**
- Consumes: `ChildOutcome::from_run` (add `retainable: bool` — update all constructors), `entry.settle(generation, outcome) -> (stop_reason, report)` (extend return or state-check by caller — builder chooses minimal, single production caller in `run_dispatched`), `wait_settled` semantics (state ≠ Running wakes — unchanged).
- Produces: `DispatchState::Retained` with `retained_at`, `retained_report_owed`, outcome preserved; `entry.state()` accessor; `entry.expire_retained(generation) -> Option<ChildOutcome>` transition helper for T2 sweeper (Retained→Failed under generation guard, returns owed flag via outcome/state for delivery decision).

- [ ] **Step 1: Write failing tests.** Unit taxonomy: provider-error outcome settles Retained (not Failed); content_filter → Failed; success → Finished; stop_reason non-empty → Stopped even when retainable. Sync e2e: child tool step ok → next step provider 429-style error → inline result is_error containing sessionID + resumable wording, entry Retained; resume same sessionID (no model) → completes with success text, child second request transcript includes step-1 tool result (continuity) and is protocol-valid; concurrent claim while retained generation running → already-running error (existing claim semantics). Parent-cancel watcher while retained-idle: `stop()` no-op, state stays Retained.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml retained` — Expected: FAIL (no Retained state).
- [ ] **Step 3: Implement** per Global Constraints. `inline_result`: retained → error result with outcome content + resumable suffix naming `sessionID` (builder pins exact suffix template; tests assert sessionID + resumable marker substrings, not full-string equality). Detached delivery suppression lands here too (run_dispatched: Retained → skip report delivery entirely) so T2 expiry has a clean base.
- [ ] **Step 4: Run tests.** Targeted retained/subagent suites + full lib suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): retained subagent state for mid-generation stops`

### Task 2: TTL sweeper + detached expiry delivery + prune/cap + resume e2e + docs/gate

**Files:**
- Modify: `supervisor/src/subagent.rs` (runtime sweeper spawn/tick, expiry delivery reusing `run_dispatched` delivery tail, prune retained protection + cap), `supervisor/src/supervisor.rs` (runtime construction/TTL override wiring following `background_after` pattern), `docs/plans/rust-execution-supervisor.md` (retained-context limitation bullet)
- Test: in-crate `subagent.rs` tests

**Interfaces:**
- Consumes: T1 Retained state + `expire_retained`, existing report delivery (`run_report_turn`/`record_report`/`report_recorded` dedup), `SubagentRuntime` construction site.
- Produces: sweeper-enforced TTL (600s const, test-overridable) + retained cap 8; detached expiry records exactly one failed report; inline-origin expiry records none; docs bullet landed.

- [ ] **Step 1: Write failing tests.** (a) Detached provider-error: no report part in parent transcript, no wake turn within observation window; resume by sessionID (detached again) completes → exactly one report part total. (b) TTL expiry detached (short TTL override + direct tick seam): failed report recorded exactly once (status failed, original error content), entry terminal Failed; post-expiry resume behaves as today's settled-resume (fresh generation completes). (c) TTL expiry inline-origin: no report recorded. (d) Prune protection: >8 finished entries settled around a Retained entry → retained survives prune; retained cap: 9th retained → oldest expired-settled by sweeper tick (report-owed ones deliver). (e) Expiry-vs-claim race: claim retained generation concurrently with tick expiry (gated seams) → exactly one outcome (claimed generation runs XOR expired-settled), never both reports.
- [ ] **Step 2: Run to verify failure.** Expected: (a) fails today (immediate failed report on detached error); (b)/(d) fail (no sweeper).
- [ ] **Step 3: Implement** sweeper (interval const, workspace-token exit), expiry transition + delivery reuse, prune protection + cap enforcement, TTL override plumbing mirroring `background_after`. Refactor delivery tail only as needed for reuse (no behavior change to normal settle delivery).
- [ ] **Step 4: Docs + gate.** Update spec limitations bullet (retained stop/resume/TTL landed; residuals: in-memory only — restart loses retained entries, taxonomy exclusions). Full gate: `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 5: Commits** — `feat(supervisor): TTL expiry and delivery for retained subagents` + `docs(plans): retained subagent context landed`

## Self-Review

- Spec coverage: retained-on-stop (T1), force-continue same session (T1 sync + T2 detached resume), completion discards (claim clearing + existing settle), TTL expiry settle (T2), parent-cancel-of-retained no-op (T1 unit), regression safety (existing subagent suites in gate).
- Review Focus mapping: double-report → T2 (a) report-part counts; inline wake → T1 sync e2e; expiry race → T2 (e); parent-gone delivery → T2 (b) delivery-failure logging path (assert no panic + terminal state; deleted-parent variant if harness cheap, else code-inspected); prune → T2 (d).
- Proportion: plan sized to the state-machine change; taxonomy and TTL decisions pinned here, implementation left to builder.
