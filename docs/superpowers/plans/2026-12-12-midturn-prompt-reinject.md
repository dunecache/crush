# Mid-Turn Prompt Re-Injection Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** After a mid-turn compaction (budget or overflow) whose continuation request lands at step ≥ 2, restore the turn's original user prompt as a rewritten synthetic user message (Go parity) instead of sending a summary-only continuation.

**Architecture:** Both compaction continuation sites in the step loop currently clear `synthetic_user`; when the post-decrement step is ≥ 2 the next request takes the history+synthetic branch with an empty prompt, losing the original instruction. Fix: at those sites, when the continuation step will be ≥ 2, set `synthetic_user` to the Go-shaped rewritten message (`The previous session was interrupted because it got too long, the initial user request was: \`<original>\``) built via the existing `synthetic_user_message` helper, instead of clearing it. Step-1-equivalent continuations keep today's behavior (`effective_prompt` rides, no duplicate).

**Tech Stack:** Rust supervisor step loop (`supervisor/src/supervisor.rs`), in-crate scripted-provider tests.

**Spec:** Issue #122. Go oracle: `internal/agent/agent.go:1472-1479` (rewritten prompt queued as continuation when compaction cuts a turn with pending tool calls).

## Global Constraints

- Rewritten text verbatim Go: ``The previous session was interrupted because it got too long, the initial user request was: `<original prompt>` `` — builder pins `<original prompt>` source from loop variables (user message text vs `effective_prompt`; cite both Go `call.Prompt` and Rust variable choice in report).
- Applies to BOTH continuation sites: overflow retry (`supervisor.rs` overflow `Ok(())` rebuild) and budget tool-branch `Compacted` rebuild. Final-answer budget site ends the turn (no continuation) — unchanged.
- Dedup: when post-decrement `step_idx == 1`, continuation uses `effective_prompt` (existing step-1 branch) — synthetic stays `None`, no rewritten duplicate. Exactly one synthetic user message in ≥2 continuations.
- Synthetic construction reuses `synthetic_user_message(&user_msg, &sent_prompt)` (`supervisor.rs:8429`) so message shape/attachments handling matches the normal synthetic path; builder verifies helper semantics before reuse.
- Subsequent steps after the continuation keep the rewritten synthetic (normal ≥2 request construction) — restore once at compaction, do not re-rewrite per step, do not overwrite it in the normal post-step synthetic assignment (builder traces the `:6351` assignment site and guarantees the rewritten value survives to the retry request).
- Overflow/budget flags, bounds, totals untouched. fmt+clippy clean; semantic commits.

## Review Focus

1. **Duplicate prompt at step-1-equivalent continuation** — rewritten synthetic plus `effective_prompt` would double-inject the instruction. Dedup test pins single occurrence.
2. **Synthetic overwritten before retry** — if normal post-step synthetic assignment runs between compaction and the retry request build, the rewritten message could be clobbered back to plain (or the plain one clobbers rewritten on later steps). Trace assignment sites; test asserts rewritten text on the actual continuation request.
3. **Prompt source fidelity** — embedding `effective_prompt` (model-context prefix + folded queued prompts) instead of the raw user text would corrupt the quoted original. Test asserts exact embedded substring.
4. **Final-answer site regression** — end_turn compaction must still end the turn with no continuation request and no synthetic resurrection.

---

### Task 1: Re-inject rewritten prompt on compaction continuations

**Files:**
- Modify: `supervisor/src/supervisor.rs` (overflow rebuild ~`:6054-6059`, budget tool-branch rebuild ~`:6294-6299`, helper near `synthetic_user_message` `:8429` if needed)
- Test: in-crate `supervisor.rs` tests (budget harness from #117)

**Interfaces:**
- Consumes: loop locals `synthetic_user`, `effective_prompt`, `user_msg`, `step_idx`; `synthetic_user_message(&user_msg, &sent_prompt) -> proto::Message`.
- Produces: continuation requests at step ≥ 2 after compaction carry messages `[summary..., rewritten_user, step_messages...]` with empty prompt field, rewritten text per Global Constraints.

- [ ] **Step 1: Write failing tests.** (a) Budget crossing tuned to step 3 (seed/step usages computed from predicate: crosses only at step-3 usage record): continuation request's messages contain rewritten user text with exact Go prefix and embedded original prompt, positioned after summary messages; exactly one synthetic user message. (b) Overflow at step 3 (provider overflow error injection per P5 patterns): retry request likewise carries rewritten synthetic. (c) Budget crossing at step 2 (decrement to 1): continuation uses `effective_prompt` verbatim, no rewritten text anywhere in request. Assert on captured provider requests (scripted provider sequence + dispatcher), following #117 test patterns.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml budget` plus overflow suites — Expected: (a)/(b) FAIL today (summary-only continuation, no rewritten text); (c) passes as regression guard.
- [ ] **Step 3: Implement** at both rebuild sites: compute post-decrement step; if ≥ 2, set `synthetic_user = Some(synthetic_user_message(&user_msg, &rewritten))` with rewritten per Global Constraints (original-prompt source pinned in report with citations), else `None` as today. Trace + preserve through the normal synthetic assignment site. Add a shared helper for the rewritten text to avoid two copies.
- [ ] **Step 4: Run tests.** Targeted budget/overflow/compaction suites PASS; full suite + clippy.
- [ ] **Step 5: Commit** — `fix(supervisor): re-inject rewritten prompt after mid-turn compaction`

### Task 2: Spec bullet + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (budget bullet #122 clause)

- [ ] **Step 1: Update bullet.** Replace the #122 follow-up clause with landed behavior: step≥2 continuations after budget/overflow compaction carry the Go rewritten initial-request message; step-1 continuations unchanged. Remove resolved-follow-up phrasing.
- [ ] **Step 2: Full gate.** `cargo test` full workspace + `cargo clippy --all-targets -- -D warnings` + fmt (flake protocol: isolated reruns, honest report).
- [ ] **Step 3: Commit** — `docs(plans): mid-turn prompt re-injection landed`

## Self-Review

- Spec coverage: issue acceptance (both paths, step-1 dedup, protocol-valid continuation) mapped to T1 tests (a)/(b)/(c); docs clause to T2.
- Review Focus mapping: dedup → test (c); clobber → T1 Step 3 trace requirement + continuation asserts; prompt fidelity → exact-substring asserts; final-site unchanged → existing final-step tests green.
- Proportion: two small tasks; decisions pinned (Go text, sites, dedup condition), implementation left to builder.
