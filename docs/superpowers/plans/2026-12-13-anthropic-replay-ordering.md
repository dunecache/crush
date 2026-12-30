# Anthropic Replay Ordering Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Anthropic `build_messages` replay preserves stored part order (text/reasoning/tool_use/tool_result/provider-executed blocks emitted sequentially as stored, merging only adjacent text), matching Go fantasy emission, instead of segregating `[reasoning…, text, calls/results…]`.

**Spec:** GitHub issue #125 (acceptance: stored `[server_tool_use, web_search_tool_result, text]` and local `[text, tool_use, tool_result, text]` reconstruct in stored order; existing replay/protocol-validity tests green, expectations adjusted only where order was the pinned divergence).

**Go oracle:** liteprovider Anthropic request conversion (fantasy message→blocks in stored order) — builder reads current Go conversion for exact block shapes per part kind (thinking blocks with signatures, server_tool_use/web_search_tool_result reconstructions from web_search T2, subagent report tagged-text rendering).

## Global Constraints

- Protocol validity unchanged: tool_use/tool_result pairing, provider-executed pairing rules (unpaired provider results/calls skipped per web_search T1/T2 semantics), reasoning signature requirements — order changes only, no shape changes per block.
- Adjacent text parts merge into one block (as today); non-adjacent text stays separate blocks in stored positions.
- Subagent-report tagged-text rendering and prompt-suffix append behavior unchanged.
- Bedrock shares this builder (litellm Anthropic path) — order-preserving applies there identically (Go Bedrock/fantasy same conversion).

---

### Task 1: Order-preserving build_messages

**Files:**
- Modify: `supervisor/src/anthropic_provider.rs` (`build_messages` + its tests; Bedrock path if it converts separately — builder inventories)
- Test: in-crate `build_messages_*` tests

- [ ] **Step 1: Failing tests first.** Add: (a) stored `[server_tool_use(web_search), web_search_tool_result, text]` → blocks in that exact order with exact shapes; (b) local `[text, tool_use, tool_result, text]` → four blocks in order (text not merged across tool pair); (c) reasoning interleaved `[text, reasoning, tool_use]` → stored order (signature block intact). Run, confirm FAIL (segregated order today).
- [ ] **Step 2: Implement** sequential walk per Global Constraints. Inventory current segregation points (collected vectors) and remove them; keep per-part rendering helpers unchanged.
- [ ] **Step 3: Update pinned expectations** only where order was the divergence (cite per test in report); full anthropic + provider_http + lib suites green, clippy/fmt clean.
- [ ] **Step 4: Commit** — `refactor(supervisor): order-preserving Anthropic build_messages replay`

## Self-Review

- Spec coverage: #125 acceptance (a)(b) + existing-suite green; protocol-validity net = existing replay tests.
- Proportion: single-file refactor, one task.
