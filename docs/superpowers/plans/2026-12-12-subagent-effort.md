# Subagent #effort Application Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Apply the `#effort` segment of the subagent `model` override (`provider/model#effort`) to provider requests instead of parsing and discarding it.

**Architecture:** Thread the parsed effort through child-run provider resolution into per-protocol request fields: OpenAI Responses `reasoning: {effort}`, OpenAI Chat `reasoning_effort`, Anthropic thinking config (effort→budget mapping mirrors Go `thinkingParam`),
Google `thinkingConfig.thinkingBudget` mapping. Unknown/unsupported effort values error like Go at model-ref parse or provider-build time (builder pins exact Go behavior per protocol).

**Spec:** Issue #118. Go oracles: `internal/config/provider.go:255-273` (`ParseModelRef`), `internal/config` `ReasoningEffort` levels (none/minimal/low/medium/high/xhigh/max — verify enum in config), liteprovider provider-options handling (`openai/provider_options.go`, `anthropic/request.go` thinking param, `google` thinking config).

## Global Constraints

- Parse behavior unchanged (already ported in P5 Task 1: empty segments error with Go texts). This plan only *applies* the parsed effort.
- Effort values: Go `ReasoningEffort` string enum — builder inventories exact accepted values from config code and mirrors validation (unknown effort handling per Go: error at ref parse or provider option build — pin per protocol).
- `provider_options.api` override and selected-model `reasoning_effort` from snapshot: main-run behavior today (check P2 resolution: selected model's `reasoning_effort` field `config.go:87` — if Rust already applies it for main runs, child override must take precedence; if not applied anywhere, this plan adds the plumbing for both paths with child override winning).
- No behavior change when effort absent (byte-identical requests to today).
- fmt+clippy clean; semantic commits.

## Review Focus

1. **Effort leaking into wrong protocol field** — e.g. sending `reasoning_effort` to Anthropic (invalid) or thinking budget to OpenAI. Per-protocol mapping table pinned by tests.
2. **Override precedence inversion** — child `#effort` must beat snapshot selected-model `reasoning_effort` and agent-config defaults (Go order — builder reads coordinator/provider-options merge).

### Task 1: Effort plumbing through provider resolution

**Files:**
- Modify: `supervisor/src/provider.rs` (resolution carries optional effort theater: `ResolvedProviderConfig.effort: Option<String>` validated), `supervisor/src/subagent.rs` (pass parsed effort into child `RunOptions`/resolution), `supervisor/src/supervisor.rs` (child run resolution path)
- Test: resolution unit tests

**Interfaces:**
- Consumes: P5 `parse_model_ref` (already returns effort), P2 `resolve_provider_config(snapshot, selected)`.
- Produces: resolution accepts `effort_override: Option<&str>`; validated against Go enum (builder pins list); resolved config exposes effort for client construction. Precedence: explicit override > selected-model `reasoning_effort` (snapshot) > none.

- [ ] **Step 1: Write failing tests** — resolution table: override wins over snapshot; invalid effort → Go-matching error; absent → snapshot value; absent both → None.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml effort`. Expected: FAIL.
- [ ] **Step 3: Implement** plumbing.
- [ ] **Step 4: Run tests** — targeted + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): thread reasoning effort through provider resolution`

### Task 2: Per-protocol effort fields

**Files:**
- Modify: `supervisor/src/openai_provider.rs` (chat `reasoning_effort`), `supervisor/src/responses_provider.rs` (`reasoning:{effort}`), `supervisor/src/anthropic_provider.rs` (thinking param mapping per Go `thinkingParam`: effort→enabled+budget_tokens mapping table read from Go), `supervisor/src/google_provider.rs` (`thinkingConfig.thinkingBudget` mapping per Go google request build)
- Test: `supervisor/tests/provider_http.rs` per-protocol capture assertions

**Interfaces:**
- Consumes: Task 1 resolved effort; each client's constructor gains effort field (builder chooses constructor param vs setter — keep existing call sites compiling).

- [ ] **Step 1: Write failing tests** — mock captures: Responses body has `reasoning.effort=="high"`; Chat body `reasoning_effort`; Anthropic body thinking config matches Go mapping for low/high (budget values from Go table); Google `thinkingConfig.thinkingBudget` mapping; effort absent → fields absent (byte-identical to today).
- [ ] **Step 2: Run to verify failure**. Expected: FAIL.
- [ ] **Step 3: Implement** per-protocol fields.
- [ ] **Step 4: Run tests** — provider_http suite + full cargo + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): apply reasoning effort per provider protocol`; docs limitation removal (spec: `#effort` applied) in same or docs commit.

### Task 3: Subagent end-to-end + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md`
- Test: supervisor integration test

- [ ] **Step 1: Write failing test** — stub/recording provider: parent delegates subagent with `model: "provider/model#high"` → child provider request carries effort field (protocol-appropriate), parent request unaffected.
- [ ] **Step 2: Run + implement** minimal fixes if plumbing gaps found.
- [ ] **Step 3: Full gate** — cargo test + clippy.
- [ ] **Step 4: Docs + commit** — `docs(plans): mark subagent effort applied`; close #118 after push (controller).

## Self-Review

- Coverage: plumbing (T1), protocol fields (T2), e2e (T3).
- Review Focus mapped: per-protocol fields (T2 captures), precedence (T1 table).
