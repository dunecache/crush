# Provider Web-Search Forwarding Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Provider-defined `web_search` server tools work through the Rust supervisor like Go: advertised in Anthropic (`web_search_20250305`) and OpenAI Responses (`web_search`) requests when enabled by the same snapshot/config signal Go uses, server results rendered as provider-executed tool call/result parts with sources, and replayed correctly on later steps.

**Architecture:** Inventory first (Go enablement path for `WebSearchTool`/provider-defined tools — coordinator options vs agent tool lists vs fantasy defaults), then: `ToolDef` gains a provider-defined variant (or a parallel field) so registry/step-defs can carry `web_search` through allowlist filtering; Responses client emits `{type:"web_search", …}` tool defs and converts `web_search_call` output items to provider-executed call+result parts; Anthropic client emits the server-tool def and converts `web_search_tool_result` blocks likewise; transcript replay serializes stored provider-executed parts back to wire shapes.

**Tech Stack:** Rust supervisor (`provider.rs` ToolDef/ProviderPart, `openai_provider.rs`/`responses_provider.rs`/`anthropic_provider.rs` clients, `supervisor.rs` step loop tool execution gating), mock HTTP tests.

**Spec:** `docs/plans/rust-execution-supervisor.md:9,230,721` (follow-on notes) + search plan Alternatives B (`docs/superpowers/plans/2026-12-12-search-tool.md:32`). Go oracles: `internal/agent/liteprovider/openai/responses_options.go:333-372` (`WebSearchToolOptions`, `WebSearchTool`), `responses.go:368-385,534,594` (web_search_call → provider-executed parts), `internal/agent/liteprovider/anthropic/request.go` (web_search server tool emission), `types_native.go` (web search result metadata), coordinator options wiring for provider-defined tools (builder inventories — `WebSearchTool()` has no internal callers found by recon; enablement may be fantasy-side or config-driven).

## Global Constraints

- Enablement must match Go's actual signal (inventoried with citations) — no invented config keys. If Go never enables it from snapshot config (dead code path via fantasy defaults only), the Rust port mirrors the reachable enablement only and documents the rest.
- Provider-executed calls NEVER enter local tool dispatch (gate/hooks/permissions untouched): supervisor loop recognizes provider-executed flag and records result parts without executing; tool-call gating for `web_search` name must not prompt/block (Go fantasy semantics).
- Response rendering: sources/action metadata preserved in transcript parts (proto shape builder pins from Go fantasy metadata types — `WebSearchSource`, `WebSearchAction`, anthropic result content blocks).
- Replay: later requests reconstruct `web_search_call` items (Responses) / `web_search_tool_result` blocks (Anthropic) from stored parts exactly as Go request builders do (builder pins from `responses_prompt.go`/`request.go` message conversion).
- Non-web-search providers/models unchanged (tool advertised only when enablement signal present for that run kind).
- No new dependencies; fmt+clippy clean.

## Review Focus

1. **Phantom enablement** — advertising `web_search` unconditionally (or from an invented config key) bills provider-side searches users didn't ask for and breaks models without support. Enablement signal must be Go-traced.
2. **Dispatch leakage** — a provider-executed `web_search` call reaching local dispatch would error/prompt or loop; gate must short-circuit by flag, tested by mock returning web_search_call with no local tool registered under that name in dispatch path... (note: first-party `search` tool exists separately — names must not collide in dispatch).
3. **Replay fidelity** — dropped/mangled web_search_call replay breaks Responses continuity (previous_response_id absent in Rust; full-history replay is the Rust model).

---

### Task 1: Enablement inventory + Responses forwarding (request + response + replay)

**Files:**
- Modify: `supervisor/src/provider.rs` (ToolDef/ProviderPart shapes), `supervisor/src/responses_provider.rs` (tool emission, web_search_call decoding, input replay), `supervisor/src/supervisor.rs` (provider-executed dispatch bypass — only if loop currently routes by name)
- Test: `supervisor/tests/provider_http.rs` mock Responses endpoints

**Interfaces:**
- Consumes: Go enablement signal (inventoried), snapshot config (tools allowlists/provider_options as pinned).
- Produces: `web_search` advertised on Responses requests when enabled; `web_search_call` items become provider-executed parts in transcript; replay reconstructs them.

- [ ] **Step 1: Inventory (report section before code).** Trace: who calls `WebSearchTool()` / adds provider-defined tools in Go (coordinator options? fantasy model defaults? user config `tools`?), exact snapshot/config signal, `WebSearchToolOptions` fields mapping to wire (`search_context_size`, `user_location` shapes), response item → parts mapping incl metadata types, replay conversion in `responses_prompt.go`. Also inventory Rust seams: ToolDef flow registry→step defs→client serialization, ProviderPart consumption in step loop (where ToolCall parts branch to dispatch), transcript persistence of tool parts (proto shapes).
- [ ] **Step 2: Write failing tests.** Enablement row (per inventory signal): Responses request body contains `{type:"web_search", …}` tool def; disabled-signal row: absent. Response row: mock emits `web_search_call` item (with action/sources) → parts contain provider-executed call+result with sources preserved, loop does NOT dispatch locally (no gate prompt/error, turn completes), result text visible to next step. Replay row: second request input contains reconstructed `web_search_call` item from stored parts.
- [ ] **Step 3: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml web_search` — Expected: FAIL (dropped items / no advertisement today).
- [ ] **Step 4: Implement** per Global Constraints.
- [ ] **Step 5: Run tests.** Targeted + full lib suite + clippy. **Commit** — `feat(supervisor): provider web_search forwarding on Responses (advertise, render, replay)`

### Task 2: Anthropic server tool + replay + docs/gate

**Files:**
- Modify: `supervisor/src/anthropic_provider.rs` (server-tool emission `web_search_20250305`, `web_search_tool_result` decoding, replay), `docs/plans/rust-execution-supervisor.md` (web_search follow-on notes)

**Interfaces:**
- Consumes: T1 enablement + part shapes.

- [ ] **Step 1: Write failing tests.** Anthropic: enabled → tools body contains `{type:"web_search_20250305", name:"web_search", …}` per Go `request.go` emission (max_uses etc pinned); mock emits `web_search_tool_result` block → provider-executed parts with sources, no local dispatch; replay: next request contains reconstructed tool_result block linked to the server tool_use id (Go request conversion pin).
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Docs + gate.** Update spec follow-on notes (web_search forwarding landed for Responses+Anthropic per enablement pin; residuals if any provider left). Full gate: `cargo test` + clippy + fmt (flake protocol honest).
- [ ] **Step 5: Commits** — `feat(supervisor): Anthropic web_search server tool forwarding` + `docs(plans): provider web_search forwarding landed`

## Self-Review

- Spec coverage: enablement (T1 inventory), Responses advertise/render/replay (T1), Anthropic advertise/render/replay (T2), docs (T2).
- Review Focus mapping: phantom enablement → T1 Step 1 inventory gate; dispatch leakage → T1 response-row test (no local dispatch); replay fidelity → T1/T2 replay rows.
- Proportion: two tasks split by provider wire; part-shape decisions inventoried before code.
