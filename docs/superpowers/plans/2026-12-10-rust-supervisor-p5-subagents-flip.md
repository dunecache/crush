# Rust Supervisor P5 — Subagents, Lifecycle, Compaction, Default Flip Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Complete the execution supervisor: subagent delegation with parent-cascading cancellation (fixes stuck subagents), workspace lifecycle grace/idle timers, compaction/summarization/titling, the wire-level agent e2e gate — then flip the default supervisor to Rust with Go kept as env-selected fallback.

**Architecture:** Subagents run as child sessions on the same run machinery, their run tokens children of the parent run token so cancel cascades. Lifecycle timers live in the workspace registry (generation-guarded). Compaction reuses the small-model resolution and the existing overflow classification; the flip is a Go-side default change in `supervisorMode` plus a Rust CLI bind gate for non-loopback TCP.

**Tech Stack:** Rust 1.99.1, tokio; Go 1.27 for flip. Tests: supervisor unit/e2e harnesses + ported `internal/server/e2e_agent_test.go` scenarios.

**Spec:** `docs/plans/rust-execution-supervisor.md` (P5 phasing + decisions; TCP trust gate) · Go references: `internal/agent/agent_tool.go`, `internal/agent/agent_dispatch.go`, `internal/agent/agent.go` (summarize 1694+, auto-compact 1458+, GenerateTitle), `internal/backend/backend.go` (grace constants 52-82), `internal/server/server.go` (idle shutdown), `internal/hooks/events.go` (PreCompact), `internal/cmd/supervisor.go` (mode flip point).

## Global Constraints

- Subagent tool name is `subagent` (`SubagentToolName`), params per `AgentParams` (`agent?`, `description`, `prompt`, `sessionID?`, `background?`, `model?`). Tool-def registry name must be `subagent` (plan-mode effective set from P4 already lists it).
- Access variants: `read` default, `write`, or custom snapshot agent id. Plan parent (`agent == "plan"`) is read-only: write request → error result text `plan mode subagents are read-only; omit access or pass "read"` (Go parity). Subagents never receive delegation tools (no recursive `subagent` tool inside child).
- Cancellation tree: child run token is a child of the parent run token. Parent cancel must terminate a running sync subagent promptly (regression-pinned — this is the headline fix). Detached (background) subagents are owned by their `dispatchedAgent` entry, not the parent turn: parent cancel of a *turn* does not kill detached children; workspace teardown/session delete does.
- Exactly one terminal per top-level run preserved; subagent completion records exactly one `SubAgentReport` in the parent session (claim/settle generation semantics from `agent_dispatch.go:181-247` adapted: generation per dispatch entry, settle publishes report once).
- Grace constants: create 30s, detach 10s, idle shutdown delay 60s (`backend.go` vars — mirror as Registry fields so tests can shorten). Explicit client release skips detach grace (existing released-flag semantics from P0).
- Idle self-shutdown only when spawned (`CRUSH_SPAWNED_SERVER` truthy in supervisor env); explicit `crush server` hosts never self-shutdown (existing `DisableIdleShutdown` parity — Rust: env absent → disabled).
- Compaction: PreCompact hook deny blocks (manual → endpoint error; auto → error finish per Go `agent.go:1469`). Summary message `is_summary_message=true`, session `summary_message_id` updated; subsequent transcript = messages from summary onward (summary inclusive, Go `ListFromSummary` semantics). Overflow-triggered auto-compact retries the step **once** after summarizing; second overflow surfaces error.
- Flip: `supervisorMode()` unset → `rust` (Windows still `go` + warn, unchanged). `CRUSH_SUPERVISOR=go` remains one-release fallback. TCP: non-loopback bind refused unless `CRUSH_ALLOW_UNAUTHENTICATED_TCP` truthy (loopback always allowed) — documented auth gate until real authn (post-P5 decision).
- fmt+clippy clean; Go `gofumpt` clean; semantic commits. Go test commands need `LD_PRELOAD=`.

## Review Focus

1. **Parent cancel doesn't reach sync subagent** — the headline bug class: child keeps running (burning quota, holding session busy) after user Esc. Pinned by hang-provider test in Task 1.
2. **Detached subagent double-report / lost report** — generation claim/settle races on resume (`sessionID` reopen) or parent-turn-end boundary. Pinned in Task 1 tests.
3. **Grace timer deletes a live workspace** — timer generation races with attach/detach (reconnect within grace must cancel). Pinned in Task 2 tests with shortened timers.
4. **Auto-compact loops** — overflow → summarize → overflow → … must bound at one retry then error; PreCompact deny must not half-write summary state. Pinned in Task 3.
5. **Default flip breaks Windows/explicit-go users** — unset on Windows still Go; `CRUSH_SUPERVISOR=go` still spawns Go server; stale-rust acceptance only in rust-selected mode (P3 fix intact). Pinned in Task 4 Go tests.

## File Structure

```
supervisor/src/subagent.rs     # NEW: dispatched registry, generations, report recording (Task 1)
supervisor/src/tools.rs        # MODIFY: subagent tool + variant tool sets
supervisor/src/supervisor.rs   # MODIFY: child run execution, cancel cascade, summarize/auto-compact, titling, settle sweep
supervisor/src/workspace.rs    # MODIFY: grace timers, idle shutdown arm, teardown of detached children
supervisor/src/server.rs       # MODIFY: summarize handler real; idle shutdown wiring into control
supervisor/src/cli.rs          # MODIFY: non-loopback TCP gate
supervisor/src/gate.rs         # MODIFY: PreCompact hook event invocation helper (reuse HookRunner)
internal/cmd/supervisor.go     # MODIFY: default mode rust (Task 4)
internal/cmd/*_test.go         # MODIFY: flip expectations
supervisor/tests/e2e_wire.rs   # EXTEND: subagent + compaction scenarios
```

### Task 1: Subagent tool (sync + detached dispatch)

**Files:**
- Create: `supervisor/src/subagent.rs`
- Modify: `supervisor/src/tools.rs`, `supervisor/src/supervisor.rs`, `supervisor/src/provider.rs` (ToolCtx parent-token plumbing if absent)
- Test: unit tests in `subagent.rs`/`tools.rs`; e2e in `supervisor/tests/e2e_wire.rs`

**Interfaces:**
- Consumes: P4 step loop/dispatcher/gate; snapshot `agents` (task/coder/plan + custom, from P0 `agents` field); session CRUD (`parent_session_id`, session `directory`); DB messages.
- Produces:
  - Registry `subagent` tool def from `AgentParams` schema + `agent_tool.md` core description (implementer reads template).
  - `subagent::dispatch` execution: resolve variant (read default / write / custom id; plan-parent read-only rejection verbatim); child session: reuse `sessionID` param session if given (validate parent linkage; else create new session `parent_session_id=parent`, title from description, directory = parent session dir); child tools: snapshot `agents.task.allowed_tools` when present else read={read,grep,glob,skill} / write=coder set minus `subagent` (implementer verifies Go `buildTaskAgent` filtering and mirrors); child model: `model` param `provider/model#effort` parse (effort parsed, ignored in P5 — note) else parent selected model.
  - Child run via supervisor run machinery with token = child of parent run token (sync) — parent cancel cascades (headline regression test: child provider blocks forever until token; cancel parent → child terminal cancelled within bound, no hang).
  - Detached mode (`background=true` or auto-background after threshold — Go `backgroundAfter` default read from coordinator.go and mirrored as const): inline until threshold, then detach continuing under dispatched entry token (not parent turn token); completion (success/error/cancel) settles generation once and records `SubAgentReport{label, output, failed, model}` message into parent session (recordDispatchReport parity) + tool result for the inline call already returned at detach ("running in background" text per Go — implementer reads exact strings).
  - `sessionID` resume: reopen settled entry for a follow-up prompt (generation++ claim), unknown sessionID → error result text per Go.

- [ ] **Step 1: Write failing tests** — sync read subagent: stub provider distinguishes child prompt (records requests) → child text returned as tool result, parent transcript has ToolCall + result + SubAgentReport recorded, child session row parent linkage set. Write variant in plan mode → refusal text, no child session created. Cancel cascade: child provider blocks; cancel parent run → child ends cancelled promptly, exactly one parent terminal. Detached: threshold 100ms (test seam), child sleeps → parent tool result says background, parent turn ends; child later completes → SubAgentReport appears in parent session messages exactly once. Resume: second call with returned sessionID continues same child session (message count grows in same session). Recursive delegation: child request tools exclude `subagent`.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml subagent`. Expected: FAIL (unknown tool).
- [ ] **Step 3: Implement** per interfaces; read `agent_tool.go` (whole), `agent_dispatch.go` (dispatchState/claim/settle/runDispatched/reportDispatchResult), `coordinator.go` backgroundAfter default + template `templates/agent_tool.md`.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): subagent tool with detached dispatch and cascading cancel`

### Task 2: Lifecycle timers + idle shutdown + orphan settle sweep

**Files:**
- Modify: `supervisor/src/workspace.rs`, `supervisor/src/supervisor.rs` (settle sweep), `supervisor/src/server.rs` (shutdown path uses idle machinery), `supervisor/src/main.rs` (spawned env read)
- Test: unit tests in `workspace.rs`

**Interfaces:**
- Consumes: Registry from P0 (holds/claims/released flag), dispatched registry (Task 1), control `shutdown_if_idle` latch (exists).
- Produces:
  - `Registry` timer fields `create_grace=30s`, `detach_grace=10s`, `idle_shutdown_delay=60s` (test-adjustable). Create: arm create-grace at workspace creation; first SSE attach (streams>0) or explicit release cancels. Expiry with no streams and no holds → workspace teardown (same path as delete). Detach: last stream drops without explicit release → arm detach timer; reattach cancels; explicit retire/release → immediate teardown (skip grace). Generation counters per workspace so stale timer fires no-op.
  - Idle shutdown: when spawned-mode (`CRUSH_SPAWNED_SERVER` truthy at startup) and last workspace closes, arm 60s; any new workspace disarms; expiry → invoke same graceful shutdown as control `shutdown` (latch closing, drain, exit). Explicit mode: never arms.
  - Orphan settle sweep `Supervisor::reconcile_orphans(workspace_id)`: for child sessions (parent set) whose latest subagent tool call in parent has no result (P4 settle covers tool calls; here: detached entries whose child session finished/interrupted without a report in parent) → append failed `SubAgentReport` (output = last child assistant text or interrupted text) exactly once (idempotent via existing report presence check, `reportRecorded` parity). Called lazily on first run/posting to a parent session after supervisor start (builder chooses trigger, document).
  - Workspace teardown also cancels detached children tokens (before/alongside KillOwned shells).

- [ ] **Step 1: Write failing tests** — shortened timers (50ms): create without attach → workspace gone after grace; attach within grace → survives past original deadline; detach (stream close, no release) → gone after detach grace; reattach within grace → survives; explicit retire → immediate (no grace wait). Idle: spawned-mode registry, last workspace closes → shutdown callback fires after delay; new workspace disarms; explicit-mode never fires. Orphan sweep: fabricate child session finished + parent tool call without report → sweep appends exactly one failed report; second sweep no-op.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml lifecycle`. Expected: FAIL.
- [ ] **Step 3: Implement** timers with `tokio::spawn` per arm + generation checks (no timer threads holding registry lock across sleeps).
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): workspace grace timers, idle shutdown, orphan subagent settle`

### Task 3: Compaction, summarization, titling

**Files:**
- Modify: `supervisor/src/supervisor.rs` (summarize + auto-compact + titling + transcript-from-summary), `supervisor/src/server.rs` (summarize handler), `supervisor/src/gate.rs` (PreCompact event via HookRunner), `supervisor/src/db.rs` if summary query missing (`ListMessagesBySessionFromSummary` exists in sqlc — add Db method)
- Test: supervisor unit tests + e2e wire

**Interfaces:**
- Consumes: P2 overflow classification (`retry_reason` None + overflow detect helper — expose `is_context_overflow(err)` from retry.rs if not present); small-model resolution (Task 5 P2 bounded logic: configured small else large — reuse via shared helper); Go `agent.go` summarize (1694-1860: prompt construction, summary message shape, usage rollup) + GenerateTitle (read exact prompt/fallback).
- Produces:
  - `Supervisor::summarize(session_id, trigger: Manual|Auto) -> Result<(), SummarizeError>`: PreCompact hook gate (deny/halt → `Blocked` error, no writes); load transcript; small-model non-streaming/step call via resolved provider (reuse Provider trait stream collecting text — provider trait is streaming-only; collect parts to text, no tools); persist summary assistant message `is_summary_message=true` (parts: text summary; model/provider stamped); update session `summary_message_id` + rollup usage (Go semantics from read); PostCompact hook event run (best-effort).
  - Auto-compact in step loop: provider error classified overflow (pre-first-part or Error part) → summarize(Auto) once → if success, rebuild request from summary-onward transcript and continue loop (attempt budget reset for the step); PreCompact blocked → error finish with Go log-equivalent text; second overflow → error finish.
  - Transcript load: `messages_from_summary(session)` used by step requests when `summary_message_id` non-empty (summary inclusive).
  - Titling: `generate_title(session_id, prompt)` async detached (workspace token): if session title already model-set (not bang `"$ "` placeholder and not empty) skip; small-model call with Go title prompt; set title truncated per Go fallback rule (read GenerateTitle: fallback = first ~50 chars of prompt? mirror); races with manual rename → generation/updated_at guard (skip if title changed since read). Wire: first user message in a session (real runs + shell-command `$ cmd` placeholder overwritten by model title when available — bang placeholder kept as fallback).

- [ ] **Step 1: Write failing tests** — manual summarize via endpoint with stub provider scripted summary text: summary message persisted `is_summary_message`, session summary id set, next run's provider request messages start at summary. Auto: provider returns overflow error first, then (after summarize call consumed) success text → run completes, one summary persisted, exactly one terminal. PreCompact deny hook → manual summarize errors, no summary row; auto → error finish. Titling: first prompt → title becomes stub-model title within poll bound; existing custom title preserved; bang placeholder overwritten by model title.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml compact`. Expected: FAIL (summarize stub/error).
- [ ] **Step 3: Implement** per interfaces; read Go summarize/GenerateTitle fully before coding.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): compaction, summarization, and session titling`

### Task 4: e2e agent gate + default flip + TCP gate

**Files:**
- Modify: `internal/cmd/supervisor.go` (default rust), `internal/cmd/*_test.go` (flip expectations), `supervisor/src/cli.rs` (TCP gate), `supervisor/tests/e2e_wire.rs` (agent gate scenarios)
- Test: Go tests in `internal/cmd/`, Rust e2e

**Interfaces:**
- Consumes: Tasks 1–3; Go `restartIfStale` mode gate from P1/P3 (accept rust only when selected — selected now defaults rust).
- Produces:
  - Go flip: `supervisorMode()` unset → `rust` on non-Windows (Windows unchanged `go`+warn); `CRUSH_SUPERVISOR=go` opt-out preserved. Update affected tests (spawn selection, stale-server acceptance matrix incl. unset-mode clients accepting rust supervisor, go-mode standing idle rust down still works when explicitly `go`).
  - Rust CLI gate: `Host::Tcp(addr)` non-loopback bind refused at startup with clear error unless `CRUSH_ALLOW_UNAUTHENTICATED_TCP` truthy (Go ParseBool spellings); loopback always allowed. Unit tests for gate decisions.
  - e2e gate scenarios ported from `internal/server/e2e_agent_test.go` (read its test names; port run/cancel/queue/subagent-sync/subagent-cancel equivalents that map to Rust surface; skip/reason any Go-only scenarios explicitly in report).

- [ ] **Step 1: Write failing tests** — Go: unset env → mode rust (non-Windows test build tag permitting), `CRUSH_SUPERVISOR=go` → go, windows stub unchanged. Rust cli: `tcp://0.0.0.0:8080` refused without env, allowed with env, loopback allowed. e2e agent gate cases fail before flip wiring where they assert default-spawn behavior (spawn-level assert may live in Go tests instead — builder chooses ownership per case).
- [ ] **Step 2: Run to verify failure** — `LD_PRELOAD= go test ./internal/cmd/ -run Supervisor`; `cargo test --manifest-path supervisor/Cargo.toml cli::`. Expected: FAIL.
- [ ] **Step 3: Implement** flip + gate + e2e ports.
- [ ] **Step 4: Run tests** — full cargo suite; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short`. Expected: PASS.
- [ ] **Step 5: Commit** — `feat: flip default supervisor to Rust with TCP bind gate and agent e2e gate` (split Go/Rust commits by builder judgment, semantic prefixes kept).

### Task 5: P5 gate + docs

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md`, `docs/plans/README.md`
- Test: full gate

**Interfaces:**
- Consumes: Tasks 1–4. Produces: verified gate; status = **P5 implemented (default flipped; Go fallback retained one release)**; limitations updated (TCP authn pending for non-loopback beyond gate env, Bedrock/Google-family still provider follow-ons, effort param parsed-not-applied if still true).

- [ ] **Step 1: Run the full gate** — cargo test + clippy; `LD_PRELOAD= go vet ./internal/cmd/ ./internal/proto/`; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`. Expected: all PASS.
- [ ] **Step 2: Manual smoke (default path)** — build both binaries; UNSET `CRUSH_SUPERVISOR`; `crush run` against mock upstream (P4 Task 6 harness pattern) with a subagent tool-call script: parent delegates read subagent `ls`-check, child answers, parent final text; assert default spawn chose Rust (supervisor banner/version identity in log or /v1/version via Go client path), exit 0.
- [ ] **Step 3: Update docs** — Status P5 implemented; board row; limitations list final form.
- [ ] **Step 4: Commit** — `docs(plans): mark rust supervisor P5 implemented (default flipped)`

## Follow-ons after P5 (separate plans)

- **Providers completion:** Google (Gemini/Vertex) client, Azure, OpenAI Responses API, Bedrock (SigV4 + eventstream) in Rust; native OpenRouter/Vercel defaults.
- **Polish:** CI cargo job + migration drift check, supervisor packaging in release build, Go fixture corpus port, deflake shell/background timing tests, kill-latency parity.

## Self-Review

- **Spec coverage:** P5 phasing (dispatch/settle/shutdown, compaction/summarization/titling, e2e gate, flip+fallback) → Tasks 1–5; TCP gate from final-review I3/P2 trust decision → Task 4.
- **Step scan:** builder-owned choices named (child tool-set derivation, timer seams, summary prompt port); signatures pinned at boundaries (tool name/params, grace constants, env keys).
- **Type consistency:** `subagent` tool name matches P4 plan-set filtering; tokens reuse P3/P4 tree; summary fields reuse DB columns from P0 schema.
- **Review Focus:** cancel cascade (T1), report exactly-once (T1), grace races (T2), compact loop bound (T3), flip regressions (T4).
