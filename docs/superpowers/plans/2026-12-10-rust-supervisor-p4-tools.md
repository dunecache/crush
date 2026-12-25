# Rust Supervisor P4 — Tools Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Wire agent tool execution into the Rust supervisor: a multi-step provider/tool loop, hooks-before-permissions gating, and native shell/read/write/edit/grep/glob/question/skill tools — so Rust-mode turns can actually act on the workspace.

**Architecture:** Supervisor step execution becomes a loop (provider step → gated dispatch → tool results fed back as transcript → next step). A `tools` module owns the registry (definitions/schemas), per-tool params and execution; a `gate` module owns PreToolUse hooks then permissions (mode/safe/danger/session grants) in that order. Providers serialize tool definitions and tool-result transcript parts; HTTP clients already accumulate tool calls behind the `tool_use` gate.

**Tech Stack:** Rust 1.99.1, tokio, existing shell/background modules (P3), serde_json; new deps allowed: `regex` (grep fallback), `glob` (glob matching) — builder may instead shell out to `rg` with a pure-Rust fallback, note choice.

**Spec:** `docs/plans/rust-execution-supervisor.md` (P4 phasing + tool matrix) · Go references: `internal/agent/coordinator.go:842-880` (tool registry), `internal/agent/tools/{shell,read,write,edit,grep,glob,question,skill,progress,safe}.go`, `internal/hooks/{hooks,runner,input}.go`, `internal/permission/permission.go`, `internal/shell/command_block.go`, `internal/agent/hooked_tool.go` (ordering).

## Global Constraints

- Dispatch order per tool call is **hooks first, then permissions** (spec/hooks contract; `hooked_tool.go`). Hook deny → tool result error with reason, command never runs. Turn-halt hook decision → run errors (terminal error, Go parity).
- Step loop: tool calls execute only behind `Finish{reason=="tool_use"}`; results append and next step's request includes prior tool calls + results (OpenAI: assistant `tool_calls` + `role:"tool"` messages; Anthropic: `tool_use`/`tool_result` blocks). Non-tool_use finish ends turn as today. Step cap mirrors Go-fantasy behavior the implementer finds; if no explicit Go cap exists, use 100 steps with a documented constant and an error terminal (`finish{error}`) on exceed.
- `ToolDispatcher` becomes async (boxed future) with a `ToolCtx { workspace_id, session_id, run_token, tool_call_id }` per call-batch; dispatch is sequential in call order, results preserve order; one call's error never blocks siblings.
- Advertise only implemented tools to providers. Descriptions/schemas ported from Go params structs (`description:` tags) and `.md.tpl` text (strip Go-template conditionals manually per tool; keep factual core).
- Permission modes: normal (prompt unless safe/allowed), yolo (never prompt, refuse dangerous via ported blocklist patterns), sysadmin (never prompt, refuse nothing). Session auto-approve flag (existing endpoint) grants without prompting for that session. Grants resolve pending requests by id; cancel while waiting → cancelled result + `permission_notification{cancelled:true}`.
- Shell tool formatter is a **separate** port of Go `tools/shell.go` `formatOutput`/`TruncateOutput` (30k width) + `Describe` variants — do not reuse the bang formatter from P3 Task 3.
- Deferred-with-error tools (advertise nothing; if model hallucinates a call, result error names it unavailable): `execute`, `search`, `lsp_*`, MCP tools/resources/prompts. LSP diagnostics notifications and filetracker/history side effects are not ported in P4 (documented).
- Tool execution cwd = session directory (workspace path, session `directory` override from P0 sessions). Relative tool paths resolve there; `workdir` param for shell honored relative to it.
- fmt+clippy clean; semantic commits. Go commands need `LD_PRELOAD=`.

## Review Focus

1. **Tool loop never terminates** — provider always returns `tool_use`; cap must error the run with exactly one terminal, not spin forever or hang. Pinned in Task 1.
2. **Hook/permission ordering inverted or bypassed** — a denied hook must stop execution even if permission would grant; yolo must refuse dangerous shell commands without prompting. Pinned in Task 2 tests (marker file must not exist).
3. **Permission prompt deadlock** — waiting on a grant nobody can answer (cancel/disconnect) must resolve cancelled, not wedge the session. Pinned in Task 2 (cancel-while-pending).
4. **Edit corrupts file on ambiguous match** — `old_string` occurring multiple times without `replaceAll` must error without writing; whitespace-fallback must not match the wrong region. Pinned in Task 4.
5. **Tool result not fed back / wrong shape** — next provider request missing tool results (or malformed for the protocol) breaks real servers silently. Pinned in Task 1 wire-shape assertions + Task 6 mock smoke.

## File Structure

```
supervisor/src/tools.rs        # NEW: ToolDef registry, param types, shell tool (Task 3), file tools (Task 4), question/skill (Task 5)
supervisor/src/gate.rs         # NEW: PreToolUse hooks runner + permission broker/decisions (Task 2)
supervisor/src/provider.rs     # MODIFY: ToolDef, ProviderRequest.tools, async ToolDispatcher + ToolCtx
supervisor/src/supervisor.rs   # MODIFY: step loop, gate wiring in dispatch, tool transcript feeding
supervisor/src/openai_provider.rs    # MODIFY: tools serialization + tool message parts
supervisor/src/anthropic_provider.rs # MODIFY: tools serialization + tool_use/tool_result blocks
supervisor/src/server.rs       # MODIFY: permissions/grant + questions answer/cancel wired to broker
supervisor/Cargo.toml          # MODIFY: regex/glob if chosen
```

### Task 1: Step loop + async dispatcher + provider tool plumbing

**Files:**
- Modify: `supervisor/src/provider.rs`, `supervisor/src/supervisor.rs`, `supervisor/src/openai_provider.rs`, `supervisor/src/anthropic_provider.rs`
- Test: unit tests in `supervisor.rs`; mock cases in `supervisor/tests/provider_http.rs`

**Interfaces:**
- Consumes: Task 8/ P2 provider trait; P3 `exec_foreground` not yet (Task 3).
- Produces:
  - `provider::ToolDef { name: String, description: String, input_schema: serde_json::Value }`; `ProviderRequest.tools: Vec<ToolDef>` (default empty).
  - Async dispatcher: `trait ToolDispatcher { fn dispatch<'a>(&'a self, ctx:&'a ToolCtx, calls:&'a [ToolCall]) -> Pin<Box<dyn Future<Output=Vec<proto::ToolResult>>+Send+'a>> }`; `ToolCtx { workspace_id: String, session_id: String, run_token: CancellationToken }` (per-call tool_call_id added by supervisor wrapper if needed — builder decides shape, keep tests compiling).
  - Supervisor step loop: current single-step body becomes loop iteration: build request (transcript incl. earlier steps' tool calls/results as assistant/tool messages) → stream (existing retry loop per step) → on `tool_use` finish dispatch (if dispatcher present; if none, keep P1 behavior: end turn) → append `ToolResult`s to assistant message + persist → next step. Assistant message per step or single accumulating message: mirror Go (one assistant message per step is fantasy shape — builder reads current code and chooses the least-disruptive shape that keeps one RunComplete and correct transcript; document choice).
  - Clients: serialize `tools` when non-empty (OpenAI `tools:[{type:"function",function:{name,description,parameters}}]`; Anthropic `tools:[{name,description,input_schema}]`); transcript conversion includes tool calls + results: OpenAI assistant `tool_calls:[{id,type:"function",function:{name,arguments}}]` + `{role:"tool",tool_call_id,content}`; Anthropic assistant `tool_use` blocks + user `tool_result` blocks (`tool_use_id`, content text, `is_error`).
  - Step cap constant `MAX_STEPS` (mirroring Go if found, else 100, documented).

- [ ] **Step 1: Write failing tests** — two-step stub provider: step1 emits ToolCall(shell)+Finish(tool_use), recording dispatcher returns `ToolResult{content:"ran"}`; assert provider's step-2 request contains the tool result (recording provider captures ProviderRequest.messages), final text from step2, exactly one RunComplete, transcript persisted has both tool call and result parts. Cap: provider always tool_use → run ends with error terminal after cap (patch cap small in test via const override seam if builder adds one), provider call count == cap. Client wire shapes: mock captures request JSON asserting `tools` array shape per protocol and tool_result message/block in step-2 request.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml tool_loop`. Expected: FAIL.
- [ ] **Step 3: Implement** loop + trait change + client serialization; update CountingDispatcher test double to async.
- [ ] **Step 4: Run tests** — full suite PASS (adapt existing single-step tests minimally — behavior preserved when no tool_use).
- [ ] **Step 5: Commit** — `feat(supervisor): multi-step tool loop with async dispatcher and provider tool plumbing`

### Task 2: Hooks + permissions gate

**Files:**
- Create: `supervisor/src/gate.rs`
- Modify: `supervisor/src/supervisor.rs` (dispatch goes through gate), `supervisor/src/server.rs` (grant/mode/answer endpoints to broker), `supervisor/src/broker.rs`/`events.rs` if payload types missing (`permission_request`, `permission_notification`, `permission_mode_changed`, `question_batch_request` — verify against Go `pubsub/events.go` table)
- Test: unit tests in `gate.rs`; e2e in `supervisor/tests/e2e_wire.rs`

**Interfaces:**
- Consumes: snapshot `hooks` map (top-level `hooks: {event: [{command,...}]}` per `config.go:1011` — HookConfig fields from `internal/hooks/runner.go`); `proto::{PermissionRequest, PermissionNotification, CreatePermissionRequest}`; broker publish (session-scoped delivery exists); P3 shell core for hook command execution (in-process `Shell::exec_stream` with stdin payload — extend shell core with optional stdin bytes if absent).
- Produces:
  - `gate::HookRunner` — `run_pre_tool_use(&self, session_id, tool_name, tool_call_id, tool_input: Value, cwd, token) -> HookOutcome::{Allow, Deny(String), Halt(String)}`: executes snapshot `PreToolUse` hooks sequentially in config order; payload JSON on stdin per `internal/hooks/input.go` (implementer reads exact fields + env vars); parse stdout Crush format `{decision:"allow"|"deny", reason}` (Claude-compat formats only if trivially mappable — note scope); per-hook timeout from HookConfig (default per runner.go); hook exec failure/timeout → Deny with reason (Go: errors deny? implementer mirrors runner semantics and pins chosen behavior).
  - `gate::PermissionBroker` — modes from workspace `permission_mode` (create payload) + `POST .../permissions/mode` updates + `permission_mode_changed` event; `async fn check(&self, req: PermissionCheckReq, token) -> GateDecision::{Allow, Deny(String), Cancelled}` where `PermissionCheckReq { session_id, tool_call_id, tool_name, description, action, params: Value, path: String, danger: String, safe: bool, dangerous: bool }`. Logic: sysadmin→Allow; yolo→dangerous?Deny(yolo message):Allow; normal→safe||session_auto_approve||session_grant(key)→Allow else publish `permission_request` (must-deliver NOT required; pending map retained) + await oneshot raced vs token (cancel→publish notification cancelled→Cancelled); `resolve(id, granted, denied)` for grant endpoint; session grants keyed `(session_id, tool_name, path_or_program)` recorded on grant-with-session-scope if proto carries it (implementer reads grant handler shape).
  - Supervisor dispatch: for each call in order: hooks → permission check (params/danger computed by tool's check fn from Task 3+ registry — for Task 2, gate receives req built by dispatcher wrapper with tool-provided metadata; shell dangerous/safe classification lands with Task 3's shell check fn, file tools Task 4) → denied/cancelled becomes `ToolResult{is_error:true, content: reason}` without executing.

- [ ] **Step 1: Write failing tests** — hooks: snapshot with PreToolUse hook `cat >/dev/null; echo '{"decision":"deny","reason":"nope"}'` → shell-class call denied, marker file absent, result contains "nope"; allow hook → proceeds to permission (sysadmin mode). Permissions e2e (normal mode): unsafe shell-ish check req (use test tool call via dispatcher harness) → SSE/HTTP captures `permission_request`; POST grant → executes; deny path → error result no exec; cancel-while-pending → cancelled notification + error result, prompt resolution freed; yolo dangerous (dangerous=true) → Deny without any request published; session auto-approve → no request published.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml gate::`. Expected: FAIL.
- [ ] **Step 3: Implement** gate.rs + endpoint wiring (`POST /v1/workspaces/{id}/permissions/grant|mode` — verify existing P0 routes/handlers and connect to broker instead of stubs).
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): PreToolUse hooks and permission broker gating tool calls`

### Task 3: Shell tool

**Files:**
- Create: `supervisor/src/tools.rs` (registry + shell tool)
- Modify: `supervisor/src/supervisor.rs` (production dispatcher = tools registry), `supervisor/src/provider.rs` (registry feeds ToolDefs — builder wires `Supervisor` to supply defs per run; stub provider ignores)
- Test: unit tests in `tools.rs`; e2e in `e2e_wire.rs`

**Interfaces:**
- Consumes: Task 1 loop/dispatcher, Task 2 gate (`dangerous`/`safe` classification inputs), P3 `exec_foreground` + manager; Go `tools/shell.go` (params:27-33, execute flow, `formatOutput`/`TruncateOutput`/`Describe` ~490-560, `ShellResponseMetadata`), `tools/safe.go` (safe list), `shell/command_block.go` (danger patterns).
- Produces: registry entry `shell` with schema from Go params (`description`/`command` required; `workdir`, `background`, `timeout` optional) and description from `shell.md.tpl` core text. Execution: parse params (invalid → error result naming field); permission classification: safe = ported safe-list match on first program/token (implementer mirrors `safe.go` table), dangerous = ported blocklist match; `background=true` → manager start + 1s fast-fail wait (done→sync result + remove; running→Backgrounded text `"Background shell started with ID: %s..."` parity); else foreground runner (auto_background_after = `timeout` param or 60s). Output via **new tool formatter** porting Go tool `formatOutput` (combine stdout/stderr via `Describe` variants incl. interrupted/error/exit-code lines) + `TruncateOutput` 30k-width truncation; empty output → Go `ShellNoOutput` text. Metadata JSON `{start_time,end_time,output,description,background,shell_id?,working_directory}` in `ToolResult.metadata`. Workdir param relative→session dir.

- [ ] **Step 1: Write failing tests** — dispatcher-level: `echo hi` → result contains hi + cwd suffix per Go shape, metadata parses; exit 3 → result contains exit-code describe text; empty output → ShellNoOutput; background=true `sleep 2` → returns <1.5s with shell_id, later manager output readable; timeout=1 `sleep 3` → Backgrounded; oversized output truncated ~30k with marker; dangerous in yolo denied (gate integration), safe `ls` in normal mode no prompt (broker captures no request).
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml shell_tool`. Expected: FAIL.
- [ ] **Step 3: Implement** registry + shell tool + formatter port; wire production dispatcher (replace None with registry dispatcher honoring gate); ProviderRequest.tools populated from registry each run.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): shell tool with Go output formatting and background support`

### Task 4: File tools (read/write/edit/grep/glob)

**Files:**
- Modify: `supervisor/src/tools.rs` (add tools + registry entries)
- Test: unit tests in `tools.rs`

**Interfaces:**
- Consumes: Task 2 gate check hooks (per-tool permission classification: implementer mirrors each Go tool's permission params + when it prompts — read/write/edit prompt rules from Go tools; read outside workspace prompts, inside allowed per Go `read.go` logic); Go params: read{path,offset?,limit?=200}, write{path,content}, edit{path,oldString,newString,replaceAll?}, grep{pattern,path?,include?,literal?,caseSensitive?,limit?=100}, glob{pattern,path?,hidden?,limit?=100}.
- Produces: tools `read` (line-numbered output per Go format — implementer reads `read.go` rendering; offset 0-based, limit lines; dir path → listing error/result per Go), `write` (create parent dirs if Go does — verify; metadata diff/additions/removals computed simply), `edit` (exact replace; not-found/multi-match errors; whitespace-trim fallback ported bounded from `edit_whitespace.go`; metadata additions/removals), `grep` (rg subprocess `--json` if `rg` on PATH else walk+regex fallback; `.git` skipped; binary files skipped; output `path:line:content` capped by limit), `glob` (walk from path, pattern match incl `**`, hidden=false skips dotfiles/dirs, sorted, limit). All errors → `ToolResult{is_error:true, content: <message>}` mirroring Go error texts where pinned.

- [ ] **Step 1: Write failing tests** — read: offset/limit slice + line numbers, missing file error, dir path behavior. write→read roundtrip + overwrite. edit: single replace, replaceAll, not-found error (file unchanged), multi-match error, whitespace-variant fallback replaces correct block. grep: literal vs regex, caseSensitive false, include filter, limit cap, nested dirs, .git skipped. glob: `**/*.rs` recursion, hidden skip/include, limit.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml file_tools`. Expected: FAIL.
- [ ] **Step 3: Implement** tools + registry entries + permission classifications (inside/outside workspace root: prompt outside for read/write/edit per Go).
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): read/write/edit/grep/glob tools`

### Task 5: Question + skill tools

**Files:**
- Modify: `supervisor/src/tools.rs`, `supervisor/src/server.rs` (questions answer/cancel → broker), `supervisor/src/gate.rs` or new `supervisor/src/prompts.rs` (question broker — builder places pending-question map beside permission broker), `supervisor/src/events.rs` if payload types missing (`question_batch_request`, `question_batch_notification`)
- Test: unit + e2e in `e2e_wire.rs`

**Interfaces:**
- Consumes: `proto::{QuestionRequest, QuestionItem, QuestionAnswer}` shapes (Task 3 types; verify against `internal/proto/proto.go` question section); workspace snapshot `skills` (SkillState{name,path,state,error}) + `options.disabled_skills`; Go `tools/question.go` + `question` service semantics (batch ask, answer map, cancel error text).
- Produces: `question` tool: validate params (≥1 question, options rules per Go — implementer mirrors validation errors); publish `question_batch_request` (session-scoped delivery) with id; await answer oneshot raced vs run token; answer → result text = JSON/object rendering per Go tool result format (implementer reads); cancel → error result "cancelled" shape per Go. `skill` tool: lookup by id in snapshot skills (skip state==disabled or name in disabled_skills), read skill file at state path (dir→`SKILL.md` inside, file→itself; implementer verifies `internal/skills` layout), result = content + metadata `{name, directory}`; unknown id → error listing available skill names.
- Endpoints: `POST .../questions/answer` resolves pending by batch id (body per proto); `POST .../questions/cancel` resolves cancelled. Unknown id → 404-ish error per Go handler (implementer checks `server/proto.go` question handlers).

- [ ] **Step 1: Write failing tests** — question e2e in-process: dispatch question tool → capture SSE request (session-scoped to viewing client) → POST answer → tool result contains chosen answer; cancel path: cancel run token while pending → error result, pending freed, second question works after. Skill: temp skill dir fixture (`SKILL.md` content) in snapshot → result contains content + metadata name/dir; unknown id error lists available; disabled skill (state) not found.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml question_tool`. Expected: FAIL.
- [ ] **Step 3: Implement** per interfaces; verify payload-type table rows against `internal/pubsub/events.go`.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): question and skill tools with answer broker`

### Task 6: P4 parity gate + docs + smoke

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md`, `docs/plans/README.md`
- Test: full gate + mock-upstream smoke

**Interfaces:**
- Consumes: Tasks 1–5. Produces: gate evidence; honest status.

- [ ] **Step 1: Run the full gate** — `cargo test --manifest-path supervisor/Cargo.toml`; `cargo clippy --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`. Expected: all PASS.
- [ ] **Step 2: Manual smoke** — mock OpenAI upstream (python): first response emits `tool_calls` shell `echo tools-work`, recording second request asserts tool result fed back, responds final text. Run `crush run` (sysadmin permission mode via create payload to avoid prompt deadlock in smoke; note it) with `CRUSH_SUPERVISOR=rust`, stub OFF, provider→mock; assert marker file/side effect from shell ran, stdout final text once, exit 0.
- [ ] **Step 3: Update docs** — Status P4 implemented; limitations: execute/search/LSP/MCP deferred-with-error, no LSP diagnostics/filetracker/history side effects, skill snapshot staleness (creation-time), edit whitespace fallback bounded port.
- [ ] **Step 4: Commit** — `docs(plans): mark rust supervisor P4 implemented` (+ fix commits first if gate defects).

## Follow-ons (unchanged)

- **P5 — Subagents/lifecycle + default flip** (incl. TCP authn gate, compaction/titling, grace timers). Provider follow-ons (Google-family, Responses API, Bedrock) remain additive `Provider` impls.

## Self-Review

- **Spec coverage:** P4 phasing (native shell/read/write/edit/grep/glob/question/skill; deferred execute/search/LSP/MCP) → Tasks 3–5; hooks-before-permissions → Task 2; step-loop/tool plumbing → Task 1; gate → Task 6.
- **Step scan:** signatures pinned at boundaries (async dispatcher + ToolCtx Task 1→3–5; gate decisions Task 2→dispatch; registry entries accumulate per task). No bodies dictated.
- **Type consistency:** `ToolDef`/`ToolCtx`/`ForegroundOutcome` (P3) reused unchanged; permission req fields mirror proto names.
- **Review Focus:** loop cap (T1), ordering/yolo (T2), prompt deadlock (T2), edit ambiguity (T4), tool-result wire shape (T1+T6).
