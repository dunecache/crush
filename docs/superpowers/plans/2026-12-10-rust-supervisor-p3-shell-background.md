# Rust Supervisor P3 — Shell + Background Jobs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Native shell execution in the Rust supervisor with Go-parity background job management: foreground runs that auto-detach or detach on request, owner-scoped bounded kills, capped/spilled output, and the direct shell-command endpoint.

**Architecture:** A `shell` module spawns real `/bin/bash -lc` children in their own process groups, streaming output into ported capped buffers. A `background` manager (port of `BackgroundShellManager`) owns job registry, detach channels, ceilings and retention. A supervisor foreground runner mirrors `tools/shell.go`'s wait loop (timer/detach/progress/cancel) and is reused by the shell-command HTTP endpoint now and the P4 shell tool later.

**Tech Stack:** Rust 1.99.1, tokio process, libc signals (Unix; non-Unix stub errors), serde_json. No new crates expected.

**Spec:** `docs/plans/rust-execution-supervisor.md` (P3 phasing; shell-first tooling decision; builder-check shell-fidelity ruling) · Go references: `internal/shell/{shell,background,capped_buffer,truncate,run,exec_unix,persist_message}.go`, `internal/agent/tools/{shell,progress}.go`, `internal/backend/agent.go:376-424` (RunShellCommand).

## Global Constraints

- Fidelity deviation (accepted): Rust executes real `/bin/bash`; Go's in-process mvdan interpreter, turtle coreutils, jq builtin, and command blocklist are **not** ported in P3. Real coreutils run. Documented limitation; `execute` tool stays deferred-with-error (P4).
- Constants ported verbatim: per-stream cap `1<<20` bytes (`maxKeptOutput`), persisted budget 2000 lines / 50KiB (`truncate.go:18-23`), spill subdir `shell-output`, pattern `output-*.log`, retention 7d, dir cap 256MiB (prune oldest, pattern-gated only), finished-job retention 250 / 8h, running ceiling `max_background_jobs` config (getter exists in `config_sync.rs`, default 50), job IDs `"%03X"` counter, kill wait 5s, progress poll 200ms, auto-background default 60s.
- Cancellation: SIGINT to process group → 5s grace → SIGKILL group (Go `exec_unix.go` escalation); a descendant holding pipes must not hang completion (reader tasks joined with timeout, then aborted).
- Owner = workspace ID string for every job started on a workspace's behalf; workspace delete/teardown calls `KillOwned` (wire into existing teardown hooks beside run-cancels); session cancel kills that session's foreground runner token (jobs already backgrounded keep running, Go parity).
- Environment: supervisor process env, then workspace stored `Env` entries appended (later wins) — Go `RunShellCommand` parity (`backend/agent.go:403`).
- Truncate-for-persist port: within budget → unchanged; else ANSI-strip, spill full plain text, return head+tail+note (`"<n> lines omitted, full output: <path>"` exact shape from `truncate.go:71-84`); spill-prune sweep runs at most once per spill dir per process for the prune preceding a write (Go `prunedDirs` semantics simplified: sweep on each spill write is acceptable if pattern-gated — builder's call, note it).
- Background endpoint contract unchanged: `200 {"moved": bool}` (never 501) via manager `RequestDetach`.
- Unix-first: `#[cfg(unix)]` real implementation; non-Unix stub returns clean error. fmt+clippy clean; semantic commits.

## Review Focus

1. **Grandchild processes survive cancel** — `bash -c 'sleep 60 & wait'` cancelled must die with the group; orphans holding pipes must not wedge completion. Pinned in Task 1.
2. **Output flood (`yes` / huge `seq`)** — retained memory stays ≤ cap while the command runs to completion/kill; spill file holds full plain text. Pinned in Tasks 1–3.
3. **Detach-vs-finish race** — detach landing as the command completes returns synchronous output and removes the job (no error, no zombie registry entry). Pinned in Task 3.
4. **`KillOwned` cross-workspace bleed** — killing workspace A's jobs must never touch B's (same command, different owners). Pinned in Task 2.
5. **Spill pruning deletes unrelated files or the just-written spill** — pattern-gated (`output-*.log` only), sweep precedes write. Pinned in Task 3 (seed junk file in spill dir, assert survives).

## File Structure

```
supervisor/src/capped_buffer.rs   # NEW: port of capped_buffer.go (head+ring, dropped, seq, tail)
supervisor/src/shell.rs           # NEW: bash process core (spawn, groups, stream, kill escalation, truncate+spill)
supervisor/src/background.rs      # NEW: BackgroundShellManager port
supervisor/src/supervisor.rs      # MODIFY: foreground runner exec_foreground(...) + progress publishes
supervisor/src/server.rs          # MODIFY: shell-command endpoint real; background endpoint wired to manager
supervisor/src/workspace.rs       # MODIFY: per-workspace manager ownership hooks (KillOwned on delete/teardown)
supervisor/tests/e2e_wire.rs      # EXTEND: shell-command e2e, spill, detach flow
```

### Task 1: Capped buffer + shell process core

**Files:**
- Create: `supervisor/src/capped_buffer.rs`, `supervisor/src/shell.rs`
- Modify: `supervisor/src/lib.rs`
- Test: unit tests in both modules

**Interfaces:**
- Consumes: `crate::supervisor::CancellationToken` (Task 8).
- Produces:
  - `capped_buffer::CappedBuffer` (port `capped_buffer.go`): `new(limit: usize)`, `write(&self, p:&[u8])`, `seq(&self)->u64` (increments per write call), `string()->String` (head+ring; dropped-separator semantics per Go `String()` — implementer reads lines 80+ for exact marker), `tail(&self, max_bytes:usize)->String`, `dropped(&self)->i64`. Thread-safe (`Arc` shared between reader tasks and manager).
  - `shell::Shell` struct: `Shell::new()`; `async fn exec_stream(&self, token:&CancellationToken, command:&str, cwd:&Path, env:&[(String,String)], stdout:Arc<CappedBuffer>, stderr:Arc<CappedBuffer>) -> ShellOutcome` where `ShellOutcome { exit_code: i32 }` (code, or 128+signo on signal, -1 unknown). Unix: `bash -lc`, `process_group(0)`, stdin null, piped stdio, two reader tasks (64KiB chunks), wait raced vs token: cancel → SIGINT group, 5s grace, SIGKILL group; after leader exit, join readers with 6s timeout then abort (WaitDelay parity). Non-Unix: returns `exit_code -1` immediately with stderr buffer containing "shell unavailable on this platform" (no panic).
  - `shell::truncate_for_persist(output:&str, spill_dir:&Path) -> String` + `shell::spill_output(plain:&str, spill_dir:&Path) -> io::Result<PathBuf>` (ports `truncate.go`: budget check 2000 lines/50KiB, ANSI strip — implement minimal CSI-stripper (Go uses charmbracelet/x/ansi; port the common ESC[...m/K/H sequences, note scope), headAndTail split, note format, `CreateTemp` equivalent `output-<rand>.log` under `<spill_dir>/shell-output`, prune sweep 7d + 256MiB oldest-first, pattern-gated).

- [ ] **Step 1: Write failing tests** — buffer: under-cap writes round-trip; over-cap (write 3× limit pattern) → `string()` len ≤ limit + marker per Go, `dropped>0`, `seq` increments per write, `tail(n)` returns last n bytes. Shell: `echo out; echo err >&2; exit 3` → buffers + exit_code 3; env var visible; cancel kills `bash -c 'sleep 30 & wait'` within ~7s and grandchild pid gone (`kill(pid,0)` ESRCH — capture via `echo $!` side channel file or `pgrep -f` unique marker sleep duration string); flood: `seq 1 200000` completes, buffer capped.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml shell:: capped_buffer::`. Expected: FAIL (modules missing).
- [ ] **Step 3: Implement** per interfaces; read Go files named above first (esp. `capped_buffer.go:80+` String/tail, `truncate.go:86-230` headAndTail/prune, `exec_unix.go` escalation).
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): shell process core with capped output and spill-to-file`

### Task 2: Background shell manager

**Files:**
- Create: `supervisor/src/background.rs`
- Modify: `supervisor/src/lib.rs`
- Test: unit tests in `background.rs` (+ `supervisor/tests/background.rs` integration if cleaner)

**Interfaces:**
- Consumes: Task 1 `Shell`/`CappedBuffer`; `CancellationToken`.
- Produces (port of `background.go`, owner = `String` workspace id):
  - `background::BackgroundShellManager` (`Arc` shared): `new()`, `start(&self, owner:&str, cwd:&Path, command:&str, description:&str, max_jobs:usize) -> Result<Arc<BackgroundShell>, String>` (prune first; ceiling error text parity: `"maximum number of running background jobs (%d) reached. Please terminate or wait for some jobs to complete"`), `get(id)->Option<Arc<BackgroundShell>>`, `list()->Vec<String>`, `remove(id)->Result<(),String>` (take without killing), `kill(id, timeout:Duration)->Result<(),String>` (cancel token; wait done/timeout; timeout error `"kill signal sent, process may still be exiting"`), `kill_all(timeout)`, `kill_owned(owner:&str, timeout)`, `register_detach(tool_call_id:&str)->CancellationToken`-equivalent detach handle (follow Go chan semantics: `request_detach(id)->bool` closes it; `unregister_detach(id)`), `prune()` internal (retention + running count).
  - `BackgroundShell`: fields via methods `id(), command(), description(), working_dir()`, `get_output() -> (String,String,bool,i32)` (stdout,stderr,done,exit_code), `get_output_tail(max)->(String,String)`, `output_seq()->u64`, `is_done()`, `done_token()->CancellationToken` (cancelled at completion), `wait_token()` for select loops. Test-only constructor/field hooks allowed behind `#[cfg(test)]` (e.g. set completed_at) to test pruning without waiting 8h.

- [ ] **Step 1: Write failing tests** — port `background_test.go` scenarios: start `sleep 0.2; echo done` → poll done, output captured, exit 0; ceiling: max_jobs=1, second start while running → Err contains "maximum number"; detach: register, request_detach true + handle fires, second request false, unregister; kill_owned isolation: two owners sleep jobs, kill_owned(A) → A done/killed, B still running then cleanup; kill stubborn: `trap '' INT TERM; sleep 30` → kill returns ≤ timeout+ε with "kill signal sent" error and job eventually SIGKILLed by escalation (assert process gone after); prune: finished job with old completed_at removed on next start, >250 finished trimmed oldest-first (seed via test hooks); tail/seq: output_seq increases while writing.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml background::`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** port; one manager per supervisor process (constructed in `Supervisor::new` or server state — builder chooses, note in report; must be reachable from server handlers + workspace teardown).
- [ ] **Step 4: Run tests** — full suite PASS; clippy clean.
- [ ] **Step 5: Commit** — `feat(supervisor): background shell manager with detach and owner-scoped kills`

### Task 3: Foreground runner + shell-command endpoint + background wiring

**Files:**
- Modify: `supervisor/src/supervisor.rs` (foreground runner), `supervisor/src/server.rs` (handlers), `supervisor/src/workspace.rs` (KillOwned hooks on delete/teardown), `supervisor/src/broker.rs` if needed (tool_progress payload type exists in events table? verify — Task 6 listed `tool_progress` payload type present in Go table; Rust events table was incomplete per ledger — add `tool_progress` payload typing if missing)
- Test: `supervisor/tests/e2e_wire.rs` (shell-command + detach flow)

**Interfaces:**
- Consumes: Tasks 1–2; `proto::{ShellCommandRequest, ShellCommandResponse, AgentBackgroundShellResponse}` (Task 3 types); `config_sync::max_background_jobs()`; broker publish.
- Produces:
  - `Supervisor::exec_foreground(&self, session_id:&str, tool_call_id:&str, command:&str, description:&str, token:&CancellationToken, auto_background_after:Duration) -> ForegroundOutcome` where `ForegroundOutcome::{ Completed{stdout,stderr,exit_code}, Backgrounded{job_id:String, detached:bool} }` — mirrors `tools/shell.go` wait loop: start via manager (owner=workspace_id), select done/timer(60s default param)/detach(token from register_detach)/token-cancel→`manager.kill` + return Cancelled error variant / 200ms progress tick publishing `tool_progress` (session-scoped, tail output). Completed → `manager.remove(id)` (stop tracking, no kill). Backgrounded → job stays in manager.
  - HTTP `POST /v1/workspaces/{id}/agent/sessions/{sid}/shell`: validate workspace (404) + non-empty command (400); run shell command in workspace path with workspace env appended; output = stdout (+stderr appended per Go `formatOutput` — implementer reads `persist_message.go`/`formatOutput` and mirrors: on exec error/nonzero include stderr section); persist via existing message persistence as user message with `ShellCommand{command, output: truncated, exit_code}` part (truncate_for_persist with spill under workspace data dir — data dir resolution from Task 9-fix `resolve_data_dir`); if `is_first_message` and session title empty → set title `"$ "+command` (Go titling via small model deferred P5 — title only, no GenerateTitle call, note); response `{output: truncated, exit_code}` 200. Client disconnect: handler drop kills run token (guard).
  - HTTP `POST .../background`: body `AgentBackgroundShellRequest{tool_call_id}` → `manager.request_detach` → `{moved: bool}` (replaces placeholder false).
  - Workspace delete/teardown: `manager.kill_owned(ws_id, 5s)` beside existing run-cancel hooks.

- [ ] **Step 1: Write failing tests** — e2e: (a) shell-command `echo hello; exit 3` → 200 `{output contains hello, exit_code:3}`, GET messages shows ShellCommand part persisted. (b) oversized: `seq 1 5000` → output contains "lines omitted" + spill path; spill file exists under `<ws data dir>/shell-output/output-*.log` and junk non-matching file in same dir survives. (c) first-message titling: session title becomes `"$ echo hello"`. (d) detach flow (in-process supervisor test): exec_foreground with `sleep 2; echo late` + threshold 60s, request_detach after 100ms → Backgrounded{detached:true}; job later completes; `get_output` has "late". (e) auto-background: threshold 150ms, `sleep 1; echo bg` → Backgrounded{detached:false} quickly (<1s), output later readable. (f) cancel foreground: token cancel mid-run → outcome Cancelled, process group dead, manager entry removed.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml shell_command`. Expected: FAIL (501 / moved:false).
- [ ] **Step 3: Implement** per interfaces; read `tools/shell.go:351-490`, `tools/progress.go`, `shell/persist_message.go`, `backend/agent.go:379-424` first.
- [ ] **Step 4: Run tests** — full suite PASS; clippy clean.
- [ ] **Step 5: Commit** — `feat(supervisor): shell-command endpoint, background detach wiring, and foreground runner`

### Task 4: P3 parity gate + docs

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (status P3 implemented), `docs/plans/README.md`
- Test: full gate

**Interfaces:**
- Consumes: Tasks 1–3. Produces: gate evidence; honest status (shell tool dispatch still P4; blocklist/turtle/execute deferred; titling-via-small-model P5).

- [ ] **Step 1: Run the full gate** — `cargo test --manifest-path supervisor/Cargo.toml`; `cargo clippy --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`. Expected: all PASS.
- [ ] **Step 2: Manual smoke** — build supervisor; temp data dir + workspace via curl on unix socket: shell-command `seq 1 3000` → truncated output + spill file on disk; shell-command `sleep 0.1; echo done` exit 0. Record commands/tails in report.
- [ ] **Step 3: Update docs** — Status P3 implemented; limitations: real-bash deviation + no blocklist/turtle (P4), title-only first-message handling (small-model titling P5), shell *tool* dispatch P4.
- [ ] **Step 4: Commit** — `docs(plans): mark rust supervisor P3 implemented` (gate-defect fixes as separate `fix(...)` commits first).

## Follow-ons (unchanged)

- **P4 — Tools** (shell tool dispatch over Task 3 runner; read/write/edit/grep/glob/question/skill; execute/search/LSP/MCP deferred-with-error), **P5 — Subagents/lifecycle + default flip**.

## Self-Review

- **Spec coverage:** P3 phasing (background lifecycle, detach, KillOwned, ceilings/retention, capped+spill, bounded kills, tail/seq) → Tasks 1–3; gate → Task 4. Shell fidelity deviation + blocklist exclusion recorded as limitations.
- **Step scan:** signatures pinned at task boundaries (CappedBuffer→Shell→Manager→exec_foreground→HTTP); tests named with concrete commands/assertions; no dictated bodies beyond Go ports.
- **Type consistency:** owner=`workspace_id: String` everywhere; `ShellOutcome.exit_code: i32`; `ForegroundOutcome` variants consumed by HTTP layer + future P4 tool.
- **Review Focus:** grandchild kill (T1), output flood (T1/T3), detach race (T3d), KillOwned isolation (T2), spill prune safety (T3b seed-junk assert).
