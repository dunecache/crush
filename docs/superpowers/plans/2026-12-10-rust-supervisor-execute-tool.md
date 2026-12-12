# Execute Tool (Rust Code Mode) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Port Go's `execute` Code Mode tool to the Rust supervisor on rquickjs: sandboxed JS with `console`/`fetch`/`tools` globals, gated catalog calls, uncatchable halt/deny-stop (decision B), Go-parity output/errors/limits.

**Architecture:** New `codemode` module owns an rquickjs runtime per Execute call on a dedicated thread; catalog/fetch bridge synchronously over channels to tokio workers (gated dispatch / shared reqwest transport). The `execute` tool registers in the P4 tool registry (effective-set filtered) and assembles Go-shaped output + metadata.

**Tech Stack:** Rust 1.99.1, `rquickjs` (features: default + `futures` if needed by builder during API verification), tokio, serde_json. Mock HTTP servers in tests.

**Spec:** `docs/superpowers/specs/2026-12-10-execute-tool-design.md` (approved decisions incl. B; Go oracle `internal/codemode/*`, `internal/agent/tools/execute*.go`).

## Global Constraints

- Fresh rquickjs runtime per Execute; globals limited to JS builtins + `console`/`fetch`/`tools`. No imports/filesystem/timers host objects.
- Program compile: concise async expression first (trailing `;` trimmed), block body fallback; errors `codemode: compile: …`.
- Limits: timeout 30s default (source from Go coordinator wiring — mirror found value), output cap 100_000 bytes + `\n\n[output truncated]` marker (UTF-8 safe), fetch response cap 1MiB + `\n\n[response truncated]`.
- Gate stops uncatchable (decision B): halt + permission deny-stop set engine interrupt; plain hook deny/yolo deny remain catchable JS errors. Deadline actively cancels in-flight gate/tool work via deadline child token (prompt-wait counts toward deadline).
- Catalog = effective per-run tool set minus exclusions (`execute`, `subagent`, `question`); sequential calls; errors throw JS Error with output text; results return output *string* (not parsed JSON).
- Synthetic catalog call ids: mirror Go (empty id through gate) unless current gate requires non-empty for prompt rendering — builder verifies and pins choice with a test.
- Secrets: fetch uses shared transport client; no credential logging; fetch errors surface Go-style texts.
- fmt+clippy clean; semantic commits. Disk near-full on dev device: incremental builds only.

## Review Focus

1. **Sandbox escape** — any host object beyond console/fetch/tools (e.g. rquickjs default globals leakage) breaks the contract even if tests pass. Probe tests for `process`/`require`/`globalThis` additions.
2. **Uncatchable stop actually uncatchable** — `try/catch` around a denied catalog call must NOT swallow halt/deny-stop (engine interrupt before next user statement). Pinned in Task 2/3 tests.
3. **Deadlock on cancel mid-bridge** — JS thread blocked on reply while tokio side is gone (run cancelled): reply races must release the thread promptly (bounded), no leaked threads per call.
4. **Unhandled rejection panics** — rquickjs must surface rejections as `codemode: unhandled rejection: …` errors, never process panic/abort.
5. **Fetch cap bypass** — response larger than cap must truncate (not buffer unbounded); `json()` on truncated text errors as Go does.

### Task 1: rquickjs engine core (console, compile, settle, interrupt)

**Files:**
- Create: `supervisor/src/codemode.rs`
- Modify: `supervisor/Cargo.toml` (rquickjs), `supervisor/src/lib.rs`
- Test: unit tests in `codemode.rs` (ported cases)

**Interfaces:**
- Consumes: nothing (standalone engine; catalog/fetch arrive Task 2 — install empty `tools` object and a `fetch` that throws "not implemented" placeholder? Better: Task 1 installs console only plus empty tools object; fetch lands Task 2 — builder structures install fns so Task 2 extends them).
- Produces:
  - `codemode::ExecuteOptions { timeout: Duration, max_output: usize, max_response_bytes: usize }` with `Default` = Go defaults (30s / 100_000 / 1MiB).
  - `codemode::Execution { output: String, tool_calls: Vec<ToolCallRecord>, files: Vec<String>, metadata: Value }` — metadata/tool_calls populated by Task 2 bridge; Task 1 fills output only.
  - `codemode::execute(code: &str, opts: &ExecuteOptions, interrupt: Arc<AtomicBool>) -> Result<Execution, String>` — synchronous API intended to run on a dedicated thread (caller spawns): builds runtime+context (custom context, globals console only + empty tools object in Task 1), sets interrupt handler from the flag, compiles concise-then-block variants, drains promise to settlement, formats result (`formatResult` port: undefined/null→"", object→JSON indent 2, string→verbatim, else Display), joins console+result, truncates with marker. Error texts Go-parity (`codemode: compile: …`, `codemode: unhandled rejection: …`, `codemode: program did not settle`, thrown → `codemode: <err>`).
  - Console capture: log/info/warn/error/debug all append `formatConsoleArg` space-joined lines (string verbatim, else JSON marshal, fallback Display; nil→"undefined").

- [ ] **Step 1: Write failing tests** — ported from Go `runtime_test.go` subsets not needing catalog/fetch: expression program returns value; block program with statements; console.log lines captured + joined with result; object result JSON-indent; undefined/null result empty; compile error text; thrown error surfaces; rejected promise → unhandled rejection error; infinite loop (`while(true){}`) interrupted via flag within bound and returns execution-stopped/interrupted error (not hang); output truncation marker at 100_000 (small MaxOutput override for speed); sandbox probes: `typeof process`, `typeof require`, `typeof Deno` all "undefined" via program output assertions.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml codemode::`. Expected: FAIL (module/dep missing; if rquickjs fetch/build fails on device, STOP BLOCKED with exact error).
- [ ] **Step 3: Implement** engine core; verify rquickjs promise-drain API against pinned crate version (lock behaviour with rejection test — must not panic).
- [ ] **Step 4: Run tests** — targeted + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): rquickjs codemode engine core`

### Task 2: Catalog + fetch bridges with uncatchable gate stops

**Files:**
- Modify: `supervisor/src/codemode.rs` (installTools/installFetch ports), `supervisor/src/supervisor.rs` (bridge worker: gated dispatch per catalog call + deadline child token), `supervisor/src/tools.rs` (dispatch-one entry reusable by bridge — refactor gated single-call path if needed)
- Test: unit tests in `codemode.rs` (fake catalog/fetch), supervisor integration tests

**Interfaces:**
- Consumes: Task 1 engine; supervisor gated dispatch (`gated_dispatch` single-call path incl. hooks/permissions/halt/stop outcomes from P4), shared reqwest transport (`transport.rs` client — builder exposes a fetch helper or builds `reqwest::Client` for codemode fetch), run token.
- Produces:
  - `codemode::CatalogTool { name: String, run: Arc<dyn Fn(Value) -> Result<CatalogResult, String> + Send + Sync> }` synchronous closure type used by the JS thread; `CatalogResult { output: String, metadata: Option<Value>, files: Vec<String>, is_error: bool, stop: bool }`.
  - Bridge: JS-thread catalog/fetch invocations send requests over `std::sync::mpsc` to a tokio task (spawned per Execute by supervisor) which runs: catalog → gate-single-call (hooks→permission→dispatch) under deadline child token; fetch → reqwest with remaining deadline. Replies via oneshot; JS thread blocks on reply recv with interrupt flag polling (recv_timeout loop checking AtomicBool so engine interrupt can also unblock it — on stop: set interrupt, drain/abandon reply).
  - Stop propagation (decision B): reply `stop=true` → JS thread sets interrupt flag → engine aborts (uncatchable); execute outcome carries `stop_reason: Option<String>` + kind (Halt/DenyStop) for supervisor terminal mapping. Plain errors → throw JS Error(output).
  - Deadline handling: worker token = run_token.child() cancelled by a watcher at deadline; gate waits therefore resolve cancelled and shells kill via existing token cascade.
  - fetch installs Go-shaped response object (ok/status/statusText/url/redirected/headers/text()/json() sync closures over captured text; `json()` parse error throws).

- [ ] **Step 1: Write failing tests** — fake catalog: tool returns output → JS receives string; error result → JS throw catchable (try/catch in program catches, continues); stop result → program aborts despite try/catch (statement after catch never runs — assert via side-effect counter/file absent); fetch against loopback mock: text()/json() sync access, truncation marker at small MaxResponseBytes, missing URL throws `fetch: missing URL`; deadline: catalog tool sleeping past deadline → execute returns stopped error within bound, in-flight fake tool observes cancel.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml codemode::`. Expected: FAIL (bridges missing).
- [ ] **Step 3: Implement** bridges + installers porting Go `installTools`/`runFetch`/`fetchURL`/`fetchInit` semantics (read `runtime.go` fully first).
- [ ] **Step 4: Run tests** — targeted + full suite.
- [ ] **Step 5: Commit** — `feat(supervisor): codemode catalog/fetch bridges with uncatchable gate stops`

### Task 3: execute tool registration + supervisor integration

**Files:**
- Modify: `supervisor/src/tools.rs` (registry: `execute` def + executor; effective-set catalog construction), `supervisor/src/supervisor.rs` (execute outcome → tool result + stop terminal mapping)
- Test: supervisor integration tests; registry tests

**Interfaces:**
- Consumes: Tasks 1–2; P4 effective tool set + gate outcomes (`PreToolUseOutcome`/halt/stop shapes).
- Produces:
  - Tool def `execute` (schema `{code: string}` required; description from `execute.md` core text — read file, strip template conditionals manually) advertised only when in effective set and engine available.
  - Executor: empty/whitespace code → error result `code is required`; runs codemode on a dedicated thread (spawn + handle awaited raced vs run token/deadline), catalog built from effective set minus exclusions with per-call gate via Task 2 bridge worker.
  - Outcome mapping: success → text result (output or `(no output)`) + metadata `{toolCalls, files}`; JS error → error result with Go text; stop → error result + supervisor stop propagation (halt → error terminal w/ reason; deny-stop → stop-turn terminal per P4 fix-round semantics); timeout/cancel → error result `codemode: execution stopped: …` (unless run token cancelled, where existing cancelled-turn handling owns the terminal).
  - `permission_check` for `execute` itself mirrors Go: the tool is gated like others (hooks run; permission check fn — builder reads Go coordinator wrap for execute specifically and mirrors: if Go treats execute as always-allow-safe like question/skill, register safe; else classify).

- [ ] **Step 1: Write failing tests** — stub provider emits execute tool call: program calls `tools.shell` echo → result text contains echo output, metadata toolCalls recorded, next provider step receives result; hook deny on catalog shell → catchable JS error visible in program output (program catches and returns marker), shell never ran; permission deny on catalog shell → program aborted uncatchably (post-catch statement never runs — marker absent), turn stops; halt hook on catalog call → error terminal with halt reason, exactly one terminal; empty code → `code is required`; catalog excludes subagent/question/execute (`typeof tools.subagent === "undefined"` asserted from program output); cancel mid-program (`while(true){}`) → cancelled promptly.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml execute_tool`. Expected: FAIL (unknown tool).
- [ ] **Step 3: Implement** per interfaces; read Go coordinator `NewExecuteTool` wiring for Options source (timeout) and mirror.
- [ ] **Step 4: Run tests** — full suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): execute tool with gated catalog and uncatchable stops`

### Task 4: Gate + docs + smoke

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (limitations: execute landed; turtle non-port repeated), `docs/plans/README.md` if applicable
- Test: full gate (below)

**Interfaces:**
- Consumes: Tasks 1–3. Produces: verified gate; smoke evidence; updated limitations (remove execute from deferred list; note Go-divergence B).

- [ ] **Step 1: Run the full gate** — `cargo test --manifest-path supervisor/Cargo.toml`; `cargo clippy --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1` (Go untouched expected). Expected: PASS (known timing flakes: rerun once with disclosure if hit).
- [ ] **Step 2: Manual smoke** — build supervisor; mock OpenAI upstream python server: first response emits execute tool call running `await tools.shell({command:"echo codemode-ok",description:"smoke"})` returning processed text; second request asserts tool result fed back; final text once, exit 0 via `crush run` (sysadmin mode to avoid prompt deadlock, noted). Deny-stop smoke: normal mode, program attempts denied write then shell fallback — assert prompt appears once and program does not continue (marker absent) — scripted via curl+supervisor API if simpler than TUI prompt driving; document method.
- [ ] **Step 3: Update docs** — spec limitations (execute removed from deferred; decision-B divergence noted); issue #113 close after push (controller does via gh).
- [ ] **Step 4: Commit** — `docs(plans): mark execute tool landed` (+ fix commits first if gate defects).

## Self-Review

- **Spec coverage:** engine core (T1), catalog/fetch bridges + B stops (T2), tool registration/integration (T3), gate/docs (T4). Turtle explicitly non-goal (design doc).
- **Step scan:** builder-owned unknowns named (rquickjs promise API, exportArgs, fetchInit defaults, Options source, synthetic-id gate tolerance) with Go-reading instructions; signatures pinned at seams.
- **Type consistency:** `Execution`/`CatalogResult`/`stop` outcome shapes consistent T1→T3.
- **Review Focus:** sandbox probes (T1), uncatchable stop (T2/T3), bridge deadlock on cancel (T2), rejection panics (T1), fetch cap (T2).
