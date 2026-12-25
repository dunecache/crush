# Execute Tool (Rust Code Mode) — Design

Status: Draft for approval. Issue: dunecache/crush#113.
Spec authority for scope/status: `docs/plans/rust-execution-supervisor.md`.

## Intent and why

The Rust supervisor can run tools, but every tool call costs a full model
round-trip. Go's `execute` tool lets the model write one short JavaScript
program that calls several tools itself (filtering/joining in code) and
returns only the processed result — one round-trip instead of many, and
intermediate tool output never enters the transcript. This is the last
deferred tool in the supervisor's tool surface (`execute`/`search`/MCP
remain deferred-with-error; search and MCP have their own issues).

## Goals

- `execute` tool advertised with the Go-parity schema (`{code}`) and
  description (`internal/agent/tools/execute.md`).
- JS runs in a real embedded engine (**rquickjs**, QuickJS-NG bindings —
  chosen over Boa for spec completeness; see Approaches) with exactly two
  globals beyond JS builtins: `console` (log/info/warn/error/debug),
  `fetch`, and the `tools` catalog. No imports, no filesystem, no timers.
- Catalog calls go through the **same** gate as direct calls
  (PreToolUse hooks → permissions → dispatch, fail-closed when a tool has
  no permission check), in call order, with errors thrown as JS errors.
- Output semantics mirror Go `codemode`: console lines + formatted return
  value, 100KB cap with marker, `(no output)` when empty (tool layer),
  metadata `{toolCalls, files}` collected for the UI.
- Limits enforced: 30s default timeout (whole execution incl. tool/fetch
  time), 1MiB per fetch response, interruptible by run-token cancel.
- Parity tests ported from Go `codemode` suites (`runtime_test.go`,
  `fetch_test.go`) adapted to mock Rust-side fetches/tools.

## Non-goals / anti-goals

- No turtle coreutils port: inside Code Mode, `tools.shell(...)` invokes
  our existing shell tool (real `bash -lc`, P3 accepted deviation). Turtle
  was Go's in-process shell execution mode; Code Mode parity does not
  depend on it.
- No shared/long-lived JS runtime: fresh engine per Execute call (Go
  parity), no cross-call state.
- No JS-side async tool execution: Go calls are synchronous under the hood
  (`await` on non-promises yields the value); we mirror that rather than
  inventing promise-based tool APIs.
- Anti-goal: a sandbox escape. JS must not gain filesystem, process, or
  network access except through the catalog and the capped `fetch`.
  Any engine-exposed host object beyond `console`/`fetch`/`tools` is a
  failure even if tests pass.

## Constraints from the current codebase

- Go semantics (`internal/codemode/{codemode,runtime}.go`): program is
  compiled first as a concise async expression
  (`(async () => (<expr>))()` with trailing `;` trimmed), falling back to
  a block body (`(async () => { <code> })()`); compile error text
  `codemode: compile: …`. Returned promise must settle (rejected →
  `codemode: unhandled rejection: <valueText>`; pending →
  `codemode: program did not settle`). Tool/fetch errors throw Go errors
  into JS (`throwError`). Console args: strings verbatim, others JSON
  marshaled (`formatConsoleArg`). Result formatting: objects JSON-indent
  2-space, strings verbatim, null/undefined → empty (`formatResult`).
  Join console+result with `\n` when both present (`joinOutput`).
  Truncation: byte cap minus marker `\n\n[output truncated]`, trimmed to
  valid UTF-8.
- Fetch surface (`runFetch`): `fetch(url|{url|href}, {method, headers,
  body})`; response object `{ok, status, statusText, url, redirected,
  headers, text(), json()}` — note `text()`/`json()` are *synchronous*
  functions returning already-read values (body pre-read, capped
  `MaxResponseBytes+1` with `…\n\n[response truncated]` marker appended
  to text). Errors throw with the underlying error text.
- Catalog (`execute_catalog.go`): flat `tools.<name>(args)` calls;
  args marshaled to JSON as the tool input; response content returned as
  the JS call result; `IsError`/error → thrown JS error carrying the
  output text; metadata JSON parsed for `files` extraction
  (`filesFromMetadata`: string or `[]string` under `files` key —
  implementer reads exact helper). Exclusions:
  `execute`, `subagent`, `question`.
- Supervisor integration points that exist today: `ToolRegistry`
  dispatch (async, gated in `gated_dispatch` before per-tool executors),
  `ToolCtx {workspace_id, session_id, run_token, session_dir,
  is_subagent}`, broker/event publishing, `PermissionBroker`/
  `HookRunner` in `gate.rs`, transport reqwest client for fetch.
- rquickjs specifics (builder verifies against crate docs/xenon examples):
  `Runtime::new()`, `Context::full()` or custom with only our globals
  (`Context::custom` + explicit globals to keep the surface minimal —
  default context enables no host modules beyond JS builtins, which we
  expose only `console`/`fetch`/`tools` on top of). Async programs:
  `runtime.execute_promise` / `FutureExt::into_future` so microtask/
  promise machinery drains; unhandled rejections must surface as errors,
  not panics (rquickjs can panic on unhandled rejection in some
  configurations — builder must configure/pin behavior with a test).
  Interrupt: `runtime.set_interrupt_handler(Some(Box::new(move ||
  deadline/token check)))` polled by the engine loop.
- Build impact: `rquickjs-sys` compiles bundled QuickJS C via `cc`.
  GH ubuntu/macos runners have a C toolchain; the aarch64-linux cross
  embed build already installs `gcc-aarch64-linux-gnu` for rusqlite's
  bundled SQLite, so the same toolchain covers it. Binary size grows
  ~1–2MB. Windows supervisor remains disabled (no embed leg), so no
  MSVC QuickJS build is needed for release — but `cargo test` on
  Windows dev machines would need `cc` (documented, acceptable).

## Approaches considered

1. **rquickjs in-process (chosen by approver).** Real QuickJS engine on a
   dedicated thread per Execute (rquickjs is `!Send` per-runtime in
   practice — one runtime owned by the executing thread). Catalog/fetch
   calls bridge synchronously from the JS thread into tokio via channels
   to an async worker that runs the existing gated dispatch / reqwest
   fetch and replies. Most spec-complete JS; C build cost accepted.
2. **Boa (pure Rust).** No C deps, easiest builds. Rejected by approver
   choice and by spec-completeness risk: Code Mode programs from models
   lean on modern JS (optional chaining, classes, generators); Boa gaps
   would surface as opaque compile errors mid-session. (Kept as fallback
   if rquickjs build-integration proves painful on some target.)
3. **Node/deno subprocess.** Rejected: not sandboxed by default (full
   host access unless painstakingly restricted), not guaranteed present,
   process-spawn latency per call.

## Design

### Engine lifecycle (per Execute call)

- `execute` tool executor (in `tools.rs` registry): parse params
  (`code` required, non-empty after trim → error text `code is required`
  parity), then spawn the JS thread (`std::thread` or `spawn_blocking`
  with a current-thread runtime created *inside* the thread so the
  `!Send` runtime never crosses threads).
- Inside the thread: build `Runtime` + `Context` with a memory limit if
  the crate exposes one (builder verifies; else rely on timeout +
  interrupt handler), install `console`, `fetch`, `tools` globals only.
  Set interrupt handler closing over an `Arc<AtomicBool>` flipped by a
  watcher when (a) the 30s deadline passes or (b) the run token cancels.
  The async side awaits the thread's completion channel raced against
  the same deadline/token so a wedged engine cannot outlive the call
  (thread is detached on timeout; its bridge calls will fail-fast because
  the async side is gone — replies go nowhere, engine then errors).
- Compile concise-expression variant first, block variant second (exact
  Go `compileProgram` logic incl. trailing-semicolon trim). Execute as
  promise; drain to settlement; map outcomes:
  fulfilled → value; rejected/pending → Go-parity error texts
  (`codemode: unhandled rejection: …` / `codemode: program did not settle`);
  thrown JS errors → `codemode: <err>`; interrupt → 
  `codemode: execution stopped: <ctx err>` when the run token/deadline
  fired (Go wraps `ctx.Err()`), else `codemode: execution interrupted: …`.
  Error results are tool error results (text), never run-terminal errors.

### Catalog bridge (the core seam)

- Catalog built per Execute from the registry's advertised tools minus
  exclusions (`execute`, `subagent`, `question`), names flat under
  `tools.<name>`. Tool *descriptions* available to JS? Go exposes only
  callables (descriptions live in the tool's own prompt text); mirror:
  functions only, no metadata objects (builder verifies Go installs no
  description props — `installTools` sets plain functions).
- Each JS call: convert JS args → JSON object (Go `exportArgs`: read it
  for non-object args handling — builder mirrors: non-object/undefined
  args become `{}`? verify), send `CatalogCall{name,args}` over a sync
  channel to the tokio side; tokio side runs the **same per-call path**
  as a direct call: build `ToolCall{id: synthetic unique per execute
  invocation, name, input: args-json}`, run hooks→permission→dispatch
  (fail-closed default applies), await completion raced with run token;
  reply `Result{output, metadata, is_error, stop}`. JS thread blocks on
  reply; on reply: record `ToolCall{name,args,is_error}` + merge
  metadata/files; if error → throw JS `Error` with output text; else
  return output string as the JS call result (Go returns `res.Output`
  string — *not* parsed JSON; verify in `runTool` tail).
- **Gate stops are uncatchable (approver decision B, deliberate Go
  divergence):** hook *halt* and permission *deny-stop* outcomes set
  `stop=true` on the bridge reply; the JS thread sets the engine
  interrupt flag so execution aborts at the next engine checkpoint —
  `try/catch` in user code cannot intercept an engine interrupt. The
  async side maps the outcome to the same terminal a direct call
  produces (halt → error terminal with reason; deny-stop → stop-turn
  terminal), and the `execute` tool result itself carries the reason
  text. Plain hook deny and yolo deny remain catchable JS errors (Go
  parity). Rationale: a user denial or operator halt must end the turn
  inside `execute` exactly as it does for direct calls; a catchable
  throw would let the program swallow the stop and continue with other
  targets/tools (prompt-spam / halt evasion).
- Catalog membership is the **effective per-run tool set** (agent
  allowlists/plan filtering/`disabled_tools`, as Go catalogues
  already-filtered tools), minus exclusions — not raw registry defs.
- Deadline expiry **actively cancels** in-flight gate/tool work: the
  bridge worker runs dispatch under a deadline child token, so a
  pending permission prompt resolves cancelled (broker cancelled
  notification) and a running shell is killed via the existing token
  cascade; prompt-wait time counts toward the 30s (Go ctx parity).
- Concurrency: JS is single-threaded; calls are sequential by
  construction (Go parity). Parallel fan-out happens only if the model
  writes sequential awaits — matches Go exactly.
- Synthetic call ids: deterministic per execute (`execute-<n>` counter
  or UUID) — permission prompts for catalog calls show these ids; Go
  uses empty `fantasy.ToolCall` (name+input only, id unset). Mirror Go:
  pass empty id through the gate (permission params carry it as-is);
  our gate must tolerate empty tool_call_id for catalog calls (check
  current gate requirements during implementation; do not fabricate ids
  that would change prompt rendering vs Go).

### fetch

- Bridge like catalog: JS thread sends `{url, method, headers, body}`
  to tokio; async side executes via the shared reqwest client (transport
  client) with the run token + remaining deadline applied as reqwest
  timeout; body read capped `MaxResponseBytes+1` (1MiB default),
  truncated marker appended to text; response object built on JS thread
  from returned `{status, status_text, final_url, redirected, headers,
  text}` with synchronous `text()`/`json()` closures over the captured
  string. `json()` parse failure throws with the parse error text (Go).
  `fetchURL` accepts string or `{url}`/`{href}` object; `fetchInit`
  parses method (default GET… verify Go default when absent) / headers
  object / string body. Mirror Go helpers exactly (builder reads them).

### Output/metadata assembly (tool layer)

- Console capture: thread-local Vec<String> behind the console object;
  join with `\n`, join with formatted result per `joinOutput`.
- Truncate to `MaxOutput` (100_000) with marker, UTF-8-boundary safe.
- Empty final output → `(no output)` (tool layer, Go `execute.go`).
- Metadata JSON `{toolCalls:[{name,args,isError}], files:[deduped]}`
  camelCase keys per Go struct tags, into `ToolResult.metadata`.
  `files` extraction per `filesFromMetadata` from each catalog result's
  metadata (builder reads helper for accepted shapes).

### Cancellation & limits summary

- Deadline: 30s default (`Options.Timeout`; coordinator wiring from Go
  may override — builder checks `NewExecuteTool` call site for configured
  values and mirrors source, likely config-driven; if none, 30s const).
- Interrupt sources: deadline, run-token cancel, gate stop (both →
  AtomicBool → engine interrupt handler; bridge workers additionally
  cancel their in-flight gate/dispatch via a deadline child token, so
  prompts resolve cancelled and shells are killed rather than
  abandoned).
- Memory: if rquickjs exposes memory limit (`runtime.set_memory_limit`),
  set a generous cap (builder picks, e.g. 64MiB) and test allocation
  failure surfaces as error, not process abort.

## Testing plan

- Port Go `codemode/runtime_test.go` + `fetch_test.go` cases adapted:
  expression vs block programs, console capture/formatting, return-value
  formatting (object indent), tool call success/error-throws, metadata/
  files aggregation, rejection/pending errors, timeout interrupt,
  output truncation marker, fetch ok/text/json/redirected/headers,
  fetch truncation marker, fetch error throws.
- Supervisor-level: stub provider emits `execute` tool call whose code
  calls `tools.shell` echo + `tools.read` → result fed back next step;
  hook-deny blocks catalog shell call (marker absent); permission prompt
  for unsafe catalog shell resolves via grant; cancel during long
  `while(true){}` script → prompt cancelled terminal within bound,
  engine thread does not leak into next run; subagent/question absent
  from catalog (`tools.subagent === undefined` asserted in-script).
- Sandbox escape probes: `process`, `require`, `importScripts`,
  `globalThis` pollution attempts error or are undefined; fetch to
  loopback mock only in tests.

## Cards left to the builder

- rquickjs API specifics: promise draining (`execute_promise` vs
  `into_future`), unhandled-rejection configuration, memory-limit knob,
  interrupt handler signature — verify against the crate version pinned
  in Cargo.lock and lock behavior with tests.
- `exportArgs` non-object handling and `runTool` return-value details
  (read the tail of `runtime.go` `runTool`).
- Whether `Options` values (timeout/output) are config-sourced in Go's
  coordinator wiring — mirror the source found.
- `fetchInit` defaults (method when init absent, body non-string).
- Thread spawn mechanism (`std::thread` per call vs `spawn_blocking`
  pool) — either fine if bridge deadlines hold.

## Open questions for the approver

- None blocking: engine chosen (rquickjs). Turtle non-port and
  synchronous-call semantics are stated deviations/decisions above —
  correct them here if either should change before planning.
