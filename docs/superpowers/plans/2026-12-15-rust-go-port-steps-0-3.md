# Go→Rust Port Steps 0–3 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Move the remaining Go-owned server-adjacent surface into Rust — default auto-start (step 0), `crush.json` loading at full `Load()` parity (step 1), login/OAuth initiation (step 2), and pinentry watcher + shell `gpg` interception (step 3) — as one grouped PR with step-ordered commits, merged after #105.

**Architecture:** Rust supervisor grows a config-file owner (`config_file.rs`: discovery/parse/merge/validate/enrich/watch + atomic writes) feeding the existing snapshot consumer; login flows become supervisor endpoints reusing serve-time OAuth machinery (item 1/#110 exchanges, MCP callback receiver pattern); pinentry watcher + `gpg` interception land in the supervisor with a server-side credential cache in the socket host. Go changes are surgical: default flip + spawn-path hardening (step 0), snapshot-send retirement behind the cutover switch (step 1), thin-client `login` (step 2). TUI untouched; Windows untouched.

**Tech Stack:** Go (`internal/config`, `internal/cmd`), Rust supervisor (tokio, serde, existing reqwest/oauth_exchange/mcp callback patterns).

**Spec:** `docs/superpowers/specs/2026-12-15-rust-go-port-order-design.md` (decisions: flip default on; full `Load()` parity; login keeps Go in-process flow under go/local mode; cache server-side in socket host; one grouped PR merged after #105; TUI waits).

## Global Constraints

- One PR for steps 0–3, branched off `feat/rust-supervisor-p0-p1`, merging after #105; step-ordered commits, suite green at every step-commit.
- Wire compatibility: v1 HTTP/SSE shapes the current Go TUI/client speak are preserved; new endpoints/events additive only.
- `CRUSH_SUPERVISOR=go` fallback keeps working through every step (Go server + Go loader remain in-tree; Go-side deletions are a later cleanup, not this PR).
- `crushrc` is **not** ported: Rust ignores it (warning acceptable); JSON discovery precedence mirrors Go minus crushrc.
- No new dependencies without explicit justification recorded in the task report.
- Secrets hygiene: tokens/secrets never logged, never on SSE, redacted `Debug`; config writes atomic (mirror `internal/config/atomicwrite.go`).
- Windows excluded: step-0 flip is off-Windows only (GOOS-gated), matching `resolveSupervisorMode`.

## Review Focus

1. **Default flip regressions** — commands/flows that assumed local in-process workspace (schema/stats/login setup) must still work under client/server mode or explicit opt-outs; test each touched entry point.
2. **Malformed/conflicting config** — invalid JSON, invalid field values, both `crush.json`+`crushrc` present: loader diagnostics must be at least as clear as Go's, never a silent empty config or panic.
3. **Catalog/enrichment failure offline** — fetch timeout/failure during workspace create must fall back like Go (cached/embedded catalog), never hang create or fail it outright.
4. **Abandoned/denied login** — user closes browser, denies consent, or flow times out: pending state cleaned, `crush.json` never half-written, `--force` re-login replaces credentials cleanly.
5. **Watcher/interception false positives** — unrelated pinentry processes on the machine, and `gpg` shim argv/exit-code passthrough (signing scripts, cancel=2) must not break plain `gpg` behavior when interception conditions don't hold.

---

### Task 1 (step 0): Default client/server mode on + spawn-path hardening

**Files:**
- Modify: `internal/config/config.go` (`GetClientServer` default semantics), `internal/cmd/root.go` (`clientServerMode`, `setupWorkspace`, `ensureServer` paths), `internal/cmd/supervisor.go` only if spawn audit finds bypasses
- Test: `internal/config/*_test.go`, `internal/cmd/*_test.go` (existing mode/spawn tests + new rows)

**Interfaces:**
- Consumes: `resolveSupervisorMode` (unset→rust off Windows), `ensureServer`/`spawnAndWaitReady`/`serverSpawnTarget` as-is.
- Produces: unset config ⇒ client/server on off-Windows; explicit `client_server:false` ⇒ local; `CRUSH_CLIENT_SERVER` env still wins both ways; `CRUSH_SUPERVISOR=go` auto-starts Go server in client/server mode.

- [ ] **Step 1: Inventory + failing tests.** Audit every client entry needing a server (TUI launch, `run`, `login` workspace setup, others calling `setupWorkspace`/`connectToServer`) for `ensureServer` bypasses or hardcoded Go spawns. Tests: default (unset) ⇒ client/server on non-Windows; explicit false ⇒ local; env true/false overrides; go-mode spawn target unchanged; stale-server restart respects selected mode.
- [ ] **Step 2: Run to verify failure.** `go test ./internal/config ./internal/cmd` (new test names) — Expected: FAIL on default rows (default is off today).
- [ ] **Step 3: Implement** the default flip (GOOS-gated) + audit fixes. Keep local mode fully functional as opt-out.
- [ ] **Step 4: Run tests.** Targeted Go tests + `go test ./internal/cmd ./internal/config` full for touched packages.
- [ ] **Step 5: Commit** — `feat: default client/server mode on (auto-start Rust server)`.

### Task 2 (step 1a): Rust `crush.json` loader core — discovery, parse, merge, validate, defaults, atomic write, cutover

**Files:**
- Create: `supervisor/src/config_file.rs` (discovery per Go precedence minus crushrc, serde parse into existing snapshot types, merge, validation calls, `setDefaults` pure parts, atomic write mirroring `atomicwrite.go`)
- Modify: `supervisor/src/config_sync.rs` (accept file-loaded config as source), `supervisor/src/server.rs` + workspace-create path (load on create; cutover switch builder-pins form — env/flag — defaulting to file-load when enabled, snapshot path retained during transition), `internal/cmd/root.go:628` snapshot-send gated by the same switch state (Go stops sending when Rust file-loads)
- Test: `supervisor/src/config_file.rs` unit tests + `supervisor/tests/e2e_wire.rs` or config tests

**Interfaces:**
- Consumes: snapshot `Value` shape from `config_sync.rs`; Go oracles `internal/config/load.go` (`Load`, discovery/`configPaths`, validators, `atomicwrite.go`).
- Produces: `config_file::load_workspace_config(working_dir, data_dir) -> Result<Value, ConfigError>` (builder pins exact signature), `config_file::write_config_field(path, dotted_key, value)` atomic; loader diagnostics as typed errors.

- [ ] **Step 1: Inventory + failing tests.** Pin Go discovery precedence (global/user/project, `.crush.json`>`crush.json`, dir-chain stop rules), merge order, validator inventory (which gate load vs warn), `setDefaults` pure fields. Tests: precedence rows; malformed JSON diagnostics; invalid hook/prompt/coreutils/keybinding values rejected with Go-parity messages where pinned; defaults filled; atomic write leaves no partial file on failure (fault-injected writer); crushrc-only dir ⇒ defaults + warning, no crash.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml config_file` — Expected: FAIL (no loader).
- [ ] **Step 3: Implement** loader core + cutover switch (snapshot path still works when switch off).
- [ ] **Step 4: Run tests.** Targeted + full lib suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): Rust crush.json loader (discovery, validation, defaults)`.

### Task 3 (step 1b): `Load()` enrichment parity + file watching

**Files:**
- Modify: `supervisor/src/config_file.rs`, `supervisor/src/provider.rs` (catalog/configure consumption points builder inventories), supervisor workspace lifecycle (watch task start/stop with workspace)
- Test: loader enrichment tests + watch/reload tests (temp dirs, following existing test patterns)

**Interfaces:**
- Consumes: Task 2 loader output; Go oracles `load.go` catalog fetch/cache (`provider.go` catwalk), `configureProviders`, model-selection resolution, `SetupAgents`, `agentwatch.go` reload semantics.
- Produces: enriched config observably equivalent to Go `Load` for same files+env (builder pins equivalence test fixtures); config-change reloads apply to live workspace without restart (errors on invalid edit keep last-good config, mirroring Go watch behavior builder pins).

- [ ] **Step 1: Failing tests first.** Equivalence rows vs Go-pinned expectations: catalog cache hit/miss/offline-fallback (no network in tests — fixture cache files), shell-var resolution in keys/headers/endpoints (`$VAR`/`${VAR:?}` errors mirror Go resolver at builder pin), credential filtering, custom-provider discovery failure tolerance, model-resolution fallback persistence, agents setup, watch: valid edit reloads, invalid edit keeps last-good + surfacesGo-parity error state.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** enrichment + watch (mechanism builder-pins: mtime poll task vs notify-style watcher without new deps — polling preferred under no-new-deps unless justified).
- [ ] **Step 4: Run tests** targeted + full suite + clippy; Go snapshot-send now off by default (switch default flip in this task, Go side gated).
- [ ] **Step 5: Commit** — `feat(supervisor): config Load() enrichment parity + file watching`.

### Task 4 (step 2): Login initiation endpoints + Go thin client

**Files:**
- Modify: `supervisor/src/server.rs` (initiation endpoints; builder pins paths/shapes against `login.go` flows), `supervisor/src/oauth_exchange.rs` + new `supervisor/src/login_flow.rs` (device/browser flows; reuse MCP callback receiver pattern from `mcp.rs`), `supervisor/src/config_file.rs` (persist via Task 2 writer)
- Modify (Go): `internal/cmd/login.go` — thin client when Rust server selected (call endpoint, mirror URL/code/status, honor `--force`); in-process Go flow retained for go/local mode (spec ruling)
- Test: Rust endpoint/flow tests with loopback mocks (provider authorize/token endpoints) + Go cmd tests for mode branching

**Interfaces:**
- Consumes: serve-time exchanges (item 1 provider-key endpoints, #110 copilot mint), Task 2 atomic writer; Go oracles `internal/cmd/login.go`, `internal/login/`, `internal/oauth/{copilot,openai,grok,callback}`.
- Produces: per-provider initiation endpoints (builder pins request/response + progress surface); persisted `crush.json` fields byte-compatible with Go login writes (fallback server reads them).

- [ ] **Step 1: Inventory + failing tests.** Pin each flow: copilot (device code), openai (browser callback), grok (OAuth), hyper disposition (**explicit**: builder pins — recommended: no-arg default maps to copied Go behavior or a clear unsupported error, recorded in report). Tests: full flow per provider against mocks (URL/code surfaced, callback completes, token persisted, subsequent serve-time use works), denied/timeout/abandon cleans pending + file untouched, `--force` replaces, go/local mode still uses in-process Go flow (Go test), concurrent initiation same provider ⇒ single-flight error.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** endpoints + flows + Go thin-client branching.
- [ ] **Step 4: Run tests** targeted Rust+Go + full suites + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): login initiation endpoints; Go login thin client in Rust mode`.

### Task 5 (step 3a): Pinentry terminal watcher in Rust

**Files:**
- Create: `supervisor/src/pinentry_watcher.rs` (/proc poller + dialog/closing/touch state machine ported from `internal/pinentry/pinentry.go` + `proc.go` flavor detection)
- Modify: `supervisor/src/proto.rs` (watcher `Event{active, touch_pending, ctrl_l_redraw}` wire type per Go), `supervisor/src/supervisor.rs`/`server.rs` (start/stop gating with shell activity, SSE publish via broker)
- Test: in-crate state-machine tests (scripted process-table snapshots following Go `pinentry_test.go` rows builder inventories)

**Interfaces:**
- Consumes: broker publish (existing), shell-activity gating signals builder inventories in supervisor.
- Produces: SSE watcher events in Go shape (additive; current Go TUI may ignore — TUI waits per spec).

- [ ] **Step 1: Failing tests.** Port Go watcher test rows: dialog appears/disappears, closing-window stickiness, touch-pending derivation, ctrl-l redraw flavor flag, unrelated pinentry processes ignored (builder pins Go's matching rules), gating off when no shell/prompt activity.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** poller + state machine + publish.
- [ ] **Step 4: Run tests** targeted + full suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): pinentry terminal watcher (SSE events)`.

### Task 6 (step 3b): Shell `gpg` interception seam + server-side pinentry cache (closes #126) + docs/gate

**Files:**
- Modify: `supervisor/src/shell.rs` (interception seam builder-pins: BASH_ENV function shim vs PATH wrapper vs env-only — parity table vs `internal/shell/gpg.go` conditions), `supervisor/src/pinentry.rs` (host-side cache: consulted pre-prompt, populated on success, TTL from `pinentry_cache_timeout`, zero/negative semantics per Go), `supervisor/src/config_sync.rs` plumbing if needed
- Modify: `docs/plans/rust-execution-supervisor.md` (limitations: watcher/interception/cache residuals resolved; Go-loader/TUI leftovers enumerated)
- Test: shell spawn tests (shim passthrough: argv/exit codes incl. cancel=2, non-interception conditions fall through to plain gpg), pinentry host cache tests (hit skips prompt, expiry re-prompts, cancelled never cached)

**Interfaces:**
- Consumes: Tasks 2–3 config TTL, T2 pinentry host/relay (probe → loopback attempts → plain fallback), watcher task 5 gating.
- Produces: direct `gpg` in Rust shells prompts via integrated pinentry under Go's interception conditions; #126 observable close-out (second request within TTL ⇒ no prompt).

- [ ] **Step 1: Failing tests.** Interception condition rows vs Go `gpgHandler` (loopback availability, argv shapes that pass through untouched, status/exit mapping); cache rows (hit/expiry/cancel/forget-on-reject parity with Go `prompt.go` cache semantics).
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** seam + host cache. Relay protocol extension only if builder proves necessary (host-answer-from-cache preferred — no relay change).
- [ ] **Step 4: Docs + full gate.** Spec bullet updates; `cargo test` + clippy -D warnings + fmt + affected Go tests (flake protocol honest isolated reruns). Close #126 via PR text at push time (not in this task).
- [ ] **Step 5: Commits** — `feat(supervisor): shell gpg interception + server-side pinentry cache` + `docs(plans): steps 0-3 landed (auto-start, config loader, login, watcher/interception)`.

## Self-Review

- Spec coverage: step 0 → T1; step 1 core → T2, enrichment/watch → T3; step 2 → T4; step 3a → T5, 3b+#126 → T6. PR grouping (one PR, step commits, after #105) → Global Constraints. TUI/Windows non-goals respected (no task touches them beyond additive events).
- Review Focus mapping: flip regressions → T1 tests; malformed config → T2; offline catalog → T3; abandoned login → T4; watcher/shim false positives → T5/T6.
- Type consistency: `load_workspace_config`/`write_config_field` (T2) consumed by T3/T4 as named; watcher event shape fixed in T5 proto additions; cache semantics fixed in T6 against Go `prompt.go`.
- Proportion: six tasks for four steps; step 1 split core/enrichment because a reviewer can meaningfully reject enrichment parity while approving the loader core.
