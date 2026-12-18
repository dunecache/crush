# Full Rust Port — Design (TUI last)

**Status:** design, awaiting approval.
**Supersedes:** the "defer LSP/turtle/Hyper forever" framing in
`docs/plans/rust-execution-supervisor.md` for the port-completeness
questions only; that plan still owns per-feature status.

## Intent

Move every remaining Go-owned feature into the Rust supervisor so the
Rust server is the only implementation on every platform, then replace
the Go client. The TUI is the **last** workstream and gets its own
design effort; everything else is planned here. The Hyper provider is
**dropped**, not ported.

Why now: the server split (Rust supervisor vs. Go fallback/local mode)
is the only thing keeping two implementations alive. Closing the
remaining endpoint, platform, and provider gaps lets us delete the Go
server, the Go fallback, local in-process mode, and the Go config
loader — one server, one codebase, one set of bugs.

## Current state (measured from the tree, 2026-12-18)

The v1 API has **91 endpoints** (`internal/server/endpoints.go`). The
Rust supervisor implements **69** and adds 3 login endpoints Go does not
have (`/login/{provider}`, `/login/{provider}/code`,
`/login/{provider}/cancel`). Rust already owns, off Windows:

- workspaces/sessions/messages/history, agent init/main/run/cancel/
  background/queue/notes/summarize/shell, permissions/questions/
  pinentry/ssh, config read/set/model/provider-key/refresh-oauth,
  events SSE, MCP (tools/prompts/resources/auth/oauth/enabled/start),
  channels, filetracker, project/… partially, hooks, shell jobs,
  subagents, compaction, titling, providers (Anthropic, OpenAI-compat,
  Google AI Studio, Vertex, Azure, Responses, Bedrock InvokeModel),
  pinentry/askpass, config loading in supervisor mode.

Go still owns:

- **17 endpoints** (below).
- **The Windows server** — named pipes, Job Objects, hidden-console
  detach, process-group kills; the Rust crate is unix-only.
- **Provider/credential/MCP residuals** (below).
- **Local in-process mode**, the **`CRUSH_SUPERVISOR=go` fallback**, the
  **Go config loader** used by both, and the **CLI launcher**.
- **The TUI and Go CLI commands.**

### The 17 missing endpoints, grouped

| Area | Endpoints |
|------|-----------|
| theme | `GET /workspaces/{id}/theme`, `POST /workspaces/{id}/theme` |
| providers | `GET /workspaces/{id}/providers` |
| sessions | `POST /workspaces/{id}/sessions/{sid}/directory` |
| project | `GET …/project/needs-init`, `POST …/project/init`, `GET …/project/init-prompt` |
| git | `GET /workspaces/{id}/git/branch` |
| worktrees | `GET/POST/DELETE /workspaces/{id}/worktrees` |
| skills | `GET …/skills`, `POST …/skills/read`, `GET/POST …/skills/disabled`, `GET …/skills/enabled`, `POST …/skills/config-disabled` |

### Provider/credential/MCP residuals

- **Bedrock:** web-identity tokens (env + profile), `credential_source`,
  `source_profile`/assume-role chaining, `aws login` DPoP sessions,
  SSO refresh without an embedded client registration, aws-cn
  partition endpoints, IMDS IPv6 endpoint mode.
- **Google:** GCE metadata-server ADC; `authorized_user`
  (refresh-token) and external-account/web-identity credential JSON.
- **MCP OAuth:** cross-process refresh flock / on-disk token adoption;
  metadata-document client registration.
- **Small parity:** `question` non-interactive/subagent stripping;
  premature-`end_turn` auto-continue nudge; resume override persistence
  across supervisor restart (#120); `config/set` guardrails (deferred).

### Explicitly not port targets

- **LSP** — already removed from Go main (no `internal/lsp`); nothing
  to port.
- **turtle/jq** — not in Go main; the shell tool runs OS `bash -lc`.
- **Hyper** — dropped by decision (2026-12-18).

## Goals

- Rust implements all 91 v1 endpoints with Go-equivalent observable
  behavior (status codes, bodies, events, side effects).
- Rust supervisor runs natively on Windows with Go-equivalent socket,
  process, and lifecycle semantics.
- Rust is the only server on every platform; Go server, local mode,
  fallback, and Go config loader are deleted.
- The Go binary is reduced to a thin client until the TUI port, then
  deleted.

## Non-goals

- The TUI (separate, last workstream).
- Hyper, LSP, turtle/jq.
- BSDs (freebsd/openbsd/netbsd) and 32-bit targets (386/armv7) — retired
  from releases per the platform decision.
- Wire-protocol changes; v1 HTTP/SSE shapes stay byte-compatible with
  the current Go TUI until it is replaced.
- Re-litigating the execution-server design already shipped.

## Anti-goals

- Any commit where the app stops working (local mode must keep working
  until the collapse workstream deletes it).
- Silent degradation: a 501 must become a real implementation or a
  clear, intentional error — never a quiet stub.
- Shipping two servers as the permanent end state.

## Constraints

- **No downloads** where possible; new crates for Windows are a known
  exception to confirm per workstream (see P3 risk).
- Working app at every commit; incremental builds; no `cargo clean`.
- Windows keeps working throughout via Go local mode until P3 lands.
- Sequential SDD execution with reviews; one branch/PR per workstream,
  stacked in order.
- Offline test fixtures only.
- **Parity test strategy (call, 2026-12-18):** port the Go test scenarios
  into Rust integration tests that spawn the real binary and drive it
  over the wire (the established `supervisor/tests/*.rs` pattern). Keep
  the Go `internal/server` tests until P4 deletes the package; the Rust
  suites become the permanent regression gate after P4.
- **Platform matrix (decided, 2026-12-18):** linux, darwin, windows,
  android on amd64+arm64 only. BSDs (freebsd/openbsd/netbsd) and 32-bit
  (386/armv7) are retired from releases. P3 builds Windows on
  amd64+arm64 and keeps the existing linux/darwin/Android targets
  green; P3/P4 update `.goreleaser.yml`, README, and docs to drop the
  retired targets.

## Approaches

- **A — Parity, then Windows, then collapse, then TUI (chosen).**
  Close endpoint + provider gaps on unix first (low risk, makes Rust a
  true drop-in and lets the current TUI exercise everything); then the
  Windows supervisor; then delete local/fallback/config-loader so Rust
  is the only server everywhere; then the TUI. Each phase ships green.
- **B — Windows first.** Retires the biggest unknown earliest, but
  delays user-visible parity and is harder to verify without the Go
  server to diff against. Rejected.
- **C — Feature-slice.** Port endpoints opportunistically as the TUI
  needs them; no fixed end state, and "end-to-end" is impossible until
  the client collapses. Rejected.

## Workstreams

Each is an independent project with its own design + implementation
plan (via `writing-plans`), executed and reviewed before the next.

### P1 — Endpoint parity (unix)

Port the 17 endpoints above to the Rust router, faithful to the Go
handlers and their tests (`internal/server/{theme,git,worktree,config,
proto}.go` + `*_test.go`). Includes the `host_theme` event broadcast and
attach replay; worktree create/list/remove via `git`; `git branch`;
project init detection/prompt; skills list/read/enabled/disabled/
config-disabled; session directory update; providers listing.

Also in P1 (call, 2026-12-18): `/v1/docs/` and `/v1/docs/openapi.json`,
which Go registers outside the 91-endpoint registry and Rust currently
501s. Parity means no 501 for a documented v1 surface; the Rust router
carries the endpoint metadata needed to render them. If full OpenAPI
fidelity proves costly, the P1 plan pins the exact subset.

**Exit:** all 91 endpoints answered by Rust; ported Go tests pass
against the Rust binary through the wire; no 501 for a v1 endpoint.

**Depends on:** nothing. **Risk:** low; some endpoints need backend/DB
work (worktrees, project init) rather than pure handlers.

### P2 — Provider/credential/MCP residuals

Close the Bedrock chain residuals, Google ADC/credential types, MCP
OAuth cross-process refresh + metadata-document registration, and the
small parity items (question stripping, auto-continue nudge, resume
persistence #120, `config/set` guardrails). Hyper stays dropped.

Hyper scope (call, 2026-12-18): dropped end-to-end on the Rust side —
no inference, and removed from the providers listing, catalog
enrichment, and embedded assets (`embedded_hyper.json`). This is an
intentional divergence from Go's providers listing until P4 deletes
the Go server.

**Exit:** Go-parity tests for each credential leg and OAuth path;
documented residuals reduced to explicit non-ports.

**Depends on:** P1 (shares server test harness) but independent files.
**Risk:** medium; credential chains are fiddly and network-shaped (use
fixtures/mocks, no downloads).

### P3 — Windows supervisor

Port the unix-only runtime to Windows (amd64 + arm64): named pipes
(winio-compatible security descriptor / owner-only DACL), Job Object
assignment and kill-on-close, `CREATE_NEW_PROCESS_GROUP` +
hidden-console detach, process-tree termination, path handling, and the
unix-specific call sites currently behind `#[cfg(unix)]` (server.rs,
shell.rs, db.rs, pinentry/sshaskpass, mcp, config_file, workspace). Add
a Windows CI job and Windows release assets. Retire BSDs and 32-bit
targets from `.goreleaser.yml`, README, and docs (with P4's cleanup).

**Exit:** Rust supervisor runs on Windows amd64+arm64; parity tests
(socket, spawn, detach, idle shutdown, kill) green; packaging emits
Windows assets; release/docs no longer advertise retired targets.

**Depends on:** P1/P2 not strictly, but sequenced after. **Risk:**
highest — new platform, new crates (`windows-sys`, named-pipe support),
and the no-downloads constraint must be resolved per crate.

### P4 — Single-server collapse

Delete the Go server path, `CRUSH_SUPERVISOR=go` fallback, local
in-process mode, and the Go config loader. The Go client always
launches/connects to the Rust supervisor on every platform. Shrink the
launcher (`internal/cmd/supervisor.go`, `root.go` spawn/readiness/
stale-restart, `login.go` mode seam) to a thin client. Update
`internal/cmd/clientserverrace` and server-pinned tests.

**Exit:** `CRUSH_SUPERVISOR` is dead; no Go HTTP server; no local mode;
Go tests green on Linux/macOS/Windows.

**Depends on:** P3 (Windows has no Go server to fall back to). **Risk:**
medium; deletion is mechanical but touches many tests.

### P5 — TUI + Go CLI port (last, separate)

Replace the Go TUI and remaining CLI client commands with a Rust
client. Own design effort; out of scope here beyond sequencing. Ends
with the Go binary deleted.

**Depends on:** P4. **Risk:** high; largest single chunk, deferred by
request.

## Sequencing and dependencies

`P1 → P2 → P3 → P4 → P5`.

- P1/P2 are unix-only and can theoretically overlap; run sequentially
  under SDD to keep reviews simple.
- P3 must precede P4: Windows cannot lose the Go server until the Rust
  supervisor runs there.
- P5 is gated on P4 and gets its own brainstorming + design.

## Rollout

- No feature flag needed: each workstream lands behind the existing
  supervisor selection until P4, which removes the selection entirely.
- Docs: update `docs/plans/rust-execution-supervisor.md` status per
  workstream; this document is the program roadmap and does not
  duplicate per-feature detail.

## Left to the builder (per workstream)

- **P1:** per-endpoint fidelity from the Go handlers/tests; which need
  backend/DB work vs. pure handlers; how `host_theme` replays on attach.
- **P2:** exact credential-leg coverage and fixtures; MCP OAuth lock
  semantics; whether #120 resume persistence is in P2 or deferred.
- **P3:** named-pipe crate vs. hand-rolled; Job Object + hidden-console
  details; the no-downloads resolution for new Windows crates; CI and
  packaging wiring.
- **P4:** exact deletion order; launcher end shape; preconditions for
  deleting the Go config loader.
- **P5:** TUI framework and port scope — separate design.
