# MCP HTTP/SSE Transports + OAuth Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** MCP servers configured with `type:"http"` (Streamable HTTP) or `type:"sse"` (legacy SSE) connect and operate through the Rust supervisor with Go parity (session ids, headers, notifications, teardown), and OAuth-enabled HTTP/SSE servers complete the authorization flow (discovery, dynamic registration, PKCE callback, token persistence/refresh) with the existing pending-auth state machine driving the UI.

**Architecture:** Refactor `mcp.rs` transport behind a minimal trait (outgoing JSON-RPC send + incoming message stream) with three impls: stdio (existing), Streamable HTTP (POST per request accepting JSON or SSE responses + standalone GET SSE stream for server-initiated messages, `Mcp-Session-Id` echo, `MCP-Protocol-Version` header, DELETE on close), SSE legacy (GET stream, endpoint event → POSTs, close cancels stream). OAuth (Task 3) layers a token source over HTTP transports: PRM/AS discovery, DCR when unregistered, PKCE callback receiver, saver into snapshot `mcp.<name>.oauth_token`, refresh-on-expiry + 401-triggered authorize mirroring `mcpoauth.Handler` semantics.

**Tech Stack:** Rust supervisor (`supervisor/src/mcp.rs`, `server.rs` auth endpoints from #115 T3, `oauth_exchange.rs` patterns), reqwest (existing), loopback mock servers in tests.

**Spec:** Issue #110 follow-on scope from `docs/plans/rust-execution-supervisor.md` MCP limitation bullet (HTTP/SSE transports + OAuth deferred) — note: distinct from GitHub Copilot #110 already closed; this plan has no GH issue number (spec bullet tracks it). Go oracles: `internal/agent/tools/mcp/init.go:814,887,955,973,1234,1684-1830` (transport construction, oauthHandler wiring, roundTripper), go-sdk `mcp/streamable.go` + `sse.go` (module cache `go-sdk@v1.8.0` client behavior: session handling, headers, DELETE), `internal/oauth/mcp/handler.go` (full flow), `internal/oauth/mcp/savingtokensource.go`.

## Global Constraints

- Session core (pending-id correlation, writer queue semantics, ping/renew, list_changed watcher, refresh close-out) shared unchanged across transports; only transport differs. Stdio behavior byte-identical (existing suites are the regression net).
- Header resolution mirrors Go `ResolvedHeaders` via existing Rust env-expansion subset (`$VAR`/`${VAR}`/`${VAR:?}`; `$(cmd)` literal — documented T1 divergence, applies to URLs/headers/auth fields).
- Streamable HTTP: POST `Accept: application/json, text/event-stream`; JSON responses feed incoming stream directly; SSE responses parse `data:` frames until the matching response id arrives (notifications interleaved feed the same incoming channel); standalone GET stream (Accept text/event-stream) feeds server notifications/requests; server-request replies POSTed back as JSON-RPC responses; `Mcp-Session-Id` captured from initialize response and echoed; `MCP-Protocol-Version` sent post-initialize (value = negotiated version from T1 handshake, builder pins Go client behavior from go-sdk source); session close sends DELETE (best-effort bounded) when session id present.
- SSE legacy: first SSE event data is the POST endpoint (relative resolved against configured endpoint); outgoing POSTs expect 202; incoming from GET stream; teardown cancels stream (no DELETE — legacy has none).
- OAuth (Task 3): discovery/PRM/DCR/PKCE/callback semantics pinned from `mcpoauth.Handler` read (builder cites): PRM at `/.well-known/oauth-protected-resource` on normalized base (path-prefix rules per handler code), AS metadata, DCR POST when no preregistered client and registration_supported, PKCE S256, state validation, redirect_uri = loopback receiver (`oauth_callback_port` config else ephemeral — builder pins from handler), code exchange form, saver writes snapshot `mcp.<name>.oauth_token` + publish, refresh via stored refresh_token (+rotated registration adoption), errors clean (no stale token presented, no hang: flights bounded by named timeout const).
- Pending-auth integration: existing manager states/endpoints from #115 T3 are the surface (NeedsAuth state, auth-url endpoint returns/starts flow, auth completion observed by tests via state transitions); non-interactive contexts still expose the URL for TUI-opened browser (builder pins Go `IsInteractive` semantics for the supervisor context and documents).
- No new dependencies (reqwest existing; loopback callback via tokio TcpListener). Secrets never logged (tokens redacted in Debug/logs like other credential paths).

## Review Focus

1. **Stdio regression by refactor** — transport trait extraction must not change stdio sequencing/cancel/teardown semantics (full mcp_mock suite is the net).
2. **SSE POST-response correlation** — notifications interleaved in POST SSE streams must not be mistaken for the response (id matching) nor dropped (list_changed must still fire).
3. **401/OAuth loops** — authorize-on-401 bounded once per request/flight; no infinite refresh/authorize loop on persistent 401; non-interactive pending state stays stable (no browser spawn attempts in supervisor).
4. **Callback receiver safety** — loopback bind only, state+code single-use, flight timeout, port conflict clean error (Go fixedPort semantics).

---

### Task 1: Streamable HTTP transport

**Files:**
- Modify: `supervisor/src/mcp.rs` (transport trait + HTTP impl + session wiring), `supervisor/src/server.rs` only if endpoint surfacing changes
- Test: `supervisor/tests/mcp_mock.rs` (HTTP mock servers) + unit tests

**Interfaces:**
- Consumes: existing session core (request/response correlation, pending map, renew, watcher), config `MCPConfig` url/headers fields (builder inventories Rust snapshot shape vs Go `ResolvedURL/ReresolvedHeaders`).
- Produces: `type:"http"` configs connect (initialize/tools/call/resources/prompts), notifications via GET stream reach watcher, teardown deletes session.

- [ ] **Step 1: Inventory + failing tests.** Read go-sdk client transport (streamable.go client sections: session id capture/storage rules incl stateless fallback, GET stream lifecycle when 405, DELETE on close, protocol-version header rules, resumability/last-event-id — builder scopes to what Go client does by default and documents skipped advanced features). Tests: (a) initialize via JSON response + tool call echo (session id echoed on 2nd request, protocol-version header present); (b) SSE-streamed POST response with interleaved notifications/message then response (call completes, notification observed); (c) server notification on GET stream triggers list_changed refresh (defs update, same session); (d) server request (ping) over GET stream answered via POST response; (e) teardown sends DELETE with session id (mock records), GET stream cancelled; (f) HTTP 401 without oauth → clean error outcome (no retry storm), server 500 → closed-as-error parity with stdio failures.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml mcp_http` (test names include `mcp_http`) — Expected: FAIL (http configs land Failed today).
- [ ] **Step 3: Implement** transport refactor + Streamable HTTP impl per Global Constraints.
- [ ] **Step 4: Run tests.** mcp_mock + mcp_http suites + full lib suite (stdio regression net) + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): MCP streamable HTTP transport`

### Task 2: SSE legacy transport

**Files:**
- Modify: `supervisor/src/mcp.rs` (SSE impl on T1 trait)
- Test: `supervisor/tests/mcp_mock.rs`

- [ ] **Step 1: Write failing tests.** (a) endpoint-event → POSTs go to announced endpoint (relative resolution), SSE responses complete calls; (b) server notification over SSE halves triggers list_changed; (c) teardown cancels GET stream (mock records close); (d) malformed first event (no endpoint) → clean Failed state; (e) POST non-202 → clean error outcome.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Run tests** targeted + full suite + clippy. **Commit** — `feat(supervisor): MCP legacy SSE transport`

### Task 3: OAuth flow (discovery, DCR, PKCE callback, token persistence/refresh) + docs/gate

**Files:**
- Modify: `supervisor/src/mcp.rs` (oauth handler port, token source injection into HTTP/SSE transports, pending-auth wiring), `supervisor/src/server.rs` (auth-url/auth endpoint semantics per Go handlers), `supervisor/src/oauth_exchange.rs` only if shared form-post helpers are reused (builder decides; no behavior change to existing exchanges)
- Test: `supervisor/tests/mcp_mock.rs` mock PRM/AS/DCR/authorize/token endpoints + loopback callback client

- [ ] **Step 1: Inventory + failing tests.** Read `handler.go` fully (NewHandler discovery order + caching, Authorize flight semantics incl single-flight/concurrent auth-url calls, callback receiver port selection + timeout, token exchange/refresh forms, saver invocation points, IsInteractive gates) + server auth-url/auth handlers in `internal/server/config.go`. Tests: (a) full flow: no token → NeedsAuth state + auth-url returns URL with PKCE challenge/state → test client drives callback (GET 302 to redirect_uri?code&state) → exchange → token persisted snapshot `mcp.<name>.oauth_token` → manager connects (tools/list works, Authorization header on mock MCP endpoint); (b) preregistered client (oauth_client_id/secret config) skips DCR (register endpoint hit count 0); DCR path registers once and persists client creds where Go persists them (snapshot fields builder pins); (c) expired access token with refresh_token → refresh grant before request, no authorize flight; (d) 401 from MCP endpoint → authorize flight started (pending-auth), no retry storm (endpoint hit count bounded); (e) callback state mismatch / error param → flight fails clean, state back to NeedsAuth/Failed per Go; (f) non-interactive: auth-url still returns URL (TUI opens manually), no automatic browser spawn attempted by supervisor (assert no process exec — code-inspected + no xdg-open in path).
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Docs + gate.** Update MCP limitation bullet (HTTP/SSE transports + OAuth landed; residuals: cross-process refresh flock/disk adoption not ported (in-process per supervisor), metadata-server style flows n/a). Full gate: `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 5: Commits** — `feat(supervisor): MCP OAuth flow (discovery, PKCE callback, token persistence)` + `docs(plans): MCP HTTP/SSE transports + OAuth landed`

## Self-Review

- Spec coverage: streamable HTTP (T1), SSE (T2), OAuth discovery/DCR/PKCE/persistence/refresh/401 (T3), docs (T3). Stdio regression net in every gate.
- Review Focus mapping: stdio refactor safety → full mcp_mock suite per task; correlation → T1(b)(d); 401 loops → T3(d); callback safety → T3(e) + inventory pins.
- Proportion: three tasks by transport layered on one shared session core; go-sdk source is the behavioral oracle for wire details builders must not invent.
