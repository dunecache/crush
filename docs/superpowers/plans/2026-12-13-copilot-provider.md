# GitHub Copilot Provider Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** The `copilot` provider id resolves and streams in the Rust supervisor with Go parity: per-model wire-type routing (chat vs Responses), Copilot headers (`copilot.Headers()`), `X-Initiator` transport decoration, and token handling exactly as Go's serving path does (exchange-at-serve with expiry caching IF Go/fantasy does that; direct api_key bearer if Go does not — inventory decides, not assumption).

**Architecture:** New `ProviderKind::Copilot` resolution in `provider.rs` (replacing fail-fast): base `https://api.githubcopilot.com` (snapshot `base_url` wins), credentials from snapshot `api_key` (+ oauth token access mirror per T1 store semantics), extra headers = `copilot.Headers()` merged under snapshot `extra_headers`, clients = shared OpenAI chat/Responses per wire type. Initiator decoration computed per request (assistant-role presence in the outgoing messages, or subagent run → `agent`, else `user`). Token exchange/cache iff inventory proves Go serving exchanges.

**Tech Stack:** Rust supervisor provider layer, existing OpenAI chat/responses clients, mock HTTP tests.

**Spec:** Issue #110. Go oracles: `internal/agent/coordinator_build.go:135-165,248-257` (copilot → openaicompat + `copilot.NewClient`), `internal/oauth/copilot/{client.go,http.go,oauth.go,disk.go,urls.go}`, `internal/config/store.go` SetupGitHubCopilot/ImportCopilot, fantasy copilot provider in module cache (builder inventories whether exchange happens in transport).

## Global Constraints

- Inventory-first: builder must trace Go serving token flow end-to-end (snapshot api_key/oauth → buildOpenaiCompatProvider apiKey → openaicompat client → copilot transports/fantasy) and state with citations whether request-time exchange exists, where token expiry is checked, and what happens on expired/missing tokens. Implementation follows the traced Go behavior; issue acceptance "exchange caches until expiry" is satisfied by whichever mechanism Go actually uses (store-time mint+mirror via item 1 endpoints, and/or serve-time exchange+cache).
- Headers: Go `copilot.Headers()` exact set/values (User-Agent, Editor-Version, Editor-Plugin-Version, Copilot-Integration-Id — builder pins current values from `http.go`) merged UNDER snapshot `extra_headers` (snapshot wins per-key, Go `maps.Copy` into ExtraHeaders then coordinator headers override order pinned from `buildProvider`).
- X-Initiator: `agent` iff request body contains an assistant-role message (Go regex `"role"\s*:\s*"assistant"` over serialized body) OR run is subagent; else `user`. Rust computes from outgoing `ProviderRequest.messages` (any assistant message) + subagent flag threaded via provider config (builder finds the clean seam — provider construction knows is_subagent? if not, resolution-time flag on ResolvedProviderConfig mirroring context_window threading).
- Wire routing: per-model snapshot wire type (openai-kind rules: explicit `provider_options.api` > wire present decides > port fallback) — reuse `openai_kind_uses_responses` logic path for copilot kind (builder factors shared helper if cleaner).
- Missing/empty credentials (no api_key, no oauth access token, no exchangeable token per inventory verdict) → existing not-configured error shape naming copilot; exchange HTTP failure (if exchange exists) → clean non-retryable provider error (retryable=false), no partial headers/auth leak.
- No behavior change for other kinds; `hyper` remains fail-fast. fmt+clippy clean.

## Review Focus

1. **Phantom exchange** — implementing request-time exchange Go doesn't do would break auth (double-mint/rotation) and diverge; conversely omitting one Go does would 401 every request. Inventory evidence decides.
2. **Initiator decoration fidelity** — Go regexes the SERIALIZED body (assistant role anywhere incl. tool results text containing the pattern could false-positive); Rust message-based check diverges in edge cases — pin accepted equivalence or replicate body-regex on serialized request (builder chooses with rationale).
3. **Header precedence** — snapshot extra_headers vs copilot.Headers() vs provider defaults: wrong order silently drops Copilot-Integration-Id (GitHub may reject).

---

### Task 1: Copilot serving resolution + headers + initiator (+ exchange iff Go does)

**Files:**
- Modify: `supervisor/src/provider.rs` (kind resolution, fail-fast removal, credential/header wiring), `supervisor/src/openai_provider.rs` and/or `responses_provider.rs` (initiator decoration seam — builder chooses least-invasive: provider wrapper vs client field), `supervisor/src/supervisor.rs` (subagent flag threading if needed)
- Test: `supervisor/tests/provider_http.rs` (mock copilot endpoints) + unit resolution tests

**Interfaces:**
- Consumes: snapshot `providers.copilot` entry (api_key, oauth, extra_headers, models wire types, base_url), T1 store semantics for oauth mirror.
- Produces: `ProviderKind::Copilot` resolving to chat/responses clients at copilot base with headers + initiator; fail-fast only when no usable credential (per inventory).

- [ ] **Step 1: Inventory + failing tests.** Trace Go serving token flow (report section with citations, incl fantasy module-cache copilot transport if present and store SetupGitHubCopilot call sites). Tests: resolution rows (copilot id + api_key → chat client base api.githubcopilot.com + headers present; wire=responses model → responses client; missing creds → not-configured naming copilot; snapshot extra_headers override copilot defaults per-key); wire rows vs mock endpoints (chat completions path + headers incl X-Initiator user on first request, agent on assistant-history request and on subagent run); exchange rows ONLY if inventory proves serve-time exchange (mock token endpoint: first request mints+caches, second request within expiry reuses (hit count 1), expired → re-mints, mint failure → non-retryable error).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml copilot` — Expected: FAIL (fail-fast today).
- [ ] **Step 3: Implement** per inventory verdict + Global Constraints.
- [ ] **Step 4: Run tests.** Targeted copilot/provider_http + full lib suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): GitHub Copilot provider (headers, initiator, wire routing)`

### Task 2: Import-copilot endpoint (iff routed 501 today) + docs/gate

**Files:**
- Modify: `supervisor/src/server.rs` (route `POST /v1/workspaces/{id}/config/import-copilot` if currently 501), `supervisor/src/workspace.rs` or `supervisor.rs` (disk import per Go `disk.go` sources inventory), `docs/plans/rust-execution-supervisor.md` (copilot limitation bullet)
- Test: e2e/in-crate with temp HOME fixtures for each disk source Go reads

- [ ] **Step 1: Inventory + failing tests.** Go `ImportCopilot` disk sources + precedence + token shape returned (response `{token, success}`), publish-on-found-only semantics (backend config.go), failure shape (success=false, token null?, 200 always?). If Rust route already implemented, skip to docs with report note. Tests: seeded temp HOME with each source fixture → 200 {success:true, token=…} + snapshot oauth/api_key written (T1 store semantics) + publish; no sources → {success:false} no write/no publish.
- [ ] **Step 2: Run to verify failure** (if route 501 today).
- [ ] **Step 3: Implement** disk import mirroring Go sources that are plaintext-readable from the supervisor process (encrypted VSCode secret storage: builder pins Go's actual read mechanism — if it shells out to a helper or reads plaintext hosts.json only on Linux, mirror exactly; unsupported sources documented clean-false).
- [ ] **Step 4: Docs + gate.** Bullet: copilot no longer fail-fast (serving + import landed or import residual stated); copilot limitation text in provider bullet updated. Full gate `cargo test` + clippy + fmt.
- [ ] **Step 5: Commits** — `feat(supervisor): import-copilot endpoint from disk token sources` (skip if already routed) + `docs(plans): Copilot provider landed`

## Self-Review

- Spec coverage: resolution+routing+headers+initiator (T1), exchange-cache acceptance via inventory verdict (T1), import endpoint (T2), docs (T2). Hyper remains fail-fast (closed #111 not needed — untouched).
- Review Focus mapping: phantom exchange → T1 Step 1 inventory gate; initiator fidelity → T1 wire rows + rationale; header precedence → T1 resolution rows.
- Proportion: two tasks split serving vs import/docs; inventory-first because Go token flow is genuinely ambiguous from the issue text.
