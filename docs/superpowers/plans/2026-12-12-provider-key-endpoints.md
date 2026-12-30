# Provider-Key + Refresh-OAuth Endpoints Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Implement the two remaining 501 config endpoints in the Rust supervisor — `POST /v1/workspaces/{id}/config/provider-key` and `POST /v1/workspaces/{id}/config/refresh-oauth` — with Go handler/store semantics (decode errors, key/token exclusivity, persistence into the registry snapshot, config-changed publish, auth-complete signal) so settings/login flows work against the Rust server.

**Architecture:** New routes in `server.rs` mirroring Go handler validation order (decode → backend op → 200 empty), backed by registry config mutations (`config_apply_set`/remove machinery already used by `config/set`) on the workspace snapshot. Provider-key: string kind sets `providers.<id>.api_key` (+ OpenAI/XAI exclusivity removals); oauth kind sets `providers.<id>.oauth` under a per-provider in-process refresh lock (+ `api_key` mirror for non-OpenAI, exclusivity removals for OpenAI). Refresh-oauth: single-flighted per-provider token exchange against Go's inventoried endpoints using the stored snapshot oauth token, write-back through the same store path, config-changed publish.

**Tech Stack:** Rust supervisor (`server.rs`, `workspace.rs` registry, `supervisor.rs` publish/wait paths), existing HTTP test servers.

**Spec:** `docs/plans/rust-execution-supervisor.md:319-320` (limitation bullet to remove). Go oracles: `internal/server/config.go:82-137` handlers, `internal/proto/requests.go:38-105` shapes/decode, `internal/backend/config.go:197-237`, `internal/config/store.go:611-680` SetProviderAPIKey + `:888+` RefreshOAuthToken/exchange (builder inventories providers/endpoints), `internal/oauth` Token shape.

## Global Constraints

- Error texts/statuses verbatim Go where pinned: decode failures 400 `failed to decode request`; key decode 400 with `decode api key string: …` / `decode api key oauth token: …` / `unsupported api key kind %q`; refresh-config errors `provider %s not found` / `provider %s does not have an OAuth token` via existing registry error→HTTP mapping (builder pins status per mapping).
- Scope semantics: Rust registry holds one persisted snapshot per workspace (DB). Both Go scopes map onto it (builder verifies create/open precedence DB-vs-client-snapshot and documents user-scope file-persistence divergence in code comment — no config-file loader is added).
- Exclusivity (Go `store.go:625-680`): storing a string key for OpenAI removes `oauth`+`chatgpt_models`; for XAI removes `oauth`+`grok_models`. Storing an oauth token: OpenAI removes `api_key` (and symmetrically chatgpt_models per Go pin); non-OpenAI mirrors `api_key = access_token`. Builder pins exact field sets from Go code read, incl. token-branch removals after `:680`.
- OAuth-token write holds the per-provider refresh lock (in-process mutex map in supervisor state; builder adds cross-process flock on Go's lock path ONLY if derivation is data-dir-local and reuses existing flock patterns — else in-process only + documented divergence). Lock ordering: refresh lock before config-write lock, never reverse (Go comment parity).
- Publish config-changed + signal auth-complete on success (existing publish path from `config/set`; token-change waiter mechanism: builder traces Rust reauth/token waiters — wire `SignalAuthComplete` equivalent if a waiter exists, else publish-only with report note). No publish on error (Go `TestRefreshOAuthToken_NoEventOnError` parity).
- Refresh exchange: single-flight per provider (concurrent calls collapse to one HTTP exchange); unsupported provider / missing token errors Go-shaped, no write. Exchange HTTP via existing supervisor HTTPS client patterns (builder identifies from provider clients; no new deps).
- fmt+clippy clean; semantic commits.

## Review Focus

1. **Scope/persistence divergence silently losing keys** — user-scope writes must be read back consistently while serving (config/get) and the restart story documented; test pins read-back via snapshot.
2. **Exclusivity field mistakes** — removing the wrong fields (or forgetting chatgpt/grok models) leaves stale credentials winning resolution. Pinned by store-state assertions per provider kind.
3. **Refresh double-exchange** — concurrent refreshes racing two HTTP exchanges can rotate-invalidate the refresh token family (Go's whole lock design exists for this). Singleflight test counts exchange hits == 1.
4. **Publish-on-error** — error paths must not publish config-changed or signal auth-complete (spurious client reloads/reauth wakes).

---

### Task 1: Provider-key endpoint

**Files:**
- Modify: `supervisor/src/server.rs` (route + handler), `supervisor/src/workspace.rs` or `supervisor.rs` (store op + refresh-lock map + publish/wait wiring — builder follows existing config/set operation placement)
- Test: `supervisor/tests/e2e_wire.rs` or in-crate server tests (follow existing config endpoint test patterns)

**Interfaces:**
- Consumes: `ConfigProviderKeyRequest {scope, provider_id, kind, api_key}` decode per Go `DecodeAPIKey`; registry `config_apply_set`/`config_apply_remove` machinery; per-provider refresh lock primitives.
- Produces: `POST /v1/workspaces/{id}/config/provider-key` → 200 empty on success; store mutation + publish + auth signal per Global Constraints.

- [ ] **Step 1: Write failing tests.** String kind: sets `providers.<id>.api_key` (read back via config snapshot), 200 empty; OpenAI string kind removes pre-seeded `oauth`+`chatgpt_models`; unknown kind → 400 `unsupported api key kind "x"`; malformed string payload → 400 `decode api key string: …`; oauth kind: sets `providers.<id>.oauth` object verbatim (fields per `oauth.Token` JSON), non-OpenAI mirrors `api_key=access_token`, OpenAI oauth removes prior `api_key`; unknown workspace → registry 404 shape; malformed JSON body → 400 `failed to decode request`.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml provider_key` (test names include `provider_key`) — Expected: FAIL (501 today).
- [ ] **Step 3: Implement.** Handler validation order mirrors Go (`config.go:83-116`); store op applies exclusivity field sets pinned from `store.go:611-680+`; publish + auth-signal on success only.
- [ ] **Step 4: Run tests.** Targeted + config endpoint suites + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): provider-key endpoint with Go exclusivity semantics`

### Task 2: Refresh-oauth endpoint

**Files:**
- Modify: `supervisor/src/server.rs` (route + handler), `supervisor/src/supervisor.rs`/`workspace.rs` (exchange + singleflight + write-back)
- Test: in-crate tests with mock token-endpoint HTTP server (existing test server patterns)

**Interfaces:**
- Consumes: T1 store/lock/publish machinery; stored `providers.<id>.oauth` token from snapshot.
- Produces: `POST /v1/workspaces/{id}/config/refresh-oauth` → 200 empty on success (new token written back + published + auth signal); Go-shaped errors otherwise.

- [ ] **Step 1: Inventory + failing tests.** Read `store.go` exchange dispatch: providers supported, token endpoints, grant form fields, response token parse (access/refresh rotation/expiry computation), unsupported-provider error. Write tests: success per implemented provider (mock endpoint asserts form fields, response token written to snapshot `oauth` (+ `api_key` mirror rule), config-changed published, 200); no-provider → `provider %s not found`; provider without oauth token → `provider %s does not have an OAuth token`; exchange HTTP failure → error, snapshot unchanged, NO publish; concurrent refreshes (gated mock) → exactly 1 exchange hit, both callers succeed with same result.
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml refresh_oauth` — Expected: FAIL (501 today).
- [ ] **Step 3: Implement** singleflight + exchange + write-back per Global Constraints; cross-process flock only per builder's derivation check (document outcome either way).
- [ ] **Step 4: Run tests.** Targeted + full suite + clippy + fmt.
- [ ] **Step 5: Commits** — `feat(supervisor): refresh-oauth endpoint with single-flight exchange` + docs: remove/rewrite the `:319-320` limitation bullet in `docs/plans/rust-execution-supervisor.md` (`docs(plans): provider-key + refresh-oauth endpoints landed`).

## Self-Review

- Spec coverage: both endpoints (T1/T2), exclusivity (T1 tests), singleflight (T2 test), publish-on-error-only-success (both), docs bullet removal (T2 Step 5).
- Review Focus mapping: scope persistence → T1 read-back test + documented divergence; exclusivity → T1 OpenAI/XAI store asserts; double-exchange → T2 gated count test; publish-on-error → T2 failure test asserts no publish (event subscription pattern from existing config tests).
- Proportion: two tasks sized to handler+store and exchange+singleflight seams; deep Go refresh internals (disk adoption across processes) explicitly scoped by builder derivation check with documented outcome.
