# Vertex AI Auth Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** `vertexai` provider id and Google entries with Vertex-shaped config resolve and stream in Rust: service-account OAuth2 (RS256 JWT assertion → access token, cached + single-flight) for Vertex Gemini (`publishers/google`) and Vertex Claude (`publishers/anthropic`), replacing today's fail-fast deferral.

**Architecture:** New SA credential source in `provider.rs`/`google_provider.rs`: parse service-account JSON (`GOOGLE_APPLICATION_CREDENTIALS` path, else ADC well-known path), sign JWT with `ring::signature::RsaKeyPair` (already in tree via rustls — no new dep), exchange at `token_uri` (env override seam following `CRUSH_*_TOKEN_URL` pattern), cache token in the Google/Anthropic client instances until ~60s before expiry under a tokio Mutex single-flight. Vertex Gemini reuses the Google SSE parser with vertex URL+Bearer; Vertex Claude reuses the Anthropic client with vertex base path, `anthropic_version: "vertex-2023-10-16"`, Bearer auth.

**Tech Stack:** Rust (`ring` already locked), reqwest (existing), mock HTTP tests.

**Spec:** Issue #109. Go oracles: `internal/agent/liteprovider/google/auth.go` (`FindDefaultCredentials` + vertexScope), `google.go` construction (project/location sourcing, publisher path), `internal/agent/liteprovider/anthropic/vertex.go` (version, path, Bearer), coordinator vertexai dispatch (builder locates kind routing gemini-vs-claude).

## Global Constraints

- Credential search order (subset of Go ADC, pinned in report): `GOOGLE_APPLICATION_CREDENTIALS` env path → ADC well-known file (`~/.config/gcloud/application_default_credentials.json`, XDG/HOME rules per Go `FindDefaultCredentials` readonly-home handling builder pins). GCE metadata-server ADC explicitly deferred (documented; clean fallthrough to not-configured naming the gap, never silent AI Studio fallback).
- SA JSON parse: `client_email`, `private_key` (PKCS8 PEM), `token_uri`, `project_id` (quota_project_id precedence per Go google.go pin). Missing/malformed/unreadable file → not-configured error naming the credential gap (no raw OS error with paths leaked beyond Go-shaped texts builder pins); secrets never logged (Debug redaction like other credential types).
- JWT: header `{alg:"RS256", typ:"JWT"}`, claims iss=client_email, scope=`https://www.googleapis.com/auth/cloud-platform`, aud=token_uri, iat/exp=now/+3600 (Go oauth2 SA flow pin), RS256 via ring PKCS1v15+SHA256 over `base64url(header).base64url(claims)` (no padding). Exchange: POST form `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion=<jwt>` to token_uri; response `{access_token, expires_in}` → cache until `expiry-60s`.
- Single-flight: concurrent first uses share one exchange (tokio Mutex guard held across exchange; gated-mock hit-count test). Exchange HTTP failure → clean non-retryable provider error (status preserved semantics per existing ProviderError shapes; no retry loop). Token fetch happens at first request, not resolution (resolution only proves a credential SOURCE exists: SA file parseable with required fields — builder pins split so missing file still fails fast at resolution naming the gap).
- Vertex Gemini: `POST https://{location}-aiplatform.googleapis.com/v1beta1/projects/{project}/locations/{location}/publishers/google/models/{model}:streamGenerateContent?alt=sse`, `Authorization: Bearer`, existing Google SSE parser. Project: SA `quota_project_id`/`project_id` pin from Go; location: snapshot config field/env per Go google.go pin (builder inventories: provider config `location`? `GOOGLE_CLOUD_LOCATION`? catalog default `us-central1`?).
- Vertex Claude: `POST …/v1/projects/{p}/locations/{l}/publishers/anthropic/models/{model}:streamRawPredict`, body = anthropic params minus `model`, `anthropic_version:"vertex-2023-10-16"` when absent, Bearer auth, Anthropic payload parser (existing). Anthropic client gains Bearer auth style reuse (minimax pattern) + vertex base path seam.
- Kind routing: `vertexai` id → vertex kinds by model (builder pins Go coordinator dispatch: publisher by model catalog type/id); `google` id with `projects/`-shaped base/config + SA creds → vertex Gemini (replacing fail-fast guard only when SA source resolves; without SA creds the existing fail-fast text stays).
- `nogoogle` tag: vertex code lives in google_provider/anthropic paths behind existing gates — verify `cargo check` with `nogoogle` tag invocation used by repo scripts compiles (builder finds invocation in `scripts/check-build-tags.sh`).

## Review Focus

1. **JWT correctness** — mock token endpoint must verify RS256 signature against the test SA public key + claims (iss/scope/aud/exp window), not just accept any POST.
2. **Cache/singleflight** — concurrent first calls = 1 exchange; token reused until 60s-before-expiry boundary (forced-expiry test triggers exactly one refresh).
3. **Silent fallback traps** — vertexai without SA creds must fail naming the gap (never AI Studio with x-goog-api-key, never dummy token outside tests); `projects/` google entry without SA path keeps today's fail-fast.

---

### Task 1: SA auth core + Vertex Gemini + resolution

**Files:**
- Create/Modify: `supervisor/src/google_provider.rs` (SA parse, JWT sign, token cache/singleflight, vertex URL/auth mode), `supervisor/src/provider.rs` (kind resolution: vertexai + google-projects routing, fail-fast removal)
- Test: `supervisor/tests/provider_http.rs` mock token+gemini endpoints; unit tests in google_provider.rs

**Interfaces:**
- Consumes: snapshot providers entry (vertexai/google), env (`GOOGLE_APPLICATION_CREDENTIALS`, ADC paths, token-url override seam).
- Produces: `VertexCredentials` source resolution at provider build; Google client in vertex mode (Bearer + vertex path) when SA source present.

- [ ] **Step 1: Inventory + failing tests.** Pin from Go: project/location sourcing, coordinator vertexai routing (gemini vs claude selection), ADC search subset. Tests: (a) SA JWT verifies at mock token endpoint (signature vs generated test RSA keypair public key, claims iss=client_email/scope/aud/exp≈iat+3600); (b) token cached: two sequential streams = 1 exchange; concurrent first calls (gated endpoint) = 1 exchange; forced expiry (short expires_in) = exactly 1 refresh on next call; (c) Vertex Gemini streams vs mock (`POST …/publishers/google/models/gemini-x:streamGenerateContent?alt=sse`, Bearer minted, SSE text+finish+usage parsed); (d) missing env/file, malformed SA JSON, missing private_key → not-configured naming gap at resolution; exchange 500 → clean non-retryable error at first request, no second attempt storm (hit count 1).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml vertex` — Expected: FAIL (fail-fast today).
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Run tests.** Targeted vertex/google suites + nogoogle check + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): Vertex AI service-account auth + Gemini publisher`

### Task 2: Vertex Claude publisher + docs/gate

**Files:**
- Modify: `supervisor/src/anthropic_provider.rs` (vertex mode: base path, version field, Bearer already via auth style), `supervisor/src/provider.rs` (claude model routing to anthropic-vertex), `docs/plans/rust-execution-supervisor.md` (Vertex limitation bullet)
- Test: `supervisor/tests/provider_http.rs` mock publisher endpoint

- [ ] **Step 1: Write failing tests.** Vertex Claude streams vs mock (`POST …/publishers/anthropic/models/claude-x:streamRawPredict`, Bearer, body anthropic_version `vertex-2023-10-16`, no `model` field, SSE anthropic events parsed); vertexai claude model resolves anthropic-vertex while gemini model resolves google-vertex in same snapshot; exchange failure on claude path = clean error.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints (reuse T1 token cache/source — one SA source shared by both clients per provider instance construction).
- [ ] **Step 4: Docs + gate.** Bullet: Vertex landed (Gemini+Claude, SA/ADC-file auth); residuals: GCE metadata ADC, web-identity/authorized-user ADC JSON types (builder inventories Go FindDefaultCredentials types — authorized_user JSON has no private_key: clean not-configured naming unsupported credential type unless builder implements refresh-token flow cheaply — pin in report). Full gate: `cargo test` + clippy + fmt + tag checks.
- [ ] **Step 5: Commits** — `feat(supervisor): Vertex Claude publisher route` + `docs(plans): Vertex AI auth landed`

## Self-Review

- Spec coverage: SA auth+JWT (T1a), cache/singleflight (T1b), Gemini (T1c), Claude (T2), clean errors (T1d/T2), docs (T2). GCE metadata deferred per issue allowance.
- Review Focus mapping: JWT verification → T1(a) signature check; cache → T1(b) gated counts; silent fallback → T1(d) + resolution rows.
- Proportion: two tasks split by publisher; auth core shared.
