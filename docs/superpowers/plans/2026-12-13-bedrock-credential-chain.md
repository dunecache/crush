# Bedrock Credential Chain Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Bedrock auth resolves the full AWS credential chain with Go precedence — snapshot `api_key` bearer → env bearer → env static keys → shared config/credentials profile (incl. `credential_process`) → container credentials → IMDS → SSO cached-token exchange — instead of env-only, with Go region precedence extended by profile region.

**Architecture:** New chain resolver in `bedrock_provider.rs` replacing `BedrockCredentials::from_env` at the provider.rs construction/check sites. Local sources (snapshot bearer, env, INI files, credential_process) resolve synchronously; remote sources (container/IMDS/SSO HTTP) run bounded blocking HTTP on a spawned thread joined with timeout from the sync resolution path (reqwest blocking feature on the existing dep, or raw std HTTP for http-only endpoints — builder inventories and chooses). Region resolution gains profile-region and snapshot-region per Go `resolveBedrockRegion` pin.

**Tech Stack:** Rust supervisor (`bedrock_provider.rs`, `provider.rs` wiring), std INI parsing (hand-rolled subset), reqwest (existing dep), tempdir/mock-HTTP tests.

**Spec:** Issue #112. Go oracles: `internal/agent/liteprovider/anthropic/bedrock.go:52-95` (`resolveBedrockAuth` precedence + region), aws-sdk-go-v2 config chain semantics (module cache source for shared-file/SSO/container/IMDS provider order + file formats — builder inventories with citations), coordinator bedrock options (`bedrockRegion`/`apiKey` sourcing from snapshot provider config).

## Global Constraints

- Precedence verbatim Go: snapshot explicit `api_key` bearer (any non-empty value, Go `bedrock.go:65-67` — including AKIA-shaped strings, no shape check) → `AWS_BEARER_TOKEN_BEDROCK` → AWS chain (env static → shared credentials/config profile → credential_process → container → IMDS → SSO per SDK order builder pins from aws-sdk-go-v2/config source). Bearer-token-provider cache entries never used as bearer (Go clears `BearerAuthTokenProvider`) — SSO yields SigV4 creds via portal exchange only.
- Region precedence pins from Go read: snapshot option region (builder identifies exact snapshot field) vs base-URL host vs `AWS_REGION`/`AWS_DEFAULT_REGION` vs profile region vs id default (us-east-1 / eu-west-1 europe). Current Rust order (base-host > env > default) changes only where Go pin dictates; tests pin every row.
- Shared files: `AWS_SHARED_CREDENTIALS_FILE` else `~/.aws/credentials`; `AWS_CONFIG_FILE` else `~/.aws/config`; profile from `AWS_PROFILE` else `default`; INI sections `[default]`/`[name]` (credentials) and `[default]`/`[profile name]` (config); credential fields from credentials file win over config file for same profile (SDK pin), region from config profile. Missing files/profile = source absent (fall through), malformed INI = source error fall-through with struct fields none (never panic, never partial creds: both key parts required).
- `credential_process`: shell-split command execution with bounded timeout, stdout JSON `{Version, AccessKeyId, SecretAccessKey, SessionToken?, Expiration?}`; parse failures fall through chain (SDK logs/continues per pin). Operator-trusted config only.
- Remote HTTP bounded: named total timeout const (≤5s) for container/IMDS/SSO legs; errors/timeouts fall through to next source; final absence → existing not-configured error path (message pin from current `bedrock_credentials_error`).
- No new dependencies beyond enabling reqwest `blocking` feature on the existing dep if chosen (builder justifies; raw-std alternative preferred for http-only legs if simpler). `nobedrock` build must still compile/drop the module (chain code lives in `bedrock_provider.rs` behind existing gates; verify with tag builds in gate).
- Tests never touch real `~/.aws`: every chain test seeds HOME/AWS_*_FILE to temp dirs (audit existing bedrock tests' env hygiene — CI runners have no ~/.aws but dev machines do).

## Review Focus

1. **Precedence inversion** (snapshot bearer must beat env bearer; env static must beat profile) — rows pinned by test.
2. **Partial-profile creds** — profile with only key id (no secret) must NOT produce SigV4 creds or panic; falls through.
3. **Blocking HTTP on async workers** — resolution is sync; thread+join must have hard timeout and no deadlock when called from tokio worker (spawn std thread, recv_timeout; never `block_on` on current runtime).
4. **SSO stale token reuse** — expired cached token without refresh path must error cleanly naming the profile/action, never present expired token to portal exchange repeatedly (Go refresh-grant semantics pinned or documented gap).

---

### Task 1: Local chain sources (snapshot bearer, env, shared files, credential_process) + region

**Files:**
- Modify: `supervisor/src/bedrock_provider.rs` (chain resolver replacing/augmenting `from_env`, INI parser, region resolution), `supervisor/src/provider.rs` (snapshot api_key/region wiring at check + construction sites ~`:1333,:1400,:1547`)
- Test: in-crate `bedrock_provider.rs` + `provider.rs` tests

**Interfaces:**
- Consumes: snapshot provider entry (`api_key`, region field per inventory), env, files.
- Produces: `BedrockCredentials::resolve_chain(snapshot_bearer: Option<&str>, snapshot_region: Option<&str>) -> Option<BedrockCredentials>` (sync-local sources; remote sources return None here for T2 to extend — builder designs so T2 slots in without signature churn: e.g. resolver struct/enum of legs), region resolution updated per pin.

- [ ] **Step 1: Write failing tests.** Precedence rows (snapshot bearer > env bearer > env static > profile); profile creds+region from temp files (credentials file wins credential fields, config file region); AWS_PROFILE selection; missing profile/file fallthrough; partial profile (key only) skipped; credential_process fake script emits JSON creds (used), garbage stdout skipped; region rows (snapshot region vs base-host vs env vs profile vs default — per Go pin from inventory); env hygiene: tests set HOME/files to temp (audit existing bedrock tests unaffected — they seed env keys explicitly; ensure chain tests don't read developer ~/.aws by pointing file envs at temp empties in ALL new tests).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml bedrock` — Expected: FAIL (env-only today).
- [ ] **Step 3: Implement** local chain + region per Global Constraints.
- [ ] **Step 4: Run tests.** Targeted bedrock suites + `nobedrock` build check (`cargo check -p crush-supervisor --tags nobedrock`? use manifest invocation builder verifies) + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): bedrock local credential chain (snapshot bearer, profiles, credential_process)`

### Task 2: Remote sources (container, IMDS, SSO) + docs/gate

**Files:**
- Modify: `supervisor/src/bedrock_provider.rs` (remote legs in resolver), `docs/plans/rust-execution-supervisor.md` (Bedrock limitation bullet)
- Test: mock HTTP servers (loopback patterns from existing tests) for container/IMDS/SSO portal legs

**Interfaces:**
- Consumes: T1 resolver skeleton, env endpoint overrides (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`/`FULL_URI`+auth token envs, `AWS_EC2_METADATA_SERVICE_ENDPOINT`, SSO cache dir envs per SDK pin).

- [ ] **Step 1: Write failing tests.** Container: RELATIVE_URI + FULL_URI (loopback mock) creds JSON → SigV4 creds used; auth token header sent when env set. IMDS: mock token PUT + creds GET flow (endpoint override env) → creds; IMDS unreachable/timeout → falls through to none-error cleanly (bounded duration assert). SSO: temp cache dir with non-expired token JSON → portal exchange mock returns role creds → SigV4 used; expired token with cached registration → refresh grant mock → new token → exchange; expired without registration → clean named error (no portal call with stale token, no panic). Chain order row: profile beats container beats IMDS beats SSO-cache when profile is SSO-type (per SDK pin).
- [ ] **Step 2: Run to verify failure.** Expected: FAIL (remote legs absent).
- [ ] **Step 3: Implement** remote legs per Global Constraints (bounded thread+join from sync resolver; reqwest blocking or raw std per builder inventory — document choice).
- [ ] **Step 4: Docs + gate.** Rewrite Bedrock bullet in spec limitations (chain landed incl. SSO/IMDS/container; residuals: cross-process refresh flock/disk-adopt not ported — in-process resolution per run documented). Full gate: `cargo test` + clippy + fmt + `nobedrock`/`nogoogle` tag checks via existing scripts if available (`./scripts/check-build-tags.sh --vet-only` may be heavy — builder runs targeted cargo check with tags).
- [ ] **Step 5: Commits** — `feat(supervisor): bedrock remote credential sources (container/IMDS/SSO)` + `docs(plans): Bedrock credential chain landed`

## Self-Review

- Spec coverage: shared files+profiles (T1), snapshot bearer (T1), SSO/IMDS/container (T2), clean errors (T2 tests), docs (T2 Step 4).
- Review Focus mapping: precedence rows (T1), partial profile (T1), blocking timeout (T2 bounded asserts), SSO stale (T2 expired rows).
- Proportion: two tasks split local/remote so each reviewable; SDK order/format pins delegated to builder inventory with citations (module cache source available).
