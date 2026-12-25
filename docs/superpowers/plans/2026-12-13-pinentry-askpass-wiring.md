# Pinentry/Askpass Wiring Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Integrated GPG pinentry and SSH askpass work through the Rust supervisor: socket servers + wrapper scripts + hidden subcommands in the supervisor binary, prompts relayed to the Go client over the existing SSE wire (`PinentryPromptRequest`/`SSHPromptRequest`, answers via REST), env injection into shell children when enabled (replacing item 2's strip-only behavior), mirroring Go `internal/pinentry` + `internal/sshaskpass` semantics.

**Architecture:** New `supervisor/src/prompt_service.rs`: semantically ports Go's prompt services (pending-prompt registry keyed by request id, SSE publish, answer/cancel REST resolution, resolve notifications, cache where Go caches). `pinentry` assuan server (unix socket in a temp dir, wrapper script exec'ing self `__pinentry-gpg` relay) and `sshaskpass` server (socket + wrapper self `__ssh-askpass` program) run as supervisor-owned tasks started at server/workspace startup when unix; shell env injection switches from strip-only to Go `withNonInteractiveEnv` replacement when integration is enabled. Hidden subcommands in `main.rs` dispatch before server mode (Go `internal/cmd/pinentry_gpg.go`/`ssh_askpass.go` relay semantics pinned).

**Tech Stack:** Rust supervisor (`prompt_service.rs` new, `pinentry.rs`/`sshaskpass.rs` new modules or in prompt_service — builder chooses coherent placement), tokio unix sockets, SSE broker existing.

**Spec:** `docs/plans/rust-execution-supervisor.md` pinentry bullet (item 2 stripped env; wiring deferred there). Go oracles: `internal/pinentry/{server.go,pinentry.go,gpg.go,prompt.go,integration.go,flavor.go,proc.go}`, `internal/sshaskpass/{server.go,ssh.go,prompt.go,answer.go,integration.go}`, `internal/app/app.go:194-231` enablement, `internal/proto/proto.go:352-422` wire types, `internal/server/endpoints.go:339-372` routes + config.go handlers for answer/cancel, `internal/cmd/{pinentry_gpg,ssh_askpass}.go` relays.

## Global Constraints

- Wire parity: prompt request/notification event shapes exactly `proto.Pinentry*`/`SSH*` (fields/omitempty per Go structs); answer/cancel REST shapes `PinentryAnswer{request_id, secret}`, `PinentryCancel{request_id}`, responses `{resolved: bool}`; secrets NEVER published on SSE events or logged (notification carries only request_id).
- Prompt lifecycle parity: Go prompt services' timeout/cancel/retry semantics pinned per service (pinentry retry_count/error flow in assuan handling; askpass kind detection from prompt text per `ssh.go`); disconnect of answering client does not resolve prompts (server-side pending registry survives SSE disconnects like Go server).
- Env injection: enabled → shell children get Go's exact emitted vars (`GIT_CONFIG_COUNT=1`, `GIT_CONFIG_KEY_0=gpg.program`, `GIT_CONFIG_VALUE_0=<wrapper>`, `CRUSH_PINENTRY_SOCK=…`, `SSH_ASKPASS=<wrapper>`, `SSH_ASKPASS_REQUIRE=force`, `CRUSH_SSH_SOCK=…`) replacing inherited/caller values (item-2 strip code becomes replace-when-enabled); disabled/unavailable → item-2 strip-only behavior unchanged. Wrapper scripts: `#!/bin/sh` + `exec <self> __pinentry-gpg "$@"` quoting per Go `WriteGPGWrapper`/`WriteAskpassWrapper` (shellQuote pin), temp dir 0700, socket 0600, cleanup on shutdown.
- Enablement: mirror Go `app.go` conditions as inventoried (unix-only; failure to start one integration logs + continues servings without it, env stays strip-only for that service; executable path = current exe).
- Credential cache: Go pinentry Runner cache (timeout from snapshot option `pinentry_cache_timeout` builder pins source/default) ported behaviorally (cache key = key id/fingerprint per Go `gpg.go`/`proc.go` reads).
- No new dependencies; secrets redacted in Debug/logs like other credential paths.

## Review Focus

1. **Secret leakage** — secrets must never appear in SSE events, logs, or Debug output; answer endpoints don't echo; wrapper relay doesn't log assuan lines containing passphrases (SETPIN replies).
2. **Prompt hang** — unanswered prompts must follow Go's timeout/cancel semantics (assuan client disconnect cancels pending prompt; askpass program exit resolves EOF/error to ssh), never wedge shell children beyond Go bounds.
3. **Socket/dir hygiene** — temp dir permissions, cleanup on shutdown/disable, fixed vs ephemeral naming per Go `server.go` (builder pins: random temp dir per StartIntegration).

---

### Task 1: Prompt relay core (registry, SSE publish, answer/cancel REST)

**Files:**
- Create: `supervisor/src/prompt_service.rs` (pending registry, pinentry+ssh prompt kinds, publish/resolve/notify, timeout plumbing per Go prompt services)
- Modify: `supervisor/src/proto.rs` (wire types), `supervisor/src/server.rs` (4 routes), `supervisor/src/supervisor.rs` (service ownership + SSE publish wiring via existing broker)
- Test: in-crate service tests + `supervisor/tests/e2e_wire.rs` route tests

**Interfaces:**
- Consumes: broker SSE publish (`events.rs` patterns from permission prompts — builder mirrors permission/question prompt relay mechanics already in supervisor), workspace scoping by workspace id in routes.
- Produces: `prompt_service.pinentry_prompt(req) -> PinentryAnswerFuture`, `.ssh_prompt(...)`, answer/cancel resolution, resolved notifications.

- [ ] **Step 1: Inventory + failing tests.** Pin Go prompt-service semantics (pending map keys, timeout/cancel per service, notification dedup, answer-wrong-id behavior, resolved bool semantics for unknown ids) from `prompt.go` both packages + server handlers. Tests: register prompt → SSE event captured with exact wire shape (no secret field exists); answer resolves future + notification published; cancel resolves cancelled; unknown id answer → resolved:false; duplicate answer no-op; prompt with no connected client still resolves via REST (server-side registry).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml prompt_service` — Expected: FAIL (no service/routes).
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Run tests** targeted + full lib suite + clippy. **Commit** — `feat(supervisor): prompt relay service (pinentry/ssh prompts over SSE)`

### Task 2: Pinentry assuan server + wrapper relay + env injection

**Files:**
- Create: `supervisor/src/pinentry.rs` (assuan protocol server, gpg runner/cache port, wrapper write), Modify: `supervisor/src/main.rs` (hidden `__pinentry-gpg` relay subcommand), `supervisor/src/shell.rs` (replace-when-enabled injection), `supervisor/src/server.rs` or `supervisor.rs` (integration startup wiring)
- Test: in-crate assuan protocol tests (scripted assuan client over socketpair/temp socket) + shell env injection tests

- [ ] **Step 1: Write failing tests.** Assuan: OPTIONS/GETPIN/CONFIRM/SETDESC-family handling per Go `pinentry.go` pinned table (OK/ERR codes, inquiry flows for key info, cache hit avoids prompt, error retry_count increments); wrapper relay: subprocess `__pinentry-gpg` forwards assuan lines between gpg-side stdin/out and socket server (scripted fake gpg client); env injection: enabled → child env carries wrapper vars replacing inherited stale ones (item-2 strip test invert for enabled path); disabled → strip-only unchanged.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints (gpg binary invocation for signing ops per Go `gpg.go` — spawn `gpg` with passphrase via assuan? builder reads Go runner design: integrated pinentry REPLACES pinentry program for gpg-agent: gpg-agent calls wrapper as pinentry-program; wrapper relays to our socket server; server prompts user; passphrase returned to gpg-agent; signing itself done by gpg-agent/gpg as usual. Cache in wrapper/server per Go `proc.go`).
- [ ] **Step 4: Run tests** targeted + full suite + clippy. **Commit** — `feat(supervisor): integrated pinentry (assuan server, wrapper relay, env injection)`

### Task 3: SSH askpass server + wrapper + docs/gate

**Files:**
- Create: `supervisor/src/sshaskpass.rs`, Modify: `supervisor/src/main.rs` (`__ssh-askpass` subcommand), `supervisor/src/shell.rs` (SSH_ASKPASS injection when enabled), `docs/plans/rust-execution-supervisor.md` (pinentry bullet rewrite)
- Test: in-crate askpass protocol tests (fake ssh client over socket) + shell env tests

- [ ] **Step 1: Write failing tests.** Askpass program protocol: connect, send prompt text, read answer line to stdout (Go `ssh.go` program semantics incl confirmation prompts returning yes/no text handling, empty answer = cancel); kind detection rows (password vs passphrase vs confirm/touch from prompt strings per Go patterns); env injection enabled/disabled; server start failure (socket dir unwritable) → integration disabled cleanly, shell strip fallback.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** per Global Constraints.
- [ ] **Step 4: Docs + gate.** Bullet: pinentry/askpass wiring landed (servers, wrappers, env injection, prompt relay); residuals (Windows n/a unix-serving, cache timeout source). Full gate: `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 5: Commits** — `feat(supervisor): integrated SSH askpass (server, wrapper, env injection)` + `docs(plans): pinentry/askpass wiring landed`

## Self-Review

- Spec coverage: relay core (T1), pinentry (T2), askpass+docs (T3) — all deferred-wiring items from item 2 inventory mapped.
- Review Focus mapping: secret leakage → T1 wire-shape tests + Debug redaction; prompt hang → T1 timeout/cancel pins + T2 assuan cancel; socket hygiene → T2/T3 server tests.
- Proportion: three tasks split relay/server×2; assuan + askpass protocols are the long poles, inventoried before code.
