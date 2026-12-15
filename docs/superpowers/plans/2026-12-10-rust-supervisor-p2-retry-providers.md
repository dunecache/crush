# Rust Supervisor P2 — Retry + Real Providers Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the stub provider with real HTTP+SSE LLM clients (OpenAI-compatible + Anthropic) and port Crush's OpenCode-inspired retry policy into the Rust supervisor, so a configured workspace streams real completions with correct 429/backoff/cancel behavior.

**Architecture:** `ProviderError` gains status/header/retryable fields; a pure `retry` module ports Go `retryPolicy`/`retryReason` semantics (OpenCode `SessionRetry.delay` + `Effect.retry` shape, Crush 8s cap). The supervisor's step execution wraps provider streaming in an attempt loop with token/interrupt-select waits and `agent_retry` SSE events. Protocol clients sit behind the existing `Provider` trait over a shared reqwest SSE transport; per-run resolution reads the synced config snapshot (selected model + provider entry).

**Tech Stack:** Rust 1.99.1, tokio, reqwest (stream + rustls-tls; fallback native-tls if ring fails to build on-device), httpdate (cached locally), serde/serde_json. Tests: hand-rolled tokio mock HTTP/SSE servers in Rust tests (no new dev-deps beyond reqwest/httpdate).

**Spec:** `docs/plans/rust-execution-supervisor.md` (P2 phasing + decisions) ·
Retry reference: `internal/agent/retry.go` (Crush-owned OpenCode port, the semantic source of truth) and `docs/plans/opencode-parity-todos.md` items 21–28 (OpenCode `retry.ts`/`processor.ts`/`status.ts`/`error.ts` mapping)

## Global Constraints

- Retry policy defaults come from config getters already in `supervisor/src/config_sync.rs`: attempts `0` = unlimited, initial delay 2s, max delay 8s. Header waits (`retry-after-ms` > `retry-after` seconds/HTTP-date) may only *shorten* the schedule; every wait capped at `max_delay` (≤8s by default — Crush cap wins over OpenCode's 30s; spec decision).
- Never retry: 401/`AuthError`, context-overflow (compaction owns it), `context.Canceled`/`DeadlineExceeded` equivalents (token cancelled or status 0 + "canceled" transport error from our own abort).
- Every retry wait `select!`s on run token (abort) and the per-session retry-interrupt token (new prompt accepted → wait ends, next attempt starts immediately; existing queue-fold then applies).
- Retry status is published as `agent_event` SSE with `type:"agent_retry"`, `retry_attempt` = failed attempt, `retry_next` = Unix ms; cleared (attempt 0) on the next attempt/success path per Go `reportRetry` semantics.
- P2 retry scope: retried failures are call-setup errors and error parts **before the first streamed part**. A mid-stream error after text was emitted surfaces as the run error (no re-stream duplication) — named limitation, pinned by test.
- Tool dispatch stays gated on `Finish{reason=="tool_use"}`; clients accumulate tool-call deltas and emit complete `ToolCall` parts only before that Finish. No tool execution in P2 (P4).
- Provider resolution: protocol kind from provider entry `type` (`anthropic` → Anthropic; anything else/missing → OpenAI-compatible per `ProviderConfig.Type` default). API key: literal, or `$VAR`/`${VAR}` env expansion only (`$(cmd)` shell expansion NOT ported — would execute commands). `disable:true` or OAuth-only entry or missing base_url for unknown kind → existing not-configured error path (never hang).
- Stub selection unchanged: `CRUSH_SUPERVISOR_STUB` truthy wins over real resolution. Bedrock deferred. Windows behavior unchanged (Go fallback).
- `cargo fmt` + `cargo clippy --all-targets -- -D warnings` clean; semantic commits (`feat(supervisor):`, `fix(supervisor):`). Go commands need `LD_PRELOAD= ` prefix on this device.
- Error-body parsing ports `internal/agent/liteprovider/transport/transport.go:227` (`parseErrorBody`): Anthropic envelope, OpenAI envelope (object or string), flat object, raw-text fallback. Response bodies capped at 64 KiB when read for errors.

## Review Focus

1. **Absurd `Retry-After` (6600s, `retry-after-ms` overflow, past/garbage dates)** — a reasonable user expects the run to retry within the 8s policy cap or fall back to exponential, never hang for hours. Pinned in Task 1 table tests.
2. **Cancel or new prompt during a long retry wait** — Esc must abort at once; a fresh prompt must cut the wait short and fold in. Session must never sit in an unwatched countdown. Pinned in Task 2 tests.
3. **401 or context-overflow misclassified as retryable** — would loop forever (unlimited attempts) burning quota and never surfacing the real error/compaction. Auth errors must surface immediately with `provider_id`. Pinned in Task 1 + Task 2 tests.
4. **Mid-stream failure after partial text** — retrying would duplicate emitted text into the transcript. Must surface the error once (Task 2 test pins single assistant error finish, no retry events after first part).
5. **Malformed SSE / non-JSON error bodies / split chunks** — must map to a `ProviderError` preserving status, never panic/hang/silently end turn as success. EOF-without-Finish is an error, not `end_turn`. Pinned in Tasks 3–4 mock tests.

## File Structure

```
supervisor/src/retry.rs            # NEW: RetryPolicy, header parse, classification, RetryStatus
supervisor/src/transport.rs        # NEW: reqwest SSE POST + error mapping (parse_error_body port)
supervisor/src/openai_provider.rs  # NEW: OpenAI-compatible chat-completions streaming client
supervisor/src/anthropic_provider.rs # NEW: Anthropic Messages streaming client
supervisor/src/provider.rs         # MODIFY: ProviderError gains status/headers/retryable; resolve_provider()
supervisor/src/supervisor.rs       # MODIFY: retry attempt loop in step execution, retry-interrupt registry, agent_retry publishes
supervisor/Cargo.toml              # MODIFY: reqwest, httpdate
supervisor/tests/e2e_wire.rs       # EXTEND: mock-upstream 429→retry→success + cancel-during-wait cases
```

### Task 1: ProviderError enrichment + retry policy core

**Files:**
- Create: `supervisor/src/retry.rs`
- Modify: `supervisor/src/provider.rs:65-100` (ProviderError), `supervisor/src/lib.rs` (pub mod retry), `supervisor/Cargo.toml` (httpdate)
- Test: unit tests in `supervisor/src/retry.rs`

**Interfaces:**
- Consumes: `ConfigSnapshot::{retry_max_attempts() -> i64, retry_initial_delay() -> Duration, retry_max_delay() -> Duration}` (`config_sync.rs`, getters added Task 5 with Go defaults 0/2s/8s); `ProviderError` from Task 8.
- Produces:
  - `ProviderError { title: String, message: String, status: u16, headers: Vec<(String,String)>, transport_retryable: bool }` — `status 0` = no HTTP status (transport/stream error); headers stored lowercased-name. Existing constructors `new()`/`provider_not_configured()` keep working (status 0, empty headers, transport_retryable false). New: `ProviderError::http(status, title, message, headers)`, `fn header(&self, name:&str)->Option<&str>` (case-insensitive), `fn is_auth(&self)->bool` (status==401).
  - `retry::RetryPolicy { max_attempts: i64, initial_delay: Duration, max_delay: Duration }` with `from_config(&ConfigSnapshot) -> Self` (clamp: attempts<0→0; initial<=0→2s; max<=0→30s then `min(max, 8s)` — mirror Go `newRetryPolicy` exactly, `retry.go:51-67`), `exhausted(&self, attempt: u64)->bool`, `delay(&self, attempt: u64, err:&ProviderError)->Duration`.
  - `retry::retry_reason(err:&ProviderError) -> Option<String>` — Some(reason) iff retryable; ports `retry.go:358-452`: auth (401) → None; overflow (status 400/413 with empty body-text heuristic OR message contains `context_length_exceeded`/`prompt too long`/`maximum context length`/`exceeds context window`) → None; primary: `transport_retryable` or status∈{408,409,429,5xx} → Some(reason text, "Provider is overloaded" if message contains "overloaded"); else text heuristics ("rate limit", "too many requests", "rate increased too quickly") and JSON heuristics (`error.type=="too_many_requests"`, `error.code` contains "rate_limit" → "Rate Limited", code contains "exhausted"/"unavailable" → overloaded).
  - `retry::retry_header_delay(err:&ProviderError) -> Option<Duration>` — `retry-after-ms` (float ms) wins over `retry-after` (float seconds, else HTTP-date via httpdate crate; past date → None); clamp each parsed value to i32-ms max (`maxRetryDelay` port).
  - `retry::RetryStatus { attempt: u64, message: String, next_unix_ms: i64 }`.

- [ ] **Step 1: Write failing tests** — table tests ported from `internal/agent/retry_test.go` + Go policy cases: header precedence (`retry-after-ms:700000` beats `retry-after:50` → capped by policy max), seconds parse, HTTP-date future (delay ≤ max_delay), past date → exponential fallback, garbage → fallback; `Retry-After: 6600` → delay == max_delay (8s default); headerless attempts 1,2,3 → 2s,4s,8s (capped); attempts=3 → exhausted at 3; classification: 401→None, overflow message→None, 429→Some, 500→Some, plain "rate limit exceeded" text→Some, JSON `{"error":{"code":"rate_limit_exceeded"}}`→Some("Rate Limited"), transport flag→Some, unknown 400→None.
- [ ] **Step 2: Run to verify failure** — Run: `cargo test --manifest-path supervisor/Cargo.toml retry::`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** `retry.rs` as a direct port (read `internal/agent/retry.go` lines 19-475 first; keep constants `MAX_RETRY_DELAY_MS = i32::MAX`, policy cap 8s). Extend `ProviderError` additively; fix compile fallout in `supervisor.rs` matches.
- [ ] **Step 4: Run tests** — Run: `cargo test --manifest-path supervisor/Cargo.toml` (full suite). Expected: PASS incl. all pre-existing tests.
- [ ] **Step 5: Commit** — `feat(supervisor): add retry policy core and provider error status/headers`

### Task 2: Supervisor retry loop with interruptible waits + agent_retry events

**Files:**
- Modify: `supervisor/src/supervisor.rs` (step execution around `provider.stream(...)` at ~1369; accept path interrupt hook), `supervisor/src/provider.rs` (`ProviderCtx` gains `retry_interrupt: CancellationToken`)
- Test: unit/integration tests in `supervisor/src/supervisor.rs` + `supervisor/tests/e2e_wire.rs`

**Interfaces:**
- Consumes: Task 1 `RetryPolicy::from_config/delay/exhausted`, `retry_reason`, `RetryStatus`; Task 6 broker `publish` (lossy ok for status) + Task 5 registry config snapshot access (pattern of `selected_model()`).
- Produces: attempt loop semantics in step execution: attempt N calls `provider.stream()`; a call error OR an `Error` part received **before any other part was emitted this attempt** goes through `retry_reason`; if Some and not exhausted → publish `agent_retry` (`AgentEvent{type:agent_retry, retry_attempt:N, retry_next:now+delay}` via broker payload `agent_event`), wait `delay` selecting on run token (abort run as cancelled) / retry-interrupt token (proceed immediately) / timer; then next attempt. On entering an attempt >1 or success, publish clearing status (attempt 0) best-effort. Mid-stream error (≥1 part emitted) → existing error finish path, no retry. Interrupt registry: `SupervisorState.retry_interrupts: HashMap<session_id, CancellationToken>`; fresh token registered at each wait; the accept path (new prompt for busy session) cancels the currently-registered token (parity `interruptRetryWait`, `retry.go:229`). Token setup for `provider.stream().await` itself: race the future against run token (cancel during setup aborts promptly — final-review P2 entry criterion).

- [ ] **Step 1: Write failing tests** — scripted test provider (in-test impl of `Provider`): fails twice with 429 `retry-after-ms: 1` then streams "ok"+finish. Assert: final assistant text "ok", exactly one RunComplete (success), broker captured ≥1 `agent_retry` with attempt 1, no duplicate text. Cancel-during-wait: provider always 429 with 30s header (capped 8s), cancel at ~100ms → cancelled RunComplete within 1s, exactly one terminal, ≤2 provider calls. New-prompt interrupt: always-429 provider, queue second prompt mid-wait → wait cut short (next attempt begins <1s after queueing), queued prompt folds per existing semantics. Mid-stream error: emits Text then Error(429) → no retry (provider call count 1), run error surfaced once.
- [ ] **Step 2: Run to verify failure** — Run: `cargo test --manifest-path supervisor/Cargo.toml retry`. Expected: FAIL (loop missing; provider called once).
- [ ] **Step 3: Implement** loop + interrupt registry + ctx field; keep Turbofish: retry reads policy fresh per run from snapshot (config changes apply next run). EOF without Finish from a stream → treat as `ProviderError{status:0, message:"provider stream ended without finish"}` non-retryable (transport_retryable=false) instead of success (Review Focus 5).
- [ ] **Step 4: Run tests** — full cargo suite PASS; clippy clean.
- [ ] **Step 5: Commit** — `feat(supervisor): retry loop with interruptible waits and agent_retry events`

### Task 3: HTTP transport + OpenAI-compatible streaming client

**Files:**
- Create: `supervisor/src/transport.rs`, `supervisor/src/openai_provider.rs`
- Modify: `supervisor/Cargo.toml` (reqwest: `default-features=false, features=["stream","rustls-tls"]`; fallback `native-tls` if ring build fails on-device — record choice in commit body), `supervisor/src/lib.rs`
- Test: `supervisor/tests/provider_http.rs` (new; hand-rolled tokio mock servers)

**Interfaces:**
- Consumes: Task 1 `ProviderError` fields; Task 8 `Provider`/`ProviderRequest`/`ProviderPart`/`Usage`.
- Produces:
  - `transport::Transport { client: reqwest::Client }`, `Transport::new()`, `post_sse(&self, url:String, headers:Vec<(String,String)>, body:serde_json::Value, token:&CancellationToken) -> Result<SseStream, ProviderError>` where `SseStream = Pin<Box<dyn Stream<Item=Result<String,ProviderError>>+Send>>` yields each SSE `data:` payload (multi-line data joined `\n`; comments/`:` keepalives skipped; CRLF handled; `[DONE]` yielded verbatim for caller to stop). Non-2xx: read ≤64KiB body, headers lowercased, `ProviderError::http(status, title_for_status(status), message, headers)` with message from `parse_error_body` port (both envelopes + flat + raw). Send raced against token.
  - `parse_error_body(body:&[u8]) -> (String,String)` (message,error_type) porting `transport.go:227-267`; `title_for_status(u16)->String` (401 Unauthorized, 403 Forbidden, 404 Not Found, 408 Request Timeout, 409 Conflict, 429 Too Many Requests, 5xx Provider error, else Provider error).
  - `openai_provider::OpenAiProvider { transport: Arc<Transport>, base_url: String, api_key: String, model: String }` implementing `Provider`: POST `{base_url}/chat/completions` (trim trailing `/`), `Authorization: Bearer {api_key}` (omitted if empty), body `{model, stream:true, messages}`; messages = transcript text turns (user/assistant `Text` parts only; other parts skipped in P2) + final `{role:"user", content:req.prompt}` (skip final if transcript already ends with identical user text? No — transcript predates this turn's user msg per Task 8 contract, always append). Parse chunks: `choices[0].delta.content` → Text; `delta.tool_calls[]` accumulate by `index` (id/name/arguments concat); `finish_reason` stop→`end_turn`, tool_calls→`tool_use`, length→`max_tokens`, content_filter→`content_filter` (others → surface as error finish via existing supervisor mapping: pass reason through verbatim prefixed `provider stopped` handling stays supervisor-side); emit accumulated ToolCalls just before Finish; `usage{prompt_tokens,completion_tokens,total_tokens}` from final chunk when present. `{error:{...}}` chunk → Error part (parsed message, status 0).
  - `openai_provider::new(base_url, api_key, model) -> OpenAiProvider` (transport shared via `Transport::shared()` OnceLock).

- [ ] **Step 1: Write failing tests** — mock server cases: (a) text chunks "Hel"+"lo"+[DONE] → parts Text(Hel),Text(lo),Finish(end_turn, usage). (b) tool_calls split across 3 chunks (index 0, arguments fragments) with finish tool_calls → single ToolCall{joined input} emitted before Finish(tool_use). (c) HTTP 429 `{error:{message:"rate limited",type:"rate_limit_error"}}` + `retry-after-ms: 250` header → Err ProviderError{status:429, header present, message contains "rate limited"}. (d) HTTP 500 non-JSON body "oops" → message "oops", status 500. (e) chunk split mid-line across TCP writes still parses.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml --test provider_http openai`. Expected: FAIL (modules missing / dep fetch error → if reqwest fetch/build impossible on device, STOP and report BLOCKED with exact error; do not hand-roll TLS).
- [ ] **Step 3: Implement** transport + client per interfaces; token race on send; body cap on error reads.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): http transport and OpenAI-compatible streaming provider`

### Task 4: Anthropic Messages streaming client

**Files:**
- Create: `supervisor/src/anthropic_provider.rs`
- Modify: `supervisor/src/lib.rs`
- Test: `supervisor/tests/provider_http.rs` (anthropic cases)

**Interfaces:**
- Consumes: Task 3 `Transport`/`post_sse`/`parse_error_body`; Task 8 provider types. Reference: `internal/agent/liteprovider/anthropic/stream.go` event handling.
- Produces: `anthropic_provider::AnthropicProvider { transport, base_url, api_key, model, max_tokens: i64 }` implementing `Provider`: POST `{base_url}/v1/messages`, headers `x-api-key`, `anthropic-version: 2023-06-01`, `content-type: application/json`; body `{model, max_tokens, stream:true, messages}` (transcript text turns; final user = req.prompt; no system field in P2). Event payloads by `type`: `message_start` → capture `message.usage.input_tokens`, ignore otherwise; `content_block_start` with `content_block.type=="tool_use"` → start accumulation (index=block position, id, name); `content_block_delta` `delta.type=="text_delta"` → Text; `"input_json_delta"` → append `partial_json` to that tool block; `content_block_stop` → flush that tool call as ToolCall part (before Finish); `message_delta` → `delta.stop_reason` map (`end_turn`/`tool_use`/`max_tokens`/`stop_sequence`→`end_turn`, `pause_turn`→pass through) → Finish(usage{input from start, output from message_delta.usage.output_tokens}); `error` event → Error part with title map (`overloaded_error`→"Provider is overloaded", `rate_limit_error`→"rate limit exceeded", else "provider stream error"); `ping` ignored. `new(base_url, api_key, model, max_tokens)`.

- [ ] **Step 1: Write failing tests** — mock SSE sequences: (a) message_start→content_block_start(text)→deltas "Hel"+"lo"→content_block_stop→message_delta(end_turn, usage out=5)→message_stop → Text parts + Finish(end_turn, usage in/out). (b) tool_use block with two input_json_delta fragments → one ToolCall with joined JSON before Finish(tool_use). (c) error event overloaded → Error part title "Provider is overloaded", no Finish. (d) HTTP 429 Anthropic envelope → Err status 429 message from envelope. (e) stream ends without message_delta → stream ends (supervisor EOF rule from Task 2 applies; client simply ends).
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml --test provider_http anthropic`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** per interface; unknown event types skipped (log-free), unknown delta types skipped.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): Anthropic Messages streaming provider`

### Task 5: Provider resolution from config snapshot + per-run selection

**Files:**
- Modify: `supervisor/src/provider.rs` (`resolve_provider`, `provider_from_env` unchanged for stub), `supervisor/src/supervisor.rs` (per-run provider selection in step execution; `selected_model` extended), `supervisor/src/main.rs` (construction unchanged — supervisor resolves per run)
- Test: unit tests in `provider.rs` (resolution) + existing supervisor harness tests adapted

**Interfaces:**
- Consumes: Tasks 3–4 constructors; workspace snapshot via registry (pattern: `selected_model()` reads `models.large`); env for key expansion.
- Produces:
  - `provider::resolve_provider(snapshot:&serde_json::Value, selected:&serde_json::Value) -> Result<Arc<dyn Provider>, ProviderError>` where selected = `models.large` object `{model, provider, max_tokens?, ...}`. Steps: provider_id = selected.provider (empty → `provider_not_configured()`); entry = snapshot.providers[provider_id] (missing → not configured); entry.disable==true → not configured; kind = entry.type: `"anthropic"` → Anthropic else OpenAI-compat; base_url = entry.base_url else default (`anthropic`→`https://api.anthropic.com`, `openai`→`https://api.openai.com/v1`, other kind with empty base → not configured error naming provider); api_key = expand_env(entry.api_key) (`$VAR`/`${VAR}` from process env; unresolved var → empty string) — OAuth-only entry (oauth present, api_key empty) → not configured (deferred); max_tokens = selected.max_tokens (i64>0) else 8192 (Anthropic only).
  - Supervisor step execution: if stub env → injected provider (unchanged); else `resolve_provider(snapshot, selected_model_value)` per run; Err → existing not-configured error path (errored RunComplete with provider_id from selected model, title preserved). Add `selected_model_value()` returning cloned `models.large` Value (keep tuple `selected_model()` for message stamping).
  - 401 handling: resolution/retry never refreshes; supervisor error path already stamps `provider_id` on agent error events (Task 8) — verify and keep.

- [ ] **Step 1: Write failing tests** — resolution table: anthropic entry (type anthropic, `$ANTH_KEY` env set) → AnthropicProvider with expanded key; openai entry literal key + no base_url → default `https://api.openai.com/v1`; openai-compat custom (type openai, base_url `http://localhost:9/v1`) → that base; missing provider entry → Err not-configured; disable:true → Err; `$MISSING_VAR` → empty key still constructs (server will 401 — resolution succeeds; pin this choice); oauth-only → Err. Supervisor test: snapshot with openai-compat pointing at mock (from Task 3 test helper) → run streams mock reply end-to-end through wire-level harness (no stub env).
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml resolve_provider`. Expected: FAIL (fn missing).
- [ ] **Step 3: Implement** resolution + per-run selection; remove/replace fixed-provider use in step path (keep injected provider field for stub/tests).
- [ ] **Step 4: Run tests** — full suite PASS; clippy clean.
- [ ] **Step 5: Commit** — `feat(supervisor): resolve real providers from workspace config per run`

### Task 6: P2 parity gate + docs

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (status: P2 implemented), `docs/plans/README.md` (board row)
- Test: full gate (below)

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: verified gate evidence; updated status docs. No new behavior (fixes only if gate exposes defects — separate fix commits).

- [ ] **Step 1: Run the full gate** — `cargo test --manifest-path supervisor/Cargo.toml`; `cargo clippy --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`. Expected: all PASS.
- [ ] **Step 2: Manual smoke against local mock upstream** — scripted Python (or Rust test binary) HTTP server on localhost: first POST → 429 (`retry-after-ms: 200`), second → SSE OpenAI chunks "Hello"+" from P2" + finish; run `crush run` (Go client) with `CRUSH_SUPERVISOR=rust`, stub OFF, workspace config pointing openai-compat provider at the mock (via config file or config/set); assert stdout contains greeting once, stderr/log shows retry scheduled then success, exit 0. Also curl-level check that `agent_retry` SSE frame appeared. Record commands+rpi output tail in report.
- [ ] **Step 3: Update docs** — design Status → "P2 implemented (OpenAI-compat + Anthropic; Bedrock deferred)"; board row likewise; limitations list updated (remove stub-only/provider-501-for-execution lines that P2 closes; keep config-persistence/timers/manual-install lines).
- [ ] **Step 4: Commit** — `docs(plans): mark rust supervisor P2 implemented` (plus `fix(...)` commits first if gate found defects).

## Follow-on plans (unchanged)

- **P3 — Shell + background jobs**, **P4 — Tools**, **P5 — Subagents/lifecycle + default flip** as named in `docs/plans/rust-execution-supervisor.md`. Google-family/Azure/Vercel/OpenRouter clients and OpenAI Responses API are P2 follow-ons within the provider seam (additive `Provider` impls; Bedrock remains excluded until SigV4/eventstream port).

## Self-Review

- **Spec coverage:** P2 phasing (retry tables, header fixtures, liteprovider error fixtures) → Tasks 1–2 + 3/4 error cases; providers OpenAI-compat+Anthropic → Tasks 3–4; resolution/selection → Task 5; gate → Task 6. OpenCode inspiration: delay/retryable/policy + status surfacing ported via Go `retry.go` (itself the OpenCode port) with Crush's locked 8s cap retained.
- **Step scan:** each task ends with runnable tests + commit; signatures pinned where later tasks consume them (`ProviderError` fields Task 1 → all; `RetryPolicy` Task 1 → Task 2; `Transport::post_sse` Task 3 → Task 4; constructors Tasks 3–4 → Task 5). No bodies dictated.
- **Type consistency:** `ProviderPart::Error(ProviderError)`, `Finish{reason,usage}`, `ProviderCtx.retry_interrupt`, `resolve_provider(snapshot, selected)` used identically across tasks.
- **Review Focus:** items map to Task 1 (absurd headers), Task 2 (cancel/interrupt mid-wait, 401/overflow short-circuit, mid-stream no-retry), Tasks 3–4 (malformed SSE/error bodies, EOF-no-finish via Task 2 rule).
- **Risks owned by builder:** reqwest TLS backend choice on Termux (rustls+ring vs native-tls) and offline fetch availability — Task 3 Step 2 has explicit BLOCKED exit instead of hand-rolled TLS.
