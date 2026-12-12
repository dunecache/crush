# Rust Supervisor — Providers Completion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the provider gaps left after P2: Google AI Studio, Azure OpenAI, OpenAI Responses API, and AWS Bedrock (Anthropic InvokeModel, SigV4 + eventstream) clients in Rust, plus OpenRouter/Vercel default endpoints — so every provider Go's lite stack serves also works in Rust mode.

**Architecture:** New `Provider` implementations per protocol beside the existing OpenAI-compat/Anthropic clients, sharing the P2 transport (SSE for Google/Azure/Responses; a new eventstream-framed POST for Bedrock whose decoded chunk payloads feed the existing Anthropic payload parser). Resolution gains kind routing (`google`, `azure`, `bedrock`, Responses selection for OpenAI) and id-based default base URLs.

**Tech Stack:** Rust 1.99.1, tokio, reqwest (existing), new crates `sha2` + `hmac` (SigV4). Mock servers in Rust tests incl. hand-framed AWS eventstream bytes.

**Spec:** `docs/plans/rust-execution-supervisor.md` (provider follow-ons; Bedrock deferred note) · Go references: `internal/agent/liteprovider/{google,azure,openai,anthropic/bedrock,openrouter,vercel}/*.go`, `internal/agent/liteprovider/transport/transport.go`.

## Global Constraints

- Error mapping, retry classification, tool gating, and exactly-one-terminal semantics unchanged: every client maps HTTP errors through the shared transport parser; mid-stream errors surface once (pre-first-part retries via existing loop).
- Tool calls: accumulate per protocol, emit complete `ToolCall` parts only before `Finish{tool_use}` (existing contract); usage captured where the protocol reports it.
- Secrets: API keys only from snapshot/env expansion (P2 rules); Bedrock credentials ONLY from process env (`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`/`AWS_REGION`|`AWS_DEFAULT_REGION`, or `AWS_BEARER_TOKEN_BEDROCK`) — never from client-editable snapshot fields beyond region host override in `base_url`. Authorization material never logged; Bedrock error bodies capped like transport (64KiB).
- Vertex (service-account OAuth2) is **deferred**: google kind with Vertex-shaped config (project/location in base_url or oauth present) → clean not-configured error naming the gap. AI Studio API-key path ships.
- Responses selection: `selected.provider_options.api == "responses"|"chat"` wins; else model-id prefix heuristic (`gpt-5`, `o1`, `o3`, `o4` → Responses; else Chat). Documented heuristic deviation from Go capability negotiation.
- Defaults by provider id when `base_url` empty: `openrouter` → `https://openrouter.ai/api/v1`, `vercel` → `https://ai-gateway.vercel.sh/v1` (beside existing openai/anthropic defaults).
- fmt+clippy clean; semantic commits. Go test commands need `LD_PRELOAD=`.

## Review Focus

1. **Bedrock SigV4 signature errors are opaque 403s** — canonical request construction (host, content-type, x-amz-date/target headers) must be exact; mock test recomputes/verifies signature shape. A wrong signature must surface as provider error, never retry-loop forever (403 non-retryable via classifier).
2. **Eventstream framing desync** — partial frames across TCP chunks, CRC fields, `:event-type` headers; decoder must resync/benefit from length-prefixed framing and error cleanly on garbage, never panic/hang.
3. **Google finishReason/usage mapping drift** — truncated streams (no finish) must error like OpenAI path (P2 I2 rule), not silent success.
4. **Azure deployment URL mangling** — user-supplied azure base URLs in several shapes (resource host only, full deployment URL, with/without api-version); parse must not double-append or drop query.
5. **Responses mid-stream tool-call args** — function_call_arguments delta concatenation by item id; completed event is the only Finish source (status completed/incomplete mapping per responses.go).

## File Structure

```
supervisor/src/google_provider.rs    # NEW: AI Studio streamGenerateContent client
supervisor/src/responses_provider.rs # NEW: OpenAI Responses client
supervisor/src/bedrock_provider.rs   # NEW: Bedrock InvokeModel (SigV4 + eventstream decode)
supervisor/src/transport.rs          # MODIFY: auth-style/query support; post_eventstream method
supervisor/src/openai_provider.rs    # MODIFY: Azure variant (api-key header + api-version query)
supervisor/src/provider.rs           # MODIFY: resolve kinds google/azure/bedrock/responses + id defaults
supervisor/tests/provider_http.rs    # EXTEND: per-protocol mock cases
```

### Task 1: Google AI Studio streaming client

**Files:**
- Create: `supervisor/src/google_provider.rs`
- Modify: `supervisor/src/lib.rs`, `supervisor/src/provider.rs` (kind `google` → GoogleProvider; default base `https://generativelanguage.googleapis.com`)
- Test: `supervisor/tests/provider_http.rs` (google cases)

**Interfaces:**
- Consumes: P2 `Transport::post_sse`, `Provider` trait, Go `liteprovider/google/google.go` (request build ~256-310, stream parse).
- Produces: `google_provider::GoogleProvider::new(base_url, api_key, model)` implementing `Provider`: POST `{base}/v1beta/models/{model}:streamGenerateContent?alt=sse`, header `x-goog-api-key` (omitted if empty), body per Go (`contents[{role: user|model, parts:[{text}|{functionCall}]}]`, `generationConfig` passthrough of maxOutputTokens when selected carries it — builder mirrors Go request build). Parse SSE payloads: `candidates[0].content.parts[]` (`text` → Text; `functionCall{name,args}` accumulate by index → ToolCall at finish), `candidates[0].finishReason` (STOP→end_turn, MAX_TOKENS→max_tokens, SAFETY/RECITATION→pass through verbatim reason string mapped by supervisor), `usageMetadata{promptTokenCount,candidatesTokenCount,totalTokenCount}` → Usage. `{error:{...}}` payload/HTTP via transport parser. Vertex-shaped base (contains `projects/` or entry oauth present) → resolution error (Task 3 wiring asserts; client itself just takes base_url).
- Resolution: `entry.type=="google"` → GoogleProvider; missing base_url → default above; `oauth` present + empty api_key → not-configured (Vertex deferral) unless base is AI-Studio-shaped with key.

- [ ] **Step 1: Write failing tests** — mock: (a) two text chunks + STOP + usage → parts+Finish(end_turn,usage). (b) functionCall part split (two parts same call across chunks is not a thing — single part per chunk; emit accumulated before Finish tool_use-equivalent `STOP` with functionCall present → supervisor maps finish reason STOP; Go maps to tool_calls finish — implementer reads google.go finish mapping and mirrors: if any functionCall seen, finish reason `tool_use`). (c) HTTP 429 google error envelope → ProviderError status 429 via transport. (d) stream close without finishReason → ends without Finish (supervisor EOF error rule applies).
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml --test provider_http google`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** per Go stream.go/google.go parse rules (read fully first).
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): Google AI Studio streaming provider`

### Task 2: Azure OpenAI variant + OpenAI Responses client

**Files:**
- Create: `supervisor/src/responses_provider.rs`
- Modify: `supervisor/src/openai_provider.rs` (auth/query variant), `supervisor/src/transport.rs` (query params on post_sse), `supervisor/src/provider.rs` (kinds `azure`, Responses selection)
- Test: `supervisor/tests/provider_http.rs` (azure + responses cases)

**Interfaces:**
- Consumes: P2 OpenAI chat client/parser; Go `liteprovider/azure/azure.go` (parseAzureURL:144-152, api-version query wiring :62-65, default apiVersion — implementer reads) and `liteprovider/openai/responses.go` (event handling :639-723, prompt build in responses_prompt.go).
- Produces:
  - Azure: `OpenAiProvider` gains `auth: Bearer|ApiKey` + `query: Vec<(String,String)>`. Azure construction (in resolution): parse entry.base_url via Go `parseAzureURL` port (bare host → `https://{host}/openai/deployments/{deployment}` where deployment = selected model id; full URL passthrough normalized); ensure `api-version` query (Go default value read from azure.go); deployment path inserted when base lacks `/deployments/`. Header `api-key` instead of Authorization.
  - Responses: `responses_provider::ResponsesProvider::new(transport, base_url, api_key, model)` POST `{base}/responses` `{model, input:[{role,content:[{type:"input_text",text}]}], stream:true, tools:[{type:"function",name,description,parameters}]}`; events: `response.output_text.delta` (delta string) → Text; `response.function_call_arguments.delta` accumulate by `item_id`; `response.output_item.done` function_call → completed ToolCall{call_id→id, name, arguments(complete)}; `response.completed` → Finish (status completed→tool_use if any function calls else end_turn; incomplete→max_tokens-ish passthrough per responses.go; usage from `response.usage{input_tokens,output_tokens,total_tokens}`); `response.failed`/`error` → Error part. Transcript: prior tool results as `{type:"function_call_output", call_id, output}` input items; assistant function calls as `function_call` items (mirror responses_prompt.go shapes).
  - Selection in resolution: kind openai/azure with Responses chosen per Global Constraints heuristic/provider_options → ResponsesProvider (auth style follows kind: azure → api-key header too).

- [ ] **Step 1: Write failing tests** — Azure mock: assert path contains `/openai/deployments/{model}/chat/completions`, `api-version` query present (Go default), `api-key` header, no Authorization; bare-host base_url normalization; full-URL passthrough no double-append. Responses mock: output_text deltas → Text; function_call_arguments deltas split → joined ToolCall before Finish(tool_use) on completed; completed w/o calls → end_turn + usage; failed event → Error part.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml --test provider_http azure responses`. Expected: FAIL.
- [ ] **Step 3: Implement** per interfaces; read Go files fully first.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): Azure OpenAI variant and OpenAI Responses provider`

### Task 3: Bedrock InvokeModel client (SigV4 + eventstream)

**Files:**
- Create: `supervisor/src/bedrock_provider.rs`
- Modify: `supervisor/src/transport.rs` (eventstream POST), `supervisor/src/lib.rs`, `supervisor/Cargo.toml` (`sha2`, `hmac`), `supervisor/src/provider.rs` (kind `bedrock`)
- Test: `supervisor/tests/provider_http.rs` (bedrock cases with hand-framed eventstream bytes)

**Interfaces:**
- Consumes: Anthropic payload parser (extract/reuse the payload→parts mapping from `anthropic_provider.rs` — refactor into shared fn if clean, else duplicate minimal mapping with comment); Go `liteprovider/anthropic/bedrock.go` (endpoint build :139-148, sseTranslatingBody :237-330 translate rules) + `anthropic/{request,stream}.go` body shape (`anthropic_version: bedrock-2023-06-01`).
- Produces:
  - `transport::post_eventstream(url, headers, body, token) -> Result<Stream<Item=Result<Vec<u8>,ProviderError>>, ProviderError>` yielding each event message payload bytes (chunk JSON). Response must be `application/vnd.amazon.eventstream` (else error mapping via status/body like SSE path). Frame decode: preamble (total_length u32be, headers_length u32be, prelude_crc u32), headers (name_len u8, name, type u8, value per type: string len u16 / bytes / int32 / bool... implement types Go decoder emits: string(7?) — implementer reads AWS eventstream spec as implemented in Go bedrock.go translate + aws-sdk constants: `:message-type` event/exception/error, `:event-type`, `:content-type`), payload, message_crc u32 (verify? Go decoder verifies CRCs — implement CRC32 (IEEE) check and error on mismatch). Partial frames across chunks buffered.
  - `bedrock_provider::BedrockProvider::new(transport, region, model, credentials)` where credentials resolved at construction from env: bearer (`AWS_BEARER_TOKEN_BEDROCK`) preferred if set (Authorization: Bearer), else SigV4 key id/secret/session token. POST `https://bedrock-runtime.{region}.amazonaws.com/model/{model}/invoke-with-response-stream`, `content-type: application/json`, body = Anthropic messages payload (reuse anthropic request builder with `anthropic_version` field). SigV4: canonical request (POST, uri, query empty, headers content-type;host;x-amz-date (+x-amz-security-token), signed headers list, payload hash), string-to-sign scope `{date}/{region}/bedrock/aws4_request`, HMAC chain — implement with sha2/hmac crates. Chunk payloads (`{"type":"content_block_delta",...}` Anthropic events) fed through existing anthropic payload mapping; exception/error frames → Error part with exception type message.
  - Resolution: kind `bedrock` → region from entry.base_url host (`bedrock-runtime.{region}...`) if present else env `AWS_REGION`/`AWS_DEFAULT_REGION` else `us-east-1`; no credentials env and no bearer → resolution currently constructs provider whose calls fail fast? Decide: resolution error not-configured naming missing AWS credentials (cleaner, pinned by test).

- [ ] **Step 1: Write failing tests** — mock HTTP server: (a) assert Authorization header starts `AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/…/us-east-1/bedrock/aws4_request` and contains `SignedHeaders=content-type;host;x-amz-date`, body has anthropic_version; respond with hand-framed eventstream (chunk event with Anthropic text_delta JSON + message_stop) → Text+Finish parts. (b) exception frame → Error part. (c) garbage/truncated frame → clean ProviderError (no panic/hang, bounded). (d) CRC mismatch frame → error. (e) bearer env set → Authorization Bearer, no SigV4. (f) no creds → resolution error.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml --test provider_http bedrock`. Expected: FAIL (module missing; dep fetch sha2/hmac must succeed — if offline-impossible, STOP BLOCKED with evidence).
- [ ] **Step 3: Implement** decoder + signer + client per interfaces; read Go bedrock.go translate fully first.
- [ ] **Step 4: Run tests** — full suite PASS.
- [ ] **Step 5: Commit** — `feat(supervisor): AWS Bedrock InvokeModel provider with SigV4 and eventstream`

### Task 4: Resolution defaults + kinds wiring + gate/docs

**Files:**
- Modify: `supervisor/src/provider.rs` (id defaults openrouter/vercel; kinds table complete), `docs/plans/rust-execution-supervisor.md`, `docs/plans/README.md`
- Test: resolution unit tests; full gate

**Interfaces:**
- Consumes: Tasks 1–3. Produces: complete kind matrix test: anthropic→Anthropic, google→Google (API-key), azure→AzureOpenAI chat (or Responses per selection), bedrock→Bedrock, openai→Chat/Responses heuristic, openrouter/vercel→OpenAI-compat with default bases, unknown id no base → not-configured. Docs status: providers complete except Vertex auth, Bedrock shipped; limitations (Responses heuristic, Vertex deferred, Bedrock env-creds only).

- [ ] **Step 1: Write failing tests** — resolution matrix incl. openrouter default URL, vercel default URL, Responses heuristic (gpt-5 → ResponsesProvider type-assert via kind enum/resolved struct field the builder exposes for tests), provider_options.api override wins over heuristic, google oauth-only → not-configured.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml resolve_provider`. Expected: FAIL for new rows.
- [ ] **Step 3: Implement** defaults + matrix; update spec limitations/status (Bedrock no longer deferred in Rust; Vertex remains deferred).
- [ ] **Step 4: Run the full gate** — cargo test + clippy; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`. Expected: PASS. Smoke (optional if time-boxed in report): skip live calls (no keys); mock-based tests are the evidence.
- [ ] **Step 5: Commit** — `feat(supervisor): complete provider kind matrix and defaults` + `docs(plans): mark provider gaps closed except Vertex`

## Follow-ons after providers

- **Polish:** CI cargo job + migration drift check in GitHub workflows, supervisor binary packaging in release artifacts (satisfies P5 release gate #6), fixture-corpus port, deflake shell/background timing tests, kill-latency parity.

## Self-Review

- **Spec coverage:** provider follow-ons from P5 closeout (Google/Azure/Responses/Bedrock + OR/Vercel defaults) → Tasks 1–4; Vertex explicitly deferred+documented.
- **Step scan:** constructors/resolution pinned; transport extension (eventstream) scoped to Task 3; no dictated bodies.
- **Type consistency:** all clients implement existing `Provider` trait; resolution returns `Arc<dyn Provider>` as today.
- **Review Focus:** SigV4 (T3 mock header assertions), eventstream desync (T3 garbage/CRC cases), truncated Google stream (T1), Azure URL parse (T2), Responses tool-arg joins (T2).
