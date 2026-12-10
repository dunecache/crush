# Finish liteprovider: port AWS Bedrock onto the lite stack

Date: 2026-12-10
Status: approved (Approach A, reuse split revised after probe)
Worktree: `.worktrees/perf-test-speed` (`perf/test-speed`)

## Context

`liteprovider` ports every provider onto the in-repo HTTP+SSE stack except
AWS Bedrock. `internal/agent/provider_bedrock.go` (`!nobedrock`, no lite
exclusion) routes through `fantasy/providers/bedrock`, an 87-line wrapper
that just sets `useBedrock`/`bedrockRegion` on the fantasy Anthropic
provider. That chain keeps `anthropic-sdk-go` (28 pkgs), `aws-sdk-go-v2`
(59), `smithy-go` (39), `grpc` (84), `protobuf` (33) and otel (31) linked.

Measured with `go list -deps ./...`: default 1,215 packages, plain
`liteprovider` 1,151, pure `liteprovider,nobedrock,nogoogle` 785. The
366-package lite-minus-pure delta is exactly this chain (minus the lite
google package itself under `nogoogle`).

Chosen split (maintainer call, 2026-12-10): reuse the AWS credential
chain, SigV4 signer and EventStream decoder from `aws-sdk-go-v2`;
hand-roll only the Bedrock adaptation glue (URL/body rewrite, auth-mode
selection, SSE translation) that Crush owns in every variant. Runtime
performance is identical either way (same wire work); this only changes
compile/link graph and maintenance surface. Hand-rolling the credential
chain was rejected: `aws-sdk-go-v2/config` is ~6,500 LOC of env/file/SSO/
ECS/IMDS resolution that churns with AWS auth changes, and reimplementing
it in Crush would silently drift. The retained aws/smithy packages under
lite (`config`, `credentials`, `aws/signer/v4`,
`aws/protocol/eventstream`, `smithy-go` transitives, ~60-90 packages)
are the accepted price; the SDK Bedrock path still drops
`anthropic-sdk-go`, `grpc` and `protobuf` entirely.

`liteprovider/anthropic/types_bridge.go` (`liteprovider && !nobedrock`)
aliases lite types to SDK identities only so the SDK Bedrock path can
assert Crush-produced values. Native types (`types_native.go`, gated
`liteprovider && nobedrock`) already exist and register provider types.
Deleting the bridge requires Bedrock to stop using SDK types.

## Reuse vs hand-roll (measured, scratch module)

- `aws/signer/v4` alone: 218 total deps, ~27 aws/smithy packages.
- `config` + `credentials` + `signer/v4` + `protocol/eventstream`:
  291 total, 97 aws/smithy packages, no otel/grpc/protobuf.
- signer+eventstream only (no config): 219 total, 29 aws/smithy.

Decision (maintainer call): **reuse the AWS credential chain and the
EventStream decoder; hand-roll only the Bedrock adaptation glue.**
Hand-rolling the credential chain sorts would mean owning ~6,500 LOC of
`aws-sdk-go-v2/config` behaviour (env, shared files, SSO cache refresh,
ECS/EKS roles, IMDSv2) that churns with every AWS auth change. The
adaptation itself (URL/body rewrite, SSE translation, SDK auth-mode
selection) is Crush-specific glue needed in every variant, and the SDK's
own `bedrock.go` middleware is 401 lines of exactly that glue. Expected
plain-lite size: roughly 850-880 deps (366 dropped, ~60-90 aws/smithy
retained for config+signer+eventstream), versus 785 pure. The retained
~70-90 packages are the price of not owning the credential chain.

## Approach A (revised)

Mirror the Vertex port (`liteprovider/anthropic/vertex.go`): a Bedrock send
path inside the lite Anthropic model. No new provider package.

### New files

1. `internal/agent/liteprovider/anthropic/bedrock.go`
   (`//go:build liteprovider`)
   - Options: `WithBedrock(region string)`, following the fantasy surface
     (`WithBedrock()` + `WithBedrockRegion()` collapsed into one, since the
     lite constructor is ours). Sets `useBedrock`, `bedrockRegion`.
     Name: provider `Name()` stays the lite package identity; the
     coordinator-level key remains `"bedrock"` via `bedrockProviderName`
     (see wiring) — check `LanguageModel` sets `provider: a.options.name`
     from `WithName`, which the lite Bedrock builder passes as `"bedrock"`,
     matching fantasy's `WithName(Name)` in `providers/bedrock`.
   - `sendBedrock(ctx, call, params, stream)` parallel to `sendVertex`:
     - Marshal `messagesRequest` to a map; delete `model` and `stream`;
       path `/model/{escaped model}/invoke` or
       `/model/{escaped model}/invoke-with-response-stream` on
       `https://bedrock-runtime.{region}.amazonaws.com`. Model ID escaped
       for both `Path` and `RawPath` exactly as the SDK middleware does
       (bedrock.go:349-350), so ARNs with `:` and `/` survive.
     - Inject `anthropic_version: bedrock-2023-05-31` if absent.
     - Move `anthropic-beta` header values into body `anthropic_beta`
       (comma-split, trimmed, header deleted), as the SDK middleware does.
       Crush's coordinator already appends `interleaved-thinking-2025-05-14`
       to this header (`coordinator_build_lite.go:227`).
     - Auth, SDK `WithConfig` order:
       1. Bearer: explicit API key (includes `AWS_BEARER_TOKEN_BEDROCK`
          and `ABSK…` keys Crush validates at `config.go:1583`) ->
          `Authorization: Bearer …`. This mirrors fantasy's
          `bedrockBasicAuthConfig` + SDK `resolveAuth` bearer preference,
          and Crush's current `provider_bedrock.go:30-37` behaviour.
       2. Else SigV4 via `config.LoadDefaultConfig` + `signer/v4`,
          service `bedrock`, signed last after every mutation (closest to
          the wire). Credentials (env, shared files, SSO cache, ECS/EKS,
          IMDS) and region come from `aws.Config` — no in-repo chain.
          This mirrors fantasy's no-key branch: load the default config,
          force `cfg.Region = cmp.Or(bedrockRegion, cfg.Region)` and copy
          it, with `BearerAuthTokenProvider` cleared so an SSO bearer
          token is never sent to Bedrock as SigV4 (fantasy
          anthropic.go:322-332; SDK `resolveAuth` honours
          `AWS_BEARER_TOKEN_BEDROCK` env itself when the provider is nil).
          Trace headers are not stripped: lite sets no OTLP propagators,
          so the full header set is signed.
     - `skipAuth`: used by tests only (dummy bearer), mirroring
       `WithSkipAuth` semantics on the vertex path.
   - Responses: status >= 400 -> existing `errorFromResponse` on the raw
     body. Streaming with `application/vnd.amazon.eventstream` ->
     `sseTranslatingBody` + `Content-Type: text/event-stream`, so
     `stream.go` consumes it unmodified. Non-streaming JSON passes through.

2. `internal/agent/liteprovider/anthropic/bedrock_eventstream.go`
   - `sseTranslatingBody` ported from the SDK (bedrock.go:60-189) using
     the upstream decoder: `eventstream.Decoder.Decode`,
     `eventstreamapi` header constants (`:message-type`, `:event-type`,
     `:exception-type`, `:error-code`, `:error-message`).
     `chunk` -> base64 `bytes` -> `event: {type}` + `data:` lines;
     exception/error -> synthetic SSE error event (same
     `{"type":"error","error":{...}}` shape) so `streamErrorPart` in
     `stream.go:85` classifies it identically.
   - Before/after request behaviour is byte-parity tested against the SDK
     middleware with recorded fixtures (see Verification).

3. `internal/agent/provider_bedrock_lite.go`
   (`//go:build liteprovider && !nobedrock`), mirroring
   `provider_google_lite.go`:
   - `bedrockProviderName = "bedrock"` (fantasy bedrock provider key;
     same constant providers/bedrock uses).
   - `buildBedrockProvider(apiKey, headers, providerID)`: region
     `eu-west-1` for `InferenceProviderBedrockEurope`, else `us-east-1`
     (current behaviour provider_bedrock.go:39-44) — region resolution
     through `LoadDefaultConfig` env/profile happens inside the lite
     provider when the option region is empty; coordinator passes the
     provider-ID-derived region only for Europe, `""` (auto) otherwise.
     Wait: current SDK behaviour always defaults `us-east-1` when no
     region is set anywhere. Keep: `cmp.Or(option, env AWS_REGION,
     AWS_DEFAULT_REGION, profile region, "us-east-1")` in the lite
     provider; coordinator passes europe override or "".
   - apiKey pass-through: Crush already resolves
     `AWS_BEARER_TOKEN_BEDROCK` into apiKey at config load; the lite
     builder also reads the env var directly as fallback, matching
     `provider_bedrock.go:33-34`.
   - Debug HTTP client + headers as today.

### Modified files

- `internal/agent/liteprovider/anthropic/client.go`: add
  `useBedrock`/`bedrockRegion` to `options`; `isBedrock()`; `send()`
  dispatches `sendBedrock` before the direct path; `LanguageModel` does
  not set `anthropic-version`/`x-api-key` headers for Bedrock (fantasy
  gates baseURL/apiKey on `!useBedrock`, anthropic.go:186,280-285);
  `callExtraBody` also resolves under the `"bedrock"` key for Bedrock
  models (coordinator keys cache-control under `bedrockProviderName`,
  agent_metadata_lite.go:42).
- `internal/agent/liteprovider/anthropic/request.go`: `prepareParams`
  omits `disable_parallel_tool_use` when `useBedrock` (fantasy
  anthropic.go:846-850); nil-toolChoice + `disableParallelToolCalls`
  still emits `{"type":"auto"}` without the field, matching lite's
  current shape (request.go:682-688).
- `internal/agent/provider_bedrock.go`: gate becomes
  `//go:build !liteprovider && !nobedrock`.
- `internal/agent/liteprovider/anthropic/types_bridge.go`: deleted.
  `types_native.go`: gate `liteprovider && nobedrock` -> `liteprovider`.
  `bridge_test.go` and `registration_bridge_test.go` deleted;
  `registration_native_test.go` gate widened to `liteprovider`.
- `scripts/check-build-tags.sh`: plain-lite assertion now also rejects
  `fantasy/providers/(anthropic|bedrock)`, `anthropics/anthropic-sdk-go`,
  `google.golang.org/grpc`, `google.golang.org/protobuf`. AWS SDK
  packages (`aws-sdk-go-v2`, `smithy-go`) are *allowed* under plain lite
  (reused config chain) but must not appear under any `nobedrock`
  combo, because all Bedrock code is excluded there. Existing
  assertions for nobedrock combos stay, extended accordingly.
- `AGENTS.md`, `docs/plans/build-size-and-time.md`: "Not ported yet"
  sections rewritten; measured numbers re-taken after implementation.

### Verification

- Unit: Bedrock request rewrite (path, escaping, beta move, version
  injection, model/stream removal) against SDK-middleware fixtures;
  bearer-vs-SigV4 selection with fake credentials; SigV4 signature
  pinned by golden header comparison (fixed clock via signer options);
  EventStream->SSE translation including exception/error frames and
  the buffered-bytes-drain-before-error case (bedrock.go:68-83);
  tool_choice without `disable_parallel_tool_use`; cache-control extra
  body under `"bedrock"` key.
- Existing: `go test -tags liteprovider ./internal/agent/... ./internal/message/...`,
  all four lite combos via `scripts/check-build-tags.sh`, dep-graph gates.
- Live Bedrock call is maintainer-only (no credentials in this env);
  noted as a manual step, not a blocker for merge of the tag-gated code.

### Non-goals (this change)

- Flipping `liteprovider` to the default build; retiring `*_sdk.go` files
  and the parity harness (Phase 2, separate approval).
- Removing fantasy core types; dialog/go-ui dependency decoupling.
- Bedrock Mantle (`bedrockmantle.go` in the SDK) — not used by Crush today.
- `role_arn` assumption chains beyond what `LoadDefaultConfig` provides
  (inherited for free from the reused chain).

## Rollback

The SDK Bedrock path remains behind `!liteprovider` until Phase 2, so
reverting is a single build-tag flip plus restoring the bridge files.
