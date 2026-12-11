# Phase 2: Make liteprovider the default build

Date: 2026-12-10
Status: awaiting approval
Worktree: `.worktrees/perf-test-speed` (`perf/test-speed`)
Predecessor: `2026-12-10-liteprovider-bedrock-design.md` (Bedrock port, same branch, uncommitted)

## Context

Phase 1 ported the last SDK-backed provider (AWS Bedrock) onto the lite
stack, reusing the AWS credential chain, SigV4 signer and EventStream
decoder. Plain `-tags liteprovider` now builds Bedrock in-repo and links
**894 packages** vs **1,215** default; pure
`liteprovider,nobedrock,nogoogle` is **785**. Per-package (measured,
`go list -deps`):

| Package | Default | Lite | Pure |
|---|---:|---:|---:|
| `./internal/ui/dialog` (test) | 1,173 | 856 | 747 (test, pure) |
| `./internal/ui/model` (test) | 1,191 | 857 | — |
| `./internal/ui/chat` (test) | 1,176 | — | — |
| `./internal/agent` | 1,072 | 748 | 639 |

But nothing sets the tag: `Taskfile.yaml` `build`/`test`/`dev`/`install`
are bare, `GOFLAGS` is empty, `.goreleaser.yml` sets
`GOFLAGS="-buildmode=pie -trimpath -mod=readonly -modcacherw"` with no
tags, and CI `build.yml` runs untagged `-race` build+test after the tag
script. Every plain `go test ./...` / `go build .` still compiles the
full SDK graph. This spec removes the tag as a concept: lite becomes the
only build, SDK variants are deleted.

## Inventory (measured in worktree)

108 files mention `liteprovider` in build tags:

- 67× `//go:build liteprovider`, 11× `liteprovider && !nogoogle`,
  3× `liteprovider && !nobedrock`, 1× `liteprovider && nobedrock`,
  1× `liteprovider && nogoogle` — the lite implementations.
- 18× `//go:build !liteprovider`, 5× `!liteprovider && !nobedrock`,
  2× `!nogoogle && !liteprovider` — the SDK variants to delete.

SDK/lite pairs (same symbols, tag-exclusive):

| SDK file (delete) | Lite file (keep, untag) |
|---|---|
| `internal/agent/coordinator_build_sdk.go` (305L) | `coordinator_build_lite.go` (302L) |
| `internal/agent/coordinator_options_sdk.go` (388L) | `coordinator_options_lite.go` (388L) |
| `internal/agent/agent_metadata_sdk.go` (100L) | `agent_metadata_lite.go` (100L) |
| `internal/agent/hyper/header_sdk.go` (33L) | `hyper/header_lite.go` (31L) |
| `internal/agent/provider_google.go` (85L, `!nogoogle && !liteprovider`) | `provider_google_lite.go` (81L, `liteprovider && !nogoogle`) |
| `internal/agent/provider_bedrock.go` (47L, `!liteprovider && !nobedrock`) | `provider_bedrock_lite.go` (49L, `liteprovider && !nobedrock`) |
| `internal/message/content_types_sdk.go` (18L) | `content_types_lite.go` (18L) |
| `internal/message/content_google.go` (20L, `!nogoogle && !liteprovider`) | `content_google_lite.go` (20L, `liteprovider && !nogoogle`) |

SDK-only tests to delete with their lite counterparts kept:
`coordinator_provideroptions_sdk_test.go` (286L),
`hyper/header_sdk_test.go`, `hyper_builder_sdk_test.go`,
`openaicompat_prompt_sdk_test.go`, `prism_model_test.go` (`!liteprovider`).

Parity harness (`internal/agent/parity/`, 29 files, 284K testdata):
12 `*_capture_test.go` files are `!liteprovider` and only run under
`CRUSH_UPDATE_GOLDEN=1` — they record SDK output to goldens. The 17
`*_compare_test.go` files (`liteprovider`) replay goldens through lite
providers and are the actual regression gate in CI. `fixtures.go`,
`parity.go`, `*_helpers_test.go`, `parity_test.go` are untagged shared
infra. Capture files import `fantasy/providers/{anthropic,openai}`
directly; compare files import only lite + fantasy core.

Other tags that must survive untouched: `nogoogle` (17 files),
`nobedrock` (11), `noq` (6), `nojs` (5), `notelemetry` (5),
`noturtle` (4). Their off-stubs (`provider_*_off.go`,
`content_google_off.go`, `bedrock_off.go`, `vertex_off.go`) stay.

SDK imports outside the pairs (all in files slated for deletion):
`fantasy/providers/{anthropic,bedrock,azure,openai,openaicompat,openrouter,vercel,google}`,
`github.com/charmbracelet/openai-go/option`. `go.mod` requires
`charm.land/fantasy v0.48.3` (core stays — lite providers implement its
interfaces), `openai-go` direct, `anthropic-sdk-go`/`genai` indirect.

## Approach

Two structurally different ways to make lite the default; pick one.

### Option 1: Invert the tag (rename `liteprovider` → keep files, drop gates)

Delete every `!liteprovider` file, strip `liteprovider` from all
remaining tags (`liteprovider && !nobedrock` → `!nobedrock`,
`liteprovider` → untagged, `liteprovider && nogoogle` → `nogoogle`),
rename `*_lite.go` → plain names where a pair existed. `go.mod` drops
`openai-go` (now unused) via `go mod tidy`. No `GOFLAGS` anywhere —
plain `go build .` / `go test ./...` just work.

- Ripple: ~83 files touched (108 minus deleted), mostly mechanical tag
  edits; `agent`, `message`, `hyper`, `liteprovider/**` packages.
- Risk: a fat-fingered tag edit silently drops a file from the build
  (compile error catches most; silent drops are the danger — mitigated
  by symbol-pair diffing, below).
- `scripts/check-build-tags.sh`: `liteprovider` removed from
  `ALL_TAGS` and `pkgs_for_tag`; `check_lite_deps` becomes a
  `check_no_sdk_deps` asserting the *default* graph excludes
  `openai-go|anthropic-sdk-go|genai|fantasy/providers/*|grpc|protobuf`,
  and `nobedrock`/`nogoogle` combos exclude `aws-sdk-go-v2|smithy-go`.
  The four-combo matrix collapses to the feature-tag matrix
  (default, `nobedrock`, `nogoogle`, `nobedrock,nogoogle`) plus `--all`'s
  combined-tags build.

### Option 2: Keep the tag, set it everywhere

Leave all gates; add `-tags liteprovider` (or `GOFLAGS=-tags=liteprovider`)
to Taskfile build/test/dev/install, `.goreleaser.yml`, CI workflows.
Delete nothing.

- Ripple: ~6 config files. Zero code risk.
- Cost: the tag remains a permanent footgun — every external `go build`,
  editor gopls config, and new contributor hits the SDK graph by
  default; `gopls` without the tag shows phantom errors in lite files
  (already happening); the SDK files stay compiled-inert but must be
  kept compiling forever (dead dual maintenance, the exact cost the
  maintainer rejected for hand-rolled credentials).
- `go.mod` keeps all SDK deps; binary size for release builds depends
  on goreleaser remembering the tag.

### Recommendation: Option 1

Option 2's only advantage is reversibility, and it buys it with
permanent dual maintenance plus an invisible default. Option 1 is
mechanical, compile-checked at every step, and the SDK path remains
recoverable from git history (the `!liteprovider` files' last commit).
If a provider regression surfaces post-flip, the fix is a normal bugfix
against one implementation, not a tag revert — the parity compare tests
are the safety net either way.

## Parity harness decision

**Keep compare, delete capture.** The 12 capture files exist solely to
regenerate goldens from the SDK providers. Once SDK providers are gone
they cannot compile, and goldens can no longer be regenerated from
them. Concretely:

- Delete `*_capture_test.go` (12 files, all `!liteprovider`).
- Keep `*_compare_test.go`, `fixtures.go`, `parity.go`, helpers,
  `testdata/*.golden` — goldens become frozen reference outputs.
- Document in `parity.go` header: goldens were SDK-captured; to
  regenerate, check out the pre-flip commit in a scratch worktree,
  run captures with `CRUSH_UPDATE_GOLDEN=1`, copy `testdata/` back.
- CI keeps running compare tests in the default (now lite-only) suite.

Alternative considered: delete the whole parity package. Rejected —
compare tests are the only cross-implementation regression gate for
stream canonicalisation (tool_use, thinking signatures, error shapes);
they cost one package's test time and protect every future lite change.

## Changes (Option 1)

### Code

1. Delete SDK files: 8 pair files + 5 sdk-only tests +
   `internal/agent/provider_bedrock.go` (already `!liteprovider` from
   Phase 1) + 12 parity capture files.
2. Untag lite files: remove `liteprovider` from build constraints,
   preserving `!nobedrock`/`!nogoogle`/`nogoogle`/`nobedrock` clauses.
   Rename `*_lite.go` → `*.go` (`coordinator_build_lite.go` →
   `coordinator_build.go`, etc.) and `*_lite_test.go` → `*_test.go`
   where no same-named untagged file exists; resolve collisions
   explicitly (e.g. `hyper/header_lite.go` → `hyper/header.go`).
3. `go mod tidy`: drops `openai-go` direct require and now-unused
   indirects (`anthropic-sdk-go`, `genai`, AWS/grpc/protobuf transitives
   except the retained Bedrock chain: `aws-sdk-go-v2/config`,
   `credentials`, `aws/signer/v4`, `aws/protocol/eventstream`,
   `smithy-go`, `feature/ec2/imds`, `service/sso*`, `service/sts` —
   whatever `tidy` keeps for `bedrock.go`'s imports).
4. Verify symbol parity before deleting: for each pair, diff exported
   symbols (`go doc` surface or `rg '^func '`); the pairs are known
   near-identical (line counts within 3), but confirm no lite file is
   missing a symbol its SDK twin exported to untagged callers
   (`buildBedrockProvider`, `buildGoogleProvider`, `servingProvider`,
   `applyGoogleOptions`, `appendGoogleReasoningMetadata`,
   `applyReasoningMetadata`, `getCacheControlOptions`).

### Build plumbing

5. `scripts/check-build-tags.sh`: remove `liteprovider` from
   `ALL_TAGS`; `pkgs_for_tag` drops the lite case; `check_lite` →
   feature-tag matrix (default build+test already covered by CI's
   untagged run, but keep script self-contained: combos become
   `` (none), `nobedrock`, `nogoogle`, `nobedrock,nogoogle` with
   targeted tests) ; `check_lite_deps` → assert default graph has no
   `openai-go|anthropic-sdk-go|genai|fantasy/providers/|grpc|protobuf`,
   `nobedrock` combos additionally no `aws-sdk-go-v2|smithy-go`.
   `--all` keeps `noq notelemetry noturtle nojs nogoogle nobedrock`
   (no liteprovider) — full suite + combined build.
6. `Taskfile.yaml`: no tag changes needed (build/test become lite by
   construction). Optionally add `test:lite` alias? No — default *is*
   lite; delete nothing.
7. `.goreleaser.yml`: `GOFLAGS` line unchanged (no tags to add). Verify
   release builds pick up the smaller graph by construction.
8. CI `build.yml`: untagged `-race` build+test now exercise lite;
   `check-build-tags.sh` step unchanged in invocation. (Cache/dedupe
   optimisations from the audit are out of scope here — separate change.)

### Docs

9. `AGENTS.md`: remove the opt-in framing; state lite is the only
   provider stack, `liteprovider` tag retired, remaining tags are
   feature gates. Update dep assertions text.
10. `docs/plans/build-size-and-time.md`: Tier 2 status → "implemented,
    now the default"; strike the opt-in language and the
    "later Bedrock phase" contingency (fulfilled by Phase 1).
11. `internal/agent/parity/parity.go`: golden-regeneration note (above).

## Verification (maintainer-run; not run during spec phase)

- `go build ./...` and `go build -tags 'nobedrock,nogoogle' ./...` clean.
- `go test ./internal/agent/... ./internal/message/...` (default = lite),
  plus `nobedrock` off-tests (`TestBedrockProviderDisabledAtBuildTime`).
- `go list -deps ./... | wc -l` → expect ~894 (plain-lite count);
  `grep -E 'openai-go|anthropic-sdk|genai|fantasy/providers|grpc|protobuf'`
  → empty. `nobedrock` combo → also no `aws-sdk-go-v2|smithy-go`.
- `./scripts/check-build-tags.sh --vet-only` and full run.
- Parity compare tests pass against frozen goldens.
- Manual smoke: Bedrock + one OpenAI-compatible provider against live
  endpoints (maintainer credentials; not available in this env).

## Risks

- **Silent file drop from tag edits** — mitigated by building after each
  pair untag and by the symbol-parity diff (step 4).
- **Provider behaviour deltas** latent in lite vs SDK (stream error
  classification, retry semantics) — parity compares cover canonical
  stream shapes; anything outside fixtures is a Phase-2 follow-up bug,
  not a flip blocker.
- **`go mod tidy` churn** — review the diff; only SDK-stack removals
  should appear. AWS chain must survive (Bedrock auth).
- **Downstream builders** invoking with `-tags liteprovider` explicitly:
  unknown tag is harmless (ignored), so external scripts keep working.

## Non-goals

- Removing fantasy core types or decoupling `dialog`/`ui` test binaries.
- CI cache/dedupe optimisations (audit item #2, separate change).
- Flipping anything about `nogoogle`/`nobedrock` semantics.
- Regenerating parity goldens (frozen; procedure documented).

## Rollback

Single revert of the flip commit restores `!liteprovider` SDK files and
tag plumbing; no data/format changes are involved. Phase 1 (Bedrock
port) is independent and need not be reverted.
