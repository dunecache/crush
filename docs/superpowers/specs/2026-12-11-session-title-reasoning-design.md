# Session title generation fails on reasoning models

## Intent and why

Session titles fail to generate on some LLMs: the session stays at
"Untitled Session" instead of getting a generated title. Users on
reasoning models (and on small/custom models) see generic titles for
every session, which makes session lists hard to scan.

## What happens today

`generateTitle` in `internal/agent/agent.go` builds a bare fantasy
agent with only a system prompt and a max-token budget:

- Non-reasoning models get 40 output tokens. On OpenAI, Gemini, and
  OpenAI-compatible APIs, reasoning tokens count against that budget,
  so a reasoning model can spend all 40 tokens thinking, emit no
  title text, and finish with `FinishReasonLength`. The code treats
  that as total failure and discards any text.
- Reasoning models get `DefaultMaxTokens`, which is `0` for many
  custom/local models. A zero budget is rejected by several
  providers.
- No `ProviderOptions` are passed, so thinking cannot be turned off.
  The only mitigation is appending `/no_think` to the system prompt,
  which most providers ignore. Main turns instead go through
  `getProviderOptions` (`internal/agent/coordinator_options.go`),
  which sets the correct per-provider reasoning controls
  (`reasoning_effort`, `thinking: disabled`, `enable_thinking`,
  Gemini `thinking_config`, and so on).
- When both the small and large attempts fail, the session falls
  back to "Untitled Session" rather than the prompt-derived fallback
  already used for empty responses.

## Goals

- Title generation succeeds on reasoning models by disabling thinking
  through each provider's own option spelling.
- A length-limited response that already contains title text is
  salvaged instead of discarded.
- Token budgets never degenerate to zero.

## Non-goals

- No change to main-turn provider options.
- No change to the small-then-large attempt order or the
  "Untitled Session" last-resort fallback.
- No new config surface.

## Approaches considered

1. **Token bump only.** Raise the 40-token budget and salvage
   length-limited text. Cheap, but reasoning models still burn the
   budget at their default effort, so failures persist for models
   that think a lot before answering.
2. **Disable thinking properly.** Build title calls through
   `getProviderOptions` with thinking off / effort minimal, plus
   approach 1's guards. Fixes the root cause per provider. Costs
   some plumbing: title code lives in `sessionAgent`, while
   `getProviderOptions` needs the provider config, which only the
   coordinator holds.
3. **Deterministic fallback.** Title from the truncated first
   prompt on any failure. Guarantees a readable title, but cruder
   titles for code and long prompts.

Chosen: **1 + 2**, with approach 1 as the safety net when thinking
cannot be disabled (always-thinking models, unknown providers).

## Design

### Token budget (approach 1)

New `titleMaxTokens(model Model) int64` in `internal/agent/agent.go`:

- Non-reasoning model: 256.
- Reasoning model: `max(DefaultMaxTokens, 1024)`.
- A user-configured `ModelCfg.MaxTokens` override wins when set,
  floored at 256 so an explicit small value cannot starve the title.

### Salvage length-limited responses (approach 1)

Extract response cleanup into `cleanTitle(text string) string`
(existing newline/think-tag/trim logic). In the attempt loop, a
response that finishes with `FinishReasonLength` but whose cleaned
text is non-empty counts as success; only an empty cleaned text
falls through to the next attempt.

### Disable thinking (approach 2)

Title attempts pass `fantasy.ProviderOptions` built for the
specific attempt model, mutated so thinking is off:

- The coordinator precomputes, per session agent, a
  `titleOptions func(Model) fantasy.ProviderOptions` that calls
  `getProviderOptions` on a clone of the model with
  `ModelCfg.Think = false` and `ModelCfg.ReasoningEffort` set to the
  lowest supported level for that model (`"none"`/`"minimal"`/
  `"minimum"`/`"low"` preferred, else `ReasoningEffortLevels()[0]`),
  then post-processes the parsed options per provider:
  - OpenAI / Azure / OpenAI-compatible: `ReasoningEffort` to
    `none` (Responses) or minimal/none (Chat), preferring a level
    the model lists.
  - Anthropic / Bedrock: `Thinking = nil` and `Effort = low` when
    the model lists effort levels; otherwise no thinking field, so
    the provider defaults to no thinking. Adaptive-only models
    (Claude 5 family, Mythos) keep adaptive thinking with
    `effort: low`; their token budget (approach 1) covers the rest.
  - OpenRouter / Vercel: `Reasoning.Enabled = false`.
  - Google: `ThinkingBudget = 0` when the model accepts budgets
    (Gemini 2.x), else `ThinkingLevel = MINIMAL`; never both fields.
    `IncludeThoughts` stays false, so no thought parts leak.
  - OpenAI-compatible extras (`thinking`, `enable_thinking`,
    `chat_template_args.enable_thinking`, MiniMax `adaptive`
    thinking) are normalized by the clone (`Think = false`,
    minimal effort), not by post-processing.
- `sessionAgent` carries the hook as an optional field (nil in
  tests and subagents without a coordinator). When nil, or when the
  model has no provider config, title generation behaves as today.
- The `/no_think` prompt suffix stays: it is the only lever for
  Qwen-style chat-template models served through generic
  OpenAI-compatible endpoints, and harmless elsewhere.

### Wiring

- `SessionAgentOptions` gains `TitleOptions func(Model) fantasy.ProviderOptions`.
- The `coordinator.buildSessionAgent` path sets it from the config
  store: look up the model's provider config, clone with thinking
  off, call `getProviderOptions`, post-process, return.
- `generateTitle` calls the hook per attempt and sets
  `streamCall.ProviderOptions` (agent-level options keep working
  because fantasy merges call options over agent options; title
  agents set neither).

## Edge cases

- `DefaultMaxTokens == 0` on reasoning models: floored to 1024.
- Always-thinking models (Pareto, some Claude 5 via adaptive):
  thinking stays on; the token floor and salvage carry them.
- Hybrid models with effort levels: lowest listed level wins, so
  the request stays valid even when `"none"` is unsupported.
- Gemini `thinking_budget: 0` is clamped to 128 by the lite
  provider for models that require a budget; the 256+ token floor
  absorbs that.
- Both models failing still lands on "Untitled Session" via the
  existing deferred fallback.

## Testing

- Unit: `titleMaxTokens` table (non-reasoning 256, reasoning
  `DefaultMaxTokens`, zero-floor 1024, user override floor).
- Unit: `titleProviderOptions` per provider shape (OpenAI chat and
  Responses effort, Anthropic thinking nil / effort low,
  OpenRouter disabled, Google budget/level exclusivity,
  OpenAI-compatible nothing forced).
- Integration: fake models returning `FinishReasonLength` with
  text salvage a title; empty length-limited text falls through to
  the large model; existing `TestTitle_*` lifetime tests pass.

## Verification

- `go test ./internal/agent/ -run TestTitle`
- `go test ./internal/agent/ -run TestGenerateTitle`
- `go build .` and `./scripts/check-build-tags.sh` for the
  `nogoogle`/`nobedrock` matrix (Google and Bedrock branches are
  behind feature gates).
- `gofumpt` on touched files.
