# Responses Wire-Type Parity Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Replace the partial model-id prefix heuristic for Responses-vs-Chat selection with Go-exact selection: OpenAI kind decides by per-model wire type (explicit `provider_options.api` still wins), Azure kind by the full Go `IsResponsesModel` port (id list + `gpt-(?:[4-9]|[1-9]\d)` pattern), prefix/heuristic only as fallback when no wire type is present.

**Architecture:** `is_responses_model` (currently `gpt-5|o1|o3|o4` prefixes) becomes a faithful port of Go `openai.IsResponsesModel` (explicit ID list from `responses_options.go:256+` collapsed to prefix families only where the Go list itself is prefix-enumerated — builder must NOT invent families; port the list verbatim modulo case rule: Go list match is case-SENSITIVE exact `slices.Contains`, regex arm lowercases first). `openai_kind_uses_responses`: explicit api > wire_type present (`=="responses"` iff true, any other non-empty wire value pins Chat) > `is_responses_model` port. Azure path (`use_responses_api`): explicit api > full port (no wire consult, Go azure parity — builder verifies azure coordinator wiring sets no responsesFunc).

**Tech Stack:** Rust provider resolution (`supervisor/src/provider.rs`), unit tests.

**Spec:** `docs/plans/rust-execution-supervisor.md:45-54` limitation bullet (update in Task 1 docs step or Task 2). Go oracles: `internal/agent/coordinator_build.go:59-70` (openai `WithResponsesAPIFunc(wireType==TypeResponses)`), `:150-159` (openaicompat), `:197` (azure), `internal/agent/liteprovider/openai/provider.go:157-195` (factory selection), `responses_options.go:256-311` (ID list + generation pattern), `internal/agent/liteprovider/azure/azure.go:122-131` (azure delegates to openai.IsResponsesModel).

## Global Constraints

- Explicit `provider_options.api` (`"responses"`/`"chat"`) keeps winning over everything (existing Rust behavior; builder verifies Go equivalent or lack thereof and keeps precedence — shipped Rust behavior, not to regress).
- OpenAI kind: non-empty wire type from `effective_wire_type` decides (`"responses"` → Responses, anything else → Chat); prefix/list heuristic consulted ONLY when wire type empty/absent. (Today wire=`chat` + `gpt-5*` id wrongly selects Responses.)
- Azure kind: NO wire-type consult (Go azure factory uses `openai.IsResponsesModel` via delegation, `azure.go:122-131`; builder verifies coordinator azure build sets no `WithResponsesAPIFunc` — if it DOES set a wire-type func, mirror that instead and cite).
- `IsResponsesModel` port exact: ID list matched case-sensitively as Go `slices.Contains(modelID)` on the raw id; regex arm on lowercased id, unanchored `gpt-(?:[4-9]|[1-9]\d)` (substring match, e.g. `my-gpt-5x` matches — pin with test). Hand-rolled matcher (no regex compile per call) or existing `regex` dep — builder chooses, tests pin semantics either way.
- Compat kinds (openaicompat zen/go, custom ids): already wire-type-decided via `provider_kind` — no change unless builder finds a prefix fallback path (grep `is_responses_model` callers; every caller accounted in report).
- No behavior change when explicit api present; fmt+clippy clean.

## Review Focus

1. **Wire-present Chat pinning** — a `gpt-5`-prefixed model whose snapshot wire type is `chat`/`completions` must select Chat (today: Responses). Discriminating test required.
2. **List-port completeness** — ported ID list must be checked against Go list mechanically (count + spot rows incl. dated variants); regex arm substring semantics (unanchored, lowercase) pinned by tests (`x-gpt-4y`, `GPT-5`, `gpt-10`, `gpt-3.5` non-match for regex arm but list-hit for exact `gpt-3.5-turbo`).
3. **Azure divergence trap** — consulting wire type for Azure would diverge from Go; test pins azure ignores wire type (responses-typed azure model with non-matching id → Chat; chat-typed azure `gpt-4o` → Responses via list).

---

### Task 1: Wire-type-first openai selection + full IsResponsesModel port

**Files:**
- Modify: `supervisor/src/provider.rs` (`is_responses_model` port ~`:703-720`, `openai_kind_uses_responses` ~`:895`, `use_responses_api` ~`:725` azure path, doc comments)
- Test: unit tests in `provider.rs` (`responses_` names)

**Interfaces:**
- Consumes: Go ID list + pattern (builder transcribes from `responses_options.go:256-311` — list is long; builder must generate port mechanically from Go source and state count in report), `effective_wire_type` existing fn.
- Produces: `is_responses_model` Go-exact; openai selection explicit > wire > port; azure selection explicit > port.

- [ ] **Step 1: Write failing tests.** Port rows: list hits (`gpt-4o`, `gpt-4.1-mini-2025-04-14`, `chatgpt-4o-latest` if in Go list), regex hits (`gpt-5`, `x-gpt-9z`, `GPT-10`), non-hits (`gpt-3.5` alone... careful: `gpt-3.5-turbo` IS list hit; bare `gpt-3.5` neither), case: exact list is case-sensitive (`GPT-4O` list-miss but regex arm `gpt-4` substring on lowercase → hit! pin Go semantics exactly as read). Selection rows: openai wire=`chat` + `gpt-5` id → Chat (fails today); wire=`responses` + `claude-x` id → Responses (passes today, regression pin); wire absent + `gpt-4o` → Responses via port (fails today); explicit api overrides both directions (existing pins). Azure rows: wire=`responses` + non-matching id → Chat; wire=`chat` + `gpt-4o` → Responses (via port).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml responses` — Expected: FAIL on wire-chat pin + port rows.
- [ ] **Step 3: Implement** per Global Constraints. Transcribe Go ID list verbatim (builder script/mechanical copy from Go source, count asserted in test or report).
- [ ] **Step 4: Run tests.** Targeted + full lib suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): wire-type-first Responses selection + full IsResponsesModel port`

### Task 2: Spec bullet + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (Responses heuristic bullet `:45-54`)

- [ ] **Step 1: Update bullet.** OpenAI: explicit api > per-model wire type > Go `IsResponsesModel` port. Azure: explicit api > Go port (heuristic by Go design). Remove "prefix heuristic" framing; keep honest residuals (snapshot wire-type absence falls back to port list).
- [ ] **Step 2: Full gate.** `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 3: Commit** — `docs(plans): Responses selection wire-type parity landed`

## Self-Review

- Spec coverage: openai wire-first (T1), azure port (T1), bullet (T2). Compat kinds verified no-change-needed with caller grep in report.
- Review Focus mapping: wire-chat pin → T1 selection rows; list completeness → mechanical transcription + count; azure trap → T1 azure rows.
- Proportion: single implementation task; Go list transcription is the bulk, deliberately mechanical.
