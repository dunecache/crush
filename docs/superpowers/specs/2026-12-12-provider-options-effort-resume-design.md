# Provider-Options Effort + Resume Override Fixes — Design

- **Date:** 2026-12-12
- **Issues:** follow-ups to #118 (subagent `#effort`), rulings #6 and #5 from its final review; resume persistence overlaps #120.

## Intent and why

#118 shipped effort via `#effort` override and snapshot selected-model `reasoning_effort`, but two documented residuals carry standing cost:

1. Go configs that set effort via `provider_options.reasoning_effort` silently get no effort in Rust (Go merges provider-options layers and that value beats the model `ReasoningEffort` field).
2. A subagent resumed by `sessionID` without re-supplied `params.model` loses its provider/model/`#effort` override and runs the workspace default model.

## Goals

- Mirror Go's provider-options effort layer in Rust resolution using data already present in the snapshot (no wire-contract change).
- Reuse stored dispatch overrides on same-process resume when no new model is supplied.
- No behavior change when neither layer is present (byte-identical requests).

## Non-goals / anti-goals

- No DB persistence of overrides and no entry reconstruction after restart (that is approach B, deferred to #120's retained-context design).
- No Go-client-side snapshot translation (approach B for the provider-options layer).
- Do not design half of #120 prematurely; do not change variant, permission, or tool-allow derivation on resume.

## Constraints (Go parity pins)

- Precedence, highest first: explicit `#effort` override (strict) > merged `provider_options` effort (model-config layer > provider-config layer) > snapshot `ReasoningEffort` field (lenient union-or-none) > none. Go merges catwalk < provider < model; the catwalk-defaults layer is not in the Rust snapshot and remains a documented residual.
- `provider_options` layer validation mirrors Go at the equivalent layer (coordinator merge passes the value through; liteprovider provider-options parsing validates the union). The plan must pin the exact Go behavior and error shape with `file:line` citations before implementing; no invented values.
- Resume reuse is limited to provider/effort override fields from the stored `RunOptions` when `params.model` is absent. Variant, permissions, and tool allow-list are re-derived exactly as today. Stored opts are in-memory only and subject to existing entry prune bounds.
- Absent everywhere → `None`, requests byte-identical to today.

## Approaches considered

**Provider-options layer**
- A. Read snapshot `provider_options` maps in Rust resolution — chosen. Data already in snapshot (same map Rust reads `.api` from); single choke point covers every snapshot source; no contract change.
- B. Go client merges into snapshot `reasoning_effort` at build time — rejected: only helps updated Go clients, duplicates coordinator merge in the spawn path, bakes away layer/validation distinctions.
- C. Leave documented — rejected: silent no-op effort for valid Go configs.

**Resume override**
- A. Reuse stored `run_opts` overrides on same-process resume — chosen. Groundwork exists (`set_run_opts` at dispatch, getter present, no consumer); tiny change; also fixes provider/model loss, not just effort.
- B. Persist overrides in DB + reconstruct entries after restart — deferred to #120. Correct long-term (survives restart, aligns with DB-persisted transcripts) but requires entry-reconstruction and TTL design that #120 owns.
- C. Leave documented — rejected: silent wrong-model resume is a correctness footgun.

## Parts decided here

- A+A as above; B-for-resume explicitly deferred to #120.
- Resume reuse scope: provider + effort override fields only.
- Catwalk-defaults provider-options layer remains an accepted residual (documented in spec limitations).

## Left to the plan/builder

- Exact Go validation pin for the provider-options layer (timing + error text, with citations).
- Exact snapshot keys/shapes for model-level and provider-level `provider_options` in Rust proto/snapshot handling.
- Exact resume code path(s) (sync and detached claim paths) and which stored fields are reused.
- Test matrix: resolution precedence incl. both provider-options layers and invalid values per layer pin; resume with/without `params.model`; absent-everywhere byte-identical regression.

## Acceptance

- Resolution table proves: `#effort` > model `provider_options` > provider `provider_options` > snapshot field > none, with per-layer validation per Go pin.
- E2E: dispatch subagent with `model#high`, resume by `sessionID` without model → child request still carries effort; resume with a new `model#low` → new override wins.
- Spec limitations updated (provider-options layer applied with catwalk residual; same-process resume retention, restart residual pointing at #120).
