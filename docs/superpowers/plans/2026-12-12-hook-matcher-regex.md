# Hook Matcher on Regex Crate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the hand-rolled RE2-subset matcher in the Rust hook gate with the `regex` crate (already a dependency via grep), eliminating silent hook skips for unsupported constructs (`(?i)`, `\b`, POSIX classes, large `{m,n}` repeats).

**Architecture:** `gate.rs` matcher compilation switches from `ReParser` to `regex::Regex` (cached per pattern like Go's lazy matcher cache, compile failure → nil matcher = skip hook with the same Go-visible behavior: Go `matcher()` returns nil on compile error and the hook is skipped — verify: `runner.go:183+` "one that fails to compile matches everything"? builder reads exact fallback and mirrors it, including whether invalid patterns are validated at config load via `ValidateHooks`).

**Spec:** Issue #119. Go oracle: `internal/hooks/runner.go:54-55,88-97,159-195` (lazy cache, matchingHooks dedup by command, matcher nil semantics), `ValidateHooks` (find it — config-load validation of matcher syntax).

## Global Constraints

- Go regexp is RE2 syntax; Rust `regex` crate is RE2-like (no backreferences/lookaround in either) — semantics align for supported constructs. Documented residual differences only where Go RE2 accepts something Rust regex rejects (builder inventories during implementation; fail-closed = skip hook with log, never panic).
- Cache: per-pattern compiled regex cached for process life (Go lazy cache pattern), dedup-by-command behavior in `matching_hooks` unchanged.
- Invalid pattern behavior must match Go exactly (builder pins from runner.go: nil matcher → hook skipped? or matches? — read code, do not assume).
- Remove `ReParser` and its subset tests; port/extend matcher tests to RE2 constructs: `(?i)`, `\b`, POSIX classes `[[:alpha:]]`, `{2,200}` repeats, anchors, alternation, case where pattern matches tool name substring vs full match (Go `MatchString` semantics = unanchored search — builder verifies and mirrors).
- No new dependencies (regex already in tree via grep fallback). fmt+clippy clean.

## Review Focus

1. **Silent skip regression** — a pattern that compiled under the subset parser but fails in `regex` (or vice versa) changing which hooks run; test matrix must cover previously-passing patterns.
2. **Invalid-pattern semantics flipped** — if Go treats uncompilable matcher as match-everything vs skip-hook, mirroring wrong flips fail-open/closed. Pin with test against Go code reading.

### Task 1: Swap matcher engine to regex crate

**Files:**
- Modify: `supervisor/src/gate.rs` (matcher cache + `matcher_matches` via `regex::Regex`; delete `ReParser`)
- Test: unit tests in `gate.rs` (matcher tests + hook_gate integration test)

**Interfaces:**
- Consumes: existing `matching_hooks(tool_name)` call sites and `HookConfig.matcher` snapshot field.
- Produces: `matcher_matches(pattern, text) -> bool` backed by cached `regex::Regex` (unanchored search, Go `MatchString` parity); compile failure follows Go nil-matcher semantics exactly (builder pins from runner.go and documents in code comment).

- [ ] **Step 1: Write failing tests** — construct matrix: `(?i)SHELL`, `\bwrite\b`, `[[:alpha:]]+`, `a{2,200}`, `^shell$` vs partial `she`, alternation `read|write`, invalid pattern `[` (behavior per Go), empty pattern. Assert against Go semantics read from runner.go.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml hook_matcher`. Expected: FAIL on new-construct cases with current parser.
- [ ] **Step 3: Implement** swap; remove ReParser; keep cache/dedup behavior.
- [ ] **Step 4: Run tests** — targeted + full suite + clippy.
- [ ] **Step 5: Commit** — `fix(supervisor): hook matcher via regex crate (RE2 parity)`; docs: spec limitations hook-matcher bullet updated if present; close #119 after push (controller).

## Self-Review

- Coverage: engine swap + parity tests in one task sized to the change.
- Review Focus mapped: invalid-pattern pin (Step 1), previously-passing patterns retained (matrix includes subset cases).
