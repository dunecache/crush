# Pinentry/Askpass Env Parity Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Shell children spawned by the Rust supervisor never inherit stale pinentry/askpass redirect env (`GIT_CONFIG_*` gpg.program, `CRUSH_PINENTRY_SOCK`, `SSH_ASKPASS`, `SSH_ASKPASS_REQUIRE`, `CRUSH_SSH_SOCK`) from the parent environment — matching Go `withNonInteractiveEnv`'s replacement semantics — and the interactive Go pinentry/askpass integrations are wired when the Go client enables them.

**Architecture:** `shell.rs` child-env assembly (already forces the 8 base noninteractive vars + HERDR strip) gains removal of the pinentry/askpass key set from inherited/caller env (Go replaces them with wrapper values only when its integrations are enabled; Rust has no wrapper integration yet, so removal is the correct equivalent — blanking would leave empty-valued vars that git/ssh may still consult). Full wrapper/dialog wiring is explicitly deferred unless the inventory finds the Go-side enablement reaches the Rust server through an existing wire/snapshot channel.

**Tech Stack:** Rust supervisor shell core (`supervisor/src/shell.rs`), in-crate shell tests.

**Spec:** Limitation bullet in `docs/plans/rust-execution-supervisor.md` ("pinentry/askpass env deferred"). Go oracles: `internal/shell/run.go:229,265-310` (`withNonInteractiveEnv`, `nonInteractiveEnvVars`, override-key union incl `pinentry.GitWrapperEnv()`/`sshaskpass.AskpassEnv()`), `internal/pinentry/integration.go:80-92`, `internal/sshaskpass/integration.go:57-70`, enablement sites (`internal/pinentry/server.go`, `internal/sshaskpass/server.go` ConfigureIntegration callers — builder inventories who enables them and whether the supervisor process ever receives that state).

## Global Constraints

- Key set removed from BOTH inherited env and caller-supplied env (same filter point Go uses: override keys win over caller): `GIT_CONFIG_COUNT`, `GIT_CONFIG_KEY_0`, `GIT_CONFIG_VALUE_0`, `CRUSH_PINENTRY_SOCK`, `SSH_ASKPASS`, `SSH_ASKPASS_REQUIRE`, `CRUSH_SSH_SOCK`.
- Removal = delete the variable entirely (Go would replace with wrapper values when enabled; with no Rust integration there is nothing valid to replace with — an empty `SSH_ASKPASS=` would still be exec'd by ssh depending on version, and empty `GIT_CONFIG_COUNT` is harmless but stale `KEY_0/VALUE_0` pairs must never survive). Builder verifies ssh/git empty-value behavior reasoning in report; if removal vs blanking diverges for any key, removal wins for all (documented).
- Caller explicitly setting these keys for a command is overridden/removed too (Go: override keys always win, caller values filtered).
- No other env behavior changes (base 8 forced vars, CRUSH markers, HERDR strip untouched).
- No new dependencies; fmt+clippy clean.

## Review Focus

1. **Partial-pair leak** — removing `GIT_CONFIG_VALUE_0` but leaving `GIT_CONFIG_COUNT`/`KEY_0` (or indexes >0 from user config) could still redirect gpg. Key-set completeness tested against Go's exact emitted keys plus `_1..` indexed variants decision (builder pins: Go only ever emits index 0; user GIT_CONFIG_*_1+ pairs are user's own config — Go does NOT strip them (only exact override keys), mirror exactly or justify deviation).
2. **Blank-vs-absent semantics for ssh** — `SSH_ASKPASS=""` vs unset differ for OpenSSH. Removal must be total.
3. **Supervisor's own processes** — hook commands / MCP server spawns: do they flow through the same shell env assembly? Scope check in inventory; only shell-core children are in scope unless trivially shared.

---

### Task 1: Strip pinentry/askpass env keys in shell children

**Files:**
- Modify: `supervisor/src/shell.rs` (child env assembly ~`:408-430`, `NONINTERACTIVE_ENV` doc comment deferral note removal)
- Test: in-crate shell tests (~`:1181+` env tests)

**Interfaces:**
- Consumes: existing `apply_child_env`-style assembly (inherited minus HERDR_*, caller entries, forced vars).
- Produces: child env with the 7-key pinentry/askpass set absent regardless of source.

- [ ] **Step 1: Inventory (report section).** Go enablement callers (`pinentry/server.go`, `sshaskpass/server.go` — who calls ConfigureIntegration, is it the TUI process only? does the Go server spawned-supervisor path ever enable it in-process while serving?); Rust spawn surfaces sharing env assembly (shell tool, background jobs, hooks?); indexed GIT_CONFIG_* decision with Go citation.
- [ ] **Step 2: Write failing tests.** Parent env seeded with all 7 keys (+ caller env duplicates) → child `env` output lacks them; base forced vars still win (existing tests); caller-supplied `SSH_ASKPASS=/evil` stripped; `GIT_CONFIG_VALUE_1` user pair survives per Go parity decision (pin whichever way with citation).
- [ ] **Step 3: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml shell` env tests — Expected: FAIL (keys leak today).
- [ ] **Step 4: Implement** removal in the same filter pass as HERDR_ (single predicate or explicit key set const `PINENTRY_ASKPASS_ENV_KEYS` with Go citation comment).
- [ ] **Step 5: Run tests** targeted + full lib suite + clippy. **Commit** — `fix(supervisor): strip pinentry/askpass redirect env from shell children`

### Task 2: Docs + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (pinentry/askpass limitation bullet)

- [ ] **Step 1: Update bullet.** Stale redirect env now stripped (Go replacement parity minus wrapper injection); interactive Go pinentry/askpass wrapper wiring remains deferred with reason from inventory (enablement lives in Go TUI process; supervisor serving path receives no integration state) — or landed wiring if inventory found a channel (builder reports; if wiring is required for parity, STOP and report BLOCKED with findings instead of docs-only).
- [ ] **Step 2: Full gate.** `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 3: Commit** — `docs(plans): pinentry/askpass env stripped, wrapper wiring deferred`

## Self-Review

- Spec coverage: env stripping (T1), docs truth (T2), inventory gate before docs claims (T1 Step 1 feeding T2 wording).
- Review Focus mapping: partial-pair → key-set test incl indexed decision; blank semantics → removal-only implementation; shared surfaces → inventory step.
- Proportion: two small tasks; Go wrapper/dialogs explicitly out of scope unless inventory proves a wire channel exists.
