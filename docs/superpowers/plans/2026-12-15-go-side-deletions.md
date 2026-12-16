# Go-Side Deletions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** After steps 0–3 land, delete the now-dead Go paths they made obsolete — the config snapshot-send mode, `crushrc`/`shellconfig` support in the Go loader, and the Go server fallback (`CRUSH_SUPERVISOR=go`) — so Rust file-mode config loading and the Rust supervisor are the only server paths.

**Architecture:** Three deletion tasks in dependency order on a branch off `feat/rust-port-0-3`: (D1) snapshot mode removed on both sides (Go stops sending, Rust always file-loads; snapshot-pinned tests convert to file fixtures), (D2) `crushrc`/`shellconfig` deleted from the Go loader (JSON-only discovery everywhere; Go local-mode loader mirrors Rust precedence), (D3) Go server fallback deleted (mode selection gone, `crush server` always execs/spawns Rust off Windows, explicit client/server on Windows errors clearly, login mode seam simplified). Local in-process mode is untouched throughout.

**Tech Stack:** Go (`internal/cmd`, `internal/config`, `internal/shellconfig`, `internal/server` if sole-consumer), Rust supervisor (`workspace.rs`, `config_file.rs`, test harnesses).

**Spec:** `docs/superpowers/specs/2026-12-15-rust-go-port-order-design.md` (deletions follow-up) + user rulings: deletions end the `CRUSH_SUPERVISOR=go` fallback (accepted), grouped after steps 0–3 PR #129, merged after #105 in stack order.

## Global Constraints

- Stack order: this tranche branches off `feat/rust-port-0-3` (PR #129) and merges after it (which merges after #105). No downloads/new dependencies.
- Local (in-process) Go mode must keep working at every commit: TUI local sessions, Go config load (JSON-only after D2), in-process login flows.
- Windows: client/server default stays local (already GOOS-gated); explicit `client_server: true` on Windows must fail with a clear unsupported message (no Rust supervisor for Windows until #116), never silently spawn Go.
- Wire compatibility for external clients is secondary to deleting the snapshot path in-tree: the `config` field on workspace-create may remain accepted-and-ignored on the Rust side for one transition (builder pins), but no in-tree sender remains.
- Deletions are deletions: no `#[allow]`/dead-code tombstones, no flag-gated remnants (except the pinned wire-ignore if chosen). Tests that pinned deleted behavior are removed or converted to the surviving path's fixtures.
- Suite green at every task commit (Rust lib + affected Go packages), flake protocol honest isolated reruns.

## Review Focus

1. **Windows explicit client/server** — must error clearly, not hang/spawn Go/delete socket state.
2. **Snapshot-fixture conversion fidelity** — tests converted from `=0` snapshot pins to file fixtures must assert the same behavior (echo contract, config/set semantics), not silently weaken.
3. **Local-mode config load after crushrc deletion** — a project with only `crushrc` must degrade to defaults with a clear diagnostic path (builder pins Go-side surfacing), matching Rust-side ignore behavior.
4. **Login seam** — thin-client path keyed correctly after mode-selection deletion (client/server ⇒ Rust endpoints; local ⇒ in-process; Hyper in-process always).
5. **Dead-code completeness** — `go vet`/unused warnings clean; `internal/server` deletion only if sole-consumer audit proves it (any other consumer keeps the package with a note).

---

### Task D1: Delete snapshot mode (both sides)

**Files:**
- Modify (Go): `internal/cmd/root.go` (snapshot gate `CRUSH_SUPERVISOR_CONFIG_FILE` + send block ~616-681 deleted; create always snapshot-free in client/server mode)
- Modify (Rust): `supervisor/src/workspace.rs` (create always file-loads; snapshot branch deleted per builder pin), `supervisor/src/config_file.rs` (`config_file_mode_enabled*` switch deleted)
- Test: convert snapshot-pinned harnesses (`spawn_snapshot`/`spawn_stub_snapshot` =0 pins in `e2e_wire.rs`, lib tests using `CRUSH_SUPERVISOR_CONFIG_FILE=0`) to temp-dir `crush.json` fixtures; delete switch-parsing tests

**Interfaces:**
- Consumes: steps 0–3 file-mode default (Task 3 flip), `Workspace.env` seam for tests becomes fixture-file based.
- Produces: single config path (Rust file-load). Builder pins whether carried `config` wire field is ignored-with-log or rejected; record in report.

- [ ] **Step 1: Inventory + failing tests.** Census every `=0`/snapshot-mode pin site (grep `CRUSH_SUPERVISOR_CONFIG_FILE`, `spawn_snapshot`, `args.Config` consumers). Write converted fixture-based versions first (file fixtures asserting echo/config-set behavior the snapshot tests pinned), run to confirm they pass against file mode today (proving conversion fidelity), then delete switch + snapshot branch and converted tests must cover.
- [ ] **Step 2: Run to verify failure** for modes the deletion breaks (snapshot-mode tests deleted/replaced — red before Go/Rust deletion edits where applicable).
- [ ] **Step 3: Implement** deletions both sides + fixture conversions.
- [ ] **Step 4: Run tests.** Full Rust lib + e2e_wire + Go cmd/config tests.
- [ ] **Step 5: Commit** — `refactor: delete config snapshot mode (Rust file-load only)`.

### Task D2: Delete `crushrc`/`shellconfig` from Go loader

**Files:**
- Delete: `internal/shellconfig/` (whole package, after usage census)
- Modify: `internal/config/load.go` (crushrc discovery/merge/warn paths ~1006-1112, `shellconfig.LoadShellConfig` call :1071, sibling logic :1318 — JSON-only precedence mirroring Rust), `internal/cmd` builtin registrations if `shellconfig`/`RegisterBuiltin` config-side usages exist (builder inventories; shell *tool* builtins unrelated to config stay), schema/docs mentions
- Test: `internal/config` load tests (crushrc rows removed/converted to JSON-only + crushrc-ignored diagnostic rows)

**Interfaces:**
- Consumes: D1 (single load path semantics already pinned Rust-side).
- Produces: Go local loader discovers `crush.json`/`.crush.json` only, precedence identical to Rust `config_file.rs` discovery.

- [ ] **Step 1: Inventory + failing tests.** Census `shellconfig` importers and `RegisterBuiltin` config registrations; pin JSON-only precedence table vs Rust. Tests: crushrc-only project ⇒ defaults + diagnostic (builder pins surfacing: load warning vs surfaced error — match Rust-side warn-only), both-files ⇒ JSON loads, `.crush.json`> `crush.json` preserved.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** deletion + load.go simplification.
- [ ] **Step 4: Run tests.** `go test ./internal/config ./internal/cmd` + Rust suite untouched-green spot check.
- [ ] **Step 5: Commit** — `refactor(config): delete crushrc/shellconfig (JSON-only loading)`.

### Task D3: Delete Go server fallback

**Files:**
- Modify: `internal/cmd/supervisor.go` (`resolveSupervisorMode`/`supervisorMode`/env selection deleted; `maybeExecSupervisor` unconditional off-Windows exec; `serverSpawnTarget` always Rust; Windows `crush server`/spawn ⇒ clear unsupported error), `internal/cmd/root.go:1239` stale-check mode usage, `internal/cmd/login.go:245-268` mode seam simplified (client/server ⇒ thin client; local ⇒ in-process), `internal/cmd/server.go` (Go server run path deleted; command execs Rust or errors on Windows)
- Delete (conditional): `internal/server/` package **iff** census proves sole consumer was Go server mode (builder inventories importers incl. tests, client code paths that only *dial* the server stay — they use HTTP client, not this package); if other consumers exist, keep package and record why
- Test: `supervisor_test.go` mode tests replaced with spawn-target/exec tests; Windows explicit-client/server error test; login mode-branch tests updated

**Interfaces:**
- Consumes: D1+D2 single-path world.
- Produces: no `CRUSH_SUPERVISOR` env effect (unset/remove handling builder pins: ignore-with-warning vs unknown-env benign — simplest: variable unread, died naturally; if read anywhere for stale-check, remove), no Go HTTP server in client/server mode.

- [ ] **Step 1: Inventory + failing tests.** Census `supervisorMode()` callers (root.go:365/1239, login.go:263, supervisor.go internal), `internal/server` importers, `CRUSH_SUPERVISOR` references repo-wide (docs/tests/scripts builder lists). Tests: client/server spawn target always Rust binary (env absent/legacy values both), Windows server command unsupported error, login thin-client in client/server + in-process local, stale-check still protects compatible Rust server.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** deletions/simplifications.
- [ ] **Step 4: Run tests.** Full Go cmd/config (+ server pkg if kept) + Rust suite spot-check + `go vet ./...` touched scope.
- [ ] **Step 5: Commit** — `refactor(cmd): delete Go server fallback (Rust supervisor only)`.

### Task D4: Docs + full gate for deletions tranche

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (snapshot mode + crushrc + fallback residuals removed; deletion state recorded), `docs/server/README.md`, schema if affected, `schema.json` regen if tags changed
- Test: none new (gate only)

- [ ] **Step 1: Docs** sweep for stale claims (snapshot mode, CRUSH_SUPERVISOR=go, crushrc support) — grep-verified zero hits in user-facing docs except historical plan records.
- [ ] **Step 2: Full gate.** `cargo test` + clippy `--all-targets -D warnings` + fmt check + `go test ./internal/cmd ./internal/config` (+`./internal/server` if kept) — flake protocol honest.
- [ ] **Step 3: Commit** — `docs(plans): Go-side deletions landed (snapshot mode, crushrc, Go server fallback)`.

## Self-Review

- Spec coverage: snapshot deletion → D1; crushrc deletion → D2; fallback deletion → D3; docs/gate → D4. Windows/local-mode constraints → Global Constraints + D3 tests.
- Review Focus mapping: Windows explicit → D3; fixture fidelity → D1; crushrc-only degradation → D2; login seam → D3; dead-code completeness → D3 census + D4 grep.
- Proportion: three deletion tasks by subsystem + gate; each independently green/revertible within the stacked PR sequence.
