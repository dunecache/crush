# Shell Spawn Parity Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for steps.

**Goal:** Shell-core children spawn the same way Go's runner effectively executes them: resolved `bash` found via the child's effective `PATH` (not just the supervisor process PATH), non-login semantics (no profile/rc side effects), with sane absolute fallbacks and a clear error when no shell exists.

**Architecture:** `shell.rs` spawn site (`Command::new("bash")` + `-lc`) becomes: resolve shell binary via `resolve_shell(effective_path)` — search effective PATH entries in order (executable regular file named `bash`), then fallback absolutes (`/bin/bash`, `/usr/local/bin/bash`, `/opt/homebrew/bin/bash`), then the same search for `sh` — and spawn resolved path with `-c` (no `-l`). Effective PATH = inherited PATH with caller `PATH` entries applied (same merge `apply_child_env` already computes; builder extracts/reuses that computation so resolution and child env agree).

**Tech Stack:** Rust shell core (`supervisor/src/shell.rs`), in-crate tests with tempdir fake executables.

**Spec:** `docs/plans/rust-execution-supervisor.md:91-96` real-bash deviation bullet (rewrite in Task 2). Go oracles: `internal/shell/run.go:228-237` (interp runner, `Interactive(false)`, env as-is — no profile loading), `internal/shell/exec_unix.go` (`interp.LookPathDir(hc.Dir, hc.Env, args[0])` — PATH from child env).

## Global Constraints

- No `-l` login flag anywhere in shell core (single spawn site verified by grep — builder confirms no other `bash` spawns in supervisor/src).
- Resolution order: effective PATH entries (in order, executable file named `bash`) → fallback absolutes (`/bin/bash`, `/usr/local/bin/bash`, `/opt/homebrew/bin/bash`) → PATH search for `sh` → fallback absolutes for `sh` (`/bin/sh`, `/usr/bin/sh`) → clear spawn error string naming the failure (no panic, exit_code -1 path as today).
- Empty PATH entries: builder pins Go `LookPathDir` semantics (empty entry = cwd? verify in Go source/docs read) and mirrors or documents.
- `$SHELL` ignored (Go interp grammar is bash-like regardless of user shell — parity, documented in bullet).
- Embedded-interpreter grammar differences remain documented divergence (bash-only constructs work here that Go interp may reject; Go shell builtins/turtle absent — turtle stays explicit non-port, blocklist scan stays at tool layer P4). This task does NOT port the interpreter.
- Process-group killing, env forcing/stripping, output capping unchanged. fmt+clippy clean.

## Review Focus

1. **PATH source mismatch** — resolution must search the PATH the CHILD will run with (caller override respected), not the supervisor's process PATH; test with caller PATH pointing at fake bash dir while process PATH lacks it.
2. **Login-profile regression** — dropping `-l` must not break commands relying on profile-exported vars in tests/production paths (grep tests for profile reliance; env already inherited from supervisor process covers PATH/HOME cases Go has).
3. **Fallback sh semantics** — `sh` (dash on Debian/Ubuntu) rejects bashisms; fallback is last-resort only, error-free spawn with sh is still preferable to hard failure (Go interp never hard-fails for missing bash). Pin order in tests with fake dirs.

---

### Task 1: Shell resolution + non-login spawn

**Files:**
- Modify: `supervisor/src/shell.rs` (spawn site ~`:252`, resolution helper near env assembly ~`:408`, module docs `:1-7`)
- Test: in-crate `shell.rs` tests

**Interfaces:**
- Consumes: effective child PATH computation inside `apply_child_env` (builder extracts `effective_path(inherited, caller) -> String` or equivalent single source used by both env application and resolution).
- Produces: `resolve_shell(path_env: &str) -> Option<PathBuf>` (testable with injected PATH + fallback roots param if needed for determinism — builder designs signature so unit tests don't depend on host /bin/bash presence; production call passes real PATH + default roots).

- [ ] **Step 1: Write failing tests.** (a) Profile side-effect: temp HOME with `.bash_profile` echoing marker; exec `echo hi` with caller HOME=temp → output lacks marker (fails today under `-lc`). (b) Resolution unit: fake `bash` executable in temp dir via caller PATH → child runs fake (marker output); PATH without bash but with fake `sh` → sh used; empty search roots + empty PATH → spawn error string, exit -1, no panic. (c) Effective-PATH: supervisor process PATH deliberately lacks fake dir, caller PATH provides it → fake used (resolution follows child PATH, not process PATH).
- [ ] **Step 2: Run to verify failure.** `cargo test --manifest-path supervisor/Cargo.toml --lib shell::` — Expected: (a) marker present today; (b)/(c) fake resolution absent today.
- [ ] **Step 3: Implement** per Global Constraints; update module doc (`bash -lc` → resolved shell `-c`) and test comments referencing `-lc` leader.
- [ ] **Step 4: Run tests.** Shell suites + full lib suite + clippy.
- [ ] **Step 5: Commit** — `fix(supervisor): resolved non-login shell spawn (PATH + fallbacks, no -l)`

### Task 2: Spec bullet + gate

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (real-bash deviation bullet `:91-96`)

- [ ] **Step 1: Rewrite bullet.** Spawn parity landed: resolved bash via child PATH + fallbacks, non-login (no profile side effects), sh last-resort. Remaining honest deviations: grammar differences vs Go embedded interpreter (bash constructs beyond Go subset run here; Go shell builtins absent), turtle remains explicit non-port, dangerous-command blocklist applies at shell-tool layer (P4) not in this core.
- [ ] **Step 2: Full gate.** `cargo test` + clippy -D warnings + fmt (flake protocol honest).
- [ ] **Step 3: Commit** — `docs(plans): shell spawn parity landed`

## Self-Review

- Spec coverage: spawn resolution + non-login (T1 tests a–c), docs truth (T2). Interpreter port explicitly out of scope with reasons in Global Constraints.
- Review Focus mapping: PATH-source → test (c); profile regression → test (a) + full shell suites; fallback order → test (b) unit rows.
- Proportion: single implementation task; resolution helper is the only new surface.
