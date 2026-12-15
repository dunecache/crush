# Rust Supervisor Polish — CI, Packaging, Deflake Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the supervisor mergeable and releasable: CI that builds/tests the Rust crate and guards migration drift, release packaging for the `crush-supervisor` sibling binary, deflaked kill-timing tests with Go latency parity, and an updated PR.

**Architecture:** New GitHub workflow `supervisor.yml` (cargo test/clippy + migration drift) complements existing Go CI. Packaging adds native-runner jobs to the release workflow (no goreleaser surgery) uploading `crush-supervisor` archives as release assets via `scripts/build-supervisor.sh`. Latency parity splits exec grace (2s, Go `exec.go:18`) from manager kill wait (5s, `background.go:210`) and drains readers to EOF/grace on cancel.

**Tech Stack:** GitHub Actions (native runners, pinned checkout SHA matching existing workflows), rustup stable, bash, Rust 1.99.

**Spec:** `docs/plans/rust-execution-supervisor.md` (P5 release gate #6: sibling must ship in artifacts) · Final-review recommendations (P2/P3/P5).

## Global Constraints

- CI must not break existing workflows: new `supervisor.yml` triggers on push to main + pull_request, `permissions: contents: read`, concurrency group like build.yml, pinned actions SHAs copied from existing workflows (no invented SHAs).
- Rust toolchain in CI via official rustup install step guarded by `command -v rustup` (runners preinstall inconsistently); edition 2024 requires rustc ≥1.85 — install `stable`.
- Migration drift check is a hard gate: `diff -r internal/db/migrations supervisor/src/migrations` must be empty (embedded copies byte-identical).
- Packaging: `.goreleaser.yml` untouched. `.github/workflows/release.yml` gains a `supervisor-assets` job (needs: release) with native matrix (ubuntu/macos/windows), building via `scripts/build-supervisor.sh`, uploading `crush-supervisor_<tag>_<os>_<arch>.tar.gz` assets with `gh release upload --clobber`. Windows binary shipped too (compiles via cfg stubs; Go default ignores it).
- Kill latency parity: shell SIGINT grace = 2s (Go `exec.go:18 killTimeout` default — verify exact Go value in code before changing), manager kill wait stays 5s. Reader tasks on cancel drain until EOF or grace deadline (not fixed 200ms), then abort.
- Deflake: kill-timing tests normalize child SIGINT disposition (`trap - INT` reset inside test commands or explicit bounds derived from grace constants) so inherited IGN from the test harness environment cannot flake them; assertions use configured bounds, not magic <5s where grace is involved.
- Spill prune: at most once per hour per spill dir (in-process last-sweep map), pattern-gated as before.

## Review Focus

1. **CI silently not running on PRs** — trigger/concurrency mistakes make the workflow decorative. Verify trigger YAML by inspection against build.yml patterns.
2. **Release job breaks upstream goreleaser flow** — packaging additions must be additive (needs: release, no changes to existing steps/env).
3. **Deflake masks a real regression** — bounds must still catch a wedged kill (upper bound = grace + reader join + slack, asserted).
4. **Latency split breaks kill guarantees** — 2s grace must still escalate SIGKILL to the whole group; manager 5s wait unchanged.

## File Structure

```
.github/workflows/supervisor.yml      # NEW: cargo test/clippy + migration drift
scripts/build-supervisor.sh           # NEW: release build wrapper (target arg, strip, tar stage)
.github/workflows/release.yml         # MODIFY: supervisor-assets job (additive)
supervisor/src/shell.rs               # MODIFY: grace constant 2s, reader drain-to-EOF/grace, spill sweep throttle
supervisor/src/background.rs          # MODIFY: kill wait const stays 5s (verify separation), test deflakes
docs/plans/rust-execution-supervisor.md # MODIFY: packaging/CI status
```

### Task 1: CI workflow (cargo + migration drift)

**Files:**
- Create: `.github/workflows/supervisor.yml`
- Test: YAML parse (`python3 -c yaml.safe_load`), local command parity (cargo test/clippy/diff already green locally — record)

**Interfaces:**
- Consumes: existing workflow conventions (`.github/workflows/build.yml` pinned SHAs, concurrency, permissions).
- Produces: workflow `supervisor` on push(main)+PR: job on ubuntu-latest — checkout (pinned v7.0.1 SHA from build.yml, persist-credentials: false), rustup install stable minimal if needed, `cargo test --manifest-path supervisor/Cargo.toml`, `cargo clippy --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`, `diff -r internal/db/migrations supervisor/src/migrations`, `cargo build --release --manifest-path supervisor/Cargo.toml` smoke. Cache: actions/cache keyed on Cargo.lock (pinned SHA from release.yml cache action v6.1.0 pattern — copy exact pin).

- [ ] **Step 1: Write workflow file** per interfaces.
- [ ] **Step 2: Validate** — python yaml.safe_load; `bash -n` n/a; run the exact commands locally (cargo test/clippy/diff) record tails.
- [ ] **Step 3: Commit** — `ci(supervisor): cargo test/clippy and migration drift workflow`

### Task 2: Release packaging (supervisor sibling assets)

**Files:**
- Create: `scripts/build-supervisor.sh`
- Modify: `.github/workflows/release.yml` (additive job)
- Test: `bash -n scripts/build-supervisor.sh`; local run builds release binary + tarball shape check (`tar tzf` lists `crush-supervisor`); YAML parse of release.yml.

**Interfaces:**
- Consumes: Task 1 rustup pattern; release.yml existing permissions (contents: write already on release job — new job declares its own).
- Produces:
  - `scripts/build-supervisor.sh`: args `<target-triple>` optional (default host); `cargo build --release --locked --target $T --manifest-path supervisor/Cargo.toml`, strip binary, stage `dist/crush-supervisor` (+ `.exe` on windows-msvc target), print path. `set -euo pipefail`.
  - release.yml job `supervisor-assets`: `needs: release`, matrix native: ubuntu-latest→x86_64-unknown-linux-gnu (+aarch64 via cross linker env if simple — builder may limit to x86_64 Linux + arm64 macOS + x86_64 windows and document; prefer covering goreleaser's main targets where native runners exist: linux/amd64, linux/arm64 (ubuntu-24.04-arm runner if used by builder judgment — else cross), darwin/amd64+arm64 (macos runner native arch only per job...), windows/amd64. Keep matrix explicit and honest in report.), rustup install, `bash scripts/build-supervisor.sh <target>`, tar.gz naming `crush-supervisor_${tag}_${os}_${arch}.tar.gz`, `gh release upload` with GH_TOKEN.

- [ ] **Step 1: Write script + workflow job** per interfaces.
- [ ] **Step 2: Validate locally** — bash -n; run script for host target producing tarball with binary inside; python yaml parse release.yml; confirm goreleaser section untouched (`git diff .goreleaser.yml` empty).
- [ ] **Step 3: Commit** — `ci(release): ship crush-supervisor sibling release assets`

### Task 3: Deflake + kill-latency parity + spill re-sweep

**Files:**
- Modify: `supervisor/src/shell.rs`, `supervisor/src/background.rs` (constants/tests), possibly `supervisor/src/tools.rs` spill callers if sweep API changes
- Test: existing shell/background suites

**Interfaces:**
- Consumes: P3 shell core (escalation, readers), Go constants (`exec.go:18` grace verify value, `background.go:210` 5s).
- Produces:
  - Split constants: `EXEC_GRACE=2s` (shell SIGINT→SIGKILL) vs manager `KILL_WAIT=5s` (unchanged). Reader drain: on token cancel readers continue until EOF or grace deadline (join with timeout = remaining grace + small slack), then abort — replacing fixed 200ms stop.
  - Spill sweep throttle: per-dir last-sweep Instant; sweep at most once/hour/dir (first spill in process always sweeps).
  - Deflaked tests: kill-timing tests normalize disposition (test commands reset SIGINT trap: `trap - INT; exec sleep N` style or explicit `trap "" INT TERM` where SIGKILL path intended) and assert bounds from constants (grace+slack) not hard <5s. The 3 historically flaky tests (ceiling/kill_owned/precancelled) pass under SIGINT-ignored launch too — verify by launching test binary with SIGINT ignored if feasible in report (document method).

- [ ] **Step 1: Write failing/updated tests** — adjust existing timing asserts to constant-derived bounds; add reader-drain test (SIGINT trap prints after 500ms → output retained).
- [ ] **Step 2: Run to verify** — targeted shell/background suites.
- [ ] **Step 3: Implement** constants split + drain + sweep throttle.
- [ ] **Step 4: Run tests** — full cargo suite + clippy.
- [ ] **Step 5: Commit** — `fix(supervisor): split exec grace from kill wait, drain readers, throttle spill sweeps, deflake kill tests`

### Task 4: Gate + docs + PR update

**Files:**
- Modify: `docs/plans/rust-execution-supervisor.md` (status: CI/packaging done), `docs/plans/README.md` if row scope mentions packaging
- Test: full gate

**Interfaces:**
- Consumes: Tasks 1–3. Produces: gate evidence; pushed branch; updated PR #105 body summarizing P3+P4+P5+providers+polish; final report.

- [ ] **Step 1: Run the full gate** — cargo test + clippy; `LD_PRELOAD= go vet ./internal/cmd/ ./internal/proto/` + `go test ./internal/cmd/ ./internal/proto/ ./internal/server/ -short -count=1`; workflow YAML parse; migration diff empty. Expected: PASS (known flakes: rerun once with disclosure if trio flakes).
- [ ] **Step 2: Update docs** — limitations: packaging gate closed (assets in release workflow), CI cargo job live; remaining known limitations unchanged (Vertex, thought signatures, TCP authn decision, copilot/hyper fail-fast).
- [ ] **Step 3: Push + PR body** — push branch to origin; `gh pr edit 105 --repo dunecache/crush --body-file <updated body>` summarizing all phases + CI/packaging + test evidence + merge-danger (two-way, opt-out retained one release... note default flipped in P5: CRUSH_SUPERVISOR=go fallback).
- [ ] **Step 4: Commit** — `docs(plans): mark supervisor polish (CI/packaging) implemented` (docs commit before push in step 3 order — builder sequences correctly).

## Self-Review

- **Spec coverage:** P5 release gate (packaging) → Task 2; final-review recommendations (CI job, drift check, deflake, latency parity, spill re-sweep) → Tasks 1, 3; PR readiness → Task 4.
- **Step scan:** workflow/script shapes pinned; no invented action SHAs (copy from existing workflows).
- **Review Focus:** CI trigger correctness (T1 review), additive-only release change (T2), deflake-with-teeth (T3), grace split safety (T3).
