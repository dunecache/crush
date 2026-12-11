# Rust Supervisor — Monorepo Workspace + Single-Binary Embed Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prepare the repo for an incremental Rust rewrite (Cargo workspace) and ship a single-binary `crush` on Linux by embedding the supervisor into the Go binary, with Windows supervisor temporarily disabled (Go server only, as today).

**Architecture:** Root Cargo workspace (`members=["supervisor"]`, shared lockfile/profile; future crates land as new members without restructuring). Go gains `internal/supervisorbin` with build-tag-gated `go:embed` of per-platform supervisor binaries (Linux amd64/arm64 generated in release CI; other platforms stub-unavailable and fall back to sibling discovery). Spawn resolution order: `CRUSH_SUPERVISOR_BIN` env → embedded (extract to cache) → sibling of `crush` exe. Windows: mode stays `go` (warn on explicit rust), no supervisor asset, embed stub compiles under `embedsupervisor` tag.

**Tech Stack:** Cargo workspace, Go embed + build tags, GitHub Actions (existing pinned SHAs).

**Spec:** `docs/plans/rust-execution-supervisor.md` (packaging gate; Windows deferral) · `internal/cmd/supervisor.go` (current resolution order/env).

## Global Constraints

- No behavior change without `embedsupervisor` tag: default `go build`/`go test` builds use sibling discovery exactly as today (CI without generated embeds stays green).
- `.goreleaser.yml` may gain only the embed tag plumbing needed for Linux builds (GOFLAGS env in release job is preferred over config edits; if config edits required, keep them minimal and Linux-scoped).
- Extraction: content-hash-keyed cache dir (`os.UserCacheDir()/crush-supervisor/<sha256[:16]>/crush-supervisor`), atomic temp+rename, mode 0700, idempotent; extraction failure falls through to sibling discovery, never hard-fails spawn when a sibling exists.
- Windows temporarily disabled: no Windows supervisor asset, `resolveSupervisorMode` Windows behavior unchanged, `GOOS=windows go vet -tags embedsupervisor ./internal/supervisorbin/ ./internal/cmd/` must pass (stub compiles).
- Cargo workspace: single root `Cargo.lock` (delete `supervisor/Cargo.lock`), `[profile.release] strip = "symbols"` allowed; **no `panic="abort"`** (supervisor relies on catch_unwind panic paths).
- Existing workflows' pins/patterns reused; no invented action SHAs. Disk on dev device is near-full: incremental builds only.

## Review Focus

1. **Embed extraction race** — two crush processes extracting simultaneously must not corrupt/exec a partial binary (temp+rename, hash-keyed dir).
2. **Wrong-arch embed picked** — build constraints must select exactly host GOOS/GOARCH; a Linux-arm64 binary in an amd64 build must be impossible by construction.
3. **Default builds break** — `go test ./...` without generated embed files must compile (stub file covers `!embedsupervisor`).
4. **Workspace move breaks artifact paths** — build-supervisor.sh target dir changes (`target/` moves to workspace root); CI cache paths updated accordingly.
5. **Windows stub accidentally enables rust mode** — mode resolution untouched; embed availability must not override the Windows go fallback.

### Task 1: Cargo workspace + embed package + spawn wiring

**Files:**
- Create: `Cargo.toml` (root workspace), `internal/supervisorbin/supervisorbin.go`, `internal/supervisorbin/embed_linux_amd64.go`, `internal/supervisorbin/embed_linux_arm64.go`, `internal/supervisorbin/embed_stub.go` (covers `!embedsupervisor` all platforms + `embedsupervisor` non-Linux), `internal/supervisorbin/supervisorbin_test.go`
- Delete: `supervisor/Cargo.lock`
- Modify: `supervisor/Cargo.toml` (workspace member; remove nothing else), `internal/cmd/supervisor.go` (resolution order env → embedded → sibling), `.github/workflows/supervisor.yml` (Cargo.lock path/cache), `scripts/build-supervisor.sh` (target dir at workspace root — verify `cargo build --manifest-path` still stages correctly)
- Test: Go unit tests (extract logic with fake bytes via internal seam, resolution order with stubbed embed), Linux embed smoke build

**Interfaces:**
- Consumes: current `resolveSupervisorBinary` (`internal/cmd/supervisor.go:61-96`: env stat → sibling; error names `CRUSH_SUPERVISOR=go`), `serverSpawnTarget`/`maybeExecSupervisor` call sites.
- Produces:
  - `supervisorbin.Available() bool`, `supervisorbin.Extract() (string, error)` — extracts embedded bytes for host platform to hash-keyed cache path, returns executable path; `Available()==false` under stub builds. Internal seam `extractTo(bytes []byte, cacheRoot string) (string, error)` for tests.
  - Resolution: env `CRUSH_SUPERVISOR_BIN` (stat-checked) → `supervisorbin.Extract()` when available → sibling of `os.Executable()`. Error message aggregates tried paths + keeps `CRUSH_SUPERVISOR=go` hint verbatim.
  - Embed files named `crush-supervisor_linux_amd64` / `crush-supervisor_linux_arm64` in `internal/supervisorbin/` (gitignored; generated by release CI). `.gitignore` entries added.
  - Root `Cargo.toml`: `[workspace] resolver="2" members=["supervisor"]`, `[profile.release] strip="symbols"`. Root `Cargo.lock` regenerated by cargo.

- [ ] **Step 1: Write failing tests** — Go: extraction writes fake bytes to hash-keyed path, idempotent second call, mode 0700, partial-write safety by construction (temp+rename visible in code); resolution order env>embed>sibling via seam stubs; `!embedsupervisor` build: Available()==false. Rust: workspace still builds (`cargo test --manifest-path supervisor/Cargo.toml --lib` smoke subset).
- [ ] **Step 2: Run to verify failure** — `LD_PRELOAD= go test ./internal/supervisorbin/ ./internal/cmd/ -run Supervisor`; `cargo test --manifest-path supervisor/Cargo.toml --lib cli::`. Expected: FAIL (package missing / lockfile mismatch).
- [ ] **Step 3: Implement** workspace + embed package + wiring per interfaces. Windows stub file must compile with tag: `GOOS=windows go vet -tags embedsupervisor ./internal/supervisorbin/ ./internal/cmd/`.
- [ ] **Step 4: Run tests** — Go supervisorbin/cmd/client tests; cargo lib smoke; Linux embed smoke: copy host release binary to `internal/supervisorbin/crush-supervisor_linux_arm64` (device is android/arm64 — GOARCH=arm64 file selection is by constraint linux+arm64; host GOOS here is android so linux file won't select — smoke via `GOOS=linux GOARCH=arm64 go build -tags embedsupervisor ./internal/cmd/` compile-only + `GOOS=linux GOARCH=amd64 go vet`).
- [ ] **Step 5: Commit** — `feat: Cargo workspace and embedded supervisor spawn resolution`

### Task 2: Release CI embed generation + Windows disable + docs

**Files:**
- Modify: `.github/workflows/release.yml` (pre-goreleaser embed generation for Linux targets only), `.github/workflows/supervisor.yml` (windows vet step), `.gitignore` (embed artifacts), `docs/plans/rust-execution-supervisor.md` (packaging bullet: single-binary Linux embed landed; Windows disabled temporarily)
- Test: YAML parse; `bash -n scripts/build-supervisor.sh`; local `GOOS=windows go vet -tags embedsupervisor` (from Task 1, re-confirm in CI mirror step)

**Interfaces:**
- Consumes: Task 1 embed filenames + `scripts/build-supervisor.sh <target>`; release job's Go version step.
- Produces: in `release` job before goreleaser: rustup stable install, build supervisor for `x86_64-unknown-linux-gnu` (native) and `aarch64-unknown-linux-gnu` (cross via `gcc-aarch64-linux-gnu` + `CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc`), copy outputs to `internal/supervisorbin/crush-supervisor_linux_{amd64,arm64}`, set `GOFLAGS=-tags=embedsupervisor` env for goreleaser step. Darwin/Windows goreleaser builds compile stub (Available()=false) and keep using shipped sibling assets (darwin) / Go server (windows). `supervisor.yml`: add windows vet step (`GOOS=windows go vet -tags embedsupervisor ./internal/supervisorbin/` on ubuntu is enough cross-vet).

- [ ] **Step 1: Edit workflows** per interfaces; keep goreleaser config untouched unless GOFLAGS proves insufficient (then minimal `.goreleaser.yml` ldflags/builds tweak justified in report).
- [ ] **Step 2: Validate** — YAML safe_load both workflows; `bash -n` build script; `git diff .goreleaser.yml` reviewed (empty or minimal justified).
- [ ] **Step 3: Run gate** — `LD_PRELOAD= go test ./internal/cmd/ ./internal/client/ -count=1`; cargo lib smoke subset.
- [ ] **Step 4: Update docs** — spec packaging bullet: single-binary Linux embed landed (env→embed→sibling), Windows supervisor temporarily disabled (Go server), darwin sibling-asset path unchanged.
- [ ] **Step 5: Commit** — `ci(release): embed Linux supervisor in goreleaser builds, disable Windows supervisor`

## Self-Review

- **Spec coverage:** monorepo prep (workspace) → Task 1; single-binary embed → Tasks 1–2; CI update → Task 2 (windows vet in Task 1/2); Windows temporarily disabled → constraint + Task 2.
- **Step scan:** builder decisions scoped (extraction seam, linker env); signatures pinned (`Available`, `Extract`, resolution order).
- **Type consistency:** embed filenames ↔ release generation names identical; cache-dir layout single-sourced.
- **Review Focus:** extraction race (T1 tests), arch selection by build constraints (T1), default-build green (T1 Step 4), Windows stub compile (T1 Step 3 + T2 CI), artifact path stability (T1).
