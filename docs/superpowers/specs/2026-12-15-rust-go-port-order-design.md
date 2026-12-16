# Rust Standalone Server: Go→Rust Port Order for Steps 0–3

**Intent.** The Rust execution supervisor (#105) replaces the Go *server* behind the v1 wire seam, but Go still owns three things around it: (re)starting the server for the TUI, loading config files, and interactive login/OAuth initiation — plus two server-adjacent features (pinentry terminal watcher, shell `gpg` interception) that were never ported. This design porting-order document fixes the sequence to move those into Rust: steps 0–3 below, grouped into **one PR** (steps as separate commits inside it), merged **after** the rust-supervisor PR (#105). The TUI is explicitly out of scope and waits (the human partner has a TUI ready separately).

**Why now.** `crushrc` is being deprecated project-wide in favor of `crush.json` (Go is moving away), which removes the one config format that was expensive to port (bash-evaluated builtins). With JSON only, Rust owning config loading becomes a serde + validation port, and login initiation can persist tokens directly into a file Rust owns.

## Goals

- **Step 0 — Auto-start by default (default flip).** Client/server mode becomes the default off Windows: `crush` (TUI and friends) automatically starts the Rust server detached when none is running; no manual `crush server`, no env vars needed. Opt out with explicit `client_server: false` in config or `CRUSH_SUPERVISOR=go` (which auto-starts the Go server instead).
- **Step 1 — Rust `crush.json` loader.** The supervisor discovers, loads, validates, and watches `crush.json` config itself. Go stops sending config snapshots. `crushrc` is ignored by Rust (deprecation landed Rust-first).
- **Step 2 — Login/OAuth initiation in Rust.** Provider login flows (device-code/browser callback) run in the supervisor behind endpoints; the Go `login` command becomes a thin terminal client. Tokens/keys persist into `crush.json` via the step-1 writer.
- **Step 3 — Server-side leftovers.** (a) Pinentry terminal-handover watcher in Rust, publishing the existing event shape over SSE. (b) Shell `gpg` interception seam in Rust's bash spawning, which also gives `pinentry_cache_timeout` its missing consumer (closes #126).

## Non-goals

- The TUI (user has one ready; it waits). Go TUI stays as-is and keeps consuming today's events.
- Windows (#116) — Go-server fallback on Windows remains untouched.
- Removing the Go binary, the Go config loader, or `shellconfig` — those deletions happen after cutover, in a later cleanup once nothing consumes snapshots/codepaths. This design only makes Rust the owner; Go-side removal is a follow-up decision.
- Hyper provider support (closed as not needed, #111). Hyper *login* disposition is a builder pin (see below), not a goal.

## Constraints

- **PR structure:** one PR for steps 0–3, branched off `feat/rust-supervisor-p0-p1`, merging after #105. Inside the PR each step lands as its own commit(s) in order (0→1→2→3) so review can follow the seams; the suite stays green at every step-commit.
- **Wire compatibility:** every step preserves the v1 HTTP/SSE shapes the current Go TUI/client speak. New endpoints/events are additive.
- **No new dependencies** without explicit justification in the step's plan (existing standing rule for the supervisor).
- **JSON only for config:** `crushrc` parsing is *not* ported. If both files exist, Rust follows Go's current precedence discovery minus crushrc (builder pins exact rules from `internal/config/load.go` discovery code) and ignores crushrc (warning log acceptable).
- **Secrets hygiene** (standing): tokens/secrets never logged, never on SSE, redacted `Debug`.
- **Go fallback stays** until a later decision: `CRUSH_SUPERVISOR=go` must keep working through steps 0–3 (Go server + Go loader remain in-tree).

## Approaches considered

- **A. One grouped PR, step-ordered commits, server-adjacent first (chosen).** Order 0→1→2→3 as above, one PR branched off the rust-supervisor branch and merged after #105, with each step as separate commit(s). Each step is motivated by the next step's dependency (config ownership before login persistence; interception seam before cache-timeout consumption). Leaves the app working at every commit.
- **B. One PR per step (four stacked PRs).** Rejected by the user in favor of grouping: most reviewable, but four merge rounds for what is one logical porting tranche.
- **C. Frontend-first.** Rejected: the TUI is the largest single chunk and nothing else depends on porting it; the user has a TUI ready separately.

## The steps (decided shape)

### Step 0 — Auto-start verification/hardening (step 0)

Current state: client/server mode is **off by default** (`client_server` default false, `internal/config/config.go:566`; unset means local in-process mode, `internal/cmd/root.go:454`). When client/server mode *is* on, the machinery already does the right thing: launch calls `ensureServer` (`root.go:827`) → detached spawn via `serverSpawnTarget` (`internal/cmd/supervisor.go:134`); unset `CRUSH_SUPERVISOR` selects Rust off Windows; `crush server` exec-replaces into the supervisor (`maybeExecSupervisor`). Step 0 therefore **flips the default**: `GetClientServer` semantics become on-unless-explicitly-off (env `CRUSH_CLIENT_SERVER` still wins; explicit config `false` opts out to local mode), off Windows only — Windows keeps today's local default pending #116. It also audits/pins every client entry that can need a server (TUI, `run`, workspace setup for `login`), stale-server restart respecting the selected mode, spawn-failure error surfacing, and tests for env-mode × spawn-target × default combinations. This is the user-visible behavior change of the batch: Rust becomes the default execution path.

### Step 1 — Rust `crush.json` loader (step 1)

Rust discovers config files with Go's precedence (user/global/project layering, `.crush.json` over `crush.json`, directory-chain rules — builder pins from `load.go` `Load`/`configPaths` code), parses with serde into the existing snapshot shape (Rust already consumes Go's JSON snapshot in `config_sync.rs`, so the target type largely exists), runs Go's validation set (`ValidateHooks`, `ValidatePrompts`, `ValidateCoreutils`, `ValidateKeybindings`, custom-provider validation, plus schema-level checks Go performs during merge/migration — builder inventories which validators gate load vs. warn), **and replicates full `Load()` enrichment** (decided): `setDefaults` (data-dir/context/skills/agents paths), provider-catalog fetch/cache (builder pins fetch-vs-shared-cache-file mechanics and the workspace-create timeout), `configureProviders` (catwalk merge, shell-var resolution of keys/headers/endpoints, credential-based filtering, network discovery for custom providers), model-selection resolution with persisted fallbacks, and `SetupAgents`. Parity target is observable equivalence with Go `Load` output for the same files+environment, including offline/failure fallbacks — not just raw merged JSON. File changes reload without restart (Go pushes `config/set` on change today; Rust must watch files itself — mechanism is a builder pin, e.g. mtime polling in a supervisor task vs. a watcher). Cutover: a supervisor-side switch (builder pins form — env/flag/default) selects file-loaded config vs. Go-sent snapshot during transition; Go stops sending snapshots once the switch defaults to file loading, but the snapshot path remains until the follow-up Go cleanup. Writes (token/key persistence from step 2 and existing `config/set` field writes) go through one atomic-write path in Rust mirroring Go's `atomicwrite.go` semantics.

### Step 2 — Login/OAuth initiation in Rust (step 2)

Server endpoints start a login flow per provider and report progress/completion (shapes builder-pinned against `internal/cmd/login.go` flows and `internal/login/` + `internal/oauth/{copilot,openai,grok,callback}` packages; serve-time exchanges already exist in Rust from items 1/#110 — this step is *initiation*: device-code display, browser callback receiver, code exchange). The Go `login` command becomes thin: call the endpoint, mirror URL/code/status to the terminal, honor `--force`. Hyper: builder pins disposition (likely: endpoint/cmd returns the existing unsupported behavior, since the Hyper provider is closed-not-needed — but the Go `crush login` default with no args is Hyper today, so the no-arg path needs an explicit answer in the plan). Persisted results write `crush.json` fields through step 1's writer (API keys, OAuth tokens incl. refresh tokens), preserving Go's field names so a Go-server fallback reads the same file. **Mode ruling (builder call, recorded):** under `CRUSH_SUPERVISOR=go` or in local (non-client/server) mode, `login.go` keeps today's in-process Go flow — no login endpoints are added to the Go server, and login does not force-spawn Rust. The thin-client path activates only when a Rust server is selected.

### Step 3 — Watcher + gpg interception (step 3)

(a) Port the pinentry watcher (`internal/pinentry/pinentry.go`: /proc polling, dialog/closing/touch-pending state machine, `Event{active, touch_pending, ctrl_l_redraw}`) into the Rust supervisor, publishing over SSE in the existing shape. The Go TUI may ignore the events initially (TUI waits); a later TUI step consumes them. Polling only while shell commands/prompt activity are in flight, mirroring Go's gating. (b) Design the shell `gpg` interception seam for Rust's real-bash spawning (Go's is an in-process middleware, `internal/shell/gpg.go`): builder pins the mechanism (candidates: BASH_ENV function shim exec'ing `__pinentry-gpg`, PATH wrapper dir, or env-only via `GIT_CONFIG` extension to plain gpg calls) against Go's exact interception conditions (loopback availability probe, argv passthrough, exit-code mapping incl. cancel=2). Landing (b) wires `pinentry_cache_timeout` (#126) to its consumer and closes that issue. **Cache placement ruling (builder call, recorded):** the credential cache lives **server-side in the pinentry socket host** (long-lived supervisor process), consulted before prompting and populated on success, with TTL from `pinentry_cache_timeout` — because the `__pinentry-gpg` relay is per-invocation and cannot carry a cross-call cache (Go's cache likewise lives in its long-lived in-process runner; the wrapper's zero TTL is Go parity and stays). Observable close-out for #126: a second `gpg` credential request for the same key within TTL does not re-prompt; after expiry it does.

## Left to the builder (per-step plan pins)

- Step 0: which entry points currently bypass `ensureServer`; test matrix form.
- Step 1: exact discovery precedence + validation inventory from `load.go`; watch mechanism; cutover switch form; snapshot-path retention duration within the PR.
- Step 2: endpoint shapes; per-provider flow mapping (copilot/openai/grok); Hyper no-arg disposition; callback port rules (reuse MCP OAuth receiver patterns).
- Step 3: watcher poll gating + event publish point; interception mechanism choice with Go-condition parity table.

## Success criteria

- Each step-commit green (full Rust suite + affected Go tests), wire-compatible with the current Go TUI.
- After step 1: supervisor boots and serves a workspace from `crush.json` alone, no snapshot sent.
- After step 2: `crush login copilot|openai|grok` completes against a Rust server and the token works for a subsequent run (Go fallback server can also read it).
- After step 3: watcher events observable on SSE during a real `gpg` sign from a Rust shell; direct `gpg` in a Rust shell prompts through the integrated pinentry when interception conditions hold; #126 closed.
- #105 merge order preserved: the grouped PR merges only after the rust-supervisor PR.
