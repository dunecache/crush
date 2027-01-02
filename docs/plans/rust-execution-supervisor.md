# Rust Execution Supervisor — Design

Status: **P5 implemented + CI/packaging polish done (default flipped;
Go fallback retained one release)**. Subagents/lifecycle/compaction
landed; the `execute` Code Mode tool landed (#113, rquickjs sandbox
with gated catalog calls and decision-B uncatchable gate stops;
turtle remains an explicit non-port); the first-party `search`
tool landed (#114, DuckDuckGo Lite over the shared transport
client; provider-defined `web_search` forwarding landed for the
Responses + Anthropic clients per the programmatic
provider-defined surface — no production enablement registers
one today, mirroring Go); providers landed except
Hyper (the `hyper` id fails fast as
unsupported) —
Anthropic, OpenAI-compatible, Google AI Studio (API-key), Vertex
AI (service-account auth, Gemini + Claude publishers), Azure
OpenAI, OpenAI Responses, and AWS Bedrock InvokeModel clients have
landed (OpenRouter/Vercel serve through the OpenAI-compatible client
with gateway default bases). Thought signatures are carried and
replayed (Google `thoughtSignature` verbatim on the next part,
Anthropic thinking blocks with signature); Bedrock profile/SSO/IMDS
resolution landed (web-identity and assume-role residuals are listed
below).
CI (`supervisor` cargo/clippy + migration-drift workflow) and release
packaging (sibling `crush-supervisor` assets + Linux embedded
supervisor) have landed — packaging
gate closed pending first-tag verification: the packaging workflow is
unexercised until the first `v*.*.*` tag push (darwin cross, ubuntu arm
runner, and `gh release upload` unverified live); there is no Windows
supervisor asset (Windows uses the Go server by design) — see the
packaging bullet below.
Approved design (topology/persistence/scope decisions below); supersedes
the Approach-A sketch as amended by the builder check. Implementation
detail lives in the writing-plans follow-up, not here.

Known limitations / follow-ons (honest status):

- Real providers landed in P2, and the provider follow-ons have
  since completed: the retry engine (header-driven, shorten-only 8s
  cap, auth/overflow exclusions, interruptible waits, `agent_retry`
  events) plus Anthropic, OpenAI-compatible, Google AI Studio
  (API-key), Azure OpenAI, OpenAI Responses, and AWS Bedrock
  InvokeModel (SigV4/eventstream) streaming clients, resolved per
  run from the synced workspace config snapshot.
  OpenRouter/Vercel resolve through the OpenAI-compatible client
  with their gateway default bases (`https://openrouter.ai/api/v1`,
  `https://ai-gateway.vercel.sh/v1`) when no `base_url` is
  configured. The stub provider remains only behind
  `CRUSH_SUPERVISOR_STUB` for tests. Limitations: **Responses
  selection follows Go per kind** — `provider_options.api`
  (`responses`/`chat`) wins everywhere; the openai kind then
  decides by per-model wire type (`models[].type` row wins over
  entry `type`; any present non-`responses` wire pins Chat —
  including legacy v2 names, which Go snapshots pre-normalize,
  an accepted fixture-only divergence), falling back to a
  faithful port of Go's
  `IsResponsesModel` (69-id list + `gpt-(?:[4-9]|[1-9]\d)`
  pattern) only when no wire type is present. Azure never
  consults wire type (Go azure design: explicit api, else the
  same `IsResponsesModel` port). **Vertex AI auth has landed**
  (#109) — the `vertexai` id and google entries with a
  Vertex-shaped (`projects/`) base resolve to Vertex clients
  backed by service-account credentials
  (`GOOGLE_APPLICATION_CREDENTIALS`, else the well-known ADC file
  `$HOME/.config/gcloud/application_default_credentials.json`):
  an RS256 JWT assertion (iss = client_email, cloud-platform
  scope, aud = token endpoint, 1h exp) exchanges for a Bearer
  token cached per provider instance (60s early refresh;
  success-path single-flight, per-waiter re-exchange on failure
  — Go `ReuseTokenSource` parity on the Gemini path; the
  Anthropic publisher path re-derives credentials per send in
  Go, so the supervisor's cached exchange there means strictly
  fewer exchanges, same tokens). Gemini models stream via
  `publishers/google` (`streamGenerateContent`); models whose id
  contains `claude`/`anthropic` route to `publishers/anthropic`
  (`streamRawPredict`, body `anthropic_version:
  vertex-2023-10-16`) by Go's substring predicate; reasoning
  effort is not applied on that route (Go keys vertexai options
  as `google`, so the delegated Anthropic client never sees it).
  Project/location
  sourcing is an accepted divergence from Go's loader (Go
  requires both `VERTEXAI_PROJECT` and `VERTEXAI_LOCATION` env
  and skips the provider otherwise): explicit `projects/` base
  parse > entry field > `VERTEXAI_PROJECT`/`VERTEXAI_LOCATION`
  env > `GOOGLE_CLOUD_LOCATION` (location only) > SA
  `project_id` (project only) > `us-central1` (location only);
  no project anywhere fails not-configured naming the gap, and
  a missing/unparsable SA source fails the same way (never an
  AI Studio fallback). Residuals: GCE metadata-server ADC,
  `authorized_user` (refresh-token) and external-account /
  web-identity credential JSON types (clean not-configured naming
  the unsupported type), and gemini-id AI Studio entries keep
  the API-key client even for claude-named models (Go's
  degenerate empty-project delegation is not ported).
  **Bedrock credentials resolve through the
  local + remote AWS chain** (implemented legs in Go order):
  snapshot `api_key` bearer (any non-empty string) >
  `AWS_BEARER_TOKEN_BEDROCK` > env static keys > shared-profile
  static keys (credentials file wins credential fields; region
  from the merged profile, credentials side overriding) > SSO
  portal exchange > `credential_process` > container endpoint
  (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`/`FULL_URI`, auth
  token from env or `_FILE`) > IMDS (token PUT with IMDSv1
  fallback). Remote legs run on a spawned thread under one
  shared 5s deadline; errors/timeouts fall through silently,
  and with no leg yielding credentials resolution fails
  not-configured naming the missing AWS credentials. The
  `bedrock-europe` id's option region is `eu-west-1` (Go
  `WithBedrock` option: beats region env/profile; a base-host
  region still wins). Residuals: web-identity tokens (env and
  profile), `credential_source`, and `source_profile`/
  assume-role chaining are not implemented (clean fallthrough;
  an assume-role profile with static keys yields the raw base
  keys, and a role-only profile may fall through to IMDS);
  `aws login` sessions stay unimplemented (distinct DPoP/cache
  shape); SSO tokens refresh only when the cache file carries
  a client registration (`clientId`/`clientSecret`/
  `refreshToken`), else clean fallthrough (no stale token
  presented), and SSO endpoints assume the aws partition
  (aws-cn misroutes to fallthrough); cross-process refresh
  flock/disk adoption is not ported — resolution is in-process
  per run (refreshed SSO tokens are written back to the cache
  file); IMDS IPv6 endpoint-mode env/profile is ignored;
  FULL_URI http hosts are restricted to loopback/ECS/EKS
  link-local addresses (https unchecked), mirroring the SDK;
  expired endpoint credentials fall through instead of entering
  a refresh cache. **Thought
  signatures are carried and replayed** — Google
  `thoughtSignature` values ride the persisted reasoning part and
  are emitted verbatim on the next text/functionCall part;
  Anthropic thinking blocks replay with their signature (raw
  string round-trip, no decode/re-encode). **Copilot serving and
  import landed** — the `copilot` id resolves through the
  OpenAI-compatible client at `https://api.githubcopilot.com`
  (snapshot `api_key` bearer / oauth `access_token` mirror; the
  stamped VS Code headers merge at resolution when an oauth token
  is present and `X-Initiator` is user/agent per built wire;
  minted Copilot tokens expire in ~30 min and are re-minted
  serve-time on expiry/401 from the stored GitHub refresh token
  under the shared refresh lock, mirroring Go's coordinator;
  `messages`-wire models route to the Anthropic client at the
  copilot base with the merged headers and no initiator
  decoration).
  `POST …/config/import-copilot` mirrors Go: it reads the single
  plaintext disk source `$HOME/.config/github-copilot/apps.json`
  (key `github.com:Iv1.b507a08c87ecfe98` → `oauth_token`),
  exchanges it for a minted token, and stores oauth + `api_key`
  mirror under the refresh lock, publishing `config_changed` only
  on success. Residuals: the Windows `%LOCALAPPDATA%` disk path
  is not read (the supervisor is unix-serving; Windows uses the
  Go server) → `success:false` there; any disk read/parse error,
  the already-configured guard, or an exchange failure answers
  200 `{token:null, success:false}` with no write and no publish,
  as in Go (Go has no gh-hosts or VS Code secret-storage disk
  sources). **The `hyper` id fails fast as unsupported** (never
  a silent misroute). **Azure API version is
  env-only** — Azure chat uses Go's canonical `/openai/v1` base
  with the deployment as the body's `model`; an `api-version`
  query is sent only when `AZURE_OPENAI_API_VERSION` is set at
  resolution. A workspace whose selected provider has no Rust
  client (or no default base) fails runs fast with a
  not-configured error (naming the provider when a provider id is
  known).
- Shell + background jobs landed in P3: a shell process core (capped
  per-stream output buffers with spill-to-file under the workspace
  data dir's `shell-output/`, process-group bounded kills), the
  background manager (foreground-to-background detach, owner-scoped
  `KillOwned`, running ceiling, 250-job / 8h finished retention,
  tail/sequence polling), the foreground runner (auto-background
  threshold, cancel/detach race resolution, `tool_progress` events),
  and the bang-mode `shell-command` endpoint (persisted
  `ShellCommand` part, exit code, stderr combined on failure).
  Limitations: **shell spawn parity, interpreter deviation
  remains** — the core spawns a resolved shell (`bash` via the
  child's effective PATH, then `/bin/bash`-style absolutes, then
  `sh` last resort) with `-c` and no login profile (including
  `BASH_ENV` stripping), matching Go's non-interactive
  interpreter environment. Grammar still differs: bash-only
  constructs run here that Go's embedded interpreter may reject,
  Go shell builtins are absent, and **turtle** remains an
  explicit non-port; the dangerous-command **blocklist** applies
  at the shell-*tool* layer (P4), not in this core (`execute`
  has since landed as its own tool — see the P4 bullet);
  **pinentry/askpass wiring landed** — integrated pinentry (JSON
  prompt socket server, `__pinentry-gpg` loopback wrapper, env
  injection; no Assuan server, mirroring Go) and integrated ssh
  askpass (JSON prompt socket server, `__ssh-askpass` wrapper
  program, prompt classification for password/passphrase/PIN/
  confirm/touch, touch notices held until the helper disconnects)
  are wired: both servers start once per server process (pinentry
  gated by `pinentry_integrated`, default true; ssh askpass
  unconditional, mirroring Go `app.go`), route prompts over the
  live workspace prompt services with the zero-subscriber
  `ErrNoPrompter` gate sampled before registering, and shell
  children get the wrapper env (`GitWrapperEnv`/`AskpassEnv`)
  replacing stale inherited values — the seven redirect keys are
  stripped outright first (deletion, not blanking; indexed
  `GIT_CONFIG_*_1+` survive inert without `GIT_CONFIG_COUNT`, Go
  parity), then re-set from the live integrations when enabled
  (hooks included, via the same shell core); when disabled or a
  start fails, shells stay strip-only (warn and continue, as in
  Go). Landed since: the terminal-handover **watcher** (step 3a —
  `/proc` polling gated on tracked shell/prompt activity, publishing
  the Go `Event{active, touch_pending, ctrl_l_redraw}` shape over
  SSE; the Go TUI does not consume the events yet); direct shell
  **`gpg`/`gpg2` interception** (step 3b — credential operations
  use the process-global runner and configured
  `pinentry_cache_timeout`: standalone literal commands run
  in-process; compound commands use private PATH shims that relay
  to the same host runner. Git's `gpg.program` wrapper remains
  separate and zero-cache; explicit caller-managed
  passphrase/pinentry options and non-credential operations stay
  plain; literal explicit paths in compound commands are rewritten
  to the same shim without changing argv). The
  **`pinentry_cache_timeout` consumer** (#126 closes with this PR's
  merge: the credential cache lives in the long-lived host runner
  with the configured TTL, keyed on the relay-conveyed status cache
  key (fingerprint‖key_id‖holder, Go parity — never the `-u`
  display fallback; empty status key never caches)). Queued next:
  the Go-side deletions for steps 0–3 (Go config loader/enrichment,
  Go pinentry watcher + in-process interception middleware, replaced
  by the Rust supervisor paths above) and Go TUI consumption of the
  watcher events. **D4**: the
  zero-subscriber `ErrNoPrompter` gate counts live SSE subscribers
  on the workspace broker, whereas Go counts fan-in subscribers
  (the app subscription in `app.go`, present whenever the app is
  alive regardless of connected SSE clients) — with no SSE client
  attached Rust falls back (plain gpg / clean ssh abort) where Go
  would still prompt; **D7**: the askpass driver-terminal secret
  read keeps canonical-mode line editing (ECHO off, `read_line`)
  whereas Go uses `term.ReadPassword` (byte-wise, own
  backspace/EOF handling) — editing keys, Ctrl-C/EOF edges, and
  pasted multi-line input can differ; the
  askpass driver-terminal (`/dev/tty`, sshpass) path is ported;
  Windows n/a (unix-serving supervisor; Go disables both
  integrations there). The
  shell ***tool* dispatch** over
  this runner landed in P4; first-message titling on the
  shell path falls back to **title-only** (`"$ <command>"` on an
  untitled session) when small-model titling (landed in P5) yields
  no title.
- Tools landed in P4: native `shell` (over the P3 runner, with Go
  output formatting and background support; backgrounded shell jobs
  **notify the session on completion** — idle sessions get a wake
  turn with the notice, busy sessions fold it in hidden, exactly
  once, and non-interactive supervisors record it without waking),
  `read`/`write`/`edit`/
  `grep`/`glob`, `question`, and `skill`, all behind the
  PreToolUse-hooks-before-permissions gate (normal/yolo/sysadmin
  modes, session grants/auto-approve, cancel-while-pending).
  The `execute` tool (#113) has landed: a sandboxed-JS Code Mode
  tool (rquickjs; `tools`/`fetch`/`console` globals) whose catalog
  calls run the same hooks→permissions gate per call, with
  **uncatchable stops (decision-B Go divergence)** — a hook halt or
  permission deny-stop inside a program aborts execution and stops
  the turn exactly as a direct call would, instead of throwing a
  catchable JS error the program could swallow (plain hook/yolo
  denies stay catchable); turtle/jq semantics are not ported (the
  shell tool runs the OS `bash -lc`). Sandbox `fetch` is ungated
  by design (Go parity — catalog calls pass the
  hooks→permissions gate, program HTTP does not; only size/time
  caps apply, so programs can reach any URL the host process can
  — SSRF note), and its HTTP client is built per Execute
  (connections pool across one program's fetches, not across
  programs). The `search` tool (#114) has landed: a first-party
  DuckDuckGo Lite tool (randomized browser headers, anomaly/202
  rate-limit detection never parsed as empty results, global
  throttle pacing raced against the run token) over the shared
  transport client, classified safe (network read-only: never
  prompts in normal mode). Queries go to DuckDuckGo by default;
  disable the tool by adding `search` to `disabled_tools`.
  Provider-defined `web_search`
  forwarding has landed for the OpenAI Responses and Anthropic
  clients (server-tool advertise/decode/replay, provider-executed
  parts never dispatched locally; Bedrock shares the decode/replay
  path but its tools builder never advertises a supplied def —
  no production wiring registers
  a provider-defined tool today, so nothing advertises it
  unprompted — parity with Go.
  Limitations: the MCP host (#115) has landed (stdio lifecycle,
  gated tools/resources/prompts, management endpoints, and
  server-side channels — see the Channels gate below); the
  streamable HTTP and legacy SSE transports and the MCP OAuth
  flow (discovery, dynamic registration, PKCE callback, token
  persistence/refresh, bounded 401 handling) have landed on top
  (#11). OAuth residuals: the refresh flock/disk adoption is
  in-process per supervisor (no cross-process lockfile, no
  on-disk token adoption between processes), metadata-document
  client registration is not configured (pre-registered and DCR
  only), and the supervisor never opens a browser itself (the
  auth-url value is opened by the TUI); LSP was removed
  from main by design (no port planned): a call naming one (or a tool filtered out for the main
  agent, e.g. `write` under `plan`) returns a clear tool error
  result and the turn continues so the model can adapt (never a
  silent stub, never a turn stop); tool calls run in the session's
  directory (the DB session `directory`, falling back to the
  workspace base) with per-agent filtering (subagent tool sets
  landed in P5; `question` is stripped for headless and subagent
  runs, and `subagent` cannot delegate recursively); no LSP
  diagnostics, filetracker, or history side effects are produced
  (in-memory read-tracking only enforces must-read-before-write/
  edit); skill discovery comes from the creation-time config
  snapshot (skills added/removed after workspace creation are not
  discovered), but a discovered skill's file content is re-read
  fresh at call time; builtin `crush://` skills are embedded and
  readable via `skill` and virtual `read`; the edit tool's
  whitespace fallback is a bounded port (exact-match paths are
  faithful; the fallback does whole-line matching with Go's
  indentation adaptation within bounded scans). Interactive
  top-level turns now auto-continue short premature `end_turn`
  narration after tool work or a continuation prompt (at most two
  hidden nudges; when work is already queued, the nudge is appended
  behind it without duplicating the run terminal).
- Subagents + lifecycle + compaction landed in P5: the native
  `subagent` tool (read default / write / custom variants, sync and
  detached dispatch with parent-wake reports, `sessionID` resume,
  parent-cancel cascade, per-variant tool filtering with
  `subagent` excluded from children); workspace create/detach grace
  timers and idle self-shutdown; orphan-subagent settle-on-read;
  shutdown draining (no new runs accepted once closing); and manual
  compaction, budget-triggered auto compaction at step boundaries
  (#117) with the context-overflow error as backstop, +
  summarization + small-model session titling in the run loop. The
  default supervisor is now Rust off Windows
  (`CRUSH_SUPERVISOR` unset); `CRUSH_SUPERVISOR=go` retains the Go
  server as fallback for one release. Limitations: reasoning
  effort resolves by layer — the subagent `model` override's
  `#effort` segment first (strict enum validation — an unknown
  effort fails the tool call), then the snapshot
  `provider_options` layers (model layer over provider layer,
  each read by the serving kind's own key: flat
  `effort`/`reasoning_effort`, or nested
  `thinking_config.thinking_level` / `reasoning.effort`), then
  the selected model's snapshot `reasoning_effort` field
  (lenient: unknown values dropped) — and is emitted per
  protocol per the Go liteprovider mappings; a present but
  invalid `provider_options` effort drops effort entirely and
  blocks every lower layer, with no resolution error (Go
  presence-blocks-fill + parse-drop parity); Google's
  `thinking_level` alone is accepted case-insensitively and
  normalized to the canonical union form; the Go
  catwalk-defaults layer beneath the provider layer is absent
  from the Rust snapshot (residual), and the numeric Google
  `thinking_budget` provider option remains unread
  (residual); a same-process resume without `params.model`
  retains the previous dispatch's provider/model/effort
  override, but a resume after supervisor restart must
  re-supply `params.model` to retain them (restart
  persistence deferred to #120); TCP bearer-token
  authentication is available (trust-model bullet below — token
  configured via env/file is required on TCP, loopback included);
  the provider follow-ons (Google-family/Azure/Responses/Bedrock +
  OpenRouter/Vercel defaults) have since landed — see the P2 bullet
  for the remaining provider limitations (Hyper
  unsupported, Bedrock credential-chain residuals, thought
  signatures carried/replayed; Responses selection and Copilot
  since landed — see their bullets).
  Fan-out: consecutive `subagent` calls in one step are gated
  serially (hooks/permissions per call), then executed
  concurrently with results in call order; non-subagent tools
  stay sequential. Signal drain: SIGINT/SIGTERM latch closing,
  tear down hosted workspaces (runs, detached subagents, shell
  jobs) with a bounded shell-kill wait, then exit gracefully;
  SIGHUP is ignored/logged (Go reloads config on SIGHUP — not
  ported). Summarization divergence: Rust summarizes with the
  configured small model (else large); Go summarizes with the
  large model.
- Custom subagent discovery + live refresh landed (#121): the
  Rust supervisor discovers custom agents from `agents_paths`
  itself and refreshes them at every `subagent` dispatch via a
  stat fingerprint (`(path, len, mtime)`; cache in-process only —
  the directory list and a snapshot-agents content hash also key
  the cache). The Go snapshot wire is unchanged (`mode`,
  `source_path`, `system_prompt`, and `model_selection` still do
  not cross it); discovery is supervisor-side. Directories: the
  snapshot's `options.agents_paths` verbatim when present and
  non-empty (relative entries anchored at the workspace path;
  empty entries skipped), else the Go defaults — the
  `CRUSH_AGENTS_DIR` override or `<home.Config()>/crush/agents`,
  plus project `.crush/agents` directories walking from the
  workspace up to the git root (root-first, later wins). The walk
  is recursive (`.md` case-insensitive, symlinks followed with a
  cycle guard) and honors frontmatter `model` (incl. `#effort`),
  `tools`, body, `mode`, and `base`, with Go `mergeCustomAgents`
  parity: reserved ids (`coder`/`task`/`plan`/`read`/`write`) and
  `disabled` files skipped, invalid models skipped, mode parsed
  Go-style (primary/`agent` rejected as subagents; unknown values
  fall back to subagent), and base-chain inheritance of allowed
  tools/MCP/context paths (file `tools` overrides when present;
  cycles/unresolved bases skipped). Precedence: a discovered
  definition wins same-id over the creation snapshot; an id
  discovered earlier in this process but now absent is removed
  from the effective snapshot via a tombstone keyed by the hash
  of the snapshot entry it was taken against (a genuinely
  re-added entry with different content stands); snapshot-only
  ids stand unchanged. A malformed file dispatched by its
  frontmatter id or filename stem errors naming the file and the
  parse failure; other dispatches are unaffected. An explicit
  dispatch `params.model` still wins over a file's model. Prompt
  delivery is suffix-only: the body reaches the child as Go's
  `<agent_instructions>` suffix block in its effective prompt,
  but Go's base-scaffold rendering (the `coder`/`task`/`plan`
  template text) and `WithSkills` prepend are **not** rendered
  for any agent in Rust — a pre-existing prompt-architecture
  divergence (the resolved `base_prompt` is carried but never
  rendered). Residuals: a hand-rolled YAML subset parser
  (anchors/aliases/tags, block scalars `|`/`>`, flow/nested maps
  and continuation lines under known keys, tabs, and other
  out-of-subset constructs are a per-file error; numeric/typed
  scalars read as plain strings rather than yaml.v3-typed
  values; duplicate keys last-wins; invalid UTF-8 is
  lossy-decoded); scan caps (512 files total and 256 KiB per
  file per pass — excess/oversize files are skipped with an
  error, never a hang); fingerprint blindness (an edit preserving
  both mtime and size is missed until a later stat-visible
  change); and the deleted-before-first-discovery residual (an
  id deleted before this process ever discovered it has no
  tombstone, so a stale creation-snapshot entry for it stands).
- Retained subagent context on mid-generation stops landed
  (#120): a child stopped by a provider error (429/reset/timeout,
  provider-stopped `error`/`canceled` finishes), output-token
  exhaustion, empty output, or cancellation without
  an explicit stop parks in a retained state instead of settling
  terminally — sync calls return a resumable error naming the
  `sessionID` and TTL, detached calls record no report and do
  not wake the parent. A follow-up call with that `sessionID`
  claims a fresh generation on the same child session and
  continues from the persisted transcript (no new session row);
  completion settles and reports exactly once as before, and a
  parent-cancel of an already-retained entry is a no-op. A
  30s-cadence sweeper expires retained entries after a 600s
  default TTL (test-overridable) and caps retained entries at 8
  per workspace (oldest first): expiry settles the entry failed,
  delivering the failed report at expiry for detached-origin
  runs (inline-origin runs record nothing). Residuals: retained
  state is in-memory only — a supervisor restart loses retained
  entries (DB transcripts persist, so post-restart resume keeps
  today's settled-resume semantics with no live context), and
  the terminal-immediately taxonomy exclusions stand
  (`content_filter` refusals, explicit stops, and loop-synthesized
  errors such as step-limit exhaustion and hook blocks settle at
  once).
- `POST agent/update` is a no-op in Rust: provider/tool/permission
  resolution happens fresh per run from the synced config snapshot,
  so there is nothing to reload (the route landed with the P4 gate
  fix; unknown workspace 404s, pre-init 500s). Go's `UpdateModels`
  rebuild — including ChatGPT/Grok catalog refetch — has no Rust
  counterpart yet (custom-agent reconcile is instead handled by
  per-dispatch discovery + live refresh — see the #121 bullet
  above).
- `GET agent/default-small-model` is a bounded port (the route
  landed with the P4 gate fix): it returns the
  configured `models.small` when its provider matches the queried
  `provider_id`, else `models.large`. Go instead resolves Catwalk
  catalog defaults and subscription picks, with unknown-provider
  falling back to large (Rust has no catalog snapshot). Deliberate
  divergence; the e2e test encodes it.
- Trust model: the TCP listener is an **unauthenticated control
  plane** — any local process that can reach the TCP port can push
  config (`config/set` can retarget a provider `base_url` and
  credentials resolution), trigger runs, and call the
  `shell-command` endpoint, which — since P3 — executes arbitrary
  bash as the supervisor uid: direct remote code execution if the
  TCP listener is bound, especially on a non-loopback interface.
  The unix socket (owner-only permissions) is the safe default.
  Gate (landed in P5, bearer token added): **non-loopback TCP binds
  are refused at startup** unless `CRUSH_ALLOW_UNAUTHENTICATED_TCP`
  is set to a truthy spelling (`1`, `t`, `T`, `true`, `TRUE`,
  `True`) or a bearer token is configured; loopback TCP and
  unix/abstract sockets always bind. Bearer token
  (`CRUSH_SUPERVISOR_TOKEN`, else `CRUSH_SUPERVISOR_TOKEN_FILE`,
  else `<data-dir>/supervisor-token` when present) is required on
  TCP listeners whenever configured — loopback included; the Go
  client sends it automatically from the same env/file. No
  guardrails for `config/set` exist yet, deliberately deferred.
- Provider-key and refresh-oauth endpoints are implemented in the
  Rust supervisor with Go exclusivity/write-back semantics (both
  scopes land in the single in-memory snapshot; refresh exchange is
  single-flighted in-process per workspace+scope+provider).
  Residuals: cross-process refresh adoption (Go's per-provider
  flock + disk-token adoption) is not ported — Go's lock path
  derives from the global config file, which the supervisor does
  not persist; refresh locks are in-process only.
- Rust config writes are in-memory only: `config/set|remove|model`
  mutate the synced snapshot and are not persisted to a config file.
- Lifecycle timers landed in P5: workspace create/detach grace
  periods and idle self-shutdown are implemented in Rust.
- `crush-supervisor` packaging gate
  **closed pending first-tag verification**: Linux goreleaser builds
  (amd64/arm64) are now single-binary — the release job builds the
  supervisor before goreleaser (amd64 natively, arm64 cross via
  `gcc-aarch64-linux-gnu`), stages the gitignored generated files
  `internal/supervisorbin/crush-supervisor_linux_{amd64,arm64}`, and
  runs goreleaser with `GOFLAGS=-tags=embedsupervisor` scoped to that
  step only, so the Linux binary embeds the supervisor and resolves
  it at spawn as env (`CRUSH_SUPERVISOR_BIN`) → embed (extracted to
  the user cache) → sibling, and a post-goreleaser verification step
  fails the job unless both Linux artifacts report the tag in their
  `go version -m` build settings. Darwin goreleaser builds compile the
  embed stub (`Available()=false`) and keep the sibling-asset path
  unchanged: the release workflow still defines a sibling
  `crush-supervisor` tarball build/upload
  (`scripts/build-supervisor.sh`, `supervisor-assets` job in
  `.github/workflows/release.yml`) for linux/x86_64, linux/aarch64,
  darwin/x86_64 (cross from the arm64 runner), and darwin/aarch64
  (4 legs). Windows has no supervisor asset and the supervisor is
  temporarily disabled there: the crate is unix-only, and Windows
  uses the Go server by design (the `supervisorMode` windows stub);
  other goreleaser targets (386, armv7, BSDs, android, …) are
  omitted until native/cross setup exists. The packaging workflow
  is unexercised until the first `v*.*.*` tag push (darwin cross,
  ubuntu arm runner, `gh release upload`, the arm64 cross-link, and
  GOFLAGS propagation through goreleaser are unverified live).
  Local/default builds (no `embedsupervisor` tag) still install the
  binary manually: the default (unset `CRUSH_SUPERVISOR`, off
  Windows) spawn looks for a `crush-supervisor` sibling next to the
  `crush` executable, or honors `CRUSH_SUPERVISOR_BIN` when set;
  without either it fails fast naming the `CRUSH_SUPERVISOR=go`
  fallback. CI cargo job is live
  (`.github/workflows/supervisor.yml`: `cargo test`, clippy
  `-D warnings`, migration-drift `diff`, release-build smoke,
  windows `embedsupervisor` cross-vet).
Design authority: `docs/design/DESIGN.md` (§5 glossary, §9 index) wins on
UI/phase naming; this plan owns execution-supervisor scope and status only.

## Intent and why

Build a Rust execution supervisor **before** any Rust TUI. The strongest
architectural case is reliability, not rendering: 429/backoff handling,
cancellation, background jobs, and agent (subagent/session) lifecycle are
exactly the paths where a hung process, an uncancellable tool call, or a
botched retry costs the user a session. A Rust TUI would re-skin the
product while leaving those weaknesses in Go.

This is a project, not a small change: new binary, new run loop, tool and
provider ports, parity harness. It is developed as a strangler behind the
existing client/server seam so the Go TUI keeps working throughout.

## Goals

- Rust owns the whole execution path behind the existing proto seam
  (Approach A, chosen over B/C below): LLM streaming + retry, tool/shell
  execution, cancellation tree, subagent/session lifecycle, prompt queues.
- Wire compatibility with today's v1 proto (`internal/proto/`,
  `internal/server/endpoints.go`): HTTP over unix socket (and TCP),
  JSON+SSE, so the Go TUI/client and `crush run` work unchanged.
- Reliability semantics ported faithfully from Go, then hardened:
  exactly-once terminal `RunComplete` per run (proto.go:105), lossy
  events never the only terminal signal (backend/agent.go:82-94).
- Parity proven by tests ported from the Go suites (retry tables,
  background-job lifecycle, cancel races, liteprovider error fixtures),
  plus the build-tag/provider matrix discipline already used in-repo.

## Non-goals / anti-goals

- No Rust TUI in this project. The Go Bubble Tea TUI stays the only UI.
- Config loading (`crushrc`/crush.json, Bash-builtin config format),
  provider OAuth/login flows, and LSP host are
  **not** reimplemented here (MCP host process management landed
  under #115; its HTTP/SSE transports and MCP OAuth flow landed
  under #11 — see the Channels gate below). Rust receives resolved config via the
  wire (`proto.Workspace.Config` + live-sync events below) and owns
  prompts via the existing SSE request/response pairs
  (permission/question/pinentry/sshaskpass). Note: with no Go server
  process remaining (Approach A1, decided below), there is no Go
  callback target — every "callback" is a wire event to the client.
- Anti-goal: a supervisor that is "mostly compatible." Wire drift on
  SSE event shapes, retry events, or RunComplete correlation would
  silently hang `crush run` waiters — treated as failure even if chat works.

## Constraints from the current codebase

- **Seam exists and is proven.** `internal/server` speaks HTTP/1.1 over
  unix socket/named pipe/TCP with SSE (`/v1/workspaces/{id}/events`),
  types in `internal/proto/` (`agent.go`, `requests.go`, `proto.go`),
  dispatch fire-and-forget in `internal/backend/agent.go:47`
  (`dispatchRun`/`runAgent`), coordinator interface in
  `internal/agent/coordinator.go:55`. A Rust daemon can replace the
  server half without touching the TUI client (`internal/client/`).
- **Retry policy is Crush-owned and specific** (`internal/agent/retry.go:41`):
  unlimited attempts by default; `Retry-After`/`retry-after-ms` may only
  *shorten* the wait, hard cap 8s (`retry.go:25`, `config.go:539`);
  exponential 2s doubling; 401/`AuthError` never retried here (auth
  refresh owns it); context-overflow never retried (compaction owns it);
  every wait selects on cancel, and a new prompt cuts the wait short
  (`interruptRetryWait`, retry.go:229). Status surfaces as
  `agent_retry` events (`proto/agent.go:15,51`).
- **Cancellation is racy by nature and already hardened in Go:**
  cancel-before-register must not be lost (`agent.go:791,1569`),
  `activeRequests` per session plus pending-cancel marks
  (`agent.go:252,602,2292`), queued prompts fold on cancel/new prompt,
  accept reservation (`BeginAccepted`) separates accepted vs running.
- **Background shells** (`internal/shell/background.go`): singleton
  manager, foreground-to-background detach per tool call, `KillOwned` by
  owner, running ceiling default 50 (`config.go:589`), finished kept
  250 jobs / 8h retention, capped output buffers with spill files,
  kill bounded by timeout (never waits forever on stubborn descendants).
- **Providers:** `internal/agent/liteprovider/` proves the HTTP+SSE
  provider stack ports cleanly (OpenAI, OpenAI-compat, Anthropic,
  Google, Azure, Vercel) and pins the streaming contract (tool calls
  dispatched only on `FinishReasonToolCalls`; single terminal finish
  part with usage; error parts abort). Bedrock is **not** ported there
  either (SigV4/eventstream); this project inherits that gap, not new debt
  (Rust has since shipped its own Bedrock client — see Status).
- **Tool surface is large:** shell, edit, write, read, grep, glob, search,
  LSP helpers, MCP tools, question/skill (`internal/agent/tools/`).
  Hooks run before permission checks (`hooked_tool.go`); Rust must
  preserve that ordering or call back at exactly that point.
- **Rust toolchain present** (cargo/rustc 1.99.1 on the dev box); no
  Cargo workspace exists yet. CGO stays off for Go; Rust links its own
  stack — combined binary size is a tracked risk (see build-size plan).

## Approaches considered

**A1 — Rust supervisor, full execution reimplementation behind proto
(RECOMMENDED, chosen).** New `crush-supervisor` crate serving the v1
wire API over unix socket; Go client/TUI unchanged; Go server remains
as fallback behind `CRUSH_SUPERVISOR=rust|go` until parity gates pass.
Rust reimplements: run loop, retry, cancellation tree, prompt queue,
subagents, all built-in tools, shell manager, streaming providers
(starting OpenAI-compat + Anthropic, per liteprovider parity fixtures).
Persistence: Rust reads/writes the **same SQLite schema** (rusqlite,
migrations owned by Go `internal/db/migrations/`; Rust must not invent
a parallel schema — settling transcript writes between two processes is
the riskiest seam and is called out for the builder).
Trade-off: largest surface, but the only approach that actually moves
429/cancel/background/lifecycle reliability into Rust.

**A2 — Hybrid callbacks.** Rust owns run loop/retry/cancel/job
supervision but calls back into a Go sidecar for tools and persistence.
Trade-off: faster to first working demo; keeps a Go process on the
critical path for every tool call, reintroduces cross-process blocking
on permission prompts, and leaves the reliability-critical tool/shell
execution in Go — contradicts the stated why. Rejected.

**B — Process babysitter only** (Rust owns shell jobs/subprocesses,
Go keeps LLM loop + retry). Smallest step, but leaves provider
streaming/429 handling — the weakest path — in Go. Rejected by the
priority decision that prompted this design.

**C — Full backend replacement** (Rust takes sessions, persistence,
config, OAuth, LSP/MCP host). Cleanest end state; drags in deferred
work and maximizes blast radius before reliability wins land. Rejected
for this project; may become a follow-on once A1 parity holds.

## Design (A1, strangler phases)

Rust supervisor is a single async binary (tokio) structured to mirror
the Go seams it replaces, so parity tests port 1:1:

1. **Wire/server crate.** HTTP/1.1 over unix socket (+TCP parity),
   routing equivalent to `endpoints.go`, JSON types mirroring
   `internal/proto/` (generated or hand-ported with golden JSON tests),
   SSE event stream with per-client session scoping and backpressure
   (drop-to-close-to-reconnect contract, endpoints.go:156-173).
2. **Run supervisor.** Per-workspace/per-session task tree with
   structured cancellation (`CancellationToken` hierarchy:
   workspace > session > run > step > tool call > shell job), porting
   pending-cancel-before-register, accepted-run reservation, prompt
   queue folding, and busy/queued probes. Exactly one terminal
   `RunComplete{run_id,session_id,error,cancelled}` per top-level run,
   published must-deliver even when the run fails before starting.
3. **Retry engine.** Direct port of `retryPolicy`/`retryModel`
   semantics: header parse (ms, seconds, HTTP-date; invalid ignored),
   shorten-only cap at `retry_max_delay` (default 8s), exponential
   fallback, retryable classification + text/JSON heuristics,
   overflow/auth exclusions, cancel-and-new-prompt interruptible waits,
   `agent_retry` status events. Streaming and generate share one loop.
4. **Providers.** HTTP+SSE clients ported from `liteprovider`
   contracts, starting with OpenAI-compatible and Anthropic (error-body
   fixtures for 400/401/429/500 incl. non-JSON bodies); Google/Azure/
   Vercel/OpenRouter follow; Bedrock deferred explicitly (since shipped
   — see Status). Auth-refresh
   (401) stays a Go/config concern surfaced via callbacks in v1 —
   provider calls never retry 401 locally.
5. **Tools + shell supervisor.** Port `internal/agent/tools/`
   semantics tool-by-tool (shell first — it carries backgrounding),
   hooks-before-permissions ordering preserved via callback into the
   existing hook/permission path, and the `BackgroundShellManager`
   contract: detach, owner-scoped kill, ceilings, retention, capped
   buffers + spill-to-file, bounded kills, output tail/seq polling.
6. **Subagents/lifecycle.** Detached/subagent dispatch with labels,
   background-after threshold mirroring the shell tool, settle-on-read
   for orphaned tool calls, shutdown draining (no new runs accepted
   once closing; in-flight runs cancelled in tree order).

Callbacks to Go (v1 only): resolved config snapshot, permission/
question/pinentry/sshaskpass prompts, OAuth refresh, LSP/MCP host
surfaces, hook execution. Each callback is a named proto extension or
existing SSE request/response pair — no ad-hoc RPC.

## Phasing and parity gates

Each phase lands behind `CRUSH_SUPERVISOR=rust` with the Go server as
fallback; a phase is done only when its ported Go tests pass against
the Rust binary through the real wire:

- **P0 Skeleton:** health/version, workspace CRUD, SSE connect,
  session CRUD over the shared SQLite schema (read path first).
- **P1 Supervisor core:** dispatch/cancel/queue/RunComplete contract
  with a stub provider; port `backend/agent*_test.go`,
  `agent_cancel_test.go` scenarios.
- **P2 Retry + providers:** retry tables (`retry_test.go`), header
  fixtures, liteprovider error fixtures per protocol.
- **P3 Shell + background jobs:** `background_test.go` lifecycle,
  detach, KillOwned, ceilings/retention.
- **P4 Tools:** remaining built-ins one by one vs Go test expectations.
- **P5 Subagents + lifecycle:** dispatch/settle/shutdown landed;
  default flipped to Rust, Go server kept one release as fallback.

Race-equivalent validation is mandatory (mirrors `task test:race`
policy): cancel storms, concurrent queue/cancel, kill-during-output.

## Cards left to the builder

- Workspace layout (`crates/` split vs single crate) and async runtime
  choices beyond tokio; HTTP/SSE crate choice (axum vs hand-rolled over
  unix socket — axum's unix support must be verified, not assumed).
- SQLite strategy detail: rusqlite + bundled libsqlite3 vs calling the
  Go-owned migrations; write-concurrency when Go fallback still runs.
- Proto type generation (codegen from Go structs vs hand-mirrored
  serde types + golden tests).
- Binary packaging: separate `crush-supervisor` binary spawned/
  discovered by the Go launcher vs embedded; size budget vs
  `docs/plans/build-size-and-time.md` constraints.
- LLM provider crate choices (reqwest vs lighter HTTP stack) given the
  liteprovider precedent of minimizing generated SDKs.

## Decisions (approver, 2026-12-10)

1. **Process topology: Rust replaces the Go server.** One Rust process
   binds the socket, owns the workspace registry (client holds, idle
   shutdown, first-wins join semantics, teardown/`KillOwned` ordering —
   today `internal/backend/backend.go`, ~1550 lines), and serves the
   wire. No Go sidecar. Every prompt surface (permission, question,
   pinentry, sshaskpass) is a wire event to the client, as today —
   pinentry/sshaskpass dialogs stay client-rendered. LSP and MCP host
   process management move to Rust or are deferred per tool matrix;
   there is no Go to call back to.
2. **Persistence: Rust sole writer while serving.** Rust opens the same
   SQLite DB (`internal/db/connect.go`: WAL, `busy_timeout=30000`),
   takes the same `{dataDir}/crush.lock` flock
   (`internal/db/datadirlock.go:23`), and runs Go-owned migrations
   (embedded copies; schema version must stay reopenable by the Go
   fallback). Config arrives as the `proto.Workspace.Config` snapshot
   at creation **plus** live-sync: existing `/config/set|remove|model|
   provider-key|refresh-oauth` endpoints applied by Rust itself, and
   `ConfigChanged` events for other clients. Secret resolution (env
   templates, API keys, OAuth tokens) happens in Rust from the synced
   config; tokens never transit the wire beyond what Go sends today.
   `Config.Agents` (`json:"-"`, config.go:1016) is sent explicitly in
   the workspace-creation payload as a new proto field; prompt
   templates ship with the Rust binary (porter of `internal/agent/
   templates/`) with per-workspace overrides via `proto.Workspace.
   Prompts`. Model catalog: Catwalk snapshot at creation + refresh
   events; per-provider discovery probing is deferred (catalog-only v1).
3. **Endpoint/version scope: execution subset + handshake fix.**
   Rust implements the execution subset: health, version, control
   (`shutdown`/`shutdown_if_idle`), clients retire, workspaces CRUD +
   current-session + host-context, config read + set/remove/model,
   events SSE, sessions CRUD + messages/history, agent init/set-main/
   run/cancel/background-shell/queues/notes, shell-command, permissions
   & questions & pinentry & ssh SSE pairs, summaries. Everything else
   (themes, worktrees, git, filetracker, projects, skills/MCP mgmt,
   providers list mutations) returns **501** in Rust mode until a later
   phase; the TUI must degrade visibly, not silently. Client handshake
   fix (in scope, P0): `/v1/version` reports supervisor identity
   (name/version/build); `internal/cmd/root.go:1172` learns to accept a
   compatible Rust supervisor instead of treating Version+BuildID
   mismatch as stale-and-kill. Go server remains env-selected fallback
   (`CRUSH_SUPERVISOR=go`) for one release after default flip.

## Builder-check residues settled as calls

- **Tool matrix (v1):** native in Rust — shell, read, write, edit,
  grep, glob, question, skill (reads discovery snapshot from sync).
  `execute` landed after this matrix was drawn (JS sandbox on
  rquickjs with gated catalog calls and decision-B uncatchable
  stops; turtle/jq not ported — real OS shell via the shell tool
  covers that need). `search` landed after this matrix was drawn
  (first-party DuckDuckGo Lite tool; provider-defined `web_search`
  forwarding landed for Responses + Anthropic, unregistered in
  production as in Go). Deferred with a clear tool
  error (never silent stub): LSP helpers (need live LSP
  manager). MCP tools/resources/prompts landed with #115. Hooks run
  in Rust before permission checks using synced hook config; hook
  *execution* is local (shell commands), no cross-process blocking.
- **Platforms:** Unix-first (filesystem socket, abstract socket,
  process-group kills). Windows named pipes + Job-Object kills are a
  later phase; `CRUSH_SUPERVISOR=rust` on Windows falls back to Go
  with a logged warning. TCP mode keeps cross-origin/DNS-rebinding
  rejection semantics ported from `internal/server/cross_origin.go`.
- **401/auth:** retry never retries 401 (unchanged). On an
  auth-classified error the run fails with the existing
  `provider_id` agent-error event; token refresh is user-triggered
  via the synced config endpoints. Subscription/OAuth providers
  (ChatGPT, Grok, Copilot catalogs) are in v1 only where their wire
  protocol is OpenAI/Anthropic-compatible HTTP+SSE; their interactive
  OAuth flows stay Go-client-side.
- **Compaction/summarization/titling:** in Rust v1 — the run loop
  owns summarize (manual via endpoint; auto budget-triggered at
  step boundaries (#117) and as a context-overflow backstop). The
  budget trigger's predicate is Go's `StopWhen` verbatim: fires when
  `cw - (prompt + completion) <= threshold`, the threshold being a
  20_000-token buffer for `cw > 200_000` and `int64(cw * 0.2)`
  otherwise; `cw` is the RUN model's `context_window` from
  the snapshot provider catalogs (`models`, then
  `chatgpt_models`, then `grok_models`) — the workspace selected
  model's, or a subagent override model's own catalog window
  threaded through its run options (`Some(0)` for an unknown
  override window never triggers and does not fall back to the
  workspace window) — and `cw = 0` (unknown/absent) never
  triggers; `disable_auto_summarize` blocks it. The predicate's
  inputs are last-step assigned counters (Go
  `updateSessionTokenCounters` parity: prompt =
  input+cache_read+cache_creation, nonzero-only assignment per
  finished step, reset from the summary rollup after compaction;
  DB totals stay cumulative for display/cost). Each trigger is
  bounded once per turn (the
  overflow backstop still fires once after a budget compaction in
  the same turn, and a budget compaction may likewise still fire
  after an overflow compaction — the once-flags are independent);
  a `PreCompact` denial errors the run (`compaction blocked
  by hook[: reason]`, no summary row) rather than ending it
  quietly. Continuations at step>=2 after a mid-turn
  compaction carry the Go rewritten initial-request message
  (#122, both the budget-triggered rebuild and the overflow
  backstop rebuild): the raw initial user prompt embedded
  exactly as "The previous session was interrupted because it
  got too long, the initial user request was: `<prompt>`".
  Step-1 continuations are unchanged: no synthetic turn is
  created and the request rides `effective_prompt`, so the
  prompt is never duplicated. Small-model titling uses synced
  config. Retry's overflow exclusion depends on this existing.
- **Unsupported providers/transports:** per-workspace routing, not
  per-run. A workspace whose selected provider has no Rust client
  fails runs fast with a not-configured error (naming the provider
  when a provider id is known); no silent routing to Go (no Go
  process exists). Supervisor selection is per-process
  (`CRUSH_SUPERVISOR`), never mid-flight per run.
- **Default-flip gate:** wire-level parity via ported
  `internal/server/e2e_agent_test.go` + `e2e_test.go` scenarios
  against the Rust binary, ported retry/background/cancel unit
  suites, and the `liteprovider` fixture matrix. In-process Go fake
  tests stay Go-only (they test Go interfaces Rust doesn't have).
- **Channels:** landed with the MCP host (#115). A server opted
  in via `channel_enabled` that declares the `claude/channel`
  capability may push `notifications/claude/channel`; the
  supervisor intercepts pushes at the transport, buffers them
  behind a negotiation gate (fail closed), validates/renders
  them fail-closed (size caps, meta sanitization, XML escaping
  with the trusted server name as `source`), and injects them
  into the bound session (viewed session, else most-recent
  channel-bound/top-level session, creating one if none) with
  the binding attached server-side only — never a client-writable
  wire field (`proto.AgentMessage` has no channel field; a
  rendered-element prompt forge is covered by test). Channel
  turns see only the origin server's MCP tools plus native
  tools — in the advertised defs and in the codemode catalog
  alike — and the execution layer refuses cross-channel MCP
  calls outright (Go `mcp-tools.go` parity), even when the
  permission gate auto-grants; they sync the session's
  persisted channel, and route their
  reply back through the server's messaging tool (`channel_reply`
  config, or auto-discovered tools in yolo/sysadmin mode only;
  a fixed notice on failure, cut-off notes on truncated turns).
  The OAuth flow has landed (#11, on the streamable HTTP and
  legacy SSE transports): OAuth servers without a usable token
  park in `needs auth` and surface via `pending-auth`; the auth
  endpoint runs the discovery/DCR/PKCE flight (browser suppressed
  server-side, URL via `auth-url`), persists the token to the
  snapshot `mcp.<name>.oauth_token`, refreshes silently on expiry,
  and parks `needs auth` again on a revoked refresh instead of
  storming. Residuals: in-process refresh coordination only (no
  cross-process flock or disk token adoption), and SSE 401
  handling follows Go's round-tripper shape (authorize/refresh
  once, then the plain transport error).

## Open questions for the approver

- (Resolved above: topology, persistence, endpoint/version scope.)
- Provider order and platform deferrals are recorded as calls, not
  questions — correct them here if any should change before planning.

## Final integration slice (2027-01-01): skills, worktrees, filetracker, project init

This slice closes the last execution-critical endpoint gaps. Every route the
Go supervisor served for the TUI workflow now answers from Rust; the four
remaining 501s are host-facing surface unused by the TUI (see the parity
table below).

### Implemented in this slice

- **`supervisor/src/skills.rs`** — full port of `internal/skills`:
  discovery from `options.skills_paths` (with `~` expansion) and built-ins,
  `SKILL.md` frontmatter parsing/validation (name regex, ≤64 chars, must
  match the directory, description ≤1024, compatibility ≤500), dedup with
  last-wins, state reporting (`normal`/`error`), catalog labelling
  (`<source>:<dirname>`), and content reading. Wire types live in
  `proto.rs` (`SkillInfo`, `SkillState`, `ReadSkillRequest/Response`).
  Discovery runs *in the supervisor* — the client sends no skill snapshot in
  file-config mode, so a wire-only implementation was impossible.
  Frontmatter is parsed with a deliberately small YAML subset (mappings,
  sequences, quoted/plain scalars); anchors, aliases, flow mappings and
  multi-line plain scalars are reported as skill errors rather than pulling
  in a YAML crate.
- **`supervisor/src/git.rs`** — port of `internal/gitutil`: `current_branch`
  read from `.git/HEAD` (no process spawn, exactly like Go, empty on
  detached/non-repo), `repo_root`, `list_worktrees`
  (`git worktree list --porcelain`), `add_worktree`/`remove_worktree`,
  `branch_exists` (exit status as data), `valid_branch_name`, and
  `default_worktree_dir`.
- **Worktree inventory** — `Registry` + `db.rs` helpers mirror
  `internal/worktree`: `GET .../worktrees` reconciles the persisted rows
  with Git and falls back to the stored inventory when Git is unavailable,
  `POST` creates (rejecting a branch that already has a worktree, checking
  out an existing branch as-is) and records the row, `DELETE` removes from
  Git and then from the inventory. Failure status codes match Go's
  `handleError` (500 for Git/validation errors, 400 for a missing path).
- **Skills routes** — `GET .../skills`, `POST .../skills/read` (Go's
  `[]byte` content marshals as base64), `GET|POST .../skills/disabled`,
  `GET .../skills/enabled`, `POST .../skills/config-disabled`. The
  repository-scoped overrides are frontend toggle state exactly as in Go;
  only `options.disabled_skills` filters discovery. Config toggles publish
  `config_changed` followed by `skills_event`, and every config reload
  re-discovers and republishes both.
- **File tracker** — `POST .../filetracker/read`,
  `GET .../filetracker/lastread`, `GET .../sessions/{sid}/filetracker/files`.
  Reads are recorded by the tool dispatcher (relative to the session
  directory, as Go's filetracker does) in addition to the in-memory
  freshness map, so the endpoints work across restarts. Timestamps are
  RFC3339 in UTC; Go emits its local zone, so a non-UTC server timezone is
  the one visible difference (the TUI only compares instants).
- **Session directory** — `POST .../sessions/{sid}/directory` persists the
  move (empty directory returns to the workspace base) and appends Go's
  hidden `<system_reminder>` user message so the model learns about it. A
  move to the directory the session already runs in is a no-op, and a move
  requested while the session is busy is queued (newest wins) and applied
  when the turn's `run_complete` is published — Go's `pendingMoves` /
  `applyPendingMove` behavior, including leaving the move queued when a
  follow-up prompt already started another turn.
- **User messages** — `GET .../messages/user` (top-level sessions only,
  newest first, 200 cap) and `GET .../sessions/{sid}/messages/user`.
- **Project lifecycle** — `GET .../project/needs-init` (init flag absent +
  no context file + visible entries), `POST .../project/init` (writes
  `<dataDir>/init`, publishes `config_changed`), `GET
  .../project/init-prompt` (the embedded
  `internal/agent/templates/initialize.md.tpl`, with `options.initialize_as`
  substituted — `include_str!` keeps the Go template the single source).
  Residual: the needs-init probe skips `fsext`'s gitignore matching and
  therefore only applies the default ignore-dir set, and a custom prompt
  override that uses Go template actions other than
  `{{.Config.Options.InitializeAs}}` is emitted verbatim.
- **Compact mode** — `POST .../config/compact` writes
  `options.tui.compact_mode` and publishes `config_changed`.

### Route parity after this slice

Mechanical diff of `internal/server/endpoints.go` (`apigen.*` entries, 91)
against the Rust router (92 route registrations):

- **Go-only (4, all 501 in Rust):** `GET /v1/config`, `GET
  .../providers`, `GET|POST .../theme`. None has a caller in the Go client
  or TUI (`GetGlobalConfig`, `GetProviders`, theme helpers are unused by
  `internal/ui`/`internal/app`); they are host/integration surface. Theme
  additionally requires the host-theme replay path that only a native host
  exercises.
- **Rust-only (5, keep):** the per-provider `login/*` trio (Go exposes a
  single generic login handler) and `POST .../sessions/{sid}/messages`.

Because those four routes still exist in Go, the Go supervisor stays
buildable and reachable via `CRUSH_SUPERVISOR=go`; that is the documented
justification for not deleting `internal/server` yet.

### Verification status

The authoring environment had no `cargo`, `rustc` or crates.io access, so
all compilation and test evidence comes from
`.github/workflows/supervisor.yml`, which is now green for this branch:

| Step | Result |
| --- | --- |
| `cargo test --locked` | 965 lib tests + 16 integration tests (`e2e_wire`, `ssh_askpass_dispatch`) + 1 dispatch test, 0 failures |
| `cargo clippy --all-targets -- -D warnings` | clean |
| migration drift check | clean |
| release build smoke | clean |
| Go `embedsupervisor` vet (Windows target) | clean |

Unit-test coverage added by this slice: `skills.rs` 12 (frontmatter subset,
discovery merge/dedup/disable, catalog labels and sources, virtual builtin
reads, path helpers), `git.rs` 6 (list/add/remove worktrees, branch and name
validation, skipping when no `git` binary), `workspace.rs` 5 (RFC3339
rendering, filetracker path mapping, project-init probe, initialize-prompt
rendering, skill discovery honouring paths and the disabled list), plus the
pre-existing suite for every other module touched here.

Getting to green required fixing four real defects that only executing the
tests revealed: `Skill::validate` compared the wrong path component (every
discovered skill failed validation, so catalogs were empty), the create path
overwrote request-supplied skill states with discovery, the worktree fixture
lacked the commit `git worktree add -b` needs, and two unit-test fixtures
described behaviour the port does not have (a skill written outside its
configured path; a workspace that is expected to have no builtins). Behavior
parity is still source-review based for the differential cases: no Go-vs-Rust
side-by-side run was performed, and the Go test suite was not executed here.

### Parity evidence (post-merge verification)

The section above records the state at merge. This one records what has
since been *executed*, following #133. Every claim below is classified:

| Status | Meaning |
| --- | --- |
| Differentially verified | Both implementations executed over the same fixture and their output compared |
| Rust tested | Rust tests pass; no equivalent Go execution |
| Source-reviewed | Equivalence inferred by reading both implementations |
| Known divergence | A documented difference, intentional or unresolved |
| Untested | No sufficient evidence |

**Environment.** The authoring sandbox has no `go`, `cargo` or `rustc`, and
only `github.com` / npm / PyPI are reachable, so `proxy.golang.org`,
`static.rust-lang.org` and `crates.io` are not: no toolchain can be
installed there. All execution evidence below comes from GitHub Actions on
this branch, which is the only compile/test oracle available. Nothing in
this section was inferred from a passing local run, because none happened.

Commands (workflow `.github/workflows/supervisor.yml`, job `supervisor`,
plus `build.yml`'s `go test -race -failfast ./...`):

```
cargo test --locked --manifest-path supervisor/Cargo.toml
cargo clippy --locked --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings
go test ./internal/skills/... ./internal/worktree/...
go test ./internal/proto/... ./internal/filetracker/... ./internal/gitutil/...
```

Results on this branch (runs `53162165650` `supervisor` and `53162165667`
`build`, every check green on all three platforms; `991103a` is the last
commit touching code — the commits after it are documentation only): 965 lib tests and 337 integration tests across eleven
binaries (`e2e_wire` 123, `provider_http` 106, `mcp_mock` 75,
`golden_proto` 17, `db_lock` 7, `sse_inprocess` 4, `parity_skills` 1,
`parity_git` 1, `pinentry_shell` 1, `pinentry_dispatch` 1,
`ssh_askpass_dispatch` 1), no failures; clippy clean with `-D warnings`; migration drift clean; release
build clean; and in step 10 of the *same job*, `ok
github.com/charmbracelet/crush/internal/skills` and `ok
.../internal/gitutil`, which is where the two Go parity tests run. That
ordering matters: the differential claim rests on Go and Rust having been
executed against the same golden file in one workflow run, not on one side
having been re-derived from the other.

**Differential fixtures.** Two behaviors are now *executed on both sides*
rather than reviewed:

- `internal/skills/parity_golden_test.go` computes a canonical description
  of discovery (`DiscoverFromConfig` + `Catalog`) over
  `supervisor/tests/fixtures/parity/skills` — builtin skills, a project
  skill colliding with a builtin name, a nested skill, a
  frontmatter/directory mismatch, a file with no frontmatter, a disabled
  entry — and asserts it equals
  `supervisor/tests/fixtures/parity/skills_catalog.golden.json`.
  `supervisor/tests/parity_skills.rs` asserts the Rust port produces the
  same value from the same tree. Both tests always run (no `-update` gate,
  no skip), so the golden cannot drift from Go without failing Go, and Rust
  cannot drift from it without failing Rust. Both sides have been run.
  The golden itself was generated by a separate transcription of the Go
  pipeline (not by the Rust port), so it cannot beg the question: Go
  agreeing with it and Rust agreeing with it are two independent
  confirmations of a third artifact.
- `internal/gitutil/parity_golden_test.go` +
  `supervisor/tests/parity_git.rs` do the same for `ValidBranchName`
  (the gate in front of `git worktree add -b`) over a 27-name table
  covering every rejection rule, and for `DefaultWorktreeDir`.

Only the checkout path is normalized (to `<root>`). Ordering, dedup,
labels, sources, state codes and error text compare verbatim.

Both fixtures are also host-portable, which took two fixes worth recording
because they were the difference between a fixture that proves something
and one that only proved it on Linux:

- **Separators.** `DefaultWorktreeDir` renders with the host separator, so
  the golden — generated on Linux, and compared against by a Rust test that
  also runs on Linux — was pinning `filepath.Join`'s separator rather than
  the rule. Both sides now render with `filepath.ToSlash` /
  `MAIN_SEPARATOR` before comparing. On Unix this is a no-op and every byte
  is still compared.
- **State ordering.** Discovery orders states by the lowercased *raw*
  path, and builtins (`crush://…`) interleave with discovered skills
  (`<absolute path>`) according to the first character of the root: `/`
  sorts before `c`, a drive letter sorts after. The golden had therefore
  encoded a POSIX-specific permutation of a platform-independent rule.
  The arrays are now emitted sorted by normalized path, and the rule is
  asserted directly by a `states_sorted_ascending` flag computed from the
  raw paths. The flag is the real assertion — it fails if either side
  stops ordering by lowercased path — and it is what the array order used
  to check only by accident of host.

Non-Linux CI is **not** a gate for this work: Windows support stays
deferred by the standing decision, and macOS is not part of the target
matrix either. The portability fixes above are recorded because a fixture
that only holds on one platform is a fixture with an unstated assumption,
not because a Windows result gates the branch. `supervisor.yml` itself
runs on `ubuntu-latest` only, which is where every Rust result in this
document comes from.

The `build` job order changed at the same time: `go test -race -failfast
./...` moved ahead of the informational build benchmark, because that
benchmark step (`continue-on-error`, explicitly non-gating) was cancelled
by the runner on three consecutive runs and, being upstream, took the test
step with it. A step nobody gates on must not decide whether the suite
runs.

### Differential execution over HTTP (PR #134)

The standing caveat in this document — *the Go column of every wire
assertion is source-reviewed, not executed* — is closed. Both servers are
now started by the same harness and sent the same requests, and what comes
back is compared.

`supervisor/tests/parity_http.rs` (test targets `parity_http`) launches
`crush server --host tcp://… --data-dir …` twice from **one command line**,
varying only the production switch `CRUSH_SUPERVISOR=go|rust`; in `rust`
mode the launcher execs `CARGO_BIN_EXE_crush-supervisor`, so the process
under test is the one a user runs, reached the way a user reaches it. The
Go executable comes from `CRUSH_SUPERVISOR_GO_BIN`; `CRUSH_DIFF_REQUIRE=1`
makes a missing binary a failure instead of a skip.

Both runs use the **same absolute fixture path**, sequentially, wiping the
tree in between — workspace data directories, session directories and
worktree paths are derived from that path, so they are compared rather
than masked. Both load the same provider fixture from `CRUSH_GLOBAL_CONFIG`
(one custom provider plus the model selection pointing at it), so the
config payloads are identical input rather than two catalogs.

Commands (workflow `.github/workflows/supervisor.yml`, job `supervisor`,
steps 12 and 13):

```
go build -trimpath -o "$RUNNER_TEMP/crush-reference" .
CRUSH_SUPERVISOR_GO_BIN=$RUNNER_TEMP/crush-reference CRUSH_DIFF_REQUIRE=1 \
  cargo test --locked --manifest-path supervisor/Cargo.toml \
    --test parity_http -- --nocapture --test-threads=1
```

**What is compared.** Method, target, request body, status, content type,
behaviorally significant response headers, the body structurally (missing
vs `null` vs `""` vs `[]` vs `{}`), and the state later requests observe in
the same script. Four tests: `differential_http_parity` (63 exchanges
across the migrated surface), `differential_http_auth_parity` (4 exchanges
with a TCP token), `differential_graceful_shutdown` (idle shutdown status
and exit) and `differential_startup_refusal` (an invalid `--host` must end
the process).

**Coverage** (each path exercised on both servers, 63 exchanges):
`/v1/health`, `/v1/version`, an unrouted path, a known path with a wrong
method, `/v1/control` (unknown command), `/v1/workspaces` (list empty,
create, create with a wrong-shaped body, list, delete without a client,
delete, get after delete), `GET`/unknown/bad-UUID workspace, sessions
(create, list, get, update, unknown, history, messages, user messages),
skills (`/skills`, `read` builtin/unknown/traversal, `disabled`, `enabled`,
`config-disabled` and the listing after disabling), git (`/git/branch` for
the repo, a `?dir=` subdirectory and a non-repo), worktrees (list, create,
duplicate create, invalid name, delete with `force`), project
(`needs-init`, `init-prompt`, `init`, `needs-init` again), filetracker
(`read`, `read` with an empty path, `lastread`, `sessions/{sid}/filetracker/files`),
config (`get`, `set`, `get`, `remove`, `compact`, `set` with an out-of-range
scope), host context (get, set, get), current session (with and without
`client_id`), permissions mode, and the `client_id` rejection paths.

**Normalization rules** — each one names what it rewrites and why it
cannot hide a defect:

| Rule | Rewrites | Why it is safe |
| --- | --- | --- |
| Resource ids | generated UUIDs → `<ws1>`, `<session1>`, … | Bound by *correspondence*: the token is attached when the script reads the id out of the create response, so the same resource is the same token on both sides. A wrong id still fails the comparison; ids are never removed. |
| Timestamps | values of `created_at`, `updated_at`, `expires_at`, `accessed_at`, `time`, `timestamp` | Wall-clock values from two runs minutes apart cannot agree. Presence and type are still compared; nothing else about the field is masked. |
| Build identity | values of `version`, `commit`, `build_id`, `go_version` | These name the binary, and the two binaries are supposed to differ. `/v1/version` is still compared for its key set, `platform`, and its documented divergence. |
| Numbers | compared by numeric value, not by spelling | Go's encoder writes `float64(0)` as `0` and Rust's as `0.0`. Requiring textual identity would demand Rust reproduce Go's float formatting rather than its numbers; field types stay pinned by the shared proto tests. |

Nothing else is normalized: counts, ordering, empty vs absent, error text,
nulls, booleans and configuration values are compared verbatim, and a mask
whose divergence stops diverging fails the suite.

**Documented divergences pinned by the suite** (each re-asserted, so none
can rot into a silent exclusion):

1. `/v1/version` carries an additive `supervisor` object in Rust that Go
   omits (recorded since #132).
2. The bearer token is a supervisor feature with no Go counterpart: with
   `CRUSH_SUPERVISOR_TOKEN` set, Go serves unauthenticated where the
   supervisor answers 401 (three cases).
3. Empty filetracker path: Go records it and answers 200, the supervisor
   rejects it with 400 (divergence 1 below).
4. Unknown session: Go answers **500** with the raw `sql: no rows in
   result set`; the supervisor answers 404. The Go behaviour is a defect —
   a leaked internal error and the wrong status — and is recorded, not
   reproduced. **Approval for this divergence is requested.**
5. Out-of-range config scope (`scope: 9`): Go accepts it with 200, the
   supervisor rejects it with 400 `invalid scope`. Recorded, not
   reproduced. **Approval requested.**
6. `GET …/skills` immediately after `POST …/skills/config-disabled`: Go
   still lists the disabled skill (3 entries) where the supervisor already
   omits it (2). The two writings happen on different clocks — Go persists
   the toggle and schedules its config reload, the supervisor derives the
   listing per request — and the listing that carries the toggle itself,
   `/skills/disabled`, agrees on both sides in the same run. The length
   mismatch is forgiven; the entries the two sides share are still
   compared.
7. `GET …/config` after `POST …/config/set`: Go reports the project skill
   and custom-agent paths **twice** (12 skills paths where 8 are distinct,
   3 agent paths where 2 are), the supervisor once. Go's write re-runs
   `Load`, and `Load` appends `ProjectSkillsDir`/`ProjectAgentsDirs`
   without checking whether they are already there, so every write adds
   another copy. Recorded, not reproduced: the paths are compared after
   collapsing repeats, so a missing, extra or reordered entry still fails,
   and this entry fails the run if Go ever stops repeating them.
   **Approval for this divergence is requested.**

**Results.** First full run on this branch
(`53173505374`, head `7c4f973`): `differential_graceful_shutdown` and
`differential_startup_refusal` passed; the comparison reported 19 of 62
exchanges differing, clustering into three Rust defects (all fixed in
`49a0529`, the run after) and the two Go-side divergences above.
`differential_http_auth_parity` reported exactly the three pinned
token divergences.

Second full run (`53178034589`, head `811616b`): every step up to the
suite is green — `Cargo test`, `Cargo clippy`, the migration drift check,
the release smoke, the Go reference tests and the Windows vet — and
`differential_graceful_shutdown`, `differential_startup_refusal` and
`differential_http_auth_parity` all pass. The comparison is down to **12
of 63** exchanges, and every one of them is a Rust defect with a named
cause rather than an unexplained diff. This round fixes four of them and
normalizes a fifth (see the table).

Third full run (`53189504529`, head `39daaab`): **1 of 63** exchanges
differs, and it is the last one — `POST …/config/set`, where the report's
now-complete listing showed Go repeating its own project paths rather than
the supervisor dropping them, i.e. a Go-side non-idempotent load. With it
recorded, every exchange either matches or is a documented divergence.

Fourth full run (`53191305062`, head `29cf6eb`): **green**. Every step of
the job passes — `Cargo test`, `Cargo clippy`, the migration drift check,
the release smoke, the Go reference tests, the Windows vet — and
`differential_http_parity` compares all 63 exchanges with no unexplained
difference, beside `differential_http_auth_parity`,
`differential_graceful_shutdown` and `differential_startup_refusal`. That
is the state this branch hands off: the Go column of the migration is
executed, not reviewed, on every run.

The report names the tail of an array it did not find on the other side
(`/options/skills_paths/8: only go has …`) and prints both lists in full
on a length mismatch, because a bare length says nothing about *which*
entries differ — that is what turned the last remaining diff from an
unexplained one into divergence 7.

| Finding from the differential | Class | Status |
| --- | --- | --- |
| Unrouted path answered `501` instead of Go's `404 page not found` | Rust defect | Fixed; `unknown_route_answers_404_text`. The four Go-only routes (`/v1/config`, the two `/theme` methods, `/providers`) now carry explicit 501 stubs — `unmigrated_routes_stay_501_while_unknown_paths_404` — so "not ported" stays distinguishable from "does not exist". |
| Known path, wrong method answered `501` instead of Go's `405 Method Not Allowed` | Rust defect | Fixed; `wrong_method_answers_405_text` |
| `GET workspace` echoed `client_id` and `agents`, omitted `permission_mode` | Rust defect | Fixed; responses use `to_wire` (no agent snapshot) and `to_proto` reports the enforced mode, mirroring Go's `workspaceToProto`. `workspace_create_get_and_first_wins_duplicate` and the two `subagent` tests are updated with it: the first was asserting the echoed snapshot, the others need the internal one. |
| Missing `client_id` answered "invalid client_id" instead of "client_id is required" | Rust defect | Fixed; `require_client_id` mirrors Go's `requireClientID` |
| `config.mcp`, `config.recent_models` serialized as `{}` where Go omits them | Rust defect | Fixed; `workspace::wire_config` applies Go's `omitempty` at the response boundary — the internal snapshot keeps the keys because the loader writes them back |
| Model defaults (`capabilities`, `reasoning`) filled by Go's enrichment, absent in Rust | Rust defect | Fixed; same function — Go's provider models are typed catwalk structs, so both sub-objects always serialize |
| `Allow` header spelled `GET,HEAD,POST` in Rust vs `GET, HEAD,POST` in Go | Spelling | Normalized: the comma-OWS is optional in RFC 9110 and neither parser can see it. Set and order are still compared |
| Session payload omits `directory` in Rust | Rust defect | Fixed; `POST …/sessions` stores the workspace's base working directory when the request gives none, as `App.CreateSession` does |
| `project/needs-init` true in Go, false in Rust | Rust defect | Fixed — the emptiness test was inverted: Go asks for onboarding when there *is* something to document. `read_project_lifecycle_needs_init_mark_and_prompt` now pins both arms |
| `GET /skills` after disabling a skill lists 3 in Go, 2 in Rust | Clock, not behaviour | Recorded as divergence 6: Go's listing refreshes with its config reload, Rust derives it per request. `/skills/disabled` — the view that carries the toggle — agrees on both sides |
| `options.skills_paths` 12 entries in Go vs 8 in Rust; `options.agents_paths` 3 vs 2, both only in the *second* `GET` (after `POST …/config/set`) | Go defect (non-idempotent load) | Recorded as divergence 7. The report printed both lists: Go's are the supervisor's lists **with the project block repeated** — Go's write re-runs `Load`, where `Options.SkillsPaths = append(…, ProjectSkillsDir(workingDir)…)` appends unconditionally, so each write adds another copy. Rust mutates the snapshot without re-deriving. Compared after collapsing repeats, so a missing, extra or reordered entry still fails |
| `config/remove` of `options.debug` reportedly sticks in Rust | Unproven | Not exercised: no config read follows `POST …/config/remove`, so the suite cannot see whether the removal took. Listed here rather than claimed, and the script keeps the write/remove pair so a later read can pin it |

Every finding is now either fixed in Rust or recorded with a Go-side
justification, and the suite is the check that keeps it that way: a
recorded divergence that stops diverging fails the run.

**Limitations.** Requests are one-shot (`Connection: close`); the SSE
stream, run/turn endpoints and the 501 stubs for unmigrated routes are not
compared. Only Linux runs the suite. Goldens remain an extra baseline and
are not regenerated by this test.

**Behavior ledger.**

| Behavior | Evidence | Where |
| --- | --- | --- |
| Skill directory-name validation (`Base(Path)` vs name, case-insensitive) | Differentially verified | parity fixtures (`user/mismatch`, `Mixed` case via `project/skills/jq`) |
| Builtin discovery, ids, labels, descriptions | Differentially verified | `skills_catalog.golden.json` `all`/`catalog` |
| Project vs user labels and sources | Differentially verified | same golden, `label`/`source` columns |
| Nested/recursive discovery | Differentially verified | `project/skills/deep/delta` |
| Dedup last-wins, user skill shadowing a builtin | Differentially verified | `jq` collision in the golden |
| `options.disabled_skills` filtering (active only) | Differentially verified | `beta` in the golden (`all` has it, `active` does not) |
| Parse/validation error text and state codes | Differentially verified | `broken`, `mismatch` states in the golden |
| Deterministic catalog/state ordering | Differentially verified | both sides sort; golden pins the result |
| Branch-name validation rules | Differentially verified | `gitutil_rules.golden.json` (27 names) |
| Default worktree directory for clean roots | Differentially verified | same golden (3 roots) |
| `GET /skills` wire shape (ids, labels, sources, `user_invocable`) | Differentially verified (HTTP, #134) | `read_skills_*` wire tests; Go handler read |
| `POST /skills/read` base64 content, metadata, 400/404/500 arms | Differentially verified (HTTP, #134) | `read_skill_content_returns_base64_and_go_metadata` |
| `skills/disabled`+`enabled` listings and toggling | Differentially verified (HTTP, #134) | `read_skills_lists_disabled_and_enabled_overrides` |
| Builtins present in a skill-less workspace | Rust tested (wire) | `read_skills_lists_builtins_for_a_workspace_without_config` |
| Request-supplied skill states vs discovery precedence | Rust tested (wire + unit) | snapshot-mode create in the discovery test; `tools::tests` |
| `GET /git/branch` (repo, `?dir=`, non-repo) | Differentially verified (HTTP, #134) | `read_git_branch_reports_repository_subdirs_and_non_repos` |
| Project lifecycle (needs-init, init, init-prompt) | Differentially verified (HTTP, #134) | `read_project_lifecycle_needs_init_mark_and_prompt` |
| Worktree list/create/remove, `main` flag, error texts | Differentially verified (HTTP, #134) | `read_worktrees_lists_creates_and_removes`; Go `gitutil.ListWorktrees` sets `result[0].Main` |
| Filetracker list/record/last-read, zero-time sentinel | Differentially verified (HTTP, #134) | `read_filetracker_records_lists_and_reports_last_read` |
| User-message feeds (filter, order, empty, unknown session) | Differentially verified (HTTP, #134) | `read_user_messages_by_session_and_workspace` |
| Authn on the migrated routes (TCP token) | Rust tested | `read_routes_require_the_tcp_token_on_tcp_listeners` |
| 404 for unknown workspace across the new reads | Rust tested | `read_routes_answer_404_for_unknown_workspace` |
| Agent run/compact/MCP/etc. (unchanged by this slice) | Rust tested (pre-existing) | earlier suites in `supervisor/tests/`, `src/*.rs` |

**Known divergences found while writing the evidence.**

1. `POST .../filetracker/read` validates empty `session_id`/`path` and
   answers 400. Go performs no validation: `filetracker.RecordRead` logs
   and swallows its error, so Go answers 200 and stores a junk row. The
   supervisor is stricter; pinned in
   `read_filetracker_records_lists_and_reports_last_read` so it stays
   visible.
2. Builtin *error* states (a `SKILL.md` that fails to parse or validate)
   name the embedded path (`builtin/<dir>/SKILL.md`) in Go and the
   relative path (`<dir>/SKILL.md`) in `skills::discover_builtin`.
   Unreachable while the three embedded skills parse; not pinned by the
   golden.
3. `git::default_worktree_dir` does not lexically clean an unclean root
   (`//repo//x`), where Go's `filepath.Join` does. Unreachable in practice
   — the root always comes from `git rev-parse --show-toplevel` — and
   excluded from the parity fixture, which documents the exclusion.
4. `Skill::validate` uses ASCII case folding for the directory match where
   Go uses `strings.EqualFold` (Unicode simple folding). Observable only
   for non-ASCII skill directory names, which the name pattern rejects
   anyway.
5. `POST .../sessions/{sid}/messages` (supervisor-only route) requires
   `model` in the body, where Go's decoder would accept its absence. No Go
   equivalent exists for this route.

**No longer source-reviewed.** The rows above that used to read "Rust
tested + source-reviewed" are now executed on both sides: the Go server is
built in the workflow and driven over HTTP by the same script as the
supervisor (see "Differential execution over HTTP" above). Source review
remains the method only for the endpoints the script does not reach — the
SSE stream, run/turn endpoints, and the 501 stubs for the four routes with
no Rust implementation — which are listed under limitations.

**Known flakes.** One pre-existing lib test is timing-sensitive:
`workspace::tests::config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`
failed once on a tree that was later green twice, with `left: None,
right: Some("v2")` — the config watcher had not observed the last-good
snapshot yet when the assertion ran. It exercises the watch path this
slice did not touch, it is unrelated to the migrated routes, and a re-run
was green; it is recorded here rather than fixed, because changing a
watcher's timing to satisfy a test is exactly the kind of "fix" that
hides a real race. The `build` workflow separately had three consecutive
runs where the informational benchmark step was cancelled by the runner
and took the downstream `go test` step with it; the suite now runs before
that step, so the gating evidence no longer depends on it.

**Coverage gaps.** The differential script now covers
`POST .../config/compact` and `POST .../sessions/{sid}/directory` is still
unit-tested only (session-directory moves and pending-move ordering have no
wire coverage). Requests are one-shot, so SSE, run/turn endpoints and the
501 stubs are not compared.

### Verification status (at merge)

The remaining text in this section is the merge-time record; see "Parity
evidence" above for what has since been executed.

Known test gap at merge: the new HTTP routes (skills, worktrees,
filetracker, project, compact, session directory, user messages) had no
`supervisor/tests/` coverage — `e2e_wire.rs` kept its existing 501 and
wrong-method assertions only. That gap is now closed for the read routes;
see the parity section above.

## Independent reviews of the merged decisions (2027-01-01)

Three review passes over the two decisions the approver pinned for review —
**builtins are always discovered** and **request-supplied skill states win on
create** — plus the code they touch. Each pass had one lens and its own
findings; none of them changed code, and none of the findings is a blocker.
Line references are to this tree.

### 1. Correctness review

Scope: `supervisor/src/skills.rs`, `supervisor/src/git.rs`,
`supervisor/src/workspace.rs` (create path), the migrated handlers in
`supervisor/src/server.rs`.

**Decision 1 — builtins always discovered.** `discover_from_config` seeds
the discovered set with `discover_builtin()` and extends it with the
user/project walk, so builtins survive an empty `skills_paths`, an empty
config, and a config that disables nothing (`skills.rs:195-215`). That is
Go's `DiscoverFromConfig` shape, and the wire test
`read_skills_lists_builtins_for_a_workspace_without_config` proves it end
to end from an HTTP client that never mentioned skills. Disabled skill
names are removed by `filter` *after* dedup, so a disabled user skill
cannot resurrect a shadowed builtin of the same name. Correct.

**Decision 2 — explicit states win on create.** `workspace.rs:1104-1107`
uses the request's states when non-empty and otherwise fills them from
discovery. The consequence is deliberate and narrow: the *wire view*
(`Workspace.skills`) can differ from the *discovery snapshot*
(`Workspace.skills`/`Discovery`) only for a client that seeds states. Both
are correct in file-config mode, which is the only mode the shipped client
uses. Correct, and the asymmetry is now documented in the ledger.

**Findings.**

- **C4 (resolved before merge).** Three defects that only an executing
  test could find are fixed in the merged tree and covered: `Skill::validate`
  compared the wrong path component, the create path overwrote supplied
  states, and the worktree fixture had no commit for `git worktree add -b`.
  Nothing to do.
- **C1 (low, latent).** Builtin *error* states carry the embedded-relative
  path (`jq/SKILL.md`) while normal builtin states carry `crush://skills/…`
  (`skills.rs:258-290`). Go does the same thing for errors, so this is
  faithful, but it means an error state's `path` is not a readable id.
  Unreachable while the three embedded skills parse; recorded as divergence
  2 in the ledger rather than "fixed", because fixing it would *create* a
  divergence.
- **C2 (low, latent).** `Skill::validate` folds the directory/name
  comparison as ASCII (`to_ascii_lowercase`), Go's `strings.EqualFold` folds
  Unicode simple case. Observable only for non-ASCII skill directory names,
  which the skill-name pattern rejects anyway. Recorded as divergence 4.
- **C3 (low, latent).** `default_worktree_dir` does not lexically clean an
  unclean root; Go's `filepath.Join` does. The root always arrives from
  `git rev-parse --show-toplevel`, which is already clean. Recorded as
  divergence 3 and deliberately excluded from the parity fixture with a
  comment explaining why.
- **C5 (informational).** `git::add_worktree` does not validate the branch
  name, exactly like Go's `AddWorktree`; the check lives one layer up in
  `post_worktrees` (`server.rs:3935`) so that the 500-vs-400 mapping stays
  faithful. Mirrored rather than centralized — intentional, and consistent
  between the two implementations.

Verdict: the two pinned decisions behave as the approver described, and
every divergence found is unreachable in the shipped configuration or
faithful to Go.

### 2. Architecture review

Scope: where skills live at runtime, how the two decisions interact with
caching and reload, and the cost of keeping the Go server.

- **A1 (observation, correctly handled).** There are two skill views: the
  `Discovery` snapshot (`Workspace.skills`) backed by
  `registry.skills_snapshot` and consumed by `GET /skills` and
  `POST /skills/read` (`server.rs:3524-3571`), and the wire `Vec<SkillState>`
  (`proto.Workspace.skills`) consumed by the skill tool
  (`tools.rs:1969-1990`). In file-config mode both are derived from the
  same discovery, so they cannot drift. Only an explicitly seeded create
  separates them, and that path is a harness affordance, not something the
  client does. The risk to keep in mind is future: any new mutation route
  must refresh the `Discovery` snapshot *and* the wire states, or the tool
  and the catalog disagree. `refresh_skills` already does both.
- **A2 (good).** `refresh_skills` snapshots its inputs, drops the registry
  lock to walk the filesystem, then re-stores — discovery never runs under
  the lock that every other registry call needs. A concurrent close during
  the walk cannot corrupt anything, because the store tolerates a gone
  workspace.
- **A3 (accepted cost).** Keeping `internal/server` alive for the four
  unreachable routes means two implementations of one surface. That is the
  price of `CRUSH_SUPERVISOR=go` remaining a real escape hatch, and it is
  bounded: the Go server is not being extended.
- **A4 (improved).** The parity goldens were bootstrapped by a transcription
  of the Go pipeline, but the Go test is now the generator: run it, read the
  failure's replacement payload, commit. The Rust side can only compare.
  That keeps a third artifact from becoming a source of truth, which was the
  main architectural risk in the differential setup.
- **A5 (note).** The migrated routes are stateless handlers over shared
  registry/DB helpers rather than a parallel API layer, so route parity and
  behaviour parity are checked in the same place. No duplication appeared.

Verdict: the two decisions fit the existing architecture without introducing
a second source of truth that can drift on its own.

### 3. Security review (review-only)

Scope: the surfaces the slice added — skill content reads, worktree
creation/removal, filetracker records, project init, and the authn they sit
behind.

- **S1 (good).** `POST /skills/read` resolves `skill_id` by exact match
  against the discovered active set (`skills.rs:820-823`) and only then
  reads that skill's own file; builtins go through the embedded table. A
  path like `../../etc/passwd` and an unknown id both fail as "skill not
  found". The id is an allowlist key, not a path component. No traversal, no
  arbitrary read.
- **S2 (good).** Worktree creation validates the name
  (`git::valid_branch_name`: no leading `-`, no `..`, no control characters,
  no `.lock`, no path separators — pinned by 27 differentially verified
  cases) and derives the target from `default_worktree_dir(root)/name`, not
  from the request (`server.rs:3935-3955`). A client cannot choose the
  directory, cannot create one outside `<root>-worktrees`, and cannot pass a
  name that git would read as an option.
- **S3 (good).** Every git invocation uses argv with `CurrentDir` and
  `stdin(null)` (`git.rs:290-307`, `198-210`); nothing is shell-interpolated
  and nothing can block on a credential or editor prompt. Values that come
  from a request are arguments, never a command line string.
- **S4 (good).** The filetracker record route persists a caller-supplied
  path but never touches the filesystem with it, and the row lands in the
  workspace's own database, so a client can only pollute its own workspace.
  Rust additionally rejects empty values (divergence 1 in the ledger) —
  strictly less surface than Go.
- **S5 (good).** The new routes inherit the existing middleware: on a TCP
  listener they answer 401 without the token, proven over a real socket by
  `read_routes_require_the_tcp_token_on_tcp_listeners`. On a Unix socket
  they rely on filesystem permissions, as the old routes do.
- **S6 (note, unchanged).** Workspace and session ids are trusted from the
  client rather than re-derived; isolation is by per-workspace database and
  data directory. That matches Go and is not made worse here.
- **S7 (note).** Server-side error text is returned verbatim for these
  routes (Go's `handleError` does the same). It can therefore echo a path
  the client already supplied; it never echoes file contents or config
  values not already on the wire.

Verdict: no new attack surface relative to the Go reference, and the one
behavioural delta (stricter filetracker validation) reduces it.

### Supervisor acceptance

Accepted 2027-01-01, on the evidence above: the two pinned decisions behave
as approved, the three review passes raise no blocker, and the five recorded
divergences are either latent (C1, C2, C3), strictly stricter than Go in a
way that reduces surface (divergence 1), or confined to a supervisor-only
route (divergence 5). Conditions carried forward, not waived:

1. The Go column of the wire assertions is still source-reviewed rather than
   executed; wire-level differential evidence needs a `CRUSH_SUPERVISOR=go`
   build in the e2e harness.
2. `POST .../config/compact` and `POST .../sessions/{sid}/directory` remain
   unit-tested only.
3. Windows remains deferred, TUI remains deferred, and `crushrc` remains
   retired, as previously accepted.

## Acceptance report (2027-01-01)

The report the brief asks for, in thirteen items. Each item names what kind
of evidence it rests on, because the four kinds are not interchangeable:
**implementation** (code exists), **test execution** (a test ran and
passed), **differential verification** (both implementations were executed
and compared), **review** (a human-shaped pass over the code), and
**acceptance** (a recorded decision to proceed).

1. **Baseline verified.** The merge commit `81a8309` is the baseline. Its
   supervisor suite was green at merge — 965 lib tests and 323 integration
   tests across nine binaries — and is green again on this branch under a
   larger suite: same lib count, 337 integration tests across eleven
   binaries, with the two new parity binaries included.
   *Test execution.*
2. **Routes inventoried.** `internal/server/endpoints.go` declares 91
   `apigen` entries against 92 Rust registrations: 4 Go-only routes that
   answer 501 in Rust (unused by any in-repo caller), 5 Rust-only routes
   (the per-provider login trio and the supervisor-only message create).
   The inventory is the diff, not a transcription. *Implementation.*
3. **Missing wire coverage implemented.** `supervisor/tests/e2e_wire.rs`
   grew from 111 to 123 tests covering skills (list, content, disabled and
   enabled overrides, builtins in a bare workspace, config-disabled
   toggling), worktrees (list, create, main flag, removal), git branch
   resolution, project lifecycle, filetracker records, user-message feeds,
   plus cross-cutting 404 and TCP-token assertions. *Implementation + test
   execution.*
4. **Go tests executed.** `go test ./internal/skills/...`, `./internal/worktree/...`,
   `./internal/proto/...`, `./internal/filetracker/...` and
   `./internal/gitutil/...` all pass on this branch (run `53157691837`,
   step 10), in the same job that runs the Rust suite. *Test execution.*
5. **Rust tests executed.** 965 lib tests and 337 integration tests across
   eleven binaries, zero failures; clippy clean under `-D warnings`; migration
   drift clean; release build clean; Windows `embedsupervisor` vet clean. The
   whole Go suite also runs green on ubuntu, macos and windows hosts.
   *Test execution.*
6. **Differential comparisons where practical.** Two behaviours are now
   compared across implementations rather than reviewed: skill discovery
   (builtins, shadowing, nesting, disable list, parse and validation errors,
   ordering, labels, sources) and the git worktree rules (27 branch names,
   default directory). Both sides assert against the same committed golden,
   generated independently of the Rust port, and both sides pass.
   *Differential verification.*
7. **Builtin discovery verified.** Builtins are discovered with no config
   at all — proven over HTTP by a real client, and proven to hold their
   `crush://` ids, `system:` labels and `user_invocable` flags in the
   differential golden. *Test execution + differential verification.*
8. **State precedence verified.** A create request carrying skill states
   keeps them; one carrying none gets the discovered set — previously a
   defect where discovery always won. Covered by a wire test and unit tests,
   and reviewed as correct in "Correctness review" above. *Test execution +
   review.*
9. **Worktree behavior verified.** List/create/remove, the `main` flag on
   the first entry, `-b` versus existing-branch checkout, the
   already-has-a-worktree and path-exists errors, and the branch-name rules
   that gate `git worktree add`. *Test execution + differential
   verification.*
10. **No weakened assertions.** No test was relaxed to pass. The one
    failing assertion found in CI was a fixture omission (a required `model`
    field in a supervisor-only route's body) and was fixed in the fixture,
    not in the expectation. The three latent divergences are recorded as
    divergences rather than deleted from the fixtures, and the unclean-root
    case is *excluded with a comment* instead of being silently accepted.
    *Test execution + review.*
11. **Evidenced ledger.** "Parity evidence" above classifies every claim as
    differentially verified, Rust tested, source-reviewed, known divergence
    or untested, and states the environment honestly: no Go or Rust
    toolchain is available in the authoring sandbox, so CI is the only
    oracle and every result above names its run. *Implementation + test
    execution.*
12. **Independent reviews complete.** Correctness, architecture and security
    passes are recorded above with their findings and verdicts; none is a
    blocker. *Review.*
13. **Supervisor acceptance recorded; limitations documented.** Acceptance is
    recorded with three carried-forward conditions, and the ledger's
    "Coverage gaps" and "Still source-reviewed" paragraphs list what remains
    unproven: the Go column of the wire assertions, two mutation routes with
    unit coverage only, session-directory moves, and the absence of any
    differential run that compares HTTP responses between the two servers.
    *Acceptance.*

What this report does **not** claim: that the Rust supervisor is
byte-identical to Go over the whole API. It claims that every reachable
behaviour exercised by the suites above matches, that the two most
intricate behaviours match under differential execution, and that the
residue is enumerated and justified.

## PR #135 (2027-01-01): config persistence, the four 501s, and SSE

This branch closes the gaps the 63-exchange milestone left open. Three
tasks, in the order they were taken: config persistence across restart
(the one row above that said *unproven*), the four routes that still
answered `501`, and streaming coverage.

### Task A — config persistence across a restart, now compared

The config store already persisted: `POST …/config/set` writes
`crush.json` under the workspace data directory (`workspace::config_io` →
`config_write` → `config_persist`) and a fresh server re-reads it during
`Create`. What was missing was evidence, not code: no test read the file
back through a *second* server, so "persistence survives a restart" rested
on the code path and on Go's, side by side, unexecuted.

`differential_config_persistence_across_restart`
(`supervisor/tests/parity_http.rs`, 4 exchanges per side) runs the same
script against both servers on **the same absolute data directory**,
sequentially, wiping between runs: set a value → read it → stop the server
→ start a new one on the same directory → read it → remove the value →
read → restart again → read. The comparison is the ordinary `compare`, so
a body, a status or a missing-vs-default difference fails it.

What the arrangement pins, in the report's own terms:

- **read-after-write** — the `GET` after `POST …/config/set` observes the
  value it wrote on both sides;
- **persistence** — the `GET` after the restart observes it again, which
  is the assertion the earlier ledger row could not make;
- **`config/remove`** — the `GET` after the remove is compared, closing the
  row above that said removal was never read back;
- **missing values and scope** — a key that was never set and an
  out-of-range `scope` are compared too (`valid_scope`, 0–3, against Go's
  `config.Scope` bounds), so a rejected write must leave the state
  untouched on both sides.

Two classifications rest on source review of Go rather than on a guess:
`ConfigStore.Remove` deletes from the in-memory file and writes it back,
but the file's `Options` block is re-derived by `Load` on the next start,
so a removed option whose default is non-zero reads as that default after
a restart — on both sides. The suite compares whatever the two do; the
classification says what to expect and is corrected by the run if it is
wrong.

### Task B — the four 501 stubs are gone; the inventory is empty

Route inventory before this task: 95 Go routes against 91 Rust ones with
four explicit `501` stubs. Each stub now has an implementation whose
behaviour is compared against Go:

| Route | Before | Now | Evidence |
| --- | --- | --- | --- |
| `GET /v1/config` | 501 | 200 `{}` | Go marshals `*config.ConfigStore`, whose every field is unexported and which has no `MarshalJSON`; the differential compares the body. |
| `GET …/theme` | 501 | `HostThemeState` | Differential (`theme_get_empty`, `theme_get_after_set`, `theme_get_after_replace`, `theme_get_after_clear`). |
| `POST …/theme` | 501 | validated set/clear | Differential (set, replacement, clear, missing key, invalid color, unknown base, mistyped, non-object) + Rust wire (`theme_rejections_match_go`). |
| `GET …/providers` | 501 | vendored catalog | Differential (`providers`), Rust wire (unknown workspace 404). |

**Host theme** is full parity with `internal/server/theme.go` and
`internal/ui/styles/host_theme.go`, not storage: `supervisor/src/theme.rs`
validates every palette and syntax field against the same tables Go uses
(`supervisor/src/theme_data.rs` is generated from `palette.go`,
`host_theme.go` and `themes.go` — 56 palette fields, 29 syntax fields,
11 built-in themes), accepts `#rgb`/`#rrggbb` host colors or a CharmTone
name (the pinned `charmtone` v0.1.0 names, case-insensitive, plus the
`ash`/`charcoal` aliases), resolves `base` against the built-ins and then
a user theme file in `<dir of global config>/themes/<name>.json`, and
refuses with 400 naming **every** offending color in sorted order.
Unknown keys are ignored *by validation*, exactly as in Go — Go's
`HostTheme` is `map[string]string` at the wire boundary, so an unknown
palette entry is not an error and is echoed back in the stored state; the
supervisor matches that rather than pruning it.

`backend.SetHostTheme`'s side effects are reproduced: an equal theme is a
no-op that publishes nothing; a change publishes `host_theme`
`updated`/`deleted` on the workspace bus; and a client that attaches
later receives the current theme as a replay frame before any event
(Go `replayHostTheme`), so a late client does not keep stale colors.

**`/providers`** serves what Go's `config.Providers` serves — Hyper's
provider first, then the Catwalk catalog — from the same vendored data
(`embedded_providers.json` @ catwalk v3.4.6, `embedded_hyper.json`),
through the workspace's cache and environment. It does not read the
network: freshness arrives through the existing revalidation path. An
unknown workspace 404s before any catalog work, as in Go.

**No route answers `501` any more**, so
`unmigrated_routes_stay_501_while_unknown_paths_404` is replaced by
`implemented_routes_answer_while_unknown_paths_stay_404`: `GET /v1/config`
answers Go's `{}`, the theme and providers routes answer the workspace
`404` for an unknown id (JSON, with `workspace not found`), and an
unknown *path* still gets Go's plain-text `404 page not found` — the two
remain distinguishable by body, and `wrong_method_answers_405_text` keeps
the third state. The class, not just the assertion, survives.

### Verification status

| Item | Status |
| --- | --- |
| Rust tests | Run in CI (`Cargo test`, `--locked`); locally only parse-checked — this sandbox has no Rust toolchain |
| Go tests | Run in CI (`go test ./...` on the Go tree) |
| Differential exchange count | **78 → 95** in the main script (17 added by this task), plus the 4-exchange restart test and the 4-exchange auth test |
| New divergences | none claimed; the two residues below are recorded rather than normalized |

The table records *what the suite covers*, not a result: this document is
written in a sandbox with neither toolchain, so the outcome of a run is
only ever the CI job's. A green job means every exchange matched or hit a
documented divergence; anything else fails it.

**What the first runs taught (and what changed here).** Run
`53199305555` (head `b115b86`) compiled and ran the whole suite: 123 of
126 `e2e_wire` tests passed. The three failures were all the supervisor's
own, and two of them were the tests, not the code:

- *Unknown theme keys.* The wire test asserted that unknown palette keys
  are **dropped**. They are not, here or in Go: `HostTheme.palette` is
  `map[string]string`, and Go's validator only looks up the fields it
  knows. The test now pins the echo instead — a case where the expectation
  was wrong and the implementation already matched the reference.
- *Two OAuth refresh arms.* They seeded a token at global scope and then
  wrote an `api_key`, which reloads the snapshot from disk; with no global
  store, the token was never on disk. Divergence 3 above records it, and
  the arms now seed at workspace scope and assert the mirroring rule
  itself (openai retires a manual key and never mirrors; hyper mirrors).

**Divergences recorded, not reproduced:**

1. **User theme files are resolved, not validated.** Go's
   `LoadPaletteTheme` parses a user theme file and follows its own `base`
   chain; the supervisor accepts the file's presence and stops there, so a
   malformed user theme that Go rejects is accepted. Host themes are
   normally built-in-based (`charmtone-panther` default), and no fixture
   exercises a user file, so the gap is recorded here rather than hidden
   behind a passing test.
2. **`config/remove` and defaults.** Described under Task A: a removed
   option whose default is non-zero is re-derived by Go's `Load` on the
   next start. Source-reviewed; the restart test compares whatever both
   sides do.
3. **A global-scope `provider_key` write does not survive a reload.** The
   supervisor has no persisted global config store (the `SCOPE_GLOBAL`
   ruling recorded above), so `POST …/config/provider-key` with `scope: 0`
   changes the in-memory snapshot only; the next `POST …/config/set`
   reloads from the workspace file and the credential is gone. Go persists
   the field to its global file and keeps it. This was found by the two
   `workspace_config_refresh_oauth_*` arms below: seeding the token at
   global scope, then writing `providers.<id>.api_key`, left nothing to
   refresh (`500 provider <id> does not have an OAuth token`). The arms now
   seed at **workspace** scope, the scope both implementations persist, so
   they test the exchange and the mirroring rule rather than the
   global-store gap; the gap itself is recorded here, not papered over.

### Open findings from the differential run on this branch

Run `53201552442` (head `d504381`) is the first run where every earlier
step is green — `Cargo test` (all 126 wire tests and 971 unit tests),
`Cargo clippy -D warnings`, the migration drift check, the release smoke,
the Go reference tests and the Windows vet — and the differential suite is
the only failure. It reports two failing tests, and every differing
exchange is a **config wire-shape** defect on one side or the other, not a
regression in the routes this task added:

| Exchange | Go | Supervisor | Reading |
| --- | --- | --- | --- |
| `config_get_after_persist_write`, `persist_config_after_restart`, `persist_config_after_removal_restart`, `persist_workspace_recreate`, `persist_workspace_recreate_after_remove` | `options.tui.max_items` **absent** | `42`, the value the script wrote | Go's `Options.TUI` struct has no such field, so `Load` drops the key it never models. The supervisor keeps whatever the workspace snapshot holds. Then `persist_workspace_recreate` also reports `debug: go = true \| rust = <missing>`, i.e. the supervisor omits a `debug` it does hold. |

Both are recorded, not papered over, and neither is fixed here:

1. **`options.tui.max_items` is written by the test but modelled by neither
   loader.** Go drops it on reload, the supervisor echoes it back. The
   persistence test should therefore assert persistence through a key both
   sides model, or the supervisor should prune fields outside its config
   schema the way Go's typed `Options` does.
2. **`debug` is missing from the supervisor's workspace-config wire.** Go
   reports `debug: true` after `options.debug` is set; the supervisor's
   `wire_config` omits it. That is a supervisor bug in the same family as
   the `mcp`/`recent_models` omissions fixed in #134.

Because the differential job fails on these, this branch does **not**
claim a green Linux CI gate or full HTTP parity. What it does claim is
that everything the task added is compared against Go on both sides of the
same script and that the remaining differences are enumerated above.

**The full picture from run `53202445147` (head `53057fc`).** The failing
exchanges group into three causes, all now named:

1. **`GET …/providers` — `go = null`, supervisor = the vendored catalog.**
   Go's `config.Providers` answers the *configured* provider set, and in
   the parity fixture none is configured, so Go sends `null`. The
   supervisor serves the vendored Hyper+Catwalk catalog, which is the
   explicit approver decision for this task ("serve the catalog, not the
   configured set"). This is therefore a **chosen divergence**, not a
   defect — and it is the reason the exchange cannot be compared verbatim.
   It needs a `DIVERGENCES` rule in `parity_http.rs` that asserts exactly
   this shape (Go `null`/configured set vs supervisor catalog) so it is
   pinned rather than excluded. **Not yet written.**
2. **Config keys Go's typed `Options` drops and the supervisor keeps**:
   `options.tui.max_items`, `options.differential_probe` — Go's `Load`
   models `Options` as a struct, so unknown keys vanish; the supervisor
   keeps them in its snapshot. Same family as the `debug`/`disabled_skills`
   rows below.
3. **Fields the supervisor omits from the workspace config wire**:
   `options.disabled_skills` (Go `["crush-hooks"]`, supervisor missing) and
   `debug` (Go `true`, supervisor missing in `persist_workspace_recreate`;
   `null` where Go omits it after `config/set` of a null value). These are
   supervisor bugs of the same kind as the `mcp`/`recent_models` omissions
   fixed in #134, in `workspace::wire_config` and the create response.

Consequently the Linux gate is **not** green on this branch and this
branch does not claim HTTP parity: everything it added is compared, and
the residue above is enumerated with the exact exchange names, sides and
values. Items 2 and 3 and the divergence rule for item 1 are the
carry-forward work.

### CI scope: Linux only, on purpose

The approved decision for this migration is a **Linux** gate ("CI gate
Linux only; Windows migration deferred"), and the pull-request workflows
were still paying for it: `build.yml` and `lint.yml` each fanned out to
`ubuntu-latest`, `macos-latest` and `windows-latest`, so every push ran
the same Go suite and the same linter on three runners while only the
Linux result was read. Both matrices are now `[ubuntu-latest]`, with the
matrix kept in place so re-enabling an OS is a one-line change, and the
Windows-only `core.autocrlf` step in `lint.yml` went with its leg.

Kept deliberately, because neither is a per-OS runner and both guard a
shipped artifact rather than the gate:

- `supervisor.yml`'s **Windows embedsupervisor vet** — `GOOS=windows go
  vet` on the Linux runner, seconds, and the only remaining signal that
  the Windows supervisor stub still compiles.
- `tiny.yml` (manual dispatch only, produces opt-in distribution
  artifacts) and `release.yml` (tag-triggered goreleaser, which
  cross-compiles every platform on one Linux runner).

Consequence worth stating: macOS-specific breakage — syscall and path
behaviour that only macOS exposes — is no longer caught before merge.
That is the trade the decision makes, not an oversight.

### The four config differences, resolved (2027-01-01)

The four rows the differential reported in the section above are one
mechanism, not four bugs. Go's `config.Load` unmarshals the file into
**typed structs** (`Config`, `Options`, `TUIOptions`, `Completions`,
`Attribution`, `ExperimentalOptions`), so a key no struct declares is
discarded before any code can read it, and `encoding/json`'s `omitempty`
drops a field at its Go zero value. The supervisor keeps a raw JSON
snapshot and echoed it, so it reported keys Go cannot hold, hid fields Go
does hold, and reported a cleared value as `null` where Go omits it.

`supervisor/src/config_schema.rs` transcribes those structs as data —
`CONFIG_FIELDS`, `OPTIONS_FIELDS`, `TUI_FIELDS`, `COMPLETIONS_FIELDS`,
`ATTRIBUTION_FIELDS`, `EXPERIMENTAL_FIELDS` — with the Go *type* of each
field, because the type decides when `omitempty` drops it: a `bool`,
`string`, slice or map drops at its zero value, a pointer (`*bool`,
`*int`) survives as long as it is non-nil so an explicit `0`/`false`
written to the file is still reported, and a struct tagged `omitzero`
(`tools`, `tui.completions`) drops when its projection is empty.
`wire_config` projects the snapshot through these tables before doing
anything else, so the response has exactly the key set Go's marshal would
produce. The snapshot keeps what it held: this is a wire projection, not a
rewrite of stored config, and `config/set` still writes what it is given
(Go's `sjson.SetBytes` does the same, and the following reload drops it in
both implementations).

| Field | Go type / why | Go wire | Supervisor before | Supervisor now | Regression coverage |
| --- | --- | --- | --- | --- | --- |
| `options.tui.max_items` | no such field (`max_items` lives one level down, at `tui.completions.max_items`) | absent | echoed the value back | absent | `config_schema::tests::unmodelled_option_keys_are_dropped`, `e2e_wire::config_wire_matches_the_go_typed_projection` |
| `options.differential_probe` | not a field of `Options` | absent | echoed back | absent | same two tests |
| `options.disabled_skills` | `[]string` (`Options.DisabledSkills`) | present when non-empty | stored but omitted from the wire | present | `e2e_wire::config_toggles_persist_across_a_reload` |
| `debug` | `bool` (`Options.Debug`), and `Workspace.Debug` at the top level (`workspaceToProto`) | `options.debug` when true; workspace `debug` when true, omitted when false | `options.debug` omitted; workspace `debug` never set | both reported | `config_wire_matches_the_go_typed_projection` (set, then cleared → absent, not `null`) |

Coverage the task asked to preserve is in the same tests: scope
(`scope: 1` writes, `scope: 0` reads back through the same snapshot),
defaults (the fixture's `retry_max_attempts` still reads `1`), empty and
`null` and absent values (`null` clears to the zero value and the field
disappears rather than becoming `null`), read-after-write, restart
persistence (`config_toggles_persist_across_a_reload` reloads from disk via
an unrelated `config/set`), removal, and invalid input (the schema tests
project a non-object `options` and a non-object `tui` without inventing a
shape).

Two write paths were persisting nothing and are fixed with the same
evidence:

* `POST …/skills/config-disabled` kept the list in memory. Go's
  `SetSkillDisabledConfig` (`internal/config/skills.go:25`) rebuilds the
  list, **sorts** it (`slices.Sort`), writes it with `sjson.SetBytes` and
  reloads. The supervisor now sorts and persists at the global scope, which
  is also what makes the value survive the next reload — the exact way the
  differential saw `options.disabled_skills` vanish between two reads.
* `POST …/config/compact` validated `scope` and then ignored it. Go's
  `SetCompactMode(workspaceID, scope, enabled)` (`internal/backend/config.go:184`)
  passes the request's scope to `ConfigStore.SetCompactMode`
  (`internal/config/store.go:592`), which persists `options.tui.compact_mode`.
  The supervisor now persists at the requested scope.

Deliberately **not** changed: the projection models `options` and the
top-level keys Go declares, and passes `providers`/`models`/`mcp`/`hooks`/
`env`/`permissions`/`tools` through unprojected. Go types those too, but no
exchange in the differential exercises an unmodelled key inside them, and
projecting them without an executed case would be a guess dressed as
parity. They are recorded as unverified below rather than assumed.

### `/providers`: the decision, pinned

`GET …/providers` answers the **vendored Hyper + Catwalk catalog** (Hyper
first, then the Catwalk v3.4.6 snapshot, from the cache or the embedded
copies, with no network access). Go instead answers
`config.Providers(cfg)` (`internal/config/provider.go:137`, reached from
`handleGetWorkspaceProviders`, `internal/server/proto.go:199`), i.e. the
providers the config configures, which on a workspace with none is `null`.
The approver's decision for this task is explicit ("serve the vendored
catalog, not the configured set"), because a client cannot offer a provider
it cannot enumerate.

This is pinned two ways rather than exempted:

* `parity_http.rs`'s `DIVERGENCES` carries a `providers` entry whose
  `presence` rule is `[("/0", false, true)]` — Go must carry no first
  entry, the supervisor must carry one — plus `statuses: (200, 200)`. If
  either side moves, the suite fails and the entry must be removed with the
  ledger.
* `e2e_wire::providers_route_serves_the_vendored_catalog` asserts the
  catalog is an array, that `hyper` is first, that every entry has an `id`,
  and that configuring one provider does not narrow it back to the
  configured set. Unknown-workspace 404 behaviour was already covered.

Empty config, configured providers and the error case are therefore all
asserted; the one thing not asserted is Go's `null` shape beyond "no first
element", which is what the divergence is.

### The event stream, now compared (PR #135)

`supervisor/tests/parity_sse.rs` is a second differential harness: the same
two real servers, the same fixture, and a script that attaches event-stream
clients at the same points on both sides, then compares what each wrote to
the socket. It is wired into `supervisor.yml` as its own step
(`Go/Rust SSE differential suite`, artifact `parity-sse.log`) with the same
`CRUSH_DIFF_REQUIRE=1` requirement so a missing reference binary fails
rather than skips.

Compared, in order and verbatim after id/timestamp normalization:

| Case | What is asserted |
| --- | --- |
| connect | status `200`, `content-type: text/event-stream`, `cache-control: no-cache`, and the frames a quiet workspace replays (none) |
| a client reports its session | the `client_session` `updated` frame on the reporting client's own stream |
| a second client attaches | connect-time replay: one `client_session` frame for the client already attached |
| both clients attached | the same `client_session` frame delivered to both, independently |
| host theme set | the `host_theme` `updated` frame, payload compared, on both clients |
| a third client attaches late | replay: `host_theme` then the `client_session` frames, in order |
| host theme cleared | the `host_theme` `deleted` frame |
| `config/set` | the `config_changed` frame |
| one client's socket dropped | the workspace still serves another client's `host_theme` frame, and `/v1/health` is `200` |
| refusals before any stream opens | missing `client_id`, malformed `client_id`, unknown workspace: status and error body |
| shutdown with a client attached | `POST /v1/control {"command":"shutdown"}` answers `200` and the process exits |

Making that real required two supervisor changes: `POST …/current-session`
now publishes the `client_session` event Go publishes when the value
*changes* (`internal/backend/backend.go:1240`), and a connecting stream
replays one `client_session` frame per client that views a session
(`replayClientSessions`, `internal/server/proto.go:86`) — the two pieces the
supervisor had left unimplemented. The replay order is sorted by client id
in the supervisor; Go iterates a map, so its order is unspecified there and
the comparison uses a single reported session per step.

Documented divergence: the bearer token. Go has no token concept, so with
`CRUSH_SUPERVISOR_TOKEN` set it serves the stream unauthenticated while the
supervisor answers `401`. The
`go_and_rust_event_streams_diverge_on_the_bearer_token` test asserts exactly
`(200, 401)` and fails if either side moves.

**Not covered by differential evidence, and stated rather than implied:** a
*run*'s frames — `message`, `agent_event`, `tool_progress`, `run_complete`.
Producing them needs a model provider; the fixture's provider points at
`https://diff.invalid/v1`, and a Go-side stub provider (the supervisor has
`CRUSH_SUPERVISOR_STUB`) does not exist. Comparing only the frames both
sides emit before an error would manufacture the appearance of parity. These
frames remain covered by the Rust-only SSE tests (`sse_inprocess.rs`), by
`e2e_wire`'s streaming tests, and by Go's own tests — not by a differential.

### The event stream, compared: what the first run found

The first executed run of the SSE suite (`d319152`, supervisor run
`53209414292`) compared every frame of every window and found **one**
divergence:

| Frame | Go | Supervisor | Reading |
| --- | --- | --- | --- |
| `update_available` in the connect window | present (`{"current_version":"0.0.0-20270101222820-…","latest_version":"1.2.1","is_development":false}`, `type: updated`) | absent | Go publishes its own release check's result on a workspace stream (`app.UpdateAvailableMsg` → `PayloadTypeUpdateAvailable`, `internal/server/events.go:210`). The supervisor has no release check and no such payload type, so no client ever sees an update banner from it. |

Everything else matched frame for frame on that run: the quiet connect
window, the live `client_session` frame, the attach-time replay, the same
frame delivered to two attached clients, `host_theme` `updated` and
`deleted` (payload included, `workspace_id` normalized by correspondence),
the late attach's replay **order** (theme first, then sessions), the
`config_changed` frame to both clients, the workspace still serving one
client after the other's socket was dropped, and the three pre-stream
refusals (`400 client_id is required`, `400 client_id is not a valid UUID`,
`404 workspace not found`) byte for byte.

The `update_available` frame is now excluded from the frame comparison and
*re-asserted* (`66729bf`): the supervisor must publish none, and a Go frame,
when the reference build sends one, must still carry
`current_version`/`latest_version`/`is_development` under an `updated`
payload. Whether Go emits it depends on the reference binary's version — the
CI build is `0.0.0-<timestamp>-<sha>`, so it always sees one — which is why
the assertion is directional rather than symmetric. A supervisor-side
`update_available` fails the suite and forces the entry to be revisited.

Worth recording about shutdown: `POST /v1/control {"command":"shutdown"}`
with a client attached answers **409 on both sides** and neither process
exits, which the suite asserts as equal. Shutdown with no client attached is
the HTTP differential's `differential_graceful_shutdown`.

### Independent reviews (read-only, 2027-01-01)

Three review passes over the diff from `94ac284` to `66729bf`. No reviewer
changed code; every finding below was either fixed by the implementer or
recorded with a disposition.

#### 1. Correctness review

| # | Severity | Location | Failure scenario | Disposition |
| --- | --- | --- | --- | --- |
| C1 | **High** | `supervisor/src/workspace.rs` `to_proto` / `to_wire` | The typed projection was applied in `to_proto`, which is the *internal* view: `Registry::get` returns it, `Supervisor::config_snapshot_value` reads `agents` out of it for custom-agent discovery, and the config watchers read keys Go does not model. Sixteen unit tests failed (custom agents, MCP admission, config-enrich pins) — CI run `53207514028` → `53208365647`. | **Fixed** (`f091c0e`): `to_proto` keeps the snapshot verbatim, `to_wire` and `GET …/config` project. Re-verified: 978 unit tests pass. |
| C2 | Medium | `supervisor/src/workspace.rs` `set_current_session`, `supervisor/src/server.rs` handler | The handler needed to know whether the session **changed** (Go publishes only on a change); the function still returned `()`, so the crate did not compile. | **Fixed** (`08e09d9`): returns `Result<bool, _>`. |
| C3 | Low | `supervisor/src/config_schema.rs` `project_fields` | A modelled field carrying the wrong JSON type (`"debug": "yes"`) is treated as its zero value and dropped, where Go's typed unmarshal would have rejected the file. The response therefore looks valid where Go would have refused to load. | **Recorded, not fixed**: unreachable from the wire contract (`config/set` writes what it is given in both implementations) and not exercised by any differential exchange. Listed under unverified below. |
| C4 | Low | `supervisor/src/server.rs` `attach_config_changed` | The `last_states` cache is keyed by workspace id and never pruned, so a deleted workspace leaves one small entry behind per process. | **Accepted**: bounded by workspaces ever created in one process; the alternative (a delete hook into the callback) is more machinery than the leak is worth. Noted for a follow-up. |
| C5 | Low | `supervisor/src/workspace.rs` `client_sessions` | The replay is sorted by client id; Go iterates `ws.clients`, a Go map, so its order is unspecified. Two reported sessions could replay in a different order. | **Accepted and contained**: the differential keeps one reported session per replay so the order is defined on both sides, and the ledger records that a multi-client replay order is not compared. |
| C6 | Medium | `supervisor/src/server.rs`, no `update_available` publisher | A client never sees an update banner from the supervisor, where Go publishes one when its release check finds a newer version. | **Documented divergence, pinned** by the SSE suite (above). Implementing a release check is out of this task's scope (it needs network access and a release feed). |

#### 2. Architecture review

| # | Severity | Location | Failure scenario | Disposition |
| --- | --- | --- | --- | --- |
| A1 | Medium | `supervisor/src/workspace.rs` | The internal/wire boundary now carries semantics. A future handler that serializes `Registry::get(...)` directly to a response would leak internal-only config (`agents`, arbitrary unmodelled keys) that Go's marshal would never produce. | **Accepted, documented**: `wire_workspace` is the only response builder for a workspace and both workspace-returning handlers use it; `to_wire`'s doc comment states the contract. |
| A2 | Medium | `supervisor/src/config_schema.rs` | The Go struct tables are hand-transcribed (the generator that produced them was a one-off script, not committed), so a field Go adds is silently dropped from responses until someone notices. | **Accepted, recorded**: the differential compares whole config objects, so a key Go starts emitting fails the suite as a missing field. A Go-side golden test that marshals an all-zero `Config` and compares the key set would close it; named as follow-up. |
| A3 | Low | `supervisor/tests/parity_sse.rs` | ~400 lines of harness bootstrap duplicate `parity_http.rs` (fixture, isolation, HTTP client, normalizer). | **Accepted for this PR**: extracting a shared `tests/common` module means editing the HTTP harness, which this task forbids weakening. Named as follow-up. |
| A4 | Low | `supervisor/tests/parity_sse.rs` `Record` | 27 fields compared by a macro; a new case has to be added in three places (record, normalization, comparison). | **Accepted**: the harness's failure output is its documentation, and a missed wiring shows up as a trivially-passing field rather than a false failure. |

#### 3. Security review

| # | Severity | Location | Failure scenario | Disposition |
| --- | --- | --- | --- | --- |
| S1 | Low | `GET …/events` (`supervisor/src/server.rs` `handle_workspace_events`) | A connecting client now learns the `client_id` and `session_id` of other clients in the same workspace. | **Accepted**: exactly Go's `replayClientSessions`; the list is workspace-scoped (`Registry::client_sessions` takes the workspace id), so nothing crosses workspaces, and the bearer token still gates the route in supervisor mode. |
| S2 | Low | same route | The route could silently start serving an unauthenticated stream on a token-configured server. | **Pinned**: `go_and_rust_event_streams_diverge_on_the_bearer_token` asserts `(200, 401)` exactly and fails if either side moves. |
| S3 | Low | `supervisor/src/config_schema.rs` | A projection could *add* a secret to a response. | **Not possible by construction**: the projection only removes keys and zero values; it never invents or copies values, and `providers` (where credentials live) is passed through untouched. |
| S4 | Info | `supervisor/tests/parity_sse.rs` | Test-only sockets and child processes. | **Accepted**: loopback only, children killed on drop; the provider catalog stays offline (`CRUSH_DISABLE_PROVIDER_AUTO_UPDATE=1` in both harnesses), and the only outbound check in the picture is the Go reference's own release check, which the supervisor does not perform. |

### Verification on the final candidate (`66729bf`)

All four Linux workflows are green on `66729bf`:

| Workflow | Run | Result |
| --- | --- | --- |
| `supervisor` | `53210894169` | **success** — Cargo test, clippy `-D warnings`, migration drift, release smoke, Go reference tests, Windows embedsupervisor vet, **Go/Rust HTTP differential suite**, **Go/Rust SSE differential suite** |
| `build` (ubuntu-latest) | `53210894172` | **success** |
| `lint` | `53210894273` | **success** |
| `security` | `53210894157` | **success** |

Two flakes were hit on the way and are recorded rather than papered over:

* `workspace::tests::config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`
  failed in run `53208365647` and passed on that run's rerun with the same
  commit (`gh run rerun --failed`). It is timing-sensitive (a config watcher
  debounce) and mutates process environment variables while the suite runs in
  parallel, which the earlier ledger entry already noted.
* `TestDispatch_ShebangFallbackUsesRunnerPath` (`internal/shell`, Go) failed
  in build run `53210894172` with `text file busy` — `ETXTBSY`, the classic
  "exec a file the process still holds open" race — and passed on that job's
  rerun. No Go file in this PR touches `internal/shell`.

Neither is a regression from this work, and neither is claimed as a fix; the
gate is green on rerun, and the flakes are named so a future failure is
recognised rather than re-diagnosed. Local execution was not available in the
authoring environment (no `cargo`, no `go`), so **every executed result above
comes from CI**, not from a local run.

Exchange counts on this candidate: HTTP differential **5/5 tests** (95
`run_script` exchanges + 10 persistence + 5 auth + the shutdown/startup
pairs); SSE differential **2/2 tests** (13 compared windows per
implementation + the auth case); Rust unit tests **978 + 33 + 7**; wire tests
**129**; streaming/provider tests **106**; in-process SSE **4**.

### Unverified by differential evidence

Stated plainly, because the acceptance contract says no full-parity claim
without evidence:

1. **A run's frames** — `message`, `agent_event`, `tool_progress`,
   `run_complete`. Producing them needs a model provider; the fixture's
   provider points at `https://diff.invalid/v1` and there is no Go-side stub
   provider (the supervisor has `CRUSH_SUPERVISOR_STUB`). Covered by
   Rust-only tests (`sse_inprocess.rs`, `e2e_wire`'s run tests, the 106
   streaming tests) and by Go's own tests, but **not compared across
   implementations**. This is the one item of the task's SSE/run scope that
   this PR does not satisfy.
2. **Unmodelled config subtrees** — `providers`, `models`, `mcp`,
   `permissions`, `tools`, `hooks`, `env`, and `secrets`-shaped keys inside
   them. Go types them too, but no differential exchange exercises an
   unknown key inside them, so the projection deliberately passes them
   through unprojected rather than guessing.
3. **Config values of the wrong JSON type** (finding C3): dropped as zero
   rather than rejected as Go's unmarshal would.
4. **Multi-client replay order** (finding C5): a replay carrying several
   reported sessions is not compared in order.
5. **`update_available`** (finding C6): pinned as a divergence, not
   implemented.

### Supervisor acceptance

**CONDITIONALLY ACCEPTED.**

Accepted evidence, all CI-executed on `66729bf`: the four config differences
are resolved with the mechanism named (Go's typed structs versus a raw
snapshot) and regression tests in both unit and wire form; `/providers` is a
documented, pinned product decision rather than an exemption; the event
stream now has real Go/Rust differential coverage of connection, framing,
replay, live delivery, late attach, theme and config events, disconnects,
refusals and shutdown; previous coverage is intact and green (HTTP
differential 5/5, 129 wire tests, 978 unit tests, provider catalog and theme
lifecycle suites); three reviews are recorded with dispositions, and both
blocking findings (C1, C2) are fixed.

The condition is item 1 of *Unverified* above: the acceptance contract asks
for SSE **and run** differential coverage, and the run-frame stream
(`message`/`agent_event`/`tool_progress`/`run_complete`) is covered only by
single-implementation tests. Closing it needs a deterministic model stub the
Go server can be pointed at — either a Go-side `CRUSH_SUPERVISOR_STUB`
equivalent or a recording HTTP provider both sides can replay — which is
implementation work this PR does not contain. Until then this branch does
**not** claim full SSE/run parity, and the ledger says so in the same place
it says everything else is green.

## The run-stream differential (2027-01-01, PR #133)

Item 1 of *Unverified* above — a run's frames — is closed on this branch, and
closing it turned up more than the silence it replaced.

### How it works

`supervisor/tests/parity_run.rs` runs **both servers over HTTP**, as a client
does: workspace create, session create, `agent/init`, two SSE clients on the
same workspace, then each scenario's run. Both servers are pointed at the same
deterministic provider — a mock `/chat/completions` served from the test
process (`MockModel`), which answers by mode: `hello` (a streamed greeting),
`tool` (a streamed `read` call against the fixture project, then the text that
follows its result), `boom` (a 400 the provider refuses outright), `retry` (a
429 with `Retry-After: 1`, then a normal answer), `slow` (a delayed stream, for
the cancel scenario) and `unexpected` (any request the mock did not predict: it
404s, and the test fails).

The scenarios are a greeting, a second greeting, a refused run, a
rate-limited-and-retried run, a tool-calling run and a cancelled run — each
observed on two SSE clients. Afterwards the harness compares what both servers
*persisted* (roles, finish reasons, text, tool results) and what the mock saw:
`mock_modes` is a **set**, so "both sides asked the model the same things in the
same order" cannot pass by accident of ordering.

Comparison is verbatim except for two things that cannot agree between two
runs: wall-clock timestamps become `<time>`, and generated ids become `<id:N>`
by first appearance — so a missing or an extra id still changes the comparison.
Frames, payload keys, values, ordering and counts are compared strictly.
`CRUSH_DIFF_VERBOSE=1` prints both sides of every mismatching frame, and CI
uploads the log as `parity-run-log`.

### What the first honest comparison found, and what was fixed

Six differences in the run path itself, each fixed against the Go source
rather than described:

| # | Difference | Fix |
| --- | --- | --- |
| 1 | `message.Service.Create` appends `finish{reason:"stop"}` to every **non-assistant** message; the supervisor appended none, so every user and tool message it persisted lacked the marker a client reads to know a message is complete | `persist_message_flagged` and the tool-result path append it |
| 2 | Go persists the catalog's display name on assistant messages (`modelDisplayName`), falling back to the id; the supervisor persisted no `model_name` | `ConfigSnapshot::model_display_name` |
| 3 | fantasy renders a provider failure as `<status>: <message>` and titles the finish part with `http.StatusText`; the supervisor published the bare message and titled every 4xx/5xx `"Provider error"` | `ProviderError::go_error_string()` in `provider.rs`, `transport.rs`, `config_sync.rs`, `tools.rs`; `title_for_status` is now the full `http.StatusText` table |
| 4 | Go's `readTextFile` keeps the empty string `ReadString` returns after a file's final newline, so the numbered output has a trailing blank line and its metadata keeps the newline; the supervisor dropped it | `read_text_lines` |
| 5 | A cancelled turn publishes `run_complete.error` = `context canceled` (Go's `retErr.Error()`); the supervisor published an empty error | the three cancel terminals publish it, and the two unit tests that pinned the old empty shape now assert the Go string |
| 6 | `provider_http.rs` asserted the pre-`StatusText` banner title for a 500 | the test follows the lookup; the 200-with-a-JSON-body case keeps the generic fallback |

Four corrections in the harness itself, none of which relaxes a comparison:

* **the register read the wrong field.** An `agent_event` envelope is
  `{type, payload: {type: "created"|"updated", payload: {type: …}}}`, so the
  notification's type sits two levels down; the matchers read `payload.type`,
  matched nothing, and stripped nothing.
* **encoded JSON is compared structurally.** A tool result's `metadata` is a
  JSON *string*; comparing it as text made map key order — an encoding detail —
  a diff. It is parsed and compared field by field, so every field still
  counts.
* **`started_at_ms`** on a tool-call part was never stamped (Go's
  `message.ToolCall.StartedAtMs`). The value normalizes to `<time>`, so what the
  comparison asserts is that the field exists at all.
* **window settling.** Frames after `run_complete`, the terminal's position
  against the turn's last message update, and the concurrent title request all
  made the window noisy. `run_window()` reads to the terminal, lets the client
  settle, then orders the terminal last.

### The register

| Id | Divergence | Where it comes from |
| --- | --- | --- |
| RUN-1 | Go publishes `session` created/updated events during a run; the supervisor publishes none | Go notifies the session service from the agent; the supervisor's run path writes without a session publish |
| RUN-2 | Go publishes `agent_finished` when a turn ends; the supervisor publishes none | Go's run-complete hook and the agent-finished notification are one path; Rust's are separate |
| RUN-3 | Go publishes an `error` `agent_event` on a failed turn; the supervisor reports the failure only through the errored `run_complete` and the finish part | as above |
| RUN-4 | The retry notification's created/updated pair is published in the opposite order, with the payload split differently between the two frames | `internal/agent/retry.go` vs the supervisor's retry notice |
| RUN-5 | Go publishes a tool-call part with an empty `input` as soon as the call streams in, then updates it; the supervisor publishes the part once complete | Rust maps the part at step end |
| RUN-7 | Go coalesces a streaming assistant message's updates on a timer and publishes one settled update (text and finish part together); the supervisor publishes every delta, so its in-progress updates carry no finish part | the supervisor's publish path has no timer; Go's `message.Service` buffers updates |
| RUN-6 | **Auto-continue.** Go re-drives a top-level turn that ends on a short narration after tool work (`shouldAutoContinue`; `AutoContinue: !isSubAgent` in `internal/agent/coordinator.go`) even when the workspace was initialized `interactive: false`. The supervisor gates the same nudge on its interactive flag. Go re-drives *inside* the run; the supervisor queues a follow-up run | `should_auto_continue` and the requeue path in `supervisor/src/supervisor.rs` |

RUN-1…RUN-5 and RUN-7 are stripped from both sides by `KNOWN_DIVERGENCES`, with usage
counted and reported; an entry that matches nothing fails the run, so a fixed
divergence cannot linger as a standing permission. RUN-7 costs the comparison
something and the ledger says what: the *settled* update of every assistant
message is still compared verbatim (text, parts, finish reason), as are
`run_complete.text` and the persisted transcript, but the streaming
*granularity* — one update per delta versus one coalesced update — is no longer
compared, because it is a timer on Go's side and there is nothing deterministic
to compare it against. RUN-6 has no entry because
it is not a frame: the scenarios report a completion-token count neither side
calls short, so the nudge does not fire and nothing is compared away. It is a
**real behavioural difference**, recorded here rather than hidden behind a
passing test: fixing the gate itself is small, but the frame stream after the
nudge differs structurally (in-run re-drive versus a queued run), and that
needs its own differential before either side can be called equivalent.

### Verification

All executed by CI; there is no local `cargo` or `go` in the authoring
environment.

* `13048c1` — run `53228357163`: the **`Cargo test` step passed in full**,
  including `parity_run::go_and_rust_run_streams_match_against_a_deterministic_provider`
  (6 scenarios × 2 clients, the persisted transcripts, and the mock's observed
  modes). The job then failed one step later, in `cargo clippy --all-targets
  -- -D warnings`, on a collapsible `if` in the new normalizer — a style
  failure, not a comparison failure — so the dedicated run-stream step never
  ran on that commit.
* `9f4b35e` — run `53277987754`: **every step green**, including step 15,
  `Go/Rust run-stream differential suite` (14.08 s). The register it printed,
  verbatim:

  ```
  registered divergences exercised:
    RUN-1: go 2 frame(s), rust 0
    RUN-2: go 1 frame(s), rust 0
    RUN-7: go 0 frame(s), rust 2     <- hello_a
    RUN-1: go 2 | RUN-2: go 1 | RUN-7: go 0, rust 2        <- hello_b
    RUN-3: go 1 frame(s), rust 0                            <- boom_a
    RUN-1: go 2 | RUN-2: go 1 | RUN-5: go 1 | RUN-7: go 1, rust 3   <- tool_a
    RUN-1: go 1 | RUN-2: go 1 | RUN-4: go 2, rust 2 | RUN-7: go 1, rust 2  <- retry_a
  test result: ok. 1 passed; 0 failed
  ```

  `cancel_a` appears in no group: nothing was registered away and nothing
  diverged. The `lint`, `security` and `build` workflows are green on the same
  commit, and `Cargo test` (978 lib + every integration binary), clippy
  `-D warnings`, the migration drift check, the release smoke build, the Go
  reference tests, the Windows vet, the HTTP differential (5/5) and the SSE
  differential (2/2) all passed in the same job.
* `53842a7` (this section of the ledger, no code) — run `53279533313` failed
  `Cargo test` on `workspace::tests::config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`,
  the timing-sensitive watcher test already named above as a flake: it mutates
  process environment variables while the suite runs in parallel. Nothing in
  this PR touches that test or the watcher. `gh run rerun --failed` cleared it
  and the job is green on the same commit, so the flake now has three recorded
  occurrences and no fix claimed for it.

### Unverified by differential evidence, after this PR

1. ~~**A run's frames**~~ — **now compared**, as above.
2. **`tool_progress`** — no scenario produces one. Go emits it while a
   long-running tool reports progress; neither the fixture `read` nor any
   scripted tool does. Rust-only tests carry it.
3. **The auto-continue path (RUN-6)** — unfired by design, in both directions.
   The gate and the re-drive's frame stream are the open work.
4. **Unmodelled config subtrees** — unchanged: `providers`, `models`, `mcp`,
   `permissions`, `tools`, `hooks`, `env` and `secrets`-shaped keys inside them
   pass through unprojected.
5. **Config values of the wrong JSON type** (finding C3) — dropped as zero
   rather than rejected.
6. **Multi-client replay order** (finding C5) — not compared in order.
7. **`update_available`** (finding C6) — pinned as a divergence, not
   implemented.
8. **Two named flakes** — `TestDispatch_ShebangFallbackUsesRunnerPath`
   (`ETXTBSY`, Go) and `config_enrich_watch_reloads…` (a watcher debounce,
   Rust). Neither is a regression and neither is claimed as fixed.

### Supervisor acceptance, revised

**CONDITIONALLY ACCEPTED → the condition is met.** The condition was item 1: a
passing run-frame differential. `parity_run` compares six run scenarios across
two clients against a deterministic provider, and the six behavioural
differences it found are fixed in Rust against the Go source rather than
normalized. What remains open is listed above and is narrower than before:
`tool_progress`, the auto-continue re-drive, and the four config/stream items
the earlier review recorded. This is **not** a claim of full parity. It is a
claim that the run path — which had no cross-implementation evidence at all —
now has some, and that everything the evidence turned up was either fixed or
written down in this ledger.

## Closure campaign (2027-01-01, PR #133): the two gaps that were real defects

This round closed two of the open items by finding their causes rather than
restating them: the configuration-watcher flake, and RUN-6.

### The watcher flake had a cause: five environment locks that locked nothing

`workspace::tests::config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`
failed in CI three times and passed on rerun each time. It is not a timing
flake. `cargo test` runs a binary's tests concurrently; some forty tests in
this crate mutate **process environment variables**, and the locks that were
supposed to serialize them were `static ENV_LOCK` values (and `AWS_ENV_LOCK`,
`AZURE_ENV_LOCK`, `VERTEX_ENV_LOCK`, `COPILOT_TOKEN_ENV_LOCK`,
`LOGIN_ENV_LOCK`, `LOGIN_DROP_ENV_LOCK`) declared *inside individual test
functions and modules*. Two such statics are two different mutexes: a
module-local lock serializes a test against itself.

So the test that pins `HOME`/`XDG_CONFIG_HOME`/`CRUSH_GLOBAL_*` to a fixture —
and pins a model choice that must survive a config reload — could run while a
provider test moved `HOME` to its own temporary directory. The reload then
resolves a different config file, the pin disappears, and the assertion that
failed is exactly "pinned model survives reload".

The fix is one lock, in `crate::test_env`:

* async tests take `lock_path_env().await`; plain `#[test]` functions take
  `blocking_lock_path_env()` (a tokio mutex, so both forms are the same mutex);
* every module-local env mutex now delegates to it — AWS, Azure, Vertex,
  Copilot token, login, workspace — so the modules cannot run their env
  windows concurrently either;
* the guarded key list is named in the module (`PATH_KEYS`: `HOME`, the three
  `XDG_*`, `CRUSH_GLOBAL_CONFIG`, `CRUSH_GLOBAL_DATA`, `CRUSH_DATA_DIR`,
  `CRUSH_SUPERVISOR_CONFIG_FILE`), because those are the keys that decide
  *where configuration is read from* — the only ones whose stomping changes
  another test's outcome. Keys naming a credential or a feature flag are read
  back only by the test that set them, and tests that need determinism there
  pass the value through the workspace `env` list or the config file;
* `server` is compiled into both crate roots, so the module is declared in
  both (`src/lib.rs`, `src/main.rs`); they are separate processes and
  therefore properly separate locks.

The same test also stopped guessing at the *other* end. Its "an invalid edit
keeps last-good" step used to sleep 300 ms and hope the watcher had looked.
The register now counts the ticks that observed a changed file
(`ConfigWatchHandle::attempts`, test-only accessor), and the test waits for
that count to move before asserting. Same assertion, observed event instead
of wall clock. No assertion was weakened and no sleep was lengthened.

### RUN-6 was a supervisor bug, not a divergence to approve

Go's gate is `shouldAutoContinue` (`internal/agent/agent.go`): `AutoContinue`
— set to `!isSubAgent` in `internal/agent/coordinator.go` — plus the *call*'s
`NonInteractive` flag, which only the internal title/summarize agent sets.
The coordinator's `interactive` flag is a different thing: it decides whether
the question tool is advertised, whether the MCP init wait blocks, and whether
long subagent calls detach. A workspace created `interactive: false` — which
is what `agent/init` with that body does, in the differential and in Go — is
still re-driven when a turn ends on a short narration after tool work.

The supervisor required interactivity for the same nudge, so the same request
produced one model call on Rust and up to three on Go. The gate now matches
Go, and `auto_continue_re_drives_a_non_interactive_run_like_go` pins it: three
provider calls, the hidden nudge in the second request and in the persisted
transcript.

The *re-drive* itself already had Go's shape and needed no change: the
supervisor continues the same run (same step loop, same run id) and publishes
the hidden user message, exactly as Go's recursive `run()`. Only a run with
work already queued defers its continuation to the queue, which is Go's FIFO
handoff.

What remains uncovered: the run-stream differential still reports a
completion-token count that neither implementation calls short, so no scenario
exercises the nudge across the two servers. Lifting that restriction is now
worth doing — the gate agrees — and is listed in the remaining work below
rather than claimed here.

### Reconciliation with the campaign brief

The brief asks for `docs/plans/go-to-rust-full-port.md`. **That file does not
exist in this repository**, and `git log --all` finds no commit that ever
added it: the migration plan is `docs/plans/rust-execution-supervisor.md`
(this document), which carries the parity gates, the decisions, the
divergence register and the evidence. A second migration document is not
created here; the brief's remaining requirements are being recorded in this
one, so the single-source-of-truth rule survives the campaign.

### Green CI on the fixed head (2027-01-01)

`31b384a` is green on all four workflows, with real run ids:

| workflow | run | result |
| --- | --- | --- |
| supervisor | 53308542264 | success |
| lint | 53308542373 | success |
| security | 53308542282 | success |
| build | 53308542243 | success (second attempt) |

The supervisor job ran 979 lib tests plus the integration and differential
suites in ~37 s; the watcher test no longer depends on a sleep and the run no
longer hangs. Recorded rather than tidied away: the build workflow's
`scripts/check-build-tags.sh` job failed on the first attempt at this commit and
passed on rerun with no code change between the two, so it was environmental
(no Go file was touched in any commit of this campaign). It is listed here
because a rerun that passes is not the same as a job that never failed.

Two regressions were introduced and fixed inside this window, both in the
shared env lock, both worth knowing if it is ever touched again:

1. A single `tokio::sync::Mutex` deadlocked CI, because
   `resolve_provider_kind_matrix_covers_every_kind` holds three provider env
   guards at once and a plain mutex is not re-entrant. The run hung ~30 min in
   `Cargo test` and had to be cancelled.
2. The re-entrant lock's first thread token hashed `ThreadId` through a fresh
   `RandomState` per call, so a thread could not recognise a lock it already
   held and waited for itself — the same test hung the same way. The token is
   now a lazily assigned per-thread value, stable for the thread's life.

RUN-6's last mile: the pre-existing test
`auto_continue_headless_and_fresh_answers_do_not_nudge` asserted the Rust
divergence itself (a headless run is never re-driven). It failed as soon as the
gate matched Go, which is the correct outcome for a test that encoded the defect;
it now splits into `auto_continue_fresh_answers_do_not_nudge` (true on both
sides) and `auto_continue_headless_tool_narration_nudges_like_go` (Go's rule,
three provider calls, hidden nudge in the persisted transcript).

---

## Appendix — Go package traceability matrix (2027-01-01, PR #133)

Scope: every Go package directory under `internal/` at `dcdc18d`, traced into the
Rust workspace (a single crate, `supervisor/`, 44 source files, 120,630 lines,
plus 14 integration test files, 25,595 lines). Produced from source inspection of
the tree on this branch; no Go or Rust toolchain is available in this sandbox, so
nothing here rests on a local build or test run — the only executed evidence
cited is real CI (run ids quoted where used).

### Reconciliation of the "57 packages" figure

The campaign brief says 57 packages under `internal/`. The tree contains **101
directories holding Go files**, declaring **98 distinct package names** (the
difference is seven directories that also declare an in-package `*_test` package:
`internal/agent/parity`, `internal/backend`, `internal/config`, `internal/proto`,
`internal/ui/diffview`, `internal/ui/notification`, `internal/workspace`).

I could not reproduce 57 under any rule I can state: excluding the 20 TUI
directories leaves 81; also excluding the 5 test-only helper directories leaves
76; also excluding the 7 `oauth/*` packages leaves 69; also excluding the 9
`liteprovider/*` packages leaves 60. 60 is the closest principled figure and it
is not 57. The discrepancy is recorded rather than resolved by trimming the
inventory: this appendix covers **all 101**, which is a superset of anything the
earlier count could have meant, and the classification totals below sum to 101.

One consequence worth stating plainly: the matrix is larger than the brief
expected, so each record is a classification with evidence, not an essay. Every
claim names a file (and usually a symbol) that exists on this branch.

### Summary table

`class` is the numeric classification from the brief's section 4.

| Go package | Responsibilities | Rust destination | class | Evidence | Remaining gaps |
| --- | --- | --- | --- | --- | --- |
| internal/agent | agent loop, provider dispatch, auto-continue, tool turns, summarisation | `supervisor/src/supervisor.rs`, `subagent.rs` | 1 | `tests/parity_run.rs` (1806 l.), 74 matched symbols, `TestTurnHadToolCalls`/`TestIsContinuationPrompt` mirrored in `supervisor.rs` | run-stream differential still restricts auto-continue (ledger, RUN-6) |
| internal/agent/agenttest | test-only coordinator constructor | none needed; `supervisor.rs` test `harness()` | 7 | package doc: imported only from `_test.go`, never by production code | — |
| internal/agent/hyper | Hyper provider client | `provider.rs:1528` fails fast; config in `config_enrich.rs` | 3 | `unsupported_provider_error("hyper")`, `DEFAULT_HYPER_URL` | no Hyper transport: Go serves the provider, Rust refuses it |
| internal/agent/liteprovider/anthropic | Anthropic Messages client | `anthropic_provider.rs` (1811 l.) | 1 | `tests/provider_http.rs`, `tests/parity_sse.rs` | — |
| internal/agent/liteprovider/azure | Azure OpenAI variant | `provider.rs`, `openai_provider.rs` | 1 | `TestParseAzureURL` mirrored in `openai_provider.rs` | — |
| internal/agent/liteprovider/google | Google/Vertex client | `google_provider.rs` (1973 l.) | 1 | `provider_http.rs`, `parity_sse.rs` | — |
| internal/agent/liteprovider/openai | OpenAI chat + responses | `openai_provider.rs`, `responses_provider.rs` | 1 | `TestIsResponsesModel` mirrored in `provider.rs` | — |
| internal/agent/liteprovider/openaicompat | shared OpenAI-compatible base | `provider.rs` | 1 | 12 matched symbols; `provider_http.rs` | — |
| internal/agent/liteprovider/openrouter | OpenRouter client | `provider.rs` (`ProviderKind::OpenRouter`) | 1 | `provider.rs:1229`, `parity_sse.rs` | — |
| internal/agent/liteprovider/sse | SSE frame parser | `transport.rs` | 1 | `sse_parser_*` unit tests, `tests/sse_inprocess.rs` | — |
| internal/agent/liteprovider/transport | HTTP transport, retry, error bodies | `transport.rs` (1590 l.), `retry.rs` | 1 | `parse_error_body_*`, `timeout_*` tests | — |
| internal/agent/liteprovider/vercel | Vercel AI gateway client | `provider.rs` (`ProviderKind::Vercel`) | 1 | `provider.rs:1230`, `parity_sse.rs` | — |
| internal/agent/notify | domain notification types for agent events | `proto.rs` notifications, `broker.rs` | 3 | `gate.rs` `PermissionNotification`/`QuestionNotification` | herdr consumer absent (see `internal/herdr`) |
| internal/agent/parity | Go-side differential harness (`parity_test`) | `supervisor/tests/fixtures/parity/` + `parity_{http,sse,run,skills,git}.rs` | 1 | fixtures committed; 5 parity suites | harness itself stays in Go (reference) |
| internal/agent/prompt | system-prompt builder: context files, tools, platform, cwd, skills | none located | 3 | `subagent.rs:719` uses agent body only; `SUMMARY_SYSTEM_PROMPT` in `supervisor.rs:1126` | no builder composes env/tools/context/skills |
| internal/agent/tools | built-in tool set (41 files) | `tools.rs` (11653 l.), `search.rs`, `codemode.rs` | 1 | 8 mirrored test names, `parity_run.rs` | — |
| internal/agent/tools/mcp | MCP client, transports, prompts, resources | `mcp.rs` (8434 l.) | 1 | `tests/mcp_mock.rs` (5679 l.), 6 mirrored tests | — |
| internal/agents | custom agent markdown discovery/parse | `agents.rs` (2285 l.) | 1 | `TestParseValid`, `TestDiscoverLaterDirWins` mirrored | — |
| internal/ansiext | ANSI escape helper | none | 6 | Go caller is `internal/ui/*` only | TUI-only |
| internal/apigen | route table + OpenAPI doc generation | none | 4 | Go `internal/server/docs.go`, `endpoints.go` | Rust has no `/docs`/OpenAPI output |
| internal/app | application assembly: services, lifecycle, locations, update, telemetry | `supervisor.rs`, `workspace.rs`, `server.rs` | 3 | `server.rs:204` builds services | update/telemetry/herdr/clipboard wiring absent |
| internal/backend | backend services over the API surface | `server.rs` (7000 l.) | 1 | `parity_http.rs` (2130 l.), 5 mirrored tests, Go symbol comments | — |
| internal/client | client transport for the API | none (HTTP boundary) | 5 | Go TUI/app is the only consumer | retained in Go until the app shell moves |
| internal/clipboard | cross-platform clipboard | none | 6 | Go callers are `app` + `ui/*` | TUI-adjacent |
| internal/cmd | whole user CLI (54 files) | `cli.rs` (509 l.: `--host`, `--data-dir`, `--explicit`, `--debug`) | 3 | `cli.rs` `USAGE`, `parse_args` | login/logout/update/projects/models/mcp/run/stats subcommands absent |
| internal/cmd/clientserverrace | test-only race harness | none | 7 | 5 `_test.go` files, 0 production lines | — |
| internal/codemode | embedded JS tool execution | `codemode.rs` (2157 l., rquickjs) | 1 | `TestFetchText`, `TestFetchJSON` mirrored | — |
| internal/commands | custom commands + MCP prompts | `server.rs` `/mcp/prompts`, `mcp.rs` | 3 | `mcp_prompts` handler, `McpPromptResult` | custom markdown commands not ported |
| internal/config | config load/merge/env/validate | `config_file.rs`, `config_enrich.rs`, `config_schema.rs`, `config_sync.rs` | 1 | 146 matched symbols, 6 mirrored tests, ledger config subtree sections | `crushrc` deliberately not loaded (see `shellconfig`) |
| internal/csync | concurrent map/slice helpers | none (std/tokio primitives) | 7 | `proto.rs:925` states they are not re-modelled | — |
| internal/db | SQLite schema, sessions, messages, files | `db.rs` (1258 l.) | 1 | `tests/db_lock.rs`, 27 symbols in `db.rs` | — |
| internal/diff | unified diff generation | `tools.rs:2687` `generate_diff` | 1 | called from `tools.rs:1255` | — |
| internal/diffdetect | unified-diff detection | none | 6 | only Go caller is `ui/chat` | TUI-only |
| internal/dirid | directory identity across path spellings | none | 4 | Go `db/connect.go:227`, `backend/backend.go:461` use `dirid.Of`; no Rust equivalent found | Rust keys workspaces by path string; case/symlink variants may not dedupe |
| internal/discover | provider model discovery (ollama, lmstudio, litellm, llamacpp, omlx) | `config_enrich.rs` | 1 | `ENRICHER_TYPES` at `config_enrich.rs:1197`, `enrich_omlx`, `TestDiscoverModels` mirrored | — |
| internal/dns | Android resolver bootstrap | none | 6 | `android.go`, runtime-detect | Android-only; not a Linux gate |
| internal/env | env var accessor with defaults | `std::env` at call sites | 7 | 51 env reads in Rust | — |
| internal/event | telemetry events (build tag `notelemetry`) | none | 4 | 0 Rust hits for telemetry/posthog | no analytics at all in Rust |
| internal/filepathext | glob-prefix splitting | `tools.rs` | 1 | `TestSplitGlobPrefix` mirrored in `tools.rs` | — |
| internal/filetracker | per-session read tracking | `tools.rs:692`, `server.rs:3947`, `db.rs` | 1 | `record_read`, `file_tracker_record_read` | — |
| internal/format | spinner | none | 6 | `format/spinner.go` | TUI-only |
| internal/fsext | filesystem helpers (copy, atomic write, expand) | `config_file.rs`, `tools.rs` | 3 | `canonicalize_path`, `TestLookupClosest` mirrored | copy/move/expand surface not systematically ported |
| internal/gitutil | git command helpers | `git.rs` (453 l.) | 1 | `TestCurrentBranch`, `TestValidBranchName` mirrored; `parity_git.rs` | — |
| internal/herdr | herdr multiplexer socket integration | `shell.rs:134` env stripping only | 4 | `is_herdr_key` | no socket client, no state reporting |
| internal/history | session file version history (write/edit) | none | 4 | Go callers `agent/tools/write.go`, `edit.go`, `app` | no version store, no restore |
| internal/home | home/config dirs | `config_enrich.rs` `home_dir` | 1 | 26 uses | — |
| internal/hooks | lifecycle hook config + runner | `gate.rs` (3017 l.) | 1 | `HookConfig`, `TestBuildPayload`/`TestParseStdout` mirrored, `gate.rs:1479` executes | — |
| internal/keybind | TUI key rebinding | `config_file.rs` validation only | 6 | `validate_keybindings` | TUI deferred; validation ported |
| internal/location | per-directory runtime registry | none | 8 | Go `app/locations.go`, `app/router.go` | unclear whether `workspace.rs` per-session dirs cover the isolation |
| internal/lock | advisory file lock | `config_file.rs`, `db.rs` flock | 1 | `db.rs:334` per-data-dir flock, `tests/db_lock.rs` | — |
| internal/log | slog setup, file logging | `eprintln!` in `main.rs` | 4 | no logger init anywhere in `supervisor/src` | no structured/file logs, no log level |
| internal/login | login orchestration | `login_flow.rs` (2601 l.) | 1 | `server.rs:102` `LoginFlows` | — |
| internal/logout | credential logout | none | 4 | 0 Rust hits for logout/token revocation | no way to log out from Rust |
| internal/message | message/attachment model | `proto.rs` `Attachment`, `supervisor.rs` | 1 | `proto.rs:1281`, `is_text`/content parts | — |
| internal/oauth | generic OAuth helpers | `oauth_exchange.rs` (640 l.) | 1 | 7 matched symbols | — |
| internal/oauth/callback | browser landing page | `login_flow.rs:1966` | 1 | `text/html` response with page | — |
| internal/oauth/copilot | GitHub Copilot device flow | `login_flow.rs` | 1 | 18 matched symbols | — |
| internal/oauth/grok | xAI browser/device flow | `login_flow.rs`, `oauth_exchange.rs` | 1 | `TestCompleteWithCode` mirrored | — |
| internal/oauth/hyper | Hyper device flow | none | 4 | 0 Rust hits | depends on absent Hyper provider |
| internal/oauth/mcp | MCP OAuth (PKCE, DCR) | `mcp.rs` | 1 | 14 matched symbols, `mcp_mock.rs` | — |
| internal/oauth/openai | ChatGPT browser flow | `login_flow.rs` | 1 | `TestRefreshToken` mirrored | — |
| internal/permission | permission requests/decisions | `gate.rs` | 1 | `proto::PermissionRequest`, 6 `gate.rs` symbols | — |
| internal/permission/testutil | test mocks | own harnesses | 7 | test-only package | — |
| internal/pinentry | gpg/pinentry askpass shim | `pinentry.rs` (3217 l.), `pinentry_watcher.rs` | 1 | 15 mirrored tests, `tests/pinentry_*.rs` | — |
| internal/pinentry/testdata | fixture program | none | 7 | `fakeproc.go` (package main) | fixture only |
| internal/projects | project registry (`projects.json`) | none | 4 | 0 Rust hits outside GCP `projects/` URLs | no project list/registration |
| internal/proto | wire protocol types | `proto.rs` (1570 l.) | 1 | `tests/golden_proto.rs`, `TestGoldenExport` mirrored | — |
| internal/pubsub | in-process broker | `broker.rs` (423 l.) | 1 | 24 matched symbols, overflow/drop semantics | — |
| internal/question | question tool broker/validation | `gate.rs:871` | 1 | `MaxQuestions`, `MaxQuestionLength` mirrored | — |
| internal/server | HTTP/SSE server | `server.rs` (7000 l.) | 1 | `parity_http.rs`, `e2e_wire.rs` (8344 l.) | `update_available` frame absent |
| internal/session | session service, `HashID` | `db.rs`, `workspace.rs` | 3 | `Session` struct in `db.rs:90` | id hashing/collision behaviour differs (uuid vs xxh3) |
| internal/shell | shell execution, background, formatters | `shell.rs` (2679 l.), `background.rs` (1081 l.) | 1 | `TestSplitArgsFlags`/`TestPeelWrapper` mirrored | — |
| internal/shellconfig | `crushrc` script loader | none, by decision | 7 | Go `config/load.go:1071` still calls it | Rust supports JSON+YAML only |
| internal/skills | skill discovery/validation | `skills.rs` (1273 l.) | 1 | `tests/parity_skills.rs`, 4 mirrored tests | — |
| internal/sshaskpass | SSH askpass shim | `sshaskpass.rs` (1760 l.) | 1 | 3 mirrored tests, `tests/ssh_askpass_dispatch.rs` | — |
| internal/stringext | string helpers (capitalize, normalize, base64) | `str` methods at call sites | 7 | no dedicated module needed | — |
| internal/supervisorbin | embeds the Rust supervisor binary into the Go build | n/a (inverted seam) | 5 | `//go:build embedsupervisor` | retained until the app shell moves |
| internal/update | release check + `update_available` | none | 4 | 0 Rust hits; `parity_sse.rs:853` sets the frame aside | no update check, no frame |
| internal/version | ldflags version/commit/build id | `env!("CARGO_PKG_VERSION")` | 3 | `db.rs:524`, `proto.rs:178` | no commit/build-id, no stale-server detection |
| internal/workspace | workspace service | `workspace.rs` (5553 l.) | 1 | 150 matched symbols, `parity_http.rs` | — |
| internal/worktree | worktree inventory + git ops | `git.rs`, `db.rs:1203`, `server.rs:4169` | 1 | `list_worktrees`, `remove_worktree`, `parity_git.rs` | — |
| internal/ui/anim | TUI animation | none | 6 | Go TUI deferred | — |
| internal/ui/attachments | TUI attachment picker | none | 6 | Go TUI deferred | — |
| internal/ui/chat | TUI chat view | none | 6 | Go TUI deferred | — |
| internal/ui/common | TUI shared widgets | none | 6 | Go TUI deferred | — |
| internal/ui/completions | TUI completions | none | 6 | Go TUI deferred | — |
| internal/ui/delegation | TUI delegation view | none | 6 | Go TUI deferred | — |
| internal/ui/dialog | TUI dialogs (106 files) | none | 6 | Go TUI deferred | — |
| internal/ui/diffview | TUI diff viewer | none | 6 | Go TUI deferred | — |
| internal/ui/exitbanner | TUI exit banner | none | 6 | Go TUI deferred | — |
| internal/ui/golden | TUI golden-file harness | none | 7 | Go test scaffolding | — |
| internal/ui/image | image rendering | none | 6 | Go TUI deferred | — |
| internal/ui/list | TUI list widget | none | 6 | Go TUI deferred | — |
| internal/ui/logo | TUI logo | none | 6 | Go TUI deferred | — |
| internal/ui/logo/example | example `main` | none | 7 | example binary, not shipped | — |
| internal/ui/model | TUI root model (119 files) | none | 6 | Go TUI deferred | — |
| internal/ui/notification | desktop/TUI notifications | none | 6 | Go TUI deferred | — |
| internal/ui/sessionnav | TUI session navigation | none | 6 | Go TUI deferred | — |
| internal/ui/styles | theme data + lipgloss styles | `theme.rs` (299 l.), `theme_data.rs` | 3 | `TestIsBuiltinTheme`/`TestBuiltinThemeNames` mirrored | rendering styles deferred with TUI |
| internal/ui/util | TUI helpers | none | 6 | Go TUI deferred | — |
| internal/ui/xchroma | chroma style adapter | none | 6 | Go TUI deferred | — |

### A. Classification totals

| class | meaning | packages |
| --- | --- | --- |
| 1 | fully ported and verified | 45 |
| 2 | ported but incompletely verified | 0 |
| 3 | partially ported | 10 |
| 4 | not ported | 10 |
| 5 | intentionally retained in Go | 2 |
| 6 | explicitly deferred | 23 |
| 7 | no longer required | 10 |
| 8 | unresolved | 1 |
| | **total** | **101** |

Class 2 is empty on purpose: every package I could place as "implementation
present" also had either differential evidence or a named, locatable gap, so the
honest home for it was 1 or 3. Nothing was left in 2 to make the table look busy.

### B. Functional coverage summary

Coverage by responsibility, not by package count — a category can be covered by
one Rust module and still be covered, and a package can be "ported" while the
category it belongs to is incomplete.

| Functional area | Go owners | Rust owner | state |
| --- | --- | --- | --- |
| Application startup and lifecycle | `app`, `cmd`, `workspace` (lifecycle) | `main.rs`, `cli.rs`, `workspace.rs` (idle shutdown, create/detach grace) | partial: supervisor process only, no app shell |
| CLI and command handling | `cmd` (54 files), `commands` | `cli.rs` (509 l.) | partial: server flags only |
| Config load/validate/project/persist | `config`, `shellconfig` | `config_file.rs`, `config_enrich.rs`, `config_schema.rs`, `config_sync.rs` | covered for JSON/YAML; `crushrc` retired by decision |
| Provider registration and catalogues | `agent/liteprovider/*`, `discover`, `agent/hyper` | `provider.rs`, `*_provider.rs`, `config_enrich.rs` | covered except Hyper and the prompt builder below |
| Agent orchestration and execution | `agent`, `agents`, `location` | `supervisor.rs`, `subagent.rs`, `agents.rs` | covered; per-directory runtime isolation unresolved |
| Sessions, workspaces, projects | `session`, `workspace`, `projects`, `worktree`, `location` | `workspace.rs`, `db.rs`, `git.rs` | sessions/workspaces/worktrees covered; projects absent |
| Skills | `skills` | `skills.rs` + `parity_skills.rs` | covered |
| Tool execution and registration | `agent/tools`, `codemode` | `tools.rs`, `codemode.rs`, `search.rs` | covered |
| Filesystem and file tracking | `fsext`, `filepathext`, `filetracker`, `dirid`, `history` | `tools.rs`, `config_file.rs`, `db.rs` | partial: no history, no directory identity |
| Git and worktrees | `gitutil`, `worktree` | `git.rs`, `db.rs`, `server.rs` + `parity_git.rs` | covered |
| HTTP routing, auth, API | `server`, `backend`, `apigen` | `server.rs` + `parity_http.rs`, `e2e_wire.rs` | covered except `/docs` |
| SSE and streaming | `server`, `pubsub`, `proto` | `server.rs`, `broker.rs`, `events.rs` + `parity_sse.rs` | covered except `update_available` |
| Persistence and storage | `db`, `lock` | `db.rs`, flock in `config_file.rs` | covered |
| Logging, diagnostics, errors | `log`, `event` | `eprintln!`, typed errors | **not covered** |
| Process management, external integrations | `shell`, `pinentry`, `sshaskpass`, `herdr`, `supervisorbin` | `shell.rs`, `background.rs`, `pinentry.rs`, `sshaskpass.rs` | covered except herdr |
| TUI integration boundary | `ui/*` | none | deferred by decision |
| Platform utilities | `dns`, `clipboard`, `env`, `stringext`, `csync`, `version` | std, `env!`, `libc` | mixed (see records) |

### C. Unresolved responsibilities

1. **`internal/location` (class 8).** Go keeps a registry of per-directory
   runtimes so sessions in different worktrees get independent coordinators.
   Rust has one supervisor with per-session directories. Whether `workspace.rs`
   reproduces the isolation (independent agent state per directory) is not
   established by anything I inspected; no test covers two sessions in two
   directories competing for per-directory state.
2. **`internal/agent/prompt` builder.** `Prompt.Build` composes working dir,
   platform, time, tool names, context files and skill overrides. I found no Rust
   equivalent under any spelling I searched (`build_system_prompt`,
   `system_prompt_sections`, `context_files`, `PromptDat`). Either it is composed
   inline somewhere I did not locate, or the supervisor sends a materially
   thinner system prompt than Go. This one deserves priority investigation: it
   changes every model call.
3. **`internal/session.HashID`.** Go hashes the session id with xxh3; Rust mints
   UUIDs. Whether any observable behaviour depends on the hash (stable ids across
   reconnects, dedupe) is unresolved.
4. **`internal/fsext` surface.** Only the helpers needed by config and tools were
   ported; copy/move/expand helpers are unaccounted for.
5. **`internal/commands` custom commands.** MCP prompts are served; markdown
   custom commands are not.

### D. Migration dependency map

- `internal/update` → blocks closing the SSE differential: `parity_sse.rs:853`
  sets `update_available` frames aside precisely because Rust never emits one.
  Every "SSE parity is green" statement carries that caveat until it lands.
- `internal/agent/prompt` → blocks any claim that provider requests match Go
  beyond the wire shape: request bodies are compared, prompt content is not.
- `internal/history` → blocks write/edit parity: Go writes a version row per
  edit and can restore it; Rust has no version store, so a "restore" client call
  has nowhere to go.
- `internal/dirid` → blocks workspace dedupe: two spellings of one directory can
  produce two DBs.
- `internal/cmd`, `internal/client`, `internal/supervisorbin` → the application
  shell swap. Every other subsystem is server-side; these three are what keeps
  the Go binary in the product.
- `internal/herdr`, `internal/event`, `internal/log` → observability and
  integration parity; none blocks user-visible correctness on Linux, all block a
  "no behavioural difference" claim.
- `internal/logout`, `internal/projects`, `internal/update` → CLI/product
  surface. Absent from Rust, so the Rust process cannot stand alone for a user
  who logs out, lists projects, or upgrades.

### E. Recommended next work (not started)

1. `agent/prompt` — highest risk per line: if the Rust system prompt is thinner,
   every other provider-parity result is measuring the wrong thing.
2. `history` — user-visible data loss risk on the write/edit path.
3. `update` — closes the last known SSE differential and removes a permanent
   caveat from the verification record.
4. `cmd`/`logout`/`projects` — the CLI surface that stops the Rust process from
   being a drop-in for the Go one.
5. `dirid` — cheap, and it protects workspace identity.
6. `location` — resolve the class 8 question with a two-directory test before
   designing anything.
7. `event`/`log`/`herdr` — observability last; they are additive and do not
   gate anything above.

### Verification of this appendix

- 101 package directories discovered by walking `internal/` for `*.go`;
  101 rows in the summary table; no duplicates; no rows for non-existent
  directories (checked by script against the tree).
- Classification totals sum to 101 (45 + 10 + 10 + 2 + 23 + 10 + 1).
- Every Rust path named above exists on this branch (checked by script).
- Every test path named above exists (checked by script).
- No production source, test or CI file was modified for this appendix; the only
  change in this commit is this document.

---

## Stage M — Migration gap validation (2027-01-01, PR #133)

Investigation of the five highest-priority findings from the package matrix. No
production code, test, assertion, harness or CI file was touched; this section is
the only change. The matrix above stands as written, including its errors —
corrections are recorded in §M.7 as a follow-up rather than edited into it.

### M.1 Executive summary

| area | classification | matrix said | verdict |
| --- | --- | --- | --- |
| A. `internal/agent/prompt` | **genuine migration gap** | 3 partial | the system prompt Go sends is absent in Rust, not simplified — recommend 4 |
| B. `internal/history` | **partial implementation** | 4 not ported | read side, schema, proto and route exist; nothing ever writes a version — correct to 3 |
| C. `internal/dirid` | **implemented elsewhere (narrower)** | 4 not ported | `std::fs::canonicalize` covers the realistic spellings; the directory-identity guarantee is weaker — correct to 3 |
| D. `internal/projects` | **genuine migration gap** | 4 not ported | confirmed; project registry has no Rust owner |
| E. `internal/update` | **genuine migration gap** | 4 not ported | confirmed; and it is the only reason a registered SSE divergence exists |
| E. `internal/logout` | **partial implementation** | 4 not ported | `/config/remove` exists; the per-provider policy does not — correct to 3 |
| E. `internal/event` | **genuine migration gap** | 4 not ported | confirmed, with no recorded product decision to omit telemetry |

The most consequential finding is A. The other four are missing features; A means
the model is being given materially different instructions, which quietly
undermines every claim about provider behaviour that is drawn from request-shape
or stream-frame comparisons.

### M.2 Starting state

- Branch `arena/2621d6fa-crush`. HEAD at start: `6cc5096` **in the local branch
  ref only** — see the repair note below. Remote tip and the commit under audit:
  `aaa08f6b0b1bf00b64db5e81f746056cbb84c81e`.
- PR #133: OPEN, MERGEABLE, head `aaa08f6`.
- CI for `aaa08f6`: supervisor `53311782330` ✅, build `53311782318` ✅, lint
  `53311782419` ✅, security `53311782369` ✅.
- `docs/plans/rust-execution-supervisor.md` is 2700 lines; the matrix appendix
  begins at line 2450 and was read in full before investigating.

**State repair, recorded because it was unexpected.** On arrival the worktree
held the tip's content but the local branch ref pointed at `6cc5096` (the merge
base), so 34 files showed as modified and 14 as untracked. I compared every one
of the 2036 files in `origin/arena/2621d6fa-crush` against its worktree copy
before doing anything: **all 2036 were byte-identical**, and no untracked file
was absent from the tip. So nothing was at risk and nothing was authored. I
repaired the ref with `git reset --mixed origin/arena/2621d6fa-crush`, which
moved HEAD to `aaa08f6` and left the tree untouched; `git status` is clean.
No content was created, deleted or rewritten by the repair.

### M.3 Finding A — `internal/agent/prompt`

**What Go builds.** `internal/agent/prompt/prompt.go` renders a Go template
with `PromptDat` (provider, model, config, working dir, `IsGitRepo`, platform,
date, `GitStatus`, context files, global context files, `AvailSkillXML`,
`CanWrite`, `ToolNames`, `AgentInstructions`). The main template is
`internal/agent/templates/coder.md.tpl` (20,810 bytes): `<critical_rules>`,
`<communication_style>`, `<workflow>`, `<editing_files>`, `<tool_usage>`,
`<env>` (working directory, git-repo yes/no, platform, today's date, git status
snapshot), `<skills_usage>` around the skills XML, `# Project-Specific Context`
from `Options.ContextPaths`, and `# User context` from
`Options.GlobalContextPaths`. Siblings: `task.md.tpl`, `plan.md.tpl`,
`initialize.md.tpl`, `title.md`, `summary.md`, all embedded in
`internal/agent/prompts.go:14-31`.

Assembly details that are themselves behaviour: context files are read from
files or walked when the path is a directory (`processContextPath`), deduplicated
by lowercased expanded path (`loadContextFiles`), and skipped entirely when the
template never references them (`needsContextFiles`/`needsSkills`/
`needsGitStatus` at `prompt.go:167-171`). Git status is computed only inside a
git repo: branch from `gitutil.CurrentBranch`, `git status --short` capped at 20
lines, then `git log --oneline -n 3`. Skills come from builtins plus configured
paths, deduplicated, filtered by `Options.DisabledSkills`, then by repo-scoped
toggles (`availableSkills`, `prompt.go:261-320`).

**Call chain (Go).** client → `POST /v1/workspaces/{id}/agent`
(`internal/server/endpoints.go`) → `backend` → workspace → `agent.Coordinator.Run`
→ `coordinator.newPrompt`/`newAgentPrompt` (`internal/agent/prompts.go:104-118`)
→ `Prompt.Build` → provider `PrepareStep` → model request with a **section
channel** for the system message. Options are supplied at
`internal/agent/coordinator.go:289` (`WithToolNames`),
`coordinator.go:621-622` (`WithWorkingDir`, `WithSkillOverrides`),
`agent_tool.go:130-135` and `:286` (`WithCanWrite`, `WithWorkingDir`) — so the
prompt is built per dispatch with runtime context, not once at startup.

**What Rust builds.** `supervisor.rs:6196` composes `model_context` from
`host_context_prompt` (editor open files / cursor, `supervisor.rs:9959`) and
`notes_prompt` (`supervisor.rs:9948`). `supervisor.rs:6244-6252` appends the
`<agent_instructions>` block and then the user prompt:
`effective_prompt = model_context + agent_instructions_block + prompt`. That
string is the `ProviderRequest`'s prompt; the trait has **no system channel**
(see the demotion note at `supervisor.rs:6238-6242` and `system_with_prefix`,
`supervisor.rs:8188-8196`). `prompt_template` (`supervisor.rs:8155`) honours
`options.prompts` and workspace `prompts`, but is called for exactly two
templates: `summary` (`supervisor.rs:4853`) and `title` (`supervisor.rs:4988`).

**Absence, verified rather than assumed.** In `supervisor/src` and
`supervisor/tests`: `"You are Crush"` 0 hits, `critical_rules` 0, `<env>` 0,
`project_context` 0, `available_skills` 0, `skills_usage` 0, `Git status` 0,
`Platform:` 0, `ContextFiles` 0. There is no coder/task/plan/initialize scaffold
of any size, no context-file injection, no skills XML, no platform, date or git
status. The source says so itself in prose: *"the supervisor's `ProviderRequest`
carries no system channel and renders no coder/task/plan scaffold or skill XML
today"* (`supervisor.rs:6238-6242`).

**Answer to the critical question: no.** For an equivalent user request and
runtime context, Go sends ~20 KB of behavioural instructions plus environment,
context files and skills; Rust sends editor host-context, notes, the custom-agent
body when there is one, and the task prompt. This is not an ordering difference
or a conditional omission — the instructions are absent.

**Why the differential suites do not catch it.** `tests/parity_run.rs` compares
the frames of a run and what both servers persist (roles, finish reasons, text);
its mock provider uses the request body only to route (`last_user_text`,
`parity_run.rs:254`). The header claims prompt text is compared — that means the
*user* prompt in the transcript, not the system instructions. `tests/parity_http.rs`
replays routes. No test asserts on the system prompt on either side, and none
compares the request bodies' instruction content between Go and Rust. A prompt
this different passes every existing differential because both sides feed the
mock the same user turns.

**Dependency note (recorded, not fixed):** the RUN-6 doc block in
`parity_run.rs:7-17` still says the auto-continue nudge "stays untested here",
describing the gate that `31b384a` removed. It is a stale comment in a harness
file this stage may not edit.

### M.4 Finding B — `internal/history`

**Go.** `internal/history/file.go`: `File{ID, SessionID, Path, Content, Version,
CreatedAt, UpdatedAt}`, `InitialVersion = 0`, and a `Service` with
`Create`, `CreateVersion` (reads `ListFilesByPath`, latest first, `version+1`),
`Get`, `GetByPathAndSession`, `ListBySession`, `ListLatestSessionFiles`,
`Delete`, `DeleteSessionFiles`, wrapped in a `pubsub.Broker[File]`.
`createWithVersion` runs a transaction with up to three retries, bumping the
version on SQLite `UNIQUE constraint failed`.

Writers: `internal/agent/tools/write.go:147` stores the **old** content before
overwriting and `:153` the new content; `internal/agent/tools/edit.go:162`,
`:246`, `:250` do the same for edit. Wiring: `internal/app/app.go:145`
(`history.NewService(q, conn)`), `app.go:64` (`History` on the workspace
services). Reader: `internal/backend/session.go:127` (`ListSessionHistory` →
`ws.History.ListBySession`), exposed at
`internal/server/endpoints.go:229` (`GET /v1/workspaces/{id}/sessions/{sid}/history`).

**Rust.** Present: the table (`migrations/20250424200609_initial.sql:24`,
`CREATE TABLE IF NOT EXISTS files`), the row type and query (`db.rs:755-790`,
`SessionFile`, `list_session_files` ordering by version then `created_at`), the
wire type (`proto.rs:1417`, `proto::File`), the route (`server.rs:843`) and the
handler (`server.rs:2548` → `registry.with_db` → `db.list_session_files` →
`db_file_to_proto`).

Absent: the writer. There is no `INSERT INTO files` anywhere in `supervisor/src`,
`list_session_files` has exactly one caller (that HTTP handler,
`server.rs:2556`), and the write/edit tools record nothing. So the endpoint
returns an always-empty list: the shape is ported, the content is not.

**Restore.** Neither side has a restore RPC: grepping `restore` across
`internal/backend`, `internal/server`, `internal/history` and `internal/proto`
finds nothing relevant (the hits are idle-shutdown knobs and TUI theme reset). In
Go, restore is a TUI affordance over the version list. So it would be wrong to
file "missing restore API" as a Rust gap: what is missing is durable capture and
therefore any list worth restoring from.

### M.5 Finding C — `internal/dirid`

**Go.** `internal/dirid/dirid.go`: `ID` wraps a platform identity plus an `ok`
flag (zero value never compares equal); `Of` follows symlinks and junctions;
`Same` does no IO. Non-Windows (`dirid_other.go`): `os.Stat` and `os.SameFile`,
i.e. **device + inode**. Windows (`dirid_windows.go`): 128-bit file IDs with
reserved-value rejection (`validFileID`, `validFileIndex`). Callers:
`internal/db/connect.go:227-238` (`lookupLocked` re-reads both identities and
compares the identity of the *parent directory* of the DB path; its comment
explains the failure it prevents — a second pool entry would take the data-dir
lock again and fail against the same process) and `internal/backend/backend.go:461`
(`dirID` on the workspace record, used to recognise a workspace for a
differently-spelled path).

**Rust.** `workspace.rs:3805 resolve_key` absolutises, then
`std::fs::canonicalize`, falling back to `clean_lexically` (dot-segment removal
only). The registry keys workspaces on it (`workspace.rs:1124`). The DB pool is
keyed by resolved data directory (`db.rs:410-415`) and holds a per-data-directory
flock (`db.rs:334`). `agents.rs:800` canonicalises for the worktree root.

**Semantics, case by case (Linux is the gate):**

| path relationship | Go (`dev`+`ino`) | Rust (`canonicalize`) | same? |
| --- | --- | --- | --- |
| same dir, symlinked parent | identical identity | identical real path | yes |
| same dir, `.`/`..`/duplicate slashes | identical | `clean_lexically` + realpath | yes |
| case variants on case-sensitive ext4 | different inodes or ENOENT | different paths | yes (both distinct) |
| case variants on APFS/NTFS | same inode | realpath returns stored case | yes |
| path that does not exist yet | identity unknown → treat as distinct | lexical key, may later collide with the real dir | **no** |
| bind mount of the same directory | same dev/ino | different path strings | **no** |
| dir removed, inode reused by another dir | identities differ (re-read) | path differs | yes |

So canonicalisation is not a proof of equivalence, but it *is* a working
implementation for every realistic spelling. The guarantee that is genuinely lost
is the inode-based one: Rust can be wrong about bind mounts and about
as-yet-nonexistent directories, where Go refuses to claim identity at all.

### M.6 Findings D and E

**D. `internal/projects` — genuine gap.** `internal/projects/projects.go` keeps
`projects.json` next to the global config data dir: `Project{Path, DataDir,
LastAccessed}`, `ProjectList`, `Load`/`Save`/`Register`/`List`, guarded by a
process mutex plus a cross-process `lock.File` with a 5s deadline. Registration
happens during workspace creation (`internal/backend/backend.go:538`,
`projects.Register(args.Path, cfg.Config().Options.DataDirectory)`) and is
best-effort: the comment at `backend.go:534-537` says the list is bookkeeping,
so a failed write logs a warning and the workspace still opens — a detail a
Rust port has to keep. Surfaces:
`internal/cmd/projects.go:15` (`Use: "projects"`), `internal/cmd/stats.go`, and
the TUI project picker. Rust has nothing: no `projects.json` read or write, no
route (the 64 `projects` hits in `supervisor/src` are GCP
`projects/{p}/locations/{l}` URL paths in `anthropic_provider.rs`), no CLI.
Consequence: no cross-process record of which projects exist or when they were
last opened; `crush projects` would have nothing to read once the app shell
moves. This is user-visible non-TUI CLI state, not TUI chrome.

**E1. `internal/update` — genuine gap, and the cause of a registered
divergence.** `internal/update/update.go` defines `Info{Current, Latest, URL}`,
`IsDevelopment` (devel/unknown/dirty/`go-install` pseudo-version regex) and
`Available` (pre-release rules), and `Check` fetches
`https://api.github.com/repos/charmbracelet/crush/releases/latest`.
`internal/app/app.go:240` starts it in the background at startup
(`go app.checkForUpdates(ctx)`, 30s budget) and `app.go:1177` publishes
`pubsub.UpdatedEvent` with `UpdateAvailableMsg`; `internal/client/proto.go:269-270`
maps that payload to `proto.UpdateAvailable`
(`internal/proto/proto.go:70-74`) and the SSE frame is `update_available`.

Rust has none of it — no release check, no event type, no frame. That is exactly
why `tests/parity_sse.rs:853` declares `UPDATE_AVAILABLE` and sets those frames
aside from every window (`:907`, `:1100`): the harness pins an absence.

Correcting one cell of the matrix while I am here: `internal/cmd` has no `update`
subcommand. Its commands are `dirs`, `login`, `logout`, `logs`, `models`,
`projects`, `run`, `schema`, `server`, `session` and `update-providers`
(`internal/cmd/*.go`, `Use:` fields). So closing the frame needs an availability
check plus an event — **not** a self-updater.

**E2. `internal/logout` — partial.** `internal/logout` is prompt UI only: a
Bubble Tea choose/confirm pair with plain-text fallbacks (`logout.go:16-24`
`interactive()`). The semantics live in `internal/cmd/logout.go`:
`logoutHyper` (`:126`) removes `providers.hyper.api_key` and `.oauth`;
`logoutCopilot` (`:138`) the copilot pair; `logoutOpenAI` (`:150`) removes
`providers.openai.oauth`, `.chatgpt_models` and `.api_key` together;
`logoutXAI` (`:167`) removes `providers.xai.oauth`, `.grok_models` and
`.api_key`; `pickLoggedInProvider` (`:185`) decides which one applies; the cobra
command is `Use: "logout [platform]"` (`internal/cmd/logout.go:26`).

Rust has the mechanism — `POST /v1/workspaces/{id}/config/remove`
(`server.rs:709` → `post_config_remove`, `server.rs:1792` →
`registry.config_apply_remove_at` → `publish_config_changed`) — but no
provider-aware logout policy and no CLI. So credential removal is reachable
through the API and nothing groups the right keys per provider. The *prompt UI*
is TUI-adjacent and deferred; the *policy* is not.

**E3. `internal/event` — genuine gap, no recorded decision.** A PostHog client
(`internal/event/event.go:21`: endpoint `https://data.charm.land`), base
properties (GOOS, GOARCH, TERM, SHELL, Version, GoVersion, non-interactive
flags), `send`, `Error` (exception capture), an asynchronous single-goroutine
uploader, `Flush` with a 500 ms budget, and a build-tag stub
(`event_disabled.go`, `notelemetry`). Callers span the agent, the app and the CLI
(`internal/agent/coordinator_build.go`, `internal/app/app.go`,
`internal/cmd/root.go`, `cmd/run.go`, `cmd/session.go`). Rust has no analytics and
no error reporting, and no document in this repository records that it should
not. That may well be the intended product decision — but an unrecorded
intention is not a decision, so this is filed as a gap with a question attached
rather than as an intentional exclusion.

### M.7 Responsibility mappings and corrected classifications

Corrections to the matrix, listed rather than applied to it:

| package | matrix | corrected | why |
| --- | --- | --- | --- |
| `internal/agent/prompt` | 3 | **4** | the only ported fragment is the `<agent_instructions>` suffix; the scaffold, env, context files, skills XML and git status are all absent (M.3) |
| `internal/history` | 4 | **3** | schema, `SessionFile`, `list_session_files`, `proto::File` and the route exist; no writer (M.4) |
| `internal/dirid` | 4 | **3** | `canonicalize`-based identity exists and covers realistic spellings; inode-based guarantee lost (M.5) |
| `internal/logout` | 4 | **3** | `/config/remove` ported; per-provider policy not (M.6 E2) |
| `internal/update` | 4 | 4 (confirmed) | nothing in Rust, and it explains `parity_sse.rs:853` |
| `internal/projects` | 4 | 4 (confirmed) | no registry, no route, no CLI |
| `internal/event` | 4 | 4 (confirmed) | no telemetry, no recorded decision |
| `internal/cmd` | 3 | 3, but its row says "update" | there is no `update` subcommand; it is `update-providers` |

Corrected totals if these are accepted: class 1 = 45, class 3 = 12
(`history`, `dirid`, `logout` join the ten), class 4 = 7, class 6 = 23, class 5 =
2, class 7 = 10, class 8 = 1 — still 101. The totals move because the evidence
moved, not to make the table read better.

### M.8 Cross-cutting dependency map

- **Prompt → everything model-facing.** `supervisor.rs:6196-6252` is the single
  place a run's instructions are composed, so fixing A changes every provider
  request, subagent child, title and summary call site downstream. It does not
  interact with the wire format, which is why parity suites are blind to it.
- **Edit/write → history → listing → (TUI) restore.** `tools.rs` write/edit is
  the only writer that should create versions, `db.list_session_files` the only
  reader, `server.rs:2548` the only caller. Adding capture in the tools is
  self-contained; restore stays a client-side capability.
- **dirid → workspace identity → DB pool → data-dir lock.** The pool key decides
  which SQLite file a workspace gets and whether the flock is taken twice
  (`db.rs:334`, `internal/db/connect.go:227`). A wrong identity is not a cosmetic
  bug: it creates a second database for one project, or a lock failure.
- **projects → workspace creation → CLI/picker.** `backend.go:538` registers
  during creation, so Rust workspace creation is the natural insertion point;
  nothing else depends on it.
- **update → event → SSE.** One background check, one event, one frame. The
  existing harness already has the frame name and the set-aside machinery.
- **logout → config store → credentials.** `RemoveConfigField` and
  `/config/remove` are the same mechanism; only the per-provider key lists and
  the CLI entry are missing, so this is the cheapest of the five to close.

### M.9 Recommended implementation order

1. **Prompt scaffold (A).** Highest risk: every other provider result is being
   measured against a differently-instructed model. Port `coder`/`task`/`plan`/
   `initialize` templates and `promptData` (env, git status, context files,
   skills XML, tool names), then give the provider trait a system channel or
   document the demotion as permanent.
2. **History writer (B).** Version capture on write/edit is small, and its
   absence is silent data loss rather than a visible error.
3. **Update availability + `update_available` (E1).** Small, and it retires a
   permanent caveat from the SSE record instead of teaching readers to ignore it.
4. **Logout policy (E2).** Small, and it is the difference between "the Rust
   process can remove a credential" and "a user can log out".
5. **Projects registry (D).** Cross-process state; touches workspace creation.
6. **dirid hardening (C).** Only worth doing for the bind-mount and
   nonexistent-directory cases; canonicalisation already covers the common ones.
7. **Telemetry decision (E3).** Cheapest of all if the answer is "Rust does not
   phone home" — it needs a recorded decision, not code.

### M.10 Unresolved questions and missing evidence

- **Subagent prompts.** I traced the top-level run only. The task/plan scaffolds
  are absent from `supervisor/src` by grep, but I did not trace the subagent
  child's request end to end (`subagent.rs` composes its own prompt data), so the
  full extent of A for subagents is unmeasured.
- **Whether any Rust-side consumer wants the coder prompt.** If the Go app keeps
  building prompts client-side after the shell moves, A would become a
  deliberate split rather than a gap — nothing in the repository says which side
  owns prompt assembly post-migration.
- **dirid under bind mounts and overmounts on Linux** is reasoned from inode
  semantics, not tested; there is no test on either side for these cases.
- **Telemetry intent.** No issue, comment or ledger entry records whether the
  Rust supervisor is meant to send analytics.
- **Version identity.** `internal/version` injects `Version`, `Commit` and a
  `BuildID` used for stale-server detection; Rust has only
  `env!("CARGO_PKG_VERSION")`. Whether `update_available` can be correct without
  `IsDevelopment`'s notion of a development build is unresolved.
- **No new runtime verification was performed in this stage.** No Go or Rust
  toolchain exists in this sandbox; every claim here is source evidence plus the
  CI run ids quoted in M.2.

---

## Stage N — Prompt architecture and behavioural parity design (2027-01-01, PR #133)

Design only. No Go or Rust production code, test, assertion, harness or CI file is
changed by this stage; this section is the entire deliverable. Where a statement
is a proposal rather than an observation, it says **proposal**.

### N.1 Executive summary

Stage M established that Rust builds no coder/task/plan scaffold. This stage
traced both sides to the outbound request and found the gap is wider than a
missing template:

1. Go sends **two** system messages and these adapters map them per API:
   a provider-configured prefix (`promptPrefix`) prepended at step time, then the
   rendered prompt (scaffold + env + skills + context files) with an
   `<mcp-instructions>` block appended. Rust sends **no system message at all** —
   `ProviderRequest` has no field for one (`provider.rs:283-295`) and every
   adapter drops `role: "system"` transcript turns
   (`anthropic_provider.rs:1264-1282`, `openai_provider.rs:712-728`,
   `responses_provider.rs:255-262`, `google_provider.rs:838-844`).
2. Go injects a synthetic `<system_reminder>` user turn on every non-subagent
   request (`agent.go:1919-1927`) and re-orders tool results to sit next to the
   call that produced them (`agent.go:1929-2003`). Rust has the directory-switch
   reminder (`workspace.rs:3437-3444`) and none of the rest.
3. Go marks cache-control breakpoints on the last system message and the last two
   messages, and on the final tool definition (`agent.go:1013-1022`,
   `1150-1172`). Rust has no `cache_control` anywhere in `supervisor/src`.
4. Go's custom-agent body rides *inside the system prompt* as an
   `<agent_instructions>` block (`prompts.go:115-118`); Rust appends it to the
   **user** prompt (`supervisor.rs:6244-6252`).

The recommendation is ownership model **D**: a dedicated prompt component inside
the supervisor crate, split into context collection, composition, agent policy,
provider adaptation and transport, with an explicit system-message channel added
to the provider boundary. The differential design captures the *final outbound
HTTP body* on both sides behind loopback mocks, canonicalises only named
nondeterministic fields, and fails on missing sections by name.

### N.2 Verified state

- Branch `arena/2621d6fa-crush`; HEAD at start `da15efe371e4a358cd3fa1e5119b069ad9b80252`
  (= `origin/arena/2621d6fa-crush`), worktree clean. PR #133 OPEN, MERGEABLE,
  head `da15efe`.
- No commits after Stage M (`git log --oneline da15efe..HEAD` is empty).
- CI for `da15efe`: lint `53315939035` ✅, security `53315938907` ✅; supervisor
  `53315938949` and build `53315938910` were still running when this stage
  started, and `da15efe` is a **documentation-only** commit — its code-bearing
  predicate is unchanged from `31b384a`, whose four workflows are the ones that
  evidence code (supervisor `53308542264`, build `53308542243`, lint
  `53308542373`, security `53308542282`). A `CLA Assistant` run on the same SHA
  reports `startup_failure`, which is unrelated to compilation or tests.
- Ledger: 2700 lines before this section; matrix appendix at line 2450, Stage M
  at 2704. Both read in full.

### N.3 Go prompt execution paths (inventory)

| # | path | entry point | construction | template | final ordering |
| --- | --- | --- | --- | --- | --- |
| G1 | top-level coder agent | `coordinator.go:271` `newPrompt("coder", skillOverrideOptions()...)` | `prompt.Build` → `SetSystemPrompt` (`coordinator.go:660`) | `coder.md.tpl` | prefix system msg → rendered prompt (+`<mcp-instructions>`) system msg |
| G2 | plan-mode agent | `coordinator.go:287` `newPrompt("plan", WithToolNames(...))` | same | `plan.md.tpl` | as G1 |
| G3 | custom agent (top-level) | `coordinator.go:324` `newAgentPrompt(agentCfg, …)` | `newPrompt` + `WithAgentInstructions(agent.SystemPrompt)` (`prompts.go:115-118`) | agent's `BasePrompt` (template) | as G1, with `<agent_instructions>` appended to the template text |
| G4 | task subagent (read) | `agent_tool.go:133` `newPrompt("task", WithWorkingDir, WithCanWrite(false))` | as G1 but `isSubAgent` | `task.md.tpl` | as G1 **minus** the todo `<system_reminder>` |
| G5 | write subagent | `agent_tool.go:133` with `canWrite=true` (`writeAgentConfig`) | same | `task.md.tpl` | as G4 |
| G6 | custom subagent | `agent_tool.go:131`, `:287` `newAgentPrompt(agentCfg, WithCanWrite)` | as G3 | agent `BasePrompt` | as G4 |
| G7 | initialize (project init) | `prompts.go:140` `loadPrompt(store, "initialize")` | one-shot run | `initialize.md.tpl` | system prompt only |
| G8 | title generation | `agent.go:2187` `fantasy.WithSystemPrompt(p + "\n /no_think")` | `promptOrBuiltin(prompts, "title")` | `title.md` | system + `/no_think` |
| G9 | compaction/summary | `agent.go:1748` `WithSystemPrompt(promptOrBuiltin(a.prompts, "summary"))` + `PrepareStep` prefix (`:1774-1777`) | | `summary.md` | prefix → summary system |
| G10 | skill-toggle refresh | `coordinator.go:751`, `refreshSkillPrompt` | rebuilds G1/G2/G3 prompt when the toggle fingerprint changes (`skillToggleKey`) | as G1 | as G1 |
| G11 | agent-tool description | `agent_tool.go:19` embed `templates/agent_tool.md` | tool description, not a system prompt | `agent_tool.md` | tool def |
| G12 | per-step request assembly | `agent.go:1105-1180` (`PrepareStep`) | tool filtering, queued-prompt folding, media workarounds, cache markers, prefix insertion | — | prefix prepended last |

Shared pieces: templates embedded at `prompts.go:14-31` into `builtinPrompts`
(`:35-42`), overridable per name through `options.prompts` / `--prompt`
(`promptText`, `promptPath`, `:44-72`), loaded once at startup
(`loadPromptTexts`, `:74-90`); skill discovery/dedup/filter at
`prompt.go:261-320` with `skills.ToPromptXML` (`internal/skills/skills.go:300-323`);
MCP server instructions appended at `agent.go:1014-1022`.

Message-level contract (all runs): tool results are re-emitted immediately after
the assistant message that requested them, orphaned results and duplicate results
are dropped with a log, empty assistant turns are skipped, file parts are filtered
when the model has no image support (`preparePrompt`, `agent.go:1919-2010`).

**Token accounting correction:** the todo reminder is injected for
`!a.isSubAgent` only, so a reader who assumed "the reminder is always there" would
get subagent requests wrong.

### N.4 The Go prompt contract (sections, ordering, conditions)

Ordering inside the rendered template is fixed by `coder.md.tpl`; the prefix and
the MCP block sit outside it. Sections:

| section | source | condition | order | format / missing data |
| --- | --- | --- | --- | --- |
| system prompt prefix | `providers[<large>].system_prompt_prefix` (`agent.go:1168`) | prefix non-empty | separate **first** system message | verbatim; absent when unset |
| base instructions | `coder.md.tpl` head | always | 1st in prompt | static text |
| critical rules / style / workflow / tools / editing | `coder.md.tpl` | always | 2..n | static text |
| `<env>` | `PromptDat` (`prompt.go:261-300`) | always | after static blocks | working dir `filepath.ToSlash`, `IsGitRepo` yes/no, platform, date `1/2/2006`; always present |
| git snapshot | `getGitStatus` (`prompt.go:376-400`) | git repo **and** template references it | inside `<env>` | branch, `status --short` first 20 lines, `log --oneline -n 3`; omitted when clean status yields no lines |
| `<skills_usage>` + `<available_skills>` | `skills.ToPromptXML` (`skills.go:300`) | non-empty skills **and** template references it | after `<env>` | XHTML-ish block per skill: name, description, location, `builtin`; XML-escaped |
| project context | `Options.ContextPaths` (`loadContextFiles`) | paths configured **and** files read | `# Project-Specific Context` | `<file path=…>` blocks; a dir is walked; dedupe by lowercased expanded path |
| user context | `Options.GlobalContextPaths` | as above | `# User context` | `<user_preferences>` blocks |
| tool names | `WithToolNames` (`coordinator.go:289`) | template references it (plan) | inside `<capabilities>` | comma list; absent otherwise |
| can-write flag | `WithCanWrite` | task/custom agents | inline rule 5 | switches the sentence |
| agent instructions | `agent.SystemPrompt` (`prompts.go:117`) | custom agent | appended to template end | `<agent_instructions>` block, body rendered as **data**, never template-parsed |
| `<mcp-instructions>` | MCP `InitializeResult().Instructions` (`agent.go:1014-1022`) | any connected server supplies instructions | appended after the template | concatenated with `\n\n` between servers, wrapped once |

Nondeterministic fields: date, git status/commits, working directory, skill
`location` paths, and MCP instructions. Everything else is deterministic given
config, skills and the filesystem.

Semantic vs incidental: the section *contents* above are semantic. Incidental
formatting that must still be preserved for byte parity includes the `yes`/` no `
whitespace difference between `coder.md.tpl`'s `<env>` and `task.md.tpl`'s — a
design that "normalises whitespace" would silently claim parity it does not have.

### N.5 The Rust provider request, traced to the wire

- `ProviderRequest` (`provider.rs:283-295`): workspace/session/run ids, `prompt:
  String`, `messages: Vec<proto::Message>`, `attachments`, `tools:
  Vec<ToolDef>`, `provider_defined_tools` (empty in production).
- `Provider::stream` (`provider.rs:304-313`) is the only entry point; there is no
  system field, no cache-control field, and no notion of instruction sections.
- Composition happens at `supervisor.rs:6196-6252`: `model_context` =
  `host_context_prompt` (`:9959`) + `notes_prompt` (`:9948`), then
  `effective_prompt = model_context + agent_instructions_block + prompt`; the
  per-step prefix is spliced into the same string by `system_with_prefix`
  (`:8196`) for title/summary only.
- Adapters drop system turns: `anthropic_provider.rs:1264-1282` asserts it in a
  test (`build_messages_keeps_text_turns_and_appends_prompt`, transcript system
  message absent from the expected array), `openai_provider.rs:712-728` the same,
  `responses_provider.rs:255-262` and `google_provider.rs:838-844` state it in
  prose. Anthropic therefore never sends a `system` parameter; Google never sends
  `systemInstruction`; OpenAI never sends a leading system message.
- `proto::TextContent` (`proto.rs:964-968`) has `text` and `hidden` but no
  `context` field, so Go's separate "context ahead of the prompt"
  (`internal/message/content.go:81-84`, rendered at `:677`) is flattened into the
  prompt string in Rust.
- Tools: `ToolDef` list is built per step, with no provider-options/cache marker.

### N.6 Divergence inventory

| id | divergence | severity | evidence |
| --- | --- | --- | --- |
| D1 | no base instructions at all (coder/task/plan/initialize scaffolds absent) | blocking | `supervisor.rs:6238-6242` states it; 0 hits for template text in `supervisor/src` |
| D2 | no system channel in the provider boundary; system content folded into the user prompt | blocking | `provider.rs:283-295`, adapter drops |
| D3 | no `<env>` metadata (working dir, platform, date, git snapshot) | high | absent from `model_context` |
| D4 | no project/user context files | high | `context_paths` present in config handling (`config_enrich.rs:489` region) but no injection |
| D5 | no `<available_skills>` block | high | 0 hits |
| D6 | no `<mcp-instructions>` | medium | 0 hits |
| D7 | custom-agent body placed in the user prompt instead of the system prompt | medium | `supervisor.rs:6244-6252` |
| D8 | no todo `<system_reminder>` user turn for top-level runs | medium | `agent.go:1921-1928` vs absent |
| D9 | no cache-control breakpoints on system message / last messages / last tool | medium | 0 `cache_control` hits |
| D10 | no tool-result adjacency reordering or orphan/duplicate suppression at request time | medium | `agent.go:1929-2003` |
| D11 | no tool-name advertisement for plan mode | low | `plan.md.tpl` `.ToolNames` |
| D12 | `hidden` user text and `context` are conflated at storage time | low | `proto.rs:964` |

### N.7 Architectural ownership evaluation

Criteria scored against repository evidence, not preference:

| criterion | A. app shell | B. supervisor as one function | C. orchestration layer | D. dedicated prompt component |
| --- | --- | --- | --- | --- |
| access to workspace/skills/DB/git | poor — the shell would need registry, skills store, DB and git reads over the wire or duplicated | good | good | good, via explicit context source |
| separation of responsibilities | good for the shell, bad for the supervisor | **poor** — this is the current failure: one `effective_prompt` string at `supervisor.rs:6252` | medium | good (5 named stages) |
| testability | poor (needs a live supervisor) | poor | medium | good (pure composer) |
| reusability (title/summary/subagent) | duplicated per client | ad hoc | medium | good |
| subagent support | needs a round trip per child | tangled with run loop | medium | good (`AgentPromptPolicy`) |
| provider independence | good | good | good | good (sections, not strings) |
| future agent types | client-side churn | code edits in the run loop | medium | policy + template registration |
| lifecycle/session | natural (has session state) | natural | natural | needs inputs passed in, which is the point |
| coupling to app services | high | high | high | low |
| fit with existing crate | new crate or client crate | none | fits | fits (`supervisor/src/prompt/` beside `skills.rs`, `agents.rs`) |
| migration complexity | high (new boundary in the Go TUI first) | low but forecloses D2 | medium | medium, phaseable |
| duplicate-logic risk | **high** (Go shell + Rust supervisor both building prompts) | low | medium | low |

**Recommendation: D.** Two facts decide it. First, the supervisor already holds
everything composition needs — `registry.with_db` for skill overrides, `skills.rs`
for discovery, `git.rs` for branch/status, `config_snapshot_value` for
`options.prompts` — while the app shell today is the Go TUI, which is explicitly
deferred. Second, the current defect *is* model B: one function string-concatenates
context, instructions and the prompt, which is why D1–D7 could all hide in one
place. Model D splits that concatenation into stages that can be tested
separately.

Rejections: **A** would require the deferred TUI to own the contract, inverting
the migration; **B** is the status quo with a fix bolted on; **C** overlaps D but
names the wrong boundary — the run loop should not know template internals, and
"immediately before dispatch" is exactly where the fold-in happens today.

The five stages the design keeps apart: **context collection** (`PromptContext`,
gathered from registry/DB/fs/git), **composition** (`PromptComposer`: sections +
ordering + formatting, pure), **agent instruction policy** (`AgentPromptPolicy`:
which template, which sections, can-write, tool names), **provider request
adaptation** (`PromptAdapter`: canonical sections → a provider's native system
representation), **transport** (unchanged adapters/serialisation).

### N.8 Proposed Rust interfaces (**proposal**)

```rust
// Context collection: the only part that touches the outside world.
pub struct PromptContext {
    pub working_dir: PathBuf,
    pub platform: String,
    pub date: String,              // "1/2/2006" equivalent, injected clock
    pub is_git_repo: bool,
    pub git: Option<GitSnapshot>,  // branch, status lines (<=20), last 3 commits
    pub project_context: Vec<ContextFile>,
    pub user_context: Vec<ContextFile>,
    pub skills: Vec<SkillSummary>, // name, description, location, builtin
    pub host_context: proto::HostContext,
    pub notes: Vec<String>,
    pub mcp_instructions: Vec<String>,
}
pub trait PromptContextSource {
    fn collect(&self, ws: &str, session: &str, clock: &dyn Clock) -> Result<PromptContext, PromptError>;
}

// Composition: pure, no IO, no config lookups.
pub enum SectionRole { System, User }
pub struct PromptSection {
    pub name: &'static str,        // "scaffold", "env", "skills", "agent_instructions", …
    pub role: SectionRole,
    pub body: String,
    pub cacheable: bool,           // Go marks the last system message
}
pub struct CanonicalPrompt {
    pub sections: Vec<PromptSection>, // ordered; never a map
    pub tools: Vec<ToolDef>,
}
pub trait PromptComposer {
    fn compose(&self, policy: &dyn AgentPromptPolicy, ctx: &PromptContext) -> CanonicalPrompt;
}

// Agent policy: identity, template, section set, write/tool advertisement.
pub trait AgentPromptPolicy {
    fn id(&self) -> &str;                       // "coder", "plan", "task", custom id
    fn template(&self) -> PromptTemplate;       // embedded text, overridable by options.prompts
    fn can_write(&self) -> bool;
    fn tool_names(&self) -> &[String];
    fn inherits_parent_scaffold(&self) -> bool; // false for subagents (Go G4-G6)
    fn wants_todo_reminder(&self) -> bool;      // Go: !is_subagent
}

// Provider adaptation: canonical sections -> native shape.
pub trait PromptAdapter {
    fn adapt(&self, prompt: &CanonicalPrompt) -> AdaptedPrompt;
}
pub struct AdaptedPrompt {
    pub system: Vec<SystemBlock>,   // ordered; empty only when the policy emits none
    pub messages: Vec<WireMessage>,
    pub tools: Vec<WireTool>,
}
```

`ProviderRequest` gains `system: Vec<PromptSection>` (ordered, allowed to be
multiple). It must **not** be a single `Option<String>`: Go sends prefix and
scaffold separately, Anthropic merges them into `system` blocks, Google into
`systemInstruction`, and cache markers attach to the *last* system message —
all of which a single string cannot express.

Roles: system messages are modelled explicitly; `developer` messages are **not**
adopted (Go never emits one, so introducing the role would be a new divergence);
user-visible instructions stay user messages; tool messages keep their own role.
`hidden` remains a persistence flag, not a role.

Per-adapter mapping (**to be confirmed against `internal/agent/liteprovider/*`
during P1**): Anthropic Messages → top-level `system` (string or block array,
matching `internal/agent/liteprovider/anthropic/request.go:235-290`); Google/Vertex
→ `systemInstruction` (`google/request.go:16`, `:234`, with the Gemma special
case at `:152`); OpenAI chat → leading `{"role":"system"}` messages
(`openai/chat_prompt.go:20`); OpenAI Responses → `instructions`
(`openai/responses_prompt.go`); Bedrock Anthropic → the Anthropic-shaped `system`
field. Rust must reproduce the same target shape per adapter, and the prompt
differential must capture at the HTTP body so the shape is compared, not assumed.

### N.9 Subagent inheritance and isolation (**proposal**, from Go G4–G6)

Inherited: nothing of the parent's rendered prompt. Rebuilt per child: scaffold
(`task.md.tpl` for read/write variants, the agent's own base prompt for custom
subagents), `<env>` (working dir, git-repo flag, platform, date), skills XML
(discovered with the same config filters plus repo overrides), `can_write`
sentence, agent instructions body.

Withheld: the parent's `<system_reminder>`, tool-name advertisement (task template
does not reference it), and the parent's conversation — the child gets only the
brief as its user turn. `plan.md.tpl` advertising `ToolNames` is a top-level
policy, not inherited by children.

Isolation rules to test: child `working_dir` comes from the child's session
directory, not the parent's; skill toggle overrides are read per workspace at
build time (`skillToggleKey` in Go), so a child built after a toggle sees the new
set; two concurrent children with different `can_write` must not share a cached
prompt string. Rust must therefore key any prompt cache by (agent id, workspace,
toggle fingerprint, can_write) or not cache at all.

### N.10 Differential testing design

The failure this must catch is *silent absence*, so the harness compares the
final outbound HTTP body, per section, by name, in order.

**Capture points.** Rust: the existing mock-provider harness already records
requests — `tests/provider_http.rs` has `Captured` and `spawn_mock`/`spawn_mock_n`
(`:405` and call sites) and asserts on captured headers. Go: `httptest` servers
are the established pattern (`internal/agent/parity/*_test.go`,
`internal/agent/liteprovider/*/…`) and `internal/agent/agenttest.NewCoordinator`
builds a real coordinator without `app.App`, so a scenario can drive the real
`Run` path with a recording loopback provider. Both sides therefore capture at
the same layer: the HTTP request, not an internal string.

**Canonical artifact.** One JSON document per scenario:

```
{ "scenario": "top_level_basic",
  "system": [ {"index":0,"name":"prefix|scaffold","body":"…"} ],
  "tools": [ {"index":0,"name":"read","description_sha256":"…"} ],
  "messages": [ {"index":0,"role":"user","parts":[{"type":"text","text":"…"}]} ],
  "normalized": ["workdir","date","git_status","ids"] }
```

Sections are a **list**, never a set, and carry their name so a missing section is
reported as `missing section: skills` rather than as a byte diff at offset 0.

**Comparison rules.**

| class | treatment |
| --- | --- |
| byte-level | every section body, every message text, tool descriptions and order — compared with `==`, first divergence reported with offset and 80-byte context on both sides |
| structural | message count, roles, part types, section count and order — compared as sequences |
| semantic | asserted separately by named invariants (e.g. "the plan prompt states the tools it was given") so a byte-identical-but-wrong prompt still fails |
| nondeterministic | substituted with the token **and recorded** in `normalized`, so the reader sees what was removed: absolute temp dir → `<workdir>`, date → `<date>`, git branch/status/commits → `<git_status>` (line count preserved), UUIDs → `<id:N>` by first appearance, model/provider ids → `<model>`, request ids → `<request_id>`, token counts → `<usage>` |
| intentional divergence | must carry an id in a `KNOWN_PROMPT_DIVERGENCES` table with the ledger section that authorised it; an entry that matches nothing fails, mirroring `parity_run.rs`'s rule |

Explicitly forbidden by this design: dropping whole system messages before
comparison, comparing only suffix/prefix, sorting sections, collapsing whitespace,
or ignoring a section because it is "metadata". Metadata differences are
substituted, not deleted — `<date>` still has to appear where Go put it.

**Scenario matrix** (each run twice: Go capture, Rust capture; both artifacts
committed):

| # | scenario | exercises | required sections |
| --- | --- | --- | --- |
| S1 | basic user request, no tools | scaffold, env, order | scaffold, env |
| S2 | tool-enabled turn | tool defs, ordering, cache marker | tools, scaffold |
| S3 | in a git repo with dirty status | git snapshot, line cap | env, git |
| S4 | not a git repo | `IsGitRepo: no` | env |
| S5 | skills enabled | skills XML | skills |
| S6 | skills disabled by config | filtering | skills(empty) |
| S7 | repo-scoped enable/disable override | override precedence | skills |
| S8 | project context paths (file and dir) | context files, dedupe | project_context |
| S9 | global user context | `user_preferences` | user_context |
| S10 | no optional context at all | absent sections stay absent | scaffold, env only |
| S11 | empty context file set | empty vs missing distinction | — |
| S12 | read subagent | task scaffold, no todo reminder | task, env |
| S13 | write subagent | `can_write` sentence | task, env |
| S14 | custom agent + body | `<agent_instructions>` placement | scaffold, agent_instructions |
| S15 | plan mode | tool-name advertisement | plan, capabilities |
| S16 | initialize run | initialize template | initialize |
| S17 | title and summary runs | prefix splicing, `/no_think` | title/summary |
| S18 | session resume / continuation turn | transcript shape, tool-result adjacency | messages |
| S19 | retry after 429 | request bytes identical across attempts | all |
| S20 | provider-specific adaptation (anthropic, google, openai chat, responses, bedrock) | native system shape | all + adapter |

**Failures and CI.** A scenario is a Go test that writes its artifact and a Rust
test that reads it, compares, and on mismatch prints the section-level diff and
exits non-zero. Regeneration is a separate target; a `--check` mode fails when a
committed artifact differs from a fresh capture, so Go-side changes cannot land
without a fixture diff. New scenarios are added by adding a row, not by editing
the comparator. An empty or absent `system` array on the Rust side fails every
top-level scenario by construction — which is the property Stage M showed is
missing today.

### N.11 Migration plan (**proposal**, no phase started)

| phase | objective | likely files | tests | acceptance | rollback |
| --- | --- | --- | --- | --- | --- |
| P0 | capture harness only (Go + Rust), scenarios S1/S10/S12 | new Go test file + `internal/agent/agenttest` reuse; new `supervisor/tests/prompt_parity.rs` | the harness itself; Rust side expected-red for D1 | artifacts committed; failures name the missing section | delete the harness; no production change |
| P1 | system channel in the provider boundary; adapters map it; **no behaviour change** (empty sections) | `provider.rs`, `*_provider.rs`, `proto.rs` | existing `provider_http.rs` + adapter unit tests | byte-identical requests to today for every existing suite | revert the trait field |
| P2 | composer + context source behind a flag (default off) | new `supervisor/src/prompt/` module; `config_schema.rs` for the flag | S1–S11 for the composer in isolation | composer reproduces Go bytes for S1–S11 with a stubbed clock | flag off |
| P3 | enable for top-level runs; add `<mcp-instructions>` | `supervisor.rs` run path, `mcp.rs` | S1–S11, S15–S17, S19, S20 | full top-level parity; frames unchanged (`parity_run`, `parity_sse` stay green) | flag off restores today's behaviour |
| P4 | subagent policies (task/plan/custom) + isolation tests | `subagent.rs`, `prompt/` policies | S12–S14 | child prompts match Go; no parent leak | flag off |
| P5 | message-level contract: todo reminder, tool-result adjacency, cache markers, `context` field | `supervisor.rs`, `proto.rs` | S18, plus adjacency unit tests | transcript-level artifacts equal | revert per-item |
| P6 | remove the folded string path, document the final contract | `supervisor.rs` | full suite | no dead code, ledger contract frozen | tag before removal |

Order matters: P1 is representation-only so it cannot break behaviour, P2 is
inert until P3 flips it, and P5 is last because it changes the *transcript* rather
than the instructions and therefore touches persistence.

### N.12 Acceptance criteria for declaring prompt parity

1. Every Go path G1–G12 has a scenario in S1–S20 and a Rust policy that names it.
2. For each scenario, the captured Go and Rust **final request bodies** are equal
   after the named substitutions only.
3. A missing section fails with its name; a reordered section fails with both
   orders; a whitespace difference fails as a byte diff.
4. Every adapter (anthropic, google, openai chat, openai responses, bedrock,
   vercel/openrouter if they shape system content differently) is captured at
   least once, so adaptation is proven per provider rather than inferred.
5. Every intentional divergence has an id, a ledger reference and a matching rule.
6. The existing suites (`parity_run`, `parity_sse`, `parity_http`, `e2e_wire`,
   `provider_http`) remain green, unchanged.
7. No claim of prompt parity is made from a Rust-only suite — the artifacts are
   two-sided by construction, and a missing Go artifact is a build failure, not a
   skip.

### N.13 Independent design reviews (read-only)

Three passes, each re-reading the draft against the source rather than against
intent. Findings are recorded whether or not they were resolved; a finding that
needed a design change says so, and the changed text is marked in N.4/N.10.

**Correctness review.**

| id | finding | severity | resolution |
| --- | --- | --- | --- |
| R1-F1 | The `<mcp-instructions>` block is appended unconditionally inside `run()` (`agent.go:1014-1022`), so it applies to **subagent runs too**, not just top-level ones. The section table implied otherwise by leaving the subagent column blank. | medium | resolved — N.4 now states it applies to every run that has a connected server supplying instructions |
| R1-F2 | MCP instructions are sorted by server name on purpose, "so the system-prompt prefix is byte-identical across requests … any reordering invalidates the provider's prompt cache" (`agent.go:989-994`). A port that iterates a `HashMap` loses this silently and is only visible as cache misses and cost. | medium | resolved — added to N.4's MCP row and to P3's acceptance ("block is stable across two consecutive requests") |
| R1-F3 | `systemPrompt` and `systemPromptPrefix` are read per run from `csync.Value` (`agent.go:986-987`), so a skill-toggle refresh applies on the next run, not the next step. The design's "compose per dispatch" phrasing could be read as per step. | low | resolved — P3/P5 say "composed per run, refreshed when the toggle fingerprint changes" |
| R1-F4 | No prompt path was found beyond G1–G12. Checked: `cmd/run.go` (non-interactive CLI) reaches the same coordinator; retry re-uses the prepared request; session resume rebuilds messages but not instructions; the `herdr` integration consumes events, not prompts. | — | confirmed, no change |
| R1-F5 | The draft called `<system_reminder>` "for top-level runs"; the guard is `!a.isSubAgent` (`agent.go:1921`), which also excludes plan-mode children. Wording was imprecise. | low | resolved |

**Architecture review.**

| id | finding | severity | resolution |
| --- | --- | --- | --- |
| R2-F1 | `supervisor/src/prompt_service.rs` already exists (interactive prompt / pinentry service). A new `prompt` module risks a name collision in reading and in `use` lines. | medium | resolved — the design names `supervisor/src/prompt/` and explicitly does not touch or rename `prompt_service.rs` |
| R2-F2 | Adding a `system` field to `ProviderRequest` touches five construction sites (`provider.rs:283`, `supervisor.rs` ×2, `tests/provider_http.rs` ×2), so P1 is not purely additive. | low | resolved — P1's acceptance now names the blast radius |
| R2-F3 | Ownership D places composition in the supervisor, but the Go TUI still builds prompts during the transition, so both implementations can run against one workspace. The design has no protocol for "who owns the prompt for this run". | **high** | **open decision (O1)** — needs an explicit rule before P3: the supervisor owns prompting once a run is served by it, and the Go side must not build a competing system prompt for the same session |
| R2-F4 | Splitting the composer from the adapter is justified by evidence (Anthropic merges into `system`, Google into `systemInstruction`, OpenAI into role messages), so a single folded string cannot be adapted correctly for all three. | — | confirmed, no change |

**Testing review.**

| id | finding | severity | resolution |
| --- | --- | --- | --- |
| R3-F1 | The Go capture seam is **not proven**. `internal/agent/agenttest.NewCoordinator` documents that it clears allowed tools and passes nil services, and that it exists for the cancel-on-entry path. Driving a full scenario with skills, context files and messages may need more wiring than the package offers. | **high** | **open decision (O2)** — P0 must establish the seam before any parity claim; if the coordinator cannot be driven, capture at `prompt.Build` + `PrepareStep` is a *weaker* artifact and must be labelled as such, not presented as final-request parity |
| R3-F2 | Byte-comparing whole HTTP bodies would fail for incidental reasons: JSON object key order differs between Go struct marshalling and serde field order. | **high** | resolved — N.10 now separates envelope (structural compare of parsed JSON: keys, shapes, ordering of arrays) from content (byte-exact equality of every instruction string) |
| R3-F3 | The mock in `tests/provider_http.rs` records `body` as `serde_json::Value` plus `raw_body` (`:32-39`), so non-JSON bodies are already handled; the design's artifact should carry both. | low | resolved — artifact includes raw bytes for non-JSON adapters |
| R3-F4 | S19 (retry) does not need new machinery: `parity_run.rs`'s `retry` mode already returns 429 then 200 and records both attempts. | low | resolved — noted as reuse |
| R3-F5 | The scenario matrix has no case for **two consecutive requests in one run** (step 1 and step 2), which is where a per-step fold differs from a per-run compose. | medium | resolved — added to S18 ("transcript shape and instruction stability across steps") |

No reviewer modified a file. R2-F3 and R3-F1 are blocking for *implementation*
stages, not for this design stage; they are carried forward as open decisions.

### N.14 Open decisions and known uncertainties

- **O1 (from R2-F3, blocks P3).** Which side owns prompt construction for a
  session during and after the transition, and how a double-build is prevented.
- **O2 (from R3-F1, blocks P1's usefulness).** Whether the Go final request can
  be captured end to end through `agenttest`; until it can, no prompt parity may
  be claimed.
- **O3. Cache-control markers** need a provider-options channel on `ToolDef` and
  on messages; the design assumes it can be added without changing adapter
  behaviour, which is unverified.
- **O4. `context` on `TextContent`.** Go stores host context separately and
  renders it at request time (`internal/message/content.go:81-84`); Rust
  concatenates. Adding the field changes persisted JSON, so it needs a migration
  decision before P5.
- **O5. Scope of immediate parity.** Whether title/summary/initialize parity is
  required now or after the top-level coder path; the design assumes coder first.
- **O6. Per-provider system shapes are unverified in Rust** — the Go mapping is
  cited from `liteprovider/*` (`anthropic/request.go:235-290`,
  `google/request.go:16,234`, `openai/chat_prompt.go:20`,
  `openai/responses_prompt.go`), but I did not confirm how Bedrock's Anthropic
  body or the Vercel/OpenRouter adapters place system content. S20 exists for
  this; until it runs, the adapter table is a proposal.
- **O7.** Whether the Go prompt's incidental formatting (for example the
  `yes`/` no ` difference between templates) must be preserved byte-for-byte in
  Rust. The design says yes; a future decision to normalise would be a
  deliberate divergence needing a ledger entry.

### N.15 Verification of this section

- Every Go path cited was read in place: `prompt.go`, `prompts.go`, all seven
  templates, `coordinator.go:271-330,600-640,660,711,751`,
  `agent_tool.go:100-180,255-300`, `agent.go:986-1025,1105-1180,1714-1780,
  1896-2010,2187-2201`, `internal/skills/skills.go:300-323`,
  `internal/message/content.go:81-84,677`.
- Every Rust path cited was read in place: `provider.rs:283-313`,
  `supervisor.rs:6196-6252,8155-8200,9948-9990`, `anthropic_provider.rs:1240-1295`,
  `openai_provider.rs:690-728`, `responses_provider.rs:250-262`,
  `google_provider.rs:825-844`, `proto.rs:964-968`, `workspace.rs:3437-3444`,
  `db.rs:755-790`, `server.rs:843,2548`.
- Absence claims were established by grep, not by assumption:
  `mcp-instructions` 0 hits in `supervisor/src`; `cache_control` 0;
  `system_reminder` only the directory-switch case; template scaffold strings 0.
- Only `docs/plans/rust-execution-supervisor.md` changed; the matrix and Stage M
  are unedited, and no production code, test, assertion, harness or CI file was
  touched.
- No runtime verification was performed: there is no Go or Rust toolchain in this
  sandbox, and this stage is design-only by instruction.

---

## Stage O — Prompt migration readiness investigation (2027-01-01, PR #133)

Investigation only. No production code, test, assertion, harness or CI file is
changed; this section is the deliverable. Facts, verified test behaviour,
recommendations and unresolved assumptions are labelled as such.

### O.1 Executive summary

**O1 is resolved, and the answer changes the shape of the migration.** The
default Linux product already runs agent execution in the Rust supervisor: client/
server mode is the off-Windows default (`internal/cmd/root.go:368-390`), the TUI is
a client that posts prompts (`internal/client/proto.go:512` `SendMessage`), and the
spawned server is the Rust supervisor by default (`internal/cmd/supervisor.go:46-72`,
`resolveSupervisorMode`). The wire message carries a prompt, attachments and a run
id — **no instructions** (`supervisor/src/server.rs:2618-2643`,
`proto::AgentMessage`). So the ownership boundary already exists: the executor
composes. Stage N's D1 gap is therefore not "someday, somewhere"; it is live in the
default path today, and the Go coordinator's prompt builder only runs in local mode
(Windows default, `CRUSH_CLIENT_SERVER=false`, or `CRUSH_SUPERVISOR=go`).

**O2 is not proven.** `agenttest.NewCoordinator` cannot drive a full prompt-building
run (it clears tools and passes nil services, by its own documentation), and no Go
toolchain exists in this sandbox, so the capture seam could not be exercised. The
smallest reliable path is identified — a test-only loopback provider behind the real
`agent.Coordinator.Run` with realistic services — but it is a **plan, not a result**.
No prompt parity may be claimed until it runs.

**Two corrections to earlier ledger claims**, both found by checking rather than
trusting: the watcher flake is **not** fixed (CI failed on a docs-only commit —
§O.2), and Stage N's "five-site" P1 blast radius is really **four** construction
sites (§O.7).

### O.2 Verified state

- Branch `arena/2621d6fa-crush`; PR #133 OPEN, MERGEABLE, head `d7e30fc`.
- HEAD on arrival was `6cc5096` in the branch ref with the tip's content in the
  worktree — the same snapshot artefact as Stage M. Re-verified before acting:
  **2036/2036 tracked files byte-identical to `origin/arena/2621d6fa-crush`**, no
  untracked file absent from the tip. Repaired with `git reset --mixed`; tree clean.
- No commits since Stage N (`git log --oneline d7e30fc..HEAD` empty).
- Stage M (line 2704), Stage N (line 3055) and the matrix (line 2450) read in full
  and left unedited.
- **CI on head `d7e30fc` is red, and that is a finding, not noise.** Supervisor run
  `53316382929` failed in `Cargo test`; build `53316382915`, lint `53316382916`,
  security `53316382924` passed. `d7e30fc` changes one markdown file, so the failure
  cannot be caused by content:

  ```
  workspace::tests::config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops
  panicked at supervisor/src/workspace.rs:4465:
  assertion `left == right` failed: invalid edit keeps last-good
    left: None    right: Some("v2")
  ```

  **Cause, established by code reading (not by re-running):** `std::fs::write`
  truncates then writes, and the watcher can sample the 0-byte intermediate state.
  `fingerprint_paths` includes length and content hash (`config_file.rs:279-301`), so
  the empty state is a *change*; `load_from_disk` then skips empty files
  (`config_file.rs:476` `if bytes.is_empty() { continue; }`) and returns a
  successful **empty** config, which `apply_config_reload` installs — dropping
  `marker`. The following tick sees `{broken`, reports `KeptLastGood`, and keeps the
  empty config. Go does the same on an empty file (`internal/config/load.go:1065`),
  so this is **not a parity defect**: it is a test that races a legitimate transient
  state, and the attempts-counter gate added earlier made the race *easier* to hit
  because it asserts immediately on the first observed tick. Recorded, not fixed —
  fixing it is a test change, which this stage forbids.
- Earlier ledger wording ("the watcher flake's cause", `b1166af`/`dcdc18d`) is
  therefore superseded: the env-mutex cause was real and was fixed, but it was a
  *different* flake from this one.

### O.3 O1 — prompt ownership during transition

**Go side, established.** The TUI does not assemble prompts: `internal/ui/model`
holds no prompt construction (its `prompt` hits are comments about the input line).
Assembly lives in the agent layer — `coordinator.go:271,287,324` build the coder,
plan and custom prompts once per agent, `prompts.go:104-118` wrap them, and
`sessionAgent.Run` consumes the result via `a.systemPrompt.Get()`
(`agent.go:986`). Services required for a complete prompt: config store
(`WorkingDir`, `Options.ContextPaths`/`GlobalContextPaths`/`DisabledSkills`/
`Prompts`/`InitializeAs`), the session service (repo-scoped skill toggles,
`coordinator.go:600-640`), skill discovery (`internal/skills`), the filesystem
(context files, `.git` probe), `git` (branch/status/log), MCP state
(`agent.go:988-1014`), and the model set (provider `system_prompt_prefix`,
`coordinator.go:711`). Dispatch is `agent.Coordinator.RunAccepted`
(`coordinator.go:66`), reached from `agent_dispatch.go:450`.

**Rust side, established.** Runs arrive at `POST /v1/workspaces/{id}/agent`
(`server.rs:2618`) as `proto::AgentMessage` — session id, prompt, run id,
attachments, host context — then `run_accepted` composes locally
(`supervisor.rs:6196-6252`). The registry, DB, `skills.rs`, `git.rs` and
`config_snapshot_value` are all reachable from the supervisor, so it *can* own
composition without a round trip.

**Decisive fact.** The default off-Windows mode is client/server
(`root.go:373-392`), the client is the Go TUI, and the server it spawns is the Rust
supervisor (`supervisor.go:46-72`; `resolveSupervisorMode` returns `"rust"` when
`CRUSH_SUPERVISOR` is unset off Windows). The wire carries no instructions, so in
that mode **Go never composes a prompt for a run the supervisor executes**. The Go
composer runs only in local mode.

| criterion | A. Go owns composition | B. Rust owns it | C. explicit handoff at the execution boundary |
| --- | --- | --- | --- |
| compatibility with the Go TUI | needs an instruction payload on the wire — a protocol change | already true in default mode | already true; no protocol change |
| compatibility with current supervisor | new field every client must fill | today's shape, today's defect | today's shape |
| duplicate-instruction risk | high (two composers, one wire) | none if enforced | none if the executor always composes |
| session/continuation | context must be shipped per request | already has session state | as B |
| subagent behaviour | children spawned by the executor, prompts by the client — incoherent | executor-owned | executor-owned |
| context ownership | split | single | single |
| migration complexity | high (protocol + every client) | low (server-side work only) | low |
| rollback | — | `CRUSH_SUPERVISOR=go` already exists | same flag |
| removing Go prompt deps later | blocked | natural | natural |

**Recommendation: model C.** Not because it is elegant but because it is what the
code already does: the handoff point is the **agent dispatch boundary**
(`POST /v1/workspaces/{id}/agent`, and its run-scoped follow-ups), and the executor
on the far side of that boundary is the sole composer. Model A is rejected (it
introduces a second authority and a protocol change); B is rejected only as a
*description* — it is the same thing as C minus the explicit boundary, and the
boundary is what makes the invariant testable.

**Handoff boundary, stated precisely.** A run is owned by whoever executes it:
- client/server mode (default off Windows) → the supervisor executes, therefore the
  supervisor composes; the client sends prompt, attachments, host context.
- local mode (Windows default, `CRUSH_CLIENT_SERVER=false`, `CRUSH_SUPERVISOR=go`)
  → the Go process executes, therefore the Go coordinator composes.
- A run handed across the boundary is composed exactly once, on the executing side,
  at run start (not per step, except for the skill-toggle refresh, which Go also
  applies per run — `agent.go:986-987`).

**Invariant: every provider request has exactly one authoritative prompt composer,
and it is the executor of that run.** It is falsifiable by a test: capture the wire
body of an agent dispatch and assert it contains no instruction-bearing field; then
capture the provider request and assert the instructions came from the executor.
The first half is checkable today (the fields are session id, prompt, run id,
attachments, host context); the second half arrives with Gate 2/3.

**What this does not authorise:** no TUI migration, no protocol change, no new
instruction field on the wire. The Go coordinator stays as-is and remains the
reference implementation for differential capture.

### O.4 O2 — the Go capture seam

**The seam examined.** `internal/agent/agenttest/coordinator.go` builds a real
`agent.Coordinator` through the production constructor, but its own doc says why it
is narrow: it clears the coder agent's allowed tools "to keep tool construction
cheap and free of subagent wiring", passes nil for history, filetracker, LSP,
notify, runComplete and skills, and exists to exercise the cancel-on-entry path.
Its model resolves offline and "no request is ever issued". So it **cannot** be the
capture seam as written: no tools, no skills, no context files, no MCP, no request.

**Dependencies a complete prompt actually needs** (traced through `prompt.Build` →
`promptData` → `availableSkills`, and `Run` → `PrepareStep`): config store with
`Options.ContextPaths`, `GlobalContextPaths`, `DisabledSkills`, `Prompts`,
`InitializeAs`; session service for repo toggles; `skills.Discover`/`DiscoverBuiltin`
with skills paths on disk; filesystem for context files and `.git`; `gitutil` and
`git status --short`/`log`; MCP states with a connected client; a tool registry with
real names; the model set with `system_prompt_prefix`; and the message/session
stores for the transcript side (S18).

| approach | real prompt path? | tools/skills realistic? | MCP? | subagents? | genuine serialisation? | cost |
| --- | --- | --- | --- | --- | --- | --- |
| A. extend `agenttest` | yes, if services are wired | yes, if the coder's tools are restored | yes, if MCP states are injected | yes | yes | medium |
| B. test-only transport injection | yes | yes | yes | yes | yes | low |
| C. separate integration harness | yes | yes | yes | yes | yes | high (duplicates wiring) |
| D. capture at the provider boundary | yes | yes | yes | yes | **yes, if the seam is inside the adapter's send path** | low |

**Chosen: B on top of A** — restore realistic services and tools in the harness (A),
and point the provider's base URL at a loopback HTTP server (B), which is exactly
how `supervisor/tests/parity_run.rs` and `provider_http.rs` capture the Rust side.
This captures the *final serialised request* because the adapter still serialises
and still calls `net/http`; nothing about prompt construction is bypassed.
Rejected: C duplicates the wiring the coordinator already has; D (instrumenting the
adapter's send path) would require production changes and would test a shim rather
than the real client.

**Status: unproven.** I could not execute it: `go` is not installed in this sandbox
(`bash: go: command not found`), so no Go test can be run here, and the stage
forbids adding one. What would prove it, precisely:
1. a Go test that builds the coordinator with real `session.Service`, `message.Service`,
   `history.Service`, `filetracker.Service` and a skills directory on disk;
2. a config whose provider `base_url` is `http://127.0.0.1:<port>/v1`;
3. one `RunAccepted` with a prompt, capturing the request body at the server;
4. assertions that the captured body contains the coder scaffold, `<env>`, the
   skills block, and the provider `system_prompt_prefix` as a **separate** system
   message;
5. the same for one subagent dispatch and one MCP-connected dispatch.
Until 1–5 run green in CI, Gate 2 is open and no prompt parity may be claimed.

### O.5 Validation of the S1–S20 scenario matrix

Each row re-checked against the code. "Rust path" means an execution path that
exists today; "blocked" means the scenario cannot run Rust-side until a gap is
closed, which is a finding rather than a reason to shrink the matrix.

| # | Go path | Rust path today | verdict |
| --- | --- | --- | --- |
| S1 | G1 coder run (`coordinator.go:271`) | `run_accepted` (`supervisor.rs:6196-6252`) | keep |
| S2 | G12 tool defs + `PrepareStep` filtering (`agent.go:1105-1121`) | per-step `tools` (`provider.rs:283-295`) | keep; needs a tool registry fixture |
| S3 | G1 + `getGitStatus` (`prompt.go:376`) | absent | keep; fixture must pin branch name, one dirty file, commit count |
| S4 | G1 not a repo | absent | keep |
| S5 | G1 + `ToPromptXML` (`skills.go:300-323`) | absent | keep |
| S6 | `Options.DisabledSkills` filter (`prompt.go:261-320`) | absent | keep |
| S7 | repo toggles via `sessions.SkillsDisabled/Enabled` (`coordinator.go:600-640`) | absent | keep; needs DB rows in both harnesses |
| S8 | `Options.ContextPaths`, file **and** directory (`processContextPath`) | absent | keep; walk order must be sorted on both sides (`filepath.WalkDir` is lexical) |
| S9 | `Options.GlobalContextPaths` | absent | keep |
| S10 | no optional context | today's behaviour | keep |
| S11 | — | — | **revise**: "empty context file set" duplicates S10. Replace with "context path configured but the file is missing" — a distinct behaviour (silently empty, `prompt.go:206-215`) |
| S12 | G4 task subagent | absent | keep; blocked on subagent capture (O.4 item 5) |
| S13 | G5 write subagent | absent | keep; same block |
| S14 | G3 custom agent body (`prompts.go:115-118`) | partial: `<agent_instructions>` rides the user prompt (`supervisor.rs:6244-6252`) | keep — it can run today and will fail, which is the point |
| S15 | G2 plan agent (`coordinator.go:287`) | **no plan-agent execution path**: `main_agent: "coder"` (`supervisor.rs:319`), no mode selection | **blocked** — becomes a finding (F-O1): plan mode is not reachable in the supervisor at all, so "prompt parity for plan mode" is not the missing piece; the mode is |
| S16 | G7 initialize (`prompts.go:140`) | `initialize_prompt` exists (`workspace.rs:3621`) with `INITIALIZE_PROMPT` + `render_initialize_prompt` | keep — first scenario that can pass on both sides; text comparison is meaningful today |
| S17 | G8/G9 title and summary (`agent.go:2187`, `:1748`) | `prompt_template` + `system_with_prefix` (`supervisor.rs:4853`, `:4988`) | keep; the only place Rust already has a system-prompt-shaped idea |
| S18 | `preparePrompt` + continuation | transcript assembly | **split**: S18a resume (transcript shape, no instruction change), S18b two consecutive steps (instruction stability, per-run vs per-step) |
| S19 | retry (`agent.go` retry path) | retry in `retry.rs`; `parity_run` already has a `retry` mode | keep; reuse the existing mock mode |
| S20 | adapter mapping | adapters drop system turns | keep, but **expand per adapter**: S20a Anthropic, S20b Bedrock-Anthropic, S20c Google/Vertex (incl. the Gemma branch, `google/request.go:152`), S20d OpenAI chat, S20e Responses, S20f OpenAI-compatible (OpenRouter/Vercel/Azure/Copilot via `openaicompat/hooks.go:338`) |

**Gaps the matrix did not cover** (added, not merged away):

| new | what it protects | why it was missing |
| --- | --- | --- |
| S21 | cache-control breakpoints: last system message, last two messages, last tool (`agent.go:1013-1022`, `1153-1172`) | D9 was listed as a divergence but no scenario asserted it |
| S22 | todo `<system_reminder>` user turn (`agent.go:1921-1928`) | D8 same |
| S23 | tool-result adjacency, orphan and duplicate suppression (`agent.go:1929-2003`) | D10 same — this is message-level, and Stage N's matrix was instruction-heavy |
| S24 | `<mcp-instructions>` present, sorted by server name, stable across two requests (`agent.go:989-1022`) | the sort order is invisible to a single-request capture |
| S25 | mid-session skill toggle rebuild (G10, `coordinator.go:751`) | per-run recomposition was assumed, never tested |
| S26 | queued-prompt folding into a step (`agent.go:1131-1150`) | affects the transcript a provider sees, so it can change tokens and cache |

No scenario was removed. S11 was replaced by a sharper one; S18 and S20 were split
because their halves fail for different reasons.

### O.6 Provider-specific adaptation findings

| adapter | Go representation | Rust today | can carry the canonical prompt? |
| --- | --- | --- | --- |
| Anthropic Messages | system messages merged into the top-level `system` blocks (`liteprovider/anthropic/request.go:235-290`) | dropped (`anthropic_provider.rs:1264-1282`) | yes — `system` is native; multiple sections concatenate in order |
| Bedrock (Anthropic body) | same shape via the shared builder | dropped (`bedrock_provider.rs:2040` uses `build_messages(transcript, prompt)`) | yes |
| Google / Vertex | `systemInstruction` (`google/request.go:16,234`), with a Gemma-specific move at `:152` | dropped (`google_provider.rs:838-844`) | yes — `systemInstruction` is native; the Gemma branch must be reproduced |
| OpenAI chat | leading `{"role":"system"}` messages (`openai/chat_prompt.go:20`) | dropped (`openai_provider.rs:712-728`) | yes |
| OpenAI Responses | system text collected separately (`responses_prompt.go:37-45`, warns on non-text parts) | dropped (`responses_provider.rs:255-262`) | yes — but the warning behaviour is observable and must match |
| OpenAI-compatible (OpenRouter, Vercel, Azure, Copilot) | shared hooks handle the system role (`openaicompat/hooks.go:338`) | dropped (same builders) | yes |

Conclusion: **no adapter is structurally unable to carry the contract.** The
canonical representation must therefore be provider-neutral *ordered sections*, and
each adapter maps them into its native field — which is what Stage N proposed and
this investigation confirms. Two provider-specific details must be preserved rather
than abstracted away: Responses' warning on non-text system parts, and Google's
Gemma relocation of system instructions.

Cache-control metadata is a separate concern: Go attaches provider options to the
last system message, the last two messages and the last tool
(`agent.go:1013-1022`, `1153-1172`); only Anthropic/Bedrock and Google act on it.
Rust has no such field anywhere, so the canonical prompt needs an optional
`cache: bool` marker per section and a provider-options channel on tools — a
proposal, and O3 from Stage N remains open until an adapter is shown to ignore
versus honour it.

### O.7 P1 blast radius — corrected

Stage N said five sites. The actual construction sites are **four**, one of which is
the definition:

| site | responsibility | change needed | regression risk |
| --- | --- | --- | --- |
| `provider.rs:283` | `ProviderRequest` definition | add `system: Vec<PromptSection>` (or equivalent) | every constructor breaks at compile time — which is the point |
| `supervisor.rs:4602` | title/summary/general request construction | populate the field from the composer; today splices via `system_with_prefix` (`:8196`) | summary/title artefacts (`parity_sse`, `e2e_wire`) |
| `supervisor.rs:6561` | step request construction for a run | populate per run | **highest**: this is the production path; a mistake changes every model call |
| `tests/provider_http.rs:342` (`request()`) | test helper building a request | add the new field | test-only; 9 further mentions are typed parameters (`:351,362,372,384,395,2906,3937`) that need no change |

Dependency graph: the definition gates the two production sites, which gate every
adapter (`anthropic_provider.rs`, `bedrock_provider.rs`, `google_provider.rs`,
`openai_provider.rs`, `responses_provider.rs`) and the test helper. Smallest
sequence that preserves working behaviour: (1) add the field with a `Default`/empty
value and make every adapter ignore it → the tree compiles and all suites stay
byte-identical; (2) teach adapters to emit it; (3) start populating it at one
production site at a time, test-site last. That order is what makes P1 additive
rather than a rewrite.

### O.8 Architecture validation

The five-way split survives contact with the evidence, with five adjustments:

1. **`PromptContextSource` must be able to read the session**, not just the
   workspace: repo skill toggles live in the DB per session
   (`coordinator.go:600-640`).
2. **Composition must be per run, not per step**, except where Go itself rebuilds
   (skill toggle refresh, G10). That matches `agent.go:986-987` reading the value
   at run start.
3. **Ordering must be explicit and stable**: MCP instructions sorted by server name
   (`agent.go:989-994`) is a cache requirement, not incidental tidiness.
4. **Sections need provenance**, not just a name, so a diff says
   `section[3]=skills (source: Options.SkillsPaths)` — this is what makes the
   differential legible and makes "missing section" unambiguous.
5. **`AgentPromptPolicy` needs a plan-mode identity that the supervisor can select**;
   today there is no such selection (`supervisor.rs:319`), so the policy type would
   have an implementor with no caller. That is a design smell to record, not to
   paper over: either the mode is migrated or the policy is flagged unreachable.

No developer role is introduced: the evidence shows four provider shapes and no
place where Go emits a developer/instruction role, so adding one would create a
divergence the differential would then have to whitelist.

### O.9 Implementation readiness gates

| gate | objective pass/fail | status |
| --- | --- | --- |
| **1 Ownership** | a test captures an agent-dispatch request body and asserts it carries no instruction field; the ledger records the executor-composes rule; the local-mode path is documented as the reference | **not passed** — the rule is recorded here, but no executable test exists |
| **2 Go reference capture** | a Go test runs `RunAccepted` against a loopback provider and captures a body containing the coder scaffold, `<env>`, the skills block and a separate prefix system message; repeated for a subagent and an MCP-connected run | **not passed** — O2 unproven, and no Go toolchain in this sandbox |
| **3 Rust capture** | a Rust test captures the final provider body for the same scenarios, and a deliberately removed section fails it | **partially demonstrated** — `tests/provider_http.rs` captures bodies today (`Captured` at `:32-39`), but no scenario asserts on instructions |
| **4 Differential coverage** | S1–S26 (as revised) run on both sides; named sections asserted; ordering and cache markers compared; substitution list is explicit and printed | **not passed** — depends on Gates 2 and 3 |
| **5 Architecture** | the five stages are separable, adapters carry sections, subagent policy is explicit and reachable, phases are reversible | **not passed** — two blocking review findings remain open (O.11) |

A gate is passed only when its executable artefact exists and runs. Documentation
does not pass a gate, including this document.

### O.10 Phased implementation plan (not started)

| phase | objective | dependencies | likely files | tests | exit condition |
| --- | --- | --- | --- | --- | --- |
| P0a | prove the Go seam: a Go test that captures a real provider body | none | new Go test beside `internal/agent/agenttest`; loopback provider | capture assertions above | Gate 1 + Gate 2 |
| P0b | Freeze fixtures: run P0a for S1–S10, S16, S19 and commit artefacts | P0a | `internal/agent/parity/testdata/prompt/` | two-sided artifact presence | Gate 4 scaffolding |
| P1 | additive system channel; adapters can emit it; nothing populates it | none | `provider.rs`, five adapters, `provider_http.rs:342` | existing suites byte-identical | Gate 3 |
| P2 | composer + context source behind a flag, default off | P1 | new `supervisor/src/prompt/`; `config_schema.rs` flag | composer unit tests vs fixtures | composer matches Go bytes for stub context |
| P3 | enable for top-level runs | P0b, P2 | `supervisor.rs:6561` | S1–S10, S16, S19, S20*, S21–S22 | Gate 4 for top-level |
| P4 | subagents (S12–S14) and plan mode decision (F-O1) | P3 | `subagent.rs`, policies | S12–S15 | Gate 4 for children |
| P5 | message-level contract: reminder (S22), adjacency (S23), cache (S21), queued folding (S26) | P3 | `supervisor.rs`, `proto.rs` | S18b, S21–S23, S26 | transcript artifacts equal |
| P6 | remove the folded string path; freeze the contract in the ledger | P5 | `supervisor.rs` | full suite | no dead code |

Rollback at every phase is the same lever the product already has:
`CRUSH_SUPERVISOR=go` returns execution to the Go implementation, which keeps the
Go composer and therefore the reference intact. P1's rollback is a revert; P2/P3's is
the flag; P5's is per-item because it touches persistence.

### O.11 Independent reviews (read-only)

**Correctness review.**

| id | finding | severity | evidence | resolution |
| --- | --- | --- | --- | --- |
| C1 | The claim "the Go composer only runs in local mode" needed proof, not inference: `ClientWorkspace` must actually dispatch agent runs over HTTP rather than reaching the in-process coordinator. | high | `internal/workspace/client_workspace.go:47` holds a `*client.Client`; `internal/client/proto.go:512` `SendMessage`; `supervisor/src/server.rs:2618-2643` accepts `proto::AgentMessage` | resolved — the client path is the dispatch; the in-process coordinator is reached only when the Go process is the server |
| C2 | O2's chosen approach leans on `agenttest`, whose documented purpose is the cancel-on-entry path. Concluding "extend it" without executing is close to claiming a seam that does not exist. | **blocking** | `internal/agent/agenttest/coordinator.go:17-35` | **open decision O-1**: Gate 2 stays closed until a Go run produces a captured body; if extending `agenttest` proves impossible, the fallback is a dedicated test harness (approach C) and the ledger must say the artifact is second-best |
| C3 | The flake statement had to distinguish *parity* from *test design*: Go skips empty config files too, so Rust is not diverging. | medium | `internal/config/load.go:1065` vs `config_file.rs:476` | resolved — §O.2 records it as a test race, not a parity bug |

**Architecture review.**

| id | finding | severity | evidence | resolution |
| --- | --- | --- | --- | --- |
| A1 | Model C is only meaningful if the boundary is testable; otherwise it collapses into B with better prose. | high | no test asserts the dispatch body lacks instructions | **open decision O-2**: Gate 1 requires that assertion; until then C is a recommendation |
| A2 | `AgentPromptPolicy` would carry a plan-mode implementor with no caller, because the supervisor has no plan-agent selection. | medium | `supervisor.rs:319` `main_agent: "coder"`; no mode selection anywhere | **open decision O-3** (finding F-O1): migrate the mode, or drop the policy variant until the mode exists; do not ship a dead implementor |
| A3 | Keeping composition inside the supervisor risks recoupling it to the run loop, which is how D1–D7 arose. | medium | `supervisor.rs:6196-6252` is exactly that coupling | resolved — P2 requires the composer to be a separate module with a pure signature and no `&self` on the supervisor |
| A4 | The Go reference must stay reachable after Rust passes parity, or the differential has nothing to compare against. | medium | `CRUSH_SUPERVISOR=go` opt-out (`supervisor.go:46-72`) | resolved — P6 keeps the opt-out and the Go tests; removing the Go implementation is explicitly out of scope |

**Testing review.**

| id | finding | severity | evidence | resolution |
| --- | --- | --- | --- | --- |
| T1 | The matrix was instruction-heavy and would not have caught D8–D10 (reminder, adjacency, cache) — real behaviours that change what the model sees. | high | S21–S23 added | resolved — six scenarios added, none removed |
| T2 | Comparing a captured body byte-for-byte would fail on JSON key ordering, which is not a behavioural difference. | high | Go struct order vs serde field order | resolved — envelope compared structurally, instruction strings byte-exactly (carried over from Stage N's R3-F2) |
| T3 | S16 (initialize) is the only scenario that can go green on both sides today, so it is the natural first differential — but only if its text is compared, not merely its presence. | medium | `workspace.rs:3621` `initialize_prompt` vs `initialize.md.tpl` | resolved — S16 asserts byte equality of the rendered text, including `initialize_as` substitution |
| T4 | A scenario that cannot run Rust-side (S15) must not be deleted or silently marked "deferred", or the matrix shrinks to what is convenient. | medium | F-O1 | resolved — S15 stays in the matrix, marked blocked with its cause |

No reviewer edited a file. Two blocking items (C2 → O-1, A1 → O-2) and one
product decision (A2 → O-3) remain open and are carried forward.

### O.12 Unresolved decisions

- **O-1 (blocks Gate 2).** Whether the Go capture seam can be built on
  `agenttest` at all. Needs an executed spike; this sandbox has no Go toolchain.
- **O-2 (blocks Gate 1).** An executable assertion that the dispatch body carries no
  instructions. Cheap to write, not yet written.
- **O-3 (blocks P4's plan-mode scenario).** Whether plan mode is in the supervisor's
  scope now; evidence is that it is not implemented at all (`supervisor.rs:319`),
  which is a larger gap than a prompt gap.
- **O-4.** Whether cache-control markers are in scope for parity, given they affect
  Cost and latency rather than output. They are Go behaviour, so this design keeps
  them; a decision to skip them must be recorded as an intentional divergence.
- **O-5.** Whether `initialize`/`title`/`summary` parity is required before the coder
  path. S16 could pass early, which would be the first honest "parity" statement this
  campaign can make — but only if it says "for the initialize prompt".
- **O-6.** The exact Responses adapter target (`instructions` field versus role-based
  input) is read only partially: `responses_prompt.go:37-45` collects system text
  separately and warns on non-text parts. S20e must confirm the field.

### O.13 Verification of this section

- Paths and line references checked in place: `root.go:373-392`,
  `supervisor.go:46-72,67-120`, `client_workspace.go:47`, `client/proto.go:512`,
  `coordinator.go:66,271,287,600-640,711,751`, `prompts.go:104-118,140`,
  `agent.go:986-987,989-994,1013-1022,1105-1121,1131-1150,1153-1172,1919-2003,2187`,
  `prompt.go:206-215,261-320,376`, `skills.go:300-323`,
  `agenttest/coordinator.go:17-35`; `server.rs:2618-2643`,
  `supervisor.rs:319,4602,6196-6252,6561,8155-8200`, `provider.rs:283-295`,
  `workspace.rs:3621-3651`, `config_file.rs:279-301,476`,
  `anthropic_provider.rs:1264-1282`, `bedrock_provider.rs:2040`,
  `google_provider.rs:838-844`, `openai_provider.rs:712-728`,
  `responses_provider.rs:255-262`, `tests/provider_http.rs:32-39,342`;
  Go adapters `liteprovider/anthropic/request.go:235-290`,
  `google/request.go:16,152,234`, `openai/chat_prompt.go:20`,
  `openai/responses_prompt.go:37-45`, `openaicompat/hooks.go:338`.
- Corrected in this stage against their earlier wording: the "five-site" P1 claim
  (four construction sites), and the claim that the watcher flake was fixed.
- Only `docs/plans/rust-execution-supervisor.md` changed. Matrix, Stage M and Stage N
  are unedited; no production code, test, assertion, harness or CI file was touched.
- No runtime or parity verification was performed. There is no Go or Rust toolchain
  in this sandbox; every executed-evidence claim above is a CI run id, and every
  behavioural claim is source reading.

---

## Stage P — Complete Go-to-Rust replacement: first implementation slice (2027-01-01)

Stage O ended with a documentation-only milestone. Stage P changes the mode:
this section records implementation, and the ledger's open questions are carried
as work items with owners and gates rather than prose.

### P.1 Verified starting state

- Branch `arena/2621d6fa-crush`, PR #133 OPEN. Stage O head `aee4899` verified
  present and its CI is green (supervisor `53329765363`, build, lint, security).
- On arrival the worktree reported **25 modified files and 14 untracked entries**
  while HEAD sat on `6cc5096`. That is the same stale-ref snapshot artefact as
  Stage M/O, not stray work: every one of the 2,036 tracked files was verified
  byte-identical to `origin/arena/2621d6fa-crush` (`aee4899`), and every
  untracked entry was a path present in that tree. Repaired with
  `git reset --mixed`; the tree came back clean with nothing lost.
- No local Go or Rust toolchain exists in this environment (`go`, `cargo`,
  `rustc` all absent; only node/npm are installed). CI is therefore the only
  compiler and the only test runner available, and every behavioural claim below
  cites a run id.

### P.2 Readiness decisions

| id | decision | evidence |
| --- | --- | --- |
| O-1 | **Open, not blocking Phase A's first slice.** Whether the Go capture can be built on `agenttest` is still unknown; it blocks the *differential*, not the provider-neutral representation. | Stage O O.4 |
| O-2 | **Resolved as a rule, open as a test.** The dispatch body is composed of `session_id`, `prompt`, `run_id`, `attachments`, host context (`server.rs:2618-2643`); the executable assertion is still owed. | Stage O O.3 |
| O-3 | **Not in supervisor scope yet.** There is no plan-agent execution path (`supervisor.rs:319` `main_agent: "coder"`), so a plan-mode prompt would have no caller. | Stage O O.5 row S15 |
| O-4 | **Preserved, not dropped.** Cache markers ride the new section model and are already emitted for Anthropic/Bedrock (`cache_control` on marked sections). | `tests/provider_http.rs` `anthropic_sends_structured_system_blocks_with_cache_control` |
| O-5 | **Yes, initialize is the first vertical slice** — it is the only prompt that already exists on both sides (`workspace.rs:3621` `initialize_prompt`, Go `initialize.md.tpl`). | Stage O O.4 |
| O-6 | **Still open.** The Responses adapter now has a single place to set it (`prompt::responses_instructions`), and the adapter test pins the current `instructions` placement so a change is visible rather than silent. | `responses_sends_structured_system_as_instructions` |
| watcher race | **Closed with a root cause.** Not a parity defect: `fs::write` truncates, an empty config file loads successfully (Go skips it too), so a tick that sampled the 0-byte window installed `{}` and the next tick kept it as last-good. The test now stages and renames. | commit `f869e0d` |

### P.3 What landed

**`f869e0d` — watcher test race.** Test-only. Stage-and-rename for the two edits
in `config_enrich_watch_reloads_valid_edit_keeps_last_good_and_stops`; the
attempts-counted wait and the `Some("v2")` assertion are unchanged. No sleep, no
relaxed assertion, no `--test-threads` workaround. Production behaviour is
untouched because it is Go-compatible.

**`993fc9e` — structured system sections on the provider request.** Phase A,
slice 1:

- new `supervisor/src/prompt.rs`: `InstructionRole` (system only), `PromptSection`
  (provenance `name`, `role`, verbatim `text`, `cache` flag), `SystemPrompt`
  (ordered sections, blank-drop, `render`, `cached_sections`) and one mapping per
  wire shape — `anthropic_system_blocks`, `openai_system_messages`,
  `google_system_instruction`, `responses_instructions`;
- `ProviderRequest::system` (`provider.rs:283-300`);
- adapters emit it natively: Anthropic and Bedrock top-level `system` blocks with
  cache markers, Google `systemInstruction`, OpenAI chat `role:"system"` messages
  prepended **after** the copilot initiator scan, Responses `instructions`;
- both production construction sites (`supervisor.rs:4602`, `:6564`) pass an
  empty prompt, so **every existing request is byte-identical** — the untouched
  assertions in `provider_http.rs` still compare full message arrays and pass.

Eight tests added: six unit tests in `prompt.rs` (ordering, blank-drop, cache,
each mapping, empty-emits-nothing) and four adapter tests that capture the real
serialized body over loopback HTTP and assert the field each provider receives.

### P.4 Verification

- `993fc9e`: supervisor **53335236884 success**, build **53335236887 success**,
  lint **53335236943 success**, security **53335236888 success**. CLA Assistant
  `startup_failure` is infrastructure, identical on every commit including
  docs-only ones, and is not a code signal.
- Clippy runs `-D warnings` in that job, so the new module is warning-clean.
- No differential claim is made: the Go capture seam is still unproven (O-1), so
  "the sections match Go" remains **unverified**. What is verified is that the
  channel is wired, provider-correct per adapter, and behaviour-neutral.

### P.5 Gates after this slice

| gate | before | now |
| --- | --- | --- |
| 1 ownership | not passed | not passed (rule recorded; assertion owed) |
| 2 Go capture | not passed | not passed |
| 3 Rust capture | partially demonstrated | **passed for the channel**: captured bodies assert system content per adapter, and an empty prompt emits no field |
| 4 differential | not passed | not passed (needs 2) |
| 5 architecture | not passed | not passed (composer not yet implemented) |

### P.6 Next implementation tasks, in order

1. **Composer + prefix parity (P2).** Build `supervisor/src/prompt/compose.rs`
   (pure function, no `&self` supervisor coupling) that returns
   `SystemPrompt { provider_prefix, scaffold }` in Go's order, and populate the
   run-path request from it for the fragment that is already evidenced: the
   configured `system_prompt_prefix`. Test with a fixture; keep the scaffold fold
   until the differential lands.
2. **Go capture spike (P0a).** The experiment Stage O specified, now as a Go test
   with a loopback provider — it is the only thing that can close Gate 2, and it
   also settles O-6.
3. **`initialize` vertical slice (P0b)** — the first prompt that can be compared
   byte-for-byte on both sides, and therefore the first honest parity statement.
4. **Responses target field (O-6)** from that capture, then remove the marker
   comment in `responses_provider.rs`.
5. **Plan mode (O-3)** as a scope decision, not a prompt task: either the
   supervisor gains an agent-mode selection or `plan` stays out of the replacement
   matrix with an approved retirement.

The complete package-by-package replacement matrix (recounted from the tree, not
from the 101-directory inventory), the crate/CLI/TUI architecture section, and the
removal-phase plan are the next ledger work; they are **not** done, and no gate
above depends on prose about them.

---

## Stage Q — Sequence 1: composer and prefix parity (2027-01-01)

### Q.1 State and evidence base

- Start `bfe53d8`; branch `arena/2621d6fa-crush`; worktree clean; no toolchain
  locally (`go`, `cargo`, `rustc` absent), so every result below is CI-executed.
- A CI fact that changes the plan for Sequence 2: the repository **already runs a
  Go/Rust differential suite** — `parity_http`, `parity_sse`, `parity_run` — with a
  built Go reference binary (`CRUSH_SUPERVISOR_GO_BIN`, `CRUSH_DIFF_REQUIRE=1`,
  `.github/workflows/supervisor.yml:86-136`). Two real servers, one request script,
  field-by-field comparison. That is the harness Sequence 2 should extend rather
  than invent.

### Q.2 What Sequence 1 implemented (`c0289ec`)

`prompt::compose(ComposeInput) -> SystemPrompt`:

- explicit inputs only — the function takes the provider prefix and an optional
  scaffold, and reads no filesystem, database, network or global state;
- Go's order: `provider_prefix` first, then `scaffold`;
- provenance names on every section, verbatim text (no trim, no re-wrap, no join),
  cache flag on the scaffold section only, per Go marking the last system message;
- a blank prefix composes nothing (no empty system message on the wire); a blank
  scaffold still yields its section so provenance survives composition;
- deterministic, does not consume or mutate its input, cannot duplicate a section.

Run path (`supervisor.rs`, step request construction): `ProviderRequest::system` now
comes from the composer with `scaffold: None`. **The scaffold is not split** — it is
still folded into the prompt exactly as before, because no differential evidence
supports splitting it yet. With no prefix configured the composer returns empty and
every existing request stays byte-identical.

Tests added: six composer unit tests (ordering, blank prefix, blank scaffold,
determinism/no duplication, unicode and newlines verbatim, cache flag) and two
run-path integration tests asserting the recorded `ProviderRequest` — prefix present
as a `provider_prefix` section and absent from the prompt, and no sections at all
without a prefix.

### Q.3 Verification

- `c0289ec` `Cargo test` (job step 5): **success** — the composer, its tests, the
  run-path wiring and both integration tests compile and pass, clippy clean
  (`-D warnings`).
- `c0289ec` Linux CI: build `53338456090` success, lint `53338456115` success,
  security `53338456139` success.
- Supervisor `53338456250`: **first attempt failed**, `differential_http_parity`
  panicked at `parity_http.rs:761` with
  `[project_init] POST /v1/workspaces/<id>/project/init failed: read response:
  Connection reset by peer (os error 104)`. A rerun of the same job **passed**,
  including that test.
- Classification: **flaky, cause not established**. It is not attributable to this
  change by inspection — `post_project_init` (`server.rs:3999-4012`) only calls
  `mark_project_initialized` and announces a config change; it composes no prompt
  and never reaches the composer — and the same test passed on `993fc9e` and
  `bfe53d8`. Recorded as an open flake with its exact signature rather than
  dismissed. It is not fixed, not weakened, and not evidence against the change.

### Q.4 Sequences 2-5 at `c0289ec`: not started (historical)

This section records the state at `c0289ec` and is superseded by Q2 and Q3
below for Sequences 2 and 3. At `c0289ec` no part of Sequences 2-5 was done, and
nothing there could be read as parity:

- **Gate 2 (Go capture) is unproven.** There is still no test that runs a real Go
  coordinator and captures its outbound provider request.
- Prompt coverage beyond `provider_prefix` (scaffold, MCP, skills, subagents,
  initialize, title/summary reconciliation) is unchanged from Stage O/P.
- Plan mode still has no supervisor execution path.
- The package-by-package replacement matrix, TUI, Windows/macOS, and Go removal are
  untouched.

### Q.5 Exact next task (Sequence 2)

Build the Go capture harness and run it in CI (the `build` job already executes
`go test ./...`):

1. `internal/agent/agenttest`: add a constructor that keeps the coder's real tools
   and accepts real services instead of nil (`Session`/`Message` come from
   `session.NewService(q, conn)` and `message.NewService(q)` over a temp sqlite DB;
   `history.NewService(q, conn)` and `filetracker.NewService(q, dir)` for the rest),
   plus a configurable provider `BaseURL`.
2. A `_test.go` that runs `Coordinator.RunAccepted` against an `httptest` loopback
   OpenAI-compatible provider returning a fixed SSE stream, capturing the request
   body.
3. Assert the captured body carries: the prefix as a system message, the scaffold
   as a second system message, the transcript turns in order.
4. Mirror it on the Rust side and compare structurally (object order irrelevant,
   instruction text byte-exact).

Only then can Gate 2 pass and Sequence 3 begin.

## Stage Q — Sequence 2: the real Go capture, Gate 2 (2027-01-01)

### Q2.1 What the harness is

`supervisor/tests/parity_run.rs` — the run-stream differential suite that CI
already ran as step 15 — now captures the **provider request** each
implementation serializes and sends:

- `MockModel`: a loopback TCP server that answers `POST /v1/chat/completions`
  with a deterministic OpenAI-compatible SSE stream and records the method,
  path, and parsed JSON body of every request it receives. The answer depends
  on the run prompt (`hello`, `tool`, `retry`, `slow`, `boom`), so a scenario
  picks its behaviour with the prompt text it sends.
- `Fixture`: an isolated home/XDG/global-config tree holding one custom
  OpenAI-compatible provider whose `base_url` is the mock, plus the model
  selection that uses it, `options.system_prompt_prefix`, and a project
  directory with a README and a real git repository.
- `Server::start`: launches **the real Go server binary** (built by CI step 12,
  `CRUSH_SUPERVISOR_GO_BIN`) or the Rust supervisor, each with its own isolated
  environment; `call` issues the HTTP request and `logs` surfaces stdout/stderr
  when something fails.
- `capture_prompt_request`: creates a workspace and a session, `POST
  /agent/init`, `POST /agent` (expects 202), and waits for the provider request
  that carries tools. The body under comparison is what the implementation
  actually wrote to the socket. No prompt string is ever hand-built in the
  test.

**`internal/agent/agenttest` was not used, deliberately.** The requirement was
that the real Go prompt construction, serialization and transport run; the real
coordinator behind the real HTTP server behind the real client satisfies that
more directly than a test constructor, and nothing here demonstrated that
`agenttest` keeps the coder's real tools and accepts real services. The
Sequence 2 plan in Q.5 named `agenttest`; the harness reached the same evidence
by a different route, and the route is recorded rather than the plan being
rewritten after the fact.

### Q2.2 Gate 2: passed

Evidence — CI run `53348221188` (supervisor, head `236a9ac`), every step green:

| step | result |
| --- | --- |
| 5 `Cargo test` | success |
| 6 `Cargo clippy` (`-D warnings`) | success |
| 7 migration drift check | success |
| 8 release build smoke | success |
| 9-12 Go reference tests, Windows vet, Go server build | success |
| 13 Go/Rust HTTP differential | success |
| 14 Go/Rust SSE differential | success |
| 15 **Go/Rust run-stream differential** (the capture) | success |
| 16 upload differential report | success |

`build` `53348221157`, `lint` `53348221140` and `security` `53348221199` (same
head) are also green. The repo's `CLA Assistant` workflow reports
`startup_failure` on every push of this branch, including commits that predate
this work; it is unrelated to the migration and is not counted as evidence.

The Gate's four conditions, against that run:

1. **A real Go capture matching the Rust capture** — yes, in both prefix
   scenarios (configured prefix and empty prefix), byte-for-byte on the prefix.
2. **Reproducible** — the mock, fixture and both servers are started per test;
   the requests are deterministic and the assertions do not tolerate drift.
3. **The harness fails on intentional prompt differences** — demonstrated
   twice, on real differences rather than synthetic ones: `53345760607` failed
   because the capture had selected Go's *title* request, and `53347026593`
   failed because the initialize marker was the built-in wording in a scenario
   that replaces the template. Both were test defects, both were fixed by
   correcting the test's premise, and both failures are why the current
   assertions are exact.
4. **Gate 2 passed only on real evidence** — the evidence above is a CI run of
   the real Go binary; nothing was inferred from the Rust side alone.

### Q2.3 What the capture proves, and what it does not

Proven, on both prefix scenarios: the configured prefix is the leading system
message, verbatim and byte-identical; it appears exactly once (no
double-prefixing); system messages precede the transcript; the run prompt is
the last user turn.

Registered divergence **P-D1** (already true before this stage, now pinned by
assertions instead of prose): Go sends the prefix *and* the scaffold
(`<env>`, MCP instructions, agent instructions) as two system messages; the
supervisor composes only the prefix and still folds the scaffold into the
prompt. The test asserts Go's two-message shape *and* the supervisor's
one-message shape, so closing P-D1 requires deleting the pin.

Not proven: anything about title, summary, subagent or plan-mode requests (the
capture selects the step request), and nothing about initialize beyond the
prompt text and the run it starts — see Q3.

### Q2.4 Defects the capture found (all closed before Gate 2)

| commit | defect | how it surfaced |
| --- | --- | --- |
| `fd9b849` | the supervisor defaulted `initialize_as` to `CRUSH.md`; Go's `defaultInitializeAs` is `AGENTS.md` (`internal/config/config.go:30`, applied at `load.go:819`) | tracing Go's template rendering |
| `fd9b849` | rendering lived in `workspace.rs`; it belongs to the prompt component | same |
| `d4625be` | clippy `dead_code` on the fixture wrapper the split left behind | CI step 6 |
| `560fa29` | the capture selected Go's title request (no tools) as "the run request" | CI step 15, `53345760607` |
| `236a9ac` | the initialize assertion required the built-in wording in a custom-template scenario | CI step 15, `53347026593` |

## Stage Q — Sequence 3: initialize vertical slice (in progress)

### Q3.1 The traced Go behaviour (source-traceable facts only)

- **Template source**: `internal/agent/templates/initialize.md.tpl`, embedded at
  `internal/agent/prompts.go:143` (`InitializePrompt`), which calls
  `loadPrompt(store, "initialize")` and then `prompt.Build(...)`.
- **Context inputs**: exactly one. The template carries three occurrences of
  `{{.Config.Options.InitializeAs}}` and no other action — no working
  directory, date, platform, git state, tool list, MCP state or skills reach
  it. Two consequences worth stating because they look surprising: the
  initialize prompt is byte-identical in different working directories, and it
  cannot vary with skills or MCP presence. Any scenario claiming otherwise
  would be inventing an input.
- **Default**: `options.initialize_as` defaults to `AGENTS.md`
  (`internal/config/config.go:30`, applied in `load.go:819`); the supervisor's
  fallback for a snapshot that carries no defaulted value is the same string.
- **Override**: `options.prompts.initialize` names a file whose contents replace
  the template; rendering still substitutes `InitializeAs`.
- **Delivery**: `GET /v1/workspaces/{id}/project/init-prompt` returns the
  rendered text as data (`internal/server/config.go:158`); the client then
  dispatches it as an ordinary run through `POST /v1/workspaces/{id}/agent`.
  Initialization is therefore a prompt *and* a run, and both are compared.
- **Persistence**: `POST /v1/workspaces/{id}/project/init` calls
  `MarkProjectInitialized` (`internal/server/config.go:148`), which creates an
  `init` flag file in the workspace data directory
  (`internal/config/init.go:104`, flag name `init`). The supervisor creates the
  same file (`workspace.rs:3599`, `PROJECT_INIT_FLAG = "init"`) — the route and
  flag are already differentially covered by `parity_http`; the *effect of the
  flag on `ProjectNeedsInitialization`* is not yet in the run-stream suite.
- **Project info, tools, MCP, skills**: none are inputs to the initialize
  prompt. They are inputs to the *run* the prompt starts, which is covered by
  the step-request assertions (P-D1).

### Q3.2 What landed (`fd9b849`, `fb2a3c6`, `d4625be`, `560fa29`, `236a9ac`)

- `prompt::render_initialize_prompt(template, initialize_as)`: pure, replaces
  every occurrence of `INITIALIZE_AS_PLACEHOLDER`, leaves a template without the
  action untouched, tolerates an empty name — unit-tested for each case.
- `workspace::initialize_prompt`: chooses the override file when configured,
  else the embedded template, and delegates rendering to the prompt component.
  Context collection, composition and provider adaptation stay separate; no
  template lives in the execution path.
- `parity_run.rs`: `capture_initialize_run` fetches the prompt, creates a
  session, initializes the agent, dispatches the returned prompt, and returns
  both the rendered prompt and the step request; `assert_initialize_parity`
  compares them.

### Q3.3 Scenarios: covered and remaining

Covered by CI (`53348221188`, step 15):

| scenario | assertions |
| --- | --- |
| default settings (`AGENTS.md`) | prompts non-empty and byte-identical Go↔Rust; the prompt names the context file; no `{{.Config.Options.InitializeAs}}` survives; the prompt is the last user turn of the run it started on both sides; P-D1 shape |
| configured context file (`docs/LLMs.md`) | same, with the configured name in place of the default |
| custom override prompt (`options.prompts.initialize`) | same; the marker is derived from the captured prompt, so a custom template is compared on its own text |

The title pins added in `2f9eb43` are green on CI too: run `53349806201`
(supervisor, head `c1b7879`) is 16/16 steps green — `Cargo test` (step 5),
`Cargo clippy` (step 6) and the run-stream differential (step 15) included, and
`build` `53349806017`, `lint` `53349806074`, `security` `53349806021` agree.
So `P-D2` is now pinned by a *real* capture of both title requests, not by
inspection: the supervisor's folded text matches Go's captured title prompt
byte for byte, while the shape differs exactly as registered.

Remaining for this sequence, corrected against what the suites already execute:

1. **persistence — already differentially covered, no new test needed.** The
   HTTP differential (`supervisor/tests/parity_http.rs:1044-1047`,
   `differential_http_parity`, CI step 13) runs
   `GET /project/needs-init` → `GET /project/init-prompt` →
   `POST /project/init` → `GET /project/needs-init` again and compares every
   body field by field, so the flag file both sides create there is what turns
   `needs-init` false. Green at `c1b7879`.
2. **empty/populated config, skills/MCP present, a different working
   directory — cannot differentiate the initialize *prompt*.** Q3.1 traced that
   the template has exactly one dynamic field; these inputs reach the *run*
   (scaffold, tools), which is P-D1 and therefore Sequence 4 work. A test here
   would either prove nothing or pin the supervisor's folded scaffold as if it
   were parity. Deferred with that reason rather than silently dropped.
3. **error cases — traced, not yet differentialled.** *Superseded by Q3.7, which
   keeps this analysis as the pre-implementation trace and records what the
   first implementation got wrong.* Both sides fail a
   configured-but-unreadable override instead of falling back to the built-in:
   `workspace::initialize_prompt` (`workspace.rs:3645-3649`) reads it with
   `std::fs::read_to_string` and maps the failure to `RegistryError::Io`
   ("reading initialize prompt: …"), and Go's `promptText`
   (`internal/agent/prompts.go:45-59`) reads with `os.ReadFile` and returns
   `reading <name> prompt: <err>` up through
   `handleGetWorkspaceProjectInitPrompt` (`internal/server/config.go:157`).
   What is *not* verified is the status and error-body shape each answers, and
   the path resolution Go applies before reading (`promptPath` →
   `prompt.ExpandPath` + `SmartJoin` with the working directory,
   `prompts.go:65-74`), which the supervisor's override path does not visibly
   reproduce. Those are the next differential assertions. (No size cap is
   involved: `read_bounded_prompt`, `supervisor.rs:9951`, belongs to
   `prompt_template`, not to this path.)

### Q3.4 Divergence register: `F-Q1` (title), `P-D2` (title shape)

Found while wiring the capture, and the reason the capture once selected the
wrong request. Two distinct facts, one id:

- **`F-Q1` trigger.** Go generates a session title from the first prompt
  whenever the loaded history has no user text message yet
  (`internal/agent/agent.go:1041-1048`). The supervisor additionally requires
  that the session carries no title (`supervisor.rs:4971` and `supervisor.rs:6188`),
  so it never titles a session that was created with a title, where Go does.
  Pinned by the unit test
  `compact_title_skips_a_session_that_already_has_a_title` (asserts zero title
  calls for a titled session), so closing the divergence has to change that
  test deliberately.
- **`P-D2` shape.** When the title call happens, Go sends the prefix and the
  title prompt as two separate system messages and the instruction as the user
  turn (`agent.go:2199-2205`); the supervisor's collection path has no system
  channel and folds prefix, title prompt and instruction into one prompt
  (`supervisor.rs:8212`, `supervisor.rs:4991`). Pinned by
  `go_and_rust_title_requests_send_the_same_text_in_different_shapes`, which
  asserts Go's exact two-system-message shape, the supervisor's exact folded
  text (derived from Go's captured title prompt, so the text must agree
  byte-for-byte), and that the instruction appears once.

Disposition: **registered, not fixed, in this sequence.** Fixing `P-D2` means
giving the collection path the system channel the run path already has
(`ProviderRequest::system`), and then re-verifying the title *and* summary
requests per adapter (Anthropic blocks, Google `systemInstruction`, Responses
`instructions`) — that is Sequence 4's title/summary scope, and doing it here
would ship an unverified adapter change under an initialize sequence. `F-Q1`
is a session-semantics difference, not a prompt-composition one; it is
registered so the supervisor is not described as titling like Go until it does.

### Q3.5 Deliberate non-claims

Initialize parity does **not** imply coder, plan, custom-agent, subagent,
title, summary or skill-refresh parity. The scaffold is still folded (P-D1),
plan mode still has no supervisor execution path, and the title path is a
registered divergence (P-D2).

### Q3.6 Exact next task

Add the initialize error-case scenario: configure `options.prompts.initialize`
to a path that does not exist, call `GET .../project/init-prompt` on both
implementations, and compare the status and the error body (and, with a
relative path, whether Go's `SmartJoin` resolution and the supervisor agree).
Then close the sequence with its report. Sequence 4 starts with the
title/summary system channel that closes `P-D2`, followed by the scaffold that
closes `P-D1`.

### Q3.7 The error-path differentials, and the two behaviours they corrected

Q3.3 item 3 assumed the initialize prompt is read lazily on both implementations
and that `options.prompts.initialize` and a workspace `prompts` override resolve
identically. Both assumptions were wrong, and the first differential attempt
(`09a16ef`) proved it on CI run `53355038574`, step 15, in the *test fixtures*
rather than in the code:

| failing test | Go's answer |
| --- | --- |
| `initialize_prompt_pointing_at_a_directory_matches` | `workspace create: {"message":"failed to create app workspace: failed to initialize coder agent: reading initialize prompt: read /tmp/…/project: is a directory"}` — the **create** failed, not the GET |
| `initialize_prompt_resolves_a_relative_path_against_the_workspace` | `open relative-init.md: no such file or directory` — the message named the **raw configured value**, not a workspace-joined path |
| `initialize_prompt_recovers_after_a_failed_read` | `open recovered-init.md: no such file or directory` — same, and the create that was supposed to succeed had already failed |

Two facts explain all four:

1. **Go reads every configured prompt inside the workspace create.**
   `backend.CreateWorkspace` → `app.New` → `InitCoderAgent`
   (`internal/app/app.go:297`, guarded by `!cfg.IsConfigured()` at `:292`) →
   `agent.NewCoordinator` → `loadPromptTexts` (`internal/agent/coordinator.go:265`)
   → `promptText` for all six `config.PromptNames` (`internal/agent/prompts.go:79-94`).
   A prompt file that cannot be read therefore fails `POST /v1/workspaces` with
   `failed to create app workspace: failed to initialize coder agent: reading
   <name> prompt: <err>` (`internal/backend/backend.go:561`), before any client
   can ask for the prompt. `GET /project/init-prompt` still re-reads the file
   (`agent.InitializePrompt` → `loadPrompt` → `promptText`), so a file deleted
   *after* a successful create fails the request with the bare
   `reading <name> prompt: <err>`.
2. **The two prompt sources resolve differently.** `promptPath`
   (`internal/agent/prompts.go:65-74`) returns a workspace/`--prompt` override
   **verbatim** and only maps the config's `options.prompts` entry through
   `SmartJoin(WorkingDir, ExpandPath(path))`. `09a16ef` applied the config rule
   to overrides as well — a genuine migration defect against the reference, and
   the reason the relative-path message above named the raw value.

What changed in the supervisor (`supervisor/src/workspace.rs`):

- `prompt_file_path` replaces the single-source resolver: an override is used
  as given (a relative one stays relative, relative to the server's process
  directory, which is where Go reads it too), a config entry goes through
  `resolve_prompt_file` (`ExpandPath` → `SmartJoin` → `clean_lexically`).
- `validate_prompt_files` runs in `Registry::create_slow` for every configured
  prompt name of a *configured* config, before the data directory is taken, and
  answers the same 500 envelope and wrapper chain Go does. A failed create
  registers nothing, so a corrected config creates the workspace.
- `Registry::initialize_prompt` uses the same per-source resolution and still
  reads lazily, so a file that disappears after the create fails the request
  exactly as it does in Go.
- Unit tests: `prompt_file_paths_mirror_go_expand_and_smart_join` (12 cases:
  verbatim override, `~`, `~/`, `~user`, `$HOME` mid-string literal, absolute,
  relative, no home, nothing configured) and
  `create_validation_reads_every_configured_prompt_file` (Go's wrapper chain and
  resolved path, an override read verbatim, and an unconfigured config reading
  nothing).

Differentials in `supervisor/tests/parity_run.rs`, each booting both real
servers on isolated fixture roots (`Fixture` + loopback `MockModel`), so every
claim below is a captured HTTP answer, not an inspection:

| test | scenario | pinned assertions |
| --- | --- | --- |
| `initialize_prompt_with_a_missing_absolute_path_fails_the_create_on_both_sides` | A: nonexistent absolute path | both `POST /v1/workspaces` 500; JSON content type; one-field `{"message"}` body; Go's wrapper chain; the configured path named; **no workspace registered**; zero provider calls; the exact per-side tail (P-E1) |
| `initialize_prompt_uses_an_override_path_verbatim` | B: relative override | both create 500; the message names `relative-init.md` and **not** the project path, proving no join on either side; exact per-side tail |
| `initialize_prompt_resolves_config_paths_like_go` | C: config source, two cases | `$HOME/home-init.md` (expanded at read time) and `anchored-init.md` (anchored to the config file's directory by both loaders): both create 200, both GET 200, **byte-identical** rendered prompt `Config override: write AGENTS.md.`, zero provider calls |
| `initialize_prompt_pointing_at_a_directory_fails_the_create_on_both_sides` | C: directory where a file is expected | both create 500 with the wrapper chain, Go's `read <dir>: is a directory` vs the supervisor's `<dir> (<io>)` |
| `initialize_prompt_with_an_unreadable_file_agrees_on_both_sides` | C: unreadable file | chmod 000 is *not* asserted as a fixed outcome (CI may run as root): the assertion is that both sides agree, byte-identical prompts when both read it, the wrapper chain when neither does |
| `initialize_prompt_fails_the_request_when_the_file_disappears_after_create` | repeated read after the create | create 200, GET 200, file removed → both GET 500 with `reading initialize prompt: …` and **without** the create chain, workspace still uninitialized, zero provider calls; file restored → same workspace serves the same byte-identical prompt again |
| `initialize_prompt_recovers_after_a_failed_create` | D: recovery | create 500 with the file missing and no workspace registered; file written → create 200, `needs-init` true → prompt byte-identical → session → `agent/init` → dispatch `202` → `POST /project/init` `200` → `needs-init` false, on both sides |
| `workspace_create_with_an_unknown_prompt_name_is_registered_as_a_divergence` | C: invalid configuration | `F-Q2` pinned: Go 500 `unknown prompt "bogus", expected one of coder, task, plan, summary, title, initialize`, supervisor 200; the pin fails if either side moves |

Registers, updated with this evidence:

- **`P-E1` (extended).** The 500 envelope, the wrapper chain and the path agree;
  the wording after the path does not — Go renders the `os.ReadFile` error
  (`open <path>: no such file or directory`, `read <path>: is a directory`), the
  supervisor its own `io::Error` (`<path> (No such file or directory (os error
  2))`). It now appears at **two** surfaces: the create (both sides) and the
  request-time read (both sides).
- **`F-Q2` (unchanged).** An unknown create-time prompt name is rejected by Go
  and ignored by the supervisor.
- **`F-Q5` (new, not fixed here).** Go's create-time agent build is wider than
  the prompt files: it also constructs the templated prompts
  (`prompt.NewPrompt`, so a malformed `initialize`/`coder`/… template fails the
  create) and fails a create for a *configured* workspace whose coder agent
  cannot be constructed at all (`app.InitCoderAgent`). The supervisor mirrors
  only the reads. Closing it means moving agent construction into the create
  path, which is a sequencing change, not an initialize defect.
- **`F-Q3` (unchanged, reminder).** Run-time prompt reads for coder/title/
  summary (`prompt_template`) still resolve relative paths against the
  workspace without `~`/`$` expansion and fall back to the built-in on a read
  failure. The initialize route and the create-time validation use the
  Go-faithful resolution; the other names do not yet.

Remaining initialize limitations after this sequence:

1. A prompt file that disappears after a *successful* create fails
   `GET /project/init-prompt` on both sides, but Go has already read the text
   for its agent, so a Go run started before the deletion still carries it. The
   supervisor re-reads. Not compared: the run-stream initialize scenarios always
   read the prompt from the same workspace they dispatch it in.
2. Template parse failures at create (`F-Q5`) and the rest of the eager agent
   build are not reproduced.
3. The error text after the path is a registered divergence (`P-E1`); no
   normalization hides it.
