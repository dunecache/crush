# Search Tool (DuckDuckGo) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a first-party `search` tool to the Rust supervisor porting Go's DuckDuckGo Lite client semantics (`internal/agent/tools/search.go`), advertised to models on every provider.

**Architecture:** New `search` tool in `tools.rs` calling a small `search.rs` module (DDG Lite GET, randomized browser headers, anomaly detection, HTML result parsing) over the shared reqwest transport client, gated like other tools (safe classification: network read-only, no prompt in normal mode per Go tool behavior — builder verifies Go permission params for the tool wrapper being created).

**Spec:** Issue #114. Go oracle: `internal/agent/tools/search.go` (+ `search_test.go` fixtures).

## Global Constraints

- Note on Go reality: on current main there is **no registered first-party search tool** — `search.go` is the DDG client/parser library only; provider-defined `web_search` (Anthropic/OpenAI server tools) is a separate, provider-side feature. This plan ports the DDG library into a first-party tool (the deferred-#114 intent). Provider-defined `web_search` forwarding is a follow-on (see Alternatives).
- Endpoint: `https://lite.duckduckgo.com/lite/?q=` + url-escaped query (package var in Go so tests point at httptest — Rust: base_url field, default const, test override).
- Headers randomized per request from Go's UA/Accept-Language lists (`setRandomizedHeaders`, search.go:115-130): UA + Accept + Accept-Language + Accept-Encoding: identity + Sec-Fetch-* + Connection: keep-alive + optional DNT.
- Rate limiting: 202 → `errSearchRateLimited` verbatim text; anomaly markers (`anomaly-modal`, `/anomaly.js`, `Unfortunately, bots use DuckDuckGo too`) in a 200 body → same error. Never parse anomaly page into empty results.
- Pacing: `maybeDelaySearch` — global min gap 500–2000ms random between searches (mutex + last time), token-raced (cancel during delay aborts).
- Result format parity (`formatSearchResults`): `Found %d search results:\n\n` then `%d. %s\n   URL: %s\n   Summary: %s\n\n` per result; empty → `No results found. Try rephrasing your search.`
- Parser parity (`parseLiteSearchResults`): `a.result-link` starts a result (title = text content, href cleaned via `cleanDuckDuckGoURL` uddg unwrap), `td.result-snippet` sets snippet; position = ordinal; maxResults default 10 (<=0 → 10).
- Errors: non-200 (non-202) → `search failed with status code: %d`; transport errors wrapped `failed to execute search: …`; all surface as tool error results (is_error), never run errors.
- fmt+clippy clean; semantic commits.

## Review Focus

1. **Anomaly page masquerading as zero results** — 200-with-markers and 202 must both produce the rate-limit text, never "No results found".
2. **Pacing under cancellation** — delay sleep raced vs run token; cancelled search returns promptly.
3. **Header randomization seeded properly** — not constant UA (bot-detection parity with Go's intent).

## Approaches

- **A (recommended): first-party DDG tool** as above. Works on every provider, deterministic output, matches the deferred-tool intent of #114.
- **B: provider-defined `web_search` forwarding** — advertise Anthropic `web_search_20250305` / OpenAI `web_search_preview` defined tools in provider requests and render server results. Smaller code, but provider-locked, server-side execution billed by provider, and results shape differs. Follow-on only if A proves insufficient.
- Rejected: third-party search APIs (need user keys, new config surface).

### Task 1: DDG client module (fetch + anomaly + throttle)

**Files:**
- Create: `supervisor/src/search.rs`
- Modify: `supervisor/src/lib.rs`, `supervisor/src/transport.rs` (expose shared reqwest client getter if needed)
- Test: unit tests in `search.rs` with loopback mock server

**Interfaces:**
- Produces: `search::search_duckduckgo(client:&reqwest::Client, base_url:&str, query:&str, max_results:usize, token:&CancellationToken) -> Result<Vec<SearchResult>, String>`; `search::SearchResult {title, link, snippet, position}`; `search::format_results(&[SearchResult]) -> String`; `search::RATE_LIMITED_TEXT` const (Go verbatim). Internal: `maybe_delay` global throttle (static Mutex<Instant>), `set_randomized_headers` ports lists verbatim (copy UA/Accept-Language arrays from search.go).

- [ ] **Step 1: Write failing tests** — mock server cases ported from Go `search_test.go` shapes: two-result page parses title/link/snippet/positions; uddg redirect URL unwrapped; 202 → rate-limited text; 200 with anomaly-modal → rate-limited text; 500 → `search failed with status code: 500`; throttle: two rapid calls take ≥ first-gap (injectable short gap seam for tests).
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml search::`. Expected: FAIL (module missing).
- [ ] **Step 3: Implement** client per Go semantics; HTML parsing without new crate if feasible (Go uses golang.org/x/net/html tree walk — Rust: hand-rolled tag scanner for `a.result-link`/`td.result-snippet` is acceptable if tests cover fixtures; `scraper` crate is the alternative — builder picks, records choice).
- [ ] **Step 4: Run tests** — targeted + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): DuckDuckGo search client with anomaly detection`

### Task 2: `search` tool registration + gate wiring

**Files:**
- Modify: `supervisor/src/tools.rs` (tool def `search` {query, maxResults?} — builder mirrors Go tool-wrapper params if found elsewhere in tree, else defines {query: string required, max_results?: int default 10} and documents), `supervisor/src/supervisor.rs` if registry wiring needs it
- Test: registry/tool tests in `tools.rs`

**Interfaces:**
- Consumes: Task 1 client; gate classification contract (register `permission_check` — network read-only: safe in normal mode per builder's Go-wrapper reading; if no Go wrapper exists, default safe=true with rationale recorded).
- Produces: advertised `search` def (description from builder's research: short DDG description), executor calling Task 1 with run token, formatted output, metadata `{}`/none per Go tool metadata if any (builder checks).

- [ ] **Step 1: Write failing tests** — tool dispatch against loopback mock via registry: output contains formatted results; rate-limit page → error result with rate-limit text and `is_error`; empty query → param error result; cancel during throttle delay → prompt cancelled result.
- [ ] **Step 2: Run to verify failure** — `cargo test --manifest-path supervisor/Cargo.toml search_tool`. Expected: FAIL (unknown tool).
- [ ] **Step 3: Implement** registration + executor.
- [ ] **Step 4: Run tests** — full suite + clippy.
- [ ] **Step 5: Commit** — `feat(supervisor): search tool over DuckDuckGo Lite`

### Task 3: Gate + docs

- [ ] **Step 1:** full cargo test + clippy; `LD_PRELOAD= go test ./internal/cmd/ ./internal/proto/ -short -count=1` sanity (Go untouched).
- [ ] **Step 2:** spec limitations update (search removed from deferred list; note provider-defined web_search remains follow-on B).
- [ ] **Step 3:** commit `docs(plans): mark search tool implemented`; close #114 after push (controller).

## Self-Review

- Spec coverage: client (T1), tool (T2), gate/docs (T3). Alternatives recorded (A chosen).
- Review Focus mapped: anomaly (T1), pacing cancel (T1/T2), headers (T1 code port).
