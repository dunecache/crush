# Rust Execution Supervisor P2 Provider and Credential Residuals Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close every remaining P2 Go-parity gap in provider credential resolution, AWS credential chains, MCP OAuth persistence, tool-surface filtering, and subagent model-override resume, leaving only explicitly documented non-ports.

**Architecture:** Add focused modules under `supervisor/src/` (`google_adc.rs`, `sigv4.rs`, `aws_endpoints.rs`, `config_lock.rs`) beside the existing provider files. Google credential parsing/token sourcing is one dispatch module used by `google_provider.rs`; external-account sources and STS exchange sit behind one synchronous `GoogleHttp` trait that production calls from a spawned thread. Bedrock/STS/login reuse one SigV4 core and one partition-endpoint module. Persistence adds cross-process file locks and disk write-back for OAuth tokens without changing the snapshot API surface. Tool filtering and subagent resume are extended in place.

**Tech Stack:** Rust 2024 (rustc 1.99), existing crates only (`serde`/`serde_json`, `reqwest` blocking+rustls, `sha2`, `hmac`, `base64`, `ring`, `tokio`, `regex`, `rusqlite`, `libc`, `axum`), std `File::try_lock` for cross-process locks, hand-rolled XML/UUID/query-escape/DPoP JSON where no crate exists.

**Spec:** `docs/superpowers/specs/2026-12-18-full-rust-port-design.md` (P2 scope lines 60–73, exit 184–185, sequencing 236–263; roadmap status updated in `docs/plans/rust-execution-supervisor.md`).

## Global Constraints

- No downloads/offline only; builds must work with `--locked`. No new crates beyond those already in `supervisor/Cargo.toml`; no `uuid`, `url`, `rand`.
- Platform matrix is linux, darwin, windows, android amd64+arm64. BSDs and 32-bit targets are retired. All path and lock code must compile on Windows and Unix.
- Incremental builds only; never run `cargo clean`. The app must build and pass tests at every commit. Do not stage or revert unrelated edits (notably untracked `=8060====`).
- Every task gate (run before its commit):
  - `cargo test --manifest-path supervisor/Cargo.toml`
  - `cargo clippy --locked --manifest-path supervisor/Cargo.toml --all-targets -- -D warnings`
  - `cargo fmt --manifest-path supervisor/Cargo.toml -- --check`
  - `diff -r internal/db/migrations supervisor/src/migrations`
  - If the parallel test run hits a known pre-existing timing flake (`mcp_mock::second_start_pass_rearms_init_deadline` or `pinentry_watcher::tests::pinentry_watcher_detects_real_process`), re-run with `RUST_TEST_THREADS=1 cargo test --manifest-path supervisor/Cargo.toml` to confirm.
- Commits are one-line semantic commits (`feat:`, `fix:`, `test:`, `docs:`, `refactor:`). Do not add comments unless they state a pinned divergence or contract.
- Wire compatibility with the Go TUI is preserved until the TUI port; parity tests spawn/mock through the existing `supervisor/tests/*.rs` style.
- Blocking HTTP (`reqwest::blocking`) must never run inside a Tokio runtime thread: build and use the blocking client on a spawned `std::thread` (pattern: `config_enrich::http_get_threaded`, `bedrock_provider::run_remote`). Every new network leg runs off-runtime.
- Secrets never print in `Debug`, error strings, or parse errors (private keys, client secrets, tokens, DPoP keys, bootstrap tokens). Error messages never echo raw credential file contents or paths beyond what the pinned Go error names.
- Deliberate non-ports (documented, no code): Google `ConfigFromJSON` web/installed `client_credentials.json` browser authhandler flow (the supervisor never opens a browser; the TUI opens `mcp/auth-url`); CIMD/metadata-document dynamic client registration (Go HEAD only offers DCR); `config/set` guardrails (Go HEAD has none); well-known ADC `HOME` env only (no OS user-record fallback).
- `#120` adds no new `agent_send` tool: Rust exposes only `subagent`; restart override persistence rides `subagent` resume plus metadata already emitted.

## Review Focus

- A credential file path set by env (`GOOGLE_APPLICATION_CREDENTIALS`, `AWS_*` files) that exists but is unreadable or malformed must surface the pinned error and must not fall through to the well-known file; malformed JSON errors must not echo contents. Owned by T1 (tests `adc_env_file_error_does_not_fall_through`, `parse_error_never_echoes_content`).
- Running provider/config resolution inside a Tokio runtime with the blocking HTTP seam must not panic and must share one deadline/body cap; a hung server must fail within the leg timeout. Owned by T2/T4/T5 (tests `http_off_runtime_thread_does_not_panic`, `http_body_is_capped_at_1mib`, `http_timeout_surfaces_io_error`).
- After a supervisor restart, resuming a subagent by `sessionID` without a model must restore its recorded provider/model/reasoning override or surface the exact refusal, never silently answer with the workspace model. Owned by T10 (tests `restart_resume_restores_override_from_parent_transcript`, `restart_resume_refuses_stale_override`, `restart_resume_provider_from_child_transcript`).
- Two supervisor processes refreshing the same provider token must not clobber a newer disk token: lock acquisition failure adopts a usable newer token, and a newer disk token written while waiting is adopted before exchange; config writes use `<path>.lock` and never unlink the lock file. Owned by T8 (tests `refresh_adopts_newer_disk_token_before_exchange`, `refresh_adopts_on_lock_timeout`, `config_lock_contends_across_threads_with_deadline`).
- Every DPoP/AWS/Google signature and header matches Go byte-for-byte (pretty-printed DPoP header/payload, raw 64-byte ES256 signature, sorted compact AWS subject-token JSON then `url.QueryEscape`, `Host` header included, SigV4 canonicalization). Owned by T3 and T7 (tests `dpop_header_and_payload_are_pretty_printed_and_signature_verifies`, `aws_subject_token_matches_go_sorted_escaped_json`, `sigv4_canonical_request_matches_go_vector`).

---

### Task 1: Google ADC credential model, parser, and source resolution

**Files:**
- Create: `supervisor/src/google_adc.rs`
- Modify: `supervisor/src/lib.rs` (add `pub mod google_adc;` after `google_provider`)
- Test: `supervisor/src/google_adc.rs` `#[cfg(test)] mod tests`

**Interfaces:**
- Consumes: `sha2`, `base64`, `ring`, `serde_json::Value`, `workspace::new_uuid`.
- Produces:
  - `pub struct HttpResponse { pub status: u16, pub headers: Vec<(String, String)>, pub body: Vec<u8> }`
  - `pub struct HttpRequest { pub method: &'static str, pub url: String, pub headers: Vec<(String, String)>, pub body: Option<Vec<u8>>, pub timeout: std::time::Duration, pub max_body: usize }`
  - `pub trait GoogleHttp: Send + Sync { fn send(&self, req: &HttpRequest) -> Result<HttpResponse, String>; }`
  - `pub struct GoogleAccessToken { pub access_token: String, pub token_type: String, pub refresh_token: String, pub expires_in: i64, pub expires_at: i64, pub id_token: String, pub saml_response: String, pub scope: String }`
  - `pub struct CredentialSource { pub file: String, pub url: String, pub executable: Option<ExecutableSource>, pub environment_id: String, pub format: SourceFormat }`
  - `pub struct SourceFormat { pub r#type: String, pub subject_token_field_name: String, pub headers: Vec<(String, String)> }`
  - `pub struct ExecutableSource { pub command: String, pub timeout_millis: i64, pub output_file: String }`
  - `pub struct AwsCredentialSource { pub environment_id: String, pub region_url: String, pub url: String, pub regional_cred_verification_url: String, pub imdsv2_session_token_url: String }`
  - `pub struct ExternalAccountFields { pub audience: String, pub subject_token_type: String, pub token_url: String, pub token_info_url: String, pub service_account_impersonation_url: String, pub service_account_impersonation: ImpersonationConfig, pub client_id: String, pub client_secret: String, pub quota_project_id: String, pub workforce_pool_user_project: String, pub scopes: Vec<String> }`
  - `pub struct ImpersonationConfig { pub token_lifetime_seconds: i64, pub delegates: Vec<String> }`
  - `pub struct AuthorizedUserFields { pub client_id: String, pub client_secret: String, pub refresh_token: String, pub token_url: String, pub quota_project_id: String }`
  - `pub struct ImpersonatedFields { pub service_account_impersonation_url: String, pub token_lifetime_seconds: i64, pub delegates: Vec<String>, pub source_credentials: Box<GoogleCredentials> }`
  - `pub struct ExternalAccountAuthorizedUserFields { pub audience: String, pub refresh_token: String, pub token_url: String, pub token_info_url: String, pub client_id: String, pub client_secret: String, pub revoke_url: String, pub quota_project_id: String, pub scopes: Vec<String> }`
  - `pub enum GoogleCredentials { ServiceAccount(ServiceAccountFields), AuthorizedUser(AuthorizedUserFields), ExternalAccount(Box<ExternalAccountFields>), ExternalAccountAuthorizedUser(ExternalAccountAuthorizedUserFields), ImpersonatedServiceAccount(Box<ImpersonatedFields>), GdchServiceAccount(ServiceAccountFields), Metadata(ComputeFields) }`
  - `pub struct ServiceAccountFields { pub client_email: String, pub private_key: String, pub private_key_id: String, pub token_uri: String, pub project_id: String, pub quota_project_id: String, pub universe_domain: String }`
  - `pub struct ComputeFields { pub quota_project_id: String }`
  - `pub fn parse_google_credentials(raw: &str) -> Result<GoogleCredentials, String>`
  - `pub fn resolve_google_credentials() -> Result<GoogleCredentials, String>`
  - `pub fn resolve_google_credentials_with(env_file: Option<&str>, home: Option<&str>, on_gce: impl FnOnce() -> bool) -> Result<GoogleCredentials, String>`
  - `pub fn on_gce(http: &dyn GoogleHttp) -> bool`
  - `pub fn adc_metadata_host() -> String`
  - `pub fn metadata_token(http: &dyn GoogleHttp, account: &str, scopes: &[&str]) -> Result<GoogleAccessToken, String>`
  - `pub(crate) const ADC_METADATA_BODY_CAP: usize = 1 << 20;`
- `GoogleCredentials` implements `sa_project(&self) -> &str`, `quota_project_id(&self) -> &str`, `credential_type(&self) -> &'static str`; manual `Debug` redacts `private_key`, `client_secret`, `refresh_token`.

- [ ] **Step 1: Write failing parser/source tests in `google_adc.rs`**

Tests and assertions:
```rust
#[test] fn parse_each_credential_type() // service_account, gdch_service_account, authorized_user, external_account, external_account_authorized_user, impersonated_service_account
#[test] fn parse_rejects_unknown_and_missing_type()
// Err == "missing 'type' field in credentials" for absent/non-string type;
// Err == "unknown credential type: \"weird\"" for unknown.
#[test] fn parse_unknown_fields_are_ignored_and_wrong_types_fail()
// {"type":"service_account","client_email":123,...} -> Err contains "invalid type for field \"client_email\"" (no content echo).
#[test] fn parse_error_never_echoes_content()
// malformed JSON containing "TOPSECRET" -> Err == "Google credentials are not valid JSON" and !contains("TOPSECRET").
#[test] fn parse_impersonated_requires_source_and_url()
// Err == "missing 'source_credentials' field or 'service_account_impersonation_url' in credentials".
#[test] fn debug_redacts_secrets()
// format!("{:#?}", creds) must contain "[redacted]" and must not contain key/secret/refresh token values.
#[test] fn adc_env_file_error_does_not_fall_through()
// env_file points at malformed file while well-known home file is valid -> Err starts with
// "google: error getting credentials using GOOGLE_APPLICATION_CREDENTIALS environment variable: "
// and never resolves the well-known file.
#[test] fn adc_well_known_file_falls_through_on_missing_and_parse_error()
// missing home file -> falls to on_gce closure; unreadable/malformed well-known -> falls to on_gce closure (not an error).
#[test] fn adc_missing_every_source_reports_go_error()
// Err == "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information".
#[test] fn adc_home_well_known_paths()
// unix: "{home}/.config/gcloud/application_default_credentials.json"; windows: "{appdata}\\gcloud\\application_default_credentials.json".
#[test] fn on_gce_uses_env_host_or_probes_metadata()
// GCE_METADATA_HOST non-empty => true without HTTP; else GET http://169.254.169.254/ with Metadata-Flavor: Google and status 200 => true; otherwise false.
#[test] fn metadata_token_errors_and_extras()
// error strings "oauth2/google: can't get a token from the metadata service; not running on GCE",
// "oauth2/google: invalid token JSON from metadata: ...", "oauth2/google: incomplete token received from metadata";
// URL contains "/computeMetadata/v1/instance/service-accounts/<acct>/token?scopes=<escaped comma-joined>";
// returned token carries extras tokenSource="compute-metadata", serviceAccount=<acct>.
```
`GoogleAccessToken` gains `pub extras: Vec<(String, String)>` for these two entries; later tasks ignore extras except debugging/tests.

- [ ] **Step 2: Run `cargo test --manifest-path supervisor/Cargo.toml google_adc` and confirm compile failure**

Expected: unresolved module/items.

- [ ] **Step 3: Implement `google_adc.rs`**

Parser details:
- `serde_json::from_str::<Value>` failure or non-object maps to `"Google credentials are not valid JSON"`.
- Check `type` is a string: missing/non-string => `"missing 'type' field in credentials"`. Unknown => `format!("unknown credential type: {other:?}")`.
- Read fields from a `#[derive(Deserialize)]` shadow struct per type with `Option<Value>` capture so wrong JSON types produce `format!("invalid type for field {field:?}")`; accept all fields listed in the Go oracle: `type`, `client_email`, `private_key_id`, `private_key`, `auth_uri`, `token_uri`, `project_id`, `universe_domain`, `client_secret`, `client_id`, `refresh_token`, `audience`, `subject_token_type`, `token_url`, `token_info_url`, `service_account_impersonation_url`, `service_account_impersonation` (`token_lifetime_seconds`, `delegates`), `delegates`, `credential_source` (`file`, `url`, `executable` {`command`, `timeout_millis`, `output_file`}, `environment_id`, `format` {`type`, `subject_token_field_name`, `headers` array of `{key,value}` or map—reject neither: parse both shapes into `Vec<(String,String)>`), `quota_project_id`, `workforce_pool_user_project`, `revoke_url`, `source_credentials`.
- `impersonated_service_account` requires both non-empty `service_account_impersonation_url` and object `source_credentials`; recurse into `parse_google_credentials` on the serialized inner object (or shared value parser). Defaults: `universe_domain` `"googleapis.com"`, `impersonation.token_lifetime_seconds` `3600`.
- `Metadata` is produced only by resolution (never parsed from JSON).

Resolution details:
- `resolve_google_credentials()` reads `GOOGLE_APPLICATION_CREDENTIALS` (non-empty), home from `HOME` (unix) or `APPDATA` (windows), and probes `on_gce(&ReqwestGoogleHttp::new())` lazily only after both file sources miss. Implement `ReqwestGoogleHttp` (hidden `pub(crate)` in `google_adc.rs`) with a 30s timeout and 1 MiB cap, and a `pub(crate) fn run_http_blocking` helper that spawns a `std::thread` and joins (usable when already on a Tokio thread; see T2).
- Env file: read error -> `format!("google: error getting credentials using GOOGLE_APPLICATION_CREDENTIALS environment variable: {err}")` (no fall-through; `err` is a stable generic reason such as `"file could not be read"`, never path).
- Well-known file: unreadable/missing -> continue; read success but parse failure -> continue (Go's `CredentialsFromJSON` error is ignored by `FindDefaultCredentials` for well-known? No: Go returns parse error unwrapped for well-known reads? Follow the pinned oracle note: well-known parse error falls through to metadata, then missing error).
- `on_gce`: if `GCE_METADATA_HOST` non-empty return true; else GET `http://169.254.169.254/` with header `Metadata-Flavor: Google`, timeout 2s, return status 200 and header `Metadata-Flavor` equals `Google` (ignore body). Do not perform DNS lookup (documented narrowing).
- `adc_metadata_host()` returns `GCE_METADATA_HOST` when non-empty else `"169.254.169.254"`.
- `metadata_token`: GET `http://<host>/computeMetadata/v1/instance/service-accounts/{account}/token?scopes=<percent-encoded comma-joined>` with `Metadata-Flavor: Google`, timeout 30s, cap 1 MiB. Parse JSON `{access_token, expires_in, token_type}`; errors exactly as tests; expiry `now + expires_in - 225` (225s early); `access_token`/`expires_in` completeness check.

- [ ] **Step 4: Run the task gate**

Expected: all pass, clippy clean, fmt clean, migrations diff empty.

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/google_adc.rs supervisor/src/lib.rs
git commit -m "feat(supervisor): add Google ADC credential model and resolution"
```

---

### Task 2: External-account validation, subject sources, and STS exchange

**Files:**
- Modify: `supervisor/src/google_adc.rs`
- Test: `supervisor/src/google_adc.rs` tests

**Interfaces:**
- Consumes: T1 types and `GoogleHttp`/`HttpRequest`/`run_http_blocking`.
- Produces:
  - `pub fn external_account_validate(cred: &ExternalAccountFields) -> Result<(), String>`
  - `pub fn external_account_source_token(cred: &ExternalAccountFields, http: &dyn GoogleHttp) -> Result<String, String>`
  - `pub fn external_account_exchange(cred: &ExternalAccountFields, subject_token: &str, http: &dyn GoogleHttp, now: i64) -> Result<GoogleAccessToken, String>`
  - `pub fn sts_exchange(form: &[(String, String)], token_url: &str, http: &dyn GoogleHttp) -> Result<GoogleAccessToken, String>`
  - `pub fn sts_refresh(refresh_token: &str, client_id: &str, client_secret: &str, token_url: &str, style: i64, http: &dyn GoogleHttp) -> Result<GoogleAccessToken, String>`
  - `pub fn exec_source_token(exec: &ExecutableSource, format: &SourceFormat, now: i64) -> Result<String, String>`
  - `pub fn parse_executable_response(raw: &str, output_file: Option<&str>, now: i64) -> Result<GoogleAccessToken, String>`
  - `pub fn impersonate_access_token(url: &str, source_token: &str, lifetime: i64, delegates: &[String], scopes: &[String], http: &dyn GoogleHttp) -> Result<GoogleAccessToken, String>`
- Error strings are exactly those in the oracle notes (prefix `oauth2/google/externalaccount: ` etc.).

- [ ] **Step 1: Write failing tests**

```rust
#[test] fn external_account_validation_errors()
// "Audience must be set" (prefixed "oauth2/google/externalaccount: "? Pin exactly:
// audience empty -> "Audience must be set"; subject_token_type empty -> "Subject token type must be set";
// workforce_pool_user_project set with non-workforce audience ->
// "oauth2/google/externalaccount: Workforce pool user project should not be set for non-workforce pool credentials";
// missing credential_source -> "oauth2/google/externalaccount: One of CredentialSource, SubjectTokenSupplier, or AwsSecurityCredentialsSupplier must be set"
// (only the Go-one-of check is representable; ADC always supplies credential_source).
#[test] fn file_source_json_text_and_errors()
// missing file -> "oauth2/google/externalaccount: failed to open credential file \"<path>\"";
// malformed json -> "... failed to unmarshal subject token file: ...";
// missing field -> "... provided subject_token_field_name not found in credentials";
// non-string -> "... improperly formatted subject token";
// text/empty format returns trimmed bytes; unsupported format -> "... invalid credential_source file format type".
#[test] fn url_source_headers_status_and_cap()
// non-2xx -> "... status code 403: forbidden\n"; request headers from format.headers are sent;
// json/text parsing matches file source; 1 MiB body cap error -> "... invalid body in subject token URL query: ...".
#[test] fn executable_source_requires_allow_env_and_parses()
// GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES != "1" -> exact refusal;
// empty command -> "oauth2/google/externalaccount: missing `command` field — executable command must be provided";
// timeout_millis 4999/120001 -> "... invalid `timeout_millis` field — executable timeout must be between 5 and 120 seconds";
// command split on whitespace (strings.Fields), no shell; env contains AUDIENCE/TOKEN_TYPE/INTERACTIVE=0;
// stdout trimmed wins over stderr; exit code error -> "... executable command failed with exit code <n>";
// timeout -> "... executable command failed: ..."; output_file cache hit/unreadable/missing/empty behavior.
#[test] fn executable_response_validation_and_token_types()
// version 2 -> "response contains unsupported version: 2"; success=false without error/message;
// success=false with code/message -> "response contains unsuccessful response: (<code>) <message>";
// token_type urn:ietf:params:oauth:token-type:jwt and id_token require id_token,
// saml2 requires saml_response, unknown type -> unsupported token type;
// expires_at in past -> "oauth2/google/externalaccount: the token returned by the executable is expired";
// missing "token_type" -> missing `"token_type"` field.
#[test] fn sts_exchange_form_and_errors()
// form has audience, grant_type=urn:ietf:params:oauth:grant-type:token-exchange,
// requested_token_type=urn:ietf:params:oauth:token-type:access_token, subject_token_type, subject_token, scope joined by space,
// options={"userProject":"..."} only when workforce_pool_user_project non-empty and client_id empty;
// non-HTTPS token_url default for external_account is "https://sts.<universe_domain>/v1/token";
// expires_in <= 0 -> "oauth2/google/externalaccount: got invalid expiry from security token service";
// invalid JSON -> "oauth2/google: failed to unmarshal response body from Secure Token Server: ...";
// non-2xx -> "oauth2/google: status code <n>: <body>".
#[test] fn sts_refresh_form_and_auth_styles()
// form grant_type=refresh_token&refresh_token=...; style 1 sends Basic base64(client_id:client_secret);
// style 2 sends client_id/client_secret in body; expires_in < 0 -> "oauth2/google: got invalid expiry from security token service".
#[test] fn impersonation_posts_json_and_parses_rfc3339()
// body {"delegates":[...],"lifetime":"3600s","scope":"..."} with Content-Type: application/json and Authorization Bearer;
// response {accessToken, expireTime}; errors include "oauth2/google: unable to parse expiry: ...".
```
Use a scripted `MockGoogleHttp { seen: Mutex<Vec<HttpRequest>>, replies: Mutex<VecDeque<Result<HttpResponse,String>>> }` test helper in the module.

- [ ] **Step 2: Run `cargo test ... google_adc::tests::external` and confirm failures**

- [ ] **Step 3: Implement the functions in `google_adc.rs`**

Source selection for `external_account_source_token`: if `credential_source.file` non-empty use file; else if `url` non-empty use URL; else if `executable` present use executable; else if `environment_id` starts with `aws` delegate to T3's AWS source (return `"oauth2/google/externalaccount: unsupported environment_id"` until T3 lands, then wire); else return the validation error.
- File: `std::fs::read` then truncate to 1 MiB (Go `io.LimitReader` silently caps), `trim` ASCII whitespace; format type `json` extracts field with string check, `text`/empty returns trimmed text, else format error.
- URL: GET with configured headers; non-2xx error includes status and body; cap is `max_body = 1<<20` and the production HTTP layer errors with a read error mapped to the pinned message.
- Executable: gate env equals `"1"`; split command with `split_whitespace`; timeout clamp validation `5_000..=120_000` default `30_000`; spawn with `std::process::Command`, env keys per oracle, optional `GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL` derived by regex `^https://iamcredentials\..+/v1/projects/-/serviceAccounts/(.*@.*):generateAccessToken$`, optional `GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE`; enforce timeout by `wait_timeout` loop (poll `try_wait` 10ms, kill on timeout); response parsing reads stdout trimmed, else stderr trimmed; cache: if output file non-empty and readable non-empty, parse it first; expired/non-cacheable errors re-run once.
- `parse_executable_response`: require `version == 1`, `success` bool pointer, `token_type`; field names per Go `executableResponse` (`version`, `success`, `token_type`, `expiration_time`, `error`, `message`, `id_token`, `saml_response`, `access_token`). Expiration RFC3339 parse at execution step.
- STS exchange: form-urlencoded body, headers `Content-Type: application/x-www-form-urlencoded`, `x-goog-api-client`, `Content-Length`; parse `{access_token, expires_in, token_type, refresh_token, id_token, scope}`; expiry `now + expires_in`; return `GoogleAccessToken`.
- Impersonation: POST JSON, cap 1 MiB, parse `expireTime` RFC3339 using `httpdate`? No: write a small RFC3339 parse helper `parse_rfc3339_unix(&str) -> Result<i64, String>` handling `YYYY-MM-DDTHH:MM:SS(.nnnnnnnnn)?(Z|±HH:MM)` with leap-day validation; reuse it in T4/T7.
- `sts_refresh`: handles auth style 0/1/2 per oracle; response parse identical to exchange.

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/google_adc.rs
git commit -m "feat(supervisor): add Google external-account sources and STS exchange"
```

---

### Task 3: Shared SigV4 core and Google external-account AWS source

**Files:**
- Create: `supervisor/src/sigv4.rs`
- Modify: `supervisor/src/lib.rs` (add `pub mod sigv4;`), `supervisor/src/bedrock_provider.rs` (delegate `sign_sigv4_headers`), `supervisor/src/google_adc.rs` (AWS source)
- Test: `supervisor/src/sigv4.rs`, `supervisor/src/google_adc.rs`, keep `bedrock_provider` SigV4 tests green

**Interfaces:**
- Consumes: `hmac`, `sha2`, `base64`? (hex via hand-rolled lowercase hex), `SigV4Credentials` (move or re-export).
- Produces in `sigv4.rs`:
  - `pub struct SigV4SignInput<'a> { pub method: &'a str, pub url: &'a str, pub headers: &'a [(String, String)], pub body: &'a [u8], pub region: &'a str, pub service: &'a str, pub amz_date: &'a str, pub credentials: &'a Sv4Credentials }`
  - `pub struct Sv4Credentials { pub access_key_id: String, pub secret_access_key: String, pub session_token: Option<String> }` (kept as a type alias/reexport of `bedrock_provider::SigV4Credentials` to avoid duplicate; `pub use crate::bedrock_provider::SigV4Credentials;`)
  - `pub fn host_from_url(url: &str) -> String` (scheme stripped, path stripped, port kept)
  - `pub fn canonical_path(raw_path: &str) -> String` (percent-encode as SigV4 URI, empty -> "/")
  - `pub fn canonical_query(raw_query: &str) -> String` (split `&`, sort by key then value, re-encode)
  - `pub fn sign_headers(input: &SigV4SignInput) -> Vec<(String, String)>` returning `Host`, optional `X-Amz-Security-Token`, `X-Amz-Date`, `Authorization`, sorted by lowercase header name for signing and preserving caller-provided headers in canonicalization; implement payload hash SHA-256 hex, `x-amz-content-sha256` only when caller supplied it.
  - `pub fn go_query_escape(value: &str) -> String` (unreserved `A-Z a-z 0-9 - _ . ~`; space `+`; other bytes `%XX` uppercase)
  - `pub fn hex_lower(bytes: &[u8]) -> String`
- `bedrock_provider::sign_sigv4_headers` keeps its existing signature/body behavior but builds a `SigV4SignInput` with `service = "bedrock"` and delegates; existing `bedrock_provider` tests must pass unchanged.
- In `google_adc.rs`:
  - `pub fn aws_subject_token(source: &AwsCredentialSource, audience: &str, http: &dyn GoogleHttp, now: i64) -> Result<String, String>`
  - `pub fn aws_region_and_credentials(source: &AwsCredentialSource, http: &dyn GoogleHttp) -> Result<(String, Sv4Credentials), String>` (env-first, region URL, IMDSv1/v2 rules)

- [ ] **Step 1: Write failing tests**

```rust
// sigv4.rs
#[test] fn go_query_escape_matches_go_url_query_escape()
// "a b~c/d" -> "a+b~c%2Fd"; "é" -> "%C3%A9".
#[test] fn sigv4_canonical_request_matches_go_vector()
// Known AWS SigV4 test vector (fixed access key/secret/date/region/service) produces exact Authorization header.
#[test] fn sigv4_signs_host_and_session_token_when_present()
// output contains ("Host", host), ("X-Amz-Security-Token", tok), ("X-Amz-Date", amz), ("Authorization", starts with "AWS4-HMAC-SHA256 Credential=")
// and a request with no session token omits X-Amz-Security-Token.
// google_adc.rs
#[test] fn aws_environment_id_version_is_validated()
// "aws1" ok; "aws2" -> "oauth2/google/externalaccount: aws version '2' is not supported in the current build".
#[test] fn aws_region_prefers_env_then_region_url_then_errors()
// AWS_REGION, else AWS_DEFAULT_REGION, else GET region_url; response "us-east-2b\n" -> "us-east-2";
// missing both and empty region_url -> "oauth2/google/externalaccount: unable to determine AWS region";
// non-200 -> "oauth2/google/externalaccount: unable to retrieve AWS region - <body>".
#[test] fn aws_env_credentials_avoid_imds()
// AWS_ACCESS_KEY_ID+AWS_SECRET_ACCESS_KEY (+AWS_SESSION_TOKEN) present => no IMDS request.
#[test] fn aws_imds_v2_token_and_missing_credentials()
// PUT imdsv2_session_token_url with X-aws-ec2-metadata-token-ttl-seconds: 300;
// subsequent GETs carry X-aws-ec2-metadata-token; non-200 token -> "... unable to retrieve AWS session token - <body>";
// missing keys -> "... missing AccessKeyId credential" / "... missing SecretAccessKey credential".
#[test] fn aws_subject_token_matches_go_sorted_escaped_json()
// POST regional_cred_verification_url with {region} substituted; body empty; header x-goog-cloud-target-resource set when audience non-empty;
// decoded JSON has url, method "POST", headers array sorted by (key, value) containing Host, X-Amz-Date, Authorization and
// optional X-Amz-Security-Token and X-Goog-Cloud-Target-Resource; then go_query_escape applied to the compact JSON.
```
`SigV4SignInput` returns headers to merge into the request; for the AWS subject token the JSON `headers` array includes every request header Go's `req.Header` holds, including `Host` (set explicitly as a header entry) and the `x-goog-cloud-target-resource` header, sorted with `sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)))`, serialized via `serde_json::to_string` of `{"url":...,"method":"POST","headers":[{"key":...,"value":...}]}` (field order exactly as Go struct: url, method, headers; header object key, value).

- [ ] **Step 2: Run `cargo test ... sigv4` and confirm failure**

- [ ] **Step 3: Implement**

- `sign_headers` algorithm: canonical request `METHOD\ncanonical_path\ncanonical_query\ncanonical_headers\nsigned_headers\npayload_hash`; canonical headers lowercase names trimmed/collapsed spaces, each ending `\n`, sorted; signed headers `;`-joined; string to sign `AWS4-HMAC-SHA256\n<amz_date>\n<date>/<region>/<service>/aws4_request\n<sha256(canonical_request) hex>`; key derivation HMAC-SHA256 chain with `"AWS4" + secret`; signature hex; Authorization `AWS4-HMAC-SHA256 Credential=<ak>/<scope>, SignedHeaders=<signed>, Signature=<sig>`. Include `host` in canonical headers even when caller didn't set `Host`, and emit `Host` in returned headers. Never sign or include `Authorization` twice.
- Azure? Not relevant. Keep `amz_date` format `YYYYMMDDTHHMMSSZ` provided by caller; add helper `pub fn format_amz_date(unix_secs: i64) -> String` using existing UTC conversion or a small civil-date function.
- AWS source: `environment_id` must be `aws` + digits; version must be 1. Region env first (`AWS_REGION`, `AWS_DEFAULT_REGION`) when either env region is present, else region_url GET. Credentials env first (both access key and secret non-empty), optional `AWS_SESSION_TOKEN`. Otherwise IMDS: base URL `http://169.254.169.254` with `AWS_EC2_METADATA_SERVICE_ENDPOINT` override; if `imdsv2_session_token_url` set, PUT it with TTL header 300 and use token; fetch `/latest/meta-data/iam/security-credentials/` then `/latest/meta-data/iam/security-credentials/<role>` parsing JSON `{AccessKeyId, SecretAccessKey, Token}`; errors per oracle; 1 MiB caps. Security check: never send the session token to a host other than the metadata endpoint.
- Subject token sign input: `method="POST"`, `url` substituted `{region}`, body `[]`, service = first host label (`sts`), region = resolved region, headers `x-goog-cloud-target-resource: audience` appended when audience non-empty, `amz_date = format_amz_date(now)`, credentials. Merge signing headers into request headers without duplicates (replace same-name case-insensitively). Build slice of `(String,String)` including `Host`, sign, merge, sort all entries, serialize, escape.

- [ ] **Step 4: Run the task gate (existing Bedrock tests must stay green)**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/sigv4.rs supervisor/src/lib.rs supervisor/src/bedrock_provider.rs supervisor/src/google_adc.rs
git commit -m "feat(supervisor): add shared SigV4 core and Google AWS source"
```

---

### Task 4: Unified Google token-source dispatch and Vertex/provider wiring

**Files:**
- Modify: `supervisor/src/google_adc.rs` (dispatch + refresh/impersonation/metadata token sources, production HTTP)
- Modify: `supervisor/src/google_provider.rs` (`VertexMode`, `with_vertex`, `resolve_vertex_credentials`, token issuance, tests)
- Modify: `supervisor/src/anthropic_provider.rs` (`with_vertex` parameter type if changed)
- Modify: `supervisor/src/provider.rs` (import `resolve_google_credentials`, Vertex resolution, `ResolvedProviderConfig`)
- Modify: `docs/plans/rust-execution-supervisor.md` (remove now-closed Vertex subset note; add ConfigFromJSON/HOME narrowing)
- Test: `google_provider.rs`, `provider.rs`, `google_adc.rs`

**Interfaces:**
- Consumes: T1–T3.
- Produces:
  - `pub fn token_for_credentials(credentials: &GoogleCredentials, http: &dyn GoogleHttp, now: i64) -> Result<GoogleAccessToken, String>` in `google_adc.rs`
  - `pub fn cache_token_if_needed(...)` is not introduced; caching stays in `VertexMode`/provider layer.
  - `pub(crate) fn google_http() -> &'static dyn GoogleHttp` (or construct per call `ReqwestGoogleHttp`) — production callers use `run_http_blocking(|| ...)` where a client call is needed from async/sync provider code.
  - `GoogleCredentials::sa_fields(&self) -> Option<&ServiceAccountFields>`
  - `GoogleCredentials::token_source_kind(&self) -> &'static str`
  - In `google_provider.rs`: `VertexMode { pub credentials: GoogleCredentials, pub project: String, pub location: String, pub cache: Arc<tokio::sync::Mutex<Option<(String, String, i64)>>> }` (cache holds access token, token type, expiry); `with_vertex(credentials: GoogleCredentials, project: String, location: String)`.
  - `resolve_vertex_credentials() -> Result<GoogleCredentials, String>` delegates to `resolve_google_credentials()`.
  - `pub fn well_known_adc_path(home: &str) -> String` is superseded by `google_adc` helpers; keep a thin wrapper for the existing test or update the test.
- Dispatch semantics (`token_for_credentials`):
  - `ServiceAccount`/`GdchServiceAccount`: sign RS256 JWT with `iss=client_email`, `scope=https://www.googleapis.com/auth/cloud-platform`, `aud=token_uri default https://oauth2.googleapis.com/token`, `iat`, `exp=iat+3600`, optional `sub` none; POST form `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion=<jwt>`; reuse existing `exchange_vertex_token` logic moved/shared; errors pinned by existing Vertex tests plus Go `jwt` errors; token_uri env override `CRUSH_GOOGLE_TOKEN_URL` still applies only at provider exchange layer (keep current behavior for SA).
  - `AuthorizedUser`: refresh POST to `token_uri` (default `https://oauth2.googleapis.com/token`) form `grant_type=refresh_token&refresh_token=...` plus `client_id`/`client_secret` in params (AuthStyleInParams); rotate refresh token if response carries one; error surface.
  - `ExternalAccount`: validate, source token, STS exchange; if `service_account_impersonation_url` non-empty, then impersonate with configured scopes (STS exchange uses `["https://www.googleapis.com/auth/cloud-platform"]`); errors wrapped per oracle; subject-token sources file/url/executable/aws.
  - `ExternalAccountAuthorizedUser`: validate required refresh fields with exact errors `oauth2/google: Token should be created with fields to make it valid (\`token\` and \`expiry\`), or fields to allow it to refresh (\`refresh_token\`, \`token_url\`, \`client_id\`, \`client_secret\`).` / `oauth2/google: The credentials do not contain the necessary fields need to refresh the access token. You must specify refresh_token, token_url, client_id, and client_secret.`; refresh with `sts_refresh(..., style=1)` (Basic auth header), rotate refresh token; token style: Go uses `stsexchange` with `AuthStyleInHeader`.
  - `ImpersonatedServiceAccount`: recursively `token_for_credentials(source)`, then impersonate POST JSON `{ "delegates" if non-empty, "lifetime":"<n>s", "scope"? }`; lifetime default 3600; use configured impersonation lifetime; parse `{accessToken, expireTime}`; errors per oracle.
  - `Metadata`: `metadata_token(http, "default", &["https://www.googleapis.com/auth/cloud-platform"], now)` (scopes empty => omit query? Go joins scopes; pin with test `?scopes=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcloud-platform`).
- Provider wiring:
  - `resolve_provider_config_with_effort` Vertex block: replace `resolve_vertex_credentials()` type use; project resolution: `credentials.sa_project()` for all types (SA `project_id` else `quota_project_id`; external account `quota_project_id`; authorized_user `quota_project_id`); keep existing env/entry/base precedence order unchanged.
  - `VertexMode` token path: if cached non-expired (with 60s buffer) return; else `run_http_blocking(|| token_for_credentials(&credentials, &ReqwestGoogleHttp::new(), now))` while holding cache mutex; store `(access_token, token_type, expires_at)`; `vertex_access_token` returns `(token, token_type)`; `anthropic_provider`/`google_provider` header uses returned type (`Bearer` default when empty). Keep refresh-buffer semantics `expires_at - 60`.
  - `google_provider.rs` `VertexCredentials`: remove or retain only as an internal SA projection? Remove public `VertexCredentials` and its parse/`sa_project`/Debug; replace tests with `GoogleCredentials` tests. Update `provider.rs` imports: `GoogleCredentials, parse_vertex_project_location, resolve_google_credentials`. The existing `vertex_sa_parse_rejects_authorized_user_type` test is replaced by `google_credentials_accepts_authorized_user_and_external_types`; `vertex_sa_parse_*` tests migrate to `google_adc` parser tests; `vertex_sa_jwt_signs_and_verifies_with_test_public_key` moves to `google_adc`/token helper or stays using `ServiceAccountFields`.
  - Off-runtime: every production token call that can perform HTTP must use `run_http_blocking`, including `resolve_google_credentials()` metadata probe inside synchronous resolution called from async dispatch; add regression test that calls `resolve_provider_config_with_effort`/token helper inside `#[tokio::test]` against a loopback mock and assert no panic.
- Non-port documentation: in `google_adc.rs` module docs and `docs/plans/rust-execution-supervisor.md`, state `ConfigFromJSON` web/installed `client_credentials.json` is attempted first by Go and returns a browser authhandler token source; the supervisor never opens a browser, so such files fail with the unsupported credential type message naming the browser flow; HOME env only for well-known ADC.

- [ ] **Step 1: Write failing tests**

```rust
// google_adc.rs
#[test] fn dispatch_authorized_user_refreshes_and_rotates_refresh_token()
#[test] fn dispatch_external_account_runs_source_sts_and_impersonation()
#[test] fn dispatch_external_account_authorized_user_uses_basic_auth_and_rotates()
#[test] fn dispatch_impersonated_sources_recursively_then_impersonates()
#[test] fn dispatch_gdch_service_account_uses_jwt_flow()
#[test] fn dispatch_metadata_source_returns_metadata_token()
#[test] fn token_for_credentials_validation_errors_match_go()
// external_account_authorized_user missing refresh fields -> exact two strings.
// google_provider.rs / provider.rs
#[test] fn google_credentials_accepts_authorized_user_and_external_types()
#[test] fn vertex_resolution_uses_google_credentials_types()
// env-file authorized_user/adc metadata resolve into provider config; project from quota_project_id.
#[test] fn http_off_runtime_thread_does_not_panic()
// #[tokio::test] resolve_vertex_credentials or token_for_credentials against loopback server.
```
Mock HTTP via scripted `GoogleHttp` and, for the off-runtime test, a Tokio `TcpListener` HTTP/1.1 loopback server returning JSON.

- [ ] **Step 2: Run google/provider tests and confirm failures**

- [ ] **Step 3: Implement dispatch and rewiring**

Preserve existing provider resolution error wrapping (`vertex_credentials_error(provider_id, gap)`). Update all compile sites (`anthropic_provider::with_vertex`, `provider.rs` `ResolvedProviderConfig.vertex_credentials` type becomes `Option<GoogleCredentials>` and Debug redaction remains manual/derived through `GoogleCredentials` Debug). Ensure `ResolvedProviderConfig` clone works (`GoogleCredentials: Clone`).

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/google_adc.rs supervisor/src/google_provider.rs supervisor/src/anthropic_provider.rs supervisor/src/provider.rs docs/plans/rust-execution-supervisor.md
git commit -m "feat(supervisor): dispatch all Google credential token sources"
```

---

### Task 5: Bedrock profile chain completeness and IMDS IPv6 endpoint mode

**Files:**
- Create: `supervisor/src/aws_endpoints.rs`
- Modify: `supervisor/src/lib.rs` (add `pub mod aws_endpoints;`)
- Modify: `supervisor/src/bedrock_provider.rs` (`CredentialLeg`, `SharedProfile`, `load_shared_profile`, `parse_ini`, chain resolution, STS legs, `CredentialChainCtx`, IMDS endpoint resolution, tests)
- Test: `supervisor/src/aws_endpoints.rs`, `supervisor/src/bedrock_provider.rs`

**Interfaces:**
- Consumes: `sigv4`, existing `run_remote`/`remote_client`/`http_do`.
- Produces:
  - `aws_endpoints.rs`:
    - `pub fn partition_for_region(region: &str) -> &'static str` (`"aws-cn"` for `cn-*` and `cn-*` prefixes; `"aws-us-gov"` for `us-gov-*`; else `"aws"`)
    - `pub fn sts_endpoint(region: &str) -> String` (aws: `https://sts.{r}.amazonaws.com`; aws-cn: `https://sts.{r}.amazonaws.com.cn`; aws-us-gov: `https://sts.{r}.amazonaws.com`)
    - `pub fn sso_portal_endpoint(region: &str) -> String` (aws: `https://portal.sso.{r}.amazonaws.com`; aws-cn: `https://portal.sso.{r}.amazonaws.com.cn`; aws-us-gov: `https://portal.sso.{r}.amazonaws.com`)
    - `pub fn sso_oidc_endpoint(region: &str) -> String` (aws: `https://oidc.{r}.amazonaws.com`; aws-cn: `https://oidc.{r}.amazonaws.com.cn`; aws-us-gov: `https://oidc.{r}.amazonaws.com`)
    - `pub fn signin_endpoint(region: &str) -> String` (aws: `https://{r}.signin.aws.amazon.com`; aws-cn: `https://{r}.signin.amazonaws.cn`; aws-us-gov: `https://{r}.signin.amazonaws-us-gov.com`) — used by T7.
  - `bedrock_provider.rs`:
    - `CredentialLeg` variants extended and `ORDER` becomes:
      `[SnapshotBearer, EnvBearer, EnvStatic, EnvWebIdentity, ProfileStatic, ProfileWebIdentity, ProfileRoleAssume, Sso, Login, CredentialProcess, ContainerCredentials, Imds]`; update any test asserting `ORDER`.
    - `SharedProfile` gains fields: `web_identity_token_file: String`, `role_arn: String`, `external_id: String`, `role_session_name: String`, `duration_seconds: Option<i64>`, `credential_source: String`, `source_profile: String`, `login_session: String`, plus existing fields; manual redacted Debug covers all secrets.
    - `load_shared_profile(profile: &str)` reads `AWS_CONFIG_FILE` / `AWS_SHARED_CREDENTIALS_FILE` (existing loader) parsing `[profile <name>]` and `[<name>]` sections plus `sso-session <name>` and `login_session` references already used by SSO.
    - `pub(crate) fn resolve_profile_chain(profile: &str, ctx: &CredentialChainCtx, http: &dyn GoogleHttp? no — use existing HTTP)` reuse existing transport. Keep existing function signatures where tests call them; add internal helpers.
    - `pub enum StsAssumeRoleOutcome { Credentials(SigV4Credentials), }` not required; add:
      - `pub(crate) fn sts_assume_role(role_arn: &str, session_name: &str, external_id: &str, duration_seconds: Option<i64>, region: &str, source: &SigV4Credentials, http: &dyn BedrockHttp, now: i64) -> Result<SigV4Credentials, String>`
      - `pub(crate) fn sts_assume_role_web_identity(role_arn: &str, session_name: &str, web_identity_token: &str, duration_seconds: Option<i64>, region: &str, http: &dyn BedrockHttp, now: i64) -> Result<SigV4Credentials, String>`
      - where `BedrockHttp` is the existing remote closure abstraction (adapt to a trait `pub(crate) trait BedrockHttp: Send + Sync { fn send(&self, method: &str, url: &str, headers: Vec<(String,String)>, body: Vec<u8>, timeout: Duration) -> Result<HttpResponse,String>; }`, with production adapter over `remote_client` and `reqwest`; reuse `HttpResponse` from `google_adc` or define a shared `supervisor/src/http_types.rs`? Keep `google_adc::HttpResponse` and re-export it from `google_adc`; bedrock imports it; T2/T3 already use it).
  - IMDS endpoint helper `pub(crate) fn imds_base_url(env: &dyn Fn(&str)->Option<String>) -> (String, &'static str)`:
    - `AWS_EC2_METADATA_SERVICE_ENDPOINT` non-empty overrides everything (mode label `"custom"`);
    - else `AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE` == `"IPv6"` (case-insensitive? SDK accepts `IPv6`/`IPv4`, exact values `IPv6`/`IPv4`; invalid value is an error `invalid ec2 imds endpoint mode, must be either IPv4 or IPv6`) => `http://[fd00:ec2::254]`; else `http://169.254.169.254`.
- Chain details (match Go SDK config `resolve_credentials.go`):
  - Env static first; then env web identity when `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN` are set (session name `AWS_ROLE_SESSION_NAME` else `<unix nanoseconds>` string; `AssumeRoleWithWebIdentity` STS XML `2011-06-15`).
  - Profile selection: `AWS_PROFILE`/`AWS_DEFAULT_PROFILE` or `"default"`. Within the selected profile, precedence: `source_profile` recursion -> static keys -> `credential_source` (`Environment`/`EcsContainer`/`Ec2InstanceMetadata`; unknown -> Go error `credential_source values must be EcsContainer, Ec2InstanceMetadata, or Environment`; Ecs needs `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `AWS_CONTAINER_CREDENTIALS_FULL_URI`) -> `web_identity_token_file` -> SSO -> `login_session` -> `credential_process` -> container env -> IMDS.
  - `role_arn` present with resolved source wraps with `sts_assume_role` using `role_session_name` else `aws-go-sdk-<unix nanos>`, `external_id`, `duration_seconds`; `duration_seconds` must be > 900 if set (SDK rejects shorter with a validation error — pin `duration_seconds must be greater than 15 minutes`? verify SDK text: use `"invalid duration_seconds: must be greater than 900"`? The SDK `AssumeRoleInput` validation is min 900; use error `"duration_seconds must be at least 900"`); session name charset/length errors from SDK not reproduced unless tests pin; keep basic.
  - `source_profile` recursion depth cap 10; cycle -> error `source_profile cycle`. Unknown source profile -> `profile <name> not found` (document if Go text differs; pin exact Go SDK `failed to get shared config profile, <name>`? Use Go's `failed to get shared config profile, <name>`).
  - STS XML hand-rolled extraction: `AssumeRole`/`AssumeRoleWithWebIdentity` POST `Action=AssumeRole&Version=2011-06-15&RoleArn=...&RoleSessionName=...` form-urlencoded (plus `ExternalId`, `DurationSeconds`); response XML tags `Credentials/AccessKeyId`, `SecretAccessKey`, `SessionToken`, `Expiration`; extract without a new crate using a tag scanner that handles namespaces/whitespace; missing tag -> error naming the tag. Sign AssumeRole request with source SigV4 (`service="sts"`, `region` resolved).
  - Web identity STS request is unsigned (no Authorization header) with `Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn=...&RoleSessionName=...&WebIdentityToken=...`.
  - IMDS: GET `/latest/meta-data/iam/security-credentials/` then role doc `/latest/meta-data/iam/security-credentials/<role>` parsing `AccessKeyId`, `SecretAccessKey`, `Token`; apply IMDSv2 token flow when `AWS_EC2_METADATA_V1_DISABLED=true` or token endpoint enabled (existing behavior — extend with endpoint base from helper; keep existing tests).

- [ ] **Step 1: Write failing tests**

```rust
// aws_endpoints.rs
#[test] fn partition_endpoints_cover_commercial_cn_and_gov()
// assert exact strings for us-east-1, cn-north-1, us-gov-west-1 for sts/sso/sso_oidc/signin.
// bedrock_provider.rs
#[test] fn profile_web_identity_token_assumes_role_and_parses_sts_xml()
#[test] fn profile_role_arn_wraps_static_source_with_assume_role()
// form contains RoleArn, RoleSessionName default "aws-go-sdk-<nanos>", ExternalId and DurationSeconds when set;
// returned credentials used for signing; source Authorization signed for sts service.
#[test] fn profile_credential_source_variants_and_unknown_error()
// Environment/EcsContainer/Ec2InstanceMetadata resolve; unknown -> "credential_source values must be EcsContainer, Ec2InstanceMetadata, or Environment".
#[test] fn env_web_identity_precedes_profile_and_uses_nano_session_name()
#[test] fn login_session_profile_stays_stubbed_none_until_registered()
// existing test remains; a login_session set without token resolves Login leg to None.
#[test] fn imds_ipv6_mode_and_custom_endpoint_precedence()
// AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE=IPv6 -> "http://[fd00:ec2::254]";
// AWS_EC2_METADATA_SERVICE_ENDPOINT=http://127.0.0.1:port wins regardless of mode; invalid mode -> exact SDK error.
#[test] fn source_profile_cycle_is_rejected()
```
Use existing mock HTTP server helpers in `bedrock_provider.rs` tests.

- [ ] **Step 2: Run failing tests**

- [ ] **Step 3: Implement**

Share `HttpResponse` shape; if `google_adc::HttpResponse` lacks status reason phrase, add it as `pub status_text: String` in T1 now (update T1 interfaces; body/status are used). Bedrock response error mapping follows existing code; STS XML errors use Go `sts` smithy deserialization error prefix only where existing tests demand; otherwise deterministic message naming missing field.

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/aws_endpoints.rs supervisor/src/lib.rs supervisor/src/bedrock_provider.rs
git commit -m "feat(supervisor): complete Bedrock profile chain and IMDS endpoint modes"
```

---

### Task 6: Bedrock SSO partition endpoints and expired-session fall-through

**Files:**
- Modify: `supervisor/src/bedrock_provider.rs` (`resolve_sso_leg`, `sso_refresh`, `sso_portal_exchange`, `CredentialChainCtx`, tests)
- Modify: `supervisor/src/aws_endpoints.rs` (frozen endpoints tests)
- Test: `bedrock_provider.rs` SSO tests

**Interfaces:**
- Consumes: `aws_endpoints::{sso_portal_endpoint, sso_oidc_endpoint}`; existing `sso_cache_path`, `sso_refresh`, `sso_portal_exchange`.
- Produces:
  - `CredentialChainCtx` keeps fields; add `pub sso_oidc_endpoint_override: Option<String>` and `pub sso_portal_endpoint_override: Option<String>` for tests, default `None` uses `aws_endpoints`.
  - `pub(crate) fn sso_registration_url(region: &str) -> String` -> `format!("{}/client/register", sso_oidc_endpoint(region))` with `oidc.<region>.amazonaws.com/client/register` shape per SDK (`oidc_endpoint` already full URL; path `/client/register`).
  - `pub(crate) fn sso_device_auth_url(region: &str, client_id: &str, client_secret: &str) -> String` -> `.../device_authorization` with form? Existing implementation may use `sso_portal_base`; keep existing API where tests call it, only swap base derivation.
- Semantics:
  - Region extraction for SSO sessions: `sso_session.region`/`sso_region`; fallback profile region. Endpoint derived from `aws_endpoints` (not hardcoded `portal.sso.<region>.amazonaws.com`).
  - Expired cached token without registration (`clientId`, `clientSecret`, `refreshToken`) for session-form SSO must not call the portal; return `Ok(None)` so chain falls through to the next leg (existing test `sso_expired_without_registration_makes_no_portal_call` stays; add partition variants).
  - With registration: POST `{portal}/token?grant_type=refresh_token`? Keep existing endpoint path; only base URL changes. Any test asserting URL updates to endpoint helper.

- [ ] **Step 1: Write failing tests**

```rust
#[test] fn sso_refresh_uses_partition_portal_endpoints()
// region cn-north-1 -> https://portal.sso.cn-north-1.amazonaws.com.cn/...;
// region us-gov-west-1 -> https://portal.sso.us-gov-west-1.amazonaws.com/...;
// region eu-west-1 -> https://portal.sso.eu-west-1.amazonaws.com/...
#[test] fn sso_oidc_registration_uses_partition_oidc_endpoints()
// cn-north-1 -> https://oidc.cn-north-1.amazonaws.com.cn/client/register; gov -> https://oidc.us-gov-west-1.amazonaws.com/client/register.
#[test] fn sso_expired_without_registration_falls_through_in_all_partitions()
```
- [ ] **Step 2: Run failing tests**

- [ ] **Step 3: Implement endpoint derivation and keep refresh cache writes (tmp+rename preserving mode) intact**

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/bedrock_provider.rs supervisor/src/aws_endpoints.rs
git commit -m "feat(supervisor): use partition-aware SSO endpoints"
```

---

### Task 7: Bedrock `aws login` session credential leg with DPoP

**Files:**
- Create: `supervisor/src/aws_login.rs`
- Modify: `supervisor/src/lib.rs` (add `pub mod aws_login;`), `supervisor/src/bedrock_provider.rs` (`CredentialLeg::Login` wiring, `SharedProfile.login_session` -> cache path, context field for login cache dir/signin base overrides)
- Test: `supervisor/src/aws_login.rs`, `bedrock_provider.rs`

**Interfaces:**
- Consumes: `ring::{signature::EcdsaKeyPair, signature::ECDSA_P256_SHA256_FIXED_SIGNING, rand::SystemRandom, signature::KeyPair}`, `base64::engine::general_purpose::URL_SAFE_NO_PAD`, `sha2`, `aws_endpoints::signin_endpoint`, `workspace::new_uuid`, `serde_json`.
- Produces in `aws_login.rs`:
  - `pub const LOGIN_TOKEN_VERSION: &str = "1.0";` (if token files carry version; parse tolerantly)
  - `pub struct LoginToken { pub access_key_id: String, pub secret_access_key: String, pub session_token: String, pub account_id: String, pub expires_at: String, pub token_type: String, pub refresh_token: String, pub identity_token: String, pub client_id: String, pub dpop_key: String, pub sign_in_region: String }`
  - `pub struct LoginCredentials { pub credentials: crate::bedrock_provider::SigV4Credentials, pub account_id: String, pub expires_at: i64 }`
  - `pub fn standard_cached_token_filepath(session: &str, cache_dir: Option<&str>, home: Option<&str>) -> Result<std::path::PathBuf, String>`
    - trim `session`; if `cache_dir` non-empty use it; else if `home` non-empty `home/.aws/login/cache`; else error `user home dir is blank`.
  - `pub fn token_filepath(cache_dir: &str, session: &str) -> std::path::PathBuf` -> `<cache_dir>/<lowercase hex sha256(session)>.json`
  - `pub fn parse_login_token(raw: &str) -> Result<LoginToken, String>`
  - `pub fn validate_login_token(token: &LoginToken) -> Result<(), String>` with order and texts:
    `missing accessToken`, `missing accessToken.accessKeyId`, `missing accessToken.secretAccessKey`, `missing accessToken.sessionToken`, `missing accessToken.accountId`, `missing accessToken.expiresAt`, `missing clientId`, `missing refreshToken`, `missing dpopKey`
  - `pub fn dpop_jwt(private_key_pem: &str, method: &str, url: &str, now_unix: i64) -> Result<String, String>`
  - `pub fn create_oauth2_token(url: &str, client_id: &str, refresh_token: &str, dpop: &str, http: &dyn GoogleHttp) -> Result<Value, String>` — sends POST JSON `{"clientId":...,"grantType":"refresh_token","refreshToken":...}`, headers `Content-Type: application/json`, `DPoP: <dpop>`, 1 MiB cap; maps error JSON `AccessDeniedException` codes to messages: `TOKEN_EXPIRED` -> `login session has expired, please reauthenticate`, `USER_CREDENTIALS_CHANGED` -> `login session password has changed, please reauthenticate`, `INSUFFICIENT_PERMISSIONS` -> `insufficient permissions, you may be missing permissions for the CreateOAuth2Token action`; other `AccessDeniedException` -> `"<code>: <message>"`.
  - `pub fn retrieve_login_credentials(token_path: &std::path::Path, http: &dyn GoogleHttp, signin_base_override: Option<&str>, now: i64) -> Result<LoginCredentials, String>`
  - `pub fn update_login_token(token: &mut LoginToken, response: &Value, now: i64) -> Result<(), String>` (errors `missing CreateOAuth2Token response`, `missing TokenOutput in CreateOAuth2Token response`, `missing AccessToken in CreateOAuth2Token response`, `missing ExpiresIn in CreateOAuth2Token response`; sets access key/secret/session/expiresAt=now+expiresIn, overwrites `refresh_token` even when response omits it, keeps account id; then validates).
  - `pub fn save_login_token(path: &std::path::Path, token: &LoginToken, restrict_permissions: bool) -> Result<(), String>` (compact `serde_json::to_string`; open/create direct with `OpenOptions` create(true).write(true).truncate(true), mode `0o600` when restrict else `0o666` at creation; existing permissions preserved on Unix by only applying mode at creation, never chmod existing).
- Token JSON shape:
  `{"accessToken":{"accessKeyId":...,"secretAccessKey":...,"sessionToken":...,"accountId":...,"expiresAt":"<RFC3339>"},"tokenType":...,"refreshToken":...,"identityToken":...,"clientId":...,"dpopKey":...,"signInRegion":"<optional>"}`; `expiresAt` parse RFC3339; `parse_login_token` accepts camelCase keys as above; unknown fields ignored.
- DPoP details:
  - Parse PEM EC private key: accept `-----BEGIN EC PRIVATE KEY-----` (SEC1) or `-----BEGIN PRIVATE KEY-----` (PKCS#8) using `ring::signature::EcdsaKeyPair::from_pkcs8` only? ring supports PKCS#8 v2 EC keys; Go's `x509.ParseECPrivateKey` supports SEC1. Implement SEC1 -> PKCS#8 wrapping: base64-decode DER, if SEC1 (sequence with version=1, OCTET STRING privateKey, [0] params) extract private key and curve OID, construct PKCS#8 v2 (version 1, AlgorithmIdentifier ecPublicKey + OID), embed public key computed by ring? ring cannot derive public from PKCS#8? `EcdsaKeyPair::from_pkcs8` needs public key embedded in PKCS#8 v2. Compute public key by scalar multiplication over P-256 using a small big-int implementation? That is heavy. Simpler: support PKCS#8 v2 (`BEGIN PRIVATE KEY` with embedded public key, which Go `x509.MarshalPKCS8PrivateKey` produces and `aws login` writes) and SEC1 (`BEGIN EC PRIVATE KEY`) by implementing P-256 scalar mult? No new crates. Alternative: use `ring::agreement`? Ring `ECDH_P256` `EphemeralPrivateKey::generate`/`agree` cannot derive public from given private. `ring::signature::EcdsaKeyPair::from_private_key_and_public_key`? There is `from_pkcs8` and `from_private_key_and_public_key` (requires public key). Hmm.
  - Since user's requirement says "Ring `ECDSA_P256_SHA256_FIXED_SIGNING` available for DPoP; hand-roll ... DPoP JSON/UUID random bytes". We can implement minimal P-256 public key derivation (big integer) ourselves or pin support for PKCS#8 v2 only and document SEC1 non-port? Go's login cache stores what? The `dpopKey` is PEM produced by AWS login using Go `x509.MarshalECPrivateKey`? Actually `logincreds/dpop.go` likely generates ECDSA P-256 and serializes PKCS#8 PEM? Must match what logincreds writes. Let me pin: parse both SEC1 and PKCS#8 by writing a minimal P-256 public key derivation (`p = 2^256 - 2^224 + 2^192 + 2^96 - 1`, `a = -3`, `Gx/Gy`, double-and-add Jacobian or simple affine over `u128` limbs). That's a substantial algorithm but spec demands hand-roll via ring. Include a test with a Go-generated SEC1 key? Plan pins helper:
    - `pub fn ec_public_key_from_scalar(scalar: &[u8; 32]) -> Result<([u8;32],[u8;32]), String>` in `aws_login.rs` (P-256 affine arithmetic, big-endian 32-byte limbs; reject zero or >= n).
    - `fn parse_p256_private_key(pem: &str) -> Result<([u8;32], [u8;32]), String>` returns scalar + pubkey from PKCS#8 (extract scalar; derive pubkey) or SEC1 (extract scalar via ASN.1 DER walker; derive pubkey), error prefix `parse ec private key: ...`.
    - Build PKCS#8 v2 DER `[version=1, algid(ecPublicKey,OID 1.2.840.10045.3.1.7), privateKey OCTET STRING (SEC1 with pubkey [1])]` then `EcdsaKeyPair::from_pkcs8(ECDSA_P256_SHA256_FIXED_SIGNING, &der, &rng)`, sign message; ring returns ASN.1 DER signature -> convert to fixed 64-byte `r||s` by parsing DER integer pair (strip leading zeros, left-pad to 32).
  - Header JSON must be built with `serde_json::to_string_pretty`? Go `json.MarshalIndent(v, "", "  ")` output uses 2-space indent and **no trailing newline**, object keys in Go struct order: header `{"typ":"dpop+jwt","alg":"ES256","jwk":{"kty":"EC","x":"...","y":"...","crv":"P-256"}}` pretty-printed with exact key order. `serde_json::to_string_pretty` on a `serde_json::Map` preserves insertion order only if `preserve_order` feature enabled (not enabled). So hand-build the pretty JSON string with exact formatting (2-space indent, Go `MarshalIndent` spacing: `{\n  "typ": "dpop+jwt",\n  "alg": "ES256",\n  "jwk": {\n    "kty": "EC",\n    "x": "...",\n    "y": "...",\n    "crv": "P-256"\n  }\n}`). Wait Go `json.MarshalIndent` puts a space after colon: `"typ": "dpop+jwt"`. Yes. Payload `{\n  "jti": "...",\n  "htm": "POST",\n  "htu": "...",\n  "iat": 123\n}`. Pin exact string tests. Base64url no padding each; message `header_b64.payload_b64`; signature base64url no padding.
  - jti: `workspace::new_uuid()` (v4).
  - `htu` is full request URL (`https://<region>.signin.aws.amazon.com/v1/token`), `htm` = `POST` (Go's dpop uses uppercase? pin `"POST"`).
  - Signin base: `CRUSH_AWS_SIGNIN_BASE` env (trim trailing slash) overrides `https://{region}.signin...` -> URL `{base}/v1/token`; region from `token.sign_in_region` else runtime region/profile; base override used in tests.
- Bedrock wiring: in `resolve_sso_leg`-adjacent `Login` arm, for `SharedProfile.login_session` non-empty (or login session referenced by profile): locate cache dir from `AWS_LOGIN_CACHE_DIRECTORY` else `$HOME/.aws/login/cache` (or `USERPROFILE` on Windows? use `home_dir` from env existing pattern `HOME` / `USERPROFILE`), resolve token file by session name; call `retrieve_login_credentials` with a `GoogleHttp` adapter using existing `run_remote` deadline; return `SigV4Credentials` + account id; expired token refresh saves updated token with restrict permissions default false (Go's `RestrictPermissions` options default false -> 0666 respecting umask; supervisor uses 0o600 on Unix when creating new? Go creates 0666; Unix umask yields 0644 typically. Pin 0o666 at creation to match Go direct create, unless existing mode preserved). Add `CredentialChainCtx` field `pub login_cache_dir: Option<String>`, `pub login_home: Option<String>`, `pub signin_base_override: Option<String>` for tests.
- Tests:
```rust
#[test] fn standard_cached_token_filepath_rules()
// trims session; default "<home>/.aws/login/cache/<sha256hex(session)>.json"; empty home -> "user home dir is blank".
#[test] fn login_token_validation_order_and_texts() // all 9 exact texts in order, one missing at a time.
#[test] fn unexpired_token_returns_credentials_without_http()
#[test] fn expired_token_refreshes_with_dpop_and_persists_rotated_refresh_token()
// mock HTTP checks DPoP header verifies cryptographically with public JWK from header, htu == request URL, htm == "POST", jti is a v4 UUID;
// response tokenOutput {accessToken:{accessKeyId,...,expiresAt}, refreshToken?} -> update token; missing response fields -> exact errors.
#[test] fn dpop_header_and_payload_are_pretty_printed_and_signature_verifies()
// exact expected header/payload JSON strings (2-space indent, no trailing newline), base64url no pad, 64-byte raw signature verified with ring.
#[test] fn dpop_parses_pkcs8_and_sec1_keys() // fixed key parse produces same JWT signature for fixed jti/time? Sign is randomized? ECDSA ring is randomized; verify instead.
#[test] fn access_denied_error_codes_map_to_go_texts()
#[test] fn save_login_token_creates_direct_and_preserves_existing_permissions()
#[test] fn login_leg_wires_into_bedrock_chain()
// profile with login_session resolves SigV4 credentials from cache dir with no portal call.
```
Note: ring ECDSA signing is randomized; verification test checks signature validity and decoded header/payload content.

- [ ] **Step 1: Write the failing tests above in `aws_login.rs` and `bedrock_provider.rs`**

- [ ] **Step 2: Run them and confirm failures**

- [ ] **Step 3: Implement `aws_login.rs`** including the DER walker, P-256 public derivation, fixed-signature conversion, pretty JSON builders, RFC3339 expiry formatting/parsing (`format_rfc3339_utc` exists in bedrock; reuse or share), and Bedrock Login wiring.

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/aws_login.rs supervisor/src/lib.rs supervisor/src/bedrock_provider.rs
git commit -m "feat(supervisor): add aws login credential leg with DPoP"
```

---

### Task 8: Cross-process config/refresh locks and disk OAuth persistence

**Files:**
- Create: `supervisor/src/config_lock.rs` (lock helpers + config field read)
- Modify: `supervisor/src/lib.rs` (add `pub mod config_lock;`)
- Modify: `supervisor/src/config_file.rs` (`pub fn read_config_field(path: &Path, dotted_key: &str) -> Result<Option<Value>, ConfigError>`; lock-aware write wrappers with lock path)
- Modify: `supervisor/src/workspace.rs` (`Registry` discovery/global-data accessor; `config_apply_mcp_oauth_token`/`config_remove_mcp_oauth_token` disk persistence; `config_apply_refreshed_token`/`config_apply_provider_key` OAuth disk persistence; refresh lock/disk-token adoption API)
- Modify: `supervisor/src/server.rs` (`run_refresh_oauth_exchange` disk adoption/lock flow; provider-key OAuth write best-effort refresh flock; `refresh_outcome_response` unchanged text)
- Modify: `supervisor/src/supervisor.rs` (MCP saver/clearer wiring uses durable apply)
- Modify: `docs/plans/rust-execution-supervisor.md` (remove snapshot-only/refresh-flock/MCP-persistence divergence bullets)
- Test: `supervisor/src/config_lock.rs`, `workspace.rs`, `server.rs`, `supervisor/tests/e2e_wire.rs`

**Interfaces:**
- Consumes: `config_file::{write_config_field, write_config_fields, remove_config_field, atomic_write_file}`; `DiscoveryEnv`; `Registry.discovery_override`; `std::fs::File::try_lock`/`unlock` (Rust ≥1.89).
- Produces in `config_lock.rs`:
  - `pub const CONFIG_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);`
  - `pub const REFRESH_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(45);`
  - `pub const CREDENTIAL_WRITE_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);`
  - `pub struct FileLock { file: std::fs::File, path: std::path::PathBuf }` with `Drop` calling `unlock` (ignore error); lock file is never unlinked.
  - `pub fn config_lock_path(config_path: &Path) -> PathBuf` -> `<path>.lock`
  - `pub fn refresh_locks_dir(global_data_path: &Path) -> PathBuf` -> `<dir(global_data_path)>/locks`
  - `pub fn refresh_lock_path(global_data_path: &Path, provider_id: &str) -> PathBuf` -> `<locks>/<provider>.refresh.lock`
  - `pub fn acquire_file_lock(lock_path: &Path, timeout: Duration) -> Result<FileLock, String>`:
    - create parent dir `0o755` (`std::fs::create_dir_all`); open with `OpenOptions::new().read(true).write(true).create(true)`, Unix mode `0o600`; open error -> `format!("open lock file {lock_path:?}: {e}")`;
    - loop `try_lock()`: `Ok` return; `WouldBlock` sleep 100ms; other error -> `Err`; deadline exceeded -> `Err(format!("acquire lock: timed out after {}ms", timeout.as_millis()))`; do not unlink.
  - `pub fn write_config_fields_locked(config_path: &Path, fields: &[(&str, &Value)]) -> Result<(), ConfigError>` takes `acquire_file_lock(&config_lock_path(config_path), CONFIG_LOCK_TIMEOUT)` then `config_file::write_config_fields`, mapping lock error to `ConfigError::Write { path, message }`.
  - `pub fn remove_config_field_locked(config_path: &Path, dotted_key: &str) -> Result<(), ConfigError>` similarly.
  - `pub fn with_credential_write_lock<T>(global_data_path: &Path, provider_id: &str, f: impl FnOnce() -> Result<T, ConfigError>) -> Result<T, ConfigError>`: acquire `refresh_lock_path(global_data_path, provider_id)` with `CREDENTIAL_WRITE_LOCK_TIMEOUT`; on failure `eprintln!("Writing credentials without the refresh lock")` and run `f()`; otherwise run `f()` under lock.
- `config_file::read_config_field(path, dotted_key) -> Result<Option<Value>, ConfigError>`: missing file -> `Ok(None)`, parse read error -> `Err`, traverse dotted path; non-object in path -> `Ok(None)`.
- `Registry`:
  - `pub fn discovery_env(&self) -> crate::config_file::DiscoveryEnv` returns `self.discovery_override.clone().unwrap_or_else(DiscoveryEnv::from_process_env)`.
  - `pub fn global_data_path(&self) -> std::path::PathBuf` -> `self.discovery_env().global_data`.
  - internal `fn disk_config_path(&self) -> PathBuf` uses `discovery_env().global_data` (Go `globalDataPath`).
  - `config_apply_mcp_oauth_token`: snapshot write as now; additionally write disk `config_lock::write_config_fields_locked(&global_data, &[(&format!("mcp.{name}.oauth_token"), token)])`; on disk error return `RegistryError::Db(...)`? Keep snapshot rollback? Pin: write disk first under lock, then snapshot; if snapshot validation fails, no disk change? Go writes config through `SetConfigField` (disk + in-memory) with rollback on reload validation. Plan: validate snapshot candidate first (clone config, apply, validate), then write disk locked, then commit snapshot. On disk error return `RegistryError::Db(format!("failed to persist MCP OAuth token: {e}"))` and leave snapshot untouched. Same for `config_remove_mcp_oauth_token` and OAuth provider writes.
  - `config_apply_refreshed_token`: candidate snapshot apply oauth + api_key mirror (except openai), validate; then disk write under `<global_data>.lock` with fields `providers.<id>.oauth` (token) and `providers.<id>.api_key` (access token, except openai); then commit snapshot. Keep signature unchanged.
  - `config_apply_provider_key` OAuth branch: snapshot candidate validate; disk write under credential refresh flock (`with_credential_write_lock(global_data, provider_id, || write_config_fields_locked(...))`) for oauth + api_key mirror / openai api_key removal (Go `RemoveConfigField` within same lock; combine as one `mutate_config_file` call? `write_config_fields_locked` cannot remove; extend `config_file::mutate_config_fields_locked(config_path, ops: &[(&str, Option<&Value>)])`; provider key openai oauth removes `providers.openai.api_key` and sets `providers.openai.oauth` in one lock/one rename). ApiKey branch writes `providers.<id>.api_key` to disk under config lock; openai/xai removals included in the same mutate op.
  - `config_apply_set`/`remove`/`model` remain snapshot + pin behavior (out of scope for persistence; documented).
  - Refresh disk adoption API:
    - `pub struct DiskOAuthToken { pub token: Value, pub access_token: String, pub refresh_token: String, pub expires_at: i64 }`
    - `pub fn read_disk_oauth_token(registry/workspace, provider_id) -> Result<Option<DiskOAuthToken>, String>`: reads `providers.<id>.oauth` from `global_data`; parse `access_token`, `refresh_token`, `expires_at` (unix secs; also parse RFC3339 expiry string if Go stores `expiry`? Go oauth.Token JSON uses `access_token`, `token_type`, `refresh_token`, `expiry` RFC3339, `expires_in`? Snapshot currently stores token Value with fields from exchange; pin `expires_at` if present else parse `expiry` RFC3339; treat missing expiry as expired).
    - `pub(crate) fn newer_disk_token(scope: u32, provider_id: &str, entry: &DiskOAuthToken) -> Result<Option<DiskOAuthToken>, String>`:
      - if disk is None -> None;
      - if disk.access_token == entry.access_token -> None;
      - if disk.refresh_token empty and entry.refresh_token non-empty -> None;
      - if disk.expires_at < entry.expires_at -> None;
      - else Some(disk).
    - `pub(crate) fn usable_disk_token(scope: u32, provider_id: &str, entry: &DiskOAuthToken, now: i64) -> Option<DiskOAuthToken>`: returns disk only when `newer_disk_token` is Some and `expires_at > now` (not expired).
  - Rejected refresh token cache: in `Registry` add `rejected_refresh_tokens: Mutex<HashMap<(String, String), (String, Instant)>>` keyed `(provider_id, refresh_token)` with value `(reason, inserted)` TTL 5 min; `pub(crate) fn refresh_token_rejected(...)`/`mark_refresh_token_rejected`; exchange path consults cache before HTTP and returns the stored failure without exchange; prune expired entries on access/insert.
- Server refresh flow (`run_refresh_oauth_exchange`):
  1. Acquire in-process `lock = registry.refresh_lock_for(provider_id); lock.lock().await`.
  2. Read snapshot refresh token (`config_oauth_refresh_token`) -> errors unchanged.
  3. Build entry disk token from snapshot (access/refresh/expires_at).
  4. Try cross-process refresh flock at `refresh_lock_path(global_data, provider_id)` with `REFRESH_LOCK_TIMEOUT` (run acquisition off the async thread via `tokio::task::spawn_blocking` or std thread; never block runtime). If acquisition fails: if `usable_disk_token(...)` returns Some, adopt it (`config_apply_refreshed_token` to snapshot) and return `Ok`; if persisted fails return `Persist`; else return `Failed(format!("acquire refresh lock for provider {provider_id}: {e}"))`.
  5. Under flock, call `newer_disk_token`; if Some(disk) and unexpired, adopt via `config_apply_refreshed_token` and return `Ok` (publish handled by caller).
  6. If disk Some but expired and has newer refresh token, use disk.refresh_token for exchange; else snapshot refresh token.
  7. Check rejected cache for the chosen refresh token -> if rejected return `Failed(format!("failed to refresh OAuth token for provider {provider_id}: {reason}"))`.
  8. Exchange `oauth_exchange::exchange_with_provider(provider_id, refresh_token)` (unsupported provider message `OAuth refresh not supported for provider {provider_id}` wrapped). On failure: re-read disk; if disk newer refresh token exists and differs, retry exchange once with its token; else mark rejected for the token used and return `Failed(...)`.
  9. Persist via `config_apply_refreshed_token`; on error return `Persist(e)` (existing wrap). Release flock after write.
- Provider-key OAuth write in `post_config_provider_key`: after taking in-process refresh lock, perform registry write which internally takes best-effort cross-process refresh flock with 10s deadline via `with_credential_write_lock` (run off async runtime with `spawn_blocking` inside the registry helper? `Registry` write is sync called on async handler; make `config_apply_provider_key` disk lock acquisition synchronous only for bounded 10s — that blocks a runtime thread. Instead add async wrapper: `post_config_provider_key` already awaits; acquire cross-process lock via `tokio::task::spawn_blocking` held across the sync write? FileLock is Send; acquire in spawn_blocking, hold guard in async handler, then sync write under it; on failure warn and continue. Pin: add `Registry::acquire_refresh_file_lock(provider_id) -> Result<FileLock, String>`; handler: under in-process lock, `let _file_lock = acquire...` with warn-and-continue; then call registry write. The registry write itself takes config lock `<global_data>.lock` which can wait 5s; run disk write in a spawned thread? The write is quick; bounded wait 5s on async thread is a blocking risk. Use `tokio::task::block_in_place`? Works on multi-thread runtime only. Better make the registry disk write via `spawn_blocking` by splitting: handlers call `tokio::task::spawn_blocking(move || registry.config_apply_provider_key(...))`. But registry is Clone + Arc; do that inside handler. Apply the same off-runtime pattern to MCP saver/clearer callbacks (they are called from async MCP handler): call `config_lock` helpers on a spawned std thread joining result (existing `run_remote` style). Plan pins helper `pub(crate) fn run_blocking_result<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T` in `config_lock.rs` spawning a thread and joining, used by MCP saver/clearer and provider credential writes when on a runtime thread; simplest: always spawn thread in `write_config_fields_locked` callers via this helper.
- E2E tests: after MCP saver writes, reload registry/new `Supervisor` from same `DiscoveryEnv` (or assert global_data file contents) and verify `mcp.<name>.oauth_token` survives; clear removes from file; provider refresh writes `providers.<id>.oauth` and mirror to global_data; concurrent process simulation with a thread holding flock and snapshot refresh token adoption.

- [ ] **Step 1: Write failing tests**

```rust
// config_lock.rs
#[test] fn config_lock_contends_across_threads_with_deadline()
// thread A acquires; thread B times out after ~200ms with "acquire lock: ..." and lock file still exists;
// after A drops, B acquires.
#[test] fn lock_file_mode_and_never_unlinked()
#[test] fn refresh_lock_path_derives_from_global_data_dir()
// "<dir>/locks/<provider>.refresh.lock".
// workspace.rs / server.rs / e2e_wire.rs
#[test] fn mcp_oauth_token_persists_to_global_data_and_reloads()
#[test] fn mcp_oauth_token_clear_removes_from_global_data()
#[test] fn provider_refreshed_token_persists_oauth_and_api_key_mirror()
// openai does not mirror api_key; xai/anthropic do.
#[test] fn refresh_adopts_newer_disk_token_before_exchange()
// planted disk oauth has later expiry -> exchange not called; snapshot updated; persisted file matches.
#[test] fn refresh_adopts_on_lock_timeout()
// another holder keeps flock; entry disk token is fresh -> adopts without exchange.
#[test] fn refresh_retries_once_with_newer_disk_refresh_token_after_failure()
#[test] fn rejected_refresh_token_is_cached_for_five_minutes()
#[test] fn unsupported_provider_refresh_error_matches_go()
#[test] fn credential_write_lock_timeout_logs_warning_and_writes()
// capture stderr? assert write succeeds even when lock held.
```
Use `server.rs` e2e helpers (`seed_oauth_token`, `TokenMock` loopback) and `Registry::new_isolated`/explicit `DiscoveryEnv` to point `global_data` at a temp dir.

- [ ] **Step 2: Run failing tests**

- [ ] **Step 3: Implement `config_lock.rs`, `config_file` read/mutate, `Registry` accessor + persistence + adoption, server refresh flow, update MCP saver/clearer and docs**

Update existing tests that assert snapshot-only behavior (`refresh_lock_for` comments, MCP token saver snapshot tests) to expect disk file presence. Keep all existing error text assertions green.

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/config_lock.rs supervisor/src/lib.rs supervisor/src/config_file.rs supervisor/src/workspace.rs supervisor/src/server.rs supervisor/src/supervisor.rs docs/plans/rust-execution-supervisor.md supervisor/tests/e2e_wire.rs
git commit -m "feat(supervisor): persist OAuth tokens and coordinate cross-process locks"
```

---

### Task 9: Go `effectiveToolNames` tool-surface parity

**Files:**
- Modify: `supervisor/src/supervisor.rs` (`PLAN_TOOLS` comment, `effective_tool_set*`, call sites, tests)
- Modify: `docs/plans/rust-execution-supervisor.md` (remove deferred question-stripping divergence bullet)
- Test: `supervisor/src/supervisor.rs`

**Interfaces:**
- Consumes: existing `QuestionToolName`/`SUBAGENT_TOOL_NAME` constants, `Supervisor::is_interactive()`.
- Produces:
  - `fn strip_coordinator_tools(set: &mut HashSet<String>, is_subagent: bool, interactive: bool)` removes `"question"` when `is_subagent || !interactive` and removes `"subagent"` when `is_subagent`.
  - New signatures:
    - `fn effective_tool_set(snapshot: &Value, agent_name: &str, available: &HashSet<String>, is_subagent: bool, interactive: bool) -> HashSet<String>`
    - `fn effective_tool_set_with_mcp(snapshot: &Value, agent_name: &str, available: &HashSet<String>, mcp_route: &dyn Fn(&str) -> Option<(String, String)>, is_subagent: bool, interactive: bool) -> HashSet<String>`
    - `fn effective_tool_set_for_allow(snapshot: &Value, agent_name: &str, allow: &[String], available: &HashSet<String>, mcp_route: &dyn Fn(&str) -> Option<(String, String)>, allowed_mcp_override: Option<&Option<HashMap<String, Vec<String>>>>, is_subagent: bool, interactive: bool) -> HashSet<String>`
  - Each returns base after `strip_coordinator_tools`; `mcp_admitted_names` unchanged (MCP names never collide with `subagent`/`question`).
  - Call sites (`supervisor.rs:3676,3685,3935,3944,6325,6334` current) pass `opts.is_subagent` and `self.is_interactive()` (at sites without `opts`, `is_subagent` = relevant run flag: codemode/tool registry gates use `opts.is_subagent` where available; top-level/agent-init use `false` and `self.is_interactive()`).
- Update `PLAN_TOOLS` doc comment to say coordinator stripping now mirrors Go.

- [ ] **Step 1: Write failing tests**

```rust
#[test] fn effective_tool_set_mirrors_go_delegation_mode_matrix()
// available = {"subagent","question","read","glob","grep","search"};
// interactive top-level => contains subagent, question, read;
// non-interactive top-level => contains subagent, read; !contains question;
// subagent interactive => contains read; !contains subagent and !contains question;
// subagent non-interactive => contains read; neither question nor subagent;
// disabled_tools still wins; allowed_tools restriction still applies before stripping.
#[test] fn effective_tool_set_with_mcp_and_for_allow_apply_coordinator_stripping()
// mcp_route names: stripping still removes question/subagent while MCP admission unchanged.
```
Existing tests around 13191/21452 that call these functions directly must be updated for new arguments.

- [ ] **Step 2: Run failing tests**

- [ ] **Step 3: Implement stripping and update every call site and existing test**

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/supervisor.rs docs/plans/rust-execution-supervisor.md
git commit -m "feat(supervisor): mirror Go coordinator tool-surface stripping"
```

---

### Task 10: `#120` subagent model-override restart persistence

**Files:**
- Modify: `supervisor/src/subagent.rs` (`ModelOverrideRecord`, metadata builders, `DispatchedEntry`, resume/rehydrate logic, `parse_subagent_params`, tests)
- Modify: `supervisor/src/supervisor.rs` (`RunOptions` fields, assistant persistence identity, parent transcript metadata lookup, restart/orphan replay parsing, tests)
- Modify: `supervisor/tests/e2e_wire.rs` (restart-resume override e2e)
- Modify: `docs/plans/rust-execution-supervisor.md` (remove #120 override persistence divergence bullet; note no `agent_send` tool)
- Test: `subagent.rs`, `supervisor.rs`, `supervisor/tests/e2e_wire.rs`

**Interfaces:**
- Consumes: `RunOptions { provider_override, effort_override, context_window, ... }`, `resolve_provider_config_with_effort`, `Registry`/`with_db` message rows, `agent_tool_session_id`, existing `runtime.entry_by_session/dispatch_label/dispatch_registered`.
- Produces:
  - In `subagent.rs`:
    - `pub struct ModelOverrideRecord { pub model: String, pub provider: String, pub reasoning: String, pub run_model: String }` (Clone, PartialEq, Eq, Debug).
    - `pub fn background_metadata_with_override(label: &str, backgrounded: bool, access: &str, task: &str, session_id: &str, model_override: Option<&ModelOverrideRecord>) -> String`
      - existing keys always as now; append `"model"`, `"provider"`, `"reasoning"`, `"run_model"` only when model_override is Some and each field non-empty (omit empty). Keep `background_metadata(...)` as a wrapper passing `None` (existing tests/call sites compile).
    - `pub fn parse_model_override_metadata(metadata: &str) -> Option<ModelOverrideRecord>` reads those keys; returns None when `model` and `reasoning` are both empty (matching Go `record.Model != "" || record.Reasoning != ""`).
    - `DispatchedEntry` gains `override_record: Mutex<Option<ModelOverrideRecord>>` with `set_override_record(&self, rec: Option<ModelOverrideRecord>)`, `override_record(&self) -> Option<ModelOverrideRecord>` (constructor `DispatchedEntry::new` initializes None; `run_opts` reuse also restores from `run_opts.override_record` for in-process resume).
    - Resume dispatch computes `ModelOverrideRecord` from the current resolution when explicit override exists (explicit `params.model` non-empty OR resumed record carried a model with no new explicit model) and stores it on entry; metadata builders at all 3 sites pass `entry.override_record().as_ref()`.
  - In `supervisor.rs`:
    - `RunOptions` gains:
      - `pub model_override_record: Option<crate::subagent::ModelOverrideRecord>` (or define shared struct in `provider.rs`/`proto.rs` to avoid cycle; `subagent` already imports supervisor, so define `ModelOverrideRecord` in `supervisor.rs` and re-export in `subagent`? Pin: define in `supervisor.rs` as `pub struct ModelOverrideRecord` and have `subagent.rs` use `crate::supervisor::ModelOverrideRecord`).
      - `pub model_override_selection: Option<Value>` (the override model selection Value resolved by provider resolution, for other persistence paths).
      - `pub run_model_display: Option<String>` (for reports/assistant rows; equals record.run_model).
    - `fn assistant_model_identity(&self, opts: &RunOptions) -> (String, String)` returns `(model_id, provider_id)` from `opts.model_override_record` when present (model = record.model, provider = record.provider) else `self.selected_model()`.
    - Replace `let (model_id, provider_id) = self.selected_model();` at assistant persistence sites (currently 6253/6444/7713; also report metadata sites that display run model use `opts.run_model_display` / `entry.model_display`) with `let (model_id, provider_id) = self.assistant_model_identity(&opts);` (or pass opts). The step provider selection stays as now (`opts.provider_override` else `step_provider(opts.effort_override)`); when record has model/provider and provider_override is None (shouldn't happen after resume resolution), fall back to resolving record via `resolve_provider_config_with_effort`.
    - `pub(crate) fn parent_tool_metadata_for_child(&self, parent_session_id: &str, child_session_id: &str) -> Result<Option<(String, String, ModelOverrideRecord, String)>, String>` in `Supervisor` (or free helper taking `&Supervisor`): reads `db.list_messages(parent_session_id)`; scans tool result metadata JSON for entries where metadata contains `session_id == child_session_id` and either tool name `"subagent"`/`"agent_dispatch"`/`"agent_send"` or metadata has `label`; prefers the latest matching result; returns `(label, access, record, metadata_session_id)`; transcript read error surfaces `format!("subagent {session_id:?} cannot be resumed: reading its transcript failed: {err}")`.
    - `pub(crate) fn child_first_assistant_provider(&self, child_session_id: &str) -> Option<String>`: `db.list_messages(child_session_id)` first assistant row with non-empty `provider`.
    - `pub(crate) fn resolve_subagent_override(&self, record: &ModelOverrideRecord, provider_id_override: Option<&str>) -> Result<(Option<Arc<dyn Provider>>, Option<String>, Option<i64>), String>`: builds selection Value `{"provider": provider, "model": model}` and calls existing provider resolution (`resolve_provider_config_with_effort(snapshot, selection, reasoning_or_effort)`), mapping refusals to Go override strings and wrapping with Go resume refusal `format!("subagent {label:?} cannot be resumed on its model override: {err}")` at the call site; returns provider, effort override, context window. Provider fallback: if record.provider empty and record.model non-empty, fill from `child_first_assistant_provider(child_session_id)`, then parent selection provider if still empty; refusal strings from Go oracle (`provider is given without model; pass model as well`, `the parent agent has no model to take a provider from`, `no subagent model is configured`, `provider %q is not available; use one of: %s`, `model %q is not available from provider %q; use one of: %s`, `model %q does not support reasoning`, `model %q takes reasoning %s`) pinned in tests. Reuse the existing override block in `execute_subagent` where possible by extracting a helper instead of duplicating the refusal logic; existing tests must remain green.
  - Resume flow in `execute_subagent`:
    - Keep existing in-memory entry reuse (`params.session_id` -> `entry_by_session` with linkage check error `unknown subagent session {:?}`).
    - When `params.session_id` non-empty and no in-memory entry: read parent transcript metadata by child session id; if found and `params.model` empty:
      - derive record (if model/reasoning present); fill provider if empty from child transcript; if record model non-empty, resolve provider override via `resolve_subagent_override` with resume refusal prefix; on error return error_result with that text; set label/access/model_display from record/label/access/run_model; on create new `DispatchedEntry` use recovered label + access (not fresh `dispatch_label`).
      - If parent transcript read fails -> error_result with transcript read error text.
      - If metadata has no override record: no override (fresh entry as today, but label/access from metadata if present? Go `rehydrateDispatch` uses record; without record no override; keep existing label derivation unless metadata label present — pin only override behavior; use metadata label/access when matched).
    - Explicit `params.model` still wins and takes precedence over recorded override (as in-memory resume today); new record updated on claim.
    - Apply resolved override (`provider_override`, `effort_override`, `context_window`, model display) to opts and stored entry.
  - Orphan replay (`reconcile_orphans_for_session`) parses `background_metadata` includes keys; ignore them unless needed for reconciliation (no change required beyond preserving metadata strings).

- [ ] **Step 1: Write failing tests**

```rust
// subagent.rs pure tests
#[test] fn background_metadata_includes_override_only_when_present()
// wrapper without override has no "model"/"provider"/"reasoning"/"run_model";
// with record includes non-empty keys only, exact JSON values.
#[test] fn parse_model_override_metadata_reads_record_and_ignores_empty()
// roundtrip; {"model":"","reasoning":""} -> None.
// supervisor/e2e tests
#[test] fn restart_resume_restores_override_from_parent_transcript()
// spawn background subagent with params.model "p/model#high"; capture metadata; drop runtime/registry state (new Supervisor over same db/config);
// call subagent with sessionID only; assert child assistant rows/provider used override model/provider and no fresh workspace model.
#[test] fn restart_resume_provider_from_child_transcript()
// metadata model only (provider omitted) + child assistant row carries provider "p2" -> resume resolves p2.
#[test] fn restart_resume_refuses_stale_override()
// model removed from config -> error_result contains "subagent \"...\" cannot be resumed on its model override: " + exact refusal.
#[test] fn restart_resume_transcript_read_error_text()
// db error path (or missing messages table simulation) -> "subagent \"...\" cannot be resumed: reading its transcript failed: ...".
#[test] fn assistant_rows_record_override_model_and_provider()
// child transcript assistant row model == record.model, provider == record.provider.
#[test] fn resumed_entry_label_and_access_restored_from_metadata()
```
Check existing supervisor tests for `RunOptions` struct literals and add the new fields (`model_override_record: None, model_override_selection: None, run_model_display: None`) — update all construction sites in `supervisor.rs`, `server.rs`, tests.

- [ ] **Step 2: Run failing tests**

- [ ] **Step 3: Implement**

Keep existing in-process resume behavior and tests green. Ensure no new `agent_send` tool is registered; existing transcript replay for `agent_dispatch`/`agent_send` remains.

- [ ] **Step 4: Run the task gate**

- [ ] **Step 5: Commit**

```bash
git add supervisor/src/subagent.rs supervisor/src/supervisor.rs supervisor/tests/e2e_wire.rs docs/plans/rust-execution-supervisor.md
git commit -m "feat(supervisor): persist subagent model overrides across restart"
```

---

### Task 11: `config/set` behavior parity, auto-continue verification, docs closure

**Files:**
- Modify: `supervisor/tests/e2e_wire.rs` (or `server.rs` tests) — add config/set behavior tests
- Modify: `docs/plans/rust-execution-supervisor.md` — close P2 status and list explicit non-ports
- Modify: `docs/superpowers/specs/2026-12-18-full-rust-port-design.md` only if a status line is needed (do not rewrite scope)
- No code changes for auto-continue nudge
- Test: `supervisor/tests/e2e_wire.rs`, `supervisor.rs`

**Interfaces:**
- Consumes: existing `post_config_set`, `config_apply_set`, `config_apply_model`, `ConfigSnapshot::apply_model` (recent models prepend/dedup/cap 5), pin behavior in `config_apply_model`/`config_apply_set`.
- Produces: behavior tests and docs only.

- [ ] **Step 1: Write behavior tests for `config/set` (no guardrails expected — Go HEAD has none)**

```rust
#[tokio::test] async fn config_set_applies_sort_pin_and_model_fields()
// config/set {"key":"options.sort","value":"..."} -> 200, snapshot value changed, config_changed published;
// config/set models.large / models -> pins preferred model (subsequent reload/effective resolution uses pinned choice);
// config/model -> updates models.<type> and recent_models prepend/dedup/cap 5;
// invalid hook matcher regex via config/set -> 500 InvalidConfig naming the pattern and previous snapshot unchanged;
// malformed JSON / invalid scope -> 400 existing texts.
```
Pin exact field names from `ConfigSnapshot`: inspect `config_sync.rs` for the sort option key and model pin lookup; use the same keys existing tests use (`options.sort`, `models.large`, `models.small`, `recent_models`). If `options.sort` is not present in `ConfigSnapshot`, assert the snapshot round-trips arbitrary `options.<key>` values and resolution reads them unchanged (Go handler JSON-decodes and calls `backend.SetConfigField`, no key semantics). Document in test comments that Go HEAD has no config/set guardrails; only sort/pin/model behavior is ported.

- [ ] **Step 2: Add auto-continue verification (no code)**

Add a test or assert existing tests cover `should_auto_continue` Go matrix: cite the existing test `should_auto_continue_mirrors_go_matrix` in `supervisor.rs` and reference commit `dce0e54f3`. If no separate assertion is needed, record in docs that the nudge was verified CLOSED/ported.

- [ ] **Step 3: Run the failing/updated behavior tests as applicable**

Run: `cargo test --manifest-path supervisor/Cargo.toml config_set` (new test names accordingly). Expected: pass once tests match existing behavior; adjust only test expectations, no behavior regression.

- [ ] **Step 4: Update `docs/plans/rust-execution-supervisor.md`**

- Mark P2 provider/credential/MCP residuals closed, removing/adjusting bullets at ~304–317 (MCP flock/disk adoption now done, question stripping now done), ~366–370 (#120 override persistence now done), ~500–510 (provider refresh flock/disk adoption/config writes now persisted for OAuth/MCP; config/set guardrails documented non-port), ~813–823, ~943–945 (MCP OAuth residuals).
- Add an explicit "Deliberate non-ports" list with: (1) CIMD/metadata-document client registration (Go HEAD only offers DCR); (2) Google `ConfigFromJSON` web/installed browser flow; (3) `config/set` guardrails (absent in Go HEAD); (4) well-known ADC `HOME` env only (no OS user record); (5) no `agent_send` tool in Rust (Go test-only `rehydrateDispatch` vs Rust `subagent` resume); (6) auto-continue nudge verified ported (no residual).
- Note cross-process flock now uses std `File::try_lock` (no libc-only path) and lock files never unlinked; config covers OAuth provider keys + MCP tokens; non-OAuth `config/set`/generic field writes remain snapshot-local by design.

- [ ] **Step 5: Run the task gate**

- [ ] **Step 6: Commit**

```bash
git add supervisor/tests/e2e_wire.rs supervisor/src/supervisor.rs docs/plans/rust-execution-supervisor.md docs/superpowers/specs/2026-12-18-full-rust-port-design.md
git commit -m "test(supervisor): pin config/set behavior and close P2 docs"
```
(Include `docs/superpowers/specs/...` only if modified; otherwise omit from `git add`.)

---

## Self-Review

**1. Spec coverage:** P2 scope items map to tasks: Google ADC parsing and all six credential types + metadata (T1, T4); Google external account sources file/URL/executable/AWS + STS + impersonation (T2, T3); provider wiring and off-runtime blocking HTTP (T4); Bedrock profile chain, IMDS modes, SSO endpoints, `aws login` DPoP (T5–T7); MCP OAuth and provider token disk persistence, cross-process flock/config write locks, adoption semantics (T8); Go coordinator tool filtering matrix (T9); `#120` restart override persistence and resume refusals, no new `agent_send` (T10); `config/set` behavior tests, auto-continue verification, docs closure and explicit non-ports (T11). Exit criteria: Go-parity tests per credential leg/OAuth path and residuals reduced to listed non-ports.

**2. Step scan:** Every task has failing tests with exact assertions, an implementation step naming files and pinned values, the four-command gate, and a one-line commit. No step says "handle edge cases" or refers to an undefined type; all cross-task types are named in Interfaces blocks (shared `HttpResponse`/`HttpRequest`/`GoogleHttp` from T1; `aws_endpoints` from T5 used by T6/T7; `ModelOverrideRecord` from T10; `FileLock` helpers from T8).

**3. Type consistency:** `GoogleCredentials` variant fields are fixed in T1 and consumed unchanged in T2/T4 (`ExternalAccountFields` for validation/source/exchange in T2; `ServiceAccountFields` for JWT in T4). `GoogleAccessToken` gains `extras` in T1. `SigV4Credentials` is reused/reexported by `sigv4.rs` in T3 and used by T5/T7. `CredentialChainCtx` additions for tests in T6/T7 do not alter production defaults. `effective_tool_set*` new boolean parameters are added at every call site in T9. `RunOptions` new fields are listed in T10 and must be added to all struct literals. `Registry::discovery_env`/`global_data_path` from T8 are used by `server.rs` refresh flow and MCP callbacks.

**4. Review Focus:** Five failure classes listed above each have named tests in the owning task: secret/fall-through in T1/T4, off-runtime HTTP and caps in T2/T4/T5, restart override in T10, lock adoption/contention in T8, signature/JSON byte parity in T3/T7.

**5. Proportion:** Plan states interfaces, pinned values, exact test assertions and error strings; no function bodies or transcript code. Algorithm outlines are included only where the signature/tests do not determine the implementation (SigV4 canonicalization, DPoP pretty JSON and P-256 public derivation, STS XML scanning, lock retry loop).
