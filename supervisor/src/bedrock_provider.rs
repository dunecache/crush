//! AWS Bedrock InvokeModel streaming provider over
//! [`crate::transport::Transport`]: POSTs
//! `/model/{model}/invoke-with-response-stream` with an
//! Anthropic Messages payload (`anthropic_version` set, `model`
//! and `stream` removed, as in Go), authenticates with a bearer
//! token or a SigV4-signed request, and decodes the binary
//! eventstream response through the transport's translator:
//! `chunk` payloads are Anthropic event JSON fed through the
//! Anthropic provider's payload→parts mapping, and
//! exception/error frames surface as error parts.
//!
//! A port of Go's `internal/agent/liteprovider/anthropic`
//! `sendBedrock` + `sseTranslatingBody`, narrowed to the
//! supervisor contract: credentials resolve through the
//! implemented AWS chain legs in Go order
//! ([`BedrockCredentials::resolve_chain`]: snapshot bearer,
//! env bearer, env static keys, shared-profile static keys,
//! SSO portal exchange, profile `credential_process`,
//! container credentials endpoint, IMDS role credentials —
//! remote legs bounded by one shared deadline, leg order
//! documented on [`CredentialLeg`]). Not ported: web-identity
//! tokens, `credential_source`, `source_profile`/assume-role
//! chaining, `aws login` sessions, and cross-process refresh
//! flock/disk adoption (see the spec limitations bullet).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::anthropic_provider::{Consume, EventState, apply_effort_fields, build_messages};
use crate::config_sync::DEFAULT_REQUEST_TIMEOUT;
use crate::provider::{
    DEFAULT_ANTHROPIC_MAX_TOKENS, Provider, ProviderCtx, ProviderError, ProviderPart,
    ProviderRequest, ProviderStream,
};
use crate::transport::{TimeoutBudgets, Transport};

/// The `anthropic_version` Bedrock expects in the request body
/// (Go's `bedrockVersion`).
pub const BEDROCK_ANTHROPIC_VERSION: &str = "bedrock-2023-05-31";

/// SigV4 credentials for Bedrock requests. The secret (and the
/// session token) must never be logged; `Debug` redacts both.
#[derive(Clone, PartialEq, Eq)]
pub struct SigV4Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl SigV4Credentials {
    /// Builds SigV4 credentials from their parts.
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        SigV4Credentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
        }
    }
}

impl std::fmt::Debug for SigV4Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigV4Credentials")
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// Credentials for Bedrock requests: a bearer token, or SigV4
/// key material. Never logged (the token and the SigV4
/// signature are request secrets).
#[derive(Clone, PartialEq, Eq)]
pub enum BedrockCredentials {
    /// `Authorization: Bearer <token>` auth.
    Bearer(String),
    /// AWS4-HMAC-SHA256 request signing.
    SigV4(SigV4Credentials),
}

impl BedrockCredentials {
    /// Builds bearer-token credentials.
    pub fn bearer(token: impl Into<String>) -> Self {
        BedrockCredentials::Bearer(token.into())
    }

    /// Builds SigV4 credentials.
    pub fn sigv4(credentials: SigV4Credentials) -> Self {
        BedrockCredentials::SigV4(credentials)
    }

    /// Resolves credentials from the process environment only:
    /// `AWS_BEARER_TOKEN_BEDROCK` wins when set and non-empty,
    /// else `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` (with
    /// optional `AWS_SESSION_TOKEN`) form SigV4 credentials.
    /// `None` when neither source is present. Kept for callers
    /// that want the env legs alone; provider resolution uses
    /// [`BedrockCredentials::resolve_chain`].
    pub fn from_env() -> Option<Self> {
        let mut ctx = CredentialChainCtx::new(None);
        CredentialLeg::EnvBearer
            .resolve(&mut ctx)
            .or_else(|| CredentialLeg::EnvStatic.resolve(&mut ctx))
    }

    /// Resolves credentials through the local AWS credential
    /// chain, first leg wins (see [`CredentialLeg`] for the
    /// pinned order and citations):
    ///
    /// 1. `snapshot_bearer` (the snapshot provider's expanded
    ///    `api_key`, any non-empty string),
    /// 2. `AWS_BEARER_TOKEN_BEDROCK`,
    /// 3. env static keys (`AWS_ACCESS_KEY_ID` /
    ///    `AWS_ACCESS_KEY` + `AWS_SECRET_ACCESS_KEY` /
    ///    `AWS_SECRET_KEY`, optional `AWS_SESSION_TOKEN`),
    /// 4. shared-profile static keys (credentials file wins
    ///    credential fields over the config file),
    /// 5. SSO portal exchange (profile SSO configuration +
    ///    cached token, refreshed only when a cached
    ///    registration is present),
    /// 6. profile `credential_process`,
    /// 7. container credentials endpoint (relative/full URI),
    /// 8. EC2 instance metadata (IMDS v2 with IMDSv1
    ///    fallback).
    ///
    /// Remote legs run on a spawned thread under one shared
    /// deadline ([`REMOTE_CRED_TIMEOUT`]); any error or
    /// timeout falls through to the next leg. `None` when no
    /// leg yields credentials.
    pub fn resolve_chain(snapshot_bearer: Option<&str>) -> Option<Self> {
        let mut ctx = CredentialChainCtx::new(snapshot_bearer);
        resolve_chain_with_ctx(&mut ctx)
    }
}

/// Walks [`CredentialLeg::ORDER`] against `ctx`, first hit
/// wins (the body of [`BedrockCredentials::resolve_chain`];
/// tests drive it with endpoint/timeout seams set on `ctx`).
fn resolve_chain_with_ctx(ctx: &mut CredentialChainCtx) -> Option<BedrockCredentials> {
    for leg in CredentialLeg::ORDER {
        if let Some(credentials) = leg.resolve(ctx) {
            return Some(credentials);
        }
    }
    None
}

/// One leg of the Bedrock credential chain
/// ([`BedrockCredentials::resolve_chain`]), in resolution
/// order. The order pins Go Crush + the AWS SDK Go v2 chain
/// it delegates to:
///
/// - `SnapshotBearer`: the coordinator resolves the snapshot
///   `api_key` and passes it as the provider API key when
///   non-empty (`internal/agent/coordinator_build.go:232`
///   `c.cfg.Resolve(providerCfg.APIKey)`;
///   `internal/agent/provider_bedrock.go:33-34`
///   `WithAPIKey(apiKey)`), and `resolveBedrockAuth` makes it
///   the bearer before anything else
///   (`internal/agent/liteprovider/anthropic/bedrock.go:63-65`).
/// - `EnvBearer`: `AWS_BEARER_TOKEN_BEDROCK` next, both at
///   build time (`provider_bedrock.go:35-36`) and in
///   `resolveBedrockAuth` (`bedrock.go:66-68`).
/// - `EnvStatic`: env static keys next in the SDK chain
///   (`aws-sdk-go-v2/config resolveCredentialChain`: env
///   `HasKeys()` wins over the profile default;
///   `resolve_credentials.go:118-121`), with the SDK's
///   per-field alias envs (`env_config.go:97-104`:
///   `AWS_ACCESS_KEY_ID`|`AWS_ACCESS_KEY`,
///   `AWS_SECRET_ACCESS_KEY`|`AWS_SECRET_KEY`).
/// - `ProfileStatic`: shared-profile static keys
///   (`resolveCredsFromProfile`, `resolve_credentials.go:
///   147-153`). The credentials file's credential fields win
///   over the config file's same-profile fields (SDK
///   `mergeSections`, `shared_config.go:824-925`).
/// - `Sso`: IAM Identity Center portal exchange
///   ([`resolve_sso_leg`]). In the SDK order this
///   sits between profile static keys and
///   `credential_process` (`resolve_credentials.go:165-178`);
///   note Crush clears the SDK bearer-token provider, so an
///   SSO *bearer* is never sent to Bedrock (`bedrock.go:82`) —
///   this leg resolves SSO to SigV4 credentials.
/// - `Login`: stubbed `None`. `aws login` sessions
///   (`credentials/logincreds`) use a different cache
///   (`~/.aws/login/cache`, sha256-named), a token file
///   embedding temporary credentials directly, and a
///   DPoP-signed refresh against the signin service — none
///   of the SSO shapes above, so it stays unimplemented
///   (documented residual). SDK order position is between
///   SSO and `credential_process` (`resolve_credentials.go:
///   176-179`).
/// - `CredentialProcess`: the selected profile's
///   `credential_process` command (`resolve_credentials.go:
///   180-184`), executed per the process-credentials
///   protocol on [`run_credential_process`].
/// - `ContainerCredentials`: ECS/EKS container endpoint
///   ([`resolve_container_leg`]). In the SDK order
///   this follows the process leg inside profile resolution
///   (`resolve_credentials.go:188-196`: relative URI, then
///   full URI).
/// - `Imds`: EC2 instance metadata role credentials
///   ([`resolve_imds_leg`]), the SDK profile
///   fallthrough (`resolve_credentials.go:198-202`).
#[derive(Clone, Copy, Debug)]
enum CredentialLeg {
    SnapshotBearer,
    EnvBearer,
    EnvStatic,
    ProfileStatic,
    Sso,
    Login,
    CredentialProcess,
    ContainerCredentials,
    Imds,
}

impl CredentialLeg {
    /// Legs in resolution order (see the enum docs).
    const ORDER: [Self; 9] = [
        Self::SnapshotBearer,
        Self::EnvBearer,
        Self::EnvStatic,
        Self::ProfileStatic,
        Self::Sso,
        Self::Login,
        Self::CredentialProcess,
        Self::ContainerCredentials,
        Self::Imds,
    ];

    /// Resolves this leg, or `None` when the leg has no
    /// credentials (absent source, partial profile, failed
    /// process). Remote-leg HTTP errors and timeouts also
    /// fall through silently, like every other leg.
    fn resolve(self, ctx: &mut CredentialChainCtx) -> Option<BedrockCredentials> {
        match self {
            Self::SnapshotBearer => ctx
                .snapshot_bearer
                .filter(|token| !token.is_empty())
                .map(|token| BedrockCredentials::Bearer(token.to_string())),
            Self::EnvBearer => {
                non_empty_env("AWS_BEARER_TOKEN_BEDROCK").map(BedrockCredentials::Bearer)
            }
            Self::EnvStatic => env_static_credentials(),
            Self::ProfileStatic => ctx.profile().and_then(|profile| {
                // Both keys non-empty (`HasKeys`): a merged
                // one-sided profile without a partial error
                // (config one-sided, credentials file present
                // but key-less) still yields no static creds.
                // A partial-error profile never reaches here:
                // `load_shared_profile` returns `None` for it.
                let access_key_id = profile.access_key_id.as_ref()?;
                let secret_access_key = profile.secret_access_key.as_ref()?;
                Some(BedrockCredentials::SigV4(SigV4Credentials {
                    access_key_id: access_key_id.clone(),
                    secret_access_key: secret_access_key.clone(),
                    session_token: profile.session_token.clone(),
                }))
            }),
            Self::Sso => resolve_sso_leg(ctx),
            // Stubbed (see the enum docs): `aws login` uses a
            // distinct cache+DPoP shape, not SSO's.
            Self::Login => None,
            Self::CredentialProcess => ctx
                .profile()
                .and_then(|profile| profile.credential_process.as_deref())
                .and_then(run_credential_process)
                .map(BedrockCredentials::SigV4),
            Self::ContainerCredentials => resolve_container_leg(ctx),
            Self::Imds => resolve_imds_leg(ctx),
        }
    }
}

/// Total wall-clock budget for the remote legs (SSO,
/// container, IMDS) of one resolution: the first remote leg
/// arms the deadline at `now + REMOTE_CRED_TIMEOUT` and every
/// later remote leg shares it (a hanging SSO portal cannot
/// starve the remaining budget, and a slow IMDS cannot
/// outlive it). The SDK's per-provider timeouts differ
/// (IMDS request retries, endpointcreds retryer); the
/// supervisor resolution path is synchronous per run, so one
/// documented bound replaces them (deviation: no retries —
/// the next run retries).
pub const REMOTE_CRED_TIMEOUT: Duration = Duration::from_secs(5);

/// Snapshot-bearer input plus the lazily loaded shared
/// profile and the shared remote-leg deadline for one
/// [`BedrockCredentials::resolve_chain`] walk. The profile
/// loads at most once per walk (file reads are cheap, but
/// `credential_process` execution is not repeated across
/// legs).
struct CredentialChainCtx<'a> {
    snapshot_bearer: Option<&'a str>,
    profile: Option<Option<SharedProfile>>,
    /// Shared remote-leg deadline, armed by the first remote
    /// leg at `now + remote_timeout`.
    remote_deadline: Option<std::time::Instant>,
    /// Budget armed into `remote_deadline`
    /// ([`REMOTE_CRED_TIMEOUT`] in production; tests shrink
    /// it through this field).
    remote_timeout: Duration,
    /// Test seams: portal/OIDC base-URL overrides replacing
    /// the region-derived `https://portal.sso.{region}...` /
    /// `https://oidc.{region}...` defaults (production always
    /// `None` — the SDK has no env override for SSO endpoints).
    sso_portal_base: Option<String>,
    sso_oidc_base: Option<String>,
}

impl<'a> CredentialChainCtx<'a> {
    fn new(snapshot_bearer: Option<&'a str>) -> Self {
        CredentialChainCtx {
            snapshot_bearer,
            profile: None,
            remote_deadline: None,
            remote_timeout: REMOTE_CRED_TIMEOUT,
            sso_portal_base: None,
            sso_oidc_base: None,
        }
    }

    fn profile(&mut self) -> Option<&SharedProfile> {
        self.profile
            .get_or_insert_with(load_shared_profile)
            .as_ref()
    }

    /// Runs one remote leg's HTTP work on a spawned std
    /// thread under the shared deadline: `work` receives the
    /// remaining budget (per-request reqwest timeout), the
    /// thread reports over a channel, and the caller waits
    /// with `recv_timeout` — never blocking on a detached
    /// thread past the bound, never touching the async
    /// runtime (the blocking client is built and used wholly
    /// on the spawned thread). Timeout or worker failure
    /// falls through (`None`) like every other leg.
    fn run_remote(
        &mut self,
        work: impl FnOnce(Duration) -> Option<SigV4Credentials> + Send + 'static,
    ) -> Option<BedrockCredentials> {
        let deadline = self
            .remote_deadline
            .get_or_insert_with(|| std::time::Instant::now() + self.remote_timeout);
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let (sender, receiver) = std::sync::mpsc::channel::<Option<SigV4Credentials>>();
        std::thread::spawn(move || {
            let _ = sender.send(work(remaining));
        });
        receiver
            .recv_timeout(remaining)
            .ok()
            .flatten()
            .map(BedrockCredentials::SigV4)
    }
}

/// Upper bound on one remote-leg HTTP response body. A
/// credentials payload is a few hundred bytes; the cap
/// keeps a misbehaving endpoint from buffering unboundedly
/// in the resolution path.
const REMOTE_MAX_BODY: usize = 1024 * 1024;

/// One completed remote HTTP exchange.
struct HttpReply {
    status: u16,
    body: Vec<u8>,
}

/// Builds the blocking reqwest client for one remote leg.
/// The client is created and used entirely on the spawned
/// worker thread (see [`CredentialChainCtx::run_remote`]) —
/// reqwest-blocking must never run on the async runtime.
/// `budget` bounds each request; the channel deadline in
/// `run_remote` bounds the leg as a whole.
fn remote_client(budget: Duration) -> Option<reqwest::blocking::Client> {
    reqwest::blocking::Client::builder()
        .timeout(budget)
        .build()
        .ok()
}

/// Sends one built request and reads its body capped at
/// [`REMOTE_MAX_BODY`] (`None` on transport error or
/// oversize). Status handling stays with the caller (IMDS
/// token fallback depends on it).
fn http_do(request: reqwest::blocking::RequestBuilder) -> Option<HttpReply> {
    use std::io::Read;
    let response = request.send().ok()?;
    let status = response.status().as_u16();
    let mut body = Vec::new();
    response
        .take(REMOTE_MAX_BODY as u64 + 1)
        .read_to_end(&mut body)
        .ok()?;
    if body.len() > REMOTE_MAX_BODY {
        return None;
    }
    Some(HttpReply { status, body })
}

/// Current Unix time in seconds (0 before the epoch).
fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Whether an RFC 3339 `Expiration` string is already past
/// (`None` when malformed — the SDK surfaces that as a
/// parse error; the chain falls through).
fn expiration_is_expired(text: &str) -> Option<bool> {
    parse_rfc3339_unix_secs(text).map(|expires| expires <= unix_now_secs())
}

/// Parses the shared endpoint-credentials JSON shape
/// (`AccessKeyId`/`SecretAccessKey` required, `Token`
/// optional session token, `Expiration` honored):
/// endpointcreds (`provider.go:30-56,129-148`), IMDS role
/// credentials (`ec2rolecreds/provider.go` resp body), both
/// with `Code`/`Message` error variants on failure status.
/// An expired `Expiration` yields `None` (fallthrough): the
/// SDK returns expiring creds for its cache to refresh, but
/// a fresh per-run resolution has no cache to refresh into
/// (same pin as the process leg).
fn parse_endpoint_credentials(body: &[u8]) -> Option<SigV4Credentials> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    let access_key_id = value
        .get("AccessKeyId")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())?;
    let secret_access_key = value
        .get("SecretAccessKey")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())?;
    if let Some(expiration) = value.get("Expiration").filter(|v| !v.is_null()) {
        let expiration = expiration.as_str()?;
        if expiration_is_expired(expiration)? {
            return None;
        }
    }
    Some(SigV4Credentials {
        access_key_id: access_key_id.to_string(),
        secret_access_key: secret_access_key.to_string(),
        session_token: value
            .get("Token")
            .and_then(serde_json::Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string),
    })
}

/// ECS container credentials endpoint for a relative URI:
/// the SDK concatenates the link-local base verbatim
/// (`ecsContainerURI`, `resolve_credentials.go:258-260`;
/// base at `:56`).
fn container_endpoint_url(relative_uri: &str) -> String {
    format!("http://169.254.170.2{relative_uri}")
}

/// Whether an IP is an allowed container-full-URI http host:
/// loopback, ECS `169.254.170.2`, EKS `169.254.170.23`, or
/// EKS IPv6 `fd00:ec2::23` (`isIPAllowed`,
/// `resolve_credentials.go:305-310`).
fn is_allowed_ip(ip: std::net::IpAddr) -> bool {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4 == Ipv4Addr::new(169, 254, 170, 2)
                || v4 == Ipv4Addr::new(169, 254, 170, 23)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6 == Ipv6Addr::new(0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23)
        }
    }
}

/// Splits an absolute URL into (lowercase scheme, hostname)
/// for the FULL_URI host validation. `None` on any shape
/// without a scheme separator or host.
fn parse_scheme_host(url: &str) -> Option<(String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let hostport = authority.rsplit('@').next()?;
    let hostname = match hostport.strip_prefix('[') {
        Some(stripped) => &stripped[..stripped.find(']')?],
        None => hostport.split(':').next()?,
    };
    if hostname.is_empty() {
        return None;
    }
    Some((scheme.to_ascii_lowercase(), hostname.to_string()))
}

/// Mirrors `isAllowedHost` (`resolve_credentials.go:
/// 286-303`): IP literals check directly; hostnames resolve
/// and *every* resolved address must be allowed. `None`
/// when resolution itself fails (the SDK errors the leg).
fn host_is_allowed(host: &str) -> Option<bool> {
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Some(is_allowed_ip(ip));
    }
    use std::net::ToSocketAddrs;
    let addrs = (host, 80_u16).to_socket_addrs().ok()?;
    for addr in addrs {
        if !is_allowed_ip(addr.ip()) {
            return Some(false);
        }
    }
    Some(true)
}

/// The container authorization token: the file named by
/// `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` wins over
/// `AWS_CONTAINER_AUTHORIZATION_TOKEN` (the SDK's file
/// provider replaces the static token,
/// `resolve_credentials.go:344-354`), read trimmed (a
/// trailing newline is file framing, not credential). A
/// token still containing CR/LF after trimming fails the
/// leg (`resolveAuthToken`, endpointcreds `provider.go:
/// 145-155`); an unreadable file also fails it (`None`
/// outer), distinct from an absent token (empty string).
fn container_auth_token() -> Option<String> {
    if let Some(path) = non_empty_env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
        let contents = std::fs::read_to_string(&path).ok()?;
        let token = contents.trim().to_string();
        if token.contains(['\r', '\n']) {
            return None;
        }
        return Some(token);
    }
    let token = non_empty_env("AWS_CONTAINER_AUTHORIZATION_TOKEN").unwrap_or_default();
    if token.contains(['\r', '\n']) {
        return None;
    }
    Some(token)
}

/// Which container endpoint source the env selected
/// (relative joined to the link-local base, or a full URI
/// still to be validated inside the worker).
enum ContainerSource {
    Relative(String),
    Full(String),
}

/// Validates a FULL_URI inside the remote worker: scheme
/// must be http/https, and http hosts must pass the
/// allowlist (loopback/ECS/EKS link-locals, DNS-resolved
/// hostnames included — `resolveLocalHTTPCredProvider`,
/// `resolve_credentials.go:312-337`). Runs on the spawned
/// worker thread so hostname DNS resolution (which can
/// stall on a broken resolver for the OS timeout) is
/// bounded by the shared `recv_timeout` deadline like
/// every other remote-leg cost; the IP-literal fast path
/// never touches DNS either way.
fn validate_full_uri(url: &str) -> Option<()> {
    let (scheme, hostname) = parse_scheme_host(url)?;
    match scheme.as_str() {
        "http" => {
            if host_is_allowed(&hostname)? {
                Some(())
            } else {
                None
            }
        }
        "https" => Some(()),
        _ => None,
    }
}

/// Container leg: relative URI (joined to the ECS
/// link-local endpoint, no host validation — the host is
/// hardcoded) wins over full URI (host-validated for http;
/// https unchecked, mirroring `resolveLocalHTTPCredProvider`,
/// `resolve_credentials.go:312-337`), then a GET with the
/// optional `Authorization` token header (endpointcreds
/// client middleware). SDK order: relative, then full
/// (`resolve_credentials.go:188-196`). The sync part only
/// picks the source; FULL_URI validation (incl. DNS) and
/// the auth-token file read run inside the worker so the
/// shared deadline bounds them.
fn resolve_container_leg(ctx: &mut CredentialChainCtx) -> Option<BedrockCredentials> {
    let source = match non_empty_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
        Some(relative) => ContainerSource::Relative(container_endpoint_url(&relative)),
        None => ContainerSource::Full(non_empty_env("AWS_CONTAINER_CREDENTIALS_FULL_URI")?),
    };
    ctx.run_remote(move |budget| fetch_container_credentials(&source, budget))
}

/// Worker body for the container leg (see
/// [`resolve_container_leg`]): validates a full URI, reads
/// the auth token, GETs, and parses endpoint credentials.
fn fetch_container_credentials(
    source: &ContainerSource,
    budget: Duration,
) -> Option<SigV4Credentials> {
    let url = match source {
        ContainerSource::Relative(url) => url.as_str(),
        ContainerSource::Full(url) => {
            validate_full_uri(url)?;
            url.as_str()
        }
    };
    let auth_token = container_auth_token()?;
    let client = remote_client(budget)?;
    let mut request = client.get(url);
    if !auth_token.is_empty() {
        request = request.header("Authorization", &auth_token);
    }
    let reply = http_do(request)?;
    if reply.status != 200 {
        return None;
    }
    parse_endpoint_credentials(&reply.body)
}

/// IMDS leg gate: `AWS_EC2_METADATA_DISABLED=true`
/// (case-insensitive) disables the leg outright
/// (`env_config.go:509-518` via `setEC2IMDSClientEnableState`).
fn resolve_imds_leg(ctx: &mut CredentialChainCtx) -> Option<BedrockCredentials> {
    if non_empty_env("AWS_EC2_METADATA_DISABLED")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    {
        return None;
    }
    let endpoint = non_empty_env("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or_else(|| "http://169.254.169.254".to_string());
    let v1_disabled = non_empty_env("AWS_EC2_METADATA_V1_DISABLED")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    ctx.run_remote(move |budget| fetch_imds_credentials(&endpoint, v1_disabled, budget))
}

/// IMDS token TTL requested on the PUT. The Go SDK default
/// is 5 minutes (`imds/token_provider.go:22`
/// `defaultTokenTTL`) — not the 6h IMDSv2 maximum.
const IMDS_TOKEN_TTL_SECS: &str = "300";

/// The IMDS flow (`ec2rolecreds.Retrieve`): PUT token
/// (any failure → IMDSv1 fallback, or leg failure when
/// `AWS_EC2_METADATA_V1_DISABLED` is set — SDK
/// `token_provider.go:150-195` fallback pin), GET role list
/// (first line is the role name), GET role credentials.
/// The SDK's retryer is not reproduced (deadline-bounded
/// single attempts; deviation documented at
/// [`REMOTE_CRED_TIMEOUT`]). The credentials payload
/// must carry `Code` equal-folding "Success" — anything
/// else (including absent) is an error response
/// (`ec2rolecreds/requestCred`, `provider.go:224`).
fn fetch_imds_credentials(
    endpoint: &str,
    v1_disabled: bool,
    budget: Duration,
) -> Option<SigV4Credentials> {
    let client = remote_client(budget)?;
    let base = endpoint.trim_end_matches('/');
    let token: Option<String> = {
        let attempt = http_do(
            client
                .put(format!("{base}/latest/api/token"))
                .header("x-aws-ec2-metadata-token-ttl-seconds", IMDS_TOKEN_TTL_SECS),
        );
        match attempt {
            Some(reply) if reply.status == 200 => {
                let text = String::from_utf8_lossy(&reply.body).trim().to_string();
                if text.is_empty() { None } else { Some(text) }
            }
            _ => None,
        }
    };
    if token.is_none() && v1_disabled {
        return None;
    }
    let mut list_request = client.get(format!("{base}/latest/meta-data/iam/security-credentials/"));
    if let Some(token) = &token {
        list_request = list_request.header("x-aws-ec2-metadata-token", token);
    }
    let list = http_do(list_request)?;
    if list.status != 200 {
        return None;
    }
    let text = String::from_utf8_lossy(&list.body);
    let role = text.lines().next()?.trim_end_matches('\r').trim();
    if role.is_empty() {
        return None;
    }
    let mut creds_request = client.get(format!(
        "{base}/latest/meta-data/iam/security-credentials/{role}"
    ));
    if let Some(token) = &token {
        creds_request = creds_request.header("x-aws-ec2-metadata-token", token);
    }
    let creds = http_do(creds_request)?;
    if creds.status != 200 {
        return None;
    }
    // `Code` must equal-fold "Success" (absent fails too):
    // `ec2rolecreds/requestCred` errors with the body's
    // Code/Message otherwise (`provider.go:224-231`). The
    // container endpoint shape has no such requirement, so
    // the check lives here, not in the shared parser.
    let code_ok = serde_json::from_slice::<serde_json::Value>(&creds.body)
        .ok()
        .and_then(|value| {
            value
                .get("Code")
                .and_then(serde_json::Value::as_str)
                .map(|code| code.eq_ignore_ascii_case("Success"))
        })
        .unwrap_or(false);
    if !code_ok {
        return None;
    }
    parse_endpoint_credentials(&creds.body)
}

/// SSO cached-token file path for `key`:
/// `$HOME/.aws/sso/cache/<sha1-hex(key)>.json`
/// (`ssocreds.StandardCachedTokenFilepath`,
/// `sso_cached_token.go:27-44`).
fn sso_cache_path(home: &str, key: &str) -> String {
    format!("{home}/.aws/sso/cache/{}.json", sha1_hex(key))
}

/// Formats Unix seconds as an RFC 3339 UTC timestamp (the
/// cache write-back `expiresAt` shape).
fn format_rfc3339_utc(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let tod = unix_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60
    )
}

/// SSO leg: IAM Identity Center role credentials via the
/// cached-token portal exchange. Two profile shapes (SDK
/// `resolveSSOCredentials`, `resolve_credentials.go:
/// 209-255`): session form (`sso_session` + `[sso-session]`
/// section; cache key = session name; expired tokens may
/// refresh) and legacy form (`sso_start_url`/`sso_region`
/// on the profile; cache key = start URL; expired tokens
/// never refresh — `ssocreds` Provider errors
/// `InvalidTokenError`). Account/role always come from the
/// profile. Crush clears the SDK bearer provider
/// (`bedrock.go:82`), so this leg produces SigV4 creds,
/// never a bearer presentation.
fn resolve_sso_leg(ctx: &mut CredentialChainCtx) -> Option<BedrockCredentials> {
    let profile = ctx.profile()?.clone();
    let (sso_region, cache_key, session_form) =
        if let (Some(session), Some(start_url), Some(region)) = (
            &profile.sso_session_name,
            &profile.sso_session_start_url,
            &profile.sso_session_region,
        ) {
            let _ = start_url;
            (region.clone(), session.clone(), true)
        } else if let (Some(start_url), Some(region)) =
            (&profile.sso_start_url, &profile.sso_region)
        {
            (region.clone(), start_url.clone(), false)
        } else {
            return None;
        };
    let account_id = profile.sso_account_id.clone()?;
    let role_name = profile.sso_role_name.clone()?;
    let home = non_empty_env("HOME")?;
    let cache_path = sso_cache_path(&home, &cache_key);
    let raw = std::fs::read(&cache_path).ok()?;
    let mut token_file: serde_json::Value = serde_json::from_slice(&raw).ok()?;
    let access_token = token_file
        .get("accessToken")?
        .as_str()
        .filter(|value| !value.is_empty())?
        .to_string();
    let expires_at = parse_rfc3339_unix_secs(token_file.get("expiresAt")?.as_str()?)?;
    let string_field = |name: &str| {
        token_file
            .get(name)
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let registration = if session_form && expires_at <= unix_now_secs() {
        Some((
            string_field("clientId")?,
            string_field("clientSecret")?,
            string_field("refreshToken")?,
        ))
    } else {
        None
    };
    let expired = expires_at <= unix_now_secs();
    if expired && session_form && registration.is_none() {
        // Expired without a cached registration: clean
        // fallthrough — never present the stale token.
        return None;
    }
    if expired && !session_form {
        return None;
    }
    let portal_base = ctx
        .sso_portal_base
        .clone()
        .unwrap_or_else(|| format!("https://portal.sso.{sso_region}.amazonaws.com"));
    let oidc_base = ctx
        .sso_oidc_base
        .clone()
        .unwrap_or_else(|| format!("https://oidc.{sso_region}.amazonaws.com"));
    ctx.run_remote(move |budget| {
        let mut token = access_token;
        if let Some((client_id, client_secret, refresh_token)) = registration {
            token = sso_refresh(
                &oidc_base,
                &client_id,
                &client_secret,
                &refresh_token,
                &cache_path,
                &mut token_file,
                budget,
            )?;
        }
        sso_portal_exchange(&portal_base, &account_id, &role_name, &token, budget)
    })
}

/// SSO token refresh grant (OIDC CreateToken,
/// `service/ssooidc` `POST /token`): requires the full
/// cached registration (`clientId`/`clientSecret`/
/// `refreshToken` in the cache file — `SSOTokenProvider.
/// refreshToken`, `sso_token_provider.go:119-147`). On
/// success the new `accessToken`/`expiresAt` (now +
/// `expiresIn`) and any rotated `refreshToken` are written
/// back to the cache file (tmp + rename, original mode
/// preserved; unknown fields retained via the parsed JSON
/// object — SDK `storeCachedToken`). Cross-process
/// flock/disk-adoption (smithy TokenCache) is not ported;
/// resolution is per-run in-process (documented residual).
fn sso_refresh(
    oidc_base: &str,
    client_id: &str,
    client_secret: &str,
    refresh_token: &str,
    cache_path: &str,
    token_file: &mut serde_json::Value,
    budget: Duration,
) -> Option<String> {
    let client = remote_client(budget)?;
    let request_body = serde_json::json!({
        "clientId": client_id,
        "clientSecret": client_secret,
        "grantType": "refresh_token",
        "refreshToken": refresh_token,
    })
    .to_string();
    let reply = http_do(
        client
            .post(format!("{}/token", oidc_base.trim_end_matches('/')))
            .header("content-type", "application/json")
            .body(request_body),
    )?;
    if reply.status != 200 {
        return None;
    }
    let value: serde_json::Value = serde_json::from_slice(&reply.body).ok()?;
    let new_token = value
        .get("accessToken")?
        .as_str()
        .filter(|token| !token.is_empty())?
        .to_string();
    let expires_in = value
        .get("expiresIn")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let object = token_file.as_object_mut()?;
    object.insert(
        "accessToken".to_string(),
        serde_json::Value::String(new_token.clone()),
    );
    object.insert(
        "expiresAt".to_string(),
        serde_json::Value::String(format_rfc3339_utc(unix_now_secs() + expires_in)),
    );
    if let Some(rotated) = value
        .get("refreshToken")
        .and_then(serde_json::Value::as_str)
        .filter(|token| !token.is_empty())
    {
        object.insert(
            "refreshToken".to_string(),
            serde_json::Value::String(rotated.to_string()),
        );
    }
    // Write back: tmp file beside the cache, original mode
    // preserved where the platform exposes it, then rename
    // over the cache (SDK `storeCachedToken`).
    // Unique per attempt (pid + monotonic counter): two
    // resolutions refreshing concurrently must not share one
    // tmp path (SDK suffixes a nanosecond timestamp).
    static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let attempt = TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let tmp_path = format!("{cache_path}.tmp-{}-{attempt}", std::process::id());
    let serialized = serde_json::to_string(token_file).ok()?;
    std::fs::write(&tmp_path, serialized).ok()?;
    #[cfg(unix)]
    if let Ok(metadata) = std::fs::metadata(cache_path) {
        let _ = std::fs::set_permissions(&tmp_path, metadata.permissions());
    }
    std::fs::rename(&tmp_path, cache_path).ok()?;
    Some(new_token)
}

/// SSO portal exchange (`service/sso` GetRoleCredentials):
/// `GET /federation/credentials?account_id=&role_name=`
/// with the `x-amz-sso_bearer_token` header (smithy
/// schemas). The JSON `roleCredentials.expiration` is
/// epoch milliseconds; expired role credentials fall
/// through like the other legs' pins.
fn sso_portal_exchange(
    portal_base: &str,
    account_id: &str,
    role_name: &str,
    token: &str,
    budget: Duration,
) -> Option<SigV4Credentials> {
    let client = remote_client(budget)?;
    let url = format!(
        "{}/federation/credentials?account_id={}&role_name={}",
        portal_base.trim_end_matches('/'),
        percent_encode_segment(account_id),
        percent_encode_segment(role_name)
    );
    let reply = http_do(client.get(&url).header("x-amz-sso_bearer_token", token))?;
    if reply.status != 200 {
        return None;
    }
    let value: serde_json::Value = serde_json::from_slice(&reply.body).ok()?;
    let role = value.get("roleCredentials")?;
    let access_key_id = role
        .get("accessKeyId")?
        .as_str()
        .filter(|value| !value.is_empty())?;
    let secret_access_key = role
        .get("secretAccessKey")?
        .as_str()
        .filter(|value| !value.is_empty())?;
    let expiration_ms = role
        .get("expiration")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    if expiration_ms <= unix_now_secs() * 1000 {
        return None;
    }
    Some(SigV4Credentials {
        access_key_id: access_key_id.to_string(),
        secret_access_key: secret_access_key.to_string(),
        session_token: role
            .get("sessionToken")
            .and_then(serde_json::Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string),
    })
}

/// SHA-1 hex digest (the SSO cache filename key,
/// `sso_cached_token.go:27-44`). Hand-rolled: the crate
/// set has no SHA-1 (only SHA-2/HMAC), and the SSO cache
/// naming is the one place the chain needs it.
fn sha1_hex(data: &str) -> String {
    sha1(data.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn sha1(message: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
    let bit_len = (message.len() as u64) * 8;
    let mut data = message.to_vec();
    data.push(0x80);
    while data.len() % 64 != 56 {
        data.push(0);
    }
    data.extend_from_slice(&bit_len.to_be_bytes());
    for block in data.chunks(64) {
        debug_assert_eq!(block.len(), 64);
        let mut w = [0_u32; 80];
        for (i, slot) in w.iter_mut().enumerate().take(16) {
            *slot = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        // Indexed schedule expansion: each word reads four
        // earlier words (the `iter_mut` slot form cannot
        // borrow them back).
        #[allow(clippy::needless_range_loop)]
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5a82_7999_u32),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
                _ => (b ^ c ^ d, 0xca62_c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0_u8; 20];
    for (index, word) in h.iter().enumerate() {
        out[index * 4..index * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Env static credentials: first non-empty of each alias pair
/// (`AWS_ACCESS_KEY_ID` before `AWS_ACCESS_KEY`,
/// `AWS_SECRET_ACCESS_KEY` before `AWS_SECRET_KEY`; SDK
/// `env_config.go:97-104`, first-non-empty per field at
/// `:757-764`), both required (`HasKeys`,
/// `aws/credentials.go:165`), plus optional
/// `AWS_SESSION_TOKEN`.
fn env_static_credentials() -> Option<BedrockCredentials> {
    let access_key_id =
        non_empty_env("AWS_ACCESS_KEY_ID").or_else(|| non_empty_env("AWS_ACCESS_KEY"))?;
    let secret_access_key =
        non_empty_env("AWS_SECRET_ACCESS_KEY").or_else(|| non_empty_env("AWS_SECRET_KEY"))?;
    Some(BedrockCredentials::SigV4(SigV4Credentials {
        access_key_id,
        secret_access_key,
        session_token: non_empty_env("AWS_SESSION_TOKEN"),
    }))
}

/// The selected shared profile's merged view (config file
/// under credentials file; see [`load_shared_profile`]).
/// A profile carrying the SDK partial-credentials error
/// never materializes as a `SharedProfile` at all (the load
/// returns `None`), so every leg that reads one — static,
/// process, region — falls through together.
#[derive(Clone)]
struct SharedProfile {
    access_key_id: Option<String>,
    secret_access_key: Option<String>,
    session_token: Option<String>,
    credential_process: Option<String>,
    region: Option<String>,
    /// Legacy SSO profile fields (`sso_start_url`,
    /// `sso_region`, `sso_account_id`, `sso_role_name`).
    sso_start_url: Option<String>,
    sso_region: Option<String>,
    sso_account_id: Option<String>,
    sso_role_name: Option<String>,
    /// `sso_session` profile key (session-form SSO).
    sso_session_name: Option<String>,
    /// `sso_start_url`/`sso_region` from the config file's
    /// `[sso-session <name>]` section (session form only).
    sso_session_start_url: Option<String>,
    sso_session_region: Option<String>,
}

impl std::fmt::Debug for SharedProfile {
    /// Manual Debug: key material, the session token, and
    /// the credential-process command (which may embed
    /// secrets in its arguments) must never print.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedProfile")
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "credential_process",
                &self.credential_process.as_ref().map(|_| "[redacted]"),
            )
            .field("region", &self.region)
            .field("sso_start_url", &self.sso_start_url)
            .field("sso_region", &self.sso_region)
            .field("sso_account_id", &self.sso_account_id)
            .field("sso_role_name", &self.sso_role_name)
            .field("sso_session_name", &self.sso_session_name)
            .field("sso_session_start_url", &self.sso_session_start_url)
            .field("sso_session_region", &self.sso_session_region)
            .finish()
    }
}

/// Loads the selected shared profile from the AWS shared
/// config/credentials files, or `None` when no usable
/// profile section exists.
///
/// Pins (aws-sdk-go-v2/config v1.33.21):
///
/// - Profile selection: first non-empty of `AWS_PROFILE`,
///   `AWS_DEFAULT_PROFILE` (`env_config.go:109-112`,
///   `:757-764`), else `default` (`shared_config.go:90`,
///   `:594-596`).
/// - Files: `AWS_SHARED_CREDENTIALS_FILE` else
///   `$HOME/.aws/credentials`; `AWS_CONFIG_FILE` else
///   `$HOME/.aws/config` (`env_config.go:41-43`, `:355-356`,
///   `:649-674`; defaults `shared_config.go:143-167`).
///   Missing/unreadable files are skipped as empty
///   (`loadIniFiles`, `shared_config.go:799-822`).
/// - Config-file sections: `[default]` and `[profile X]`
///   name profiles; a bare `[X]` (X not `default`) section is
///   dropped (`processConfigSections`, `shared_config.go:
///   713-750`). Credentials-file sections are named bare,
///   and a `[profile X]` section there is dropped
///   (`processCredentialsSections`, `:780-798`).
/// - Merge (credentials file over config file,
///   `mergeSections`, `shared_config.go:824-925`): presence-
///   based overrides — the access/secret pair overrides only
///   when the credentials file *has both keys* (even empty
///   values override, clearing config values), with
///   `aws_session_token` following the pair the same way;
///   other keys (`region`, `credential_process`) override per
///   key when present in the credentials file, empty values
///   included (`mergeStringKey`, `:926-943`). Completeness
///   for credential use still requires a non-empty pair
///   (`HasKeys`).
/// - Partial-credentials error: a one-sided credential key
///   (access XOR secret, presence-based) records an error on
///   its section (`:828-834`); the credentials section's
///   errors replace the config section's (`:843`), and a
///   profile carrying errors is refused wholesale
///   (`setFromIniSection`, `:1077-1083`). So: credentials
///   section present → error iff its side is one-sided
///   (a complete credentials pair therefore clears a
///   one-sided config side); credentials section absent →
///   error iff the config side is one-sided. On error this
///   load returns `None`: no static creds, no
///   `credential_process`, no region (Go fails the whole
///   `LoadDefaultConfig`; the `Option` chain falls through
///   instead — documented deviation).
fn load_shared_profile() -> Option<SharedProfile> {
    let profile_name = non_empty_env("AWS_PROFILE")
        .or_else(|| non_empty_env("AWS_DEFAULT_PROFILE"))
        .unwrap_or_else(|| "default".to_string());
    let home = non_empty_env("HOME");
    let credentials_path = shared_file_path("AWS_SHARED_CREDENTIALS_FILE", &home, "credentials");
    let config_path = shared_file_path("AWS_CONFIG_FILE", &home, "config");

    let mut values: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut config_section_present = false;
    if let Some(path) = &config_path
        && let Some(sections) = read_ini_sections(path, config_section_profile)
        && let Some(section) = section_profile(&sections, &profile_name)
    {
        config_section_present = true;
        values.extend(section.iter().map(|(k, v)| (k.clone(), v.clone())));
    }
    let mut credentials_values: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    let mut credentials_section_present = false;
    if let Some(path) = &credentials_path
        && let Some(sections) = read_ini_sections(path, credentials_section_profile)
        && let Some(section) = section_profile(&sections, &profile_name)
    {
        credentials_section_present = true;
        credentials_values.extend(section.iter().map(|(k, v)| (k.clone(), v.clone())));
    }

    // Partial-credentials error state (see the fn docs):
    // presence-based, credentials side wins when present.
    let has =
        |values: &std::collections::HashMap<String, String>, key: &str| values.contains_key(key);
    let partial_error = if credentials_section_present {
        has(&credentials_values, "aws_access_key_id")
            != has(&credentials_values, "aws_secret_access_key")
    } else {
        config_section_present
            && (has(&values, "aws_access_key_id") != has(&values, "aws_secret_access_key"))
    };
    if partial_error {
        return None;
    }

    if credentials_section_present {
        // Presence-based pair override (`mergeSections`
        // `:848-877`): both keys present — even empty — replace
        // the config pair; the session token follows the pair
        // the same way (`mergeStringKey`, `:926-943`).
        if has(&credentials_values, "aws_access_key_id")
            && has(&credentials_values, "aws_secret_access_key")
        {
            for key in [
                "aws_access_key_id",
                "aws_secret_access_key",
                "aws_session_token",
            ] {
                if let Some(value) = credentials_values.get(key) {
                    values.insert(key.to_string(), value.clone());
                }
            }
        }
        // Per-key overrides, empty values included. The SSO
        // keys are in the SDK's merged string-key list too
        // (`shared_config.go:875-912`).
        for key in [
            "region",
            "credential_process",
            "sso_start_url",
            "sso_region",
            "sso_account_id",
            "sso_role_name",
            "sso_session",
        ] {
            if let Some(value) = credentials_values.get(key) {
                values.insert(key.to_string(), value.clone());
            }
        }
    }

    let access_key_id = non_empty_value(values.get("aws_access_key_id")).map(str::to_string);
    let secret_access_key =
        non_empty_value(values.get("aws_secret_access_key")).map(str::to_string);
    let sso_session_name = non_empty_value(values.get("sso_session")).map(str::to_string);
    // Session-form SSO reads its start URL/region from the
    // config file's `[sso-session <name>]` section (SDK
    // `SSOSession` resolution, `shared_config.go:170-190`).
    let (sso_session_start_url, sso_session_region) = match (&sso_session_name, &config_path) {
        (Some(session), Some(path)) => {
            match read_ini_sections(path, |name| {
                name.strip_prefix("sso-session ").map(str::to_string)
            }) {
                Some(sections) => match sections.get(session) {
                    Some(section) => (
                        non_empty_value(section.get("sso_start_url")).map(str::to_string),
                        non_empty_value(section.get("sso_region")).map(str::to_string),
                    ),
                    None => (None, None),
                },
                None => (None, None),
            }
        }
        _ => (None, None),
    };
    if access_key_id.is_none()
        && secret_access_key.is_none()
        && non_empty_value(values.get("credential_process")).is_none()
        && non_empty_value(values.get("region")).is_none()
        && non_empty_value(values.get("aws_session_token")).is_none()
        && non_empty_value(values.get("sso_start_url")).is_none()
        && sso_session_name.is_none()
    {
        // No section carried anything usable: treat as no
        // profile (the SDK's profile-not-exist error shape,
        // `shared_config.go:959-965`, as fallthrough here).
        return None;
    }
    Some(SharedProfile {
        access_key_id,
        secret_access_key,
        session_token: non_empty_value(values.get("aws_session_token")).map(str::to_string),
        credential_process: non_empty_value(values.get("credential_process")).map(str::to_string),
        region: non_empty_value(values.get("region")).map(str::to_string),
        sso_start_url: non_empty_value(values.get("sso_start_url")).map(str::to_string),
        sso_region: non_empty_value(values.get("sso_region")).map(str::to_string),
        sso_account_id: non_empty_value(values.get("sso_account_id")).map(str::to_string),
        sso_role_name: non_empty_value(values.get("sso_role_name")).map(str::to_string),
        sso_session_name,
        sso_session_start_url,
        sso_session_region,
    })
}

/// Picks the shared file for `env_name`, else
/// `$HOME/.aws/<file>` when `HOME` is set.
fn shared_file_path(env_name: &str, home: &Option<String>, file: &str) -> Option<String> {
    if let Some(path) = non_empty_env(env_name) {
        return Some(path);
    }
    home.as_ref().map(|home| format!("{home}/.aws/{file}"))
}

/// Non-empty `&str` view of an optional INI value.
fn non_empty_value(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).filter(|value| !value.is_empty())
}

/// Config-file section name to profile name: `[default]`
/// (case-insensitive) is `default`, `[profile X]` is `X`,
/// anything else (bare `[X]`, SSO-session/services sections)
/// maps to `None` and is dropped, mirroring
/// `processConfigSections` (`shared_config.go:713-750`).
fn config_section_profile(name: &str) -> Option<String> {
    if name.eq_ignore_ascii_case("default") {
        return Some("default".to_string());
    }
    if let Some(profile) = name.strip_prefix("profile ") {
        // Full remainder is the profile name (`[profile a b
        // c]` is profile `a b c`); the parser already joined
        // type and remainder with one space.
        if !profile.is_empty() {
            return Some(profile.to_string());
        }
    }
    None
}

/// Credentials-file section name to profile name: bare
/// names pass through (full remainder), but a `[profile X]`
/// section is dropped explicitly (`processCredentialsSections`,
/// `shared_config.go:780-798`).
fn credentials_section_profile(name: &str) -> Option<String> {
    if name.starts_with("profile ") {
        return None;
    }
    Some(name.to_string())
}

/// Reads and parses an INI file, returning sections keyed by
/// profile name (via `name_of`). Missing/unreadable files
/// yield `None` (the SDK skips them as empty,
/// `shared_config.go:803-808`). Duplicate sections for one
/// profile merge with later keys winning (the SDK parser
/// reuses one section container per name).
fn read_ini_sections(
    path: &str,
    name_of: impl Fn(&str) -> Option<String>,
) -> Option<std::collections::HashMap<String, std::collections::HashMap<String, String>>> {
    let content = std::fs::read_to_string(path).ok()?;
    let mut sections: std::collections::HashMap<String, std::collections::HashMap<String, String>> =
        std::collections::HashMap::new();
    for (raw_name, values) in parse_ini(&content) {
        if let Some(name) = name_of(&raw_name) {
            sections.entry(name).or_default().extend(values);
        }
    }
    Some(sections)
}

/// The profile's values from a parsed section map, when the
/// section exists. `default` also matches a
/// case-insensitive `default` section name.
fn section_profile<'a>(
    sections: &'a std::collections::HashMap<String, std::collections::HashMap<String, String>>,
    profile_name: &str,
) -> Option<&'a std::collections::HashMap<String, String>> {
    match sections.get(profile_name) {
        Some(values) => Some(values),
        None if profile_name == "default" => sections
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("default"))
            .map(|(_, values)| values),
        None => None,
    }
}

/// Parses AWS shared INI content into ordered `(section,
/// key-value)` pairs, mirroring the SDK's lenient parser
/// (`aws-sdk-go-v2/config/internal/ini`):
///
/// - Blank lines and full-line comments (first non-space
///   char `#` or `;`) are skipped (`tokenize.go:9-14`,
///   `isLineComment`).
/// - Trailing property comments cut at `" #"`, `" ;"`,
///   `"\t#"`, `"\t;"` (a `#`/`;` glued to the value stays);
///   profile lines cut at any `#`/`;` (`strings.go:
///   trimPropertyComment`, `trimProfileComment`).
/// - Properties split at the first `=` (or the first `:`
///   when it precedes any `=`, legacy) with key and value
///   space-trimmed; keys are lowercased; matching surrounding
///   single/double quotes are stripped from values
///   (`strings.go: splitProperty`, `legacyStrconv`).
/// - Unrecognized lines are ignored, never an error
///   (`tokenize.go:23`); properties before any section are
///   dropped. A separator-less line continues the previous
///   property's value only when it begins with a space or
///   tab (`asContinuation`, `tokenize.go:82-92`); a
///   column-0 separator-less line is ignored entirely and
///   the previous value stays intact. Indented lines with a
///   separator are promoted to properties (the SDK's
///   orphan-subproperty promotion) — the flat keys this
///   resolver reads never nest in practice. CRLF endings are
///   tolerated (the trailing `\r` is dropped per line).
fn parse_ini(content: &str) -> Vec<(String, std::collections::HashMap<String, String>)> {
    let mut sections: Vec<(String, std::collections::HashMap<String, String>)> = Vec::new();
    let mut current_key: Option<String> = None;
    for raw_line in content.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let indented = line.starts_with([' ', '\t']);
        let left = line.trim_start_matches([' ', '\t']);
        if left.starts_with('#') || left.starts_with(';') {
            continue;
        }
        if let Some(name) = parse_ini_profile_line(line) {
            sections.push((name, std::collections::HashMap::new()));
            current_key = None;
            continue;
        }
        let Some((key, value)) = split_ini_property(line) else {
            // Continuation of the previous property value —
            // indented lines only; a column-0 garbage line
            // is ignored (SDK `asContinuation`).
            if indented
                && let (Some(section), Some(key)) = (sections.last_mut(), current_key.as_ref())
                && let Some(previous) = section.1.get_mut(key)
                && !previous.is_empty()
            {
                previous.push('\n');
                previous.push_str(left);
            }
            continue;
        };
        let Some((_, values)) = sections.last_mut() else {
            continue;
        };
        values.insert(key.clone(), value);
        current_key = Some(key);
    }
    sections
}

/// A `[name]` profile line: trailing comment cut at the
/// first `#`/`;`, brackets required, inner name trimmed with
/// an optional `type ` prefix rejoined by one space (SDK
/// `tokenize.go: asProfile`, `strings.go: splitProfile`).
fn parse_ini_profile_line(line: &str) -> Option<String> {
    let mut end = line.len();
    for marker in ['#', ';'] {
        if let Some(index) = line.find(marker) {
            end = end.min(index);
        }
    }
    let trimmed = line[..end].trim();
    let inner = trimmed.strip_prefix('[')?.strip_suffix(']')?.trim();
    if inner.is_empty() {
        return None;
    }
    // SDK `splitProfile`: the type runs to the first
    // whitespace run and the name is the full remainder
    // after it (`[profile a b c]` → type `profile`, name
    // `a b c`), rejoined here with one space.
    let split = inner
        .char_indices()
        .find(|(_, ch)| *ch == ' ' || *ch == '\t')
        .map(|(index, _)| index);
    match split {
        Some(index) => {
            let name = inner[index..].trim_start_matches([' ', '\t']);
            if name.is_empty() {
                return None;
            }
            Some(format!("{} {name}", &inner[..index]))
        }
        None => Some(inner.to_string()),
    }
}

/// One `key = value` property (also `key: value`, legacy).
/// Returns the lowercased key and the trimmed, unquoted
/// value, or `None` when the line carries no separator.
fn split_ini_property(line: &str) -> Option<(String, String)> {
    let mut cut = line.len();
    for marker in [" #", " ;", "\t#", "\t;"] {
        if let Some(index) = line.find(marker) {
            cut = cut.min(index);
        }
    }
    let body = line[..cut].trim_end_matches([' ', '\t']);
    let equals = body.find('=');
    let colon = body.find(':');
    let separator = match (equals, colon) {
        (Some(eq), Some(co)) if co < eq => co,
        (Some(eq), _) => eq,
        (None, Some(co)) => co,
        (None, None) => return None,
    };
    let key = body[..separator].trim().to_ascii_lowercase();
    if key.is_empty() {
        return None;
    }
    let value = body[separator + 1..].trim();
    let value = match value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
        Some(unquoted) => unquoted,
        None => match value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
            Some(unquoted) => unquoted,
            None => value,
        },
    };
    Some((key, value.to_string()))
}

/// Upper bound on one `credential_process` execution. The
/// SDK's `processcreds` provider defaults to one minute
/// (`credentials/processcreds/provider.go:31-32`
/// `DefaultTimeout`); the supervisor resolution path is
/// synchronous per run, so the bound stays at the SDK value
/// rather than an invented shorter one.
pub const CREDENTIAL_PROCESS_TIMEOUT: Duration = Duration::from_secs(60);

/// Upper bound on captured `credential_process` stdout. The
/// SDK buffers stdout unbounded (`executeCredentialProcess`
/// grows a `bytes.Buffer` without limit,
/// `provider.go:244-248`); the supervisor caps capture at
/// 64 KiB (a real credentials payload is a few hundred
/// bytes) and fails the leg past the cap rather than
/// buffering arbitrarily. Output past the cap is drained
/// and discarded so the child never blocks on a full pipe.
pub const CREDENTIAL_PROCESS_MAX_OUTPUT: usize = 64 * 1024;

/// Runs a profile `credential_process` command and parses
/// its stdout credentials. Mirrors the SDK `processcreds`
/// provider (`credentials/processcreds/provider.go`):
/// `sh -c <command>` on unix (`cmd.exe /C` on Windows) with
/// the inherited environment, stdin and stderr attached to
/// the console (MFA prompts), stdout captured as JSON
/// (`DefaultNewCommandBuilder`, `:110-141`). The JSON must
/// carry `Version: 1` and non-empty `AccessKeyId` /
/// `SecretAccessKey`; `SessionToken` is optional and a
/// present `Expiration` (RFC 3339) is honored (`Retrieve`,
/// `:186-231`).
///
/// The whole execution — child exit *and* stdout EOF — is
/// bounded by one deadline: the reader thread reports over
/// a channel and the caller waits on it with
/// `recv_timeout` for the remaining budget, never joining
/// the reader. A grandchild that inherits the stdout pipe
/// and outlives the shell therefore cannot hang resolution
/// past the bound (the reader is detached on timeout).
///
/// Deviations forced by the `Option` chain shape (the SDK
/// returns a provider error instead): a failed/timed-out
/// process, unparseable or wrong-version output, missing
/// keys, malformed `Expiration`, and an already-expired
/// `Expiration` all yield `None` (fallthrough) rather than
/// an error. Expired credentials in the SDK are returned
/// with `CanExpire` set and refreshed by the credentials
/// cache on next use (`:221-224`); treating them as absent
/// here matches the net effect for a fresh per-run
/// resolution.
fn run_credential_process(command: &str) -> Option<SigV4Credentials> {
    run_credential_process_with_timeout(command, CREDENTIAL_PROCESS_TIMEOUT)
}

/// [`run_credential_process`] with an explicit execution
/// bound (the test seam for the grandchild-holds-stdout and
/// output-cap cases).
fn run_credential_process_with_timeout(
    command: &str,
    timeout: Duration,
) -> Option<SigV4Credentials> {
    use std::io::Read;
    use std::process::Stdio;

    if command.trim().is_empty() {
        return None;
    }
    #[cfg(windows)]
    let mut cmd = {
        let mut cmd = std::process::Command::new("cmd.exe");
        cmd.arg("/C").arg(command);
        cmd
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut cmd = std::process::Command::new("sh");
        cmd.arg("-c").arg(command);
        cmd
    };
    cmd.stdin(Stdio::inherit())
        .stderr(Stdio::inherit())
        .stdout(Stdio::piped());
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    // Reader thread: drain stdout to EOF, keeping at most
    // the cap and flagging overflow; report over the channel
    // so the caller waits with the shared deadline instead
    // of joining (a grandchild holding the pipe open must
    // not block past it).
    let (sender, receiver) = std::sync::mpsc::channel::<(Vec<u8>, bool)>();
    std::thread::spawn(move || {
        let mut buf: Vec<u8> = Vec::new();
        let mut overflow = false;
        let mut chunk = [0_u8; 8192];
        loop {
            match stdout.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    let piece = &chunk[..read];
                    if buf.len() < CREDENTIAL_PROCESS_MAX_OUTPUT {
                        let room = CREDENTIAL_PROCESS_MAX_OUTPUT - buf.len();
                        buf.extend_from_slice(&piece[..piece.len().min(room)]);
                        if piece.len() > room {
                            overflow = true;
                        }
                    } else {
                        overflow = true;
                    }
                }
            }
        }
        let _ = sender.send((buf, overflow));
    });
    let deadline = std::time::Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    // Receiver drops here; the reader thread
                    // is detached and its send will fail.
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    };
    if !status.success() {
        return None;
    }
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    let (output, overflow) = receiver.recv_timeout(remaining).ok()?;
    if overflow {
        return None;
    }
    parse_credential_process_output(&output)
}

/// Parses one `credential_process` stdout payload (see
/// [`run_credential_process`]).
fn parse_credential_process_output(output: &[u8]) -> Option<SigV4Credentials> {
    let value: serde_json::Value = serde_json::from_slice(output).ok()?;
    if value.get("Version").and_then(serde_json::Value::as_i64) != Some(1) {
        return None;
    }
    let access_key_id = value
        .get("AccessKeyId")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())?;
    let secret_access_key = value
        .get("SecretAccessKey")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())?;
    // A JSON null `Expiration` counts as absent (no expiry);
    // any other non-string shape is malformed output.
    if let Some(expiration) = value.get("Expiration").filter(|v| !v.is_null()) {
        let expiration = expiration.as_str()?;
        let expires_at = parse_rfc3339_unix_secs(expiration)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs() as i64)
            .unwrap_or(0);
        if expires_at <= now {
            return None;
        }
    }
    Some(SigV4Credentials {
        access_key_id: access_key_id.to_string(),
        secret_access_key: secret_access_key.to_string(),
        session_token: value
            .get("SessionToken")
            .and_then(serde_json::Value::as_str)
            .filter(|token| !token.is_empty())
            .map(str::to_string),
    })
}

/// Parses an RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SS` with
/// optional fractional seconds and a `Z` or `±HH:MM` offset)
/// to Unix seconds. `None` on any malformed shape.
fn parse_rfc3339_unix_secs(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 20 {
        return None;
    }
    let digit = |index: usize| -> Option<i64> {
        let byte = *bytes.get(index)?;
        if byte.is_ascii_digit() {
            Some((byte - b'0') as i64)
        } else {
            None
        }
    };
    let number = |start: usize, len: usize| -> Option<i64> {
        let mut value: i64 = 0;
        for offset in 0..len {
            value = value * 10 + digit(start + offset)?;
        }
        Some(value)
    };
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || !(bytes[10] == b'T' || bytes[10] == b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year = number(0, 4)?;
    let month = number(5, 2)?;
    let day = number(8, 2)?;
    let hour = number(11, 2)?;
    let minute = number(14, 2)?;
    let second = number(17, 2)?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut index = 19;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == start {
            return None;
        }
    }
    let offset_secs: i64 = match bytes.get(index) {
        Some(b'Z' | b'z') => {
            index += 1;
            0
        }
        Some(sign @ (b'+' | b'-')) => {
            if bytes.get(index + 3) != Some(&b':') {
                return None;
            }
            let offset = number(index + 1, 2)? * 3600 + number(index + 4, 2)? * 60;
            index += 6;
            if *sign == b'+' { offset } else { -offset }
        }
        _ => return None,
    };
    if index != bytes.len() {
        return None;
    }
    let days = days_from_civil(year, month as u32, day as u32);
    Some(days * 86_400 + hour * 3600 + minute * 60 + second - offset_secs)
}

/// Days since the Unix epoch to a civil date (Howard
/// Hinnant's algorithm, inverse of [`civil_from_days`]).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year_adj = if month <= 2 { year - 1 } else { year };
    let era = if year_adj >= 0 {
        year_adj
    } else {
        year_adj - 399
    } / 400;
    let yoe = year_adj - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Serializes every test that reads or mutates the shared
/// `AWS_*`/`HOME` process environment (this module's chain
/// tests and `provider`'s bedrock resolution tests), so
/// their env windows cannot interleave. The lock itself is the
/// crate-wide one: `HOME` is a path key, and a guard that only
/// excluded this module's tests left the workspace-config tests
/// free to move it underneath them.
#[cfg(test)]
pub(crate) fn lock_aws_env_for_tests() -> crate::test_env::PathEnvGuard {
    crate::test_env::blocking_lock_path_env()
}

impl std::fmt::Debug for BedrockCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BedrockCredentials::Bearer(_) => f.debug_tuple("Bearer").field(&"[redacted]").finish(),
            BedrockCredentials::SigV4(credentials) => {
                f.debug_tuple("SigV4").field(credentials).finish()
            }
        }
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The region encoded in a `bedrock-runtime.{region}` base-URL
/// host, when the host has that shape.
pub fn region_from_base_url(base_url: &str) -> Option<String> {
    let authority = match base_url.split_once("://") {
        Some((_, rest)) => rest,
        None => base_url,
    };
    let authority = authority.split(['/', '?', '#']).next().unwrap_or_default();
    // Strip any userinfo, then any port.
    let host = authority.rsplit('@').next().unwrap_or_default();
    let host = host.split(':').next().unwrap_or_default();
    let mut labels = host.split('.');
    if !labels
        .next()
        .is_some_and(|label| label.eq_ignore_ascii_case("bedrock-runtime"))
    {
        return None;
    }
    labels
        .next()
        .filter(|region| !region.is_empty())
        .map(|region| region.to_ascii_lowercase())
}

/// Resolves the Bedrock region: the region encoded in
/// `base_url`'s host when present, else `AWS_REGION`, else
/// `AWS_DEFAULT_REGION`, else the shared profile's region,
/// else `us-east-1`. See [`resolve_bedrock_region_with_option`]
/// for the full order.
pub fn resolve_bedrock_region(base_url: &str) -> String {
    resolve_bedrock_region_with_option(base_url, None, "us-east-1")
}

/// Resolves the Bedrock region like [`resolve_bedrock_region`],
/// with `default_region` as the final fallback.
pub fn resolve_bedrock_region_with_default(base_url: &str, default_region: &str) -> String {
    resolve_bedrock_region_with_option(base_url, None, default_region)
}

/// Resolves the Bedrock region, first hit wins:
///
/// 1. The region encoded in `base_url`'s
///    `bedrock-runtime.{region}` host. Rust-only tier: Go
///    derives the endpoint host *from* the region
///    (`bedrock.go:148`) and the coordinator never passes a
///    base URL for Bedrock (`provider_bedrock.go:21-49`), so
///    there is no Go row to contradict; an explicit
///    bedrock-runtime host names the endpoint region, and
///    SigV4 signing must use that same region.
/// 2. `option_region`: the Go `WithBedrock(region)` option —
///    `eu-west-1` for the `bedrock-europe` provider id, empty
///    otherwise (`provider_bedrock.go:41-46`). Go checks this
///    option before the env vars (`bedrock.go:97`, and via
///    `WithRegion` into `LoadDefaultConfig` at `:71-73`), so
///    it wins over env and profile. There is no snapshot
///    `region` field in Go's `ProviderConfig`
///    (`internal/config/config.go:112-152`); the entry id is
///    the snapshot-side source of this option.
/// 3. `AWS_REGION`, then `AWS_DEFAULT_REGION` (SDK
///    `regionEnvKeys`, `env_config.go:105-108`; Go comment at
///    `bedrock.go:93-95`).
/// 4. The selected shared profile's `region`
///    (`load_shared_profile`; SDK `LoadDefaultConfig` region
///    resolution falls through env to the profile,
///    `config/resolve.go: resolveRegion`).
/// 5. `default_region` (Go's `us-east-1` final fallback,
///    `bedrock.go:85-86`, `:105`).
pub fn resolve_bedrock_region_with_option(
    base_url: &str,
    option_region: Option<&str>,
    default_region: &str,
) -> String {
    if let Some(region) = region_from_base_url(base_url) {
        return region;
    }
    if let Some(region) = option_region.filter(|region| !region.is_empty()) {
        return region.to_string();
    }
    for name in ["AWS_REGION", "AWS_DEFAULT_REGION"] {
        if let Some(region) = non_empty_env(name) {
            return region;
        }
    }
    if let Some(region) = load_shared_profile().and_then(|profile| profile.region) {
        return region;
    }
    default_region.to_string()
}

/// AWS Bedrock InvokeModel streaming client.
pub struct BedrockProvider {
    pub transport: Arc<Transport>,
    /// API base; empty derives
    /// `https://bedrock-runtime.{region}.amazonaws.com` from
    /// `region` (resolution and tests pass an explicit base).
    pub base_url: String,
    pub region: String,
    pub model: String,
    pub credentials: BedrockCredentials,
    /// Anthropic `max_tokens` (mandatory on Bedrock too).
    pub max_tokens: i64,
    /// Per-request idle timeout for the transport watchdog;
    /// `None` disables it.
    pub request_timeout: Option<Duration>,
    /// Validated reasoning effort for this run (resolution in
    /// `crate::provider`); drives the Anthropic effort fields in
    /// the InvokeModel body when set.
    pub effort: Option<String>,
}

impl BedrockProvider {
    /// Builds a provider on `transport` for `model` in `region`
    /// (empty region falls back to `us-east-1`), authenticating
    /// with `credentials`. The endpoint base derives from the
    /// region unless [`BedrockProvider::with_base_url`] says
    /// otherwise.
    pub fn new(
        transport: Arc<Transport>,
        region: String,
        model: String,
        credentials: BedrockCredentials,
    ) -> Self {
        BedrockProvider {
            transport,
            base_url: String::new(),
            region: if region.is_empty() {
                "us-east-1".to_string()
            } else {
                region
            },
            model,
            credentials,
            max_tokens: DEFAULT_ANTHROPIC_MAX_TOKENS,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            effort: None,
        }
    }

    /// Sets the validated reasoning effort driving the Anthropic
    /// `output_config.effort` and adaptive `thinking` fields
    /// (`None` omits both).
    pub fn with_effort(mut self, effort: Option<String>) -> Self {
        self.effort = effort;
        self
    }

    /// Overrides the API base the `/model/...` path appends to.
    pub fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url;
        self
    }

    /// Sets the Anthropic `max_tokens` sent in the body.
    pub fn with_max_tokens(mut self, max_tokens: i64) -> Self {
        self.max_tokens = max_tokens;
        self
    }

    /// Overrides the per-request timeout (`None` disables the
    /// transport watchdog; see [`TimeoutBudgets::from_timeout`]).
    pub fn with_request_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.request_timeout = timeout;
        self
    }

    fn endpoint(&self) -> String {
        let base = if self.base_url.trim().is_empty() {
            format!("https://bedrock-runtime.{}.amazonaws.com", self.region)
        } else {
            self.base_url.trim_end_matches('/').to_string()
        };
        // The model segment is percent-encoded on the wire
        // (e.g. inference-profile ids carry a `:` that must
        // travel as `%3A`), so the request URI equals the
        // canonical URI SigV4 signs; raw interpolation would
        // sign one URI and send another.
        format!(
            "{base}/model/{}/invoke-with-response-stream",
            encode_model_path(&self.model)
        )
    }
}

impl Provider for BedrockProvider {
    fn stream<'a>(
        &'a self,
        ctx: &'a ProviderCtx,
        req: ProviderRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ProviderStream, ProviderError>> + Send + 'a>> {
        let transport = self.transport.clone();
        let token = ctx.token.clone();
        let url = self.endpoint();
        // Go `sendBedrock`: the Anthropic messages body with
        // `model`/`stream` removed and `anthropic_version`
        // injected (bedrock betas ride no header here).
        let mut body = json!({
            "max_tokens": self.max_tokens,
            "messages": build_messages(&req.messages, &req.prompt),
            "anthropic_version": BEDROCK_ANTHROPIC_VERSION,
        });
        // The InvokeModel body is the Messages shape (Go `sendBedrock`),
        // so structured sections ride the same top-level `system` field.
        if let Some(blocks) = crate::prompt::anthropic_system_blocks(&req.system) {
            body["system"] = json!(blocks);
        }
        if !req.tools.is_empty() {
            body["tools"] = json!(
                req.tools
                    .iter()
                    .map(|tool| json!({
                        "name": tool.name,
                        "description": tool.description,
                        "input_schema": tool.input_schema,
                    }))
                    .collect::<Vec<_>>()
            );
        }
        // Go `sendBedrock` reuses the Anthropic Messages body, so
        // the effort fields ride here exactly as on Messages.
        apply_effort_fields(&mut body, &self.model, &self.effort);
        // The exact body bytes are signed, so serialize once
        // here; the transport re-serializes the same `Value`
        // deterministically for the wire.
        let body_bytes = match serde_json::to_vec(&body) {
            Ok(bytes) => bytes,
            Err(err) => {
                return Box::pin(async move {
                    Err(ProviderError::new(format!("serialize request body: {err}")))
                });
            }
        };
        let headers: Vec<(String, String)> = match &self.credentials {
            BedrockCredentials::Bearer(token) => {
                vec![("authorization".to_string(), format!("Bearer {token}"))]
            }
            BedrockCredentials::SigV4(credentials) => {
                let (amz_date, date_stamp) = amz_date_now();
                sign_sigv4_headers(
                    credentials,
                    &self.region,
                    &url,
                    &body_bytes,
                    &amz_date,
                    &date_stamp,
                )
            }
        };
        let budgets = TimeoutBudgets::from_timeout(self.request_timeout);
        Box::pin(async move {
            let mut events = transport
                .post_eventstream_with_budgets(url, headers, body, &token, budgets)
                .await?;
            let stream: ProviderStream = Box::pin(async_stream::stream! {
                let mut state = EventState::default();
                while let Some(item) = events.next().await {
                    match item {
                        Err(err) => {
                            yield ProviderPart::Error(err);
                            return;
                        }
                        Ok(payload) => {
                            let text = String::from_utf8_lossy(&payload);
                            match state.consume(&text) {
                                Consume::Parts(parts) => {
                                    for part in parts {
                                        yield part;
                                    }
                                }
                                Consume::Error(err) => {
                                    yield ProviderPart::Error(err);
                                    return;
                                }
                            }
                        }
                    }
                }
                for part in state.end_parts() {
                    yield part;
                }
            });
            Ok(stream)
        })
    }
}

/// Signs one request with AWS Signature Version 4 (service
/// `bedrock`) and returns the headers to send: `x-amz-date`,
/// the session token when present, and `authorization`.
/// `content-type` and `host` are signed but not returned: the
/// transport sends `content-type: application/json` itself and
/// reqwest sends the URL's authority as `Host`, so both match
/// the canonical values verbatim.
fn sign_sigv4_headers(
    credentials: &SigV4Credentials,
    region: &str,
    url: &str,
    body: &[u8],
    amz_date: &str,
    date_stamp: &str,
) -> Vec<(String, String)> {
    let host = host_from_url(url);
    let canonical_uri = canonical_uri(&path_from_url(url));
    let mut signed_headers: Vec<(&str, &str)> = vec![
        ("content-type", "application/json"),
        ("host", &host),
        ("x-amz-date", amz_date),
    ];
    if let Some(session_token) = credentials
        .session_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        signed_headers.push(("x-amz-security-token", session_token));
    }
    signed_headers.sort_by_key(|(name, _)| *name);
    let canonical_headers: String = signed_headers
        .iter()
        .map(|(name, value)| format!("{name}:{}\n", value.trim()))
        .collect();
    let signed_headers_list: Vec<&str> = signed_headers.iter().map(|(name, _)| *name).collect();
    let payload_hash = sha256_hex(body);
    let canonical_request = format!(
        "POST\n{canonical_uri}\n\n{canonical_headers}\n{}\n{payload_hash}",
        signed_headers_list.join(";")
    );
    let scope = format!("{date_stamp}/{region}/bedrock/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let signature = hex_encode(&hmac_sha256(
        &signing_key(&credentials.secret_access_key, date_stamp, region),
        string_to_sign.as_bytes(),
    ));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={}, Signature={signature}",
        credentials.access_key_id,
        signed_headers_list.join(";")
    );
    let mut headers = vec![
        ("x-amz-date".to_string(), amz_date.to_string()),
        ("authorization".to_string(), authorization),
    ];
    if let Some(session_token) = credentials
        .session_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        headers.push((
            "x-amz-security-token".to_string(),
            session_token.to_string(),
        ));
    }
    headers
}

/// The SigV4 signing key: the HMAC chain
/// `AWS4<secret>` -> date -> region -> `bedrock` ->
/// `aws4_request`.
fn signing_key(secret_access_key: &str, date_stamp: &str, region: &str) -> Vec<u8> {
    let date_key = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, b"bedrock");
    hmac_sha256(&service_key, b"aws4_request")
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&Sha256::digest(data))
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The URL authority (`host[:port]`) SigV4 signs as `host`.
fn host_from_url(url: &str) -> String {
    let rest = match url.split_once("://") {
        Some((_, rest)) => rest,
        None => url,
    };
    rest.split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
}

/// The URL path SigV4 canonicalizes (query/fragment dropped;
/// the signed query string is always empty here).
fn path_from_url(url: &str) -> String {
    let rest = match url.split_once("://") {
        Some((_, rest)) => rest,
        None => url,
    };
    let path = match rest.find('/') {
        Some(index) => &rest[index..],
        None => "/",
    };
    path.split(['?', '#']).next().unwrap_or("/").to_string()
}

/// Percent-encodes one path segment: unreserved bytes
/// (`A-Z a-z 0-9 - . _ ~`) pass through, everything else
/// becomes `%XX` (uppercase hex over the segment's UTF-8
/// bytes).
fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Percent-encodes a model id for the endpoint path segment by
/// segment (ARN-style ids keep their `/` separators; `:`,
/// `+`, etc. become `%XX`). Dots in ids like
/// `us.anthropic.claude-example-v1:0` pass through; the colon
/// becomes `%3A`.
fn encode_model_path(model: &str) -> String {
    model
        .split('/')
        .map(percent_encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

/// SigV4 canonical URI: each path segment percent-encoded
/// except unreserved bytes (`A-Z a-z 0-9 - . _ ~`); `/`
/// separators pass through. Already-encoded `%XX` triplets
/// pass through verbatim (the endpoint percent-encodes the
/// model id before signing, and canonicalization must not
/// double-encode it — the wire URI and the signed canonical
/// URI are the same string).
fn canonical_uri(path: &str) -> String {
    if path.is_empty() {
        return "/".to_string();
    }
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(path.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'%'
            && index + 2 < bytes.len()
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit()
        {
            out.push('%');
            out.push(bytes[index + 1] as char);
            out.push(bytes[index + 2] as char);
            index += 3;
            continue;
        }
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
        index += 1;
    }
    out
}

/// The current UTC time as SigV4 `(amz_date, date_stamp)`
/// (`YYYYMMDDTHHMMSSZ`, `YYYYMMDD`).
fn amz_date_now() -> (String, String) {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0);
    format_amz_date(secs)
}

fn format_amz_date(unix_secs: i64) -> (String, String) {
    let days = unix_secs.div_euclid(86_400);
    let tod = unix_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let date_stamp = format!("{year:04}{month:02}{day:02}");
    let amz_date = format!(
        "{date_stamp}T{:02}{:02}{:02}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60
    );
    (amz_date, date_stamp)
}

/// Days since the Unix epoch to a `(year, month, day)` civil
/// date (Howard Hinnant's algorithm).
fn civil_from_days(z_since_epoch: i64) -> (i64, u32, u32) {
    let z = z_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100 + yoe / 400);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_credentials() -> SigV4Credentials {
        SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        }
    }

    #[test]
    fn sigv4_signature_matches_the_independent_python_vector() {
        // Expected value computed independently (Python
        // hashlib/hmac) over the same canonical request:
        // POST /model/claude-x/invoke-with-response-stream,
        // body {"a":1}, amz date 20150830T123600Z, us-east-1.
        let headers = sign_sigv4_headers(
            &test_credentials(),
            "us-east-1",
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/claude-x/invoke-with-response-stream",
            b"{\"a\":1}",
            "20150830T123600Z",
            "20150830",
        );
        let authorization = headers
            .iter()
            .find(|(name, _)| name == "authorization")
            .map(|(_, value)| value.clone())
            .expect("authorization header");
        assert_eq!(
            authorization,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/bedrock/aws4_request, \
             SignedHeaders=content-type;host;x-amz-date, \
             Signature=629633fa45dec7427fb025df36bbc2a128342a545506ec5f664dceb5e1b3a805"
        );
    }

    #[test]
    fn sigv4_session_token_joins_the_signed_headers() {
        let mut credentials = test_credentials();
        credentials.session_token = Some("session-token-value".to_string());
        let headers = sign_sigv4_headers(
            &credentials,
            "eu-west-1",
            "https://bedrock-runtime.eu-west-1.amazonaws.com/model/m/invoke-with-response-stream",
            b"{}",
            "20150830T123600Z",
            "20150830",
        );
        let authorization = headers
            .iter()
            .find(|(name, _)| name == "authorization")
            .map(|(_, value)| value.clone())
            .expect("authorization header");
        assert!(
            authorization
                .contains("SignedHeaders=content-type;host;x-amz-date;x-amz-security-token"),
            "{authorization}"
        );
        assert!(
            authorization.contains("/eu-west-1/bedrock/aws4_request"),
            "{authorization}"
        );
        assert_eq!(
            headers
                .iter()
                .find(|(name, _)| name == "x-amz-security-token")
                .map(|(_, value)| value.as_str()),
            Some("session-token-value")
        );
    }

    #[test]
    fn region_comes_from_the_bedrock_runtime_host() {
        assert_eq!(
            region_from_base_url("https://bedrock-runtime.eu-west-1.amazonaws.com").as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(
            region_from_base_url(
                "https://bedrock-runtime.ap-southeast-2.amazonaws.com:443/model/x"
            )
            .as_deref(),
            Some("ap-southeast-2")
        );
        // Host-label matching is case-insensitive (DNS names are);
        // the extracted region is lowercased.
        assert_eq!(
            region_from_base_url("https://BEDROCK-RUNTIME.EU-WEST-1.amazonaws.com").as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(region_from_base_url("http://127.0.0.1:8080"), None);
        assert_eq!(region_from_base_url("https://api.anthropic.com"), None);
        assert_eq!(region_from_base_url(""), None);
    }

    #[test]
    fn amz_date_formats_known_timestamps() {
        assert_eq!(
            format_amz_date(0),
            ("19700101T000000Z".to_string(), "19700101".to_string())
        );
        // 1700000000 == 2023-11-14T22:13:20Z.
        assert_eq!(
            format_amz_date(1_700_000_000),
            ("20231114T221320Z".to_string(), "20231114".to_string())
        );
    }

    #[test]
    fn endpoint_percent_encodes_the_model_segment() {
        let provider = BedrockProvider::new(
            Transport::shared(),
            "eu-west-1".to_string(),
            "us.anthropic.claude-example-v1:0".to_string(),
            BedrockCredentials::bearer("token"),
        );
        assert_eq!(
            provider.endpoint(),
            "https://bedrock-runtime.eu-west-1.amazonaws.com/model/us.anthropic.claude-example-v1%3A0/invoke-with-response-stream"
        );
        // ARN-shaped ids: colons encode, `/` separators stay.
        let provider = BedrockProvider::new(
            Transport::shared(),
            "us-east-1".to_string(),
            "arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-x".to_string(),
            BedrockCredentials::bearer("token"),
        );
        assert_eq!(
            provider.endpoint(),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/arn%3Aaws%3Abedrock%3Aus-east-1%3A%3Afoundation-model/anthropic.claude-x/invoke-with-response-stream"
        );
        // The signed canonical URI of the encoded wire path is
        // the wire path itself (no double-encoding).
        let wire_path = "/model/us.anthropic.claude-example-v1%3A0/invoke-with-response-stream";
        assert_eq!(canonical_uri(wire_path), wire_path);
    }

    /// Env isolation for chain tests: saves every AWS env var
    /// the chain reads (plus `HOME`), points `HOME` and the
    /// shared-file env vars at a fresh temp dir, and clears
    /// the credential/region/profile vars. Restores on drop.
    /// Callers hold [`lock_aws_env_for_tests`].
    struct AwsChainEnv {
        dir: std::path::PathBuf,
        saved: Vec<(&'static str, Option<String>)>,
    }

    /// Every env var the local + remote chains read.
    const AWS_CHAIN_VARS: [&str; 20] = [
        "HOME",
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_BEARER_TOKEN_BEDROCK",
        "AWS_ACCESS_KEY_ID",
        "AWS_ACCESS_KEY",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SECRET_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        "AWS_EC2_METADATA_DISABLED",
        "AWS_EC2_METADATA_V1_DISABLED",
    ];

    impl AwsChainEnv {
        fn isolated(tag: &str) -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let dir = std::env::temp_dir().join(format!(
                "crush-sup-bedrock-chain-{}-{tag}-{n}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).expect("create temp aws home");
            let saved = AWS_CHAIN_VARS
                .iter()
                .map(|name| (*name, std::env::var(name).ok()))
                .collect();
            let env = AwsChainEnv { dir, saved };
            unsafe {
                std::env::set_var("HOME", &env.dir);
                std::env::set_var("AWS_CONFIG_FILE", env.dir.join("config"));
                std::env::set_var("AWS_SHARED_CREDENTIALS_FILE", env.dir.join("credentials"));
                for name in AWS_CHAIN_VARS {
                    if !matches!(
                        name,
                        "HOME" | "AWS_CONFIG_FILE" | "AWS_SHARED_CREDENTIALS_FILE"
                    ) {
                        std::env::remove_var(name);
                    }
                }
                // IMDS off by default in tests: fallthrough
                // rows must not burn the remote budget against
                // the real link-local endpoint. IMDS tests
                // re-enable it explicitly.
                std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
            }
            env
        }

        fn set(&self, name: &str, value: &str) {
            unsafe { std::env::set_var(name, value) }
        }

        fn remove(&self, name: &str) {
            unsafe { std::env::remove_var(name) }
        }

        fn write(&self, file: &str, content: &str) -> std::path::PathBuf {
            let path = self.dir.join(file);
            std::fs::write(&path, content).expect("write aws fixture");
            path
        }

        #[cfg(unix)]
        fn write_executable(&self, file: &str, content: &str) -> std::path::PathBuf {
            use std::os::unix::fs::PermissionsExt;
            let path = self.write(file, content);
            let mut permissions = std::fs::metadata(&path)
                .expect("stat fixture")
                .permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&path, permissions).expect("chmod fixture");
            path
        }
    }

    impl Drop for AwsChainEnv {
        fn drop(&mut self) {
            unsafe {
                for (name, value) in &self.saved {
                    match value {
                        Some(value) => std::env::set_var(name, value),
                        None => std::env::remove_var(name),
                    }
                }
            }
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn sigv4(access_key_id: &str, secret: &str, token: Option<&str>) -> BedrockCredentials {
        BedrockCredentials::SigV4(SigV4Credentials {
            access_key_id: access_key_id.to_string(),
            secret_access_key: secret.to_string(),
            session_token: token.map(str::to_string),
        })
    }

    #[test]
    fn chain_snapshot_bearer_wins_over_every_later_leg() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("prec-snap");
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = profile-secret\n",
        );
        env.set("AWS_BEARER_TOKEN_BEDROCK", "env-bearer");
        env.set("AWS_ACCESS_KEY_ID", "AKIDENV");
        env.set("AWS_SECRET_ACCESS_KEY", "env-secret");
        assert_eq!(
            BedrockCredentials::resolve_chain(Some("snap-token")),
            Some(BedrockCredentials::Bearer("snap-token".to_string()))
        );
        // An empty snapshot bearer counts as absent (Go checks
        // `apiKey != ""`, `bedrock.go:63`).
        assert_eq!(
            BedrockCredentials::resolve_chain(Some("")),
            Some(BedrockCredentials::Bearer("env-bearer".to_string()))
        );
    }

    #[test]
    fn chain_env_bearer_wins_over_static_and_profile() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("prec-env-bearer");
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = profile-secret\n",
        );
        env.set("AWS_BEARER_TOKEN_BEDROCK", "env-bearer");
        env.set("AWS_ACCESS_KEY_ID", "AKIDENV");
        env.set("AWS_SECRET_ACCESS_KEY", "env-secret");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(BedrockCredentials::Bearer("env-bearer".to_string()))
        );
    }

    #[test]
    fn chain_env_static_wins_over_profile() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("prec-env-static");
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDPROFILE\naws_secret_access_key = profile-secret\n",
        );
        env.set("AWS_ACCESS_KEY_ID", "AKIDENV");
        env.set("AWS_SECRET_ACCESS_KEY", "env-secret");
        env.set("AWS_SESSION_TOKEN", "env-token");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDENV", "env-secret", Some("env-token")))
        );
    }

    #[test]
    fn chain_env_static_accepts_sdk_alias_env_names() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("env-alias");
        // SDK alias envs (`env_config.go:97-104`):
        // AWS_ACCESS_KEY / AWS_SECRET_KEY.
        env.set("AWS_ACCESS_KEY", "AKIDALIAS");
        env.set("AWS_SECRET_KEY", "alias-secret");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDALIAS", "alias-secret", None))
        );
        // One-sided env keys are not credentials (`HasKeys`).
        env.remove("AWS_SECRET_KEY");
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[test]
    fn chain_profile_credentials_file_wins_over_config_file() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("profile-merge");
        env.write(
            "config",
            "[default]\naws_access_key_id = AKIDCONFIG\naws_secret_access_key = config-secret\naws_session_token = config-token\nregion = eu-west-1\n",
        );
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDCRED\naws_secret_access_key = cred-secret\n",
        );
        // The credentials-file pair wins the credential
        // fields (SDK `mergeSections` pair override); the
        // config session token survives because the
        // credentials file carries no token of its own.
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDCRED", "cred-secret", Some("config-token")))
        );
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "eu-west-1"
        );
    }

    #[test]
    fn chain_profile_selection_envs() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("profile-select");
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDDEF\naws_secret_access_key = def-secret\n[dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = dev-secret\n",
        );
        // AWS_PROFILE wins.
        env.set("AWS_PROFILE", "dev");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDDEV", "dev-secret", None))
        );
        // AWS_DEFAULT_PROFILE is the fallback
        // (`env_config.go:109-112`).
        env.remove("AWS_PROFILE");
        env.set("AWS_DEFAULT_PROFILE", "dev");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDDEV", "dev-secret", None))
        );
        // Neither: the `default` profile.
        env.remove("AWS_DEFAULT_PROFILE");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDDEF", "def-secret", None))
        );
    }

    #[test]
    fn chain_missing_profile_and_missing_files_fall_through() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("missing");
        // Files do not exist yet: absent sources, no error.
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        // A selected profile that no file names: fallthrough.
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDDEF\naws_secret_access_key = def-secret\n",
        );
        env.set("AWS_PROFILE", "ghost");
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[test]
    fn chain_partial_profile_is_skipped() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("partial");
        // Access key only: not credentials (SDK partial-
        // credentials error shape, skipped here).
        env.write("credentials", "[default]\naws_access_key_id = AKIDONLY\n");
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        // A one-sided credentials-file key also invalidates
        // an otherwise complete config-file pair (the SDK
        // records the error over the merged section).
        env.write(
            "config",
            "[default]\naws_access_key_id = AKIDCONFIG\naws_secret_access_key = config-secret\n",
        );
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[test]
    fn chain_ini_comments_quotes_key_case_and_bare_config_section() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("ini-shape");
        // SDK INI subset: full-line `#`/`;` comments, trailing
        // ` #` comment on a property, lowercased keys,
        // quote-stripped values.
        env.write(
            "credentials",
            "# leading comment\n; another\n[default]\nAWS_ACCESS_KEY_ID = AKIDINI # trailing\nAws_Secret_Access_Key = \"ini-secret\"\n",
        );
        // A bare (non-`profile `-prefixed) config section is
        // dropped by the SDK for non-default profiles; here
        // `[dev]` names no usable profile, so its region
        // never applies.
        env.write("config", "[dev]\nregion = eu-central-1\n");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDINI", "ini-secret", None))
        );
        env.set("AWS_PROFILE", "dev");
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "us-east-1"
        );
    }

    #[test]
    fn region_precedence_rows() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("region-rows");
        env.write(
            "config",
            "[profile dev]\nregion = eu-central-1\n[default]\nregion = sa-east-1\n",
        );
        env.set("AWS_PROFILE", "dev");
        env.set("AWS_REGION", "ap-ne-1");
        env.set("AWS_DEFAULT_REGION", "ap-se-2");
        // Base-URL host wins over option, env, and profile.
        assert_eq!(
            resolve_bedrock_region_with_option(
                "https://bedrock-runtime.us-west-2.amazonaws.com",
                Some("eu-west-1"),
                "us-east-1"
            ),
            "us-west-2"
        );
        // The bedrock-europe option region wins over env and
        // profile (Go `bedrock.go:97`).
        assert_eq!(
            resolve_bedrock_region_with_option("", Some("eu-west-1"), "us-east-1"),
            "eu-west-1"
        );
        // AWS_REGION wins over AWS_DEFAULT_REGION and profile.
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "ap-ne-1"
        );
        // AWS_DEFAULT_REGION wins over profile.
        env.remove("AWS_REGION");
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "ap-se-2"
        );
        // Profile region (config file, selected profile) wins
        // over the default.
        env.remove("AWS_DEFAULT_REGION");
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "eu-central-1"
        );
        // A credentials-file region overrides the config-file
        // region for the same profile (SDK per-key merge,
        // `region` is one of the merged string keys).
        env.write("credentials", "[dev]\nregion = ap-south-1\n");
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "ap-south-1"
        );
        // Nothing anywhere: the default.
        env.remove("AWS_PROFILE");
        env.write("config", "[default]\noutput = json\n");
        env.write("credentials", "[default]\noutput = json\n");
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "us-east-1"
        );
    }

    #[test]
    fn rfc3339_parser_known_values() {
        assert_eq!(parse_rfc3339_unix_secs("1970-01-01T00:00:00Z"), Some(0));
        // 1700000000 == 2023-11-14T22:13:20Z.
        assert_eq!(
            parse_rfc3339_unix_secs("2023-11-14T22:13:20Z"),
            Some(1_700_000_000)
        );
        assert_eq!(
            parse_rfc3339_unix_secs("2023-11-14T23:13:20+01:00"),
            Some(1_700_000_000)
        );
        assert_eq!(parse_rfc3339_unix_secs("2023-11-14 22:13:20Z"), None);
        assert_eq!(parse_rfc3339_unix_secs("soon"), None);
    }

    #[cfg(unix)]
    #[test]
    fn chain_credential_process_emits_sigv4() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("process-ok");
        let script = env.write_executable(
            "creds.sh",
            "#!/bin/sh\ncat <<'JSON'\n{\"Version\":1,\"AccessKeyId\":\"AKIDPROC\",\"SecretAccessKey\":\"proc-secret\",\"SessionToken\":\"proc-token\",\"Expiration\":\"2999-01-01T00:00:00Z\"}\nJSON\n",
        );
        env.write(
            "credentials",
            &format!("[default]\ncredential_process = {}\n", script.display()),
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDPROC", "proc-secret", Some("proc-token")))
        );
    }

    #[cfg(unix)]
    #[test]
    fn chain_profile_static_wins_over_credential_process() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("static-over-process");
        let script = env.write_executable(
            "creds.sh",
            "#!/bin/sh\necho '{\"Version\":1,\"AccessKeyId\":\"AKIDPROC\",\"SecretAccessKey\":\"proc-secret\"}'\n",
        );
        env.write(
            "credentials",
            &format!(
                "[default]\naws_access_key_id = AKIDSTATIC\naws_secret_access_key = static-secret\ncredential_process = {}\n",
                script.display()
            ),
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDSTATIC", "static-secret", None))
        );
    }

    #[cfg(unix)]
    #[test]
    fn chain_credential_process_garbage_version_expired_and_failure_skip() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("process-skip");
        let point_at = |env: &AwsChainEnv, script: &std::path::Path| {
            env.write(
                "credentials",
                &format!("[default]\ncredential_process = {}\n", script.display()),
            );
        };
        // Garbage stdout.
        let garbage = env.write_executable("garbage.sh", "#!/bin/sh\necho not-json\n");
        point_at(&env, &garbage);
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        // Wrong Version (SDK requires exactly 1).
        let version2 = env.write_executable(
            "version2.sh",
            "#!/bin/sh\necho '{\"Version\":2,\"AccessKeyId\":\"AKID\",\"SecretAccessKey\":\"s\"}'\n",
        );
        point_at(&env, &version2);
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        // Already-expired Expiration: treated as absent.
        let expired = env.write_executable(
            "expired.sh",
            "#!/bin/sh\necho '{\"Version\":1,\"AccessKeyId\":\"AKID\",\"SecretAccessKey\":\"s\",\"Expiration\":\"2001-01-01T00:00:00Z\"}'\n",
        );
        point_at(&env, &expired);
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        // Non-zero exit.
        let failing = env.write_executable("failing.sh", "#!/bin/sh\nexit 3\n");
        point_at(&env, &failing);
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[cfg(unix)]
    #[test]
    fn chain_partial_credentials_file_blocks_process_and_region() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("partial-blocks-all");
        // The process would emit valid credentials if it ran;
        // the partial-credentials error must stop it (and the
        // region) before any leg consults the profile.
        let script = env.write_executable(
            "creds.sh",
            "#!/bin/sh\necho '{\"Version\":1,\"AccessKeyId\":\"AKIDPROC\",\"SecretAccessKey\":\"proc-secret\"}'\n",
        );
        env.write("config", "[default]\nregion = eu-central-1\n");
        env.write(
            "credentials",
            &format!(
                "[default]\naws_access_key_id = AKIDONLY\ncredential_process = {}\n",
                script.display()
            ),
        );
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "us-east-1"
        );
    }

    #[test]
    fn chain_config_one_sided_completed_by_credentials_pair() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("config-one-sided");
        // Config side one-sided, credentials pair complete:
        // the credentials section's (empty) error state
        // replaces the config side's (`shared_config.go:843`)
        // and the pair override supplies complete keys.
        env.write(
            "config",
            "[default]\naws_access_key_id = AKIDCONFIGONLY\nregion = eu-west-1\n",
        );
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDCRED\naws_secret_access_key = cred-secret\n",
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDCRED", "cred-secret", None))
        );
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "eu-west-1"
        );
    }

    #[test]
    fn chain_presence_merge_empty_credentials_values_clear_config() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("presence-merge");
        env.write(
            "config",
            "[default]\naws_access_key_id = AKIDCONFIG\naws_secret_access_key = config-secret\naws_session_token = config-token\nregion = eu-west-1\n",
        );
        // Present-but-empty credentials values override
        // (presence-based `mergeStringKey`): the empty token
        // clears the config token, the empty region clears
        // the config region.
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDCRED\naws_secret_access_key = cred-secret\naws_session_token =\nregion =\n",
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDCRED", "cred-secret", None))
        );
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "us-east-1"
        );
        // An empty access key in a present pair overrides to
        // empty: completeness (`HasKeys`) then fails, so no
        // static credentials — and no partial error either
        // (both keys present), proven by the region still
        // resolving from the config file.
        env.write(
            "credentials",
            "[default]\naws_access_key_id =\naws_secret_access_key = cred-secret\n",
        );
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "eu-west-1"
        );
    }

    #[test]
    fn chain_profile_name_is_full_remainder() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("profile-remainder");
        env.write("config", "[profile a b c]\nregion = eu-central-1\n");
        env.write(
            "credentials",
            "[a b c]\naws_access_key_id = AKIDABC\naws_secret_access_key = abc-secret\n",
        );
        env.set("AWS_PROFILE", "a b c");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDABC", "abc-secret", None))
        );
        assert_eq!(
            resolve_bedrock_region_with_option("", None, "us-east-1"),
            "eu-central-1"
        );
    }

    #[test]
    fn chain_credentials_profile_prefixed_section_is_dropped() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("creds-profile-prefix");
        // `[profile dev]` in the credentials file is dropped
        // (`processCredentialsSections`), never a profile.
        env.write(
            "credentials",
            "[profile dev]\naws_access_key_id = AKIDDEV\naws_secret_access_key = dev-secret\n",
        );
        env.set("AWS_PROFILE", "dev");
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[test]
    fn chain_ini_column0_garbage_ignored_indented_continuation_appends() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("ini-garbage");
        // `stray-garbage` at column 0 carries no separator:
        // ignored entirely (SDK `asContinuation` requires
        // leading whitespace). The indented line before it
        // does continue the secret value.
        env.write(
            "credentials",
            "[default]\naws_access_key_id = AKIDINI\naws_secret_access_key = part1\n indented-tail\nstray-garbage\naws_session_token = tok\n",
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDINI", "part1\nindented-tail", Some("tok")))
        );
    }

    #[test]
    fn chain_ini_crlf_and_duplicate_keys_last_wins() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("ini-crlf");
        env.write(
            "credentials",
            "[default]\r\naws_access_key_id = AKIDOLD\r\naws_access_key_id = AKIDNEW\r\naws_secret_access_key = crlf-secret\r\n",
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDNEW", "crlf-secret", None))
        );
    }

    #[cfg(unix)]
    #[test]
    fn credential_process_grandchild_holding_stdout_times_out_bounded() {
        // The shell exits 0 at once, but a backgrounded
        // grandchild inherits stdout and holds the pipe
        // open past the bound: resolution must return at
        // the deadline (reader detached), not hang on EOF.
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-bedrock-grandchild-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let script = dir.join("creds.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\n(sleep 5; echo late) &\necho '{\"Version\":1,\"AccessKeyId\":\"AKID\",\"SecretAccessKey\":\"s\"}'\n",
        )
        .expect("write script");
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&script)
            .expect("stat script")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&script, permissions).expect("chmod script");
        let started = std::time::Instant::now();
        let result = run_credential_process_with_timeout(
            &script.display().to_string(),
            Duration::from_millis(300),
        );
        let elapsed = started.elapsed();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(result, None);
        assert!(
            elapsed < Duration::from_secs(3),
            "grandchild stdout must not block past the bound: {elapsed:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn credential_process_output_past_cap_fails_leg() {
        // Valid JSON followed by >64KiB of trailing spaces
        // (legal JSON whitespace): without the cap this
        // would parse; the cap fails the leg instead.
        let dir =
            std::env::temp_dir().join(format!("crush-sup-bedrock-cap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let script = dir.join("creds.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\necho '{\"Version\":1,\"AccessKeyId\":\"AKID\",\"SecretAccessKey\":\"s\"}'\nhead -c 70000 /dev/zero | tr '\\0' ' '\n",
        )
        .expect("write script");
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&script)
            .expect("stat script")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&script, permissions).expect("chmod script");
        let result = run_credential_process_with_timeout(
            &script.display().to_string(),
            Duration::from_secs(5),
        );
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(result, None);
    }

    #[test]
    fn credential_process_null_expiration_and_lowercase_rfc3339() {
        // JSON null Expiration counts as absent.
        assert_eq!(
            parse_credential_process_output(
                b"{\"Version\":1,\"AccessKeyId\":\"AKID\",\"SecretAccessKey\":\"s\",\"Expiration\":null}"
            ),
            Some(SigV4Credentials {
                access_key_id: "AKID".to_string(),
                secret_access_key: "s".to_string(),
                session_token: None,
            })
        );
        // Lowercase `t` separator and `z` suffix parse.
        assert_eq!(
            parse_rfc3339_unix_secs("2023-11-14t22:13:20z"),
            Some(1_700_000_000)
        );
    }

    #[test]
    fn shared_profile_debug_never_prints_secrets() {
        let profile = SharedProfile {
            access_key_id: Some("AKIDEXAMPLE".to_string()),
            secret_access_key: Some("secret-value".to_string()),
            session_token: Some("token-value".to_string()),
            credential_process: Some("run --password hunter2".to_string()),
            region: Some("eu-west-1".to_string()),
            sso_start_url: None,
            sso_region: None,
            sso_account_id: None,
            sso_role_name: None,
            sso_session_name: None,
            sso_session_start_url: None,
            sso_session_region: None,
        };
        let rendered = format!("{profile:?}");
        for secret in ["AKIDEXAMPLE", "secret-value", "token-value", "hunter2"] {
            assert!(!rendered.contains(secret), "{rendered}");
        }
        assert!(rendered.contains("eu-west-1"), "{rendered}");
    }

    /// One HTTP request captured by [`spawn_mock_http`].
    #[derive(Debug)]
    struct CapturedRequest {
        method: String,
        path: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    impl CapturedRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        }
    }

    /// Spawns a sync loopback mock HTTP server on a std
    /// thread: each queued `(status, headers, body)` reply
    /// answers one accepted connection in order; requests are
    /// captured for assertions. The thread is detached when
    /// the queue empties (or the test process exits).
    /// One queued mock reply: (status, headers, body).
    type MockReply = (u16, Vec<(String, String)>, String);

    fn spawn_mock_http(
        replies: Vec<MockReply>,
    ) -> (String, Arc<std::sync::Mutex<Vec<CapturedRequest>>>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock listener");
        let addr = listener.local_addr().expect("mock addr");
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&captured);
        std::thread::spawn(move || {
            for (status, reply_headers, reply_body) in replies {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                // Read the full request: headers up to the
                // blank line, then Content-Length body bytes.
                let mut raw: Vec<u8> = Vec::new();
                let mut chunk = [0_u8; 4096];
                let header_end = loop {
                    if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                        break pos + 4;
                    }
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => break raw.len(),
                        Ok(read) => raw.extend_from_slice(&chunk[..read]),
                    }
                };
                let head = String::from_utf8_lossy(&raw[..header_end]).to_string();
                let content_length: usize = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.trim()
                            .eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while raw.len() - header_end < content_length {
                    match stream.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(read) => raw.extend_from_slice(&chunk[..read]),
                    }
                }
                let request_line = head.lines().next().unwrap_or_default().to_string();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_string();
                let path = parts.next().unwrap_or_default().to_string();
                let headers = head
                    .lines()
                    .skip(1)
                    .filter_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
                    })
                    .collect();
                let request_body = String::from_utf8_lossy(&raw[header_end..]).to_string();
                recorded
                    .lock()
                    .expect("capture mutex")
                    .push(CapturedRequest {
                        method,
                        path,
                        headers,
                        body: request_body,
                    });
                let mut response = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
                    reply_body.len()
                );
                for (name, value) in &reply_headers {
                    response.push_str(&format!("{name}: {value}\r\n"));
                }
                response.push_str("\r\n");
                response.push_str(&reply_body);
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        (format!("http://{addr}"), captured)
    }

    #[test]
    fn container_full_uri_loopback_creds_and_auth_header() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("container-full");
        let (base, captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"AccessKeyId\":\"AKIDCONT\",\"SecretAccessKey\":\"cont-secret\",\"Token\":\"cont-token\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
        )]);
        env.set(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            &format!("{base}/creds"),
        );
        env.set("AWS_CONTAINER_AUTHORIZATION_TOKEN", "tok123");
        // A profile exists but carries no usable source: the
        // container leg (last-resort profile fallthrough in
        // SDK order) supplies the credentials.
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDCONT", "cont-secret", Some("cont-token")))
        );
        let requests = captured.lock().expect("capture mutex");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].path, "/creds");
        assert_eq!(requests[0].header("authorization"), Some("tok123"));
    }

    #[test]
    fn container_auth_token_file_wins_and_is_trimmed() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("container-token-file");
        let token_file = env.write("auth-token", "file-tok\n");
        let (base, captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"AccessKeyId\":\"AKIDCONT\",\"SecretAccessKey\":\"cont-secret\"}".to_string(),
        )]);
        env.set(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            &format!("{base}/creds"),
        );
        env.set("AWS_CONTAINER_AUTHORIZATION_TOKEN", "env-tok");
        env.set(
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
            &token_file.display().to_string(),
        );
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDCONT", "cont-secret", None))
        );
        let requests = captured.lock().expect("capture mutex");
        assert_eq!(requests[0].header("authorization"), Some("file-tok"));
    }

    #[test]
    fn imds_token_put_then_role_then_credentials_flow() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-flow");
        let (base, captured) = spawn_mock_http(vec![
            (
                200,
                vec![(
                    "x-aws-ec2-metadata-token-ttl-seconds".to_string(),
                    "300".to_string(),
                )],
                "token-abc".to_string(),
            ),
            (200, vec![], "my-role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Success\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"imds-token\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
        ]);
        env.set("AWS_EC2_METADATA_SERVICE_ENDPOINT", &base);
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDIMDS", "imds-secret", Some("imds-token")))
        );
        let requests = captured.lock().expect("capture mutex");
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[0].method, "PUT");
        assert_eq!(requests[0].path, "/latest/api/token");
        assert_eq!(
            requests[0].header("x-aws-ec2-metadata-token-ttl-seconds"),
            Some("300")
        );
        assert_eq!(requests[1].method, "GET");
        assert_eq!(
            requests[1].path,
            "/latest/meta-data/iam/security-credentials/"
        );
        assert_eq!(
            requests[1].header("x-aws-ec2-metadata-token"),
            Some("token-abc")
        );
        assert_eq!(
            requests[2].path,
            "/latest/meta-data/iam/security-credentials/my-role"
        );
        assert_eq!(
            requests[2].header("x-aws-ec2-metadata-token"),
            Some("token-abc")
        );
    }

    #[test]
    fn imds_token_failure_falls_back_to_v1_without_token() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-v1-fallback");
        let (base, captured) = spawn_mock_http(vec![
            (403, vec![], String::new()),
            (200, vec![], "my-role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Success\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"imds-token\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
        ]);
        env.set("AWS_EC2_METADATA_SERVICE_ENDPOINT", &base);
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        assert_eq!(
            BedrockCredentials::resolve_chain(None),
            Some(sigv4("AKIDIMDS", "imds-secret", Some("imds-token")))
        );
        let requests = captured.lock().expect("capture mutex");
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[1].header("x-aws-ec2-metadata-token"), None);
        assert_eq!(requests[2].header("x-aws-ec2-metadata-token"), None);
    }

    #[test]
    fn imds_unreachable_endpoint_falls_through_bounded() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-down");
        // A bound-then-dropped listener yields a refused port:
        // connection fails fast, the leg falls through to the
        // clean no-credentials outcome well within the bound.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let addr = listener.local_addr().expect("addr");
        drop(listener);
        env.set(
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
            &format!("http://{addr}"),
        );
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        let started = std::time::Instant::now();
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "unreachable IMDS must fall through promptly: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn sha1_known_vectors() {
        assert_eq!(sha1_hex(""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(sha1_hex("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(
            sha1_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn container_relative_uri_joins_link_local_endpoint() {
        assert_eq!(
            container_endpoint_url("/v2/credentials/abc123"),
            "http://169.254.170.2/v2/credentials/abc123"
        );
    }

    /// Writes an SSO token cache file for `key` (start URL
    /// for the legacy form, session name for the session
    /// form) under the isolated home.
    fn write_sso_cache(env: &AwsChainEnv, key: &str, body: &str) -> std::path::PathBuf {
        let dir = env.dir.join(".aws").join("sso").join("cache");
        std::fs::create_dir_all(&dir).expect("create sso cache dir");
        let path = dir.join(format!("{}.json", sha1_hex(key)));
        std::fs::write(&path, body).expect("write sso cache");
        path
    }

    #[test]
    fn sso_legacy_non_expired_token_portal_exchange() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("sso-legacy");
        env.write(
            "config",
            "[profile dev]\nsso_start_url = https://example.awsapps.com/start\nsso_region = us-east-1\nsso_account_id = 123456789012\nsso_role_name = DevRole\n",
        );
        env.set("AWS_PROFILE", "dev");
        write_sso_cache(
            &env,
            "https://example.awsapps.com/start",
            "{\"accessToken\":\"cached-token\",\"expiresAt\":\"2999-01-01T00:00:00Z\"}",
        );
        let (portal, captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"roleCredentials\":{\"accessKeyId\":\"AKIDSSO\",\"secretAccessKey\":\"sso-secret\",\"sessionToken\":\"sso-token\",\"expiration\":4102444800000}}".to_string(),
        )]);
        let mut ctx = CredentialChainCtx::new(None);
        ctx.sso_portal_base = Some(portal);
        let result = CredentialLeg::Sso.resolve(&mut ctx);
        assert_eq!(
            result,
            Some(sigv4("AKIDSSO", "sso-secret", Some("sso-token")))
        );
        let requests = captured.lock().expect("capture mutex");
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].method, "GET");
        assert_eq!(
            requests[0].path,
            "/federation/credentials?account_id=123456789012&role_name=DevRole"
        );
        assert_eq!(
            requests[0].header("x-amz-sso_bearer_token"),
            Some("cached-token")
        );
    }

    #[test]
    fn sso_session_expired_token_refreshes_then_exchanges() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("sso-refresh");
        env.write(
            "config",
            "[default]\nsso_session = my-session\nsso_account_id = 123456789012\nsso_role_name = DevRole\n[sso-session my-session]\nsso_start_url = https://example.awsapps.com/start\nsso_region = eu-west-1\n",
        );
        let cache_path = write_sso_cache(
            &env,
            "my-session",
            "{\"accessToken\":\"stale-token\",\"expiresAt\":\"2001-01-01T00:00:00Z\",\"refreshToken\":\"old-refresh\",\"clientId\":\"client-1\",\"clientSecret\":\"secret-1\"}",
        );
        let (oidc, oidc_captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"accessToken\":\"new-token\",\"expiresIn\":3600,\"refreshToken\":\"new-refresh\"}"
                .to_string(),
        )]);
        let (portal, portal_captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"roleCredentials\":{\"accessKeyId\":\"AKIDSSO\",\"secretAccessKey\":\"sso-secret\",\"sessionToken\":\"sso-token\",\"expiration\":4102444800000}}".to_string(),
        )]);
        let mut ctx = CredentialChainCtx::new(None);
        ctx.sso_portal_base = Some(portal);
        ctx.sso_oidc_base = Some(oidc);
        let result = CredentialLeg::Sso.resolve(&mut ctx);
        assert_eq!(
            result,
            Some(sigv4("AKIDSSO", "sso-secret", Some("sso-token")))
        );
        let oidc_requests = oidc_captured.lock().expect("capture mutex");
        assert_eq!(oidc_requests.len(), 1, "{oidc_requests:?}");
        assert_eq!(oidc_requests[0].method, "POST");
        assert_eq!(oidc_requests[0].path, "/token");
        for fragment in [
            "\"grantType\":\"refresh_token\"",
            "\"refreshToken\":\"old-refresh\"",
            "\"clientId\":\"client-1\"",
            "\"clientSecret\":\"secret-1\"",
        ] {
            assert!(
                oidc_requests[0].body.contains(fragment),
                "{fragment} in {}",
                oidc_requests[0].body
            );
        }
        drop(oidc_requests);
        let portal_requests = portal_captured.lock().expect("capture mutex");
        assert_eq!(
            portal_requests[0].header("x-amz-sso_bearer_token"),
            Some("new-token")
        );
        drop(portal_requests);
        // The refreshed token is written back to the cache file.
        let updated = std::fs::read_to_string(&cache_path).expect("read updated cache");
        assert!(updated.contains("\"new-token\""), "{updated}");
        assert!(updated.contains("\"new-refresh\""), "{updated}");
    }

    #[test]
    fn sso_expired_without_registration_makes_no_portal_call() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("sso-expired");
        let (portal, captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"roleCredentials\":{\"accessKeyId\":\"AKIDSSO\",\"secretAccessKey\":\"sso-secret\",\"sessionToken\":\"sso-token\",\"expiration\":4102444800000}}".to_string(),
        )]);
        // Session form, expired, no client registration in
        // the cache file: clean fallthrough, portal untouched.
        env.write(
            "config",
            "[default]\nsso_session = my-session\nsso_account_id = 123456789012\nsso_role_name = DevRole\n[sso-session my-session]\nsso_start_url = https://example.awsapps.com/start\nsso_region = eu-west-1\n",
        );
        write_sso_cache(
            &env,
            "my-session",
            "{\"accessToken\":\"stale-token\",\"expiresAt\":\"2001-01-01T00:00:00Z\"}",
        );
        let mut ctx = CredentialChainCtx::new(None);
        ctx.sso_portal_base = Some(portal.clone());
        assert_eq!(CredentialLeg::Sso.resolve(&mut ctx), None);
        // Legacy form, expired: the SDK legacy path never
        // refreshes either.
        env.write(
            "config",
            "[profile dev]\nsso_start_url = https://example.awsapps.com/start\nsso_region = us-east-1\nsso_account_id = 123456789012\nsso_role_name = DevRole\n",
        );
        env.set("AWS_PROFILE", "dev");
        write_sso_cache(
            &env,
            "https://example.awsapps.com/start",
            "{\"accessToken\":\"stale-token\",\"expiresAt\":\"2001-01-01T00:00:00Z\",\"refreshToken\":\"r\",\"clientId\":\"c\",\"clientSecret\":\"s\"}",
        );
        let mut ctx = CredentialChainCtx::new(None);
        ctx.sso_portal_base = Some(portal);
        assert_eq!(CredentialLeg::Sso.resolve(&mut ctx), None);
        let requests = captured.lock().expect("capture mutex");
        assert!(
            requests.is_empty(),
            "no portal call may carry a stale token: {requests:?}"
        );
    }

    #[test]
    fn chain_order_sso_beats_container_beats_imds() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("chain-order-remote");
        // SSO (session form, valid token) + container + IMDS
        // all configured: SSO wins, later mocks untouched.
        env.write(
            "config",
            "[default]\nsso_session = my-session\nsso_account_id = 123456789012\nsso_role_name = DevRole\n[sso-session my-session]\nsso_start_url = https://example.awsapps.com/start\nsso_region = eu-west-1\n",
        );
        write_sso_cache(
            &env,
            "my-session",
            "{\"accessToken\":\"cached-token\",\"expiresAt\":\"2999-01-01T00:00:00Z\"}",
        );
        let (portal, _portal_captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"roleCredentials\":{\"accessKeyId\":\"AKIDSSO\",\"secretAccessKey\":\"sso-secret\",\"sessionToken\":\"sso-token\",\"expiration\":4102444800000}}".to_string(),
        )]);
        let (container_base, container_captured) = spawn_mock_http(vec![(
            200,
            vec![],
            "{\"AccessKeyId\":\"AKIDCONT\",\"SecretAccessKey\":\"cont-secret\"}".to_string(),
        )]);
        let (imds_base, imds_captured) = spawn_mock_http(vec![
            (
                200,
                vec![(
                    "x-aws-ec2-metadata-token-ttl-seconds".to_string(),
                    "300".to_string(),
                )],
                "tok".to_string(),
            ),
            (200, vec![], "role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Success\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"t\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
        ]);
        env.set(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            &format!("{container_base}/creds"),
        );
        env.set("AWS_EC2_METADATA_SERVICE_ENDPOINT", &imds_base);
        env.set("AWS_EC2_METADATA_DISABLED", "false");

        let mut ctx = CredentialChainCtx::new(None);
        ctx.sso_portal_base = Some(portal);
        assert_eq!(
            resolve_chain_with_ctx(&mut ctx),
            Some(sigv4("AKIDSSO", "sso-secret", Some("sso-token")))
        );
        assert_eq!(container_captured.lock().expect("capture mutex").len(), 0);
        assert_eq!(imds_captured.lock().expect("capture mutex").len(), 0);

        // No SSO profile: container beats IMDS.
        env.write("config", "[default]\noutput = json\n");
        let mut ctx = CredentialChainCtx::new(None);
        assert_eq!(
            resolve_chain_with_ctx(&mut ctx),
            Some(sigv4("AKIDCONT", "cont-secret", None))
        );
        assert_eq!(imds_captured.lock().expect("capture mutex").len(), 0);

        // No container env: IMDS supplies the credentials.
        env.remove("AWS_CONTAINER_CREDENTIALS_FULL_URI");
        let mut ctx = CredentialChainCtx::new(None);
        assert_eq!(
            resolve_chain_with_ctx(&mut ctx),
            Some(sigv4("AKIDIMDS", "imds-secret", Some("t")))
        );
    }

    #[test]
    fn imds_v1_fallback_disabled_blocks_tokenless_flow() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-v1-disabled");
        let (base, captured) = spawn_mock_http(vec![
            (403, vec![], String::new()),
            (200, vec![], "my-role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Success\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"t\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
        ]);
        env.set("AWS_EC2_METADATA_SERVICE_ENDPOINT", &base);
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        env.set("AWS_EC2_METADATA_V1_DISABLED", "true");
        let mut ctx = CredentialChainCtx::new(None);
        assert_eq!(CredentialLeg::Imds.resolve(&mut ctx), None);
        // Only the token PUT was attempted; no IMDSv1 GETs.
        assert_eq!(captured.lock().expect("capture mutex").len(), 1);
    }

    #[test]
    fn imds_hanging_endpoint_bounded_by_ctx_budget() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-hang");
        // Accept connections and never respond.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind hanging listener");
        let addr = listener.local_addr().expect("addr");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_secs(30));
                    drop(stream);
                });
            }
        });
        env.set(
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
            &format!("http://{addr}"),
        );
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        let mut ctx = CredentialChainCtx::new(None);
        ctx.remote_timeout = Duration::from_millis(300);
        let started = std::time::Instant::now();
        assert_eq!(CredentialLeg::Imds.resolve(&mut ctx), None);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "hanging IMDS must be bounded by the ctx budget: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn login_session_profile_stays_stubbed_none() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("login-stub");
        // `aws login` sessions use a distinct cache+DPoP
        // shape (logincreds): the leg stays stubbed.
        env.write("config", "[default]\nlogin_session = my-login\n");
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
    }

    #[test]
    fn container_full_uri_disallowed_ip_literal_falls_through_bounded() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("container-disallowed");
        // Non-loopback public IP literal: the allowlist
        // rejects inside the worker (no DNS, no HTTP
        // attempt) and resolution falls through promptly.
        env.set(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "http://10.0.0.1/creds",
        );
        let started = std::time::Instant::now();
        assert_eq!(BedrockCredentials::resolve_chain(None), None);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "disallowed FULL_URI must fall through promptly: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn imds_code_failure_yields_none_code_success_yields_creds() {
        let _lock = lock_aws_env_for_tests();
        let env = AwsChainEnv::isolated("imds-code");
        env.set("AWS_EC2_METADATA_DISABLED", "false");
        let put = (
            200,
            vec![(
                "x-aws-ec2-metadata-token-ttl-seconds".to_string(),
                "300".to_string(),
            )],
            "tok".to_string(),
        );
        let (base, captured) = spawn_mock_http(vec![
            put.clone(),
            (200, vec![], "my-role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Failure\",\"Message\":\"boom\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"t\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
            put,
            (200, vec![], "my-role\n".to_string()),
            (
                200,
                vec![],
                "{\"Code\":\"Success\",\"AccessKeyId\":\"AKIDIMDS\",\"SecretAccessKey\":\"imds-secret\",\"Token\":\"t\",\"Expiration\":\"2999-01-01T00:00:00Z\"}".to_string(),
            ),
        ]);
        env.set("AWS_EC2_METADATA_SERVICE_ENDPOINT", &base);
        // Code:"Failure" (even with keys present) is an
        // error response (`ec2rolecreds` requires Success).
        let mut ctx = CredentialChainCtx::new(None);
        assert_eq!(CredentialLeg::Imds.resolve(&mut ctx), None);
        // Code:"Success" yields the credentials.
        let mut ctx = CredentialChainCtx::new(None);
        assert_eq!(
            CredentialLeg::Imds.resolve(&mut ctx),
            Some(sigv4("AKIDIMDS", "imds-secret", Some("t")))
        );
        assert_eq!(captured.lock().expect("capture mutex").len(), 6);
    }

    #[test]
    fn credentials_debug_never_prints_secrets() {
        let bearer = BedrockCredentials::bearer("token-value-secret");
        let rendered = format!("{bearer:?}");
        assert!(!rendered.contains("token-value-secret"), "{rendered}");

        let sigv4 = BedrockCredentials::SigV4(SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "secret-value-secret".to_string(),
            session_token: Some("session-value-secret".to_string()),
        });
        let rendered = format!("{sigv4:?}");
        assert!(!rendered.contains("secret-value-secret"), "{rendered}");
        assert!(!rendered.contains("session-value-secret"), "{rendered}");
        assert!(!rendered.contains("AKIDEXAMPLE"), "{rendered}");
    }
}
