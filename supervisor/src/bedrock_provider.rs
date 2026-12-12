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
//! supervisor contract: credentials come only from the process
//! environment (bearer `AWS_BEARER_TOKEN_BEDROCK` preferred,
//! else the `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/
//! `AWS_SESSION_TOKEN` SigV4 chain); the AWS config-chain
//! sources (shared config files, SSO, IMDS) are not read.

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
#[derive(Clone)]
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
#[derive(Clone)]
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
    /// `None` when neither source is present.
    pub fn from_env() -> Option<Self> {
        if let Ok(token) = std::env::var("AWS_BEARER_TOKEN_BEDROCK")
            && !token.is_empty()
        {
            return Some(BedrockCredentials::Bearer(token));
        }
        let access_key_id = non_empty_env("AWS_ACCESS_KEY_ID")?;
        let secret_access_key = non_empty_env("AWS_SECRET_ACCESS_KEY")?;
        Some(BedrockCredentials::SigV4(SigV4Credentials {
            access_key_id,
            secret_access_key,
            session_token: non_empty_env("AWS_SESSION_TOKEN"),
        }))
    }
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
/// `AWS_DEFAULT_REGION`, else `us-east-1`.
pub fn resolve_bedrock_region(base_url: &str) -> String {
    resolve_bedrock_region_with_default(base_url, "us-east-1")
}

/// Resolves the Bedrock region like [`resolve_bedrock_region`],
/// with `default_region` as the final fallback (the
/// `bedrock-europe` id passes `eu-west-1`; a base-host region
/// still wins over the default, as do the region env vars).
pub fn resolve_bedrock_region_with_default(base_url: &str, default_region: &str) -> String {
    if let Some(region) = region_from_base_url(base_url) {
        return region;
    }
    for name in ["AWS_REGION", "AWS_DEFAULT_REGION"] {
        if let Some(region) = non_empty_env(name) {
            return region;
        }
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
