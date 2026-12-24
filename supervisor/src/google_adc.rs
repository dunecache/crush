//! Google Application Default Credentials (ADC): credential model, JSON
//! parser, source resolution, GCE metadata detection, and the synchronous
//! HTTP seam shared by Google token sources.
//!
//! Mirrors `golang.org/x/oauth2/google` (`default.go`, `google.go`) for the
//! credential-file subset the supervisor supports (`service_account`,
//! `gdch_service_account`, `authorized_user`, `external_account`,
//! `external_account_authorized_user`, `impersonated_service_account`)
//! plus the GCE metadata source. Secrets never print in `Debug`, parse
//! errors, or resolution errors, and file contents are never echoed.
//!
//! Non-port notes:
//! - Go's `CredentialsFromJSON` first attempts `ConfigFromJSON`
//!   (`client_credentials.json` web/installed OAuth client configs), which
//!   returns a browser auth-handler token source. The supervisor never
//!   opens a browser, so such files fail here with an unsupported
//!   credential type error naming the browser flow; there is no browser
//!   flow.
//! - The well-known ADC file is located from `HOME` (unix) or `APPDATA`
//!   (windows) only; Go falls back to the OS user database when `HOME` is
//!   unset, which the supervisor does not.
//! - A well-known file that exists but fails to parse falls through to
//!   the GCE metadata probe (pinned oracle behavior, diverging from Go's
//!   direct error return).
//! - `on_gce` probes the metadata server over HTTP only; no DNS lookup is
//!   performed.

use std::fmt;
use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::sigv4::SigV4Credentials;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Metadata token-response body cap (Go `io.LimitReader(..., 1<<20)`).
pub(crate) const ADC_METADATA_BODY_CAP: usize = 1 << 20;

/// Early metadata-token refresh window in seconds (Go
/// `ComputeTokenSource` refreshes 225s before expiry).
const METADATA_EARLY_EXPIRY_SECS: i64 = 225;

/// Request timeout for the GCE metadata probe (Go metadata client).
const GCE_PROBE_TIMEOUT_SECS: u64 = 2;

/// Request timeout for metadata token fetches.
const METADATA_TOKEN_TIMEOUT_SECS: u64 = 30;

/// Production HTTP timeout for Google token-source requests.
const PRODUCTION_HTTP_TIMEOUT_SECS: u64 = 30;

const MISSING_DEFAULT_CREDENTIALS: &str = "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information";
const ENV_FILE_ERROR_PREFIX: &str =
    "google: error getting credentials using GOOGLE_APPLICATION_CREDENTIALS environment variable: ";
const METADATA_UNAVAILABLE: &str =
    "oauth2/google: can't get a token from the metadata service; not running on GCE";
const IMPERSONATED_MISSING_FIELDS: &str =
    "missing 'source_credentials' field or 'service_account_impersonation_url' in credentials";

fn redact_if_set(value: &str) -> &str {
    if value.is_empty() { "" } else { "[redacted]" }
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Raw HTTP response returned by a [`GoogleHttp`] implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub status_text: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// One synchronous HTTP request issued by Google credential sources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<Vec<u8>>,
    pub timeout: Duration,
    pub max_body: usize,
}

/// Synchronous HTTP seam: production uses [`ReqwestGoogleHttp`]; tests
/// script responses without network access.
pub trait GoogleHttp: Send + Sync {
    fn send(&self, req: &HttpRequest) -> Result<HttpResponse, String>;
}

/// OAuth2 access token returned by a Google credential source.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct GoogleAccessToken {
    pub access_token: String,
    pub token_type: String,
    pub refresh_token: String,
    pub expires_in: i64,
    pub expires_at: i64,
    pub id_token: String,
    pub saml_response: String,
    pub scope: String,
    pub extras: Vec<(String, String)>,
}

impl fmt::Debug for GoogleAccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GoogleAccessToken")
            .field("access_token", &redact_if_set(&self.access_token))
            .field("token_type", &self.token_type)
            .field("refresh_token", &redact_if_set(&self.refresh_token))
            .field("expires_in", &self.expires_in)
            .field("expires_at", &self.expires_at)
            .field("id_token", &redact_if_set(&self.id_token))
            .field("saml_response", &redact_if_set(&self.saml_response))
            .field("scope", &self.scope)
            .field("extras", &self.extras)
            .finish()
    }
}

/// External-account credential source location and format.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CredentialSource {
    pub file: String,
    pub url: String,
    pub executable: Option<ExecutableSource>,
    pub environment_id: String,
    pub format: SourceFormat,
}

/// Format of a file/URL-sourced subject token.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceFormat {
    pub r#type: String,
    pub subject_token_field_name: String,
    pub headers: Vec<(String, String)>,
}

/// Executable-sourced subject token configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExecutableSource {
    pub command: String,
    pub timeout_millis: i64,
    pub output_file: String,
}

/// AWS environment credential-source configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AwsCredentialSource {
    pub environment_id: String,
    pub region_url: String,
    pub url: String,
    pub regional_cred_verification_url: String,
    pub imdsv2_session_token_url: String,
}

/// Service-account impersonation lifetime/delegates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImpersonationConfig {
    pub token_lifetime_seconds: i64,
    pub delegates: Vec<String>,
}

impl Default for ImpersonationConfig {
    fn default() -> Self {
        Self {
            token_lifetime_seconds: 3600,
            delegates: Vec::new(),
        }
    }
}

/// Workload/workforce external-account credential fields.
#[derive(Clone, PartialEq, Eq)]
pub struct ExternalAccountFields {
    pub audience: String,
    pub subject_token_type: String,
    pub token_url: String,
    pub token_info_url: String,
    pub universe_domain: String,
    pub service_account_impersonation_url: String,
    pub service_account_impersonation: ImpersonationConfig,
    pub client_id: String,
    pub client_secret: String,
    pub quota_project_id: String,
    pub workforce_pool_user_project: String,
    pub scopes: Vec<String>,
    pub credential_source: CredentialSource,
    pub aws_credential_source: Option<AwsCredentialSource>,
}

impl fmt::Debug for ExternalAccountFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalAccountFields")
            .field("audience", &self.audience)
            .field("subject_token_type", &self.subject_token_type)
            .field("token_url", &self.token_url)
            .field("token_info_url", &self.token_info_url)
            .field("universe_domain", &self.universe_domain)
            .field(
                "service_account_impersonation_url",
                &self.service_account_impersonation_url,
            )
            .field(
                "service_account_impersonation",
                &self.service_account_impersonation,
            )
            .field("client_id", &self.client_id)
            .field("client_secret", &redact_if_set(&self.client_secret))
            .field("quota_project_id", &self.quota_project_id)
            .field(
                "workforce_pool_user_project",
                &self.workforce_pool_user_project,
            )
            .field("scopes", &self.scopes)
            .field("credential_source", &self.credential_source)
            .field("aws_credential_source", &self.aws_credential_source)
            .finish()
    }
}

/// Authorized-user (gcloud refresh token) credential fields.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthorizedUserFields {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    pub token_url: String,
    pub quota_project_id: String,
}

impl fmt::Debug for AuthorizedUserFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthorizedUserFields")
            .field("client_id", &self.client_id)
            .field("client_secret", &redact_if_set(&self.client_secret))
            .field("refresh_token", &redact_if_set(&self.refresh_token))
            .field("token_url", &self.token_url)
            .field("quota_project_id", &self.quota_project_id)
            .finish()
    }
}

/// Impersonated service-account credential fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImpersonatedFields {
    pub service_account_impersonation_url: String,
    pub token_lifetime_seconds: i64,
    pub delegates: Vec<String>,
    pub source_credentials: Box<GoogleCredentials>,
}

/// External-account authorized-user credential fields.
#[derive(Clone, PartialEq, Eq)]
pub struct ExternalAccountAuthorizedUserFields {
    pub audience: String,
    pub refresh_token: String,
    pub token_url: String,
    pub token_info_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub revoke_url: String,
    pub quota_project_id: String,
    pub scopes: Vec<String>,
}

impl fmt::Debug for ExternalAccountAuthorizedUserFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalAccountAuthorizedUserFields")
            .field("audience", &self.audience)
            .field("refresh_token", &redact_if_set(&self.refresh_token))
            .field("token_url", &self.token_url)
            .field("token_info_url", &self.token_info_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &redact_if_set(&self.client_secret))
            .field("revoke_url", &self.revoke_url)
            .field("quota_project_id", &self.quota_project_id)
            .field("scopes", &self.scopes)
            .finish()
    }
}

/// Service-account (and GDCH service-account) credential fields.
#[derive(Clone, PartialEq, Eq)]
pub struct ServiceAccountFields {
    pub client_email: String,
    pub private_key: String,
    pub private_key_id: String,
    pub token_uri: String,
    pub project_id: String,
    pub quota_project_id: String,
    pub universe_domain: String,
}

impl fmt::Debug for ServiceAccountFields {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceAccountFields")
            .field("client_email", &self.client_email)
            .field("private_key", &redact_if_set(&self.private_key))
            .field("private_key_id", &self.private_key_id)
            .field("token_uri", &self.token_uri)
            .field("project_id", &self.project_id)
            .field("quota_project_id", &self.quota_project_id)
            .field("universe_domain", &self.universe_domain)
            .finish()
    }
}

/// GCE metadata-source credential fields (resolution only).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ComputeFields {
    pub quota_project_id: String,
}

/// Parsed Google credential source.
#[derive(Clone, PartialEq, Eq)]
pub enum GoogleCredentials {
    ServiceAccount(ServiceAccountFields),
    AuthorizedUser(AuthorizedUserFields),
    ExternalAccount(Box<ExternalAccountFields>),
    ExternalAccountAuthorizedUser(ExternalAccountAuthorizedUserFields),
    ImpersonatedServiceAccount(Box<ImpersonatedFields>),
    GdchServiceAccount(ServiceAccountFields),
    Metadata(ComputeFields),
}

impl GoogleCredentials {
    /// The credential project, mirroring Go's per-type `ProjectID`
    /// extraction (service accounts prefer `project_id` with the
    /// `quota_project_id` fallback; other types use `quota_project_id`;
    /// impersonated credentials inherit their source's project).
    pub fn sa_project(&self) -> &str {
        match self {
            GoogleCredentials::ServiceAccount(fields)
            | GoogleCredentials::GdchServiceAccount(fields) => {
                if fields.project_id.is_empty() {
                    &fields.quota_project_id
                } else {
                    &fields.project_id
                }
            }
            GoogleCredentials::AuthorizedUser(fields) => &fields.quota_project_id,
            GoogleCredentials::ExternalAccount(fields) => &fields.quota_project_id,
            GoogleCredentials::ExternalAccountAuthorizedUser(fields) => &fields.quota_project_id,
            GoogleCredentials::ImpersonatedServiceAccount(fields) => {
                fields.source_credentials.sa_project()
            }
            GoogleCredentials::Metadata(fields) => &fields.quota_project_id,
        }
    }

    /// The explicit `quota_project_id` field of the credential source.
    pub fn quota_project_id(&self) -> &str {
        match self {
            GoogleCredentials::ServiceAccount(fields)
            | GoogleCredentials::GdchServiceAccount(fields) => &fields.quota_project_id,
            GoogleCredentials::AuthorizedUser(fields) => &fields.quota_project_id,
            GoogleCredentials::ExternalAccount(fields) => &fields.quota_project_id,
            GoogleCredentials::ExternalAccountAuthorizedUser(fields) => &fields.quota_project_id,
            GoogleCredentials::ImpersonatedServiceAccount(fields) => {
                fields.source_credentials.quota_project_id()
            }
            GoogleCredentials::Metadata(fields) => &fields.quota_project_id,
        }
    }

    /// The JSON credential-type name (or `metadata` for the GCE source).
    pub fn credential_type(&self) -> &'static str {
        match self {
            GoogleCredentials::ServiceAccount(_) => "service_account",
            GoogleCredentials::AuthorizedUser(_) => "authorized_user",
            GoogleCredentials::ExternalAccount(_) => "external_account",
            GoogleCredentials::ExternalAccountAuthorizedUser(_) => {
                "external_account_authorized_user"
            }
            GoogleCredentials::ImpersonatedServiceAccount(_) => "impersonated_service_account",
            GoogleCredentials::GdchServiceAccount(_) => "gdch_service_account",
            GoogleCredentials::Metadata(_) => "metadata",
        }
    }

    /// The service-account fields for the two JWT-flow variants.
    pub fn sa_fields(&self) -> Option<&ServiceAccountFields> {
        match self {
            GoogleCredentials::ServiceAccount(fields)
            | GoogleCredentials::GdchServiceAccount(fields) => Some(fields),
            _ => None,
        }
    }

    /// The resolved token-source kind name (`credential_type`).
    pub fn token_source_kind(&self) -> &'static str {
        self.credential_type()
    }
}

impl fmt::Debug for GoogleCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GoogleCredentials::ServiceAccount(fields) => fields.fmt(f),
            GoogleCredentials::AuthorizedUser(fields) => fields.fmt(f),
            GoogleCredentials::ExternalAccount(fields) => fields.fmt(f),
            GoogleCredentials::ExternalAccountAuthorizedUser(fields) => fields.fmt(f),
            GoogleCredentials::ImpersonatedServiceAccount(fields) => fields.fmt(f),
            GoogleCredentials::GdchServiceAccount(fields) => fields.fmt(f),
            GoogleCredentials::Metadata(fields) => fields.fmt(f),
        }
    }
}

fn invalid_field(field: &str) -> String {
    format!("invalid type for field {field:?}")
}

fn string_value(value: Option<Value>, field: &str) -> Result<String, String> {
    match value {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text),
        Some(_) => Err(invalid_field(field)),
    }
}

fn i64_value(value: Option<Value>, field: &str) -> Result<Option<i64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_i64()
            .map(Some)
            .ok_or_else(|| invalid_field(field)),
        Some(_) => Err(invalid_field(field)),
    }
}

fn string_list_value(value: Option<Value>, field: &str) -> Result<Vec<String>, String> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .into_iter()
            .map(|item| match item {
                Value::String(text) => Ok(text),
                _ => Err(invalid_field(field)),
            })
            .collect(),
        Some(_) => Err(invalid_field(field)),
    }
}

fn headers_value(value: Option<Value>, field: &str) -> Result<Vec<(String, String)>, String> {
    match value {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => {
            let mut headers = Vec::with_capacity(items.len());
            for item in items {
                let Some(object) = item.as_object() else {
                    return Err(invalid_field(field));
                };
                let Some(Value::String(key)) = object.get("key") else {
                    return Err(invalid_field(field));
                };
                let Some(Value::String(value)) = object.get("value") else {
                    return Err(invalid_field(field));
                };
                headers.push((key.clone(), value.clone()));
            }
            Ok(headers)
        }
        Some(Value::Object(map)) => {
            let mut headers = Vec::with_capacity(map.len());
            for (key, value) in map {
                let Value::String(value) = value else {
                    return Err(invalid_field(field));
                };
                headers.push((key, value));
            }
            Ok(headers)
        }
        Some(_) => Err(invalid_field(field)),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawServiceAccount {
    client_email: Option<Value>,
    private_key_id: Option<Value>,
    private_key: Option<Value>,
    token_uri: Option<Value>,
    project_id: Option<Value>,
    quota_project_id: Option<Value>,
    universe_domain: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawAuthorizedUser {
    client_id: Option<Value>,
    client_secret: Option<Value>,
    refresh_token: Option<Value>,
    token_uri: Option<Value>,
    token_url: Option<Value>,
    quota_project_id: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawExternalAccount {
    audience: Option<Value>,
    subject_token_type: Option<Value>,
    token_url: Option<Value>,
    token_info_url: Option<Value>,
    universe_domain: Option<Value>,
    service_account_impersonation_url: Option<Value>,
    service_account_impersonation: Option<Value>,
    client_id: Option<Value>,
    client_secret: Option<Value>,
    quota_project_id: Option<Value>,
    workforce_pool_user_project: Option<Value>,
    scopes: Option<Value>,
    delegates: Option<Value>,
    credential_source: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawExternalAccountAuthorizedUser {
    audience: Option<Value>,
    refresh_token: Option<Value>,
    token_url: Option<Value>,
    token_info_url: Option<Value>,
    client_id: Option<Value>,
    client_secret: Option<Value>,
    revoke_url: Option<Value>,
    quota_project_id: Option<Value>,
    scopes: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawImpersonated {
    service_account_impersonation_url: Option<Value>,
    service_account_impersonation: Option<Value>,
    delegates: Option<Value>,
    source_credentials: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawImpersonation {
    token_lifetime_seconds: Option<Value>,
    delegates: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawCredentialSource {
    file: Option<Value>,
    url: Option<Value>,
    executable: Option<Value>,
    environment_id: Option<Value>,
    format: Option<Value>,
    headers: Option<Value>,
    region_url: Option<Value>,
    regional_cred_verification_url: Option<Value>,
    imdsv2_session_token_url: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawSourceFormat {
    #[serde(rename = "type")]
    r#type: Option<Value>,
    subject_token_field_name: Option<Value>,
    headers: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawExecutableSource {
    command: Option<Value>,
    timeout_millis: Option<Value>,
    output_file: Option<Value>,
}

fn parse_service_account(value: Value) -> Result<ServiceAccountFields, String> {
    let raw: RawServiceAccount = serde_json::from_value(value)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    let universe_domain = string_value(raw.universe_domain, "universe_domain")?;
    Ok(ServiceAccountFields {
        client_email: string_value(raw.client_email, "client_email")?,
        private_key: string_value(raw.private_key, "private_key")?,
        private_key_id: string_value(raw.private_key_id, "private_key_id")?,
        token_uri: string_value(raw.token_uri, "token_uri")?,
        project_id: string_value(raw.project_id, "project_id")?,
        quota_project_id: string_value(raw.quota_project_id, "quota_project_id")?,
        universe_domain: if universe_domain.is_empty() {
            "googleapis.com".to_string()
        } else {
            universe_domain
        },
    })
}

fn parse_authorized_user(value: Value) -> Result<AuthorizedUserFields, String> {
    let raw: RawAuthorizedUser = serde_json::from_value(value)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    let token_uri = string_value(raw.token_uri, "token_uri")?;
    let token_url_field = string_value(raw.token_url, "token_url")?;
    Ok(AuthorizedUserFields {
        client_id: string_value(raw.client_id, "client_id")?,
        client_secret: string_value(raw.client_secret, "client_secret")?,
        refresh_token: string_value(raw.refresh_token, "refresh_token")?,
        token_url: if token_uri.is_empty() {
            token_url_field
        } else {
            token_uri
        },
        quota_project_id: string_value(raw.quota_project_id, "quota_project_id")?,
    })
}

fn parse_impersonation_config(
    value: Option<Value>,
    top_delegates: Vec<String>,
) -> Result<ImpersonationConfig, String> {
    let raw = match value {
        None | Some(Value::Null) => RawImpersonation::default(),
        Some(Value::Object(map)) => serde_json::from_value::<RawImpersonation>(Value::Object(map))
            .map_err(|_| invalid_field("service_account_impersonation"))?,
        Some(_) => return Err(invalid_field("service_account_impersonation")),
    };
    let lifetime = i64_value(raw.token_lifetime_seconds, "token_lifetime_seconds")?;
    let mut delegates = string_list_value(raw.delegates, "delegates")?;
    if delegates.is_empty() {
        delegates = top_delegates;
    }
    Ok(ImpersonationConfig {
        token_lifetime_seconds: match lifetime {
            Some(seconds) if seconds != 0 => seconds,
            _ => 3600,
        },
        delegates,
    })
}

fn parse_source_format(value: Option<Value>) -> Result<SourceFormat, String> {
    let raw = match value {
        None | Some(Value::Null) => RawSourceFormat::default(),
        Some(Value::Object(map)) => serde_json::from_value::<RawSourceFormat>(Value::Object(map))
            .map_err(|_| invalid_field("format"))?,
        Some(_) => return Err(invalid_field("format")),
    };
    Ok(SourceFormat {
        r#type: string_value(raw.r#type, "type")?,
        subject_token_field_name: string_value(
            raw.subject_token_field_name,
            "subject_token_field_name",
        )?,
        headers: headers_value(raw.headers, "headers")?,
    })
}

fn parse_executable_source(value: Option<Value>) -> Result<Option<ExecutableSource>, String> {
    let raw = match value {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(map)) => {
            serde_json::from_value::<RawExecutableSource>(Value::Object(map))
                .map_err(|_| invalid_field("executable"))?
        }
        Some(_) => return Err(invalid_field("executable")),
    };
    Ok(Some(ExecutableSource {
        command: string_value(raw.command, "command")?,
        timeout_millis: i64_value(raw.timeout_millis, "timeout_millis")?.unwrap_or(0),
        output_file: string_value(raw.output_file, "output_file")?,
    }))
}

fn parse_credential_source(
    value: Option<Value>,
) -> Result<(CredentialSource, Option<AwsCredentialSource>), String> {
    let raw = match value {
        None | Some(Value::Null) => RawCredentialSource::default(),
        Some(Value::Object(map)) => {
            serde_json::from_value::<RawCredentialSource>(Value::Object(map))
                .map_err(|_| invalid_field("credential_source"))?
        }
        Some(_) => return Err(invalid_field("credential_source")),
    };
    let mut format = parse_source_format(raw.format)?;
    if raw.headers.is_some() {
        format
            .headers
            .extend(headers_value(raw.headers, "headers")?);
    }
    let file = string_value(raw.file, "file")?;
    let url = string_value(raw.url, "url")?;
    let environment_id = string_value(raw.environment_id, "environment_id")?;
    let executable = parse_executable_source(raw.executable)?;
    let region_url = string_value(raw.region_url, "region_url")?;
    let regional_cred_verification_url = string_value(
        raw.regional_cred_verification_url,
        "regional_cred_verification_url",
    )?;
    let imdsv2_session_token_url =
        string_value(raw.imdsv2_session_token_url, "imdsv2_session_token_url")?;
    let aws_credential_source =
        is_aws_environment_id(&environment_id).then(|| AwsCredentialSource {
            environment_id: environment_id.clone(),
            region_url,
            url: url.clone(),
            regional_cred_verification_url,
            imdsv2_session_token_url,
        });
    Ok((
        CredentialSource {
            file,
            url,
            executable,
            environment_id,
            format,
        },
        aws_credential_source,
    ))
}

fn parse_external_account(value: Value) -> Result<ExternalAccountFields, String> {
    let raw: RawExternalAccount = serde_json::from_value(value)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    let (credential_source, aws_credential_source) =
        parse_credential_source(raw.credential_source)?;
    let top_delegates = string_list_value(raw.delegates, "delegates")?;
    let universe_domain = string_value(raw.universe_domain, "universe_domain")?;
    Ok(ExternalAccountFields {
        audience: string_value(raw.audience, "audience")?,
        subject_token_type: string_value(raw.subject_token_type, "subject_token_type")?,
        token_url: string_value(raw.token_url, "token_url")?,
        token_info_url: string_value(raw.token_info_url, "token_info_url")?,
        universe_domain: if universe_domain.is_empty() {
            "googleapis.com".to_string()
        } else {
            universe_domain
        },
        service_account_impersonation_url: string_value(
            raw.service_account_impersonation_url,
            "service_account_impersonation_url",
        )?,
        service_account_impersonation: parse_impersonation_config(
            raw.service_account_impersonation,
            top_delegates,
        )?,
        client_id: string_value(raw.client_id, "client_id")?,
        client_secret: string_value(raw.client_secret, "client_secret")?,
        quota_project_id: string_value(raw.quota_project_id, "quota_project_id")?,
        workforce_pool_user_project: string_value(
            raw.workforce_pool_user_project,
            "workforce_pool_user_project",
        )?,
        scopes: string_list_value(raw.scopes, "scopes")?,
        credential_source,
        aws_credential_source,
    })
}

fn parse_external_account_authorized_user(
    value: Value,
) -> Result<ExternalAccountAuthorizedUserFields, String> {
    let raw: RawExternalAccountAuthorizedUser = serde_json::from_value(value)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    Ok(ExternalAccountAuthorizedUserFields {
        audience: string_value(raw.audience, "audience")?,
        refresh_token: string_value(raw.refresh_token, "refresh_token")?,
        token_url: string_value(raw.token_url, "token_url")?,
        token_info_url: string_value(raw.token_info_url, "token_info_url")?,
        client_id: string_value(raw.client_id, "client_id")?,
        client_secret: string_value(raw.client_secret, "client_secret")?,
        revoke_url: string_value(raw.revoke_url, "revoke_url")?,
        quota_project_id: string_value(raw.quota_project_id, "quota_project_id")?,
        scopes: string_list_value(raw.scopes, "scopes")?,
    })
}

fn parse_impersonated_service_account(value: Value) -> Result<ImpersonatedFields, String> {
    let raw: RawImpersonated = serde_json::from_value(value)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    let service_account_impersonation_url = string_value(
        raw.service_account_impersonation_url,
        "service_account_impersonation_url",
    )?;
    let top_delegates = string_list_value(raw.delegates, "delegates")?;
    let source_value = match raw.source_credentials {
        Some(Value::Object(map)) => Some(Value::Object(map)),
        _ => None,
    };
    if service_account_impersonation_url.is_empty() || source_value.is_none() {
        return Err(IMPERSONATED_MISSING_FIELDS.to_string());
    }
    let source_value = source_value.expect("checked above");
    let source_credentials = parse_google_credentials(&source_value.to_string())?;
    let impersonation =
        parse_impersonation_config(raw.service_account_impersonation, top_delegates)?;
    Ok(ImpersonatedFields {
        service_account_impersonation_url,
        token_lifetime_seconds: impersonation.token_lifetime_seconds,
        delegates: impersonation.delegates,
        source_credentials: Box::new(source_credentials),
    })
}

/// Parses a Google credential JSON document into a [`GoogleCredentials`]
/// value. Malformed JSON, unknown credential types, and wrong field
/// types produce field-level errors that never echo file content.
pub fn parse_google_credentials(raw: &str) -> Result<GoogleCredentials, String> {
    let value: Value = serde_json::from_str(raw)
        .map_err(|_| "Google credentials are not valid JSON".to_string())?;
    let cred_type = {
        let Some(object) = value.as_object() else {
            return Err("Google credentials are not valid JSON".to_string());
        };
        if ["web", "installed"]
            .iter()
            .any(|key| matches!(object.get(*key), Some(Value::Object(_))))
        {
            return Err(
                "unsupported credential type: browser OAuth flow (web/installed client_credentials.json) is not supported"
                    .to_string(),
            );
        }
        match object.get("type") {
            Some(Value::String(text)) if !text.is_empty() => text.clone(),
            _ => return Err("missing 'type' field in credentials".to_string()),
        }
    };
    match cred_type.as_str() {
        "service_account" => Ok(GoogleCredentials::ServiceAccount(parse_service_account(
            value,
        )?)),
        "gdch_service_account" => Ok(GoogleCredentials::GdchServiceAccount(
            parse_service_account(value)?,
        )),
        "authorized_user" => Ok(GoogleCredentials::AuthorizedUser(parse_authorized_user(
            value,
        )?)),
        "external_account" => Ok(GoogleCredentials::ExternalAccount(Box::new(
            parse_external_account(value)?,
        ))),
        "external_account_authorized_user" => Ok(GoogleCredentials::ExternalAccountAuthorizedUser(
            parse_external_account_authorized_user(value)?,
        )),
        "impersonated_service_account" => Ok(GoogleCredentials::ImpersonatedServiceAccount(
            Box::new(parse_impersonated_service_account(value)?),
        )),
        other => Err(format!("unknown credential type: {other:?}")),
    }
}

/// Well-known ADC path under a home directory, mirroring Go
/// `wellKnownFile` (oauth2/google).
#[cfg(not(target_os = "windows"))]
pub(crate) fn adc_well_known_path(home: &str) -> String {
    format!("{home}/.config/gcloud/application_default_credentials.json")
}

/// Windows form of [`adc_well_known_path`] (`%APPDATA%`).
#[cfg(target_os = "windows")]
pub(crate) fn adc_well_known_path(home: &str) -> String {
    format!("{home}\\gcloud\\application_default_credentials.json")
}

/// Resolves Application Default Credentials from the process environment:
/// `GOOGLE_APPLICATION_CREDENTIALS`, then the well-known ADC file, then
/// the GCE metadata source.
pub fn resolve_google_credentials() -> Result<GoogleCredentials, String> {
    let env_file = std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
        .ok()
        .filter(|value| !value.is_empty());
    #[cfg(target_os = "windows")]
    let home = std::env::var("APPDATA")
        .ok()
        .filter(|value| !value.is_empty());
    #[cfg(not(target_os = "windows"))]
    let home = std::env::var("HOME").ok().filter(|value| !value.is_empty());
    resolve_google_credentials_with(env_file.as_deref(), home.as_deref(), || {
        run_http_blocking(|| on_gce(&ReqwestGoogleHttp::new()))
    })
}

/// Source-order core of [`resolve_google_credentials`] over explicit
/// inputs (process-free for tests): env file first (no fall-through),
/// then the well-known file under `home` (fall-through on read or parse
/// failure), then the GCE metadata probe, else the Go missing error.
pub fn resolve_google_credentials_with(
    env_file: Option<&str>,
    home: Option<&str>,
    on_gce: impl FnOnce() -> bool,
) -> Result<GoogleCredentials, String> {
    if let Some(path) = env_file.filter(|path| !path.is_empty()) {
        return read_env_credentials(path);
    }
    if let Some(home) = home.filter(|home| !home.is_empty()) {
        let path = adc_well_known_path(home);
        if let Ok(raw) = std::fs::read(path)
            && let Ok(text) = String::from_utf8(raw)
            && let Ok(credentials) = parse_google_credentials(&text)
        {
            return Ok(credentials);
        }
    }
    if on_gce() {
        return Ok(GoogleCredentials::Metadata(ComputeFields {
            quota_project_id: String::new(),
        }));
    }
    Err(MISSING_DEFAULT_CREDENTIALS.to_string())
}

fn read_env_credentials(path: &str) -> Result<GoogleCredentials, String> {
    let wrap = |reason: String| format!("{ENV_FILE_ERROR_PREFIX}{reason}");
    let raw = std::fs::read(path).map_err(|_| wrap("file could not be read".to_string()))?;
    let text = String::from_utf8(raw)
        .map_err(|_| wrap("Google credentials are not valid JSON".to_string()))?;
    parse_google_credentials(&text).map_err(wrap)
}

/// Reports whether the current environment looks like GCE: a non-empty
/// `GCE_METADATA_HOST` short-circuits to true; otherwise a single GET to
/// the metadata root must answer status 200 with `Metadata-Flavor:
/// Google`.
pub fn on_gce(http: &dyn GoogleHttp) -> bool {
    if let Ok(host) = std::env::var("GCE_METADATA_HOST")
        && !host.is_empty()
    {
        return true;
    }
    let request = HttpRequest {
        method: "GET",
        url: "http://169.254.169.254/".to_string(),
        headers: vec![("Metadata-Flavor".to_string(), "Google".to_string())],
        body: None,
        timeout: Duration::from_secs(GCE_PROBE_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    match http.send(&request) {
        Ok(response) => {
            response.status == 200 && response.header("Metadata-Flavor") == Some("Google")
        }
        Err(_) => false,
    }
}

/// Metadata-server host: `GCE_METADATA_HOST` when non-empty, else the
/// link-local GCE address.
pub fn adc_metadata_host() -> String {
    std::env::var("GCE_METADATA_HOST")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "169.254.169.254".to_string())
}

fn query_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Fetches an access token from the GCE metadata server for `account`
/// and `scopes` (comma-joined, query-escaped; empty scopes omit the
/// query, as in Go's `computeTokenSource`). The expiry is anchored 225s
/// early.
pub fn metadata_token(
    http: &dyn GoogleHttp,
    account: &str,
    scopes: &[&str],
) -> Result<GoogleAccessToken, String> {
    metadata_token_at(http, account, scopes, unix_now_secs())
}

fn metadata_token_at(
    http: &dyn GoogleHttp,
    account: &str,
    scopes: &[&str],
    now: i64,
) -> Result<GoogleAccessToken, String> {
    let account = if account.is_empty() {
        "default"
    } else {
        account
    };
    let host = adc_metadata_host();
    let mut url =
        format!("http://{host}/computeMetadata/v1/instance/service-accounts/{account}/token");
    if !scopes.is_empty() {
        url.push_str("?scopes=");
        url.push_str(&query_escape(&scopes.join(",")));
    }
    let request = HttpRequest {
        method: "GET",
        url,
        headers: vec![("Metadata-Flavor".to_string(), "Google".to_string())],
        body: None,
        timeout: Duration::from_secs(METADATA_TOKEN_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http
        .send(&request)
        .map_err(|_| METADATA_UNAVAILABLE.to_string())?;
    if response.status != 200 {
        return Err(METADATA_UNAVAILABLE.to_string());
    }
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct MetadataToken {
        access_token: String,
        expires_in: i64,
        token_type: String,
    }
    let parsed: MetadataToken = serde_json::from_slice(&response.body)
        .map_err(|error| format!("oauth2/google: invalid token JSON from metadata: {error}"))?;
    if parsed.expires_in == 0 || parsed.access_token.is_empty() {
        return Err("oauth2/google: incomplete token received from metadata".to_string());
    }
    Ok(GoogleAccessToken {
        access_token: parsed.access_token,
        token_type: parsed.token_type,
        refresh_token: String::new(),
        expires_in: parsed.expires_in,
        expires_at: now + parsed.expires_in - METADATA_EARLY_EXPIRY_SECS,
        id_token: String::new(),
        saml_response: String::new(),
        scope: String::new(),
        extras: vec![
            (
                "oauth2.google.tokenSource".to_string(),
                "compute-metadata".to_string(),
            ),
            (
                "oauth2.google.serviceAccount".to_string(),
                account.to_string(),
            ),
        ],
    })
}

const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const AUTHORIZED_USER_DEFAULT_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const JWT_GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";
const EAU_TOKEN_VALID_ERROR: &str = "oauth2/google: Token should be created with fields to make it valid (`token` and `expiry`), or fields to allow it to refresh (`refresh_token`, `token_url`, `client_id`, `client_secret`).";
const EAU_REFRESH_FIELDS_ERROR: &str = "oauth2/google: The credentials do not contain the necessary fields need to refresh the access token. You must specify refresh_token, token_url, client_id, and client_secret.";

fn parse_service_account_key(
    fields: &ServiceAccountFields,
) -> Result<ring::signature::RsaKeyPair, String> {
    let invalid =
        || "Vertex service-account private_key is not a valid RSA private key".to_string();
    let mut label_is_pkcs1 = false;
    let mut b64 = String::new();
    for line in fields.private_key.lines() {
        let line = line.trim();
        if line.starts_with("-----BEGIN ") {
            label_is_pkcs1 = line.contains("RSA PRIVATE KEY");
            continue;
        }
        if line.starts_with("-----END ") {
            break;
        }
        b64.push_str(line);
    }
    let der = base64::engine::general_purpose::STANDARD
        .decode(b64.as_bytes())
        .map_err(|_| invalid())?;
    let parsed = if label_is_pkcs1 {
        ring::signature::RsaKeyPair::from_der(&der)
    } else {
        ring::signature::RsaKeyPair::from_pkcs8(&der)
    };
    parsed.map_err(|_| invalid())
}

pub(crate) fn sign_service_account_jwt(
    fields: &ServiceAccountFields,
    token_uri: &str,
    now: i64,
) -> Result<String, String> {
    let iat = now - 10;
    let exp = iat + 3600;
    let mut header = serde_json::json!({"alg": "RS256", "typ": "JWT"});
    if !fields.private_key_id.is_empty() {
        header["kid"] = Value::String(fields.private_key_id.clone());
    }
    let claims = serde_json::json!({
        "iss": fields.client_email,
        "scope": CLOUD_PLATFORM_SCOPE,
        "aud": token_uri,
        "iat": iat,
        "exp": exp,
    });
    let b64 = |data: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data);
    let signing_input = format!(
        "{}.{}",
        b64(header.to_string().as_bytes()),
        b64(claims.to_string().as_bytes())
    );
    let key_pair = parse_service_account_key(fields)?;
    let mut signature = vec![0u8; key_pair.public().modulus_len()];
    key_pair
        .sign(
            &ring::signature::RSA_PKCS1_SHA256,
            &ring::rand::SystemRandom::new(),
            signing_input.as_bytes(),
            &mut signature,
        )
        .map_err(|_| "Vertex AI service-account JWT signing failed".to_string())?;
    Ok(format!("{signing_input}.{}", b64(&signature)))
}

fn service_account_token(
    fields: &ServiceAccountFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    let token_url = if fields.token_uri.is_empty() {
        AUTHORIZED_USER_DEFAULT_TOKEN_URL
    } else {
        fields.token_uri.as_str()
    };
    let assertion = sign_service_account_jwt(fields, token_url, now)?;
    let pairs = vec![
        ("grant_type".to_string(), JWT_GRANT_TYPE.to_string()),
        ("assertion".to_string(), assertion),
    ];
    let body = encode_form_pairs(&pairs);
    let request = HttpRequest {
        method: "POST",
        url: token_url.to_string(),
        headers: vec![
            (
                "Content-Type".to_string(),
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("Content-Length".to_string(), body.len().to_string()),
        ],
        body: Some(body),
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http.send(&request).map_err(|err| {
        if err.contains("response body") {
            "Vertex AI token exchange returned an invalid response".to_string()
        } else {
            "Vertex AI token exchange request failed".to_string()
        }
    })?;
    if response.body.len() > ADC_METADATA_BODY_CAP {
        return Err("Vertex AI token exchange returned an invalid response".to_string());
    }
    if !(200..=299).contains(&response.status) {
        return Err(format!(
            "Vertex AI token exchange failed with status {}",
            response.status
        ));
    }
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct RawJwtToken {
        access_token: String,
        token_type: String,
        expires_in: i64,
        refresh_token: String,
        scope: String,
        id_token: String,
    }
    let parsed: RawJwtToken = serde_json::from_slice(&response.body)
        .map_err(|_| "Vertex AI token exchange returned an invalid response".to_string())?;
    if parsed.access_token.is_empty() {
        return Err("Vertex AI token exchange returned an invalid response".to_string());
    }
    Ok(GoogleAccessToken {
        access_token: parsed.access_token,
        token_type: parsed.token_type,
        refresh_token: parsed.refresh_token,
        expires_in: parsed.expires_in,
        expires_at: now.saturating_add(parsed.expires_in),
        id_token: parsed.id_token,
        saml_response: String::new(),
        scope: parsed.scope,
        extras: Vec::new(),
    })
}

fn authorized_user_token(
    fields: &AuthorizedUserFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    if fields.refresh_token.is_empty() {
        return Err("oauth2: token expired and refresh token is not set".to_string());
    }
    let token_url = if fields.token_url.is_empty() {
        AUTHORIZED_USER_DEFAULT_TOKEN_URL
    } else {
        fields.token_url.as_str()
    };
    let mut pairs = vec![
        ("grant_type".to_string(), "refresh_token".to_string()),
        ("refresh_token".to_string(), fields.refresh_token.clone()),
    ];
    if !fields.client_id.is_empty() {
        pairs.push(("client_id".to_string(), fields.client_id.clone()));
    }
    if !fields.client_secret.is_empty() {
        pairs.push(("client_secret".to_string(), fields.client_secret.clone()));
    }
    let body = encode_form_pairs(&pairs);
    let request = HttpRequest {
        method: "POST",
        url: token_url.to_string(),
        headers: vec![
            (
                "Content-Type".to_string(),
                "application/x-www-form-urlencoded".to_string(),
            ),
            ("Content-Length".to_string(), body.len().to_string()),
        ],
        body: Some(body),
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http
        .send(&request)
        .map_err(|err| format!("oauth2: cannot fetch token: {err}"))?;
    if response.body.len() > ADC_METADATA_BODY_CAP {
        return Err("oauth2: cannot fetch token: response body exceeded cap".to_string());
    }
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct RawTokenResponse {
        access_token: String,
        token_type: String,
        expires_in: i64,
        refresh_token: String,
        scope: String,
        id_token: String,
        error: String,
        error_description: String,
        error_uri: String,
    }
    let failure_status = !(200..=299).contains(&response.status);
    let parsed: RawTokenResponse = match serde_json::from_slice(&response.body) {
        Ok(parsed) => parsed,
        Err(err) => {
            if failure_status {
                RawTokenResponse::default()
            } else {
                return Err(format!("oauth2: cannot parse json: {err}"));
            }
        }
    };
    if failure_status || !parsed.error.is_empty() {
        if !parsed.error.is_empty() {
            let mut message = format!("oauth2: {:?}", parsed.error);
            if !parsed.error_description.is_empty() {
                message.push_str(&format!(" {:?}", parsed.error_description));
            }
            if !parsed.error_uri.is_empty() {
                message.push_str(&format!(" {:?}", parsed.error_uri));
            }
            return Err(message);
        }
        let text = String::from_utf8_lossy(&response.body);
        return Err(format!(
            "oauth2: cannot fetch token: {} {}\nResponse: {}",
            response.status, response.status_text, text
        ));
    }
    if parsed.access_token.is_empty() {
        return Err("oauth2: server response missing access_token".to_string());
    }
    let refresh_token = if parsed.refresh_token.is_empty() {
        fields.refresh_token.clone()
    } else {
        parsed.refresh_token
    };
    Ok(GoogleAccessToken {
        access_token: parsed.access_token,
        token_type: parsed.token_type,
        refresh_token,
        expires_in: parsed.expires_in,
        expires_at: now.saturating_add(parsed.expires_in),
        id_token: parsed.id_token,
        saml_response: String::new(),
        scope: parsed.scope,
        extras: Vec::new(),
    })
}

fn external_account_token(
    fields: &ExternalAccountFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    external_account_validate(fields)?;
    let subject_token = external_account_source_token_at(fields, http, now)?;
    let effective_scopes = if fields.scopes.is_empty() {
        vec![CLOUD_PLATFORM_SCOPE.to_string()]
    } else {
        fields.scopes.clone()
    };
    let mut sts_fields = fields.clone();
    sts_fields.scopes = effective_scopes.clone();
    let sts_token = external_account_exchange(&sts_fields, &subject_token, http, now)?;
    if fields.service_account_impersonation_url.is_empty() {
        return Ok(sts_token);
    }
    impersonate_access_token(
        &fields.service_account_impersonation_url,
        &sts_token.access_token,
        fields.service_account_impersonation.token_lifetime_seconds,
        &fields.service_account_impersonation.delegates,
        &effective_scopes,
        http,
    )
}

fn external_account_authorized_user_can_refresh(
    fields: &ExternalAccountAuthorizedUserFields,
) -> bool {
    !fields.refresh_token.is_empty()
        && !fields.token_url.is_empty()
        && !fields.client_id.is_empty()
        && !fields.client_secret.is_empty()
}

pub fn refresh_external_account_authorized_user(
    fields: &ExternalAccountAuthorizedUserFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    if !external_account_authorized_user_can_refresh(fields) {
        return Err(EAU_REFRESH_FIELDS_ERROR.to_string());
    }
    let mut token = sts_refresh_at(
        &fields.refresh_token,
        &fields.client_id,
        &fields.client_secret,
        &fields.token_url,
        1,
        now,
        http,
    )?;
    if token.refresh_token.is_empty() {
        token.refresh_token = fields.refresh_token.clone();
    }
    token.token_type = "Bearer".to_string();
    Ok(token)
}

fn external_account_authorized_user_token(
    fields: &ExternalAccountAuthorizedUserFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    if !external_account_authorized_user_can_refresh(fields) {
        return Err(EAU_TOKEN_VALID_ERROR.to_string());
    }
    refresh_external_account_authorized_user(fields, http, now)
}

fn impersonated_service_account_token(
    fields: &ImpersonatedFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    let source = token_for_credentials(&fields.source_credentials, http, now)?;
    let scopes = [CLOUD_PLATFORM_SCOPE.to_string()];
    impersonate_access_token(
        &fields.service_account_impersonation_url,
        &source.access_token,
        fields.token_lifetime_seconds,
        &fields.delegates,
        &scopes,
        http,
    )
}

/// Dispatches one credential source to its token flow.
pub fn token_for_credentials(
    credentials: &GoogleCredentials,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    match credentials {
        GoogleCredentials::ServiceAccount(fields)
        | GoogleCredentials::GdchServiceAccount(fields) => service_account_token(fields, http, now),
        GoogleCredentials::AuthorizedUser(fields) => authorized_user_token(fields, http, now),
        GoogleCredentials::ExternalAccount(fields) => external_account_token(fields, http, now),
        GoogleCredentials::ExternalAccountAuthorizedUser(fields) => {
            external_account_authorized_user_token(fields, http, now)
        }
        GoogleCredentials::ImpersonatedServiceAccount(fields) => {
            impersonated_service_account_token(fields, http, now)
        }
        GoogleCredentials::Metadata(_) => {
            metadata_token_at(http, "default", &[CLOUD_PLATFORM_SCOPE], now)
        }
    }
}

/// Production [`GoogleHttp`] backed by `reqwest::blocking`. Builds a
/// bounded client per request (30s default timeout) and enforces the
/// request's body cap. `reqwest::blocking` panics inside a Tokio
/// runtime, so callers enter this from [`run_http_blocking`] when they
/// may be on an async thread.
pub(crate) struct ReqwestGoogleHttp;

impl ReqwestGoogleHttp {
    pub(crate) fn new() -> Self {
        Self
    }
}

impl GoogleHttp for ReqwestGoogleHttp {
    fn send(&self, req: &HttpRequest) -> Result<HttpResponse, String> {
        let method = match req.method {
            "GET" => reqwest::Method::GET,
            "POST" => reqwest::Method::POST,
            "PUT" => reqwest::Method::PUT,
            "DELETE" => reqwest::Method::DELETE,
            "PATCH" => reqwest::Method::PATCH,
            "HEAD" => reqwest::Method::HEAD,
            "OPTIONS" => reqwest::Method::OPTIONS,
            _ => return Err("Unsupported HTTP method".to_string()),
        };
        let timeout = if req.timeout.is_zero() {
            Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS)
        } else {
            req.timeout
        };
        let client = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|_| "HTTP client could not be built".to_string())?;
        let mut builder = client.request(method, req.url.as_str());
        for (name, value) in &req.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        if let Some(body) = &req.body {
            builder = builder.body(body.clone());
        }
        let response = builder
            .send()
            .map_err(|_| "HTTP request failed".to_string())?;
        let status = response.status();
        let status_text = status.canonical_reason().unwrap_or_default().to_string();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    value.to_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        let cap = req.max_body;
        let mut body = Vec::new();
        {
            use std::io::Read;
            response
                .take(cap as u64 + 1)
                .read_to_end(&mut body)
                .map_err(|_| "HTTP response body could not be read".to_string())?;
        }
        if body.len() > cap {
            return Err(format!("HTTP response body exceeded {cap} bytes"));
        }
        Ok(HttpResponse {
            status: status.as_u16(),
            status_text,
            headers,
            body,
        })
    }
}

/// Runs blocking HTTP work (such as [`ReqwestGoogleHttp`] calls) on a
/// dedicated std thread and joins it, so it is safe to call from a Tokio
/// runtime worker.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn run_http_blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::spawn(f)
        .join()
        .expect("blocking Google HTTP worker thread panicked")
}

fn is_workforce_audience(audience: &str) -> bool {
    let prefix = "//iam.googleapis.com/locations/";
    let mut rest = audience;
    while let Some(index) = rest.find(prefix) {
        let after_prefix = &rest[index + prefix.len()..];
        if let Some(slash) = after_prefix.find('/')
            && slash > 0
            && after_prefix[slash..].starts_with("/workforcePools/")
        {
            return true;
        }
        rest = after_prefix;
    }
    false
}

/// Validates required external-account fields and credential-source presence.
pub fn external_account_validate(cred: &ExternalAccountFields) -> Result<(), String> {
    if cred.audience.is_empty() {
        return Err("oauth2/google/externalaccount: Audience must be set".to_string());
    }
    if cred.subject_token_type.is_empty() {
        return Err("oauth2/google/externalaccount: Subject token type must be set".to_string());
    }
    if !cred.workforce_pool_user_project.is_empty() && !is_workforce_audience(&cred.audience) {
        return Err(
            "oauth2/google/externalaccount: Workforce pool user project should not be set for non-workforce pool credentials"
                .to_string(),
        );
    }
    let source = &cred.credential_source;
    let has_source = !source.file.is_empty()
        || !source.url.is_empty()
        || source.executable.is_some()
        || !source.environment_id.is_empty()
        || cred.aws_credential_source.is_some();
    if !has_source {
        return Err(
            "oauth2/google/externalaccount: One of CredentialSource, SubjectTokenSupplier, or AwsSecurityCredentialsSupplier must be set"
                .to_string(),
        );
    }
    Ok(())
}

fn parse_source_token(raw: &str, format: &SourceFormat, trim_text: bool) -> Result<String, String> {
    match format.r#type.as_str() {
        "json" => {
            let value: Value = serde_json::from_str(raw).map_err(|err| {
                format!(
                    "oauth2/google/externalaccount: failed to unmarshal subject token file: {err}"
                )
            })?;
            let Some(object) = value.as_object() else {
                return Err(
                    "oauth2/google/externalaccount: failed to unmarshal subject token file: expected a JSON object"
                        .to_string(),
                );
            };
            let Some(field) = object.get(&format.subject_token_field_name) else {
                return Err(
                    "oauth2/google/externalaccount: provided subject_token_field_name not found in credentials"
                        .to_string(),
                );
            };
            let Value::String(token) = field else {
                return Err(
                    "oauth2/google/externalaccount: improperly formatted subject token".to_string(),
                );
            };
            Ok(token.clone())
        }
        "text" | "" => Ok(if trim_text {
            raw.trim().to_string()
        } else {
            raw.to_string()
        }),
        _ => Err(
            "oauth2/google/externalaccount: invalid credential_source file format type".to_string(),
        ),
    }
}

fn file_source_token(source: &CredentialSource) -> Result<String, String> {
    let path = &source.file;
    let mut file = std::fs::File::open(path).map_err(|_| {
        format!("oauth2/google/externalaccount: failed to open credential file {path:?}")
    })?;
    let mut bytes = Vec::new();
    (&mut file)
        .take(ADC_METADATA_BODY_CAP as u64)
        .read_to_end(&mut bytes)
        .map_err(|err| {
            format!("oauth2/google/externalaccount: failed to read credential file: {err}")
        })?;
    let raw = String::from_utf8_lossy(&bytes);
    parse_source_token(raw.as_ref(), &source.format, true)
}

fn url_source_token(source: &CredentialSource, http: &dyn GoogleHttp) -> Result<String, String> {
    let request = HttpRequest {
        method: "GET",
        url: source.url.clone(),
        headers: source.format.headers.clone(),
        body: None,
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http.send(&request).map_err(|err| {
        if err.contains("response body") {
            format!(
                "oauth2/google/externalaccount: invalid body in subject token URL query: {err}"
            )
        } else {
            format!(
                "oauth2/google/externalaccount: invalid response when retrieving subject token: {err}"
            )
        }
    })?;
    if response.body.len() > ADC_METADATA_BODY_CAP {
        return Err(format!(
            "oauth2/google/externalaccount: invalid body in subject token URL query: response body exceeded {ADC_METADATA_BODY_CAP} bytes"
        ));
    }
    if !(200..=299).contains(&response.status) {
        let status = response.status;
        let body = String::from_utf8_lossy(&response.body);
        return Err(format!(
            "oauth2/google/externalaccount: status code {status}: {body}"
        ));
    }
    let raw = String::from_utf8_lossy(&response.body);
    parse_source_token(raw.as_ref(), &source.format, false)
}

/// Parses an RFC3339 timestamp (`Z` or `±HH:MM`, optional fractional
/// seconds) into Unix seconds.
pub fn parse_rfc3339_unix(input: &str) -> Result<i64, String> {
    let bytes = input.as_bytes();
    let invalid = || "invalid RFC3339 timestamp".to_string();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return Err(invalid());
    }
    let digits = |start: usize, len: usize| -> Result<i64, String> {
        let mut value = 0_i64;
        for byte in &bytes[start..start + len] {
            if !byte.is_ascii_digit() {
                return Err(invalid());
            }
            value = value * 10 + i64::from(*byte - b'0');
        }
        Ok(value)
    };
    let year = digits(0, 4)?;
    let month = digits(5, 2)?;
    let day = digits(8, 2)?;
    let hour = digits(11, 2)?;
    let minute = digits(14, 2)?;
    let second = digits(17, 2)?;
    let mut index = 19;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let fraction_start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == fraction_start {
            return Err(invalid());
        }
    }
    let offset_seconds = match bytes.get(index) {
        Some(b'Z') => {
            index += 1;
            0_i64
        }
        Some(sign @ (b'+' | b'-')) => {
            if bytes.len() != index + 6 || bytes[index + 3] != b':' {
                return Err(invalid());
            }
            let offset_hour = digits(index + 1, 2)?;
            let offset_minute = digits(index + 4, 2)?;
            if offset_hour > 23 || offset_minute > 59 {
                return Err(invalid());
            }
            let seconds = offset_hour * 3600 + offset_minute * 60;
            index += 6;
            if *sign == b'+' { seconds } else { -seconds }
        }
        _ => return Err(invalid()),
    };
    if index != bytes.len() || !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59
    {
        return Err(invalid());
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return Err(invalid()),
    };
    if !(1..=max_day).contains(&day) {
        return Err(invalid());
    }
    let adjusted_year = if month <= 2 { year - 1 } else { year };
    let era = if adjusted_year >= 0 {
        adjusted_year
    } else {
        adjusted_year - 399
    } / 400;
    let year_of_era = adjusted_year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    Ok(days * 86_400 + hour * 3600 + minute * 60 + second - offset_seconds)
}

fn executable_timeout(exec: &ExecutableSource) -> Result<Duration, String> {
    if exec.command.trim().is_empty() {
        return Err(
            "oauth2/google/externalaccount: missing `command` field — executable command must be provided"
                .to_string(),
        );
    }
    let timeout_millis = if exec.timeout_millis == 0 {
        30_000
    } else {
        exec.timeout_millis
    };
    if !(5_000..=120_000).contains(&timeout_millis) {
        return Err(
            "oauth2/google/externalaccount: invalid `timeout_millis` field — executable timeout must be between 5 and 120 seconds"
                .to_string(),
        );
    }
    Ok(Duration::from_millis(timeout_millis as u64))
}

fn impersonated_email(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("https://iamcredentials.")?;
    let marker = "/v1/projects/-/serviceAccounts/";
    let marker_index = rest.find(marker)?;
    if marker_index == 0 {
        return None;
    }
    let after_marker = &rest[marker_index + marker.len()..];
    let suffix = ":generateAccessToken";
    let suffix_index = after_marker.find(suffix)?;
    let email = &after_marker[..suffix_index];
    email.contains('@').then_some(email)
}

fn read_pipe<R: Read + Send + 'static>(pipe: Option<R>) -> Vec<u8> {
    let mut bytes = Vec::new();
    if let Some(mut pipe) = pipe {
        let _ = pipe.read_to_end(&mut bytes);
    }
    bytes
}

fn read_executable_cache(exec: &ExecutableSource, now: i64) -> Result<Option<String>, String> {
    if exec.output_file.is_empty() {
        return Ok(None);
    }
    let Ok(file) = std::fs::File::open(&exec.output_file) else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    if file
        .take(ADC_METADATA_BODY_CAP as u64)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.is_empty()
    {
        return Ok(None);
    }
    let raw = String::from_utf8_lossy(&bytes);
    match parse_executable_response_inner(&raw, "output file", true, now) {
        Ok(token) => Ok(Some(token.access_token)),
        Err(error) if error.non_cacheable => Ok(None),
        Err(error) => Err(error.message),
    }
}

/// Runs an executable credential source with external-account context,
/// returning its subject token. Sets `GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE`,
/// `GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE`, and
/// `GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE=0`; when the impersonation URL
/// identifies a service account, also sets
/// `GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL`.
pub fn exec_source_token_with_context(
    exec: &ExecutableSource,
    now: i64,
    audience: &str,
    subject_token_type: &str,
    service_account_impersonation_url: &str,
) -> Result<String, String> {
    let timeout = executable_timeout(exec)?;
    if let Some(token) = read_executable_cache(exec, now)? {
        return Ok(token);
    }
    if std::env::var("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES")
        .ok()
        .as_deref()
        != Some("1")
    {
        return Err(
            "oauth2/google/externalaccount: executables need to be explicitly allowed (set GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES to '1') to run"
                .to_string(),
        );
    }
    let mut parts = exec.command.split_whitespace();
    let program = parts.next().ok_or_else(|| {
        "oauth2/google/externalaccount: missing `command` field — executable command must be provided"
            .to_string()
    })?;
    let mut command = Command::new(program);
    command.args(parts);
    command
        .env("GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE", audience)
        .env("GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE", subject_token_type)
        .env("GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE", "0");
    if let Some(email) = impersonated_email(service_account_impersonation_url) {
        command.env("GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL", email);
    }
    if !exec.output_file.is_empty() {
        command.env("GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE", &exec.output_file);
    }
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| {
            format!("oauth2/google/externalaccount: executable command failed: {err}")
        })?;
    let stdout_reader = std::thread::spawn({
        let pipe = child.stdout.take();
        move || read_pipe(pipe)
    });
    let stderr_reader = std::thread::spawn({
        let pipe = child.stderr.take();
        move || read_pipe(pipe)
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = stdout_reader.join();
                    let _ = stderr_reader.join();
                    return Err(
                        "oauth2/google/externalaccount: executable command failed: context deadline exceeded"
                            .to_string(),
                    );
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = stdout_reader.join();
                let _ = stderr_reader.join();
                return Err(format!(
                    "oauth2/google/externalaccount: executable command failed: {err}"
                ));
            }
        }
    };
    let stdout = stdout_reader.join().unwrap_or_default();
    let stderr = stderr_reader.join().unwrap_or_default();
    if !status.success() {
        let code = status.code().unwrap_or(-1);
        return Err(format!(
            "oauth2/google/externalaccount: executable command failed with exit code {code}"
        ));
    }
    let stdout_text = String::from_utf8_lossy(&stdout);
    let stderr_text = String::from_utf8_lossy(&stderr);
    let trimmed_stdout = stdout_text.trim();
    let output = if trimmed_stdout.is_empty() {
        stderr_text.trim()
    } else {
        trimmed_stdout
    };
    let token =
        parse_executable_response_inner(output, "response", !exec.output_file.is_empty(), now)
            .map_err(|error| error.message)?;
    Ok(token.access_token)
}

/// Compatibility wrapper that runs an executable credential source without
/// external-account context. Callers that have external-account fields should
/// use [`exec_source_token_with_context`] so the audience, subject token type,
/// and impersonated email are provided to the executable.
pub fn exec_source_token(
    exec: &ExecutableSource,
    _format: &SourceFormat,
    now: i64,
) -> Result<String, String> {
    exec_source_token_with_context(exec, now, "", "", "")
}

struct ExecParseError {
    message: String,
    non_cacheable: bool,
}

impl ExecParseError {
    fn cacheable(message: String) -> Self {
        Self {
            message,
            non_cacheable: false,
        }
    }

    fn non_cacheable(message: &str) -> Self {
        Self {
            message: message.to_string(),
            non_cacheable: true,
        }
    }
}

fn missing_executable_field(source: &str, field: &str) -> String {
    format!("oauth2/google/externalaccount: {source} missing `\"{field}\"` field")
}

fn parse_executable_response_inner(
    raw: &str,
    source: &str,
    require_expiration: bool,
    now: i64,
) -> Result<GoogleAccessToken, ExecParseError> {
    let value: Value = serde_json::from_str(raw).map_err(|err| {
        ExecParseError::cacheable(format!(
            "oauth2/google/externalaccount: unable to parse response: {err}"
        ))
    })?;
    let Some(object) = value.as_object() else {
        return Err(ExecParseError::cacheable(
            "oauth2/google/externalaccount: unable to parse response: expected a JSON object"
                .to_string(),
        ));
    };
    let string_field = |name: &str| -> Result<String, ExecParseError> {
        match object.get(name) {
            None | Some(Value::Null) => Ok(String::new()),
            Some(Value::String(text)) => Ok(text.clone()),
            Some(_) => Err(ExecParseError::cacheable(format!(
                "oauth2/google/externalaccount: unable to parse response: invalid `{name}` field"
            ))),
        }
    };
    let version = match object.get("version") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(|| {
            ExecParseError::cacheable(
                "oauth2/google/externalaccount: unable to parse response: invalid `version` field"
                    .to_string(),
            )
        })?,
        Some(_) => {
            return Err(ExecParseError::cacheable(
                "oauth2/google/externalaccount: unable to parse response: invalid `version` field"
                    .to_string(),
            ));
        }
    };
    if version == 0 {
        return Err(ExecParseError::cacheable(missing_executable_field(
            source, "version",
        )));
    }
    let success = match object.get("success") {
        None | Some(Value::Null) => {
            return Err(ExecParseError::cacheable(missing_executable_field(
                source, "success",
            )));
        }
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(ExecParseError::cacheable(
                "oauth2/google/externalaccount: unable to parse response: invalid `success` field"
                    .to_string(),
            ));
        }
    };
    if !success {
        let error_field = string_field("error")?;
        let code_field = string_field("code")?;
        let message = string_field("message")?;
        let code = if code_field.is_empty() {
            error_field
        } else {
            code_field
        };
        if code.is_empty() || message.is_empty() {
            return Err(ExecParseError::non_cacheable(
                "oauth2/google/externalaccount: response must include `error` and `message` fields when unsuccessful",
            ));
        }
        return Err(ExecParseError {
            message: format!(
                "oauth2/google/externalaccount: response contains unsuccessful response: ({code}) {message}"
            ),
            non_cacheable: true,
        });
    }
    if !(0..=1).contains(&version) {
        return Err(ExecParseError::cacheable(format!(
            "oauth2/google/externalaccount: {source} contains unsupported version: {version}"
        )));
    }
    let expiration_time = match object.get("expiration_time") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number.as_i64().ok_or_else(|| {
            ExecParseError::cacheable(
                "oauth2/google/externalaccount: unable to parse response: invalid `expiration_time` field"
                    .to_string(),
            )
        })?,
        Some(Value::String(text)) => parse_rfc3339_unix(text).map_err(|err| {
            ExecParseError::cacheable(format!(
                "oauth2/google/externalaccount: unable to parse response: {err}"
            ))
        })?,
        Some(_) => {
            return Err(ExecParseError::cacheable(
                "oauth2/google/externalaccount: unable to parse response: invalid `expiration_time` field"
                    .to_string(),
            ));
        }
    };
    if require_expiration && expiration_time == 0 {
        return Err(ExecParseError::cacheable(missing_executable_field(
            source,
            "expiration_time",
        )));
    }
    let token_type = string_field("token_type")?;
    if token_type.is_empty() {
        return Err(ExecParseError::cacheable(missing_executable_field(
            source,
            "token_type",
        )));
    }
    if expiration_time != 0 && expiration_time < now {
        return Err(ExecParseError::non_cacheable(
            "oauth2/google/externalaccount: the token returned by the executable is expired",
        ));
    }
    let id_token = string_field("id_token")?;
    let saml_response = string_field("saml_response")?;
    let token_value = match token_type.as_str() {
        "urn:ietf:params:oauth:token-type:jwt" | "urn:ietf:params:oauth:token-type:id_token" => {
            if id_token.is_empty() {
                return Err(ExecParseError::cacheable(missing_executable_field(
                    source, "id_token",
                )));
            }
            id_token.clone()
        }
        "urn:ietf:params:oauth:token-type:saml2" => {
            if saml_response.is_empty() {
                return Err(ExecParseError::cacheable(missing_executable_field(
                    source,
                    "saml_response",
                )));
            }
            saml_response.clone()
        }
        _ => {
            return Err(ExecParseError::cacheable(format!(
                "oauth2/google/externalaccount: {source} contains unsupported token type"
            )));
        }
    };
    let expires_in = if expiration_time > 0 {
        expiration_time.saturating_sub(now)
    } else {
        0
    };
    Ok(GoogleAccessToken {
        access_token: token_value,
        token_type,
        refresh_token: String::new(),
        expires_in,
        expires_at: expiration_time,
        id_token,
        saml_response,
        scope: String::new(),
        extras: Vec::new(),
    })
}

/// Parses an executable credential-source response into a token.
pub fn parse_executable_response(
    raw: &str,
    output_file: Option<&str>,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    let (source, require_expiration) = match output_file {
        Some(path) if !path.is_empty() => ("output file", true),
        _ => ("response", false),
    };
    parse_executable_response_inner(raw, source, require_expiration, now)
        .map_err(|error| error.message)
}

fn encode_form_pairs(pairs: &[(String, String)]) -> Vec<u8> {
    let mut sorted: Vec<&(String, String)> = pairs.iter().collect();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    let mut encoded = String::new();
    for (index, (key, value)) in sorted.iter().enumerate() {
        if index > 0 {
            encoded.push('&');
        }
        encoded.push_str(&query_escape(key));
        encoded.push('=');
        encoded.push_str(&query_escape(value));
    }
    encoded.into_bytes()
}

#[derive(Clone, Copy)]
enum StsExpiry {
    Exchange,
    Refresh,
}

fn sts_post_form(
    pairs: &[(String, String)],
    token_url: &str,
    mut headers: Vec<(String, String)>,
    expiry: StsExpiry,
    now: i64,
    http: &dyn GoogleHttp,
) -> Result<GoogleAccessToken, String> {
    let body = encode_form_pairs(pairs);
    headers.push(("Content-Length".to_string(), body.len().to_string()));
    let request = HttpRequest {
        method: "POST",
        url: token_url.to_string(),
        headers,
        body: Some(body),
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http.send(&request).map_err(|err| {
        format!("oauth2/google: invalid response from Secure Token Server: {err}")
    })?;
    if response.body.len() > ADC_METADATA_BODY_CAP {
        return Err(format!(
            "oauth2/google: invalid response from Secure Token Server: HTTP response body exceeded {ADC_METADATA_BODY_CAP} bytes"
        ));
    }
    if !(200..=299).contains(&response.status) {
        let status = response.status;
        let body = String::from_utf8_lossy(&response.body);
        return Err(format!("oauth2/google: status code {status}: {body}"));
    }
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct RawStsResponse {
        access_token: String,
        expires_in: i64,
        token_type: String,
        refresh_token: String,
        id_token: String,
        scope: String,
    }
    let parsed: RawStsResponse = serde_json::from_slice(&response.body).map_err(|err| {
        format!("oauth2/google: failed to unmarshal response body from Secure Token Server: {err}")
    })?;
    match expiry {
        StsExpiry::Exchange if parsed.expires_in <= 0 => {
            return Err(
                "oauth2/google/externalaccount: got invalid expiry from security token service"
                    .to_string(),
            );
        }
        StsExpiry::Refresh if parsed.expires_in < 0 => {
            return Err(
                "oauth2/google: got invalid expiry from security token service".to_string(),
            );
        }
        _ => {}
    }
    Ok(GoogleAccessToken {
        access_token: parsed.access_token,
        token_type: parsed.token_type,
        refresh_token: parsed.refresh_token,
        expires_in: parsed.expires_in,
        expires_at: now.saturating_add(parsed.expires_in),
        id_token: parsed.id_token,
        saml_response: String::new(),
        scope: parsed.scope,
        extras: Vec::new(),
    })
}

/// Performs an RFC8693 token exchange against a Secure Token Server.
pub fn sts_exchange(
    form: &[(String, String)],
    token_url: &str,
    http: &dyn GoogleHttp,
) -> Result<GoogleAccessToken, String> {
    sts_post_form(
        form,
        token_url,
        vec![(
            "Content-Type".to_string(),
            "application/x-www-form-urlencoded".to_string(),
        )],
        StsExpiry::Exchange,
        unix_now_secs(),
        http,
    )
}

/// Refreshes an external-account-authorized-user token at the STS
/// endpoint; style 1 uses Basic auth and other styles put the client
/// credentials in the form body.
pub fn sts_refresh(
    refresh_token: &str,
    client_id: &str,
    client_secret: &str,
    token_url: &str,
    style: i64,
    http: &dyn GoogleHttp,
) -> Result<GoogleAccessToken, String> {
    sts_refresh_at(
        refresh_token,
        client_id,
        client_secret,
        token_url,
        style,
        unix_now_secs(),
        http,
    )
}

fn sts_refresh_at(
    refresh_token: &str,
    client_id: &str,
    client_secret: &str,
    token_url: &str,
    style: i64,
    now: i64,
    http: &dyn GoogleHttp,
) -> Result<GoogleAccessToken, String> {
    let mut pairs = vec![
        ("grant_type".to_string(), "refresh_token".to_string()),
        ("refresh_token".to_string(), refresh_token.to_string()),
    ];
    let mut headers = vec![(
        "Content-Type".to_string(),
        "application/x-www-form-urlencoded".to_string(),
    )];
    if !client_id.is_empty() && !client_secret.is_empty() {
        if style == 1 {
            use base64::Engine as _;
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("{client_id}:{client_secret}"));
            headers.push(("Authorization".to_string(), format!("Basic {encoded}")));
        } else {
            pairs.push(("client_id".to_string(), client_id.to_string()));
            pairs.push(("client_secret".to_string(), client_secret.to_string()));
        }
    }
    sts_post_form(&pairs, token_url, headers, StsExpiry::Refresh, now, http)
}

fn credential_source_type(cred: &ExternalAccountFields) -> &'static str {
    let source = &cred.credential_source;
    if cred.aws_credential_source.is_some() || is_aws_environment_id(&source.environment_id) {
        "aws"
    } else if !source.file.is_empty() {
        "file"
    } else if !source.url.is_empty() {
        "url"
    } else if source.executable.is_some() {
        "executable"
    } else {
        "unknown"
    }
}

fn external_account_metrics_header(cred: &ExternalAccountFields) -> String {
    format!(
        "gl-go/unknown auth/unknown google-byoid-sdk source/{} sa-impersonation/{} config-lifetime/{}",
        credential_source_type(cred),
        !cred.service_account_impersonation_url.is_empty(),
        cred.service_account_impersonation.token_lifetime_seconds != 0
    )
}

/// Exchanges a subject token for a Google access token via STS.
pub fn external_account_exchange(
    cred: &ExternalAccountFields,
    subject_token: &str,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<GoogleAccessToken, String> {
    let token_url = if cred.token_url.is_empty() {
        let universe_domain = if cred.universe_domain.is_empty() {
            "googleapis.com"
        } else {
            cred.universe_domain.as_str()
        };
        format!("https://sts.{universe_domain}/v1/token")
    } else {
        cred.token_url.clone()
    };
    let mut pairs = vec![
        ("audience".to_string(), cred.audience.clone()),
        (
            "grant_type".to_string(),
            "urn:ietf:params:oauth:grant-type:token-exchange".to_string(),
        ),
        (
            "requested_token_type".to_string(),
            "urn:ietf:params:oauth:token-type:access_token".to_string(),
        ),
        (
            "subject_token_type".to_string(),
            cred.subject_token_type.clone(),
        ),
        ("subject_token".to_string(), subject_token.to_string()),
        ("scope".to_string(), cred.scopes.join(" ")),
    ];
    if !cred.workforce_pool_user_project.is_empty() && cred.client_id.is_empty() {
        let options = serde_json::json!({
            "userProject": cred.workforce_pool_user_project.as_str(),
        })
        .to_string();
        pairs.push(("options".to_string(), options));
    }
    let mut headers = vec![
        (
            "Content-Type".to_string(),
            "application/x-www-form-urlencoded".to_string(),
        ),
        (
            "x-goog-api-client".to_string(),
            external_account_metrics_header(cred),
        ),
    ];
    if !cred.client_id.is_empty() && !cred.client_secret.is_empty() {
        use base64::Engine as _;
        let client_id = &cred.client_id;
        let client_secret = &cred.client_secret;
        let encoded = base64::engine::general_purpose::STANDARD
            .encode(format!("{client_id}:{client_secret}"));
        headers.push(("Authorization".to_string(), format!("Basic {encoded}")));
    }
    sts_post_form(&pairs, &token_url, headers, StsExpiry::Exchange, now, http)
}

/// Requests an impersonated service-account access token.
pub fn impersonate_access_token(
    url: &str,
    source_token: &str,
    lifetime: i64,
    delegates: &[String],
    scopes: &[String],
    http: &dyn GoogleHttp,
) -> Result<GoogleAccessToken, String> {
    let lifetime = if lifetime == 0 {
        "3600s".to_string()
    } else {
        format!("{lifetime}s")
    };
    let mut map = serde_json::Map::new();
    if !delegates.is_empty() {
        map.insert(
            "delegates".to_string(),
            Value::Array(delegates.iter().cloned().map(Value::String).collect()),
        );
    }
    map.insert("lifetime".to_string(), Value::String(lifetime));
    if !scopes.is_empty() {
        map.insert(
            "scope".to_string(),
            Value::Array(scopes.iter().cloned().map(Value::String).collect()),
        );
    }
    let body = serde_json::to_vec(&Value::Object(map))
        .map_err(|err| format!("oauth2/google: unable to marshal request: {err}"))?;
    let request = HttpRequest {
        method: "POST",
        url: url.to_string(),
        headers: vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            (
                "Authorization".to_string(),
                format!("Bearer {source_token}"),
            ),
        ],
        body: Some(body),
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    };
    let response = http.send(&request).map_err(|err| {
        if err.contains("response body") {
            format!("oauth2/google: unable to read body: {err}")
        } else {
            format!("oauth2/google: unable to generate access token: {err}")
        }
    })?;
    if response.body.len() > ADC_METADATA_BODY_CAP {
        return Err(format!(
            "oauth2/google: unable to read body: HTTP response body exceeded {ADC_METADATA_BODY_CAP} bytes"
        ));
    }
    if !(200..=299).contains(&response.status) {
        let status = response.status;
        let body = String::from_utf8_lossy(&response.body);
        return Err(format!("oauth2/google: status code {status}: {body}"));
    }
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct RawImpersonateResponse {
        #[serde(rename = "accessToken")]
        access_token: String,
        #[serde(rename = "expireTime")]
        expire_time: String,
    }
    let parsed: RawImpersonateResponse = serde_json::from_slice(&response.body)
        .map_err(|err| format!("oauth2/google: unable to parse response: {err}"))?;
    let expires_at = parse_rfc3339_unix(&parsed.expire_time)
        .map_err(|err| format!("oauth2/google: unable to parse expiry: {err}"))?;
    Ok(GoogleAccessToken {
        access_token: parsed.access_token,
        token_type: "Bearer".to_string(),
        refresh_token: String::new(),
        expires_in: 0,
        expires_at,
        id_token: String::new(),
        saml_response: String::new(),
        scope: String::new(),
        extras: Vec::new(),
    })
}

/// Fetches the external-account subject token from the configured
/// credential source.
pub fn external_account_source_token(
    cred: &ExternalAccountFields,
    http: &dyn GoogleHttp,
) -> Result<String, String> {
    external_account_source_token_at(cred, http, unix_now_secs())
}

fn external_account_source_token_at(
    cred: &ExternalAccountFields,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<String, String> {
    external_account_validate(cred)?;
    if let Some(aws) = &cred.aws_credential_source {
        return aws_subject_token(aws, &cred.audience, http, now);
    }
    let source = &cred.credential_source;
    if !source.file.is_empty() {
        return file_source_token(source);
    }
    if !source.url.is_empty() {
        return url_source_token(source, http);
    }
    if let Some(exec) = &source.executable {
        return exec_source_token_with_context(
            exec,
            now,
            &cred.audience,
            &cred.subject_token_type,
            &cred.service_account_impersonation_url,
        );
    }
    Err("oauth2/google/externalaccount: unable to parse credential source".to_string())
}

#[derive(Serialize)]
struct AwsSubjectTokenRequest {
    url: String,
    method: &'static str,
    headers: Vec<AwsSubjectTokenHeader>,
}

#[derive(Serialize)]
struct AwsSubjectTokenHeader {
    key: String,
    value: String,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawAwsSecurityCredentials {
    #[serde(rename = "AccessKeyId", alias = "AccessKeyID")]
    access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    secret_access_key: String,
    #[serde(rename = "Token", alias = "SessionToken")]
    token: String,
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn parse_aws_environment_version(environment_id: &str) -> Option<i64> {
    environment_id
        .strip_prefix("aws")
        .filter(|suffix| !suffix.is_empty())
        .and_then(|suffix| suffix.parse::<i64>().ok())
}

fn is_aws_environment_id(environment_id: &str) -> bool {
    parse_aws_environment_version(environment_id).is_some()
}

fn validate_aws_environment_id(environment_id: &str) -> Result<(), String> {
    match parse_aws_environment_version(environment_id) {
        Some(1) => Ok(()),
        Some(version) => Err(format!(
            "oauth2/google/externalaccount: aws version '{version}' is not supported in the current build"
        )),
        None => Err("oauth2/google/externalaccount: unable to parse credential source".to_string()),
    }
}

fn aws_metadata_base() -> String {
    env_non_empty("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or_else(|| "http://169.254.169.254".to_string())
}

fn aws_metadata_request(
    method: &'static str,
    url: String,
    headers: Vec<(String, String)>,
) -> HttpRequest {
    HttpRequest {
        method,
        url,
        headers,
        body: None,
        timeout: Duration::from_secs(PRODUCTION_HTTP_TIMEOUT_SECS),
        max_body: ADC_METADATA_BODY_CAP,
    }
}

fn aws_metadata_hosts(source: &AwsCredentialSource) -> Vec<String> {
    let mut hosts = vec![crate::sigv4::host_from_url(&aws_metadata_base())];
    if !source.imdsv2_session_token_url.is_empty() {
        let host = crate::sigv4::host_from_url(&source.imdsv2_session_token_url);
        if !host.is_empty() {
            hosts.push(host);
        }
    }
    hosts
}

fn aws_metadata_headers(
    url: &str,
    token: Option<&str>,
    allowed_hosts: &[String],
) -> Vec<(String, String)> {
    let Some(token) = token.filter(|token| !token.is_empty()) else {
        return Vec::new();
    };
    let host = crate::sigv4::host_from_url(url);
    if allowed_hosts
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(&host))
    {
        vec![("X-aws-ec2-metadata-token".to_string(), token.to_string())]
    } else {
        Vec::new()
    }
}

fn aws_imds_v2_session_token(url: &str, http: &dyn GoogleHttp) -> Result<String, String> {
    let request = aws_metadata_request(
        "PUT",
        url.to_string(),
        vec![(
            "X-aws-ec2-metadata-token-ttl-seconds".to_string(),
            "300".to_string(),
        )],
    );
    let response = http.send(&request)?;
    if response.status != 200 {
        return Err(format!(
            "oauth2/google/externalaccount: unable to retrieve AWS session token - {}",
            String::from_utf8_lossy(&response.body)
        ));
    }
    Ok(String::from_utf8_lossy(&response.body).into_owned())
}

fn can_retrieve_region_from_environment() -> bool {
    env_non_empty("AWS_REGION").is_some() || env_non_empty("AWS_DEFAULT_REGION").is_some()
}

fn can_retrieve_security_credentials_from_environment() -> bool {
    env_non_empty("AWS_ACCESS_KEY_ID").is_some() && env_non_empty("AWS_SECRET_ACCESS_KEY").is_some()
}

fn resolve_aws_region(
    source: &AwsCredentialSource,
    http: &dyn GoogleHttp,
    imds_token: Option<&str>,
    allowed_hosts: &[String],
) -> Result<String, String> {
    let env_region = env_non_empty("AWS_REGION");
    let env_default = env_non_empty("AWS_DEFAULT_REGION");
    if env_region.is_some() || env_default.is_some() {
        return Ok(env_region.or(env_default).unwrap_or_default());
    }
    if source.region_url.is_empty() {
        return Err("oauth2/google/externalaccount: unable to determine AWS region".to_string());
    }
    let headers = aws_metadata_headers(&source.region_url, imds_token, allowed_hosts);
    let request = aws_metadata_request("GET", source.region_url.clone(), headers);
    let response = http.send(&request)?;
    if response.status != 200 {
        return Err(format!(
            "oauth2/google/externalaccount: unable to retrieve AWS region - {}",
            String::from_utf8_lossy(&response.body)
        ));
    }
    let mut body: &[u8] = &response.body;
    while matches!(body.last(), Some(b'\n' | b'\r')) {
        body = &body[..body.len() - 1];
    }
    let end = if body.len() > 1 { body.len() - 1 } else { 0 };
    Ok(String::from_utf8_lossy(&body[..end]).into_owned())
}

fn resolve_aws_credentials(
    source: &AwsCredentialSource,
    http: &dyn GoogleHttp,
    imds_token: Option<&str>,
    allowed_hosts: &[String],
) -> Result<SigV4Credentials, String> {
    if let (Some(access_key_id), Some(secret_access_key)) = (
        env_non_empty("AWS_ACCESS_KEY_ID"),
        env_non_empty("AWS_SECRET_ACCESS_KEY"),
    ) {
        return Ok(SigV4Credentials {
            access_key_id,
            secret_access_key,
            session_token: env_non_empty("AWS_SESSION_TOKEN"),
        });
    }

    let role_endpoint = if !source.url.is_empty() {
        source.url.clone()
    } else if let Some(base) = env_non_empty("AWS_EC2_METADATA_SERVICE_ENDPOINT") {
        format!(
            "{}/latest/meta-data/iam/security-credentials/",
            base.trim_end_matches('/')
        )
    } else {
        return Err(
            "oauth2/google/externalaccount: unable to determine the AWS metadata server security credentials endpoint"
                .to_string(),
        );
    };

    let role_headers = aws_metadata_headers(&role_endpoint, imds_token, allowed_hosts);
    let role_request = aws_metadata_request("GET", role_endpoint.clone(), role_headers);
    let role_response = http.send(&role_request)?;
    if role_response.status != 200 {
        return Err(format!(
            "oauth2/google/externalaccount: unable to retrieve AWS role name - {}",
            String::from_utf8_lossy(&role_response.body)
        ));
    }
    let role = String::from_utf8_lossy(&role_response.body).into_owned();

    let credentials_url = format!("{}/{}", role_endpoint.trim_end_matches('/'), role);
    let credentials_headers = aws_metadata_headers(&credentials_url, imds_token, allowed_hosts);
    let credentials_request = aws_metadata_request("GET", credentials_url, credentials_headers);
    let credentials_response = http.send(&credentials_request)?;
    if credentials_response.status != 200 {
        return Err(format!(
            "oauth2/google/externalaccount: unable to retrieve AWS security credentials - {}",
            String::from_utf8_lossy(&credentials_response.body)
        ));
    }
    let parsed: RawAwsSecurityCredentials = serde_json::from_slice(&credentials_response.body)
        .map_err(|err| {
            format!(
                "oauth2/google/externalaccount: unable to parse AWS security credentials: {err}"
            )
        })?;
    if parsed.access_key_id.is_empty() {
        return Err("oauth2/google/externalaccount: missing AccessKeyId credential".to_string());
    }
    if parsed.secret_access_key.is_empty() {
        return Err(
            "oauth2/google/externalaccount: missing SecretAccessKey credential".to_string(),
        );
    }
    Ok(SigV4Credentials {
        access_key_id: parsed.access_key_id,
        secret_access_key: parsed.secret_access_key,
        session_token: (!parsed.token.is_empty()).then_some(parsed.token),
    })
}

pub fn aws_region_and_credentials(
    source: &AwsCredentialSource,
    http: &dyn GoogleHttp,
) -> Result<(String, SigV4Credentials), String> {
    validate_aws_environment_id(&source.environment_id)?;
    let should_use_metadata = !can_retrieve_region_from_environment()
        || !can_retrieve_security_credentials_from_environment();
    let allowed_hosts = aws_metadata_hosts(source);
    let imds_token = if should_use_metadata && !source.imdsv2_session_token_url.is_empty() {
        let token = aws_imds_v2_session_token(&source.imdsv2_session_token_url, http)?;
        (!token.is_empty()).then_some(token)
    } else {
        None
    };
    let credentials = resolve_aws_credentials(source, http, imds_token.as_deref(), &allowed_hosts)?;
    let region = resolve_aws_region(source, http, imds_token.as_deref(), &allowed_hosts)?;
    Ok((region, credentials))
}

pub fn aws_subject_token(
    source: &AwsCredentialSource,
    audience: &str,
    http: &dyn GoogleHttp,
    now: i64,
) -> Result<String, String> {
    let (region, credentials) = aws_region_and_credentials(source, http)?;
    let template = if source.regional_cred_verification_url.is_empty() {
        "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
    } else {
        source.regional_cred_verification_url.as_str()
    };
    let url = template.replacen("{region}", &region, 1);
    let mut request_headers: Vec<(String, String)> = Vec::new();
    if !audience.is_empty() {
        request_headers.push((
            "X-Goog-Cloud-Target-Resource".to_string(),
            audience.to_string(),
        ));
    }
    let amz_date = crate::sigv4::format_amz_date(now);
    let host = crate::sigv4::host_from_url(&url);
    let service = host.split('.').next().unwrap_or_default().to_string();
    let input = crate::sigv4::SigV4SignInput {
        method: "POST",
        url: &url,
        headers: &request_headers,
        body: &[],
        region: &region,
        service: &service,
        amz_date: &amz_date,
        credentials: &credentials,
    };
    let signed = crate::sigv4::sign_headers(&input);
    let mut headers = request_headers;
    for (name, value) in signed {
        if let Some(existing) = headers
            .iter_mut()
            .find(|(key, _)| key.eq_ignore_ascii_case(&name))
        {
            *existing = (name, value);
        } else {
            headers.push((name, value));
        }
    }
    headers.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    let request = AwsSubjectTokenRequest {
        url,
        method: "POST",
        headers: headers
            .into_iter()
            .map(|(key, value)| AwsSubjectTokenHeader { key, value })
            .collect(),
    };
    let serialized = serde_json::to_string(&request).map_err(|err| {
        format!("oauth2/google/externalaccount: unable to marshal AWS request: {err}")
    })?;
    Ok(crate::sigv4::go_query_escape(&serialized))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn temp_home(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "crush-sup-google-adc-{}-{tag}-{n}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    fn write_well_known(home: &Path, contents: &str) {
        let path = PathBuf::from(adc_well_known_path(home.to_str().expect("utf8 home")));
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create well-known dir");
        }
        fs::write(path, contents).expect("write well-known file");
    }

    struct ScriptedHttp {
        requests: Mutex<Vec<HttpRequest>>,
        replies: Mutex<VecDeque<Result<HttpResponse, String>>>,
    }

    impl ScriptedHttp {
        fn new(replies: Vec<Result<HttpResponse, String>>) -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
                replies: Mutex::new(replies.into()),
            }
        }

        fn take_requests(&self) -> Vec<HttpRequest> {
            std::mem::take(&mut *self.requests.lock().unwrap())
        }
    }

    impl GoogleHttp for ScriptedHttp {
        fn send(&self, req: &HttpRequest) -> Result<HttpResponse, String> {
            self.requests.lock().unwrap().push(HttpRequest {
                method: req.method,
                url: req.url.clone(),
                headers: req.headers.clone(),
                body: req.body.clone(),
                timeout: req.timeout,
                max_body: req.max_body,
            });
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err("no scripted response".to_string()))
        }
    }

    #[test]
    fn run_http_blocking_runs_closure() {
        let value = run_http_blocking(|| 41 + 1);
        assert_eq!(value, 42);
    }

    #[test]
    fn parse_each_credential_type() {
        let sa = parse_google_credentials(
            r#"{
                "type":"service_account",
                "client_email":"sa@proj.iam.gserviceaccount.com",
                "private_key":"-----BEGIN PRIVATE KEY-----\nABC\n-----END PRIVATE KEY-----\n",
                "private_key_id":"kid-1",
                "auth_uri":"https://accounts.google.com/o/oauth2/auth",
                "token_uri":"https://oauth2.googleapis.com/token",
                "project_id":"proj-1",
                "quota_project_id":"quota-1",
                "universe_domain":"example.googleapis.com",
                "unknown_future_field":{"x":1}
            }"#,
        )
        .expect("service account");
        match &sa {
            GoogleCredentials::ServiceAccount(f) => {
                assert_eq!(f.client_email, "sa@proj.iam.gserviceaccount.com");
                assert_eq!(f.private_key_id, "kid-1");
                assert!(f.private_key.contains("BEGIN PRIVATE KEY"));
                assert_eq!(f.token_uri, "https://oauth2.googleapis.com/token");
                assert_eq!(f.project_id, "proj-1");
                assert_eq!(f.quota_project_id, "quota-1");
                assert_eq!(f.universe_domain, "example.googleapis.com");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(sa.credential_type(), "service_account");
        assert_eq!(sa.sa_project(), "proj-1");
        assert_eq!(sa.quota_project_id(), "quota-1");

        let sa_default =
            parse_google_credentials(r#"{"type":"service_account"}"#).expect("minimal sa");
        match &sa_default {
            GoogleCredentials::ServiceAccount(f) => {
                assert_eq!(f.universe_domain, "googleapis.com");
            }
            other => panic!("unexpected {other:?}"),
        }

        let gdch = parse_google_credentials(
            r#"{
                "type":"gdch_service_account",
                "client_email":"gdch@example.com",
                "private_key":"GDCHKEY",
                "private_key_id":"kid-2",
                "token_uri":"https://gdch.example/token",
                "project_id":"gdch-proj",
                "universe_domain":"gdch.example"
            }"#,
        )
        .expect("gdch");
        match &gdch {
            GoogleCredentials::GdchServiceAccount(f) => {
                assert_eq!(f.client_email, "gdch@example.com");
                assert_eq!(f.private_key, "GDCHKEY");
                assert_eq!(f.token_uri, "https://gdch.example/token");
                assert_eq!(f.project_id, "gdch-proj");
                assert_eq!(f.universe_domain, "gdch.example");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(gdch.credential_type(), "gdch_service_account");
        assert_eq!(gdch.sa_project(), "gdch-proj");

        let user = parse_google_credentials(
            r#"{
                "type":"authorized_user",
                "client_id":"cid",
                "client_secret":"csecret",
                "refresh_token":"rtoken",
                "token_uri":"https://oauth2.googleapis.com/token",
                "quota_project_id":"user-quota"
            }"#,
        )
        .expect("authorized user");
        match &user {
            GoogleCredentials::AuthorizedUser(f) => {
                assert_eq!(f.client_id, "cid");
                assert_eq!(f.client_secret, "csecret");
                assert_eq!(f.refresh_token, "rtoken");
                assert_eq!(f.token_url, "https://oauth2.googleapis.com/token");
                assert_eq!(f.quota_project_id, "user-quota");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(user.credential_type(), "authorized_user");
        assert_eq!(user.sa_project(), "user-quota");
        assert_eq!(user.quota_project_id(), "user-quota");

        let ext = parse_google_credentials(
            r#"{
                "type":"external_account",
                "audience":"//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/x",
                "subject_token_type":"urn:ietf:params:oauth:token-type:jwt",
                "token_url":"https://sts.googleapis.com/v1/token",
                "token_info_url":"https://sts.googleapis.com/v1/introspect",
                "service_account_impersonation_url":"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@example.com:generateAccessToken",
                "service_account_impersonation":{"token_lifetime_seconds":1800,"delegates":["delegate-a"]},
                "client_id":"ext-client",
                "client_secret":"ext-secret",
                "quota_project_id":"ext-quota",
                "workforce_pool_user_project":"wp-project",
                "scopes":["https://www.googleapis.com/auth/cloud-platform"],
                "credential_source":{
                    "file":"/tmp/token.txt",
                    "environment_id":"",
                    "format":{"type":"json","subject_token_field_name":"access_token","headers":[{"key":"Metadata","value":"true"}]}
                }
            }"#,
        )
        .expect("external account");
        match &ext {
            GoogleCredentials::ExternalAccount(f) => {
                assert_eq!(
                    f.audience,
                    "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/x"
                );
                assert_eq!(f.subject_token_type, "urn:ietf:params:oauth:token-type:jwt");
                assert_eq!(f.token_url, "https://sts.googleapis.com/v1/token");
                assert_eq!(f.token_info_url, "https://sts.googleapis.com/v1/introspect");
                assert_eq!(f.universe_domain, "googleapis.com");
                assert!(
                    f.service_account_impersonation_url
                        .contains("generateAccessToken")
                );
                assert_eq!(f.client_id, "ext-client");
                assert_eq!(f.client_secret, "ext-secret");
                assert_eq!(f.quota_project_id, "ext-quota");
                assert_eq!(f.workforce_pool_user_project, "wp-project");
                assert_eq!(f.scopes, ["https://www.googleapis.com/auth/cloud-platform"]);
                assert_eq!(f.service_account_impersonation.token_lifetime_seconds, 1800);
                assert_eq!(f.service_account_impersonation.delegates, ["delegate-a"]);
                assert_eq!(f.credential_source.file, "/tmp/token.txt");
                assert_eq!(f.credential_source.url, "");
                assert!(f.credential_source.executable.is_none());
                assert_eq!(f.credential_source.format.r#type, "json");
                assert_eq!(
                    f.credential_source.format.subject_token_field_name,
                    "access_token"
                );
                assert_eq!(
                    f.credential_source.format.headers,
                    [("Metadata".to_string(), "true".to_string())]
                );
                assert!(f.aws_credential_source.is_none());
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(ext.credential_type(), "external_account");
        assert_eq!(ext.quota_project_id(), "ext-quota");
        assert_eq!(ext.sa_project(), "ext-quota");

        let ext_map = parse_google_credentials(
            r#"{
                "type":"external_account",
                "audience":"aud",
                "credential_source":{
                    "url":"https://sts.example/token",
                    "format":{"type":"text","headers":{"X-Token":"map-value"}},
                    "executable":{"command":"/bin/echo tok","timeout_millis":5000,"output_file":"/tmp/cache"}
                }
            }"#,
        )
        .expect("external account map headers");
        match &ext_map {
            GoogleCredentials::ExternalAccount(f) => {
                assert_eq!(f.credential_source.url, "https://sts.example/token");
                assert_eq!(f.credential_source.format.r#type, "text");
                assert_eq!(
                    f.credential_source.format.headers,
                    [("X-Token".to_string(), "map-value".to_string())]
                );
                let exec = f.credential_source.executable.as_ref().expect("executable");
                assert_eq!(exec.command, "/bin/echo tok");
                assert_eq!(exec.timeout_millis, 5000);
                assert_eq!(exec.output_file, "/tmp/cache");
                assert_eq!(f.service_account_impersonation.token_lifetime_seconds, 3600);
            }
            other => panic!("unexpected {other:?}"),
        }

        let ext_aws = parse_google_credentials(
            r#"{
                "type":"external_account",
                "audience":"aws-aud",
                "credential_source":{
                    "environment_id":"aws1",
                    "region_url":"http://169.254.169.254/latest/meta-data/placement/availability-zone",
                    "url":"http://169.254.169.254/latest/meta-data/iam/security-credentials/",
                    "regional_cred_verification_url":"https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
                    "imdsv2_session_token_url":"http://169.254.169.254/latest/api/token"
                }
            }"#,
        )
        .expect("aws external account");
        match &ext_aws {
            GoogleCredentials::ExternalAccount(f) => {
                assert_eq!(f.credential_source.environment_id, "aws1");
                let aws = f.aws_credential_source.as_ref().expect("aws source");
                assert_eq!(aws.environment_id, "aws1");
                assert_eq!(
                    aws.region_url,
                    "http://169.254.169.254/latest/meta-data/placement/availability-zone"
                );
                assert_eq!(
                    aws.url,
                    "http://169.254.169.254/latest/meta-data/iam/security-credentials/"
                );
                assert!(aws.regional_cred_verification_url.contains("{region}"));
                assert_eq!(
                    aws.imdsv2_session_token_url,
                    "http://169.254.169.254/latest/api/token"
                );
            }
            other => panic!("unexpected {other:?}"),
        }

        let eau = parse_google_credentials(
            r#"{
                "type":"external_account_authorized_user",
                "audience":"//iam.googleapis.com/locations/global/workforcePools/pool/providers/provider",
                "refresh_token":"eau-refresh",
                "token_url":"https://sts.googleapis.com/v1/oauthtoken",
                "token_info_url":"https://sts.googleapis.com/v1/introspect",
                "client_id":"eau-client",
                "client_secret":"eau-secret",
                "revoke_url":"https://sts.googleapis.com/v1/revoke",
                "quota_project_id":"eau-quota",
                "scopes":["https://www.googleapis.com/auth/cloud-platform"]
            }"#,
        )
        .expect("external account authorized user");
        match &eau {
            GoogleCredentials::ExternalAccountAuthorizedUser(f) => {
                assert_eq!(
                    f.audience,
                    "//iam.googleapis.com/locations/global/workforcePools/pool/providers/provider"
                );
                assert_eq!(f.refresh_token, "eau-refresh");
                assert_eq!(f.token_url, "https://sts.googleapis.com/v1/oauthtoken");
                assert_eq!(f.token_info_url, "https://sts.googleapis.com/v1/introspect");
                assert_eq!(f.client_id, "eau-client");
                assert_eq!(f.client_secret, "eau-secret");
                assert_eq!(f.revoke_url, "https://sts.googleapis.com/v1/revoke");
                assert_eq!(f.quota_project_id, "eau-quota");
                assert_eq!(f.scopes, ["https://www.googleapis.com/auth/cloud-platform"]);
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(eau.credential_type(), "external_account_authorized_user");
        assert_eq!(eau.sa_project(), "eau-quota");

        let imp = parse_google_credentials(
            r#"{
                "type":"impersonated_service_account",
                "service_account_impersonation_url":"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken",
                "delegates":["delegate-1"],
                "service_account_impersonation":{"token_lifetime_seconds":900},
                "source_credentials":{
                    "type":"service_account",
                    "client_email":"source@example.com",
                    "private_key":"SOURCEKEY",
                    "token_uri":"https://oauth2.googleapis.com/token",
                    "project_id":"source-proj"
                }
            }"#,
        )
        .expect("impersonated");
        match &imp {
            GoogleCredentials::ImpersonatedServiceAccount(f) => {
                assert!(
                    f.service_account_impersonation_url
                        .contains("target@example.com")
                );
                assert_eq!(f.token_lifetime_seconds, 900);
                assert_eq!(f.delegates, ["delegate-1"]);
                match f.source_credentials.as_ref() {
                    GoogleCredentials::ServiceAccount(src) => {
                        assert_eq!(src.client_email, "source@example.com");
                        assert_eq!(src.project_id, "source-proj");
                    }
                    other => panic!("unexpected source {other:?}"),
                }
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(imp.credential_type(), "impersonated_service_account");
        assert_eq!(imp.sa_project(), "source-proj");

        let imp_default = parse_google_credentials(
            r#"{
                "type":"impersonated_service_account",
                "service_account_impersonation_url":"https://impersonate.example",
                "source_credentials":{"type":"authorized_user","quota_project_id":"q"}
            }"#,
        )
        .expect("impersonated defaults");
        match &imp_default {
            GoogleCredentials::ImpersonatedServiceAccount(f) => {
                assert_eq!(f.token_lifetime_seconds, 3600);
                assert!(f.delegates.is_empty());
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn parse_rejects_unknown_and_missing_type() {
        assert_eq!(
            parse_google_credentials("{}"),
            Err("missing 'type' field in credentials".to_string())
        );
        assert_eq!(
            parse_google_credentials(r#"{"type":7}"#),
            Err("missing 'type' field in credentials".to_string())
        );
        assert_eq!(
            parse_google_credentials(r#"{"type":null}"#),
            Err("missing 'type' field in credentials".to_string())
        );
        assert_eq!(
            parse_google_credentials(r#"{"type":""}"#),
            Err("missing 'type' field in credentials".to_string())
        );
        assert_eq!(
            parse_google_credentials(r#"{"type":"weird"}"#),
            Err("unknown credential type: \"weird\"".to_string())
        );
        assert_eq!(
            parse_google_credentials("[]"),
            Err("Google credentials are not valid JSON".to_string())
        );
        assert_eq!(
            parse_google_credentials(r#""text""#),
            Err("Google credentials are not valid JSON".to_string())
        );
    }

    #[test]
    fn parse_unknown_fields_are_ignored_and_wrong_types_fail() {
        let creds = parse_google_credentials(
            r#"{
                "type":"service_account",
                "client_email":"sa@example.com",
                "private_key":"KEY",
                "project_id":"p",
                "extra_unknown":[1,2,3],
                "nested_unknown":{"a":true}
            }"#,
        )
        .expect("unknown fields ignored");
        assert_eq!(creds.sa_project(), "p");

        let err = parse_google_credentials(
            r#"{
                "type":"service_account",
                "client_email":12345,
                "private_key":"KEY"
            }"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"client_email\""),
            "got {err}"
        );
        assert!(!err.contains("12345"), "error echoed content: {err}");

        let err = parse_google_credentials(
            r#"{"type":"authorized_user","refresh_token":["not","a","string"]}"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"refresh_token\""),
            "got {err}"
        );
        assert!(!err.contains("not"), "error echoed content: {err}");

        let err = parse_google_credentials(r#"{"type":"external_account","audience":{"a":1}}"#)
            .unwrap_err();
        assert!(
            err.contains("invalid type for field \"audience\""),
            "got {err}"
        );

        let err = parse_google_credentials(
            r#"{"type":"external_account","universe_domain":["not","a","string"]}"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"universe_domain\""),
            "got {err}"
        );
        let custom_universe = parse_google_credentials(
            r#"{"type":"external_account","universe_domain":"custom.example.com"}"#,
        )
        .expect("custom external account universe domain");
        match custom_universe {
            GoogleCredentials::ExternalAccount(f) => {
                assert_eq!(f.universe_domain, "custom.example.com");
            }
            other => panic!("unexpected {other:?}"),
        }
        let default_universe =
            parse_google_credentials(r#"{"type":"external_account"}"#).expect("default universe");
        match default_universe {
            GoogleCredentials::ExternalAccount(f) => {
                assert_eq!(f.universe_domain, "googleapis.com");
            }
            other => panic!("unexpected {other:?}"),
        }

        let err = parse_google_credentials(
            r#"{"type":"external_account","credential_source":{"executable":"not-an-object"}}"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"executable\""),
            "got {err}"
        );

        let err = parse_google_credentials(
            r#"{"type":"external_account","service_account_impersonation":{"token_lifetime_seconds":"soon"}}"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"token_lifetime_seconds\""),
            "got {err}"
        );

        let err = parse_google_credentials(
            r#"{"type":"external_account","credential_source":{"format":{"headers":"bad"}}}"#,
        )
        .unwrap_err();
        assert!(
            err.contains("invalid type for field \"headers\""),
            "got {err}"
        );
    }

    #[test]
    fn parse_error_never_echoes_content() {
        for raw in [
            r#"{"type":"service_account","private_key":"TOPSECRET"#,
            r#"{"type":"service_account","private_key":TOPSECRET}"#,
            "TOPSECRET",
        ] {
            let err = parse_google_credentials(raw).unwrap_err();
            assert_eq!(err, "Google credentials are not valid JSON");
            assert!(!err.contains("TOPSECRET"));
        }
    }

    #[test]
    fn parse_impersonated_requires_source_and_url() {
        let expected = "missing 'source_credentials' field or 'service_account_impersonation_url' in credentials";
        for raw in [
            r#"{"type":"impersonated_service_account"}"#,
            r#"{"type":"impersonated_service_account","source_credentials":{"type":"service_account"}}"#,
            r#"{"type":"impersonated_service_account","service_account_impersonation_url":"https://impersonate.example"}"#,
            r#"{"type":"impersonated_service_account","service_account_impersonation_url":"","source_credentials":{"type":"service_account"}}"#,
            r#"{"type":"impersonated_service_account","service_account_impersonation_url":"https://impersonate.example","source_credentials":"nope"}"#,
        ] {
            assert_eq!(
                parse_google_credentials(raw),
                Err(expected.to_string()),
                "raw {raw}"
            );
        }
    }

    #[test]
    fn debug_redacts_secrets() {
        let sa = parse_google_credentials(
            r#"{"type":"service_account","client_email":"sa@example.com","private_key":"PRIVATE-KEY-VALUE","project_id":"p"}"#,
        )
        .unwrap();
        let debug = format!("{sa:#?}");
        assert!(debug.contains("[redacted]"), "{debug}");
        assert!(!debug.contains("PRIVATE-KEY-VALUE"), "{debug}");
        assert!(debug.contains("sa@example.com"), "{debug}");

        let user = parse_google_credentials(
            r#"{"type":"authorized_user","client_id":"cid","client_secret":"CLIENT-SECRET-VALUE","refresh_token":"REFRESH-TOKEN-VALUE"}"#,
        )
        .unwrap();
        let debug = format!("{user:#?}");
        assert!(debug.contains("[redacted]"), "{debug}");
        for secret in ["CLIENT-SECRET-VALUE", "REFRESH-TOKEN-VALUE"] {
            assert!(!debug.contains(secret), "{debug}");
        }

        let ext = parse_google_credentials(
            r#"{"type":"external_account","audience":"aud","client_id":"cid","client_secret":"EXT-CLIENT-SECRET","credential_source":{"file":"/tmp/x"}}"#,
        )
        .unwrap();
        let debug = format!("{ext:#?}");
        assert!(debug.contains("[redacted]"), "{debug}");
        assert!(!debug.contains("EXT-CLIENT-SECRET"), "{debug}");
        assert!(debug.contains("cid"), "{debug}");

        let eau = parse_google_credentials(
            r#"{"type":"external_account_authorized_user","refresh_token":"EAU-REFRESH-SECRET","client_secret":"EAU-CLIENT-SECRET"}"#,
        )
        .unwrap();
        let debug = format!("{eau:#?}");
        assert!(debug.contains("[redacted]"), "{debug}");
        for secret in ["EAU-REFRESH-SECRET", "EAU-CLIENT-SECRET"] {
            assert!(!debug.contains(secret), "{debug}");
        }
    }

    #[test]
    fn adc_env_file_error_does_not_fall_through() {
        let root = temp_home("env-err");
        let env_file = root.join("bad-env.json");
        fs::write(&env_file, "{ TOPSECRET-BAD-JSON").unwrap();
        let home = root.join("home");
        write_well_known(
            &home,
            r#"{"type":"service_account","client_email":"sa@example.com","private_key":"K"}"#,
        );
        let called = Cell::new(false);
        let err = resolve_google_credentials_with(
            Some(env_file.to_str().unwrap()),
            Some(home.to_str().unwrap()),
            || {
                called.set(true);
                true
            },
        )
        .unwrap_err();
        assert!(
            err.starts_with(
                "google: error getting credentials using GOOGLE_APPLICATION_CREDENTIALS environment variable: "
            ),
            "{err}"
        );
        assert!(!err.contains("TOPSECRET"), "{err}");
        assert!(!err.contains(env_file.to_str().unwrap()), "{err}");
        assert!(!called.get());

        let missing = root.join("missing-env.json");
        let err = resolve_google_credentials_with(
            Some(missing.to_str().unwrap()),
            Some(home.to_str().unwrap()),
            || panic!("GCE probe must not run after env file error"),
        )
        .unwrap_err();
        assert!(
            err.starts_with(
                "google: error getting credentials using GOOGLE_APPLICATION_CREDENTIALS environment variable: "
            ),
            "{err}"
        );
        assert!(!err.contains("missing-env.json"), "{err}");
    }

    #[test]
    fn adc_well_known_file_falls_through_on_missing_and_parse_error() {
        let root = temp_home("well-known");
        let home = root.join("home");
        fs::create_dir_all(&home).unwrap();

        let probes = Cell::new(0);
        let err = resolve_google_credentials_with(None, Some(home.to_str().unwrap()), || {
            probes.set(probes.get() + 1);
            false
        })
        .unwrap_err();
        assert_eq!(probes.get(), 1);
        assert_eq!(
            err,
            "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information"
        );

        write_well_known(&home, "{ malformed json");
        let probes = Cell::new(0);
        let creds = resolve_google_credentials_with(None, Some(home.to_str().unwrap()), || {
            probes.set(probes.get() + 1);
            true
        })
        .expect("falls through to metadata after malformed well-known file");
        assert_eq!(probes.get(), 1);
        assert!(matches!(creds, GoogleCredentials::Metadata(_)));
        assert_eq!(creds.credential_type(), "metadata");

        write_well_known(
            &home,
            r#"{"type":"service_account","client_email":"sa@example.com","private_key":"K","project_id":"home-proj"}"#,
        );
        let creds = resolve_google_credentials_with(None, Some(home.to_str().unwrap()), || {
            panic!("must not probe GCE when well-known file parses")
        })
        .expect("well-known");
        assert_eq!(creds.sa_project(), "home-proj");

        let unreadable_home = root.join("home-unreadable");
        let unreadable_path = PathBuf::from(adc_well_known_path(
            unreadable_home.to_str().expect("utf8 home"),
        ));
        fs::create_dir_all(&unreadable_path).unwrap();
        let probes = Cell::new(0);
        let err =
            resolve_google_credentials_with(None, Some(unreadable_home.to_str().unwrap()), || {
                probes.set(probes.get() + 1);
                false
            })
            .unwrap_err();
        assert_eq!(probes.get(), 1);
        assert_eq!(
            err,
            "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information"
        );
    }

    #[test]
    fn adc_missing_every_source_reports_go_error() {
        let expected = "google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information";
        assert_eq!(
            resolve_google_credentials_with(None, None, || false),
            Err(expected.to_string())
        );
        let root = temp_home("missing-src");
        assert_eq!(
            resolve_google_credentials_with(None, Some(root.to_str().unwrap()), || false),
            Err(expected.to_string())
        );
    }

    #[test]
    fn adc_home_well_known_paths() {
        #[cfg(target_os = "windows")]
        assert_eq!(
            adc_well_known_path(r"C:\Users\me\AppData\Roaming"),
            r"C:\Users\me\AppData\Roaming\gcloud\application_default_credentials.json"
        );
        #[cfg(not(target_os = "windows"))]
        assert_eq!(
            adc_well_known_path("/home/me"),
            "/home/me/.config/gcloud/application_default_credentials.json"
        );
    }

    #[test]
    fn on_gce_uses_env_host_or_probes_metadata() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { std::env::remove_var("GCE_METADATA_HOST") };

        let http = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: vec![("Metadata-Flavor".to_string(), "Google".to_string())],
            body: Vec::new(),
        })]);
        assert!(on_gce(&http));
        let reqs = http.take_requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].method, "GET");
        assert_eq!(reqs[0].url, "http://169.254.169.254/");
        assert!(
            reqs[0]
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("Metadata-Flavor") && v == "Google")
        );
        assert_eq!(reqs[0].timeout, Duration::from_secs(2));

        let wrong_flavor = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: vec![("Metadata-Flavor".to_string(), "Other".to_string())],
            body: Vec::new(),
        })]);
        assert!(!on_gce(&wrong_flavor));

        let non_200 = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 404,
            status_text: "Not Found".to_string(),
            headers: vec![("Metadata-Flavor".to_string(), "Google".to_string())],
            body: Vec::new(),
        })]);
        assert!(!on_gce(&non_200));

        let network_err = ScriptedHttp::new(vec![Err("connection refused".to_string())]);
        assert!(!on_gce(&network_err));

        unsafe { std::env::set_var("GCE_METADATA_HOST", "metadata.example") };
        let env_http = ScriptedHttp::new(Vec::new());
        assert!(on_gce(&env_http));
        assert!(env_http.take_requests().is_empty());
        unsafe { std::env::remove_var("GCE_METADATA_HOST") };
    }

    #[test]
    fn metadata_token_errors_and_extras() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { std::env::set_var("GCE_METADATA_HOST", "metadata.test") };

        let http = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: Vec::new(),
            body: br#"{"access_token":"meta-token","expires_in":3600,"token_type":"Bearer"}"#
                .to_vec(),
        })]);
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let token = metadata_token(
            &http,
            "default",
            &[
                "scope one",
                "https://www.googleapis.com/auth/cloud-platform",
            ],
        )
        .expect("metadata token");
        let after = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert_eq!(token.access_token, "meta-token");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_in, 3600);
        assert!(
            token.expires_at >= before + 3600 - 225 && token.expires_at <= after + 3600 - 225,
            "expires_at {}",
            token.expires_at
        );
        assert_eq!(
            token.extras,
            vec![
                (
                    "oauth2.google.tokenSource".to_string(),
                    "compute-metadata".to_string(),
                ),
                (
                    "oauth2.google.serviceAccount".to_string(),
                    "default".to_string(),
                ),
            ]
        );
        let reqs = http.take_requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].method, "GET");
        assert_eq!(
            reqs[0].url,
            "http://metadata.test/computeMetadata/v1/instance/service-accounts/default/token?scopes=scope+one%2Chttps%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcloud-platform"
        );
        assert!(
            reqs[0]
                .headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case("Metadata-Flavor") && v == "Google")
        );
        assert_eq!(reqs[0].timeout, Duration::from_secs(30));
        assert_eq!(reqs[0].max_body, ADC_METADATA_BODY_CAP);
        assert_eq!(ADC_METADATA_BODY_CAP, 1 << 20);

        let no_scopes = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: Vec::new(),
            body: br#"{"access_token":"t","expires_in":60,"token_type":"Bearer"}"#.to_vec(),
        })]);
        metadata_token(&no_scopes, "acct", &[]).expect("no scopes");
        assert_eq!(
            no_scopes.take_requests()[0].url,
            "http://metadata.test/computeMetadata/v1/instance/service-accounts/acct/token"
        );

        let network_err = ScriptedHttp::new(vec![Err("connection refused".to_string())]);
        assert_eq!(
            metadata_token(&network_err, "default", &["s"]),
            Err(
                "oauth2/google: can't get a token from the metadata service; not running on GCE"
                    .to_string()
            )
        );

        let status_err = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 404,
            status_text: "Not Found".to_string(),
            headers: Vec::new(),
            body: b"missing".to_vec(),
        })]);
        assert_eq!(
            metadata_token(&status_err, "default", &["s"]),
            Err(
                "oauth2/google: can't get a token from the metadata service; not running on GCE"
                    .to_string()
            )
        );

        let invalid_json = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: Vec::new(),
            body: b"not json".to_vec(),
        })]);
        let err = metadata_token(&invalid_json, "default", &["s"]).unwrap_err();
        assert!(
            err.starts_with("oauth2/google: invalid token JSON from metadata: "),
            "{err}"
        );

        let incomplete_zero = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: Vec::new(),
            body: br#"{"access_token":"t","expires_in":0}"#.to_vec(),
        })]);
        assert_eq!(
            metadata_token(&incomplete_zero, "default", &["s"]),
            Err("oauth2/google: incomplete token received from metadata".to_string())
        );

        let incomplete_empty = ScriptedHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: "OK".to_string(),
            headers: Vec::new(),
            body: br#"{"access_token":"","expires_in":3600}"#.to_vec(),
        })]);
        assert_eq!(
            metadata_token(&incomplete_empty, "default", &["s"]),
            Err("oauth2/google: incomplete token received from metadata".to_string())
        );

        unsafe { std::env::remove_var("GCE_METADATA_HOST") };
    }

    struct MockGoogleHttp {
        seen: Mutex<Vec<HttpRequest>>,
        replies: Mutex<VecDeque<Result<HttpResponse, String>>>,
    }

    impl MockGoogleHttp {
        fn new(replies: Vec<Result<HttpResponse, String>>) -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                replies: Mutex::new(replies.into()),
            }
        }

        fn take_seen(&self) -> Vec<HttpRequest> {
            std::mem::take(&mut *self.seen.lock().unwrap())
        }
    }

    impl GoogleHttp for MockGoogleHttp {
        fn send(&self, req: &HttpRequest) -> Result<HttpResponse, String> {
            self.seen.lock().unwrap().push(req.clone());
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err("no scripted response".to_string()))
        }
    }

    fn response(status: u16, body: &str) -> Result<HttpResponse, String> {
        Ok(HttpResponse {
            status,
            status_text: String::new(),
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        })
    }

    fn external_fields() -> ExternalAccountFields {
        ExternalAccountFields {
            audience: "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/x"
                .to_string(),
            subject_token_type: "urn:ietf:params:oauth:token-type:jwt".to_string(),
            token_url: String::new(),
            token_info_url: String::new(),
            universe_domain: "googleapis.com".to_string(),
            service_account_impersonation_url: String::new(),
            service_account_impersonation: ImpersonationConfig::default(),
            client_id: String::new(),
            client_secret: String::new(),
            quota_project_id: String::new(),
            workforce_pool_user_project: String::new(),
            scopes: Vec::new(),
            credential_source: CredentialSource {
                file: "/tmp/token".to_string(),
                url: String::new(),
                executable: None,
                environment_id: String::new(),
                format: SourceFormat::default(),
            },
            aws_credential_source: None,
        }
    }

    struct EnvRestore {
        key: &'static str,
        old: Option<String>,
    }

    impl EnvRestore {
        fn set(key: &'static str, value: Option<&str>) -> Self {
            let old = std::env::var(key).ok();
            unsafe {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
            Self { key, old }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            unsafe {
                match &self.old {
                    Some(value) => std::env::set_var(self.key, value),
                    None => std::env::remove_var(self.key),
                }
            }
        }
    }

    #[cfg(unix)]
    fn write_script(dir: &Path, name: &str, body: &str) -> String {
        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        path.to_str().expect("utf8 script path").to_string()
    }

    fn decode_form_component(value: &str) -> String {
        let bytes = value.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            match bytes[i] {
                b'+' => {
                    out.push(b' ');
                    i += 1;
                }
                b'%' if i + 2 < bytes.len() => {
                    let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                    let byte = u8::from_str_radix(hex, 16).unwrap_or(b'%');
                    out.push(byte);
                    i += 3;
                }
                byte => {
                    out.push(byte);
                    i += 1;
                }
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn form_pairs(body: &[u8]) -> Vec<(String, String)> {
        let text = String::from_utf8_lossy(body);
        if text.is_empty() {
            return Vec::new();
        }
        text.split('&')
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (decode_form_component(key), decode_form_component(value))
            })
            .collect()
    }

    fn form_value<'a>(form: &'a [(String, String)], key: &str) -> Option<&'a str> {
        form.iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    }

    fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    #[test]
    fn external_account_validation_errors() {
        let mut cred = external_fields();
        cred.audience = String::new();
        assert_eq!(
            external_account_validate(&cred),
            Err("oauth2/google/externalaccount: Audience must be set".to_string())
        );

        cred.audience = "aud".to_string();
        cred.subject_token_type = String::new();
        assert_eq!(
            external_account_validate(&cred),
            Err("oauth2/google/externalaccount: Subject token type must be set".to_string())
        );

        cred.subject_token_type = "urn:ietf:params:oauth:token-type:jwt".to_string();
        cred.workforce_pool_user_project = "wp-project".to_string();
        assert_eq!(
            external_account_validate(&cred),
            Err(
                "oauth2/google/externalaccount: Workforce pool user project should not be set for non-workforce pool credentials"
                    .to_string()
            )
        );

        cred.audience =
            "//iam.googleapis.com/locations/global/workforcePools/pool/providers/provider"
                .to_string();
        assert_eq!(external_account_validate(&cred), Ok(()));

        let mut missing = external_fields();
        missing.credential_source = CredentialSource::default();
        assert_eq!(
            external_account_validate(&missing),
            Err(
                "oauth2/google/externalaccount: One of CredentialSource, SubjectTokenSupplier, or AwsSecurityCredentialsSupplier must be set"
                    .to_string()
            )
        );
    }

    #[test]
    fn file_source_json_text_and_errors() {
        let root = temp_home("ext-file");
        let missing_path = root.join("missing-token.txt");
        let missing_str = missing_path.to_str().expect("utf8 path");
        let mut cred = external_fields();
        cred.credential_source.file = missing_str.to_string();
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Err(format!(
                "oauth2/google/externalaccount: failed to open credential file {:?}",
                missing_str
            ))
        );

        let json_path = root.join("subject.json");
        let json_str = json_path.to_str().expect("utf8 path");
        fs::write(&json_path, r#"{"access_token":"file-token"}"#).unwrap();
        let mut cred = external_fields();
        cred.credential_source.file = json_str.to_string();
        cred.credential_source.format = SourceFormat {
            r#type: "json".to_string(),
            subject_token_field_name: "access_token".to_string(),
            headers: Vec::new(),
        };
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Ok("file-token".to_string())
        );

        fs::write(&json_path, "not json").unwrap();
        let err =
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())).unwrap_err();
        assert!(
            err.starts_with(
                "oauth2/google/externalaccount: failed to unmarshal subject token file: "
            ),
            "{err}"
        );

        fs::write(&json_path, r#"{"other":"value"}"#).unwrap();
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Err(
                "oauth2/google/externalaccount: provided subject_token_field_name not found in credentials"
                    .to_string()
            )
        );

        fs::write(&json_path, r#"{"access_token":123}"#).unwrap();
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Err("oauth2/google/externalaccount: improperly formatted subject token".to_string())
        );

        fs::write(&json_path, "  \ttext-token \r\n").unwrap();
        cred.credential_source.format = SourceFormat {
            r#type: "text".to_string(),
            subject_token_field_name: String::new(),
            headers: Vec::new(),
        };
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Ok("text-token".to_string())
        );
        cred.credential_source.format.r#type = String::new();
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Ok("text-token".to_string())
        );

        cred.credential_source.format.r#type = "xml".to_string();
        assert_eq!(
            external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
            Err(
                "oauth2/google/externalaccount: invalid credential_source file format type"
                    .to_string()
            )
        );
    }

    #[test]
    fn url_source_headers_status_and_cap() {
        let mut cred = external_fields();
        cred.credential_source.file = String::new();
        cred.credential_source.url = "https://tokens.example/subject".to_string();
        cred.credential_source.format = SourceFormat {
            r#type: "json".to_string(),
            subject_token_field_name: "token".to_string(),
            headers: vec![
                ("Metadata".to_string(), "true".to_string()),
                ("X-Custom".to_string(), "abc".to_string()),
            ],
        };

        let http = MockGoogleHttp::new(vec![response(200, r#"{"token":"url-token"}"#)]);
        assert_eq!(
            external_account_source_token(&cred, &http),
            Ok("url-token".to_string())
        );
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "GET");
        assert_eq!(req.url, "https://tokens.example/subject");
        assert!(req.body.is_none());
        assert_eq!(req.max_body, 1 << 20);
        assert_eq!(header_value(&req.headers, "Metadata"), Some("true"));
        assert_eq!(header_value(&req.headers, "X-Custom"), Some("abc"));

        cred.credential_source.format.r#type = "text".to_string();
        cred.credential_source.format.subject_token_field_name = String::new();
        let http = MockGoogleHttp::new(vec![response(200, "  url-text \n")]);
        assert_eq!(
            external_account_source_token(&cred, &http),
            Ok("  url-text \n".to_string())
        );
        cred.credential_source.format.r#type = String::new();
        let http = MockGoogleHttp::new(vec![response(200, "  plain-text \n")]);
        assert_eq!(
            external_account_source_token(&cred, &http),
            Ok("  plain-text \n".to_string())
        );

        cred.credential_source.format.r#type = "json".to_string();
        cred.credential_source.format.subject_token_field_name = "token".to_string();
        let http = MockGoogleHttp::new(vec![response(403, "forbidden\n")]);
        assert_eq!(
            external_account_source_token(&cred, &http),
            Err("oauth2/google/externalaccount: status code 403: forbidden\n".to_string())
        );

        let too_big = vec![b'a'; (1 << 20) + 1];
        let http = MockGoogleHttp::new(vec![Ok(HttpResponse {
            status: 200,
            status_text: String::new(),
            headers: Vec::new(),
            body: too_big,
        })]);
        let err = external_account_source_token(&cred, &http).unwrap_err();
        assert!(
            err.starts_with(
                "oauth2/google/externalaccount: invalid body in subject token URL query: "
            ),
            "{err}"
        );

        let http = MockGoogleHttp::new(vec![Err(
            "HTTP response body exceeded 1048576 bytes".to_string()
        )]);
        let err = external_account_source_token(&cred, &http).unwrap_err();
        assert!(
            err.starts_with(
                "oauth2/google/externalaccount: invalid body in subject token URL query: "
            ),
            "{err}"
        );

        let http = MockGoogleHttp::new(vec![Err("connection refused".to_string())]);
        let err = external_account_source_token(&cred, &http).unwrap_err();
        assert!(
            err.starts_with(
                "oauth2/google/externalaccount: invalid response when retrieving subject token: "
            ),
            "{err}"
        );
    }

    #[test]
    fn executable_response_validation_and_token_types() {
        let now = 1000;
        assert_eq!(
            parse_executable_response(
                r#"{"version":2,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"x"}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response contains unsupported version: 2"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(r#"{"version":1,"success":false}"#, None, now),
            Err(
                "oauth2/google/externalaccount: response must include `error` and `message` fields when unsuccessful"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":false,"code":"404","message":"Token Not Found"}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response contains unsuccessful response: (404) Token Not Found"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":false,"error":"500","message":"Boom"}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response contains unsuccessful response: (500) Boom"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt"}"#,
                None,
                now,
            ),
            Err("oauth2/google/externalaccount: response missing `\"id_token\"` field".to_string())
        );
        let jwt = parse_executable_response(
            r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"jwt-tok","expiration_time":4600}"#,
            None,
            now,
        )
        .expect("jwt response");
        assert_eq!(jwt.access_token, "jwt-tok");
        assert_eq!(jwt.id_token, "jwt-tok");
        assert_eq!(jwt.token_type, "urn:ietf:params:oauth:token-type:jwt");
        assert_eq!(jwt.expires_at, 4600);
        let id_tok = parse_executable_response(
            r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"id-tok"}"#,
            None,
            now,
        )
        .expect("id token response");
        assert_eq!(id_tok.access_token, "id-tok");
        assert_eq!(id_tok.id_token, "id-tok");
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:saml2"}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response missing `\"saml_response\"` field"
                    .to_string()
            )
        );
        let saml = parse_executable_response(
            r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:saml2","saml_response":"saml-tok"}"#,
            None,
            now,
        )
        .expect("saml response");
        assert_eq!(saml.access_token, "saml-tok");
        assert_eq!(saml.saml_response, "saml-tok");
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:invalid","id_token":"x"}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response contains unsupported token type"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"x","expiration_time":999}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: the token returned by the executable is expired"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"expiration_time":4600}"#,
                None,
                now,
            ),
            Err(
                "oauth2/google/externalaccount: response missing `\"token_type\"` field"
                    .to_string()
            )
        );
        assert_eq!(
            parse_executable_response(
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"x"}"#,
                Some("/tmp/cache.json"),
                now,
            ),
            Err(
                "oauth2/google/externalaccount: output file missing `\"expiration_time\"` field"
                    .to_string()
            )
        );
        let rfc = parse_executable_response(
            r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"rfc-tok","expiration_time":"2030-01-02T03:04:05Z"}"#,
            None,
            now,
        )
        .expect("rfc3339 expiry");
        assert_eq!(rfc.expires_at, 1893553445);

        let err = parse_executable_response("SUPERSECRET-RESPONSE", None, now).unwrap_err();
        assert!(
            err.starts_with("oauth2/google/externalaccount: unable to parse response"),
            "{err}"
        );
        assert!(!err.contains("SUPERSECRET-RESPONSE"), "{err}");
    }

    #[test]
    fn executable_source_requires_allow_env_and_parses() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        {
            let _allow = EnvRestore::set("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", None);
            let exec = ExecutableSource {
                command: "definitely-not-a-real-executable-crush".to_string(),
                timeout_millis: 5000,
                output_file: String::new(),
            };
            assert_eq!(
                exec_source_token(&exec, &SourceFormat::default(), 1000),
                Err(
                    "oauth2/google/externalaccount: executables need to be explicitly allowed (set GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES to '1') to run"
                        .to_string()
                )
            );
        }
        {
            let _allow = EnvRestore::set("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", Some("1"));
            let exec = ExecutableSource {
                command: String::new(),
                timeout_millis: 0,
                output_file: String::new(),
            };
            assert_eq!(
                exec_source_token(&exec, &SourceFormat::default(), 1000),
                Err(
                    "oauth2/google/externalaccount: missing `command` field — executable command must be provided"
                        .to_string()
                )
            );
            for timeout_millis in [4999, 120001] {
                let exec = ExecutableSource {
                    command: "true".to_string(),
                    timeout_millis,
                    output_file: String::new(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Err(
                        "oauth2/google/externalaccount: invalid `timeout_millis` field — executable timeout must be between 5 and 120 seconds"
                            .to_string()
                    ),
                    "timeout {timeout_millis}"
                );
            }

            let root = temp_home("ext-exec");
            let cache_path = root.join("valid-cache.json");
            let cache_str = cache_path.to_str().expect("utf8 cache path");
            fs::write(
                &cache_path,
                r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:jwt","id_token":"cached-tok","expiration_time":4600}"#,
            )
            .unwrap();
            let exec = ExecutableSource {
                command: "definitely-not-a-real-executable-crush".to_string(),
                timeout_millis: 5000,
                output_file: cache_str.to_string(),
            };
            assert_eq!(
                exec_source_token(&exec, &SourceFormat::default(), 1000),
                Ok("cached-tok".to_string())
            );

            let broken_cache = root.join("broken-cache.json");
            let broken_str = broken_cache.to_str().expect("utf8 cache path");
            fs::write(
                &broken_cache,
                r#"{"version":1,"success":true,"id_token":"old","expiration_time":4600}"#,
            )
            .unwrap();
            let exec = ExecutableSource {
                command: "definitely-not-a-real-executable-crush".to_string(),
                timeout_millis: 5000,
                output_file: broken_str.to_string(),
            };
            assert_eq!(
                exec_source_token(&exec, &SourceFormat::default(), 1000),
                Err(
                    "oauth2/google/externalaccount: output file missing `\"token_type\"` field"
                        .to_string()
                )
            );

            #[cfg(unix)]
            {
                let split_script = write_script(
                    &root,
                    "split.sh",
                    r#"#!/bin/sh
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"%s"}\n' "$1"
"#,
                );
                let exec = ExecutableSource {
                    command: format!("   sh   {split_script}   hello-world   "),
                    timeout_millis: 5000,
                    output_file: String::new(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("hello-world".to_string())
                );

                let stdout_script = write_script(
                    &root,
                    "stdout-stderr.sh",
                    r#"#!/bin/sh
printf 'not-json' >&2
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"stdout-tok"}'
"#,
                );
                let exec = ExecutableSource {
                    command: format!("sh {stdout_script}"),
                    timeout_millis: 5000,
                    output_file: String::new(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("stdout-tok".to_string())
                );

                let stderr_script = write_script(
                    &root,
                    "stderr.sh",
                    r#"#!/bin/sh
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"stderr-tok"}' >&2
"#,
                );
                let exec = ExecutableSource {
                    command: format!("sh {stderr_script}"),
                    timeout_millis: 5000,
                    output_file: String::new(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("stderr-tok".to_string())
                );

                let exit_script = write_script(&root, "exit.sh", "#!/bin/sh\nexit 7\n");
                let exec = ExecutableSource {
                    command: format!("sh {exit_script}"),
                    timeout_millis: 5000,
                    output_file: String::new(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Err(
                        "oauth2/google/externalaccount: executable command failed with exit code 7"
                            .to_string()
                    )
                );

                let env_output = root.join("env-cache.json");
                let env_output_str = env_output.to_str().expect("utf8 cache path");
                let env_script = write_script(
                    &root,
                    "env.sh",
                    r#"#!/bin/sh
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"%s|%s|%s|%s|%s","expiration_time":9999999999}\n' "$GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE" "$GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE" "$GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE" "$GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL" "$GOOGLE_EXTERNAL_ACCOUNT_OUTPUT_FILE"
"#,
                );
                let mut cred = external_fields();
                cred.audience = "aud-1".to_string();
                cred.subject_token_type = "urn:ietf:params:oauth:token-type:jwt".to_string();
                cred.service_account_impersonation_url =
                    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/test@project.iam.gserviceaccount.com:generateAccessToken"
                        .to_string();
                cred.credential_source = CredentialSource {
                    file: String::new(),
                    url: String::new(),
                    executable: Some(ExecutableSource {
                        command: format!("sh {env_script}"),
                        timeout_millis: 5000,
                        output_file: env_output_str.to_string(),
                    }),
                    environment_id: String::new(),
                    format: SourceFormat::default(),
                };
                cred.aws_credential_source = None;
                assert_eq!(
                    external_account_source_token(&cred, &MockGoogleHttp::new(Vec::new())),
                    Ok(format!(
                        "aud-1|urn:ietf:params:oauth:token-type:jwt|0|test@project.iam.gserviceaccount.com|{env_output_str}"
                    ))
                );

                let hang_script = write_script(&root, "hang.sh", "#!/bin/sh\nexec sleep 10\n");
                let exec = ExecutableSource {
                    command: format!("sh {hang_script}"),
                    timeout_millis: 5000,
                    output_file: String::new(),
                };
                let started = std::time::Instant::now();
                let err = exec_source_token(&exec, &SourceFormat::default(), 1000).unwrap_err();
                assert!(
                    err.starts_with("oauth2/google/externalaccount: executable command failed: "),
                    "{err}"
                );
                assert!(
                    started.elapsed() >= Duration::from_millis(4000),
                    "timed out too quickly: {:?}",
                    started.elapsed()
                );

                let fresh_script = write_script(
                    &root,
                    "fresh.sh",
                    r#"#!/bin/sh
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"fresh-tok","expiration_time":9999999999}\n'
"#,
                );
                let fresh_command = format!("sh {fresh_script}");

                let missing_cache = root.join("missing-cache.json");
                let exec = ExecutableSource {
                    command: fresh_command.clone(),
                    timeout_millis: 5000,
                    output_file: missing_cache.to_str().expect("utf8 path").to_string(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("fresh-tok".to_string())
                );

                let empty_cache = root.join("empty-cache.json");
                fs::write(&empty_cache, "").unwrap();
                let exec = ExecutableSource {
                    command: fresh_command.clone(),
                    timeout_millis: 5000,
                    output_file: empty_cache.to_str().expect("utf8 path").to_string(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("fresh-tok".to_string())
                );

                let dir_cache = root.join("dir-cache");
                fs::create_dir(&dir_cache).unwrap();
                let exec = ExecutableSource {
                    command: fresh_command.clone(),
                    timeout_millis: 5000,
                    output_file: dir_cache.to_str().expect("utf8 path").to_string(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("fresh-tok".to_string())
                );

                let expired_cache = root.join("expired-cache.json");
                fs::write(
                    &expired_cache,
                    r#"{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"old-tok","expiration_time":999}"#,
                )
                .unwrap();
                let exec = ExecutableSource {
                    command: fresh_command,
                    timeout_millis: 5000,
                    output_file: expired_cache.to_str().expect("utf8 path").to_string(),
                };
                assert_eq!(
                    exec_source_token(&exec, &SourceFormat::default(), 1000),
                    Ok("fresh-tok".to_string())
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn exec_source_token_with_context_sets_env() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _allow = EnvRestore::set("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", Some("1"));
        let root = temp_home("ext-exec-context");
        let script = write_script(
            &root,
            "context.sh",
            r#"#!/bin/sh
printf '{"version":1,"success":true,"token_type":"urn:ietf:params:oauth:token-type:id_token","id_token":"%s|%s|%s|%s","expiration_time":9999999999}\n' "$GOOGLE_EXTERNAL_ACCOUNT_AUDIENCE" "$GOOGLE_EXTERNAL_ACCOUNT_TOKEN_TYPE" "$GOOGLE_EXTERNAL_ACCOUNT_INTERACTIVE" "$GOOGLE_EXTERNAL_ACCOUNT_IMPERSONATED_EMAIL"
"#,
        );
        let exec = ExecutableSource {
            command: format!("sh {script}"),
            timeout_millis: 5000,
            output_file: String::new(),
        };
        assert_eq!(
            exec_source_token_with_context(
                &exec,
                1000,
                "ctx-aud-1",
                "urn:ietf:params:oauth:token-type:jwt",
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/ctx@project.iam.gserviceaccount.com:generateAccessToken",
            ),
            Ok(
                "ctx-aud-1|urn:ietf:params:oauth:token-type:jwt|0|ctx@project.iam.gserviceaccount.com"
                    .to_string()
            )
        );
    }

    #[test]
    fn sts_exchange_form_and_errors() {
        use base64::Engine as _;
        let now = 1_700_000_000;
        let mut cred = external_fields();
        cred.subject_token_type = "urn:ietf:params:oauth:token-type:jwt".to_string();
        cred.scopes = vec!["scope-a".to_string(), "scope-b".to_string()];
        cred.workforce_pool_user_project = "wp-project".to_string();
        cred.token_url = String::new();
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"sts-access","token_type":"Bearer","expires_in":3600,"refresh_token":"sts-refresh","id_token":"sts-id","scope":"scope-a scope-b"}"#,
        )]);
        let token = external_account_exchange(&cred, "subj-tok", &http, now).expect("sts exchange");
        assert_eq!(token.access_token, "sts-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.refresh_token, "sts-refresh");
        assert_eq!(token.expires_in, 3600);
        assert_eq!(token.expires_at, now + 3600);
        assert_eq!(token.id_token, "sts-id");
        assert_eq!(token.scope, "scope-a scope-b");
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, "https://sts.googleapis.com/v1/token");
        assert_eq!(req.max_body, 1 << 20);
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        assert!(header_value(&req.headers, "x-goog-api-client").is_some());
        let body = req.body.as_ref().expect("form body");
        let body_len = body.len().to_string();
        assert_eq!(
            header_value(&req.headers, "Content-Length"),
            Some(body_len.as_str())
        );
        assert!(header_value(&req.headers, "Authorization").is_none());
        let form = form_pairs(body);
        assert_eq!(form.len(), 7, "{form:?}");
        assert_eq!(form_value(&form, "audience"), Some(cred.audience.as_str()));
        assert_eq!(
            form_value(&form, "grant_type"),
            Some("urn:ietf:params:oauth:grant-type:token-exchange")
        );
        assert_eq!(
            form_value(&form, "requested_token_type"),
            Some("urn:ietf:params:oauth:token-type:access_token")
        );
        assert_eq!(
            form_value(&form, "subject_token_type"),
            Some("urn:ietf:params:oauth:token-type:jwt")
        );
        assert_eq!(form_value(&form, "subject_token"), Some("subj-tok"));
        assert_eq!(form_value(&form, "scope"), Some("scope-a scope-b"));
        assert_eq!(
            form_value(&form, "options"),
            Some(r#"{"userProject":"wp-project"}"#)
        );

        let mut custom_universe = cred.clone();
        custom_universe.universe_domain = "example.googleapis.com".to_string();
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"universe-access","expires_in":60}"#,
        )]);
        let token = external_account_exchange(&custom_universe, "subj", &http, now)
            .expect("universe exchange");
        assert_eq!(token.access_token, "universe-access");
        let seen = http.take_seen();
        assert_eq!(seen[0].url, "https://sts.example.googleapis.com/v1/token");

        let mut blank_universe = cred.clone();
        blank_universe.universe_domain = String::new();
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"default-access","expires_in":60}"#,
        )]);
        external_account_exchange(&blank_universe, "subj", &http, now)
            .expect("default universe exchange");
        let seen = http.take_seen();
        assert_eq!(seen[0].url, "https://sts.googleapis.com/v1/token");

        let mut auth_cred = cred.clone();
        auth_cred.token_url = "https://sts.example/v1/token".to_string();
        auth_cred.client_id = "cid".to_string();
        auth_cred.client_secret = "sec".to_string();
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"auth-access","expires_in":60}"#,
        )]);
        let token =
            external_account_exchange(&auth_cred, "subj", &http, now).expect("auth exchange");
        assert_eq!(token.access_token, "auth-access");
        let seen = http.take_seen();
        let req = &seen[0];
        assert_eq!(req.url, "https://sts.example/v1/token");
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("cid:sec")
        );
        assert_eq!(
            header_value(&req.headers, "Authorization"),
            Some(expected_auth.as_str())
        );
        let form = form_pairs(req.body.as_ref().expect("body"));
        assert!(form_value(&form, "options").is_none());
        assert!(form_value(&form, "client_id").is_none());
        assert!(form_value(&form, "client_secret").is_none());

        let mut no_auth_cred = cred.clone();
        no_auth_cred.client_id = "cid".to_string();
        no_auth_cred.client_secret = String::new();
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"t","expires_in":60}"#,
        )]);
        external_account_exchange(&no_auth_cred, "subj", &http, now).expect("no auth");
        let seen = http.take_seen();
        assert!(header_value(&seen[0].headers, "Authorization").is_none());
        let form = form_pairs(seen[0].body.as_ref().expect("body"));
        assert!(form_value(&form, "options").is_none());

        for expires_in in [0_i64, -1] {
            let http = MockGoogleHttp::new(vec![response(
                200,
                &format!(r#"{{"access_token":"t","expires_in":{expires_in}}}"#),
            )]);
            assert_eq!(
                external_account_exchange(&cred, "subj", &http, now),
                Err(
                    "oauth2/google/externalaccount: got invalid expiry from security token service"
                        .to_string()
                )
            );
        }

        let http = MockGoogleHttp::new(vec![response(200, "not json")]);
        let err = external_account_exchange(&cred, "subj", &http, now).unwrap_err();
        assert!(
            err.starts_with(
                "oauth2/google: failed to unmarshal response body from Secure Token Server: "
            ),
            "{err}"
        );

        let http = MockGoogleHttp::new(vec![response(500, "boom")]);
        assert_eq!(
            external_account_exchange(&cred, "subj", &http, now),
            Err("oauth2/google: status code 500: boom".to_string())
        );

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"direct","token_type":"Bearer","expires_in":120}"#,
        )]);
        let form = vec![
            ("b".to_string(), "two words".to_string()),
            ("a".to_string(), "1".to_string()),
        ];
        let token = sts_exchange(&form, "https://sts.example/v1/token", &http)
            .expect("direct sts exchange");
        assert_eq!(token.access_token, "direct");
        assert_eq!(token.expires_in, 120);
        let seen = http.take_seen();
        let req = &seen[0];
        assert_eq!(req.body.as_deref(), Some(b"a=1&b=two+words".as_slice()));
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        assert_eq!(header_value(&req.headers, "Content-Length"), Some("15"));
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"t","expires_in":0}"#,
        )]);
        assert_eq!(
            sts_exchange(&form, "https://sts.example/v1/token", &http),
            Err(
                "oauth2/google/externalaccount: got invalid expiry from security token service"
                    .to_string()
            )
        );
    }

    #[test]
    fn sts_refresh_form_and_auth_styles() {
        use base64::Engine as _;
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"new-access","expires_in":100,"token_type":"Bearer","refresh_token":"rotated"}"#,
        )]);
        let token = sts_refresh(
            "old-refresh",
            "cid",
            "sec",
            "https://sts.example/token",
            1,
            &http,
        )
        .expect("refresh style 1");
        let after = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert_eq!(token.access_token, "new-access");
        assert_eq!(token.refresh_token, "rotated");
        assert_eq!(token.expires_in, 100);
        assert!(
            token.expires_at >= before + 100 && token.expires_at <= after + 100,
            "expires_at {}",
            token.expires_at
        );
        let seen = http.take_seen();
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, "https://sts.example/token");
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("cid:sec")
        );
        assert_eq!(
            header_value(&req.headers, "Authorization"),
            Some(expected_auth.as_str())
        );
        let form = form_pairs(req.body.as_ref().expect("body"));
        assert_eq!(form.len(), 2, "{form:?}");
        assert_eq!(form_value(&form, "grant_type"), Some("refresh_token"));
        assert_eq!(form_value(&form, "refresh_token"), Some("old-refresh"));

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"access-2","expires_in":30}"#,
        )]);
        sts_refresh(
            "old-2",
            "cid2",
            "sec2",
            "https://sts.example/token",
            2,
            &http,
        )
        .expect("refresh style 2");
        let seen = http.take_seen();
        let req = &seen[0];
        assert!(header_value(&req.headers, "Authorization").is_none());
        let form = form_pairs(req.body.as_ref().expect("body"));
        assert_eq!(form.len(), 4, "{form:?}");
        assert_eq!(form_value(&form, "grant_type"), Some("refresh_token"));
        assert_eq!(form_value(&form, "refresh_token"), Some("old-2"));
        assert_eq!(form_value(&form, "client_id"), Some("cid2"));
        assert_eq!(form_value(&form, "client_secret"), Some("sec2"));

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"access-0","expires_in":30}"#,
        )]);
        sts_refresh(
            "old-0",
            "cid0",
            "sec0",
            "https://sts.example/token",
            0,
            &http,
        )
        .expect("refresh style 0");
        let seen = http.take_seen();
        let req = &seen[0];
        assert!(header_value(&req.headers, "Authorization").is_none());
        let form = form_pairs(req.body.as_ref().expect("body"));
        assert_eq!(form_value(&form, "client_id"), Some("cid0"));
        assert_eq!(form_value(&form, "client_secret"), Some("sec0"));

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"access-none","expires_in":30}"#,
        )]);
        sts_refresh("old-none", "cid", "", "https://sts.example/token", 1, &http)
            .expect("refresh no secret");
        let seen = http.take_seen();
        assert!(header_value(&seen[0].headers, "Authorization").is_none());
        let seen = &seen[0];
        let form = form_pairs(seen.body.as_ref().expect("body"));
        assert_eq!(form.len(), 2, "{form:?}");

        for (body, expected) in [
            (
                r#"{"access_token":"t","expires_in":-1}"#,
                "oauth2/google: got invalid expiry from security token service",
            ),
            (
                "not json",
                "oauth2/google: failed to unmarshal response body from Secure Token Server: ",
            ),
        ] {
            let http = MockGoogleHttp::new(vec![response(200, body)]);
            let err = sts_refresh(
                "refresh",
                "cid",
                "sec",
                "https://sts.example/token",
                1,
                &http,
            )
            .unwrap_err();
            if expected.ends_with(": ") {
                assert!(err.starts_with(expected), "{err}");
            } else {
                assert_eq!(err, expected);
            }
        }

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"zero","expires_in":0}"#,
        )]);
        let token = sts_refresh(
            "refresh",
            "cid",
            "sec",
            "https://sts.example/token",
            1,
            &http,
        )
        .expect("zero expiry allowed for refresh");
        assert_eq!(token.access_token, "zero");
        assert_eq!(token.expires_in, 0);
    }

    #[test]
    fn impersonation_posts_json_and_parses_rfc3339() {
        let url = "https://iamcredentials.example/v1/projects/-/serviceAccounts/sa@example.com:generateAccessToken";
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"accessToken":"imp-token","expireTime":"2030-01-02T03:04:05Z"}"#,
        )]);
        let token = impersonate_access_token(
            url,
            "source-tok",
            1800,
            &["del-a".to_string(), "del-b".to_string()],
            &["scope-1".to_string(), "scope-2".to_string()],
            &http,
        )
        .expect("impersonation");
        assert_eq!(token.access_token, "imp-token");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_at, 1893553445);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, url);
        assert_eq!(req.max_body, 1 << 20);
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/json")
        );
        assert_eq!(
            header_value(&req.headers, "Authorization"),
            Some("Bearer source-tok")
        );
        let body: Value = serde_json::from_slice(req.body.as_ref().expect("json body")).unwrap();
        assert_eq!(body["delegates"], serde_json::json!(["del-a", "del-b"]));
        assert_eq!(body["lifetime"], "1800s");
        assert_eq!(body["scope"], serde_json::json!(["scope-1", "scope-2"]));

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"accessToken":"t2","expireTime":"2030-01-02T03:04:05Z"}"#,
        )]);
        impersonate_access_token(url, "src", 0, &[], &[], &http).expect("default lifetime");
        let seen = http.take_seen();
        let body: Value =
            serde_json::from_slice(seen[0].body.as_ref().expect("json body")).unwrap();
        assert_eq!(body["lifetime"], "3600s");
        assert!(body.get("delegates").is_none());
        assert!(body.get("scope").is_none());

        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"accessToken":"t","expireTime":"not-a-date"}"#,
        )]);
        let err = impersonate_access_token(url, "src", 3600, &[], &[], &http).unwrap_err();
        assert!(
            err.starts_with("oauth2/google: unable to parse expiry: "),
            "{err}"
        );
        let http = MockGoogleHttp::new(vec![response(403, "denied")]);
        assert_eq!(
            impersonate_access_token(url, "src", 3600, &[], &[], &http),
            Err("oauth2/google: status code 403: denied".to_string())
        );
        let http = MockGoogleHttp::new(vec![response(200, "not-json")]);
        let err = impersonate_access_token(url, "src", 3600, &[], &[], &http).unwrap_err();
        assert!(
            err.starts_with("oauth2/google: unable to parse response: "),
            "{err}"
        );

        assert_eq!(
            parse_rfc3339_unix("2030-01-02T03:04:05Z").unwrap(),
            1893553445
        );
        assert_eq!(
            parse_rfc3339_unix("2030-01-02T03:04:05.123456789Z").unwrap(),
            1893553445
        );
        assert_eq!(
            parse_rfc3339_unix("2030-01-02T04:04:05+01:00").unwrap(),
            1893553445
        );
        assert_eq!(
            parse_rfc3339_unix("2030-01-01T22:04:05-05:00").unwrap(),
            1893553445
        );
        assert!(parse_rfc3339_unix("2023-02-29T00:00:00Z").is_err());
        assert!(parse_rfc3339_unix("2024-02-29T00:00:00Z").is_ok());
        assert!(parse_rfc3339_unix("2030-01-02 03:04:05Z").is_err());
        assert!(parse_rfc3339_unix("2030-01-02T03:04:05").is_err());
    }

    fn aws_source() -> AwsCredentialSource {
        AwsCredentialSource {
            environment_id: "aws1".to_string(),
            region_url: "http://metadata.example/latest/meta-data/placement/availability-zone"
                .to_string(),
            url: "http://metadata.example/latest/meta-data/iam/security-credentials".to_string(),
            regional_cred_verification_url:
                "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
                    .to_string(),
            imdsv2_session_token_url: "http://metadata.example/latest/api/token".to_string(),
        }
    }

    fn clear_aws_env_vars() -> Vec<EnvRestore> {
        [
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        ]
        .into_iter()
        .map(|key| EnvRestore::set(key, None))
        .collect()
    }

    #[test]
    fn aws_environment_id_version_is_validated() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _region = EnvRestore::set("AWS_REGION", Some("us-east-1"));
        let _access = EnvRestore::set("AWS_ACCESS_KEY_ID", Some("AKID"));
        let _secret = EnvRestore::set("AWS_SECRET_ACCESS_KEY", Some("SECRET"));

        let mut source = aws_source();
        let (region, credentials) =
            aws_region_and_credentials(&source, &MockGoogleHttp::new(Vec::new()))
                .expect("aws1 is valid");
        assert_eq!(region, "us-east-1");
        assert_eq!(credentials.access_key_id, "AKID");
        assert_eq!(credentials.secret_access_key, "SECRET");
        assert_eq!(credentials.session_token, None);

        source.environment_id = "aws2".to_string();
        let expected =
            "oauth2/google/externalaccount: aws version '2' is not supported in the current build";
        assert_eq!(
            aws_region_and_credentials(&source, &MockGoogleHttp::new(Vec::new())),
            Err(expected.to_string())
        );
        assert_eq!(
            aws_subject_token(&source, "aud", &MockGoogleHttp::new(Vec::new()), 0),
            Err(expected.to_string())
        );
    }

    #[test]
    fn aws_region_prefers_env_then_region_url_then_errors() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _access = EnvRestore::set("AWS_ACCESS_KEY_ID", Some("AKID"));
        let _secret = EnvRestore::set("AWS_SECRET_ACCESS_KEY", Some("SECRET"));
        let source = aws_source();

        {
            let _region = EnvRestore::set("AWS_REGION", Some("us-west-1"));
            let _default = EnvRestore::set("AWS_DEFAULT_REGION", Some("us-east-2"));
            let http = MockGoogleHttp::new(vec![response(200, "ignored")]);
            let (region, _) = aws_region_and_credentials(&source, &http).expect("env region");
            assert_eq!(region, "us-west-1");
            assert!(http.take_seen().is_empty());
        }

        {
            let _default = EnvRestore::set("AWS_DEFAULT_REGION", Some("us-east-2"));
            let http = MockGoogleHttp::new(vec![response(200, "ignored")]);
            let (region, _) = aws_region_and_credentials(&source, &http).expect("default region");
            assert_eq!(region, "us-east-2");
            assert!(http.take_seen().is_empty());
        }

        {
            // Env credentials are present, but the region is absent, so the
            // metadata server is used and its IMDSv2 token is attached.
            let http = MockGoogleHttp::new(vec![
                response(200, "imds-token"),
                response(200, "us-east-2b\n"),
            ]);
            let (region, _) = aws_region_and_credentials(&source, &http).expect("region url");
            assert_eq!(region, "us-east-2");
            let seen = http.take_seen();
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[0].method, "PUT");
            assert_eq!(seen[0].url, source.imdsv2_session_token_url);
            assert_eq!(seen[1].method, "GET");
            assert_eq!(seen[1].url, source.region_url);
            assert_eq!(
                header_value(&seen[1].headers, "X-aws-ec2-metadata-token"),
                Some("imds-token")
            );
            assert_eq!(seen[1].timeout, Duration::from_secs(30));
            assert_eq!(seen[1].max_body, ADC_METADATA_BODY_CAP);
        }

        {
            let mut empty = source.clone();
            empty.region_url = String::new();
            let http = MockGoogleHttp::new(vec![response(200, "imds-token")]);
            assert_eq!(
                aws_region_and_credentials(&empty, &http),
                Err("oauth2/google/externalaccount: unable to determine AWS region".to_string())
            );
            let seen = http.take_seen();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].method, "PUT");
            assert_eq!(seen[0].url, source.imdsv2_session_token_url);
        }

        {
            let http = MockGoogleHttp::new(vec![
                response(200, "imds-token"),
                response(404, "missing-region"),
            ]);
            assert_eq!(
                aws_region_and_credentials(&source, &http),
                Err(
                    "oauth2/google/externalaccount: unable to retrieve AWS region - missing-region"
                        .to_string()
                )
            );
            let seen = http.take_seen();
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[0].method, "PUT");
            assert_eq!(seen[1].url, source.region_url);
        }
    }

    #[test]
    fn aws_metadata_gets_carry_imdsv2_token_when_needed() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let source = aws_source();
        let http = MockGoogleHttp::new(vec![
            response(200, "session-token-1"),
            response(200, "my-role"),
            response(
                200,
                r#"{"AccessKeyId":"IMDS-AKID","SecretAccessKey":"IMDS-SECRET","Token":"IMDS-TOKEN"}"#,
            ),
            response(200, "us-east-2b\n"),
        ]);
        let (region, credentials) =
            aws_region_and_credentials(&source, &http).expect("imds region and credentials");
        assert_eq!(region, "us-east-2");
        assert_eq!(credentials.access_key_id, "IMDS-AKID");
        let seen = http.take_seen();
        assert_eq!(seen.len(), 4, "{seen:?}");
        assert_eq!(seen[0].method, "PUT");
        assert_eq!(seen[0].url, source.imdsv2_session_token_url);
        assert_eq!(seen[1].url, source.url);
        assert_eq!(seen[2].url, format!("{}/my-role", source.url));
        assert_eq!(seen[3].url, source.region_url);
        for request in &seen[1..] {
            assert_eq!(
                header_value(&request.headers, "X-aws-ec2-metadata-token"),
                Some("session-token-1"),
                "{request:?}"
            );
        }
    }

    #[test]
    fn aws_complete_env_skips_imdsv2_token_and_header() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _region = EnvRestore::set("AWS_REGION", Some("us-east-2"));
        let _access = EnvRestore::set("AWS_ACCESS_KEY_ID", Some("AKID"));
        let _secret = EnvRestore::set("AWS_SECRET_ACCESS_KEY", Some("SECRET"));
        let source = aws_source();
        assert!(!source.imdsv2_session_token_url.is_empty());

        let http = MockGoogleHttp::new(Vec::new());
        let escaped =
            aws_subject_token(&source, "aud", &http, 1_597_128_922).expect("subject token");
        assert!(http.take_seen().is_empty());
        let decoded = decode_form_component(&escaped);
        assert!(
            !decoded.to_ascii_lowercase().contains("metadata-token"),
            "{decoded}"
        );
    }

    #[test]
    fn aws_parsed_config_uses_aws_source_before_url_and_validates_version() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let parsed = parse_google_credentials(
            r#"{
                "type":"external_account",
                "audience":"aws-aud",
                "subject_token_type":"urn:ietf:params:oauth:token-type:jwt",
                "credential_source":{
                    "environment_id":"aws1",
                    "url":"http://metadata.example/latest/meta-data/iam/security-credentials",
                    "region_url":"http://metadata.example/latest/meta-data/placement/availability-zone",
                    "regional_cred_verification_url":"https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
                    "imdsv2_session_token_url":"http://metadata.example/latest/api/token"
                }
            }"#,
        )
        .expect("parse aws config");
        let GoogleCredentials::ExternalAccount(fields) = parsed else {
            panic!("expected external account");
        };
        assert!(fields.aws_credential_source.is_some());

        let http = MockGoogleHttp::new(vec![
            response(200, "imds-token"),
            response(200, "my-role"),
            response(
                200,
                r#"{"AccessKeyId":"AKID","SecretAccessKey":"SECRET","Token":"SESSION"}"#,
            ),
            response(200, "us-east-2b\n"),
        ]);
        let escaped = external_account_source_token(&fields, &http).expect("aws subject token");
        assert!(
            escaped.starts_with(
                "%7B%22url%22%3A%22https%3A%2F%2Fsts.us-east-2.amazonaws.com%3FAction%3DGetCallerIdentity%26Version%3D2011-06-15%22"
            ),
            "{escaped}"
        );
        assert!(!escaped.contains("my-role"));
        let decoded = decode_form_component(&escaped);
        let value: Value = serde_json::from_str(&decoded).expect("valid json");
        assert_eq!(
            value["url"],
            "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
        );
        assert_eq!(value["method"], "POST");
        assert!(
            decoded.contains(r#""key":"Authorization","value":"AWS4-HMAC-SHA256 Credential=AKID/"#),
            "{decoded}"
        );
        assert!(decoded.contains(r#""key":"X-Amz-Security-Token","value":"SESSION""#));
        assert!(!decoded.to_ascii_lowercase().contains("metadata-token"));

        let seen = http.take_seen();
        assert_eq!(seen.len(), 4, "{seen:?}");
        assert_eq!(seen[0].method, "PUT");
        assert_eq!(seen[0].url, "http://metadata.example/latest/api/token");
        assert_eq!(seen[1].method, "GET");
        assert_eq!(
            seen[1].url,
            "http://metadata.example/latest/meta-data/iam/security-credentials"
        );
        assert_eq!(
            seen[2].url,
            "http://metadata.example/latest/meta-data/iam/security-credentials/my-role"
        );
        assert_eq!(
            seen[3].url,
            "http://metadata.example/latest/meta-data/placement/availability-zone"
        );
        for request in &seen[1..] {
            assert_eq!(
                header_value(&request.headers, "X-aws-ec2-metadata-token"),
                Some("imds-token")
            );
        }

        let parsed_v2 = parse_google_credentials(
            r#"{
                "type":"external_account",
                "audience":"aws-aud",
                "subject_token_type":"urn:ietf:params:oauth:token-type:jwt",
                "credential_source":{
                    "environment_id":"aws2",
                    "url":"http://metadata.example/latest/meta-data/iam/security-credentials",
                    "region_url":"http://metadata.example/latest/meta-data/placement/availability-zone",
                    "regional_cred_verification_url":"https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
                    "imdsv2_session_token_url":"http://metadata.example/latest/api/token"
                }
            }"#,
        )
        .expect("parse aws2 config");
        let GoogleCredentials::ExternalAccount(fields_v2) = parsed_v2 else {
            panic!("expected external account");
        };
        let http = MockGoogleHttp::new(Vec::new());
        assert_eq!(
            external_account_source_token(&fields_v2, &http),
            Err(
                "oauth2/google/externalaccount: aws version '2' is not supported in the current build"
                    .to_string()
            )
        );
        assert!(http.take_seen().is_empty());

        for env_id in ["awsfoo", "AWS1"] {
            let fallthrough = parse_google_credentials(&format!(
                r#"{{
                    "type":"external_account",
                    "audience":"aws-aud",
                    "subject_token_type":"urn:ietf:params:oauth:token-type:jwt",
                    "credential_source":{{
                        "environment_id":"{env_id}",
                        "url":"http://metadata.example/subject-token",
                        "format":{{"type":"text"}}
                    }}
                }}"#
            ))
            .expect("parse non-aws environment id");
            let GoogleCredentials::ExternalAccount(fields) = fallthrough else {
                panic!("expected external account");
            };
            assert!(
                fields.aws_credential_source.is_none(),
                "{env_id} should fall through"
            );
            let http = MockGoogleHttp::new(vec![response(200, "url-token")]);
            assert_eq!(
                external_account_source_token(&fields, &http),
                Ok("url-token".to_string())
            );
            let seen = http.take_seen();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].url, "http://metadata.example/subject-token");
        }
    }

    #[test]
    fn aws_env_credentials_avoid_imds() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _region = EnvRestore::set("AWS_REGION", Some("us-west-1"));
        let _access = EnvRestore::set("AWS_ACCESS_KEY_ID", Some("ENV-AKID"));
        let _secret = EnvRestore::set("AWS_SECRET_ACCESS_KEY", Some("ENV-SECRET"));
        let source = aws_source();

        let http = MockGoogleHttp::new(Vec::new());
        let (region, credentials) = aws_region_and_credentials(&source, &http).expect("env creds");
        assert_eq!(region, "us-west-1");
        assert_eq!(credentials.access_key_id, "ENV-AKID");
        assert_eq!(credentials.secret_access_key, "ENV-SECRET");
        assert_eq!(credentials.session_token, None);
        assert!(http.take_seen().is_empty());

        let _token = EnvRestore::set("AWS_SESSION_TOKEN", Some("ENV-TOKEN"));
        let http = MockGoogleHttp::new(Vec::new());
        let (_, credentials) =
            aws_region_and_credentials(&source, &http).expect("env creds with token");
        assert_eq!(credentials.session_token.as_deref(), Some("ENV-TOKEN"));
        assert!(http.take_seen().is_empty());
    }

    #[test]
    fn aws_imds_v2_token_and_missing_credentials() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _region = EnvRestore::set("AWS_REGION", Some("us-east-1"));
        let source = aws_source();

        let http = MockGoogleHttp::new(vec![
            response(200, "session-token-1"),
            response(200, "my-role"),
            response(
                200,
                r#"{"AccessKeyId":"IMDS-AKID","SecretAccessKey":"IMDS-SECRET","Token":"IMDS-TOKEN"}"#,
            ),
        ]);
        let (region, credentials) =
            aws_region_and_credentials(&source, &http).expect("imdsv2 creds");
        assert_eq!(region, "us-east-1");
        assert_eq!(credentials.access_key_id, "IMDS-AKID");
        assert_eq!(credentials.secret_access_key, "IMDS-SECRET");
        assert_eq!(credentials.session_token.as_deref(), Some("IMDS-TOKEN"));
        let seen = http.take_seen();
        assert_eq!(seen.len(), 3, "{seen:?}");
        assert_eq!(seen[0].method, "PUT");
        assert_eq!(seen[0].url, source.imdsv2_session_token_url);
        assert_eq!(
            header_value(&seen[0].headers, "X-aws-ec2-metadata-token-ttl-seconds"),
            Some("300")
        );
        assert!(seen[0].body.is_none());
        assert_eq!(seen[1].method, "GET");
        assert_eq!(seen[1].url, source.url);
        assert_eq!(
            header_value(&seen[1].headers, "X-aws-ec2-metadata-token"),
            Some("session-token-1")
        );
        assert_eq!(seen[2].method, "GET");
        assert_eq!(seen[2].url, format!("{}/my-role", source.url));
        assert_eq!(
            header_value(&seen[2].headers, "X-aws-ec2-metadata-token"),
            Some("session-token-1")
        );

        let http = MockGoogleHttp::new(vec![response(403, "token denied")]);
        assert_eq!(
            aws_region_and_credentials(&source, &http),
            Err(
                "oauth2/google/externalaccount: unable to retrieve AWS session token - token denied"
                    .to_string()
            )
        );
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].method, "PUT");

        let mut no_token_source = source.clone();
        no_token_source.imdsv2_session_token_url = String::new();
        let http = MockGoogleHttp::new(vec![response(200, "my-role"), response(200, "{}")]);
        assert_eq!(
            aws_region_and_credentials(&no_token_source, &http),
            Err("oauth2/google/externalaccount: missing AccessKeyId credential".to_string())
        );

        let http = MockGoogleHttp::new(vec![
            response(200, "my-role"),
            response(200, r#"{"AccessKeyId":"ONLY-KEY"}"#),
        ]);
        assert_eq!(
            aws_region_and_credentials(&no_token_source, &http),
            Err("oauth2/google/externalaccount: missing SecretAccessKey credential".to_string())
        );

        let mut no_cred_url = no_token_source.clone();
        no_cred_url.url = String::new();
        let http = MockGoogleHttp::new(Vec::new());
        assert_eq!(
            aws_region_and_credentials(&no_cred_url, &http),
            Err(
                "oauth2/google/externalaccount: unable to determine the AWS metadata server security credentials endpoint"
                    .to_string()
            )
        );
        assert!(http.take_seen().is_empty());

        let mut bad_role_url = aws_source();
        bad_role_url.imdsv2_session_token_url = String::new();
        let http = MockGoogleHttp::new(vec![response(404, "Not Found")]);
        assert_eq!(
            aws_region_and_credentials(&bad_role_url, &http),
            Err(
                "oauth2/google/externalaccount: unable to retrieve AWS role name - Not Found"
                    .to_string()
            )
        );

        let http = MockGoogleHttp::new(vec![response(200, "my-role"), response(404, "Not Found")]);
        assert_eq!(
            aws_region_and_credentials(&bad_role_url, &http),
            Err(
                "oauth2/google/externalaccount: unable to retrieve AWS security credentials - Not Found"
                    .to_string()
            )
        );
    }

    #[test]
    fn aws_subject_token_matches_go_sorted_escaped_json() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env = clear_aws_env_vars();
        let _region = EnvRestore::set("AWS_REGION", Some("us-east-2"));
        let _access = EnvRestore::set("AWS_ACCESS_KEY_ID", Some("AKIDEXAMPLE"));
        let _secret = EnvRestore::set(
            "AWS_SECRET_ACCESS_KEY",
            Some("secret"),
        );
        let _token = EnvRestore::set("AWS_SESSION_TOKEN", Some("session-token"));

        let source = aws_source();
        let audience = "aud space/path";
        let http = MockGoogleHttp::new(Vec::new());
        let escaped =
            aws_subject_token(&source, audience, &http, 1_597_128_922).expect("subject token");
        assert!(http.take_seen().is_empty());
        assert!(
            escaped.starts_with(
                "%7B%22url%22%3A%22https%3A%2F%2Fsts.us-east-2.amazonaws.com%3FAction%3DGetCallerIdentity%26Version%3D2011-06-15%22%2C%22method%22%3A%22POST%22%2C%22headers%22%3A%5B"
            ),
            "{escaped}"
        );
        assert!(escaped.contains("aud+space%2Fpath"), "{escaped}");
        assert!(!escaped.contains(' '));

        let decoded = decode_form_component(&escaped);
        assert!(
            decoded.starts_with(
                r#"{"url":"https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15","method":"POST","headers":["#
            ),
            "{decoded}"
        );
        let value: Value = serde_json::from_str(&decoded).expect("valid json");
        assert_eq!(
            value["url"],
            "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
        );
        assert_eq!(value["method"], "POST");
        let headers = value["headers"].as_array().expect("headers array");
        let pairs: Vec<(String, String)> = headers
            .iter()
            .map(|header| {
                assert_eq!(
                    header
                        .as_object()
                        .expect("header object")
                        .keys()
                        .collect::<Vec<_>>(),
                    ["key", "value"]
                );
                (
                    header["key"].as_str().expect("key").to_string(),
                    header["value"].as_str().expect("value").to_string(),
                )
            })
            .collect();
        let names: Vec<&str> = pairs.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(
            names,
            [
                "Authorization",
                "Host",
                "X-Amz-Date",
                "X-Amz-Security-Token",
                "X-Goog-Cloud-Target-Resource",
            ]
        );
        let mut sorted = pairs.clone();
        sorted.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        assert_eq!(pairs, sorted);
        assert_eq!(
            header_value(&pairs, "Host"),
            Some("sts.us-east-2.amazonaws.com")
        );
        assert_eq!(header_value(&pairs, "X-Amz-Date"), Some("20200811T065522Z"));
        assert_eq!(
            header_value(&pairs, "X-Amz-Security-Token"),
            Some("session-token")
        );
        assert_eq!(
            header_value(&pairs, "X-Goog-Cloud-Target-Resource"),
            Some(audience)
        );
        let authorization = header_value(&pairs, "Authorization").expect("authorization");
        assert!(
            authorization.starts_with(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20200811/us-east-2/sts/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token;x-goog-cloud-target-resource, Signature="
            ),
            "{authorization}"
        );

        let no_audience = decode_form_component(
            &aws_subject_token(&source, "", &http, 1_597_128_922).expect("no audience token"),
        );
        assert!(!no_audience.contains("X-Goog-Cloud-Target-Resource"));
        assert!(!no_audience.contains("x-goog-cloud-target-resource"));

        let mut cred = external_fields();
        cred.audience = "dispatch-aud".to_string();
        cred.credential_source.file = String::new();
        cred.credential_source.environment_id = "aws1".to_string();
        cred.aws_credential_source = Some(source);
        let dispatched = decode_form_component(
            &external_account_source_token(&cred, &http).expect("aws dispatch"),
        );
        assert!(
            dispatched.starts_with(
                r#"{"url":"https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15","method":"POST","headers":["#
            ),
            "{dispatched}"
        );
        assert!(dispatched.contains(r#""X-Goog-Cloud-Target-Resource","value":"dispatch-aud""#));
    }

    #[test]
    fn dispatch_authorized_user_refreshes_and_rotates_refresh_token() {
        let now = 1_700_000_000i64;
        let creds = parse_google_credentials(
            r#"{
                "type":"authorized_user",
                "client_id":"cid",
                "client_secret":"csecret",
                "refresh_token":"old-refresh",
                "token_url":"https://oauth2.example/token",
                "quota_project_id":"q"
            }"#,
        )
        .expect("authorized user parses");
        assert_eq!(creds.token_source_kind(), "authorized_user");
        assert!(creds.sa_fields().is_none());
        let http = MockGoogleHttp::new(vec![
            response(
                200,
                r#"{"access_token":"access-1","expires_in":1200,"token_type":"Bearer","refresh_token":"rotated-refresh","scope":"scope-a"}"#,
            ),
            response(
                200,
                r#"{"access_token":"access-2","expires_in":600,"token_type":"Bearer"}"#,
            ),
        ]);
        let token = token_for_credentials(&creds, &http, now).expect("authorized user refreshes");
        assert_eq!(token.access_token, "access-1");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.refresh_token, "rotated-refresh");
        assert_eq!(token.expires_in, 1200);
        assert_eq!(token.expires_at, now + 1200);
        assert_eq!(token.scope, "scope-a");
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, "https://oauth2.example/token");
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        assert!(header_value(&req.headers, "Authorization").is_none());
        let form = form_pairs(req.body.as_ref().expect("form body"));
        assert_eq!(form.len(), 4, "{form:?}");
        assert_eq!(form_value(&form, "grant_type"), Some("refresh_token"));
        assert_eq!(form_value(&form, "refresh_token"), Some("old-refresh"));
        assert_eq!(form_value(&form, "client_id"), Some("cid"));
        assert_eq!(form_value(&form, "client_secret"), Some("csecret"));

        let token = token_for_credentials(&creds, &http, now).expect("second refresh");
        assert_eq!(token.access_token, "access-2");
        assert_eq!(
            token.refresh_token, "old-refresh",
            "no rotated token keeps the configured refresh token"
        );
        assert_eq!(http.take_seen()[0].url, "https://oauth2.example/token");

        let default_url =
            parse_google_credentials(r#"{"type":"authorized_user","refresh_token":"r"}"#)
                .expect("default endpoint creds");
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"a","expires_in":10}"#,
        )]);
        token_for_credentials(&default_url, &http, now).expect("default endpoint refresh");
        assert_eq!(
            http.take_seen()[0].url,
            "https://oauth2.googleapis.com/token"
        );
    }

    #[test]
    fn dispatch_external_account_runs_source_sts_and_impersonation() {
        let now = 1_700_000_000i64;
        let dir = temp_home("ext-dispatch");
        let subject_path = dir.join("subject.txt");
        fs::write(&subject_path, "subject-123").expect("write subject token");
        let subject_file = subject_path.to_str().expect("utf8 path").to_string();

        let mut cred = external_fields();
        let audience = cred.audience.clone();
        cred.token_url = "https://sts.example/v1/token".to_string();
        cred.scopes = vec!["scope-a".to_string(), "scope-b".to_string()];
        cred.service_account_impersonation_url =
            "https://iamcredentials.example/v1/projects/-/serviceAccounts/sa@example.com:generateAccessToken"
                .to_string();
        cred.service_account_impersonation = ImpersonationConfig {
            token_lifetime_seconds: 1800,
            delegates: vec!["del-1".to_string()],
        };
        cred.credential_source.file = subject_file.clone();
        cred.credential_source.format.r#type = "text".to_string();
        let creds = GoogleCredentials::ExternalAccount(Box::new(cred));
        assert_eq!(creds.token_source_kind(), "external_account");
        let http = MockGoogleHttp::new(vec![
            response(
                200,
                r#"{"access_token":"sts-access","token_type":"Bearer","expires_in":3600,"refresh_token":"sts-refresh"}"#,
            ),
            response(
                200,
                r#"{"accessToken":"imp-access","expireTime":"2030-01-02T03:04:05Z"}"#,
            ),
            response(
                200,
                r#"{"access_token":"plain-access","token_type":"Mac","expires_in":60,"refresh_token":"plain-refresh"}"#,
            ),
        ]);
        let token = token_for_credentials(&creds, &http, now).expect("external account");
        assert_eq!(token.access_token, "imp-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_at, 1893553445);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 2);
        let sts = &seen[0];
        assert_eq!(sts.method, "POST");
        assert_eq!(sts.url, "https://sts.example/v1/token");
        assert_eq!(
            header_value(&sts.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        assert!(header_value(&sts.headers, "x-goog-api-client").is_some());
        assert!(header_value(&sts.headers, "Authorization").is_none());
        let form = form_pairs(sts.body.as_ref().expect("sts form"));
        assert_eq!(form_value(&form, "audience"), Some(audience.as_str()));
        assert_eq!(
            form_value(&form, "grant_type"),
            Some("urn:ietf:params:oauth:grant-type:token-exchange")
        );
        assert_eq!(
            form_value(&form, "requested_token_type"),
            Some("urn:ietf:params:oauth:token-type:access_token")
        );
        assert_eq!(
            form_value(&form, "subject_token_type"),
            Some("urn:ietf:params:oauth:token-type:jwt")
        );
        assert_eq!(form_value(&form, "subject_token"), Some("subject-123"));
        assert_eq!(
            form_value(&form, "scope"),
            Some("scope-a scope-b"),
            "STS exchange uses explicit file scopes joined by a space"
        );
        let imp = &seen[1];
        assert_eq!(
            imp.url,
            "https://iamcredentials.example/v1/projects/-/serviceAccounts/sa@example.com:generateAccessToken"
        );
        assert_eq!(
            header_value(&imp.headers, "Authorization"),
            Some("Bearer sts-access")
        );
        let body: Value =
            serde_json::from_slice(imp.body.as_ref().expect("impersonation body")).unwrap();
        assert_eq!(body["delegates"], serde_json::json!(["del-1"]));
        assert_eq!(body["lifetime"], "1800s");
        assert_eq!(body["scope"], serde_json::json!(["scope-a", "scope-b"]));

        let mut plain = external_fields();
        plain.token_url = "https://sts.example/v1/token".to_string();
        plain.scopes = vec!["scope-a".to_string(), "scope-b".to_string()];
        plain.credential_source.file = subject_file;
        plain.credential_source.format.r#type = "text".to_string();
        let plain = GoogleCredentials::ExternalAccount(Box::new(plain));
        let token = token_for_credentials(&plain, &http, now).expect("plain external account");
        assert_eq!(token.access_token, "plain-access");
        assert_eq!(token.token_type, "Mac");
        assert_eq!(token.refresh_token, "plain-refresh");
        assert_eq!(token.expires_at, now + 60);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let form = form_pairs(seen[0].body.as_ref().expect("sts form"));
        assert_eq!(form_value(&form, "scope"), Some("scope-a scope-b"));
    }

    #[test]
    fn dispatch_external_account_defaults_to_cloud_platform_scopes() {
        let now = 1_700_000_000i64;
        let dir = temp_home("ext-default-scope");
        let subject_path = dir.join("subject.txt");
        fs::write(&subject_path, "subject-default").expect("write subject token");
        let subject_file = subject_path.to_str().expect("utf8 path").to_string();

        let mut cred = external_fields();
        cred.token_url = "https://sts.example/v1/token".to_string();
        cred.service_account_impersonation_url =
            "https://iamcredentials.example/v1/projects/-/serviceAccounts/sa@example.com:generateAccessToken"
                .to_string();
        cred.credential_source.file = subject_file;
        cred.credential_source.format.r#type = "text".to_string();
        assert!(cred.scopes.is_empty(), "standard ADC file has no scopes");
        let creds = GoogleCredentials::ExternalAccount(Box::new(cred));
        let http = MockGoogleHttp::new(vec![
            response(
                200,
                r#"{"access_token":"sts-access","token_type":"Bearer","expires_in":3600}"#,
            ),
            response(
                200,
                r#"{"accessToken":"imp-access","expireTime":"2030-01-02T03:04:05Z"}"#,
            ),
        ]);
        let token =
            token_for_credentials(&creds, &http, now).expect("default-scope external account");
        assert_eq!(token.access_token, "imp-access");
        let seen = http.take_seen();
        assert_eq!(seen.len(), 2);
        let form = form_pairs(seen[0].body.as_ref().expect("sts form"));
        assert_eq!(
            form_value(&form, "scope"),
            Some("https://www.googleapis.com/auth/cloud-platform"),
            "standard external_account STS exchange defaults to cloud-platform"
        );
        let body: Value =
            serde_json::from_slice(seen[1].body.as_ref().expect("impersonation body")).unwrap();
        assert_eq!(
            body["scope"],
            serde_json::json!(["https://www.googleapis.com/auth/cloud-platform"]),
            "impersonation requests cloud-platform when the file has no scopes"
        );

        let mut plain = external_fields();
        plain.token_url = "https://sts.example/v1/token".to_string();
        plain.credential_source.file = dir.join("subject.txt").to_str().expect("utf8").to_string();
        plain.credential_source.format.r#type = "text".to_string();
        assert!(plain.scopes.is_empty());
        let plain = GoogleCredentials::ExternalAccount(Box::new(plain));
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"plain-access","token_type":"Bearer","expires_in":60}"#,
        )]);
        let token = token_for_credentials(&plain, &http, now)
            .expect("plain default-scope external account");
        assert_eq!(token.access_token, "plain-access");
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let form = form_pairs(seen[0].body.as_ref().expect("sts form"));
        assert_eq!(
            form_value(&form, "scope"),
            Some("https://www.googleapis.com/auth/cloud-platform"),
            "non-impersonated standard external_account STS exchange defaults to cloud-platform"
        );
    }

    #[test]
    fn dispatch_external_account_authorized_user_uses_basic_auth_and_rotates() {
        use base64::Engine as _;
        let now = 1_700_000_000i64;
        let creds = parse_google_credentials(
            r#"{
                "type":"external_account_authorized_user",
                "audience":"//iam.googleapis.com/locations/global/workforcePools/p/providers/x",
                "refresh_token":"eau-old",
                "token_url":"https://sts.example/v1/oauthtoken",
                "client_id":"cid",
                "client_secret":"csecret"
            }"#,
        )
        .expect("external account authorized user parses");
        assert_eq!(
            creds.token_source_kind(),
            "external_account_authorized_user"
        );
        let http = MockGoogleHttp::new(vec![
            response(
                200,
                r#"{"access_token":"eau-access","token_type":"mac","expires_in":90,"refresh_token":"eau-rotated"}"#,
            ),
            response(
                200,
                r#"{"access_token":"eau-access-2","token_type":"mac","expires_in":90}"#,
            ),
        ]);
        let token = token_for_credentials(&creds, &http, now).expect("eau refresh");
        assert_eq!(token.access_token, "eau-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.refresh_token, "eau-rotated");
        assert_eq!(token.expires_in, 90);
        assert_eq!(token.expires_at, now + 90);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, "https://sts.example/v1/oauthtoken");
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        let expected_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("cid:csecret")
        );
        assert_eq!(
            header_value(&req.headers, "Authorization"),
            Some(expected_auth.as_str())
        );
        let form = form_pairs(req.body.as_ref().expect("form body"));
        assert_eq!(form.len(), 2, "{form:?}");
        assert_eq!(form_value(&form, "grant_type"), Some("refresh_token"));
        assert_eq!(form_value(&form, "refresh_token"), Some("eau-old"));

        let token = token_for_credentials(&creds, &http, now).expect("second eau refresh");
        assert_eq!(token.access_token, "eau-access-2");
        assert_eq!(token.refresh_token, "eau-old");
    }

    #[test]
    fn dispatch_impersonated_sources_recursively_then_impersonates() {
        let now = 1_700_000_000i64;
        let creds = parse_google_credentials(
            r#"{
                "type":"impersonated_service_account",
                "service_account_impersonation_url":"https://iam.example/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken",
                "delegates":["d1"],
                "service_account_impersonation":{"token_lifetime_seconds":900},
                "source_credentials":{
                    "type":"authorized_user",
                    "client_id":"cid",
                    "client_secret":"sec",
                    "refresh_token":"src-refresh",
                    "token_url":"https://oauth2.example/token"
                }
            }"#,
        )
        .expect("impersonated parses");
        assert_eq!(creds.token_source_kind(), "impersonated_service_account");
        let http = MockGoogleHttp::new(vec![
            response(
                200,
                r#"{"access_token":"source-access","token_type":"Bearer","expires_in":3600}"#,
            ),
            response(
                200,
                r#"{"accessToken":"target-access","expireTime":"2030-01-02T03:04:05Z"}"#,
            ),
        ]);
        let token = token_for_credentials(&creds, &http, now).expect("impersonated token");
        assert_eq!(token.access_token, "target-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_at, 1893553445);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].url, "https://oauth2.example/token");
        let form = form_pairs(seen[0].body.as_ref().expect("source refresh body"));
        assert_eq!(form_value(&form, "grant_type"), Some("refresh_token"));
        assert_eq!(form_value(&form, "refresh_token"), Some("src-refresh"));
        assert_eq!(
            seen[1].url,
            "https://iam.example/v1/projects/-/serviceAccounts/target@example.com:generateAccessToken"
        );
        assert_eq!(
            header_value(&seen[1].headers, "Authorization"),
            Some("Bearer source-access")
        );
        let body: Value =
            serde_json::from_slice(seen[1].body.as_ref().expect("impersonation body")).unwrap();
        assert_eq!(body["delegates"], serde_json::json!(["d1"]));
        assert_eq!(body["lifetime"], "900s");
        assert_eq!(
            body["scope"],
            serde_json::json!(["https://www.googleapis.com/auth/cloud-platform"]),
            "impersonated_service_account defaults to cloud-platform scope"
        );
    }

    #[test]
    fn dispatch_gdch_service_account_uses_jwt_flow() {
        use base64::Engine as _;
        const PEM: &str = include_str!("../tests/fixtures/vertex_test_private.pem");
        const PUB: &[u8] = include_bytes!("../tests/fixtures/vertex_test_rsa_pub.der");
        let now = 1_700_000_000i64;
        let raw = serde_json::json!({
            "type": "gdch_service_account",
            "client_email": "gdch@example.com",
            "private_key": PEM,
            "private_key_id": "kid-9",
            "token_uri": "https://gdch.example/token",
            "project_id": "gdch-proj"
        })
        .to_string();
        let creds = parse_google_credentials(&raw).expect("gdch parses");
        assert_eq!(creds.token_source_kind(), "gdch_service_account");
        assert!(creds.sa_fields().is_some());
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"gdch-access","token_type":"Bearer","expires_in":3600}"#,
        )]);
        let token = token_for_credentials(&creds, &http, now).expect("gdch token");
        assert_eq!(token.access_token, "gdch-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_at, now + 3600);
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        let req = &seen[0];
        assert_eq!(req.method, "POST");
        assert_eq!(req.url, "https://gdch.example/token");
        assert_eq!(
            header_value(&req.headers, "Content-Type"),
            Some("application/x-www-form-urlencoded")
        );
        let form = form_pairs(req.body.as_ref().expect("jwt form"));
        assert_eq!(
            form_value(&form, "grant_type"),
            Some("urn:ietf:params:oauth:grant-type:jwt-bearer")
        );
        let assertion = form_value(&form, "assertion").expect("assertion present");
        let parts: Vec<&str> = assertion.split('.').collect();
        assert_eq!(parts.len(), 3);
        let decode = |segment: &str| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(segment)
                .expect("base64url segment")
        };
        let header: Value = serde_json::from_slice(&decode(parts[0])).expect("header JSON");
        assert_eq!(header["alg"], "RS256");
        assert_eq!(header["typ"], "JWT");
        assert_eq!(header["kid"], "kid-9");
        let claims: Value = serde_json::from_slice(&decode(parts[1])).expect("claims JSON");
        assert_eq!(claims["iss"], "gdch@example.com");
        assert_eq!(
            claims["scope"],
            "https://www.googleapis.com/auth/cloud-platform"
        );
        assert_eq!(claims["aud"], "https://gdch.example/token");
        assert_eq!(claims["iat"], now - 10);
        assert_eq!(claims["exp"], now - 10 + 3600);
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let signature = decode(parts[2]);
        ring::signature::UnparsedPublicKey::new(&ring::signature::RSA_PKCS1_2048_8192_SHA256, PUB)
            .verify(signing_input.as_bytes(), &signature)
            .expect("JWT signature verifies");
    }

    #[test]
    fn dispatch_metadata_source_returns_metadata_token() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _host = EnvRestore::set("GCE_METADATA_HOST", Some("metadata.dispatch.test"));
        let now = 1_700_000_000i64;
        let creds = GoogleCredentials::Metadata(ComputeFields {
            quota_project_id: "meta-quota".to_string(),
        });
        assert_eq!(creds.token_source_kind(), "metadata");
        let http = MockGoogleHttp::new(vec![response(
            200,
            r#"{"access_token":"meta-access","expires_in":3600,"token_type":"Bearer"}"#,
        )]);
        let token = token_for_credentials(&creds, &http, now).expect("metadata token");
        assert_eq!(token.access_token, "meta-access");
        assert_eq!(token.token_type, "Bearer");
        assert_eq!(token.expires_at, now + 3600 - 225);
        assert_eq!(
            token.extras,
            vec![
                (
                    "oauth2.google.tokenSource".to_string(),
                    "compute-metadata".to_string(),
                ),
                (
                    "oauth2.google.serviceAccount".to_string(),
                    "default".to_string(),
                ),
            ]
        );
        let seen = http.take_seen();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].method, "GET");
        assert_eq!(
            seen[0].url,
            "http://metadata.dispatch.test/computeMetadata/v1/instance/service-accounts/default/token?scopes=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcloud-platform"
        );
        assert_eq!(
            header_value(&seen[0].headers, "Metadata-Flavor"),
            Some("Google")
        );
    }

    #[test]
    fn token_for_credentials_validation_errors_match_go() {
        let now = 1_700_000_000i64;
        let http = MockGoogleHttp::new(Vec::new());

        let user = parse_google_credentials(
            r#"{"type":"authorized_user","client_id":"cid","client_secret":"sec"}"#,
        )
        .expect("authorized user parses");
        assert_eq!(
            token_for_credentials(&user, &http, now),
            Err("oauth2: token expired and refresh token is not set".to_string())
        );

        let mut cred = external_fields();
        cred.audience = String::new();
        let ext = GoogleCredentials::ExternalAccount(Box::new(cred));
        assert_eq!(
            token_for_credentials(&ext, &http, now),
            Err("oauth2/google/externalaccount: Audience must be set".to_string())
        );

        let mut cred = external_fields();
        cred.credential_source = CredentialSource::default();
        cred.aws_credential_source = None;
        let ext = GoogleCredentials::ExternalAccount(Box::new(cred));
        assert_eq!(
            token_for_credentials(&ext, &http, now),
            Err(
                "oauth2/google/externalaccount: One of CredentialSource, SubjectTokenSupplier, or AwsSecurityCredentialsSupplier must be set"
                    .to_string()
            )
        );

        let mut aws = external_fields();
        aws.credential_source.file = String::new();
        aws.credential_source.environment_id = "aws2".to_string();
        aws.aws_credential_source = Some(AwsCredentialSource {
            environment_id: "aws2".to_string(),
            ..AwsCredentialSource::default()
        });
        let ext = GoogleCredentials::ExternalAccount(Box::new(aws));
        assert_eq!(
            token_for_credentials(&ext, &http, now),
            Err(
                "oauth2/google/externalaccount: aws version '2' is not supported in the current build"
                    .to_string()
            )
        );

        const FIRST: &str = "oauth2/google: Token should be created with fields to make it valid (`token` and `expiry`), or fields to allow it to refresh (`refresh_token`, `token_url`, `client_id`, `client_secret`).";
        const SECOND: &str = "oauth2/google: The credentials do not contain the necessary fields need to refresh the access token. You must specify refresh_token, token_url, client_id, and client_secret.";
        let valid: Value = serde_json::from_str(
            r#"{"type":"external_account_authorized_user","audience":"aud","refresh_token":"r","token_url":"https://sts.example/token","client_id":"cid","client_secret":"sec"}"#,
        )
        .unwrap();
        for field in ["refresh_token", "token_url", "client_id", "client_secret"] {
            let mut value = valid.clone();
            value.as_object_mut().unwrap().remove(field);
            let creds = parse_google_credentials(&value.to_string()).expect("partial eau parses");
            assert_eq!(
                token_for_credentials(&creds, &http, now),
                Err(FIRST.to_string()),
                "missing {field}"
            );
        }
        let incomplete = parse_google_credentials(
            r#"{"type":"external_account_authorized_user","audience":"aud"}"#,
        )
        .expect("incomplete eau parses");
        let GoogleCredentials::ExternalAccountAuthorizedUser(fields) = &incomplete else {
            panic!("expected external account authorized user");
        };
        assert_eq!(
            refresh_external_account_authorized_user(fields, &http, now),
            Err(SECOND.to_string())
        );
        assert!(
            http.take_seen().is_empty(),
            "validation failures perform no HTTP"
        );
    }
}
