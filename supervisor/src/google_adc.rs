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
//!   opens a browser, so such files fail here as `missing 'type' field in
//!   credentials` or an unknown credential type; there is no browser flow.
//! - The well-known ADC file is located from `HOME` (unix) or `APPDATA`
//!   (windows) only; Go falls back to the OS user database when `HOME` is
//!   unset, which the supervisor does not.
//! - A well-known file that exists but fails to parse falls through to
//!   the GCE metadata probe (pinned oracle behavior, diverging from Go's
//!   direct error return).
//! - `on_gce` probes the metadata server over HTTP only; no DNS lookup is
//!   performed.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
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
    let aws_credential_source = environment_id
        .to_ascii_lowercase()
        .starts_with("aws")
        .then(|| AwsCredentialSource {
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
    Ok(ExternalAccountFields {
        audience: string_value(raw.audience, "audience")?,
        subject_token_type: string_value(raw.subject_token_type, "subject_token_type")?,
        token_url: string_value(raw.token_url, "token_url")?,
        token_info_url: string_value(raw.token_info_url, "token_info_url")?,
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
        on_gce(&ReqwestGoogleHttp::new())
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
        expires_at: unix_now_secs() + parsed.expires_in - METADATA_EARLY_EXPIRY_SECS,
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
}
