//! Provider OAuth token exchanges for the `refresh-oauth` endpoint.
//!
//! Mirrors Go's `ConfigStore.exchangeWithProvider` dispatch
//! (`internal/config/store.go:1141`): copilot, openai, xai (grok), and
//! hyper have refresh exchanges; every other provider errors with
//! `OAuth refresh not supported for provider %s`. Each exchange
//! returns an `oauth.Token`-shaped JSON value (built by
//! [`token_value`]) that the caller writes back with `tokenFields`
//! semantics.
//!
//! Token-endpoint URLs resolve from environment overrides
//! (`CRUSH_OPENAI_TOKEN_URL`, `CRUSH_XAI_TOKEN_URL`,
//! `CRUSH_COPILOT_TOKEN_URL`, `HYPER_URL`) so tests can point the
//! supervisor at a loopback stub; production uses the inventoried Go
//! constants. `HYPER_URL` is Go's own override
//! (`internal/agent/hyper/provider.go:47`); the `CRUSH_*` names are
//! supervisor test seams replacing Go's package-var endpoint stubs
//! (`tokenEndpoint` in `internal/oauth/openai|grok/oauth.go`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

/// Serializes tests that point `CRUSH_COPILOT_TOKEN_URL` (and
/// sibling `_TOKEN_URL` seams) at loopback mocks: the env is
/// process-wide and `copilot_token_url` reads it per call.
#[cfg(test)]
pub(crate) static COPILOT_TOKEN_ENV_LOCK: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

/// OpenAI authorization server (Go `openai.Issuer`).
pub const OPENAI_ISSUER: &str = "https://auth.openai.com";
/// OpenAI OAuth client id (Go `openai.ClientID`).
pub const OPENAI_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
/// xAI OAuth client id (Go `grok.ClientID`, `grok/oauth.go:32`).
pub const XAI_CLIENT_ID: &str = "b1a00492-073a-47ea-816f-4c329264a828";
/// GitHub OAuth client id for the Copilot device flow
/// (Go `copilot.clientID`, `copilot/oauth.go:18`).
pub const COPILOT_CLIENT_ID: &str = "Iv1.b507a08c87ecfe98";
/// Go `oauth.SetExpiresAt` validity window: `expires_in` seconds from
/// now when positive.
fn set_expires_at(expires_in: i64, expires_at: i64) -> i64 {
    if expires_in > 0 {
        return now_unix() + expires_in;
    }
    if expires_at > 0 {
        return expires_at;
    }
    0
}

/// Go `oauth.SetExpiresIn`: seconds until `expires_at`.
fn set_expires_in(expires_at: i64) -> i64 {
    expires_at - now_unix()
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn env_or(name: &str, default: &str) -> String {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => v,
        _ => default.to_string(),
    }
}

pub(crate) fn openai_token_endpoint() -> String {
    env_or(
        "CRUSH_OPENAI_TOKEN_URL",
        &format!("{OPENAI_ISSUER}/oauth/token"),
    )
    .trim_end_matches('/')
    .to_string()
}

pub(crate) fn xai_token_endpoint() -> String {
    env_or("CRUSH_XAI_TOKEN_URL", "https://auth.x.ai/oauth2/token")
        .trim_end_matches('/')
        .to_string()
}

fn copilot_token_url() -> String {
    env_or(
        "CRUSH_COPILOT_TOKEN_URL",
        "https://api.github.com/copilot_internal/v2/token",
    )
    .trim_end_matches('/')
    .to_string()
}

fn hyper_base_url() -> String {
    env_or("HYPER_URL", "https://hyper.charm.land")
        .trim_end_matches('/')
        .to_string()
}

/// Builds the stored `oauth.Token` JSON the way Go marshals its
/// struct (`internal/oauth/token.go:29`): `access_token`,
/// `expires_in`, and `expires_at` are always present; `refresh_token`,
/// `id_token`, `account_id`, and `client` are `omitempty` and dropped
/// when empty. Field order follows the Go struct declaration.
pub(crate) fn token_value(
    access_token: &str,
    refresh_token: &str,
    id_token: &str,
    account_id: &str,
    expires_in: i64,
    expires_at: i64,
) -> Value {
    let mut m = Map::new();
    m.insert(
        "access_token".to_string(),
        Value::String(access_token.to_string()),
    );
    if !refresh_token.is_empty() {
        m.insert(
            "refresh_token".to_string(),
            Value::String(refresh_token.to_string()),
        );
    }
    if !id_token.is_empty() {
        m.insert("id_token".to_string(), Value::String(id_token.to_string()));
    }
    if !account_id.is_empty() {
        m.insert(
            "account_id".to_string(),
            Value::String(account_id.to_string()),
        );
    }
    m.insert("expires_in".to_string(), Value::Number(expires_in.into()));
    m.insert("expires_at".to_string(), Value::Number(expires_at.into()));
    Value::Object(m)
}

/// Go `%q` quoting for a string (`strconv.Quote`): double-quoted
/// with Go escapes — `\"`, `\\`, `\n`, `\r`, `\t`, `\xNN` for
/// control bytes, `\uXXXX`/`\UXXXXXXXX` for other non-printable
/// runes, printable runes as-is. The server's provider-key handler
/// delegates here so both endpoints share one implementation.
pub fn go_quote_str(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c if c.is_control() => {
                let cp = c as u32;
                if cp < 0x10000 {
                    out.push_str(&format!("\\u{cp:04x}"));
                } else {
                    out.push_str(&format!("\\U{cp:08x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Go `oauth.TokenExchangeError` text
/// (`internal/oauth/token.go:89`): `token exchange failed: status %d
/// body %q`, with Go `%q` quoting of the raw body.
fn exchange_error(status: u16, body: &str) -> String {
    format!(
        "token exchange failed: status {status} body {}",
        go_quote_str(body)
    )
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

/// Go bounds every token-response read at 1MiB
/// (`io.LimitReader(resp.Body, 1<<20)`) and surfaces read failures
/// as exchange errors (`read token response: %w`,
/// `openai/oauth.go:165`; hyper `read response: %w`).
const MAX_TOKEN_BODY: usize = 1 << 20;

pub(crate) async fn read_body(resp: reqwest::Response) -> Result<String, String> {
    let mut buf = Vec::new();
    let mut stream = resp.bytes_stream();
    use futures_util::StreamExt;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("read token response: {e}"))?;
        if buf.len() + chunk.len() > MAX_TOKEN_BODY {
            buf.extend_from_slice(&chunk[..MAX_TOKEN_BODY - buf.len()]);
            break;
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// Form-grant refresh shared by openai and xai (Go `requestToken` in
/// `internal/oauth/openai/oauth.go:147` / `grok/oauth.go:155`):
/// `application/x-www-form-urlencoded` POST with `grant_type`,
/// `refresh_token`, `client_id`; on success the response decodes as
/// `tokenResponse{access_token, refresh_token, id_token, expires_in}`.
/// An empty response refresh token keeps the previous one (both Go
/// `RefreshToken` funcs). `account_id` extraction from JWT claims is
/// openai-only (Go `openai.ParseJWTClaims`).
async fn form_refresh(
    endpoint: &str,
    client_id: &str,
    refresh_token: &str,
    extract_account: bool,
) -> Result<Value, String> {
    let mut form = String::new();
    let push = |form: &mut String, key: &str, val: &str| {
        if !form.is_empty() {
            form.push('&');
        }
        form.push_str(&form_encode(key));
        form.push('=');
        form.push_str(&form_encode(val));
    };
    push(&mut form, "grant_type", "refresh_token");
    push(&mut form, "refresh_token", refresh_token);
    push(&mut form, "client_id", client_id);

    let resp = client()
        .post(endpoint)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(form)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let body = read_body(resp).await?;
    if status != 200 {
        return Err(exchange_error(status, &body));
    }
    let v: Value =
        serde_json::from_str(&body).map_err(|e| format!("decode token response: {e}"))?;
    let str_field = |k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let access_token = str_field("access_token");
    if access_token.is_empty() {
        return Err("token response contained no access token".to_string());
    }
    let mut refresh = str_field("refresh_token");
    if refresh.is_empty() {
        refresh = refresh_token.to_string();
    }
    let id_token = str_field("id_token");
    let expires_in = v.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
    let expires_at = set_expires_at(expires_in, 0);
    let account_id = if extract_account {
        extract_openai_account_id(&id_token, &access_token)
    } else {
        String::new()
    };
    Ok(token_value(
        &access_token,
        &refresh,
        &id_token,
        &account_id,
        expires_in,
        expires_at,
    ))
}

/// URL-form encoding mirroring Go `url.Values.Encode` (query escape:
/// space as `+`, unreserved `[A-Za-z0-9-_.~]` literal).
pub(crate) fn form_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Go `openai.ParseJWTClaims` + `ExtractAccountID`
/// (`openai/oauth.go:209`): decode the JWT payload segment without
/// verifying; `chatgpt_account_id` wins over the nested
/// `https://api.openai.com/auth` claim. The ID token is tried first;
/// the access token is the fallback *only* when ID-token parsing
/// fails (Go: `if err != nil || claims == nil` — a successfully
/// parsed ID token with no account claim yields an empty account
/// and does NOT fall back).
fn extract_openai_account_id(id_token: &str, access_token: &str) -> String {
    match jwt_claims(id_token) {
        Some(claims) => account_from_claims(&claims),
        None => match jwt_claims(access_token) {
            Some(claims) => account_from_claims(&claims),
            None => String::new(),
        },
    }
}

/// Parses a JWT's payload claims, mirroring Go `ParseJWTClaims`:
/// the token must split into exactly 3 dot-separated segments with
/// a non-empty payload; the payload is base64url-decoded (RawURLEncoding,
/// then URLEncoding) and JSON-unmarshalled.
fn jwt_claims(token: &str) -> Option<Value> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 || parts[1].is_empty() {
        return None;
    }
    let payload = decode_base64url(parts[1])?;
    serde_json::from_slice(&payload).ok()
}

fn account_from_claims(claims: &Value) -> String {
    if let Some(v) = claims.get("chatgpt_account_id").and_then(Value::as_str)
        && !v.is_empty()
    {
        return v.to_string();
    }
    claims
        .get("https://api.openai.com/auth")
        .and_then(|a| a.get("chatgpt_account_id"))
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .unwrap_or_default()
}

fn decode_base64url(s: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(s)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(s))
        .ok()
}

/// Hyper exchange (Go `hyper.ExchangeToken`,
/// `internal/oauth/hyper/device.go:153`): JSON POST
/// `{"refresh_token": ...}` to `{base}/token/exchange` with
/// `User-Agent: crush`; the response unmarshals directly into
/// `oauth.Token` (unknown fields dropped, struct order preserved by
/// [`token_value`]), then `SetExpiresAt` runs.
async fn hyper_exchange(refresh_token: &str) -> Result<Value, String> {
    let url = format!("{}/token/exchange", hyper_base_url());
    let body = serde_json::json!({ "refresh_token": refresh_token }).to_string();
    let resp = client()
        .post(&url)
        .header("Content-Type", "application/json")
        .header("User-Agent", "crush")
        .body(body)
        .send()
        .await
        .map_err(|e| format!("execute request: {e}"))?;
    let status = resp.status().as_u16();
    let text = read_body(resp).await?;
    if status != 200 {
        return Err(exchange_error(status, &text));
    }
    // Go unmarshals directly into `oauth.Token`: a wrong-typed known
    // field is an unmarshal error, not a silent zero. Decode through
    // a typed wire struct (nulls accept as zero, unknown fields are
    // ignored by both decoders) and re-marshal with struct order.
    #[derive(serde::Deserialize)]
    struct HyperTokenWire {
        #[serde(default)]
        access_token: Option<String>,
        #[serde(default)]
        refresh_token: Option<String>,
        #[serde(default)]
        id_token: Option<String>,
        #[serde(default)]
        account_id: Option<String>,
        #[serde(default)]
        expires_in: Option<i64>,
        #[serde(default)]
        expires_at: Option<i64>,
        #[serde(default)]
        client: Option<Value>,
    }
    let wire: HyperTokenWire =
        serde_json::from_str(&text).map_err(|e| format!("unmarshal response: {e}"))?;
    let expires_in = wire.expires_in.unwrap_or(0);
    let expires_at_in = wire.expires_at.unwrap_or(0);
    let expires_at = set_expires_at(expires_in, expires_at_in);
    let mut tok = match token_value(
        &wire.access_token.unwrap_or_default(),
        &wire.refresh_token.unwrap_or_default(),
        &wire.id_token.unwrap_or_default(),
        &wire.account_id.unwrap_or_default(),
        expires_in,
        expires_at,
    ) {
        Value::Object(m) => m,
        _ => unreachable!(),
    };
    if let Some(client) = wire.client {
        tok.insert("client".to_string(), client);
    }
    Ok(Value::Object(tok))
}

/// Copilot refresh (Go `copilot.RefreshToken` →
/// `getCopilotToken`, `internal/oauth/copilot/oauth.go:149`): GET
/// the copilot token URL with `Authorization: Bearer <github token>`
/// (the stored refresh token) plus the VS Code header set; response
/// `{token, expires_at}` becomes `oauth.Token{access_token: token,
/// refresh_token: <github token>}` with `SetExpiresIn`. A 403 maps to
/// `ErrNotAvailable` ("github copilot not available"); other
/// non-200s wrap in `TokenExchangeError` as `copilot token request
/// failed: %w`.
pub(crate) async fn copilot_exchange(github_token: &str) -> Result<Value, String> {
    let mut req = client()
        .get(copilot_token_url())
        .header("Accept", "application/json")
        .header("Authorization", format!("Bearer {github_token}"));
    for (k, v) in [
        ("User-Agent", "GitHubCopilotChat/0.32.4"),
        ("Editor-Version", "vscode/1.105.1"),
        ("Editor-Plugin-Version", "copilot-chat/0.32.4"),
        ("Copilot-Integration-Id", "vscode-chat"),
    ] {
        req = req.header(k, v);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    let status = resp.status().as_u16();
    let text = read_body(resp).await?;
    if status == 403 {
        return Err("github copilot not available".to_string());
    }
    if status != 200 {
        return Err(format!(
            "copilot token request failed: {}",
            exchange_error(status, &text)
        ));
    }
    let v: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
    let token = v
        .get("token")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let expires_at = v.get("expires_at").and_then(Value::as_i64).unwrap_or(0);
    let expires_in = set_expires_in(expires_at);
    Ok(token_value(
        &token,
        github_token,
        "",
        "",
        expires_in,
        expires_at,
    ))
}

/// GitHub Copilot desktop-app key in the on-disk apps file (Go
/// `copilot.RefreshTokenFromDisk`, `internal/oauth/copilot/disk.go:23`):
/// `"github.com:" + clientID` with the `Iv1.…` client id from
/// `internal/oauth/copilot/oauth.go:18`.
const COPILOT_DISK_KEY: &str = "github.com:Iv1.b507a08c87ecfe98";

/// Reads the GitHub token the Copilot desktop app persisted on disk
/// (Go `copilot.RefreshTokenFromDisk`,
/// `internal/oauth/copilot/disk.go:10`), returning `Some(token)` iff
/// the file parses and its key is present — including an empty token
/// string, which Go reports as found `("", true)`.
///
/// Source inventory (Go has exactly ONE disk source — no `gh`
/// hosts.json, no VS Code secret storage, no env override beyond
/// the home var):
///
/// - unix: `$HOME/.config/github-copilot/apps.json` (`disk.go:34`;
///   literally `HOME`, not `XDG_CONFIG_HOME`/`UserConfigDir`, so an
///   unset/empty `HOME` joins to the relative `.config/...` path,
///   mirroring Go's `filepath.Join(os.Getenv("HOME"), …)`);
/// - windows: `%LOCALAPPDATA%\github-copilot\apps.json`
///   (`disk.go:32`) — out of scope here: the supervisor is
///   unix-serving (Windows keeps the Go server by design), so the
///   windows build reports not-found rather than reading a path Go
///   would resolve differently.
///
/// File format: a JSON object keyed by [`COPILOT_DISK_KEY`], each
/// value `{user, oauth_token, githubAppId}`; the returned string is
/// the `oauth_token` (the GitHub token, exchanged by the caller —
/// not a Copilot token). Any read error (missing, permission,
/// is-a-directory) and any parse error (corrupt JSON, non-object
/// top level, non-object entry, non-string `oauth_token`) is
/// not-found, exactly Go's `("", false)` arms; a missing/null
/// `oauth_token` or a null entry yields the empty string found.
pub fn copilot_refresh_token_from_disk() -> Option<String> {
    #[cfg(windows)]
    {
        None
    }
    #[cfg(not(windows))]
    {
        let home = std::env::var("HOME").unwrap_or_default();
        copilot_refresh_token_from_home(std::path::Path::new(&home))
    }
}

#[cfg(not(windows))]
fn copilot_refresh_token_from_home(home: &std::path::Path) -> Option<String> {
    let path = home.join(".config/github-copilot/apps.json");
    let data = std::fs::read_to_string(&path).ok()?;
    let value: Value = serde_json::from_str(&data).ok()?;
    let entry = value.as_object()?.get(COPILOT_DISK_KEY)?;
    match entry {
        Value::Null => Some(String::new()),
        Value::Object(fields) => match fields.get("oauth_token") {
            None | Some(Value::Null) => Some(String::new()),
            Some(Value::String(token)) => Some(token.clone()),
            Some(_) => None,
        },
        _ => None,
    }
}

/// Provider-specific refresh exchange (Go `exchangeWithProvider`,
/// `store.go:1141`). Returns the new stored-token JSON value, or the
/// Go-shaped inner error text; the caller wraps it as `failed to
/// refresh OAuth token for provider %s: %w`.
pub async fn exchange_with_provider(
    provider_id: &str,
    refresh_token: &str,
) -> Result<Value, String> {
    match provider_id {
        "copilot" => copilot_exchange(refresh_token).await,
        "openai" => form_refresh(
            &openai_token_endpoint(),
            OPENAI_CLIENT_ID,
            refresh_token,
            true,
        )
        .await
        .map_err(|e| format!("refresh token: {e}")),
        "xai" => form_refresh(&xai_token_endpoint(), XAI_CLIENT_ID, refresh_token, false)
            .await
            .map_err(|e| format!("refresh token: {e}")),
        "hyper" => hyper_exchange(refresh_token).await,
        other => Err(format!("OAuth refresh not supported for provider {other}")),
    }
}

/// Authorization-code exchange for the Task 4 login flows (Go
/// `openai.ExchangeCode` / `grok.ExchangeCode`):
/// `application/x-www-form-urlencoded` POST with `grant_type=
/// authorization_code`, `code`, `redirect_uri`, `client_id`,
/// `code_verifier`; the `{access_token, refresh_token, id_token,
/// expires_in}` response becomes the stored `oauth.Token` value
/// (openai additionally extracts `account_id` from JWT claims,
/// exactly as `requestToken` does). Errors carry Go's wrap:
/// `exchange authorization code: %w` over the `requestToken`
/// inner texts (`token exchange failed: status %d body %q`,
/// `decode token response: ...`, `token response contained no
/// access token`). No refresh-token keeper here (unlike refresh,
/// an authorization-code response's refresh token is taken as-is,
/// Go `ExchangeCode` parity).
pub(crate) async fn exchange_authorization_code(
    provider_id: &str,
    code: &str,
    redirect_uri: &str,
    verifier: &str,
) -> Result<Value, String> {
    let (endpoint, client_id, extract_account) = match provider_id {
        "openai" => (openai_token_endpoint(), OPENAI_CLIENT_ID, true),
        "xai" => (xai_token_endpoint(), XAI_CLIENT_ID, false),
        other => return Err(format!("OAuth refresh not supported for provider {other}")),
    };
    let wrap = |e: String| format!("exchange authorization code: {e}");
    let pairs: [(&str, &str); 5] = [
        ("grant_type", "authorization_code"),
        ("code", code),
        ("redirect_uri", redirect_uri),
        ("client_id", client_id),
        ("code_verifier", verifier),
    ];
    let mut form = String::new();
    for (k, v) in pairs {
        if !form.is_empty() {
            form.push('&');
        }
        form.push_str(&form_encode(k));
        form.push('=');
        form.push_str(&form_encode(v));
    }
    let resp = client()
        .post(&endpoint)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(form)
        .send()
        .await
        .map_err(|e| wrap(e.to_string()))?;
    let status = resp.status().as_u16();
    let body = read_body(resp).await.map_err(wrap)?;
    if status != 200 {
        return Err(wrap(exchange_error(status, &body)));
    }
    let v: Value =
        serde_json::from_str(&body).map_err(|e| wrap(format!("decode token response: {e}")))?;
    let str_field = |k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let access_token = str_field("access_token");
    if access_token.is_empty() {
        return Err(wrap("token response contained no access token".to_string()));
    }
    let refresh_token = str_field("refresh_token");
    let id_token = str_field("id_token");
    let expires_in = v.get("expires_in").and_then(Value::as_i64).unwrap_or(0);
    let expires_at = set_expires_at(expires_in, 0);
    let account_id = if extract_account {
        extract_openai_account_id(&id_token, &access_token)
    } else {
        String::new()
    };
    Ok(token_value(
        &access_token,
        &refresh_token,
        &id_token,
        &account_id,
        expires_in,
        expires_at,
    ))
}
