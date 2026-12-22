//! Shared AWS Signature Version 4 canonicalization and signing core.

use std::collections::BTreeMap;

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

pub use crate::bedrock_provider::SigV4Credentials;
pub type Sv4Credentials = SigV4Credentials;

pub struct SigV4SignInput<'a> {
    pub method: &'a str,
    pub url: &'a str,
    pub headers: &'a [(String, String)],
    pub body: &'a [u8],
    pub region: &'a str,
    pub service: &'a str,
    pub amz_date: &'a str,
    pub credentials: &'a SigV4Credentials,
}

pub fn host_from_url(url: &str) -> String {
    let rest = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    rest.split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
}

pub fn canonical_path(raw_path: &str) -> String {
    if raw_path.is_empty() {
        return "/".to_string();
    }
    let bytes = raw_path.as_bytes();
    let mut out = String::with_capacity(raw_path.len());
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

pub fn canonical_query(raw_query: &str) -> String {
    if raw_query.is_empty() {
        return String::new();
    }
    let mut pairs: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode_query(key), percent_decode_query(value))
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    pairs
        .iter()
        .map(|(key, value)| format!("{}={}", go_query_escape(key), go_query_escape(value)))
        .collect::<Vec<_>>()
        .join("&")
}

pub fn sign_headers(input: &SigV4SignInput) -> Vec<(String, String)> {
    let (raw_path, raw_query) = split_url_path_query(input.url);
    let canonical_uri = canonical_path(&raw_path);
    let canonical_query = canonical_query(&raw_query);
    let url_host = host_from_url(input.url);

    let mut header_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut caller_host: Option<String> = None;
    for (name, value) in input.headers {
        let lower = name.to_ascii_lowercase();
        match lower.as_str() {
            "host" => caller_host = Some(normalize_header_value(value)),
            "authorization" | "x-amz-date" | "x-amz-security-token" => {}
            _ => header_map
                .entry(lower)
                .or_default()
                .push(normalize_header_value(value)),
        }
    }
    let host_value = caller_host.unwrap_or(url_host);
    header_map.insert("host".to_string(), vec![host_value.clone()]);
    header_map.insert("x-amz-date".to_string(), vec![input.amz_date.to_string()]);
    if let Some(token) = input
        .credentials
        .session_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        header_map.insert("x-amz-security-token".to_string(), vec![token.to_string()]);
    }

    let canonical_headers: String = header_map
        .iter()
        .map(|(name, values)| format!("{name}:{}\n", values.join(",")))
        .collect();
    let signed_headers = header_map.keys().cloned().collect::<Vec<_>>().join(";");
    let payload_hash = sha256_hex(input.body);
    let canonical_request = format!(
        "{}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        input.method
    );
    let date_stamp = input.amz_date.get(..8).unwrap_or(input.amz_date);
    let scope = format!(
        "{date_stamp}/{}/{}/aws4_request",
        input.region, input.service
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{scope}\n{}",
        input.amz_date,
        sha256_hex(canonical_request.as_bytes())
    );
    let signing_key = signing_key(
        &input.credentials.secret_access_key,
        date_stamp,
        input.region,
        input.service,
    );
    let signature = hex_lower(&hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        input.credentials.access_key_id
    );

    let mut headers = Vec::with_capacity(4);
    headers.push(("Host".to_string(), host_value));
    if let Some(token) = input
        .credentials
        .session_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        headers.push(("X-Amz-Security-Token".to_string(), token.to_string()));
    }
    headers.push(("X-Amz-Date".to_string(), input.amz_date.to_string()));
    headers.push(("Authorization".to_string(), authorization));
    headers
}

pub fn go_query_escape(value: &str) -> String {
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

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

pub fn format_amz_date(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let tod = unix_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60
    )
}

fn percent_decode_query(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16);
                let low = (bytes[index + 2] as char).to_digit(16);
                if let (Some(high), Some(low)) = (high, low) {
                    out.push((high * 16 + low) as u8);
                    index += 3;
                } else {
                    out.push(bytes[index]);
                    index += 1;
                }
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn normalize_header_value(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn split_url_path_query(url: &str) -> (String, String) {
    let rest = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let start = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let tail = &rest[start..];
    if tail.starts_with('#') {
        return (String::new(), String::new());
    }
    let (before_fragment, _) = tail.split_once('#').unwrap_or((tail, ""));
    let (path, query) = before_fragment
        .split_once('?')
        .unwrap_or((before_fragment, ""));
    (path.to_string(), query.to_string())
}

fn signing_key(secret_access_key: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let date_key = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    hmac_sha256(&service_key, b"aws4_request")
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex_lower(&Sha256::digest(data))
}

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

    const ACCESS_KEY_ID: &str = "AKIDEXAMPLE";
    const SECRET_ACCESS_KEY: &str = "secret";
    const SECURITY_TOKEN: &str = "session-tok";

    fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    #[test]
    fn go_query_escape_matches_go_url_query_escape() {
        assert_eq!(go_query_escape("a b~c/d"), "a+b~c%2Fd");
        assert_eq!(go_query_escape("é"), "%C3%A9");
        assert_eq!(go_query_escape("AZaz09-_.~"), "AZaz09-_.~");
    }

    #[test]
    fn format_amz_date_formats_utc() {
        assert_eq!(format_amz_date(0), "19700101T000000Z");
        assert_eq!(format_amz_date(1_700_000_000), "20231114T221320Z");
    }

    #[test]
    fn canonical_path_and_query_follow_sigv4() {
        assert_eq!(canonical_path(""), "/");
        assert_eq!(
            canonical_path("/model/us.anthropic.claude-example-v1%3A0/x"),
            "/model/us.anthropic.claude-example-v1%3A0/x"
        );
        assert_eq!(canonical_path("/a b/é"), "/a%20b/%C3%A9");
        assert_eq!(
            canonical_query("b=2&a=Zoo&a=aha&a=aha"),
            "a=Zoo&a=aha&a=aha&b=2"
        );
        assert_eq!(
            canonical_query("Action=GetCallerIdentity&Version=2011-06-15"),
            "Action=GetCallerIdentity&Version=2011-06-15"
        );
    }

    #[test]
    fn sigv4_canonical_request_matches_pinned_vector() {
        let credentials = SigV4Credentials {
            access_key_id: ACCESS_KEY_ID.to_string(),
            secret_access_key: SECRET_ACCESS_KEY.to_string(),
            session_token: Some(SECURITY_TOKEN.to_string()),
        };
        let input = SigV4SignInput {
            method: "POST",
            url: "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
            headers: &[],
            body: &[],
            region: "us-east-2",
            service: "sts",
            amz_date: "20200811T065522Z",
            credentials: &credentials,
        };
        let headers = sign_headers(&input);
        assert_eq!(
            header(&headers, "Host"),
            Some("sts.us-east-2.amazonaws.com")
        );
        assert_eq!(header(&headers, "X-Amz-Date"), Some("20200811T065522Z"));
        assert_eq!(
            header(&headers, "X-Amz-Security-Token"),
            Some(SECURITY_TOKEN)
        );
        assert_eq!(
            header(&headers, "Authorization"),
            Some(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20200811/us-east-2/sts/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=0a16ae57fd7b2a64b5ab5027f9a4fe0e372c7e52d59f4111c333fd972540e5d2"
            )
        );

        let no_token = SigV4Credentials {
            access_key_id: ACCESS_KEY_ID.to_string(),
            secret_access_key: SECRET_ACCESS_KEY.to_string(),
            session_token: None,
        };
        let input = SigV4SignInput {
            credentials: &no_token,
            ..input
        };
        let headers = sign_headers(&input);
        assert_eq!(
            header(&headers, "Authorization"),
            Some(
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20200811/us-east-2/sts/aws4_request, SignedHeaders=host;x-amz-date, Signature=bff58112d4696faecff9c104c8b7b963141e8b3cc4ba46a0664938fe6d112e41"
            )
        );
    }

    #[test]
    fn sigv4_signs_host_and_session_token_when_present() {
        let credentials = SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "secret".to_string(),
            session_token: Some("session-tok".to_string()),
        };
        let custom = vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("x-amz-content-sha256".to_string(), hex_lower(&[1, 2, 3])),
        ];
        let input = SigV4SignInput {
            method: "POST",
            url: "https://bedrock-runtime.us-east-1.amazonaws.com/model/m/invoke",
            headers: &custom,
            body: b"{}",
            region: "us-east-1",
            service: "bedrock",
            amz_date: "20150830T123600Z",
            credentials: &credentials,
        };
        let headers = sign_headers(&input);
        assert_eq!(
            header(&headers, "Host"),
            Some("bedrock-runtime.us-east-1.amazonaws.com")
        );
        assert_eq!(
            header(&headers, "X-Amz-Security-Token"),
            Some("session-tok")
        );
        assert_eq!(header(&headers, "X-Amz-Date"), Some("20150830T123600Z"));
        let authorization = header(&headers, "Authorization").expect("authorization");
        assert!(authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/bedrock/aws4_request, "
        ));
        assert!(authorization.contains(
            "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
        ));
        assert!(
            !headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("authorization")
                    && name != "Authorization")
        );

        let no_token = SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "secret".to_string(),
            session_token: None,
        };
        let input = SigV4SignInput {
            credentials: &no_token,
            ..input
        };
        let headers = sign_headers(&input);
        assert!(
            !headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("x-amz-security-token"))
        );
        assert!(
            !header(&headers, "Authorization")
                .expect("authorization")
                .contains("x-amz-security-token")
        );
    }
}
