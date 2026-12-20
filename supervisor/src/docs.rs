//! API documentation renderers for the docs endpoints: a self-contained
//! HTML reference and an OpenAPI 3.2.1 document, both derived from the
//! static [`crate::endpoints::V1_ENDPOINTS`] table.

use serde_json::{Map, Value, json};

use crate::endpoints::{EndpointMeta, ResponseKind, V1_ENDPOINTS, status_text};

/// Top-level API title (Go `apiInfo.Title`).
pub const API_TITLE: &str = "Crush API";
/// Top-level API version (Go `apiInfo.Version`).
pub const API_VERSION: &str = "1.0";
/// Base path shared by every endpoint (Go `apiBase`).
pub const API_BASE: &str = "/v1";

/// Expands a JSON schema into `type: "object"`.
fn object_schema() -> Value {
    json!({ "type": "object" })
}

/// Expands the shared Go `apigen.errorSchema` shape:
/// `{"type":"object","properties":{"error":{"type":"string"}},"required":["error"]}`.
fn error_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "error": { "type": "string" }
        },
        "required": ["error"]
    })
}

/// Escapes text for HTML element content and attribute values.
fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Renders the self-contained HTML API reference page.
///
/// Endpoints are grouped by tag: tag names are sorted lexicographically
/// with `other` last (Go `newDocsModel` ordering), and endpoints within
/// a tag are ordered by path.
pub fn render_docs_html() -> String {
    let mut tags: Vec<&'static str> = V1_ENDPOINTS
        .iter()
        .flat_map(|e| e.tags.iter().copied())
        .filter(|t| *t != "other")
        .collect();
    tags.sort_unstable();
    tags.dedup();

    let mut groups: Vec<(&str, Vec<&EndpointMeta>)> = Vec::new();
    for tag in tags {
        let mut endpoints: Vec<&EndpointMeta> = V1_ENDPOINTS
            .iter()
            .filter(|e| e.tags.contains(&tag))
            .collect();
        endpoints.sort_by(|a, b| a.path.cmp(b.path));
        groups.push((tag, endpoints));
    }
    let other: Vec<&EndpointMeta> = V1_ENDPOINTS
        .iter()
        .filter(|e| e.tags.is_empty() || e.tags.contains(&"other"))
        .collect();
    if !other.is_empty() {
        let mut endpoints = other;
        endpoints.sort_by(|a, b| a.path.cmp(b.path));
        groups.push(("other", endpoints));
    }

    let mut html = String::new();
    html.push_str("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n");
    html.push_str("<title>");
    html.push_str(API_TITLE);
    html.push_str("</title>\n<style>\n");
    html.push_str(
        "body { font-family: system-ui, sans-serif; max-width: 60em; margin: 2em auto; padding: 0 1em; color: #222; }\n\
         h1 { margin-bottom: 0; }\n\
         h2 { margin-top: 2em; border-bottom: 1px solid #ccc; padding-bottom: .2em; }\n\
         .endpoint { margin: 1.5em 0; }\n\
         .route { font-family: ui-monospace, monospace; font-size: 1.05em; }\n\
         .method { display: inline-block; min-width: 4.5em; font-weight: bold; }\n\
         table { border-collapse: collapse; margin: .5em 0; }\n\
         th, td { text-align: left; padding: .2em 1em .2em 0; vertical-align: top; }\n\
         .desc { color: #555; }\n\
         h4 { margin: .8em 0 .2em; font-weight: 600; }\n",
    );
    html.push_str("</style>\n</head>\n<body>\n<h1>");
    html.push_str(API_TITLE);
    html.push_str("</h1>\n<p class=\"desc\">Version ");
    html.push_str(API_VERSION);
    html.push_str(" &middot; Base path <code>");
    html.push_str(API_BASE);
    html.push_str("</code> &middot; <a href=\"openapi.json\">openapi.json</a></p>\n");

    for (tag, endpoints) in groups {
        html.push_str("<h2>");
        html.push_str(&escape_html(tag));
        html.push_str("</h2>\n");
        for e in endpoints {
            html.push_str("<div class=\"endpoint\">\n<div class=\"route\"><span class=\"method\">");
            html.push_str(e.method);
            html.push_str("</span> ");
            html.push_str(&escape_html(e.path));
            html.push_str("</div>\n<div>");
            html.push_str(&escape_html(e.summary));
            html.push_str("</div>\n");
            if !e.description.is_empty() {
                html.push_str("<div class=\"desc\">");
                html.push_str(&escape_html(e.description));
                html.push_str("</div>\n");
            }
            html.push_str("<div class=\"desc\">Success: ");
            html.push_str(&e.status.to_string());
            html.push_str("</div>\n");
            html.push_str("<div class=\"desc\">Response: ");
            match e.response {
                ResponseKind::None => html.push_str("none"),
                ResponseKind::Json => html.push_str("JSON body"),
                ResponseKind::Sse => html.push_str("SSE (text/event-stream)"),
            }
            html.push_str("</div>\n");
            if !e.params.is_empty() {
                html.push_str(
                    "<h4>Parameters</h4>\n<table>\n<tr><th>Name</th><th>In</th><th>Required</th><th>Description</th></tr>\n",
                );
                for p in e.params {
                    html.push_str("<tr><td><code>");
                    html.push_str(&escape_html(p.name));
                    html.push_str("</code></td><td>");
                    html.push_str(&escape_html(p.location));
                    html.push_str("</td><td>");
                    html.push_str(if p.required { "yes" } else { "no" });
                    html.push_str("</td><td>");
                    html.push_str(&escape_html(p.description));
                    html.push_str("</td></tr>\n");
                }
                html.push_str("</table>\n");
            }
            if e.request {
                html.push_str("<h4>Request body</h4>\n<p>JSON request body present.</p>\n");
            }
            if e.response == ResponseKind::Sse {
                html.push_str(
                    "<h4>Response</h4>\n<p>Streams <code>text/event-stream</code>.</p>\n",
                );
            }
            if !e.fails.is_empty() {
                html.push_str("<h4>Errors</h4>\n<p>");
                let codes: Vec<String> = e.fails.iter().map(u16::to_string).collect();
                html.push_str(&codes.join(", "));
                html.push_str(" &mdash; JSON error object</p>\n");
            }
            html.push_str("</div>\n");
        }
    }
    html.push_str("</body>\n</html>\n");
    html
}

/// Renders the OpenAPI 3.2.1 document as pretty-printed JSON with
/// deterministic sorted keys and no trailing newline.
///
/// Documented divergence: component schemas are generic objects rather
/// than Go reflection-generated schemas.
pub fn render_openapi_json() -> String {
    let mut paths: Map<String, Value> = Map::new();

    for e in V1_ENDPOINTS {
        let relative = e.path.strip_prefix(API_BASE).unwrap_or(e.path);
        let item = paths
            .entry(relative.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        let item = item.as_object_mut().expect("path item is an object");

        let mut op = Map::new();
        op.insert("summary".to_string(), Value::String(e.summary.to_string()));
        if !e.description.is_empty() {
            op.insert(
                "description".to_string(),
                Value::String(e.description.to_string()),
            );
        }
        if !e.tags.is_empty() {
            op.insert(
                "tags".to_string(),
                Value::Array(
                    e.tags
                        .iter()
                        .map(|t| Value::String((*t).to_string()))
                        .collect(),
                ),
            );
        }
        if !e.params.is_empty() {
            let params: Vec<Value> = e
                .params
                .iter()
                .map(|p| {
                    let mut param = Map::new();
                    param.insert("name".to_string(), Value::String(p.name.to_string()));
                    param.insert("in".to_string(), Value::String(p.location.to_string()));
                    if !p.description.is_empty() {
                        param.insert(
                            "description".to_string(),
                            Value::String(p.description.to_string()),
                        );
                    }
                    param.insert("required".to_string(), Value::Bool(p.required));
                    param.insert("schema".to_string(), json!({ "type": p.ty }));
                    Value::Object(param)
                })
                .collect();
            op.insert("parameters".to_string(), Value::Array(params));
        }
        if e.request {
            op.insert(
                "requestBody".to_string(),
                json!({
                    "required": true,
                    "content": {
                        "application/json": { "schema": { "type": "object" } }
                    }
                }),
            );
        }

        let mut responses = Map::new();
        let mut ok = Map::new();
        ok.insert(
            "description".to_string(),
            Value::String(status_text(e.status).to_string()),
        );
        match e.response {
            ResponseKind::None => {}
            ResponseKind::Json => {
                ok.insert(
                    "content".to_string(),
                    json!({
                        "application/json": { "schema": object_schema() }
                    }),
                );
            }
            ResponseKind::Sse => {
                ok.insert(
                    "content".to_string(),
                    json!({
                        "text/event-stream": { "schema": { "type": "string" } }
                    }),
                );
            }
        }
        responses.insert(e.status.to_string(), Value::Object(ok));
        for code in e.fails {
            responses.insert(
                code.to_string(),
                json!({
                    "description": status_text(*code),
                    "content": {
                        "application/json": { "schema": error_schema() }
                    }
                }),
            );
        }
        op.insert("responses".to_string(), Value::Object(responses));

        item.insert(e.method.to_ascii_lowercase(), Value::Object(op));
    }

    let mut info = Map::new();
    info.insert("title".to_string(), Value::String(API_TITLE.to_string()));
    info.insert(
        "version".to_string(),
        Value::String(API_VERSION.to_string()),
    );

    let mut doc = Map::new();
    doc.insert("openapi".to_string(), Value::String("3.2.1".to_string()));
    doc.insert("info".to_string(), Value::Object(info));
    doc.insert("paths".to_string(), Value::Object(paths));

    serde_json::to_string_pretty(&Value::Object(doc)).expect("OpenAPI document serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_contains_title_tags_and_spot_endpoint() {
        let html = render_docs_html();
        assert!(html.starts_with("<!DOCTYPE html>"), "doctype: {html}");
        assert!(html.contains("<title>Crush API</title>"), "title: {html}");
        let mut tags: Vec<&str> = V1_ENDPOINTS
            .iter()
            .flat_map(|e| e.tags.iter().copied())
            .collect();
        tags.sort_unstable();
        tags.dedup();
        for tag in tags {
            assert!(
                html.contains(&format!("<h2>{tag}</h2>")),
                "missing tag group {tag}"
            );
        }
        assert!(html.contains("/v1/workspaces/{id}/theme"), "theme path");
        assert!(html.contains("Set host theme"), "theme summary");
        assert!(
            html.contains("JSON request body present."),
            "request marker"
        );
        assert!(html.contains("Success: 200"), "success marker");
        assert!(html.contains("400, 404, 413"), "failure codes");
        assert!(
            html.contains("text/event-stream"),
            "SSE marker for events endpoint"
        );
        assert!(html.contains("Workspace ID"), "param description");
        assert!(html.contains("openapi.json"), "openapi link");
    }

    #[test]
    fn html_escapes_markup() {
        let escaped = escape_html("<script>&\"'</script>");
        assert_eq!(escaped, "&lt;script&gt;&amp;&quot;&#39;&lt;/script&gt;");
        assert!(!escaped.contains('<'));
        assert!(!escaped.contains('>'));
    }

    #[test]
    fn openapi_document_shape_and_determinism() {
        let text = render_openapi_json();
        assert_eq!(text, render_openapi_json(), "deterministic output");
        assert!(!text.ends_with('\n'), "no trailing newline");
        let doc: Value = serde_json::from_str(&text).expect("valid OpenAPI JSON");
        assert_eq!(doc["openapi"], "3.2.1");
        assert_eq!(doc["info"]["title"], "Crush API");
        assert_eq!(doc["info"]["version"], "1.0");
        assert_eq!(
            doc["info"].as_object().expect("info object").len(),
            2,
            "info has title and version only"
        );

        let paths = doc["paths"].as_object().expect("paths object");
        let distinct: std::collections::HashSet<&str> =
            V1_ENDPOINTS.iter().map(|e| e.path).collect();
        assert_eq!(paths.len(), distinct.len(), "one entry per distinct path");
        for path in paths.keys() {
            assert!(path.starts_with('/'), "path relative to /v1: {path}");
            assert!(!path.starts_with("/v1/"), "prefix stripped: {path}");
        }

        let theme = &paths["/workspaces/{id}/theme"];
        let get = theme.get("get").expect("theme get");
        let post = theme.get("post").expect("theme post");
        let params = get["parameters"].as_array().expect("theme params");
        assert!(
            params
                .iter()
                .any(|p| p["name"] == "id" && p["in"] == "path" && p["required"] == true),
            "id path parameter: {params:?}"
        );
        assert!(post.get("requestBody").is_some(), "theme POST requestBody");
        for code in ["200", "400", "404", "413"] {
            let resp = &post["responses"][code];
            assert!(resp.is_object(), "theme POST response {code}: {resp}");
            if code != "200" {
                assert_eq!(
                    resp["content"]["application/json"]["schema"]["properties"]["error"]["type"],
                    "string",
                    "error schema for {code}"
                );
                assert_eq!(
                    resp["content"]["application/json"]["schema"]["required"],
                    json!(["error"]),
                    "required error for {code}"
                );
            }
        }

        let events = &paths["/workspaces/{id}/events"]["get"]["responses"]["200"];
        assert!(
            events["content"]["text/event-stream"]["schema"]["type"] == "string",
            "events SSE content: {events}"
        );

        let agent = &paths["/workspaces/{id}/agent"]["post"];
        assert_eq!(agent["responses"]["202"]["description"], "Accepted");
        assert!(
            agent["responses"].get("200").is_none(),
            "202 is the success response: {}",
            agent["responses"]
        );
    }
}
