//! DuckDuckGo Lite search client: fetch, anomaly detection, result
//! parsing, and pacing.
//!
//! A port of Go's `internal/agent/tools/search.go` (which is a
//! library without a registered tool on Go main; the supervisor's
//! first-party `search` tool wraps this module): randomized browser
//! headers drawn from Go's verbatim User-Agent / Accept-Language
//! lists, a 202 or anomaly-marker 200 reported as the rate-limit
//! text instead of an empty result set, `a.result-link` /
//! `td.result-snippet` result parsing with uddg redirect unwrapping,
//! and a global randomized minimum gap between searches (500-2000ms,
//! raced against the run's cancellation token).
//!
//! Go parses with `golang.org/x/net/html` tree walks. The Rust port
//! uses a small hand-rolled tolerant HTML scanner instead of a new
//! `scraper` dependency: it builds a lightweight element tree and
//! walks it in document order with the same semantics (text content
//! is the concatenation of descendant text, entity-decoded and
//! trimmed; results without a link never surface). Known deferred
//! divergences from Go's HTML5 parser: `script`/`style` raw-text
//! handling and HTML5 implied-close rules (e.g. auto-closed
//! table cells) are not modeled; DuckDuckGo's well-formed result
//! pages are unaffected.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::supervisor::CancellationToken;

/// Default DuckDuckGo Lite endpoint (Go's `ddgLiteEndpoint` package
/// var, kept as a mutable override there so tests can point at a
/// local server; here `search_duckduckgo` takes the base URL).
pub const DDG_LITE_ENDPOINT: &str = "https://lite.duckduckgo.com/lite/?q=";

/// Go's `errSearchRateLimited` verbatim: DuckDuckGo served its
/// bot-check page instead of results.
pub const RATE_LIMITED_TEXT: &str = "DuckDuckGo is rate-limiting this machine. \
    Do not retry or rephrase; wait a few minutes or fetch known URLs directly";

/// The cancellation failure (same text the transport layer uses).
const REQUEST_CANCELLED: &str = "request canceled";

/// Cap on the response body read for one search (2 MiB): a genuine
/// Lite results page is a few tens of KiB, so anything larger is a
/// broken or hostile peer, not results.
pub const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Overall budget for reading one search response body. Distinct
/// from user cancellation: expiry yields a `failed to read
/// response: timed out after ...` error, while the run token
/// yields the cancelled path.
pub const SEARCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Substrings of the bot-detection page DuckDuckGo Lite serves
/// (with HTTP 200) once a client trips its rate limiter. Parsing
/// that page yields zero results, which would otherwise masquerade
/// as "your query found nothing".
const DDG_ANOMALY_MARKERS: [&str; 3] = [
    "anomaly-modal",
    "/anomaly.js",
    "Unfortunately, bots use DuckDuckGo too",
];

/// Go's `userAgents` list, verbatim.
const USER_AGENTS: [&str; 11] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:133.0) Gecko/20100101 Firefox/133.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:132.0) Gecko/20100101 Firefox/132.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:133.0) Gecko/20100101 Firefox/133.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.1 Safari/605.1.15",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0",
];

/// Go's `acceptLanguages` list, verbatim.
const ACCEPT_LANGUAGES: [&str; 5] = [
    "en-US,en;q=0.9",
    "en-US,en;q=0.9,es;q=0.8",
    "en-GB,en;q=0.9,en-US;q=0.8",
    "en-US,en;q=0.5",
    "en-CA,en;q=0.9,en-US;q=0.8",
];

/// One search result from DuckDuckGo (Go's `SearchResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchResult {
    pub title: String,
    pub link: String,
    pub snippet: String,
    pub position: usize,
}

/// Searches DuckDuckGo Lite for `query` and returns up to
/// `max_results` results (0 resolves to Go's default of 10).
///
/// Paces against the global throttle first (cancel during the delay
/// aborts promptly), then GETs `base_url` + the query-escaped query
/// with randomized browser headers. A 202 or an anomaly-marker 200
/// body yields [`RATE_LIMITED_TEXT`]; other non-200 statuses yield
/// `search failed with status code: {n}`; transport failures wrap
/// as `failed to execute search: ...` (Go's error strings).
pub async fn search_duckduckgo(
    client: &reqwest::Client,
    base_url: &str,
    query: &str,
    max_results: usize,
    token: &CancellationToken,
) -> Result<Vec<SearchResult>, String> {
    search_duckduckgo_with_timeout(client, base_url, query, max_results, token, SEARCH_TIMEOUT)
        .await
}

/// `search_duckduckgo` with an explicit body-read budget (the seam
/// tests use small budgets instead of waiting out
/// [`SEARCH_TIMEOUT`]).
async fn search_duckduckgo_with_timeout(
    client: &reqwest::Client,
    base_url: &str,
    query: &str,
    max_results: usize,
    token: &CancellationToken,
    timeout: Duration,
) -> Result<Vec<SearchResult>, String> {
    maybe_delay(token).await?;

    let max_results = if max_results == 0 { 10 } else { max_results };
    let url = format!("{base_url}{}", query_escape(query));
    let request = set_randomized_headers(client.get(&url))
        .build()
        .map_err(|err| format!("failed to create request: {err}"))?;

    let send = client.execute(request);
    tokio::pin!(send);
    let response = tokio::select! {
        biased;
        _ = token.cancelled() => return Err(REQUEST_CANCELLED.to_string()),
        result = &mut send => match result {
            Ok(response) => response,
            Err(err) => {
                return Err(if token.is_cancelled() {
                    REQUEST_CANCELLED.to_string()
                } else {
                    format!("failed to execute search: {err}")
                });
            }
        },
    };

    // A 202 from DuckDuckGo is the anomaly-challenge interstitial,
    // not a result page; report throttling rather than parsing it
    // into an empty result set.
    if response.status() == reqwest::StatusCode::ACCEPTED {
        return Err(RATE_LIMITED_TEXT.to_string());
    }
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!(
            "search failed with status code: {}",
            response.status().as_u16()
        ));
    }

    let content = match read_body_capped(response, token, timeout).await {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(err) => return Err(err),
    };

    for marker in DDG_ANOMALY_MARKERS {
        if content.contains(marker) {
            return Err(RATE_LIMITED_TEXT.to_string());
        }
    }

    Ok(parse_lite_search_results(&content, max_results))
}

/// Streams a response body under the byte cap and the overall
/// read deadline, racing every chunk against the run token.
/// Cancellation, timeout, overflow, and transport failures are
/// distinct errors (Go's `failed to read response: ...` wrapping
/// shape for the latter three).
async fn read_body_capped(
    mut response: reqwest::Response,
    token: &CancellationToken,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut body: Vec<u8> = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = token.cancelled() => return Err(REQUEST_CANCELLED.to_string()),
            _ = tokio::time::sleep_until(deadline) => {
                return Err(format!(
                    "failed to read response: timed out after {timeout:?}"
                ));
            }
            chunk = response.chunk() => match chunk {
                Ok(Some(bytes)) => {
                    if body.len() + bytes.len() > MAX_BODY_BYTES {
                        return Err(format!(
                            "failed to read response: response body exceeds {MAX_BODY_BYTES} byte limit"
                        ));
                    }
                    body.extend_from_slice(&bytes);
                }
                Ok(None) => break,
                Err(err) => {
                    return Err(if token.is_cancelled() {
                        REQUEST_CANCELLED.to_string()
                    } else {
                        format!("failed to read response: {err}")
                    });
                }
            },
        }
    }
    Ok(body)
}

/// Formats results exactly like Go's `formatSearchResults`.
pub fn format_results(results: &[SearchResult]) -> String {
    if results.is_empty() {
        return "No results found. Try rephrasing your search.".to_string();
    }
    let mut out = format!("Found {} search results:\n\n", results.len());
    for result in results {
        out.push_str(&format!("{}. {}\n", result.position, result.title));
        out.push_str(&format!("   URL: {}\n", result.link));
        out.push_str(&format!("   Summary: {}\n\n", result.snippet));
    }
    out
}

/// The headers Go's `setRandomizedHeaders` sets, in order: a
/// User-Agent and an Accept-Language drawn from the verbatim lists,
/// the fixed browser headers, and DNT about half the time.
fn randomized_headers() -> Vec<(&'static str, &'static str)> {
    let mut headers = vec![
        (
            "User-Agent",
            USER_AGENTS[random_below(USER_AGENTS.len() as u64) as usize],
        ),
        (
            "Accept",
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        ),
        (
            "Accept-Language",
            ACCEPT_LANGUAGES[random_below(ACCEPT_LANGUAGES.len() as u64) as usize],
        ),
        ("Accept-Encoding", "identity"),
        ("Connection", "keep-alive"),
        ("Upgrade-Insecure-Requests", "1"),
        ("Sec-Fetch-Dest", "document"),
        ("Sec-Fetch-Mode", "navigate"),
        ("Sec-Fetch-Site", "none"),
        ("Sec-Fetch-User", "?1"),
        ("Cache-Control", "max-age=0"),
    ];
    if random_below(2) == 0 {
        headers.push(("DNT", "1"));
    }
    headers
}

fn set_randomized_headers(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    let mut request = request;
    for (name, value) in randomized_headers() {
        request = request.header(name, value);
    }
    request
}

/// Go's `lastSearchTime` pacing state, serialized by an async
/// mutex held across the wait itself (see [`maybe_delay_with`]).
/// `tokio::sync::Mutex::new` is not const in this tokio version,
/// so the state is initialized once via `OnceLock`.
fn last_search_time() -> &'static tokio::sync::Mutex<Option<Instant>> {
    static STATE: std::sync::OnceLock<tokio::sync::Mutex<Option<Instant>>> =
        std::sync::OnceLock::new();
    STATE.get_or_init(|| tokio::sync::Mutex::new(None))
}

/// Waits out the randomized minimum gap since the last completed
/// search (500-2000ms, Go's `maybeDelaySearch`). Searches serialize
/// through the throttle lock, so concurrent callers queue instead
/// of stacking reservations: a cancelled waiter drops out without
/// consuming a slot, and the last-search instant is recorded only
/// when a wait actually completes.
async fn maybe_delay(token: &CancellationToken) -> Result<(), String> {
    maybe_delay_with(token, last_search_time(), random_gap()).await
}

fn random_gap() -> Duration {
    Duration::from_millis(500 + random_below(1500))
}

/// `maybe_delay` over an explicit state and gap: the seam tests use
/// to exercise pacing and cancellation with short, isolated gaps.
///
/// The lock is held across the token-raced sleep: Go's
/// `maybeDelaySearch` holds its mutex across `time.Sleep` the same
/// way, which is what keeps concurrent searches one gap apart
/// without pile-up. Lock acquisition and the sleep both race the
/// token; a cancellation at either point returns without recording
/// a slot. The recorded instant is never in the future (it is
/// stamped at completion), so the elapsed computation cannot
/// underflow.
async fn maybe_delay_with(
    token: &CancellationToken,
    state: &tokio::sync::Mutex<Option<Instant>>,
    min_gap: Duration,
) -> Result<(), String> {
    let mut last = tokio::select! {
        biased;
        _ = token.cancelled() => return Err(REQUEST_CANCELLED.to_string()),
        guard = state.lock() => guard,
    };
    let now = Instant::now();
    let wait = match *last {
        None => Duration::ZERO,
        Some(previous) if previous > now => min_gap,
        Some(previous) => min_gap
            .checked_sub(now.duration_since(previous))
            .unwrap_or(Duration::ZERO),
    };
    if !wait.is_zero() {
        tokio::select! {
            biased;
            _ = token.cancelled() => return Err(REQUEST_CANCELLED.to_string()),
            _ = tokio::time::sleep(wait) => {}
        }
    }
    *last = Some(Instant::now());
    Ok(())
}

/// One parsed node of the lightweight HTML tree.
enum Node {
    Element {
        name: String,
        attrs: Vec<(String, String)>,
        children: Vec<Node>,
    },
    Text(String),
}

/// An open-element frame on the parser stack.
struct Frame {
    name: String,
    attrs: Vec<(String, String)>,
    children: Vec<Node>,
}

impl Frame {
    fn into_node(self) -> Node {
        Node::Element {
            name: self.name,
            attrs: self.attrs,
            children: self.children,
        }
    }
}

/// Maximum element nesting depth kept as tree frames; deeper
/// open tags are flattened (see `parse_open_tag`).
const MAX_ELEMENT_DEPTH: usize = 256;

/// HTML elements that never have children or a close tag.
const VOID_ELEMENTS: [&str; 14] = [
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source",
    "track", "wbr",
];

/// Parses `html` into a lightweight tree, tolerating the malformed
/// markup real pages carry: unclosed elements are closed by an
/// ancestor's close tag (or at EOF), stray close tags are ignored,
/// and a `<` that does not start a tag is literal text.
fn parse_html(html: &str) -> Vec<Node> {
    let bytes = html.as_bytes();
    let mut stack: Vec<Frame> = vec![Frame {
        name: String::new(),
        attrs: Vec::new(),
        children: Vec::new(),
    }];
    let mut i = 0usize;
    let mut text_from = 0usize;
    while i < bytes.len() {
        let Some(rel) = html[i..].find('<') else {
            break;
        };
        let pos = i + rel;
        if pos > text_from {
            push_text(&mut stack, &html[text_from..pos]);
        }
        let rest = &html[pos..];
        if rest.starts_with("<!--") {
            i = match html[pos + 4..].find("-->") {
                Some(end) => pos + 4 + end + 3,
                None => bytes.len(),
            };
            text_from = i;
            continue;
        }
        if rest.starts_with("<!") || rest.starts_with("<?") {
            i = match html[pos..].find('>') {
                Some(end) => pos + end + 1,
                None => bytes.len(),
            };
            text_from = i;
            continue;
        }
        if let Some(after) = rest.strip_prefix("</") {
            let name_end = after
                .find(|c: char| c.is_whitespace() || c == '>' || c == '/')
                .unwrap_or(after.len());
            let name = after[..name_end].to_ascii_lowercase();
            i = match html[pos..].find('>') {
                Some(end) => pos + end + 1,
                None => bytes.len(),
            };
            text_from = i;
            close_element(&mut stack, &name);
            continue;
        }
        if bytes.get(pos + 1).is_some_and(u8::is_ascii_alphabetic) {
            i = parse_open_tag(html, pos, &mut stack);
            text_from = i;
            continue;
        }
        // A '<' that starts no tag is literal text. The text before
        // it was already flushed above, so flush the '<' itself and
        // advance the segment start — otherwise the next flush
        // re-emits everything from `text_from` and duplicates it.
        push_text(&mut stack, &html[pos..pos + 1]);
        i = pos + 1;
        text_from = i;
    }
    if text_from < bytes.len() {
        push_text(&mut stack, &html[text_from..]);
    }
    while stack.len() > 1 {
        let frame = stack.pop().expect("stack frames above root");
        stack
            .last_mut()
            .expect("root frame")
            .children
            .push(frame.into_node());
    }
    stack.pop().expect("root frame").children
}

fn push_text(stack: &mut [Frame], raw: &str) {
    if !raw.is_empty() {
        stack
            .last_mut()
            .expect("root frame")
            .children
            .push(Node::Text(decode_entities(raw)));
    }
}

/// Closes the innermost open element named `name`, unwinding any
/// elements still open inside it. Unknown names are ignored.
fn close_element(stack: &mut Vec<Frame>, name: &str) {
    if name.is_empty() {
        return;
    }
    let Some(idx) = stack.iter().rposition(|frame| frame.name == name) else {
        return;
    };
    while stack.len() > idx {
        let frame = stack.pop().expect("frame above/at match");
        stack
            .last_mut()
            .expect("parent frame")
            .children
            .push(frame.into_node());
    }
}

/// Parses the open tag at `pos` (`<name attr=...>`), appending the
/// element (or pushing its frame). Returns the index just past it.
fn parse_open_tag(html: &str, pos: usize, stack: &mut Vec<Frame>) -> usize {
    let bytes = html.as_bytes();
    let mut j = pos + 1;
    while j < bytes.len() && !bytes[j].is_ascii_whitespace() && bytes[j] != b'>' && bytes[j] != b'/'
    {
        j += 1;
    }
    let name = html[pos + 1..j].to_ascii_lowercase();
    let mut attrs: Vec<(String, String)> = Vec::new();
    let mut self_closing = false;
    loop {
        while j < bytes.len() && bytes[j].is_ascii_whitespace() {
            j += 1;
        }
        if j >= bytes.len() {
            break;
        }
        match bytes[j] {
            b'>' => {
                j += 1;
                break;
            }
            b'/' if bytes.get(j + 1) == Some(&b'>') => {
                self_closing = true;
                j += 2;
                break;
            }
            b'/' => {
                j += 1;
            }
            _ => {
                let attr_start = j;
                while j < bytes.len()
                    && !bytes[j].is_ascii_whitespace()
                    && bytes[j] != b'='
                    && bytes[j] != b'>'
                    && bytes[j] != b'/'
                {
                    j += 1;
                }
                let attr_name = html[attr_start..j].to_ascii_lowercase();
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                let mut attr_value = String::new();
                if j < bytes.len() && bytes[j] == b'=' {
                    j += 1;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if j < bytes.len() && (bytes[j] == b'"' || bytes[j] == b'\'') {
                        let quote = bytes[j];
                        let value_start = j + 1;
                        j = value_start;
                        while j < bytes.len() && bytes[j] != quote {
                            j += 1;
                        }
                        attr_value = html[value_start..j].to_string();
                        if j < bytes.len() {
                            j += 1;
                        }
                    } else {
                        let value_start = j;
                        while j < bytes.len() && !bytes[j].is_ascii_whitespace() && bytes[j] != b'>'
                        {
                            j += 1;
                        }
                        attr_value = html[value_start..j].to_string();
                    }
                }
                if !attr_name.is_empty() {
                    attrs.push((attr_name, decode_entities(&attr_value)));
                }
            }
        }
    }
    let frame = Frame {
        name: name.clone(),
        attrs,
        children: Vec::new(),
    };
    // Depth cap: beyond MAX_ELEMENT_DEPTH open elements, further
    // tags are flattened into the current frame instead of pushing
    // a new one. This bounds the tree depth, which in turn bounds
    // the recursive result walk, text collection, node drop, and
    // the close-tag scan (`rposition` over the stack).
    let depth_capped = stack.len() > MAX_ELEMENT_DEPTH;
    if self_closing || VOID_ELEMENTS.contains(&name.as_str()) || depth_capped {
        stack
            .last_mut()
            .expect("root frame")
            .children
            .push(frame.into_node());
    } else {
        stack.push(frame);
    }
    j
}

/// Go's `parseLiteSearchResults`: `a.result-link` starts a result
/// (title = text content, href cleaned via `cleanDuckDuckGoURL`),
/// `td.result-snippet` sets the current snippet, and position is
/// the 1-based ordinal. A zero `max_results` resolves to 10.
fn parse_lite_search_results(html: &str, max_results: usize) -> Vec<SearchResult> {
    let max_results = if max_results == 0 { 10 } else { max_results };
    let roots = parse_html(html);
    let mut results: Vec<SearchResult> = Vec::new();
    let mut current: Option<SearchResult> = None;
    walk_results(&roots, &mut results, &mut current, max_results);
    if let Some(mut last) = current.take()
        && !last.link.is_empty()
        && results.len() < max_results
    {
        last.position = results.len() + 1;
        results.push(last);
    }
    results
}

fn walk_results(
    nodes: &[Node],
    results: &mut Vec<SearchResult>,
    current: &mut Option<SearchResult>,
    max_results: usize,
) {
    for node in nodes {
        if results.len() >= max_results {
            return;
        }
        let Node::Element {
            name,
            attrs,
            children,
        } = node
        else {
            continue;
        };
        if name == "a" && has_class(attrs, "result-link") {
            if let Some(mut previous) = current.take()
                && !previous.link.is_empty()
            {
                previous.position = results.len() + 1;
                results.push(previous);
                if results.len() >= max_results {
                    return;
                }
            }
            let link = attrs
                .iter()
                .find(|(key, _)| key == "href")
                .map(|(_, value)| clean_duckduckgo_url(value))
                .unwrap_or_default();
            *current = Some(SearchResult {
                title: text_content(node),
                link,
                snippet: String::new(),
                position: 0,
            });
        }
        if name == "td"
            && has_class(attrs, "result-snippet")
            && let Some(active) = current.as_mut()
        {
            active.snippet = text_content(node);
        }
        walk_results(children, results, current, max_results);
    }
}

fn has_class(attrs: &[(String, String)], class: &str) -> bool {
    attrs
        .iter()
        .any(|(key, value)| key == "class" && value.split_whitespace().any(|part| part == class))
}

/// Go's `getTextContent`: concatenated descendant text, trimmed.
fn text_content(node: &Node) -> String {
    let mut text = String::new();
    collect_text(node, &mut text);
    text.trim().to_string()
}

fn collect_text(node: &Node, out: &mut String) {
    match node {
        Node::Text(text) => out.push_str(text),
        Node::Element { children, .. } => {
            for child in children {
                collect_text(child, out);
            }
        }
    }
}

/// Go's `cleanDuckDuckGoURL`: unwraps a
/// `//duckduckgo.com/l/?uddg=...` redirect to the decoded target;
/// anything else (including an undecodable target) passes through.
fn clean_duckduckgo_url(raw_url: &str) -> String {
    if let Some(after) = raw_url.strip_prefix("//duckduckgo.com/l/?uddg=") {
        let encoded = after.split('&').next().unwrap_or(after);
        if let Some(decoded) = query_unescape(encoded) {
            return decoded;
        }
    }
    raw_url.to_string()
}

/// Go's `url.QueryEscape`: space to `+`, unreserved bytes
/// (`A-Z a-z 0-9 - _ . ~`) pass through, everything else `%XX`.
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

/// Go's `url.QueryUnescape` (`+` to space, `%XX` decoded); `None`
/// on malformed escapes or invalid UTF-8.
fn query_unescape(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return None;
                }
                let high = hex_value(bytes[i + 1])?;
                let low = hex_value(bytes[i + 2])?;
                out.push(high * 16 + low);
                i += 3;
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Decodes HTML entities: the common named references plus
/// decimal/hex numeric references (invalid code points become
/// U+FFFD, as Go's parser does). Unknown or unterminated entities
/// pass through verbatim.
fn decode_entities(text: &str) -> String {
    if !text.contains('&') {
        return text.to_string();
    }
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] != '&' {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        let mut j = i + 1;
        while j < chars.len()
            && j - i <= 12
            && chars[j] != ';'
            && chars[j] != '&'
            && !chars[j].is_whitespace()
        {
            j += 1;
        }
        let decoded = if j < chars.len() && chars[j] == ';' && j > i + 1 {
            let entity: String = chars[i + 1..j].iter().collect();
            decode_entity(&entity)
        } else {
            None
        };
        match decoded {
            Some(decoded) => {
                out.push_str(&decoded);
                i = j + 1;
            }
            None => {
                out.push('&');
                i += 1;
            }
        }
    }
    out
}

fn decode_entity(entity: &str) -> Option<String> {
    // The common HTML named references (Latin-1 vocabulary, marks
    // and punctuation, Greek letters, arrows and math symbols).
    // Anything not listed here falls through to the numeric branch
    // below and, failing that, passes through verbatim.
    let named = match entity {
        "amp" => "&",
        "lt" => "<",
        "gt" => ">",
        "quot" => "\"",
        "apos" => "'",
        "nbsp" => "\u{00A0}",
        "ensp" => "\u{2002}",
        "emsp" => "\u{2003}",
        "thinsp" => "\u{2009}",
        "zwnj" => "\u{200C}",
        "zwj" => "\u{200D}",
        "lrm" => "\u{200E}",
        "rlm" => "\u{200F}",
        "shy" => "\u{00AD}",
        "macr" => "\u{00AF}",
        "acute" => "\u{00B4}",
        "cedil" => "\u{00B8}",
        "uml" => "\u{00A8}",
        "circ" => "\u{02C6}",
        "tilde" => "\u{02DC}",
        "iexcl" => "\u{00A1}",
        "iquest" => "\u{00BF}",
        "cent" => "\u{00A2}",
        "pound" => "\u{00A3}",
        "curren" => "\u{00A4}",
        "yen" => "\u{00A5}",
        "brvbar" => "\u{00A6}",
        "sect" => "\u{00A7}",
        "para" => "\u{00B6}",
        "middot" => "\u{00B7}",
        "laquo" => "\u{00AB}",
        "raquo" => "\u{00BB}",
        "lsaquo" => "\u{2039}",
        "rsaquo" => "\u{203A}",
        "deg" => "\u{00B0}",
        "plusmn" => "\u{00B1}",
        "micro" => "\u{00B5}",
        "times" => "\u{00D7}",
        "divide" => "\u{00F7}",
        "sup1" => "\u{00B9}",
        "sup2" => "\u{00B2}",
        "sup3" => "\u{00B3}",
        "frac14" => "\u{00BC}",
        "frac12" => "\u{00BD}",
        "frac34" => "\u{00BE}",
        "not" => "\u{00AC}",
        "ordf" => "\u{00AA}",
        "ordm" => "\u{00BA}",
        "copy" => "\u{00A9}",
        "reg" => "\u{00AE}",
        "trade" => "\u{2122}",
        "euro" => "\u{20AC}",
        "bull" => "\u{2022}",
        "hellip" => "\u{2026}",
        "dagger" => "\u{2020}",
        "Dagger" => "\u{2021}",
        "permil" => "\u{2030}",
        "prime" => "\u{2032}",
        "Prime" => "\u{2033}",
        "lsquo" => "\u{2018}",
        "rsquo" => "\u{2019}",
        "sbquo" => "\u{201A}",
        "ldquo" => "\u{201C}",
        "rdquo" => "\u{201D}",
        "bdquo" => "\u{201E}",
        "mdash" => "\u{2014}",
        "ndash" => "\u{2013}",
        "minus" => "\u{2212}",
        "lowast" => "\u{2217}",
        "fnof" => "\u{0192}",
        "OElig" => "\u{0152}",
        "oelig" => "\u{0153}",
        "Scaron" => "\u{0160}",
        "scaron" => "\u{0161}",
        "Yuml" => "\u{0178}",
        "Aacute" => "\u{00C1}",
        "Acirc" => "\u{00C2}",
        "Agrave" => "\u{00C0}",
        "Aring" => "\u{00C5}",
        "Atilde" => "\u{00C3}",
        "Auml" => "\u{00C4}",
        "AElig" => "\u{00C6}",
        "Ccedil" => "\u{00C7}",
        "Eacute" => "\u{00C9}",
        "Ecirc" => "\u{00CA}",
        "Egrave" => "\u{00C8}",
        "Euml" => "\u{00CB}",
        "Iacute" => "\u{00CD}",
        "Icirc" => "\u{00CE}",
        "Igrave" => "\u{00CC}",
        "Iuml" => "\u{00CF}",
        "Ntilde" => "\u{00D1}",
        "Oacute" => "\u{00D3}",
        "Ocirc" => "\u{00D4}",
        "Ograve" => "\u{00D2}",
        "Oslash" => "\u{00D8}",
        "Otilde" => "\u{00D5}",
        "Ouml" => "\u{00D6}",
        "THORN" => "\u{00DE}",
        "Uacute" => "\u{00DA}",
        "Ucirc" => "\u{00DB}",
        "Ugrave" => "\u{00D9}",
        "Uuml" => "\u{00DC}",
        "Yacute" => "\u{00DD}",
        "aacute" => "\u{00E1}",
        "acirc" => "\u{00E2}",
        "agrave" => "\u{00E0}",
        "aring" => "\u{00E5}",
        "atilde" => "\u{00E3}",
        "auml" => "\u{00E4}",
        "aelig" => "\u{00E6}",
        "ccedil" => "\u{00E7}",
        "eacute" => "\u{00E9}",
        "ecirc" => "\u{00EA}",
        "egrave" => "\u{00E8}",
        "euml" => "\u{00EB}",
        "iacute" => "\u{00ED}",
        "icirc" => "\u{00EE}",
        "igrave" => "\u{00EC}",
        "iuml" => "\u{00EF}",
        "ntilde" => "\u{00F1}",
        "oacute" => "\u{00F3}",
        "ocirc" => "\u{00F4}",
        "ograve" => "\u{00F2}",
        "oslash" => "\u{00F8}",
        "otilde" => "\u{00F5}",
        "ouml" => "\u{00F6}",
        "szlig" => "\u{00DF}",
        "thorn" => "\u{00FE}",
        "eth" => "\u{00F0}",
        "ETH" => "\u{00D0}",
        "uacute" => "\u{00FA}",
        "ucirc" => "\u{00FB}",
        "ugrave" => "\u{00F9}",
        "uuml" => "\u{00FC}",
        "yacute" => "\u{00FD}",
        "yuml" => "\u{00FF}",
        "Alpha" => "\u{0391}",
        "Beta" => "\u{0392}",
        "Gamma" => "\u{0393}",
        "Delta" => "\u{0394}",
        "Epsilon" => "\u{0395}",
        "Zeta" => "\u{0396}",
        "Eta" => "\u{0397}",
        "Theta" => "\u{0398}",
        "Iota" => "\u{0399}",
        "Kappa" => "\u{039A}",
        "Lambda" => "\u{039B}",
        "Mu" => "\u{039C}",
        "Nu" => "\u{039D}",
        "Xi" => "\u{039E}",
        "Omicron" => "\u{039F}",
        "Pi" => "\u{03A0}",
        "Rho" => "\u{03A1}",
        "Sigma" => "\u{03A3}",
        "Tau" => "\u{03A4}",
        "Upsilon" => "\u{03A5}",
        "Phi" => "\u{03A6}",
        "Chi" => "\u{03A7}",
        "Psi" => "\u{03A8}",
        "Omega" => "\u{03A9}",
        "alpha" => "\u{03B1}",
        "beta" => "\u{03B2}",
        "gamma" => "\u{03B3}",
        "delta" => "\u{03B4}",
        "epsilon" => "\u{03B5}",
        "zeta" => "\u{03B6}",
        "eta" => "\u{03B7}",
        "theta" => "\u{03B8}",
        "iota" => "\u{03B9}",
        "kappa" => "\u{03BA}",
        "lambda" => "\u{03BB}",
        "mu" => "\u{03BC}",
        "nu" => "\u{03BD}",
        "xi" => "\u{03BE}",
        "omicron" => "\u{03BF}",
        "pi" => "\u{03C0}",
        "rho" => "\u{03C1}",
        "sigmaf" => "\u{03C2}",
        "sigma" => "\u{03C3}",
        "tau" => "\u{03C4}",
        "upsilon" => "\u{03C5}",
        "phi" => "\u{03C6}",
        "chi" => "\u{03C7}",
        "psi" => "\u{03C8}",
        "omega" => "\u{03C9}",
        "thetasym" => "\u{03D1}",
        "upsih" => "\u{03D2}",
        "piv" => "\u{03D6}",
        "alefsym" => "\u{2135}",
        "forall" => "\u{2200}",
        "exist" => "\u{2203}",
        "empty" => "\u{2205}",
        "nabla" => "\u{2207}",
        "isin" => "\u{2208}",
        "notin" => "\u{2209}",
        "ni" => "\u{220B}",
        "prod" => "\u{220F}",
        "sum" => "\u{2211}",
        "radic" => "\u{221A}",
        "prop" => "\u{221D}",
        "infin" => "\u{221E}",
        "ang" => "\u{2220}",
        "and" => "\u{2227}",
        "or" => "\u{2228}",
        "cap" => "\u{2229}",
        "cup" => "\u{222A}",
        "int" => "\u{222B}",
        "there4" => "\u{2234}",
        "sim" => "\u{223C}",
        "cong" => "\u{2245}",
        "asymp" => "\u{2248}",
        "ne" => "\u{2260}",
        "equiv" => "\u{2261}",
        "le" => "\u{2264}",
        "ge" => "\u{2265}",
        "sub" => "\u{2282}",
        "sup" => "\u{2283}",
        "nsub" => "\u{2284}",
        "sube" => "\u{2286}",
        "supe" => "\u{2287}",
        "oplus" => "\u{2295}",
        "otimes" => "\u{2297}",
        "perp" => "\u{22A5}",
        "sdot" => "\u{22C5}",
        "lceil" => "\u{2308}",
        "rceil" => "\u{2309}",
        "lfloor" => "\u{230A}",
        "rfloor" => "\u{230B}",
        "lang" => "\u{27E8}",
        "rang" => "\u{27E9}",
        "loz" => "\u{25CA}",
        "spades" => "\u{2660}",
        "clubs" => "\u{2663}",
        "hearts" => "\u{2665}",
        "diams" => "\u{2666}",
        "larr" => "\u{2190}",
        "uarr" => "\u{2191}",
        "rarr" => "\u{2192}",
        "darr" => "\u{2193}",
        "harr" => "\u{2194}",
        "crarr" => "\u{21B5}",
        "lArr" => "\u{21D0}",
        "uArr" => "\u{21D1}",
        "rArr" => "\u{21D2}",
        "dArr" => "\u{21D3}",
        "hArr" => "\u{21D4}",
        _ => "",
    };
    if !named.is_empty() {
        return Some(named.to_string());
    }
    let numeric = entity.strip_prefix('#')?;
    let code = match numeric
        .strip_prefix('x')
        .or_else(|| numeric.strip_prefix('X'))
    {
        Some(hex) => u32::from_str_radix(hex, 16).ok()?,
        None => numeric.parse::<u32>().ok()?,
    };
    if code == 0 {
        return Some("\u{FFFD}".to_string());
    }
    Some(char::from_u32(code).unwrap_or('\u{FFFD}').to_string())
}

fn random_below(bound: u64) -> u64 {
    random_u64() % bound
}

/// OS randomness where available (`/dev/urandom`), with a
/// time/pid/counter xorshift fallback. Only used to pick header
/// values and pacing gaps, never for security decisions.
fn random_u64() -> u64 {
    use std::io::Read;
    let mut buf = [0u8; 8];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom")
        && file.read_exact(&mut buf).is_ok()
    {
        return u64::from_le_bytes(buf);
    }
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let tick = COUNTER.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut seed = nanos ^ (u64::from(std::process::id()) << 32) ^ tick;
    if seed == 0 {
        seed = 0x2545_F491_4F6C_DD1D;
    }
    seed ^= seed << 13;
    seed ^= seed >> 7;
    seed ^= seed << 17;
    seed
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct CapturedRequest {
        request_line: String,
        headers: Vec<(String, String)>,
        received_at: Instant,
    }

    impl CapturedRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_str())
        }
    }

    /// Spawns a loopback stub answering every request with the given
    /// status and body. Returns the search base URL (`.../lite/?q=`,
    /// mirroring Go's `ddgLiteEndpoint` var) and captured requests.
    async fn spawn_stub(status: u16, body: &str) -> (String, Arc<Mutex<Vec<CapturedRequest>>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub listener");
        let addr = listener.local_addr().expect("stub addr");
        let captured = Arc::new(Mutex::new(Vec::new()));
        let cap = captured.clone();
        let body = body.to_string();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let cap = cap.clone();
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let head_end = loop {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => break buf.len(),
                            Ok(n) => {
                                buf.extend_from_slice(&chunk[..n]);
                                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                    break pos + 4;
                                }
                            }
                        }
                    };
                    let head =
                        String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
                    let mut lines = head.lines();
                    let request_line = lines.next().unwrap_or_default().to_string();
                    let headers = lines
                        .filter_map(|line| {
                            line.split_once(':')
                                .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_string()))
                        })
                        .collect();
                    cap.lock().expect("capture mutex").push(CapturedRequest {
                        request_line,
                        headers,
                        received_at: Instant::now(),
                    });
                    let reason = match status {
                        200 => "OK",
                        202 => "Accepted",
                        500 => "Internal Server Error",
                        _ => "X",
                    };
                    let head_out = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: text/html\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(head_out.as_bytes()).await;
                    let _ = sock.write_all(body.as_bytes()).await;
                    let _ = sock.flush().await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (format!("http://{addr}/lite/?q="), captured)
    }

    /// Stub that sends response headers plus a partial body, then
    /// stalls: the client must hit its read deadline, not hang.
    async fn spawn_drip_stub() -> String {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind drip stub listener");
        let addr = listener.local_addr().expect("drip stub addr");
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\n\
                                content-length: 100000\r\nconnection: close\r\n\r\n";
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(b"<html>partial").await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        format!("http://{addr}/lite/?q=")
    }

    const TWO_RESULTS_PAGE: &str = concat!(
        "<html><body><table>",
        "<tr><td class=\"result-snippet\">orphan snippet ignored</td></tr>",
        "<tr><td><a class=\"result-link\" ",
        "href=\"//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Fpost&amp;rut=x\">",
        "Example <span>Post</span></a></td></tr>",
        "<tr><td class=\"result-snippet\">A snippet about the example post.</td></tr>",
        "<tr><td><a class=\"result-link\" href=\"https://example.org/direct\">",
        "Direct &#38; Co</a></td></tr>",
        "<tr><td class=\"result-snippet\">Tom &amp; Jerry summary.</td></tr>",
        "</table></body></html>",
    );

    #[tokio::test]
    async fn parses_two_results_and_sends_randomized_browser_headers() {
        let (base, captured) = spawn_stub(200, TWO_RESULTS_PAGE).await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let results = search_duckduckgo(&client, &base, "hello world & rust", 10, &token)
            .await
            .expect("search should succeed");

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].title, "Example Post");
        assert_eq!(results[0].link, "https://example.com/post");
        assert_eq!(results[0].snippet, "A snippet about the example post.");
        assert_eq!(results[0].position, 1);
        assert_eq!(results[1].title, "Direct & Co");
        assert_eq!(results[1].link, "https://example.org/direct");
        assert_eq!(results[1].snippet, "Tom & Jerry summary.");
        assert_eq!(results[1].position, 2);

        let captured = captured.lock().expect("capture mutex");
        assert_eq!(captured.len(), 1);
        let request = &captured[0];
        // Go `url.QueryEscape`: space to '+', '&' percent-encoded.
        assert!(
            request
                .request_line
                .starts_with("GET /lite/?q=hello+world+%26+rust "),
            "unexpected request line: {}",
            request.request_line
        );
        let user_agent = request.header("user-agent").expect("user-agent header");
        assert!(
            USER_AGENTS.contains(&user_agent),
            "user-agent not from Go list: {user_agent}"
        );
        let accept_language = request
            .header("accept-language")
            .expect("accept-language header");
        assert!(ACCEPT_LANGUAGES.contains(&accept_language));
        assert_eq!(request.header("accept-encoding"), Some("identity"));
        assert_eq!(request.header("sec-fetch-mode"), Some("navigate"));
        assert_eq!(
            request.header("accept"),
            Some("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
        );
    }

    #[tokio::test]
    async fn status_202_is_rate_limited() {
        let (base, _captured) = spawn_stub(
            202,
            "<html><body><div class=\"anomaly-modal\">challenge</div></body></html>",
        )
        .await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let err = search_duckduckgo(&client, &base, "anything", 10, &token)
            .await
            .expect_err("202 must be rate-limited");
        assert_eq!(err, RATE_LIMITED_TEXT);
    }

    #[tokio::test]
    async fn anomaly_page_200_is_rate_limited() {
        // Shape of the real bot-check payload (captured 2026-07-29 in
        // Go's testdata/ddg_anomaly_202.html), served with HTTP 200.
        let page = concat!(
            "<!DOCTYPE html><html><body><center id=\"lite_wrapper\">",
            "<form id=\"challenge-form\" action=\"//duckduckgo.com/anomaly.js?sv=lite&cc=botnet\" method=\"POST\">",
            "<div class=\"anomaly-modal__mask\">",
            "<div class=\"anomaly-modal__modal\" data-testid=\"anomaly-modal\">",
            "<div class=\"anomaly-modal__title\">Unfortunately, bots use DuckDuckGo too.</div>",
            "</div></div></form></center></body></html>",
        );
        let (base, _captured) = spawn_stub(200, page).await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let err = search_duckduckgo(&client, &base, "anything", 10, &token)
            .await
            .expect_err("anomaly page must be rate-limited");
        assert_eq!(err, RATE_LIMITED_TEXT);
    }

    #[tokio::test]
    async fn status_500_reports_status_code() {
        let (base, _captured) = spawn_stub(500, "boom").await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let err = search_duckduckgo(&client, &base, "anything", 10, &token)
            .await
            .expect_err("500 must fail");
        assert_eq!(err, "search failed with status code: 500");
    }

    #[tokio::test]
    async fn cancelled_token_aborts_before_request() {
        let (base, captured) = spawn_stub(200, TWO_RESULTS_PAGE).await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        token.cancel();
        let err = search_duckduckgo(&client, &base, "anything", 10, &token)
            .await
            .expect_err("cancelled token must abort");
        assert_eq!(err, "request canceled");
        assert!(captured.lock().expect("capture mutex").is_empty());
    }

    #[test]
    fn uddg_redirect_unwrapped() {
        assert_eq!(
            clean_duckduckgo_url(
                "//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Fpost&rut=abc"
            ),
            "https://example.com/post"
        );
        assert_eq!(
            clean_duckduckgo_url("https://example.com/direct"),
            "https://example.com/direct"
        );
        // An undecodable uddg value falls back to the raw URL (Go).
        assert_eq!(
            clean_duckduckgo_url("//duckduckgo.com/l/?uddg=%ZZ"),
            "//duckduckgo.com/l/?uddg=%ZZ"
        );
    }

    #[test]
    fn query_escape_matches_go() {
        assert_eq!(query_escape("a b+c&d=e"), "a+b%2Bc%26d%3De");
        assert_eq!(query_escape("~-_.Az09"), "~-_.Az09");
        assert_eq!(query_escape("café"), "caf%C3%A9");
    }

    #[test]
    fn format_results_matches_go_shape() {
        assert_eq!(
            format_results(&[]),
            "No results found. Try rephrasing your search."
        );
        let results = vec![
            SearchResult {
                title: "Example Post".to_string(),
                link: "https://example.com/post".to_string(),
                snippet: "A snippet.".to_string(),
                position: 1,
            },
            SearchResult {
                title: "Second".to_string(),
                link: "https://example.org/2".to_string(),
                snippet: String::new(),
                position: 2,
            },
        ];
        assert_eq!(
            format_results(&results),
            "Found 2 search results:\n\n\
             1. Example Post\n   URL: https://example.com/post\n   Summary: A snippet.\n\n\
             2. Second\n   URL: https://example.org/2\n   Summary: \n\n"
        );
    }

    #[test]
    fn parse_caps_at_max_results() {
        let page = concat!(
            "<a class=\"result-link\" href=\"https://a.example/1\">One</a>",
            "<td class=\"result-snippet\">s1</td>",
            "<a class=\"result-link\" href=\"https://a.example/2\">Two</a>",
            "<td class=\"result-snippet\">s2</td>",
            "<a class=\"result-link\" href=\"https://a.example/3\">Three</a>",
            "<td class=\"result-snippet\">s3</td>",
        );
        let capped = parse_lite_search_results(page, 2);
        assert_eq!(capped.len(), 2);
        assert_eq!(capped[1].title, "Two");
        assert_eq!(capped[1].snippet, "s2");
        assert_eq!(capped[1].position, 2);
        // Zero resolves to Go's default of 10 (all three fit).
        assert_eq!(parse_lite_search_results(page, 0).len(), 3);
    }

    #[test]
    fn parse_drops_linkless_result() {
        // Go: a result-link with no href never surfaces, and the
        // next real result takes position 1.
        let page = concat!(
            "<a class=\"result-link\">No href</a>",
            "<td class=\"result-snippet\">lost</td>",
            "<a class=\"result-link\" href=\"https://a.example/ok\">Ok</a>",
            "<td class=\"result-snippet\">kept</td>",
        );
        let results = parse_lite_search_results(page, 10);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].title, "Ok");
        assert_eq!(results[0].snippet, "kept");
        assert_eq!(results[0].position, 1);
    }

    #[test]
    fn randomized_headers_draw_from_go_lists() {
        let headers = randomized_headers();
        let get = |name: &str| headers.iter().find(|(n, _)| *n == name).map(|(_, v)| *v);
        assert!(USER_AGENTS.contains(&get("User-Agent").expect("UA header")));
        assert!(
            ACCEPT_LANGUAGES.contains(&get("Accept-Language").expect("Accept-Language header"))
        );
        assert_eq!(
            get("Accept"),
            Some("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
        );
        assert_eq!(get("Accept-Encoding"), Some("identity"));
        assert_eq!(get("Connection"), Some("keep-alive"));
        assert_eq!(get("Upgrade-Insecure-Requests"), Some("1"));
        assert_eq!(get("Sec-Fetch-Dest"), Some("document"));
        assert_eq!(get("Sec-Fetch-Mode"), Some("navigate"));
        assert_eq!(get("Sec-Fetch-Site"), Some("none"));
        assert_eq!(get("Sec-Fetch-User"), Some("?1"));
        assert_eq!(get("Cache-Control"), Some("max-age=0"));
        // DNT is present about half the time (Go: rand.IntN(2) == 0).
        assert!(matches!(get("DNT"), None | Some("1")));
        assert!(headers.len() == 11 || headers.len() == 12);
    }

    #[tokio::test]
    async fn throttle_second_call_waits_for_gap() {
        let state = tokio::sync::Mutex::new(None);
        let token = CancellationToken::new();
        let gap = Duration::from_millis(80);
        maybe_delay_with(&token, &state, gap)
            .await
            .expect("first call must not wait");
        let start = Instant::now();
        maybe_delay_with(&token, &state, gap)
            .await
            .expect("second call must succeed");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(70),
            "second call returned after {elapsed:?}, expected >= ~80ms gap"
        );
    }

    #[tokio::test]
    async fn throttle_delay_aborts_on_cancel() {
        // Primed state: a search just happened, so the full 30s gap
        // would be waited out unless the token fires first.
        let state = tokio::sync::Mutex::new(Some(Instant::now()));
        let token = CancellationToken::new();
        let canceller = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            canceller.cancel();
        });
        let start = Instant::now();
        let err = maybe_delay_with(&token, &state, Duration::from_secs(30))
            .await
            .expect_err("cancel during delay must abort");
        assert_eq!(err, "request canceled");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn cancel_during_delay_then_immediate_retry_waits_for_reserved_slot() {
        // Pinned behavior: a caller cancelled mid-delay records no
        // slot, so the immediate retry waits only the remainder of
        // the gap since the primed last search (~120ms from priming,
        // ~90ms after the 30ms cancel point), not a stacked second
        // gap — and never panics.
        let state = Arc::new(tokio::sync::Mutex::new(Some(Instant::now())));
        let gap = Duration::from_millis(120);
        let token = CancellationToken::new();
        let canceller = token.clone();
        let delayed_state = state.clone();
        let delayed =
            tokio::spawn(async move { maybe_delay_with(&token, &delayed_state, gap).await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        canceller.cancel();
        let err = delayed
            .await
            .expect("delay task panicked")
            .expect_err("cancel during delay must abort");
        assert_eq!(err, "request canceled");

        let start = Instant::now();
        maybe_delay_with(&CancellationToken::new(), &state, gap)
            .await
            .expect("immediate retry must complete");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(50),
            "retry returned after {elapsed:?}, expected the remaining primed gap"
        );
    }

    #[tokio::test]
    async fn concurrent_searches_are_spaced_and_do_not_panic() {
        // Concurrent callers serialize through the throttle lock:
        // requests must arrive at least one minimum gap apart
        // (Go's gap floor is 500ms; allow scheduling slack).
        let (base, captured) = spawn_stub(200, TWO_RESULTS_PAGE).await;
        let client = reqwest::Client::new();
        let mut handles = Vec::new();
        for _ in 0..3 {
            let client = client.clone();
            let base = base.clone();
            handles.push(tokio::spawn(async move {
                let token = CancellationToken::new();
                search_duckduckgo(&client, &base, "concurrent", 10, &token).await
            }));
        }
        for handle in handles {
            let results = handle
                .await
                .expect("search task panicked")
                .expect("concurrent search must succeed");
            assert_eq!(results.len(), 2);
        }
        let captured = captured.lock().expect("capture mutex");
        assert_eq!(captured.len(), 3);
        for pair in captured.windows(2) {
            let spacing = pair[1].received_at.duration_since(pair[0].received_at);
            assert!(
                spacing >= Duration::from_millis(400),
                "request spacing {spacing:?} below the minimum search gap"
            );
        }
    }

    #[test]
    fn literal_less_than_in_title_is_not_duplicated() {
        let page = concat!(
            "<a class=\"result-link\" href=\"https://a.example/lt\">a < b</a>",
            "<td class=\"result-snippet\">s</td>",
        );
        let results = parse_lite_search_results(page, 10);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].title, "a < b");
    }

    #[test]
    fn named_entities_decode_in_title() {
        let page = concat!(
            "<a class=\"result-link\" href=\"https://a.example/cafe\">",
            "Caf&eacute; &ldquo;quoted&rsquo;s&rdquo; &agrave; la mode</a>",
            "<td class=\"result-snippet\">s</td>",
        );
        let results = parse_lite_search_results(page, 10);
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].title,
            "Caf\u{00E9} \u{201C}quoted\u{2019}s\u{201D} \u{00E0} la mode"
        );
    }

    #[tokio::test]
    async fn ten_cancelled_waiters_do_not_pile_up_throttle() {
        // Regression: queued cancellations must not stack reserved
        // slots. Ten concurrent waiters on a 5s gap are cancelled;
        // the next search then proceeds within ~one small gap
        // instead of ~ten stacked gaps.
        let state = Arc::new(tokio::sync::Mutex::new(Some(Instant::now())));
        let mut tokens = Vec::new();
        let mut handles = Vec::new();
        for _ in 0..10 {
            let token = CancellationToken::new();
            tokens.push(token.clone());
            let state = state.clone();
            handles.push(tokio::spawn(async move {
                maybe_delay_with(&token, &state, Duration::from_secs(5)).await
            }));
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        for token in &tokens {
            token.cancel();
        }
        for handle in handles {
            let err = handle
                .await
                .expect("waiter panicked")
                .expect_err("cancelled waiter must abort");
            assert_eq!(err, "request canceled");
        }
        let start = Instant::now();
        maybe_delay_with(
            &CancellationToken::new(),
            &state,
            Duration::from_millis(200),
        )
        .await
        .expect("next search must proceed");
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(900),
            "next search took {elapsed:?}; cancelled waiters piled up throttle slots"
        );
    }

    #[tokio::test]
    async fn oversized_body_errors_at_cap() {
        let body = format!("<html>{}</html>", "x".repeat(MAX_BODY_BYTES + 1024));
        let (base, _captured) = spawn_stub(200, &body).await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let start = Instant::now();
        let err = search_duckduckgo(&client, &base, "big", 10, &token)
            .await
            .expect_err("oversized body must fail");
        assert!(err.starts_with("failed to read response: "), "{err}");
        assert!(err.contains("exceeds"), "{err}");
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "oversized body took {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn slow_drip_body_times_out() {
        // Small injected deadline (seam) instead of the 30s default:
        // a stalled body must surface the timeout error promptly.
        let base = spawn_drip_stub().await;
        let client = reqwest::Client::new();
        let token = CancellationToken::new();
        let start = Instant::now();
        let err = search_duckduckgo_with_timeout(
            &client,
            &base,
            "slow",
            10,
            &token,
            Duration::from_millis(200),
        )
        .await
        .expect_err("drip body must time out");
        assert!(
            err.starts_with("failed to read response: timed out"),
            "{err}"
        );
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "drip timeout took {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn deeply_nested_page_parses_promptly() {
        // Without the depth cap, walk/text/drop recursion over
        // 100k nested elements would overflow the stack.
        let mut page = "<div>".repeat(100_000);
        page.push_str("<a class=\"result-link\" href=\"https://a.example/deep\">Deep</a>");
        page.push_str(&"</div>".repeat(100_000));
        let start = Instant::now();
        let results = parse_lite_search_results(&page, 10);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "deep parse took {:?}",
            start.elapsed()
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].link, "https://a.example/deep");
        // The <a> sits beyond the depth cap, so it is flattened:
        // its text lands as a sibling in the capped frame rather
        // than inside the element, and the title comes out empty.
        // Real result pages nest ~10 deep; only hostile markup
        // reaches the cap.
        assert_eq!(results[0].title, "");
    }

    #[test]
    fn many_stray_close_tags_complete_promptly() {
        let mut page = "</div>".repeat(50_000);
        page.push_str("<a class=\"result-link\" href=\"https://a.example/ok\">Ok</a>");
        let start = Instant::now();
        let results = parse_lite_search_results(&page, 10);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "stray-close parse took {:?}",
            start.elapsed()
        );
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].title, "Ok");
    }
}
