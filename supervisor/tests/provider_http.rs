//! Mock-HTTP tests for the OpenAI-compatible streaming provider
//! (Task 3): hand-rolled one-shot tokio TCP servers serve canned
//! SSE/error responses; the provider under test talks real HTTP to
//! them over loopback.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crush_supervisor::anthropic_provider::{AnthropicAuthStyle, AnthropicProvider};
use crush_supervisor::bedrock_provider::{BedrockCredentials, BedrockProvider, SigV4Credentials};
use crush_supervisor::broker::Broker;
use crush_supervisor::db::{CreateSessionParams, Db};
use crush_supervisor::events;
use crush_supervisor::google_provider::GoogleProvider;
use crush_supervisor::openai_provider::OpenAiProvider;
use crush_supervisor::proto::{self, ContentPart, Message, ReasoningContent, TextContent};
use crush_supervisor::prompt::{PromptSection, SystemPrompt};
use crush_supervisor::provider::{
    NotConfiguredProvider, Provider, ProviderCtx, ProviderDefinedToolDef, ProviderError,
    ProviderPart, ProviderRequest, ToolDef, Usage, resolve_provider, resolve_provider_config,
};
use crush_supervisor::responses_provider::ResponsesProvider;
use crush_supervisor::retry::retry_reason;
use crush_supervisor::supervisor::{CancellationToken, Supervisor};
use crush_supervisor::transport::{MAX_SSE_LINE_BYTES, TimeoutBudgets, Transport};
use crush_supervisor::workspace::{Registry, RegistryError};

#[derive(Default)]
struct Captured {
    request_line: String,
    headers: Vec<(String, String)>,
    body: serde_json::Value,
    /// Raw request body text (the form-encoded token-exchange body
    /// is not JSON, so `body` alone cannot carry it).
    raw_body: String,
}

/// Serializes resolution in the tests that read/mutate the
/// `AZURE_OPENAI_API_VERSION` process environment (the guard is
/// dropped before any await: resolution captures the query, so
/// the HTTP exchange itself needs no env lock).
static AZURE_ENV_LOCK: Mutex<()> = Mutex::new(());

fn lock_azure_env() -> std::sync::MutexGuard<'static, ()> {
    AZURE_ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Spawns a one-shot mock server that captures the request
/// (headers plus JSON body) and replies with the given status,
/// headers, and body writes in order, pausing briefly between
/// writes so split-write cases really fragment across TCP
/// segments. Returns the base URL and the capture.
async fn spawn_mock(
    status: u16,
    headers: Vec<(String, String)>,
    body_writes: Vec<Vec<u8>>,
) -> (String, Arc<Mutex<Captured>>) {
    spawn_mock_impl(
        status,
        headers,
        body_writes,
        Duration::from_millis(15),
        Duration::ZERO,
    )
    .await
}

/// Like [`spawn_mock`] but pauses `pause` between body writes
/// (timeout and keepalive watchdog tests).
async fn spawn_mock_with_pause(
    status: u16,
    headers: Vec<(String, String)>,
    body_writes: Vec<Vec<u8>>,
    pause: Duration,
) -> (String, Arc<Mutex<Captured>>) {
    spawn_mock_impl(status, headers, body_writes, pause, Duration::ZERO).await
}

/// Like [`spawn_mock`] but stalls `head_delay` after reading the
/// request and before writing any response head (first-byte
/// watchdog tests).
async fn spawn_mock_slow_head(
    status: u16,
    headers: Vec<(String, String)>,
    body_writes: Vec<Vec<u8>>,
    head_delay: Duration,
) -> (String, Arc<Mutex<Captured>>) {
    spawn_mock_impl(
        status,
        headers,
        body_writes,
        Duration::from_millis(15),
        head_delay,
    )
    .await
}

async fn spawn_mock_impl(
    status: u16,
    headers: Vec<(String, String)>,
    body_writes: Vec<Vec<u8>>,
    pause: Duration,
    head_delay: Duration,
) -> (String, Arc<Mutex<Captured>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock listener");
    let addr = listener.local_addr().expect("listener addr");
    let captured = Arc::new(Mutex::new(Captured::default()));
    let cap = captured.clone();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.expect("accept one request");
        // Read headers, then the content-length body.
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        let head_end = loop {
            let n = sock.read(&mut chunk).await.expect("read request");
            if n == 0 {
                break buf.len();
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
        let request_line = head.lines().next().unwrap_or_default().to_string();
        let mut content_length = 0usize;
        let mut req_headers: Vec<(String, String)> = Vec::new();
        for line in head.lines().skip(1) {
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap_or(0);
                }
                req_headers.push((name, value));
            }
        }
        while buf.len() < head_end + content_length {
            let n = sock.read(&mut chunk).await.expect("read body");
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let body_bytes = &buf[head_end.min(buf.len())..];
        let body: serde_json::Value = serde_json::from_slice(body_bytes).unwrap_or_default();
        {
            let mut cap = cap.lock().expect("capture mutex");
            cap.request_line = request_line;
            cap.headers = req_headers;
            cap.raw_body = String::from_utf8_lossy(body_bytes).into_owned();
            cap.body = body;
        }
        let total: usize = body_writes.iter().map(Vec::len).sum();
        let mut resp =
            format!("HTTP/1.1 {status} X\r\ncontent-length: {total}\r\nconnection: close\r\n");
        for (name, value) in &headers {
            resp.push_str(&format!("{name}: {value}\r\n"));
        }
        resp.push_str("\r\n");
        if !head_delay.is_zero() {
            tokio::time::sleep(head_delay).await;
        }
        // Write failures are ignored: watchdog/cap tests drop the
        // connection mid-response on purpose, and the mock task
        // must not panic noisily for the client's exit.
        let _ = sock.write_all(resp.as_bytes()).await;
        for (i, write) in body_writes.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(pause).await;
            }
            let _ = sock.write_all(write).await;
            let _ = sock.flush().await;
        }
        let _ = sock.shutdown().await;
    });
    (format!("http://{addr}"), captured)
}

/// Release gate for multi-request mocks: each handler signals
/// arrival, then spin-waits until the test releases it. Used to
/// hold the token endpoint open while a second concurrent stream
/// starts, proving the exchange is single-flight.
struct MockGate {
    arrived: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
}

impl MockGate {
    fn new() -> Self {
        MockGate {
            arrived: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
        }
    }

    async fn wait_arrived(&self) {
        while !self.arrived.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn wait_released(&self) {
        while !self.released.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn release(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Like [`spawn_mock`] but serves `requests` sequential connections
/// on one listener, capturing each request in arrival order. When
/// `gate` is set, each handler signals arrival and waits for release
/// before writing its response.
async fn spawn_mock_n(
    status: u16,
    headers: Vec<(String, String)>,
    body_writes: Vec<Vec<u8>>,
    requests: usize,
    gate: Option<Arc<MockGate>>,
) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock listener");
    let addr = listener.local_addr().expect("listener addr");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap = captured.clone();
    tokio::spawn(async move {
        for _ in 0..requests {
            let (mut sock, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => return,
            };
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 4096];
            let head_end = loop {
                let n = match sock.read(&mut chunk).await {
                    Ok(n) => n,
                    Err(_) => break buf.len(),
                };
                if n == 0 {
                    break buf.len();
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let head = String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
            let request_line = head.lines().next().unwrap_or_default().to_string();
            let mut content_length = 0usize;
            let mut req_headers: Vec<(String, String)> = Vec::new();
            for line in head.lines().skip(1) {
                if let Some((name, value)) = line.split_once(':') {
                    let name = name.trim().to_ascii_lowercase();
                    let value = value.trim().to_string();
                    if name == "content-length" {
                        content_length = value.parse().unwrap_or(0);
                    }
                    req_headers.push((name, value));
                }
            }
            while buf.len() < head_end + content_length {
                let n = match sock.read(&mut chunk).await {
                    Ok(n) => n,
                    Err(_) => break,
                };
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body_bytes = &buf[head_end.min(buf.len())..];
            let body: serde_json::Value = serde_json::from_slice(body_bytes).unwrap_or_default();
            {
                let mut cap = cap.lock().expect("capture mutex");
                cap.push(Captured {
                    request_line,
                    headers: req_headers,
                    body,
                    raw_body: String::from_utf8_lossy(body_bytes).into_owned(),
                });
            }
            if let Some(gate) = &gate {
                gate.arrived
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                gate.wait_released().await;
            }
            let total: usize = body_writes.iter().map(Vec::len).sum();
            let mut resp =
                format!("HTTP/1.1 {status} X\r\ncontent-length: {total}\r\nconnection: close\r\n");
            for (name, value) in &headers {
                resp.push_str(&format!("{name}: {value}\r\n"));
            }
            resp.push_str("\r\n");
            let _ = sock.write_all(resp.as_bytes()).await;
            for write in &body_writes {
                let _ = sock.write_all(write).await;
                let _ = sock.flush().await;
            }
            let _ = sock.shutdown().await;
        }
    });
    (format!("http://{addr}"), captured)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn ctx() -> ProviderCtx {
    ProviderCtx {
        token: CancellationToken::new(),
        retry_interrupt: CancellationToken::new(),
        workspace_id: "ws1".to_string(),
        session_id: "s1".to_string(),
        run_id: "r1".to_string(),
        is_subagent: false,
    }
}

fn ctx_subagent() -> ProviderCtx {
    ProviderCtx {
        is_subagent: true,
        ..ctx()
    }
}

fn request(prompt: &str) -> ProviderRequest {
    ProviderRequest {
        prompt: prompt.to_string(),
        ..Default::default()
    }
}

async fn collect_anthropic(
    provider: &AnthropicProvider,
    req: ProviderRequest,
) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

async fn collect_google(provider: &GoogleProvider, req: ProviderRequest) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

async fn collect(provider: &OpenAiProvider, req: ProviderRequest) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

async fn collect_responses(
    provider: &ResponsesProvider,
    req: ProviderRequest,
) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

async fn collect_dyn(provider: &Arc<dyn Provider>, req: ProviderRequest) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

fn captured_header(cap: &Captured, name: &str) -> Option<String> {
    cap.headers
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.clone())
}

#[tokio::test]
async fn openai_text_chunks_stream_text_then_finish_with_usage() {
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}],",
        "\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n",
        "data: [DONE]\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 2,
                    total_tokens: 5,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn openai_tool_calls_accumulate_across_chunks_before_finish() {
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",",
        "\"type\":\"function\",\"function\":{\"name\":\"shell\",",
        "\"arguments\":\"{\\\"comm\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,",
        "\"function\":{\"arguments\":\"and\\\": \\\"ls\"}}]}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,",
        "\"function\":{\"arguments\":\"\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("run ls")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "call_1".to_string(),
                name: "shell".to_string(),
                input: "{\"command\": \"ls\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ]
    );
}

#[tokio::test]
async fn openai_http_429_surfaces_status_header_and_message() {
    let body = r#"{"error":{"message":"rate limited","type":"rate_limit_error"}}"#;
    let (base, _cap) = spawn_mock(
        429,
        vec![("retry-after-ms".to_string(), "250".to_string())],
        vec![body.as_bytes().to_vec()],
    )
    .await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let err: ProviderError = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("429 must fail the stream open"),
        Err(err) => err,
    };
    assert_eq!(err.status, 429);
    assert_eq!(err.header("retry-after-ms"), Some("250"));
    assert!(
        err.message.contains("rate limited"),
        "message was: {}",
        err.message
    );
    assert!(!err.transport_retryable, "http() never marks retryable");
    assert_eq!(err.title, "Too Many Requests");
}

#[tokio::test]
async fn openai_http_500_non_json_body_is_the_message() {
    let (base, _cap) = spawn_mock(500, vec![], vec![b"oops".to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let err: ProviderError = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("500 must fail the stream open"),
        Err(err) => err,
    };
    assert_eq!(err.status, 500);
    assert_eq!(err.message, "oops");
    // Go titles the banner with `http.StatusText`, so a 500 is
    // "Internal Server Error" rather than the generic fallback.
    assert_eq!(err.title, "Internal Server Error");
}

#[tokio::test]
async fn openai_chunk_split_mid_line_across_writes_still_parses() {
    let (base, _cap) = spawn_mock(
        200,
        vec![],
        vec![
            b"data: {\"choices\":[{\"delta\":{\"con".to_vec(),
            b"tent\":\"Hel\"}}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_vec(),
        ],
    )
    .await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
}

#[tokio::test]
async fn openai_request_carries_transcript_text_and_bearer_auth() {
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "sekrit".to_string(), "gpt-x".to_string());
    let mut req = request("current prompt");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "earlier question".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::Text(TextContent {
                    text: "earlier answer".to_string(),
                    hidden: false,
                }),
                ContentPart::Reasoning(ReasoningContent {
                    thinking: "hidden thinking".to_string(),
                    ..Default::default()
                }),
            ],
            ..Default::default()
        },
    ];
    let parts = collect(&provider, req).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.body["model"], "gpt-x");
    assert_eq!(
        cap.body["stream_options"]["include_usage"], true,
        "streaming requests ask the server for a final usage chunk"
    );
    assert_eq!(cap.body["stream"], true);
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "earlier question"},
            {"role": "assistant", "content": "earlier answer"},
            {"role": "user", "content": "current prompt"},
        ]),
        "transcript text turns (reasoning skipped) + final prompt"
    );
    let auth = cap
        .headers
        .iter()
        .find(|(name, _)| name == "authorization")
        .map(|(_, value)| value.clone());
    assert_eq!(auth.as_deref(), Some("Bearer sekrit"));
}

#[tokio::test]
async fn openai_empty_api_key_omits_authorization_header() {
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, String::new(), "gpt-x".to_string());
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2);
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.headers.iter().all(|(name, _)| name != "authorization"),
        "empty api key must omit Authorization, got: {:?}",
        cap.headers
    );
}

#[tokio::test]
async fn anthropic_text_events_stream_text_then_finish_with_usage() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hel\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"lo\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":5}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 7,
                    output_tokens: 5,
                    total_tokens: 12,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn anthropic_tool_use_block_flushes_joined_input_before_finish() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_2\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"shell\",\"input\":{}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"comm\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"and\\\": \\\"ls\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":4}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("run ls")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "toolu_1".to_string(),
                name: "shell".to_string(),
                input: "{\"command\": \"ls\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::Finish {
                reason: "tool_use".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 4,
                    total_tokens: 7,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn anthropic_error_event_overloaded_is_error_part_without_finish() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_3\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Partial\"}}\n\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Partial".to_string()),
            ProviderPart::Error(ProviderError {
                title: "Provider is overloaded".to_string(),
                message: "Overloaded".to_string(),
                status: 0,
                headers: Vec::new(),
                transport_retryable: true,
            }),
        ]
    );
}

#[tokio::test]
async fn anthropic_http_429_envelope_surfaces_status_and_message() {
    let body = r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#;
    let (base, _cap) = spawn_mock(429, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let err: ProviderError = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("429 must fail the stream open"),
        Err(err) => err,
    };
    assert_eq!(err.status, 429);
    assert_eq!(err.message, "slow down");
    assert_eq!(err.title, "Too Many Requests");
    assert!(!err.transport_retryable, "http() never marks retryable");
}

#[tokio::test]
async fn anthropic_stream_ending_without_message_delta_emits_no_finish() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_4\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hel\"}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts, vec![ProviderPart::Text("Hel".to_string())]);
}

#[tokio::test]
async fn anthropic_request_carries_headers_transcript_and_max_tokens() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_5\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = AnthropicProvider::new(base, "sekrit".to_string(), "claude-x".to_string(), 4096);
    let mut req = request("current prompt");
    req.messages = vec![Message {
        role: "user".to_string(),
        parts: vec![ContentPart::Text(TextContent {
            text: "earlier question".to_string(),
            hidden: false,
        })],
        ..Default::default()
    }];
    let parts = collect_anthropic(&provider, req).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    total_tokens: 2,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.body["model"], "claude-x");
    assert_eq!(cap.body["max_tokens"], 4096);
    assert_eq!(cap.body["stream"], true);
    assert!(
        cap.body.get("system").is_none(),
        "P2 sends no system field, got: {}",
        cap.body
    );
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "earlier question"},
            {"role": "user", "content": "current prompt"},
        ])
    );
    let header = |name: &str| {
        cap.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(header("x-api-key").as_deref(), Some("sekrit"));
    assert_eq!(header("anthropic-version").as_deref(), Some("2023-06-01"));
    assert_eq!(header("content-type").as_deref(), Some("application/json"));
}

#[tokio::test]
async fn openai_truncated_stream_ends_with_error_and_no_finish() {
    // Text chunks, then [DONE] with no finish_reason anywhere:
    // the step ends as an error part, never a synthesized finish.
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n",
        "data: [DONE]\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Error(ProviderError::new("provider stream ended without finish")),
        ]
    );
}

#[tokio::test]
async fn openai_missing_finish_with_valid_tool_calls_synthesizes_tool_use() {
    // The Go exception: no finish_reason, but the accumulated
    // tool call's arguments are valid JSON, so [DONE] closes the
    // step with the tool call and a synthesized tool_use finish.
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",",
        "\"type\":\"function\",\"function\":{\"name\":\"shell\",",
        "\"arguments\":\"{\\\"command\\\": \\\"ls\\\"}\"}}]}}]}\n\n",
        "data: [DONE]\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("run ls")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "call_1".to_string(),
                name: "shell".to_string(),
                input: "{\"command\": \"ls\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ]
    );
}

#[tokio::test]
async fn openai_truncated_stream_supervisor_run_errors_once() {
    // The truncated mock stream above, driven through a real
    // supervisor run: the run errors with the ended-without-finish
    // message and publishes exactly one RunComplete.
    let body = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n",
        "data: [DONE]\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let dir = std::env::temp_dir().join(format!(
        "crush-sup-provider-http-trunc-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create data dir");
    let registry = Registry::new(dir.clone());
    let ws = registry
        .create(proto::Workspace {
            path: dir.display().to_string(),
            client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
            ..Default::default()
        })
        .expect("create workspace");
    registry
        .with_db(&ws.id, |db: &Db| {
            db.create_session(&CreateSessionParams::new("s1", "S"))
                .map_err(|e| RegistryError::Db(e.to_string()))?;
            Ok(())
        })
        .expect("seed session");
    let broker = Broker::new();
    let mut sub = broker.subscribe(&ws.id);
    let provider_dyn: Arc<dyn crush_supervisor::provider::Provider> = Arc::new(provider);
    let supervisor =
        Supervisor::new(ws.id.clone(), registry, broker, provider_dyn).with_fixed_provider();
    let token = supervisor.workspace_token();
    let rc = tokio::time::timeout(
        Duration::from_secs(10),
        supervisor.run(&token, "s1", "hello", "run-trunc"),
    )
    .await
    .expect("run completes within bound")
    .expect("terminal payload");
    assert_eq!(rc.error, "provider stream ended without finish", "{rc:?}");
    assert!(!rc.cancelled, "{rc:?}");
    assert_eq!(rc.run_id, "run-trunc");

    // Exactly one RunComplete is published for the run: collect
    // the first, then keep draining briefly for a duplicate.
    let is_trunc_complete = |payload: &crush_supervisor::events::Payload| {
        payload.payload_type == events::payload_type::RUN_COMPLETE
            && payload.payload["payload"]["run_id"] == "run-trunc"
    };
    let mut completes = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while completes == 0 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), sub.recv()).await {
            Ok(Some(payload)) if is_trunc_complete(&payload) => completes += 1,
            Ok(Some(_)) | Ok(None) | Err(_) => {}
        }
    }
    assert_eq!(completes, 1, "the run's terminal arrives");
    let drain_deadline = tokio::time::Instant::now() + Duration::from_millis(300);
    while tokio::time::Instant::now() < drain_deadline {
        match tokio::time::timeout(Duration::from_millis(100), sub.recv()).await {
            Ok(Some(payload)) if is_trunc_complete(&payload) => completes += 1,
            Ok(Some(_)) | Ok(None) | Err(_) => {}
        }
    }
    assert_eq!(completes, 1, "run publishes exactly one terminal");
}

#[tokio::test]
async fn anthropic_open_tool_block_flushes_on_message_stop() {
    // No content_block_stop for the tool block: message_stop
    // flushes the still-open block before the finish, and the
    // usage comes from the latest message_delta.
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_6\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_9\",\"name\":\"shell\",\"input\":{}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\": \\\"ls\\\"}\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":2}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":6}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("run ls")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "toolu_9".to_string(),
                name: "shell".to_string(),
                input: "{\"command\": \"ls\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::Finish {
                reason: "tool_use".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 6,
                    total_tokens: 9,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn openai_idle_timeout_after_first_chunk_is_a_bounded_retryable_error() {
    // The mock sends one text chunk, then sleeps well past the
    // short configured idle timeout: the transport watchdog ends
    // the stream with a retryable error inside the bound instead
    // of hanging on the silent connection.
    let first = b"data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n".to_vec();
    let second =
        b"data: {\"choices\":[{\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_vec();
    let (base, _cap) = spawn_mock_with_pause(
        200,
        vec![],
        vec![first, second],
        Duration::from_millis(1500),
    )
    .await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string())
        .with_request_timeout(Some(Duration::from_millis(200)));
    let parts = tokio::time::timeout(Duration::from_secs(5), collect(&provider, request("hello")))
        .await
        .expect("stream ends within bound");
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
    let ProviderPart::Error(err) = &parts[1] else {
        panic!("expected timeout error part, got: {:?}", parts[1]);
    };
    assert!(
        err.transport_retryable,
        "watchdog expiry must be transport-retryable: {err:?}"
    );
    assert!(
        err.message.contains("no data"),
        "message was: {}",
        err.message
    );
    assert!(
        retry_reason(err).is_some(),
        "existing retry loop must see this as retryable"
    );
}

#[tokio::test]
async fn openai_keepalive_chunks_reset_the_idle_watchdog() {
    // Ping comments carry no provider parts, but they are chunk
    // activity: with pings arriving inside the idle window for
    // longer (in total) than the idle timeout itself, the stream
    // completes instead of timing out.
    let ping = b": ping\n\n".to_vec();
    let mut writes: Vec<Vec<u8>> = (0..5).map(|_| ping.clone()).collect();
    writes.push(
        b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_vec(),
    );
    let (base, _cap) = spawn_mock_with_pause(200, vec![], writes, Duration::from_millis(200)).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string())
        .with_request_timeout(Some(Duration::from_millis(800)));
    let parts = tokio::time::timeout(
        Duration::from_secs(10),
        collect(&provider, request("hello")),
    )
    .await
    .expect("stream completes within bound");
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
}

#[tokio::test]
async fn transport_first_byte_timeout_is_retryable_and_bounded() {
    // The mock accepts the connection and then sleeps before
    // sending anything: the first-byte budget fires, the open
    // fails with a retryable error well inside the bound.
    let body = b"data: [DONE]\n\n".to_vec();
    let (base, _cap) = spawn_mock_slow_head(200, vec![], vec![body], Duration::from_secs(3)).await;
    let transport = Transport::new();
    let token = CancellationToken::new();
    let budgets = TimeoutBudgets {
        idle: Duration::from_millis(200),
        first_byte: Duration::from_millis(200),
    };
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        transport.post_sse(
            format!("{base}/chat/completions"),
            vec![],
            serde_json::json!({"model": "gpt-x", "stream": true, "messages": []}),
            &token,
            Some(budgets),
        ),
    )
    .await
    .expect("request resolves within bound");
    let err = match result {
        Ok(_) => panic!("silent server must fail the open"),
        Err(err) => err,
    };
    assert!(
        err.transport_retryable,
        "first-byte expiry retries: {err:?}"
    );
    assert!(
        err.message.contains("no first part"),
        "message was: {}",
        err.message
    );
}

#[tokio::test]
async fn sse_line_over_the_cap_ends_the_stream_with_an_error() {
    // More than the 16 MiB line cap and no newline anywhere: the
    // stream ends with a non-retryable error part as soon as the
    // cap is crossed, rather than buffering without bound.
    let body = vec![b'a'; MAX_SSE_LINE_BYTES + 1];
    let (base, _cap) = spawn_mock(200, vec![], vec![body]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = tokio::time::timeout(
        Duration::from_secs(15),
        collect(&provider, request("hello")),
    )
    .await
    .expect("stream ends within bound");
    assert_eq!(parts.len(), 1, "parts were: {}", parts.len());
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected cap error part, got: {:?}", parts[0]);
    };
    assert!(
        !err.transport_retryable,
        "cap failures must not retry: {err:?}"
    );
    assert!(err.message.contains("line"), "message was: {}", err.message);
}

#[tokio::test]
async fn invalid_base_urls_fail_cleanly_and_send_no_request() {
    // Resolution layer (userinfo / ftp) is covered by unit tests;
    // here a directly-constructed provider with a retargeted base
    // URL must fail at the transport with the clean validation
    // error and never reach the mock server.
    let (base, cap) = spawn_mock(200, vec![], vec![b"data: [DONE]\n\n".to_vec()]).await;
    let addr = base.strip_prefix("http://").expect("mock base shape");
    for bad_base in [
        format!("http://user:pass@{addr}"),
        "ftp://127.0.0.1:9/v1".to_string(),
    ] {
        let provider = OpenAiProvider::new(bad_base.clone(), "k".to_string(), "gpt-x".to_string());
        let err = match provider.stream(&ctx(), request("hello")).await {
            Ok(_) => panic!("base {bad_base} must fail before sending"),
            Err(err) => err,
        };
        assert!(!err.transport_retryable, "{bad_base}: {err:?}");
        assert!(
            err.message.contains("base_url"),
            "{bad_base}: message was {}",
            err.message
        );
        assert!(
            !err.message.contains("pass"),
            "userinfo must not be echoed: {}",
            err.message
        );
    }
    // Give any erroneous connection a chance to register, then
    // prove the mock never saw a request.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.headers.is_empty(),
        "no request may be sent for invalid bases, got: {:?}",
        cap.headers
    );
}

fn shell_tool_def() -> ToolDef {
    ToolDef {
        name: "shell".to_string(),
        description: "Run a shell command".to_string(),
        input_schema: serde_json::json!({
            "type": "object",
            "properties": {"command": {"type": "string"}},
            "required": ["command"],
        }),
    }
}

fn tool_call_part(id: &str) -> ContentPart {
    ContentPart::ToolCall(proto::ToolCall {
        id: id.to_string(),
        name: "shell".to_string(),
        input: "{\"command\":\"ls\"}".to_string(),
        provider_executed: false,
        call_type: "function".to_string(),
        finished: true,
        started_at_ms: 0,
    })
}

fn tool_result_part(id: &str, content: &str, is_error: bool) -> ContentPart {
    ContentPart::ToolResult(proto::ToolResult {
        tool_call_id: id.to_string(),
        name: "shell".to_string(),
        content: content.to_string(),
        data: String::new(),
        mime_type: String::new(),
        metadata: String::new(),
        is_error,
        finished_at_ms: 0,
    })
}

#[tokio::test]
async fn openai_tool_loop_wire_tools_and_tool_result() {
    // A step-2-shaped request: empty prompt (the user turn rides in
    // the transcript), an assistant tool call, a tool result, and
    // the shell tool definition.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "run ls".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![tool_call_part("call_1")],
            ..Default::default()
        },
        Message {
            role: "tool".to_string(),
            parts: vec![tool_result_part("call_1", "ran", false)],
            ..Default::default()
        },
    ];
    req.tools = vec![shell_tool_def()];
    let parts = collect(&provider, req).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([{
            "type": "function",
            "function": {
                "name": "shell",
                "description": "Run a shell command",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
        }]),
        "OpenAI tools wire shape: {}",
        cap.body
    );
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "run ls"},
            {"role": "assistant", "tool_calls": [{
                "id": "call_1",
                "type": "function",
                "function": {"name": "shell", "arguments": "{\"command\":\"ls\"}"},
            }]},
            {"role": "tool", "tool_call_id": "call_1", "content": "ran"},
        ]),
        "step-2 OpenAI messages (no trailing user turn for the empty prompt): {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_tool_loop_wire_tools_and_tool_result() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_7\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "run ls".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![tool_call_part("toolu_1")],
            ..Default::default()
        },
        Message {
            role: "tool".to_string(),
            parts: vec![tool_result_part("toolu_1", "ran", false)],
            ..Default::default()
        },
        Message {
            role: "tool".to_string(),
            parts: vec![tool_result_part("toolu_2", "boom", true)],
            ..Default::default()
        },
    ];
    req.tools = vec![shell_tool_def()];
    let parts = collect_anthropic(&provider, req).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    assert_eq!(parts[0], ProviderPart::Text("ok".to_string()));
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([{
            "name": "shell",
            "description": "Run a shell command",
            "input_schema": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        }]),
        "Anthropic tools wire shape: {}",
        cap.body
    );
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "run ls"},
            {"role": "assistant", "content": [{
                "type": "tool_use",
                "id": "toolu_1",
                "name": "shell",
                "input": {"command": "ls"},
            }]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_1", "content": "ran", "is_error": false},
                {"type": "tool_result", "tool_use_id": "toolu_2", "content": "boom", "is_error": true},
            ]},
        ]),
        "step-2 Anthropic messages: consecutive tool results group into one user turn: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_text_chunks_stop_and_usage_finish() {
    // (a) Two text chunks + STOP + usage (arriving in a trailing
    // chunk, as in the Go stream test) -> reasoning part for the
    // thought chunk, then text parts and Finish(end_turn, usage).
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"think\",\"thought\":true}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}]}\n\n",
        "data: {\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":5,\"totalTokenCount\":15}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Reasoning {
                text: "think".to_string(),
                signature: None,
            },
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 5,
                    total_tokens: 15,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.request_line,
        "POST /v1beta/models/gemini-x:streamGenerateContent?alt=sse HTTP/1.1"
    );
    let api_key = cap
        .headers
        .iter()
        .find(|(name, _)| name == "x-goog-api-key")
        .map(|(_, value)| value.clone());
    assert_eq!(api_key.as_deref(), Some("test-key"));
    assert_eq!(
        cap.body["contents"],
        serde_json::json!([{"role": "user", "parts": [{"text": "hello"}]}])
    );
    assert!(
        cap.body.get("generationConfig").is_none(),
        "no maxOutputTokens carried -> no generationConfig: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_function_calls_accumulate_before_tool_use_finish() {
    // (b) One functionCall part per chunk, each complete: both
    // accumulate and emit (in order) before the finish. STOP with
    // any functionCall present maps to tool_use, per Go.
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"id\":\"call-1\",\"name\":\"do\",\"args\":{\"x\":1}}}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"id\":\"call-2\",\"name\":\"shell\",\"args\":{\"command\":\"ls\"}}}]},\"finishReason\":\"STOP\"}]}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("run it")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "call-1".to_string(),
                name: "do".to_string(),
                input: "{\"x\":1}".to_string(),
                provider_executed: false,
            },
            ProviderPart::ToolCall {
                id: "call-2".to_string(),
                name: "shell".to_string(),
                input: "{\"command\":\"ls\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ]
    );
}

#[tokio::test]
async fn google_http_429_error_envelope_surfaces_status_and_message() {
    // (c) Google's error envelope over HTTP 429, via the shared
    // transport parser.
    let body = r#"{"error":{"code":429,"message":"quota exceeded","status":"RESOURCE_EXHAUSTED"}}"#;
    let (base, _cap) = spawn_mock(429, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let err: ProviderError = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("429 must fail the stream open"),
        Err(err) => err,
    };
    assert_eq!(err.status, 429);
    assert_eq!(err.message, "quota exceeded");
    assert_eq!(err.title, "Too Many Requests");
    assert!(!err.transport_retryable, "http() never marks retryable");
}

#[tokio::test]
async fn google_stream_close_without_finish_reason_ends_without_finish() {
    // (d) EOF with no finishReason anywhere: the stream simply
    // ends (text parts only, no Finish, no synthesized error) and
    // the supervisor's EOF rule reports the truncated step.
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]}}]}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
        ]
    );
}

#[tokio::test]
async fn google_safety_finish_reason_maps_to_content_filter() {
    // Go safety group -> content_filter; the verbatim uppercase
    // reason would bypass the supervisor's mapping entirely.
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]},\"finishReason\":\"SAFETY\"}]}\n\n";
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::finish("content_filter"),
        ]
    );
}

#[tokio::test]
async fn google_recitation_finish_reason_maps_to_error() {
    // Go recitation group -> error (the supervisor's
    // banner/error finish arm).
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]},\"finishReason\":\"RECITATION\"}]}\n\n";
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::finish("error"),
        ]
    );
}

#[tokio::test]
async fn google_other_finish_reason_maps_to_other() {
    // Uppercase OTHER -> other, the spelling the supervisor's
    // banner arm handles; verbatim OTHER would end the turn as
    // a normal completion with no banner.
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]},\"finishReason\":\"OTHER\"}]}\n\n";
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::finish("other"),
        ]
    );
}

#[tokio::test]
async fn google_function_call_overrides_safety_finish_to_tool_use() {
    // Go stream ordering: accumulated tool calls force the
    // tool-calls finish regardless of the mapped reason.
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"id\":\"call-1\",\"name\":\"do\",\"args\":{\"x\":1}}}]},\"finishReason\":\"SAFETY\"}]}\n\n";
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "call-1".to_string(),
                name: "do".to_string(),
                input: "{\"x\":1}".to_string(),
                provider_executed: false,
            },
            ProviderPart::finish("tool_use"),
        ]
    );
}

#[tokio::test]
async fn google_mid_stream_error_payload_ends_with_error_part() {
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"error\":{\"code\":500,\"message\":\"boom\",\"status\":\"INTERNAL\"}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Error(ProviderError::new("boom")),
        ]
    );
}

#[tokio::test]
async fn google_request_carries_contents_tools_and_max_output_tokens() {
    // Step-2 shape: assistant functionCall + tool result ride as
    // model/user contents; tool definitions convert to Google
    // functionDeclarations; carried max tokens land in
    // generationConfig.maxOutputTokens.
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "sekrit".to_string(), "gemini-x".to_string())
        .with_max_tokens(1234);
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "run ls".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![tool_call_part("call_1")],
            ..Default::default()
        },
        Message {
            role: "tool".to_string(),
            parts: vec![tool_result_part("call_1", "ran", false)],
            ..Default::default()
        },
    ];
    req.tools = vec![shell_tool_def()];
    let parts = collect_google(&provider, req).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["contents"],
        serde_json::json!([
            {"role": "user", "parts": [{"text": "run ls"}]},
            {"role": "model", "parts": [{"functionCall": {
                "id": "call_1",
                "name": "shell",
                "args": {"command": "ls"},
            }}]},
            {"role": "user", "parts": [{"functionResponse": {
                "id": "call_1",
                "name": "shell",
                "response": {"result": "ran"},
            }}]},
        ]),
        "step-2 Google contents: {}",
        cap.body
    );
    assert_eq!(
        cap.body["generationConfig"],
        serde_json::json!({"maxOutputTokens": 1234})
    );
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([{
            "functionDeclarations": [{
                "name": "shell",
                "description": "Run a shell command",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {"command": {"type": "STRING"}},
                    "required": ["command"],
                },
            }],
        }]),
        "Google tools wire shape: {}",
        cap.body
    );
    let api_key = cap
        .headers
        .iter()
        .find(|(name, _)| name == "x-goog-api-key")
        .map(|(_, value)| value.clone());
    assert_eq!(api_key.as_deref(), Some("sekrit"));
}

#[tokio::test]
async fn google_empty_api_key_omits_api_key_header() {
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, String::new(), "gemini-x".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2);
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.headers.iter().all(|(name, _)| name != "x-goog-api-key"),
        "empty api key must omit x-goog-api-key, got: {:?}",
        cap.headers
    );
}

#[tokio::test]
async fn azure_chat_sends_api_key_canonical_path_and_no_api_version_without_env() {
    // Canonical Azure chat composition (Go parseAzureURL form):
    // a non-Azure mock base passes through unchanged, the
    // deployment rides as the body's `model` only, and no
    // `api-version` query is sent while
    // AZURE_OPENAI_API_VERSION is unset. The Task 2
    // deployment-path composition is deliberately replaced.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = serde_json::json!({
        "providers": {
            "az": {"type": "azure", "api_key": "az-key", "base_url": base}
        }
    });
    let sel = serde_json::json!({"model": "gpt-3.5", "provider": "az"});
    let (cfg, provider) = {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
        let provider = resolve_provider(&snap, &sel).expect("azure provider resolves");
        (cfg, provider)
    };
    assert!(cfg.azure, "type azure must mark the azure variant");
    assert!(
        !cfg.responses,
        "gpt-3.5 misses the IsResponsesModel port (not a list id, no generation-pattern hit)"
    );
    assert_eq!(cfg.base_url, base, "non-azure mock base passes through");
    assert!(
        cfg.query.is_empty(),
        "no api-version query without the env var: {:?}",
        cfg.query
    );
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /chat/completions HTTP/1.1");
    assert_eq!(captured_header(&cap, "api-key").as_deref(), Some("az-key"));
    assert!(
        captured_header(&cap, "authorization").is_none(),
        "azure must not send Authorization, got: {:?}",
        cap.headers
    );
    assert_eq!(
        cap.body.get("model").and_then(serde_json::Value::as_str),
        Some("gpt-3.5"),
        "deployment-as-model rides in the body only"
    );
}

#[tokio::test]
async fn azure_chat_api_version_query_comes_from_env_at_resolution() {
    // AZURE_OPENAI_API_VERSION set at resolution -> the chat
    // request carries ?api-version=<value>.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = serde_json::json!({
        "providers": {
            "az": {"type": "azure", "api_key": "az-key", "base_url": base}
        }
    });
    let sel = serde_json::json!({"model": "gpt-3.5", "provider": "az"});
    // Resolution (under the env lock) captures the query on the
    // provider; the HTTP exchange after the guard drops still
    // sends it.
    let (cfg, provider) = {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::set_var("AZURE_OPENAI_API_VERSION", "2024-10-21") }
        let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
        let provider = resolve_provider(&snap, &sel).expect("azure provider resolves");
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        (cfg, provider)
    };
    assert_eq!(
        cfg.query,
        vec![("api-version".to_string(), "2024-10-21".to_string())]
    );
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.request_line,
        "POST /chat/completions?api-version=2024-10-21 HTTP/1.1"
    );
    assert_eq!(captured_header(&cap, "api-key").as_deref(), Some("az-key"));
}

#[tokio::test]
async fn azure_bare_deployments_base_passes_through_for_nonazure_mock() {
    // A non-Azure mock base passes through with its path intact
    // (Go parseAzureURL passthrough): the client appends
    // /chat/completions once, with no api-version query (env
    // unset) and no inserted deployment segment. Replaces the
    // Task 2 bare-deployments insertion pin deliberately; the
    // canonicalization of real Azure hosts is pinned in the
    // unit tests.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = serde_json::json!({
        "providers": {
            "az": {"type": "azure", "api_key": "az-key", "base_url": format!("{base}/openai/deployments")}
        }
    });
    let sel = serde_json::json!({"model": "gpt-3.5", "provider": "az"});
    let (cfg, provider) = {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
        let provider = resolve_provider(&snap, &sel).expect("azure provider resolves");
        (cfg, provider)
    };
    assert_eq!(cfg.base_url, format!("{base}/openai/deployments"));
    assert!(cfg.query.is_empty());
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.request_line,
        "POST /openai/deployments/chat/completions HTTP/1.1"
    );
    assert_eq!(captured_header(&cap, "api-key").as_deref(), Some("az-key"));
    assert!(captured_header(&cap, "authorization").is_none());
}

#[tokio::test]
async fn anthropic_base_ending_v1_posts_single_v1_messages() {
    // A base ending in /v1 (opencode zen/go shape) composes
    // exactly one /v1: POST /zen/v1/messages.
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = AnthropicProvider::new(
        format!("{base}/zen/v1"),
        "test-key".to_string(),
        "claude-x".to_string(),
        8192,
    );
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 1, "finish only: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /zen/v1/messages HTTP/1.1");
    assert_eq!(
        captured_header(&cap, "x-api-key").as_deref(),
        Some("test-key")
    );
}

#[tokio::test]
async fn anthropic_bearer_style_sends_authorization_not_x_api_key() {
    // MiniMax rows resolve with Bearer auth style: the key
    // rides Authorization, never x-api-key (Go parity).
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "mm-key".to_string(), "MiniMax-M2".to_string(), 8192)
            .with_auth_style(AnthropicAuthStyle::Bearer);
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 1, "finish only: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /v1/messages HTTP/1.1");
    assert_eq!(
        captured_header(&cap, "authorization").as_deref(),
        Some("Bearer mm-key")
    );
    assert!(
        captured_header(&cap, "x-api-key").is_none(),
        "bearer style must not send x-api-key, got: {:?}",
        cap.headers
    );
}

#[tokio::test]
async fn azure_responses_model_uses_api_key_header_and_responses_path() {
    // gpt-5 prefix on the azure kind selects the Responses client.
    // Per Go's azure wiring the Responses variant rides the
    // canonical `/openai/v1` base (no deployment segment, no
    // api-version query) with the azure api-key header: the
    // composed request is exactly one `/openai/v1/responses`.
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"hi\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = serde_json::json!({
        "providers": {
            "az": {"type": "azure", "api_key": "az-key", "base_url": format!("{base}/openai/v1")}
        }
    });
    let sel = serde_json::json!({"model": "gpt-5", "provider": "az"});
    let cfg = resolve_provider_config(&snap, &sel).expect("azure entry resolves");
    assert!(cfg.azure);
    assert!(cfg.responses, "gpt-5 prefix selects Responses");
    assert_eq!(cfg.base_url, format!("{base}/openai/v1"));
    assert!(
        cfg.query.is_empty(),
        "azure Responses carries no api-version query: {:?}",
        cfg.query
    );
    let provider = resolve_provider(&snap, &sel).expect("azure provider resolves");
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("hi".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 1,
                    total_tokens: 4,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /openai/v1/responses HTTP/1.1");
    assert_eq!(captured_header(&cap, "api-key").as_deref(), Some("az-key"));
    assert!(captured_header(&cap, "authorization").is_none());
}

#[tokio::test]
async fn responses_text_deltas_then_completed_end_turn_with_usage() {
    let body = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"delta\":\"Hello\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"delta\":\" world\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"Hello world\"}]}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":12,\"output_tokens\":4,\"total_tokens\":16,\"input_tokens_details\":{\"cached_tokens\":2},\"output_tokens_details\":{\"reasoning_tokens\":0}}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "sekrit".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hello".to_string()),
            ProviderPart::Text(" world".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                // Go responsesUsage: cached input subtracted,
                // total = raw input + output; the 2 cached
                // tokens ride as cache-read.
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 4,
                    total_tokens: 16,
                    cache_read_tokens: 2,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /responses HTTP/1.1");
    assert_eq!(
        captured_header(&cap, "authorization").as_deref(),
        Some("Bearer sekrit")
    );
    assert_eq!(cap.body["model"], "gpt-5");
    assert_eq!(cap.body["stream"], true);
    assert_eq!(
        cap.body["input"],
        serde_json::json!([{
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "hello"}],
        }])
    );
    assert!(
        cap.body.get("tools").is_none(),
        "no tools offered: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_function_call_deltas_join_before_tool_use_finish() {
    let body = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_3\",\"status\":\"in_progress\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_9\",\"name\":\"get_weather\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"output_index\":0,\"delta\":\"{\\\"city\\\":\"}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"output_index\":0,\"delta\":\"\\\"Paris\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_9\",\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\\\"Paris\\\"}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_3\",\"status\":\"completed\",\"usage\":{\"input_tokens\":9,\"output_tokens\":5}}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("weather?")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::ToolCall {
                id: "call_9".to_string(),
                name: "get_weather".to_string(),
                input: "{\"city\":\"Paris\"}".to_string(),
                provider_executed: false,
            },
            ProviderPart::Finish {
                reason: "tool_use".to_string(),
                usage: Usage {
                    input_tokens: 9,
                    output_tokens: 5,
                    total_tokens: 14,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn responses_request_carries_transcript_tools_and_function_call_output() {
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"ok\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_4\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "run ls".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![tool_call_part("call_1")],
            ..Default::default()
        },
        Message {
            role: "tool".to_string(),
            parts: vec![tool_result_part("call_1", "ran", false)],
            ..Default::default()
        },
    ];
    req.tools = vec![shell_tool_def()];
    let parts = collect_responses(&provider, req).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    assert_eq!(parts[0], ProviderPart::Text("ok".to_string()));
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["input"],
        serde_json::json!([
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "run ls"}]},
            {"type": "function_call", "call_id": "call_1", "name": "shell", "arguments": "{\"command\":\"ls\"}"},
            {"type": "function_call_output", "call_id": "call_1", "output": "ran"},
        ]),
        "step-2 Responses input (Go responses_prompt.go shapes): {}",
        cap.body
    );
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([{
            "type": "function",
            "name": "shell",
            "description": "Run a shell command",
            "parameters": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        }]),
        "Responses tools wire shape: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_web_search_provider_defined_tool_advertised_with_args() {
    // Mirrors Go fantasy `WithProviderDefinedTools(openai.WebSearchTool(...))`
    // reaching `toWebSearchToolParam` (responses_prompt.go:369): the
    // provider-defined def rides `tools[]` as `{type:"web_search", ...}`
    // after the function tools, with `allowed_domains` nested under
    // `filters` and `user_location` fields passed through when set.
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"ok\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_w1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let mut req = request("search the web");
    req.tools = vec![shell_tool_def()];
    req.provider_defined_tools = vec![ProviderDefinedToolDef {
        id: "web_search".to_string(),
        name: "web_search".to_string(),
        args: serde_json::json!({
            "search_context_size": "high",
            "allowed_domains": ["example.com"],
            "user_location": {"city": "Paris", "country": "FR"},
        }),
    }];
    let parts = collect_responses(&provider, req).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([
            {
                "type": "function",
                "name": "shell",
                "description": "Run a shell command",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
            {
                "type": "web_search",
                "search_context_size": "high",
                "filters": {"allowed_domains": ["example.com"]},
                "user_location": {"city": "Paris", "country": "FR"},
            },
        ]),
        "Responses tools incl web_search wire shape (Go toWebSearchToolParam): {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_web_search_absent_without_provider_defined_tool() {
    // No provider-defined def supplied (the only production state:
    // Go Crush registers none) -> no web_search def is advertised.
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"ok\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_w2\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let mut req = request("hi");
    req.tools = vec![shell_tool_def()];
    let _parts = collect_responses(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    let tools = cap.body["tools"].as_array().expect("tools array");
    assert!(
        tools
            .iter()
            .all(|tool| tool.get("type").and_then(serde_json::Value::as_str) != Some("web_search")),
        "web_search must not be advertised unprompted: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_web_search_call_becomes_provider_executed_parts() {
    // Go responses.go:594-617: a done `web_search_call` yields a
    // provider-executed ToolCall followed by a provider-executed
    // ToolResult carrying WebSearchCallMetadata{item_id, action};
    // it does not count as a function call for the finish reason.
    let body = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\",\"status\":\"in_progress\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"web_search_call\",\"id\":\"ws_1\",\"status\":\"completed\",\"action\":{\"type\":\"search\",\"query\":\"rust 1.90\",\"sources\":[{\"type\":\"url\",\"url\":\"https://example.com/a\"},{\"type\":\"url\",\"url\":\"https://example.com/b\"}]}}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"found it\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_w3\",\"status\":\"completed\",\"usage\":{\"input_tokens\":20,\"output_tokens\":6}}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("news?")).await;
    assert_eq!(
        parts.len(),
        4,
        "text, provider call, provider result, finish: {parts:?}"
    );
    assert_eq!(parts[0], ProviderPart::Text("found it".to_string()));
    assert_eq!(
        parts[1],
        ProviderPart::ToolCall {
            id: "ws_1".to_string(),
            name: "web_search".to_string(),
            input: String::new(),
            provider_executed: true,
        }
    );
    let ProviderPart::ToolResult {
        id,
        name,
        output,
        provider_executed,
        metadata,
    } = &parts[2]
    else {
        panic!("third part must be the provider ToolResult: {parts:?}");
    };
    assert_eq!(id, "ws_1");
    assert_eq!(name, "web_search");
    assert_eq!(output, "");
    assert!(*provider_executed);
    let meta: serde_json::Value = serde_json::from_str(metadata).expect("metadata is JSON");
    assert_eq!(
        meta,
        serde_json::json!({
            "item_id": "ws_1",
            "action": {
                "type": "search",
                "query": "rust 1.90",
                "sources": [
                    {"type": "url", "url": "https://example.com/a"},
                    {"type": "url", "url": "https://example.com/b"},
                ],
            },
        }),
        "WebSearchCallMetadata round-trip shape: {meta}"
    );
    let ProviderPart::Finish { reason, .. } = &parts[3] else {
        panic!("fourth part must be Finish: {parts:?}");
    };
    assert_eq!(
        reason, "end_turn",
        "web_search alone does not make a tool_use finish (Go hasFunctionCall)"
    );
}

#[tokio::test]
async fn responses_web_search_replay_reconstructs_call_item() {
    // Stored provider-executed parts replay as a reconstructed
    // `web_search_call` input item (id + action from the result
    // metadata); never as function_call/function_call_output.
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"ok\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_w4\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "news?".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::ToolCall(proto::ToolCall {
                    id: "ws_1".to_string(),
                    name: "web_search".to_string(),
                    input: String::new(),
                    provider_executed: true,
                    ..Default::default()
                }),
                ContentPart::ToolResult(proto::ToolResult {
                    tool_call_id: "ws_1".to_string(),
                    name: "web_search".to_string(),
                    content: String::new(),
                    metadata: serde_json::json!({
                        "item_id": "ws_1",
                        "action": {
                            "type": "search",
                            "query": "rust 1.90",
                            "sources": [{"type": "url", "url": "https://example.com/a"}],
                        },
                    })
                    .to_string(),
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "found it".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        },
    ];
    let _parts = collect_responses(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["input"],
        serde_json::json!([
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "news?"}]},
            {"type": "message", "role": "assistant", "content": "found it"},
            {"type": "web_search_call", "id": "ws_1", "action": {"type": "search", "query": "rust 1.90", "sources": [{"type": "url", "url": "https://example.com/a"}]}},
        ]),
        "reconstructed web_search_call replay: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_web_search_provider_defined_tool_advertised_with_args() {
    // Mirrors Go `webSearchTool` (liteprovider/anthropic/request.go:
    // 727): a supplied `web_search` provider-defined def rides
    // `tools[]` as `{type:"web_search_20250305", name:"web_search", …}`
    // after the function tools, with allowed/blocked domains,
    // max_uses, and user_location pins passed through when set.
    let body = concat!(
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("search the web");
    req.tools = vec![shell_tool_def()];
    req.provider_defined_tools = vec![ProviderDefinedToolDef {
        id: "web_search".to_string(),
        name: "web_search".to_string(),
        args: serde_json::json!({
            "allowed_domains": ["example.com"],
            "blocked_domains": ["spam.example"],
            "max_uses": 5,
            "user_location": {"city": "Paris", "country": "FR"},
        }),
    }];
    let parts = collect_anthropic(&provider, req).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["tools"],
        serde_json::json!([
            {
                "name": "shell",
                "description": "Run a shell command",
                "input_schema": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
            {
                "type": "web_search_20250305",
                "name": "web_search",
                "allowed_domains": ["example.com"],
                "blocked_domains": ["spam.example"],
                "max_uses": 5,
                "user_location": {"city": "Paris", "country": "FR"},
            },
        ]),
        "Anthropic tools incl web_search server tool wire shape (Go webSearchTool): {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_web_search_absent_without_provider_defined_tool() {
    // No provider-defined def supplied (the only production state:
    // Go Crush registers none) -> no server tool is advertised.
    let body = concat!(
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("hi");
    req.tools = vec![shell_tool_def()];
    let _parts = collect_anthropic(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    let tools = cap.body["tools"].as_array().expect("tools array");
    assert!(
        tools
            .iter()
            .all(|tool| tool.get("type").and_then(serde_json::Value::as_str)
                != Some("web_search_20250305")),
        "web_search must not be advertised unprompted: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_web_search_blocks_become_provider_executed_parts() {
    // Go fantasy anthropic stream: a `server_tool_use` block yields a
    // provider-executed ToolCall (id from the block, name web_search,
    // input accumulated from deltas) and the following
    // `web_search_tool_result` block yields a provider-executed
    // ToolResult linked by tool_use_id whose metadata carries the
    // WebSearchResultMetadata{results} round-trip shape.
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_w1\",\"usage\":{\"input_tokens\":20,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"server_tool_use\",\"id\":\"srvtoolu_1\",\"name\":\"web_search\",\"input\":{}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"query\\\": \\\"rust 1.90\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"web_search_tool_result\",\"tool_use_id\":\"srvtoolu_1\",\"content\":[{\"type\":\"web_search_result\",\"url\":\"https://example.com/a\",\"title\":\"Rust A\",\"encrypted_content\":\"enc-a\",\"page_age\":\"3 days ago\"},{\"type\":\"web_search_result\",\"url\":\"https://example.com/b\",\"title\":\"Rust B\",\"encrypted_content\":\"enc-b\"}]}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"found it\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":9}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("news?")).await;
    assert_eq!(
        parts.len(),
        4,
        "provider call, provider result, text, finish: {parts:?}"
    );
    assert_eq!(
        parts[0],
        ProviderPart::ToolCall {
            id: "srvtoolu_1".to_string(),
            name: "web_search".to_string(),
            input: "{\"query\": \"rust 1.90\"}".to_string(),
            provider_executed: true,
        }
    );
    let ProviderPart::ToolResult {
        id,
        name,
        output,
        provider_executed,
        metadata,
    } = &parts[1]
    else {
        panic!("second part must be the provider ToolResult: {parts:?}");
    };
    assert_eq!(id, "srvtoolu_1");
    assert_eq!(name, "web_search");
    assert_eq!(output, "");
    assert!(*provider_executed);
    let meta: serde_json::Value = serde_json::from_str(metadata).expect("metadata is JSON");
    assert_eq!(
        meta,
        serde_json::json!({
            "results": [
                {
                    "url": "https://example.com/a",
                    "title": "Rust A",
                    "encrypted_content": "enc-a",
                    "page_age": "3 days ago",
                },
                {
                    "url": "https://example.com/b",
                    "title": "Rust B",
                    "encrypted_content": "enc-b",
                },
            ],
        }),
        "WebSearchResultMetadata round-trip shape: {meta}"
    );
    assert_eq!(parts[2], ProviderPart::Text("found it".to_string()));
    let ProviderPart::Finish { reason, usage } = &parts[3] else {
        panic!("fourth part must be Finish: {parts:?}");
    };
    assert_eq!(reason, "end_turn");
    assert_eq!(usage.total_tokens, 29);
}

#[tokio::test]
async fn anthropic_web_search_error_block_preserves_error_code() {
    // A `web_search_tool_result_error` content object yields a
    // provider-executed ToolResult with empty output and the
    // error_code preserved in metadata (Go WebSearchResultMetadata).
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_w2\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"server_tool_use\",\"id\":\"srvtoolu_2\",\"name\":\"web_search\",\"input\":{}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"query\\\": \\\"x\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"web_search_tool_result\",\"tool_use_id\":\"srvtoolu_2\",\"content\":{\"type\":\"web_search_tool_result_error\",\"error_code\":\"max_uses_exceeded\"}}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":4}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("news?")).await;
    assert_eq!(parts.len(), 3, "provider call, result, finish: {parts:?}");
    let ProviderPart::ToolResult {
        id,
        name,
        output,
        provider_executed,
        metadata,
    } = &parts[1]
    else {
        panic!("second part must be the provider ToolResult: {parts:?}");
    };
    assert_eq!(id, "srvtoolu_2");
    assert_eq!(name, "web_search");
    assert_eq!(output, "");
    assert!(*provider_executed);
    let meta: serde_json::Value = serde_json::from_str(metadata).expect("metadata is JSON");
    assert_eq!(
        meta,
        serde_json::json!({"error_code": "max_uses_exceeded"}),
        "error_code round-trip shape: {meta}"
    );
}

#[tokio::test]
async fn anthropic_web_search_replay_reconstructs_server_pair() {
    // Stored provider-executed parts replay inside the assistant
    // message, in stored order, as a `server_tool_use` block plus
    // a reconstructed `web_search_tool_result` block (content
    // rebuilt from the result metadata) before the following
    // text; never as a user-turn tool_result.
    let body = concat!(
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "news?".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::ToolCall(proto::ToolCall {
                    id: "srvtoolu_1".to_string(),
                    name: "web_search".to_string(),
                    input: "{\"query\": \"rust 1.90\"}".to_string(),
                    provider_executed: true,
                    ..Default::default()
                }),
                ContentPart::ToolResult(proto::ToolResult {
                    tool_call_id: "srvtoolu_1".to_string(),
                    name: "web_search".to_string(),
                    content: String::new(),
                    metadata: serde_json::json!({
                        "results": [
                            {
                                "url": "https://example.com/a",
                                "title": "Rust A",
                                "encrypted_content": "enc-a",
                                "page_age": "3 days ago",
                            },
                        ],
                    })
                    .to_string(),
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "found it".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        },
    ];
    let _parts = collect_anthropic(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "news?"},
            {"role": "assistant", "content": [
                {
                    "type": "server_tool_use",
                    "id": "srvtoolu_1",
                    "name": "web_search",
                    "input": {"query": "rust 1.90"},
                },
                {
                    "type": "web_search_tool_result",
                    "tool_use_id": "srvtoolu_1",
                    "content": [
                        {
                            "type": "web_search_result",
                            "url": "https://example.com/a",
                            "title": "Rust A",
                            "encrypted_content": "enc-a",
                            "page_age": "3 days ago",
                        },
                    ],
                },
                {"type": "text", "text": "found it"},
            ]},
        ]),
        "reconstructed server-tool pair replay: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_web_search_unpaired_provider_call_skipped_in_replay() {
    // A provider-executed call with no paired result part (cancel
    // between the call and result blocks) reconstructs nothing:
    // no dangling server_tool_use and no orphan tool_result.
    let body = concat!(
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "news?".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![
                ContentPart::ToolCall(proto::ToolCall {
                    id: "srvtoolu_9".to_string(),
                    name: "web_search".to_string(),
                    input: "{\"query\": \"rust\"}".to_string(),
                    provider_executed: true,
                    ..Default::default()
                }),
                ContentPart::Text(TextContent {
                    text: "partial".to_string(),
                    hidden: false,
                }),
            ],
            ..Default::default()
        },
    ];
    let _parts = collect_anthropic(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "user", "content": "news?"},
            {"role": "assistant", "content": "partial"},
        ]),
        "unpaired provider call must reconstruct nothing: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_failed_event_is_error_part() {
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"partial\"}\n\n",
        "data: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_5\",\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"boom\"}}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::Error(ProviderError::http(
                0,
                "response failed",
                "boom (code: server_error)",
                vec![],
            )),
        ]
    );
}

#[tokio::test]
async fn responses_error_event_is_error_part() {
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"partial\"}\n\n",
        "data: {\"type\":\"error\",\"code\":\"server_error\",\"message\":\"boom\"}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::Error(ProviderError::http(
                0,
                "response error",
                "boom (code: server_error)",
                vec![],
            )),
        ]
    );
}

#[tokio::test]
async fn responses_incomplete_max_output_tokens_maps_to_max_tokens() {
    let body = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"part\"}\n\n",
        "data: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"resp_6\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":9,\"output_tokens\":5}}}\n\n",
    );
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("part".to_string()),
            ProviderPart::Finish {
                reason: "max_tokens".to_string(),
                usage: Usage {
                    input_tokens: 9,
                    output_tokens: 5,
                    total_tokens: 14,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
}

#[tokio::test]
async fn responses_stream_without_terminal_event_ends_with_error() {
    let body = "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"partial\"}\n\n";
    let (base, _cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("partial".to_string()),
            ProviderPart::Error(ProviderError::new("provider stream ended without finish")),
        ]
    );
}

// ---- AWS Bedrock InvokeModel (eventstream + SigV4) ----

/// Serializes env-mutating bedrock tests: the AWS credential env
/// vars are process-global, so the bearer/no-creds resolution
/// tests must not interleave.
static BEDROCK_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const AWS_ENV_VARS: [&str; 10] = [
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
];

fn clear_aws_env() {
    for name in AWS_ENV_VARS {
        unsafe { std::env::remove_var(name) }
    }
    // The local chain also reads the shared config/credentials
    // files: point them at nonexistent temp paths so a
    // developer `~/.aws` can never satisfy (or region-shift)
    // these tests.
    let none_dir =
        std::env::temp_dir().join(format!("crush-sup-bedrock-none-{}", std::process::id()));
    unsafe {
        std::env::set_var("AWS_CONFIG_FILE", none_dir.join("config"));
        std::env::set_var("AWS_SHARED_CREDENTIALS_FILE", none_dir.join("credentials"));
    }
}

/// Bitwise CRC-32 (IEEE, reflected) for hand-framing eventstream
/// messages in tests, independent of the implementation's table.
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Minimal standard-base64 encoder for chunk payloads.
fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            u32::from(chunk[0]),
            u32::from(*chunk.get(1).unwrap_or(&0)),
            u32::from(*chunk.get(2).unwrap_or(&0)),
        ];
        let n = (b[0] << 16) | (b[1] << 8) | b[2];
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// One string-typed eventstream header (type 7).
fn es_string_header(name: &str, value: &str) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(name.len() as u8);
    out.extend_from_slice(name.as_bytes());
    out.push(7);
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    out
}

/// Frames one eventstream message: prelude (total length,
/// headers length, prelude CRC), headers, payload, message CRC.
fn es_frame(headers: &[u8], payload: &[u8]) -> Vec<u8> {
    let total_length = (12 + headers.len() + payload.len() + 4) as u32;
    let mut frame = Vec::new();
    frame.extend_from_slice(&total_length.to_be_bytes());
    frame.extend_from_slice(&(headers.len() as u32).to_be_bytes());
    let prelude_crc = crc32_ieee(&frame);
    frame.extend_from_slice(&prelude_crc.to_be_bytes());
    frame.extend_from_slice(headers);
    frame.extend_from_slice(payload);
    let message_crc = crc32_ieee(&frame);
    frame.extend_from_slice(&message_crc.to_be_bytes());
    frame
}

/// A Bedrock `chunk` event carrying one Anthropic event JSON.
fn bedrock_chunk_frame(anthropic_event_json: &str) -> Vec<u8> {
    let mut headers = es_string_header(":message-type", "event");
    headers.extend(es_string_header(":event-type", "chunk"));
    headers.extend(es_string_header(":content-type", "application/json"));
    let payload = serde_json::json!({
        "bytes": base64_encode(anthropic_event_json.as_bytes()),
    })
    .to_string();
    es_frame(&headers, payload.as_bytes())
}

fn bedrock_exception_frame(exception_type: &str, payload_json: &str) -> Vec<u8> {
    let mut headers = es_string_header(":message-type", "exception");
    headers.extend(es_string_header(":exception-type", exception_type));
    headers.extend(es_string_header(":content-type", "application/json"));
    es_frame(&headers, payload_json.as_bytes())
}

fn bedrock_error_frame(code: &str, message: &str) -> Vec<u8> {
    let mut headers = es_string_header(":message-type", "error");
    headers.extend(es_string_header(":error-code", code));
    headers.extend(es_string_header(":error-message", message));
    es_frame(&headers, b"")
}

fn bedrock_sigv4_provider(base: String) -> BedrockProvider {
    BedrockProvider::new(
        Arc::new(Transport::new()),
        "us-east-1".to_string(),
        "claude-x".to_string(),
        BedrockCredentials::SigV4(SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        }),
    )
    .with_base_url(base)
}

async fn collect_bedrock(provider: &BedrockProvider, req: ProviderRequest) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

fn eventstream_response_headers() -> Vec<(String, String)> {
    vec![(
        "content-type".to_string(),
        "application/vnd.amazon.eventstream".to_string(),
    )]
}

#[tokio::test]
async fn bedrock_sigv4_request_and_chunk_events_stream_text_then_finish() {
    let mut body = bedrock_chunk_frame(
        r#"{"type":"message_start","message":{"usage":{"input_tokens":7,"output_tokens":1}}}"#,
    );
    body.extend(bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}"#,
    ));
    body.extend(bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}"#,
    ));
    body.extend(bedrock_chunk_frame(
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}"#,
    ));
    body.extend(bedrock_chunk_frame(r#"{"type":"message_stop"}"#));
    // Split the writes mid-frame: partial frames must buffer.
    let split = body.len() / 3;
    let (base, cap) = spawn_mock(
        200,
        eventstream_response_headers(),
        vec![body[..split].to_vec(), body[split..].to_vec()],
    )
    .await;
    let provider = bedrock_sigv4_provider(base);
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 7,
                    output_tokens: 5,
                    total_tokens: 12,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.request_line,
        "POST /model/claude-x/invoke-with-response-stream HTTP/1.1"
    );
    let authorization = captured_header(&cap, "authorization").expect("authorization header");
    assert!(
        authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"),
        "authorization was: {authorization}"
    );
    assert!(
        authorization.contains("/us-east-1/bedrock/aws4_request"),
        "authorization was: {authorization}"
    );
    assert!(
        authorization.contains("SignedHeaders=content-type;host;x-amz-date"),
        "authorization was: {authorization}"
    );
    assert!(
        authorization.contains("Signature="),
        "authorization was: {authorization}"
    );
    assert!(
        captured_header(&cap, "x-amz-date").is_some(),
        "x-amz-date must be sent"
    );
    assert_eq!(
        captured_header(&cap, "content-type").as_deref(),
        Some("application/json")
    );
    assert_eq!(cap.body["anthropic_version"], "bedrock-2023-05-31");
    assert!(
        cap.body.get("model").is_none(),
        "Go deletes model from the Bedrock body: {}",
        cap.body
    );
    assert!(
        cap.body.get("stream").is_none(),
        "Go deletes stream from the Bedrock body: {}",
        cap.body
    );
    assert_eq!(cap.body["max_tokens"], 8192);
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([{"role": "user", "content": "hello"}])
    );
}

#[tokio::test]
async fn bedrock_exception_frame_yields_error_part() {
    let body = bedrock_exception_frame(
        "ValidationException",
        r#"{"message":"bad input","__type":"ValidationException"}"#,
    );
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert_eq!(err.message, "bad input");
    assert_eq!(err.status, 0);
    assert!(!err.transport_retryable, "{err:?}");
}

#[tokio::test]
async fn bedrock_error_frame_yields_error_part() {
    let body = bedrock_error_frame("ThrottlingException", "slow down");
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert_eq!(err.message, "slow down");
}

#[tokio::test]
async fn bedrock_garbage_frame_is_a_clean_error() {
    let (base, _cap) = spawn_mock(
        200,
        eventstream_response_headers(),
        vec![b"this is not an eventstream frame at all........".to_vec()],
    )
    .await;
    let provider = bedrock_sigv4_provider(base);
    let parts = tokio::time::timeout(
        Duration::from_secs(5),
        collect_bedrock(&provider, request("hello")),
    )
    .await
    .expect("garbage stream ends within bound");
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert!(!err.transport_retryable, "{err:?}");
}

#[tokio::test]
async fn bedrock_truncated_frame_is_a_clean_error() {
    let mut body = bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}"#,
    );
    body.truncate(body.len() / 2);
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = tokio::time::timeout(
        Duration::from_secs(5),
        collect_bedrock(&provider, request("hello")),
    )
    .await
    .expect("truncated stream ends within bound");
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert!(
        err.message.contains("truncated"),
        "message was: {}",
        err.message
    );
}

#[tokio::test]
async fn bedrock_crc_mismatch_frame_is_an_error() {
    let mut body = bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}"#,
    );
    // Flip a payload byte without fixing the message CRC.
    let last = body.len() - 5;
    body[last] ^= 0xFF;
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = tokio::time::timeout(
        Duration::from_secs(5),
        collect_bedrock(&provider, request("hello")),
    )
    .await
    .expect("crc stream ends within bound");
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert!(err.message.contains("CRC"), "message was: {}", err.message);
    assert!(!err.transport_retryable, "{err:?}");
}

#[tokio::test]
async fn bedrock_bearer_env_is_preferred_over_sigv4_credentials() {
    let _guard = BEDROCK_ENV_LOCK.lock().await;
    clear_aws_env();
    unsafe {
        std::env::set_var("AWS_BEARER_TOKEN_BEDROCK", "bearer-token-123");
        std::env::set_var("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "secret-should-not-sign");
    }
    let mut body = bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}"#,
    );
    body.extend(bedrock_chunk_frame(
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}"#,
    ));
    body.extend(bedrock_chunk_frame(r#"{"type":"message_stop"}"#));
    let (base, cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let snap = serde_json::json!({
        "providers": {"bd": {"type": "bedrock", "base_url": base}}
    });
    let sel = serde_json::json!({"model": "claude-x", "provider": "bd"});
    let provider = resolve_provider(&snap, &sel).expect("bedrock entry resolves");
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(parts[0], ProviderPart::Text("ok".to_string()));
    let cap = cap.lock().expect("capture mutex");
    let authorization = captured_header(&cap, "authorization").expect("authorization header");
    assert_eq!(authorization, "Bearer bearer-token-123");
    assert!(
        captured_header(&cap, "x-amz-date").is_none(),
        "bearer auth must not add SigV4 headers"
    );
    assert_eq!(cap.body["anthropic_version"], "bedrock-2023-05-31");
    clear_aws_env();
}

#[tokio::test]
async fn bedrock_without_env_credentials_is_a_resolution_error() {
    let _guard = BEDROCK_ENV_LOCK.lock().await;
    clear_aws_env();
    let snap = serde_json::json!({
        "providers": {"bd": {"type": "bedrock",
            "base_url": "https://bedrock-runtime.us-east-1.amazonaws.com"}}
    });
    let sel = serde_json::json!({"model": "claude-x", "provider": "bd"});
    let err = resolve_provider_config(&snap, &sel)
        .expect_err("bedrock without credentials must not resolve");
    assert_eq!(err.title, "Provider not configured");
    assert!(
        err.message.contains("AWS credentials"),
        "error must name the missing credentials: {}",
        err.message
    );
    assert!(err.message.contains("bd"), "error was: {}", err.message);
    assert!(!err.transport_retryable);
    assert!(resolve_provider(&snap, &sel).is_err());
    clear_aws_env();
}

#[tokio::test]
async fn bedrock_colon_model_id_is_percent_encoded_on_the_wire() {
    // Inference-profile model ids carry a version colon
    // (`...-v1:0`): the wire path must percent-encode it
    // (`%3A`) so the sent URI equals the SigV4-signed
    // canonical URI.
    let mut body = bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}"#,
    );
    body.extend(bedrock_chunk_frame(
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}"#,
    ));
    body.extend(bedrock_chunk_frame(r#"{"type":"message_stop"}"#));
    let (base, cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = BedrockProvider::new(
        Arc::new(Transport::new()),
        "us-east-1".to_string(),
        "us.anthropic.claude-example-v1:0".to_string(),
        BedrockCredentials::SigV4(SigV4Credentials {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
        }),
    )
    .with_base_url(base);
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    assert_eq!(parts[0], ProviderPart::Text("ok".to_string()));
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.request_line,
        "POST /model/us.anthropic.claude-example-v1%3A0/invoke-with-response-stream HTTP/1.1"
    );
    let authorization = captured_header(&cap, "authorization").expect("authorization header");
    assert!(
        authorization.contains("Signature="),
        "authorization was: {authorization}"
    );
    assert!(
        authorization.contains("SignedHeaders=content-type;host;x-amz-date"),
        "authorization was: {authorization}"
    );
}

#[tokio::test]
async fn bedrock_exception_frame_with_empty_message_is_unknown_error() {
    // Go: an empty payload message leaves the error message at
    // its "UnknownError" default (not the exception code).
    let body = bedrock_exception_frame("ValidationException", r#"{"message":""}"#);
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert_eq!(err.message, "UnknownError");
}

#[tokio::test]
async fn bedrock_exception_frame_with_unparseable_payload_is_clean_error() {
    // Go: `received exception %s: parsing exception payload
    // failed: …` translation failure, no synthesized error event.
    let body = bedrock_exception_frame("ValidationException", "not json");
    let (base, _cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base);
    let parts = tokio::time::timeout(
        Duration::from_secs(5),
        collect_bedrock(&provider, request("hello")),
    )
    .await
    .expect("unparseable exception stream ends within bound");
    assert_eq!(parts.len(), 1, "parts were: {parts:?}");
    let ProviderPart::Error(err) = &parts[0] else {
        panic!("expected error part, got: {:?}", parts[0]);
    };
    assert!(
        err.message.starts_with(
            "received exception ValidationException: \
             parsing exception payload failed:"
        ),
        "message was: {}",
        err.message
    );
    assert!(!err.transport_retryable, "{err:?}");
}

#[tokio::test]
async fn bedrock_non_eventstream_2xx_is_a_clean_error() {
    // A 2xx whose media type is not
    // application/vnd.amazon.eventstream goes through the
    // capped status/body error mapping, never the frame decoder.
    let (base, _cap) = spawn_mock(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![br#"{"message":"not an eventstream"}"#.to_vec()],
    )
    .await;
    let provider = bedrock_sigv4_provider(base);
    let err: ProviderError = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("non-eventstream 2xx must fail the stream open"),
        Err(err) => err,
    };
    assert_eq!(err.status, 200);
    assert_eq!(err.message, "not an eventstream");
    assert_eq!(err.title, "Provider error");
    assert!(!err.transport_retryable, "{err:?}");
}

// ---------------------------------------------------------------------------
// Reasoning-effort request fields (per-protocol capture). Go pins:
// OpenAI chat `reasoning_effort` (`liteprovider/openai/chat.go`), Responses
// `reasoning.effort` (`responses.go`), Anthropic `output_config.effort` +
// adaptive `thinking` (`liteprovider/anthropic/request.go`), Google
// `thinkingConfig` (`provider_google.go` + `liteprovider/google/request.go`).
// ---------------------------------------------------------------------------

const CHAT_OK_BODY: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";

const RESPONSES_OK_BODY: &str = concat!(
    "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"delta\":\"ok\"}\n\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_e\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
);

const ANTHROPIC_OK_BODY: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_e\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n",
);

const GOOGLE_OK_BODY: &str = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\n";

#[tokio::test]
async fn responses_effort_high_sets_reasoning_effort() {
    let (base, cap) = spawn_mock(200, vec![], vec![RESPONSES_OK_BODY.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    )
    .with_effort(Some("high".to_string()));
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["reasoning"]["effort"], "high",
        "body: {}",
        cap.body
    );
    assert!(
        cap.body["reasoning"].get("summary").is_none(),
        "effort-only reasoning object: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_effort_absent_omits_reasoning() {
    let (base, cap) = spawn_mock(200, vec![], vec![RESPONSES_OK_BODY.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "test-key".to_string(),
        "gpt-5".to_string(),
    );
    let parts = collect_responses(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.body.get("reasoning").is_none(),
        "absent effort must omit reasoning: {}",
        cap.body
    );
}

#[tokio::test]
async fn openai_chat_effort_high_sets_reasoning_effort() {
    let (base, cap) = spawn_mock(200, vec![], vec![CHAT_OK_BODY.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string())
        .with_effort(Some("high".to_string()));
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.body["reasoning_effort"], "high", "body: {}", cap.body);
}

#[tokio::test]
async fn openai_chat_effort_absent_omits_reasoning_effort() {
    let (base, cap) = spawn_mock(200, vec![], vec![CHAT_OK_BODY.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "test-key".to_string(), "gpt-x".to_string());
    let parts = collect(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body,
        serde_json::json!({
            "model": "gpt-x",
            "stream": true,
            "stream_options": {"include_usage": true},
            "messages": [{"role": "user", "content": "hello"}],
        }),
        "absent effort keeps the pre-effort body byte-shape: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_effort_low_sets_output_config_and_adaptive_thinking() {
    let (base, cap) = spawn_mock(200, vec![], vec![ANTHROPIC_OK_BODY.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192)
            .with_effort(Some("low".to_string()));
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["output_config"]["effort"], "low",
        "body: {}",
        cap.body
    );
    assert_eq!(
        cap.body["thinking"],
        serde_json::json!({"type": "adaptive"}),
        "Go effort branch: adaptive thinking, no budget_tokens: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_effort_high_sets_output_config_and_adaptive_thinking() {
    let (base, cap) = spawn_mock(200, vec![], vec![ANTHROPIC_OK_BODY.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192)
            .with_effort(Some("high".to_string()));
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["output_config"]["effort"], "high",
        "body: {}",
        cap.body
    );
    assert_eq!(
        cap.body["thinking"],
        serde_json::json!({"type": "adaptive"}),
        "body: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_effort_none_and_minimal_pass_through_like_go() {
    // Go `request.go` passes `Effort` through unchecked: the union-valid
    // but Anthropic-odd `none`/`minimal` still emit verbatim.
    for level in ["none", "minimal"] {
        let (base, cap) =
            spawn_mock(200, vec![], vec![ANTHROPIC_OK_BODY.as_bytes().to_vec()]).await;
        let provider =
            AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192)
                .with_effort(Some(level.to_string()));
        let parts = collect_anthropic(&provider, request("hello")).await;
        assert_eq!(parts.len(), 2, "parts were: {parts:?}");
        let cap = cap.lock().expect("capture mutex");
        assert_eq!(
            cap.body["output_config"]["effort"], level,
            "level {level} pass-through: {}",
            cap.body
        );
        assert_eq!(
            cap.body["thinking"],
            serde_json::json!({"type": "adaptive"}),
            "level {level}: {}",
            cap.body
        );
    }
}

#[tokio::test]
async fn anthropic_effort_high_on_opus_4_7_sets_summarized_display() {
    // Go `thinkingParam` + `resolveThinkingDisplay`: opus-4-7+ models
    // default the thinking display to `summarized`.
    let (base, cap) = spawn_mock(200, vec![], vec![ANTHROPIC_OK_BODY.as_bytes().to_vec()]).await;
    let provider = AnthropicProvider::new(
        base,
        "test-key".to_string(),
        "claude-opus-4-7".to_string(),
        8192,
    )
    .with_effort(Some("high".to_string()));
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["thinking"],
        serde_json::json!({"type": "adaptive", "display": "summarized"}),
        "body: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_effort_absent_omits_thinking_and_output_config() {
    let (base, cap) = spawn_mock(200, vec![], vec![ANTHROPIC_OK_BODY.as_bytes().to_vec()]).await;
    let provider =
        AnthropicProvider::new(base, "test-key".to_string(), "claude-x".to_string(), 8192);
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.body.get("thinking").is_none(),
        "absent effort must omit thinking: {}",
        cap.body
    );
    assert!(
        cap.body.get("output_config").is_none(),
        "absent effort must omit output_config: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_effort_high_on_gemini_3_sets_thinking_level() {
    let (base, cap) = spawn_mock(200, vec![], vec![GOOGLE_OK_BODY.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(
        base,
        "test-key".to_string(),
        "gemini-3-pro-preview".to_string(),
    )
    .with_max_tokens(512)
    .with_effort(Some("high".to_string()));
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["generationConfig"]["thinkingConfig"],
        serde_json::json!({"thinkingLevel": "high", "includeThoughts": true}),
        "Go coordinator passes the catalog effort through verbatim: {}",
        cap.body
    );
    assert_eq!(
        cap.body["generationConfig"]["maxOutputTokens"], 512,
        "thinking config merges with maxOutputTokens: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_effort_low_on_gemini_3_sets_thinking_level() {
    let (base, cap) = spawn_mock(200, vec![], vec![GOOGLE_OK_BODY.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(
        base,
        "test-key".to_string(),
        "gemini-3-flash-preview".to_string(),
    )
    .with_effort(Some("low".to_string()));
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["generationConfig"]["thinkingConfig"]["thinkingLevel"], "low",
        "body: {}",
        cap.body
    );
    assert!(
        cap.body["generationConfig"]["thinkingConfig"]
            .get("thinkingBudget")
            .is_none(),
        "level and budget are mutually exclusive (Go request build): {}",
        cap.body
    );
}

#[tokio::test]
async fn google_effort_on_gemini_2_sets_thinking_budget_2000() {
    // Go `applyGoogleOptions`: `gemini-2*` models ignore the effort value
    // and get the fixed budget.
    let (base, cap) = spawn_mock(200, vec![], vec![GOOGLE_OK_BODY.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "test-key".to_string(), "gemini-2.5-pro".to_string())
        .with_effort(Some("high".to_string()));
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["generationConfig"]["thinkingConfig"],
        serde_json::json!({"thinkingBudget": 2000, "includeThoughts": true}),
        "body: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_effort_absent_omits_thinking_config() {
    let (base, cap) = spawn_mock(200, vec![], vec![GOOGLE_OK_BODY.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(
        base,
        "test-key".to_string(),
        "gemini-3-pro-preview".to_string(),
    );
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert!(
        cap.body.get("generationConfig").is_none(),
        "absent effort (and no max tokens) must omit generationConfig entirely: {}",
        cap.body
    );
}

#[tokio::test]
async fn bedrock_effort_high_sets_output_config_and_adaptive_thinking() {
    let mut body = bedrock_chunk_frame(
        r#"{"type":"message_start","message":{"usage":{"input_tokens":7,"output_tokens":1}}}"#,
    );
    body.extend(bedrock_chunk_frame(
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}"#,
    ));
    body.extend(bedrock_chunk_frame(
        r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}"#,
    ));
    body.extend(bedrock_chunk_frame(r#"{"type":"message_stop"}"#));
    let (base, cap) = spawn_mock(200, eventstream_response_headers(), vec![body]).await;
    let provider = bedrock_sigv4_provider(base).with_effort(Some("high".to_string()));
    let parts = collect_bedrock(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["output_config"]["effort"], "high",
        "Bedrock shares the Anthropic effort fields (Go sendBedrock): {}",
        cap.body
    );
    assert_eq!(
        cap.body["thinking"],
        serde_json::json!({"type": "adaptive"}),
        "body: {}",
        cap.body
    );
    assert!(cap.body.get("model").is_none(), "body: {}", cap.body);
}

#[tokio::test]
async fn azure_chat_effort_high_sets_reasoning_effort() {
    // Azure rides the shared chat client (`api-key` auth): the snapshot
    // effort resolved through `resolve_provider` reaches the wire.
    let (base, cap) = spawn_mock(200, vec![], vec![CHAT_OK_BODY.as_bytes().to_vec()]).await;
    let snap = serde_json::json!({
        "providers": {
            "az": {"type": "azure", "api_key": "az-key", "base_url": base}
        }
    });
    let sel = serde_json::json!({
        "model": "gpt-3.5",
        "provider": "az",
        "reasoning_effort": "high",
    });
    let provider = {
        let _azure_env_guard = lock_azure_env();
        unsafe { std::env::remove_var("AZURE_OPENAI_API_VERSION") }
        resolve_provider(&snap, &sel).expect("azure provider resolves")
    };
    let parts = collect_dyn(&provider, request("hello")).await;
    assert_eq!(parts.len(), 2, "parts were: {parts:?}");
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["reasoning_effort"], "high",
        "azure chat shares the OpenAI effort field: {}",
        cap.body
    );
    assert_eq!(captured_header(&cap, "api-key").as_deref(), Some("az-key"));
}

// ---------------------------------------------------------------------------
// Subagent `#effort` end-to-end (Task 3, #118): a real supervisor run over
// real provider resolution — the injected provider is the fail-fast
// `NotConfiguredProvider` and `with_fixed_provider` is NOT called, so every
// step resolves its client from the workspace config snapshot (the stub /
// fixed-provider path skips resolution and its effort validation entirely).
// A recording mock HTTP server captures every request in order and plays
// back scripted chat SSE. Chat protocol is used because its tool-call SSE
// shape is already pinned above and the model ids (`parent-model` /
// `child-model`) miss the Responses prefix heuristic, keeping one wire
// shape for parent and child.
// ---------------------------------------------------------------------------

async fn read_one_captured_request(sock: &mut tokio::net::TcpStream) -> Captured {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        let n = sock.read(&mut chunk).await.expect("read request");
        if n == 0 {
            break buf.len();
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end.min(buf.len())]).into_owned();
    let request_line = head.lines().next().unwrap_or_default().to_string();
    let mut content_length = 0usize;
    let mut req_headers: Vec<(String, String)> = Vec::new();
    for line in head.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if name == "content-length" {
                content_length = value.parse().unwrap_or(0);
            }
            req_headers.push((name, value));
        }
    }
    while buf.len() < head_end + content_length {
        let n = sock.read(&mut chunk).await.expect("read body");
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body_bytes = &buf[head_end.min(buf.len())..];
    Captured {
        request_line,
        headers: req_headers,
        body: serde_json::from_slice(body_bytes).unwrap_or_default(),
        raw_body: String::from_utf8_lossy(body_bytes).into_owned(),
    }
}

/// Multi-request variant of [`spawn_mock_impl`]: accepts one connection per
/// scripted response, in order, capturing every request body. The parent →
/// child → parent flow here is strictly sequential (a sync subagent blocks
/// the parent step), so request order is deterministic.
async fn spawn_mock_sequence(bodies: Vec<Vec<u8>>) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock listener");
    let addr = listener.local_addr().expect("listener addr");
    let captured: Arc<Mutex<Vec<Captured>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = captured.clone();
    tokio::spawn(async move {
        for body in bodies {
            let (mut sock, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => return,
            };
            let req = read_one_captured_request(&mut sock).await;
            cap.lock().expect("capture mutex").push(req);
            let resp = format!(
                "HTTP/1.1 200 X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            let _ = sock.write_all(&body).await;
            let _ = sock.flush().await;
            let _ = sock.shutdown().await;
        }
    });
    (format!("http://{addr}"), captured)
}

fn chat_text_sse(text: &str) -> Vec<u8> {
    let payload = serde_json::json!({
        "choices": [{"delta": {"content": text}, "finish_reason": "stop"}]
    });
    format!("data: {payload}\n\ndata: [DONE]\n\n").into_bytes()
}

fn chat_tool_call_sse(id: &str, name: &str, args: &serde_json::Value) -> Vec<u8> {
    let payload = serde_json::json!({
        "choices": [{
            "delta": {"tool_calls": [{
                "index": 0,
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": args.to_string()},
            }]},
        }]
    });
    format!("data: {payload}\n\ndata: [DONE]\n\n").into_bytes()
}

/// Drives one parent run whose first step delegates to a subagent, over real
/// resolution against the mock server. The parent snapshot's selected model
/// deliberately carries NO `reasoning_effort`, so any effort on a parent
/// request could only leak from the child's override.
async fn run_parent_delegation(
    tag: &str,
    subagent_input: serde_json::Value,
    child_reply: Option<Vec<u8>>,
) -> (Vec<Captured>, proto::RunComplete) {
    // Real resolution only: the stub env would pin steps to the injected
    // provider and skip resolution (and its effort validation).
    unsafe { std::env::remove_var("CRUSH_SUPERVISOR_STUB") }
    let mut bodies = vec![chat_tool_call_sse("call_1", "subagent", &subagent_input)];
    if let Some(reply) = child_reply {
        bodies.push(reply);
    }
    bodies.push(chat_text_sse("parent done"));
    let (base, captured) = spawn_mock_sequence(bodies).await;
    // Parent snapshot: selected model with NO reasoning_effort field.
    let config = serde_json::json!({
        "providers": {
            "openai": {"type": "openai", "api_key": "test-key", "base_url": base}
        },
        "models": {
            "large": {"model": "parent-model", "provider": "openai"}
        },
    });
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let dir = std::env::temp_dir().join(format!(
        "crush-sup-effort-e2e-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create data dir");
    let registry = Registry::new(dir.clone());
    let ws = registry
        .create(proto::Workspace {
            path: dir.display().to_string(),
            client_id: "550e8400-e29b-41d4-a716-446655440000".to_string(),
            config: Some(config),
            // Pin snapshot mode regardless of process env/defaults:
            // file mode (default since Task 3) would load crush.json
            // from the fresh temp dir (no providers) and ignore the
            // in-memory snapshot this harness relies on.
            env: vec!["CRUSH_SUPERVISOR_CONFIG_FILE=0".to_string()],
            ..Default::default()
        })
        .expect("create workspace");
    registry
        .with_db(&ws.id, |db: &Db| {
            let mut params = CreateSessionParams::new("s1", "Parent");
            params.directory = Some(dir.display().to_string());
            db.create_session(&params)
                .map_err(|e| RegistryError::Db(e.to_string()))?;
            Ok(())
        })
        .expect("seed parent session");
    // No `with_fixed_provider`: each step resolves a real client from the
    // snapshot; the injected provider fails fast if it is ever used.
    let injected: Arc<dyn Provider> = Arc::new(NotConfiguredProvider);
    let supervisor =
        Supervisor::new(ws.id.clone(), registry, Broker::new(), injected).with_auto_continue(false);
    let token = supervisor.workspace_token();
    let rc = tokio::time::timeout(
        Duration::from_secs(20),
        supervisor.run(&token, "s1", "delegate", &format!("run-{tag}")),
    )
    .await
    .expect("parent run completes within bound")
    .expect("terminal payload");
    let captures = std::mem::take(&mut *captured.lock().expect("capture mutex"));
    (captures, rc)
}

#[tokio::test]
async fn subagent_effort_override_reaches_child_chat_request_only() {
    // Parent delegates with `openai/child-model#high`: the recording server
    // must see parent (no effort) → child (`reasoning_effort: "high"` under
    // the override model) → parent (still no effort, child answer folded in).
    let input = serde_json::json!({
        "description": "effort child",
        "prompt": "inspect the workspace",
        "model": "openai/child-model#high",
    });
    let (captures, rc) =
        run_parent_delegation("valid", input, Some(chat_text_sse("child answer"))).await;
    assert!(!rc.cancelled && rc.error.is_empty(), "run ok: {rc:?}");
    assert_eq!(
        captures.len(),
        3,
        "parent step, child step, parent step: {}",
        captures
            .iter()
            .map(|c| c.body.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Parent first step: snapshot model, no effort field.
    assert_eq!(
        captures[0].body["model"], "parent-model",
        "{}",
        captures[0].body
    );
    assert!(
        captures[0].body.get("reasoning_effort").is_none(),
        "parent carries no effort: {}",
        captures[0].body
    );
    // Child step: override model, effort on the wire (chat field).
    assert_eq!(
        captures[1].body["model"], "child-model",
        "{}",
        captures[1].body
    );
    assert_eq!(
        captures[1].body["reasoning_effort"], "high",
        "child body carries the override effort: {}",
        captures[1].body
    );
    // Parent resumes: model unchanged, still no effort, child answer in context.
    assert_eq!(
        captures[2].body["model"], "parent-model",
        "{}",
        captures[2].body
    );
    assert!(
        captures[2].body.get("reasoning_effort").is_none(),
        "parent unaffected by the child override: {}",
        captures[2].body
    );
    let resumed = captures[2].body["messages"].to_string();
    assert!(
        resumed.contains("child answer"),
        "child answer folded into the parent's next request: {resumed}"
    );
}

#[tokio::test]
async fn subagent_invalid_effort_override_errors_without_child_request() {
    // `openai/child-model#ultra`: real resolution rejects the unknown effort
    // in the subagent tool (the stub/fixed path would skip this), the error
    // names the invalid value, and NO child provider request is ever sent —
    // only the two parent steps hit the server.
    let input = serde_json::json!({
        "description": "bad effort child",
        "prompt": "inspect the workspace",
        "model": "openai/child-model#ultra",
    });
    let (captures, rc) = run_parent_delegation("invalid", input, None).await;
    assert!(!rc.cancelled && rc.error.is_empty(), "run ok: {rc:?}");
    assert_eq!(
        captures.len(),
        2,
        "parent step + parent resume only (no child request): {}",
        captures
            .iter()
            .map(|c| c.body.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    );
    for cap in &captures {
        assert_eq!(cap.body["model"], "parent-model", "{}", cap.body);
        assert!(
            cap.body.get("reasoning_effort").is_none(),
            "no effort leaks to the parent: {}",
            cap.body
        );
    }
    let resumed = captures[1].body["messages"].to_string();
    assert!(
        resumed.contains("does not support reasoning effort")
            && resumed.contains("ultra")
            && resumed.contains("accepted values: none, minimal, low, medium, high, xhigh, max"),
        "tool error names the invalid effort: {resumed}"
    );
}

/// Collects a resolved provider's parts under an explicit context
/// (the copilot initiator rows vary `is_subagent`).
async fn collect_dyn_ctx(
    provider: &Arc<dyn Provider>,
    req: ProviderRequest,
    ctx: &ProviderCtx,
) -> Vec<ProviderPart> {
    let stream = provider.stream(ctx, req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
}

fn copilot_chat_snapshot(base: &str, extra: serde_json::Value) -> serde_json::Value {
    // The oauth object is present (far-future expiry): Go stamps
    // the copilot default headers only for oauth-bearing
    // entries, so the wire rows below carry them.
    let mut entry = serde_json::json!({
        "id": "copilot",
        "type": "completions",
        "api_key": "copilot-tok",
        "oauth": {"access_token": "copilot-tok", "refresh_token": "gh-tok",
                  "expires_in": 3600, "expires_at": 2000000000},
        "base_url": base,
    });
    if let serde_json::Value::Object(extra) = extra {
        entry.as_object_mut().expect("entry object").extend(extra);
    }
    serde_json::json!({"providers": {"copilot": entry}})
}

fn assert_copilot_default_headers(cap: &Captured) {
    assert_eq!(
        captured_header(cap, "authorization").as_deref(),
        Some("Bearer copilot-tok")
    );
    assert_eq!(
        captured_header(cap, "user-agent").as_deref(),
        Some("GitHubCopilotChat/0.32.4")
    );
    assert_eq!(
        captured_header(cap, "editor-version").as_deref(),
        Some("vscode/1.105.1")
    );
    assert_eq!(
        captured_header(cap, "editor-plugin-version").as_deref(),
        Some("copilot-chat/0.32.4")
    );
    assert_eq!(
        captured_header(cap, "copilot-integration-id").as_deref(),
        Some("vscode-chat")
    );
}

#[tokio::test]
async fn copilot_chat_first_request_carries_headers_and_user_initiator() {
    // Go `copilot.NewClient` transport: no assistant-role message
    // in the outgoing request and not a subagent run -> the
    // `X-Initiator: user` decoration plus `copilot.Headers()`.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(&base, serde_json::json!({}));
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let mut req = request("hello");
    req.messages = vec![Message {
        role: "user".to_string(),
        parts: vec![ContentPart::Text(TextContent {
            text: "earlier question".to_string(),
            hidden: false,
        })],
        ..Default::default()
    }];
    let parts = collect_dyn_ctx(&provider, req, &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /chat/completions HTTP/1.1");
    assert_copilot_default_headers(&cap);
    assert_eq!(
        captured_header(&cap, "x-initiator").as_deref(),
        Some("user")
    );
}

#[tokio::test]
async fn copilot_chat_assistant_history_sets_agent_initiator() {
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(&base, serde_json::json!({}));
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let mut req = request("again");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "q".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "earlier answer".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
    ];
    let parts = collect_dyn_ctx(&provider, req, &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /chat/completions HTTP/1.1");
    assert_copilot_default_headers(&cap);
    assert_eq!(
        captured_header(&cap, "x-initiator").as_deref(),
        Some("agent"),
        "assistant-role history -> agent initiator"
    );
}

#[tokio::test]
async fn copilot_chat_subagent_run_sets_agent_initiator() {
    // A subagent child's first request carries no assistant-role
    // history, but Go's transport still stamps `agent` from the
    // build-time `isSubAgent` flag.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(&base, serde_json::json!({}));
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let parts = collect_dyn_ctx(&provider, request("child task"), &ctx_subagent()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /chat/completions HTTP/1.1");
    assert_copilot_default_headers(&cap);
    assert_eq!(
        captured_header(&cap, "x-initiator").as_deref(),
        Some("agent"),
        "subagent run -> agent initiator"
    );
}

#[tokio::test]
async fn copilot_responses_wire_posts_responses_with_headers_and_initiator() {
    // A responses-typed model row routes to the Responses client
    // at the copilot base with the same header/initiator set.
    let body = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"msg_1\",\"output_index\":0,\"delta\":\"hi\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(
        &base,
        serde_json::json!({
            "type": "responses",
            "models": [{"id": "gpt-x", "type": "responses"}],
        }),
    );
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot responses resolves");
    let mut req = request("again");
    req.messages = vec![Message {
        role: "assistant".to_string(),
        parts: vec![ContentPart::Text(TextContent {
            text: "earlier answer".to_string(),
            hidden: false,
        })],
        ..Default::default()
    }];
    let parts = collect_dyn_ctx(&provider, req, &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("hi".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 1,
                    total_tokens: 4,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0
                },
            },
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /responses HTTP/1.1");
    assert_copilot_default_headers(&cap);
    assert_eq!(
        captured_header(&cap, "x-initiator").as_deref(),
        Some("agent")
    );
}

#[tokio::test]
async fn copilot_defaults_overwrite_snapshot_extra_headers_on_wire() {
    // Go `SetupGitHubCopilot` stamps `copilot.Headers()` OVER
    // same-key snapshot values (`maps.Copy` into ExtraHeaders,
    // `config.go:212`; oauth present here): the default
    // User-Agent wins on the wire; snapshot-only keys ride.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(
        &base,
        serde_json::json!({
            "extra_headers": {"User-Agent": "crush-test/1.0", "X-Custom": "yes"},
        }),
    );
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let parts = collect_dyn_ctx(&provider, request("hello"), &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        captured_header(&cap, "user-agent").as_deref(),
        Some("GitHubCopilotChat/0.32.4"),
        "stamped copilot default wins over the snapshot value"
    );
    assert_eq!(captured_header(&cap, "x-custom").as_deref(), Some("yes"));
    assert_eq!(
        captured_header(&cap, "copilot-integration-id").as_deref(),
        Some("vscode-chat"),
        "remaining copilot defaults still ride"
    );
    assert_eq!(
        cap.headers
            .iter()
            .filter(|(name, _)| name == "user-agent")
            .count(),
        1,
        "exactly one User-Agent header: {:?}",
        cap.headers
    );
}

#[tokio::test]
async fn copilot_empty_assistant_turn_keeps_user_initiator() {
    // M2 parity: the initiator scan runs on the BUILT wire
    // messages. An assistant turn with empty text and no tool
    // calls is dropped by the wire builder, so — exactly like
    // Go's serialized-body regex — it does not stamp `agent`.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(&base, serde_json::json!({}));
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let mut req = request("again");
    req.messages = vec![
        Message {
            role: "user".to_string(),
            parts: vec![ContentPart::Text(TextContent {
                text: "q".to_string(),
                hidden: false,
            })],
            ..Default::default()
        },
        Message {
            role: "assistant".to_string(),
            parts: vec![],
            ..Default::default()
        },
    ];
    let parts = collect_dyn_ctx(&provider, req, &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        captured_header(&cap, "x-initiator").as_deref(),
        Some("user"),
        "empty assistant turn dropped from the wire body: {:?}",
        cap.body
    );
}

#[tokio::test]
async fn copilot_snapshot_authorization_suppresses_generated_bearer() {
    // M6: an `Authorization` entry in the merged copilot
    // extra_headers suppresses the generated Bearer header
    // (Go auth-if-absent parity); exactly one Authorization
    // rides — the snapshot's.
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(
        &base,
        serde_json::json!({
            "extra_headers": {"Authorization": "Bearer snapshot-tok"},
        }),
    );
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot resolves");
    let parts = collect_dyn_ctx(&provider, request("hello"), &ctx()).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("ok".to_string()),
            ProviderPart::finish("end_turn"),
        ]
    );
    let cap = cap.lock().expect("capture mutex");
    let auths: Vec<&str> = cap
        .headers
        .iter()
        .filter(|(name, _)| name == "authorization")
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(auths, vec!["Bearer snapshot-tok"], "{:?}", cap.headers);
}

#[tokio::test]
async fn copilot_messages_wire_posts_to_messages_endpoint_with_copilot_headers() {
    // M1: Go routes copilot `messages`-wire models to the
    // Anthropic Messages API (`coordinator_build.go` copilot
    // case). The Anthropic path carries the stamped copilot
    // headers and x-api-key auth, and NO X-Initiator (Go's
    // initiator transport wraps only the compat client).
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let snap = copilot_chat_snapshot(
        &base,
        serde_json::json!({
            "type": "messages",
            "models": [{"id": "gpt-x", "type": "messages"}],
        }),
    );
    let sel = serde_json::json!({"model": "gpt-x", "provider": "copilot"});
    let provider = resolve_provider(&snap, &sel).expect("copilot messages resolves");
    let parts = collect_dyn_ctx(&provider, request("hello"), &ctx()).await;
    assert_eq!(parts[0], ProviderPart::Text("hi".to_string()));
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(cap.request_line, "POST /v1/messages HTTP/1.1");
    assert_eq!(
        captured_header(&cap, "x-api-key").as_deref(),
        Some("copilot-tok")
    );
    assert_eq!(
        captured_header(&cap, "user-agent").as_deref(),
        Some("GitHubCopilotChat/0.32.4")
    );
    assert_eq!(
        captured_header(&cap, "copilot-integration-id").as_deref(),
        Some("vscode-chat")
    );
    assert!(
        captured_header(&cap, "x-initiator").is_none(),
        "no initiator decoration on the Anthropic path: {:?}",
        cap.headers
    );
    assert!(
        captured_header(&cap, "authorization").is_none(),
        "x-api-key auth only: {:?}",
        cap.headers
    );
}

// ---------------------------------------------------------------------
// Vertex AI (service-account OAuth2 + Gemini publisher) tests.
//
// The RSA fixture is a test-only 2048-bit keypair generated once
// with OpenSSL (`openssl genpkey -algorithm RSA -pkeyopt
// rsa_keygen_bits:2048 -pkeyopt rsa_keygen_pubexp:65537`); ring
// 0.17 has no key-generation API, so the pair is embedded as
// fixtures and the mock token endpoint verifies the JWT signature
// against the fixture public key. Never use these keys elsewhere.
// ---------------------------------------------------------------------

const VERTEX_TEST_PRIVATE_KEY_PEM: &str = include_str!("fixtures/vertex_test_private.pem");
const VERTEX_TEST_RSA_PUBLIC_DER: &[u8] = include_bytes!("fixtures/vertex_test_rsa_pub.der");

fn vertex_credentials(token_uri: String) -> crush_supervisor::google_provider::VertexCredentials {
    crush_supervisor::google_provider::VertexCredentials {
        client_email: "svc@proj.iam.gserviceaccount.com".to_string(),
        private_key: VERTEX_TEST_PRIVATE_KEY_PEM.to_string(),
        private_key_id: Some("test-key-id".to_string()),
        token_uri,
        project_id: "proj".to_string(),
        quota_project_id: None,
    }
}

fn vertex_sse_body() -> Vec<u8> {
    concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}]}\n\n",
        "data: {\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":5,\"totalTokenCount\":15}}\n\n",
    )
    .as_bytes()
    .to_vec()
}

fn vertex_token_body(expires_in: i64) -> Vec<u8> {
    format!(
        "{{\"access_token\":\"minted-token\",\"token_type\":\"Bearer\",\"expires_in\":{expires_in}}}"
    )
    .into_bytes()
}

/// Verifies one captured JWT assertion the way Google's token
/// endpoint would: decode header/claims, assert the RS256 claims
/// (iss = client_email, scope, aud = token_uri, exp - iat = 3600),
/// and verify the signature against the fixture public key.
fn assert_vertex_jwt(assertion: &str, token_uri: &str) {
    use base64::Engine;
    let parts: Vec<&str> = assertion.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must have three segments: {assertion}");
    let decode = |segment: &str| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(segment)
            .expect("base64url segment decodes")
    };
    let header: serde_json::Value = serde_json::from_slice(&decode(parts[0])).expect("header JSON");
    assert_eq!(header["alg"], "RS256");
    assert_eq!(header["typ"], "JWT");
    let claims: serde_json::Value = serde_json::from_slice(&decode(parts[1])).expect("claims JSON");
    assert_eq!(claims["iss"], "svc@proj.iam.gserviceaccount.com");
    assert_eq!(
        claims["scope"],
        "https://www.googleapis.com/auth/cloud-platform"
    );
    assert_eq!(claims["aud"], token_uri);
    let iat = claims["iat"].as_i64().expect("iat integer");
    let exp = claims["exp"].as_i64().expect("exp integer");
    assert_eq!(exp - iat, 3600, "JWT lifetime is one hour (Go jws pin)");
    let signing_input = format!("{}.{}", parts[0], parts[1]);
    let signature = decode(parts[2]);
    ring::signature::UnparsedPublicKey::new(
        &ring::signature::RSA_PKCS1_2048_8192_SHA256,
        VERTEX_TEST_RSA_PUBLIC_DER,
    )
    .verify(signing_input.as_bytes(), &signature)
    .expect("RS256 signature verifies against the test public key");
}

fn vertex_form_value(raw_body: &str, key: &str) -> Option<String> {
    raw_body.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        (name == key).then(|| value.to_string())
    })
}

#[tokio::test]
async fn vertex_gemini_streams_with_bearer_and_minted_token() {
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        None,
    )
    .await;
    let token_uri = format!("{token_base}/token");
    let (gemini_base, gemini_cap) = spawn_mock(200, vec![], vec![vertex_sse_body()]).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(
            vertex_credentials(token_uri.clone()),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 5,
                    total_tokens: 15,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                },
            },
        ]
    );
    // The token exchange carried a verifiable RS256 assertion.
    let token_cap = token_cap.lock().expect("token captures");
    assert_eq!(token_cap.len(), 1, "exactly one token exchange");
    assert_eq!(
        captured_header(&token_cap[0], "content-type").as_deref(),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(
        vertex_form_value(&token_cap[0].raw_body, "grant_type").as_deref(),
        Some("urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer")
    );
    let assertion = vertex_form_value(&token_cap[0].raw_body, "assertion")
        .expect("assertion form field present");
    assert_vertex_jwt(&assertion, &token_uri);
    drop(token_cap);
    // The Gemini call rode the Vertex publisher path with Bearer
    // auth and no AI Studio API key header.
    let gemini_cap = gemini_cap.lock().expect("gemini capture");
    assert_eq!(
        gemini_cap.request_line,
        "POST /v1beta1/projects/proj/locations/us-central1/publishers/google/models/gemini-x:streamGenerateContent?alt=sse HTTP/1.1"
    );
    assert_eq!(
        captured_header(&gemini_cap, "authorization").as_deref(),
        Some("Bearer minted-token")
    );
    assert!(captured_header(&gemini_cap, "x-goog-api-key").is_none());
    assert_eq!(
        gemini_cap.body["contents"],
        serde_json::json!([{"role": "user", "parts": [{"text": "hello"}]}])
    );
}

#[tokio::test]
async fn vertex_token_cached_across_sequential_streams() {
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        None,
    )
    .await;
    let (gemini_base, gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 2, None).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    for _ in 0..2 {
        let parts = collect_google(&provider, request("hello")).await;
        assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
    }
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        1,
        "second stream reuses the cached token (one exchange total)"
    );
    assert_eq!(
        gemini_cap.lock().expect("gemini captures").len(),
        2,
        "both streams reached the Gemini endpoint"
    );
}

#[tokio::test]
async fn vertex_token_singleflight_under_concurrent_first_calls() {
    let gate = Arc::new(MockGate::new());
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        Some(gate.clone()),
    )
    .await;
    let (gemini_base, gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 2, None).await;
    let provider = Arc::new(
        GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string()).with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        ),
    );
    let mut handles = Vec::new();
    for _ in 0..2 {
        let provider = provider.clone();
        handles.push(tokio::spawn(async move {
            collect_google(&provider, request("hello")).await
        }));
    }
    // Hold the token endpoint open long enough for a non-single-flight
    // second exchange to arrive if one were going to.
    tokio::time::timeout(Duration::from_secs(10), gate.wait_arrived())
        .await
        .expect("first token exchange arrives");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        1,
        "concurrent first calls share one exchange while it is gated"
    );
    gate.release();
    for handle in handles {
        let parts = handle.await.expect("stream task joins");
        assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
        assert!(
            matches!(&parts[2], ProviderPart::Finish { reason, .. } if reason == "end_turn"),
            "both concurrent streams finish: {parts:?}"
        );
    }
    assert_eq!(token_cap.lock().expect("token captures").len(), 1);
    assert_eq!(gemini_cap.lock().expect("gemini captures").len(), 2);
}

#[tokio::test]
async fn vertex_token_refreshes_once_after_short_expiry() {
    // expires_in (30s) is inside the 60s early-refresh buffer, so
    // the very next stream must refresh exactly once.
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(30)],
        2,
        None,
    )
    .await;
    let (gemini_base, _gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 2, None).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    for _ in 0..2 {
        let parts = collect_google(&provider, request("hello")).await;
        assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
    }
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        2,
        "short-lived token refreshes exactly once on the next stream"
    );
}

#[tokio::test]
async fn vertex_token_exchange_500_is_clean_non_retryable_error() {
    let (token_base, token_cap) = spawn_mock_n(
        500,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![b"{\"error\":\"boom\"}".to_vec()],
        1,
        None,
    )
    .await;
    let (gemini_base, gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 1, None).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    let err = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("token exchange failure must surface at the first request"),
        Err(err) => err,
    };
    assert!(
        err.message.contains("token exchange"),
        "clean provider error naming the exchange: {}",
        err.message
    );
    assert!(
        !err.transport_retryable,
        "exchange failure is non-retryable"
    );
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        1,
        "exactly one exchange attempt (no retry storm)"
    );
    assert!(
        gemini_cap.lock().expect("gemini captures").is_empty(),
        "no Gemini request is sent without a token"
    );
}

#[tokio::test]
async fn vertex_projectless_sa_credentials_stream() {
    // Fix round 1 (I1): an SA file with no project_id/quota parses
    // (the project requirement moved post-sourcing); with the
    // project supplied by configuration the stream works end to end.
    use crush_supervisor::google_provider::VertexCredentials;
    let sa_json = serde_json::json!({
        "type": "service_account",
        "private_key_id": "test-key-id",
        "private_key": VERTEX_TEST_PRIVATE_KEY_PEM,
        "client_email": "svc@proj.iam.gserviceaccount.com",
        "token_uri": "https://oauth2.googleapis.com/token",
    })
    .to_string();
    let mut creds = VertexCredentials::parse_json(&sa_json).expect("projectless SA JSON parses");
    assert_eq!(creds.sa_project(), "");
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        None,
    )
    .await;
    creds.token_uri = format!("{token_base}/token");
    let (gemini_base, gemini_cap) = spawn_mock(200, vec![], vec![vertex_sse_body()]).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(creds, "env-proj".to_string(), "us-central1".to_string());
    let parts = collect_google(&provider, request("hello")).await;
    assert_eq!(parts[0], ProviderPart::Text("Hel".to_string()));
    assert_eq!(token_cap.lock().expect("token captures").len(), 1);
    let gemini_cap = gemini_cap.lock().expect("gemini capture");
    assert!(
        gemini_cap
            .request_line
            .contains("/projects/env-proj/locations/us-central1/"),
        "configured project rides the path: {}",
        gemini_cap.request_line
    );
}

#[tokio::test]
async fn vertex_token_singleflight_failure_retries_serially_per_waiter() {
    // Fix round 1 (I3): single-flight covers the SUCCESS path only.
    // On exchange failure nothing is cached (Go ReuseTokenSource
    // parity, no negative cache), so each queued waiter re-exchanges
    // serially under the lock: two concurrent first streams against
    // a gated 500 endpoint exchange exactly twice, both surfacing
    // clean non-retryable errors without hanging.
    let gate = Arc::new(MockGate::new());
    let (token_base, token_cap) = spawn_mock_n(
        500,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![b"{\"error\":\"boom\"}".to_vec()],
        2,
        Some(gate.clone()),
    )
    .await;
    let (gemini_base, gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 2, None).await;
    let provider = Arc::new(
        GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string()).with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        ),
    );
    let mut handles = Vec::new();
    for _ in 0..2 {
        let provider = provider.clone();
        handles.push(tokio::spawn(async move {
            match provider.stream(&ctx(), request("hello")).await {
                Ok(_) => panic!("failing exchange must surface as an error"),
                Err(err) => err,
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), gate.wait_arrived())
        .await
        .expect("first token exchange arrives");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        1,
        "the second waiter is still serialized behind the gated exchange"
    );
    gate.release();
    for handle in handles {
        let err = tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("no hang on the failure path")
            .expect("stream task joins");
        assert!(
            err.message.contains("token exchange"),
            "clean exchange error: {}",
            err.message
        );
        assert!(!err.transport_retryable);
    }
    assert_eq!(
        token_cap.lock().expect("token captures").len(),
        2,
        "failure caches nothing: each waiter re-exchanges exactly once"
    );
    assert!(
        gemini_cap.lock().expect("gemini captures").is_empty(),
        "no Gemini request is sent without a token"
    );
}

#[tokio::test]
async fn vertex_token_exchange_oversize_body_is_clean_error() {
    // Fix round 1 (minor b): the token response read is capped at
    // 1 MiB (Go io.LimitReader(resp.Body, 1<<20)); an oversize body
    // is a clean exchange error, never a parse of unbounded input.
    let oversize = format!(
        "{{\"access_token\":\"x\",\"expires_in\":3600,\"pad\":\"{}\"}}",
        "a".repeat(1 << 20)
    )
    .into_bytes();
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![oversize],
        1,
        None,
    )
    .await;
    let (gemini_base, gemini_cap) =
        spawn_mock_n(200, vec![], vec![vertex_sse_body()], 1, None).await;
    let provider = GoogleProvider::new(gemini_base, String::new(), "gemini-x".to_string())
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    let err = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("oversize token body must surface as an exchange error"),
        Err(err) => err,
    };
    assert!(
        err.message.contains("token exchange"),
        "clean exchange error: {}",
        err.message
    );
    assert!(!err.transport_retryable);
    assert_eq!(token_cap.lock().expect("token captures").len(), 1);
    assert!(gemini_cap.lock().expect("gemini captures").is_empty());
}

// ---------------------------------------------------------------------
// Vertex Claude publisher (anthropic) tests (Task 2). The Anthropic
// client in vertex mode reuses the T1 SA token source/cache: POSTs
// the Messages body minus `model`, plus
// `anthropic_version: vertex-2023-10-16` (stream:true retained, as
// Go sets params.Stream before sendVertex), to
// `v1/projects/{p}/locations/{l}/publishers/anthropic/models/{m}:streamRawPredict`
// with Bearer auth — plus the `anthropic-version: 2023-06-01`
// header Go's LanguageModel stamps on every non-Bedrock client
// (client.go:169-170, no vertex exemption; merged into
// sendVertex requests by the transport).
// ---------------------------------------------------------------------

fn vertex_anthropic_sse_body() -> Vec<u8> {
    concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hel\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"lo\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":5}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .as_bytes()
    .to_vec()
}

#[tokio::test]
async fn vertex_claude_streams_via_anthropic_publisher() {
    let (token_base, token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        None,
    )
    .await;
    let (base, cap) = spawn_mock(200, vec![], vec![vertex_anthropic_sse_body()]).await;
    let provider = AnthropicProvider::new(base, String::new(), "claude-x".to_string(), 8192)
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    let parts = collect_anthropic(&provider, request("hello")).await;
    assert_eq!(
        parts,
        vec![
            ProviderPart::Text("Hel".to_string()),
            ProviderPart::Text("lo".to_string()),
            ProviderPart::Finish {
                reason: "end_turn".to_string(),
                usage: Usage {
                    input_tokens: 7,
                    output_tokens: 5,
                    total_tokens: 12,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                },
            },
        ]
    );
    assert_eq!(token_cap.lock().expect("token captures").len(), 1);
    let cap = cap.lock().expect("publisher capture");
    assert_eq!(
        cap.request_line,
        "POST /v1/projects/proj/locations/us-central1/publishers/anthropic/models/claude-x:streamRawPredict HTTP/1.1"
    );
    assert_eq!(
        captured_header(&cap, "authorization").as_deref(),
        Some("Bearer minted-token")
    );
    assert!(
        captured_header(&cap, "x-api-key").is_none(),
        "no static api key header on the vertex route"
    );
    assert_eq!(
        captured_header(&cap, "anthropic-version").as_deref(),
        Some("2023-06-01"),
        "Go stamps anthropic-version: 2023-06-01 on every non-Bedrock anthropic client, vertex included (client.go:19,169-170)"
    );
    assert_eq!(cap.body["anthropic_version"], "vertex-2023-10-16");
    assert!(
        cap.body.get("model").is_none(),
        "model field is removed on the vertex route: {}",
        cap.body
    );
    assert_eq!(
        cap.body["stream"], true,
        "stream flag retained (Go params.Stream)"
    );
    assert_eq!(cap.body["max_tokens"], 8192);
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([{"role": "user", "content": "hello"}])
    );
}

#[tokio::test]
async fn vertex_claude_token_failure_is_clean_error() {
    let (token_base, token_cap) = spawn_mock_n(
        500,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![b"{\"error\":\"boom\"}".to_vec()],
        1,
        None,
    )
    .await;
    let (base, cap) = spawn_mock_n(200, vec![], vec![vertex_anthropic_sse_body()], 1, None).await;
    let provider = AnthropicProvider::new(base, String::new(), "claude-x".to_string(), 8192)
        .with_vertex(
            vertex_credentials(format!("{token_base}/token")),
            "proj".to_string(),
            "us-central1".to_string(),
        );
    let err = match provider.stream(&ctx(), request("hello")).await {
        Ok(_) => panic!("token failure on the claude path must surface as an error"),
        Err(err) => err,
    };
    assert!(
        err.message.contains("token exchange"),
        "clean exchange error (same texts as the gemini path): {}",
        err.message
    );
    assert!(!err.transport_retryable);
    assert_eq!(token_cap.lock().expect("token captures").len(), 1);
    assert!(
        cap.lock().expect("publisher captures").is_empty(),
        "no publisher request is sent without a token"
    );
}

#[tokio::test]
async fn vertex_claude_route_drops_reasoning_effort_like_go() {
    // Go keys vertexai options as `google` (servingProvider), so
    // the delegated Anthropic client never sees an effort: the
    // publisher body carries no output_config/thinking even when
    // the selected model carries reasoning_effort.
    // NOTE: GOOGLE_APPLICATION_CREDENTIALS is process-wide; no
    // other test in this binary reads it (vertex tests construct
    // clients with explicit token URIs), and it is restored
    // below before the assertions. The SA fixture's token_uri
    // already points at the mock, so no env override seam is
    // needed here.
    let (token_base, _token_cap) = spawn_mock_n(
        200,
        vec![("content-type".to_string(), "application/json".to_string())],
        vec![vertex_token_body(3600)],
        1,
        None,
    )
    .await;
    let (base, cap) = spawn_mock(200, vec![], vec![vertex_anthropic_sse_body()]).await;
    let pem = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/vertex_test_private.pem"
    ))
    .expect("read test SA private key fixture");
    let sa_path = std::env::temp_dir().join(format!(
        "crush-vertex-effort-sa-{}.json",
        std::process::id()
    ));
    std::fs::write(
        &sa_path,
        serde_json::json!({
            "type": "service_account",
            "client_email": "vertex-effort@test.iam.gserviceaccount.com",
            "private_key": pem,
            "token_uri": format!("{token_base}/token"),
            "project_id": "proj",
        })
        .to_string(),
    )
    .expect("write SA fixture");
    unsafe {
        std::env::set_var(
            "GOOGLE_APPLICATION_CREDENTIALS",
            sa_path.display().to_string(),
        )
    }
    let snap = serde_json::json!({
        "providers": {
            "vertexai": {"id": "vertexai", "type": "completions", "base_url": base}
        },
        "models": {"large": {"model": "claude-x", "provider": "vertexai"}}
    });
    let sel = serde_json::json!({
        "model": "claude-x", "provider": "vertexai", "reasoning_effort": "high"
    });
    let provider = resolve_provider(&snap, &sel).expect("vertexai claude resolves");
    let parts = collect_dyn_ctx(&provider, request("hello"), &ctx()).await;
    unsafe {
        std::env::remove_var("GOOGLE_APPLICATION_CREDENTIALS");
    }
    let _ = std::fs::remove_file(&sa_path);
    assert!(
        parts
            .iter()
            .any(|part| matches!(part, ProviderPart::Text(text) if text.contains("Hel"))),
        "claude vertex streams: {parts:?}"
    );
    let cap = cap.lock().expect("publisher capture");
    assert!(
        cap.request_line
            .contains("publishers/anthropic/models/claude-x:streamRawPredict"),
        "anthropic publisher route: {}",
        cap.request_line
    );
    assert!(
        cap.body.get("output_config").is_none() && cap.body.get("thinking").is_none(),
        "no effort fields on the vertex-claude body (Go parity): {}",
        cap.body
    );
}


/// The structured instruction sections a composer would hand a provider: the
/// provider prefix (cacheable) then the scaffold. Nothing populates this in
/// production yet; these tests pin the adapter mapping so the channel cannot
/// rot while the composer lands.
fn structured_system() -> SystemPrompt {
    SystemPrompt::new(vec![
        PromptSection::system("provider_prefix", "you are crush").cached(),
        PromptSection::system("scaffold", "env: linux"),
    ])
}

#[tokio::test]
async fn openai_prepends_structured_system_sections_as_system_messages() {
    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = OpenAiProvider::new(base, "k".to_string(), "gpt-x".to_string());
    let mut req = request("current prompt");
    req.system = structured_system();
    let _ = collect(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["messages"],
        serde_json::json!([
            {"role": "system", "content": "you are crush"},
            {"role": "system", "content": "env: linux"},
            {"role": "user", "content": "current prompt"},
        ]),
        "the sections lead the transcript, in order, as system messages: {}",
        cap.body
    );
}

#[tokio::test]
async fn anthropic_sends_structured_system_blocks_with_cache_control() {
    let body = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":2}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = AnthropicProvider::new(base, "k".to_string(), "claude-x".to_string(), 8192);
    let mut req = request("current prompt");
    req.system = structured_system();
    let _ = collect_anthropic(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["system"],
        serde_json::json!([
            {"type": "text", "text": "you are crush", "cache_control": {"type": "ephemeral"}},
            {"type": "text", "text": "env: linux"},
        ]),
        "the sections become top-level system blocks and keep their cache marker: {}",
        cap.body
    );
}

#[tokio::test]
async fn google_sends_structured_system_as_system_instruction() {
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = GoogleProvider::new(base, "k".to_string(), "gemini-x".to_string());
    let mut req = request("current prompt");
    req.system = structured_system();
    let _ = collect_google(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["systemInstruction"],
        serde_json::json!({"parts": [{"text": "you are crush\n\nenv: linux"}]}),
        "the sections collapse into one systemInstruction, ordered: {}",
        cap.body
    );
}

#[tokio::test]
async fn responses_sends_structured_system_as_instructions() {
    let body = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n";
    let (base, cap) = spawn_mock(200, vec![], vec![body.as_bytes().to_vec()]).await;
    let provider = ResponsesProvider::new(
        Arc::new(Transport::new()),
        base,
        "k".to_string(),
        "gpt-5".to_string(),
    );
    let mut req = request("current prompt");
    req.system = structured_system();
    let _ = collect_responses(&provider, req).await;
    let cap = cap.lock().expect("capture mutex");
    assert_eq!(
        cap.body["instructions"], "you are crush\n\nenv: linux",
        "the sections ride instructions in order (target field still open, O-6): {}",
        cap.body
    );
    assert!(
        cap.body.get("system").is_none(),
        "no invented system field: {}",
        cap.body
    );
}
