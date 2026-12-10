//! Mock-HTTP tests for the OpenAI-compatible streaming provider
//! (Task 3): hand-rolled one-shot tokio TCP servers serve canned
//! SSE/error responses; the provider under test talks real HTTP to
//! them over loopback.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crush_supervisor::anthropic_provider::AnthropicProvider;
use crush_supervisor::openai_provider::OpenAiProvider;
use crush_supervisor::proto::{ContentPart, Message, ReasoningContent, TextContent};
use crush_supervisor::provider::{
    Provider, ProviderCtx, ProviderError, ProviderPart, ProviderRequest, Usage,
};
use crush_supervisor::supervisor::CancellationToken;

#[derive(Default)]
struct Captured {
    headers: Vec<(String, String)>,
    body: serde_json::Value,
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
        let mut content_length = 0usize;
        let mut req_headers: Vec<(String, String)> = Vec::new();
        for line in head.lines() {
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
            cap.headers = req_headers;
            cap.body = body;
        }
        let total: usize = body_writes.iter().map(Vec::len).sum();
        let mut resp =
            format!("HTTP/1.1 {status} X\r\ncontent-length: {total}\r\nconnection: close\r\n");
        for (name, value) in &headers {
            resp.push_str(&format!("{name}: {value}\r\n"));
        }
        resp.push_str("\r\n");
        sock.write_all(resp.as_bytes()).await.expect("write head");
        for (i, write) in body_writes.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            sock.write_all(write).await.expect("write body");
            let _ = sock.flush().await;
        }
        let _ = sock.shutdown().await;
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

async fn collect(provider: &OpenAiProvider, req: ProviderRequest) -> Vec<ProviderPart> {
    let stream = provider.stream(&ctx(), req).await.expect("stream opens");
    let mut stream = Box::pin(stream);
    let mut parts = Vec::new();
    while let Some(part) = stream.next().await {
        parts.push(part);
    }
    parts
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
    assert_eq!(err.title, "Provider error");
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
            },
            ProviderPart::Finish {
                reason: "tool_use".to_string(),
                usage: Usage {
                    input_tokens: 3,
                    output_tokens: 4,
                    total_tokens: 7,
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
