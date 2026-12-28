//! Anthropic-compatible adapters: `POST /v1/messages` and
//! `POST /v1/messages/count_tokens`.
//!
//! Drives the real axum routes over loopback with a scripted completion runner
//! and a scripted model catalogue, plus direct parser/normaliser calls for the
//! internal code/param contract the Anthropic wire body cannot carry.
#![allow(clippy::result_large_err)]
#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use reqwest::header::HeaderMap;
use serde_json::{json, Value};
use tokio::net::TcpListener;

use opencode_api::adapter::anthropic::messages::{
    estimate_media_token_breakdown, parse_anthropic_count_tokens_body,
    parse_anthropic_messages_body, to_internal_request, truncate_at_stop_sequence,
    ToInternalOptions,
};
use opencode_api::adapter::anthropic::{
    register_anthropic_count_token_routes, register_anthropic_message_routes,
};
use opencode_api::adapter::openai::register_openai_chat_routes;
use opencode_api::config::{load_config_from, Config};
use opencode_api::context::AppContext;
use opencode_api::errors::ApiError;
use opencode_api::http::disconnect::ConnectionLifecycle;
use opencode_api::http::drain::DrainController;
use opencode_api::logger::Logger;
use opencode_api::media::resolve::{create_media_budget, MediaBudgetLimits};
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::types::opencode::{
    AgentInfo, ModelCapabilities, ModelInfo, ModelLimit, ModelTime, ProviderInfo, Variant,
};
use opencode_api::types::{
    CollectedCompletion, CompletionEvent, FinishReason, InternalRequest, MessageRole, ToolChoice,
    Usage, EMPTY_USAGE,
};
use opencode_api::upstream::client::OpencodeClient;
use opencode_api::upstream::completion::{
    aggregate_completion_events, CompletionOptions, CompletionRunner, EventStream,
};
use opencode_api::upstream::events::EventHub;
use opencode_api::upstream::models::{CatalogueSource, ModelRegistry};
use opencode_api::upstream::process::{UpstreamControl, UpstreamProcess};
use opencode_api::upstream::sessions::SessionStore;
use opencode_api::upstream::turns::TurnRegistry;
use opencode_api::usage::UsageLedger;
use opencode_api::CancelToken;

const MODEL: &str = "deepseek-v4.1-flash-free";
const CANONICAL_MODEL: &str = "opencode/deepseek-v4.1-flash-free";
const PNG_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const DEFAULT_RELEASED_MS: i64 = 1_792_195_200_000;

type ScriptFn = Arc<dyn Fn(&InternalRequest) -> Vec<CompletionEvent> + Send + Sync>;

// ------------------------------------------------------------- fake upstream ---

struct FakeSource {
    models: Mutex<Vec<ModelInfo>>,
    model_calls: AtomicUsize,
    providers: Vec<ProviderInfo>,
    agents: Vec<AgentInfo>,
}

impl FakeSource {
    fn new(models: Vec<ModelInfo>) -> Self {
        Self {
            models: Mutex::new(models),
            model_calls: AtomicUsize::new(0),
            providers: vec![ProviderInfo {
                id: "opencode".to_string(),
                canonical: Some("opencode".to_string()),
                name: "OpenCode".to_string(),
                activation: "enabled".to_string(),
                package: "@opencode/ai/providers/openai-compatible".to_string(),
                integration_id: None,
            }],
            agents: vec![AgentInfo {
                id: "build".to_string(),
                name: "Build".to_string(),
                model: None,
                request: None,
                system: None,
                description: None,
                mode: "primary".to_string(),
                hidden: false,
                steps: None,
                permissions: None,
            }],
        }
    }
    fn calls(&self) -> usize {
        self.model_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl CatalogueSource for FakeSource {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.models.lock().unwrap().clone())
    }
    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        Ok(self.providers.clone())
    }
    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        Ok(self.agents.clone())
    }
}

fn make_model(id: &str, name: &str, input: &[&str], variants: &[&str], context: u64) -> ModelInfo {
    ModelInfo {
        id: id.to_string(),
        model_id: id.to_string(),
        provider_id: "opencode".to_string(),
        canonical: Some("opencode".to_string()),
        r#type: Some("chat".to_string()),
        name: name.to_string(),
        capabilities: ModelCapabilities {
            tools: true,
            input: input.iter().map(|value| value.to_string()).collect(),
            output: vec!["text".to_string()],
            temperature: Some(true),
            ..Default::default()
        },
        variants: variants
            .iter()
            .map(|variant| Variant {
                id: variant.to_string(),
                ..Default::default()
            })
            .collect(),
        time: ModelTime {
            released: DEFAULT_RELEASED_MS,
        },
        cost: Vec::new(),
        status: "active".to_string(),
        enabled: true,
        limit: ModelLimit {
            context,
            input: None,
            output: 8192,
        },
        family: None,
        compatibility: None,
        package: None,
        settings: None,
        headers: None,
        body: None,
    }
}

fn default_models() -> Vec<ModelInfo> {
    vec![
        make_model("big-pickle", "Big Pickle", &["text"], &[], 200_000),
        make_model(
            "deepseek-v4.1-flash-free",
            "DeepSeek V4.1 Flash Free",
            &["text", "image"],
            &["low", "high", "max"],
            200_000,
        ),
        make_model(
            "seaglass-alpha-free",
            "Seaglass Alpha Free",
            &["text"],
            &["minimal", "low", "medium", "high", "xhigh", "max"],
            1_048_576,
        ),
        make_model(
            "hy4-flash-free",
            "Hy4 flash Free",
            &["text", "image"],
            &["none", "high"],
            1_048_576,
        ),
        make_model(
            "mimo-v2.6-flash-free",
            "MiMo-V2.6-Flash Free",
            &["text", "image", "audio", "video"],
            &[],
            200_000,
        ),
    ]
}

// ------------------------------------------------------------ scripted runner ---

struct ScriptedRunner {
    script: ScriptFn,
    runs: Arc<Mutex<Vec<InternalRequest>>>,
    signals: Arc<Mutex<Vec<CancelToken>>>,
    request_ids: Arc<Mutex<Vec<Option<String>>>>,
    produced: Arc<AtomicUsize>,
    slow: bool,
}

impl CompletionRunner for ScriptedRunner {
    fn run(&self, request: InternalRequest, options: CompletionOptions) -> EventStream {
        self.runs.lock().unwrap().push(request.clone());
        self.request_ids
            .lock()
            .unwrap()
            .push(options.request_id.clone());
        if let Some(signal) = &options.signal {
            self.signals.lock().unwrap().push(signal.clone());
        }
        let events = (self.script)(&request);
        let signal = options.signal.clone();
        let produced = self.produced.clone();
        let slow = self.slow;
        Box::pin(async_stream::stream! {
            for event in events {
                if let Some(signal) = &signal {
                    if signal.is_cancelled() {
                        break;
                    }
                }
                produced.fetch_add(1, Ordering::SeqCst);
                if slow {
                    tokio::task::yield_now().await;
                }
                yield event;
            }
        })
    }

    fn collect(
        &self,
        request: InternalRequest,
        options: CompletionOptions,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<CollectedCompletion, ApiError>> + Send>,
    > {
        self.runs.lock().unwrap().push(request.clone());
        self.request_ids
            .lock()
            .unwrap()
            .push(options.request_id.clone());
        if let Some(signal) = &options.signal {
            self.signals.lock().unwrap().push(signal.clone());
        }
        let events = (self.script)(&request);
        Box::pin(async move { aggregate_completion_events(&request, events, "build") })
    }
}

struct Harness {
    ctx: Arc<AppContext>,
    addr: SocketAddr,
    runs: Arc<Mutex<Vec<InternalRequest>>>,
    signals: Arc<Mutex<Vec<CancelToken>>>,
    request_ids: Arc<Mutex<Vec<Option<String>>>>,
    produced: Arc<AtomicUsize>,
    source: Arc<FakeSource>,
    logs: Arc<Mutex<Vec<String>>>,
    client: reqwest::Client,
}

fn test_config(env: &[(&str, &str)]) -> Config {
    let mut map: HashMap<String, String> = HashMap::new();
    map.insert("OPENCODE_API_KEYS".to_string(), "test-key".to_string());
    map.insert("OPENCODE_METRICS_ENABLED".to_string(), "false".to_string());
    map.insert("OPENCODE_LOG_LEVEL".to_string(), "silent".to_string());
    map.insert("OPENCODE_SSE_HEARTBEAT_MS".to_string(), "0".to_string());
    map.insert("OPENCODE_AUTOSTART".to_string(), "false".to_string());
    for (key, value) in env {
        map.insert((*key).to_string(), (*value).to_string());
    }
    load_config_from(&map, Path::new("/tmp"), false, |_| {}).expect("test config")
}

async fn boot_with(
    script: ScriptFn,
    env: &[(&str, &str)],
    models: Vec<ModelInfo>,
    slow: bool,
) -> Harness {
    let config = test_config(env);
    let logs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let log = {
        let logs = logs.clone();
        Logger::with_sink(&config, move |line| {
            logs.lock().unwrap().push(line.to_string());
        })
    };
    let metrics: Metrics = create_metrics(false);
    let source = Arc::new(FakeSource::new(models));
    let registry = ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        metrics.clone(),
        log.clone(),
        Default::default(),
    );
    let upstream = UpstreamProcess::new(config.clone(), metrics.clone(), log.clone());
    let upstream_control: Arc<dyn UpstreamControl> = Arc::new(upstream.clone());
    let client = OpencodeClient::new(
        config.clone(),
        upstream_control,
        metrics.clone(),
        log.clone(),
    );
    let events = EventHub::new(client.clone(), config.clone(), metrics.clone(), log.clone());
    let sessions = SessionStore::new(config.clone(), client.clone(), metrics.clone(), log.clone());
    let usage = UsageLedger::new(&config, log.clone());
    let runs = Arc::new(Mutex::new(Vec::new()));
    let signals = Arc::new(Mutex::new(Vec::new()));
    let request_ids = Arc::new(Mutex::new(Vec::new()));
    let produced = Arc::new(AtomicUsize::new(0));
    let runner: Arc<dyn CompletionRunner> = Arc::new(ScriptedRunner {
        script,
        runs: runs.clone(),
        signals: signals.clone(),
        request_ids: request_ids.clone(),
        produced: produced.clone(),
        slow,
    });
    let ctx = Arc::new(AppContext {
        config,
        log,
        metrics,
        upstream,
        client,
        events,
        models: registry,
        sessions,
        drain: DrainController::new(),
        usage,
        turns: TurnRegistry::new(),
        response_state: Default::default(),
        completion: runner,
    });
    let app = Router::new();
    let app = register_anthropic_message_routes(app);
    let app = register_anthropic_count_token_routes(app);
    let app = register_openai_chat_routes(app);
    let app = app.with_state(ctx.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Harness {
        ctx,
        addr,
        runs,
        signals,
        request_ids,
        produced,
        source,
        logs,
        client: reqwest::Client::new(),
    }
}

async fn boot(script: ScriptFn) -> Harness {
    boot_with(script, &[], default_models(), false).await
}

fn default_script(request: &InternalRequest) -> Vec<CompletionEvent> {
    let usage = Usage {
        input_tokens: 12,
        output_tokens: 4,
        total_tokens: 16,
        ..EMPTY_USAGE
    };
    vec![
        start_event(request),
        CompletionEvent::TextDelta {
            text: "Hello".to_string(),
            ordinal: 0,
        },
        CompletionEvent::TextDelta {
            text: " world".to_string(),
            ordinal: 0,
        },
        CompletionEvent::Usage { usage },
        CompletionEvent::End {
            finish_reason: FinishReason::Stop,
            usage,
            message_id: "msg_test".to_string(),
            raw_finish: None,
            cost: None,
        },
    ]
}

fn start_event(request: &InternalRequest) -> CompletionEvent {
    CompletionEvent::Start {
        session_id: "ses_test".to_string(),
        message_id: "msg_test".to_string(),
        model: request.model.clone(),
        variant: None,
        agent: Some("build".to_string()),
        reused_session: false,
        reasoning_enabled: false,
        note: None,
        fallback_from: None,
        fallback_attempts: None,
    }
}

fn usage(input: u64, output: u64, reasoning: u64, cache_read: u64, cache_write: u64) -> Usage {
    Usage {
        input_tokens: input,
        output_tokens: output,
        reasoning_tokens: reasoning,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        total_tokens: input + output + reasoning,
    }
}

fn message_payload(extra: Value) -> Value {
    let mut payload = json!({
        "model": MODEL,
        "max_tokens": 64,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    if let Some(extra) = extra.as_object() {
        for (key, value) in extra {
            payload[key] = value.clone();
        }
    }
    payload
}

// --------------------------------------------------------------- HTTP helpers ---

async fn post_json(
    h: &Harness,
    path: &str,
    body: &Value,
    headers: &[(&str, &str)],
) -> (u16, HeaderMap, String) {
    let mut request = h
        .client
        .post(format!("http://{}{path}", h.addr))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(body).unwrap());
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.expect("request");
    let status = response.status().as_u16();
    let response_headers = response.headers().clone();
    let text = response.text().await.expect("body");
    (status, response_headers, text)
}

async fn post(h: &Harness, path: &str, body: &Value) -> (u16, Value, String) {
    let (status, _headers, text) = post_json(h, path, body, &[]).await;
    let json = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, json, text)
}

async fn post_raw(
    h: &Harness,
    path: &str,
    body: &[u8],
    content_type: Option<&str>,
) -> (u16, HeaderMap, String) {
    let mut request = h.client.post(format!("http://{}{path}", h.addr));
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = request.body(body.to_vec()).send().await.expect("request");
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let text = response.text().await.expect("body");
    (status, headers, text)
}

fn sse_frames(body: &str) -> Vec<(Option<String>, String)> {
    let mut frames = Vec::new();
    for block in body.split("\n\n") {
        if block.trim().is_empty() || block.starts_with(':') {
            continue;
        }
        let mut event = None;
        let mut data: Vec<String> = Vec::new();
        for line in block.split('\n') {
            if let Some(rest) = line.strip_prefix("event:") {
                event = Some(rest.trim().to_string());
            } else if let Some(rest) = line.strip_prefix("data:") {
                data.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
            }
        }
        if !data.is_empty() {
            frames.push((event, data.join("\n")));
        }
    }
    frames
}

fn sse_json(body: &str) -> Vec<(Option<String>, Value)> {
    sse_frames(body)
        .into_iter()
        .filter(|(_, data)| data != "[DONE]")
        .map(|(event, data)| (event, serde_json::from_str(&data).expect("json frame")))
        .collect()
}

fn error_of(body: &Value) -> &Value {
    body.get("error").expect("error envelope")
}

fn log_records(h: &Harness) -> Vec<Value> {
    h.logs
        .lock()
        .unwrap()
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect()
}

fn find_log<'a>(records: &'a [Value], msg: &str) -> Option<&'a Value> {
    records.iter().find(|record| record["msg"] == msg)
}

fn decoded_base64(value: &str) -> String {
    use base64::Engine as _;
    String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(value)
            .expect("base64"),
    )
    .expect("utf8")
}

// ------------------------------------------------------------------ tests ---

#[tokio::test]
async fn buffered_message_shape_usage_and_extension() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(&h, "/v1/messages", &message_payload(json!({}))).await;
    assert_eq!(status, 200);
    let id = body["id"].as_str().expect("id");
    assert!(id.starts_with("msg_"));
    assert_eq!(id.len(), 4 + 24);
    assert!(id[4..]
        .chars()
        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    assert_eq!(body["type"], "message");
    assert_eq!(body["role"], "assistant");
    assert_eq!(body["model"], CANONICAL_MODEL);
    assert_eq!(
        body["content"],
        json!([{ "type": "text", "text": "Hello world" }])
    );
    assert_eq!(body["stop_reason"], "end_turn");
    assert_eq!(body["stop_sequence"], Value::Null);
    assert_eq!(
        body["usage"],
        json!({
            "input_tokens": 12,
            "output_tokens": 4,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    assert_eq!(
        body["x_opencode"],
        json!({
            "session_id": "ses_test",
            "agent": "build",
            "variant": null,
            "reused_session": false,
            "native_tool_calls": 0,
            "interrupted": false,
            "reasoning": { "requested": false, "enabled": false },
            "unapplied": ["max_tokens"],
        })
    );
    assert!(body.get("object").is_none());

    let runs = h.runs.lock().unwrap().clone();
    assert_eq!(runs.len(), 1);
    let request = &runs[0];
    assert_eq!(request.surface.as_str(), "anthropic.messages");
    assert_eq!(request.model, CANONICAL_MODEL);
    assert!(!request.stream);
    assert_eq!(request.max_tokens, Some(64));
    assert_eq!(request.messages.len(), 1);
    assert_eq!(request.messages[0].role, MessageRole::User);
    assert_eq!(request.messages[0].text, "hi");
    assert!(request.tools.is_empty());
    assert!(request.stop.is_none());
}

#[tokio::test]
async fn parses_media_documents_tools_and_tool_results_into_internal_request() {
    let h = boot(Arc::new(default_script)).await;
    let payload = json!({
        "model": MODEL,
        "max_tokens": 128,
        "system": [
            { "type": "text", "text": "sys one" },
            { "type": "text", "text": "" },
            { "type": "text", "text": "sys two" }
        ],
        "temperature": 0.4,
        "top_p": 0.9,
        "top_k": 40,
        "service_tier": "standard_only",
        "stop_sequences": ["END", "", "STOP"],
        "metadata": { "user_id": "user-7", "ignored": "x" },
        "messages": [
            {
                "role": "user",
                "content": [
                    { "type": "text", "text": "Look" },
                    { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } },
                    {
                        "type": "document",
                        "title": "Report",
                        "context": "Q3",
                        "source": { "type": "text", "media_type": "text/plain", "data": "Line one\nLine two" }
                    },
                    {
                        "type": "document",
                        "source": { "type": "content", "content": [{ "type": "text", "text": "A" }, { "type": "text", "text": "B" }] }
                    },
                    { "type": "audio", "source": { "type": "base64", "media_type": "audio/mpeg", "data": "QUJD" } },
                    { "type": "video", "source": { "type": "base64", "media_type": "video/mp4", "data": "QUJD" } }
                ]
            },
            {
                "role": "assistant",
                "content": [
                    { "type": "thinking", "thinking": "ignored", "signature": "sig" },
                    { "type": "redacted_thinking", "data": "opaque" },
                    { "type": "tool_use", "id": "toolu_1", "name": "lookup", "input": { "q": "x" } },
                    { "type": "text", "text": "Calling" }
                ]
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_1",
                        "is_error": true,
                        "content": [
                            { "type": "text", "text": "boom" },
                            { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } },
                            { "type": "document", "source": { "type": "text", "data": "inline doc" } }
                        ]
                    }
                ]
            }
        ],
        "tools": [
            { "name": "lookup", "description": "Look up", "input_schema": { "type": "object", "properties": { "q": { "type": "string" } } } }
        ],
        "tool_choice": { "type": "auto", "disable_parallel_tool_use": true }
    });
    let (status, _body, _text) = post_json(
        &h,
        "/v1/messages",
        &payload,
        &[
            ("x-conversation-id", "  conv-42  "),
            ("x-opencode-agent", "plan"),
        ],
    )
    .await;
    assert_eq!(status, 200);
    let runs = h.runs.lock().unwrap().clone();
    let request = &runs[0];
    assert_eq!(request.conversation_key.as_deref(), Some("conv-42"));
    assert_eq!(request.agent.as_deref(), Some("plan"));
    assert_eq!(request.temperature, Some(0.4));
    assert_eq!(request.top_p, Some(0.9));
    assert_eq!(request.max_tokens, Some(128));
    assert_eq!(request.service_tier.as_deref(), Some("standard_only"));
    assert_eq!(
        request.stop.as_deref(),
        Some(&["END".to_string(), "STOP".to_string()][..])
    );
    assert_eq!(request.metadata, Some(json!({ "user_id": "user-7" })));
    assert_eq!(request.tool_choice, Some(ToolChoice::Auto));
    assert_eq!(request.parallel_tool_calls, Some(false));
    assert_eq!(request.tools.len(), 1);
    assert_eq!(request.tools[0].name, "lookup");
    assert_eq!(request.tools[0].description.as_deref(), Some("Look up"));
    assert_eq!(
        request.tools[0].parameters,
        json!({ "type": "object", "properties": { "q": { "type": "string" } } })
    );

    let roles: Vec<MessageRole> = request.messages.iter().map(|m| m.role).collect();
    assert_eq!(
        roles,
        vec![
            MessageRole::System,
            MessageRole::User,
            MessageRole::Assistant,
            MessageRole::User,
            MessageRole::Tool
        ]
    );
    assert_eq!(request.messages[0].text, "sys one\n\nsys two");
    let user = &request.messages[1];
    assert_eq!(user.text, "Look\n\nReport\nQ3\nLine one\nLine two\n\nA\nB");
    let attachments = user.attachments.as_ref().expect("attachments");
    assert_eq!(attachments.len(), 3);
    assert_eq!(attachments[0].mime, "image/png");
    assert_eq!(attachments[0].data, PNG_BASE64);
    assert_eq!(attachments[1].mime, "audio/mpeg");
    assert_eq!(attachments[2].mime, "video/mp4");
    let assistant = &request.messages[2];
    assert_eq!(assistant.text, "Calling");
    let calls = assistant.tool_calls.as_ref().expect("tool calls");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].id, "toolu_1");
    assert_eq!(calls[0].name, "lookup");
    assert_eq!(calls[0].arguments, "{\"q\":\"x\"}");
    let tool_user = &request.messages[3];
    assert_eq!(tool_user.text, "");
    let tool_attachments = tool_user.attachments.as_ref().expect("tool attachments");
    assert_eq!(tool_attachments.len(), 1);
    assert_eq!(tool_attachments[0].mime, "image/png");
    let tool = &request.messages[4];
    assert_eq!(tool.tool_call_id.as_deref(), Some("toolu_1"));
    assert_eq!(tool.name.as_deref(), Some("lookup"));
    assert_eq!(
        tool.text,
        "[tool error]\nboom\n[image: image/png]\ninline doc"
    );
}

#[tokio::test]
async fn omitted_media_placeholder_strips_url_credentials() {
    let h = boot_with(
        Arc::new(default_script),
        &[
            ("OPENCODE_MAX_ATTACHMENTS", "1"),
            ("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", "true"),
            ("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", "true"),
        ],
        default_models(),
        false,
    )
    .await;
    let payload = message_payload(json!({
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "Compare" },
                { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } },
                { "type": "image", "source": { "type": "url", "url": "http://user:sekret@127.0.0.1:1/b.png?token=s3cret" } }
            ]
        }]
    }));
    let (status, _body, _) = post(&h, "/v1/messages", &payload).await;
    assert_eq!(status, 200);
    let runs = h.runs.lock().unwrap().clone();
    let user = &runs[0].messages[0];
    let attachments = user.attachments.as_ref().expect("attachments");
    assert_eq!(attachments.len(), 1);
    assert_eq!(attachments[0].data, PNG_BASE64);
    assert!(user.text.contains("[image: 127.0.0.1:1/b.png]"));
    assert!(!user.text.contains("sekret"));
    assert!(!user.text.contains("user:"));
    assert!(!user.text.contains("token"));
    assert!(!user.text.contains("http://"));
    assert!(
        h.ctx
            .metrics
            .attachment_omissions
            .get(&[("reason", "count")])
            >= 1.0
    );
}

#[tokio::test]
async fn rejects_invalid_roles_before_media_or_completion() {
    let h = boot_with(
        Arc::new(default_script),
        &[
            ("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", "true"),
            ("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", "true"),
        ],
        default_models(),
        false,
    )
    .await;
    let cases: Vec<(Value, &str)> = vec![
        (
            json!({
                "model": MODEL,
                "max_tokens": 8,
                "messages": [
                    { "role": "user", "content": "hi" },
                    { "role": "assistant", "content": [{ "type": "image", "source": { "type": "url", "url": "http://127.0.0.1:1/never.png" } }] }
                ]
            }),
            "only supported on `user` messages",
        ),
        (
            json!({
                "model": MODEL,
                "max_tokens": 8,
                "messages": [
                    { "role": "assistant", "content": [{ "type": "tool_result", "tool_use_id": "t", "content": [{ "type": "image", "source": { "type": "url", "url": "http://127.0.0.1:1/never.png" } }] }] }
                ]
            }),
            "`tool_result` blocks are only allowed in user messages.",
        ),
        (
            json!({
                "model": MODEL,
                "max_tokens": 8,
                "messages": [
                    { "role": "user", "content": [{ "type": "tool_use", "id": "t", "name": "lookup", "input": {} }] }
                ]
            }),
            "`tool_use` blocks are only allowed in assistant messages.",
        ),
    ];
    for (payload, expected) in cases {
        let (status, body, _) = post(&h, "/v1/messages", &payload).await;
        assert_eq!(status, 400, "{payload}");
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(message.contains(expected), "{message}");
    }
    assert!(h.runs.lock().unwrap().is_empty());

    // Direct normaliser contract: code invalid_request, param messages.
    let parsed = parse_anthropic_messages_body(Some(json!({
        "model": MODEL,
        "max_tokens": 8,
        "messages": [{ "role": "assistant", "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } }] }]
    })))
    .expect("parsed");
    let options = ToInternalOptions::new(&h.ctx, CANONICAL_MODEL.to_string());
    let error = to_internal_request(&parsed, &options).await.unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert!(error.message.contains("only supported on `user` messages"));
}

#[tokio::test]
async fn maps_output_config_thinking_aliases_and_tool_choice() {
    let h = boot(Arc::new(default_script)).await;
    let cases: Vec<(Value, Option<Value>, Option<Value>)> = vec![
        (
            json!({ "output_config": { "effort": "high", "format": { "type": "json_schema", "schema": { "type": "object", "properties": {} } } } }),
            Some(json!({ "enabled": true, "effort": "high" })),
            Some(
                json!({ "type": "json_schema", "schema": { "type": "object", "properties": {} } }),
            ),
        ),
        (
            json!({
                "thinking": { "type": "enabled", "budget_tokens": 30000 },
                "output_config": { "effort": "low", "format": { "type": "json_object" } }
            }),
            Some(json!({ "enabled": true, "budgetTokens": 30000 })),
            Some(json!({ "type": "json_object" })),
        ),
        (
            json!({ "thinking": { "type": "adaptive" }, "output_config": { "effort": "high" } }),
            Some(json!({ "enabled": true, "effort": "high" })),
            None,
        ),
        (
            json!({ "thinking": { "type": "adaptive" } }),
            Some(json!({ "enabled": true, "effort": "medium" })),
            None,
        ),
        (
            json!({ "thinking": { "type": "enabled", "effort": "high" } }),
            Some(json!({ "enabled": true, "effort": "high" })),
            None,
        ),
        (
            json!({ "thinking": { "type": "disabled" } }),
            Some(json!({ "enabled": false, "disabled": true })),
            None,
        ),
        (
            json!({ "reasoning_effort": "low" }),
            Some(json!({ "enabled": true, "effort": "low" })),
            None,
        ),
        (
            json!({
                "thinking": { "type": "enabled", "budget_tokens": 2048 },
                "reasoning_effort": "low",
                "output_config": { "effort": "high" }
            }),
            Some(json!({ "enabled": true, "budgetTokens": 2048 })),
            None,
        ),
        (
            json!({ "output_config": { "format": { "type": "text" } } }),
            None,
            None,
        ),
        (
            json!({ "output_config": null, "system": null, "tools": null, "tool_choice": null, "thinking": null, "metadata": null, "stop_sequences": null, "temperature": null }),
            None,
            None,
        ),
    ];
    for (extra, expected_reasoning, expected_format) in cases {
        let (status, _body, _) = post(&h, "/v1/messages", &message_payload(extra.clone())).await;
        assert_eq!(status, 200, "{extra}");
        let runs = h.runs.lock().unwrap().clone();
        let request = runs.last().expect("request");
        match &expected_reasoning {
            Some(expected) => {
                assert_eq!(
                    serde_json::to_value(request.reasoning.as_ref().expect("reasoning")).unwrap(),
                    *expected,
                    "{extra}"
                );
            }
            None => assert!(request.reasoning.is_none(), "{extra}"),
        }
        match &expected_format {
            Some(expected) => {
                assert_eq!(
                    serde_json::to_value(request.response_format.as_ref().expect("format"))
                        .unwrap(),
                    *expected,
                    "{extra}"
                );
            }
            None => assert!(request.response_format.is_none(), "{extra}"),
        }
    }

    // Tool choice mapping and parallel-call control.
    let choices: Vec<(Value, Option<ToolChoice>, Option<bool>)> = vec![
        (
            json!({ "type": "auto" }),
            Some(ToolChoice::Auto),
            Some(true),
        ),
        (
            json!({ "type": "auto", "disable_parallel_tool_use": true }),
            Some(ToolChoice::Auto),
            Some(false),
        ),
        (
            json!({ "type": "any" }),
            Some(ToolChoice::Required),
            Some(true),
        ),
        (json!({ "type": "none" }), Some(ToolChoice::None), None),
        (
            json!({ "type": "tool", "name": "lookup" }),
            Some(ToolChoice::Named("lookup".to_string())),
            Some(true),
        ),
    ];
    for (choice, expected_choice, expected_parallel) in choices {
        let payload = message_payload(json!({
            "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }],
            "tool_choice": choice
        }));
        let (status, _body, _) = post(&h, "/v1/messages", &payload).await;
        assert_eq!(status, 200, "{choice}");
        let runs = h.runs.lock().unwrap().clone();
        let request = runs.last().expect("request");
        assert_eq!(request.tool_choice, expected_choice, "{choice}");
        assert_eq!(request.parallel_tool_calls, expected_parallel, "{choice}");
    }
}

#[tokio::test]
async fn thinking_budget_and_effort_validation() {
    let h = boot(Arc::new(default_script)).await;
    let direct = |extra: Value| async {
        let parsed = parse_anthropic_messages_body(Some(message_payload(extra))).expect("parsed");
        let options = ToInternalOptions::new(&h.ctx, CANONICAL_MODEL.to_string());
        to_internal_request(&parsed, &options).await
    };

    // `enabled` without a budget or effort alias.
    let error = direct(json!({ "thinking": { "type": "enabled" } }))
        .await
        .unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("thinking.budget_tokens"));
    assert_eq!(
        error.message,
        "`thinking.type: \"enabled\"` requires an integer `budget_tokens` (or the non-standard `effort` alias)."
    );

    // Unknown effort values keep their parameter names.
    for (extra, param) in [
        (
            json!({ "thinking": { "type": "enabled", "effort": "banana" } }),
            "thinking.effort",
        ),
        (
            json!({ "output_config": { "effort": "banana" } }),
            "output_config.effort",
        ),
        (json!({ "reasoning_effort": "banana" }), "reasoning_effort"),
    ] {
        let error = direct(extra.clone()).await.unwrap_err();
        assert_eq!(error.status, 400, "{extra}");
        assert_eq!(error.code, "invalid_request", "{extra}");
        assert_eq!(error.param.as_deref(), Some(param), "{extra}");
    }

    // An invalid effort next to an explicit thinking object stays ignored.
    let request = direct(json!({
        "thinking": { "type": "enabled", "budget_tokens": 2048 },
        "output_config": { "effort": "banana" }
    }))
    .await
    .expect("thinking wins");
    assert_eq!(request.reasoning.unwrap().budget_tokens, Some(2048));

    // Adaptive thinking consults output_config.effort; explicit thinking.effort wins.
    let request = direct(json!({
        "thinking": { "type": "adaptive", "effort": "low" },
        "output_config": { "effort": "high" }
    }))
    .await
    .expect("explicit effort");
    assert_eq!(request.reasoning.unwrap().effort.as_deref(), Some("low"));

    // Deployment budget cap.
    let capped = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_THINKING_BUDGET_TOKENS", "4096")],
        default_models(),
        false,
    )
    .await;
    let over =
        message_payload(json!({ "thinking": { "type": "enabled", "budget_tokens": 100_000_000 } }));
    let (status, body, _) = post(&capped, "/v1/messages", &over).await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("thinking.budget_tokens"));
    assert!(message.contains("above the 4096"));
    let within =
        message_payload(json!({ "thinking": { "type": "enabled", "budget_tokens": 4096 } }));
    assert_eq!(post(&capped, "/v1/messages", &within).await.0, 200);
    // Default cap 0 keeps accepting huge budgets.
    let huge =
        message_payload(json!({ "thinking": { "type": "enabled", "budget_tokens": 100_000_000 } }));
    assert_eq!(post(&h, "/v1/messages", &huge).await.0, 200);
}

#[tokio::test]
async fn buffered_tool_and_thinking_blocks_usage_cost_and_extension() {
    let events = |_request: &InternalRequest| {
        vec![
            CompletionEvent::Start {
                session_id: "ses_tools".to_string(),
                message_id: "msg_tools".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: Some("high".to_string()),
                agent: Some("build".to_string()),
                reused_session: true,
                reasoning_enabled: true,
                note: Some("selected high".to_string()),
                fallback_from: Some("opencode/other".to_string()),
                fallback_attempts: Some(2),
            },
            CompletionEvent::ReasoningDelta {
                text: "Weighing.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "Weighing.".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::TextDelta {
                text: "Checking.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "toolu_1".to_string(),
                    name: "get_weather".to_string(),
                    arguments: "{\"city\":\"Hanoi\"}".to_string(),
                }],
            },
            CompletionEvent::NativeTool {
                activity: opencode_api::types::NativeToolActivity {
                    id: "native_1".to_string(),
                    name: "bash".to_string(),
                    status: opencode_api::types::NativeToolStatus::Called,
                    input: None,
                    error: None,
                },
            },
            CompletionEvent::Usage {
                usage: usage(9, 6, 2, 3, 4),
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: usage(9, 6, 2, 3, 4),
                message_id: "msg_tools".to_string(),
                raw_finish: None,
                cost: Some(0.125),
            },
        ]
    };
    let _ = events;
    let h = boot(Arc::new(move |request| events(request))).await;
    let payload = message_payload(json!({
        "thinking": { "type": "enabled", "budget_tokens": 4000 },
        "tools": [{ "name": "get_weather", "description": "weather", "input_schema": { "type": "object" } }],
        "messages": [{ "role": "user", "content": "Weather in Hanoi?" }]
    }));
    let (status, body, _) = post(&h, "/v1/messages", &payload).await;
    assert_eq!(status, 200);
    assert_eq!(body["stop_reason"], "tool_use");
    assert_eq!(body["stop_sequence"], Value::Null);
    let content = body["content"].as_array().expect("content");
    assert_eq!(content.len(), 3);
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["thinking"], "Weighing.");
    let id = body["id"].as_str().unwrap();
    assert_eq!(
        decoded_base64(content[0]["signature"].as_str().unwrap()),
        format!("opencode-api:{id}")
    );
    assert_eq!(content[1], json!({ "type": "text", "text": "Checking." }));
    assert_eq!(
        content[2],
        json!({ "type": "tool_use", "id": "toolu_1", "name": "get_weather", "input": { "city": "Hanoi" } })
    );
    assert_eq!(
        body["usage"],
        json!({
            "input_tokens": 9,
            "output_tokens": 8,
            "cache_creation_input_tokens": 4,
            "cache_read_input_tokens": 3,
        })
    );
    assert_eq!(
        body["x_opencode"],
        json!({
            "session_id": "ses_tools",
            "agent": "build",
            "variant": "high",
            "reused_session": true,
            "native_tool_calls": 1,
            "interrupted": false,
            "fallback_from": "opencode/other",
            "fallback_attempts": 2,
            "reasoning": { "requested": true, "enabled": true, "effort": "high", "note": "selected high" },
            "unapplied": ["max_tokens"],
            "cost": 0.125,
        })
    );
}

#[tokio::test]
async fn non_positive_provider_cost_is_omitted_on_both_paths() {
    for cost in [0.0_f64, -0.25_f64] {
        let h = boot(Arc::new(move |request| {
            vec![
                start_event(request),
                CompletionEvent::TextDelta {
                    text: "Hello".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::End {
                    finish_reason: FinishReason::Stop,
                    usage: usage(3, 2, 0, 0, 0),
                    message_id: "msg_test".to_string(),
                    raw_finish: None,
                    cost: Some(cost),
                },
            ]
        }))
        .await;
        let (status, body, _) = post(&h, "/v1/messages", &message_payload(json!({}))).await;
        assert_eq!(status, 200, "{cost}");
        assert_eq!(body["type"], "message", "{cost}");
        assert!(
            body["x_opencode"].get("cost").is_none(),
            "buffered cost {cost}: {body}"
        );

        let (status, _headers, text) = post_json(
            &h,
            "/v1/messages",
            &message_payload(json!({ "stream": true })),
            &[],
        )
        .await;
        assert_eq!(status, 200, "{cost}");
        let frames = sse_frames(&text);
        let delta = frames
            .iter()
            .find(|(event, _)| event.as_deref() == Some("message_delta"))
            .expect("message_delta");
        let payload: Value = serde_json::from_str(&delta.1).unwrap();
        assert!(
            payload["x_opencode"].get("cost").is_none(),
            "streamed cost {cost}: {payload}"
        );
    }
}

#[tokio::test]
async fn buffered_hidden_reasoning_and_finish_reason_mapping() {
    // reasoningEnabled false hides reasoning on the buffered path too (B-26).
    let hidden = boot(Arc::new(|_request| {
        vec![
            CompletionEvent::Start {
                session_id: "ses_hidden".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ReasoningDelta {
                text: "secret".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "Visible.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(5, 7, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload =
        message_payload(json!({ "thinking": { "type": "enabled", "budget_tokens": 2048 } }));
    let (status, body, _) = post(&hidden, "/v1/messages", &payload).await;
    assert_eq!(status, 200);
    assert_eq!(
        body["content"],
        json!([{ "type": "text", "text": "Visible." }])
    );
    assert_eq!(
        body["x_opencode"]["reasoning"],
        json!({ "requested": true, "enabled": false })
    );

    // Finish-reason mapping: length -> max_tokens, content_filter -> refusal.
    for (finish, expected) in [
        (FinishReason::Length, "max_tokens"),
        (FinishReason::ContentFilter, "refusal"),
        (FinishReason::ToolCalls, "tool_use"),
        (FinishReason::Cancelled, "end_turn"),
    ] {
        let h = boot(Arc::new(move |_| {
            vec![
                CompletionEvent::Start {
                    session_id: "s".to_string(),
                    message_id: "m".to_string(),
                    model: CANONICAL_MODEL.to_string(),
                    variant: None,
                    agent: Some("build".to_string()),
                    reused_session: false,
                    reasoning_enabled: false,
                    note: None,
                    fallback_from: None,
                    fallback_attempts: None,
                },
                CompletionEvent::End {
                    finish_reason: finish,
                    usage: usage(3, 1, 0, 0, 0),
                    message_id: "m".to_string(),
                    raw_finish: None,
                    cost: None,
                },
            ]
        }))
        .await;
        let (status, body, _) = post(&h, "/v1/messages", &message_payload(json!({}))).await;
        assert_eq!(status, 200, "{finish:?}");
        assert_eq!(body["stop_reason"], expected, "{finish:?}");
        assert_eq!(
            body["x_opencode"]["interrupted"],
            finish == FinishReason::Cancelled
        );
    }
}

#[tokio::test]
async fn failed_buffered_turn_is_502_api_error() {
    let h = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "partial answer".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(3, 1, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h, "/v1/messages", &message_payload(json!({}))).await;
    assert_eq!(status, 502);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "api_error");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("failed"));
}

#[tokio::test]
async fn streams_thinking_text_and_tool_blocks_in_order() {
    let h = boot(Arc::new(|_| {
        let turn = usage(7, 2, 0, 0, 0);
        vec![
            CompletionEvent::Start {
                session_id: "ses_stream".to_string(),
                message_id: "msg_stream".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: true,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ReasoningDelta {
                text: "Thinking...".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "Thinking...".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::TextDelta {
                text: "Hi".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextEnd {
                text: "Hi".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "toolu_2".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{\"q\":\"x\"}".to_string(),
                }],
            },
            CompletionEvent::Usage { usage: turn },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: turn,
                message_id: "msg_stream".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = message_payload(json!({
        "stream": true,
        "thinking": { "type": "enabled", "budget_tokens": 2048 },
        "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }],
        "temperature": 0.5,
    }));
    let (status, _headers, text) = post_json(&h, "/v1/messages", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    assert_eq!(
        frames
            .iter()
            .map(|(event, _)| event.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_delta",
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop",
        ]
    );
    let payloads: Vec<Value> = frames
        .iter()
        .map(|(_, data)| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(payloads[0]["type"], "message_start");
    let id = payloads[0]["message"]["id"].as_str().unwrap();
    assert!(id.starts_with("msg_"));
    assert_eq!(id.len(), 28);
    assert_eq!(payloads[0]["message"]["model"], CANONICAL_MODEL);
    assert_eq!(payloads[0]["message"]["role"], "assistant");
    assert_eq!(payloads[0]["message"]["content"], json!([]));
    assert_eq!(payloads[0]["message"]["stop_reason"], Value::Null);
    assert_eq!(payloads[0]["message"]["stop_sequence"], Value::Null);
    assert_eq!(
        payloads[0]["message"]["usage"],
        json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    assert_eq!(
        payloads[0]["message"]["x_opencode"],
        json!({ "unapplied": ["temperature", "max_tokens"] })
    );

    let starts: Vec<(u64, String)> = payloads
        .iter()
        .filter(|payload| payload["type"] == "content_block_start")
        .map(|payload| {
            (
                payload["index"].as_u64().unwrap(),
                payload["content_block"]["type"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            )
        })
        .collect();
    assert_eq!(
        starts,
        vec![
            (0, "thinking".to_string()),
            (1, "text".to_string()),
            (2, "tool_use".to_string())
        ]
    );
    assert_eq!(
        payloads[1]["content_block"],
        json!({ "type": "thinking", "thinking": "", "signature": "" })
    );
    let deltas: Vec<(u64, String)> = payloads
        .iter()
        .filter(|payload| payload["type"] == "content_block_delta")
        .map(|payload| {
            (
                payload["index"].as_u64().unwrap(),
                payload["delta"]["type"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        deltas,
        vec![
            (0, "thinking_delta".to_string()),
            (0, "signature_delta".to_string()),
            (1, "text_delta".to_string()),
            (2, "input_json_delta".to_string())
        ]
    );
    let signature = payloads[3]["delta"]["signature"].as_str().unwrap();
    assert_eq!(decoded_base64(signature), format!("opencode-api:{id}"));
    let tool_delta = payloads
        .iter()
        .find(|payload| payload["delta"]["type"] == "input_json_delta")
        .unwrap();
    assert_eq!(tool_delta["delta"]["partial_json"], "{\"q\":\"x\"}");
    assert_eq!(payloads[4]["type"], "content_block_stop");
    assert_eq!(payloads[4]["index"], 0);
    let stops: Vec<u64> = payloads
        .iter()
        .filter(|payload| payload["type"] == "content_block_stop")
        .map(|payload| payload["index"].as_u64().unwrap())
        .collect();
    assert_eq!(stops, vec![0, 1, 2]);
    let message_delta = payloads
        .iter()
        .find(|payload| payload["type"] == "message_delta")
        .unwrap();
    assert_eq!(message_delta["delta"]["stop_reason"], "tool_use");
    assert_eq!(message_delta["delta"]["stop_sequence"], Value::Null);
    assert_eq!(
        message_delta["usage"],
        json!({
            "output_tokens": 2,
            "input_tokens": 7,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
        })
    );
    assert_eq!(
        message_delta["x_opencode"],
        json!({
            "reasoning": { "requested": true, "enabled": true },
            "unapplied": ["temperature", "max_tokens"],
        })
    );
    assert_eq!(payloads.last().unwrap()["type"], "message_stop");
    assert!(!text.contains("[DONE]"));
    assert_eq!(
        h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "anthropic.messages")]),
        0.0
    );
}

#[tokio::test]
async fn streams_hidden_reasoning_and_tool_only_turns() {
    // Hidden reasoning emits no thinking block or delta; text still streams.
    let hidden = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ReasoningDelta {
                text: "secret".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "Answer ".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "first.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(4, 6, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = message_payload(json!({
        "stream": true,
        "thinking": { "type": "enabled", "budget_tokens": 2048 }
    }));
    let (status, _headers, text) = post_json(&hidden, "/v1/messages", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    assert!(!frames
        .iter()
        .any(|(_, json)| json["content_block"]["type"] == "thinking"));
    assert!(!frames
        .iter()
        .any(|(_, json)| json["delta"]["type"] == "thinking_delta"));
    let visible: String = frames
        .iter()
        .filter(|(_, json)| json["delta"]["type"] == "text_delta")
        .map(|(_, json)| json["delta"]["text"].as_str().unwrap_or("").to_string())
        .collect();
    assert_eq!(visible, "Answer first.");
    let deltas: Vec<&str> = frames
        .iter()
        .filter(|(_, json)| json["delta"]["type"] == "text_delta")
        .map(|(_, json)| json["delta"]["text"].as_str().unwrap())
        .collect();
    assert_eq!(deltas, vec!["Answer ", "first."]);

    // Tool-only turn: no synthetic text block; indexes start at 0 (or 1 after thinking).
    let tool_only = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "toolu_arr".to_string(),
                    name: "lookup".to_string(),
                    arguments: "[1,2]".to_string(),
                }],
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: usage(9, 6, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &tool_only,
        "/v1/messages",
        &message_payload(json!({
            "stream": true,
            "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let starts: Vec<(u64, String)> = frames
        .iter()
        .filter(|(_, json)| json["type"] == "content_block_start")
        .map(|(_, json)| {
            (
                json["index"].as_u64().unwrap(),
                json["content_block"]["type"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(starts, vec![(0, "tool_use".to_string())]);
    let input_delta = frames
        .iter()
        .find(|(_, json)| json["delta"]["type"] == "input_json_delta")
        .unwrap();
    assert_eq!(input_delta.1["delta"]["partial_json"], "{}");

    // Buffered tool-only turn has no text block either.
    let buffered = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "toolu_arr".to_string(),
                    name: "lookup".to_string(),
                    arguments: "[1,2]".to_string(),
                }],
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: usage(9, 6, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(
        &buffered,
        "/v1/messages",
        &message_payload(
            json!({ "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }] }),
        ),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        body["content"],
        json!([{ "type": "tool_use", "id": "toolu_arr", "name": "lookup", "input": {} }])
    );
}

#[tokio::test]
async fn stop_sequences_truncate_both_paths_and_keep_full_usage() {
    let script = Arc::new(|_: &InternalRequest| {
        vec![
            CompletionEvent::Start {
                session_id: "ses_stop".to_string(),
                message_id: "msg_stop".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "hello E".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "ND wor".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "ld".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Usage {
                usage: usage(5, 4, 0, 0, 0),
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(5, 4, 0, 0, 0),
                message_id: "msg_stop".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    });
    let h = boot(script).await;
    let payload = |stream: bool| {
        message_payload(json!({
            "stream": stream,
            "stop_sequences": ["END"],
        }))
    };
    let (status, body, _) = post(&h, "/v1/messages", &payload(false)).await;
    assert_eq!(status, 200);
    assert_eq!(
        body["content"],
        json!([{ "type": "text", "text": "hello " }])
    );
    assert_eq!(body["stop_reason"], "stop_sequence");
    assert_eq!(body["stop_sequence"], "END");
    assert_eq!(body["usage"]["output_tokens"], 4);
    assert_eq!(body["x_opencode"]["stop"], json!(["END"]));

    let (status, _headers, text) = post_json(&h, "/v1/messages", &payload(true), &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let visible: String = frames
        .iter()
        .filter(|(_, json)| json["delta"]["type"] == "text_delta")
        .map(|(_, json)| json["delta"]["text"].as_str().unwrap_or("").to_string())
        .collect();
    assert_eq!(visible, "hello ");
    assert!(!visible.contains("END"));
    let message_delta = frames
        .iter()
        .find(|(_, json)| json["type"] == "message_delta")
        .unwrap();
    assert_eq!(message_delta.1["delta"]["stop_reason"], "stop_sequence");
    assert_eq!(message_delta.1["delta"]["stop_sequence"], "END");
    assert_eq!(message_delta.1["usage"]["output_tokens"], 4);
    assert_eq!(message_delta.1["x_opencode"]["stop"], json!(["END"]));
    let start = frames
        .iter()
        .find(|(_, json)| json["type"] == "message_start")
        .unwrap();
    assert_eq!(
        start.1["message"]["x_opencode"]["unapplied"],
        json!(["max_tokens"])
    );
    assert!(start.1["message"]["x_opencode"].get("stop").is_none());
    let runs = h.runs.lock().unwrap().clone();
    assert_eq!(runs[0].stop.as_deref(), Some(&["END".to_string()][..]));

    // No match leaves the text untouched; an empty stop sequence is dropped.
    let h2 = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "hello END world".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(3, 4, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(
        &h2,
        "/v1/messages",
        &message_payload(json!({ "stop_sequences": [""] })),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        body["content"],
        json!([{ "type": "text", "text": "hello END world" }])
    );
    assert_eq!(body["stop_reason"], "end_turn");
    assert_eq!(body["stop_sequence"], Value::Null);
    assert!(h2.runs.lock().unwrap()[0].stop.is_none());

    // The shared helper keeps its documented results.
    assert_eq!(
        truncate_at_stop_sequence("hello E", &["END".to_string()]),
        ("hello E".to_string(), None)
    );
    assert_eq!(
        truncate_at_stop_sequence("hello END world", &["END".to_string()]),
        ("hello ".to_string(), Some("END".to_string()))
    );
    assert_eq!(
        truncate_at_stop_sequence("a EN D", &["EN".to_string()]),
        ("a ".to_string(), Some("EN".to_string()))
    );
    assert_eq!(
        truncate_at_stop_sequence("keep", &Vec::<String>::new()),
        ("keep".to_string(), None)
    );

    // Caps: 17 entries, a 257-character entry and a total over 1024 characters.
    let direct = |stop: Value| {
        let h = &h;
        async move {
            let parsed = parse_anthropic_messages_body(Some(message_payload(
                json!({ "stop_sequences": stop }),
            )))
            .expect("parsed");
            let options = ToInternalOptions::new(&h.ctx, CANONICAL_MODEL.to_string());
            to_internal_request(&parsed, &options).await
        }
    };
    let too_many: Vec<String> = (0..17).map(|i| format!("stop-{i}")).collect();
    let error = direct(json!(too_many)).await.unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop_sequences"));
    assert!(error.message.contains("at most 16"));
    let too_long = vec!["x".repeat(257)];
    let error = direct(json!(too_long)).await.unwrap_err();
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop_sequences"));
    let too_wide = vec!["x".repeat(250); 5];
    let error = direct(json!(too_wide)).await.unwrap_err();
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop_sequences"));
    let at_cap = vec!["x".repeat(64); 16];
    let request = direct(json!(at_cap)).await.expect("at cap accepted");
    assert_eq!(request.stop.map(|s| s.len()), Some(16));
}

#[tokio::test]
async fn stream_failure_closes_open_block_and_reports_error() {
    let h = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "ses_err".to_string(),
                message_id: "msg_err".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: ApiError::unavailable("Model is unavailable."),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &h,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    assert_eq!(
        frames
            .iter()
            .map(|(event, _)| event.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "error",
        ]
    );
    let payloads: Vec<Value> = frames
        .iter()
        .map(|(_, data)| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(
        payloads[4],
        json!({
            "type": "error",
            "error": { "type": "overloaded_error", "message": "Model is unavailable." }
        })
    );
    assert_eq!(payloads[1]["index"], payloads[3]["index"]);

    // A withheld stop-sequence suffix is flushed before the block closes.
    let withheld = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "hello EN".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: ApiError::unavailable("Model is unavailable."),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &withheld,
        "/v1/messages",
        &message_payload(json!({ "stream": true, "stop_sequences": ["END"] })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    assert_eq!(
        frames
            .iter()
            .map(|(event, _)| event.clone().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_delta",
            "content_block_stop",
            "error",
        ]
    );
    let visible: String = frames
        .iter()
        .filter_map(|(_, data)| serde_json::from_str::<Value>(data).ok())
        .filter(|json| json["delta"]["type"] == "text_delta")
        .map(|json| json["delta"]["text"].as_str().unwrap_or("").to_string())
        .collect();
    assert_eq!(visible, "hello EN");

    // End(error) after a committed stream is a terminal error event, never a normal stop.
    let failed_end = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "partial answer".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(3, 1, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &failed_end,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    let events: Vec<String> = frames
        .iter()
        .map(|(event, _)| event.clone().unwrap())
        .collect();
    assert_eq!(
        events,
        vec![
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_stop",
            "error",
        ]
    );
    let last: Value = serde_json::from_str(&frames.last().unwrap().1).unwrap();
    assert_eq!(last["type"], "error");
    assert_eq!(last["error"]["type"], "api_error");
    assert!(last["error"]["message"]
        .as_str()
        .unwrap()
        .contains("failed"));
    assert!(!events.contains(&"message_delta".to_string()));
    assert!(!events.contains(&"message_stop".to_string()));
}

#[tokio::test]
async fn stream_cancelled_and_pre_head_errors() {
    // Cancelled turn: end_turn plus x_opencode.interrupted on message_delta.
    let cancelled = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "stopped early".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Cancelled,
                usage: usage(4, 2, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &cancelled,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let message_delta = frames
        .iter()
        .find(|(_, json)| json["type"] == "message_delta")
        .unwrap();
    assert_eq!(message_delta.1["delta"]["stop_reason"], "end_turn");
    assert_eq!(message_delta.1["x_opencode"]["interrupted"], true);
    assert_eq!(frames.last().unwrap().1["type"], "message_stop");

    // Error before any frame stays a real HTTP error with the Anthropic envelope.
    let h = boot(Arc::new(|_| {
        vec![CompletionEvent::Error {
            error: ApiError::unavailable("nope"),
            usage: None,
            cost: None,
        }]
    }))
    .await;
    let (status, headers, text) = post_json(
        &h,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 503);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    assert!(!text.contains("event:"));
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "overloaded_error");
    assert_eq!(body["error"]["message"], "nope");

    // A retry hint on an in-stream error travels as retry_after_ms.
    let limited = boot(Arc::new(|_| {
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::Error {
                error: ApiError::new(
                    429,
                    opencode_api::errors::ErrorKind::RateLimitError,
                    "slow down",
                    opencode_api::errors::ApiErrorOptions {
                        retry_after_ms: Some(1500),
                        ..Default::default()
                    },
                ),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &limited,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let last = &frames.last().unwrap().1;
    assert_eq!(last["type"], "error");
    assert_eq!(last["error"]["type"], "rate_limit_error");
    assert_eq!(last["retry_after_ms"], 1500);
}

#[tokio::test]
async fn lazy_head_open_conditions_and_active_streams() {
    let error_event = CompletionEvent::Error {
        error: ApiError::unavailable("not connected"),
        usage: None,
        cost: None,
    };

    // A leading withheld text delta does not open the writer; following error is HTTP.
    let first = error_event.clone();
    let withheld = boot(Arc::new(move |_| {
        vec![
            CompletionEvent::TextDelta {
                text: " wor".to_string(),
                ordinal: 0,
            },
            first.clone(),
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &withheld,
        "/v1/messages",
        &message_payload(json!({ "stream": true, "stop_sequences": [" world"] })),
        &[],
    )
    .await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // Tool calls alone do not open the writer; a following error stays HTTP.
    let second = error_event.clone();
    let tool_then_error = boot(Arc::new(move |_| {
        vec![
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "t".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{}".to_string(),
                }],
            },
            second.clone(),
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &tool_then_error,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // Usage alone does not open the writer either.
    let third = error_event.clone();
    let usage_then_error = boot(Arc::new(move |_| {
        vec![
            CompletionEvent::Usage {
                usage: usage(1, 1, 0, 0, 0),
            },
            third.clone(),
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &usage_then_error,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // End(error) with no prior frame opens at the error frame: HTTP 200 SSE error.
    let end_error = boot(Arc::new(|_| {
        vec![CompletionEvent::End {
            finish_reason: FinishReason::Error,
            usage: usage(1, 1, 0, 0, 0),
            message_id: "m".to_string(),
            raw_finish: None,
            cost: None,
        }]
    }))
    .await;
    let (status, headers, text) = post_json(
        &end_error,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("text/event-stream"));
    let frames = sse_frames(&text);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0.as_deref(), Some("error"));
    let payload: Value = serde_json::from_str(&frames[0].1).unwrap();
    assert_eq!(payload["error"]["type"], "api_error");

    // End(stop) followed by an error event before any frame opens stays HTTP too:
    // the terminal `end` does not open the writer by itself.
    let end_then_error = boot(Arc::new(move |_| {
        let fourth = CompletionEvent::Error {
            error: ApiError::unavailable("not connected"),
            usage: None,
            cost: None,
        };
        vec![
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(1, 1, 0, 0, 0),
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
            fourth,
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &end_then_error,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // An empty event list still sends the terminal frames.
    let empty = boot(Arc::new(|_| Vec::new())).await;
    let (status, _headers, text) = post_json(
        &empty,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    assert_eq!(
        frames
            .iter()
            .map(|(event, _)| event.clone().unwrap())
            .collect::<Vec<_>>(),
        vec!["message_delta", "message_stop"]
    );
    for h in [
        &withheld,
        &tool_then_error,
        &usage_then_error,
        &end_error,
        &end_then_error,
        &empty,
    ] {
        assert_eq!(
            h.ctx
                .metrics
                .active_streams
                .get(&[("surface", "anthropic.messages")]),
            0.0
        );
    }
}

#[tokio::test]
async fn validation_messages_and_params_match_zod() {
    let h = boot(Arc::new(default_script)).await;
    let base =
        json!({ "model": "m", "max_tokens": 1, "messages": [{ "role": "user", "content": "hi" }] });
    let mutate = |patch: Value, apply: fn(&mut Value)| {
        let mut body = base.clone();
        for (key, value) in patch.as_object().unwrap() {
            body[key] = value.clone();
        }
        apply(&mut body);
        body
    };
    let cases: Vec<(Value, &str, &str)> = vec![
        (mutate(json!({}), |b| b["messages"] = json!([])), "messages", "Invalid request body: `messages` — Too small: expected array to have >=1 items"),
        (mutate(json!({ "model": "" }), |_| {}), "model", "Invalid request body: `model` — Too small: expected string to have >=1 characters"),
        (mutate(json!({ "model": null }), |_| {}), "model", "Invalid request body: `model` — Invalid input: expected string, received null"),
        (mutate(json!({ "messages": "hi" }), |_| {}), "messages", "Invalid request body: `messages` — Invalid input: expected array, received string"),
        (mutate(json!({ "messages": [null] }), |_| {}), "messages.0", "Invalid request body: `messages.0` — Invalid input: expected object, received null"),
        (mutate(json!({ "messages": [{ "content": "hi" }] }), |_| {}), "messages.0.role", "Invalid request body: `messages.0.role` — Invalid option: expected one of \"user\"|\"assistant\""),
        (mutate(json!({ "messages": [{ "role": "user" }] }), |_| {}), "messages.0.content", "Invalid request body: `messages.0.content` — Invalid input"),
        (mutate(json!({ "messages": [{ "role": "user", "content": [{ "type": "text", "text": 5 }] }] }), |_| {}), "messages.0.content", "Invalid request body: `messages.0.content` — Invalid input"),
        (mutate(json!({ "messages": [{ "role": "user", "content": [{ "type": "image", "source": { "type": "base64" } }] }] }), |_| {}), "messages.0.content", "Invalid request body: `messages.0.content` — Invalid input"),
        (mutate(json!({ "max_tokens": 0 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Too small: expected number to be >=1"),
        (mutate(json!({ "max_tokens": 1.5 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Invalid input: expected int, received number"),
        (mutate(json!({ "max_tokens": "1" }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Invalid input: expected number, received string"),
        (mutate(json!({ "temperature": 2 }), |_| {}), "temperature", "Invalid request body: `temperature` — Too big: expected number to be <=1"),
        (mutate(json!({ "temperature": -0.1 }), |_| {}), "temperature", "Invalid request body: `temperature` — Too small: expected number to be >=0"),
        (mutate(json!({ "top_p": 1.1 }), |_| {}), "top_p", "Invalid request body: `top_p` — Too big: expected number to be <=1"),
        (mutate(json!({ "top_k": "5" }), |_| {}), "top_k", "Invalid request body: `top_k` — Invalid input: expected number, received string"),
        (mutate(json!({ "stream": "yes" }), |_| {}), "stream", "Invalid request body: `stream` — Invalid input: expected boolean, received string"),
        (mutate(json!({ "stop_sequences": "END" }), |_| {}), "stop_sequences", "Invalid request body: `stop_sequences` — Invalid input: expected array, received string"),
        (mutate(json!({ "stop_sequences": [5] }), |_| {}), "stop_sequences.0", "Invalid request body: `stop_sequences.0` — Invalid input: expected string, received number"),
        (mutate(json!({ "system": 5 }), |_| {}), "system", "Invalid request body: `system` — Invalid input"),
        (mutate(json!({ "system": [{ "type": "text", "text": 5 }] }), |_| {}), "system", "Invalid request body: `system` — Invalid input"),
        (mutate(json!({ "metadata": { "user_id": 5 } }), |_| {}), "metadata.user_id", "Invalid request body: `metadata.user_id` — Invalid input: expected string, received number"),
        (mutate(json!({ "metadata": { "user_id": null } }), |_| {}), "metadata.user_id", "Invalid request body: `metadata.user_id` — Invalid input: expected string, received null"),
        (mutate(json!({ "tools": [{ "name": "a" }] }), |_| {}), "tools.0.input_schema", "Invalid request body: `tools.0.input_schema` — Invalid input: expected record, received undefined"),
        (mutate(json!({ "tools": [{ "name": "a", "input_schema": [] }] }), |_| {}), "tools.0.input_schema", "Invalid request body: `tools.0.input_schema` — Invalid input: expected record, received array"),
        (mutate(json!({ "tools": [{ "name": "a", "input_schema": {}, "description": null }] }), |_| {}), "tools.0.description", "Invalid request body: `tools.0.description` — Invalid input: expected string, received null"),
        (mutate(json!({ "tools": [{ "name": "", "input_schema": {} }] }), |_| {}), "tools.0.name", "Invalid request body: `tools.0.name` — Too small: expected string to have >=1 characters"),
        (mutate(json!({ "tool_choice": { "type": "bogus" } }), |_| {}), "tool_choice.type", "Invalid request body: `tool_choice.type` — Invalid discriminator value. Expected 'auto' | 'any' | 'none' | 'tool'"),
        (mutate(json!({ "tool_choice": {} }), |_| {}), "tool_choice.type", "Invalid request body: `tool_choice.type` — Invalid discriminator value. Expected 'auto' | 'any' | 'none' | 'tool'"),
        (mutate(json!({ "tool_choice": { "type": "tool" } }), |_| {}), "tool_choice.name", "Invalid request body: `tool_choice.name` — Invalid input: expected string, received undefined"),
        (mutate(json!({ "tool_choice": { "type": "tool", "name": "" } }), |_| {}), "tool_choice.name", "Invalid request body: `tool_choice.name` — Too small: expected string to have >=1 characters"),
        (mutate(json!({ "tool_choice": { "type": "auto", "disable_parallel_tool_use": null } }), |_| {}), "tool_choice.disable_parallel_tool_use", "Invalid request body: `tool_choice.disable_parallel_tool_use` — Invalid input: expected boolean, received null"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": 0 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Too small: expected number to be >=1"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": 0.5 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Invalid input: expected int, received number"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": null } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Invalid input: expected number, received null"),
        (mutate(json!({ "thinking": { "type": "enabled", "effort": null } }), |_| {}), "thinking.effort", "Invalid request body: `thinking.effort` — Invalid input: expected string, received null"),
        (mutate(json!({ "thinking": { "type": "bogus" } }), |_| {}), "thinking.type", "Invalid request body: `thinking.type` — Invalid option: expected one of \"enabled\"|\"disabled\"|\"adaptive\""),
        (mutate(json!({ "output_config": { "effort": null } }), |_| {}), "output_config.effort", "Invalid request body: `output_config.effort` — Invalid input: expected string, received null"),
        (mutate(json!({ "output_config": { "format": { "type": "bogus" } } }), |_| {}), "output_config.format.type", "Invalid request body: `output_config.format.type` — Invalid option: expected one of \"text\"|\"json_object\"|\"json_schema\""),
        (mutate(json!({ "output_config": { "format": { "type": "json_schema", "schema": "x" } } }), |_| {}), "output_config.format.schema", "Invalid request body: `output_config.format.schema` — Invalid input: expected record, received string"),
        (mutate(json!({ "mcp_servers": {} }), |_| {}), "mcp_servers", "Invalid request body: `mcp_servers` — Invalid input: expected array, received object"),
        (mutate(json!({ "max_tokens": 9_007_199_254_740_992u64 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Too big: expected int to be <=9007199254740991"),
        (mutate(json!({ "max_tokens": 1e30_f64 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Too big: expected int to be <=9007199254740991"),
        (mutate(json!({ "max_tokens": -9_007_199_254_740_992i64 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Too small: expected int to be >=-9007199254740991"),
        (mutate(json!({ "max_tokens": -1e30_f64 }), |_| {}), "max_tokens", "Invalid request body: `max_tokens` — Too small: expected int to be >=-9007199254740991"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": 9_007_199_254_740_992u64 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Too big: expected int to be <=9007199254740991"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": 1e30_f64 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Too big: expected int to be <=9007199254740991"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": -9_007_199_254_740_992i64 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Too small: expected int to be >=-9007199254740991"),
        (mutate(json!({ "thinking": { "type": "enabled", "budget_tokens": -1e30_f64 } }), |_| {}), "thinking.budget_tokens", "Invalid request body: `thinking.budget_tokens` — Too small: expected int to be >=-9007199254740991"),
    ];
    for (body, param, message) in cases {
        let error = parse_anthropic_messages_body(Some(body.clone())).unwrap_err();
        assert_eq!(error.status, 400, "{body}");
        assert_eq!(error.code, "invalid_request", "{body}");
        assert_eq!(error.param.as_deref(), Some(param), "{body}");
        assert_eq!(error.message, message, "{body}");
    }

    // Root non-object bodies.
    for (body, actual) in [
        (None, "undefined"),
        (Some(Value::Null), "null"),
        (Some(json!("hi")), "string"),
        (Some(json!([])), "array"),
    ] {
        let error = parse_anthropic_messages_body(body).unwrap_err();
        assert_eq!(error.status, 400);
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.param.as_deref(), Some("request body"));
        assert_eq!(
            error.message,
            format!("Invalid request body — Invalid input: expected object, received {actual}")
        );
    }

    // count_tokens makes max_tokens optional but still validates it when present.
    assert!(parse_anthropic_count_tokens_body(Some(json!({
        "model": "m",
        "messages": [{ "role": "user", "content": "hi" }]
    })))
    .is_ok());
    let error = parse_anthropic_count_tokens_body(Some(json!({
        "model": "m",
        "max_tokens": 0,
        "messages": [{ "role": "user", "content": "hi" }]
    })))
    .unwrap_err();
    assert_eq!(error.param.as_deref(), Some("max_tokens"));
    assert_eq!(
        error.message,
        "Invalid request body: `max_tokens` — Too small: expected number to be >=1"
    );

    // Optional top-level nulls are stripped; unknown fields are ignored.
    let parsed = parse_anthropic_messages_body(Some(json!({
        "model": "m",
        "max_tokens": 1,
        "messages": [{ "role": "user", "content": "hi" }],
        "system": null,
        "tools": null,
        "tool_choice": null,
        "thinking": null,
        "metadata": null,
        "stop_sequences": null,
        "temperature": null,
        "unknown_field": { "x": 1 },
        "top_k": 40,
        "container": [1, 2],
        "mcp_servers": [1, "x", null]
    })))
    .expect("valid");
    assert!(parsed.get("system").is_none());
    assert!(parsed.get("temperature").is_none());
    assert_eq!(parsed["top_k"], 40);
    assert!(parse_anthropic_messages_body(Some(message_payload(json!({
        "max_tokens": 9_007_199_254_740_991u64
    }))))
    .is_ok());
    assert!(parse_anthropic_messages_body(Some(message_payload(json!({
        "thinking": { "type": "enabled", "budget_tokens": 9_007_199_254_740_991u64 }
    }))))
    .is_ok());
    let _ = h;
}

#[tokio::test]
async fn integer_safe_range_validation_blocks_completion() {
    let h = boot(Arc::new(default_script)).await;
    let cases: Vec<(Value, &str, &str)> = vec![
        (
            message_payload(json!({ "max_tokens": 9_007_199_254_740_992u64 })),
            "max_tokens",
            "Too big: expected int to be <=9007199254740991",
        ),
        (
            message_payload(json!({ "max_tokens": 1e30_f64 })),
            "max_tokens",
            "Too big: expected int to be <=9007199254740991",
        ),
        (
            message_payload(json!({ "max_tokens": -9_007_199_254_740_992i64 })),
            "max_tokens",
            "Too small: expected int to be >=-9007199254740991",
        ),
        (
            message_payload(
                json!({ "thinking": { "type": "enabled", "budget_tokens": 9_007_199_254_740_992u64 } }),
            ),
            "thinking.budget_tokens",
            "Too big: expected int to be <=9007199254740991",
        ),
        (
            message_payload(
                json!({ "thinking": { "type": "enabled", "budget_tokens": 1e30_f64 } }),
            ),
            "thinking.budget_tokens",
            "Too big: expected int to be <=9007199254740991",
        ),
        (
            message_payload(
                json!({ "thinking": { "type": "enabled", "budget_tokens": -9_007_199_254_740_992i64 } }),
            ),
            "thinking.budget_tokens",
            "Too small: expected int to be >=-9007199254740991",
        ),
        (
            message_payload(
                json!({ "thinking": { "type": "enabled", "budget_tokens": -1e30_f64 } }),
            ),
            "thinking.budget_tokens",
            "Too small: expected int to be >=-9007199254740991",
        ),
    ];
    for (payload, param, detail) in cases {
        let (status, body, _) = post(&h, "/v1/messages", &payload).await;
        assert_eq!(status, 400, "{payload}");
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(
            body["error"]["message"],
            format!("Invalid request body: `{param}` — {detail}"),
            "{payload}"
        );
        assert!(h.runs.lock().unwrap().is_empty(), "{payload}");
    }

    // The largest safe integer is accepted and forwarded, not dropped.
    let boundary = message_payload(json!({ "max_tokens": 9_007_199_254_740_991u64 }));
    let (status, body, _) = post(&h, "/v1/messages", &boundary).await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["unapplied"], json!(["max_tokens"]));
    let runs = h.runs.lock().unwrap().clone();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].max_tokens, Some(9_007_199_254_740_991u64));
}

#[tokio::test]
async fn body_framing_and_error_envelope_selection() {
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_BODY_BYTES", "1024")],
        default_models(),
        false,
    )
    .await;
    let valid = serde_json::to_vec(&message_payload(json!({}))).unwrap();

    // Missing content-type with a body is an unsupported media type.
    let (status, _headers, text) = post_raw(&h, "/v1/messages", &valid, None).await;
    assert_eq!(status, 415);
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "The request could not be processed."
    );
    assert!(body["error"].get("code").is_none());

    // text/plain parses as a string, not an object.
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) = post_raw(&h, path, &valid, Some("text/plain")).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert_eq!(
            body["error"]["message"],
            "Invalid request body — Invalid input: expected object, received string"
        );
    }

    // application/json empty and malformed.
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) = post_raw(&h, path, b"", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(
            body["error"]["message"],
            "The request could not be processed."
        );
        let (status, _headers, text) = post_raw(&h, path, b"{", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(
            body["error"]["message"],
            "The request could not be processed."
        );
    }

    // Unsupported content types are 415.
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) = post_raw(&h, path, b"", Some("text/html")).await;
        assert_eq!(status, 415, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
    }

    // Oversized JSON is 413.
    let oversized = serde_json::to_vec(&message_payload(json!({
        "messages": [{ "role": "user", "content": "x".repeat(2_000) }]
    })))
    .unwrap();
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) =
            post_raw(&h, path, &oversized, Some("application/json")).await;
        assert_eq!(status, 413, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(
            body["error"]["message"],
            "The request could not be processed."
        );
    }

    // Missing content type with no body is an absent body (undefined).
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) = post_raw(&h, path, b"", None).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(
            body["error"]["message"],
            "Invalid request body — Invalid input: expected object, received undefined"
        );
    }

    // Explicit JSON null is distinct from an absent body.
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let (status, _headers, text) = post_raw(&h, path, b"null", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["type"], "error");
        assert_eq!(
            body["error"]["message"],
            "Invalid request body — Invalid input: expected object, received null"
        );
    }

    // Parameterised/case-insensitive content type and BOM are accepted.
    let (status, _headers, _text) = post_raw(
        &h,
        "/v1/messages",
        &valid,
        Some("Application/JSON; charset=utf-8"),
    )
    .await;
    assert_eq!(status, 200);
    let mut bom = vec![0xEF, 0xBB, 0xBF];
    bom.extend_from_slice(&valid);
    let (status, _headers, _text) =
        post_raw(&h, "/v1/messages", &bom, Some("application/json")).await;
    assert_eq!(status, 200);

    // OpenAI routes keep the OpenAI envelope; Anthropic routes use the Anthropic one.
    let (status, _headers, openai_text) =
        post_raw(&h, "/v1/chat/completions", b"", Some("application/json")).await;
    assert_eq!(status, 400);
    let openai: Value = serde_json::from_str(&openai_text).unwrap();
    assert!(openai.get("type").is_none());
    assert_eq!(openai["error"]["code"], "FST_ERR_CTP_EMPTY_JSON_BODY");
    let (status, _headers, anthropic_text) =
        post_raw(&h, "/v1/messages", b"", Some("application/json")).await;
    assert_eq!(status, 400);
    let anthropic: Value = serde_json::from_str(&anthropic_text).unwrap();
    assert_eq!(anthropic["type"], "error");
    assert!(anthropic["error"].get("code").is_none());
    assert!(anthropic["error"].get("param").is_none());

    // Required max_tokens is enforced only on /v1/messages.
    let (status, body, _) = post(
        &h,
        "/v1/messages",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "Invalid request body: `max_tokens` — Invalid input: expected number, received undefined"
    );
    let (status, _body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(status, 200);

    // Nested nulls are rejected, top-level nulls are unset.
    let (status, body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({ "thinking": { "type": "enabled", "budget_tokens": null } })),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "Invalid request body: `thinking.budget_tokens` — Invalid input: expected number, received null"
    );
    let (status, _body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({
            "system": null,
            "tools": null,
            "tool_choice": null,
            "thinking": null,
            "metadata": null,
            "stop_sequences": null,
            "temperature": null
        })),
    )
    .await;
    assert_eq!(status, 200);

    // Unknown model resolves before streaming and returns Anthropic 404.
    let runs_before = h.runs.lock().unwrap().len();
    let (status, body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({ "model": "opencode/missing", "stream": true })),
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "not_found_error");
    assert_eq!(h.runs.lock().unwrap().len(), runs_before);
}

#[tokio::test]
async fn count_tokens_estimates_mixed_text_media_and_never_runs_completion() {
    let h = boot(Arc::new(default_script)).await;
    let count = |messages: Value| {
        let h = &h;
        async move {
            let (status, body, _) = post(
                h,
                "/v1/messages/count_tokens",
                &json!({ "model": MODEL, "messages": messages }),
            )
            .await;
            assert_eq!(status, 200);
            body
        }
    };
    let body = count(json!([{ "role": "user", "content": "hi" }])).await;
    assert_eq!(body["input_tokens"], 5);
    assert_eq!(
        body["x_opencode"],
        json!({ "estimated": true, "method": "mixed" })
    );
    // Pure ASCII: 8 characters -> 2 tokens + 4 per-message overhead.
    let body = count(json!([{ "role": "user", "content": "abcdefgh" }])).await;
    assert_eq!(body["input_tokens"], 6);
    // Pure CJK: one token per character + overhead.
    let body = count(json!([{ "role": "user", "content": "你好世界" }])).await;
    assert_eq!(body["input_tokens"], 8);
    // Mixed: 2 CJK + ceil(4/4) Latin + overhead.
    let body = count(json!([{ "role": "user", "content": "你好abcd" }])).await;
    assert_eq!(body["input_tokens"], 7);
    // System prompt and a declared tool add prompt text; disabling tools removes it.
    let plain = {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({ "model": MODEL, "messages": [{ "role": "user", "content": "hi" }] }),
        )
        .await;
        assert_eq!(status, 200);
        body["input_tokens"].as_u64().unwrap()
    };
    let with_tools = {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({
                "model": MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{ "name": "noop", "description": "Do nothing", "input_schema": { "type": "object", "properties": {} } }]
            }),
        )
        .await;
        assert_eq!(status, 200);
        body["input_tokens"].as_u64().unwrap()
    };
    assert!(with_tools > plain);
    let disabled = {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({
                "model": MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{ "name": "noop", "description": "Do nothing", "input_schema": { "type": "object", "properties": {} } }],
                "tool_choice": { "type": "none" }
            }),
        )
        .await;
        assert_eq!(status, 200);
        body["input_tokens"].as_u64().unwrap()
    };
    assert_eq!(disabled, plain);
    let parallel = {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({
                "model": MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{ "name": "noop", "description": "Do nothing", "input_schema": { "type": "object", "properties": {} } }],
                "tool_choice": { "type": "auto" }
            }),
        )
        .await;
        assert_eq!(status, 200);
        body["input_tokens"].as_u64().unwrap()
    };
    let serial = {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({
                "model": MODEL,
                "messages": [{ "role": "user", "content": "hi" }],
                "tools": [{ "name": "noop", "description": "Do nothing", "input_schema": { "type": "object", "properties": {} } }],
                "tool_choice": { "type": "auto", "disable_parallel_tool_use": true }
            }),
        )
        .await;
        assert_eq!(status, 200);
        body["input_tokens"].as_u64().unwrap()
    };
    assert!(serial > parallel);

    // Inline media: 150000 decoded bytes -> 200 tokens, breakdown reported.
    let large = base64_encode_bytes(&vec![7u8; 150_000]);
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{
                "role": "user",
                "content": [
                    { "type": "text", "text": "Describe this" },
                    { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": large } }
                ]
            }]
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["method"], "mixed+media");
    assert_eq!(body["x_opencode"]["breakdown"]["image"], 200);
    assert_eq!(body["x_opencode"]["breakdown"]["media"], 200);
    assert_eq!(
        body["x_opencode"]["breakdown"]["total"],
        body["input_tokens"]
    );
    assert!(body["input_tokens"].as_u64().unwrap() >= 200);
    assert_eq!(
        body["x_opencode"]["breakdown"]["prompt"].as_u64().unwrap()
            + body["x_opencode"]["breakdown"]["media"].as_u64().unwrap(),
        body["input_tokens"].as_u64().unwrap()
    );

    // Data-URI spelling costs approximately the same media tokens.
    let data_uri = format!("data:image/png;base64,{large}");
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{
                "role": "user",
                "content": [
                    { "type": "text", "text": "Describe this" },
                    { "type": "image", "source": { "type": "url", "url": data_uri } }
                ]
            }]
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["method"], "mixed+media");
    assert_eq!(body["x_opencode"]["breakdown"]["image"], 200);
    assert!(body["input_tokens"].as_u64().unwrap() >= 200);

    // No completion call was ever made by count_tokens.
    assert!(h.runs.lock().unwrap().is_empty());
    assert_eq!(h.produced.load(Ordering::SeqCst), 0);
}

fn base64_encode_bytes(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[tokio::test]
async fn count_tokens_unapplied_breakdown_budget_and_tool_choice_errors() {
    let h = boot(Arc::new(default_script)).await;

    // Same unapplied list as /v1/messages for the same body.
    let (status, counted, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "max_tokens": 64,
            "messages": [{ "role": "user", "content": "hi" }],
            "temperature": 0.4,
            "top_p": 0.9,
            "service_tier": "standard_only"
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        counted["x_opencode"]["unapplied"],
        json!(["temperature", "top_p", "max_tokens", "service_tier"])
    );
    let (status, answered, _) = post(
        &h,
        "/v1/messages",
        &json!({
            "model": MODEL,
            "max_tokens": 64,
            "messages": [{ "role": "user", "content": "hi" }],
            "temperature": 0.4,
            "top_p": 0.9,
            "service_tier": "standard_only"
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        counted["x_opencode"]["unapplied"],
        answered["x_opencode"]["unapplied"]
    );

    // Unknown model still resolves (404) even though nothing executes.
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({ "model": "not-a-model", "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "not_found_error");

    // Tool-choice cross-field errors propagate from the shared prompt estimate.
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": "hi" }],
            "tool_choice": { "type": "any" }
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "`tool_choice` requires a tool call, but the request declared no `tools`."
    );
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": "hi" }],
            "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }],
            "tool_choice": { "type": "tool", "name": "undeclared" }
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        body["error"]["message"],
        "`tool_choice` names unknown tool 'undeclared'."
    );
    let (status, _body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": "hi" }],
            "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }],
            "tool_choice": { "type": "none" }
        }),
    )
    .await;
    assert_eq!(status, 200);

    // Media count budget mirrors maxAttachments: the second block keeps only its
    // placeholder and records an omission with reason=count.
    let capped = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_ATTACHMENTS", "1")],
        default_models(),
        false,
    )
    .await;
    let large = base64_encode_bytes(&vec![7u8; 300_000]);
    let image = json!({ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": large } });
    let text = json!({ "type": "text", "text": "Compare" });
    let (status, single, _) = post(
        &capped,
        "/v1/messages/count_tokens",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": [text.clone(), image.clone()] }] }),
    )
    .await;
    assert_eq!(status, 200);
    let (status, double, _) = post(
        &capped,
        "/v1/messages/count_tokens",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": [text, image.clone(), image] }] }),
    )
    .await;
    assert_eq!(status, 200);
    // The omitted second image is charged only as conversation text: its
    // placeholder delta is `estimateConversationTokens` over the placeholder.
    let delta = double["input_tokens"].as_u64().unwrap() - single["input_tokens"].as_u64().unwrap();
    assert_eq!(
        delta, 5,
        "placeholder [image: image/png] is 1 token + 4 overhead"
    );
    assert!(
        capped
            .ctx
            .metrics
            .attachment_omissions
            .get(&[("reason", "count")])
            >= 1.0
    );

    // count_tokens validates admitted inline payloads like /v1/messages.
    for data in ["", "!!!", "AAAAA"] {
        let (status, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({
                "model": MODEL,
                "messages": [{ "role": "user", "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": data } }] }]
            }),
        )
        .await;
        assert_eq!(status, 400, "{data:?}");
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "invalid_request_error");
    }
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": [{ "type": "image", "source": { "type": "url", "url": "data:image/png;base64," } }] }]
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["type"], "invalid_request_error");

    // An oversized encoded payload is rejected against maxAttachmentBytes.
    let small = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_ATTACHMENT_BYTES", "64")],
        default_models(),
        false,
    )
    .await;
    let (status, body, _) = post(
        &small,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": "A".repeat(200) } }] }]
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("larger than"));
}

#[tokio::test]
async fn count_tokens_media_estimate_counts_utf16_units_and_js_whitespace() {
    let estimate = |data: &str| {
        let body = parse_anthropic_count_tokens_body(Some(json!({
            "model": MODEL,
            "messages": [{
                "role": "user",
                "content": [{
                    "type": "image",
                    "source": { "type": "base64", "media_type": "image/png", "data": data }
                }]
            }]
        })))
        .expect("parsed");
        estimate_media_token_breakdown(
            &body,
            create_media_budget(MediaBudgetLimits::new(16, 8_388_608)),
        )
    };
    // 4000 UTF-16 units -> 3000 decoded bytes -> 4 tokens at 750 bytes/token.
    assert_eq!(estimate(&"é".repeat(4000)).breakdown.image, 4);
    // Astral characters are two UTF-16 units each.
    assert_eq!(estimate(&"😀".repeat(2000)).breakdown.image, 4);
    // NEL is not JavaScript whitespace, so it stays in the payload length.
    assert_eq!(estimate(&"\u{0085}".repeat(750)).breakdown.image, 1);
    // BOM is JavaScript whitespace and is stripped.
    assert_eq!(estimate(&"\u{FEFF}".repeat(750)).breakdown.image, 0);
    // NBSP, tabs and newlines are stripped before counting.
    assert_eq!(
        estimate(&format!("{}\u{00A0}{}", "A".repeat(1000), "A".repeat(0)))
            .breakdown
            .image,
        1
    );
    assert_eq!(
        estimate(&format!("{}\t\n {}", "A".repeat(500), "A".repeat(500)))
            .breakdown
            .image,
        1
    );
}

#[tokio::test]
async fn count_tokens_media_estimate_ordering_and_unit() {
    // Top-level media is admitted before tool_result media under one slot.
    let body = parse_anthropic_count_tokens_body(Some(json!({
        "model": MODEL,
        "messages": [
            { "role": "user", "content": "Look it up" },
            { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {} }] },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_1",
                        "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": base64_encode_bytes(&vec![2u8; 300_000]) } }]
                    },
                    { "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": base64_encode_bytes(&vec![1u8; 150_000]) } }
                ]
            }
        ]
    })))
    .expect("parsed");
    let single = estimate_media_token_breakdown(
        &body,
        create_media_budget(MediaBudgetLimits::new(1, 8_388_608)),
    );
    assert_eq!(single.items, 1);
    assert_eq!(single.tokens, 200);
    assert_eq!(single.breakdown.image, 200);
    assert_eq!(single.breakdown.total, 200);
    let both = estimate_media_token_breakdown(
        &body,
        create_media_budget(MediaBudgetLimits::new(2, 8_388_608)),
    );
    assert_eq!(both.items, 2);
    assert_eq!(both.tokens, 600);
    assert_eq!(both.breakdown.image, 600);
    assert_eq!(both.breakdown.total, 600);

    // Inline-text documents are text, not media items.
    let body = parse_anthropic_count_tokens_body(Some(json!({
        "model": MODEL,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "document", "title": "Report", "context": "Q3", "source": { "type": "text", "media_type": "text/plain", "data": "Line one\nLine two" } },
                { "type": "document", "source": { "type": "content", "content": [{ "type": "text", "text": "A" }, { "type": "text", "text": "B" }] } }
            ]
        }]
    })))
    .expect("parsed");
    let estimate = estimate_media_token_breakdown(
        &body,
        create_media_budget(MediaBudgetLimits::new(16, 8_388_608)),
    );
    assert_eq!(estimate.items, 0);
    assert_eq!(estimate.tokens, 0);
    assert_eq!(estimate.breakdown.total, 0);

    // Structured and plain inline content count identically on the endpoint.
    let h = boot(Arc::new(default_script)).await;
    let count = |content_source: Value| {
        let h = &h;
        async move {
            let (status, body, _) = post(
                h,
                "/v1/messages/count_tokens",
                &json!({
                    "model": MODEL,
                    "messages": [{
                        "role": "user",
                        "content": [
                            { "type": "text", "text": "Read the report" },
                            { "type": "document", "title": "Report", "context": "Q3", "source": content_source }
                        ]
                    }]
                }),
            )
            .await;
            assert_eq!(status, 200);
            body["input_tokens"].as_u64().unwrap()
        }
    };
    let structured = count(json!({
        "type": "content",
        "content": [{ "type": "text", "text": "Line one" }, { "type": "text", "text": "Line two" }]
    }))
    .await;
    let plain = count(json!({
        "type": "text",
        "media_type": "text/plain",
        "data": "Line one\nLine two"
    }))
    .await;
    assert_eq!(structured, plain);

    // A json_schema response format is charged through the prompt preamble.
    let plain_count = {
        let (_, body, _) = post(
            &h,
            "/v1/messages/count_tokens",
            &json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Emit the record." }] }),
        )
        .await;
        body["input_tokens"].as_u64().unwrap()
    };
    let properties: serde_json::Map<String, Value> = (0..200)
        .map(|i| {
            (
                format!("field_{i}"),
                json!({ "type": "string", "description": format!("Description for field number {i} that the model must respect when it fills the record.") }),
            )
        })
        .collect();
    let required: Vec<String> = properties.keys().cloned().collect();
    let schema = json!({ "type": "object", "properties": properties, "required": required });
    let (status, body, _) = post(
        &h,
        "/v1/messages/count_tokens",
        &json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": "Emit the record." }],
            "output_config": { "format": { "type": "json_schema", "schema": schema } }
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert!(body["input_tokens"].as_u64().unwrap() > plain_count + 500);
}

#[tokio::test]
async fn streamed_usage_reports_totals_in_message_delta_and_counts_reasoning() {
    let h = boot(Arc::new(|_| {
        let turn = usage(10, 3, 5, 2, 1);
        vec![
            CompletionEvent::Start {
                session_id: "s".to_string(),
                message_id: "m".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: None,
                agent: Some("build".to_string()),
                reused_session: false,
                reasoning_enabled: true,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::TextDelta {
                text: "Answer.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Usage { usage: turn },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: turn,
                message_id: "m".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _headers, text) = post_json(
        &h,
        "/v1/messages",
        &message_payload(json!({ "stream": true })),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let message_delta = frames
        .iter()
        .find(|(_, json)| json["type"] == "message_delta")
        .unwrap();
    assert_eq!(
        message_delta.1["usage"],
        json!({
            "output_tokens": 8,
            "input_tokens": 10,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 1,
        })
    );
    let start = frames
        .iter()
        .find(|(_, json)| json["type"] == "message_start")
        .unwrap();
    assert_eq!(
        start.1["message"]["usage"],
        json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        })
    );
    let (status, buffered, _) = post(&h, "/v1/messages", &message_payload(json!({}))).await;
    assert_eq!(status, 200);
    assert_eq!(buffered["usage"]["output_tokens"], 8);
    assert_eq!(buffered["usage"]["input_tokens"], 10);
    assert_eq!(buffered["usage"]["cache_read_input_tokens"], 2);
    assert_eq!(buffered["usage"]["cache_creation_input_tokens"], 1);
}

#[tokio::test]
async fn complex_mixed_turn_matches_oracle_on_both_paths() {
    let events = |_: &InternalRequest| {
        let turn = usage(10, 3, 4, 2, 1);
        vec![
            CompletionEvent::Start {
                session_id: "ses_x".to_string(),
                message_id: "msg_upstream".to_string(),
                model: CANONICAL_MODEL.to_string(),
                variant: Some("high".to_string()),
                agent: Some("build".to_string()),
                reused_session: true,
                reasoning_enabled: true,
                note: Some("why".to_string()),
                fallback_from: Some("opencode/other".to_string()),
                fallback_attempts: Some(2),
            },
            CompletionEvent::ReasoningDelta {
                text: "think ".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "think more".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::TextDelta {
                text: "hello E".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "ND tail".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "t1".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{\"b\":2,\"a\":1.0,\"1\":\"x\"}".to_string(),
                }],
            },
            CompletionEvent::Usage { usage: turn },
            CompletionEvent::End {
                finish_reason: FinishReason::Cancelled,
                usage: turn,
                message_id: "msg_upstream".to_string(),
                raw_finish: None,
                cost: Some(0.25),
            },
        ]
    };
    let h = boot(Arc::new(move |request| events(request))).await;
    let payload = |stream: bool| {
        message_payload(json!({
            "stream": stream,
            "stop_sequences": ["END"],
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": [{ "name": "lookup", "input_schema": { "type": "object" } }],
            "temperature": 0.5
        }))
    };

    let (status, body, _) = post(&h, "/v1/messages", &payload(false)).await;
    assert_eq!(status, 200);
    let content = body["content"].as_array().expect("content");
    assert_eq!(content.len(), 3);
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["thinking"], "think more");
    assert_eq!(
        decoded_base64(content[0]["signature"].as_str().unwrap()),
        format!("opencode-api:{}", body["id"].as_str().unwrap())
    );
    assert_eq!(content[1], json!({ "type": "text", "text": "hello " }));
    assert_eq!(content[2]["type"], "tool_use");
    assert_eq!(content[2]["id"], "t1");
    assert_eq!(content[2]["name"], "lookup");
    assert_eq!(content[2]["input"]["1"], "x");
    assert_eq!(content[2]["input"]["b"], 2);
    assert_eq!(content[2]["input"]["a"].as_f64(), Some(1.0));
    assert_eq!(body["stop_reason"], "stop_sequence");
    assert_eq!(body["stop_sequence"], "END");
    assert_eq!(
        body["usage"],
        json!({
            "input_tokens": 10,
            "output_tokens": 7,
            "cache_creation_input_tokens": 1,
            "cache_read_input_tokens": 2,
        })
    );
    assert_eq!(
        body["x_opencode"],
        json!({
            "session_id": "ses_x",
            "agent": "build",
            "variant": "high",
            "reused_session": true,
            "native_tool_calls": 0,
            "fallback_from": "opencode/other",
            "fallback_attempts": 2,
            "interrupted": true,
            "reasoning": { "requested": true, "enabled": true, "effort": "high", "note": "why" },
            "stop": ["END"],
            "unapplied": ["temperature", "max_tokens"],
            "cost": 0.25,
        })
    );

    let (status, _headers, text) = post_json(&h, "/v1/messages", &payload(true), &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let frames: Vec<&Value> = frames.iter().map(|(_, json)| json).collect();
    let thinking: Vec<&str> = frames
        .iter()
        .filter(|json| json["delta"]["type"] == "thinking_delta")
        .map(|json| json["delta"]["thinking"].as_str().unwrap())
        .collect();
    assert_eq!(thinking, vec!["think ", "more"]);
    let message_delta = frames
        .iter()
        .find(|json| json["type"] == "message_delta")
        .unwrap();
    assert_eq!(message_delta["delta"]["stop_reason"], "stop_sequence");
    assert_eq!(message_delta["delta"]["stop_sequence"], "END");
    assert_eq!(message_delta["usage"]["output_tokens"], 7);
    assert_eq!(
        message_delta["x_opencode"],
        json!({
            "interrupted": true,
            "fallback_from": "opencode/other",
            "fallback_attempts": 2,
            "reasoning": { "requested": true, "enabled": true, "effort": "high", "note": "why" },
            "stop": ["END"],
            "unapplied": ["temperature", "max_tokens"],
            "cost": 0.25,
        })
    );
    let input_delta = frames
        .iter()
        .find(|json| json["delta"]["type"] == "input_json_delta")
        .unwrap();
    assert_eq!(
        input_delta["delta"]["partial_json"],
        "{\"1\":\"x\",\"b\":2,\"a\":1}"
    );
    assert_eq!(frames.last().unwrap()["type"], "message_stop");
}

#[tokio::test]
async fn disconnect_cancels_upstream_turn() {
    let h = boot_with(
        Arc::new(|request| {
            let mut events = vec![start_event(request)];
            for _ in 0..10_000 {
                events.push(CompletionEvent::TextDelta {
                    text: "x".to_string(),
                    ordinal: 0,
                });
            }
            events
        }),
        &[],
        default_models(),
        true,
    )
    .await;
    let payload = message_payload(json!({ "stream": true }));
    let response = h
        .client
        .post(format!("http://{}/v1/messages", h.addr))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&payload).unwrap())
        .send()
        .await
        .expect("stream response");
    assert_eq!(response.status().as_u16(), 200);
    drop(response);
    for _ in 0..200 {
        if h.signals
            .lock()
            .unwrap()
            .iter()
            .any(|signal| signal.is_cancelled())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(h
        .signals
        .lock()
        .unwrap()
        .iter()
        .any(|signal| signal.is_cancelled()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(h.produced.load(Ordering::SeqCst) < 10_000);
    for _ in 0..100 {
        if h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "anthropic.messages")])
            == 0.0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "anthropic.messages")]),
        0.0
    );
}

#[tokio::test]
async fn connection_lifecycle_close_cancels_active_stream() {
    let h = boot_with(
        Arc::new(|request| {
            let mut events = vec![start_event(request)];
            for _ in 0..10_000 {
                events.push(CompletionEvent::TextDelta {
                    text: "x".to_string(),
                    ordinal: 0,
                });
            }
            events
        }),
        &[],
        default_models(),
        true,
    )
    .await;
    let lifecycle = ConnectionLifecycle::new();
    let injected = lifecycle.clone();
    let app = register_anthropic_message_routes(Router::new())
        .layer(axum::middleware::from_fn(
            move |mut request: axum::extract::Request, next: axum::middleware::Next| {
                let lifecycle = injected.clone();
                async move {
                    request.extensions_mut().insert(lifecycle);
                    next.run(request).await
                }
            },
        ))
        .with_state(h.ctx.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let response = h
        .client
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&message_payload(json!({ "stream": true }))).unwrap())
        .send()
        .await
        .expect("stream response");
    assert_eq!(response.status().as_u16(), 200);
    // Keep the HTTP response alive: only the lifecycle event can cancel here.
    for _ in 0..200 {
        if !h.signals.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !h.signals.lock().unwrap().is_empty(),
        "runner should have started"
    );
    lifecycle.emit_response_close();
    let mut cancelled = false;
    for _ in 0..200 {
        if h.signals
            .lock()
            .unwrap()
            .iter()
            .any(|signal| signal.is_cancelled())
        {
            cancelled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        cancelled,
        "lifecycle response close must cancel the streaming turn"
    );
    drop(response);
    for _ in 0..200 {
        if h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "anthropic.messages")])
            == 0.0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "anthropic.messages")]),
        0.0
    );
}

#[tokio::test]
async fn error_logging_and_request_id_extension() {
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;

    // 4xx validation: debug "request rejected" with code/message/reqId.
    let (status, _, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({ "temperature": 5 })),
    )
    .await;
    assert_eq!(status, 400);
    let records = log_records(&h);
    let rejected = find_log(&records, "request rejected").expect("request rejected log");
    assert_eq!(rejected["level"], 20);
    assert_eq!(rejected["code"], "invalid_request");
    assert_eq!(
        rejected["message"],
        "Invalid request body: `temperature` — Too big: expected number to be <=1"
    );
    let req_id = rejected["reqId"].as_str().expect("reqId").to_string();
    assert!(!req_id.is_empty());
    assert!(find_log(&records, "request failed").is_none());

    // 5xx failed turn: error "request failed" with safe ApiError serializer.
    let failing = boot_with(
        Arc::new(|_| {
            vec![
                CompletionEvent::Start {
                    session_id: "s".to_string(),
                    message_id: "m".to_string(),
                    model: CANONICAL_MODEL.to_string(),
                    variant: None,
                    agent: Some("build".to_string()),
                    reused_session: false,
                    reasoning_enabled: false,
                    note: None,
                    fallback_from: None,
                    fallback_attempts: None,
                },
                CompletionEvent::End {
                    finish_reason: FinishReason::Error,
                    usage: usage(1, 1, 0, 0, 0),
                    message_id: "m".to_string(),
                    raw_finish: None,
                    cost: None,
                },
            ]
        }),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    let (status, _, _) = post(&failing, "/v1/messages", &message_payload(json!({}))).await;
    assert_eq!(status, 502);
    let records = log_records(&failing);
    let failed = find_log(&records, "request failed").expect("request failed log");
    assert_eq!(failed["level"], 50);
    assert_eq!(failed["code"], "upstream_error");
    assert_eq!(failed["err"]["type"], "ApiError");
    assert_eq!(
        failed["err"]["message"],
        "The OpenCode turn failed before it could complete."
    );
    assert!(!failed["reqId"].as_str().unwrap().is_empty());

    // The RequestId extension reaches the runner and the logs, and replaces the
    // header fallback.
    async fn inject_request_id(
        mut request: axum::extract::Request,
        next: axum::middleware::Next,
    ) -> axum::response::Response {
        request
            .extensions_mut()
            .insert(opencode_api::context::RequestId("req-ext-123".to_string()));
        next.run(request).await
    }
    let app = register_anthropic_message_routes(Router::new())
        .layer(axum::middleware::from_fn(inject_request_id))
        .with_state(h.ctx.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&message_payload(json!({}))).unwrap())
        .send()
        .await
        .expect("valid request");
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        h.request_ids.lock().unwrap().last().cloned(),
        Some(Some("req-ext-123".to_string()))
    );
    let response = client
        .post(format!("http://{addr}/v1/messages"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&message_payload(json!({ "temperature": 5 }))).unwrap())
        .send()
        .await
        .expect("invalid request");
    assert_eq!(response.status().as_u16(), 400);
    let records = log_records(&h);
    let rejected = records
        .iter()
        .rev()
        .find(|record| record["msg"] == "request rejected")
        .expect("rejected log");
    assert_eq!(rejected["reqId"], "req-ext-123");

    // Without the extension the safe x-request-id header is the fallback.
    let (status, _headers, _) = post_json(
        &h,
        "/v1/messages",
        &message_payload(json!({})),
        &[("x-request-id", "req-header-1")],
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        h.request_ids.lock().unwrap().last().cloned(),
        Some(Some("req-header-1".to_string()))
    );
    let (status, _headers, _) = post_json(
        &h,
        "/v1/messages",
        &message_payload(json!({ "temperature": 5 })),
        &[("x-request-id", "req-header-2")],
    )
    .await;
    assert_eq!(status, 400);
    let records = log_records(&h);
    let rejected = records
        .iter()
        .rev()
        .find(|record| record["msg"] == "request rejected")
        .expect("header rejected log");
    assert_eq!(rejected["reqId"], "req-header-2");
}

#[tokio::test]
async fn count_tokens_unknown_model_and_empty_messages_error_paths() {
    let h = boot(Arc::new(default_script)).await;
    // Empty messages all drop -> 400 invalid_request with messages param.
    let parsed = parse_anthropic_messages_body(Some(message_payload(json!({
        "messages": [{ "role": "user", "content": "   " }]
    }))))
    .expect("parsed");
    let options = ToInternalOptions::new(&h.ctx, CANONICAL_MODEL.to_string());
    let error = to_internal_request(&parsed, &options).await.unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert_eq!(
        error.message,
        "At least one message must carry text, media or a tool result."
    );
    let (status, body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({ "messages": [{ "role": "user", "content": [] }] })),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("At least one message"));

    // A message carrying only an image or only a tool result is accepted.
    let (status, _body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({
            "messages": [{
                "role": "user",
                "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } }]
            }]
        })),
    )
    .await;
    assert_eq!(status, 200);
    let (status, _body, _) = post(
        &h,
        "/v1/messages",
        &message_payload(json!({
            "messages": [{ "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_1", "content": "done" }] }]
        })),
    )
    .await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn count_tokens_with_image_in_tool_result_keeps_placeholder_and_no_attachment() {
    let h = boot(Arc::new(default_script)).await;
    let parsed = parse_anthropic_count_tokens_body(Some(json!({
        "model": MODEL,
        "messages": [
            { "role": "user", "content": "Look it up" },
            { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {} }] },
            {
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": [{ "type": "image", "source": { "type": "base64", "media_type": "image/png", "data": PNG_BASE64 } }]
                }]
            }
        ]
    })))
    .expect("parsed");
    let mut options = ToInternalOptions::new(&h.ctx, CANONICAL_MODEL.to_string());
    options.resolve_media = false;
    let internal = to_internal_request(&parsed, &options)
        .await
        .expect("internal");
    let tool = internal.messages.last().expect("tool message");
    assert_eq!(tool.role, MessageRole::Tool);
    assert_eq!(tool.text, "[image: image/png]");
    assert!(internal
        .messages
        .iter()
        .all(|message| message.attachments.as_ref().is_none_or(Vec::is_empty)));
    assert_eq!(h.runs.lock().unwrap().len(), 0);
}
