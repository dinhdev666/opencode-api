//! OpenAI-compatible adapters: chat, legacy completions, responses, input
//! tokens, models and embeddings. Drives the real axum routes over loopback
//! with a scripted completion runner and a scripted model catalogue.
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

use opencode_api::adapter::openai::{
    register_openai_chat_routes, register_openai_completion_routes,
    register_openai_embedding_routes, register_openai_input_token_routes,
    register_openai_model_routes, register_openai_responses_routes,
};
use opencode_api::config::{load_config_from, Config};
use opencode_api::context::AppContext;
use opencode_api::errors::ApiError;
use opencode_api::http::disconnect::ConnectionLifecycle;
use opencode_api::http::drain::DrainController;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::types::opencode::{
    AgentInfo, ModelCapabilities, ModelInfo, ModelLimit, ModelTime, ProviderInfo, Variant,
};
use opencode_api::types::{
    CollectedCompletion, CompletionEvent, FinishReason, InternalRequest, Usage, EMPTY_USAGE,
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

const MODEL: &str = "opencode/deepseek-v4.1-flash-free";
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
    fn set_models(&self, models: Vec<ModelInfo>) {
        *self.models.lock().unwrap() = models;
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
    let app = register_openai_chat_routes(app);
    let app = register_openai_completion_routes(app);
    let app = register_openai_responses_routes(app);
    let app = register_openai_input_token_routes(app);
    let app = register_openai_model_routes(app);
    let app = register_openai_embedding_routes(app);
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

async fn get(h: &Harness, path: &str) -> (u16, Value, String) {
    let response = h
        .client
        .get(format!("http://{}{path}", h.addr))
        .send()
        .await
        .expect("request");
    let status = response.status().as_u16();
    let text = response.text().await.expect("body");
    let json = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, json, text)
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

fn test_failed_error() -> ApiError {
    ApiError::new(
        502,
        opencode_api::errors::ErrorKind::UpstreamError,
        "boom",
        Default::default(),
    )
}

fn chat_payload(model: &str) -> Value {
    json!({ "model": model, "messages": [{ "role": "user", "content": "Hi" }] })
}

// ------------------------------------------------------------------ chat tests ---

#[tokio::test]
async fn chat_buffered_body_usage_and_extension() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(&h, "/v1/chat/completions", &chat_payload(MODEL)).await;
    assert_eq!(status, 200);
    assert!(body["id"].as_str().unwrap().starts_with("chatcmpl-"));
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], MODEL);
    assert!(body["created"].as_u64().unwrap() > 0);
    assert_eq!(body["choices"][0]["index"], 0);
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        body["choices"][0]["message"],
        json!({ "role": "assistant", "content": "Hello world", "refusal": null })
    );
    assert_eq!(
        body["usage"],
        json!({
            "prompt_tokens": 12,
            "completion_tokens": 4,
            "total_tokens": 16,
            "completion_tokens_details": { "reasoning_tokens": 0 },
            "prompt_tokens_details": { "cached_tokens": 0 },
        })
    );
    assert_eq!(body["x_opencode"]["session_id"], "ses_test");
    assert_eq!(body["x_opencode"]["agent"], "build");
    assert_eq!(body["x_opencode"]["variant"], Value::Null);
    assert_eq!(body["x_opencode"]["reused_session"], false);
    assert_eq!(
        body["x_opencode"]["reasoning"],
        json!({ "enabled": false, "note": null })
    );
    assert_eq!(body["x_opencode"]["native_tool_calls"], json!([]));
    assert_eq!(body["x_opencode"]["interrupted"], false);
}

#[tokio::test]
async fn chat_unapplied_stop_headers_and_request_translation() {
    let h = boot(Arc::new(default_script)).await;
    let body = json!({
        "model": "deepseek-v4.1-flash-free",
        "messages": [
            { "role": "system", "content": "be brief" },
            { "role": "user", "content": [
                { "type": "text", "text": "line one" },
                { "type": "text", "text": "line two" }
            ]},
            { "role": "assistant", "content": null, "tool_calls": [
                { "id": "call_9", "type": "function", "function": { "name": "lookup", "arguments": "{\"q\":\"x\"}" } }
            ]},
            { "role": "tool", "tool_call_id": "call_9", "name": "lookup", "content": "42" },
            { "role": "user", "content": "go" }
        ],
        "stop": "END",
        "temperature": 0.3,
        "top_p": 0.9,
        "max_completion_tokens": 128,
        "tools": [{ "type": "function", "function": { "name": "lookup" } }],
        "tool_choice": { "type": "function", "function": { "name": "lookup" } },
        "metadata": { "trace": "t1" }
    });
    let (status, _headers, response_text) = post_json(
        &h,
        "/v1/chat/completions",
        &body,
        &[
            ("x-conversation-id", "  conv-1  "),
            ("x-opencode-agent", "  plan  "),
        ],
    )
    .await;
    assert_eq!(status, 200);
    let response: Value = serde_json::from_str(&response_text).unwrap();
    assert_eq!(
        response["x_opencode"]["unapplied"],
        json!(["temperature", "top_p", "max_completion_tokens"])
    );
    assert_eq!(response["x_opencode"]["stop"], json!(["END"]));
    let runs = h.runs.lock().unwrap().clone();
    let request = &runs[0];
    assert_eq!(request.surface.as_str(), "openai.chat");
    assert_eq!(request.model, MODEL);
    assert!(!request.stream);
    assert_eq!(request.conversation_key.as_deref(), Some("conv-1"));
    assert_eq!(request.agent.as_deref(), Some("plan"));
    assert_eq!(request.temperature, Some(0.3));
    assert_eq!(request.top_p, Some(0.9));
    assert_eq!(request.max_tokens, Some(128));
    assert_eq!(request.stop.as_deref(), Some(&["END".to_string()][..]));
    assert_eq!(request.tools.len(), 1);
    assert_eq!(request.tools[0].name, "lookup");
    assert_eq!(
        request.tools[0].parameters,
        json!({ "type": "object", "properties": {} })
    );
    assert_eq!(
        request.tool_choice,
        Some(opencode_api::types::ToolChoice::Named("lookup".into()))
    );
    assert_eq!(request.metadata, Some(json!({ "trace": "t1" })));
    assert_eq!(request.messages.len(), 5);
    assert_eq!(request.messages[1].text, "line one\nline two");
    assert_eq!(request.messages[2].text, "");
    assert_eq!(
        request.messages[2].tool_calls.as_ref().unwrap()[0].id,
        "call_9"
    );
    assert_eq!(request.messages[3].tool_call_id.as_deref(), Some("call_9"));
    assert_eq!(request.messages[3].name.as_deref(), Some("lookup"));
}

#[tokio::test]
async fn chat_validation_rejections_and_pure_order() {
    let h = boot(Arc::new(default_script)).await;
    let base = json!({ "model": "opencode/does-not-exist", "messages": [{ "role": "user", "content": "Hi" }] });
    let cases: Vec<(Value, &str, &str)> = vec![
        (
            json!({ "tools": [{ "type": "function", "function": { "name": "ping", "parameters": "oops" } }] }),
            "invalid_request",
            "tools.0.function.parameters",
        ),
        (
            json!({ "tools": [{ "type": "computer", "function": { "name": "ping" } }] }),
            "invalid_request",
            "tools.0.type",
        ),
        (
            json!({ "tools": [{ "type": "function", "function": { "name": "ping", "strict": true } }] }),
            "unsupported_parameter",
            "tools.function.strict",
        ),
        (
            json!({ "reasoning_effort": "banana" }),
            "invalid_request",
            "reasoning_effort",
        ),
        (
            json!({ "reasoning": { "effort": "banana" } }),
            "invalid_request",
            "reasoning.effort",
        ),
        (
            json!({ "response_format": { "type": "json_schema", "json_schema": { "name": "a", "schema": { "type": "object" }, "strict": true } } }),
            "unsupported_parameter",
            "response_format.json_schema.strict",
        ),
        (
            json!({ "tool_choice": "required" }),
            "invalid_request",
            "tool_choice",
        ),
        (
            json!({ "tools": [{ "type": "function", "function": { "name": "declared" } }], "tool_choice": { "type": "function", "function": { "name": "undeclared" } } }),
            "invalid_request",
            "tool_choice",
        ),
        (
            json!({ "stop": (0..17).map(|i| format!("s{i}")).collect::<Vec<_>>() }),
            "invalid_request",
            "stop",
        ),
        (json!({ "n": 2 }), "invalid_request", "n"),
        (
            json!({ "messages": [{ "role": "user", "content": [{ "type": "image_url", "image_url": { "url": "data:image/png;base64,AAAA", "detail": "high" } }] }] }),
            "unsupported_parameter",
            "messages",
        ),
        (
            json!({ "messages": [{ "role": "user", "content": [{ "type": "file", "file": { "file_id": "file-abc" } }] }] }),
            "unsupported_file_reference",
            "messages",
        ),
    ];
    for (extra, code, param) in cases {
        let mut payload = base.clone();
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
        assert_eq!(status, 400, "{payload}");
        assert_eq!(error_of(&body)["code"], code, "{payload}");
        assert_eq!(error_of(&body)["param"], param, "{payload}");
    }
    assert!(
        h.runs.lock().unwrap().is_empty(),
        "pure validation must precede model resolution"
    );
}

#[tokio::test]
async fn chat_tool_choice_object_requires_function_discriminator() {
    let h = boot(Arc::new(default_script)).await;
    let base = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "tools": [{ "type": "function", "function": { "name": "declared" } }]
    });
    for choice in [
        json!({ "type": "bogus", "function": { "name": "declared" } }),
        json!({ "function": { "name": "declared" } }),
        json!({ "type": 5, "function": { "name": "declared" } }),
    ] {
        let mut payload = base.clone();
        payload["tool_choice"] = choice.clone();
        let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
        assert_eq!(status, 400, "{choice}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{choice}");
        assert_eq!(error_of(&body)["param"], "tool_choice", "{choice}");
    }
    let mut valid = base;
    valid["tool_choice"] = json!({ "type": "function", "function": { "name": "declared" } });
    let (status, _, _) = post(&h, "/v1/chat/completions", &valid).await;
    assert_eq!(status, 200);
    assert_eq!(h.runs.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn chat_unsupported_parameters_and_compatibility() {
    let h = boot(Arc::new(default_script)).await;
    for (key, value) in [
        ("logprobs", json!(true)),
        ("top_logprobs", json!(3)),
        ("modalities", json!(["text", "audio"])),
        ("audio", json!({ "voice": "alloy" })),
        ("prediction", json!({ "type": "content" })),
        ("store", json!(true)),
        ("web_search_options", json!({})),
        ("functions", json!([{ "name": "lookup" }])),
        ("function_call", json!("auto")),
        ("best_of", json!(3)),
        ("suffix", json!("XX")),
    ] {
        let mut payload = chat_payload(MODEL);
        payload[key] = value;
        let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
        assert_eq!(status, 400, "{key}");
        assert_eq!(error_of(&body)["code"], "unsupported_parameter", "{key}");
        assert_eq!(error_of(&body)["param"], key, "{key}");
    }
    let ok = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "logprobs": false,
        "store": false,
        "modalities": ["text"],
        "function_call": "none",
        "functions": [],
        "response_format": { "type": "json_object" },
        "service_tier": "auto",
        "parallel_tool_calls": false,
        "user": "user-1"
    });
    let (status, body, _) = post(&h, "/v1/chat/completions", &ok).await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["unapplied"], json!(["service_tier"]));
}

#[tokio::test]
async fn chat_null_optionals_and_empty_content() {
    let h = boot(Arc::new(default_script)).await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "stream": null,
        "stream_options": null,
        "temperature": null,
        "top_p": null,
        "max_tokens": null,
        "max_completion_tokens": null,
        "stop": null,
        "n": null,
        "reasoning_effort": null,
        "reasoning": null,
        "user": null,
        "metadata": null,
        "service_tier": null,
        "parallel_tool_calls": null,
        "seed": null,
        "logprobs": null,
        "logit_bias": null,
        "presence_penalty": null,
        "frequency_penalty": null,
        "response_format": null,
        "tools": null,
        "tool_choice": null,
        "best_of": null,
        "suffix": null
    });
    let (status, _, _) = post(&h, "/v1/chat/completions", &payload).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap()[0].clone();
    assert!(!request.stream);
    assert_eq!(request.temperature, None);
    assert_eq!(request.max_tokens, None);
    assert_eq!(request.messages.len(), 1);

    for content in [json!(""), json!(null), json!([])] {
        let payload =
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": content }] });
        let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["code"], "invalid_request");
        assert_eq!(error_of(&body)["param"], "messages");
    }
    let tool_only = json!({
        "model": MODEL,
        "messages": [{ "role": "assistant", "content": null, "tool_calls": [{ "id": "call_1", "type": "function", "function": { "name": "lookup", "arguments": "{}" } }] }]
    });
    let (status, _, _) = post(&h, "/v1/chat/completions", &tool_only).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        request.messages[0].tool_calls.as_ref().unwrap()[0].name,
        "lookup"
    );

    let missing_id = json!({ "model": MODEL, "messages": [{ "role": "tool", "content": "42" }] });
    let (status, body, _) = post(&h, "/v1/chat/completions", &missing_id).await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "messages");
}

#[tokio::test]
async fn chat_media_roles_audio_and_document_mapping() {
    let h = boot(Arc::new(default_script)).await;
    let audio_model = "opencode/mimo-v2.6-flash-free";
    let payload = json!({
        "model": audio_model,
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "transcribe" },
                { "type": "input_audio", "input_audio": { "data": "QUJDREVGR0g=", "format": "mp3" } },
                { "type": "image_url", "image_url": { "url": format!("data:image/png;base64,{PNG_BASE64}") } }
            ]
        }]
    });
    let (status, _, _) = post(&h, "/v1/chat/completions", &payload).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap()[0].clone();
    let attachments = request.messages[0].attachments.as_ref().unwrap();
    assert_eq!(attachments[0].mime, "audio/mpeg");
    assert_eq!(
        attachments[0].kind,
        opencode_api::types::AttachmentKind::Audio
    );
    assert_eq!(attachments[1].mime, "image/png");
    assert_eq!(
        attachments[1].kind,
        opencode_api::types::AttachmentKind::Image
    );

    for role in ["tool", "system", "developer", "assistant"] {
        let mut message = json!({ "role": role, "content": [{ "type": "image_url", "image_url": { "url": format!("data:image/png;base64,{PNG_BASE64}") } }] });
        if role == "tool" {
            message["tool_call_id"] = json!("call_1");
        }
        let payload =
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": "look" }, message] });
        let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
        assert_eq!(status, 400, "{role}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{role}");
        assert_eq!(error_of(&body)["param"], "messages", "{role}");
    }
}

#[tokio::test]
async fn chat_reasoning_fields_tools_and_stop() {
    let h = boot_with(
        Arc::new(|request| {
            let mut start = start_event(request);
            if let CompletionEvent::Start {
                reasoning_enabled, ..
            } = &mut start
            {
                *reasoning_enabled = true;
            }
            vec![
                start,
                CompletionEvent::ReasoningDelta {
                    text: "Think".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::ReasoningDelta {
                    text: "ing".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::TextDelta {
                    text: "Hello ENDtail".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::End {
                    finish_reason: FinishReason::Stop,
                    usage: usage(10, 5, 3, 0, 0),
                    message_id: "msg_test".to_string(),
                    raw_finish: None,
                    cost: Some(0.25),
                },
            ]
        }),
        &[("OPENCODE_REASONING_FIELD", "both")],
        default_models(),
        false,
    )
    .await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "reasoning_effort": "high",
        "stop": ["END"]
    });
    let (status, body, _) = post(&h, "/v1/chat/completions", &payload).await;
    assert_eq!(status, 200);
    let message = &body["choices"][0]["message"];
    assert_eq!(message["reasoning_content"], "Thinking");
    assert_eq!(message["reasoning"], "Thinking");
    assert_eq!(message["content"], "Hello ");
    assert_eq!(body["x_opencode"]["cost"], 0.25);
    assert_eq!(body["x_opencode"]["stop"], json!(["END"]));
    assert_eq!(body["usage"]["completion_tokens"], 8);
    assert_eq!(
        body["usage"]["completion_tokens_details"]["reasoning_tokens"],
        3
    );
    assert_eq!(body["usage"]["total_tokens"], 18);

    let h2 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "call_7".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{\"q\":\"x\"}".to_string(),
                }],
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: usage(12, 4, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Weather?" }],
        "tools": [{ "type": "function", "function": { "name": "get_weather", "description": "Look up", "parameters": { "type": "object", "properties": { "city": { "type": "string" } } } } }],
        "tool_choice": "auto"
    });
    let (status, body, _) = post(&h2, "/v1/chat/completions", &payload).await;
    assert_eq!(status, 200);
    assert_eq!(body["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(body["choices"][0]["message"]["content"], Value::Null);
    assert_eq!(
        body["choices"][0]["message"]["tool_calls"],
        json!([{ "id": "call_7", "type": "function", "function": { "name": "lookup", "arguments": "{\"q\":\"x\"}" } }])
    );
}

#[tokio::test]
async fn chat_streaming_sequence_usage_and_extensions() {
    let h = boot(Arc::new(default_script)).await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "stream": true,
        "stream_options": { "include_usage": true },
        "temperature": 0.2
    });
    let (status, headers, text) = post_json(&h, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("text/event-stream"));
    let frames = sse_frames(&text);
    assert_eq!(frames.last().unwrap().1, "[DONE]");
    let chunks = sse_json(&text);
    assert_eq!(chunks.len(), 5);
    assert_eq!(
        chunks[0].1["choices"][0]["delta"],
        json!({ "role": "assistant", "content": "" })
    );
    assert_eq!(chunks[0].1["choices"][0]["finish_reason"], Value::Null);
    assert_eq!(
        chunks[1].1["choices"][0]["delta"],
        json!({ "content": "Hello" })
    );
    assert_eq!(
        chunks[2].1["choices"][0]["delta"],
        json!({ "content": " world" })
    );
    assert_eq!(chunks[3].1["choices"][0]["delta"], json!({}));
    assert_eq!(chunks[3].1["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        chunks[3].1["x_opencode"],
        json!({ "unapplied": ["temperature"] })
    );
    assert!(chunks[0].1.get("x_opencode").is_none());
    assert_eq!(chunks[4].1["choices"], json!([]));
    assert_eq!(chunks[4].1["usage"]["prompt_tokens"], 12);
    for chunk in &chunks[..4] {
        assert_eq!(chunk.1["usage"], Value::Null);
    }
    let ids: std::collections::HashSet<&str> =
        chunks.iter().map(|c| c.1["id"].as_str().unwrap()).collect();
    assert_eq!(ids.len(), 1);
}

#[tokio::test]
async fn chat_stream_stop_filter_error_flush_and_prestream_status() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "Hello".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: " wor".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: ApiError::unavailable("upstream exploded"),
                usage: Some(usage(10, 3, 0, 0, 0)),
                cost: Some(0.125),
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "stream": true,
        "stop": " world"
    });
    let (status, _, text) = post_json(&h, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let content_frames: Vec<_> = frames
        .iter()
        .filter(|(_, json)| json.get("error").is_none())
        .collect();
    let content: String = content_frames
        .iter()
        .map(|(_, json)| {
            json["choices"][0]["delta"]["content"]
                .as_str()
                .unwrap_or("")
        })
        .collect();
    assert_eq!(content, "Hello wor");
    let last = &frames.last().unwrap().1;
    assert_eq!(last["error"]["message"], "upstream exploded");
    assert_eq!(
        last["x_opencode"],
        json!({
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 3,
                "total_tokens": 13,
                "completion_tokens_details": { "reasoning_tokens": 0 },
                "prompt_tokens_details": { "cached_tokens": 0 },
            },
            "cost": 0.125
        })
    );
    assert!(!sse_frames(&text).iter().any(|(_, data)| data == "[DONE]"));

    let h2 = boot(Arc::new(|_| {
        vec![CompletionEvent::Error {
            error: ApiError::unavailable("not connected").with_code("event_stream_unavailable"),
            usage: None,
            cost: None,
        }]
    }))
    .await;
    let payload = json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "stream": true });
    let (status, headers, text) = post_json(&h2, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 503);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    assert!(!text.contains("data:"));
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(error_of(&body)["code"], "event_stream_unavailable");
}

#[tokio::test]
async fn chat_stream_native_tools_reasoning_and_active_streams_balance() {
    let h = boot_with(
        Arc::new(|request| {
            vec![
                start_event(request),
                CompletionEvent::NativeTool {
                    activity: opencode_api::types::NativeToolActivity {
                        id: "tool_1".to_string(),
                        name: "bash".to_string(),
                        status: opencode_api::types::NativeToolStatus::Called,
                        input: Some(json!({ "command": "ls" })),
                        error: None,
                    },
                },
                CompletionEvent::ReasoningDelta {
                    text: "why".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::TextDelta {
                    text: "because".to_string(),
                    ordinal: 0,
                },
                CompletionEvent::End {
                    finish_reason: FinishReason::Cancelled,
                    usage: usage(2, 2, 0, 0, 0),
                    message_id: "msg_test".to_string(),
                    raw_finish: None,
                    cost: None,
                },
            ]
        }),
        &[("OPENCODE_EXPOSE_NATIVE_TOOLS", "true")],
        default_models(),
        false,
    )
    .await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "stream": true,
        "reasoning_effort": "high"
    });
    let (status, _, text) = post_json(&h, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_frames(&text);
    let native = frames
        .iter()
        .find(|(event, _)| event.as_deref() == Some("opencode.tool_call"))
        .expect("native tool frame");
    let native_json: Value = serde_json::from_str(&native.1).unwrap();
    assert_eq!(native_json["type"], "opencode.tool_call");
    assert_eq!(native_json["activity"]["name"], "bash");
    let chunks = sse_json(&text);
    assert!(chunks
        .iter()
        .any(|(_, json)| json["choices"][0]["delta"]["reasoning_content"] == "why"));
    assert!(chunks
        .iter()
        .any(|(_, json)| json["choices"][0]["delta"]["content"] == "because"));
    let finish = chunks
        .iter()
        .find(|(_, json)| json["choices"][0]["finish_reason"] == "stop")
        .unwrap();
    assert_eq!(finish.1["x_opencode"]["interrupted"], true);
    assert_eq!(
        h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "openai.chat")]),
        0.0
    );
}

#[tokio::test]
async fn chat_empty_rejection_on_stream_commits_no_sse_head() {
    let h = boot(Arc::new(default_script)).await;
    let payload =
        json!({ "model": MODEL, "messages": [{ "role": "user", "content": "" }], "stream": true });
    let (status, headers, text) = post_json(&h, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 400);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    assert!(!text.contains("data:"));
}

#[tokio::test]
async fn chat_errored_end_event_streams_error_frame_with_accounting() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(12, 4, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: Some(0.25),
            },
        ]
    }))
    .await;
    let payload = json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "stream": true });
    let (status, _, text) = post_json(&h, "/v1/chat/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    assert_eq!(frames.len(), 3);
    let last = &frames.last().unwrap().1;
    assert_eq!(last["error"]["code"], "upstream_error");
    assert_eq!(last["x_opencode"]["cost"], 0.25);
    assert_eq!(last["x_opencode"]["usage"]["total_tokens"], 16);
    assert!(!text.contains("[DONE]"));
    assert!(!frames
        .iter()
        .any(|(_, json)| json["choices"][0]["finish_reason"] == "stop"));
}

#[tokio::test]
async fn failed_turn_usage_preserves_absent_and_observed_zero() {
    // Responses buffered: End(error) with zero usage and no Usage event is
    // unobserved; a Usage event with zeros makes the same value observed.
    let absent_end = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: EMPTY_USAGE,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&absent_end, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert_eq!(body["usage"], Value::Null);

    let observed_zero_error = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Usage { usage: EMPTY_USAGE },
            CompletionEvent::Error {
                error: test_failed_error(),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&observed_zero_error, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert!(body["usage"].is_object());
    assert_eq!(body["usage"]["total_tokens"], 0);

    let observed_zero_end = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Usage { usage: EMPTY_USAGE },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: EMPTY_USAGE,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&observed_zero_end, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert!(body["usage"].is_object());
    assert_eq!(body["usage"]["total_tokens"], 0);

    let nonzero_end = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(3, 2, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&nonzero_end, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert_eq!(body["usage"]["total_tokens"], 5);

    // Responses streaming: the failed response object keeps the same rule.
    let stream_payload = json!({ "model": MODEL, "input": "Go.", "stream": true });
    let stream_absent = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: EMPTY_USAGE,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(&stream_absent, "/v1/responses", &stream_payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let failed = parsed
        .iter()
        .find(|(_, json)| json["type"] == "response.failed")
        .expect("response.failed");
    assert_eq!(failed.1["response"]["usage"], Value::Null);

    let stream_zero = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::Usage { usage: EMPTY_USAGE },
            CompletionEvent::Error {
                error: test_failed_error(),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(&stream_zero, "/v1/responses", &stream_payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let failed = parsed
        .iter()
        .find(|(_, json)| json["type"] == "response.failed")
        .expect("response.failed");
    assert!(failed.1["response"]["usage"].is_object());
    assert_eq!(failed.1["response"]["usage"]["total_tokens"], 0);

    // Chat streaming: a pre-usage failure omits x_opencode entirely, while an
    // observed zero usage keeps the extension's zero usage object.
    let chat_stream = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "stream": true
    });
    let chat_absent_end = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: EMPTY_USAGE,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) =
        post_json(&chat_absent_end, "/v1/chat/completions", &chat_stream, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let last = &frames.last().unwrap().1;
    assert_eq!(last["error"]["code"], "upstream_error");
    assert!(last.get("x_opencode").is_none());

    let chat_absent_error = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: test_failed_error(),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(
        &chat_absent_error,
        "/v1/chat/completions",
        &chat_stream,
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    assert!(frames.last().unwrap().1.get("x_opencode").is_none());

    let chat_observed_zero = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::Usage { usage: EMPTY_USAGE },
            CompletionEvent::Error {
                error: test_failed_error(),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(
        &chat_observed_zero,
        "/v1/chat/completions",
        &chat_stream,
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let extension = &frames.last().unwrap().1["x_opencode"];
    assert!(extension["usage"].is_object());
    assert_eq!(extension["usage"]["total_tokens"], 0);

    // Legacy completions streaming shares the same error-extension rule.
    let completion_stream = json!({ "model": MODEL, "prompt": "hi", "stream": true });
    let completion_absent_end = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: EMPTY_USAGE,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(
        &completion_absent_end,
        "/v1/completions",
        &completion_stream,
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let last = &frames.last().unwrap().1;
    assert_eq!(last["error"]["code"], "upstream_error");
    assert!(last.get("x_opencode").is_none());
}

#[tokio::test]
async fn streaming_handlers_keep_the_lifecycle_listener_until_the_task_finishes() {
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
    let app = Router::new();
    let app = register_openai_chat_routes(app);
    let app = register_openai_completion_routes(app);
    let app = register_openai_responses_routes(app);
    let app = app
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
    let cases: Vec<(&str, Value)> = vec![
        (
            "/v1/chat/completions",
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "stream": true }),
        ),
        (
            "/v1/completions",
            json!({ "model": MODEL, "prompt": "hi", "stream": true }),
        ),
        (
            "/v1/responses",
            json!({ "model": MODEL, "input": "hi", "stream": true }),
        ),
    ];
    for (path, payload) in cases {
        let baseline = h.signals.lock().unwrap().len();
        let response = h
            .client
            .post(format!("http://{addr}{path}"))
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&payload).unwrap())
            .send()
            .await
            .expect("stream response");
        assert_eq!(response.status().as_u16(), 200, "{path}");
        // Keep the HTTP response alive: only the lifecycle event can cancel here.
        for _ in 0..200 {
            if h.signals.lock().unwrap().len() > baseline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            h.signals.lock().unwrap().len() > baseline,
            "{path}: runner should have started"
        );
        lifecycle.emit_response_close();
        let mut cancelled = false;
        for _ in 0..200 {
            if h.signals
                .lock()
                .unwrap()
                .iter()
                .skip(baseline)
                .any(|signal| signal.is_cancelled())
            {
                cancelled = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            cancelled,
            "{path}: lifecycle response close must cancel the streaming turn"
        );
        drop(response);
    }
}

#[tokio::test]
async fn chat_disconnect_cancels_upstream_turn() {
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
    let payload = json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "stream": true });
    let response = h
        .client
        .post(format!("http://{}/v1/chat/completions", h.addr))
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
}

// ----------------------------------------------------------- completions tests ---

fn completions_payload() -> Value {
    json!({ "model": MODEL, "prompt": "Say hello" })
}

#[tokio::test]
async fn completions_buffered_and_streamed_text() {
    let h = boot(Arc::new(|request| {
        let u = usage(12, 4, 0, 0, 0);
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
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: u,
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "prompt": "Say hello",
        "stop": "END",
        "temperature": 0.2,
        "max_tokens": 32,
        "user": "u-1"
    });
    let (status, body, _) = post(&h, "/v1/completions", &payload).await;
    assert_eq!(status, 200);
    assert!(body["id"].as_str().unwrap().starts_with("cmpl-"));
    assert_eq!(body["object"], "text_completion");
    assert_eq!(body["choices"][0]["text"], "Hello world");
    assert_eq!(body["choices"][0]["logprobs"], Value::Null);
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(
        body["x_opencode"]["unapplied"],
        json!(["temperature", "max_tokens"])
    );
    let request = h.runs.lock().unwrap()[0].clone();
    assert_eq!(request.surface.as_str(), "openai.completions");
    assert_eq!(request.messages[0].text, "Say hello");
    assert_eq!(request.max_tokens, Some(32));

    let payload = json!({ "model": MODEL, "prompt": "Say hello", "stop": [" world"], "stream": true, "stream_options": { "include_usage": true } });
    let (status, _, text) = post_json(&h, "/v1/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    let chunks = sse_json(&text);
    let visible: String = chunks
        .iter()
        .map(|(_, json)| json["choices"][0]["text"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(visible, "Hello");
    let finish = chunks
        .iter()
        .find(|(_, json)| json["choices"][0]["finish_reason"] == "stop")
        .unwrap();
    assert_eq!(finish.1["x_opencode"], json!({ "stop": [" world"] }));
    let last = &chunks.last().unwrap().1;
    assert_eq!(last["choices"], json!([]));
    assert_eq!(last["usage"]["prompt_tokens"], 12);
    assert_eq!(sse_frames(&text).last().unwrap().1, "[DONE]");
}

#[tokio::test]
async fn completions_validation() {
    let h = boot(Arc::new(default_script)).await;
    for (field, value, param) in [
        ("logprobs", json!(2), "logprobs"),
        ("top_logprobs", json!(2), "top_logprobs"),
        ("best_of", json!(2), "best_of"),
        ("suffix", json!("end"), "suffix"),
        ("modalities", json!(["text", "audio"]), "modalities"),
        ("store", json!(true), "store"),
        ("functions", json!([{ "name": "lookup" }]), "functions"),
    ] {
        let mut payload = completions_payload();
        payload[field] = value;
        let (status, body, _) = post(&h, "/v1/completions", &payload).await;
        assert_eq!(status, 400, "{field}");
        assert_eq!(error_of(&body)["code"], "unsupported_parameter", "{field}");
        assert_eq!(error_of(&body)["param"], param, "{field}");
    }
    for logprobs in [json!(false), json!(0)] {
        let mut payload = completions_payload();
        payload["logprobs"] = logprobs;
        let (status, _, _) = post(&h, "/v1/completions", &payload).await;
        assert_eq!(status, 200);
    }
    for (extra, code, param) in [
        (json!({ "echo": true }), "unsupported_parameter", "echo"),
        (json!({ "n": 2 }), "invalid_request", "n"),
        (
            json!({ "prompt": ["a", "b"] }),
            "unsupported_parameter",
            "prompt",
        ),
        (json!({ "prompt": "" }), "invalid_request", "prompt"),
        (
            json!({ "stop": (0..17).map(|i| format!("s{i}")).collect::<Vec<_>>() }),
            "invalid_request",
            "stop",
        ),
    ] {
        let mut payload = completions_payload();
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        let (status, body, _) = post(&h, "/v1/completions", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["code"], code);
        assert_eq!(error_of(&body)["param"], param);
    }
    let mut payload = completions_payload();
    payload["echo"] = Value::Null;
    let (status, _, _) = post(&h, "/v1/completions", &payload).await;
    assert_eq!(status, 200);
    let mut payload = completions_payload();
    payload["prompt"] = json!(["first"]);
    let (status, _, _) = post(&h, "/v1/completions", &payload).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn completions_stream_error_turn_and_interrupted_extension() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(12, 4, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: Some(0.25),
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h, "/v1/completions", &completions_payload()).await;
    assert_eq!(status, 502);
    assert_eq!(
        error_of(&body)["message"],
        "The upstream completion ended with an error."
    );
    assert_eq!(error_of(&body)["code"], "upstream_error");
    let payload = json!({ "model": MODEL, "prompt": "hi", "stream": true });
    let (status, _, text) = post_json(&h, "/v1/completions", &payload, &[]).await;
    assert_eq!(status, 200);
    let frames = sse_json(&text);
    let last = &frames.last().unwrap().1;
    assert_eq!(last["error"]["code"], "upstream_error");
    assert_eq!(last["x_opencode"]["cost"], 0.25);
    assert!(!text.contains("[DONE]"));

    let h2 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Cancelled,
                usage: usage(1, 1, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(
        &h2,
        "/v1/completions",
        &json!({ "model": MODEL, "prompt": "hi", "stream": true }),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let finish = sse_json(&text)
        .into_iter()
        .find(|(_, json)| json["choices"][0]["finish_reason"] == "stop")
        .unwrap();
    assert_eq!(finish.1["x_opencode"]["interrupted"], true);
}

// ----------------------------------------------------------------- models tests ---

#[tokio::test]
async fn models_list_shape_extensions_sorting_and_refresh() {
    let h = boot(Arc::new(default_script)).await;
    let before = h.source.calls();
    let (status, body, _) = get(&h, "/v1/models").await;
    assert_eq!(status, 200);
    assert_eq!(body["object"], "list");
    let data = body["data"].as_array().unwrap();
    assert_eq!(data.len(), 5);
    let ids: Vec<&str> = data
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(ids, sorted);
    let deepseek = data
        .iter()
        .find(|entry| entry["id"] == "opencode/deepseek-v4.1-flash-free")
        .unwrap();
    assert_eq!(deepseek["object"], "model");
    assert_eq!(deepseek["owned_by"], "opencode");
    assert_eq!(deepseek["name"], "DeepSeek V4.1 Flash Free");
    assert_eq!(deepseek["context_length"], 200_000);
    assert_eq!(deepseek["max_output_tokens"], 8192);
    assert_eq!(deepseek["status"], "active");
    assert_eq!(deepseek["enabled"], true);
    assert_eq!(deepseek["created"], 1_792_195_200);
    assert_eq!(
        deepseek["capabilities"],
        json!({ "tools": true, "input": ["text", "image"], "output": ["text"], "temperature": true })
    );
    assert_eq!(
        deepseek["reasoning"],
        json!({ "supported": true, "efforts": ["low", "high", "max"], "default_effort": "high" })
    );
    let big = data
        .iter()
        .find(|entry| entry["id"] == "opencode/big-pickle")
        .unwrap();
    assert_eq!(
        big["reasoning"],
        json!({ "supported": false, "efforts": [], "default_effort": null })
    );
    let hy4 = data
        .iter()
        .find(|entry| entry["id"] == "opencode/hy4-flash-free")
        .unwrap();
    assert_eq!(hy4["reasoning"]["efforts"], json!(["high"]));
    assert_eq!(hy4["reasoning"]["default_effort"], "high");

    let calls_after_first = h.source.calls();
    assert!(calls_after_first > before);
    let (status, _, _) = get(&h, "/v1/models").await;
    assert_eq!(status, 200);
    assert_eq!(h.source.calls(), calls_after_first, "cached catalogue");
    let (status, _, _) = get(&h, "/v1/models?refresh=1").await;
    assert_eq!(status, 200);
    assert_eq!(h.source.calls(), calls_after_first + 1);
}

#[tokio::test]
async fn models_single_lookup_disabled_allowed_and_not_found() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = get(&h, "/v1/models/big-pickle").await;
    assert_eq!(status, 200);
    assert_eq!(body["id"], "opencode/big-pickle");
    assert_eq!(body["reasoning"]["supported"], false);
    let (status, body, _) = get(&h, "/v1/models/opencode%2Fbig-pickle").await;
    assert_eq!(status, 200);
    assert_eq!(body["id"], "opencode/big-pickle");
    let (status, body, _) = get(&h, "/v1/models/opencode/big-pickle").await;
    assert_eq!(status, 200);
    assert_eq!(body["id"], "opencode/big-pickle");
    let (status, body, _) = get(&h, "/v1/models/opencode/does-not-exist").await;
    assert_eq!(status, 404);
    assert_eq!(error_of(&body)["code"], "model_not_found");
    assert_eq!(error_of(&body)["param"], "model");

    let h2 = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_ALLOWED_MODELS", "opencode/big-pickle")],
        default_models(),
        false,
    )
    .await;
    let (status, body, _) = get(&h2, "/v1/models").await;
    assert_eq!(status, 200);
    assert_eq!(body["data"].as_array().unwrap().len(), 1);
    assert_eq!(body["data"][0]["id"], "opencode/big-pickle");
    let (status, _, _) = get(&h2, "/v1/models/big-pickle").await;
    assert_eq!(status, 200);
    let (status, body, _) = get(&h2, "/v1/models/opencode/seaglass-alpha-free").await;
    assert_eq!(status, 404);
    assert_eq!(error_of(&body)["code"], "model_not_found");

    let mut models = default_models();
    for model in &mut models {
        if model.model_id == "big-pickle" {
            model.enabled = false;
        }
    }
    let h3 = boot_with(Arc::new(default_script), &[], models, false).await;
    let (status, listed, _) = get(&h3, "/v1/models").await;
    assert_eq!(status, 200);
    let listed_entry = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == "opencode/big-pickle")
        .unwrap()
        .clone();
    assert_eq!(listed_entry["enabled"], false);
    let (status, single, _) = get(&h3, "/v1/models/big-pickle").await;
    assert_eq!(status, 200);
    assert_eq!(single, listed_entry);
    let (status, body, _) = post(
        &h3,
        "/v1/chat/completions",
        &chat_payload("opencode/big-pickle"),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "model_disabled");
}

#[tokio::test]
async fn embeddings_always_501_without_running_completion() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(
        &h,
        "/v1/embeddings",
        &json!({ "model": "text-embedding-3-small", "input": "hello" }),
    )
    .await;
    assert_eq!(status, 501);
    assert_eq!(error_of(&body)["code"], "not_implemented_error");
    assert_eq!(error_of(&body)["type"], "invalid_request_error");
    let (status, body, _) = post(
        &h,
        "/v1/embeddings",
        &json!({ "model": "no/such-model", "input": "hello" }),
    )
    .await;
    assert_eq!(status, 501);
    assert_eq!(error_of(&body)["code"], "not_implemented_error");
    assert!(h.runs.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------- responses tests ---

fn responses_payload() -> Value {
    json!({ "model": MODEL, "input": "Say hello." })
}

#[tokio::test]
async fn responses_state_chaining_requires_opt_in_and_replays_prior_turns() {
    let disabled = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(
        &disabled,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "next", "previous_response_id": "resp_missing" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["param"], "previous_response_id");

    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_RESPONSES_STATE", "true")],
        default_models(),
        false,
    )
    .await;
    let (status, first, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "first" }),
    )
    .await;
    assert_eq!(status, 200);
    let first_id = first["id"].as_str().expect("response id").to_string();
    let (status, second, _) = post(
        &h,
        "/v1/responses",
        &json!({
            "model": MODEL,
            "input": "second",
            "previous_response_id": first_id
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(second["previous_response_id"], first_id);
    {
        let runs = h.runs.lock().unwrap();
        let messages = &runs[1].messages;
        let texts: Vec<&str> = messages
            .iter()
            .map(|message| message.text.as_str())
            .collect();
        assert!(texts.contains(&"first"));
        assert!(texts.contains(&"Hello world"));
        assert!(texts.contains(&"second"));
    }

    let (status, error, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "next", "previous_response_id": "resp_missing" }),
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(error["error"]["code"], "previous_response_not_found");
}

#[tokio::test]
async fn responses_buffered_object_echo_and_headers() {
    let h = boot(Arc::new(default_script)).await;
    let payload = json!({
        "model": "opencode/deepseek-v4.1-flash-free#high",
        "input": "Use the tool.",
        "instructions": "You are terse.",
        "max_output_tokens": 512,
        "temperature": 0.3,
        "top_p": 0.9,
        "parallel_tool_calls": false,
        "metadata": { "trace": "abc" },
        "reasoning": { "effort": "high", "summary": "concise" },
        "tools": [{ "type": "function", "name": "lookup", "description": "Look something up" }],
        "tool_choice": "required"
    });
    let (status, _headers, body_text) = post_json(
        &h,
        "/v1/responses",
        &payload,
        &[
            ("x-conversation-id", "conv_42"),
            ("x-opencode-agent", "plan"),
        ],
    )
    .await;
    assert_eq!(status, 200);
    let body: Value = serde_json::from_str(&body_text).unwrap();
    assert_eq!(body["object"], "response");
    assert_eq!(body["status"], "completed");
    assert!(body["id"].as_str().unwrap().starts_with("resp_"));
    assert!(body["id"].as_str().unwrap().len() == 37);
    assert_eq!(body["output_text"], "Hello world");
    assert_eq!(body["output"][0]["type"], "message");
    assert_eq!(body["output"][0]["role"], "assistant");
    assert!(body["output"][0]["id"]
        .as_str()
        .unwrap()
        .starts_with("msg_"));
    assert_eq!(
        body["output"][0]["content"][0],
        json!({ "type": "output_text", "text": "Hello world", "annotations": [] })
    );
    assert_eq!(
        body["usage"],
        json!({
            "input_tokens": 12,
            "output_tokens": 4,
            "total_tokens": 16,
            "input_tokens_details": { "cached_tokens": 0 },
            "output_tokens_details": { "reasoning_tokens": 0 },
        })
    );
    assert_eq!(body["incomplete_details"], Value::Null);
    assert_eq!(body["error"], Value::Null);
    assert_eq!(body["model"], "opencode/deepseek-v4.1-flash-free");
    assert_eq!(body["instructions"], "You are terse.");
    assert_eq!(body["max_output_tokens"], 512);
    assert_eq!(body["temperature"], 0.3);
    assert_eq!(body["top_p"], 0.9);
    assert_eq!(body["parallel_tool_calls"], false);
    assert_eq!(body["tool_choice"], "required");
    assert_eq!(
        body["reasoning"],
        json!({ "effort": "high", "summary": "concise" })
    );
    assert_eq!(body["text"], json!({ "format": { "type": "text" } }));
    assert_eq!(body["metadata"], json!({ "trace": "abc" }));
    assert_eq!(body["store"], false);
    assert_eq!(body["truncation"], "disabled");
    assert_eq!(body["previous_response_id"], Value::Null);
    assert_eq!(
        body["x_opencode"]["unapplied"],
        json!(["temperature", "top_p", "max_output_tokens"])
    );
    assert_eq!(body["x_opencode"]["session_id"], "ses_test");
    assert_eq!(body["x_opencode"]["interrupted"], false);
    assert_eq!(
        body["tools"],
        json!([{ "type": "function", "name": "lookup", "description": "Look something up", "parameters": { "type": "object", "properties": {} } }])
    );

    let request = h.runs.lock().unwrap()[0].clone();
    assert_eq!(request.surface.as_str(), "openai.responses");
    assert_eq!(request.model, MODEL);
    assert_eq!(request.variant.as_deref(), Some("high"));
    assert_eq!(
        request.tool_choice,
        Some(opencode_api::types::ToolChoice::Required)
    );
    assert_eq!(request.conversation_key.as_deref(), Some("conv_42"));
    assert_eq!(request.agent.as_deref(), Some("plan"));
    assert_eq!(request.max_tokens, Some(512));
    assert_eq!(
        request.messages[0].role,
        opencode_api::types::MessageRole::System
    );
    assert_eq!(request.messages[0].text, "You are terse.");
    assert_eq!(
        request.messages[1].role,
        opencode_api::types::MessageRole::User
    );
    assert_eq!(request.messages[1].text, "Use the tool.");
}

#[tokio::test]
async fn responses_text_format_echo_and_verbosity() {
    let h = boot(Arc::new(default_script)).await;
    for (format, expected) in [
        (json!({ "type": "text" }), json!({ "type": "text" })),
        (
            json!({ "type": "json_object" }),
            json!({ "type": "json_object" }),
        ),
        (
            json!({ "type": "json_schema", "name": "answer", "schema": { "type": "object" } }),
            json!({ "type": "json_schema", "name": "answer", "schema": { "type": "object" } }),
        ),
    ] {
        let payload = json!({ "model": MODEL, "input": "hi", "text": { "format": format } });
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 200);
        assert_eq!(body["text"], json!({ "format": expected }));
    }
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "text": { "verbosity": "high" }, "instructions": "Be accurate." }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        body["text"],
        json!({ "format": { "type": "text" }, "verbosity": "high" })
    );
    let request = h.runs.lock().unwrap().last().unwrap().clone();
    let system = &request.messages[0];
    assert_eq!(system.role, opencode_api::types::MessageRole::System);
    assert!(system.text.contains("Be accurate."));
    assert!(system.text.to_lowercase().contains("thorough"));
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "text": { "format": { "type": "json_object" } } }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["text"], json!({ "format": { "type": "json_object" } }));
}

#[tokio::test]
async fn responses_statuses_incomplete_cancelled_failed_and_errors() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "truncated".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Length,
                usage: usage(3, 8, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "incomplete");
    assert_eq!(
        body["incomplete_details"],
        json!({ "reason": "max_output_tokens" })
    );
    assert_eq!(body["output"][0]["status"], "incomplete");

    let h2 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Cancelled,
                usage: usage(3, 1, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h2, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "cancelled");
    assert_eq!(body["incomplete_details"], Value::Null);
    assert_eq!(body["error"], Value::Null);
    assert_eq!(body["x_opencode"]["interrupted"], true);
    assert_eq!(body["output"][0]["status"], "incomplete");

    let h3 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: ApiError::new(
                    502,
                    opencode_api::errors::ErrorKind::UpstreamError,
                    "boom",
                    Default::default(),
                ),
                usage: Some(usage(8, 3, 0, 0, 0)),
                cost: Some(0.25),
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h3, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert_eq!(
        body["error"],
        json!({ "code": "upstream_error", "message": "boom" })
    );
    assert_eq!(body["output_text"], "partial");
    assert_eq!(body["usage"]["total_tokens"], 11);
    assert_eq!(body["x_opencode"]["cost"], 0.25);

    let h4 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::Error {
                error: ApiError::new(
                    502,
                    opencode_api::errors::ErrorKind::UpstreamError,
                    "boom",
                    Default::default(),
                ),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h4, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert_eq!(body["usage"], Value::Null);

    let h5 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(3, 2, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h5, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "failed");
    assert_eq!(
        body["error"],
        json!({ "code": "upstream_error", "message": "The upstream completion ended with an error." })
    );

    let h6 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "call_1".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{\"q\":\"x\"}".to_string(),
                }],
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: usage(5, 7, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, body, _) = post(&h6, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "completed");
    assert_eq!(body["output_text"], "partial");
    let call = body["output"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap();
    assert!(call["id"].as_str().unwrap().starts_with("fc_"));
    assert_eq!(call["status"], "completed");
    assert_eq!(call["call_id"], "call_1");
    assert_eq!(call["name"], "lookup");
    assert_eq!(call["arguments"], "{\"q\":\"x\"}");

    let first_error = boot(Arc::new(|_| {
        vec![CompletionEvent::Error {
            error: ApiError::new(
                503,
                opencode_api::errors::ErrorKind::UpstreamError,
                "no session",
                Default::default(),
            )
            .with_code("upstream_unavailable"),
            usage: None,
            cost: None,
        }]
    }))
    .await;
    let (status, body, _) = post(&first_error, "/v1/responses", &responses_payload()).await;
    assert_eq!(status, 503);
    assert_eq!(error_of(&body)["code"], "upstream_unavailable");
}

#[tokio::test]
async fn responses_reasoning_order_and_tool_choice_echo() {
    let h = boot(Arc::new(|request| {
        vec![
            {
                let mut event = start_event(request);
                if let CompletionEvent::Start {
                    reasoning_enabled, ..
                } = &mut event
                {
                    *reasoning_enabled = true;
                }
                event
            },
            CompletionEvent::TextDelta {
                text: "Answer first.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningDelta {
                text: "thinking".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "thinking harder".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(4, 6, 5, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({ "model": MODEL, "input": "Think.", "reasoning": { "effort": "high" } });
    let (status, body, _) = post(&h, "/v1/responses", &payload).await;
    assert_eq!(status, 200);
    let types: Vec<&str> = body["output"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["type"].as_str().unwrap())
        .collect();
    assert_eq!(types, vec!["message", "reasoning"]);
    assert_eq!(
        body["output"][1]["summary"],
        json!([{ "type": "summary_text", "text": "thinking harder" }])
    );
    assert_eq!(body["usage"]["output_tokens"], 11);

    let h2 = boot(Arc::new(default_script)).await;
    for (choice, expected) in [
        (json!("auto"), "auto"),
        (json!("none"), "none"),
        (json!("required"), "required"),
        (
            json!({ "type": "function", "name": "lookup" }),
            "function:lookup",
        ),
        (
            json!({ "type": "function", "function": { "name": "lookup" } }),
            "function:lookup",
        ),
    ] {
        let payload = json!({
            "model": MODEL,
            "input": "Use.",
            "tools": [{ "type": "function", "name": "lookup" }],
            "tool_choice": choice
        });
        let (status, body, _) = post(&h2, "/v1/responses", &payload).await;
        assert_eq!(status, 200, "{choice}");
        assert_eq!(body["tool_choice"], expected);
    }
    let (status, body, _) = post(
        &h2,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "Use.", "tools": [{ "type": "function", "name": "lookup" }], "tool_choice": "bogus" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "unsupported_parameter");
    assert_eq!(error_of(&body)["param"], "tool_choice");
}

#[tokio::test]
async fn responses_rejects_empty_tool_names_and_named_choice() {
    let h = boot(Arc::new(default_script)).await;
    for payload in [
        json!({ "model": MODEL, "input": "hi", "tools": [{ "type": "function", "name": "" }] }),
        json!({
            "model": MODEL,
            "input": "hi",
            "tools": [{ "type": "function", "name": "" }, { "type": "function", "name": "ok" }]
        }),
    ] {
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 400, "{payload}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{payload}");
        assert_eq!(error_of(&body)["param"], "tools.0.name", "{payload}");
        assert_eq!(
            error_of(&body)["message"],
            "Too small: expected string to have >=1 characters",
            "{payload}"
        );
        let (status, body, _) = post(&h, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(status, 400, "{payload}");
        assert_eq!(error_of(&body)["param"], "tools.0.name", "{payload}");
    }
    for choice in [
        json!({ "type": "function", "name": "" }),
        json!({ "type": "function", "function": { "name": "" } }),
    ] {
        let payload = json!({
            "model": MODEL,
            "input": "hi",
            "tools": [{ "type": "function", "name": "lookup" }],
            "tool_choice": choice
        });
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 400, "{choice}");
        assert_eq!(error_of(&body)["code"], "unsupported_parameter", "{choice}");
        assert_eq!(error_of(&body)["param"], "tool_choice", "{choice}");
    }
    assert!(h.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn responses_validation_unsupported_null_and_input_paths() {
    let h = boot(Arc::new(default_script)).await;
    for (field, value, param) in [
        ("logprobs", json!(true), "logprobs"),
        ("top_logprobs", json!(3), "top_logprobs"),
        ("modalities", json!(["text", "audio"]), "modalities"),
        ("audio", json!({ "voice": "alloy" }), "audio"),
        ("prediction", json!({ "type": "content" }), "prediction"),
        ("store", json!(true), "store"),
        ("web_search_options", json!({}), "web_search_options"),
        ("functions", json!([{ "name": "lookup" }]), "functions"),
        ("function_call", json!("auto"), "function_call"),
        (
            "previous_response_id",
            json!("resp_x"),
            "previous_response_id",
        ),
        ("include", json!(["reasoning.encrypted_content"]), "include"),
        ("max_tool_calls", json!(1), "max_tool_calls"),
        ("prompt_cache_key", json!("k"), "prompt_cache_key"),
        ("safety_identifier", json!("s"), "safety_identifier"),
        ("conversation", json!("conv_1"), "conversation"),
        ("prompt", json!({ "id": "p" }), "prompt"),
        ("background", json!(true), "background"),
        (
            "tools",
            json!([{ "type": "function", "name": "lookup", "strict": true }]),
            "tools.strict",
        ),
        (
            "text",
            json!({ "format": { "type": "json_schema", "name": "a", "schema": {}, "strict": true } }),
            "text.format.strict",
        ),
        (
            "reasoning",
            json!({ "effort": "banana" }),
            "reasoning.effort",
        ),
    ] {
        let mut payload = responses_payload();
        payload[field] = value;
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 400, "{field}");
        assert_eq!(error_of(&body)["param"], param, "{field}");
    }
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "previous_response_id": "resp_x" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "unsupported_parameter");
    assert!(error_of(&body)["message"]
        .as_str()
        .unwrap()
        .contains("resend the full `input`"));

    let accepted = json!({
        "model": MODEL,
        "input": "hi",
        "store": false,
        "include": [],
        "modalities": ["text"],
        "function_call": "none",
        "functions": [],
        "logprobs": false,
        "instructions": null,
        "stream": null,
        "temperature": null,
        "top_p": null,
        "max_output_tokens": null,
        "metadata": null,
        "parallel_tool_calls": null,
        "truncation": null,
        "tools": null,
        "tool_choice": null,
        "text": null,
        "reasoning": null,
        "user": null,
        "max_tool_calls": null,
        "prompt_cache_key": null,
        "safety_identifier": null,
        "conversation": null,
        "prompt": null,
        "background": false
    });
    let (status, _, _) = post(&h, "/v1/responses", &accepted).await;
    assert_eq!(status, 200);

    for (input, param) in [
        (json!([]), "input"),
        (json!(""), "input"),
        (json!("   "), "input"),
        (json!([{ "role": "user", "content": 5 }]), "input.0.content"),
        (
            json!([{ "type": "function_call_output", "call_id": "c1", "output": 5 }]),
            "input.0.output",
        ),
        (
            json!([{ "type": "reasoning", "summary": 5 }]),
            "input.0.summary",
        ),
        (
            json!([{ "type": "function_call", "call_id": "c1" }]),
            "input.0.name",
        ),
        (json!([{ "type": "bogus", "id": "x" }]), "input.0.type"),
        (json!([null]), "input.0"),
        (json!([{ "role": "user", "content": "   " }]), "input"),
    ] {
        let payload = json!({ "model": MODEL, "input": input });
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 400, "{input}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{input}");
        assert_eq!(error_of(&body)["param"], param, "{input}");
    }
    let (status, body, _) = post(&h, "/v1/responses", &json!({ "model": "", "input": "hi" })).await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "model");
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "truncation": "sometimes" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "truncation");
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "text": { "verbosity": "loud" } }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "text.verbosity");
}

#[tokio::test]
async fn responses_reasoning_input_round_trip_and_truncation_auto() {
    let h = boot(Arc::new(default_script)).await;
    let reasoning = json!({
        "type": "reasoning",
        "id": "rs_0123456789abcdef",
        "summary": [{ "type": "summary_text", "text": "thought" }],
        "content": [{ "type": "reasoning_text", "text": "thought" }],
        "encrypted_content": null
    });
    let (status, _, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": [reasoning, { "role": "user", "content": "Next." }] }),
    )
    .await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap()[0].clone();
    assert_eq!(request.messages.len(), 1);
    assert_eq!(request.messages[0].text, "Next.");

    let mut models = default_models();
    for model in &mut models {
        if model.model_id == "big-pickle" {
            model.limit = ModelLimit {
                context: 100,
                input: None,
                output: 20,
            };
        }
    }
    let h2 = boot_with(Arc::new(default_script), &[], models, false).await;
    let old = "old ".repeat(120);
    let payload = json!({
        "model": "opencode/big-pickle",
        "input": [{ "role": "user", "content": old }, { "role": "user", "content": "latest" }],
        "truncation": "auto"
    });
    let (status, body, _) = post(&h2, "/v1/responses", &payload).await;
    assert_eq!(status, 200);
    assert_eq!(body["truncation"], "auto");
    assert_eq!(body["x_opencode"]["dropped_input_items"], 1);
    let sent = h2.runs.lock().unwrap()[0].clone();
    assert_eq!(sent.messages.len(), 1);
    assert_eq!(sent.messages[0].text, "latest");

    let (status, _headers, stream_text) = post_json(
        &h2,
        "/v1/responses",
        &json!({ "model": "opencode/big-pickle", "input": [{ "role": "user", "content": "one" }, { "role": "user", "content": "two" }], "truncation": "auto", "stream": true }),
        &[],
    )
    .await;
    assert_eq!(status, 200);
    let frames = sse_json(&stream_text);
    let terminal = &frames.last().unwrap().1["response"];
    assert_eq!(terminal["truncation"], "auto");
    assert_eq!(terminal["x_opencode"]["dropped_input_items"], 0);
}

#[tokio::test]
async fn responses_media_mapping_and_all_errors_before_model_resolution() {
    let h = boot(Arc::new(default_script)).await;
    let audio_model = "opencode/mimo-v2.6-flash-free";
    let payload = json!({
        "model": audio_model,
        "input": [{
            "role": "user",
            "content": [
                { "type": "input_text", "text": "transcribe this" },
                { "type": "input_audio", "input_audio": { "data": "QUJDREVGR0g=", "format": "mp3" } },
                { "type": "input_image", "image_url": format!("data:image/png;base64,{PNG_BASE64}") }
            ]
        }, { "role": "user", "content": [{ "type": "input_file", "file_url": "data:application/pdf;base64,JVBERi0=" }] }]
    });
    let (status, _, _) = post(&h, "/v1/responses", &payload).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap()[0].clone();
    let attachments = request.messages[0].attachments.as_ref().unwrap();
    assert_eq!(attachments[0].mime, "audio/mpeg");
    assert_eq!(
        attachments[0].kind,
        opencode_api::types::AttachmentKind::Audio
    );
    assert_eq!(attachments[1].mime, "image/png");
    let pdf = request.messages[1].attachments.as_ref().unwrap();
    assert_eq!(pdf[0].mime, "application/pdf");

    let output_media = json!({
        "model": audio_model,
        "input": [
            { "role": "user", "content": "Hi" },
            { "type": "function_call_output", "call_id": "call_1", "output": [
                { "type": "input_text", "text": "see" },
                { "type": "input_image", "image_url": format!("data:image/png;base64,{PNG_BASE64}") }
            ]}
        ]
    });
    let (status, _, _) = post(&h, "/v1/responses", &output_media).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        request.messages[1].role,
        opencode_api::types::MessageRole::Tool
    );
    assert_eq!(request.messages[1].tool_call_id.as_deref(), Some("call_1"));
    assert!(request.messages[1].text.contains("[image: image/png]"));
    assert_eq!(
        request.messages[2].role,
        opencode_api::types::MessageRole::User
    );
    assert_eq!(request.messages[2].attachments.as_ref().unwrap().len(), 1);

    for (item, code) in [
        (
            json!({ "type": "input_image", "file_id": "file-abc" }),
            "unsupported_file_reference",
        ),
        (json!({ "type": "input_file" }), "invalid_request"),
    ] {
        let payload = json!({ "model": "opencode/does-not-exist", "input": [{ "role": "user", "content": [item] }] });
        let (status, body, _) = post(&h, "/v1/responses", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["code"], code);
    }
    for (content, code) in [
        (
            json!({ "type": "input_image", "file_id": "file-abc" }),
            "unsupported_file_reference",
        ),
        (json!({ "type": "input_file" }), "invalid_request"),
    ] {
        let payload = json!({ "model": "opencode/does-not-exist", "input": [{ "role": "user", "content": [content] }] });
        let (status, body, _) = post(&h, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["code"], code);
    }
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": [{ "role": "user", "content": "look" }, { "role": "assistant", "content": [{ "type": "input_image", "image_url": "data:image/png;base64,AAAA" }] }] }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");
    assert_eq!(error_of(&body)["param"], "input");
}

#[tokio::test]
async fn responses_streaming_event_sequence_and_identity() {
    let h = boot(Arc::new(|request| {
        let u = usage(6, 10, 2, 0, 0);
        vec![
            CompletionEvent::Start {
                session_id: "ses_stream".to_string(),
                message_id: "msg_stream".to_string(),
                model: request.model.clone(),
                variant: Some("high".to_string()),
                agent: Some("build".to_string()),
                reused_session: true,
                reasoning_enabled: true,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            CompletionEvent::ReasoningDelta {
                text: "think".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "think".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::TextDelta {
                text: "He".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextDelta {
                text: "llo".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ToolCalls {
                calls: vec![opencode_api::types::ToolCall {
                    id: "call_9".to_string(),
                    name: "lookup".to_string(),
                    arguments: "{\"q\":\"y\"}".to_string(),
                }],
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: u,
                message_id: "msg_stream".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "input": "Stream please.",
        "stream": true,
        "reasoning": { "effort": "high" }
    });
    let (status, headers, text) = post_json(&h, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("text/event-stream"));
    let parsed = sse_json(&text);
    for (index, (event, json)) in parsed.iter().enumerate() {
        assert_eq!(event.as_deref(), json["type"].as_str());
        assert_eq!(json["sequence_number"], index as u64);
    }
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        vec![
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.reasoning_summary_part.added",
            "response.reasoning_summary_text.delta",
            "response.output_item.added",
            "response.content_part.added",
            "response.output_text.delta",
            "response.output_text.delta",
            "response.reasoning_summary_text.done",
            "response.reasoning_summary_part.done",
            "response.output_item.done",
            "response.output_text.done",
            "response.content_part.done",
            "response.output_item.done",
            "response.output_item.added",
            "response.function_call_arguments.delta",
            "response.function_call_arguments.done",
            "response.output_item.done",
            "response.completed",
        ]
    );
    let created = &parsed[0].1["response"];
    let in_progress = &parsed[1].1["response"];
    for head in [created, in_progress] {
        assert_eq!(head["status"], "in_progress");
        assert_eq!(head["output"], json!([]));
        assert_eq!(head["x_opencode"]["session_id"], "ses_stream");
        assert_eq!(head["x_opencode"]["agent"], "build");
        assert_eq!(head["x_opencode"]["variant"], "high");
        assert_eq!(head["x_opencode"]["reused_session"], true);
    }
    let completed = &parsed.last().unwrap().1["response"];
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["output_text"], "Hello");
    let output_types: Vec<&str> = completed["output"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["type"].as_str().unwrap())
        .collect();
    assert_eq!(output_types, vec!["reasoning", "message", "function_call"]);
    assert_eq!(completed["output"][2]["arguments"], "{\"q\":\"y\"}");
    assert_eq!(completed["x_opencode"]["session_id"], "ses_stream");
    assert_eq!(
        completed["usage"]["output_tokens_details"]["reasoning_tokens"],
        2
    );
    assert_eq!(completed["created_at"], created["created_at"]);
    let deltas: Vec<&Value> = parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.output_text.delta")
        .map(|(_, json)| &json["delta"])
        .collect();
    assert_eq!(deltas, vec![&json!("He"), &json!("llo")]);
    for (_, json) in parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.output_text.delta")
    {
        assert_eq!(json["output_index"], 1);
    }
    let done_items: Vec<&Value> = parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.output_item.done")
        .map(|(_, json)| &json["item"])
        .collect();
    assert_eq!(done_items.len(), 3);
    assert_eq!(done_items[0]["type"], "reasoning");
    assert_eq!(done_items[1]["type"], "message");
    assert_eq!(done_items[2]["type"], "function_call");
    assert_eq!(
        h.ctx
            .metrics
            .active_streams
            .get(&[("surface", "openai.responses")]),
        0.0
    );
}

#[tokio::test]
async fn responses_streaming_incomplete_cancelled_failed_and_prestream() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::ContentFilter,
                usage: usage(2, 3, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({ "model": MODEL, "input": "Go.", "stream": true });
    let (status, _, text) = post_json(&h, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    assert!(types.contains(&"response.incomplete"));
    assert!(!types.contains(&"response.completed"));
    let final_response = &parsed.last().unwrap().1["response"];
    assert_eq!(final_response["status"], "incomplete");
    assert_eq!(
        final_response["incomplete_details"],
        json!({ "reason": "content_filter" })
    );
    assert_eq!(final_response["output"][0]["status"], "incomplete");

    let h2 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Cancelled,
                usage: usage(2, 1, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(&h2, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    assert!(types.contains(&"response.incomplete"));
    let final_response = &parsed.last().unwrap().1["response"];
    assert_eq!(final_response["status"], "cancelled");
    assert_eq!(final_response["x_opencode"]["interrupted"], true);
    assert_eq!(final_response["output"][0]["status"], "incomplete");

    let h3 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::Error {
                error: ApiError::new(
                    502,
                    opencode_api::errors::ErrorKind::UpstreamError,
                    "boom",
                    Default::default(),
                ),
                usage: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(&h3, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        types,
        vec![
            "response.created",
            "response.in_progress",
            "response.failed",
            "error"
        ]
    );
    let failed = &parsed[2].1["response"];
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["usage"], Value::Null);
    assert_eq!(
        failed["error"],
        json!({ "code": "upstream_error", "message": "boom" })
    );
    let error_frame = &parsed[3].1;
    assert_eq!(error_frame["code"], "upstream_error");
    assert_eq!(error_frame["message"], "boom");
    assert_eq!(error_frame["param"], Value::Null);

    let h4 = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "partial".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                usage: usage(3, 2, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let (status, _, text) = post_json(&h4, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    assert_eq!(types.last().unwrap(), &"error");
    assert_eq!(types[types.len() - 2], "response.failed");
    let failed = &parsed[types.len() - 2].1["response"];
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["output_text"], "partial");
    assert_eq!(
        failed["error"],
        json!({ "code": "upstream_error", "message": "The upstream completion ended with an error." })
    );
    assert_eq!(parsed.last().unwrap().1["type"], "error");

    let prestream = boot(Arc::new(|_| {
        vec![CompletionEvent::Error {
            error: ApiError::unavailable("OpenCode event stream is not connected.")
                .with_code("event_stream_unavailable"),
            usage: None,
            cost: None,
        }]
    }))
    .await;
    let (status, headers, text) = post_json(&prestream, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 503);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    assert!(!text.contains("response.created"));
}

#[tokio::test]
async fn responses_streaming_consolidated_text_reasoning_and_text_only() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "Hello".to_string(),
                ordinal: 0,
            },
            CompletionEvent::TextEnd {
                text: "Hello, the whole answer!".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(2, 9, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({ "model": MODEL, "input": "Go.", "stream": true });
    let (status, _, text) = post_json(&h, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let deltas: Vec<String> = parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.output_text.delta")
        .map(|(_, json)| json["delta"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(deltas, vec!["Hello", ", the whole answer!"]);
    let final_response = &parsed.last().unwrap().1["response"];
    assert_eq!(final_response["output_text"], "Hello, the whole answer!");

    let h2 = boot(Arc::new(|request| {
        let mut start = start_event(request);
        if let CompletionEvent::Start {
            reasoning_enabled, ..
        } = &mut start
        {
            *reasoning_enabled = true;
        }
        vec![
            start,
            CompletionEvent::ReasoningEnd {
                text: "summary only".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(4, 3, 5, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({ "model": MODEL, "input": "Think.", "stream": true, "reasoning": { "effort": "low" } });
    let (status, _, text) = post_json(&h2, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let deltas: Vec<String> = parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.reasoning_summary_text.delta")
        .map(|(_, json)| json["delta"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(deltas, vec!["summary only"]);
    let types: Vec<&str> = parsed
        .iter()
        .map(|(_, json)| json["type"].as_str().unwrap())
        .collect();
    let text_done = types
        .iter()
        .position(|value| *value == "response.reasoning_summary_text.done")
        .unwrap();
    let part_done = types
        .iter()
        .position(|value| *value == "response.reasoning_summary_part.done")
        .unwrap();
    let completed = types
        .iter()
        .position(|value| *value == "response.completed")
        .unwrap();
    assert!(text_done < part_done && part_done < completed);
    let final_response = &parsed.last().unwrap().1["response"];
    assert_eq!(final_response["output"].as_array().unwrap().len(), 1);
    assert_eq!(final_response["output"][0]["type"], "reasoning");
    assert_eq!(
        final_response["output"][0]["summary"],
        json!([{ "type": "summary_text", "text": "summary only" }])
    );
}

#[tokio::test]
async fn responses_streaming_text_then_reasoning_output_indexes() {
    let h = boot(Arc::new(|request| {
        let mut start = start_event(request);
        if let CompletionEvent::Start {
            reasoning_enabled, ..
        } = &mut start
        {
            *reasoning_enabled = true;
        }
        vec![
            start,
            CompletionEvent::TextDelta {
                text: "Answer first.".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningDelta {
                text: "thinking".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningDelta {
                text: " harder".to_string(),
                ordinal: 0,
            },
            CompletionEvent::ReasoningEnd {
                text: "thinking harder".to_string(),
                ordinal: 0,
                message_id: None,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(4, 6, 5, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: None,
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "input": "Think.",
        "stream": true,
        "reasoning": { "effort": "high" }
    });
    let (status, _, text) = post_json(&h, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let mut message_index = None;
    let mut reasoning_index = None;
    for (_, json) in &parsed {
        if json["type"] == "response.output_item.added" {
            match json["item"]["type"].as_str().unwrap() {
                "message" => {
                    assert!(message_index.is_none());
                    message_index = Some(json["output_index"].as_u64().unwrap());
                }
                "reasoning" => {
                    assert!(reasoning_index.is_none());
                    reasoning_index = Some(json["output_index"].as_u64().unwrap());
                }
                _ => {}
            }
        }
    }
    assert_eq!(message_index, Some(0));
    assert_eq!(reasoning_index, Some(1));
    for (_, json) in &parsed {
        if let Some(item_id) = json["item_id"].as_str() {
            if item_id.starts_with("msg_") {
                assert_eq!(json["output_index"], 0);
            } else if item_id.starts_with("rs_") {
                assert_eq!(json["output_index"], 1);
            }
        }
    }
    let final_response = &parsed.last().unwrap().1["response"];
    let output_types: Vec<&str> = final_response["output"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["type"].as_str().unwrap())
        .collect();
    assert_eq!(output_types, vec!["message", "reasoning"]);
    assert_eq!(final_response["output_text"], "Answer first.");
    let done_indexes: Vec<u64> = parsed
        .iter()
        .filter(|(_, json)| json["type"] == "response.output_item.done")
        .map(|(_, json)| json["output_index"].as_u64().unwrap())
        .collect();
    assert_eq!(done_indexes, vec![0, 1]);
}

// -------------------------------------------------------------- input tokens ---

#[tokio::test]
async fn input_tokens_estimate_growth_cjk_and_validation() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "big-pickle", "input": "Hello world, this is a prompt." }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["object"], "response.input_tokens");
    assert!(body["input_tokens"].as_u64().unwrap() > 0);
    assert_eq!(
        body["x_opencode"],
        json!({ "estimated": true, "method": "mixed" })
    );
    let (_, short, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "big-pickle", "input": "one two" }),
    )
    .await;
    let (_, long, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": "big-pickle",
            "instructions": "Answer in one sentence.",
            "input": [
                { "role": "user", "content": [{ "type": "input_text", "text": "What is the weather in Hanoi today?" }] },
                { "type": "function_call", "call_id": "call_1", "name": "get_weather", "arguments": "{\"city\":\"Hanoi\"}" },
                { "type": "function_call_output", "call_id": "call_1", "output": "31 degrees and humid" }
            ]
        }),
    )
    .await;
    assert!(long["input_tokens"].as_u64().unwrap() > short["input_tokens"].as_u64().unwrap());
    let (_, with_tool, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": "big-pickle",
            "input": "What is the weather in Hanoi today?",
            "tools": [{ "type": "function", "name": "get_weather", "description": "weather", "parameters": { "type": "object" } }]
        }),
    )
    .await;
    let (_, without_tool, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "big-pickle", "input": "What is the weather in Hanoi today?" }),
    )
    .await;
    assert!(
        with_tool["input_tokens"].as_u64().unwrap()
            > without_tool["input_tokens"].as_u64().unwrap()
    );

    let (_, latin, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "big-pickle", "input": "abcd" }),
    )
    .await;
    let (_, cjk, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "big-pickle", "input": "日本語のプロンプト" }),
    )
    .await;
    assert!(latin["input_tokens"].as_u64().unwrap() < cjk["input_tokens"].as_u64().unwrap());

    let (status, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "input": "hello" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");
    let (status, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": "does-not-exist", "input": "hello" }),
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(error_of(&body)["code"], "model_not_found");
    for payload in [
        json!({ "model": "big-pickle" }),
        json!({ "model": "big-pickle", "input": "" }),
        json!({ "model": "big-pickle", "input": [] }),
    ] {
        let (status, body, _) = post(&h, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["code"], "invalid_request");
        assert_eq!(error_of(&body)["param"], "input");
    }
    for (extra, param) in [
        (
            json!({ "tools": [{ "type": "function", "name": "lookup", "strict": true }] }),
            "tools.strict",
        ),
        (
            json!({ "previous_response_id": "resp_1" }),
            "previous_response_id",
        ),
        (json!({ "store": true }), "store"),
        (
            json!({ "text": { "format": { "type": "json_schema", "name": "a", "schema": {}, "strict": true } } }),
            "text.format.strict",
        ),
        (
            json!({ "reasoning": { "effort": "banana" } }),
            "reasoning.effort",
        ),
    ] {
        let mut payload = json!({ "model": MODEL, "input": "hello" });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        let (status, body, _) = post(&h, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(status, 400);
        assert_eq!(error_of(&body)["param"], param);
    }
    let refused = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": [{ "role": "user", "content": [{ "type": "refusal", "refusal": "x".repeat(400) }] }], "instructions": null, "tools": null }),
    )
    .await;
    assert_eq!(refused.0, 200);
    assert!(refused.1["input_tokens"].as_u64().unwrap() > 1);
}

fn b64_zeros(bytes: usize) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(vec![7u8; bytes])
}

#[tokio::test]
async fn input_tokens_media_heuristics_and_budget() {
    let h = boot(Arc::new(default_script)).await;
    let text_only = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": "Describe" }),
    )
    .await
    .1;
    let image_data = format!("data:image/png;base64,{}", b64_zeros(150_000));
    let (status, with_image, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": MODEL,
            "input": [{ "role": "user", "content": [
                { "type": "input_text", "text": "Describe" },
                { "type": "input_image", "image_url": image_data }
            ]}]
        }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(with_image["x_opencode"]["method"], "mixed+media");
    assert_eq!(with_image["x_opencode"]["estimated"], true);
    assert_eq!(with_image["x_opencode"]["breakdown"]["image"], 285);
    assert_eq!(with_image["x_opencode"]["breakdown"]["media"], 285);
    assert_eq!(
        with_image["x_opencode"]["breakdown"]["prompt"],
        text_only["input_tokens"]
    );
    assert_eq!(
        with_image["input_tokens"].as_u64().unwrap(),
        text_only["input_tokens"].as_u64().unwrap() + 285
    );
    assert_eq!(
        with_image["x_opencode"]["breakdown"]["total"],
        with_image["input_tokens"]
    );

    let document = {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(vec![b'a'; 3000])
    };
    let (_, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": MODEL,
            "input": [{ "role": "user", "content": [
                { "type": "input_text", "text": "Read" },
                { "type": "input_file", "filename": "notes.txt", "file_data": format!("data:text/plain;base64,{document}") }
            ]}]
        }),
    )
    .await;
    assert_eq!(body["x_opencode"]["breakdown"]["document"], 750);
    assert_eq!(body["x_opencode"]["breakdown"]["media"], 750);

    let audio = {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(vec![1u8; 7500])
    };
    let video = format!("data:video/mp4;base64,{}", b64_zeros(15000));
    let (_, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": MODEL,
            "input": [{ "role": "user", "content": [
                { "type": "input_text", "text": "Listen" },
                { "type": "input_audio", "input_audio": { "data": audio, "format": "wav" } },
                { "type": "video_url", "video_url": video }
            ]}]
        }),
    )
    .await;
    assert_eq!(body["x_opencode"]["breakdown"]["audio"], 10);
    assert_eq!(body["x_opencode"]["breakdown"]["video"], 20);
    assert_eq!(body["x_opencode"]["breakdown"]["media"], 30);

    let remote = json!({
        "model": MODEL,
        "input": [{ "role": "user", "content": [
            { "type": "input_image", "image_url": "https://example.com/never-fetched.png" },
            { "type": "input_file", "filename": "report.pdf", "file_url": "https://example.com/report.pdf" },
            { "type": "video_url", "video_url": { "url": "https://example.com/clip.mp4" } }
        ]}]
    });
    let first = post(&h, "/v1/responses/input_tokens", &remote).await.1;
    let second = post(&h, "/v1/responses/input_tokens", &remote).await.1;
    assert_eq!(first["x_opencode"]["breakdown"]["image"], 1024);
    assert_eq!(first["x_opencode"]["breakdown"]["document"], 4096);
    assert_eq!(first["x_opencode"]["breakdown"]["video"], 16384);
    assert_eq!(second["input_tokens"], first["input_tokens"]);

    let fco = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({
            "model": MODEL,
            "input": [
                { "role": "user", "content": "Hi" },
                { "type": "function_call_output", "call_id": "call_1", "output": [{ "type": "input_image", "image_url": format!("data:image/png;base64,{}", b64_zeros(150_000)) }] }
            ]
        }),
    )
    .await
    .1;
    assert_eq!(fco["x_opencode"]["breakdown"]["image"], 285);
    assert_eq!(
        fco["input_tokens"].as_u64().unwrap(),
        fco["x_opencode"]["breakdown"]["prompt"].as_u64().unwrap() + 285
    );

    let h_cap = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_ATTACHMENTS", "1")],
        default_models(),
        false,
    )
    .await;
    let image = json!({ "type": "input_image", "image_url": format!("data:image/png;base64,{}", b64_zeros(750)) });
    let capped = post(
        &h_cap,
        "/v1/responses/input_tokens",
        &json!({
            "model": MODEL,
            "input": [{ "role": "user", "content": [
                { "type": "input_text", "text": "Compare" }, image, image
            ]}]
        }),
    )
    .await
    .1;
    assert_eq!(capped["x_opencode"]["breakdown"]["image"], 86);
    assert_eq!(capped["x_opencode"]["breakdown"]["media"], 86);

    let reasoning = json!({
        "type": "reasoning",
        "id": "rs_1",
        "summary": [{ "type": "summary_text", "text": "hidden thought ".repeat(80) }],
        "content": [{ "type": "reasoning_text", "text": "more hidden thought ".repeat(80) }]
    });
    let plain = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": [{ "role": "user", "content": "hello there" }] }),
    )
    .await
    .1;
    let with_reasoning = post(&h, "/v1/responses/input_tokens", &json!({ "model": MODEL, "input": [reasoning, { "role": "user", "content": "hello there" }] })).await.1;
    assert_eq!(plain["input_tokens"], with_reasoning["input_tokens"]);
    let only_reasoning = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": [reasoning] }),
    )
    .await;
    assert_eq!(only_reasoning.0, 400);
    assert_eq!(error_of(&only_reasoning.1)["param"], "input");
}

#[tokio::test]
async fn input_tokens_validates_inline_media_like_responses() {
    let h = boot(Arc::new(default_script)).await;
    let media_model = "opencode/mimo-v2.6-flash-free";
    let payloads = vec![
        json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [
                { "type": "input_image", "image_url": "data:image/png;base64,!!!" }
            ] }]
        }),
        json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [
                { "type": "input_image", "image_url": "data:image/png;base64," }
            ] }]
        }),
        json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [
                { "type": "input_image", "image_url": "data:image/png;base64,A" }
            ] }]
        }),
        json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [
                { "type": "input_file", "filename": "notes.txt", "file_data": "!!!" }
            ] }]
        }),
        json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [
                { "type": "input_audio", "input_audio": { "data": "!!!", "format": "wav" } }
            ] }]
        }),
        json!({
            "model": media_model,
            "input": [
                { "role": "user", "content": "Hi" },
                { "type": "function_call_output", "call_id": "call_1", "output": [
                    { "type": "input_image", "image_url": "data:image/png;base64,!!!" }
                ] }
            ]
        }),
    ];
    for payload in payloads {
        let (response_status, response_body, _) = post(&h, "/v1/responses", &payload).await;
        let (tokens_status, tokens_body, _) =
            post(&h, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(response_status, 400, "{payload}");
        assert_eq!(tokens_status, response_status, "{payload}");
        assert_eq!(
            error_of(&tokens_body)["code"],
            error_of(&response_body)["code"],
            "{payload}"
        );
        assert_eq!(
            error_of(&tokens_body)["param"],
            error_of(&response_body)["param"],
            "{payload}"
        );
        assert_eq!(error_of(&tokens_body)["param"], "input", "{payload}");
    }
    assert!(h.runs.lock().unwrap().is_empty());

    let small = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_ATTACHMENT_BYTES", "64")],
        default_models(),
        false,
    )
    .await;
    for content in [
        json!({ "type": "input_image", "image_url": format!("data:image/png;base64,{}", b64_zeros(200)) }),
        json!({ "type": "input_file", "filename": "notes.txt", "file_data": "A".repeat(200) }),
        json!({ "type": "input_audio", "input_audio": { "data": "A".repeat(200), "format": "wav" } }),
    ] {
        let payload = json!({
            "model": media_model,
            "input": [{ "role": "user", "content": [content] }]
        });
        let (response_status, response_body, _) = post(&small, "/v1/responses", &payload).await;
        let (tokens_status, tokens_body, _) =
            post(&small, "/v1/responses/input_tokens", &payload).await;
        assert_eq!(response_status, 400, "{payload}");
        assert_eq!(tokens_status, response_status, "{payload}");
        assert_eq!(
            error_of(&tokens_body)["code"],
            "attachment_too_large",
            "{payload}"
        );
        assert_eq!(
            error_of(&tokens_body)["code"],
            error_of(&response_body)["code"],
            "{payload}"
        );
        assert_eq!(error_of(&tokens_body)["param"], "input", "{payload}");
    }
    assert!(small.runs.lock().unwrap().is_empty());

    // Remote URLs are estimated without ever being fetched.
    let remote = json!({
        "model": media_model,
        "input": [{ "role": "user", "content": [
            { "type": "input_image", "image_url": "http://127.0.0.1:1/never-fetched.png" }
        ] }]
    });
    let (status, body, _) = post(&h, "/v1/responses/input_tokens", &remote).await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["breakdown"]["image"], 1024);
    assert!(h.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_json_uses_framework_error_code() {
    let h = boot(Arc::new(default_script)).await;
    let response = h
        .client
        .post(format!("http://{}/v1/chat/completions", h.addr))
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .expect("request");
    assert_eq!(response.status().as_u16(), 400);
    let body: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_JSON_BODY");
    assert_eq!(
        error_of(&body)["message"],
        "The request could not be processed."
    );
}

#[tokio::test]
async fn audio_prototype_names_are_ordinary_formats_and_undeclared_fields_do_not_leak() {
    let h = boot(Arc::new(default_script)).await;
    let audio_model = "opencode/mimo-v2.6-flash-free";
    let chat = post(
        &h,
        "/v1/chat/completions",
        &json!({
            "model": audio_model,
            "messages": [{ "role": "user", "content": [{ "type": "input_audio", "input_audio": { "data": "AAAA", "format": "constructor" } }] }]
        }),
    )
    .await;
    assert_eq!(chat.0, 200);
    let responses = post(
        &h,
        "/v1/responses",
        &json!({
            "model": audio_model,
            "input": [{ "role": "user", "content": [{ "type": "input_audio", "input_audio": { "data": "AAAA", "format": "constructor" } }] }]
        }),
    )
    .await;
    assert_eq!(responses.0, 200);

    // Undeclared generation knobs are stripped by the surface schema and never
    // reported as unapplied.
    let (status, body, _) = post(
        &h,
        "/v1/completions",
        &json!({ "model": MODEL, "prompt": "hi", "max_completion_tokens": 5, "max_output_tokens": 6, "service_tier": "flex" }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["unapplied"], json!(["service_tier"]));
    let (status, body, _) = post(
        &h,
        "/v1/responses",
        &json!({ "model": MODEL, "input": "hi", "max_tokens": 5, "max_completion_tokens": 6, "temperature": 0.2 }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["x_opencode"]["unapplied"], json!(["temperature"]));
    let (status, body, _) = post(
        &h,
        "/v1/chat/completions",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": "hi" }], "max_output_tokens": 55, "temperature": 0.5 }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        body["x_opencode"]["unapplied"],
        json!(["temperature", "max_output_tokens"])
    );
}

#[tokio::test]
async fn input_tokens_propagates_tool_choice_errors() {
    let h = boot(Arc::new(default_script)).await;
    let (status, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": "hello", "tool_choice": "required" }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");
    assert_eq!(error_of(&body)["param"], "tool_choice");
    let (status, body, _) = post(
        &h,
        "/v1/responses/input_tokens",
        &json!({ "model": MODEL, "input": "hello", "tools": [{ "type": "function", "name": "lookup" }], "tool_choice": { "type": "function", "name": "missing" } }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "tool_choice");
}

#[tokio::test]
async fn responses_streamed_echo_instructions_unapplied_and_cost() {
    let h = boot(Arc::new(|request| {
        vec![
            start_event(request),
            CompletionEvent::TextDelta {
                text: "Hello".to_string(),
                ordinal: 0,
            },
            CompletionEvent::End {
                finish_reason: FinishReason::Stop,
                usage: usage(12, 4, 0, 0, 0),
                message_id: "msg_test".to_string(),
                raw_finish: None,
                cost: Some(0.25),
            },
        ]
    }))
    .await;
    let payload = json!({
        "model": MODEL,
        "input": "hi",
        "stream": true,
        "instructions": "Be terse.",
        "temperature": 0.3,
        "seed": 7,
        "max_output_tokens": 64
    });
    let (status, _headers, text) = post_json(&h, "/v1/responses", &payload, &[]).await;
    assert_eq!(status, 200);
    let parsed = sse_json(&text);
    let created = &parsed[0].1["response"];
    let completed = &parsed.last().unwrap().1["response"];
    for response in [created, completed] {
        assert_eq!(response["instructions"], "Be terse.");
        assert_eq!(
            response["x_opencode"]["unapplied"],
            json!(["temperature", "seed", "max_output_tokens"])
        );
    }
    assert!(created["x_opencode"].get("cost").is_none());
    assert_eq!(completed["x_opencode"]["cost"], 0.25);
    assert_eq!(completed["usage"]["total_tokens"], 16);
}

#[tokio::test]
async fn chat_records_attachment_omission_metric() {
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_ATTACHMENTS", "1")],
        default_models(),
        false,
    )
    .await;
    let image = json!({ "type": "image_url", "image_url": { "url": format!("data:image/png;base64,{PNG_BASE64}") } });
    let (status, _, _) = post(
        &h,
        "/v1/chat/completions",
        &json!({ "model": MODEL, "messages": [{ "role": "user", "content": [{ "type": "text", "text": "compare" }, image, image] }] }),
    )
    .await;
    assert_eq!(status, 200);
    assert!(
        h.ctx
            .metrics
            .attachment_omissions
            .get(&[("reason", "count")])
            >= 1.0
    );
}

#[tokio::test]
async fn models_released_seconds_fallbacks() {
    let mut seconds = default_models();
    seconds[0].time.released = 1_700_000_000;
    let h = boot_with(Arc::new(default_script), &[], seconds, false).await;
    let (_, body, _) = get(&h, "/v1/models/big-pickle").await;
    assert_eq!(body["created"], 1_700_000_000);

    let mut zero = default_models();
    zero[0].time.released = 0;
    let h2 = boot_with(Arc::new(default_script), &[], zero, false).await;
    let before = opencode_api::adapter::openai::shared::unix_seconds();
    let (_, body, _) = get(&h2, "/v1/models/big-pickle").await;
    let after = opencode_api::adapter::openai::shared::unix_seconds();
    let created = body["created"].as_u64().unwrap();
    assert!(created >= before && created <= after);
}

#[tokio::test]
async fn responses_empty_file_data_falls_back_to_file_url() {
    // The URL is a data URI here so the test stays offline; the point is that an
    // empty `file_data` does not shadow `file_url`.
    let h = boot(Arc::new(default_script)).await;
    let payload = json!({
        "model": MODEL,
        "input": [{ "role": "user", "content": [
            { "type": "input_text", "text": "read" },
            { "type": "input_file", "file_data": "", "file_url": format!("data:image/png;base64,{PNG_BASE64}") }
        ]}]
    });
    let (status, _, _) = post(&h, "/v1/responses", &payload).await;
    assert_eq!(status, 200);
    let request = h.runs.lock().unwrap()[0].clone();
    let attachment = &request.messages[0].attachments.as_ref().unwrap()[0];
    assert_eq!(attachment.mime, "image/png");
}

async fn post_raw(
    h: &Harness,
    path: &str,
    body: &[u8],
    content_type: Option<&str>,
) -> (u16, Value, String) {
    let mut request = h
        .client
        .post(format!("http://{}{path}", h.addr))
        .body(body.to_vec());
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = request.send().await.expect("request");
    let status = response.status().as_u16();
    let text = response.text().await.expect("body");
    let json = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, json, text)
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

#[tokio::test]
async fn nested_nulls_are_rejected_like_zod() {
    let h = boot(Arc::new(default_script)).await;
    let cases: Vec<(&str, Value, &str, &str)> = vec![
        (
            "/v1/chat/completions",
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "reasoning": { "effort": null } }),
            "reasoning.effort",
            "Invalid input: expected string, received null (at reasoning.effort)",
        ),
        (
            "/v1/chat/completions",
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }], "stream_options": { "include_usage": null } }),
            "stream_options.include_usage",
            "Invalid input: expected boolean, received null (at stream_options.include_usage)",
        ),
        (
            "/v1/completions",
            json!({ "model": MODEL, "prompt": "hi", "stream_options": { "include_usage": null } }),
            "stream_options.include_usage",
            "Invalid input: expected boolean, received null (at stream_options.include_usage)",
        ),
        (
            "/v1/responses",
            json!({ "model": MODEL, "input": "hi", "reasoning": { "effort": null } }),
            "reasoning.effort",
            "Invalid input: expected string, received null",
        ),
    ];
    for (path, payload, param, message) in cases {
        let (status, body, _) = post(&h, path, &payload).await;
        assert_eq!(status, 400, "{path} {payload}");
        assert_eq!(
            error_of(&body)["code"],
            "invalid_request",
            "{path} {payload}"
        );
        assert_eq!(error_of(&body)["param"], param, "{path} {payload}");
        assert_eq!(error_of(&body)["message"], message, "{path} {payload}");
    }
    assert!(h.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn validation_messages_and_params_match_zod_exactly() {
    let h = boot(Arc::new(default_script)).await;
    let chat = |extra: Value| {
        let mut payload =
            json!({ "model": MODEL, "messages": [{ "role": "user", "content": "Hi" }] });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        payload
    };
    let comp = |extra: Value| {
        let mut payload = json!({ "model": MODEL, "prompt": "hi" });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        payload
    };
    let resp = |extra: Value| {
        let mut payload = json!({ "model": MODEL, "input": "hi" });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        payload
    };
    let cases: Vec<(&str, Value, &str, &str)> = vec![
        // Chat
        ("/v1/chat/completions", chat(json!({ "response_format": { "type": "xml" } })), "response_format", "Invalid input (at response_format)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [{ "role": "user", "content": [{ "type": "text", "text": 5 }] }] }), "messages.0.content", "Invalid input (at messages.0.content)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [{ "role": "user", "content": 5 }] }), "messages.0.content", "Invalid input (at messages.0.content)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [{ "role": "user", "content": [{ "type": "image_url", "image_url": { "url": "data:image/png;base64,AAAA", "detail": 5 } }] }] }), "messages.0.content", "Invalid input (at messages.0.content)"),
        ("/v1/chat/completions", chat(json!({ "function_call": { "name": "" } })), "function_call.name", "Too small: expected string to have >=1 characters (at function_call.name)"),
        ("/v1/chat/completions", chat(json!({ "function_call": {} })), "function_call", "Invalid input (at function_call)"),
        ("/v1/chat/completions", chat(json!({ "tool_choice": { "type": "function", "function": { "name": "" } } })), "tool_choice.function.name", "Too small: expected string to have >=1 characters (at tool_choice.function.name)"),
        ("/v1/chat/completions", chat(json!({ "tool_choice": "bogus" })), "tool_choice", "Invalid input (at tool_choice)"),
        ("/v1/chat/completions", chat(json!({ "stop": [5] })), "stop", "Invalid input (at stop)"),
        ("/v1/chat/completions", chat(json!({ "stop": 5 })), "stop", "Invalid input (at stop)"),
        ("/v1/chat/completions", json!({ "messages": [{ "role": "user", "content": "Hi" }] }), "model", "Invalid input: expected string, received undefined (at model)"),
        ("/v1/chat/completions", json!({ "model": MODEL }), "messages", "Invalid input: expected array, received undefined (at messages)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [] }), "messages", "Too small: expected array to have >=1 items (at messages)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [{ "role": "bogus", "content": "hi" }] }), "messages.0.role", "Invalid option: expected one of \"system\"|\"developer\"|\"user\"|\"assistant\"|\"tool\" (at messages.0.role)"),
        ("/v1/chat/completions", chat(json!({ "tools": [{ "type": "function", "function": { "name": "ping", "parameters": "oops" } }] })), "tools.0.function.parameters", "Invalid input: expected record, received string (at tools.0.function.parameters)"),
        ("/v1/chat/completions", chat(json!({ "tools": [{ "type": "computer", "function": { "name": "ping" } }] })), "tools.0.type", "Invalid input: expected \"function\" (at tools.0.type)"),
        ("/v1/chat/completions", chat(json!({ "tools": [{ "type": "function" }] })), "tools.0.function", "Invalid input: expected object, received undefined (at tools.0.function)"),
        ("/v1/chat/completions", chat(json!({ "n": "1" })), "n", "Invalid input: expected number, received string (at n)"),
        ("/v1/chat/completions", json!({ "model": MODEL, "messages": [{ "role": "assistant", "tool_calls": [{ "type": "function", "function": { "name": "" } }] }] }), "messages.0.tool_calls.0.function.name", "Too small: expected string to have >=1 characters (at messages.0.tool_calls.0.function.name)"),
        // Legacy completions
        ("/v1/completions", comp(json!({ "prompt": [5] })), "prompt", "Invalid input (at prompt)"),
        ("/v1/completions", comp(json!({ "stop": [5] })), "stop", "Invalid input (at stop)"),
        ("/v1/completions", comp(json!({ "function_call": { "name": "" } })), "function_call.name", "Too small: expected string to have >=1 characters (at function_call.name)"),
        ("/v1/completions", comp(json!({ "logprobs": "yes" })), "logprobs", "Invalid input (at logprobs)"),
        ("/v1/completions", json!({ "prompt": "hi" }), "model", "Invalid input: expected string, received undefined (at model)"),
        ("/v1/completions", json!({ "model": MODEL }), "prompt", "Invalid input (at prompt)"),
        // Responses
        ("/v1/responses", resp(json!({ "model": "" })), "model", "Too small: expected string to have >=1 characters"),
        ("/v1/responses", resp(json!({ "input": [] })), "input", "Too small: expected array to have >=1 items"),
        ("/v1/responses", resp(json!({ "input": "" })), "input", "`input` must contain non-whitespace text."),
        ("/v1/responses", resp(json!({ "input": "   " })), "input", "`input` must contain non-whitespace text."),
        ("/v1/responses", json!({ "model": MODEL }), "input", "Invalid input: expected string, received undefined"),
        ("/v1/responses", json!({ "input": "hi" }), "model", "Invalid input: expected string, received undefined"),
        ("/v1/responses", resp(json!({ "input": [{ "role": "user", "content": [{ "type": "input_text", "text": 5 }] }] })), "input.0.content", "Invalid input: expected string, received array (at input.0.content)"),
        ("/v1/responses", resp(json!({ "input": [{ "role": "user", "content": 5 }] })), "input.0.content", "Invalid input: expected string, received number (at input.0.content)"),
        ("/v1/responses", resp(json!({ "input": [null] })), "input.0", "Invalid input: expected object, received null (at input.0)"),
        ("/v1/responses", resp(json!({ "function_call": { "name": "" } })), "function_call.name", "Too small: expected string to have >=1 characters"),
        ("/v1/responses", resp(json!({ "tools": [{ "type": "function", "name": "x", "strict": null }] })), "tools.0.strict", "Invalid input: expected boolean, received null"),
        ("/v1/responses", resp(json!({ "tools": [{ "name": "x" }] })), "tools.0.type", "Invalid input: expected \"function\""),
        ("/v1/responses", resp(json!({ "tools": [{ "type": "function", "name": "x", "parameters": [] }] })), "tools.0.parameters", "Invalid input: expected record, received array"),
        ("/v1/responses", resp(json!({ "metadata": [] })), "metadata", "Invalid input: expected record, received array"),
        ("/v1/responses", resp(json!({ "text": { "format": { "type": "xml" } } })), "text.format.type", "Invalid option: expected one of \"text\"|\"json_object\"|\"json_schema\""),
        ("/v1/responses", resp(json!({ "truncation": "sometimes" })), "truncation", "Invalid option: expected one of \"auto\"|\"disabled\""),
        ("/v1/responses", resp(json!({ "text": { "verbosity": "loud" } })), "text.verbosity", "Invalid option: expected one of \"low\"|\"medium\"|\"high\""),
        ("/v1/responses", resp(json!({ "reasoning": { "summary": "loud" } })), "reasoning.summary", "Invalid option: expected one of \"auto\"|\"concise\"|\"detailed\""),
        ("/v1/responses", resp(json!({ "input": [{ "content": "hi" }] })), "input.0.role", "Invalid option: expected one of \"user\"|\"assistant\"|\"system\"|\"developer\" (at input.0.role)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": "function_call", "name": "x" }] })), "input.0.call_id", "Invalid input: expected string, received undefined (at input.0.call_id)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": "function_call_output", "call_id": "c", "output": 5 }] })), "input.0.output", "Invalid input: expected string, received number (at input.0.output)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": "item_reference" }] })), "input.0.id", "Invalid input: expected string, received undefined (at input.0.id)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": "reasoning", "summary": [{ "type": 5 }] }] })), "input.0.summary.0.type", "Invalid input: expected string, received number (at input.0.summary.0.type)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": "reasoning", "encrypted_content": 5 }] })), "input.0.encrypted_content", "Invalid input: expected string, received number (at input.0.encrypted_content)"),
        ("/v1/responses", resp(json!({ "input": [{ "type": 5, "role": "user", "content": "hi" }] })), "input.0.type", "Invalid input: expected \"message\" (at input.0.type)"),
        ("/v1/responses", resp(json!({ "input": [5] })), "input.0", "Invalid input: expected object, received number (at input.0)"),
    ];
    for (path, payload, param, message) in cases {
        let (status, body, _) = post(&h, path, &payload).await;
        assert_eq!(status, 400, "{path} {payload}");
        assert_eq!(
            error_of(&body)["code"],
            "invalid_request",
            "{path} {payload}"
        );
        assert_eq!(error_of(&body)["param"], param, "{path} {payload}");
        assert_eq!(error_of(&body)["message"], message, "{path} {payload}");
    }
    assert!(h.runs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fastify_body_framing_matches_oracle() {
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_MAX_BODY_BYTES", "1024")],
        default_models(),
        false,
    )
    .await;
    let valid_chat = serde_json::to_vec(&chat_payload(MODEL)).unwrap();
    let valid_responses = serde_json::to_vec(&responses_payload()).unwrap();

    // Missing content-type with a body is an unsupported media type.
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", &valid_chat, None).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");
    assert_eq!(
        error_of(&body)["message"],
        "The request could not be processed."
    );
    let (status, body, _) = post_raw(&h, "/v1/embeddings", &valid_chat, None).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");

    // text/plain is parsed as a string: JSON-shaped bodies are not objects.
    for path in [
        "/v1/chat/completions",
        "/v1/completions",
        "/v1/responses",
        "/v1/responses/input_tokens",
    ] {
        let (status, body, _) = post_raw(&h, path, &valid_chat, Some("text/plain")).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{path}");
        assert_eq!(
            error_of(&body)["message"],
            "Invalid input: expected object, received string",
            "{path}"
        );
        assert_eq!(error_of(&body)["param"], Value::Null, "{path}");
    }
    let (status, _, _) = post_raw(&h, "/v1/embeddings", &valid_chat, Some("text/plain")).await;
    assert_eq!(status, 501);
    let (status, _, _) = post_raw(&h, "/v1/chat/completions", b"", Some("text/plain")).await;
    assert_eq!(status, 400);
    let (status, body, _) =
        post_raw(&h, "/v1/responses", b"", Some("text/plain; charset=utf-8")).await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");

    // application/json with an empty body.
    for path in [
        "/v1/chat/completions",
        "/v1/completions",
        "/v1/responses",
        "/v1/responses/input_tokens",
        "/v1/embeddings",
    ] {
        let (status, body, _) = post_raw(&h, path, b"", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(
            error_of(&body)["code"],
            "FST_ERR_CTP_EMPTY_JSON_BODY",
            "{path}"
        );
        assert_eq!(
            error_of(&body)["message"],
            "The request could not be processed."
        );
    }

    // Malformed JSON on every body-reading OpenAI handler, including embeddings.
    for path in [
        "/v1/chat/completions",
        "/v1/completions",
        "/v1/responses",
        "/v1/responses/input_tokens",
        "/v1/embeddings",
    ] {
        let (status, body, _) = post_raw(&h, path, b"{", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(
            error_of(&body)["code"],
            "FST_ERR_CTP_INVALID_JSON_BODY",
            "{path}"
        );
    }

    // Unsupported content types are 415 regardless of the body.
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", b"", Some("text/html")).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");
    let (status, body, _) = post_raw(
        &h,
        "/v1/chat/completions",
        b"{\"a\":1}",
        Some("application/vnd.test+json"),
    )
    .await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");

    // Oversized JSON is 413; a missing content type is still 415.
    let oversized = serde_json::to_vec(&json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "x".repeat(2_000) }]
    }))
    .unwrap();
    let (status, body, _) = post_raw(
        &h,
        "/v1/chat/completions",
        &oversized,
        Some("application/json"),
    )
    .await;
    assert_eq!(status, 413);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_BODY_TOO_LARGE");
    assert_eq!(
        error_of(&body)["message"],
        "The request could not be processed."
    );
    let (status, body, _) =
        post_raw(&h, "/v1/embeddings", &oversized, Some("application/json")).await;
    assert_eq!(status, 413);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_BODY_TOO_LARGE");
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", &oversized, None).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");

    // Missing content type with no body stays an absent body for every handler.
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", b"", None).await;
    assert_eq!(status, 400);
    assert_eq!(
        error_of(&body)["message"],
        "Invalid input: expected object, received undefined"
    );
    let (status, body, _) = post_raw(&h, "/v1/responses", b"", None).await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["param"], "model");
    let (status, _, _) = post_raw(&h, "/v1/embeddings", b"", None).await;
    assert_eq!(status, 501);

    // Content-type matching is case-insensitive, parameterised and accepts a BOM.
    let (status, _, _) = post_raw(
        &h,
        "/v1/chat/completions",
        &valid_chat,
        Some("Application/JSON; charset=utf-8"),
    )
    .await;
    assert_eq!(status, 200);
    let mut bom = vec![0xEF, 0xBB, 0xBF];
    bom.extend_from_slice(&valid_chat);
    let (status, _, _) = post_raw(&h, "/v1/chat/completions", &bom, Some("application/json")).await;
    assert_eq!(status, 200);
    let (status, _, _) = post_raw(
        &h,
        "/v1/responses",
        &valid_responses,
        Some("application/json"),
    )
    .await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn body_stream_errors_are_not_reported_as_oversize() {
    let stream = futures_util::stream::iter(vec![Err::<axum::body::Bytes, std::io::Error>(
        std::io::Error::new(std::io::ErrorKind::ConnectionReset, "peer went away"),
    )]);
    let body = axum::body::Body::from_stream(stream);
    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(body)
        .unwrap();
    let error = opencode_api::adapter::openai::shared::read_json_body(request, 1024)
        .await
        .expect_err("stream error");
    assert_eq!(error.status, 500);
    assert_eq!(error.code, "internal_error");
    assert_ne!(error.code, "FST_ERR_CTP_BODY_TOO_LARGE");
}

#[tokio::test]
async fn chat_lazy_head_matches_oracle_open_conditions() {
    let error_event = CompletionEvent::Error {
        error: ApiError::unavailable("not connected").with_code("event_stream_unavailable"),
        usage: None,
        cost: None,
    };
    let native = CompletionEvent::NativeTool {
        activity: opencode_api::types::NativeToolActivity {
            id: "tool_1".to_string(),
            name: "bash".to_string(),
            status: opencode_api::types::NativeToolStatus::Called,
            input: None,
            error: None,
        },
    };
    let payload = |stop: Option<&str>| {
        let mut payload = json!({
            "model": MODEL,
            "messages": [{ "role": "user", "content": "Hi" }],
            "stream": true
        });
        if let Some(stop) = stop {
            payload["stop"] = json!(stop);
        }
        payload
    };

    // Native tools with exposure disabled never open the writer.
    let first_error = error_event.clone();
    let h = boot(Arc::new(move |_| vec![native.clone(), first_error.clone()])).await;
    let (status, headers, text) = post_json(&h, "/v1/chat/completions", &payload(None), &[]).await;
    assert_eq!(status, 503);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    assert!(!text.contains("data:"));
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(error_of(&body)["code"], "event_stream_unavailable");

    // Empty tool-call arrays do not open the writer either.
    let empty_calls = CompletionEvent::ToolCalls { calls: Vec::new() };
    let err = error_event.clone();
    let h = boot(Arc::new(move |_| vec![empty_calls.clone(), err.clone()])).await;
    let (status, _, text) = post_json(&h, "/v1/chat/completions", &payload(None), &[]).await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // A TextDelta entirely withheld by the stop filter does not open the writer.
    let withheld = CompletionEvent::TextDelta {
        text: " wor".to_string(),
        ordinal: 0,
    };
    let err = error_event.clone();
    let h = boot(Arc::new(move |_| vec![withheld.clone(), err.clone()])).await;
    let (status, _, text) =
        post_json(&h, "/v1/chat/completions", &payload(Some(" world")), &[]).await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // A leading usage event does not open the writer; the following error is HTTP.
    let err = error_event.clone();
    let h = boot(Arc::new(move |_| {
        vec![
            CompletionEvent::Usage {
                usage: usage(1, 1, 0, 0, 0),
            },
            err.clone(),
        ]
    }))
    .await;
    let (status, _, text) = post_json(&h, "/v1/chat/completions", &payload(None), &[]).await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // End(error) without a prior open event keeps the real HTTP 502 status.
    let h = boot(Arc::new(|_| {
        vec![CompletionEvent::End {
            finish_reason: FinishReason::Error,
            usage: usage(1, 1, 0, 0, 0),
            message_id: "msg_test".to_string(),
            raw_finish: None,
            cost: None,
        }]
    }))
    .await;
    let (status, headers, text) = post_json(&h, "/v1/chat/completions", &payload(None), &[]).await;
    assert_eq!(status, 502);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("application/json"));
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(error_of(&body)["code"], "upstream_error");

    // With exposure enabled the native event opens the writer and the error is
    // reported in-band.
    let native = CompletionEvent::NativeTool {
        activity: opencode_api::types::NativeToolActivity {
            id: "tool_1".to_string(),
            name: "bash".to_string(),
            status: opencode_api::types::NativeToolStatus::Called,
            input: None,
            error: None,
        },
    };
    let err = error_event;
    let h = boot_with(
        Arc::new(move |_| vec![native.clone(), err.clone()]),
        &[("OPENCODE_EXPOSE_NATIVE_TOOLS", "true")],
        default_models(),
        false,
    )
    .await;
    let (status, headers, text) = post_json(&h, "/v1/chat/completions", &payload(None), &[]).await;
    assert_eq!(status, 200);
    assert!(headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .contains("text/event-stream"));
    let frames = sse_frames(&text);
    assert!(frames
        .iter()
        .any(|(event, _)| event.as_deref() == Some("opencode.tool_call")));
    assert_eq!(
        sse_json(&text).last().unwrap().1["error"]["code"],
        "event_stream_unavailable"
    );
}

#[tokio::test]
async fn completions_lazy_head_matches_oracle_open_conditions() {
    let error_event = CompletionEvent::Error {
        error: ApiError::unavailable("not connected").with_code("event_stream_unavailable"),
        usage: None,
        cost: None,
    };
    let payload = |stop: Option<&str>| {
        let mut payload = json!({ "model": MODEL, "prompt": "hi", "stream": true });
        if let Some(stop) = stop {
            payload["stop"] = json!(stop);
        }
        payload
    };

    let cases: Vec<Vec<CompletionEvent>> = vec![
        // Ignored reasoning deltas never open the legacy writer.
        vec![
            CompletionEvent::ReasoningDelta {
                text: "think".to_string(),
                ordinal: 0,
            },
            error_event.clone(),
        ],
        // Empty tool-call arrays do not open it.
        vec![
            CompletionEvent::ToolCalls { calls: Vec::new() },
            error_event.clone(),
        ],
        // Native tools are ignored by the legacy surface.
        vec![
            CompletionEvent::NativeTool {
                activity: opencode_api::types::NativeToolActivity {
                    id: "tool_1".to_string(),
                    name: "bash".to_string(),
                    status: opencode_api::types::NativeToolStatus::Called,
                    input: None,
                    error: None,
                },
            },
            error_event.clone(),
        ],
    ];
    for events in cases {
        let label = format!("{events:?}");
        let h = boot(Arc::new(move |_| events.clone())).await;
        let (status, headers, text) = post_json(&h, "/v1/completions", &payload(None), &[]).await;
        assert_eq!(status, 503, "{label}");
        assert!(headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .contains("application/json"));
        assert!(!text.contains("data:"));
    }

    // Withheld text keeps the error as a real HTTP status.
    let withheld = CompletionEvent::TextDelta {
        text: " wor".to_string(),
        ordinal: 0,
    };
    let err = error_event.clone();
    let h = boot(Arc::new(move |_| vec![withheld.clone(), err.clone()])).await;
    let (status, _, text) = post_json(&h, "/v1/completions", &payload(Some(" world")), &[]).await;
    assert_eq!(status, 503);
    assert!(!text.contains("data:"));

    // End(error) without a prior open event is a real HTTP 502.
    let h = boot(Arc::new(|_| {
        vec![CompletionEvent::End {
            finish_reason: FinishReason::Error,
            usage: usage(1, 1, 0, 0, 0),
            message_id: "msg_test".to_string(),
            raw_finish: None,
            cost: None,
        }]
    }))
    .await;
    let (status, _, text) = post_json(&h, "/v1/completions", &payload(None), &[]).await;
    assert_eq!(status, 502);
    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(error_of(&body)["code"], "upstream_error");

    // A start event opens the writer, so a following error is in-band.
    let err = error_event;
    let h = boot(Arc::new(move |request| {
        vec![start_event(request), err.clone()]
    }))
    .await;
    let (status, _, text) = post_json(&h, "/v1/completions", &payload(None), &[]).await;
    assert_eq!(status, 200);
    assert_eq!(
        sse_json(&text).last().unwrap().1["error"]["code"],
        "event_stream_unavailable"
    );
}

#[tokio::test]
async fn adapter_errors_emit_central_log_events() {
    // 4xx: debug "request rejected" with code, message and the reqId child field.
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    let payload = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "n": 2
    });
    let (status, _, _) = post(&h, "/v1/chat/completions", &payload).await;
    assert_eq!(status, 400);
    let records = log_records(&h);
    let rejected = find_log(&records, "request rejected").expect("request rejected log");
    assert_eq!(rejected["level"], 20);
    assert_eq!(rejected["code"], "invalid_request");
    assert_eq!(
        rejected["message"],
        "Only `n: 1` is supported by this gateway."
    );
    let req_id = rejected["reqId"].as_str().expect("reqId").to_string();
    assert!(!req_id.is_empty());
    assert!(find_log(&records, "request failed").is_none());

    // Framework body error also uses the central debug event.
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    let response = h
        .client
        .post(format!("http://{}/v1/chat/completions", h.addr))
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .expect("request");
    assert_eq!(response.status().as_u16(), 400);
    let records = log_records(&h);
    let rejected = find_log(&records, "request rejected").expect("framework rejected log");
    assert_eq!(rejected["level"], 20);
    assert_eq!(rejected["code"], "FST_ERR_CTP_INVALID_JSON_BODY");
    assert_eq!(rejected["message"], "The request could not be processed.");
    assert!(!rejected["reqId"].as_str().unwrap().is_empty());

    // 5xx: error "request failed" with the safe ApiError serializer and code.
    let h = boot_with(
        Arc::new(|request| {
            vec![
                start_event(request),
                CompletionEvent::End {
                    finish_reason: FinishReason::Error,
                    usage: usage(1, 1, 0, 0, 0),
                    message_id: "msg_test".to_string(),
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
    let (status, _, _) = post(&h, "/v1/chat/completions", &chat_payload(MODEL)).await;
    assert_eq!(status, 502);
    let records = log_records(&h);
    let failed = find_log(&records, "request failed").expect("request failed log");
    assert_eq!(failed["level"], 50);
    assert_eq!(failed["code"], "upstream_error");
    assert_eq!(failed["err"]["type"], "ApiError");
    assert_eq!(
        failed["err"]["message"],
        "The upstream completion ended with an error."
    );
    assert_eq!(failed["err"]["code"], "upstream_error");
    assert_eq!(failed["err"]["status"], 502);
    assert_eq!(failed["err"]["kind"], "upstream_error");
    assert!(failed["err"].get("upstreamBody").is_none());
    assert!(failed["err"].get("details").is_none());
    assert!(!failed["reqId"].as_str().unwrap().is_empty());
    assert!(find_log(&records, "request rejected").is_none());

    // Embeddings logs its own debug event plus the central 501 error event.
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    let (status, body, _) = post(
        &h,
        "/v1/embeddings",
        &json!({ "model": "text-embedding-3-small", "input": "hello" }),
    )
    .await;
    assert_eq!(status, 501);
    assert_eq!(error_of(&body)["code"], "not_implemented_error");
    let records = log_records(&h);
    let own = find_log(
        &records,
        "embeddings request rejected: unsupported by OpenCode",
    )
    .expect("embeddings debug log");
    assert_eq!(own["surface"], "openai.embeddings");
    let failed = find_log(&records, "request failed").expect("embeddings error log");
    assert_eq!(failed["level"], 50);
    assert_eq!(failed["code"], "not_implemented_error");
    assert!(!failed["reqId"].as_str().unwrap().is_empty());

    // Malformed embeddings JSON fails before the handler logs its own event.
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    let response = h
        .client
        .post(format!("http://{}/v1/embeddings", h.addr))
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .expect("request");
    assert_eq!(response.status().as_u16(), 400);
    let records = log_records(&h);
    assert!(find_log(
        &records,
        "embeddings request rejected: unsupported by OpenCode"
    )
    .is_none());
    let rejected = find_log(&records, "request rejected").expect("embeddings framework log");
    assert_eq!(rejected["code"], "FST_ERR_CTP_INVALID_JSON_BODY");
}

#[tokio::test]
async fn request_id_extension_is_shared_with_runner_and_logs() {
    let h = boot_with(
        Arc::new(default_script),
        &[("OPENCODE_LOG_LEVEL", "debug")],
        default_models(),
        false,
    )
    .await;
    async fn inject_request_id(
        mut request: axum::extract::Request,
        next: axum::middleware::Next,
    ) -> axum::response::Response {
        request
            .extensions_mut()
            .insert(opencode_api::context::RequestId("req-ext-123".to_string()));
        next.run(request).await
    }
    let app = register_openai_chat_routes(Router::new())
        .layer(axum::middleware::from_fn(inject_request_id))
        .with_state(h.ctx.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = reqwest::Client::new();
    let valid = chat_payload(MODEL);
    let response = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&valid).unwrap())
        .send()
        .await
        .expect("valid request");
    assert_eq!(response.status().as_u16(), 200);
    let ids = h.request_ids.lock().unwrap().clone();
    assert_eq!(ids, vec![Some("req-ext-123".to_string())]);

    let invalid = json!({
        "model": MODEL,
        "messages": [{ "role": "user", "content": "Hi" }],
        "n": 2
    });
    let response = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(serde_json::to_vec(&invalid).unwrap())
        .send()
        .await
        .expect("invalid request");
    assert_eq!(response.status().as_u16(), 400);
    let records = log_records(&h);
    let rejected = find_log(&records, "request rejected").expect("rejected log");
    assert_eq!(rejected["reqId"], "req-ext-123");
    assert_eq!(
        h.runs.lock().unwrap().len(),
        1,
        "validation must not run the model"
    );

    // Without the extension the safe x-request-id header is the fallback id.
    let (status, _headers, _) = post_json(
        &h,
        "/v1/chat/completions",
        &valid,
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
        "/v1/chat/completions",
        &invalid,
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
async fn explicit_json_null_and_empty_content_type_match_oracle() {
    let h = boot(Arc::new(default_script)).await;

    // An explicit JSON null is not the same as an absent body: chat and legacy
    // completions report `received null` instead of `received undefined`.
    let (status, body, _) = post_raw(
        &h,
        "/v1/chat/completions",
        b"null",
        Some("application/json"),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");
    assert_eq!(error_of(&body)["param"], Value::Null);
    assert_eq!(
        error_of(&body)["message"],
        "Invalid input: expected object, received null"
    );
    let (status, body, _) =
        post_raw(&h, "/v1/completions", b"null", Some("application/json")).await;
    assert_eq!(status, 400);
    assert_eq!(error_of(&body)["code"], "invalid_request");
    assert_eq!(error_of(&body)["param"], Value::Null);
    assert_eq!(
        error_of(&body)["message"],
        "Invalid input: expected object, received null"
    );

    // Responses/input_tokens coerce null like absent (`request.body ?? {}`), so
    // the missing model is reported.
    for path in ["/v1/responses", "/v1/responses/input_tokens"] {
        let (status, body, _) = post_raw(&h, path, b"null", Some("application/json")).await;
        assert_eq!(status, 400, "{path}");
        assert_eq!(error_of(&body)["code"], "invalid_request", "{path}");
        assert_eq!(error_of(&body)["param"], "model", "{path}");
        assert_eq!(
            error_of(&body)["message"],
            "Invalid input: expected string, received undefined",
            "{path}"
        );
    }
    let (status, body, _) = post_raw(&h, "/v1/embeddings", b"null", Some("application/json")).await;
    assert_eq!(status, 501);
    assert_eq!(error_of(&body)["code"], "not_implemented_error");

    // Absent body remains `undefined` on chat/completions.
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", b"", None).await;
    assert_eq!(status, 400);
    assert_eq!(
        error_of(&body)["message"],
        "Invalid input: expected object, received undefined"
    );
    let (status, body, _) = post_raw(&h, "/v1/completions", b"", None).await;
    assert_eq!(status, 400);
    assert_eq!(
        error_of(&body)["message"],
        "Invalid input: expected object, received undefined"
    );

    // A present-but-empty Content-Type header is unsupported media type even
    // when the body is empty; it is not the same as a missing header.
    for path in [
        "/v1/chat/completions",
        "/v1/completions",
        "/v1/responses",
        "/v1/responses/input_tokens",
        "/v1/embeddings",
    ] {
        let (status, body, _) = post_raw(&h, path, b"", Some("")).await;
        assert_eq!(status, 415, "{path}");
        assert_eq!(
            error_of(&body)["code"],
            "FST_ERR_CTP_INVALID_MEDIA_TYPE",
            "{path}"
        );
        assert_eq!(
            error_of(&body)["message"],
            "The request could not be processed.",
            "{path}"
        );
    }
    let (status, body, _) = post_raw(&h, "/v1/chat/completions", b"{}", Some("")).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");
    // Whitespace/semicolon-only media types are unsupported too.
    let (status, body, _) =
        post_raw(&h, "/v1/chat/completions", b"", Some("; charset=utf-8")).await;
    assert_eq!(status, 415);
    assert_eq!(error_of(&body)["code"], "FST_ERR_CTP_INVALID_MEDIA_TYPE");
}
