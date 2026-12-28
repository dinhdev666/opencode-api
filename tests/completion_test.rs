//! Completion orchestrator core: scripted upstream tests.
//!
//! Every test drives a real `OpencodeClient`, `EventHub`, `ModelRegistry` and
//! `SessionStore` against a loopback fake OpenCode server; no live CLI or
//! external network is involved.
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use url::Url;

use opencode_api::config::{load_config_from, Config, LogLevel, PermissionRule};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::Metrics;
use opencode_api::types::{
    Attachment, AttachmentKind, CollectedCompletion, CompletionEvent, FinishReason,
    InternalMessage, InternalRequest, MessageRole, NativeToolStatus, OutputOrderItem,
    ReasoningRequest, ResponseFormat, ResponseFormatType, Surface, ToolChoice, ToolDefinition,
};
use opencode_api::upstream::client::OpencodeClient;
use opencode_api::upstream::completion::{
    aggregate_completion_events, collect_completion_core, estimate_prompt_tokens,
    render_prompt_preamble, render_prompt_sections, run_completion_core, CompletionDeps,
    CompletionOptions, BRIDGE_DENIED_ACTIONS,
};
use opencode_api::upstream::events::EventHub;
use opencode_api::upstream::models::ModelRegistry;
use opencode_api::upstream::process::{
    EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
};
use opencode_api::upstream::sessions::{AcquireInput, SessionStore};
use opencode_api::CancelToken;

// ------------------------------------------------------------- fake upstream ---

struct FixedUpstream {
    url: Url,
}

#[async_trait]
impl UpstreamControl for FixedUpstream {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        Ok(UpstreamEndpoint {
            url: self.url.clone(),
            password: None,
            source: EndpointSource::Env,
            binary: None,
            pid: None,
            version: None,
            generation: 1,
        })
    }

    fn mark_stale(&self, _reason: &str, _generation: Option<u64>) {}

    fn reprobe(&self, _reason: &str, _generation: Option<u64>) {}

    fn status(&self) -> UpstreamStatus {
        UpstreamStatus {
            ready: true,
            source: Some(EndpointSource::Env),
            url: Some(self.url.to_string()),
            pid: None,
            binary: None,
            last_error: None,
            last_started_at: None,
            stderr_tail: Vec::new(),
        }
    }
}

#[derive(Clone)]
struct PromptCall {
    session_id: String,
    text: String,
    files: Value,
}

enum EventCommand {
    Frame(Value),
    Close,
}

struct HarnessState {
    models: Mutex<Value>,
    create_responses: Mutex<VecDeque<(u16, Value)>>,
    prompt_responses: Mutex<VecDeque<(u16, Value)>>,
    scripts: Mutex<Vec<Vec<Value>>>,
    messages_response: Mutex<(u16, Value)>,
    session_ids: Mutex<VecDeque<String>>,
    create_delay_ms: AtomicU64,
    prompt_delay_ms: AtomicU64,
    messages_delay_ms: AtomicU64,
    event_unavailable: AtomicBool,
    create_payloads: Mutex<Vec<Value>>,
    prompt_calls: Mutex<Vec<PromptCall>>,
    deleted: Mutex<Vec<String>>,
    interrupted: Mutex<Vec<String>>,
    message_requests: Mutex<Vec<String>>,
    event_senders: Mutex<Vec<mpsc::UnboundedSender<EventCommand>>>,
}

impl HarnessState {
    fn new(models: Value) -> Self {
        Self {
            models: Mutex::new(models),
            create_responses: Mutex::new(VecDeque::new()),
            prompt_responses: Mutex::new(VecDeque::new()),
            scripts: Mutex::new(Vec::new()),
            messages_response: Mutex::new((200, json!({ "data": [] }))),
            session_ids: Mutex::new(VecDeque::new()),
            create_delay_ms: AtomicU64::new(0),
            prompt_delay_ms: AtomicU64::new(0),
            messages_delay_ms: AtomicU64::new(0),
            event_unavailable: AtomicBool::new(false),
            create_payloads: Mutex::new(Vec::new()),
            prompt_calls: Mutex::new(Vec::new()),
            deleted: Mutex::new(Vec::new()),
            interrupted: Mutex::new(Vec::new()),
            message_requests: Mutex::new(Vec::new()),
            event_senders: Mutex::new(Vec::new()),
        }
    }

    fn push_frame(&self, frame: Value) {
        let mut senders = self
            .event_senders
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        senders.retain(|sender| sender.send(EventCommand::Frame(frame.clone())).is_ok());
    }

    fn push_frames(&self, session_id: &str, frames: &[Value]) {
        for frame in frames {
            self.push_frame(with_session(frame, session_id));
        }
    }

    fn push_event(&self, session_id: &str, kind: &str, data: Value) {
        self.push_event_created(session_id, kind, None, data);
    }

    fn push_event_created(&self, session_id: &str, kind: &str, created: Option<i64>, data: Value) {
        let mut object = match data {
            Value::Object(map) => map,
            _ => serde_json::Map::new(),
        };
        object.insert(
            "sessionID".to_string(),
            Value::String(session_id.to_string()),
        );
        let mut frame = serde_json::Map::new();
        frame.insert("type".to_string(), Value::String(kind.to_string()));
        frame.insert("data".to_string(), Value::Object(object));
        if let Some(created) = created {
            frame.insert("created".to_string(), Value::from(created));
        }
        self.push_frame(Value::Object(frame));
    }

    fn close_event_stream(&self) {
        let mut senders = self
            .event_senders
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for sender in senders.drain(..) {
            let _ = sender.send(EventCommand::Close);
        }
    }
}

fn with_session(frame: &Value, session_id: &str) -> Value {
    let mut frame = frame.clone();
    if let Some(object) = frame.as_object_mut() {
        let data = object
            .entry("data".to_string())
            .or_insert_with(|| json!({}));
        if let Some(map) = data.as_object_mut() {
            map.entry("sessionID".to_string())
                .or_insert_with(|| Value::String(session_id.to_string()));
        }
    }
    frame
}

fn json_response(status: u16, body: Value) -> Response {
    let code = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (code, Json(body)).into_response()
}

async fn models_handler(State(state): State<Arc<HarnessState>>) -> Response {
    let models = state
        .models
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    json_response(
        200,
        json!({ "location": { "directory": "/tmp" }, "data": models }),
    )
}

async fn provider_handler() -> Response {
    json_response(
        200,
        json!({ "data": [{ "id": "opencode", "name": "OpenCode", "activation": "enabled", "package": "@opencode/ai/providers/openai-compatible" }] }),
    )
}

async fn agent_handler() -> Response {
    json_response(
        200,
        json!({ "data": [
            { "id": "build", "name": "Build", "mode": "primary", "hidden": false, "request": {} },
            { "id": "plan", "name": "Plan", "mode": "primary", "hidden": false, "request": {} }
        ] }),
    )
}

async fn event_handler(State(state): State<Arc<HarnessState>>) -> Response {
    if state.event_unavailable.load(Ordering::SeqCst) {
        return json_response(
            503,
            json!({ "type": "unavailable", "message": "event stream unavailable" }),
        );
    }
    let (sender, receiver) = mpsc::unbounded_channel::<EventCommand>();
    let _ = sender.send(EventCommand::Frame(
        json!({ "type": "server.connected", "data": {} }),
    ));
    state
        .event_senders
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(sender);
    let stream = UnboundedReceiverStream::new(receiver).filter_map(|command| async move {
        match command {
            EventCommand::Frame(frame) => Some(Ok::<Bytes, Infallible>(Bytes::from(format!(
                "data: {}\n\n",
                serde_json::to_string(&frame).unwrap_or_default()
            )))),
            EventCommand::Close => None,
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(stream))
        .expect("build SSE response")
}

async fn create_session_handler(
    State(state): State<Arc<HarnessState>>,
    Json(body): Json<Value>,
) -> Response {
    state
        .create_payloads
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(body);
    let delay = state.create_delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let custom = state
        .create_responses
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pop_front();
    if let Some((status, body)) = custom {
        return json_response(status, body);
    }
    let id = state
        .session_ids
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pop_front()
        .unwrap_or_else(|| "ses_test".to_string());
    json_response(
        200,
        json!({ "data": {
            "id": id,
            "projectID": "p",
            "cost": 0,
            "tokens": { "input": 0, "output": 0, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
            "time": { "created": 0, "updated": 0 },
            "location": { "directory": "/tmp" }
        } }),
    )
}

async fn prompt_handler(
    State(state): State<Arc<HarnessState>>,
    Path(session_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let call_index = {
        let mut calls = state
            .prompt_calls
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let index = calls.len();
        calls.push(PromptCall {
            session_id: session_id.clone(),
            text: body
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            files: body.get("files").cloned().unwrap_or_else(|| json!([])),
        });
        index
    };
    let delay = state.prompt_delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let custom = state
        .prompt_responses
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pop_front();
    if let Some((status, body)) = custom {
        return json_response(status, body);
    }
    let script = {
        let scripts = state
            .scripts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        scripts
            .get(call_index)
            .or_else(|| scripts.last())
            .cloned()
            .unwrap_or_default()
    };
    state.push_frames(&session_id, &script);
    json_response(200, json!({ "data": { "id": "msg_prompt" } }))
}

async fn messages_handler(
    State(state): State<Arc<HarnessState>>,
    Path(session_id): Path<String>,
) -> Response {
    state
        .message_requests
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(session_id);
    let delay = state.messages_delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let (status, body) = state
        .messages_response
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    json_response(status, body)
}

async fn interrupt_handler(
    State(state): State<Arc<HarnessState>>,
    Path(session_id): Path<String>,
) -> Response {
    state
        .interrupted
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(session_id);
    json_response(200, json!({ "data": true }))
}

async fn delete_handler(
    State(state): State<Arc<HarnessState>>,
    Path(session_id): Path<String>,
) -> Response {
    state
        .deleted
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(session_id);
    json_response(200, json!({ "data": true }))
}

async fn fallback_handler() -> Response {
    json_response(404, json!({ "type": "not_found", "message": "no route" }))
}

fn app(state: Arc<HarnessState>) -> Router {
    Router::new()
        .route("/api/model", get(models_handler))
        .route("/api/provider", get(provider_handler))
        .route("/api/agent", get(agent_handler))
        .route("/api/event", get(event_handler))
        .route("/api/session", post(create_session_handler))
        .route("/api/session/{id}/prompt", post(prompt_handler))
        .route("/api/session/{id}/message", get(messages_handler))
        .route("/api/session/{id}/interrupt", post(interrupt_handler))
        .route("/api/session/{id}", delete(delete_handler))
        .fallback(fallback_handler)
        .with_state(state)
}

fn default_models() -> Value {
    let released = 1_792_195_200_000i64;
    let make = |id: &str, name: &str, input: Value, variants: Value| {
        json!({
            "id": id,
            "modelID": id,
            "providerID": "opencode",
            "canonical": "opencode",
            "type": "chat",
            "name": name,
            "capabilities": { "tools": true, "input": input, "output": ["text"], "temperature": true },
            "variants": variants,
            "time": { "released": released },
            "cost": [],
            "status": "active",
            "enabled": true,
            "limit": { "context": 200_000, "output": 8192 }
        })
    };
    json!([
        make("big-pickle", "Big Pickle", json!(["text"]), json!([])),
        make(
            "deepseek-v4.1-flash-free",
            "DeepSeek V4.1 Flash Free",
            json!(["text", "image"]),
            json!([{ "id": "low" }, { "id": "high" }, { "id": "max" }])
        ),
        make(
            "seaglass-alpha-free",
            "Seaglass Alpha Free",
            json!(["text"]),
            json!([
                { "id": "minimal" },
                { "id": "low" },
                { "id": "medium" },
                { "id": "high" },
                { "id": "xhigh" },
                { "id": "max" }
            ])
        ),
        make(
            "mimo-v2.6-flash-free",
            "MiMo-V2.6-Flash Free",
            json!(["text", "image", "audio", "video"]),
            json!([])
        )
    ])
}

#[derive(Clone)]
struct HarnessOptions {
    first_token_timeout_ms: u64,
    request_timeout_ms: u64,
    event_grace_ms: u64,
    queue_max_events: u64,
    session_cache_enabled: bool,
    agent_max_steps: Option<u64>,
    deny_native_tools: bool,
    agent_permissions: Option<Vec<PermissionRule>>,
    max_attachment_bytes: u64,
    max_attachments: u64,
    log_level: LogLevel,
    capture_logs: bool,
}

impl Default for HarnessOptions {
    fn default() -> Self {
        Self {
            first_token_timeout_ms: 5_000,
            request_timeout_ms: 5_000,
            event_grace_ms: 5_000,
            queue_max_events: 10_000,
            session_cache_enabled: true,
            agent_max_steps: None,
            deny_native_tools: true,
            agent_permissions: None,
            max_attachment_bytes: 16 * 1024 * 1024,
            max_attachments: 16,
            log_level: LogLevel::Silent,
            capture_logs: false,
        }
    }
}

struct Harness {
    state: Arc<HarnessState>,
    deps: CompletionDeps,
    metrics: Metrics,
    log_sink: Arc<Mutex<Vec<String>>>,
    server: tokio::task::JoinHandle<()>,
    _temp: Arc<TempDir>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Harness {
    async fn start(options: HarnessOptions) -> Self {
        let temp = Arc::new(tempfile::tempdir().expect("temp dir"));
        let mut env = HashMap::new();
        env.insert(
            "OPENCODE_DATA_DIR".to_string(),
            temp.path().join("data").to_string_lossy().into_owned(),
        );
        env.insert(
            "OPENCODE_WORKDIR".to_string(),
            temp.path().join("work").to_string_lossy().into_owned(),
        );
        env.insert("OPENCODE_API_KEYS".to_string(), "test-key".to_string());
        env.insert("OPENCODE_LOG_LEVEL".to_string(), "silent".to_string());
        let mut config: Config =
            load_config_from(&env, temp.path(), false, |_| {}).expect("test config");
        config.upstream_request_timeout_ms = options.request_timeout_ms;
        config.upstream_first_token_timeout_ms = options.first_token_timeout_ms;
        config.event_grace_ms = options.event_grace_ms;
        config.queue_max_events = options.queue_max_events;
        config.session_cache_enabled = options.session_cache_enabled;
        config.agent_max_steps = options.agent_max_steps;
        config.tool_bridge_deny_native_tools = options.deny_native_tools;
        config.agent_permissions = options.agent_permissions.clone();
        config.max_attachment_bytes = options.max_attachment_bytes;
        config.max_attachments = options.max_attachments;
        config.metrics_enabled = true;
        config.log_level = options.log_level;

        let state = Arc::new(HarnessState::new(default_models()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake upstream");
        let address = listener.local_addr().expect("fake upstream address");
        let router = app(state.clone());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let url = format!("http://{address}");

        let log_sink = Arc::new(Mutex::new(Vec::<String>::new()));
        let log = if options.capture_logs {
            let sink = log_sink.clone();
            Logger::with_sink(&config, move |line| {
                sink.lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(line.to_string());
            })
        } else {
            Logger::new(&config)
        };
        let metrics = Metrics::new(true);
        let upstream = Arc::new(FixedUpstream {
            url: url.parse::<Url>().expect("parse upstream url"),
        });
        let client = OpencodeClient::new(config.clone(), upstream, metrics.clone(), log.clone());
        let models = ModelRegistry::with_logger(
            client.clone(),
            config.clone(),
            metrics.clone(),
            log.clone(),
        );
        let events = EventHub::new(client.clone(), config.clone(), metrics.clone(), log.clone());
        let sessions =
            SessionStore::new(config.clone(), client.clone(), metrics.clone(), log.clone());
        let deps = CompletionDeps {
            client,
            events,
            models,
            sessions,
            config,
            log,
            metrics: metrics.clone(),
        };
        Self {
            state,
            deps,
            metrics,
            log_sink,
            server,
            _temp: temp,
        }
    }

    fn set_scripts(&self, scripts: Vec<Vec<Value>>) {
        *self
            .state
            .scripts
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = scripts;
    }

    fn set_messages_response(&self, status: u16, body: Value) {
        *self
            .state
            .messages_response
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = (status, body);
    }

    fn set_messages_delay(&self, delay_ms: u64) {
        self.state
            .messages_delay_ms
            .store(delay_ms, Ordering::SeqCst);
    }

    fn push_prompt_error(&self, status: u16, body: Value) {
        self.state
            .prompt_responses
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push_back((status, body));
    }

    fn create_payloads(&self) -> Vec<Value> {
        self.state
            .create_payloads
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn prompt_calls(&self) -> Vec<PromptCall> {
        self.state
            .prompt_calls
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn deleted(&self) -> Vec<String> {
        self.state
            .deleted
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn interrupted(&self) -> Vec<String> {
        self.state
            .interrupted
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn message_requests(&self) -> Vec<String> {
        self.state
            .message_requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn logs(&self) -> Vec<String> {
        self.log_sink
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    async fn wait_for_prompt(&self, count: usize) {
        wait_until(
            || self.prompt_calls().len() >= count,
            Duration::from_secs(3),
            "prompt call",
        )
        .await;
    }

    async fn wait_for_create(&self, count: usize) {
        wait_until(
            || self.create_payloads().len() >= count,
            Duration::from_secs(3),
            "create session call",
        )
        .await;
    }

    async fn wait_for_deleted(&self, count: usize) {
        wait_until(
            || self.deleted().len() >= count,
            Duration::from_secs(3),
            "session delete",
        )
        .await;
    }

    async fn wait_for_messages(&self, count: usize) {
        wait_until(
            || self.message_requests().len() >= count,
            Duration::from_secs(4),
            "message reconciliation call",
        )
        .await;
    }

    async fn wait_for_reconnect(&self) {
        wait_until(
            || !self.deps.events.connected(),
            Duration::from_secs(2),
            "event stream disconnect",
        )
        .await;
        wait_until(
            || self.deps.events.connected(),
            Duration::from_secs(3),
            "event stream reconnect",
        )
        .await;
    }

    async fn collect(&self, request: InternalRequest) -> Result<CollectedCompletion, ApiError> {
        collect_completion_core(request, self.deps.clone(), CompletionOptions::default()).await
    }

    fn push_event(&self, session_id: &str, kind: &str, data: Value) {
        self.state.push_event(session_id, kind, data);
    }

    fn push_event_created(&self, session_id: &str, kind: &str, created: i64, data: Value) {
        self.state
            .push_event_created(session_id, kind, Some(created), data);
    }

    fn close_event_stream(&self) {
        self.state.close_event_stream();
    }
}

async fn wait_until<F: Fn() -> bool>(predicate: F, timeout: Duration, label: &str) {
    let started = Instant::now();
    loop {
        if predicate() {
            return;
        }
        if started.elapsed() > timeout {
            panic!("timed out waiting for {label}");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_sessions_empty(harness: &Harness) {
    let started = Instant::now();
    loop {
        if harness.deps.sessions.size().await == 0 {
            return;
        }
        if started.elapsed() > Duration::from_secs(2) {
            panic!("completion left its sticky session record behind");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------- fixtures ---

fn event(kind: &str, data: Value) -> Value {
    json!({ "type": kind, "data": data })
}

fn user(text: &str) -> InternalMessage {
    InternalMessage {
        role: MessageRole::User,
        text: text.to_string(),
        ..Default::default()
    }
}

fn request() -> InternalRequest {
    InternalRequest {
        surface: Surface::OpenAiChat,
        model: "opencode/seaglass-alpha-free".to_string(),
        messages: vec![user("Hello")],
        stream: false,
        tools: Vec::new(),
        ..Default::default()
    }
}

fn weather_tool() -> ToolDefinition {
    ToolDefinition {
        name: "get_weather".to_string(),
        description: Some("weather".to_string()),
        parameters: json!({ "type": "object" }),
    }
}

fn simple_turn(text: &str, finish: &str) -> Vec<Value> {
    let mut events = vec![
        event(
            "session.step.started",
            json!({
                "assistantMessageID": "msg_a1",
                "agent": "build",
                "model": { "providerID": "opencode", "id": "seaglass-alpha-free" },
                "started": 0
            }),
        ),
        event(
            "session.text.started",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0 }),
        ),
    ];
    for (index, word) in text.split(' ').enumerate() {
        let delta = if index == 0 {
            word.to_string()
        } else {
            format!(" {word}")
        };
        events.push(event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": delta }),
        ));
    }
    events.push(event(
        "session.step.ended",
        json!({
            "assistantMessageID": "msg_a1",
            "finish": finish,
            "tokens": { "input": 100, "output": 5, "reasoning": 0, "cache": { "read": 10, "write": 0 } }
        }),
    ));
    events.push(event(
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    ));
    events
}

async fn drain(
    stream: &mut opencode_api::upstream::completion::EventStream,
) -> Vec<CompletionEvent> {
    let mut events = Vec::new();
    loop {
        let next = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        match next {
            Ok(Some(event)) => events.push(event),
            Ok(None) => break,
            Err(_) => panic!("timed out draining completion stream"),
        }
    }
    events
}

async fn start_event(
    stream: &mut opencode_api::upstream::completion::EventStream,
) -> CompletionEvent {
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("start timeout")
        .expect("stream ended before start");
    assert!(
        matches!(first, CompletionEvent::Start { .. }),
        "expected start, got {first:?}"
    );
    first
}

fn error_of(events: &[CompletionEvent]) -> &ApiError {
    match events.last() {
        Some(CompletionEvent::Error { error, .. }) => error,
        other => panic!("expected a terminal error event, got {other:?}"),
    }
}

fn epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

// ------------------------------------------------------------------ tests ---

#[tokio::test]
async fn collects_text_usage_finish_and_stream_order() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("Hello world", "stop")]);

    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.text, "Hello world");
    assert_eq!(result.reasoning, "");
    assert_eq!(result.finish_reason, FinishReason::Stop);
    assert_eq!(result.usage.input_tokens, 100);
    assert_eq!(result.usage.output_tokens, 5);
    assert_eq!(result.usage.cache_read_tokens, 10);
    assert_eq!(result.usage.total_tokens, 105);
    assert_eq!(result.session_id, "ses_test");
    assert_eq!(result.message_id, "msg_a1");
    assert_eq!(result.model, "opencode/seaglass-alpha-free");
    assert_eq!(result.agent, "build");
    assert_eq!(result.output_order, vec![OutputOrderItem::Text]);
    assert!(!result.reused_session);
    assert_eq!(result.cost, None);

    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    let kinds: Vec<&str> = events
        .iter()
        .map(|event| match event {
            CompletionEvent::Start { .. } => "start",
            CompletionEvent::TextDelta { .. } => "text_delta",
            CompletionEvent::TextEnd { .. } => "text_end",
            CompletionEvent::ReasoningDelta { .. } => "reasoning_delta",
            CompletionEvent::ReasoningEnd { .. } => "reasoning_end",
            CompletionEvent::ToolCalls { .. } => "tool_calls",
            CompletionEvent::NativeTool { .. } => "native_tool",
            CompletionEvent::Usage { .. } => "usage",
            CompletionEvent::End { .. } => "end",
            CompletionEvent::Error { .. } => "error",
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            "start",
            "text_delta",
            "text_delta",
            "usage",
            "text_end",
            "end"
        ]
    );
    match &events[0] {
        CompletionEvent::Start {
            session_id,
            message_id,
            model,
            variant,
            agent,
            reused_session,
            reasoning_enabled,
            ..
        } => {
            assert_eq!(session_id, "ses_test");
            assert_eq!(message_id, "");
            assert_eq!(model, "opencode/seaglass-alpha-free");
            assert_eq!(variant, &None);
            assert_eq!(agent.as_deref(), Some("build"));
            assert!(!reused_session);
            assert!(!reasoning_enabled);
        }
        other => panic!("expected start, got {other:?}"),
    }
    match &events[4] {
        CompletionEvent::TextEnd {
            text,
            ordinal,
            message_id,
        } => {
            assert_eq!(text, "Hello world");
            assert_eq!(*ordinal, 0);
            assert_eq!(message_id.as_deref(), Some("msg_a1"));
        }
        other => panic!("expected text_end, got {other:?}"),
    }
    match &events[5] {
        CompletionEvent::End {
            finish_reason,
            usage,
            message_id,
            raw_finish,
            cost,
        } => {
            assert_eq!(*finish_reason, FinishReason::Stop);
            assert_eq!(usage.input_tokens, 100);
            assert_eq!(message_id, "msg_a1");
            assert_eq!(raw_finish, &None);
            assert_eq!(cost, &None);
        }
        other => panic!("expected end, got {other:?}"),
    }
}

#[tokio::test]
async fn prompt_carries_tools_response_format_transcript_and_session_payload() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("ok", "stop")]);
    let mut req = request();
    req.messages = vec![
        InternalMessage {
            role: MessageRole::System,
            text: "Be brief.".to_string(),
            ..Default::default()
        },
        user("Hi"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hello".to_string(),
            ..Default::default()
        },
        user("What is 2+2?"),
    ];
    req.tools = vec![weather_tool()];
    req.parallel_tool_calls = Some(false);
    req.response_format = Some(ResponseFormat {
        r#type: ResponseFormatType::JsonSchema,
        name: Some("answer".to_string()),
        schema: Some(json!({ "type": "object", "properties": { "ok": { "type": "boolean" } } })),
    });
    let result = harness.collect(req).await.expect("collect");
    assert_eq!(result.text, "ok");

    let prompt = &harness.prompt_calls()[0].text;
    assert_eq!(harness.prompt_calls()[0].session_id, "ses_test");
    assert!(prompt.contains("# Tool calling"), "prompt: {prompt}");
    assert!(prompt.contains("at most one tool call block per turn"));
    assert!(prompt.contains("# Response format"));
    assert!(prompt.contains("Schema name: answer"));
    assert!(prompt.contains("\"ok\""));
    assert!(prompt.contains("[system]\nBe brief."));
    assert!(prompt.contains("[assistant]\nHello"));
    assert!(prompt.trim_end().ends_with("What is 2+2?"));

    let payload = &harness.create_payloads()[0];
    assert_eq!(payload["model"]["providerID"], "opencode");
    assert_eq!(payload["model"]["id"], "seaglass-alpha-free");
    assert!(payload["model"].get("variant").is_none());
    assert_eq!(payload["agent"], "build");
    assert_eq!(payload["title"], "Hi");
    assert_eq!(
        payload["metadata"],
        json!({ "gateway": "opencode-api", "surface": "openai.chat" })
    );
    assert!(payload["location"]["directory"]
        .as_str()
        .is_some_and(|dir| !dir.is_empty()));
    let permissions = payload["permissions"].as_array().expect("permissions");
    assert_eq!(permissions.len(), BRIDGE_DENIED_ACTIONS.len());
    assert_eq!(
        permissions[0],
        json!({ "action": "bash", "resource": "*", "effect": "deny" })
    );
}

#[tokio::test]
async fn tool_choice_none_still_denies_native_tools_and_no_tools_is_unrestricted() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("ok", "stop"), simple_turn("ok", "stop")]);

    let mut no_tools = request();
    no_tools.conversation_key = Some("conv-a".to_string());
    harness.collect(no_tools).await.expect("collect no tools");

    let mut denied = request();
    // Same conversation key, different tool set/permission profile: the
    // sticky record must not be handed across profiles.
    denied.conversation_key = Some("conv-a".to_string());
    denied.tools = vec![weather_tool()];
    denied.tool_choice = Some(ToolChoice::None);
    harness.collect(denied).await.expect("collect denied");

    let payloads = harness.create_payloads();
    assert_eq!(payloads.len(), 2);
    assert!(payloads[0].get("permissions").is_none());
    let permissions = payloads[1]["permissions"].as_array().expect("permissions");
    assert_eq!(permissions.len(), BRIDGE_DENIED_ACTIONS.len());
    let prompts = harness.prompt_calls();
    assert!(!prompts[0].text.contains("# Tool calling"));
    // `tool_choice: none` disables the bridge instructions but still denies
    // the agent's own built-in tools.
    assert!(!prompts[1].text.contains("# Tool calling"));
}

#[tokio::test]
async fn configured_permissions_and_deny_switch_are_honoured() {
    let configured = PermissionRule {
        action: "read".to_string(),
        resource: "docs/*".to_string(),
        effect: "allow".to_string(),
    };
    let harness = Harness::start(HarnessOptions {
        deny_native_tools: false,
        agent_permissions: Some(vec![configured.clone()]),
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![simple_turn("ok", "stop")]);
    let mut req = request();
    req.tools = vec![weather_tool()];
    harness.collect(req).await.expect("collect");
    let payload = &harness.create_payloads()[0];
    let permissions = payload["permissions"].as_array().expect("permissions");
    assert_eq!(permissions.len(), 1);
    assert_eq!(permissions[0]["action"], "read");
    assert_eq!(permissions[0]["resource"], "docs/*");
    assert_eq!(permissions[0]["effect"], "allow");
}

#[tokio::test]
async fn reasoning_variant_and_output_gating() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
            event(
                "session.reasoning.delta",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "think" }),
            ),
            event(
                "session.reasoning.ended",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "think more" }),
            ),
            event(
                "session.text.delta",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "answer" }),
            ),
            event(
                "session.step.ended",
                json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
            ),
            event(
                "session.execution.succeeded",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
        ],
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
            event(
                "session.reasoning.delta",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "hidden" }),
            ),
            event(
                "session.text.delta",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "plain" }),
            ),
            event(
                "session.step.ended",
                json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
            ),
            event(
                "session.execution.succeeded",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
        ],
    ]);

    let mut with_reasoning = request();
    with_reasoning.conversation_key = Some("reason".to_string());
    with_reasoning.reasoning = Some(ReasoningRequest {
        enabled: true,
        effort: Some("high".to_string()),
        budget_tokens: None,
        disabled: None,
    });
    let collected = harness
        .collect(with_reasoning)
        .await
        .expect("collect reasoning");
    assert_eq!(collected.text, "answer");
    assert_eq!(collected.reasoning, "think more");
    assert_eq!(collected.variant.as_deref(), Some("high"));
    assert!(collected.reasoning_enabled);
    assert_eq!(
        collected.output_order,
        vec![OutputOrderItem::Reasoning, OutputOrderItem::Text]
    );
    let payload = &harness.create_payloads()[0];
    assert_eq!(payload["model"]["variant"], "high");

    let mut without_reasoning = request();
    without_reasoning.conversation_key = Some("plain".to_string());
    let collected = harness
        .collect(without_reasoning)
        .await
        .expect("collect plain");
    assert_eq!(collected.text, "plain");
    assert_eq!(collected.reasoning, "");
    assert!(!collected.reasoning_enabled);
    assert!(collected.variant.is_none());
    let payload = &harness.create_payloads()[1];
    assert!(payload["model"].get("variant").is_none());
}

#[tokio::test]
async fn validates_model_modality_and_tool_choice_before_upstream() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let mut bad_model = request();
    bad_model.model = "opencode/nope".to_string();
    let error = harness.collect(bad_model).await.expect_err("unknown model");
    assert_eq!(error.status, 404);
    assert_eq!(error.code, "model_not_found");
    assert_eq!(error.param.as_deref(), Some("model"));
    assert_eq!(harness.create_payloads().len(), 0);

    let mut bad_modality = request();
    bad_modality.model = "opencode/big-pickle".to_string();
    bad_modality.messages = vec![InternalMessage {
        role: MessageRole::User,
        text: "look".to_string(),
        attachments: Some(vec![Attachment {
            data: "aGVsbG8=".to_string(),
            mime: "image/png".to_string(),
            kind: AttachmentKind::Image,
            name: Some("a.png".to_string()),
            origin: None,
            size: Some(5),
        }]),
        ..Default::default()
    }];
    let error = harness
        .collect(bad_modality)
        .await
        .expect_err("unsupported modality");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "unsupported_modality");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert!(error.message.contains("does not accept image input"));
    assert_eq!(harness.create_payloads().len(), 0);

    let mut bad_choice = request();
    bad_choice.tool_choice = Some(ToolChoice::Required);
    let error = harness
        .collect(bad_choice)
        .await
        .expect_err("tool_choice without tools");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("tool_choice"));
    assert_eq!(harness.create_payloads().len(), 0);
}

#[tokio::test]
async fn forwards_document_attachments_and_omits_over_budget() {
    let harness = Harness::start(HarnessOptions {
        max_attachment_bytes: 10,
        max_attachments: 16,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![simple_turn("ok", "stop")]);
    let mut req = request();
    req.model = "opencode/big-pickle".to_string();
    req.messages = vec![InternalMessage {
        role: MessageRole::User,
        text: "read".to_string(),
        attachments: Some(vec![
            Attachment {
                data: "JVBERi0xLjQ=".to_string(),
                mime: "application/pdf".to_string(),
                kind: AttachmentKind::Document,
                name: Some("report.pdf".to_string()),
                origin: None,
                size: Some(8),
            },
            Attachment {
                data: "JVBERi0xLjQ=".to_string(),
                mime: "application/pdf".to_string(),
                kind: AttachmentKind::Document,
                name: Some("second.pdf".to_string()),
                origin: None,
                size: Some(8),
            },
        ]),
        ..Default::default()
    }];
    harness.collect(req).await.expect("collect");
    let prompt = &harness.prompt_calls()[0].text;
    assert!(prompt.contains(
        "[attachments omitted: second.pdf - the request exceeded the 10-byte combined attachment budget]"
    ));
    let prompt_calls = harness.prompt_calls();
    let files = prompt_calls[0].files.as_array().expect("files");
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["uri"], "data:application/pdf;base64,JVBERi0xLjQ=");
    assert_eq!(files[0]["source"], json!({ "type": "inline" }));
    assert_eq!(files[0]["name"], "report.pdf");
}

#[tokio::test]
async fn reuses_sticky_session_and_sends_only_the_new_message() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        simple_turn("Hi", "stop"),
        simple_turn("Again", "stop"),
    ]);
    let first = harness.collect(request()).await.expect("first");
    assert_eq!(first.text, "Hi");
    assert!(!first.reused_session);

    let mut second_request = request();
    second_request.messages = vec![
        user("Hello"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hi".to_string(),
            ..Default::default()
        },
        user("What next?"),
    ];
    let second = harness.collect(second_request).await.expect("second");
    assert_eq!(second.text, "Again");
    assert!(second.reused_session);
    assert_eq!(harness.create_payloads().len(), 1);
    let prompts = harness.prompt_calls();
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[1].session_id, "ses_test");
    assert_eq!(prompts[0].text, "Hello");
    assert_eq!(prompts[1].text, "What next?");
    assert_eq!(harness.deps.sessions.size().await, 1);
    assert_eq!(harness.deleted(), Vec::<String>::new());
    assert_eq!(
        harness
            .metrics
            .session_cache_lookups
            .get(&[("result", "no-record")]),
        1.0
    );
    assert_eq!(
        harness
            .metrics
            .session_cache_lookups
            .get(&[("result", "prefix-match")]),
        1.0
    );
}

#[tokio::test]
async fn stale_session_replays_on_a_fresh_session() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        simple_turn("First", "stop"),
        Vec::new(),
        simple_turn("Recovered", "stop"),
    ]);
    harness.collect(request()).await.expect("first");
    harness.push_prompt_error(
        404,
        json!({ "type": "not_found", "message": "Session not found" }),
    );
    let mut second_request = request();
    second_request.messages = vec![
        user("Hello"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "First".to_string(),
            ..Default::default()
        },
        user("Again"),
    ];
    let mut stream = run_completion_core(
        second_request.clone(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, CompletionEvent::Start { .. }))
            .count(),
        1
    );
    let second = aggregate_completion_events(&second_request, events, "build").expect("aggregate");
    assert_eq!(second.text, "Recovered");
    assert_eq!(second.finish_reason, FinishReason::Stop);
    assert!(!second.reused_session);
    assert_eq!(harness.create_payloads().len(), 2);
    assert_eq!(harness.prompt_calls().len(), 3);
    assert_eq!(harness.deps.sessions.size().await, 1);
}

#[tokio::test]
async fn stale_replay_failure_surfaces_an_error_event() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("First", "stop"), Vec::new(), Vec::new()]);
    harness.collect(request()).await.expect("first");
    harness.push_prompt_error(
        404,
        json!({ "type": "not_found", "message": "Session not found" }),
    );
    harness.push_prompt_error(500, json!({ "type": "provider.error", "message": "boom" }));
    let mut second_request = request();
    second_request.messages = vec![
        user("Hello"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "First".to_string(),
            ..Default::default()
        },
        user("Again"),
    ];
    let mut stream = run_completion_core(
        second_request,
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    assert!(!events
        .iter()
        .any(|event| matches!(event, CompletionEvent::End { .. })));
    let error = error_of(&events);
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "provider.error");
    match events.last() {
        Some(CompletionEvent::Error { usage, cost, .. }) => {
            assert_eq!(usage, &None);
            assert_eq!(cost, &None);
        }
        other => panic!("expected error event, got {other:?}"),
    }
    assert_eq!(harness.create_payloads().len(), 2);
    assert_eq!(harness.prompt_calls().len(), 3);
    assert!(harness.deleted().contains(&"ses_test".to_string()));
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn emits_start_only_after_prompt_acceptance_and_delivers_frames_emitted_before_response() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("Buffered", "stop")]);
    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.text, "Buffered");
    assert_eq!(harness.prompt_calls().len(), 1);
}

#[tokio::test]
async fn stale_frames_are_dropped_and_seconds_stamps_are_kept() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0);
    harness.push_event_created(
        "ses_test",
        "session.step.started",
        now - 60_000,
        json!({ "assistantMessageID": "msg_stale" }),
    );
    harness.push_event_created(
        "ses_test",
        "session.text.delta",
        now - 60_000,
        json!({ "assistantMessageID": "msg_stale", "ordinal": 0, "delta": "STALE" }),
    );
    harness.push_event_created(
        "ses_test",
        "session.step.started",
        1_700_000_000,
        json!({ "assistantMessageID": "msg_b1" }),
    );
    harness.push_event_created(
        "ses_test",
        "session.text.delta",
        1_700_000_000,
        json!({ "assistantMessageID": "msg_b1", "ordinal": 0, "delta": "Fresh" }),
    );
    harness.push_event(
        "ses_test",
        "session.step.ended",
        json!({ "assistantMessageID": "msg_b1", "finish": "stop" }),
    );
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_b1" }),
    );
    let result = task.await.expect("join").expect("collect");
    assert_eq!(result.text, "Fresh");
    assert_eq!(result.finish_reason, FinishReason::Stop);
    assert!(
        harness
            .metrics
            .event_frames_dropped
            .get(&[("reason", "stale")])
            >= 2.0
    );
}

#[tokio::test]
async fn unorderable_leftover_terminal_frame_is_held_and_discarded() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        simple_turn("First", "stop"),
        vec![
            event(
                "session.execution.interrupted",
                json!({ "assistantMessageID": "msg_old" }),
            ),
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_s2" }),
            ),
            event(
                "session.text.delta",
                json!({ "assistantMessageID": "msg_s2", "ordinal": 0, "delta": "Second" }),
            ),
            event(
                "session.step.ended",
                json!({ "assistantMessageID": "msg_s2", "finish": "stop" }),
            ),
            event(
                "session.execution.succeeded",
                json!({ "assistantMessageID": "msg_s2" }),
            ),
        ],
    ]);
    harness.collect(request()).await.expect("first");
    let mut second_request = request();
    second_request.messages = vec![
        user("Hello"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "First".to_string(),
            ..Default::default()
        },
        user("Next"),
    ];
    let second = harness.collect(second_request).await.expect("second");
    assert_eq!(second.text, "Second");
    assert_eq!(second.finish_reason, FinishReason::Stop);
    assert!(
        harness
            .metrics
            .event_frames_dropped
            .get(&[("reason", "stale")])
            >= 1.0
    );
}

#[tokio::test]
async fn timed_terminal_only_first_frame_is_processed_instead_of_held() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    let now = epoch_ms();
    harness.push_event_created(
        "ses_test",
        "session.step.ended",
        now,
        json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
    );
    harness.push_event_created(
        "ses_test",
        "session.execution.succeeded",
        now,
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_millis(1_000), task)
        .await
        .expect("a timed terminal-first frame must not be held until the request timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(collected.message_id, "msg_a1");
    assert_eq!(
        harness
            .metrics
            .event_frames_dropped
            .get(&[("reason", "stale")]),
        0.0
    );
}

#[tokio::test]
async fn untimed_terminal_only_first_frame_is_held_until_a_turn_frame_arrives() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.execution.interrupted",
        json!({ "assistantMessageID": "msg_old" }),
    );
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Fresh" }),
    );
    harness.push_event(
        "ses_test",
        "session.step.ended",
        json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
    );
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.text, "Fresh");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert!(
        harness
            .metrics
            .event_frames_dropped
            .get(&[("reason", "stale")])
            >= 1.0
    );
}

#[tokio::test]
async fn step_snapshots_reconcile_against_their_own_step_deltas() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "ab" }),
        ),
        event(
            "session.text.ended",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "abcdef" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
        ),
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
        event(
            "session.text.ended",
            json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "text": "gh" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a2", "finish": "stop" }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
    ]]);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    let deltas: Vec<String> = events
        .iter()
        .filter_map(|event| match event {
            CompletionEvent::TextDelta { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, vec!["ab", "cdef", "gh"]);
    let text_ends: Vec<(String, Option<String>)> = events
        .iter()
        .filter_map(|event| match event {
            CompletionEvent::TextEnd {
                text, message_id, ..
            } => Some((text.clone(), message_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        text_ends,
        vec![
            ("abcdef".to_string(), Some("msg_a1".to_string())),
            ("abcdefgh".to_string(), Some("msg_a1".to_string())),
            ("abcdefgh".to_string(), Some("msg_a1".to_string())),
        ]
    );
    let collected = harness.collect(request()).await.expect("collect second");
    assert_eq!(collected.text, "abcdefgh");
    assert_eq!(collected.message_id, "msg_a1");
}

#[tokio::test]
async fn bridged_tool_envelope_split_across_deltas_forces_tool_calls_finish() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Hi [[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Paris\"}}" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "[[/OPENCODE_TOOL_CALL]]" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
        ),
    ]]);
    let mut req = request();
    req.tools = vec![weather_tool()];
    let collected = harness.collect(req).await.expect("collect");
    assert_eq!(collected.text, "Hi ");
    assert_eq!(collected.calls.len(), 1);
    assert_eq!(collected.calls[0].name, "get_weather");
    assert_eq!(collected.calls[0].arguments, "{\"city\":\"Paris\"}");
    assert_eq!(collected.finish_reason, FinishReason::ToolCalls);
    assert_eq!(harness.prompt_calls().len(), 1);
}

#[tokio::test]
async fn bridged_calls_from_consolidated_snapshots_are_kept_per_step() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.ended",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "[[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"A\"}}[[/OPENCODE_TOOL_CALL]]" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "tool-calls" }),
        ),
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
        event(
            "session.text.ended",
            json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "text": "[[OPENCODE_TOOL_CALL]]{\"name\":\"get_weather\",\"arguments\":{\"city\":\"B\"}}[[/OPENCODE_TOOL_CALL]]" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a2", "finish": "tool-calls" }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
    ]]);
    let mut req = request();
    req.tools = vec![weather_tool()];
    let collected = harness.collect(req).await.expect("collect");
    assert_eq!(collected.calls.len(), 2);
    assert_eq!(collected.calls[0].arguments, "{\"city\":\"A\"}");
    assert_eq!(collected.calls[1].arguments, "{\"city\":\"B\"}");
    assert_eq!(collected.finish_reason, FinishReason::ToolCalls);
}

#[tokio::test]
async fn native_tool_calls_finish_without_bridged_calls_becomes_stop() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.tool.input.started",
            json!({ "assistantMessageID": "msg_a1", "id": "tool_1", "name": "bash" }),
        ),
        event(
            "session.tool.called",
            json!({ "assistantMessageID": "msg_a1", "id": "tool_1", "input": { "command": "ls" } }),
        ),
        event(
            "session.tool.success",
            json!({ "assistantMessageID": "msg_a1", "id": "tool_1" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "tool-calls" }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
    ]]);
    let collected = harness.collect(request()).await.expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(collected.calls.len(), 0);
    let statuses: Vec<NativeToolStatus> = collected
        .native_tools
        .iter()
        .map(|activity| activity.status)
        .collect();
    assert_eq!(
        statuses,
        vec![
            NativeToolStatus::Started,
            NativeToolStatus::Called,
            NativeToolStatus::Succeeded
        ]
    );
    assert_eq!(collected.native_tools[0].name, "bash");
    assert_eq!(
        collected.native_tools[1].input,
        Some(json!({ "command": "ls" }))
    );
}

#[tokio::test]
async fn native_tool_failure_keeps_attribution_and_error_message() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.tool.input.started",
            json!({ "assistantMessageID": "msg_a1", "id": "t2", "name": "webfetch" }),
        ),
        event(
            "session.tool.failed",
            json!({
                "assistantMessageID": "msg_a1",
                "id": "t2",
                "error": { "type": "provider.rate-limit", "message": "slow down", "status": 429 }
            }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
    ]]);
    let collected = harness.collect(request()).await.expect("collect");
    let failed = collected
        .native_tools
        .iter()
        .find(|activity| activity.status == NativeToolStatus::Failed)
        .expect("failed activity");
    assert_eq!(failed.name, "webfetch");
    assert_eq!(failed.error.as_deref(), Some("slow down"));
}

#[tokio::test]
async fn interrupted_execution_maps_to_cancelled_finish() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
            event(
                "session.text.delta",
                json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
            ),
            event(
                "session.execution.interrupted",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
        ],
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a2" }),
            ),
            event(
                "session.text.delta",
                json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "delta": "cut" }),
            ),
            event(
                "session.idle",
                json!({ "assistantMessageID": "msg_a2", "outcome": "interrupted" }),
            ),
        ],
    ]);
    let first = harness.collect(request()).await.expect("first");
    assert_eq!(first.finish_reason, FinishReason::Cancelled);
    assert_eq!(first.text, "partial");
    let mut second_request = request();
    second_request.conversation_key = Some("conv-2".to_string());
    let second = harness.collect(second_request).await.expect("second");
    assert_eq!(second.finish_reason, FinishReason::Cancelled);
    assert_eq!(second.text, "cut");
}

#[tokio::test]
async fn usage_and_cost_sum_across_steps_and_zero_cost_is_reported() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "one" }),
        ),
        event(
            "session.step.ended",
            json!({
                "assistantMessageID": "msg_a1",
                "finish": "tool-calls",
                "cost": 0.1,
                "tokens": { "input": 10, "output": 2, "reasoning": 1, "cache": { "read": 3, "write": 4 } }
            }),
        ),
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a2", "ordinal": 0, "delta": " two" }),
        ),
        event(
            "session.step.ended",
            json!({
                "assistantMessageID": "msg_a2",
                "finish": "stop",
                "cost": 0.2,
                "tokens": { "input": 5, "output": 1, "reasoning": 0, "cache": { "read": 0, "write": 0 } }
            }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
    ]]);
    let collected = harness.collect(request()).await.expect("collect");
    assert_eq!(collected.text, "one two");
    assert_eq!(collected.usage.input_tokens, 15);
    assert_eq!(collected.usage.output_tokens, 3);
    assert_eq!(collected.usage.reasoning_tokens, 1);
    assert_eq!(collected.usage.cache_read_tokens, 3);
    assert_eq!(collected.usage.cache_write_tokens, 4);
    assert_eq!(collected.usage.total_tokens, 19);
    assert_eq!(collected.cost, Some(0.30000000000000004));
    let model = "opencode/seaglass-alpha-free";
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", model), ("direction", "input")]),
        15.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", model), ("direction", "reasoning")]),
        1.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", model), ("direction", "cache_write")]),
        4.0
    );
    assert!((harness.metrics.cost.get(&[("model", model)]) - 0.30000000000000004).abs() < 1e-9);

    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_b1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_b1", "ordinal": 0, "delta": "free" }),
        ),
        event(
            "session.step.ended",
            json!({
                "assistantMessageID": "msg_b1",
                "finish": "stop",
                "cost": 0,
                "tokens": { "input": 1, "output": 1, "reasoning": 0, "cache": { "read": 0, "write": 0 } }
            }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_b1" }),
        ),
    ]]);
    let mut second = request();
    second.conversation_key = Some("free-conv".to_string());
    let collected = harness.collect(second).await.expect("collect zero cost");
    assert_eq!(collected.cost, Some(0.0));
}

#[tokio::test]
async fn failed_step_records_burned_tokens_cost_and_maps_bounded_error_label() {
    let harness = Harness::start(HarnessOptions {
        log_level: LogLevel::Debug,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.step.failed",
            json!({
                "assistantMessageID": "msg_a1",
                "tokens": { "input": 7, "output": 2, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
                "cost": 0.25,
                "error": { "type": "provider.exploded", "message": "boom", "status": 500 }
            }),
        ),
    ]]);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    let error = error_of(&events);
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "provider.exploded");
    match events.last() {
        Some(CompletionEvent::Error { usage, cost, .. }) => {
            assert_eq!(usage.as_ref().map(|usage| usage.input_tokens), Some(7));
            assert_eq!(usage.as_ref().map(|usage| usage.output_tokens), Some(2));
            // `session.step.failed` accumulates tokens but not cost, matching
            // the oracle's event interpretation.
            assert_eq!(cost, &None);
        }
        other => panic!("expected error event, got {other:?}"),
    }
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "other"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    assert_eq!(
        harness.metrics.tokens.get(&[
            ("model", "opencode/seaglass-alpha-free"),
            ("direction", "input")
        ]),
        7.0
    );
    assert!(harness.logs().iter().any(|line| line
        .contains("unmapped upstream error code reported as other")
        && line.contains("\"code\":\"provider.exploded\"")));
    harness.wait_for_deleted(1).await;
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn event_path_error_classification_and_malformed_payload_validation() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a1" }),
            ),
            event(
                "session.execution.failed",
                json!({
                    "error": {
                        "type": "auth",
                        "message": "bad key",
                        "status": 401,
                        "retryAfterMs": 1500
                    }
                }),
            ),
        ],
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_b1" }),
            ),
            event(
                "session.execution.failed",
                json!({
                    "error": {
                        "type": { "provider": "broken" },
                        "message": { "nested": true },
                        "status": "502",
                        "retryAfterMs": "soon"
                    }
                }),
            ),
        ],
    ]);
    let error = harness.collect(request()).await.expect_err("401 event");
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "auth");
    assert!(error
        .message
        .starts_with("OpenCode upstream rejected the request:"));
    assert_eq!(error.retry_after_ms, Some(1500));

    let mut second = request();
    second.conversation_key = Some("malformed-conv".to_string());
    let error = harness.collect(second).await.expect_err("malformed event");
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "upstream_error");
    assert_eq!(error.retry_after_ms, None);
    assert!(error.message.contains("OpenCode reported a failure."));
}

#[tokio::test]
async fn preflight_failures_emit_an_error_event_and_count_bounded_metrics() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let mut bad_model = request();
    bad_model.model = "opencode/nope".to_string();
    let mut stream = run_completion_core(
        bad_model.clone(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    assert_eq!(events.len(), 1);
    assert!(matches!(
        &events[0],
        CompletionEvent::Error {
            usage: None,
            cost: None,
            ..
        }
    ));
    let error = error_of(&events);
    assert_eq!(error.code, "model_not_found");
    let labels = [
        ("surface", "openai.chat"),
        ("model", "unknown"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "model_not_found"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    assert!(harness.collect(bad_model).await.is_err());
    assert_eq!(harness.metrics.completions.get(&labels), 2.0);

    let mut bad_modality = request();
    bad_modality.model = "opencode/big-pickle".to_string();
    bad_modality.messages = vec![InternalMessage {
        role: MessageRole::User,
        text: "look".to_string(),
        attachments: Some(vec![Attachment {
            data: "aGVsbG8=".to_string(),
            mime: "image/png".to_string(),
            kind: AttachmentKind::Image,
            name: None,
            origin: None,
            size: Some(5),
        }]),
        ..Default::default()
    }];
    assert!(harness.collect(bad_modality).await.is_err());
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/big-pickle"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "unsupported_modality"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    assert_eq!(harness.create_payloads().len(), 0);
}

#[tokio::test]
async fn event_stream_unavailable_fails_before_prompt_and_cleans_up() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness
        .state
        .event_unavailable
        .store(true, Ordering::SeqCst);
    let error = tokio::time::timeout(Duration::from_secs(8), harness.collect(request()))
        .await
        .expect("ensure_connected timeout")
        .expect_err("event stream unavailable");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_unavailable");
    assert_eq!(harness.prompt_calls().len(), 0);
    harness.wait_for_deleted(1).await;
    assert_eq!(harness.deps.sessions.size().await, 0);
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "event_stream_unavailable"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
}

#[tokio::test]
async fn failed_turn_before_any_usage_event_reports_no_usage() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.execution.failed",
            json!({ "error": { "type": "provider.error", "message": "boom" } }),
        ),
    ]]);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let events = drain(&mut stream).await;
    match events.last() {
        Some(CompletionEvent::Error { usage, .. }) => assert_eq!(usage, &None),
        other => panic!("expected terminal error, got {other:?}"),
    }
}

#[tokio::test]
async fn first_token_watchdog_is_rearmed_by_native_liveness_frames() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 300,
        request_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    harness.push_event(
        "ses_test",
        "session.tool.input.started",
        json!({ "assistantMessageID": "msg_a1", "id": "tool_1", "name": "bash" }),
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    harness.push_event(
        "ses_test",
        "session.tool.called",
        json!({ "assistantMessageID": "msg_a1", "id": "tool_1", "input": { "command": "ls" } }),
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    harness.push_event(
        "ses_test",
        "session.tool.success",
        json!({ "assistantMessageID": "msg_a1", "id": "tool_1" }),
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(
        collected
            .native_tools
            .iter()
            .map(|activity| activity.status)
            .collect::<Vec<_>>(),
        vec![
            NativeToolStatus::Started,
            NativeToolStatus::Called,
            NativeToolStatus::Succeeded
        ]
    );
}

#[tokio::test]
async fn first_token_watchdog_times_out_a_silent_upstream() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 120,
        request_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![vec![event(
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    )]]);
    let error = harness
        .collect(request())
        .await
        .expect_err("silent upstream");
    assert_eq!(error.status, 504);
    assert_eq!(
        error.message,
        "OpenCode produced no output before the first-token timeout."
    );
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "timeout_error"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    harness.wait_for_deleted(1).await;
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn request_budget_timeout_reports_generic_timeout() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 5_000,
        request_timeout_ms: 120,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![Vec::new()]);
    let error = harness
        .collect(request())
        .await
        .expect_err("request timeout");
    assert_eq!(error.status, 504);
    assert_eq!(
        error.message,
        "OpenCode did not finish the request in time."
    );
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
}

#[tokio::test]
async fn saw_text_disarms_the_first_token_watchdog() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 200,
        request_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "started" }),
    );
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    harness.push_event(
        "ses_test",
        "session.step.ended",
        json!({ "assistantMessageID": "msg_a1", "finish": "stop" }),
    );
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(collected.text, "started");
}

#[tokio::test]
async fn provider_error_finish_is_reported_under_gateway_error_code() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "cut" }),
        ),
        event(
            "session.step.ended",
            json!({ "assistantMessageID": "msg_a1", "finish": "error" }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
    ]]);
    let collected = harness.collect(request()).await.expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Error);
    assert_eq!(collected.text, "cut");
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "upstream_error"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
}

#[tokio::test]
async fn pre_aborted_request_never_prompts() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let token = CancelToken::new();
    token.cancel();
    let error = collect_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions {
            signal: Some(token),
            ..Default::default()
        },
    )
    .await
    .expect_err("pre-aborted");
    assert_eq!(error.status, 499);
    assert_eq!(harness.prompt_calls().len(), 0);
    assert_eq!(harness.create_payloads().len(), 0);
}

#[tokio::test]
async fn queued_terminal_frame_wins_over_an_expired_request_budget() {
    let harness = Harness::start(HarnessOptions {
        request_timeout_ms: 40,
        first_token_timeout_ms: 60_000,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![simple_turn("late answer", "stop")]);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let rest = drain(&mut stream).await;
    assert!(matches!(rest.last(), Some(CompletionEvent::End { .. })));
}

#[tokio::test]
async fn snapshot_only_output_disarms_the_first_token_watchdog() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 1_100,
        request_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    harness.push_event(
        "ses_test",
        "session.text.ended",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "snapshot only" }),
    );
    tokio::time::sleep(Duration::from_millis(1_060)).await;
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(collected.text, "snapshot only");
}

#[tokio::test]
async fn reconnect_gap_recovers_a_provably_terminal_message() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.set_messages_response(
        200,
        json!({ "data": [{
            "type": "assistant",
            "id": "msg_a1",
            // Any non-empty finish string proves terminality, including a
            // spelling the typed enum does not know.
            "time": { "created": 0 },
            "finish": "custom-finish",
            "cost": 0.5,
            "tokens": { "input": 20, "output": 10, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
            "content": [{ "type": "text", "text": "Hello world" }]
        }] }),
    );
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Hello" }),
    );
    // Consume through the first delta, then break the global event stream.
    let mut seen: Vec<CompletionEvent> = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        let is_delta = matches!(&event, CompletionEvent::TextDelta { text, .. } if text == "Hello");
        seen.push(event);
        if is_delta {
            break;
        }
    }
    harness.close_event_stream();
    let rest = drain(&mut stream).await;
    seen.extend(rest);
    let delta_rest: Vec<String> = seen
        .iter()
        .filter_map(|event| match event {
            CompletionEvent::TextDelta { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(delta_rest, vec!["Hello", " world"]);
    let end = seen
        .iter()
        .find_map(|event| match event {
            CompletionEvent::End {
                finish_reason,
                usage,
                cost,
                ..
            } => Some((*finish_reason, *usage, *cost)),
            _ => None,
        })
        .expect("end event");
    assert_eq!(end.0, FinishReason::Stop);
    assert_eq!(end.1.input_tokens, 20);
    assert_eq!(end.1.output_tokens, 10);
    assert_eq!(end.2, Some(0.5));
    assert_eq!(harness.message_requests().len(), 1);
    assert!(harness.logs().is_empty());
}

#[tokio::test]
async fn reconnect_gap_without_proof_fails_event_stream_lost() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let mut seen: Vec<CompletionEvent> = vec![start_event(&mut stream).await];
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        let is_delta = matches!(&event, CompletionEvent::TextDelta { .. });
        seen.push(event);
        if is_delta {
            break;
        }
    }
    harness.close_event_stream();
    let rest = drain(&mut stream).await;
    seen.extend(rest);
    assert_eq!(seen.len(), 3);
    assert!(matches!(seen[0], CompletionEvent::Start { .. }));
    assert!(matches!(seen[1], CompletionEvent::TextDelta { .. }));
    let error = error_of(&seen);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert!(error.message.contains("reconnected mid-turn"));
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.message_requests().len(), 1);
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "event_stream_lost"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    harness.wait_for_deleted(1).await;
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn reconnect_gap_rejects_intermediate_tool_calls_step() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    let now = epoch_ms();
    harness.set_messages_response(
        200,
        json!({ "data": [
            {
                "type": "user",
                "id": "msg_u1",
                "time": { "created": now },
                "text": "Hello"
            },
            {
                "type": "assistant",
                "id": "msg_a1",
                "time": { "created": now, "completed": now },
                "finish": "tool-calls",
                "content": [{ "type": "text", "text": "step one" }]
            },
            {
                "type": "assistant",
                "id": "msg_a2",
                "time": { "created": now, "completed": now },
                "finish": "tool-calls",
                "content": [{ "type": "text", "text": "step two" }]
            }
        ] }),
    );
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "step one" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextDelta { .. }) {
            break;
        }
    }
    harness.close_event_stream();
    let rest = drain(&mut stream).await;
    let error = error_of(&rest);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert_eq!(harness.message_requests().len(), 1);
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn reconnect_gap_recovers_final_tool_calls_step_with_execution_idle() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    let now = epoch_ms();
    harness.set_messages_response(
        200,
        json!({ "data": [
            {
                "type": "assistant",
                "id": "msg_a1",
                "time": { "created": now, "completed": now },
                "finish": "tool-calls",
                "content": [{ "type": "text", "text": "final step" }]
            },
            {
                "type": "idle",
                "id": "msg_i1",
                "outcome": "succeeded",
                "time": { "created": now, "completed": now }
            }
        ] }),
    );
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "final" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextDelta { .. }) {
            break;
        }
    }
    harness.close_event_stream();
    let rest = drain(&mut stream).await;
    let collected = aggregate_completion_events(&request(), rest, "build").expect("recovered");
    assert_eq!(collected.text, "final step");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(harness.message_requests().len(), 1);
}

#[tokio::test]
async fn reconnect_while_prompt_in_flight_is_not_a_gap() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(80, Ordering::SeqCst);
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.close_event_stream();
    harness.wait_for_reconnect().await;
    harness
        .state
        .push_frames("ses_test", &simple_turn("Healthy", "stop"));
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.text, "Healthy");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(harness.interrupted().len(), 0);
}

#[tokio::test]
async fn reconnect_before_first_frame_is_ignored() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.close_event_stream();
    harness.wait_for_reconnect().await;
    harness
        .state
        .push_frames("ses_test", &simple_turn("Healthy", "stop"));
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.text, "Healthy");
    assert_eq!(harness.interrupted().len(), 0);
}

#[tokio::test]
async fn reconnect_during_prompt_with_queued_turn_frame_counts_as_gap() {
    // The prompt response is delayed long enough for the event stream to emit
    // this turn's frame, close, and reconnect before the completion task
    // resumes after the prompt POST. The queued delta is the only turn frame;
    // the second stream never sends a terminal event, so losing the gap here
    // would hang until the request timeout instead of failing after grace.
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(400, Ordering::SeqCst);
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "Hel" }),
    );
    harness.close_event_stream();
    harness.wait_for_reconnect().await;
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("turn must fail after the grace window, not wait for the request timeout")
        .expect("join");
    let error = result.expect_err("the queued frame plus reconnect gap must fail the turn");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert!(error.message.contains("reconnected mid-turn"));
    assert_eq!(harness.message_requests().len(), 1);
}

#[tokio::test]
async fn reconnect_during_prompt_with_queued_turn_frames_keeps_healthy_turn() {
    // Same race, but the complete turn (terminal frame included) is already
    // queued when the task resumes. The latched gap arms after the first frame,
    // then the queued terminal frame finishes the turn inside the grace window.
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(400, Ordering::SeqCst);
    let deps = harness.deps.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.close_event_stream();
    harness.wait_for_reconnect().await;
    harness
        .state
        .push_frames("ses_test", &simple_turn("Healthy", "stop"));
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.text, "Healthy");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(harness.interrupted().len(), 0);
}

#[tokio::test]
async fn queue_overflow_fails_event_stream_lost() {
    let harness = Harness::start(HarnessOptions {
        queue_max_events: 3,
        request_timeout_ms: 30_000,
        first_token_timeout_ms: 30_000,
        ..Default::default()
    })
    .await;
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("start timeout")
        .expect("stream ended early");
    assert!(matches!(first, CompletionEvent::Start { .. }));
    for _ in 0..6 {
        harness.push_event(
            "ses_test",
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "x" }),
        );
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    let next = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("error timeout")
        .expect("stream ended");
    let error = match next {
        CompletionEvent::Error { error, .. } => error,
        other => panic!("expected overflow error event, got {other:?}"),
    };
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert!(error.message.contains("queue overflowed"));
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    drop(stream);
    wait_for_sessions_empty(&harness).await;
    harness.wait_for_deleted(1).await;
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn caller_abort_during_create_session_cancels_the_request() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.state.create_delay_ms.store(800, Ordering::SeqCst);
    let token = CancelToken::new();
    let deps = harness.deps.clone();
    let signal = token.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(
            request(),
            deps,
            CompletionOptions {
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_create(1).await;
    let started = Instant::now();
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("abort should not wait for the slow create")
        .expect("join")
        .expect_err("aborted create");
    assert!(started.elapsed() < Duration::from_millis(600));
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(error.message, "Client closed the request.");
    assert_eq!(harness.prompt_calls().len(), 0);
}

#[tokio::test]
async fn operator_cancel_during_create_session_preserves_the_abort_reason() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.state.create_delay_ms.store(800, Ordering::SeqCst);
    let token = CancelToken::new();
    let deps = harness.deps.clone();
    let signal = token.clone();
    let operator = ApiError::unavailable("The request was cancelled by an operator.")
        .with_code("request_cancelled");
    let task = tokio::spawn(async move {
        collect_completion_core(
            request(),
            deps,
            CompletionOptions {
                signal: Some(signal),
                abort_error: Some(operator),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_create(1).await;
    let started = Instant::now();
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("operator cancel should not wait for the slow create")
        .expect("join")
        .expect_err("operator-cancelled create");
    assert!(started.elapsed() < Duration::from_millis(600));
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert_eq!(harness.prompt_calls().len(), 0);
}

#[tokio::test]
async fn caller_abort_during_prompt_cancels_and_cleans_up() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.state.prompt_delay_ms.store(800, Ordering::SeqCst);
    let token = CancelToken::new();
    let deps = harness.deps.clone();
    let signal = token.clone();
    let task = tokio::spawn(async move {
        collect_completion_core(
            request(),
            deps,
            CompletionOptions {
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_prompt(1).await;
    let started = Instant::now();
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("abort should not wait for the slow prompt")
        .expect("join")
        .expect_err("aborted prompt");
    assert!(started.elapsed() < Duration::from_millis(600));
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(error.message, "Client closed the request.");
    assert_eq!(harness.prompt_calls().len(), 1);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn operator_cancel_during_prompt_preserves_the_abort_reason() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.state.prompt_delay_ms.store(800, Ordering::SeqCst);
    let token = CancelToken::new();
    let deps = harness.deps.clone();
    let signal = token.clone();
    let operator = ApiError::unavailable("The request was cancelled by an operator.")
        .with_code("request_cancelled");
    let task = tokio::spawn(async move {
        collect_completion_core(
            request(),
            deps,
            CompletionOptions {
                signal: Some(signal),
                abort_error: Some(operator),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_prompt(1).await;
    let started = Instant::now();
    token.cancel();
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("operator cancel should not wait for the slow prompt")
        .expect("join")
        .expect_err("operator-cancelled prompt");
    assert!(started.elapsed() < Duration::from_millis(600));
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn caller_abort_mid_stream_reports_499_with_usage() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let token = CancelToken::new();
    let options = CompletionOptions {
        signal: Some(token.clone()),
        ..Default::default()
    };
    let mut stream = run_completion_core(request(), harness.deps.clone(), options);
    let mut seen = vec![start_event(&mut stream).await];
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        let is_delta = matches!(&event, CompletionEvent::TextDelta { .. });
        seen.push(event);
        if is_delta {
            break;
        }
    }
    token.cancel();
    let rest = drain(&mut stream).await;
    seen.extend(rest);
    assert!(matches!(seen[0], CompletionEvent::Start { .. }));
    assert!(matches!(seen[1], CompletionEvent::TextDelta { .. }));
    let error = error_of(&seen);
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(error.message, "Client disconnected.");
    match seen.last() {
        Some(CompletionEvent::Error { usage, .. }) => assert!(usage.is_some()),
        other => panic!("expected error event, got {other:?}"),
    }
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn operator_cancel_during_reconciliation_preserves_abort_reason() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        request_timeout_ms: 5_000,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.set_messages_delay(800);
    let token = CancelToken::new();
    let options = CompletionOptions {
        signal: Some(token.clone()),
        abort_error: Some(
            ApiError::unavailable("The request was cancelled by an operator.")
                .with_code("request_cancelled"),
        ),
        ..Default::default()
    };
    let mut stream = run_completion_core(request(), harness.deps.clone(), options);
    start_event(&mut stream).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextDelta { .. }) {
            break;
        }
    }
    harness.close_event_stream();
    let drain_task = tokio::spawn(async move { drain(&mut stream).await });
    harness.wait_for_messages(1).await;
    token.cancel();
    let rest = tokio::time::timeout(Duration::from_secs(5), drain_task)
        .await
        .expect("drain timeout")
        .expect("join");
    let error = error_of(&rest);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert!(matches!(
        rest.last(),
        Some(CompletionEvent::Error { usage: Some(_), .. })
    ));
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn gap_reconciliation_skips_the_message_call_when_the_budget_is_exhausted() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 5_000,
        request_timeout_ms: 100,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextDelta { .. }) {
            break;
        }
    }
    harness.close_event_stream();
    let rest = tokio::time::timeout(Duration::from_secs(2), drain(&mut stream))
        .await
        .expect("budget timeout");
    let error = error_of(&rest);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert!(
        harness.message_requests().is_empty(),
        "reconciliation must not issue a request after the budget is exhausted"
    );
}

#[tokio::test]
async fn gap_reconciliation_timeout_is_clamped_to_the_remaining_budget() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 10,
        request_timeout_ms: 1_100,
        first_token_timeout_ms: 5_000,
        ..Default::default()
    })
    .await;
    harness.set_messages_delay(800);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    start_event(&mut stream).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextDelta { .. }) {
            break;
        }
    }
    harness.close_event_stream();
    let closed_at = Instant::now();
    let rest = tokio::time::timeout(Duration::from_secs(2), drain(&mut stream))
        .await
        .expect("turn must finish inside the request budget");
    let elapsed = closed_at.elapsed();
    let error = error_of(&rest);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_lost");
    assert_eq!(harness.message_requests().len(), 1);
    assert!(
        elapsed < Duration::from_millis(1_180),
        "reconciliation exceeded the remaining budget by the old 250 ms floor: {elapsed:?}"
    );
}

#[tokio::test]
async fn operator_cancel_reason_is_preserved() {
    let harness = Harness::start(HarnessOptions::default()).await;
    let token = CancelToken::new();
    let options = CompletionOptions {
        signal: Some(token.clone()),
        abort_error: Some(
            ApiError::unavailable("The request was cancelled by an operator.")
                .with_code("request_cancelled"),
        ),
        ..Default::default()
    };
    let mut stream = run_completion_core(request(), harness.deps.clone(), options);
    start_event(&mut stream).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    harness.push_event(
        "ses_test",
        "session.text.delta",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
    );
    let mut seen = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        let is_delta = matches!(&event, CompletionEvent::TextDelta { .. });
        seen.push(event);
        if is_delta {
            break;
        }
    }
    token.cancel();
    let rest = drain(&mut stream).await;
    seen.extend(rest);
    let error = error_of(&seen);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
}

#[tokio::test]
async fn abort_is_observed_before_draining_a_queued_backlog() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn(
        "one two three four five six seven eight nine ten",
        "stop",
    )]);
    let token = CancelToken::new();
    let options = CompletionOptions {
        signal: Some(token.clone()),
        ..Default::default()
    };
    let mut stream = run_completion_core(request(), harness.deps.clone(), options);
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("start timeout")
        .expect("stream ended early");
    assert!(matches!(first, CompletionEvent::Start { .. }));
    token.cancel();
    let rest = drain(&mut stream).await;
    assert!(!rest
        .iter()
        .any(|event| matches!(event, CompletionEvent::TextDelta { .. })));
    let error = error_of(&rest);
    assert_eq!(error.status, 499);
    assert_eq!(harness.deps.sessions.size().await, 0);
}

#[tokio::test]
async fn abandoned_turn_releases_the_sticky_slot_and_counts_cancelled() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("Hi there", "stop")]);
    let acquire = AcquireInput {
        conversation_key: Some("abandon-conv".to_string()),
        canonical_model: "opencode/seaglass-alpha-free".to_string(),
        agent: "build".to_string(),
        variant: None,
        messages: Vec::new(),
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        fresh: false,
        possible_leftovers: None,
        last_message_ids: None,
    };
    harness
        .deps
        .sessions
        .commit("abandon-conv", "ses_test", &acquire)
        .await;
    let mut req = request();
    req.conversation_key = Some("abandon-conv".to_string());
    let mut stream = run_completion_core(req, harness.deps.clone(), CompletionOptions::default());
    loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if matches!(event, CompletionEvent::TextEnd { .. }) {
            break;
        }
    }
    assert!(harness.deps.sessions.list().await[0].busy);
    drop(stream);
    wait_for_sessions_empty(&harness).await;
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "cancelled"),
        ("error_code", ""),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
}

#[tokio::test]
async fn failed_fresh_turn_deletes_its_upstream_session_once() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.execution.failed",
            json!({ "error": { "type": "provider.error", "message": "boom" } }),
        ),
    ]]);
    let error = harness.collect(request()).await.expect_err("failed turn");
    assert_eq!(error.status, 502);
    // Collect returned only after cleanup released the slot and awaited the
    // fresh-session delete: no polling or settle delay is needed.
    assert_eq!(harness.deps.sessions.size().await, 0);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
}

#[tokio::test]
async fn streaming_consumer_breaking_on_terminal_error_observes_cleanup() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.execution.failed",
            json!({ "error": { "type": "provider.error", "message": "boom" } }),
        ),
    ]]);
    let mut stream = run_completion_core(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    );
    let error = loop {
        let event = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("event timeout")
            .expect("stream ended early");
        if let CompletionEvent::Error { error, .. } = event {
            break error;
        }
    };
    assert_eq!(error.status, 502);
    // Cleanup was awaited before the terminal error event: a consumer that
    // breaks immediately on the error already observes a clean store and the
    // issued fresh-session delete.
    assert_eq!(harness.deps.sessions.size().await, 0);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "provider.error"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    drop(stream);
}

#[tokio::test]
async fn failed_reused_turn_does_not_delete_the_upstream_session_directly() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        simple_turn("First", "stop"),
        vec![
            event(
                "session.step.started",
                json!({ "assistantMessageID": "msg_a2" }),
            ),
            event(
                "session.execution.failed",
                json!({ "error": { "type": "provider.error", "message": "boom" } }),
            ),
        ],
    ]);
    harness.collect(request()).await.expect("first");
    let mut second = request();
    second.messages = vec![
        user("Hello"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "First".to_string(),
            ..Default::default()
        },
        user("Again"),
    ];
    let error = harness.collect(second).await.expect_err("second");
    assert_eq!(error.status, 502);
    // Releasing the reused record notifies the session store's eviction sink,
    // which owns upstream deletion; the completion does not issue its own.
    wait_for_sessions_empty(&harness).await;
}

#[tokio::test]
async fn stateless_mode_deletes_the_completed_session_and_never_persists() {
    let harness = Harness::start(HarnessOptions {
        session_cache_enabled: false,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![simple_turn("ok", "stop")]);
    let collected = harness.collect(request()).await.expect("collect");
    assert_eq!(collected.text, "ok");
    assert!(!collected.reused_session);
    // The completed stateless turn deletes before its end event is visible.
    assert_eq!(harness.deps.sessions.size().await, 0);
    assert_eq!(harness.deleted(), vec!["ses_test".to_string()]);
    let labels = [
        ("surface", "openai.chat"),
        ("model", "opencode/seaglass-alpha-free"),
        ("stream", "false"),
        ("finish_reason", "stop"),
        ("error_code", ""),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
}

#[tokio::test]
async fn agent_step_budget_interrupts_and_reports_length() {
    let harness = Harness::start(HarnessOptions {
        agent_max_steps: Some(1),
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "one" }),
        ),
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a2" }),
        ),
    ]]);
    let collected = harness.collect(request()).await.expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Length);
    assert_eq!(collected.text, "one");
    assert_eq!(harness.interrupted(), vec!["ses_test".to_string()]);
    // An early finalise commits with possibleLeftovers so the next reuse guards
    // against frames still in flight from the interrupted step.
    let records = harness.deps.sessions.list().await;
    assert_eq!(records.len(), 1);
    assert!(records[0].possible_leftovers);
}

#[tokio::test]
async fn collect_aggregator_adopts_only_longer_snapshots_and_preserves_output_order() {
    let mut req = request();
    req.messages = vec![user("Hello")];
    let mut aggregator =
        opencode_api::upstream::completion::CompletionAggregator::new(&req, "build".to_string());
    aggregator
        .apply(CompletionEvent::Start {
            session_id: "ses".to_string(),
            message_id: String::new(),
            model: "opencode/seaglass-alpha-free".to_string(),
            variant: Some("high".to_string()),
            agent: Some("plan".to_string()),
            reused_session: true,
            reasoning_enabled: true,
            note: Some("note".to_string()),
            fallback_from: Some("opencode/primary".to_string()),
            fallback_attempts: Some(2),
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::ReasoningDelta {
            text: "think".to_string(),
            ordinal: 0,
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::ReasoningEnd {
            text: "think more".to_string(),
            ordinal: 0,
            message_id: None,
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::ReasoningEnd {
            text: "shorter".to_string(),
            ordinal: 0,
            message_id: None,
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::TextDelta {
            text: "Hello".to_string(),
            ordinal: 0,
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::TextEnd {
            text: "Hello world".to_string(),
            ordinal: 0,
            message_id: Some("msg_a1".to_string()),
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::TextEnd {
            text: "Hello".to_string(),
            ordinal: 0,
            message_id: None,
        })
        .unwrap();
    aggregator
        .apply(CompletionEvent::End {
            finish_reason: FinishReason::Stop,
            usage: opencode_api::types::Usage {
                input_tokens: 3,
                output_tokens: 2,
                reasoning_tokens: 1,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                total_tokens: 6,
            },
            message_id: "msg_a1".to_string(),
            raw_finish: Some("stop".to_string()),
            cost: Some(0.5),
        })
        .unwrap();
    let result = aggregator.result();
    assert_eq!(result.text, "Hello world");
    assert_eq!(result.reasoning, "think more");
    assert_eq!(
        result.output_order,
        vec![OutputOrderItem::Reasoning, OutputOrderItem::Text]
    );
    assert_eq!(result.session_id, "ses");
    assert_eq!(result.message_id, "msg_a1");
    assert_eq!(result.model, "opencode/seaglass-alpha-free");
    assert_eq!(result.agent, "plan");
    assert_eq!(result.variant.as_deref(), Some("high"));
    assert!(result.reasoning_enabled);
    assert!(result.reused_session);
    assert_eq!(result.note.as_deref(), Some("note"));
    assert_eq!(result.fallback_from.as_deref(), Some("opencode/primary"));
    assert_eq!(result.fallback_attempts, Some(2));
    assert_eq!(result.cost, Some(0.5));
    assert_eq!(result.usage.total_tokens, 6);
    let error = aggregator
        .apply(CompletionEvent::Error {
            error: ApiError::unavailable("lost").with_code("event_stream_lost"),
            usage: None,
            cost: None,
        })
        .expect_err("error event rejects");
    assert_eq!(error.code, "event_stream_lost");
}

#[tokio::test]
async fn prompt_renderers_and_token_estimate_include_preamble_and_transcript() {
    let bridge = opencode_api::adapter::common::tools::create_tool_bridge(
        &[weather_tool()],
        Some(&ToolChoice::Auto),
        Some(false),
    )
    .unwrap();
    let messages = vec![
        user("Hi"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hello".to_string(),
            ..Default::default()
        },
        user("Again"),
    ];
    let sections = render_prompt_sections(&messages, &bridge, None);
    assert!(sections[0].contains("# Tool calling"));
    assert!(sections[1].contains("[assistant]\nHello"));
    let preamble = render_prompt_preamble(&messages, &bridge, None);
    assert_eq!(preamble.len(), 1);
    let trailing_assistant = vec![
        user("Hi"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hello".to_string(),
            ..Default::default()
        },
    ];
    let preamble = render_prompt_preamble(&trailing_assistant, &bridge, None);
    assert_eq!(preamble.len(), 2);
    assert_eq!(preamble[1], "Produce the next assistant message.");

    let mut req = request();
    req.messages = messages;
    req.tools = vec![weather_tool()];
    let estimate = estimate_prompt_tokens(&req).expect("estimate");
    let baseline = estimate_prompt_tokens(&request()).expect("baseline estimate");
    assert!(estimate > baseline);
    assert!(estimate >= 1);
}

#[tokio::test]
async fn estimate_prompt_tokens_propagates_tool_choice_validation_errors() {
    let mut invalid = request();
    invalid.tool_choice = Some(ToolChoice::Required);
    let error = estimate_prompt_tokens(&invalid).expect_err("required without tools");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("tool_choice"));

    let mut unknown = request();
    unknown.tools = vec![weather_tool()];
    unknown.tool_choice = Some(ToolChoice::Named("missing".to_string()));
    let error = estimate_prompt_tokens(&unknown).expect_err("unknown named tool");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("tool_choice"));
}

#[tokio::test]
async fn response_format_schema_uses_js_json_stringify_semantics() {
    use opencode_api::adapter::common::usage::estimate_tokens;

    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![simple_turn("ok", "stop")]);
    let mut req = request();
    req.response_format = Some(ResponseFormat {
        r#type: ResponseFormatType::JsonSchema,
        name: Some("answer".to_string()),
        schema: Some(json!({
            "2": 1.0,
            "1": 1e21,
            "a": { "b": 1.5, "big": 1e-7 }
        })),
    });
    let expected_schema =
        "{\n  \"1\": 1e+21,\n  \"2\": 1,\n  \"a\": {\n    \"b\": 1.5,\n    \"big\": 1e-7\n  }\n}";
    let expected_format = format!(
        "# Response format\n\nReply with a single valid JSON value and nothing else: no prose before or after it,\nno Markdown code fence and no commentary. The calling application parses the whole\nreply as JSON.\n\nThe value must validate against this JSON Schema:\n\nSchema name: answer\n\n{expected_schema}"
    );
    let estimate = estimate_prompt_tokens(&req).expect("estimate");
    // One conversation message ("Hello": 5 ASCII chars -> 2 tokens + 4
    // per-message overhead) plus the rendered response-format preamble.
    let expected_tokens = 6 + estimate_tokens(&expected_format);
    assert_eq!(estimate, expected_tokens);

    harness.collect(req).await.expect("collect");
    let prompt = &harness.prompt_calls()[0].text;
    assert!(
        prompt.contains(expected_format.as_str()),
        "prompt: {prompt}"
    );
    assert!(!prompt.contains("1.0"));
    assert!(!prompt.contains("1e21"));
}

#[tokio::test]
async fn reasoning_snapshot_only_output_disarms_watchdog_when_reasoning_always() {
    let mut options = HarnessOptions {
        first_token_timeout_ms: 1_100,
        request_timeout_ms: 5_000,
        ..Default::default()
    };
    options.log_level = LogLevel::Silent;
    let harness = Harness::start(options).await;
    let mut config = harness.deps.config.clone();
    config.reasoning_default = opencode_api::config::ReasoningDefault::Always;
    // Rebuild deps against the same client/events/sessions but with the
    // configured reasoning default.
    let deps = CompletionDeps {
        config: config.clone(),
        ..harness.deps.clone()
    };
    let task = tokio::spawn(async move {
        collect_completion_core(request(), deps, CompletionOptions::default()).await
    });
    harness.wait_for_prompt(1).await;
    harness.push_event(
        "ses_test",
        "session.step.started",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    harness.push_event(
        "ses_test",
        "session.reasoning.ended",
        json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "text": "a thought" }),
    );
    tokio::time::sleep(Duration::from_millis(1_060)).await;
    harness.push_event(
        "ses_test",
        "session.execution.succeeded",
        json!({ "assistantMessageID": "msg_a1" }),
    );
    let collected = tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .expect("turn timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(collected.finish_reason, FinishReason::Stop);
    assert_eq!(collected.reasoning, "a thought");
}
