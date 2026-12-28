//! Completion operational wrapper: fallback, accounting and cancellation tests.
//!
//! Every test drives a real `OpencodeClient`, `EventHub`, `ModelRegistry` and
//! `SessionStore` against a loopback fake OpenCode server; no live CLI or
//! external network is involved.
#![allow(clippy::result_large_err)]
#![allow(dead_code)]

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
use opencode_api::errors::{ApiError, ErrorKind};
use opencode_api::logger::Logger;
use opencode_api::metrics::Metrics;
use opencode_api::types::{
    CollectedCompletion, CompletionEvent, InternalMessage, InternalRequest, MessageRole, Surface,
    ToolDefinition,
};
use opencode_api::upstream::client::OpencodeClient;
use opencode_api::upstream::completion::{
    aggregate_completion_events, collect_completion, run_completion, CompletionDeps,
    CompletionOptions, CompletionRunner, Orchestrator,
};
use opencode_api::upstream::events::EventHub;
use opencode_api::upstream::models::ModelRegistry;
use opencode_api::upstream::process::{
    EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
};
use opencode_api::upstream::sessions::SessionStore;
use opencode_api::upstream::turns::{TurnListFilter, TurnPhase, TurnRegistry};
use opencode_api::usage::UsageLedger;
use opencode_api::util::OrderedMap;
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
    model_fallbacks: Option<OrderedMap<Vec<String>>>,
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
            model_fallbacks: None,
        }
    }
}

struct Harness {
    state: Arc<HarnessState>,
    deps: CompletionDeps,
    metrics: Metrics,
    usage: UsageLedger,
    turns: TurnRegistry,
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
        config.model_fallbacks = options.model_fallbacks.clone();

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
        let usage = UsageLedger::default();
        let turns = TurnRegistry::new();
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
            usage,
            turns,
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

    fn push_create_error(&self, status: u16, body: Value) {
        self.state
            .create_responses
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push_back((status, body));
    }

    fn orchestrator(&self) -> Orchestrator {
        Orchestrator::new(self.deps.clone())
            .with_usage(self.usage.clone())
            .with_turns(self.turns.clone())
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
        self.collect_with(request, CompletionOptions::default())
            .await
    }

    async fn collect_with(
        &self,
        request: InternalRequest,
        options: CompletionOptions,
    ) -> Result<CollectedCompletion, ApiError> {
        collect_completion(request, self.orchestrator(), options).await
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

// ------------------------------------------------------- wrapper fixtures ---

const PRIMARY: &str = "opencode/seaglass-alpha-free";
const FALLBACK: &str = "opencode/big-pickle";
const SECOND_FALLBACK: &str = "opencode/deepseek-v4.1-flash-free";

fn fallbacks(entries: &[&str]) -> Option<OrderedMap<Vec<String>>> {
    let mut map = OrderedMap::new();
    map.insert(
        PRIMARY.to_string(),
        entries.iter().map(|entry| (*entry).to_string()).collect(),
    );
    Some(map)
}

fn created_models(harness: &Harness) -> Vec<String> {
    harness
        .create_payloads()
        .iter()
        .map(|payload| payload["model"]["id"].as_str().unwrap_or("").to_string())
        .collect()
}

fn finished_lines(harness: &Harness) -> Vec<Value> {
    harness
        .logs()
        .iter()
        .map(|line| serde_json::from_str::<Value>(line).expect("log line is JSON"))
        .filter(|line| line["msg"] == "completion finished")
        .collect()
}

fn rich_turn(text: &str, cost: f64) -> Vec<Value> {
    vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1", "agent": "build" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": text }),
        ),
        event(
            "session.step.ended",
            json!({
                "assistantMessageID": "msg_a1",
                "finish": "stop",
                "tokens": { "input": 10, "output": 2, "reasoning": 3, "cache": { "read": 5, "write": 4 } },
                "cost": cost
            }),
        ),
        event(
            "session.execution.succeeded",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
    ]
}

fn failed_turn() -> Vec<Value> {
    vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1" }),
        ),
        event(
            "session.step.ended",
            json!({
                "assistantMessageID": "msg_a1",
                "finish": "stop",
                "tokens": { "input": 10, "output": 2, "reasoning": 0, "cache": { "read": 5, "write": 0 } },
                "cost": 0.25
            }),
        ),
        event(
            "session.execution.failed",
            json!({
                "error": { "type": "provider.error", "message": "boom", "status": 500 }
            }),
        ),
    ]
}

fn request_with_secret() -> InternalRequest {
    let mut req = request();
    req.messages = vec![user("prompt-secret-should-not-be-logged")];
    req
}

fn text_only_turn() -> Vec<Value> {
    vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_a1", "agent": "build" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial-secret-response" }),
        ),
    ]
}

// ------------------------------------------------- fallback and failover ---

#[tokio::test]
async fn falls_back_when_session_creation_is_transiently_unavailable() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK, PRIMARY, FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.push_create_error(
        503,
        json!({ "type": "overloaded_error", "message": "busy" }),
    );
    harness.set_scripts(vec![rich_turn("fallback answer", 0.25)]);

    let result = harness
        .collect_with(
            request_with_secret(),
            CompletionOptions {
                request_id: Some("req-fallback".to_string()),
                key_fingerprint: Some("key:test".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("collect fallback");
    assert_eq!(result.text, "fallback answer");
    assert_eq!(result.model, FALLBACK);
    assert_eq!(result.fallback_from.as_deref(), Some(PRIMARY));
    assert_eq!(result.fallback_attempts, Some(2));
    assert_eq!(
        created_models(&harness),
        vec!["seaglass-alpha-free", "big-pickle"]
    );

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.succeeded, 1);
    assert_eq!(totals.failed, 0);
    assert_eq!(totals.cancelled, 0);
    assert_eq!(totals.input_tokens, 10);
    assert_eq!(totals.cost, 0.25);
    assert_eq!(
        harness
            .usage
            .snapshot()
            .by_model
            .get(FALLBACK)
            .map(|entry| entry.turns),
        Some(1)
    );
    assert_eq!(
        harness
            .usage
            .snapshot()
            .by_key
            .get("key:test")
            .map(|entry| entry.turns),
        Some(1)
    );

    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-fallback");
    assert_eq!(finished[0]["model"], FALLBACK);
    assert_eq!(finished[0]["outcome"], "success");
    assert_eq!(finished[0]["fallbackFrom"], PRIMARY);
    assert_eq!(finished[0]["attempts"], 2);
    assert_eq!(finished[0]["errorCode"], "");
    let serialized = finished[0].to_string();
    assert!(!serialized.contains("prompt-secret"));
    assert!(!serialized.contains("fallback answer"));
    assert!(!serde_json::to_string(&harness.usage.snapshot())
        .expect("ledger snapshot")
        .contains("prompt-secret"));

    let primary_error = [
        ("surface", "openai.chat"),
        ("model", PRIMARY),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "overloaded_error"),
    ];
    let fallback_success = [
        ("surface", "openai.chat"),
        ("model", FALLBACK),
        ("stream", "false"),
        ("finish_reason", "stop"),
        ("error_code", ""),
    ];
    assert_eq!(harness.metrics.completions.get(&primary_error), 1.0);
    assert_eq!(harness.metrics.completions.get(&fallback_success), 1.0);
}

#[tokio::test]
async fn falls_back_on_pre_output_free_tier_rate_limit_with_start_metadata() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.push_prompt_error(
        429,
        json!({ "type": "provider.free-limit", "message": "Free usage limit reached." }),
    );
    harness.set_scripts(vec![Vec::new(), rich_turn("after retry", 0.5)]);

    let mut stream = run_completion(
        request(),
        harness.orchestrator(),
        CompletionOptions {
            request_id: Some("req-fallback".to_string()),
            key_fingerprint: Some("key:test".to_string()),
            ..Default::default()
        },
    );
    let events = drain(&mut stream).await;
    match &events[0] {
        CompletionEvent::Start {
            model,
            fallback_from,
            fallback_attempts,
            ..
        } => {
            assert_eq!(model, FALLBACK);
            assert_eq!(fallback_from.as_deref(), Some(PRIMARY));
            assert_eq!(*fallback_attempts, Some(2));
        }
        other => panic!("expected start, got {other:?}"),
    }
    let collected = aggregate_completion_events(&request(), events, "build").expect("aggregate");
    assert_eq!(collected.text, "after retry");
    assert_eq!(collected.model, FALLBACK);
    assert_eq!(collected.fallback_from.as_deref(), Some(PRIMARY));
    assert_eq!(collected.fallback_attempts, Some(2));
    assert_eq!(
        created_models(&harness),
        vec!["seaglass-alpha-free", "big-pickle"]
    );

    let health = harness
        .deps
        .models
        .model_health(PRIMARY)
        .expect("primary health");
    assert_eq!(health.state, "open");
    assert_eq!(
        health.last_failure_code.as_deref(),
        Some("provider.free-limit")
    );
    assert_eq!(health.last_failure_status, Some(429));
    assert!(harness.deps.models.is_model_healthy(FALLBACK));

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.succeeded, 1);
    assert_eq!(totals.cost, 0.5);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "success");
    assert_eq!(finished[0]["fallbackFrom"], PRIMARY);
    assert_eq!(finished[0]["attempts"], 2);
    assert_eq!(finished[0]["model"], FALLBACK);
}

#[tokio::test]
async fn does_not_fall_back_after_output_has_started() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![vec![
        event(
            "session.step.started",
            json!({ "assistantMessageID": "msg_primary" }),
        ),
        event(
            "session.text.delta",
            json!({ "assistantMessageID": "msg_primary", "ordinal": 0, "delta": "partial" }),
        ),
        event(
            "session.execution.failed",
            json!({ "error": { "type": "provider.error", "message": "boom", "status": 500 } }),
        ),
    ]]);

    let error = harness
        .collect_with(
            request(),
            CompletionOptions {
                request_id: Some("req-output".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("failure after output");
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "provider.error");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.failed, 1);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "provider.error");
    assert_eq!(finished[0]["attempts"], 1);
    assert!(finished[0].get("fallbackFrom").is_none());
}

#[tokio::test]
async fn does_not_fall_back_on_caller_fault_client_error() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.push_create_error(
        400,
        json!({ "type": "invalid_request", "message": "invalid prompt" }),
    );

    let error = harness
        .collect(request())
        .await
        .expect_err("invalid prompt");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.failed, 1);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "invalid_request");
    assert_eq!(finished[0]["attempts"], 1);
}

#[tokio::test]
async fn does_not_fall_back_on_authentication_failure() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.push_create_error(
        401,
        json!({ "type": "authentication_error", "message": "bad key" }),
    );

    let error = harness.collect(request()).await.expect_err("auth failure");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "upstream_unauthorized");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "upstream_unauthorized");
    assert_eq!(finished[0]["attempts"], 1);
}

#[tokio::test]
async fn does_not_fall_back_on_timeout() {
    let harness = Harness::start(HarnessOptions {
        first_token_timeout_ms: 100,
        request_timeout_ms: 1_000,
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![Vec::new()]);

    let error = harness.collect(request()).await.expect_err("timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.failed, 1);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "timeout_error");
    assert_eq!(finished[0]["attempts"], 1);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    assert_eq!(
        harness.metrics.time_to_first_token.count(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
        ]),
        0
    );
}

#[tokio::test]
async fn prefers_a_healthy_fallback_over_an_unhealthy_primary() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        ..Default::default()
    })
    .await;
    let mut failure = ApiError::new(
        429,
        ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            ..Default::default()
        },
    );
    failure.retry_after_ms = Some(60_000);
    assert!(harness.deps.models.record_model_failure(PRIMARY, failure));
    harness.set_scripts(vec![rich_turn("answer from fallback", 0.25)]);

    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.text, "answer from fallback");
    assert_eq!(result.model, FALLBACK);
    assert_eq!(result.fallback_from.as_deref(), Some(PRIMARY));
    assert_eq!(result.fallback_attempts, Some(1));
    assert_eq!(created_models(&harness), vec!["big-pickle"]);
    assert_eq!(harness.prompt_calls().len(), 1);
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.succeeded, 1);
}

#[tokio::test]
async fn skips_an_unhealthy_fallback_while_another_healthy_fallback_remains() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK, SECOND_FALLBACK]),
        ..Default::default()
    })
    .await;
    let overloaded = ApiError::new(
        503,
        ErrorKind::OverloadedError,
        "busy",
        opencode_api::errors::ApiErrorOptions {
            code: Some("overloaded_error".to_string()),
            ..Default::default()
        },
    );
    assert!(harness
        .deps
        .models
        .record_model_failure(FALLBACK, overloaded));
    let mut limited = ApiError::new(
        429,
        ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            ..Default::default()
        },
    );
    limited.retry_after_ms = Some(60_000);
    assert!(harness.deps.models.record_model_failure(PRIMARY, limited));
    harness.set_scripts(vec![rich_turn("answer from second", 0.25)]);

    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.text, "answer from second");
    assert_eq!(result.model, SECOND_FALLBACK);
    assert_eq!(result.fallback_from.as_deref(), Some(PRIMARY));
    assert_eq!(result.fallback_attempts, Some(1));
    assert_eq!(created_models(&harness), vec!["deepseek-v4.1-flash-free"]);
}

#[tokio::test]
async fn records_retryable_failure_and_attempts_primary_when_all_candidates_are_unhealthy() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        ..Default::default()
    })
    .await;
    harness.push_prompt_error(
        429,
        json!({ "type": "provider.free-limit", "message": "limited" }),
    );
    harness.set_scripts(vec![
        Vec::new(),
        rich_turn("fallback answer", 0.25),
        rich_turn("primary answer", 0.25),
    ]);

    let first = harness.collect(request()).await.expect("first collect");
    assert_eq!(first.model, FALLBACK);
    assert_eq!(first.fallback_from.as_deref(), Some(PRIMARY));
    assert_eq!(first.fallback_attempts, Some(2));
    assert_eq!(
        created_models(&harness),
        vec!["seaglass-alpha-free", "big-pickle"]
    );
    let health = harness
        .deps
        .models
        .model_health(PRIMARY)
        .expect("primary health");
    assert_eq!(health.state, "open");
    assert_eq!(
        health.last_failure_code.as_deref(),
        Some("provider.free-limit")
    );
    assert_eq!(health.last_failure_status, Some(429));
    assert!(!health.healthy);

    let overloaded = ApiError::new(
        503,
        ErrorKind::OverloadedError,
        "busy",
        opencode_api::errors::ApiErrorOptions {
            code: Some("overloaded_error".to_string()),
            ..Default::default()
        },
    );
    assert!(harness
        .deps
        .models
        .record_model_failure(FALLBACK, overloaded));

    let second = harness.collect(request()).await.expect("second collect");
    assert_eq!(second.text, "primary answer");
    assert_eq!(second.model, PRIMARY);
    assert_eq!(second.fallback_from, None);
    assert_eq!(second.fallback_attempts, None);
    assert_eq!(
        created_models(&harness),
        vec!["seaglass-alpha-free", "big-pickle", "seaglass-alpha-free"]
    );
    let health = harness
        .deps
        .models
        .model_health(PRIMARY)
        .expect("primary health");
    assert_eq!(health.state, "closed");
    assert!(health.healthy);
    assert_eq!(health.consecutive_failures, 0);
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 2);
    assert_eq!(totals.succeeded, 2);
}

#[tokio::test]
async fn event_stream_unavailable_does_not_poison_health_or_walk_fallbacks() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness
        .state
        .event_unavailable
        .store(true, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);

    let error = tokio::time::timeout(Duration::from_secs(8), harness.collect(request()))
        .await
        .expect("event stream unavailable timeout")
        .expect_err("event stream unavailable");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "event_stream_unavailable");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert!(harness.prompt_calls().is_empty());
    assert!(
        harness.deps.models.health_snapshot().entries.is_empty(),
        "a gateway-local event-stream outage must not open a model cooldown"
    );
    assert!(harness.deps.models.is_model_healthy(PRIMARY));
    assert!(harness.deps.models.is_model_healthy(FALLBACK));
}

#[tokio::test]
async fn event_stream_lost_does_not_poison_model_health() {
    let harness = Harness::start(HarnessOptions {
        event_grace_ms: 50,
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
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
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial" }),
        ),
    ]]);
    let mut stream = run_completion(
        request(),
        harness.orchestrator(),
        CompletionOptions {
            request_id: Some("req-stream-lost".to_string()),
            ..Default::default()
        },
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
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert_eq!(harness.prompt_calls().len(), 1);
    assert!(
        harness.deps.models.health_snapshot().entries.is_empty(),
        "losing the event stream must not blame the model"
    );
    assert!(harness.deps.models.is_model_healthy(PRIMARY));
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["model"], PRIMARY);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "event_stream_lost");
    assert!(finished[0].get("fallbackFrom").is_none());
}

#[tokio::test]
async fn failed_fallback_before_start_blames_the_fallback_in_ledger_and_audit() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    let mut failure = ApiError::new(
        429,
        ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            ..Default::default()
        },
    );
    failure.retry_after_ms = Some(60_000);
    assert!(harness.deps.models.record_model_failure(PRIMARY, failure));
    harness.push_create_error(
        400,
        json!({ "type": "invalid_request", "message": "bad fallback" }),
    );

    let error = harness
        .collect(request())
        .await
        .expect_err("fallback failed before start");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(
        created_models(&harness),
        vec!["big-pickle"],
        "the unhealthy primary must never be attempted"
    );
    assert!(harness.prompt_calls().is_empty());
    let snapshot = harness.usage.snapshot();
    assert_eq!(
        snapshot.by_model.get(FALLBACK).map(|entry| entry.turns),
        Some(1)
    );
    assert!(
        snapshot.by_model.get(PRIMARY).is_none(),
        "the ledger must not blame the unattempted primary"
    );
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["model"], FALLBACK);
    assert_eq!(finished[0]["fallbackFrom"], PRIMARY);
    assert_eq!(finished[0]["attempts"], 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "invalid_request");
}

#[tokio::test]
async fn fallback_failure_then_primary_success_has_no_fallback_metadata() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    let mut failure = ApiError::new(
        429,
        ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            ..Default::default()
        },
    );
    failure.retry_after_ms = Some(60_000);
    assert!(harness.deps.models.record_model_failure(PRIMARY, failure));
    harness.push_create_error(
        503,
        json!({ "type": "overloaded_error", "message": "fallback busy" }),
    );
    harness.set_scripts(vec![rich_turn("primary answer", 0.25)]);

    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.text, "primary answer");
    assert_eq!(result.model, PRIMARY);
    assert_eq!(result.fallback_from, None);
    assert_eq!(result.fallback_attempts, None);
    assert_eq!(
        created_models(&harness),
        vec!["big-pickle", "seaglass-alpha-free"]
    );
    let snapshot = harness.usage.snapshot();
    assert_eq!(
        snapshot.by_model.get(PRIMARY).map(|entry| entry.turns),
        Some(1)
    );
    assert!(
        snapshot.by_model.get(FALLBACK).is_none(),
        "the failed fallback attempt must not own the settled turn"
    );
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["model"], PRIMARY);
    assert_eq!(finished[0]["attempts"], 2);
    assert_eq!(finished[0]["outcome"], "success");
    assert!(
        finished[0].get("fallbackFrom").is_none(),
        "the primary answered, so the audit must not report a fallback"
    );
}

#[tokio::test]
async fn caller_cancel_during_prompt_does_not_fallback_and_settles_cancelled() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(300, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);
    let signal = CancelToken::new();
    let req = request();
    let runner = harness.orchestrator();
    let options = CompletionOptions {
        signal: Some(signal.clone()),
        request_id: Some("req-client-cancel".to_string()),
        ..Default::default()
    };
    let task = tokio::spawn(async move { collect_completion(req, runner, options).await });
    harness.wait_for_prompt(1).await;
    signal.cancel();
    let error = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("cancel timeout")
        .expect("join")
        .expect_err("cancelled");
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.failed, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-client-cancel");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "error");
    assert_eq!(finished[0]["errorCode"], "timeout_error");
    assert_eq!(finished[0]["attempts"], 1);
    assert!(finished[0].get("fallbackFrom").is_none());
    assert_eq!(harness.turns.size(), 0);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    wait_for_sessions_empty(&harness).await;
}

// ------------------------------------------- metrics, ledger and audit ---

#[tokio::test]
async fn records_active_ttft_metrics_and_one_success_settlement() {
    let harness = Harness::start(HarnessOptions {
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(80, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("Visible answer secret", 0.25)]);
    let runner = harness.orchestrator();
    let req = request_with_secret();
    let task = tokio::spawn(async move {
        collect_completion(
            req,
            runner,
            CompletionOptions {
                request_id: Some("req-abc".to_string()),
                key_fingerprint: Some("key:1234".to_string()),
                ..Default::default()
            },
        )
        .await
    });
    let active = [("surface", "openai.chat"), ("stream", "false")];
    wait_until(
        || harness.metrics.active_completions.get(&active) == 1.0,
        Duration::from_secs(2),
        "active completion gauge",
    )
    .await;
    let result = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("completion timeout")
        .expect("join")
        .expect("collect");
    assert_eq!(result.text, "Visible answer secret");
    assert_eq!(harness.metrics.active_completions.get(&active), 0.0);
    let ttft_labels = [
        ("surface", "openai.chat"),
        ("model", PRIMARY),
        ("stream", "false"),
    ];
    assert_eq!(harness.metrics.time_to_first_token.count(&ttft_labels), 1);
    assert!(harness.metrics.time_to_first_token.sum(&ttft_labels) >= 0.0);
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", PRIMARY), ("direction", "input")]),
        10.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", PRIMARY), ("direction", "output")]),
        2.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", PRIMARY), ("direction", "reasoning")]),
        3.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", PRIMARY), ("direction", "cache_read")]),
        5.0
    );
    assert_eq!(
        harness
            .metrics
            .tokens
            .get(&[("model", PRIMARY), ("direction", "cache_write")]),
        4.0
    );
    assert_eq!(harness.metrics.cost.get(&[("model", PRIMARY)]), 0.25);
    let labels = [
        ("surface", "openai.chat"),
        ("model", PRIMARY),
        ("stream", "false"),
        ("finish_reason", "stop"),
        ("error_code", ""),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);

    let snapshot = harness.usage.snapshot();
    assert_eq!(snapshot.totals.turns, 1);
    assert_eq!(snapshot.totals.succeeded, 1);
    assert_eq!(snapshot.totals.failed, 0);
    assert_eq!(snapshot.totals.cancelled, 0);
    assert_eq!(snapshot.totals.input_tokens, 10);
    assert_eq!(snapshot.totals.output_tokens, 2);
    assert_eq!(snapshot.totals.reasoning_tokens, 3);
    assert_eq!(snapshot.totals.cache_read_tokens, 5);
    assert_eq!(snapshot.totals.cache_write_tokens, 4);
    assert_eq!(snapshot.totals.cost, 0.25);
    assert_eq!(snapshot.totals.cost_reported_turns, 1);
    assert_eq!(
        snapshot.by_model.get(PRIMARY).map(|entry| entry.turns),
        Some(1)
    );
    assert_eq!(
        snapshot
            .by_surface
            .get("openai.chat")
            .map(|entry| entry.turns),
        Some(1)
    );
    assert_eq!(
        snapshot.by_key.get("key:1234").map(|entry| entry.turns),
        Some(1)
    );
    assert!(!serde_json::to_string(&snapshot)
        .expect("ledger json")
        .contains("prompt-secret"));

    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    let line = &finished[0];
    assert_eq!(line["level"], 30);
    assert_eq!(line["requestId"], "req-abc");
    assert_eq!(line["surface"], "openai.chat");
    assert_eq!(line["model"], PRIMARY);
    assert_eq!(line["stream"], false);
    assert_eq!(line["outcome"], "success");
    assert_eq!(line["finishReason"], "stop");
    assert_eq!(line["errorCode"], "");
    assert_eq!(line["sessionId"], "ses_test");
    assert_eq!(line["reusedSession"], false);
    assert_eq!(line["attempts"], 1);
    assert!(line["durationMs"]
        .as_f64()
        .is_some_and(|value| value >= 0.0));
    assert!(line["firstTokenMs"]
        .as_f64()
        .is_some_and(|value| value >= 0.0));
    assert_eq!(line["inputTokens"], 10);
    assert_eq!(line["outputTokens"], 2);
    assert_eq!(line["reasoningTokens"], 3);
    assert_eq!(line["cacheReadTokens"], 5);
    assert_eq!(line["cacheWriteTokens"], 4);
    assert_eq!(line["cost"], 0.25);
    assert!(line.get("fallbackFrom").is_none());
    let serialized = line.to_string();
    assert!(!serialized.contains("prompt-secret"));
    assert!(!serialized.contains("Visible answer secret"));
    assert_eq!(harness.turns.size(), 0);
}

#[tokio::test]
async fn settles_a_failed_turn_once_with_usage_cost_and_audit() {
    let harness = Harness::start(HarnessOptions {
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![failed_turn()]);

    let error = harness
        .collect_with(
            request_with_secret(),
            CompletionOptions {
                request_id: Some("req-fail".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("failed turn");
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "provider.error");

    let snapshot = harness.usage.snapshot();
    assert_eq!(snapshot.totals.turns, 1);
    assert_eq!(snapshot.totals.failed, 1);
    assert_eq!(snapshot.totals.succeeded, 0);
    assert_eq!(snapshot.totals.cancelled, 0);
    assert_eq!(snapshot.totals.input_tokens, 10);
    assert_eq!(snapshot.totals.output_tokens, 2);
    assert_eq!(snapshot.totals.cache_read_tokens, 5);
    assert_eq!(snapshot.totals.cost, 0.25);
    assert_eq!(snapshot.totals.cost_reported_turns, 1);
    assert_eq!(
        snapshot.by_key.get("anonymous").map(|entry| entry.turns),
        Some(1)
    );
    assert_eq!(
        snapshot.by_model.get(PRIMARY).map(|entry| entry.turns),
        Some(1)
    );

    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    let line = &finished[0];
    assert_eq!(line["requestId"], "req-fail");
    assert_eq!(line["outcome"], "failed");
    assert_eq!(line["finishReason"], "error");
    assert_eq!(line["errorCode"], "provider.error");
    assert_eq!(line["inputTokens"], 10);
    assert_eq!(line["outputTokens"], 2);
    assert_eq!(line["cacheReadTokens"], 5);
    assert_eq!(line["cost"], 0.25);
    assert_eq!(line["attempts"], 1);
    assert_eq!(line["sessionId"], "ses_test");
    assert!(line.get("fallbackFrom").is_none());
    let serialized = line.to_string();
    assert!(!serialized.contains("prompt-secret"));
    assert!(!serialized.contains("boom"));

    let labels = [
        ("surface", "openai.chat"),
        ("model", PRIMARY),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "provider.error"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    assert_eq!(harness.turns.size(), 0);
}

#[tokio::test]
async fn zero_reported_cost_is_recorded_in_ledger_and_audit_but_not_positive_metric() {
    let harness = Harness::start(HarnessOptions {
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![rich_turn("zero cost", 0.0)]);

    let result = harness.collect(request()).await.expect("collect");
    assert_eq!(result.cost, Some(0.0));
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cost, 0.0);
    assert_eq!(totals.cost_reported_turns, 1);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["cost"], 0.0);
    assert_eq!(harness.metrics.cost.get(&[("model", PRIMARY)]), 0.0);
}

#[tokio::test]
async fn abandonment_settles_cancelled_once_and_cleans_up() {
    let harness = Harness::start(HarnessOptions {
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.set_scripts(vec![rich_turn("partial-secret-response", 0.25)]);
    let mut stream = run_completion(
        request_with_secret(),
        harness.orchestrator(),
        CompletionOptions {
            request_id: Some("req-abandon".to_string()),
            ..Default::default()
        },
    );
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("first event timeout")
        .expect("stream ended");
    assert!(matches!(first, CompletionEvent::Start { .. }));
    let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("second event timeout")
        .expect("stream ended");
    assert!(matches!(second, CompletionEvent::TextDelta { .. }));
    drop(stream);

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.succeeded, 0);
    assert_eq!(totals.failed, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-abandon");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "cancelled");
    assert_eq!(finished[0]["errorCode"], "");
    assert_eq!(finished[0]["sessionId"], "ses_test");
    assert_eq!(finished[0]["attempts"], 1);
    let serialized = finished[0].to_string();
    assert!(!serialized.contains("prompt-secret"));
    assert!(!serialized.contains("partial-secret-response"));
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    assert_eq!(harness.turns.size(), 0);
    wait_for_sessions_empty(&harness).await;
    assert_eq!(harness.usage.snapshot().totals.turns, 1);
    assert_eq!(finished_lines(&harness).len(), 1);
}

#[tokio::test]
async fn audit_bounds_unmapped_error_code_and_logs_debug() {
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
                "error": { "type": "provider.exploded", "message": "boom", "status": 500 }
            }),
        ),
    ]]);

    let error = harness
        .collect_with(
            request_with_secret(),
            CompletionOptions {
                request_id: Some("req-unknown".to_string()),
                ..Default::default()
            },
        )
        .await
        .expect_err("unknown error code");
    assert_eq!(error.status, 502);
    assert_eq!(error.code, "provider.exploded");
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.failed, 1);
    assert_eq!(totals.input_tokens, 7);
    assert_eq!(totals.output_tokens, 2);

    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["outcome"], "failed");
    assert_eq!(finished[0]["errorCode"], "other");
    assert_eq!(finished[0]["inputTokens"], 7);
    assert_eq!(finished[0]["outputTokens"], 2);
    assert!(!finished[0].to_string().contains("prompt-secret"));
    assert!(harness.logs().iter().any(|line| {
        line.contains("unmapped upstream error code reported as other")
            && line.contains("\"code\":\"provider.exploded\"")
    }));
    let labels = [
        ("surface", "openai.chat"),
        ("model", PRIMARY),
        ("stream", "false"),
        ("finish_reason", "error"),
        ("error_code", "other"),
    ];
    assert_eq!(harness.metrics.completions.get(&labels), 1.0);
}

// ------------------------------------------- targeted turn cancellation ---

#[tokio::test]
async fn operator_cancel_by_turn_id_pre_output_is_request_cancelled_and_never_falls_back() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.state.prompt_delay_ms.store(300, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);
    let runner = harness.orchestrator();
    let mut req = request();
    req.stream = true;
    req.messages = vec![user("prompt-secret-should-not-be-logged")];
    let task = tokio::spawn(async move {
        let mut stream = run_completion(
            req,
            runner,
            CompletionOptions {
                request_id: Some("req-cancel-turn".to_string()),
                ..Default::default()
            },
        );
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event);
        }
        events
    });
    harness.wait_for_prompt(1).await;
    let turn = harness
        .turns
        .list(TurnListFilter::new())
        .into_iter()
        .next()
        .expect("registered turn");
    assert_eq!(turn.phase, TurnPhase::Preparing);
    assert_eq!(turn.request_id.as_deref(), Some("req-cancel-turn"));
    assert!(harness.turns.cancel(&turn.turn_id));
    let events = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert_eq!(events.len(), 1);
    match &events[0] {
        CompletionEvent::Error { error, usage, cost } => {
            assert_eq!(error.status, 503);
            assert_eq!(error.code, "request_cancelled");
            assert_eq!(error.message, "The request was cancelled by an operator.");
            assert!(usage.is_none());
            assert!(cost.is_none());
        }
        other => panic!("expected operator cancellation error, got {other:?}"),
    }
    assert!(!events.iter().any(|event| matches!(
        event,
        CompletionEvent::Start { .. } | CompletionEvent::End { .. }
    )));
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.failed, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-cancel-turn");
    assert_eq!(finished[0]["stream"], true);
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "cancelled");
    assert_eq!(finished[0]["errorCode"], "request_cancelled");
    assert_eq!(finished[0]["attempts"], 1);
    assert!(finished[0].get("fallbackFrom").is_none());
    assert_eq!(harness.turns.size(), 0);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "true"),]),
        0.0
    );
    wait_for_sessions_empty(&harness).await;
}

#[tokio::test]
async fn operator_cancel_during_event_stream_connect_returns_promptly() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness
        .state
        .event_unavailable
        .store(true, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);
    let runner = harness.orchestrator();
    let task = tokio::spawn(async move {
        collect_completion(
            request_with_secret(),
            runner,
            CompletionOptions {
                request_id: Some("req-connect-cancel".to_string()),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_create(1).await;
    wait_until(
        || harness.deps.events.started(),
        Duration::from_secs(2),
        "event stream connect wait",
    )
    .await;
    let turn = harness
        .turns
        .list(TurnListFilter::new())
        .into_iter()
        .next()
        .expect("registered turn");
    let started = Instant::now();
    assert!(harness.turns.cancel(&turn.turn_id));
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("cancel during connect must not wait for the five second connect timeout")
        .expect("join")
        .expect_err("cancelled");
    assert!(started.elapsed() < Duration::from_millis(800));
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert!(harness.prompt_calls().is_empty());
    assert!(
        harness.deps.models.health_snapshot().entries.is_empty(),
        "operator cancellation must not record a model failure"
    );
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.failed, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-connect-cancel");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["errorCode"], "request_cancelled");
    assert!(finished[0].get("fallbackFrom").is_none());
    assert_eq!(harness.turns.size(), 0);
    wait_for_sessions_empty(&harness).await;
    harness.wait_for_deleted(1).await;
}

#[tokio::test]
async fn operator_cancel_by_request_id_buffered_settles_cancelled_once() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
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
            "session.text.delta",
            json!({ "assistantMessageID": "msg_a1", "ordinal": 0, "delta": "partial-secret-response" }),
        ),
    ]]);
    let runner = harness.orchestrator();
    let caller = CancelToken::new();
    let caller_signal = caller.clone();
    let task = tokio::spawn(async move {
        collect_completion(
            request_with_secret(),
            runner,
            CompletionOptions {
                signal: Some(caller_signal),
                request_id: Some("req-cancel".to_string()),
                ..Default::default()
            },
        )
        .await
    });
    wait_until(
        || {
            harness
                .turns
                .list(TurnListFilter::new())
                .iter()
                .any(|turn| turn.phase == TurnPhase::Running)
                && harness.metrics.time_to_first_token.count(&[
                    ("surface", "openai.chat"),
                    ("model", PRIMARY),
                    ("stream", "false"),
                ]) > 0
        },
        Duration::from_secs(3),
        "running turn with first visible token",
    )
    .await;
    assert_eq!(harness.turns.cancel_by_request_id("req-cancel"), 1);
    let error = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("cancel timeout")
        .expect("join")
        .expect_err("cancelled");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert!(!caller.is_cancelled());
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "request_cancelled"),
        ]),
        1.0
    );
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "timeout_error"),
        ]),
        0.0
    );

    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.failed, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-cancel");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "cancelled");
    assert_eq!(finished[0]["errorCode"], "request_cancelled");
    assert_eq!(finished[0]["attempts"], 1);
    assert!(finished[0]["firstTokenMs"].is_number());
    assert!(finished[0].get("fallbackFrom").is_none());
    let serialized = finished[0].to_string();
    assert!(!serialized.contains("prompt-secret"));
    assert!(!serialized.contains("partial-secret-response"));
    assert_eq!(harness.turns.size(), 0);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    wait_for_sessions_empty(&harness).await;
}

#[tokio::test]
async fn operator_cancel_during_delayed_create_with_combined_signals_records_request_cancelled() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.state.create_delay_ms.store(300, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);
    let caller = CancelToken::new();
    let caller_signal = caller.clone();
    let runner = harness.orchestrator();
    let task = tokio::spawn(async move {
        collect_completion(
            request_with_secret(),
            runner,
            CompletionOptions {
                signal: Some(caller_signal),
                request_id: Some("req-create-cancel".to_string()),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_create(1).await;
    let turn = harness
        .turns
        .list(TurnListFilter::new())
        .into_iter()
        .next()
        .expect("registered turn");
    assert_eq!(turn.phase, TurnPhase::Preparing);
    assert!(harness.turns.cancel(&turn.turn_id));
    let error = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("cancel timeout")
        .expect("join")
        .expect_err("cancelled");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert!(!caller.is_cancelled());
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert!(harness.prompt_calls().is_empty());
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "request_cancelled"),
        ]),
        1.0
    );
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "timeout_error"),
        ]),
        0.0
    );
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    assert_eq!(totals.failed, 0);
    assert_eq!(totals.succeeded, 0);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-create-cancel");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "error");
    assert_eq!(finished[0]["errorCode"], "request_cancelled");
    assert_eq!(finished[0]["attempts"], 1);
    assert_eq!(finished[0]["sessionId"], Value::Null);
    assert!(finished[0].get("fallbackFrom").is_none());
    assert_eq!(harness.turns.size(), 0);
    assert_eq!(
        harness
            .metrics
            .active_completions
            .get(&[("surface", "openai.chat"), ("stream", "false"),]),
        0.0
    );
    wait_for_sessions_empty(&harness).await;
}

#[tokio::test]
async fn operator_cancel_during_create_audits_error_finish_reason() {
    let harness = Harness::start(HarnessOptions {
        model_fallbacks: fallbacks(&[FALLBACK]),
        log_level: LogLevel::Info,
        capture_logs: true,
        ..Default::default()
    })
    .await;
    harness.state.create_delay_ms.store(300, Ordering::SeqCst);
    harness.set_scripts(vec![rich_turn("fallback should not run", 0.25)]);
    let runner = harness.orchestrator();
    let task = tokio::spawn(async move {
        collect_completion(
            request_with_secret(),
            runner,
            CompletionOptions {
                request_id: Some("req-create-turn-cancel".to_string()),
                ..Default::default()
            },
        )
        .await
    });
    harness.wait_for_create(1).await;
    let turn = harness
        .turns
        .list(TurnListFilter::new())
        .into_iter()
        .next()
        .expect("registered turn");
    assert_eq!(turn.phase, TurnPhase::Preparing);
    assert!(harness.turns.cancel(&turn.turn_id));
    let error = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("cancel timeout")
        .expect("join")
        .expect_err("cancelled");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
    assert_eq!(created_models(&harness), vec!["seaglass-alpha-free"]);
    assert!(harness.prompt_calls().is_empty());
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "request_cancelled"),
        ]),
        1.0
    );
    assert_eq!(
        harness.metrics.completions.get(&[
            ("surface", "openai.chat"),
            ("model", PRIMARY),
            ("stream", "false"),
            ("finish_reason", "error"),
            ("error_code", "timeout_error"),
        ]),
        0.0
    );
    let totals = harness.usage.snapshot().totals;
    assert_eq!(totals.turns, 1);
    assert_eq!(totals.cancelled, 1);
    let finished = finished_lines(&harness);
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["requestId"], "req-create-turn-cancel");
    assert_eq!(finished[0]["outcome"], "cancelled");
    assert_eq!(finished[0]["finishReason"], "error");
    assert_eq!(finished[0]["errorCode"], "request_cancelled");
    assert_eq!(finished[0]["attempts"], 1);
    assert!(finished[0].get("fallbackFrom").is_none());
    assert_eq!(harness.turns.size(), 0);
    wait_for_sessions_empty(&harness).await;
}

#[tokio::test]
async fn completion_runner_trait_is_object_safe_and_free_functions_delegate() {
    let harness = Harness::start(HarnessOptions::default()).await;
    harness.set_scripts(vec![
        rich_turn("first", 0.0),
        rich_turn("second", 0.0),
        rich_turn("third", 0.0),
    ]);
    let runner: Arc<dyn CompletionRunner> = Arc::new(harness.orchestrator());
    let first = runner
        .collect(request(), CompletionOptions::default())
        .await
        .expect("trait collect");
    assert_eq!(first.text, "first");
    let mut stream = runner.run(request(), CompletionOptions::default());
    let events = drain(&mut stream).await;
    let second = aggregate_completion_events(&request(), events, "build").expect("aggregate");
    assert_eq!(second.text, "second");
    assert_eq!(harness.usage.snapshot().totals.turns, 2);

    let third = collect_completion(
        request(),
        harness.deps.clone(),
        CompletionOptions::default(),
    )
    .await
    .expect("free function with core deps");
    assert_eq!(third.text, "third");
    assert_eq!(harness.usage.snapshot().totals.turns, 2);
    assert_eq!(harness.turns.size(), 0);
}
