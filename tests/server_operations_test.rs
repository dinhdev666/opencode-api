//! Server assembly, operations routes, middleware and CLI/startup coverage.
//!
//! The tests drive the real assembled router over a loopback socket so the
//! middleware pipeline, body handling, SSE capture and connection shutdown are
//! exercised end to end, mirroring the Node oracle's `buildServer(ctx)` tests.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opencode_api::config::{load_config_from, Config};
use opencode_api::context::AppContext;
use opencode_api::errors::ApiError;
use opencode_api::http::drain::DrainController;
use opencode_api::http::ShutdownServer;
use opencode_api::logger::Logger;
use opencode_api::metrics::Metrics;
use opencode_api::routes::admin::AdminState;
use opencode_api::server::{build_server, serve, serve_with_options, ServerHandle, ServerOptions};
use opencode_api::types::opencode::{
    AgentInfo, ModelCapabilities, ModelInfo, ModelTime, ProviderInfo, Variant,
};
use opencode_api::types::{
    CollectedCompletion, CompletionEvent, FinishReason, InternalRequest, Usage, EMPTY_USAGE,
};
use opencode_api::upstream::client::OpencodeClient;
use opencode_api::upstream::completion::{
    aggregate_completion_events, CompletionOptions, CompletionRunner, EventStream,
};
use opencode_api::upstream::events::EventHub;
use opencode_api::upstream::health::ModelFailureLike;
use opencode_api::upstream::models::{CatalogueSource, ModelRegistry};
use opencode_api::upstream::process::{
    ProbeFn, ProbeResult, UpstreamProcess, UpstreamProcessOptions,
};
use opencode_api::upstream::sessions::SessionStore;
use opencode_api::upstream::turns::TurnRegistry;
use opencode_api::usage::UsageLedger;
use opencode_api::CancelToken;
use serde_json::{json, Value};
use tokio::net::TcpListener;

// ----------------------------------------------------------------- helpers ---

const AUTH: &[(&str, &str)] = &[("authorization", "Bearer test-key")];
const CHAT_MODEL: &str = "opencode/big-pickle";

struct FakeSource {
    models: Mutex<Vec<ModelInfo>>,
    providers: Vec<ProviderInfo>,
    agents: Vec<AgentInfo>,
}

impl FakeSource {
    fn new() -> Self {
        Self {
            models: Mutex::new(vec![
                model_info("big-pickle", "Big Pickle", &["text"]),
                model_info(
                    "deepseek-v4.1-flash-free",
                    "DeepSeek V4.1 Flash Free",
                    &["text", "image"],
                ),
            ]),
            providers: vec![serde_json::from_value(json!({
                "id": "opencode",
                "name": "OpenCode",
                "activation": "enabled",
                "package": "@opencode/ai/providers/openai-compatible",
            }))
            .expect("provider")],
            agents: vec![
                serde_json::from_value(json!({
                    "id": "build", "name": "Build", "mode": "primary", "hidden": false, "request": {}
                }))
                .expect("agent"),
                serde_json::from_value(json!({
                    "id": "plan", "name": "Plan", "mode": "primary", "hidden": false, "request": {}
                }))
                .expect("agent"),
            ],
        }
    }
}

#[async_trait::async_trait]
impl CatalogueSource for FakeSource {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        Ok(self.models.lock().unwrap().clone())
    }

    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        Ok(self.providers.clone())
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        Ok(self.agents.clone())
    }
}

fn model_info(id: &str, name: &str, input: &[&str]) -> ModelInfo {
    ModelInfo {
        id: id.to_string(),
        model_id: id.to_string(),
        provider_id: "opencode".to_string(),
        canonical: Some("opencode".to_string()),
        r#type: Some("chat".to_string()),
        family: None,
        name: name.to_string(),
        compatibility: None,
        package: None,
        settings: None,
        headers: None,
        body: None,
        capabilities: ModelCapabilities {
            tools: true,
            freeform: None,
            input: input.iter().map(|value| value.to_string()).collect(),
            output: vec!["text".to_string()],
            temperature: Some(true),
        },
        variants: Vec::<Variant>::new(),
        time: ModelTime {
            released: 1_792_195_200_000,
        },
        cost: Vec::new(),
        status: "active".to_string(),
        enabled: true,
        limit: Default::default(),
    }
}

struct Gate {
    semaphore: tokio::sync::Semaphore,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            semaphore: tokio::sync::Semaphore::new(0),
        })
    }

    fn release(&self) {
        self.semaphore.add_permits(10_000);
    }

    async fn wait(&self) {
        if let Ok(permit) = self.semaphore.acquire().await {
            permit.forget();
        }
    }
}

struct ScriptRunner {
    runs: Arc<AtomicUsize>,
    gate: Option<Arc<Gate>>,
    signals: Arc<Mutex<Vec<CancelToken>>>,
}

fn default_events(request: &InternalRequest) -> Vec<CompletionEvent> {
    let usage = Usage {
        input_tokens: 12,
        output_tokens: 4,
        total_tokens: 16,
        ..EMPTY_USAGE
    };
    vec![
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
        },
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

impl CompletionRunner for ScriptRunner {
    fn run(&self, request: InternalRequest, options: CompletionOptions) -> EventStream {
        let runs = self.runs.clone();
        let gate = self.gate.clone();
        let signal = options.signal.clone();
        if let Some(signal) = &signal {
            self.signals.lock().unwrap().push(signal.clone());
        }
        Box::pin(async_stream::stream! {
            runs.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &gate {
                gate.wait().await;
            }
            for event in default_events(&request) {
                if signal.as_ref().is_some_and(CancelToken::is_cancelled) {
                    break;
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
        let runs = self.runs.clone();
        let gate = self.gate.clone();
        if let Some(signal) = &options.signal {
            self.signals.lock().unwrap().push(signal.clone());
        }
        Box::pin(async move {
            runs.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &gate {
                gate.wait().await;
            }
            aggregate_completion_events(&request, default_events(&request), "build")
        })
    }
}

fn base_env() -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert("OPENCODE_API_KEYS".to_string(), "test-key".to_string());
    env.insert("OPENCODE_METRICS_ENABLED".to_string(), "false".to_string());
    env.insert("OPENCODE_LOG_LEVEL".to_string(), "silent".to_string());
    env.insert("OPENCODE_SSE_HEARTBEAT_MS".to_string(), "0".to_string());
    env.insert("OPENCODE_AUTOSTART".to_string(), "false".to_string());
    env.insert(
        "OPENCODE_SERVER_URL".to_string(),
        "http://127.0.0.1:20124".to_string(),
    );
    env.insert("OPENCODE_SERVER_PASSWORD".to_string(), "pw".to_string());
    env.insert("OPENCODE_SESSION_PERSIST".to_string(), "false".to_string());
    env
}

fn config_with(env: &[(&str, &str)]) -> Config {
    let mut map = base_env();
    for (key, value) in env {
        map.insert((*key).to_string(), value.to_string());
    }
    load_config_from(&map, Path::new("/tmp"), false, |_| {}).expect("test config")
}

struct TestApp {
    ctx: Arc<AppContext>,
    addr: SocketAddr,
    handle: ServerHandle,
    runs: Arc<AtomicUsize>,
    signals: Arc<Mutex<Vec<CancelToken>>>,
    logs: Arc<Mutex<Vec<String>>>,
    client: reqwest::Client,
}

impl TestApp {
    async fn boot(env: &[(&str, &str)]) -> Self {
        Self::boot_with(env, None).await
    }

    async fn boot_with(env: &[(&str, &str)], gate: Option<Arc<Gate>>) -> Self {
        Self::boot_with_options(env, gate, ServerOptions::default()).await
    }

    async fn boot_with_options(
        env: &[(&str, &str)],
        gate: Option<Arc<Gate>>,
        options: ServerOptions,
    ) -> Self {
        Self::boot_with_probe(env, gate, options, None).await
    }

    async fn boot_with_probe(
        env: &[(&str, &str)],
        gate: Option<Arc<Gate>>,
        options: ServerOptions,
        probe: Option<ProbeFn>,
    ) -> Self {
        let config = config_with(env);
        let logs = Arc::new(Mutex::new(Vec::new()));
        let log = {
            let logs = logs.clone();
            Logger::with_sink(&config, move |line| {
                logs.lock().unwrap().push(line.to_string());
            })
        };
        let metrics = Metrics::new(config.metrics_enabled);
        let upstream = UpstreamProcess::with_options(
            config.clone(),
            metrics.clone(),
            log.clone(),
            UpstreamProcessOptions {
                probe: Some(
                    probe.unwrap_or_else(|| Arc::new(|_| Box::pin(async { ProbeResult::Ok }))),
                ),
                find_binary: Some(Arc::new(|_| None)),
                ..Default::default()
            },
        );
        let _ = upstream.resolve().await;
        let client = OpencodeClient::new(
            config.clone(),
            Arc::new(upstream.clone()),
            metrics.clone(),
            log.clone(),
        );
        let events = EventHub::new(client.clone(), config.clone(), metrics.clone(), log.clone());
        let source = Arc::new(FakeSource::new());
        let models = ModelRegistry::from_source(
            source.clone(),
            config.clone(),
            metrics.clone(),
            log.clone(),
            Default::default(),
        );
        let sessions =
            SessionStore::new(config.clone(), client.clone(), metrics.clone(), log.clone());
        let usage = UsageLedger::new(&config, log.clone());
        let turns = TurnRegistry::new();
        let runs = Arc::new(AtomicUsize::new(0));
        let signals = Arc::new(Mutex::new(Vec::new()));
        let runner: Arc<dyn CompletionRunner> = Arc::new(ScriptRunner {
            runs: runs.clone(),
            gate,
            signals: signals.clone(),
        });
        let ctx = Arc::new(AppContext {
            config,
            log,
            metrics,
            upstream,
            client,
            events,
            models,
            sessions,
            drain: DrainController::new(),
            usage,
            turns,
            response_state: Default::default(),
            completion: runner,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = serve_with_options(listener, build_server(ctx.clone()), options).await;
        Self {
            ctx,
            addr,
            handle,
            runs,
            signals,
            logs,
            client: reqwest::Client::new(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&str>,
    ) -> HttpResponse {
        let mut request = self
            .client
            .request(method.parse().expect("method"), self.url(path));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        if let Some(body) = body {
            request = request.body(body.to_string());
        }
        let response = request.send().await.expect("http request");
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let text = response.text().await.expect("body");
        HttpResponse {
            status,
            headers,
            text,
        }
    }

    async fn get(&self, path: &str, headers: &[(&str, &str)]) -> HttpResponse {
        self.send("GET", path, headers, None).await
    }

    async fn get_auth(&self, path: &str) -> HttpResponse {
        self.get(path, AUTH).await
    }

    async fn post_json(&self, path: &str, headers: &[(&str, &str)], body: Value) -> HttpResponse {
        let mut all = headers.to_vec();
        all.push(("content-type", "application/json"));
        self.send("POST", path, &all, Some(&body.to_string())).await
    }

    async fn delete(&self, path: &str, headers: &[(&str, &str)]) -> HttpResponse {
        self.send("DELETE", path, headers, None).await
    }

    async fn shutdown(self) {
        let _ = self.ctx.events.stop().await;
        let _ = ShutdownServer::close(&self.handle).await;
    }
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: reqwest::header::HeaderMap,
    text: String,
}

impl HttpResponse {
    fn json(&self) -> Value {
        serde_json::from_str(&self.text)
            .unwrap_or_else(|error| panic!("invalid JSON body ({error}): {:?}", self.text))
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }
}

async fn raw_http(addr: SocketAddr, request: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut buffer = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buffer)).await;
    String::from_utf8_lossy(&buffer).into_owned()
}

async fn raw_http_bytes(addr: SocketAddr, request: &[u8]) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request).await.expect("write");
    let mut buffer = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buffer)).await;
    String::from_utf8_lossy(&buffer).into_owned()
}

async fn read_until_close(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut buffer = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) => break,
                Ok(read) => buffer.extend_from_slice(&chunk[..read]),
                Err(_) => break,
            }
        }
    })
    .await;
    assert!(
        read.is_ok(),
        "connection did not close within the test timeout"
    );
    buffer
}

// --------------------------------------------------------------- root index ---

#[tokio::test]
async fn root_index_lists_the_exact_endpoints_in_documented_order() {
    let app = TestApp::boot(&[]).await;
    let response = app.get("/", &[]).await;
    assert_eq!(response.status, 200);
    let body = response.json();
    assert_eq!(body["service"], "opencode-api");
    assert_eq!(body["version"], "1.0.0");
    let endpoints: Vec<&str> = body["endpoints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect();
    let expected = [
        "POST /v1/chat/completions",
        "POST /v1/responses",
        "POST /v1/responses/input_tokens",
        "POST /v1/completions",
        "POST /v1/messages",
        "POST /v1/messages/count_tokens",
        "GET  /v1/models",
        "GET  /v1/models/{id}",
        "GET  /v1/models/*",
        "POST /v1/embeddings",
        "GET  /health",
        "GET  /ready",
        "GET  /healthz",
        "GET  /metrics",
        "GET  /admin/status",
        "GET  /admin/config",
        "GET  /admin/models",
        "GET  /admin/events",
        "POST /admin/models/refresh",
        "DELETE /admin/turns",
        "DELETE /admin/turns/by-request/{requestId}",
        "GET  /admin/sessions",
        "DELETE /admin/sessions",
        "DELETE /admin/sessions/{key}",
        "POST /admin/upstream/restart",
        "POST /admin/events/reconnect",
        "POST /admin/drain",
        "POST /admin/resume",
        "GET  /admin/usage",
        "DELETE /admin/usage",
        "GET  /admin/turns",
        "DELETE /admin/turns/{turnId}",
    ];
    assert_eq!(endpoints, expected);
    app.shutdown().await;
}

// ------------------------------------------------------------ health/meta ---

#[tokio::test]
async fn health_and_healthz_report_liveness_publicly() {
    let app = TestApp::boot(&[]).await;
    for path in ["/health", "/healthz"] {
        let response = app.get(path, &[]).await;
        assert_eq!(response.status, 200, "{path}");
        let body = response.json();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["service"], "opencode-api");
        assert_eq!(body["version"], "1.0.0");
    }
    let health = app.get("/health", &[]).await.json();
    assert!(health["uptimeSeconds"].is_number());
    assert_eq!(health["upstream"]["ready"], true);
    assert_eq!(health["upstream"]["source"], "env");
    app.shutdown().await;
}

#[tokio::test]
async fn ready_is_unavailable_until_catalogue_is_cached_and_then_reports_age() {
    let app = TestApp::boot(&[]).await;
    let first = app.get("/ready", &[]).await;
    assert_eq!(first.status, 503);
    let body = first.json();
    assert_eq!(body["status"], "unavailable");
    assert_eq!(body["upstream"]["ready"], false);
    assert_eq!(body["upstream"]["models"], 0);
    assert_eq!(body["upstream"]["models_age_ms"], Value::Null);
    assert_eq!(body["upstream"]["error"], "model catalogue is not cached");

    app.ctx.models.catalog(false).await.expect("catalog");
    let ready = app.get("/ready", &[]).await;
    assert_eq!(ready.status, 200);
    let body = ready.json();
    assert_eq!(body["status"], "ready");
    assert_eq!(body["upstream"]["ready"], true);
    assert_eq!(body["upstream"]["models"], 2);
    assert!(body["upstream"]["models_age_ms"].is_number());
    assert!(body["upstream"]["models_age_ms"].as_i64().unwrap() >= 0);
    assert_eq!(body["upstream"]["event_stream"], false);
    assert!(body["upstream"].get("error").is_none());
    app.shutdown().await;
}

#[tokio::test]
async fn ready_reports_draining_and_event_stream_disconnected() {
    let app = TestApp::boot(&[]).await;
    app.ctx.models.catalog(false).await.expect("catalog");
    app.ctx.events.start();
    let disconnected = app.get("/ready", &[]).await;
    assert_eq!(disconnected.status, 503);
    assert_eq!(
        disconnected.json()["upstream"]["error"],
        "upstream event stream is not connected"
    );
    assert_eq!(app.get("/health", &[]).await.status, 200);

    app.ctx.events.stop().await;
    app.ctx.drain.drain();
    let draining = app.get("/ready", &[]).await;
    assert_eq!(draining.status, 503);
    assert_eq!(draining.json()["upstream"]["error"], "gateway is draining");
    app.shutdown().await;
}

// ----------------------------------------------------------------- metrics ---

#[tokio::test]
async fn metrics_honours_authentication_public_token_and_disabled() {
    let disabled = TestApp::boot(&[]).await;
    assert_eq!(disabled.get_auth("/metrics").await.status, 404);
    assert_eq!(
        disabled.get_auth("/metrics").await.json()["error"]["code"],
        "metrics_disabled"
    );
    assert_eq!(disabled.get("/metrics", &[]).await.status, 401);
    disabled.shutdown().await;

    let private = TestApp::boot(&[("OPENCODE_METRICS_ENABLED", "true")]).await;
    assert_eq!(private.get("/metrics", &[]).await.status, 401);
    let allowed = private.get_auth("/metrics").await;
    assert_eq!(allowed.status, 200);
    assert!(allowed
        .header("content-type")
        .unwrap()
        .contains("text/plain"));
    assert!(allowed.text.contains("opencode_api_http_requests_total"));
    private.shutdown().await;

    let public = TestApp::boot(&[
        ("OPENCODE_METRICS_ENABLED", "true"),
        ("OPENCODE_METRICS_PUBLIC", "true"),
    ])
    .await;
    assert_eq!(public.get("/metrics", &[]).await.status, 200);
    public.shutdown().await;

    let token = TestApp::boot(&[
        ("OPENCODE_METRICS_ENABLED", "true"),
        ("OPENCODE_METRICS_PUBLIC", "true"),
        ("OPENCODE_METRICS_TOKEN", "scrape-secret"),
    ])
    .await;
    assert_eq!(token.get("/metrics", &[]).await.status, 401);
    assert_eq!(
        token
            .get("/metrics", &[("x-api-key", "wrong")])
            .await
            .status,
        401
    );
    let right = token
        .get("/metrics", &[("x-api-key", "scrape-secret")])
        .await;
    assert_eq!(right.status, 200);
    assert!(right.text.contains("opencode_api_"));
    assert_eq!(token.get_auth("/metrics").await.status, 200);
    token.shutdown().await;
}

#[tokio::test]
async fn metrics_accounts_requests_once_with_matched_route_and_unmatched_sentinel() {
    let app = TestApp::boot(&[("OPENCODE_METRICS_ENABLED", "true")]).await;
    let before = app.get_auth("/metrics").await.text;
    let health = app.get("/health", &[]).await;
    assert_eq!(health.status, 200);
    let unknown = app.get("/random-path-abc-123", AUTH).await;
    assert_eq!(unknown.status, 404);
    let after = app.get_auth("/metrics").await.text;
    assert!(after.contains(
        "opencode_api_http_requests_total{method=\"GET\",route=\"/health\",status=\"200\"}"
    ));
    assert!(after.contains(
        "opencode_api_http_requests_total{method=\"GET\",route=\"unmatched\",status=\"404\"}"
    ));
    assert!(!after.contains("random-path-abc-123"));
    assert!(!before.is_empty());
    app.shutdown().await;
}

#[tokio::test]
async fn metrics_records_early_errors_and_zero_length_responses_with_real_status() {
    let app = TestApp::boot(&[("OPENCODE_METRICS_ENABLED", "true")]).await;
    let denied = app
        .post_json(
            "/v1/chat/completions",
            &[("authorization", "Bearer wrong")],
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(denied.status, 401);
    let preflight = app
        .send(
            "OPTIONS",
            "/v1/chat/completions",
            &[
                ("origin", "https://example.test"),
                ("access-control-request-method", "POST"),
            ],
            None,
        )
        .await;
    assert_eq!(preflight.status, 204);
    let not_found = app.get("/v1/does-not-exist", AUTH).await;
    assert_eq!(not_found.status, 404);
    let metrics = app.get_auth("/metrics").await.text;
    assert!(
        metrics.contains(
            "opencode_api_http_requests_total{method=\"POST\",route=\"/v1/chat/completions\",status=\"401\"} 1"
        ),
        "{metrics}"
    );
    assert!(
        metrics.contains("method=\"OPTIONS\"") && metrics.contains("status=\"204\""),
        "{metrics}"
    );
    assert!(
        metrics.contains(
            "opencode_api_http_requests_total{method=\"GET\",route=\"unmatched\",status=\"404\"} 1"
        ),
        "{metrics}"
    );
    assert!(!metrics.contains("status=\"499\""), "{metrics}");
    app.shutdown().await;
}

// ------------------------------------------------------------------- admin ---

#[tokio::test]
async fn admin_routes_require_authentication() {
    let app = TestApp::boot(&[("OPENCODE_TRUST_PROXY", "true")]).await;
    let routes = [
        ("GET", "/admin/status"),
        ("GET", "/admin/config"),
        ("GET", "/admin/models"),
        ("GET", "/admin/events"),
        ("POST", "/admin/models/refresh"),
        ("GET", "/admin/sessions"),
        ("DELETE", "/admin/sessions"),
        ("DELETE", "/admin/sessions/conv-a"),
        ("POST", "/admin/upstream/restart"),
        ("POST", "/admin/events/reconnect"),
        ("POST", "/admin/drain"),
        ("POST", "/admin/resume"),
        ("GET", "/admin/usage"),
        ("DELETE", "/admin/usage"),
        ("GET", "/admin/turns"),
        ("DELETE", "/admin/turns"),
        ("DELETE", "/admin/turns/by-request/req"),
        ("DELETE", "/admin/turns/turn"),
    ];
    for (index, (method, path)) in routes.iter().enumerate() {
        let forwarded = format!("203.0.113.{}", index + 10);
        let response = app
            .send(method, path, &[("x-forwarded-for", &forwarded)], None)
            .await;
        assert_eq!(response.status, 401, "{method} {path}");
        assert!(
            response.json()["error"]["message"].is_string(),
            "{method} {path}"
        );
    }
    app.shutdown().await;
}

#[tokio::test]
async fn admin_config_reports_effective_configuration_without_secrets() {
    let app = TestApp::boot(&[
        (
            "OPENCODE_AGENT_PERMISSIONS",
            r#"[{"action":"bash","resource":"*","effect":"deny"}]"#,
        ),
        (
            "OPENCODE_MODEL_ALIASES",
            r#"{"gpt-4o":"opencode/big-pickle"}"#,
        ),
        ("OPENCODE_SERVER_PASSWORD", "super-secret-upstream-password"),
        ("OPENCODE_RATE_LIMIT_RPM", "60"),
    ])
    .await;
    let response = app.get_auth("/admin/config").await;
    assert_eq!(response.status, 200);
    let body = response.json();
    assert_eq!(body["auth"]["apiKeyCount"], 1);
    assert_eq!(body["auth"]["usingDefaultApiKey"], false);
    assert_eq!(body["auth"]["metricsTokenConfigured"], false);
    assert_eq!(body["upstream"]["url"], "http://127.0.0.1:20124");
    assert_eq!(body["upstream"]["passwordConfigured"], true);
    assert_eq!(body["agent"]["permissionRuleCount"], 1);
    assert_eq!(body["models"]["aliases"], json!(["gpt-4o"]));
    assert_eq!(body["rateLimit"]["rpm"], 60);
    assert_eq!(body["rateLimit"]["burst"], 10);
    assert_eq!(body["trustProxy"], false);
    assert_eq!(body["corsOrigins"], json!([]));
    assert_eq!(body["upstream"]["extraArgs"], json!([]));
    assert_eq!(body["upstream"]["binary"], Value::Null);
    assert_eq!(body["agent"]["maxSteps"], Value::Null);
    assert_eq!(body["models"]["fallbacks"], json!({}));
    assert!(!response.text.contains("test-key"));
    assert!(!response.text.contains("super-secret-upstream-password"));
    assert!(!response.text.contains("Bearer"));
    app.shutdown().await;
}

#[tokio::test]
async fn admin_config_keeps_explicit_burst_and_derives_disabled_floor() {
    let app = TestApp::boot(&[
        ("OPENCODE_RATE_LIMIT_RPM", "60"),
        ("OPENCODE_RATE_LIMIT_BURST", "25"),
    ])
    .await;
    assert_eq!(
        app.get_auth("/admin/config").await.json()["rateLimit"]["burst"],
        25
    );
    app.shutdown().await;

    let disabled = TestApp::boot(&[
        ("OPENCODE_RATE_LIMIT_RPM", "0"),
        ("OPENCODE_RATE_LIMIT_BURST", "0"),
    ])
    .await;
    assert_eq!(
        disabled.get_auth("/admin/config").await.json()["rateLimit"]["burst"],
        1
    );
    disabled.shutdown().await;
}

#[tokio::test]
async fn admin_status_and_models_refresh_expose_cached_state_and_sections() {
    let app = TestApp::boot(&[]).await;
    let before = app.get_auth("/admin/status").await;
    assert_eq!(before.status, 200);
    let before = before.json();
    assert_eq!(before["service"], "opencode-api");
    assert_eq!(before["version"], "1.0.0");
    assert!(before["uptimeSeconds"].is_number());
    assert_eq!(before["draining"], false);
    assert_eq!(before["drainingSince"], Value::Null);
    assert_eq!(before["config"]["defaultAgent"], "build");
    assert_eq!(before["upstream"]["ready"], true);
    assert_eq!(before["upstream"]["binary"], Value::Null);
    assert_eq!(before["models"]["cached"], 0);
    assert_eq!(before["models"]["fetchedAt"], Value::Null);
    assert_eq!(before["models"]["ageMs"], Value::Null);
    assert_eq!(before["sessions"]["entries"], 0);
    assert!(before["sessions"]["serialisedCharacters"].is_number());
    assert_eq!(before["eventStream"]["started"], false);
    assert_eq!(before["eventStream"]["connected"], false);
    assert_eq!(before["eventStream"]["generation"], 0);
    assert!(before["eventStream"]["reconnectDelayMs"].is_number());

    let refreshed = app
        .post_json("/admin/models/refresh", AUTH, json!({}))
        .await;
    assert_eq!(refreshed.status, 200);
    let body = refreshed.json();
    assert!(body["refreshedAt"].is_string());
    assert_eq!(body["models"], 2);
    assert_eq!(body["providers"], json!(["opencode"]));
    assert_eq!(body["agents"], json!(["build", "plan"]));

    let after = app.get_auth("/admin/status").await.json();
    assert_eq!(after["models"]["cached"], 2);
    assert_eq!(after["models"]["agents"], 2);
    assert!(after["models"]["fetchedAt"].is_string());
    assert!(after["models"]["ageMs"].as_i64().unwrap() >= 0);

    let models = app.get_auth("/admin/models").await;
    assert_eq!(models.status, 200);
    let body = models.json();
    assert_eq!(body["cached"]["models"].as_array().unwrap().len(), 2);
    assert_eq!(body["health"]["entries"], json!([]));
    app.shutdown().await;
}

#[tokio::test]
async fn admin_models_and_events_report_health_and_snapshot() {
    let app = TestApp::boot(&[]).await;
    app.ctx.models.record_model_failure(
        "opencode/big-pickle",
        ModelFailureLike::new().status(429).retry_after_ms(10_000),
    );
    let models = app.get_auth("/admin/models").await;
    assert_eq!(models.status, 200);
    let body = models.json();
    assert_eq!(body["cached"], Value::Null);
    let entries = body["health"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["model"], "opencode/big-pickle");
    assert_eq!(entries[0]["state"], "open");
    assert_eq!(entries[0]["healthy"], false);

    let events = app.get_auth("/admin/events").await;
    assert_eq!(events.status, 200);
    let body = events.json();
    assert_eq!(body["started"], false);
    assert_eq!(body["connected"], false);
    assert_eq!(body["generation"], 0);
    assert_eq!(body["droppedFrames"]["malformed"], 0);
    app.shutdown().await;
}

#[tokio::test]
async fn admin_events_reconnect_and_upstream_restart_enforce_cooldown() {
    let app = TestApp::boot(&[("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "60000")]).await;
    let reconnect = app
        .send("POST", "/admin/events/reconnect", AUTH, None)
        .await;
    assert_eq!(reconnect.status, 200);
    let body = reconnect.json();
    assert_eq!(body["reconnected"], true);
    assert!(body["generation"].is_number());
    assert!(body["previousGeneration"].is_number());
    let second = app
        .send("POST", "/admin/events/reconnect", AUTH, None)
        .await;
    assert_eq!(second.status, 429);
    assert_eq!(second.json()["error"]["code"], "rate_limit_exceeded");
    assert!(second.header("retry-after").is_some());

    let restart = app
        .send("POST", "/admin/upstream/restart", AUTH, None)
        .await;
    assert_eq!(restart.status, 200);
    let body = restart.json();
    assert_eq!(body["url"], "http://127.0.0.1:20124");
    assert_eq!(body["source"], "env");
    assert_eq!(body["pid"], Value::Null);
    assert!(!restart.text.contains("pw"));
    let again = app
        .send("POST", "/admin/upstream/restart", AUTH, None)
        .await;
    assert_eq!(again.status, 429);
    assert_eq!(again.json()["error"]["code"], "rate_limit_exceeded");
    assert!(again.header("retry-after").is_some());
    app.shutdown().await;
}

#[tokio::test]
async fn admin_restart_latch_is_cleared_when_the_handler_future_is_dropped() {
    use tokio::io::AsyncWriteExt;
    let block_probe = Arc::new(AtomicBool::new(false));
    let probe_entered = Arc::new(AtomicUsize::new(0));
    let probe_gate = Gate::new();
    let probe: ProbeFn = {
        let block_probe = block_probe.clone();
        let probe_entered = probe_entered.clone();
        let probe_gate = probe_gate.clone();
        Arc::new(move |_| {
            let block_probe = block_probe.clone();
            let probe_entered = probe_entered.clone();
            let probe_gate = probe_gate.clone();
            Box::pin(async move {
                if block_probe.load(Ordering::SeqCst) {
                    probe_entered.fetch_add(1, Ordering::SeqCst);
                    probe_gate.wait().await;
                }
                ProbeResult::Ok
            })
        })
    };
    let app = TestApp::boot_with_probe(
        &[("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "60000")],
        None,
        ServerOptions::default(),
        Some(probe),
    )
    .await;
    block_probe.store(true, Ordering::SeqCst);
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    let request = "POST /admin/upstream/restart HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer test-key\r\nContent-Length: 0\r\n\r\n";
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write restart");
    stream.flush().await.expect("flush restart");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while probe_entered.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "restart never reached the pending resolve"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Dropping the client makes the server drop the pending handler future
    // while upstream resolve is still blocked on the probe.
    drop(stream);
    tokio::time::sleep(Duration::from_millis(80)).await;
    block_probe.store(false, Ordering::SeqCst);
    probe_gate.release();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !app.ctx.upstream.status().ready {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cancelled restart's supervised resolve never finished"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let next = app
        .send("POST", "/admin/upstream/restart", AUTH, None)
        .await;
    assert_eq!(
        next.status, 200,
        "dropped restart must clear the in-flight latch: {}",
        next.text
    );
    app.shutdown().await;
}

#[tokio::test]
async fn admin_drain_and_resume_are_idempotent_and_reject_new_model_posts() {
    let app = TestApp::boot(&[]).await;
    let drain = app.send("POST", "/admin/drain", AUTH, None).await;
    assert_eq!(drain.status, 200);
    let state = drain.json();
    assert_eq!(state["draining"], true);
    assert!(state["since"].is_string());
    let again = app.send("POST", "/admin/drain", AUTH, None).await;
    assert_eq!(again.json(), state);
    let status = app.get_auth("/admin/status").await.json();
    assert_eq!(status["draining"], true);
    assert_eq!(status["drainingSince"], state["since"]);

    let rejected = app
        .post_json(
            "/v1/chat/completions",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(rejected.status, 503);
    assert_eq!(rejected.json()["error"]["code"], "gateway_draining");

    let anthropic = app
        .post_json(
            "/v1/messages",
            AUTH,
            json!({"model": CHAT_MODEL, "max_tokens": 8, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(anthropic.status, 503);
    assert_eq!(anthropic.json()["type"], "error");
    assert!(anthropic.json()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("draining"));

    assert_eq!(app.get_auth("/v1/models").await.status, 200);
    assert_eq!(
        app.post_json(
            "/v1/messages/count_tokens",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await
        .status,
        200
    );

    let resume = app.send("POST", "/admin/resume", AUTH, None).await;
    assert_eq!(resume.json(), json!({"draining": false, "since": null}));
    let accepted = app
        .post_json(
            "/v1/chat/completions",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(accepted.status, 200);
    app.shutdown().await;
}

#[tokio::test]
async fn admin_sessions_list_clear_and_drop_one_key() {
    let app = TestApp::boot(&[]).await;
    let input = |model: &str| opencode_api::upstream::sessions::AcquireInput {
        conversation_key: None,
        canonical_model: model.to_string(),
        agent: "build".to_string(),
        variant: None,
        messages: vec![],
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        fresh: false,
        possible_leftovers: None,
        last_message_ids: None,
    };
    app.ctx
        .sessions
        .commit("conv-a", "ses_a", &input(CHAT_MODEL))
        .await;
    app.ctx
        .sessions
        .commit("conv-b", "ses_b", &input(CHAT_MODEL))
        .await;

    let list = app.get_auth("/admin/sessions").await;
    assert_eq!(list.status, 200);
    let body = list.json();
    assert_eq!(body["count"], 2);
    let sessions = body["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 2);
    let session = &sessions[0];
    assert!(session["key"].is_string());
    assert!(session["sessionId"].is_string());
    assert_eq!(session["model"], CHAT_MODEL);
    assert_eq!(session["agent"], "build");
    assert_eq!(session["variant"], Value::Null);
    assert!(session["deliveredCount"].is_number());
    assert!(session["reusedCount"].is_number());
    assert_eq!(session["busy"], false);
    assert!(session["createdAt"].is_string());
    assert!(session["lastUsedAt"].is_string());

    let dropped = app.delete("/admin/sessions/conv-a", AUTH).await;
    assert_eq!(dropped.status, 200);
    assert_eq!(dropped.json(), json!({"key": "conv-a", "cleared": 1}));
    let missing = app.delete("/admin/sessions/never-seen", AUTH).await;
    assert_eq!(missing.json(), json!({"key": "never-seen", "cleared": 0}));
    let after = app.get_auth("/admin/sessions").await.json();
    assert_eq!(after["count"], 1);

    let cleared = app.delete("/admin/sessions", AUTH).await;
    assert_eq!(cleared.json(), json!({"cleared": 1}));
    assert_eq!(
        app.delete("/admin/sessions", AUTH).await.json(),
        json!({"cleared": 0})
    );
    app.shutdown().await;
}

#[tokio::test]
async fn admin_usage_window_validation_reset_and_turns_cancellation() {
    let app = TestApp::boot(&[]).await;
    let usage = Usage {
        input_tokens: 5,
        output_tokens: 5,
        total_tokens: 10,
        ..EMPTY_USAGE
    };
    app.ctx.usage.record(
        opencode_api::usage::UsageLedgerEntry::new(
            opencode_api::usage::LedgerOutcome::Success,
            "key:1111111111111111",
            "openai.chat",
            "m",
        )
        .with_usage(usage),
    );
    let all = app.get_auth("/admin/usage").await;
    assert_eq!(all.status, 200);
    assert!(all.json().get("window").is_none());
    assert_eq!(all.json()["totals"]["turns"], 1);

    let window = app.get_auth("/admin/usage?windowMs=60000").await;
    assert_eq!(window.status, 200);
    assert_eq!(window.json()["window"]["windowMs"], 60_000);

    for query in [
        "windowMs=abc",
        "windowMs=0",
        "windowMs=-5",
        "windowMs=1.5",
        "windowMs=",
    ] {
        let invalid = app.get_auth(&format!("/admin/usage?{query}")).await;
        assert_eq!(invalid.status, 400, "{query}");
        assert_eq!(invalid.json()["error"]["code"], "invalid_request");
        assert_eq!(invalid.json()["error"]["param"], "windowMs");
    }

    let reset = app.delete("/admin/usage", AUTH).await;
    assert_eq!(reset.status, 200);
    assert_eq!(reset.json()["reset"], true);
    assert_eq!(reset.json()["cleared"], 1);
    assert_eq!(app.delete("/admin/usage", AUTH).await.json()["cleared"], 0);

    let first = app.ctx.turns.register(
        opencode_api::upstream::turns::RegisterTurnInput::new("openai.chat", "m", false)
            .request_id("req-one"),
    );
    let second = app.ctx.turns.register(
        opencode_api::upstream::turns::RegisterTurnInput::new("openai.chat", "m", true)
            .request_id("req-two"),
    );
    let filtered = app.get_auth("/admin/turns?requestId=req-two").await;
    assert_eq!(filtered.status, 200);
    let turns = filtered.json()["turns"].as_array().cloned().unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["turnId"], second.turn_id);
    assert_eq!(turns[0]["requestId"], "req-two");
    assert_eq!(turns[0]["cancelledByOperator"], false);
    let repeated = app.get_auth("/admin/turns?requestId=a&requestId=b").await;
    assert_eq!(repeated.status, 400);
    assert_eq!(repeated.json()["error"]["param"], "requestId");

    let by_request = app.delete("/admin/turns/by-request/req-two", AUTH).await;
    assert_eq!(by_request.status, 200);
    assert_eq!(
        by_request.json(),
        json!({"requestId": "req-two", "cancelled": 1})
    );
    assert!(second.signal.is_cancelled());
    assert!(!first.signal.is_cancelled());
    let by_id = app
        .delete(&format!("/admin/turns/{}", first.turn_id), AUTH)
        .await;
    assert_eq!(
        by_id.json(),
        json!({"turnId": first.turn_id, "cancelled": true})
    );
    let all_cancelled = app.delete("/admin/turns", AUTH).await;
    assert_eq!(all_cancelled.json()["cancelled"], 2);
    app.shutdown().await;
}

#[tokio::test]
async fn admin_operation_guard_clears_in_flight_latches_when_future_is_dropped() {
    let admin = Arc::new(AdminState::new());
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let admin_task = admin.clone();
    let task = tokio::spawn(async move {
        let _operation = admin_task.begin_restart(0).expect("first restart admitted");
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    started_rx.await.expect("operation started");
    let in_flight = admin.begin_restart(0).expect_err("restart is in flight");
    assert_eq!(in_flight.status, 429);
    assert_eq!(in_flight.code, "operation_in_progress");
    task.abort();
    let _ = task.await;
    let next = admin
        .begin_restart(0)
        .expect("dropping the pending future must clear the restart latch");
    next.complete(false);

    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let admin_task = admin.clone();
    let task = tokio::spawn(async move {
        let _operation = admin_task
            .begin_reconnect(0)
            .expect("first reconnect admitted");
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    started_rx.await.expect("operation started");
    let in_flight = admin
        .begin_reconnect(0)
        .expect_err("reconnect is in flight");
    assert_eq!(in_flight.code, "operation_in_progress");
    task.abort();
    let _ = task.await;
    let next = admin
        .begin_reconnect(0)
        .expect("dropping the pending future must clear the reconnect latch");
    next.complete(true);
}

#[tokio::test]
async fn admin_mutations_emit_structured_audit_events_without_secrets() {
    let admin_key = "operator-secret-value-123456";
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "test-key,operator-secret-value-123456"),
        ("OPENCODE_ADMIN_API_KEYS", admin_key),
        ("OPENCODE_LOG_LEVEL", "info"),
        ("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "60000"),
    ])
    .await;
    let auth_header = format!("Bearer {admin_key}");
    let ok = app
        .send(
            "POST",
            "/admin/upstream/restart",
            &[
                ("authorization", auth_header.as_str()),
                ("x-request-id", "audit-ok-1"),
            ],
            None,
        )
        .await;
    assert_eq!(ok.status, 200);
    let rejected = app
        .send(
            "POST",
            "/admin/upstream/restart",
            &[
                ("authorization", auth_header.as_str()),
                ("x-request-id", "audit-err-1"),
            ],
            None,
        )
        .await;
    assert_eq!(rejected.status, 429);
    let targeted = app
        .delete(
            "/admin/turns/by-request/req-42",
            &[
                ("authorization", auth_header.as_str()),
                ("x-request-id", "audit-target-1"),
            ],
        )
        .await;
    assert_eq!(targeted.status, 200);
    let read = app
        .send(
            "GET",
            "/admin/status",
            &[
                ("authorization", auth_header.as_str()),
                ("x-request-id", "audit-read-1"),
            ],
            None,
        )
        .await;
    assert_eq!(read.status, 200);

    let logs = app.logs.lock().unwrap().clone();
    let records: Vec<Value> = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    let audit_for = |request_id: &str| {
        records
            .iter()
            .find(|record| record["msg"] == "admin mutation" && record["reqId"] == request_id)
            .unwrap_or_else(|| panic!("missing admin audit for {request_id}: {logs:?}"))
    };
    let fingerprint = opencode_api::config::credential_fingerprint(admin_key);
    let ok_record = audit_for("audit-ok-1");
    assert_eq!(ok_record["method"], "POST");
    assert_eq!(ok_record["route"], "/admin/upstream/restart");
    assert_eq!(ok_record["target"], "upstream");
    assert_eq!(ok_record["actor"], fingerprint);
    assert_eq!(ok_record["outcome"], "success");
    assert_eq!(ok_record["status"], 200);
    assert!(ok_record["errorCode"].is_null());

    let error_record = audit_for("audit-err-1");
    assert_eq!(error_record["outcome"], "error");
    assert_eq!(error_record["status"], 429);
    assert_eq!(error_record["errorCode"], "rate_limit_exceeded");

    let target_record = audit_for("audit-target-1");
    assert_eq!(target_record["method"], "DELETE");
    assert_eq!(
        target_record["route"],
        "/admin/turns/by-request/{requestId}"
    );
    assert_eq!(target_record["target"], "req-42");
    assert_eq!(target_record["outcome"], "success");
    assert!(!records
        .iter()
        .any(|record| record["msg"] == "admin mutation" && record["reqId"] == "audit-read-1"));
    let joined = logs.join("\n");
    assert!(!joined.contains(admin_key), "admin key leaked into logs");
    assert!(
        !joined.contains("Bearer"),
        "authorization header leaked into logs"
    );
    app.shutdown().await;
}

// -------------------------------------------------------------- middleware ---

#[tokio::test]
async fn authentication_and_rate_limits_run_before_body_parsing() {
    let app = TestApp::boot(&[("OPENCODE_MAX_BODY_BYTES", "1024")]).await;
    let oversized = format!(
        "{{\"model\":\"{CHAT_MODEL}\",\"messages\":[{{\"role\":\"user\",\"content\":\"{}\"}}]}}",
        "x".repeat(4096)
    );
    let unauth = app
        .send(
            "POST",
            "/v1/chat/completions",
            &[("content-type", "application/json")],
            Some(&oversized),
        )
        .await;
    assert_eq!(unauth.status, 401);
    let malformed_unauth = app
        .send(
            "POST",
            "/v1/chat/completions",
            &[("content-type", "application/json")],
            Some("{\"model\":"),
        )
        .await;
    assert_eq!(malformed_unauth.status, 401);

    let mut auth_json = AUTH.to_vec();
    auth_json.push(("content-type", "application/json"));
    let too_large = app
        .send("POST", "/v1/chat/completions", &auth_json, Some(&oversized))
        .await;
    assert_eq!(too_large.status, 413);
    assert_eq!(
        too_large.json()["error"]["code"],
        "FST_ERR_CTP_BODY_TOO_LARGE"
    );
    let malformed = app
        .send("POST", "/v1/chat/completions", &auth_json, Some("{"))
        .await;
    assert_eq!(malformed.status, 400);
    assert_eq!(
        malformed.json()["error"]["code"],
        "FST_ERR_CTP_INVALID_JSON_BODY"
    );
    assert_eq!(
        malformed.json()["error"]["message"],
        "The request could not be processed."
    );
    let unsupported = app
        .send(
            "POST",
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("content-type", "application/x-www-form-urlencoded"),
            ],
            Some("x=1"),
        )
        .await;
    assert_eq!(unsupported.status, 415);
    assert_eq!(
        unsupported.json()["error"]["code"],
        "FST_ERR_CTP_INVALID_MEDIA_TYPE"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn public_probes_reject_declared_bodies_with_request_id_and_cors() {
    let app = TestApp::boot(&[("OPENCODE_CORS_ORIGINS", "https://allowed.example")]).await;
    let response = app
        .post_json(
            "/health",
            &[
                ("origin", "https://allowed.example"),
                ("x-request-id", "abc-123"),
            ],
            json!({"unexpected": true}),
        )
        .await;
    assert_eq!(response.status, 400);
    assert_eq!(response.header("x-request-id"), Some("abc-123"));
    assert_eq!(
        response.header("access-control-allow-origin"),
        Some("https://allowed.example")
    );
    assert!(response.header("vary").unwrap().contains("origin"));
    assert!(response
        .header("access-control-expose-headers")
        .unwrap()
        .contains("retry-after"));
    assert_eq!(response.json()["error"]["code"], "invalid_request");
    assert_eq!(
        response.json()["error"]["message"],
        "This endpoint does not accept a request body."
    );

    let options = app
        .send(
            "OPTIONS",
            "/health",
            &[
                ("origin", "https://allowed.example"),
                ("x-request-id", "options-body"),
                ("content-type", "application/json"),
            ],
            Some("{\"unexpected\":true}"),
        )
        .await;
    assert_eq!(options.status, 400);
    assert_eq!(options.header("x-request-id"), Some("options-body"));

    let empty = app.get("/health", &[("content-length", "0")]).await;
    assert_eq!(empty.status, 200);
    let json_health = app.get("/health", AUTH).await;
    assert_eq!(json_health.status, 200);
    let post_health = app.post_json("/health", &[], json!({"ping":"pong"})).await;
    assert_eq!(post_health.status, 400);
    let post_empty = app.send("POST", "/health", &[], None).await;
    assert_eq!(post_empty.status, 404);
    app.shutdown().await;
}

#[tokio::test]
async fn preflight_options_are_answered_without_a_key_or_body() {
    let app = TestApp::boot(&[("OPENCODE_CORS_ORIGINS", "https://allowed.example")]).await;
    let preflight = app
        .send(
            "OPTIONS",
            "/v1/messages",
            &[
                ("origin", "https://allowed.example"),
                ("access-control-request-method", "POST"),
                (
                    "access-control-request-headers",
                    "x-request-id, authorization",
                ),
            ],
            None,
        )
        .await;
    assert_eq!(preflight.status, 204);
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some("https://allowed.example")
    );
    let allowed = preflight.header("access-control-allow-headers").unwrap();
    assert!(allowed.contains("x-request-id"));
    assert!(allowed.contains("x-stainless-retry-count"));
    assert_eq!(
        preflight.header("access-control-allow-methods"),
        Some("GET, POST, DELETE, OPTIONS")
    );
    assert_eq!(preflight.header("access-control-max-age"), Some("86400"));
    assert!(preflight
        .header("access-control-expose-headers")
        .unwrap()
        .contains("retry-after"));
    assert!(preflight.header("x-request-id").is_some());

    let disallowed = app
        .send(
            "OPTIONS",
            "/v1/messages",
            &[("origin", "https://other.example")],
            None,
        )
        .await;
    assert_eq!(disallowed.status, 204);
    assert!(disallowed.header("access-control-allow-origin").is_none());
    app.shutdown().await;
}

#[tokio::test]
async fn request_id_is_echoed_when_safe_and_replaced_otherwise() {
    let app = TestApp::boot(&[("OPENCODE_CORS_ORIGINS", "*")]).await;
    let safe = app.get("/health", &[("x-request-id", "trace-42")]).await;
    assert_eq!(safe.header("x-request-id"), Some("trace-42"));
    let streamed = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("x-request-id", "trace-stream"),
                ("origin", "https://app.example"),
            ],
            json!({"model": CHAT_MODEL, "stream": true, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(streamed.status, 200);
    assert_eq!(streamed.header("x-request-id"), Some("trace-stream"));
    assert_eq!(streamed.header("access-control-allow-origin"), Some("*"));
    assert!(streamed.header("vary").unwrap().contains("origin"));

    let unsafe_id = app
        .get("/health", &[("x-request-id", "bad value with spaces")])
        .await;
    assert_ne!(
        unsafe_id.header("x-request-id"),
        Some("bad value with spaces")
    );
    assert!(unsafe_id
        .header("x-request-id")
        .unwrap()
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "._:-".contains(c)));
    app.shutdown().await;
}

#[tokio::test]
async fn not_found_and_malformed_targets_use_the_right_envelope_and_metrics() {
    let app = TestApp::boot(&[
        ("OPENCODE_METRICS_ENABLED", "true"),
        ("OPENCODE_CORS_ORIGINS", "*"),
    ])
    .await;
    let openai = app.get("/v1/messagesfoo", AUTH).await;
    assert_eq!(openai.status, 404);
    assert_eq!(openai.json()["error"]["code"], "not_found_error");
    assert_eq!(
        openai.json()["error"]["message"],
        "No route for GET /v1/messagesfoo."
    );
    assert!(openai.json().get("type").is_none());

    let extra = app.get("/v1/messages/extra", AUTH).await;
    assert_eq!(extra.status, 404);
    assert!(extra.json().get("type").is_none());
    assert_eq!(extra.json()["error"]["code"], "not_found_error");

    let anthropic = app.get("/v1/messages", AUTH).await;
    assert_eq!(anthropic.status, 404);
    assert_eq!(anthropic.json()["type"], "error");
    assert_eq!(anthropic.json()["error"]["type"], "not_found_error");

    let raw = raw_http(
        app.addr,
        "GET /%FF HTTP/1.1\r\nHost: test\r\nOrigin: https://app.example\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(raw.starts_with("HTTP/1.1 400"), "{raw}");
    let body_start = raw.find("\r\n\r\n").expect("headers") + 4;
    let body: Value = serde_json::from_str(&raw[body_start..]).expect("json");
    assert_eq!(body["error"]["code"], "FST_ERR_BAD_URL");
    assert_eq!(
        body["error"]["message"],
        "The request could not be processed."
    );
    let lower = raw.to_ascii_lowercase();
    assert!(lower.contains("x-request-id:"));
    assert!(lower.contains("access-control-allow-origin: *"));

    let anthropic_bad = raw_http(
        app.addr,
        "POST /v1/messages/%FF HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(anthropic_bad.starts_with("HTTP/1.1 400"));
    let body_start = anthropic_bad.find("\r\n\r\n").unwrap() + 4;
    let body: Value = serde_json::from_str(&anthropic_bad[body_start..]).unwrap();
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "The request could not be processed."
    );
    assert!(body["error"].get("code").is_none());

    let exposed = app.get_auth("/metrics").await.text;
    assert!(exposed.contains(
        "opencode_api_http_requests_total{method=\"GET\",route=\"unmatched\",status=\"404\"}"
    ));
    assert!(exposed.contains(
        "opencode_api_http_requests_total{method=\"GET\",route=\"unmatched\",status=\"400\"}"
    ));
    assert!(!exposed.contains("%FF"));
    app.shutdown().await;
}

#[tokio::test]
async fn encoded_admin_and_anthropic_paths_are_classified_by_the_dispatched_route() {
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "general-key,admin-key"),
        ("OPENCODE_ADMIN_API_KEYS", "admin-key"),
    ])
    .await;
    let general = [("authorization", "Bearer general-key")];
    let admin = [("authorization", "Bearer admin-key")];
    assert_eq!(app.get("/admin/config", &general).await.status, 401);
    assert_eq!(app.get("/admin/config", &admin).await.status, 200);
    for url in ["/%61dmin/config", "/admin/%63onfig"] {
        let denied = app.get(url, &general).await;
        assert!(denied.status == 401 || denied.status == 404, "{url}");
        assert!(!denied.text.contains("\"host\""));
        let raw = raw_http(
            app.addr,
            &format!("GET {url} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer admin-key\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(raw.starts_with("HTTP/1.1 200"), "{url}: {raw}");
        let raw_general = raw_http(
            app.addr,
            &format!("GET {url} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer general-key\r\nConnection: close\r\n\r\n"),
        )
        .await;
        assert!(
            !raw_general.starts_with("HTTP/1.1 200"),
            "{url}: {raw_general}"
        );
        assert!(!raw_general.contains("\"host\""));
    }
    let anthropic = app
        .post_json("/v1/%6dessages", &general, json!({"model": CHAT_MODEL}))
        .await;
    assert_eq!(anthropic.status, 400);
    assert_eq!(anthropic.json()["type"], "error");
    app.shutdown().await;
}

#[tokio::test]
async fn auth_failures_are_throttled_and_audited_without_credentials() {
    let app = TestApp::boot(&[("OPENCODE_LOG_LEVEL", "warn")]).await;
    let mut statuses = Vec::new();
    for _ in 0..11 {
        statuses.push(
            app.get(
                "/v1/models",
                &[("authorization", "Bearer guessed-secret-value")],
            )
            .await
            .status,
        );
    }
    assert_eq!(statuses.iter().filter(|status| **status == 401).count(), 10);
    assert_eq!(statuses[10], 429);
    let throttled = app
        .get(
            "/v1/models",
            &[("authorization", "Bearer guessed-secret-value")],
        )
        .await;
    assert_eq!(throttled.status, 429);
    assert!(throttled.header("retry-after").is_some());
    assert_eq!(app.get_auth("/v1/models").await.status, 200);

    let audit = app.logs.lock().unwrap().join("\n");
    assert!(audit.contains("authentication failed"), "{audit}");
    assert!(audit.contains("authentication throttled"), "{audit}");
    assert!(audit.contains("\"route\":\"/v1/models\""), "{audit}");
    assert!(!audit.contains("guessed-secret-value"));
    assert!(!audit.contains("Bearer"));
    app.shutdown().await;
}

#[tokio::test]
async fn malformed_targets_are_throttled_with_retry_after_and_audited() {
    let app = TestApp::boot(&[("OPENCODE_LOG_LEVEL", "warn")]).await;
    let mut throttled = false;
    for _ in 0..14 {
        let raw = raw_http(
            app.addr,
            "GET /%FF HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 198.51.100.71\r\nConnection: close\r\n\r\n",
        )
        .await;
        if raw.starts_with("HTTP/1.1 429") {
            throttled = true;
            let lower = raw.to_ascii_lowercase();
            assert!(lower.contains("retry-after:"));
            let body_start = raw.find("\r\n\r\n").unwrap() + 4;
            let body: Value = serde_json::from_str(&raw[body_start..]).unwrap();
            assert_eq!(body["error"]["code"], "rate_limit_exceeded");
            break;
        }
    }
    assert!(throttled, "expected a throttled malformed target");
    let audit = app.logs.lock().unwrap().join("\n");
    assert!(audit.contains("authentication throttled"), "{audit}");
    app.shutdown().await;
}

#[tokio::test]
async fn admin_rate_limit_bucket_is_independent_of_completion_routes() {
    let app = TestApp::boot(&[
        ("OPENCODE_RATE_LIMIT_RPM", "1"),
        ("OPENCODE_RATE_LIMIT_BURST", "1"),
    ])
    .await;
    assert_eq!(app.get_auth("/admin/status").await.status, 200);
    let completion = app
        .post_json(
            "/v1/messages",
            AUTH,
            json!({"model": CHAT_MODEL, "max_tokens": 8, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(completion.status, 200);
    let third = app.get_auth("/admin/status").await;
    assert_eq!(third.status, 429);
    assert_eq!(third.json()["error"]["type"], "rate_limit_error");
    assert!(third.header("retry-after").is_some());
    app.shutdown().await;
}

#[tokio::test]
async fn idempotency_replays_json_and_sse_with_current_request_id_and_cors() {
    let app = TestApp::boot(&[(
        "OPENCODE_CORS_ORIGINS",
        "https://a.example, https://b.example",
    )])
    .await;
    let chat = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hello"}]});
    let first = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "key-1"),
                ("x-request-id", "req-first"),
                ("origin", "https://a.example"),
            ],
            chat.clone(),
        )
        .await;
    assert_eq!(first.status, 200);
    assert_eq!(first.header("x-request-id"), Some("req-first"));
    assert!(first.header("idempotency-replayed").is_none());
    assert_eq!(
        first.header("access-control-allow-origin"),
        Some("https://a.example")
    );
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);

    let second = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "key-1"),
                ("x-request-id", "req-second"),
                ("origin", "https://b.example"),
            ],
            chat.clone(),
        )
        .await;
    assert_eq!(second.status, 200);
    assert_eq!(second.header("idempotency-replayed"), Some("true"));
    assert_eq!(second.header("x-request-id"), Some("req-second"));
    assert_eq!(
        second.header("access-control-allow-origin"),
        Some("https://b.example")
    );
    assert_eq!(second.text, first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);

    let conflict = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "key-1"),
            ],
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "different"}]}),
        )
        .await;
    assert_eq!(conflict.status, 409);
    assert_eq!(conflict.json()["error"]["code"], "idempotency_key_reused");

    let invalid = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "bad key!"),
            ],
            chat.clone(),
        )
        .await;
    assert_eq!(invalid.status, 400);
    assert_eq!(invalid.json()["error"]["param"], "Idempotency-Key");

    let stream_payload = json!({"model": CHAT_MODEL, "stream": true, "messages": [{"role": "user", "content": "hello"}]});
    let stream_first = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "stream-1"),
            ],
            stream_payload.clone(),
        )
        .await;
    assert_eq!(stream_first.status, 200);
    assert!(stream_first
        .header("content-type")
        .unwrap()
        .contains("text/event-stream"));
    assert!(stream_first.text.contains("[DONE]"));
    let stream_second = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "stream-1"),
            ],
            stream_payload,
        )
        .await;
    assert_eq!(stream_second.status, 200);
    // Node replays a cached Buffer without captured representation headers, so
    // Fastify's default `application/octet-stream` is the replay content type.
    assert_eq!(
        stream_second.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(stream_second.header("idempotency-replayed"), Some("true"));
    assert_eq!(stream_second.text, stream_first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn idempotency_replay_uses_node_buffer_framing_and_captures_no_headers() {
    let app = TestApp::boot(&[]).await;
    let chat = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hello"}]});
    let headers = [
        ("authorization", "Bearer test-key"),
        ("idempotency-key", "framing-json"),
    ];
    let first = app
        .post_json("/v1/chat/completions", &headers, chat.clone())
        .await;
    assert_eq!(first.status, 200);
    assert!(first
        .header("content-type")
        .unwrap()
        .contains("application/json"));
    let replay = app.post_json("/v1/chat/completions", &headers, chat).await;
    assert_eq!(replay.status, 200);
    assert_eq!(replay.header("idempotency-replayed"), Some("true"));
    assert_eq!(
        replay.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(replay.text, first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);

    let stream_payload = json!({"model": CHAT_MODEL, "stream": true, "messages": [{"role": "user", "content": "hello"}]});
    let stream_headers = [
        ("authorization", "Bearer test-key"),
        ("idempotency-key", "framing-sse"),
    ];
    let stream_first = app
        .post_json(
            "/v1/chat/completions",
            &stream_headers,
            stream_payload.clone(),
        )
        .await;
    assert_eq!(stream_first.status, 200);
    assert!(stream_first
        .header("content-type")
        .unwrap()
        .contains("text/event-stream"));
    let stream_replay = app
        .post_json("/v1/chat/completions", &stream_headers, stream_payload)
        .await;
    assert_eq!(stream_replay.status, 200);
    assert_eq!(stream_replay.header("idempotency-replayed"), Some("true"));
    assert_eq!(
        stream_replay.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(stream_replay.text, stream_first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn key_policy_admission_enforces_models_and_concurrency_leases() {
    let fp = opencode_api::config::credential_fingerprint("tenant-key");
    let policy_env = json!({
        fp.clone(): {
            "models": ["opencode/big-pickle"],
            "maxConcurrent": 1,
        }
    })
    .to_string();
    let gate = Gate::new();
    let app = TestApp::boot_with(
        &[
            ("OPENCODE_API_KEYS", "tenant-key,other-key"),
            ("OPENCODE_KEY_POLICIES", &policy_env),
        ],
        Some(gate.clone()),
    )
    .await;
    let tenant = [("authorization", "Bearer tenant-key")];
    let denied = app
        .post_json(
            "/v1/chat/completions",
            &tenant,
            json!({"model": "opencode/deepseek-v4.1-flash-free", "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(denied.status, 400);
    assert_eq!(denied.json()["error"]["code"], "key_model_denied");
    assert_eq!(denied.json()["error"]["param"], "model");
    assert_eq!(app.runs.load(Ordering::SeqCst), 0);

    let first_task = {
        let client = app.client.clone();
        let url = app.url("/v1/chat/completions");
        tokio::spawn(async move {
            let response = client
                .post(url)
                .header("authorization", "Bearer tenant-key")
                .header("content-type", "application/json")
                .body(
                    json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "first"}]})
                        .to_string(),
                )
                .send()
                .await
                .expect("first");
            let status = response.status().as_u16();
            let _ = response.bytes().await;
            status
        })
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while app.runs.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first request never reached runner"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let second = app
        .post_json(
            "/v1/chat/completions",
            &tenant,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "second"}]}),
        )
        .await;
    assert_eq!(second.status, 429);
    assert_eq!(second.json()["error"]["code"], "key_concurrency_exceeded");
    assert!(second.header("retry-after").is_some());
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);
    let get_while_full = app.get("/v1/chat/completions", &tenant).await;
    assert_eq!(
        get_while_full.status, 404,
        "GET /v1/chat/completions is not a matched model-executing POST"
    );
    assert_ne!(
        get_while_full.json()["error"]["code"],
        "key_concurrency_exceeded"
    );

    gate.release();
    assert_eq!(first_task.await.expect("first task"), 200);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let third = app
        .post_json(
            "/v1/chat/completions",
            &tenant,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "third"}]}),
        )
        .await;
    assert_eq!(third.status, 200);
    assert_eq!(app.runs.load(Ordering::SeqCst), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn key_policy_admission_ignores_non_post_and_unmatched_routes() {
    let fp = opencode_api::config::credential_fingerprint("tenant-key");
    let policy_env = json!({ fp.clone(): { "tokenBudget": 0 } }).to_string();
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "test-key,tenant-key"),
        ("OPENCODE_KEY_POLICIES", &policy_env),
    ])
    .await;
    let tenant = [("authorization", "Bearer tenant-key")];
    let chat = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]});
    let post = app
        .post_json("/v1/chat/completions", &tenant, chat.clone())
        .await;
    assert_eq!(post.status, 429);
    assert_eq!(post.json()["error"]["code"], "key_budget_exceeded");

    let get = app.get("/v1/chat/completions", &tenant).await;
    assert_eq!(get.status, 404);
    assert_ne!(get.json()["error"]["code"], "key_budget_exceeded");
    let unknown_post = app.post_json("/v1/not-a-route", &tenant, chat).await;
    assert_eq!(unknown_post.status, 404);
    assert_ne!(unknown_post.json()["error"]["code"], "key_budget_exceeded");
    app.shutdown().await;
}

#[tokio::test]
async fn key_policy_budget_replay_bypasses_admission_and_reset_refills_it() {
    let fp = opencode_api::config::credential_fingerprint("tenant-key");
    let policy_env = json!({ fp.clone(): { "tokenBudget": 1 } }).to_string();
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "test-key,tenant-key"),
        ("OPENCODE_KEY_POLICIES", &policy_env),
    ])
    .await;
    let tenant = [("authorization", "Bearer tenant-key")];
    let chat = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hello"}]});
    let first = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer tenant-key"),
                ("idempotency-key", "budget-1"),
            ],
            chat.clone(),
        )
        .await;
    assert_eq!(first.status, 200);

    app.ctx.usage.record(
        opencode_api::usage::UsageLedgerEntry::new(
            opencode_api::usage::LedgerOutcome::Success,
            fp,
            "openai.chat",
            "m",
        )
        .with_usage(Usage {
            input_tokens: 1,
            total_tokens: 1,
            ..EMPTY_USAGE
        }),
    );
    let replay = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer tenant-key"),
                ("idempotency-key", "budget-1"),
            ],
            chat.clone(),
        )
        .await;
    assert_eq!(replay.status, 200);
    assert_eq!(replay.header("idempotency-replayed"), Some("true"));
    assert_eq!(replay.text, first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);

    let blocked = app
        .post_json("/v1/chat/completions", &tenant, chat.clone())
        .await;
    assert_eq!(blocked.status, 429);
    assert_eq!(blocked.json()["error"]["code"], "key_budget_exceeded");
    assert!(blocked.json()["error"]["message"]
        .as_str()
        .unwrap()
        .contains("token budget"));
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);

    let reset = app.delete("/admin/usage", AUTH).await;
    assert_eq!(reset.status, 200);
    let retried = app.post_json("/v1/chat/completions", &tenant, chat).await;
    assert_eq!(retried.status, 200);
    assert_eq!(app.runs.load(Ordering::SeqCst), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn malformed_json_on_admin_refresh_is_a_4xx_with_hidden_message() {
    let app = TestApp::boot(&[]).await;
    let response = app
        .send(
            "POST",
            "/admin/models/refresh",
            &[
                ("authorization", "Bearer test-key"),
                ("content-type", "application/x-www-form-urlencoded"),
            ],
            Some("x=1"),
        )
        .await;
    assert!((400..500).contains(&response.status));
    app.shutdown().await;
}

// ------------------------------------------------------- CLI / startup / shutdown ---

fn binary_path() -> &'static str {
    env!("CARGO_BIN_EXE_opencode-api")
}

fn example_env() -> String {
    std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(".env.example"))
        .expect("read .env.example")
}

fn make_setup_project(existing: Option<&str>, with_example: bool) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("temp dir");
    if with_example {
        std::fs::write(dir.path().join(".env.example"), example_env()).expect("write example");
    }
    if let Some(content) = existing {
        std::fs::write(dir.path().join(".env"), content).expect("write env");
    }
    dir
}

fn run_setup(dir: &Path, args: &[&str]) -> std::process::Output {
    std::process::Command::new(binary_path())
        .arg("setup")
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .output()
        .expect("run setup")
}

fn key_lines(content: &str) -> Vec<&str> {
    content
        .lines()
        .filter(|line| {
            let trimmed = line.trim_start_matches([' ', '\t']);
            let trimmed = trimmed
                .strip_prefix("export ")
                .unwrap_or(trimmed)
                .trim_start_matches([' ', '\t']);
            trimmed.starts_with("OPENCODE_API_KEYS=")
                || trimmed.starts_with("OPENCODE_API_KEY=")
                || trimmed.starts_with("OPENCODE_API_KEYS: ")
                || trimmed.starts_with("OPENCODE_API_KEY: ")
        })
        .collect()
}

fn parse_simple_env(content: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in content.lines() {
        let trimmed = line.trim();
        let trimmed = trimmed.strip_prefix("export ").unwrap_or(trimmed);
        let pair = trimmed.split_once('=').or_else(|| trimmed.split_once(": "));
        if let Some((key, value)) = pair {
            map.insert(
                key.trim().to_string(),
                value.trim().trim_matches('"').to_string(),
            );
        }
    }
    map
}

#[test]
fn setup_cli_ports_flags_exit_codes_output_and_private_file_mode() {
    // Missing template: exit 1 and names the missing path.
    let missing = make_setup_project(None, false);
    let output = run_setup(missing.path(), &[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("Cannot find"));

    // Fresh project: default key, output and 0600.
    let fresh = make_setup_project(None, true);
    let output = run_setup(fresh.path(), &[]);
    assert_eq!(output.status.code(), Some(0), "{:?}", output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("API key: sk-dummy-123"), "{stdout}");
    assert!(stdout.contains("Wrote"));
    let content = std::fs::read_to_string(fresh.path().join(".env")).unwrap();
    assert!(content.contains("OPENCODE_API_KEYS=sk-dummy-123"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(fresh.path().join(".env"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    // --random writes a strong key, never the default.
    let random = make_setup_project(None, true);
    let output = run_setup(random.path(), &["--random"]);
    assert_eq!(output.status.code(), Some(0));
    let content = std::fs::read_to_string(random.path().join(".env")).unwrap();
    let parsed = parse_simple_env(&content);
    let key = parsed.get("OPENCODE_API_KEYS").expect("key");
    assert_ne!(key, "sk-dummy-123");
    assert_eq!(key.len(), 43);
    assert!(!key.contains('='));
    assert!(String::from_utf8_lossy(&output.stdout).contains(key));

    // Unknown flag: exit 2, no file created.
    let unknown = make_setup_project(None, true);
    let output = run_setup(unknown.path(), &["--randon"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("Unknown option"));
    assert!(!unknown.path().join(".env").exists());
}

#[test]
fn setup_cli_respects_every_configured_spelling_and_refuses_downgrades() {
    let spellings = [
        "OPENCODE_API_KEYS=my-real-secret",
        "export OPENCODE_API_KEYS=my-real-secret",
        "OPENCODE_API_KEYS: my-real-secret",
        "OPENCODE_API_KEY=my-real-secret",
    ];
    for spelling in spellings {
        let dir = make_setup_project(Some(&format!("{spelling}\nOTHER=keep-me\n")), true);
        let output = run_setup(dir.path(), &[]);
        assert_eq!(output.status.code(), Some(0), "{spelling}");
        assert_eq!(
            std::fs::read_to_string(dir.path().join(".env")).unwrap(),
            format!("{spelling}\nOTHER=keep-me\n")
        );
        // --force alone refuses to downgrade a custom key.
        let forced = run_setup(dir.path(), &["--force"]);
        assert_eq!(forced.status.code(), Some(2), "{spelling}");
        assert!(String::from_utf8_lossy(&forced.stderr).contains("refusing to downgrade"));
        assert_eq!(
            std::fs::read_to_string(dir.path().join(".env")).unwrap(),
            format!("{spelling}\nOTHER=keep-me\n")
        );
        // --random --force rewrites in place with one key line.
        let rotated = run_setup(dir.path(), &["--random", "--force"]);
        assert_eq!(rotated.status.code(), Some(0), "{spelling}");
        let content = std::fs::read_to_string(dir.path().join(".env")).unwrap();
        assert_eq!(key_lines(&content).len(), 1, "{spelling}: {content}");
        assert!(!content.contains("my-real-secret"));
        let parsed = parse_simple_env(&content);
        let key = parsed
            .get("OPENCODE_API_KEYS")
            .or_else(|| parsed.get("OPENCODE_API_KEY"))
            .expect("rotated key");
        assert_ne!(key, "sk-dummy-123");
        assert_eq!(parsed.get("OTHER").map(String::as_str), Some("keep-me"));
    }

    // Both spellings default -> both replaced with the same key.
    let both = make_setup_project(
        Some("OPENCODE_API_KEYS=sk-dummy-123\nOPENCODE_API_KEY=sk-dummy-123\n"),
        true,
    );
    let output = run_setup(both.path(), &["--random", "--force"]);
    assert_eq!(output.status.code(), Some(0));
    let content = std::fs::read_to_string(both.path().join(".env")).unwrap();
    assert_eq!(key_lines(&content).len(), 2);
    let parsed = parse_simple_env(&content);
    assert_eq!(
        parsed.get("OPENCODE_API_KEYS"),
        parsed.get("OPENCODE_API_KEY")
    );

    // Neither spelling assigned -> append one canonical line.
    let neither = make_setup_project(Some("FOO=bar\nOPENCODE_API_KEY_HINT=nope\n"), true);
    assert_eq!(run_setup(neither.path(), &[]).status.code(), Some(0));
    let content = std::fs::read_to_string(neither.path().join(".env")).unwrap();
    assert_eq!(key_lines(&content), vec!["OPENCODE_API_KEYS=sk-dummy-123"]);
    assert!(content.contains("FOO=bar"));
    assert!(content.contains("OPENCODE_API_KEY_HINT=nope"));
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    listener.local_addr().expect("addr").port()
}

fn gateway_command(
    port: u16,
    data_dir: &Path,
    extra_env: &[(&str, &str)],
) -> std::process::Command {
    let mut command = std::process::Command::new(binary_path());
    command
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOST", "127.0.0.1")
        .env("PORT", port.to_string())
        .env("OPENCODE_DATA_DIR", data_dir.join("data"))
        .env("OPENCODE_WORKDIR", data_dir.join("work"))
        .env("OPENCODE_SERVER_URL", "http://127.0.0.1:1")
        .env("OPENCODE_AUTOSTART", "false")
        .env("OPENCODE_SESSION_PERSIST", "false")
        .env("OPENCODE_LOG_LEVEL", "warn")
        .env("OPENCODE_API_KEYS", "test-key")
        .current_dir(data_dir);
    for (key, value) in extra_env {
        command.env(key, value);
    }
    command
}

#[cfg(unix)]
async fn wait_for_health(client: &reqwest::Client, port: u16) -> bool {
    let url = format!("http://127.0.0.1:{port}/health");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline {
        if let Ok(response) = client
            .get(&url)
            .timeout(Duration::from_millis(500))
            .send()
            .await
        {
            if response.status().as_u16() == 200 {
                return true;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    false
}

#[test]
fn startup_config_errors_fail_with_a_clear_message_and_exit_one() {
    let dir = tempfile::tempdir().unwrap();
    let output = gateway_command(
        free_port(),
        dir.path(),
        &[("OPENCODE_SERVER_URL", "ftp://not-http.example")],
    )
    .output()
    .expect("run binary");
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("opencode-api failed to start"), "{stderr}");
    assert!(stderr.contains("OPENCODE_SERVER_URL"), "{stderr}");
}

#[cfg(unix)]
#[tokio::test]
async fn gateway_boots_answers_probes_and_exits_cleanly_on_signals() {
    let client = reqwest::Client::new();
    for signal in [libc::SIGTERM, libc::SIGHUP, libc::SIGINT] {
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let mut child = gateway_command(port, dir.path(), &[("OPENCODE_LOG_LEVEL", "info")])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn gateway");
        assert!(
            wait_for_health(&client, port).await,
            "gateway never became healthy"
        );
        let health = client
            .get(format!("http://127.0.0.1:{port}/health"))
            .send()
            .await
            .expect("health request");
        assert_eq!(health.status().as_u16(), 200);
        let ready = client
            .get(format!("http://127.0.0.1:{port}/ready"))
            .send()
            .await
            .expect("ready request");
        assert_eq!(ready.status().as_u16(), 503);
        let models = client
            .get(format!("http://127.0.0.1:{port}/v1/models"))
            .send()
            .await
            .expect("models request");
        assert_eq!(models.status().as_u16(), 401, "missing key rejected");
        let wrong = client
            .get(format!("http://127.0.0.1:{port}/v1/models"))
            .header("authorization", "Bearer wrong-key")
            .send()
            .await
            .expect("wrong key request");
        assert_eq!(wrong.status().as_u16(), 401, "wrong key rejected");

        unsafe {
            libc::kill(child.id() as i32, signal);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status;
            }
            if tokio::time::Instant::now() > deadline {
                let _ = child.kill();
                panic!("gateway did not exit after signal {signal}");
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        };
        assert_eq!(status.code(), Some(0), "signal {signal}");
        let mut stdout = String::new();
        if let Some(mut pipe) = child.stdout.take() {
            let _ = std::io::Read::read_to_string(&mut pipe, &mut stdout);
        }
        let mut stderr = String::new();
        if let Some(mut pipe) = child.stderr.take() {
            let _ = std::io::Read::read_to_string(&mut pipe, &mut stderr);
        }
        assert!(
            stdout.contains("received shutdown signal"),
            "{signal}: {stdout}"
        );
        assert!(stdout.contains("shutdown complete"), "{signal}: {stdout}");
        assert!(
            !stdout.contains("test-key"),
            "{signal}: credential leaked in logs"
        );
        assert!(
            !stderr.contains("test-key"),
            "{signal}: credential leaked in stderr"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn gateway_startup_notes_report_the_default_key_and_short_credentials() {
    let client = reqwest::Client::new();
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let mut command = gateway_command(port, dir.path(), &[("OPENCODE_LOG_LEVEL", "info")]);
    command.env_remove("OPENCODE_API_KEYS");
    let mut child = command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn gateway");
    assert!(
        wait_for_health(&client, port).await,
        "gateway never became healthy"
    );
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while child.try_wait().expect("try_wait").is_none() {
        if tokio::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("gateway did not exit");
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        let _ = std::io::Read::read_to_string(&mut pipe, &mut stdout);
    }
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        let _ = std::io::Read::read_to_string(&mut pipe, &mut stderr);
    }
    assert!(
        stderr.contains("Using the built-in default API key"),
        "{stderr}"
    );
    assert!(
        stdout.contains("using the built-in default API key"),
        "{stdout}"
    );
    assert!(stdout.contains("shutdown complete"), "{stdout}");

    // Short dedicated credential: tier and length only, never the value.
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let mut child = gateway_command(port, dir.path(), &[("OPENCODE_API_KEYS", "short-secret")])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn gateway");
    assert!(
        wait_for_health(&client, port).await,
        "gateway never became healthy"
    );
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while child.try_wait().expect("try_wait").is_none() {
        if tokio::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("gateway did not exit");
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let mut stdout = String::new();
    if let Some(mut pipe) = child.stdout.take() {
        let _ = std::io::Read::read_to_string(&mut pipe, &mut stdout);
    }
    assert!(stdout.contains("shorter than 16 characters"), "{stdout}");
    assert!(!stdout.contains("short-secret"), "{stdout}");
}

#[tokio::test]
async fn shutdown_is_bounded_and_force_closes_an_in_flight_stream() {
    let gate = Gate::new();
    let app = TestApp::boot_with(&[], Some(gate.clone())).await;
    let request = {
        let client = app.client.clone();
        let url = app.url("/v1/chat/completions");
        tokio::spawn(async move {
            let _ = client
                .post(url)
                .header("authorization", "Bearer test-key")
                .header("content-type", "application/json")
                .body(
                    json!({"model": CHAT_MODEL, "stream": true, "messages": [{"role": "user", "content": "slow"}]})
                        .to_string(),
                )
                .send()
                .await;
        })
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while app.runs.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "request never reached runner"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let deps = opencode_api::http::shutdown::ShutdownDeps::new(
        app.ctx.log.clone(),
        Arc::new(app.ctx.events.clone()),
        Arc::new(app.ctx.sessions.clone()),
        Arc::new(app.ctx.upstream.clone()),
    )
    .with_drain(Arc::new(app.ctx.drain.clone()));
    let started = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(3),
        opencode_api::http::shutdown::shutdown(&deps, &app.handle, 120),
    )
    .await
    .expect("shutdown must be bounded by drainMs");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(app.ctx.drain.draining());
    assert!(app.handle.is_stopping());
    gate.release();
    let _ = request.await;
    let _ = tokio::time::timeout(Duration::from_secs(2), ShutdownServer::close(&app.handle)).await;
}

#[tokio::test]
async fn models_routes_dispatch_single_and_canonical_ids() {
    let app = TestApp::boot(&[]).await;
    let list = app.get_auth("/v1/models").await;
    assert_eq!(list.status, 200);
    assert_eq!(list.json()["object"], "list");
    for path in ["/v1/models/big-pickle", "/v1/models/opencode/big-pickle"] {
        let single = app.get_auth(path).await;
        assert_eq!(single.status, 200, "{path}: {}", single.text);
        assert!(single.json()["id"].is_string(), "{path}");
    }
    let missing = app.get_auth("/v1/models/does-not-exist").await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"]["code"], "model_not_found");
    app.shutdown().await;
}

#[tokio::test]
async fn idempotency_replays_terminal_adapter_errors_without_rerunning() {
    let app = TestApp::boot(&[]).await;
    let payload = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]});
    let headers = [
        ("authorization", "Bearer test-key"),
        ("idempotency-key", "error-1"),
    ];
    let first = app
        .post_json("/v1/messages", &headers, payload.clone())
        .await;
    assert_eq!(first.status, 400);
    let second = app.post_json("/v1/messages", &headers, payload).await;
    assert_eq!(second.status, 400);
    assert_eq!(second.header("idempotency-replayed"), Some("true"));
    assert_eq!(second.text, first.text);
    assert_eq!(app.runs.load(Ordering::SeqCst), 0);
    app.shutdown().await;
}

#[tokio::test]
async fn middleware_errors_carry_request_id_and_cors_headers() {
    let app = TestApp::boot(&[("OPENCODE_CORS_ORIGINS", "*")]).await;
    let denied = app
        .get(
            "/v1/models",
            &[
                ("x-request-id", "deny-1"),
                ("origin", "https://app.example"),
            ],
        )
        .await;
    assert_eq!(denied.status, 401);
    assert_eq!(denied.header("x-request-id"), Some("deny-1"));
    assert_eq!(denied.header("access-control-allow-origin"), Some("*"));
    assert!(denied.header("vary").unwrap().contains("origin"));
    assert_eq!(denied.json()["error"]["type"], "invalid_request_error");
    app.shutdown().await;
}

#[tokio::test]
async fn ready_reports_an_unready_upstream_after_catalogue_is_cached() {
    let app = TestApp::boot(&[]).await;
    app.ctx.models.catalog(false).await.expect("catalog");
    app.ctx.upstream.invalidate("test");
    let health = app.get("/health", &[]).await;
    assert_eq!(health.status, 200);
    assert_eq!(health.json()["upstream"]["ready"], false);
    assert_eq!(health.json()["upstream"]["source"], Value::Null);
    let ready = app.get("/ready", &[]).await;
    assert_eq!(ready.status, 503);
    assert_eq!(
        ready.json()["upstream"]["error"],
        "upstream endpoint is not ready"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn production_context_constructor_builds_a_working_server() {
    let config = config_with(&[]);
    let log = Logger::with_sink(&config, |_| {});
    let metrics = Metrics::new(config.metrics_enabled);
    let ctx = AppContext::new(config, log, metrics);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().unwrap();
    let handle = serve(listener, build_server(ctx.clone())).await;
    let client = reqwest::Client::new();
    let health = client
        .get(format!("http://{addr}/health"))
        .send()
        .await
        .expect("health");
    assert_eq!(health.status().as_u16(), 200);
    let admin = client
        .get(format!("http://{addr}/admin/status"))
        .header("authorization", "Bearer test-key")
        .send()
        .await
        .expect("admin status");
    assert_eq!(admin.status().as_u16(), 200);
    let _ = ShutdownServer::close(&handle).await;
    ctx.sessions.stop().await;
}

#[tokio::test]
async fn body_deadline_destroys_a_dribbling_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let app = TestApp::boot(&[("OPENCODE_BODY_TIMEOUT_MS", "1000")]).await;
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    stream
        .write_all(
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{\"model\":",
        )
        .await
        .expect("write partial body");
    let mut buffer = [0u8; 128];
    let read = tokio::time::timeout(Duration::from_secs(4), stream.read(&mut buffer)).await;
    assert!(read.is_ok(), "body deadline did not close the connection");
    // The deadline force-closes the socket rather than answering the request.
    let bytes = read.unwrap().unwrap_or(0);
    assert!(bytes == 0 || bytes < 128);
    app.shutdown().await;
}

#[test]
fn server_options_default_to_node22_http_limits() {
    let options = ServerOptions::default();
    assert_eq!(options.headers_timeout, Duration::from_secs(60));
    assert_eq!(options.keep_alive_timeout, Duration::from_secs(5));
    assert_eq!(options.max_header_size, 16 * 1024);
    assert_eq!(options.max_headers, 1000);
}

#[tokio::test]
async fn partial_headers_time_out_with_fastify_408_and_close() {
    use tokio::io::AsyncWriteExt;
    let app = TestApp::boot_with_options(
        &[],
        None,
        ServerOptions {
            headers_timeout: Duration::from_millis(250),
            keep_alive_timeout: Duration::from_millis(200),
            ..ServerOptions::default()
        },
    )
    .await;
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\nX-Partial: ")
        .await
        .expect("write partial headers");
    let started = std::time::Instant::now();
    let response = String::from_utf8_lossy(&read_until_close(&mut stream).await).into_owned();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "header timeout did not fire promptly"
    );
    assert_eq!(
        response,
        "HTTP/1.1 408 Request Timeout\r\nContent-Length: 71\r\nContent-Type: application/json\r\n\r\n{\"error\":\"Request Timeout\",\"message\":\"Client Timeout\",\"statusCode\":408}"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn idle_keepalive_socket_closes_silently_after_response_and_rejects_reuse() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let app = TestApp::boot_with_options(
        &[],
        None,
        ServerOptions {
            headers_timeout: Duration::from_secs(2),
            keep_alive_timeout: Duration::from_millis(250),
            ..ServerOptions::default()
        },
    )
    .await;
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .expect("first request");
    let (status, _) = read_http_response(&mut stream).await;
    assert_eq!(status, 200);

    // Reuse inside the idle window still works.
    tokio::time::sleep(Duration::from_millis(50)).await;
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .expect("second request");
    let (status, _) = read_http_response(&mut stream).await;
    assert_eq!(status, 200);

    // Idle between requests: no response bytes, socket closed after the idle
    // timeout, and the next write/read cannot reuse it.
    let started = std::time::Instant::now();
    let trailing = read_until_close(&mut stream).await;
    assert!(
        trailing.is_empty(),
        "idle close must not send a response: {:?}",
        String::from_utf8_lossy(&trailing)
    );
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert!(started.elapsed() < Duration::from_secs(2));
    let reuse = tokio::time::timeout(Duration::from_secs(1), async {
        let _ = stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
            .await;
        let mut buffer = [0u8; 1];
        stream.read(&mut buffer).await
    })
    .await;
    assert!(
        matches!(reuse, Ok(Ok(0)) | Ok(Err(_))),
        "closed idle socket must not answer a reused request: {reuse:?}"
    );

    // A fresh connection still works.
    let mut fresh = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect fresh");
    fresh
        .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
        .await
        .expect("fresh request");
    let (status, body) = read_http_response(&mut fresh).await;
    assert_eq!(status, 200, "{body}");
    app.shutdown().await;
}

#[tokio::test]
async fn idle_timeout_does_not_kill_active_buffered_requests_or_streaming_bodies() {
    use axum::body::Body;
    use axum::body::Bytes;
    use axum::routing::get;
    use axum::Router;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let router = Router::new()
        .route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(350)).await;
                "slow response"
            }),
        )
        .route(
            "/stream",
            get(|| async {
                let stream = async_stream::stream! {
                    yield Ok::<Bytes, std::io::Error>(Bytes::from_static(b"first\n"));
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    yield Ok(Bytes::from_static(b"second\n"));
                };
                axum::response::Response::builder()
                    .status(200)
                    .header("content-type", "text/plain")
                    .body(Body::from_stream(stream))
                    .expect("response")
            }),
        )
        .route(
            "/large",
            get(|| async {
                let payload = vec![b'z'; 2 * 1024 * 1024];
                axum::response::Response::builder()
                    .status(200)
                    .header("content-type", "application/octet-stream")
                    .body(Body::from(payload))
                    .expect("response")
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = serve_with_options(
        listener,
        router,
        ServerOptions {
            headers_timeout: Duration::from_secs(2),
            keep_alive_timeout: Duration::from_millis(150),
            ..ServerOptions::default()
        },
    )
    .await;

    let mut buffered = tokio::net::TcpStream::connect(addr).await.expect("connect");
    buffered
        .write_all(b"GET /slow HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .expect("write slow request");
    let started = std::time::Instant::now();
    let response = String::from_utf8_lossy(&read_until_close(&mut buffered).await).into_owned();
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    assert!(response.ends_with("slow response"), "{response}");

    let mut streaming = tokio::net::TcpStream::connect(addr).await.expect("connect");
    streaming
        .write_all(b"GET /stream HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .expect("write stream request");
    let mut received = Vec::new();
    let first = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let mut chunk = [0u8; 1024];
            let read = streaming.read(&mut chunk).await.expect("read stream");
            assert!(read > 0, "stream closed before the first chunk");
            received.extend_from_slice(&chunk[..read]);
            if received.windows(6).any(|window| window == b"first\n") {
                break;
            }
        }
    })
    .await;
    assert!(first.is_ok(), "first stream chunk did not arrive");
    let rest = read_until_close(&mut streaming).await;
    received.extend_from_slice(&rest);
    let text = String::from_utf8_lossy(&received);
    assert!(
        text.contains("second\n"),
        "active streaming body was cut off by the idle timeout: {text}"
    );

    // A slow client draining a large buffered response stays active until the
    // socket write buffer is actually flushed, even well past the idle window.
    let mut slow = tokio::net::TcpStream::connect(addr).await.expect("connect");
    slow.write_all(b"GET /large HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await
        .expect("write large request");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let started = std::time::Instant::now();
    let response = read_until_close(&mut slow).await;
    assert!(started.elapsed() < Duration::from_secs(2));
    let header_end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
        .expect("response headers");
    assert!(
        response.starts_with(b"HTTP/1.1 200 OK\r\n"),
        "{}",
        String::from_utf8_lossy(&response[..header_end])
    );
    let body = &response[header_end..];
    assert_eq!(
        body.len(),
        2 * 1024 * 1024,
        "slow buffered response was truncated by the idle timer"
    );
    assert!(body.iter().all(|byte| *byte == b'z'));
    let _ = ShutdownServer::close(&handle).await;
}

#[tokio::test]
async fn oversized_request_header_gets_fastify_431_and_closes() {
    let app = TestApp::boot(&[]).await;
    let request = format!(
        "GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\nX-Big: {}\r\n\r\n",
        "a".repeat(20_000)
    );
    let response = raw_http_bytes(app.addr, request.as_bytes()).await;
    assert_eq!(
        response,
        "HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 114\r\nContent-Type: application/json\r\n\r\n{\"error\":\"Request Header Fields Too Large\",\"message\":\"Exceeded maximum allowed HTTP header size\",\"statusCode\":431}"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn request_header_size_boundary_matches_the_16kib_limit() {
    let app = TestApp::boot(&[]).await;
    let build = |total: usize| -> Vec<u8> {
        let prefix = "GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\nX-Big: ";
        let suffix = "\r\n\r\n";
        let fill = total - prefix.len() - suffix.len();
        format!("{prefix}{}{suffix}", "a".repeat(fill)).into_bytes()
    };
    let accepted = raw_http_bytes(app.addr, &build(16 * 1024)).await;
    assert!(
        accepted.starts_with("HTTP/1.1 200 OK\r\n"),
        "16 KiB request head should be accepted: {accepted}"
    );
    let rejected = raw_http_bytes(app.addr, &build(16 * 1024 + 1)).await;
    assert!(
        rejected.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
        "16 KiB + 1 request head should be rejected: {rejected}"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn request_header_count_accepts_sdk_headers_and_matches_node_boundary() {
    let app = TestApp::boot(&[]).await;
    let build = |lines: usize| -> Vec<u8> {
        let mut request = String::from("GET /health HTTP/1.1\r\nHost: test\r\n");
        for index in 0..lines.saturating_sub(2) {
            request.push_str(&format!("X-H{index}: v\r\n"));
        }
        request.push_str("Connection: close\r\n\r\n");
        request.into_bytes()
    };
    let over_100 = raw_http_bytes(app.addr, &build(101)).await;
    assert!(
        over_100.starts_with("HTTP/1.1 200 OK\r\n"),
        "101 ordinary headers must be accepted: {over_100}"
    );
    let node_limit = raw_http_bytes(app.addr, &build(1000)).await;
    assert!(
        node_limit.starts_with("HTTP/1.1 200 OK\r\n"),
        "1000 header lines must be accepted like Node: {node_limit}"
    );
    let over_node_limit = raw_http_bytes(app.addr, &build(1001)).await;
    assert!(
        over_node_limit.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
        "1001 header lines must be rejected with 431: {over_node_limit}"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn client_disconnect_cancels_the_in_flight_completion_signal() {
    use tokio::io::AsyncWriteExt;
    let gate = Gate::new();
    let app = TestApp::boot_with(&[], Some(gate.clone())).await;
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    let body =
        json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "slow"}]}).to_string();
    let request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write request");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while app.runs.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "request never reached runner"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(stream);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let cancelled = app
            .signals
            .lock()
            .unwrap()
            .iter()
            .any(CancelToken::is_cancelled);
        if cancelled {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "client disconnect did not cancel the completion signal"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    gate.release();
    app.shutdown().await;
}

#[tokio::test]
async fn idempotency_deduplicates_concurrent_identical_requests() {
    let gate = Gate::new();
    let app = TestApp::boot_with(&[], Some(gate.clone())).await;
    let payload = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hello"}]});
    let send = |client: reqwest::Client, url: String, payload: Value| async move {
        client
            .post(url)
            .header("authorization", "Bearer test-key")
            .header("content-type", "application/json")
            .header("idempotency-key", "concurrent-1")
            .body(payload.to_string())
            .send()
            .await
            .expect("request")
    };
    let first = tokio::spawn(send(
        app.client.clone(),
        app.url("/v1/chat/completions"),
        payload.clone(),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while app.runs.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first request never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let second = tokio::spawn(send(
        app.client.clone(),
        app.url("/v1/chat/completions"),
        payload,
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);
    gate.release();
    let first = first.await.expect("first task");
    let second = second.await.expect("second task");
    assert_eq!(first.status().as_u16(), 200);
    assert_eq!(second.status().as_u16(), 200);
    assert_eq!(
        second
            .headers()
            .get("idempotency-replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let first_body = first.text().await.unwrap();
    let second_body = second.text().await.unwrap();
    assert_eq!(first_body, second_body);
    assert_eq!(app.runs.load(Ordering::SeqCst), 1);
    app.shutdown().await;
}

#[tokio::test]
async fn idempotency_releases_the_key_when_the_original_client_disconnects() {
    use tokio::io::AsyncWriteExt;
    let gate = Gate::new();
    let app = TestApp::boot_with(&[], Some(gate.clone())).await;
    let payload = json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hello"}]});
    let body = payload.to_string();
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    let request = format!(
        "POST /v1/chat/completions HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nIdempotency-Key: abandon-1\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write request");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while app.runs.load(Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "request never reached runner"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(stream);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let cancelled = app
            .signals
            .lock()
            .unwrap()
            .iter()
            .any(CancelToken::is_cancelled);
        if cancelled {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "client disconnect did not cancel the completion signal"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    gate.release();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let retry = app
        .post_json(
            "/v1/chat/completions",
            &[
                ("authorization", "Bearer test-key"),
                ("idempotency-key", "abandon-1"),
            ],
            payload,
        )
        .await;
    assert_eq!(retry.status, 200, "{}", retry.text);
    assert!(
        retry.header("idempotency-replayed").is_none(),
        "an aborted request must not be replayed"
    );
    assert_eq!(app.runs.load(Ordering::SeqCst), 2);
    app.shutdown().await;
}

// ---------------------------------------------------- review regressions ---

#[tokio::test]
async fn encoded_slash_spellings_do_not_match_routes_and_params_decode_after_match() {
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "general-key,admin-key"),
        ("OPENCODE_ADMIN_API_KEYS", "admin-key"),
        ("OPENCODE_METRICS_ENABLED", "true"),
    ])
    .await;
    let general = [("authorization", "Bearer general-key")];
    let admin = [("authorization", "Bearer admin-key")];

    // Reserved %2F stays encoded for matching/classification: no admin route,
    // no admin classification, and no Anthropic dispatch.
    for headers in [&general, &admin] {
        let response = app.get("/admin%2Fconfig", headers).await;
        assert_eq!(response.status, 404, "{}", response.text);
        assert_eq!(response.json()["error"]["code"], "not_found_error");
    }
    assert_eq!(app.get("/admin%2Fconfig", &[]).await.status, 401);
    let encoded_messages = app
        .post_json(
            "/v1%2Fmessages",
            &general,
            json!({"model": CHAT_MODEL, "max_tokens": 8, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(encoded_messages.status, 404, "{}", encoded_messages.text);
    assert!(encoded_messages.json().get("type").is_none());
    assert_eq!(encoded_messages.json()["error"]["code"], "not_found_error");

    // Unreserved escapes still decode for matching and admin classification.
    assert_eq!(app.get("/%61dmin/config", &admin).await.status, 200);
    assert_eq!(app.get("/admin/%63onfig", &admin).await.status, 200);
    assert_eq!(app.get("/admin/%63onfig", &general).await.status, 401);

    // A matched parameter decodes its own reserved escapes only after matching.
    let session = app.delete("/admin/sessions/a%2Fb", &admin).await;
    assert_eq!(session.status, 200, "{}", session.text);
    assert_eq!(session.json(), json!({"key": "a/b", "cleared": 0}));
    let by_request = app.delete("/admin/turns/by-request/a%2Fb", &admin).await;
    assert_eq!(by_request.status, 200, "{}", by_request.text);
    assert_eq!(
        by_request.json(),
        json!({"requestId": "a/b", "cancelled": 0})
    );
    let turn = app.delete("/admin/turns/a%2Fb", &admin).await;
    assert_eq!(turn.status, 200, "{}", turn.text);
    assert_eq!(turn.json(), json!({"turnId": "a/b", "cancelled": false}));

    // Canonical ids encoded into one segment still resolve, but the metrics
    // route label is the single-parameter route, not the wildcard.
    let single = app.get("/v1/models/opencode%2Fbig-pickle", &general).await;
    assert_eq!(single.status, 200, "{}", single.text);
    assert!(single.json()["id"].is_string());
    let wildcard = app.get("/v1/models/opencode/big-pickle", &general).await;
    assert_eq!(wildcard.status, 200, "{}", wildcard.text);
    let metrics = app.get("/metrics", &admin).await.text;
    assert!(
        metrics.contains("route=\"/v1/models/:id\",status=\"200\""),
        "{metrics}"
    );
    assert!(
        metrics.contains("route=\"/v1/models/*\",status=\"200\""),
        "{metrics}"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn bodyless_methods_and_unmatched_routes_bypass_the_body_parser() {
    let app = TestApp::boot(&[("OPENCODE_MAX_BODY_BYTES", "1024")]).await;
    app.ctx.models.catalog(false).await.expect("catalog");
    let json_type = [("content-type", "application/json")];
    let auth_json = [
        ("authorization", "Bearer test-key"),
        ("content-type", "application/json"),
    ];

    // GET/HEAD are bodyless: content-type is not enforced and no JSON body is
    // required or parsed.
    for path in ["/health", "/healthz", "/ready"] {
        let response = app.get(path, &json_type).await;
        assert_eq!(response.status, 200, "GET {path}: {}", response.text);
        let head = app.send("HEAD", path, &json_type, None).await;
        assert_eq!(head.status, 200, "HEAD {path}");
    }
    let unsupported_get = app
        .get(
            "/health",
            &[("content-type", "application/x-www-form-urlencoded")],
        )
        .await;
    assert_eq!(unsupported_get.status, 200);
    assert_eq!(app.get("/v1/models", &auth_json).await.status, 200);
    assert_eq!(
        app.get(
            "/v1/models",
            &[
                ("authorization", "Bearer test-key"),
                ("content-type", "application/octet-stream"),
            ],
        )
        .await
        .status,
        200
    );

    // Oversized GET bodies are ignored by the parser.
    let oversized = format!(
        "{{\"model\":\"{CHAT_MODEL}\",\"messages\":[{{\"role\":\"user\",\"content\":\"{}\"}}]}}",
        "x".repeat(4096)
    );
    let ignored = app
        .send("GET", "/v1/models", &auth_json, Some(&oversized))
        .await;
    assert_eq!(ignored.status, 200, "{}", ignored.text);

    // Unmatched routes never run a content-type parser: urlencoded bodies,
    // absent content types and malformed JSON all answer 404.
    let extra = "/v1/chat/completions/extra";
    let urlencoded = app
        .send(
            "POST",
            extra,
            &[
                ("authorization", "Bearer test-key"),
                ("content-type", "application/x-www-form-urlencoded"),
            ],
            Some("x=1"),
        )
        .await;
    assert_eq!(urlencoded.status, 404, "{}", urlencoded.text);
    assert_eq!(urlencoded.json()["error"]["code"], "not_found_error");
    let no_type = app
        .send(
            "POST",
            extra,
            &[("authorization", "Bearer test-key")],
            Some("{\"model\":\"x\"}"),
        )
        .await;
    assert_eq!(no_type.status, 404, "{}", no_type.text);
    let malformed = app
        .send("POST", extra, &auth_json, Some("{\"model\":"))
        .await;
    assert_eq!(malformed.status, 404, "{}", malformed.text);

    // Matched routes still parse and enforce the content type/JSON syntax.
    let empty = app
        .send("POST", "/v1/chat/completions", &auth_json, Some(""))
        .await;
    assert_eq!(empty.status, 400);
    assert_eq!(empty.json()["error"]["code"], "FST_ERR_CTP_EMPTY_JSON_BODY");
    app.shutdown().await;
}

#[tokio::test]
async fn json_parser_rejects_prototype_poisoning_at_any_depth() {
    let app = TestApp::boot(&[]).await;
    let cases = [
        json!({"__proto__": {"polluted": true}}),
        json!({"a": {"b": {"__proto__": {"polluted": true}}}}),
        json!([{"ok": 1}, {"nested": [{"__proto__": {}}]}]),
        json!({"constructor": {"prototype": {"polluted": true}}}),
        json!({"a": [{"constructor": {"prototype": {}}}]}),
    ];
    for payload in cases {
        let response = app
            .post_json("/admin/models/refresh", AUTH, payload.clone())
            .await;
        assert_eq!(response.status, 400, "{payload}: {}", response.text);
        assert_eq!(
            response.json()["error"]["code"],
            "FST_ERR_CTP_INVALID_JSON_BODY",
            "{payload}"
        );
        assert_eq!(
            response.json()["error"]["message"],
            "The request could not be processed."
        );
    }
    // Ordinary prototype/constructor-shaped data remains valid JSON.
    for payload in [
        json!({"prototype": {"x": 1}}),
        json!({"constructor": "x"}),
        json!({"constructor": {"x": 1}}),
    ] {
        let response = app
            .post_json("/admin/models/refresh", AUTH, payload.clone())
            .await;
        assert_eq!(response.status, 200, "{payload}: {}", response.text);
    }
    // Bodyless GET requests skip the JSON parser entirely.
    let get = app
        .send(
            "GET",
            "/v1/models",
            &[
                ("authorization", "Bearer test-key"),
                ("content-type", "application/json"),
            ],
            Some("{\"__proto__\":{\"polluted\":true}}"),
        )
        .await;
    assert_eq!(get.status, 200, "{}", get.text);
    app.shutdown().await;
}

async fn read_http_response(stream: &mut tokio::net::TcpStream) -> (u16, String) {
    use tokio::io::AsyncReadExt;
    let mut buffer = Vec::new();
    let header_end = loop {
        let mut chunk = [0u8; 4096];
        let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("response read timed out")
            .expect("response read");
        assert!(read > 0, "connection closed before a response was complete");
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let status = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .expect("status line");
    let content_length = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    let length = content_length.expect("early rejection carries content-length");
    let mut body = buffer[header_end..].to_vec();
    while body.len() < length {
        let mut chunk = [0u8; 4096];
        let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("body read timed out")
            .expect("body read");
        assert!(read > 0, "connection closed mid-body");
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(length);
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn early_rejections_clear_the_body_deadline_for_keepalive_reuse() {
    use tokio::io::AsyncWriteExt;
    let app = TestApp::boot(&[("OPENCODE_BODY_TIMEOUT_MS", "1000")]).await;
    let public_body = "{\"ping\":1}";
    let auth_body = "{\"model\":\"opencode/big-pickle\",\"messages\":[]}";
    let parser_body = "x=1";
    let scenarios = [
        (
            "public guard",
            format!(
                "POST /health HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                public_body.len(),
                public_body
            ),
            400,
        ),
        (
            "auth rejection",
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                auth_body.len(),
                auth_body
            ),
            401,
        ),
        (
            "parser 415",
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer test-key\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{}",
                parser_body.len(),
                parser_body
            ),
            415,
        ),
        (
            "malformed target JSON body",
            format!(
                "POST /%FF HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                public_body.len(),
                public_body
            ),
            400,
        ),
        (
            "malformed target other content type",
            format!(
                "POST /%FF HTTP/1.1\r\nHost: test\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{}",
                parser_body.len(),
                parser_body
            ),
            400,
        ),
    ];
    for (name, request, expected) in scenarios {
        let mut stream = tokio::net::TcpStream::connect(app.addr)
            .await
            .expect("connect");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("write rejected request");
        let (status, _) = read_http_response(&mut stream).await;
        assert_eq!(status, expected, "{name}");

        // Wait past OPENCODE_BODY_TIMEOUT_MS: a stale body deadline would have
        // cancelled the connection and closed this healthy keep-alive socket.
        tokio::time::sleep(Duration::from_millis(1300)).await;
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: test\r\n\r\n")
            .await
            .unwrap_or_else(|error| panic!("{name}: keep-alive write failed: {error}"));
        let (status, body) = read_http_response(&mut stream).await;
        assert_eq!(status, 200, "{name}: {body}");
        assert!(body.contains("\"status\":\"ok\""), "{name}: {body}");
    }
    app.shutdown().await;
}

#[tokio::test]
async fn malformed_target_with_dribbling_body_is_closed_by_the_body_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let app = TestApp::boot(&[("OPENCODE_BODY_TIMEOUT_MS", "1000")]).await;
    let mut stream = tokio::net::TcpStream::connect(app.addr)
        .await
        .expect("connect");
    // A declared body that never finishes: the malformed-target 400 must still
    // be bounded by the wall-clock body deadline and close the socket.
    stream
        .write_all(
            b"POST /%FF HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{\"model\":",
        )
        .await
        .expect("write partial malformed request");
    let (status, _) = read_http_response(&mut stream).await;
    assert_eq!(status, 400);
    let closed = tokio::time::timeout(Duration::from_secs(4), async {
        let mut buffer = [0u8; 64];
        loop {
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "malformed-target dribbling body was not closed by the body deadline"
    );
    app.shutdown().await;
}

#[tokio::test]
async fn generated_request_ids_are_shared_by_access_error_logs_and_response_header() {
    let app = TestApp::boot(&[
        ("OPENCODE_LOG_LEVEL", "info"),
        ("OPENCODE_LOG_PRETTY", "false"),
    ])
    .await;
    let parsed_logs = || -> Vec<serde_json::Value> {
        app.logs
            .lock()
            .unwrap()
            .iter()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect()
    };

    // No x-request-id: one generated UUID must be used by the response header
    // and by the incoming/completed access log lines.
    let health = app.get("/health", &[]).await;
    let generated = health
        .header("x-request-id")
        .expect("generated x-request-id response header")
        .to_owned();
    assert_eq!(generated.len(), 36);
    let logs = parsed_logs();
    let health_incoming = logs
        .iter()
        .find(|record| {
            record["msg"] == "incoming request"
                && record["req"]["url"] == "/health"
                && record["reqId"] == generated
        })
        .expect("health incoming request log must use the response request id");
    assert_eq!(health_incoming["reqId"], generated.as_str());
    assert!(
        logs.iter().any(|record| {
            record["msg"] == "request completed"
                && record["reqId"] == generated
                && record["res"]["statusCode"] == 200
        }),
        "request completed log must use the response request id"
    );

    // Invalid x-request-id is replaced by one generated UUID shared by the
    // response header and both access log lines; the invalid value is not echoed.
    let invalid = app.get("/health", &[("x-request-id", "bad id!")]).await;
    let replaced = invalid
        .header("x-request-id")
        .expect("generated x-request-id response header")
        .to_owned();
    assert_eq!(replaced.len(), 36);
    assert_ne!(replaced, generated);
    let logs = parsed_logs();
    assert!(
        logs.iter()
            .any(|record| { record["msg"] == "incoming request" && record["reqId"] == replaced }),
        "invalid caller id must be replaced by the same generated id in access logs"
    );
    assert!(logs
        .iter()
        .any(|record| record["msg"] == "request completed" && record["reqId"] == replaced));
    assert!(!logs.iter().any(|record| record["reqId"] == "bad id!"));

    // A headerless model request uses one generated id for its response header
    // and access log lines (the differential scenario additionally pins the
    // orchestrator's `completion finished` requestId to the same id).
    let chat = app
        .post_json(
            "/v1/chat/completions",
            &[("authorization", "Bearer test-key")],
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(chat.status, 200);
    let chat_id = chat
        .header("x-request-id")
        .expect("generated x-request-id response header")
        .to_owned();
    assert_eq!(chat_id.len(), 36);
    let logs = parsed_logs();
    assert!(logs
        .iter()
        .any(|record| { record["msg"] == "incoming request" && record["reqId"] == chat_id }));
    assert!(logs
        .iter()
        .any(|record| { record["msg"] == "request completed" && record["reqId"] == chat_id }));

    // Error-path log (failed authentication) carries the same generated id in
    // both its reqId and requestId fields as the response header and access logs.
    let unauthorized = app
        .post_json(
            "/v1/chat/completions",
            &[("idempotency-key", "unused")],
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(unauthorized.status, 401);
    let unauthorized_id = unauthorized
        .header("x-request-id")
        .expect("generated x-request-id response header")
        .to_owned();
    assert_eq!(unauthorized_id.len(), 36);
    let logs = parsed_logs();
    let rejected = logs
        .iter()
        .find(|record| {
            record["msg"] == "request rejected: authentication failed"
                && record["reqId"] == unauthorized_id
        })
        .expect("failed-auth error log must use the generated request id");
    assert_eq!(rejected["requestId"], unauthorized_id.as_str());
    assert!(logs.iter().any(|record| {
        record["msg"] == "request completed" && record["reqId"] == unauthorized_id
    }));
    app.shutdown().await;
}

#[tokio::test]
async fn read_only_admin_tier_is_enforced_and_mutations_are_audited() {
    let app = TestApp::boot(&[
        ("OPENCODE_API_KEYS", "tenant-key"),
        ("OPENCODE_ADMIN_API_KEYS", "full-admin"),
        ("OPENCODE_ADMIN_READONLY_API_KEYS", "read-admin"),
        ("OPENCODE_LOG_LEVEL", "info"),
    ])
    .await;
    let read = [("authorization", "Bearer read-admin")];
    let full = [("authorization", "Bearer full-admin")];
    assert_eq!(app.get("/admin/status", &read).await.status, 200);
    assert_eq!(
        app.send("POST", "/admin/drain", &read, None).await.status,
        403
    );
    assert_eq!(app.delete("/admin/usage", &read).await.status, 403);
    assert_eq!(
        app.send("POST", "/admin/resume", &full, None).await.status,
        200
    );
    let logs = app.logs.lock().unwrap().clone();
    let audit = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|record| record["msg"] == "admin mutation" && record["route"] == "/admin/resume")
        .unwrap_or_else(|| panic!("successful admin mutation is audited: {logs:?}"));
    assert_eq!(audit["status"], 200);
    assert_eq!(
        audit["actor"],
        opencode_api::config::credential_fingerprint("full-admin")
    );
    assert!(!logs.join("\n").contains("read-admin"));
    assert!(!logs.join("\n").contains("full-admin"));
    app.shutdown().await;
}

#[tokio::test]
async fn admin_usage_reset_for_one_caller_and_model_health_reset_routes() {
    let fp = opencode_api::config::credential_fingerprint("test-key");
    let policy = json!({ fp.clone(): { "tokenBudget": 1 } }).to_string();
    let app = TestApp::boot(&[("OPENCODE_KEY_POLICIES", &policy)]).await;
    let first = app
        .post_json(
            "/v1/chat/completions",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "hi"}]}),
        )
        .await;
    assert_eq!(first.status, 200);
    app.ctx.usage.record(
        opencode_api::usage::UsageLedgerEntry::new(
            opencode_api::usage::LedgerOutcome::Success,
            fp.clone(),
            "openai.chat",
            CHAT_MODEL,
        )
        .with_usage(Usage {
            input_tokens: 1,
            total_tokens: 1,
            ..EMPTY_USAGE
        }),
    );
    let blocked = app
        .post_json(
            "/v1/chat/completions",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "again"}]}),
        )
        .await;
    assert_eq!(blocked.status, 429);
    assert_eq!(blocked.json()["error"]["code"], "key_budget_exceeded");
    let reset = app.delete(&format!("/admin/usage/{fp}"), AUTH).await;
    assert_eq!(reset.status, 200);
    assert_eq!(reset.json()["reset"], true);
    assert_eq!(reset.json()["key"], fp);
    let retry = app
        .post_json(
            "/v1/chat/completions",
            AUTH,
            json!({"model": CHAT_MODEL, "messages": [{"role": "user", "content": "after reset"}]}),
        )
        .await;
    assert_eq!(retry.status, 200);

    let failure = ApiError::unavailable("busy").with_code("overloaded_error");
    assert!(app.ctx.models.record_model_failure(CHAT_MODEL, &failure));
    assert_eq!(
        app.get_auth("/admin/models").await.json()["health"]["entries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let cleared = app
        .send("POST", "/admin/models/health/reset", AUTH, None)
        .await;
    assert_eq!(cleared.status, 200);
    assert_eq!(cleared.json()["reset"], true);
    assert_eq!(cleared.json()["cleared"], 1);
    assert_eq!(
        app.get_auth("/admin/models").await.json()["health"]["entries"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    app.shutdown().await;
}
