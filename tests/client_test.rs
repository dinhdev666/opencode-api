//! Upstream HTTP client behaviour.
//!
//! Ports the oracle coverage from `test/client.test.ts`, the client-facing
//! cases in `test/upstream-proposals.test.ts` (U2/U10) and
//! `test/upstream-catalogue-regressions.test.ts` (U1/U2). The fake upstream is
//! a real loopback HTTP listener, so auth, timeouts, cancellation, bounded
//! reads and metrics all run for real; no live OpenCode server or network is
//! needed.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Router;
use base64::Engine as _;
use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use url::Url;

use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::types::opencode::{
    AssistantPart, Message, MessageOutcome, ModelRef, OpencodeFinish, PromptFileAttachment,
    PromptFileSource, SessionCreateRequest, SessionInfo,
};
use opencode_api::upstream::client::{
    GenerateOptions, GetMessagesOptions, HttpMethod, OpencodeClient, OpencodeClientOptions,
    RequestOptions, CATALOGUE_TIMEOUT_MS,
};
use opencode_api::upstream::process::{
    EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
};
use opencode_api::upstream::tls::{apply_tls, build_client, load_extra_ca_certs};
use opencode_api::CancelToken;

// ------------------------------------------------------------- fake upstream ---

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    fn body_json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body must be JSON")
    }
}

enum ReplyBody {
    Full(Vec<u8>),
    Chunks(Vec<Vec<u8>>),
    /// Send `prefix` as the first chunk, then never finish the body.
    Stall {
        prefix: Vec<u8>,
        dropped: Option<oneshot::Sender<()>>,
    },
}

enum Action {
    /// Accept the request and never write a response head.
    Hang,
    Reply {
        delay: Option<Duration>,
        status: u16,
        headers: Vec<(String, String)>,
        body: ReplyBody,
    },
}

fn json_reply(status: u16, value: Value) -> Action {
    Action::Reply {
        delay: None,
        status,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: ReplyBody::Full(serde_json::to_vec(&value).expect("serialise reply")),
    }
}

fn text_reply(status: u16, body: impl Into<Vec<u8>>) -> Action {
    Action::Reply {
        delay: None,
        status,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: ReplyBody::Full(body.into()),
    }
}

fn empty_reply(status: u16) -> Action {
    Action::Reply {
        delay: None,
        status,
        headers: Vec::new(),
        body: ReplyBody::Full(Vec::new()),
    }
}

fn delayed_reply(delay: Duration, status: u16, value: Value) -> Action {
    Action::Reply {
        delay: Some(delay),
        status,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: ReplyBody::Full(serde_json::to_vec(&value).expect("serialise reply")),
    }
}

fn stalling_reply(status: u16, prefix: &str) -> Action {
    Action::Reply {
        delay: None,
        status,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: ReplyBody::Stall {
            prefix: prefix.as_bytes().to_vec(),
            dropped: None,
        },
    }
}

fn chunked_reply(status: u16, chunks: Vec<&[u8]>) -> Action {
    Action::Reply {
        delay: None,
        status,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: ReplyBody::Chunks(chunks.into_iter().map(<[u8]>::to_vec).collect()),
    }
}

impl Action {
    fn with_header(mut self, name: &str, value: &str) -> Self {
        if let Action::Reply { headers, .. } = &mut self {
            headers.push((name.to_string(), value.to_string()));
        }
        self
    }
}

struct FakeState {
    requests: Mutex<Vec<RecordedRequest>>,
    actions: Mutex<std::collections::VecDeque<Action>>,
}

struct FakeUpstream {
    url: String,
    state: Arc<FakeState>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FakeUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FakeUpstream {
    async fn start(actions: Vec<Action>) -> Self {
        let state = Arc::new(FakeState {
            requests: Mutex::new(Vec::new()),
            actions: Mutex::new(actions.into()),
        });
        let app = Router::new().fallback(handle).with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake upstream");
        let address = listener.local_addr().expect("fake upstream address");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            url: format!("http://{address}"),
            state,
            task,
        }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn request_count(&self) -> usize {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    fn paths(&self) -> Vec<String> {
        self.requests()
            .into_iter()
            .map(|request| request.path)
            .collect()
    }
}

async fn handle(State(state): State<Arc<FakeState>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 32 * 1024 * 1024)
        .await
        .unwrap_or_default()
        .to_vec();
    let headers: HashMap<String, String> = parts
        .headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_ascii_lowercase(), value.to_string()))
        })
        .collect();
    let recorded = RecordedRequest {
        method: parts.method.to_string(),
        path: parts
            .uri
            .path_and_query()
            .map(|path| path.as_str().to_string())
            .unwrap_or_default(),
        headers,
        body,
    };
    state
        .requests
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(recorded);
    let action = state
        .actions
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pop_front()
        .unwrap_or_else(|| json_reply(200, json!({ "data": {} })));
    match action {
        Action::Hang => std::future::pending::<Response>().await,
        Action::Reply {
            delay,
            status,
            headers,
            body,
        } => {
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            let mut builder =
                Response::builder().status(StatusCode::from_u16(status).expect("valid status"));
            for (name, value) in headers {
                builder = builder.header(name, value);
            }
            let body = match body {
                ReplyBody::Full(bytes) => Body::from(bytes),
                ReplyBody::Chunks(chunks) => {
                    let stream = stream::iter(
                        chunks
                            .into_iter()
                            .map(|chunk| Ok::<Bytes, std::io::Error>(Bytes::from(chunk))),
                    );
                    Body::from_stream(stream)
                }
                ReplyBody::Stall { prefix, dropped } => {
                    let guard = dropped;
                    let first =
                        stream::once(
                            async move { Ok::<Bytes, std::io::Error>(Bytes::from(prefix)) },
                        );
                    let pending = stream::pending::<Result<Bytes, std::io::Error>>();
                    let stream = first.chain(pending).map(move |item| {
                        let _ = &guard;
                        item
                    });
                    Body::from_stream(stream)
                }
            };
            builder
                .body(body)
                .unwrap_or_else(|_| Response::new(Body::empty()))
        }
    }
}

fn refused_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind and release port");
    let address = listener.local_addr().expect("released address");
    drop(listener);
    format!("http://{address}")
}

/// A raw one-shot TCP server that reads the request head and then hands the
/// socket to `handler` for the response (or an abrupt close).
async fn raw_exchange_server<F, Fut>(handler: F) -> String
where
    F: FnOnce(tokio::net::TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raw upstream");
    let address = listener.local_addr().expect("raw upstream address");
    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => {
                        buffer.extend_from_slice(&chunk[..read]);
                        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                }
            }
            handler(socket).await;
        }
    });
    format!("http://{address}")
}

// ------------------------------------------------------------------- stubs ---

struct StubUpstream {
    url: Url,
    password: Option<String>,
    generation: u64,
    resolve_delay: Mutex<Option<Duration>>,
    resolve_error: Mutex<Option<ApiError>>,
    stale: Mutex<Vec<String>>,
    reprobe: Mutex<Vec<String>>,
    stale_generations: Mutex<Vec<Option<u64>>>,
    reprobe_generations: Mutex<Vec<Option<u64>>>,
}

impl StubUpstream {
    fn new(url: Url, password: Option<String>) -> Self {
        Self {
            url,
            password,
            generation: 7,
            resolve_delay: Mutex::new(None),
            resolve_error: Mutex::new(None),
            stale: Mutex::new(Vec::new()),
            reprobe: Mutex::new(Vec::new()),
            stale_generations: Mutex::new(Vec::new()),
            reprobe_generations: Mutex::new(Vec::new()),
        }
    }

    fn stale_reasons(&self) -> Vec<String> {
        self.stale
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    fn reprobe_reasons(&self) -> Vec<String> {
        self.reprobe
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}

#[async_trait]
impl UpstreamControl for StubUpstream {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        let delay = *self.resolve_delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if let Some(error) = self
            .resolve_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        {
            return Err(error);
        }
        Ok(UpstreamEndpoint {
            url: self.url.clone(),
            password: self.password.clone(),
            source: EndpointSource::Env,
            binary: None,
            pid: None,
            version: None,
            generation: self.generation,
        })
    }

    fn mark_stale(&self, reason: &str, generation: Option<u64>) {
        self.stale
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(reason.to_string());
        self.stale_generations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(generation);
    }

    fn reprobe(&self, reason: &str, generation: Option<u64>) {
        self.reprobe
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(reason.to_string());
        self.reprobe_generations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(generation);
    }

    fn status(&self) -> UpstreamStatus {
        UpstreamStatus {
            ready: false,
            source: None,
            url: None,
            pid: None,
            binary: None,
            last_error: None,
            last_started_at: None,
            stderr_tail: Vec::new(),
        }
    }
}

struct Fixture {
    client: OpencodeClient,
    upstream: Arc<StubUpstream>,
    metrics: Metrics,
    logs: Arc<Mutex<Vec<String>>>,
    _dir: TempDir,
}

fn base_config(dir: &std::path::Path) -> Config {
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, dir, false, |_| {}).expect("load test config");
    config.data_dir = dir.to_path_buf();
    config.workdir = dir.join("workspace");
    config.upstream_request_timeout_ms = 5_000;
    config.log_level = LogLevel::Debug;
    config
}

fn fixture_for(
    url: &str,
    password: Option<&str>,
    adjust: impl FnOnce(&mut Config),
    options: OpencodeClientOptions,
) -> Fixture {
    let dir = tempfile::tempdir().expect("temp data dir");
    let mut config = base_config(dir.path());
    adjust(&mut config);
    let logs = Arc::new(Mutex::new(Vec::new()));
    let sink = logs.clone();
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    let metrics = create_metrics(false);
    let upstream = Arc::new(StubUpstream::new(
        Url::parse(url).expect("parse upstream url"),
        password.map(str::to_owned),
    ));
    let client =
        OpencodeClient::with_options(config, upstream.clone(), metrics.clone(), logger, options);
    Fixture {
        client,
        upstream,
        metrics,
        logs,
        _dir: dir,
    }
}

fn fixture(url: &str) -> Fixture {
    fixture_for(url, None, |_| {}, OpencodeClientOptions::default())
}

fn fixture_with(url: &str, password: Option<&str>, adjust: impl FnOnce(&mut Config)) -> Fixture {
    fixture_for(url, password, adjust, OpencodeClientOptions::default())
}

fn outcomes(fixture: &Fixture, operation: &str, outcome: &str) -> f64 {
    fixture
        .metrics
        .upstream_requests
        .get(&[("operation", operation), ("outcome", outcome)])
}

fn duration_count(fixture: &Fixture, operation: &str) -> u64 {
    fixture
        .metrics
        .upstream_duration
        .count(&[("operation", operation)])
}

fn usable_model(id: &str) -> Value {
    json!({
        "id": id,
        "modelID": id,
        "providerID": "opencode",
        "capabilities": { "input": ["text"], "output": ["text"] }
    })
}

fn expected_auth(password: &str) -> String {
    let token = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
    format!("Basic {token}")
}

// ---------------------------------------------------------------- methods ---

#[tokio::test]
async fn methods_use_documented_methods_paths_auth_and_bodies() {
    let server = FakeUpstream::start(vec![
        json_reply(200, json!({ "data": [usable_model("m1")] })),
        json_reply(
            200,
            json!({ "data": [{ "id": "opencode", "name": "OpenCode", "activation": "auto", "package": "pkg" }] }),
        ),
        json_reply(
            200,
            json!({ "data": [{ "id": "build", "name": "Build", "mode": "primary", "hidden": false }] }),
        ),
        json_reply(
            200,
            json!({ "data": { "id": "ses_1", "projectID": "p", "time": { "created": 1, "updated": 1 } } }),
        ),
        json_reply(200, json!({ "data": { "id": "ses_1" } })),
        json_reply(
            200,
            json!({ "data": [{ "type": "user", "id": "msg_u", "text": "hi" }] }),
        ),
        json_reply(200, json!({ "data": { "id": "msg_1" } })),
        json_reply(200, json!({ "data": { "id": "msg_2" } })),
        empty_reply(204),
        json_reply(200, json!({ "ok": true })),
        json_reply(200, json!({ "data": { "text": "hello", "cost": 0.5 } })),
        json_reply(200, json!({ "data": [] })),
    ])
    .await;
    let fixture = fixture_with(&server.url, Some("pw"), |_| {});

    let models = fixture.client.list_models().await.expect("list models");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "m1");
    assert_eq!(models[0].name, "m1");
    let providers = fixture
        .client
        .list_providers()
        .await
        .expect("list providers");
    assert_eq!(providers.len(), 1);
    assert_eq!(providers[0].id, "opencode");
    let agents = fixture.client.list_agents().await.expect("list agents");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0].id, "build");

    let payload = SessionCreateRequest {
        agent: Some("build".to_string()),
        model: Some(ModelRef {
            id: "m1".to_string(),
            provider_id: "opencode".to_string(),
            variant: Some("high".to_string()),
        }),
        ..SessionCreateRequest::default()
    };
    let created = fixture
        .client
        .create_session(&payload, None)
        .await
        .expect("create session");
    assert_eq!(created.id, "ses_1");
    let fetched = fixture
        .client
        .get_session("ses_1")
        .await
        .expect("get session");
    assert_eq!(fetched.id, "ses_1");
    let messages = fixture
        .client
        .get_messages("ses_1", GetMessagesOptions::default())
        .await
        .expect("get messages");
    assert_eq!(messages.len(), 1);
    assert!(matches!(messages[0], Message::User(_)));

    let acknowledgement = fixture
        .client
        .prompt("ses_1", "hello", &[], None)
        .await
        .expect("prompt");
    assert_eq!(acknowledgement.id, "msg_1");
    let attachment = PromptFileAttachment {
        uri: "data:image/png;base64,AAAA".to_string(),
        source: Some(PromptFileSource::Inline),
        name: Some("x.png".to_string()),
        description: None,
    };
    let acknowledgement = fixture
        .client
        .prompt("ses_1", "look", &[attachment], None)
        .await
        .expect("prompt with file");
    assert_eq!(acknowledgement.id, "msg_2");

    fixture.client.interrupt("ses_1").await.expect("interrupt");
    fixture
        .client
        .delete_session("ses_1")
        .await
        .expect("delete session");
    let generated = fixture
        .client
        .generate("ses_1", "hi", GenerateOptions::default())
        .await
        .expect("generate");
    assert_eq!(generated.text, "hello");
    assert_eq!(generated.cost, Some(0.5));
    assert!(fixture.client.ping().await);

    let requests = server.requests();
    let summary: Vec<(&str, &str)> = requests
        .iter()
        .map(|request| (request.method.as_str(), request.path.as_str()))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("GET", "/api/model"),
            ("GET", "/api/provider"),
            ("GET", "/api/agent"),
            ("POST", "/api/session"),
            ("GET", "/api/session/ses_1"),
            ("GET", "/api/session/ses_1/message"),
            ("POST", "/api/session/ses_1/prompt"),
            ("POST", "/api/session/ses_1/prompt"),
            ("POST", "/api/session/ses_1/interrupt"),
            ("DELETE", "/api/session/ses_1"),
            ("POST", "/api/session/ses_1/generate"),
            ("GET", "/api/model"),
        ]
    );
    let auth = expected_auth("pw");
    for request in &requests {
        assert_eq!(request.header("authorization"), Some(auth.as_str()));
        assert_eq!(request.header("accept"), Some("application/json"));
        let has_body = !request.body.is_empty();
        if has_body {
            assert_eq!(request.header("content-type"), Some("application/json"));
        } else {
            assert_eq!(request.header("content-type"), None);
        }
    }
    assert_eq!(
        requests[3].body_json(),
        json!({
            "agent": "build",
            "model": { "id": "m1", "providerID": "opencode", "variant": "high" }
        })
    );
    assert_eq!(requests[6].body_json(), json!({ "text": "hello" }));
    assert_eq!(
        requests[7].body_json(),
        json!({
            "text": "look",
            "files": [{ "uri": "data:image/png;base64,AAAA", "source": { "type": "inline" }, "name": "x.png" }]
        })
    );
    assert_eq!(requests[8].body_json(), json!({}));
    assert!(requests[9].body.is_empty());
    assert_eq!(requests[10].body_json(), json!({ "prompt": "hi" }));

    for (operation, count) in [
        ("model.list", 1),
        ("provider.list", 1),
        ("agent.list", 1),
        ("session.create", 1),
        ("session.get", 1),
        ("session.messages", 1),
        ("session.prompt", 2),
        ("session.interrupt", 1),
        ("session.delete", 1),
        ("session.generate", 1),
        ("ping", 1),
    ] {
        assert_eq!(
            outcomes(&fixture, operation, "success"),
            count as f64,
            "{operation}"
        );
        assert_eq!(duration_count(&fixture, operation), count, "{operation}");
    }
    let endpoint = fixture.client.endpoint().await.expect("endpoint");
    assert_eq!(endpoint.generation, 7);
    assert_eq!(fixture.client.config().upstream_request_timeout_ms, 5_000);
    assert_eq!(CATALOGUE_TIMEOUT_MS, 10_000);
}

#[tokio::test]
async fn omits_the_authorization_header_without_a_password() {
    let server = FakeUpstream::start(vec![json_reply(200, json!({ "data": [] }))]).await;
    let fixture = fixture(&server.url);
    fixture.client.list_models().await.expect("list models");
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].header("authorization"), None);
}

#[tokio::test]
async fn encodes_session_ids_and_preserves_a_configured_base_path() {
    let server = FakeUpstream::start(vec![
        json_reply(200, json!({ "data": { "id": "ses_1" } })),
        json_reply(200, json!({ "data": { "id": "ses_1" } })),
    ])
    .await;
    let with_slash = fixture(&format!("{}/base/", server.url));
    with_slash
        .client
        .get_session("ses/1 x")
        .await
        .expect("get session");
    assert_eq!(server.paths()[0], "/base/api/session/ses%2F1%20x");

    let second = fixture(&format!("{}/base", server.url));
    second
        .client
        .get_session("a!b~c*d'e(f)g_h.i-j")
        .await
        .expect("get session");
    assert_eq!(server.paths()[1], "/base/api/session/a!b~c*d'e(f)g_h.i-j");
}

// ---------------------------------------------------------------- timeouts ---

#[tokio::test]
async fn catalogue_calls_use_a_short_timeout_instead_of_the_turn_budget() {
    let server = FakeUpstream::start(vec![
        Action::Hang,
        Action::Hang,
        Action::Hang,
        delayed_reply(
            Duration::from_millis(300),
            200,
            json!({ "data": [usable_model("slow")] }),
        ),
        Action::Hang,
    ])
    .await;
    let fixture = fixture_for(
        &server.url,
        None,
        |config| config.upstream_request_timeout_ms = 60_000,
        OpencodeClientOptions {
            catalogue_timeout_ms: Some(250),
            ..OpencodeClientOptions::default()
        },
    );
    let calls: Vec<(&str, &str)> = vec![
        ("model.list", "list_models"),
        ("provider.list", "list_providers"),
        ("agent.list", "list_agents"),
    ];
    for (operation, label) in calls {
        let started = Instant::now();
        let error = match label {
            "list_models" => fixture.client.list_models().await.expect_err("timeout"),
            "list_providers" => fixture.client.list_providers().await.expect_err("timeout"),
            _ => fixture.client.list_agents().await.expect_err("timeout"),
        };
        assert_eq!(error.status, 504, "{label}");
        assert_eq!(
            error.kind,
            opencode_api::errors::ErrorKind::TimeoutError,
            "{label}"
        );
        assert_eq!(error.code, "upstream_timeout", "{label}");
        assert_eq!(
            error.message,
            format!("OpenCode did not answer within {} ms.", 250),
            "{label}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{label} took {:?}",
            started.elapsed()
        );
        assert_eq!(outcomes(&fixture, operation, "timeout"), 1.0, "{label}");
        assert_eq!(duration_count(&fixture, operation), 1, "{label}");
    }
    assert_eq!(fixture.upstream.reprobe_reasons().len(), 3);
    assert!(fixture.upstream.stale_reasons().is_empty());

    // A catalogue call may outlive the short turn budget; the configured turn
    // budget still applies to raw requests.
    let fixture = fixture_for(
        &server.url,
        None,
        |config| config.upstream_request_timeout_ms = 150,
        OpencodeClientOptions {
            catalogue_timeout_ms: Some(5_000),
            ..OpencodeClientOptions::default()
        },
    );
    let models = fixture
        .client
        .list_models()
        .await
        .expect("catalogue call outlives the turn budget");
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "slow");

    let error = fixture
        .client
        .request::<Value>("/api/model", RequestOptions::default())
        .await
        .expect_err("turn budget timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.code, "upstream_timeout");
    assert_eq!(error.message, "OpenCode did not answer within 150 ms.");
    assert_eq!(outcomes(&fixture, "request", "timeout"), 1.0);
}

#[tokio::test]
async fn per_request_timeout_override_wins_over_the_budget() {
    let server = FakeUpstream::start(vec![Action::Hang, Action::Hang]).await;
    let fixture = fixture(&server.url);
    let started = Instant::now();
    let error = fixture
        .client
        .request::<Value>(
            "/api/model",
            RequestOptions {
                timeout_ms: Some(120),
                ..RequestOptions::default()
            },
        )
        .await
        .expect_err("timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.code, "upstream_timeout");
    assert_eq!(error.message, "OpenCode did not answer within 120 ms.");
    assert!(started.elapsed() < Duration::from_secs(2));

    // An explicit timeout also beats the catalogue default when both are set.
    let error = fixture
        .client
        .request::<Value>(
            "/api/model",
            RequestOptions {
                timeout_ms: Some(100),
                catalogue: true,
                ..RequestOptions::default()
            },
        )
        .await
        .expect_err("timeout");
    assert_eq!(error.message, "OpenCode did not answer within 100 ms.");
}

#[tokio::test]
async fn timeout_reprobes_the_endpoint_and_never_marks_it_stale() {
    let server = FakeUpstream::start(vec![Action::Hang]).await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.upstream_request_timeout_ms = 150
    });
    let error = fixture
        .client
        .request::<Value>("/api/model", RequestOptions::default())
        .await
        .expect_err("timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::TimeoutError);
    assert_eq!(error.code, "upstream_timeout");
    assert_eq!(outcomes(&fixture, "request", "timeout"), 1.0);
    assert_eq!(duration_count(&fixture, "request"), 1);
    assert!(
        fixture
            .metrics
            .upstream_duration
            .sum(&[("operation", "request")])
            > 0.0
    );
    let reprobe = fixture.upstream.reprobe_reasons();
    assert_eq!(reprobe.len(), 1);
    assert!(reprobe[0].contains("timed out"), "{:?}", reprobe[0]);
    assert_eq!(
        *fixture.upstream.reprobe_generations.lock().unwrap(),
        vec![Some(7)]
    );
    assert!(fixture.upstream.stale_reasons().is_empty());

    let logs = fixture.logs.lock().unwrap().clone();
    let line = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "upstream request failed")
        .expect("debug log line");
    assert_eq!(line["level"], 20);
    assert_eq!(line["operation"], "request");
    assert_eq!(line["outcome"], "timeout");
    assert!(line["err"]["message"].is_string());
}

#[tokio::test]
async fn a_body_read_timeout_is_a_timeout_not_a_client_abort() {
    let server = FakeUpstream::start(vec![stalling_reply(
        200,
        "{\"data\":{\"id\":\"ses_partial\"",
    )])
    .await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.upstream_request_timeout_ms = 150
    });
    let token = CancelToken::new();
    let signal = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        signal.cancel();
    });
    let error = fixture
        .client
        .request::<Value>(
            "/api/model",
            RequestOptions {
                signal: Some(token),
                ..RequestOptions::default()
            },
        )
        .await
        .expect_err("timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.code, "upstream_timeout");
    assert_eq!(outcomes(&fixture, "request", "timeout"), 1.0);
    assert_eq!(fixture.upstream.reprobe_reasons().len(), 1);
    assert!(fixture.upstream.stale_reasons().is_empty());
}

// ------------------------------------------------------------ cancellation ---

#[tokio::test]
async fn caller_cancellation_aborts_requests_and_never_marks_stale() {
    let server = FakeUpstream::start(vec![
        Action::Hang,
        Action::Hang,
        Action::Hang,
        Action::Hang,
        stalling_reply(200, "{\"data\":{"),
    ])
    .await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.upstream_request_timeout_ms = 60_000
    });

    let token = CancelToken::new();
    let cancel = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .request::<Value>(
            "/api/model",
            RequestOptions {
                signal: Some(token),
                ..RequestOptions::default()
            },
        )
        .await
        .expect_err("aborted");
    assert_eq!(error.status, 499);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::TimeoutError);
    assert_eq!(error.code, "timeout_error");
    assert_eq!(error.message, "Client closed the request.");
    assert_eq!(outcomes(&fixture, "request", "aborted"), 1.0);
    assert_eq!(duration_count(&fixture, "request"), 1);

    let create_token = CancelToken::new();
    let cancel = create_token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .create_session(&SessionCreateRequest::default(), Some(create_token))
        .await
        .expect_err("create aborted");
    assert_eq!(error.status, 499);

    let prompt_token = CancelToken::new();
    let cancel = prompt_token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .prompt("ses_1", "hello", &[], Some(prompt_token))
        .await
        .expect_err("prompt aborted");
    assert_eq!(error.status, 499);
    assert_eq!(outcomes(&fixture, "session.create", "aborted"), 1.0);
    assert_eq!(outcomes(&fixture, "session.prompt", "aborted"), 1.0);

    // Caller disconnect during the body read is not an upstream failure.
    let body_token = CancelToken::new();
    let cancel = body_token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .request::<Value>(
            "/api/model",
            RequestOptions {
                signal: Some(body_token),
                ..RequestOptions::default()
            },
        )
        .await
        .expect_err("body aborted");
    assert_eq!(error.status, 499);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::TimeoutError);
    assert_eq!(outcomes(&fixture, "request", "aborted"), 2.0);

    assert!(fixture.upstream.stale_reasons().is_empty());
    assert!(fixture.upstream.reprobe_reasons().is_empty());
}

#[tokio::test]
async fn a_pre_cancelled_token_never_issues_the_upstream_call() {
    let server = FakeUpstream::start(vec![json_reply(200, json!({ "data": [] }))]).await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.upstream_request_timeout_ms = 60_000
    });
    let token = CancelToken::new();
    token.cancel();
    let error = fixture
        .client
        .create_session(&SessionCreateRequest::default(), Some(token))
        .await
        .expect_err("aborted");
    assert_eq!(error.status, 499);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::TimeoutError);
    assert_eq!(error.message, "Client closed the request.");
    assert_eq!(server.request_count(), 0);
    assert_eq!(outcomes(&fixture, "session.create", "aborted"), 1.0);
    assert_eq!(duration_count(&fixture, "session.create"), 1);
    assert!(fixture.upstream.stale_reasons().is_empty());
    assert!(fixture.upstream.reprobe_reasons().is_empty());
}

#[tokio::test]
async fn cancellation_while_resolve_is_pending_never_issues_the_upstream_call() {
    let server =
        FakeUpstream::start(vec![json_reply(200, json!({ "data": { "id": "ses_1" } }))]).await;
    let fixture = fixture_with(&server.url, None, |_| {});
    *fixture.upstream.resolve_delay.lock().unwrap() = Some(Duration::from_millis(80));
    let token = CancelToken::new();
    let cancel = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .create_session(&SessionCreateRequest::default(), Some(token))
        .await
        .expect_err("aborted during resolve");
    assert_eq!(error.status, 499);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::TimeoutError);
    assert_eq!(error.message, "Client closed the request.");
    assert_eq!(server.request_count(), 0);
    let values = fixture
        .metrics
        .upstream_requests
        .get(&[("operation", "session.create"), ("outcome", "aborted")]);
    assert_eq!(values, 1.0);
    assert_eq!(duration_count(&fixture, "session.create"), 1);
}

// ---------------------------------------------------- transport & endpoint ---

#[tokio::test]
async fn network_errors_mark_the_endpoint_stale() {
    let fixture = fixture_with(&refused_url(), None, |_| {});
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("refused connection");
    assert_eq!(error.status, 503);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::OverloadedError);
    assert_eq!(error.code, "upstream_unreachable");
    assert_eq!(
        error.message,
        "Could not reach the OpenCode server: fetch failed"
    );
    assert!(!error.message.contains("http://"), "{}", error.message);
    assert!(!error.message.contains("127.0.0.1"), "{}", error.message);
    assert_eq!(outcomes(&fixture, "model.list", "network_error"), 1.0);
    assert_eq!(duration_count(&fixture, "model.list"), 1);
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].starts_with("Upstream request failed: fetch failed: "));
    assert!(
        stale[0].contains("connect") || stale[0].contains("Connect"),
        "missing transport classification: {}",
        stale[0]
    );
    assert!(!stale[0].contains("http://"));
    assert!(!stale[0].contains("127.0.0.1"));
    assert!(fixture.upstream.reprobe_reasons().is_empty());
    assert_eq!(
        *fixture.upstream.stale_generations.lock().unwrap(),
        vec![Some(7)]
    );

    let logs = fixture.logs.lock().unwrap().clone();
    let line = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "upstream request failed")
        .expect("debug log line");
    assert_eq!(line["level"], 20);
    assert_eq!(line["operation"], "model.list");
    assert_eq!(line["outcome"], "network_error");
    let err_message = line["err"]["message"]
        .as_str()
        .expect("debug error message");
    assert!(err_message.starts_with("fetch failed: "), "{err_message}");
    assert!(
        err_message.contains("connect") || err_message.contains("Connect"),
        "missing transport classification: {err_message}"
    );
    assert!(!logs.iter().any(|line| line.contains("Authorization")));
    assert!(!logs.iter().any(|line| line.contains("http://")));
    assert!(!logs.iter().any(|line| line.contains("127.0.0.1")));
}

#[tokio::test]
async fn network_failure_reasons_match_node_messages_without_urls() {
    // Connection closed before any response head: Node reports `fetch failed`.
    let url = raw_exchange_server(|socket| async move {
        drop(socket);
    })
    .await;
    let fixture = self::fixture(&url);
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("closed before headers");
    assert_eq!(
        error.message,
        "Could not reach the OpenCode server: fetch failed"
    );
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].starts_with("Upstream request failed: fetch failed: "));
    assert!(
        stale[0].contains("connection closed before message completed"),
        "missing source chain: {}",
        stale[0]
    );
    assert_eq!(outcomes(&fixture, "model.list", "network_error"), 1.0);
    let logs = fixture.logs.lock().unwrap().clone();
    let line = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "upstream request failed")
        .expect("debug log line");
    let err_message = line["err"]["message"]
        .as_str()
        .expect("debug error message");
    assert!(err_message.starts_with("fetch failed: "), "{err_message}");
    assert!(
        err_message.contains("SendRequest"),
        "missing source chain: {err_message}"
    );
    for line in &logs {
        assert!(!line.contains("http://"), "{line}");
        assert!(!line.contains("127.0.0.1"), "{line}");
    }

    // Truncated body (FIN mid-body): Node reports `terminated`, not `fetch failed`.
    let url = raw_exchange_server(|mut socket| async move {
        let _ = socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"data\":",
            )
            .await;
        let _ = socket.flush().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(socket);
    })
    .await;
    let fixture = self::fixture(&url);
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("truncated body");
    assert_eq!(
        error.message,
        "Could not reach the OpenCode server: terminated"
    );
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].starts_with("Upstream request failed: terminated: "));
    assert_eq!(outcomes(&fixture, "model.list", "network_error"), 1.0);
    let logs = fixture.logs.lock().unwrap().clone();
    let line = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "upstream request failed")
        .expect("debug log line");
    assert!(line["err"]["message"]
        .as_str()
        .is_some_and(|message| message.starts_with("terminated: ")));
    assert!(fixture.upstream.reprobe_reasons().is_empty());

    // Malformed chunked framing after the head: also a body-stream failure.
    let url = raw_exchange_server(|mut socket| async move {
        let _ = socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\nZZ\r\nhello\r\n",
            )
            .await;
        let _ = socket.flush().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    })
    .await;
    let fixture = self::fixture(&url);
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("bad chunk framing");
    assert_eq!(
        error.message,
        "Could not reach the OpenCode server: terminated"
    );
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].starts_with("Upstream request failed: terminated: "));
    assert_eq!(outcomes(&fixture, "model.list", "network_error"), 1.0);
}

#[tokio::test]
async fn transport_diagnostics_keep_causes_without_leaking_credentials_or_urls() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind and release port");
    let address = listener.local_addr().expect("released address");
    drop(listener);
    let url = format!("http://url-user:url-secret@{address}");
    let fixture = fixture_with(&url, Some("upstream-password"), |_| {});
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("refused connection");
    assert_eq!(
        error.message,
        "Could not reach the OpenCode server: fetch failed"
    );
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].starts_with("Upstream request failed: fetch failed: "));
    assert!(
        stale[0].contains("Connect") || stale[0].contains("connect"),
        "missing transport classification: {}",
        stale[0]
    );
    let logs = fixture.logs.lock().unwrap().clone();
    let line = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "upstream request failed")
        .expect("debug log line");
    let err_message = line["err"]["message"]
        .as_str()
        .expect("debug error message");
    assert!(err_message.starts_with("fetch failed: "), "{err_message}");
    for text in std::iter::once(stale[0].as_str()).chain(std::iter::once(err_message)) {
        assert!(!text.contains("http://"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
        assert!(!text.contains("url-user"), "{text}");
        assert!(!text.contains("url-secret"), "{text}");
        assert!(!text.contains("upstream-password"), "{text}");
    }
    for line in &logs {
        assert!(!line.contains("url-secret"), "{line}");
        assert!(!line.contains("upstream-password"), "{line}");
        assert!(!line.contains("127.0.0.1"), "{line}");
    }
}

#[tokio::test]
async fn a_401_marks_the_endpoint_stale_and_maps_to_upstream_unauthorized() {
    let server = FakeUpstream::start(vec![text_reply(401, r#"{"message":"unauthorized"}"#)]).await;
    let fixture = fixture_with(&server.url, Some("wrong"), |_| {});
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("unauthorized");
    assert_eq!(error.status, 503);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::OverloadedError);
    assert_eq!(error.code, "upstream_unauthorized");
    assert_eq!(
        error.message,
        "OpenCode rejected the gateway credentials. Restart the gateway or re-run `opencode serve`."
    );
    assert_eq!(outcomes(&fixture, "model.list", "unauthorized"), 1.0);
    let stale = fixture.upstream.stale_reasons();
    assert_eq!(
        stale,
        vec!["OpenCode rejected the gateway credentials.".to_string()]
    );
    assert!(fixture.upstream.reprobe_reasons().is_empty());
}

#[tokio::test]
async fn a_401_response_body_is_dropped_without_waiting_for_it() {
    // A proxy can send a 401 head and stall the body. Dropping the response must
    // cancel the read so the connection closes promptly.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind raw upstream");
    let address = listener.local_addr().expect("raw upstream address");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            match socket.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    buffer.extend_from_slice(&chunk[..read]);
                    if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
            }
        }
        let response = concat!(
            "HTTP/1.1 401 Unauthorized\r\n",
            "Content-Type: application/json\r\n",
            "Content-Length: 1000\r\n",
            "\r\n",
            "{\"message\":\"unauthorized\""
        );
        let _ = socket.write_all(response.as_bytes()).await;
        let _ = socket.flush().await;
        // Keep reading; the client must close its side without waiting for the
        // remaining bytes of the declared body.
        let mut closed = false;
        tokio::select! {
            result = socket.read(&mut chunk) => {
                closed = matches!(result, Ok(0) | Err(_));
            }
            _ = tokio::time::sleep(Duration::from_millis(1_500)) => {}
        }
        closed
    });
    let fixture = fixture(&format!("http://{address}"));
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("unauthorized");
    assert_eq!(error.code, "upstream_unauthorized");
    let closed = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("401 body cancellation observed in time")
        .expect("server task");
    assert!(
        closed,
        "the 401 response body must be cancelled, not left open"
    );
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let server = FakeUpstream::start(vec![
        json_reply(302, json!({})).with_header("location", "/elsewhere"),
        json_reply(200, json!({ "data": [] })),
    ])
    .await;
    let fixture = fixture(&server.url);
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("redirect must be an error");
    assert_eq!(error.status, 502);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::UpstreamError);
    assert_eq!(error.code, "http_302");
    assert_eq!(
        server.request_count(),
        1,
        "must not follow the Location header"
    );
}

// ---------------------------------------------------------- response shapes ---

#[tokio::test]
async fn oversized_bodies_are_rejected_as_upstream_invalid_json() {
    let large = format!("{{\"data\":\"{}\"}}", "x".repeat(200));
    let chunk_a: &[u8] = b"{\"data\":[";
    let chunk_b: &[u8] =
        b"\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"";
    let server = FakeUpstream::start(vec![
        text_reply(200, large.clone()),
        chunked_reply(200, vec![chunk_a, chunk_b]),
        text_reply(500, large.clone()),
        text_reply(200, format!("{{\"data\":[]}}{}", " ".repeat(53))),
    ])
    .await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.max_upstream_response_bytes = 64
    });

    // Declared Content-Length above the cap.
    let error = fixture.client.list_models().await.expect_err("too large");
    assert_eq!(error.status, 503);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::OverloadedError);
    assert_eq!(error.code, "upstream_invalid_json");
    assert_eq!(error.upstream_status, Some(200));
    assert_eq!(
        error.message,
        "OpenCode returned a response larger than the 64-byte limit."
    );

    // Chunked body crossing the cap without a Content-Length header.
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("too large chunked");
    assert_eq!(error.code, "upstream_invalid_json");
    assert_eq!(error.upstream_status, Some(200));
    assert_eq!(
        error.message,
        "OpenCode returned a response larger than the 64-byte limit."
    );

    // The bounded read happens before the status check, so an oversized error
    // body is an invalid response rather than a mapped upstream failure.
    let error = fixture
        .client
        .request::<Value>("/api/model", RequestOptions::default())
        .await
        .expect_err("oversized error body");
    assert_eq!(error.code, "upstream_invalid_json");
    assert_eq!(error.upstream_status, Some(500));

    // Exactly at the cap is accepted.
    let models = fixture.client.list_models().await.expect("at the limit");
    assert!(models.is_empty());
    assert_eq!(outcomes(&fixture, "model.list", "invalid_json"), 2.0);
    assert_eq!(outcomes(&fixture, "request", "invalid_json"), 1.0);
    assert_eq!(outcomes(&fixture, "model.list", "success"), 1.0);
    assert!(fixture.upstream.stale_reasons().is_empty());
    assert!(fixture.upstream.reprobe_reasons().is_empty());
}

#[tokio::test]
async fn non_object_2xx_bodies_are_upstream_invalid_json() {
    for body in ["", "null", "[]", "\"text\"", "42", "{not json"] {
        let server = FakeUpstream::start(vec![text_reply(200, body), text_reply(200, body)]).await;
        let fixture = fixture(&server.url);
        for error in [
            fixture.client.list_models().await.expect_err("list models"),
            fixture
                .client
                .create_session(&SessionCreateRequest::default(), None)
                .await
                .expect_err("create session"),
        ] {
            assert_eq!(error.status, 503, "body {body:?}");
            assert_eq!(
                error.kind,
                opencode_api::errors::ErrorKind::OverloadedError,
                "body {body:?}"
            );
            assert_eq!(error.code, "upstream_invalid_json", "body {body:?}");
            assert_eq!(error.upstream_status, Some(200), "body {body:?}");
            assert_eq!(
                error.message,
                "OpenCode returned a malformed JSON response."
            );
            assert_eq!(error.upstream_body.as_deref(), Some(body));
        }
        assert_eq!(outcomes(&fixture, "model.list", "invalid_json"), 1.0);
        assert_eq!(outcomes(&fixture, "session.create", "invalid_json"), 1.0);
    }
}

#[tokio::test]
async fn create_and_prompt_require_an_object_data_envelope_with_an_id() {
    for body in [
        "{}",
        "{\"data\":null}",
        "{\"data\":[]}",
        "{\"data\":\"x\"}",
        "{\"data\":123}",
    ] {
        let server = FakeUpstream::start(vec![text_reply(200, body), text_reply(200, body)]).await;
        let fixture = fixture(&server.url);
        let created = fixture
            .client
            .create_session(&SessionCreateRequest::default(), None)
            .await
            .expect_err("create session");
        let prompted = fixture
            .client
            .prompt("ses_1", "hello", &[], None)
            .await
            .expect_err("prompt");
        for error in [created, prompted] {
            assert_eq!(error.status, 503, "body {body}");
            assert_eq!(
                error.kind,
                opencode_api::errors::ErrorKind::OverloadedError,
                "body {body}"
            );
            assert_eq!(error.code, "upstream_invalid_json", "body {body}");
            assert_eq!(
                error.message,
                "OpenCode returned a malformed JSON response."
            );
            assert_eq!(error.upstream_status, None);
        }
        // The request itself succeeded, so the request metrics stay success.
        assert_eq!(outcomes(&fixture, "session.create", "success"), 1.0);
        assert_eq!(outcomes(&fixture, "session.prompt", "success"), 1.0);
    }

    for body in [
        "{\"data\":{}}",
        "{\"data\":{\"id\":\"\"}}",
        "{\"data\":{\"id\":123}}",
    ] {
        let server = FakeUpstream::start(vec![text_reply(200, body), text_reply(200, body)]).await;
        let fixture = fixture(&server.url);
        let created = fixture
            .client
            .create_session(&SessionCreateRequest::default(), None)
            .await
            .expect_err("create session");
        assert_eq!(created.status, 503, "body {body}");
        assert_eq!(created.code, "upstream_invalid_json", "body {body}");
        assert_eq!(
            created.message, "OpenCode returned a session without an id.",
            "body {body}"
        );
        let prompted = fixture
            .client
            .prompt("ses_1", "hello", &[], None)
            .await
            .expect_err("prompt");
        assert_eq!(prompted.status, 503, "body {body}");
        assert_eq!(prompted.code, "upstream_invalid_json", "body {body}");
        assert_eq!(
            prompted.message, "OpenCode returned a prompt acknowledgement without an id.",
            "body {body}"
        );
    }
}

#[tokio::test]
async fn get_session_requires_an_object_data_envelope() {
    for body in ["{}", "{\"data\":null}", "{\"data\":[]}", "{\"data\":\"x\"}"] {
        let server = FakeUpstream::start(vec![text_reply(200, body)]).await;
        let fixture = fixture(&server.url);
        let error = fixture
            .client
            .get_session("x")
            .await
            .expect_err("get session");
        assert_eq!(error.status, 503, "body {body}");
        assert_eq!(error.code, "upstream_invalid_json", "body {body}");
        assert_eq!(
            error.message,
            "OpenCode returned a malformed JSON response."
        );
        assert_eq!(error.upstream_status, None);
    }
    let server =
        FakeUpstream::start(vec![json_reply(200, json!({ "data": { "id": "ses_1" } }))]).await;
    let fixture = fixture(&server.url);
    assert_eq!(
        fixture.client.get_session("x").await.expect("session").id,
        "ses_1"
    );
}

#[tokio::test]
async fn void_operations_accept_empty_or_non_data_success() {
    let server = FakeUpstream::start(vec![
        empty_reply(204),
        empty_reply(205),
        text_reply(200, ""),
        text_reply(200, "{\"ok\":true}"),
        text_reply(200, "{\"data\":null}"),
        empty_reply(204),
        json_reply(200, json!({ "data": { "id": "x" } })),
    ])
    .await;
    let fixture = fixture(&server.url);
    for _ in 0..5 {
        fixture
            .client
            .delete_session("ses_1")
            .await
            .expect("delete accepts the acknowledgement");
    }
    fixture
        .client
        .interrupt("ses_1")
        .await
        .expect("interrupt 204");
    fixture
        .client
        .interrupt("ses_1")
        .await
        .expect("interrupt with a JSON body");
    let requests = server.requests();
    assert_eq!(requests.len(), 7);
    for request in &requests[..5] {
        assert_eq!(request.method, "DELETE");
        assert_eq!(request.path, "/api/session/ses_1");
        assert!(request.body.is_empty());
    }
    for request in &requests[5..] {
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/api/session/ses_1/interrupt");
        assert_eq!(request.body_json(), json!({}));
    }
    assert_eq!(outcomes(&fixture, "session.delete", "success"), 5.0);
    assert_eq!(outcomes(&fixture, "session.interrupt", "success"), 2.0);
}

#[tokio::test]
async fn upstream_error_responses_map_like_the_oracle() {
    let long_body = "x".repeat(4_000);
    let server = FakeUpstream::start(vec![
        text_reply(404, r#"{"message":"missing session"}"#),
        json_reply(
            429,
            json!({ "type": "provider.free-limit", "message": "free limit", "retryAfterMs": 60_000 }),
        ),
        json_reply(
            429,
            json!({ "_tag": "provider.free-limit", "message": "free limit", "retryAfterMs": 60_000 }),
        ),
        text_reply(429, r#"{"message":"slow down"}"#).with_header("retry-after", "2"),
        text_reply(503, r#"{"message":"Model is unavailable"}"#),
        json_reply(503, json!({ "type": "provider.unavailable", "message": "down" })),
        text_reply(400, r#"{"message":"bad input"}"#),
        text_reply(500, long_body),
    ])
    .await;
    let fixture = fixture(&server.url);

    let error = fixture
        .client
        .get_session("ses_missing")
        .await
        .expect_err("404");
    assert_eq!(error.status, 404);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::NotFoundError);
    assert_eq!(error.code, "http_404");
    assert_eq!(error.message, "missing session");
    assert_eq!(error.upstream_status, Some(404));
    assert_eq!(
        error.upstream_body.as_deref(),
        Some("{\"message\":\"missing session\"}")
    );

    let error = fixture
        .client
        .prompt("ses_1", "hello", &[], None)
        .await
        .expect_err("429 type");
    assert_eq!(error.status, 429);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::RateLimitError);
    assert_eq!(error.code, "provider.free-limit");
    assert_eq!(error.message, "free limit");
    assert_eq!(error.retry_after_ms, Some(60_000));

    let error = fixture
        .client
        .prompt("ses_1", "hello", &[], None)
        .await
        .expect_err("429 _tag");
    assert_eq!(error.status, 429);
    assert_eq!(error.code, "provider.free-limit");
    assert_eq!(error.retry_after_ms, Some(60_000));

    let error = fixture.client.list_models().await.expect_err("429 header");
    assert_eq!(error.status, 429);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::RateLimitError);
    assert_eq!(error.code, "http_429");
    assert_eq!(error.message, "slow down");
    assert_eq!(error.retry_after_ms, Some(2_000));

    let error = fixture.client.list_models().await.expect_err("503");
    assert_eq!(error.status, 503);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::OverloadedError);
    assert_eq!(error.code, "http_503");
    assert_eq!(error.message, "Model is unavailable");

    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("503 unavailable");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "provider.unavailable");

    let error = fixture
        .client
        .prompt("ses_1", "hello", &[], None)
        .await
        .expect_err("400");
    assert_eq!(error.status, 400);
    assert_eq!(
        error.kind,
        opencode_api::errors::ErrorKind::InvalidRequestError
    );
    assert_eq!(error.code, "http_400");

    let error = fixture.client.list_models().await.expect_err("500");
    assert_eq!(error.status, 502);
    assert_eq!(error.kind, opencode_api::errors::ErrorKind::UpstreamError);
    assert_eq!(error.code, "http_500");
    let body = error.upstream_body.clone().expect("retained upstream body");
    assert_eq!(body.chars().count(), 500);
    assert!(body.chars().all(|ch| ch == 'x'));

    for (operation, outcome) in [
        ("session.get", "http_404"),
        ("session.prompt", "http_429"),
        ("session.prompt", "http_400"),
        ("model.list", "http_429"),
        ("model.list", "http_503"),
        ("model.list", "http_500"),
    ] {
        let expected = if (operation == "session.prompt" && outcome == "http_429")
            || (operation == "model.list" && outcome == "http_503")
        {
            2.0
        } else {
            1.0
        };
        assert_eq!(
            outcomes(&fixture, operation, outcome),
            expected,
            "{operation} {outcome}"
        );
    }
    assert_eq!(server.request_count(), 8);
}

// -------------------------------------------------------------- catalogues ---

#[tokio::test]
async fn list_models_normalises_entries_like_the_oracle() {
    let data = json!([
        {
            "id": "good",
            "modelID": "good-m",
            "providerID": "opencode",
            "name": "Good Model",
            "canonical": "canon",
            "type": "chat",
            "family": "fam",
            "package": "pkg",
            "compatibility": { "k": 1 },
            "settings": { "a": 1 },
            "headers": { "x": "y", "n": 1 },
            "body": { "b": 2 },
            "capabilities": {
                "tools": true,
                "input": ["text", 5, "image", null],
                "output": ["text", false],
                "temperature": true,
                "freeform": [{ "type": "object" }]
            },
            "variants": [
                { "id": "low" },
                { "id": "high", "settings": { "effort": "high" }, "headers": { "h": "v" }, "body": { "b": 1 } },
                null,
                { "id": "" },
                { "id": 5 },
                "str",
                { "settings": { "no": "id" } }
            ],
            "time": { "released": 1_792_195_200_000_i64 },
            "cost": [
                { "input": 1.5, "output": 2.5, "cache": { "read": 0.1, "write": 0.2 } },
                { "input": "bad" },
                "junk"
            ],
            "status": "active",
            "enabled": true,
            "limit": { "context": 200_000, "output": 8_192, "input": 1_000 }
        },
        {
            "id": "fallback-id",
            "modelID": "m2",
            "providerID": "p",
            "capabilities": { "input": ["text"], "output": ["text"] }
        },
        {
            "id": "id3",
            "modelID": "m3",
            "providerID": "p",
            "name": "",
            "capabilities": { "input": [], "output": [] }
        },
        {
            "id": "kept-name",
            "modelID": "m4",
            "providerID": "p",
            "name": "Kept Name",
            "capabilities": { "input": ["text"], "output": ["text"] }
        },
        {
            "id": "tolerant",
            "modelID": "m5",
            "providerID": "p",
            "name": "Tolerant",
            "capabilities": {
                "tools": "yes",
                "freeform": "nope",
                "input": ["text"],
                "output": ["text"],
                "temperature": "hot"
            },
            "settings": "not-object",
            "headers": { "x": 1 },
            "body": [1, 2],
            "variants": [{ "id": "v", "settings": "bad", "headers": "bad", "body": "bad" }],
            "time": "bad",
            "cost": "bad",
            "limit": { "context": "bad", "output": -5, "input": 1.9 },
            "enabled": 1,
            "status": 7
        },
        { "modelID": "no-id", "providerID": "p", "capabilities": { "input": [], "output": [] } },
        { "id": "", "modelID": "x", "providerID": "p", "capabilities": { "input": [], "output": [] } },
        { "id": "no-modelid", "providerID": "p", "capabilities": { "input": [], "output": [] } },
        { "id": "no-provider", "modelID": "x", "capabilities": { "input": [], "output": [] } },
        { "id": 5, "modelID": "x", "providerID": "p", "capabilities": { "input": [], "output": [] } },
        { "id": "no-caps", "modelID": "x", "providerID": "p" },
        { "id": "no-output", "modelID": "x", "providerID": "p", "capabilities": { "input": ["text"] } },
        { "id": "no-input", "modelID": "x", "providerID": "p", "capabilities": { "output": ["text"] } },
        { "id": "caps-array", "modelID": "x", "providerID": "p", "capabilities": [] },
        { "id": "output-nonarray", "modelID": "x", "providerID": "p", "capabilities": { "input": ["text"], "output": "text" } },
        "not-an-object",
        null,
        42,
        {
            "id": "filtered",
            "modelID": "m",
            "providerID": "p",
            "capabilities": { "input": [1, 2], "output": [true] }
        }
    ]);
    let server = FakeUpstream::start(vec![json_reply(200, json!({ "data": data }))]).await;
    let fixture = fixture(&server.url);
    let models = fixture.client.list_models().await.expect("list models");
    let ids: Vec<&str> = models.iter().map(|model| model.id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            "good",
            "fallback-id",
            "id3",
            "kept-name",
            "tolerant",
            "filtered"
        ]
    );

    let good = &models[0];
    assert_eq!(good.name, "Good Model");
    assert_eq!(good.model_id, "good-m");
    assert_eq!(good.provider_id, "opencode");
    assert_eq!(good.canonical.as_deref(), Some("canon"));
    assert_eq!(good.r#type.as_deref(), Some("chat"));
    assert_eq!(good.family.as_deref(), Some("fam"));
    assert_eq!(good.package.as_deref(), Some("pkg"));
    assert_eq!(good.compatibility, Some(json!({ "k": 1 })));
    assert_eq!(
        good.settings.as_ref().and_then(|map| map.get("a")),
        Some(&json!(1))
    );
    assert_eq!(
        good.headers
            .as_ref()
            .and_then(|map| map.get("x"))
            .map(String::as_str),
        Some("y")
    );
    assert!(!good.headers.as_ref().expect("headers").contains_key("n"));
    assert_eq!(
        good.body.as_ref().and_then(|map| map.get("b")),
        Some(&json!(2))
    );
    assert!(good.capabilities.tools);
    assert_eq!(good.capabilities.input, vec!["text", "image"]);
    assert_eq!(good.capabilities.output, vec!["text"]);
    assert_eq!(good.capabilities.temperature, Some(true));
    assert_eq!(
        good.capabilities.freeform,
        Some(vec![json!({ "type": "object" })])
    );
    let variant_ids: Vec<&str> = good
        .variants
        .iter()
        .map(|variant| variant.id.as_str())
        .collect();
    assert_eq!(variant_ids, vec!["low", "high"]);
    assert_eq!(
        good.variants[1]
            .settings
            .as_ref()
            .and_then(|map| map.get("effort")),
        Some(&json!("high"))
    );
    assert_eq!(
        good.variants[1]
            .headers
            .as_ref()
            .and_then(|map| map.get("h"))
            .map(String::as_str),
        Some("v")
    );
    assert_eq!(
        good.variants[1].body.as_ref().and_then(|map| map.get("b")),
        Some(&json!(1))
    );
    assert_eq!(good.time.released, 1_792_195_200_000);
    assert_eq!(good.cost.len(), 2);
    assert_eq!(good.cost[0].input, Some(1.5));
    assert_eq!(good.cost[0].output, Some(2.5));
    assert_eq!(good.cost[0].cache.and_then(|cache| cache.read), Some(0.1));
    assert_eq!(good.cost[0].cache.and_then(|cache| cache.write), Some(0.2));
    assert_eq!(good.cost[1].input, None);
    assert_eq!(good.limit.context, 200_000);
    assert_eq!(good.limit.output, 8_192);
    assert_eq!(good.limit.input, Some(1_000));
    assert_eq!(good.status, "active");
    assert!(good.enabled);

    let minimal = &models[1];
    assert_eq!(minimal.name, "fallback-id");
    assert!(!minimal.capabilities.tools);
    assert!(minimal.variants.is_empty());
    assert!(minimal.cost.is_empty());
    assert_eq!(minimal.time.released, 0);
    assert_eq!(minimal.limit.context, 0);
    assert_eq!(minimal.status, "");
    assert!(!minimal.enabled);

    assert_eq!(models[2].name, "id3");
    assert_eq!(models[3].name, "Kept Name");

    let tolerant = &models[4];
    assert_eq!(tolerant.name, "Tolerant");
    assert!(!tolerant.capabilities.tools);
    assert_eq!(tolerant.capabilities.freeform, None);
    assert_eq!(tolerant.capabilities.temperature, None);
    assert_eq!(tolerant.settings, None);
    assert!(tolerant.headers.as_ref().expect("headers").is_empty());
    assert_eq!(tolerant.body, None);
    assert_eq!(tolerant.variants.len(), 1);
    assert_eq!(tolerant.variants[0].id, "v");
    assert_eq!(tolerant.variants[0].settings, None);
    assert_eq!(tolerant.variants[0].headers, None);
    assert_eq!(tolerant.variants[0].body, None);
    assert_eq!(tolerant.time.released, 0);
    assert!(tolerant.cost.is_empty());
    assert_eq!(tolerant.limit.context, 0);
    assert_eq!(tolerant.limit.output, 0);
    assert_eq!(tolerant.limit.input, Some(1));
    assert!(tolerant.enabled);
    assert_eq!(tolerant.status, "");

    let filtered = &models[5];
    assert!(filtered.capabilities.input.is_empty());
    assert!(filtered.capabilities.output.is_empty());
}

#[tokio::test]
async fn list_accessors_require_arrays_and_tolerate_malformed_entries() {
    for body in ["{\"data\":{}}", "{\"data\":null}", "{}", "{\"data\":\"x\"}"] {
        let server = FakeUpstream::start(vec![
            text_reply(200, body),
            text_reply(200, body),
            text_reply(200, body),
            text_reply(200, body),
        ])
        .await;
        let fixture = fixture(&server.url);
        assert!(
            fixture
                .client
                .list_models()
                .await
                .expect("models")
                .is_empty(),
            "{body}"
        );
        assert!(
            fixture
                .client
                .list_providers()
                .await
                .expect("providers")
                .is_empty(),
            "{body}"
        );
        assert!(
            fixture
                .client
                .list_agents()
                .await
                .expect("agents")
                .is_empty(),
            "{body}"
        );
        assert!(
            fixture
                .client
                .get_messages("ses_1", GetMessagesOptions::default())
                .await
                .expect("messages")
                .is_empty(),
            "{body}"
        );
    }

    let server = FakeUpstream::start(vec![
        json_reply(
            200,
            json!({ "data": [
                { "id": "p1", "name": "Provider", "activation": "auto", "package": "pkg" },
                { "id": 5 },
                "junk"
            ] }),
        ),
        json_reply(
            200,
            json!({ "data": [
                { "id": "build", "name": "Build", "mode": "primary", "hidden": false },
                { "id": 5 },
                "junk"
            ] }),
        ),
        json_reply(
            200,
            json!({ "data": [
                { "type": "user", "id": "msg_u", "text": "hi" },
                { "type": "assistant", "id": "msg_a", "content": [{ "type": "text", "text": "yo" }], "time": { "created": 1 } },
                { "type": "unknown", "id": "msg_x" },
                "junk"
            ] }),
        ),
    ])
    .await;
    let fixture = fixture(&server.url);
    let providers = fixture.client.list_providers().await.expect("providers");
    assert_eq!(providers.len(), 2);
    assert_eq!(providers[0].id, "p1");
    assert_eq!(providers[1].id, "");
    assert_eq!(providers[1].name, "");
    let agents = fixture.client.list_agents().await.expect("agents");
    assert_eq!(agents.len(), 2);
    assert_eq!(agents[0].id, "build");
    assert_eq!(agents[1].id, "");
    let messages = fixture
        .client
        .get_messages("ses_1", GetMessagesOptions::default())
        .await
        .expect("messages");
    assert_eq!(messages.len(), 2);
    assert!(matches!(messages[0], Message::User(_)));
    assert!(matches!(messages[1], Message::Assistant(_)));
}

#[tokio::test]
async fn providers_and_agents_tolerate_wrong_typed_optional_fields() {
    let server = FakeUpstream::start(vec![
        json_reply(
            200,
            json!({ "data": [
                {
                    "id": "p1",
                    "name": "Provider",
                    "canonical": 123,
                    "integrationID": true,
                    "activation": ["auto"],
                    "package": { "name": "pkg" }
                },
                {
                    "id": 5,
                    "name": null,
                    "canonical": "canon",
                    "integrationID": "int",
                    "activation": "enabled",
                    "package": "p"
                }
            ] }),
        ),
        json_reply(
            200,
            json!({ "data": [
                {
                    "id": "a1",
                    "name": "Agent",
                    "model": "not-an-object",
                    "request": 42,
                    "system": 99,
                    "description": { "x": 1 },
                    "mode": true,
                    "hidden": "yes",
                    "steps": "many",
                    "permissions": "none"
                },
                {
                    "id": "a2",
                    "name": "Two",
                    "mode": "subagent",
                    "hidden": 0,
                    "steps": 3.0,
                    "permissions": [
                        { "action": "*", "resource": "*", "effect": "allow" },
                        { "action": 5, "effect": null },
                        "junk"
                    ],
                    "model": { "id": 5, "providerID": "opencode", "variant": 7 },
                    "request": {
                        "settings": "bad",
                        "headers": { "x": 1, "ok": "v" },
                        "body": [1]
                    }
                }
            ] }),
        ),
    ])
    .await;
    let fixture = fixture(&server.url);
    let providers = fixture.client.list_providers().await.expect("providers");
    assert_eq!(providers.len(), 2);
    assert_eq!(providers[0].id, "p1");
    assert_eq!(providers[0].name, "Provider");
    assert_eq!(providers[0].canonical, None);
    assert_eq!(providers[0].integration_id, None);
    assert_eq!(providers[0].activation, "");
    assert_eq!(providers[0].package, "");
    assert_eq!(providers[1].id, "");
    assert_eq!(providers[1].name, "");
    assert_eq!(providers[1].canonical.as_deref(), Some("canon"));
    assert_eq!(providers[1].integration_id.as_deref(), Some("int"));
    assert_eq!(providers[1].activation, "enabled");
    assert_eq!(providers[1].package, "p");

    let agents = fixture.client.list_agents().await.expect("agents");
    assert_eq!(agents.len(), 2);
    let first = &agents[0];
    assert_eq!(first.id, "a1");
    assert_eq!(first.name, "Agent");
    assert_eq!(first.model, None);
    assert!(first.request.is_none());
    assert_eq!(first.system, None);
    assert_eq!(first.description, None);
    assert_eq!(first.mode, "");
    assert!(first.hidden);
    assert_eq!(first.steps, None);
    assert!(first.permissions.is_none());

    let second = &agents[1];
    assert_eq!(second.id, "a2");
    assert_eq!(second.name, "Two");
    assert_eq!(second.mode, "subagent");
    assert!(!second.hidden);
    assert_eq!(second.steps, Some(3));
    let model = second.model.as_ref().expect("model object kept");
    assert_eq!(model.id, "");
    assert_eq!(model.provider_id, "opencode");
    assert_eq!(model.variant, None);
    let permissions = second.permissions.as_ref().expect("permissions array kept");
    assert_eq!(permissions.len(), 2);
    assert_eq!(permissions[0].action, "*");
    assert_eq!(permissions[0].resource, "*");
    assert_eq!(permissions[0].effect, "allow");
    assert_eq!(permissions[1].action, "");
    assert_eq!(permissions[1].resource, "");
    assert_eq!(permissions[1].effect, "");
    let request = second.request.as_ref().expect("request object kept");
    assert_eq!(request.settings, None);
    assert_eq!(
        request
            .headers
            .as_ref()
            .and_then(|headers| headers.get("ok"))
            .map(String::as_str),
        Some("v")
    );
    assert_eq!(request.headers.as_ref().map(HashMap::len), Some(1));
    assert_eq!(request.body, None);
}

#[tokio::test]
async fn assistant_messages_ignore_unknown_and_malformed_parts() {
    let server = FakeUpstream::start(vec![json_reply(
        200,
        json!({ "data": [
            {
                "type": "assistant",
                "id": "msg_a1",
                "time": { "created": 100, "firstToken": "bad" },
                "agent": 123,
                "model": "bad",
                "content": [
                    { "type": "text", "text": "hello" },
                    { "type": "unknown", "foo": 1 },
                    null,
                    "junk",
                    { "type": "reasoning", "text": 5 },
                    {
                        "type": "tool",
                        "id": "t1",
                        "name": "bash",
                        "executed": "yes",
                        "state": {
                            "status": "done",
                            "input": { "cmd": "ls" },
                            "output": "ok"
                        }
                    },
                    { "type": "text" },
                    { "type": "tool", "id": 7, "name": null }
                ],
                "finish": "stop",
                "cost": 0.25,
                "tokens": {
                    "input": 100,
                    "output": 5,
                    "reasoning": 0,
                    "cache": { "read": 10, "write": 0 }
                },
                "error": {
                    "type": "provider.error",
                    "message": "boom",
                    "status": 500,
                    "retryAfterMs": 1500.5,
                    "response": { "body": "raw" }
                }
            },
            {
                "type": "assistant",
                "id": "msg_a2",
                "content": "not-an-array"
            },
            {
                "type": "user",
                "id": 5,
                "text": 7,
                "time": "bad"
            },
            {
                "type": "idle",
                "id": "msg_i1",
                "outcome": "cancelled",
                "error": "bad",
                "time": []
            },
            { "type": "unknown", "id": "msg_x" },
            "junk"
        ] }),
    )])
    .await;
    let fixture = fixture(&server.url);
    let messages = fixture
        .client
        .get_messages("ses_1", GetMessagesOptions::default())
        .await
        .expect("messages");
    assert_eq!(messages.len(), 4);
    assert!(matches!(messages[0], Message::Assistant(_)));
    assert!(matches!(messages[1], Message::Assistant(_)));
    assert!(matches!(messages[2], Message::User(_)));
    assert!(matches!(messages[3], Message::Idle(_)));

    let Message::Assistant(assistant) = &messages[0] else {
        unreachable!("checked above");
    };
    assert_eq!(assistant.id, "msg_a1");
    assert_eq!(assistant.agent, "");
    assert_eq!(assistant.model.id, "");
    assert_eq!(assistant.model.provider_id, "");
    assert_eq!(assistant.time.created, 100);
    assert_eq!(assistant.time.first_token, None);
    assert_eq!(assistant.finish, Some(OpencodeFinish::Stop));
    assert_eq!(assistant.raw_finish, None);
    assert_eq!(assistant.cost, Some(0.25));
    let tokens = assistant.tokens.expect("usage kept");
    assert_eq!(tokens.input, 100.0);
    assert_eq!(tokens.output, 5.0);
    assert_eq!(tokens.reasoning, 0.0);
    let cache = tokens.cache.expect("cache kept");
    assert_eq!(cache.read, 10.0);
    assert_eq!(cache.write, 0.0);
    let error = assistant.error.as_ref().expect("error kept");
    assert_eq!(error.r#type.as_deref(), Some("provider.error"));
    assert_eq!(error.message.as_deref(), Some("boom"));
    assert_eq!(error.status, Some(500));
    assert_eq!(error.retry_after_ms, Some(1500.5));
    assert_eq!(
        error
            .response
            .as_ref()
            .map(|response| response.body.as_str()),
        Some("raw")
    );

    assert_eq!(assistant.content.len(), 5);
    assert!(matches!(
        &assistant.content[0],
        AssistantPart::Text { text } if text == "hello"
    ));
    assert!(matches!(
        &assistant.content[1],
        AssistantPart::Reasoning { text } if text.is_empty()
    ));
    let AssistantPart::Tool {
        id,
        name,
        executed,
        state,
    } = &assistant.content[2]
    else {
        panic!("third part is the valid tool part");
    };
    assert_eq!(id, "t1");
    assert_eq!(name, "bash");
    assert_eq!(*executed, None);
    let state = state.as_ref().expect("tool state kept");
    assert_eq!(state.status.as_deref(), Some("done"));
    assert_eq!(state.input, Some(json!({ "cmd": "ls" })));
    assert_eq!(state.output, Some(json!("ok")));
    assert_eq!(state.error, None);
    assert!(matches!(
        &assistant.content[3],
        AssistantPart::Text { text } if text.is_empty()
    ));
    let AssistantPart::Tool {
        id,
        name,
        executed,
        state,
    } = &assistant.content[4]
    else {
        panic!("fifth part is the malformed-optional tool part");
    };
    assert_eq!(id, "");
    assert_eq!(name, "");
    assert_eq!(*executed, None);
    assert!(state.is_none());

    let Message::Assistant(second) = &messages[1] else {
        unreachable!("checked above");
    };
    assert_eq!(second.id, "msg_a2");
    assert!(second.content.is_empty());
    let Message::User(user) = &messages[2] else {
        unreachable!("checked above");
    };
    assert_eq!(user.id, "");
    assert_eq!(user.text, "");
    assert_eq!(user.time.created, 0);
    let Message::Idle(idle) = &messages[3] else {
        unreachable!("checked above");
    };
    assert_eq!(idle.id, "msg_i1");
    assert_eq!(idle.outcome, None);
    assert!(idle.error.is_none());
}

#[tokio::test]
async fn sessions_tolerate_wrong_typed_optional_fields() {
    let server = FakeUpstream::start(vec![
        json_reply(
            200,
            json!({ "data": {
                "id": "ses_1",
                "parentID": 5,
                "projectID": 123,
                "agent": false,
                "model": "bad",
                "cost": "free",
                "tokens": {
                    "input": "bad",
                    "output": 5,
                    "reasoning": null,
                    "cache": "bad"
                },
                "outcome": "weird",
                "time": { "created": "bad", "updated": 2, "busy": "x" },
                "title": 7,
                "metadata": { "k": 1 },
                "permissions": "none",
                "location": "bad"
            } }),
        ),
        json_reply(
            200,
            json!({ "data": {
                "id": "ses_2",
                "parentID": "parent",
                "projectID": "proj",
                "agent": "build",
                "model": { "id": 5, "providerID": "opencode", "variant": 7 },
                "cost": 1.5,
                "tokens": {
                    "input": 1,
                    "output": 2,
                    "reasoning": 3,
                    "cache": { "read": 4, "write": 5 }
                },
                "outcome": "succeeded",
                "time": {
                    "created": 10,
                    "updated": 20,
                    "busy": null,
                    "idle": 30,
                    "viewed": 40,
                    "archived": 50
                },
                "title": "T",
                "metadata": [1, 2],
                "permissions": [
                    { "action": "*", "resource": "*", "effect": "allow" },
                    { "action": 5 },
                    "junk"
                ],
                "location": { "directory": 7 }
            } }),
        ),
    ])
    .await;
    let fixture = fixture(&server.url);
    let created = fixture
        .client
        .create_session(&SessionCreateRequest::default(), None)
        .await
        .expect("session create must not 503 on wrong-typed optional fields");
    assert_eq!(created.id, "ses_1");
    assert_eq!(created.parent_id, None);
    assert_eq!(created.project_id, "");
    assert_eq!(created.agent, None);
    assert_eq!(created.model, None);
    assert_eq!(created.cost, 0.0);
    assert_eq!(created.tokens.input, 0.0);
    assert_eq!(created.tokens.output, 5.0);
    assert_eq!(created.tokens.reasoning, 0.0);
    assert_eq!(created.tokens.cache, None);
    assert_eq!(created.outcome, None);
    assert_eq!(created.time.created, 0);
    assert_eq!(created.time.updated, 2);
    assert_eq!(created.time.busy, None);
    assert_eq!(created.title, None);
    assert_eq!(created.metadata, Some(json!({ "k": 1 })));
    assert_eq!(created.permissions, None);
    assert_eq!(created.location.directory, "");
    assert_eq!(outcomes(&fixture, "session.create", "success"), 1.0);
    assert_eq!(outcomes(&fixture, "session.create", "invalid_json"), 0.0);

    let fetched = fixture
        .client
        .get_session("ses_2")
        .await
        .expect("session get must not 503 on wrong-typed optional fields");
    assert_eq!(fetched.id, "ses_2");
    assert_eq!(fetched.parent_id.as_deref(), Some("parent"));
    assert_eq!(fetched.project_id, "proj");
    assert_eq!(fetched.agent.as_deref(), Some("build"));
    let model = fetched.model.as_ref().expect("model object kept");
    assert_eq!(model.id, "");
    assert_eq!(model.provider_id, "opencode");
    assert_eq!(model.variant, None);
    assert_eq!(fetched.cost, 1.5);
    assert_eq!(fetched.tokens.input, 1.0);
    assert_eq!(fetched.tokens.output, 2.0);
    assert_eq!(fetched.tokens.reasoning, 3.0);
    let cache = fetched.tokens.cache.expect("cache kept");
    assert_eq!(cache.read, 4.0);
    assert_eq!(cache.write, 5.0);
    assert_eq!(fetched.outcome, Some(MessageOutcome::Succeeded));
    assert_eq!(fetched.time.created, 10);
    assert_eq!(fetched.time.updated, 20);
    assert_eq!(fetched.time.busy, None);
    assert_eq!(fetched.time.idle, Some(30));
    assert_eq!(fetched.time.viewed, Some(40));
    assert_eq!(fetched.time.archived, Some(50));
    assert_eq!(fetched.title.as_deref(), Some("T"));
    assert_eq!(fetched.metadata, Some(json!([1, 2])));
    let permissions = fetched
        .permissions
        .as_ref()
        .expect("permissions array kept");
    assert_eq!(permissions.len(), 2);
    assert_eq!(permissions[0].effect, "allow");
    assert_eq!(permissions[1].action, "");
    assert_eq!(permissions[1].resource, "");
    assert_eq!(permissions[1].effect, "");
    assert_eq!(fetched.location.directory, "");
    assert_eq!(outcomes(&fixture, "session.get", "success"), 1.0);
    assert_eq!(outcomes(&fixture, "session.get", "invalid_json"), 0.0);
}

#[tokio::test]
async fn raw_requests_record_success_for_any_accepted_json_object() {
    let server = FakeUpstream::start(vec![
        json_reply(200, json!({ "id": "x", "cost": "free", "time": "bad" })),
        json_reply(200, json!({ "weird": true, "extra": [1, 2, 3] })),
        json_reply(200, json!({ "ok": 1 })),
    ])
    .await;
    let fixture = fixture(&server.url);
    let session = fixture
        .client
        .request::<SessionInfo>("/api/session/x", RequestOptions::default())
        .await
        .expect("a typed mismatch must not turn a Node success into an error");
    assert_eq!(session.id, "");
    assert_eq!(session.cost, 0.0);
    let value = fixture
        .client
        .request::<Value>("/api/session/x", RequestOptions::default())
        .await
        .expect("raw value");
    assert_eq!(value, json!({ "weird": true, "extra": [1, 2, 3] }));
    let value = fixture
        .client
        .request_with_operation::<Value>("/api/custom", RequestOptions::default(), "custom.op")
        .await
        .expect("custom operation");
    assert_eq!(value, json!({ "ok": 1 }));
    assert_eq!(outcomes(&fixture, "request", "success"), 2.0);
    assert_eq!(outcomes(&fixture, "request", "invalid_json"), 0.0);
    assert_eq!(outcomes(&fixture, "custom.op", "success"), 1.0);
    assert_eq!(duration_count(&fixture, "request"), 2);
}

#[tokio::test]
async fn generate_tolerates_wrong_typed_data() {
    let server = FakeUpstream::start(vec![json_reply(
        200,
        json!({ "data": { "text": 5, "tokens": "bad", "cost": "free" } }),
    )])
    .await;
    let fixture = fixture(&server.url);
    let generated = fixture
        .client
        .generate("ses_1", "hi", GenerateOptions::default())
        .await
        .expect("generate must not 503 on wrong-typed optional fields");
    assert_eq!(generated.text, "");
    assert_eq!(generated.tokens, None);
    assert_eq!(generated.cost, None);
    assert_eq!(outcomes(&fixture, "session.generate", "success"), 1.0);
    assert_eq!(outcomes(&fixture, "session.generate", "invalid_json"), 0.0);
}

#[tokio::test]
async fn get_messages_forwards_timeout_and_signal_and_generate_handles_missing_data() {
    let server = FakeUpstream::start(vec![
        Action::Hang,
        Action::Hang,
        json_reply(200, json!({ "data": { "text": "generated" } })),
        json_reply(200, json!({})),
        json_reply(200, json!({ "data": [] })),
    ])
    .await;
    let fixture = fixture_with(&server.url, None, |config| {
        config.upstream_request_timeout_ms = 60_000
    });
    let error = fixture
        .client
        .get_messages(
            "ses_1",
            GetMessagesOptions {
                timeout_ms: Some(100),
                signal: None,
            },
        )
        .await
        .expect_err("timeout");
    assert_eq!(error.status, 504);
    assert_eq!(error.message, "OpenCode did not answer within 100 ms.");
    assert_eq!(outcomes(&fixture, "session.messages", "timeout"), 1.0);

    let token = CancelToken::new();
    let cancel = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
    });
    let error = fixture
        .client
        .get_messages(
            "ses_1",
            GetMessagesOptions {
                timeout_ms: None,
                signal: Some(token),
            },
        )
        .await
        .expect_err("aborted");
    assert_eq!(error.status, 499);
    assert_eq!(outcomes(&fixture, "session.messages", "aborted"), 1.0);

    let generated = fixture
        .client
        .generate("ses_1", "hi", GenerateOptions::default())
        .await
        .expect("generate");
    assert_eq!(generated.text, "generated");
    assert_eq!(generated.tokens, None);
    assert_eq!(generated.cost, None);
    let generated = fixture
        .client
        .generate("ses_1", "hi", GenerateOptions::default())
        .await
        .expect("generate without data");
    assert_eq!(generated.text, "");
    assert!(fixture.client.ping().await);
}

#[tokio::test]
async fn ping_reports_false_when_the_upstream_fails() {
    let server = FakeUpstream::start(vec![
        json_reply(200, json!({ "data": [] })),
        text_reply(500, "boom"),
        text_reply(401, "{\"message\":\"unauthorized\"}"),
    ])
    .await;
    let fixture = fixture(&server.url);
    assert!(fixture.client.ping().await);
    assert!(!fixture.client.ping().await);
    assert!(!fixture.client.ping().await);
    assert_eq!(outcomes(&fixture, "ping", "success"), 1.0);
    assert_eq!(outcomes(&fixture, "ping", "http_500"), 1.0);
    assert_eq!(outcomes(&fixture, "ping", "unauthorized"), 1.0);
    assert_eq!(duration_count(&fixture, "ping"), 3);
}

#[tokio::test]
async fn a_resolve_failure_is_returned_before_any_request_metric() {
    let server = FakeUpstream::start(vec![json_reply(200, json!({ "data": [] }))]).await;
    let fixture = fixture(&server.url);
    *fixture.upstream.resolve_error.lock().unwrap() = Some(
        ApiError::unavailable("The upstream start was interrupted.")
            .with_code("upstream_unavailable"),
    );
    let error = fixture
        .client
        .list_models()
        .await
        .expect_err("resolve fails");
    assert_eq!(error.code, "upstream_unavailable");
    assert_eq!(server.request_count(), 0);
    assert_eq!(outcomes(&fixture, "model.list", "success"), 0.0);
    assert_eq!(duration_count(&fixture, "model.list"), 0);
    assert!(fixture.upstream.stale_reasons().is_empty());
    assert!(fixture.upstream.reprobe_reasons().is_empty());
}

// --------------------------------------------------------------------- TLS ---

fn openssl_available() -> bool {
    std::process::Command::new("openssl")
        .arg("version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn run_openssl(args: &[&str]) -> bool {
    std::process::Command::new("openssl")
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

struct TlsFixture {
    _dir: TempDir,
    ca: std::path::PathBuf,
    server_cert: std::path::PathBuf,
    server_key: std::path::PathBuf,
}

fn create_tls_fixture() -> Option<TlsFixture> {
    if !openssl_available() {
        eprintln!("skipping TLS client test: openssl CLI unavailable");
        return None;
    }
    let dir = tempfile::tempdir().ok()?;
    let ca = dir.path().join("ca.pem");
    let ca_key = dir.path().join("ca-key.pem");
    let csr = dir.path().join("server.csr");
    let server_cert = dir.path().join("server.pem");
    let server_key = dir.path().join("server-key.pem");
    let ext = dir.path().join("server.ext");
    std::fs::write(
        &ext,
        "subjectAltName=IP:127.0.0.1,DNS:localhost\n\
         basicConstraints=CA:FALSE\n\
         keyUsage=critical,digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth\n",
    )
    .ok()?;
    let ca_ok = run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        &ca_key.to_string_lossy(),
        "-out",
        &ca.to_string_lossy(),
        "-days",
        "30",
        "-subj",
        "/CN=OpenCode Client Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "subjectKeyIdentifier=hash",
    ]);
    let csr_ok = ca_ok
        && run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            &server_key.to_string_lossy(),
            "-out",
            &csr.to_string_lossy(),
            "-subj",
            "/CN=localhost",
        ]);
    let sign_ok = csr_ok
        && run_openssl(&[
            "x509",
            "-req",
            "-in",
            &csr.to_string_lossy(),
            "-CA",
            &ca.to_string_lossy(),
            "-CAkey",
            &ca_key.to_string_lossy(),
            "-CAcreateserial",
            "-out",
            &server_cert.to_string_lossy(),
            "-days",
            "30",
            "-extfile",
            &ext.to_string_lossy(),
        ]);
    if !sign_ok {
        eprintln!("skipping TLS client test: could not create a test certificate");
        return None;
    }
    Some(TlsFixture {
        _dir: dir,
        ca,
        server_cert,
        server_key,
    })
}

struct OpenSslServer {
    url: String,
    child: tokio::process::Child,
}

impl OpenSslServer {
    async fn start(cert: &std::path::Path, key: &std::path::Path) -> Option<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").ok()?;
        let port = listener.local_addr().ok()?.port();
        drop(listener);
        let mut command = tokio::process::Command::new("openssl");
        command
            .arg("s_server")
            .arg("-accept")
            .arg(format!("127.0.0.1:{port}"))
            .arg("-cert")
            .arg(cert)
            .arg("-key")
            .arg(key)
            .arg("-www")
            .arg("-quiet");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().ok()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let address = format!("127.0.0.1:{port}")
                .parse()
                .expect("valid loopback address");
            if std::net::TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                return None;
            }
            if let Ok(Some(_)) = child.try_wait() {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        Some(Self {
            url: format!("https://127.0.0.1:{port}"),
            child,
        })
    }

    async fn stop(mut self) {
        let _ = self.child.kill().await;
    }
}

#[tokio::test]
async fn trusts_an_extra_ca_bundle_in_addition_to_native_roots() {
    let Some(tls) = create_tls_fixture() else {
        return;
    };
    let certificates = load_extra_ca_certs(&tls.ca).expect("valid test CA bundle loads");
    assert_eq!(certificates.len(), 1);
    let builder = reqwest::Client::builder();
    let builder = apply_tls(builder, Some(&tls.ca)).expect("apply extra CA");
    let (_client, ignored) = build_client(builder).expect("build client with native roots");
    assert!(ignored.is_none());

    let Some(server) = OpenSslServer::start(&tls.server_cert, &tls.server_key).await else {
        return;
    };

    // The test CA is not in the native root store, so the handshake fails.
    let without_extra = fixture_for(&server.url, None, |_| {}, OpencodeClientOptions::default());
    let error = without_extra
        .client
        .list_models()
        .await
        .expect_err("untrusted test CA");
    assert_eq!(error.code, "upstream_unreachable");
    assert_eq!(outcomes(&without_extra, "model.list", "network_error"), 1.0);

    // Merging the PEM bundle as an extra root makes the same endpoint reachable:
    // the request completes the TLS handshake and fails only on the HTML body.
    let with_extra = fixture_for(
        &server.url,
        None,
        |_| {},
        OpencodeClientOptions {
            extra_ca_certs: Some(tls.ca.clone()),
            ..OpencodeClientOptions::default()
        },
    );
    let error = with_extra
        .client
        .list_models()
        .await
        .expect_err("HTML body is not JSON");
    assert_eq!(error.code, "upstream_invalid_json");
    assert_eq!(error.upstream_status, Some(200));
    assert_eq!(outcomes(&with_extra, "model.list", "invalid_json"), 1.0);
    server.stop().await;
}

#[tokio::test]
async fn an_unusable_extra_ca_bundle_warns_and_keeps_native_roots() {
    let server = FakeUpstream::start(vec![json_reply(200, json!({ "data": [] }))]).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let missing = dir.path().join("missing-ca.pem");
    let fixture = fixture_for(
        &server.url,
        None,
        |_| {},
        OpencodeClientOptions {
            extra_ca_certs: Some(missing),
            ..OpencodeClientOptions::default()
        },
    );
    assert!(fixture
        .client
        .list_models()
        .await
        .expect("native roots still work")
        .is_empty());
    let logs = fixture.logs.lock().unwrap().clone();
    let warning = logs
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["msg"] == "ignoring an unusable extra CA certificate bundle")
        .expect("warning line for unusable CA bundle");
    assert_eq!(warning["level"], 40);
    assert!(warning["path"].is_string());
    assert!(warning["err"]["message"].is_string());
}

#[tokio::test]
async fn http_method_enum_maps_to_the_documented_wire_methods() {
    let server = FakeUpstream::start(vec![
        json_reply(200, json!({})),
        json_reply(200, json!({})),
        json_reply(200, json!({})),
        json_reply(200, json!({})),
        json_reply(200, json!({})),
    ])
    .await;
    let fixture = fixture(&server.url);
    for method in [
        HttpMethod::Get,
        HttpMethod::Post,
        HttpMethod::Patch,
        HttpMethod::Put,
        HttpMethod::Delete,
    ] {
        fixture
            .client
            .request::<Value>(
                "/custom",
                RequestOptions {
                    method,
                    body: if method == HttpMethod::Get || method == HttpMethod::Delete {
                        None
                    } else {
                        Some(json!({ "ok": true }))
                    },
                    ..RequestOptions::default()
                },
            )
            .await
            .expect("request succeeds");
    }
    let methods: Vec<String> = server
        .requests()
        .into_iter()
        .map(|request| request.method)
        .collect();
    assert_eq!(methods, vec!["GET", "POST", "PATCH", "PUT", "DELETE"]);
}
