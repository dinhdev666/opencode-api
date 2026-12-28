//! Scriptable fake OpenCode HTTP server for parity tests.
//!
//! The real upstream protocol is documented in `docs/ARCHITECTURE.md` §2. The
//! fake listens on a loopback ephemeral port, requires Basic auth
//! `opencode:<password>`, records every request it receives and answers from a
//! script. Defaults cover the routes the gateway uses during warm-up:
//! `GET /api/model`, `GET /api/provider`, `GET /api/agent` and the global
//! `GET /api/event` stream.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Router;
use base64::Engine as _;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;

use opencode_api::CancelToken;

/// Password shared by the fake upstream when a script does not override it.
pub const DEFAULT_PASSWORD: &str = "fake-upstream-password";

/// Maximum request body the fake buffers. Matches the gateway's default body cap.
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// How a route matches the request path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathMatch {
    Exact(String),
    Prefix(String),
}

impl PathMatch {
    fn matches(&self, path: &str) -> bool {
        match self {
            Self::Exact(expected) => path == expected,
            Self::Prefix(prefix) => path.starts_with(prefix),
        }
    }
}

/// One scripted route and its ordered responses.
///
/// Each request consumes the next response; once the list is exhausted the last
/// response repeats. Sequential responses model upstream restarts and SSE
/// reconnects, where the first connection ends and the next one sees new frames.
#[derive(Clone, Debug)]
pub struct ScriptedRoute {
    method: Option<String>,
    path: PathMatch,
    responses: Vec<ScriptedResponse>,
    /// Answer this route without Basic auth (external media fetches are not
    /// addressed to the OpenCode API and carry no upstream credential).
    public: bool,
}

impl ScriptedRoute {
    /// Match one HTTP method and exact path.
    pub fn exact(method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            method: Some(method.into().to_ascii_uppercase()),
            path: PathMatch::Exact(path.into()),
            responses: Vec::new(),
            public: false,
        }
    }

    /// Match one HTTP method and every path starting with `prefix`.
    pub fn prefix(method: impl Into<String>, prefix: impl Into<String>) -> Self {
        Self {
            method: Some(method.into().to_ascii_uppercase()),
            path: PathMatch::Prefix(prefix.into()),
            responses: Vec::new(),
            public: false,
        }
    }

    /// Match any method on the given path pattern.
    pub fn any_method(path: PathMatch) -> Self {
        Self {
            method: None,
            path,
            responses: Vec::new(),
            public: false,
        }
    }

    /// Append the next response in this route's sequence.
    pub fn respond(mut self, response: ScriptedResponse) -> Self {
        self.responses.push(response);
        self
    }

    /// Answer this route without requiring Basic auth.
    pub fn public(mut self) -> Self {
        self.public = true;
        self
    }
}

/// One scripted upstream response.
#[derive(Clone, Debug)]
pub struct ScriptedResponse {
    /// HTTP status code.
    pub status: u16,
    /// Extra headers; they override the body kind's default headers.
    pub headers: Vec<(String, String)>,
    /// Response payload.
    pub body: ScriptBody,
    /// Delay before the response head is produced.
    pub delay: Option<Duration>,
}

impl ScriptedResponse {
    /// Build a response from an explicit status and body.
    pub fn new(status: u16, body: ScriptBody) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body,
            delay: None,
        }
    }

    /// JSON response with the given status.
    pub fn json(status: u16, body: Value) -> Self {
        Self::new(status, ScriptBody::Json(body))
    }

    /// `200 OK` JSON response.
    pub fn ok(body: Value) -> Self {
        Self::json(200, body)
    }

    /// Plain-text response.
    pub fn text(status: u16, body: impl Into<String>) -> Self {
        Self::new(status, ScriptBody::Text(body.into()))
    }

    /// Response with no body.
    pub fn empty(status: u16) -> Self {
        Self::new(status, ScriptBody::Empty)
    }

    /// Server-sent-events response executing the scripted actions in order.
    pub fn sse(actions: Vec<SseAction>) -> Self {
        Self::new(200, ScriptBody::Sse(actions))
    }

    /// Delay the response head.
    pub fn delayed(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    /// Add or replace a header.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let name = name.into();
        self.headers
            .retain(|(existing, _)| !existing.eq_ignore_ascii_case(&name));
        self.headers.push((name, value.into()));
        self
    }
}

/// The payload shape of one scripted response.
#[derive(Clone, Debug)]
pub enum ScriptBody {
    /// JSON-serialised value with `content-type: application/json`.
    Json(Value),
    /// Plain text with `content-type: text/plain; charset=utf-8`.
    Text(String),
    /// Raw bytes with `content-type: application/octet-stream`.
    Bytes(Vec<u8>),
    /// Empty body.
    Empty,
    /// `text/event-stream` produced by executing the actions.
    Sse(Vec<SseAction>),
    /// Fail the response body immediately, modelling an upstream transport error.
    Close,
    /// Send headers and never finish the body until the fake upstream shuts down.
    Hang,
}

/// One step in a scripted SSE response.
#[derive(Clone, Debug)]
pub enum SseAction {
    /// Emit `data: <json>` followed by a blank line.
    Data(Value),
    /// Emit `event: <event>` and `data: <raw data>`.
    Event { event: String, data: String },
    /// Emit raw bytes exactly as written.
    Raw(String),
    /// Emit a `: <comment>` SSE comment frame.
    Comment(String),
    /// Wait before the next action.
    Delay(Duration),
    /// Keep the stream open with periodic `: heartbeat` comments until shutdown.
    HoldOpen,
    /// Wait until the fake has recorded at least `count` requests whose path
    /// starts with `path_prefix`, then continue. This keeps scripted turn
    /// events ordered after the prompt they answer without relying on sleeps.
    AwaitRequest {
        path_prefix: String,
        count: usize,
        timeout: Duration,
    },
    /// End the SSE stream cleanly (the client reconnects).
    Close,
    /// Abort the SSE stream with a transport error.
    Abort,
}

impl SseAction {
    /// `data: <json>` frame.
    pub fn data(value: Value) -> Self {
        Self::Data(value)
    }

    /// Wait before the next action.
    pub fn delay(duration: Duration) -> Self {
        Self::Delay(duration)
    }
}

/// A complete script for the fake upstream.
#[derive(Clone, Debug)]
pub struct UpstreamScript {
    password: String,
    routes: Vec<ScriptedRoute>,
    fallback: ScriptedResponse,
}

impl UpstreamScript {
    /// A script with no routes: every authenticated request answers `404`.
    pub fn empty() -> Self {
        Self {
            password: DEFAULT_PASSWORD.to_owned(),
            routes: Vec::new(),
            fallback: ScriptedResponse::json(
                404,
                json!({
                    "type": "not_found",
                    "message": "No scripted fake-upstream route matched this request.",
                }),
            ),
        }
    }

    /// Override the Basic-auth password (`opencode:<password>`).
    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = password.into();
        self
    }

    /// Add a route. A route for the same method and path pattern replaces the
    /// earlier one, so default routes can be overridden in place.
    pub fn route(mut self, route: ScriptedRoute) -> Self {
        self.routes
            .retain(|existing| !(existing.method == route.method && existing.path == route.path));
        self.routes.push(route);
        self
    }

    /// Add an exact JSON route.
    pub fn json_route(mut self, method: &str, path: &str, status: u16, body: Value) -> Self {
        let route =
            ScriptedRoute::exact(method, path).respond(ScriptedResponse::json(status, body));
        self.routes
            .retain(|existing| !(existing.method == route.method && existing.path == route.path));
        self.routes.push(route);
        self
    }

    /// Add an exact SSE route.
    pub fn sse_route(mut self, method: &str, path: &str, actions: Vec<SseAction>) -> Self {
        let route = ScriptedRoute::exact(method, path).respond(ScriptedResponse::sse(actions));
        self.routes
            .retain(|existing| !(existing.method == route.method && existing.path == route.path));
        self.routes.push(route);
        self
    }
}

impl Default for UpstreamScript {
    fn default() -> Self {
        let released_ms = 1_700_000_000_000_u64;
        Self::empty()
            .json_route(
                "GET",
                "/api/model",
                200,
                json!({
                    "location": { "directory": "/tmp" },
                    "data": [
                        {
                            "id": "big-pickle",
                            "modelID": "big-pickle",
                            "providerID": "opencode",
                            "name": "Big Pickle",
                            "capabilities": {
                                "tools": true,
                                "input": ["text"],
                                "output": ["text"],
                                "temperature": true,
                            },
                            "variants": [],
                            "time": { "released": released_ms },
                            "cost": [],
                            "status": "active",
                            "enabled": true,
                            "limit": { "context": 200_000, "output": 8192 },
                        },
                        {
                            "id": "deepseek-v4.1-flash-free",
                            "modelID": "deepseek-v4.1-flash-free",
                            "providerID": "opencode",
                            "name": "DeepSeek V4.1 Flash Free",
                            "capabilities": {
                                "tools": true,
                                "input": ["text", "image"],
                                "output": ["text"],
                                "temperature": true,
                            },
                            "variants": [{ "id": "low" }, { "id": "high" }, { "id": "max" }],
                            "time": { "released": released_ms },
                            "cost": [],
                            "status": "active",
                            "enabled": true,
                            "limit": { "context": 200_000, "output": 8192 },
                        },
                    ],
                }),
            )
            .json_route(
                "GET",
                "/api/provider",
                200,
                json!({
                    "data": [{
                        "id": "opencode",
                        "name": "OpenCode",
                        "activation": "enabled",
                        "package": "@opencode/ai/providers/openai-compatible",
                    }],
                }),
            )
            .json_route(
                "GET",
                "/api/agent",
                200,
                json!({
                    "data": [
                        { "id": "build", "name": "Build", "mode": "primary", "hidden": false, "request": {} },
                        { "id": "plan", "name": "Plan", "mode": "primary", "hidden": false, "request": {} },
                    ],
                }),
            )
            .sse_route(
                "GET",
                "/api/event",
                vec![
                    SseAction::data(json!({ "type": "server.connected", "data": {} })),
                    SseAction::HoldOpen,
                ],
            )
    }
}

/// One request received by the fake upstream.
#[derive(Clone, Debug)]
pub struct RecordedRequest {
    /// Monotonic arrival order, starting at zero.
    pub sequence: u64,
    /// Uppercase HTTP method.
    pub method: String,
    /// Request path without the query string.
    pub path: String,
    /// Raw query string, if any.
    pub query: Option<String>,
    /// Request headers keyed by lowercase name; repeated values are comma-joined.
    pub headers: HashMap<String, String>,
    /// Raw request body bytes.
    pub body: Vec<u8>,
    /// Whether the Basic auth header matched `opencode:<password>`.
    pub authorized: bool,
}

impl RecordedRequest {
    /// Look up a header case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Body decoded as UTF-8 with lossy replacement.
    pub fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// Body parsed as JSON, when it is valid JSON.
    pub fn body_json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    /// Path plus query string, when a query was present.
    pub fn path_and_query(&self) -> String {
        match &self.query {
            Some(query) => format!("{}?{query}", self.path),
            None => self.path.clone(),
        }
    }
}

struct RouteRuntime {
    route: ScriptedRoute,
    next_index: AtomicUsize,
}

impl RouteRuntime {
    fn next_response(&self) -> ScriptedResponse {
        if self.route.responses.is_empty() {
            return ScriptedResponse::json(
                500,
                json!({
                    "type": "fake_upstream_misconfigured",
                    "message": "Scripted route has no responses.",
                }),
            );
        }
        let index = self.next_index.fetch_add(1, Ordering::SeqCst);
        let index = index.min(self.route.responses.len() - 1);
        self.route.responses[index].clone()
    }
}

struct Inner {
    password: String,
    routes: Vec<RouteRuntime>,
    fallback: ScriptedResponse,
    requests: Mutex<Vec<RecordedRequest>>,
    request_seq: watch::Sender<u64>,
    next_sequence: AtomicU64,
    shutdown: CancelToken,
}

impl Inner {
    fn record(&self, request: RecordedRequest) {
        self.requests
            .lock()
            .expect("fake upstream request log poisoned")
            .push(request);
        self.request_seq
            .send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    fn next_response(
        &self,
        method: &str,
        path: &str,
        authorized: bool,
    ) -> Option<ScriptedResponse> {
        for route in &self.routes {
            let method_matches = route
                .route
                .method
                .as_deref()
                .is_none_or(|expected| expected.eq_ignore_ascii_case(method));
            if method_matches
                && route.route.path.matches(path)
                && (authorized || route.route.public)
            {
                return Some(route.next_response());
            }
        }
        authorized.then(|| self.fallback.clone())
    }
}

/// A running fake OpenCode HTTP server. Dropping it stops the server.
pub struct FakeUpstream {
    addr: SocketAddr,
    url: String,
    password: String,
    inner: Arc<Inner>,
    shutdown: CancelToken,
    server: tokio::task::JoinHandle<()>,
}

impl FakeUpstream {
    /// Bind `127.0.0.1:0`, install the script and start serving.
    pub async fn start(script: UpstreamScript) -> Self {
        Self::start_on_port(script, 0).await
    }

    /// Bind `127.0.0.1:<port>` (`0` picks an ephemeral port), install the
    /// script and start serving. A fixed port lets a spawned fake CLI announce
    /// this server as its own endpoint.
    pub async fn start_on_port(script: UpstreamScript, port: u16) -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("bind fake upstream to a loopback port");
        let addr = listener
            .local_addr()
            .expect("read fake upstream local address");
        let password = script.password.clone();
        let shutdown = CancelToken::new();
        let (request_seq, _) = watch::channel(0_u64);
        let inner = Arc::new(Inner {
            password: password.clone(),
            routes: script
                .routes
                .into_iter()
                .map(|route| RouteRuntime {
                    route,
                    next_index: AtomicUsize::new(0),
                })
                .collect(),
            fallback: script.fallback,
            requests: Mutex::new(Vec::new()),
            request_seq,
            next_sequence: AtomicU64::new(0),
            shutdown: shutdown.clone(),
        });

        let app = Router::new()
            .fallback(handle_request)
            .with_state(Arc::clone(&inner));
        let serve_shutdown = shutdown.clone();
        let check_shutdown = shutdown.clone();
        let server = tokio::spawn(async move {
            let result = axum::serve(listener, app)
                .with_graceful_shutdown(serve_shutdown.cancelled_owned())
                .await;
            if let Err(error) = result {
                if !check_shutdown.is_cancelled() {
                    eprintln!("fake upstream server error: {error}");
                }
            }
        });

        let url = format!("http://{addr}");
        Self {
            addr,
            url,
            password,
            inner,
            shutdown,
            server,
        }
    }

    /// Base URL, for example `http://127.0.0.1:54321`.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Bound loopback address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Bound loopback port.
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Password accepted for `opencode:<password>` Basic auth.
    pub fn password(&self) -> &str {
        &self.password
    }

    /// Pre-encoded `Authorization` header value for this upstream.
    pub fn basic_authorization(&self) -> String {
        let token =
            base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", self.password));
        format!("Basic {token}")
    }

    /// Snapshot of every request received so far, in arrival order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.inner
            .requests
            .lock()
            .expect("fake upstream request log poisoned")
            .clone()
    }

    /// Snapshot of requests received for one exact path.
    pub fn requests_for_path(&self, path: &str) -> Vec<RecordedRequest> {
        self.requests()
            .into_iter()
            .filter(|request| request.path == path)
            .collect()
    }

    /// Whether an authenticated request matching `method` and `path` arrived.
    pub fn saw_authorized(&self, method: &str, path: &str) -> bool {
        self.requests().into_iter().any(|request| {
            request.authorized
                && request.method.eq_ignore_ascii_case(method)
                && request.path == path
        })
    }

    /// Clear the recorded request log. Scripted response sequences are kept.
    pub fn clear_requests(&self) {
        self.inner
            .requests
            .lock()
            .expect("fake upstream request log poisoned")
            .clear();
    }

    /// Human-readable one-line summary used in assertion diagnostics.
    pub fn request_summary(&self) -> String {
        let requests = self.requests();
        if requests.is_empty() {
            return "(no requests recorded)".to_owned();
        }
        requests
            .iter()
            .map(|request| {
                format!(
                    "{} {} authorized={}",
                    request.method, request.path, request.authorized
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Wait until a request matching `predicate` has been recorded.
    pub async fn wait_for_request_matching<F>(
        &self,
        mut predicate: F,
        timeout: Duration,
    ) -> Option<RecordedRequest>
    where
        F: FnMut(&RecordedRequest) -> bool,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut changes = self.inner.request_seq.subscribe();
        loop {
            if let Some(found) = self
                .requests()
                .into_iter()
                .find(|request| predicate(request))
            {
                return Some(found);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            let remaining = deadline - now;
            tokio::select! {
                changed = changes.changed() => {
                    if changed.is_err() {
                        return None;
                    }
                }
                _ = tokio::time::sleep(remaining) => {}
            }
        }
    }

    /// Wait until a request for one exact path has been recorded.
    pub async fn wait_for_request(&self, path: &str, timeout: Duration) -> Option<RecordedRequest> {
        self.wait_for_request_matching(|request| request.path == path, timeout)
            .await
    }
}

impl Drop for FakeUpstream {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.server.abort();
    }
}

async fn handle_request(State(inner): State<Arc<Inner>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, MAX_BODY_BYTES)
        .await
        .unwrap_or_default();
    let authorized = is_authorized(&parts.headers, &inner.password);
    let sequence = inner.next_sequence.fetch_add(1, Ordering::SeqCst);
    let recorded = RecordedRequest {
        sequence,
        method: parts.method.as_str().to_owned(),
        path: parts.uri.path().to_owned(),
        query: parts.uri.query().map(str::to_owned),
        headers: collect_headers(&parts.headers),
        body: body.to_vec(),
        authorized,
    };
    inner.record(recorded);

    let scripted = match inner.next_response(parts.method.as_str(), parts.uri.path(), authorized) {
        Some(scripted) => scripted,
        None => ScriptedResponse::json(
            401,
            json!({ "type": "unauthorized", "message": "Unauthorized" }),
        )
        .header("www-authenticate", "Basic realm=\"opencode\""),
    };
    build_response(&scripted, &inner).await
}

fn is_authorized(headers: &HeaderMap, password: &str) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("basic") {
        return false;
    }
    let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(token.trim()) else {
        return false;
    };
    decoded == format!("opencode:{password}").as_bytes()
}

fn collect_headers(headers: &HeaderMap) -> HashMap<String, String> {
    let mut collected = HashMap::new();
    for (name, value) in headers {
        let value = value.to_str().unwrap_or("<non-utf8>").to_owned();
        collected
            .entry(name.as_str().to_owned())
            .and_modify(|existing: &mut String| {
                existing.push_str(", ");
                existing.push_str(&value);
            })
            .or_insert(value);
    }
    collected
}

async fn build_response(scripted: &ScriptedResponse, inner: &Arc<Inner>) -> Response {
    let shutdown = &inner.shutdown;
    if let Some(delay) = scripted.delay {
        tokio::time::sleep(delay).await;
    }
    let status = StatusCode::from_u16(scripted.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let (body, defaults): (Body, &[(&str, &str)]) = match &scripted.body {
        ScriptBody::Json(value) => (
            Body::from(serde_json::to_vec(value).expect("serialize scripted JSON")),
            &[("content-type", "application/json")],
        ),
        ScriptBody::Text(text) => (
            Body::from(text.clone().into_bytes()),
            &[("content-type", "text/plain; charset=utf-8")],
        ),
        ScriptBody::Bytes(bytes) => (
            Body::from(bytes.clone()),
            &[("content-type", "application/octet-stream")],
        ),
        ScriptBody::Empty => (Body::empty(), &[]),
        ScriptBody::Sse(actions) => (
            sse_body(actions.clone(), shutdown.clone(), Arc::clone(inner)),
            &[
                ("content-type", "text/event-stream"),
                ("cache-control", "no-cache"),
            ],
        ),
        ScriptBody::Close => (close_body(), &[]),
        ScriptBody::Hang => (hang_body(shutdown.clone()), &[]),
    };

    let mut headers = HeaderMap::new();
    for (name, value) in defaults {
        headers.insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    }
    for (name, value) in &scripted.headers {
        let name = HeaderName::from_bytes(name.as_bytes()).expect("valid scripted header name");
        let value = HeaderValue::from_str(value).expect("valid scripted header value");
        headers.insert(name, value);
    }
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn close_body() -> Body {
    let stream = async_stream::stream! {
        yield Err::<Bytes, std::io::Error>(std::io::Error::new(
            std::io::ErrorKind::ConnectionAborted,
            "scripted upstream connection close",
        ));
    };
    Body::from_stream(stream)
}

fn hang_body(shutdown: CancelToken) -> Body {
    let stream = async_stream::stream! {
        shutdown.cancelled().await;
        yield Ok::<Bytes, std::io::Error>(Bytes::new());
    };
    Body::from_stream(stream)
}

fn sse_body(actions: Vec<SseAction>, shutdown: CancelToken, inner: Arc<Inner>) -> Body {
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(64);
    tokio::spawn(async move {
        for action in actions {
            match action {
                SseAction::Data(value) => {
                    let line = format!(
                        "data: {}\n\n",
                        serde_json::to_string(&value).expect("serialize scripted SSE data")
                    );
                    if tx.send(Ok(Bytes::from(line.into_bytes()))).await.is_err() {
                        return;
                    }
                }
                SseAction::Event { event, data } => {
                    let frame = format!("event: {event}\ndata: {data}\n\n");
                    if tx.send(Ok(Bytes::from(frame.into_bytes()))).await.is_err() {
                        return;
                    }
                }
                SseAction::Raw(text) => {
                    if tx.send(Ok(Bytes::from(text.into_bytes()))).await.is_err() {
                        return;
                    }
                }
                SseAction::Comment(text) => {
                    let frame = format!(": {text}\n\n");
                    if tx.send(Ok(Bytes::from(frame.into_bytes()))).await.is_err() {
                        return;
                    }
                }
                SseAction::Delay(duration) => {
                    tokio::select! {
                        _ = tokio::time::sleep(duration) => {}
                        _ = shutdown.cancelled() => return,
                        _ = tx.closed() => return,
                    }
                }
                SseAction::HoldOpen => {
                    let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
                    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    heartbeat.tick().await;
                    loop {
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            _ = tx.closed() => return,
                            _ = heartbeat.tick() => {
                                if tx
                                    .send(Ok(Bytes::from_static(b": heartbeat\n\n")))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                }
                SseAction::AwaitRequest {
                    path_prefix,
                    count,
                    timeout,
                } => {
                    let deadline = tokio::time::Instant::now() + timeout;
                    loop {
                        let seen = inner
                            .requests
                            .lock()
                            .expect("fake upstream request log poisoned")
                            .iter()
                            .filter(|request| request.path.starts_with(&path_prefix))
                            .count();
                        if seen >= count {
                            break;
                        }
                        let now = tokio::time::Instant::now();
                        if now >= deadline {
                            return;
                        }
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                            _ = shutdown.cancelled() => return,
                            _ = tx.closed() => return,
                        }
                    }
                }
                SseAction::Close => {
                    return;
                }
                SseAction::Abort => {
                    let _ = tx
                        .send(Err(std::io::Error::new(
                            std::io::ErrorKind::ConnectionAborted,
                            "scripted SSE abort",
                        )))
                        .await;
                    return;
                }
            }
        }
    });
    Body::from_stream(ReceiverStream::new(rx))
}
