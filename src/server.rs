//! Gateway server assembly: router, ordered middleware pipeline, axum/hyper
//! serving with per-connection shutdown control.
//!
//! Port of `src/server.ts` plus the serving half of `src/index.ts`. The Node
//! Fastify hooks map to one ordered middleware function; every response —
//! adapters' JSON/SSE, operational routes and middleware rejections — passes
//! through the same request-id, CORS, quota and metrics accounting.

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use futures_util::{Stream, StreamExt};
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tower::Service;

use crate::adapter::anthropic::{
    register_anthropic_count_token_routes, register_anthropic_message_routes,
};
use crate::adapter::common::http::header_value;
use crate::adapter::openai::{
    register_openai_chat_routes, register_openai_completion_routes,
    register_openai_embedding_routes, register_openai_input_token_routes,
    register_openai_model_routes, register_openai_responses_routes,
};
use crate::auth::{classify_path, require_api_key};
use crate::context::{AppContext, RequestId};
use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::http::disconnect::{ConnectionLifecycle, DisconnectEvents};
use crate::http::idempotency::{
    IdempotencyCapture, IdempotencyDecision, IdempotencyHeaders, IdempotencyStore,
};
use crate::http::rate_limit::{
    charge_failed_auth, create_rate_limiters, require_rate_limit, was_auth_rate_limited,
    KeyPolicyLease, KeyPolicyTracker, RateLimiters,
};
use crate::http::timeout::{ConnectionControl, ConnectionGuard, RequestTimeoutState};
use crate::http::{
    apply_cors_headers, resolve_client_ip, resolve_request_id, AppErrorRenderer,
    ErrorRenderContext, FrameworkError, HttpMetricsRecorder, UNMATCHED_ROUTE,
};
use crate::logger::{LogFields, Logger, RequestLog};
use crate::routes::admin::{register_admin_routes, AdminState};
use crate::routes::health::register_health_routes;
use crate::routes::metrics::register_metrics_routes;
use crate::routes::{json_response, log_request_error, rendered_response};
use crate::version::{SERVICE_NAME, VERSION};
use crate::CancelToken;

/// Active request lifecycles attached to one HTTP connection.
///
/// The connection's socket wrapper notifies these lifecycles when the peer
/// closes, so a buffered completion (which has no response body yet) can cancel
/// its upstream turn even while hyper still owns the request future.
pub(crate) struct ConnectionState {
    transport_closed: AtomicBool,
    lifecycles: Mutex<HashMap<u64, ConnectionLifecycle>>,
    active_lifecycle: Mutex<Option<ConnectionLifecycle>>,
    active_metrics: Mutex<Option<Arc<MetricsGuard>>>,
    next_id: AtomicU64,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            transport_closed: AtomicBool::new(false),
            lifecycles: Mutex::new(HashMap::new()),
            active_lifecycle: Mutex::new(None),
            active_metrics: Mutex::new(None),
            next_id: AtomicU64::new(1),
        }
    }

    fn register(&self, lifecycle: &ConnectionLifecycle) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let mut map = self
            .lifecycles
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        map.insert(id, lifecycle.clone());
        let closed = self.transport_closed.load(Ordering::SeqCst);
        drop(map);
        if closed {
            lifecycle.emit_transport_close();
        }
        id
    }

    fn set_active_lifecycle(&self, lifecycle: &ConnectionLifecycle) {
        *self
            .active_lifecycle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(lifecycle.clone());
    }

    fn mark_response_headers_sent(&self) {
        let lifecycle = self
            .active_lifecycle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        if let Some(lifecycle) = lifecycle {
            lifecycle.mark_headers_sent();
        }
        let metrics = self
            .active_metrics
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        if let Some(metrics) = metrics {
            metrics.on_headers_sent();
        }
    }

    fn set_active_metrics(&self, metrics: &Arc<MetricsGuard>) {
        *self
            .active_metrics
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::clone(metrics));
    }

    fn remove(&self, id: u64) {
        self.lifecycles
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&id);
    }

    fn notify_transport_closed(&self) {
        self.transport_closed.store(true, Ordering::SeqCst);
        let lifecycles: Vec<ConnectionLifecycle> = {
            let mut map = self
                .lifecycles
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            map.drain().map(|(_, lifecycle)| lifecycle).collect()
        };
        for lifecycle in lifecycles {
            lifecycle.emit_transport_close();
        }
        let metrics = self
            .active_metrics
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        if let Some(metrics) = metrics {
            metrics.finalize(true);
        }
    }
}

/// Per-connection context installed by [`serve`] before the request reaches the
/// router. Absent when a test calls the router directly; the middleware then
/// treats the peer as loopback and never destroys a socket.
#[derive(Clone)]
pub struct ConnectionContext {
    /// Cancels the whole HTTP connection task (force-close / body deadline).
    pub token: CancelToken,
    /// Immediate TCP peer address.
    pub peer: SocketAddr,
    /// Peer-close detection shared by every request on this connection.
    state: Arc<ConnectionState>,
}

impl Default for ConnectionContext {
    fn default() -> Self {
        Self {
            token: CancelToken::new(),
            peer: SocketAddr::from(([127, 0, 0, 1], 0)),
            state: Arc::new(ConnectionState::new()),
        }
    }
}

/// Fastify's default `clientError` responses (Node's `clientErrorHandler`).
/// The gateway never emits 408/431 itself, so these are only written by the
/// transport layer for parser/header-limit/timeout failures.
const HEADER_TIMEOUT_RESPONSE: &[u8] = b"HTTP/1.1 408 Request Timeout\r\nContent-Length: 71\r\nContent-Type: application/json\r\n\r\n{\"error\":\"Request Timeout\",\"message\":\"Client Timeout\",\"statusCode\":408}";
const HEADER_OVERFLOW_RESPONSE: &[u8] = b"HTTP/1.1 431 Request Header Fields Too Large\r\nContent-Length: 114\r\nContent-Type: application/json\r\n\r\n{\"error\":\"Request Header Fields Too Large\",\"message\":\"Exceeded maximum allowed HTTP header size\",\"statusCode\":431}";

/// Idle keep-alive tracking for one connection.
///
/// A request is active from the moment hyper hands it to the service until its
/// response body is complete/dropped. Only after the last active response does
/// the connection become idle; the first byte of the next request cancels the
/// idle timer and hands the connection back to hyper's header-read timeout.
struct ConnectionIdle {
    state: Mutex<IdleState>,
    notify: Notify,
}

#[derive(Default)]
struct IdleState {
    active: usize,
    idle_since: Option<Instant>,
    pending_finish: usize,
}

impl ConnectionIdle {
    fn new() -> Self {
        Self {
            state: Mutex::new(IdleState::default()),
            notify: Notify::new(),
        }
    }

    fn request_started(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.active = state.active.saturating_add(1);
        state.idle_since = None;
        drop(state);
        self.notify.notify_waiters();
    }

    fn body_complete(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.pending_finish = state.pending_finish.saturating_add(1);
    }

    fn flush_completed(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if state.pending_finish == 0 {
            return;
        }
        let finished = state.pending_finish;
        state.pending_finish = 0;
        state.active = state.active.saturating_sub(finished);
        if state.active == 0 {
            state.idle_since = Some(Instant::now());
        }
        drop(state);
        self.notify.notify_waiters();
    }

    fn bytes_arrived(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if state.active == 0 && state.idle_since.take().is_some() {
            drop(state);
            self.notify.notify_waiters();
        }
    }

    fn idle_deadline(&self, timeout: Duration) -> Option<Instant> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        (state.active == 0)
            .then_some(state.idle_since)
            .flatten()
            .map(|since| since + timeout)
    }

    fn expired(&self, timeout: Duration, now: Instant) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.active == 0
            && state
                .idle_since
                .is_some_and(|since| now.duration_since(since) >= timeout)
    }
}

async fn wait_idle_expired(idle: Arc<ConnectionIdle>, timeout: Duration) {
    loop {
        let notified = idle.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match idle.idle_deadline(timeout) {
            Some(deadline) => {
                tokio::select! {
                    _ = notified => continue,
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                        if idle.expired(timeout, Instant::now()) {
                            return;
                        }
                    }
                }
            }
            None => notified.await,
        }
    }
}

/// Response-body wrapper that records when hyper has consumed the complete
/// body (or dropped it). The connection becomes idle only after the socket
/// write buffer has also been flushed, so a slow client draining a large
/// buffered response is never cut off by the keep-alive idle timer.
struct IdleBody {
    inner: Body,
    idle: Arc<ConnectionIdle>,
    expected_len: Option<u64>,
    written: u64,
    finished: bool,
}

impl IdleBody {
    fn complete(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.idle.body_complete();
    }
}

impl HttpBody for IdleBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.written = this.written.saturating_add(data.len() as u64);
                    if this.expected_len == Some(this.written) {
                        this.complete();
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.complete();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.complete();
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for IdleBody {
    fn drop(&mut self) {
        self.complete();
    }
}

/// TCP stream wrapper that reports peer EOF/errors to the connection's active
/// request lifecycles while hyper is still driving the request.
struct ObservedStream {
    reader: OwnedReadHalf,
    writer: Arc<Mutex<OwnedWriteHalf>>,
    state: Arc<ConnectionState>,
    idle: Arc<ConnectionIdle>,
    replace_431: bool,
    inject_remaining: usize,
    inject_credit: usize,
}

impl ObservedStream {
    fn write_to_peer(
        &mut self,
        cx: &mut TaskContext<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let mut guard = self
            .writer
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let result = Pin::new(&mut *guard).poll_write(cx, bytes);
        if matches!(result, Poll::Ready(Err(_))) {
            self.state.notify_transport_closed();
        }
        result
    }
}

impl AsyncRead for ObservedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.reader).poll_read(cx, buf);
        match &result {
            Poll::Ready(Ok(())) if buf.filled().len() > before => {
                self.idle.bytes_arrived();
            }
            Poll::Ready(Ok(())) if buf.filled().len() == before => {
                self.state.notify_transport_closed();
            }
            Poll::Ready(Err(_)) => {
                self.state.notify_transport_closed();
            }
            _ => {}
        }
        result
    }
}

impl AsyncWrite for ObservedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if !this.replace_431 && buf.starts_with(b"HTTP/1.1 431 Request Header Fields Too Large\r\n")
        {
            // hyper answers header-size/header-count parse errors itself with
            // a bare empty 431. Node's Fastify clientError handler sends this
            // JSON envelope instead, so substitute it at the transport edge.
            this.replace_431 = true;
            this.inject_remaining = HEADER_OVERFLOW_RESPONSE.len();
            this.inject_credit = buf.len();
        }
        if this.replace_431 {
            let mut written_total = HEADER_OVERFLOW_RESPONSE.len() - this.inject_remaining;
            while this.inject_remaining > 0 {
                match this.write_to_peer(cx, &HEADER_OVERFLOW_RESPONSE[written_total..]) {
                    Poll::Ready(Ok(0)) => {
                        this.inject_remaining = 0;
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::WriteZero,
                            "failed to write header-overflow response",
                        )));
                    }
                    Poll::Ready(Ok(written)) => {
                        written_total += written;
                        this.inject_remaining -= written;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => return Poll::Pending,
                }
            }
            if this.inject_credit > 0 {
                return Poll::Ready(Ok(std::mem::take(&mut this.inject_credit)));
            }
            return Poll::Ready(Ok(buf.len()));
        }
        let result = this.write_to_peer(cx, buf);
        if matches!(&result, Poll::Ready(Ok(written)) if *written > 0) && buf.starts_with(b"HTTP/")
        {
            this.state.mark_response_headers_sent();
        }
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let result = {
            let mut guard = this
                .writer
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            Pin::new(&mut *guard).poll_flush(cx)
        };
        if matches!(result, Poll::Ready(Err(_))) {
            this.state.notify_transport_closed();
        } else if matches!(result, Poll::Ready(Ok(()))) {
            this.idle.flush_completed();
        }
        result
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        let mut guard = self
            .writer
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        Pin::new(&mut *guard).poll_shutdown(cx)
    }
}

/// Shared route/middleware state built once per `build_server()`.
struct ServerRuntime {
    ctx: Arc<AppContext>,
    renderer: AppErrorRenderer,
    idempotency: IdempotencyStore,
    limiters: RateLimiters,
    key_policies: KeyPolicyTracker,
    admin: Arc<AdminState>,
}

/// Build the complete gateway router.
///
/// The middleware layer is applied after all routes and the state are attached;
/// it enforces the same order as the Fastify hooks in `src/server.ts`.
pub fn build_server(ctx: Arc<AppContext>) -> Router {
    let renderer = AppErrorRenderer::from_config(&ctx.config);
    let record_rejection = {
        let metrics = ctx.metrics.clone();
        Some(
            Arc::new(move |scope: crate::http::rate_limit::RateLimitScope| {
                metrics
                    .rate_limit_rejections
                    .inc(&[("scope", scope.as_str())], 1.0);
            }) as crate::http::rate_limit::RateLimitObserver,
        )
    };
    let runtime = Arc::new(ServerRuntime {
        idempotency: IdempotencyStore::from_config(&ctx.config, ctx.log.clone()),
        limiters: create_rate_limiters(&ctx.config, record_rejection),
        key_policies: KeyPolicyTracker::new(),
        admin: Arc::new(AdminState::new()),
        renderer,
        ctx: ctx.clone(),
    });

    let router = Router::new();
    let router = register_health_routes(router);
    let router = register_metrics_routes(router);
    let router = register_admin_routes(router);
    let router = register_openai_model_routes(router);
    let router = register_openai_chat_routes(router);
    let router = register_openai_responses_routes(router);
    let router = register_openai_input_token_routes(router);
    let router = register_openai_completion_routes(router);
    let router = register_openai_embedding_routes(router);
    let router = register_anthropic_message_routes(router);
    let router = register_anthropic_count_token_routes(router);
    let router = router.route("/", get(root_handler));

    // Apply the pipeline outside the routing router so the request target can be
    // decoded and classified before axum's matcher selects a handler (Fastify
    // matches on the percent-decoded path and populates `routeOptions.url` before
    // any `onRequest` hook runs).
    let inner = router.with_state(ctx);
    Router::new()
        .fallback_service(inner)
        .layer(middleware::from_fn_with_state(runtime.clone(), pipeline))
        .layer(middleware::from_fn_with_state(runtime, access_log))
}

/// Fastify-style access logging: one `incoming request` line before any hook
/// and one `request completed` line when the response body finishes. The
/// request serializer drops query strings and headers; fields mirror the Node
/// oracle (`reqId`, `req`, `res.statusCode`, `responseTime`).
async fn access_log(
    axum::extract::State(runtime): axum::extract::State<Arc<ServerRuntime>>,
    mut request: Request,
    next: Next,
) -> Response {
    let ctx = runtime.ctx.clone();
    let method = request.method().as_str().to_string();
    let raw_path = request.uri().path().to_string();
    let headers = request.headers().clone();
    // Resolve the request id exactly once (Node's Fastify `genReqId` runs once
    // per request): access logs, response headers, completion/error logs and
    // idempotency all use this same value.
    let request_id = resolve_request_id(&headers);
    request
        .extensions_mut()
        .insert(RequestId(request_id.clone()));
    let connection_peer = request
        .extensions()
        .get::<ConnectionContext>()
        .map(|context| context.peer)
        .or_else(|| {
            request
                .extensions()
                .get::<axum::extract::ConnectInfo<SocketAddr>>()
                .map(|info| info.0)
        })
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
    let peer_ip = connection_peer.ip().to_string();
    let client_ip = resolve_client_ip(&ctx.config.trust_proxy, &peer_ip, &headers);
    let mut request_log = RequestLog::new(method, raw_path)
        .host_opt(header_value(&headers, "host"))
        .remote_address(client_ip)
        .remote_port(connection_peer.port());
    if let Some(version) = header_value(&headers, "accept-version") {
        request_log = request_log.version(version);
    }
    let started = Instant::now();
    ctx.log.info(
        LogFields::new()
            .string("reqId", request_id.clone())
            .req(request_log),
        "incoming request",
    );
    let response = next.run(request).await;
    let status = response.status().as_u16();
    wrap_access_log_body(response, ctx.log.clone(), request_id, status, started)
}

struct AccessLogBody {
    inner: Body,
    log: Logger,
    request_id: String,
    status: u16,
    started: Instant,
    finished: bool,
}

impl AccessLogBody {
    fn complete(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let elapsed_ms = self.started.elapsed().as_secs_f64() * 1000.0;
        self.log.info(
            LogFields::new()
                .string("reqId", self.request_id.clone())
                .field("res", json!({ "statusCode": self.status }))
                .float("responseTime", elapsed_ms),
            "request completed",
        );
    }
}

impl HttpBody for AccessLogBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
            Poll::Ready(Some(Err(error))) => {
                this.complete();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.complete();
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for AccessLogBody {
    fn drop(&mut self) {
        self.complete();
    }
}

fn wrap_access_log_body(
    response: Response,
    log: Logger,
    request_id: String,
    status: u16,
    started: Instant,
) -> Response {
    let (parts, body) = response.into_parts();
    let wrapped = AccessLogBody {
        inner: body,
        log,
        request_id,
        status,
        started,
        finished: false,
    };
    Response::from_parts(parts, Body::new(wrapped))
}

async fn root_handler() -> Response {
    json_response(
        200,
        &json!({
            "service": SERVICE_NAME,
            "version": VERSION,
            "endpoints": [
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
            ],
        }),
    )
}

// --------------------------------------------------------------- route table ---

/// The route pattern Fastify's `request.routeOptions.url` would report for this
/// method/path, or `None` when no route matches. The middleware uses it for
/// classification, metrics labels and idempotency scope *before* axum dispatches.
fn match_route(method: &str, path: &str) -> Option<&'static str> {
    let is_get = method == "GET" || method == "HEAD";
    if is_get {
        match path {
            "/" => return Some("/"),
            "/health" => return Some("/health"),
            "/ready" => return Some("/ready"),
            "/healthz" => return Some("/healthz"),
            "/metrics" => return Some("/metrics"),
            "/admin/status" => return Some("/admin/status"),
            "/admin/config" => return Some("/admin/config"),
            "/admin/models" => return Some("/admin/models"),
            "/admin/events" => return Some("/admin/events"),
            "/admin/sessions" => return Some("/admin/sessions"),
            "/admin/usage" => return Some("/admin/usage"),
            "/admin/turns" => return Some("/admin/turns"),
            "/v1/models" => return Some("/v1/models"),
            _ => {}
        }
        if let Some(rest) = path.strip_prefix("/v1/models/") {
            if !rest.is_empty() {
                if rest.contains('/') {
                    return Some("/v1/models/*");
                }
                return Some("/v1/models/:id");
            }
        }
        return None;
    }
    match method {
        "POST" => match path {
            "/v1/chat/completions" => Some("/v1/chat/completions"),
            "/v1/responses" => Some("/v1/responses"),
            "/v1/responses/input_tokens" => Some("/v1/responses/input_tokens"),
            "/v1/completions" => Some("/v1/completions"),
            "/v1/messages" => Some("/v1/messages"),
            "/v1/messages/count_tokens" => Some("/v1/messages/count_tokens"),
            "/v1/embeddings" => Some("/v1/embeddings"),
            "/admin/models/refresh" => Some("/admin/models/refresh"),
            "/admin/models/health/reset" => Some("/admin/models/health/reset"),
            "/admin/upstream/restart" => Some("/admin/upstream/restart"),
            "/admin/events/reconnect" => Some("/admin/events/reconnect"),
            "/admin/drain" => Some("/admin/drain"),
            "/admin/resume" => Some("/admin/resume"),
            _ => None,
        },
        "DELETE" => {
            match path {
                "/admin/sessions" => return Some("/admin/sessions"),
                "/admin/usage" => return Some("/admin/usage"),
                "/admin/turns" => return Some("/admin/turns"),
                _ => {}
            }
            if let Some(rest) = path.strip_prefix("/admin/turns/by-request/") {
                if !rest.is_empty() && !rest.contains('/') {
                    return Some("/admin/turns/by-request/:requestId");
                }
            }
            if let Some(rest) = path.strip_prefix("/admin/usage/") {
                if !rest.is_empty() && !rest.contains('/') {
                    return Some("/admin/usage/:key");
                }
            }
            if let Some(rest) = path.strip_prefix("/admin/sessions/") {
                if !rest.is_empty() && !rest.contains('/') {
                    return Some("/admin/sessions/:key");
                }
            }
            if let Some(rest) = path.strip_prefix("/admin/turns/") {
                if !rest.is_empty() && !rest.contains('/') {
                    return Some("/admin/turns/:turnId");
                }
            }
            None
        }
        _ => None,
    }
}

// ------------------------------------------------------------ metrics guard ---

struct MetricsInner {
    recorder: HttpMetricsRecorder,
    metrics: crate::metrics::Metrics,
    method: String,
    route: Option<&'static str>,
    started: Instant,
    response_status: Option<u16>,
    lifecycle: Option<ConnectionLifecycle>,
    completed: bool,
    recorded: bool,
}

/// Request metrics accounted exactly once: the response body's EOF or the
/// request/connection drop, whichever comes first.
struct MetricsGuard {
    inner: Mutex<MetricsInner>,
}

impl MetricsGuard {
    fn new(
        metrics: &crate::metrics::Metrics,
        method: String,
        route: Option<&'static str>,
        lifecycle: Option<ConnectionLifecycle>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(MetricsInner {
                recorder: HttpMetricsRecorder::new(metrics),
                metrics: metrics.clone(),
                method,
                route,
                started: Instant::now(),
                response_status: None,
                lifecycle,
                completed: false,
                recorded: false,
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MetricsInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn set_status(&self, status: u16) {
        self.lock().response_status = Some(status);
    }

    fn record_status(&self, status: u16) {
        let mut inner = self.lock();
        inner.response_status = Some(status);
        if inner.recorded {
            return;
        }
        inner.recorded = true;
        let elapsed = inner.started.elapsed().as_secs_f64();
        let route = inner.route.unwrap_or(UNMATCHED_ROUTE);
        let method = inner.method.clone();
        let recorder = inner.recorder.clone();
        let metrics = inner.metrics.clone();
        drop(inner);
        let _ = &metrics;
        recorder.record(&method, route, status, elapsed);
    }

    fn complete_response(&self) {
        self.lock().completed = true;
        self.finalize(false);
    }

    fn on_headers_sent(&self) {
        self.finalize(false);
    }

    fn finalize(&self, force: bool) {
        let mut inner = self.lock();
        if inner.recorded {
            return;
        }
        let headers_sent = inner
            .lifecycle
            .as_ref()
            .is_some_and(ConnectionLifecycle::headers_sent);
        if !force && (!inner.completed || !headers_sent) {
            // The response body can finish before the transport writes the
            // head (hyper buffers the body first), and a streaming body
            // completes only after the head. Wait for both signals or for the
            // connection/response to be dropped.
            return;
        }
        inner.recorded = true;
        let elapsed = inner.started.elapsed().as_secs_f64();
        let method = inner.method.clone();
        let route = inner.route;
        let status = inner.response_status;
        let recorder = inner.recorder.clone();
        drop(inner);
        if headers_sent {
            recorder.record(
                &method,
                route.unwrap_or(UNMATCHED_ROUTE),
                status.unwrap_or(0),
                elapsed,
            );
        } else {
            recorder.record_close_fallback(&method, route, false, status.unwrap_or(0), elapsed);
        }
    }
}

impl Drop for MetricsGuard {
    fn drop(&mut self) {
        self.finalize(true);
    }
}

// --------------------------------------------------------- response body guard ---

type BodyErrorStream = Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>;

/// Response body wrapper that keeps the per-key admission lease until the
/// response closes, mirrors every byte into the idempotency capture (raw SSE
/// included), signals the adapter's disconnect lifecycle and records metrics on
/// the first of EOF, error or drop.
struct GuardBodyStream {
    inner: BodyErrorStream,
    capture: Option<IdempotencyCapture>,
    lease: Option<KeyPolicyLease>,
    lifecycle: ConnectionLifecycle,
    metrics: Arc<MetricsGuard>,
    expected_len: Option<u64>,
    written: u64,
    finished: bool,
    registration: Option<(Arc<ConnectionState>, u64)>,
}

impl GuardBodyStream {
    fn complete(&mut self, completed: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(capture) = self.capture.take() {
            if completed {
                let _ = capture.finish();
            } else {
                let _ = capture.abort();
            }
        }
        if let Some((state, id)) = self.registration.take() {
            state.remove(id);
        }
        if completed {
            self.lifecycle.mark_response_finished();
            self.lifecycle.emit_response_close();
            self.metrics.complete_response();
        } else {
            self.lifecycle.emit_transport_close();
            self.metrics.finalize(true);
        }
        self.lease.take();
    }
}

impl Stream for GuardBodyStream {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                if let Some(capture) = &this.capture {
                    let _ = capture.record_chunk(&bytes);
                }
                this.written = this.written.saturating_add(bytes.len() as u64);
                // Hyper stops polling once a declared `content-length` body is
                // complete, so finalize here instead of waiting for EOF that
                // never arrives (dropping the wrapper would otherwise abort the
                // idempotency capture and release the admission lease).
                if this.expected_len == Some(this.written) {
                    let completed = !this.lifecycle.is_destroyed();
                    this.complete(completed);
                }
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.complete(false);
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                let completed = !this.lifecycle.is_destroyed();
                this.complete(completed);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for GuardBodyStream {
    fn drop(&mut self) {
        if !self.finished {
            if let Some(capture) = self.capture.take() {
                let _ = capture.abort();
            }
            if let Some((state, id)) = self.registration.take() {
                state.remove(id);
            }
            self.lifecycle.emit_transport_close();
            self.lease.take();
            self.metrics.finalize(true);
        }
        // A normally completed body may be dropped by hyper before the head is
        // flushed; ConnectionState keeps the guard alive until the transport
        // reports the head write or the connection closes.
    }
}

// --------------------------------------------------------------- error helpers ---

struct ErrorMeta<'a> {
    method: &'a str,
    raw_url: &'a str,
    request_id: &'a str,
    matched_route: Option<&'static str>,
    headers: &'a HeaderMap,
}

fn render_context_for(meta: &ErrorMeta<'_>) -> ErrorRenderContext {
    let mut context = ErrorRenderContext::new(meta.method, meta.raw_url, meta.request_id)
        .with_request_headers(meta.headers.clone());
    if let Some(route) = meta.matched_route {
        context = context.with_matched_route(route);
    }
    context
}

fn framework_error(code: &'static str, status: u16) -> ApiError {
    ApiError::new(
        status,
        ErrorKind::InvalidRequestError,
        "The request could not be processed.",
        ApiErrorOptions {
            code: Some(code.to_string()),
            ..Default::default()
        },
    )
}

const INVALID_JSON_CODE: &str = "FST_ERR_CTP_INVALID_JSON_BODY";
const BODY_TOO_LARGE_CODE: &str = "FST_ERR_CTP_BODY_TOO_LARGE";
const INVALID_MEDIA_TYPE_CODE: &str = "FST_ERR_CTP_INVALID_MEDIA_TYPE";
const EMPTY_JSON_BODY_CODE: &str = "FST_ERR_CTP_EMPTY_JSON_BODY";
const BAD_URL_CODE: &str = "FST_ERR_BAD_URL";

fn respond_api_error(
    runtime: &ServerRuntime,
    guard: &Arc<MetricsGuard>,
    meta: &ErrorMeta<'_>,
    error: &ApiError,
) -> Response {
    let route = meta.matched_route.unwrap_or(UNMATCHED_ROUTE);
    log_request_error(&runtime.ctx.log, meta.request_id, meta.method, route, error);
    let rendered = runtime
        .renderer
        .render_api_error(error, &render_context_for(meta));
    guard.set_status(rendered.status);
    rendered_response(rendered)
}

// ------------------------------------------------------------- request body ---

#[derive(Clone, Copy)]
enum BodyParser {
    None,
    Json,
    Text,
}

fn parser_for(headers: &HeaderMap) -> Result<BodyParser, ApiError> {
    let has_content_type = headers.get_all("content-type").iter().next().is_some();
    let content_type = header_value(headers, "content-type");
    let media_type = content_type
        .as_deref()
        .map(|value| value.split(';').next().unwrap_or("").trim().to_lowercase())
        .unwrap_or_default();
    if !has_content_type {
        return Ok(BodyParser::None);
    }
    match media_type.as_str() {
        "application/json" => Ok(BodyParser::Json),
        "text/plain" => Ok(BodyParser::Text),
        _ => Err(framework_error(INVALID_MEDIA_TYPE_CODE, 415)),
    }
}

fn declared_body(headers: &HeaderMap) -> bool {
    if headers.contains_key("transfer-encoding") {
        return true;
    }
    let Some(length) = crate::auth::node_header_value(headers, "content-length") else {
        return false;
    };
    let trimmed = length.trim();
    if trimmed.is_empty() {
        return false;
    }
    trimmed
        .parse::<f64>()
        .ok()
        .is_some_and(|value| value.is_finite() && value > 0.0)
}

/// True for JSON objects secure-json-parse rejects by default: any own
/// `__proto__` key, or a `constructor` object with its own `prototype`.
fn has_prototype_poisoning(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            if map.contains_key("__proto__") {
                return true;
            }
            if let Some(Value::Object(constructor)) = map.get("constructor") {
                if constructor.contains_key("prototype") {
                    return true;
                }
            }
            map.values().any(has_prototype_poisoning)
        }
        Value::Array(items) => items.iter().any(has_prototype_poisoning),
        _ => false,
    }
}

/// Discard an unread request body in the background so hyper can keep the
/// connection alive, then mark it complete and disarm the body deadline.
///
/// Node dumps the unread remainder after an early rejection; without this the
/// wall-clock deadline would later destroy a healthy keep-alive connection
/// whose body actually arrived. A body that never finishes still trips the
/// deadline and closes the socket.
fn discard_request_body(
    body: Body,
    body_complete: Arc<AtomicBool>,
    timeout_state: RequestTimeoutState,
) {
    if body_complete.load(Ordering::SeqCst) {
        timeout_state.clear_body_deadline();
        return;
    }
    tokio::spawn(async move {
        let mut stream = body.into_data_stream();
        while let Some(chunk) = stream.next().await {
            if chunk.is_err() {
                break;
            }
        }
        body_complete.store(true, Ordering::SeqCst);
        timeout_state.clear_body_deadline();
    });
}

async fn read_body(
    body: Body,
    parser: BodyParser,
    limit: u64,
    body_complete: &Arc<AtomicBool>,
    timeout_state: &RequestTimeoutState,
) -> Result<(Vec<u8>, Option<Value>), ApiError> {
    let mut stream = body.into_data_stream();
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut buffer: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let bytes = match chunk {
            Ok(bytes) => bytes,
            Err(_) => {
                return Err(ApiError::internal(
                    "Internal server error while handling the request.",
                ));
            }
        };
        if bytes.is_empty() {
            continue;
        }
        if matches!(parser, BodyParser::None) {
            let complete = body_complete.clone();
            let timeout = timeout_state.clone();
            tokio::spawn(async move {
                while let Some(chunk) = stream.next().await {
                    if chunk.is_err() {
                        break;
                    }
                }
                complete.store(true, Ordering::SeqCst);
                timeout.clear_body_deadline();
            });
            return Err(framework_error(INVALID_MEDIA_TYPE_CODE, 415));
        }
        if buffer.len().saturating_add(bytes.len()) > limit {
            let complete = body_complete.clone();
            let timeout = timeout_state.clone();
            tokio::spawn(async move {
                while let Some(chunk) = stream.next().await {
                    if chunk.is_err() {
                        break;
                    }
                }
                complete.store(true, Ordering::SeqCst);
                timeout.clear_body_deadline();
            });
            return Err(framework_error(BODY_TOO_LARGE_CODE, 413));
        }
        buffer.extend_from_slice(&bytes);
    }
    body_complete.store(true, Ordering::SeqCst);
    match parser {
        BodyParser::None => Ok((buffer, None)),
        BodyParser::Text => {
            let text = String::from_utf8_lossy(&buffer).into_owned();
            Ok((buffer, Some(Value::String(text))))
        }
        BodyParser::Json => {
            if buffer.is_empty() {
                return Err(framework_error(EMPTY_JSON_BODY_CODE, 400));
            }
            let slice = buffer.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(&buffer);
            match serde_json::from_slice::<Value>(slice) {
                Ok(value) if !has_prototype_poisoning(&value) => Ok((buffer, Some(value))),
                _ => Err(framework_error(INVALID_JSON_CODE, 400)),
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn finish_early_error(
    runtime: &ServerRuntime,
    guard: &Arc<MetricsGuard>,
    meta: &ErrorMeta<'_>,
    error: &ApiError,
    lifecycle_guard: &mut Option<LifecycleFinishGuard>,
    lifecycle: &ConnectionLifecycle,
    request: Request,
    body_complete: Arc<AtomicBool>,
    timeout_state: RequestTimeoutState,
) -> Response {
    let (_parts, body) = request.into_parts();
    discard_request_body(body, body_complete, timeout_state);
    let response = respond_api_error(runtime, guard, meta, error);
    finish_route_response(response, lifecycle_guard, lifecycle, guard, None, None)
}

// -------------------------------------------------------------- middleware ---

async fn pipeline(
    axum::extract::State(runtime): axum::extract::State<Arc<ServerRuntime>>,
    mut request: Request,
    next: Next,
) -> Response {
    let ctx = runtime.ctx.clone();
    let method = request.method().as_str().to_string();
    let raw_uri = request.uri().clone();
    let raw_path = raw_uri.path().to_string();
    let raw_url = raw_uri
        .path_and_query()
        .map(|value| value.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let headers = request.headers().clone();
    let origin = header_value(&headers, "origin").filter(|origin| !origin.is_empty());
    let request_id = request
        .extensions()
        .get::<RequestId>()
        .map(|id| id.0.clone())
        .unwrap_or_else(|| resolve_request_id(&headers));
    let connection_context = request
        .extensions()
        .get::<ConnectionContext>()
        .cloned()
        .unwrap_or_default();
    let peer_ip = if connection_context.peer.port() == 0 {
        request
            .extensions()
            .get::<axum::extract::ConnectInfo<SocketAddr>>()
            .map(|info| info.0.ip().to_string())
            .unwrap_or_else(|| connection_context.peer.ip().to_string())
    } else {
        connection_context.peer.ip().to_string()
    };
    let client_ip = resolve_client_ip(&ctx.config.trust_proxy, &peer_ip, &headers);

    // ---- malformed request target: framework rejection before any hook ----
    let Some(decoded_path) = crate::auth::decode_uri_path(&raw_path) else {
        let guard = MetricsGuard::new(&ctx.metrics, method.clone(), None, None);
        let body_complete = Arc::new(AtomicBool::new(!declared_body(&headers)));
        let connection: Arc<dyn ConnectionControl> =
            Arc::new(ConnectionGuard::new(body_complete.clone(), {
                let token = connection_context.token.clone();
                move || token.cancel()
            }));
        let timeout_state = RequestTimeoutState::new();
        timeout_state.arm_body_deadline(connection, ctx.config.body_timeout_ms);

        let mut charge: Option<ApiError> = None;
        if let Err(error) = charge_failed_auth(&runtime.limiters, &client_ip) {
            charge = Some(error);
        }
        let throttled = charge.as_ref().is_some_and(was_auth_rate_limited);
        let render_ctx = ErrorRenderContext::new(&method, &raw_url, &request_id)
            .with_request_headers(headers.clone());
        let rendered = runtime.renderer.render_framework_error(
            FrameworkError::new(Some(400), Some(BAD_URL_CODE)),
            &render_ctx,
            || {
                if let Some(error) = charge.clone() {
                    Err(error)
                } else {
                    Ok(())
                }
            },
        );
        let code = if let Some(error) = &charge {
            error.code.clone()
        } else {
            BAD_URL_CODE.to_string()
        };
        if rendered.status == 401 || throttled {
            ctx.log.warn(
                LogFields::new()
                    .string("reqId", request_id.clone())
                    .string("requestId", request_id.clone())
                    .string("method", method.clone())
                    .string("route", UNMATCHED_ROUTE),
                if rendered.status == 401 {
                    "request rejected: authentication failed"
                } else {
                    "request rejected: authentication throttled"
                },
            );
        } else {
            ctx.log.debug(
                LogFields::new()
                    .string("reqId", request_id.clone())
                    .string("code", code),
                "request rejected before routing",
            );
        }
        guard.record_status(rendered.status);
        // The router rejected the target before any request hook ran. Still
        // consume/drain a declared body so a completed small body clears the
        // body deadline and keeps the connection usable, while a dribbling body
        // stays bounded by the wall-clock deadline.
        let (_parts, body) = request.into_parts();
        discard_request_body(body, body_complete, timeout_state);
        return rendered_response(rendered);
    };

    let matched_route = match_route(&method, &decoded_path);
    let class = classify_path(matched_route, &raw_url);
    let lifecycle = ConnectionLifecycle::new();
    let lifecycle_registration = connection_context.state.register(&lifecycle);
    connection_context.state.set_active_lifecycle(&lifecycle);
    let guard = MetricsGuard::new(
        &ctx.metrics,
        method.clone(),
        matched_route,
        Some(lifecycle.clone()),
    );
    connection_context.state.set_active_metrics(&guard);
    let mut lifecycle_guard = Some(LifecycleFinishGuard {
        lifecycle: lifecycle.clone(),
        armed: true,
        registration: Some((connection_context.state.clone(), lifecycle_registration)),
    });

    // ---- request/connection timeout state ----
    let body_complete = Arc::new(AtomicBool::new(!declared_body(&headers)));
    let connection: Arc<dyn ConnectionControl> =
        Arc::new(ConnectionGuard::new(body_complete.clone(), {
            let token = connection_context.token.clone();
            move || token.cancel()
        }));
    let timeout_state = RequestTimeoutState::new();
    timeout_state.arm_body_deadline(connection.clone(), ctx.config.body_timeout_ms);

    request
        .extensions_mut()
        .insert(RequestId(request_id.clone()));
    request.extensions_mut().insert(lifecycle.clone());
    request.extensions_mut().insert(runtime.admin.clone());
    request.extensions_mut().insert(ctx.clone());

    let meta = ErrorMeta {
        method: &method,
        raw_url: &raw_url,
        request_id: &request_id,
        matched_route,
        headers: &headers,
    };

    // ---- public probes reject a declared body before parsing ----
    if class.public && declared_body(&headers) {
        let error = ApiError::bad_request("This endpoint does not accept a request body.")
            .with_code("invalid_request");
        return finish_early_error(
            &runtime,
            &guard,
            &meta,
            &error,
            &mut lifecycle_guard,
            &lifecycle,
            request,
            body_complete,
            timeout_state,
        );
    }

    // ---- CORS preflight ----
    if method == "OPTIONS" && origin.is_some() {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        if let Ok(value) = HeaderValue::from_str(&request_id) {
            response
                .headers_mut()
                .insert(HeaderName::from_static("x-request-id"), value);
        }
        apply_cors_headers(
            response.headers_mut(),
            origin.as_deref(),
            &ctx.config.cors_origins,
        );
        guard.set_status(204);
        let (_parts, body) = request.into_parts();
        discard_request_body(body, body_complete, timeout_state);
        return finish_route_response(
            response,
            &mut lifecycle_guard,
            &lifecycle,
            &guard,
            None,
            None,
        );
    }

    // ---- auth ----
    let auth = match require_api_key(
        &ctx.config,
        &runtime.limiters,
        &method,
        matched_route,
        &raw_url,
        &headers,
        &client_ip,
    ) {
        Ok(auth) => auth,
        Err(error) => {
            return finish_early_error(
                &runtime,
                &guard,
                &meta,
                &error,
                &mut lifecycle_guard,
                &lifecycle,
                request,
                body_complete,
                timeout_state,
            );
        }
    };

    // ---- rate limit ----
    if let Err(error) = require_rate_limit(
        &ctx.config,
        &runtime.limiters,
        &method,
        matched_route,
        &raw_url,
        &headers,
        &client_ip,
        &auth,
    ) {
        return finish_early_error(
            &runtime,
            &guard,
            &meta,
            &error,
            &mut lifecycle_guard,
            &lifecycle,
            request,
            body_complete,
            timeout_state,
        );
    }

    // ---- drain guard ----
    if let Err(error) = ctx
        .drain
        .reject_if_draining(&method, matched_route, &raw_url)
    {
        return finish_early_error(
            &runtime,
            &guard,
            &meta,
            &error,
            &mut lifecycle_guard,
            &lifecycle,
            request,
            body_complete,
            timeout_state,
        );
    }

    request.extensions_mut().insert(auth.clone());

    // ---- body limit / parse ----
    // Fastify only parses a body for a matched, non-bodyless route. GET/HEAD/
    // TRACE are bodyless, and an unmatched (404) route never runs a content-type
    // parser; hyper still drains any unread body so the connection stays usable.
    let (mut parts, body) = request.into_parts();
    let mut body_slot = Some(body);
    let bodyless_method = matches!(method.as_str(), "GET" | "HEAD" | "TRACE");
    let should_parse = !bodyless_method && matched_route.is_some();
    let (body_bytes, parsed): (Vec<u8>, Option<Value>) = if should_parse {
        let body = body_slot.take().expect("request body present");
        let parser = match parser_for(&headers) {
            Ok(parser) => parser,
            Err(error) => {
                discard_request_body(body, body_complete.clone(), timeout_state.clone());
                let response = respond_api_error(&runtime, &guard, &meta, &error);
                return finish_route_response(
                    response,
                    &mut lifecycle_guard,
                    &lifecycle,
                    &guard,
                    None,
                    None,
                );
            }
        };
        match read_body(
            body,
            parser,
            ctx.config.body_limit_bytes,
            &body_complete,
            &timeout_state,
        )
        .await
        {
            Ok(result) => result,
            Err(error) => {
                if body_complete.load(Ordering::SeqCst) {
                    timeout_state.clear_body_deadline();
                }
                let response = respond_api_error(&runtime, &guard, &meta, &error);
                return finish_route_response(
                    response,
                    &mut lifecycle_guard,
                    &lifecycle,
                    &guard,
                    None,
                    None,
                );
            }
        }
    } else {
        (Vec::new(), None)
    };
    if body_complete.load(Ordering::SeqCst) {
        timeout_state.clear_body_deadline();
    }

    // ---- buffered request timeout (streaming responses stay unbounded) ----
    timeout_state.apply_request_timeout(connection, &ctx.config, parsed.as_ref());

    // ---- idempotency capture/replay ----
    let mut capture: Option<IdempotencyCapture> = None;
    let body_value = parsed.clone().unwrap_or(Value::Null);
    let idempotency_cancel = lifecycle.close_token();
    let idempotency_decision = runtime
        .idempotency
        .handle_with_cancel(
            &method,
            matched_route,
            &headers,
            &body_value,
            auth.key_fingerprint(),
            Some(&idempotency_cancel),
        )
        .await;
    match idempotency_decision {
        Ok(IdempotencyDecision::Bypass) => {}
        Ok(IdempotencyDecision::Uncached) => {}
        Ok(IdempotencyDecision::Capture(handle)) => {
            capture = Some(handle);
        }
        Ok(IdempotencyDecision::Replay(replay)) => {
            let status = replay.status_code;
            let mut response = Response::builder()
                .status(StatusCode::from_u16(status).unwrap_or(StatusCode::OK))
                .body(Body::from(replay.body.clone()))
                .unwrap_or_else(|_| Response::new(Body::empty()));
            let mut replay_headers = replay.to_header_map();
            // Fastify sends a replayed Buffer without a stored content-type as
            // `application/octet-stream`; persisted entries that carry a
            // representation header keep it.
            if !replay_headers.contains_key(axum::http::header::CONTENT_TYPE) {
                replay_headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static("application/octet-stream"),
                );
            }
            *response.headers_mut() = replay_headers;
            if let Ok(value) = HeaderValue::from_str(&request_id) {
                response
                    .headers_mut()
                    .insert(HeaderName::from_static("x-request-id"), value);
            }
            apply_cors_headers(
                response.headers_mut(),
                origin.as_deref(),
                &ctx.config.cors_origins,
            );
            guard.set_status(status);
            timeout_state.clear_request_timeout();
            return finish_route_response(
                response,
                &mut lifecycle_guard,
                &lifecycle,
                &guard,
                None,
                None,
            );
        }
        Err(error) => {
            timeout_state.clear_request_timeout();
            let response = respond_api_error(&runtime, &guard, &meta, &error);
            return finish_route_response(
                response,
                &mut lifecycle_guard,
                &lifecycle,
                &guard,
                None,
                None,
            );
        }
    }

    // ---- not found (after the same onRequest/preHandler validation) ----
    if matched_route.is_none() {
        let rendered = runtime
            .renderer
            .render_not_found(&render_context_for(&meta));
        guard.set_status(rendered.status);
        if let Some(body) = body_slot.take() {
            discard_request_body(body, body_complete.clone(), timeout_state.clone());
        }
        timeout_state.clear_request_timeout();
        return finish_route_response(
            rendered_response(rendered),
            &mut lifecycle_guard,
            &lifecycle,
            &guard,
            None,
            None,
        );
    }

    // ---- per-key admission (after replay and not-found, so only matched
    // model-executing POSTs are charged) ----
    let lease: Option<KeyPolicyLease> = if method == "POST" && class.model_executing {
        let model = parsed
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|object| object.get("model"))
            .and_then(Value::as_str);
        match runtime
            .key_policies
            .admit(&ctx.config, &ctx.usage, auth.key_fingerprint(), model)
        {
            Ok(lease) => Some(lease),
            Err(error) => {
                if capture.is_some() {
                    runtime.idempotency.abandon(
                        &method,
                        matched_route,
                        &headers,
                        auth.key_fingerprint(),
                    );
                    drop(capture.take());
                }
                timeout_state.clear_request_timeout();
                let response = respond_api_error(&runtime, &guard, &meta, &error);
                return finish_route_response(
                    response,
                    &mut lifecycle_guard,
                    &lifecycle,
                    &guard,
                    None,
                    None,
                );
            }
        }
    } else {
        None
    };

    // ---- dispatch ----
    // `decodeURI` keeps reserved escapes encoded; the dispatch form decodes the
    // unreserved escapes so encoded static routes match axum while `%2F` etc.
    // stay inside their parameter segment for axum's Path extractor to decode.
    if let Some(dispatch_path) = crate::auth::dispatch_uri_path(&raw_path) {
        if dispatch_path != raw_path {
            let path_and_query = match raw_uri.query() {
                Some(query) => format!("{dispatch_path}?{query}"),
                None => dispatch_path,
            };
            if let Ok(uri) = path_and_query.parse::<Uri>() {
                parts.uri = uri;
            }
        }
    }
    let request_body = if should_parse {
        Body::from(body_bytes)
    } else {
        if let Some(body) = body_slot.take() {
            discard_request_body(body, body_complete.clone(), timeout_state.clone());
        }
        Body::empty()
    };
    let request = Request::from_parts(parts, request_body);
    let mut response = next.run(request).await;
    timeout_state.clear_request_timeout();

    // ---- response headers: request id + CORS on every response ----
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("x-request-id"), value);
    }
    apply_cors_headers(
        response.headers_mut(),
        origin.as_deref(),
        &ctx.config.cors_origins,
    );

    let status = response.status().as_u16();
    guard.set_status(status);
    if let Some(handle) = &capture {
        // Node's idempotency capture wraps `raw.writeHead`/`raw.end` and reads
        // `raw.getHeaders()`, which does not contain headers passed to
        // `writeHead` by Fastify or the SSE writer. Every production response
        // therefore captures an empty representation-header set; replay relies
        // on Node's Buffer default (`application/octet-stream`). Keep the same
        // observable behavior instead of storing headers the oracle never
        // captures.
        let _ = handle.record_head_ordered(status, &IdempotencyHeaders::new());
    }
    finish_route_response(
        response,
        &mut lifecycle_guard,
        &lifecycle,
        &guard,
        capture,
        lease,
    )
}

struct LifecycleFinishGuard {
    lifecycle: ConnectionLifecycle,
    armed: bool,
    registration: Option<(Arc<ConnectionState>, u64)>,
}

impl Drop for LifecycleFinishGuard {
    fn drop(&mut self) {
        if self.armed {
            self.lifecycle.emit_transport_close();
        }
    }
}

fn finish_route_response(
    response: Response,
    lifecycle_guard: &mut Option<LifecycleFinishGuard>,
    lifecycle: &ConnectionLifecycle,
    metrics: &Arc<MetricsGuard>,
    capture: Option<IdempotencyCapture>,
    lease: Option<KeyPolicyLease>,
) -> Response {
    let registration = lifecycle_guard.take().and_then(|mut guard_holder| {
        guard_holder.armed = false;
        guard_holder.registration.take()
    });
    wrap_response(
        response,
        capture,
        lease,
        lifecycle.clone(),
        Arc::clone(metrics),
        registration,
    )
}

fn wrap_response(
    response: Response,
    capture: Option<IdempotencyCapture>,
    lease: Option<KeyPolicyLease>,
    lifecycle: ConnectionLifecycle,
    metrics: Arc<MetricsGuard>,
    registration: Option<(Arc<ConnectionState>, u64)>,
) -> Response {
    let (mut parts, body) = response.into_parts();
    let exact_len = HttpBody::size_hint(&body).exact();
    if exact_len.is_some_and(|length| length > 0)
        && !parts
            .headers
            .contains_key(axum::http::header::CONTENT_LENGTH)
    {
        if let Some(length) = exact_len {
            if let Ok(value) = HeaderValue::from_str(&length.to_string()) {
                parts
                    .headers
                    .insert(axum::http::header::CONTENT_LENGTH, value);
            }
        }
    }
    let expected_len = parts
        .headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .or(exact_len);
    let mut stream = GuardBodyStream {
        inner: Box::pin(body.into_data_stream()),
        capture,
        lease,
        lifecycle,
        metrics,
        expected_len,
        written: 0,
        finished: false,
        registration,
    };
    if expected_len == Some(0) {
        stream.complete(true);
    }
    Response::from_parts(parts, Body::from_stream(stream))
}

// ------------------------------------------------------------ serving/shutdown ---

struct ConnectionRegistry {
    connections: Mutex<HashMap<u64, CancelToken>>,
    next_id: AtomicU64,
    active: AtomicUsize,
    idle: Notify,
}

impl ConnectionRegistry {
    fn new() -> Self {
        Self {
            connections: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            active: AtomicUsize::new(0),
            idle: Notify::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u64, CancelToken>> {
        self.connections
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn register(&self) -> (u64, CancelToken) {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let token = CancelToken::new();
        self.lock().insert(id, token.clone());
        self.active.fetch_add(1, Ordering::SeqCst);
        (id, token)
    }

    fn remove(&self, id: u64) {
        self.lock().remove(&id);
        if self.active.fetch_sub(1, Ordering::SeqCst) <= 1 {
            self.idle.notify_waiters();
        }
    }

    fn close_all(&self) {
        let tokens: Vec<CancelToken> = self.lock().values().cloned().collect();
        for token in tokens {
            token.cancel();
        }
    }

    async fn wait_empty(&self) {
        loop {
            let notified = self.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// Handle to a running gateway listener and its active connections.
///
/// `close()` performs the graceful half (stop accepting, let in-flight requests
/// finish) and `close_all_connections()` force-closes every connection,
/// including in-flight SSE streams, matching the Node shutdown contract.
pub struct ServerHandle {
    graceful: CancelToken,
    registry: Arc<ConnectionRegistry>,
    accept_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[async_trait]
impl crate::http::ShutdownServer for ServerHandle {
    async fn close(&self) -> Result<(), String> {
        self.graceful.cancel();
        let handle = self
            .accept_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        self.registry.wait_empty().await;
        Ok(())
    }

    fn close_all_connections(&self) {
        self.registry.close_all();
    }
}

impl ServerHandle {
    /// Stop accepting new connections (no-op for an already-stopped server).
    pub fn stop_accepting(&self) {
        self.graceful.cancel();
    }

    /// Abort the accept loop and force-close every active connection.
    pub fn abort(&self) {
        self.graceful.cancel();
        self.registry.close_all();
        if let Some(handle) = self
            .accept_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            handle.abort();
        }
    }

    /// True once the accept loop has been stopped.
    pub fn is_stopping(&self) -> bool {
        self.graceful.is_cancelled()
    }
}

/// HTTP/1 connection limits and timeouts.
///
/// Production defaults mirror the Node 22 HTTP server Fastify runs on:
/// `headersTimeout` 60 s, `keepAliveTimeout` 5 s, `maxHeaderSize` 16 KiB and
/// the parser's 1 000 request-header-line limit (`HPE_HEADER_OVERFLOW`).
/// [`serve_with_options`] exists so tests can shorten timeouts without adding
/// environment variables or widening production limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerOptions {
    /// Maximum time to receive a complete request head.
    pub headers_timeout: Duration,
    /// Idle keep-alive timeout between responses.
    pub keep_alive_timeout: Duration,
    /// Maximum request head size in bytes.
    pub max_header_size: usize,
    /// Maximum request header fields per request head.
    pub max_headers: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            headers_timeout: Duration::from_secs(60),
            keep_alive_timeout: Duration::from_secs(5),
            max_header_size: 16 * 1024,
            max_headers: 1000,
        }
    }
}

async fn write_close_response(writer: &Mutex<OwnedWriteHalf>, response: &'static [u8]) {
    let mut offset = 0usize;
    while offset < response.len() {
        let result = std::future::poll_fn(|cx| {
            let mut guard = writer.lock().unwrap_or_else(|poison| poison.into_inner());
            Pin::new(&mut *guard).poll_write(cx, &response[offset..])
        })
        .await;
        match result {
            Ok(0) => break,
            Ok(written) => offset += written,
            Err(_) => return,
        }
    }
    let _ = std::future::poll_fn(|cx| {
        let mut guard = writer.lock().unwrap_or_else(|poison| poison.into_inner());
        Pin::new(&mut *guard).poll_flush(cx)
    })
    .await;
}

/// Serve `router` on an already-bound listener, returning the shutdown handle.
///
/// Connections are tracked individually so the shutdown helper can gracefully
/// drain in-flight requests and then force-close the remainder (including SSE
/// streams) without waiting for a stuck response.
pub async fn serve(listener: TcpListener, router: Router) -> ServerHandle {
    serve_with_options(listener, router, ServerOptions::default()).await
}

/// Serve with explicit transport options (internal/test seam; production uses
/// [`serve`] and [`ServerOptions::default`]).
pub async fn serve_with_options(
    listener: TcpListener,
    router: Router,
    options: ServerOptions,
) -> ServerHandle {
    let registry = Arc::new(ConnectionRegistry::new());
    let graceful = CancelToken::new();
    let accept_graceful = graceful.clone();
    let accept_registry = registry.clone();
    let accept_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = accept_graceful.cancelled() => break,
                accepted = listener.accept() => {
                    let (stream, peer) = match accepted {
                        Ok(accepted) => accepted,
                        Err(_) => {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                            continue;
                        }
                    };
                    let (id, connection_token) = accept_registry.register();
                    let router = router.clone();
                    let graceful_for_connection = accept_graceful.clone();
                    let registry_for_connection = accept_registry.clone();
                    tokio::spawn(async move {
                        let _ = stream.set_nodelay(true);
                        let connection_state = Arc::new(ConnectionState::new());
                        let idle = Arc::new(ConnectionIdle::new());
                        let (reader, writer) = stream.into_split();
                        let writer = Arc::new(Mutex::new(writer));
                        let fallback_writer = writer.clone();
                        let io = TokioIo::new(ObservedStream {
                            reader,
                            writer,
                            state: connection_state.clone(),
                            idle: idle.clone(),
                            replace_431: false,
                            inject_remaining: 0,
                            inject_credit: 0,
                        });
                        let service = {
                            let router = router.clone();
                            let token = connection_token.clone();
                            let connection_state = connection_state.clone();
                            let idle = idle.clone();
                            service_fn(move |mut request: Request<Incoming>| {
                                request.extensions_mut().insert(ConnectionContext {
                                    token: token.clone(),
                                    peer,
                                    state: connection_state.clone(),
                                });
                                let mut app = router.clone();
                                let idle = idle.clone();
                                async move {
                                    idle.request_started();
                                    let response = app.call(request).await.unwrap_or_else(|never| match never {});
                                    let (parts, body) = response.into_parts();
                                    let expected_len = parts
                                        .headers
                                        .get(axum::http::header::CONTENT_LENGTH)
                                        .and_then(|value| value.to_str().ok())
                                        .and_then(|value| value.trim().parse::<u64>().ok());
                                    let watched = IdleBody {
                                        inner: body,
                                        idle,
                                        expected_len,
                                        written: 0,
                                        finished: false,
                                    };
                                    Ok::<_, Infallible>(Response::from_parts(
                                        parts,
                                        Body::new(watched),
                                    ))
                                }
                            })
                        };
                        let mut builder = http1::Builder::new();
                        builder.timer(TokioTimer::new());
                        builder.header_read_timeout(Some(options.headers_timeout));
                        builder.max_header_size(options.max_header_size);
                        builder.max_headers(options.max_headers);
                        let mut connection = Box::pin(builder.serve_connection(io, service));
                        let idle_deadline = wait_idle_expired(idle.clone(), options.keep_alive_timeout);
                        tokio::pin!(idle_deadline);
                        enum ConnectionEnd {
                            Primary(Result<(), hyper::Error>),
                            Graceful,
                            Cancelled,
                            Idle,
                        }
                        let end = tokio::select! {
                            biased;
                            result = connection.as_mut() => ConnectionEnd::Primary(result),
                            _ = graceful_for_connection.cancelled() => {
                                connection.as_mut().graceful_shutdown();
                                let _ = tokio::select! {
                                    result = connection.as_mut() => result,
                                    _ = connection_token.cancelled() => Ok(()),
                                    _ = &mut idle_deadline => Ok(()),
                                };
                                ConnectionEnd::Graceful
                            }
                            _ = connection_token.cancelled() => ConnectionEnd::Cancelled,
                            _ = &mut idle_deadline => ConnectionEnd::Idle,
                        };
                        drop(connection);
                        if let ConnectionEnd::Primary(Err(error)) = &end {
                            if error.is_timeout() {
                                write_close_response(&fallback_writer, HEADER_TIMEOUT_RESPONSE)
                                    .await;
                            }
                        }
                        connection_state.notify_transport_closed();
                        registry_for_connection.remove(id);
                    });
                }
            }
        }
    });
    ServerHandle {
        graceful,
        registry,
        accept_task: Mutex::new(Some(accept_task)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;
    use tokio::io::AsyncWriteExt;

    fn http_requests(metrics: &Metrics, method: &str, route: &str, status: &str) -> f64 {
        metrics
            .http_requests
            .get(&[("method", method), ("route", route), ("status", status)])
    }

    #[test]
    fn metrics_guard_defers_early_errors_and_zero_length_responses_until_head_is_sent() {
        let metrics = Metrics::new(true);
        let lifecycle = ConnectionLifecycle::new();
        let guard = MetricsGuard::new(
            &metrics,
            "POST".to_string(),
            Some("/v1/chat/completions"),
            Some(lifecycle.clone()),
        );
        guard.set_status(401);
        // The body is complete before hyper flushes the response head.
        guard.complete_response();
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "401"),
            0.0
        );
        lifecycle.mark_headers_sent();
        guard.on_headers_sent();
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "401"),
            1.0
        );
        guard.finalize(true);
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "499"),
            0.0
        );

        // Zero-length (204) response aborted before its head is written.
        let aborted_lifecycle = ConnectionLifecycle::new();
        let aborted = MetricsGuard::new(
            &metrics,
            "OPTIONS".to_string(),
            Some("/v1/chat/completions"),
            Some(aborted_lifecycle),
        );
        aborted.set_status(204);
        aborted.complete_response();
        aborted.finalize(true);
        assert_eq!(
            http_requests(&metrics, "OPTIONS", "/v1/chat/completions", "204"),
            0.0
        );
        assert_eq!(
            http_requests(&metrics, "OPTIONS", "/v1/chat/completions", "499"),
            1.0
        );
    }

    #[tokio::test]
    async fn observed_stream_marks_headers_sent_only_after_writing_the_response_head() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let client = tokio::net::TcpStream::connect(addr);
        let accepted = listener.accept();
        let (accepted, client) = tokio::join!(accepted, client);
        let (server_stream, _client_stream) = accepted.expect("accept");
        let _client_stream = client.expect("connect");
        let (reader, writer) = server_stream.into_split();
        let state = Arc::new(ConnectionState::new());
        let lifecycle = ConnectionLifecycle::new();
        state.set_active_lifecycle(&lifecycle);
        let metrics = Metrics::new(true);
        let guard = MetricsGuard::new(
            &metrics,
            "POST".to_string(),
            Some("/v1/chat/completions"),
            Some(lifecycle.clone()),
        );
        state.set_active_metrics(&guard);
        guard.set_status(400);
        guard.complete_response();
        let mut stream = ObservedStream {
            reader,
            writer: Arc::new(Mutex::new(writer)),
            state,
            idle: Arc::new(ConnectionIdle::new()),
            replace_431: false,
            inject_remaining: 0,
            inject_credit: 0,
        };
        assert!(!lifecycle.headers_sent());
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "400"),
            0.0
        );
        stream
            .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n")
            .await
            .expect("write response head");
        assert!(lifecycle.headers_sent());
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "400"),
            1.0
        );
        assert_eq!(
            http_requests(&metrics, "POST", "/v1/chat/completions", "499"),
            0.0
        );
    }
}
