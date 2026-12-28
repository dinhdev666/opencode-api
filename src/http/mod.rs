//! HTTP lifecycle and feature controls.
//!
//! Ports the process-local parts of `src/server.ts` and `src/http/*` that do
//! not depend on Fastify's request/reply objects: CORS headers, request-id
//! validation, auth/rate/drain controls and idempotency storage.

pub mod disconnect;
pub mod drain;
pub mod idempotency;
pub mod rate_limit;
pub mod shutdown;
pub mod sse;
pub mod timeout;

pub use crate::auth::{
    canonical_path, classify_path, extract_api_key, is_admin_authorized, is_admin_path,
    is_admin_readonly_authorized, is_anthropic_framework_target, is_anthropic_surface,
    is_anthropic_target, is_authorized, is_metrics_token, is_model_executing_path, is_public_path,
    percent_decoded_path, request_key_fingerprint, require_api_key, resolve_client_ip,
    resolve_client_ip_for_config, AuthOutcome, PathClass,
};
pub use disconnect::{
    create_disconnect_signal, ConnectionLifecycle, DisconnectEvents, DisconnectSignal,
};
pub use drain::{DrainController, DrainState};
pub use idempotency::{
    IdempotencyCapture, IdempotencyDecision, IdempotencyHeaders, IdempotencyReplay,
    IdempotencyStore, IdempotencyStoreOptions, IDEMPOTENCY_MAX_ENTRIES,
    IDEMPOTENCY_MAX_RESPONSE_BYTES, IDEMPOTENCY_MAX_TOTAL_BYTES, IDEMPOTENCY_PATHS,
    IDEMPOTENCY_TTL_MS,
};
pub use rate_limit::{
    charge_failed_auth, create_rate_limiters, create_rate_limiters_with_clock, derived_burst,
    key_policy_allows_model, require_rate_limit, was_auth_rate_limited, KeyPolicyLease,
    KeyPolicyTracker, RateClock, RateLimitObserver, RateLimitScope, RateLimiters,
    TokenBucketLimiter, TokenBucketLimiterOptions, MAX_RATE_LIMIT_BUCKETS,
};
pub use shutdown::{
    shutdown, shutdown_with_default_drain, ShutdownDeps, ShutdownDrain, ShutdownEvents,
    ShutdownServer, ShutdownSessions, ShutdownUpstream, DEFAULT_DRAIN_MS,
};
pub use sse::{
    combine_stream_signal, sse_writer_options, ActiveStreamGuard, ChannelSseTransport,
    ChannelSseTransportOptions, SseBodyStream, SseHead, SseTransport, SseWrite, SseWriter,
    SseWriterOptions, DEFAULT_DRAIN_TIMEOUT_MS, DEFAULT_HEARTBEAT_MS, MAX_SSE_TIMER_MS,
    MIN_SSE_HEARTBEAT_MS,
};
pub use timeout::{
    is_streaming_body, request_timeout_for, ConnectionControl, ConnectionGuard, RequestTimeoutState,
};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::http::header::CONTENT_TYPE;
use axum::http::{header::VARY, HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

use crate::adapter::common::http::header_value;
use crate::config::Config;
use crate::errors::{
    to_anthropic_error, to_api_error, to_openai_error, ApiError, ApiErrorOptions, ErrorKind,
};
use crate::metrics::Metrics;

/// Request headers a browser client may send, including the official SDK tags.
pub const CORS_ALLOWED_REQUEST_HEADERS: &str = "authorization, content-type, x-api-key, x-request-id, x-conversation-id, x-opencode-agent, anthropic-version, anthropic-beta, anthropic-dangerous-direct-browser-access, openai-beta, openai-organization, openai-project, x-stainless-arch, x-stainless-lang, x-stainless-os, x-stainless-package-version, x-stainless-runtime, x-stainless-runtime-version, x-stainless-retry-count, x-stainless-timeout, x-stainless-helper-method";
/// Methods advertised on an allowed cross-origin response.
pub const CORS_ALLOWED_METHODS: &str = "GET, POST, DELETE, OPTIONS";
/// Preflight cache lifetime in seconds.
pub const CORS_MAX_AGE: &str = "86400";
/// Response headers a browser may read.
pub const CORS_EXPOSE_HEADERS: &str = "x-request-id, retry-after";

/// Union an existing `vary` value with `value`, preserving order and ignoring
/// case-insensitive duplicates. Mirrors `appendVary()` in `src/server.ts`.
pub fn append_vary(existing: Option<&str>, value: &str) -> String {
    let mut current: Vec<String> = Vec::new();
    let mut append = |raw: &str| {
        for part in raw.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            if current
                .iter()
                .any(|entry| entry.eq_ignore_ascii_case(trimmed))
            {
                continue;
            }
            current.push(trimmed.to_string());
        }
    };
    if let Some(existing) = existing {
        append(existing);
    }
    append(value);
    current.join(", ")
}

/// Attach the CORS headers for an allowed origin.
///
/// `request_origin` is the caller's `Origin` header (if any) and
/// `allowed_origins` is `config.cors_origins`; `"*"` allows every origin and
/// answers with `*`. A disallowed or absent origin leaves the response untouched.
/// `vary` is appended, never overwritten. Returns true when headers were applied.
pub fn apply_cors_headers(
    response_headers: &mut HeaderMap,
    request_origin: Option<&str>,
    allowed_origins: &[String],
) -> bool {
    let Some(origin) = request_origin.filter(|origin| !origin.is_empty()) else {
        return false;
    };
    let allow_any = allowed_origins.iter().any(|allowed| allowed == "*");
    if !allow_any && !allowed_origins.iter().any(|allowed| allowed == origin) {
        return false;
    }
    let allow_origin = if allow_any { "*" } else { origin };
    let Ok(allow_origin_value) = HeaderValue::from_bytes(allow_origin.as_bytes()) else {
        return false;
    };

    let existing_vary: Vec<String> = response_headers
        .get_all(VARY)
        .iter()
        .filter_map(|value| value.to_str().ok().map(str::to_string))
        .collect();
    let vary = if existing_vary.is_empty() {
        append_vary(None, "origin")
    } else {
        append_vary(Some(&existing_vary.join(", ")), "origin")
    };

    response_headers.insert(
        HeaderName::from_static("access-control-allow-origin"),
        allow_origin_value,
    );
    response_headers.insert(
        HeaderName::from_static("access-control-allow-headers"),
        HeaderValue::from_static(CORS_ALLOWED_REQUEST_HEADERS),
    );
    response_headers.insert(
        HeaderName::from_static("access-control-allow-methods"),
        HeaderValue::from_static(CORS_ALLOWED_METHODS),
    );
    response_headers.insert(
        HeaderName::from_static("access-control-max-age"),
        HeaderValue::from_static(CORS_MAX_AGE),
    );
    response_headers.insert(
        HeaderName::from_static("access-control-expose-headers"),
        HeaderValue::from_static(CORS_EXPOSE_HEADERS),
    );
    while response_headers.remove(VARY).is_some() {}
    if let Ok(vary_value) = HeaderValue::from_str(&vary) {
        response_headers.insert(VARY, vary_value);
    }
    true
}

/// True when the request is a CORS preflight the server should answer with 204.
///
/// Only `OPTIONS` with a non-empty `Origin` is a preflight; a disallowed origin
/// still gets the 204 decision without CORS headers, matching `server.ts`.
pub fn is_cors_preflight(method: &str, origin: Option<&str>) -> bool {
    method == "OPTIONS" && origin.is_some_and(|origin| !origin.is_empty())
}

/// True when a caller-supplied request id is safe to echo and log.
pub fn is_valid_request_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

/// Generate a fresh UUID v4 request id.
pub fn generate_request_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Use the caller's `x-request-id` when it is safe, otherwise generate a UUID.
///
/// Duplicate headers are joined the way Node exposes them and therefore fail
/// validation, producing a generated id. The generated value is always UUID v4.
pub fn resolve_request_id(headers: &HeaderMap) -> String {
    match crate::auth::node_header_value(headers, "x-request-id") {
        Some(value) if is_valid_request_id(&value) => value,
        _ => generate_request_id(),
    }
}

// ----------------------------------------------------------- error rendering ---

/// Which wire envelope an error is rendered in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorEnvelope {
    OpenAi,
    Anthropic,
}

/// Everything the error renderer needs from one request/response pair.
#[derive(Debug, Clone, Default)]
pub struct ErrorRenderContext {
    pub method: String,
    pub raw_url: String,
    pub matched_route: Option<String>,
    pub request_id: String,
    pub request_headers: HeaderMap,
    pub existing_headers: HeaderMap,
}

impl ErrorRenderContext {
    pub fn new(
        method: impl Into<String>,
        raw_url: impl Into<String>,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            method: method.into(),
            raw_url: raw_url.into(),
            matched_route: None,
            request_id: request_id.into(),
            request_headers: HeaderMap::new(),
            existing_headers: HeaderMap::new(),
        }
    }

    pub fn with_matched_route(mut self, route: impl Into<String>) -> Self {
        self.matched_route = Some(route.into());
        self
    }

    pub fn with_request_headers(mut self, headers: HeaderMap) -> Self {
        self.request_headers = headers;
        self
    }

    pub fn with_existing_headers(mut self, headers: HeaderMap) -> Self {
        self.existing_headers = headers;
        self
    }

    pub fn with_origin(mut self, origin: &str) -> Self {
        if let Ok(value) = HeaderValue::from_str(origin) {
            self.request_headers.insert("origin", value);
        }
        self
    }
}

/// Framework-level failure input (`FastifyError.statusCode` / `.code`).
#[derive(Debug, Clone, Copy, Default)]
pub struct FrameworkError<'a> {
    pub status: Option<u16>,
    pub code: Option<&'a str>,
}

impl<'a> FrameworkError<'a> {
    pub fn new(status: Option<u16>, code: Option<&'a str>) -> Self {
        Self { status, code }
    }
}

/// A fully rendered error response: status, headers and JSON body.
#[derive(Debug, Clone, PartialEq)]
pub struct RenderedError {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Value,
    pub envelope: ErrorEnvelope,
}

impl RenderedError {
    pub fn body_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.body).unwrap_or_default()
    }

    pub fn body_string(&self) -> String {
        serde_json::to_string(&self.body).unwrap_or_default()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }

    pub fn error_code(&self) -> Option<&str> {
        self.body
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_str)
    }
}

/// Renders gateway errors in the OpenAI or Anthropic envelope, preserving the
/// request id, CORS headers and `retry-after` on every path.
#[derive(Debug, Clone, Default)]
pub struct AppErrorRenderer {
    pub cors_origins: Vec<String>,
}

impl AppErrorRenderer {
    pub fn new(cors_origins: Vec<String>) -> Self {
        Self { cors_origins }
    }

    pub fn from_config(config: &Config) -> Self {
        Self::new(config.cors_origins.clone())
    }

    fn base_headers(&self, ctx: &ErrorRenderContext) -> HeaderMap {
        let mut headers = ctx.existing_headers.clone();
        if !ctx.request_id.is_empty() {
            if let Ok(value) = HeaderValue::from_str(&ctx.request_id) {
                headers.insert(HeaderName::from_static("x-request-id"), value);
            }
        }
        if let Some(origin) = header_value(&ctx.request_headers, "origin") {
            apply_cors_headers(&mut headers, Some(&origin), &self.cors_origins);
        }
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        headers
    }

    fn normal_envelope(ctx: &ErrorRenderContext) -> ErrorEnvelope {
        if classify_path(ctx.matched_route.as_deref(), &ctx.raw_url).anthropic_envelope {
            ErrorEnvelope::Anthropic
        } else {
            ErrorEnvelope::OpenAi
        }
    }

    fn framework_envelope(ctx: &ErrorRenderContext) -> ErrorEnvelope {
        if is_anthropic_framework_target(ctx.matched_route.as_deref(), &ctx.raw_url) {
            ErrorEnvelope::Anthropic
        } else {
            ErrorEnvelope::OpenAi
        }
    }

    fn render_with_envelope(
        &self,
        error: &ApiError,
        ctx: &ErrorRenderContext,
        envelope: ErrorEnvelope,
    ) -> RenderedError {
        let mut headers = self.base_headers(ctx);
        if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
            let seconds = retry_after_ms.div_ceil(1_000);
            if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
                headers.insert(HeaderName::from_static("retry-after"), value);
            }
        }
        let body = match envelope {
            ErrorEnvelope::OpenAi => to_openai_error(error),
            ErrorEnvelope::Anthropic => to_anthropic_error(error),
        };
        RenderedError {
            status: error.status,
            headers,
            body,
            envelope,
        }
    }

    /// Render an ordinary route/hook [`ApiError`]. Envelope selection uses the
    /// exact Anthropic surface only.
    pub fn render_api_error(&self, error: &ApiError, ctx: &ErrorRenderContext) -> RenderedError {
        let envelope = Self::normal_envelope(ctx);
        self.render_with_envelope(error, ctx, envelope)
    }

    /// Render the not-found envelope. The message drops the query string and
    /// uses the raw method/path; envelope selection follows the exact Anthropic
    /// surface (`PathClass::anthropic_envelope`).
    pub fn render_not_found(&self, ctx: &ErrorRenderContext) -> RenderedError {
        let path = ctx.raw_url.split('?').next().unwrap_or("");
        let error = ApiError::not_found(format!("No route for {} {path}.", ctx.method));
        self.render_api_error(&error, ctx)
    }

    /// Render a schema-validation failure: stable 400 `invalid_request` with the
    /// validation message and optional parameter path preserved.
    pub fn render_validation_error(
        &self,
        message: &str,
        param: Option<&str>,
        ctx: &ErrorRenderContext,
    ) -> RenderedError {
        let error = ApiError::new(
            400,
            ErrorKind::InvalidRequestError,
            message,
            ApiErrorOptions {
                code: Some("invalid_request".to_string()),
                param: param.map(str::to_string),
                ..ApiErrorOptions::default()
            },
        );
        self.render_api_error(&error, ctx)
    }

    /// Render any non-framework error (ApiError passes through; abort becomes
    /// 499; everything else becomes a hidden 500 internal error).
    pub fn render_internal_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        ctx: &ErrorRenderContext,
    ) -> RenderedError {
        let api_error = to_api_error(error, "Internal server error while handling the request.");
        self.render_api_error(&api_error, ctx)
    }

    /// Render a framework/malformed-request rejection.
    ///
    /// A 4xx status is kept, any other status clamps to 400; the framework code
    /// stays branchable but its message is replaced with the stable gateway
    /// message. The failed-auth throttle hook runs after the status/code
    /// mapping and can replace the error with its own 429 (with `retry-after`).
    /// Envelope selection uses the framework-target rule (exact Anthropic
    /// surface or a malformed raw target under the Anthropic segments).
    #[allow(clippy::result_large_err)]
    pub fn render_framework_error<F>(
        &self,
        input: FrameworkError<'_>,
        ctx: &ErrorRenderContext,
        charge_failed_auth: F,
    ) -> RenderedError
    where
        F: FnOnce() -> Result<(), ApiError>,
    {
        let status = match input.status {
            Some(status) if (400..500).contains(&status) => status,
            _ => 400,
        };
        let mut api_error = ApiError::new(
            status,
            ErrorKind::InvalidRequestError,
            "The request could not be processed.",
            ApiErrorOptions {
                code: Some(input.code.unwrap_or("invalid_request").to_string()),
                ..ApiErrorOptions::default()
            },
        );
        if let Err(charge) = charge_failed_auth() {
            api_error = charge;
        }
        let envelope = Self::framework_envelope(ctx);
        self.render_with_envelope(&api_error, ctx, envelope)
    }

    /// Convenience around [`Self::render_framework_error`] that charges the
    /// failed-authentication limiter for `client_ip`.
    #[allow(clippy::result_large_err)]
    pub fn render_framework_error_with_limiters(
        &self,
        input: FrameworkError<'_>,
        ctx: &ErrorRenderContext,
        limiters: &crate::http::rate_limit::RateLimiters,
        client_ip: &str,
    ) -> RenderedError {
        self.render_framework_error(input, ctx, || {
            crate::http::rate_limit::charge_failed_auth(limiters, client_ip)
        })
    }
}

// ------------------------------------------------------- metrics close fallback ---

/// Route label shared by every unmatched/malformed request.
pub const UNMATCHED_ROUTE: &str = "unmatched";

/// Status reported when a connection dies before a response head was sent.
pub fn close_fallback_status(headers_sent: bool, response_status: u16) -> u16 {
    if headers_sent {
        response_status
    } else {
        499
    }
}

/// One-shot request metrics recorder, mirroring `recordRequestMetrics()` plus
/// the `close` fallback: the first exit (response finish or socket close) wins,
/// so a completed request is counted exactly once, a routed socket that dies
/// before headers is recorded as `499`, and a request the router never
/// dispatched is recorded as `unmatched`/`400` instead of disappearing.
#[derive(Clone)]
pub struct HttpMetricsRecorder {
    metrics: Metrics,
    accounted: Arc<AtomicBool>,
}

impl HttpMetricsRecorder {
    pub fn new(metrics: &Metrics) -> Self {
        Self {
            metrics: metrics.clone(),
            accounted: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn is_accounted(&self) -> bool {
        self.accounted.load(Ordering::SeqCst)
    }

    /// Record the normal response exit. Returns false when already accounted.
    pub fn record(&self, method: &str, route: &str, status: u16, elapsed_seconds: f64) -> bool {
        if self.accounted.swap(true, Ordering::SeqCst) {
            return false;
        }
        let status_text = status.to_string();
        let labels = [
            ("method", method),
            ("route", route),
            ("status", status_text.as_str()),
        ];
        self.metrics.http_requests.inc(&labels, 1.0);
        if elapsed_seconds.is_finite() {
            self.metrics.http_duration.observe(&labels, elapsed_seconds);
        }
        true
    }

    /// Record the socket-close fallback for a request that reached a route: an
    /// unfinished response without a head is `499`; a head that was sent keeps
    /// its real status.
    ///
    /// A request the router never dispatched has no route label. Both the
    /// close fallback and `frameworkErrors` count it as `unmatched`/`400`
    /// (never `499`), matching the one sentinel pair the TS `onRequest` close
    /// listener uses.
    pub fn record_close_fallback(
        &self,
        method: &str,
        route: Option<&str>,
        headers_sent: bool,
        response_status: u16,
        elapsed_seconds: f64,
    ) -> bool {
        let Some(route) = route.filter(|route| !route.is_empty()) else {
            return self.record(method, UNMATCHED_ROUTE, 400, elapsed_seconds);
        };
        self.record(
            method,
            route,
            close_fallback_status(headers_sent, response_status),
            elapsed_seconds,
        )
    }

    /// Record a router/framework rejection before routing (`unmatched` route).
    pub fn record_unmatched(&self, method: &str, status: u16, elapsed_seconds: f64) -> bool {
        self.record(method, UNMATCHED_ROUTE, status, elapsed_seconds)
    }
}
