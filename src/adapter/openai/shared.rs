//! Helpers shared by the OpenAI-shaped surfaces.
//!
//! Port of `src/adapter/openai/shared.ts`: error frames, finish/usage mapping,
//! the `x_opencode` extension, generation-knob reporting and request helpers.

#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

use crate::adapter::common::http::header_value;
use crate::adapter::common::usage::openai_token_totals;
use crate::adapter::openai::sse_support::open_sse_response;
use crate::auth::{request_key_fingerprint, AuthOutcome};
use crate::config::Config;
use crate::context::AppContext;
use crate::context::RequestId;
use crate::errors::{to_openai_error, ApiError, ApiErrorOptions, ErrorKind};
use crate::http::disconnect::{ConnectionLifecycle, DisconnectEvents};
use crate::http::resolve_request_id;
use crate::http::sse::{
    sse_writer_options, ChannelSseTransport, ChannelSseTransportOptions, SseWriter,
};
use crate::logger::LogFields;
use crate::types::{CollectedCompletion, FinishReason, InternalMessage, MessageRole, Usage};

/// Generation knobs the gateway records but cannot apply, in stable order.
pub const UNAPPLIED_ORDER: [&str; 10] = [
    "temperature",
    "top_p",
    "presence_penalty",
    "frequency_penalty",
    "seed",
    "logit_bias",
    "max_tokens",
    "max_completion_tokens",
    "max_output_tokens",
    "service_tier",
];

/// Unix seconds, the unit OpenAI's `created`/`created_at` fields use.
pub fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// Per-turn spend, only when it is a finite positive number.
pub fn completion_cost(cost: Option<f64>) -> Option<f64> {
    cost.filter(|value| value.is_finite() && *value > 0.0)
}

/// Drop undeclared top-level fields, matching zod's default `.strip()`.
pub fn retain_declared(object: &mut Map<String, Value>, declared: &[&str]) {
    let keep: std::collections::HashSet<&str> = declared.iter().copied().collect();
    object.retain(|key, _| keep.contains(key.as_str()));
}

/// Build an `ApiError` with the documented validation code/param.
pub fn invalid_request(message: impl Into<String>, param: Option<&str>) -> ApiError {
    ApiError::new(
        400,
        ErrorKind::InvalidRequestError,
        message,
        ApiErrorOptions {
            code: Some("invalid_request".to_string()),
            param: param.map(str::to_string),
            ..ApiErrorOptions::default()
        },
    )
}

/// Reject a field the gateway accepts for compatibility but cannot honour.
pub fn reject_unsupported(param: &str, reason: &str) -> ApiError {
    ApiError::new(
        400,
        ErrorKind::InvalidRequestError,
        format!("`{param}` is not supported: {reason}."),
        ApiErrorOptions {
            code: Some("unsupported_parameter".to_string()),
            param: Some(param.to_string()),
            ..ApiErrorOptions::default()
        },
    )
}

/// Surrogate error for a turn the upstream ended with `finishReason: "error"`.
pub fn failed_turn_error() -> ApiError {
    ApiError::new(
        502,
        ErrorKind::UpstreamError,
        "The upstream completion ended with an error.",
        ApiErrorOptions::default(),
    )
}

/// Accounting reported before a terminal stream error.
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenAiErrorMetadata {
    pub usage: Option<Usage>,
    pub cost: Option<f64>,
}

/// The `x_opencode` extension carried beside the OpenAI `error` object.
pub fn openai_error_extension(metadata: &OpenAiErrorMetadata) -> Option<Value> {
    let cost = completion_cost(metadata.cost);
    if metadata.usage.is_none() && cost.is_none() {
        return None;
    }
    let mut object = Map::new();
    if let Some(usage) = metadata.usage.as_ref() {
        object.insert("usage".to_string(), openai_usage(usage));
    }
    if let Some(cost) = cost {
        object.insert("cost".to_string(), json!(cost));
    }
    Some(Value::Object(object))
}

/// Build an in-stream OpenAI error frame.
pub fn openai_error_frame(error: &ApiError, metadata: &OpenAiErrorMetadata) -> Value {
    let mut body = to_openai_error(error);
    if let Some(object) = body.as_object_mut() {
        if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
            object.insert("retry_after_ms".to_string(), json!(retry_after_ms));
        }
        if let Some(extension) = openai_error_extension(metadata) {
            object.insert("x_opencode".to_string(), extension);
        }
    }
    body
}

/// Map the internal usage onto OpenAI's shape.
pub fn openai_usage(usage: &Usage) -> Value {
    let totals = openai_token_totals(usage);
    json!({
        "prompt_tokens": totals.prompt_tokens,
        "completion_tokens": totals.completion_tokens,
        "total_tokens": totals.total_tokens,
        "completion_tokens_details": { "reasoning_tokens": usage.reasoning_tokens },
        "prompt_tokens_details": { "cached_tokens": usage.cache_read_tokens },
    })
}

/// Map the internal finish reason onto the OpenAI wire value.
pub fn map_finish_reason(reason: FinishReason) -> &'static str {
    match reason {
        FinishReason::Length => "length",
        FinishReason::ToolCalls => "tool_calls",
        FinishReason::ContentFilter => "content_filter",
        FinishReason::Stop | FinishReason::Error | FinishReason::Cancelled => "stop",
    }
}

/// True when `modalities` asks for text output only.
fn is_text_only_modalities(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|items| items.len() == 1 && items[0].as_str() == Some("text"))
}

/// True when it is present and not JS `false`/`0`.
fn logprobs_requested(value: &Value) -> bool {
    match value {
        Value::Bool(false) => false,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::Null => false,
        _ => true,
    }
}

/// Reject every request field that changes the response shape but cannot be
/// honoured. `stop` and the generation knobs are handled elsewhere.
pub fn assert_honoured_parameters(body: &Value) -> Result<(), ApiError> {
    let Some(object) = body.as_object() else {
        return Ok(());
    };
    let present = |key: &str| object.get(key).filter(|value| !value.is_null());
    if present("top_logprobs").is_some() {
        return Err(reject_unsupported(
            "top_logprobs",
            "the gateway cannot return token log probabilities",
        ));
    }
    if let Some(value) = present("logprobs") {
        if logprobs_requested(value) {
            return Err(reject_unsupported(
                "logprobs",
                "the gateway cannot return token log probabilities",
            ));
        }
    }
    if let Some(value) = present("modalities") {
        if value.is_array() && !is_text_only_modalities(value) {
            return Err(reject_unsupported(
                "modalities",
                "this gateway returns text only",
            ));
        }
    }
    if present("audio").is_some() {
        return Err(reject_unsupported(
            "audio",
            "this gateway cannot return audio output",
        ));
    }
    if present("prediction").is_some() {
        return Err(reject_unsupported(
            "prediction",
            "predicted outputs cannot be passed to the OpenCode runtime",
        ));
    }
    if let Some(value) = present("store") {
        if value.as_bool() == Some(true) {
            return Err(reject_unsupported(
                "store",
                "the gateway keeps no response store",
            ));
        }
    }
    if present("web_search_options").is_some() {
        return Err(reject_unsupported(
            "web_search_options",
            "the gateway cannot run provider-side web search",
        ));
    }
    if let Some(value) = present("functions") {
        if value.as_array().is_some_and(|items| !items.is_empty()) {
            return Err(reject_unsupported(
                "functions",
                "legacy `functions` are not supported; declare `tools` instead",
            ));
        }
    }
    if let Some(value) = present("function_call") {
        if value.as_str() != Some("none") {
            return Err(reject_unsupported(
                "function_call",
                "legacy `function_call` is not supported; use `tool_choice` instead",
            ));
        }
    }
    if present("best_of").is_some() {
        return Err(reject_unsupported(
            "best_of",
            "the gateway produces exactly one completion per request",
        ));
    }
    if present("suffix").is_some() {
        return Err(reject_unsupported(
            "suffix",
            "the OpenCode runtime cannot insert a suffix",
        ));
    }
    Ok(())
}

/// Request fields that were supplied but could not be applied.
pub fn unapplied_parameters(body: &Value) -> Vec<&'static str> {
    let Some(object) = body.as_object() else {
        return Vec::new();
    };
    UNAPPLIED_ORDER
        .iter()
        .copied()
        .filter(|param| object.get(*param).is_some_and(|value| !value.is_null()))
        .collect()
}

/// Reject media content parts on a role that cannot carry them.
pub fn assert_media_role(
    role: MessageRole,
    media_count: usize,
    param: &str,
) -> Result<(), ApiError> {
    if media_count == 0 || role == MessageRole::User {
        return Ok(());
    }
    let label = match role {
        MessageRole::System => "system",
        MessageRole::Developer => "developer",
        MessageRole::User => "user",
        MessageRole::Assistant => "assistant",
        MessageRole::Tool => "tool",
    };
    Err(invalid_request(
        format!("Media content parts are only supported on `user` messages (received a `{label}` message)."),
        Some(param),
    ))
}

/// Both OpenAI completion surfaces produce one choice per request.
pub fn assert_single_completion(n: Option<f64>) -> Result<(), ApiError> {
    if let Some(value) = n {
        if value != 1.0 {
            return Err(invalid_request(
                "Only `n: 1` is supported by this gateway.",
                Some("n"),
            ));
        }
    }
    Ok(())
}

/// True when a normalised message carries something the upstream prompt can use.
pub fn has_renderable_content(message: &InternalMessage) -> bool {
    !message.text.trim().is_empty()
        || message
            .attachments
            .as_ref()
            .is_some_and(|attachments| !attachments.is_empty())
        || message
            .tool_calls
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
        || message.tool_call_id.is_some()
}

/// OpenAI audio format short names or full MIME types normalised to MIME.
pub fn audio_mime(format: Option<&str>) -> String {
    let Some(format) = format else {
        return "audio/wav".to_string();
    };
    let trimmed = format.trim();
    if trimmed.is_empty() {
        return "audio/wav".to_string();
    }
    let token = trimmed.to_lowercase();
    if token.contains('/') {
        return token;
    }
    let mapped = match token.as_str() {
        "wav" | "wave" => "audio/wav",
        "mp3" | "mpeg" => "audio/mpeg",
        "m4a" | "mp4" => "audio/mp4",
        "webm" => "audio/webm",
        "ogg" | "opus" => "audio/ogg",
        "flac" => "audio/flac",
        "aac" => "audio/aac",
        "pcm" => "audio/pcm",
        other => return format!("audio/{other}"),
    };
    mapped.to_string()
}

/// Native OpenCode activity as a non-standard `x_opencode` extension object.
pub fn open_code_extension(
    collected: &CollectedCompletion,
    unapplied: &[&str],
    stop: &[String],
) -> Value {
    let cost = completion_cost(collected.cost);
    let mut object = Map::new();
    object.insert("session_id".to_string(), json!(collected.session_id));
    object.insert("agent".to_string(), json!(collected.agent));
    object.insert("variant".to_string(), json!(collected.variant));
    object.insert(
        "reused_session".to_string(),
        json!(collected.reused_session),
    );
    object.insert(
        "interrupted".to_string(),
        json!(collected.finish_reason == FinishReason::Cancelled),
    );
    object.insert(
        "reasoning".to_string(),
        json!({ "enabled": collected.reasoning_enabled, "note": collected.note }),
    );
    object.insert(
        "native_tool_calls".to_string(),
        json!(collected.native_tools),
    );
    if let Some(fallback_from) = &collected.fallback_from {
        object.insert("fallback_from".to_string(), json!(fallback_from));
    }
    if let Some(attempts) = collected.fallback_attempts {
        object.insert("fallback_attempts".to_string(), json!(attempts));
    }
    if let Some(cost) = cost {
        object.insert("cost".to_string(), json!(cost));
    }
    if !stop.is_empty() {
        object.insert("stop".to_string(), json!(stop));
    }
    if !unapplied.is_empty() {
        object.insert("unapplied".to_string(), json!(unapplied));
    }
    Value::Object(object)
}

/// Streamed twin of [`open_code_extension`].
pub fn stream_open_code_extension(
    unapplied: &[&str],
    cost: Option<f64>,
    stop: &[String],
    finish_reason: FinishReason,
    fallback_from: Option<&str>,
    fallback_attempts: Option<u32>,
) -> Option<Value> {
    let interrupted = finish_reason == FinishReason::Cancelled;
    let cost = completion_cost(cost);
    if unapplied.is_empty()
        && cost.is_none()
        && stop.is_empty()
        && !interrupted
        && fallback_from.is_none()
        && fallback_attempts.is_none()
    {
        return None;
    }
    let mut object = Map::new();
    if interrupted {
        object.insert("interrupted".to_string(), json!(true));
    }
    if let Some(fallback_from) = fallback_from {
        object.insert("fallback_from".to_string(), json!(fallback_from));
    }
    if let Some(attempts) = fallback_attempts {
        object.insert("fallback_attempts".to_string(), json!(attempts));
    }
    if let Some(cost) = cost {
        object.insert("cost".to_string(), json!(cost));
    }
    if !stop.is_empty() {
        object.insert("stop".to_string(), json!(stop));
    }
    if !unapplied.is_empty() {
        object.insert("unapplied".to_string(), json!(unapplied));
    }
    Some(Value::Object(object))
}

/// UTF-16 code-unit length, the unit JavaScript's `String.length` measures.
pub fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Slice a string from a UTF-16 code-unit offset, as `String.prototype.slice`
/// does. Offsets beyond the end yield the empty string.
pub fn utf16_suffix(text: &str, offset: usize) -> String {
    let units: Vec<u16> = text.encode_utf16().collect();
    if offset >= units.len() {
        return String::new();
    }
    String::from_utf16_lossy(&units[offset..])
}

// ------------------------------------------------------------- HTTP helpers ---

/// Render an error as the OpenAI envelope with a real HTTP status.
pub fn error_response(error: &ApiError) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(error.status).unwrap_or(StatusCode::BAD_REQUEST));
    if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
        let seconds = retry_after_ms.div_ceil(1_000);
        if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
            builder = builder.header(RETRY_AFTER, value);
        }
    }
    let body = to_openai_error(error);
    builder
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(serde_json::to_vec(&body).unwrap_or_default()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Emit the central error log events for an adapter-returned [`ApiError`].
///
/// Mirrors `src/server.ts`'s `setErrorHandler`:
/// - status >= 500: error `{ err, code }` logged as `request failed`;
/// - status 401: warn `{ requestId, method, route }` as an authentication
///   rejection (the auth middleware normally owns the 401 path);
/// - every other 4xx: debug `{ code, message }` logged as `request rejected`.
///
/// Every event carries `reqId`, the child binding Fastify's `request.log` adds.
pub fn log_error(ctx: &AppContext, meta: &RequestMeta, route: &str, error: &ApiError) {
    if error.status >= 500 {
        ctx.log.error(
            LogFields::new()
                .string("reqId", meta.request_id.clone())
                .err(error)
                .string("code", error.code.clone()),
            "request failed",
        );
    } else if error.status == 401 {
        ctx.log.warn(
            LogFields::new()
                .string("reqId", meta.request_id.clone())
                .string("requestId", meta.request_id.clone())
                .string("method", meta.method.clone())
                .string("route", route.to_string()),
            "request rejected: authentication failed",
        );
    } else {
        ctx.log.debug(
            LogFields::new()
                .string("reqId", meta.request_id.clone())
                .string("code", error.code.clone())
                .string("message", error.message.clone()),
            "request rejected",
        );
    }
}

/// Log an adapter error through the central vocabulary and render its envelope.
pub fn error_response_with_log(
    ctx: &AppContext,
    meta: &RequestMeta,
    route: &str,
    error: &ApiError,
) -> Response {
    log_error(ctx, meta, route, error);
    error_response(error)
}

/// Render a JSON body with the documented content type.
pub fn json_response(status: u16, body: &Value) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(serde_json::to_vec(body).unwrap_or_default()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Error code Fastify uses for a malformed JSON body.
const INVALID_JSON_CODE: &str = "FST_ERR_CTP_INVALID_JSON_BODY";
/// Error code Fastify uses for a body over the configured limit.
const BODY_TOO_LARGE_CODE: &str = "FST_ERR_CTP_BODY_TOO_LARGE";
/// Error code Fastify uses for an unsupported or missing content type with a body.
const INVALID_MEDIA_TYPE_CODE: &str = "FST_ERR_CTP_INVALID_MEDIA_TYPE";
/// Error code Fastify uses for an empty application/json body.
const EMPTY_JSON_BODY_CODE: &str = "FST_ERR_CTP_EMPTY_JSON_BODY";

fn framework_error(code: &str, status: u16) -> ApiError {
    ApiError::new(
        status,
        ErrorKind::InvalidRequestError,
        "The request could not be processed.",
        ApiErrorOptions {
            code: Some(code.to_string()),
            ..ApiErrorOptions::default()
        },
    )
}

/// Read and parse a JSON request body with Fastify-compatible framing.
///
/// Reproduces the content-type parsers and body reader the oracle gets from
/// Fastify:
/// - `application/json` (parameters ignored, case-insensitive) parses JSON; an
///   empty body is `400 FST_ERR_CTP_EMPTY_JSON_BODY`, malformed JSON is
///   `400 FST_ERR_CTP_INVALID_JSON_BODY`, and a body over `limit` bytes is
///   `413 FST_ERR_CTP_BODY_TOO_LARGE`;
/// - `text/plain` yields a string (possibly empty);
/// - any other content type, or a body sent without one, is
///   `415 FST_ERR_CTP_INVALID_MEDIA_TYPE`;
/// - no content type and no bytes is `None` (an absent body), distinct from an
///   explicit JSON `null` which is `Some(Value::Null)`;
/// - a present but empty/whitespace `Content-Type` header is unsupported media
///   type even for an empty body;
/// - a body-stream/connection error becomes an internal error instead of being
///   misreported as an oversized body.
///
/// Task 18 can reuse this helper for any route that parses a JSON body, so the
/// framework error codes and messages stay identical across the binary.
pub async fn read_json_body(request: Request, limit: u64) -> Result<Option<Value>, ApiError> {
    let has_content_type = request
        .headers()
        .get_all("content-type")
        .iter()
        .next()
        .is_some();
    let content_type = header_value(request.headers(), "content-type");
    let media_type = content_type
        .as_deref()
        .map(|value| value.split(';').next().unwrap_or("").trim().to_lowercase())
        .unwrap_or_default();
    enum Parser {
        None,
        Json,
        Text,
    }
    let parser = if !has_content_type {
        Parser::None
    } else {
        match media_type.as_str() {
            "application/json" => Parser::Json,
            "text/plain" => Parser::Text,
            _ => return Err(framework_error(INVALID_MEDIA_TYPE_CODE, 415)),
        }
    };

    let mut stream = request.into_body().into_data_stream();
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut buffer: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let bytes = match chunk {
            Ok(bytes) => bytes,
            Err(error) => {
                return Err(ApiError::internal(
                    "Internal server error while handling the request.",
                )
                .with_details(json!({ "reason": error.to_string() })));
            }
        };
        if bytes.is_empty() {
            continue;
        }
        if matches!(parser, Parser::None) {
            return Err(framework_error(INVALID_MEDIA_TYPE_CODE, 415));
        }
        if buffer.len().saturating_add(bytes.len()) > limit {
            return Err(framework_error(BODY_TOO_LARGE_CODE, 413));
        }
        buffer.extend_from_slice(&bytes);
    }
    match parser {
        Parser::None => Ok(None),
        Parser::Text => Ok(Some(Value::String(
            String::from_utf8_lossy(&buffer).into_owned(),
        ))),
        Parser::Json => {
            if buffer.is_empty() {
                return Err(framework_error(EMPTY_JSON_BODY_CODE, 400));
            }
            let slice = buffer.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(&buffer);
            serde_json::from_slice(slice)
                .map(Some)
                .map_err(|_| framework_error(INVALID_JSON_CODE, 400))
        }
    }
}

/// Headers, request id, key fingerprint and auth identity for one request.
#[derive(Clone)]
pub struct RequestMeta {
    pub headers: axum::http::HeaderMap,
    pub method: String,
    pub request_id: String,
    pub key_fingerprint: String,
    /// Optional per-request connection lifecycle installed by the server
    /// middleware, used to cancel media fetches and completion turns when the
    /// caller disconnects.
    pub disconnect: Option<Arc<dyn DisconnectEvents>>,
}

impl RequestMeta {
    /// Snapshot request metadata before the body is consumed.
    pub fn from_request(request: &Request) -> Self {
        let headers = request.headers().clone();
        let auth = request.extensions().get::<AuthOutcome>();
        let disconnect: Option<Arc<dyn DisconnectEvents>> =
            if let Some(lifecycle) = request.extensions().get::<ConnectionLifecycle>() {
                Some(Arc::new(lifecycle.clone()))
            } else if let Some(lifecycle) = request.extensions().get::<Arc<ConnectionLifecycle>>() {
                Some(lifecycle.clone() as Arc<dyn DisconnectEvents>)
            } else {
                None
            };
        let request_id = request
            .extensions()
            .get::<RequestId>()
            .filter(|id| !id.0.is_empty())
            .map(|id| id.0.clone())
            .unwrap_or_else(|| resolve_request_id(&headers));
        let method = request.method().as_str().to_string();
        let key_fingerprint = request_key_fingerprint(auth).to_string();
        Self {
            headers,
            method,
            request_id,
            key_fingerprint,
            disconnect,
        }
    }

    pub fn header(&self, name: &str) -> Option<String> {
        header_value(&self.headers, name)
    }
}

// ---------------------------------------------------------- SSE primitives ---

/// Create the SSE writer/transport/body triple for a streaming route.
pub fn create_sse(
    ctx: &AppContext,
) -> (
    SseWriter,
    Arc<ChannelSseTransport>,
    crate::http::sse::SseBodyStream,
) {
    let (transport, body) = ChannelSseTransport::new(ChannelSseTransportOptions::default());
    let writer = SseWriter::new(transport.clone(), sse_writer_options(&ctx.config));
    (writer, transport, body)
}

/// Commit the SSE head and wrap the body stream in an HTTP response.
pub fn commit_sse(
    writer: &SseWriter,
    transport: &Arc<ChannelSseTransport>,
    body: crate::http::sse::SseBodyStream,
) -> Response {
    writer.head();
    open_sse_response(transport, body)
}

/// Helper for the module-private SSE support.
pub fn sse_writer_options_for(config: &Config) -> crate::http::sse::SseWriterOptions {
    sse_writer_options(config)
}
