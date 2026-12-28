//! Error taxonomy shared by every API surface.
//!
//! `ApiError` is produced anywhere in the gateway and rendered by the surface
//! adapters into the wire format the caller expects (OpenAI or Anthropic).
//! The mapping is a direct port of `src/errors.ts` and the upstream error
//! parsing in `src/upstream/client.ts`.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

/// Longest `Retry-After` hint honoured from a proxy header.
const MAX_RETRY_AFTER_MS: u64 = 24 * 60 * 60 * 1_000;

/// Characters of the raw upstream body retained for logging.
const UPSTREAM_BODY_LIMIT: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    InvalidRequestError,
    AuthenticationError,
    PermissionError,
    NotFoundError,
    RateLimitError,
    UpstreamError,
    TimeoutError,
    OverloadedError,
    InternalError,
    NotImplementedError,
}

impl ErrorKind {
    /// Wire spelling shared by the OpenAI `code` default and Anthropic `type`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequestError => "invalid_request_error",
            Self::AuthenticationError => "authentication_error",
            Self::PermissionError => "permission_error",
            Self::NotFoundError => "not_found_error",
            Self::RateLimitError => "rate_limit_error",
            Self::UpstreamError => "upstream_error",
            Self::TimeoutError => "timeout_error",
            Self::OverloadedError => "overloaded_error",
            Self::InternalError => "internal_error",
            Self::NotImplementedError => "not_implemented_error",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Optional fields accepted by [`ApiError::new`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorOptions {
    /// Value reported in the OpenAI `code` field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Parameter that caused the failure, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param: Option<String>,
    /// HTTP status forwarded from the upstream provider, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<u16>,
    /// Raw upstream body, retained for logging (first 500 characters).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_body: Option<String>,
    /// Milliseconds the caller should wait before retrying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// Extra detail attached to the error. Never serialised on the wire and
    /// never logged (the logger redacts it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// Error carried through the whole gateway.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiError {
    pub status: u16,
    pub kind: ErrorKind,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub param: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl ApiError {
    /// Construct an error with an explicit status, kind and options bag.
    pub fn new(
        status: u16,
        kind: ErrorKind,
        message: impl Into<String>,
        options: ApiErrorOptions,
    ) -> Self {
        let code = options.code.unwrap_or_else(|| kind.as_str().to_string());
        Self {
            status,
            kind,
            code,
            message: message.into(),
            param: options.param,
            upstream_status: options.upstream_status,
            retry_after_ms: options.retry_after_ms,
            upstream_body: options.upstream_body,
            details: options.details,
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(
            400,
            ErrorKind::InvalidRequestError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(
            401,
            ErrorKind::AuthenticationError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(
            403,
            ErrorKind::PermissionError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(
            404,
            ErrorKind::NotFoundError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn not_implemented(message: impl Into<String>) -> Self {
        Self::new(
            501,
            ErrorKind::NotImplementedError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(
            504,
            ErrorKind::TimeoutError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(
            500,
            ErrorKind::InternalError,
            message,
            ApiErrorOptions::default(),
        )
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(
            503,
            ErrorKind::OverloadedError,
            message,
            ApiErrorOptions::default(),
        )
    }

    /// Override the reported OpenAI `code` field.
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = code.into();
        self
    }

    pub fn with_param(mut self, param: impl Into<String>) -> Self {
        self.param = Some(param.into());
        self
    }

    pub fn with_upstream_status(mut self, status: u16) -> Self {
        self.upstream_status = Some(status);
        self
    }

    pub fn with_upstream_body(mut self, body: impl Into<String>) -> Self {
        self.upstream_body = Some(body.into());
        self
    }

    pub fn with_retry_after_ms(mut self, retry_after_ms: u64) -> Self {
        self.retry_after_ms = Some(retry_after_ms);
        self
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

/// Wire representation accepted when deserialising a fixture event.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiErrorWire {
    status: u16,
    kind: ErrorKind,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    message: String,
    #[serde(default)]
    param: Option<String>,
    #[serde(default)]
    upstream_status: Option<u16>,
    #[serde(default)]
    retry_after_ms: Option<u64>,
    #[serde(default)]
    upstream_body: Option<String>,
    #[serde(default)]
    details: Option<Value>,
}

impl<'de> Deserialize<'de> for ApiError {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = ApiErrorWire::deserialize(deserializer)?;
        let code = wire.code.unwrap_or_else(|| wire.kind.as_str().to_string());
        Ok(Self {
            status: wire.status,
            kind: wire.kind,
            code,
            message: wire.message,
            param: wire.param,
            upstream_status: wire.upstream_status,
            retry_after_ms: wire.retry_after_ms,
            upstream_body: wire.upstream_body,
            details: wire.details,
        })
    }
}

/// Marker error for an aborted operation, mirroring the TypeScript
/// `value.name === "AbortError"` branch in `toApiError()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbortError;

impl fmt::Display for AbortError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AbortError")
    }
}

impl std::error::Error for AbortError {}

fn openai_error_type(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::InvalidRequestError
        | ErrorKind::AuthenticationError
        | ErrorKind::PermissionError
        | ErrorKind::NotFoundError
        | ErrorKind::NotImplementedError => "invalid_request_error",
        ErrorKind::RateLimitError => "rate_limit_error",
        ErrorKind::UpstreamError
        | ErrorKind::TimeoutError
        | ErrorKind::OverloadedError
        | ErrorKind::InternalError => "api_error",
    }
}

fn anthropic_error_type(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::InvalidRequestError | ErrorKind::NotImplementedError => "invalid_request_error",
        ErrorKind::AuthenticationError => "authentication_error",
        ErrorKind::PermissionError => "permission_error",
        ErrorKind::NotFoundError => "not_found_error",
        ErrorKind::RateLimitError => "rate_limit_error",
        ErrorKind::UpstreamError | ErrorKind::InternalError => "api_error",
        ErrorKind::TimeoutError => "timeout_error",
        ErrorKind::OverloadedError => "overloaded_error",
    }
}

/// Serialised shape used by the OpenAI-compatible error body.
///
/// `code` is always the error's string code and `param` is `null` when unset,
/// matching the TypeScript `code ?? null` / `param ?? null` fields.
pub fn to_openai_error(error: &ApiError) -> Value {
    json!({
        "error": {
            "message": error.message,
            "type": openai_error_type(error.kind),
            "code": error.code,
            "param": error.param,
        }
    })
}

/// Serialised shape used by the Anthropic-compatible error body.
pub fn to_anthropic_error(error: &ApiError) -> Value {
    json!({
        "type": "error",
        "error": {
            "type": anthropic_error_type(error.kind),
            "message": error.message,
        }
    })
}

#[derive(Debug, Default)]
struct ErrorEnvelope {
    error_type: Option<String>,
    message: Option<String>,
    retry_after_ms: Option<f64>,
}

/// Validate the fields of an untrusted upstream error body.
///
/// Only non-empty string discriminators, string messages and a finite positive
/// `retryAfterMs` are forwarded, matching `validatedErrorEnvelope()` in the
/// TypeScript client. `_tag` wins over `type` because the upstream has used
/// both spellings for the same field.
fn validated_error_envelope(body: &str) -> ErrorEnvelope {
    let Ok(Value::Object(envelope)) = serde_json::from_str::<Value>(body) else {
        return ErrorEnvelope::default();
    };
    let error_type = envelope
        .get("_tag")
        .and_then(Value::as_str)
        .filter(|tag| !tag.is_empty())
        .or_else(|| {
            envelope
                .get("type")
                .and_then(Value::as_str)
                .filter(|tag| !tag.is_empty())
        })
        .map(str::to_owned);
    let message = envelope
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let retry_after_ms = envelope
        .get("retryAfterMs")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value > 0.0);
    ErrorEnvelope {
        error_type,
        message,
        retry_after_ms,
    }
}

fn truncate_body(body: &str) -> String {
    body.chars().take(UPSTREAM_BODY_LIMIT).collect()
}

fn canonical_reason(status: u16) -> &'static str {
    reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|status| status.canonical_reason())
        .unwrap_or("")
}

fn is_caller_fault(status: Option<u16>) -> bool {
    matches!(status, Some(status) if (400..500).contains(&status) && status != 408 && status != 429)
}

/// Translate an upstream error response into an [`ApiError`].
///
/// `status` accepts either a `u16` or `Option<u16>`; `None` models an upstream
/// structured error that carried no HTTP status. `content_type` is accepted
/// for parity with the HTTP layer but, like the Node client's `safeParse`, the
/// body is parsed as JSON regardless of its content type. `retry_after_header`
/// is the raw `Retry-After` header value, used only when the body supplied no
/// hint.
///
/// Mapping matches `fromUpstreamError()` plus the Node client's HTTP wrapper:
/// - 401/403 -> 502 `upstream_error` with the rejection prefix;
/// - 429, `provider.free-limit`, `provider.rate-limit` -> 429 `rate_limit_error`;
/// - 502/503/504 -> 503 `overloaded_error`;
/// - 404 stays 404 `not_found_error` (needed for stale-session replay);
/// - other 4xx except 408/429 -> 400 `invalid_request_error`;
/// - `provider.unavailable` / `provider.not-found` -> 503 `overloaded_error`;
/// - everything else -> 502 `upstream_error`.
pub fn from_upstream_error<S: Into<Option<u16>>>(
    status: S,
    content_type: &str,
    body: &str,
    retry_after_header: Option<&str>,
) -> ApiError {
    // The Node client parses every error body with JSON.parse regardless of
    // Content-Type, so a mislabelled envelope still maps by its discriminator.
    let _ = content_type;
    let status = status.into();
    let parsed = validated_error_envelope(body);
    let upstream_body = truncate_body(body);
    let fallback_message = if upstream_body.is_empty() {
        status.map(canonical_reason).unwrap_or("").to_string()
    } else {
        upstream_body.clone()
    };
    let raw_message = parsed.message.unwrap_or(fallback_message);
    let trimmed = raw_message.trim();
    let message = if trimmed.is_empty() {
        "OpenCode upstream request failed.".to_string()
    } else {
        trimmed.to_string()
    };

    // The HTTP wrapper supplies `http_<status>` when the body had no
    // discriminator; event payloads without either keep `upstream_error`.
    let error_type = parsed
        .error_type
        .or_else(|| status.map(|status| format!("http_{status}")));
    let retry_after_ms = parsed
        .retry_after_ms
        .map(|milliseconds| milliseconds.ceil() as u64)
        .or_else(|| retry_after_header.and_then(parse_retry_after_header));
    classify_upstream_error(
        status,
        error_type,
        message,
        Some(upstream_body),
        retry_after_ms,
    )
}

/// Translate a structured upstream error payload into an [`ApiError`].
///
/// Mirrors `structuredError()` in `src/upstream/completion.ts`, used for
/// `session.execution.failed` events. Unlike the HTTP path there is no
/// `http_<status>` placeholder: a missing discriminator keeps the
/// `upstream_error` code (or `rate_limit_error` for a 429), and no raw
/// upstream body is retained.
pub fn from_structured_error(
    error_type: Option<&str>,
    message: Option<&str>,
    status: Option<u16>,
    retry_after_ms: Option<u64>,
) -> ApiError {
    let error_type = error_type
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let raw_message = message.unwrap_or("OpenCode reported a failure.");
    let trimmed = raw_message.trim();
    let message = if trimmed.is_empty() {
        "OpenCode upstream request failed.".to_string()
    } else {
        trimmed.to_string()
    };
    classify_upstream_error(
        status,
        error_type,
        message,
        None,
        retry_after_ms.filter(|value| *value > 0),
    )
}

fn classify_upstream_error(
    status: Option<u16>,
    error_type: Option<String>,
    message: String,
    upstream_body: Option<String>,
    retry_after_ms: Option<u64>,
) -> ApiError {
    let rate_limited = status == Some(429)
        || error_type.as_deref() == Some("provider.free-limit")
        || error_type.as_deref() == Some("provider.rate-limit");
    // `fromUpstreamError()` defaults to `upstream_error`, except the 429
    // branch, which names `rate_limit_error` when no provider type was given.
    let code = error_type.clone().unwrap_or_else(|| {
        if rate_limited {
            "rate_limit_error".to_string()
        } else {
            "upstream_error".to_string()
        }
    });
    let options = ApiErrorOptions {
        code: Some(code),
        param: None,
        upstream_status: status,
        upstream_body,
        retry_after_ms,
        details: None,
    };

    if matches!(status, Some(401 | 403)) {
        return ApiError::new(
            502,
            ErrorKind::UpstreamError,
            format!("OpenCode upstream rejected the request: {message}"),
            options,
        );
    }
    if rate_limited {
        return ApiError::new(429, ErrorKind::RateLimitError, message, options);
    }
    if matches!(status, Some(502..=504)) {
        return ApiError::new(503, ErrorKind::OverloadedError, message, options);
    }
    if status == Some(404) {
        return ApiError::new(404, ErrorKind::NotFoundError, message, options);
    }
    if is_caller_fault(status) {
        return ApiError::new(400, ErrorKind::InvalidRequestError, message, options);
    }
    if matches!(
        error_type.as_deref(),
        Some("provider.unavailable" | "provider.not-found")
    ) {
        return ApiError::new(503, ErrorKind::OverloadedError, message, options);
    }
    ApiError::new(502, ErrorKind::UpstreamError, message, options)
}

/// Normalise a foreign error into an [`ApiError`].
///
/// An [`ApiError`] passes through unchanged; [`AbortError`] (or any error
/// whose message is `AbortError`) becomes the 499 timeout error; everything
/// else becomes an internal error with the fallback message and the original
/// message in `details.reason`.
pub fn to_api_error(error: &(dyn std::error::Error + 'static), fallback_message: &str) -> ApiError {
    if let Some(api) = error.downcast_ref::<ApiError>() {
        return api.clone();
    }
    if error.downcast_ref::<AbortError>().is_some() || error.to_string() == "AbortError" {
        return ApiError::new(
            499,
            ErrorKind::TimeoutError,
            "Request was aborted.",
            ApiErrorOptions::default(),
        );
    }
    ApiError::internal(fallback_message).with_details(json!({ "reason": error.to_string() }))
}

fn parse_retry_after_header(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        return match trimmed.parse::<u64>() {
            Ok(0) => None,
            Ok(seconds) => Some(seconds.saturating_mul(1_000).min(MAX_RETRY_AFTER_MS)),
            // An absurdly large all-digit value was finite in JavaScript and
            // clamped to the one-day ceiling.
            Err(_) => Some(MAX_RETRY_AFTER_MS),
        };
    }
    let date_ms = parse_http_date_ms(trimmed)?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis() as i64;
    let delta = date_ms - now_ms;
    if delta <= 0 {
        return None;
    }
    Some((delta as u64).min(MAX_RETRY_AFTER_MS))
}

fn parse_http_date_ms(value: &str) -> Option<i64> {
    let parts: Vec<&str> = value.split_whitespace().collect();
    // IMF-fixdate: "Sun, 27 Dec 2026 09:59:00 GMT" (toUTCString()).
    if parts.len() == 6 && parts[0].ends_with(',') && parts[5].eq_ignore_ascii_case("GMT") {
        let day = parse_day(parts[1])?;
        let month = parse_month(parts[2])?;
        let year = parts[3].parse::<i64>().ok()?;
        let (hour, minute, second) = parse_hms(parts[4])?;
        return compose_ms(year, month, day, hour, minute, second);
    }
    // RFC 850: "Sunday, 27-Dec-26 09:59:00 GMT".
    if parts.len() == 4 && parts[0].ends_with(',') && parts[3].eq_ignore_ascii_case("GMT") {
        let date_parts: Vec<&str> = parts[1].split('-').collect();
        if date_parts.len() == 3 {
            let day = parse_day(date_parts[0])?;
            let month = parse_month(date_parts[1])?;
            let short_year = date_parts[2].parse::<i64>().ok()?;
            let year = if (70..=99).contains(&short_year) {
                1900 + short_year
            } else if (0..=69).contains(&short_year) {
                2000 + short_year
            } else {
                short_year
            };
            let (hour, minute, second) = parse_hms(parts[2])?;
            return compose_ms(year, month, day, hour, minute, second);
        }
    }
    // asctime: "Sun Dec 27 09:59:00 2026".
    if parts.len() == 5 && !parts[0].ends_with(',') {
        let month = parse_month(parts[1])?;
        let day = parse_day(parts[2])?;
        let (hour, minute, second) = parse_hms(parts[3])?;
        let year = parts[4].parse::<i64>().ok()?;
        return compose_ms(year, month, day, hour, minute, second);
    }
    None
}

fn parse_day(value: &str) -> Option<u32> {
    let day = value.parse::<u32>().ok()?;
    (1..=31).contains(&day).then_some(day)
}

fn parse_month(value: &str) -> Option<u32> {
    let prefix = value.get(..3)?.to_ascii_lowercase();
    let month = match prefix.as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    Some(month)
}

fn parse_hms(value: &str) -> Option<(i64, i64, i64)> {
    let parts: Vec<&str> = value.split(':').collect();
    if parts.len() != 3 {
        return None;
    }
    let hour = parts[0].parse::<i64>().ok()?;
    let minute = parts[1].parse::<i64>().ok()?;
    let second = parts[2].parse::<i64>().ok()?;
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..=59).contains(&second) {
        return None;
    }
    Some((hour, minute, second))
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 for a proleptic Gregorian date.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = if month > 2 {
        month as i64 - 3
    } else {
        month as i64 + 9
    };
    let day_of_year = (153 * month_prime + 2) / 5 + day as i64 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn compose_ms(year: i64, month: u32, day: u32, hour: i64, minute: i64, second: i64) -> Option<i64> {
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let seconds = days
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    seconds.checked_mul(1_000)
}
