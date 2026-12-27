//! HTTP lifecycle and feature controls.
//!
//! Ports the process-local parts of `src/server.ts` and `src/http/*` that do
//! not depend on Fastify's request/reply objects: CORS headers, request-id
//! validation, auth/rate/drain controls and idempotency storage.

pub mod drain;
pub mod idempotency;
pub mod rate_limit;

pub use crate::auth::{
    canonical_path, classify_path, extract_api_key, is_admin_authorized, is_admin_path,
    is_anthropic_framework_target, is_anthropic_surface, is_anthropic_target, is_authorized,
    is_metrics_token, is_model_executing_path, is_public_path, percent_decoded_path,
    request_key_fingerprint, require_api_key, resolve_client_ip, resolve_client_ip_for_config,
    AuthOutcome, PathClass,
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

use axum::http::{header::VARY, HeaderMap, HeaderName, HeaderValue};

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
