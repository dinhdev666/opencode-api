#![allow(clippy::result_large_err)]

//! API-key authentication, path classification and trust-proxy resolution.
//!
//! Port of `src/auth.ts` plus the `resolveRequestId` / `fastifyTrustProxy`
//! helpers from `src/server.ts`. Classification prefers the matched route
//! (or its percent-decoded spelling) over the raw request target, so an encoded
//! admin path cannot be authenticated as a general route. Keys are compared as
//! fixed-width SHA-256 digests without short-circuiting; query-string keys are
//! never read.

use std::net::{IpAddr, Ipv6Addr};

use axum::http::HeaderMap;
use sha2::{Digest, Sha256};

use crate::config::{credential_fingerprint, Config, TrustProxy};
use crate::errors::{ApiError, ErrorKind};
use crate::http::rate_limit::{charge_failed_auth, RateLimiters};

/// Re-exported so auth callers can ask whether authentication is enforced.
pub use crate::config::auth_required;

const PUBLIC_PATHS: [&str; 4] = ["/", "/health", "/ready", "/healthz"];
const ANTHROPIC_SURFACE_PATHS: [&str; 2] = ["/v1/messages", "/v1/messages/count_tokens"];
const MODEL_EXECUTING_PATHS: [&str; 4] = [
    "/v1/chat/completions",
    "/v1/responses",
    "/v1/completions",
    "/v1/messages",
];

const DEFAULT_UNAUTHORIZED: &str = "Missing or invalid API key. Send it as `Authorization: Bearer <key>`, `x-api-key: <key>`, or `Authorization: Basic <base64(key:)>`.";
const ADMIN_UNAUTHORIZED: &str =
    "Missing or invalid admin API key. /admin/* requires a key from OPENCODE_ADMIN_API_KEYS.";

/// Canonical spelling of a request target: query dropped, repeated separators
/// collapsed and trailing slashes removed; `/` stays `/`.
pub fn canonical_path(url: &str) -> String {
    canonical_path_only(url.split('?').next().unwrap_or(""))
}

/// Canonicalise a bare path without treating `?` as a query delimiter.
///
/// Used for percent-decoded output: an encoded `%3F` is literal path data, not
/// the start of the caller's query string.
fn canonical_path_only(raw: &str) -> String {
    let mut collapsed = String::with_capacity(raw.len());
    let mut previous_slash = false;
    for character in raw.chars() {
        if character == '/' {
            if previous_slash {
                continue;
            }
            previous_slash = true;
        } else {
            previous_slash = false;
        }
        collapsed.push(character);
    }
    let trimmed = collapsed.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Bytes ECMAScript `decodeURI` refuses to decode (the reserved URI set).
///
/// `find-my-way` matches routes on `decodeURI(path)`, so `%2F`, `%3F`, `%23`
/// and the other reserved escapes stay encoded during matching; they only
/// become literal data when a matched parameter is decoded. Decoding them here
/// would let `/admin%2Fconfig` match `/admin/config`, and would split
/// `/admin/sessions/a%2Fb` into an extra path segment.
fn is_decode_uri_reserved(byte: u8) -> bool {
    matches!(
        byte,
        b';' | b'/' | b'?' | b':' | b'@' | b'&' | b'=' | b'+' | b'$' | b',' | b'#'
    )
}

fn is_uri_path_safe(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
        )
}

/// `decodeURI` for a raw request path, without canonicalising it.
///
/// Escapes for reserved characters stay in their original `%XX` spelling;
/// every other escape is decoded and the final bytes must be valid UTF-8.
/// Returns `None` for malformed escapes or invalid UTF-8, matching the
/// router's bad-URL rejection.
pub fn decode_uri_path(raw_path: &str) -> Option<String> {
    let bytes = raw_path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let high = hex_digit(bytes[index + 1])?;
            let low = hex_digit(bytes[index + 2])?;
            let byte = (high << 4) | low;
            if is_decode_uri_reserved(byte) {
                // decodeURI keeps reserved escapes verbatim for the router.
                decoded.extend_from_slice(&bytes[index..index + 3]);
            } else {
                decoded.push(byte);
            }
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

/// Path sent to the axum router after Fastify-compatible decoding.
///
/// Unreserved escapes decode so encoded static routes dispatch (for example
/// `/%61dmin/config`), while reserved escapes and bytes a URI cannot carry stay
/// percent-encoded; axum's `Path` extractor decodes parameter values itself.
pub fn dispatch_uri_path(raw_path: &str) -> Option<String> {
    let bytes = raw_path.as_bytes();
    let mut path = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let high = hex_digit(bytes[index + 1])?;
            let low = hex_digit(bytes[index + 2])?;
            let byte = (high << 4) | low;
            if is_decode_uri_reserved(byte) || !is_uri_path_safe(byte) {
                path.extend_from_slice(&bytes[index..index + 3]);
            } else {
                path.push(byte);
            }
            index += 3;
        } else {
            path.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(path).ok()
}

/// Decode percent escapes in the target path and canonicalise it.
///
/// Uses `decodeURI` semantics: reserved escapes stay encoded, so an encoded
/// slash never becomes a separator and an encoded `?`/`#` never changes the
/// path's public/admin classification. The original query is dropped before
/// decoding. `/%68ealth%3Fprobe` becomes `/health%3Fprobe`, not `/health`.
pub fn percent_decoded_path(raw_url: &str) -> Option<String> {
    let raw = raw_url.split('?').next().unwrap_or("");
    let decoded = decode_uri_path(raw)?;
    Some(canonical_path_only(&decoded))
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Logical classification of one request path.
///
/// Flags overlap by design: `/v1/messages` is both the Anthropic surface and a
/// model-executing route, and `/metrics` is its own public-read bucket.
///
/// `anthropic_envelope` is the **normal** error/not-found rule: it is true only
/// for an exact Anthropic surface match, matching `isAnthropicSurface(request)`
/// in `server.ts`. Framework-level errors (a target the router rejected before
/// dispatch) use the broader raw-target prefix rule through
/// [`is_anthropic_framework_target`] / [`is_anthropic_target`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathClass {
    /// The matched route (or decoded/canonical fallback) all checks used.
    pub path: String,
    pub public: bool,
    pub admin: bool,
    pub metrics: bool,
    /// Exact Anthropic surface (`/v1/messages` or `/v1/messages/count_tokens`).
    pub anthropic: bool,
    /// Normal error/not-found envelope: exact Anthropic surface only.
    pub anthropic_envelope: bool,
    /// One of the four model-executing POST routes.
    pub model_executing: bool,
}

impl PathClass {
    fn new(path: String) -> Self {
        let public = is_public_path(&path);
        let admin = is_admin_path(&path);
        let metrics = path == "/metrics";
        let anthropic = is_anthropic_surface(&path);
        let anthropic_envelope = anthropic;
        let model_executing = is_model_executing_path(&path);
        Self {
            path,
            public,
            admin,
            metrics,
            anthropic,
            anthropic_envelope,
            model_executing,
        }
    }
}

/// Classify a request by the path the router will dispatch.
///
/// `matched_route` is the router's matched pattern (Fastify's
/// `request.routeOptions.url`, axum's `MatchedPath`). It always wins. Without a
/// match, the percent-decoded target is preferred when it decodes cleanly, then
/// the canonical raw target; malformed targets such as `/%FF` therefore fall back
/// to the raw spelling. Normal error envelopes use the exact `anthropic_envelope`
/// flag; malformed/framework targets use [`is_anthropic_framework_target`].
pub fn classify_path(matched_route: Option<&str>, raw_url: &str) -> PathClass {
    let path = match matched_route {
        Some(route) if !route.is_empty() => route.to_string(),
        _ => percent_decoded_path(raw_url).unwrap_or_else(|| canonical_path(raw_url)),
    };
    PathClass::new(path)
}

/// True for the four credential-less probe/root paths.
pub fn is_public_path(path: &str) -> bool {
    PUBLIC_PATHS.contains(&path)
}

/// True for `/admin` and every route below it.
pub fn is_admin_path(path: &str) -> bool {
    path == "/admin" || path.starts_with("/admin/")
}

/// True only for the exact Anthropic surface paths (never a prefix match).
pub fn is_anthropic_surface(path: &str) -> bool {
    ANTHROPIC_SURFACE_PATHS.contains(&path)
}

/// True when a raw target belongs to the Anthropic path segments.
///
/// Used for malformed targets the router rejected before matching; the query
/// string is dropped and the path is not canonicalised, matching `server.ts`.
pub fn is_anthropic_target(raw_url: &str) -> bool {
    let path = raw_url.split('?').next().unwrap_or("");
    ANTHROPIC_SURFACE_PATHS.iter().any(|surface| {
        path == *surface
            || path
                .strip_prefix(surface)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

/// The framework-error envelope rule: exact Anthropic surface, or a malformed
/// raw target under the Anthropic path segments.
///
/// This is the combined `isAnthropicSurface(request) || isAnthropicTarget(
/// request.raw.url)` check used only by the `frameworkErrors` renderer in
/// `server.ts`. Ordinary route errors and the not-found handler must use
/// [`PathClass::anthropic_envelope`] (exact surface) instead; for example
/// `/v1/messages/extra` is an unmatched ordinary path with the OpenAI envelope
/// on not-found, even though `is_anthropic_target` is true for a malformed
/// framework rejection on that prefix.
pub fn is_anthropic_framework_target(matched_route: Option<&str>, raw_url: &str) -> bool {
    classify_path(matched_route, raw_url).anthropic || is_anthropic_target(raw_url)
}

/// True for the four POST routes that execute a model turn.
pub fn is_model_executing_path(path: &str) -> bool {
    MODEL_EXECUTING_PATHS.contains(&path)
}

/// Read a request header the way Node exposes it: latin1 bytes, HTTP optional
/// whitespace trimmed per value, duplicate values joined with `, `.
///
/// Unlike [`crate::adapter::common::http::header_value`], this preserves an
/// explicitly empty header (important for `Idempotency-Key` validation) and does
/// not apply JavaScript Unicode whitespace trimming beyond the HTTP parser's
/// optional whitespace.
pub(crate) fn node_header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let values: Vec<&axum::http::HeaderValue> = headers.get_all(name).iter().collect();
    if values.is_empty() {
        return None;
    }
    let joined = values
        .iter()
        .map(|value| {
            let decoded: String = value
                .as_bytes()
                .iter()
                .map(|&byte| char::from(byte))
                .collect();
            decoded
                .trim_matches(|character| character == ' ' || character == '\t')
                .to_string()
        })
        .collect::<Vec<_>>()
        .join(", ");
    Some(joined)
}

/// Extract a presented API key from the documented transports only.
///
/// `Authorization: Bearer <key>`, `x-api-key: <key>` and
/// `Authorization: Basic base64(<key>:)` are accepted. An unusable Authorization
/// value falls through to `x-api-key`; a usable Bearer value takes precedence.
/// Query parameters are never consulted.
pub fn extract_api_key(headers: &HeaderMap) -> Option<String> {
    let authorization = node_header_value(headers, "authorization");
    if let Some(authorization) = authorization.as_deref() {
        if !authorization.is_empty() {
            let mut parts = authorization.split(' ');
            let scheme = parts.next().unwrap_or("");
            let rest = parts.collect::<Vec<_>>().join(" ");
            let value = rest.trim();
            let normalised = scheme.to_ascii_lowercase();
            if normalised == "bearer" && !value.is_empty() {
                return Some(value.to_string());
            }
            if normalised == "basic" && !value.is_empty() {
                let decoded = node_base64_decode(value);
                let text = String::from_utf8_lossy(&decoded);
                let units: Vec<u16> = text.encode_utf16().collect();
                if let Some(separator) = units.iter().position(|unit| *unit == b':' as u16) {
                    // `base64(<key>:)`: non-empty username and empty password.
                    if separator > 0 && separator == units.len() - 1 {
                        return Some(String::from_utf16_lossy(&units[..separator]));
                    }
                }
            }
        }
    }
    let header_key = node_header_value(headers, "x-api-key");
    match header_key {
        Some(value) if !value.is_empty() => Some(value),
        _ => None,
    }
}

/// Node's lenient base64 decoder as used by `Buffer.from(value, "base64")`.
///
/// Invalid characters are skipped, URL-safe alphabet characters are accepted,
/// and an `=` terminates decoding. Padding is optional.
fn node_base64_decode(value: &str) -> Vec<u8> {
    fn sextet(byte: u8) -> Option<u8> {
        match byte {
            b'A'..=b'Z' => Some(byte - b'A'),
            b'a'..=b'z' => Some(byte - b'a' + 26),
            b'0'..=b'9' => Some(byte - b'0' + 52),
            b'+' | b'-' => Some(62),
            b'/' | b'_' => Some(63),
            _ => None,
        }
    }
    let mut values = Vec::with_capacity(value.len());
    for byte in value.bytes() {
        if byte == b'=' {
            break;
        }
        if let Some(sextet) = sextet(byte) {
            values.push(sextet);
        }
    }
    let mut output = Vec::with_capacity(values.len() * 3 / 4);
    for group in values.chunks(4) {
        if group.len() >= 2 {
            output.push((group[0] << 2) | (group[1] >> 4));
        }
        if group.len() >= 3 {
            output.push((group[1] << 4) | (group[2] >> 2));
        }
        if group.len() >= 4 {
            output.push((group[2] << 6) | group[3]);
        }
    }
    output
}

/// Fixed-width SHA-256 digest of a credential.
pub fn credential_digest(value: &str) -> [u8; 32] {
    let digest = Sha256::digest(value.as_bytes());
    let mut output = [0u8; 32];
    output.copy_from_slice(&digest);
    output
}

/// Constant-time byte comparison over equal-width values.
pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right.iter()) {
        difference |= left ^ right;
    }
    difference == 0
}

/// Compare a presented digest against every configured digest without
/// short-circuiting.
fn matches_any_digest(candidate: &[u8; 32], expected: impl IntoIterator<Item = [u8; 32]>) -> bool {
    let mut matched = false;
    for configured in expected {
        matched |= constant_time_eq(&configured, candidate);
    }
    matched
}

fn matches_configured_keys(keys: &[String], presented: &str) -> bool {
    let candidate = credential_digest(presented);
    matches_any_digest(&candidate, keys.iter().map(|key| credential_digest(key)))
}

/// True when the presented credential is accepted for a general route.
pub fn is_authorized(config: &Config, presented: Option<&str>) -> bool {
    if config.allow_no_auth {
        return true;
    }
    if config.api_keys.is_empty() {
        return false;
    }
    let Some(presented) = presented.filter(|value| !value.is_empty()) else {
        return false;
    };
    matches_configured_keys(&config.api_keys, presented)
}

/// True when the presented credential may use `/admin` and `/admin/*`.
///
/// With `OPENCODE_ADMIN_API_KEYS` unset the general key list applies; when it is
/// configured only a key from that list is accepted. `allowNoAuth` still applies.
pub fn is_admin_authorized(config: &Config, presented: Option<&str>) -> bool {
    if config.allow_no_auth {
        return true;
    }
    if config.admin_api_keys.is_empty() {
        return is_authorized(config, presented);
    }
    let Some(presented) = presented.filter(|value| !value.is_empty()) else {
        return false;
    };
    matches_configured_keys(&config.admin_api_keys, presented)
}

/// True when the presented credential belongs to the read-only admin tier.
pub fn is_admin_readonly_authorized(config: &Config, presented: Option<&str>) -> bool {
    if config.allow_no_auth || config.admin_read_only_api_keys.is_empty() {
        return false;
    }
    let Some(presented) = presented.filter(|value| !value.is_empty()) else {
        return false;
    };
    matches_configured_keys(&config.admin_read_only_api_keys, presented)
}

/// True when the presented credential is the dedicated metrics scrape token.
pub fn is_metrics_token(config: &Config, presented: Option<&str>) -> bool {
    let Some(token) = config.metrics_token.as_deref() else {
        return false;
    };
    let Some(presented) = presented else {
        return false;
    };
    constant_time_eq(&credential_digest(token), &credential_digest(presented))
}

/// Per-request caller identity established by [`require_api_key`].
///
/// `anonymous` is the shared bucket used in anonymous mode and on early-return
/// public/admin/metrics paths, exactly like the request-scoped WeakMap in
/// `src/auth.ts`. General authenticated routes use `key:<16 hex>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthOutcome {
    pub fingerprint: String,
}

impl AuthOutcome {
    pub fn anonymous() -> Self {
        Self {
            fingerprint: "anonymous".to_string(),
        }
    }

    pub fn key_fingerprint(&self) -> &str {
        &self.fingerprint
    }
}

impl Default for AuthOutcome {
    fn default() -> Self {
        Self::anonymous()
    }
}

/// Accounting identity for a request; defaults to `anonymous`.
pub fn request_key_fingerprint(auth: Option<&AuthOutcome>) -> &str {
    auth.map(AuthOutcome::key_fingerprint)
        .unwrap_or("anonymous")
}

fn unauthorized(message: &str) -> ApiError {
    ApiError::unauthorized(message)
}

fn reject_with_limiter(
    limiters: &RateLimiters,
    client_ip: &str,
    message: &str,
) -> Result<AuthOutcome, ApiError> {
    // Charge the failed-auth limiter first; its 429 wins over the 401 once the
    // caller has spent its budget.
    charge_failed_auth(limiters, client_ip)?;
    Err(unauthorized(message))
}

/// Enforce authentication for one request.
///
/// This is the Rust equivalent of the Fastify `onRequest` hook returned by
/// `requireApiKey`. The caller resolves `client_ip` through
/// [`resolve_client_ip`] first (trust-proxy handling lives at the server edge)
/// and keeps the returned [`AuthOutcome`] for rate limiting, idempotency and
/// ledger accounting. Failed attempts are charged to the always-on failed-auth
/// buckets; a drained bucket yields the documented 429 error instead of 401.
pub fn require_api_key(
    config: &Config,
    limiters: &RateLimiters,
    method: &str,
    matched_route: Option<&str>,
    raw_url: &str,
    headers: &HeaderMap,
    client_ip: &str,
) -> Result<AuthOutcome, ApiError> {
    let class = classify_path(matched_route, raw_url);
    if class.public {
        return Ok(AuthOutcome::anonymous());
    }

    let presented = extract_api_key(headers);
    if class.admin {
        if is_admin_authorized(config, presented.as_deref()) {
            if config.allow_no_auth {
                return Ok(AuthOutcome::anonymous());
            }
            return Ok(match presented.filter(|value| !value.is_empty()) {
                Some(presented) => AuthOutcome {
                    fingerprint: credential_fingerprint(&presented),
                },
                None => AuthOutcome::anonymous(),
            });
        }
        if is_admin_readonly_authorized(config, presented.as_deref()) {
            let read_only_method = method == "GET" || method == "HEAD";
            if read_only_method {
                return Ok(match presented.filter(|value| !value.is_empty()) {
                    Some(presented) => AuthOutcome {
                        fingerprint: credential_fingerprint(&presented),
                    },
                    None => AuthOutcome::anonymous(),
                });
            }
            return Err(ApiError::new(
                403,
                ErrorKind::PermissionError,
                "This admin API key is read-only and cannot perform mutating admin operations.",
                Default::default(),
            )
            .with_code("permission_error"));
        }
        return reject_with_limiter(limiters, client_ip, ADMIN_UNAUTHORIZED);
    }

    let metrics_read = class.path == "/metrics" && (method == "GET" || method == "HEAD");
    if metrics_read {
        // The scrape token is checked before the public bypass so configuring it
        // re-authenticates the endpoint. A general key remains accepted.
        if is_metrics_token(config, presented.as_deref()) {
            return Ok(AuthOutcome::anonymous());
        }
        if config.metrics_token.is_some() {
            if !is_authorized(config, presented.as_deref()) {
                return reject_with_limiter(limiters, client_ip, DEFAULT_UNAUTHORIZED);
            }
            return Ok(AuthOutcome::anonymous());
        }
        if config.metrics_public {
            return Ok(AuthOutcome::anonymous());
        }
        if !is_authorized(config, presented.as_deref()) {
            return reject_with_limiter(limiters, client_ip, DEFAULT_UNAUTHORIZED);
        }
        return Ok(AuthOutcome::anonymous());
    }

    if !is_authorized(config, presented.as_deref()) {
        return reject_with_limiter(limiters, client_ip, DEFAULT_UNAUTHORIZED);
    }
    if config.allow_no_auth {
        Ok(AuthOutcome::anonymous())
    } else if let Some(presented) = presented {
        Ok(AuthOutcome {
            fingerprint: credential_fingerprint(&presented),
        })
    } else {
        Ok(AuthOutcome::anonymous())
    }
}

// ------------------------------------------------------------ trust proxy ---

/// Resolve the caller address with Fastify's `trustProxy` semantics.
///
/// `peer_ip` is the immediate TCP peer. `X-Forwarded-For` is parsed right to
/// left (`@fastify/forwarded` order: peer, nearest proxy, ..., farthest caller)
/// and the trust policy walks the chain until the first untrusted hop:
/// - `False`: the header is ignored; the immediate peer is the client.
/// - `True`: every hop is trusted; the left-most forwarded address is the client.
/// - `Hops(n)`: hop `0` is the immediate peer and `hop < n` is trusted, so a
///   count of 1 trusts exactly one proxy in front of the gateway.
/// - `List(entries)`: an address is trusted when it matches a configured IP or
///   CIDR; IPv4-mapped IPv6 candidates are canonicalised like proxy-addr.
pub fn resolve_client_ip(trust_proxy: &TrustProxy, peer_ip: &str, headers: &HeaderMap) -> String {
    if matches!(trust_proxy, TrustProxy::False) {
        return peer_ip.to_string();
    }
    let forwarded = node_header_value(headers, "x-forwarded-for");
    let mut addresses = forwarded_addresses(peer_ip, forwarded.as_deref());
    let last_index = addresses.len().saturating_sub(1);
    match trust_proxy {
        TrustProxy::False => return peer_ip.to_string(),
        TrustProxy::True => {}
        TrustProxy::Hops(hops) => {
            for index in 0..last_index {
                if (index as u64) < *hops {
                    continue;
                }
                addresses.truncate(index + 1);
                break;
            }
        }
        TrustProxy::List(entries) => {
            let networks: Vec<Option<TrustNetwork>> = entries
                .iter()
                .map(|entry| TrustNetwork::parse(entry))
                .collect();
            for index in 0..last_index {
                let trusted = networks
                    .iter()
                    .flatten()
                    .any(|network| network.matches(&addresses[index]));
                if !trusted {
                    addresses.truncate(index + 1);
                    break;
                }
            }
        }
    }
    addresses
        .last()
        .cloned()
        .unwrap_or_else(|| peer_ip.to_string())
}

/// Convenience wrapper reading the trust policy from a configuration.
pub fn resolve_client_ip_for_config(config: &Config, peer_ip: &str, headers: &HeaderMap) -> String {
    resolve_client_ip(&config.trust_proxy, peer_ip, headers)
}

/// `@fastify/forwarded` address list: immediate peer first, then forwarded
/// entries from nearest to farthest, with empty entries skipped.
fn forwarded_addresses(peer_ip: &str, header: Option<&str>) -> Vec<String> {
    let mut result = vec![peer_ip.to_string()];
    let Some(header) = header.filter(|value| !value.is_empty()) else {
        return result;
    };
    if !header.contains(',') {
        let remote = header.trim();
        if !remote.is_empty() {
            result.push(remote.to_string());
        }
        return result;
    }
    let chars: Vec<char> = header.chars().collect();
    let mut end = chars.len();
    let mut start = end;
    let mut index = end;
    while index > 0 {
        index -= 1;
        let character = chars[index];
        if character == ' ' || character == '\t' {
            if start == end {
                start = index;
                end = index;
            }
        } else if character == ',' {
            if start != end {
                result.push(chars[start..end].iter().collect());
            }
            start = index;
            end = index;
        } else {
            start = index;
        }
    }
    if start != end {
        result.push(chars[start..end].iter().collect());
    }
    result
}

#[derive(Debug, Clone, Copy)]
enum TrustNetwork {
    V4 { base: u32, prefix: u32 },
    V6 { base: u128, prefix: u32 },
}

impl TrustNetwork {
    fn parse(entry: &str) -> Option<Self> {
        let (address, prefix) = match entry.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (entry, None),
        };
        let address: IpAddr = address.parse().ok()?;
        match address {
            IpAddr::V4(address) => {
                let width = 32u32;
                let prefix = match prefix {
                    Some(prefix) => prefix.parse::<u32>().ok()?,
                    None => width,
                };
                if prefix > width {
                    return None;
                }
                Some(Self::V4 {
                    base: u32::from(address),
                    prefix,
                })
            }
            IpAddr::V6(address) => {
                let width = 128u32;
                let prefix = match prefix {
                    Some(prefix) => prefix.parse::<u32>().ok()?,
                    None => width,
                };
                if prefix > width {
                    return None;
                }
                Some(Self::V6 {
                    base: u128::from(address),
                    prefix,
                })
            }
        }
    }

    fn matches(&self, candidate: &str) -> bool {
        let Ok(candidate) = candidate.parse::<IpAddr>() else {
            return false;
        };
        // proxy-addr canonicalises IPv4-mapped candidates to IPv4 before matching.
        let candidate = match candidate {
            IpAddr::V6(address) => match address.to_ipv4_mapped() {
                Some(mapped) => IpAddr::V4(mapped),
                None => IpAddr::V6(address),
            },
            other => other,
        };
        match (self, candidate) {
            (Self::V4 { base, prefix }, IpAddr::V4(address)) => {
                prefix_match_u32(*base, *prefix, u32::from(address))
            }
            (Self::V6 { base, prefix }, IpAddr::V6(address)) => {
                prefix_match_u128(*base, *prefix, u128::from(address))
            }
            (Self::V6 { base, prefix }, IpAddr::V4(address)) => {
                // An IPv6 subnet matches IPv4 only when it is a mapped subnet
                // whose prefix covers the ::ffff: marker.
                if *prefix < 96 {
                    return false;
                }
                let base_address = Ipv6Addr::from(*base);
                if base_address.to_ipv4_mapped().is_none() {
                    return false;
                }
                let mapped = address.to_ipv6_mapped();
                prefix_match_u128(*base, *prefix, u128::from(mapped))
            }
            (Self::V4 { .. }, IpAddr::V6(_)) => false,
        }
    }
}

fn prefix_match_u32(base: u32, prefix: u32, candidate: u32) -> bool {
    if prefix == 0 {
        return true;
    }
    if prefix >= 32 {
        return base == candidate;
    }
    (base >> (32 - prefix)) == (candidate >> (32 - prefix))
}

fn prefix_match_u128(base: u128, prefix: u32, candidate: u128) -> bool {
    if prefix == 0 {
        return true;
    }
    if prefix >= 128 {
        return base == candidate;
    }
    (base >> (128 - prefix)) == (candidate >> (128 - prefix))
}
