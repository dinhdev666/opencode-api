//! Media resolution.
//!
//! Port of `src/media/resolve.ts`. Clients can reference media four ways: a
//! `data:` URI, a bare base64 payload, a remote `http(s)` URL, or (when
//! explicitly enabled) a server-side file path. Everything is normalised into
//! an in-memory `Attachment` carrying base64 bytes, a MIME type and an inferred
//! category.
//!
//! All reads are bounded by `config.max_attachment_bytes`, and remote fetches
//! are streamed with a hard cap so a hostile or accidental large response
//! cannot exhaust memory.
//!
//! Local-file containment (opt-in through `OPENCODE_ALLOW_LOCAL_FILES`)
//! resolves the requested path, checks it against `allowed_file_roots`, and
//! reads through a single handle opened with `O_NOFOLLOW` on Unix, so a final
//! component swapped for a symlink after the check cannot redirect the read.
//! On Windows the final component is additionally rejected when the
//! pre-open `lstat` reports a symlink/junction and the opened handle's
//! `dev`/`ino` are compared with the pre-open metadata. On Linux the opened
//! descriptor's own path (`/proc/self/fd/N`) is re-checked against the roots,
//! and the read fails closed when that lookup is unavailable. Residual risks
//! that remain, by design: a hard link created inside an allowed root still
//! reaches the outside inode, and on platforms without `/proc/self/fd` a parent
//! directory can be swapped between `realpath` and `open`; the allowed roots
//! must not contain untrusted writers.

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::Engine as _;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::io::AsyncReadExt;
use tokio::time::Instant;
use url::{Host, Url};

use crate::adapter::common::http::header_value;
use crate::config::Config;
use crate::errors::ApiError;
use crate::logger::{LogFields, Logger};
use crate::types::Attachment;
use crate::upstream::tls::build_client;
use crate::CancelToken;

use super::mime::{
    kind_from_mime, mime_from_file_name, normalise, normalise_mime_type, sniff_mime,
};

const MEDIA_BASE64_DECODE: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Maximum number of redirect hops followed for a remote attachment.
const MAX_REDIRECTS: usize = 5;
/// Default worker-pool size for one request's attachments.
const DEFAULT_MEDIA_CONCURRENCY: usize = 4;
/// Hard ceiling for the pool, whatever a caller asks for.
const MAX_MEDIA_CONCURRENCY: usize = 8;
/// Process-wide ceiling on in-flight name resolutions.
const MAX_INFLIGHT_LOOKUPS: usize = 8;
/// Per-read allocation ceiling for a bounded read (remote or local).
const MEDIA_READ_CHUNK_BYTES: usize = 64 * 1024;

// ------------------------------------------------------------------ logger ---

/// Minimal logging surface used for media diagnostics.
///
/// The caller-visible error must not carry transport detail, so the errno, the
/// URL and the HTTP status are written to the server-side log at `debug`
/// instead. A host may install any compatible sink with [`set_media_logger`].
pub trait MediaLogger: Send + Sync {
    fn debug(&self, details: Map<String, Value>, message: &str);
}

impl<F> MediaLogger for F
where
    F: Fn(Map<String, Value>, &str) + Send + Sync,
{
    fn debug(&self, details: Map<String, Value>, message: &str) {
        self(details, message);
    }
}

impl MediaLogger for Logger {
    fn debug(&self, details: Map<String, Value>, message: &str) {
        Logger::debug(self, LogFields::from(Value::Object(details)), message);
    }
}

static MEDIA_LOGGER: OnceLock<RwLock<Option<Arc<dyn MediaLogger>>>> = OnceLock::new();

fn media_logger_cell() -> &'static RwLock<Option<Arc<dyn MediaLogger>>> {
    MEDIA_LOGGER.get_or_init(|| RwLock::new(None))
}

/// Install the logger used for media diagnostics.
pub fn set_media_logger(logger: Option<Arc<dyn MediaLogger>>) {
    let mut slot = media_logger_cell()
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = logger;
}

fn media_logger() -> Option<Arc<dyn MediaLogger>> {
    media_logger_cell()
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// Server-side diagnostics for a media failure; never caller-visible.
fn log_media_debug(config: &Config, fields: Map<String, Value>, message: &str) {
    if let Some(logger) = media_logger() {
        logger.debug(fields, message);
        return;
    }
    // Plain JSON on purpose, mirroring the Node fallback logger (`logPretty:
    // false`): media failures are debug detail, never a contract.
    let mut fallback = config.clone();
    fallback.log_pretty = false;
    let logger = Logger::new(&fallback);
    logger.debug(LogFields::from(Value::Object(fields)), message);
}

fn debug_fields(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Map<String, Value> {
    let mut fields = Map::new();
    for (key, value) in entries {
        fields.insert(key.to_string(), value);
    }
    fields
}

// ------------------------------------------------------------- public types ---

/// A URL without its credentials, for a message, a log line or a prompt hint.
///
/// The `host` includes a non-default port (like the WHATWG `host`), and the
/// query string and userinfo are dropped.
pub fn describe_url(url: &Url) -> String {
    format!("{}{}", url_authority(url), url.path())
}

fn url_authority(url: &Url) -> String {
    let host = match url.host() {
        Some(Host::Ipv6(address)) => format!("[{address}]"),
        Some(Host::Ipv4(address)) => address.to_string(),
        Some(Host::Domain(domain)) => domain.to_string(),
        None => String::new(),
    };
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    }
}

fn url_host_for_check(url: &Url) -> String {
    match url.host() {
        Some(Host::Ipv6(address)) => address.to_string(),
        Some(Host::Ipv4(address)) => address.to_string(),
        Some(Host::Domain(domain)) => domain.to_string(),
        None => String::new(),
    }
}

/// Short, credential-free description of a raw `Location` header.
fn describe_location_header(value: &str) -> String {
    let mut stripped: Option<String> = None;
    if let Some(scheme_end) = value.find("://") {
        let scheme = &value[..scheme_end];
        let scheme_valid = !scheme.is_empty()
            && scheme
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_alphabetic())
            && scheme.chars().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
            });
        if scheme_valid {
            let after_scheme = scheme_end + 3;
            let authority_end = value[after_scheme..]
                .find(['/', '?', '#'])
                .map(|offset| after_scheme + offset)
                .unwrap_or(value.len());
            let authority = &value[after_scheme..authority_end];
            if let Some(at) = authority.rfind('@') {
                let mut rebuilt = String::with_capacity(value.len());
                rebuilt.push_str(&value[..after_scheme]);
                rebuilt.push_str(&authority[at + 1..]);
                rebuilt.push_str(&value[authority_end..]);
                stripped = Some(rebuilt);
            }
        }
    }
    let effective = stripped.as_deref().unwrap_or(value);
    let end = effective.find(['?', '#']).unwrap_or(effective.len());
    truncate_location(&effective[..end])
}

fn truncate_location(value: &str) -> String {
    if value.chars().count() > 200 {
        let mut truncated: String = value.chars().take(200).collect();
        truncated.push('…');
        truncated
    } else {
        value.to_string()
    }
}

/// A supported media source; `url`, `data_uri`, `base64` and `path` are
/// mutually exclusive.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaSource {
    /// Full `data:<mime>;base64,<payload>` URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_uri: Option<String>,
    /// Bare base64 payload (no `data:` prefix).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base64: Option<String>,
    /// Declared MIME type; sniffed when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    /// Remote `http(s)` URL, fetched by the gateway.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Local filesystem path; requires `OPENCODE_ALLOW_LOCAL_FILES=true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// File name hint, used for MIME inference and logging.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Injected host resolver used for deterministic DNS tests and advanced hosts.
///
/// The returned addresses are validated (when private media URLs are disabled)
/// and pinned for the dial, so the guard and the connection cannot disagree.
#[async_trait]
pub trait HostResolver: Send + Sync {
    async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, String>;
}

/// Options for resolving one attachment.
#[derive(Clone, Default)]
pub struct ResolveOptions {
    /// Request field name reported in validation errors (default `attachment`).
    pub field: Option<String>,
    /// Cancellation token from the inbound request.
    pub signal: Option<CancelToken>,
    /// Shared request budget.
    pub budget: Option<MediaBudget>,
    /// Optional custom DNS resolver, used for every hop and pinned for dial.
    pub resolver: Option<Arc<dyn HostResolver>>,
}

/// Why a source was never fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OmissionReason {
    Count,
    Bytes,
}

impl OmissionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Bytes => "bytes",
        }
    }
}

impl std::fmt::Display for OmissionReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Hard ceiling for one request's media.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MediaBudgetLimits {
    pub max_count: u64,
    pub max_bytes: u64,
}

impl MediaBudgetLimits {
    pub fn new(max_count: u64, max_bytes: u64) -> Self {
        Self {
            max_count,
            max_bytes,
        }
    }
}

impl From<(u64, u64)> for MediaBudgetLimits {
    fn from((max_count, max_bytes): (u64, u64)) -> Self {
        Self {
            max_count,
            max_bytes,
        }
    }
}

impl From<&MediaBudgetLimits> for MediaBudgetLimits {
    fn from(limits: &MediaBudgetLimits) -> Self {
        *limits
    }
}

struct BudgetInner {
    used_count: AtomicU64,
    used_bytes: AtomicU64,
}

/// Request-level media budget.
///
/// The count slot is claimed synchronously before the first `await` of an
/// attachment. The byte side is an admission ledger: bytes are booked only
/// once the payload size is known, and a payload that does not fit is refused
/// whole.
#[derive(Clone)]
pub struct MediaBudget {
    pub max_count: u64,
    pub max_bytes: u64,
    inner: Arc<BudgetInner>,
}

impl MediaBudget {
    fn new(limits: MediaBudgetLimits) -> Self {
        Self {
            max_count: limits.max_count,
            max_bytes: limits.max_bytes,
            inner: Arc::new(BudgetInner {
                used_count: AtomicU64::new(0),
                used_bytes: AtomicU64::new(0),
            }),
        }
    }

    pub fn limits(&self) -> MediaBudgetLimits {
        MediaBudgetLimits {
            max_count: self.max_count,
            max_bytes: self.max_bytes,
        }
    }

    pub fn used_count(&self) -> u64 {
        self.inner.used_count.load(Ordering::SeqCst)
    }

    pub fn used_bytes(&self) -> u64 {
        self.inner.used_bytes.load(Ordering::SeqCst)
    }

    /// Claim one of the `max_count` slots; `false` when they are all taken.
    pub fn claim_slot(&self) -> bool {
        loop {
            let current = self.inner.used_count.load(Ordering::SeqCst);
            if current >= self.max_count {
                return false;
            }
            if self
                .inner
                .used_count
                .compare_exchange_weak(current, current + 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Give a claimed slot back after a failed resolution.
    pub fn release_slot(&self) {
        loop {
            let current = self.inner.used_count.load(Ordering::SeqCst);
            let next = current.saturating_sub(1);
            if self
                .inner
                .used_count
                .compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return;
            }
        }
    }

    /// Book `bytes` when they still fit; `false` books nothing.
    pub fn admit(&self, bytes: u64) -> bool {
        loop {
            let current = self.inner.used_bytes.load(Ordering::SeqCst);
            let Some(next) = current.checked_add(bytes) else {
                return false;
            };
            if next > self.max_bytes {
                return false;
            }
            if self
                .inner
                .used_bytes
                .compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }
}

impl std::fmt::Debug for MediaBudget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MediaBudget")
            .field("max_count", &self.max_count)
            .field("max_bytes", &self.max_bytes)
            .field("used_count", &self.used_count())
            .field("used_bytes", &self.used_bytes())
            .finish()
    }
}

impl From<&MediaBudget> for MediaBudgetLimits {
    fn from(budget: &MediaBudget) -> Self {
        budget.limits()
    }
}

/// Create the per-request budget shared by every attachment of one request.
pub fn create_media_budget(limits: impl Into<MediaBudgetLimits>) -> MediaBudget {
    MediaBudget::new(limits.into())
}

/// Marker rejection for a source the request budget cannot fit.
///
/// It carries a 400 `attachment_omitted` `ApiError`, so it can never turn into
/// a 500 if it escapes.
#[derive(Debug, Clone, PartialEq)]
pub struct AttachmentOmittedError {
    pub reason: OmissionReason,
    pub error: ApiError,
}

impl AttachmentOmittedError {
    pub fn new(reason: OmissionReason, field: &str, limits: impl Into<MediaBudgetLimits>) -> Self {
        let limits = limits.into();
        let message = match reason {
            OmissionReason::Count => format!(
                "Attachment was not fetched: the request already claimed its {}-attachment limit.",
                limits.max_count
            ),
            OmissionReason::Bytes => format!(
                "Attachment was not fetched: the request already filled its {}-byte combined attachment budget.",
                limits.max_bytes
            ),
        };
        Self {
            reason,
            error: ApiError::bad_request(message)
                .with_code("attachment_omitted")
                .with_param(field),
        }
    }

    pub fn into_api_error(self) -> ApiError {
        self.error
    }

    pub fn api_error(&self) -> &ApiError {
        &self.error
    }
}

impl std::fmt::Display for AttachmentOmittedError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.error.message)
    }
}

impl std::error::Error for AttachmentOmittedError {}

impl From<AttachmentOmittedError> for ApiError {
    fn from(error: AttachmentOmittedError) -> Self {
        error.error
    }
}

/// Error returned by [`resolve_attachment`]: either a fixed API error or a
/// budget omission that a direct caller can distinguish.
#[derive(Debug, Clone, PartialEq)]
pub enum MediaError {
    Api(ApiError),
    Omitted(AttachmentOmittedError),
}

impl MediaError {
    pub fn reason(&self) -> Option<OmissionReason> {
        match self {
            Self::Api(_) => None,
            Self::Omitted(error) => Some(error.reason),
        }
    }

    pub fn api_error(&self) -> &ApiError {
        match self {
            Self::Api(error) => error,
            Self::Omitted(error) => &error.error,
        }
    }

    pub fn into_api_error(self) -> ApiError {
        match self {
            Self::Api(error) => error,
            Self::Omitted(error) => error.error,
        }
    }
}

impl std::fmt::Display for MediaError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.api_error().message)
    }
}

impl std::error::Error for MediaError {}

impl From<ApiError> for MediaError {
    fn from(error: ApiError) -> Self {
        Self::Api(error)
    }
}

impl From<AttachmentOmittedError> for MediaError {
    fn from(error: AttachmentOmittedError) -> Self {
        Self::Omitted(error)
    }
}

impl From<MediaError> for ApiError {
    fn from(error: MediaError) -> Self {
        error.into_api_error()
    }
}

/// One source the budget refused, reported so the caller can tell the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedAttachment {
    /// Declaration index in the source list.
    pub index: usize,
    /// Name hint, when the source carried one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub reason: OmissionReason,
}

/// Sink called for every omitted source. Returning an error aborts the batch
/// and is rethrown to the caller; the batch settles cleanly first.
pub type OmitCallback = Arc<dyn Fn(&OmittedAttachment) -> Result<(), ApiError> + Send + Sync>;

/// Options for resolving a batch of attachments under one pool and budget.
#[derive(Clone, Default)]
pub struct ResolveAttachmentsOptions {
    pub field: Option<String>,
    pub signal: Option<CancelToken>,
    pub budget: Option<MediaBudget>,
    pub resolver: Option<Arc<dyn HostResolver>>,
    /// In-flight downloads; clamped to 1..8. Default 4.
    pub concurrency: Option<usize>,
    /// Called for every omitted source in declaration order.
    pub on_omit: Option<OmitCallback>,
}

/// Result of a batch resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveAttachmentsResult {
    /// Resolved attachments, in declaration order.
    pub attachments: Vec<Attachment>,
    /// Sources that were never fetched because the budget was spent.
    pub omitted: Vec<OmittedAttachment>,
}

// ------------------------------------------------------------- error helpers ---

fn api_error(message: impl Into<String>, code: &str, field: &str) -> ApiError {
    ApiError::bad_request(message)
        .with_code(code)
        .with_param(field)
}

fn no_source_error(field: &str) -> ApiError {
    api_error(
        "Attachment has no source: provide dataUri, base64, url or path.",
        "invalid_attachment",
        field,
    )
}

fn too_large_payload_error(field: &str, limit_bytes: u64) -> ApiError {
    api_error(
        format!("Attachment payload is larger than the {limit_bytes}-byte limit."),
        "attachment_too_large",
        field,
    )
}

fn throw_if_aborted(signal: Option<&CancelToken>, field: &str) -> Result<(), ApiError> {
    if signal.is_some_and(CancelToken::is_cancelled) {
        return Err(api_error(
            "Client closed the request before the attachment was resolved.",
            "attachment_download_failed",
            field,
        ));
    }
    Ok(())
}

// --------------------------------------------------------------- data URIs ---

fn parse_data_uri(value: &str) -> Option<(&str, &str)> {
    let bytes = value.as_bytes();
    if bytes.len() < 5 || !bytes[..5].eq_ignore_ascii_case(b"data:") {
        return None;
    }
    let rest = &value[5..];
    let comma = rest.find(',')?;
    Some((&rest[..comma], &rest[comma + 1..]))
}

fn has_base64_flag(meta: &str) -> bool {
    meta.split(';')
        .skip(1)
        .any(|part| part.eq_ignore_ascii_case("base64"))
}

fn declared_mime_from_meta(meta: &str) -> Option<String> {
    normalise_mime_type(meta.split(';').next().unwrap_or(""))
}

fn strip_base64_whitespace(payload: &str) -> String {
    payload
        .chars()
        .filter(|character| !character.is_whitespace() && *character != '\u{FEFF}')
        .collect()
}

fn assert_encoded_within_limit(
    payload: &str,
    field: &str,
    limit_bytes: u64,
) -> Result<(), ApiError> {
    let max_encoded = (u128::from(limit_bytes) * 4).div_ceil(3) + 4;
    if payload.len() as u128 > max_encoded {
        return Err(too_large_payload_error(field, limit_bytes));
    }
    Ok(())
}

fn is_base64_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'_' | b'-')
}

fn assert_base64_shape(payload: &str, field: &str) -> Result<(), ApiError> {
    let cleaned = if payload.chars().any(|character| character.is_whitespace()) {
        strip_base64_whitespace(payload)
    } else {
        payload.to_string()
    };
    if cleaned.is_empty() {
        return Err(api_error(
            "Attachment payload is empty.",
            "invalid_attachment",
            field,
        ));
    }
    let bytes = cleaned.as_bytes();
    let padding = bytes.iter().rev().take_while(|byte| **byte == b'=').count();
    if padding > 2 || bytes[..bytes.len() - padding].contains(&b'=') {
        return Err(api_error(
            "Attachment payload is not valid base64.",
            "invalid_attachment",
            field,
        ));
    }
    if !bytes
        .iter()
        .all(|byte| *byte == b'=' || is_base64_char(*byte))
    {
        return Err(api_error(
            "Attachment payload is not valid base64.",
            "invalid_attachment",
            field,
        ));
    }
    let remainder = cleaned.len() % 4;
    if remainder == 1 || (cleaned.ends_with('=') && remainder != 0) {
        return Err(api_error(
            "Attachment payload is not valid base64.",
            "invalid_attachment",
            field,
        ));
    }
    Ok(())
}

fn decode_base64(payload: &str, field: &str) -> Result<Vec<u8>, ApiError> {
    assert_base64_shape(payload, field)?;
    let mut normalised = if payload.contains('-') || payload.contains('_') {
        payload.replace('-', "+").replace('_', "/")
    } else {
        payload.to_string()
    };
    while normalised.len() % 4 != 0 {
        normalised.push('=');
    }
    let buffer = MEDIA_BASE64_DECODE
        .decode(normalised.as_bytes())
        .map_err(|_| {
            api_error(
                "Attachment payload is not valid base64.",
                "invalid_attachment",
                field,
            )
        })?;
    if buffer.is_empty() {
        return Err(api_error(
            "Attachment payload decoded to zero bytes.",
            "invalid_attachment",
            field,
        ));
    }
    Ok(buffer)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn decode_text_data_uri_payload(
    payload: &str,
    field: &str,
    limit_bytes: u64,
) -> Result<Vec<u8>, ApiError> {
    if payload.is_empty() {
        return Err(api_error(
            "Attachment is empty.",
            "invalid_attachment",
            field,
        ));
    }
    if payload.encode_utf16().count() as u128 > u128::from(limit_bytes) * 3 + 8 {
        return Err(too_large_payload_error(field, limit_bytes));
    }
    let bytes = payload.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(api_error(
                    "Malformed percent-encoding in a non-base64 data URI.",
                    "invalid_attachment",
                    field,
                ));
            }
            let Some(high) = hex_value(bytes[index + 1]) else {
                return Err(api_error(
                    "Malformed percent-encoding in a non-base64 data URI.",
                    "invalid_attachment",
                    field,
                ));
            };
            let Some(low) = hex_value(bytes[index + 2]) else {
                return Err(api_error(
                    "Malformed percent-encoding in a non-base64 data URI.",
                    "invalid_attachment",
                    field,
                ));
            };
            decoded.push((high << 4) | low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    let text = String::from_utf8(decoded).map_err(|_| {
        api_error(
            "Malformed percent-encoding in a non-base64 data URI.",
            "invalid_attachment",
            field,
        )
    })?;
    let buffer = text.into_bytes();
    if buffer.len() as u64 > limit_bytes {
        return Err(too_large_payload_error(field, limit_bytes));
    }
    Ok(buffer)
}

/// Validate a source's encoded payload without fetching or decoding it.
pub fn assert_encoded_source_valid(
    source: &MediaSource,
    field: &str,
    limit_bytes: u64,
) -> Result<(), ApiError> {
    let has_payload = [
        source.data_uri.as_deref(),
        source.base64.as_deref(),
        source.url.as_deref(),
        source.path.as_deref(),
    ]
    .into_iter()
    .flatten()
    .any(|value| !value.is_empty());
    if !has_payload {
        return Err(no_source_error(field));
    }
    if let Some(base64) = source.base64.as_deref() {
        let payload = strip_base64_whitespace(base64);
        assert_encoded_within_limit(&payload, field, limit_bytes)?;
        assert_base64_shape(&payload, field)?;
        return Ok(());
    }
    if let Some(data_uri) = source.data_uri.as_deref() {
        let Some((meta, payload)) = parse_data_uri(data_uri) else {
            return Err(api_error(
                "Malformed data URI in attachment.",
                "invalid_attachment",
                field,
            ));
        };
        if has_base64_flag(meta) {
            let encoded = strip_base64_whitespace(payload);
            assert_encoded_within_limit(&encoded, field, limit_bytes)?;
            assert_base64_shape(&encoded, field)?;
        } else {
            decode_text_data_uri_payload(payload, field, limit_bytes)?;
        }
    }
    Ok(())
}

/// Build a `data:` URI from an attachment payload.
pub fn build_data_uri(attachment: &Attachment) -> String {
    format!("data:{};base64,{}", attachment.mime, attachment.data)
}

fn assert_within_budget(
    bytes: u64,
    field: &str,
    name: Option<&str>,
    limit_bytes: u64,
) -> Result<(), ApiError> {
    if bytes > limit_bytes {
        let name_part = name
            .filter(|name| !name.is_empty())
            .map(|name| format!(" '{name}'"))
            .unwrap_or_default();
        return Err(api_error(
            format!("Attachment{name_part} is {bytes} bytes, above the {limit_bytes}-byte limit."),
            "attachment_too_large",
            field,
        ));
    }
    Ok(())
}

fn sniff_or_declare(buffer: &[u8], declared: Option<&str>, name: Option<&str>) -> String {
    let from_name = name
        .filter(|value| !value.is_empty())
        .and_then(mime_from_file_name);
    let fallback = normalise_mime_type(declared.unwrap_or(""))
        .or_else(|| normalise_mime_type(from_name.unwrap_or("")));
    let sniffed = sniff_mime(buffer, fallback.as_deref());
    if sniffed != "application/octet-stream" {
        sniffed
    } else {
        fallback.unwrap_or_else(|| "application/octet-stream".to_string())
    }
}

fn to_attachment(
    buffer: &[u8],
    mime: String,
    name: Option<String>,
    field: &str,
    origin: String,
) -> Result<Attachment, ApiError> {
    if buffer.is_empty() {
        return Err(api_error(
            "Attachment is empty.",
            "invalid_attachment",
            field,
        ));
    }
    let name = name.filter(|value| !value.is_empty());
    Ok(Attachment {
        data: base64::engine::general_purpose::STANDARD.encode(buffer),
        kind: kind_from_mime(&mime),
        mime,
        name,
        origin: Some(origin),
        size: Some(buffer.len() as u64),
    })
}

fn retained_bytes(attachment: &Attachment) -> u64 {
    attachment
        .size
        .unwrap_or_else(|| (attachment.data.len() as u64 * 3) / 4)
}

fn resolve_data_uri(
    source: &MediaSource,
    _config: &Config,
    field: &str,
    limit_bytes: u64,
) -> Result<Attachment, ApiError> {
    let Some((meta, payload)) = parse_data_uri(source.data_uri.as_deref().unwrap_or("")) else {
        return Err(api_error(
            "Malformed data URI in attachment.",
            "invalid_attachment",
            field,
        ));
    };
    let is_base64 = has_base64_flag(meta);
    let declared_mime = declared_mime_from_meta(meta);
    let buffer = if is_base64 {
        let encoded = strip_base64_whitespace(payload);
        assert_encoded_within_limit(&encoded, field, limit_bytes)?;
        decode_base64(&encoded, field)?
    } else {
        decode_text_data_uri_payload(payload, field, limit_bytes)?
    };
    assert_within_budget(
        buffer.len() as u64,
        field,
        source.name.as_deref(),
        limit_bytes,
    )?;
    let mime = sniff_or_declare(
        &buffer,
        declared_mime.as_deref().or(source.mime.as_deref()),
        source.name.as_deref(),
    );
    to_attachment(
        &buffer,
        mime,
        source.name.clone(),
        field,
        "data-uri".to_string(),
    )
}

fn resolve_base64(
    source: &MediaSource,
    field: &str,
    limit_bytes: u64,
) -> Result<Attachment, ApiError> {
    let payload = strip_base64_whitespace(source.base64.as_deref().unwrap_or(""));
    assert_encoded_within_limit(&payload, field, limit_bytes)?;
    let buffer = decode_base64(&payload, field)?;
    assert_within_budget(
        buffer.len() as u64,
        field,
        source.name.as_deref(),
        limit_bytes,
    )?;
    let mime = sniff_or_declare(&buffer, source.mime.as_deref(), source.name.as_deref());
    to_attachment(
        &buffer,
        mime,
        source.name.clone(),
        field,
        "base64".to_string(),
    )
}

async fn resolve_source(
    source: &MediaSource,
    config: &Config,
    field: &str,
    limit_bytes: u64,
    signal: Option<&CancelToken>,
    resolver: Option<&Arc<dyn HostResolver>>,
    clients: &MediaClientCache,
) -> Result<Attachment, ApiError> {
    let provided = [
        source.data_uri.as_deref(),
        source.base64.as_deref(),
        source.url.as_deref(),
        source.path.as_deref(),
    ]
    .into_iter()
    .flatten()
    .filter(|value| !value.is_empty())
    .count();
    if provided == 0 {
        return Err(no_source_error(field));
    }
    if provided > 1 {
        return Err(api_error(
            "Attachment must use exactly one source (dataUri, base64, url or path).",
            "invalid_attachment",
            field,
        ));
    }
    if source
        .data_uri
        .as_deref()
        .is_some_and(|value| !value.is_empty())
    {
        return resolve_data_uri(source, config, field, limit_bytes);
    }
    if source
        .base64
        .as_deref()
        .is_some_and(|value| !value.is_empty())
    {
        return resolve_base64(source, field, limit_bytes);
    }
    if source.url.as_deref().is_some_and(|value| !value.is_empty()) {
        return resolve_url(
            source,
            config,
            field,
            limit_bytes,
            signal,
            resolver,
            clients,
        )
        .await;
    }
    resolve_local_file(source, config, field, limit_bytes, signal).await
}

// ---------------------------------------------------------------- public API ---

/// Resolve any supported media source into an attachment.
pub async fn resolve_attachment(
    source: &MediaSource,
    config: &Config,
    options: ResolveOptions,
) -> Result<Attachment, MediaError> {
    let field = options.field.as_deref().unwrap_or("attachment");
    throw_if_aborted(options.signal.as_ref(), field).map_err(MediaError::Api)?;
    let budget = options.budget.clone();
    let mut limit_bytes = config.max_attachment_bytes;
    if let Some(budget) = &budget {
        if !budget.claim_slot() {
            return Err(MediaError::Omitted(AttachmentOmittedError::new(
                OmissionReason::Count,
                field,
                budget,
            )));
        }
        limit_bytes = config.max_attachment_bytes.min(budget.max_bytes);
    }
    let clients = MediaClientCache::default();
    let result = resolve_source(
        source,
        config,
        field,
        limit_bytes,
        options.signal.as_ref(),
        options.resolver.as_ref(),
        &clients,
    )
    .await;
    match result {
        Ok(attachment) => {
            if let Some(budget) = &budget {
                if !budget.admit(retained_bytes(&attachment)) {
                    budget.release_slot();
                    return Err(MediaError::Omitted(AttachmentOmittedError::new(
                        OmissionReason::Bytes,
                        field,
                        budget,
                    )));
                }
            }
            Ok(attachment)
        }
        Err(error) => {
            if let Some(budget) = &budget {
                budget.release_slot();
            }
            Err(MediaError::Api(error))
        }
    }
}

/// Render omissions as the prompt note the model reads.
pub fn format_omission_note(omitted: &[OmittedAttachment], limits: MediaBudgetLimits) -> String {
    if omitted.is_empty() {
        return String::new();
    }
    let over_byte_budget = omitted
        .iter()
        .any(|entry| entry.reason == OmissionReason::Bytes);
    let labels = omitted
        .iter()
        .map(|entry| {
            let label = entry
                .name
                .clone()
                .unwrap_or_else(|| format!("attachment #{}", entry.index + 1));
            match entry.reason {
                OmissionReason::Count => {
                    format!("{label} (over the {}-file limit)", limits.max_count)
                }
                OmissionReason::Bytes => label,
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let suffix = if over_byte_budget {
        format!(
            " - the request exceeded the {}-byte combined attachment budget",
            limits.max_bytes
        )
    } else {
        String::new()
    };
    format!("[attachments omitted: {labels}{suffix}]")
}

// -------------------------------------------------------------- batch pool ---

enum Decision {
    Resolved(Attachment),
    Omitted(OmissionReason),
}

struct BatchState {
    cursor: usize,
    in_flight: usize,
    next_admit: usize,
    decisions: HashMap<usize, Decision>,
    attachments: Vec<Attachment>,
    omitted: Vec<OmittedAttachment>,
    failure: Option<ApiError>,
    sink_failure: Option<ApiError>,
}

impl BatchState {
    fn new() -> Self {
        Self {
            cursor: 0,
            in_flight: 0,
            next_admit: 0,
            decisions: HashMap::new(),
            attachments: Vec::new(),
            omitted: Vec::new(),
            failure: None,
            sink_failure: None,
        }
    }
}

struct BatchContext<'a> {
    config: &'a Config,
    field: &'a str,
    limit_bytes: u64,
    sources: &'a [MediaSource],
    budget: &'a MediaBudget,
    controller: &'a CancelToken,
    on_omit: Option<&'a OmitCallback>,
    resolver: Option<&'a Arc<dyn HostResolver>>,
    clients: &'a MediaClientCache,
}

fn drain_state(context: &BatchContext<'_>, state: &mut BatchState) {
    loop {
        let index = state.next_admit;
        let Some(decision) = state.decisions.remove(&index) else {
            return;
        };
        state.next_admit += 1;
        match decision {
            Decision::Omitted(reason) => {
                let name = context
                    .sources
                    .get(index)
                    .and_then(|source| source.name.clone());
                let omission = OmittedAttachment {
                    index,
                    name,
                    reason,
                };
                state.omitted.push(omission.clone());
                if state.sink_failure.is_none() {
                    if let Some(callback) = context.on_omit {
                        if let Err(error) = callback(&omission) {
                            state.sink_failure = Some(error);
                            context.controller.cancel();
                        }
                    }
                }
            }
            Decision::Resolved(attachment) => state.attachments.push(attachment),
        }
    }
}

async fn media_worker(
    context: &BatchContext<'_>,
    state: &tokio::sync::Mutex<BatchState>,
    slot_tx: &tokio::sync::watch::Sender<u64>,
) {
    enum Step {
        Wait,
        Done(OmissionReason),
        Proceed,
    }

    loop {
        let index = {
            let mut guard = state.lock().await;
            if guard.failure.is_some() || guard.sink_failure.is_some() {
                return;
            }
            let index = guard.cursor;
            guard.cursor += 1;
            index
        };
        if index >= context.sources.len() {
            return;
        }
        let source = &context.sources[index];
        let mut slot_rx = slot_tx.subscribe();
        loop {
            let step = {
                let mut guard = state.lock().await;
                if guard.failure.is_some() || guard.sink_failure.is_some() {
                    return;
                }
                if !context.budget.claim_slot() {
                    if guard.in_flight == 0 {
                        guard
                            .decisions
                            .insert(index, Decision::Omitted(OmissionReason::Count));
                        Step::Done(OmissionReason::Count)
                    } else {
                        Step::Wait
                    }
                } else if context.budget.used_bytes() >= context.budget.max_bytes {
                    context.budget.release_slot();
                    guard
                        .decisions
                        .insert(index, Decision::Omitted(OmissionReason::Bytes));
                    Step::Done(OmissionReason::Bytes)
                } else {
                    guard.in_flight += 1;
                    Step::Proceed
                }
            };
            match step {
                Step::Wait => {
                    let _ = slot_rx.changed().await;
                }
                Step::Done(reason) => {
                    {
                        let mut guard = state.lock().await;
                        drain_state(context, &mut guard);
                    }
                    if reason == OmissionReason::Bytes {
                        slot_tx.send_modify(|version| {
                            *version = version.wrapping_add(1);
                        });
                    }
                    break;
                }
                Step::Proceed => {
                    let result = match throw_if_aborted(Some(context.controller), context.field) {
                        Ok(()) => {
                            resolve_source(
                                source,
                                context.config,
                                context.field,
                                context.limit_bytes,
                                Some(context.controller),
                                context.resolver,
                                context.clients,
                            )
                            .await
                        }
                        Err(error) => Err(error),
                    };
                    match result {
                        Ok(attachment) => {
                            if context.budget.admit(retained_bytes(&attachment)) {
                                {
                                    let mut guard = state.lock().await;
                                    guard
                                        .decisions
                                        .insert(index, Decision::Resolved(attachment));
                                }
                            } else {
                                context.budget.release_slot();
                                {
                                    let mut guard = state.lock().await;
                                    guard
                                        .decisions
                                        .insert(index, Decision::Omitted(OmissionReason::Bytes));
                                }
                            }
                            {
                                let mut guard = state.lock().await;
                                drain_state(context, &mut guard);
                            }
                            {
                                let mut guard = state.lock().await;
                                guard.in_flight = guard.in_flight.saturating_sub(1);
                            }
                            slot_tx.send_modify(|version| {
                                *version = version.wrapping_add(1);
                            });
                            break;
                        }
                        Err(error) => {
                            context.budget.release_slot();
                            {
                                let mut guard = state.lock().await;
                                guard.in_flight = guard.in_flight.saturating_sub(1);
                                if guard.failure.is_none() {
                                    guard.failure = Some(error);
                                    context.controller.cancel();
                                }
                            }
                            slot_tx.send_modify(|version| {
                                *version = version.wrapping_add(1);
                            });
                            return;
                        }
                    }
                }
            }
        }
    }
}

/// Resolve many sources under one request budget and one abort controller.
pub async fn resolve_attachments(
    sources: &[MediaSource],
    config: &Config,
    options: ResolveAttachmentsOptions,
) -> Result<ResolveAttachmentsResult, ApiError> {
    let field = options
        .field
        .clone()
        .unwrap_or_else(|| "attachment".to_string());
    throw_if_aborted(options.signal.as_ref(), &field)?;
    let budget = options.budget.clone().unwrap_or_else(|| {
        create_media_budget(MediaBudgetLimits {
            max_count: config.max_attachments,
            max_bytes: config.max_attachment_bytes,
        })
    });
    let limit_bytes = config.max_attachment_bytes.min(budget.max_bytes);
    if sources.is_empty() {
        return Ok(ResolveAttachmentsResult {
            attachments: Vec::new(),
            omitted: Vec::new(),
        });
    }
    let controller = match &options.signal {
        Some(caller) => caller.child_token(),
        None => CancelToken::new(),
    };
    let requested = options.concurrency.unwrap_or(DEFAULT_MEDIA_CONCURRENCY);
    let bounded = requested.clamp(1, MAX_MEDIA_CONCURRENCY);
    let pool_size = bounded.min(sources.len().max(1));
    let on_omit = options.on_omit.clone();
    let resolver = options.resolver.clone();
    let state = tokio::sync::Mutex::new(BatchState::new());
    let (slot_tx, _slot_rx) = tokio::sync::watch::channel(0u64);
    let clients = MediaClientCache::default();
    let context = BatchContext {
        config,
        field: &field,
        limit_bytes,
        sources,
        budget: &budget,
        controller: &controller,
        on_omit: on_omit.as_ref(),
        resolver: resolver.as_ref(),
        clients: &clients,
    };
    let workers = (0..pool_size).map(|_| media_worker(&context, &state, &slot_tx));
    futures_util::future::join_all(workers).await;
    let mut state = state.into_inner();
    if let Some(error) = state.sink_failure.take() {
        return Err(error);
    }
    if let Some(error) = state.failure.take() {
        return Err(error);
    }
    drain_state(&context, &mut state);
    if let Some(error) = state.sink_failure.take() {
        return Err(error);
    }
    if let Some(error) = state.failure.take() {
        return Err(error);
    }
    state.omitted.sort_by_key(|entry| entry.index);
    Ok(ResolveAttachmentsResult {
        attachments: state.attachments,
        omitted: state.omitted,
    })
}

// ------------------------------------------------------------- remote media ---

fn parse_http_url(value: Option<&str>, field: &str) -> Result<Url, ApiError> {
    let parsed = value
        .ok_or_else(|| {
            api_error(
                format!("Invalid attachment URL ({field})."),
                "invalid_attachment",
                field,
            )
        })
        .and_then(|value| {
            Url::parse(value).map_err(|_| {
                api_error(
                    format!("Invalid attachment URL ({field})."),
                    "invalid_attachment",
                    field,
                )
            })
        })?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(api_error(
            format!("Unsupported attachment URL protocol: {}:", parsed.scheme()),
            "invalid_attachment",
            field,
        ));
    }
    Ok(parsed)
}

fn is_redirect(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

enum RedirectRejection {
    Scheme(ApiError),
    Downgrade(ApiError),
}

fn validate_redirect_target(
    current: &Url,
    next: &Url,
    field: &str,
) -> Result<(), RedirectRejection> {
    if let Err(error) = parse_http_url(Some(next.as_str()), field) {
        return Err(RedirectRejection::Scheme(error));
    }
    if current.scheme() == "https" && next.scheme() == "http" {
        return Err(RedirectRejection::Downgrade(api_error(
            "Attachment redirect downgraded HTTPS to HTTP.",
            "attachment_download_failed",
            field,
        )));
    }
    Ok(())
}

fn parse_js_number(value: &str) -> f64 {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return 0.0;
    }
    trimmed.parse::<f64>().unwrap_or(f64::NAN)
}

fn format_js_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e21 {
        format!("{value:.0}")
    } else {
        format!("{value}")
    }
}

fn errno_name(code: i32) -> Option<&'static str> {
    #[cfg(unix)]
    {
        if code == libc::ECONNREFUSED {
            return Some("ECONNREFUSED");
        }
        if code == libc::ECONNRESET {
            return Some("ECONNRESET");
        }
        if code == libc::ETIMEDOUT {
            return Some("ETIMEDOUT");
        }
        if code == libc::EHOSTUNREACH {
            return Some("EHOSTUNREACH");
        }
        if code == libc::ENETUNREACH {
            return Some("ENETUNREACH");
        }
        if code == libc::EADDRNOTAVAIL {
            return Some("EADDRNOTAVAIL");
        }
        if code == libc::ECONNABORTED {
            return Some("ECONNABORTED");
        }
        if code == libc::EPIPE {
            return Some("EPIPE");
        }
        if code == libc::EACCES {
            return Some("EACCES");
        }
        if code == libc::EPERM {
            return Some("EPERM");
        }
    }
    let _ = code;
    None
}

#[derive(Debug, Clone)]
struct TransportFailure {
    reason: String,
    aborted: bool,
}

impl TransportFailure {
    fn cancelled() -> Self {
        Self {
            reason: "aborted".to_string(),
            aborted: true,
        }
    }

    fn timeout(timeout_ms: u64) -> Self {
        Self {
            reason: format!("media fetch timed out after {timeout_ms} ms"),
            aborted: true,
        }
    }

    fn dns_failed() -> Self {
        Self {
            reason: "dns lookup failed".to_string(),
            aborted: false,
        }
    }

    fn reqwest(error: &reqwest::Error) -> Self {
        let mut reason = None;
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(current) = source {
            if let Some(io) = current.downcast_ref::<std::io::Error>() {
                if let Some(code) = io.raw_os_error() {
                    if let Some(name) = errno_name(code) {
                        reason = Some(name.to_string());
                        break;
                    }
                }
                reason = Some("io error".to_string());
                break;
            }
            source = current.source();
        }
        let reason = reason.unwrap_or_else(|| {
            if error.is_timeout() {
                "ETIMEDOUT".to_string()
            } else if error.is_connect() {
                "connect failed".to_string()
            } else if error.is_body() {
                "body error".to_string()
            } else if error.is_decode() {
                "decode error".to_string()
            } else {
                let debug = format!("{error:?}").to_ascii_lowercase();
                if debug.contains("invalid http") || debug.contains("parse") {
                    "invalid_http_response".to_string()
                } else {
                    "request error".to_string()
                }
            }
        });
        Self {
            reason,
            aborted: false,
        }
    }
}

enum UrlFailure {
    Api(ApiError),
    Transport {
        url: String,
        failure: TransportFailure,
    },
}

impl From<ApiError> for UrlFailure {
    fn from(error: ApiError) -> Self {
        Self::Api(error)
    }
}

enum PinnedError {
    Api(ApiError),
    Transport(TransportFailure),
}

struct PinnedResolver {
    addresses: Vec<SocketAddr>,
}

impl PinnedResolver {
    fn new(addresses: Vec<IpAddr>) -> Self {
        Self {
            addresses: addresses
                .into_iter()
                .map(|address| SocketAddr::new(address, 0))
                .collect(),
        }
    }
}

impl Resolve for PinnedResolver {
    fn resolve(&self, _name: Name) -> Resolving {
        let addresses = self.addresses.clone();
        let result: Result<Addrs, Box<dyn std::error::Error + Send + Sync>> =
            Ok(Box::new(addresses.into_iter()));
        Box::pin(std::future::ready(result))
    }
}

/// Per-call cache of reqwest clients keyed by the pinned address set.
///
/// Reusing a client across hops and attachments keeps its connection pool and
/// avoids rebuilding the TLS stack for every fetch, while each distinct pinned
/// address set still gets its own resolver so the validated addresses remain
/// the ones dialed.
#[derive(Default)]
struct MediaClientCache {
    clients: std::sync::Mutex<HashMap<Option<Vec<IpAddr>>, Arc<reqwest::Client>>>,
}

impl MediaClientCache {
    fn client(&self, pinned: Option<&[IpAddr]>) -> Result<Arc<reqwest::Client>, TransportFailure> {
        let key = pinned.map(<[IpAddr]>::to_vec);
        let mut clients = self
            .clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(client) = clients.get(&key) {
            return Ok(client.clone());
        }
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy();
        if let Some(addresses) = pinned {
            builder = builder.dns_resolver(Arc::new(PinnedResolver::new(addresses.to_vec())));
        }
        let (client, _ignored_extra_ca) =
            build_client(builder).map_err(|error| TransportFailure::reqwest(&error))?;
        let client = Arc::new(client);
        clients.insert(key, client.clone());
        Ok(client)
    }
}

fn lookup_semaphore() -> &'static Arc<tokio::sync::Semaphore> {
    static SEMAPHORE: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    SEMAPHORE.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_INFLIGHT_LOOKUPS)))
}

async fn lookup_addresses_within(
    hostname: &str,
    signal: &CancelToken,
    deadline: Instant,
    timeout_ms: u64,
    resolver: Option<&Arc<dyn HostResolver>>,
) -> Result<Vec<IpAddr>, TransportFailure> {
    if signal.is_cancelled() {
        return Err(TransportFailure::cancelled());
    }
    if Instant::now() >= deadline {
        return Err(TransportFailure::timeout(timeout_ms));
    }
    let semaphore = lookup_semaphore().clone();
    let permit = tokio::select! {
        biased;
        _ = signal.cancelled() => return Err(TransportFailure::cancelled()),
        _ = tokio::time::sleep_until(deadline) => return Err(TransportFailure::timeout(timeout_ms)),
        permit = semaphore.acquire_owned() => match permit {
            Ok(permit) => permit,
            Err(_) => return Err(TransportFailure::dns_failed()),
        },
    };
    if let Some(resolver) = resolver {
        let result = tokio::select! {
            biased;
            _ = signal.cancelled() => return Err(TransportFailure::cancelled()),
            _ = tokio::time::sleep_until(deadline) => return Err(TransportFailure::timeout(timeout_ms)),
            result = resolver.resolve(hostname) => result,
        };
        drop(permit);
        return result.map_err(|_| TransportFailure::dns_failed());
    }

    let host_owned = hostname.to_string();
    let handle = tokio::task::spawn_blocking(move || {
        use std::net::ToSocketAddrs;
        let _permit = permit;
        (host_owned.as_str(), 0u16)
            .to_socket_addrs()
            .map(|addresses| addresses.map(|address| address.ip()).collect::<Vec<_>>())
    });
    tokio::select! {
        biased;
        _ = signal.cancelled() => Err(TransportFailure::cancelled()),
        _ = tokio::time::sleep_until(deadline) => Err(TransportFailure::timeout(timeout_ms)),
        result = handle => match result {
            Ok(Ok(addresses)) => Ok(addresses),
            _ => Err(TransportFailure::dns_failed()),
        },
    }
}

async fn resolve_pinned_address(
    url: &Url,
    config: &Config,
    field: &str,
    signal: &CancelToken,
    deadline: Instant,
    timeout_ms: u64,
    resolver: Option<&Arc<dyn HostResolver>>,
) -> Result<Option<Vec<IpAddr>>, PinnedError> {
    if config.allow_private_media_urls && resolver.is_none() {
        return Ok(None);
    }
    let hostname = url_host_for_check(url);
    if !config.allow_private_media_urls && is_private_host(&hostname) {
        return Err(PinnedError::Api(api_error(
            format!(
                "Refusing to fetch a private network address ({hostname}); set OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true to allow it."
            ),
            "private_media_blocked",
            field,
        )));
    }
    if let Ok(address) = hostname.parse::<IpAddr>() {
        return Ok(Some(vec![address]));
    }
    let addresses = lookup_addresses_within(&hostname, signal, deadline, timeout_ms, resolver)
        .await
        .map_err(PinnedError::Transport)?;
    if addresses.is_empty() {
        return Err(PinnedError::Api(api_error(
            format!("Attachment host {hostname} resolved to no addresses."),
            "attachment_download_failed",
            field,
        )));
    }
    if !config.allow_private_media_urls {
        for address in &addresses {
            if is_private_host(&address.to_string()) {
                return Err(PinnedError::Api(api_error(
                    format!(
                        "Refusing to fetch {hostname}: it resolves to a private address ({address})."
                    ),
                    "private_media_blocked",
                    field,
                )));
            }
        }
    }
    Ok(Some(addresses))
}

async fn request_media(
    url: &Url,
    pinned: Option<&[IpAddr]>,
    clients: &MediaClientCache,
    signal: &CancelToken,
    deadline: Instant,
    timeout_ms: u64,
) -> Result<reqwest::Response, TransportFailure> {
    let client = clients.client(pinned)?;
    let mut clean = url.clone();
    let _ = clean.set_username("");
    let _ = clean.set_password(None);
    clean.set_fragment(None);
    let authority = url_authority(url);
    let request = client
        .get(clean)
        .header(reqwest::header::ACCEPT, "*/*")
        .header(reqwest::header::ACCEPT_ENCODING, "identity")
        .header(reqwest::header::USER_AGENT, "opencode-api/0.1")
        .header(reqwest::header::HOST, authority);
    let response = tokio::select! {
        biased;
        _ = signal.cancelled() => return Err(TransportFailure::cancelled()),
        _ = tokio::time::sleep_until(deadline) => return Err(TransportFailure::timeout(timeout_ms)),
        response = request.send() => response,
    };
    response.map_err(|error| TransportFailure::reqwest(&error))
}

enum ReadFailure {
    Api(ApiError),
    Transport(TransportFailure),
}

async fn read_bounded(
    mut response: reqwest::Response,
    max_bytes: u64,
    field: &str,
    signal: &CancelToken,
    deadline: Instant,
    timeout_ms: u64,
) -> Result<Vec<u8>, ReadFailure> {
    let mut output = Vec::new();
    loop {
        let chunk = tokio::select! {
            biased;
            _ = signal.cancelled() => return Err(ReadFailure::Transport(TransportFailure::cancelled())),
            _ = tokio::time::sleep_until(deadline) => return Err(ReadFailure::Transport(TransportFailure::timeout(timeout_ms))),
            chunk = response.chunk() => chunk,
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => {
                return Err(ReadFailure::Transport(TransportFailure::reqwest(&error)));
            }
        };
        let Some(bytes) = chunk else {
            break;
        };
        if (output.len() as u64).saturating_add(bytes.len() as u64) > max_bytes {
            return Err(ReadFailure::Api(api_error(
                format!("Attachment download exceeded the {max_bytes}-byte limit."),
                "attachment_too_large",
                field,
            )));
        }
        output.extend_from_slice(&bytes);
    }
    Ok(output)
}

fn derive_name(url: &Url, mime: Option<&str>) -> Option<String> {
    let pathname = url.path();
    let base = Path::new(pathname)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if !base.is_empty() && base != "/" && base != "." {
        return Some(base.to_string());
    }
    let mime = mime?;
    let extension = match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "application/pdf" => "pdf",
        "audio/mpeg" => "mp3",
        "audio/wav" => "wav",
        "video/mp4" => "mp4",
        "video/webm" => "webm",
        _ => return Some("attachment".to_string()),
    };
    Some(format!("attachment.{extension}"))
}

#[allow(clippy::too_many_arguments)]
async fn resolve_url_core(
    source: &MediaSource,
    config: &Config,
    field: &str,
    limit_bytes: u64,
    signal: Option<&CancelToken>,
    resolver: Option<&Arc<dyn HostResolver>>,
    clients: &MediaClientCache,
    initial: Url,
    deadline: Instant,
    timeout_ms: u64,
) -> Result<Attachment, UrlFailure> {
    let controller = signal.cloned().unwrap_or_else(CancelToken::new);
    let mut current = initial;
    for hop in 0..=MAX_REDIRECTS {
        let pinned = match resolve_pinned_address(
            &current,
            config,
            field,
            &controller,
            deadline,
            timeout_ms,
            resolver,
        )
        .await
        {
            Ok(pinned) => pinned,
            Err(PinnedError::Api(error)) => return Err(UrlFailure::Api(error)),
            Err(PinnedError::Transport(failure)) => {
                return Err(UrlFailure::Transport {
                    url: describe_url(&current),
                    failure,
                });
            }
        };
        if controller.is_cancelled() {
            return Err(UrlFailure::Transport {
                url: describe_url(&current),
                failure: TransportFailure::cancelled(),
            });
        }
        if Instant::now() >= deadline {
            return Err(UrlFailure::Transport {
                url: describe_url(&current),
                failure: TransportFailure::timeout(timeout_ms),
            });
        }
        let response = match request_media(
            &current,
            pinned.as_deref(),
            clients,
            &controller,
            deadline,
            timeout_ms,
        )
        .await
        {
            Ok(response) => response,
            Err(failure) => {
                return Err(UrlFailure::Transport {
                    url: describe_url(&current),
                    failure,
                });
            }
        };
        let status = response.status().as_u16();
        let location = header_value(response.headers(), "location");
        if !is_redirect(status) || location.is_none() {
            if !(200..300).contains(&status) {
                log_media_debug(
                    config,
                    debug_fields([
                        ("field", Value::String(field.to_string())),
                        ("url", Value::String(describe_url(&current))),
                        ("status", Value::from(u64::from(status))),
                    ]),
                    "attachment download failed with an HTTP error status",
                );
                return Err(UrlFailure::Api(api_error(
                    format!("Attachment download failed with HTTP {status}."),
                    "attachment_download_failed",
                    field,
                )));
            }
            let declared_length = parse_js_number(
                &header_value(response.headers(), "content-length")
                    .unwrap_or_else(|| "0".to_string()),
            );
            if declared_length.is_finite() && declared_length > limit_bytes as f64 {
                return Err(UrlFailure::Api(api_error(
                    format!(
                        "Attachment is larger than the {limit_bytes}-byte limit (content-length: {}).",
                        format_js_number(declared_length)
                    ),
                    "attachment_too_large",
                    field,
                )));
            }
            let encoding = normalise(
                &header_value(response.headers(), "content-encoding").unwrap_or_default(),
            );
            if !encoding.is_empty() && encoding != "identity" {
                return Err(UrlFailure::Api(api_error(
                    format!(
                        "Attachment download used an unsupported content-encoding: {encoding}."
                    ),
                    "attachment_download_failed",
                    field,
                )));
            }
            let header_mime = header_value(response.headers(), "content-type")
                .and_then(|value| normalise_mime_type(&value));
            let buffer = match read_bounded(
                response,
                limit_bytes,
                field,
                &controller,
                deadline,
                timeout_ms,
            )
            .await
            {
                Ok(buffer) => buffer,
                Err(ReadFailure::Api(error)) => return Err(UrlFailure::Api(error)),
                Err(ReadFailure::Transport(failure)) => {
                    return Err(UrlFailure::Transport {
                        url: describe_url(&current),
                        failure,
                    });
                }
            };
            let name = source
                .name
                .clone()
                .or_else(|| derive_name(&current, header_mime.as_deref()));
            let mime = sniff_or_declare(
                &buffer,
                header_mime.as_deref().or(source.mime.as_deref()),
                name.as_deref(),
            );
            let attachment = to_attachment(&buffer, mime, name, field, describe_url(&current))?;
            return Ok(attachment);
        }
        let location = location.unwrap_or_default();
        if hop == MAX_REDIRECTS {
            log_media_debug(
                config,
                debug_fields([
                    ("field", Value::String(field.to_string())),
                    ("url", Value::String(describe_url(&current))),
                    ("hops", Value::from(MAX_REDIRECTS as u64)),
                ]),
                "attachment URL exceeded the redirect limit",
            );
            return Err(UrlFailure::Api(api_error(
                format!("Attachment URL exceeded {MAX_REDIRECTS} redirects."),
                "attachment_download_failed",
                field,
            )));
        }
        let next = match current.join(&location) {
            Ok(next) => next,
            Err(_) => {
                log_media_debug(
                    config,
                    debug_fields([
                        ("field", Value::String(field.to_string())),
                        ("url", Value::String(describe_url(&current))),
                        (
                            "location",
                            Value::String(describe_location_header(&location)),
                        ),
                    ]),
                    "attachment redirect returned an invalid location",
                );
                return Err(UrlFailure::Api(api_error(
                    "Attachment redirect returned an invalid location.",
                    "attachment_download_failed",
                    field,
                )));
            }
        };
        // Release the hop body before the next-hop validation, so a rejected
        // redirect cannot park a connection.
        drop(response);
        match validate_redirect_target(&current, &next, field) {
            Err(RedirectRejection::Scheme(error)) => {
                log_media_debug(
                    config,
                    debug_fields([
                        ("field", Value::String(field.to_string())),
                        ("url", Value::String(describe_url(&current))),
                        ("next", Value::String(describe_url(&next))),
                        ("protocol", Value::String(format!("{}:", next.scheme()))),
                    ]),
                    "attachment redirect rejected by the scheme allow-list",
                );
                return Err(UrlFailure::Api(error));
            }
            Err(RedirectRejection::Downgrade(error)) => {
                log_media_debug(
                    config,
                    debug_fields([
                        ("field", Value::String(field.to_string())),
                        ("url", Value::String(describe_url(&current))),
                        ("next", Value::String(describe_url(&next))),
                    ]),
                    "attachment redirect downgraded https to http",
                );
                return Err(UrlFailure::Api(error));
            }
            Ok(()) => {}
        }
        current = next;
    }
    Err(UrlFailure::Api(api_error(
        format!("Attachment URL exceeded {MAX_REDIRECTS} redirects."),
        "attachment_download_failed",
        field,
    )))
}

async fn resolve_url(
    source: &MediaSource,
    config: &Config,
    field: &str,
    limit_bytes: u64,
    signal: Option<&CancelToken>,
    resolver: Option<&Arc<dyn HostResolver>>,
    clients: &MediaClientCache,
) -> Result<Attachment, ApiError> {
    if !config.allow_remote_media_urls {
        return Err(api_error(
            "Remote media URLs are disabled on this server (OPENCODE_ALLOW_REMOTE_MEDIA_URLS=false).",
            "remote_media_disabled",
            field,
        ));
    }
    let current = parse_http_url(source.url.as_deref(), field)?;
    let timeout_ms = config.media_fetch_timeout_ms.min(i32::MAX as u64);
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    match resolve_url_core(
        source,
        config,
        field,
        limit_bytes,
        signal,
        resolver,
        clients,
        current,
        deadline,
        timeout_ms,
    )
    .await
    {
        Ok(attachment) => Ok(attachment),
        Err(UrlFailure::Api(error)) => Err(error),
        Err(UrlFailure::Transport { url, failure }) => {
            log_media_debug(
                config,
                debug_fields([
                    ("field", Value::String(field.to_string())),
                    ("url", Value::String(url)),
                    ("reason", Value::String(failure.reason)),
                    ("aborted", Value::Bool(failure.aborted)),
                ]),
                "attachment download failed",
            );
            Err(api_error(
                "Attachment download failed.",
                "attachment_download_failed",
                field,
            ))
        }
    }
}

// --------------------------------------------------------------- local files ---

fn lexical_absolute(path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let mut output = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = output.pop();
            }
            other => output.push(other.as_os_str()),
        }
    }
    output
}

/// True when a path is the root itself or lives below one of the roots.
///
/// Comparison is lexical and component-aware; callers canonicalise real paths
/// before checking containment.
pub fn is_within_roots<C: AsRef<Path>, R: AsRef<Path>>(candidate: C, roots: &[R]) -> bool {
    let resolved = lexical_absolute(candidate.as_ref());
    for root in roots {
        let root_path = lexical_absolute(root.as_ref());
        if resolved == root_path {
            return true;
        }
        if let Ok(relative) = resolved.strip_prefix(&root_path) {
            if !relative.as_os_str().is_empty() {
                return true;
            }
        }
    }
    false
}

fn local_not_found_error(requested: &str, field: &str) -> ApiError {
    api_error(
        format!("Attachment file does not exist or is not readable: {requested}"),
        "attachment_not_found",
        field,
    )
}

fn local_not_readable_error(requested: &str, field: &str) -> ApiError {
    api_error(
        format!("Attachment file is not readable: {requested}"),
        "invalid_attachment",
        field,
    )
}

#[cfg(windows)]
fn windows_handle_identity<H: std::os::windows::io::AsRawHandle>(
    handle: &H,
) -> std::io::Result<(u32, u64)> {
    #[allow(dead_code)]
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }

    #[allow(dead_code)]
    #[repr(C)]
    #[derive(Default)]
    struct ByHandleFileInformation {
        file_attributes: u32,
        creation_time: FileTime,
        last_access_time: FileTime,
        last_write_time: FileTime,
        volume_serial_number: u32,
        file_size_high: u32,
        file_size_low: u32,
        number_of_links: u32,
        file_index_high: u32,
        file_index_low: u32,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetFileInformationByHandle(
            handle: std::os::windows::io::RawHandle,
            information: *mut ByHandleFileInformation,
        ) -> i32;
    }

    let mut information = ByHandleFileInformation::default();
    // SAFETY: `handle` is a live Windows handle borrowed for this call and
    // `information` is a valid writable BY_HANDLE_FILE_INFORMATION buffer.
    let ok = unsafe { GetFileInformationByHandle(handle.as_raw_handle(), &mut information) };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let index = ((information.file_index_high as u64) << 32) | information.file_index_low as u64;
    Ok((information.volume_serial_number, index))
}

fn local_io_error(
    error: std::io::Error,
    requested: &str,
    field: &str,
    config: &Config,
) -> ApiError {
    #[cfg(unix)]
    if let Some(code) = error.raw_os_error() {
        if code == libc::ENOENT || code == libc::ENOTDIR {
            return local_not_found_error(requested, field);
        }
        if code == libc::EACCES
            || code == libc::EPERM
            || code == libc::ELOOP
            || code == libc::EISDIR
            || code == libc::EBUSY
            || code == libc::ENXIO
            || code == libc::ENODEV
        {
            return local_not_readable_error(requested, field);
        }
    }
    #[cfg(windows)]
    if let Some(code) = error.raw_os_error() {
        // Windows exposes Win32 error codes rather than errno values. Map the
        // common filesystem failures onto the same caller-visible classes.
        if matches!(code, 2 | 3) {
            return local_not_found_error(requested, field);
        }
        if matches!(code, 5 | 32 | 33) {
            return local_not_readable_error(requested, field);
        }
    }
    if error.kind() == std::io::ErrorKind::NotFound {
        return local_not_found_error(requested, field);
    }
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        return local_not_readable_error(requested, field);
    }
    let reason = error
        .raw_os_error()
        .and_then(errno_name)
        .map(str::to_string)
        .unwrap_or_else(|| format!("{:?}", error.kind()));
    log_media_debug(
        config,
        debug_fields([
            ("field", Value::String(field.to_string())),
            ("path", Value::String(requested.to_string())),
            ("reason", Value::String(reason)),
        ]),
        "attachment local read failed",
    );
    ApiError::internal("Attachment file could not be read.").with_param(field)
}

#[cfg(target_os = "linux")]
async fn opened_path_of(file: &tokio::fs::File) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::io::AsRawFd;
    let target = tokio::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
        .await
        .ok()?;
    let bytes = target.into_os_string().into_vec();
    const DELETED: &[u8] = b" (deleted)";
    let bytes = if bytes.ends_with(DELETED) {
        bytes[..bytes.len() - DELETED.len()].to_vec()
    } else {
        bytes
    };
    if bytes.is_empty() {
        return None;
    }
    Some(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
}

#[cfg(any(target_os = "linux", test))]
fn verify_opened_path(
    opened_path: Option<PathBuf>,
    roots: &[PathBuf],
    field: &str,
) -> Result<(), ApiError> {
    match opened_path {
        Some(opened_path) if is_within_roots(&opened_path, roots) => Ok(()),
        _ => Err(api_error(
            "Attachment path is outside the allowed roots.",
            "attachment_path_forbidden",
            field,
        )),
    }
}

async fn resolve_local_file(
    source: &MediaSource,
    config: &Config,
    field: &str,
    limit_bytes: u64,
    signal: Option<&CancelToken>,
) -> Result<Attachment, ApiError> {
    throw_if_aborted(signal, field)?;
    if !config.allow_local_files {
        return Err(api_error(
            "Local file attachments are disabled on this server (OPENCODE_ALLOW_LOCAL_FILES=false).",
            "local_files_disabled",
            field,
        ));
    }
    let requested = source.path.clone().unwrap_or_default();
    let absolute = lexical_absolute(Path::new(&requested));
    let real_path = tokio::fs::canonicalize(&absolute)
        .await
        .map_err(|_| local_not_found_error(&requested, field))?;
    let mut roots = Vec::with_capacity(config.allowed_file_roots.len());
    for root in &config.allowed_file_roots {
        let resolved = lexical_absolute(root);
        let canonical = tokio::fs::canonicalize(&resolved).await.unwrap_or(resolved);
        roots.push(canonical);
    }
    if !is_within_roots(&real_path, &roots) {
        let configured_roots = config
            .allowed_file_roots
            .iter()
            .map(|root| Value::String(root.to_string_lossy().into_owned()))
            .collect::<Vec<_>>();
        log_media_debug(
            config,
            debug_fields([
                (
                    "path",
                    Value::String(real_path.to_string_lossy().into_owned()),
                ),
                ("roots", Value::Array(configured_roots)),
            ]),
            "attachment path outside roots",
        );
        return Err(api_error(
            "Attachment path is outside the allowed roots.",
            "attachment_path_forbidden",
            field,
        ));
    }

    #[cfg(windows)]
    let opened_identity = {
        let link_stats = tokio::fs::symlink_metadata(&real_path)
            .await
            .map_err(|error| local_io_error(error, &requested, field, config))?;
        if link_stats.file_type().is_symlink() {
            return Err(api_error(
                format!("Attachment path is a symbolic link: {requested}"),
                "invalid_attachment",
                field,
            ));
        }
        let preopen = std::fs::File::open(&real_path)
            .map_err(|error| local_io_error(error, &requested, field, config))?;
        windows_handle_identity(&preopen)
            .map_err(|error| local_io_error(error, &requested, field, config))?
    };

    let resolved_stats = tokio::fs::metadata(&real_path)
        .await
        .map_err(|error| local_io_error(error, &requested, field, config))?;
    if !resolved_stats.is_file() {
        return Err(api_error(
            format!("Attachment path is not a regular file: {requested}"),
            "invalid_attachment",
            field,
        ));
    }

    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW);
    let mut handle = options
        .open(&real_path)
        .await
        .map_err(|error| local_io_error(error, &requested, field, config))?;

    #[cfg(target_os = "linux")]
    {
        let opened_path = opened_path_of(&handle).await;
        verify_opened_path(opened_path, &roots, field)?;
    }

    let stats = handle
        .metadata()
        .await
        .map_err(|error| local_io_error(error, &requested, field, config))?;
    #[cfg(windows)]
    {
        let actual = windows_handle_identity(&handle)
            .map_err(|error| local_io_error(error, &requested, field, config))?;
        if actual != opened_identity {
            return Err(api_error(
                format!("Attachment path changed while it was being opened: {requested}"),
                "invalid_attachment",
                field,
            ));
        }
    }
    if !stats.is_file() {
        return Err(api_error(
            format!("Attachment path is not a regular file: {requested}"),
            "invalid_attachment",
            field,
        ));
    }
    if stats.len() > limit_bytes {
        return Err(api_error(
            format!(
                "Attachment is larger than the {limit_bytes}-byte limit ({} bytes).",
                stats.len()
            ),
            "attachment_too_large",
            field,
        ));
    }

    let mut buffer = Vec::new();
    let mut offset = 0u64;
    loop {
        throw_if_aborted(signal, field)?;
        let remaining = limit_bytes.saturating_add(1).saturating_sub(offset);
        if remaining == 0 {
            break;
        }
        let size = remaining.min(MEDIA_READ_CHUNK_BYTES as u64) as usize;
        let mut chunk = vec![0u8; size];
        let bytes_read = handle
            .read(&mut chunk)
            .await
            .map_err(|error| local_io_error(error, &requested, field, config))?;
        if bytes_read == 0 {
            break;
        }
        offset += bytes_read as u64;
        if offset > limit_bytes {
            return Err(api_error(
                format!("Attachment is larger than the {limit_bytes}-byte limit."),
                "attachment_too_large",
                field,
            ));
        }
        buffer.extend_from_slice(&chunk[..bytes_read]);
    }
    drop(handle);

    let name = source.name.clone().or_else(|| {
        real_path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
    });
    let mime = sniff_or_declare(&buffer, source.mime.as_deref(), name.as_deref());
    to_attachment(
        &buffer,
        mime,
        name,
        field,
        real_path.to_string_lossy().into_owned(),
    )
}

// -------------------------------------------------------- host classification ---

/// True when a hostname resolves to a non-public address.
pub fn is_private_host(hostname: &str) -> bool {
    let mut host = hostname.to_string();
    if let Some(rest) = host.strip_prefix('[') {
        host = rest.to_string();
    }
    if let Some(rest) = host.strip_suffix(']') {
        host = rest.to_string();
    }
    let mut host = host.to_lowercase();
    if let Some(zone) = host.find('%') {
        host.truncate(zone);
    }
    if let Some(mapped) = embedded_ipv4(&host) {
        host = mapped;
    }
    if !host.contains(':') {
        return is_private_hostname(&host);
    }
    is_private_ipv6(&host)
}

fn embedded_ipv4(host: &str) -> Option<String> {
    if !host.contains(':') {
        return None;
    }
    let groups = expand_ipv6(host)?;
    let zero_prefix = groups[0] == 0 && groups[1] == 0 && groups[2] == 0 && groups[3] == 0;
    let mapped = zero_prefix && groups[4] == 0 && groups[5] == 0xffff;
    let compatible = zero_prefix && groups[4] == 0 && groups[5] == 0;
    let translated = zero_prefix && groups[4] == 0xffff;
    if !mapped && !compatible && !translated {
        return None;
    }
    let g6 = groups[6];
    let g7 = groups[7];
    Some(format!(
        "{}.{}.{}.{}",
        (g6 >> 8) & 0xff,
        g6 & 0xff,
        (g7 >> 8) & 0xff,
        g7 & 0xff
    ))
}

fn expand_ipv6(host: &str) -> Option<[u16; 8]> {
    let mut value = host.to_string();
    let last_colon = value.rfind(':')?;
    let tail = &value[last_colon + 1..];
    if tail.contains('.') {
        let octets = parse_ipv4(tail)?;
        let high = (u16::from(octets[0]) << 8) | u16::from(octets[1]);
        let low = (u16::from(octets[2]) << 8) | u16::from(octets[3]);
        value = format!("{}{:x}:{:x}", &value[..=last_colon], high, low);
    }
    let halves = value.split("::").collect::<Vec<_>>();
    if halves.len() > 2 {
        return None;
    }
    let parse_groups = |part: &str| -> Option<Vec<u16>> {
        if part.is_empty() {
            return Some(Vec::new());
        }
        let mut groups = Vec::new();
        for group in part.split(':') {
            if group.is_empty()
                || group.len() > 4
                || !group.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                return None;
            }
            groups.push(u16::from_str_radix(group, 16).ok()?);
        }
        Some(groups)
    };
    if halves.len() == 1 {
        let groups = parse_groups(halves[0])?;
        if groups.len() != 8 {
            return None;
        }
        return groups.try_into().ok();
    }
    let head = parse_groups(halves[0])?;
    let tail_groups = parse_groups(halves[1])?;
    if head.len() + tail_groups.len() >= 8 {
        return None;
    }
    let zeros = 8 - head.len() - tail_groups.len();
    let mut groups = head;
    groups.extend(std::iter::repeat_n(0u16, zeros));
    groups.extend(tail_groups);
    groups.try_into().ok()
}

fn is_private_hostname(host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    let name = host.trim_end_matches('.');
    if name == "localhost" || name.ends_with(".localhost") {
        return true;
    }
    if name.ends_with(".local") || name.ends_with(".internal") || name.ends_with(".home.arpa") {
        return true;
    }
    parse_ipv4(name).is_some_and(|octets| is_private_ipv4(&octets))
}

fn parse_ipv4(host: &str) -> Option<[u8; 4]> {
    let mut parts = host.split('.').collect::<Vec<_>>();
    if parts.len() > 1 && parts.last() == Some(&"") {
        parts.pop();
    }
    if parts.is_empty() || parts.len() > 4 {
        return None;
    }
    let mut numbers = Vec::with_capacity(parts.len());
    for part in parts {
        let value = if let Some(hex) = part.strip_prefix("0x").or_else(|| part.strip_prefix("0X")) {
            if hex.is_empty() || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return None;
            }
            u128::from_str_radix(hex, 16).ok()?
        } else if part.len() > 1
            && part.starts_with('0')
            && part.bytes().all(|byte| (b'0'..=b'7').contains(&byte))
        {
            u128::from_str_radix(&part[1..], 8).ok()?
        } else if !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()) {
            part.parse::<u128>().ok()?
        } else {
            return None;
        };
        if value > 9_007_199_254_740_991 {
            return None;
        }
        numbers.push(value);
    }
    let last = numbers.len() - 1;
    for number in &numbers[..last] {
        if *number > 255 {
            return None;
        }
    }
    let last_value = numbers[last];
    let limit = 256u128.pow((4 - last) as u32);
    if last_value >= limit {
        return None;
    }
    let mut combined = last_value;
    for (index, number) in numbers[..last].iter().enumerate() {
        combined += number * 256u128.pow((3 - index) as u32);
    }
    Some([
        ((combined >> 24) & 0xff) as u8,
        ((combined >> 16) & 0xff) as u8,
        ((combined >> 8) & 0xff) as u8,
        (combined & 0xff) as u8,
    ])
}

fn is_private_ipv4(octets: &[u8; 4]) -> bool {
    let a = octets[0];
    let b = octets[1];
    if a == 0 || a == 10 || a == 127 {
        return true;
    }
    if a == 169 && b == 254 {
        return true;
    }
    if a == 172 && (16..=31).contains(&b) {
        return true;
    }
    if a == 192 && b == 168 {
        return true;
    }
    if a == 192 && b == 0 {
        return true;
    }
    if a == 198 && (b == 18 || b == 19) {
        return true;
    }
    if a == 100 && (64..=127).contains(&b) {
        return true;
    }
    if a >= 224 {
        return true;
    }
    false
}

fn is_private_ipv6(host: &str) -> bool {
    if host.parse::<Ipv6Addr>().is_err() {
        return true;
    }
    let Some(groups) = expand_ipv6(host) else {
        return true;
    };
    let g0 = groups[0];
    let g1 = groups[1];
    if groups.iter().all(|group| *group == 0) {
        return true;
    }
    if groups[7] == 1 && groups[..7].iter().all(|group| *group == 0) {
        return true;
    }
    if (g0 & 0xfe00) == 0xfc00 {
        return true;
    }
    if (g0 & 0xffc0) == 0xfe80 {
        return true;
    }
    if (g0 & 0xffc0) == 0xfec0 {
        return true;
    }
    if (g0 & 0xff00) == 0xff00 {
        return true;
    }
    if g0 == 0x0064 && g1 == 0xff9b {
        return true;
    }
    if g0 == 0x2002 {
        return true;
    }
    if g0 == 0x2001 && g1 == 0x0000 {
        return true;
    }
    if groups[4] == 0 && groups[5] == 0x5efe {
        return true;
    }
    if let Some(embedded) = embedded_ipv4(host) {
        if let Some(octets) = parse_ipv4(&embedded) {
            return is_private_ipv4(&octets);
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redirect_validation_refuses_https_to_http_downgrade_and_non_http_schemes() {
        let field = "url";
        let https = Url::parse("https://media.example.test/x.png").unwrap();
        let https_again = Url::parse("https://other.example.test/x.png").unwrap();
        let http = Url::parse("http://public.example.test/x.png").unwrap();
        let file = Url::parse("file:///etc/passwd").unwrap();
        assert!(validate_redirect_target(&https, &https_again, field).is_ok());
        assert!(validate_redirect_target(&http, &https, field).is_ok());
        match validate_redirect_target(&https, &http, field) {
            Err(RedirectRejection::Downgrade(error)) => {
                assert_eq!(error.code, "attachment_download_failed");
                assert_eq!(error.status, 400);
                assert_eq!(error.param.as_deref(), Some(field));
                assert_eq!(
                    error.message,
                    "Attachment redirect downgraded HTTPS to HTTP."
                );
            }
            other => panic!("expected downgrade rejection, got {}", other.is_ok()),
        }
        match validate_redirect_target(&https, &file, field) {
            Err(RedirectRejection::Scheme(error)) => {
                assert_eq!(error.code, "invalid_attachment");
                assert_eq!(error.message, "Unsupported attachment URL protocol: file:");
            }
            _ => panic!("expected scheme rejection"),
        }
    }

    #[test]
    fn location_descriptions_strip_userinfo_query_and_overlong_heads() {
        assert_eq!(
            describe_location_header("http://svc:hunter2@[not-a-host/obj?X-Amz-Signature=deadbeef"),
            "http://[not-a-host/obj"
        );
        assert_eq!(
            describe_location_header("https://user:pass@example.test/a/b?token=x#frag"),
            "https://example.test/a/b"
        );
        let long = format!("https://example.test/{}", "a".repeat(300));
        let described = describe_location_header(&long);
        assert_eq!(described.chars().count(), 201);
        assert!(described.ends_with('…'));
    }

    #[test]
    fn private_host_fail_closed_and_public_bounds() {
        assert!(is_private_host("evil:host"));
        assert!(!is_private_host("8.8.8.8"));
        assert!(is_private_host("0177.0.0.1"));
        assert!(is_private_host("::ffff:127.0.0.1"));
        assert!(!is_private_host("::ffff:808:808"));
    }

    #[test]
    fn opened_path_containment_fails_closed_when_proc_lookup_is_unavailable() {
        let field = "path";
        let roots = vec![PathBuf::from("/srv/media")];
        assert!(
            verify_opened_path(Some(PathBuf::from("/srv/media/image.png")), &roots, field).is_ok()
        );
        for opened_path in [None, Some(PathBuf::from("/etc/passwd"))] {
            let error = verify_opened_path(opened_path, &roots, field)
                .expect_err("opened path must be rejected");
            assert_eq!(error.code, "attachment_path_forbidden");
            assert_eq!(error.status, 400);
            assert_eq!(error.param.as_deref(), Some(field));
            assert_eq!(
                error.message,
                "Attachment path is outside the allowed roots."
            );
        }
    }

    #[tokio::test]
    async fn media_client_cache_reuses_clients_per_pinned_address_set() {
        let cache = MediaClientCache::default();
        let loopback = vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)];
        let first = cache.client(Some(&loopback)).expect("first client");
        let second = cache.client(Some(&loopback)).expect("cached client");
        assert!(Arc::ptr_eq(&first, &second));
        let other = vec![IpAddr::V4(std::net::Ipv4Addr::new(93, 184, 216, 34))];
        let third = cache.client(Some(&other)).expect("other client");
        assert!(!Arc::ptr_eq(&first, &third));
        let unpinned = cache.client(None).expect("unpinned client");
        let unpinned_again = cache.client(None).expect("cached unpinned client");
        assert!(Arc::ptr_eq(&unpinned, &unpinned_again));
        assert!(!Arc::ptr_eq(&first, &unpinned));
    }
}
