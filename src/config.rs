//! Process configuration derived from environment variables.
//!
//! Port of `src/config.ts`. Every option has a safe default so the gateway can
//! start with nothing but an API key configured. The parser is pure: it reads
//! an explicit environment map, a working directory and a warning callback, so
//! tests never mutate the process environment.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::io::IsTerminal;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::Url;

use crate::util::{is_record, OrderedMap};

/// Built-in development API key.
///
/// Used when neither `OPENCODE_API_KEYS` nor `OPENCODE_API_KEY` is configured.
/// It is public knowledge: replace it (or set `OPENCODE_ALLOW_NO_AUTH=true` on
/// a trusted host) before exposing the port to anything but localhost.
pub const DEFAULT_API_KEY: &str = "sk-dummy-123";

/// Maximum fallback attempts after the primary model for one request.
pub const MAX_MODEL_FALLBACKS: usize = 8;

/// Length below which a configured secret is flagged at startup.
pub const MIN_RECOMMENDED_CREDENTIAL_LENGTH: usize = 16;

const MAX_TIMER_MS: u64 = 2_147_483_647;
const MAX_RATE_LIMIT_RPM: u64 = 1_000_000;
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// One optional per-key policy tier. Policy identifiers are caller
/// fingerprints (`key:<16 hex>`), never raw keys.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpm: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_budget: Option<f64>,
    /// Optional rolling budget window in milliseconds. Absent means lifetime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_window_ms: Option<u64>,
}

/// Fastify's `trustProxy` value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrustProxy {
    /// Never trust `x-forwarded-*` headers.
    False,
    /// Trust every hop.
    True,
    /// Trust the given number of proxy hops.
    Hops(u64),
    /// Trust only these IPs/CIDRs.
    List(Vec<String>),
}

impl Serialize for TrustProxy {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::False => serializer.serialize_bool(false),
            Self::True => serializer.serialize_bool(true),
            Self::Hops(hops) => serializer.serialize_u64(*hops),
            Self::List(entries) => entries.serialize(serializer),
        }
    }
}

/// One agent permission rule as forwarded to `POST /api/session`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionRule {
    pub action: String,
    pub resource: String,
    pub effect: String,
}

/// Server-wide thinking-effort policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReasoningDefault {
    Off,
    #[default]
    OnRequest,
    Always,
}

impl ReasoningDefault {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::OnRequest => "on-request",
            Self::Always => "always",
        }
    }
}

impl fmt::Display for ReasoningDefault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Where the OpenAI chat adapter reports thinking output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ReasoningField {
    #[default]
    #[serde(rename = "reasoning_content")]
    ReasoningContent,
    #[serde(rename = "both")]
    Both,
}

impl ReasoningField {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReasoningContent => "reasoning_content",
            Self::Both => "both",
        }
    }
}

impl fmt::Display for ReasoningField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The Pino levels `OPENCODE_LOG_LEVEL` accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Trace,
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    Fatal,
    Silent,
}

impl LogLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
            Self::Fatal => "fatal",
            Self::Silent => "silent",
        }
    }

    /// Pino numeric level (also the `level` field of every JSON log line).
    pub fn number(self) -> u8 {
        match self {
            Self::Trace => 10,
            Self::Debug => 20,
            Self::Info => 30,
            Self::Warn => 40,
            Self::Error => 50,
            Self::Fatal => 60,
            Self::Silent => 0,
        }
    }

    /// True when an event at `self` is emitted under `configured`.
    pub fn enabled_under(self, configured: LogLevel) -> bool {
        if self == Self::Silent || configured == Self::Silent {
            return false;
        }
        self.number() >= configured.number()
    }
}

impl fmt::Display for LogLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Credential tiers the gateway accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CredentialTier {
    Api,
    Admin,
    Metrics,
}

impl CredentialTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Admin => "admin",
            Self::Metrics => "metrics",
        }
    }
}

impl fmt::Display for CredentialTier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A short configured credential, reported by tier and length only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShortCredentialWarning {
    pub tier: CredentialTier,
    pub length: usize,
}

/// Configuration validation error. Messages name variables, never values.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{0}")]
pub struct ConfigError(pub String);

impl ConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// The complete gateway configuration.
#[derive(Clone, PartialEq)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub body_limit_bytes: u64,
    pub body_timeout_ms: u64,
    pub max_upstream_response_bytes: u64,
    pub drain_ms: u64,
    pub sse_heartbeat_ms: u64,
    pub sse_drain_timeout_ms: u64,
    pub trust_proxy: TrustProxy,

    pub api_keys: Vec<String>,
    pub admin_api_keys: Vec<String>,
    pub admin_read_only_api_keys: Vec<String>,
    pub using_default_api_key: bool,
    pub allow_no_auth: bool,
    pub metrics_public: bool,
    pub metrics_token: Option<String>,
    pub rate_limit_rpm: u64,
    pub rate_limit_burst: u64,
    pub key_policies: Option<BTreeMap<String, KeyPolicy>>,
    pub metrics_rate_limit_rpm: u64,
    pub cors_origins: Vec<String>,

    pub upstream_url: Option<String>,
    pub upstream_password: Option<String>,
    pub upstream_autostart: bool,
    pub upstream_bin: Option<String>,
    pub upstream_host: String,
    pub upstream_port: u16,
    pub upstream_extra_args: Vec<String>,
    pub upstream_start_timeout_ms: u64,
    pub upstream_request_timeout_ms: u64,
    pub upstream_first_token_timeout_ms: u64,
    pub event_grace_ms: u64,
    pub queue_max_events: u64,
    pub max_thinking_budget_tokens: u64,
    pub upstream_log_max_bytes: u64,
    pub upstream_restart_cooldown_ms: u64,

    pub workdir: PathBuf,
    pub agent: String,
    pub agent_permissions: Option<Vec<PermissionRule>>,
    pub agent_max_steps: Option<u64>,

    pub data_dir: PathBuf,
    pub usage_ledger_path: Option<PathBuf>,
    pub idempotency_path: Option<PathBuf>,
    pub session_cache_enabled: bool,
    pub session_ttl_ms: u64,
    pub session_max_entries: u64,
    pub session_persist: bool,
    pub responses_state_enabled: bool,

    pub model_cache_ttl_ms: u64,
    pub model_aliases: Option<OrderedMap<String>>,
    pub model_fallbacks: Option<OrderedMap<Vec<String>>>,
    pub allowed_models: Vec<String>,

    pub allow_local_files: bool,
    pub allowed_file_roots: Vec<PathBuf>,
    pub allow_remote_media_urls: bool,
    pub allow_private_media_urls: bool,
    pub max_attachment_bytes: u64,
    pub max_attachments: u64,
    pub media_fetch_timeout_ms: u64,

    pub reasoning_default: ReasoningDefault,
    pub tool_bridge_deny_native_tools: bool,
    pub expose_native_tools: bool,
    pub native_tool_event_name: String,
    pub reasoning_field: ReasoningField,

    pub log_level: LogLevel,
    pub log_pretty: bool,
    pub metrics_enabled: bool,
    pub instance_id: String,
}

impl fmt::Debug for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("body_limit_bytes", &self.body_limit_bytes)
            .field("body_timeout_ms", &self.body_timeout_ms)
            .field(
                "max_upstream_response_bytes",
                &self.max_upstream_response_bytes,
            )
            .field("drain_ms", &self.drain_ms)
            .field("sse_heartbeat_ms", &self.sse_heartbeat_ms)
            .field("sse_drain_timeout_ms", &self.sse_drain_timeout_ms)
            .field("trust_proxy", &self.trust_proxy)
            .field("api_keys", &"[redacted]")
            .field("admin_api_keys", &"[redacted]")
            .field("admin_read_only_api_keys", &"[redacted]")
            .field("using_default_api_key", &self.using_default_api_key)
            .field("allow_no_auth", &self.allow_no_auth)
            .field("metrics_public", &self.metrics_public)
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "[redacted]"),
            )
            .field("rate_limit_rpm", &self.rate_limit_rpm)
            .field("rate_limit_burst", &self.rate_limit_burst)
            .field("key_policies", &self.key_policies)
            .field("metrics_rate_limit_rpm", &self.metrics_rate_limit_rpm)
            .field("cors_origins", &self.cors_origins)
            .field("upstream_url", &self.upstream_url)
            .field(
                "upstream_password",
                &self.upstream_password.as_ref().map(|_| "[redacted]"),
            )
            .field("upstream_autostart", &self.upstream_autostart)
            .field("upstream_bin", &self.upstream_bin)
            .field("upstream_host", &self.upstream_host)
            .field("upstream_port", &self.upstream_port)
            .field("upstream_extra_args", &self.upstream_extra_args)
            .field("upstream_start_timeout_ms", &self.upstream_start_timeout_ms)
            .field(
                "upstream_request_timeout_ms",
                &self.upstream_request_timeout_ms,
            )
            .field(
                "upstream_first_token_timeout_ms",
                &self.upstream_first_token_timeout_ms,
            )
            .field("event_grace_ms", &self.event_grace_ms)
            .field("queue_max_events", &self.queue_max_events)
            .field(
                "max_thinking_budget_tokens",
                &self.max_thinking_budget_tokens,
            )
            .field("upstream_log_max_bytes", &self.upstream_log_max_bytes)
            .field(
                "upstream_restart_cooldown_ms",
                &self.upstream_restart_cooldown_ms,
            )
            .field("workdir", &self.workdir)
            .field("agent", &self.agent)
            .field("agent_permissions", &self.agent_permissions)
            .field("agent_max_steps", &self.agent_max_steps)
            .field("data_dir", &self.data_dir)
            .field("usage_ledger_path", &self.usage_ledger_path)
            .field("idempotency_path", &self.idempotency_path)
            .field("session_cache_enabled", &self.session_cache_enabled)
            .field("session_ttl_ms", &self.session_ttl_ms)
            .field("session_max_entries", &self.session_max_entries)
            .field("session_persist", &self.session_persist)
            .field("responses_state_enabled", &self.responses_state_enabled)
            .field("model_cache_ttl_ms", &self.model_cache_ttl_ms)
            .field("model_aliases", &self.model_aliases)
            .field("model_fallbacks", &self.model_fallbacks)
            .field("allowed_models", &self.allowed_models)
            .field("allow_local_files", &self.allow_local_files)
            .field("allowed_file_roots", &self.allowed_file_roots)
            .field("allow_remote_media_urls", &self.allow_remote_media_urls)
            .field("allow_private_media_urls", &self.allow_private_media_urls)
            .field("max_attachment_bytes", &self.max_attachment_bytes)
            .field("max_attachments", &self.max_attachments)
            .field("media_fetch_timeout_ms", &self.media_fetch_timeout_ms)
            .field("reasoning_default", &self.reasoning_default)
            .field(
                "tool_bridge_deny_native_tools",
                &self.tool_bridge_deny_native_tools,
            )
            .field("expose_native_tools", &self.expose_native_tools)
            .field("native_tool_event_name", &self.native_tool_event_name)
            .field("reasoning_field", &self.reasoning_field)
            .field("log_level", &self.log_level)
            .field("log_pretty", &self.log_pretty)
            .field("metrics_enabled", &self.metrics_enabled)
            .field("instance_id", &self.instance_id)
            .finish()
    }
}

/// Stable, non-reversible caller fingerprint (`key:<16 hex>`).
pub fn credential_fingerprint(value: &str) -> String {
    let digest = Sha256::digest(value.as_bytes());
    format!("key:{}", hex::encode(&digest[..8]))
}

/// Short non-default credentials across every tier that accepts one.
pub fn short_credential_warnings(config: &Config) -> Vec<ShortCredentialWarning> {
    let mut warnings = Vec::new();
    let mut check = |key: &str, tier: CredentialTier| {
        if key == DEFAULT_API_KEY {
            return;
        }
        let length = key.encode_utf16().count();
        if length < MIN_RECOMMENDED_CREDENTIAL_LENGTH {
            warnings.push(ShortCredentialWarning { tier, length });
        }
    };
    for key in &config.api_keys {
        check(key, CredentialTier::Api);
    }
    for key in &config.admin_api_keys {
        check(key, CredentialTier::Admin);
    }
    for key in &config.admin_read_only_api_keys {
        check(key, CredentialTier::Admin);
    }
    if let Some(token) = &config.metrics_token {
        check(token, CredentialTier::Metrics);
    }
    warnings
}

/// True when the gateway enforces authentication.
pub fn auth_required(config: &Config) -> bool {
    !config.allow_no_auth
}

/// Create the data and workspace directories described by the configuration.
pub fn ensure_data_dirs(config: &Config) -> std::io::Result<()> {
    fs::create_dir_all(&config.data_dir)?;
    fs::create_dir_all(&config.workdir)?;
    Ok(())
}

fn raw<'a>(env: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    env.get(name)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
}

fn env_str(env: &HashMap<String, String>, name: &str, fallback: &str) -> String {
    raw(env, name).unwrap_or(fallback).to_string()
}

fn env_opt_str(env: &HashMap<String, String>, name: &str) -> Option<String> {
    raw(env, name).map(str::to_string)
}

fn env_list(env: &HashMap<String, String>, name: &str) -> Vec<String> {
    let Some(value) = raw(env, name) else {
        return Vec::new();
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect()
}

fn warn_invalid(warn: &mut dyn FnMut(&str), name: &str, fallback: Option<&str>) {
    let suffix = fallback
        .map(|value| format!("; using {value} instead"))
        .unwrap_or_default();
    warn(&format!(
        "opencode-api: ignoring invalid value for {name}{suffix}"
    ));
}

fn warn_clamping(warn: &mut dyn FnMut(&str), name: &str, min: u64, max: u64) {
    warn(&format!(
        "opencode-api: clamping {name} to the documented range [{min}, {max}]"
    ));
}

fn has_strict_integer_syntax(value: &str) -> bool {
    let digits = value.strip_prefix('-').unwrap_or(value);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Parse a whole integer string within JavaScript's safe-integer range.
fn parse_strict_int(value: &str) -> Option<i64> {
    if !has_strict_integer_syntax(value) {
        return None;
    }
    let parsed = value.parse::<i128>().ok()?;
    let max = MAX_SAFE_INTEGER as i128;
    if parsed < -max || parsed > max {
        return None;
    }
    Some(parsed as i64)
}

fn env_int(
    env: &HashMap<String, String>,
    warn: &mut dyn FnMut(&str),
    name: &str,
    fallback: u64,
    min: u64,
    max: u64,
    invalid_fallback: Option<u64>,
) -> u64 {
    let Some(value) = raw(env, name) else {
        return fallback;
    };
    if let Some(parsed) = parse_strict_int(value) {
        let parsed_wide = parsed as i128;
        if parsed_wide < min as i128 || parsed_wide > max as i128 {
            warn_clamping(warn, name, min, max);
        }
        return parsed_wide.clamp(min as i128, max as i128) as u64;
    }
    // A decimal string outside the safe-integer range is still a number the
    // operator asked for: clamping it beats falling back. The fallback for
    // `OPENCODE_RATE_LIMIT_RPM` is 0, which disables the limiter.
    let fallback_value = invalid_fallback.unwrap_or(fallback);
    if has_strict_integer_syntax(value) {
        if let Ok(numeric) = value.parse::<f64>() {
            if numeric.is_finite() {
                warn_clamping(warn, name, min, max);
                return if numeric > 0.0 { max } else { min };
            }
        }
    }
    warn_invalid(warn, name, Some(&fallback_value.to_string()));
    fallback_value
}

fn env_bool(
    env: &HashMap<String, String>,
    warn: &mut dyn FnMut(&str),
    name: &str,
    fallback: bool,
) -> bool {
    let Some(value) = raw(env, name) else {
        return fallback;
    };
    let normalised = value.to_ascii_lowercase();
    if matches!(normalised.as_str(), "1" | "true" | "yes" | "on" | "enabled") {
        return true;
    }
    if matches!(
        normalised.as_str(),
        "0" | "false" | "no" | "off" | "disabled"
    ) {
        return false;
    }
    warn_invalid(warn, name, Some(if fallback { "true" } else { "false" }));
    fallback
}

fn env_reasoning_default(
    env: &HashMap<String, String>,
    warn: &mut dyn FnMut(&str),
) -> ReasoningDefault {
    let Some(value) = raw(env, "OPENCODE_REASONING_DEFAULT") else {
        return ReasoningDefault::OnRequest;
    };
    match value.to_ascii_lowercase().as_str() {
        "off" => ReasoningDefault::Off,
        "on-request" => ReasoningDefault::OnRequest,
        "always" => ReasoningDefault::Always,
        _ => {
            warn_invalid(warn, "OPENCODE_REASONING_DEFAULT", Some("on-request"));
            ReasoningDefault::OnRequest
        }
    }
}

fn env_reasoning_field(
    env: &HashMap<String, String>,
    warn: &mut dyn FnMut(&str),
) -> ReasoningField {
    let Some(value) = raw(env, "OPENCODE_REASONING_FIELD") else {
        return ReasoningField::ReasoningContent;
    };
    match value.to_ascii_lowercase().as_str() {
        "reasoning_content" => ReasoningField::ReasoningContent,
        "both" => ReasoningField::Both,
        _ => {
            warn_invalid(warn, "OPENCODE_REASONING_FIELD", Some("reasoning_content"));
            ReasoningField::ReasoningContent
        }
    }
}

fn env_log_level(env: &HashMap<String, String>, warn: &mut dyn FnMut(&str)) -> LogLevel {
    let Some(value) = raw(env, "OPENCODE_LOG_LEVEL") else {
        return LogLevel::Info;
    };
    match value.to_ascii_lowercase().as_str() {
        "trace" => LogLevel::Trace,
        "debug" => LogLevel::Debug,
        "info" => LogLevel::Info,
        "warn" => LogLevel::Warn,
        "error" => LogLevel::Error,
        "fatal" => LogLevel::Fatal,
        "silent" => LogLevel::Silent,
        _ => {
            warn_invalid(warn, "OPENCODE_LOG_LEVEL", Some("info"));
            LogLevel::Info
        }
    }
}

fn is_trusted_proxy_entry(entry: &str) -> bool {
    if entry.contains('%') {
        return false;
    }
    let parts: Vec<&str> = entry.split('/').collect();
    if parts.len() > 2 {
        return false;
    }
    let address = parts[0];
    if address.is_empty() {
        return false;
    }
    let Ok(parsed) = address.parse::<IpAddr>() else {
        return false;
    };
    if parts.len() == 1 {
        return true;
    }
    let prefix = parts[1];
    if prefix.is_empty() || prefix.len() > 3 || !prefix.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    let Ok(length) = prefix.parse::<u32>() else {
        return false;
    };
    let width = match parsed {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    (2..=width).contains(&length)
}

fn parse_trust_proxy(env: &HashMap<String, String>, warn: &mut dyn FnMut(&str)) -> TrustProxy {
    let Some(value) = raw(env, "OPENCODE_TRUST_PROXY") else {
        return TrustProxy::False;
    };
    let normalised = value.to_ascii_lowercase();
    if matches!(normalised.as_str(), "true" | "yes" | "on" | "enabled") {
        return TrustProxy::True;
    }
    if matches!(normalised.as_str(), "false" | "no" | "off" | "disabled") {
        return TrustProxy::False;
    }
    if let Some(parsed) = parse_strict_int(&normalised) {
        if parsed == 0 {
            return TrustProxy::False;
        }
        if parsed > 0 {
            return TrustProxy::Hops(parsed as u64);
        }
        warn_invalid(warn, "OPENCODE_TRUST_PROXY", Some("0"));
        return TrustProxy::False;
    }
    let entries: Vec<String> = normalised
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect();
    if !entries.is_empty() && entries.iter().all(|entry| is_trusted_proxy_entry(entry)) {
        return TrustProxy::List(entries);
    }
    warn_invalid(warn, "OPENCODE_TRUST_PROXY", Some("0"));
    TrustProxy::False
}

fn parse_upstream_url(env: &HashMap<String, String>) -> Result<Option<String>, ConfigError> {
    let Some(value) = raw(env, "OPENCODE_SERVER_URL") else {
        return Ok(None);
    };
    let parsed = Url::parse(value).map_err(|_| {
        ConfigError::new(
            "OPENCODE_SERVER_URL is not a valid URL. Set a credential-free http(s) URL.",
        )
    })?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(ConfigError::new(
            "OPENCODE_SERVER_URL must use the http:// or https:// scheme.",
        ));
    }
    if !parsed.username().is_empty()
        || parsed
            .password()
            .map(|password| !password.is_empty())
            .unwrap_or(false)
    {
        return Err(ConfigError::new(
            "OPENCODE_SERVER_URL must not embed credentials: Node refuses a request whose URL carries userinfo, so the upstream could never be reached. Set OPENCODE_SERVER_PASSWORD instead.",
        ));
    }
    if parsed.query().is_some()
        || parsed.fragment().is_some()
        || value.contains('?')
        || value.contains('#')
    {
        return Err(ConfigError::new(
            "OPENCODE_SERVER_URL must not include a query string or fragment.",
        ));
    }
    if parsed.path() != "/" {
        return Err(ConfigError::new(
            "OPENCODE_SERVER_URL must point at the server root: a non-root path is not joined by the upstream client.",
        ));
    }
    Ok(Some(value.trim_end_matches('/').to_string()))
}

fn home_dir(env: &HashMap<String, String>) -> Option<PathBuf> {
    raw(env, "HOME")
        .or_else(|| raw(env, "USERPROFILE"))
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
        .or_else(|| std::env::var_os("USERPROFILE").map(PathBuf::from))
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut normalised = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalised.pop();
            }
            other => normalised.push(other.as_os_str()),
        }
    }
    if normalised.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalised
    }
}

fn resolve_path(value: &str, cwd: &Path, env: &HashMap<String, String>) -> PathBuf {
    let expanded = if let Some(remainder) = value.strip_prefix('~') {
        let home = home_dir(env).unwrap_or_default();
        let remainder = remainder.trim_start_matches(['/', '\\']);
        home.join(remainder)
    } else {
        PathBuf::from(value)
    };
    let combined = if expanded.is_absolute() {
        expanded
    } else {
        cwd.join(expanded)
    };
    normalize_path(&combined)
}

fn ordered_object(raw_value: &str) -> Result<OrderedMap<Value>, ConfigError> {
    serde_json::from_str::<OrderedMap<Value>>(raw_value)
        .map_err(|_| ConfigError::new("invalid JSON object"))
}

fn parse_permissions(
    env: &HashMap<String, String>,
) -> Result<Option<Vec<PermissionRule>>, ConfigError> {
    let Some(value) = raw(env, "OPENCODE_AGENT_PERMISSIONS") else {
        return Ok(None);
    };
    let parsed: Value = serde_json::from_str(value).map_err(|_| {
        ConfigError::new(
            "OPENCODE_AGENT_PERMISSIONS must be valid JSON: an array of {action, resource, effect} rules.",
        )
    })?;
    let Value::Array(entries) = parsed else {
        return Err(ConfigError::new(
            "OPENCODE_AGENT_PERMISSIONS must be a JSON array of {action, resource, effect} rules.",
        ));
    };
    let mut rules = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let Value::Object(record) = entry else {
            return Err(ConfigError::new(format!(
                "OPENCODE_AGENT_PERMISSIONS[{index}] must be an object with action, resource and effect."
            )));
        };
        for key in ["action", "resource", "effect"] {
            if let Some(field) = record.get(key) {
                if !field.is_string() {
                    return Err(ConfigError::new(format!(
                        "OPENCODE_AGENT_PERMISSIONS[{index}].{key} must be a string."
                    )));
                }
            }
        }
        let effect = record
            .get("effect")
            .and_then(Value::as_str)
            .unwrap_or("ask")
            .to_lowercase();
        if !matches!(effect.as_str(), "allow" | "ask" | "deny") {
            return Err(ConfigError::new(format!(
                "OPENCODE_AGENT_PERMISSIONS[{index}].effect must be one of allow, ask, deny."
            )));
        }
        let action = record
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("*")
            .to_string();
        let resource = record
            .get("resource")
            .and_then(Value::as_str)
            .unwrap_or("*")
            .to_string();
        rules.push(PermissionRule {
            action,
            resource,
            effect,
        });
    }
    Ok(Some(rules))
}

fn parse_aliases(env: &HashMap<String, String>) -> Result<Option<OrderedMap<String>>, ConfigError> {
    let Some(value) = raw(env, "OPENCODE_MODEL_ALIASES") else {
        return Ok(None);
    };
    let parsed: Value = serde_json::from_str(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_MODEL_ALIASES must be valid JSON: an object of { alias: "provider/model" }."#,
        )
    })?;
    if !is_record(&parsed) {
        return Err(ConfigError::new(
            r#"OPENCODE_MODEL_ALIASES must be a JSON object of { alias: "provider/model" }."#,
        ));
    }
    let ordered = ordered_object(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_MODEL_ALIASES must be valid JSON: an object of { alias: "provider/model" }."#,
        )
    })?;
    let mut aliases = OrderedMap::new();
    for (key, entry) in ordered.iter() {
        let Some(alias_value) = entry.as_str() else {
            return Err(ConfigError::new(format!(
                r#"OPENCODE_MODEL_ALIASES["{key}"] must be a non-empty "provider/model" string."#
            )));
        };
        if alias_value.trim().is_empty() {
            return Err(ConfigError::new(format!(
                r#"OPENCODE_MODEL_ALIASES["{key}"] must be a non-empty "provider/model" string."#
            )));
        }
        aliases.insert(key.to_string(), alias_value.to_string());
    }
    Ok(Some(aliases))
}

fn parse_fallbacks(
    env: &HashMap<String, String>,
) -> Result<Option<OrderedMap<Vec<String>>>, ConfigError> {
    let Some(value) = raw(env, "OPENCODE_MODEL_FALLBACKS") else {
        return Ok(None);
    };
    let parsed: Value = serde_json::from_str(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_MODEL_FALLBACKS must be valid JSON: an object of { "model": ["fallback", ...] }."#,
        )
    })?;
    if !is_record(&parsed) {
        return Err(ConfigError::new(
            r#"OPENCODE_MODEL_FALLBACKS must be a JSON object of { "model": ["fallback", ...] }."#,
        ));
    }
    let ordered = ordered_object(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_MODEL_FALLBACKS must be valid JSON: an object of { "model": ["fallback", ...] }."#,
        )
    })?;
    let mut fallbacks = OrderedMap::new();
    for (key, entry) in ordered.iter() {
        let invalid = || {
            ConfigError::new(format!(
                r#"OPENCODE_MODEL_FALLBACKS["{key}"] must be an array of non-empty model references."#
            ))
        };
        let Value::Array(values) = entry else {
            return Err(invalid());
        };
        if values.iter().any(|item| {
            item.as_str()
                .map(|text| text.trim().is_empty())
                .unwrap_or(true)
        }) {
            return Err(invalid());
        }
        if values.len() > MAX_MODEL_FALLBACKS {
            return Err(ConfigError::new(format!(
                r#"OPENCODE_MODEL_FALLBACKS["{key}"] may list at most {MAX_MODEL_FALLBACKS} fallbacks."#
            )));
        }
        let list = values
            .iter()
            .filter_map(Value::as_str)
            .map(|text| text.trim().to_string())
            .collect();
        fallbacks.insert(key.to_string(), list);
    }
    Ok(Some(fallbacks))
}

fn js_safe_integer(value: &Value) -> Option<i64> {
    let Value::Number(number) = value else {
        return None;
    };
    if let Some(integer) = number.as_i64() {
        return ((integer as i128).abs() <= MAX_SAFE_INTEGER as i128).then_some(integer);
    }
    if let Some(unsigned) = number.as_u64() {
        return (unsigned <= MAX_SAFE_INTEGER).then_some(unsigned as i64);
    }
    let float = number.as_f64()?;
    if float.is_finite() && float.fract() == 0.0 && float.abs() <= MAX_SAFE_INTEGER as f64 {
        Some(float as i64)
    } else {
        None
    }
}

fn normalise_policy_target(
    target: &str,
    api_keys: &[String],
    index: usize,
) -> Result<String, ConfigError> {
    if api_keys.iter().any(|key| key == target) {
        return Ok(credential_fingerprint(target));
    }
    let candidate = target.strip_prefix("key:").unwrap_or(target);
    if candidate.len() == 16 && candidate.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(format!("key:{}", candidate.to_ascii_lowercase()));
    }
    Err(ConfigError::new(format!(
        "OPENCODE_KEY_POLICIES entry {index} must name a configured API key or a \"key:<16 hex>\" fingerprint."
    )))
}

fn parse_key_policies(
    env: &HashMap<String, String>,
    api_keys: &[String],
) -> Result<Option<BTreeMap<String, KeyPolicy>>, ConfigError> {
    let Some(value) = raw(env, "OPENCODE_KEY_POLICIES") else {
        return Ok(None);
    };
    let object_type = r#"OPENCODE_KEY_POLICIES must be a JSON object of { "key:<16 hex>": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget?, budgetWindowMs? } }."#;
    let parsed: Value = serde_json::from_str(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_KEY_POLICIES must be valid JSON: an object of { "key:<16 hex>": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget?, budgetWindowMs? } }."#,
        )
    })?;
    if !is_record(&parsed) {
        return Err(ConfigError::new(object_type));
    }
    let ordered = ordered_object(value).map_err(|_| {
        ConfigError::new(
            r#"OPENCODE_KEY_POLICIES must be valid JSON: an object of { "key:<16 hex>": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget?, budgetWindowMs? } }."#,
        )
    })?;

    let allowed_fields = [
        "rpm",
        "burst",
        "models",
        "maxConcurrent",
        "tokenBudget",
        "costBudget",
        "budgetWindowMs",
    ];
    let mut policies = BTreeMap::new();
    let mut seen = HashSet::new();
    for (target, policy_value) in ordered.iter() {
        let index = policies.len();
        let fingerprint = normalise_policy_target(target, api_keys, index)?;
        if !seen.insert(fingerprint.clone()) {
            return Err(ConfigError::new(format!(
                "OPENCODE_KEY_POLICIES has more than one policy for the same caller (entry {index})."
            )));
        }
        let Value::Object(fields) = policy_value else {
            return Err(ConfigError::new(format!(
                "OPENCODE_KEY_POLICIES entry {index} must be an object of policy fields."
            )));
        };
        for field in fields.keys() {
            if !allowed_fields.contains(&field.as_str()) {
                return Err(ConfigError::new(format!(
                    "OPENCODE_KEY_POLICIES entry {index} has an unknown field; allowed fields are {}.",
                    allowed_fields.join(", ")
                )));
            }
        }
        let integer = |field: &str, min: u64, max: u64| -> Result<Option<u64>, ConfigError> {
            let Some(candidate) = fields.get(field) else {
                return Ok(None);
            };
            let Some(value) = js_safe_integer(candidate) else {
                return Err(ConfigError::new(format!(
                    "OPENCODE_KEY_POLICIES entry {index}.{field} must be an integer from {min} to {max}."
                )));
            };
            if value < 0 || (value as u64) < min || (value as u64) > max {
                return Err(ConfigError::new(format!(
                    "OPENCODE_KEY_POLICIES entry {index}.{field} must be an integer from {min} to {max}."
                )));
            }
            Ok(Some(value as u64))
        };
        let rpm = integer("rpm", 0, MAX_RATE_LIMIT_RPM)?;
        let burst = integer("burst", 0, MAX_RATE_LIMIT_RPM)?;
        let max_concurrent = integer("maxConcurrent", 1, 100_000)?;
        let token_budget = integer("tokenBudget", 0, MAX_SAFE_INTEGER)?;
        let cost_budget = match fields.get("costBudget") {
            None => None,
            Some(Value::Number(number)) => match number.as_f64() {
                Some(candidate)
                    if candidate.is_finite()
                        && candidate >= 0.0
                        && candidate <= MAX_SAFE_INTEGER as f64 =>
                {
                    Some(candidate)
                }
                _ => {
                    return Err(ConfigError::new(format!(
                        "OPENCODE_KEY_POLICIES entry {index}.costBudget must be a finite non-negative number."
                    )));
                }
            },
            Some(_) => {
                return Err(ConfigError::new(format!(
                    "OPENCODE_KEY_POLICIES entry {index}.costBudget must be a finite non-negative number."
                )));
            }
        };
        let budget_window_ms = integer("budgetWindowMs", 1, 2_592_000_000)?;
        let models = match fields.get("models") {
            None => None,
            Some(Value::Array(entries)) => {
                let invalid_models = || {
                    ConfigError::new(format!(
                        "OPENCODE_KEY_POLICIES entry {index}.models must be an array of non-empty model references."
                    ))
                };
                if entries.iter().any(|item| {
                    item.as_str()
                        .map(|text| text.trim().is_empty())
                        .unwrap_or(true)
                }) {
                    return Err(invalid_models());
                }
                if entries.len() > 1_000 {
                    return Err(ConfigError::new(format!(
                        "OPENCODE_KEY_POLICIES entry {index}.models may list at most 1000 entries."
                    )));
                }
                Some(
                    entries
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|text| text.trim().to_string())
                        .collect(),
                )
            }
            Some(_) => {
                return Err(ConfigError::new(format!(
                    "OPENCODE_KEY_POLICIES entry {index}.models must be an array of non-empty model references."
                )));
            }
        };
        policies.insert(
            fingerprint,
            KeyPolicy {
                rpm,
                burst,
                models,
                max_concurrent,
                token_budget,
                cost_budget,
                budget_window_ms,
            },
        );
    }
    Ok(Some(policies))
}

fn project_root() -> PathBuf {
    if let Some(manifest) = option_env!("CARGO_MANIFEST_DIR") {
        let path = PathBuf::from(manifest);
        if path.is_dir() {
            return path;
        }
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn dotenv_line_regex() -> &'static Regex {
    static LINE: OnceLock<Regex> = OnceLock::new();
    LINE.get_or_init(|| {
        // Same grammar as `dotenv@17`'s `LINE` regex: optional `export`, a
        // key of word/dot/hyphen characters, `=` or `: `, then a quoted or
        // unquoted value with an optional trailing comment. Values are never
        // variable-expanded: Node's `dotenv.parse()` keeps `$` literal.
        Regex::new(
            r##"(?m)^\s*(?:export\s+)?([A-Za-z0-9_.-]+)(?:\s*=\s*?|:\s+?)(\s*'(?:\\'|[^'])*'|\s*"(?:\\"|[^"])*"|\s*`(?:\\`|[^`])*`|[^#\r\n]+)?\s*(?:#.*)?$"##,
        )
        .expect("valid dotenv line regex")
    })
}

/// Parse one `.env` source with Node `dotenv@17` value semantics.
///
/// Unlike `dotenvy`, `$NAME` and `${NAME}` stay literal. Duplicate keys keep
/// their first position and the last value, matching `JSON`/JavaScript object
/// assignment in `dotenv.parse()`.
fn parse_dotenv(source: &str) -> Vec<(String, String)> {
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let normalised = source.replace("\r\n", "\n").replace('\r', "\n");
    let mut parsed: OrderedMap<String> = OrderedMap::new();
    for captures in dotenv_line_regex().captures_iter(&normalised) {
        let Some(key) = captures.get(1) else {
            continue;
        };
        let raw_value = captures.get(2).map(|value| value.as_str()).unwrap_or("");
        let trimmed = raw_value.trim();
        let maybe_quote = trimmed.chars().next();
        let mut value = trimmed.to_string();
        if let Some(first) = maybe_quote {
            if matches!(first, '\'' | '"' | '`')
                && trimmed.len() >= first.len_utf8() * 2
                && trimmed.ends_with(first)
            {
                value = trimmed[first.len_utf8()..trimmed.len() - first.len_utf8()].to_string();
            }
        }
        if maybe_quote == Some('"') {
            value = value.replace("\\n", "\n").replace("\\r", "\r");
        }
        parsed.insert(key.as_str().to_string(), value);
    }
    parsed.into_entries()
}

fn load_dotenv_into(file: &Path, env: &mut HashMap<String, String>) {
    let Ok(source) = fs::read_to_string(file) else {
        return;
    };
    for (name, value) in parse_dotenv(&source) {
        env.entry(name).or_insert(value);
    }
}

/// Load configuration from the process environment after reading `.env` files.
///
/// The project-root `.env` is loaded first, then the working-directory `.env`;
/// variables already present in the real environment win, and the first file
/// that defines a variable wins over later files (matching `dotenv`).
pub fn load_config() -> Result<Config, ConfigError> {
    let cwd = std::env::current_dir().map_err(|error| {
        ConfigError::new(format!("cannot determine working directory: {error}"))
    })?;
    let mut env: HashMap<String, String> = std::env::vars().collect();

    let files = vec![project_root().join(".env"), cwd.join(".env")];
    let mut seen = HashSet::new();
    for file in files {
        if seen.insert(file.clone()) {
            load_dotenv_into(&file, &mut env);
        }
    }

    let stdout_is_tty = std::io::stdout().is_terminal();
    let mut warn = |message: &str| eprintln!("{message}");
    load_config_from(&env, &cwd, stdout_is_tty, &mut warn)
}

/// Resolve configuration from an explicit environment map.
///
/// `warn` receives the same operator-facing messages the Node implementation
/// writes with `console.warn` (variable names only, never values).
pub fn load_config_from<F>(
    env: &HashMap<String, String>,
    cwd: &Path,
    stdout_is_tty: bool,
    mut warn: F,
) -> Result<Config, ConfigError>
where
    F: FnMut(&str),
{
    let cwd = if cwd.is_absolute() {
        normalize_path(cwd)
    } else {
        normalize_path(&std::env::current_dir().unwrap_or_default().join(cwd))
    };
    let warn: &mut dyn FnMut(&str) = &mut warn;

    let default_data_dir = cwd.join(".opencode-api");
    let data_dir_value = raw(env, "OPENCODE_DATA_DIR")
        .map(str::to_string)
        .unwrap_or_else(|| default_data_dir.to_string_lossy().into_owned());
    let data_dir = resolve_path(&data_dir_value, &cwd, env);

    let default_workdir = data_dir.join("workspace");
    let workdir_value = raw(env, "OPENCODE_WORKDIR")
        .map(str::to_string)
        .unwrap_or_else(|| default_workdir.to_string_lossy().into_owned());
    let workdir = resolve_path(&workdir_value, &cwd, env);

    let mut allowed_file_roots: Vec<PathBuf> = env_list(env, "OPENCODE_ALLOWED_FILE_ROOTS")
        .iter()
        .map(|root| resolve_path(root, &cwd, env))
        .collect();
    if allowed_file_roots.is_empty() {
        allowed_file_roots.push(workdir.clone());
    }

    let mut api_keys = env_list(env, "OPENCODE_API_KEYS");
    let single_key = env_opt_str(env, "OPENCODE_API_KEY");
    if let Some(key) = &single_key {
        api_keys.push(key.clone());
    }
    let keys_configured = raw(env, "OPENCODE_API_KEYS").is_some() || single_key.is_some();
    if api_keys.is_empty() && keys_configured {
        return Err(ConfigError::new(
            "OPENCODE_API_KEYS/OPENCODE_API_KEY is set but contains no usable key. Provide at least one non-empty key, or unset the variable to use the built-in development key.",
        ));
    }
    if api_keys.is_empty() {
        api_keys.push(DEFAULT_API_KEY.to_string());
    }
    let using_default_api_key = api_keys.iter().any(|key| key == DEFAULT_API_KEY);

    let admin_api_keys = env_list(env, "OPENCODE_ADMIN_API_KEYS");
    if raw(env, "OPENCODE_ADMIN_API_KEYS").is_some() && admin_api_keys.is_empty() {
        return Err(ConfigError::new(
            "OPENCODE_ADMIN_API_KEYS is set but contains no usable key. Provide at least one non-empty key, or unset the variable to keep accepting general API keys on /admin/*.",
        ));
    }
    let admin_read_only_api_keys = env_list(env, "OPENCODE_ADMIN_READONLY_API_KEYS");
    if raw(env, "OPENCODE_ADMIN_READONLY_API_KEYS").is_some()
        && admin_read_only_api_keys.is_empty()
    {
        return Err(ConfigError::new(
            "OPENCODE_ADMIN_READONLY_API_KEYS is set but contains no usable key. Provide at least one non-empty key, or unset the variable.",
        ));
    }

    let config = Config {
        host: env_str(env, "HOST", "127.0.0.1"),
        port: env_int(env, warn, "PORT", 20_123, 1, 65_535, None) as u16,
        body_limit_bytes: env_int(
            env,
            warn,
            "OPENCODE_MAX_BODY_BYTES",
            64 * 1024 * 1024,
            1_024,
            1_024 * 1_024 * 1_024,
            None,
        ),
        body_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_BODY_TIMEOUT_MS",
            300_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        max_upstream_response_bytes: env_int(
            env,
            warn,
            "OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES",
            16 * 1024 * 1024,
            1_024,
            256 * 1024 * 1024,
            None,
        ),
        drain_ms: env_int(env, warn, "OPENCODE_DRAIN_MS", 10_000, 0, 600_000, None),
        sse_heartbeat_ms: if raw(env, "OPENCODE_SSE_HEARTBEAT_MS").and_then(parse_strict_int)
            == Some(0)
        {
            0
        } else {
            env_int(
                env,
                warn,
                "OPENCODE_SSE_HEARTBEAT_MS",
                15_000,
                1_000,
                600_000,
                None,
            )
        },
        sse_drain_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_SSE_DRAIN_TIMEOUT_MS",
            5_000,
            0,
            600_000,
            None,
        ),
        trust_proxy: parse_trust_proxy(env, warn),

        api_keys: api_keys.clone(),
        admin_api_keys,
        admin_read_only_api_keys,
        using_default_api_key,
        allow_no_auth: env_bool(env, warn, "OPENCODE_ALLOW_NO_AUTH", false),
        metrics_public: env_bool(env, warn, "OPENCODE_METRICS_PUBLIC", false),
        metrics_token: env_opt_str(env, "OPENCODE_METRICS_TOKEN"),
        rate_limit_rpm: env_int(
            env,
            warn,
            "OPENCODE_RATE_LIMIT_RPM",
            0,
            0,
            MAX_RATE_LIMIT_RPM,
            Some(60),
        ),
        rate_limit_burst: env_int(
            env,
            warn,
            "OPENCODE_RATE_LIMIT_BURST",
            0,
            0,
            MAX_RATE_LIMIT_RPM,
            None,
        ),
        metrics_rate_limit_rpm: env_int(
            env,
            warn,
            "OPENCODE_METRICS_RATE_LIMIT_RPM",
            0,
            0,
            MAX_RATE_LIMIT_RPM,
            None,
        ),
        key_policies: parse_key_policies(env, &api_keys)?,
        cors_origins: env_list(env, "OPENCODE_CORS_ORIGINS"),

        upstream_url: parse_upstream_url(env)?,
        upstream_password: env_opt_str(env, "OPENCODE_SERVER_PASSWORD"),
        upstream_autostart: env_bool(env, warn, "OPENCODE_AUTOSTART", true),
        upstream_bin: env_opt_str(env, "OPENCODE_BIN"),
        upstream_host: env_str(env, "OPENCODE_INTERNAL_HOST", "127.0.0.1"),
        upstream_port: env_int(env, warn, "OPENCODE_INTERNAL_PORT", 20_124, 1, 65_535, None) as u16,
        upstream_extra_args: env_list(env, "OPENCODE_SERVER_ARGS"),
        upstream_start_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_START_TIMEOUT_MS",
            30_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        upstream_request_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_REQUEST_TIMEOUT_MS",
            600_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        upstream_first_token_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_FIRST_TOKEN_TIMEOUT_MS",
            180_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        event_grace_ms: env_int(
            env,
            warn,
            "OPENCODE_EVENT_GRACE_MS",
            5_000,
            0,
            MAX_TIMER_MS,
            None,
        ),
        queue_max_events: env_int(
            env,
            warn,
            "OPENCODE_QUEUE_MAX_EVENTS",
            10_000,
            1,
            MAX_SAFE_INTEGER,
            None,
        ),
        max_thinking_budget_tokens: env_int(
            env,
            warn,
            "OPENCODE_MAX_THINKING_BUDGET_TOKENS",
            0,
            0,
            1_000_000_000,
            None,
        ),
        upstream_log_max_bytes: env_int(
            env,
            warn,
            "OPENCODE_UPSTREAM_LOG_MAX_BYTES",
            32 * 1024 * 1024,
            0,
            MAX_SAFE_INTEGER,
            None,
        ),
        upstream_restart_cooldown_ms: env_int(
            env,
            warn,
            "OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS",
            5_000,
            0,
            3_600_000,
            None,
        ),

        workdir,
        agent: env_str(env, "OPENCODE_AGENT", "build"),
        agent_permissions: parse_permissions(env)?,
        agent_max_steps: {
            let raw_value = raw(env, "OPENCODE_AGENT_MAX_STEPS");
            match raw_value {
                None => None,
                Some(value) => match parse_strict_int(value) {
                    Some(parsed) if parsed > 0 => Some(parsed as u64),
                    _ => {
                        warn_invalid(warn, "OPENCODE_AGENT_MAX_STEPS", None);
                        None
                    }
                },
            }
        },

        data_dir,
        usage_ledger_path: env_opt_str(env, "OPENCODE_USAGE_LEDGER_PATH")
            .map(|value| resolve_path(&value, &cwd, env)),
        idempotency_path: env_opt_str(env, "OPENCODE_IDEMPOTENCY_PATH")
            .map(|value| resolve_path(&value, &cwd, env)),
        session_cache_enabled: env_bool(env, warn, "OPENCODE_SESSION_CACHE", true),
        session_ttl_ms: env_int(
            env,
            warn,
            "OPENCODE_SESSION_TTL_MS",
            30 * 60_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        session_max_entries: env_int(
            env,
            warn,
            "OPENCODE_SESSION_MAX",
            500,
            1,
            MAX_SAFE_INTEGER,
            None,
        ),
        session_persist: env_bool(env, warn, "OPENCODE_SESSION_PERSIST", false),
        responses_state_enabled: env_bool(env, warn, "OPENCODE_RESPONSES_STATE", false),

        model_cache_ttl_ms: env_int(
            env,
            warn,
            "OPENCODE_MODEL_CACHE_TTL_MS",
            300_000,
            1_000,
            MAX_TIMER_MS,
            None,
        ),
        model_aliases: parse_aliases(env)?,
        model_fallbacks: parse_fallbacks(env)?,
        allowed_models: env_list(env, "OPENCODE_ALLOWED_MODELS"),

        allow_local_files: env_bool(env, warn, "OPENCODE_ALLOW_LOCAL_FILES", false),
        allowed_file_roots,
        allow_remote_media_urls: env_bool(env, warn, "OPENCODE_ALLOW_REMOTE_MEDIA_URLS", true),
        allow_private_media_urls: env_bool(env, warn, "OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", false),
        max_attachment_bytes: env_int(
            env,
            warn,
            "OPENCODE_MAX_ATTACHMENT_BYTES",
            20 * 1024 * 1024,
            1,
            512 * 1024 * 1024,
            None,
        ),
        max_attachments: env_int(env, warn, "OPENCODE_MAX_ATTACHMENTS", 16, 1, 1_000, None),
        media_fetch_timeout_ms: env_int(
            env,
            warn,
            "OPENCODE_MEDIA_FETCH_TIMEOUT_MS",
            15_000,
            100,
            MAX_TIMER_MS,
            None,
        ),

        reasoning_default: env_reasoning_default(env, warn),
        expose_native_tools: env_bool(env, warn, "OPENCODE_EXPOSE_NATIVE_TOOLS", false),
        tool_bridge_deny_native_tools: env_bool(
            env,
            warn,
            "OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS",
            true,
        ),
        native_tool_event_name: env_str(env, "OPENCODE_NATIVE_TOOL_EVENT", "opencode.tool_call"),
        reasoning_field: env_reasoning_field(env, warn),

        log_level: env_log_level(env, warn),
        log_pretty: env_bool(env, warn, "OPENCODE_LOG_PRETTY", stdout_is_tty),
        metrics_enabled: env_bool(env, warn, "OPENCODE_METRICS_ENABLED", true),
        instance_id: env_str(
            env,
            "OPENCODE_INSTANCE_ID",
            &format!("opencode-api-{}", std::process::id()),
        ),
    };

    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotenv_files_do_not_override_real_env_and_root_wins_over_cwd() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let root_env = directory.path().join("root.env");
        let cwd_env = directory.path().join("cwd.env");
        fs::write(&root_env, "HOST=root-host\nOPENCODE_AGENT=root-agent\n")
            .expect("write root env");
        fs::write(
            &cwd_env,
            "HOST=cwd-host\nOPENCODE_AGENT=cwd-agent\nOPENCODE_NATIVE_TOOL_EVENT=cwd.tool\n",
        )
        .expect("write cwd env");

        let mut env: HashMap<String, String> = [("HOST".to_string(), "real-host".to_string())]
            .into_iter()
            .collect();
        load_dotenv_into(&root_env, &mut env);
        load_dotenv_into(&cwd_env, &mut env);

        assert_eq!(env.get("HOST").map(String::as_str), Some("real-host"));
        assert_eq!(
            env.get("OPENCODE_AGENT").map(String::as_str),
            Some("root-agent")
        );
        assert_eq!(
            env.get("OPENCODE_NATIVE_TOOL_EVENT").map(String::as_str),
            Some("cwd.tool")
        );
    }

    #[test]
    fn dotenv_keeps_dollar_signs_literal_and_matches_node_value_semantics() {
        // Expected values were produced by `dotenv@17.4.2` `parse()` on this
        // exact source. dotenvy substituted `$HOME`/`${HOME}`; Node leaves them
        // literal, so a key or password containing `$` must survive unchanged.
        let directory = tempfile::tempdir().expect("temporary directory");
        let file = directory.path().join(".env");
        fs::write(
            &file,
            concat!(
                "# comment\n",
                "OPENCODE_API_KEYS=sk-$HOME-${HOME}-$$-pa$$word # inline comment\n",
                "OPENCODE_SERVER_PASSWORD=\"pa$$word-${HOME}-\\nline\\rret\"\n",
                "SINGLE='literal $HOME # not comment'\n",
                "export EXPORTED=exported value\n",
                "COLON: colon value\n",
                "DUP=first\n",
                "DUP=second\n",
                "EMPTY=\n",
                "ESCAPED=\"a\\\"b\\\\c\"\n",
                "BACKTICK=`tick $HOME`\n",
            ),
        )
        .expect("write dotenv");

        let mut env = HashMap::new();
        load_dotenv_into(&file, &mut env);
        assert_eq!(
            env.get("OPENCODE_API_KEYS").map(String::as_str),
            Some("sk-$HOME-${HOME}-$$-pa$$word")
        );
        assert_eq!(
            env.get("OPENCODE_SERVER_PASSWORD").map(String::as_str),
            Some("pa$$word-${HOME}-\nline\rret")
        );
        assert_eq!(
            env.get("SINGLE").map(String::as_str),
            Some("literal $HOME # not comment")
        );
        assert_eq!(
            env.get("EXPORTED").map(String::as_str),
            Some("exported value")
        );
        assert_eq!(env.get("COLON").map(String::as_str), Some("colon value"));
        assert_eq!(env.get("DUP").map(String::as_str), Some("second"));
        assert_eq!(env.get("EMPTY").map(String::as_str), Some(""));
        assert_eq!(env.get("ESCAPED").map(String::as_str), Some(r#"a\"b\\c"#));
        assert_eq!(env.get("BACKTICK").map(String::as_str), Some("tick $HOME"));
    }
}
