#![allow(clippy::result_large_err)]

//! In-process token-bucket rate limiting and per-key admission control.
//!
//! Port of `src/http/rateLimit.ts` plus the key-policy admission hook from
//! `src/server.ts`. Buckets are keyed by hashed identity only (never a raw key
//! or address), the bucket map is bounded, and failed authentication has its own
//! always-on per-address and global ceilings. Per-key policies can replace the
//! global bucket, restrict models and budgets, and cap concurrent turns.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use axum::http::HeaderMap;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::auth::{classify_path, extract_api_key, is_public_path, AuthOutcome};
use crate::config::Config;
use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::usage::{UsageLedger, UsageTotals};
use crate::util::OrderedMap;

/// Maximum number of live buckets per limiter.
pub const MAX_RATE_LIMIT_BUCKETS: usize = 10_000;

/// Injectable clock returning epoch milliseconds.
pub type RateClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Observer called for every request a limiter answered with 429.
pub type RateLimitObserver = Arc<dyn Fn(RateLimitScope) + Send + Sync>;

/// Bucket capacity when the configured burst is 0.
pub fn derived_burst(rpm: u64) -> u64 {
    rpm.div_ceil(6).max(1)
}

/// Options for [`TokenBucketLimiter`].
#[derive(Clone, Default)]
pub struct TokenBucketLimiterOptions {
    /// Sustained requests per minute; `0` disables the limiter.
    pub rpm: u64,
    /// Bucket capacity; `0` derives `max(1, ceil(rpm / 6))`.
    pub burst: u64,
    /// Injectable clock for tests; defaults to the system wall clock.
    pub now: Option<RateClock>,
    /// Live-bucket cap; defaults to [`MAX_RATE_LIMIT_BUCKETS`].
    pub max_buckets: Option<usize>,
}

#[derive(Debug, Clone)]
struct Bucket {
    tokens: f64,
    refreshed_at: i64,
    /// Earliest time this bucket is fully refilled (idle for eviction).
    refill_at: i64,
    /// Monotonic use sequence; the smallest value is the least recently used.
    sequence: u64,
}

#[derive(Debug, Default)]
struct LimiterState {
    buckets: HashMap<String, Bucket>,
    /// Sequence-ordered key index: oldest access first, O(log n) LRU victim.
    lru: BTreeMap<u64, String>,
    /// Sequences currently known to be fully refilled at the last sweep.
    idle: BTreeSet<u64>,
    /// Refill deadlines ordered for lazy promotion into `idle`.
    expiry: BTreeSet<(i64, u64)>,
    next_sequence: u64,
    evictions: u64,
}

struct LimiterInner {
    rpm: u64,
    burst: u64,
    now: RateClock,
    max_buckets: usize,
    state: Mutex<LimiterState>,
}

impl std::fmt::Debug for TokenBucketLimiter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TokenBucketLimiter")
            .field("rpm", &self.rpm())
            .field("burst", &self.burst())
            .field("size", &self.size())
            .finish()
    }
}

/// A bounded token-bucket limiter. Clones share one bucket map.
#[derive(Clone)]
pub struct TokenBucketLimiter {
    inner: Arc<LimiterInner>,
}

impl TokenBucketLimiter {
    pub fn new(options: TokenBucketLimiterOptions) -> Self {
        let rpm = options.rpm;
        let burst = if options.burst > 0 {
            options.burst
        } else {
            derived_burst(rpm)
        };
        let now: RateClock = options.now.unwrap_or_else(|| Arc::new(system_now_ms));
        let max_buckets = options.max_buckets.unwrap_or(MAX_RATE_LIMIT_BUCKETS).max(1);
        Self {
            inner: Arc::new(LimiterInner {
                rpm,
                burst,
                now,
                max_buckets,
                state: Mutex::new(LimiterState::default()),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LimiterState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// False when the limiter is disabled (`rpm` is 0).
    pub fn enabled(&self) -> bool {
        self.inner.rpm > 0
    }

    /// Configured burst capacity after the derived default.
    pub fn burst(&self) -> u64 {
        self.inner.burst
    }

    /// Sustained requests per minute; `0` when disabled.
    pub fn rpm(&self) -> u64 {
        self.inner.rpm
    }

    /// Number of live buckets.
    pub fn size(&self) -> usize {
        self.lock().buckets.len()
    }

    /// Buckets removed to stay under the cap.
    pub fn evictions(&self) -> u64 {
        self.lock().evictions
    }

    /// Consume one token for `key`.
    ///
    /// `None` means allowed; `Some(milliseconds)` is how long the caller should
    /// wait before the next attempt.
    pub fn take(&self, key: &str) -> Option<u64> {
        if !self.enabled() {
            return None;
        }
        let mut state = self.lock();
        let now = (self.inner.now)();
        let refill_per_ms = self.inner.rpm as f64 / 60_000.0;
        let burst = self.inner.burst as f64;
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.wrapping_add(1);

        if let Some(existing) = state.buckets.get(key) {
            let old_sequence = existing.sequence;
            let old_refill = existing.refill_at;
            let elapsed = now.saturating_sub(existing.refreshed_at).max(0) as f64;
            let mut tokens = (existing.tokens + elapsed * refill_per_ms).min(burst);
            let allowed = tokens >= 1.0;
            if allowed {
                tokens -= 1.0;
            }
            let refill = refill_at(now, tokens, refill_per_ms, burst);
            state.lru.remove(&old_sequence);
            state.idle.remove(&old_sequence);
            state.expiry.remove(&(old_refill, old_sequence));
            if let Some(bucket) = state.buckets.get_mut(key) {
                bucket.tokens = tokens;
                bucket.refreshed_at = now;
                bucket.sequence = sequence;
                bucket.refill_at = refill;
            }
            state.lru.insert(sequence, key.to_string());
            state.expiry.insert((refill, sequence));
            if allowed {
                None
            } else {
                let retry = ((1.0 - tokens) / refill_per_ms).ceil();
                Some(retry.max(1.0) as u64)
            }
        } else {
            if state.buckets.len() >= self.inner.max_buckets {
                evict_buckets(&mut state, now, self.inner.max_buckets - 1);
            }
            let mut tokens = burst;
            let allowed = tokens >= 1.0;
            if allowed {
                tokens -= 1.0;
            }
            let refill = refill_at(now, tokens, refill_per_ms, burst);
            state.buckets.insert(
                key.to_string(),
                Bucket {
                    tokens,
                    refreshed_at: now,
                    refill_at: refill,
                    sequence,
                },
            );
            state.lru.insert(sequence, key.to_string());
            state.expiry.insert((refill, sequence));
            if allowed {
                None
            } else {
                let retry = ((1.0 - tokens) / refill_per_ms).ceil();
                Some(retry.max(1.0) as u64)
            }
        }
    }
}

fn refill_at(now: i64, tokens: f64, refill_per_ms: f64, burst: f64) -> i64 {
    if tokens >= burst || refill_per_ms <= 0.0 {
        return now;
    }
    let mut delta = (((burst - tokens) / refill_per_ms).ceil()).max(0.0) as i64;
    while delta > 0 && tokens + (delta - 1) as f64 * refill_per_ms >= burst {
        delta -= 1;
    }
    while tokens + delta as f64 * refill_per_ms < burst {
        delta = delta.saturating_add(1);
    }
    now.saturating_add(delta)
}

fn promote_idle(state: &mut LimiterState, now: i64) {
    while let Some(&(refill_at, sequence)) = state.expiry.first() {
        if refill_at > now {
            break;
        }
        state.expiry.remove(&(refill_at, sequence));
        if state.lru.contains_key(&sequence) {
            state.idle.insert(sequence);
        }
    }
}

fn evict_buckets(state: &mut LimiterState, now: i64, target: usize) {
    promote_idle(state, now);
    while state.buckets.len() > target {
        let victim_sequence = state
            .idle
            .first()
            .copied()
            .or_else(|| state.lru.keys().next().copied());
        let Some(sequence) = victim_sequence else {
            break;
        };
        let Some(victim) = state.lru.remove(&sequence) else {
            state.idle.remove(&sequence);
            continue;
        };
        state.idle.remove(&sequence);
        if let Some(bucket) = state.buckets.remove(&victim) {
            state.expiry.remove(&(bucket.refill_at, bucket.sequence));
        }
        state.evictions = state.evictions.wrapping_add(1);
    }
}

/// Bucket an `onReject` report came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RateLimitScope {
    Api,
    Admin,
    Metrics,
    Auth,
    AuthGlobal,
}

impl RateLimitScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Admin => "admin",
            Self::Metrics => "metrics",
            Self::Auth => "auth",
            Self::AuthGlobal => "auth_global",
        }
    }
}

impl std::fmt::Display for RateLimitScope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Limiter set wired into the request lifecycle.
#[derive(Clone)]
pub struct RateLimiters {
    pub api: TokenBucketLimiter,
    pub admin: TokenBucketLimiter,
    /// Always-on per-address failed-authentication limiter.
    pub auth: TokenBucketLimiter,
    /// Always-on global failed-authentication ceiling.
    pub auth_global: TokenBucketLimiter,
    /// Always-on anonymous `/metrics` bucket.
    pub metrics: TokenBucketLimiter,
    /// Per-key rate policies, keyed by caller fingerprint.
    pub key_policies: BTreeMap<String, TokenBucketLimiter>,
    key_set: HashSet<String>,
    observer: Option<RateLimitObserver>,
}

impl RateLimiters {
    /// Report a rejection to the configured observer (`rate_limit_rejections_total`).
    pub fn notify_reject(&self, scope: RateLimitScope) {
        if let Some(observer) = &self.observer {
            observer(scope);
        }
    }
}

fn system_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Build the limiter set from configuration with the system clock.
pub fn create_rate_limiters(
    config: &Config,
    record_rejection: Option<RateLimitObserver>,
) -> RateLimiters {
    create_rate_limiters_with_clock(config, None, record_rejection)
}

/// Build the limiter set with an injectable clock and rejection observer.
pub fn create_rate_limiters_with_clock(
    config: &Config,
    now: Option<RateClock>,
    record_rejection: Option<RateLimitObserver>,
) -> RateLimiters {
    let limiter = |rpm: u64, burst: u64| {
        TokenBucketLimiter::new(TokenBucketLimiterOptions {
            rpm,
            burst,
            now: now.clone(),
            max_buckets: None,
        })
    };
    let auth_rpm = config.rate_limit_rpm.max(60);
    let auth_global_rpm = auth_rpm.max(6_000);
    let metrics_rpm = config.metrics_rate_limit_rpm.max(60);
    let metrics_burst = if metrics_rpm == 60 {
        10
    } else {
        derived_burst(metrics_rpm)
    };

    let mut key_policies = BTreeMap::new();
    if let Some(policies) = &config.key_policies {
        for (fingerprint, policy) in policies {
            // A policy without either rate-limit field leaves the caller on the
            // global limiter. `rpm: 0` means inherit, never disable.
            if policy.rpm.is_none() && policy.burst.is_none() {
                continue;
            }
            let rpm = match policy.rpm {
                Some(rpm) if rpm > 0 => rpm,
                _ => config.rate_limit_rpm,
            };
            if rpm == 0 {
                continue;
            }
            let burst = match policy.burst {
                Some(burst) if burst > 0 => burst,
                _ => {
                    if policy.rpm.is_some() {
                        0
                    } else {
                        config.rate_limit_burst
                    }
                }
            };
            key_policies.insert(fingerprint.clone(), limiter(rpm, burst));
        }
    }

    let mut key_set: HashSet<String> = config.api_keys.iter().cloned().collect();
    key_set.extend(config.admin_api_keys.iter().cloned());
    key_set.extend(config.admin_read_only_api_keys.iter().cloned());
    if let Some(token) = &config.metrics_token {
        key_set.insert(token.clone());
    }

    RateLimiters {
        api: limiter(config.rate_limit_rpm, config.rate_limit_burst),
        admin: limiter(config.rate_limit_rpm, config.rate_limit_burst),
        auth: limiter(auth_rpm, derived_burst(auth_rpm).max(10)),
        // The oracle derives the global ceiling's burst from the fixed 6,000 rpm
        // floor, even when a higher deployment rpm raises its sustained rate.
        auth_global: limiter(auth_global_rpm, derived_burst(6_000).max(600)),
        metrics: limiter(metrics_rpm, metrics_burst),
        key_policies,
        key_set,
        observer: record_rejection,
    }
}

/// Hash a bucket identity so neither a raw key nor a client address is retained.
fn bucket_key(scope: &str, identity: &str) -> String {
    let digest = Sha256::digest(format!("{scope}\u{0000}{identity}").as_bytes());
    hex::encode(digest)
}

/// Bucket identity for the failed-authentication limiter.
fn auth_bucket_key(client_ip: &str) -> String {
    let address = if client_ip.is_empty() {
        "unknown"
    } else {
        client_ip
    };
    bucket_key("auth", &format!("ip:{address}"))
}

fn auth_global_bucket_key() -> String {
    bucket_key("auth", "global")
}

fn rate_limit_error(message: String, retry_after_ms: u64) -> ApiError {
    ApiError::new(
        429,
        ErrorKind::RateLimitError,
        message,
        ApiErrorOptions {
            code: Some("rate_limit_exceeded".to_string()),
            retry_after_ms: Some(retry_after_ms),
            ..Default::default()
        },
    )
}

fn auth_throttled_error(message: String, retry_after_ms: u64) -> ApiError {
    ApiError::new(
        429,
        ErrorKind::RateLimitError,
        message,
        ApiErrorOptions {
            code: Some("rate_limit_exceeded".to_string()),
            retry_after_ms: Some(retry_after_ms),
            // Internal marker for the warning-level audit decision; never
            // serialised on the wire and never logged.
            details: Some(json!({ "authRateLimited": true })),
            ..Default::default()
        },
    )
}

/// Charge the failed-authentication buckets once for a rejected request.
///
/// Two buckets are charged: the per-address control and the higher global
/// ceiling. The per-address rejection is reported first; the global bucket is
/// consulted only when the address still had budget, matching the oracle.
pub fn charge_failed_auth(limiters: &RateLimiters, client_ip: &str) -> Result<(), ApiError> {
    let retry_after_ms = limiters.auth.take(&auth_bucket_key(client_ip));
    let Some(retry_after_ms) = retry_after_ms else {
        let global_retry_after_ms = limiters.auth_global.take(&auth_global_bucket_key());
        let Some(global_retry_after_ms) = global_retry_after_ms else {
            return Ok(());
        };
        limiters.notify_reject(RateLimitScope::AuthGlobal);
        let seconds = global_retry_after_ms.div_ceil(1000);
        return Err(auth_throttled_error(
            format!(
                "Too many rejected authentication attempts across all addresses. Retry in {seconds}s."
            ),
            global_retry_after_ms,
        ));
    };
    limiters.notify_reject(RateLimitScope::Auth);
    let seconds = retry_after_ms.div_ceil(1000);
    Err(auth_throttled_error(
        format!(
            "Too many rejected authentication attempts from this address. Retry in {seconds}s."
        ),
        retry_after_ms,
    ))
}

/// True when a 429 error came from the failed-authentication limiter.
///
/// Used by the error logger to keep sustained credential guessing auditable at
/// `warn`; an ordinary rate-limit rejection is not an authentication event.
pub fn was_auth_rate_limited(error: &ApiError) -> bool {
    error
        .details
        .as_ref()
        .and_then(|details| details.get("authRateLimited"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
}

/// Build and enforce the rate-limiting step for one request.
///
/// Liveness probes and preflight requests are exempt. Public `/metrics` reads
/// without a configured token or a valid key use the dedicated anonymous bucket
/// (even when the general limiter is off); keyed scrapes use the API bucket.
/// Per-key policy limiters replace the global API bucket for their fingerprint.
/// A rejected request calls the configured observer and returns the documented
/// `429 rate_limit_exceeded` error with `retry_after_ms`.
#[allow(clippy::too_many_arguments)]
pub fn require_rate_limit(
    config: &Config,
    limiters: &RateLimiters,
    method: &str,
    matched_route: Option<&str>,
    raw_url: &str,
    headers: &HeaderMap,
    client_ip: &str,
    caller: &AuthOutcome,
) -> Result<(), ApiError> {
    let class = classify_path(matched_route, raw_url);
    if is_public_path(&class.path) || method == "OPTIONS" {
        return Ok(());
    }

    let presented = extract_api_key(headers);
    let keyed_caller = presented
        .as_ref()
        .is_some_and(|key| limiters.key_set.contains(key));
    let metrics_read = class.path == "/metrics" && (method == "GET" || method == "HEAD");
    let anonymous_metrics =
        metrics_read && config.metrics_public && config.metrics_token.is_none() && !keyed_caller;
    let fingerprint = caller.key_fingerprint();
    let policy_limiter = if anonymous_metrics {
        None
    } else {
        limiters.key_policies.get(fingerprint)
    };
    let policy_active = policy_limiter.is_some_and(TokenBucketLimiter::enabled);
    if !limiters.api.enabled() && !anonymous_metrics && !policy_active {
        return Ok(());
    }

    let scope = if anonymous_metrics {
        RateLimitScope::Metrics
    } else if class.admin {
        RateLimitScope::Admin
    } else {
        RateLimitScope::Api
    };
    let limiter = if anonymous_metrics {
        &limiters.metrics
    } else if scope == RateLimitScope::Admin {
        &limiters.admin
    } else {
        &limiters.api
    };
    let use_policy = policy_active && scope == RateLimitScope::Api;
    let identity = match &presented {
        Some(key) if keyed_caller => format!("key:{key}"),
        _ => {
            let address = if client_ip.is_empty() {
                "unknown"
            } else {
                client_ip
            };
            format!("ip:{address}")
        }
    };
    let retry_after_ms = if use_policy {
        policy_limiter.and_then(|limiter| limiter.take(&bucket_key("policy", fingerprint)))
    } else {
        limiter.take(&bucket_key(scope.as_str(), &identity))
    };
    let Some(retry_after_ms) = retry_after_ms else {
        return Ok(());
    };

    limiters.notify_reject(scope);
    let seconds = retry_after_ms.div_ceil(1000);
    let message = if anonymous_metrics {
        let limit = config.metrics_rate_limit_rpm.max(60);
        format!(
            "Rate limit exceeded: at most {limit} anonymous scrapes per minute per client address. Retry in {seconds}s."
        )
    } else if use_policy {
        let rpm = policy_limiter
            .map(TokenBucketLimiter::rpm)
            .unwrap_or(config.rate_limit_rpm);
        format!(
            "Rate limit exceeded: at most {rpm} requests per minute for this API key policy. Retry in {seconds}s."
        )
    } else {
        format!(
            "Rate limit exceeded: at most {} requests per minute per API key. Retry in {seconds}s.",
            config.rate_limit_rpm
        )
    };
    Err(rate_limit_error(message, retry_after_ms))
}

// ------------------------------------------------------------ key policies ---

/// Strip a trailing `#variant` selector from a model reference.
fn strip_model_variant(reference: &str) -> String {
    match reference.split_once('#') {
        Some((base, _)) => base.trim().to_string(),
        None => reference.trim().to_string(),
    }
}

/// Every reference a model name may resolve to: itself and any alias chain
/// (bounded so a cyclic alias map cannot loop).
fn model_reference_forms(reference: &str, aliases: Option<&OrderedMap<String>>) -> Vec<String> {
    let mut forms = Vec::new();
    let mut current = strip_model_variant(reference);
    for _ in 0..8 {
        if current.is_empty() || forms.iter().any(|form| form == &current) {
            break;
        }
        forms.push(current.clone());
        let Some(target) = aliases.and_then(|aliases| aliases.get(&current)) else {
            break;
        };
        current = strip_model_variant(target);
    }
    forms
}

/// True when two model references name the same model under the gateway rules:
/// exact canonical equality, or a bare id matching a `provider/model` id. Two
/// different explicit providers never match by bare id.
fn same_model_reference(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    if left.contains('/') && right.contains('/') {
        return false;
    }
    fn bare(value: &str) -> &str {
        match value.rfind('/') {
            Some(index) => &value[index + 1..],
            None => value,
        }
    }
    bare(left) == bare(right)
}

/// True when a per-key model allow-list admits the requested reference,
/// resolving aliases, `#variant` suffixes, canonical ids and bare names.
pub fn key_policy_allows_model(
    allowed: &[String],
    requested: &str,
    aliases: Option<&OrderedMap<String>>,
) -> bool {
    let requested_forms = model_reference_forms(requested, aliases);
    let allowed_forms: Vec<String> = allowed
        .iter()
        .flat_map(|entry| model_reference_forms(entry, aliases))
        .collect();
    requested_forms.iter().any(|candidate| {
        allowed_forms
            .iter()
            .any(|entry| same_model_reference(candidate, entry))
    })
}

fn js_number(value: f64) -> String {
    if !value.is_finite() {
        return "null".to_string();
    }
    if value == 0.0 {
        return "0".to_string();
    }
    let magnitude = value.abs();
    if !(1e-6..1e21).contains(&magnitude) {
        if let Some((mantissa, exponent)) = format!("{value:e}").split_once('e') {
            if let Ok(exponent_number) = exponent.parse::<i32>() {
                let sign = if exponent_number >= 0 { "+" } else { "-" };
                return format!("{mantissa}e{sign}{}", exponent_number.abs());
            }
        }
    }
    value.to_string()
}

/// Process-local per-key concurrency tracker. Clones share state.
#[derive(Clone, Default)]
pub struct KeyPolicyTracker {
    active: Arc<Mutex<HashMap<String, u64>>>,
}

impl KeyPolicyTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, u64>> {
        self.active
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Active admitted model requests for one caller fingerprint.
    pub fn active(&self, fingerprint: &str) -> u64 {
        self.lock().get(fingerprint).copied().unwrap_or(0)
    }

    /// Check admission for a model-executing POST and acquire a concurrency slot
    /// when the caller's policy sets `max_concurrent`.
    ///
    /// Rejections carry the exact oracle codes/messages/retry hints:
    /// - model not in the allow-list: `400 key_model_denied` (`param: "model"`)
    /// - concurrency cap reached: `429 key_concurrency_exceeded`, retry 1000 ms
    /// - token/cost budget exhausted: `429 key_budget_exceeded`, retry 60 s
    ///
    /// The returned [`KeyPolicyLease`] releases its slot on drop or
    /// [`KeyPolicyLease::release`]; callers must hold it until the response
    /// closes (including a hijacked SSE stream). Admission rejections happen
    /// before the route runs, so callers should also invoke
    /// `IdempotencyStore::abandon` on the error path.
    pub fn admit(
        &self,
        config: &Config,
        usage: &UsageLedger,
        fingerprint: &str,
        model: Option<&str>,
    ) -> Result<KeyPolicyLease, ApiError> {
        let Some(policy) = config
            .key_policies
            .as_ref()
            .and_then(|policies| policies.get(fingerprint))
        else {
            return Ok(KeyPolicyLease::empty());
        };
        if let (Some(allowed), Some(model)) = (policy.models.as_deref(), model) {
            if !key_policy_allows_model(allowed, model, config.model_aliases.as_ref()) {
                return Err(ApiError::bad_request(
                    "The configured API key policy does not allow this model.",
                )
                .with_code("key_model_denied")
                .with_param("model"));
            }
        }
        if let Some(max_concurrent) = policy.max_concurrent {
            if self.active(fingerprint) >= max_concurrent {
                return Err(concurrency_error(max_concurrent));
            }
        }
        let consumed = usage.key_budget_totals(fingerprint, policy.budget_window_ms);
        if let Some(budget) = policy.token_budget {
            let used = consumed.as_ref().map(used_tokens).unwrap_or(0);
            if used >= budget {
                return Err(ApiError::new(
                    429,
                    ErrorKind::RateLimitError,
                    format!(
                        "The API key has exhausted its configured token budget ({budget} tokens). An operator must reset the usage ledger with DELETE /admin/usage."
                    ),
                    ApiErrorOptions {
                        code: Some("key_budget_exceeded".to_string()),
                        retry_after_ms: Some(60_000),
                        ..Default::default()
                    },
                ));
            }
        }
        if let Some(budget) = policy.cost_budget {
            let used = consumed.as_ref().map(|totals| totals.cost).unwrap_or(0.0);
            if used >= budget {
                return Err(ApiError::new(
                    429,
                    ErrorKind::RateLimitError,
                    format!(
                        "The API key has exhausted its configured cost budget ({}). An operator must reset the usage ledger with DELETE /admin/usage.",
                        js_number(budget)
                    ),
                    ApiErrorOptions {
                        code: Some("key_budget_exceeded".to_string()),
                        retry_after_ms: Some(60_000),
                        ..Default::default()
                    },
                ));
            }
        }
        if let Some(max_concurrent) = policy.max_concurrent {
            let mut active = self.lock();
            let current = active.get(fingerprint).copied().unwrap_or(0);
            if current >= max_concurrent {
                return Err(concurrency_error(max_concurrent));
            }
            active.insert(fingerprint.to_string(), current + 1);
            return Ok(KeyPolicyLease {
                tracker: Some(Arc::clone(&self.active)),
                fingerprint: Some(fingerprint.to_string()),
            });
        }
        Ok(KeyPolicyLease::empty())
    }
}

fn used_tokens(totals: &UsageTotals) -> u64 {
    totals
        .input_tokens
        .saturating_add(totals.output_tokens)
        .saturating_add(totals.reasoning_tokens)
}

fn concurrency_error(max_concurrent: u64) -> ApiError {
    ApiError::new(
        429,
        ErrorKind::RateLimitError,
        format!(
            "Key concurrency limit exceeded: at most {max_concurrent} model requests may run at once for this API key. Retry when an in-flight request completes."
        ),
        ApiErrorOptions {
            code: Some("key_concurrency_exceeded".to_string()),
            retry_after_ms: Some(1_000),
            ..Default::default()
        },
    )
}

/// RAII release handle for an admitted per-key concurrency slot.
#[derive(Debug)]
pub struct KeyPolicyLease {
    tracker: Option<Arc<Mutex<HashMap<String, u64>>>>,
    fingerprint: Option<String>,
}

impl KeyPolicyLease {
    fn empty() -> Self {
        Self {
            tracker: None,
            fingerprint: None,
        }
    }

    /// True when this lease holds a concurrency slot.
    pub fn is_acquired(&self) -> bool {
        self.tracker.is_some()
    }

    /// Release the slot explicitly (dropping the lease does the same).
    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        let (Some(tracker), Some(fingerprint)) = (self.tracker.take(), self.fingerprint.take())
        else {
            return;
        };
        let mut active = tracker.lock().unwrap_or_else(|poison| poison.into_inner());
        let current = active.get(&fingerprint).copied().unwrap_or(0);
        if current <= 1 {
            active.remove(&fingerprint);
        } else {
            active.insert(fingerprint, current - 1);
        }
    }
}

impl Drop for KeyPolicyLease {
    fn drop(&mut self) {
        self.release_inner();
    }
}
