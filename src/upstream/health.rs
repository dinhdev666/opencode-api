//! Bounded in-memory per-model health and circuit-breaker state.
//!
//! Port of `src/upstream/health.ts`. The free tier limits usage per model, so
//! retrying a rate-limited model on every caller pays a failed upstream attempt
//! each time. A short cooldown remembered per model lets fallback selection
//! prefer a healthy candidate without ever removing the requested model from the
//! candidate list.

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use icu_collator::{options::CollatorOptions, Collator, CollatorBorrowed};
use icu_locale_core::locale;
use serde::{Deserialize, Serialize};

use crate::errors::ApiError;

/// Probe `GET http://127.0.0.1:<port>/ready` for the container healthcheck.
///
/// Lives in the upstream module because it is the only non-media place that may
/// build a `reqwest` client (the architecture guard enforces that allowlist).
pub async fn probe_local_ready(port: u16, timeout: std::time::Duration) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
    else {
        return false;
    };
    matches!(
        client
            .get(format!("http://127.0.0.1:{port}/ready"))
            .send()
            .await,
        Ok(response) if response.status().is_success()
    )
}

/// Cooldown used when a retryable failure carries no usable retry hint.
pub const DEFAULT_MODEL_COOLDOWN_MS: u64 = 30_000;

/// Maximum number of models whose health is remembered.
pub const DEFAULT_MODEL_HEALTH_MAX_ENTRIES: usize = 512;

/// Injectable millisecond clock. Defaults to `Date.now()` semantics.
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Current wall-clock time in milliseconds since the Unix epoch.
pub fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0)
    })
}

/// Structural subset of an error the circuit breaker remembers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelFailureLike {
    /// HTTP status reported by the failure, when it came from a response.
    pub status: Option<u16>,
    /// Gateway or provider error code.
    pub code: Option<String>,
    /// Provider-supplied retry hint in milliseconds.
    pub retry_after_ms: Option<u64>,
}

impl ModelFailureLike {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }

    pub fn code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }

    pub fn retry_after_ms(mut self, retry_after_ms: u64) -> Self {
        self.retry_after_ms = Some(retry_after_ms);
        self
    }
}

impl From<&ApiError> for ModelFailureLike {
    fn from(error: &ApiError) -> Self {
        Self {
            status: Some(error.status),
            code: Some(error.code.clone()),
            retry_after_ms: error.retry_after_ms,
        }
    }
}

impl From<ApiError> for ModelFailureLike {
    fn from(error: ApiError) -> Self {
        Self {
            status: Some(error.status),
            code: Some(error.code),
            retry_after_ms: error.retry_after_ms,
        }
    }
}

impl From<&ModelFailureLike> for ModelFailureLike {
    fn from(error: &ModelFailureLike) -> Self {
        error.clone()
    }
}

/// Read-only health of one tracked model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelHealthEntry {
    pub model: String,
    /// `"open"` while a cooldown is active, `"closed"` otherwise.
    pub state: String,
    pub healthy: bool,
    pub consecutive_failures: u64,
    pub failure_count: u64,
    pub last_failure_at: Option<i64>,
    pub last_failure_code: Option<String>,
    pub last_failure_status: Option<u16>,
    pub last_success_at: Option<i64>,
    pub cooldown_until: Option<i64>,
    /// Milliseconds left in the current cooldown; `0` when healthy.
    pub retry_after_ms: u64,
}

/// Read-only health state for `GET /admin/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelHealthSnapshot {
    pub checked_at: i64,
    pub default_cooldown_ms: u64,
    pub entries: Vec<ModelHealthEntry>,
}

/// Test/time overrides for [`ModelHealthRegistry`].
#[derive(Clone, Default)]
pub struct ModelHealthOptions {
    /// Deterministic clock for tests; defaults to `system_clock()`.
    pub now: Option<Clock>,
    /// Override the cooldown used when a failure has no retry hint.
    pub default_cooldown_ms: Option<u64>,
    /// Override the entry bound (at least one entry is always kept).
    pub max_entries: Option<usize>,
}

struct ModelHealthRecord {
    model: String,
    consecutive_failures: u64,
    failure_count: u64,
    last_failure_at: Option<i64>,
    last_failure_code: Option<String>,
    last_failure_status: Option<u16>,
    last_success_at: Option<i64>,
    cooldown_until: Option<i64>,
}

#[derive(Default)]
struct HealthState {
    entries: Vec<ModelHealthRecord>,
}

/// Bounded, insertion-ordered per-model health state.
#[derive(Clone)]
pub struct ModelHealthRegistry {
    state: Arc<Mutex<HealthState>>,
    now: Clock,
    default_cooldown_ms: u64,
    max_entries: usize,
}

impl ModelHealthRegistry {
    pub fn new(options: ModelHealthOptions) -> Self {
        Self {
            state: Arc::new(Mutex::new(HealthState::default())),
            now: options.now.unwrap_or_else(system_clock),
            default_cooldown_ms: options
                .default_cooldown_ms
                .filter(|value| *value > 0)
                .unwrap_or(DEFAULT_MODEL_COOLDOWN_MS),
            max_entries: options
                .max_entries
                .unwrap_or(DEFAULT_MODEL_HEALTH_MAX_ENTRIES)
                .max(1),
        }
    }

    pub fn default_cooldown_ms(&self) -> u64 {
        self.default_cooldown_ms
    }

    /// Record one retryable failure. Returns false when the error is not a
    /// provider/model rate-limit or overload failure and nothing was recorded.
    pub fn record_failure(&self, model: &str, error: impl Into<ModelFailureLike>) -> bool {
        let error = error.into();
        if !is_retryable_model_failure(&error) {
            return false;
        }
        let now = (self.now)();
        let mut state = lock(&self.state);
        let mut record = match state
            .entries
            .iter()
            .position(|record| record.model == model)
        {
            Some(index) => state.entries.remove(index),
            None => {
                self.evict_oldest_if_full(&mut state);
                ModelHealthRecord {
                    model: model.to_string(),
                    consecutive_failures: 0,
                    failure_count: 0,
                    last_failure_at: None,
                    last_failure_code: None,
                    last_failure_status: None,
                    last_success_at: None,
                    cooldown_until: None,
                }
            }
        };
        record.consecutive_failures = record.consecutive_failures.saturating_add(1);
        record.failure_count = record.failure_count.saturating_add(1);
        record.last_failure_at = Some(now);
        record.last_failure_code = error.code.clone();
        record.last_failure_status = error.status;
        let cooldown_ms = error
            .retry_after_ms
            .filter(|value| *value > 0)
            .unwrap_or(self.default_cooldown_ms);
        let cooldown = i64::try_from(cooldown_ms).unwrap_or(i64::MAX);
        record.cooldown_until = Some(now.saturating_add(cooldown));
        state.entries.push(record);
        true
    }

    /// Clear the cooldown and consecutive failure count after a successful turn.
    pub fn record_success(&self, model: &str) {
        let now = (self.now)();
        let mut state = lock(&self.state);
        let mut record = match state
            .entries
            .iter()
            .position(|record| record.model == model)
        {
            Some(index) => state.entries.remove(index),
            None => {
                self.evict_oldest_if_full(&mut state);
                ModelHealthRecord {
                    model: model.to_string(),
                    consecutive_failures: 0,
                    failure_count: 0,
                    last_failure_at: None,
                    last_failure_code: None,
                    last_failure_status: None,
                    last_success_at: None,
                    cooldown_until: None,
                }
            }
        };
        record.consecutive_failures = 0;
        record.cooldown_until = None;
        record.last_success_at = Some(now);
        state.entries.push(record);
    }

    /// True when the model is unknown or its cooldown has elapsed.
    pub fn is_healthy(&self, model: &str) -> bool {
        let state = lock(&self.state);
        let Some(record) = state.entries.iter().find(|record| record.model == model) else {
            return true;
        };
        match record.cooldown_until {
            Some(until) => (self.now)() >= until,
            None => true,
        }
    }

    /// Current health of one tracked model, if it has any recorded outcome.
    pub fn entry(&self, model: &str) -> Option<ModelHealthEntry> {
        let now = (self.now)();
        let state = lock(&self.state);
        state
            .entries
            .iter()
            .find(|record| record.model == model)
            .map(|record| view(record, now))
    }

    /// Remove one tracked model and return its previous health state.
    pub fn reset(&self, model: &str) -> Option<ModelHealthEntry> {
        let now = (self.now)();
        let mut state = lock(&self.state);
        let index = state
            .entries
            .iter()
            .position(|record| record.model == model)?;
        let record = state.entries.remove(index);
        Some(view(&record, now))
    }

    /// Remove every tracked model and return the cleared health entries.
    pub fn reset_all(&self) -> Vec<ModelHealthEntry> {
        let now = (self.now)();
        let mut state = lock(&self.state);
        let mut entries: Vec<ModelHealthEntry> = state
            .entries
            .drain(..)
            .map(|record| view(&record, now))
            .collect();
        sort_entries(&mut entries);
        entries
    }

    /// Read-only snapshot of every tracked model, sorted by model id.
    pub fn snapshot(&self) -> ModelHealthSnapshot {
        let now = (self.now)();
        let state = lock(&self.state);
        let mut entries: Vec<ModelHealthEntry> = state
            .entries
            .iter()
            .map(|record| view(record, now))
            .collect();
        sort_entries(&mut entries);
        ModelHealthSnapshot {
            checked_at: now,
            default_cooldown_ms: self.default_cooldown_ms,
            entries,
        }
    }

    fn evict_oldest_if_full(&self, state: &mut HealthState) {
        if state.entries.len() >= self.max_entries && !state.entries.is_empty() {
            state.entries.remove(0);
        }
    }
}

thread_local! {
    static COLLATOR: CollatorBorrowed<'static> = {
        // Node's `String.prototype.localeCompare()` uses the default ICU
        // (en-US) collation; array order is observable through `/admin/models`.
        Collator::try_new(locale!("en-US").into(), CollatorOptions::default())
            .expect("compiled en-US collation data")
    };
}

fn sort_entries(entries: &mut [ModelHealthEntry]) {
    entries.sort_by(|left, right| {
        COLLATOR.with(|collator| collator.compare(&left.model, &right.model))
    });
}

/// True for provider/model overload and rate-limit failures worth remembering.
pub fn is_retryable_model_failure(error: &ModelFailureLike) -> bool {
    if matches!(
        error.code.as_deref(),
        Some(
            "request_cancelled"
                | "upstream_unauthorized"
                | "event_stream_unavailable"
                | "event_stream_lost"
        )
    ) {
        return false;
    }
    if matches!(error.status, Some(429 | 502 | 503)) {
        return true;
    }
    matches!(
        error.code.as_deref(),
        Some(
            "provider.free-limit"
                | "provider.rate-limit"
                | "provider.unavailable"
                | "overloaded_error"
        )
    )
}

fn view(record: &ModelHealthRecord, now: i64) -> ModelHealthEntry {
    let open = record.cooldown_until.is_some_and(|until| now < until);
    ModelHealthEntry {
        model: record.model.clone(),
        state: if open { "open" } else { "closed" }.to_string(),
        healthy: !open,
        consecutive_failures: record.consecutive_failures,
        failure_count: record.failure_count,
        last_failure_at: record.last_failure_at,
        last_failure_code: record.last_failure_code.clone(),
        last_failure_status: record.last_failure_status,
        last_success_at: record.last_success_at,
        cooldown_until: if open { record.cooldown_until } else { None },
        retry_after_ms: if open {
            record
                .cooldown_until
                .map(|until| until.saturating_sub(now).max(0) as u64)
                .unwrap_or(0)
        } else {
            0
        },
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}
