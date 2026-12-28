//! Bounded usage and cost ledger.
//!
//! Port of `src/usage/ledger.ts`. The default is deliberately in-memory and
//! per replica: an operational accounting view for JSON consumers, not durable
//! billing. No prompt, media, response text or raw credential is retained;
//! callers are bucketed by a non-reversible key fingerprint or `anonymous`.
//!
//! Lifetime totals and breakdowns are kept for the whole process. A bounded ring
//! of recent entries backs windowed queries (`snapshot_window({ sinceMs })`) and
//! the optional JSONL file (`OPENCODE_USAGE_LEDGER_PATH`), which is rewritten
//! atomically after every change and contains fingerprints only. When the ring
//! evicts entries, lifetime totals still include them; a window that reaches
//! into evicted history reports `window.truncated: true`.

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::Config;
use crate::logger::Logger;
use crate::types::{Usage, EMPTY_USAGE};
use crate::util::OrderedMap;

/// Terminal outcome of one admitted turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LedgerOutcome {
    Success,
    Failed,
    Cancelled,
}

impl LedgerOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// One turn as handed to [`UsageLedger::record`].
#[derive(Debug, Clone, PartialEq)]
pub struct UsageLedgerEntry {
    pub outcome: LedgerOutcome,
    pub key_fingerprint: String,
    pub surface: String,
    pub model: String,
    pub usage: Option<Usage>,
    pub cost: Option<f64>,
}

/// Name used by the plan for the input shape of `record`.
pub type UsageEntry = UsageLedgerEntry;

impl UsageLedgerEntry {
    /// Build an entry without token usage or a reported cost.
    pub fn new(
        outcome: LedgerOutcome,
        key_fingerprint: impl Into<String>,
        surface: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            outcome,
            key_fingerprint: key_fingerprint.into(),
            surface: surface.into(),
            model: model.into(),
            usage: None,
            cost: None,
        }
    }

    pub fn with_usage(mut self, usage: Usage) -> Self {
        self.usage = Some(usage);
        self
    }

    pub fn with_cost(mut self, cost: f64) -> Self {
        self.cost = Some(cost);
        self
    }
}

/// Accumulated turn counts, token classes and reported cost.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageTotals {
    pub turns: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    #[serde(serialize_with = "serialize_js_number")]
    pub cost: f64,
    pub cost_reported_turns: u64,
}

/// One buffered ledger entry as exported by `snapshot().recent` and persisted
/// as one JSONL line. `at` is the RFC 3339 form of `atMs`; both come from the
/// ledger clock at `record()` time (or are recomputed from `atMs` on load).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageLedgerRecentEntry {
    pub outcome: LedgerOutcome,
    pub key_fingerprint: String,
    pub surface: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_optional_js_number"
    )]
    pub cost: Option<f64>,
    pub at: String,
    pub at_ms: i64,
}

/// Metadata for a windowed snapshot.
///
/// `entries` counts retained entries inside the window, `retained_entries` is
/// the whole ring size, and `truncated` is true when the ring evicted at least
/// one entry whose timestamp falls inside the requested window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageLedgerWindow {
    pub since_ms: i64,
    pub until_ms: i64,
    pub window_ms: u64,
    pub entries: u64,
    pub retained_entries: u64,
    pub truncated: bool,
}

/// Wire shape of `GET /admin/usage` and [`UsageLedger::snapshot`].
///
/// Without a window the totals cover the ledger's whole lifetime and `recent`
/// holds the bounded ring. With `sinceMs` every aggregate (including `byModel`,
/// `bySurface` and `byKey`) is recomputed from retained entries at or after
/// that timestamp, and `window` describes the filter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageLedgerSnapshot {
    pub started_at: String,
    pub started_at_ms: i64,
    pub totals: UsageTotals,
    pub by_model: OrderedMap<UsageTotals>,
    pub by_surface: OrderedMap<UsageTotals>,
    pub by_key: OrderedMap<UsageTotals>,
    pub recent: Vec<UsageLedgerRecentEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<UsageLedgerWindow>,
}

/// Options for [`UsageLedger::snapshot_window`]. No `since_ms` returns the
/// lifetime snapshot, matching `snapshot({})` in the oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UsageLedgerSnapshotOptions {
    /// Inclusive lower bound in epoch milliseconds. Omit for lifetime totals.
    pub since_ms: Option<i64>,
    /// Reported in `window.windowMs`; defaults to `untilMs - sinceMs`.
    pub window_ms: Option<u64>,
}

/// Injectable clock returning epoch milliseconds.
pub type UsageClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Constructor options for [`UsageLedger::with_options`].
#[derive(Clone, Default)]
pub struct UsageLedgerOptions {
    /// Injectable clock for tests; defaults to the system wall clock.
    pub now: Option<UsageClock>,
    /// Maximum buffered recent entries; defaults to
    /// [`USAGE_LEDGER_MAX_RECENT_ENTRIES`].
    pub max_recent_entries: Option<usize>,
    /// Optional JSONL persistence path. Unset keeps the ledger memory-only.
    pub persist_path: Option<PathBuf>,
    /// Maximum persisted file size in bytes; defaults to
    /// [`USAGE_LEDGER_MAX_FILE_BYTES`].
    pub max_file_bytes: Option<usize>,
    /// Optional logger for persistence-lock warnings.
    pub logger: Option<Logger>,
}

/// Default bound on the recent-entry ring.
pub const USAGE_LEDGER_MAX_RECENT_ENTRIES: usize = 1_024;
/// Default bound on the JSONL file, trimming oldest retained entries first.
pub const USAGE_LEDGER_MAX_FILE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum model buckets in a lifetime or windowed breakdown; further names
/// fold into [`OVERFLOW_BUCKET`].
pub const MAX_MODEL_BUCKETS: usize = 256;
/// Maximum caller-fingerprint buckets; further fingerprints fold into
/// [`OVERFLOW_BUCKET`].
pub const MAX_KEY_BUCKETS: usize = 128;
/// Bucket that receives names beyond a breakdown's cap.
pub const OVERFLOW_BUCKET: &str = "other";

const UNKNOWN_BUCKET: &str = "unknown";
const MAX_KEY_FINGERPRINT_LENGTH: usize = 256;
const MAX_SURFACE_LENGTH: usize = 256;
const MAX_MODEL_LENGTH: usize = 1_024;
/// Largest time value JavaScript's `Date` accepts (milliseconds).
const MAX_JS_DATE_MS: f64 = 8_640_000_000_000_000.0;

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

struct LedgerState {
    started_at_ms: i64,
    totals: UsageTotals,
    by_model: OrderedMap<UsageTotals>,
    by_surface: OrderedMap<UsageTotals>,
    by_key: OrderedMap<UsageTotals>,
    recent: VecDeque<UsageLedgerRecentEntry>,
    dropped_entries: u64,
    last_dropped_at_ms: i64,
}

impl LedgerState {
    fn new(started_at_ms: i64) -> Self {
        Self {
            started_at_ms,
            totals: UsageTotals::default(),
            by_model: OrderedMap::new(),
            by_surface: OrderedMap::new(),
            by_key: OrderedMap::new(),
            recent: VecDeque::new(),
            dropped_entries: 0,
            last_dropped_at_ms: 0,
        }
    }
}

struct UsageLedgerInner {
    state: Mutex<LedgerState>,
    key_budget_resets: Mutex<HashMap<String, i64>>,
    key_budget_baselines: Mutex<HashMap<String, UsageTotals>>,
    persist_generation: AtomicU64,
    last_persisted_generation: Mutex<u64>,
    now: UsageClock,
    max_recent_entries: usize,
    max_file_bytes: usize,
    persist_path: Option<PathBuf>,
    /// True when the existing file could not be read or contains records the
    /// v1 format does not understand. Writes/resets are skipped so the
    /// original bytes survive for rollback or manual repair.
    persistence_locked: bool,
}

/// Bounded usage and cost ledger.
///
/// Cloneable: clones share the same state and persistence path.
#[derive(Clone)]
pub struct UsageLedger {
    inner: Arc<UsageLedgerInner>,
}

impl fmt::Debug for UsageLedger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UsageLedger")
            .field("max_recent_entries", &self.inner.max_recent_entries)
            .field("max_file_bytes", &self.inner.max_file_bytes)
            .field("persist_path", &self.inner.persist_path)
            .finish_non_exhaustive()
    }
}

impl Default for UsageLedger {
    fn default() -> Self {
        Self::with_options(UsageLedgerOptions::default())
    }
}

impl UsageLedger {
    /// Build the production ledger from configuration.
    ///
    /// Mirrors `new UsageLedger({ persistPath: config.usageLedgerPath })`: the
    /// clock is the wall clock and the ring/file bounds are the defaults. The
    /// oracle ledger logs nothing, so `_logger` is accepted for wiring symmetry
    /// and never written to.
    pub fn new(config: impl Borrow<Config>, logger: Logger) -> Self {
        Self::with_options(UsageLedgerOptions {
            persist_path: config.borrow().usage_ledger_path.clone(),
            logger: Some(logger),
            ..UsageLedgerOptions::default()
        })
    }

    /// Build a ledger with explicit clock, bounds and persistence path.
    pub fn with_options(options: UsageLedgerOptions) -> Self {
        let now: UsageClock = options.now.unwrap_or_else(|| Arc::new(system_now_ms));
        let max_recent_entries = options
            .max_recent_entries
            .unwrap_or(USAGE_LEDGER_MAX_RECENT_ENTRIES)
            .max(1);
        let max_file_bytes = options
            .max_file_bytes
            .unwrap_or(USAGE_LEDGER_MAX_FILE_BYTES)
            .max(1);
        let persist_path = options.persist_path;
        let logger = options.logger;
        let mut state = LedgerState::new(now());
        let persistence_locked = persist_path
            .as_ref()
            .map(|path| {
                load_persisted(
                    path,
                    max_file_bytes,
                    max_recent_entries,
                    &mut state,
                    logger.as_ref(),
                )
            })
            .unwrap_or(false);
        if let Some(oldest) = state.recent.front() {
            state.started_at_ms = oldest.at_ms;
        }
        Self {
            inner: Arc::new(UsageLedgerInner {
                state: Mutex::new(state),
                key_budget_resets: Mutex::new(HashMap::new()),
                key_budget_baselines: Mutex::new(HashMap::new()),
                persist_generation: AtomicU64::new(0),
                last_persisted_generation: Mutex::new(0),
                now,
                max_recent_entries,
                max_file_bytes,
                persist_path,
                persistence_locked,
            }),
        }
    }

    /// Current ledger clock in epoch milliseconds (injectable in tests).
    pub fn now(&self) -> i64 {
        (self.inner.now)()
    }

    /// Record one settled turn. Invalid (negative or non-finite) costs are
    /// treated as absent; every valid entry counts one turn.
    pub fn record(&self, entry: UsageLedgerEntry) {
        // Sample the clock while holding the state lock: the oracle is
        // synchronous, so callers can never order a later clock reading before
        // an earlier state mutation.
        let snapshot = {
            let mut state = self.lock_state();
            let at_ms = self.now();
            let recent = UsageLedgerRecentEntry {
                outcome: entry.outcome,
                key_fingerprint: entry.key_fingerprint,
                surface: entry.surface,
                model: entry.model,
                usage: entry.usage,
                cost: valid_cost(entry.cost),
                at: iso_timestamp_from_ms(at_ms),
                at_ms,
            };
            apply_entry(&mut state, recent, self.inner.max_recent_entries);
            self.snapshot_for_persistence(&state)
        };
        if let Some((generation, recent)) = snapshot {
            self.write_snapshot(generation, recent);
        }
    }

    /// Async settlement path: snapshot under the state lock, then perform the
    /// full-file rewrite/fsync on the blocking pool without holding the ledger
    /// mutex or a Tokio worker thread.
    pub async fn record_async(&self, entry: UsageLedgerEntry) {
        let snapshot = {
            let mut state = self.lock_state();
            let at_ms = self.now();
            let recent = UsageLedgerRecentEntry {
                outcome: entry.outcome,
                key_fingerprint: entry.key_fingerprint,
                surface: entry.surface,
                model: entry.model,
                usage: entry.usage,
                cost: valid_cost(entry.cost),
                at: iso_timestamp_from_ms(at_ms),
                at_ms,
            };
            apply_entry(&mut state, recent, self.inner.max_recent_entries);
            self.snapshot_for_persistence(&state)
        };
        if let Some((generation, recent)) = snapshot {
            let ledger = self.clone();
            let _ = tokio::task::spawn_blocking(move || {
                ledger.write_snapshot(generation, recent);
            })
            .await;
        }
    }

    /// Settle a record synchronously in memory while scheduling persistence on
    /// the blocking pool when a Tokio runtime is available. Ordering is guarded
    /// by the snapshot generation, and callers outside a runtime fall back to a
    /// direct write.
    pub fn record_deferred(&self, entry: UsageLedgerEntry) {
        let snapshot = {
            let mut state = self.lock_state();
            let at_ms = self.now();
            let recent = UsageLedgerRecentEntry {
                outcome: entry.outcome,
                key_fingerprint: entry.key_fingerprint,
                surface: entry.surface,
                model: entry.model,
                usage: entry.usage,
                cost: valid_cost(entry.cost),
                at: iso_timestamp_from_ms(at_ms),
                at_ms,
            };
            apply_entry(&mut state, recent, self.inner.max_recent_entries);
            self.snapshot_for_persistence(&state)
        };
        let Some((generation, recent)) = snapshot else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let ledger = self.clone();
                drop(handle.spawn_blocking(move || {
                    ledger.write_snapshot(generation, recent);
                }));
            }
            Err(_) => self.write_snapshot(generation, recent),
        }
    }

    /// Lifetime snapshot: totals, breakdowns and the bounded recent ring.
    pub fn snapshot(&self) -> UsageLedgerSnapshot {
        let state = self.lock_state();
        UsageLedgerSnapshot {
            started_at: iso_timestamp_from_ms(state.started_at_ms),
            started_at_ms: state.started_at_ms,
            totals: state.totals.clone(),
            by_model: snapshot_map(&state.by_model),
            by_surface: snapshot_map(&state.by_surface),
            by_key: snapshot_map(&state.by_key),
            recent: state.recent.iter().cloned().collect(),
            window: None,
        }
    }

    /// Snapshot recomputed from retained entries at or after `since_ms`.
    ///
    /// With `since_ms: None` this is the lifetime snapshot and ignores
    /// `window_ms`, exactly like the oracle's `snapshot({ ... })`.
    pub fn snapshot_window(&self, options: UsageLedgerSnapshotOptions) -> UsageLedgerSnapshot {
        let Some(since_ms) = options.since_ms else {
            return self.snapshot();
        };
        let state = self.lock_state();
        let until_ms = self.now();
        let mut totals = UsageTotals::default();
        let mut by_model = OrderedMap::new();
        let mut by_surface = OrderedMap::new();
        let mut by_key = OrderedMap::new();
        let mut matched = Vec::new();
        for entry in &state.recent {
            if entry.at_ms < since_ms {
                continue;
            }
            add_to_totals(&mut totals, entry);
            bump_bucket(&mut by_model, &entry.model, entry, Some(MAX_MODEL_BUCKETS));
            bump_bucket(&mut by_surface, &entry.surface, entry, None);
            bump_bucket(
                &mut by_key,
                &entry.key_fingerprint,
                entry,
                Some(MAX_KEY_BUCKETS),
            );
            matched.push(entry.clone());
        }
        let default_window_ms = until_ms.saturating_sub(since_ms).max(0) as u64;
        let window = UsageLedgerWindow {
            since_ms,
            until_ms,
            window_ms: options.window_ms.unwrap_or(default_window_ms),
            entries: matched.len() as u64,
            retained_entries: state.recent.len() as u64,
            truncated: state.dropped_entries > 0 && state.last_dropped_at_ms >= since_ms,
        };
        UsageLedgerSnapshot {
            started_at: iso_timestamp_from_ms(state.started_at_ms),
            started_at_ms: state.started_at_ms,
            totals,
            by_model,
            by_surface,
            by_key,
            recent: matched,
            window: Some(window),
        }
    }

    /// Retained recent entries whose timestamp falls within the last
    /// `window_ms` milliseconds (inclusive lower bound `now - window_ms`).
    pub fn recent(&self, window_ms: u64) -> Vec<UsageLedgerRecentEntry> {
        let state = self.lock_state();
        let since_ms = self
            .now()
            .saturating_sub(window_ms.min(i64::MAX as u64) as i64);
        state
            .recent
            .iter()
            .filter(|entry| entry.at_ms >= since_ms)
            .cloned()
            .collect()
    }

    /// Clear lifetime totals, breakdowns, the recent ring and the persisted
    /// file. Returns the number of lifetime turns that were cleared.
    pub fn reset(&self) -> u64 {
        let (cleared, snapshot) = {
            let mut state = self.lock_state();
            let now = self.now();
            let cleared = state.totals.turns;
            *state = LedgerState::new(now);
            self.inner
                .key_budget_resets
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
            self.inner
                .key_budget_baselines
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
            (cleared, self.snapshot_for_persistence(&state))
        };
        if let Some((generation, recent)) = snapshot {
            self.write_snapshot(generation, recent);
        }
        cleared
    }

    /// Async counterpart to [`UsageLedger::reset`] that offloads persistence.
    pub async fn reset_async(&self) -> u64 {
        let (cleared, snapshot) = {
            let mut state = self.lock_state();
            let now = self.now();
            let cleared = state.totals.turns;
            *state = LedgerState::new(now);
            self.inner
                .key_budget_resets
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
            self.inner
                .key_budget_baselines
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
            (cleared, self.snapshot_for_persistence(&state))
        };
        if let Some((generation, recent)) = snapshot {
            let ledger = self.clone();
            let _ = tokio::task::spawn_blocking(move || {
                ledger.write_snapshot(generation, recent);
            })
            .await;
        }
        cleared
    }

    /// Reset budget accounting for one caller without deleting global history.
    ///
    /// Returns the caller's lifetime turn count at reset time. Subsequent
    /// `key_budget_totals` calls count only entries recorded after this reset.
    pub fn reset_key_budget(&self, key_fingerprint: &str) -> u64 {
        let now = self.now();
        let current = self
            .lock_state()
            .by_key
            .get(key_fingerprint)
            .cloned()
            .unwrap_or_default();
        let turns = current.turns;
        self.inner
            .key_budget_resets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key_fingerprint.to_string(), now);
        self.inner
            .key_budget_baselines
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key_fingerprint.to_string(), current);
        turns
    }

    /// Budget totals for one caller, optionally restricted to a rolling window
    /// and/or the caller's last targeted budget reset.
    pub fn key_budget_totals(
        &self,
        key_fingerprint: &str,
        window_ms: Option<u64>,
    ) -> Option<UsageTotals> {
        let now = self.now();
        let reset_at = self
            .inner
            .key_budget_resets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key_fingerprint)
            .copied();
        let baseline = self
            .inner
            .key_budget_baselines
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key_fingerprint)
            .cloned();
        let window_cutoff =
            window_ms.map(|window| now.saturating_sub(window.min(i64::MAX as u64) as i64));
        let reset_inside_window = reset_at
            .zip(window_cutoff)
            .map(|(reset, window)| reset >= window)
            .unwrap_or(window_cutoff.is_none());
        if let Some(baseline) = baseline.filter(|_| reset_inside_window) {
            let state = self.lock_state();
            let current = state
                .by_key
                .get(key_fingerprint)
                .cloned()
                .unwrap_or_default();
            let totals = subtract_totals(&current, &baseline);
            return (!totals_is_zero(&totals)).then_some(totals);
        }
        if window_ms.is_none() && reset_at.is_none() {
            return self.snapshot().by_key.get(key_fingerprint).cloned();
        }
        let state = self.lock_state();
        let mut totals = UsageTotals::default();
        let mut found = false;
        for entry in &state.recent {
            if entry.key_fingerprint != key_fingerprint {
                continue;
            }
            if reset_at.is_some_and(|reset| entry.at_ms <= reset)
                || window_cutoff.is_some_and(|cutoff| entry.at_ms < cutoff)
            {
                continue;
            }
            add_to_totals(&mut totals, entry);
            found = true;
        }
        found.then_some(totals)
    }

    fn lock_state(&self) -> MutexGuard<'_, LedgerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn snapshot_for_persistence(
        &self,
        state: &LedgerState,
    ) -> Option<(u64, Vec<UsageLedgerRecentEntry>)> {
        if self.inner.persistence_locked {
            return None;
        }
        self.inner.persist_path.as_ref()?;
        let generation = self.inner.persist_generation.fetch_add(1, Ordering::SeqCst) + 1;
        Some((generation, state.recent.iter().cloned().collect()))
    }

    fn write_snapshot(&self, generation: u64, recent: Vec<UsageLedgerRecentEntry>) {
        let Some(path) = &self.inner.persist_path else {
            return;
        };
        let mut last = self
            .inner
            .last_persisted_generation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if generation < *last {
            return;
        }
        let contents = serialize_recent(&recent, self.inner.max_file_bytes);
        // Persistence is an operational aid, never a reason to fail a completed
        // turn. The in-memory ledger remains accurate and the next write retries.
        let _ = write_file_atomic(path, &contents);
        *last = generation;
    }
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn valid_cost(cost: Option<f64>) -> Option<f64> {
    cost.filter(|value| value.is_finite() && *value >= 0.0)
}

fn add_to_totals(totals: &mut UsageTotals, entry: &UsageLedgerRecentEntry) {
    let usage = entry.usage.unwrap_or(EMPTY_USAGE);
    totals.turns = totals.turns.saturating_add(1);
    if entry.outcome == LedgerOutcome::Success {
        totals.succeeded = totals.succeeded.saturating_add(1);
    }
    if entry.outcome == LedgerOutcome::Failed {
        totals.failed = totals.failed.saturating_add(1);
    }
    if entry.outcome == LedgerOutcome::Cancelled {
        totals.cancelled = totals.cancelled.saturating_add(1);
    }
    totals.input_tokens = totals.input_tokens.saturating_add(usage.input_tokens);
    totals.output_tokens = totals.output_tokens.saturating_add(usage.output_tokens);
    totals.reasoning_tokens = totals
        .reasoning_tokens
        .saturating_add(usage.reasoning_tokens);
    totals.cache_read_tokens = totals
        .cache_read_tokens
        .saturating_add(usage.cache_read_tokens);
    totals.cache_write_tokens = totals
        .cache_write_tokens
        .saturating_add(usage.cache_write_tokens);
    // Presence, not magnitude: a provider that reports `cost: 0` (common on a
    // free tier) has reported coverage just as much as one that reports a
    // positive amount, and `/admin/usage` must not count the zero as "absent".
    if let Some(cost) = entry.cost {
        if cost.is_finite() && cost >= 0.0 {
            totals.cost += cost;
            totals.cost_reported_turns = totals.cost_reported_turns.saturating_add(1);
        }
    }
}

fn subtract_totals(current: &UsageTotals, baseline: &UsageTotals) -> UsageTotals {
    UsageTotals {
        turns: current.turns.saturating_sub(baseline.turns),
        succeeded: current.succeeded.saturating_sub(baseline.succeeded),
        failed: current.failed.saturating_sub(baseline.failed),
        cancelled: current.cancelled.saturating_sub(baseline.cancelled),
        input_tokens: current.input_tokens.saturating_sub(baseline.input_tokens),
        output_tokens: current.output_tokens.saturating_sub(baseline.output_tokens),
        reasoning_tokens: current
            .reasoning_tokens
            .saturating_sub(baseline.reasoning_tokens),
        cache_read_tokens: current
            .cache_read_tokens
            .saturating_sub(baseline.cache_read_tokens),
        cache_write_tokens: current
            .cache_write_tokens
            .saturating_sub(baseline.cache_write_tokens),
        cost: (current.cost - baseline.cost).max(0.0),
        cost_reported_turns: current
            .cost_reported_turns
            .saturating_sub(baseline.cost_reported_turns),
    }
}

fn totals_is_zero(totals: &UsageTotals) -> bool {
    totals.turns == 0
        && totals.succeeded == 0
        && totals.failed == 0
        && totals.cancelled == 0
        && totals.input_tokens == 0
        && totals.output_tokens == 0
        && totals.reasoning_tokens == 0
        && totals.cache_read_tokens == 0
        && totals.cache_write_tokens == 0
        && totals.cost == 0.0
        && totals.cost_reported_turns == 0
}

fn bump_bucket(
    map: &mut OrderedMap<UsageTotals>,
    raw_key: &str,
    entry: &UsageLedgerRecentEntry,
    limit: Option<usize>,
) {
    let mut key = if raw_key.is_empty() {
        UNKNOWN_BUCKET.to_string()
    } else {
        raw_key.to_string()
    };
    if map.get(&key).is_none() {
        if let Some(limit) = limit {
            if map.len() >= limit {
                key = OVERFLOW_BUCKET.to_string();
            }
        }
        if map.get(&key).is_none() {
            map.insert(key.clone(), UsageTotals::default());
        }
    }
    if let Some(totals) = map.get_mut(&key) {
        add_to_totals(totals, entry);
    }
}

fn snapshot_map(map: &OrderedMap<UsageTotals>) -> OrderedMap<UsageTotals> {
    OrderedMap::from_entries(
        map.iter()
            .map(|(key, totals)| (key.to_string(), totals.clone())),
    )
}

fn apply_entry(state: &mut LedgerState, entry: UsageLedgerRecentEntry, max_recent_entries: usize) {
    add_to_totals(&mut state.totals, &entry);
    bump_bucket(
        &mut state.by_model,
        &entry.model,
        &entry,
        Some(MAX_MODEL_BUCKETS),
    );
    bump_bucket(&mut state.by_surface, &entry.surface, &entry, None);
    bump_bucket(
        &mut state.by_key,
        &entry.key_fingerprint,
        &entry,
        Some(MAX_KEY_BUCKETS),
    );
    state.recent.push_back(entry);
    while state.recent.len() > max_recent_entries {
        let Some(dropped) = state.recent.pop_front() else {
            break;
        };
        state.dropped_entries = state.dropped_entries.saturating_add(1);
        state.last_dropped_at_ms = state.last_dropped_at_ms.max(dropped.at_ms);
    }
}

fn utf16_len(value: &str) -> usize {
    value.encode_utf16().count()
}

fn parse_usage(value: &Value) -> Option<Usage> {
    let map = value.as_object()?;
    let field = |name: &str| -> Option<u64> {
        let candidate = map.get(name)?.as_f64()?;
        if !candidate.is_finite() || candidate < 0.0 || candidate.fract() != 0.0 {
            return None;
        }
        // `u64::MAX as f64` rounds up to 2^64, which would let exactly 2^64
        // through and silently saturate to `u64::MAX`; reject that boundary.
        if candidate >= 18_446_744_073_709_551_616.0 {
            return None;
        }
        Some(candidate as u64)
    };
    Some(Usage {
        input_tokens: field("inputTokens")?,
        output_tokens: field("outputTokens")?,
        reasoning_tokens: field("reasoningTokens")?,
        cache_read_tokens: field("cacheReadTokens")?,
        cache_write_tokens: field("cacheWriteTokens")?,
        total_tokens: field("totalTokens")?,
    })
}

fn parse_persisted_entry(value: &Value) -> Option<UsageLedgerRecentEntry> {
    let map = value.as_object()?;
    let outcome = match map.get("outcome")?.as_str()? {
        "success" => LedgerOutcome::Success,
        "failed" => LedgerOutcome::Failed,
        "cancelled" => LedgerOutcome::Cancelled,
        _ => return None,
    };
    let key_fingerprint = map.get("keyFingerprint")?.as_str()?;
    if utf16_len(key_fingerprint) > MAX_KEY_FINGERPRINT_LENGTH {
        return None;
    }
    let surface = map.get("surface")?.as_str()?;
    if utf16_len(surface) > MAX_SURFACE_LENGTH {
        return None;
    }
    let model = map.get("model")?.as_str()?;
    if utf16_len(model) > MAX_MODEL_LENGTH {
        return None;
    }
    let at_ms_value = map.get("atMs")?.as_f64()?;
    if !at_ms_value.is_finite() || at_ms_value < 0.0 || at_ms_value > MAX_JS_DATE_MS {
        return None;
    }
    let at_ms = at_ms_value.trunc() as i64;
    let usage = match map.get("usage") {
        None => None,
        Some(value) => Some(parse_usage(value)?),
    };
    let cost = match map.get("cost") {
        None => None,
        Some(value) => {
            let candidate = value.as_f64()?;
            if !candidate.is_finite() || candidate < 0.0 {
                return None;
            }
            Some(candidate)
        }
    };
    Some(UsageLedgerRecentEntry {
        outcome,
        key_fingerprint: key_fingerprint.to_string(),
        surface: surface.to_string(),
        model: model.to_string(),
        usage,
        cost,
        at: iso_timestamp_from_ms(at_ms),
        at_ms,
    })
}

fn is_blank_line(line: &str) -> bool {
    line.trim_matches(|character: char| character.is_whitespace() || character == '\u{feff}')
        .is_empty()
}

fn load_persisted(
    path: &Path,
    max_file_bytes: usize,
    max_recent_entries: usize,
    state: &mut LedgerState,
    logger: Option<&Logger>,
) -> bool {
    let raw = match read_tail_bounded(path, max_file_bytes) {
        TailRead::Missing => return false,
        TailRead::Error(error) => {
            if let Some(logger) = logger {
                logger.warn(
                    crate::logger::LogFields::new().string("err", error.to_string()),
                    "could not read usage ledger file; preserving it and disabling persistence",
                );
            }
            return true;
        }
        TailRead::Ok(raw) => raw,
    };
    let mut invalid = false;
    let mut first_line = true;
    for line in raw.text.split('\n') {
        let is_first_line = first_line;
        first_line = false;
        if is_blank_line(line) {
            continue;
        }
        match serde_json::from_str::<Value>(line)
            .ok()
            .and_then(|parsed| parse_persisted_entry(&parsed))
        {
            Some(entry) => apply_entry(state, entry, max_recent_entries),
            None => {
                // A bounded tail read can start mid-line; that deliberately
                // truncated first fragment is not evidence of corruption.
                if !(is_first_line && raw.truncated_prefix) {
                    invalid = true;
                }
            }
        }
    }
    if invalid {
        if let Some(logger) = logger {
            logger.warn(
                crate::logger::LogFields::new(),
                "usage ledger file contains invalid or unknown records; preserving it and disabling persistence",
            );
        }
        return true;
    }
    false
}

fn serialize_recent(recent: &[UsageLedgerRecentEntry], max_file_bytes: usize) -> String {
    let mut lines: Vec<(String, usize)> = Vec::with_capacity(recent.len());
    for entry in recent {
        if let Ok(line) = serde_json::to_string(entry) {
            let bytes = line.len() + 1;
            lines.push((line, bytes));
        }
    }
    // Prefer the newest entries when the file cap is tight, then restore
    // chronological order for the next load.
    let mut selected: Vec<String> = Vec::new();
    let mut total = 0usize;
    for (line, bytes) in lines.iter().rev() {
        if *bytes > max_file_bytes - total {
            continue;
        }
        selected.push(line.clone());
        total += bytes;
    }
    selected.reverse();
    if selected.is_empty() {
        String::new()
    } else {
        let mut out = selected.join("\n");
        out.push('\n');
        out
    }
}

struct TailContent {
    text: String,
    /// The file was larger than the cap, so the first line of `text` may be a
    /// fragment cut by the seek offset.
    truncated_prefix: bool,
}

enum TailRead {
    Missing,
    Error(std::io::Error),
    Ok(TailContent),
}

/// Read at most the last `max_bytes` of a file, distinguishing an absent file
/// from an unreadable one.
fn read_tail_bounded(path: &Path, max_bytes: usize) -> TailRead {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return TailRead::Missing,
        Err(error) => return TailRead::Error(error),
    };
    let metadata = match file.metadata() {
        Ok(metadata) => metadata,
        Err(error) => return TailRead::Error(error),
    };
    let size = metadata.len();
    let max_bytes = max_bytes as u64;
    let start = size.saturating_sub(max_bytes);
    let length = (size - start) as usize;
    let mut truncated_prefix = false;
    if start > 0 {
        if let Err(error) = file.seek(SeekFrom::Start(start - 1)) {
            return TailRead::Error(error);
        }
        let mut previous = [0u8; 1];
        let mut read = 0usize;
        while read == 0 {
            match file.read(&mut previous) {
                Ok(0) => {
                    return TailRead::Error(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "file ended before the bounded tail offset",
                    ));
                }
                Ok(_) => read = 1,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return TailRead::Error(error),
            }
        }
        truncated_prefix = previous[0] != b'\n';
        if let Err(error) = file.seek(SeekFrom::Start(start)) {
            return TailRead::Error(error);
        }
    }
    let mut buffer = vec![0u8; length];
    let mut offset = 0usize;
    while offset < length {
        match file.read(&mut buffer[offset..]) {
            Ok(0) => break,
            Ok(read) => offset += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return TailRead::Error(error),
        }
    }
    TailRead::Ok(TailContent {
        text: String::from_utf8_lossy(&buffer[..offset]).into_owned(),
        truncated_prefix,
    })
}

/// Write a file atomically: temp file in the same directory, fsync, rename.
/// The temp name carries pid, a per-process counter and random bytes so two
/// processes never share a temp path; the rename is the only visible update.
fn write_file_atomic(file_path: &Path, contents: &str) -> std::io::Result<()> {
    let parent = file_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let basename = file_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "usage.jsonl".to_string());
    let counter = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed) + 1;
    let random = uuid::Uuid::new_v4().simple().to_string();
    let suffix = &random[..8];
    let temp_path = parent.join(format!(
        ".{basename}.{}.{counter}.{suffix}.tmp",
        std::process::id()
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    // A failed open means no temp file of ours exists; never unlink a path we
    // did not create (for example a colliding pre-existing entry).
    let file = options.open(&temp_path)?;
    let result = write_temp_and_rename(file, &temp_path, file_path, contents);
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result
}

fn write_temp_and_rename(
    mut file: File,
    temp_path: &Path,
    file_path: &Path,
    contents: &str,
) -> std::io::Result<()> {
    file.write_all(contents.as_bytes())?;
    file.sync_all()?;
    drop(file);
    fs::rename(temp_path, file_path)
}

fn serialize_js_number<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if *value == 0.0 {
        return serializer.serialize_i64(0);
    }
    // Keep integral values in JS's integer spelling (`0.1`, `1`, not `1.0`).
    if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_992.0 {
        return serializer.serialize_i64(*value as i64);
    }
    serializer.serialize_f64(*value)
}

fn serialize_optional_js_number<S>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        Some(number) => serialize_js_number(number, serializer),
        None => serializer.serialize_none(),
    }
}

fn iso_timestamp_from_ms(at_ms: i64) -> String {
    const MILLIS_PER_DAY: i64 = 86_400_000;
    let days = at_ms.div_euclid(MILLIS_PER_DAY);
    let millis_of_day = at_ms.rem_euclid(MILLIS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let hour = millis_of_day / 3_600_000;
    let minute = (millis_of_day % 3_600_000) / 60_000;
    let second = (millis_of_day % 60_000) / 1_000;
    let milliseconds = millis_of_day % 1_000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{milliseconds:03}Z")
}

/// Howard Hinnant's civil-from-days conversion (days since 1970-01-01).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month as u32, day as u32)
}
