//! Sticky session cache and persisted-state compatibility.
//!
//! Port of `src/upstream/sessions.ts`. OpenAI and Anthropic clients resend the
//! full conversation on every request, so reusing the upstream OpenCode session
//! that already holds a matching prefix avoids replaying the transcript. The
//! persisted envelope (`{version, fingerprint, records}`) is byte-compatible
//! with the Node implementation: a v1 `sessions.json` written by Node loads in
//! Rust and the other way around, and a foreign fingerprint is ignored.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::errors::ApiError;
use crate::logger::{LogFields, Logger};
use crate::metrics::Metrics;
use crate::types::internal::{InternalMessage, ToolDefinition};
use crate::upstream::client::OpencodeClient;
use crate::upstream::health::{system_clock, Clock};
use crate::CancelToken;

/// Maximum number of cached sessions sharing one conversation root.
pub const MAX_CANDIDATES_PER_ROOT: usize = 4;

/// Version of the persisted `sessions.json` envelope.
pub const PERSIST_VERSION: u64 = 1;

/// Sentinel for a record whose permission profile is unknown.
pub const UNKNOWN_PERMISSION_PROFILE: &str = "unknown";

/// Sentinel for a record whose tool fingerprint is unknown.
pub const UNKNOWN_TOOLS_HASH: &str = "unknown";

/// Default interval of the background sweeper.
pub const DEFAULT_SWEEP_INTERVAL_MS: u64 = 60_000;

/// Default debounce window for persisted writes.
pub const DEFAULT_SAVE_DEBOUNCE_MS: u64 = 1_000;

/// Maximum pre-registration eviction ids retained for a late `on_evict()`
/// observer. Upstream deletion already happens through the constructor's sink;
/// anything beyond this cap is only not replayed to an observer attached later.
pub const MAX_PENDING_EVICTIONS: usize = 1_024;

const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

/// Clock used for timestamps and expiry checks; production is `Date.now()`.
pub type SessionClock = Clock;

static SERIALISED_CHARACTERS: AtomicU64 = AtomicU64::new(0);

/// Counters for the prefix/whole-conversation digest work.
///
/// The oracle exposes a mutable process-global `sessionHashStats` object, reported
/// by `/admin/status` as `serialisedCharacters`. The count is therefore one
/// process-global atomic shared by every worker thread, not a per-thread value.
#[derive(Debug, Clone, Copy, Default)]
pub struct SessionHashStats;

impl SessionHashStats {
    /// Characters fed into conversation digests since startup (or the last reset).
    pub fn serialised_characters(&self) -> u64 {
        SERIALISED_CHARACTERS.load(Ordering::SeqCst)
    }

    /// Reset the counter (test helper).
    pub fn reset(&self) {
        SERIALISED_CHARACTERS.store(0, Ordering::SeqCst);
    }

    /// Add serialised characters to the counter.
    pub fn add(&self, characters: usize) {
        SERIALISED_CHARACTERS.fetch_add(characters as u64, Ordering::SeqCst);
    }
}

/// Process-wide accessor mirroring the oracle's `sessionHashStats` object.
pub static SESSION_HASH_STATS: SessionHashStats = SessionHashStats;

/// Shared accessor for [`SESSION_HASH_STATS`].
pub fn session_hash_stats() -> &'static SessionHashStats {
    &SESSION_HASH_STATS
}

/// One cached upstream session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionRecord {
    pub key: String,
    pub session_id: String,
    pub model: String,
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    pub permission_profile: String,
    pub tools_hash: String,
    pub delivered_count: u64,
    pub prefix_hash: String,
    pub created_at: i64,
    pub last_used_at: i64,
    pub busy: bool,
    #[serde(default)]
    pub possible_leftovers: bool,
    #[serde(default)]
    pub last_message_ids: Vec<String>,
    pub reused_count: u64,
}

/// Input to [`SessionStore::acquire`] and [`SessionStore::commit`].
#[derive(Debug, Clone, Default)]
pub struct AcquireInput {
    /// Explicit conversation key (`x-conversation-id`); derived when absent.
    pub conversation_key: Option<String>,
    pub canonical_model: String,
    pub agent: String,
    pub variant: Option<String>,
    pub messages: Vec<InternalMessage>,
    /// Fingerprint of the tool definitions, so sessions are not shared across
    /// tool sets.
    pub tools_hash: String,
    /// Permission profile the session needs.
    pub permission_profile: String,
    /// Skip every cached candidate while keeping the conversation key.
    pub fresh: bool,
    /// Commit metadata: the previous turn ended before the upstream terminal,
    /// so the next reuse must guard against late frames.
    pub possible_leftovers: Option<bool>,
    /// Commit metadata: assistant message ids observed in the turn.
    pub last_message_ids: Option<Vec<String>>,
}

/// Why [`SessionStore::acquire`] reused or refused a cached session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AcquireReason {
    CacheDisabled,
    EmptyConversation,
    ForcedFresh,
    NoRecord,
    PrefixMatch,
    SessionBusy,
    ModelOrAgentChanged,
    PermissionProfileChanged,
    ToolSetChanged,
    ConversationShrank,
    PrefixMismatch,
}

impl AcquireReason {
    /// Metrics label spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CacheDisabled => "cache-disabled",
            Self::EmptyConversation => "empty-conversation",
            Self::ForcedFresh => "forced-fresh",
            Self::NoRecord => "no-record",
            Self::PrefixMatch => "prefix-match",
            Self::SessionBusy => "session-busy",
            Self::ModelOrAgentChanged => "model-or-agent-changed",
            Self::PermissionProfileChanged => "permission-profile-changed",
            Self::ToolSetChanged => "tool-set-changed",
            Self::ConversationShrank => "conversation-shrank",
            Self::PrefixMismatch => "prefix-mismatch",
        }
    }
}

impl fmt::Display for AcquireReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Result of one [`SessionStore::acquire`] decision.
#[derive(Debug, Clone, PartialEq)]
pub struct AcquireResult {
    pub session_id: Option<String>,
    pub reused: bool,
    /// Messages that still need to be delivered upstream.
    pub pending: Vec<InternalMessage>,
    /// All messages of this request, in order.
    pub messages: Vec<InternalMessage>,
    pub key: String,
    pub reason: AcquireReason,
    /// Present when the reused record may still have frames in flight upstream.
    pub possible_leftovers: bool,
    /// Assistant ids belonging to the previous turn of a reused record.
    pub last_message_ids: Vec<String>,
}

impl AcquireResult {
    /// Alias matching the oracle's `previousMessageIds`.
    pub fn previous_message_ids(&self) -> &[String] {
        &self.last_message_ids
    }
}

/// Test/time hooks for [`SessionStore`].
#[derive(Clone, Default)]
pub struct SessionStoreOptions {
    /// Deterministic clock for timestamps, TTL checks and persisted expiry.
    pub now: Option<SessionClock>,
    /// Override the 1 000 ms persistence debounce (tests only).
    pub save_debounce_ms: Option<u64>,
}

/// Best-effort upstream deletion sink used when a session is evicted.
///
/// `OpencodeClient` is the production implementation; `()` is a no-op and
/// tests can record ids without any network.
#[async_trait]
pub trait SessionEvictionSink: Send + Sync {
    async fn delete_session(&self, session_id: &str) -> Result<(), ApiError>;
}

#[async_trait]
impl SessionEvictionSink for OpencodeClient {
    async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        OpencodeClient::delete_session(self, session_id).await
    }
}

#[async_trait]
impl SessionEvictionSink for () {
    async fn delete_session(&self, _session_id: &str) -> Result<(), ApiError> {
        Ok(())
    }
}

#[async_trait]
impl<T: SessionEvictionSink + ?Sized> SessionEvictionSink for Arc<T> {
    async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        (**self).delete_session(session_id).await
    }
}

type EvictHandler = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Default)]
struct EvictionState {
    handler: Option<EvictHandler>,
    pending: VecDeque<String>,
    pre_registration: bool,
}

/// Delivers evictions to the optional observer and to the async deletion sink.
///
/// Upstream deletion is sink-owned and fire-and-forget, so eviction never blocks
/// request handling and never depends on an observer being installed. Like the
/// oracle, evictions that happen while the constructor loads persisted state
/// (load-time expiry and trimming) are queued up to [`MAX_PENDING_EVICTIONS`] and
/// replayed when `on_evict()` arrives. Runtime evictions are only delivered to an
/// observer that was already registered; with no observer they retain nothing.
struct EvictionNotifier {
    sink: Arc<dyn SessionEvictionSink>,
    state: Mutex<EvictionState>,
    deferred_deletions: Mutex<Vec<String>>,
}

impl EvictionNotifier {
    fn lock_state(&self) -> MutexGuard<'_, EvictionState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn set_pre_registration(&self, value: bool) {
        self.lock_state().pre_registration = value;
    }

    fn notify(&self, session_id: &str) {
        self.spawn_delete(session_id);
        let handler = {
            let mut state = self.lock_state();
            match state.handler.clone() {
                Some(handler) => Some(handler),
                None => {
                    if state.pre_registration && state.pending.len() < MAX_PENDING_EVICTIONS {
                        state.pending.push_back(session_id.to_string());
                    }
                    None
                }
            }
        };
        if let Some(handler) = handler {
            invoke_handler(&handler, session_id);
        }
    }

    fn pending_count(&self) -> usize {
        self.lock_state().pending.len()
    }

    fn on_evict<F>(&self, handler: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        let handler: EvictHandler = Arc::new(handler);
        let pending: Vec<String> = {
            let mut state = self.lock_state();
            state.handler = Some(handler.clone());
            state.pending.drain(..).collect()
        };
        for session_id in pending {
            invoke_handler(&handler, &session_id);
        }
        self.flush_deferred();
    }

    fn spawn_delete(&self, session_id: &str) {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let sink = self.sink.clone();
                let session_id = session_id.to_string();
                handle.spawn(async move {
                    let _ = sink.delete_session(&session_id).await;
                });
            }
            Err(_) => self
                .deferred_deletions
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(session_id.to_string()),
        }
    }

    fn flush_deferred(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let deferred: Vec<String> = {
            let mut queue = self
                .deferred_deletions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut *queue)
        };
        for session_id in deferred {
            self.spawn_delete(&session_id);
        }
    }
}

fn invoke_handler(handler: &EvictHandler, session_id: &str) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handler(session_id)));
    // Eviction hooks must never break request handling.
    drop(result);
}

#[derive(Debug, Clone)]
struct StoredRecord {
    record: SessionRecord,
    /// `restoreRecord()` builds the object in a different property order than
    /// `commit()`; persisting preserves that order like `JSON.stringify` does.
    restored_order: bool,
}

#[derive(Default)]
struct OrderedBuckets {
    map: HashMap<String, Vec<StoredRecord>>,
    order: Vec<String>,
}

impl OrderedBuckets {
    fn get(&self, key: &str) -> Option<&Vec<StoredRecord>> {
        self.map.get(key)
    }

    fn get_mut(&mut self, key: &str) -> Option<&mut Vec<StoredRecord>> {
        self.map.get_mut(key)
    }

    fn insert(&mut self, key: String, records: Vec<StoredRecord>) {
        if records.is_empty() {
            self.remove_key(&key);
            return;
        }
        if !self.map.contains_key(&key) {
            self.order.push(key.clone());
        }
        self.map.insert(key, records);
    }

    fn replace_existing(&mut self, key: &str, records: Vec<StoredRecord>) {
        if records.is_empty() {
            self.remove_key(key);
        } else if self.map.contains_key(key) {
            self.map.insert(key.to_string(), records);
        } else {
            self.insert(key.to_string(), records);
        }
    }

    fn remove_key(&mut self, key: &str) {
        if self.map.remove(key).is_some() {
            self.order.retain(|existing| existing != key);
        }
    }

    fn push_record(&mut self, key: &str, record: StoredRecord) {
        if !self.map.contains_key(key) {
            self.order.push(key.to_string());
        }
        self.map.entry(key.to_string()).or_default().push(record);
    }

    fn values_in_order(&self) -> impl Iterator<Item = &Vec<StoredRecord>> {
        self.order.iter().filter_map(|key| self.map.get(key))
    }
}

#[derive(Default)]
struct StoreState {
    buckets: OrderedBuckets,
    entry_count: usize,
}

impl StoreState {
    fn publish_gauges(&self, metrics: &Metrics) {
        let mut busy = 0u64;
        for key in &self.buckets.order {
            if let Some(bucket) = self.buckets.map.get(key) {
                for stored in bucket {
                    if stored.record.busy {
                        busy += 1;
                    }
                }
            }
        }
        metrics
            .session_cache
            .set(&[("state", "entries")], self.entry_count as f64);
        metrics.session_cache.set(&[("state", "busy")], busy as f64);
    }

    fn oldest_evictable(&self) -> Option<(String, String)> {
        let mut oldest: Option<(&SessionRecord, &str)> = None;
        for stored in self
            .buckets
            .values_in_order()
            .flat_map(|bucket| bucket.iter())
        {
            if stored.record.busy {
                continue;
            }
            if oldest.is_none_or(|(current, _)| stored.record.last_used_at < current.last_used_at) {
                oldest = Some((&stored.record, stored.record.key.as_str()));
            }
        }
        oldest.map(|(record, _)| (record.key.clone(), record.session_id.clone()))
    }

    fn evict_if_needed(&mut self, max_entries: u64, notifier: &EvictionNotifier) {
        let mut overflow = self.entry_count as i128 - max_entries as i128;
        while overflow > 0 {
            let Some((key, session_id)) = self.oldest_evictable() else {
                break;
            };
            self.remove_record(&key, &session_id, notifier);
            overflow -= 1;
        }
    }

    fn remove_record(&mut self, key: &str, session_id: &str, notifier: &EvictionNotifier) {
        let Some(candidates) = self.buckets.get(key) else {
            return;
        };
        let before = candidates.len();
        let remaining: Vec<StoredRecord> = candidates
            .iter()
            .filter(|stored| stored.record.session_id != session_id)
            .cloned()
            .collect();
        let removed = before - remaining.len();
        self.entry_count = self.entry_count.saturating_sub(removed);
        self.buckets.replace_existing(key, remaining);
        notifier.notify(session_id);
    }

    /// Flattened records in insertion order (before the `lastUsedAt` sort).
    fn flat_stored(&self) -> Vec<StoredRecord> {
        self.buckets
            .values_in_order()
            .flat_map(|bucket| bucket.iter().cloned())
            .collect()
    }

    fn sorted_stored(&self) -> Vec<StoredRecord> {
        let mut flat = self.flat_stored();
        flat.sort_by_key(|stored| std::cmp::Reverse(stored.record.last_used_at));
        flat
    }
}

#[derive(Default)]
struct SaveScheduler {
    armed: bool,
    handle: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct SweeperState {
    token: Option<CancelToken>,
    handle: Option<JoinHandle<()>>,
}

struct Inner {
    config: Config,
    metrics: Metrics,
    log: Logger,
    clock: SessionClock,
    notifier: EvictionNotifier,
    state: tokio::sync::Mutex<StoreState>,
    scheduler: Mutex<SaveScheduler>,
    sweeper: Mutex<SweeperState>,
    save_sequence: AtomicU64,
    save_lock: tokio::sync::Mutex<()>,
    save_debounce_ms: u64,
    /// Set when the existing persisted file cannot be read or is not a known
    /// v1 envelope. Writes are skipped for the store's lifetime so the
    /// original bytes stay available for rollback/inspection.
    persist_locked: bool,
}

/// Sticky session cache with an async, cloneable handle.
#[derive(Clone)]
pub struct SessionStore {
    inner: Arc<Inner>,
}

impl SessionStore {
    /// Build a store with the production clock and debounce.
    pub fn new<C>(config: Config, client: C, metrics: Metrics, logger: Logger) -> Self
    where
        C: SessionEvictionSink + 'static,
    {
        Self::with_options(
            config,
            client,
            metrics,
            logger,
            SessionStoreOptions::default(),
        )
    }

    /// Build a store with test/time overrides.
    pub fn with_options<C>(
        config: Config,
        client: C,
        metrics: Metrics,
        logger: Logger,
        options: SessionStoreOptions,
    ) -> Self
    where
        C: SessionEvictionSink + 'static,
    {
        let sink: Arc<dyn SessionEvictionSink> = Arc::new(client);
        let notifier = EvictionNotifier {
            sink,
            state: Mutex::new(EvictionState::default()),
            deferred_deletions: Mutex::new(Vec::new()),
        };
        let clock = options.now.unwrap_or_else(system_clock);
        let save_debounce_ms = options.save_debounce_ms.unwrap_or(DEFAULT_SAVE_DEBOUNCE_MS);
        let mut state = StoreState::default();
        let mut persist_locked = false;
        if config.session_persist {
            notifier.set_pre_registration(true);
            persist_locked = load_persisted(&config, &logger, (clock)(), &notifier, &mut state);
            notifier.set_pre_registration(false);
        }
        state.publish_gauges(&metrics);
        Self {
            inner: Arc::new(Inner {
                config,
                metrics,
                log: logger,
                clock,
                notifier,
                state: tokio::sync::Mutex::new(state),
                scheduler: Mutex::new(SaveScheduler::default()),
                sweeper: Mutex::new(SweeperState::default()),
                save_sequence: AtomicU64::new(0),
                save_lock: tokio::sync::Mutex::new(()),
                save_debounce_ms,
                persist_locked,
            }),
        }
    }

    /// Register the optional eviction observer.
    ///
    /// Upstream deletion is already performed best-effort by the constructor's
    /// [`SessionEvictionSink`]; this hook is notification only. Load-time
    /// evictions recorded before this call are replayed immediately (up to
    /// [`MAX_PENDING_EVICTIONS`]). Register before runtime evictions if they must
    /// be observed: with no observer installed, runtime evictions retain no ids.
    pub fn on_evict<F>(&self, handler: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        self.inner.notifier.on_evict(handler);
    }

    /// Number of pre-registration eviction ids currently queued for a late
    /// observer. Runtime evictions never grow this queue; load-time entries are
    /// capped at [`MAX_PENDING_EVICTIONS`].
    pub fn pending_eviction_count(&self) -> usize {
        self.inner.notifier.pending_count()
    }

    /// Start the background TTL sweeper; repeated calls are no-ops.
    pub fn start_sweeper(&self, interval: Duration) {
        let mut sweeper = self
            .inner
            .sweeper
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if sweeper.handle.is_some() {
            return;
        }
        let interval = if interval.is_zero() {
            Duration::from_millis(1)
        } else {
            interval
        };
        let token = CancelToken::new();
        let child = token.child_token();
        let store = self.clone();
        let handle = tokio::spawn(async move {
            let start = tokio::time::Instant::now() + interval;
            let mut ticker = tokio::time::interval_at(start, interval);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let now = (store.inner.clock)();
                        store.sweep(Some(now)).await;
                    }
                    _ = child.cancelled() => break,
                }
            }
        });
        sweeper.token = Some(token);
        sweeper.handle = Some(handle);
    }

    /// Stop timers and flush the persisted cache synchronously.
    pub async fn stop(&self) {
        self.inner.notifier.flush_deferred();
        let (token, sweeper) = {
            let mut sweeper = self
                .inner
                .sweeper
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            (sweeper.token.take(), sweeper.handle.take())
        };
        if let Some(token) = token {
            token.cancel();
        }
        if let Some(handle) = sweeper {
            handle.abort();
            let _ = handle.await;
        }
        let timer = {
            let mut scheduler = self
                .inner
                .scheduler
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            scheduler.armed = false;
            scheduler.handle.take()
        };
        if let Some(handle) = timer {
            handle.abort();
            let _ = handle.await;
        }
        if self.inner.config.session_persist {
            self.save_internal().await;
        }
    }

    /// Total number of cached sessions.
    pub async fn size(&self) -> usize {
        self.inner.notifier.flush_deferred();
        self.inner.state.lock().await.entry_count
    }

    /// Snapshot of the cached records, newest `lastUsedAt` first.
    pub async fn list(&self) -> Vec<SessionRecord> {
        self.inner.notifier.flush_deferred();
        let state = self.inner.state.lock().await;
        state
            .sorted_stored()
            .into_iter()
            .map(|stored| stored.record)
            .collect()
    }

    /// True when this conversation key has at least one cached record.
    pub async fn has(&self, key: &str) -> bool {
        self.inner.notifier.flush_deferred();
        let state = self.inner.state.lock().await;
        state
            .buckets
            .get(key)
            .map(|bucket| !bucket.is_empty())
            .unwrap_or(false)
    }

    /// Decide whether an existing upstream session can serve this request.
    pub async fn acquire(&self, input: &AcquireInput) -> AcquireResult {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let key = input
            .conversation_key
            .clone()
            .unwrap_or_else(|| derive_key(input));
        let messages = &input.messages;

        if !inner.config.session_cache_enabled {
            return fresh_result(key, messages, AcquireReason::CacheDisabled, messages);
        }
        if messages.is_empty() {
            return fresh_result(key, messages, AcquireReason::EmptyConversation, messages);
        }
        if input.fresh {
            return fresh_result(key, messages, AcquireReason::ForcedFresh, messages);
        }

        loop {
            // Snapshot candidate metadata under the lock, then hash outside it
            // so a large conversation never blocks unrelated cache operations.
            let candidates = {
                let state = inner.state.lock().await;
                let Some(candidates) = state.buckets.get(&key) else {
                    return fresh_result(key, messages, AcquireReason::NoRecord, messages);
                };
                if candidates.is_empty() {
                    return fresh_result(key, messages, AcquireReason::NoRecord, messages);
                }
                candidates.clone()
            };

            let mut delivered_counts: Vec<usize> = candidates
                .iter()
                .filter(|stored| {
                    let record = &stored.record;
                    !record.busy
                        && record.model == input.canonical_model
                        && record.agent == input.agent
                        && record.variant.as_deref() == input.variant.as_deref()
                        && record.permission_profile == input.permission_profile
                        && record.tools_hash == input.tools_hash
                        && record.delivered_count <= messages.len() as u64
                })
                .map(|stored| stored.record.delivered_count as usize)
                .collect();
            delivered_counts.sort_unstable();
            delivered_counts.dedup();

            let mut verified: HashMap<usize, String> = HashMap::new();
            if !delivered_counts.is_empty() {
                let mut hash = Sha256::new();
                hash.update(b"[");
                let mut serialised = 0usize;
                for count in delivered_counts {
                    serialised = hash_feed_range(&mut hash, messages, serialised, count);
                    let mut copy = hash.clone();
                    copy.update(b"]");
                    verified.insert(count, hex::encode(copy.finalize()));
                }
            }

            let mut saw_busy = false;
            let mut saw_model_change = false;
            let mut saw_permission_change = false;
            let mut saw_tool_change = false;
            let mut saw_shrink = false;
            let mut found: Option<FoundCandidate> = None;

            for (index, stored) in candidates.iter().enumerate() {
                let record = &stored.record;
                if record.busy {
                    saw_busy = true;
                    continue;
                }
                if record.model != input.canonical_model
                    || record.agent != input.agent
                    || record.variant.as_deref() != input.variant.as_deref()
                {
                    saw_model_change = true;
                    continue;
                }
                if record.permission_profile != input.permission_profile {
                    saw_permission_change = true;
                    continue;
                }
                if record.tools_hash != input.tools_hash {
                    saw_tool_change = true;
                    continue;
                }
                if record.delivered_count > messages.len() as u64 {
                    saw_shrink = true;
                    continue;
                }
                let count = record.delivered_count as usize;
                if verified.get(&count) != Some(&record.prefix_hash) {
                    continue;
                }
                let skip = messages[count..]
                    .iter()
                    .take_while(|message| {
                        message.role == crate::types::internal::MessageRole::Assistant
                    })
                    .count();
                if count + skip >= messages.len() {
                    continue;
                }
                found = Some(FoundCandidate {
                    index,
                    count,
                    skip,
                    session_id: record.session_id.clone(),
                    prefix_hash: record.prefix_hash.clone(),
                });
                break;
            }

            let Some(found) = found else {
                let reason = if saw_busy {
                    AcquireReason::SessionBusy
                } else if saw_model_change {
                    AcquireReason::ModelOrAgentChanged
                } else if saw_permission_change {
                    AcquireReason::PermissionProfileChanged
                } else if saw_tool_change {
                    AcquireReason::ToolSetChanged
                } else if saw_shrink {
                    AcquireReason::ConversationShrank
                } else {
                    AcquireReason::PrefixMismatch
                };
                return fresh_result(key, messages, reason, messages);
            };

            // Revalidate under the lock: the bucket may have changed while the
            // prefix digest ran. Only the winning, still-matching record is
            // marked busy; all payload cloning happens after the lock is released.
            let now = (inner.clock)();
            let marked = {
                let mut state = inner.state.lock().await;
                let Some(current) = state.buckets.get_mut(&key) else {
                    continue;
                };
                let Some(stored) = current.get_mut(found.index) else {
                    continue;
                };
                let record = &mut stored.record;
                let still_matches = record.session_id == found.session_id
                    && record.delivered_count == found.count as u64
                    && record.prefix_hash == found.prefix_hash
                    && !record.busy
                    && record.model == input.canonical_model
                    && record.agent == input.agent
                    && record.variant.as_deref() == input.variant.as_deref()
                    && record.permission_profile == input.permission_profile
                    && record.tools_hash == input.tools_hash
                    && record.delivered_count <= messages.len() as u64;
                if !still_matches {
                    continue;
                }
                record.busy = true;
                record.last_used_at = now;
                (
                    record.session_id.clone(),
                    record.possible_leftovers,
                    if record.last_message_ids.is_empty() {
                        Vec::new()
                    } else {
                        record.last_message_ids.clone()
                    },
                )
            };

            let (session_id, possible_leftovers, last_message_ids) = marked;
            let mut pending: Vec<InternalMessage> = messages[found.count..].to_vec();
            if found.skip > 0 {
                pending.drain(..found.skip);
            }
            return AcquireResult {
                session_id: Some(session_id),
                reused: true,
                pending,
                messages: messages.to_vec(),
                key,
                reason: AcquireReason::PrefixMatch,
                possible_leftovers,
                last_message_ids,
            };
        }
    }

    /// Record the upstream session that now holds this conversation.
    pub async fn commit(&self, key: &str, session_id: &str, input: &AcquireInput) {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let now = (inner.clock)();
        // Digest before taking the store lock so a large history does not
        // block unrelated session operations.
        let prefix_hash = hash_messages(&input.messages);
        let delivered_count = input.messages.len() as u64;
        let mut state = inner.state.lock().await;
        let candidates: Vec<StoredRecord> = state.buckets.get(key).cloned().unwrap_or_default();
        let existing = candidates
            .iter()
            .find(|stored| stored.record.session_id == session_id)
            .map(|stored| &stored.record);
        let record = SessionRecord {
            key: key.to_string(),
            session_id: session_id.to_string(),
            model: input.canonical_model.clone(),
            agent: input.agent.clone(),
            variant: input.variant.clone(),
            permission_profile: input.permission_profile.clone(),
            tools_hash: input.tools_hash.clone(),
            delivered_count,
            prefix_hash,
            created_at: existing.map(|record| record.created_at).unwrap_or(now),
            last_used_at: now,
            busy: false,
            possible_leftovers: input.possible_leftovers.unwrap_or(false),
            last_message_ids: input.last_message_ids.clone().unwrap_or_default(),
            reused_count: existing.map(|record| record.reused_count + 1).unwrap_or(0),
        };

        let mut others: Vec<StoredRecord> = candidates
            .into_iter()
            .filter(|stored| stored.record.session_id != session_id)
            .collect();
        let replaced = state
            .buckets
            .get(key)
            .map(|bucket| bucket.len())
            .unwrap_or(0)
            - others.len();
        others.insert(
            0,
            StoredRecord {
                record,
                restored_order: false,
            },
        );

        let mut trimmed = 0usize;
        while others.len() > MAX_CANDIDATES_PER_ROOT {
            let mut index = others.len() - 1;
            while index >= 1 && others[index].record.busy {
                index -= 1;
            }
            if index < 1 {
                break;
            }
            let removed = others.remove(index);
            trimmed += 1;
            inner.notifier.notify(&removed.record.session_id);
        }

        state.entry_count = state.entry_count + 1 - replaced - trimmed;
        state.buckets.insert(key.to_string(), others);
        state.evict_if_needed(inner.config.session_max_entries, &inner.notifier);
        state.publish_gauges(&inner.metrics);
        drop(state);
        self.schedule_save();
    }

    /// Clear the busy flag after a completion; `keep == false` drops the record.
    pub async fn release(&self, key: &str, session_id: Option<&str>, keep: bool) {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let mut state = inner.state.lock().await;
        let Some(candidates) = state.buckets.get(key).cloned() else {
            return;
        };

        let mut dropped = 0usize;
        let mut remaining: Vec<StoredRecord> = Vec::with_capacity(candidates.len());
        for stored in candidates {
            let targeted =
                session_id.is_none() || Some(stored.record.session_id.as_str()) == session_id;
            if !targeted {
                remaining.push(stored);
                continue;
            }
            if keep {
                let mut stored = stored;
                stored.record.busy = false;
                remaining.push(stored);
            } else {
                inner.notifier.notify(&stored.record.session_id);
                dropped += 1;
            }
        }

        let mut trimmed = 0usize;
        while remaining.len() > MAX_CANDIDATES_PER_ROOT {
            let mut victim: Option<usize> = None;
            for (index, stored) in remaining.iter().enumerate() {
                if stored.record.busy {
                    continue;
                }
                match victim {
                    None => victim = Some(index),
                    Some(current) => {
                        if stored.record.last_used_at <= remaining[current].record.last_used_at {
                            victim = Some(index);
                        }
                    }
                }
            }
            let Some(victim) = victim else {
                break;
            };
            let removed = remaining.remove(victim);
            trimmed += 1;
            inner.notifier.notify(&removed.record.session_id);
        }

        state.entry_count = state.entry_count.saturating_sub(dropped + trimmed);
        state.buckets.replace_existing(key, remaining);
        state.evict_if_needed(inner.config.session_max_entries, &inner.notifier);
        state.publish_gauges(&inner.metrics);
        drop(state);
        self.schedule_save();
    }

    /// Drop a session after an upstream failure so the next call starts clean.
    pub async fn invalidate(&self, key: &str, reason: &str, session_id: Option<&str>) {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let mut state = inner.state.lock().await;
        let Some(candidates) = state.buckets.get(key).cloned() else {
            return;
        };
        let mut remaining: Vec<StoredRecord> = Vec::with_capacity(candidates.len());
        for stored in &candidates {
            let targeted =
                session_id.is_none() || Some(stored.record.session_id.as_str()) == session_id;
            if !targeted {
                remaining.push(stored.clone());
                continue;
            }
            inner.log.debug(
                LogFields::new()
                    .string("key", key)
                    .string("sessionId", stored.record.session_id.clone())
                    .string("reason", reason),
                "dropping sticky session",
            );
            inner.notifier.notify(&stored.record.session_id);
        }
        state.entry_count = state
            .entry_count
            .saturating_sub(candidates.len() - remaining.len());
        state.buckets.replace_existing(key, remaining);
        state.publish_gauges(&inner.metrics);
        drop(state);
        self.schedule_save();
    }

    /// Drop every cached record, returning the number removed.
    pub async fn clear(&self) -> usize {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let mut state = inner.state.lock().await;
        let removed = state.entry_count;
        let session_ids: Vec<String> = state
            .flat_stored()
            .into_iter()
            .map(|stored| stored.record.session_id)
            .collect();
        for session_id in session_ids {
            inner.notifier.notify(&session_id);
        }
        state.buckets.map.clear();
        state.buckets.order.clear();
        state.entry_count = 0;
        state.publish_gauges(&inner.metrics);
        drop(state);
        self.schedule_save();
        removed
    }

    /// Expire records past their TTL (and busy records past the stale-busy
    /// budget). `now` defaults to the injected clock.
    pub async fn sweep(&self, now: Option<i64>) -> usize {
        self.inner.notifier.flush_deferred();
        let inner = &*self.inner;
        let now = now.unwrap_or_else(|| (inner.clock)());
        let stale_busy_ms = std::cmp::max(
            inner.config.session_ttl_ms as i128,
            inner.config.upstream_request_timeout_ms as i128 * 2 + 60_000,
        );
        let mut removed = 0usize;
        let mut state = inner.state.lock().await;
        let keys: Vec<String> = state.buckets.order.clone();
        for key in keys {
            let Some(candidates) = state.buckets.map.get(&key).cloned() else {
                continue;
            };
            let mut remaining: Vec<StoredRecord> = Vec::with_capacity(candidates.len());
            for stored in candidates {
                let idle_for = now as i128 - stored.record.last_used_at as i128;
                if stored.record.busy && idle_for <= stale_busy_ms {
                    remaining.push(stored);
                    continue;
                }
                if !stored.record.busy && idle_for <= inner.config.session_ttl_ms as i128 {
                    remaining.push(stored);
                    continue;
                }
                inner.notifier.notify(&stored.record.session_id);
                removed += 1;
            }
            state.buckets.replace_existing(&key, remaining);
        }
        state.entry_count = state.entry_count.saturating_sub(removed);
        if removed > 0 {
            inner.log.debug(
                LogFields::new().integer("removed", removed as i64),
                "expired sticky sessions",
            );
            state.publish_gauges(&inner.metrics);
            drop(state);
            self.schedule_save();
        }
        removed
    }

    fn schedule_save(&self) {
        let inner = &*self.inner;
        if !inner.config.session_persist || inner.persist_locked {
            return;
        }
        let mut scheduler = inner
            .scheduler
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if scheduler.armed {
            return;
        }
        scheduler.armed = true;
        let store = self.clone();
        let debounce = Duration::from_millis(inner.save_debounce_ms);
        let handle = tokio::spawn(async move {
            tokio::time::sleep(debounce).await;
            // Disarm before the async save so a mutation that lands while the
            // write is in flight schedules a fresh window anchored on itself.
            {
                let mut scheduler = store
                    .inner
                    .scheduler
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                scheduler.armed = false;
                scheduler.handle = None;
            }
            store.save_internal().await;
        });
        scheduler.handle = Some(handle);
    }

    async fn save_internal(&self) {
        let inner = &*self.inner;
        if !inner.config.session_persist || inner.persist_locked {
            return;
        }
        let _save_guard = inner.save_lock.lock().await;
        let snapshot = {
            let state = inner.state.lock().await;
            state.sorted_stored()
        };
        let mut records = Map::new();
        for stored in snapshot {
            let map = record_to_persisted_map(&stored.record, stored.restored_order);
            records.insert(
                format!("{}:{}", stored.record.key, stored.record.session_id),
                Value::Object(map),
            );
        }
        let mut envelope = Map::new();
        envelope.insert("version".to_string(), Value::from(PERSIST_VERSION));
        envelope.insert(
            "fingerprint".to_string(),
            Value::String(inner.config.instance_id.clone()),
        );
        envelope.insert("records".to_string(), Value::Object(records));
        let payload = match serde_json::to_string(&Value::Object(envelope)) {
            Ok(payload) => payload,
            Err(error) => {
                self.warn_persist(&error.to_string());
                return;
            }
        };
        let sequence = inner.save_sequence.fetch_add(1, Ordering::SeqCst) + 1;
        if let Err(error) = write_atomic(&inner.config.data_dir, sequence, &payload) {
            self.warn_persist(&error.to_string());
        }
    }

    fn warn_persist(&self, message: &str) {
        self.inner.log.warn(
            LogFields::new().string("err", message.to_string()),
            "could not persist sessions",
        );
    }
}

struct FoundCandidate {
    index: usize,
    count: usize,
    skip: usize,
    session_id: String,
    prefix_hash: String,
}

fn fresh_result(
    key: String,
    messages: &[InternalMessage],
    reason: AcquireReason,
    pending: &[InternalMessage],
) -> AcquireResult {
    AcquireResult {
        session_id: None,
        reused: false,
        pending: pending.to_vec(),
        messages: messages.to_vec(),
        key,
        reason,
        possible_leftovers: false,
        last_message_ids: Vec::new(),
    }
}

fn record_to_persisted_map(record: &SessionRecord, restored_order: bool) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("key".to_string(), Value::String(record.key.clone()));
    map.insert(
        "sessionId".to_string(),
        Value::String(record.session_id.clone()),
    );
    map.insert("model".to_string(), Value::String(record.model.clone()));
    map.insert("agent".to_string(), Value::String(record.agent.clone()));
    if let Some(variant) = &record.variant {
        map.insert("variant".to_string(), Value::String(variant.clone()));
    }
    map.insert(
        "permissionProfile".to_string(),
        Value::String(record.permission_profile.clone()),
    );
    map.insert(
        "toolsHash".to_string(),
        Value::String(record.tools_hash.clone()),
    );
    map.insert(
        "deliveredCount".to_string(),
        Value::from(record.delivered_count),
    );
    map.insert(
        "prefixHash".to_string(),
        Value::String(record.prefix_hash.clone()),
    );
    map.insert("createdAt".to_string(), Value::from(record.created_at));
    map.insert("lastUsedAt".to_string(), Value::from(record.last_used_at));
    map.insert("busy".to_string(), Value::Bool(false));
    if restored_order {
        map.insert("reusedCount".to_string(), Value::from(record.reused_count));
        map.insert(
            "possibleLeftovers".to_string(),
            Value::Bool(record.possible_leftovers),
        );
        map.insert(
            "lastMessageIds".to_string(),
            Value::Array(
                record
                    .last_message_ids
                    .iter()
                    .map(|id| Value::String(id.clone()))
                    .collect(),
            ),
        );
    } else {
        map.insert(
            "possibleLeftovers".to_string(),
            Value::Bool(record.possible_leftovers),
        );
        map.insert(
            "lastMessageIds".to_string(),
            Value::Array(
                record
                    .last_message_ids
                    .iter()
                    .map(|id| Value::String(id.clone()))
                    .collect(),
            ),
        );
        map.insert("reusedCount".to_string(), Value::from(record.reused_count));
    }
    map
}

fn write_atomic(data_dir: &PathBuf, sequence: u64, payload: &str) -> std::io::Result<()> {
    fs::create_dir_all(data_dir)?;
    let target = data_dir.join("sessions.json");
    let temporary = data_dir.join(format!(
        ".sessions.json.{}.{}.tmp",
        std::process::id(),
        sequence
    ));
    let result = (|| -> std::io::Result<()> {
        fs::write(&temporary, payload.as_bytes())?;
        fs::rename(&temporary, &target)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

fn lock_info_persisted_by(notifier_log: &Logger, value: Option<&Value>) {
    let persisted_by = value
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    notifier_log.info(
        LogFields::new().string("persistedBy", persisted_by),
        "ignoring sticky sessions persisted by another gateway instance",
    );
}

fn load_persisted(
    config: &Config,
    log: &Logger,
    now: i64,
    notifier: &EvictionNotifier,
    state: &mut StoreState,
) -> bool {
    let path = config.data_dir.join("sessions.json");
    let raw = match fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) => {
            if error.kind() == std::io::ErrorKind::NotFound {
                return false;
            }
            log.warn(
                LogFields::new().string("err", error.to_string()),
                "could not read persisted sessions; preserving it and disabling persistence",
            );
            return true;
        }
    };
    let parsed: Value = match serde_json::from_str(&raw) {
        Ok(parsed) => parsed,
        Err(error) => {
            log.warn(
                LogFields::new().string("err", error.to_string()),
                "persisted sessions file is corrupt; preserving it and disabling persistence",
            );
            return true;
        }
    };
    let envelope = match parsed {
        Value::Object(envelope) => envelope,
        _ => {
            log.warn(
                LogFields::new(),
                "persisted sessions file has an unexpected shape; preserving it and disabling persistence",
            );
            return true;
        }
    };
    let fingerprint = envelope.get("fingerprint");
    let version_matches = envelope
        .get("version")
        .and_then(Value::as_f64)
        .map(|version| version == PERSIST_VERSION as f64)
        .unwrap_or(false);
    if !version_matches {
        log.warn(
            LogFields::new(),
            "persisted sessions file has an unsupported version; preserving it and disabling persistence",
        );
        return true;
    }
    let Some(persisted_fingerprint) = fingerprint.and_then(Value::as_str) else {
        log.warn(
            LogFields::new(),
            "persisted sessions file has an unexpected shape; preserving it and disabling persistence",
        );
        return true;
    };
    let values: Vec<&Value> = match envelope.get("records") {
        Some(Value::Object(records)) => records.values().collect(),
        Some(Value::Array(records)) => records.iter().collect(),
        _ => {
            log.warn(
                LogFields::new(),
                "persisted sessions file has an unexpected shape; preserving it and disabling persistence",
            );
            return true;
        }
    };
    if persisted_fingerprint != config.instance_id {
        lock_info_persisted_by(log, fingerprint);
        return false;
    }
    let mut restored = 0usize;
    for value in values {
        let Some(stored) = restore_record(value) else {
            continue;
        };
        let expired =
            now as i128 - stored.record.last_used_at as i128 > config.session_ttl_ms as i128;
        if expired {
            notifier.notify(&stored.record.session_id);
            continue;
        }
        let key = stored.record.key.clone();
        state.buckets.push_record(&key, stored);
        restored += 1;
    }
    state.entry_count += restored;
    if restored > 0 {
        log.info(
            LogFields::new().integer("restored", restored as i64),
            "restored sticky sessions from disk",
        );
    }
    state.evict_if_needed(config.session_max_entries, notifier);
    false
}

fn non_empty_string(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn finite_number(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|number| number.is_finite())
}

fn js_safe_integer(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    if let Some(integer) = value.as_i64() {
        return (integer.unsigned_abs() <= MAX_SAFE_INTEGER as u64).then_some(integer);
    }
    if let Some(unsigned) = value.as_u64() {
        return (unsigned <= MAX_SAFE_INTEGER as u64).then_some(unsigned as i64);
    }
    let float = value.as_f64()?;
    if float.is_finite() && float.fract() == 0.0 && float.abs() <= MAX_SAFE_INTEGER as f64 {
        Some(float as i64)
    } else {
        None
    }
}

fn restore_record(value: &Value) -> Option<StoredRecord> {
    let Value::Object(candidate) = value else {
        return None;
    };
    let key = non_empty_string(candidate.get("key"))?.to_string();
    let session_id = non_empty_string(candidate.get("sessionId"))?.to_string();
    let model = non_empty_string(candidate.get("model"))?.to_string();
    let agent = non_empty_string(candidate.get("agent"))?.to_string();
    let prefix_hash = non_empty_string(candidate.get("prefixHash"))?.to_string();
    let delivered_count = js_safe_integer(candidate.get("deliveredCount"))?;
    if delivered_count <= 0 {
        return None;
    }
    let created_at = finite_number(candidate.get("createdAt"))? as i64;
    let last_used_at = finite_number(candidate.get("lastUsedAt"))
        .map(|value| value as i64)
        .unwrap_or(created_at);
    let variant = non_empty_string(candidate.get("variant")).map(str::to_string);
    let permission_profile = non_empty_string(candidate.get("permissionProfile"))
        .unwrap_or(UNKNOWN_PERMISSION_PROFILE)
        .to_string();
    let tools_hash = non_empty_string(candidate.get("toolsHash"))
        .unwrap_or(UNKNOWN_TOOLS_HASH)
        .to_string();
    let reused_count = finite_number(candidate.get("reusedCount"))
        .filter(|value| *value >= 0.0)
        .map(|value| value as u64)
        .unwrap_or(0);
    let possible_leftovers = candidate.get("possibleLeftovers") == Some(&Value::Bool(true));
    let last_message_ids = match candidate.get("lastMessageIds") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    };
    Some(StoredRecord {
        record: SessionRecord {
            key,
            session_id,
            model,
            agent,
            variant,
            permission_profile,
            tools_hash,
            delivered_count: delivered_count as u64,
            prefix_hash,
            created_at,
            last_used_at,
            busy: false,
            possible_leftovers,
            last_message_ids,
            reused_count,
        },
        restored_order: true,
    })
}

// ------------------------------------------------------------ hashing helpers ---

fn serialise_message(message: &InternalMessage) -> String {
    serde_json::to_string(message).unwrap_or_else(|_| "null".to_string())
}

/// Feed `messages[from, to)` into `hash` exactly as `JSON.stringify` would and
/// update `SESSION_HASH_STATS` with the serialised UTF-16 code units.
fn hash_feed_range(
    hash: &mut Sha256,
    messages: &[InternalMessage],
    from: usize,
    to: usize,
) -> usize {
    let mut index = from;
    while index < to {
        if let Some(message) = messages.get(index) {
            let part = serialise_message(message);
            SESSION_HASH_STATS.add(part.encode_utf16().count());
            if index == 0 {
                hash.update(part.as_bytes());
            } else {
                hash.update(b",");
                hash.update(part.as_bytes());
            }
        }
        index += 1;
    }
    index
}

/// Hash the conversation exactly as `JSON.stringify(messages)` would.
pub fn hash_messages(messages: &[InternalMessage]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"[");
    hash_feed_range(&mut hash, messages, 0, messages.len());
    hash.update(b"]");
    hex::encode(hash.finalize())
}

/// Stable conversation key derived from the request when no explicit key is sent.
pub fn derive_key(input: &AcquireInput) -> String {
    let root = input
        .messages
        .first()
        .map(serialise_message)
        .unwrap_or_else(|| "null".to_string());
    let variant = match &input.variant {
        Some(variant) => js_quote(variant),
        None => "null".to_string(),
    };
    let head = format!(
        "{{\"model\":{},\"agent\":{},\"variant\":{},\"tools\":{},\"permissions\":{},\"root\":",
        js_quote(&input.canonical_model),
        js_quote(&input.agent),
        variant,
        js_quote(&input.tools_hash),
        js_quote(&input.permission_profile),
    );
    let digest = Sha256::digest(format!("{head}{root}}}").as_bytes());
    hex::encode(digest)[..32].to_string()
}

/// Stable hash of tool definitions, used to keep sessions tool-set specific.
pub fn hash_tools(tools: &[ToolDefinition]) -> String {
    if tools.is_empty() {
        return "none".to_string();
    }
    let mut normalised: Vec<(&str, &str, &Value)> = tools
        .iter()
        .map(|tool| {
            (
                tool.name.as_str(),
                tool.description.as_deref().unwrap_or(""),
                &tool.parameters,
            )
        })
        .collect();
    // Compared by UTF-16 code unit, never with locale collation: the digest is
    // folded into derive_key() and persisted in sessions.json.
    normalised.sort_by(|left, right| left.0.encode_utf16().cmp(right.0.encode_utf16()));
    let parts: Vec<String> = normalised
        .into_iter()
        .map(|(name, description, parameters)| {
            format!(
                "{{\"name\":{},\"description\":{},\"parameters\":{}}}",
                js_quote(name),
                js_quote(description),
                js_stringify(parameters)
            )
        })
        .collect();
    let serialised = format!("[{}]", parts.join(","));
    let digest = Sha256::digest(serialised.as_bytes());
    hex::encode(digest)[..16].to_string()
}

fn js_quote(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn format_js_number(value: f64) -> String {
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

fn array_index(key: &str) -> Option<u32> {
    if key.is_empty() {
        return None;
    }
    if key == "0" {
        return Some(0);
    }
    if key.starts_with('0') || !key.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let parsed: u64 = key.parse().ok()?;
    if parsed <= 4_294_967_294 {
        Some(parsed as u32)
    } else {
        None
    }
}

fn js_object_entries(map: &Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut indexed: Vec<(u32, usize, &String, &Value)> = Vec::new();
    let mut rest: Vec<(&String, &Value)> = Vec::new();
    for (position, (key, value)) in map.iter().enumerate() {
        match array_index(key) {
            Some(index) => indexed.push((index, position, key, value)),
            None => rest.push((key, value)),
        }
    }
    indexed.sort_by_key(|(index, position, _, _)| (*index, *position));
    let mut ordered: Vec<(&String, &Value)> = indexed
        .into_iter()
        .map(|(_, _, key, value)| (key, value))
        .collect();
    ordered.extend(rest);
    ordered
}

fn js_stringify(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => format_js_number(number.as_f64().unwrap_or(0.0)),
        Value::String(text) => js_quote(text),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(js_stringify).collect();
            format!("[{}]", parts.join(","))
        }
        Value::Object(map) => {
            let parts: Vec<String> = js_object_entries(map)
                .into_iter()
                .map(|(key, value)| format!("{}:{}", js_quote(key), js_stringify(value)))
                .collect();
            format!("{{{}}}", parts.join(","))
        }
    }
}
