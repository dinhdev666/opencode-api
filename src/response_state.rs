//! Bounded in-memory Responses response-id / conversation state.
//!
//! State is process-local and per replica. Entries are isolated by caller
//! fingerprint, expire after the configured TTL, and are evicted oldest-first
//! when the entry cap is reached.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::InternalMessage;

/// Default maximum number of stored Responses snapshots.
pub const DEFAULT_RESPONSE_STATE_MAX_ENTRIES: usize = 1_024;
/// Default lifetime of a stored snapshot.
pub const DEFAULT_RESPONSE_STATE_TTL_MS: u64 = 30 * 60 * 1_000;
/// Default maximum encoded bytes retained across all stored snapshots.
pub const DEFAULT_RESPONSE_STATE_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Injectable clock returning epoch milliseconds.
pub type ResponseStateClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Options for [`ResponseStateStore`].
#[derive(Clone, Default)]
pub struct ResponseStateOptions {
    pub max_entries: Option<usize>,
    pub ttl_ms: Option<u64>,
    pub max_bytes: Option<usize>,
    pub now: Option<ResponseStateClock>,
}

#[derive(Clone)]
struct StoredResponse {
    owner: String,
    conversation_id: Option<String>,
    messages: Vec<InternalMessage>,
    expires_at: i64,
    sequence: u64,
    bytes: usize,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, StoredResponse>,
    by_conversation: HashMap<(String, String), String>,
    next_sequence: u64,
    total_bytes: usize,
}

struct Inner {
    state: Mutex<State>,
    max_entries: usize,
    max_bytes: usize,
    ttl_ms: u64,
    now: ResponseStateClock,
}

/// Bounded process-local store for Responses chaining.
#[derive(Clone)]
pub struct ResponseStateStore {
    inner: Arc<Inner>,
}

impl Default for ResponseStateStore {
    fn default() -> Self {
        Self::with_options(ResponseStateOptions::default())
    }
}

impl ResponseStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_options(options: ResponseStateOptions) -> Self {
        let now = options.now.unwrap_or_else(|| Arc::new(system_now_ms));
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                max_entries: options
                    .max_entries
                    .unwrap_or(DEFAULT_RESPONSE_STATE_MAX_ENTRIES)
                    .max(1),
                max_bytes: options
                    .max_bytes
                    .unwrap_or(DEFAULT_RESPONSE_STATE_MAX_BYTES)
                    .max(1),
                ttl_ms: options.ttl_ms.unwrap_or(DEFAULT_RESPONSE_STATE_TTL_MS),
                now,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn prune_locked(&self, state: &mut State, now: i64) {
        state.entries.retain(|_, entry| entry.expires_at > now);
        state.total_bytes = state.entries.values().map(|entry| entry.bytes).sum();
        let entries = &state.entries;
        state
            .by_conversation
            .retain(|_, response_id| entries.contains_key(response_id));
    }

    /// Store a completed response snapshot for `owner`.
    pub fn put(
        &self,
        response_id: &str,
        owner: &str,
        conversation_id: Option<&str>,
        messages: Vec<InternalMessage>,
    ) {
        let bytes = serde_json::to_vec(&messages)
            .map(|serialized| serialized.len())
            .unwrap_or(usize::MAX);
        if bytes > self.inner.max_bytes {
            return;
        }
        let now = (self.inner.now)();
        let mut state = self.lock();
        self.prune_locked(&mut state, now);
        if let Some(removed) = state.entries.remove(response_id) {
            state.total_bytes = state.total_bytes.saturating_sub(removed.bytes);
            if let Some(old_conversation) = removed.conversation_id {
                state
                    .by_conversation
                    .remove(&(removed.owner, old_conversation));
            }
        }
        while state.entries.len() >= self.inner.max_entries
            || state.total_bytes.saturating_add(bytes) > self.inner.max_bytes
        {
            let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.sequence)
                .map(|(id, _)| id.clone())
            else {
                break;
            };
            if let Some(removed) = state.entries.remove(&oldest) {
                state.total_bytes = state.total_bytes.saturating_sub(removed.bytes);
                if let Some(conversation_id) = removed.conversation_id {
                    state
                        .by_conversation
                        .remove(&(removed.owner, conversation_id));
                }
            }
            if state.entries.is_empty() {
                break;
            }
        }
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.wrapping_add(1);
        let expires_at = now.saturating_add(i64::try_from(self.inner.ttl_ms).unwrap_or(i64::MAX));
        state.entries.insert(
            response_id.to_string(),
            StoredResponse {
                owner: owner.to_string(),
                conversation_id: conversation_id.map(str::to_string),
                messages,
                expires_at,
                sequence,
                bytes,
            },
        );
        state.total_bytes = state.total_bytes.saturating_add(bytes);
        if let Some(conversation_id) = conversation_id {
            state.by_conversation.insert(
                (owner.to_string(), conversation_id.to_string()),
                response_id.to_string(),
            );
        }
    }

    /// Read a stored response snapshot when it belongs to `owner` and is live.
    pub fn get(&self, response_id: &str, owner: &str) -> Option<Vec<InternalMessage>> {
        let now = (self.inner.now)();
        let mut state = self.lock();
        self.prune_locked(&mut state, now);
        state
            .entries
            .get(response_id)
            .filter(|entry| entry.owner == owner)
            .map(|entry| entry.messages.clone())
    }

    /// Read the latest snapshot for a named conversation owned by `owner`.
    pub fn conversation(&self, owner: &str, conversation_id: &str) -> Option<Vec<InternalMessage>> {
        let now = (self.inner.now)();
        let mut state = self.lock();
        self.prune_locked(&mut state, now);
        let response_id = state
            .by_conversation
            .get(&(owner.to_string(), conversation_id.to_string()))?;
        state
            .entries
            .get(response_id)
            .filter(|entry| entry.owner == owner)
            .map(|entry| entry.messages.clone())
    }
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}
