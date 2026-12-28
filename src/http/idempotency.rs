#![allow(clippy::result_large_err)]

//! `Idempotency-Key` replay storage for the four model-executing POST routes.
//!
//! Port of `src/http/idempotency.ts` as storage/capture/replay primitives. A
//! completed JSON or SSE response is cached under caller fingerprint + route +
//! key with bounded TTL, entry count, per-response size and total size. Pending
//! owners wait for duplicates; abandonment, disconnect and oversize release the
//! key. Optional JSONL persistence writes completed, non-expired records
//! atomically with only representation headers, in the Node v1 byte format.

use std::cmp::Ordering;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use base64::Engine as _;
use serde::ser::SerializeMap;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::config::Config;
use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::logger::Logger;
use crate::CancelToken;

/// Entry lifetime in milliseconds (10 minutes).
pub const IDEMPOTENCY_TTL_MS: u64 = 10 * 60_000;
/// Maximum completed/pending entries.
pub const IDEMPOTENCY_MAX_ENTRIES: usize = 1_000;
/// Maximum cached bytes per response (2 MiB).
pub const IDEMPOTENCY_MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum total cached bytes (64 MiB).
pub const IDEMPOTENCY_MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
/// Routes for which an `Idempotency-Key` is honoured.
pub const IDEMPOTENCY_PATHS: [&str; 4] = [
    "/v1/chat/completions",
    "/v1/responses",
    "/v1/completions",
    "/v1/messages",
];

const REPRESENTATION_HEADERS: [&str; 7] = [
    "content-type",
    "content-encoding",
    "content-language",
    "content-disposition",
    "content-location",
    "cache-control",
    "x-accel-buffering",
];

const INVALID_KEY_MESSAGE: &str =
    "`Idempotency-Key` must be 1-128 characters from A-Z, a-z, 0-9, '.', '_', ':' or '-'.";

/// Injectable clock returning epoch milliseconds.
pub type IdempotencyClock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Constructor options for [`IdempotencyStore`].
#[derive(Clone, Default)]
pub struct IdempotencyStoreOptions {
    pub ttl_ms: Option<u64>,
    pub max_entries: Option<usize>,
    pub max_bytes: Option<usize>,
    pub max_total_bytes: Option<usize>,
    /// Optional JSONL persistence path; unset keeps the store memory-only.
    pub persist_path: Option<PathBuf>,
    /// Maximum persisted file size; derived from `max_total_bytes` when omitted.
    pub max_file_bytes: Option<usize>,
    /// Injectable clock for tests; defaults to `Date.now`.
    pub now: Option<IdempotencyClock>,
    /// Optional logger for persistence-lock warnings.
    pub logger: Option<Logger>,
}

fn is_representation_header(name: &str) -> bool {
    REPRESENTATION_HEADERS
        .iter()
        .any(|allowed| name.eq_ignore_ascii_case(allowed))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HeaderValues {
    Single(String),
    Multi(Vec<String>),
}

/// Ordered response headers restricted to the representation headers.
///
/// Names are lowercase and insertion order is preserved, matching the
/// `Record<string, string | string[]>` persisted by Node. `Single` and `Multi`
/// keep the string-vs-array distinction of the v1 JSONL format.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdempotencyHeaders {
    entries: Vec<(String, HeaderValues)>,
}

impl IdempotencyHeaders {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build from pairs, keeping only representation headers.
    pub fn from_pairs<I, K, V>(pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut headers = Self::new();
        for (name, value) in pairs {
            headers.insert(&name.into(), &value.into());
        }
        headers
    }

    /// Capture the representation headers from a response header map.
    pub fn from_headers(source: &HeaderMap) -> Self {
        let mut headers = Self::new();
        for (name, value) in source {
            let lower = name.as_str().to_ascii_lowercase();
            if !is_representation_header(&lower) {
                continue;
            }
            let text = value.to_str().map(str::to_string).unwrap_or_else(|_| {
                value
                    .as_bytes()
                    .iter()
                    .map(|&byte| char::from(byte))
                    .collect()
            });
            headers.push_value(lower, text);
        }
        headers
    }

    fn push_value(&mut self, name: String, value: String) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(key, _)| *key == name) {
            match existing {
                HeaderValues::Single(first) => {
                    *existing = HeaderValues::Multi(vec![std::mem::take(first), value]);
                }
                HeaderValues::Multi(values) => values.push(value),
            }
        } else {
            self.entries.push((name, HeaderValues::Single(value)));
        }
    }

    fn set_values(&mut self, name: String, values: HeaderValues) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(key, _)| *key == name) {
            *existing = values;
        } else {
            self.entries.push((name, values));
        }
    }

    /// Insert or replace a representation header as a single string value.
    pub fn insert(&mut self, name: &str, value: &str) {
        if !is_representation_header(name) {
            return;
        }
        self.set_values(
            name.to_ascii_lowercase(),
            HeaderValues::Single(value.to_string()),
        );
    }

    fn insert_raw_single(&mut self, name: &str, value: &str) {
        self.set_values(name.to_string(), HeaderValues::Single(value.to_string()));
    }

    /// First value of a header, case-insensitively.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .and_then(|(_, values)| match values {
                HeaderValues::Single(value) => Some(value.as_str()),
                HeaderValues::Multi(values) => values.first().map(String::as_str),
            })
    }

    /// Values of one header in order.
    pub fn values_of(&self, name: &str) -> Vec<&str> {
        self.entries
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, values)| match values {
                HeaderValues::Single(value) => vec![value.as_str()],
                HeaderValues::Multi(values) => values.iter().map(String::as_str).collect(),
            })
            .unwrap_or_default()
    }

    /// Apply these headers to a response header map (invalid names/values from
    /// a hand-edited persisted file are skipped rather than panicking).
    pub fn apply_to(&self, headers: &mut HeaderMap) {
        for (name, values) in &self.entries {
            let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
                continue;
            };
            while headers.remove(&header_name).is_some() {}
            match values {
                HeaderValues::Single(value) => {
                    if let Ok(header_value) = HeaderValue::from_str(value) {
                        headers.append(header_name, header_value);
                    }
                }
                HeaderValues::Multi(values) => {
                    for value in values {
                        if let Ok(header_value) = HeaderValue::from_str(value) {
                            headers.append(header_name.clone(), header_value);
                        }
                    }
                }
            }
        }
    }

    /// Build a fresh header map from these headers.
    pub fn to_header_map(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        self.apply_to(&mut headers);
        headers
    }
}

impl Serialize for IdempotencyHeaders {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.entries.len()))?;
        for (name, values) in &self.entries {
            match values {
                HeaderValues::Single(value) => map.serialize_entry(name, value)?,
                HeaderValues::Multi(values) => map.serialize_entry(name, values)?,
            }
        }
        map.end()
    }
}

/// A completed response replayed for a duplicate idempotent request.
///
/// `headers` contains only representation headers plus
/// `idempotency-replayed: true`. It never contains `x-request-id`, CORS
/// headers, `vary`, `retry-after` or hop-by-hop headers: the server attaches the
/// current request id and request-specific headers on replay.
#[derive(Clone, PartialEq, Eq)]
pub struct IdempotencyReplay {
    pub status_code: u16,
    pub headers: IdempotencyHeaders,
    pub body: Vec<u8>,
}

impl std::fmt::Debug for IdempotencyReplay {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never render the cached body or header values through Debug.
        formatter
            .debug_struct("IdempotencyReplay")
            .field("status_code", &self.status_code)
            .field("body_len", &self.body.len())
            .field("header_count", &self.headers.entries.len())
            .finish()
    }
}

impl IdempotencyReplay {
    /// Build a response header map from the replayed headers.
    pub fn to_header_map(&self) -> HeaderMap {
        self.headers.to_header_map()
    }

    /// Apply the replayed headers to an existing response header map and attach
    /// the current request's `x-request-id` when supplied.
    ///
    /// The cached response never stores the original request id, so the caller
    /// passes the id resolved for the replaying request; CORS/vary/retry-after
    /// remain owned by the replaying request's own response path.
    pub fn apply_to_headers(
        &self,
        response_headers: &mut HeaderMap,
        current_request_id: Option<&str>,
    ) {
        self.headers.apply_to(response_headers);
        if let Some(request_id) = current_request_id {
            if let Ok(value) = HeaderValue::from_str(request_id) {
                response_headers.insert(HeaderName::from_static("x-request-id"), value);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryState {
    Pending,
    Done,
}

struct EntryInner {
    state: EntryState,
    status_code: u16,
    headers: IdempotencyHeaders,
    chunks: Vec<Vec<u8>>,
    done_body: Option<Arc<[u8]>>,
    bytes: usize,
    oversize: bool,
    expires_at: Option<f64>,
    finished: bool,
}

struct Entry {
    body_hash: String,
    settled: watch::Sender<bool>,
    inner: Mutex<EntryInner>,
}

impl Entry {
    fn new_pending(body_hash: String) -> Self {
        let (settled, _) = watch::channel(false);
        Self {
            body_hash,
            settled,
            inner: Mutex::new(EntryInner {
                state: EntryState::Pending,
                status_code: 200,
                headers: IdempotencyHeaders::new(),
                chunks: Vec::new(),
                done_body: None,
                bytes: 0,
                oversize: false,
                expires_at: None,
                finished: false,
            }),
        }
    }

    fn new_done(
        body_hash: String,
        status_code: u16,
        headers: IdempotencyHeaders,
        body: Vec<u8>,
        expires_at: f64,
    ) -> Self {
        let (settled, _) = watch::channel(true);
        let bytes = body.len();
        let done_body = Some(Arc::from(body.into_boxed_slice()));
        Self {
            body_hash,
            settled,
            inner: Mutex::new(EntryInner {
                state: EntryState::Done,
                status_code,
                headers,
                chunks: Vec::new(),
                done_body,
                bytes,
                oversize: false,
                expires_at: Some(expires_at),
                finished: true,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, EntryInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

#[derive(Default)]
struct StoreState {
    entries: Vec<(String, Arc<Entry>)>,
    total_bytes: usize,
    /// True when the existing file could not be read or contains records the
    /// v1 format does not understand. Writes are skipped so the original
    /// bytes survive for rollback or manual repair.
    persistence_locked: bool,
}

struct PersistEntry {
    scope: String,
    body_hash: String,
    status_code: u16,
    headers: IdempotencyHeaders,
    body: Arc<[u8]>,
    expires_at: f64,
}

struct PersistSnapshot {
    now: f64,
    max_bytes: usize,
    max_file_bytes: usize,
    entries: Vec<PersistEntry>,
    sequence: u64,
}

type PersistWriteFn = Arc<dyn Fn(&Path, &str) -> std::io::Result<()> + Send + Sync>;

#[derive(Default)]
struct PersistQueue {
    pending: Option<PersistSnapshot>,
    writing: bool,
    next_sequence: u64,
    written_sequence: u64,
    shutdown: bool,
    failed: bool,
}

struct PersistShared {
    queue: Mutex<PersistQueue>,
    ready: Condvar,
    path: PathBuf,
    write_file: PersistWriteFn,
}

/// Dedicated single-writer thread for idempotency JSONL persistence.
///
/// State-lock holders only enqueue a cheap snapshot of completed entries
/// (bodies are shared `Arc` buffers); base64 encoding, JSONL serialization and
/// the atomic file write happen here, off the Tokio worker and without holding
/// the store lock. Only the newest queued snapshot is kept, so bursts coalesce
/// while the final file still reflects the latest committed store state.
struct PersistenceWriter {
    shared: Arc<PersistShared>,
}

impl PersistenceWriter {
    fn start(path: PathBuf, write_file: PersistWriteFn) -> Option<Self> {
        let shared = Arc::new(PersistShared {
            queue: Mutex::new(PersistQueue::default()),
            ready: Condvar::new(),
            path,
            write_file,
        });
        let worker_shared = Arc::clone(&shared);
        let spawned = std::thread::Builder::new()
            .name("idempotency-persist".to_string())
            .spawn(move || persistence_worker_loop(worker_shared));
        if spawned.is_err() {
            return None;
        }
        Some(Self { shared })
    }

    fn enqueue(&self, mut snapshot: PersistSnapshot) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if queue.shutdown || queue.failed {
            return;
        }
        queue.next_sequence = queue.next_sequence.saturating_add(1);
        snapshot.sequence = queue.next_sequence;
        queue.pending = Some(snapshot);
        drop(queue);
        self.shared.ready.notify_one();
    }

    fn flush(&self) -> bool {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let target = queue.next_sequence;
        loop {
            if queue.failed {
                return false;
            }
            if !queue.writing && queue.pending.is_none() && queue.written_sequence >= target {
                return true;
            }
            queue = self
                .shared
                .ready
                .wait(queue)
                .unwrap_or_else(|poison| poison.into_inner());
        }
    }
}

impl Drop for PersistenceWriter {
    fn drop(&mut self) {
        let mut queue = self
            .shared
            .queue
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        queue.shutdown = true;
        self.shared.ready.notify_all();
        let deadline = Instant::now() + Duration::from_secs(5);
        while queue.writing || queue.pending.is_some() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, _) = self
                .shared
                .ready
                .wait_timeout(queue, remaining)
                .unwrap_or_else(|poison| poison.into_inner());
            queue = guard;
        }
        drop(queue);
    }
}

fn persistence_worker_loop(shared: Arc<PersistShared>) {
    loop {
        let snapshot = {
            let mut queue = shared
                .queue
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            loop {
                if queue.shutdown && queue.pending.is_none() {
                    return;
                }
                if let Some(snapshot) = queue.pending.take() {
                    queue.writing = true;
                    break snapshot;
                }
                queue = shared
                    .ready
                    .wait(queue)
                    .unwrap_or_else(|poison| poison.into_inner());
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if let Some(contents) = build_persisted_contents(&shared.path, &snapshot) {
                // Persistence is best effort: the in-memory response must still
                // return when the filesystem write fails.
                let _ = (shared.write_file)(&shared.path, &contents);
            }
        }));
        let mut queue = shared
            .queue
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        queue.writing = false;
        queue.written_sequence = queue.written_sequence.max(snapshot.sequence);
        if result.is_err() {
            queue.failed = true;
        }
        drop(queue);
        shared.ready.notify_all();
    }
}

fn build_persisted_contents(path: &Path, snapshot: &PersistSnapshot) -> Option<String> {
    let mut lines: Vec<(String, usize)> = Vec::new();
    for entry in &snapshot.entries {
        if entry.expires_at <= snapshot.now || entry.body.len() > snapshot.max_bytes {
            continue;
        }
        let record = PersistedRecord {
            scope: &entry.scope,
            body_hash: &entry.body_hash,
            status_code: entry.status_code,
            headers: &entry.headers,
            body_base64: base64::engine::general_purpose::STANDARD.encode(&entry.body),
            expires_at: entry.expires_at,
        };
        let Ok(line) = serde_json::to_string(&record) else {
            continue;
        };
        let bytes = line.len() + 1;
        lines.push((line, bytes));
    }
    let mut selected: Vec<String> = Vec::new();
    let mut total = 0usize;
    for (line, bytes) in lines.iter().rev() {
        if *bytes > snapshot.max_file_bytes.saturating_sub(total) {
            continue;
        }
        selected.push(line.clone());
        total += *bytes;
    }
    selected.reverse();
    if selected.is_empty() && !path.exists() {
        return None;
    }
    let contents = if selected.is_empty() {
        String::new()
    } else {
        let mut text = selected.join("\n");
        text.push('\n');
        text
    };
    Some(contents)
}

struct StoreInner {
    state: Mutex<StoreState>,
    ttl_ms: u64,
    max_entries: usize,
    max_bytes: usize,
    max_total_bytes: usize,
    persist_path: Option<PathBuf>,
    max_file_bytes: usize,
    now: IdempotencyClock,
    logger: Option<Logger>,
    writer: Option<PersistenceWriter>,
}

impl StoreInner {
    fn lock(&self) -> MutexGuard<'_, StoreState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn forget_locked(&self, state: &mut StoreState, entry: &Entry) {
        let mut inner = entry.lock();
        if inner.bytes == 0 {
            return;
        }
        state.total_bytes = state.total_bytes.saturating_sub(inner.bytes);
        inner.bytes = 0;
        inner.chunks.clear();
        inner.done_body = None;
    }

    fn prune_locked(&self, state: &mut StoreState, now: i64) -> bool {
        let now = now as f64;
        let mut removed = false;
        let mut index = 0usize;
        while index < state.entries.len() {
            let expired = {
                let entry = &state.entries[index].1;
                let inner = entry.lock();
                inner.state == EntryState::Done
                    && inner.expires_at.is_some_and(|expires| expires <= now)
            };
            if expired {
                let (_, entry) = state.entries.remove(index);
                self.forget_locked(state, &entry);
                removed = true;
            } else {
                index += 1;
            }
        }
        removed
    }

    fn has_capacity_locked(&self, state: &mut StoreState) -> (bool, bool) {
        let has_room = |state: &StoreState| {
            state.entries.len() < self.max_entries && state.total_bytes < self.max_total_bytes
        };
        if has_room(state) {
            return (true, false);
        }
        let mut index = 0usize;
        let mut removed_any = false;
        while index < state.entries.len() {
            let is_done = state.entries[index].1.lock().state == EntryState::Done;
            if is_done {
                let (_, entry) = state.entries.remove(index);
                self.forget_locked(state, &entry);
                removed_any = true;
                if has_room(state) {
                    return (true, removed_any);
                }
            } else {
                index += 1;
            }
        }
        (false, removed_any)
    }

    fn persist_locked(&self, state: &StoreState) {
        if state.persistence_locked {
            return;
        }
        let Some(writer) = &self.writer else {
            return;
        };
        let now = (self.now)() as f64;
        let mut entries = Vec::new();
        for (scope, entry) in &state.entries {
            let inner = entry.lock();
            if inner.state != EntryState::Done
                || inner.oversize
                || inner.expires_at.is_none_or(|expires| expires <= now)
                || inner.bytes > self.max_bytes
            {
                continue;
            }
            let Some(expires_at) = inner.expires_at else {
                continue;
            };
            let Some(body) = &inner.done_body else {
                continue;
            };
            entries.push(PersistEntry {
                scope: scope.clone(),
                body_hash: entry.body_hash.clone(),
                status_code: inner.status_code,
                headers: inner.headers.clone(),
                body: Arc::clone(body),
                expires_at,
            });
        }
        writer.enqueue(PersistSnapshot {
            now,
            max_bytes: self.max_bytes,
            max_file_bytes: self.max_file_bytes,
            entries,
            sequence: 0,
        });
    }

    fn flush_persistence(&self) -> bool {
        match &self.writer {
            Some(writer) => writer.flush(),
            None => true,
        }
    }

    fn load_persisted(&self) {
        let Some(file_path) = &self.persist_path else {
            return;
        };
        let raw = match read_tail_bounded(file_path, self.max_file_bytes) {
            TailRead::Missing => return,
            TailRead::Error(error) => {
                if let Some(logger) = &self.logger {
                    logger.warn(
                        crate::logger::LogFields::new().string("err", error.to_string()),
                        "could not read idempotency store file; preserving it and disabling persistence",
                    );
                }
                self.lock().persistence_locked = true;
                return;
            }
            TailRead::Ok(raw) => raw,
        };
        let now = (self.now)() as f64;
        let mut parsed_entries = Vec::new();
        let mut invalid = false;
        let mut first_line = true;
        for line in raw.text.split('\n') {
            let is_first_line = first_line;
            first_line = false;
            if line.trim().is_empty() {
                continue;
            }
            match parse_persisted_line(line) {
                Some(parsed) => parsed_entries.push(parsed),
                None => {
                    // A bounded tail read can start mid-line; that deliberately
                    // truncated first fragment is not evidence of corruption.
                    if !(is_first_line && raw.truncated_prefix) {
                        invalid = true;
                    }
                }
            }
        }
        let mut state = self.lock();
        if invalid {
            state.persistence_locked = true;
        }
        for parsed in parsed_entries {
            if parsed.expires_at <= now || parsed.body.len() > self.max_bytes {
                continue;
            }
            if let Some(position) = state
                .entries
                .iter()
                .position(|(scope, _)| *scope == parsed.scope)
            {
                let (_, existing) = state.entries.remove(position);
                self.forget_locked(&mut state, &existing);
            }
            let body_len = parsed.body.len();
            let entry = Arc::new(Entry::new_done(
                parsed.body_hash,
                parsed.status_code,
                parsed.headers,
                parsed.body,
                parsed.expires_at,
            ));
            state.entries.push((parsed.scope, entry));
            state.total_bytes = state.total_bytes.saturating_add(body_len);
            while state.entries.len() > self.max_entries || state.total_bytes > self.max_total_bytes
            {
                if state.entries.is_empty() {
                    break;
                }
                let (_, removed) = state.entries.remove(0);
                self.forget_locked(&mut state, &removed);
            }
        }
        drop(state);
        if invalid {
            if let Some(logger) = &self.logger {
                logger.warn(
                    crate::logger::LogFields::new(),
                    "idempotency store file contains invalid or unknown records; preserving it and disabling persistence",
                );
            }
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PersistedRecord<'a> {
    scope: &'a str,
    body_hash: &'a str,
    status_code: u16,
    headers: &'a IdempotencyHeaders,
    body_base64: String,
    #[serde(serialize_with = "serialize_js_number")]
    expires_at: f64,
}

fn serialize_js_number<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if *value == 0.0 {
        return serializer.serialize_i64(0);
    }
    if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_992.0 {
        return serializer.serialize_i64(*value as i64);
    }
    serializer.serialize_f64(*value)
}

struct PersistedEntry {
    scope: String,
    body_hash: String,
    status_code: u16,
    headers: IdempotencyHeaders,
    body: Vec<u8>,
    expires_at: f64,
}

fn parse_persisted_headers(value: Option<&Value>) -> Option<IdempotencyHeaders> {
    let Some(Value::Object(map)) = value else {
        return None;
    };
    // Validate every value before filtering, matching parsePersistedHeaders().
    for header in map.values() {
        match header {
            Value::String(_) => {}
            Value::Array(items) if items.iter().all(Value::is_string) => {}
            _ => return None,
        }
    }
    let mut headers = IdempotencyHeaders::new();
    for (name, header) in map {
        if !is_representation_header(name) {
            continue;
        }
        let lower = name.to_ascii_lowercase();
        match header {
            Value::String(text) => headers.set_values(lower, HeaderValues::Single(text.clone())),
            Value::Array(items) => headers.set_values(
                lower,
                HeaderValues::Multi(
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect(),
                ),
            ),
            _ => unreachable!("validated above"),
        }
    }
    Some(headers)
}

fn decode_persisted_body(value: &str) -> Option<Vec<u8>> {
    let bytes = value.as_bytes();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut end = bytes.len();
    let mut padding = 0usize;
    while end > 0 && bytes[end - 1] == b'=' {
        end -= 1;
        padding += 1;
        if padding > 2 {
            return None;
        }
    }
    if !bytes[..end]
        .iter()
        .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'+' || *byte == b'/')
    {
        return None;
    }
    let engine = base64::engine::general_purpose::STANDARD;
    let decoded = engine.decode(bytes).ok()?;
    // Canonical re-encoding check: Buffer.from(value, "base64").toString("base64") === value.
    if engine.encode(&decoded).as_bytes() != bytes {
        return None;
    }
    Some(decoded)
}

fn is_lower_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn parse_persisted_line(line: &str) -> Option<PersistedEntry> {
    let parsed: Value = serde_json::from_str(line).ok()?;
    let record = parsed.as_object()?;
    let scope = record.get("scope")?.as_str()?;
    let scope_units = scope.encode_utf16().count();
    if scope_units == 0 || scope_units > 1_024 {
        return None;
    }
    let hash = record.get("bodyHash")?.as_str()?;
    if !is_lower_hex_64(hash) {
        return None;
    }
    let number = record.get("statusCode")?.as_number()?;
    let status_code = if let Some(integer) = number.as_u64() {
        if !(100..=599).contains(&integer) {
            return None;
        }
        integer as u16
    } else {
        let float = number.as_f64()?;
        if !float.is_finite() || float.fract() != 0.0 || !(100.0..=599.0).contains(&float) {
            return None;
        }
        float as u16
    };
    let headers = parse_persisted_headers(record.get("headers"))?;
    let body_base64 = record.get("bodyBase64")?.as_str()?;
    let body = decode_persisted_body(body_base64)?;
    let expires_at = record.get("expiresAt")?.as_f64()?;
    if !expires_at.is_finite() || expires_at <= 0.0 {
        return None;
    }
    Some(PersistedEntry {
        scope: scope.to_string(),
        body_hash: hash.to_string(),
        status_code,
        headers,
        body,
        expires_at,
    })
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

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn write_file_atomic(file_path: &Path, contents: &str) -> std::io::Result<()> {
    let parent = file_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let basename = file_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "idempotency.jsonl".to_string());
    let counter = TEMP_FILE_COUNTER.fetch_add(1, AtomicOrdering::Relaxed) + 1;
    let random = uuid::Uuid::new_v4().simple().to_string();
    let suffix = &random[..8];
    let temp_path = parent.join(format!(
        ".{basename}.{}.{}.{}.tmp",
        std::process::id(),
        counter,
        suffix
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(&temp_path)?;
    let result = (|| -> std::io::Result<()> {
        let mut file = file;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp_path, file_path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp_path);
    }
    result
}

// ------------------------------------------------------------------ store ---

/// Bounded idempotency store. Clones share one state and persistence path.
#[derive(Clone)]
pub struct IdempotencyStore {
    inner: Arc<StoreInner>,
}

impl IdempotencyStore {
    /// Build a store from explicit options (memory-only unless `persist_path`).
    pub fn new(options: IdempotencyStoreOptions) -> Self {
        Self::with_write_fn(options, Arc::new(write_file_atomic))
    }

    fn with_write_fn(options: IdempotencyStoreOptions, write_file: PersistWriteFn) -> Self {
        let ttl_ms = options.ttl_ms.unwrap_or(IDEMPOTENCY_TTL_MS);
        let max_entries = options.max_entries.unwrap_or(IDEMPOTENCY_MAX_ENTRIES);
        let max_bytes = options.max_bytes.unwrap_or(IDEMPOTENCY_MAX_RESPONSE_BYTES);
        let max_total_bytes = options
            .max_total_bytes
            .unwrap_or(IDEMPOTENCY_MAX_TOTAL_BYTES);
        let now: IdempotencyClock = options.now.unwrap_or_else(|| Arc::new(system_now_ms));
        let max_file_bytes = options
            .max_file_bytes
            .unwrap_or_else(|| ((max_total_bytes as f64) * 1.5).ceil() as usize + 1024 * 1024)
            .max(1);
        let writer = options
            .persist_path
            .as_ref()
            .and_then(|path| PersistenceWriter::start(path.clone(), Arc::clone(&write_file)));
        if options.persist_path.is_some() && writer.is_none() {
            if let Some(logger) = &options.logger {
                logger.warn(
                    crate::logger::LogFields::new(),
                    "could not start idempotency persistence writer; continuing without persistence",
                );
            }
        }
        let store = Self {
            inner: Arc::new(StoreInner {
                state: Mutex::new(StoreState::default()),
                ttl_ms,
                max_entries,
                max_bytes,
                max_total_bytes,
                persist_path: options.persist_path,
                max_file_bytes,
                now,
                logger: options.logger,
                writer,
            }),
        };
        store.inner.load_persisted();
        store
    }

    /// Build the process-local store, wiring `config.idempotency_path`.
    pub fn from_config(config: &Config, logger: Logger) -> Self {
        Self::new(IdempotencyStoreOptions {
            persist_path: config.idempotency_path.clone(),
            logger: Some(logger),
            ..Default::default()
        })
    }

    /// Number of live entries after pruning expired ones.
    pub fn size(&self) -> usize {
        let mut state = self.inner.lock();
        let now = (self.inner.now)();
        let removed = self.inner.prune_locked(&mut state, now);
        if removed {
            self.inner.persist_locked(&state);
        }
        state.entries.len()
    }

    /// Wait until every persistence snapshot queued so far has been written.
    ///
    /// Returns true when the writer is idle or was not started (memory-only
    /// store), false when the writer failed. Normal request handling never
    /// waits on persistence; this is for explicit shutdown and tests.
    pub fn flush_persistence(&self) -> bool {
        self.inner.flush_persistence()
    }

    /// Handle idempotency for one request.
    ///
    /// Returns `Bypass` when the method/route/key is not applicable, `Replay`
    /// when a completed response must be replayed (the caller must stop),
    /// `Capture` when this request is the new owner and must feed the response
    /// into the capture handle, and `Uncached` when there was no capacity so the
    /// request should execute without caching. Invalid keys produce the
    /// documented 400; a reused key with a different body produces 409.
    ///
    /// Duplicate pending requests wait for the owner to finish; if the owner
    /// disconnects, is abandoned or becomes oversized, the waiter becomes the
    /// new owner on its next loop iteration (exactly like the oracle).
    pub async fn handle(
        &self,
        method: &str,
        matched_route: Option<&str>,
        headers: &HeaderMap,
        body: &Value,
        caller_fingerprint: &str,
    ) -> Result<IdempotencyDecision, ApiError> {
        self.handle_with_cancel(
            method,
            matched_route,
            headers,
            body,
            caller_fingerprint,
            None,
        )
        .await
    }

    /// Cancellable variant of [`Self::handle`].
    ///
    /// While a duplicate request waits for the pending owner, cancelling
    /// `cancel` resolves the wait with the documented 499 abort error instead
    /// of leaving the waiter parked after the caller disconnected.
    pub async fn handle_with_cancel(
        &self,
        method: &str,
        matched_route: Option<&str>,
        headers: &HeaderMap,
        body: &Value,
        caller_fingerprint: &str,
        cancel: Option<&CancelToken>,
    ) -> Result<IdempotencyDecision, ApiError> {
        if method != "POST" {
            return Ok(IdempotencyDecision::Bypass);
        }
        let Some(route) = matched_route.filter(|route| IDEMPOTENCY_PATHS.contains(route)) else {
            return Ok(IdempotencyDecision::Bypass);
        };
        let Some(raw_key) = crate::auth::node_header_value(headers, "idempotency-key") else {
            return Ok(IdempotencyDecision::Bypass);
        };
        if !is_valid_idempotency_key(&raw_key) {
            return Err(ApiError::bad_request(INVALID_KEY_MESSAGE)
                .with_code("invalid_request")
                .with_param("Idempotency-Key"));
        }
        let scope = format!("{caller_fingerprint}\u{0000}{route}\u{0000}{raw_key}");
        let hash = body_hash(body);

        loop {
            enum Action {
                Conflict,
                Replay(IdempotencyReplay),
                Wait(Arc<Entry>),
                Uncached,
                Capture(Arc<Entry>),
            }
            // The same-scope lookup, capacity check/eviction, persistence and
            // pending-entry insertion all happen under this one state lock.
            // Two concurrent first owners (or waiters waking together after an
            // abandon/disconnect) therefore cannot both observe "no entry" and
            // both become owners: the second task either sees the first pending
            // entry and waits, or replays the completed one.
            let action = {
                let mut state = self.inner.lock();
                let now = (self.inner.now)();
                if self.inner.prune_locked(&mut state, now) {
                    self.inner.persist_locked(&state);
                }
                if let Some(position) = state
                    .entries
                    .iter()
                    .position(|(entry_scope, _)| *entry_scope == scope)
                {
                    let entry = Arc::clone(&state.entries[position].1);
                    if entry.body_hash != hash {
                        Action::Conflict
                    } else {
                        let replay = {
                            let inner = entry.lock();
                            if inner.state == EntryState::Pending {
                                None
                            } else {
                                let body = build_body(&inner);
                                let mut replay_headers = inner.headers.clone();
                                replay_headers.insert_raw_single("idempotency-replayed", "true");
                                Some(IdempotencyReplay {
                                    status_code: inner.status_code,
                                    headers: replay_headers,
                                    body,
                                })
                            }
                        };
                        match replay {
                            Some(replay) => Action::Replay(replay),
                            None => Action::Wait(entry),
                        }
                    }
                } else {
                    let (had_capacity, removed) = self.inner.has_capacity_locked(&mut state);
                    // Capacity eviction can remove completed entries from disk
                    // even though this new request is still pending and not
                    // itself persisted.
                    let has_completed = state
                        .entries
                        .iter()
                        .any(|(_, entry)| entry.lock().state == EntryState::Done);
                    if removed || !has_completed {
                        self.inner.persist_locked(&state);
                    }
                    if !had_capacity {
                        Action::Uncached
                    } else {
                        let entry = Arc::new(Entry::new_pending(hash.clone()));
                        state.entries.push((scope.clone(), Arc::clone(&entry)));
                        Action::Capture(entry)
                    }
                }
            };
            match action {
                Action::Conflict => return Err(conflict_error()),
                Action::Replay(replay) => return Ok(IdempotencyDecision::Replay(replay)),
                Action::Uncached => return Ok(IdempotencyDecision::Uncached),
                Action::Capture(entry) => {
                    return Ok(IdempotencyDecision::Capture(IdempotencyCapture {
                        store: self.clone(),
                        scope,
                        entry,
                    }))
                }
                Action::Wait(entry) => {
                    let mut receiver = entry.settled.subscribe();
                    loop {
                        if *receiver.borrow() {
                            break;
                        }
                        if let Some(token) = cancel {
                            if token.is_cancelled() {
                                return Err(aborted_error());
                            }
                            tokio::select! {
                                biased;
                                _ = token.cancelled() => return Err(aborted_error()),
                                changed = receiver.changed() => {
                                    if changed.is_err() {
                                        break;
                                    }
                                }
                            }
                        } else if receiver.changed().await.is_err() {
                            break;
                        }
                    }
                    // The owner finished, failed or was abandoned: re-evaluate
                    // and race for ownership atomically on the next iteration.
                }
            }
        }
    }

    /// Drop a pending capture for a request rejected by admission control.
    ///
    /// Returns true when a pending entry was removed. Completed entries are
    /// never abandoned; the rejection is not cached or persisted, so a retry
    /// with the same key executes normally once permitted.
    pub fn abandon(
        &self,
        method: &str,
        matched_route: Option<&str>,
        headers: &HeaderMap,
        caller_fingerprint: &str,
    ) -> bool {
        if method != "POST" {
            return false;
        }
        let Some(route) = matched_route.filter(|route| IDEMPOTENCY_PATHS.contains(route)) else {
            return false;
        };
        let Some(raw_key) = crate::auth::node_header_value(headers, "idempotency-key") else {
            return false;
        };
        if !is_valid_idempotency_key(&raw_key) {
            return false;
        }
        let scope = format!("{caller_fingerprint}\u{0000}{route}\u{0000}{raw_key}");
        let mut state = self.inner.lock();
        let Some(position) = state
            .entries
            .iter()
            .position(|(entry_scope, _)| *entry_scope == scope)
        else {
            return false;
        };
        let entry = Arc::clone(&state.entries[position].1);
        let mut inner = entry.lock();
        if inner.state != EntryState::Pending {
            return false;
        }
        state.entries.remove(position);
        inner.oversize = true;
        inner.finished = true;
        let bytes = inner.bytes;
        state.total_bytes = state.total_bytes.saturating_sub(bytes);
        inner.bytes = 0;
        inner.chunks.clear();
        drop(inner);
        drop(state);
        entry.settled.send_replace(true);
        true
    }
}

impl Default for IdempotencyStore {
    fn default() -> Self {
        Self::new(IdempotencyStoreOptions::default())
    }
}

fn build_body(inner: &EntryInner) -> Vec<u8> {
    if let Some(body) = &inner.done_body {
        return body.to_vec();
    }
    let mut body = Vec::with_capacity(inner.bytes);
    for chunk in &inner.chunks {
        body.extend_from_slice(chunk);
    }
    body
}

fn conflict_error() -> ApiError {
    ApiError::new(
        409,
        ErrorKind::InvalidRequestError,
        "This Idempotency-Key was already used with a different request body.",
        ApiErrorOptions {
            code: Some("idempotency_key_reused".to_string()),
            param: Some("Idempotency-Key".to_string()),
            ..Default::default()
        },
    )
}

fn aborted_error() -> ApiError {
    ApiError::new(
        499,
        ErrorKind::TimeoutError,
        "Request was aborted.",
        ApiErrorOptions::default(),
    )
}

fn is_valid_idempotency_key(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

fn system_now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Outcome of [`IdempotencyStore::handle`].
#[derive(Debug)]
pub enum IdempotencyDecision {
    /// Not a model POST, no `Idempotency-Key`, or an unsupported route.
    Bypass,
    /// Replay this completed response and stop processing. Attach the current
    /// `x-request-id` and request-specific headers (CORS/vary/retry-after) fresh.
    Replay(IdempotencyReplay),
    /// This request owns the key; feed the response into the capture handle.
    Capture(IdempotencyCapture),
    /// No capacity: execute normally without caching.
    Uncached,
}

/// Capture handle for a new idempotency owner.
///
/// Feed the response head once (`record_head`/`record_head_ordered`) and every
/// response body chunk (`record_chunk`), then call `finish()` when the response
/// completes (including a hijacked SSE stream). Dropping without `finish`
/// treats the request as disconnected and releases the key. Capturing is
/// synchronous, bounded and non-blocking: once a size cap is crossed it stops
/// storing bytes while the response continues to stream, so a slow reader never
/// grows an unbounded mirror.
pub struct IdempotencyCapture {
    store: IdempotencyStore,
    scope: String,
    entry: Arc<Entry>,
}

impl std::fmt::Debug for IdempotencyCapture {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The scope contains the caller fingerprint, route and raw key; never
        // expose it (or any captured bytes) through Debug.
        formatter
            .debug_struct("IdempotencyCapture")
            .field("recording", &self.is_recording())
            .finish()
    }
}

impl IdempotencyCapture {
    /// Scope identity (caller fingerprint + route + key).
    pub fn scope(&self) -> &str {
        &self.scope
    }

    /// True while this capture is still pending and under its byte caps.
    pub fn is_recording(&self) -> bool {
        let inner = self.entry.lock();
        inner.state == EntryState::Pending && !inner.oversize && !inner.finished
    }

    /// Record the response status and representation headers from a header map.
    pub fn record_head(&self, status_code: u16, headers: &HeaderMap) -> bool {
        self.record_head_ordered(status_code, &IdempotencyHeaders::from_headers(headers))
    }

    /// Record the response status and ordered representation headers.
    pub fn record_head_ordered(&self, status_code: u16, headers: &IdempotencyHeaders) -> bool {
        let mut inner = self.entry.lock();
        if inner.state != EntryState::Pending || inner.oversize || inner.finished {
            return false;
        }
        inner.status_code = status_code;
        inner.headers = headers.clone();
        true
    }

    /// Record one response chunk (buffered JSON or raw SSE bytes).
    ///
    /// Returns false when the chunk was not recorded (oversize, abandoned,
    /// finished or disconnected). Once false, later chunks are also ignored and
    /// the response should continue normally without caching.
    pub fn record_chunk(&self, chunk: &[u8]) -> bool {
        let mut state = self.store.inner.lock();
        let mut inner = self.entry.lock();
        if inner.state != EntryState::Pending || inner.oversize || inner.finished {
            return false;
        }
        inner.bytes = inner.bytes.saturating_add(chunk.len());
        state.total_bytes = state.total_bytes.saturating_add(chunk.len());
        if inner.bytes > self.store.inner.max_bytes
            || state.total_bytes > self.store.inner.max_total_bytes
        {
            inner.oversize = true;
            let bytes = inner.bytes;
            state.total_bytes = state.total_bytes.saturating_sub(bytes);
            inner.bytes = 0;
            inner.chunks.clear();
            return false;
        }
        inner.chunks.push(chunk.to_vec());
        true
    }

    /// Mark the response complete and cache it when within limits.
    ///
    /// Returns true when the entry was cached (or already finished); false when
    /// it was oversized or aborted and released instead.
    pub fn finish(&self) -> bool {
        self.finalize(true)
    }

    /// Release the key without caching (disconnect/abandonment).
    pub fn abort(&self) -> bool {
        self.finalize(false)
    }

    fn finalize(&self, completed: bool) -> bool {
        let mut state = self.store.inner.lock();
        let now = (self.store.inner.now)() as f64;
        let mut inner = self.entry.lock();
        if inner.finished {
            return false;
        }
        if inner.oversize || !completed {
            inner.finished = true;
            if let Some(position) = state
                .entries
                .iter()
                .position(|(scope, entry)| *scope == self.scope && Arc::ptr_eq(entry, &self.entry))
            {
                state.entries.remove(position);
                let bytes = inner.bytes;
                state.total_bytes = state.total_bytes.saturating_sub(bytes);
                inner.bytes = 0;
                inner.chunks.clear();
            } else {
                // Nothing to subtract: the entry was already removed.
                inner.bytes = 0;
                inner.chunks.clear();
                inner.done_body = None;
            }
            drop(inner);
            drop(state);
            self.entry.settled.send_replace(true);
            return false;
        }
        inner.state = EntryState::Done;
        inner.finished = true;
        inner.expires_at = Some(now + self.store.inner.ttl_ms as f64);
        let mut body = Vec::with_capacity(inner.bytes);
        for chunk in &inner.chunks {
            body.extend_from_slice(chunk);
        }
        inner.chunks.clear();
        inner.done_body = Some(Arc::from(body));
        drop(inner);
        self.store.inner.persist_locked(&state);
        drop(state);
        self.entry.settled.send_replace(true);
        true
    }
}

impl Drop for IdempotencyCapture {
    fn drop(&mut self) {
        let _ = self.finalize(false);
    }
}

// -------------------------------------------------------------- body hash ---

fn json_quote(value: &str) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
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

fn js_string_cmp(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

/// `JSON.stringify` with sorted object keys, matching `stableStringify()` in
/// `src/http/idempotency.ts` (including JS number/spelling semantics).
fn stable_stringify(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(number) => number
            .as_f64()
            .map(js_number)
            .unwrap_or_else(|| number.to_string()),
        Value::String(text) => json_quote(text),
        Value::Array(items) => {
            let parts: Vec<String> = items.iter().map(stable_stringify).collect();
            format!("[{}]", parts.join(","))
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|left, right| js_string_cmp(left, right));
            let parts: Vec<String> = keys
                .into_iter()
                .map(|key| {
                    format!(
                        "{}:{}",
                        json_quote(key),
                        map.get(key.as_str())
                            .map(stable_stringify)
                            .unwrap_or_else(|| "null".to_string())
                    )
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
    }
}

fn body_hash(body: &Value) -> String {
    let digest = Sha256::digest(stable_stringify(body).as_bytes());
    hex::encode(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    fn request_headers(key: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("idempotency-key"),
            HeaderValue::from_str(key).expect("header value"),
        );
        headers
    }

    #[test]
    fn persistence_runs_on_background_writer_without_blocking_finish_or_store_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("idempotency.jsonl");
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        let first_write = Arc::new(AtomicBool::new(true));
        let write_fn: PersistWriteFn = Arc::new(move |target: &Path, contents: &str| {
            if first_write.swap(false, AtomicOrdering::SeqCst) {
                entered_tx.send(()).expect("signal writer entered");
                release_rx.lock().unwrap().recv().expect("release writer");
            }
            std::fs::write(target, contents)
        });
        let store = IdempotencyStore::with_write_fn(
            IdempotencyStoreOptions {
                persist_path: Some(path.clone()),
                max_total_bytes: Some(512),
                now: Some(Arc::new(|| 1_000)),
                ..Default::default()
            },
            write_fn,
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let body = serde_json::json!({"model":"m","messages":[]});

        let first = match runtime
            .block_on(store.handle(
                "POST",
                Some("/v1/chat/completions"),
                &request_headers("first"),
                &body,
                "anonymous",
            ))
            .expect("first handle")
        {
            IdempotencyDecision::Capture(capture) => capture,
            other => panic!("expected capture, got {other:?}"),
        };
        assert!(first.record_head_ordered(
            200,
            &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
        ));
        assert!(first.record_chunk(b"first-body"));

        let (result_tx, result_rx) = mpsc::channel();
        let finisher = std::thread::spawn(move || {
            let started = Instant::now();
            let finished = first.finish();
            let _ = result_tx.send((finished, started.elapsed()));
        });
        let (finished, elapsed) = match result_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(result) => result,
            Err(_) => {
                let _ = release_tx.send(());
                let _ = finisher.join();
                panic!("finish() blocked on persistence I/O");
            }
        };
        finisher.join().expect("finisher thread");
        assert!(finished);
        assert!(
            elapsed < Duration::from_millis(500),
            "finish() blocked for {elapsed:?}"
        );
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer entered blocked write");

        // The store lock is free while the writer is blocked on I/O.
        let (size_tx, size_rx) = mpsc::channel();
        let store_for_size = store.clone();
        let sizer = std::thread::spawn(move || {
            let _ = size_tx.send(store_for_size.size());
        });
        let size = size_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("size() must not block on the persistence writer");
        sizer.join().expect("sizer thread");
        assert_eq!(size, 1);

        let second = match runtime
            .block_on(store.handle(
                "POST",
                Some("/v1/chat/completions"),
                &request_headers("second"),
                &body,
                "anonymous",
            ))
            .expect("second handle")
        {
            IdempotencyDecision::Capture(capture) => capture,
            other => panic!("expected capture, got {other:?}"),
        };
        assert!(second.record_head_ordered(
            200,
            &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
        ));
        assert!(second.record_chunk(b"second-body"));
        let started = Instant::now();
        assert!(second.finish());
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "second finish() blocked on the blocked persistence writer"
        );

        release_tx.send(()).expect("release writer");
        assert!(store.flush_persistence());
        let contents = std::fs::read_to_string(&path).expect("persisted file");
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2, "latest coalesced snapshot wins");
        let scopes: Vec<String> = lines
            .iter()
            .map(|line| {
                serde_json::from_str::<Value>(line).expect("persisted line")["scope"]
                    .as_str()
                    .expect("scope")
                    .to_string()
            })
            .collect();
        assert!(scopes.iter().any(|scope| scope.ends_with("\u{0}first")));
        assert!(scopes.iter().any(|scope| scope.ends_with("\u{0}second")));
    }
}
