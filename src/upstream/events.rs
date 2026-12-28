//! Server-sent-event hub for `GET /api/event`.
//!
//! Port of `src/upstream/events.ts`. A single global upstream subscription is
//! shared by every in-flight completion; frames are dispatched to listeners
//! keyed by session id. The stream is documented as volatile by OpenCode ("a
//! slow consumer overflows and fails the stream, and events during
//! disconnection are missed"), so the hub reconnects automatically and notifies
//! subscribers; completions use that signal to reconcile a gap after the grace
//! window.
//!
//! The hub keeps a callback API ([`EventHub::subscribe`]) that mirrors the
//! Node oracle and a bounded async stream API ([`EventHub::subscribe_stream`])
//! whose queue is capped by `OPENCODE_QUEUE_MAX_EVENTS`. Overflow and reconnect
//! gaps are latched on the [`EventSubscription`] so a turn fails through
//! `event_stream_lost` instead of growing the heap or reporting a truncated
//! answer as a normal stop.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{Stream, StreamExt};
use reqwest::header::{ACCEPT, AUTHORIZATION};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::config::Config;
use crate::logger::{LogFields, Logger};
use crate::metrics::Metrics;
use crate::upstream::client::OpencodeClient;
use crate::upstream::process::basic_auth_header;
use crate::CancelToken;

/// Documented upstream heartbeat period; three missed beats mean a half-open socket.
pub const HEARTBEAT_INTERVAL_MS: u64 = 15_000;
/// The idle-read watchdog: three documented heartbeats.
pub const IDLE_READ_TIMEOUT_MS: u64 = HEARTBEAT_INTERVAL_MS * 3;

/// Initial reconnect delay; doubles up to [`MAX_RECONNECT_DELAY_MS`].
pub const INITIAL_RECONNECT_DELAY_MS: u64 = 250;
pub const MAX_RECONNECT_DELAY_MS: u64 = 5_000;

/// A connection must stay up this long before the backoff is reset.
///
/// An upstream that accepts `/api/event` and immediately ends the body (the
/// documented slow-consumer overflow) must not reset the delay as soon as the
/// response head arrived, or it would be polled four times per second for the
/// life of the process.
pub const HEALTHY_CONNECTION_MS: u64 = 5_000;

/// Hard cap on the unterminated frame remainder kept between reads.
///
/// A stream that never sends a blank line would otherwise grow the buffer
/// without bound, and every chunk would rescan the whole buffer, i.e. O(buffer)
/// per chunk and quadratic CPU for the life of the stream.
pub const MAX_FRAME_BUFFER_BYTES: usize = 1024 * 1024;

/// Default timeout for [`EventHub::ensure_connected`] callers.
pub const DEFAULT_ENSURE_CONNECTED_MS: u64 = 5_000;

/// One parsed upstream event frame.
///
/// The SSE `event:` field is not used by OpenCode: the discriminator lives
/// inside the JSON (`type`), which is exposed as [`EventEnvelope::kind`]. `id`,
/// `created` and `data` are copied from the frame; extra top-level fields are
/// not retained.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct EventEnvelope {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created: Option<i64>,
    #[serde(default)]
    pub data: Value,
}

/// Why a parsed frame was not delivered to a listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventFrameDropReason {
    Malformed,
    NoSession,
    NoSubscriber,
}

impl EventFrameDropReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::NoSession => "no_session",
            Self::NoSubscriber => "no_subscriber",
        }
    }
}

/// Counters for the bounded `event_frames_dropped_total` metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct EventFrameDropCounts {
    pub malformed: u64,
    pub no_session: u64,
    pub no_subscriber: u64,
}

/// Why a connection attempt ended and scheduled a reconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectReason {
    Idle,
    Ended,
    Rejected,
}

impl ReconnectReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Ended => "ended",
            Self::Rejected => "rejected",
        }
    }
}

/// Read-only diagnostics an operator can inspect without reconnecting the hub.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventStreamSnapshot {
    pub started: bool,
    pub connected: bool,
    pub generation: u64,
    pub reconnect_delay_ms: u64,
    /// Epoch milliseconds, or `null` when the hub has never observed one.
    pub last_connected_at: Option<u64>,
    pub last_frame_at: Option<u64>,
    pub last_reconnect_at: Option<u64>,
    pub reconnect_count: u64,
    pub frame_count: u64,
    pub dropped_frames: EventFrameDropCounts,
}

/// Test seam invoked synchronously at a hub transition. Production leaves
/// every hook unset; concurrency tests use them to hold a transition open and
/// force a deterministic interleaving.
pub type EventHubHook = Arc<dyn Fn() + Send + Sync + 'static>;

/// Overrides for [`EventHub`]. Production leaves these unset.
#[derive(Clone, Default)]
pub struct EventHubOptions {
    /// Override the idle-read watchdog; tests use a small value instead of
    /// waiting 45 s.
    pub idle_timeout_ms: Option<u64>,
    /// Test seam invoked before a `server.connected` frame acquires the state
    /// lock, so a concurrent `stop()` can deterministically win.
    pub before_connected_commit: Option<EventHubHook>,
    /// Test seam invoked after a `server.connected` frame has committed and
    /// published connectivity, with the state lock released.
    pub after_connected_commit: Option<EventHubHook>,
    /// Test seam invoked after `ensure_connected()` starts the loop and before
    /// it registers its waiter, so a concurrent `stop()` can interleave there.
    pub after_ensure_start: Option<EventHubHook>,
}

impl fmt::Debug for EventHubOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EventHubOptions")
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .field(
                "before_connected_commit",
                &self.before_connected_commit.is_some(),
            )
            .field(
                "after_connected_commit",
                &self.after_connected_commit.is_some(),
            )
            .field("after_ensure_start", &self.after_ensure_start.is_some())
            .finish()
    }
}

/// Callback registered for one session's events.
pub type EventListener = Arc<dyn Fn(EventEnvelope) + Send + Sync + 'static>;
/// Callback notified after a connected event stream was lost.
pub type ReconnectListener = Arc<dyn Fn() + Send + Sync + 'static>;

struct ListenerEntry {
    id: u64,
    listener: EventListener,
}

struct HubState {
    running: bool,
    generation: u64,
    connected: bool,
    reconnect_delay_ms: u64,
    /// When `server.connected` was parsed on the current connection.
    connected_at: Option<u64>,
    /// Most recent `server.connected` frame, retained across disconnects.
    last_connected_at: Option<u64>,
    /// Most recent parsed data frame of any type.
    last_frame_at: Option<u64>,
    last_reconnect_at: Option<u64>,
    reconnect_count: u64,
    frame_count: u64,
    dropped_frames: EventFrameDropCounts,
    drop_reason: Option<ReconnectReason>,
    controller: Option<(u64, CancelToken)>,
    next_controller_id: u64,
    next_listener_id: u64,
    next_waiter_id: u64,
    listeners: HashMap<String, Vec<ListenerEntry>>,
    reconnect_listeners: HashMap<u64, ReconnectListener>,
    waiters: Vec<(u64, oneshot::Sender<bool>)>,
}

struct HubInner {
    client: OpencodeClient,
    metrics: Metrics,
    log: Logger,
    idle_timeout_ms: u64,
    queue_max_events: u64,
    before_connected_commit: Option<EventHubHook>,
    after_connected_commit: Option<EventHubHook>,
    after_ensure_start: Option<EventHubHook>,
    state: Mutex<HubState>,
}

fn lock_state(state: &Mutex<HubState>) -> MutexGuard<'_, HubState> {
    state.lock().unwrap_or_else(|error| error.into_inner())
}

fn is_current_locked(state: &HubState, generation: u64) -> bool {
    state.running && state.generation == generation
}

impl HubInner {
    fn is_current(&self, generation: u64) -> bool {
        let state = lock_state(&self.state);
        is_current_locked(&state, generation)
    }

    fn reconnect_delay_ms(&self) -> u64 {
        lock_state(&self.state).reconnect_delay_ms
    }

    async fn run_loop(self: Arc<Self>, generation: u64) {
        while self.is_current(generation) {
            self.set_drop_reason(generation, None);
            if let Err(message) = self.connect_once(generation).await {
                if !self.is_current(generation) {
                    return;
                }
                self.log.debug(
                    LogFields::new().string("err", message),
                    "event stream ended",
                );
            }
            // A `stop()` replaced this loop while it was parked: never reconnect
            // next to the new one, and never touch shared state on its behalf.
            if !self.is_current(generation) {
                return;
            }
            self.record_disconnect(generation);
            if !self.is_current(generation) {
                return;
            }
            let delay = self.reconnect_delay_ms();
            tokio::time::sleep(Duration::from_millis(delay)).await;
            if !self.is_current(generation) {
                return;
            }
            let mut state = lock_state(&self.state);
            if is_current_locked(&state, generation)
                && state.reconnect_delay_ms < MAX_RECONNECT_DELAY_MS
            {
                state.reconnect_delay_ms = std::cmp::min(
                    state.reconnect_delay_ms.saturating_mul(2),
                    MAX_RECONNECT_DELAY_MS,
                );
            }
        }
    }

    fn set_drop_reason(&self, generation: u64, reason: Option<ReconnectReason>) {
        let mut state = lock_state(&self.state);
        if is_current_locked(&state, generation) {
            state.drop_reason = reason;
        }
    }

    /// Book-keeping for a connection that just ended, run only by the live loop.
    fn record_disconnect(&self, generation: u64) {
        let (was_connected, connected_at, reconnect_listeners) = {
            let mut state = lock_state(&self.state);
            if !is_current_locked(&state, generation) {
                return;
            }
            let was_connected = state.connected;
            let connected_at = state.connected_at;
            let reason = state.drop_reason.take().unwrap_or(ReconnectReason::Ended);
            state.reconnect_count = state.reconnect_count.saturating_add(1);
            let now = now_ms();
            state.last_reconnect_at = Some(now);
            state.connected = false;
            state.connected_at = None;
            // Every ended attempt is a reconnect trigger, including one that never
            // reached `server.connected`.
            self.metrics
                .event_stream_reconnects
                .inc_one(&[("reason", reason.as_str())]);
            if !was_connected {
                return;
            }
            self.metrics.event_stream.set(&[], 0.0);
            let listeners: Vec<ReconnectListener> =
                state.reconnect_listeners.values().cloned().collect();
            (was_connected, connected_at, listeners)
        };
        if !was_connected {
            return;
        }
        for listener in reconnect_listeners {
            if !self.is_current(generation) {
                return;
            }
            // Listener errors/panics must not kill the hub.
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| listener()));
        }
        // A connection that survived long enough to prove it works resets the
        // backoff; a flapping one keeps doubling it.
        let lifetime = connected_at
            .map(|at| now_ms().saturating_sub(at))
            .unwrap_or(0);
        if lifetime >= HEALTHY_CONNECTION_MS {
            let mut state = lock_state(&self.state);
            if is_current_locked(&state, generation) {
                state.reconnect_delay_ms = INITIAL_RECONNECT_DELAY_MS;
            }
        }
    }

    async fn connect_once(self: &Arc<Self>, generation: u64) -> Result<(), String> {
        let endpoint = self
            .client
            .endpoint()
            .await
            .map_err(|error| error.to_string())?;
        if !self.is_current(generation) {
            return Ok(());
        }
        let token = CancelToken::new();
        let Some(attempt_id) = self.install_controller(generation, &token) else {
            return Ok(());
        };
        let _attempt = AttemptGuard {
            hub: self.clone(),
            id: attempt_id,
            token: token.clone(),
        };

        let base = endpoint.url.as_str().trim_end_matches('/').to_string();
        let url = format!("{base}/api/event");
        let http = self
            .client
            .http_client()
            .map_err(|error| error.to_string())?;
        let mut builder = http
            .get(&url)
            .header(ACCEPT, "text/event-stream")
            .header("cache-control", "no-cache");
        if let Some(authorization) = basic_auth_header(endpoint.password.as_deref()) {
            builder = builder.header(AUTHORIZATION, authorization);
        }

        let idle = Duration::from_millis(self.idle_timeout_ms);
        // The connect timer bounds the response head only. It is dropped as soon
        // as the head arrives; the read loop below then owns the idle watchdog.
        let response = tokio::select! {
            _ = token.cancelled() => {
                return Ok(());
            }
            _ = tokio::time::sleep(idle) => {
                self.set_drop_reason(generation, Some(ReconnectReason::Idle));
                return Err(format!(
                    "event stream connect timed out after {} ms",
                    self.idle_timeout_ms
                ));
            }
            result = builder.send() => {
                match result {
                    Ok(response) => response,
                    Err(error) => return Err(error.to_string()),
                }
            }
        };

        if !self.is_current(generation) {
            // A `stop()` (or a stop+start) retired this loop while the head was
            // in flight: release the body instead of leaving an unread stream.
            drop(response);
            return Ok(());
        }
        if !response.status().is_success() {
            let status = response.status().as_u16();
            self.set_drop_reason(generation, Some(ReconnectReason::Rejected));
            // Dropping the response releases the unread body/socket; an upstream
            // that rejects `/api/event` is reconnected to forever otherwise.
            drop(response);
            return Err(format!("event stream rejected with status {status}"));
        }
        if !self.is_current(generation) {
            drop(response);
            return Ok(());
        }
        self.log.debug(
            LogFields::new().string("url", base),
            "event stream connected",
        );

        // Decoder and buffer are locals of this attempt on purpose: half-received
        // frame state must never survive into the next connection.
        let mut stream = response.bytes_stream();
        let mut decoder = Utf8StreamDecoder::new();
        let mut buffer = String::new();
        let mut at_stream_start = true;
        // One watchdog timer for the whole attempt, refreshed before every read
        // instead of allocating a timer per chunk. Expiry drops the body stream
        // below, which settles the pending read and closes the connection.
        let watchdog = tokio::time::sleep(idle);
        tokio::pin!(watchdog);

        loop {
            if !self.is_current(generation) {
                return Ok(());
            }
            watchdog.as_mut().reset(tokio::time::Instant::now() + idle);
            // The watchdog bounds a half-open socket that never rejects `read()`.
            let next = tokio::select! {
                _ = token.cancelled() => {
                    return Ok(());
                }
                _ = &mut watchdog => {
                    self.set_drop_reason(generation, Some(ReconnectReason::Idle));
                    return Err(format!(
                        "event stream idle for {} ms",
                        self.idle_timeout_ms
                    ));
                }
                next = stream.next() => next,
            };
            let chunk = match next {
                None => {
                    self.set_drop_reason(generation, Some(ReconnectReason::Ended));
                    return Ok(());
                }
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => {
                    // Only the idle watchdog may be reported as "idle"; a
                    // transport failure is the stream ending.
                    self.set_drop_reason(generation, Some(ReconnectReason::Ended));
                    return Err(error.to_string());
                }
            };
            if !self.is_current(generation) {
                return Ok(());
            }
            buffer.push_str(&decoder.decode(&chunk));
            if at_stream_start && !buffer.is_empty() {
                at_stream_start = false;
                if buffer.starts_with('\u{FEFF}') {
                    buffer.drain(..'\u{FEFF}'.len_utf8());
                }
            }
            while let Some((index, length)) = find_boundary(&buffer) {
                let frame: String = buffer[..index].to_owned();
                buffer.drain(..index + length);
                self.handle_frame(generation, &frame);
            }
            if buffer.len() > MAX_FRAME_BUFFER_BYTES {
                // No blank line in over a megabyte: drop the unusable partial
                // frame and start the next frame from a clean buffer.
                if !self.is_current(generation) {
                    return Ok(());
                }
                self.drop_frame(generation, EventFrameDropReason::Malformed);
                if self.is_current(generation) {
                    self.log.debug(
                        LogFields::new().unsigned("bytes", buffer.len() as u64),
                        "dropping oversized event frame",
                    );
                }
                buffer.clear();
                // Discard the bytes of a split UTF-8 code point that belong to
                // the dropped frame, so they cannot prefix the next one.
                decoder.discard_pending();
            }
        }
    }

    fn install_controller(&self, generation: u64, token: &CancelToken) -> Option<u64> {
        let mut state = lock_state(&self.state);
        if !is_current_locked(&state, generation) {
            return None;
        }
        state.next_controller_id = state.next_controller_id.saturating_add(1);
        let id = state.next_controller_id;
        state.controller = Some((id, token.clone()));
        Some(id)
    }

    fn clear_controller(&self, id: u64) {
        let mut state = lock_state(&self.state);
        if let Some((current, _)) = &state.controller {
            if *current == id {
                state.controller = None;
            }
        }
    }

    fn drop_frame(&self, generation: u64, reason: EventFrameDropReason) {
        {
            let mut state = lock_state(&self.state);
            if !is_current_locked(&state, generation) {
                return;
            }
            match reason {
                EventFrameDropReason::Malformed => {
                    state.dropped_frames.malformed =
                        state.dropped_frames.malformed.saturating_add(1);
                }
                EventFrameDropReason::NoSession => {
                    state.dropped_frames.no_session =
                        state.dropped_frames.no_session.saturating_add(1);
                }
                EventFrameDropReason::NoSubscriber => {
                    state.dropped_frames.no_subscriber =
                        state.dropped_frames.no_subscriber.saturating_add(1);
                }
            }
        }
        self.metrics
            .event_frames_dropped
            .inc_one(&[("reason", reason.as_str())]);
    }

    fn handle_malformed(&self, generation: u64, frame: &str) {
        if !self.is_current(generation) {
            return;
        }
        self.drop_frame(generation, EventFrameDropReason::Malformed);
        if self.is_current(generation) {
            self.log.debug(
                LogFields::new().string("frame", truncate_frame(frame)),
                "ignoring malformed event frame",
            );
        }
    }

    fn handle_frame(&self, generation: u64, frame: &str) {
        if frame.is_empty() {
            return;
        }
        let mut data_lines: Vec<&str> = Vec::new();
        let mut event_name: Option<&str> = None;
        for line in split_sse_lines(frame) {
            if line.starts_with(':') {
                continue; // heartbeat / comment
            }
            let Some((field, value)) = line.split_once(':') else {
                continue;
            };
            let value = value.strip_prefix(' ').unwrap_or(value);
            if field == "data" {
                data_lines.push(value);
            } else if field == "event" {
                event_name = Some(value);
            }
        }
        if data_lines.is_empty() {
            return;
        }
        let joined = data_lines.join("\n");
        let value: Value = match serde_json::from_str(&joined) {
            Ok(value) => value,
            Err(_) => {
                self.handle_malformed(generation, frame);
                return;
            }
        };
        // Only a JSON object can be a frame: `null`, a bare string/number and an
        // array must be dropped as malformed without tearing down the stream.
        let Some(object) = value.as_object() else {
            self.handle_malformed(generation, frame);
            return;
        };
        let Some(kind) = resolve_kind(object.get("type"), event_name) else {
            return;
        };
        let envelope = EventEnvelope {
            id: object.get("id").and_then(Value::as_str).map(str::to_owned),
            kind: kind.clone(),
            created: object.get("created").and_then(Value::as_i64),
            data: object.get("data").cloned().unwrap_or(Value::Null),
        };

        if kind == "server.connected" {
            if let Some(hook) = &self.before_connected_commit {
                hook();
            }
            {
                let mut state = lock_state(&self.state);
                if !is_current_locked(&state, generation) {
                    return;
                }
                state.frame_count = state.frame_count.saturating_add(1);
                let now = now_ms();
                state.last_frame_at = Some(now);
                state.connected = true;
                state.connected_at = Some(now);
                state.last_connected_at = Some(now);
                // Publish the gauge and wake every waiter under the same lock
                // that commits `connected`: `stop()` zeroes the gauge and drains
                // the waiters under this lock as well, so the two transitions
                // are totally ordered and a stale frame handler can never
                // republish the gauge as 1 after `stop()` returned. Oneshot
                // sends only wake tasks; no user callback runs under the lock.
                self.metrics.event_stream.set(&[], 1.0);
                let waiters = std::mem::take(&mut state.waiters);
                for (_, waiter) in waiters {
                    let _ = waiter.send(true);
                }
            }
            if let Some(hook) = &self.after_connected_commit {
                hook();
            }
            return;
        }

        let action = {
            let mut state = lock_state(&self.state);
            if !is_current_locked(&state, generation) {
                return;
            }
            state.frame_count = state.frame_count.saturating_add(1);
            state.last_frame_at = Some(now_ms());
            let session_id = envelope
                .data
                .get("sessionID")
                .and_then(Value::as_str)
                .map(str::to_owned);
            match session_id {
                None => {
                    state.dropped_frames.no_session =
                        state.dropped_frames.no_session.saturating_add(1);
                    FrameAction::Drop(EventFrameDropReason::NoSession)
                }
                Some(session_id) => {
                    let listeners: Vec<EventListener> = state
                        .listeners
                        .get(&session_id)
                        .map(|entries| entries.iter().map(|entry| entry.listener.clone()).collect())
                        .unwrap_or_default();
                    if listeners.is_empty() {
                        state.dropped_frames.no_subscriber =
                            state.dropped_frames.no_subscriber.saturating_add(1);
                        FrameAction::Drop(EventFrameDropReason::NoSubscriber)
                    } else {
                        FrameAction::Dispatch(listeners)
                    }
                }
            }
        };

        match action {
            FrameAction::Drop(reason) => {
                self.metrics
                    .event_frames_dropped
                    .inc_one(&[("reason", reason.as_str())]);
            }
            FrameAction::Dispatch(listeners) => {
                for listener in listeners {
                    if !self.is_current(generation) {
                        break;
                    }
                    let event = envelope.clone();
                    if let Err(payload) =
                        std::panic::catch_unwind(AssertUnwindSafe(|| listener(event)))
                    {
                        self.log.warn(
                            LogFields::new().string("err", panic_message(payload.as_ref())),
                            "event listener failed",
                        );
                    }
                }
            }
        }
    }
}

enum FrameAction {
    Drop(EventFrameDropReason),
    Dispatch(Vec<EventListener>),
}

struct AttemptGuard {
    hub: Arc<HubInner>,
    id: u64,
    token: CancelToken,
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        // Release the response body / in-flight connect on every exit path.
        self.token.cancel();
        self.hub.clear_controller(self.id);
    }
}

/// Shared event hub over one upstream `GET /api/event` subscription.
#[derive(Clone)]
pub struct EventHub {
    inner: Arc<HubInner>,
}

impl EventHub {
    /// Create an event hub over the client's shared upstream connection.
    pub fn new(client: OpencodeClient, config: Config, metrics: Metrics, logger: Logger) -> Self {
        Self::with_options(client, config, metrics, logger, EventHubOptions::default())
    }

    /// Create an event hub with test/timeout overrides.
    pub fn with_options(
        client: OpencodeClient,
        config: Config,
        metrics: Metrics,
        logger: Logger,
        options: EventHubOptions,
    ) -> Self {
        let EventHubOptions {
            idle_timeout_ms,
            before_connected_commit,
            after_connected_commit,
            after_ensure_start,
        } = options;
        Self {
            inner: Arc::new(HubInner {
                client,
                metrics,
                log: logger,
                idle_timeout_ms: idle_timeout_ms.unwrap_or(IDLE_READ_TIMEOUT_MS),
                queue_max_events: config.queue_max_events,
                before_connected_commit,
                after_connected_commit,
                after_ensure_start,
                state: Mutex::new(HubState {
                    running: false,
                    generation: 0,
                    connected: false,
                    reconnect_delay_ms: INITIAL_RECONNECT_DELAY_MS,
                    connected_at: None,
                    last_connected_at: None,
                    last_frame_at: None,
                    last_reconnect_at: None,
                    reconnect_count: 0,
                    frame_count: 0,
                    dropped_frames: EventFrameDropCounts::default(),
                    drop_reason: None,
                    controller: None,
                    next_controller_id: 0,
                    next_listener_id: 0,
                    next_waiter_id: 0,
                    listeners: HashMap::new(),
                    reconnect_listeners: HashMap::new(),
                    waiters: Vec::new(),
                }),
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, HubState> {
        lock_state(&self.inner.state)
    }

    /// Whether the upstream stream is currently connected.
    pub fn connected(&self) -> bool {
        self.state().connected
    }

    /// True once `start()` has begun the connection loop.
    pub fn started(&self) -> bool {
        self.state().running
    }

    /// Current reconnect backoff in milliseconds.
    pub fn reconnect_delay_ms(&self) -> u64 {
        self.state().reconnect_delay_ms
    }

    /// Monotonic connection-loop generation; `stop()` retires the running loop.
    pub fn generation(&self) -> u64 {
        self.state().generation
    }

    /// Epoch milliseconds of the most recent `server.connected` frame.
    pub fn last_connected_at(&self) -> Option<u64> {
        self.state().last_connected_at
    }

    /// Epoch milliseconds of the most recent parsed data frame.
    pub fn last_frame_at(&self) -> Option<u64> {
        self.state().last_frame_at
    }

    /// Epoch milliseconds of the most recent reconnect bookkeeping.
    pub fn last_reconnect_at(&self) -> Option<u64> {
        self.state().last_reconnect_at
    }

    /// Number of connection attempts that ended and scheduled a reconnect.
    pub fn reconnect_count(&self) -> u64 {
        self.state().reconnect_count
    }

    /// Number of valid parsed data frames handled since startup.
    pub fn frame_count(&self) -> u64 {
        self.state().frame_count
    }

    /// Read-only snapshot used by `GET /admin/events`.
    pub fn snapshot(&self) -> EventStreamSnapshot {
        let state = self.state();
        EventStreamSnapshot {
            started: state.running,
            connected: state.connected,
            generation: state.generation,
            reconnect_delay_ms: state.reconnect_delay_ms,
            last_connected_at: state.last_connected_at,
            last_frame_at: state.last_frame_at,
            last_reconnect_at: state.last_reconnect_at,
            reconnect_count: state.reconnect_count,
            frame_count: state.frame_count,
            dropped_frames: state.dropped_frames,
        }
    }

    /// Start the background subscription. Idempotent.
    pub fn start(&self) {
        let generation = {
            let mut state = self.state();
            if state.running {
                return;
            }
            state.running = true;
            state.generation
        };
        let inner = self.inner.clone();
        tokio::spawn(async move {
            inner.run_loop(generation).await;
        });
    }

    /// Stop the background subscription.
    pub async fn stop(&self) {
        let controller = {
            let mut state = self.state();
            state.running = false;
            // Invalidate the current loop *before* aborting: a loop parked in the
            // reconnect delay would otherwise wake up after a later `start()`,
            // still see `running == true` and reconnect beside the new loop.
            state.generation = state.generation.saturating_add(1);
            let controller = state.controller.take().map(|(_, token)| token);
            state.connected = false;
            state.connected_at = None;
            // The next start begins at the documented floor.
            state.reconnect_delay_ms = INITIAL_RECONNECT_DELAY_MS;
            // The gauge is zeroed here as well: the loop's own cleanup only
            // observes the transition while `connected` is still true, and
            // `stop()` clears it first, so the exposition would otherwise keep
            // reporting 1. Held under the state lock (the same lock a
            // `server.connected` frame takes to publish 1) so the two
            // transitions are totally ordered.
            self.inner.metrics.event_stream.set(&[], 0.0);
            // Nobody is going to be connected any more: release every waiter
            // while still under the lock, so a concurrent `ensure_connected()`
            // either sees `running == false` or is drained here with `false`.
            let waiters = std::mem::take(&mut state.waiters);
            for (_, waiter) in waiters {
                let _ = waiter.send(false);
            }
            controller
        };
        if let Some(token) = controller {
            token.cancel();
        }
    }

    /// Resolve once the stream is established, or after `timeout`.
    pub async fn ensure_connected(&self, timeout: Duration) -> bool {
        self.ensure_connected_with_cancel(timeout, None).await
    }

    /// Resolve once the stream is established, after `timeout`, or when
    /// `cancel` fires. Dropping the returned future also removes its waiter.
    pub async fn ensure_connected_with_cancel(
        &self,
        timeout: Duration,
        cancel: Option<CancelToken>,
    ) -> bool {
        self.start();
        if let Some(hook) = &self.inner.after_ensure_start {
            hook();
        }
        let (id, receiver) = {
            let mut state = self.state();
            if state.connected {
                return true;
            }
            // A concurrent stop() may have retired the loop between `start()`
            // and this registration; never park a waiter on a stopped hub.
            if !state.running {
                return false;
            }
            state.next_waiter_id = state.next_waiter_id.saturating_add(1);
            let id = state.next_waiter_id;
            let (sender, receiver) = oneshot::channel();
            state.waiters.push((id, sender));
            (id, receiver)
        };
        let _waiter = EnsureWaiter { hub: self, id };
        let wait = async {
            match tokio::time::timeout(timeout, receiver).await {
                Ok(Ok(connected)) => connected,
                // The timeout firing after the connection was established still
                // reports the current state, like the Node oracle.
                Ok(Err(_)) => false,
                Err(_) => self.connected(),
            }
        };
        match cancel {
            Some(token) => {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => self.connected(),
                    result = wait => result,
                }
            }
            None => wait.await,
        }
    }

    /// Register a listener for events belonging to `session_id`.
    ///
    /// Dropping the returned guard unsubscribes it.
    pub fn subscribe<F>(&self, session_id: impl Into<String>, listener: F) -> SubscriptionGuard
    where
        F: Fn(EventEnvelope) + Send + Sync + 'static,
    {
        let session_id = session_id.into();
        let id = {
            let mut state = self.state();
            state.next_listener_id = state.next_listener_id.saturating_add(1);
            let id = state.next_listener_id;
            state
                .listeners
                .entry(session_id.clone())
                .or_default()
                .push(ListenerEntry {
                    id,
                    listener: Arc::new(listener),
                });
            id
        };
        SubscriptionGuard {
            inner: self.inner.clone(),
            session_id,
            id,
        }
    }

    /// Register a callback notified after a connected stream is lost.
    pub fn on_reconnect<F>(&self, callback: F) -> ReconnectGuard
    where
        F: Fn() + Send + Sync + 'static,
    {
        let mut state = self.state();
        state.next_listener_id = state.next_listener_id.saturating_add(1);
        let id = state.next_listener_id;
        state.reconnect_listeners.insert(id, Arc::new(callback));
        ReconnectGuard {
            inner: self.inner.clone(),
            id,
        }
    }

    /// Subscribe to one session's events through a bounded async queue.
    ///
    /// The queue holds at most `config.queue_max_events` frames. A frame that
    /// does not fit is dropped and latches [`EventSubscription::overflowed`]; a
    /// reconnect after a live connection latches [`EventSubscription::gap`].
    pub fn subscribe_stream(&self, session_id: impl Into<String>) -> EventSubscription {
        let capacity = usize::try_from(self.inner.queue_max_events.max(1))
            .unwrap_or(usize::MAX)
            .clamp(1, usize::MAX >> 3);
        let (sender, receiver) = mpsc::channel::<EventEnvelope>(capacity);
        let flags = Arc::new(SubscriptionFlags {
            overflowed: AtomicBool::new(false),
            gap: AtomicBool::new(false),
        });
        let overflow_flags = flags.clone();
        let subscription = self.subscribe(session_id, move |event| match sender.try_send(event) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                overflow_flags.overflowed.store(true, Ordering::SeqCst);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        });
        let gap_flags = flags.clone();
        let reconnect = self.on_reconnect(move || {
            gap_flags.gap.store(true, Ordering::SeqCst);
        });
        EventSubscription {
            receiver,
            flags,
            _subscription: subscription,
            _reconnect: reconnect,
        }
    }
}

struct EnsureWaiter<'a> {
    hub: &'a EventHub,
    id: u64,
}

impl Drop for EnsureWaiter<'_> {
    fn drop(&mut self) {
        self.hub
            .state()
            .waiters
            .retain(|(waiter_id, _)| *waiter_id != self.id);
    }
}

/// Unsubscribes a session listener when dropped.
pub struct SubscriptionGuard {
    inner: Arc<HubInner>,
    session_id: String,
    id: u64,
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        let mut state = lock_state(&self.inner.state);
        let mut empty = false;
        if let Some(entries) = state.listeners.get_mut(&self.session_id) {
            entries.retain(|entry| entry.id != self.id);
            empty = entries.is_empty();
        }
        if empty {
            state.listeners.remove(&self.session_id);
        }
    }
}

/// Unregisters a reconnect callback when dropped.
pub struct ReconnectGuard {
    inner: Arc<HubInner>,
    id: u64,
}

impl Drop for ReconnectGuard {
    fn drop(&mut self) {
        let mut state = lock_state(&self.inner.state);
        state.reconnect_listeners.remove(&self.id);
    }
}

struct SubscriptionFlags {
    overflowed: AtomicBool,
    gap: AtomicBool,
}

/// Bounded async stream of one session's events.
pub struct EventSubscription {
    receiver: mpsc::Receiver<EventEnvelope>,
    flags: Arc<SubscriptionFlags>,
    _subscription: SubscriptionGuard,
    _reconnect: ReconnectGuard,
}

impl EventSubscription {
    /// Await the next queued frame; `None` once the subscription is closed.
    pub async fn recv(&mut self) -> Option<EventEnvelope> {
        self.receiver.recv().await
    }

    /// Take a queued frame if one is immediately available.
    pub fn try_recv(&mut self) -> Option<EventEnvelope> {
        self.receiver.try_recv().ok()
    }

    /// Number of frames currently waiting in the queue.
    pub fn pending(&self) -> usize {
        self.receiver.len()
    }

    /// True once a frame was rejected because the bounded queue was full.
    pub fn overflowed(&self) -> bool {
        self.flags.overflowed.load(Ordering::SeqCst)
    }

    /// True once the hub reconnected after a connected stream was lost.
    pub fn gap(&self) -> bool {
        self.flags.gap.load(Ordering::SeqCst)
    }

    /// Read and clear the latched gap signal.
    pub fn take_gap(&self) -> bool {
        self.flags.gap.swap(false, Ordering::SeqCst)
    }
}

impl Stream for EventSubscription {
    type Item = EventEnvelope;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(context)
    }
}

/// Streaming UTF-8 decoder that holds an incomplete trailing code point until
/// the next chunk, replacing invalid sequences with U+FFFD like `TextDecoder`.
struct Utf8StreamDecoder {
    pending: Vec<u8>,
}

impl Utf8StreamDecoder {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
        }
    }

    fn decode(&mut self, chunk: &[u8]) -> String {
        if self.pending.is_empty() && chunk.is_empty() {
            return String::new();
        }
        let mut bytes = std::mem::take(&mut self.pending);
        bytes.extend_from_slice(chunk);
        let mut out = String::with_capacity(bytes.len());
        let mut rest: &[u8] = &bytes;
        loop {
            match std::str::from_utf8(rest) {
                Ok(valid) => {
                    out.push_str(valid);
                    break;
                }
                Err(error) => {
                    let valid_up_to = error.valid_up_to();
                    if let Ok(prefix) = std::str::from_utf8(&rest[..valid_up_to]) {
                        out.push_str(prefix);
                    }
                    match error.error_len() {
                        Some(invalid_length) => {
                            out.push('\u{FFFD}');
                            rest = &rest[valid_up_to + invalid_length..];
                        }
                        None => {
                            self.pending.extend_from_slice(&rest[valid_up_to..]);
                            break;
                        }
                    }
                }
            }
        }
        out
    }

    fn discard_pending(&mut self) {
        self.pending.clear();
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "event listener panicked".to_string()
    }
}

fn truncate_frame(frame: &str) -> String {
    frame.chars().take(200).collect()
}

fn resolve_kind(type_value: Option<&Value>, event_name: Option<&str>) -> Option<String> {
    let parsed = match type_value {
        Some(Value::String(text)) if !text.is_empty() => Some(text.clone()),
        Some(Value::Number(number)) => {
            if number.as_f64() == Some(0.0) {
                None
            } else {
                Some(number.to_string())
            }
        }
        Some(Value::Bool(true)) => Some("true".to_string()),
        Some(Value::Array(_)) | Some(Value::Object(_)) => type_value.map(|value| value.to_string()),
        _ => None,
    };
    match parsed {
        Some(kind) => Some(kind),
        None => match event_name {
            Some(name) if !name.is_empty() => Some(name.to_string()),
            _ => None,
        },
    }
}

/// Split a frame into SSE lines using CRLF, LF and lone CR terminators.
fn split_sse_lines(frame: &str) -> Vec<&str> {
    let bytes = frame.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'\r' => {
                lines.push(&frame[start..index]);
                if index + 1 < bytes.len() && bytes[index + 1] == b'\n' {
                    index += 2;
                } else {
                    index += 1;
                }
                start = index;
            }
            b'\n' => {
                lines.push(&frame[start..index]);
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    lines.push(&frame[start..]);
    lines
}

/// Find the next blank-line frame boundary in the decoded buffer.
///
/// SSE allows CRLF, LF and lone CR as line terminators, so the boundary is any
/// two adjacent terminators. A trailing `\r` may still be completed to `\r\n` by
/// the next chunk, so an incomplete pair at the very end waits for more input.
fn find_boundary(buffer: &str) -> Option<(usize, usize)> {
    let bytes = buffer.as_bytes();
    if bytes.len() < 2 {
        return None;
    }
    let mut index = 0usize;
    while index + 1 < bytes.len() {
        let current = bytes[index];
        if current == b'\r' && bytes[index + 1] == b'\n' {
            let after = index + 2;
            if after >= bytes.len() {
                return None;
            }
            let next = bytes[after];
            if next == b'\n' {
                return Some((index, 3));
            }
            if next == b'\r' {
                if after + 1 < bytes.len() && bytes[after + 1] == b'\n' {
                    return Some((index, 4));
                }
                return Some((index, 3));
            }
            // This LF belonged to the CRLF, not to a separate blank line.
            index += 2;
            continue;
        }
        if current == b'\n' || current == b'\r' {
            let next = bytes[index + 1];
            if next == b'\n' || next == b'\r' {
                return Some((index, 2));
            }
        }
        index += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Instant;

    use async_trait::async_trait;
    use url::Url;

    use crate::config::{load_config_from, LogLevel};
    use crate::errors::ApiError;
    use crate::upstream::process::{
        EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
    };

    struct UnreachableUpstream {
        url: Url,
    }

    #[async_trait]
    impl UpstreamControl for UnreachableUpstream {
        async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
            Ok(UpstreamEndpoint {
                url: self.url.clone(),
                password: None,
                source: EndpointSource::Env,
                binary: None,
                pid: None,
                version: None,
                generation: 1,
            })
        }

        fn mark_stale(&self, _reason: &str, _generation: Option<u64>) {}

        fn reprobe(&self, _reason: &str, _generation: Option<u64>) {}

        fn status(&self) -> UpstreamStatus {
            UpstreamStatus {
                ready: true,
                source: Some(EndpointSource::Env),
                url: Some(self.url.to_string()),
                pid: None,
                binary: None,
                last_error: None,
                last_started_at: None,
                stderr_tail: Vec::new(),
            }
        }
    }

    fn test_hub() -> (EventHub, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let env: HashMap<String, String> = HashMap::new();
        let mut config: Config =
            load_config_from(&env, dir.path(), false, |_| {}).expect("test config");
        config.log_level = LogLevel::Silent;
        config.log_pretty = false;
        let metrics = Metrics::new(false);
        let logger = Logger::new(&config);
        let upstream = Arc::new(UnreachableUpstream {
            url: Url::parse("http://127.0.0.1:9").expect("url"),
        });
        let client = OpencodeClient::new(config.clone(), upstream, metrics.clone(), logger.clone());
        let hub = EventHub::new(client, config, metrics, logger);
        (hub, dir)
    }

    #[tokio::test]
    async fn dropping_ensure_connected_future_removes_its_waiter() {
        let (hub, _dir) = test_hub();
        let mut future = Box::pin(hub.ensure_connected(Duration::from_secs(5)));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), future.as_mut())
                .await
                .is_err()
        );
        assert_eq!(hub.state().waiters.len(), 1);
        drop(future);
        assert!(
            hub.state().waiters.is_empty(),
            "dropping a pending ensure_connected future must remove its waiter"
        );
        hub.stop().await;
    }

    #[tokio::test]
    async fn ensure_connected_with_cancel_removes_waiter_on_cancel() {
        let (hub, _dir) = test_hub();
        let token = CancelToken::new();
        let cancel = token.clone();
        let canceller = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token.cancel();
        });
        let started = Instant::now();
        let connected = hub
            .ensure_connected_with_cancel(Duration::from_secs(5), Some(cancel))
            .await;
        canceller.await.expect("canceller task");
        assert!(!connected);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(hub.state().waiters.is_empty());
        hub.stop().await;
    }
}
