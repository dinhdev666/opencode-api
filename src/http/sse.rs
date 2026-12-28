//! Server-sent-event writer and bounded backpressure transport.
//!
//! Port of `src/http/sse.ts`. Headers are written lazily through [`SseWriter::head`],
//! which merges any response headers a middleware already attached (CORS,
//! request id) because the streaming response bypasses the framework reply.
//! Frames are never buffered without bound: a transport reports backpressure,
//! [`SseWriter::drain`] waits for it (or the configured deadline), and a stuck
//! socket stalls the writer, aborts `closed_signal`, drops later frames and is
//! destroyed.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::http::header::{CACHE_CONTROL, CONNECTION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue};
use futures_util::Stream;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::metrics::Metrics;
use crate::CancelToken;

/// Default heartbeat interval when no option is supplied.
pub const DEFAULT_HEARTBEAT_MS: u64 = 15_000;
/// Default bound for one backpressure wait.
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 5_000;
/// Smallest non-zero heartbeat interval accepted from configuration.
pub const MIN_SSE_HEARTBEAT_MS: u64 = 1_000;
/// Largest heartbeat or drain interval accepted from configuration.
pub const MAX_SSE_TIMER_MS: u64 = 600_000;

/// RAII balance guard for `ctx.metrics.activeStreams`.
///
/// Streaming handlers acquire it before producing frames and let it drop in
/// every exit path; the gauge is incremented on acquire and decremented exactly
/// once on release/drop.
pub struct ActiveStreamGuard {
    metrics: Metrics,
    surface: String,
    active: bool,
}

impl ActiveStreamGuard {
    /// Increment `active_streams{surface}` and return the balancing guard.
    pub fn acquire(metrics: &Metrics, surface: impl Into<String>) -> Self {
        let surface = surface.into();
        metrics
            .active_streams
            .inc_one(&[("surface", surface.as_str())]);
        Self {
            metrics: metrics.clone(),
            surface,
            active: true,
        }
    }

    /// The surface label this guard balances.
    pub fn surface(&self) -> &str {
        &self.surface
    }

    /// Release the gauge explicitly (same as dropping the guard).
    pub fn release(mut self) {
        self.decrement();
    }

    fn decrement(&mut self) {
        if self.active {
            self.active = false;
            self.metrics
                .active_streams
                .dec_one(&[("surface", self.surface.as_str())]);
        }
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.decrement();
    }
}

/// Options for one [`SseWriter`].
#[derive(Clone, Default)]
pub struct SseWriterOptions {
    /// Emit `: keep-alive` every N milliseconds. `None` uses 15 s; `0` disables.
    pub heartbeat_ms: Option<u64>,
    /// Extra response headers. These are applied after the SSE defaults and win
    /// over them, mirroring the TS options spread order.
    pub headers: HeaderMap,
    /// Existing response headers already attached by middleware (CORS, request
    /// id, ...). They are merged before the SSE defaults; the SSE headers win.
    pub response_headers: HeaderMap,
    /// Called once when the writer closes or its connection dies. A panic is
    /// contained and never fails the stream.
    pub on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Longest a [`SseWriter::drain`] waits for a backed-up socket. `None` uses
    /// 5000 ms; `0` resolves immediately without stalling.
    pub drain_timeout_ms: Option<u64>,
}

impl fmt::Debug for SseWriterOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SseWriterOptions")
            .field("heartbeat_ms", &self.heartbeat_ms)
            .field("headers", &self.headers)
            .field("response_headers", &self.response_headers)
            .field("on_close", &self.on_close.is_some())
            .field("drain_timeout_ms", &self.drain_timeout_ms)
            .finish()
    }
}

/// The writer options derived from the server config, with documented clamps.
pub fn sse_writer_options(config: &Config) -> SseWriterOptions {
    let heartbeat_ms = if config.sse_heartbeat_ms == 0 {
        0
    } else {
        config
            .sse_heartbeat_ms
            .clamp(MIN_SSE_HEARTBEAT_MS, MAX_SSE_TIMER_MS)
    };
    let drain_timeout_ms = config.sse_drain_timeout_ms.min(MAX_SSE_TIMER_MS);
    SseWriterOptions {
        heartbeat_ms: Some(heartbeat_ms),
        drain_timeout_ms: Some(drain_timeout_ms),
        ..SseWriterOptions::default()
    }
}

/// Result of one bounded transport write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseWrite {
    /// Accepted and below the high-water mark.
    Ready,
    /// Accepted, but the socket is backed up; wait with [`SseTransport::wait_writable`].
    Backpressure,
    /// The transport is gone; the chunk was not accepted.
    Closed,
}

/// Head recorded by a transport when `SseWriter::head()` runs.
#[derive(Debug, Clone)]
pub struct SseHead {
    pub status: u16,
    pub headers: HeaderMap,
}

/// A bounded byte sink for the SSE writer.
///
/// `write` must never block and must never queue without a bound. Production
/// code uses [`ChannelSseTransport`]; tests and custom servers may implement
/// this trait directly.
#[async_trait]
pub trait SseTransport: Send + Sync {
    /// Record/start the response head. Returns `false` when the peer is gone.
    fn start(&self, status: u16, headers: &HeaderMap) -> bool;
    /// Accept one encoded frame. Backpressure still means accepted.
    fn write(&self, chunk: Bytes) -> SseWrite;
    /// Resolve when the transport can accept data again (`true`) or closed (`false`).
    async fn wait_writable(&self) -> bool;
    /// Finish the response gracefully.
    fn finish(&self);
    /// Destroy the underlying connection (drain-deadline stall).
    fn destroy(&self);
    /// Cancelled as soon as the peer/connection closes or the writer closes.
    fn closed_token(&self) -> CancelToken;
    /// Non-blocking closed check.
    fn is_closed(&self) -> bool {
        self.closed_token().is_cancelled()
    }
}

/// Bounds for [`ChannelSseTransport`].
#[derive(Debug, Clone, Copy)]
pub struct ChannelSseTransportOptions {
    /// A write is reported as backpressure at or above this many queued bytes.
    pub high_water_bytes: usize,
    /// Hard cap on queued bytes. Writing past it destroys the transport instead
    /// of growing an unbounded queue.
    pub max_buffered_bytes: usize,
}

impl Default for ChannelSseTransportOptions {
    fn default() -> Self {
        Self {
            high_water_bytes: 64 * 1024,
            max_buffered_bytes: 8 * 1024 * 1024,
        }
    }
}

struct ChannelQueue {
    sender: Option<mpsc::UnboundedSender<Bytes>>,
    /// Bytes accepted by the transport but not yet handed to the body stream.
    /// Guarded together with `sender` so enqueue, byte accounting and the
    /// watch notification are one atomic transition.
    queued: usize,
}

struct ChannelInner {
    queue: Mutex<ChannelQueue>,
    queued_tx: watch::Sender<usize>,
    closed: CancelToken,
    destroyed: AtomicBool,
    head: Mutex<Option<SseHead>>,
    high_water_bytes: usize,
    max_buffered_bytes: usize,
}

impl ChannelInner {
    fn lock_queue(&self) -> std::sync::MutexGuard<'_, ChannelQueue> {
        self.queue
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

/// In-process transport between [`SseWriter`] and an HTTP body stream.
///
/// The matching [`SseBodyStream`] implements `Stream<Item = Result<Bytes, io::Error>>`,
/// which can be passed to `axum::body::Body::from_stream`. The queue is bounded:
/// crossing `high_water_bytes` reports backpressure (the frame is still queued),
/// and crossing `max_buffered_bytes` aborts the transport. Dropping the body
/// cancels the closed token so the writer and upstream turn stop.
pub struct ChannelSseTransport {
    inner: Arc<ChannelInner>,
}

impl ChannelSseTransport {
    /// Create a transport and the body stream that carries its bytes.
    pub fn new(options: ChannelSseTransportOptions) -> (Arc<Self>, SseBodyStream) {
        let high_water_bytes = options.high_water_bytes.max(1);
        let max_buffered_bytes = options.max_buffered_bytes.max(high_water_bytes);
        let (sender, receiver) = mpsc::unbounded_channel();
        let (queued_tx, _) = watch::channel(0usize);
        let inner = Arc::new(ChannelInner {
            queue: Mutex::new(ChannelQueue {
                sender: Some(sender),
                queued: 0,
            }),
            queued_tx,
            closed: CancelToken::new(),
            destroyed: AtomicBool::new(false),
            head: Mutex::new(None),
            high_water_bytes,
            max_buffered_bytes,
        });
        let transport = Arc::new(Self {
            inner: Arc::clone(&inner),
        });
        let body = SseBodyStream {
            receiver,
            inner,
            errored: false,
        };
        (transport, body)
    }

    /// The head recorded by `SseWriter::head()`, cloned.
    pub fn head(&self) -> Option<SseHead> {
        self.inner
            .head
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// Take the head recorded by `SseWriter::head()`.
    pub fn take_head(&self) -> Option<SseHead> {
        self.inner
            .head
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
    }

    /// Bytes accepted by the transport but not yet handed to the body stream.
    pub fn buffered_bytes(&self) -> usize {
        self.inner.lock_queue().queued
    }
}

#[async_trait]
impl SseTransport for ChannelSseTransport {
    fn start(&self, status: u16, headers: &HeaderMap) -> bool {
        if self.inner.destroyed.load(Ordering::SeqCst) || self.inner.closed.is_cancelled() {
            return false;
        }
        *self
            .inner
            .head
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(SseHead {
            status,
            headers: headers.clone(),
        });
        true
    }

    fn write(&self, chunk: Bytes) -> SseWrite {
        if self.inner.destroyed.load(Ordering::SeqCst) || self.inner.closed.is_cancelled() {
            return SseWrite::Closed;
        }
        let mut queue = self.inner.lock_queue();
        // Re-check under the accounting lock: `finish()`, `destroy()` and the
        // body drop may have raced the lock-free pre-check.
        if self.inner.destroyed.load(Ordering::SeqCst) || self.inner.closed.is_cancelled() {
            return SseWrite::Closed;
        }
        let current = queue.queued;
        if current.saturating_add(chunk.len()) > self.inner.max_buffered_bytes {
            // Never grow the queue past the hard cap: fail the transport so the
            // body stream aborts the connection instead. Every queue mutation
            // happens under the one lock, so the count and watch value cannot
            // drift from the bytes actually queued.
            queue.queued = 0;
            self.inner.queued_tx.send_replace(0);
            // Publish the abort before dropping the sender: dropping it wakes a
            // parked body stream, which must observe `destroyed` and fail with
            // `BrokenPipe` instead of a clean EOF.
            self.inner.destroyed.store(true, Ordering::SeqCst);
            queue.sender = None;
            drop(queue);
            self.inner.closed.cancel();
            return SseWrite::Closed;
        }
        let Some(sender) = queue.sender.clone() else {
            return SseWrite::Closed;
        };
        if sender.send(chunk.clone()).is_err() {
            queue.queued = 0;
            self.inner.queued_tx.send_replace(0);
            self.inner.destroyed.store(true, Ordering::SeqCst);
            queue.sender = None;
            drop(queue);
            self.inner.closed.cancel();
            return SseWrite::Closed;
        }
        let queued = current.saturating_add(chunk.len());
        queue.queued = queued;
        self.inner.queued_tx.send_replace(queued);
        drop(queue);
        if queued >= self.inner.high_water_bytes {
            SseWrite::Backpressure
        } else {
            SseWrite::Ready
        }
    }

    async fn wait_writable(&self) -> bool {
        let mut wake = self.inner.queued_tx.subscribe();
        loop {
            // The watch channel is only a wake-up hint; the byte count guarded
            // by the queue mutex is authoritative, and the destroyed/closed
            // flags are checked under that same lock so a racing destroy that
            // clears the count cannot let the waiter report a writable queue.
            // Never decide from a potentially stale notification value.
            {
                let queue = self.inner.lock_queue();
                if self.inner.destroyed.load(Ordering::SeqCst) || self.inner.closed.is_cancelled() {
                    return false;
                }
                if queue.queued < self.inner.high_water_bytes {
                    return true;
                }
            }
            tokio::select! {
                changed = wake.changed() => {
                    if changed.is_err() {
                        return false;
                    }
                }
                _ = self.inner.closed.cancelled() => return false,
            }
        }
    }

    fn finish(&self) {
        self.inner.lock_queue().sender = None;
    }

    fn destroy(&self) {
        let mut queue = self.inner.lock_queue();
        queue.queued = 0;
        self.inner.queued_tx.send_replace(0);
        self.inner.destroyed.store(true, Ordering::SeqCst);
        // Drop the sender only after `destroyed` is visible: the drop wakes a
        // parked body stream, which must yield `BrokenPipe`, not clean EOF.
        queue.sender = None;
        drop(queue);
        self.inner.closed.cancel();
    }

    fn closed_token(&self) -> CancelToken {
        self.inner.closed.clone()
    }
}

/// Body stream paired with [`ChannelSseTransport`].
///
/// Dropping the stream cancels the closed token (client disconnect). A destroyed
/// transport yields one `BrokenPipe` error so hyper aborts the connection
/// instead of completing the response.
pub struct SseBodyStream {
    receiver: mpsc::UnboundedReceiver<Bytes>,
    inner: Arc<ChannelInner>,
    errored: bool,
}

impl Stream for SseBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        let this = self.as_mut().get_mut();
        if this.inner.destroyed.load(Ordering::SeqCst) {
            if !this.errored {
                this.errored = true;
                return Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "SSE connection destroyed",
                ))));
            }
            return Poll::Ready(None);
        }
        match this.receiver.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => {
                if this.inner.destroyed.load(Ordering::SeqCst) {
                    if !this.errored {
                        this.errored = true;
                        return Poll::Ready(Some(Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "SSE connection destroyed",
                        ))));
                    }
                    return Poll::Ready(None);
                }
                let len = chunk.len();
                // Decrement under the same lock `write()` holds from enqueue to
                // count update, so a fast consumer can never subtract before
                // the producer adds.
                {
                    let mut queue = this.inner.lock_queue();
                    queue.queued = queue.queued.saturating_sub(len);
                    this.inner.queued_tx.send_replace(queue.queued);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(None) => {
                if this.inner.destroyed.load(Ordering::SeqCst) && !this.errored {
                    this.errored = true;
                    Poll::Ready(Some(Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "SSE connection destroyed",
                    ))))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for SseBodyStream {
    fn drop(&mut self) {
        let mut queue = self.inner.lock_queue();
        queue.sender = None;
        queue.queued = 0;
        self.inner.queued_tx.send_replace(0);
        drop(queue);
        self.inner.closed.cancel();
    }
}

struct WriterInner {
    transport: Arc<dyn SseTransport>,
    options: SseWriterOptions,
    closed: AtomicBool,
    head_sent: AtomicBool,
    stalled: AtomicBool,
    drain_active: AtomicBool,
    heartbeat: Mutex<Option<JoinHandle<()>>>,
    drain_task: Mutex<Option<JoinHandle<()>>>,
    drain_done: watch::Sender<u64>,
}

impl WriterInner {
    fn lock_heartbeat(&self) -> std::sync::MutexGuard<'_, Option<JoinHandle<()>>> {
        self.heartbeat
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn lock_drain_task(&self) -> std::sync::MutexGuard<'_, Option<JoinHandle<()>>> {
        self.drain_task
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn abort_heartbeat(&self) {
        if let Some(handle) = self.lock_heartbeat().take() {
            handle.abort();
        }
    }

    fn abort_drain_task(&self) {
        if let Some(handle) = self.lock_drain_task().take() {
            handle.abort();
        }
    }

    fn release_drain(&self) {
        if self.drain_active.swap(false, Ordering::SeqCst) {
            self.drain_done
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }

    fn call_on_close(&self) {
        if let Some(hook) = &self.options.on_close {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook()));
        }
    }

    /// Mark the writer closed exactly once. Returns true for the transition.
    fn finalize_close(&self) -> bool {
        if self.closed.swap(true, Ordering::SeqCst) {
            return false;
        }
        self.abort_heartbeat();
        self.release_drain();
        self.transport.closed_token().cancel();
        self.call_on_close();
        true
    }

    fn heartbeat_ms(&self) -> u64 {
        self.options.heartbeat_ms.unwrap_or(DEFAULT_HEARTBEAT_MS)
    }

    fn drain_timeout_ms(&self) -> u64 {
        self.options
            .drain_timeout_ms
            .unwrap_or(DEFAULT_DRAIN_TIMEOUT_MS)
    }
}

impl Drop for WriterInner {
    fn drop(&mut self) {
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        self.abort_drain_task();
        if self.finalize_close() {
            self.transport.finish();
        }
    }
}

/// Cloneable SSE writer. All clones share one stream state.
#[derive(Clone)]
pub struct SseWriter {
    inner: Arc<WriterInner>,
}

impl SseWriter {
    pub fn new(transport: Arc<dyn SseTransport>, options: SseWriterOptions) -> Self {
        let (drain_done, _) = watch::channel(0u64);
        Self {
            inner: Arc::new(WriterInner {
                transport,
                options,
                closed: AtomicBool::new(false),
                head_sent: AtomicBool::new(false),
                stalled: AtomicBool::new(false),
                drain_active: AtomicBool::new(false),
                heartbeat: Mutex::new(None),
                drain_task: Mutex::new(None),
                drain_done,
            }),
        }
    }

    fn build_head(&self) -> HeaderMap {
        let mut headers = self.inner.options.response_headers.clone();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream; charset=utf-8"),
        );
        headers.insert(
            CACHE_CONTROL,
            HeaderValue::from_static("no-cache, no-transform"),
        );
        headers.insert(CONNECTION, HeaderValue::from_static("keep-alive"));
        // `x-accel-buffering` is a proxy hint; insert it by static name.
        headers.insert(
            axum::http::HeaderName::from_static("x-accel-buffering"),
            HeaderValue::from_static("no"),
        );
        for (name, value) in self.inner.options.headers.iter() {
            headers.insert(name.clone(), value.clone());
        }
        headers
    }

    /// Send the SSE head now. Idempotent; returns false when the peer is gone.
    pub fn head(&self) -> bool {
        if self.inner.closed.load(Ordering::SeqCst) {
            return false;
        }
        if self.inner.transport.closed_token().is_cancelled() {
            self.handle_peer_close();
            return false;
        }
        if self.inner.head_sent.swap(true, Ordering::SeqCst) {
            return true;
        }
        let headers = self.build_head();
        if !self.inner.transport.start(200, &headers) {
            self.handle_peer_close();
            return false;
        }
        self.spawn_watcher();
        self.spawn_heartbeat();
        true
    }

    /// Alias for [`Self::head`], matching the TS `open()` name.
    pub fn open(&self) -> bool {
        self.head()
    }

    fn spawn_watcher(&self) {
        let token = self.inner.transport.closed_token();
        let weak = Arc::downgrade(&self.inner);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                token.cancelled().await;
                if let Some(inner) = weak.upgrade() {
                    SseWriter { inner }.handle_peer_close();
                }
            });
        }
    }

    fn spawn_heartbeat(&self) {
        let heartbeat_ms = self.inner.heartbeat_ms();
        if heartbeat_ms == 0 {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let task = handle.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(heartbeat_ms));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                interval.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let writer = SseWriter { inner };
                if writer.closed() {
                    break;
                }
                writer.comment("keep-alive");
            }
        });
        *self.inner.lock_heartbeat() = Some(task);
    }

    /// Write one raw `data:` frame, optionally with a named event.
    pub fn frame(&self, data: &str, event: Option<&str>) -> bool {
        if self.closed() || self.inner.stalled.load(Ordering::SeqCst) {
            return false;
        }
        let mut frame = String::new();
        if let Some(event) = event.filter(|event| !event.is_empty()) {
            frame.push_str("event: ");
            frame.push_str(&sanitise_event_name(event));
            frame.push('\n');
        }
        if data.contains(['\r', '\n']) {
            for line in split_sse_lines(data) {
                frame.push_str("data: ");
                frame.push_str(line);
                frame.push('\n');
            }
        } else {
            frame.push_str("data: ");
            frame.push_str(data);
            frame.push('\n');
        }
        frame.push('\n');
        self.write_chunk(Bytes::from(frame))
    }

    /// Serialise a JSON value and write it as one SSE frame.
    pub fn frame_json(&self, value: &Value, event: Option<&str>) -> bool {
        let payload = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
        self.frame(&payload, event)
    }

    /// Alias for [`Self::frame`].
    pub fn send(&self, data: &str, event: Option<&str>) -> bool {
        self.frame(data, event)
    }

    /// Write a comment frame (used for keep-alives).
    pub fn comment(&self, text: &str) -> bool {
        if self.closed()
            || self.inner.stalled.load(Ordering::SeqCst)
            || self.inner.drain_active.load(Ordering::SeqCst)
        {
            return false;
        }
        self.write_chunk(Bytes::from(format!(": {text}\n\n")))
    }

    /// Write the documented keep-alive comment.
    pub fn heartbeat(&self) -> bool {
        self.comment("keep-alive")
    }

    fn write_chunk(&self, chunk: Bytes) -> bool {
        if self.closed() || self.inner.stalled.load(Ordering::SeqCst) {
            return false;
        }
        match self.inner.transport.write(chunk) {
            SseWrite::Ready => true,
            SseWrite::Backpressure => {
                self.start_drain_wait();
                true
            }
            SseWrite::Closed => {
                self.handle_peer_close();
                false
            }
        }
    }

    fn start_drain_wait(&self) {
        let timeout_ms = self.inner.drain_timeout_ms();
        if timeout_ms == 0 {
            return;
        }
        if self.inner.drain_active.swap(true, Ordering::SeqCst) {
            return;
        }
        if self.inner.closed.load(Ordering::SeqCst) {
            self.inner.release_drain();
            return;
        }
        let transport = Arc::clone(&self.inner.transport);
        let weak = Arc::downgrade(&self.inner);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.inner.release_drain();
            return;
        };
        let task = handle.spawn(async move {
            let result =
                tokio::time::timeout(Duration::from_millis(timeout_ms), transport.wait_writable())
                    .await;
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let writer = SseWriter { inner };
            match result {
                Ok(true) => {
                    writer.inner.release_drain();
                }
                Ok(false) => {
                    writer.handle_peer_close();
                }
                Err(_) => {
                    if writer.inner.closed.load(Ordering::SeqCst) {
                        writer.inner.release_drain();
                        return;
                    }
                    writer.inner.stalled.store(true, Ordering::SeqCst);
                    if writer.inner.finalize_close() {
                        writer.inner.transport.destroy();
                    }
                }
            }
        });
        *self.inner.lock_drain_task() = Some(task);
    }

    /// Resolve when the socket has caught up after a backed-up write.
    pub async fn drain(&self) {
        if !self.inner.drain_active.load(Ordering::SeqCst) {
            return;
        }
        let mut done = self.inner.drain_done.subscribe();
        loop {
            if !self.inner.drain_active.load(Ordering::SeqCst) {
                return;
            }
            if done.changed().await.is_err() {
                return;
            }
        }
    }

    /// Terminate the stream gracefully.
    pub fn close(&self) {
        if self.inner.closed.load(Ordering::SeqCst) {
            return;
        }
        self.inner.abort_drain_task();
        if self.inner.finalize_close() {
            self.inner.transport.finish();
        }
    }

    fn handle_peer_close(&self) {
        if self.inner.closed.load(Ordering::SeqCst) {
            return;
        }
        self.inner.abort_drain_task();
        self.inner.finalize_close();
    }

    /// Cancelled when the writer closes or the connection dies.
    pub fn closed_signal(&self) -> CancelToken {
        self.inner.transport.closed_token()
    }

    /// True once the writer is closed or its connection is gone.
    pub fn closed(&self) -> bool {
        self.inner.closed.load(Ordering::SeqCst) || self.closed_signal().is_cancelled()
    }

    /// True once a drain wait expired with the socket still backed up.
    pub fn is_stalled(&self) -> bool {
        self.inner.stalled.load(Ordering::SeqCst)
    }

    /// Alias for [`Self::is_stalled`].
    pub fn stalled(&self) -> bool {
        self.is_stalled()
    }
}

/// Compose the caller's disconnect signal with the writer's closed signal.
pub fn combine_stream_signal(signal: Option<&CancelToken>, writer: &SseWriter) -> CancelToken {
    let writer_token = writer.closed_signal();
    let Some(signal) = signal else {
        return writer_token;
    };
    let combined = CancelToken::new();
    if signal.is_cancelled() || writer_token.is_cancelled() {
        combined.cancel();
        return combined;
    }
    let caller = signal.clone();
    let output = combined.clone();
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            tokio::select! {
                _ = caller.cancelled() => {}
                _ = writer_token.cancelled() => {}
            }
            output.cancel();
        });
    }
    combined
}

fn sanitise_event_name(event: &str) -> String {
    event
        .chars()
        .map(|character| {
            if character == '\r' || character == '\n' {
                ' '
            } else {
                character
            }
        })
        .collect()
}

/// Split a `data` payload the way SSE clients do: CRLF, lone CR and lone LF are
/// all line terminators.
fn split_sse_lines(payload: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let bytes = payload.as_bytes();
    let mut start = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'\r' => {
                lines.push(&payload[start..index]);
                if index + 1 < bytes.len() && bytes[index + 1] == b'\n' {
                    index += 2;
                } else {
                    index += 1;
                }
                start = index;
            }
            b'\n' => {
                lines.push(&payload[start..index]);
                index += 1;
                start = index;
            }
            _ => index += 1,
        }
    }
    lines.push(&payload[start..]);
    lines
}
