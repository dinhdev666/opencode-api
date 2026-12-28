//! HTTP pipeline primitives: SSE writer, timeouts, disconnect, shutdown and
//! error rendering. Exercises real loopback TCP/HTTP plus in-memory sinks.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use futures_util::StreamExt;
use opencode_api::config::{load_config_from, Config};
use opencode_api::errors::{ApiError, ApiErrorOptions, ErrorKind};
use opencode_api::http::disconnect::{
    create_disconnect_signal, ConnectionLifecycle, DisconnectEvents,
};
use opencode_api::http::rate_limit::create_rate_limiters;
use opencode_api::http::shutdown::{
    shutdown, ShutdownDeps, ShutdownDrain, ShutdownEvents, ShutdownServer, ShutdownSessions,
    ShutdownUpstream, DEFAULT_DRAIN_MS,
};
use opencode_api::http::sse::{
    combine_stream_signal, sse_writer_options, ActiveStreamGuard, ChannelSseTransport,
    ChannelSseTransportOptions, SseBodyStream, SseHead, SseTransport, SseWrite, SseWriter,
    SseWriterOptions, DEFAULT_DRAIN_TIMEOUT_MS,
};
use opencode_api::http::timeout::{
    is_streaming_body, request_timeout_for, ConnectionControl, ConnectionGuard, RequestTimeoutState,
};
use opencode_api::http::{
    close_fallback_status, AppErrorRenderer, ErrorEnvelope, ErrorRenderContext, FrameworkError,
    HttpMetricsRecorder, UNMATCHED_ROUTE,
};
use opencode_api::logger::Logger;
use opencode_api::metrics::Metrics;
use opencode_api::CancelToken;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

// ----------------------------------------------------------------- helpers ---

fn base_config() -> Config {
    let mut env = HashMap::new();
    env.insert("OPENCODE_API_KEYS".to_string(), "test-key".to_string());
    env.insert("OPENCODE_METRICS_ENABLED".to_string(), "false".to_string());
    load_config_from(&env, Path::new("/tmp"), false, |_| {}).expect("load test config")
}

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(value).expect("header value"),
        );
    }
    map
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

async fn wait_until(condition: impl Fn() -> bool) {
    for _ in 0..400 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(condition(), "condition was not reached in time");
}

// ------------------------------------------------------- in-memory SSE sink ---

#[derive(Default)]
struct MemorySinkState {
    head: Option<SseHead>,
    head_count: usize,
    chunks: Vec<Bytes>,
    full: bool,
    finished: bool,
    destroyed: bool,
}

struct MemorySseTransport {
    state: Mutex<MemorySinkState>,
    closed: CancelToken,
    notify: Notify,
}

impl Default for MemorySseTransport {
    fn default() -> Self {
        Self {
            state: Mutex::new(MemorySinkState::default()),
            closed: CancelToken::new(),
            notify: Notify::new(),
        }
    }
}

impl MemorySseTransport {
    fn lock(&self) -> std::sync::MutexGuard<'_, MemorySinkState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn set_full(&self, full: bool) {
        self.lock().full = full;
    }

    fn release_drain(&self) {
        self.lock().full = false;
        self.notify.notify_waiters();
    }

    fn peer_close(&self) {
        self.closed.cancel();
        self.notify.notify_waiters();
    }

    fn chunks(&self) -> Vec<Bytes> {
        self.lock().chunks.clone()
    }

    fn body(&self) -> String {
        let chunks = self.chunks();
        String::from_utf8(chunks.iter().flat_map(|chunk| chunk.to_vec()).collect())
            .expect("utf-8 SSE body")
    }

    fn head(&self) -> Option<SseHead> {
        self.lock().head.clone()
    }

    fn head_count(&self) -> usize {
        self.lock().head_count
    }

    fn finished(&self) -> bool {
        self.lock().finished
    }

    fn destroyed(&self) -> bool {
        self.lock().destroyed
    }

    fn is_full(&self) -> bool {
        self.lock().full
    }
}

#[async_trait]
impl SseTransport for MemorySseTransport {
    fn start(&self, status: u16, headers: &HeaderMap) -> bool {
        let mut state = self.lock();
        if state.destroyed || self.closed.is_cancelled() {
            return false;
        }
        state.head = Some(SseHead {
            status,
            headers: headers.clone(),
        });
        state.head_count += 1;
        true
    }

    fn write(&self, chunk: Bytes) -> SseWrite {
        let mut state = self.lock();
        if state.destroyed || state.finished || self.closed.is_cancelled() {
            return SseWrite::Closed;
        }
        state.chunks.push(chunk);
        if state.full {
            SseWrite::Backpressure
        } else {
            SseWrite::Ready
        }
    }

    async fn wait_writable(&self) -> bool {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.lock();
                if state.destroyed || self.closed.is_cancelled() {
                    return false;
                }
                if !state.full {
                    return true;
                }
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = self.closed.cancelled() => return false,
            }
        }
    }

    fn finish(&self) {
        self.lock().finished = true;
    }

    fn destroy(&self) {
        self.lock().destroyed = true;
        self.closed.cancel();
        self.notify.notify_waiters();
    }

    fn closed_token(&self) -> CancelToken {
        self.closed.clone()
    }
}

fn memory_writer(sink: &Arc<MemorySseTransport>, options: SseWriterOptions) -> SseWriter {
    SseWriter::new(sink.clone(), options)
}

fn quiet_options() -> SseWriterOptions {
    SseWriterOptions {
        heartbeat_ms: Some(0),
        ..SseWriterOptions::default()
    }
}

// ------------------------------------------------------------------- SSE ---

#[test]
fn sse_writer_options_come_from_config_and_clamp() {
    let mut config = base_config();
    assert_eq!(config.sse_heartbeat_ms, 15_000);
    assert_eq!(config.sse_drain_timeout_ms, 5_000);
    let options = sse_writer_options(&config);
    assert_eq!(options.heartbeat_ms, Some(15_000));
    assert_eq!(options.drain_timeout_ms, Some(5_000));
    assert!(options.headers.is_empty());
    assert!(options.response_headers.is_empty());
    assert_eq!(DEFAULT_DRAIN_TIMEOUT_MS, 5_000);

    config.sse_heartbeat_ms = 0;
    assert_eq!(sse_writer_options(&config).heartbeat_ms, Some(0));
    config.sse_heartbeat_ms = 1;
    assert_eq!(sse_writer_options(&config).heartbeat_ms, Some(1_000));
    config.sse_heartbeat_ms = 900_000;
    assert_eq!(sse_writer_options(&config).heartbeat_ms, Some(600_000));
    config.sse_drain_timeout_ms = 900_000;
    assert_eq!(sse_writer_options(&config).drain_timeout_ms, Some(600_000));
    config.sse_drain_timeout_ms = 0;
    assert_eq!(sse_writer_options(&config).drain_timeout_ms, Some(0));
}

#[tokio::test]
async fn sse_writer_is_lazy_merges_headers_and_writes_exact_frames() {
    let sink = Arc::new(MemorySseTransport::default());
    let options = SseWriterOptions {
        heartbeat_ms: Some(0),
        response_headers: headers(&[
            ("x-request-id", "trace-1"),
            ("access-control-allow-origin", "*"),
            ("vary", "origin"),
            ("content-type", "application/json"),
            ("cache-control", "public, max-age=60"),
            ("connection", "close"),
            ("x-accel-buffering", "yes"),
        ]),
        headers: headers(&[
            ("x-custom", "extra"),
            ("cache-control", "no-transform-custom"),
        ]),
        ..SseWriterOptions::default()
    };
    let writer = memory_writer(&sink, options);
    // The writer is lazy: nothing reaches the transport before `head()`.
    assert!(sink.head().is_none());
    assert!(sink.chunks().is_empty());
    assert!(!writer.closed());

    assert!(writer.head());
    assert!(writer.head());
    assert_eq!(sink.head_count(), 1);
    let head = sink.head().expect("head written");
    assert_eq!(head.status, 200);
    assert_eq!(
        header_str(&head.headers, "content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        header_str(&head.headers, "cache-control"),
        Some("no-transform-custom")
    );
    assert_eq!(header_str(&head.headers, "connection"), Some("keep-alive"));
    assert_eq!(header_str(&head.headers, "x-accel-buffering"), Some("no"));
    assert_eq!(header_str(&head.headers, "x-request-id"), Some("trace-1"));
    assert_eq!(
        header_str(&head.headers, "access-control-allow-origin"),
        Some("*")
    );
    assert_eq!(header_str(&head.headers, "vary"), Some("origin"));
    assert_eq!(header_str(&head.headers, "x-custom"), Some("extra"));

    // Defaults always win over pre-existing reply headers, options.headers wins
    // over the SSE defaults (the TS object spread order).
    let plain_sink = Arc::new(MemorySseTransport::default());
    let plain = memory_writer(
        &plain_sink,
        SseWriterOptions {
            heartbeat_ms: Some(0),
            response_headers: headers(&[
                ("content-type", "application/json"),
                ("cache-control", "public"),
                ("connection", "close"),
                ("x-accel-buffering", "yes"),
            ]),
            ..SseWriterOptions::default()
        },
    );
    assert!(plain.head());
    let plain_head = plain_sink.head().unwrap();
    assert_eq!(
        header_str(&plain_head.headers, "content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        header_str(&plain_head.headers, "cache-control"),
        Some("no-cache, no-transform")
    );
    assert_eq!(
        header_str(&plain_head.headers, "connection"),
        Some("keep-alive")
    );
    assert_eq!(
        header_str(&plain_head.headers, "x-accel-buffering"),
        Some("no")
    );

    // Exact frame construction.
    assert!(writer.frame("payload", Some("message")));
    assert!(writer.frame("a\rb", None));
    assert!(writer.frame("a\r\nb", None));
    assert!(writer.frame("a\r\n\r\nb", None));
    assert!(writer.frame("first\nsecond\nthird", Some("message")));
    assert!(writer.frame("payload", Some("message\r\ndata: injected")));
    assert!(writer.frame("payload", Some("message\rdata: injected")));
    assert!(writer.frame("", Some("message")));
    assert!(writer.frame("x", Some("")));
    assert!(writer.frame_json(&json!({"ok": true}), None));
    assert!(writer.frame_json(&json!({"text": "héllo"}), Some("message")));
    assert!(writer.comment("note"));
    assert!(writer.heartbeat());
    assert_eq!(
        sink.body(),
        concat!(
            "event: message\ndata: payload\n\n",
            "data: a\ndata: b\n\n",
            "data: a\ndata: b\n\n",
            "data: a\ndata: \ndata: b\n\n",
            "event: message\ndata: first\ndata: second\ndata: third\n\n",
            "event: message  data: injected\ndata: payload\n\n",
            "event: message data: injected\ndata: payload\n\n",
            "event: message\ndata: \n\n",
            "data: x\n\n",
            "data: {\"ok\":true}\n\n",
            "event: message\ndata: {\"text\":\"héllo\"}\n\n",
            ": note\n\n",
            ": keep-alive\n\n",
        )
    );

    writer.close();
    assert!(writer.closed());
    assert!(writer.closed_signal().is_cancelled());
    assert!(sink.finished());
    assert!(!sink.destroyed());
    assert!(!writer.is_stalled());
    // Later frames are dropped.
    let before = sink.chunks().len();
    assert!(!writer.frame("late", None));
    assert!(!writer.comment("late"));
    assert_eq!(sink.chunks().len(), before);
    // Closing twice is idempotent.
    writer.close();
    assert!(!writer.frame_json(&json!({"late": true}), None));
    assert_eq!(sink.chunks().len(), before);
}

#[tokio::test]
async fn sse_writer_close_hook_and_heartbeat_are_bounded() {
    let sink = Arc::new(MemorySseTransport::default());
    let closes = Arc::new(AtomicUsize::new(0));
    let closes_hook = Arc::clone(&closes);
    let writer = memory_writer(
        &sink,
        SseWriterOptions {
            heartbeat_ms: Some(20),
            on_close: Some(Arc::new(move || {
                closes_hook.fetch_add(1, Ordering::SeqCst);
            })),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    assert!(sink.chunks().is_empty());
    tokio::time::sleep(Duration::from_millis(70)).await;
    let heartbeats = sink
        .chunks()
        .iter()
        .filter(|chunk| chunk.as_ref() == b": keep-alive\n\n")
        .count();
    assert!(heartbeats >= 1, "expected at least one heartbeat comment");
    writer.close();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    let count = sink.chunks().len();
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(sink.chunks().len(), count, "heartbeat stopped on close");

    // A throwing observer must not escape the close path.
    let panicking_sink = Arc::new(MemorySseTransport::default());
    let panicking = memory_writer(
        &panicking_sink,
        SseWriterOptions {
            heartbeat_ms: Some(0),
            on_close: Some(Arc::new(|| panic!("observer exploded"))),
            ..SseWriterOptions::default()
        },
    );
    assert!(panicking.head());
    panicking_sink.peer_close();
    wait_until(|| panicking.closed()).await;
    assert!(panicking.closed_signal().is_cancelled());
    assert!(!panicking.is_stalled());
}

#[tokio::test]
async fn sse_writer_peer_close_aborts_closed_signal_and_drops_frames() {
    let sink = Arc::new(MemorySseTransport::default());
    let writer = memory_writer(&sink, quiet_options());
    assert!(writer.head());
    assert!(!writer.closed_signal().is_cancelled());
    writer.frame("before", None);
    sink.peer_close();
    wait_until(|| writer.closed()).await;
    assert!(writer.closed_signal().is_cancelled());
    let before = sink.chunks().len();
    assert!(!writer.frame("after", None));
    assert!(!writer.comment("after"));
    assert_eq!(sink.chunks().len(), before);
}

#[tokio::test]
async fn sse_writer_backpressure_waits_for_drain_and_skips_comments_while_pending() {
    let sink = Arc::new(MemorySseTransport::default());
    let writer = memory_writer(
        &sink,
        SseWriterOptions {
            heartbeat_ms: Some(20),
            drain_timeout_ms: Some(1_000),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    sink.set_full(true);
    assert!(writer.frame("one", None));
    assert!(sink.is_full());
    // A comment or heartbeat never queues into a backed-up socket.
    assert!(!writer.comment("skip"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!sink.body().contains(": skip"));
    // The producer is blocked on drain while the socket is full.
    assert!(
        tokio::time::timeout(Duration::from_millis(30), writer.drain())
            .await
            .is_err(),
        "drain must wait for a backed-up socket"
    );
    sink.release_drain();
    tokio::time::timeout(Duration::from_millis(500), writer.drain())
        .await
        .expect("drain resolves after the socket catches up");
    assert!(!writer.is_stalled());
    assert!(!writer.closed());
    assert!(writer.frame("two", None));
    assert!(sink.body().contains("data: one\n\n"));
    assert!(sink.body().contains("data: two\n\n"));
    writer.close();
}

#[tokio::test]
async fn sse_writer_drain_stall_closes_aborts_destroys_and_drops_later_frames() {
    let sink = Arc::new(MemorySseTransport::default());
    let closes = Arc::new(AtomicUsize::new(0));
    let closes_hook = Arc::clone(&closes);
    let writer = memory_writer(
        &sink,
        SseWriterOptions {
            heartbeat_ms: Some(20),
            drain_timeout_ms: Some(30),
            on_close: Some(Arc::new(move || {
                closes_hook.fetch_add(1, Ordering::SeqCst);
            })),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    sink.set_full(true);
    assert!(writer.frame("first", None));
    let chunks_before = sink.chunks().len();
    tokio::time::timeout(Duration::from_millis(500), writer.drain())
        .await
        .expect("drain deadline releases the producer");
    assert!(writer.is_stalled());
    assert!(writer.closed());
    assert!(writer.closed_signal().is_cancelled());
    assert!(sink.destroyed());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(!writer.frame("second", None));
    assert!(!writer.frame("third", None));
    assert!(!writer.comment("late"));
    assert_eq!(sink.chunks().len(), chunks_before);
    // Heartbeat stopped too.
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(sink.chunks().len(), chunks_before);
    writer.close();
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn sse_writer_zero_drain_timeout_resolves_immediately_without_stalling() {
    let sink = Arc::new(MemorySseTransport::default());
    let writer = memory_writer(
        &sink,
        SseWriterOptions {
            heartbeat_ms: Some(0),
            drain_timeout_ms: Some(0),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    sink.set_full(true);
    assert!(writer.frame("frame", None));
    tokio::time::timeout(Duration::from_millis(50), writer.drain())
        .await
        .expect("zero drain timeout resolves immediately");
    assert!(!writer.is_stalled());
    assert!(!writer.closed());
    assert!(!sink.destroyed());
    writer.close();
}

#[tokio::test]
async fn combine_stream_signal_cancels_on_either_caller_or_writer_signal() {
    let sink = Arc::new(MemorySseTransport::default());
    let writer = memory_writer(&sink, quiet_options());
    assert!(writer.head());
    let caller = CancelToken::new();
    let combined = combine_stream_signal(Some(&caller), &writer);
    assert!(!combined.is_cancelled());
    caller.cancel();
    wait_until(|| combined.is_cancelled()).await;
    assert!(!writer.closed());

    let combined_writer = combine_stream_signal(None, &writer);
    assert!(!combined_writer.is_cancelled());
    writer.close();
    wait_until(|| combined_writer.is_cancelled()).await;
    assert!(combined_writer.is_cancelled());

    let already = CancelToken::new();
    already.cancel();
    let immediate = combine_stream_signal(Some(&already), &writer);
    assert!(immediate.is_cancelled());
    let no_caller = combine_stream_signal(None, &writer);
    assert!(no_caller.is_cancelled());
}

#[tokio::test]
async fn active_stream_guard_balances_the_gauge_in_every_exit_path() {
    let metrics = Metrics::new(true);
    let labels = [("surface", "openai.chat")];
    assert_eq!(metrics.active_streams.get(&labels), 0.0);
    let first = ActiveStreamGuard::acquire(&metrics, "openai.chat");
    assert_eq!(first.surface(), "openai.chat");
    assert_eq!(metrics.active_streams.get(&labels), 1.0);
    let second = ActiveStreamGuard::acquire(&metrics, "openai.chat");
    assert_eq!(metrics.active_streams.get(&labels), 2.0);
    drop(first);
    assert_eq!(metrics.active_streams.get(&labels), 1.0);
    second.release();
    assert_eq!(metrics.active_streams.get(&labels), 0.0);
    // A scoped guard released by an early return still balances.
    let result: Result<(), ()> = {
        let _guard = ActiveStreamGuard::acquire(&metrics, "openai.chat");
        assert_eq!(metrics.active_streams.get(&labels), 1.0);
        Err(())
    };
    assert!(result.is_err());
    assert_eq!(metrics.active_streams.get(&labels), 0.0);
}

#[tokio::test]
async fn dropping_the_last_writer_clone_still_closes_the_stream() {
    let sink = Arc::new(MemorySseTransport::default());
    let closes = Arc::new(AtomicUsize::new(0));
    let hook = Arc::clone(&closes);
    let writer = memory_writer(
        &sink,
        SseWriterOptions {
            heartbeat_ms: Some(0),
            on_close: Some(Arc::new(move || {
                hook.fetch_add(1, Ordering::SeqCst);
            })),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    assert!(writer.frame("data", None));
    let clone = writer.clone();
    drop(writer);
    assert!(!sink.finished(), "a live clone keeps the stream open");
    drop(clone);
    assert!(sink.finished());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParkedBodyPoll {
    Pending,
    CleanEof,
    Error(std::io::ErrorKind),
    Chunk,
}

/// Body stream parked inside `poll_next` with a waker that polls the stream
/// inline on wake. Dropping the channel sender wakes that waker synchronously,
/// so the poll runs at the exact instant `write`/`destroy` drops the sender.
struct ParkedBodyProbe {
    body: Mutex<Option<std::pin::Pin<Box<SseBodyStream>>>>,
    wake_poll: Mutex<Option<ParkedBodyPoll>>,
    wakes: AtomicUsize,
}

impl ParkedBodyProbe {
    fn new(body: SseBodyStream) -> Arc<Self> {
        Arc::new(Self {
            body: Mutex::new(Some(Box::pin(body))),
            wake_poll: Mutex::new(None),
            wakes: AtomicUsize::new(0),
        })
    }

    fn poll_once(self: &Arc<Self>, waker: std::task::Waker) -> ParkedBodyPoll {
        let mut body = self
            .body
            .lock()
            .expect("probe body lock")
            .take()
            .expect("parked body");
        let mut context = std::task::Context::from_waker(&waker);
        let outcome = match futures_util::Stream::poll_next(body.as_mut(), &mut context) {
            std::task::Poll::Ready(Some(Ok(_))) => ParkedBodyPoll::Chunk,
            std::task::Poll::Ready(Some(Err(error))) => ParkedBodyPoll::Error(error.kind()),
            std::task::Poll::Ready(None) => ParkedBodyPoll::CleanEof,
            std::task::Poll::Pending => ParkedBodyPoll::Pending,
        };
        *self.body.lock().expect("probe body lock") = Some(body);
        outcome
    }

    fn first_wake_poll(&self) -> Option<ParkedBodyPoll> {
        *self.wake_poll.lock().expect("probe wake lock")
    }
}

impl futures_util::task::ArcWake for ParkedBodyProbe {
    fn wake_by_ref(probe: &Arc<Self>) {
        probe.wakes.fetch_add(1, Ordering::SeqCst);
        let outcome = probe.poll_once(futures_util::task::noop_waker());
        let mut slot = probe.wake_poll.lock().expect("probe wake lock");
        if slot.is_none() {
            *slot = Some(outcome);
        }
    }
}

#[test]
fn hard_cap_overflow_wakes_a_parked_body_with_broken_pipe_not_clean_eof() {
    let (transport, body) = ChannelSseTransport::new(ChannelSseTransportOptions {
        high_water_bytes: 8,
        max_buffered_bytes: 4,
    });
    let probe = ParkedBodyProbe::new(body);
    let waker = futures_util::task::waker(Arc::clone(&probe));
    assert_eq!(probe.poll_once(waker), ParkedBodyPoll::Pending);
    assert_eq!(probe.wakes.load(Ordering::SeqCst), 0);
    let writer = SseWriter::new(
        transport.clone(),
        SseWriterOptions {
            heartbeat_ms: Some(0),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    // One frame is larger than the hard cap: the write drops the sender while
    // the body poller is parked and must wake it with a broken pipe, not EOF.
    assert!(!writer.frame("x", None));
    assert_eq!(probe.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(
        probe.first_wake_poll(),
        Some(ParkedBodyPoll::Error(std::io::ErrorKind::BrokenPipe))
    );
    assert!(writer.closed());
    assert_eq!(transport.buffered_bytes(), 0);
}

#[test]
fn destroy_wakes_a_parked_body_with_broken_pipe_not_clean_eof() {
    let (transport, body) = ChannelSseTransport::new(ChannelSseTransportOptions::default());
    let probe = ParkedBodyProbe::new(body);
    let waker = futures_util::task::waker(Arc::clone(&probe));
    assert_eq!(probe.poll_once(waker), ParkedBodyPoll::Pending);
    transport.destroy();
    assert_eq!(probe.wakes.load(Ordering::SeqCst), 1);
    assert_eq!(
        probe.first_wake_poll(),
        Some(ParkedBodyPoll::Error(std::io::ErrorKind::BrokenPipe))
    );
    assert_eq!(transport.buffered_bytes(), 0);
}

#[tokio::test]
async fn wait_writable_is_false_after_destroy_clears_a_full_queue() {
    let (transport, mut body) = ChannelSseTransport::new(ChannelSseTransportOptions {
        high_water_bytes: 8,
        max_buffered_bytes: 64,
    });
    assert_eq!(
        transport.write(Bytes::from_static(b"12345678")),
        SseWrite::Backpressure
    );
    let waiter_transport = transport.clone();
    let waiter = tokio::spawn(async move { waiter_transport.wait_writable().await });
    tokio::task::yield_now().await;
    transport.destroy();
    assert!(!waiter.await.expect("waiter task"));
    assert_eq!(transport.buffered_bytes(), 0);
    let first = body.next().await.expect("broken pipe item");
    assert_eq!(
        first.expect_err("destroyed transport errors").kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert!(body.next().await.is_none());
}

#[tokio::test]
async fn channel_transport_hard_cap_destroys_and_never_grows_the_queue() {
    let (transport, mut body) = ChannelSseTransport::new(ChannelSseTransportOptions {
        high_water_bytes: 8,
        max_buffered_bytes: 12,
    });
    let closes = Arc::new(AtomicUsize::new(0));
    let hook = Arc::clone(&closes);
    let writer = SseWriter::new(
        transport.clone(),
        SseWriterOptions {
            heartbeat_ms: Some(0),
            drain_timeout_ms: Some(5_000),
            on_close: Some(Arc::new(move || {
                hook.fetch_add(1, Ordering::SeqCst);
            })),
            ..SseWriterOptions::default()
        },
    );
    assert!(writer.head());
    // "data: \n\n" is 8 bytes: accepted exactly at the cap boundary and
    // reported as backpressure at the high-water mark.
    assert!(writer.frame("", None));
    assert_eq!(transport.buffered_bytes(), 8);
    // A second 8-byte frame would push the queue to 16 > 12: the transport must
    // fail instead of queueing unbounded; the writer closes, cancels the signal
    // and drops later frames without waiting for the 5 s drain deadline.
    let started = std::time::Instant::now();
    assert!(!writer.frame("", None));
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(writer.closed());
    assert!(writer.closed_signal().is_cancelled());
    assert!(!writer.is_stalled());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert_eq!(transport.buffered_bytes(), 0);
    assert!(!writer.frame("late", None));
    assert!(!writer.comment("late"));
    // The destroyed body stream aborts the HTTP connection rather than ending
    // cleanly as a successful response.
    let first = body.next().await.expect("broken-pipe item");
    assert_eq!(
        first.expect_err("destroyed transport errors").kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert!(body.next().await.is_none());
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_transport_multi_thread_accounting_never_spuriously_stalls() {
    const ROUNDS: usize = 4;
    const CHUNKS_PER_ROUND: usize = 100_000;
    const CHUNK: usize = 64;
    for _ in 0..ROUNDS {
        let (transport, body) = ChannelSseTransport::new(ChannelSseTransportOptions {
            high_water_bytes: CHUNK,
            max_buffered_bytes: 16 * 1024 * 1024,
        });
        // A raw polling thread keeps the body stream busy while the producer
        // writes: no wake-up/park latency hides the enqueue-vs-consume race.
        let consumer = std::thread::spawn(move || {
            let waker = futures_util::task::noop_waker_ref();
            let mut context = std::task::Context::from_waker(waker);
            let mut body = Box::pin(body);
            let mut bytes = 0usize;
            loop {
                match futures_util::Stream::poll_next(body.as_mut(), &mut context) {
                    std::task::Poll::Ready(Some(Ok(chunk))) => bytes += chunk.len(),
                    std::task::Poll::Ready(Some(Err(error))) => {
                        panic!("transport failed on a healthy stream: {error}")
                    }
                    std::task::Poll::Ready(None) => break,
                    std::task::Poll::Pending => std::hint::spin_loop(),
                }
            }
            // Keep the body stream alive until after `wait_writable` runs, so
            // the closed token is still clear and only the byte accounting is
            // under test.
            (bytes, body)
        });
        let chunk = Bytes::from(vec![b'x'; CHUNK]);
        for _ in 0..CHUNKS_PER_ROUND {
            match transport.write(chunk.clone()) {
                SseWrite::Ready | SseWrite::Backpressure => {}
                SseWrite::Closed => panic!("transport closed while the body was alive"),
            }
        }
        transport.finish();
        let (received, retained_body) = consumer.join().expect("consumer thread");
        assert_eq!(received, CHUNKS_PER_ROUND * CHUNK);
        assert_eq!(
            transport.buffered_bytes(),
            0,
            "write/poll accounting drifted"
        );
        let writable = tokio::time::timeout(Duration::from_millis(500), transport.wait_writable())
            .await
            .expect("wait_writable must not trust a stale high-water value");
        assert!(writable);
        drop(retained_body);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sse_writer_multi_thread_crossing_high_water_never_stalls_a_healthy_stream() {
    const FRAMES: usize = 1_000;
    for _ in 0..4 {
        let (transport, mut body) = ChannelSseTransport::new(ChannelSseTransportOptions {
            high_water_bytes: 64,
            max_buffered_bytes: 8 * 1024 * 1024,
        });
        let writer = SseWriter::new(
            transport.clone(),
            SseWriterOptions {
                heartbeat_ms: Some(0),
                drain_timeout_ms: Some(1_000),
                ..SseWriterOptions::default()
            },
        );
        assert!(writer.head());
        let consumer = tokio::spawn(async move {
            let mut chunks = 0usize;
            let mut bytes = 0usize;
            while let Some(item) = body.next().await {
                let item = item.expect("healthy stream chunk");
                chunks += 1;
                bytes += item.len();
            }
            (chunks, bytes)
        });
        let payload = "x".repeat(200);
        let frame_len = "data: ".len() + payload.len() + "\n\n".len();
        for _ in 0..FRAMES {
            assert!(writer.frame(&payload, None));
            writer.drain().await;
            assert!(
                !writer.is_stalled(),
                "healthy stream was spuriously stalled"
            );
            assert!(!writer.closed(), "healthy stream was spuriously closed");
        }
        writer.close();
        let (chunks, bytes) = consumer.await.expect("consumer task");
        assert_eq!(chunks, FRAMES);
        assert_eq!(bytes, FRAMES * frame_len);
        assert!(!writer.is_stalled());
        assert_eq!(transport.buffered_bytes(), 0);
    }
}

// ------------------------------------------------------- real loopback SSE ---

fn axum_sse_response(head: SseHead, body: SseBodyStream) -> Response {
    let mut builder = Response::builder().status(head.status);
    for (name, value) in head.headers.iter() {
        builder = builder.header(name, value);
    }
    builder.body(Body::from_stream(body)).expect("SSE response")
}

async fn spawn_axum(app: Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, handle)
}

#[tokio::test]
async fn sse_stream_over_real_loopback_http_has_exact_head_and_bytes() {
    let config = base_config();
    let app = Router::new().route(
        "/sse",
        get(move || {
            let config = config.clone();
            async move {
                let (transport, body) =
                    ChannelSseTransport::new(ChannelSseTransportOptions::default());
                let mut options = sse_writer_options(&config);
                options.heartbeat_ms = Some(0);
                options.response_headers = headers(&[
                    ("x-request-id", "trace-real"),
                    ("access-control-allow-origin", "*"),
                    ("vary", "origin"),
                ]);
                let writer = SseWriter::new(transport.clone(), options);
                assert!(writer.head());
                assert!(writer.frame("first\nsecond", Some("message")));
                assert!(writer.frame_json(&json!({"ok": true}), None));
                assert!(writer.comment("note"));
                writer.close();
                let head = transport.take_head().expect("head");
                axum_sse_response(head, body)
            }
        }),
    );
    let (addr, server) = spawn_axum(app).await;
    let response = reqwest::Client::new()
        .get(format!("http://{addr}/sse"))
        .send()
        .await
        .expect("response");
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "text/event-stream; charset=utf-8"
    );
    assert_eq!(
        response.headers().get("cache-control").unwrap(),
        "no-cache, no-transform"
    );
    assert_eq!(response.headers().get("x-accel-buffering").unwrap(), "no");
    assert_eq!(
        response.headers().get("x-request-id").unwrap(),
        "trace-real"
    );
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "*"
    );
    assert_eq!(response.headers().get("vary").unwrap(), "origin");
    let body = response.bytes().await.expect("body");
    assert_eq!(
        String::from_utf8(body.to_vec()).unwrap(),
        concat!(
            "event: message\ndata: first\ndata: second\n\n",
            "data: {\"ok\":true}\n\n",
            ": note\n\n",
        )
    );
    server.abort();
}

#[tokio::test]
async fn sse_slow_reader_stalls_and_destroys_the_loopback_connection() {
    struct SlowState {
        stalled: AtomicBool,
        cancelled: AtomicBool,
        frames: AtomicUsize,
    }
    let state = Arc::new(SlowState {
        stalled: AtomicBool::new(false),
        cancelled: AtomicBool::new(false),
        frames: AtomicUsize::new(0),
    });
    let handler_state = Arc::clone(&state);
    let app = Router::new().route(
        "/slow",
        get(move || {
            let state = Arc::clone(&handler_state);
            async move {
                let (transport, body) = ChannelSseTransport::new(ChannelSseTransportOptions {
                    high_water_bytes: 1_024,
                    max_buffered_bytes: 1_048_576,
                });
                let writer = SseWriter::new(
                    transport.clone(),
                    SseWriterOptions {
                        heartbeat_ms: Some(0),
                        drain_timeout_ms: Some(80),
                        ..SseWriterOptions::default()
                    },
                );
                assert!(writer.head());
                let first = "x".repeat(32 * 1024);
                assert!(writer.frame(&first, None));
                let head = transport.take_head().expect("head");
                let producer = writer.clone();
                let producer_state = Arc::clone(&state);
                tokio::spawn(async move {
                    let frame = "y".repeat(32 * 1024);
                    for _ in 0..2_000 {
                        if producer.closed_signal().is_cancelled() {
                            break;
                        }
                        if !producer.frame(&frame, None) {
                            break;
                        }
                        producer_state.frames.fetch_add(1, Ordering::SeqCst);
                        producer.drain().await;
                    }
                    if producer.closed_signal().is_cancelled() {
                        producer_state.cancelled.store(true, Ordering::SeqCst);
                    }
                    if producer.is_stalled() {
                        producer_state.stalled.store(true, Ordering::SeqCst);
                    }
                    producer.close();
                });
                axum_sse_response(head, body)
            }
        }),
    );
    let (addr, server) = spawn_axum(app).await;
    let mut client = TcpStream::connect(addr).await.expect("connect");
    client
        .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .expect("request");
    // Read only the head, then stop consuming: the kernel buffers fill and the
    // writer must hit its bounded high-water mark and drain deadline.
    let mut head_bytes = Vec::new();
    let mut byte = [0u8; 1];
    while !head_bytes.ends_with(b"\r\n\r\n") {
        let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut byte))
            .await
            .expect("head read timeout")
            .expect("head read");
        assert_eq!(read, 1, "connection closed before the SSE head");
        head_bytes.push(byte[0]);
    }
    wait_until(|| state.stalled.load(Ordering::SeqCst)).await;
    assert!(state.cancelled.load(Ordering::SeqCst));
    assert!(state.frames.load(Ordering::SeqCst) > 0);
    // The stalled writer destroyed the connection: the reader cannot drain a
    // complete response after the deadline.
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut rest))
        .await
        .expect("connection should close after the stall");
    // Either EOF or a reset is acceptable; a complete stream is not.
    let _ = read;
    assert!(rest.len() < 32 * 1024 * 2_000, "stream was not destroyed");
    server.abort();
}

#[tokio::test]
async fn sse_client_disconnect_aborts_the_producer_over_real_loopback() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let handler_cancelled = Arc::clone(&cancelled);
    let app = Router::new().route(
        "/sse",
        get(move || {
            let cancelled = Arc::clone(&handler_cancelled);
            async move {
                let (transport, body) =
                    ChannelSseTransport::new(ChannelSseTransportOptions::default());
                let writer = SseWriter::new(
                    transport.clone(),
                    SseWriterOptions {
                        heartbeat_ms: Some(20),
                        drain_timeout_ms: Some(100),
                        ..SseWriterOptions::default()
                    },
                );
                assert!(writer.head());
                assert!(writer.frame("first", Some("message")));
                let head = transport.take_head().expect("head");
                let producer = writer.clone();
                tokio::spawn(async move {
                    let signal = producer.closed_signal();
                    tokio::select! {
                        _ = signal.cancelled() => {
                            cancelled.store(true, Ordering::SeqCst);
                        }
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                    producer.close();
                });
                axum_sse_response(head, body)
            }
        }),
    );
    let (addr, server) = spawn_axum(app).await;
    let mut client = TcpStream::connect(addr).await.expect("connect");
    client
        .write_all(b"GET /sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request");
    let mut buf = [0u8; 1024];
    let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
        .await
        .expect("read timeout")
        .expect("read");
    assert!(read > 0);
    drop(client);
    wait_until(|| cancelled.load(Ordering::SeqCst)).await;
    server.abort();
}

// -------------------------------------------------------------- disconnect ---

#[tokio::test]
async fn disconnect_signal_ignores_request_close_and_honours_response_finish() {
    let lifecycle = ConnectionLifecycle::new();
    let signal = create_disconnect_signal(Arc::new(lifecycle.clone()));
    // Node's request-stream close after body consumption is not a disconnect.
    lifecycle.emit_request_body_close();
    assert!(!signal.is_disconnected());

    // Response close while unfinished aborts.
    lifecycle.emit_response_close();
    assert!(signal.is_disconnected());
    assert!(signal.signal().is_cancelled());

    // A normally finished response is not a disconnect, even when its socket
    // closes afterwards.
    let finished = ConnectionLifecycle::new();
    let finished_signal = create_disconnect_signal(Arc::new(finished.clone()));
    finished.mark_response_finished();
    finished.emit_response_close();
    finished.emit_transport_close();
    assert!(!finished_signal.is_disconnected());

    // Transport/socket close during an unfinished response aborts.
    let socket_closed = ConnectionLifecycle::new();
    let socket_signal = create_disconnect_signal(Arc::new(socket_closed.clone()));
    socket_closed.emit_transport_close();
    assert!(socket_signal.is_disconnected());

    // Already-destroyed connections abort immediately.
    let destroyed = ConnectionLifecycle::new();
    destroyed.emit_transport_close();
    let destroyed_signal = create_disconnect_signal(Arc::new(destroyed.clone()));
    assert!(destroyed_signal.is_disconnected());

    // Dispose detaches the listener.
    let disposed_lifecycle = ConnectionLifecycle::new();
    let disposed = create_disconnect_signal(Arc::new(disposed_lifecycle.clone()));
    disposed.dispose();
    disposed_lifecycle.emit_response_close();
    assert!(!disposed.is_disconnected());
}

#[tokio::test]
async fn disconnect_signal_cancels_a_producer_and_combines_with_sse_writer() {
    let lifecycle = ConnectionLifecycle::new();
    let disconnect = create_disconnect_signal(Arc::new(lifecycle.clone()));
    let turn_cancelled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&turn_cancelled);
    let turn_signal = disconnect.signal();
    let turn = tokio::spawn(async move {
        tokio::select! {
            _ = turn_signal.cancelled() => { flag.store(true, Ordering::SeqCst); }
            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
        }
    });
    lifecycle.emit_response_close();
    tokio::time::timeout(Duration::from_secs(1), turn)
        .await
        .expect("producer stopped")
        .expect("producer task");
    assert!(turn_cancelled.load(Ordering::SeqCst));

    let sink = Arc::new(MemorySseTransport::default());
    let writer = memory_writer(&sink, quiet_options());
    assert!(writer.head());
    let lifecycle = ConnectionLifecycle::new();
    let disconnect = create_disconnect_signal(Arc::new(lifecycle.clone()));
    let combined = combine_stream_signal(Some(&disconnect.signal()), &writer);
    writer.close();
    wait_until(|| combined.is_cancelled()).await;
    let _ = &lifecycle;
}

struct CloseDuringSubscribeEvents {
    destroyed: AtomicBool,
    listeners: Mutex<HashMap<u64, Arc<dyn Fn() + Send + Sync>>>,
    next_id: AtomicU64,
}

impl DisconnectEvents for CloseDuringSubscribeEvents {
    fn response_finished(&self) -> bool {
        false
    }

    fn is_destroyed(&self) -> bool {
        self.destroyed.load(Ordering::SeqCst)
    }

    fn subscribe_close(&self, listener: Arc<dyn Fn() + Send + Sync>) -> u64 {
        // The close happens between the old pre-check and listener registration:
        // the event source is destroyed before the listener is attached, and the
        // missed close is not replayed to it.
        self.destroyed.store(true, Ordering::SeqCst);
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.listeners.lock().unwrap().insert(id, listener);
        id
    }

    fn unsubscribe_close(&self, id: u64) {
        self.listeners.lock().unwrap().remove(&id);
    }
}

#[test]
fn disconnect_signal_subscribes_before_rechecking_destroyed() {
    let events = Arc::new(CloseDuringSubscribeEvents {
        destroyed: AtomicBool::new(false),
        listeners: Mutex::new(HashMap::new()),
        next_id: AtomicU64::new(1),
    });
    let signal = create_disconnect_signal(events);
    assert!(
        signal.is_disconnected(),
        "a close racing the subscription must still cancel the signal"
    );
    assert!(signal.signal().is_cancelled());
}

#[test]
fn disconnect_signal_never_misses_a_concurrent_transport_close() {
    for _ in 0..200 {
        let lifecycle = ConnectionLifecycle::new();
        let closer_lifecycle = lifecycle.clone();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let closer_barrier = Arc::clone(&barrier);
        let closer = std::thread::spawn(move || {
            closer_barrier.wait();
            closer_lifecycle.emit_transport_close();
        });
        barrier.wait();
        let signal = create_disconnect_signal(Arc::new(lifecycle.clone()));
        closer.join().expect("closer thread");
        assert!(
            signal.is_disconnected(),
            "a transport close racing create_disconnect_signal must be observed"
        );
    }
}

#[tokio::test]
async fn disconnect_signal_fires_on_real_tcp_close_and_cancels_the_turn() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let cancelled = Arc::new(AtomicBool::new(false));
    let server_cancelled = Arc::clone(&cancelled);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = vec![0u8; 4096];
        let _ = socket.read(&mut request).await.expect("request");
        let lifecycle = ConnectionLifecycle::new();
        let disconnect = create_disconnect_signal(Arc::new(lifecycle.clone()));
        let turn_signal = disconnect.signal();
        let turn = tokio::spawn(async move {
            tokio::select! {
                _ = turn_signal.cancelled() => {
                    server_cancelled.store(true, Ordering::SeqCst);
                }
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        });
        // The client sends no body and then closes; EOF on the read side is the
        // buffered-request disconnect signal.
        let mut eof = [0u8; 1];
        let _ = socket.read(&mut eof).await;
        lifecycle.emit_transport_close();
        turn.await.expect("turn task");
        let _ = socket.shutdown().await;
    });
    let mut client = TcpStream::connect(addr).await.expect("connect");
    client
        .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request");
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("server finished")
        .expect("server task");
    assert!(cancelled.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------- timeouts ---

struct TestConnection {
    complete: AtomicBool,
    destroys: AtomicUsize,
    token: CancelToken,
}

impl TestConnection {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            complete: AtomicBool::new(false),
            destroys: AtomicUsize::new(0),
            token: CancelToken::new(),
        })
    }

    fn set_complete(&self, complete: bool) {
        self.complete.store(complete, Ordering::SeqCst);
    }

    fn destroys(&self) -> usize {
        self.destroys.load(Ordering::SeqCst)
    }
}

impl ConnectionControl for TestConnection {
    fn body_complete(&self) -> bool {
        self.complete.load(Ordering::SeqCst)
    }

    fn destroy(&self) {
        self.destroys.fetch_add(1, Ordering::SeqCst);
        self.token.cancel();
    }
}

#[test]
fn request_timeout_classifies_streaming_and_buffered_bodies() {
    let mut config = base_config();
    config.upstream_request_timeout_ms = 600_000;
    assert!(is_streaming_body(Some(&json!({"stream": true}))));
    assert!(!is_streaming_body(Some(&json!({"stream": false}))));
    assert!(!is_streaming_body(Some(&json!({"stream": "true"}))));
    assert!(!is_streaming_body(Some(&json!({"stream": 1}))));
    assert!(!is_streaming_body(None));
    assert!(!is_streaming_body(Some(&json!([{"stream": true}]))));
    assert!(!is_streaming_body(Some(&Value::String("text".to_string()))));
    assert_eq!(
        request_timeout_for(&config, Some(&json!({"stream": true}))),
        0
    );
    assert_eq!(
        request_timeout_for(&config, Some(&json!({"stream": false}))),
        600_000
    );
    assert_eq!(request_timeout_for(&config, None), 600_000);
}

#[tokio::test]
async fn body_deadline_is_wall_clock_idempotent_and_cleared() {
    let connection = TestConnection::new();
    let state = RequestTimeoutState::new();
    assert!(!state.arm_body_deadline(connection.clone(), 0));
    assert!(!state.body_deadline_armed());

    assert!(state.arm_body_deadline(connection.clone(), 40));
    assert!(state.body_deadline_armed());
    // Re-arming must not extend the budget or install a second timer.
    tokio::time::sleep(Duration::from_millis(15)).await;
    assert!(!state.arm_body_deadline(connection.clone(), 40));
    tokio::time::sleep(Duration::from_millis(45)).await;
    assert_eq!(connection.destroys(), 1);
    assert!(!state.body_deadline_armed());

    // A body that completed before the deadline is spared at fire time.
    let complete = TestConnection::new();
    complete.set_complete(true);
    let complete_state = RequestTimeoutState::new();
    assert!(complete_state.arm_body_deadline(complete.clone(), 30));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(complete.destroys(), 0);

    // Clearing makes the deadline inert.
    let cleared = TestConnection::new();
    let cleared_state = RequestTimeoutState::new();
    assert!(cleared_state.arm_body_deadline(cleared.clone(), 30));
    cleared_state.clear_body_deadline();
    assert!(!cleared_state.body_deadline_armed());
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(cleared.destroys(), 0);
}

#[tokio::test]
async fn response_close_keeps_an_incomplete_body_deadline_but_clears_a_complete_one() {
    let incomplete = TestConnection::new();
    let incomplete_state = RequestTimeoutState::new();
    assert!(incomplete_state.arm_body_deadline(incomplete.clone(), 40));
    // A rejected request whose body never arrived keeps its dribble bound.
    incomplete_state.on_response_close(incomplete.as_ref());
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(incomplete.destroys(), 1);

    let complete = TestConnection::new();
    complete.set_complete(true);
    let complete_state = RequestTimeoutState::new();
    assert!(complete_state.arm_body_deadline(complete.clone(), 40));
    complete_state.on_response_close(complete.as_ref());
    assert!(!complete_state.body_deadline_armed());
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(complete.destroys(), 0);
}

#[tokio::test]
async fn buffered_request_timeout_is_applied_and_streaming_stays_unbounded() {
    let mut config = base_config();
    config.upstream_request_timeout_ms = 40;

    let buffered = TestConnection::new();
    let state = RequestTimeoutState::new();
    assert_eq!(
        state.apply_request_timeout(buffered.clone(), &config, Some(&json!({"stream": false}))),
        40
    );
    assert!(state.request_timeout_armed());
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(buffered.destroys(), 1);

    let streamed = TestConnection::new();
    let stream_state = RequestTimeoutState::new();
    assert_eq!(
        stream_state.apply_request_timeout(
            streamed.clone(),
            &config,
            Some(&json!({"stream": true}))
        ),
        0
    );
    assert!(!stream_state.request_timeout_armed());
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(streamed.destroys(), 0);

    // Dropping the per-request state disarms the buffered request timer.
    let dropped = TestConnection::new();
    {
        let dropped_state = RequestTimeoutState::new();
        assert_eq!(
            dropped_state.apply_request_timeout(
                dropped.clone(),
                &config,
                Some(&json!({"stream": false}))
            ),
            40
        );
    }
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(dropped.destroys(), 0);
}

async fn read_until_headers(stream: &mut TcpStream) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 512];
    loop {
        let read = stream.read(&mut tmp).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..read]);
        if buf.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    buf
}

#[tokio::test]
async fn body_deadline_destroys_a_dribbling_tcp_connection_even_after_rejection() {
    let mut config = base_config();
    config.body_timeout_ms = 60;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let _ = read_until_headers(&mut socket).await;
        let destroy = CancelToken::new();
        let complete = Arc::new(AtomicBool::new(false));
        let connection = Arc::new(ConnectionGuard::from_token(
            Arc::clone(&complete),
            destroy.clone(),
        ));
        let state = RequestTimeoutState::new();
        assert!(state.arm_body_deadline(connection.clone(), config.body_timeout_ms));
        // The authenticator rejects while the client is still dribbling the
        // body: the response closes, the incomplete deadline must stay armed.
        socket
            .write_all(
                b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: keep-alive\r\n\r\n",
            )
            .await
            .expect("401");
        state.on_response_close(connection.as_ref());
        tokio::time::timeout(Duration::from_secs(2), destroy.cancelled())
            .await
            .expect("body deadline fired");
        let _ = socket.shutdown().await;
    });
    let mut client = TcpStream::connect(addr).await.expect("connect");
    client
        .write_all(
            b"POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\nabc",
        )
        .await
        .expect("request");
    let response = tokio::time::timeout(Duration::from_secs(1), read_until_headers(&mut client))
        .await
        .expect("401 response timeout");
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 401"));
    // After the deadline the socket is destroyed: the client sees EOF.
    let mut eof = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut eof))
        .await
        .expect("connection should close at the body deadline");
    match read {
        Ok(0) | Err(_) => {}
        Ok(_) => panic!("unexpected bytes after the body deadline"),
    }
    server.await.expect("server task");
}

#[tokio::test]
async fn buffered_request_timeout_destroys_the_tcp_connection_without_a_response() {
    let mut config = base_config();
    config.upstream_request_timeout_ms = 50;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let _ = read_until_headers(&mut socket).await;
        let destroy = CancelToken::new();
        let complete = Arc::new(AtomicBool::new(true));
        let connection = Arc::new(ConnectionGuard::from_token(
            Arc::clone(&complete),
            destroy.clone(),
        ));
        let state = RequestTimeoutState::new();
        assert_eq!(
            state.apply_request_timeout(
                connection.clone(),
                &config,
                Some(&json!({"stream": false}))
            ),
            50
        );
        tokio::time::timeout(Duration::from_secs(2), destroy.cancelled())
            .await
            .expect("request timeout fired");
        let _ = socket.shutdown().await;
    });
    let mut client = TcpStream::connect(addr).await.expect("connect");
    let body = "{\"stream\":false}";
    client
        .write_all(
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .expect("request");
    let mut buf = [0u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
        .await
        .expect("timeout close");
    match read {
        Ok(0) | Err(_) => {}
        Ok(n) => panic!("buffered timeout must not send a response: {n} bytes"),
    }
    server.await.expect("server task");
}

#[tokio::test]
async fn streaming_request_timeout_remains_unbounded_over_tcp() {
    let mut config = base_config();
    config.upstream_request_timeout_ms = 40;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let _ = read_until_headers(&mut socket).await;
        let destroy = CancelToken::new();
        let complete = Arc::new(AtomicBool::new(true));
        let connection = Arc::new(ConnectionGuard::from_token(
            Arc::clone(&complete),
            destroy.clone(),
        ));
        let state = RequestTimeoutState::new();
        assert_eq!(
            state.apply_request_timeout(
                connection.clone(),
                &config,
                Some(&json!({"stream": true}))
            ),
            0
        );
        assert!(!state.request_timeout_armed());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!destroy.is_cancelled());
        let _ = socket
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            .await;
        let _ = socket.shutdown().await;
    });
    let mut client = TcpStream::connect(addr).await.expect("connect");
    let body = "{\"stream\":true}";
    client
        .write_all(
            format!(
                "POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .expect("request");
    let response = tokio::time::timeout(Duration::from_secs(2), read_until_headers(&mut client))
        .await
        .expect("response timeout");
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));
    server.await.expect("server task");
}

// -------------------------------------------------------------- error render ---

#[test]
fn openai_error_rendering_keeps_request_id_cors_and_retry_after() {
    let renderer = AppErrorRenderer::new(vec!["*".to_string()]);
    let error = ApiError::new(
        429,
        ErrorKind::RateLimitError,
        "Slow down.",
        ApiErrorOptions {
            code: Some("rate_limit_exceeded".to_string()),
            retry_after_ms: Some(1_500),
            ..ApiErrorOptions::default()
        },
    );
    let ctx = ErrorRenderContext::new("POST", "/v1/chat/completions", "req-1")
        .with_matched_route("/v1/chat/completions")
        .with_request_headers(headers(&[("origin", "https://app.example")]))
        .with_existing_headers(headers(&[
            ("vary", "accept-encoding"),
            ("x-existing", "yes"),
        ]));
    let rendered = renderer.render_api_error(&error, &ctx);
    assert_eq!(rendered.status, 429);
    assert_eq!(rendered.envelope, ErrorEnvelope::OpenAi);
    assert_eq!(header_str(&rendered.headers, "x-request-id"), Some("req-1"));
    assert_eq!(
        header_str(&rendered.headers, "access-control-allow-origin"),
        Some("*")
    );
    assert_eq!(
        header_str(&rendered.headers, "vary"),
        Some("accept-encoding, origin")
    );
    assert_eq!(
        header_str(&rendered.headers, "content-type"),
        Some("application/json; charset=utf-8")
    );
    assert_eq!(header_str(&rendered.headers, "retry-after"), Some("2"));
    assert_eq!(header_str(&rendered.headers, "x-existing"), Some("yes"));
    assert_eq!(
        rendered.body,
        json!({"error": {
            "message": "Slow down.",
            "type": "rate_limit_error",
            "code": "rate_limit_exceeded",
            "param": null
        }})
    );
    assert_eq!(
        rendered.body_bytes(),
        serde_json::to_vec(&rendered.body).unwrap()
    );
    assert_eq!(rendered.error_code(), Some("rate_limit_exceeded"));

    // A renderer with an explicit allow-list rejects other origins.
    let restricted = AppErrorRenderer::new(vec!["https://app.example".to_string()]);
    let disallowed = restricted.render_api_error(
        &error,
        &ErrorRenderContext::new("GET", "/x", "r2")
            .with_request_headers(headers(&[("origin", "https://evil.example")])),
    );
    assert!(disallowed
        .headers
        .get("access-control-allow-origin")
        .is_none());
    assert!(disallowed.headers.get("vary").is_none());

    // No retry-after for a zero hint; one-second ceil boundary.
    let mut no_hint = error.clone();
    no_hint.retry_after_ms = Some(0);
    assert!(renderer
        .render_api_error(&no_hint, &ctx)
        .headers
        .get("retry-after")
        .is_none());
    let mut one = error.clone();
    one.retry_after_ms = Some(1_001);
    assert_eq!(
        header_str(
            &renderer.render_api_error(&one, &ctx).headers,
            "retry-after"
        ),
        Some("2")
    );
    one.retry_after_ms = Some(1_000);
    assert_eq!(
        header_str(
            &renderer.render_api_error(&one, &ctx).headers,
            "retry-after"
        ),
        Some("1")
    );
}

#[test]
fn anthropic_and_openai_envelopes_are_selected_by_surface() {
    let renderer = AppErrorRenderer::new(vec![]);
    let error = ApiError::new(
        400,
        ErrorKind::InvalidRequestError,
        "Bad input.",
        ApiErrorOptions {
            code: Some("invalid_request".to_string()),
            param: Some("model".to_string()),
            ..ApiErrorOptions::default()
        },
    );
    let openai = renderer.render_api_error(
        &error,
        &ErrorRenderContext::new("POST", "/v1/chat/completions", "r1")
            .with_matched_route("/v1/chat/completions"),
    );
    assert_eq!(openai.envelope, ErrorEnvelope::OpenAi);
    assert_eq!(
        openai.body,
        json!({"error": {"message": "Bad input.", "type": "invalid_request_error", "code": "invalid_request", "param": "model"}})
    );

    let anthropic = renderer.render_api_error(
        &error,
        &ErrorRenderContext::new("POST", "/v1/messages", "r2").with_matched_route("/v1/messages"),
    );
    assert_eq!(anthropic.envelope, ErrorEnvelope::Anthropic);
    assert_eq!(
        anthropic.body,
        json!({"type": "error", "error": {"type": "invalid_request_error", "message": "Bad input."}})
    );
    assert!(anthropic.body["error"].get("code").is_none());
    assert!(anthropic.body["error"].get("param").is_none());

    let timeout = ApiError::new(
        504,
        ErrorKind::TimeoutError,
        "Too slow.",
        ApiErrorOptions::default(),
    );
    let anthropic_timeout = renderer.render_api_error(
        &timeout,
        &ErrorRenderContext::new("POST", "/v1/messages/count_tokens", "r3")
            .with_matched_route("/v1/messages/count_tokens"),
    );
    assert_eq!(
        anthropic_timeout.body["error"]["type"],
        json!("timeout_error")
    );
    let overloaded = ApiError::new(
        503,
        ErrorKind::OverloadedError,
        "Busy.",
        ApiErrorOptions::default(),
    );
    assert_eq!(
        renderer
            .render_api_error(
                &overloaded,
                &ErrorRenderContext::new("POST", "/v1/messages", "r4")
            )
            .body["error"]["type"],
        json!("overloaded_error")
    );
}

#[test]
fn not_found_uses_exact_anthropic_surface_and_drops_the_query() {
    let renderer = AppErrorRenderer::new(vec![]);
    let openai = renderer.render_not_found(&ErrorRenderContext::new(
        "GET",
        "/v1/messages/extra?x=1",
        "r1",
    ));
    assert_eq!(openai.status, 404);
    assert_eq!(openai.envelope, ErrorEnvelope::OpenAi);
    assert_eq!(
        openai.body["error"]["message"],
        json!("No route for GET /v1/messages/extra.")
    );
    assert_eq!(openai.body["error"]["code"], json!("not_found_error"));

    let anthropic =
        renderer.render_not_found(&ErrorRenderContext::new("GET", "/v1/messages?x=1", "r2"));
    assert_eq!(anthropic.status, 404);
    assert_eq!(anthropic.envelope, ErrorEnvelope::Anthropic);
    assert_eq!(
        anthropic.body["error"]["message"],
        json!("No route for GET /v1/messages.")
    );
    assert_eq!(anthropic.body["error"]["type"], json!("not_found_error"));
    assert!(anthropic.body["error"].get("code").is_none());

    // A malformed target that never matched a route still uses the exact
    // surface for not-found (unlike framework rejections below).
    let malformed_not_found =
        renderer.render_not_found(&ErrorRenderContext::new("GET", "/v1/messages/%FF", "r3"));
    assert_eq!(malformed_not_found.envelope, ErrorEnvelope::OpenAi);
}

#[test]
fn framework_errors_clamp_status_keep_code_hide_message_and_charge_auth() {
    let renderer = AppErrorRenderer::new(vec!["https://app.example".to_string()]);
    let ctx = ErrorRenderContext::new("GET", "/v1/models/%FF", "req-fw")
        .with_request_headers(headers(&[("origin", "https://app.example")]))
        .with_existing_headers(headers(&[("vary", "origin")]));
    for (status, expected) in [
        (None, 400),
        (Some(500), 400),
        (Some(399), 400),
        (Some(413), 413),
        (Some(415), 415),
    ] {
        let rendered = renderer.render_framework_error(
            FrameworkError::new(status, Some("FST_ERR_BAD_URL")),
            &ctx,
            || Ok(()),
        );
        assert_eq!(rendered.status, expected);
        assert_eq!(rendered.envelope, ErrorEnvelope::OpenAi);
        assert_eq!(rendered.body["error"]["code"], json!("FST_ERR_BAD_URL"));
        assert_eq!(
            rendered.body["error"]["message"],
            json!("The request could not be processed.")
        );
        assert_eq!(
            rendered.body["error"]["type"],
            json!("invalid_request_error")
        );
        assert_eq!(
            header_str(&rendered.headers, "x-request-id"),
            Some("req-fw")
        );
        assert_eq!(
            header_str(&rendered.headers, "access-control-allow-origin"),
            Some("https://app.example")
        );
        assert_eq!(header_str(&rendered.headers, "vary"), Some("origin"));
    }

    // Missing code falls back to invalid_request.
    let defaulted =
        renderer.render_framework_error(FrameworkError::new(Some(400), None), &ctx, || Ok(()));
    assert_eq!(defaulted.body["error"]["code"], json!("invalid_request"));

    // Malformed targets under the Anthropic prefix use the Anthropic envelope.
    let anthropic = renderer.render_framework_error(
        FrameworkError::new(Some(400), Some("FST_ERR_BAD_URL")),
        &ErrorRenderContext::new("POST", "/v1/messages/%FF", "req-anth"),
        || Ok(()),
    );
    assert_eq!(anthropic.envelope, ErrorEnvelope::Anthropic);
    assert_eq!(
        anthropic.body,
        json!({"type": "error", "error": {
            "type": "invalid_request_error",
            "message": "The request could not be processed."
        }})
    );
    assert!(anthropic.body["error"].get("code").is_none());

    // The failed-auth throttle hook can replace the error and adds retry-after.
    let throttled = renderer.render_framework_error(
        FrameworkError::new(Some(400), Some("FST_ERR_BAD_URL")),
        &ctx,
        || {
            Err(ApiError::new(
                429,
                ErrorKind::RateLimitError,
                "Too many rejected attempts.",
                ApiErrorOptions {
                    code: Some("rate_limit_exceeded".to_string()),
                    retry_after_ms: Some(1_200),
                    ..ApiErrorOptions::default()
                },
            ))
        },
    );
    assert_eq!(throttled.status, 429);
    assert_eq!(
        throttled.body["error"]["code"],
        json!("rate_limit_exceeded")
    );
    assert_eq!(
        throttled.body["error"]["message"],
        json!("Too many rejected attempts.")
    );
    assert_eq!(header_str(&throttled.headers, "retry-after"), Some("2"));
    assert_eq!(throttled.body["error"]["type"], json!("rate_limit_error"));

    // The limiter-backed convenience path charges the failed-auth bucket.
    let config = base_config();
    let limiters = create_rate_limiters(&config, None);
    let mut saw_throttle = false;
    for _ in 0..20 {
        let rendered = renderer.render_framework_error_with_limiters(
            FrameworkError::new(Some(400), Some("FST_ERR_BAD_URL")),
            &ctx,
            &limiters,
            "198.51.100.71",
        );
        if rendered.status == 429 {
            assert_eq!(rendered.body["error"]["code"], json!("rate_limit_exceeded"));
            assert!(rendered.headers.get("retry-after").is_some());
            saw_throttle = true;
            break;
        }
        assert_eq!(rendered.status, 400);
    }
    assert!(saw_throttle, "malformed-target flood must be throttled");
}

#[test]
fn validation_internal_and_fallback_error_mappings_are_exact() {
    let renderer = AppErrorRenderer::new(vec![]);
    let ctx = ErrorRenderContext::new("POST", "/v1/messages", "req-val")
        .with_matched_route("/v1/messages");
    let validation =
        renderer.render_validation_error("messages must be an array", Some("/messages"), &ctx);
    assert_eq!(validation.status, 400);
    assert_eq!(validation.envelope, ErrorEnvelope::Anthropic);
    assert_eq!(
        validation.body,
        json!({"type": "error", "error": {
            "type": "invalid_request_error",
            "message": "messages must be an array"
        }})
    );
    let openai_validation = renderer.render_validation_error(
        "model is required",
        None,
        &ErrorRenderContext::new("POST", "/v1/chat/completions", "req-val2"),
    );
    assert_eq!(
        openai_validation.body["error"]["code"],
        json!("invalid_request")
    );
    assert_eq!(openai_validation.body["error"]["param"], Value::Null);

    let internal = renderer.render_internal_error(
        &std::io::Error::other("secret internals"),
        &ErrorRenderContext::new("GET", "/x", "req-int"),
    );
    assert_eq!(internal.status, 500);
    assert_eq!(
        internal.body["error"]["message"],
        json!("Internal server error while handling the request.")
    );
    assert_eq!(internal.body["error"]["code"], json!("internal_error"));
    assert!(!internal.body_string().contains("secret internals"));

    let abort = renderer.render_internal_error(
        &opencode_api::errors::AbortError,
        &ErrorRenderContext::new("GET", "/x", "req-abort"),
    );
    assert_eq!(abort.status, 499);
    assert_eq!(abort.body["error"]["code"], json!("timeout_error"));
    assert_eq!(
        abort.body["error"]["message"],
        json!("Request was aborted.")
    );

    // An ApiError passed as a generic error passes through unchanged.
    let api = ApiError::bad_request("Already structured.");
    let passed =
        renderer.render_internal_error(&api, &ErrorRenderContext::new("GET", "/x", "req-api"));
    assert_eq!(passed.status, 400);
    assert_eq!(
        passed.body["error"]["message"],
        json!("Already structured.")
    );
}

#[test]
fn metrics_close_fallback_counts_once_and_uses_499_before_headers() {
    let metrics = Metrics::new(true);
    let recorder = HttpMetricsRecorder::new(&metrics);
    assert!(!recorder.is_accounted());
    assert_eq!(close_fallback_status(false, 200), 499);
    assert_eq!(close_fallback_status(true, 200), 200);

    assert!(recorder.record_close_fallback("POST", Some("/v1/chat/completions"), false, 200, 0.25));
    assert!(recorder.is_accounted());
    // A later onResponse must not double count.
    assert!(!recorder.record("POST", "/v1/chat/completions", 200, 0.25));
    let labels = [
        ("method", "POST"),
        ("route", "/v1/chat/completions"),
        ("status", "499"),
    ];
    assert_eq!(metrics.http_requests.get(&labels), 1.0);
    assert_eq!(metrics.http_duration.count(&labels), 1);
    assert!((metrics.http_duration.sum(&labels) - 0.25).abs() < 1e-9);
    assert_eq!(
        metrics.http_requests.get(&[
            ("method", "POST"),
            ("route", "/v1/chat/completions"),
            ("status", "200"),
        ]),
        0.0
    );

    let second = HttpMetricsRecorder::new(&metrics);
    assert!(second.record_close_fallback("GET", Some("/health"), true, 200, 0.5));
    assert_eq!(
        metrics
            .http_requests
            .get(&[("method", "GET"), ("route", "/health"), ("status", "200"),]),
        1.0
    );
    let unmatched = HttpMetricsRecorder::new(&metrics);
    assert!(unmatched.record_unmatched("GET", 400, 0.1));
    assert_eq!(UNMATCHED_ROUTE, "unmatched");
    assert_eq!(
        metrics
            .http_requests
            .get(&[("method", "GET"), ("route", "unmatched"), ("status", "400"),]),
        1.0
    );
    assert_eq!(
        metrics.http_duration.count(&[
            ("method", "GET"),
            ("route", "unmatched"),
            ("status", "400"),
        ]),
        1
    );
    // A socket that dies before the router dispatched a request uses the same
    // sentinel pair, never `499`, even when a head was already reported sent.
    for route in [None, Some("")] {
        let unrouted = HttpMetricsRecorder::new(&metrics);
        assert!(unrouted.record_close_fallback("GET", route, true, 200, 0.2));
        assert!(unrouted.is_accounted());
        assert!(!unrouted.record("GET", "/health", 200, 0.2));
    }
    assert_eq!(
        metrics.http_requests.get(&[
            ("method", "GET"),
            ("route", UNMATCHED_ROUTE),
            ("status", "400"),
        ]),
        3.0
    );
    assert_eq!(
        metrics.http_requests.get(&[
            ("method", "GET"),
            ("route", UNMATCHED_ROUTE),
            ("status", "499"),
        ]),
        0.0
    );
}

#[test]
fn http_metrics_fold_unknown_methods_into_other() {
    let metrics = Metrics::new(true);
    let recorder = HttpMetricsRecorder::new(&metrics);
    assert!(recorder.record("FOO", "/health", 200, 0.1));
    let second = HttpMetricsRecorder::new(&metrics);
    assert!(second.record("BAR", "/health", 200, 0.1));
    assert_eq!(
        metrics
            .http_requests
            .get(&[("method", "other"), ("route", "/health"), ("status", "200"),]),
        2.0
    );
    let rendered = metrics.render();
    assert!(!rendered.contains("method=\"FOO\""));
    assert!(!rendered.contains("method=\"BAR\""));
    assert!(rendered.contains("method=\"other\""));
}

// ---------------------------------------------------------------- shutdown ---

#[derive(Clone)]
enum CloseBehavior {
    Ok,
    Never,
    Err(String),
    Delay(u64),
}

struct StubServer {
    behavior: CloseBehavior,
    order: Arc<Mutex<Vec<String>>>,
    force_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl ShutdownServer for StubServer {
    async fn close(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("close".to_string());
        match &self.behavior {
            CloseBehavior::Ok => Ok(()),
            CloseBehavior::Never => {
                std::future::pending::<()>().await;
                unreachable!()
            }
            CloseBehavior::Err(message) => Err(message.clone()),
            CloseBehavior::Delay(ms) => {
                tokio::time::sleep(Duration::from_millis(*ms)).await;
                Ok(())
            }
        }
    }

    fn close_all_connections(&self) {
        self.order.lock().unwrap().push("force_close".to_string());
        self.force_calls.fetch_add(1, Ordering::SeqCst);
    }
}

struct StubEvents {
    order: Arc<Mutex<Vec<String>>>,
    result: Result<(), String>,
}

#[async_trait]
impl ShutdownEvents for StubEvents {
    async fn stop(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("events".to_string());
        self.result.clone()
    }
}

struct StubSessions {
    order: Arc<Mutex<Vec<String>>>,
    result: Result<(), String>,
}

#[async_trait]
impl ShutdownSessions for StubSessions {
    async fn stop(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("sessions".to_string());
        self.result.clone()
    }
}

struct StubUpstream {
    order: Arc<Mutex<Vec<String>>>,
    shutdown_result: Result<(), String>,
}

#[async_trait]
impl ShutdownUpstream for StubUpstream {
    async fn stop(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("upstream_stop".to_string());
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), String> {
        self.order
            .lock()
            .unwrap()
            .push("upstream_shutdown".to_string());
        self.shutdown_result.clone()
    }
}

struct StopOnlyUpstream {
    order: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl ShutdownUpstream for StopOnlyUpstream {
    async fn stop(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("upstream_stop".to_string());
        Ok(())
    }
}

struct StubDrain {
    order: Arc<Mutex<Vec<String>>>,
    result: Result<(), String>,
}

impl ShutdownDrain for StubDrain {
    fn start(&self) -> Result<(), String> {
        self.order.lock().unwrap().push("drain_start".to_string());
        self.result.clone()
    }
}

struct ShutdownFixture {
    deps: ShutdownDeps,
    order: Arc<Mutex<Vec<String>>>,
    force_calls: Arc<AtomicUsize>,
    lines: Arc<Mutex<Vec<String>>>,
}

fn shutdown_fixture(
    _behavior: CloseBehavior,
    drain_result: Result<(), String>,
    events_result: Result<(), String>,
    sessions_result: Result<(), String>,
    upstream_result: Result<(), String>,
) -> ShutdownFixture {
    let config = base_config();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock().unwrap().push(line.to_string());
    });
    let order = Arc::new(Mutex::new(Vec::new()));
    let force_calls = Arc::new(AtomicUsize::new(0));
    let deps = ShutdownDeps::new(
        logger,
        Arc::new(StubEvents {
            order: Arc::clone(&order),
            result: events_result,
        }),
        Arc::new(StubSessions {
            order: Arc::clone(&order),
            result: sessions_result,
        }),
        Arc::new(StubUpstream {
            order: Arc::clone(&order),
            shutdown_result: upstream_result,
        }),
    )
    .with_drain(Arc::new(StubDrain {
        order: Arc::clone(&order),
        result: drain_result,
    }));
    ShutdownFixture {
        deps,
        order,
        force_calls,
        lines,
    }
}

fn log_values(lines: &Arc<Mutex<Vec<String>>>) -> Vec<Value> {
    lines
        .lock()
        .unwrap()
        .iter()
        .map(|line| serde_json::from_str(line).expect("JSON log line"))
        .collect()
}

fn messages(lines: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    log_values(lines)
        .iter()
        .map(|entry| entry["msg"].as_str().unwrap_or("").to_string())
        .collect()
}

#[tokio::test]
async fn shutdown_gracefully_waits_for_close_then_runs_hooks_in_order() {
    let fixture = shutdown_fixture(CloseBehavior::Delay(15), Ok(()), Ok(()), Ok(()), Ok(()));
    let server = StubServer {
        behavior: CloseBehavior::Delay(15),
        order: Arc::clone(&fixture.order),
        force_calls: Arc::clone(&fixture.force_calls),
    };
    tokio::time::timeout(
        Duration::from_secs(1),
        shutdown(&fixture.deps, &server, 1_000),
    )
    .await
    .expect("shutdown resolves");
    assert_eq!(
        *fixture.order.lock().unwrap(),
        vec![
            "drain_start",
            "close",
            "events",
            "sessions",
            "upstream_shutdown"
        ]
    );
    assert_eq!(fixture.force_calls.load(Ordering::SeqCst), 0);
    let messages = messages(&fixture.lines);
    assert_eq!(messages.first().map(String::as_str), Some("shutting down"));
    assert_eq!(
        messages.last().map(String::as_str),
        Some("shutdown complete")
    );
    let values = log_values(&fixture.lines);
    assert_eq!(values[0]["drainMs"], json!(1_000));
    assert!(values[0].get("elapsedMs").is_none());
    let last = values.last().unwrap();
    assert!(last["elapsedMs"].as_i64().is_some());
    assert!(!messages
        .iter()
        .any(|message| message.contains("force-closing")));
    assert!(!messages
        .iter()
        .any(|message| message.contains("shutdown hook failed")));
    assert!(!fixture
        .order
        .lock()
        .unwrap()
        .contains(&"upstream_stop".to_string()));
}

#[tokio::test]
async fn shutdown_deadline_force_closes_remaining_connections_and_runs_hooks() {
    let fixture = shutdown_fixture(CloseBehavior::Never, Ok(()), Ok(()), Ok(()), Ok(()));
    let server = StubServer {
        behavior: CloseBehavior::Never,
        order: Arc::clone(&fixture.order),
        force_calls: Arc::clone(&fixture.force_calls),
    };
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(1), shutdown(&fixture.deps, &server, 30))
        .await
        .expect("shutdown bounded by the drain deadline");
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(fixture.force_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *fixture.order.lock().unwrap(),
        vec![
            "drain_start",
            "close",
            "force_close",
            "events",
            "sessions",
            "upstream_shutdown"
        ]
    );
    let values = log_values(&fixture.lines);
    let warning = values
        .iter()
        .find(|entry| entry["msg"] == "drain deadline reached; force-closing remaining connections")
        .expect("deadline warning");
    assert_eq!(warning["drainMs"], json!(30));
    assert_eq!(
        messages(&fixture.lines).last().map(String::as_str),
        Some("shutdown complete")
    );
}

#[tokio::test]
async fn shutdown_zero_drain_forces_close_immediately() {
    let fixture = shutdown_fixture(CloseBehavior::Never, Ok(()), Ok(()), Ok(()), Ok(()));
    let server = StubServer {
        behavior: CloseBehavior::Never,
        order: Arc::clone(&fixture.order),
        force_calls: Arc::clone(&fixture.force_calls),
    };
    let started = std::time::Instant::now();
    tokio::time::timeout(
        Duration::from_millis(500),
        shutdown(&fixture.deps, &server, 0),
    )
    .await
    .expect("zero drain returns immediately");
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(fixture.force_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *fixture.order.lock().unwrap(),
        vec![
            "drain_start",
            "close",
            "force_close",
            "events",
            "sessions",
            "upstream_shutdown"
        ]
    );
    let values = log_values(&fixture.lines);
    let warning = values
        .iter()
        .find(|entry| entry["msg"] == "drain deadline reached; force-closing remaining connections")
        .expect("deadline warning");
    assert_eq!(warning["drainMs"], json!(0));
}

#[tokio::test]
async fn shutdown_logs_failures_and_still_runs_every_hook() {
    let fixture = shutdown_fixture(
        CloseBehavior::Err("close failed".to_string()),
        Err("drain failed".to_string()),
        Err("events failed".to_string()),
        Err("sessions failed".to_string()),
        Err("upstream failed".to_string()),
    );
    let server = StubServer {
        behavior: CloseBehavior::Err("close failed".to_string()),
        order: Arc::clone(&fixture.order),
        force_calls: Arc::clone(&fixture.force_calls),
    };
    shutdown(&fixture.deps, &server, 100).await;
    assert_eq!(
        *fixture.order.lock().unwrap(),
        vec![
            "drain_start",
            "close",
            "events",
            "sessions",
            "upstream_shutdown"
        ]
    );
    let values = log_values(&fixture.lines);
    let by_message = |message: &str| -> Vec<&Value> {
        values
            .iter()
            .filter(|entry| entry["msg"] == message)
            .collect()
    };
    let drain_failures = by_message("starting drain mode failed");
    assert_eq!(drain_failures.len(), 1);
    assert_eq!(drain_failures[0]["err"]["message"], json!("drain failed"));
    let close_failures = by_message("closing the HTTP server failed");
    assert_eq!(close_failures.len(), 1);
    assert_eq!(close_failures[0]["err"]["message"], json!("close failed"));
    let hook_failures = by_message("shutdown hook failed");
    assert_eq!(hook_failures.len(), 3);
    let hooks: Vec<&str> = hook_failures
        .iter()
        .map(|entry| entry["hook"].as_str().unwrap())
        .collect();
    assert_eq!(hooks, vec!["events", "sessions", "upstream"]);
    let errors: Vec<&str> = hook_failures
        .iter()
        .map(|entry| entry["err"]["message"].as_str().unwrap())
        .collect();
    assert_eq!(
        errors,
        vec!["events failed", "sessions failed", "upstream failed"]
    );
    assert_eq!(
        messages(&fixture.lines).last().map(String::as_str),
        Some("shutdown complete")
    );
}

#[tokio::test]
async fn shutdown_is_idempotent_for_the_same_deps() {
    let fixture = shutdown_fixture(CloseBehavior::Delay(20), Ok(()), Ok(()), Ok(()), Ok(()));
    let server = StubServer {
        behavior: CloseBehavior::Delay(20),
        order: Arc::clone(&fixture.order),
        force_calls: Arc::clone(&fixture.force_calls),
    };
    let first = shutdown(&fixture.deps, &server, 1_000);
    let second = shutdown(&fixture.deps, &server, 1_000);
    tokio::join!(first, second);
    assert_eq!(
        *fixture.order.lock().unwrap(),
        vec![
            "drain_start",
            "close",
            "events",
            "sessions",
            "upstream_shutdown"
        ]
    );
    assert_eq!(
        messages(&fixture.lines)
            .iter()
            .filter(|message| message.as_str() == "shutting down")
            .count(),
        1
    );
    // A later call is a no-op too.
    shutdown(&fixture.deps, &server, 1_000).await;
    assert_eq!(fixture.order.lock().unwrap().len(), 5);
}

#[tokio::test]
async fn shutdown_upstream_defaults_to_stop_when_terminal_is_not_overridden() {
    let config = base_config();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock().unwrap().push(line.to_string());
    });
    let order = Arc::new(Mutex::new(Vec::new()));
    let force_calls = Arc::new(AtomicUsize::new(0));
    let deps = ShutdownDeps::new(
        logger,
        Arc::new(StubEvents {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StubSessions {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StopOnlyUpstream {
            order: Arc::clone(&order),
        }),
    );
    let server = StubServer {
        behavior: CloseBehavior::Ok,
        order: Arc::clone(&order),
        force_calls,
    };
    shutdown(&deps, &server, 100).await;
    assert_eq!(
        *order.lock().unwrap(),
        vec!["close", "events", "sessions", "upstream_stop"]
    );
    assert_eq!(DEFAULT_DRAIN_MS, 10_000);
}

// ------------------------------------------------- real loopback shutdown ---

#[derive(Clone, Copy)]
enum TestRoute {
    Quick,
    Sse,
}

struct TcpTestServer {
    addr: std::net::SocketAddr,
    stop: CancelToken,
    accept_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    connections: Arc<Mutex<Vec<CancelToken>>>,
    active: Arc<AtomicUsize>,
    done: Arc<Notify>,
    force_calls: Arc<AtomicUsize>,
}

impl TcpTestServer {
    async fn start(route: TestRoute) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let stop = CancelToken::new();
        let connections: Arc<Mutex<Vec<CancelToken>>> = Arc::new(Mutex::new(Vec::new()));
        let active = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(Notify::new());
        let accept_stop = stop.clone();
        let accept_connections = Arc::clone(&connections);
        let accept_active = Arc::clone(&active);
        let accept_done = Arc::clone(&done);
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_stop.cancelled() => break,
                    result = listener.accept() => {
                        let Ok((mut socket, _)) = result else { break; };
                        let token = CancelToken::new();
                        accept_connections.lock().unwrap().push(token.clone());
                        accept_active.fetch_add(1, Ordering::SeqCst);
                        let task_token = token.clone();
                        let task_active = Arc::clone(&accept_active);
                        let task_done = Arc::clone(&accept_done);
                        tokio::spawn(async move {
                            let _ = read_until_headers(&mut socket).await;
                            match route {
                                TestRoute::Quick => {
                                    tokio::select! {
                                        _ = task_token.cancelled() => {}
                                        _ = tokio::time::sleep(Duration::from_millis(40)) => {
                                            let _ = socket.write_all(
                                                b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                                            ).await;
                                            let _ = socket.shutdown().await;
                                        }
                                    }
                                }
                                TestRoute::Sse => {
                                    let (transport, mut body) = ChannelSseTransport::new(
                                        ChannelSseTransportOptions::default(),
                                    );
                                    let writer = SseWriter::new(
                                        transport.clone(),
                                        SseWriterOptions {
                                            heartbeat_ms: Some(20),
                                            drain_timeout_ms: Some(100),
                                            ..SseWriterOptions::default()
                                        },
                                    );
                                    assert!(writer.head());
                                    assert!(writer.frame("first", Some("message")));
                                    if let Some(head) = transport.head() {
                                        let mut raw = format!("HTTP/1.1 {} OK\r\n", head.status);
                                        for (name, value) in head.headers.iter() {
                                            if name == axum::http::header::CONNECTION {
                                                continue;
                                            }
                                            raw.push_str(&format!(
                                                "{}: {}\r\n",
                                                name.as_str(),
                                                value.to_str().unwrap_or("")
                                            ));
                                        }
                                        raw.push_str("connection: close\r\n\r\n");
                                        let _ = socket.write_all(raw.as_bytes()).await;
                                    }
                                    loop {
                                        tokio::select! {
                                            _ = task_token.cancelled() => {
                                                writer.close();
                                                break;
                                            }
                                            item = body.next() => {
                                                match item {
                                                    Some(Ok(bytes)) => {
                                                        if socket.write_all(&bytes).await.is_err() {
                                                            writer.close();
                                                            break;
                                                        }
                                                    }
                                                    _ => {
                                                        writer.close();
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    let _ = socket.shutdown().await;
                                }
                            }
                            task_active.fetch_sub(1, Ordering::SeqCst);
                            task_done.notify_waiters();
                        });
                    }
                }
            }
        });
        Self {
            addr,
            stop,
            accept_task: Mutex::new(Some(accept_task)),
            connections,
            active,
            done,
            force_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn close(&self) -> Result<(), String> {
        self.stop.cancel();
        let handle = self.accept_task.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.active.load(Ordering::SeqCst) == 0 {
                return Ok(());
            }
            notified.await;
        }
    }

    fn force(&self) {
        self.force_calls.fetch_add(1, Ordering::SeqCst);
        for token in self.connections.lock().unwrap().iter() {
            token.cancel();
        }
    }
}

#[async_trait]
impl ShutdownServer for TcpTestServer {
    async fn close(&self) -> Result<(), String> {
        TcpTestServer::close(self).await
    }

    fn close_all_connections(&self) {
        TcpTestServer::force(self);
    }
}

#[tokio::test]
async fn shutdown_gracefully_drains_inflight_http_before_stopping_upstream() {
    let server = TcpTestServer::start(TestRoute::Quick).await;
    let config = base_config();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock().unwrap().push(line.to_string());
    });
    let order = Arc::new(Mutex::new(Vec::new()));
    let deps = ShutdownDeps::new(
        logger,
        Arc::new(StubEvents {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StubSessions {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StubUpstream {
            order: Arc::clone(&order),
            shutdown_result: Ok(()),
        }),
    );
    let mut client = TcpStream::connect(server.addr).await.expect("connect");
    client
        .write_all(b"GET /quick HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request");
    tokio::time::sleep(Duration::from_millis(10)).await;
    shutdown(&deps, &server, 1_000).await;
    assert_eq!(server.force_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        *order.lock().unwrap(),
        vec!["events", "sessions", "upstream_shutdown"]
    );
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut response))
        .await
        .expect("response read")
        .expect("response");
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 200"));
    assert!(String::from_utf8_lossy(&response).ends_with("ok"));
    assert!(!messages(&lines)
        .iter()
        .any(|message| message.contains("force-closing")));
}

#[tokio::test]
async fn shutdown_deadline_force_closes_an_inflight_sse_stream_and_stops_timers() {
    let server = TcpTestServer::start(TestRoute::Sse).await;
    let config = base_config();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock().unwrap().push(line.to_string());
    });
    let order = Arc::new(Mutex::new(Vec::new()));
    let deps = ShutdownDeps::new(
        logger,
        Arc::new(StubEvents {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StubSessions {
            order: Arc::clone(&order),
            result: Ok(()),
        }),
        Arc::new(StubUpstream {
            order: Arc::clone(&order),
            shutdown_result: Ok(()),
        }),
    );
    let mut client = TcpStream::connect(server.addr).await.expect("connect");
    client
        .write_all(b"GET /sse HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .expect("request");
    // Read the head and the first SSE frame, then leave the stream open.
    let mut seen = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut byte))
            .await
            .expect("SSE read timeout")
            .expect("SSE read");
        assert_eq!(read, 1, "connection closed before the first frame");
        seen.push(byte[0]);
        if seen.windows(4).any(|window| window == b"\r\n\r\n")
            && String::from_utf8_lossy(&seen).contains("data: first\n\n")
        {
            break;
        }
    }
    let text = String::from_utf8_lossy(&seen).to_string();
    assert!(text.contains("HTTP/1.1 200"));
    assert!(text.contains("content-type: text/event-stream; charset=utf-8"));
    assert!(text.contains("data: first\n\n"));

    let started = std::time::Instant::now();
    shutdown(&deps, &server, 40).await;
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(server.force_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *order.lock().unwrap(),
        vec!["events", "sessions", "upstream_shutdown"]
    );
    // Force close tears the SSE socket down; the client cannot keep reading.
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut rest))
        .await
        .expect("forced SSE socket close");
    let messages = messages(&lines);
    assert!(messages
        .iter()
        .any(|message| message.contains("force-closing")));
    assert_eq!(
        messages.last().map(String::as_str),
        Some("shutdown complete")
    );
    let log_count = lines.lock().unwrap().len();
    // The heartbeat interval and drain deadline timer do not keep logging after
    // shutdown resolves.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(lines.lock().unwrap().len(), log_count);
}
