//! Upstream event hub behaviour.
//!
//! Ports the oracle coverage from `test/events.test.ts`,
//! `test/events-watchdog-6.test.ts`, the event-stream regressions in
//! `test/upstream-proposals.test.ts` (U2/U5), `test/upstream-catalogue-regressions.test.ts`
//! (U3) and the `EventHub` parts of `test/upstream-invariants.test.ts`.
//!
//! Every test drives a real loopback raw-TCP upstream through a real
//! `OpencodeClient`; no live OpenCode server or external network is involved.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use url::Url;

use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::upstream::client::{OpencodeClient, OpencodeClientOptions};
use opencode_api::upstream::events::{
    EventEnvelope, EventFrameDropCounts, EventHub, EventHubHook, EventHubOptions,
    EventSubscription, MAX_FRAME_BUFFER_BYTES,
};
use opencode_api::upstream::process::{
    basic_auth_header, EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
};
use opencode_api::CancelToken;

// ------------------------------------------------------------- fake upstream ---

struct FixedUpstream {
    url: Url,
    password: Option<String>,
}

#[async_trait]
impl UpstreamControl for FixedUpstream {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        Ok(UpstreamEndpoint {
            url: self.url.clone(),
            password: self.password.clone(),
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

type HandlerFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type Handler = Arc<dyn Fn(TcpStream, usize) -> HandlerFuture + Send + Sync>;

#[derive(Default)]
struct ServerState {
    connections: AtomicUsize,
    closed: AtomicUsize,
    live: AtomicUsize,
    max_live: AtomicUsize,
    requests: Mutex<Vec<String>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

struct EventServer {
    url: String,
    state: Arc<ServerState>,
    accept: JoinHandle<()>,
}

impl Drop for EventServer {
    fn drop(&mut self) {
        self.accept.abort();
        let mut tasks = self
            .state
            .tasks
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for task in tasks.drain(..) {
            task.abort();
        }
    }
}

impl EventServer {
    async fn start<F, Fut>(handler: F) -> Self
    where
        F: Fn(TcpStream, usize) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake event upstream");
        let address = listener.local_addr().expect("fake event upstream address");
        let state = Arc::new(ServerState::default());
        let handler: Handler =
            Arc::new(move |socket, connection| Box::pin(handler(socket, connection)));
        let accept_state = state.clone();
        let accept = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let connection = accept_state.connections.fetch_add(1, Ordering::SeqCst) + 1;
                let live = accept_state.live.fetch_add(1, Ordering::SeqCst) + 1;
                accept_state.max_live.fetch_max(live, Ordering::SeqCst);
                let state = accept_state.clone();
                let handler = handler.clone();
                let task = tokio::spawn(async move {
                    let head = read_request_head(&mut socket).await;
                    state
                        .requests
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .push(head);
                    handler(socket, connection).await;
                    state.live.fetch_sub(1, Ordering::SeqCst);
                    state.closed.fetch_add(1, Ordering::SeqCst);
                });
                accept_state
                    .tasks
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(task);
            }
        });
        Self {
            url: format!("http://{address}"),
            state,
            accept,
        }
    }

    fn connections(&self) -> usize {
        self.state.connections.load(Ordering::SeqCst)
    }

    fn closed(&self) -> usize {
        self.state.closed.load(Ordering::SeqCst)
    }

    fn max_live(&self) -> usize {
        self.state.max_live.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<String> {
        self.state
            .requests
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}

async fn read_request_head(socket: &mut TcpStream) -> String {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    loop {
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                buffer.extend_from_slice(&chunk[..read]);
                if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
        }
    }
    String::from_utf8_lossy(&buffer).into_owned()
}

async fn write_response_head(
    socket: &mut TcpStream,
    status: u16,
    headers: &[(&str, &str)],
) -> bool {
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let mut head = format!("HTTP/1.1 {status} {reason}\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await.is_ok()
}

async fn write_sse_head(socket: &mut TcpStream) -> bool {
    write_response_head(socket, 200, &[("content-type", "text/event-stream")]).await
}

async fn write_str(socket: &mut TcpStream, text: &str) -> bool {
    socket.write_all(text.as_bytes()).await.is_ok()
}

async fn hold_until_closed(socket: &mut TcpStream) {
    let mut buffer = [0u8; 64];
    loop {
        match socket.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

fn frame(event: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&event).expect("serialise event")
    )
}

fn connected_frame() -> String {
    frame(json!({ "id": "e0", "type": "server.connected", "data": {} }))
}

fn delta_frame(id: &str, session_id: &str, delta: &str) -> String {
    frame(json!({
        "id": id,
        "type": "session.text.delta",
        "data": { "sessionID": session_id, "delta": delta },
    }))
}

// ------------------------------------------------------------------ fixture ---

#[derive(Clone, Default)]
struct FixtureOptions {
    idle_timeout_ms: Option<u64>,
    queue_max_events: Option<u64>,
    password: Option<String>,
    before_connected_commit: Option<EventHubHook>,
    after_connected_commit: Option<EventHubHook>,
    after_ensure_start: Option<EventHubHook>,
}

/// Deterministic thread gate for the concurrency regressions below.
struct Gate {
    state: Mutex<bool>,
    condvar: Condvar,
}

impl Gate {
    fn new() -> Self {
        Self {
            state: Mutex::new(false),
            condvar: Condvar::new(),
        }
    }

    fn wait(&self) {
        let mut released = self.state.lock().unwrap_or_else(|error| error.into_inner());
        while !*released {
            released = self
                .condvar
                .wait(released)
                .unwrap_or_else(|error| error.into_inner());
        }
    }

    fn release(&self) {
        let mut released = self.state.lock().unwrap_or_else(|error| error.into_inner());
        *released = true;
        self.condvar.notify_all();
    }
}

/// A hook that records that it was reached and parks until the gate opens.
fn blocking_hook(entered: Arc<AtomicBool>, gate: Arc<Gate>) -> EventHubHook {
    Arc::new(move || {
        entered.store(true, Ordering::SeqCst);
        gate.wait();
    })
}

struct BuiltHub {
    hub: EventHub,
    metrics: Metrics,
    logs: Arc<Mutex<Vec<Value>>>,
    _dir: TempDir,
}

fn build_hub(url: &str, options: FixtureOptions) -> BuiltHub {
    let dir = tempfile::tempdir().expect("tempdir");
    let env: HashMap<String, String> = HashMap::new();
    let mut config: Config =
        load_config_from(&env, dir.path(), false, |_| {}).expect("load test configuration");
    config.log_level = LogLevel::Debug;
    config.log_pretty = false;
    config.data_dir = dir.path().to_path_buf();
    config.workdir = dir.path().join("workspace");
    config.session_persist = false;
    if let Some(queue_max_events) = options.queue_max_events {
        config.queue_max_events = queue_max_events;
    }
    let metrics = create_metrics(false);
    let logs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_logs = logs.clone();
    let logger = Logger::with_sink(&config, move |line| {
        if let Ok(value) = serde_json::from_str::<Value>(line) {
            sink_logs
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(value);
        }
    });
    let upstream = Arc::new(FixedUpstream {
        url: Url::parse(url).expect("valid upstream url"),
        password: options.password.clone(),
    });
    let client = OpencodeClient::with_options(
        config.clone(),
        upstream,
        metrics.clone(),
        logger.clone(),
        OpencodeClientOptions::default(),
    );
    let mut hub_options = EventHubOptions::default();
    if let Some(idle_timeout_ms) = options.idle_timeout_ms {
        hub_options.idle_timeout_ms = Some(idle_timeout_ms);
    }
    hub_options.before_connected_commit = options.before_connected_commit.clone();
    hub_options.after_connected_commit = options.after_connected_commit.clone();
    hub_options.after_ensure_start = options.after_ensure_start.clone();
    let hub = EventHub::with_options(client, config, metrics.clone(), logger, hub_options);
    BuiltHub {
        hub,
        metrics,
        logs,
        _dir: dir,
    }
}

struct Fixture {
    server: EventServer,
    hub: EventHub,
    metrics: Metrics,
    logs: Arc<Mutex<Vec<Value>>>,
    _dir: TempDir,
}

impl Fixture {
    async fn start<F, Fut>(handler: F, options: FixtureOptions) -> Self
    where
        F: Fn(TcpStream, usize) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let server = EventServer::start(handler).await;
        let built = build_hub(&server.url, options);
        Self {
            server,
            hub: built.hub,
            metrics: built.metrics,
            logs: built.logs,
            _dir: built._dir,
        }
    }

    fn dropped(&self, reason: &str) -> f64 {
        self.metrics.event_frames_dropped.get(&[("reason", reason)])
    }

    fn reconnects(&self, reason: &str) -> f64 {
        self.metrics
            .event_stream_reconnects
            .get(&[("reason", reason)])
    }

    fn gauge(&self) -> f64 {
        self.metrics.event_stream.get(&[])
    }

    fn log_messages(&self, msg: &str) -> Vec<Value> {
        self.logs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter(|entry| entry.get("msg").and_then(Value::as_str) == Some(msg))
            .cloned()
            .collect()
    }

    async fn close(self) {
        self.hub.stop().await;
    }
}

async fn wait_until(mut predicate: impl FnMut() -> bool, timeout_ms: u64) -> bool {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Poll while a test hook is deliberately blocking a Tokio worker thread.
///
/// `tokio::time::sleep` needs the runtime's timer driver, which may be owned by
/// the very worker parked in the hook; blocking the test future on the
/// `block_on` thread instead keeps the regression deterministic.
async fn wait_until_worker_blocked(mut predicate: impl FnMut() -> bool, timeout_ms: u64) -> bool {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if predicate() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn request_header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.split("\r\n").skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        if key.eq_ignore_ascii_case(name) {
            Some(value.trim())
        } else {
            None
        }
    })
}

async fn recv_within(
    subscription: &mut EventSubscription,
    timeout_ms: u64,
) -> Option<EventEnvelope> {
    tokio::time::timeout(Duration::from_millis(timeout_ms), subscription.recv())
        .await
        .ok()
        .flatten()
}

// ---------------------------------------------------------------- behaviour ---

#[tokio::test]
async fn dispatches_events_to_the_listener_registered_for_the_session() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = String::new();
            payload.push_str(&connected_frame());
            payload.push_str(": heartbeat\n\n");
            payload.push_str(&delta_frame("e1", "ses_1", "a"));
            payload.push_str(&delta_frame("e2", "ses_2", "b"));
            payload.push_str(&delta_frame("e3", "ses_1", "c"));
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let received: Arc<Mutex<Vec<EventEnvelope>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event);
    });
    fixture.hub.start();

    assert!(
        wait_until(|| received.lock().unwrap().len() >= 2, 2_000).await,
        "expected two session events"
    );
    let events = received.lock().unwrap().clone();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, "session.text.delta");
    assert_eq!(events[0].id.as_deref(), Some("e1"));
    assert_eq!(events[0].data["delta"], json!("a"));
    assert_eq!(events[1].id.as_deref(), Some("e3"));
    assert_eq!(events[1].data["delta"], json!("c"));
    // The frame for ses_2 was dropped for lack of a subscriber; the heartbeat
    // comment was not a frame at all.
    assert!(
        wait_until(
            || fixture.hub.snapshot().dropped_frames.no_subscriber == 1,
            1_000
        )
        .await,
        "expected one no_subscriber drop"
    );
    assert_eq!(fixture.hub.snapshot().dropped_frames.malformed, 0);
    fixture.close().await;
}

#[tokio::test]
async fn reports_connectivity_after_server_connected_and_logs_connected_url() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(fixture.hub.connected());
    assert!(fixture.hub.started());
    assert_eq!(fixture.gauge(), 1.0);
    assert_eq!(fixture.hub.snapshot().frame_count, 1);

    let connected_logs = fixture.log_messages("event stream connected");
    assert_eq!(connected_logs.len(), 1);
    assert_eq!(connected_logs[0]["url"], json!(fixture.server.url));
    assert_eq!(connected_logs[0]["level"], json!(20));
    assert_eq!(connected_logs[0]["msg"], json!("event stream connected"));
    fixture.close().await;
}

#[tokio::test]
async fn requests_the_single_global_event_stream_with_auth_and_sse_headers() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            password: Some("secret-pass".to_string()),
            ..FixtureOptions::default()
        },
    )
    .await;

    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    let requests = fixture.server.requests();
    assert_eq!(requests.len(), 1, "one global upstream subscription");
    let head = &requests[0];
    assert!(
        head.starts_with("GET /api/event HTTP/1.1\r\n"),
        "unexpected request line: {head}"
    );
    assert_eq!(request_header(head, "accept"), Some("text/event-stream"));
    assert_eq!(request_header(head, "cache-control"), Some("no-cache"));
    let expected = basic_auth_header(Some("secret-pass")).expect("basic auth header");
    assert_eq!(
        request_header(head, "authorization"),
        Some(expected.as_str())
    );
    assert_eq!(fixture.server.connections(), 1);
    fixture.close().await;
}

#[tokio::test]
async fn stops_delivering_to_an_unsubscribed_listener_and_cleans_up() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if !write_str(&mut socket, &delta_frame("e1", "ses_1", "x")).await {
                    return;
                }
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let count = Arc::new(AtomicUsize::new(0));
    let counter = count.clone();
    let guard = fixture.hub.subscribe("ses_1", move |_event| {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    fixture.hub.start();
    assert!(wait_until(|| count.load(Ordering::SeqCst) > 0, 2_000).await);
    drop(guard);
    // Let any frame already being dispatched finish before measuring.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let seen = count.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(count.load(Ordering::SeqCst), seen);
    assert!(
        wait_until(
            || fixture.hub.snapshot().dropped_frames.no_subscriber >= 1,
            1_000
        )
        .await,
        "frames for an unsubscribed session must be counted as no_subscriber"
    );
    fixture.close().await;
}

#[tokio::test]
async fn ignores_malformed_frames_and_comments_without_failing_the_stream() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = String::new();
            payload.push_str("data: {not json}\n\n");
            payload.push_str(": comment only\n\n");
            payload.push_str("data: \n\n");
            payload.push_str(&delta_frame("e1", "ses_1", "ok"));
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let received: Arc<Mutex<Vec<EventEnvelope>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event);
    });
    fixture.hub.start();

    assert!(
        wait_until(|| received.lock().unwrap().len() == 1, 2_000).await,
        "expected the valid frame after malformed frames"
    );
    assert_eq!(received.lock().unwrap()[0].kind, "session.text.delta");
    assert!(
        wait_until(|| fixture.dropped("malformed") >= 2.0, 1_000).await,
        "both malformed data frames must be counted"
    );
    assert_eq!(fixture.dropped("malformed"), 2.0);
    assert_eq!(fixture.server.connections(), 1);
    assert_eq!(fixture.server.closed(), 0);
    let malformed_logs = fixture.log_messages("ignoring malformed event frame");
    assert_eq!(malformed_logs.len(), 2);
    assert_eq!(malformed_logs[0]["frame"], json!("data: {not json}"));
    assert_eq!(malformed_logs[1]["frame"], json!("data: "));
    fixture.close().await;
}

#[tokio::test]
async fn drops_a_non_object_json_frame_without_tearing_down_the_stream() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let payload = format!(
                "{}{}{}",
                connected_frame(),
                "data: null\n\n",
                delta_frame("e1", "ses_1", "ok")
            );
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    fixture.hub.start();

    assert!(
        wait_until(|| deltas.lock().unwrap().len() == 1, 2_000).await,
        "valid frame sharing the chunk with `data: null` must still be delivered"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(deltas.lock().unwrap().clone(), vec![json!("ok")]);
    assert_eq!(fixture.dropped("malformed"), 1.0);
    assert_eq!(fixture.server.connections(), 1);
    assert_eq!(fixture.server.closed(), 0);
    assert!(fixture.hub.connected());
    assert_eq!(fixture.reconnects("idle"), 0.0);
    fixture.close().await;
}

#[tokio::test]
async fn labels_a_failed_read_as_ended_instead_of_idle() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            if connection == 1 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                return;
            }
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(|| fixture.reconnects("ended") >= 1.0, 3_000).await,
        "a transport failure must be counted as ended"
    );
    assert_eq!(fixture.reconnects("idle"), 0.0);
    fixture.close().await;
}

#[tokio::test]
async fn counts_a_rejected_connection_under_reason_rejected_and_cancels_its_body() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_response_head(&mut socket, 401, &[("content-type", "application/json")]).await
            {
                return;
            }
            // An unterminated body that the hub must cancel instead of leaking.
            if write_str(&mut socket, "{\"message\":\"unauthorized\"}").await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    fixture.hub.start();
    assert!(
        wait_until(|| fixture.reconnects("rejected") >= 1.0, 3_000).await,
        "a rejected connection must be counted as rejected"
    );
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);
    assert!(
        wait_until(|| fixture.server.closed() >= 1, 2_000).await,
        "the unread rejection body must be cancelled"
    );
    let ended_logs = fixture.log_messages("event stream ended");
    assert!(!ended_logs.is_empty());
    fixture.close().await;
}

#[tokio::test]
async fn releases_every_concurrent_ensure_connected_waiter() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let started = Instant::now();
    let (a, b, c) = tokio::join!(
        fixture.hub.ensure_connected(Duration::from_secs(3)),
        fixture.hub.ensure_connected(Duration::from_secs(3)),
        fixture.hub.ensure_connected(Duration::from_secs(3)),
    );
    assert_eq!((a, b, c), (true, true, true));
    assert!(started.elapsed() < Duration::from_millis(1_500));
    fixture.close().await;
}

#[tokio::test]
async fn resolves_pending_ensure_connected_waiters_when_the_hub_stops() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    let hub = fixture.hub.clone();
    let pending = tokio::spawn(async move { hub.ensure_connected(Duration::from_secs(5)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    fixture.hub.stop().await;
    let result = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .expect("pending ensure_connected must resolve on stop")
        .expect("join ensure_connected task");
    assert!(!result);
    assert!(started.elapsed() < Duration::from_millis(1_000));
    fixture.close().await;
}

#[tokio::test]
async fn reconnects_after_the_stream_drops_and_notifies_subscribers() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = connected_frame();
            payload.push_str(&delta_frame("e1", "ses_1", &format!("conn{connection}")));
            if !write_str(&mut socket, &payload).await {
                return;
            }
            if connection == 1 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                return;
            }
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    let reconnects = Arc::new(AtomicUsize::new(0));
    let reconnect_counter = reconnects.clone();
    let _reconnect_guard = fixture.hub.on_reconnect(move || {
        reconnect_counter.fetch_add(1, Ordering::SeqCst);
    });
    let deltas: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].as_str().unwrap_or_default().to_string());
    });
    fixture.hub.start();

    assert!(
        wait_until(
            || {
                reconnects.load(Ordering::SeqCst) > 0
                    && deltas.lock().unwrap().iter().any(|delta| delta == "conn2")
            },
            8_000
        )
        .await,
        "expected reconnect and delivery from the second connection"
    );
    let received = deltas.lock().unwrap().clone();
    assert!(received.contains(&"conn1".to_string()));
    assert!(received.contains(&"conn2".to_string()));
    fixture.close().await;
}

#[tokio::test]
async fn stop_cancels_the_upstream_response_and_zeroes_the_gauge() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert_eq!(fixture.server.connections(), 1);
    assert_eq!(fixture.server.closed(), 0);
    assert_eq!(fixture.gauge(), 1.0);

    fixture.hub.stop().await;
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);
    assert!(
        wait_until(|| fixture.server.closed() == 1, 2_000).await,
        "the upstream response must be cancelled when the hub stops"
    );
    fixture.close().await;
}

#[tokio::test]
async fn reconnects_when_the_upstream_stops_sending_heartbeats() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            idle_timeout_ms: Some(150),
            ..FixtureOptions::default()
        },
    )
    .await;

    let observed_disconnect = Arc::new(AtomicBool::new(false));
    let hub = fixture.hub.clone();
    let flag = observed_disconnect.clone();
    let _reconnect_guard = fixture.hub.on_reconnect(move || {
        if !hub.connected() {
            flag.store(true, Ordering::SeqCst);
        }
    });

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(
            || fixture.server.connections() >= 2 && fixture.hub.connected(),
            3_000
        )
        .await,
        "the idle watchdog must reconnect the silent stream"
    );
    assert!(observed_disconnect.load(Ordering::SeqCst));
    assert!(
        wait_until(|| fixture.server.closed() >= 1, 2_000).await,
        "the abandoned connection must be cancelled"
    );
    assert!(fixture.reconnects("idle") >= 1.0);
    fixture.close().await;
}

#[tokio::test]
async fn does_not_carry_a_partial_frame_across_a_reconnect() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if connection == 1 {
                if !write_sse_head(&mut socket).await
                    || !write_str(&mut socket, &connected_frame()).await
                {
                    return;
                }
                if !write_str(
                    &mut socket,
                    "data: {\"id\":\"e1\",\"type\":\"session.text.delta\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"stale",
                )
                .await
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
                return;
            }
            let mut payload = connected_frame();
            payload.push_str(&delta_frame("e3", "ses_1", "intact"));
            if write_sse_head(&mut socket).await && write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let received: Arc<Mutex<Vec<EventEnvelope>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event);
    });
    fixture.hub.start();
    assert!(
        wait_until(|| !received.lock().unwrap().is_empty(), 8_000).await,
        "expected the intact frame from the second connection"
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    let events = received.lock().unwrap().clone();
    assert_eq!(
        events
            .iter()
            .map(|event| event.id.clone())
            .collect::<Vec<_>>(),
        vec![Some("e3".to_string())]
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event.data["delta"].clone())
            .collect::<Vec<_>>(),
        vec![json!("intact")]
    );
    fixture.close().await;
}

#[tokio::test]
async fn decodes_frames_split_at_every_byte_boundary() {
    // Mixed CRLF, lone-CR and LF terminators around multibyte UTF-8 and JSON:
    // every internal byte boundary is exercised, including inside a terminator
    // pair and inside a multi-byte code point.
    let payload = format!(
        "data: {}\r\n\r\ndata: {}\r\rdata: {}\n\n",
        serde_json::to_string(&json!({ "id": "e0", "type": "server.connected", "data": {} }))
            .unwrap(),
        serde_json::to_string(&json!({
            "id": "e1",
            "type": "session.text.delta",
            "data": { "sessionID": "ses_1", "delta": "héllo ✓" },
        }))
        .unwrap(),
        serde_json::to_string(&json!({
            "id": "e2",
            "type": "session.text.delta",
            "data": { "sessionID": "ses_1", "delta": "second" },
        }))
        .unwrap(),
    );
    let payload_bytes: Arc<Vec<u8>> = Arc::new(payload.as_bytes().to_vec());
    let splits: Arc<Vec<usize>> = Arc::new((0..=payload_bytes.len()).collect());
    let handler_splits = splits.clone();
    let handler_payload = payload_bytes.clone();
    let server = EventServer::start(move |mut socket, connection| {
        let splits = handler_splits.clone();
        let payload = handler_payload.clone();
        async move {
            let Some(&split) = splits.get(connection - 1) else {
                return;
            };
            if !write_sse_head(&mut socket).await {
                return;
            }
            if !socket.write_all(&payload[..split]).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            if !socket.write_all(&payload[split..]).await.is_ok() {
                return;
            }
            hold_until_closed(&mut socket).await;
        }
    })
    .await;

    for (index, &split) in splits.iter().enumerate() {
        let built = build_hub(
            &server.url,
            FixtureOptions {
                idle_timeout_ms: Some(1_000),
                ..FixtureOptions::default()
            },
        );
        let received: Arc<Mutex<Vec<EventEnvelope>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = received.clone();
        let _guard = built.hub.subscribe("ses_1", move |event| {
            sink.lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(event);
        });
        built.hub.start();
        assert!(
            built.hub.ensure_connected(Duration::from_secs(2)).await,
            "split at byte {split}: server.connected must be observed"
        );
        assert!(
            wait_until(|| received.lock().unwrap().len() == 2, 2_000).await,
            "split at byte {split}: expected both delta frames"
        );
        let events = received.lock().unwrap().clone();
        assert_eq!(
            events[0].kind, "session.text.delta",
            "split at byte {split}"
        );
        assert_eq!(
            events[0].data["delta"],
            json!("héllo ✓"),
            "split at byte {split}"
        );
        assert_eq!(
            events[1].data["delta"],
            json!("second"),
            "split at byte {split}"
        );
        assert_eq!(
            built.hub.snapshot().dropped_frames.malformed,
            0,
            "split at byte {split}: no frame may be dropped"
        );
        built.hub.stop().await;
        assert!(
            wait_until(|| server.closed() > index, 1_000).await,
            "split at byte {split}: connection must close after stop"
        );
    }
    assert_eq!(server.connections(), splits.len());
}

#[tokio::test]
async fn joins_multi_data_lines_and_falls_back_to_the_event_field() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = connected_frame();
            payload.push_str(
                "data: {\"id\":\"e1\",\ndata: \"type\":\"session.text.delta\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"multi\"}}\n\n",
            );
            payload.push_str(
                "event: session.text.delta\ndata: {\"id\":\"e2\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"evt\"}}\n\n",
            );
            payload.push_str(
                "event: custom\ndata: {\"id\":\"e3\",\"type\":\"session.text.delta\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"jsonwins\"}}\n\n",
            );
            payload.push_str(
                "data: {\"id\":\"e4\",\n: heartbeat inside a frame\ndata: \"type\":\"session.text.delta\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"comment\"}}\n\n",
            );
            // No type and no event field: ignored, not counted as a frame.
            payload.push_str(
                "data: {\"id\":\"e5\",\"data\":{\"sessionID\":\"ses_1\",\"delta\":\"notype\"}}\n\n",
            );
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    fixture.hub.start();
    assert!(
        wait_until(|| deltas.lock().unwrap().len() == 4, 2_000).await,
        "expected four routed frames"
    );
    assert_eq!(
        deltas.lock().unwrap().clone(),
        vec![
            json!("multi"),
            json!("evt"),
            json!("jsonwins"),
            json!("comment")
        ]
    );
    assert_eq!(fixture.hub.snapshot().frame_count, 5);
    fixture.close().await;
}

#[tokio::test]
async fn keeps_a_healthy_stream_connected_past_several_idle_periods() {
    let idle_timeout_ms = 300u64;
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                if !write_str(&mut socket, ": heartbeat\n\n").await {
                    return;
                }
            }
        },
        FixtureOptions {
            idle_timeout_ms: Some(idle_timeout_ms),
            ..FixtureOptions::default()
        },
    )
    .await;

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    tokio::time::sleep(Duration::from_millis(idle_timeout_ms * 3)).await;

    assert_eq!(fixture.server.connections(), 1);
    assert_eq!(fixture.server.closed(), 0);
    assert!(fixture.hub.connected());
    assert_eq!(fixture.gauge(), 1.0);
    assert_eq!(fixture.reconnects("idle"), 0.0);
    fixture.close().await;
}

#[tokio::test]
async fn drops_an_unterminated_frame_past_the_buffer_cap_and_stays_connected() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            let mut payload = ": heartbeat\n".repeat(120_000);
            payload.push('\n');
            payload.push_str(&delta_frame("e1", "ses_1", "ok"));
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    fixture.hub.start();
    assert!(
        wait_until(|| deltas.lock().unwrap().len() == 1, 5_000).await,
        "the frame after the oversized partial frame must be delivered"
    );
    assert_eq!(deltas.lock().unwrap().clone(), vec![json!("ok")]);
    assert!(fixture.dropped("malformed") >= 1.0);
    assert_eq!(fixture.server.connections(), 1);
    assert_eq!(fixture.server.closed(), 0);
    assert!(fixture.hub.connected());
    let oversized_logs = fixture.log_messages("dropping oversized event frame");
    assert!(!oversized_logs.is_empty());
    let bytes = oversized_logs[0]["bytes"].as_u64().expect("bytes field");
    assert!(bytes > MAX_FRAME_BUFFER_BYTES as u64);
    fixture.close().await;
}

#[tokio::test]
async fn keeps_one_event_loop_after_stop_followed_by_start() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            if connection == 1 {
                if write_str(&mut socket, &connected_frame()).await {
                    // End the body immediately: the loop parks in its backoff.
                }
                return;
            }
            let mut payload = connected_frame();
            payload.push_str(&delta_frame("e1", "ses_1", "once"));
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(|| fixture.server.closed() == 1, 2_000).await,
        "first connection must have ended"
    );
    fixture.hub.stop().await;
    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(wait_until(|| !deltas.lock().unwrap().is_empty(), 2_000).await);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(deltas.lock().unwrap().clone(), vec![json!("once")]);
    assert_eq!(fixture.server.max_live(), 1);
    assert_eq!(fixture.server.connections(), 2);
    fixture.close().await;
}

#[tokio::test]
async fn accepts_a_bom_prefixed_lone_cr_framed_stream() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let payload = format!(
                "\u{FEFF}data: {}\r\rdata: {}\r\r",
                serde_json::to_string(
                    &json!({ "id": "e0", "type": "server.connected", "data": {} })
                )
                .unwrap(),
                serde_json::to_string(&json!({
                    "id": "e1",
                    "type": "session.text.delta",
                    "data": { "sessionID": "ses_1", "delta": "cr" },
                }))
                .unwrap()
            );
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(wait_until(|| deltas.lock().unwrap().len() == 1, 2_000).await);
    assert_eq!(deltas.lock().unwrap().clone(), vec![json!("cr")]);
    assert!(fixture.hub.connected());
    fixture.close().await;
}

#[tokio::test]
async fn splits_frames_that_mix_crlf_and_lone_cr_terminators() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let payload = format!(
                "data: {}\r\n\r\ndata: {}\r\r",
                serde_json::to_string(
                    &json!({ "id": "e0", "type": "server.connected", "data": {} })
                )
                .unwrap(),
                serde_json::to_string(&json!({
                    "id": "e1",
                    "type": "session.text.delta",
                    "data": { "sessionID": "ses_1", "delta": "mixed" },
                }))
                .unwrap()
            );
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    let deltas: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = deltas.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event.data["delta"].clone());
    });
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(wait_until(|| deltas.lock().unwrap().len() == 1, 2_000).await);
    assert_eq!(deltas.lock().unwrap().clone(), vec![json!("mixed")]);
    fixture.close().await;
}

#[tokio::test]
async fn exposes_read_only_frame_reconnect_counters_and_timestamps() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = connected_frame();
            payload.push_str(&delta_frame(
                &format!("e{connection}_delta"),
                "ses_1",
                &format!("conn{connection}"),
            ));
            if !write_str(&mut socket, &payload).await {
                return;
            }
            if connection == 1 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                return;
            }
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    assert_eq!(fixture.hub.frame_count(), 0);
    assert_eq!(fixture.hub.reconnect_count(), 0);
    assert_eq!(fixture.hub.last_connected_at(), None);
    assert_eq!(fixture.hub.last_frame_at(), None);
    assert_eq!(fixture.hub.last_reconnect_at(), None);
    let initial = fixture.hub.snapshot();
    assert!(!initial.started);
    assert!(!initial.connected);
    assert_eq!(initial.reconnect_count, 0);
    assert_eq!(initial.frame_count, 0);
    assert_eq!(initial.last_connected_at, None);
    assert_eq!(initial.last_frame_at, None);
    assert_eq!(initial.last_reconnect_at, None);
    assert_eq!(initial.dropped_frames, EventFrameDropCounts::default());

    fixture.hub.start();
    assert!(
        wait_until(
            || fixture.hub.reconnect_count() >= 1
                && fixture.hub.frame_count() >= 4
                && fixture.hub.last_reconnect_at().is_some(),
            5_000
        )
        .await,
        "expected reconnect and frame diagnostics"
    );
    let last_connected_at = fixture
        .hub
        .last_connected_at()
        .expect("connected timestamp");
    let last_frame_at = fixture.hub.last_frame_at().expect("frame timestamp");
    let last_reconnect_at = fixture
        .hub
        .last_reconnect_at()
        .expect("reconnect timestamp");
    assert!(last_frame_at >= last_connected_at);
    assert!(fixture.hub.reconnect_count() >= 1);
    assert!(fixture.hub.frame_count() >= 4);

    let snapshot = fixture.hub.snapshot();
    assert!(snapshot.started);
    assert!(snapshot.connected);
    assert_eq!(snapshot.generation, fixture.hub.generation());
    assert_eq!(
        snapshot.reconnect_delay_ms,
        fixture.hub.reconnect_delay_ms()
    );
    assert_eq!(snapshot.reconnect_count, fixture.hub.reconnect_count());
    assert_eq!(snapshot.frame_count, fixture.hub.frame_count());
    assert_eq!(snapshot.last_connected_at, Some(last_connected_at));
    assert_eq!(snapshot.last_frame_at, Some(last_frame_at));
    assert_eq!(snapshot.last_reconnect_at, Some(last_reconnect_at));

    fixture.hub.stop().await;
    assert_eq!(fixture.hub.last_connected_at(), Some(last_connected_at));
    assert_eq!(fixture.hub.last_frame_at(), Some(last_frame_at));
    assert_eq!(fixture.hub.last_reconnect_at(), Some(last_reconnect_at));
    assert_eq!(fixture.hub.reconnect_count(), snapshot.reconnect_count);
    assert_eq!(fixture.hub.frame_count(), snapshot.frame_count);
    let after_stop = fixture.hub.snapshot();
    assert!(!after_stop.started);
    assert!(!after_stop.connected);
    assert_eq!(after_stop.last_frame_at, Some(last_frame_at));
    fixture.close().await;
}

#[tokio::test]
async fn counts_reconnects_and_dropped_frames_by_reason() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = connected_frame();
            if connection == 1 {
                payload.push_str(&delta_frame("e1", "ses_absent", "a"));
                payload.push_str(&frame(json!({
                    "id": "e2",
                    "type": "session.text.delta",
                    "data": { "delta": "b" },
                })));
                payload.push_str("data: {not json}\n\n");
                payload.push_str(&delta_frame("e3", "ses_1", "c"));
            }
            if write_str(&mut socket, &payload).await {
                // Then nothing: the idle watchdog must classify the reconnect.
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            idle_timeout_ms: Some(120),
            ..FixtureOptions::default()
        },
    )
    .await;

    let received: Arc<Mutex<Vec<EventEnvelope>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    let _guard = fixture.hub.subscribe("ses_1", move |event| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(event);
    });
    fixture.hub.start();
    assert!(wait_until(|| received.lock().unwrap().len() == 1, 3_000).await);

    assert!(
        wait_until(
            || fixture.dropped("no_subscriber") >= 1.0
                && fixture.dropped("no_session") >= 1.0
                && fixture.dropped("malformed") >= 1.0,
            1_000
        )
        .await,
        "every drop reason must be counted"
    );
    assert_eq!(fixture.dropped("no_subscriber"), 1.0);
    assert_eq!(fixture.dropped("no_session"), 1.0);
    assert_eq!(fixture.dropped("malformed"), 1.0);
    let snapshot = fixture.hub.snapshot();
    assert_eq!(snapshot.dropped_frames.no_subscriber, 1);
    assert_eq!(snapshot.dropped_frames.no_session, 1);
    assert_eq!(snapshot.dropped_frames.malformed, 1);

    assert!(
        wait_until(|| fixture.reconnects("idle") >= 1.0, 3_000).await,
        "the silent stream must reconnect with reason=idle"
    );
    fixture.close().await;
}

#[tokio::test]
async fn bounds_the_connect_phase_and_records_an_idle_reconnect() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            // Accept the connection and never write the response head.
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions {
            idle_timeout_ms: Some(100),
            ..FixtureOptions::default()
        },
    )
    .await;

    assert!(
        !fixture
            .hub
            .ensure_connected(Duration::from_millis(250))
            .await
    );
    assert!(
        wait_until(|| fixture.server.connections() >= 2, 3_000).await,
        "the hub must retry after the connect watchdog expires"
    );
    assert!(
        wait_until(|| fixture.reconnects("idle") >= 1.0, 2_000).await,
        "a connect-phase watchdog expiry is an idle reconnect"
    );
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);
    fixture.close().await;
}

#[tokio::test]
async fn grows_the_reconnect_interval_when_the_stream_keeps_flapping() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await {
                let payload = format!("{}{}", connected_frame(), delta_frame("e1", "ses_1", "x"));
                let _ = write_str(&mut socket, &payload).await;
            }
            // End the body immediately: a slow-consumer overflow looks like this.
        },
        FixtureOptions::default(),
    )
    .await;

    let reconnects = Arc::new(AtomicUsize::new(0));
    let counter = reconnects.clone();
    let _guard = fixture.hub.on_reconnect(move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(|| reconnects.load(Ordering::SeqCst) >= 2, 5_000).await,
        "expected two flapping disconnects"
    );
    assert!(fixture.hub.reconnect_delay_ms() > 250);
    fixture.close().await;
}

#[tokio::test]
async fn clamps_the_reconnect_delay_at_the_documented_cap() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await {
                let _ = write_str(&mut socket, &connected_frame()).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(|| fixture.hub.reconnect_delay_ms() >= 4_000, 15_000).await,
        "the backoff must reach 4 s"
    );
    assert!(
        wait_until(|| fixture.hub.reconnect_delay_ms() > 4_000, 15_000).await,
        "the backoff must pass 4 s"
    );
    assert_eq!(fixture.hub.reconnect_delay_ms(), 5_000);
    fixture.close().await;
}

#[tokio::test]
async fn stop_resets_the_accumulated_backoff() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await {
                let _ = write_str(&mut socket, &connected_frame()).await;
            }
        },
        FixtureOptions::default(),
    )
    .await;

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    assert!(
        wait_until(|| fixture.hub.reconnect_delay_ms() >= 500, 5_000).await,
        "the backoff must grow before stop"
    );
    fixture.hub.stop().await;
    assert_eq!(fixture.hub.reconnect_delay_ms(), 250);
    fixture.close().await;
}

#[tokio::test]
async fn resets_the_backoff_only_after_a_healthy_connected_connection() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            if connection <= 3 {
                // Flapping: accept, deliver server.connected, close at once.
                return;
            }
            if connection == 4 {
                // Healthy: stays connected past HEALTHY_CONNECTION_MS (5 s).
                tokio::time::sleep(Duration::from_millis(5_300)).await;
                return;
            }
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    fixture.hub.start();
    assert!(
        wait_until(|| fixture.server.connections() >= 5, 12_000).await,
        "expected three flapping attempts, one healthy connection and the next attempt"
    );
    // After the healthy connection the backoff resets to 250 ms, sleeps once,
    // then doubles to 500 ms for the fifth attempt. Without the reset it would
    // be 4000 ms here.
    assert_eq!(fixture.hub.reconnect_delay_ms(), 500);
    fixture.close().await;
}

#[tokio::test]
async fn does_not_reconnect_after_stop_even_once_the_watchdog_period_passes() {
    let idle_timeout_ms = 120u64;
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await
                || !write_str(&mut socket, &connected_frame()).await
            {
                return;
            }
            loop {
                tokio::time::sleep(Duration::from_millis(30)).await;
                if !write_str(&mut socket, ": heartbeat\n\n").await {
                    return;
                }
            }
        },
        FixtureOptions {
            idle_timeout_ms: Some(idle_timeout_ms),
            ..FixtureOptions::default()
        },
    )
    .await;

    fixture.hub.start();
    assert!(fixture.hub.ensure_connected(Duration::from_secs(2)).await);
    fixture.hub.stop().await;
    let connections_after_stop = fixture.server.connections();
    assert_eq!(connections_after_stop, 1);
    assert!(!fixture.hub.connected());

    tokio::time::sleep(Duration::from_millis(idle_timeout_ms * 2 + 400)).await;
    assert_eq!(fixture.server.connections(), connections_after_stop);
    assert_eq!(fixture.reconnects("idle"), 0.0);
    assert_eq!(fixture.gauge(), 0.0);
    fixture.close().await;
}

// ------------------------------------------- multi-thread concurrency --------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_wins_over_connected_before_commit_leaving_gauge_zero_connected_false_and_waiter_false(
) {
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Gate::new());
    let hook = blocking_hook(entered.clone(), gate.clone());
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            before_connected_commit: Some(hook),
            ..FixtureOptions::default()
        },
    )
    .await;

    let hub = fixture.hub.clone();
    let waiter = tokio::spawn(async move { hub.ensure_connected(Duration::from_secs(5)).await });
    assert!(
        wait_until_worker_blocked(|| entered.load(Ordering::SeqCst), 2_000).await,
        "server.connected must reach the pre-commit seam"
    );
    // The frame thread is parked before the state lock: stop() owns the hub.
    fixture.hub.stop().await;
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);

    gate.release();
    // The resumed frame thread must observe the retired generation: it may not
    // flip `connected` back on, republish gauge 1, or wake the waiter true.
    assert!(
        wait_until(|| fixture.server.closed() >= 1, 2_000).await,
        "the stopped stream must close"
    );
    let result = tokio::time::timeout(Duration::from_millis(500), waiter)
        .await
        .expect("the waiter must resolve promptly after stop")
        .expect("join waiter task");
    assert!(!result, "a stopped hub must release its waiter with false");
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);
    assert_eq!(fixture.hub.snapshot().frame_count, 0);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_after_connected_commit_never_leaves_the_gauge_stuck_at_one() {
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Gate::new());
    let hook = blocking_hook(entered.clone(), gate.clone());
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if write_sse_head(&mut socket).await && write_str(&mut socket, &connected_frame()).await
            {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            after_connected_commit: Some(hook),
            ..FixtureOptions::default()
        },
    )
    .await;

    fixture.hub.start();
    assert!(
        wait_until_worker_blocked(|| entered.load(Ordering::SeqCst), 2_000).await,
        "server.connected must reach the post-commit seam"
    );
    // The frame thread committed connectivity, published gauge 1 and is parked
    // after releasing the state lock. A concurrent stop must zero it.
    assert!(fixture.hub.connected());
    assert_eq!(fixture.gauge(), 1.0);
    fixture.hub.stop().await;
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);

    gate.release();
    assert!(
        wait_until(|| fixture.server.closed() >= 1, 2_000).await,
        "the stopped stream must close"
    );
    // The resumed frame thread must not publish gauge 1 after stop zeroed it.
    assert_eq!(fixture.gauge(), 0.0);
    assert!(!fixture.hub.connected());
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ensure_connected_concurrent_with_stop_returns_false_promptly() {
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Gate::new());
    let hook = blocking_hook(entered.clone(), gate.clone());
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions {
            after_ensure_start: Some(hook),
            ..FixtureOptions::default()
        },
    )
    .await;

    let hub = fixture.hub.clone();
    let pending = tokio::spawn(async move { hub.ensure_connected(Duration::from_secs(5)).await });
    assert!(
        wait_until_worker_blocked(|| entered.load(Ordering::SeqCst), 2_000).await,
        "ensure_connected must reach the post-start seam"
    );
    // ensure_connected has started the loop and is parked before registering
    // its waiter. Stop retires the hub in that window.
    fixture.hub.stop().await;
    let stopped_at = Instant::now();
    gate.release();
    let result = tokio::time::timeout(Duration::from_millis(500), pending)
        .await
        .expect("ensure_connected must not sit out its timeout after stop")
        .expect("join ensure_connected task");
    assert!(!result);
    assert!(stopped_at.elapsed() < Duration::from_millis(500));
    assert!(!fixture.hub.connected());
    assert_eq!(fixture.gauge(), 0.0);
    fixture.close().await;
}

#[tokio::test]
async fn ensure_connected_with_cancel_returns_promptly_when_cancelled() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;
    let token = CancelToken::new();
    let cancel = token.clone();
    let hub = fixture.hub.clone();
    let task = tokio::spawn(async move {
        hub.ensure_connected_with_cancel(Duration::from_secs(5), Some(cancel))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    token.cancel();
    let result = tokio::time::timeout(Duration::from_millis(500), task)
        .await
        .expect("cancellation must not wait for the five second timeout")
        .expect("join ensure_connected task");
    assert!(!result);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(!fixture.hub.connected());
    fixture.close().await;
}

// -------------------------------------------------------- bounded queue ------

#[tokio::test]
async fn stream_subscription_yields_events_in_order_and_signals_a_reconnect_gap() {
    let fixture = Fixture::start(
        |mut socket, connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let delta = if connection == 1 { "a" } else { "b" };
            let mut payload = connected_frame();
            payload.push_str(&delta_frame(&format!("e{connection}"), "ses_1", delta));
            if !write_str(&mut socket, &payload).await {
                return;
            }
            if connection == 1 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                return;
            }
            hold_until_closed(&mut socket).await;
        },
        FixtureOptions::default(),
    )
    .await;

    let mut subscription = fixture.hub.subscribe_stream("ses_1");
    fixture.hub.start();
    let first = tokio::time::timeout(Duration::from_millis(2_000), subscription.next())
        .await
        .expect("first event")
        .expect("stream open");
    assert_eq!(first.data["delta"], json!("a"));
    assert!(!subscription.gap());
    let second = recv_within(&mut subscription, 5_000)
        .await
        .expect("event after reconnect");
    assert_eq!(second.data["delta"], json!("b"));
    assert!(subscription.gap(), "a reconnect must be signalled as a gap");
    assert!(subscription.take_gap());
    assert!(!subscription.gap());
    assert!(!subscription.overflowed());
    assert_eq!(fixture.hub.snapshot().dropped_frames.no_subscriber, 0);
    fixture.close().await;
}

#[tokio::test]
async fn stream_subscription_queue_overflow_is_signalled_without_unbounded_heap() {
    let fixture = Fixture::start(
        |mut socket, _connection| async move {
            if !write_sse_head(&mut socket).await {
                return;
            }
            let mut payload = connected_frame();
            for index in 0..5 {
                payload.push_str(&delta_frame(
                    &format!("e{index}"),
                    "ses_1",
                    &format!("d{index}"),
                ));
            }
            if write_str(&mut socket, &payload).await {
                hold_until_closed(&mut socket).await;
            }
        },
        FixtureOptions {
            queue_max_events: Some(2),
            ..FixtureOptions::default()
        },
    )
    .await;

    let mut subscription = fixture.hub.subscribe_stream("ses_1");
    fixture.hub.start();
    assert!(
        wait_until(|| subscription.overflowed(), 2_000).await,
        "a full queue must latch the overflow signal"
    );
    assert_eq!(subscription.pending(), 2);
    assert_eq!(
        subscription.try_recv().expect("first queued").data["delta"],
        json!("d0")
    );
    assert_eq!(
        subscription.try_recv().expect("second queued").data["delta"],
        json!("d1")
    );
    assert!(subscription.try_recv().is_none());
    assert!(subscription.overflowed());
    assert!(!subscription.gap());
    // Overflow is not a hub drop: the session had a subscriber.
    assert_eq!(fixture.hub.snapshot().dropped_frames.no_subscriber, 0);
    fixture.close().await;
}
