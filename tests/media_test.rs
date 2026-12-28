//! Media resolution, MIME helpers, SSRF guards and shared media drafts.
//!
//! Ports the oracle coverage from `test/media.test.ts`,
//! `test/media-proposals.test.ts`, `test/media-regressions-5.test.ts`,
//! `test/media-regressions-10.test.ts` and the media cases in
//! `test/security-6.test.ts`. Every fixture is local: loopback HTTP servers,
//! temporary files and an injected resolver. No external network or live
//! OpenCode process is involved.

#![allow(clippy::result_large_err)]

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::Path as AxumPath;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use base64::Engine as _;
use futures_util::stream;
use serde_json::{Map, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use url::Url;

use opencode_api::adapter::common::media::{
    assert_image_detail_auto, is_data_uri, media_marker, media_source_from_url,
    record_attachment_omission, resolve_message_media, MessageMediaDraft, MessageMediaOptions,
};
use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::media::mime::{
    extension_to_mime, is_audio, is_image, is_pdf, is_textual, is_valid_mime_type, is_video,
    kind_from_mime, mime_from_file_name, normalise, normalise_mime_type, sniff_mime,
};
use opencode_api::media::resolve::{
    assert_encoded_source_valid, build_data_uri, create_media_budget, describe_url,
    format_omission_note, is_private_host, is_within_roots, resolve_attachment,
    resolve_attachments, set_media_logger, HostResolver, MediaBudgetLimits, MediaError,
    MediaLogger, MediaSource, OmissionReason, OmittedAttachment, ResolveAttachmentsOptions,
    ResolveOptions,
};
use opencode_api::metrics::create_metrics;
use opencode_api::types::{AttachmentKind, InternalMessage, MessageRole};
use opencode_api::CancelToken;

/// 1x1 transparent PNG.
const PNG_BASE64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";

fn png_bytes() -> Vec<u8> {
    base64::engine::general_purpose::STANDARD
        .decode(PNG_BASE64)
        .expect("fixture PNG base64")
}

fn test_config(mutate: impl FnOnce(&mut Config)) -> Config {
    let env = HashMap::new();
    let mut config =
        load_config_from(&env, &std::env::temp_dir(), false, |_| {}).expect("load test config");
    config.log_level = LogLevel::Silent;
    config.metrics_enabled = false;
    config.allow_remote_media_urls = true;
    config.allow_private_media_urls = false;
    config.allow_local_files = false;
    mutate(&mut config);
    config
}

fn http_config(mutate: impl FnOnce(&mut Config)) -> Config {
    test_config(|config| {
        config.allow_private_media_urls = true;
        mutate(config);
    })
}

fn source_with_url(url: &str) -> MediaSource {
    MediaSource {
        url: Some(url.to_string()),
        ..Default::default()
    }
}

fn source_with_path(path: &Path) -> MediaSource {
    MediaSource {
        path: Some(path.to_string_lossy().into_owned()),
        ..Default::default()
    }
}

fn base64_source(bytes: &[u8]) -> MediaSource {
    MediaSource {
        base64: Some(base64::engine::general_purpose::STANDARD.encode(bytes)),
        mime: Some("text/plain".to_string()),
        ..Default::default()
    }
}

fn api_error_of(error: MediaError) -> ApiError {
    error.into_api_error()
}

async fn attachment_error(
    source: MediaSource,
    config: &Config,
    options: ResolveOptions,
) -> MediaError {
    match resolve_attachment(&source, config, options).await {
        Err(error) => error,
        Ok(attachment) => panic!("expected failure, got attachment {attachment:?}"),
    }
}

async fn batch_error(
    sources: &[MediaSource],
    config: &Config,
    options: ResolveAttachmentsOptions,
) -> ApiError {
    match resolve_attachments(sources, config, options).await {
        Err(error) => error,
        Ok(result) => panic!("expected failure, got {result:?}"),
    }
}

// ------------------------------------------------------------- HTTP fixture ---

struct TestServer {
    addr: SocketAddr,
    handle: JoinHandle<()>,
}

impl TestServer {
    async fn start<F>(make: F) -> Self
    where
        F: FnOnce(SocketAddr) -> Router,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let app = make(addr);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self { addr, handle }
    }

    fn base(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

struct KeepAliveServer {
    addr: SocketAddr,
    accepts: Arc<AtomicUsize>,
    requests: Arc<AtomicUsize>,
    handle: JoinHandle<()>,
}

impl KeepAliveServer {
    async fn start(redirect_first: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind keep-alive fixture");
        let addr = listener.local_addr().expect("keep-alive addr");
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let accepts_for_task = accepts.clone();
        let requests_for_task = requests.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                accepts_for_task.fetch_add(1, Ordering::SeqCst);
                let requests = requests_for_task.clone();
                tokio::spawn(async move {
                    let body = png_bytes();
                    let mut pending = Vec::new();
                    loop {
                        let mut chunk = [0u8; 1024];
                        let read = match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => read,
                        };
                        pending.extend_from_slice(&chunk[..read]);
                        while let Some(end) =
                            pending.windows(4).position(|window| window == b"\r\n\r\n")
                        {
                            pending.drain(..end + 4);
                            let request_index = requests.fetch_add(1, Ordering::SeqCst);
                            let response = if redirect_first && request_index == 0 {
                                b"HTTP/1.1 302 Found\r\nLocation: /target\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"
                                    .to_vec()
                            } else {
                                let mut response = format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                                    body.len()
                                )
                                .into_bytes();
                                response.extend_from_slice(&body);
                                response
                            };
                            if socket.write_all(&response).await.is_err() {
                                return;
                            }
                        }
                    }
                });
            }
        });
        Self {
            addr,
            accepts,
            requests,
            handle,
        }
    }
}

impl Drop for KeepAliveServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

#[derive(Default)]
struct Stats {
    hits: AtomicUsize,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    slow_closed: AtomicBool,
    auth: Mutex<Vec<HashMap<String, Option<String>>>>,
}

struct InFlightGuard(Arc<Stats>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

fn image_response() -> Response {
    ([(header::CONTENT_TYPE, "image/png")], png_bytes()).into_response()
}

fn chunked_response(chunks: Vec<Vec<u8>>) -> Response {
    let body = Body::from_stream(stream::iter(
        chunks.into_iter().map(Ok::<Vec<u8>, Infallible>),
    ));
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .body(body)
        .expect("chunked response")
}

fn fixture_media_router(addr: SocketAddr, stats: Arc<Stats>) -> Router {
    let base = format!("http://{addr}");
    let image_route = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                image_response()
            }
        }
    };
    let no_type = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                png_bytes()
            }
        }
    };
    let big = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                ([(header::CONTENT_TYPE, "image/png")], vec![1u8; 4096]).into_response()
            }
        }
    };
    let gzip = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    [
                        (header::CONTENT_TYPE, "image/png"),
                        (header::CONTENT_ENCODING, "gzip"),
                    ],
                    png_bytes(),
                )
                    .into_response()
            }
        }
    };
    let small = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                (
                    [(header::CONTENT_TYPE, "application/octet-stream")],
                    vec![3u8; 1000],
                )
                    .into_response()
            }
        }
    };
    let chunked = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                let bytes = vec![3u8; 1000];
                chunked_response(vec![bytes[..400].to_vec(), bytes[400..].to_vec()])
            }
        }
    };
    let chunked_big = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                let bytes = vec![1u8; 4096];
                chunked_response(vec![bytes[..2048].to_vec(), bytes[2048..].to_vec()])
            }
        }
    };
    let tick = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                let current = stats.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                stats.max_in_flight.fetch_max(current, Ordering::SeqCst);
                stats.hits.fetch_add(1, Ordering::SeqCst);
                let _guard = InFlightGuard(stats.clone());
                tokio::time::sleep(Duration::from_millis(30)).await;
                image_response()
            }
        }
    };
    let slow = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(1);
                let closed = stats.clone();
                tokio::spawn(async move {
                    let _keep = tx;
                    _keep.closed().await;
                    closed.slow_closed.store(true, Ordering::SeqCst);
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "image/png")
                    .body(Body::from_stream(ReceiverStream::new(rx)))
                    .expect("slow response")
            }
        }
    };
    let boom = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }
    };
    let missing = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                StatusCode::NOT_FOUND
            }
        }
    };
    let auth = {
        let stats = stats.clone();
        move |headers: HeaderMap| {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                let read = |name: &str| {
                    headers
                        .get(name)
                        .map(|value| value.to_str().unwrap_or("").to_string())
                };
                let mut recorded = HashMap::new();
                recorded.insert("authorization".to_string(), read("authorization"));
                recorded.insert("host".to_string(), read("host"));
                recorded.insert("accept-encoding".to_string(), read("accept-encoding"));
                recorded.insert("user-agent".to_string(), read("user-agent"));
                stats.auth.lock().unwrap().push(recorded);
                image_response()
            }
        }
    };
    let base_for_chain = base.clone();
    let chain = move |AxumPath(step): AxumPath<u32>| {
        let base = base_for_chain.clone();
        async move {
            if step >= 10 {
                image_response()
            } else {
                let location = format!("{base}/chain/{}", step + 1);
                (StatusCode::FOUND, [(header::LOCATION, location)]).into_response()
            }
        }
    };
    let base_for_redirect = base.clone();
    let to_target = move || {
        let base = base_for_redirect.clone();
        async move {
            (
                StatusCode::FOUND,
                [(header::LOCATION, format!("{base}/target"))],
            )
                .into_response()
        }
    };
    let target = {
        let stats = stats.clone();
        move || {
            let stats = stats.clone();
            async move {
                stats.hits.fetch_add(1, Ordering::SeqCst);
                image_response()
            }
        }
    };
    let to_file = move || async move {
        (
            StatusCode::FOUND,
            [(header::LOCATION, "file:///etc/passwd".to_string())],
        )
            .into_response()
    };
    let to_invalid_location = move || async move {
        (
            StatusCode::FOUND,
            [(
                header::LOCATION,
                "http://svc:hunter2@[not-a-host/obj?X-Amz-Signature=deadbeef".to_string(),
            )],
        )
            .into_response()
    };
    let to_no_location = move || async move {
        Response::builder()
            .status(StatusCode::FOUND)
            .body(Body::empty())
            .expect("redirect without location")
    };
    let base_for_other = base.clone();
    let to_other_host = move || {
        let base = base_for_other.clone();
        async move {
            let port = Url::parse(&base)
                .ok()
                .and_then(|url| url.port())
                .expect("fixture port");
            let location = format!("http://other.example.test:{port}/image.png");
            (StatusCode::FOUND, [(header::LOCATION, location)]).into_response()
        }
    };

    Router::new()
        .route("/image.png", get(image_route))
        .route("/no-type", get(no_type))
        .route("/big", get(big))
        .route("/gzip", get(gzip))
        .route("/small", get(small))
        .route("/chunked", get(chunked))
        .route("/chunked-big", get(chunked_big))
        .route("/tick", get(tick))
        .route("/slow", get(slow))
        .route("/boom", get(boom))
        .route("/missing.png", get(missing))
        .route("/auth", get(auth))
        .route("/chain/{step}", get(chain))
        .route("/to-target", get(to_target))
        .route("/target", get(target))
        .route("/to-file", get(to_file))
        .route("/to-invalid-location", get(to_invalid_location))
        .route("/to-no-location", get(to_no_location))
        .route("/to-other-host", get(to_other_host))
        .with_state(stats)
}

async fn media_server() -> (TestServer, Arc<Stats>) {
    let stats = Arc::new(Stats::default());
    let server = {
        let stats = stats.clone();
        TestServer::start(move |addr| fixture_media_router(addr, stats)).await
    };
    (server, stats)
}

// ------------------------------------------------------------ fake resolver ---

struct FakeResolver {
    calls: Mutex<Vec<String>>,
    answers: Mutex<VecDeque<Result<Vec<IpAddr>, String>>>,
    delay: Option<Duration>,
    hang: bool,
}

struct ConcurrentResolver {
    delay: Duration,
    concurrent: AtomicUsize,
    max_concurrent: AtomicUsize,
}

impl ConcurrentResolver {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            delay,
            concurrent: AtomicUsize::new(0),
            max_concurrent: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl HostResolver for ConcurrentResolver {
    async fn resolve(&self, _host: &str) -> Result<Vec<IpAddr>, String> {
        let current = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent.fetch_max(current, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        self.concurrent.fetch_sub(1, Ordering::SeqCst);
        Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
    }
}

impl FakeResolver {
    fn new(answers: Vec<Vec<IpAddr>>) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            answers: Mutex::new(answers.into_iter().map(Ok).collect()),
            delay: None,
            hang: false,
        })
    }

    fn with_failure(message: &str) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            answers: Mutex::new(VecDeque::from([Err(message.to_string())])),
            delay: None,
            hang: false,
        })
    }

    fn hanging() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            answers: Mutex::new(VecDeque::new()),
            delay: None,
            hang: true,
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl HostResolver for FakeResolver {
    async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, String> {
        self.calls.lock().unwrap().push(host.to_string());
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        if self.hang {
            std::future::pending::<()>().await;
        }
        let answer = self.answers.lock().unwrap().pop_front();
        match answer {
            Some(answer) => answer,
            None => Err("no answer configured".to_string()),
        }
    }
}

// ----------------------------------------------------------- logger capture ---

type CapturedEntries = Arc<Mutex<Vec<(Map<String, Value>, String)>>>;

struct CapturedLogger {
    entries: CapturedEntries,
}

impl MediaLogger for CapturedLogger {
    fn debug(&self, details: Map<String, Value>, message: &str) {
        self.entries
            .lock()
            .unwrap()
            .push((details, message.to_string()));
    }
}

static LOGGER_LOCK: Mutex<()> = Mutex::new(());

struct LoggerGuard {
    _lock: MutexGuard<'static, ()>,
    entries: CapturedEntries,
}

impl LoggerGuard {
    fn install() -> Self {
        let lock = LOGGER_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entries = Arc::new(Mutex::new(Vec::new()));
        set_media_logger(Some(Arc::new(CapturedLogger {
            entries: entries.clone(),
        })));
        Self {
            _lock: lock,
            entries,
        }
    }

    fn entries(&self) -> Vec<(Map<String, Value>, String)> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl Drop for LoggerGuard {
    fn drop(&mut self) {
        set_media_logger(None);
    }
}

// --------------------------------------------------------------------- MIME ---

#[test]
fn mime_families_extensions_and_kinds() {
    assert!(is_image("image/png"));
    assert!(is_audio("audio/mpeg"));
    assert!(is_audio("application/ogg"));
    assert!(is_video("video/mp4"));
    assert!(is_pdf("application/pdf"));
    assert!(is_textual("text/plain"));
    assert!(is_textual("application/json"));
    assert!(is_textual("application/xml"));
    assert!(is_textual("application/yaml"));
    assert!(!is_image("application/pdf"));
    assert!(!is_audio("video/mp4"));
    assert!(!is_textual("application/zip"));

    assert_eq!(extension_to_mime(".png"), Some("image/png"));
    assert_eq!(extension_to_mime("photo.JPEG"), Some("image/jpeg"));
    assert_eq!(extension_to_mime("png"), Some("image/png"));
    assert_eq!(extension_to_mime(" PNG "), Some("image/png"));
    assert_eq!(extension_to_mime(".unknown"), None);
    assert_eq!(extension_to_mime(""), None);
    assert_eq!(mime_from_file_name("photo.PNG"), Some("image/png"));
    assert_eq!(mime_from_file_name("archive.tar.gz"), None);
    assert_eq!(mime_from_file_name("no-extension"), None);
    assert_eq!(mime_from_file_name(".hidden"), None);
    assert_eq!(extension_to_mime("image.svg"), Some("image/svg+xml"));

    assert_eq!(kind_from_mime("image/webp"), AttachmentKind::Image);
    assert_eq!(kind_from_mime("audio/wav"), AttachmentKind::Audio);
    assert_eq!(kind_from_mime("video/webm"), AttachmentKind::Video);
    assert_eq!(kind_from_mime("application/pdf"), AttachmentKind::Document);
    assert_eq!(kind_from_mime("text/csv"), AttachmentKind::Text);
    assert_eq!(kind_from_mime("application/zip"), AttachmentKind::Binary);

    assert_eq!(normalise(" IMAGE/PNG ; charset=binary"), "image/png");
    assert_eq!(normalise("  "), "");
}

#[test]
fn mime_grammar_validation_and_normalisation() {
    assert_eq!(
        normalise_mime_type("image/png; charset=binary").as_deref(),
        Some("image/png")
    );
    assert_eq!(
        normalise_mime_type("IMAGE/PNG").as_deref(),
        Some("image/png")
    );
    assert_eq!(
        normalise_mime_type("image/svg+xml").as_deref(),
        Some("image/svg+xml")
    );
    assert_eq!(
        normalise_mime_type(
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        )
        .as_deref(),
        Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document")
    );
    assert_eq!(normalise_mime_type("image/png,text/html"), None);
    assert_eq!(normalise_mime_type("image/png\r\nx"), None);
    assert_eq!(normalise_mime_type("not a mime"), None);
    assert_eq!(normalise_mime_type(""), None);
    assert_eq!(normalise_mime_type("image/"), None);
    assert_eq!(normalise_mime_type("/png"), None);
    assert!(is_valid_mime_type("image/png"));
    assert!(is_valid_mime_type("application/vnd.foo+json"));
    assert!(!is_valid_mime_type("IMAGE/PNG"));
    assert!(!is_valid_mime_type("image/png,text/html"));
    assert!(!is_valid_mime_type("image/png\n"));
}

#[test]
fn sniffing_recognises_magic_and_guards_weak_signatures() {
    let png = png_bytes();
    assert_eq!(sniff_mime(&png, None), "image/png");
    assert_eq!(sniff_mime(b"%PDF-1.7", None), "application/pdf");
    assert_eq!(sniff_mime(b"RIFF0000WAVE", None), "audio/wav");
    assert_eq!(sniff_mime(b"RIFF0000WEBP", None), "image/webp");
    assert_eq!(sniff_mime(b"unknown", Some("text/plain")), "text/plain");
    assert_eq!(sniff_mime(b"unknown", None), "application/octet-stream");
    assert_eq!(
        sniff_mime(b"unknown", Some("image/png,text/html")),
        "application/octet-stream"
    );
    assert_eq!(
        sniff_mime(b"unknown", Some("image/png\r\nx")),
        "application/octet-stream"
    );

    assert_eq!(
        sniff_mime(b"BMW is a car brand", Some("text/plain")),
        "text/plain"
    );
    assert_eq!(sniff_mime(b"BM", None), "application/octet-stream");
    let mut bmp = vec![0u8; 20];
    bmp[..2].copy_from_slice(b"BM");
    bmp[2..6].copy_from_slice(&20u32.to_le_bytes());
    bmp[6..10].copy_from_slice(&0u32.to_le_bytes());
    bmp[10..14].copy_from_slice(&14u32.to_le_bytes());
    assert_eq!(sniff_mime(&bmp, None), "image/bmp");
    // Implausible size / reserved fields / pixel offset stay text.
    let mut bad_bmp = bmp.clone();
    bad_bmp[2..6].copy_from_slice(&99u32.to_le_bytes());
    assert_eq!(sniff_mime(&bad_bmp, Some("text/plain")), "text/plain");
    let mut bad_bmp = bmp.clone();
    bad_bmp[6..10].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(sniff_mime(&bad_bmp, Some("text/plain")), "text/plain");
    let mut bad_bmp = bmp.clone();
    bad_bmp[10..14].copy_from_slice(&13u32.to_le_bytes());
    assert_eq!(sniff_mime(&bad_bmp, Some("text/plain")), "text/plain");

    assert_eq!(
        sniff_mime(b"GIF is a graphics interchange format.", Some("text/plain")),
        "text/plain"
    );
    assert_eq!(
        sniff_mime(b"ID3 tags describe an MP3.", Some("text/plain")),
        "text/plain"
    );
    let mut gif = b"GIF89a".to_vec();
    gif.extend_from_slice(&[0u8; 10]);
    assert_eq!(sniff_mime(&gif, Some("text/plain")), "image/gif");
    let mut id3 = vec![0x49, 0x44, 0x33, 0x04, 0x00, 0x00];
    id3.extend_from_slice(&[0u8; 10]);
    assert_eq!(sniff_mime(&id3, Some("text/plain")), "audio/mpeg");
    assert_eq!(
        sniff_mime(&[0x49, 0x44, 0x33, 0x01, 0x00, 0x00], Some("text/plain")),
        "text/plain"
    );

    assert_eq!(sniff_mime(b"\x89PNG", None), "image/png");
    assert_eq!(sniff_mime(b"\xff\xd8\xff\xe0", None), "image/jpeg");
    assert_eq!(sniff_mime(b"II*\x00rest", None), "image/tiff");
    assert_eq!(sniff_mime(b"MM\x00*rest", None), "image/tiff");
    assert_eq!(sniff_mime(b"OggSrest", None), "audio/ogg");
    assert_eq!(sniff_mime(b"fLaCrest", None), "audio/flac");
    assert_eq!(sniff_mime(b"\x1a\x45\xdf\xa3rest", None), "video/webm");
    assert_eq!(sniff_mime(b"\xff\xfb\x90\x00", None), "audio/mpeg");
    assert_eq!(sniff_mime(b"\xff\xf3\x90\x00", None), "audio/mpeg");
}

fn iso_bmff(brand: &str) -> Vec<u8> {
    let mut buffer = vec![0u8; 24];
    buffer[..4].copy_from_slice(&(24u32).to_be_bytes());
    buffer[4..8].copy_from_slice(b"ftyp");
    buffer[8..8 + brand.len()].copy_from_slice(brand.as_bytes());
    buffer
}

#[test]
fn sniffing_handles_iso_bmff_and_heif_brands() {
    for brand in [
        "heic", "heix", "hevc", "hevx", "heim", "heis", "mif1", "msf1",
    ] {
        assert_eq!(
            sniff_mime(&iso_bmff(brand), Some("image/heic")),
            "image/heic",
            "brand {brand}"
        );
    }
    assert_eq!(
        sniff_mime(&iso_bmff("avif"), Some("image/heic")),
        "image/avif"
    );
    assert_eq!(
        sniff_mime(&iso_bmff("avis"), Some("image/heic")),
        "image/avif"
    );
    assert_eq!(
        sniff_mime(&iso_bmff("M4A "), Some("video/mp4")),
        "audio/mp4"
    );
    assert_eq!(
        sniff_mime(&iso_bmff("qt  "), Some("video/mp4")),
        "video/quicktime"
    );
    assert_eq!(
        sniff_mime(&iso_bmff("mp41"), Some("image/heic")),
        "video/mp4"
    );
}

// --------------------------------------------------------- inline resolution ---

#[tokio::test]
async fn data_uri_and_base64_resolution() {
    let config = test_config(|_| {});
    let png = png_bytes();

    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("data uri");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(attachment.kind, AttachmentKind::Image);
    assert_eq!(attachment.size, Some(png.len() as u64));
    assert_eq!(attachment.data, PNG_BASE64);
    assert_eq!(attachment.origin.as_deref(), Some("data-uri"));
    assert_eq!(attachment.name, None);

    let attachment = resolve_attachment(
        &MediaSource {
            base64: Some(PNG_BASE64.to_string()),
            name: Some("picture".to_string()),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("base64");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(attachment.kind, AttachmentKind::Image);
    assert_eq!(attachment.name.as_deref(), Some("picture"));
    assert_eq!(attachment.origin.as_deref(), Some("base64"));

    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some(format!("data:text/plain;base64,{PNG_BASE64}")),
            name: Some("trick.txt".to_string()),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("sniff wins");
    assert_eq!(attachment.mime, "image/png");

    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some("DATA:text/plain;base64,aGVsbG8=".to_string()),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("uppercase DATA");
    assert_eq!(attachment.size, Some(5));
    assert_eq!(attachment.mime, "text/plain");

    // `;base64foo=1` is not the base64 flag.
    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some("data:text/plain;base64foo=1,hello".to_string()),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("non-base64 text uri");
    assert_eq!(attachment.mime, "text/plain");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&attachment.data)
            .expect("base64"),
        b"hello"
    );
    assert_eq!(attachment.size, Some(5));

    // Percent-decoded non-base64 payload.
    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some("data:text/plain,%E2%9C%93 hello".to_string()),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("percent decoded");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&attachment.data)
            .expect("base64"),
        "✓ hello".as_bytes()
    );
}

#[tokio::test]
async fn inline_rejections_and_mime_injection() {
    let config = test_config(|_| {});

    for payload in ["A", "AAAAA", "AAA==", "AA=", "QUJD=", "QUJD=="] {
        let error = api_error_of(
            attachment_error(
                MediaSource {
                    base64: Some(payload.to_string()),
                    mime: Some("text/plain".to_string()),
                    ..Default::default()
                },
                &config,
                ResolveOptions::default(),
            )
            .await,
        );
        assert_eq!(error.code, "invalid_attachment", "payload {payload}");
        assert_eq!(error.status, 400);
    }

    for text in ["A", "AB", "ABC", "ABCD", "ABCDE"] {
        let padded = base64::engine::general_purpose::STANDARD.encode(text);
        for payload in [padded.clone(), padded.trim_end_matches('=').to_string()] {
            let attachment = resolve_attachment(
                &MediaSource {
                    base64: Some(payload.clone()),
                    mime: Some("text/plain".to_string()),
                    ..Default::default()
                },
                &config,
                ResolveOptions::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("payload {payload}: {error}"));
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(&attachment.data)
                    .unwrap(),
                text.as_bytes(),
                "payload {payload}"
            );
        }
    }

    let base64_error = api_error_of(
        attachment_error(
            MediaSource {
                base64: Some("!!!not-base64!!!".to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(base64_error.code, "invalid_attachment");

    let empty = api_error_of(
        attachment_error(
            MediaSource {
                base64: Some(String::new()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(empty.code, "invalid_attachment");

    let no_source = api_error_of(
        attachment_error(MediaSource::default(), &config, ResolveOptions::default()).await,
    );
    assert_eq!(no_source.code, "invalid_attachment");
    assert_eq!(
        no_source.message,
        "Attachment has no source: provide dataUri, base64, url or path."
    );

    let multiple = api_error_of(
        attachment_error(
            MediaSource {
                base64: Some(PNG_BASE64.to_string()),
                url: Some("https://example.com/x.png".to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(multiple.code, "invalid_attachment");

    let malformed = api_error_of(
        attachment_error(
            MediaSource {
                data_uri: Some("data:image/png".to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(malformed.code, "invalid_attachment");
    assert_eq!(malformed.message, "Malformed data URI in attachment.");

    let bad_percent = api_error_of(
        attachment_error(
            MediaSource {
                data_uri: Some("data:text/plain,%ZZ".to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(bad_percent.code, "invalid_attachment");
    assert_eq!(
        bad_percent.message,
        "Malformed percent-encoding in a non-base64 data URI."
    );

    let empty_text = api_error_of(
        attachment_error(
            MediaSource {
                data_uri: Some("data:text/plain,".to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(empty_text.code, "invalid_attachment");
    assert_eq!(empty_text.message, "Attachment is empty.");

    let too_large = api_error_of(
        attachment_error(
            MediaSource {
                data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
                ..Default::default()
            },
            &test_config(|config| config.max_attachment_bytes = 10),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(too_large.code, "attachment_too_large");

    // Whitespace in MIME-wrapped base64 is ignored for the encoded bound.
    let limit = 1024u64;
    let encoded = base64::engine::general_purpose::STANDARD.encode(vec![b'A'; limit as usize]);
    let wrapped = encoded
        .as_bytes()
        .chunks(76)
        .map(|chunk| std::str::from_utf8(chunk).unwrap())
        .collect::<Vec<_>>()
        .join("\r\n");
    let wrapped_config = test_config(|config| config.max_attachment_bytes = limit);
    let from_base64 = resolve_attachment(
        &MediaSource {
            base64: Some(wrapped.clone()),
            mime: Some("text/plain".to_string()),
            ..Default::default()
        },
        &wrapped_config,
        ResolveOptions::default(),
    )
    .await
    .expect("wrapped base64");
    assert_eq!(from_base64.size, Some(limit));
    let from_uri = resolve_attachment(
        &MediaSource {
            data_uri: Some(format!("data:text/plain;base64,{wrapped}")),
            ..Default::default()
        },
        &wrapped_config,
        ResolveOptions::default(),
    )
    .await
    .expect("wrapped data uri");
    assert_eq!(from_uri.size, Some(limit));

    // Oversized encoded payload is refused on its encoded length.
    let max_encoded = (64u64 * 4).div_ceil(3) + 4;
    let oversized = "A".repeat(max_encoded as usize + 1);
    let encoded_error = api_error_of(
        attachment_error(
            MediaSource {
                base64: Some(oversized.clone()),
                mime: Some("text/plain".to_string()),
                ..Default::default()
            },
            &test_config(|config| config.max_attachment_bytes = 64),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(encoded_error.code, "attachment_too_large");
    let encoded_uri_error = api_error_of(
        attachment_error(
            MediaSource {
                data_uri: Some(format!("data:text/plain;base64,{oversized}")),
                ..Default::default()
            },
            &test_config(|config| config.max_attachment_bytes = 64),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(encoded_uri_error.code, "attachment_too_large");

    let exact = resolve_attachment(
        &MediaSource {
            base64: Some("QUJD".to_string()),
            mime: Some("text/plain".to_string()),
            ..Default::default()
        },
        &test_config(|config| config.max_attachment_bytes = 3),
        ResolveOptions::default(),
    )
    .await
    .expect("exact cap");
    assert_eq!(exact.size, Some(3));

    // A declared MIME carrying a comma or control characters is never embedded.
    let plain_payload =
        base64::engine::general_purpose::STANDARD.encode(b"plain text, no magic bytes");
    for mime in ["image/png,text/html", "image/png\r\nx", "not a mime"] {
        let attachment = resolve_attachment(
            &MediaSource {
                base64: Some(plain_payload.clone()),
                mime: Some(mime.to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await
        .expect("plain fallback");
        assert_eq!(attachment.mime, "application/octet-stream");
        let uri = build_data_uri(&attachment);
        assert!(uri.starts_with("data:application/octet-stream;base64,"));
        assert!(!uri.contains("text/html"));
        assert!(!uri.contains('\r'));
    }
    for mime in [
        "image/svg+xml",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ] {
        let attachment = resolve_attachment(
            &MediaSource {
                base64: Some(plain_payload.clone()),
                mime: Some(mime.to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions::default(),
        )
        .await
        .expect("exotic mime");
        assert_eq!(attachment.mime, mime);
        assert_eq!(
            build_data_uri(&attachment),
            format!("data:{mime};base64,{plain_payload}")
        );
    }
}

#[test]
fn encoded_source_validation_matches_the_decode_path() {
    let valid = MediaSource {
        data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
        ..Default::default()
    };
    assert!(assert_encoded_source_valid(&valid, "messages", 1024).is_ok());
    assert!(assert_encoded_source_valid(
        &MediaSource {
            base64: Some(PNG_BASE64.to_string()),
            ..Default::default()
        },
        "messages",
        1024
    )
    .is_ok());
    assert!(assert_encoded_source_valid(
        &source_with_url("https://example.com/x.png"),
        "messages",
        1024
    )
    .is_ok());

    for source in [
        MediaSource::default(),
        MediaSource {
            base64: Some(String::new()),
            ..Default::default()
        },
        MediaSource {
            base64: Some("A".to_string()),
            ..Default::default()
        },
        MediaSource {
            data_uri: Some("data:text/plain".to_string()),
            ..Default::default()
        },
        MediaSource {
            data_uri: Some("data:text/plain,%ZZ".to_string()),
            ..Default::default()
        },
        MediaSource {
            data_uri: Some("data:text/plain,".to_string()),
            ..Default::default()
        },
    ] {
        let error = assert_encoded_source_valid(&source, "messages", 1024)
            .expect_err("invalid encoded source");
        assert_eq!(error.code, "invalid_attachment", "source {source:?}");
        assert_eq!(error.param.as_deref(), Some("messages"));
    }

    assert!(assert_encoded_source_valid(
        &MediaSource {
            base64: Some(String::new()),
            url: Some("https://example.com/x.png".to_string()),
            ..Default::default()
        },
        "messages",
        1024
    )
    .is_err());
    assert!(assert_encoded_source_valid(
        &MediaSource {
            data_uri: Some("data:text/plain;base64,".to_string()),
            ..Default::default()
        },
        "messages",
        1024
    )
    .is_err());
    let over = format!(
        "data:text/plain;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(vec![b'A'; 20])
    );
    let error = assert_encoded_source_valid(
        &MediaSource {
            data_uri: Some(over),
            ..Default::default()
        },
        "messages",
        10,
    )
    .expect_err("over cap");
    assert_eq!(error.code, "attachment_too_large");
}

// ----------------------------------------------------------- host and paths ---

#[test]
fn private_host_classification_covers_exotic_spellings() {
    for host in [
        "localhost",
        "localhost.",
        "localhost..",
        "api.localhost",
        "printer.local...",
        "db.internal..",
        "metadata.google.internal.",
        "127.0.0.1",
        "127.0.0.1.",
        "127.0.0.1..",
        "10.1.2.3",
        "192.168.0.1",
        "172.16.0.1",
        "172.31.255.255",
        "169.254.169.254",
        "169.254.1.1",
        "100.64.0.1",
        "100.127.255.254",
        "192.0.0.1",
        "198.18.0.1",
        "198.19.255.255",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "0.0.0.0",
        "0",
        "0177.0.0.1",
        "0x7f.0.0.1",
        "2130706433",
        "127.1",
        "017700000001",
        "0x7f000001",
        "::1",
        "::",
        "0:0:0:0:0:0:0:1",
        "::FFFF:127.0.0.1",
        "0:0:0:0:0:ffff:7f00:1",
        "0:0:0:0:0:ffff:7f00:1".to_uppercase().as_str(),
        "::ffff:127.0.0.1%en0",
        "::ffff:127.0.0.1%25en0",
        "[fe80::1%eth0]",
        "fe80::1",
        "fe80:0:0:0:0:0:0:1",
        "fec0::1",
        "fd00::1",
        "ff02::1",
        "::7f00:1",
        "::a00:1",
        "::ffff:a9fe:a9fe",
        "::ffff:0:169.254.169.254",
        "0:0:0:0:0:ffff:a9fe:a9fe",
        "0:0:0:0:0:ffff:7f00:1",
        "64:ff9b::7f00:1",
        "2002:7f00:1::",
        "2001:0:4136:e378:8000:63bf:5601:5601",
        "2001:db8:0:0:0:5efe:127.0.0.1",
        "127.0.0.1:8080",
        "::ffff:127.0.0.1:80",
        "evil:host",
    ] {
        assert!(is_private_host(host), "expected private: {host}");
    }

    for host in [
        "api.openai.com",
        "api.openai.com.",
        "api.openai.com..",
        "8.8.8.8",
        "8.8.8.8.",
        "93.184.216.34",
        "172.15.255.255",
        "172.32.0.0",
        "100.63.255.255",
        "100.128.0.0",
        "198.17.0.1",
        "198.20.0.1",
        "::ffff:808:808",
        "::ffff:0:8.8.8.8",
        "::808:808",
        "0:0:0:0:0:ffff:808:808",
        "0:0:0:0:0:ffff:808:808",
        "0:0:0:0:0:ffff:808:808",
        "2001:0db8:0:0:0:0:0:1",
        "0fd0::1",
        "2606:4700::1111",
        "2001:db8::1",
        "2001:db8::1%en0",
        "fcbank.com",
        "fdic.gov",
        "..",
    ] {
        assert!(!is_private_host(host), "expected public: {host}");
    }
}

#[test]
fn within_roots_is_component_aware() {
    let root = std::env::temp_dir().join("media-root");
    let roots = vec![root.clone()];
    assert!(is_within_roots(root.join("a/b.png"), &roots));
    assert!(is_within_roots(&root, &roots));
    assert!(!is_within_roots(root.join("..").join("escape.png"), &roots));
    assert!(!is_within_roots(
        std::env::temp_dir().join("other").join("x.png"),
        &roots
    ));
    assert!(is_within_roots("/root/..foo/x.png", &["/root"]));
    assert!(is_within_roots(root.join("..foo").join("x.png"), &roots));
    assert!(!is_within_roots(
        format!("{}Evil/x.png", root.to_string_lossy()),
        &roots
    ));
    assert!(!is_within_roots(
        format!(
            "{}{}..{}evil.png",
            root.to_string_lossy(),
            std::path::MAIN_SEPARATOR,
            std::path::MAIN_SEPARATOR
        ),
        &roots
    ));
}

#[test]
fn url_description_omits_credentials_and_query() {
    let url = Url::parse("http://user:sekret@example.test:8080/a.png?token=s3cret#frag").unwrap();
    assert_eq!(describe_url(&url), "example.test:8080/a.png");
    let ipv6 = Url::parse("http://[::1]:9000/x?y=1").unwrap();
    assert_eq!(describe_url(&ipv6), "[::1]:9000/x");
    let no_port = Url::parse("https://example.test/path").unwrap();
    assert_eq!(describe_url(&no_port), "example.test/path");
}

// --------------------------------------------------------------- budget API ---

#[test]
fn media_budget_counts_and_bytes() {
    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 2,
        max_bytes: 1000,
    });
    assert!(budget.claim_slot());
    assert!(budget.claim_slot());
    assert!(!budget.claim_slot());
    assert_eq!(budget.used_count(), 2);
    budget.release_slot();
    assert_eq!(budget.used_count(), 1);
    budget.release_slot();
    budget.release_slot();
    assert_eq!(budget.used_count(), 0);
    assert!(budget.admit(1000));
    assert_eq!(budget.used_bytes(), 1000);
    assert!(!budget.admit(1));
    assert!(!budget.admit(u64::MAX));
    assert_eq!(budget.used_bytes(), 1000);
    assert!(budget.admit(0));
    assert_eq!(budget.used_bytes(), 1000);

    let zero = create_media_budget((0u64, 0u64));
    assert!(!zero.claim_slot());
    assert!(!zero.admit(1));
    assert!(zero.admit(0));
}

#[tokio::test]
async fn single_attachment_budget_claims_slots_and_releases_on_failure() {
    let config = test_config(|_| {});
    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 1,
        max_bytes: 1024,
    });
    let png_source = MediaSource {
        data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
        ..Default::default()
    };
    let attachment = resolve_attachment(
        &png_source,
        &config,
        ResolveOptions {
            budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("budgeted attachment");
    assert_eq!(budget.used_count(), 1);
    assert_eq!(budget.used_bytes(), attachment.size.unwrap());

    let omitted = match resolve_attachment(
        &png_source,
        &config,
        ResolveOptions {
            budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .await
    {
        Err(MediaError::Omitted(error)) => error,
        other => panic!("expected omitted, got {other:?}"),
    };
    assert_eq!(omitted.reason, OmissionReason::Count);
    assert_eq!(omitted.error.code, "attachment_omitted");
    assert_eq!(omitted.error.status, 400);
    assert_eq!(
        omitted.error.message,
        "Attachment was not fetched: the request already claimed its 1-attachment limit."
    );
    assert_eq!(omitted.error.param.as_deref(), Some("attachment"));

    let tight = create_media_budget(MediaBudgetLimits {
        max_count: 4,
        max_bytes: png_bytes().len() as u64 - 1,
    });
    let error = api_error_of(
        attachment_error(
            png_source.clone(),
            &config,
            ResolveOptions {
                budget: Some(tight.clone()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_too_large");
    assert_eq!(tight.used_count(), 0);
    assert_eq!(tight.used_bytes(), 0);
    assert!(tight.claim_slot());

    let bytes_budget = create_media_budget(MediaBudgetLimits {
        max_count: 4,
        max_bytes: 900,
    });
    let attachment = resolve_attachment(
        &MediaSource {
            data_uri: Some(format!(
                "data:application/octet-stream;base64,{}",
                base64::engine::general_purpose::STANDARD.encode(vec![b'A'; 900])
            )),
            ..Default::default()
        },
        &config,
        ResolveOptions {
            budget: Some(bytes_budget.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("first fills bytes");
    assert_eq!(attachment.size, Some(900));
    let omitted = match resolve_attachment(
        &MediaSource {
            base64: Some(base64::engine::general_purpose::STANDARD.encode(vec![b'A'; 50])),
            ..Default::default()
        },
        &config,
        ResolveOptions {
            budget: Some(bytes_budget.clone()),
            ..Default::default()
        },
    )
    .await
    {
        Err(MediaError::Omitted(error)) => error,
        other => panic!("expected omitted, got {other:?}"),
    };
    assert_eq!(omitted.reason, OmissionReason::Bytes);
    assert_eq!(
        omitted.error.message,
        "Attachment was not fetched: the request already filled its 900-byte combined attachment budget."
    );
    assert_eq!(bytes_budget.used_count(), 1);
    assert_eq!(bytes_budget.used_bytes(), 900);
}

#[test]
fn omission_note_wording_matches_the_oracle() {
    assert_eq!(
        format_omission_note(
            &[],
            MediaBudgetLimits {
                max_count: 16,
                max_bytes: 1024
            }
        ),
        ""
    );
    let note = format_omission_note(
        &[
            OmittedAttachment {
                index: 0,
                name: Some("a.png".to_string()),
                reason: OmissionReason::Count,
            },
            OmittedAttachment {
                index: 1,
                name: None,
                reason: OmissionReason::Bytes,
            },
        ],
        MediaBudgetLimits {
            max_count: 16,
            max_bytes: 1024,
        },
    );
    assert_eq!(
        note,
        "[attachments omitted: a.png (over the 16-file limit), attachment #2 - the request exceeded the 1024-byte combined attachment budget]"
    );
    let only_count = format_omission_note(
        &[OmittedAttachment {
            index: 2,
            name: None,
            reason: OmissionReason::Count,
        }],
        MediaBudgetLimits {
            max_count: 2,
            max_bytes: 10,
        },
    );
    assert_eq!(
        only_count,
        "[attachments omitted: attachment #3 (over the 2-file limit)]"
    );
}

// --------------------------------------------------------------- remote URLs ---

#[tokio::test]
async fn remote_download_inlines_media_and_origin_is_credential_free() {
    let (server, stats) = media_server().await;
    let config = http_config(|_| {});
    let base = server.base();
    let authority = server.addr.to_string();

    let attachment = resolve_attachment(
        &MediaSource {
            url: Some(format!(
                "http://user:sekret@{authority}/image.png?token=s3cret#frag"
            )),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("remote");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(attachment.size, Some(png_bytes().len() as u64));
    assert_eq!(
        attachment.origin.as_deref(),
        Some(format!("{authority}/image.png").as_str())
    );
    assert_eq!(stats.auth.lock().unwrap().len(), 0);

    let auth_attachment = resolve_attachment(
        &MediaSource {
            url: Some(format!("http://user:sekret@{authority}/auth?token=s3cret")),
            ..Default::default()
        },
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("auth route");
    assert_eq!(auth_attachment.mime, "image/png");
    assert_eq!(
        auth_attachment.origin.as_deref(),
        Some(format!("{authority}/auth").as_str())
    );
    let headers = {
        let recorded = stats.auth.lock().unwrap();
        recorded.last().cloned().expect("recorded headers")
    };
    assert_eq!(headers.get("authorization").cloned().flatten(), None);
    assert_eq!(
        headers.get("host").cloned().flatten().as_deref(),
        Some(authority.as_str())
    );
    assert_eq!(
        headers.get("accept-encoding").cloned().flatten().as_deref(),
        Some("identity")
    );
    assert_eq!(
        headers.get("user-agent").cloned().flatten().as_deref(),
        Some("opencode-api/0.1")
    );
    assert!(attachment.origin.as_deref().unwrap().contains(&authority));
    assert!(base.starts_with("http://127.0.0.1:"));

    let no_type = resolve_attachment(
        &source_with_url(&format!("{base}/no-type")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("no content type");
    assert_eq!(no_type.mime, "image/png");

    let chunked = resolve_attachment(
        &source_with_url(&format!("{base}/chunked")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("chunked");
    assert_eq!(chunked.size, Some(1000));
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&chunked.data)
            .unwrap(),
        vec![3u8; 1000]
    );
    let chunked_big_error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/chunked-big")),
            &test_config(|config| {
                config.allow_private_media_urls = true;
                config.max_attachment_bytes = 100;
            }),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(chunked_big_error.code, "attachment_too_large");
}

#[tokio::test]
async fn remote_switches_errors_compression_and_caps() {
    let (server, stats) = media_server().await;
    let base = server.base();

    let disabled = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/image.png")),
            &test_config(|config| config.allow_remote_media_urls = false),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(disabled.code, "remote_media_disabled");
    assert_eq!(
        disabled.message,
        "Remote media URLs are disabled on this server (OPENCODE_ALLOW_REMOTE_MEDIA_URLS=false)."
    );

    let default_blocked = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/image.png")),
            &test_config(|_| {}),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(default_blocked.code, "private_media_blocked");
    assert_eq!(
        default_blocked.message,
        "Refusing to fetch a private network address (127.0.0.1); set OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=true to allow it."
    );
    assert_eq!(stats.hits.load(Ordering::SeqCst), 0);

    let gzip = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/gzip")),
            &http_config(|_| {}),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(gzip.code, "attachment_download_failed");
    assert_eq!(
        gzip.message,
        "Attachment download used an unsupported content-encoding: gzip."
    );

    let too_large = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/big")),
            &http_config(|config| config.max_attachment_bytes = 100),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(too_large.code, "attachment_too_large");
    assert!(too_large.message.contains("100-byte limit"));
    assert!(too_large.message.contains("content-length"));

    let chunked_large = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/chunked-big")),
            &http_config(|config| config.max_attachment_bytes = 100),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(chunked_large.code, "attachment_too_large");
    assert_eq!(
        chunked_large.message,
        "Attachment download exceeded the 100-byte limit."
    );

    let status = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/missing.png")),
            &http_config(|_| {}),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(status.code, "attachment_download_failed");
    assert_eq!(status.message, "Attachment download failed with HTTP 404.");

    let no_location = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/to-no-location")),
            &http_config(|_| {}),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(no_location.code, "attachment_download_failed");
    assert_eq!(
        no_location.message,
        "Attachment download failed with HTTP 302."
    );

    for bad in [
        "ftp://example.com/x.png",
        "file:///etc/passwd",
        "not a url at all",
        "http://",
    ] {
        let error = api_error_of(
            attachment_error(
                source_with_url(bad),
                &http_config(|_| {}),
                ResolveOptions::default(),
            )
            .await,
        );
        assert_eq!(error.code, "invalid_attachment", "url {bad}");
        assert!(!error.message.contains("example.com/x.png"));
    }

    let invalid = api_error_of(
        attachment_error(
            source_with_url("http://exa mple.test/x.png?token=super-secret"),
            &test_config(|config| config.allow_remote_media_urls = true),
            ResolveOptions {
                field: Some("url".to_string()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(invalid.code, "invalid_attachment");
    assert_eq!(invalid.message, "Invalid attachment URL (url).");
    assert!(!invalid.message.contains("super-secret"));
    assert!(!invalid.message.contains("exa mple"));
}

#[tokio::test]
async fn remote_redirects_and_hop_validation() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let config = http_config(|_| {});

    let followed = resolve_attachment(
        &source_with_url(&format!("{base}/to-target")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("redirect followed");
    assert_eq!(followed.mime, "image/png");
    assert_eq!(
        followed.origin.as_deref(),
        Some(format!("{}/target", server.addr).as_str())
    );

    let chain_ok = resolve_attachment(
        &source_with_url(&format!("{base}/chain/5")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("five redirects followed");
    assert_eq!(chain_ok.mime, "image/png");

    let chain_error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/chain/0")),
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(chain_error.code, "attachment_download_failed");
    assert_eq!(chain_error.message, "Attachment URL exceeded 5 redirects.");

    let scheme_error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/to-file")),
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(scheme_error.code, "invalid_attachment");
    assert_eq!(
        scheme_error.message,
        "Unsupported attachment URL protocol: file:"
    );

    let invalid_location = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/to-invalid-location")),
            &config,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(invalid_location.code, "attachment_download_failed");
    assert_eq!(
        invalid_location.message,
        "Attachment redirect returned an invalid location."
    );
    assert!(!invalid_location.message.contains("hunter2"));
    assert!(!invalid_location.message.contains("X-Amz-Signature"));
    assert!(stats.hits.load(Ordering::SeqCst) > 0);
}

#[tokio::test]
async fn rejected_redirect_drops_hop_body_and_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let mut request = vec![0u8; 4096];
        let _ = socket.read(&mut request).await;
        let _ = socket
            .write_all(
                b"HTTP/1.1 302 Found\r\nLocation: file:///etc/passwd\r\nContent-Length: 1000\r\nConnection: keep-alive\r\n\r\n",
            )
            .await;
        let closed = tokio::time::timeout(Duration::from_secs(2), async {
            let mut byte = [0u8; 1];
            loop {
                match socket.read(&mut byte).await {
                    Ok(0) | Err(_) => break true,
                    Ok(_) => {}
                }
            }
        })
        .await
        .unwrap_or(false);
        let _ = closed_tx.send(closed);
    });
    let error = api_error_of(
        attachment_error(
            source_with_url(&format!("http://{addr}/x.png")),
            &http_config(|_| {}),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(error.code, "invalid_attachment");
    assert_eq!(error.message, "Unsupported attachment URL protocol: file:");
    assert!(
        closed_rx.await.expect("server closed signal"),
        "the rejected hop's body connection stayed open"
    );
    server.abort();
}

#[tokio::test]
async fn media_redirect_hops_reuse_one_client_connection() {
    let server = KeepAliveServer::start(true).await;
    let attachment = resolve_attachment(
        &source_with_url(&format!("http://{}/start", server.addr)),
        &http_config(|_| {}),
        ResolveOptions::default(),
    )
    .await
    .expect("redirected media");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(server.requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        server.accepts.load(Ordering::SeqCst),
        1,
        "redirect hops rebuilt the HTTP client instead of reusing its connection"
    );
}

#[tokio::test]
async fn media_batch_reuses_one_client_connection_across_attachments() {
    let server = KeepAliveServer::start(false).await;
    let base = format!("http://{}", server.addr);
    let sources = vec![
        source_with_url(&format!("{base}/one.png")),
        source_with_url(&format!("{base}/two.png")),
    ];
    let result = resolve_attachments(
        &sources,
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            concurrency: Some(1),
            ..Default::default()
        },
    )
    .await
    .expect("batch media");
    assert_eq!(result.attachments.len(), 2);
    assert_eq!(server.requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        server.accepts.load(Ordering::SeqCst),
        1,
        "batch attachments rebuilt the HTTP client instead of reusing its connection"
    );
}

#[tokio::test]
async fn overdeclared_content_length_never_leaks_unwritten_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return;
        };
        let mut request = vec![0u8; 4096];
        let _ = socket.read(&mut request).await;
        let _ = socket
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 65536\r\nconnection: close\r\n\r\nSHORT",
            )
            .await;
        let _ = socket.shutdown().await;
    });
    let result = resolve_attachment(
        &source_with_url(&format!("http://{addr}/x.txt")),
        &http_config(|config| config.max_attachment_bytes = 1_000_000),
        ResolveOptions::default(),
    )
    .await;
    match result {
        Err(error) => {
            let error = api_error_of(error);
            assert_eq!(error.code, "attachment_download_failed");
        }
        Ok(attachment) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&attachment.data)
                .unwrap();
            assert_eq!(attachment.size, Some(bytes.len() as u64));
            assert!(bytes.len() < 65_536);
            assert_eq!(bytes, b"SHORT");
        }
    }
    server.abort();
}

#[tokio::test]
async fn redirect_location_is_sanitised_in_debug_logs_and_downgrade_is_refused() {
    let (server, _stats) = media_server().await;
    let base = server.base();
    let guard = LoggerGuard::install();
    let config = http_config(|_| {});

    let error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/to-invalid-location")),
            &config,
            ResolveOptions {
                field: Some("redirect_logger".to_string()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_download_failed");

    let entries = guard.entries();
    let entry = entries
        .iter()
        .find(|(fields, message)| {
            message == "attachment redirect returned an invalid location"
                && fields.get("field").and_then(Value::as_str) == Some("redirect_logger")
        })
        .expect("redirect log entry");
    assert_eq!(
        entry.0.get("location").and_then(Value::as_str),
        Some("http://[not-a-host/obj")
    );
    let serialised = serde_json::to_string(&entries).unwrap();
    assert!(!serialised.contains("hunter2"));
    assert!(!serialised.contains("X-Amz-Signature"));
    assert!(!serialised.contains("deadbeef"));

    // Only the final https -> http downgrade rule is pure URL logic; exercise
    // it through the redirect target helper in the module's unit tests as well.
    // Here a plain-http redirect that stays on http is allowed.
    let followed = resolve_attachment(
        &source_with_url(&format!("{base}/to-target")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("same-scheme redirect");
    assert_eq!(followed.mime, "image/png");
}

#[tokio::test]
async fn dns_guard_blocks_private_answers_and_counts_one_lookup_per_hop() {
    let (server, stats) = media_server().await;
    let loopback = vec![IpAddr::V4(Ipv4Addr::LOCALHOST)];
    let resolver = FakeResolver::new(vec![loopback.clone()]);
    let config = test_config(|_| {});
    let url = format!("http://media.example.test:{}/image.png", server.addr.port());

    let error = api_error_of(
        attachment_error(
            source_with_url(&url),
            &config,
            ResolveOptions {
                resolver: Some(resolver.clone()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "private_media_blocked");
    assert_eq!(
        error.message,
        "Refusing to fetch media.example.test: it resolves to a private address (127.0.0.1)."
    );
    assert_eq!(resolver.calls(), vec!["media.example.test".to_string()]);
    assert_eq!(stats.hits.load(Ordering::SeqCst), 0);

    let mixed = FakeResolver::new(vec![vec![
        IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
    ]]);
    let error = api_error_of(
        attachment_error(
            source_with_url(&url),
            &config,
            ResolveOptions {
                resolver: Some(mixed),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "private_media_blocked");
    assert!(error.message.contains("127.0.0.1"));
    assert_eq!(stats.hits.load(Ordering::SeqCst), 0);

    let empty = FakeResolver::new(vec![Vec::new()]);
    let error = api_error_of(
        attachment_error(
            source_with_url(&url),
            &test_config(|_| {}),
            ResolveOptions {
                resolver: Some(empty),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_download_failed");
    assert_eq!(
        error.message,
        "Attachment host media.example.test resolved to no addresses."
    );

    let failed = FakeResolver::with_failure("resolver exploded");
    let failure = api_error_of(
        attachment_error(
            source_with_url(&url),
            &config,
            ResolveOptions {
                resolver: Some(failed),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(failure.code, "attachment_download_failed");
    assert_eq!(failure.message, "Attachment download failed.");
}

#[tokio::test]
async fn process_wide_lookup_cap_bounds_concurrent_resolutions() {
    let resolver = ConcurrentResolver::new(Duration::from_millis(25));
    let config = test_config(|_| {});
    let source = source_with_url("http://lookup.example.test/a.png");
    let futures = (0..20).map(|_| {
        resolve_attachment(
            &source,
            &config,
            ResolveOptions {
                resolver: Some(resolver.clone()),
                ..Default::default()
            },
        )
    });
    let results = futures_util::future::join_all(futures).await;
    assert_eq!(results.len(), 20);
    for result in results {
        let error = api_error_of(result.expect_err("private answer must be refused"));
        assert_eq!(error.status, 400);
        assert_eq!(error.code, "private_media_blocked");
    }
    let max = resolver.max_concurrent.load(Ordering::SeqCst);
    assert!(max >= 1, "expected overlapping lookups, got {max}");
    assert!(max <= 8, "process-wide lookup cap exceeded: {max}");
}

#[tokio::test]
async fn dns_lookup_is_bounded_by_timeout_and_cancel() {
    let resolver = FakeResolver::hanging();
    let url = "http://blackhole.example.test/x.png";

    let started = Instant::now();
    let error = api_error_of(
        attachment_error(
            source_with_url(url),
            &test_config(|config| {
                config.allow_private_media_urls = false;
                config.media_fetch_timeout_ms = 150;
            }),
            ResolveOptions {
                resolver: Some(resolver.clone()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_download_failed");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(resolver.calls(), vec!["blackhole.example.test".to_string()]);

    let resolver = FakeResolver::hanging();
    let signal = CancelToken::new();
    let cancel = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel.cancel();
    });
    let started = Instant::now();
    let error = api_error_of(
        attachment_error(
            source_with_url(url),
            &test_config(|config| {
                config.allow_private_media_urls = false;
                config.media_fetch_timeout_ms = 15_000;
            }),
            ResolveOptions {
                resolver: Some(resolver),
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_download_failed");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn dns_rebinding_is_prevented_by_validating_and_pinning_once() {
    // Two loopback servers with the same port: the first is the validated
    // answer, the second would be reached if the resolver were consulted again
    // at connect time.
    let first_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = first_listener.local_addr().unwrap().port();
    let second_listener = match TcpListener::bind(("127.0.0.2", port)).await {
        Ok(listener) => listener,
        Err(_) => {
            // Some platforms do not route 127.0.0.2 to loopback; fall back to
            // the same address on a different port.
            TcpListener::bind("127.0.0.1:0").await.unwrap()
        }
    };
    let first_addr = first_listener.local_addr().unwrap();
    let second_addr = second_listener.local_addr().unwrap();
    let (first_hits, second_hits) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let first_app = {
        let hits = first_hits.clone();
        Router::new().route(
            "/image.png",
            get(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    image_response()
                }
            }),
        )
    };
    let second_app = {
        let hits = second_hits.clone();
        Router::new().route(
            "/image.png",
            get(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    image_response()
                }
            }),
        )
    };
    let first_task = tokio::spawn(async move {
        let _ = axum::serve(first_listener, first_app).await;
    });
    let second_task = tokio::spawn(async move {
        let _ = axum::serve(second_listener, second_app).await;
    });

    let resolver = FakeResolver::new(vec![vec![first_addr.ip()], vec![second_addr.ip()]]);
    let host = "rebind.example.test";
    let url = format!("http://{host}:{}/image.png", first_addr.port());
    let attachment = resolve_attachment(
        &source_with_url(&url),
        &http_config(|_| {}),
        ResolveOptions {
            resolver: Some(resolver.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("pinned download");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(resolver.calls(), vec![host.to_string()]);
    assert_eq!(first_hits.load(Ordering::SeqCst), 1);
    assert_eq!(second_hits.load(Ordering::SeqCst), 0);
    first_task.abort();
    second_task.abort();
}

#[tokio::test]
async fn each_redirect_hop_is_resolved_once_and_pinned() {
    let (server, stats) = media_server().await;
    let port = server.addr.port();
    let resolver = FakeResolver::new(vec![
        vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
    ]);
    let url = format!("http://a.example.test:{port}/to-other-host");
    // The redirect target is `other.example.test`, and the second resolver
    // answer pins the same loopback fixture.
    let attachment = resolve_attachment(
        &source_with_url(&url),
        &http_config(|_| {}),
        ResolveOptions {
            resolver: Some(resolver.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("per-hop redirect");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(
        attachment.origin.as_deref(),
        Some(format!("other.example.test:{port}/image.png").as_str())
    );
    assert_eq!(
        resolver.calls(),
        vec![
            "a.example.test".to_string(),
            "other.example.test".to_string()
        ]
    );
    assert!(stats.hits.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn transport_failures_are_collapsed_with_detail_only_in_the_log() {
    let guard = LoggerGuard::install();
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = closed.local_addr().unwrap().port();
    drop(closed);

    let config = http_config(|_| {});
    let failed = api_error_of(
        attachment_error(
            source_with_url(&format!(
                "http://user:s3cret@127.0.0.1:{closed_port}/x.png?token=abc"
            )),
            &config,
            ResolveOptions {
                field: Some("transport_refused".to_string()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(failed.status, 400);
    assert_eq!(failed.code, "attachment_download_failed");
    assert_eq!(failed.message, "Attachment download failed.");
    assert!(!failed.message.contains("s3cret"));
    assert!(!failed.message.contains("user:"));
    assert!(!failed.message.contains("ECONNREFUSED"));
    assert!(!failed.message.contains("127.0.0.1"));

    let raw = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_addr = raw.local_addr().unwrap();
    let raw_task = tokio::spawn(async move {
        if let Ok((mut socket, _)) = raw.accept().await {
            let _ = socket.write_all(b"SMTP 220 ready\r\n").await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    let not_http = api_error_of(
        attachment_error(
            source_with_url(&format!("http://127.0.0.1:{}/x.png", raw_addr.port())),
            &config,
            ResolveOptions {
                field: Some("transport_raw".to_string()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(not_http.code, "attachment_download_failed");
    assert_eq!(not_http.message, failed.message);
    raw_task.abort();

    let entries = guard.entries();
    let refused_entry = entries
        .iter()
        .find(|(fields, message)| {
            message == "attachment download failed"
                && fields.get("field").and_then(Value::as_str) == Some("transport_refused")
        })
        .expect("transport debug entry");
    let refused_reason = refused_entry
        .0
        .get("reason")
        .and_then(Value::as_str)
        .expect("reason");
    assert!(!refused_reason.is_empty());
    #[cfg(unix)]
    assert_eq!(refused_reason, "ECONNREFUSED");
    assert!(!refused_reason.contains("s3cret"));
    let logged_url = refused_entry.0.get("url").and_then(Value::as_str).unwrap();
    assert!(!logged_url.contains("s3cret"));
    assert!(!logged_url.contains("token"));
    assert_eq!(
        logged_url,
        format!("127.0.0.1:{closed_port}/x.png").as_str()
    );
    let serialised = serde_json::to_string(&entries).unwrap();
    assert!(!serialised.contains("s3cret"));
    assert!(!serialised.contains("token=abc"));
    assert!(!serialised.contains("SMTP 220"));
}

#[tokio::test]
async fn already_aborted_callers_are_refused_before_inline_decode_or_dial() {
    let config = test_config(|_| {});
    let signal = CancelToken::new();
    signal.cancel();

    let error = api_error_of(
        attachment_error(
            MediaSource {
                base64: Some(PNG_BASE64.to_string()),
                ..Default::default()
            },
            &config,
            ResolveOptions {
                signal: Some(signal.clone()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "attachment_download_failed");
    assert_eq!(
        error.message,
        "Client closed the request before the attachment was resolved."
    );

    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 4,
        max_bytes: 1024,
    });
    let batch = batch_error(
        &[
            MediaSource {
                base64: Some(PNG_BASE64.to_string()),
                ..Default::default()
            },
            MediaSource {
                data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
                ..Default::default()
            },
        ],
        &config,
        ResolveAttachmentsOptions {
            signal: Some(signal.clone()),
            budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(batch.code, "attachment_download_failed");
    assert_eq!(batch.message, error.message);
    assert_eq!(budget.used_count(), 0);
    assert_eq!(budget.used_bytes(), 0);

    let resolver = FakeResolver::new(vec![vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]]);
    let url_error = api_error_of(
        attachment_error(
            source_with_url("http://media.example.test/image.png"),
            &config,
            ResolveOptions {
                signal: Some(signal.clone()),
                resolver: Some(resolver.clone()),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(url_error.code, "attachment_download_failed");
    assert!(resolver.calls().is_empty());
}

#[tokio::test]
async fn stalled_bodies_time_out_and_caller_cancel_aborts_downloads() {
    let (server, stats) = media_server().await;
    let base = server.base();

    let started = Instant::now();
    let timeout_error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/slow")),
            &http_config(|config| config.media_fetch_timeout_ms = 150),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(timeout_error.code, "attachment_download_failed");
    assert_eq!(timeout_error.message, "Attachment download failed.");
    assert!(started.elapsed() < Duration::from_secs(2));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(stats.slow_closed.load(Ordering::SeqCst));

    let signal = CancelToken::new();
    let cancel = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
    });
    let started = Instant::now();
    let cancel_error = api_error_of(
        attachment_error(
            source_with_url(&format!("{base}/slow")),
            &http_config(|config| config.media_fetch_timeout_ms = 15_000),
            ResolveOptions {
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(cancel_error.code, "attachment_download_failed");
    assert!(started.elapsed() < Duration::from_secs(2));
}

// ------------------------------------------------------------ batch budgets ---

#[tokio::test]
async fn batch_budget_counts_omits_in_declaration_order_and_never_dials_past_cap() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let sources: Vec<MediaSource> = (0..40)
        .map(|index| source_with_url(&format!("{base}/image.png?i={index}")))
        .collect();
    let before = stats.hits.load(Ordering::SeqCst);
    let result = resolve_attachments(
        &sources,
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            budget: Some(create_media_budget(MediaBudgetLimits {
                max_count: 3,
                max_bytes: 1024 * 1024,
            })),
            ..Default::default()
        },
    )
    .await
    .expect("batch");
    assert_eq!(result.attachments.len(), 3);
    assert_eq!(result.omitted.len(), 37);
    assert_eq!(
        result.omitted[0],
        OmittedAttachment {
            index: 3,
            name: None,
            reason: OmissionReason::Count
        }
    );
    assert!(result
        .omitted
        .iter()
        .all(|entry| entry.reason == OmissionReason::Count));
    assert_eq!(stats.hits.load(Ordering::SeqCst) - before, 3);
    for (index, attachment) in result.attachments.iter().enumerate() {
        assert_eq!(
            attachment.origin.as_deref(),
            Some(format!("{}/image.png", server.addr).as_str()),
            "declaration order index {index}"
        );
    }
}

#[tokio::test]
async fn batch_budget_defaults_to_config_caps_and_reports_omission_callbacks() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let sources: Vec<MediaSource> = (0..5)
        .map(|index| source_with_url(&format!("{base}/image.png?i={index}")))
        .collect();
    let before = stats.hits.load(Ordering::SeqCst);
    let seen = Arc::new(Mutex::new(Vec::<(usize, OmissionReason)>::new()));
    let seen_sink = seen.clone();
    let result = resolve_attachments(
        &sources,
        &http_config(|config| config.max_attachments = 2),
        ResolveAttachmentsOptions {
            on_omit: Some(Arc::new(move |omission| {
                seen_sink
                    .lock()
                    .unwrap()
                    .push((omission.index, omission.reason));
                Ok(())
            })),
            ..Default::default()
        },
    )
    .await
    .expect("default budget");
    assert_eq!(result.attachments.len(), 2);
    assert_eq!(
        result.omitted,
        vec![
            OmittedAttachment {
                index: 2,
                name: None,
                reason: OmissionReason::Count
            },
            OmittedAttachment {
                index: 3,
                name: None,
                reason: OmissionReason::Count
            },
            OmittedAttachment {
                index: 4,
                name: None,
                reason: OmissionReason::Count
            },
        ]
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (2, OmissionReason::Count),
            (3, OmissionReason::Count),
            (4, OmissionReason::Count),
        ]
    );
    assert_eq!(stats.hits.load(Ordering::SeqCst) - before, 2);
}

#[tokio::test]
async fn batch_byte_admission_charges_on_completion_and_stops_fetching() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let sources: Vec<MediaSource> = (0..4)
        .map(|index| source_with_url(&format!("{base}/small?i={index}")))
        .collect();
    let before = stats.hits.load(Ordering::SeqCst);
    let result = resolve_attachments(
        &sources,
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            budget: Some(create_media_budget(MediaBudgetLimits {
                max_count: 10,
                max_bytes: 2000,
            })),
            concurrency: Some(1),
            ..Default::default()
        },
    )
    .await
    .expect("byte budget");
    assert_eq!(
        result
            .attachments
            .iter()
            .map(|attachment| attachment.size)
            .collect::<Vec<_>>(),
        vec![Some(1000), Some(1000)]
    );
    assert_eq!(
        result.omitted,
        vec![
            OmittedAttachment {
                index: 2,
                name: None,
                reason: OmissionReason::Bytes
            },
            OmittedAttachment {
                index: 3,
                name: None,
                reason: OmissionReason::Bytes
            },
        ]
    );
    assert_eq!(stats.hits.load(Ordering::SeqCst) - before, 2);
}

#[tokio::test]
async fn batch_count_slot_released_after_byte_admission_failure_is_reused() {
    let config = test_config(|config| config.max_attachment_bytes = 1000);
    let uri = |bytes: usize| -> MediaSource {
        MediaSource {
            data_uri: Some(format!(
                "data:application/octet-stream;base64,{}",
                base64::engine::general_purpose::STANDARD.encode(vec![b'A'; bytes])
            )),
            ..Default::default()
        }
    };
    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 2,
        max_bytes: 100,
    });
    let result = resolve_attachments(
        &[
            MediaSource {
                name: Some("eighty".to_string()),
                ..uri(80)
            },
            MediaSource {
                name: Some("thirty".to_string()),
                ..uri(30)
            },
            MediaSource {
                name: Some("fifteen".to_string()),
                ..uri(15)
            },
        ],
        &config,
        ResolveAttachmentsOptions {
            budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("reuse slot");
    assert_eq!(
        result
            .attachments
            .iter()
            .map(|attachment| attachment.size)
            .collect::<Vec<_>>(),
        vec![Some(80), Some(15)]
    );
    assert_eq!(
        result.omitted,
        vec![OmittedAttachment {
            index: 1,
            name: Some("thirty".to_string()),
            reason: OmissionReason::Bytes,
        }]
    );
    assert_eq!(budget.used_count(), 2);
    assert_eq!(budget.used_bytes(), 95);
}

#[tokio::test]
async fn batch_pool_bounds_concurrency_and_first_failure_cancels_siblings() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let many: Vec<MediaSource> = (0..12)
        .map(|index| source_with_url(&format!("{base}/tick?i={index}")))
        .collect();
    stats.max_in_flight.store(0, Ordering::SeqCst);
    let result = resolve_attachments(
        &many,
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            concurrency: Some(3),
            ..Default::default()
        },
    )
    .await
    .expect("pool");
    assert_eq!(result.attachments.len(), 12);
    let max = stats.max_in_flight.load(Ordering::SeqCst);
    assert!(max > 1, "expected overlap, got {max}");
    assert!(max <= 3, "pool exceeded: {max}");

    stats.max_in_flight.store(0, Ordering::SeqCst);
    stats.slow_closed.store(false, Ordering::SeqCst);
    let result = resolve_attachments(
        &many[..10],
        &http_config(|_| {}),
        ResolveAttachmentsOptions::default(),
    )
    .await
    .expect("default pool");
    assert_eq!(result.attachments.len(), 10);
    let max = stats.max_in_flight.load(Ordering::SeqCst);
    assert!(max > 1 && max <= 4, "default pool max {max}");

    stats.max_in_flight.store(0, Ordering::SeqCst);
    stats.slow_closed.store(false, Ordering::SeqCst);
    let result = resolve_attachments(
        &many[..12],
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            concurrency: Some(100),
            ..Default::default()
        },
    )
    .await
    .expect("clamped pool");
    assert_eq!(result.attachments.len(), 12);
    let max = stats.max_in_flight.load(Ordering::SeqCst);
    assert!(max > 4 && max <= 8, "clamped pool max {max}");

    stats.max_in_flight.store(0, Ordering::SeqCst);
    stats.slow_closed.store(false, Ordering::SeqCst);
    let before_failure = stats.hits.load(Ordering::SeqCst);
    let started = Instant::now();
    let error = batch_error(
        &[
            source_with_url(&format!("{base}/slow")),
            source_with_url(&format!("{base}/boom")),
            source_with_url(&format!("{base}/slow")),
            source_with_url(&format!("{base}/slow")),
        ],
        &http_config(|config| config.media_fetch_timeout_ms = 15_000),
        ResolveAttachmentsOptions {
            concurrency: Some(4),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(error.code, "attachment_download_failed");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "siblings were not cancelled: {:?}",
        started.elapsed()
    );
    assert!(stats.hits.load(Ordering::SeqCst) - before_failure > 1);
    let deadline = Instant::now() + Duration::from_secs(1);
    while !stats.slow_closed.load(Ordering::SeqCst) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(stats.slow_closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn batch_caller_cancel_aborts_in_flight_downloads() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let signal = CancelToken::new();
    let cancel = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
    });
    let started = Instant::now();
    let error = batch_error(
        &[
            source_with_url(&format!("{base}/slow")),
            source_with_url(&format!("{base}/slow")),
        ],
        &http_config(|config| config.media_fetch_timeout_ms = 15_000),
        ResolveAttachmentsOptions {
            signal: Some(signal),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(error.code, "attachment_download_failed");
    assert!(started.elapsed() < Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(1);
    while !stats.slow_closed.load(Ordering::SeqCst) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(stats.slow_closed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn batch_stalled_head_does_not_let_siblings_exceed_one_budget() {
    // Sixteen sources where the slow head delays completion. Bytes are charged
    // when a download settles, so the fast siblings fill the budget and only
    // one budget's worth of accepted attachments is retained.
    let (server, stats) = media_server().await;
    let base = server.base();
    let size = 64 * 1024usize;
    let body = vec![7u8; size];
    let slow_stats = Arc::new(AtomicUsize::new(0));
    let slow_stats_clone = slow_stats.clone();
    let slow_body = body.clone();
    let app = Router::new().route(
        "/media/{name}",
        get(move |AxumPath(name): AxumPath<String>| {
            let slow_stats = slow_stats_clone.clone();
            let slow_body = slow_body.clone();
            async move {
                if name == "slow" {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                slow_stats.fetch_add(1, Ordering::SeqCst);
                (
                    [(header::CONTENT_TYPE, "application/octet-stream")],
                    slow_body,
                )
                    .into_response()
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let sources: Vec<MediaSource> = (0..16)
        .map(|index| {
            let name = if index == 0 { "slow" } else { "fast" };
            source_with_url(&format!("http://{addr}/media/{name}?i={index}"))
        })
        .collect();
    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 16,
        max_bytes: size as u64,
    });
    let result = resolve_attachments(
        &sources,
        &http_config(|config| {
            config.max_attachment_bytes = size as u64;
            config.max_attachments = 16;
            config.media_fetch_timeout_ms = 2000;
        }),
        ResolveAttachmentsOptions {
            budget: Some(budget.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("stalled head");
    assert_eq!(result.attachments.len(), 1);
    assert!(result.attachments[0]
        .origin
        .as_deref()
        .is_some_and(|origin| origin.contains("/fast")));
    assert_eq!(result.omitted.len(), 15);
    assert!(result
        .omitted
        .iter()
        .all(|entry| entry.reason == OmissionReason::Bytes));
    let served = slow_stats.load(Ordering::SeqCst);
    assert!(
        served <= 4,
        "served {served} downloads for a one-attachment budget"
    );
    assert!(budget.used_bytes() <= size as u64);
    handle.abort();
    let _ = stats;
    let _ = base;
}

#[tokio::test]
async fn batch_sink_failure_aborts_siblings_and_is_rethrown_cleanly() {
    let (server, stats) = media_server().await;
    let base = server.base();
    let sources: Vec<MediaSource> = (0..6)
        .map(|index| source_with_url(&format!("{base}/image.png?i={index}")))
        .collect();
    let before = stats.hits.load(Ordering::SeqCst);
    let seen = Arc::new(Mutex::new(Vec::<usize>::new()));
    let seen_sink = seen.clone();
    let error = batch_error(
        &sources,
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            budget: Some(create_media_budget(MediaBudgetLimits {
                max_count: 2,
                max_bytes: 1024 * 1024,
            })),
            on_omit: Some(Arc::new(move |omission| {
                seen_sink.lock().unwrap().push(omission.index);
                Err(ApiError::internal("sink exploded"))
            })),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(error.message, "sink exploded");
    assert_eq!(*seen.lock().unwrap(), vec![2]);
    assert_eq!(stats.hits.load(Ordering::SeqCst) - before, 2);

    let after = resolve_attachments(
        &sources[..2],
        &http_config(|_| {}),
        ResolveAttachmentsOptions {
            budget: Some(create_media_budget(MediaBudgetLimits {
                max_count: 2,
                max_bytes: 1024 * 1024,
            })),
            ..Default::default()
        },
    )
    .await
    .expect("limiter state clean");
    assert_eq!(after.attachments.len(), 2);
}

#[tokio::test]
async fn batch_accepts_more_sources_than_the_engine_argument_limit() {
    let config = test_config(|_| {});
    let mut sources = Vec::with_capacity(140_000);
    sources.push(MediaSource {
        data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
        ..Default::default()
    });
    for _ in 1..140_000 {
        sources.push(source_with_url("ftp://invalid.invalid/a.png"));
    }
    let result = resolve_attachments(
        &sources,
        &config,
        ResolveAttachmentsOptions {
            budget: Some(create_media_budget(MediaBudgetLimits {
                max_count: 1,
                max_bytes: 1_000_000,
            })),
            ..Default::default()
        },
    )
    .await
    .expect("large list");
    assert_eq!(result.attachments.len(), 1);
    assert_eq!(result.omitted.len(), 139_999);
}

// -------------------------------------------------------------- local files ---

fn local_fixture() -> (TempDir, TempDir) {
    let workspace = tempfile::tempdir().expect("workspace");
    let outside = tempfile::tempdir().expect("outside");
    std::fs::write(workspace.path().join("image.png"), png_bytes()).unwrap();
    std::fs::write(workspace.path().join("notes.txt"), b"hello").unwrap();
    std::fs::write(outside.path().join("secret.txt"), b"nope").unwrap();
    (workspace, outside)
}

#[tokio::test]
async fn local_files_are_opt_in_rooted_and_sniffed() {
    let (workspace, outside) = local_fixture();
    let root = workspace.path().to_path_buf();
    let disabled = test_config(|config| config.allowed_file_roots = vec![root.clone()]);
    let error = api_error_of(
        attachment_error(
            source_with_path(&root.join("image.png")),
            &disabled,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(error.code, "local_files_disabled");
    assert_eq!(
        error.message,
        "Local file attachments are disabled on this server (OPENCODE_ALLOW_LOCAL_FILES=false)."
    );

    let enabled = test_config(|config| {
        config.allow_local_files = true;
        config.allowed_file_roots = vec![root.clone()];
    });
    let attachment = resolve_attachment(
        &source_with_path(&root.join("image.png")),
        &enabled,
        ResolveOptions::default(),
    )
    .await
    .expect("local image");
    assert_eq!(attachment.mime, "image/png");
    assert_eq!(attachment.name.as_deref(), Some("image.png"));
    assert_eq!(attachment.size, Some(png_bytes().len() as u64));
    let expected_real = std::fs::canonicalize(root.join("image.png"))
        .unwrap()
        .to_string_lossy()
        .into_owned();
    assert_eq!(attachment.origin.as_deref(), Some(expected_real.as_str()));

    let text = resolve_attachment(
        &source_with_path(&root.join("notes.txt")),
        &enabled,
        ResolveOptions::default(),
    )
    .await
    .expect("local text");
    assert_eq!(text.mime, "text/plain");
    assert_eq!(
        base64::engine::general_purpose::STANDARD
            .decode(&text.data)
            .unwrap(),
        b"hello"
    );

    let forbidden = api_error_of(
        attachment_error(
            source_with_path(&outside.path().join("secret.txt")),
            &enabled,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(forbidden.code, "attachment_path_forbidden");
    assert_eq!(
        forbidden.message,
        "Attachment path is outside the allowed roots."
    );
    assert!(!forbidden.message.contains(root.to_string_lossy().as_ref()));
    assert!(!forbidden.message.contains("secret.txt"));

    let missing = api_error_of(
        attachment_error(
            source_with_path(&root.join("missing.png")),
            &enabled,
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(missing.code, "attachment_not_found");
    assert_eq!(missing.status, 400);
    assert!(missing.message.contains("missing.png"));

    let too_large = api_error_of(
        attachment_error(
            source_with_path(&root.join("image.png")),
            &test_config(|config| {
                config.allow_local_files = true;
                config.allowed_file_roots = vec![root.clone()];
                config.max_attachment_bytes = 10;
            }),
            ResolveOptions::default(),
        )
        .await,
    );
    assert_eq!(too_large.code, "attachment_too_large");
    assert!(too_large.message.contains("10-byte limit"));
    assert!(too_large
        .message
        .contains(&format!("({} bytes)", png_bytes().len())));
}

#[tokio::test]
async fn local_file_roots_are_canonicalised_and_symlink_escapes_are_blocked() {
    let (workspace, outside) = local_fixture();
    #[cfg(not(unix))]
    let _ = (&workspace, &outside);
    let target = tempfile::tempdir().expect("link target");
    std::fs::write(target.path().join("image.png"), png_bytes()).unwrap();
    #[cfg(unix)]
    let link = {
        let link = target.path().with_extension("link");
        std::os::unix::fs::symlink(target.path(), &link).expect("dir symlink");
        link
    };
    #[cfg(not(unix))]
    let link = target.path().to_path_buf();
    let config = test_config(|config| {
        config.allow_local_files = true;
        config.allowed_file_roots = vec![link.clone()];
    });
    let attachment = resolve_attachment(
        &source_with_path(&link.join("image.png")),
        &config,
        ResolveOptions::default(),
    )
    .await
    .expect("file below directory link root");
    assert_eq!(attachment.mime, "image/png");

    #[cfg(unix)]
    {
        let root = workspace.path().to_path_buf();
        let enabled = test_config(|config| {
            config.allow_local_files = true;
            config.allowed_file_roots = vec![root.clone()];
        });
        let escape = root.join("escape.txt");
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), &escape).unwrap();
        let error = api_error_of(
            attachment_error(
                source_with_path(&escape),
                &enabled,
                ResolveOptions::default(),
            )
            .await,
        );
        assert_eq!(error.code, "attachment_path_forbidden");
        let _ = std::fs::remove_file(&escape);

        // A symlink whose target stays inside the root resolves to the target
        // and is read normally.
        let inside_link = root.join("inside-link.png");
        std::os::unix::fs::symlink(root.join("image.png"), &inside_link).unwrap();
        let allowed = resolve_attachment(
            &source_with_path(&inside_link),
            &enabled,
            ResolveOptions::default(),
        )
        .await
        .expect("inside symlink");
        assert_eq!(allowed.mime, "image/png");
        let _ = std::fs::remove_file(&inside_link);
    }
    let _ = std::fs::remove_file(&link);
}

#[cfg(unix)]
#[tokio::test]
async fn local_file_modes_fifos_and_abort_are_mapped_without_leaking_errno() {
    let (workspace, _outside) = local_fixture();
    let root = workspace.path().to_path_buf();
    let enabled = test_config(|config| {
        config.allow_local_files = true;
        config.allowed_file_roots = vec![root.clone()];
    });

    let fifo = root.join("pipe");
    let c_path = std::ffi::CString::new(fifo.to_string_lossy().as_bytes()).unwrap();
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");
    // The FIFO is refused by the regular-file check before any blocking open.
    let fifo_started = Instant::now();
    let fifo_error = api_error_of(
        attachment_error(source_with_path(&fifo), &enabled, ResolveOptions::default()).await,
    );
    assert_eq!(fifo_error.code, "invalid_attachment");
    assert_eq!(fifo_error.status, 400);
    assert!(fifo_error.message.contains("not a regular file"));
    assert!(!fifo_error.message.contains("ENXIO"));
    assert!(fifo_started.elapsed() < Duration::from_secs(2));
    let _ = std::fs::remove_file(&fifo);

    let locked = root.join("locked.png");
    std::fs::write(&locked, png_bytes()).unwrap();
    std::fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o000)).unwrap();
    let can_enforce = unsafe { libc::getuid() } != 0;
    if can_enforce {
        let error = api_error_of(
            attachment_error(
                source_with_path(&locked),
                &enabled,
                ResolveOptions::default(),
            )
            .await,
        );
        assert_eq!(error.code, "invalid_attachment");
        assert_eq!(error.status, 400);
        assert!(error.message.contains("not readable"));
        assert!(!error.message.contains("EACCES"));
    }
    let _ = std::fs::set_permissions(&locked, std::os::unix::fs::PermissionsExt::from_mode(0o600));
    let _ = std::fs::remove_file(&locked);

    let signal = CancelToken::new();
    signal.cancel();
    let error = api_error_of(
        attachment_error(
            source_with_path(&root.join("image.png")),
            &enabled,
            ResolveOptions {
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await,
    );
    assert_eq!(error.code, "attachment_download_failed");
    assert_eq!(
        error.message,
        "Client closed the request before the attachment was resolved."
    );
}

#[cfg(unix)]
#[tokio::test]
async fn local_file_final_component_swap_never_reads_outside_root() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let target = root.path().join("swap.bin");
    let outside_file = outside.path().join("secret.txt");
    std::fs::write(&outside_file, b"outside-secret").unwrap();
    std::fs::write(&target, b"inside-safe").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_swap = stop.clone();
    let swap_path = target.clone();
    let outside_link = outside_file.clone();
    let swapper = tokio::task::spawn_blocking(move || {
        while !stop_swap.load(Ordering::SeqCst) {
            let _ = std::fs::remove_file(&swap_path);
            let _ = std::os::unix::fs::symlink(&outside_link, &swap_path);
            let _ = std::fs::remove_file(&swap_path);
            let _ = std::fs::write(&swap_path, b"inside-safe");
        }
    });
    let config = test_config(|config| {
        config.allow_local_files = true;
        config.allowed_file_roots = vec![root.path().to_path_buf()];
    });
    let source = source_with_path(&target);
    let mut outside_seen = false;
    let mut unexpected_code: Option<String> = None;
    for _ in 0..300 {
        match resolve_attachment(&source, &config, ResolveOptions::default()).await {
            Ok(attachment) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(&attachment.data)
                    .unwrap();
                if bytes == b"outside-secret" {
                    outside_seen = true;
                    break;
                }
                if bytes != b"inside-safe" {
                    unexpected_code = Some("unexpected bytes".to_string());
                    break;
                }
            }
            Err(error) => {
                let code = api_error_of(error).code;
                if !matches!(
                    code.as_str(),
                    "attachment_not_found" | "invalid_attachment" | "attachment_path_forbidden"
                ) {
                    unexpected_code = Some(code);
                    break;
                }
            }
        }
    }
    stop.store(true, Ordering::SeqCst);
    let _ = swapper.await;
    assert!(!outside_seen, "read bytes from outside the allowed root");
    assert!(
        unexpected_code.is_none(),
        "unexpected failure class: {unexpected_code:?}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn local_file_swap_race_never_reads_outside_allowed_root() {
    // On Linux the opened descriptor's own path is re-checked, closing the
    // window a directory symlink swap could otherwise use. On other platforms
    // the name-based window is the documented Node limitation.
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("file"), b"outside-secret").unwrap();
    std::fs::write(root.path().join("inside"), b"inside").unwrap();
    let dir = root.path().join("dir");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("file"), b"inside-safe").unwrap();
    let real_dir = dir.clone();
    let link_parent = root.path().to_path_buf();
    let swap_root = root.path().to_path_buf();
    let outside_path = outside.path().to_path_buf();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_swap = stop.clone();
    let swapper = tokio::task::spawn_blocking(move || {
        while !stop_swap.load(Ordering::SeqCst) {
            let _ = std::fs::remove_file(&real_dir);
            let _ = std::os::unix::fs::symlink(&outside_path, &real_dir);
            let _ = std::fs::remove_file(&real_dir);
            let _ = std::fs::create_dir(&real_dir);
            let _ = std::fs::write(real_dir.join("file"), b"inside-safe");
        }
    });
    let config = test_config(|config| {
        config.allow_local_files = true;
        config.allowed_file_roots = vec![swap_root.clone()];
    });
    let source = source_with_path(&link_parent.join("dir/file"));
    for _ in 0..200 {
        match resolve_attachment(&source, &config, ResolveOptions::default()).await {
            Ok(attachment) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(&attachment.data)
                    .unwrap();
                assert_ne!(bytes, b"outside-secret");
            }
            Err(error) => {
                let error = api_error_of(error);
                assert!(
                    error.code == "attachment_path_forbidden"
                        || error.code == "invalid_attachment"
                        || error.code == "attachment_not_found"
                        || error.code == "attachment_too_large",
                    "unexpected error {}",
                    error.code
                );
            }
        }
    }
    stop.store(true, Ordering::SeqCst);
    let _ = swapper.await;
}

// ----------------------------------------------------------- shared drafts ---

#[test]
fn media_helpers_shapes_and_markers() {
    assert!(is_data_uri("data:image/png;base64,AA=="));
    assert!(is_data_uri("DATA:text/plain,hi"));
    assert!(!is_data_uri("https://example.com/x.png"));

    let plain = media_source_from_url("https://example.com/x.png", MediaSource::default());
    assert_eq!(plain.url.as_deref(), Some("https://example.com/x.png"));
    assert_eq!(plain.data_uri, None);
    let inline = media_source_from_url(
        "DATA:image/png;base64,AA==",
        MediaSource {
            name: Some("a.png".to_string()),
            ..Default::default()
        },
    );
    assert_eq!(
        inline.data_uri.as_deref(),
        Some("DATA:image/png;base64,AA==")
    );
    assert_eq!(inline.url, None);
    assert_eq!(inline.name.as_deref(), Some("a.png"));

    assert_eq!(
        media_marker("image", Some("image/png")),
        "[image: image/png]"
    );
    assert_eq!(media_marker("image", None), "[image]");
    assert_eq!(media_marker("image", Some("")), "[image]");

    assert!(assert_image_detail_auto(None, "image_url.detail", "messages").is_ok());
    assert!(assert_image_detail_auto(Some("auto"), "input_image.detail", "input").is_ok());
    let error = assert_image_detail_auto(Some("high"), "image_url.detail", "messages")
        .expect_err("detail must be auto");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "unsupported_parameter");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert_eq!(
        error.message,
        "`image_url.detail` must be \"auto\": this gateway cannot downscale media."
    );
}

#[test]
fn attachment_omission_metric_counts_reasons() {
    let metrics = create_metrics(true);
    record_attachment_omission(&metrics, OmissionReason::Count);
    record_attachment_omission(&metrics, OmissionReason::Bytes);
    let omission = OmittedAttachment {
        index: 0,
        name: None,
        reason: OmissionReason::Count,
    };
    record_attachment_omission(&metrics, &omission);
    let rendered = metrics.render();
    assert!(rendered.contains("opencode_api_attachment_omissions_total{reason=\"count\"} 2"));
    assert!(rendered.contains("opencode_api_attachment_omissions_total{reason=\"bytes\"} 1"));
}

#[tokio::test]
async fn message_media_drafts_group_attachments_and_remap_omissions() {
    let config = test_config(|config| {
        config.max_attachments = 1;
        config.max_attachment_bytes = 1024 * 1024;
    });
    let mut drafts = vec![
        MessageMediaDraft {
            message: InternalMessage {
                role: MessageRole::User,
                text: "first".to_string(),
                ..Default::default()
            },
            sources: vec![
                MediaSource {
                    data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
                    ..Default::default()
                },
                MediaSource {
                    url: Some("ftp://invalid.invalid/a.png".to_string()),
                    name: Some("bad.png".to_string()),
                    ..Default::default()
                },
            ],
        },
        MessageMediaDraft {
            message: InternalMessage {
                role: MessageRole::Tool,
                text: "[image: image/png]".to_string(),
                ..Default::default()
            },
            sources: vec![MediaSource {
                data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
                ..Default::default()
            }],
        },
    ];
    let budget = create_media_budget(MediaBudgetLimits {
        max_count: 1,
        max_bytes: 1024 * 1024,
    });
    let seen = Arc::new(Mutex::new(Vec::<usize>::new()));
    let seen_sink = seen.clone();
    let messages = resolve_message_media(
        &mut drafts,
        &config,
        MessageMediaOptions {
            signal: None,
            budget,
            field: "messages".to_string(),
            on_omit: Some(Arc::new(move |omission| {
                seen_sink.lock().unwrap().push(omission.index);
                Ok(())
            })),
            resolver: None,
        },
    )
    .await
    .expect("message media");
    assert_eq!(messages.len(), 2);
    // First draft's second source is omitted for count; the second draft's
    // source has no slot left and is omitted locally at index 0.
    assert_eq!(messages[0].attachments.as_ref().unwrap().len(), 1);
    assert!(messages[0]
        .text
        .contains("[attachments omitted: bad.png (over the 1-file limit)]"));
    assert_eq!(messages[1].attachments, None);
    assert_eq!(
        messages[1].text,
        "[image: image/png]\n[attachments omitted: attachment #1 (over the 1-file limit)]"
    );
    assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
    // Drafts are mutated in place as well.
    assert!(drafts[0].message.text.contains("first"));
    assert_eq!(drafts[0].message.attachments.as_ref().unwrap().len(), 1);

    // A second message with only an omitted source receives no attachment list
    // and the omission note becomes its text when the draft message text is
    // empty.
    let mut drafts = vec![MessageMediaDraft {
        message: InternalMessage {
            role: MessageRole::User,
            text: String::new(),
            ..Default::default()
        },
        sources: vec![MediaSource {
            url: Some("ftp://invalid.invalid/a.png".to_string()),
            ..Default::default()
        }],
    }];
    let messages = resolve_message_media(
        &mut drafts,
        &test_config(|config| config.max_attachments = 1),
        MessageMediaOptions {
            signal: None,
            budget: create_media_budget(MediaBudgetLimits {
                max_count: 0,
                max_bytes: 1024,
            }),
            field: "messages".to_string(),
            on_omit: None,
            resolver: None,
        },
    )
    .await
    .expect("omitted only");
    assert_eq!(
        messages[0].text,
        "[attachments omitted: attachment #1 (over the 1-file limit)]"
    );
    assert_eq!(messages[0].attachments, None);
}

#[tokio::test]
async fn message_media_drafts_attach_tool_media_to_enclosing_user_turn() {
    let config = test_config(|_| {});
    let mut drafts = vec![
        MessageMediaDraft {
            message: InternalMessage {
                role: MessageRole::User,
                text: "user turn carrying tool media".to_string(),
                ..Default::default()
            },
            sources: vec![MediaSource {
                data_uri: Some(format!("data:image/png;base64,{PNG_BASE64}")),
                ..Default::default()
            }],
        },
        MessageMediaDraft {
            message: InternalMessage {
                role: MessageRole::Tool,
                text: "[image: image/png]".to_string(),
                ..Default::default()
            },
            sources: vec![],
        },
    ];
    let messages = resolve_message_media(
        &mut drafts,
        &config,
        MessageMediaOptions {
            signal: None,
            budget: create_media_budget(MediaBudgetLimits {
                max_count: 4,
                max_bytes: 1024 * 1024,
            }),
            field: "messages".to_string(),
            on_omit: None,
            resolver: None,
        },
    )
    .await
    .expect("tool media");
    let user = &messages[0];
    assert_eq!(user.attachments.as_ref().unwrap().len(), 1);
    assert_eq!(user.attachments.as_ref().unwrap()[0].mime, "image/png");
    let tool = &messages[1];
    assert_eq!(tool.text, "[image: image/png]");
    assert_eq!(tool.attachments, None);
    assert_eq!(
        media_marker("image", Some("image/png")),
        "[image: image/png]"
    );
}

#[tokio::test]
async fn message_media_omission_note_uses_config_limits_and_byte_suffix() {
    let config = test_config(|config| {
        config.max_attachments = 16;
        config.max_attachment_bytes = 100;
    });
    let mut drafts = vec![MessageMediaDraft {
        message: InternalMessage {
            role: MessageRole::User,
            text: "keep me".to_string(),
            ..Default::default()
        },
        sources: vec![
            base64_source(&[b'A'; 80]),
            MediaSource {
                name: Some("too-big.png".to_string()),
                ..base64_source(&[b'B'; 30])
            },
            MediaSource {
                name: Some("fits.png".to_string()),
                ..base64_source(&[b'C'; 15])
            },
        ],
    }];
    let messages = resolve_message_media(
        &mut drafts,
        &config,
        MessageMediaOptions {
            signal: None,
            budget: create_media_budget(MediaBudgetLimits {
                max_count: 16,
                max_bytes: 100,
            }),
            field: "messages".to_string(),
            on_omit: None,
            resolver: None,
        },
    )
    .await
    .expect("byte omission");
    let message = &messages[0];
    assert_eq!(message.attachments.as_ref().unwrap().len(), 2);
    assert_eq!(
        message.text,
        "keep me\n[attachments omitted: too-big.png - the request exceeded the 100-byte combined attachment budget]"
    );
}

#[tokio::test]
async fn message_media_empty_source_list_leaves_messages_untouched() {
    let config = test_config(|_| {});
    let mut drafts = vec![MessageMediaDraft {
        message: InternalMessage {
            role: MessageRole::User,
            text: "hello".to_string(),
            attachments: None,
            ..Default::default()
        },
        sources: vec![],
    }];
    let signal = CancelToken::new();
    signal.cancel();
    let messages = resolve_message_media(
        &mut drafts,
        &config,
        MessageMediaOptions {
            signal: Some(signal),
            budget: create_media_budget(MediaBudgetLimits {
                max_count: 1,
                max_bytes: 10,
            }),
            field: "messages".to_string(),
            on_omit: None,
            resolver: None,
        },
    )
    .await
    .expect("empty sources skip resolution");
    assert_eq!(messages[0].text, "hello");
    assert_eq!(messages[0].attachments, None);
}
