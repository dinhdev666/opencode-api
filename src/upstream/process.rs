//! Lifecycle management for the OpenCode server this gateway talks to.
//!
//! Port of `src/upstream/process.ts`. Resolution order:
//!
//! 1. an explicitly configured server (`OPENCODE_SERVER_URL`),
//! 2. a private `opencode serve` child process (default),
//! 3. a background OpenCode service discovered through `service.json`.
//!
//! The supervisor owns the child pipes, the bounded log file and the stderr
//! ring buffer. Every published endpoint carries a monotonic generation so a
//! late failure from a replaced server cannot take down its successor.

#![allow(clippy::result_large_err)]

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine as _;
use regex::{Captures, Regex};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use url::Url;

use crate::config::Config;
use crate::errors::ApiError;
use crate::logger::{LogFields, Logger};
use crate::metrics::Metrics;
use crate::upstream::discovery::{is_process_alive, DiscoveryContext, ServiceDescriptor};

/// Default readiness-probe timeout in milliseconds.
pub const PROBE_TIMEOUT_MS: u64 = 5_000;
/// How many recent stderr lines `status()` exposes.
pub const STDERR_TAIL_LINES: usize = 50;
/// First failure window; doubles per consecutive failure up to the cap.
pub const START_BACKOFF_BASE_MS: u64 = 1_000;
/// Longest failure window.
pub const START_BACKOFF_MAX_MS: u64 = 30_000;
/// Longest unterminated child output line held before the log file drops the
/// rest of that line.
pub const MAX_LOG_PARTIAL_LINE_CHARS: usize = 256 * 1024;

/// How much of the child's output is retained for readiness diagnostics.
const OUTPUT_TAIL_CHARS: usize = 4_096;
/// How much of an unterminated stderr line is retained.
const STDERR_PARTIAL_LIMIT_CHARS: usize = 8_192;
/// How long `stop()` waits after SIGTERM before escalating to SIGKILL.
const DEFAULT_STOP_TIMEOUT_MS: u64 = 5_000;
/// Number of candidate ports tried when the first is busy.
const SPAWN_PORT_ATTEMPTS: u16 = 10;
/// Bounded drain window for child pipe readers after the child exits.
const READER_DRAIN_TIMEOUT_MS: u64 = 1_000;
/// Bounded wait for a SIGKILLed child (and its process group) to be reaped.
const CHILD_REAP_TIMEOUT_MS: u64 = 2_000;

const TRUNCATED_LINE_NOTICE: &str =
    "[opencode output line exceeded 262144 characters; truncated]\n";

/// Where a published endpoint came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EndpointSource {
    Env,
    Spawned,
    Discovered,
}

/// Outcome of the readiness/endpoint probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeResult {
    /// 2xx or 400: something that speaks HTTP is listening and accepted (or
    /// challenged) the credentials.
    Ok,
    /// 401/403: the gateway presented the wrong or no password.
    Unauthorized,
    /// Any other status, timeout or transport error.
    Absent,
}

/// A resolved OpenCode server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamEndpoint {
    /// Canonical base URL. Root paths serialize with a trailing `/` via `Url`;
    /// trim it when concatenating paths.
    pub url: Url,
    pub password: Option<String>,
    pub source: EndpointSource,
    /// Resolved CLI path for spawned endpoints.
    pub binary: Option<String>,
    pub pid: Option<u32>,
    pub version: Option<String>,
    /// Monotonic publication id captured by requests so a late failure from a
    /// replaced endpoint can be ignored.
    pub generation: u64,
}

/// Serializable upstream snapshot returned by `status()` and `/admin/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamStatus {
    pub ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<EndpointSource>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_started_at: Option<u64>,
    /// Last lines the child wrote to stderr, oldest first, redacted on read.
    pub stderr_tail: Vec<String>,
}

/// Future returned by an injectable endpoint probe.
pub type ProbeFuture = Pin<Box<dyn Future<Output = ProbeResult> + Send>>;
/// Injectable endpoint probe. Production code leaves this unset.
pub type ProbeFn = Arc<dyn Fn(UpstreamEndpoint) -> ProbeFuture + Send + Sync>;
/// Future returned by an injectable background-service discovery.
pub type DiscoverFuture =
    Pin<Box<dyn Future<Output = Result<Option<UpstreamEndpoint>, String>> + Send>>;
/// Injectable background-service discovery.
pub type DiscoverFn = Arc<dyn Fn() -> DiscoverFuture + Send + Sync>;
/// Injectable CLI binary lookup.
pub type FindBinaryFn = Arc<dyn Fn(Option<&str>) -> Option<PathBuf> + Send + Sync>;
/// Future returned by the async child-adoption test seam.
pub type AfterChildAdoptedFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
/// Async child-adoption test seam; receives the child PID and its exited flag.
pub type AfterChildAdoptedFn =
    Arc<dyn Fn(u32, Arc<AtomicBool>) -> AfterChildAdoptedFuture + Send + Sync>;

/// Test seams and bounded-time overrides for [`UpstreamProcess`].
#[derive(Clone, Default)]
pub struct UpstreamProcessOptions {
    /// Override the CLI lookup (default: [`DiscoveryContext::find_opencode_binary`]).
    pub find_binary: Option<FindBinaryFn>,
    /// Override background-service discovery.
    pub discover: Option<DiscoverFn>,
    /// Override the endpoint probe.
    pub probe: Option<ProbeFn>,
    /// Environment and filesystem roots for the default discovery implementation.
    pub discovery_context: Option<DiscoveryContext>,
    /// Timeout for the default HTTP probe (default: [`PROBE_TIMEOUT_MS`]).
    pub probe_timeout_ms: Option<u64>,
    /// SIGTERM-to-SIGKILL grace for `stop()`/`shutdown()` (default: 5 s).
    pub stop_timeout_ms: Option<u64>,
    /// Test seam invoked with the child PID after it is adopted and before its
    /// start is published. Production leaves this unset; concurrency tests use
    /// it to hold the publication open until the child has exited.
    pub after_child_adopted: Option<AfterChildAdoptedFn>,
}

/// Bounded tail of a child stream.
///
/// Only the last `limit` characters are retained, so the readiness scan and the
/// diagnostic error excerpt stay O(1) in the child's lifetime output.
#[derive(Debug, Clone)]
pub struct OutputTail {
    text: String,
    limit: usize,
}

impl OutputTail {
    pub fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
        }
    }

    /// Append one chunk, trim to the limit and return the retained tail.
    pub fn push(&mut self, chunk: &str) -> &str {
        self.text.push_str(chunk);
        let count = self.text.chars().count();
        if count > self.limit {
            let excess = count - self.limit;
            let byte_index = self
                .text
                .char_indices()
                .nth(excess)
                .map(|(index, _)| index)
                .unwrap_or(self.text.len());
            self.text.drain(..byte_index);
        }
        &self.text
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn len(&self) -> usize {
        self.text.chars().count()
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }
}

/// Ring buffer of the child's most recent stderr lines.
///
/// Complete lines are retained in chronological order; the unterminated partial
/// line is clamped so a child that never emits a newline cannot grow memory.
#[derive(Debug, Clone)]
pub struct StderrTail {
    lines: VecDeque<String>,
    limit: usize,
    partial: String,
}

impl StderrTail {
    pub fn new(limit: usize) -> Self {
        Self {
            lines: VecDeque::new(),
            limit,
            partial: String::new(),
        }
    }

    pub fn push(&mut self, chunk: &str) {
        let mut pending = String::with_capacity(self.partial.len() + chunk.len());
        pending.push_str(&self.partial);
        pending.push_str(chunk);
        let Some(last_terminator) = pending.rfind('\n') else {
            self.partial = clamp_tail(&pending, STDERR_PARTIAL_LIMIT_CHARS);
            return;
        };
        self.partial = clamp_tail(&pending[last_terminator + 1..], STDERR_PARTIAL_LIMIT_CHARS);

        let mut found: Vec<String> = Vec::new();
        let mut terminator = last_terminator;
        while found.len() < self.limit {
            let previous = if terminator == 0 {
                None
            } else {
                pending[..terminator].rfind('\n')
            };
            let start = previous.map(|position| position + 1).unwrap_or(0);
            let line = &pending[start..terminator];
            let line = line.strip_suffix('\r').unwrap_or(line);
            if !line.is_empty() {
                found.push(clamp_tail(line, STDERR_PARTIAL_LIMIT_CHARS));
            }
            match previous {
                Some(position) => terminator = position,
                None => break,
            }
        }
        for line in found.into_iter().rev() {
            self.append(line);
        }
    }

    pub fn lines(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }

    pub fn clear(&mut self) {
        self.lines.clear();
        self.partial.clear();
    }

    fn append(&mut self, line: String) {
        if line.is_empty() {
            return;
        }
        self.lines.push_back(line);
        while self.lines.len() > self.limit {
            self.lines.pop_front();
        }
    }
}

impl Default for StderrTail {
    fn default() -> Self {
        Self::new(STDERR_TAIL_LINES)
    }
}

/// Keep at most the last `limit` characters.
fn clamp_tail(value: &str, limit: usize) -> String {
    let count = value.chars().count();
    if count <= limit {
        value.to_string()
    } else {
        value.chars().skip(count - limit).collect()
    }
}

fn utf16_len(value: &str) -> usize {
    value.chars().map(char::len_utf16).sum()
}

fn lock<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

fn redact_with_password_slot(text: &str, slot: &StdMutex<Option<String>>) -> String {
    let password = lock(slot).clone();
    redact_upstream_secret(text, password.as_deref())
}

fn listen_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)server listening on\s+(https?://\S+)").expect("valid readiness regex")
    })
}

fn password_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| Regex::new(r"(?i)server password\s+(\S+)").expect("valid password regex"))
}

fn version_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)opencode\s+v?(\d+\.\d+\.\d+\S*)").expect("valid version regex")
    })
}

fn port_in_use_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)EADDRINUSE|address already in use").expect("valid port regex")
    })
}

fn server_password_marker_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)(server password\s+)\S+").expect("valid password marker regex")
    })
}

fn authorization_basic_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)(authorization:\s*Basic\s+)[A-Za-z0-9+/=]+")
            .expect("valid authorization regex")
    })
}

/// Mask the upstream server credential inside free-form child output.
///
/// Deliberately narrow: only the value after a `server password` marker and a
/// leaked `Authorization: Basic` credential are replaced, so ordinary
/// diagnostics survive verbatim. When the caller knows the password it may be
/// passed as a second defence-in-depth literal replacement.
pub fn redact_upstream_secret(text: &str, password: Option<&str>) -> String {
    let marker = server_password_marker_regex().replace_all(text, |captures: &Captures<'_>| {
        format!("{}[redacted]", &captures[1])
    });
    let basic = authorization_basic_regex().replace_all(&marker, |captures: &Captures<'_>| {
        format!("{}[redacted]", &captures[1])
    });
    let mut redacted = basic.into_owned();
    if let Some(secret) = password.filter(|secret| !secret.is_empty()) {
        if redacted.contains(secret) {
            redacted = redacted.replace(secret, "[redacted]");
        }
    }
    redacted
}

fn missing_binary_message() -> String {
    "OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary."
        .to_string()
}

/// The HTTP `Authorization` header for the OpenCode server, when a password is
/// configured. Empty or missing passwords send no header.
pub fn basic_auth_header(password: Option<&str>) -> Option<String> {
    let password = password.filter(|value| !value.is_empty())?;
    let token = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
    Some(format!("Basic {token}"))
}

/// Strip userinfo, query and fragment before a URL reaches logs or errors.
pub fn display_upstream_url(url: Option<&Url>) -> Option<String> {
    let url = url?;
    let mut clean = url.clone();
    let _ = clean.set_username("");
    let _ = clean.set_password(None);
    clean.set_query(None);
    clean.set_fragment(None);
    Some(clean.as_str().trim_end_matches('/').to_string())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Probe one endpoint; classification is by status alone and the body is never
/// read (dropping the response cancels it).
///
/// Trusts the native platform roots plus the PEM bundle named by
/// `NODE_EXTRA_CA_CERTS`, the same shared TLS configuration the upstream HTTP
/// client uses. An unusable extra bundle is ignored, keeping native roots.
pub async fn probe_endpoint(url: &Url, password: Option<&str>, timeout_ms: u64) -> ProbeResult {
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let builder = reqwest::Client::builder().no_proxy().timeout(timeout);
    let (builder, _ignored) = crate::upstream::tls::apply_env_tls(builder);
    probe_with_builder(url, password, timeout_ms, builder).await
}

/// Probe one endpoint with an explicit extra PEM trust bundle instead of the
/// live `NODE_EXTRA_CA_CERTS` environment variable.
pub async fn probe_endpoint_with_extra_ca(
    url: &Url,
    password: Option<&str>,
    timeout_ms: u64,
    extra_ca_certs: Option<&Path>,
) -> ProbeResult {
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let builder = reqwest::Client::builder().no_proxy().timeout(timeout);
    let builder = match crate::upstream::tls::apply_tls(builder, extra_ca_certs) {
        Ok(builder) => builder,
        Err(_) => reqwest::Client::builder().no_proxy().timeout(timeout),
    };
    probe_with_builder(url, password, timeout_ms, builder).await
}

async fn probe_with_builder(
    url: &Url,
    password: Option<&str>,
    timeout_ms: u64,
    builder: reqwest::ClientBuilder,
) -> ProbeResult {
    let target = format!("{}/api/model", url.as_str().trim_end_matches('/'));
    let Ok(target) = Url::parse(&target) else {
        return ProbeResult::Absent;
    };
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let client = match builder.build() {
        Ok(client) => client,
        Err(_) => return ProbeResult::Absent,
    };
    let mut request = client.get(target);
    if let Some(header) = basic_auth_header(password) {
        request = request.header(reqwest::header::AUTHORIZATION, header);
    }
    let response = match tokio::time::timeout(timeout, request.send()).await {
        Ok(Ok(response)) => response,
        _ => return ProbeResult::Absent,
    };
    let status = response.status();
    // The body is never read; dropping the response cancels the body stream.
    drop(response);
    if status.is_success() || status.as_u16() == 400 {
        ProbeResult::Ok
    } else if status.as_u16() == 401 || status.as_u16() == 403 {
        ProbeResult::Unauthorized
    } else {
        ProbeResult::Absent
    }
}

/// Starts the OpenCode server; injectable in tests.
#[async_trait]
pub trait UpstreamControl: Send + Sync {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError>;
    fn mark_stale(&self, reason: &str, generation: Option<u64>);
    fn reprobe(&self, reason: &str, generation: Option<u64>);
    fn status(&self) -> UpstreamStatus;
}

#[derive(Clone, Copy, Debug)]
enum ChildSignal {
    Terminate,
    Kill,
}

#[derive(Debug, Clone)]
struct ExitInfo {
    code: Option<i32>,
    signal: Option<i32>,
}

impl ExitInfo {
    fn from_status(status: std::process::ExitStatus) -> Self {
        let code = status.code();
        #[cfg(unix)]
        let signal = {
            use std::os::unix::process::ExitStatusExt as _;
            status.signal()
        };
        #[cfg(not(unix))]
        let signal = {
            let _ = status;
            None
        };
        Self { code, signal }
    }

    fn code_label(&self) -> String {
        self.code
            .map(|code| code.to_string())
            .unwrap_or_else(|| "null".to_string())
    }

    fn signal_label(&self) -> String {
        self.signal
            .map(signal_name)
            .unwrap_or_else(|| "null".to_string())
    }
}

fn signal_name(signal: i32) -> String {
    #[cfg(unix)]
    {
        let names: &[(i32, &str)] = &[
            (libc::SIGHUP, "SIGHUP"),
            (libc::SIGINT, "SIGINT"),
            (libc::SIGQUIT, "SIGQUIT"),
            (libc::SIGILL, "SIGILL"),
            (libc::SIGTRAP, "SIGTRAP"),
            (libc::SIGABRT, "SIGABRT"),
            (libc::SIGBUS, "SIGBUS"),
            (libc::SIGFPE, "SIGFPE"),
            (libc::SIGKILL, "SIGKILL"),
            (libc::SIGUSR1, "SIGUSR1"),
            (libc::SIGSEGV, "SIGSEGV"),
            (libc::SIGUSR2, "SIGUSR2"),
            (libc::SIGPIPE, "SIGPIPE"),
            (libc::SIGALRM, "SIGALRM"),
            (libc::SIGTERM, "SIGTERM"),
            (libc::SIGCHLD, "SIGCHLD"),
            (libc::SIGCONT, "SIGCONT"),
            (libc::SIGSTOP, "SIGSTOP"),
            (libc::SIGTSTP, "SIGTSTP"),
            (libc::SIGTTIN, "SIGTTIN"),
            (libc::SIGTTOU, "SIGTTOU"),
            (libc::SIGURG, "SIGURG"),
            (libc::SIGXCPU, "SIGXCPU"),
            (libc::SIGXFSZ, "SIGXFSZ"),
            (libc::SIGVTALRM, "SIGVTALRM"),
            (libc::SIGPROF, "SIGPROF"),
            (libc::SIGWINCH, "SIGWINCH"),
            (libc::SIGIO, "SIGIO"),
            (libc::SIGSYS, "SIGSYS"),
        ];
        if let Some((_, name)) = names.iter().find(|(number, _)| *number == signal) {
            return (*name).to_string();
        }
        // Platform-specific signals Node also names in its `constants.signals`.
        #[cfg(target_os = "linux")]
        {
            if let Some(name) = match signal {
                16 => Some("SIGSTKFLT"),
                30 => Some("SIGPWR"),
                _ => None,
            } {
                return name.to_string();
            }
        }
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        {
            if let Some(name) = match signal {
                7 => Some("SIGEMT"),
                29 => Some("SIGINFO"),
                _ => None,
            } {
                return name.to_string();
            }
        }
    }
    signal.to_string()
}

struct Decision {
    decided_tx: watch::Sender<bool>,
    handed_off: AtomicBool,
}

impl Decision {
    fn new() -> (Arc<Self>, watch::Receiver<bool>) {
        let (decided_tx, decided_rx) = watch::channel(false);
        (
            Arc::new(Self {
                decided_tx,
                handed_off: AtomicBool::new(false),
            }),
            decided_rx,
        )
    }

    fn complete(&self, handed_off: bool) {
        if *self.decided_tx.borrow() {
            return;
        }
        self.handed_off.store(handed_off, Ordering::Release);
        let _ = self.decided_tx.send(true);
    }

    fn handed_off(&self) -> bool {
        self.handed_off.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
struct ChildHandle {
    id: u64,
    pid: u32,
    signal_tx: mpsc::UnboundedSender<ChildSignal>,
    exit_rx: watch::Receiver<Option<ExitInfo>>,
    exited: Arc<AtomicBool>,
}

impl ChildHandle {
    fn is_exited(&self) -> bool {
        self.exited.load(Ordering::Acquire) || self.exit_rx.borrow().is_some()
    }

    fn send_signal(&self, signal: ChildSignal) {
        let _ = self.signal_tx.send(signal);
    }

    async fn wait_exit(&mut self) {
        loop {
            if self.exit_rx.borrow().is_some() {
                return;
            }
            if self.exit_rx.changed().await.is_err() {
                return;
            }
        }
    }
}

struct Shared {
    config: Config,
    logger: Logger,
    metrics: Metrics,
    options: UpstreamProcessOptions,
    discovery: DiscoveryContext,
    find_binary: FindBinaryFn,
    self_weak: Weak<Shared>,
    state: StdMutex<State>,
    stderr_tail: Arc<StdMutex<StderrTail>>,
    known_password: Arc<StdMutex<Option<String>>>,
}

struct State {
    endpoint: Option<UpstreamEndpoint>,
    child: Option<ChildHandle>,
    starting: Option<watch::Receiver<Option<Result<UpstreamEndpoint, ApiError>>>>,
    stopping: bool,
    stop_generation: u64,
    terminated: bool,
    live_children: HashMap<u64, ChildHandle>,
    last_error: Option<String>,
    last_started_at: Option<u64>,
    binary: Option<String>,
    start_failures: u32,
    start_backoff_until: Option<Instant>,
    started_once: bool,
    stopped: bool,
    stale_pending: bool,
    invalidated_pending: bool,
    reprobe: bool,
    remembered: Option<UpstreamEndpoint>,
    endpoint_generation: u64,
    next_child_id: u64,
}

/// Supervises one OpenCode server for the gateway.
#[derive(Clone)]
pub struct UpstreamProcess {
    shared: Arc<Shared>,
}

impl UpstreamProcess {
    /// Create a supervisor with production seams (`Config`, `Metrics`, `Logger`).
    pub fn new(config: Config, metrics: Metrics, logger: Logger) -> Self {
        Self::with_options(config, metrics, logger, UpstreamProcessOptions::default())
    }

    /// Create a supervisor with injectable discovery/probe seams and bounded
    /// timeouts for tests.
    pub fn with_options(
        config: Config,
        metrics: Metrics,
        logger: Logger,
        options: UpstreamProcessOptions,
    ) -> Self {
        let discovery = options
            .discovery_context
            .clone()
            .unwrap_or_else(DiscoveryContext::from_process);
        let find_binary: FindBinaryFn = options.find_binary.clone().unwrap_or_else(|| {
            let context = discovery.clone();
            Arc::new(move |explicit: Option<&str>| context.find_opencode_binary(explicit))
        });
        let binary = find_binary(config.upstream_bin.as_deref())
            .map(|path| path.to_string_lossy().into_owned());
        let initial_password = config
            .upstream_password
            .clone()
            .filter(|password| !password.is_empty());
        let shared = Arc::new_cyclic(|weak| Shared {
            config,
            logger,
            metrics,
            options,
            discovery,
            find_binary,
            self_weak: weak.clone(),
            state: StdMutex::new(State {
                endpoint: None,
                child: None,
                starting: None,
                stopping: false,
                stop_generation: 0,
                terminated: false,
                live_children: HashMap::new(),
                last_error: None,
                last_started_at: None,
                binary,
                start_failures: 0,
                start_backoff_until: None,
                started_once: false,
                stopped: false,
                stale_pending: false,
                invalidated_pending: false,
                reprobe: false,
                remembered: None,
                endpoint_generation: 0,
                next_child_id: 1,
            }),
            stderr_tail: Arc::new(StdMutex::new(StderrTail::new(STDERR_TAIL_LINES))),
            known_password: Arc::new(StdMutex::new(initial_password)),
        });
        Self { shared }
    }

    /// The resolved CLI binary path, when one was found.
    pub fn binary(&self) -> Option<String> {
        lock(&self.shared.state).binary.clone()
    }

    /// Snapshot the supervisor for health/admin status.
    pub fn status(&self) -> UpstreamStatus {
        let (ready, source, url, pid, binary, last_error, last_started_at) = {
            let state = lock(&self.shared.state);
            let endpoint = state.endpoint.as_ref();
            (
                endpoint.is_some(),
                endpoint.map(|endpoint| endpoint.source),
                display_upstream_url(endpoint.map(|endpoint| &endpoint.url)),
                endpoint.and_then(|endpoint| endpoint.pid),
                state.binary.clone(),
                state.last_error.clone(),
                state.last_started_at,
            )
        };
        let known_password = self.shared.known_password();
        let last_error =
            last_error.map(|error| redact_upstream_secret(&error, known_password.as_deref()));
        let stderr_tail = {
            let tail = lock(&self.shared.stderr_tail);
            tail.lines()
                .iter()
                .map(|line| redact_upstream_secret(line, known_password.as_deref()))
                .collect()
        };
        UpstreamStatus {
            ready,
            source,
            url,
            pid,
            binary,
            last_error,
            last_started_at,
            stderr_tail,
        }
    }

    /// Return a live endpoint, spawning or discovering one when necessary.
    pub async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        let mut starting = {
            let mut state = lock(&self.shared.state);
            if state.terminated {
                return Err(shutting_down_error());
            }
            if let Some(endpoint) = &state.endpoint {
                if endpoint.source != EndpointSource::Spawned || is_process_alive(endpoint.pid) {
                    return Ok(endpoint.clone());
                }
            }
            if let Some(existing) = &state.starting {
                existing.clone()
            } else {
                let (sender, receiver) = watch::channel(None);
                state.starting = Some(receiver.clone());
                let shared = self.shared.clone();
                tokio::spawn(async move {
                    let result = shared.resolve_internal().await;
                    let mut state = lock(&shared.state);
                    state.starting = None;
                    let _ = sender.send(Some(result));
                });
                receiver
            }
        };
        wait_resolve_result(&mut starting).await
    }

    /// Drop the cached endpoint so the next call re-resolves it.
    pub fn invalidate(&self, reason: &str) {
        let url = {
            let mut state = lock(&self.shared.state);
            let url = display_upstream_url(state.endpoint.as_ref().map(|endpoint| &endpoint.url));
            if state.endpoint.is_some() {
                state.invalidated_pending = true;
            }
            state.endpoint = None;
            state.remembered = None;
            url
        };
        let fields = LogFields::new().string("reason", reason);
        let fields = match url {
            Some(url) => fields.string("url", url),
            None => fields,
        };
        self.shared
            .logger
            .warn(fields, "invalidating upstream endpoint");
    }

    /// Stop the supervised server without making the instance terminal.
    ///
    /// `POST /admin/upstream/restart` and the retry paths call `stop()` and then
    /// `resolve()` again to get a replacement.
    pub async fn stop(&self) {
        let (child, starting, to_kill) = {
            let mut state = lock(&self.shared.state);
            state.stop_generation = state.stop_generation.wrapping_add(1);
            state.stopping = true;
            state.stopped = true;
            state.start_failures = 0;
            state.start_backoff_until = None;
            state.reprobe = false;
            let child = state.child.take();
            state.endpoint = None;
            state.remembered = None;
            let skip_id = child.as_ref().map(|child| child.id);
            let to_kill: Vec<ChildHandle> = state
                .live_children
                .values()
                .filter(|live| Some(live.id) != skip_id && !live.is_exited())
                .cloned()
                .collect();
            for live in &to_kill {
                live.send_signal(ChildSignal::Kill);
            }
            let starting = state.starting.clone();
            (child, starting, to_kill)
        };

        if let Some(mut child) = child {
            if !child.is_exited() {
                child.send_signal(ChildSignal::Terminate);
                let wait_ms = self
                    .shared
                    .options
                    .stop_timeout_ms
                    .unwrap_or(DEFAULT_STOP_TIMEOUT_MS);
                if tokio::time::timeout(Duration::from_millis(wait_ms), child.wait_exit())
                    .await
                    .is_err()
                {
                    child.send_signal(ChildSignal::Kill);
                }
            }
            // A SIGKILLed child must be reaped (and its exit observed) before
            // stop() returns, otherwise a restart can race an unreaped child
            // for the same port.
            self.shared.reap_children(vec![child]).await;
        }
        self.shared.reap_children(to_kill).await;
        if let Some(mut starting) = starting {
            let _ = wait_resolve_result(&mut starting).await;
        }
    }

    /// Terminal counterpart of `stop()` for the process-exit path.
    ///
    /// Once terminal, no endpoint may be published and no new server may be
    /// started. Every child this instance spawned is terminated.
    pub async fn shutdown(&self) {
        let (starting, early_kill) = {
            let mut state = lock(&self.shared.state);
            state.terminated = true;
            state.stopping = true;
            state.reprobe = false;
            let skip_id = state.child.as_ref().map(|child| child.id);
            let to_kill: Vec<ChildHandle> = state
                .live_children
                .values()
                .filter(|live| Some(live.id) != skip_id && !live.is_exited())
                .cloned()
                .collect();
            for live in &to_kill {
                live.send_signal(ChildSignal::Kill);
            }
            (state.starting.clone(), to_kill)
        };
        if let Some(mut starting) = starting {
            let _ = wait_resolve_result(&mut starting).await;
        }
        self.stop().await;
        let remaining: Vec<ChildHandle> = {
            let state = lock(&self.shared.state);
            state.live_children.values().cloned().collect()
        };
        for live in &remaining {
            if !live.is_exited() {
                live.send_signal(ChildSignal::Kill);
            }
        }
        self.shared.reap_children(remaining).await;
        self.shared.reap_children(early_kill).await;
    }

    /// Drop the cached endpoint without touching the child; the next `resolve()`
    /// re-verifies the remembered endpoint first.
    pub fn reprobe(&self, reason: &str, generation: Option<u64>) {
        let reason = self.shared.redact(reason);
        let mut state = lock(&self.shared.state);
        if let Some(generation) = generation {
            let current = state.endpoint.as_ref().map(|endpoint| endpoint.generation);
            if current != Some(generation) {
                drop(state);
                let mut fields = LogFields::new()
                    .string("reason", reason)
                    .unsigned("generation", generation);
                if let Some(current) = current {
                    fields = fields.unsigned("current", current);
                }
                self.shared.logger.debug(
                    fields,
                    "ignoring a re-probe request from a replaced endpoint",
                );
                return;
            }
        }
        state.last_error = Some(reason);
        if state.endpoint.is_some() {
            state.reprobe = true;
        }
        state.endpoint = None;
    }

    /// Mark the current endpoint dead (e.g. after a timeout, network error or
    /// authentication failure) and kill a spawned server.
    pub fn mark_stale(&self, reason: &str, generation: Option<u64>) {
        let reason = self.shared.redact(reason);
        let child = {
            let mut state = lock(&self.shared.state);
            if let Some(generation) = generation {
                let current = state.endpoint.as_ref().map(|endpoint| endpoint.generation);
                if current != Some(generation) {
                    drop(state);
                    let mut fields = LogFields::new()
                        .string("reason", reason)
                        .unsigned("generation", generation);
                    if let Some(current) = current {
                        fields = fields.unsigned("current", current);
                    }
                    self.shared
                        .logger
                        .debug(fields, "ignoring a stale signal from a replaced endpoint");
                    return;
                }
            }
            let stale = state.endpoint.take();
            state.remembered = None;
            state.last_error = Some(reason.clone());
            if stale.is_some() {
                state.stale_pending = true;
            }
            let Some(stale) = stale else {
                return;
            };
            if stale.source != EndpointSource::Spawned {
                return;
            }
            let Some(child) = state.child.clone() else {
                return;
            };
            if child.is_exited() {
                return;
            }
            state.child = None;
            child
        };
        self.shared.logger.warn(
            LogFields::new()
                .unsigned("pid", child.pid as u64)
                .string("reason", reason),
            "terminating the stale OpenCode server",
        );
        child.send_signal(ChildSignal::Kill);
        self.shared.spawn_reap_task(child);
    }
}

#[async_trait]
impl UpstreamControl for UpstreamProcess {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        UpstreamProcess::resolve(self).await
    }

    fn mark_stale(&self, reason: &str, generation: Option<u64>) {
        UpstreamProcess::mark_stale(self, reason, generation);
    }

    fn reprobe(&self, reason: &str, generation: Option<u64>) {
        UpstreamProcess::reprobe(self, reason, generation);
    }

    fn status(&self) -> UpstreamStatus {
        UpstreamProcess::status(self)
    }
}

async fn wait_resolve_result(
    receiver: &mut watch::Receiver<Option<Result<UpstreamEndpoint, ApiError>>>,
) -> Result<UpstreamEndpoint, ApiError> {
    loop {
        if let Some(result) = receiver.borrow().clone() {
            return result;
        }
        if receiver.changed().await.is_err() {
            return Err(ApiError::unavailable("The upstream start was interrupted.")
                .with_code("upstream_unavailable"));
        }
    }
}

fn shutting_down_error() -> ApiError {
    ApiError::unavailable("upstream is shutting down").with_code("upstream_unavailable")
}

fn stopped_while_starting_error() -> ApiError {
    ApiError::unavailable("The upstream was stopped while it was starting.")
        .with_code("upstream_unavailable")
}

fn unauthorized_message(url: &Url) -> String {
    let display = display_upstream_url(Some(url)).unwrap_or_default();
    format!(
        "The OpenCode server at {display} rejected the gateway credentials (HTTP 401). \
         Set OPENCODE_SERVER_PASSWORD to the password printed by `opencode serve`."
    )
}

fn tail_excerpt(text: &str, password: Option<&str>) -> String {
    let trimmed = text.trim();
    let count = trimmed.chars().count();
    let tail: String = if count > 500 {
        trimmed.chars().skip(count - 500).collect()
    } else {
        trimmed.to_string()
    };
    redact_upstream_secret(&tail, password)
}

impl Shared {
    fn remember_password(&self, password: Option<&str>) {
        if let Some(password) = password.filter(|password| !password.is_empty()) {
            *lock(&self.known_password) = Some(password.to_string());
        }
    }

    fn known_password(&self) -> Option<String> {
        lock(&self.known_password).clone()
    }

    fn redact(&self, text: &str) -> String {
        let password = self.known_password();
        redact_upstream_secret(text, password.as_deref())
    }

    async fn reap_children(&self, children: Vec<ChildHandle>) {
        for mut child in children {
            if !child.is_exited() {
                let _ = tokio::time::timeout(
                    Duration::from_millis(CHILD_REAP_TIMEOUT_MS),
                    child.wait_exit(),
                )
                .await;
            }
            // The driver removes the handle when it observes the exit, but a
            // bounded timeout still has to drop a child that never signaled.
            lock(&self.state).live_children.remove(&child.id);
        }
    }

    fn spawn_reap_task(&self, mut child: ChildHandle) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let weak = self.self_weak.clone();
        handle.spawn(async move {
            if !child.is_exited() {
                let _ = tokio::time::timeout(
                    Duration::from_millis(CHILD_REAP_TIMEOUT_MS),
                    child.wait_exit(),
                )
                .await;
            }
            if let Some(shared) = weak.upgrade() {
                lock(&shared.state).live_children.remove(&child.id);
            }
        });
    }

    fn ensure_not_stopped(&self, stop_generation: u64) -> Result<(), ApiError> {
        let state = lock(&self.state);
        if state.terminated {
            return Err(shutting_down_error());
        }
        if state.stop_generation != stop_generation {
            return Err(stopped_while_starting_error());
        }
        Ok(())
    }

    async fn resolve_internal(&self) -> Result<UpstreamEndpoint, ApiError> {
        let stop_generation = {
            let mut state = lock(&self.state);
            state.last_error = None;
            if state.terminated {
                return Err(shutting_down_error());
            }
            state.stop_generation
        };

        let (backoff_left, start_failures) = {
            let state = lock(&self.state);
            let backoff_left = match state.start_backoff_until {
                Some(until) if until > Instant::now() => {
                    let remaining = until.saturating_duration_since(Instant::now());
                    (remaining.as_millis() as u64).max(1)
                }
                _ => 0,
            };
            (backoff_left, state.start_failures)
        };
        if backoff_left > 0 {
            return Err(ApiError::unavailable(format!(
                "The OpenCode server failed to start {start_failures} time(s) in a row; retrying in {backoff_left} ms."
            ))
            .with_code("upstream_unavailable"));
        }

        if let Some(upstream_url) = self.config.upstream_url.clone() {
            let trimmed = upstream_url.trim_end_matches('/');
            let Ok(url) = Url::parse(trimmed) else {
                let message = format!("Configured OPENCODE_SERVER_URL is not reachable: {trimmed}");
                lock(&self.state).last_error = Some(message.clone());
                self.arm_start_backoff();
                return Err(ApiError::unavailable(message).with_code("upstream_unreachable"));
            };
            let endpoint = UpstreamEndpoint {
                url,
                password: self.config.upstream_password.clone(),
                source: EndpointSource::Env,
                binary: None,
                pid: None,
                version: None,
                generation: 0,
            };
            match self.probe(&endpoint).await {
                ProbeResult::Ok => {
                    let published = self.publish_guarded(endpoint, stop_generation)?;
                    let mut state = lock(&self.state);
                    state.start_failures = 0;
                    state.start_backoff_until = None;
                    return Ok(published);
                }
                ProbeResult::Unauthorized => {
                    let message = unauthorized_message(&endpoint.url);
                    lock(&self.state).last_error = Some(message.clone());
                    self.arm_start_backoff();
                    return Err(ApiError::unavailable(message).with_code("upstream_unauthorized"));
                }
                ProbeResult::Absent => {
                    let display_url = display_upstream_url(Some(&endpoint.url)).unwrap_or_default();
                    let message =
                        format!("Configured OPENCODE_SERVER_URL is not reachable: {display_url}");
                    lock(&self.state).last_error = Some(message.clone());
                    let retry_in_ms = self.arm_start_backoff();
                    self.logger.warn(
                        LogFields::new()
                            .string("url", display_url)
                            .unsigned("retryInMs", retry_in_ms),
                        "configured OpenCode server is not reachable; backing off",
                    );
                    return Err(ApiError::unavailable(message).with_code("upstream_unreachable"));
                }
            }
        }

        let mut failures: Vec<String> = Vec::new();

        // A timed-out request marked the endpoint for re-verification, not for
        // replacement: re-probe the remembered server before spawning.
        let remembered = {
            let mut state = lock(&self.state);
            let remembered = remembered_endpoint(&state);
            if state.reprobe && remembered.is_some() {
                state.reprobe = false;
                remembered
            } else {
                None
            }
        };
        if let Some(remembered) = remembered {
            let probe = self.probe(&remembered).await;
            self.ensure_not_stopped(stop_generation)?;
            if probe == ProbeResult::Ok {
                let published = self.publish_guarded(remembered.clone(), stop_generation)?;
                self.logger.info(
                    LogFields::new().string(
                        "url",
                        display_upstream_url(Some(&remembered.url)).unwrap_or_default(),
                    ),
                    "re-verified the OpenCode server after a timed-out request",
                );
                return Ok(published);
            }
            let message = match probe {
                ProbeResult::Unauthorized => unauthorized_message(&remembered.url),
                _ => format!(
                    "Re-probe failed for {}",
                    display_upstream_url(Some(&remembered.url)).unwrap_or_default()
                ),
            };
            let stale_child = {
                let mut state = lock(&self.state);
                state.last_error = Some(message);
                state.stale_pending = true;
                let child = state.child.take();
                state.remembered = None;
                child.filter(|child| !child.is_exited())
            };
            if let Some(child) = stale_child {
                self.logger.warn(
                    LogFields::new().unsigned("pid", child.pid as u64),
                    "terminating the OpenCode server that failed its re-probe",
                );
                child.send_signal(ChildSignal::Kill);
            }
        }

        if self.config.upstream_autostart {
            self.ensure_not_stopped(stop_generation)?;
            let spawn_result = self.spawn(stop_generation).await;
            match spawn_result {
                Ok(spawned) => {
                    let (published, reason) = match self.publish_spawned(
                        &spawned.child,
                        spawned.endpoint.clone(),
                        stop_generation,
                    ) {
                        PublishOutcome::Published { endpoint, reason } => {
                            // Hand the child to exit supervision only once the
                            // endpoint decision has been made, so an exit that
                            // raced readiness cannot clear state before publish.
                            spawned.decision.complete(true);
                            (endpoint, reason)
                        }
                        PublishOutcome::ChildExited { code, signal } => {
                            // The child died before publication: let the driver
                            // record/log the exit and never publish it healthy.
                            spawned.decision.complete(true);
                            let info = ExitInfo { code, signal };
                            let message = format!(
                                "OpenCode server exited (code={}, signal={})",
                                info.code_label(),
                                info.signal_label()
                            );
                            lock(&self.state).last_error = Some(message.clone());
                            return Err(
                                ApiError::unavailable(message).with_code("upstream_unavailable")
                            );
                        }
                        PublishOutcome::Rejected(error) => {
                            self.logger.debug(
                                LogFields::new().unsigned("pid", spawned.child.pid as u64),
                                "discarding the child of a start that lost the race with stop()",
                            );
                            spawned.child.send_signal(ChildSignal::Kill);
                            spawned.decision.complete(false);
                            return Err(error);
                        }
                    };
                    self.metrics
                        .upstream_restarts
                        .inc_one(&[("reason", reason)]);
                    let mut fields = LogFields::new()
                        .string(
                            "url",
                            display_upstream_url(Some(&spawned.endpoint.url)).unwrap_or_default(),
                        )
                        .unsigned(
                            "pid",
                            spawned.endpoint.pid.map(u64::from).unwrap_or_default(),
                        )
                        .string("reason", reason);
                    if let Some(binary) = self.acquire_binary() {
                        fields = fields.string("binary", binary);
                    }
                    self.logger.info(fields, "started private OpenCode server");
                    return Ok(published);
                }
                Err(message) => {
                    failures.push(format!("spawn failed: {message}"));
                    let retry_in_ms = self.arm_start_backoff();
                    let failure_count = lock(&self.state).start_failures;
                    self.logger.warn(
                        LogFields::new()
                            .field("err", Value::String(message))
                            .unsigned("failures", u64::from(failure_count))
                            .unsigned("retryInMs", retry_in_ms),
                        "could not start private OpenCode server; trying discovery",
                    );
                }
            }
        }

        self.ensure_not_stopped(stop_generation)?;

        let discovered = match &self.options.discover {
            Some(discover) => (discover)().await,
            None => self.default_discover().await,
        };
        let discovered = match discovered {
            Ok(discovered) => discovered,
            Err(message) => {
                failures.push(format!("service discovery failed: {message}"));
                let retry_in_ms = self.arm_start_backoff();
                let failure_count = lock(&self.state).start_failures;
                self.logger.warn(
                    LogFields::new()
                        .field("err", Value::String(message))
                        .unsigned("failures", u64::from(failure_count))
                        .unsigned("retryInMs", retry_in_ms),
                    "OpenCode service discovery failed",
                );
                None
            }
        };

        if let Some(discovered) = discovered {
            let published = self.publish_guarded(discovered.clone(), stop_generation)?;
            {
                let mut state = lock(&self.state);
                state.reprobe = false;
                state.start_failures = 0;
                state.start_backoff_until = None;
            }
            let mut fields = LogFields::new().string(
                "url",
                display_upstream_url(Some(&discovered.url)).unwrap_or_default(),
            );
            if let Some(pid) = discovered.pid {
                fields = fields.unsigned("pid", u64::from(pid));
            }
            self.logger
                .info(fields, "using discovered OpenCode service");
            return Ok(published);
        }
        failures.push("no running OpenCode background service was found".to_string());

        let last_error = failures.join("; ");
        lock(&self.state).last_error = Some(last_error.clone());
        Err(ApiError::unavailable(format!(
            "Unable to reach an OpenCode server. {last_error}. Install the OpenCode CLI, or set OPENCODE_SERVER_URL and OPENCODE_SERVER_PASSWORD."
        ))
        .with_code("upstream_unavailable"))
    }

    fn acquire_binary(&self) -> Option<String> {
        lock(&self.state).binary.clone()
    }

    async fn probe(&self, endpoint: &UpstreamEndpoint) -> ProbeResult {
        if let Some(probe) = &self.options.probe {
            return probe(endpoint.clone()).await;
        }
        let timeout_ms = self.options.probe_timeout_ms.unwrap_or(PROBE_TIMEOUT_MS);
        probe_endpoint(&endpoint.url, endpoint.password.as_deref(), timeout_ms).await
    }

    async fn default_discover(&self) -> Result<Option<UpstreamEndpoint>, String> {
        for descriptor in self.discovery.read_service_descriptors() {
            let Some(endpoint) = endpoint_from_descriptor(descriptor) else {
                continue;
            };
            let pid_ok = match endpoint.pid {
                None | Some(0) => true,
                Some(pid) => is_process_alive(Some(pid)),
            };
            if pid_ok && self.probe(&endpoint).await == ProbeResult::Ok {
                return Ok(Some(endpoint));
            }
        }
        Ok(None)
    }

    /// Publish an endpoint atomically with the stop/termination guard, so a
    /// stop racing the publication can never be resurrected by a late resolve.
    fn publish_guarded(
        &self,
        mut endpoint: UpstreamEndpoint,
        stop_generation: u64,
    ) -> Result<UpstreamEndpoint, ApiError> {
        let mut state = lock(&self.state);
        if state.terminated {
            return Err(shutting_down_error());
        }
        if state.stop_generation != stop_generation {
            return Err(stopped_while_starting_error());
        }
        state.endpoint_generation = state.endpoint_generation.wrapping_add(1);
        endpoint.generation = state.endpoint_generation;
        state.endpoint = Some(endpoint.clone());
        state.remembered = Some(endpoint.clone());
        self.remember_password(endpoint.password.as_deref());
        Ok(endpoint)
    }

    /// Publish a freshly spawned endpoint and consume the start-reason flags in
    /// the same critical section.
    ///
    /// The child must still be the adopted, live child: a start whose child
    /// died immediately after readiness is never published as healthy.
    fn publish_spawned(
        &self,
        child: &ChildHandle,
        mut endpoint: UpstreamEndpoint,
        stop_generation: u64,
    ) -> PublishOutcome {
        let mut state = lock(&self.state);
        if state.terminated {
            return PublishOutcome::Rejected(shutting_down_error());
        }
        if state.stop_generation != stop_generation {
            return PublishOutcome::Rejected(stopped_while_starting_error());
        }
        let adopted_alive = state.child.as_ref().is_some_and(|adopted| {
            adopted.id == child.id && !adopted.is_exited() && is_process_alive(Some(child.pid))
        });
        if !adopted_alive {
            let exit = child.exit_rx.borrow().clone();
            return PublishOutcome::ChildExited {
                code: exit.as_ref().and_then(|info| info.code),
                signal: exit.as_ref().and_then(|info| info.signal),
            };
        }
        state.endpoint_generation = state.endpoint_generation.wrapping_add(1);
        endpoint.generation = state.endpoint_generation;
        state.endpoint = Some(endpoint.clone());
        state.remembered = Some(endpoint.clone());
        state.reprobe = false;
        state.last_started_at = Some(now_ms());
        state.start_failures = 0;
        state.start_backoff_until = None;
        self.remember_password(endpoint.password.as_deref());
        let reason = next_start_reason(&mut state);
        state.started_once = true;
        PublishOutcome::Published { endpoint, reason }
    }

    fn arm_start_backoff(&self) -> u64 {
        let mut state = lock(&self.state);
        state.start_failures = state.start_failures.saturating_add(1);
        let factor = 1u64
            .checked_shl(state.start_failures.min(30))
            .unwrap_or(u64::MAX);
        let delay_ms = START_BACKOFF_BASE_MS
            .saturating_mul(factor)
            .min(START_BACKOFF_MAX_MS);
        state.start_backoff_until = Some(Instant::now() + Duration::from_millis(delay_ms));
        delay_ms
    }

    async fn spawn(&self, stop_generation: u64) -> Result<Spawned, String> {
        {
            let mut state = lock(&self.state);
            state.stopping = false;
            if state.terminated {
                return Err("upstream is shutting down".to_string());
            }
            if state.stop_generation != stop_generation {
                return Err("The upstream was stopped while it was starting.".to_string());
            }
        }
        let mut binary = lock(&self.state).binary.clone();
        if binary.is_none() {
            // Keep the blocking binary lookup outside the state lock so a
            // concurrent stop can win while discovery/preparation is running;
            // `spawn_on_port` re-checks the stop generation under the lock
            // before creating any child.
            let found = (self.find_binary)(self.config.upstream_bin.as_deref())
                .map(|path| path.to_string_lossy().into_owned());
            let mut state = lock(&self.state);
            if state.binary.is_none() {
                state.binary = found;
            }
            binary = state.binary.clone();
        }
        let Some(binary) = binary else {
            return Err(missing_binary_message());
        };

        let log_dir = self.config.data_dir.join("logs");
        std::fs::create_dir_all(&log_dir)
            .map_err(|error| format!("could not create the OpenCode log directory: {error}"))?;
        std::fs::create_dir_all(&self.config.workdir).map_err(|error| {
            format!("could not create the OpenCode workspace directory: {error}")
        })?;

        let mut binary = binary;
        let mut rediscovered = false;
        loop {
            let mut last_error = "unknown error".to_string();
            let mut retry_with_rediscovered_binary = None;
            for attempt in 0..SPAWN_PORT_ATTEMPTS {
                let Some(port) = self.config.upstream_port.checked_add(attempt) else {
                    break;
                };
                match self
                    .spawn_on_port(port, &log_dir, &binary, stop_generation)
                    .await
                {
                    Ok(spawned) => {
                        if lock(&self.state).terminated {
                            spawned.child.send_signal(ChildSignal::Kill);
                            spawned.decision.complete(false);
                            return Err("upstream is shutting down".to_string());
                        }
                        self.adopt(&spawned.child);
                        if let Some(hook) = &self.options.after_child_adopted {
                            hook(spawned.child.pid, spawned.child.exited.clone()).await;
                        }
                        return Ok(spawned);
                    }
                    Err(error) => {
                        last_error = error;
                        if !port_in_use_regex().is_match(&last_error) {
                            if !rediscovered && binary_path_failure(&last_error) {
                                rediscovered = true;
                                {
                                    let mut state = lock(&self.state);
                                    if state.binary.as_deref() == Some(binary.as_str()) {
                                        state.binary = None;
                                    }
                                }
                                let found = (self.find_binary)(self.config.upstream_bin.as_deref())
                                    .map(|path| path.to_string_lossy().into_owned());
                                let mut state = lock(&self.state);
                                if state.binary.is_none() {
                                    state.binary = found;
                                }
                                let replacement = state.binary.clone();
                                drop(state);
                                if let Some(replacement) = replacement {
                                    retry_with_rediscovered_binary = Some(replacement);
                                    break;
                                }
                                if self.config.upstream_bin.is_some() {
                                    return Err(missing_binary_message());
                                }
                            }
                            return Err(last_error);
                        }
                    }
                }
            }
            let Some(replacement) = retry_with_rediscovered_binary else {
                return Err(last_error);
            };
            binary = replacement;
        }
    }

    fn adopt(&self, child: &ChildHandle) {
        let previous = lock(&self.state).child.replace(child.clone());
        if let Some(previous) = previous {
            if previous.id != child.id && !previous.is_exited() {
                self.logger.warn(
                    LogFields::new().unsigned("pid", u64::from(previous.pid)),
                    "terminating the previous OpenCode server before starting a new one",
                );
                previous.send_signal(ChildSignal::Kill);
            }
        }
    }

    async fn spawn_on_port(
        &self,
        port: u16,
        log_dir: &Path,
        binary: &str,
        stop_generation: u64,
    ) -> Result<Spawned, String> {
        let args: Vec<String> = [
            "serve".to_string(),
            "--hostname".to_string(),
            self.config.upstream_host.clone(),
            "--port".to_string(),
            port.to_string(),
        ]
        .into_iter()
        .chain(self.config.upstream_extra_args.iter().cloned())
        .collect();
        self.logger.debug(
            LogFields::new()
                .string("binary", binary)
                .field("args", json!(args)),
            "spawning OpenCode server",
        );

        // A new server's output must not be mixed with the previous one's.
        lock(&self.stderr_tail).clear();

        let log = LogWriter::open(
            port,
            log_dir,
            self.config.upstream_log_max_bytes,
            &self.logger,
            self.known_password.clone(),
        );

        let mut command = Command::new(binary);
        command.args(&args);
        command.current_dir(&self.config.workdir);
        command
            .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("NO_COLOR", "1");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // Last-chance equivalent of the Node exit hook: if the runtime drops
        // this driver task before the child is reaped, Tokio SIGKILLs it.
        // Tokio clears the flag once `wait()` reports the exit status.
        command.kill_on_drop(true);
        #[cfg(unix)]
        {
            // Put the child and every descendant it spawns into a fresh
            // process group so lifecycle signals can target the whole tree.
            command.process_group(0);
        }
        #[cfg(windows)]
        {
            command.creation_flags(0x0800_0000);
        }

        let (decision, decision_rx) = Decision::new();
        let (ready_tx, mut ready_rx) = mpsc::unbounded_channel::<Result<ReadyInfo, String>>();
        let readiness = Arc::new(Readiness {
            inner: StdMutex::new(ReadinessInner {
                settled: false,
                stdout: OutputTail::new(OUTPUT_TAIL_CHARS),
                stderr: OutputTail::new(OUTPUT_TAIL_CHARS),
            }),
            ready_tx,
            known_password: self.known_password.clone(),
        });
        let (exit_tx, exit_rx) = watch::channel::<Option<ExitInfo>>(None);
        let (signal_tx, signal_rx) = mpsc::unbounded_channel::<ChildSignal>();
        let exited = Arc::new(AtomicBool::new(false));

        // Spawn and register the child while holding the state lock: a stop()
        // either runs before this critical section (and the stop-generation
        // check aborts the spawn) or after it (and sees the registered child to
        // kill). A freshly spawned child can therefore never be missed.
        let (child, pid, stdout, stderr, child_handle, containment) = {
            let mut state = lock(&self.state);
            if state.terminated {
                return Err("upstream is shutting down".to_string());
            }
            if state.stop_generation != stop_generation {
                return Err("The upstream was stopped while it was starting.".to_string());
            }
            let mut child = command
                .spawn()
                .map_err(|error| spawn_error_message(binary, &error))?;
            let pid = child.id().unwrap_or_default();
            let containment = ChildContainment::attach(&child);
            let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
                containment.kill(&mut child, pid);
                return Err("OpenCode server child did not expose stdout/stderr pipes".to_string());
            };
            let child_id = state.next_child_id;
            state.next_child_id = state.next_child_id.wrapping_add(1);
            let child_handle = ChildHandle {
                id: child_id,
                pid,
                signal_tx: signal_tx.clone(),
                exit_rx: exit_rx.clone(),
                exited: exited.clone(),
            };
            state.live_children.insert(child_id, child_handle.clone());
            (child, pid, stdout, stderr, child_handle, containment)
        };

        let (stdout_handle, stderr_handle) = (
            spawn_reader(
                stdout,
                false,
                log.clone(),
                readiness.clone(),
                self.stderr_tail.clone(),
                self.known_password.clone(),
            ),
            spawn_reader(
                stderr,
                true,
                log.clone(),
                readiness.clone(),
                self.stderr_tail.clone(),
                self.known_password.clone(),
            ),
        );

        let weak = self.self_weak.clone();
        let child_id = child_handle.id;
        tokio::spawn(child_driver(
            child,
            pid,
            signal_rx,
            signal_tx,
            stdout_handle,
            stderr_handle,
            log,
            exit_tx,
            exited,
            decision.clone(),
            decision_rx,
            weak,
            child_id,
            containment,
        ));

        let timeout_ms = self.config.upstream_start_timeout_ms;
        let deadline = tokio::time::sleep(Duration::from_millis(timeout_ms));
        tokio::pin!(deadline);
        let mut exit_wait = exit_rx.clone();
        let outcome: Result<ReadyInfo, String> = tokio::select! {
            biased;
            ready = ready_rx.recv() => match ready {
                Some(Ok(info)) => Ok(info),
                Some(Err(message)) => Err(message),
                None => Err("OpenCode server readiness channel closed".to_string()),
            },
            _ = wait_for_exit(&mut exit_wait) => {
                let info = exit_wait.borrow().clone().unwrap_or(ExitInfo { code: None, signal: None });
                let stderr_text = readiness.settle_and_stderr_text();
                let known_password = self.known_password();
                Err(format!(
                    "OpenCode server exited before becoming ready (code={}, signal={}). stderr: {}",
                    info.code_label(),
                    info.signal_label(),
                    tail_excerpt(&stderr_text, known_password.as_deref())
                ))
            }
            _ = &mut deadline => {
                let stderr_text = readiness.settle_and_stderr_text();
                child_handle.send_signal(ChildSignal::Kill);
                let known_password = self.known_password();
                Err(format!(
                    "OpenCode server did not report readiness within {timeout_ms} ms. stderr: {}",
                    tail_excerpt(&stderr_text, known_password.as_deref())
                ))
            }
        };

        match outcome {
            Ok(info) => Ok(Spawned {
                endpoint: UpstreamEndpoint {
                    url: info.url,
                    password: Some(info.password),
                    source: EndpointSource::Spawned,
                    binary: Some(binary.to_string()),
                    pid: Some(pid),
                    version: info.version,
                    generation: 0,
                },
                child: child_handle,
                decision,
            }),
            Err(message) => {
                child_handle.send_signal(ChildSignal::Kill);
                decision.complete(false);
                Err(message)
            }
        }
    }

    fn on_child_exit(&self, child_id: u64, info: &ExitInfo) {
        let mut state = lock(&self.state);
        if state.stopping {
            return;
        }
        if state.child.as_ref().map(|child| child.id) != Some(child_id) {
            return;
        }
        let code = info.code.map(Value::from).unwrap_or(Value::Null);
        let signal = info
            .signal
            .map(|signal| Value::String(signal_name(signal)))
            .unwrap_or(Value::Null);
        self.logger.error(
            LogFields::new().field("code", code).field("signal", signal),
            "OpenCode server process exited",
        );
        state.last_error = Some(format!(
            "OpenCode server exited (code={}, signal={})",
            info.code_label(),
            info.signal_label()
        ));
        state.endpoint = None;
        state.child = None;
        state.remembered = None;
    }
}

struct Spawned {
    endpoint: UpstreamEndpoint,
    child: ChildHandle,
    decision: Arc<Decision>,
}

enum PublishOutcome {
    Published {
        endpoint: UpstreamEndpoint,
        reason: &'static str,
    },
    ChildExited {
        code: Option<i32>,
        signal: Option<i32>,
    },
    Rejected(ApiError),
}

fn remembered_endpoint(state: &State) -> Option<UpstreamEndpoint> {
    let remembered = state.remembered.clone()?;
    if remembered.source != EndpointSource::Spawned {
        return Some(remembered);
    }
    match &state.child {
        Some(child) if !child.is_exited() => Some(remembered),
        _ => None,
    }
}

fn endpoint_from_descriptor(descriptor: ServiceDescriptor) -> Option<UpstreamEndpoint> {
    let url = Url::parse(descriptor.url.trim_end_matches('/')).ok()?;
    Some(UpstreamEndpoint {
        url,
        password: descriptor.password,
        source: EndpointSource::Discovered,
        binary: None,
        pid: descriptor.pid,
        version: descriptor.version,
        generation: 0,
    })
}

fn next_start_reason(state: &mut State) -> &'static str {
    if state.stopped {
        state.stopped = false;
        state.stale_pending = false;
        state.invalidated_pending = false;
        return "restart";
    }
    if state.stale_pending {
        state.stale_pending = false;
        state.invalidated_pending = false;
        return "stale";
    }
    if state.invalidated_pending {
        state.invalidated_pending = false;
        return "invalidated";
    }
    if state.started_once {
        "restart"
    } else {
        "initial"
    }
}

fn spawn_error_message(binary: &str, error: &std::io::Error) -> String {
    let code = match error.raw_os_error() {
        Some(2) => Some("ENOENT"),
        Some(8) => Some("ENOEXEC"),
        Some(11) => Some("EAGAIN"),
        Some(13) => Some("EACCES"),
        _ => None,
    };
    match code {
        Some(code) => format!("spawn {binary} {code}"),
        None => format!("spawn {binary}: {error}"),
    }
}

fn binary_path_failure(message: &str) -> bool {
    message.ends_with(" ENOENT") || message.ends_with(" EACCES")
}

async fn wait_for_exit(receiver: &mut watch::Receiver<Option<ExitInfo>>) {
    loop {
        if receiver.borrow().is_some() {
            return;
        }
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(unix)]
fn signal_process_group(pid: u32, signal: i32) {
    let Ok(pid) = i32::try_from(pid) else {
        return;
    };
    // SAFETY: plain signal delivery to the process group led by the child we
    // spawned in its own group. Fall back to the direct PID if group signalling
    // is unavailable.
    unsafe {
        if libc::killpg(pid, signal) != 0 {
            libc::kill(pid, signal);
        }
    }
}

#[cfg(windows)]
mod win_job {
    use std::ffi::c_void;
    use std::ptr;

    #[repr(C)]
    struct JobObjectBasicLimitInformation {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: u32,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: u32 = 9;

    #[link(name = "kernel32")]
    extern "system" {
        fn CreateJobObjectW(attributes: *mut c_void, name: *const u16) -> *mut c_void;
        fn SetInformationJobObject(
            job: *mut c_void,
            info_class: u32,
            info: *const c_void,
            length: u32,
        ) -> i32;
        fn AssignProcessToJobObject(job: *mut c_void, process: *mut c_void) -> i32;
        fn TerminateJobObject(job: *mut c_void, exit_code: u32) -> i32;
        fn CloseHandle(handle: *mut c_void) -> i32;
    }

    pub struct JobHandle {
        handle: isize,
    }

    impl JobHandle {
        pub fn assign(process: *mut c_void) -> Option<Self> {
            // SAFETY: plain Win32 job-object calls with checked handles; every
            // created handle is closed on failure or by Drop.
            unsafe {
                let job = CreateJobObjectW(ptr::null_mut(), ptr::null());
                if job.is_null() {
                    return None;
                }
                let mut info: JobObjectExtendedLimitInformation = std::mem::zeroed();
                info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                let configured = SetInformationJobObject(
                    job,
                    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    &info as *const _ as *const c_void,
                    std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
                );
                if configured == 0 || AssignProcessToJobObject(job, process) == 0 {
                    CloseHandle(job);
                    return None;
                }
                Some(Self {
                    handle: job as isize,
                })
            }
        }

        pub fn terminate(&self) {
            // SAFETY: the handle is owned by this JobHandle until Drop.
            unsafe {
                TerminateJobObject(self.handle as *mut c_void, 1);
            }
        }
    }

    impl Drop for JobHandle {
        fn drop(&mut self) {
            // SAFETY: the handle is owned by this JobHandle and closed once.
            unsafe {
                CloseHandle(self.handle as *mut c_void);
            }
        }
    }
}

struct ChildContainment {
    #[cfg(windows)]
    job: Option<win_job::JobHandle>,
}

impl ChildContainment {
    fn attach(child: &Child) -> Self {
        #[cfg(windows)]
        {
            let job = child
                .raw_handle()
                .and_then(|handle| win_job::JobHandle::assign(handle));
            Self { job }
        }
        #[cfg(not(windows))]
        {
            let _ = child;
            Self {}
        }
    }

    fn terminate(&self, child: &mut Child, pid: u32) {
        #[cfg(unix)]
        {
            let _ = child;
            // Start with the direct child, matching the oracle's output exactly;
            // remaining descendants are killed as a group once the child exits
            // or after the SIGKILL escalation below.
            if let Ok(pid) = i32::try_from(pid) {
                // SAFETY: plain signal delivery to the PID we spawned.
                unsafe {
                    libc::kill(pid, libc::SIGTERM);
                }
            }
        }
        #[cfg(windows)]
        {
            let _ = pid;
            if let Some(job) = &self.job {
                job.terminate();
            }
            let _ = child.start_kill();
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = pid;
            let _ = child.start_kill();
        }
    }

    fn kill(&self, child: &mut Child, pid: u32) {
        #[cfg(unix)]
        {
            let _ = child;
            signal_process_group(pid, libc::SIGKILL);
        }
        #[cfg(windows)]
        {
            let _ = pid;
            if let Some(job) = &self.job {
                job.terminate();
            }
            let _ = child.start_kill();
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = pid;
            let _ = child.start_kill();
        }
    }

    fn reap_descendants(&self, child: &mut Child, pid: u32) {
        #[cfg(unix)]
        {
            let _ = child;
            // The direct child is already reaped. Kill anything left in its
            // process group so crash cleanup does not leak helpers.
            signal_process_group(pid, libc::SIGKILL);
        }
        #[cfg(windows)]
        {
            let _ = child;
            let _ = pid;
            if let Some(job) = &self.job {
                job.terminate();
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (child, pid);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn child_driver(
    mut child: Child,
    pid: u32,
    mut signal_rx: mpsc::UnboundedReceiver<ChildSignal>,
    signal_keep: mpsc::UnboundedSender<ChildSignal>,
    mut stdout_handle: JoinHandle<()>,
    mut stderr_handle: JoinHandle<()>,
    log: Arc<LogWriter>,
    exit_tx: watch::Sender<Option<ExitInfo>>,
    exited: Arc<AtomicBool>,
    decision: Arc<Decision>,
    mut decision_rx: watch::Receiver<bool>,
    weak: Weak<Shared>,
    child_id: u64,
    containment: ChildContainment,
) {
    let status = loop {
        tokio::select! {
            result = child.wait() => break result.ok(),
            signal = signal_rx.recv() => {
                match signal {
                    Some(ChildSignal::Terminate) => containment.terminate(&mut child, pid),
                    Some(ChildSignal::Kill) => containment.kill(&mut child, pid),
                    None => {}
                }
            }
        }
    };
    let _ = signal_keep;
    containment.reap_descendants(&mut child, pid);

    let drain = async {
        let _ = (&mut stdout_handle).await;
        let _ = (&mut stderr_handle).await;
    };
    if tokio::time::timeout(Duration::from_millis(READER_DRAIN_TIMEOUT_MS), drain)
        .await
        .is_err()
    {
        stdout_handle.abort();
        stderr_handle.abort();
    }
    log.flush_and_close();
    let info = status.map(ExitInfo::from_status).unwrap_or(ExitInfo {
        code: None,
        signal: None,
    });
    exited.store(true, Ordering::Release);
    if let Some(shared) = weak.upgrade() {
        lock(&shared.state).live_children.remove(&child_id);
    }
    let _ = exit_tx.send(Some(info.clone()));
    let _ = decision_rx.wait_for(|decided| *decided).await;
    if decision.handed_off() {
        if let Some(shared) = weak.upgrade() {
            shared.on_child_exit(child_id, &info);
        }
    }
}

#[derive(Debug, Clone)]
struct ReadyInfo {
    url: Url,
    password: String,
    version: Option<String>,
}

struct ReadinessInner {
    settled: bool,
    stdout: OutputTail,
    stderr: OutputTail,
}

struct Readiness {
    inner: StdMutex<ReadinessInner>,
    ready_tx: mpsc::UnboundedSender<Result<ReadyInfo, String>>,
    known_password: Arc<StdMutex<Option<String>>>,
}

impl Readiness {
    fn inspect(&self, chunk: &str, stderr: bool) {
        let found = {
            let mut inner = lock(&self.inner);
            if inner.settled {
                return;
            }
            let combined = if stderr {
                inner.stderr.push(chunk)
            } else {
                inner.stdout.push(chunk)
            };
            let listen = listen_regex().captures(combined);
            let password = password_regex().captures(combined);
            match (listen, password) {
                (Some(listen), Some(password)) => {
                    let url = listen
                        .get(1)
                        .map(|matched| matched.as_str())
                        .unwrap_or_default()
                        .trim_end_matches('/')
                        .to_string();
                    let password = password
                        .get(1)
                        .map(|matched| matched.as_str())
                        .unwrap_or_default()
                        .to_string();
                    *lock(&self.known_password) = Some(password.clone());
                    let version = version_regex()
                        .captures(combined)
                        .and_then(|captures| captures.get(1))
                        .map(|matched| matched.as_str().to_string());
                    inner.settled = true;
                    Some((url, password, version))
                }
                _ => None,
            }
        };
        let Some((url, password, version)) = found else {
            return;
        };
        match Url::parse(&url) {
            Ok(url) => {
                let _ = self.ready_tx.send(Ok(ReadyInfo {
                    url,
                    password,
                    version,
                }));
            }
            Err(error) => {
                let safe_url = redact_upstream_secret(&url, Some(&password));
                let _ = self.ready_tx.send(Err(format!(
                    "OpenCode server reported an invalid URL {safe_url}: {error}"
                )));
            }
        }
    }

    fn settle_and_stderr_text(&self) -> String {
        let mut inner = lock(&self.inner);
        inner.settled = true;
        inner.stderr.text().to_string()
    }
}

struct Utf8StreamDecoder {
    pending: Vec<u8>,
}

impl Utf8StreamDecoder {
    fn new() -> Self {
        Self {
            pending: Vec::new(),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> String {
        self.pending.extend_from_slice(bytes);
        let mut output = String::new();
        loop {
            match std::str::from_utf8(&self.pending) {
                Ok(valid) => {
                    output.push_str(valid);
                    self.pending.clear();
                    break;
                }
                Err(error) => {
                    let valid_up_to = error.valid_up_to();
                    let error_len = error.error_len();
                    if valid_up_to > 0 {
                        if let Ok(prefix) = std::str::from_utf8(&self.pending[..valid_up_to]) {
                            output.push_str(prefix);
                        }
                    }
                    match error_len {
                        Some(invalid_len) => {
                            output.push('\u{FFFD}');
                            self.pending.drain(..valid_up_to + invalid_len);
                        }
                        None => {
                            self.pending.drain(..valid_up_to);
                            break;
                        }
                    }
                }
            }
        }
        output
    }

    fn finish(&mut self) -> String {
        if self.pending.is_empty() {
            return String::new();
        }
        let tail = String::from_utf8_lossy(&self.pending).into_owned();
        self.pending.clear();
        tail
    }
}

fn spawn_reader<R>(
    mut reader: R,
    stderr: bool,
    log: Arc<LogWriter>,
    readiness: Arc<Readiness>,
    stderr_tail: Arc<StdMutex<StderrTail>>,
    known_password: Arc<StdMutex<Option<String>>>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut decoder = Utf8StreamDecoder::new();
        let mut buffer = [0u8; 8_192];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) => break,
                Ok(count) => {
                    let text = decoder.push(&buffer[..count]);
                    feed_chunk(
                        &text,
                        stderr,
                        &log,
                        &readiness,
                        &stderr_tail,
                        &known_password,
                    );
                }
                Err(_) => break,
            }
        }
        let tail = decoder.finish();
        feed_chunk(
            &tail,
            stderr,
            &log,
            &readiness,
            &stderr_tail,
            &known_password,
        );
    })
}

fn feed_chunk(
    text: &str,
    stderr: bool,
    log: &LogWriter,
    readiness: &Readiness,
    stderr_tail: &StdMutex<StderrTail>,
    known_password: &StdMutex<Option<String>>,
) {
    if text.is_empty() {
        return;
    }
    // Parse readiness before writing so a password arriving in the same read
    // as later output is already available to literal redaction.
    readiness.inspect(text, stderr);
    log.write_chunk(text);
    if stderr {
        lock(stderr_tail).push(&redact_with_password_slot(text, known_password));
    }
}

struct LogWriter {
    inner: StdMutex<LogWriterInner>,
    logger: Logger,
    port: u16,
    path: PathBuf,
    cap_bytes: u64,
    known_password: Arc<StdMutex<Option<String>>>,
}

struct LogWriterInner {
    active: bool,
    file: Option<std::fs::File>,
    bytes: u64,
    pending_line: String,
    discarding: bool,
    closed: bool,
}

impl LogWriter {
    fn open(
        port: u16,
        log_dir: &Path,
        cap_bytes: u64,
        logger: &Logger,
        known_password: Arc<StdMutex<Option<String>>>,
    ) -> Arc<Self> {
        let path = log_dir.join(format!("opencode-{port}.log"));
        let mut active = true;
        let mut file = None;
        let mut bytes = 0;
        if std::fs::metadata(&path)
            .map(|metadata| metadata.is_dir())
            .unwrap_or(false)
        {
            active = false;
            logger.warn(
                LogFields::new()
                    .unsigned("port", u64::from(port))
                    .string("path", path.to_string_lossy().into_owned()),
                "could not write the OpenCode server log file",
            );
        } else {
            match std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
            {
                Ok(opened) => {
                    bytes = opened
                        .metadata()
                        .map(|metadata| metadata.len())
                        .unwrap_or(0);
                    file = Some(opened);
                }
                Err(error) => {
                    active = false;
                    logger.warn(
                        LogFields::new()
                            .string("err", error.to_string())
                            .unsigned("port", u64::from(port)),
                        "could not write the OpenCode server log file",
                    );
                }
            }
        }
        Arc::new(Self {
            inner: StdMutex::new(LogWriterInner {
                active,
                file,
                bytes,
                pending_line: String::new(),
                discarding: false,
                closed: false,
            }),
            logger: logger.clone(),
            port,
            path,
            cap_bytes,
            known_password,
        })
    }

    fn write_chunk(&self, chunk: &str) {
        let mut inner = lock(&self.inner);
        if !inner.active || inner.closed || chunk.is_empty() {
            return;
        }
        let mut remainder = chunk;
        if inner.discarding {
            match remainder.find('\n') {
                None => return,
                Some(index) => {
                    inner.discarding = false;
                    self.write_log_text(&mut inner, TRUNCATED_LINE_NOTICE);
                    remainder = &remainder[index + 1..];
                }
            }
        }
        inner.pending_line.push_str(remainder);
        while let Some(newline) = inner.pending_line.find('\n') {
            let line: String = inner.pending_line.drain(..=newline).collect();
            if inner.discarding {
                inner.discarding = false;
                self.write_log_text(&mut inner, TRUNCATED_LINE_NOTICE);
            } else {
                self.write_log_text(&mut inner, &line);
            }
        }
        if !inner.discarding && utf16_len(&inner.pending_line) > MAX_LOG_PARTIAL_LINE_CHARS {
            let pending = std::mem::take(&mut inner.pending_line);
            self.write_log_text(&mut inner, &pending);
            inner.discarding = true;
        }
    }

    fn write_log_text(&self, inner: &mut LogWriterInner, text: &str) {
        if !inner.active || text.is_empty() {
            return;
        }
        let redacted = redact_with_password_slot(text, &self.known_password);
        self.append_redacted(inner, &redacted);
    }

    fn append_redacted(&self, inner: &mut LogWriterInner, payload: &str) {
        if !inner.active {
            return;
        }
        let size = payload.len() as u64;
        if self.cap_bytes > 0
            && inner.bytes > 0
            && inner.bytes.saturating_add(size) > self.cap_bytes
        {
            self.rotate(inner);
            if !inner.active {
                return;
            }
        }
        let Some(file) = inner.file.as_mut() else {
            return;
        };
        if let Err(error) = file.write_all(payload.as_bytes()) {
            inner.active = false;
            inner.file = None;
            self.logger.warn(
                LogFields::new()
                    .string("err", error.to_string())
                    .unsigned("port", u64::from(self.port)),
                "could not write the OpenCode server log file",
            );
            return;
        }
        inner.bytes = inner.bytes.saturating_add(size);
    }

    fn rotate(&self, inner: &mut LogWriterInner) {
        if inner.file.take().is_none() {
            return;
        }
        inner.bytes = 0;
        match std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&self.path)
        {
            Ok(file) => inner.file = Some(file),
            Err(error) => {
                inner.active = false;
                self.logger.warn(
                    LogFields::new()
                        .string("err", error.to_string())
                        .unsigned("port", u64::from(self.port)),
                    "could not write the OpenCode server log file",
                );
            }
        }
    }

    fn flush_and_close(&self) {
        let mut inner = lock(&self.inner);
        if inner.closed {
            return;
        }
        if inner.active {
            if inner.discarding {
                inner.discarding = false;
                self.write_log_text(&mut inner, TRUNCATED_LINE_NOTICE);
            }
            if !inner.pending_line.is_empty() {
                let tail = std::mem::take(&mut inner.pending_line);
                self.write_log_text(&mut inner, &tail);
            }
            if let Some(file) = inner.file.take() {
                drop(file);
            }
            inner.active = false;
        }
        inner.closed = true;
    }
}
