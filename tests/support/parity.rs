//! Golden fixture replay harness and the explicit normalization allowlist.
//!
//! A scenario starts the Rust gateway against a scripted fake upstream, sends
//! the scenario's client requests, and compares the normalized observable
//! result with the committed golden fixture: client status/headers/body/SSE
//! frames, upstream requests, persisted data files, metrics exposition and
//! captured gateway logs.
//!
//! The fixtures under `tests/fixtures/parity/` were captured from the last
//! TypeScript/Node oracle before the switchover (task 19 of the Rust rewrite).
//! They are now the permanent executable record of the contract; this harness
//! never starts Node and `cargo test` needs no Node toolchain.
//!
//! Normalization is deliberately narrow. Every rule below is reviewed against
//! the compatibility boundary in spec §7.6 plus documented dynamic fields:
//!
//! * Transport artifacts: header name casing/order, `Date`/`Server`/
//!   `Connection`/`Keep-Alive`, and transfer framing (`Content-Length`/
//!   `Transfer-Encoding`, chunk boundaries). JSON whitespace/key order and
//!   equivalent numeric spellings are canonicalized. SSE framing is parsed into
//!   `(event, data, comments)` records so chunk boundaries do not matter.
//! * Per-run environment values: the allocated gateway/upstream ports, temp
//!   data-directory paths, the upstream password, and the API key are replaced
//!   with fixed placeholders.
//! * Documented dynamic fields: uptime/clock fields (`uptimeSeconds`, `uptime`,
//!   `startedAt`, `startedAtMs`, `lastStartedAt`, `since`, `drainingSince`,
//!   `sinceMs`, `untilMs`, `fetchedAt`, `refreshedAt`, `ageMs`,
//!   `models_age_ms`, `modelsAgeMs`, `checkedAt`, `lastFailureAt`,
//!   `lastSuccessAt`, `cooldownUntil`, `lastConnectedAt`, `lastFrameAt`,
//!   `lastReconnectAt`, `at`, `atMs`, `createdAt`, `lastUsedAt`, `expiresAt`,
//!   `pid`, top-level `port`), gateway-log dynamic fields (`time`,
//!   `responseTime`, `durationMs`, `firstTokenMs`, `elapsedMs`, `remotePort`),
//!   and the epoch-second `created`/`created_at` fields when they are near the
//!   test clock. Null stays null; numbers/strings become typed placeholders.
//!   The host-installed CLI discovery path (`upstream.binary` in
//!   `/admin/status`) is environment-specific (macOS Homebrew vs Linux
//!   `PATH`/null), so both sides canonicalize that field to `<binary>` before
//!   comparison; process scenarios still compare the configured CLI path via
//!   their fake-CLI replacements.
//! * Generated response ids (`chatcmpl-<32hex>`, `cmpl-<32hex>`,
//!   `resp_/msg_/rs_/fc_/call_/turn_<24|32hex>`) are identity-mapped: one raw
//!   id maps to one stable `<prefix#n>` placeholder for the whole response/file
//!   normalizer, so repeated occurrences of the same id stay equal and
//!   distinct ids stay distinct (a gateway that re-ids every chunk now fails).
//!   The Anthropic thinking `signature` is base64-decoded and
//!   `opencode-api:<id>` becomes `<signature:<mapped-id>>` using the same map,
//!   proving the signature names the same message id (and a different id would
//!   produce a distinct placeholder). Generated UUID v4 request ids (callers
//!   with no/invalid `x-request-id`) are identity-mapped as `<reqid#n>` across
//!   the whole side result, so the response header, access logs and
//!   completion/error logs must all reference the same generated id.
//! * Gateway logs (stdout/stderr captured for `capture_logs` scenarios): each
//!   non-empty JSON line is parsed and normalized with the same dynamic-field
//!   and generated-id rules (timestamps, ports/paths, request timings, remote
//!   port). Every request/error/completion event keeps its exact order; the
//!   three concurrent-boot records (`Server listening at ...`,
//!   `opencode-api listening`, `OpenCode upstream ready`) are compared as a
//!   sorted startup multiset because boot tasks interleave nondeterministically.
//!   Non-JSON stderr lines only get environment-string replacement. Every
//!   message, level, field, serializer and redaction marker is compared.
//! * Upstream requests: method, path, query (pairs sorted because query
//!   parameter order is not semantic in HTTP), `authorized`, body (JSON
//!   canonicalized with prompt strings exact) and headers are compared after
//!   dropping only client-library/transport headers that carry no application
//!   semantics: `host`, `connection`, `content-length`, `user-agent`,
//!   `accept-encoding`, `accept-language`, `sec-fetch-mode`, `priority`, `te`.
//!   `authorization`, `content-type`, `accept` and every other header are
//!   compared exactly (the upstream is our fake, not a generic server).
//! * Metrics: Prometheus families are parsed with labels sorted (label order is
//!   exposition formatting) and numeric spelling canonicalized.
//!   - Application `opencode_api_*` metrics keep exact labels and values, except
//!     duration histograms (`http_request_duration_seconds`,
//!     `upstream_request_duration_seconds`, `time_to_first_token_seconds`)
//!     whose `_bucket`/`_sum` timing values are normalized; `_count` and all
//!     counters/gauges stay exact.
//!   - Default `opencode_api_process_*`/`opencode_api_nodejs_*` families compare
//!     name/type/help only; runtime values/labels are dropped because they are
//!     runtime-specific. The four Linux-only prom-client procfs families
//!     (`process_virtual_memory_bytes`, `process_heap_bytes`,
//!     `process_open_fds`, `process_max_fds`) are excluded entirely so fixtures
//!     are portable between macOS and Linux. For the stable labeled default
//!     families (`nodejs_version_info`, the three `nodejs_heap_space_size_*`
//!     families) the sample count and sorted label KEY set are compared (values
//!     remain runtime-dependent); libuv/V8-internal handle/GC/event-loop sample
//!     sets are not compared.
//! * Persisted files: JSON/JSONL are canonicalized; idempotency `bodyBase64`
//!   payloads are decoded and normalized with the response normalizer. Files
//!   whose replay body has no declared JSON/SSE content type (the v1 replay
//!   contract sends raw bytes as `application/octet-stream`) are detected
//!   by JSON/SSE shape before generated ids and timestamps are normalized.
//! * Independent background request ordering: the three concurrent catalogue
//!   reads (`GET /api/model`, `/api/provider`, `/api/agent`) are sorted within
//!   each contiguous group, and best-effort session cleanup
//!   (`DELETE /api/session/{id}`) requests are compared as a path-sorted set at
//!   the end. Their arrival order is scheduling-dependent in both runtimes and
//!   carries no contract; every request and its body/headers is still compared.
//!   Process scenarios clear the fake-upstream log after all boot warm-up
//!   requests (catalogue + event stream) settle, then compare only the
//!   requests triggered by the scenario.
//! * Process scenarios additionally replace the per-run fake-CLI path/directory
//!   and the allocated internal CLI port (`upstream.port` and the
//!   `logs/opencode-<port>.log` filename) with fixed placeholders.
//!
//! Anything else that differs is a semantic mismatch and fails the gate.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use reqwest::header::HeaderMap;
use serde_json::{json, Map, Value};

use super::fake_upstream::{FakeUpstream, RecordedRequest, UpstreamScript};
use super::rust_gateway::{EnvOverrides, RustGateway, PARITY_API_KEY, PARITY_REQUEST_ID};

// ---------------------------------------------------------------------------
// Scenario and request description
// ---------------------------------------------------------------------------

/// How a request authenticates to the gateway.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthMode {
    /// Bearer [`PARITY_API_KEY`], unless the request sets its own credential.
    Default,
    /// Send no credential at all.
    None,
    /// `Authorization: Bearer <key>`.
    Bearer(String),
    /// `x-api-key: <key>`.
    XApiKey(String),
    /// `Authorization: Basic base64(<key>:)`.
    BasicKey(String),
}

/// One client request in a scenario.
#[derive(Clone, Debug)]
pub struct RequestSpec {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: BodyKind,
    pub auth: AuthMode,
    pub request_id: Option<String>,
    /// Drop the connection after the response head/first frame plus this delay
    /// instead of reading the body (cancellation/disconnect scenarios).
    pub drop_after: Option<Duration>,
    /// Sleep before sending this request (for state that settles asynchronously,
    /// such as a reconnected event stream).
    pub delay_before: Option<Duration>,
    /// Run this request concurrently while later scenario requests execute
    /// (operator cancellation scenarios); its response stays at its index.
    pub spawn: bool,
    pub timeout: Duration,
}

#[derive(Clone, Debug)]
pub enum BodyKind {
    None,
    Json(Value),
    Raw(String),
}

impl RequestSpec {
    pub fn new(method: &str, path: impl Into<String>) -> Self {
        Self {
            method: method.to_owned(),
            path: path.into(),
            headers: Vec::new(),
            body: BodyKind::None,
            auth: AuthMode::Default,
            request_id: Some(PARITY_REQUEST_ID.to_owned()),
            drop_after: None,
            delay_before: None,
            spawn: false,
            timeout: Duration::from_secs(60),
        }
    }

    pub fn get(path: impl Into<String>) -> Self {
        Self::new("GET", path)
    }

    pub fn post(path: impl Into<String>) -> Self {
        Self::new("POST", path)
    }

    pub fn delete(path: impl Into<String>) -> Self {
        Self::new("DELETE", path)
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub fn json(mut self, body: Value) -> Self {
        self.body = BodyKind::Json(body);
        self
    }

    pub fn raw(mut self, body: impl Into<String>) -> Self {
        self.body = BodyKind::Raw(body.into());
        self
    }

    pub fn auth(mut self, auth: AuthMode) -> Self {
        self.auth = auth;
        self
    }

    pub fn no_auth(mut self) -> Self {
        self.auth = AuthMode::None;
        self
    }

    pub fn no_request_id(mut self) -> Self {
        self.request_id = None;
        self
    }

    pub fn request_id(mut self, id: impl Into<String>) -> Self {
        self.request_id = Some(id.into());
        self
    }

    pub fn drop_after(mut self, delay: Duration) -> Self {
        self.drop_after = Some(delay);
        self
    }

    pub fn delay_before(mut self, delay: Duration) -> Self {
        self.delay_before = Some(delay);
        self
    }

    pub fn spawn(mut self) -> Self {
        self.spawn = true;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

/// One differential scenario.
#[derive(Clone, Debug)]
pub struct Scenario {
    pub name: &'static str,
    pub env: EnvOverrides,
    pub script: UpstreamScript,
    pub requests: Vec<RequestSpec>,
    /// Extra settle time after the fake upstream saw the boot warm-up requests.
    pub warmup_ms: u64,
    /// Time to let background cleanup (session deletes, interrupts) settle.
    pub settle_ms: u64,
    pub capture_metrics: bool,
    pub capture_files: bool,
    pub capture_logs: bool,
    /// Contents of a `.env` file written to a temporary working directory the
    /// gateway is started from (exercises dotenv loading without touching the
    /// repository root).
    pub env_file: Option<String>,
    /// Files written into the isolated data directory before the gateway boots
    /// (relative path -> content), e.g. a seeded `sessions.json`.
    pub seed_files: Vec<(String, String)>,
}

impl Scenario {
    pub fn new(name: &'static str, script: UpstreamScript, requests: Vec<RequestSpec>) -> Self {
        Self {
            name,
            env: EnvOverrides::new(),
            script,
            requests,
            warmup_ms: 60,
            settle_ms: 150,
            capture_metrics: false,
            capture_files: true,
            capture_logs: false,
            env_file: None,
            seed_files: Vec::new(),
        }
    }

    pub fn env(mut self, env: impl Into<EnvOverrides>) -> Self {
        self.env = env.into();
        self
    }

    pub fn env_set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(key, value);
        self
    }

    pub fn warmup_ms(mut self, ms: u64) -> Self {
        self.warmup_ms = ms;
        self
    }

    pub fn settle_ms(mut self, ms: u64) -> Self {
        self.settle_ms = ms;
        self
    }

    pub fn capture_metrics(mut self) -> Self {
        self.capture_metrics = true;
        self
    }

    pub fn no_files(mut self) -> Self {
        self.capture_files = false;
        self
    }

    pub fn capture_logs(mut self) -> Self {
        self.capture_logs = true;
        self
    }

    pub fn env_file(mut self, contents: impl Into<String>) -> Self {
        self.env_file = Some(contents.into());
        self
    }

    pub fn seed_file(
        mut self,
        relative_path: impl Into<String>,
        contents: impl Into<String>,
    ) -> Self {
        self.seed_files
            .push((relative_path.into(), contents.into()));
        self
    }
}

// ---------------------------------------------------------------------------
// Running a scenario
// ---------------------------------------------------------------------------

fn gateway_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("parity")
}

fn fixture_path(name: &str) -> std::path::PathBuf {
    gateway_dir().join(format!("{name}.json"))
}

pub(crate) fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub(crate) fn build_replacements(
    guard: &super::rust_gateway::ChildGuard,
    upstream: &FakeUpstream,
) -> Vec<(String, String)> {
    let mut pairs = vec![
        (upstream.url().to_owned(), "<UPSTREAM_URL>".to_owned()),
        (
            format!("127.0.0.1:{}", upstream.port()),
            "<UPSTREAM_HOST>".to_owned(),
        ),
        (guard.url().to_owned(), "<GATEWAY_URL>".to_owned()),
        (
            format!("127.0.0.1:{}", guard.port()),
            "<GATEWAY_HOST>".to_owned(),
        ),
        (
            guard.data_dir().to_string_lossy().into_owned(),
            "<DATA_DIR>".to_owned(),
        ),
        (
            guard.root_dir().to_string_lossy().into_owned(),
            "<TMP_DIR>".to_owned(),
        ),
        (
            upstream.password().to_owned(),
            "<UPSTREAM_PASSWORD>".to_owned(),
        ),
        (PARITY_API_KEY.to_owned(), "<API_KEY>".to_owned()),
        (
            upstream.basic_authorization(),
            "<UPSTREAM_AUTHORIZATION>".to_owned(),
        ),
    ];
    // Replace longer strings first so a root path does not partially shadow a
    // data-directory path (or a URL its host:port).
    pairs.sort_by_key(|pair| Reverse(pair.0.len()));
    pairs
}

pub(crate) fn build_templates(
    guard: &super::rust_gateway::ChildGuard,
    upstream: &FakeUpstream,
) -> Vec<(String, String)> {
    let mut pairs = vec![
        ("{{UPSTREAM_URL}}".to_owned(), upstream.url().to_owned()),
        ("{{GATEWAY_URL}}".to_owned(), guard.url().to_owned()),
        (
            "{{UPSTREAM_PASSWORD}}".to_owned(),
            upstream.password().to_owned(),
        ),
        (
            "{{DATA_DIR}}".to_owned(),
            guard.data_dir().to_string_lossy().into_owned(),
        ),
        (
            "{{TMP_DIR}}".to_owned(),
            guard.root_dir().to_string_lossy().into_owned(),
        ),
    ];
    pairs.sort_by_key(|pair| Reverse(pair.0.len()));
    pairs
}

pub(crate) async fn execute_request(
    client: &reqwest::Client,
    guard: &super::rust_gateway::ChildGuard,
    upstream: &FakeUpstream,
    spec: &RequestSpec,
) -> Value {
    let replacements = build_replacements(guard, upstream);
    let templates = build_templates(guard, upstream);
    let template_text = |text: &str| replace_text(text, &templates);
    if let Some(delay) = spec.delay_before {
        tokio::time::sleep(delay).await;
    }
    let path = template_text(&spec.path);
    let url = format!("{}{}", guard.url(), path);
    let method = reqwest::Method::from_bytes(spec.method.as_bytes()).expect("valid HTTP method");
    let mut builder = client.request(method, &url);
    let mut has_auth_header = false;
    for (name, value) in &spec.headers {
        let lower = name.to_ascii_lowercase();
        if lower == "authorization" || lower == "x-api-key" {
            has_auth_header = true;
        }
        builder = builder.header(name, template_text(value));
    }
    if !has_auth_header {
        match &spec.auth {
            AuthMode::Default => {
                builder = builder.bearer_auth(PARITY_API_KEY);
            }
            AuthMode::None => {}
            AuthMode::Bearer(key) => {
                builder = builder.bearer_auth(key);
            }
            AuthMode::XApiKey(key) => {
                builder = builder.header("x-api-key", key);
            }
            AuthMode::BasicKey(key) => {
                let token = base64::engine::general_purpose::STANDARD.encode(format!("{key}:"));
                builder = builder.header("authorization", format!("Basic {token}"));
            }
        }
    }
    let has_request_id = spec
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("x-request-id"));
    if !has_request_id {
        if let Some(id) = &spec.request_id {
            builder = builder.header("x-request-id", id);
        }
    }
    match &spec.body {
        BodyKind::None => {}
        BodyKind::Json(value) => {
            let mut value = value.clone();
            substitute_value(&mut value, &templates);
            let has_content_type = spec
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("content-type"));
            if !has_content_type {
                builder = builder.header("content-type", "application/json");
            }
            let encoded = serde_json::to_vec(&value).expect("serialize scenario JSON body");
            builder = builder.body(encoded);
        }
        BodyKind::Raw(text) => {
            builder = builder.body(template_text(text));
        }
    }
    if let Some(delay) = spec.drop_after {
        let response = match builder.timeout(spec.timeout).send().await {
            Ok(response) => response,
            Err(error) => {
                return json!({ "drop_after": format!("{delay:?}"), "error": error.to_string() });
            }
        };
        tokio::time::sleep(delay).await;
        drop(response);
        return json!({ "drop_after": format!("{delay:?}"), "dropped": true });
    }
    let response = match builder.timeout(spec.timeout).send().await {
        Ok(response) => response,
        Err(error) => {
            panic!("scenario request {url} failed: {error}");
        }
    };
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let bytes = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(error) => panic!("reading scenario response {url} failed: {error}"),
    };
    normalize_response(status, &headers, &bytes, &replacements, now_secs())
}

/// Send one request against the Rust gateway for golden replay.
pub async fn golden_request(
    client: &reqwest::Client,
    guard: &super::rust_gateway::ChildGuard,
    upstream: &FakeUpstream,
    spec: &RequestSpec,
) -> Value {
    execute_request(client, guard, upstream, spec).await
}

/// Run the boot warm-up wait, clearing the upstream log once the gateway has
/// fetched the catalogue and connected the event stream.
async fn await_warmup(upstream: &FakeUpstream, scenario: &Scenario) {
    for path in ["/api/model", "/api/provider", "/api/agent", "/api/event"] {
        let seen = upstream
            .wait_for_request(path, Duration::from_secs(10))
            .await;
        assert!(
            seen.is_some(),
            "scenario {}: gateway never requested upstream {path}; recorded: {}",
            scenario.name,
            upstream.request_summary()
        );
    }
    let extra = if scenario.warmup_ms == 0 {
        60
    } else {
        scenario.warmup_ms
    };
    tokio::time::sleep(Duration::from_millis(extra)).await;
    upstream.clear_requests();
}

/// Capture the Rust gateway's normalized observable result.
async fn capture_side(scenario: &Scenario) -> Value {
    let upstream = Arc::new(FakeUpstream::start(scenario.script.clone()).await);
    let env_dir = match &scenario.env_file {
        Some(contents) => {
            let dir = tempfile::tempdir().expect("create .env scenario working directory");
            std::fs::write(dir.path().join(".env"), contents).expect("write scenario .env");
            Some(dir)
        }
        None => None,
    };
    let cwd = env_dir.as_ref().map(|dir| dir.path().to_path_buf());
    let guard = RustGateway::start_with(
        &upstream,
        scenario.env.clone(),
        cwd,
        scenario.seed_files.clone(),
    )
    .await;
    let guard = Arc::new(guard);
    await_warmup(&upstream, scenario).await;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build scenario HTTP client");

    let mut responses: Vec<Option<Value>> = vec![None; scenario.requests.len()];
    let mut spawned = Vec::new();
    for (index, spec) in scenario.requests.iter().enumerate() {
        if spec.spawn {
            let client = client.clone();
            let guard = Arc::clone(&guard);
            let upstream = Arc::clone(&upstream);
            let spec = spec.clone();
            spawned.push((
                index,
                tokio::spawn(
                    async move { execute_request(&client, &guard, &upstream, &spec).await },
                ),
            ));
        } else {
            responses[index] = Some(execute_request(&client, &guard, &upstream, spec).await);
        }
    }
    for (index, handle) in spawned {
        responses[index] = Some(handle.await.expect("spawned scenario request panicked"));
    }
    let responses: Vec<Value> = responses
        .into_iter()
        .map(|response| response.expect("every scenario request has a response"))
        .collect();
    if scenario.settle_ms > 0 {
        tokio::time::sleep(Duration::from_millis(scenario.settle_ms)).await;
    }

    let replacements = build_replacements(&guard, &upstream);
    let now = now_secs();
    let upstream_requests = normalize_upstream_requests(&upstream.requests(), &replacements, now);

    let metrics = if scenario.capture_metrics {
        let response = client
            .get(format!("{}/metrics", guard.url()))
            .bearer_auth(PARITY_API_KEY)
            .header("x-request-id", PARITY_REQUEST_ID)
            .send()
            .await
            .expect("capture /metrics");
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let bytes = response.bytes().await.expect("read /metrics");
        let body = normalize_response(status, &headers, &bytes, &replacements, now);
        Some(json!({ "status": status, "body": body }))
    } else {
        None
    };

    let files = if scenario.capture_files {
        capture_files(guard.data_dir(), &replacements, now)
    } else {
        Value::Object(Map::new())
    };

    let mut result = json!({
        "scenario": scenario.name,
        "responses": responses,
        "upstream_requests": upstream_requests,
        "files": files,
        "metrics": metrics,
    });
    if scenario.capture_logs {
        let logs = normalize_gateway_logs(&guard.stdout(), &guard.stderr(), &replacements, now);
        result
            .as_object_mut()
            .expect("result object")
            .insert("gateway_logs".to_owned(), logs);
    }
    // Generated UUID request ids are shared across response headers, access
    // logs and completion/error logs for one request. Map them identity-wise
    // over the whole side result so repeated references must agree and
    // distinct requests stay distinct.
    normalize_generated_request_ids(&mut result);
    result
}

fn is_uuid_v4(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        match index {
            8 | 13 | 18 | 23 => {
                if *byte != b'-' {
                    return false;
                }
            }
            14 => {
                if *byte != b'4' {
                    return false;
                }
            }
            19 => {
                if !matches!(*byte, b'8' | b'9' | b'a' | b'b') {
                    return false;
                }
            }
            _ => {
                if !byte.is_ascii_hexdigit() {
                    return false;
                }
            }
        }
    }
    true
}

fn normalize_generated_request_ids(value: &mut Value) {
    fn walk(value: &mut Value, map: &mut HashMap<String, String>) {
        match value {
            Value::String(text) if is_uuid_v4(text) => {
                let next = map.len() + 1;
                let placeholder = map
                    .entry(text.clone())
                    .or_insert_with(|| format!("<reqid#{next}>"))
                    .clone();
                *text = placeholder;
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, map);
                }
            }
            Value::Object(object) => {
                // Sorted keys keep placeholder assignment independent of JSON
                // key insertion order.
                let mut keys: Vec<String> = object.keys().cloned().collect();
                keys.sort();
                for key in keys {
                    if let Some(item) = object.get_mut(&key) {
                        walk(item, map);
                    }
                }
            }
            _ => {}
        }
    }
    let mut map = HashMap::new();
    walk(value, &mut map);
}

/// Normalize the gateway's own stdout/stderr. JSON lines are parsed and run
/// through the same dynamic-field/id normalizer (timestamps, ports/paths,
/// timing fields, generated ids); non-JSON lines have environment strings
/// replaced. Line order is preserved.
fn normalize_gateway_logs(
    stdout: &str,
    stderr: &str,
    replacements: &[(String, String)],
    now: i64,
) -> Value {
    let mut startup = Vec::new();
    let mut events = Vec::new();
    for line in stdout.lines().filter(|line| !line.trim().is_empty()) {
        let normalized = match serde_json::from_str::<Value>(line) {
            Ok(value) => {
                let mut normalizer = JsonNormalizer::new(replacements, now);
                canonical_json(&normalizer.normalize(&value, &mut Vec::new()))
            }
            Err(_) => Value::String(replace_text(line, replacements)),
        };
        let is_startup = normalized
            .get("msg")
            .and_then(Value::as_str)
            .is_some_and(|msg| {
                msg.starts_with("Server listening at ")
                    || msg == "opencode-api listening"
                    || msg == "OpenCode upstream ready"
            });
        if is_startup {
            startup.push(normalized);
        } else {
            events.push(normalized);
        }
    }
    // Concurrent boot tasks (listen log, warm-up catalog log, readiness probe's
    // access lines) can interleave in either order. Startup records are compared
    // as a sorted multiset; every request/error/completion event keeps its
    // exact order.
    startup.sort_by_key(|left| left.to_string());
    let stderr_lines: Vec<Value> = stderr
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| Value::String(replace_text(line, replacements)))
        .collect();
    json!({
        "startup": startup,
        "events": events,
        "stderr": stderr_lines,
    })
}

fn sort_catalogue_groups(requests: &mut [Value]) {
    const CATALOGUE_PATHS: &[&str] = &["/api/agent", "/api/model", "/api/provider"];
    let mut index = 0;
    while index < requests.len() {
        let is_catalogue = requests[index]["path"]
            .as_str()
            .is_some_and(|path| CATALOGUE_PATHS.contains(&path))
            && requests[index]["method"].as_str() == Some("GET");
        if !is_catalogue {
            index += 1;
            continue;
        }
        let start = index;
        while index < requests.len()
            && requests[index]["method"].as_str() == Some("GET")
            && requests[index]["path"]
                .as_str()
                .is_some_and(|path| CATALOGUE_PATHS.contains(&path))
        {
            index += 1;
        }
        requests[start..index]
            .sort_by(|left, right| left["path"].as_str().cmp(&right["path"].as_str()));
    }
}

fn sort_session_cleanup_deletes(requests: &mut Vec<Value>) {
    let mut cleanup = Vec::new();
    let mut kept = Vec::new();
    for request in requests.drain(..) {
        let is_cleanup = request["method"].as_str() == Some("DELETE")
            && request["path"]
                .as_str()
                .is_some_and(|path| path.starts_with("/api/session/"));
        if is_cleanup {
            cleanup.push(request);
        } else {
            kept.push(request);
        }
    }
    cleanup.sort_by(|left, right| left["path"].as_str().cmp(&right["path"].as_str()));
    kept.extend(cleanup);
    *requests = kept;
}

fn assert_non_empty(scenario: &Scenario, result: &Value) {
    let responses = result["responses"].as_array().expect("responses array");
    assert_eq!(
        responses.len(),
        scenario.requests.len(),
        "scenario {} must execute every request",
        scenario.name
    );
    assert!(
        !responses.is_empty(),
        "scenario {} has no requests",
        scenario.name
    );
}

/// Replay a scenario against the Rust gateway and compare with the committed
/// Node-oracle fixture. No Node process or Node dependency is involved.
pub async fn run_golden_scenario(scenario: Scenario) {
    let path = fixture_path(scenario.name);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!(
            "missing golden fixture {}: {error}. Fixtures are the committed Node-oracle captures from task 19; restore the file from git.",
            path.display()
        )
    });
    let mut expected: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("invalid golden fixture {}: {error}", path.display()));
    let mut rust = capture_side(&scenario).await;
    canonicalize_host_binary(&mut expected);
    canonicalize_host_binary(&mut rust);
    assert_non_empty(&scenario, &rust);
    if expected != rust {
        let mut differences = Vec::new();
        collect_differences(&expected, &rust, "$", &mut differences, 40);
        panic!(
            "golden fixture mismatch in scenario {} (fixture vs Rust gateway):\n{}",
            scenario.name,
            differences.join("\n")
        );
    }
}

/// Canonicalize the environment-dependent CLI discovery path reported by
/// `/admin/status` so a macOS-captured golden replays on Linux and vice versa.
fn canonicalize_host_binary(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::Object(upstream)) = map.get_mut("upstream") {
                if upstream
                    .get("binary")
                    .is_some_and(|binary| binary.is_string() || binary.is_null())
                {
                    upstream.insert("binary".to_owned(), Value::String("<binary>".to_owned()));
                }
            }
            for child in map.values_mut() {
                canonicalize_host_binary(child);
            }
        }
        Value::Array(items) => {
            for item in items {
                canonicalize_host_binary(item);
            }
        }
        _ => {}
    }
}

/// Print path-level differences (expected = left/fixture, actual = right/Rust).
pub(crate) fn collect_differences(
    left: &Value,
    right: &Value,
    path: &str,
    out: &mut Vec<String>,
    limit: usize,
) {
    if out.len() >= limit {
        return;
    }
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            for (key, value) in a {
                if out.len() >= limit {
                    return;
                }
                match b.get(key) {
                    Some(other) => {
                        collect_differences(value, other, &format!("{path}.{key}"), out, limit)
                    }
                    None => out.push(format!("{path}.{key}: missing in Rust (fixture: {value})")),
                }
            }
            for key in b.keys() {
                if !a.contains_key(key) {
                    out.push(format!(
                        "{path}.{key}: missing in fixture (Rust: {})",
                        b[key]
                    ));
                }
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                out.push(format!(
                    "{path}: array length differs (fixture {} vs Rust {})",
                    a.len(),
                    b.len()
                ));
            }
            for (index, (x, y)) in a.iter().zip(b.iter()).enumerate() {
                collect_differences(x, y, &format!("{path}[{index}]"), out, limit);
                if out.len() >= limit {
                    return;
                }
            }
        }
        _ if left != right => {
            out.push(format!("{path}: fixture {left} != Rust {right}"));
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Normalization helpers
// ---------------------------------------------------------------------------

pub(crate) fn normalize_json_for_test(value: &Value, now: i64) -> Value {
    let mut normalizer = JsonNormalizer::new(&[], now);
    canonical_json(&normalizer.normalize(value, &mut Vec::new()))
}

pub(crate) fn replace_in_value(value: &mut Value, replacements: &[(String, String)]) {
    match value {
        Value::String(text) => {
            *text = replace_text(text, replacements);
        }
        Value::Array(items) => {
            for item in items {
                replace_in_value(item, replacements);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                replace_in_value(item, replacements);
            }
        }
        _ => {}
    }
}

fn substitute_value(value: &mut Value, replacements: &[(String, String)]) {
    match value {
        Value::String(text) => {
            for (from, to) in replacements {
                *text = text.replace(from, to);
            }
        }
        Value::Array(items) => {
            for item in items {
                substitute_value(item, replacements);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                substitute_value(item, replacements);
            }
        }
        _ => {}
    }
}

pub(crate) fn replace_text(text: &str, replacements: &[(String, String)]) -> String {
    let mut output = text.to_owned();
    for (from, to) in replacements {
        output = output.replace(from, to);
    }
    output
}

pub(crate) fn normalize_response(
    status: u16,
    headers: &HeaderMap,
    body: &[u8],
    replacements: &[(String, String)],
    now: i64,
) -> Value {
    let mut header_map = BTreeMap::new();
    for (name, value) in headers {
        let name = name.as_str().to_ascii_lowercase();
        // Transport artifacts excluded by spec §7.6 (plus framing headers that
        // only describe chunking/fixed-length transfer).
        if matches!(
            name.as_str(),
            "date"
                | "server"
                | "connection"
                | "keep-alive"
                | "transfer-encoding"
                | "content-length"
        ) {
            continue;
        }
        let value = value.to_str().unwrap_or("<non-utf8>");
        header_map.insert(name, replace_text(value, replacements));
    }
    let content_type = header_map
        .get("content-type")
        .cloned()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let body_value = if body.is_empty() {
        Value::Null
    } else if content_type.contains("application/json") {
        let mut normalizer = JsonNormalizer::new(replacements, now);
        match serde_json::from_slice::<Value>(body) {
            Ok(value) => canonical_json(&normalizer.normalize(&value, &mut Vec::new())),
            Err(_) => Value::String(replace_text(&String::from_utf8_lossy(body), replacements)),
        }
    } else if content_type.contains("text/event-stream") {
        let mut normalizer = JsonNormalizer::new(replacements, now);
        normalize_sse(&String::from_utf8_lossy(body), &mut normalizer)
    } else if content_type.contains("text/plain")
        && (String::from_utf8_lossy(body).starts_with("# HELP")
            || String::from_utf8_lossy(body).starts_with("# TYPE"))
    {
        normalize_metrics(&String::from_utf8_lossy(body))
    } else {
        normalize_untyped_body(&String::from_utf8_lossy(body), replacements, now)
    };
    json!({
        "status": status,
        "headers": header_map,
        "body": body_value,
    })
}

/// Normalize a body without a declared JSON/SSE content type. Idempotency
/// replay sends raw cached bytes as `application/octet-stream` (matching
/// Node/Fastify's Buffer default), so JSON/SSE payloads are detected by shape
/// before falling back to plain text.
fn normalize_untyped_body(text: &str, replacements: &[(String, String)], now: i64) -> Value {
    let trimmed = text.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && serde_json::from_str::<Value>(trimmed).is_ok()
    {
        let mut normalizer = JsonNormalizer::new(replacements, now);
        let parsed: Value = serde_json::from_str(trimmed).expect("checked JSON");
        return canonical_json(&normalizer.normalize(&parsed, &mut Vec::new()));
    }
    if text.contains("\n\n")
        && (text.starts_with("data:") || text.starts_with("event:") || text.starts_with(':'))
    {
        let mut normalizer = JsonNormalizer::new(replacements, now);
        return normalize_sse(text, &mut normalizer);
    }
    Value::String(replace_text(text, replacements))
}

fn normalize_sse(raw: &str, normalizer: &mut JsonNormalizer<'_>) -> Value {
    let mut frames = Vec::new();
    for block in raw.replace("\r\n", "\n").split("\n\n") {
        if block.trim().is_empty() {
            continue;
        }
        let mut event: Option<String> = None;
        let mut data_lines: Vec<String> = Vec::new();
        let mut comments: Vec<String> = Vec::new();
        let mut other: Vec<String> = Vec::new();
        for line in block.lines() {
            if let Some(comment) = line.strip_prefix(':') {
                comments.push(comment.trim().to_owned());
            } else if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.strip_prefix(' ').unwrap_or(value).to_owned());
            } else if let Some(value) = line.strip_prefix("data:") {
                data_lines.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
            } else if !line.trim().is_empty() {
                other.push(line.to_owned());
            }
        }
        if data_lines.is_empty() && event.is_none() && other.is_empty() {
            frames.push(json!({ "comment": comments.join("\n") }));
            continue;
        }
        let data_text = data_lines.join("\n");
        let data = if data_text == "[DONE]" {
            json!("[DONE]")
        } else {
            match serde_json::from_str::<Value>(&data_text) {
                Ok(value) => canonical_json(&normalizer.normalize(&value, &mut Vec::new())),
                Err(_) => Value::String(replace_text(&data_text, normalizer.replacements)),
            }
        };
        let mut frame = Map::new();
        if let Some(event) = event {
            frame.insert("event".to_owned(), Value::String(event));
        }
        frame.insert("data".to_owned(), data);
        if !comments.is_empty() {
            frame.insert("comments".to_owned(), json!(comments));
        }
        if !other.is_empty() {
            frame.insert("other".to_owned(), json!(other));
        }
        frames.push(Value::Object(frame));
    }
    Value::Array(frames)
}

/// Normalize the fake upstream's recorded requests and apply the reviewed
/// ordering rules (concurrent catalogue reads, best-effort session deletes).
pub(crate) fn normalize_upstream_requests(
    requests: &[RecordedRequest],
    replacements: &[(String, String)],
    now: i64,
) -> Vec<Value> {
    let mut values: Vec<Value> = requests
        .iter()
        .map(|request| normalize_recorded_request(request, replacements, now))
        .collect();
    sort_catalogue_groups(&mut values);
    sort_session_cleanup_deletes(&mut values);
    values
}

fn normalize_recorded_request(
    request: &RecordedRequest,
    replacements: &[(String, String)],
    now: i64,
) -> Value {
    let mut headers = BTreeMap::new();
    for (name, value) in &request.headers {
        // Client-library defaults that carry no application semantics.
        if matches!(
            name.as_str(),
            "host"
                | "user-agent"
                | "accept-encoding"
                | "content-length"
                | "connection"
                | "accept-language"
                | "sec-fetch-mode"
                | "priority"
                | "te"
        ) {
            continue;
        }
        headers.insert(name.clone(), replace_text(value, replacements));
    }
    let body = if request.body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice::<Value>(&request.body) {
            Ok(value) => {
                let mut normalizer = JsonNormalizer::new(replacements, now);
                canonical_json(&normalizer.normalize(&value, &mut Vec::new()))
            }
            Err(_) => Value::String(replace_text(&request.body_text(), replacements)),
        }
    };
    let query = request.query.as_ref().map(|query| {
        let mut pairs: Vec<&str> = query.split('&').collect();
        pairs.sort_unstable();
        pairs.join("&")
    });
    json!({
        "method": request.method,
        "path": request.path,
        "query": query,
        "authorized": request.authorized,
        "headers": headers,
        "body": body,
    })
}

fn canonical_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut sorted = Map::new();
            for (key, item) in entries {
                sorted.insert(key.clone(), canonical_json(item));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_json).collect()),
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                json!(integer)
            } else if let Some(unsigned) = number.as_u64() {
                json!(unsigned)
            } else if let Some(float) = number.as_f64() {
                if float.is_finite()
                    && float == float.trunc()
                    && float.abs() < 9_007_199_254_740_991.0
                {
                    json!(float as i64)
                } else {
                    json!(float)
                }
            } else {
                Value::Number(number.clone())
            }
        }
        other => other.clone(),
    }
}

/// Clock/uptime fields whose values are inherently different on every run.
/// Null stays null; numbers and strings are replaced with a typed placeholder
/// so a type mismatch still fails.
const DYNAMIC_KEYS: &[&str] = &[
    "uptimeSeconds",
    "uptime",
    "startedAt",
    "startedAtMs",
    "lastStartedAt",
    "since",
    "drainingSince",
    "sinceMs",
    "untilMs",
    "fetchedAt",
    "refreshedAt",
    "ageMs",
    "models_age_ms",
    "modelsAgeMs",
    "checkedAt",
    "lastFailureAt",
    "lastSuccessAt",
    "cooldownUntil",
    "lastConnectedAt",
    "lastFrameAt",
    "lastReconnectAt",
    "at",
    "atMs",
    "createdAt",
    "lastUsedAt",
    "expiresAt",
    "pid",
    // Gateway structured-log dynamic fields (timestamps are ISO strings,
    // response timings and the TCP peer port are per-run numbers).
    "time",
    "responseTime",
    "durationMs",
    "firstTokenMs",
    "elapsedMs",
    "remotePort",
];

struct JsonNormalizer<'a> {
    replacements: &'a [(String, String)],
    now: i64,
    next_id: BTreeMap<String, usize>,
    /// Raw generated id -> stable placeholder. Repeated occurrences of the same
    /// raw id (across chunks/frames/items and inside signatures) must map to the
    /// same placeholder; distinct raw ids must map to distinct placeholders.
    id_map: HashMap<String, String>,
}

impl<'a> JsonNormalizer<'a> {
    fn new(replacements: &'a [(String, String)], now: i64) -> Self {
        Self {
            replacements,
            now,
            next_id: BTreeMap::new(),
            id_map: HashMap::new(),
        }
    }

    fn normalize(&mut self, value: &Value, path: &mut Vec<String>) -> Value {
        match value {
            Value::Object(map) => {
                // Sort keys before traversal so generated-id placeholders are
                // assigned in the same order regardless of JSON key order.
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                let mut out = Map::new();
                for key in keys {
                    let item = &map[key];
                    path.push(key.clone());
                    let normalized = self.normalize_field(key, item, path);
                    path.pop();
                    out.insert(key.clone(), normalized);
                }
                Value::Object(out)
            }
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for (index, item) in items.iter().enumerate() {
                    path.push(format!("[{index}]"));
                    out.push(self.normalize(item, path));
                    path.pop();
                }
                Value::Array(out)
            }
            Value::String(text) => Value::String(self.normalize_string(text)),
            other => other.clone(),
        }
    }

    fn normalize_field(&mut self, key: &str, value: &Value, path: &[String]) -> Value {
        if key == "signature" {
            if let Value::String(text) = value {
                if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(text) {
                    if let Ok(decoded) = String::from_utf8(decoded) {
                        if let Some(inner) = decoded.strip_prefix("opencode-api:") {
                            return Value::String(format!(
                                "<signature:{}>",
                                self.map_generated_id(inner)
                            ));
                        }
                    }
                }
            }
        }
        let is_dynamic_key = DYNAMIC_KEYS.contains(&key)
            || (key == "port" && path.len() == 1)
            || (matches!(key, "created" | "created_at") && is_near_now(value, self.now));
        if is_dynamic_key {
            match value {
                Value::Null | Value::Bool(_) => return value.clone(),
                Value::Number(_) => return Value::String("<dynamic-number>".to_owned()),
                Value::String(_) => return Value::String("<dynamic-string>".to_owned()),
                _ => {}
            }
        }
        self.normalize(value, &mut path.to_vec())
    }

    fn normalize_string(&mut self, text: &str) -> String {
        let mut replaced = replace_text(text, self.replacements);
        // Windows temp paths use `\`; normalize only strings that carry one of
        // the per-run path placeholders so ordinary text/escapes are untouched.
        if replaced.contains("<DATA_DIR>") || replaced.contains("<FAKE_CLI>") {
            replaced = replaced.replace('\\', "/");
        }
        self.map_generated_id(&replaced)
    }

    fn map_generated_id(&mut self, text: &str) -> String {
        if let Some(existing) = self.id_map.get(text) {
            return existing.clone();
        }
        if let Some((prefix, hex)) = split_generated_id(text) {
            if hex.chars().all(|c| c.is_ascii_hexdigit()) {
                let counter = self.next_id.entry(prefix.to_owned()).or_insert(0);
                *counter += 1;
                let placeholder = format!("<{prefix}#{counter}>");
                self.id_map.insert(text.to_owned(), placeholder.clone());
                return placeholder;
            }
        }
        text.to_owned()
    }
}

fn split_generated_id(text: &str) -> Option<(&str, &str)> {
    for prefix in ["chatcmpl-", "cmpl-"] {
        if let Some(rest) = text.strip_prefix(prefix) {
            if rest.len() == 32 {
                return Some((prefix.trim_end_matches('-'), rest));
            }
        }
    }
    for prefix in ["resp", "msg", "rs", "fc", "call", "turn"] {
        if let Some(rest) = text.strip_prefix(prefix) {
            if let Some(hex) = rest.strip_prefix('_') {
                if hex.len() == 32 || hex.len() == 24 {
                    return Some((prefix, hex));
                }
            }
        }
    }
    None
}

fn is_near_now(value: &Value, now: i64) -> bool {
    value
        .as_i64()
        .is_some_and(|seconds| (seconds - now).abs() <= 600)
}

// ---------------------------------------------------------------------------
// Metrics normalization
// ---------------------------------------------------------------------------

const DEFAULT_METRIC_PREFIXES: &[&str] = &["opencode_api_process_", "opencode_api_nodejs_"];
/// Default `prom-client` families that only exist on Linux (prom-client adds
/// procfs memory/FD collectors there). They are excluded from the cross-platform
/// fixture so a macOS-captured golden replays on Linux CI and vice versa.
const PLATFORM_DEFAULT_FAMILIES: &[&str] = &[
    "opencode_api_process_virtual_memory_bytes",
    "opencode_api_process_heap_bytes",
    "opencode_api_process_open_fds",
    "opencode_api_process_max_fds",
];
/// Default families whose label key set and sample count are stable across
/// runtimes (heap-space names are fixed and version info has the same four
/// keys); only the label values and sample values are runtime-dependent.
const LABELED_DEFAULT_FAMILIES: &[&str] = &[
    "opencode_api_nodejs_version_info",
    "opencode_api_nodejs_heap_space_size_total_bytes",
    "opencode_api_nodejs_heap_space_size_used_bytes",
    "opencode_api_nodejs_heap_space_size_available_bytes",
];
const DURATION_HISTOGRAMS: &[&str] = &[
    "opencode_api_http_request_duration_seconds",
    "opencode_api_upstream_request_duration_seconds",
    "opencode_api_time_to_first_token_seconds",
];

fn canonical_metric_value(raw: &str) -> Value {
    if raw == "NaN" || raw == "+Inf" || raw == "-Inf" {
        return Value::String(raw.to_owned());
    }
    match raw.parse::<f64>() {
        Ok(value)
            if value.is_finite()
                && value == value.trunc()
                && value.abs() < 9_007_199_254_740_991.0 =>
        {
            json!(value as i64)
        }
        Ok(value) => json!(value),
        Err(_) => Value::String(raw.to_owned()),
    }
}

fn normalize_metrics(raw: &str) -> Value {
    #[derive(Default)]
    struct Family {
        help: Option<String>,
        kind: Option<String>,
        samples: BTreeMap<String, Value>,
        default_sample_count: usize,
        default_label_keys: BTreeSet<String>,
    }
    let mut families: BTreeMap<String, Family> = BTreeMap::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let mut parts = rest.splitn(2, ' ');
            let name = parts.next().unwrap_or_default().to_owned();
            let help = parts.next().unwrap_or_default().to_owned();
            families.entry(name).or_default().help = Some(help);
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let mut parts = rest.splitn(2, ' ');
            let name = parts.next().unwrap_or_default().to_owned();
            let kind = parts.next().unwrap_or_default().to_owned();
            families.entry(name).or_default().kind = Some(kind);
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let (sample_name, rest) = match line.find(['{', ' ']) {
            Some(index) => (&line[..index], &line[index..]),
            None => continue,
        };
        let (labels, value_text) = if let Some(rest) = rest.strip_prefix('{') {
            match rest.find('}') {
                Some(end) => {
                    let labels = canonical_labels(&rest[..end]);
                    let value = rest[end + 1..].trim();
                    (labels, value)
                }
                None => continue,
            }
        } else {
            (String::new(), rest.trim())
        };
        let value_text = value_text.split_whitespace().next().unwrap_or_default();
        // Find the family name by stripping a histogram suffix.
        let mut base = sample_name;
        let mut suffix = "";
        for candidate in ["_bucket", "_sum", "_count"] {
            if let Some(stripped) = sample_name.strip_suffix(candidate) {
                if families.contains_key(stripped) || DURATION_HISTOGRAMS.contains(&stripped) {
                    base = stripped;
                    suffix = candidate;
                    break;
                }
            }
        }
        if !families.contains_key(base) {
            families.entry(base.to_owned()).or_default();
        }
        let family = families.get_mut(base).expect("family exists");
        let is_default = DEFAULT_METRIC_PREFIXES
            .iter()
            .any(|prefix| base.starts_with(prefix));
        if is_default {
            // Default collector sample values are runtime-dependent. For the
            // stable labeled families, keep comparing the label KEY sets and
            // sample count; for libuv/V8-internal families (handles, GC, event
            // loop) the sample sets themselves are runtime-dependent.
            if LABELED_DEFAULT_FAMILIES.contains(&base) {
                family.default_sample_count += 1;
                family
                    .default_label_keys
                    .insert(label_key_signature(&labels));
            }
            continue;
        }
        let is_duration = DURATION_HISTOGRAMS.contains(&base);
        let sample_key = if labels.is_empty() {
            suffix.to_owned()
        } else {
            format!("{{{labels}}}{suffix}")
        };
        let value = if is_duration && matches!(suffix, "_bucket" | "_sum") {
            Value::String("<dynamic>".to_owned())
        } else {
            canonical_metric_value(value_text)
        };
        family.samples.insert(sample_key, value);
    }
    let mut out = Map::new();
    for (name, family) in families {
        if PLATFORM_DEFAULT_FAMILIES.contains(&name.as_str()) {
            continue;
        }
        let mut entry = Map::new();
        if let Some(help) = family.help {
            entry.insert("help".to_owned(), Value::String(help));
        }
        if let Some(kind) = family.kind {
            entry.insert("type".to_owned(), Value::String(kind));
        }
        if LABELED_DEFAULT_FAMILIES.contains(&name.as_str()) && family.default_sample_count > 0 {
            entry.insert(
                "sample_count".to_owned(),
                json!(family.default_sample_count),
            );
            entry.insert(
                "label_keys".to_owned(),
                json!(family.default_label_keys.into_iter().collect::<Vec<_>>()),
            );
        } else if !family.samples.is_empty() {
            let samples: Map<String, Value> = family.samples.into_iter().collect();
            entry.insert("samples".to_owned(), Value::Object(samples));
        }
        out.insert(name, Value::Object(entry));
    }
    canonical_json(&Value::Object(out))
}

/// Extract the sorted label key names from a canonical labels string, e.g.
/// `space="new"` -> `space`; `major="24",version="v24"` -> `major,version`.
fn label_key_signature(labels: &str) -> String {
    let mut keys = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escaped = false;
    for character in labels.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            continue;
        }
        match character {
            '\\' if in_quotes => {
                current.push(character);
                escaped = true;
            }
            '"' => {
                in_quotes = !in_quotes;
                current.push(character);
            }
            ',' if !in_quotes => {
                if let Some((key, _)) = current.split_once('=') {
                    keys.push(key.trim().to_owned());
                }
                current.clear();
            }
            _ => current.push(character),
        }
    }
    if let Some((key, _)) = current.split_once('=') {
        keys.push(key.trim().to_owned());
    }
    keys.sort();
    keys.join(",")
}

/// Label order is exposition formatting, not contract: sort labels so the
/// harness compares the label set and values, not the emitter's ordering.
fn canonical_labels(raw: &str) -> String {
    let mut labels = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut escaped = false;
    for character in raw.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            continue;
        }
        match character {
            '\\' if in_quotes => {
                current.push(character);
                escaped = true;
            }
            '"' => {
                in_quotes = !in_quotes;
                current.push(character);
            }
            ',' if !in_quotes => {
                labels.push(std::mem::take(&mut current));
            }
            _ => current.push(character),
        }
    }
    if !current.is_empty() {
        labels.push(current);
    }
    labels.sort();
    labels.join(",")
}

// ---------------------------------------------------------------------------
// Persisted-file capture
// ---------------------------------------------------------------------------

pub(crate) fn capture_files(data_dir: &Path, replacements: &[(String, String)], now: i64) -> Value {
    let mut files = Map::new();
    if data_dir.is_dir() {
        walk_files(data_dir, data_dir, &mut files, replacements, now);
    }
    canonical_json(&Value::Object(files))
}

fn walk_files(
    root: &Path,
    dir: &Path,
    files: &mut Map<String, Value>,
    replacements: &[(String, String)],
    now: i64,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            walk_files(root, &path, files, replacements, now);
            continue;
        }
        let Ok(relative) = path.strip_prefix(root) else {
            continue;
        };
        let name = replace_text(&relative.to_string_lossy().replace('\\', "/"), replacements);
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let text = String::from_utf8_lossy(&bytes);
        let value = if name.ends_with(".json") {
            match serde_json::from_str::<Value>(&text) {
                Ok(value) => {
                    let mut normalizer = JsonNormalizer::new(replacements, now);
                    canonical_json(&normalizer.normalize(&value, &mut Vec::new()))
                }
                Err(_) => Value::String(replace_text(&text, replacements)),
            }
        } else if name.ends_with(".jsonl") {
            let mut lines = Vec::new();
            for line in text.lines().filter(|line| !line.trim().is_empty()) {
                match serde_json::from_str::<Value>(line) {
                    Ok(value) => {
                        let mut normalizer = JsonNormalizer::new(replacements, now);
                        lines.push(normalize_persisted_entry(&value, &mut normalizer));
                    }
                    Err(_) => lines.push(Value::String(replace_text(line, replacements))),
                }
            }
            Value::Array(lines)
        } else {
            Value::String(replace_text(&text, replacements))
        };
        files.insert(name, value);
    }
}

/// Normalize one persisted JSON object, decoding idempotency response bodies so
/// generated ids and timestamps inside the cached payload stay comparable.
fn normalize_persisted_entry(value: &Value, normalizer: &mut JsonNormalizer<'_>) -> Value {
    if let Value::Object(map) = value {
        if let Some(Value::String(encoded)) = map.get("bodyBase64") {
            if let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(encoded) {
                let content_type = map
                    .get("headers")
                    .and_then(|headers| headers.get("content-type"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let body_text = String::from_utf8_lossy(&decoded);
                let normalized_body = if content_type.contains("text/event-stream") {
                    let mut body_normalizer =
                        JsonNormalizer::new(normalizer.replacements, normalizer.now);
                    normalize_sse(&body_text, &mut body_normalizer)
                } else if content_type.contains("application/json") {
                    match serde_json::from_str::<Value>(&body_text) {
                        Ok(parsed) => {
                            let mut body_normalizer =
                                JsonNormalizer::new(normalizer.replacements, normalizer.now);
                            canonical_json(&body_normalizer.normalize(&parsed, &mut Vec::new()))
                        }
                        Err(_) => normalize_untyped_body(
                            &body_text,
                            normalizer.replacements,
                            normalizer.now,
                        ),
                    }
                } else {
                    normalize_untyped_body(&body_text, normalizer.replacements, normalizer.now)
                };
                let mut outer = map.clone();
                outer.remove("bodyBase64");
                let mut normalized_outer =
                    normalizer.normalize(&Value::Object(outer), &mut Vec::new());
                if let Value::Object(ref mut object) = normalized_outer {
                    object.insert(
                        "bodyBase64".to_owned(),
                        json!({ "decoded": normalized_body }),
                    );
                }
                return canonical_json(&normalized_outer);
            }
        }
    }
    canonical_json(&normalizer.normalize(value, &mut Vec::new()))
}
