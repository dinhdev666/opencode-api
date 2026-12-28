//! Upstream process supervision and discovery.
//!
//! Ports the oracle coverage in `test/process.test.ts`, `test/discovery.test.ts`,
//! `test/upstream-proposals.test.ts` (U1/U3/U4/U7/U9) and
//! `test/upstream-invariants.test.ts` (U-05/U-07) to the Rust supervisor. Child
//! processes are real scripted fake CLI fixtures and probes hit loopback HTTP
//! listeners, so no live OpenCode CLI or network access is required.

mod support;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::Router;
use base64::Engine as _;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::watch;
use url::Url;

use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::upstream::discovery::{
    find_opencode_binary, is_process_alive, DiscoveryContext, Platform, ServiceDescriptor,
};
use opencode_api::upstream::process::{
    probe_endpoint, probe_endpoint_with_extra_ca, redact_upstream_secret, DiscoverFuture,
    EndpointSource, FindBinaryFn, OutputTail, ProbeFuture, ProbeResult, StderrTail,
    UpstreamControl, UpstreamEndpoint, UpstreamProcess, UpstreamProcessOptions, UpstreamStatus,
    PROBE_TIMEOUT_MS,
};
use opencode_api::upstream::tls::{load_extra_ca_certs, TlsConfigError};
use support::fake_cli::{FakeCli, FakeCliConfig, ReadyMode, DEFAULT_CLI_PASSWORD};

fn require_posix_fake() -> bool {
    if cfg!(unix) {
        true
    } else {
        eprintln!("skipping fake-CLI test: scripted fake CLI requires a POSIX shell");
        false
    }
}

fn base_config(dir: &Path) -> Config {
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, dir, false, |_| {}).expect("load test config");
    config.data_dir = dir.to_path_buf();
    config.workdir = dir.join("workspace");
    config.upstream_start_timeout_ms = 10_000;
    config.log_level = LogLevel::Debug;
    config
}

fn capture_logger(config: &Config) -> (Logger, Arc<Mutex<Vec<String>>>) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let logger = Logger::with_sink(config, move |line| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    (logger, lines)
}

fn no_discovery() -> UpstreamProcessOptions {
    UpstreamProcessOptions {
        discover: Some(Arc::new(|| -> DiscoverFuture {
            Box::pin(async { Ok::<Option<UpstreamEndpoint>, String>(None) })
        })),
        ..Default::default()
    }
}

fn no_binary() -> FindBinaryFn {
    Arc::new(|_| None)
}

struct Fixture {
    process: UpstreamProcess,
    config: Config,
    metrics: Metrics,
    logs: Arc<Mutex<Vec<String>>>,
    _data_dir: TempDir,
}

fn fixture_in(
    data_dir: TempDir,
    fake: Option<&FakeCli>,
    adjust: impl FnOnce(&mut Config),
    options: UpstreamProcessOptions,
) -> Fixture {
    let mut config = base_config(data_dir.path());
    config.upstream_bin = Some(match fake {
        Some(fake) => fake.path().to_string_lossy().into_owned(),
        None => data_dir
            .path()
            .join("missing-opencode")
            .to_string_lossy()
            .into_owned(),
    });
    adjust(&mut config);
    let (logger, logs) = capture_logger(&config);
    let metrics = create_metrics(false);
    let process = UpstreamProcess::with_options(config.clone(), metrics.clone(), logger, options);
    Fixture {
        process,
        config,
        metrics,
        logs,
        _data_dir: data_dir,
    }
}

fn fixture(
    fake: Option<&FakeCli>,
    adjust: impl FnOnce(&mut Config),
    options: UpstreamProcessOptions,
) -> Fixture {
    fixture_in(
        tempfile::tempdir().expect("temp data dir"),
        fake,
        adjust,
        options,
    )
}

async fn wait_until(mut condition: impl FnMut() -> bool, timeout: Duration, what: &str) {
    let deadline = Instant::now() + timeout;
    loop {
        if condition() {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn endpoint_url(endpoint: &UpstreamEndpoint) -> String {
    endpoint.url.as_str().trim_end_matches('/').to_string()
}

fn log_file(fixture: &Fixture) -> PathBuf {
    fixture
        .config
        .data_dir
        .join("logs")
        .join(format!("opencode-{}.log", fixture.config.upstream_port))
}

fn read_log(fixture: &Fixture) -> String {
    std::fs::read_to_string(log_file(fixture)).unwrap_or_default()
}

fn log_lines(fixture: &Fixture) -> Vec<String> {
    fixture
        .logs
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

fn expect_resolve_error(result: Result<UpstreamEndpoint, ApiError>) -> ApiError {
    match result {
        Ok(endpoint) => panic!("expected resolve to fail, got {endpoint:?}"),
        Err(error) => error,
    }
}

struct ProbeState {
    status: u16,
    delay_ms: u64,
    seen: Arc<Mutex<Vec<Option<String>>>>,
}

struct ProbeServer {
    url: String,
    seen: Arc<Mutex<Vec<Option<String>>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ProbeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_probe(
    State(state): State<Arc<ProbeState>>,
    headers: HeaderMap,
) -> (StatusCode, &'static str) {
    let authorization = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    state
        .seen
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(authorization);
    if state.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.delay_ms)).await;
    }
    (
        StatusCode::from_u16(state.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        "{}",
    )
}

async fn start_probe_server(status: u16, delay_ms: u64) -> ProbeServer {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/api/model", get(handle_probe))
        .with_state(Arc::new(ProbeState {
            status,
            delay_ms,
            seen: seen.clone(),
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe server");
    let address = listener.local_addr().expect("probe server address");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    ProbeServer {
        url: format!("http://{address}"),
        seen,
        task,
    }
}

fn basic_auth(password: &str) -> String {
    let token = base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"));
    format!("Basic {token}")
}

fn env_fixture(url: &str, password: Option<&str>) -> Fixture {
    fixture(
        None,
        |config| {
            config.upstream_url = Some(url.to_string());
            config.upstream_password = password.map(str::to_string);
        },
        UpstreamProcessOptions {
            find_binary: Some(no_binary()),
            ..no_discovery()
        },
    )
}

fn discovery_context(state: &Path, config: &Path, home: &Path) -> DiscoveryContext {
    let mut env = HashMap::new();
    env.insert(
        "XDG_STATE_HOME".to_string(),
        state.to_string_lossy().into_owned(),
    );
    env.insert(
        "XDG_CONFIG_HOME".to_string(),
        config.to_string_lossy().into_owned(),
    );
    DiscoveryContext {
        env,
        home: home.to_path_buf(),
        cwd: home.to_path_buf(),
        platform: Platform::current(),
    }
}

fn write_service_json(root: &Path, value: &serde_json::Value) {
    let dir = root.join("opencode");
    std::fs::create_dir_all(&dir).expect("create service dir");
    std::fs::write(
        dir.join("service.json"),
        serde_json::to_string(value).expect("serialize service descriptor"),
    )
    .expect("write service descriptor");
}

// ------------------------------------------------------------- spawn / readiness

#[tokio::test]
async fn spawns_fake_cli_with_documented_args_and_readiness() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        password: "spawn-password".to_string(),
        split_readiness: true,
        ..Default::default()
    });
    let binary = fake.path().to_string_lossy().into_owned();
    let fixture = fixture(
        Some(&fake),
        |config| {
            config.upstream_port = 21_124;
            config.upstream_host = "127.0.0.1".to_string();
            config.upstream_extra_args = vec!["--extra".to_string(), "value".to_string()];
        },
        no_discovery(),
    );

    let endpoint = fixture.process.resolve().await.expect("resolve spawns");
    assert_eq!(endpoint.source, EndpointSource::Spawned);
    assert_eq!(endpoint.password.as_deref(), Some("spawn-password"));
    assert_eq!(endpoint_url(&endpoint), "http://127.0.0.1:21124");
    assert_eq!(endpoint.binary.as_deref(), Some(binary.as_str()));
    let pid = endpoint.pid.expect("spawned endpoint carries pid");
    assert!(is_process_alive(Some(pid)));

    assert_eq!(
        fake.invocations(),
        vec!["serve --hostname 127.0.0.1 --port 21124 --extra value"]
    );
    assert_eq!(fake.pids(), vec![pid]);
    assert!(!fake
        .invocations()
        .iter()
        .any(|line| line.contains("--standalone")));

    let status = fixture.process.status();
    assert!(status.ready);
    assert_eq!(status.source, Some(EndpointSource::Spawned));
    assert_eq!(status.url.as_deref(), Some("http://127.0.0.1:21124"));
    assert_eq!(status.pid, Some(pid));
    assert_eq!(status.binary.as_deref(), Some(binary.as_str()));
    assert_eq!(status.last_error, None);
    assert!(status.last_started_at.is_some());
    assert!(status.stderr_tail.is_empty());
    let serialized = serde_json::to_value(&status).expect("serialize status");
    assert_eq!(serialized["ready"], json!(true));
    assert_eq!(serialized["source"], json!("spawned"));
    assert_eq!(serialized["stderrTail"], json!([]));
    assert!(serialized.get("lastError").is_none());

    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit after stop",
    )
    .await;
    assert!(fake.signals().iter().any(|signal| signal == "TERM"));
    assert!(!fixture.process.status().ready);
}

#[tokio::test]
async fn retries_the_next_port_after_eaddrinuse() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        busy_ports: vec![21_224],
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_port = 21_224,
        no_discovery(),
    );

    let endpoint = fixture.process.resolve().await.expect("second port binds");
    assert_eq!(endpoint_url(&endpoint), "http://127.0.0.1:21225");
    assert_eq!(endpoint.password.as_deref(), Some(DEFAULT_CLI_PASSWORD));
    let invocations = fake.invocations();
    assert_eq!(invocations.len(), 2);
    assert!(invocations[0].contains("--port 21224"));
    assert!(invocations[1].contains("--port 21225"));
    assert_eq!(fake.pids().len(), 2);
    assert_eq!(endpoint.pid, fake.pids().get(1).copied());
    assert!(fixture.process.status().ready);
    fixture.process.stop().await;
    wait_until(
        || endpoint.pid.is_none_or(|pid| !is_process_alive(Some(pid))),
        Duration::from_secs(2),
        "second child exit",
    )
    .await;
}

#[tokio::test]
async fn publishes_the_announced_url_without_a_trailing_slash() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        announce_url: Some("http://127.0.0.1:29999/".to_string()),
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let endpoint = fixture.process.resolve().await.expect("resolve spawns");
    assert_eq!(endpoint_url(&endpoint), "http://127.0.0.1:29999");
    assert_eq!(
        fixture.process.status().url.as_deref(),
        Some("http://127.0.0.1:29999")
    );
    fixture.process.stop().await;
}

// ------------------------------------------------------------- failures / backoff

#[tokio::test]
async fn spawn_failure_backs_off_and_retries_after_the_window() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::ExitBeforeReady,
        stderr_chunks: vec![
            "provider config invalid\n".to_string(),
            "token missing\n".to_string(),
        ],
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_start_timeout_ms = 5_000,
        no_discovery(),
    );

    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert_eq!(error.status, 503);
    assert!(error.message.contains("spawn failed:"));
    assert!(
        error
            .message
            .contains("OpenCode server exited before becoming ready"),
        "message: {}",
        error.message
    );
    assert!(error.message.contains("provider config invalid"));
    assert!(error
        .message
        .contains("no running OpenCode background service was found"));
    assert_eq!(fake.invocations().len(), 1);

    let status = fixture.process.status();
    assert!(!status.ready);
    assert_eq!(
        status.stderr_tail,
        vec!["provider config invalid", "token missing"]
    );
    assert!(status
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("spawn failed:")));

    let second = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(second.code, "upstream_unavailable");
    assert!(second
        .message
        .contains("failed to start 1 time(s) in a row"));
    assert!(second.message.contains("retrying in"));
    assert_eq!(fake.invocations().len(), 1);

    tokio::time::sleep(Duration::from_millis(2_100)).await;
    let third = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(third.code, "upstream_unavailable");
    assert_eq!(fake.invocations().len(), 2);
}

#[tokio::test]
async fn reports_a_missing_cli_binary_as_a_spawn_failure() {
    let fixture = fixture(
        None,
        |config| config.upstream_bin = None,
        UpstreamProcessOptions {
            find_binary: Some(no_binary()),
            ..no_discovery()
        },
    );
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(error.message.contains(
        "OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary."
    ));
    let status = fixture.process.status();
    assert_eq!(status.binary, None);
    assert!(!status.ready);
    assert!(status
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("OpenCode CLI executable not found")));
}

#[tokio::test]
async fn rediscovers_binary_once_after_cached_path_disappears() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let stale_dir = tempfile::tempdir().expect("stale dir");
    let stale_path = stale_dir.path().join("removed-opencode");
    let fake_path = fake.path().to_path_buf();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_find = calls.clone();
    let find_binary: FindBinaryFn = Arc::new(move |_explicit| {
        let call = calls_for_find.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            Some(stale_path.clone())
        } else {
            Some(fake_path.clone())
        }
    });
    let options = UpstreamProcessOptions {
        find_binary: Some(find_binary),
        ..no_discovery()
    };
    let fixture = fixture(None, |config| config.upstream_bin = None, options);
    let endpoint = fixture
        .process
        .resolve()
        .await
        .expect("rediscovered binary spawns");
    let expected = fake.path().to_string_lossy().into_owned();
    assert_eq!(endpoint.binary.as_deref(), Some(expected.as_str()));
    assert_eq!(
        fixture.process.status().binary.as_deref(),
        Some(expected.as_str())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(fake.invocations().len(), 1);
    fixture.process.stop().await;
}

#[tokio::test]
async fn explicit_open_code_bin_keeps_a_clear_error_after_rediscovery_fails() {
    if !require_posix_fake() {
        return;
    }
    let stale_dir = tempfile::tempdir().expect("stale dir");
    let stale_path = stale_dir.path().join("removed-opencode");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_find = calls.clone();
    let find_binary: FindBinaryFn = Arc::new(move |_explicit| {
        if calls_for_find.fetch_add(1, Ordering::SeqCst) == 0 {
            Some(stale_path.clone())
        } else {
            None
        }
    });
    let options = UpstreamProcessOptions {
        find_binary: Some(find_binary),
        ..no_discovery()
    };
    let fixture = fixture(
        None,
        |config| config.upstream_bin = Some("/missing/explicit-opencode".to_string()),
        options,
    );
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(error.message.contains(
        "OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary."
    ));
    assert_eq!(fixture.process.status().binary, None);
}

// ------------------------------------------------------------- lifecycle / crashes

#[tokio::test]
async fn replaces_the_previous_child_on_invalidate_and_ignores_its_late_exit() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");
    assert!(is_process_alive(Some(first_pid)));

    fixture.process.invalidate("test restart");
    assert!(!fixture.process.status().ready);

    let second = fixture.process.resolve().await.expect("replacement spawn");
    let second_pid = second.pid.expect("pid");
    assert_ne!(second_pid, first_pid);
    assert_eq!(fake.invocations().len(), 2);
    wait_until(
        || !is_process_alive(Some(first_pid)),
        Duration::from_secs(2),
        "replaced child killed",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let status = fixture.process.status();
    assert!(status.ready);
    assert_eq!(status.pid, Some(second_pid));
    assert!(is_process_alive(Some(second_pid)));

    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(second_pid)),
        Duration::from_secs(2),
        "second child exit",
    )
    .await;
}

#[tokio::test]
async fn mark_stale_kills_and_replaces_and_ignores_old_generations() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "initial")]),
        1.0
    );
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "stale")]),
        0.0
    );

    fixture
        .process
        .mark_stale("hung upstream", Some(first.generation));
    let status = fixture.process.status();
    assert!(!status.ready);
    assert_eq!(status.last_error.as_deref(), Some("hung upstream"));
    wait_until(
        || !is_process_alive(Some(first_pid)),
        Duration::from_secs(2),
        "stale child killed",
    )
    .await;

    let second = fixture.process.resolve().await.expect("replacement spawn");
    let second_pid = second.pid.expect("pid");
    assert_ne!(second_pid, first_pid);
    assert_eq!(fake.invocations().len(), 2);
    assert!(fixture.process.status().ready);
    assert_eq!(fixture.process.status().pid, Some(second_pid));
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "initial")]),
        1.0
    );
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "stale")]),
        1.0
    );

    // A late failure reported for the replaced endpoint must not kill the
    // healthy replacement.
    fixture
        .process
        .mark_stale("late failure from the old endpoint", Some(first.generation));
    let status = fixture.process.status();
    assert!(status.ready);
    assert_eq!(status.pid, Some(second_pid));
    assert!(is_process_alive(Some(second_pid)));
    assert_eq!(fake.invocations().len(), 2);

    // An unscoped signal still applies.
    fixture.process.mark_stale("unscoped failure", None);
    assert!(!fixture.process.status().ready);
    wait_until(
        || !is_process_alive(Some(second_pid)),
        Duration::from_secs(2),
        "unscoped stale child killed",
    )
    .await;
}

#[tokio::test]
async fn detects_unexpected_child_exit() {
    if !require_posix_fake() {
        return;
    }
    let crash_dir = tempfile::tempdir().expect("crash dir");
    let crash_file = crash_dir.path().join("crash");
    let fake = FakeCli::with_config(FakeCliConfig {
        crash_file: Some(crash_file.clone()),
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");
    std::fs::write(&crash_file, "crash").expect("trigger crash");
    wait_until(
        || !fixture.process.status().ready,
        Duration::from_secs(3),
        "child crash noticed",
    )
    .await;
    let status = fixture.process.status();
    assert!(status
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("exited") && message.contains("code=1")));
    assert_eq!(status.pid, None);
    assert_eq!(status.source, None);
    assert!(!is_process_alive(Some(first_pid)));

    std::fs::remove_file(&crash_file).expect("remove crash trigger");
    let second = fixture
        .process
        .resolve()
        .await
        .expect("restart after crash");
    assert_ne!(second.pid, first.pid);
    assert!(fixture.process.status().ready);
    assert_eq!(fake.invocations().len(), 2);
    fixture.process.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn crash_by_signal_records_node_style_names_in_log_and_status() {
    if !require_posix_fake() {
        return;
    }
    for (signal, name) in [(libc::SIGSEGV, "SIGSEGV"), (libc::SIGBUS, "SIGBUS")] {
        let crash_dir = tempfile::tempdir().expect("crash dir");
        let crash_file = crash_dir.path().join("crash");
        let fake = FakeCli::with_config(FakeCliConfig {
            crash_file: Some(crash_file.clone()),
            crash_signal: Some(signal),
            ..Default::default()
        });
        let fixture = fixture(Some(&fake), |_| {}, no_discovery());
        let endpoint = fixture.process.resolve().await.expect("spawn");
        let pid = endpoint.pid.expect("pid");
        std::fs::write(&crash_file, "crash").expect("trigger signal crash");
        wait_until(
            || !fixture.process.status().ready,
            Duration::from_secs(3),
            "signal crash noticed",
        )
        .await;
        let status = fixture.process.status();
        let expected = format!("signal={name}");
        assert!(
            status
                .last_error
                .as_deref()
                .is_some_and(|message| message.contains("exited") && message.contains(&expected)),
            "unexpected lastError: {:?}",
            status.last_error
        );
        assert_eq!(status.pid, None);
        assert!(!is_process_alive(Some(pid)));

        wait_until(
            || {
                log_lines(&fixture)
                    .iter()
                    .any(|line| line.contains("OpenCode server process exited"))
            },
            Duration::from_secs(2),
            "exit error log",
        )
        .await;
        let line = log_lines(&fixture)
            .into_iter()
            .find(|line| line.contains("OpenCode server process exited"))
            .expect("error log line");
        let value: serde_json::Value = serde_json::from_str(&line).expect("valid JSON log line");
        assert_eq!(value["level"], json!(50));
        assert!(value["code"].is_null());
        assert_eq!(value["signal"], json!(name));
        fixture.process.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immediate_exit_after_readiness_is_not_published_as_healthy() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::ExitAfterReady,
        ..Default::default()
    });
    let options = UpstreamProcessOptions {
        after_child_adopted: Some(Arc::new(
            |_pid: u32, exited: Arc<std::sync::atomic::AtomicBool>| {
                // Hold publication open until the child has exited and the driver
                // has observed it, deterministically reproducing the race.
                Box::pin(async move {
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                    while !exited.load(std::sync::atomic::Ordering::Acquire)
                        && tokio::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                })
            },
        )),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(
        error.message.contains("OpenCode server exited"),
        "unexpected error: {}",
        error.message
    );
    wait_until(
        || {
            log_lines(&fixture)
                .iter()
                .any(|line| line.contains("OpenCode server process exited"))
        },
        Duration::from_secs(2),
        "driver recording the exit",
    )
    .await;
    let status = fixture.process.status();
    assert!(!status.ready);
    assert_eq!(status.pid, None);
    assert_eq!(status.url, None);
    assert!(status
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("exited")));
    let pid = fake.pids()[0];
    assert!(!is_process_alive(Some(pid)));
    assert_eq!(fake.invocations().len(), 1);
}

#[tokio::test]
async fn notices_that_a_restart_after_stop_has_died() {
    if !require_posix_fake() {
        return;
    }
    let crash_dir = tempfile::tempdir().expect("crash dir");
    let crash_file = crash_dir.path().join("crash");
    let fake = FakeCli::with_config(FakeCliConfig {
        crash_file: Some(crash_file.clone()),
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    fixture.process.resolve().await.expect("first spawn");
    fixture.process.stop().await;
    let second = fixture.process.resolve().await.expect("restart after stop");
    let second_pid = second.pid.expect("pid");
    assert!(fixture.process.status().ready);

    std::fs::write(&crash_file, "crash").expect("trigger crash");
    wait_until(
        || !fixture.process.status().ready,
        Duration::from_secs(3),
        "restarted child crash noticed",
    )
    .await;
    assert!(fixture
        .process
        .status()
        .last_error
        .as_deref()
        .is_some_and(|message| message.contains("exited")));
    assert!(!is_process_alive(Some(second_pid)));
}

#[tokio::test]
async fn stop_is_non_terminal_and_shutdown_is_terminal() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");
    fixture.process.stop().await;
    assert!(!fixture.process.status().ready);
    wait_until(
        || !is_process_alive(Some(first_pid)),
        Duration::from_secs(2),
        "first child exit after stop",
    )
    .await;
    assert!(fake.signals().iter().any(|signal| signal == "TERM"));
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "initial")]),
        1.0
    );

    let second = fixture.process.resolve().await.expect("restart after stop");
    let second_pid = second.pid.expect("pid");
    assert_ne!(second_pid, first_pid);
    assert_eq!(fake.invocations().len(), 2);
    assert!(fixture.process.status().ready);
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "restart")]),
        1.0
    );

    fixture.process.shutdown().await;
    assert!(!fixture.process.status().ready);
    wait_until(
        || !is_process_alive(Some(second_pid)),
        Duration::from_secs(2),
        "second child exit after shutdown",
    )
    .await;
    assert!(
        fake.signals()
            .iter()
            .filter(|signal| *signal == "TERM")
            .count()
            >= 2
    );

    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert_eq!(error.message, "upstream is shutting down");
    assert_eq!(fake.invocations().len(), 2);
    assert!(!fixture.process.status().ready);
}

#[tokio::test]
async fn stop_during_pending_start_kills_the_unadopted_child() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::NeverReady,
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_start_timeout_ms = 5_000,
        no_discovery(),
    );
    let process = fixture.process.clone();
    let pending = tokio::spawn(async move { process.resolve().await });
    wait_until(
        || !fake.pids().is_empty(),
        Duration::from_secs(2),
        "pending child spawn",
    )
    .await;
    let pid = fake.pids()[0];
    assert!(is_process_alive(Some(pid)));

    fixture.process.stop().await;
    let error = expect_resolve_error(pending.await.expect("pending resolve joins"));
    assert_eq!(error.code, "upstream_unavailable");
    assert!(
        error.message.contains("stopped while it was starting")
            || error.message.contains("exited before becoming ready"),
        "unexpected stop-race error: {}",
        error.message
    );
    assert!(!fixture.process.status().ready);
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "unadopted child killed by stop",
    )
    .await;
    assert_eq!(fake.invocations().len(), 1);

    let follow_up = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(follow_up.code, "upstream_unavailable");
    assert!(!follow_up.message.contains("shutting down"));
    assert_eq!(fake.invocations().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_wins_over_a_spawn_that_has_not_registered_its_child() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::NeverReady,
        ..Default::default()
    });
    let fake_path = fake.path().to_path_buf();
    let lookups = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let lookups_for_find = lookups.clone();
    let entered_for_find = entered.clone();
    let gate_for_find = gate.clone();
    let find_binary: FindBinaryFn = Arc::new(move |_explicit| {
        let lookup = lookups_for_find.fetch_add(1, Ordering::SeqCst) + 1;
        if lookup == 1 {
            // Construction-time lookup: pretend the CLI is not installed yet.
            return None;
        }
        entered_for_find.store(true, Ordering::SeqCst);
        let (lock, condvar) = &*gate_for_find;
        let mut released = lock.lock().unwrap_or_else(|error| error.into_inner());
        while !*released {
            released = condvar
                .wait(released)
                .unwrap_or_else(|error| error.into_inner());
        }
        Some(fake_path.clone())
    });
    let options = UpstreamProcessOptions {
        find_binary: Some(find_binary),
        ..no_discovery()
    };
    let fixture = fixture(None, |config| config.upstream_bin = None, options);
    let process = fixture.process.clone();
    let pending = tokio::spawn(async move { process.resolve().await });
    wait_until(
        || entered.load(Ordering::SeqCst),
        Duration::from_secs(2),
        "spawn entering binary lookup",
    )
    .await;
    let stop_process = fixture.process.clone();
    let stopping = tokio::spawn(async move { stop_process.stop().await });
    // Let stop advance its generation and park on the in-flight start.
    tokio::time::sleep(Duration::from_millis(30)).await;
    {
        let mut released = gate.0.lock().unwrap_or_else(|error| error.into_inner());
        *released = true;
        gate.1.notify_all();
    }
    tokio::time::timeout(Duration::from_millis(500), stopping)
        .await
        .expect("stop must not wait for the readiness timeout")
        .expect("stop task joins");
    let error = expect_resolve_error(pending.await.expect("resolve task joins"));
    assert_eq!(error.code, "upstream_unavailable");
    assert!(
        error.message.contains("stopped while it was starting")
            || error.message.contains("OpenCode server exited"),
        "unexpected error: {}",
        error.message
    );
    assert!(!fixture.process.status().ready);
    assert!(
        fake.invocations().is_empty(),
        "no child may be spawned after stop"
    );
    assert!(fake.pids().is_empty(), "no child may survive the stop");
}

#[tokio::test]
async fn shutdown_during_pending_start_rejects_promptly() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::NeverReady,
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_start_timeout_ms = 5_000,
        no_discovery(),
    );
    let process = fixture.process.clone();
    let pending = tokio::spawn(async move { process.resolve().await });
    wait_until(
        || !fake.pids().is_empty(),
        Duration::from_secs(2),
        "pending child spawn",
    )
    .await;
    let pid = fake.pids()[0];
    let started = Instant::now();
    fixture.process.shutdown().await;
    let elapsed = started.elapsed();

    let error = expect_resolve_error(pending.await.expect("pending resolve joins"));
    assert_eq!(error.code, "upstream_unavailable");
    assert_eq!(error.message, "upstream is shutting down");
    assert!(
        elapsed < Duration::from_millis(1_500),
        "shutdown took {elapsed:?}"
    );
    assert!(!fixture.process.status().ready);
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "unadopted child killed by shutdown",
    )
    .await;
    assert_eq!(fake.invocations().len(), 1);

    let again = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(again.message, "upstream is shutting down");
    assert_eq!(fake.invocations().len(), 1);
}

#[tokio::test]
async fn stop_racing_discovery_does_not_publish_the_endpoint() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::ExitBeforeReady,
        ..Default::default()
    });
    let entered = Arc::new(AtomicBool::new(false));
    let (release_tx, release_rx) = watch::channel(false);
    let entered_for_discover = entered.clone();
    let options = UpstreamProcessOptions {
        discover: Some(Arc::new(move || -> DiscoverFuture {
            let entered = entered_for_discover.clone();
            let mut release = release_rx.clone();
            Box::pin(async move {
                entered.store(true, Ordering::SeqCst);
                while !*release.borrow() {
                    if release.changed().await.is_err() {
                        break;
                    }
                }
                Ok(Some(UpstreamEndpoint {
                    url: Url::parse("http://127.0.0.1:1").expect("valid discovered url"),
                    password: Some("p".to_string()),
                    source: EndpointSource::Discovered,
                    binary: None,
                    pid: None,
                    version: None,
                    generation: 0,
                }))
            })
        })),
        ..Default::default()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let process = fixture.process.clone();
    let pending = tokio::spawn(async move { process.resolve().await });
    wait_until(
        || entered.load(Ordering::SeqCst),
        Duration::from_secs(2),
        "resolve entering discovery",
    )
    .await;
    let stop_process = fixture.process.clone();
    let stopping = tokio::spawn(async move { stop_process.stop().await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let _ = release_tx.send(true);
    stopping.await.expect("stop task joins");
    let error = expect_resolve_error(pending.await.expect("resolve task joins"));
    assert_eq!(error.code, "upstream_unavailable");
    assert!(!fixture.process.status().ready);
}

#[tokio::test]
async fn stop_escalates_to_sigkill_when_term_is_ignored() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ignore_term: true,
        ..Default::default()
    });
    let options = UpstreamProcessOptions {
        stop_timeout_ms: Some(150),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    let started = Instant::now();
    fixture.process.stop().await;
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(140),
        "stop returned too early: {elapsed:?}"
    );
    assert!(
        !is_process_alive(Some(pid)),
        "stop returned before the killed child was reaped"
    );
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "stubborn child killed",
    )
    .await;
    assert!(fake.signals().is_empty());
    assert!(!fixture.process.status().ready);
}

#[tokio::test]
async fn shutdown_waits_for_killed_children_to_be_reaped() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ignore_term: true,
        ..Default::default()
    });
    let options = UpstreamProcessOptions {
        stop_timeout_ms: Some(150),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    fixture.process.shutdown().await;
    assert!(
        !is_process_alive(Some(pid)),
        "shutdown returned before the killed child was reaped"
    );
    assert!(!fixture.process.status().ready);
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_kills_descendant_processes_of_the_spawned_cli() {
    if !require_posix_fake() {
        return;
    }
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().expect("script dir");
    let child_pid_file = dir.path().join("descendant.pid");
    let script_path = dir.path().join("opencode-with-descendant");
    let script = format!(
        "#!/bin/sh\n\
         sleep 3600 &\n\
         echo $! > \"{}\"\n\
         hostname=\"127.0.0.1\"\n\
         port=\"\"\n\
         while [ \"$#\" -gt 0 ]; do\n\
           case \"$1\" in\n\
             --hostname) hostname=\"$2\"; shift 2 ;;\n\
             --port) port=\"$2\"; shift 2 ;;\n\
             *) shift ;;\n\
           esac\n\
         done\n\
         echo \"server listening on http://$hostname:$port\"\n\
         echo \"server password descendant-pw\"\n\
         while true; do sleep 0.2; done\n",
        child_pid_file.display()
    );
    std::fs::write(&script_path, script).expect("write script");
    let mut permissions = std::fs::metadata(&script_path)
        .expect("stat script")
        .permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).expect("chmod script");
    let script_for_config = script_path.clone();
    let fixture = fixture(
        None,
        move |config| config.upstream_bin = Some(script_for_config.to_string_lossy().into_owned()),
        no_discovery(),
    );
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let parent_pid = endpoint.pid.expect("pid");
    wait_until(
        || std::fs::read_to_string(&child_pid_file).is_ok(),
        Duration::from_secs(2),
        "descendant pid written",
    )
    .await;
    let descendant_pid: u32 = std::fs::read_to_string(&child_pid_file)
        .expect("read descendant pid")
        .trim()
        .parse()
        .expect("parse descendant pid");
    assert!(is_process_alive(Some(descendant_pid)));
    fixture.process.shutdown().await;
    assert!(!is_process_alive(Some(parent_pid)));
    let deadline = Instant::now() + Duration::from_secs(2);
    while is_process_alive(Some(descendant_pid)) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    if is_process_alive(Some(descendant_pid)) {
        // Keep a failed test from leaking a host process.
        unsafe {
            libc::kill(descendant_pid as i32, libc::SIGKILL);
        }
        panic!("shutdown left descendant process {descendant_pid} alive");
    }
}

// ------------------------------------------------------------------- reprobe

#[tokio::test]
async fn reprobe_keeps_the_child_when_the_remembered_endpoint_answers() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let probed = Arc::new(Mutex::new(Vec::<String>::new()));
    let probed_for_probe = probed.clone();
    let options = UpstreamProcessOptions {
        probe: Some(Arc::new(move |endpoint: UpstreamEndpoint| -> ProbeFuture {
            let probed = probed_for_probe.clone();
            Box::pin(async move {
                probed
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(endpoint_url(&endpoint));
                ProbeResult::Ok
            })
        })),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");

    fixture
        .process
        .reprobe("Upstream request timed out: test", Some(first.generation));
    assert!(!fixture.process.status().ready);
    assert_eq!(
        fixture.process.status().last_error.as_deref(),
        Some("Upstream request timed out: test")
    );
    assert!(is_process_alive(Some(first_pid)));

    // A second timeout before the next resolve must not cancel the re-probe.
    fixture
        .process
        .reprobe("Upstream request timed out: second", Some(first.generation));
    let again = fixture.process.resolve().await.expect("re-verified");
    assert_eq!(again.pid, first.pid);
    assert_eq!(endpoint_url(&again), endpoint_url(&first));
    assert_eq!(fake.invocations().len(), 1);
    assert!(fake.signals().is_empty());
    assert!(fixture.process.status().ready);
    assert_eq!(probed.lock().unwrap().len(), 1);

    fixture.process.stop().await;
}

#[tokio::test]
async fn reprobe_escalates_to_a_stale_replacement_when_the_endpoint_is_absent() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let result = Arc::new(Mutex::new(ProbeResult::Ok));
    let result_for_probe = result.clone();
    let options = UpstreamProcessOptions {
        probe: Some(Arc::new(
            move |_endpoint: UpstreamEndpoint| -> ProbeFuture {
                let result = result_for_probe.clone();
                Box::pin(async move { *result.lock().unwrap_or_else(|error| error.into_inner()) })
            },
        )),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let first = fixture.process.resolve().await.expect("first spawn");
    let first_pid = first.pid.expect("pid");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "stale")]),
        0.0
    );

    *result.lock().unwrap() = ProbeResult::Absent;
    fixture
        .process
        .reprobe("Upstream request timed out: throw", Some(first.generation));
    let second = fixture.process.resolve().await.expect("replacement spawn");
    let second_pid = second.pid.expect("pid");
    assert_ne!(second_pid, first_pid);
    assert_eq!(fake.invocations().len(), 2);
    assert!(fixture.process.status().ready);
    assert_eq!(fixture.process.status().pid, Some(second_pid));
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "stale")]),
        1.0
    );
    wait_until(
        || !is_process_alive(Some(first_pid)),
        Duration::from_secs(2),
        "child that failed its re-probe killed",
    )
    .await;

    fixture.process.stop().await;
}

#[tokio::test]
async fn reprobe_ignores_replaced_generations_and_stop_clears_the_request() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let probe_calls = Arc::new(Mutex::new(0usize));
    let probe_calls_for_probe = probe_calls.clone();
    let options = UpstreamProcessOptions {
        probe: Some(Arc::new(
            move |_endpoint: UpstreamEndpoint| -> ProbeFuture {
                let calls = probe_calls_for_probe.clone();
                Box::pin(async move {
                    *calls.lock().unwrap_or_else(|error| error.into_inner()) += 1;
                    ProbeResult::Ok
                })
            },
        )),
        ..no_discovery()
    };
    let fixture = fixture(Some(&fake), |_| {}, options);
    let first = fixture.process.resolve().await.expect("first spawn");
    fixture.process.invalidate("operator restart");
    let second = fixture.process.resolve().await.expect("second spawn");
    assert_eq!(fake.invocations().len(), 2);

    // A timeout reported for the replaced endpoint must not unpublish the
    // replacement.
    fixture
        .process
        .reprobe("late timeout from the old endpoint", Some(first.generation));
    assert!(fixture.process.status().ready);
    assert_eq!(fixture.process.status().pid, second.pid);
    assert_eq!(fake.invocations().len(), 2);

    // stop() drops the child and the remembered endpoint, so the next resolve
    // spawns rather than re-verifying anything.
    fixture
        .process
        .reprobe("Upstream request timed out: stop", Some(second.generation));
    fixture.process.stop().await;
    let third = fixture.process.resolve().await.expect("third spawn");
    assert_ne!(third.pid, second.pid);
    assert_eq!(fake.invocations().len(), 3);
    assert_eq!(*probe_calls.lock().unwrap(), 0);
    assert!(fixture.process.status().ready);
    fixture.process.stop().await;
}

#[tokio::test]
async fn reprobe_reuses_the_remembered_discovered_service() {
    let discovered = UpstreamEndpoint {
        url: Url::parse("http://127.0.0.1:20999").expect("valid url"),
        password: Some("discovered-password".to_string()),
        source: EndpointSource::Discovered,
        binary: None,
        pid: Some(std::process::id()),
        version: None,
        generation: 0,
    };
    let discoveries = Arc::new(Mutex::new(0usize));
    let probes = Arc::new(Mutex::new(Vec::<String>::new()));
    let discoveries_for_discover = discoveries.clone();
    let discovered_for_discover = discovered.clone();
    let probes_for_probe = probes.clone();
    let options = UpstreamProcessOptions {
        find_binary: Some(no_binary()),
        discover: Some(Arc::new(move || -> DiscoverFuture {
            let discoveries = discoveries_for_discover.clone();
            let discovered = discovered_for_discover.clone();
            Box::pin(async move {
                *discoveries
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) += 1;
                Ok(Some(discovered))
            })
        })),
        probe: Some(Arc::new(move |endpoint: UpstreamEndpoint| -> ProbeFuture {
            let probes = probes_for_probe.clone();
            Box::pin(async move {
                probes
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(endpoint_url(&endpoint));
                ProbeResult::Ok
            })
        })),
        ..Default::default()
    };
    let fixture = fixture(None, |_| {}, options);
    let first = fixture.process.resolve().await.expect("discovered service");
    assert_eq!(first.source, EndpointSource::Discovered);
    assert_eq!(endpoint_url(&first), "http://127.0.0.1:20999");
    assert_eq!(*discoveries.lock().unwrap(), 1);
    assert!(probes.lock().unwrap().is_empty());

    fixture
        .process
        .reprobe("Upstream request timed out: discovered", None);
    let again = fixture
        .process
        .resolve()
        .await
        .expect("re-verified discovered service");
    assert_eq!(again.url, first.url);
    assert_eq!(again.password.as_deref(), Some("discovered-password"));
    assert_eq!(*discoveries.lock().unwrap(), 1);
    assert_eq!(
        *probes.lock().unwrap(),
        vec!["http://127.0.0.1:20999".to_string()]
    );
}

// -------------------------------------------------------------------- metrics

#[tokio::test]
async fn counts_initial_stale_invalidated_and_restart_starts() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let first = fixture.process.resolve().await.expect("initial");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "initial")]),
        1.0
    );

    fixture
        .process
        .mark_stale("hung upstream", Some(first.generation));
    fixture.process.resolve().await.expect("stale replacement");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "stale")]),
        1.0
    );

    fixture.process.invalidate("operator restart");
    fixture
        .process
        .resolve()
        .await
        .expect("invalidated replacement");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "invalidated")]),
        1.0
    );

    fixture.process.stop().await;
    fixture.process.resolve().await.expect("restart");
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "restart")]),
        1.0
    );
    assert_eq!(
        fixture
            .metrics
            .upstream_restarts
            .get(&[("reason", "initial")]),
        1.0
    );
    fixture.process.stop().await;
}

// --------------------------------------------------------------------- probes

#[tokio::test]
async fn probe_classifies_statuses_and_sends_basic_auth() {
    let expected_auth = basic_auth("pw");
    let cases = [
        (200, ProbeResult::Ok),
        (204, ProbeResult::Ok),
        (400, ProbeResult::Ok),
        (401, ProbeResult::Unauthorized),
        (403, ProbeResult::Unauthorized),
        (404, ProbeResult::Absent),
        (500, ProbeResult::Absent),
        (503, ProbeResult::Absent),
    ];
    for (status, expected) in cases {
        let server = start_probe_server(status, 0).await;
        let url = Url::parse(&server.url).expect("probe url");
        let result = probe_endpoint(&url, Some("pw"), 2_000).await;
        assert_eq!(result, expected, "status {status}");
        let seen = server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        assert_eq!(
            seen,
            vec![Some(expected_auth.clone())],
            "authorization header for status {status}"
        );
    }

    let server = start_probe_server(200, 0).await;
    let url = Url::parse(&server.url).expect("probe url");
    assert_eq!(probe_endpoint(&url, None, 2_000).await, ProbeResult::Ok);
    assert_eq!(
        *server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
        vec![None]
    );
    let empty = start_probe_server(200, 0).await;
    let empty_url = Url::parse(&empty.url).expect("probe url");
    assert_eq!(
        probe_endpoint(&empty_url, Some(""), 2_000).await,
        ProbeResult::Ok
    );
    assert_eq!(
        *empty.seen.lock().unwrap_or_else(|error| error.into_inner()),
        vec![None]
    );
}

#[tokio::test]
async fn probe_timeout_and_connection_refused_are_absent() {
    assert_eq!(PROBE_TIMEOUT_MS, 5_000);
    let server = start_probe_server(200, 500).await;
    let url = Url::parse(&server.url).expect("probe url");
    let started = Instant::now();
    assert_eq!(probe_endpoint(&url, None, 100).await, ProbeResult::Absent);
    assert!(started.elapsed() < Duration::from_millis(450));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind and release port");
    let address = listener.local_addr().expect("released address");
    drop(listener);
    let refused = Url::parse(&format!("http://{address}")).expect("refused url");
    assert_eq!(
        probe_endpoint(&refused, None, 500).await,
        ProbeResult::Absent
    );
}

struct OpenSslServer {
    url: Url,
    child: tokio::process::Child,
}

impl OpenSslServer {
    async fn start(cert: &Path, key: &Path) -> Option<Self> {
        let openssl_available = std::process::Command::new("openssl")
            .arg("version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !openssl_available {
            eprintln!("skipping TLS probe test: openssl CLI unavailable");
            return None;
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").ok()?;
        let port = listener.local_addr().ok()?.port();
        drop(listener);
        let mut command = tokio::process::Command::new("openssl");
        command
            .arg("s_server")
            .arg("-accept")
            .arg(format!("127.0.0.1:{port}"))
            .arg("-cert")
            .arg(cert)
            .arg("-key")
            .arg(key)
            .arg("-www")
            .arg("-quiet");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().ok()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let address = format!("127.0.0.1:{port}")
                .parse()
                .expect("valid loopback socket address");
            if std::net::TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok() {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill().await;
                return None;
            }
            if let Ok(Some(_)) = child.try_wait() {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        Some(Self {
            url: Url::parse(&format!("https://127.0.0.1:{port}")).ok()?,
            child,
        })
    }

    async fn stop(mut self) {
        let _ = self.child.kill().await;
    }
}

#[tokio::test]
async fn probe_trusts_an_extra_ca_bundle_in_addition_to_native_roots() {
    let Some(fixture) = create_tls_fixture() else {
        return;
    };
    let Some(server) = OpenSslServer::start(&fixture.server_cert, &fixture.server_key).await else {
        return;
    };

    // The test CA is not one of the native platform roots.
    let without_extra = probe_endpoint_with_extra_ca(&server.url, None, 2_000, None).await;
    assert_eq!(without_extra, ProbeResult::Absent);
    // Merging the PEM bundle as an extra root makes the same endpoint reachable.
    let with_extra =
        probe_endpoint_with_extra_ca(&server.url, None, 2_000, Some(&fixture.ca)).await;
    assert_eq!(with_extra, ProbeResult::Ok);
    server.stop().await;
}

#[test]
fn extra_ca_loader_reports_missing_and_unusable_bundles() {
    let root = tempfile::tempdir().expect("tls loader dir");
    let missing = root.path().join("missing.pem");
    assert!(matches!(
        load_extra_ca_certs(&missing),
        Err(TlsConfigError::Read { .. })
    ));
    let empty = root.path().join("empty.pem");
    std::fs::write(&empty, "").expect("write empty bundle");
    assert!(load_extra_ca_certs(&empty).is_err());
    let malformed = root.path().join("malformed.pem");
    std::fs::write(&malformed, "not a certificate").expect("write malformed bundle");
    assert!(load_extra_ca_certs(&malformed).is_err());
    if let Some(fixture) = create_tls_fixture() {
        let certificates = load_extra_ca_certs(&fixture.ca).expect("valid bundle loads");
        assert_eq!(certificates.len(), 1);
    }
}

#[tokio::test]
async fn env_upstream_publishes_and_reuses_a_reachable_endpoint() {
    let server = start_probe_server(200, 0).await;
    let fixture = env_fixture(&format!("{}/", server.url), Some("pw"));
    let endpoint = fixture
        .process
        .resolve()
        .await
        .expect("env upstream reachable");
    assert_eq!(endpoint.source, EndpointSource::Env);
    assert_eq!(endpoint_url(&endpoint), server.url);
    assert_eq!(endpoint.password.as_deref(), Some("pw"));
    assert_eq!(endpoint.pid, None);
    let status = fixture.process.status();
    assert!(status.ready);
    assert_eq!(status.source, Some(EndpointSource::Env));
    assert_eq!(status.url.as_deref(), Some(server.url.as_str()));
    assert_eq!(status.last_error, None);
    assert_eq!(
        *server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
        vec![Some(basic_auth("pw"))]
    );

    let again = fixture
        .process
        .resolve()
        .await
        .expect("cached env endpoint reused");
    assert_eq!(again, endpoint);
    assert_eq!(
        server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len(),
        1
    );
}

#[tokio::test]
async fn env_upstream_401_is_unauthorized_and_backs_off() {
    let server = start_probe_server(401, 0).await;
    let fixture = env_fixture(&server.url, Some("wrong"));
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "upstream_unauthorized");
    assert!(error.message.contains("OPENCODE_SERVER_PASSWORD"));
    assert!(!error.message.contains("not reachable"));
    let status = fixture.process.status();
    assert!(!status.ready);
    assert_eq!(status.last_error.as_deref(), Some(error.message.as_str()));

    let second = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(second.code, "upstream_unavailable");
    assert!(second
        .message
        .contains("failed to start 1 time(s) in a row"));
    assert_eq!(
        server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len(),
        1
    );
}

#[tokio::test]
async fn env_upstream_accepts_a_400_challenge_and_rejects_a_500() {
    let challenge = start_probe_server(400, 0).await;
    let fixture = env_fixture(&challenge.url, None);
    let endpoint = fixture.process.resolve().await.expect("400 is reachable");
    assert_eq!(endpoint_url(&endpoint), challenge.url);
    assert!(fixture.process.status().ready);
    assert_eq!(
        *challenge
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
        vec![None]
    );

    let failing = start_probe_server(500, 0).await;
    let fixture = env_fixture(&failing.url, None);
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "upstream_unreachable");
    assert!(error.message.contains("is not reachable"));
    assert!(error.message.contains(&failing.url));
    assert!(!fixture.process.status().ready);
    assert_eq!(
        fixture.process.status().last_error.as_deref(),
        Some(error.message.as_str())
    );

    let second = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(second.code, "upstream_unavailable");
    assert!(second
        .message
        .contains("failed to start 1 time(s) in a row"));
    assert_eq!(
        failing
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len(),
        1
    );
}

#[tokio::test]
async fn env_upstream_probe_timeout_is_unreachable() {
    let server = start_probe_server(200, 500).await;
    let fixture = fixture(
        None,
        |config| config.upstream_url = Some(server.url.clone()),
        UpstreamProcessOptions {
            find_binary: Some(no_binary()),
            probe_timeout_ms: Some(100),
            ..no_discovery()
        },
    );
    let started = Instant::now();
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unreachable");
    assert!(error.message.contains("is not reachable"));
    assert!(started.elapsed() < Duration::from_millis(450));
    assert!(!fixture.process.status().ready);
}

#[tokio::test]
async fn new_constructor_supervises_an_env_endpoint_with_production_defaults() {
    let server = start_probe_server(200, 0).await;
    let data_dir = tempfile::tempdir().expect("data dir");
    let mut config = base_config(data_dir.path());
    config.upstream_url = Some(server.url.clone());
    config.upstream_password = None;
    let (logger, _) = capture_logger(&config);
    let process = UpstreamProcess::new(config, create_metrics(false), logger);
    let endpoint = process
        .resolve()
        .await
        .expect("env upstream via default probe");
    assert_eq!(endpoint.source, EndpointSource::Env);
    assert_eq!(endpoint_url(&endpoint), server.url);
    assert!(process.status().ready);
    assert_eq!(
        *server
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner()),
        vec![None]
    );
}

// ---------------------------------------------------------------- discovery

#[tokio::test]
async fn discovery_uses_an_alive_service_descriptor_after_the_probe() {
    let probe = start_probe_server(200, 0).await;
    let state = tempfile::tempdir().expect("state dir");
    let config_home = tempfile::tempdir().expect("config dir");
    let home = tempfile::tempdir().expect("home dir");
    write_service_json(
        state.path(),
        &json!({
            "url": format!("{}/", probe.url),
            "password": "discovered-pw",
            "pid": std::process::id(),
            "version": "2.3.2",
            "id": "svc_1",
        }),
    );
    let context = discovery_context(state.path(), config_home.path(), home.path());
    let options = UpstreamProcessOptions {
        find_binary: Some(no_binary()),
        discovery_context: Some(context),
        ..Default::default()
    };
    let fixture = fixture(None, |config| config.upstream_autostart = false, options);
    let endpoint = fixture.process.resolve().await.expect("discovered service");
    assert_eq!(endpoint.source, EndpointSource::Discovered);
    assert_eq!(endpoint_url(&endpoint), probe.url);
    assert_eq!(endpoint.password.as_deref(), Some("discovered-pw"));
    assert_eq!(endpoint.pid, Some(std::process::id()));
    assert_eq!(endpoint.version.as_deref(), Some("2.3.2"));
    assert_eq!(endpoint.binary, None);
    let status = fixture.process.status();
    assert!(status.ready);
    assert_eq!(status.source, Some(EndpointSource::Discovered));
    assert_eq!(status.url.as_deref(), Some(probe.url.as_str()));
    assert_eq!(status.pid, Some(std::process::id()));
    assert_eq!(
        *probe.seen.lock().unwrap_or_else(|error| error.into_inner()),
        vec![Some(basic_auth("discovered-pw"))]
    );
}

#[tokio::test]
async fn discovery_skips_a_dead_pid_without_probing() {
    let probe = start_probe_server(200, 0).await;
    let state = tempfile::tempdir().expect("state dir");
    let config_home = tempfile::tempdir().expect("config dir");
    let home = tempfile::tempdir().expect("home dir");
    let mut dead = std::process::Command::new(if cfg!(windows) { "cmd" } else { "sh" })
        .args(if cfg!(windows) {
            ["/C", "exit 0"]
        } else {
            ["-c", "exit 0"]
        })
        .spawn()
        .expect("spawn short-lived process");
    let dead_pid = dead.id();
    let _ = dead.wait();
    write_service_json(
        state.path(),
        &json!({ "url": probe.url, "password": "pw", "pid": dead_pid }),
    );
    let context = discovery_context(state.path(), config_home.path(), home.path());
    let options = UpstreamProcessOptions {
        find_binary: Some(no_binary()),
        discovery_context: Some(context),
        ..Default::default()
    };
    let fixture = fixture(None, |config| config.upstream_autostart = false, options);
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(error
        .message
        .contains("no running OpenCode background service was found"));
    assert!(!fixture.process.status().ready);
    assert!(probe
        .seen
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .is_empty());
}

#[tokio::test]
async fn discovery_uses_a_live_second_descriptor_when_the_first_pid_is_dead() {
    let probe = start_probe_server(200, 0).await;
    let state = tempfile::tempdir().expect("state dir");
    let config_home = tempfile::tempdir().expect("config dir");
    let home = tempfile::tempdir().expect("home dir");
    let mut dead = std::process::Command::new(if cfg!(windows) { "cmd" } else { "sh" })
        .args(if cfg!(windows) {
            ["/C", "exit 0"]
        } else {
            ["-c", "exit 0"]
        })
        .spawn()
        .expect("spawn short-lived process");
    let dead_pid = dead.id();
    let _ = dead.wait();
    write_service_json(
        state.path(),
        &json!({ "url": "http://127.0.0.1:1", "password": "stale-pw", "pid": dead_pid }),
    );
    write_service_json(
        config_home.path(),
        &json!({
            "url": probe.url,
            "password": "live-pw",
            "pid": std::process::id(),
        }),
    );
    let context = discovery_context(state.path(), config_home.path(), home.path());
    let options = UpstreamProcessOptions {
        find_binary: Some(no_binary()),
        discovery_context: Some(context),
        ..Default::default()
    };
    let fixture = fixture(None, |config| config.upstream_autostart = false, options);
    let endpoint = fixture.process.resolve().await.expect("live descriptor");
    assert_eq!(endpoint.source, EndpointSource::Discovered);
    assert_eq!(endpoint_url(&endpoint), probe.url);
    assert_eq!(endpoint.password.as_deref(), Some("live-pw"));
    assert_eq!(
        *probe.seen.lock().unwrap_or_else(|error| error.into_inner()),
        vec![Some(basic_auth("live-pw"))]
    );
}

#[tokio::test]
async fn discovery_rejects_a_service_whose_probe_is_unauthorized() {
    let probe = start_probe_server(401, 0).await;
    let state = tempfile::tempdir().expect("state dir");
    let config_home = tempfile::tempdir().expect("config dir");
    let home = tempfile::tempdir().expect("home dir");
    write_service_json(
        state.path(),
        &json!({ "url": probe.url, "password": "wrong", "pid": std::process::id() }),
    );
    let context = discovery_context(state.path(), config_home.path(), home.path());
    let options = UpstreamProcessOptions {
        find_binary: Some(no_binary()),
        discovery_context: Some(context),
        ..Default::default()
    };
    let fixture = fixture(None, |config| config.upstream_autostart = false, options);
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(!fixture.process.status().ready);
    assert_eq!(
        probe
            .seen
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len(),
        1
    );
}

// ------------------------------------------------------------ discovery module

fn write_executable(path: &Path, executable: bool) {
    std::fs::create_dir_all(path.parent().expect("parent dir")).expect("create dir");
    std::fs::write(path, "#!/bin/sh\nexit 0\n").expect("write candidate");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = if executable { 0o755 } else { 0o644 };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
            .expect("chmod candidate");
    }
    #[cfg(not(unix))]
    let _ = executable;
}

#[test]
fn explicit_path_and_path_lookup_follow_the_documented_order() {
    let root = tempfile::tempdir().expect("root");
    let explicit = root.path().join("explicit-opencode");
    write_executable(&explicit, true);
    let context = DiscoveryContext {
        env: HashMap::new(),
        home: root.path().to_path_buf(),
        cwd: root.path().to_path_buf(),
        platform: Platform::current(),
    };
    assert_eq!(
        context.find_opencode_binary(Some(&explicit.to_string_lossy())),
        Some(explicit.clone())
    );
    assert_eq!(
        find_opencode_binary(Some(&explicit.to_string_lossy())),
        Some(explicit.clone())
    );
    assert_eq!(
        context.find_opencode_binary(Some(&root.path().join("missing").to_string_lossy())),
        None
    );
    assert_eq!(
        context.find_opencode_binary(Some(&root.path().to_string_lossy())),
        None,
        "a directory is not an executable"
    );

    // PATH wins over every well-known directory.
    let executable_name = if cfg!(windows) {
        "opencode.exe"
    } else {
        "opencode"
    };
    let path_dir = root.path().join("path-bin");
    let path_binary = path_dir.join(executable_name);
    write_executable(&path_binary, true);
    let well_known = root.path().join(".local/bin").join(executable_name);
    write_executable(&well_known, true);
    let mut env = HashMap::new();
    env.insert("PATH".to_string(), path_dir.to_string_lossy().into_owned());
    let context = DiscoveryContext {
        env,
        home: root.path().to_path_buf(),
        cwd: root.path().to_path_buf(),
        platform: Platform::current(),
    };
    assert_eq!(context.find_opencode_binary(None), Some(path_binary));
}

#[test]
fn unix_discovery_requires_execute_permission() {
    if !cfg!(unix) {
        eprintln!(
            "skipping Unix execute-permission discovery test: X_OK semantics unavailable on this platform"
        );
        return;
    }
    let root = tempfile::tempdir().expect("root");
    let context = DiscoveryContext {
        env: HashMap::new(),
        home: root.path().to_path_buf(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Unix,
    };
    let plain = root.path().join("plain-opencode");
    write_executable(&plain, false);
    assert_eq!(
        context.find_opencode_binary(Some(&plain.to_string_lossy())),
        None,
        "a non-executable explicit path must be rejected"
    );
    write_executable(&plain, true);
    #[cfg(unix)]
    assert_eq!(
        context.find_opencode_binary(Some(&plain.to_string_lossy())),
        Some(plain.clone())
    );

    // A non-executable earlier PATH candidate must not shadow the real CLI.
    let first = root.path().join("first");
    let second = root.path().join("second");
    let shadowed = first.join("opencode");
    let real = second.join("opencode");
    write_executable(&shadowed, false);
    write_executable(&real, true);
    let mut env = HashMap::new();
    env.insert(
        "PATH".to_string(),
        format!("{}:{}", first.to_string_lossy(), second.to_string_lossy()),
    );
    let context = DiscoveryContext {
        env,
        home: root.path().to_path_buf(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Unix,
    };
    assert_eq!(context.find_opencode_binary(None), Some(real));
}

#[test]
fn known_install_dirs_match_the_platform_contract() {
    let root = tempfile::tempdir().expect("root");
    let home = root.path().join("home");
    let mut env = HashMap::new();
    env.insert(
        "PNPM_HOME".to_string(),
        root.path().join("pnpm").to_string_lossy().into_owned(),
    );
    env.insert(
        "NVM_BIN".to_string(),
        root.path().join("nvm").to_string_lossy().into_owned(),
    );
    env.insert(
        "VOLTA_HOME".to_string(),
        root.path().join("volta").to_string_lossy().into_owned(),
    );
    let unix = DiscoveryContext {
        env: env.clone(),
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Unix,
    };
    assert_eq!(
        unix.known_install_dirs(),
        vec![
            PathBuf::from("/usr/local/bin"),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/opt/homebrew/bin"),
            home.join(".local/bin"),
            home.join(".bun/bin"),
            home.join(".opencode/bin"),
            root.path().join("pnpm"),
            root.path().join("nvm"),
            root.path().join("volta/bin"),
            home.join(".cache/opencode/bin"),
        ]
    );

    let appdata = root.path().join("AppData/Roaming");
    let local = root.path().join("AppData/Local");
    let mut windows_env = env;
    windows_env.insert(
        "APPDATA".to_string(),
        appdata.to_string_lossy().into_owned(),
    );
    windows_env.insert(
        "LOCALAPPDATA".to_string(),
        local.to_string_lossy().into_owned(),
    );
    let windows = DiscoveryContext {
        env: windows_env,
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Windows,
    };
    assert_eq!(
        windows.known_install_dirs(),
        vec![
            appdata.join("npm/node_modules/@opencode/cli/bin"),
            appdata.join("npm"),
            local.join("pnpm"),
            local.join("Programs/opencode"),
            root.path().join("pnpm"),
            root.path().join("nvm"),
            root.path().join("volta/bin"),
            home.join(".cache/opencode/bin"),
        ]
    );
}

#[test]
fn windows_discovery_uses_exe_names_and_appdata_locations() {
    let root = tempfile::tempdir().expect("root");
    let appdata = root.path().join("AppData/Roaming");
    let local = root.path().join("AppData/Local");
    let home = root.path().join("home");
    let mut env = HashMap::new();
    env.insert(
        "APPDATA".to_string(),
        appdata.to_string_lossy().into_owned(),
    );
    env.insert(
        "LOCALAPPDATA".to_string(),
        local.to_string_lossy().into_owned(),
    );
    let context = DiscoveryContext {
        env: env.clone(),
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Windows,
    };

    // The npm shim directory comes first; Windows accepts a regular file
    // without an executable bit.
    let npm_bin = appdata.join("npm/node_modules/@opencode/cli/bin/opencode.exe");
    let npm_dir = appdata.join("npm/opencode2.exe");
    let local_program = local.join("Programs/opencode/opencode2.exe");
    write_executable(&local_program, false);
    write_executable(&npm_dir, false);
    assert_eq!(context.find_opencode_binary(None), Some(npm_dir.clone()));
    write_executable(&npm_bin, false);
    assert_eq!(context.find_opencode_binary(None), Some(npm_bin.clone()));

    // PATH precedes every well-known directory and uses .exe names only.
    let path_dir = root.path().join("path-bin");
    let path_exe = path_dir.join("opencode.exe");
    write_executable(&path_exe, false);
    let mut with_path = env.clone();
    with_path.insert("PATH".to_string(), path_dir.to_string_lossy().into_owned());
    let context = DiscoveryContext {
        env: with_path,
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Windows,
    };
    assert_eq!(context.find_opencode_binary(None), Some(path_exe.clone()));

    // The same .exe file is invisible to the Unix candidate names.
    let unix = DiscoveryContext {
        env: env.clone(),
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::Unix,
    };
    // On a host that already has an `opencode` in a system directory the Unix
    // lookup may legitimately find that one; it must never pick the `.exe`.
    assert_ne!(unix.find_opencode_binary(None), Some(path_exe));
}

#[test]
fn service_descriptor_paths_and_reading_follow_the_oracle() {
    let root = tempfile::tempdir().expect("root");
    let home = root.path().join("home");
    let mut env = HashMap::new();
    let state = root.path().join("state");
    let config = root.path().join("config");
    env.insert(
        "XDG_STATE_HOME".to_string(),
        state.to_string_lossy().into_owned(),
    );
    env.insert(
        "XDG_CONFIG_HOME".to_string(),
        config.to_string_lossy().into_owned(),
    );
    let context = DiscoveryContext {
        env,
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::current(),
    };
    assert_eq!(
        context.service_descriptor_paths(),
        vec![
            state.join("opencode/service.json"),
            config.join("opencode/service.json"),
        ]
    );

    let default_context = DiscoveryContext {
        env: HashMap::new(),
        home: home.clone(),
        cwd: root.path().to_path_buf(),
        platform: Platform::current(),
    };
    assert_eq!(
        default_context.service_descriptor_paths(),
        vec![
            home.join(".local/state/opencode/service.json"),
            home.join(".config/opencode/service.json"),
        ]
    );

    let full = json!({
        "url": "http://127.0.0.1:20124",
        "password": "pw",
        "pid": 4242,
        "version": "2.3.2",
        "id": "svc_1",
    });
    write_service_json(&state, &full);
    assert_eq!(
        context.read_service_descriptor(),
        Some(ServiceDescriptor {
            url: "http://127.0.0.1:20124".to_string(),
            password: Some("pw".to_string()),
            pid: Some(4242),
            version: Some("2.3.2".to_string()),
            id: Some("svc_1".to_string()),
        })
    );

    // A descriptor without a url is skipped and the config home is consulted.
    write_service_json(&state, &json!({ "pid": 7 }));
    write_service_json(&config, &json!({ "url": "http://127.0.0.1:20125" }));
    assert_eq!(
        context.read_service_descriptor(),
        Some(ServiceDescriptor {
            url: "http://127.0.0.1:20125".to_string(),
            password: None,
            pid: None,
            version: None,
            id: None,
        })
    );

    // Malformed JSON is ignored as well.
    std::fs::write(state.join("opencode/service.json"), "{not json").expect("write malformed");
    assert_eq!(
        context
            .read_service_descriptor()
            .map(|descriptor| descriptor.url),
        Some("http://127.0.0.1:20125".to_string())
    );
    std::fs::write(state.join("opencode/service.json"), "[]").expect("write array");
    assert_eq!(
        context
            .read_service_descriptor()
            .map(|descriptor| descriptor.url),
        Some("http://127.0.0.1:20125".to_string())
    );
    std::fs::remove_file(config.join("opencode/service.json")).expect("remove config descriptor");
    assert_eq!(context.read_service_descriptor(), None);
    assert_eq!(default_context.read_service_descriptor(), None);
}

#[test]
fn is_process_alive_handles_missing_current_and_exited_pids() {
    assert!(!is_process_alive(None));
    assert!(is_process_alive(Some(std::process::id())));
    let mut child = std::process::Command::new(if cfg!(windows) { "cmd" } else { "sh" })
        .args(if cfg!(windows) {
            ["/C", "exit 0"]
        } else {
            ["-c", "exit 0"]
        })
        .spawn()
        .expect("spawn short-lived process");
    let pid = child.id();
    let _ = child.wait();
    assert!(!is_process_alive(Some(pid)));
}

// -------------------------------------------------------------- redaction / logs

#[test]
fn redact_upstream_secret_masks_the_marker_and_basic_credential_only() {
    assert_eq!(
        redact_upstream_secret("server password super-secret", None),
        "server password [redacted]"
    );
    assert_eq!(
        redact_upstream_secret("Server Password  hunter2\n", None),
        "Server Password  [redacted]\n"
    );
    assert_eq!(
        redact_upstream_secret("Authorization: Basic b3BlbmNvZGU6aHVudGVyMg==", None),
        "Authorization: Basic [redacted]"
    );
    assert_eq!(
        redact_upstream_secret("server listening on http://127.0.0.1:20124", None),
        "server listening on http://127.0.0.1:20124"
    );
    assert_eq!(
        redact_upstream_secret("authorization: Bearer abc.def", None),
        "authorization: Bearer abc.def"
    );
    assert_eq!(
        redact_upstream_secret("warn: slow provider", None),
        "warn: slow provider"
    );
    assert_eq!(
        redact_upstream_secret("token hunter2 remains", Some("hunter2")),
        "token [redacted] remains"
    );
}

#[test]
fn output_tail_and_stderr_tail_are_bounded() {
    let mut tail = OutputTail::new(64);
    for index in 0..10_000 {
        tail.push(&format!("chunk {index} "));
    }
    assert_eq!(tail.len(), 64);
    assert!(tail.text().ends_with(' '));

    let mut stderr = StderrTail::new(4);
    for index in 0..10 {
        stderr.push(&format!("line {index}\n"));
    }
    assert_eq!(stderr.lines(), vec!["line 6", "line 7", "line 8", "line 9"]);
}

#[test]
fn stderr_tail_clamps_partial_lines_and_keeps_burst_lines() {
    const PARTIAL_CAP: usize = 8 * 1024;
    let mut stderr = StderrTail::new(3);
    stderr.push(&"x".repeat(1024 * 1024));
    stderr.push("tail-marker\n");
    assert_eq!(stderr.lines().len(), 1);
    let line = &stderr.lines()[0];
    assert!(line.len() <= PARTIAL_CAP);
    assert!(line.ends_with("tail-marker"));

    for _ in 0..500 {
        stderr.push(&"y".repeat(1024));
    }
    stderr.push("\n");
    assert_eq!(stderr.lines().len(), 2);
    assert!(stderr.lines()[1].len() <= PARTIAL_CAP);

    for index in 0..10 {
        stderr.push(&format!("line {index}\n"));
    }
    assert_eq!(stderr.lines(), vec!["line 7", "line 8", "line 9"]);

    let mut burst = StderrTail::new(50);
    let text = (0..100)
        .map(|index| format!("burst line {index}"))
        .collect::<Vec<_>>()
        .join("\n");
    burst.push(&format!("{text}\n{}", "z".repeat(1024 * 1024)));
    assert!(burst.lines().len() > 10);
    assert!(burst.lines().iter().any(|line| line == "burst line 99"));
    assert!(burst.lines().iter().all(|line| line.len() <= PARTIAL_CAP));

    let mut blanks = StderrTail::new(50);
    blanks.push(&format!("real line\n{}", "\n".repeat(51)));
    assert!(blanks.lines().iter().any(|line| line == "real line"));
    assert!(blanks.lines().iter().all(|line| !line.is_empty()));
}

#[tokio::test]
async fn log_file_redacts_the_password_marker_and_split_credential() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        stderr_chunks: vec!["server pass".to_string(), "word super-secret\n".to_string()],
        chunk_delay_ms: 50,
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;

    let written = read_log(&fixture);
    assert!(
        written.contains("server password [redacted]"),
        "log: {written}"
    );
    assert!(!written.contains("super-secret"));
    assert!(written.contains("server listening on http://127.0.0.1:"));
    let logs = log_lines(&fixture).join("\n");
    assert!(!logs.contains("super-secret"));
}

#[tokio::test]
async fn stderr_tail_redacts_a_split_marker_on_read_and_in_errors() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        ready_mode: ReadyMode::NeverReady,
        stderr_chunks: vec!["server pass".to_string(), "word super-secret\n".to_string()],
        chunk_delay_ms: 50,
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_start_timeout_ms = 1_000,
        no_discovery(),
    );
    let error = expect_resolve_error(fixture.process.resolve().await);
    assert_eq!(error.code, "upstream_unavailable");
    assert!(error.message.contains("server password [redacted]"));
    assert!(!error.message.contains("super-secret"));
    let status = fixture.process.status();
    assert_eq!(status.stderr_tail, vec!["server password [redacted]"]);
    let serialized = serde_json::to_string(&status).expect("serialize status");
    assert!(!serialized.contains("super-secret"));
    assert!(!log_lines(&fixture).join("\n").contains("super-secret"));
    assert!(status
        .last_error
        .as_deref()
        .is_some_and(|message| !message.contains("super-secret")));
}

#[tokio::test]
async fn known_password_redacts_alternate_shapes_in_logs_tail_status_and_errors() {
    if !require_posix_fake() {
        return;
    }
    let password = "alternate-password-shape";
    let fake = FakeCli::with_config(FakeCliConfig {
        password: password.to_string(),
        post_ready_stdout: vec![format!(
            "auth_url=http://user:{password}@host/path?token={password}\n"
        )],
        post_ready_stderr: vec![format!("config dump token={password}\n")],
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    wait_until(
        || {
            fixture
                .process
                .status()
                .stderr_tail
                .iter()
                .any(|line| line.contains("token=[redacted]"))
        },
        Duration::from_secs(3),
        "post-ready stderr redaction",
    )
    .await;
    let status = fixture.process.status();
    assert!(
        status
            .stderr_tail
            .iter()
            .any(|line| line == "config dump token=[redacted]"),
        "stderr tail: {:?}",
        status.stderr_tail
    );
    assert!(!status
        .stderr_tail
        .iter()
        .any(|line| line.contains(password)));

    fixture
        .process
        .mark_stale(&format!("credential {password} rejected"), None);
    let status = fixture.process.status();
    assert_eq!(
        status.last_error.as_deref(),
        Some("credential [redacted] rejected")
    );
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;

    let written = read_log(&fixture);
    assert!(
        written.contains("token=[redacted]"),
        "log file missing redaction: {written}"
    );
    assert!(
        written.contains("auth_url="),
        "log file missing stdout line: {written}"
    );
    assert!(!written.contains(password), "log file leaked password");
    let serialized = serde_json::to_string(&status).expect("serialize status");
    assert!(!serialized.contains(password));
    assert!(!log_lines(&fixture).join("\n").contains(password));
}

#[tokio::test]
async fn log_file_truncates_oversized_lines_and_drops_continuations() {
    if !require_posix_fake() {
        return;
    }
    let oversized = "x".repeat(300_000);
    let continuation = "Y".repeat(500_000);
    let fake = FakeCli::with_config(FakeCliConfig {
        post_ready_stdout: vec![
            oversized,
            continuation.clone(),
            "\nafter-truncation\n".to_string(),
        ],
        chunk_delay_ms: 80,
        ..Default::default()
    });
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    wait_until(
        || read_log(&fixture).contains("after-truncation"),
        Duration::from_secs(3),
        "log file receiving post-ready output",
    )
    .await;
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;

    let written = read_log(&fixture);
    assert!(written.contains("server password [redacted]"));
    assert!(
        written.contains("truncated]"),
        "missing notice: {written:.200}"
    );
    assert!(written.contains("after-truncation"));
    assert!(written.contains(&"x".repeat(1_000)));
    assert!(!written.contains(&"Y".repeat(1_000)));
}

#[tokio::test]
async fn log_file_rotates_once_it_crosses_the_cap() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        post_ready_stdout: vec![
            "old-line\n".to_string(),
            "new-line\n".to_string(),
            "after\n".to_string(),
        ],
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_log_max_bytes = 80,
        no_discovery(),
    );
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    wait_until(
        || read_log(&fixture).contains("after"),
        Duration::from_secs(2),
        "rotated log content",
    )
    .await;
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;

    let written = read_log(&fixture);
    assert!(written.contains("new-line"), "log: {written}");
    assert!(written.contains("after"), "log: {written}");
    assert!(!written.contains("old-line"), "log: {written}");
}

#[tokio::test]
async fn log_file_cap_zero_keeps_appending() {
    if !require_posix_fake() {
        return;
    }
    let mut lines = String::new();
    for index in 0..40 {
        lines.push_str(&format!("{index:04}-{}\n", "x".repeat(60)));
    }
    let fake = FakeCli::with_config(FakeCliConfig {
        post_ready_stdout: vec![lines],
        ..Default::default()
    });
    let fixture = fixture(
        Some(&fake),
        |config| config.upstream_log_max_bytes = 0,
        no_discovery(),
    );
    let endpoint = fixture.process.resolve().await.expect("spawn");
    let pid = endpoint.pid.expect("pid");
    wait_until(
        || read_log(&fixture).contains("0039-"),
        Duration::from_secs(2),
        "unbounded log content",
    )
    .await;
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;
    let written = read_log(&fixture);
    assert!(written.contains("0000-"));
    assert!(written.contains("0039-"));
    assert!(written.len() > 2_000);
}

#[tokio::test]
async fn log_destination_failure_warns_once_and_keeps_serving() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let data_dir = tempfile::tempdir().expect("data dir");
    let logs_dir = data_dir.path().join("logs");
    let port = base_config(data_dir.path()).upstream_port;
    std::fs::create_dir_all(logs_dir.join(format!("opencode-{port}.log")))
        .expect("create directory at log path");
    let fixture = fixture_in(data_dir, Some(&fake), |_| {}, no_discovery());
    let endpoint = fixture
        .process
        .resolve()
        .await
        .expect("spawn survives log failure");
    let pid = endpoint.pid.expect("pid");
    assert!(fixture.process.status().ready);
    let lines = log_lines(&fixture);
    let warnings = lines
        .iter()
        .filter(|line| line.contains("could not write the OpenCode server log file"))
        .count();
    assert_eq!(warnings, 1, "logs: {lines:?}");

    // Later child output must neither panic nor disable the stderr tail.
    tokio::time::sleep(Duration::from_millis(100)).await;
    fixture.process.stop().await;
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "child exit",
    )
    .await;
    assert!(!fixture.process.status().ready);
}

// -------------------------------------------------------------------- trait

#[tokio::test]
async fn upstream_control_trait_delegates_lifecycle_methods() {
    if !require_posix_fake() {
        return;
    }
    let fake = FakeCli::new();
    let fixture = fixture(Some(&fake), |_| {}, no_discovery());
    let control: Arc<dyn UpstreamControl> = Arc::new(fixture.process.clone());
    let endpoint = control.resolve().await.expect("trait resolve");
    let pid = endpoint.pid.expect("pid");
    assert!(control.status().ready);
    control.mark_stale("trait stale", Some(endpoint.generation));
    assert!(!control.status().ready);
    assert_eq!(control.status().last_error.as_deref(), Some("trait stale"));
    wait_until(
        || !is_process_alive(Some(pid)),
        Duration::from_secs(2),
        "trait stale child killed",
    )
    .await;
    let status: UpstreamStatus = control.status();
    assert_eq!(status.pid, None);
}

/// Generated CA + server-key fixture for the loopback HTTPS probe-trust test.
///
/// Certificates are minted at test time with a 30-day validity so the fixture
/// never expires and stays within Apple's platform validity limit.
struct TlsFixture {
    _dir: TempDir,
    ca: PathBuf,
    server_cert: PathBuf,
    server_key: PathBuf,
}

fn openssl_available() -> bool {
    std::process::Command::new("openssl")
        .arg("version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn run_openssl(args: &[&str]) -> bool {
    std::process::Command::new("openssl")
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn create_tls_fixture() -> Option<TlsFixture> {
    if !openssl_available() {
        eprintln!("skipping TLS fixture: openssl CLI unavailable");
        return None;
    }
    let dir = tempfile::tempdir().ok()?;
    let ca = dir.path().join("ca.pem");
    let ca_key = dir.path().join("ca-key.pem");
    let csr = dir.path().join("server.csr");
    let server_cert = dir.path().join("server.pem");
    let server_key = dir.path().join("server-key.pem");
    let ext = dir.path().join("server.ext");
    std::fs::write(
        &ext,
        "subjectAltName=IP:127.0.0.1,DNS:localhost\n\
         basicConstraints=CA:FALSE\n\
         keyUsage=critical,digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth\n\
         subjectKeyIdentifier=hash\n\
         authorityKeyIdentifier=keyid,issuer\n",
    )
    .ok()?;
    let ca_ok = run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        &ca_key.to_string_lossy(),
        "-out",
        &ca.to_string_lossy(),
        "-days",
        "30",
        "-subj",
        "/CN=OpenCode Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "subjectKeyIdentifier=hash",
    ]);
    let csr_ok = ca_ok
        && run_openssl(&[
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            &server_key.to_string_lossy(),
            "-out",
            &csr.to_string_lossy(),
            "-subj",
            "/CN=localhost",
        ]);
    let sign_ok = csr_ok
        && run_openssl(&[
            "x509",
            "-req",
            "-in",
            &csr.to_string_lossy(),
            "-CA",
            &ca.to_string_lossy(),
            "-CAkey",
            &ca_key.to_string_lossy(),
            "-CAcreateserial",
            "-out",
            &server_cert.to_string_lossy(),
            "-days",
            "30",
            "-sha256",
            "-extfile",
            &ext.to_string_lossy(),
        ]);
    if !sign_ok {
        eprintln!("skipping TLS fixture: openssl certificate generation failed");
        return None;
    }
    Some(TlsFixture {
        _dir: dir,
        ca,
        server_cert,
        server_key,
    })
}
