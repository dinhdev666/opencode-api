//! Process-supervision differential scenarios.
//!
//! Each side runs a real gateway binary with `OPENCODE_AUTOSTART=true` against
//! its own scripted fake `opencode` CLI fixture, while a fake OpenCode HTTP
//! server listens on the internal port the CLI announces. The observable
//! results are the same normalized client responses, persisted data-directory
//! files (including the redacted upstream log), the fake CLI's recorded
//! invocations/signals and the gateway's graceful-shutdown exit code.

use std::cmp::Reverse;
use std::time::Duration;

use serde_json::{json, Value};

use super::dual_gateway::{EnvOverrides, GatewayKind, NodeGateway, RustGateway};
use super::fake_cli::{FakeCli, FakeCliConfig, DEFAULT_CLI_PASSWORD};
use super::fake_upstream::{FakeUpstream, UpstreamScript};
use super::parity::{
    build_replacements, capture_files, collect_differences, execute_request,
    normalize_upstream_requests, now_secs, replace_in_value, RequestSpec,
};

const FIXTURE_DIR: &str = "tests/fixtures/parity";

#[derive(Clone)]
pub struct ProcessScenario {
    pub name: &'static str,
    pub cli: FakeCliConfig,
    pub env: EnvOverrides,
    pub requests: Vec<RequestSpec>,
    pub settle_ms: u64,
    /// Resolve the fake CLI through PATH instead of setting OPENCODE_BIN.
    pub discover_via_path: bool,
}

fn allocate_port() -> u16 {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
        .expect("bind ephemeral port for fake internal upstream");
    listener.local_addr().expect("read port").port()
}

async fn run_side(
    scenario: &ProcessScenario,
    kind: GatewayKind,
    upstream: &FakeUpstream,
    port: u16,
) -> Value {
    upstream.clear_requests();
    let fake = FakeCli::with_config(scenario.cli.clone());
    let mut env = scenario.env.clone();
    if scenario.discover_via_path {
        let separator = if cfg!(windows) { ';' } else { ':' };
        let existing = std::env::var("PATH").unwrap_or_default();
        env.insert(
            "PATH",
            format!("{}{separator}{existing}", fake.dir().to_string_lossy()),
        );
    } else {
        env.insert("OPENCODE_BIN", fake.path().to_string_lossy().into_owned());
    }
    env.insert("OPENCODE_INTERNAL_PORT", port.to_string());
    env.insert("OPENCODE_START_TIMEOUT_MS", "10000");
    let mut guard = match kind {
        GatewayKind::Node => NodeGateway::start_process(env).await,
        GatewayKind::Rust => RustGateway::start_process(env).await,
    };

    for path in ["/api/model", "/api/provider", "/api/agent", "/api/event"] {
        let seen = upstream
            .wait_for_request_matching(
                |request| request.path == path && request.authorized,
                Duration::from_secs(10),
            )
            .await;
        assert!(
            seen.is_some(),
            "{}: gateway never completed boot request {path}; recorded: {}",
            kind.as_str(),
            upstream.request_summary()
        );
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    // Compare requests triggered by the scenario, not the scheduling-dependent
    // interleaving of concurrent boot catalogue reads and the event stream.
    upstream.clear_requests();

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build process scenario client");
    let mut responses = Vec::new();
    for spec in &scenario.requests {
        let mut response = execute_request(&client, &guard, upstream, spec).await;
        let mut extra = vec![
            (
                fake.path().to_string_lossy().into_owned(),
                "<FAKE_CLI>".to_owned(),
            ),
            (
                fake.dir().to_string_lossy().into_owned(),
                "<FAKE_CLI_DIR>".to_owned(),
            ),
        ];
        extra.sort_by_key(|pair| Reverse(pair.0.len()));
        replace_in_value(&mut response, &extra);
        normalize_internal_port(&mut response, port);
        responses.push(response);
    }
    if scenario.settle_ms > 0 {
        tokio::time::sleep(Duration::from_millis(scenario.settle_ms)).await;
    }

    let mut replacements = build_replacements(&guard, upstream);
    replacements.extend([
        (
            fake.path().to_string_lossy().into_owned(),
            "<FAKE_CLI>".to_owned(),
        ),
        (
            fake.dir().to_string_lossy().into_owned(),
            "<FAKE_CLI_DIR>".to_owned(),
        ),
    ]);
    replacements.sort_by_key(|pair| Reverse(pair.0.len()));
    let mut upstream_requests =
        normalize_upstream_requests(&upstream.requests(), &replacements, now_secs());
    for request in &mut upstream_requests {
        normalize_internal_port(request, port);
    }

    let exit_code = guard.terminate_and_wait(Duration::from_secs(8)).await;
    // Give the fake CLI time to handle TERM and the gateway time to flush logs.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let mut files = capture_files(guard.data_dir(), &replacements, now_secs());
    normalize_port_in_files(&mut files, port);

    let mut invocations = fake.invocations();
    for invocation in &mut invocations {
        *invocation = invocation.replace(&format!("--port {port}"), "--port <INTERNAL_PORT>");
    }
    let result = json!({
        "scenario": scenario.name,
        "responses": responses,
        "upstream_requests": upstream_requests,
        "files": files,
        "cli_invocations": invocations,
        "cli_pid_count": fake.pids().len(),
        "cli_signals": fake.signals(),
        "exit_code": exit_code,
    });
    drop(guard);
    result
}

async fn start_upstream(port: u16) -> FakeUpstream {
    FakeUpstream::start_on_port(
        UpstreamScript::default().with_password(DEFAULT_CLI_PASSWORD),
        port,
    )
    .await
}

fn normalize_internal_port(value: &mut Value, port: u16) {
    match value {
        Value::Object(map) => {
            for (key, item) in map.iter_mut() {
                if key == "port" && item.as_u64() == Some(u64::from(port)) {
                    *item = json!("<INTERNAL_PORT>");
                } else {
                    normalize_internal_port(item, port);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_internal_port(item, port);
            }
        }
        _ => {}
    }
}

fn normalize_port_in_files(value: &mut Value, port: u16) {
    let port_text = format!("opencode-{port}.log");
    if let Value::Object(map) = value {
        let old = std::mem::take(map);
        for (key, item) in old {
            let key = if key.contains(&port_text) {
                key.replace(&port_text, "opencode-<INTERNAL_PORT>.log")
            } else {
                key
            };
            map.insert(key, item);
        }
    }
}

fn fixture_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(FIXTURE_DIR)
        .join(format!("{name}.json"))
}

pub async fn run_process_scenario(scenario: ProcessScenario) {
    let update = std::env::var("UPDATE_GOLDENS").is_ok_and(|value| value == "1");
    let port = allocate_port();
    let upstream = start_upstream(port).await;
    if update {
        let node = run_side(&scenario, GatewayKind::Node, &upstream, port).await;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(FIXTURE_DIR);
        std::fs::create_dir_all(&dir).expect("create parity fixture directory");
        std::fs::write(
            fixture_path(scenario.name),
            serde_json::to_string_pretty(&node).expect("serialize process fixture"),
        )
        .expect("write process golden fixture");
        return;
    }
    let node = run_side(&scenario, GatewayKind::Node, &upstream, port).await;
    let rust = run_side(&scenario, GatewayKind::Rust, &upstream, port).await;
    if node != rust {
        let mut differences = Vec::new();
        collect_differences(&node, &rust, "$", &mut differences, 40);
        panic!(
            "process parity mismatch in scenario {} (Node oracle vs Rust gateway):\n{}",
            scenario.name,
            differences.join("\n")
        );
    }
}

pub async fn run_process_golden(scenario: ProcessScenario) {
    let path = fixture_path(scenario.name);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!(
            "missing process golden fixture {}: {error}. Run UPDATE_GOLDENS=1 cargo test --test parity_process.",
            path.display()
        )
    });
    let expected: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("invalid process fixture {}: {error}", path.display()));
    let port = allocate_port();
    let upstream = start_upstream(port).await;
    let rust = run_side(&scenario, GatewayKind::Rust, &upstream, port).await;
    if expected != rust {
        let mut differences = Vec::new();
        collect_differences(&expected, &rust, "$", &mut differences, 40);
        panic!(
            "process golden mismatch in scenario {} (fixture vs Rust gateway):\n{}",
            scenario.name,
            differences.join("\n")
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario definitions
// ---------------------------------------------------------------------------

pub fn process_autostart_lifecycle() -> ProcessScenario {
    ProcessScenario {
        name: "process_autostart_lifecycle",
        cli: FakeCliConfig::default(),
        env: EnvOverrides::new(),
        requests: vec![
            RequestSpec::get("/health"),
            RequestSpec::get("/healthz"),
            RequestSpec::get("/admin/status"),
            RequestSpec::get("/admin/config"),
            RequestSpec::post("/admin/models/refresh"),
        ],
        settle_ms: 150,
        discover_via_path: false,
    }
}

pub fn process_admin_restart() -> ProcessScenario {
    ProcessScenario {
        name: "process_admin_restart",
        cli: FakeCliConfig::default(),
        env: EnvOverrides::from([("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "0")]),
        requests: vec![
            RequestSpec::get("/admin/status"),
            RequestSpec::post("/admin/upstream/restart"),
            RequestSpec::get("/admin/status").delay_before(Duration::from_millis(400)),
            RequestSpec::get("/health"),
            RequestSpec::post("/admin/models/refresh"),
        ],
        settle_ms: 200,
        discover_via_path: false,
    }
}

pub fn process_log_rotation() -> ProcessScenario {
    ProcessScenario {
        name: "process_log_rotation",
        cli: FakeCliConfig {
            post_ready_stdout: vec![
                "first output line\n".to_owned(),
                "second output line that crosses the configured cap\n".to_owned(),
                "third output line repeats server password fake-cli-password\n".to_owned(),
            ],
            post_ready_stderr: vec![
                "stderr line carries Authorization: Basic c2VjcmV0\n".to_owned()
            ],
            ..Default::default()
        },
        env: EnvOverrides::from([("OPENCODE_UPSTREAM_LOG_MAX_BYTES", "140")]),
        requests: vec![
            RequestSpec::get("/health"),
            RequestSpec::get("/admin/status"),
            RequestSpec::post("/admin/models/refresh"),
        ],
        settle_ms: 300,
        discover_via_path: false,
    }
}

pub fn process_discovery_path() -> ProcessScenario {
    ProcessScenario {
        name: "process_discovery_path",
        cli: FakeCliConfig::default(),
        env: EnvOverrides::new(),
        requests: vec![
            RequestSpec::get("/health"),
            RequestSpec::get("/admin/status"),
            RequestSpec::post("/admin/models/refresh"),
        ],
        settle_ms: 150,
        discover_via_path: true,
    }
}

pub fn process_scenarios() -> Vec<ProcessScenario> {
    vec![
        process_autostart_lifecycle(),
        process_admin_restart(),
        process_log_rotation(),
        process_discovery_path(),
    ]
}
