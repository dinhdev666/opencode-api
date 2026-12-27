//! Node-oracle and Rust-gateway child-process helpers for parity tests.
//!
//! Both wrappers apply the same fixed parity environment against a
//! [`FakeUpstream`], allocate a fresh loopback port, wait for `GET /health` and
//! kill/reap the child process tree on drop. Nothing here skips silently: a
//! missing Node toolchain, missing dependencies or an early exit is a test
//! failure with the captured logs attached.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tempfile::TempDir;
use tokio::process::{Child, Command};

use crate::support::fake_upstream::FakeUpstream;

/// API key installed by the parity environment.
pub const PARITY_API_KEY: &str = "sk-parity-test-key";
/// Fixed instance id installed by the parity environment.
pub const PARITY_INSTANCE_ID: &str = "parity-test";
/// Fixed request id the differential scenario runner sends when a caller does
/// not supply one, so echoed ids are comparable between implementations.
pub const PARITY_REQUEST_ID: &str = "parity-request-0001";

/// Attach the parity bearer key and the fixed `x-request-id` header to a
/// gateway request.
pub fn parity_request(builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    builder
        .bearer_auth(PARITY_API_KEY)
        .header("x-request-id", PARITY_REQUEST_ID)
}

/// Which implementation a [`ChildGuard`] is supervising.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GatewayKind {
    /// The untouched TypeScript/Node oracle (`pnpm exec tsx src/index.ts`).
    Node,
    /// The Rust binary (`target/.../opencode-api`).
    Rust,
}

impl GatewayKind {
    /// Human-readable label used in harness diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Node => "Node oracle",
            Self::Rust => "Rust gateway",
        }
    }

    fn failure_hint(self) -> &'static str {
        match self {
            Self::Node => {
                "The parity harness never skips the oracle: install Node.js >= 22.12 and pnpm, \
                 run `pnpm install` in the repository root and keep the Node implementation \
                 working until the migration switchover."
            }
            Self::Rust => {
                "The Rust gateway binary must boot with the parity environment and listen on \
                 the allocated HOST/PORT; it is first exercised once the server tasks land."
            }
        }
    }
}

/// Environment overrides merged on top of the fixed parity environment.
#[derive(Clone, Debug, Default)]
pub struct EnvOverrides {
    entries: Vec<(String, String)>,
}

impl EnvOverrides {
    /// Empty overrides.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add one override. Later entries for the same key win.
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.entries.push((key.into(), value.into()));
        self
    }

    /// Add one override in place.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.push((key.into(), value.into()));
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for EnvOverrides {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let mut overrides = Self::default();
        for (key, value) in iter {
            overrides.insert(key, value);
        }
        overrides
    }
}

impl<K: Into<String>, V: Into<String>, const N: usize> From<[(K, V); N]> for EnvOverrides {
    fn from(entries: [(K, V); N]) -> Self {
        entries.into_iter().collect()
    }
}

impl<K: Into<String>, V: Into<String>> From<Vec<(K, V)>> for EnvOverrides {
    fn from(entries: Vec<(K, V)>) -> Self {
        entries.into_iter().collect()
    }
}

impl From<()> for EnvOverrides {
    fn from((): ()) -> Self {
        Self::default()
    }
}

impl From<&[(&str, &str)]> for EnvOverrides {
    fn from(entries: &[(&str, &str)]) -> Self {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }
}

/// A running gateway child process. Dropping the guard kills the process group
/// and reaps the child.
pub struct ChildGuard {
    kind: GatewayKind,
    port: u16,
    base_url: String,
    api_key: String,
    _root: TempDir,
    data_dir: PathBuf,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
    child: Option<Child>,
    pid: Option<u32>,
}

impl ChildGuard {
    /// Which implementation is running.
    pub fn kind(&self) -> GatewayKind {
        self.kind
    }

    /// Base URL, for example `http://127.0.0.1:41234`.
    pub fn url(&self) -> &str {
        &self.base_url
    }

    /// Allocated loopback port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// API key accepted by the gateway under the parity environment.
    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Isolated `OPENCODE_DATA_DIR` handed to the gateway.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// File receiving the child's stdout.
    pub fn stdout_path(&self) -> &Path {
        &self.stdout_path
    }

    /// File receiving the child's stderr.
    pub fn stderr_path(&self) -> &Path {
        &self.stderr_path
    }

    /// OS process id of the spawned gateway, while known.
    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// `GET /health` URL.
    pub fn health_url(&self) -> String {
        format!("{}/health", self.base_url)
    }

    /// Captured stdout tail.
    pub fn stdout(&self) -> String {
        read_tail(&self.stdout_path)
    }

    /// Captured stderr tail.
    pub fn stderr(&self) -> String {
        read_tail(&self.stderr_path)
    }

    /// Captured stdout and stderr, labelled.
    pub fn logs(&self) -> String {
        format_logs(&self.stdout_path, &self.stderr_path)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            kill_process_group(pid);
        }
        let _ = child.start_kill();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match child.try_wait() {
                Ok(Some(_)) => break,
                Ok(None) => {
                    if std::time::Instant::now() >= deadline {
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            handle.spawn(async move {
                                let _ = child.wait().await;
                            });
                        }
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    }
}

/// Starts the untouched Node oracle (`pnpm exec tsx src/index.ts`) against a
/// fake upstream and waits for `/health`.
pub struct NodeGateway;

impl NodeGateway {
    /// Spawn the Node oracle with the fixed parity environment plus `env`, wait
    /// for `/health` and return the guard. Panics with captured logs when the
    /// toolchain, dependencies or process itself are unavailable.
    pub async fn start(upstream: &FakeUpstream, env: impl Into<EnvOverrides>) -> ChildGuard {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let entry = manifest_dir.join("src").join("index.ts");
        assert!(
            entry.is_file(),
            "Node oracle entry point is missing at {}. The parity harness never skips the oracle.",
            entry.display()
        );
        let node_modules = manifest_dir.join("node_modules");
        assert!(
            node_modules.exists(),
            "Node oracle dependencies are missing at {}. Run `pnpm install` in the worktree; \
             the parity harness never skips the oracle.",
            node_modules.display()
        );

        let mut command = Command::new(pnpm_program());
        command.current_dir(manifest_dir);
        command.args(["exec", "tsx", "src/index.ts"]);
        launch(GatewayKind::Node, command, upstream, env.into()).await
    }
}

/// Starts the Rust gateway binary against a fake upstream and waits for
/// `/health`. First exercised once the server tasks land; the scaffold compiles
/// and fails clearly if the binary exits before becoming healthy.
pub struct RustGateway;

impl RustGateway {
    /// Spawn the Rust binary with the fixed parity environment plus `env`, wait
    /// for `/health` and return the guard.
    pub async fn start(upstream: &FakeUpstream, env: impl Into<EnvOverrides>) -> ChildGuard {
        let mut command = Command::new(env!("CARGO_BIN_EXE_opencode-api"));
        command.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")));
        launch(GatewayKind::Rust, command, upstream, env.into()).await
    }
}

#[cfg(windows)]
fn pnpm_program() -> &'static str {
    "pnpm.cmd"
}

#[cfg(not(windows))]
fn pnpm_program() -> &'static str {
    "pnpm"
}

fn allocate_loopback_port() -> u16 {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
        .expect("bind a loopback ephemeral port for the gateway");
    let port = listener
        .local_addr()
        .expect("read the allocated gateway port")
        .port();
    drop(listener);
    port
}

async fn launch(
    kind: GatewayKind,
    mut command: Command,
    upstream: &FakeUpstream,
    env: EnvOverrides,
) -> ChildGuard {
    let root = tempfile::tempdir().expect("create gateway temp directory");
    let data_dir = root.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("create gateway data directory");
    let stdout_path = root.path().join("stdout.log");
    let stderr_path = root.path().join("stderr.log");
    let stdout_file = std::fs::File::create(&stdout_path).expect("create gateway stdout log");
    let stderr_file = std::fs::File::create(&stderr_path).expect("create gateway stderr log");
    let port = allocate_loopback_port();
    let base_url = format!("http://127.0.0.1:{port}");
    let data_dir_string = data_dir.to_string_lossy().into_owned();

    // The parent environment must not leak into the parity configuration.
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("OPENCODE_") {
            command.env_remove(key);
        }
    }

    let parity_env = [
        ("OPENCODE_SERVER_URL", upstream.url().to_owned()),
        ("OPENCODE_SERVER_PASSWORD", upstream.password().to_owned()),
        ("OPENCODE_AUTOSTART", "false".to_owned()),
        ("OPENCODE_API_KEY", PARITY_API_KEY.to_owned()),
        ("OPENCODE_DATA_DIR", data_dir_string.clone()),
        ("OPENCODE_INSTANCE_ID", PARITY_INSTANCE_ID.to_owned()),
        ("HOST", "127.0.0.1".to_owned()),
        ("PORT", port.to_string()),
    ];
    for (key, value) in parity_env {
        command.env(key, value);
    }
    if kind == GatewayKind::Node {
        command.env("OPENCODE_LOG_LEVEL", "silent");
    }
    for (key, value) in &env.entries {
        command.env(key, value);
    }
    // These bind the child to this harness instance. Caller overrides cannot
    // relocate them without breaking `ChildGuard::url()`/`data_dir()`.
    command.env("HOST", "127.0.0.1");
    command.env("PORT", port.to_string());
    command.env("OPENCODE_SERVER_URL", upstream.url());
    command.env("OPENCODE_SERVER_PASSWORD", upstream.password());
    command.env("OPENCODE_AUTOSTART", "false");
    command.env("OPENCODE_DATA_DIR", &data_dir_string);
    command.env("OPENCODE_API_KEY", PARITY_API_KEY);

    command.stdin(Stdio::null());
    command.stdout(Stdio::from(stdout_file));
    command.stderr(Stdio::from(stderr_file));
    command.kill_on_drop(true);
    #[cfg(unix)]
    {
        command.process_group(0);
    }

    let child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            let hint = kind.failure_hint();
            let logs = format_logs(&stdout_path, &stderr_path);
            drop(root);
            panic!("failed to spawn {}: {error}\n{hint}\n{logs}", kind.as_str());
        }
    };
    let pid = child.id();
    let guard = ChildGuard {
        kind,
        port,
        base_url,
        api_key: PARITY_API_KEY.to_owned(),
        _root: root,
        data_dir,
        stdout_path,
        stderr_path,
        child: Some(child),
        pid,
    };
    wait_until_healthy(guard).await
}

async fn wait_until_healthy(mut guard: ChildGuard) -> ChildGuard {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(500))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build gateway health probe client");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    loop {
        let poll_result = match guard.child.as_mut() {
            Some(child) => child.try_wait(),
            None => Ok(None),
        };
        match poll_result {
            Ok(None) => {}
            Ok(Some(status)) => {
                guard.child = None;
                let message = format!(
                    "{} exited before GET /health answered ({status}).\n{}\n{}",
                    guard.kind.as_str(),
                    guard.kind.failure_hint(),
                    guard.logs()
                );
                drop(guard);
                panic!("{message}");
            }
            Err(error) => {
                let message = format!(
                    "failed to poll the {} child process: {error}\n{}\n{}",
                    guard.kind.as_str(),
                    guard.kind.failure_hint(),
                    guard.logs()
                );
                drop(guard);
                panic!("{message}");
            }
        }

        if let Ok(response) = client.get(guard.health_url()).send().await {
            if response.status().is_success() {
                return guard;
            }
        }

        if tokio::time::Instant::now() >= deadline {
            let message = format!(
                "{} did not answer GET /health within 30s at {}.\n{}\n{}",
                guard.kind.as_str(),
                guard.health_url(),
                guard.kind.failure_hint(),
                guard.logs()
            );
            drop(guard);
            panic!("{message}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn read_tail(path: &Path) -> String {
    let bytes = std::fs::read(path).unwrap_or_default();
    let start = bytes.len().saturating_sub(16 * 1024);
    String::from_utf8_lossy(&bytes[start..]).trim().to_owned()
}

fn format_logs(stdout_path: &Path, stderr_path: &Path) -> String {
    let stdout = read_tail(stdout_path);
    let stderr = read_tail(stderr_path);
    let mut output = String::new();
    if !stdout.is_empty() {
        output.push_str("--- stdout ---\n");
        output.push_str(&stdout);
        output.push('\n');
    }
    if !stderr.is_empty() {
        output.push_str("--- stderr ---\n");
        output.push_str(&stderr);
        output.push('\n');
    }
    if output.is_empty() {
        output.push_str("(no stdout or stderr captured)");
    }
    output
}

#[cfg(unix)]
fn kill_process_group(pid: u32) {
    unsafe extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
    }
    const SIGKILL: i32 = 9;
    // SAFETY: the child was spawned with `process_group(0)`, so its process
    // group id equals its pid. Signalling the negative pid kills the whole
    // gateway process tree; an already-dead group simply returns an error that
    // teardown ignores.
    unsafe {
        kill(-(pid as i32), SIGKILL);
    }
}
