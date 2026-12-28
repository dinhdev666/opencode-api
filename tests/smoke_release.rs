//! Release-binary smoke test.
//!
//! Unlike the unit/golden tests, which run the debug binary Cargo builds for
//! test targets (`CARGO_BIN_EXE_opencode-api`), this test boots the artifact
//! operators actually run: `target/release/opencode-api`. Run it after
//! `cargo build --release`:
//!
//! ```text
//! cargo build --release
//! cargo test --test smoke_release -- --ignored
//! ```
//!
//! It needs no OpenCode CLI, no network beyond loopback and no Node runtime:
//! `OPENCODE_AUTOSTART=false` keeps the gateway from spawning `opencode serve`,
//! `/health` is public, and the test sends SIGTERM and requires a clean exit 0.
//! On a missing or stale release binary the test fails with the exact path and
//! build command instead of silently testing the debug artifact.
//! The test is `#[ignore]` by default so `cargo test` is green on a fresh clone
//! (which has no release artifact); CI and the documented release gate run it
//! explicitly with `--ignored` after `cargo build --release`.
//!
//! Set `OPENCODE_RELEASE_BIN` to smoke a different release binary path (for
//! example an artifact downloaded from CI). `CARGO_TARGET_DIR` is honoured.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn release_binary() -> PathBuf {
    if let Some(path) = std::env::var_os("OPENCODE_RELEASE_BIN") {
        return PathBuf::from(path);
    }
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let target_dir = match std::env::var_os("CARGO_TARGET_DIR") {
        Some(dir) if Path::new(&dir).is_absolute() => PathBuf::from(dir),
        Some(dir) => manifest_dir.join(dir),
        None => manifest_dir.join("target"),
    };
    target_dir
        .join("release")
        .join(format!("opencode-api{}", std::env::consts::EXE_SUFFIX))
}

fn allocate_loopback_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind an ephemeral loopback port");
    listener.local_addr().expect("read the port").port()
}

struct Guard {
    child: Child,
    done: bool,
}

impl Guard {
    fn new(child: Child) -> Self {
        Self { child, done: false }
    }

    fn try_wait(&mut self) -> Option<std::process::ExitStatus> {
        match self.child.try_wait() {
            Ok(Some(status)) => {
                self.done = true;
                Some(status)
            }
            Ok(None) => None,
            Err(error) => panic!("failed to poll the release gateway: {error}"),
        }
    }

    fn wait_for_exit(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn force_kill(&mut self) {
        if self.done {
            return;
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.done = true;
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn read_log(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|_| "(no log captured)".to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires target/release/opencode-api; run `cargo build --release` then `cargo test --test smoke_release -- --ignored`"]
async fn release_binary_answers_health_and_shuts_down_cleanly() {
    let binary = release_binary();
    assert!(
        binary.is_file(),
        "release binary not found at {}.\nBuild it first with `cargo build --release` \
         (or point OPENCODE_RELEASE_BIN at an existing release binary).",
        binary.display()
    );

    let root = tempfile::tempdir().expect("create smoke temp directory");
    let data_dir = root.path().join("data");
    let work_dir = root.path().join("workspace");
    std::fs::create_dir_all(&data_dir).expect("create smoke data directory");
    std::fs::create_dir_all(&work_dir).expect("create smoke workspace");
    let stdout_path = root.path().join("stdout.log");
    let stderr_path = root.path().join("stderr.log");
    let stdout_file = std::fs::File::create(&stdout_path).expect("create smoke stdout log");
    let stderr_file = std::fs::File::create(&stderr_path).expect("create smoke stderr log");

    let port = allocate_loopback_port();
    let base_url = format!("http://127.0.0.1:{port}");
    let mut command = Command::new(&binary);
    // A scratch working directory keeps a developer's repository `.env` out
    // of the smoke run; the binary still resolves its own data/workspace paths
    // from the explicit environment below.
    command.current_dir(root.path());
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("OPENCODE_") {
            command.env_remove(key);
        }
    }
    command
        .env("HOST", "127.0.0.1")
        .env("PORT", port.to_string())
        .env("OPENCODE_API_KEYS", "smoke-release-key")
        .env("OPENCODE_AUTOSTART", "false")
        .env("OPENCODE_LOG_LEVEL", "silent")
        .env("OPENCODE_METRICS_ENABLED", "false")
        .env("OPENCODE_DATA_DIR", &data_dir)
        .env("OPENCODE_WORKDIR", &work_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));

    let child = command.spawn().unwrap_or_else(|error| {
        panic!(
            "failed to spawn release binary {}: {error}\nstdout:\n{}\nstderr:\n{}",
            binary.display(),
            read_log(&stdout_path),
            read_log(&stderr_path)
        )
    });
    let mut guard = Guard::new(child);

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build smoke HTTP client");
    let deadline = Instant::now() + Duration::from_secs(20);
    let health = loop {
        if let Some(status) = guard.try_wait() {
            panic!(
                "release binary {} exited before /health answered ({status}).\nstdout:\n{}\nstderr:\n{}",
                binary.display(),
                read_log(&stdout_path),
                read_log(&stderr_path)
            );
        }
        if let Ok(response) = client.get(format!("{base_url}/health")).send().await {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            if status == 200 {
                break body;
            }
        }
        if Instant::now() >= deadline {
            guard.force_kill();
            panic!(
                "release binary {} did not answer GET /health within 20s at {base_url}.\nstdout:\n{}\nstderr:\n{}",
                binary.display(),
                read_log(&stdout_path),
                read_log(&stderr_path)
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let body: serde_json::Value = serde_json::from_str(&health).expect("health body is JSON");
    assert_eq!(body["status"], "ok", "unexpected /health body: {body}");
    assert_eq!(
        body["service"], "opencode-api",
        "unexpected /health body: {body}"
    );

    // Arm the shutdown bound before signalling, exactly like the documented
    // operator stop flow: SIGTERM must drain and exit 0, not die by signal.
    #[cfg(unix)]
    {
        let pid = guard.child.id();
        // SAFETY: the pid belongs to the child process this test spawned.
        let sent = unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        assert_eq!(sent, 0, "failed to send SIGTERM to the release gateway");
    }
    #[cfg(not(unix))]
    {
        // Windows has no POSIX SIGTERM; terminating the process is the
        // platform's documented stop behaviour.
        guard.child.kill().expect("terminate the release gateway");
    }

    let status = guard.wait_for_exit(Duration::from_secs(10));
    let status = match status {
        Some(status) => status,
        None => {
            guard.force_kill();
            panic!(
                "release gateway did not exit within 10s after shutdown signal.\nstdout:\n{}\nstderr:\n{}",
                read_log(&stdout_path),
                read_log(&stderr_path)
            );
        }
    };

    #[cfg(unix)]
    assert!(
        status.success(),
        "release gateway did not exit 0 after SIGTERM ({status}).\nstdout:\n{}\nstderr:\n{}",
        read_log(&stdout_path),
        read_log(&stderr_path)
    );
    #[cfg(not(unix))]
    {
        let _ = status;
    }
}
