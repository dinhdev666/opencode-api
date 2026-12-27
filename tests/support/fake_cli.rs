//! Executable fixture modelling the `opencode` CLI 2.x for process tests.
//!
//! The scaffold generates a small self-contained executable that answers
//! `--version`, prints the two readiness lines of `opencode serve`, optionally
//! records invocations and stays alive until terminated. Process-supervision
//! tests extend it with scripted restarts, failures and log output.
//!
//! Every invocation appends its arguments, its PID and any graceful TERM it
//! received to files inside the fixture's temporary directory, so tests can
//! observe the spawned process without touching the host's `opencode`.

use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio::process::Command;

/// Password printed by the fixture unless `FakeCliConfig::password` overrides it.
pub const DEFAULT_CLI_PASSWORD: &str = "fake-cli-password";

/// How the fixture behaves after parsing `serve --hostname --port`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReadyMode {
    /// Print the readiness lines and stay alive until terminated.
    #[default]
    Ready,
    /// Print configured stderr, then exit with code 1 before readiness.
    ExitBeforeReady,
    /// Print the readiness lines and configured output, then exit with code 1
    /// immediately (a deterministic crash right after becoming ready).
    ExitAfterReady,
    /// Print configured stderr, then stay alive without reporting readiness.
    NeverReady,
}

/// Scripted behaviour for one fake CLI executable.
#[derive(Debug, Clone)]
pub struct FakeCliConfig {
    /// Password printed on the `server password` readiness line.
    pub password: String,
    /// Readiness / lifetime behaviour.
    pub ready_mode: ReadyMode,
    /// Delay before printing the readiness lines.
    pub ready_delay_ms: u64,
    /// Ports that fail with `EADDRINUSE` before exiting.
    pub busy_ports: Vec<u16>,
    /// Announce this URL instead of one derived from `--hostname`/`--port`.
    pub announce_url: Option<String>,
    /// Split the readiness lines across two pipe writes each.
    pub split_readiness: bool,
    /// Output written to stderr before readiness (or before exit / the idle
    /// sleep), one chunk per write, separated by `chunk_delay_ms`.
    pub stderr_chunks: Vec<String>,
    /// Output written to stdout after the readiness lines.
    pub post_ready_stdout: Vec<String>,
    /// Output written to stderr after the readiness lines.
    pub post_ready_stderr: Vec<String>,
    /// Delay between scripted output chunks, so the parent reads them as
    /// separate pipe chunks.
    pub chunk_delay_ms: u64,
    /// Exit with code 1 once this file exists (a deterministic crash trigger).
    pub crash_file: Option<PathBuf>,
    /// When `crash_file` triggers, die by this POSIX signal instead of exiting
    /// with code 1 (used to pin Node-style signal names).
    pub crash_signal: Option<i32>,
    /// Ignore SIGTERM/SIGINT so only SIGKILL terminates the fixture.
    pub ignore_term: bool,
}

impl Default for FakeCliConfig {
    fn default() -> Self {
        Self {
            password: DEFAULT_CLI_PASSWORD.to_string(),
            ready_mode: ReadyMode::Ready,
            ready_delay_ms: 0,
            busy_ports: Vec::new(),
            announce_url: None,
            split_readiness: false,
            stderr_chunks: Vec::new(),
            post_ready_stdout: Vec::new(),
            post_ready_stderr: Vec::new(),
            chunk_delay_ms: 0,
            crash_file: None,
            crash_signal: None,
            ignore_term: false,
        }
    }
}

/// A temporary directory containing an executable `opencode` fixture.
pub struct FakeCli {
    dir: TempDir,
    path: PathBuf,
    log_path: PathBuf,
    pid_log_path: PathBuf,
    signal_log_path: PathBuf,
}

impl FakeCli {
    /// Write the executable fixture with default behaviour into a fresh
    /// temporary directory.
    pub fn new() -> Self {
        Self::with_config(FakeCliConfig::default())
    }

    /// Write the executable fixture with scripted behaviour.
    pub fn with_config(config: FakeCliConfig) -> Self {
        let dir = tempfile::tempdir().expect("create fake CLI temp directory");
        let log_path = dir.path().join("invocations.log");
        let pid_log_path = dir.path().join("pids.log");
        let signal_log_path = dir.path().join("signals.log");
        let (filename, contents) = cli_script(&config, &log_path, &pid_log_path, &signal_log_path);
        let path = dir.path().join(filename);
        std::fs::write(&path, contents).expect("write fake CLI executable");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mut permissions = std::fs::metadata(&path)
                .expect("stat fake CLI executable")
                .permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&path, permissions)
                .expect("make fake CLI executable executable");
        }

        Self {
            dir,
            path,
            log_path,
            pid_log_path,
            signal_log_path,
        }
    }

    /// Path to the executable fixture.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Temporary directory holding the fixture and its observation logs.
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// File receiving one line per invocation, with the arguments joined by
    /// spaces.
    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    /// File receiving one PID per invocation.
    pub fn pid_log_path(&self) -> &Path {
        &self.pid_log_path
    }

    /// File receiving `TERM` for every graceful termination request the
    /// fixture actually handled.
    pub fn signal_log_path(&self) -> &Path {
        &self.signal_log_path
    }

    /// `Command` configured to run the fixture.
    pub fn command(&self) -> Command {
        Command::new(&self.path)
    }

    /// `Command` running `opencode serve --hostname 127.0.0.1 --port <port>`.
    pub fn serve_command(&self, port: u16) -> Command {
        let mut command = self.command();
        command.args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            &port.to_string(),
        ]);
        command
    }

    /// Invocation arguments recorded so far, one line per invocation.
    pub fn invocations(&self) -> Vec<String> {
        std::fs::read_to_string(&self.log_path)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// PIDs recorded so far, one per invocation.
    pub fn pids(&self) -> Vec<u32> {
        std::fs::read_to_string(&self.pid_log_path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse::<u32>().ok())
            .collect()
    }

    /// Graceful termination signals the fixture handled.
    pub fn signals(&self) -> Vec<String> {
        std::fs::read_to_string(&self.signal_log_path)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

impl Default for FakeCli {
    fn default() -> Self {
        Self::new()
    }
}

/// Quote a value as a single shell word, preserving newlines and quotes.
#[cfg(unix)]
fn sh_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// Seconds spelling with three decimals, e.g. `0.050`.
#[cfg(unix)]
fn seconds(ms: u64) -> String {
    format!("{}.{:03}", ms / 1_000, ms % 1_000)
}

#[cfg(unix)]
fn cli_script(
    config: &FakeCliConfig,
    log_path: &Path,
    pid_log_path: &Path,
    signal_log_path: &Path,
) -> (&'static str, String) {
    use std::fmt::Write as _;

    let mut script = String::new();
    script.push_str("#!/bin/sh\n");
    let _ = writeln!(script, "LOG={}", sh_quote(&log_path.to_string_lossy()));
    let _ = writeln!(
        script,
        "PIDLOG={}",
        sh_quote(&pid_log_path.to_string_lossy())
    );
    let _ = writeln!(
        script,
        "SIGNALLOG={}",
        sh_quote(&signal_log_path.to_string_lossy())
    );
    script.push_str("printf '%s\\n' \"$*\" >> \"$LOG\"\n");
    script.push_str("printf '%s\\n' \"$$\" >> \"$PIDLOG\"\n");
    script.push_str(
        r#"
if [ "${1:-}" = "--version" ]; then
  echo "opencode 2.3.2"
  exit 0
fi

if [ "${1:-}" != "serve" ]; then
  echo "fake opencode: unsupported arguments: $*" >&2
  exit 2
fi

shift
hostname="127.0.0.1"
port=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --hostname)
      hostname="${2:-}"
      shift 2
      ;;
    --port)
      port="${2:-}"
      shift 2
      ;;
    --hostname=*)
      hostname="${1#*=}"
      shift
      ;;
    --port=*)
      port="${1#*=}"
      shift
      ;;
    *)
      shift
      ;;
  esac
done
if [ -z "$port" ]; then
  echo "fake opencode: serve requires --port" >&2
  exit 2
fi
"#,
    );

    if !config.busy_ports.is_empty() {
        let pattern = config
            .busy_ports
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join("|");
        let _ = writeln!(script, "case \"$port\" in");
        let _ = writeln!(
            script,
            "  {pattern}) echo \"EADDRINUSE address already in use\" >&2; exit 1 ;;"
        );
        script.push_str("esac\n");
    }

    let emit_chunks = |script: &mut String, chunks: &[String], stderr: bool| {
        for (index, chunk) in chunks.iter().enumerate() {
            let redirect = if stderr { " >&2" } else { "" };
            let _ = writeln!(script, "printf '%s' {}{}", sh_quote(chunk), redirect);
            if config.chunk_delay_ms > 0 && index + 1 < chunks.len() {
                let _ = writeln!(script, "sleep {}", seconds(config.chunk_delay_ms));
            }
        }
    };

    // Pre-readiness / pre-exit output (used to script stderr and split markers).
    emit_chunks(&mut script, &config.stderr_chunks, true);

    match config.ready_mode {
        ReadyMode::ExitBeforeReady => {
            script.push_str("exit 1\n");
        }
        ReadyMode::NeverReady => {
            script.push_str("exec sleep 3600\n");
        }
        ReadyMode::Ready | ReadyMode::ExitAfterReady => {
            if config.ready_delay_ms > 0 {
                let _ = writeln!(script, "sleep {}", seconds(config.ready_delay_ms));
            }
            let _ = writeln!(script, "password={}", sh_quote(&config.password));
            if let Some(announce) = &config.announce_url {
                let _ = writeln!(script, "url={}", sh_quote(announce));
            } else {
                script.push_str("url=\"http://${hostname}:${port}\"\n");
            }
            if config.split_readiness {
                let delay = seconds(25);
                script.push_str("printf '%s' 'server lis'\n");
                let _ = writeln!(script, "sleep {delay}");
                script.push_str("printf '%s\\n' \"tening on ${url}\"\n");
                script.push_str("printf '%s' 'server pass'\n");
                let _ = writeln!(script, "sleep {delay}");
                script.push_str("printf '%s\\n' \"word ${password}\"\n");
            } else {
                script.push_str("printf '%s\\n' \"server listening on ${url}\"\n");
                script.push_str("printf '%s\\n' \"server password ${password}\"\n");
            }
            emit_chunks(&mut script, &config.post_ready_stdout, false);
            emit_chunks(&mut script, &config.post_ready_stderr, true);
            if config.ready_mode == ReadyMode::ExitAfterReady {
                script.push_str("exit 1\n");
            } else {
                let crash_check = config
                    .crash_file
                    .as_ref()
                    .map(|path| match config.crash_signal {
                        Some(signal) => format!(
                            "if [ -f {} ]; then kill -{} $$; exit 1; fi\n",
                            sh_quote(&path.to_string_lossy()),
                            signal
                        ),
                        None => format!(
                            "if [ -f {} ]; then exit 1; fi\n",
                            sh_quote(&path.to_string_lossy())
                        ),
                    })
                    .unwrap_or_default();
                if config.ignore_term {
                    script.push_str("trap '' TERM INT\n");
                    script.push_str("while true; do\n");
                    script.push_str(&crash_check);
                    script.push_str("  sleep 0.2\n");
                    script.push_str("done\n");
                } else {
                    script.push_str("child=\"\"\n");
                    script.push_str(
                        "trap 'printf \"%s\\n\" TERM >> \"$SIGNALLOG\"; if [ -n \"$child\" ]; then kill \"$child\" 2>/dev/null; fi; exit 0' TERM INT\n",
                    );
                    script.push_str("while true; do\n");
                    script.push_str(&crash_check);
                    script.push_str("  sleep 0.2 &\n");
                    script.push_str("  child=$!\n");
                    script.push_str("  wait \"$child\" || true\n");
                    script.push_str("done\n");
                }
            }
        }
    }

    ("opencode", script)
}

#[cfg(windows)]
fn cli_script(
    _config: &FakeCliConfig,
    _log_path: &Path,
    _pid_log_path: &Path,
    _signal_log_path: &Path,
) -> (&'static str, String) {
    (
        "opencode.cmd",
        r#"@echo off
if defined FAKE_OPENCODE_LOG echo %*>>"%FAKE_OPENCODE_LOG%"
if "%~1"=="--version" (
  echo opencode 2.3.2
  exit /b 0
)
if not "%~1"=="serve" (
  echo fake opencode: unsupported arguments: %* 1>&2
  exit /b 2
)
set "HOST=127.0.0.1"
set "PORT="
shift
:parse
if "%~1"=="" goto parsed
if "%~1"=="--hostname" (
  set "HOST=%~2"
  shift
  shift
  goto parse
)
if "%~1"=="--port" (
  set "PORT=%~2"
  shift
  shift
  goto parse
)
shift
goto parse
:parsed
if "%PORT%"=="" (
  echo fake opencode: serve requires --port 1>&2
  exit /b 2
)
if not defined FAKE_OPENCODE_PASSWORD set "FAKE_OPENCODE_PASSWORD=fake-cli-password"
echo server listening on http://%HOST%:%PORT%
echo server password %FAKE_OPENCODE_PASSWORD%
:wait
timeout /t 1 /nobreak >nul
goto wait
"#
        .to_string(),
    )
}
