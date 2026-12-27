//! Executable fixture modelling the `opencode` CLI 2.x for process tests.
//!
//! The scaffold generates a small self-contained executable that answers
//! `--version`, prints the two readiness lines of `opencode serve`, optionally
//! records invocations and stays alive until terminated. Process-supervision
//! tests extend it with scripted restarts, failures and log output.

use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio::process::Command;

/// Password printed by the fixture unless `FAKE_OPENCODE_PASSWORD` overrides it.
pub const DEFAULT_CLI_PASSWORD: &str = "fake-cli-password";

/// A temporary directory containing an executable `opencode` fixture.
pub struct FakeCli {
    dir: TempDir,
    path: PathBuf,
    log_path: PathBuf,
}

impl FakeCli {
    /// Write the executable fixture into a fresh temporary directory.
    pub fn new() -> Self {
        let dir = tempfile::tempdir().expect("create fake CLI temp directory");
        let log_path = dir.path().join("invocations.log");
        let (filename, contents) = cli_script();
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
        }
    }

    /// Path to the executable fixture.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Temporary directory holding the fixture and its invocation log.
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// File receiving one line per invocation when `FAKE_OPENCODE_LOG` is set.
    pub fn log_path(&self) -> &Path {
        &self.log_path
    }

    /// `Command` configured to run the fixture and record its invocations.
    pub fn command(&self) -> Command {
        let mut command = Command::new(&self.path);
        command.env("FAKE_OPENCODE_LOG", &self.log_path);
        command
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

    /// Invocation lines recorded so far.
    pub fn invocations(&self) -> Vec<String> {
        std::fs::read_to_string(&self.log_path)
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

#[cfg(unix)]
fn cli_script() -> (&'static str, &'static str) {
    (
        "opencode",
        r#"#!/bin/sh
if [ -n "${FAKE_OPENCODE_LOG:-}" ]; then
  printf '%s\n' "$*" >> "$FAKE_OPENCODE_LOG"
fi

if [ "${1:-}" = "--version" ]; then
  echo "opencode 2.3.2"
  exit 0
fi

if [ "${1:-}" = "serve" ]; then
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
  password="${FAKE_OPENCODE_PASSWORD:-fake-cli-password}"
  echo "server listening on http://${hostname}:${port}"
  echo "server password ${password}"
  trap 'exit 0' TERM INT
  while true; do
    sleep 1 &
    wait $!
  done
fi

echo "fake opencode: unsupported arguments: $*" >&2
exit 2
"#,
    )
}

#[cfg(windows)]
fn cli_script() -> (&'static str, &'static str) {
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
"#,
    )
}
