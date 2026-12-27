//! Differential process-supervision parity tests against the Node oracle.
//!
//! Each scenario boots both gateways with `OPENCODE_AUTOSTART=true` against a
//! scripted fake `opencode` CLI and a fake upstream server on the announced
//! internal port, then compares client responses, persisted files (including
//! the redacted upstream log), CLI invocations/signals and exit codes.

mod support;

#[cfg(unix)]
use support::process_parity::{
    process_admin_restart, process_autostart_lifecycle, process_discovery_path,
    process_log_rotation, run_process_scenario,
};

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_autostart_lifecycle() {
    run_process_scenario(process_autostart_lifecycle()).await;
}

#[cfg(not(unix))]
#[test]
fn parity_process_autostart_lifecycle() {
    eprintln!("skipping process parity: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_admin_restart() {
    run_process_scenario(process_admin_restart()).await;
}

#[cfg(not(unix))]
#[test]
fn parity_process_admin_restart() {
    eprintln!("skipping process parity: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_log_rotation() {
    run_process_scenario(process_log_rotation()).await;
}

#[cfg(not(unix))]
#[test]
fn parity_process_log_rotation() {
    eprintln!("skipping process parity: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_discovery_path() {
    run_process_scenario(process_discovery_path()).await;
}

#[cfg(not(unix))]
#[test]
fn parity_process_discovery_path() {
    eprintln!("skipping process parity: scripted fake CLI requires a POSIX shell");
}
