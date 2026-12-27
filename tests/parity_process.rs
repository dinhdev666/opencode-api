//! Differential process-supervision parity tests against the Node oracle.
//!
//! Each scenario boots both gateways with `OPENCODE_AUTOSTART=true` against a
//! scripted fake `opencode` CLI and a fake upstream server on the announced
//! internal port, then compares client responses, persisted files (including
//! the redacted upstream log), CLI invocations/signals and exit codes.

mod support;

use support::process_parity::{
    process_admin_restart, process_autostart_lifecycle, process_log_rotation, run_process_scenario,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_autostart_lifecycle() {
    run_process_scenario(process_autostart_lifecycle()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_admin_restart() {
    run_process_scenario(process_admin_restart()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parity_process_log_rotation() {
    run_process_scenario(process_log_rotation()).await;
}
