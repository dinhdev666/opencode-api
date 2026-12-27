//! Differential black-box parity tests against the Node oracle.
//!
//! These tests start both the untouched Node/TS implementation and the Rust
//! binary against identical scripted fake upstreams and fail on any
//! unnormalized difference. They are oracle-dependent and are removed at the
//! migration switchover; `golden_fixtures.rs` keeps replaying the captured
//! Node outputs without Node afterwards.

mod support;

use support::parity::run_parity_scenario;
use support::parity_scenarios::*;

macro_rules! parity_tests {
    ($($name:ident => $scenario:ident),* $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                run_parity_scenario($scenario()).await;
            }
        )*
    };
}

parity_tests!(
    parity_security_admin_keys => security_admin_keys,
    parity_security_cors => security_cors,
    parity_security_metrics_token => security_metrics_token,
    parity_security_rate_limit => security_rate_limit,
    parity_security_key_policy_models => security_key_policy_models,
    parity_security_media_ssrf => security_media_ssrf,
    parity_security_local_files_disabled => security_local_files_disabled,
    parity_security_remote_media_disabled => security_remote_media_disabled,
    parity_security_idempotency => security_idempotency,
    parity_security_idempotency_stream => security_idempotency_stream,
    parity_security_idempotency_anthropic => security_idempotency_anthropic,
    parity_security_local_files_allowed => security_local_files_allowed,
    parity_security_local_file_outside_root => security_local_file_outside_root,
    parity_security_prototype_poisoning => security_prototype_poisoning,
);
