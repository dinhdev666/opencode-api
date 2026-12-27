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
    parity_operations_root_health => operations_root_health,
    parity_operations_admin_config => operations_admin_config,
    parity_operations_admin_config_overrides => operations_admin_config_overrides,
    parity_operations_drain => operations_drain,
    parity_operations_models => operations_models,
    parity_operations_completions_buffered => operations_completions_buffered,
    parity_operations_completions_streamed => operations_completions_streamed,
    parity_operations_embeddings => operations_embeddings,
    parity_operations_metrics => operations_metrics,
    parity_operations_admin_actions => operations_admin_actions,
    parity_operations_usage_ledger => operations_usage_ledger,
    parity_operations_metrics_disabled => operations_metrics_disabled,
    parity_operations_gateway_logging => operations_gateway_logging,
    parity_operations_dotenv_loading => operations_dotenv_loading,
    parity_operations_admin_cooldown => operations_admin_cooldown,
    parity_operations_request_id_generation => operations_request_id_generation,
);
