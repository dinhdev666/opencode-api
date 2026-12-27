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
    parity_responses_buffered => responses_buffered,
    parity_responses_streamed => responses_streamed,
    parity_responses_input_tokens => responses_input_tokens,
    parity_responses_tools_buffered => responses_tools_buffered,
    parity_responses_response_format_buffered => responses_response_format_buffered,
);
