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
    parity_anthropic_buffered => anthropic_buffered,
    parity_anthropic_streamed => anthropic_streamed,
    parity_anthropic_count_tokens => anthropic_count_tokens,
    parity_anthropic_tools_buffered => anthropic_tools_buffered,
    parity_anthropic_stop_buffered => anthropic_stop_buffered,
    parity_anthropic_thinking_streamed => anthropic_thinking_streamed,
    parity_anthropic_response_format_buffered => anthropic_response_format_buffered,
);
