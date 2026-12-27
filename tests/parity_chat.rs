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
    parity_chat_buffered => chat_buffered,
    parity_chat_streamed => chat_streamed,
    parity_chat_reasoning_streamed => chat_reasoning_streamed,
    parity_chat_tools_buffered => chat_tools_buffered,
    parity_chat_stop_buffered => chat_stop_buffered,
    parity_chat_response_format_buffered => chat_response_format_buffered,
    parity_chat_session_reuse => chat_session_reuse,
    parity_chat_persist => chat_persist,
    parity_chat_stateless => chat_stateless,
    parity_chat_stop_streamed => chat_stop_streamed,
    parity_chat_disconnect_stream => chat_disconnect_stream,
    parity_chat_malformed_frames => chat_malformed_frames,
    parity_chat_sse_reconnect_grace => chat_sse_reconnect_grace,
    parity_chat_sse_grace_expired => chat_sse_grace_expired,
    parity_chat_fresh_session_second_conversation => chat_fresh_session_second_conversation,
    parity_chat_session_stale_replay => chat_session_stale_replay,
    parity_chat_remote_media_allowed => chat_remote_media_allowed,
    parity_chat_attachment_count_cap => chat_attachment_count_cap,
    parity_chat_attachment_bytes_cap => chat_attachment_bytes_cap,
    parity_chat_sse_heartbeat => chat_sse_heartbeat,
    parity_chat_operator_cancel => chat_operator_cancel,
    parity_session_seeded_foreign_fingerprint => session_seeded_foreign_fingerprint,
    parity_session_seeded_expired_eviction => session_seeded_expired_eviction,
);
