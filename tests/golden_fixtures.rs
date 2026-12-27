//! Golden fixture replay against the Rust gateway with no Node dependency.
//!
//! Fixtures under `tests/fixtures/parity/*.json` are captured from the Node
//! oracle with `UPDATE_GOLDENS=1 cargo test --test parity_*`. This target
//! replays every scenario against the Rust binary and asserts exact normalized
//! equality, so the behavioral contract stays pinned after Node is removed.

mod support;

use support::parity::run_golden_scenario;
use support::parity_scenarios::*;
use support::process_parity::{
    process_admin_restart, process_autostart_lifecycle, process_log_rotation, run_process_golden,
};

macro_rules! golden_tests {
    ($($name:ident => $scenario:ident),* $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                run_golden_scenario($scenario()).await;
            }
        )*
    };
}

golden_tests!(
    golden_chat_buffered => chat_buffered,
    golden_chat_streamed => chat_streamed,
    golden_chat_reasoning_streamed => chat_reasoning_streamed,
    golden_chat_tools_buffered => chat_tools_buffered,
    golden_chat_stop_buffered => chat_stop_buffered,
    golden_chat_response_format_buffered => chat_response_format_buffered,
    golden_chat_session_reuse => chat_session_reuse,
    golden_chat_persist => chat_persist,
    golden_chat_stateless => chat_stateless,
    golden_chat_stop_streamed => chat_stop_streamed,
    golden_chat_disconnect_stream => chat_disconnect_stream,
    golden_chat_malformed_frames => chat_malformed_frames,
    golden_chat_sse_reconnect_grace => chat_sse_reconnect_grace,
    golden_chat_sse_grace_expired => chat_sse_grace_expired,
    golden_chat_fresh_session_second_conversation => chat_fresh_session_second_conversation,
    golden_chat_session_stale_replay => chat_session_stale_replay,
    golden_chat_remote_media_allowed => chat_remote_media_allowed,
    golden_chat_attachment_count_cap => chat_attachment_count_cap,
    golden_chat_attachment_bytes_cap => chat_attachment_bytes_cap,
    golden_chat_sse_heartbeat => chat_sse_heartbeat,
    golden_responses_buffered => responses_buffered,
    golden_responses_streamed => responses_streamed,
    golden_responses_input_tokens => responses_input_tokens,
    golden_responses_tools_buffered => responses_tools_buffered,
    golden_anthropic_buffered => anthropic_buffered,
    golden_anthropic_streamed => anthropic_streamed,
    golden_anthropic_count_tokens => anthropic_count_tokens,
    golden_anthropic_tools_buffered => anthropic_tools_buffered,
    golden_anthropic_stop_buffered => anthropic_stop_buffered,
    golden_anthropic_thinking_streamed => anthropic_thinking_streamed,
    golden_operations_root_health => operations_root_health,
    golden_operations_admin_config => operations_admin_config,
    golden_operations_admin_config_overrides => operations_admin_config_overrides,
    golden_operations_drain => operations_drain,
    golden_operations_models => operations_models,
    golden_operations_completions_buffered => operations_completions_buffered,
    golden_operations_completions_streamed => operations_completions_streamed,
    golden_operations_embeddings => operations_embeddings,
    golden_operations_metrics => operations_metrics,
    golden_operations_admin_actions => operations_admin_actions,
    golden_operations_usage_ledger => operations_usage_ledger,
    golden_operations_metrics_disabled => operations_metrics_disabled,
    golden_errors_auth => errors_auth,
    golden_errors_not_found_and_validation => errors_not_found_and_validation,
    golden_errors_upstream_free_limit => errors_upstream_free_limit,
    golden_errors_upstream_unavailable => errors_upstream_unavailable,
    golden_errors_body_limit => errors_body_limit,
    golden_security_admin_keys => security_admin_keys,
    golden_security_cors => security_cors,
    golden_security_metrics_token => security_metrics_token,
    golden_security_rate_limit => security_rate_limit,
    golden_security_key_policy_models => security_key_policy_models,
    golden_security_media_ssrf => security_media_ssrf,
    golden_security_local_files_disabled => security_local_files_disabled,
    golden_security_remote_media_disabled => security_remote_media_disabled,
    golden_security_idempotency => security_idempotency,
    golden_security_idempotency_stream => security_idempotency_stream,
    golden_security_local_files_allowed => security_local_files_allowed,
    golden_security_local_file_outside_root => security_local_file_outside_root,
    golden_security_prototype_poisoning => security_prototype_poisoning,
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_autostart_lifecycle() {
    run_process_golden(process_autostart_lifecycle()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_admin_restart() {
    run_process_golden(process_admin_restart()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_log_rotation() {
    run_process_golden(process_log_rotation()).await;
}

// ---------------------------------------------------------------------------
// Static architecture guard (kept after the oracle is removed)
// ---------------------------------------------------------------------------

fn collect_rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            collect_rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Adapters must go through the completion orchestrator and never import or
/// call the upstream client/HTTP stack directly (plan §7.2 / global
/// constraints: "adapters never bypass the completion orchestrator/client").
#[test]
fn architecture_guard_adapters_never_use_upstream_client_or_reqwest_directly() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let adapter_dir = root.join("src").join("adapter");
    let mut files = Vec::new();
    collect_rust_files(&adapter_dir, &mut files);
    assert!(
        !files.is_empty(),
        "architecture guard found no adapter sources under {}",
        adapter_dir.display()
    );

    let forbidden = [
        "OpencodeClient",
        "reqwest",
        "upstream::client",
        "ctx.client",
        "client.create_session",
        "client.prompt",
        "client.interrupt",
        "client.delete_session",
        "client.get_messages",
        "run_completion_core",
        "collect_completion_core",
    ];
    let mut combined = String::new();
    for file in &files {
        let source = std::fs::read_to_string(file).expect("read adapter source");
        for token in forbidden {
            assert!(
                !source.contains(token),
                "architecture violation: adapter {} references `{token}`; adapters must use the completion orchestrator only",
                file.display()
            );
        }
        combined.push_str(&source);
    }
    assert!(
        combined.contains("ctx.completion.run(") || combined.contains("ctx.completion.collect("),
        "adapters must invoke the completion orchestrator through ctx.completion"
    );

    // The orchestrator owns the completion-use of the upstream client (prompt,
    // session create/get-messages/interrupt for turns). Direct client use in
    // the upstream modules, context wiring and operational routes (catalogue,
    // session/turn maintenance) stays allowed.
    let orchestrator = std::fs::read_to_string(root.join("src/upstream/completion.rs"))
        .expect("read completion orchestrator");
    for call in [
        ".prompt(",
        ".create_session(",
        ".get_messages(",
        ".interrupt(",
    ] {
        assert!(
            orchestrator.contains(call),
            "completion orchestrator must own upstream client call `{call}`"
        );
    }
}
