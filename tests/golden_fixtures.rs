//! Golden fixture replay against the Rust gateway with no Node dependency.
//!
//! Fixtures under `tests/fixtures/parity/*.json` are the permanent Node-oracle
//! captures from task 19 of the Rust rewrite. The Node implementation is gone,
//! so they cannot be regenerated; restore them from git if edited. This target
//! replays every scenario against the Rust binary and asserts exact normalized
//! equality, so the behavioral contract stays pinned after Node is removed.

mod support;

use support::parity::run_golden_scenario;
use support::parity_scenarios::*;
#[cfg(unix)]
use support::process_parity::{
    process_admin_restart, process_autostart_lifecycle, process_discovery_path,
    process_log_rotation, run_process_golden,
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
    golden_chat_operator_cancel => chat_operator_cancel,
    golden_session_seeded_foreign_fingerprint => session_seeded_foreign_fingerprint,
    golden_session_seeded_expired_eviction => session_seeded_expired_eviction,
    golden_responses_buffered => responses_buffered,
    golden_responses_streamed => responses_streamed,
    golden_responses_input_tokens => responses_input_tokens,
    golden_responses_tools_buffered => responses_tools_buffered,
    golden_responses_response_format_buffered => responses_response_format_buffered,
    golden_anthropic_buffered => anthropic_buffered,
    golden_anthropic_streamed => anthropic_streamed,
    golden_anthropic_count_tokens => anthropic_count_tokens,
    golden_anthropic_tools_buffered => anthropic_tools_buffered,
    golden_anthropic_stop_buffered => anthropic_stop_buffered,
    golden_anthropic_thinking_streamed => anthropic_thinking_streamed,
    golden_anthropic_response_format_buffered => anthropic_response_format_buffered,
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
    golden_operations_gateway_logging => operations_gateway_logging,
    golden_operations_dotenv_loading => operations_dotenv_loading,
    golden_operations_admin_cooldown => operations_admin_cooldown,
    golden_operations_request_id_generation => operations_request_id_generation,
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
    golden_security_idempotency_anthropic => security_idempotency_anthropic,
    golden_security_local_files_allowed => security_local_files_allowed,
    golden_security_local_file_outside_root => security_local_file_outside_root,
    golden_security_prototype_poisoning => security_prototype_poisoning,
);

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_autostart_lifecycle() {
    run_process_golden(process_autostart_lifecycle()).await;
}

#[cfg(not(unix))]
#[test]
fn golden_process_autostart_lifecycle() {
    eprintln!("skipping process golden replay: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_admin_restart() {
    run_process_golden(process_admin_restart()).await;
}

#[cfg(not(unix))]
#[test]
fn golden_process_admin_restart() {
    eprintln!("skipping process golden replay: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_log_rotation() {
    run_process_golden(process_log_rotation()).await;
}

#[cfg(not(unix))]
#[test]
fn golden_process_log_rotation() {
    eprintln!("skipping process golden replay: scripted fake CLI requires a POSIX shell");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn golden_process_discovery_path() {
    run_process_golden(process_discovery_path()).await;
}

#[cfg(not(unix))]
#[test]
fn golden_process_discovery_path() {
    eprintln!("skipping process golden replay: scripted fake CLI requires a POSIX shell");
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
/// call the upstream client/HTTP stack directly; only the completion
/// orchestrator may issue completion client calls (`prompt`, `create_session`,
/// `get_messages`, `interrupt`). Operational modules may use the client for
/// catalogue/session/eviction maintenance (models, sessions, events, admin).
/// The allowlists below are the reviewed set of owning modules.
#[test]
fn architecture_guard_adapters_never_use_upstream_client_or_reqwest_directly() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = root.join("src");
    let mut files = Vec::new();
    collect_rust_files(&src_dir, &mut files);
    assert!(
        !files.is_empty(),
        "architecture guard found no Rust sources under {}",
        src_dir.display()
    );

    const COMPLETION_CALLS: &[&str] = &[
        ".prompt(",
        ".create_session(",
        ".get_messages(",
        ".interrupt(",
    ];
    const COMPLETION_CALL_OWNERS: &[&str] =
        &["src/upstream/client.rs", "src/upstream/completion.rs"];
    const DELETE_SESSION_OWNERS: &[&str] = &[
        "src/upstream/client.rs",
        "src/upstream/completion.rs",
        "src/upstream/sessions.rs",
    ];
    const CLIENT_TYPE_EXACT: &[&str] = &["src/context.rs"];
    const REQWEST_EXACT: &[&str] = &["src/media/resolve.rs", "src/errors.rs"];
    const CORE_OWNERS: &[&str] = &["src/upstream/completion.rs", "src/upstream/mod.rs"];

    let mut combined_adapters = String::new();
    for file in &files {
        let relative = file
            .strip_prefix(root)
            .expect("source under repo root")
            .to_string_lossy()
            .replace('\\', "/");
        let source = std::fs::read_to_string(file).expect("read Rust source");
        if relative.starts_with("src/adapter/") {
            combined_adapters.push_str(&source);
        }
        for call in COMPLETION_CALLS {
            assert!(
                !source.contains(call) || COMPLETION_CALL_OWNERS.contains(&relative.as_str()),
                "architecture violation: {relative} calls `{call}`; only the completion orchestrator (and client definitions) may issue completion client calls"
            );
        }
        assert!(
            !source.contains(".delete_session(") || DELETE_SESSION_OWNERS.contains(&relative.as_str()),
            "architecture violation: {relative} calls `.delete_session(`; session cleanup belongs to the completion orchestrator/session eviction sink/client"
        );
        assert!(
            !source.contains("OpencodeClient")
                || relative.starts_with("src/upstream/")
                || CLIENT_TYPE_EXACT.contains(&relative.as_str()),
            "architecture violation: {relative} references OpencodeClient outside upstream/context wiring"
        );
        assert!(
            !source.contains("reqwest")
                || relative.starts_with("src/upstream/")
                || REQWEST_EXACT.contains(&relative.as_str()),
            "architecture violation: {relative} references reqwest outside the upstream client/process/TLS or media/error internals"
        );
        assert!(
            !(source.contains("run_completion_core") || source.contains("collect_completion_core"))
                || CORE_OWNERS.contains(&relative.as_str()),
            "architecture violation: {relative} bypasses the completion orchestrator entry points"
        );
    }

    // The adapter-specific contract: only the completion orchestrator trait is
    // visible to surfaces, and no adapter imports the upstream client.
    for token in [
        "OpencodeClient",
        "reqwest",
        "upstream::client",
        "ctx.client",
        "client.create_session",
        "client.prompt",
        "client.interrupt",
        "client.delete_session",
        "client.get_messages",
    ] {
        assert!(
            !combined_adapters.contains(token),
            "architecture violation: adapter sources reference `{token}`; adapters must use the completion orchestrator only"
        );
    }
    assert!(
        combined_adapters.contains("ctx.completion.run(")
            || combined_adapters.contains("ctx.completion.collect("),
        "adapters must invoke the completion orchestrator through ctx.completion"
    );

    // The orchestrator owns the completion-use of the upstream client.
    let orchestrator = std::fs::read_to_string(root.join("src/upstream/completion.rs"))
        .expect("read completion orchestrator");
    for call in COMPLETION_CALLS {
        assert!(
            orchestrator.contains(call),
            "completion orchestrator must own upstream client call `{call}`"
        );
    }
}

#[test]
fn generated_id_normalization_preserves_identity_and_signature_relation() {
    use base64::Engine as _;
    let first = "msg_0123456789abcdef01234567";
    let second = "msg_fedcba9876543210fedcba98";
    let signature =
        |id: &str| base64::engine::general_purpose::STANDARD.encode(format!("opencode-api:{id}"));
    let value = serde_json::json!({
        "message": { "id": first },
        "repeat": first,
        "sig": { "signature": signature(first) },
        "other": second,
        "otherSig": { "signature": signature(second) },
    });
    let normalized = support::parity::normalize_json_for_test(&value, 1_700_000_000);
    let first_placeholder = normalized["message"]["id"].as_str().expect("placeholder");
    assert_eq!(
        normalized["repeat"], normalized["message"]["id"],
        "the same raw id must keep the same placeholder across fields"
    );
    assert_eq!(
        normalized["sig"]["signature"],
        format!("<signature:{first_placeholder}>"),
        "a signature naming the message id must reference the same placeholder"
    );
    let second_placeholder = normalized["other"].as_str().expect("placeholder");
    assert_ne!(
        second_placeholder, first_placeholder,
        "distinct raw ids must keep distinct placeholders"
    );
    assert_eq!(
        normalized["otherSig"]["signature"],
        format!("<signature:{second_placeholder}>"),
        "a signature naming a different id must reference that distinct id"
    );
}
