//! Process-global conversation-hash counters.
//!
//! The oracle exposes one `sessionHashStats` object for the whole process, and
//! `/admin/status` reports it as `serialisedCharacters`. These tests live in a
//! dedicated test binary so the process-global counter can be reset and asserted
//! without interference from the other session/turn tests.

use std::collections::HashMap;

use opencode_api::config::{load_config_from, LogLevel};
use opencode_api::logger::Logger;
use opencode_api::metrics::create_metrics;
use opencode_api::types::internal::{InternalMessage, MessageRole};
use opencode_api::upstream::sessions::{
    hash_messages, AcquireInput, SessionStore, SessionStoreOptions, SESSION_HASH_STATS,
};

static STATS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn message(role: MessageRole, text: &str) -> InternalMessage {
    InternalMessage {
        role,
        text: text.to_string(),
        ..InternalMessage::default()
    }
}

#[tokio::test]
async fn session_hash_stats_accumulates_across_worker_threads() {
    let _guard = STATS_LOCK.lock().await;
    SESSION_HASH_STATS.reset();
    let root = message(MessageRole::User, "Hello");
    let expected_per_hash = serde_json::to_string(&root)
        .expect("serialise message")
        .encode_utf16()
        .count() as u64;
    let workers = 8usize;
    let hashes_per_worker = 64usize;

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                for _ in 0..hashes_per_worker {
                    let digest = hash_messages(std::slice::from_ref(&root));
                    assert_eq!(digest.len(), 64);
                }
            });
        }
    });

    let expected = expected_per_hash * workers as u64 * hashes_per_worker as u64;
    assert_eq!(SESSION_HASH_STATS.serialised_characters(), expected);
    // The same process-global counter is visible from every thread.
    let observed = std::thread::spawn(|| SESSION_HASH_STATS.serialised_characters())
        .join()
        .expect("reader thread");
    assert_eq!(observed, expected);
    SESSION_HASH_STATS.reset();
    assert_eq!(SESSION_HASH_STATS.serialised_characters(), 0);
}

#[tokio::test]
async fn acquire_verifies_every_candidate_prefix_from_one_ascending_pass() {
    let _guard = STATS_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, dir.path(), false, |_| {}).expect("load config");
    config.log_level = LogLevel::Silent;
    config.log_pretty = false;
    config.data_dir = dir.path().to_path_buf();
    config.workdir = dir.path().join("workspace");
    config.session_persist = false;
    let store = SessionStore::with_options(
        config.clone(),
        (),
        create_metrics(false),
        Logger::new(&config),
        SessionStoreOptions::default(),
    );

    let conversation: Vec<InternalMessage> = (0..12)
        .map(|index| {
            if index % 2 == 0 {
                message(MessageRole::User, &format!("turn {index}"))
            } else {
                message(MessageRole::Assistant, &format!("turn {index}"))
            }
        })
        .collect();
    for (index, count) in [2usize, 4, 6, 8].into_iter().enumerate() {
        let input = AcquireInput {
            conversation_key: Some("root".to_string()),
            canonical_model: "opencode/big-pickle".to_string(),
            agent: "build".to_string(),
            messages: conversation[..count].to_vec(),
            tools_hash: "none".to_string(),
            permission_profile: "default".to_string(),
            ..AcquireInput::default()
        };
        store.commit("root", &format!("ses_{index}"), &input).await;
    }

    SESSION_HASH_STATS.reset();
    let input = AcquireInput {
        conversation_key: Some("root".to_string()),
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        messages: conversation.clone(),
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        ..AcquireInput::default()
    };
    let result = store.acquire(&input).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_3"));
    let expected: usize = conversation[..8]
        .iter()
        .map(|item| serde_json::to_string(item).unwrap().encode_utf16().count())
        .sum();
    assert_eq!(SESSION_HASH_STATS.serialised_characters(), expected as u64);
    SESSION_HASH_STATS.reset();
}
