//! Sticky session cache, persisted-state compatibility and turn registry.
//!
//! Mirrors the behaviour pinned by the Node oracle tests in
//! `test/sessions.test.ts`, `test/turns.test.ts`,
//! `test/upstream-regressions-10.test.ts` (B-12) and
//! `test/features-upstream.test.ts` (F-06). All upstream deletion goes through a
//! recording sink; no network is involved.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::types::internal::{
    Attachment, AttachmentKind, InternalMessage, MessageRole, ToolDefinition,
};
use opencode_api::upstream::sessions::{
    derive_key, hash_messages, hash_tools, AcquireInput, AcquireReason, SessionEvictionSink,
    SessionRecord, SessionStore, SessionStoreOptions, MAX_PENDING_EVICTIONS,
};
use opencode_api::upstream::turns::{
    operator_cancellation_error, ActiveTurnInfo, RegisterTurnInput, TurnListFilter, TurnPatch,
    TurnPhase, TurnRegistry,
};
use serde_json::{json, Value};

const FIXTURE: &str = include_str!("fixtures/sessions-v1.json");

fn base_config(dir: &Path) -> Config {
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, dir, false, |_| {}).expect("load test configuration");
    config.log_level = LogLevel::Silent;
    config.log_pretty = false;
    config.data_dir = dir.to_path_buf();
    config.workdir = dir.join("workspace");
    config.session_persist = false;
    config
}

fn config_with(dir: &Path, change: impl FnOnce(&mut Config)) -> Config {
    let mut config = base_config(dir);
    change(&mut config);
    config
}

#[derive(Clone, Default)]
struct RecordingSink {
    deleted: Arc<Mutex<Vec<String>>>,
}

impl RecordingSink {
    fn snapshot(&self) -> Vec<String> {
        self.deleted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl SessionEvictionSink for RecordingSink {
    async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        self.deleted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
        Ok(())
    }
}

fn store(config: Config, sink: &RecordingSink) -> SessionStore {
    SessionStore::new(
        config.clone(),
        sink.clone(),
        create_metrics(false),
        Logger::new(&config),
    )
}

fn store_with_options(
    config: Config,
    sink: &RecordingSink,
    options: SessionStoreOptions,
) -> SessionStore {
    SessionStore::with_options(
        config.clone(),
        sink.clone(),
        create_metrics(false),
        Logger::new(&config),
        options,
    )
}

fn store_with_metrics(
    config: Config,
    sink: &RecordingSink,
    metrics: Metrics,
    options: SessionStoreOptions,
) -> SessionStore {
    SessionStore::with_options(
        config.clone(),
        sink.clone(),
        metrics,
        Logger::new(&config),
        options,
    )
}

#[derive(Clone)]
struct ManualClock {
    value: Arc<AtomicI64>,
}

impl ManualClock {
    fn new(value: i64) -> Self {
        Self {
            value: Arc::new(AtomicI64::new(value)),
        }
    }

    fn set(&self, value: i64) {
        self.value.store(value, Ordering::SeqCst);
    }

    fn clock(&self) -> opencode_api::upstream::health::Clock {
        let value = self.value.clone();
        Arc::new(move || value.load(Ordering::SeqCst))
    }
}

async fn wait_for<F>(mut probe: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if probe() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_deleted(sink: &RecordingSink, expected: &[&str]) {
    let sink = sink.clone();
    let expected: Vec<String> = expected.iter().map(|id| (*id).to_string()).collect();
    let matched = wait_for(|| {
        let mut deleted = sink.snapshot();
        let mut wanted = expected.clone();
        deleted.sort();
        wanted.sort();
        deleted == wanted
    })
    .await;
    assert!(
        matched,
        "expected deletions {expected:?}, observed {:?}",
        sink.snapshot()
    );
}

fn user(text: &str) -> InternalMessage {
    InternalMessage {
        role: MessageRole::User,
        text: text.to_string(),
        ..InternalMessage::default()
    }
}

fn assistant(text: &str) -> InternalMessage {
    InternalMessage {
        role: MessageRole::Assistant,
        text: text.to_string(),
        ..InternalMessage::default()
    }
}

fn user_hello() -> InternalMessage {
    user("Hello")
}

fn assistant_hi() -> InternalMessage {
    assistant("Hi there")
}

fn user_math() -> InternalMessage {
    user("What is 2+2?")
}

fn assistant_four() -> InternalMessage {
    assistant("4")
}

fn user_media() -> InternalMessage {
    InternalMessage {
        role: MessageRole::User,
        text: "Look".to_string(),
        attachments: Some(vec![Attachment {
            data: "QUJD".to_string(),
            mime: "image/png".to_string(),
            kind: AttachmentKind::Image,
            name: Some("a.png".to_string()),
            origin: Some("inline".to_string()),
            size: Some(3),
        }]),
        ..InternalMessage::default()
    }
}

fn media_conversation() -> Vec<InternalMessage> {
    vec![user_media(), assistant_hi(), user_math()]
}

fn plain_conversation() -> Vec<InternalMessage> {
    vec![user_hello(), assistant_hi(), user_math()]
}

fn oracle_tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: "lookup".to_string(),
            description: Some("Look something up".to_string()),
            parameters: json!({
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "required": ["q"]
            }),
        },
        ToolDefinition {
            name: "Bash".to_string(),
            description: None,
            parameters: json!({}),
        },
    ]
}

const ORACLE_TOOLS_HASH: &str = "2094ad12d676cde0";
const ORACLE_BETA_KEY: &str = "59bfa0cd8652283b7257ed72c8a5da34";

fn base_input(messages: Vec<InternalMessage>) -> AcquireInput {
    AcquireInput {
        conversation_key: None,
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        variant: None,
        messages,
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        fresh: false,
        possible_leftovers: None,
        last_message_ids: None,
    }
}

fn alpha_input(messages: Vec<InternalMessage>) -> AcquireInput {
    AcquireInput {
        conversation_key: Some("explicit-conversation".to_string()),
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        variant: Some("high".to_string()),
        messages,
        tools_hash: ORACLE_TOOLS_HASH.to_string(),
        permission_profile: "deny-native-tools".to_string(),
        fresh: false,
        possible_leftovers: None,
        last_message_ids: None,
    }
}

fn write_sessions(dir: &Path, payload: &Value) {
    std::fs::write(
        dir.join("sessions.json"),
        serde_json::to_string(payload).expect("serialize sessions payload"),
    )
    .expect("write sessions.json");
}

fn read_sessions(dir: &Path) -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(dir.join("sessions.json")).expect("read sessions.json"),
    )
    .expect("parse sessions.json")
}

// ---------------------------------------------------------------- SessionStore ---

#[tokio::test]
async fn acquire_starts_fresh_when_nothing_is_cached() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let input = base_input(vec![user_hello()]);

    let result = sessions.acquire(&input).await;
    assert!(!result.reused);
    assert_eq!(result.pending, vec![user_hello()]);
    assert_eq!(result.messages, vec![user_hello()]);
    assert_eq!(result.reason, AcquireReason::NoRecord);
    assert_eq!(result.key, derive_key(&input));
    assert!(result.session_id.is_none());
    assert!(!result.possible_leftovers);
    assert!(result.last_message_ids.is_empty());
}

#[tokio::test]
async fn acquire_reuses_matching_prefix_and_replays_only_new_turn() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);

    let first = base_input(vec![user_hello()]);
    let acquired = sessions.acquire(&first).await;
    sessions.commit(&acquired.key, "ses_1", &first).await;

    let second = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    let result = sessions.acquire(&second).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_1"));
    assert_eq!(result.reason, AcquireReason::PrefixMatch);
    assert_eq!(result.pending, vec![user_math()]);
}

#[tokio::test]
async fn acquire_keeps_a_trailing_assistant_turn_in_pending() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);

    let first = base_input(vec![user_hello()]);
    sessions.commit("k", "ses_1", &first).await;
    let mut second = base_input(vec![
        user_hello(),
        assistant_hi(),
        user_math(),
        assistant_four(),
    ]);
    second.conversation_key = Some("k".to_string());
    let result = sessions.acquire(&second).await;
    assert!(result.reused);
    assert_eq!(result.pending, vec![user_math(), assistant_four()]);
}

#[tokio::test]
async fn acquire_falls_back_when_the_prefix_changed() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);

    let committed = vec![user_hello(), assistant_hi()];
    let first = base_input(committed.clone());
    sessions.commit("k", "ses_1", &first).await;
    let mut diverged = base_input(vec![
        user_hello(),
        assistant("Different answer"),
        user_math(),
    ]);
    diverged.conversation_key = Some("k".to_string());

    let result = sessions.acquire(&diverged).await;
    assert!(!result.reused);
    assert_eq!(result.reason, AcquireReason::PrefixMismatch);
    assert_eq!(result.pending, diverged.messages);
}

#[tokio::test]
async fn acquire_keeps_several_sessions_sharing_a_conversation_root() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let branch_a = vec![user_hello(), assistant("A")];
    let branch_b = vec![user_hello(), assistant("B")];

    let mut first = base_input(branch_a);
    first.conversation_key = Some("root".to_string());
    sessions.commit("root", "ses_a", &first).await;

    let mut second = base_input(vec![user_hello(), assistant("A"), user_math()]);
    second.conversation_key = Some("root".to_string());
    let second = sessions.acquire(&second).await;
    assert!(second.reused);
    assert_eq!(second.session_id.as_deref(), Some("ses_a"));

    let mut third = base_input(vec![user_hello(), assistant("B"), user_math()]);
    third.conversation_key = Some("root".to_string());
    let third = sessions.acquire(&third).await;
    assert!(!third.reused);
    let mut branch_b_input = base_input(branch_b);
    branch_b_input.conversation_key = Some("root".to_string());
    sessions.commit("root", "ses_b", &branch_b_input).await;

    let mut fourth = base_input(vec![user_hello(), assistant("B"), user_math()]);
    fourth.conversation_key = Some("root".to_string());
    let fourth = sessions.acquire(&fourth).await;
    assert!(fourth.reused);
    assert_eq!(fourth.session_id.as_deref(), Some("ses_b"));
}

#[tokio::test]
async fn commit_counts_every_reuse_on_the_record() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let mut input = base_input(vec![user_hello()]);
    input.conversation_key = Some("conversation-1".to_string());

    let _first = sessions.acquire(&input).await;
    sessions.commit("conversation-1", "ses_1", &input).await;
    assert_eq!(sessions.list().await[0].reused_count, 0);

    let turn_two = vec![user_hello(), assistant_hi(), user_math()];
    input.messages = turn_two.clone();
    let second = sessions.acquire(&input).await;
    assert!(second.reused);
    sessions.commit("conversation-1", "ses_1", &input).await;
    assert_eq!(sessions.list().await[0].reused_count, 1);

    input.messages = vec![
        user_hello(),
        assistant_hi(),
        user_math(),
        assistant_four(),
        user("And 3+3?"),
    ];
    let third = sessions.acquire(&input).await;
    assert!(third.reused);
    sessions.commit("conversation-1", "ses_1", &input).await;
    let records = sessions.list().await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].reused_count, 2);
}

#[tokio::test]
async fn acquire_rejects_another_model_agent_permission_profile_or_tool_set() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let mut input = base_input(vec![user_hello()]);
    input.conversation_key = Some("conversation-1".to_string());
    sessions.commit("conversation-1", "ses_1", &input).await;

    let next_messages = vec![user_hello(), assistant_hi(), user_math()];

    // Without an explicit key the identity fields are folded into derive_key(),
    // so a different model or agent lands under a fresh root.
    let mut derived_model = base_input(next_messages.clone());
    derived_model.canonical_model = "opencode/other".to_string();
    assert_eq!(
        sessions.acquire(&derived_model).await.reason,
        AcquireReason::NoRecord
    );
    let mut derived_agent = base_input(next_messages.clone());
    derived_agent.agent = "plan".to_string();
    assert_eq!(
        sessions.acquire(&derived_agent).await.reason,
        AcquireReason::NoRecord
    );

    let mut other_model = input.clone();
    other_model.canonical_model = "opencode/other".to_string();
    other_model.messages = next_messages.clone();
    assert_eq!(
        sessions.acquire(&other_model).await.reason,
        AcquireReason::ModelOrAgentChanged
    );

    let mut other_agent = input.clone();
    other_agent.agent = "plan".to_string();
    other_agent.messages = next_messages.clone();
    assert_eq!(
        sessions.acquire(&other_agent).await.reason,
        AcquireReason::ModelOrAgentChanged
    );

    let mut other_variant = input.clone();
    other_variant.variant = Some("high".to_string());
    other_variant.messages = next_messages.clone();
    assert_eq!(
        sessions.acquire(&other_variant).await.reason,
        AcquireReason::ModelOrAgentChanged
    );

    let mut bridged = input.clone();
    bridged.permission_profile = "deny-native-tools".to_string();
    bridged.messages = next_messages.clone();
    assert_eq!(
        sessions.acquire(&bridged).await.reason,
        AcquireReason::PermissionProfileChanged
    );

    let mut other_tools = input.clone();
    other_tools.tools_hash = "abc123".to_string();
    other_tools.messages = next_messages.clone();
    assert_eq!(
        sessions.acquire(&other_tools).await.reason,
        AcquireReason::ToolSetChanged
    );

    let mut longer = input.clone();
    longer.messages = next_messages.clone();
    sessions.commit("conversation-1", "ses_1", &longer).await;
    let mut shrank = input.clone();
    shrank.messages = vec![user_hello()];
    assert_eq!(
        sessions.acquire(&shrank).await.reason,
        AcquireReason::ConversationShrank
    );
}

#[tokio::test]
async fn acquire_refuses_to_interleave_a_busy_session_and_release_unlocks_it() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let first = base_input(vec![user_hello()]);
    let acquired = sessions.acquire(&first).await;
    sessions.commit(&acquired.key, "ses_1", &first).await;

    let second = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    let reused = sessions.acquire(&second).await;
    assert!(reused.reused);

    let third = sessions.acquire(&second).await;
    assert!(!third.reused);
    assert_eq!(third.reason, AcquireReason::SessionBusy);

    sessions.release(&reused.key, Some("ses_1"), true).await;
    let again = sessions.acquire(&second).await;
    assert!(again.reused);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_acquires_revalidate_before_marking_a_session_busy() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let first = base_input(vec![user_hello()]);
    sessions.commit("shared", "ses_1", &first).await;

    let mut conversation = vec![user_hello()];
    for index in 0..128 {
        conversation.push(user(&format!("turn {index} {}", "x".repeat(4_096))));
    }
    let mut input = base_input(conversation);
    input.conversation_key = Some("shared".to_string());

    let mut handles = Vec::new();
    for _ in 0..8 {
        let sessions = sessions.clone();
        let input = input.clone();
        handles.push(tokio::spawn(async move { sessions.acquire(&input).await }));
    }
    let mut reused = 0usize;
    let mut busy = 0usize;
    for handle in handles {
        let result = handle.await.expect("acquire task joins");
        if result.reused {
            reused += 1;
            assert_eq!(result.session_id.as_deref(), Some("ses_1"));
            assert_eq!(result.reason, AcquireReason::PrefixMatch);
        } else {
            busy += 1;
            assert_eq!(result.reason, AcquireReason::SessionBusy);
            assert!(result.session_id.is_none());
        }
    }
    assert_eq!(reused, 1, "only one caller may reuse the session");
    assert_eq!(busy, 7, "the other callers must observe the busy record");

    sessions.release("shared", Some("ses_1"), true).await;
    let again = sessions.acquire(&input).await;
    assert!(again.reused);
    assert_eq!(again.session_id.as_deref(), Some("ses_1"));
}

#[tokio::test]
async fn acquire_uses_an_explicit_conversation_key() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let mut first = base_input(vec![user("a")]);
    first.conversation_key = Some("conversation-1".to_string());
    let acquired = sessions.acquire(&first).await;
    assert_eq!(acquired.key, "conversation-1");
    sessions.commit(&acquired.key, "ses_1", &first).await;

    let mut second = base_input(vec![user("a"), assistant("b"), user("c")]);
    second.conversation_key = Some("conversation-1".to_string());
    let result = sessions.acquire(&second).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_1"));
}

#[tokio::test]
async fn acquire_reports_cache_disabled_empty_conversation_and_forced_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let disabled = store(
        config_with(dir.path(), |config| config.session_cache_enabled = false),
        &sink,
    );
    let result = disabled.acquire(&base_input(vec![user_hello()])).await;
    assert_eq!(result.reason, AcquireReason::CacheDisabled);
    assert!(!result.reused);
    disabled
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    let result = disabled
        .acquire(&base_input(vec![user_hello(), assistant_hi()]))
        .await;
    assert_eq!(result.reason, AcquireReason::CacheDisabled);

    let enabled = store(base_config(dir.path()), &sink);
    let empty = enabled.acquire(&base_input(Vec::new())).await;
    assert_eq!(empty.reason, AcquireReason::EmptyConversation);
    assert!(empty.pending.is_empty());

    let first = base_input(vec![user_hello()]);
    enabled.commit("k", "ses_1", &first).await;
    let mut forced = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    forced.conversation_key = Some("k".to_string());
    forced.fresh = true;
    let result = enabled.acquire(&forced).await;
    assert!(!result.reused);
    assert_eq!(result.reason, AcquireReason::ForcedFresh);
    assert_eq!(result.pending, forced.messages);
    // The forced acquire did not reserve the existing record.
    assert!(!enabled.list().await[0].busy);
}

#[tokio::test]
async fn acquire_exposes_leftover_metadata_only_for_reused_records() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);

    let mut input = base_input(vec![user_hello()]);
    input.possible_leftovers = Some(true);
    input.last_message_ids = Some(vec!["msg_a1".to_string(), "msg_a2".to_string()]);
    sessions.commit("k", "ses_1", &input).await;

    let mut next = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    next.conversation_key = Some("k".to_string());
    let result = sessions.acquire(&next).await;
    assert!(result.reused);
    assert!(result.possible_leftovers);
    assert_eq!(result.last_message_ids, vec!["msg_a1", "msg_a2"]);
    assert_eq!(
        result.previous_message_ids(),
        &["msg_a1".to_string(), "msg_a2".to_string()]
    );
}

#[tokio::test]
async fn commit_without_metadata_clears_previous_leftovers_and_ids() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let mut first = base_input(vec![user_hello()]);
    first.possible_leftovers = Some(true);
    first.last_message_ids = Some(vec!["msg_old".to_string()]);
    sessions.commit("k", "ses_1", &first).await;

    let mut second = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    second.conversation_key = Some("k".to_string());
    sessions.commit("k", "ses_1", &second).await;

    let mut next = base_input(vec![
        user_hello(),
        assistant_hi(),
        user_math(),
        assistant_four(),
        user("next"),
    ]);
    next.conversation_key = Some("k".to_string());
    let result = sessions.acquire(&next).await;
    assert!(result.reused);
    assert!(!result.possible_leftovers);
    assert!(result.last_message_ids.is_empty());
    let record = &sessions.list().await[0];
    assert!(!record.possible_leftovers);
    assert!(record.last_message_ids.is_empty());
}

#[tokio::test]
async fn invalidate_drops_target_and_notifies_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    sessions
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    sessions.invalidate("k", "test", None).await;
    assert_eq!(sessions.size().await, 0);
    assert_eq!(*evicted.lock().unwrap(), vec!["ses_1".to_string()]);
    assert!(!sessions.has("k").await);
    let result = sessions
        .acquire(&base_input(vec![user_hello(), assistant_hi(), user_math()]))
        .await;
    assert!(!result.reused);
    wait_for_deleted(&sink, &["ses_1"]).await;
}

#[tokio::test]
async fn invalidate_can_target_one_session_and_logs_the_drop() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = logs.clone();
    let config = config_with(dir.path(), |config| config.log_level = LogLevel::Debug);
    let logger = Logger::with_sink(&config, move |line| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(line.to_string());
    });
    let sessions = SessionStore::new(config, sink.clone(), create_metrics(false), logger);
    sessions
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    sessions
        .commit("k", "ses_2", &base_input(vec![user("two")]))
        .await;
    sessions
        .invalidate("k", "stale-session", Some("ses_1"))
        .await;
    let remaining: Vec<String> = sessions
        .list()
        .await
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert_eq!(remaining, vec!["ses_2".to_string()]);
    let logs = logs.lock().unwrap().join("\n");
    assert!(logs.contains("dropping sticky session"));
    assert!(logs.contains("\"reason\":\"stale-session\""));
    assert!(logs.contains("\"sessionId\":\"ses_1\""));
}

#[tokio::test]
async fn sweep_expires_idle_records_and_stale_busy_records() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_800_000_000_000);
    let config = config_with(dir.path(), |config| {
        config.session_ttl_ms = 1_000;
        config.upstream_request_timeout_ms = 1_000;
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("k", "ses_idle", &base_input(vec![user_hello()]))
        .await;
    sessions
        .commit("k", "ses_busy", &base_input(vec![user("busy")]))
        .await;

    let mut busy_input = base_input(vec![user("busy"), assistant("ok"), user("next")]);
    busy_input.conversation_key = Some("k".to_string());
    let acquired = sessions.acquire(&busy_input).await;
    assert_eq!(acquired.session_id.as_deref(), Some("ses_busy"));

    // Idle past TTL goes immediately; a busy record survives until the stale
    // busy budget (max(ttl, timeout*2 + 60s) = 62s) has elapsed.
    assert_eq!(sessions.sweep(Some(1_800_000_000_000 + 1_500)).await, 1);
    assert_eq!(sessions.size().await, 1);
    assert_eq!(sessions.sweep(Some(1_800_000_000_000 + 61_000)).await, 0);
    assert_eq!(sessions.sweep(Some(1_800_000_000_000 + 62_001)).await, 1);
    assert_eq!(sessions.size().await, 0);
    wait_for_deleted(&sink, &["ses_idle", "ses_busy"]).await;
}

#[tokio::test]
async fn sweep_can_use_the_injected_clock() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_800_000_000_000);
    let config = config_with(dir.path(), |config| config.session_ttl_ms = 1_000);
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    clock.set(1_800_000_002_000);
    assert_eq!(sessions.sweep(None).await, 1);
}

#[tokio::test]
async fn sweeper_task_expires_records_and_stops_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_800_000_000_000);
    let config = config_with(dir.path(), |config| config.session_ttl_ms = 1_000);
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    sessions.start_sweeper(Duration::from_millis(10));
    sessions.start_sweeper(Duration::from_millis(10));
    clock.set(1_800_000_005_000);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while sessions.size().await != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sweeper did not expire the idle record"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    sessions.stop().await;
    sessions
        .commit("k", "ses_2", &base_input(vec![user_hello()]))
        .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(sessions.size().await, 1, "stop() must cancel the sweeper");
    wait_for_deleted(&sink, &["ses_1"]).await;
}

#[tokio::test]
async fn clear_drops_every_record_and_reports_the_count() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    sessions
        .commit("k", "ses_x", &base_input(vec![user_hello()]))
        .await;
    assert_eq!(sessions.clear().await, 1);
    assert_eq!(sessions.size().await, 0);
    assert_eq!(*evicted.lock().unwrap(), vec!["ses_x".to_string()]);
    wait_for_deleted(&sink, &["ses_x"]).await;
}

#[tokio::test]
async fn size_stays_correct_across_every_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);

    sessions
        .commit("k1", "ses_1", &base_input(vec![user("one")]))
        .await;
    sessions
        .commit("k1", "ses_2", &base_input(vec![user("two")]))
        .await;
    sessions
        .commit("k2", "ses_3", &base_input(vec![user("three")]))
        .await;
    assert_eq!(sessions.size().await, 3);

    sessions.release("k1", Some("ses_1"), true).await;
    assert_eq!(sessions.size().await, 3);
    sessions.release("k1", Some("ses_2"), false).await;
    assert_eq!(sessions.size().await, 2);
    sessions.invalidate("k2", "test", None).await;
    assert_eq!(sessions.size().await, 1);
    assert_eq!(sessions.sweep(None).await, 0);
    assert_eq!(sessions.size().await, 1);
    assert_eq!(sessions.clear().await, 1);
    assert_eq!(sessions.size().await, 0);
}

#[tokio::test]
async fn sweep_counts_only_the_expired_candidates_of_a_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_800_000_000_000);
    let config = config_with(dir.path(), |config| config.session_ttl_ms = 10);
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("k", "ses_old", &base_input(vec![user("old")]))
        .await;
    clock.set(1_800_000_000_100);
    sessions
        .commit("k", "ses_new", &base_input(vec![user("new")]))
        .await;
    clock.set(1_800_000_000_105);
    assert_eq!(sessions.sweep(None).await, 1);
    assert_eq!(sessions.size().await, 1);
    let remaining: Vec<String> = sessions
        .list()
        .await
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert_eq!(remaining, vec!["ses_new".to_string()]);
}

#[tokio::test]
async fn root_bucket_trims_the_oldest_idle_candidates_past_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    for id in ["1", "2", "3", "4", "5", "6"] {
        sessions
            .commit("root", &format!("ses_{id}"), &base_input(vec![user(id)]))
            .await;
    }
    assert_eq!(sessions.list().await.len(), 4);
    assert_eq!(sessions.size().await, 4);
    assert_eq!(
        *evicted.lock().unwrap(),
        vec!["ses_1".to_string(), "ses_2".to_string()]
    );
    assert_eq!(sessions.clear().await, 4);
    wait_for_deleted(
        &sink,
        &["ses_1", "ses_2", "ses_3", "ses_4", "ses_5", "ses_6"],
    )
    .await;
}

#[tokio::test]
async fn root_trim_never_evicts_a_busy_session_and_release_restores_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    let conversation: Vec<InternalMessage> =
        (0..5).map(|index| user(&format!("turn {index}"))).collect();
    for (index, count) in [1usize, 2, 3, 4].into_iter().enumerate() {
        let mut input = base_input(conversation[..count].to_vec());
        input.conversation_key = Some("root".to_string());
        sessions
            .commit("root", &format!("ses_{index}"), &input)
            .await;
    }
    let mut busy = Vec::new();
    for _ in 0..4 {
        let mut input = base_input(conversation.clone());
        input.conversation_key = Some("root".to_string());
        let result = sessions.acquire(&input).await;
        assert!(result.reused);
        busy.push(result.session_id.expect("reused session id"));
    }
    assert_eq!(
        busy.iter().collect::<std::collections::HashSet<_>>().len(),
        4
    );

    let mut fifth = base_input(conversation.clone());
    fifth.conversation_key = Some("root".to_string());
    sessions.commit("root", "ses_5", &fifth).await;
    assert!(evicted.lock().unwrap().is_empty());
    assert_eq!(sessions.list().await.len(), 5);

    for session_id in &busy {
        sessions.release("root", Some(session_id), true).await;
    }
    sessions.release("root", Some("ses_5"), true).await;
    assert_eq!(sessions.list().await.len(), 4);
    assert_eq!(sessions.size().await, 4);
    assert_eq!(evicted.lock().unwrap().len(), 1);
    assert!(sessions
        .list()
        .await
        .iter()
        .any(|record| record.session_id == "ses_5"));
}

#[tokio::test]
async fn global_max_entries_evicts_the_least_recently_used_idle_record() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_000);
    let config = config_with(dir.path(), |config| config.session_max_entries = 2);
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    for (at, id) in [(1_000, "a"), (2_000, "b"), (3_000, "c")] {
        clock.set(at);
        sessions
            .commit(
                &format!("key-{id}"),
                &format!("ses_{id}"),
                &base_input(vec![user(id)]),
            )
            .await;
    }
    let ids: Vec<String> = sessions
        .list()
        .await
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert!(ids.contains(&"ses_c".to_string()));
    assert!(!ids.contains(&"ses_a".to_string()));
    assert_eq!(*evicted.lock().unwrap(), vec!["ses_a".to_string()]);
    wait_for_deleted(&sink, &["ses_a"]).await;
}

#[tokio::test]
async fn eviction_hook_runs_once_per_dropped_session() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| config.session_max_entries = 3);
    let sessions = store(config, &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    for id in ["a", "b", "c", "d", "e"] {
        sessions
            .commit(
                &format!("key-{id}"),
                &format!("ses_{id}"),
                &base_input(vec![user(id)]),
            )
            .await;
    }
    assert_eq!(sessions.size().await, 3);
    assert_eq!(
        *evicted.lock().unwrap(),
        vec!["ses_a".to_string(), "ses_b".to_string()]
    );
    wait_for_deleted(&sink, &["ses_a", "ses_b"]).await;
}

#[tokio::test]
async fn runtime_evictions_without_an_observer_are_deleted_by_the_sink_and_retain_no_ids() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| config.session_max_entries = 5);
    let sessions = store(config, &sink);
    let total = 1_500usize;
    for index in 0..total {
        sessions
            .commit(
                &format!("key-{index}"),
                &format!("ses_{index}"),
                &base_input(vec![user(&format!("message {index}"))]),
            )
            .await;
        assert_eq!(
            sessions.pending_eviction_count(),
            0,
            "runtime evictions must not be queued for a missing observer"
        );
    }
    assert_eq!(sessions.size().await, 5);
    assert_eq!(sessions.pending_eviction_count(), 0);
    let expected = total - 5;
    let probe = sink.clone();
    let deleted = wait_for(move || probe.snapshot().len() == expected).await;
    assert!(
        deleted,
        "expected {expected} sink deletions, observed {}",
        sink.snapshot().len()
    );
    let ids = sink.snapshot();
    assert!(ids.contains(&"ses_0".to_string()));
    assert!(ids.contains(&format!("ses_{}", expected - 1)));
}

#[tokio::test]
async fn load_time_evictions_queue_at_most_the_pending_cap_for_a_late_observer() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_800_000_000_000i64;
    let old = now - 10_000;
    let total = MAX_PENDING_EVICTIONS + 37;
    let mut records = serde_json::Map::new();
    for index in 0..total {
        let key = format!("k-{index}");
        let session_id = format!("ses_{index}");
        records.insert(
            format!("{key}:{session_id}"),
            json!({
                "key": key,
                "sessionId": session_id,
                "model": "opencode/big-pickle",
                "agent": "build",
                "permissionProfile": "default",
                "toolsHash": "none",
                "deliveredCount": 1,
                "prefixHash": "abc",
                "createdAt": old - 1_000,
                "lastUsedAt": old,
                "busy": false,
                "reusedCount": 0
            }),
        );
    }
    write_sessions(
        dir.path(),
        &json!({
            "version": 1,
            "fingerprint": "pinned-instance",
            "records": Value::Object(records)
        }),
    );
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "pinned-instance".to_string();
        config.session_ttl_ms = 1_000;
        config.upstream_request_timeout_ms = 1_000;
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(now).clock()),
            ..SessionStoreOptions::default()
        },
    );
    assert_eq!(sessions.size().await, 0);
    assert_eq!(sessions.pending_eviction_count(), MAX_PENDING_EVICTIONS);

    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    assert_eq!(evicted.lock().unwrap().len(), MAX_PENDING_EVICTIONS);
    assert_eq!(sessions.pending_eviction_count(), 0);
    // The capped ids were still queued for upstream deletion: the sink owns
    // deletion and does not depend on the observer receiving every notice.
    let probe = sink.clone();
    let deleted = wait_for(move || probe.snapshot().len() == total).await;
    assert!(
        deleted,
        "expected {total} sink deletions, observed {}",
        sink.snapshot().len()
    );
}

#[tokio::test]
async fn list_sorts_by_last_used_descending_and_keeps_stable_ties() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let clock = ManualClock::new(1_000);
    let sessions = store_with_options(
        base_config(dir.path()),
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("first", "ses_first", &base_input(vec![user("a")]))
        .await;
    clock.set(1_000);
    sessions
        .commit("second", "ses_second", &base_input(vec![user("b")]))
        .await;
    clock.set(2_000);
    sessions
        .commit("third", "ses_third", &base_input(vec![user("c")]))
        .await;
    let ids: Vec<String> = sessions
        .list()
        .await
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert_eq!(
        ids,
        vec![
            "ses_third".to_string(),
            "ses_first".to_string(),
            "ses_second".to_string()
        ]
    );
}

#[tokio::test]
async fn gauges_track_entries_and_busy_without_flattening_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let metrics = create_metrics(false);
    let sessions = store_with_metrics(
        base_config(dir.path()),
        &sink,
        metrics.clone(),
        SessionStoreOptions::default(),
    );
    assert_eq!(metrics.session_cache.get(&[("state", "entries")]), 0.0);
    sessions
        .commit("k1", "ses_1", &base_input(vec![user_hello()]))
        .await;
    assert_eq!(metrics.session_cache.get(&[("state", "entries")]), 1.0);
    assert_eq!(metrics.session_cache.get(&[("state", "busy")]), 0.0);

    let mut next = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    next.conversation_key = Some("k1".to_string());
    let acquired = sessions.acquire(&next).await;
    assert!(acquired.reused);
    // The oracle publishes gauges on mutations, not on acquire.
    assert_eq!(metrics.session_cache.get(&[("state", "busy")]), 0.0);
    sessions
        .commit("k2", "ses_2", &base_input(vec![user("other")]))
        .await;
    assert_eq!(metrics.session_cache.get(&[("state", "entries")]), 2.0);
    assert_eq!(metrics.session_cache.get(&[("state", "busy")]), 1.0);
    sessions.release("k1", Some("ses_1"), true).await;
    assert_eq!(metrics.session_cache.get(&[("state", "busy")]), 0.0);
}

#[tokio::test]
async fn release_can_drop_the_targeted_record_and_notifies() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let sessions = store(base_config(dir.path()), &sink);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    sessions
        .commit("k", "ses_1", &base_input(vec![user_hello()]))
        .await;
    sessions
        .commit("k", "ses_2", &base_input(vec![user("two")]))
        .await;
    sessions.release("k", Some("ses_1"), false).await;
    assert_eq!(sessions.size().await, 1);
    assert_eq!(*evicted.lock().unwrap(), vec!["ses_1".to_string()]);
    assert_eq!(sessions.list().await[0].session_id, "ses_2");
    wait_for_deleted(&sink, &["ses_1"]).await;
}

// -------------------------------------------------------------- hashing / keys ---

#[tokio::test]
async fn oracle_constants_pin_message_tool_and_key_hashing() {
    assert_eq!(
        hash_messages(&[user_hello()]),
        "7ca640e4851f91d8e4864890891fb161c0a5d82746659057ce25b8908c14c1a9"
    );
    assert_eq!(
        hash_messages(&media_conversation()),
        "aef7531b1dede97a7d60609dd4869cd97515744c58dc4e3f5cf849cc229f2e4b"
    );
    assert_eq!(
        hash_messages(&plain_conversation()),
        "b8bb4adeb23592147e0f670317a05aa4e8b570fcec85ba339066e4b38b1ad7ff"
    );
    assert_eq!(hash_tools(&oracle_tools()), ORACLE_TOOLS_HASH);
    assert_eq!(hash_tools(&[]), "none");

    let simple = AcquireInput {
        canonical_model: "m".to_string(),
        ..base_input(vec![user_hello()])
    };
    assert_eq!(derive_key(&simple), "1f48c790897077489ed1238a42af18f3");

    let beta = AcquireInput {
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        variant: None,
        messages: plain_conversation(),
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        ..base_input(Vec::new())
    };
    assert_eq!(derive_key(&beta), ORACLE_BETA_KEY);
}

#[test]
fn hash_messages_is_deterministic_and_matches_plain_json_sha256() {
    use sha2::{Digest, Sha256};
    let messages = vec![
        user_media(),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hi".to_string(),
            tool_calls: Some(vec![opencode_api::types::internal::ToolCall {
                id: "call_1".to_string(),
                name: "lookup".to_string(),
                arguments: "{}".to_string(),
            }]),
            ..InternalMessage::default()
        },
    ];
    let expected = hex::encode(Sha256::digest(
        serde_json::to_string(&messages).unwrap().as_bytes(),
    ));
    assert_eq!(hash_messages(&messages), expected);
    assert_eq!(
        hash_messages(&[user_hello()]),
        hash_messages(&[user_hello()])
    );
    assert_ne!(
        hash_messages(&[user_hello()]),
        hash_messages(&[user_math()])
    );
}

#[test]
fn hash_tools_is_order_independent_and_uses_code_unit_ordering() {
    let a = ToolDefinition {
        name: "a".to_string(),
        description: None,
        parameters: json!({}),
    };
    let b = ToolDefinition {
        name: "b".to_string(),
        description: None,
        parameters: json!({}),
    };
    assert_eq!(
        hash_tools(&[a.clone(), b.clone()]),
        hash_tools(&[b.clone(), a.clone()])
    );
    assert_ne!(hash_tools(&[a]), hash_tools(&[b]));

    let upper = ToolDefinition {
        name: "Bash".to_string(),
        description: None,
        parameters: json!({}),
    };
    let lower = ToolDefinition {
        name: "apple".to_string(),
        description: None,
        parameters: json!({}),
    };
    assert_eq!(
        hash_tools(&[upper.clone(), lower.clone()]),
        hash_tools(&[lower, upper])
    );
    assert_eq!(
        hash_tools(&oracle_tools()),
        hash_tools(&{
            let mut reversed = oracle_tools();
            reversed.reverse();
            reversed
        })
    );
}

#[test]
fn derive_key_changes_with_identity_fields_and_stays_stable_for_the_root() {
    let base = base_input(vec![user_hello()]);
    let growing = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    assert_eq!(derive_key(&base), derive_key(&growing));

    let mut changed = base.clone();
    changed.canonical_model = "n".to_string();
    assert_ne!(derive_key(&base), derive_key(&changed));
    let mut changed = base.clone();
    changed.agent = "plan".to_string();
    assert_ne!(derive_key(&base), derive_key(&changed));
    let mut changed = base.clone();
    changed.variant = Some("high".to_string());
    assert_ne!(derive_key(&base), derive_key(&changed));
    let mut changed = base.clone();
    changed.tools_hash = "abc".to_string();
    assert_ne!(derive_key(&base), derive_key(&changed));
    let mut changed = base.clone();
    changed.permission_profile = "deny-native-tools".to_string();
    assert_ne!(derive_key(&base), derive_key(&changed));
    let changed = base_input(vec![user("different")]);
    assert_ne!(derive_key(&base), derive_key(&changed));
}

// ------------------------------------------------------------- persistence ---

#[tokio::test]
async fn fixture_loads_with_exact_node_records_metadata_and_order() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sessions.json"), FIXTURE).unwrap();
    let clock = ManualClock::new(1_800_000_004_000);
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    let records = sessions.list().await;
    let ids: Vec<&str> = records
        .iter()
        .map(|record| record.session_id.as_str())
        .collect();
    assert_eq!(ids, vec!["ses_gamma", "ses_beta", "ses_alpha"]);
    assert_eq!(sessions.size().await, 3);

    let gamma = &records[0];
    assert_eq!(gamma.key, "explicit-conversation");
    assert_eq!(gamma.model, "opencode/big-pickle");
    assert_eq!(gamma.agent, "build");
    assert_eq!(gamma.variant.as_deref(), Some("high"));
    assert_eq!(gamma.permission_profile, "deny-native-tools");
    assert_eq!(gamma.tools_hash, ORACLE_TOOLS_HASH);
    assert_eq!(gamma.delivered_count, 4);
    assert_eq!(
        gamma.prefix_hash,
        "825a6ce1a86de80c3b08fb097bf610ba9ac6433d35d9ae89006eb91f0e69624d"
    );
    assert_eq!(gamma.created_at, 1_800_000_003_000);
    assert_eq!(gamma.last_used_at, 1_800_000_003_000);
    assert!(!gamma.busy);
    assert!(!gamma.possible_leftovers);
    assert!(gamma.last_message_ids.is_empty());
    assert_eq!(gamma.reused_count, 0);

    let beta = &records[1];
    assert_eq!(beta.key, ORACLE_BETA_KEY);
    assert_eq!(beta.variant, None);
    assert_eq!(beta.permission_profile, "default");
    assert_eq!(beta.tools_hash, "none");
    assert_eq!(beta.delivered_count, 3);
    assert_eq!(beta.created_at, 1_800_000_002_000);
    assert!(beta.possible_leftovers);
    assert_eq!(beta.last_message_ids, vec!["msg_b1"]);
    assert_eq!(beta.reused_count, 0);

    let alpha = &records[2];
    assert_eq!(alpha.key, "explicit-conversation");
    assert_eq!(alpha.session_id, "ses_alpha");
    assert_eq!(alpha.delivered_count, 3);
    assert_eq!(
        alpha.prefix_hash,
        "aef7531b1dede97a7d60609dd4869cd97515744c58dc4e3f5cf849cc229f2e4b"
    );
    assert_eq!(alpha.created_at, 1_800_000_000_000);
    assert_eq!(alpha.last_used_at, 1_800_000_001_000);
    assert!(!alpha.possible_leftovers);
    assert_eq!(alpha.last_message_ids, vec!["msg_a3"]);
    assert_eq!(alpha.reused_count, 1);
}

#[tokio::test]
async fn fixture_records_are_reusable_and_carry_leftover_metadata() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sessions.json"), FIXTURE).unwrap();
    let clock = ManualClock::new(1_800_000_004_000);
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );

    // Beta: derived key, delivered prefix is the plain conversation.
    let beta = AcquireInput {
        conversation_key: Some(ORACLE_BETA_KEY.to_string()),
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        variant: None,
        messages: vec![
            user_hello(),
            assistant_hi(),
            user_math(),
            assistant_four(),
            user("next"),
        ],
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        fresh: false,
        possible_leftovers: None,
        last_message_ids: None,
    };
    let result = sessions.acquire(&beta).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_beta"));
    assert!(result.possible_leftovers);
    assert_eq!(result.last_message_ids, vec!["msg_b1"]);
    assert_eq!(result.pending, vec![user("next")]);
    sessions
        .release(ORACLE_BETA_KEY, Some("ses_beta"), true)
        .await;

    // Gamma is the newest candidate under the explicit root.
    let mut gamma = alpha_input(vec![
        user_media(),
        assistant_hi(),
        user_math(),
        assistant("Other"),
        user("new branch turn"),
    ]);
    gamma.conversation_key = Some("explicit-conversation".to_string());
    let result = sessions.acquire(&gamma).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_gamma"));
    assert_eq!(result.pending, vec![user("new branch turn")]);
    assert!(result.last_message_ids.is_empty());

    // Alpha still serves the shorter prefix, with its own leftover id.
    let alpha = alpha_input(vec![
        user_media(),
        assistant_hi(),
        user_math(),
        user("new alpha turn"),
    ]);
    let result = sessions.acquire(&alpha).await;
    assert!(result.reused);
    assert_eq!(result.session_id.as_deref(), Some("ses_alpha"));
    assert_eq!(result.pending, vec![user("new alpha turn")]);
    assert!(!result.possible_leftovers);
    assert_eq!(result.last_message_ids, vec!["msg_a3"]);
}

#[tokio::test]
async fn fixture_is_ignored_for_a_foreign_fingerprint_or_unversioned_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sessions.json"), FIXTURE).unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "another-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(1_800_000_004_000).clock()),
            ..SessionStoreOptions::default()
        },
    );
    assert_eq!(sessions.list().await, Vec::new());
    assert_eq!(sessions.size().await, 0);

    // Unversioned bare map, as written before the envelope existed.
    let legacy_dir = tempfile::tempdir().unwrap();
    let payload: Value = serde_json::from_str(FIXTURE).unwrap();
    let bare = payload["records"].clone();
    write_sessions(legacy_dir.path(), &bare);
    let legacy_config = config_with(legacy_dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let legacy = store(legacy_config, &sink);
    assert_eq!(legacy.list().await, Vec::new());

    // Wrong version with matching fingerprint is ignored too.
    let wrong_dir = tempfile::tempdir().unwrap();
    let mut wrong = payload.clone();
    wrong["version"] = json!(2);
    write_sessions(wrong_dir.path(), &wrong);
    let wrong_config = config_with(wrong_dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let wrong_store = store(wrong_config, &sink);
    assert_eq!(wrong_store.list().await, Vec::new());
}

#[tokio::test]
async fn committing_the_fixture_scenario_reproduces_the_node_file_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::new(1_800_000_000_000);
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );

    let mut alpha = alpha_input(vec![user_media()]);
    alpha.possible_leftovers = Some(true);
    alpha.last_message_ids = Some(vec!["msg_a1".to_string(), "msg_a2".to_string()]);
    sessions
        .commit("explicit-conversation", "ses_alpha", &alpha)
        .await;

    clock.set(1_800_000_001_000);
    let mut alpha_second = alpha_input(media_conversation());
    alpha_second.possible_leftovers = Some(false);
    alpha_second.last_message_ids = Some(vec!["msg_a3".to_string()]);
    sessions
        .commit("explicit-conversation", "ses_alpha", &alpha_second)
        .await;

    clock.set(1_800_000_002_000);
    let mut beta = AcquireInput {
        conversation_key: None,
        canonical_model: "opencode/big-pickle".to_string(),
        agent: "build".to_string(),
        variant: None,
        messages: plain_conversation(),
        tools_hash: "none".to_string(),
        permission_profile: "default".to_string(),
        fresh: false,
        possible_leftovers: Some(true),
        last_message_ids: Some(vec!["msg_b1".to_string()]),
    };
    let beta_key = derive_key(&beta);
    assert_eq!(beta_key, ORACLE_BETA_KEY);
    beta.conversation_key = Some(beta_key.clone());
    sessions.commit(&beta_key, "ses_beta", &beta).await;

    clock.set(1_800_000_003_000);
    let mut gamma = alpha_input(vec![
        user_media(),
        assistant_hi(),
        user_math(),
        assistant("Other"),
    ]);
    gamma.possible_leftovers = Some(false);
    gamma.last_message_ids = Some(Vec::new());
    sessions
        .commit("explicit-conversation", "ses_gamma", &gamma)
        .await;

    sessions.stop().await;
    let written = std::fs::read_to_string(dir.path().join("sessions.json")).unwrap();
    assert_eq!(written, FIXTURE);
    let leftover_tmp: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".tmp"))
        .collect();
    assert!(
        leftover_tmp.is_empty(),
        "temporary files left behind: {leftover_tmp:?}"
    );
}

#[tokio::test]
async fn restored_fixture_round_trips_to_an_equivalent_envelope() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sessions.json"), FIXTURE).unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(1_800_000_004_000).clock()),
            ..SessionStoreOptions::default()
        },
    );
    assert_eq!(sessions.size().await, 3);
    sessions.stop().await;
    let written: Value = read_sessions(dir.path());
    let expected: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(written, expected);
    let names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["sessions.json".to_string()]);
}

#[tokio::test]
async fn same_instance_restores_but_a_restarted_instance_drops_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config_for = |instance: &str| {
        config_with(dir.path(), |config| {
            config.session_persist = true;
            config.instance_id = instance.to_string();
        })
    };
    let first = store(config_for("gateway-run-1"), &sink);
    let input = base_input(vec![user_hello()]);
    let acquired = first.acquire(&input).await;
    first.commit(&acquired.key, "ses_1", &input).await;
    first.stop().await;

    let same = store(config_for("gateway-run-1"), &sink);
    let ids: Vec<String> = same
        .list()
        .await
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert_eq!(ids, vec!["ses_1".to_string()]);
    same.stop().await;

    let restarted = store(config_for("gateway-run-2"), &sink);
    assert_eq!(restarted.list().await, Vec::new());
    let result = restarted
        .acquire(&base_input(vec![user_hello(), assistant_hi(), user_math()]))
        .await;
    assert!(!result.reused);
    assert_eq!(result.reason, AcquireReason::NoRecord);
}

#[tokio::test]
async fn restore_validates_records_recovers_last_used_and_rejects_fractional_counts() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_800_000_000_000i64;
    let base = json!({
        "model": "opencode/big-pickle",
        "agent": "build",
        "permissionProfile": "default",
        "toolsHash": "none",
        "prefixHash": "hash",
        "createdAt": now,
        "busy": false,
        "reusedCount": 0,
    });
    let record = |key: &str, session: &str, extra: Value| -> Value {
        let mut value = base.clone();
        value["key"] = json!(key);
        value["sessionId"] = json!(session);
        for (field, field_value) in extra.as_object().unwrap() {
            value[field] = field_value.clone();
        }
        value
    };
    write_sessions(
        dir.path(),
        &json!({
            "version": 1,
            "fingerprint": "fixture-instance",
            "records": {
                "k-valid:ses_valid": record("k-valid", "ses_valid", json!({"deliveredCount": 2, "lastUsedAt": now})),
                "k-recovered:ses_recovered": record("k-recovered", "ses_recovered", json!({"deliveredCount": 1})),
                "k-zero:ses_zero": record("k-zero", "ses_zero", json!({"deliveredCount": 0, "lastUsedAt": now})),
                "k-fraction:ses_fraction": record("k-fraction", "ses_fraction", json!({"deliveredCount": 1.5, "lastUsedAt": now})),
                "k-min:ses_min": record("k-min", "ses_min", json!({"deliveredCount": i64::MIN, "lastUsedAt": now})),
                "k-null:ses_null": Value::Null,
                "k-bad:ses_bad": record("k-bad", "ses_bad", json!({"deliveredCount": 1, "lastUsedAt": "yesterday"})),
            }
        }),
    );
    let sink = RecordingSink::default();
    let clock = ManualClock::new(now);
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(clock.clock()),
            ..SessionStoreOptions::default()
        },
    );
    let mut restored = sessions.list().await;
    restored.sort_by(|left, right| left.session_id.cmp(&right.session_id));
    let ids: Vec<&str> = restored
        .iter()
        .map(|record| record.session_id.as_str())
        .collect();
    assert_eq!(ids, vec!["ses_bad", "ses_recovered", "ses_valid"]);
    assert_eq!(sessions.size().await, 3);
    let recovered = restored
        .iter()
        .find(|record| record.session_id == "ses_recovered")
        .unwrap();
    assert_eq!(recovered.last_used_at, now);
    let bad = restored
        .iter()
        .find(|record| record.session_id == "ses_bad")
        .unwrap();
    assert_eq!(bad.last_used_at, now);

    // A record with no persisted lastUsedAt is still governed by the TTL.
    assert_eq!(sessions.sweep(Some(now + 3_600_000)).await, 3);
    assert_eq!(sessions.size().await, 0);
}

#[tokio::test]
async fn persisted_legacy_record_gets_unknown_sentinels_and_is_never_reused() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_800_000_000_000i64;
    let legacy_prefix = hash_messages(&[user_hello()]);
    write_sessions(
        dir.path(),
        &json!({
            "version": 1,
            "fingerprint": "fixture-instance",
            "records": {
                "k:ses_legacy": {
                    "key": "k",
                    "sessionId": "ses_legacy",
                    "model": "opencode/big-pickle",
                    "agent": "build",
                    "prefixHash": legacy_prefix,
                    "deliveredCount": 1,
                    "createdAt": now,
                    "lastUsedAt": now,
                    "busy": false,
                    "reusedCount": 0
                },
                "k2:ses_legacy_tools": {
                    "key": "k2",
                    "sessionId": "ses_legacy_tools",
                    "model": "opencode/big-pickle",
                    "agent": "build",
                    "permissionProfile": "default",
                    "prefixHash": legacy_prefix,
                    "deliveredCount": 1,
                    "createdAt": now,
                    "lastUsedAt": now,
                    "busy": false,
                    "reusedCount": 0
                }
            }
        }),
    );
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(now).clock()),
            ..SessionStoreOptions::default()
        },
    );
    let records = sessions.list().await;
    assert_eq!(records.len(), 2);
    let legacy = records
        .iter()
        .find(|record| record.session_id == "ses_legacy")
        .unwrap();
    assert_eq!(legacy.permission_profile, "unknown");
    assert_eq!(legacy.tools_hash, "unknown");
    assert!(!legacy.possible_leftovers);
    assert!(legacy.last_message_ids.is_empty());

    let mut input = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    input.conversation_key = Some("k".to_string());
    let result = sessions.acquire(&input).await;
    assert!(!result.reused);
    assert_eq!(result.reason, AcquireReason::PermissionProfileChanged);

    let mut tools_input = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    tools_input.conversation_key = Some("k2".to_string());
    let result = sessions.acquire(&tools_input).await;
    assert!(!result.reused);
    assert_eq!(result.reason, AcquireReason::ToolSetChanged);
}

#[tokio::test]
async fn expired_persisted_records_queue_eviction_until_the_handler_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_800_000_000_000i64;
    let old = now - 10_000;
    write_sessions(
        dir.path(),
        &json!({
            "version": 1,
            "fingerprint": "pinned-instance",
            "records": {
                "k:ses_expired": {
                    "key": "k",
                    "sessionId": "ses_expired",
                    "model": "m",
                    "agent": "build",
                    "permissionProfile": "default",
                    "toolsHash": "none",
                    "deliveredCount": 1,
                    "prefixHash": "abc",
                    "createdAt": old - 1_000,
                    "lastUsedAt": old,
                    "busy": false,
                    "reusedCount": 0
                }
            }
        }),
    );
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "pinned-instance".to_string();
        config.session_ttl_ms = 1_000;
        config.upstream_request_timeout_ms = 1_000;
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(now).clock()),
            ..SessionStoreOptions::default()
        },
    );
    assert_eq!(sessions.size().await, 0);
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    assert_eq!(*evicted.lock().unwrap(), vec!["ses_expired".to_string()]);
    wait_for_deleted(&sink, &["ses_expired"]).await;
}

#[tokio::test]
async fn load_time_trim_queues_evictions_for_a_later_handler() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_800_000_000_000i64;
    let record = |key: &str, session: &str, at: i64| -> Value {
        json!({
            "key": key,
            "sessionId": session,
            "model": "opencode/big-pickle",
            "agent": "build",
            "permissionProfile": "default",
            "toolsHash": "none",
            "prefixHash": hash_messages(&[user_hello()]),
            "deliveredCount": 1,
            "createdAt": at,
            "lastUsedAt": at,
            "busy": false,
            "reusedCount": 0
        })
    };
    write_sessions(
        dir.path(),
        &json!({
            "version": 1,
            "fingerprint": "fixture-instance",
            "records": {
                "k-1:ses_old": record("k-1", "ses_old", now),
                "k-2:ses_keep": record("k-2", "ses_keep", now + 1)
            }
        }),
    );
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
        config.session_max_entries = 1;
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            now: Some(ManualClock::new(now + 2).clock()),
            ..SessionStoreOptions::default()
        },
    );
    assert_eq!(sessions.size().await, 1);
    assert_eq!(sessions.list().await[0].session_id, "ses_keep");
    let evicted = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = evicted.clone();
    sessions.on_evict(move |session_id| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session_id.to_string());
    });
    let evicted = evicted.lock().unwrap().clone();
    assert_eq!(evicted.len(), 1);
    assert!(evicted[0].starts_with("ses_"));
    wait_for_deleted(&sink, &["ses_old"]).await;
}

#[tokio::test]
async fn corrupt_unexpected_and_wrong_version_files_are_preserved_while_foreign_v1_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = logs.clone();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "fixture-instance".to_string();
        config.log_level = LogLevel::Info;
    });
    let logger = Logger::with_sink(&config, move |line| {
        captured
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(line.to_string());
    });
    let sink = RecordingSink::default();
    let target = dir.path().join("sessions.json");
    let input = base_input(vec![user("hello")]);

    let corrupt = b"{not json".to_vec();
    std::fs::write(&target, &corrupt).unwrap();
    let sessions = SessionStore::new(
        config.clone(),
        sink.clone(),
        create_metrics(false),
        logger.clone(),
    );
    assert_eq!(sessions.size().await, 0);
    sessions.commit("key", "ses_new", &input).await;
    sessions.stop().await;
    assert_eq!(
        std::fs::read(&target).unwrap(),
        corrupt,
        "corrupt sessions file must be preserved across mutation and stop"
    );
    let corrupt_logs = logs.lock().unwrap().join("\n");
    assert!(corrupt_logs
        .contains("persisted sessions file is corrupt; preserving it and disabling persistence"));
    assert!(!corrupt_logs.contains("another gateway instance"));

    let unexpected_bytes = b"\"unexpected\"".to_vec();
    std::fs::write(&target, &unexpected_bytes).unwrap();
    let unexpected = SessionStore::new(
        config.clone(),
        sink.clone(),
        create_metrics(false),
        logger.clone(),
    );
    assert_eq!(unexpected.size().await, 0);
    unexpected.commit("key", "ses_new", &input).await;
    unexpected.stop().await;
    assert_eq!(std::fs::read(&target).unwrap(), unexpected_bytes);
    assert!(logs.lock().unwrap().join("\n").contains(
        "persisted sessions file has an unexpected shape; preserving it and disabling persistence"
    ));

    // A wrong version is not a foreign fingerprint: it must never be reported
    // as another gateway instance and its bytes must stay untouched.
    let wrong = json!({"version": 2, "fingerprint": "fixture-instance", "records": {}});
    let wrong_bytes = serde_json::to_vec(&wrong).unwrap();
    std::fs::write(&target, &wrong_bytes).unwrap();
    let wrong_store = SessionStore::new(
        config.clone(),
        sink.clone(),
        create_metrics(false),
        logger.clone(),
    );
    assert_eq!(wrong_store.size().await, 0);
    wrong_store.commit("key", "ses_new", &input).await;
    wrong_store.stop().await;
    assert_eq!(std::fs::read(&target).unwrap(), wrong_bytes);
    let wrong_logs = logs.lock().unwrap().join("\n");
    assert!(wrong_logs.contains("persisted sessions file has an unsupported version; preserving it and disabling persistence"));
    assert!(!wrong_logs.contains("another gateway instance"));

    // A foreign fingerprint is only replaceable when the envelope is a valid
    // v1 shape with a records container.
    for malformed_foreign in [
        json!({"version": 1, "fingerprint": "elsewhere"}),
        json!({"version": 1, "fingerprint": "elsewhere", "records": 5}),
    ] {
        let bytes = serde_json::to_vec(&malformed_foreign).unwrap();
        std::fs::write(&target, &bytes).unwrap();
        let preserved = SessionStore::new(
            config.clone(),
            sink.clone(),
            create_metrics(false),
            logger.clone(),
        );
        assert_eq!(preserved.size().await, 0);
        preserved.commit("key", "ses_new", &input).await;
        preserved.stop().await;
        assert_eq!(
            std::fs::read(&target).unwrap(),
            bytes,
            "malformed foreign envelope must be preserved, not overwritten"
        );
    }
    assert!(logs.lock().unwrap().join("\n").contains(
        "persisted sessions file has an unexpected shape; preserving it and disabling persistence"
    ));

    // A valid v1 file from another fingerprint keeps the existing replacement
    // behavior for the pid-scoped default instance id.
    let foreign = json!({"version": 1, "fingerprint": "elsewhere", "records": {}});
    write_sessions(dir.path(), &foreign);
    let ignored = SessionStore::new(config, sink, create_metrics(false), logger);
    assert_eq!(ignored.size().await, 0);
    ignored.commit("key", "ses_foreign_replaced", &input).await;
    ignored.stop().await;
    let all_logs = logs.lock().unwrap().join("\n");
    assert!(all_logs.contains("ignoring sticky sessions persisted by another gateway instance"));
    assert!(all_logs.contains("\"persistedBy\":\"elsewhere\""));
    let replaced: Value = serde_json::from_str(&std::fs::read_to_string(&target).unwrap()).unwrap();
    assert_eq!(replaced["version"], json!(1));
    assert_eq!(replaced["fingerprint"], json!("fixture-instance"));
    assert!(replaced["records"]
        .as_object()
        .unwrap()
        .contains_key("key:ses_foreign_replaced"));
}

#[tokio::test]
async fn persistence_is_debounced_from_the_first_mutation_and_flushes_on_stop() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "debounce-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            save_debounce_ms: Some(200),
            ..SessionStoreOptions::default()
        },
    );
    let target = dir.path().join("sessions.json");
    for index in 0..20 {
        sessions
            .commit(
                &format!("key-{index}"),
                &format!("ses_{index}"),
                &base_input(vec![user(&format!("message {index}"))]),
            )
            .await;
    }
    assert!(!target.exists(), "debounced write must not be synchronous");
    let appeared = wait_for(|| target.exists()).await;
    assert!(appeared, "debounced write never happened");
    let written: Value = read_sessions(dir.path());
    assert_eq!(written["records"].as_object().unwrap().len(), 20);
    assert_eq!(written["version"], json!(1));
    assert_eq!(written["fingerprint"], json!("debounce-instance"));

    // A pending debounce is flushed synchronously by stop().
    let stop_dir = tempfile::tempdir().unwrap();
    let stop_config = config_with(stop_dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "stop-instance".to_string();
    });
    let stopping = store_with_options(
        stop_config,
        &sink,
        SessionStoreOptions {
            save_debounce_ms: Some(60_000),
            ..SessionStoreOptions::default()
        },
    );
    stopping
        .commit("k", "ses_stop", &base_input(vec![user_hello()]))
        .await;
    assert!(!stop_dir.path().join("sessions.json").exists());
    stopping.stop().await;
    let written = read_sessions(stop_dir.path());
    assert_eq!(written["records"].as_object().unwrap().len(), 1);
}

#[tokio::test]
async fn persisted_file_is_written_atomically_without_temporary_leftovers() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "atomic-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            save_debounce_ms: Some(60_000),
            ..SessionStoreOptions::default()
        },
    );
    sessions
        .commit("k", "ses_atomic", &base_input(vec![user_hello()]))
        .await;
    sessions.stop().await;
    let names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["sessions.json".to_string()]);
    let written = read_sessions(dir.path());
    assert_eq!(
        written["records"]["k:ses_atomic"]["sessionId"],
        json!("ses_atomic")
    );
    assert_eq!(written["records"]["k:ses_atomic"]["busy"], json!(false));
}

#[tokio::test]
async fn persisted_busy_flag_is_cleared_on_save() {
    let dir = tempfile::tempdir().unwrap();
    let sink = RecordingSink::default();
    let config = config_with(dir.path(), |config| {
        config.session_persist = true;
        config.instance_id = "busy-instance".to_string();
    });
    let sessions = store_with_options(
        config,
        &sink,
        SessionStoreOptions {
            save_debounce_ms: Some(60_000),
            ..SessionStoreOptions::default()
        },
    );
    let first = base_input(vec![user_hello()]);
    sessions.commit("k", "ses_busy", &first).await;
    let mut next = base_input(vec![user_hello(), assistant_hi(), user_math()]);
    next.conversation_key = Some("k".to_string());
    let acquired = sessions.acquire(&next).await;
    assert!(acquired.reused);
    assert!(sessions.list().await[0].busy);
    sessions.stop().await;
    let written = read_sessions(dir.path());
    assert_eq!(written["records"]["k:ses_busy"]["busy"], json!(false));
}

#[tokio::test]
async fn list_records_serialize_with_the_oracle_camel_case_field_names() {
    let record = SessionRecord {
        key: "k".to_string(),
        session_id: "ses_1".to_string(),
        model: "m".to_string(),
        agent: "build".to_string(),
        variant: None,
        permission_profile: "default".to_string(),
        tools_hash: "none".to_string(),
        delivered_count: 1,
        prefix_hash: "hash".to_string(),
        created_at: 10,
        last_used_at: 20,
        busy: false,
        possible_leftovers: true,
        last_message_ids: vec!["msg_1".to_string()],
        reused_count: 2,
    };
    let value = serde_json::to_value(&record).unwrap();
    let object = value.as_object().unwrap();
    let keys: Vec<&str> = object.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec![
            "key",
            "sessionId",
            "model",
            "agent",
            "permissionProfile",
            "toolsHash",
            "deliveredCount",
            "prefixHash",
            "createdAt",
            "lastUsedAt",
            "busy",
            "possibleLeftovers",
            "lastMessageIds",
            "reusedCount"
        ]
    );
    assert!(object.get("variant").is_none());
    let round_trip: SessionRecord = serde_json::from_value(value).unwrap();
    assert_eq!(round_trip, record);
}

#[test]
fn acquire_reason_vocabulary_matches_the_metrics_label_set() {
    let labels: Vec<&str> = [
        AcquireReason::CacheDisabled,
        AcquireReason::EmptyConversation,
        AcquireReason::ForcedFresh,
        AcquireReason::NoRecord,
        AcquireReason::PrefixMatch,
        AcquireReason::SessionBusy,
        AcquireReason::ModelOrAgentChanged,
        AcquireReason::PermissionProfileChanged,
        AcquireReason::ToolSetChanged,
        AcquireReason::ConversationShrank,
        AcquireReason::PrefixMismatch,
    ]
    .iter()
    .map(|reason| reason.as_str())
    .collect();
    assert_eq!(
        labels,
        vec![
            "cache-disabled",
            "empty-conversation",
            "forced-fresh",
            "no-record",
            "prefix-match",
            "session-busy",
            "model-or-agent-changed",
            "permission-profile-changed",
            "tool-set-changed",
            "conversation-shrank",
            "prefix-mismatch"
        ]
    );
}

// ------------------------------------------------------------------ TurnRegistry ---

fn turn_input(surface: &str, model: &str, stream: bool) -> RegisterTurnInput {
    RegisterTurnInput {
        request_id: None,
        surface: surface.to_string(),
        model: model.to_string(),
        stream,
    }
}

#[test]
fn turn_registry_registers_active_turns_with_generated_ids_and_preparing_phase() {
    let clock = ManualClock::new(1_800_000_000_123);
    let registry = TurnRegistry::with_clock(clock.clock());
    let registered = registry.register(RegisterTurnInput {
        request_id: Some("req-1".to_string()),
        surface: "openai.chat".to_string(),
        model: "opencode/model".to_string(),
        stream: true,
    });
    assert!(registered.turn_id.starts_with("turn_"));
    let suffix = registered.turn_id.trim_start_matches("turn_");
    assert_eq!(suffix.len(), 32);
    assert!(suffix
        .chars()
        .all(|character| character.is_ascii_hexdigit()));
    assert!(!registered.signal.is_cancelled());
    assert_eq!(registry.size(), 1);
    let listed = registry.list(TurnListFilter::default());
    assert_eq!(listed.len(), 1);
    let info = &listed[0];
    assert_eq!(info.turn_id, registered.turn_id);
    assert_eq!(info.request_id.as_deref(), Some("req-1"));
    assert_eq!(info.surface, "openai.chat");
    assert_eq!(info.model, "opencode/model");
    assert!(info.stream);
    assert_eq!(info.session_id, None);
    assert_eq!(info.phase, TurnPhase::Preparing);
    assert_eq!(info.started_at, "2027-01-15T08:00:00.123Z");
    assert_eq!(info.started_at_ms, 1_800_000_000_123);
    assert!(!info.cancelled_by_operator);
    assert!(!registry.was_cancelled_by_operator(&registered.turn_id));

    let anonymous = registry.register(turn_input("anthropic.messages", "m", false));
    let listed = registry.list(TurnListFilter::default());
    let anonymous_info = listed
        .iter()
        .find(|info| info.turn_id == anonymous.turn_id)
        .unwrap();
    assert_eq!(anonymous_info.request_id, None);
    assert_eq!(anonymous_info.session_id, None);
    assert_ne!(anonymous.turn_id, registered.turn_id);
}

#[test]
fn turn_registry_update_patches_known_fields_and_ignores_unknown_ids() {
    let clock = ManualClock::new(1_800_000_000_000);
    let registry = TurnRegistry::with_clock(clock.clock());
    let registered = registry.register(turn_input("openai.chat", "m", false));
    registry.update(
        &registered.turn_id,
        TurnPatch {
            model: Some("other".to_string()),
            session_id: Some("ses_1".to_string()),
            phase: Some(TurnPhase::Running),
        },
    );
    let info = registry.list(TurnListFilter::default())[0].clone();
    assert_eq!(info.model, "other");
    assert_eq!(info.session_id.as_deref(), Some("ses_1"));
    assert_eq!(info.phase, TurnPhase::Running);

    registry.update(
        "turn_missing",
        TurnPatch {
            model: Some("ignored".to_string()),
            ..TurnPatch::default()
        },
    );
    // A partial patch leaves unset fields untouched.
    registry.update(
        &registered.turn_id,
        TurnPatch {
            phase: Some(TurnPhase::Preparing),
            ..TurnPatch::default()
        },
    );
    let info = &registry.list(TurnListFilter::default())[0];
    assert_eq!(info.model, "other");
    assert_eq!(info.session_id.as_deref(), Some("ses_1"));
    assert_eq!(info.phase, TurnPhase::Preparing);
    assert_eq!(registry.size(), 1);
}

#[test]
fn turn_registry_cancel_is_targeted_and_idempotent() {
    let registry = TurnRegistry::new();
    let first = registry.register(turn_input("openai.chat", "m", false));
    let second = registry.register(turn_input("openai.chat", "m", true));
    assert!(registry.cancel(&first.turn_id));
    assert!(first.signal.is_cancelled());
    assert!(!second.signal.is_cancelled());
    assert!(registry.was_cancelled_by_operator(&first.turn_id));
    assert!(!registry.was_cancelled_by_operator(&second.turn_id));
    // Re-cancelling an existing turn reports true and does not resurrect it.
    assert!(registry.cancel(&first.turn_id));
    assert!(!registry.cancel("turn_missing"));
    let reason = registry.cancellation_reason(&first.turn_id).unwrap();
    assert_eq!(reason.status, 503);
    assert_eq!(reason.code, "request_cancelled");
    assert_eq!(reason.message, "The request was cancelled by an operator.");
    assert!(registry.cancellation_reason(&second.turn_id).is_none());
    registry.remove(&first.turn_id);
    assert!(!registry.was_cancelled_by_operator(&first.turn_id));
    assert!(registry.cancellation_reason(&first.turn_id).is_none());
    assert_eq!(registry.size(), 1);
}

#[test]
fn turn_registry_cancels_by_request_id_and_finds_the_earliest_match() {
    let clock = ManualClock::new(1_800_000_000_000);
    let registry = TurnRegistry::with_clock(clock.clock());
    let first = registry.register(RegisterTurnInput {
        request_id: Some("req-1".to_string()),
        ..turn_input("openai.chat", "m", false)
    });
    clock.set(1_800_000_000_100);
    let second = registry.register(RegisterTurnInput {
        request_id: Some("req-1".to_string()),
        ..turn_input("anthropic.messages", "m", true)
    });
    clock.set(1_800_000_000_200);
    let other = registry.register(RegisterTurnInput {
        request_id: Some("req-2".to_string()),
        ..turn_input("openai.chat", "m", false)
    });
    let anonymous = registry.register(turn_input("openai.chat", "m", false));

    let filtered = registry.list(TurnListFilter {
        request_id: Some("req-1".to_string()),
    });
    assert_eq!(
        filtered
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec![first.turn_id.as_str(), second.turn_id.as_str()]
    );
    assert!(registry
        .list(TurnListFilter {
            request_id: Some("missing".to_string())
        })
        .is_empty());
    assert_eq!(registry.list(TurnListFilter::default()).len(), 4);
    let found = registry.find_by_request_id("req-1").unwrap();
    assert_eq!(found.turn_id, first.turn_id);
    assert_eq!(found.surface, "openai.chat");
    assert!(!found.cancelled_by_operator);
    assert!(registry.find_by_request_id("missing").is_none());

    assert_eq!(registry.cancel_by_request_id("req-1"), 2);
    assert!(first.signal.is_cancelled());
    assert!(second.signal.is_cancelled());
    assert!(!other.signal.is_cancelled());
    assert!(!anonymous.signal.is_cancelled());
    assert!(registry
        .list(TurnListFilter {
            request_id: Some("req-1".to_string())
        })
        .iter()
        .all(|turn| turn.cancelled_by_operator));
    assert_eq!(registry.cancel_by_request_id("req-1"), 2);
    assert_eq!(registry.cancel_by_request_id("missing"), 0);
    let snapshot = serde_json::to_value(
        &registry.list(TurnListFilter {
            request_id: Some("req-1".to_string()),
        })[0],
    )
    .unwrap();
    assert!(snapshot.get("controller").is_none());
    assert!(snapshot.get("signal").is_none());
    assert_eq!(snapshot["cancelledByOperator"], json!(true));
}

#[test]
fn turn_registry_cancel_all_reports_every_active_turn_and_removal_empties_it() {
    let registry = TurnRegistry::new();
    let turns = vec![
        registry.register(RegisterTurnInput {
            request_id: Some("a".to_string()),
            ..turn_input("openai.chat", "m", false)
        }),
        registry.register(RegisterTurnInput {
            request_id: Some("b".to_string()),
            ..turn_input("openai.chat", "m", true)
        }),
        registry.register(turn_input("openai.chat", "m", false)),
    ];
    assert_eq!(registry.cancel_all(), 3);
    assert!(turns.iter().all(|turn| turn.signal.is_cancelled()));
    assert!(registry
        .list(TurnListFilter::default())
        .iter()
        .all(|turn| turn.cancelled_by_operator));
    assert_eq!(registry.cancel_all(), 3);
    assert_eq!(registry.size(), 3);
    for turn in &turns {
        registry.remove(&turn.turn_id);
    }
    assert_eq!(registry.cancel_all(), 0);
    assert_eq!(registry.size(), 0);
}

#[test]
fn turn_registry_lists_in_start_order_and_serializes_the_admin_shape() {
    let clock = ManualClock::new(1_800_000_000_000);
    let registry = TurnRegistry::with_clock(clock.clock());
    let first = registry.register(turn_input("openai.chat", "m", false));
    let second = registry.register(turn_input("openai.chat", "m", false));
    clock.set(1_800_000_000_050);
    let third = registry.register(turn_input("openai.chat", "m", true));
    let listed = registry.list(TurnListFilter::default());
    let ids: Vec<&str> = listed.iter().map(|turn| turn.turn_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![
            first.turn_id.as_str(),
            second.turn_id.as_str(),
            third.turn_id.as_str()
        ]
    );
    let snapshot = serde_json::to_value(&listed[0]).unwrap();
    assert_eq!(
        snapshot,
        json!({
            "turnId": first.turn_id,
            "requestId": null,
            "surface": "openai.chat",
            "model": "m",
            "stream": false,
            "sessionId": null,
            "phase": "preparing",
            "startedAt": "2027-01-15T08:00:00.000Z",
            "startedAtMs": 1_800_000_000_000i64,
            "cancelledByOperator": false
        })
    );
}

#[test]
fn turn_registry_cancellation_error_matches_the_operator_envelope() {
    let error = operator_cancellation_error();
    assert_eq!(error.status, 503);
    assert_eq!(error.kind.as_str(), "upstream_error");
    assert_eq!(error.code, "request_cancelled");
    assert_eq!(error.message, "The request was cancelled by an operator.");
}

#[test]
fn active_turn_info_serializes_camel_case_with_optional_ids() {
    let info = ActiveTurnInfo {
        turn_id: "turn_abc".to_string(),
        request_id: Some("req".to_string()),
        surface: "openai.responses".to_string(),
        model: "m".to_string(),
        stream: true,
        session_id: Some("ses_1".to_string()),
        phase: TurnPhase::Running,
        started_at: "2027-01-15T08:00:00.000Z".to_string(),
        started_at_ms: 10,
        cancelled_by_operator: true,
    };
    let value = serde_json::to_value(&info).unwrap();
    assert_eq!(
        value,
        json!({
            "turnId": "turn_abc",
            "requestId": "req",
            "surface": "openai.responses",
            "model": "m",
            "stream": true,
            "sessionId": "ses_1",
            "phase": "running",
            "startedAt": "2027-01-15T08:00:00.000Z",
            "startedAtMs": 10,
            "cancelledByOperator": true
        })
    );
    let back: ActiveTurnInfo = serde_json::from_value(value).unwrap();
    assert_eq!(back, info);
}
