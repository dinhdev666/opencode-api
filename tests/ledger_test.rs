//! Bounded usage and cost ledger.
//!
//! Ports the oracle coverage from `test/features-policy-usage.test.ts` (F-02),
//! `test/observability-round10.test.ts` (F-03), and
//! `test/audit-platform.test.ts` (B-28), plus the bounded bucket and atomic
//! persistence edge cases from `src/usage/ledger.ts`. No network or Node process
//! is needed; files live in throwaway temp directories.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use opencode_api::config::{credential_fingerprint, load_config_from, Config, LogLevel};
use opencode_api::logger::Logger;
use opencode_api::types::Usage;
use opencode_api::usage::{
    LedgerOutcome, UsageClock, UsageEntry, UsageLedger, UsageLedgerOptions,
    UsageLedgerSnapshotOptions, UsageTotals, MAX_KEY_BUCKETS, MAX_MODEL_BUCKETS, OVERFLOW_BUCKET,
    USAGE_LEDGER_MAX_FILE_BYTES, USAGE_LEDGER_MAX_RECENT_ENTRIES,
};

const KEY_A: &str = "key:aaaaaaaaaaaaaaaa";
const KEY_B: &str = "key:bbbbbbbbbbbbbbbb";
const FIXTURE: &str = include_str!("fixtures/usage-ledger-v1.jsonl");

#[derive(Clone)]
struct ManualClock {
    value: Arc<AtomicI64>,
}

impl ManualClock {
    fn new(milliseconds: i64) -> Self {
        Self {
            value: Arc::new(AtomicI64::new(milliseconds)),
        }
    }

    fn set(&self, milliseconds: i64) {
        self.value.store(milliseconds, Ordering::SeqCst);
    }

    fn clock(&self) -> UsageClock {
        let value = self.value.clone();
        Arc::new(move || value.load(Ordering::SeqCst))
    }
}

fn usage_of(
    input_tokens: u64,
    output_tokens: u64,
    reasoning_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
) -> Usage {
    Usage {
        input_tokens,
        output_tokens,
        reasoning_tokens,
        cache_read_tokens,
        cache_write_tokens,
        total_tokens: input_tokens + output_tokens + reasoning_tokens,
    }
}

#[allow(clippy::too_many_arguments)]
fn totals(
    turns: u64,
    succeeded: u64,
    failed: u64,
    cancelled: u64,
    input_tokens: u64,
    output_tokens: u64,
    reasoning_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
    cost: f64,
    cost_reported_turns: u64,
) -> UsageTotals {
    UsageTotals {
        turns,
        succeeded,
        failed,
        cancelled,
        input_tokens,
        output_tokens,
        reasoning_tokens,
        cache_read_tokens,
        cache_write_tokens,
        cost,
        cost_reported_turns,
    }
}

/// The five F-02 oracle entries, in recording order.
fn bounded_entry(index: usize) -> UsageEntry {
    let table = [
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "model-a")
            .with_usage(usage_of(10, 5, 0, 0, 0))
            .with_cost(0.1),
        UsageEntry::new(LedgerOutcome::Failed, KEY_A, "openai.chat", "model-b")
            .with_usage(usage_of(20, 0, 2, 0, 0)),
        UsageEntry::new(
            LedgerOutcome::Cancelled,
            KEY_B,
            "anthropic.messages",
            "model-a",
        )
        .with_usage(usage_of(3, 4, 1, 2, 1)),
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "model-a")
            .with_usage(usage_of(7, 3, 1, 0, 0))
            .with_cost(0.25),
        UsageEntry::new(LedgerOutcome::Success, KEY_B, "openai.responses", "model-b")
            .with_usage(usage_of(1, 1, 0, 0, 0))
            .with_cost(0.0),
    ];
    table[index].clone()
}

fn memory_ledger(clock: &ManualClock, max_recent_entries: Option<usize>) -> UsageLedger {
    UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        max_recent_entries,
        persist_path: None,
        max_file_bytes: None,
        logger: None,
    })
}

fn config_for(path: Option<PathBuf>) -> Config {
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, &std::env::temp_dir(), false, |_| {})
        .expect("load test configuration");
    config.log_level = LogLevel::Trace;
    config.log_pretty = false;
    config.usage_ledger_path = path;
    config
}

fn log_lines() -> (Arc<Mutex<Vec<String>>>, Logger, Config) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let config = config_for(None);
    let sink = lines.clone();
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock().expect("log sink").push(line.to_string());
    });
    (lines, logger, config)
}

fn temp_file(dir: &tempfile::TempDir, name: &str) -> PathBuf {
    dir.path().join(name)
}

fn temp_names(dir: &std::path::Path) -> Vec<String> {
    fs::read_dir(dir)
        .expect("read temp directory")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

// ---------------------------------------------------------- totals / shape ---

#[test]
fn records_totals_breakdowns_and_recent_with_node_field_names() {
    let clock = ManualClock::new(1_000);
    let ledger = memory_ledger(&clock, None);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "model-a")
            .with_usage(usage_of(10, 5, 2, 3, 4))
            .with_cost(0.1),
    );
    clock.set(2_000);
    ledger.record(
        UsageEntry::new(
            LedgerOutcome::Failed,
            KEY_B,
            "anthropic.messages",
            "model-b",
        )
        .with_usage(usage_of(20, 0, 1, 0, 0)),
    );
    clock.set(3_000);
    ledger.record(
        UsageEntry::new(
            LedgerOutcome::Cancelled,
            KEY_A,
            "openai.responses",
            "model-a",
        )
        .with_usage(usage_of(3, 4, 1, 2, 1))
        .with_cost(0.0),
    );

    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.started_at_ms, 1_000);
    assert_eq!(snapshot.started_at, "1970-01-01T00:00:01.000Z");
    assert_eq!(snapshot.totals, totals(3, 1, 1, 1, 33, 9, 4, 5, 5, 0.1, 2));
    assert_eq!(
        snapshot.by_model.get("model-a"),
        Some(&totals(2, 1, 0, 1, 13, 9, 3, 5, 5, 0.1, 2))
    );
    assert_eq!(
        snapshot.by_model.get("model-b"),
        Some(&totals(1, 0, 1, 0, 20, 0, 1, 0, 0, 0.0, 0))
    );
    assert_eq!(
        snapshot.by_surface.get("openai.chat"),
        Some(&totals(1, 1, 0, 0, 10, 5, 2, 3, 4, 0.1, 1))
    );
    assert_eq!(
        snapshot.by_surface.get("anthropic.messages"),
        Some(&totals(1, 0, 1, 0, 20, 0, 1, 0, 0, 0.0, 0))
    );
    assert_eq!(
        snapshot.by_surface.get("openai.responses"),
        Some(&totals(1, 0, 0, 1, 3, 4, 1, 2, 1, 0.0, 1))
    );
    assert_eq!(
        snapshot.by_key.get(KEY_A),
        Some(&totals(2, 1, 0, 1, 13, 9, 3, 5, 5, 0.1, 2))
    );
    assert_eq!(
        snapshot.by_key.get(KEY_B),
        Some(&totals(1, 0, 1, 0, 20, 0, 1, 0, 0, 0.0, 0))
    );
    assert_eq!(snapshot.by_model.len(), 2);
    assert_eq!(snapshot.by_surface.len(), 3);
    assert_eq!(snapshot.by_key.len(), 2);

    assert_eq!(snapshot.recent.len(), 3);
    assert_eq!(snapshot.recent[0].at_ms, 1_000);
    assert_eq!(snapshot.recent[0].at, "1970-01-01T00:00:01.000Z");
    assert_eq!(snapshot.recent[0].outcome, LedgerOutcome::Success);
    assert_eq!(snapshot.recent[0].key_fingerprint, KEY_A);
    assert_eq!(snapshot.recent[0].surface, "openai.chat");
    assert_eq!(snapshot.recent[0].model, "model-a");
    assert_eq!(snapshot.recent[0].usage, Some(usage_of(10, 5, 2, 3, 4)));
    assert_eq!(snapshot.recent[0].cost, Some(0.1));
    assert_eq!(snapshot.recent[1].usage, Some(usage_of(20, 0, 1, 0, 0)));
    assert_eq!(snapshot.recent[1].cost, None);
    assert_eq!(snapshot.recent[2].cost, Some(0.0));
    assert!(snapshot.window.is_none());

    let value = serde_json::to_value(&snapshot).expect("snapshot JSON");
    assert_eq!(value["startedAt"], "1970-01-01T00:00:01.000Z");
    assert_eq!(value["startedAtMs"], 1_000);
    assert_eq!(
        value["totals"],
        serde_json::json!({
            "turns": 3,
            "succeeded": 1,
            "failed": 1,
            "cancelled": 1,
            "inputTokens": 33,
            "outputTokens": 9,
            "reasoningTokens": 4,
            "cacheReadTokens": 5,
            "cacheWriteTokens": 5,
            "cost": 0.1,
            "costReportedTurns": 2,
        })
    );
    assert_eq!(value["byKey"][KEY_A]["turns"], 2);
    assert_eq!(value["byModel"]["model-a"]["costReportedTurns"], 2);
    assert_eq!(
        value["bySurface"]["openai.responses"]["cacheWriteTokens"],
        1
    );
    assert_eq!(
        value["recent"][0]["usage"],
        serde_json::json!({
            "inputTokens": 10,
            "outputTokens": 5,
            "reasoningTokens": 2,
            "cacheReadTokens": 3,
            "cacheWriteTokens": 4,
            "totalTokens": 17,
        })
    );
    assert_eq!(value["recent"][1]["cost"], serde_json::Value::Null);
    assert!(value["recent"][1].get("cost").is_none());
    assert!(value["recent"][0].get("cost").is_some());
    assert!(value.get("window").is_none());
}

#[test]
fn serializes_snapshot_in_node_field_order_and_integer_cost_spelling() {
    let clock = ManualClock::new(1_000);
    let ledger = memory_ledger(&clock, None);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, "k", "s", "m")
            .with_usage(usage_of(7, 3, 1, 2, 0))
            .with_cost(0.5),
    );

    let totals_json = concat!(
        r#"{"turns":1,"succeeded":1,"failed":0,"cancelled":0,"inputTokens":7,"#,
        r#""outputTokens":3,"reasoningTokens":1,"cacheReadTokens":2,"cacheWriteTokens":0,"#,
        r#""cost":0.5,"costReportedTurns":1}"#
    );
    let expected = format!(
        concat!(
            r#"{{"startedAt":"1970-01-01T00:00:01.000Z","startedAtMs":1000,"totals":{totals},"#,
            r#""byModel":{{"m":{totals}}},"bySurface":{{"s":{totals}}},"byKey":{{"k":{totals}}},"#,
            r#""recent":[{{"outcome":"success","keyFingerprint":"k","surface":"s","model":"m","#,
            r#""usage":{{"inputTokens":7,"outputTokens":3,"reasoningTokens":1,"cacheReadTokens":2,"#,
            r#""cacheWriteTokens":0,"totalTokens":11}},"cost":0.5,"at":"1970-01-01T00:00:01.000Z","#,
            r#""atMs":1000}}]}}"#
        ),
        totals = totals_json
    );
    assert_eq!(
        serde_json::to_string(&ledger.snapshot()).expect("snapshot JSON"),
        expected
    );

    // A zero cost is a reported cost and keeps JS's integer spelling.
    let zero = memory_ledger(&clock, None);
    zero.record(UsageEntry::new(LedgerOutcome::Success, "k", "s", "m").with_cost(0.0));
    let value = serde_json::to_value(zero.snapshot()).expect("snapshot JSON");
    assert_eq!(value["totals"]["cost"], serde_json::json!(0));
    assert_eq!(value["totals"]["costReportedTurns"], 1);
    assert_eq!(value["recent"][0]["cost"], serde_json::json!(0));
}

#[test]
fn tracks_reported_zero_cost_separately_from_absent_and_invalid_cost() {
    let clock = ManualClock::new(5_000);
    let ledger = memory_ledger(&clock, None);
    let model = "opencode/big-pickle";
    ledger.record(UsageEntry::new(
        LedgerOutcome::Success,
        "k",
        "openai-chat",
        model,
    ));
    ledger
        .record(UsageEntry::new(LedgerOutcome::Success, "k", "openai-chat", model).with_cost(0.0));
    ledger
        .record(UsageEntry::new(LedgerOutcome::Success, "k", "openai-chat", model).with_cost(0.25));
    ledger
        .record(UsageEntry::new(LedgerOutcome::Success, "k", "openai-chat", model).with_cost(-1.0));
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, "k", "openai-chat", model).with_cost(f64::NAN),
    );

    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 5);
    assert_eq!(snapshot.totals.cost, 0.25);
    assert_eq!(snapshot.totals.cost_reported_turns, 2);
    for bucket in [
        snapshot.by_model.get(model),
        snapshot.by_surface.get("openai-chat"),
        snapshot.by_key.get("k"),
    ] {
        let bucket = bucket.expect("bucket exists");
        assert_eq!(bucket.cost, 0.25);
        assert_eq!(bucket.cost_reported_turns, 2);
    }
    assert_eq!(snapshot.recent.len(), 5);
    assert_eq!(snapshot.recent[0].cost, None);
    assert_eq!(snapshot.recent[1].cost, Some(0.0));
    assert_eq!(snapshot.recent[2].cost, Some(0.25));
    assert_eq!(snapshot.recent[3].cost, None);
    assert_eq!(snapshot.recent[4].cost, None);

    let value = serde_json::to_value(&snapshot).expect("snapshot JSON");
    assert_eq!(value["recent"][0]["cost"], serde_json::Value::Null);
    assert!(value["recent"][0].get("cost").is_none());
    assert_eq!(value["recent"][1]["cost"], serde_json::json!(0));
    assert_eq!(value["recent"][2]["cost"], serde_json::json!(0.25));
    assert!(value["recent"][3].get("cost").is_none());
    assert!(value["recent"][4].get("cost").is_none());

    let infinity = memory_ledger(&clock, None);
    infinity
        .record(UsageEntry::new(LedgerOutcome::Success, "k", "s", "m").with_cost(f64::INFINITY));
    let infinity_snapshot = infinity.snapshot();
    assert_eq!(infinity_snapshot.totals.turns, 1);
    assert_eq!(infinity_snapshot.totals.cost, 0.0);
    assert_eq!(infinity_snapshot.totals.cost_reported_turns, 0);
    assert_eq!(infinity_snapshot.recent[0].cost, None);
}

// ------------------------------------------------------ windows and bounds ---

#[test]
fn bounds_recent_entries_and_recomputes_windows_from_retained_entries() {
    let clock = ManualClock::new(1_000);
    let ledger = memory_ledger(&clock, Some(3));
    for index in 0..5 {
        clock.set(1_000 + index as i64 * 1_000);
        ledger.record(bounded_entry(index));
    }

    let lifetime = ledger.snapshot();
    assert_eq!(lifetime.started_at_ms, 1_000);
    assert_eq!(lifetime.totals.turns, 5);
    assert_eq!(lifetime.totals.succeeded, 3);
    assert_eq!(lifetime.totals.failed, 1);
    assert_eq!(lifetime.totals.cancelled, 1);
    assert_eq!(
        lifetime
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![3_000, 4_000, 5_000]
    );
    let oldest = &lifetime.recent[0];
    assert_eq!(oldest.outcome, LedgerOutcome::Cancelled);
    assert_eq!(oldest.key_fingerprint, KEY_B);
    assert_eq!(oldest.surface, "anthropic.messages");
    assert_eq!(oldest.model, "model-a");
    assert_eq!(oldest.at, "1970-01-01T00:00:03.000Z");
    assert_eq!(oldest.at_ms, 3_000);
    assert!(lifetime.window.is_none());

    let windowed = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(3_500),
        window_ms: Some(1_500),
    });
    assert_eq!(windowed.totals, totals(2, 2, 0, 0, 8, 4, 1, 0, 0, 0.25, 2));
    let mut models = windowed.by_model.keys();
    models.sort_unstable();
    assert_eq!(models, vec!["model-a", "model-b"]);
    assert_eq!(
        windowed.by_key.get(KEY_A),
        Some(&totals(1, 1, 0, 0, 7, 3, 1, 0, 0, 0.25, 1))
    );
    assert_eq!(
        windowed.by_key.get(KEY_B),
        Some(&totals(1, 1, 0, 0, 1, 1, 0, 0, 0, 0.0, 1))
    );
    assert_eq!(
        windowed
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![4_000, 5_000]
    );
    assert_eq!(
        windowed.window,
        Some(opencode_api::usage::UsageLedgerWindow {
            since_ms: 3_500,
            until_ms: 5_000,
            window_ms: 1_500,
            entries: 2,
            retained_entries: 3,
            truncated: false,
        })
    );
    let window_json = serde_json::to_value(&windowed).expect("window JSON");
    assert_eq!(
        window_json["window"],
        serde_json::json!({
            "sinceMs": 3_500,
            "untilMs": 5_000,
            "windowMs": 1_500,
            "entries": 2,
            "retainedEntries": 3,
            "truncated": false,
        })
    );

    let partial = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(1_500),
        window_ms: None,
    });
    assert_eq!(partial.totals.turns, 3);
    assert_eq!(
        partial.window,
        Some(opencode_api::usage::UsageLedgerWindow {
            since_ms: 1_500,
            until_ms: 5_000,
            window_ms: 3_500,
            entries: 3,
            retained_entries: 3,
            truncated: true,
        })
    );

    let empty = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(6_000),
        window_ms: None,
    });
    assert_eq!(empty.totals, totals(0, 0, 0, 0, 0, 0, 0, 0, 0, 0.0, 0));
    assert!(empty.by_model.is_empty());
    assert!(empty.by_surface.is_empty());
    assert!(empty.by_key.is_empty());
    assert!(empty.recent.is_empty());
    assert_eq!(
        empty.window,
        Some(opencode_api::usage::UsageLedgerWindow {
            since_ms: 6_000,
            until_ms: 5_000,
            window_ms: 0,
            entries: 0,
            retained_entries: 3,
            truncated: false,
        })
    );

    let since_only = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(4_000),
        window_ms: Some(0),
    });
    assert_eq!(since_only.totals.turns, 2);
    assert_eq!(since_only.window.expect("window").window_ms, 0);

    let without_since = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: None,
        window_ms: Some(1_000),
    });
    assert_eq!(without_since, lifetime);

    let recent = ledger.recent(1_500);
    assert_eq!(
        recent.iter().map(|entry| entry.at_ms).collect::<Vec<_>>(),
        vec![4_000, 5_000]
    );
    let all = ledger.recent(10_000);
    assert_eq!(
        all.iter().map(|entry| entry.at_ms).collect::<Vec<_>>(),
        vec![3_000, 4_000, 5_000]
    );
    assert_eq!(ledger.recent(0).len(), 1);
    assert_eq!(ledger.recent(0)[0].at_ms, 5_000);
}

#[test]
fn reset_clears_lifetime_breakdowns_ring_and_drop_accounting() {
    let clock = ManualClock::new(1_000);
    let ledger = memory_ledger(&clock, Some(2));
    for index in 0..5 {
        clock.set(1_000 + index as i64 * 1_000);
        ledger.record(bounded_entry(index));
    }
    assert_eq!(ledger.snapshot().totals.turns, 5);
    assert!(
        ledger
            .snapshot_window(UsageLedgerSnapshotOptions {
                since_ms: Some(0),
                window_ms: None,
            })
            .window
            .expect("window")
            .truncated
    );

    clock.set(6_000);
    assert_eq!(ledger.reset(), 5);
    let cleared = ledger.snapshot();
    assert_eq!(cleared.started_at_ms, 6_000);
    assert_eq!(cleared.started_at, "1970-01-01T00:00:06.000Z");
    assert_eq!(cleared.totals, totals(0, 0, 0, 0, 0, 0, 0, 0, 0, 0.0, 0));
    assert!(cleared.by_model.is_empty());
    assert!(cleared.by_surface.is_empty());
    assert!(cleared.by_key.is_empty());
    assert!(cleared.recent.is_empty());
    assert!(cleared.window.is_none());

    let after_reset_window = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(0),
        window_ms: None,
    });
    assert_eq!(after_reset_window.totals.turns, 0);
    assert_eq!(
        after_reset_window.window.expect("window"),
        opencode_api::usage::UsageLedgerWindow {
            since_ms: 0,
            until_ms: 6_000,
            window_ms: 6_000,
            entries: 0,
            retained_entries: 0,
            truncated: false,
        }
    );

    assert_eq!(ledger.reset(), 0);
    clock.set(7_000);
    ledger.record(bounded_entry(0));
    let one = ledger.snapshot();
    assert_eq!(one.started_at_ms, 6_000);
    assert_eq!(one.totals.turns, 1);
    assert_eq!(one.recent.len(), 1);
    assert_eq!(one.recent[0].at_ms, 7_000);
}

#[test]
fn key_budget_windows_and_targeted_resets_are_process_local_views() {
    let clock = ManualClock::new(1_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        ..UsageLedgerOptions::default()
    });
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "m")
            .with_usage(usage_of(10, 5, 0, 0, 0)),
    );
    clock.set(2_000);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_B, "openai.chat", "m")
            .with_usage(usage_of(2, 1, 0, 0, 0)),
    );
    clock.set(5_000);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "m")
            .with_usage(usage_of(3, 1, 0, 0, 0)),
    );

    let lifetime = ledger.key_budget_totals(KEY_A, None).expect("lifetime");
    assert_eq!(lifetime.turns, 2);
    assert_eq!(lifetime.input_tokens, 13);
    let window = ledger
        .key_budget_totals(KEY_A, Some(1_000))
        .expect("window");
    assert_eq!(window.turns, 1);
    assert_eq!(window.input_tokens, 3);
    assert_eq!(
        ledger.key_budget_totals(KEY_A, Some(10_000)).unwrap().turns,
        2
    );

    clock.set(5_001);
    assert_eq!(ledger.reset_key_budget(KEY_A), 2);
    clock.set(6_000);
    assert_eq!(ledger.key_budget_totals(KEY_A, None).map(|t| t.turns), None);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "m")
            .with_usage(usage_of(4, 2, 0, 0, 0)),
    );
    assert_eq!(ledger.key_budget_totals(KEY_A, None).unwrap().turns, 1);
    assert_eq!(ledger.key_budget_totals(KEY_B, None).unwrap().turns, 1);
    // Global ledger history remains intact for the usage snapshot.
    assert_eq!(ledger.snapshot().by_key.get(KEY_A).unwrap().turns, 3);

    ledger.reset();
    assert_eq!(ledger.key_budget_totals(KEY_A, None).map(|t| t.turns), None);
}

#[tokio::test]
async fn async_record_and_reset_persist_without_blocking_the_state_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage-async.jsonl");
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        persist_path: Some(file.clone()),
        ..UsageLedgerOptions::default()
    });
    ledger
        .record_async(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            "openai.chat",
            "m",
        ))
        .await;
    let text = fs::read_to_string(&file).expect("persisted async record");
    assert_eq!(text.lines().count(), 1);
    assert!(text.contains(KEY_A));
    assert_eq!(ledger.snapshot().totals.turns, 1);
    ledger.reset_async().await;
    assert_eq!(
        fs::read_to_string(&file).expect("persisted async reset"),
        ""
    );
    assert_eq!(ledger.snapshot().totals.turns, 0);
}

#[test]
fn caps_model_and_key_buckets_at_the_overflow_bucket_and_surfaces_stay_unbounded() {
    assert_eq!(MAX_MODEL_BUCKETS, 256);
    assert_eq!(MAX_KEY_BUCKETS, 128);
    assert_eq!(OVERFLOW_BUCKET, "other");

    let clock = ManualClock::new(1_000);
    let models = memory_ledger(&clock, None);
    for index in 0..257 {
        models.record(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            "openai.chat",
            format!("m{index}"),
        ));
    }
    let snapshot = models.snapshot();
    assert_eq!(snapshot.by_model.len(), 257);
    assert_eq!(snapshot.by_model.get("m0").expect("m0").turns, 1);
    assert_eq!(snapshot.by_model.get("m255").expect("m255").turns, 1);
    assert!(snapshot.by_model.get("m256").is_none());
    assert_eq!(
        snapshot.by_model.get(OVERFLOW_BUCKET).expect("other").turns,
        1
    );
    assert_eq!(snapshot.totals.turns, 257);
    let window = models.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(0),
        window_ms: None,
    });
    assert_eq!(window.by_model.len(), 257);
    assert_eq!(
        window.by_model.get(OVERFLOW_BUCKET).expect("other").turns,
        1
    );

    let raw_other = memory_ledger(&clock, None);
    raw_other.record(UsageEntry::new(
        LedgerOutcome::Success,
        KEY_A,
        "openai.chat",
        OVERFLOW_BUCKET,
    ));
    for index in 1..256 {
        raw_other.record(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            "openai.chat",
            format!("m{index}"),
        ));
    }
    assert_eq!(raw_other.snapshot().by_model.len(), 256);
    raw_other.record(UsageEntry::new(
        LedgerOutcome::Success,
        KEY_A,
        "openai.chat",
        "m256",
    ));
    let raw_other_snapshot = raw_other.snapshot();
    assert_eq!(raw_other_snapshot.by_model.len(), 256);
    assert_eq!(
        raw_other_snapshot
            .by_model
            .get(OVERFLOW_BUCKET)
            .expect("other")
            .turns,
        2
    );
    assert!(raw_other_snapshot.by_model.get("m256").is_none());

    let keys = memory_ledger(&clock, None);
    for index in 0..129 {
        keys.record(UsageEntry::new(
            LedgerOutcome::Success,
            format!("key:{index:016x}"),
            "openai.chat",
            "m",
        ));
    }
    let keys_snapshot = keys.snapshot();
    assert_eq!(keys_snapshot.by_key.len(), 129);
    assert_eq!(
        keys_snapshot
            .by_key
            .get(&format!("key:{:016x}", 0))
            .expect("first key")
            .turns,
        1
    );
    assert!(keys_snapshot
        .by_key
        .get(&format!("key:{:016x}", 128))
        .is_none());
    assert_eq!(
        keys_snapshot
            .by_key
            .get(OVERFLOW_BUCKET)
            .expect("other")
            .turns,
        1
    );

    let empty_names = memory_ledger(&clock, None);
    empty_names.record(UsageEntry::new(LedgerOutcome::Success, "", "", ""));
    let empty_snapshot = empty_names.snapshot();
    assert_eq!(
        empty_snapshot.by_model.get("unknown").expect("model").turns,
        1
    );
    assert_eq!(
        empty_snapshot
            .by_surface
            .get("unknown")
            .expect("surface")
            .turns,
        1
    );
    assert_eq!(empty_snapshot.by_key.get("unknown").expect("key").turns, 1);
    assert_eq!(empty_snapshot.recent[0].key_fingerprint, "");
    assert_eq!(empty_snapshot.recent[0].surface, "");
    assert_eq!(empty_snapshot.recent[0].model, "");

    let surfaces = memory_ledger(&clock, None);
    for index in 0..300 {
        surfaces.record(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            format!("surface-{index}"),
            "m",
        ));
    }
    let surfaces_snapshot = surfaces.snapshot();
    assert_eq!(surfaces_snapshot.by_surface.len(), 300);
    assert_eq!(
        surfaces_snapshot
            .by_surface
            .get("surface-299")
            .expect("last surface")
            .turns,
        1
    );
    assert!(surfaces_snapshot.by_surface.get(OVERFLOW_BUCKET).is_none());
}

#[test]
fn default_ring_holds_1024_entries_while_lifetime_totals_keep_everything() {
    assert_eq!(USAGE_LEDGER_MAX_RECENT_ENTRIES, 1_024);
    assert_eq!(USAGE_LEDGER_MAX_FILE_BYTES, 4 * 1024 * 1024);

    let clock = ManualClock::new(0);
    let ledger = memory_ledger(&clock, None);
    for index in 0..1_025 {
        clock.set(index as i64 * 1_000);
        ledger.record(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            "openai.chat",
            "m",
        ));
    }
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 1_025);
    assert_eq!(snapshot.totals.succeeded, 1_025);
    assert_eq!(snapshot.recent.len(), USAGE_LEDGER_MAX_RECENT_ENTRIES);
    assert_eq!(snapshot.recent[0].at_ms, 1_000);
    assert_eq!(snapshot.recent.last().expect("last").at_ms, 1_024_000);

    let at_zero = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(0),
        window_ms: None,
    });
    assert!(at_zero.window.expect("window").truncated);
    assert_eq!(at_zero.totals.turns, 1_024);
    let after_dropped = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(1),
        window_ms: None,
    });
    assert!(!after_dropped.window.expect("window").truncated);
    assert_eq!(after_dropped.totals.turns, 1_024);

    let clamped = memory_ledger(&clock, Some(0));
    for _ in 0..3 {
        clamped.record(UsageEntry::new(
            LedgerOutcome::Success,
            KEY_A,
            "openai.chat",
            "m",
        ));
    }
    let clamped_snapshot = clamped.snapshot();
    assert_eq!(clamped_snapshot.totals.turns, 3);
    assert_eq!(clamped_snapshot.recent.len(), 1);
}

// -------------------------------------------------------------- persistence ---

#[test]
fn persists_bounded_jsonl_with_fingerprints_only_and_reloads_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    let raw_key = "sk-super-secret-raw-key";
    let clock = ManualClock::new(10_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        max_recent_entries: Some(3),
        persist_path: Some(file.clone()),
        max_file_bytes: None,
        logger: None,
    });
    for index in 0..5 {
        clock.set(10_000 + index as i64 * 1_000);
        let mut entry = bounded_entry(index);
        entry.key_fingerprint = if index % 2 == 0 { KEY_A } else { KEY_B }.to_string();
        ledger.record(entry);
    }

    let text = fs::read_to_string(&file).expect("persisted file");
    assert!(!text.contains(raw_key));
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3);
    let parsed: Vec<serde_json::Value> = lines
        .iter()
        .map(|line| serde_json::from_str(line).expect("JSON line"))
        .collect();
    assert_eq!(
        parsed
            .iter()
            .map(|item| item["atMs"].as_i64().expect("atMs"))
            .collect::<Vec<_>>(),
        vec![12_000, 13_000, 14_000]
    );
    assert_eq!(parsed[0]["outcome"], "cancelled");
    assert_eq!(parsed[0]["keyFingerprint"], KEY_A);
    assert_eq!(parsed[0]["surface"], "anthropic.messages");
    assert_eq!(parsed[0]["model"], "model-a");
    assert_eq!(parsed[0]["at"], "1970-01-01T00:00:12.000Z");
    assert_eq!(
        temp_names(dir.path())
            .into_iter()
            .filter(|name| name.contains(".tmp"))
            .collect::<Vec<_>>(),
        Vec::<String>::new()
    );
    assert!(!text.contains("prompt"));
    assert!(!text.contains("content"));
    assert!(!text.contains("authorization"));

    let restarted = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        max_recent_entries: Some(3),
        persist_path: Some(file.clone()),
        max_file_bytes: None,
        logger: None,
    });
    let snapshot = restarted.snapshot();
    assert_eq!(snapshot.started_at_ms, 12_000);
    assert_eq!(snapshot.totals.turns, 3);
    assert_eq!(
        snapshot
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![12_000, 13_000, 14_000]
    );
    assert_eq!(snapshot.by_key.get(KEY_A).expect("key A").turns, 2);
    assert_eq!(snapshot.by_key.get(KEY_B).expect("key B").turns, 1);

    clock.set(15_000);
    let mut next = bounded_entry(4);
    next.key_fingerprint = KEY_A.to_string();
    restarted.record(next);
    let updated = fs::read_to_string(&file).expect("persisted file");
    assert_eq!(updated.lines().count(), 3);
    assert!(updated.contains("\"atMs\":15000"));
    let updated_lines: Vec<&str> = updated.lines().collect();
    assert_eq!(
        updated_lines
            .iter()
            .map(
                |line| serde_json::from_str::<serde_json::Value>(line).expect("JSON")["atMs"]
                    .as_i64()
                    .expect("atMs")
            )
            .collect::<Vec<_>>(),
        vec![13_000, 14_000, 15_000]
    );

    assert_eq!(restarted.reset(), 4);
    assert_eq!(fs::read_to_string(&file).expect("persisted file"), "");
    let after_reset = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(after_reset.snapshot().totals.turns, 0);
    assert!(after_reset.snapshot().recent.is_empty());
}

#[test]
fn node_fixture_round_trips_and_restores_lifetime_and_breakdown_totals() {
    let fixture_lines: Vec<&str> = FIXTURE.lines().collect();
    assert_eq!(fixture_lines.len(), 6);

    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage-ledger-v1.jsonl");
    fs::write(&file, FIXTURE).expect("copy fixture");
    let clock = ManualClock::new(20_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(fs::read_to_string(&file).expect("fixture"), FIXTURE);

    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.started_at_ms, 10_000);
    assert_eq!(snapshot.started_at, "1970-01-01T00:00:10.000Z");
    assert_eq!(
        snapshot.totals,
        totals(6, 3, 1, 2, 41, 13, 4, 4, 2, 1.85, 4)
    );
    assert_eq!(snapshot.by_model.len(), 5);
    assert_eq!(snapshot.by_model.get("model-b").expect("model-b").turns, 2);
    assert_eq!(
        snapshot
            .by_model
            .get("model-α")
            .expect("unicode model")
            .turns,
        1
    );
    assert_eq!(snapshot.by_surface.len(), 4);
    assert_eq!(
        snapshot
            .by_surface
            .get("openai.completions")
            .expect("completions")
            .cost,
        0.0
    );
    assert_eq!(snapshot.by_key.len(), 3);
    assert_eq!(snapshot.by_key.get(KEY_A).expect("key A").turns, 3);
    assert_eq!(
        snapshot
            .by_key
            .get(KEY_A)
            .expect("key A")
            .cost_reported_turns,
        2
    );
    assert_eq!(snapshot.by_key.get(KEY_B).expect("key B").turns, 2);
    assert_eq!(
        snapshot.by_key.get("anonymous").expect("anonymous").turns,
        1
    );
    assert_eq!(snapshot.recent.len(), 6);
    assert_eq!(snapshot.recent[0].at_ms, 10_000);
    assert_eq!(snapshot.recent[3].model, "model-α");
    assert_eq!(snapshot.recent[3].usage, Some(usage_of(7, 3, 1, 0, 0)));
    assert_eq!(snapshot.recent[4].cost, Some(0.0));
    assert_eq!(snapshot.recent[5].usage, None);
    assert_eq!(snapshot.recent[5].cost, Some(1.5));

    for (index, line) in fixture_lines.iter().enumerate() {
        assert_eq!(
            serde_json::to_string(&snapshot.recent[index]).expect("recent JSON"),
            *line,
            "line {index} must round-trip byte-for-byte"
        );
    }

    clock.set(16_000);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "model-new")
            .with_usage(usage_of(1, 2, 0, 0, 0))
            .with_cost(0.5),
    );
    let text = fs::read_to_string(&file).expect("persisted fixture");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 7);
    assert_eq!(&lines[..6], &fixture_lines[..]);
    let appended: serde_json::Value = serde_json::from_str(lines[6]).expect("appended JSON");
    assert_eq!(appended["atMs"], 16_000);
    assert_eq!(appended["at"], "1970-01-01T00:00:16.000Z");
    assert_eq!(appended["model"], "model-new");
    assert_eq!(appended["cost"], 0.5);
    assert_eq!(
        ledger.snapshot().totals,
        totals(7, 4, 1, 2, 42, 15, 4, 4, 2, 2.35, 5)
    );
}

#[test]
fn malformed_and_foreign_persisted_lines_lock_persistence_and_keep_memory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    let valid = r#"{"outcome":"success","keyFingerprint":"key:aaaaaaaaaaaaaaaa","surface":"openai.chat","model":"model-a","at":"1999-01-01T00:00:00.000Z","atMs":5000}"#;
    let with_extra = format!(
        r#"{{"outcome":"failed","keyFingerprint":"{KEY_B}","surface":"openai.chat","model":"model-b","atMs":5500,"at":"1999-01-01T00:00:00.000Z","prompt":"secret prompt","rawCredential":"sk-raw"}}"#
    );
    let contents = [
        valid.to_string(),
        "not-json".to_string(),
        r#"{"outcome":"success","keyFingerprint":"key:bad"}"#.to_string(),
        "[]".to_string(),
        "null".to_string(),
        "   ".to_string(),
        "".to_string(),
        r#"{"outcome":"bogus","keyFingerprint":"k","surface":"s","model":"m","atMs":1}"#
            .to_string(),
        with_extra,
    ]
    .join("\n");
    let original = format!("{contents}\n");
    fs::write(&file, &original).expect("write corrupt ledger");

    let clock = ManualClock::new(6_000);
    let (lines, logger, _) = log_lines();
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        logger: Some(logger),
        ..UsageLedgerOptions::default()
    });
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 2);
    assert_eq!(snapshot.totals.succeeded, 1);
    assert_eq!(snapshot.totals.failed, 1);
    assert_eq!(snapshot.recent.len(), 2);
    assert_eq!(snapshot.recent[0].at_ms, 5_000);
    assert_eq!(snapshot.recent[0].at, "1970-01-01T00:00:05.000Z");
    assert_eq!(snapshot.recent[1].at_ms, 5_500);
    assert_eq!(snapshot.recent[1].at, "1970-01-01T00:00:05.500Z");
    let serialized = serde_json::to_string(&snapshot).expect("snapshot JSON");
    assert!(!serialized.contains("secret prompt"));
    assert!(!serialized.contains("sk-raw"));
    assert!(!serialized.contains("prompt"));
    assert!(!serialized.contains("rawCredential"));

    // Mutation and reset keep working in memory, but the original bytes are
    // preserved verbatim because the file contains records v1 cannot read.
    ledger.record(bounded_entry(0));
    assert_eq!(ledger.reset(), 3);
    assert_eq!(
        fs::read(&file).expect("persisted file"),
        original.as_bytes()
    );
    let logged = lines.lock().expect("log lines").join("\n");
    assert!(logged.contains("invalid or unknown records"));
    assert!(logged.contains("preserving it and disabling persistence"));
}

#[test]
fn bounded_tail_starting_on_a_complete_invalid_line_locks_persistence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    let original = b"valid\nnot-json\n";
    fs::write(&file, original).expect("write ledger");
    let (lines, logger, _) = log_lines();
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(ManualClock::new(6_000).clock()),
        persist_path: Some(file.clone()),
        max_file_bytes: Some(b"not-json\n".len()),
        logger: Some(logger),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(ledger.snapshot().totals.turns, 0);
    ledger.record(bounded_entry(0));
    assert_eq!(ledger.reset(), 1);
    assert_eq!(
        fs::read(&file).expect("persisted file"),
        original,
        "a complete invalid first tail line must lock persistence"
    );
    let logged = lines.lock().expect("log lines").join("\n");
    assert!(logged.contains("invalid or unknown records"));
    assert!(logged.contains("preserving it and disabling persistence"));
}

#[test]
fn rejects_persisted_lines_with_invalid_fields_and_accepts_node_boundaries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    let base = serde_json::json!({
        "outcome": "success",
        "keyFingerprint": "key:aaaaaaaaaaaaaaaa",
        "surface": "openai.chat",
        "model": "model-a",
        "atMs": 5_000,
    });

    let mut lines: Vec<String> = Vec::new();
    let mut push = |value: &serde_json::Value| lines.push(value.to_string());
    let mutate = |key: &str, value: serde_json::Value| {
        let mut item = base.clone();
        item[key] = value;
        item
    };
    let remove = |key: &str| {
        let mut item = base.clone();
        item.as_object_mut().expect("object").remove(key);
        item
    };

    push(&serde_json::json!([]));
    push(&serde_json::json!(null));
    push(&serde_json::json!("string"));
    for field in ["outcome", "keyFingerprint", "surface", "model", "atMs"] {
        push(&remove(field));
    }
    push(&mutate("outcome", serde_json::json!("Success")));
    push(&mutate("outcome", serde_json::json!(1)));
    push(&mutate("keyFingerprint", serde_json::json!(1)));
    push(&mutate(
        "keyFingerprint",
        serde_json::json!("k".repeat(257)),
    ));
    push(&mutate(
        "keyFingerprint",
        serde_json::json!("😀".repeat(129)),
    ));
    push(&mutate("surface", serde_json::json!(1)));
    push(&mutate("surface", serde_json::json!("s".repeat(257))));
    push(&mutate("surface", serde_json::json!("😀".repeat(129))));
    push(&mutate("model", serde_json::json!(1)));
    push(&mutate("model", serde_json::json!("m".repeat(1_025))));
    push(&mutate("model", serde_json::json!("😀".repeat(513))));
    push(&mutate("atMs", serde_json::json!(-1)));
    push(&mutate("atMs", serde_json::json!("5000")));
    push(&mutate("usage", serde_json::json!(null)));
    push(&mutate(
        "usage",
        serde_json::json!({
            "inputTokens": 1, "outputTokens": 2, "reasoningTokens": 3,
            "cacheReadTokens": 4, "cacheWriteTokens": 5
        }),
    ));
    push(&mutate(
        "usage",
        serde_json::json!({
            "inputTokens": -1, "outputTokens": 2, "reasoningTokens": 3,
            "cacheReadTokens": 4, "cacheWriteTokens": 5, "totalTokens": 6
        }),
    ));
    push(&mutate(
        "usage",
        serde_json::json!({
            "inputTokens": 1, "outputTokens": "2", "reasoningTokens": 3,
            "cacheReadTokens": 4, "cacheWriteTokens": 5, "totalTokens": 6
        }),
    ));
    push(&mutate("cost", serde_json::json!(-1)));
    push(&mutate("cost", serde_json::json!("0.5")));
    push(&mutate("cost", serde_json::json!(null)));

    let mut valid = |at_ms: i64, change: &dyn Fn(&mut serde_json::Value)| {
        let mut item = base.clone();
        item["atMs"] = serde_json::json!(at_ms);
        change(&mut item);
        lines.push(item.to_string());
    };
    valid(5_001, &|_| {});
    valid(5_002, &|item| {
        item["keyFingerprint"] = serde_json::json!("😀".repeat(128));
    });
    valid(5_003, &|item| {
        item["surface"] = serde_json::json!("😀".repeat(128));
    });
    valid(5_004, &|item| {
        item["model"] = serde_json::json!("😀".repeat(512));
    });
    valid(5_005, &|item| {
        item["usage"] = serde_json::json!({
            "inputTokens": 1, "outputTokens": 2, "reasoningTokens": 3,
            "cacheReadTokens": 4, "cacheWriteTokens": 5, "totalTokens": 6
        });
    });
    valid(5_006, &|item| {
        item["cost"] = serde_json::json!(0);
    });
    valid(5_007, &|item| {
        item["extra"] = serde_json::json!({"prompt": "never stored"});
    });

    let original = format!("{}\n", lines.join("\n"));
    fs::write(&file, &original).expect("write lines");
    let clock = ManualClock::new(6_000);
    let (logs, logger, _) = log_lines();
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        logger: Some(logger),
        ..UsageLedgerOptions::default()
    });
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 7);
    assert_eq!(
        snapshot
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![5_001, 5_002, 5_003, 5_004, 5_005, 5_006, 5_007]
    );
    assert_eq!(snapshot.recent[0].usage, None);
    assert_eq!(snapshot.recent[4].usage, Some(usage_of(1, 2, 3, 4, 5)));
    assert_eq!(snapshot.recent[5].cost, Some(0.0));
    let serialized = serde_json::to_string(&snapshot).expect("snapshot JSON");
    assert!(!serialized.contains("never stored"));
    assert!(!serialized.contains("extra"));
    ledger.record(bounded_entry(0));
    assert_eq!(ledger.reset(), 8);
    assert_eq!(
        fs::read(&file).expect("persisted file"),
        original.as_bytes()
    );
    let logged = logs.lock().expect("log lines").join("\n");
    assert!(logged.contains("invalid or unknown records"));
    assert!(logged.contains("preserving it and disabling persistence"));
}

#[test]
fn bounds_persisted_file_size_and_prefers_newest_fitting_lines() {
    let dir = tempfile::tempdir().expect("tempdir");
    let bounded = temp_file(&dir, "bounded.jsonl");
    let clock = ManualClock::new(1_000);
    let writer = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(bounded.clone()),
        max_file_bytes: Some(500),
        ..UsageLedgerOptions::default()
    });
    for index in 0..6 {
        writer.record(bounded_entry(index % 5));
    }
    let text = fs::read_to_string(&bounded).expect("bounded file");
    assert!(text.len() <= 500);
    let lines: Vec<&str> = text.lines().filter(|line| !line.is_empty()).collect();
    assert!(!lines.is_empty());
    assert!(lines.len() < 6);
    for line in &lines {
        serde_json::from_str::<serde_json::Value>(line).expect("valid bounded JSON line");
    }
    let reloaded = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(bounded),
        max_file_bytes: Some(500),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(reloaded.snapshot().totals.turns, lines.len() as u64);

    let skipped = temp_file(&dir, "skipped.jsonl");
    let clock = ManualClock::new(1_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(skipped.clone()),
        max_file_bytes: Some(350),
        ..UsageLedgerOptions::default()
    });
    ledger.record(UsageEntry::new(LedgerOutcome::Success, KEY_A, "s", "m"));
    clock.set(2_000);
    ledger.record(UsageEntry::new(LedgerOutcome::Success, KEY_A, "s", "m"));
    clock.set(3_000);
    ledger.record(UsageEntry::new(
        LedgerOutcome::Success,
        KEY_A,
        "s",
        "x".repeat(600),
    ));
    let text = fs::read_to_string(&skipped).expect("skipped file");
    assert!(text.len() <= 350);
    assert!(!text.contains(&"x".repeat(600)));
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON line"))
        .collect();
    assert_eq!(
        lines
            .iter()
            .map(|item| item["atMs"].as_i64().expect("atMs"))
            .collect::<Vec<_>>(),
        vec![1_000, 2_000]
    );
    let loaded = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(skipped.clone()),
        max_file_bytes: Some(350),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(loaded.snapshot().totals.turns, 2);
    assert_eq!(loaded.snapshot().recent.len(), 2);

    clock.set(4_000);
    loaded.record(UsageEntry::new(LedgerOutcome::Success, KEY_A, "s", "m"));
    let text = fs::read_to_string(&skipped).expect("rewritten file");
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON line"))
        .collect();
    assert_eq!(
        lines
            .iter()
            .map(|item| item["atMs"].as_i64().expect("atMs"))
            .collect::<Vec<_>>(),
        vec![2_000, 4_000]
    );

    let tiny = temp_file(&dir, "tiny.jsonl");
    let tiny_ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(tiny.clone()),
        max_file_bytes: Some(0),
        ..UsageLedgerOptions::default()
    });
    tiny_ledger.record(UsageEntry::new(LedgerOutcome::Success, KEY_A, "s", "m"));
    assert_eq!(tiny_ledger.snapshot().totals.turns, 1);
    assert_eq!(fs::read_to_string(&tiny).expect("tiny file"), "");
}

#[test]
fn reads_only_the_bounded_tail_of_an_oversized_file() {
    let fixture_lines: Vec<&str> = FIXTURE.lines().collect();
    let full = format!("{}\n", fixture_lines[..4].join("\n"));
    let tail = format!("{}\n{}\n", fixture_lines[2], fixture_lines[3]);
    let max_file_bytes = tail.len() + 7;
    assert!(max_file_bytes < full.len());
    assert!(max_file_bytes > tail.len());

    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "oversized.jsonl");
    fs::write(&file, &full).expect("write oversized ledger");
    let clock = ManualClock::new(20_000);
    let (lines, logger, _) = log_lines();
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        max_file_bytes: Some(max_file_bytes),
        logger: Some(logger),
        ..UsageLedgerOptions::default()
    });
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 2);
    assert_eq!(snapshot.totals.cancelled, 1);
    assert_eq!(snapshot.totals.succeeded, 1);
    assert_eq!(
        snapshot
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![12_000, 13_000]
    );
    assert_eq!(snapshot.started_at_ms, 12_000);
    assert_eq!(snapshot.recent[0].model, "model-a");
    assert_eq!(snapshot.recent[1].model, "model-α");
    // The partial first line cut by the bounded tail read is not corruption:
    // persistence stays enabled and the next mutation rewrites the file.
    clock.set(30_000);
    ledger.record(bounded_entry(0));
    let rewritten = fs::read_to_string(&file).expect("rewritten ledger");
    assert!(rewritten.contains("\"atMs\":30000"));
    assert!(lines.lock().expect("log lines").is_empty());
}

#[test]
fn loads_missing_and_empty_files_with_the_clock_started_at() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = temp_file(&dir, "missing.jsonl");
    let clock = ManualClock::new(7_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(missing.clone()),
        ..UsageLedgerOptions::default()
    });
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.started_at_ms, 7_000);
    assert_eq!(snapshot.totals.turns, 0);
    assert!(snapshot.recent.is_empty());
    assert!(!missing.exists());
    ledger.record(bounded_entry(0));
    assert!(missing.exists());
    assert_eq!(
        fs::read_to_string(&missing)
            .expect("created file")
            .lines()
            .count(),
        1
    );

    let empty = temp_file(&dir, "empty.jsonl");
    fs::write(&empty, "").expect("write empty");
    clock.set(8_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(empty.clone()),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(ledger.snapshot().started_at_ms, 8_000);
    assert_eq!(fs::read_to_string(&empty).expect("empty file"), "");
}

#[test]
fn restores_all_valid_entries_while_the_ring_evicts_and_tracks_truncation() {
    let fixture_lines: Vec<&str> = FIXTURE.lines().collect();
    let contents = format!("{}\n", fixture_lines[..5].join("\n"));
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    fs::write(&file, contents).expect("write ledger");
    let clock = ManualClock::new(20_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        max_recent_entries: Some(3),
        persist_path: Some(file),
        ..UsageLedgerOptions::default()
    });
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 5);
    assert_eq!(snapshot.totals.succeeded, 3);
    assert_eq!(snapshot.totals.failed, 1);
    assert_eq!(snapshot.totals.cancelled, 1);
    assert_eq!(
        snapshot
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![12_000, 13_000, 14_000]
    );
    assert_eq!(snapshot.started_at_ms, 12_000);
    assert_eq!(snapshot.by_model.len(), 4);
    assert_eq!(snapshot.by_model.get("model-b").expect("model-b").turns, 2);

    let inside = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(11_000),
        window_ms: None,
    });
    assert!(inside.window.expect("window").truncated);
    let outside = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(12_000),
        window_ms: None,
    });
    assert!(!outside.window.expect("window").truncated);
    assert_eq!(outside.totals.turns, 3);

    clock.set(16_000);
    ledger.record(
        UsageEntry::new(LedgerOutcome::Success, KEY_A, "openai.chat", "model-new")
            .with_usage(usage_of(1, 2, 0, 0, 0)),
    );
    let after = ledger.snapshot();
    assert_eq!(after.totals.turns, 6);
    assert_eq!(after.started_at_ms, 12_000);
    assert_eq!(
        after
            .recent
            .iter()
            .map(|entry| entry.at_ms)
            .collect::<Vec<_>>(),
        vec![13_000, 14_000, 16_000]
    );
    let dropped_inside = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(12_000),
        window_ms: None,
    });
    assert_eq!(dropped_inside.totals.turns, 3);
    assert!(dropped_inside.window.expect("window").truncated);
    let after_dropped = ledger.snapshot_window(UsageLedgerSnapshotOptions {
        since_ms: Some(13_000),
        window_ms: None,
    });
    assert_eq!(after_dropped.totals.turns, 3);
    assert!(!after_dropped.window.expect("window").truncated);
    assert_eq!(ledger.reset(), 6);
}

// ---------------------------------------------------------- atomic / config ---

#[test]
fn atomic_writes_create_parents_use_private_modes_and_leave_no_temp_files() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("nested").join("deeper").join("usage.jsonl");
    let clock = ManualClock::new(1_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        ..UsageLedgerOptions::default()
    });
    ledger.record(bounded_entry(0));
    assert!(file.exists());
    assert!(file.parent().expect("parent").is_dir());
    let names = temp_names(file.parent().expect("parent"));
    assert_eq!(names, vec!["usage.jsonl".to_string()]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&file).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    clock.set(2_000);
    ledger.record(bounded_entry(1));
    assert_eq!(
        temp_names(file.parent().expect("parent")),
        vec!["usage.jsonl".to_string()]
    );
    ledger.reset();
    assert_eq!(fs::read_to_string(&file).expect("reset file"), "");
    assert_eq!(
        temp_names(file.parent().expect("parent")),
        vec!["usage.jsonl".to_string()]
    );
}

#[test]
fn concurrent_records_are_serialized_into_memory_and_the_persisted_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "concurrent.jsonl");
    let next = Arc::new(AtomicI64::new(1_000));
    let clock_value = next.clone();
    let clock: UsageClock = Arc::new(move || clock_value.fetch_add(1, Ordering::SeqCst));
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock),
        persist_path: Some(file.clone()),
        ..UsageLedgerOptions::default()
    });
    let workers: Vec<_> = (0..8)
        .map(|worker| {
            let ledger = ledger.clone();
            thread::spawn(move || {
                for index in 0..25 {
                    ledger.record(
                        UsageEntry::new(
                            LedgerOutcome::Success,
                            format!("key:{worker:016x}"),
                            "openai.chat",
                            "m",
                        )
                        .with_usage(usage_of(1, 0, 0, 0, 0)),
                    );
                    let _ = index;
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().expect("worker joins");
    }
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.totals.turns, 200);
    assert_eq!(snapshot.totals.input_tokens, 200);
    assert_eq!(snapshot.recent.len(), 200);
    assert_eq!(snapshot.by_key.len(), 8);
    let text = fs::read_to_string(&file).expect("persisted concurrent ledger");
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON line"))
        .collect();
    assert_eq!(lines.len(), 200);
    let file_times: std::collections::BTreeSet<i64> = lines
        .iter()
        .map(|line| line["atMs"].as_i64().expect("atMs"))
        .collect();
    let memory_times: std::collections::BTreeSet<i64> =
        snapshot.recent.iter().map(|entry| entry.at_ms).collect();
    assert_eq!(file_times, memory_times);
    assert_eq!(
        temp_names(dir.path())
            .into_iter()
            .filter(|name| name.contains(".tmp"))
            .collect::<Vec<_>>(),
        Vec::<String>::new()
    );
}

#[test]
fn persistence_failures_preserve_the_path_keep_memory_accurate_and_warn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = temp_file(&dir, "target");
    fs::create_dir(&target).expect("create target directory");
    let (lines, logger, mut config) = log_lines();
    config.usage_ledger_path = Some(target.clone());
    let clock = ManualClock::new(1_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(target.clone()),
        ..UsageLedgerOptions::default()
    });
    ledger.record(bounded_entry(0));
    assert_eq!(ledger.snapshot().totals.turns, 1);
    assert_eq!(ledger.snapshot().recent.len(), 1);
    assert!(target.is_dir());
    assert_eq!(
        temp_names(dir.path())
            .into_iter()
            .filter(|name| name.contains(".tmp"))
            .collect::<Vec<_>>(),
        Vec::<String>::new()
    );
    assert_eq!(ledger.reset(), 1);
    assert_eq!(ledger.snapshot().totals.turns, 0);
    assert!(target.is_dir());

    let from_config = UsageLedger::new(&config, logger);
    assert_eq!(from_config.snapshot().totals.turns, 0);
    from_config.record(bounded_entry(1));
    assert_eq!(from_config.snapshot().totals.turns, 1);
    assert_eq!(from_config.reset(), 1);
    let logged = lines.lock().expect("log lines").join("\n");
    assert!(logged.contains("could not read usage ledger file"));
    assert!(logged.contains("preserving it and disabling persistence"));
    assert!(target.is_dir());
}

#[test]
fn new_uses_the_configured_persist_path_and_reloads_in_a_new_ledger() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("state").join("usage.jsonl");
    let (lines, logger, mut config) = log_lines();
    config.usage_ledger_path = Some(file.clone());
    let ledger = UsageLedger::new(&config, logger.clone());
    assert!(!file.exists());
    ledger.record(bounded_entry(0));
    assert_eq!(
        fs::read_to_string(&file)
            .expect("persisted file")
            .lines()
            .count(),
        1
    );

    let reloaded = UsageLedger::new(&config, logger);
    let snapshot = reloaded.snapshot();
    assert_eq!(snapshot.totals.turns, 1);
    assert_eq!(snapshot.totals.succeeded, 1);
    assert_eq!(snapshot.recent.len(), 1);
    assert_eq!(snapshot.recent[0].model, "model-a");
    assert_eq!(snapshot.recent[0].cost, Some(0.1));
    assert!(lines.lock().expect("log lines").is_empty());
}

// ---------------------------------------------------------- fingerprints ---

#[test]
fn fingerprints_are_anonymous_or_non_reversible_key_hashes_without_secrets() {
    use sha2::{Digest, Sha256};

    let raw = "sk-live-super-secret-credential";
    let fingerprint = credential_fingerprint(raw);
    let expected = format!("key:{}", hex::encode(&Sha256::digest(raw.as_bytes())[..8]));
    assert_eq!(fingerprint, expected);
    assert_eq!(fingerprint.len(), 20);
    assert!(fingerprint.starts_with("key:"));
    assert!(fingerprint[4..]
        .chars()
        .all(|character| character.is_ascii_hexdigit()));
    assert!(!fingerprint.contains(raw));
    assert_ne!(
        fingerprint,
        credential_fingerprint("sk-live-super-secret-credential-2")
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "usage.jsonl");
    let clock = ManualClock::new(1_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file.clone()),
        ..UsageLedgerOptions::default()
    });
    ledger.record(
        UsageEntry::new(
            LedgerOutcome::Success,
            fingerprint.clone(),
            "openai.chat",
            "m",
        )
        .with_usage(usage_of(5, 2, 0, 0, 0))
        .with_cost(0.01),
    );
    clock.set(2_000);
    ledger.record(UsageEntry::new(
        LedgerOutcome::Success,
        "anonymous",
        "openai.chat",
        "m",
    ));
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.by_key.len(), 2);
    assert_eq!(
        snapshot
            .by_key
            .get(&fingerprint)
            .expect("fingerprint")
            .turns,
        1
    );
    assert_eq!(
        snapshot.by_key.get("anonymous").expect("anonymous").turns,
        1
    );
    let serialized = serde_json::to_string(&snapshot).expect("snapshot JSON");
    let persisted = fs::read_to_string(&file).expect("persisted ledger");
    for text in [&serialized, &persisted] {
        assert!(!text.contains(raw));
        assert!(!text.contains("authorization"));
        assert!(!text.contains("prompt"));
        assert!(!text.contains("messages"));
        assert!(!text.contains("content"));
    }
    for line in persisted.lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("JSON line");
        let keys: Vec<&String> = value.as_object().expect("object").keys().collect();
        for key in keys {
            assert!(
                [
                    "outcome",
                    "keyFingerprint",
                    "surface",
                    "model",
                    "usage",
                    "cost",
                    "at",
                    "atMs",
                ]
                .contains(&key.as_str()),
                "unexpected persisted field {key}"
            );
        }
    }
}

#[test]
fn ledger_handle_is_cloneable_send_sync_and_accepts_owned_or_borrowed_config() {
    fn assert_handle<T: Send + Sync + Clone + 'static>() {}
    assert_handle::<UsageLedger>();
    assert_eq!(LedgerOutcome::Success.as_str(), "success");
    assert_eq!(LedgerOutcome::Failed.as_str(), "failed");
    assert_eq!(LedgerOutcome::Cancelled.as_str(), "cancelled");

    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("usage.jsonl");
    let (lines, logger, mut config) = log_lines();
    config.usage_ledger_path = Some(file.clone());
    let borrowed = UsageLedger::new(&config, logger.clone());
    borrowed.record(bounded_entry(0));
    drop(borrowed);

    let owned = UsageLedger::new(config, logger);
    assert_eq!(owned.snapshot().totals.turns, 1);
    let shared = owned.clone();
    shared.record(bounded_entry(1));
    assert_eq!(owned.snapshot().totals.turns, 2);
    assert_eq!(fs::read_to_string(&file).expect("file").lines().count(), 2);
    assert!(lines.lock().expect("log lines").is_empty());
}

/// A clock whose first sample blocks until a second sample arrives (or a short
/// timeout elapses). Under the oracle's serialized model the caller holding the
/// state lock can never observe a second sample, so the timeout is what keeps a
/// correctly locked ledger from deadlocking; a caller that samples the clock
/// outside the lock lets the other operation take the lock immediately.
struct BlockingFirstClock {
    state: Arc<BlockingClockState>,
    first_ms: i64,
    later_ms: i64,
}

struct BlockingClockState {
    calls: AtomicUsize,
    first_entered: AtomicBool,
    second_sampled: AtomicBool,
    lock: Mutex<()>,
    condvar: Condvar,
}

impl BlockingFirstClock {
    fn new(first_ms: i64, later_ms: i64) -> Self {
        Self {
            state: Arc::new(BlockingClockState {
                calls: AtomicUsize::new(0),
                first_entered: AtomicBool::new(false),
                second_sampled: AtomicBool::new(false),
                lock: Mutex::new(()),
                condvar: Condvar::new(),
            }),
            first_ms,
            later_ms,
        }
    }

    fn clock(&self) -> UsageClock {
        let state = self.state.clone();
        let first_ms = self.first_ms;
        let later_ms = self.later_ms;
        Arc::new(move || {
            let call = state.calls.fetch_add(1, Ordering::SeqCst);
            // Call 0 is the constructor's startedAt sample.
            if call == 0 {
                return first_ms;
            }
            if call == 1 {
                state.first_entered.store(true, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_millis(500);
                let mut guard = state.lock.lock().expect("clock mutex");
                while !state.second_sampled.load(Ordering::SeqCst) {
                    let now = Instant::now();
                    if now >= deadline {
                        break;
                    }
                    let (next, _) = state
                        .condvar
                        .wait_timeout(guard, deadline - now)
                        .expect("clock condvar");
                    guard = next;
                }
                let saw_second = state.second_sampled.load(Ordering::SeqCst);
                drop(guard);
                if saw_second {
                    // An unlocked implementation let the other operation take
                    // the state lock; give it time to commit before returning
                    // this stale sample so the regression is deterministic.
                    thread::sleep(Duration::from_millis(50));
                }
                first_ms
            } else {
                let _guard = state.lock.lock().expect("clock mutex");
                state.second_sampled.store(true, Ordering::SeqCst);
                state.condvar.notify_all();
                later_ms
            }
        })
    }

    fn wait_first_sample(&self) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !self.state.first_entered.load(Ordering::SeqCst) {
            assert!(
                Instant::now() < deadline,
                "ledger never sampled the injected clock"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }
}

#[test]
fn concurrent_record_and_reset_sample_the_clock_under_the_state_lock() {
    let race = BlockingFirstClock::new(1_000, 2_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(race.clock()),
        ..UsageLedgerOptions::default()
    });
    let recorder = {
        let ledger = ledger.clone();
        thread::spawn(move || {
            ledger.record(UsageEntry::new(
                LedgerOutcome::Success,
                "key:aaaaaaaaaaaaaaaa",
                "openai.chat",
                "m",
            ));
        })
    };
    race.wait_first_sample();
    let cleared = ledger.reset();
    recorder.join().expect("record thread joins");

    // The record sampled and committed first, so reset clears it and starts a
    // fresh epoch. A pre-reset timestamp must never land after the reset.
    assert_eq!(cleared, 1);
    let snapshot = ledger.snapshot();
    assert_eq!(snapshot.started_at_ms, 2_000);
    assert_eq!(snapshot.started_at, "1970-01-01T00:00:02.000Z");
    assert_eq!(snapshot.totals.turns, 0);
    assert!(snapshot.recent.is_empty());
    assert!(snapshot
        .recent
        .iter()
        .all(|entry| entry.at_ms >= snapshot.started_at_ms));
    assert_eq!(ledger.recent(0).len(), 0);
}

#[test]
fn concurrent_snapshot_window_never_contains_an_entry_after_its_until_ms() {
    let race = BlockingFirstClock::new(1_000, 2_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(race.clock()),
        ..UsageLedgerOptions::default()
    });
    let snapshots = {
        let ledger = ledger.clone();
        thread::spawn(move || {
            ledger.snapshot_window(UsageLedgerSnapshotOptions {
                since_ms: Some(0),
                window_ms: None,
            })
        })
    };
    race.wait_first_sample();
    ledger.record(UsageEntry::new(
        LedgerOutcome::Success,
        "key:aaaaaaaaaaaaaaaa",
        "openai.chat",
        "m",
    ));
    let snapshot = snapshots.join().expect("snapshot thread joins");
    let window = snapshot.window.expect("window metadata");

    assert_eq!(window.until_ms, 1_000);
    assert_eq!(window.entries, 0);
    assert_eq!(snapshot.totals.turns, 0);
    assert!(snapshot.recent.is_empty());
    assert!(snapshot
        .recent
        .iter()
        .all(|entry| entry.at_ms <= window.until_ms));

    let after = ledger.snapshot();
    assert_eq!(after.totals.turns, 1);
    assert_eq!(after.recent[0].at_ms, 2_000);
}

#[test]
fn concurrent_recent_never_observes_entries_newer_than_its_clock_sample() {
    let race = BlockingFirstClock::new(1_000, 2_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(race.clock()),
        ..UsageLedgerOptions::default()
    });
    let recent = {
        let ledger = ledger.clone();
        thread::spawn(move || ledger.recent(0))
    };
    race.wait_first_sample();
    ledger.record(UsageEntry::new(
        LedgerOutcome::Success,
        "key:aaaaaaaaaaaaaaaa",
        "openai.chat",
        "m",
    ));
    let entries = recent.join().expect("recent thread joins");
    assert!(entries.is_empty());
    let after = ledger.snapshot();
    assert_eq!(after.recent.len(), 1);
    assert_eq!(after.recent[0].at_ms, 2_000);
}

#[test]
fn rejects_usage_tokens_at_or_above_two_to_the_sixty_fourth() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = temp_file(&dir, "boundary.jsonl");
    let line = r#"{"outcome":"success","keyFingerprint":"key:aaaaaaaaaaaaaaaa","surface":"openai.chat","model":"model-a","atMs":5000,"usage":{"inputTokens":18446744073709551616,"outputTokens":2,"reasoningTokens":3,"cacheReadTokens":4,"cacheWriteTokens":5,"totalTokens":6}}"#;
    fs::write(&file, format!("{line}\n")).expect("write boundary line");
    let clock = ManualClock::new(6_000);
    let ledger = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock.clock()),
        persist_path: Some(file),
        ..UsageLedgerOptions::default()
    });
    assert_eq!(ledger.snapshot().totals.turns, 0);
    assert!(ledger.snapshot().recent.is_empty());
}
