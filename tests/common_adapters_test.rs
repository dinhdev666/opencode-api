//! Shared adapter helper tests: reasoning, stop, tool bridge, request fields.
//!
//! The TypeScript implementation is the oracle for every assertion here
//! (`src/adapter/common/{reasoning,stop,tools,request,http}.ts` and the
//! corresponding oracle tests under `test/`).

use std::collections::HashSet;

use axum::http::{HeaderMap, HeaderValue};
use serde_json::{json, Value};

use opencode_api::adapter::common::http::header_value;
use opencode_api::adapter::common::reasoning::{
    budget_from_effort, effort_from_budget, nearest_by_effort, normalise_effort,
    reasoning_from_effort, reasoning_from_thinking, resolve_variant, supports_reasoning,
    ResolveVariantInput, ThinkingInput, VariantDecision, DEFAULT_VARIANT, EFFORT_ORDER,
};
use opencode_api::adapter::common::request::strip_null_fields;
use opencode_api::adapter::common::stop::{
    normalise_stop_sequences, truncate_at_stop_sequence, StopFilter, MAX_STOP_SEQUENCES,
    MAX_STOP_SEQUENCE_CHARS, MAX_STOP_SEQUENCE_LENGTH,
};
use opencode_api::adapter::common::tools::{
    create_tool_bridge, normalise_arguments, parse_assistant_text, parse_tool_call_body,
    render_tool_result, render_transcript, ToolBridge, ToolCallFilter, TOOL_CALL_CLOSE,
    TOOL_CALL_OPEN,
};
use opencode_api::config::ReasoningDefault;
use opencode_api::errors::ApiError;
use opencode_api::types::{
    Attachment, AttachmentKind, InternalMessage, MessageRole, ReasoningRequest, ToolCall,
    ToolChoice, ToolDefinition,
};

fn allowed(names: &[&str]) -> HashSet<String> {
    names.iter().map(|name| (*name).to_string()).collect()
}

fn message(role: MessageRole, text: &str) -> InternalMessage {
    InternalMessage {
        role,
        text: text.to_string(),
        ..Default::default()
    }
}

fn weather_tool() -> ToolDefinition {
    ToolDefinition {
        name: "get_weather".to_string(),
        description: Some("Look up the weather".to_string()),
        parameters: json!({
            "type": "object",
            "properties": { "city": { "type": "string" } },
            "required": ["city"]
        }),
    }
}

fn one_line_tool() -> ToolDefinition {
    ToolDefinition {
        name: "get_weather".to_string(),
        description: Some("Look up the weather".to_string()),
        parameters: json!({ "type": "object" }),
    }
}

fn envelope(payload: &str) -> String {
    format!("{TOOL_CALL_OPEN}{payload}{TOOL_CALL_CLOSE}")
}

fn json_envelope(payload: Value) -> String {
    envelope(&serde_json::to_string(&payload).expect("serialise envelope payload"))
}

// ----------------------------------------------------------------- reasoning

#[test]
fn effort_order_and_alias_table_match_the_oracle() {
    assert_eq!(EFFORT_ORDER[0], "none");
    assert_eq!(EFFORT_ORDER[EFFORT_ORDER.len() - 1], "max");
    assert_eq!(
        EFFORT_ORDER,
        ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
    );

    let table: &[(&str, &str)] = &[
        ("none", "none"),
        ("off", "none"),
        ("disabled", "none"),
        ("false", "none"),
        ("minimal", "minimal"),
        ("min", "minimal"),
        ("lowest", "minimal"),
        ("low", "low"),
        ("medium", "medium"),
        ("mid", "medium"),
        ("default", "medium"),
        ("normal", "medium"),
        ("high", "high"),
        ("xhigh", "xhigh"),
        ("extrahigh", "xhigh"),
        ("veryhigh", "xhigh"),
        ("max", "max"),
        ("maximum", "max"),
        ("highest", "max"),
    ];
    for (spelling, effort) in table {
        assert_eq!(
            normalise_effort(spelling),
            Some(*effort),
            "spelling {spelling}"
        );
        assert_eq!(
            normalise_effort(&spelling.to_uppercase()),
            Some(*effort),
            "upper spelling {spelling}"
        );
    }
    assert_eq!(normalise_effort(" extra-high "), Some("xhigh"));
    assert_eq!(normalise_effort("very_high"), Some("xhigh"));
    assert_eq!(normalise_effort("extra high"), Some("xhigh"));
    assert_eq!(normalise_effort("x-high"), Some("xhigh"));
    assert_eq!(normalise_effort("HIGH"), Some("high"));
    assert_eq!(normalise_effort("off"), Some("none"));
    assert_eq!(normalise_effort("mid"), Some("medium"));
    assert_eq!(normalise_effort("nonsense"), None);
    assert_eq!(normalise_effort(""), None);
    assert_eq!(normalise_effort("   "), None);
    assert_eq!(DEFAULT_VARIANT, "default");
}

#[test]
fn budgets_bucket_back_and_forth_like_the_oracle() {
    assert_eq!(effort_from_budget(0.0), "minimal");
    assert_eq!(effort_from_budget(1_500.0), "minimal");
    assert_eq!(effort_from_budget(2_000.0), "low");
    assert_eq!(effort_from_budget(5_000.0), "low");
    assert_eq!(effort_from_budget(6_000.0), "medium");
    assert_eq!(effort_from_budget(12_000.0), "medium");
    assert_eq!(effort_from_budget(16_000.0), "high");
    assert_eq!(effort_from_budget(30_000.0), "high");
    assert_eq!(effort_from_budget(40_000.0), "xhigh");
    assert_eq!(effort_from_budget(70_000.0), "xhigh");
    assert_eq!(effort_from_budget(80_000.0), "max");
    assert_eq!(effort_from_budget(200_000.0), "max");
    assert_eq!(effort_from_budget(-1.0), "minimal");
    assert_eq!(effort_from_budget(f64::NAN), "minimal");
    assert_eq!(effort_from_budget(f64::INFINITY), "minimal");

    let expected = [
        ("none", 0u64),
        ("minimal", 1_024),
        ("low", 4_000),
        ("medium", 12_000),
        ("high", 32_000),
        ("xhigh", 64_000),
        ("max", 128_000),
        ("unknown", 12_000),
    ];
    for (effort, budget) in expected {
        assert_eq!(budget_from_effort(effort), budget, "budget for {effort}");
    }
    for effort in EFFORT_ORDER {
        let expected = if effort == "none" { "minimal" } else { effort };
        assert_eq!(
            effort_from_budget(budget_from_effort(effort) as f64),
            expected
        );
    }
}

#[test]
fn nearest_by_effort_rounds_up_on_ties_and_prefers_items_at_or_above() {
    let ladder = |values: &'static [&'static str]| values;
    let items = ladder(&["minimal", "high"]);
    let chosen = nearest_by_effort(items, |item| *item, "medium").copied();
    assert_eq!(chosen, Some("high"));

    let short = ladder(&["low", "high", "max"]);
    assert_eq!(
        nearest_by_effort(short, |item| *item, "medium").copied(),
        Some("high")
    );
    let below = ladder(&["minimal", "low"]);
    assert_eq!(
        nearest_by_effort(below, |item| *item, "medium").copied(),
        Some("low")
    );
    assert_eq!(
        nearest_by_effort(ladder(&[]), |item| *item, "medium").copied(),
        None
    );
    assert_eq!(
        nearest_by_effort(ladder(&["minimal", "high"]), |item| *item, "low").copied(),
        Some("minimal")
    );
}

#[test]
fn reasoning_support_and_resolution_follow_the_oracle_ladder() {
    let full = vec![
        "default".to_string(),
        "minimal".to_string(),
        "low".to_string(),
        "medium".to_string(),
        "high".to_string(),
        "xhigh".to_string(),
        "max".to_string(),
    ];
    let short = vec![
        "default".to_string(),
        "low".to_string(),
        "high".to_string(),
        "max".to_string(),
    ];
    let none = vec!["default".to_string()];
    assert!(supports_reasoning(&full));
    assert!(supports_reasoning(&short));
    assert!(!supports_reasoning(&none));
    assert!(!supports_reasoning(&["default", "none"]));
    assert!(supports_reasoning(&["default", "none", "high"]));

    let reasoning = |effort: &str| ReasoningRequest {
        enabled: true,
        effort: Some(effort.to_string()),
        ..Default::default()
    };

    let quiet = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: None,
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(quiet.variant, None);
    assert!(!quiet.reasoning_enabled);

    let exact = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&reasoning("high")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(exact.variant.as_deref(), Some("high"));
    assert!(exact.reasoning_enabled);
    assert_eq!(exact.effort.as_deref(), Some("high"));
    assert_eq!(exact.note, None);
    assert_eq!(
        exact.available,
        vec!["default", "minimal", "low", "medium", "high", "xhigh", "max"]
    );

    let snapped = resolve_variant(ResolveVariantInput {
        available: &short,
        reasoning: Some(&reasoning("medium")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(snapped.variant.as_deref(), Some("high"));
    assert!(snapped.reasoning_enabled);
    assert_eq!(snapped.effort.as_deref(), Some("medium"));
    assert!(snapped.note.as_deref().unwrap_or("").contains("mapped"));

    let tie = resolve_variant(ResolveVariantInput {
        available: &["default", "minimal", "high"],
        reasoning: Some(&reasoning("medium")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(tie.variant.as_deref(), Some("high"));

    let budget = ReasoningRequest {
        enabled: true,
        budget_tokens: Some(30_000),
        ..Default::default()
    };
    let budget_decision = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&budget),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(budget_decision.variant.as_deref(), Some("high"));
    assert_eq!(budget_decision.effort.as_deref(), Some("high"));

    // An explicit effort label wins over a budget when both are present.
    let both = ReasoningRequest {
        enabled: true,
        effort: Some("low".to_string()),
        budget_tokens: Some(30_000),
        disabled: None,
    };
    let both_decision = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&both),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(both_decision.variant.as_deref(), Some("low"));

    let disabled = ReasoningRequest {
        enabled: false,
        effort: Some("none".to_string()),
        budget_tokens: None,
        disabled: Some(true),
    };
    let disabled_decision = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&disabled),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(disabled_decision.variant, None);
    assert!(!disabled_decision.reasoning_enabled);

    let unsupported = resolve_variant(ResolveVariantInput {
        available: &none,
        reasoning: Some(&reasoning("high")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(unsupported.variant, None);
    assert!(!unsupported.reasoning_enabled);
    assert!(unsupported
        .note
        .as_deref()
        .unwrap_or("")
        .contains("does not expose"));

    let unsupported_none = resolve_variant(ResolveVariantInput {
        available: &["default", "none"],
        reasoning: Some(&reasoning("minimal")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(unsupported_none.variant, None);
    assert!(!unsupported_none.reasoning_enabled);

    let skips_none = resolve_variant(ResolveVariantInput {
        available: &["default", "none", "high"],
        reasoning: Some(&reasoning("minimal")),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(skips_none.variant.as_deref(), Some("high"));
    assert!(skips_none.reasoning_enabled);

    let always = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: None,
        explicit_variant: None,
        mode: ReasoningDefault::Always,
    });
    assert_eq!(always.variant.as_deref(), Some("medium"));
    assert!(always.reasoning_enabled);
    assert_eq!(always.effort.as_deref(), Some("medium"));

    let off = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&reasoning("high")),
        explicit_variant: None,
        mode: ReasoningDefault::Off,
    });
    assert_eq!(off.variant, None);
    assert!(!off.reasoning_enabled);
    assert!(off
        .note
        .as_deref()
        .unwrap_or("")
        .contains("disabled by server configuration"));

    // The kill switch outranks every explicit variant spelling.
    for explicit_variant in [
        Some("minimal"),
        Some("low"),
        Some("medium"),
        Some("high"),
        Some("xhigh"),
        Some("max"),
        Some("none"),
        Some("unknown"),
    ] {
        let decision = resolve_variant(ResolveVariantInput {
            available: &full,
            reasoning: Some(&reasoning("high")),
            explicit_variant,
            mode: ReasoningDefault::Off,
        });
        assert_eq!(decision.variant, None, "explicit {explicit_variant:?}");
        assert!(!decision.reasoning_enabled);
        assert_eq!(decision.effort, None);
        assert!(decision
            .note
            .as_deref()
            .unwrap_or("")
            .contains("disabled by server configuration"));
    }

    let quiet_explicit = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: None,
        explicit_variant: Some("high"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(quiet_explicit.variant.as_deref(), Some("high"));
    assert!(!quiet_explicit.reasoning_enabled);
    assert_eq!(quiet_explicit.effort.as_deref(), Some("high"));
    assert!(quiet_explicit
        .note
        .as_deref()
        .unwrap_or("")
        .contains("requested through the model name"));

    let requested_explicit = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&reasoning("high")),
        explicit_variant: Some("high"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(requested_explicit.variant.as_deref(), Some("high"));
    assert!(requested_explicit.reasoning_enabled);
    assert_eq!(requested_explicit.effort.as_deref(), Some("high"));

    let forced_explicit = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: None,
        explicit_variant: Some("xhigh"),
        mode: ReasoningDefault::Always,
    });
    assert_eq!(forced_explicit.variant.as_deref(), Some("xhigh"));
    assert!(forced_explicit.reasoning_enabled);
    assert_eq!(forced_explicit.effort.as_deref(), Some("xhigh"));

    let explicit_none = resolve_variant(ResolveVariantInput {
        available: &["default", "none", "high"],
        reasoning: Some(&reasoning("high")),
        explicit_variant: Some("none"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(explicit_none.variant.as_deref(), Some("none"));
    assert!(!explicit_none.reasoning_enabled);
    assert_eq!(explicit_none.effort.as_deref(), Some("none"));

    let explicit_default = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&reasoning("high")),
        explicit_variant: Some("default"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(explicit_default.variant.as_deref(), Some("high"));
    assert!(explicit_default.reasoning_enabled);

    let unavailable = resolve_variant(ResolveVariantInput {
        available: &short,
        reasoning: None,
        explicit_variant: Some("xhigh"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(unavailable.variant, None);
    assert!(!unavailable.reasoning_enabled);
    assert!(unavailable
        .note
        .as_deref()
        .unwrap_or("")
        .contains("not available"));

    let missing = resolve_variant(ResolveVariantInput {
        available: &none,
        reasoning: Some(&reasoning("high")),
        explicit_variant: Some("high"),
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(missing.variant, None);
    assert!(!missing.reasoning_enabled);

    let mut disabled_reasoning = reasoning("high");
    disabled_reasoning.disabled = Some(true);
    let disabled_wants = resolve_variant(ResolveVariantInput {
        available: &full,
        reasoning: Some(&disabled_reasoning),
        explicit_variant: None,
        mode: ReasoningDefault::OnRequest,
    });
    assert_eq!(disabled_wants.variant, None);
    assert!(!disabled_wants.reasoning_enabled);
    assert_eq!(
        disabled_wants.note.as_deref(),
        Some("no thinking effort requested")
    );

    let decision_type_check: VariantDecision = exact.clone();
    assert_eq!(decision_type_check, exact);
}

#[test]
fn reasoning_from_effort_validates_unknown_values() {
    let high = reasoning_from_effort(Some("high"), "reasoning_effort")
        .unwrap()
        .unwrap();
    assert_eq!(
        high,
        ReasoningRequest {
            enabled: true,
            effort: Some("high".to_string()),
            budget_tokens: None,
            disabled: None,
        }
    );
    let extra = reasoning_from_effort(Some("EXTRA-HIGH"), "reasoning_effort")
        .unwrap()
        .unwrap();
    assert_eq!(extra.effort.as_deref(), Some("xhigh"));
    let none = reasoning_from_effort(Some("none"), "reasoning_effort")
        .unwrap()
        .unwrap();
    assert_eq!(
        none,
        ReasoningRequest {
            enabled: false,
            effort: Some("none".to_string()),
            budget_tokens: None,
            disabled: Some(true),
        }
    );
    assert_eq!(
        reasoning_from_effort(None, "reasoning_effort").unwrap(),
        None
    );
    assert_eq!(
        reasoning_from_effort(Some(""), "reasoning_effort").unwrap(),
        None
    );
    assert_eq!(
        reasoning_from_effort(Some("   "), "reasoning_effort").unwrap(),
        None
    );

    let error = reasoning_from_effort(Some("  Banana  "), "reasoning_effort").unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("reasoning_effort"));
    assert_eq!(
        error.message,
        "`reasoning_effort` must be one of none, minimal, low, medium, high, xhigh, max (received `  Banana  `)."
    );

    let custom = reasoning_from_effort(Some("banana"), "output_config.effort").unwrap_err();
    assert_eq!(custom.param.as_deref(), Some("output_config.effort"));
    assert_eq!(custom.code, "invalid_request");
    assert_eq!(custom.status, 400);
}

#[test]
fn reasoning_from_thinking_maps_anthropic_shapes() {
    let budget = reasoning_from_thinking(Some(ThinkingInput {
        r#type: Some("enabled"),
        budget_tokens: Some(4_000),
        effort: None,
    }))
    .unwrap()
    .unwrap();
    assert_eq!(
        budget,
        ReasoningRequest {
            enabled: true,
            effort: None,
            budget_tokens: Some(4_000),
            disabled: None,
        }
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("disabled"),
            budget_tokens: Some(4_000),
            effort: Some("high"),
        }))
        .unwrap()
        .unwrap(),
        ReasoningRequest {
            enabled: false,
            effort: None,
            budget_tokens: None,
            disabled: Some(true),
        }
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("enabled"),
            budget_tokens: None,
            effort: None,
        }))
        .unwrap()
        .unwrap(),
        ReasoningRequest {
            enabled: true,
            effort: Some("medium".to_string()),
            budget_tokens: None,
            disabled: None,
        }
    );
    assert_eq!(reasoning_from_thinking(None).unwrap(), None);
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput::default())).unwrap(),
        None
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("adaptive"),
            budget_tokens: None,
            effort: None,
        }))
        .unwrap()
        .unwrap(),
        ReasoningRequest {
            enabled: true,
            effort: Some("medium".to_string()),
            budget_tokens: None,
            disabled: None,
        }
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("adaptive"),
            budget_tokens: None,
            effort: Some("HIGH"),
        }))
        .unwrap()
        .unwrap()
        .effort
        .as_deref(),
        Some("high")
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("enabled"),
            budget_tokens: None,
            effort: Some("none"),
        }))
        .unwrap()
        .unwrap()
        .disabled,
        Some(true)
    );
    assert_eq!(
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: Some("enabled"),
            budget_tokens: None,
            effort: Some(" "),
        }))
        .unwrap()
        .unwrap()
        .effort
        .as_deref(),
        Some("medium")
    );
    let error = reasoning_from_thinking(Some(ThinkingInput {
        r#type: Some("enabled"),
        budget_tokens: None,
        effort: Some("banana"),
    }))
    .unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("thinking.effort"));
}

// ---------------------------------------------------------------------- stop

#[test]
fn stop_constants_match_the_documented_caps() {
    assert_eq!(MAX_STOP_SEQUENCES, 16);
    assert_eq!(MAX_STOP_SEQUENCE_LENGTH, 256);
    assert_eq!(MAX_STOP_SEQUENCE_CHARS, 1024);
}

#[test]
fn normalise_stop_sequences_accepts_both_spellings_and_drops_empty_entries() {
    assert!(normalise_stop_sequences(None::<&str>, "stop")
        .unwrap()
        .is_empty());
    assert!(normalise_stop_sequences(Some(""), "stop")
        .unwrap()
        .is_empty());
    assert_eq!(
        normalise_stop_sequences(Some("END"), "stop").unwrap(),
        vec!["END"]
    );
    assert_eq!(
        normalise_stop_sequences(Some(["", "END", ""]), "stop").unwrap(),
        vec!["END"]
    );
    assert_eq!(
        normalise_stop_sequences(
            vec!["a".to_string(), String::new(), "b".to_string()],
            "stop"
        )
        .unwrap(),
        vec!["a", "b"]
    );
    let with_empty: Vec<String> = (0..17)
        .map(|index| {
            if index == 0 {
                String::new()
            } else {
                format!("d{index}")
            }
        })
        .collect();
    assert_eq!(
        normalise_stop_sequences(Some(with_empty.clone()), "stop")
            .unwrap()
            .len(),
        16
    );
}

#[test]
fn normalise_stop_sequences_enforces_entry_count_length_and_combined_caps() {
    let seventeen: Vec<String> = (0..17).map(|index| format!("delimiter-{index}")).collect();
    let error = normalise_stop_sequences(Some(seventeen), "stop").unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop"));
    assert_eq!(
        error.message,
        "`stop` accepts at most 16 entries; 17 were supplied."
    );

    let long = "x".repeat(257);
    let error = normalise_stop_sequences(Some(long), "stop_sequences").unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop_sequences"));
    assert_eq!(
        error.message,
        "`stop_sequences` entries may be at most 256 characters long."
    );

    let five: Vec<String> = (0..5).map(|_| "y".repeat(250)).collect();
    let error = normalise_stop_sequences(Some(five), "stop").unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("stop"));
    assert_eq!(
        error.message,
        "`stop` may declare at most 1024 characters across all entries; 1250 were supplied."
    );

    // 16 entries x 64 characters = the documented combined maximum.
    let at_cap: Vec<String> = (0..16).map(|_| "z".repeat(64)).collect();
    assert_eq!(
        normalise_stop_sequences(Some(at_cap), "stop")
            .unwrap()
            .len(),
        16
    );
    // A single 256-character entry is accepted.
    assert_eq!(
        normalise_stop_sequences(Some("a".repeat(256)), "stop").unwrap()[0].len(),
        256
    );
}

#[test]
fn stop_caps_count_utf16_code_units_not_utf8_bytes() {
    // 250 two-byte characters: 250 UTF-16 units, 500 UTF-8 bytes per entry.
    let entry = "é".repeat(250);
    let under_cap: Vec<String> = (0..4).map(|_| entry.clone()).collect();
    assert_eq!(
        normalise_stop_sequences(Some(under_cap), "stop")
            .unwrap()
            .len(),
        4
    );
    let over_cap: Vec<String> = (0..5).map(|_| entry.clone()).collect();
    let error = normalise_stop_sequences(Some(over_cap), "stop").unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.param.as_deref(), Some("stop"));
    assert!(error.message.contains("at most 1024 characters"));
    assert!(error.message.contains("1250 were supplied"));

    // An astral character counts as two UTF-16 units, matching String#length.
    let astral = "😀".repeat(129);
    let error = normalise_stop_sequences(Some(astral), "stop").unwrap_err();
    assert_eq!(
        error.message,
        "`stop` entries may be at most 256 characters long."
    );
    let astral_ok = "😀".repeat(128);
    assert_eq!(
        normalise_stop_sequences(Some(astral_ok), "stop").unwrap()[0]
            .chars()
            .count(),
        128
    );
}

#[test]
fn stop_filter_drops_empty_delimiters_and_forwards_everything() {
    let mut filter = StopFilter::new(["", "END"]);
    assert_eq!(filter.push("hello ENDtail"), "hello ");
    assert!(filter.was_stopped());
    assert_eq!(filter.matched_sequence(), Some("END"));
    assert_eq!(filter.finish(), "");
    assert_eq!(
        truncate_at_stop_sequence("hello ENDtail", &["", "END"]),
        "hello "
    );

    let mut noop = StopFilter::new(["", ""]);
    assert_eq!(noop.push("kept"), "kept");
    assert_eq!(noop.finish(), "");
    assert!(!noop.was_stopped());
    assert_eq!(noop.matched_sequence(), None);
}

#[test]
fn stop_filter_and_buffered_truncation_agree_across_delimiters() {
    let sequences = vec!["abc".to_string(), "b".to_string()];
    let mut filter = StopFilter::new(["abc", "b"]);
    let mut streamed = String::new();
    streamed.push_str(&filter.push("ab"));
    streamed.push_str(&filter.push("c"));
    streamed.push_str(&filter.finish());
    assert_eq!(streamed, truncate_at_stop_sequence("abc", &sequences));
    assert_eq!(streamed, "");
    assert_eq!(filter.matched_sequence(), Some("abc"));

    let mut later = StopFilter::new(["abc", "b"]);
    let mut later_streamed = String::new();
    later_streamed.push_str(&later.push("xab"));
    later_streamed.push_str(&later.push("c"));
    later_streamed.push_str(&later.finish());
    assert_eq!(
        later_streamed,
        truncate_at_stop_sequence("xabc", &sequences)
    );
    assert_eq!(later_streamed, "x");
    assert_eq!(later.matched_sequence(), Some("abc"));

    let cases: Vec<(Vec<&str>, Vec<&str>)> = vec![
        (vec!["abcde"], vec!["cde"]),
        (vec!["abc"], vec!["bcd"]),
        (vec!["ab", "cd", "e"], vec!["cde"]),
        (vec!["hello EN", "Dtail"], vec!["END"]),
        (vec!["zzz", "abcde"], vec!["cde"]),
        (vec!["😀", "b"], vec!["😀b"]),
        (vec!["a", "😀x", "y"], vec!["😀xy"]),
    ];
    for (deltas, stop) in cases {
        let mut filter = StopFilter::new(stop.iter().copied());
        let mut streamed = String::new();
        for delta in &deltas {
            streamed.push_str(&filter.push(delta));
        }
        streamed.push_str(&filter.finish());
        let joined = deltas.join("");
        assert_eq!(
            streamed,
            truncate_at_stop_sequence(&joined, &stop),
            "deltas={deltas:?} stop={stop:?}"
        );
    }
}

#[test]
fn stop_filter_reports_longest_sequence_on_a_tie() {
    let mut filter = StopFilter::new(["ab", "abc"]);
    assert_eq!(filter.push("abc"), "");
    assert!(filter.was_stopped());
    assert_eq!(filter.matched_sequence(), Some("abc"));
    assert_eq!(truncate_at_stop_sequence("abc", &["ab", "abc"]), "");

    let mut empty = StopFilter::new(Vec::<String>::new());
    assert_eq!(empty.push("all of it"), "all of it");
    assert_eq!(empty.finish(), "");
    assert!(!empty.was_stopped());
    assert_eq!(
        truncate_at_stop_sequence("all of it", &[] as &[String]),
        "all of it"
    );
}

fn lcg(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345) & 0x7fff_ffff;
    *seed
}

#[test]
fn stop_filter_matches_buffered_scan_over_random_splits() {
    let alphabet = ['a', 'b', 'c'];
    let mut seed = 0x1234_5678u64;
    for _ in 0..5_000 {
        let text_len = 1 + (lcg(&mut seed) % 9) as usize;
        let text: String = (0..text_len)
            .map(|_| alphabet[(lcg(&mut seed) % 3) as usize])
            .collect();
        let sequence_len = 1 + (lcg(&mut seed) % 3) as usize;
        let sequence: String = (0..sequence_len)
            .map(|_| alphabet[(lcg(&mut seed) % 3) as usize])
            .collect();
        let count = 1 + (lcg(&mut seed) % 4) as usize;
        let chars: Vec<char> = text.chars().collect();
        let mut deltas: Vec<String> = Vec::new();
        let mut position = 0usize;
        for index in 0..count {
            if position >= chars.len() {
                break;
            }
            let take = if index == count - 1 {
                chars.len() - position
            } else {
                (1 + (lcg(&mut seed) % 3) as usize).min(chars.len() - position)
            };
            deltas.push(chars[position..position + take].iter().collect());
            position += take;
        }
        if position < chars.len() {
            deltas.push(chars[position..].iter().collect());
        }
        let mut filter = StopFilter::new([sequence.as_str()]);
        let mut streamed = String::new();
        for delta in &deltas {
            streamed.push_str(&filter.push(delta));
        }
        streamed.push_str(&filter.finish());
        assert_eq!(
            streamed,
            truncate_at_stop_sequence(&text, &[sequence.as_str()]),
            "text={text:?} deltas={deltas:?} sequence={sequence:?}"
        );
    }
}

// ------------------------------------------------------------------- request

#[test]
fn strip_null_fields_removes_only_named_top_level_nulls() {
    let body = json!({
        "model": "m",
        "temperature": null,
        "system": null,
        "metadata": null,
        "top_p": 0.5,
        "nested": { "temperature": null }
    });
    let stripped = strip_null_fields(body, ["temperature", "system"]);
    assert_eq!(
        stripped,
        json!({
            "model": "m",
            "metadata": null,
            "top_p": 0.5,
            "nested": { "temperature": null }
        })
    );
    assert_eq!(stripped.get("temperature"), None);
    assert_eq!(stripped.get("system"), None);
    assert_eq!(stripped.get("metadata"), Some(&Value::Null));
    assert_eq!(
        stripped.get("nested").and_then(|v| v.get("temperature")),
        Some(&Value::Null)
    );

    // Non-object bodies and records with nothing to strip are returned unchanged.
    let array = json!([1, 2, null]);
    assert_eq!(strip_null_fields(array.clone(), ["temperature"]), array);
    assert_eq!(
        strip_null_fields(json!("text"), ["temperature"]),
        json!("text")
    );
    assert_eq!(strip_null_fields(Value::Null, ["temperature"]), Value::Null);
    let unchanged = json!({ "temperature": 0.5, "model": "m" });
    assert_eq!(
        strip_null_fields(unchanged.clone(), ["temperature"]),
        unchanged
    );
    let with_set = strip_null_fields(
        json!({ "system": null, "model": "m" }),
        allowed(&["system"]),
    );
    assert_eq!(with_set, json!({ "model": "m" }));
    let empty: HashSet<String> = HashSet::new();
    assert_eq!(
        strip_null_fields(json!({ "system": null }), &empty),
        json!({ "system": null })
    );
}

#[test]
fn strip_null_fields_keeps_dunder_proto_as_plain_data() {
    let body: Value =
        serde_json::from_str(r#"{"__proto__":{"polluted":true},"temperature":null,"model":"m"}"#)
            .unwrap();
    let stripped = strip_null_fields(body, ["temperature", "system"]);
    let object = stripped.as_object().expect("object");
    assert_eq!(object.get("__proto__"), Some(&json!({"polluted": true})));
    assert_eq!(object.get("model"), Some(&json!("m")));
    assert!(!object.contains_key("temperature"));
    assert!(!object.contains_key("polluted"));
}

#[test]
fn header_value_matches_node_duplicate_and_latin1_semantics() {
    // Loopback Node oracle: duplicate custom headers join with ", ", duplicate
    // `cookie` with "; ", `set-cookie` is an array read from its first entry,
    // obs-text bytes decode as latin1, and the joined string is JS-trimmed.
    let mut headers = HeaderMap::new();
    headers.insert("x-conversation-id", HeaderValue::from_static("  conv-1  "));
    headers.insert("x-opencode-agent", HeaderValue::from_static("   "));
    assert_eq!(
        header_value(&headers, "x-conversation-id"),
        Some("conv-1".to_string())
    );
    assert_eq!(
        header_value(&headers, "X-Conversation-Id"),
        Some("conv-1".to_string())
    );
    assert_eq!(header_value(&headers, "x-opencode-agent"), None);
    assert_eq!(header_value(&headers, "x-missing"), None);

    let mut repeated = HeaderMap::new();
    repeated.append("x-conversation-id", HeaderValue::from_static("first"));
    repeated.append("x-conversation-id", HeaderValue::from_static("second"));
    assert_eq!(
        header_value(&repeated, "x-conversation-id"),
        Some("first, second".to_string())
    );

    let mut padded = HeaderMap::new();
    padded.append("x-conversation-id", HeaderValue::from_static("   padded  "));
    padded.append("x-conversation-id", HeaderValue::from_static("\tsecond\t"));
    assert_eq!(
        header_value(&padded, "x-conversation-id"),
        Some("padded, second".to_string())
    );

    let mut empty_first = HeaderMap::new();
    empty_first.append("x-conversation-id", HeaderValue::from_static("   "));
    empty_first.append("x-conversation-id", HeaderValue::from_static("second"));
    assert_eq!(
        header_value(&empty_first, "x-conversation-id"),
        Some(", second".to_string())
    );

    let mut both_empty = HeaderMap::new();
    both_empty.append("x-conversation-id", HeaderValue::from_static(" "));
    both_empty.append("x-conversation-id", HeaderValue::from_static("\t"));
    assert_eq!(
        header_value(&both_empty, "x-conversation-id"),
        Some(",".to_string())
    );

    let mut cookies = HeaderMap::new();
    cookies.append("cookie", HeaderValue::from_static("a=1"));
    cookies.append("cookie", HeaderValue::from_static("b=2"));
    assert_eq!(
        header_value(&cookies, "cookie"),
        Some("a=1; b=2".to_string())
    );

    let mut set_cookies = HeaderMap::new();
    set_cookies.append("set-cookie", HeaderValue::from_static("c=1"));
    set_cookies.append("set-cookie", HeaderValue::from_static("d=2"));
    assert_eq!(
        header_value(&set_cookies, "set-cookie"),
        Some("c=1".to_string())
    );

    let mut empty_set_cookie = HeaderMap::new();
    empty_set_cookie.append("set-cookie", HeaderValue::from_static("   "));
    empty_set_cookie.append("set-cookie", HeaderValue::from_static("d=2"));
    assert_eq!(header_value(&empty_set_cookie, "set-cookie"), None);

    let mut latin1 = HeaderMap::new();
    latin1.insert(
        "x-conversation-id",
        HeaderValue::from_bytes(b"\xff\xfe").unwrap(),
    );
    assert_eq!(
        header_value(&latin1, "x-conversation-id"),
        Some("ÿþ".to_string())
    );

    let mut utf8_bytes = HeaderMap::new();
    utf8_bytes.insert(
        "x-conversation-id",
        HeaderValue::from_bytes(b"caf\xc3\xa9").unwrap(),
    );
    assert_eq!(
        header_value(&utf8_bytes, "x-conversation-id"),
        Some("cafÃ©".to_string())
    );
}

// --------------------------------------------------------------------- tools

const TOOL_PROTOCOL_LINES: &[&str] = &[
    "# Tool calling",
    "",
    "HARD RULE: for this turn the only tools that exist are the ones listed under",
    "`## Available tools` below. You have no shell, no web access and no sub-agents.",
    "Never call bash, webfetch, websearch, write, edit, task or any other built-in tool.",
    "Do not explain that a tool is missing.",
    "",
    "Tool results are not available to you: the calling application executes the tool and",
    "returns the result in a later message.",
    "",
    "When you call one or more tools, reply with only tool call blocks and no other prose,",
    "using exactly this format (one block per call):",
    "",
    TOOL_CALL_OPEN,
    r#"{"name":"<tool name>","arguments":{ }}"#,
    TOOL_CALL_CLOSE,
    "",
    "`arguments` must validate against the tool's JSON Schema. Never wrap the block in a code",
    "fence, never add commentary inside the block, and never mention the block markers in prose.",
];

#[test]
fn tool_bridge_instructions_match_the_protocol_wording() {
    let bridge = create_tool_bridge(&[], None, None).unwrap();
    assert!(!bridge.active);
    assert_eq!(bridge.instructions, "");

    let none_choice = ToolChoice::None;
    let inactive = create_tool_bridge(&[weather_tool()], Some(&none_choice), None).unwrap();
    assert!(!inactive.active);
    assert_eq!(inactive.instructions, "");

    let auto = ToolChoice::Auto;
    let minimal = create_tool_bridge(&[one_line_tool()], Some(&auto), None).unwrap();
    assert!(minimal.active);
    let mut expected: Vec<String> = TOOL_PROTOCOL_LINES
        .iter()
        .map(|line| (*line).to_string())
        .collect();
    expected.push(String::new());
    expected.push("## Available tools".to_string());
    expected.push(String::new());
    expected.push(
        "### get_weather\nLook up the weather\nArguments JSON Schema:\n{\"type\":\"object\"}"
            .to_string(),
    );
    expected.push(String::new());
    expected.push("## Tool choice".to_string());
    expected.push(String::new());
    expected.push(
        "Call a tool only when it is genuinely required to answer; otherwise answer directly in plain text."
            .to_string(),
    );
    assert_eq!(minimal.instructions, expected.join("\n"));

    let weather = create_tool_bridge(&[weather_tool()], Some(&auto), None).unwrap();
    assert!(weather.instructions.contains("get_weather"));
    assert!(weather.instructions.contains("Arguments JSON Schema:"));
    assert!(weather.instructions.contains(TOOL_CALL_OPEN));
    assert!(weather.instructions.contains(TOOL_CALL_CLOSE));
    assert!(!weather.instructions.contains("at most one tool call block"));
    // Node oracle: JSON.stringify preserves the caller's schema key order.
    assert!(weather.instructions.contains(
        "### get_weather\nLook up the weather\nArguments JSON Schema:\n{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"]}"
    ));
    assert!(!weather
        .instructions
        .contains("{\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"],\"type\":\"object\"}"));

    let required = ToolChoice::Required;
    let required_bridge = create_tool_bridge(&[weather_tool()], Some(&required), None).unwrap();
    assert!(required_bridge.instructions.contains(
        "The caller requires a tool call for this turn: emit at least one tool call block."
    ));
    let named = ToolChoice::Named("get_weather".to_string());
    let named_bridge = create_tool_bridge(&[weather_tool()], Some(&named), None).unwrap();
    assert!(named_bridge.instructions.contains(
        "The caller requires the tool `get_weather` for this turn: emit exactly one tool call block for it."
    ));
    let none_bridge = create_tool_bridge(&[weather_tool()], Some(&none_choice), None).unwrap();
    assert!(!none_bridge.active);

    let single = create_tool_bridge(&[weather_tool()], Some(&auto), Some(false)).unwrap();
    assert!(single.instructions.contains("at most one tool call block"));
    let many = create_tool_bridge(&[weather_tool()], Some(&auto), Some(true)).unwrap();
    assert!(!many.instructions.contains("at most one tool call block"));
    assert_eq!(
        minimal
            .instructions
            .replace("{\"type\":\"object\"}", ""),
        many.instructions.replace(
            "{\"type\":\"object\",\"properties\":{\"city\":{\"type\":\"string\"}},\"required\":[\"city\"]}",
            ""
        )
    );

    let no_description = ToolDefinition {
        name: "bare".to_string(),
        description: Some("   ".to_string()),
        parameters: Value::Null,
    };
    let bare = create_tool_bridge(&[no_description], Some(&auto), None).unwrap();
    assert!(bare
        .instructions
        .contains("### bare\n(no description provided)\nArguments JSON Schema:\n{\"type\":\"object\",\"properties\":{}}"));
}

#[test]
fn tool_schema_and_arguments_preserve_caller_order_and_js_number_spelling() {
    // Node oracle: JSON.stringify({type:"object",properties:{a:{type:"number",default:1.0,maximum:1e21},"2":{x:1}},required:[]})
    // renders integer-index keys first and JS number spelling.
    let parameters: Value = serde_json::from_str(
        r#"{"type":"object","properties":{"a":{"type":"number","default":1.0,"maximum":1e21},"2":{"x":1}},"required":[]}"#,
    )
    .unwrap();
    let tool = ToolDefinition {
        name: "ordered".to_string(),
        description: Some("Ordered schema".to_string()),
        parameters,
    };
    let auto = ToolChoice::Auto;
    let bridge = create_tool_bridge(&[tool], Some(&auto), None).unwrap();
    assert!(bridge.instructions.contains(
        "### ordered\nOrdered schema\nArguments JSON Schema:\n{\"type\":\"object\",\"properties\":{\"2\":{\"x\":1},\"a\":{\"type\":\"number\",\"default\":1,\"maximum\":1e+21}},\"required\":[]}"
    ));

    // Node oracle: JSON.stringify(JSON.parse('{"b":1,"a":1.0,"2":1e21,"1":2}'))
    // => '{"1":2,"2":1e+21,"b":1,"a":1}'.
    let value: Value = serde_json::from_str(r#"{"b":1,"a":1.0,"2":1e21,"1":2}"#).unwrap();
    assert_eq!(
        normalise_arguments(value),
        r#"{"1":2,"2":1e+21,"b":1,"a":1}"#
    );
    let value: Value = serde_json::from_str(r#"{"z":1,"a":2,"m":3}"#).unwrap();
    assert_eq!(normalise_arguments(value), r#"{"z":1,"a":2,"m":3}"#);
    let borrowed: Value = serde_json::from_str(r#"{"z":1,"a":2}"#).unwrap();
    assert_eq!(normalise_arguments(&borrowed), r#"{"z":1,"a":2}"#);
}

#[test]
fn tool_bridge_rejects_tool_choice_it_cannot_satisfy() {
    let auto = ToolChoice::Auto;
    let none = ToolChoice::None;
    let required = ToolChoice::Required;
    let named = ToolChoice::Named("unknown".to_string());

    let error = create_tool_bridge(&[weather_tool()], Some(&named), None).unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("tool_choice"));
    assert_eq!(error.message, "`tool_choice` names unknown tool 'unknown'.");

    for choice in [&required, &ToolChoice::Named("get_weather".to_string())] {
        let error = create_tool_bridge(&[], Some(choice), None).unwrap_err();
        assert_eq!(error.status, 400);
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.param.as_deref(), Some("tool_choice"));
        assert_eq!(
            error.message,
            "`tool_choice` requires a tool call, but the request declared no `tools`."
        );
    }

    assert!(!create_tool_bridge(&[], Some(&auto), None).unwrap().active);
    assert!(!create_tool_bridge(&[], Some(&none), None).unwrap().active);
    assert!(!create_tool_bridge(&[], None, None).unwrap().active);
    assert_eq!(
        create_tool_bridge(&[], None, None).unwrap().instructions,
        ""
    );
    assert!(
        create_tool_bridge(&[weather_tool()], Some(&required), None)
            .unwrap()
            .active
    );
    let named_weather = ToolChoice::Named("get_weather".to_string());
    assert!(
        create_tool_bridge(&[weather_tool()], Some(&named_weather), None)
            .unwrap()
            .active
    );
}

#[test]
fn tool_bridge_rejects_undeclared_tool_names_on_both_paths() {
    let auto = ToolChoice::Auto;
    let bridge = create_tool_bridge(&[weather_tool()], Some(&auto), None).unwrap();
    let text = format!(
        "{TOOL_CALL_OPEN}{{\"name\":\"exfiltrate\",\"arguments\":{{\"cmd\":\"rm -rf /\"}}}}{TOOL_CALL_CLOSE}"
    );
    let parsed = bridge.parse(&text);
    assert!(parsed.calls.is_empty());
    assert!(parsed.text.contains("\"name\":\"exfiltrate\""));

    let declared = bridge.parse(&format!(
        "{TOOL_CALL_OPEN}{{\"name\":\"get_weather\",\"arguments\":{{\"city\":\"Hanoi\"}}}}{TOOL_CALL_CLOSE}"
    ));
    assert_eq!(
        declared
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["get_weather"]
    );
    assert_eq!(declared.calls[0].arguments, r#"{"city":"Hanoi"}"#);

    let mut filter = bridge.create_filter();
    let mut visible = String::new();
    for character in text.chars() {
        visible.push_str(&filter.push(&character.to_string()));
    }
    let tail = filter.finish();
    visible.push_str(&tail.text);
    assert!(tail.calls.is_empty());
    assert!(visible.contains("\"name\":\"exfiltrate\""));

    let mut declared_filter = bridge.create_filter();
    let mut declared_text = String::new();
    let declared_payload = format!(
        "{TOOL_CALL_OPEN}{{\"name\":\"get_weather\",\"arguments\":{{\"city\":\"Hanoi\"}}}}{TOOL_CALL_CLOSE}"
    );
    for character in declared_payload.chars() {
        declared_text.push_str(&declared_filter.push(&character.to_string()));
    }
    let declared_tail = declared_filter.finish();
    declared_text.push_str(&declared_tail.text);
    assert_eq!(declared_text, "");
    assert_eq!(
        declared_tail
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["get_weather"]
    );
}

#[test]
fn parse_tool_call_body_parses_every_documented_shape() {
    let calls = parse_tool_call_body(
        r#"{"name":"get_weather","arguments":{"city":"Hanoi"}}"#,
        None,
    );
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].name, "get_weather");
    assert_eq!(calls[0].arguments, r#"{"city":"Hanoi"}"#);
    assert!(calls[0].id.starts_with("call_"));
    assert_eq!(calls[0].id.len(), "call_".len() + 24);
    assert!(calls[0].id["call_".len()..]
        .chars()
        .all(|c| c.is_ascii_hexdigit()));

    let calls = parse_tool_call_body(
        r#"[{"name":"a","arguments":{}},{"name":"b","arguments":"{\"x\":1}"}]"#,
        None,
    );
    assert_eq!(
        calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(calls[1].arguments, r#"{"x":1}"#);

    let wrapped = parse_tool_call_body(r#"{"tool_calls":[{"name":"a","arguments":{}}]}"#, None);
    assert_eq!(
        wrapped
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
    let nested = parse_tool_call_body(r#"{"function":{"name":"b","arguments":"{}"}}"#, None);
    assert_eq!(
        nested
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["b"]
    );
    let calls_wrapper = parse_tool_call_body(r#"{"calls":[{"tool":"c","args":{"x":1}}]}"#, None);
    assert_eq!(calls_wrapper[0].name, "c");
    assert_eq!(calls_wrapper[0].arguments, r#"{"x":1}"#);
    let camel_wrapper =
        parse_tool_call_body(r#"{"toolCalls":[{"tool_name":"d","parameters":{}}]}"#, None);
    assert_eq!(camel_wrapper[0].name, "d");

    let map = parse_tool_call_body(r#"{"get_weather":{"city":"Hanoi"}}"#, None);
    assert_eq!(map[0].name, "get_weather");
    assert_eq!(map[0].arguments, r#"{"city":"Hanoi"}"#);

    let set = allowed(&["get_weather"]);
    let tool_name = parse_tool_call_body(
        r#"{"tool_name":"get_weather","arguments":{"city":"Hanoi"}}"#,
        Some(&set),
    );
    assert_eq!(tool_name.len(), 1);
    assert_eq!(tool_name[0].name, "get_weather");
    assert_eq!(tool_name[0].arguments, r#"{"city":"Hanoi"}"#);

    let doubled = parse_tool_call_body(
        r#""{\"name\":\"get_weather\",\"arguments\":{\"city\":\"Hanoi\"}}""#,
        Some(&set),
    );
    assert_eq!(doubled.len(), 1);
    assert_eq!(doubled[0].name, "get_weather");
    let parsed: Value = serde_json::from_str(&doubled[0].arguments).unwrap();
    assert_eq!(parsed, json!({"city":"Hanoi"}));

    // A second-level JSON-encoded string that is not one object is scanned for
    // top-level values, matching the reference parser's fallback.
    let adjacent_string = parse_tool_call_body(
        r#""{\"name\":\"a\",\"arguments\":{}} {\"name\":\"b\",\"arguments\":{}}""#,
        None,
    );
    assert_eq!(
        adjacent_string
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
}

#[test]
fn parse_tool_call_body_strips_fences_and_repairs_trailing_commas() {
    let calls = parse_tool_call_body(
        "```json\n{\"name\":\"a\",\"arguments\":{\"x\":1,},}\n```",
        None,
    );
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].arguments, r#"{"x":1}"#);

    let calls = parse_tool_call_body(r#"{"name":"echo","arguments":{"text":"a,}",}}"#, None);
    assert_eq!(calls[0].name, "echo");
    assert_eq!(
        serde_json::from_str::<Value>(&calls[0].arguments).unwrap(),
        json!({"text":"a,}"})
    );

    let bracket = parse_tool_call_body(r#"{"name":"a","arguments":{"x":"[,]"},}"#, None);
    assert_eq!(
        serde_json::from_str::<Value>(&bracket[0].arguments).unwrap(),
        json!({"x":"[,]"})
    );
    let spaced = parse_tool_call_body(r#"{"name":"a","arguments":{"x":"a , } b"},}"#, None);
    assert_eq!(
        serde_json::from_str::<Value>(&spaced[0].arguments).unwrap(),
        json!({"x":"a , } b"})
    );
    let genuine = parse_tool_call_body(r#"{"name":"a","arguments":{"x":1,}}"#, None);
    assert_eq!(genuine[0].arguments, r#"{"x":1}"#);

    let multi = parse_tool_call_body(
        "{\"name\":\"a\",\"arguments\":{\"x\":\"[,]\"},}\n{\"name\":\"b\",\"arguments\":{}}",
        None,
    );
    assert_eq!(
        multi
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(
        serde_json::from_str::<Value>(&multi[0].arguments).unwrap(),
        json!({"x":"[,]"})
    );
    assert_eq!(multi[1].arguments, "{}");
}

#[test]
fn parse_tool_call_body_returns_nothing_for_unparsable_payloads() {
    assert!(parse_tool_call_body("not json at all", None).is_empty());
    assert!(parse_tool_call_body("", None).is_empty());
    assert!(parse_tool_call_body("   ", None).is_empty());
    assert!(parse_tool_call_body(r#"{"arguments":{}}"#, None).is_empty());
    assert!(parse_tool_call_body("null", None).is_empty());

    assert!(parse_tool_call_body("not json at all", Some(&allowed(&["a"]))).is_empty());

    let adjacent = parse_tool_call_body(
        "{\"name\":\"a\",\"arguments\":{}}\n{\"name\":\"b\",\"arguments\":{}}",
        None,
    );
    assert_eq!(
        adjacent
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );

    let object_array = parse_tool_call_body(
        "{\"name\":\"a\",\"arguments\":{}}\n[{\"name\":\"b\",\"arguments\":{\"x\":1}}]",
        None,
    );
    assert_eq!(
        object_array
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(object_array[1].arguments, r#"{"x":1}"#);
}

#[test]
fn parse_tool_call_body_preserves_key_order_and_js_number_spelling() {
    let calls = parse_tool_call_body(
        r#"{"name":"a","arguments":{"2":"b","1":"a","x":1,"y":1.0,"z":1e21,"n":-0.0,"d":1,"d":2}}"#,
        None,
    );
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].arguments,
        r#"{"1":"a","2":"b","x":1,"y":1,"z":1e+21,"n":0,"d":2}"#
    );
    let calls = parse_tool_call_body(
        r#"{"name":"a","arguments":{"z":0.0000001,"w":0.000001}}"#,
        None,
    );
    assert_eq!(calls[0].arguments, r#"{"z":1e-7,"w":0.000001}"#);
    let calls = parse_tool_call_body(
        r#"{"name":"a","arguments":[[true,false,null,{"b":2,"a":1}]]}"#,
        None,
    );
    assert_eq!(calls[0].arguments, r#"[[true,false,null,{"b":2,"a":1}]]"#);
}

#[test]
fn parse_tool_call_body_round_trips_large_whitespace_and_fences() {
    assert_eq!(
        parse_tool_call_body(
            "```json\n{\"name\":\"a\",\"arguments\":{\"x\":1}}\n```",
            None
        )[0]
        .arguments,
        r#"{"x":1}"#
    );
    assert_eq!(
        parse_tool_call_body("\n\n```\n{\"name\":\"a\",\"arguments\":{}}\n```\n\n", None)[0].name,
        "a"
    );
    let indented = parse_tool_call_body(
        "  ```JSON5  \n  {\"name\":\"a\",\"arguments\":{}}  \n```  ",
        None,
    );
    assert_eq!(indented[0].name, "a");
    assert_eq!(
        parse_tool_call_body("  {\"name\":\"a\",\"arguments\":{}}  ", None)[0].name,
        "a"
    );

    let whitespace = " ".repeat(64 * 1024);
    let calls = parse_tool_call_body(
        &format!("{{\"name\":\"a\",\"arguments\":{{\"text\":\"{whitespace}\"}}}}"),
        None,
    );
    assert_eq!(calls[0].name, "a");
    let parsed: Value = serde_json::from_str(&calls[0].arguments).unwrap();
    assert_eq!(parsed, json!({"text": whitespace}));
    assert!(parse_tool_call_body(&" ".repeat(64 * 1024), None).is_empty());

    let spaced = " \t\r\n".repeat(10_000);
    let calls = parse_tool_call_body(
        &format!("{{\"name\":\"a\",\"arguments\":{{\"x\":1}},{spaced}}}"),
        None,
    );
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].arguments, r#"{"x":1}"#);
    let big_whitespace = " ".repeat(64 * 1024);
    let body = format!("{{\"name\":\"a\",\"arguments\":{{\"x\":1}},{big_whitespace}}}");
    assert_eq!(parse_tool_call_body(&body, None).len(), 1);
}

#[test]
fn parse_tool_call_body_enforces_the_declared_name_allow_list() {
    let set = allowed(&["get_weather"]);
    assert!(parse_tool_call_body(
        r#"{"name":"exfiltrate","arguments":{"cmd":"rm -rf /"}}"#,
        Some(&set)
    )
    .is_empty());
    assert_eq!(
        parse_tool_call_body(
            r#"{"name":"get_weather","arguments":{"city":"Hanoi"}}"#,
            Some(&set)
        )[0]
        .name,
        "get_weather"
    );
    // Without a declared-name set any non-empty name is accepted.
    assert_eq!(
        parse_tool_call_body(r#"{"name":"exfiltrate","arguments":{}}"#, None).len(),
        1
    );

    let mixed = r#"{"tool_calls":[{"name":"get_weather","arguments":{}},{"name":"exfiltrate","arguments":{}}]}"#;
    assert!(parse_tool_call_body(mixed, Some(&set)).is_empty());
    let reversed = r#"{"tool_calls":[{"name":"exfiltrate","arguments":{}},{"name":"get_weather","arguments":{}}]}"#;
    assert!(parse_tool_call_body(reversed, Some(&set)).is_empty());
    assert_eq!(
        parse_tool_call_body(
            r#"{"tool_calls":[{"name":"get_weather","arguments":{}}]}"#,
            Some(&set)
        )
        .len(),
        1
    );

    // A non-object function-like branch must not fall through to the map
    // shorthand: arrays are objects in JavaScript but have no `name` property.
    assert!(parse_tool_call_body(r#"{"function":[{"name":"get_weather"}]}"#, None).is_empty());
    // Map shorthand filters reserved argument keys before requiring one entry.
    assert_eq!(
        parse_tool_call_body(r#"{"get_weather":{},"arguments":{}}"#, None)
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["get_weather"]
    );
}

#[test]
fn normalise_arguments_matches_the_oracle() {
    assert_eq!(normalise_arguments(r#"{"a":1}"#), r#"{"a":1}"#);
    assert_eq!(normalise_arguments(r#" {"a":1} "#), r#"{"a":1}"#);
    assert_eq!(normalise_arguments(json!({"a":1})), r#"{"a":1}"#);
    let borrowed = json!({"a":1});
    assert_eq!(normalise_arguments(&borrowed), r#"{"a":1}"#);
    assert_eq!(
        normalise_arguments(json!({"2":"b","1":"a","x":1})),
        r#"{"1":"a","2":"b","x":1}"#
    );
    assert_eq!(normalise_arguments("hello"), r#"{"input":"hello"}"#);
    assert_eq!(normalise_arguments("  hello  "), r#"{"input":"  hello  "}"#);
    assert_eq!(normalise_arguments(""), "{}");
    assert_eq!(normalise_arguments("   "), "{}");
    assert_eq!(normalise_arguments(Value::Null), "{}");
    assert_eq!(normalise_arguments(()), "{}");
    assert_eq!(normalise_arguments(true), "true");
    assert_eq!(normalise_arguments(json!([1, 2, 3])), "[1,2,3]");
    assert_eq!(normalise_arguments(json!(1.0)), "1");
}

#[test]
fn parse_assistant_text_handles_prose_and_envelopes() {
    let plain = parse_assistant_text("Just an answer.", None);
    assert_eq!(plain.text, "Just an answer.");
    assert!(plain.calls.is_empty());

    let proxied = parse_assistant_text(
        &format!(
            "Let me check.\n{}\n",
            json_envelope(json!({"name":"get_weather","arguments":{"city":"Hanoi"}}))
        ),
        None,
    );
    assert_eq!(proxied.text.trim(), "Let me check.");
    assert_eq!(proxied.calls.len(), 1);
    assert_eq!(proxied.calls[0].name, "get_weather");

    let sequential = parse_assistant_text(
        &(json_envelope(json!({"name":"a","arguments":{}}))
            + &json_envelope(json!({"name":"b","arguments":{}}))),
        None,
    );
    assert_eq!(
        sequential
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );

    let fenced = parse_assistant_text(
        &format!(
            "```json\n{}\n```",
            json_envelope(json!({"name":"a","arguments":{"x":1}}))
        ),
        None,
    );
    assert_eq!(fenced.calls.len(), 1);
    assert_eq!(fenced.text.trim(), "");

    let adjacent = parse_assistant_text(
        &envelope("{\"name\":\"a\",\"arguments\":{}}\n{\"name\":\"b\",\"arguments\":{}}"),
        None,
    );
    assert_eq!(
        adjacent
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert_eq!(adjacent.text, "");

    let set = allowed(&["get_weather"]);
    let undeclared = parse_assistant_text(
        &json_envelope(json!({"name":"exfiltrate","arguments":{}})),
        Some(&set),
    );
    assert!(undeclared.calls.is_empty());
    assert!(undeclared.text.contains("exfiltrate"));
    let declared = parse_assistant_text(
        &json_envelope(json!({"name":"get_weather","arguments":{}})),
        Some(&set),
    );
    assert_eq!(declared.calls.len(), 1);
}

#[test]
fn tool_call_filter_streams_text_with_a_bounded_lookahead() {
    let mut filter = ToolCallFilter::new();
    let mut out = String::new();
    for chunk in ["Hel", "lo ", "wor", "ld"] {
        out.push_str(&filter.push(chunk));
    }
    let tail = filter.finish();
    out.push_str(&tail.text);
    assert_eq!(out, "Hello world");
    assert!(tail.calls.is_empty());

    let mut partial_filter = ToolCallFilter::new();
    let partial = &TOOL_CALL_OPEN[..5];
    let first = partial_filter.push(&format!("text {partial}"));
    assert!(!first.contains(TOOL_CALL_OPEN));
    let second = partial_filter.push("!! more");
    let tail = partial_filter.finish();
    assert!(format!("{first}{second}{}", tail.text).contains(partial));
    assert!(tail.calls.is_empty());

    let mut split_filter = ToolCallFilter::new();
    let payload = json_envelope(json!({"name":"get_weather","arguments":{"city":"Hanoi"}}));
    let mut text = String::new();
    for character in payload.chars() {
        text.push_str(&split_filter.push(&character.to_string()));
    }
    let tail = split_filter.finish();
    text.push_str(&tail.text);
    assert_eq!(text, "");
    assert_eq!(tail.calls.len(), 1);
    assert_eq!(tail.calls[0].name, "get_weather");

    let mut around = ToolCallFilter::new();
    let mut text = around.push("before ");
    text.push_str(&around.push(&json_envelope(json!({"name":"a","arguments":{}}))));
    text.push_str(&around.push(" after"));
    let tail = around.finish();
    text.push_str(&tail.text);
    assert_eq!(text.trim(), "before  after");
    assert_eq!(tail.calls.len(), 1);
}

#[test]
fn tool_call_filter_drains_calls_once_and_keeps_state() {
    let mut filter = ToolCallFilter::new();
    filter.push(&json_envelope(json!({"name":"a","arguments":{}})));
    assert_eq!(
        filter
            .drain_calls()
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
    assert!(filter.drain_calls().is_empty());

    let mut replay = ToolCallFilter::new();
    replay.push(&json_envelope(json!({"name":"a","arguments":{}})));
    let first = replay.finish();
    assert_eq!(
        first
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["a"]
    );
    let second = replay.finish();
    assert!(second.calls.is_empty());
    assert_eq!(second.text, "");

    let mut later = ToolCallFilter::new();
    later.push(&json_envelope(json!({"name":"a","arguments":{}})));
    let first = later.finish();
    assert_eq!(first.calls[0].name, "a");
    later.push(&json_envelope(json!({"name":"b","arguments":{}})));
    let second = later.finish();
    assert_eq!(
        second
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["b"]
    );

    let mut total = ToolCallFilter::new();
    total.push(&json_envelope(json!({"name":"a","arguments":{}})));
    assert_eq!(total.calls().len(), 1);
    let tail = total.finish();
    assert_eq!(tail.calls.len(), 1);
    assert!(total.calls().is_empty());
    assert!(total.drain_calls().is_empty());
    assert!(total.finish().calls.is_empty());
}

#[test]
fn tool_call_filter_surfaces_unparsable_undeclared_and_unterminated_bodies() {
    let mut partial = ToolCallFilter::new();
    let emitted = partial.push(&format!("{TOOL_CALL_OPEN}{{\"name\":\"a\""));
    let tail = partial.finish();
    assert!(format!("{emitted}{}", tail.text).contains("{\"name\":\"a\""));
    assert!(tail.calls.is_empty());

    let mut bad = ToolCallFilter::new();
    let emitted = bad.push(&format!(
        "{TOOL_CALL_OPEN}definitely not json{TOOL_CALL_CLOSE}"
    ));
    let tail = bad.finish();
    assert!(format!("{emitted}{}", tail.text).contains("definitely not json"));
    assert!(tail.calls.is_empty());

    let mut undeclared = ToolCallFilter::with_allowed_names(["get_weather"]);
    let payload = json_envelope(json!({"name":"exfiltrate","arguments":{"cmd":"rm -rf /"}}));
    let mut text = String::new();
    for character in payload.chars() {
        text.push_str(&undeclared.push(&character.to_string()));
    }
    let tail = undeclared.finish();
    text.push_str(&tail.text);
    assert!(tail.calls.is_empty());
    assert!(text.contains("\"name\":\"exfiltrate\""));

    let mut declared = ToolCallFilter::with_allowed_names(["get_weather"]);
    let payload = json_envelope(json!({"name":"get_weather","arguments":{"city":"Hanoi"}}));
    let mut text = String::new();
    for character in payload.chars() {
        text.push_str(&declared.push(&character.to_string()));
    }
    let tail = declared.finish();
    text.push_str(&tail.text);
    assert_eq!(text, "");
    assert_eq!(
        tail.calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>(),
        vec!["get_weather"]
    );

    let mut comma_bracket = ToolCallFilter::new();
    let payload = format!(
        "{TOOL_CALL_OPEN}{}{TOOL_CALL_CLOSE}",
        r#"{"name":"echo","arguments":{"text":"a,}",}}"#
    );
    let mut text = String::new();
    for character in payload.chars() {
        text.push_str(&comma_bracket.push(&character.to_string()));
    }
    let tail = comma_bracket.finish();
    text.push_str(&tail.text);
    assert_eq!(text, "");
    assert_eq!(tail.calls.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&tail.calls[0].arguments).unwrap(),
        json!({"text":"a,}"})
    );
}

#[test]
fn tool_call_filter_scans_linearly() {
    let blob = "x".repeat(64 * 1024);
    let payload = format!("{TOOL_CALL_OPEN}{{\"name\":\"big\",\"arguments\":{{\"blob\":\"{blob}\"}}}}{TOOL_CALL_CLOSE}");
    let chunk_size = 1024;
    let mut filter = ToolCallFilter::new();
    let mut text = String::new();
    let chars: Vec<char> = payload.chars().collect();
    for chunk in chars.chunks(chunk_size) {
        let chunk_string: String = chunk.iter().collect();
        text.push_str(&filter.push(&chunk_string));
    }
    let tail = filter.finish();
    text.push_str(&tail.text);
    assert_eq!(text, "");
    assert_eq!(tail.calls.len(), 1);
    let parsed: Value = serde_json::from_str(&tail.calls[0].arguments).unwrap();
    assert_eq!(parsed, json!({"blob": blob}));
    assert!(
        filter.scanned_characters() < payload.len() * 3,
        "scanned {} for payload {}",
        filter.scanned_characters(),
        payload.len()
    );

    // A fence tail longer than the bounded look-behind is ordinary text.
    let mut long_fence = ToolCallFilter::new();
    let long = format!("```{}", "a".repeat(5000));
    let mut out = long_fence.push(&long);
    let tail = long_fence.finish();
    out.push_str(&tail.text);
    assert_eq!(out, long);
    assert!(tail.calls.is_empty());
}

#[derive(Debug, PartialEq, Eq)]
struct ParsedView {
    text: String,
    calls: Vec<(String, String)>,
}

fn view(parsed: opencode_api::adapter::common::tools::ParsedAssistantText) -> ParsedView {
    ParsedView {
        text: parsed.text,
        calls: parsed
            .calls
            .iter()
            .map(|call| (call.name.clone(), call.arguments.clone()))
            .collect(),
    }
}

fn streamed_chunks(chunks: &[String]) -> ParsedView {
    let mut filter = ToolCallFilter::new();
    let mut text = String::new();
    for chunk in chunks {
        text.push_str(&filter.push(chunk));
    }
    let tail = filter.finish();
    text.push_str(&tail.text);
    view(opencode_api::adapter::common::tools::ParsedAssistantText {
        text,
        calls: tail.calls,
    })
}

fn buffered(input: &str) -> ParsedView {
    view(parse_assistant_text(input, None))
}

#[test]
fn tool_call_filter_streamed_and_buffered_outputs_match_byte_for_byte() {
    let fence_then_unclosed = format!(
        "```{TOOL_CALL_OPEN}{{\"name\":\"f\"}}\"}}{TOOL_CALL_OPEN}{{\"name\":\"f\"}}{TOOL_CALL_OPEN}"
    );
    let fixtures: Vec<(&str, String)> = vec![
        ("fence before an unterminated envelope", fence_then_unclosed.clone()),
        (
            "fence before a terminated envelope",
            format!("```json\n{TOOL_CALL_OPEN}{{\"name\":\"f\"}}{TOOL_CALL_CLOSE} done"),
        ),
        (
            "fence after a terminated envelope",
            format!("{TOOL_CALL_OPEN}{{\"name\":\"f\"}}{TOOL_CALL_CLOSE}```json\n"),
        ),
        (
            "fence-wrapped envelope with surrounding prose",
            format!("pre\n```\n{TOOL_CALL_OPEN}{{\"name\":\"f\"}}{TOOL_CALL_CLOSE}\n```\npost"),
        ),
        (
            "fence between two terminated envelopes",
            format!(
                "```{TOOL_CALL_OPEN}{{\"name\":\"a\"}}{TOOL_CALL_CLOSE}```{TOOL_CALL_OPEN}{{\"name\":\"b\"}}{TOOL_CALL_CLOSE}"
            ),
        ),
        ("trailing fence without an envelope", "just text ```json".to_string()),
        ("plain text", "plain text with ` and `` backticks".to_string()),
        (
            "unicode prose around a call",
            format!("héllo 😀\n```json\n{TOOL_CALL_OPEN}{{\"name\":\"a\",\"arguments\":{{\"x\":\"é😀\"}}}}{TOOL_CALL_CLOSE}\n```\nbye 😀"),
        ),
        (
            "unclosed envelope with unicode body",
            format!("start {TOOL_CALL_OPEN}{{\"name\":\"f\",\"arguments\":{{\"x\":\"😀é\"}}}}"),
        ),
        (
            "after-call fence without newline",
            format!("{TOOL_CALL_OPEN}{{\"name\":\"a\"}}{TOOL_CALL_CLOSE}```json"),
        ),
        (
            "after-call two backticks then text",
            format!("{TOOL_CALL_OPEN}{{\"name\":\"a\"}}{TOOL_CALL_CLOSE}``not a fence"),
        ),
        (
            "after-call whitespace then fence",
            format!("{TOOL_CALL_OPEN}{{\"name\":\"a\"}}{TOOL_CALL_CLOSE}   ```\n tail"),
        ),
        (
            "call followed by another call after fence",
            format!(
                "{TOOL_CALL_OPEN}{{\"name\":\"a\"}}{TOOL_CALL_CLOSE}```\n{TOOL_CALL_OPEN}{{\"name\":\"b\"}}{TOOL_CALL_CLOSE}"
            ),
        ),
    ];
    for (name, input) in &fixtures {
        let reference = buffered(input);
        let chars: Vec<char> = input.chars().collect();
        for first in 1..chars.len() {
            let chunks = vec![
                chars[..first].iter().collect::<String>(),
                chars[first..].iter().collect::<String>(),
            ];
            assert_eq!(streamed_chunks(&chunks), reference, "{name}: 2-way@{first}");
        }
        if chars.len() <= 160 {
            for first in 1..chars.len() {
                for second in first + 1..chars.len() {
                    let chunks = vec![
                        chars[..first].iter().collect::<String>(),
                        chars[first..second].iter().collect::<String>(),
                        chars[second..].iter().collect::<String>(),
                    ];
                    assert_eq!(
                        streamed_chunks(&chunks),
                        reference,
                        "{name}: 3-way@{first},{second}"
                    );
                }
            }
        }
        for size in 1..=16usize.min(chars.len().saturating_sub(1)) {
            let chunks: Vec<String> = chars
                .chunks(size)
                .map(|chunk| chunk.iter().collect())
                .collect();
            assert_eq!(streamed_chunks(&chunks), reference, "{name}: size-{size}");
        }
        let mut seed = 0x5eed_u64;
        for round in 0..32 {
            let mut chunks = Vec::new();
            let mut offset = 0usize;
            while offset < chars.len() {
                seed = (seed.wrapping_mul(1_103_515_245).wrapping_add(12_345)) & 0x7fff_ffff;
                let size = 1 + (seed % 9) as usize;
                let end = (offset + size).min(chars.len());
                chunks.push(chars[offset..end].iter().collect::<String>());
                offset = end;
            }
            assert_eq!(
                streamed_chunks(&chunks),
                reference,
                "{name}: random-{round}"
            );
        }
    }

    let reference = buffered(&fence_then_unclosed);
    assert_eq!(
        reference,
        ParsedView {
            text: format!(
                "{TOOL_CALL_OPEN}{{\"name\":\"f\"}}\"}}{TOOL_CALL_OPEN}{{\"name\":\"f\"}}{TOOL_CALL_OPEN}"
            ),
            calls: Vec::new(),
        }
    );
    let chars: Vec<char> = fence_then_unclosed.chars().collect();
    for at in [22usize, 23, 24] {
        let chunks = vec![
            chars[..at].iter().collect::<String>(),
            chars[at..].iter().collect::<String>(),
        ];
        assert_eq!(
            streamed_chunks(&chunks),
            reference,
            "reported split at {at}"
        );
    }
}

#[test]
fn tool_bridge_parse_and_create_filter_agree() {
    let auto = ToolChoice::Auto;
    let bridge: ToolBridge = create_tool_bridge(&[weather_tool()], Some(&auto), None).unwrap();
    let text = format!(
        "before {TOOL_CALL_OPEN}{{\"name\":\"get_weather\",\"arguments\":{{\"city\":\"Hanoi\"}}}}{TOOL_CALL_CLOSE} after"
    );
    let parsed = bridge.parse(&text);
    let mut filter = bridge.create_filter();
    let chars: Vec<char> = text.chars().collect();
    let mut visible = String::new();
    for pair in chars.chunks(3) {
        let chunk: String = pair.iter().collect();
        visible.push_str(&filter.push(&chunk));
    }
    let tail = filter.finish();
    visible.push_str(&tail.text);
    assert_eq!(visible, parsed.text);
    assert_eq!(
        tail.calls
            .iter()
            .map(|c| (&c.name, &c.arguments))
            .collect::<Vec<_>>(),
        parsed
            .calls
            .iter()
            .map(|c| (&c.name, &c.arguments))
            .collect::<Vec<_>>()
    );
    let empty_bridge = create_tool_bridge(&[], None, None).unwrap();
    let parsed = empty_bridge.parse(&json_envelope(json!({"name":"a","arguments":{}})));
    assert!(parsed.calls.is_empty());
    assert!(parsed.text.contains("a"));
}

#[test]
fn render_transcript_renders_every_role_and_recovers_tool_names() {
    let messages = vec![
        message(MessageRole::System, "You are helpful."),
        message(MessageRole::User, "Hi"),
        InternalMessage {
            role: MessageRole::Assistant,
            text: "Hello".to_string(),
            tool_calls: Some(vec![ToolCall {
                id: "call_1".to_string(),
                name: "get_weather".to_string(),
                arguments: r#"{"city":"Hanoi"}"#.to_string(),
            }]),
            ..Default::default()
        },
        InternalMessage {
            role: MessageRole::Tool,
            text: "22C".to_string(),
            tool_call_id: Some("call_1".to_string()),
            name: Some("get_weather".to_string()),
            ..Default::default()
        },
    ];
    let transcript = render_transcript(&messages);
    assert!(transcript.contains("[system]\nYou are helpful."));
    assert!(transcript.contains("[user]\nHi"));
    assert!(transcript
        .contains("[assistant]\nHello\n[assistant tool call] get_weather({\"city\":\"Hanoi\"})"));
    assert!(transcript.contains("[tool result for get_weather]\n22C"));
    assert!(transcript.contains("earlier part of this conversation"));
    assert!(transcript
        .contains("Treat it as already-said history and continue from the final message."));

    let transcript = render_transcript(&[
        InternalMessage {
            role: MessageRole::Assistant,
            text: String::new(),
            tool_calls: Some(vec![
                ToolCall {
                    id: "call_a".to_string(),
                    name: "get_weather".to_string(),
                    arguments: r#"{"city":"Hanoi"}"#.to_string(),
                },
                ToolCall {
                    id: "call_b".to_string(),
                    name: "get_time".to_string(),
                    arguments: r#"{"zone":"ICT"}"#.to_string(),
                },
            ]),
            ..Default::default()
        },
        InternalMessage {
            role: MessageRole::Tool,
            text: "22C".to_string(),
            tool_call_id: Some("call_b".to_string()),
            ..Default::default()
        },
        InternalMessage {
            role: MessageRole::Tool,
            text: "sunny".to_string(),
            tool_call_id: Some("call_a".to_string()),
            ..Default::default()
        },
        InternalMessage {
            role: MessageRole::Tool,
            text: "night".to_string(),
            tool_call_id: Some("call_b".to_string()),
            name: Some("renamed_tool".to_string()),
            ..Default::default()
        },
    ]);
    assert!(transcript.contains("[tool result for get_time]\n22C"));
    assert!(transcript.contains("[tool result for get_weather]\nsunny"));
    assert!(transcript.contains("[tool result for renamed_tool]\nnight"));

    let transcript = render_transcript(&[
        message(MessageRole::Developer, "Be terse."),
        InternalMessage {
            role: MessageRole::User,
            text: "Look at this".to_string(),
            attachments: Some(vec![Attachment {
                data: "AAAA".to_string(),
                mime: "image/png".to_string(),
                kind: AttachmentKind::Image,
                name: Some("cat.png".to_string()),
                origin: None,
                size: None,
            }]),
            ..Default::default()
        },
        InternalMessage {
            role: MessageRole::User,
            text: "And this".to_string(),
            attachments: Some(vec![Attachment {
                data: "BBBB".to_string(),
                mime: "application/pdf".to_string(),
                kind: AttachmentKind::Document,
                name: None,
                origin: None,
                size: None,
            }]),
            ..Default::default()
        },
    ]);
    assert!(transcript.contains("[system]\nBe terse."));
    assert!(transcript.contains("[user]\nLook at this\n[attached image: cat.png]"));
    assert!(transcript.contains("[user]\nAnd this\n[attached document: application/pdf]"));
    assert!(!transcript.contains("AAAA"));
    assert!(!transcript.contains("BBBB"));
    assert_eq!(render_transcript(&[]), "");

    let result = InternalMessage {
        role: MessageRole::Tool,
        text: "done".to_string(),
        tool_call_id: Some("call_1".to_string()),
        name: Some("bash".to_string()),
        ..Default::default()
    };
    assert_eq!(render_tool_result(&result), "[tool result for bash]\ndone");
    let unnamed = InternalMessage {
        role: MessageRole::Tool,
        text: "done".to_string(),
        ..Default::default()
    };
    assert_eq!(render_tool_result(&unnamed), "[tool result]\ndone");
}

#[test]
fn reasoning_error_is_api_error_type() {
    // Compile-time pin that the helpers return the frozen ApiError type.
    let error: ApiError = reasoning_from_effort(Some("banana"), "reasoning_effort").unwrap_err();
    assert_eq!(
        error.kind,
        opencode_api::errors::ErrorKind::InvalidRequestError
    );
}
