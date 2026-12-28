//! Domain contract tests: error taxonomy, usage accounting and fixture shapes.
//!
//! The TypeScript implementation is the oracle for every assertion in this
//! file (`src/errors.ts`, `src/adapter/common/usage.ts`,
//! `src/types/internal.ts`, `test/usage.test.ts`, `test/audit-upstream.test.ts`
//! and `test/upstream-catalogue-regressions.test.ts`).

use serde_json::{json, Value};

use opencode_api::adapter::common::usage::{
    add_usage, estimate_conversation_tokens, estimate_tokens, openai_token_totals, to_usage,
    EMPTY_USAGE,
};
use opencode_api::errors::{
    from_structured_error, from_upstream_error, to_anthropic_error, to_api_error, to_openai_error,
    AbortError, ApiError, ErrorKind,
};
use opencode_api::types::{
    AgentInfo, Attachment, AttachmentKind, CompletionEvent, FinishReason, InternalMessage,
    InternalRequest, Message, MessageRole, ModelCapabilities, ModelInfo, NativeToolActivity,
    NativeToolStatus, ProviderInfo, ReasoningRequest, ResponseFormat, ResponseFormatType,
    SessionInfo, StructuredError, Surface, TokenCache, TokenUsage, ToolCall, ToolChoice,
    ToolDefinition, Usage,
};

// The error type must remain usable from any async task and in boxed error
// chains while preserving the frozen taxonomy.
#[test]
fn api_error_satisfies_frozen_traits() {
    fn assert_traits<T: Clone + Send + Sync + std::error::Error>() {}
    assert_traits::<ApiError>();
}

#[test]
fn api_error_constructors_match_the_frozen_taxonomy() {
    let cases = [
        (
            ApiError::bad_request("bad request"),
            400u16,
            ErrorKind::InvalidRequestError,
            "invalid_request_error",
        ),
        (
            ApiError::unauthorized("Invalid or missing API key."),
            401,
            ErrorKind::AuthenticationError,
            "authentication_error",
        ),
        (
            ApiError::forbidden("Request is not permitted."),
            403,
            ErrorKind::PermissionError,
            "permission_error",
        ),
        (
            ApiError::not_found("missing"),
            404,
            ErrorKind::NotFoundError,
            "not_found_error",
        ),
        (
            ApiError::not_implemented("not implemented"),
            501,
            ErrorKind::NotImplementedError,
            "not_implemented_error",
        ),
        (
            ApiError::timeout("timed out"),
            504,
            ErrorKind::TimeoutError,
            "timeout_error",
        ),
        (
            ApiError::internal("Internal server error."),
            500,
            ErrorKind::InternalError,
            "internal_error",
        ),
        (
            ApiError::unavailable("busy"),
            503,
            ErrorKind::OverloadedError,
            "overloaded_error",
        ),
    ];

    for (error, status, kind, code) in cases {
        assert_eq!(error.status, status, "status for {code}");
        assert_eq!(error.kind, kind, "kind for {code}");
        assert_eq!(error.code, code, "default code for {code}");
        assert_eq!(error.kind.as_str(), code, "kind string for {code}");
        assert_eq!(error.to_string(), error.message, "Display for {code}");
        assert!(error.param.is_none());
        assert!(error.upstream_status.is_none());
        assert!(error.retry_after_ms.is_none());
        assert!(error.upstream_body.is_none());
        assert!(error.details.is_none());
    }

    let error = ApiError::bad_request("invalid tool")
        .with_code("invalid_request")
        .with_param("tool_choice")
        .with_upstream_status(422)
        .with_upstream_body("raw")
        .with_retry_after_ms(30_000)
        .with_details(json!({ "reason": "unknown tool" }));
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("tool_choice"));
    assert_eq!(error.upstream_status, Some(422));
    assert_eq!(error.upstream_body.as_deref(), Some("raw"));
    assert_eq!(error.retry_after_ms, Some(30_000));
    assert_eq!(error.details, Some(json!({ "reason": "unknown tool" })));
}

#[test]
fn error_kinds_cover_the_frozen_taxonomy() {
    let expected = [
        (ErrorKind::InvalidRequestError, "invalid_request_error"),
        (ErrorKind::AuthenticationError, "authentication_error"),
        (ErrorKind::PermissionError, "permission_error"),
        (ErrorKind::NotFoundError, "not_found_error"),
        (ErrorKind::RateLimitError, "rate_limit_error"),
        (ErrorKind::UpstreamError, "upstream_error"),
        (ErrorKind::TimeoutError, "timeout_error"),
        (ErrorKind::OverloadedError, "overloaded_error"),
        (ErrorKind::InternalError, "internal_error"),
        (ErrorKind::NotImplementedError, "not_implemented_error"),
    ];
    for (kind, text) in expected {
        assert_eq!(kind.as_str(), text);
        assert_eq!(serde_json::to_value(kind).unwrap(), json!(text));
    }
}

#[test]
fn openai_and_anthropic_envelopes_cover_every_status() {
    // Status, error, expected OpenAI `error.type`, expected Anthropic `error.type`.
    let cases: Vec<(ApiError, &str, &str)> = vec![
        (
            ApiError::bad_request("bad"),
            "invalid_request_error",
            "invalid_request_error",
        ),
        (
            ApiError::unauthorized("auth"),
            "invalid_request_error",
            "authentication_error",
        ),
        (
            ApiError::forbidden("denied"),
            "invalid_request_error",
            "permission_error",
        ),
        (
            ApiError::not_found("missing"),
            "invalid_request_error",
            "not_found_error",
        ),
        (
            ApiError::new(
                408,
                ErrorKind::TimeoutError,
                "request timeout",
                Default::default(),
            ),
            "api_error",
            "timeout_error",
        ),
        (
            ApiError::new(
                429,
                ErrorKind::RateLimitError,
                "slow down",
                Default::default(),
            ),
            "rate_limit_error",
            "rate_limit_error",
        ),
        (ApiError::internal("boom"), "api_error", "api_error"),
        (
            ApiError::not_implemented("nope"),
            "invalid_request_error",
            "invalid_request_error",
        ),
        (
            ApiError::new(
                502,
                ErrorKind::UpstreamError,
                "bad gateway",
                Default::default(),
            ),
            "api_error",
            "api_error",
        ),
        (
            ApiError::unavailable("busy"),
            "api_error",
            "overloaded_error",
        ),
    ];

    let statuses: Vec<u16> = cases.iter().map(|(error, _, _)| error.status).collect();
    assert_eq!(
        statuses,
        vec![400, 401, 403, 404, 408, 429, 500, 501, 502, 503]
    );

    for (error, openai_type, anthropic_type) in cases {
        let openai = to_openai_error(&error);
        assert_eq!(
            openai,
            json!({
                "error": {
                    "message": error.message,
                    "type": openai_type,
                    "code": error.code,
                    "param": Value::Null,
                }
            }),
            "OpenAI envelope for status {}",
            error.status
        );

        let anthropic = to_anthropic_error(&error);
        assert_eq!(
            anthropic,
            json!({
                "type": "error",
                "error": {
                    "type": anthropic_type,
                    "message": error.message,
                }
            }),
            "Anthropic envelope for status {}",
            error.status
        );
    }
}

#[test]
fn envelopes_preserve_param_code_and_message() {
    let error = ApiError::bad_request("`tool_choice` names unknown tool 'x'.")
        .with_code("invalid_request")
        .with_param("tool_choice");
    assert_eq!(
        to_openai_error(&error),
        json!({
            "error": {
                "message": "`tool_choice` names unknown tool 'x'.",
                "type": "invalid_request_error",
                "code": "invalid_request",
                "param": "tool_choice",
            }
        })
    );
    assert_eq!(
        to_anthropic_error(&error),
        json!({
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "`tool_choice` names unknown tool 'x'.",
            }
        })
    );
}

#[test]
fn upstream_status_mapping_matches_the_oracle() {
    // 404 remains not_found_error so stale-session replay can classify on it.
    let not_found = from_upstream_error(
        404,
        "application/json",
        r#"{"type":"session.not_found","message":"Session missing"}"#,
        None,
    );
    assert_eq!(not_found.status, 404);
    assert_eq!(not_found.kind, ErrorKind::NotFoundError);
    assert_eq!(not_found.code, "session.not_found");
    assert_eq!(not_found.message, "Session missing");
    assert_eq!(not_found.upstream_status, Some(404));
    assert_eq!(
        not_found.upstream_body.as_deref(),
        Some(r#"{"type":"session.not_found","message":"Session missing"}"#)
    );

    // 401/403 are a gateway-to-upstream credential problem (502), not the caller's.
    for status in [401u16, 403] {
        let rejected = from_upstream_error(
            status,
            "application/json",
            r#"{"message":"Unauthorized"}"#,
            None,
        );
        assert_eq!(rejected.status, 502);
        assert_eq!(rejected.kind, ErrorKind::UpstreamError);
        assert_eq!(rejected.code, format!("http_{status}"));
        assert_eq!(
            rejected.message,
            "OpenCode upstream rejected the request: Unauthorized"
        );
        assert_eq!(rejected.upstream_status, Some(status));
    }

    // Every other 4xx except 408/429 is a caller-fault invalid request.
    let invalid = from_upstream_error(
        400,
        "application/json",
        r#"{"type":"prompt.invalid","message":"Bad prompt"}"#,
        None,
    );
    assert_eq!(invalid.status, 400);
    assert_eq!(invalid.kind, ErrorKind::InvalidRequestError);
    assert_eq!(invalid.code, "prompt.invalid");
    assert_eq!(invalid.message, "Bad prompt");

    let timeout_status = from_upstream_error(
        408,
        "application/json",
        r#"{"message":"upstream timeout"}"#,
        None,
    );
    assert_eq!(timeout_status.status, 502);
    assert_eq!(timeout_status.kind, ErrorKind::UpstreamError);
    assert_eq!(timeout_status.code, "http_408");
    assert_eq!(timeout_status.message, "upstream timeout");

    // 502/503/504 all report overloaded.
    for status in [502u16, 503, 504] {
        let overloaded = from_upstream_error(
            status,
            "application/json",
            r#"{"message":"try later"}"#,
            None,
        );
        assert_eq!(overloaded.status, 503, "upstream {status}");
        assert_eq!(overloaded.kind, ErrorKind::OverloadedError);
        assert_eq!(overloaded.code, format!("http_{status}"));
    }

    // Provider availability codes matter even without a matching HTTP status.
    for code in ["provider.unavailable", "provider.not-found"] {
        let unavailable = from_upstream_error(
            None,
            "",
            &format!(r#"{{"type":"{code}","message":"gone"}}"#),
            None,
        );
        assert_eq!(unavailable.status, 503);
        assert_eq!(unavailable.kind, ErrorKind::OverloadedError);
        assert_eq!(unavailable.code, code);
    }

    // Unknown upstream failures become 502 upstream_error with a stable message.
    let unknown = from_upstream_error(500, "application/json", r#"{"message":"boom"}"#, None);
    assert_eq!(unknown.status, 502);
    assert_eq!(unknown.kind, ErrorKind::UpstreamError);
    assert_eq!(unknown.code, "http_500");
    assert_eq!(unknown.message, "boom");

    let bare = from_upstream_error(None, "", "", None);
    assert_eq!(bare.status, 502);
    assert_eq!(bare.kind, ErrorKind::UpstreamError);
    assert_eq!(bare.code, "upstream_error");
    assert_eq!(bare.message, "OpenCode upstream request failed.");
}

#[test]
fn free_limit_and_rate_limit_mapping_preserves_code_and_retry_hint() {
    let free = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"Free usage reached","retryAfterMs":1500}"#,
        Some("1"),
    );
    assert_eq!(free.status, 429);
    assert_eq!(free.kind, ErrorKind::RateLimitError);
    assert_eq!(free.code, "provider.free-limit");
    assert_eq!(free.message, "Free usage reached");
    // A structured body hint wins over the proxy header.
    assert_eq!(free.retry_after_ms, Some(1_500));
    assert_eq!(free.upstream_status, Some(429));

    // The legacy `_tag` discriminator is still accepted.
    let tagged = from_upstream_error(
        429,
        "application/json",
        r#"{"_tag":"provider.free-limit","message":"free limit","retryAfterMs":60000}"#,
        None,
    );
    assert_eq!(tagged.status, 429);
    assert_eq!(tagged.code, "provider.free-limit");
    assert_eq!(tagged.retry_after_ms, Some(60_000));

    // `provider.rate-limit` maps to 429 even when the status disagrees.
    let rate = from_upstream_error(
        500,
        "application/json",
        r#"{"type":"provider.rate-limit","message":"slow down"}"#,
        None,
    );
    assert_eq!(rate.status, 429);
    assert_eq!(rate.kind, ErrorKind::RateLimitError);
    assert_eq!(rate.code, "provider.rate-limit");
    assert_eq!(rate.message, "slow down");

    // A proxy Retry-After header supplies a missing hint.
    let header_seconds = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"quota"}"#,
        Some("2"),
    );
    assert_eq!(header_seconds.retry_after_ms, Some(2_000));

    let whitespace_header = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"quota"}"#,
        Some(" 3 "),
    );
    assert_eq!(whitespace_header.retry_after_ms, Some(3_000));

    // An HTTP-date is converted relative to now and clamped to a day.
    let far_future = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"quota"}"#,
        Some("Wed, 21 Oct 2099 07:28:00 GMT"),
    );
    assert_eq!(far_future.retry_after_ms, Some(86_400_000));

    // Malformed, non-positive and expired values are ignored.
    for header in [
        "not-a-delay",
        "-5",
        "0",
        "Wed, 21 Oct 2015 07:28:00 GMT",
        "",
    ] {
        let ignored = from_upstream_error(
            429,
            "application/json",
            r#"{"type":"provider.free-limit","message":"quota"}"#,
            Some(header),
        );
        assert_eq!(ignored.retry_after_ms, None, "header {header:?}");
    }

    // Invalid structured hints fall through to the header.
    let bad_hint = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"quota","retryAfterMs":"soon"}"#,
        Some("4"),
    );
    assert_eq!(bad_hint.retry_after_ms, Some(4_000));

    let zero_hint = from_upstream_error(
        429,
        "application/json",
        r#"{"type":"provider.free-limit","message":"quota","retryAfterMs":0}"#,
        Some("5"),
    );
    assert_eq!(zero_hint.retry_after_ms, Some(5_000));

    // A bare 429 gets the HTTP placeholder code, matching the Node client.
    let bare_429 = from_upstream_error(429, "application/json", r#"{"message":"slow"}"#, None);
    assert_eq!(bare_429.status, 429);
    assert_eq!(bare_429.kind, ErrorKind::RateLimitError);
    assert_eq!(bare_429.code, "http_429");
    assert_eq!(bare_429.message, "slow");
}

#[test]
fn malformed_or_missing_upstream_bodies_fall_back_cleanly() {
    // Non-JSON body: the first 500 characters become message and upstream_body.
    let long_body = "x".repeat(600);
    let long = from_upstream_error(500, "text/html", &long_body, None);
    assert_eq!(long.status, 502);
    assert_eq!(long.kind, ErrorKind::UpstreamError);
    assert_eq!(long.code, "http_500");
    assert_eq!(long.message, "x".repeat(500));
    assert_eq!(
        long.upstream_body.as_deref(),
        Some("x".repeat(500).as_str())
    );
    assert_eq!(long.upstream_status, Some(500));
    assert_eq!(long.retry_after_ms, None);

    // Non-JSON 502 body still maps on the HTTP status.
    let html = from_upstream_error(502, "text/html", "<html>bad gateway</html>", None);
    assert_eq!(html.status, 503);
    assert_eq!(html.kind, ErrorKind::OverloadedError);
    assert_eq!(html.code, "http_502");
    assert_eq!(html.message, "<html>bad gateway</html>");

    // A JSON object with non-string fields is treated like no envelope at all.
    let raw = r#"{"type":{"provider":"broken"},"message":{"nested":true},"retryAfterMs":"soon"}"#;
    let malformed = from_upstream_error(500, "application/json", raw, None);
    assert_eq!(malformed.status, 502);
    assert_eq!(malformed.kind, ErrorKind::UpstreamError);
    assert_eq!(malformed.code, "http_500");
    assert_eq!(malformed.message, raw);
    assert_eq!(malformed.retry_after_ms, None);

    // Empty body falls back to the canonical HTTP status text.
    let empty = from_upstream_error(503, "", "", None);
    assert_eq!(empty.status, 503);
    assert_eq!(empty.kind, ErrorKind::OverloadedError);
    assert_eq!(empty.code, "http_503");
    assert_eq!(empty.message, "Service Unavailable");
    assert_eq!(empty.upstream_body.as_deref(), Some(""));

    // Whitespace-only message trims to the stable fallback.
    let blank_message = from_upstream_error(
        400,
        "application/json",
        r#"{"type":"prompt.invalid","message":"   "}"#,
        None,
    );
    assert_eq!(blank_message.status, 400);
    assert_eq!(blank_message.message, "OpenCode upstream request failed.");

    // Like the Node client, JSON parsing does not depend on Content-Type.
    let mislabelled = from_upstream_error(
        429,
        "text/plain",
        r#"{"type":"provider.free-limit","message":"quota"}"#,
        None,
    );
    assert_eq!(mislabelled.status, 429);
    assert_eq!(mislabelled.code, "provider.free-limit");
    assert_eq!(mislabelled.message, "quota");
}

#[test]
fn structured_event_errors_match_the_completion_path() {
    let free = from_structured_error(
        Some("provider.free-limit"),
        Some("Free usage limit reached."),
        Some(429),
        Some(60_000),
    );
    assert_eq!(free.status, 429);
    assert_eq!(free.kind, ErrorKind::RateLimitError);
    assert_eq!(free.code, "provider.free-limit");
    assert_eq!(free.message, "Free usage limit reached.");
    assert_eq!(free.retry_after_ms, Some(60_000));
    assert_eq!(free.upstream_status, Some(429));
    assert!(free.upstream_body.is_none());

    // No discriminator: the 429 branch names rate_limit_error, unlike HTTP.
    let bare_429 = from_structured_error(None, Some("slow"), Some(429), None);
    assert_eq!(bare_429.status, 429);
    assert_eq!(bare_429.code, "rate_limit_error");

    // Malformed event payload: status and type are absent, message falls back.
    let malformed = from_structured_error(None, None, None, None);
    assert_eq!(malformed.status, 502);
    assert_eq!(malformed.kind, ErrorKind::UpstreamError);
    assert_eq!(malformed.code, "upstream_error");
    assert_eq!(malformed.message, "OpenCode reported a failure.");

    // A non-positive retry hint is dropped, mirroring positive-finite filtering.
    let zero_retry = from_structured_error(
        Some("provider.rate-limit"),
        Some("slow"),
        Some(429),
        Some(0),
    );
    assert_eq!(zero_retry.retry_after_ms, None);
}

#[test]
fn to_api_error_normalises_foreign_errors() {
    let api = ApiError::unavailable("gone").with_code("upstream_unavailable");
    let passthrough = to_api_error(&api, "ignored");
    assert_eq!(passthrough, api);

    let io = std::io::Error::other("disk full");
    let converted = to_api_error(&io, "OpenCode completion failed.");
    assert_eq!(converted.status, 500);
    assert_eq!(converted.kind, ErrorKind::InternalError);
    assert_eq!(converted.code, "internal_error");
    assert_eq!(converted.message, "OpenCode completion failed.");
    assert_eq!(converted.details, Some(json!({ "reason": "disk full" })));

    let aborted = to_api_error(&AbortError, "OpenCode completion failed.");
    assert_eq!(aborted.status, 499);
    assert_eq!(aborted.kind, ErrorKind::TimeoutError);
    assert_eq!(aborted.code, "timeout_error");
    assert_eq!(aborted.message, "Request was aborted.");
}

// ------------------------------------------------------------------ usage ---

#[test]
fn to_usage_sums_input_output_and_thinking_and_keeps_cache_separate() {
    let tokens = TokenUsage {
        input: 21.0,
        output: 9.0,
        reasoning: 4.0,
        cache: Some(TokenCache {
            read: 3.0,
            write: 1.0,
        }),
    };
    let usage = to_usage(Some(&tokens));
    assert_eq!(
        usage,
        Usage {
            input_tokens: 21,
            output_tokens: 9,
            reasoning_tokens: 4,
            cache_read_tokens: 3,
            cache_write_tokens: 1,
            // 21 + 9 + 4: upstream `output` excludes thinking tokens.
            total_tokens: 34,
        }
    );

    assert_eq!(to_usage(None), EMPTY_USAGE);
    assert_eq!(EMPTY_USAGE.total_tokens, 0);
    assert_eq!(to_usage(Some(&TokenUsage::default())), EMPTY_USAGE);
}

#[test]
fn to_usage_ignores_values_that_are_not_finite_numbers() {
    let tokens = TokenUsage {
        input: f64::NAN,
        output: f64::INFINITY,
        reasoning: 5.0,
        cache: Some(TokenCache {
            read: f64::NEG_INFINITY,
            write: 2.0,
        }),
    };
    assert_eq!(
        to_usage(Some(&tokens)),
        Usage {
            input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 5,
            cache_read_tokens: 0,
            cache_write_tokens: 2,
            total_tokens: 5,
        }
    );
}

#[test]
fn add_usage_sums_every_bucket() {
    let first = to_usage(Some(&TokenUsage {
        input: 10.0,
        output: 4.0,
        reasoning: 3.0,
        cache: Some(TokenCache {
            read: 1.0,
            write: 0.0,
        }),
    }));
    let second = to_usage(Some(&TokenUsage {
        input: 5.0,
        output: 6.0,
        reasoning: 2.0,
        cache: Some(TokenCache {
            read: 0.0,
            write: 1.0,
        }),
    }));
    let summed = add_usage(first, second);
    assert_eq!(
        summed,
        Usage {
            input_tokens: 15,
            output_tokens: 10,
            reasoning_tokens: 5,
            cache_read_tokens: 1,
            cache_write_tokens: 1,
            total_tokens: 30,
        }
    );
    assert_eq!(
        summed.total_tokens,
        summed.input_tokens + summed.output_tokens + summed.reasoning_tokens
    );
}

#[test]
fn estimate_tokens_counts_one_token_per_cjk_character_including_korean() {
    assert_eq!(estimate_tokens("你好世界"), 4);
    assert_eq!(estimate_tokens("こんにちは"), 5);
    assert_eq!(estimate_tokens("안녕하세요"), 5);
    assert_eq!(estimate_tokens("한국어 텍스트입니다"), 10);
    assert_eq!(estimate_tokens("한"), 1);
    // Hangul jamo and compatibility jamo.
    assert_eq!(estimate_tokens("\u{1100}\u{1101}"), 2);
    assert_eq!(estimate_tokens("\u{3131}\u{314f}"), 2);
    // Astral CJK extension characters count as one token each.
    assert_eq!(estimate_tokens("𠀀"), 1);
    assert_eq!(estimate_tokens(&"中".repeat(400)), 400);
    assert_eq!(estimate_tokens(&"𠀀".repeat(400)), 400);
}

#[test]
fn estimate_tokens_keeps_the_latin_rule_and_non_empty_floor() {
    assert_eq!(estimate_tokens(""), 0);
    assert_eq!(estimate_tokens("abcd"), 1);
    assert_eq!(estimate_tokens("a"), 1);
    assert_eq!(estimate_tokens("abcde"), 2);
    // An emoji is one non-CJK character, not two UTF-16 units.
    assert_eq!(estimate_tokens("😀"), 1);
    assert_eq!(estimate_tokens(&"😀".repeat(4)), 1);
    assert_eq!(estimate_tokens(&"😀".repeat(5)), 2);
    assert_eq!(estimate_tokens("一"), 1);
    assert!(estimate_tokens(&"一".repeat(4)) > estimate_tokens("aaaa"));
}

#[test]
fn estimate_conversation_tokens_adds_four_per_part() {
    let parts = ["hello".to_string(), "你好".to_string()];
    let expected = estimate_tokens("hello") + 4 + estimate_tokens("你好") + 4;
    assert_eq!(estimate_conversation_tokens(&parts), expected);
    assert_eq!(estimate_conversation_tokens(&["hello", "你好"]), expected);
    assert_eq!(estimate_conversation_tokens::<String>(&[]), 0);
    assert_eq!(estimate_conversation_tokens(&[""]), 4);
}

#[test]
fn openai_token_totals_fold_cache_into_prompt_and_reasoning_into_completion() {
    let usage = Usage {
        input_tokens: 21,
        output_tokens: 9,
        reasoning_tokens: 4,
        cache_read_tokens: 3,
        cache_write_tokens: 1,
        total_tokens: 34,
    };
    let totals = openai_token_totals(&usage);
    assert_eq!(totals.prompt_tokens, 25);
    assert_eq!(totals.completion_tokens, 13);
    assert_eq!(totals.total_tokens, 38);
    assert_eq!(
        totals.prompt_tokens + totals.completion_tokens,
        totals.total_tokens
    );

    let zero = openai_token_totals(&EMPTY_USAGE);
    assert_eq!(zero.prompt_tokens, 0);
    assert_eq!(zero.completion_tokens, 0);
    assert_eq!(zero.total_tokens, 0);
}

// -------------------------------------------------------------- fixtures ---

#[test]
fn completion_events_serialize_with_ts_discriminators_and_camel_case_fields() {
    let events = vec![
        (
            CompletionEvent::Start {
                session_id: "ses_test".into(),
                message_id: "msg_test".into(),
                model: "opencode/deepseek-v4.1-flash-free".into(),
                variant: Some("high".into()),
                agent: Some("build".into()),
                reused_session: false,
                reasoning_enabled: true,
                note: Some("selected high effort".into()),
                fallback_from: Some("opencode/primary".into()),
                fallback_attempts: Some(2),
            },
            json!({
                "kind": "start",
                "sessionId": "ses_test",
                "messageId": "msg_test",
                "model": "opencode/deepseek-v4.1-flash-free",
                "variant": "high",
                "agent": "build",
                "reusedSession": false,
                "reasoningEnabled": true,
                "note": "selected high effort",
                "fallbackFrom": "opencode/primary",
                "fallbackAttempts": 2,
            }),
        ),
        (
            CompletionEvent::Start {
                session_id: "s".into(),
                message_id: "m".into(),
                model: "opencode/x".into(),
                variant: None,
                agent: None,
                reused_session: true,
                reasoning_enabled: false,
                note: None,
                fallback_from: None,
                fallback_attempts: None,
            },
            json!({
                "kind": "start",
                "sessionId": "s",
                "messageId": "m",
                "model": "opencode/x",
                "reusedSession": true,
                "reasoningEnabled": false,
            }),
        ),
        (
            CompletionEvent::ReasoningDelta {
                text: "thinking".into(),
                ordinal: 0,
            },
            json!({ "kind": "reasoning_delta", "text": "thinking", "ordinal": 0 }),
        ),
        (
            CompletionEvent::ReasoningEnd {
                text: "thinking".into(),
                ordinal: 0,
                message_id: Some("msg_a1".into()),
            },
            json!({
                "kind": "reasoning_end",
                "text": "thinking",
                "ordinal": 0,
                "messageId": "msg_a1",
            }),
        ),
        (
            CompletionEvent::TextDelta {
                text: "answer".into(),
                ordinal: 1,
            },
            json!({ "kind": "text_delta", "text": "answer", "ordinal": 1 }),
        ),
        (
            CompletionEvent::TextEnd {
                text: "answer".into(),
                ordinal: 1,
                message_id: None,
            },
            json!({ "kind": "text_end", "text": "answer", "ordinal": 1 }),
        ),
        (
            CompletionEvent::ToolCalls {
                calls: vec![ToolCall {
                    id: "call_1".into(),
                    name: "get_weather".into(),
                    arguments: r#"{"city":"Hanoi"}"#.into(),
                }],
            },
            json!({
                "kind": "tool_calls",
                "calls": [
                    { "id": "call_1", "name": "get_weather", "arguments": "{\"city\":\"Hanoi\"}" }
                ],
            }),
        ),
        (
            CompletionEvent::NativeTool {
                activity: NativeToolActivity {
                    id: "tool_1".into(),
                    name: "bash".into(),
                    status: NativeToolStatus::Called,
                    input: Some(json!({ "command": "ls" })),
                    error: None,
                },
            },
            json!({
                "kind": "native_tool",
                "activity": {
                    "id": "tool_1",
                    "name": "bash",
                    "status": "called",
                    "input": { "command": "ls" },
                },
            }),
        ),
        (
            CompletionEvent::Usage {
                usage: Usage {
                    input_tokens: 12,
                    output_tokens: 4,
                    reasoning_tokens: 0,
                    cache_read_tokens: 2,
                    cache_write_tokens: 1,
                    total_tokens: 16,
                },
            },
            json!({
                "kind": "usage",
                "usage": {
                    "inputTokens": 12,
                    "outputTokens": 4,
                    "reasoningTokens": 0,
                    "cacheReadTokens": 2,
                    "cacheWriteTokens": 1,
                    "totalTokens": 16,
                },
            }),
        ),
        (
            CompletionEvent::End {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage::default(),
                message_id: "msg_test".into(),
                raw_finish: Some("tool-calls".into()),
                cost: Some(0.25),
            },
            json!({
                "kind": "end",
                "finishReason": "tool_calls",
                "usage": {
                    "inputTokens": 0,
                    "outputTokens": 0,
                    "reasoningTokens": 0,
                    "cacheReadTokens": 0,
                    "cacheWriteTokens": 0,
                    "totalTokens": 0,
                },
                "messageId": "msg_test",
                "rawFinish": "tool-calls",
                "cost": 0.25,
            }),
        ),
        (
            CompletionEvent::Error {
                error: ApiError::new(502, ErrorKind::UpstreamError, "boom", Default::default()),
                usage: Some(Usage::default()),
                cost: None,
            },
            json!({
                "kind": "error",
                "error": {
                    "status": 502,
                    "kind": "upstream_error",
                    "code": "upstream_error",
                    "message": "boom",
                },
                "usage": {
                    "inputTokens": 0,
                    "outputTokens": 0,
                    "reasoningTokens": 0,
                    "cacheReadTokens": 0,
                    "cacheWriteTokens": 0,
                    "totalTokens": 0,
                },
            }),
        ),
    ];

    for (event, expected) in events {
        let value = serde_json::to_value(&event).expect("serialize CompletionEvent");
        assert_eq!(value, expected, "serialized {expected}");
        let round_trip: CompletionEvent =
            serde_json::from_value(value).expect("deserialize CompletionEvent");
        assert_eq!(round_trip, event);
    }
}

#[test]
fn internal_types_round_trip_with_fixture_names() {
    let request = InternalRequest {
        surface: Surface::AnthropicMessages,
        model: "opencode/deepseek-v4.1-flash-free".into(),
        variant: Some("high".into()),
        messages: vec![InternalMessage {
            role: MessageRole::User,
            text: "hello".into(),
            attachments: Some(vec![Attachment {
                data: "aGVsbG8=".into(),
                mime: "text/plain".into(),
                kind: AttachmentKind::Text,
                name: Some("hello.txt".into()),
                origin: Some("inline".into()),
                size: Some(5),
            }]),
            tool_calls: None,
            tool_call_id: None,
            name: None,
        }],
        stream: true,
        tools: vec![ToolDefinition {
            name: "get_weather".into(),
            description: Some("Weather lookup".into()),
            parameters: json!({ "type": "object", "properties": { "city": { "type": "string" } } }),
        }],
        tool_choice: Some(ToolChoice::Named("get_weather".into())),
        parallel_tool_calls: Some(false),
        reasoning: Some(ReasoningRequest {
            enabled: true,
            effort: Some("high".into()),
            budget_tokens: Some(2048),
            disabled: None,
        }),
        response_format: Some(ResponseFormat {
            r#type: ResponseFormatType::JsonSchema,
            name: Some("answer".into()),
            schema: Some(json!({ "type": "object" })),
        }),
        temperature: Some(0.5),
        top_p: Some(0.9),
        max_tokens: Some(1024),
        service_tier: Some("auto".into()),
        stop: Some(vec!["END".into()]),
        conversation_key: Some("conv-1".into()),
        agent: Some("build".into()),
        metadata: Some(json!({ "trace": "1" })),
    };

    let value = serde_json::to_value(&request).expect("serialize InternalRequest");
    assert_eq!(value["surface"], "anthropic.messages");
    assert_eq!(value["variant"], "high");
    assert_eq!(value["messages"][0]["role"], "user");
    assert_eq!(value["messages"][0]["attachments"][0]["kind"], "text");
    assert_eq!(value["messages"][0]["attachments"][0]["size"], 5);
    assert!(value["messages"][0].get("toolCalls").is_none());
    assert_eq!(value["tools"][0]["name"], "get_weather");
    assert_eq!(value["toolChoice"], json!({ "name": "get_weather" }));
    assert_eq!(value["parallelToolCalls"], false);
    assert_eq!(value["reasoning"]["budgetTokens"], 2048);
    assert_eq!(value["responseFormat"]["type"], "json_schema");
    assert_eq!(value["responseFormat"]["name"], "answer");
    assert_eq!(value["maxTokens"], 1024);
    assert_eq!(value["topP"], 0.9);
    assert_eq!(value["serviceTier"], "auto");
    assert_eq!(value["stop"], json!(["END"]));
    assert_eq!(value["conversationKey"], "conv-1");
    assert_eq!(value["agent"], "build");
    assert_eq!(value["metadata"], json!({ "trace": "1" }));

    let round_trip: InternalRequest =
        serde_json::from_value(value).expect("deserialize InternalRequest");
    assert_eq!(round_trip, request);

    // Tool choice spellings match both wire formats.
    for (choice, wire) in [
        (ToolChoice::Auto, json!("auto")),
        (ToolChoice::None, json!("none")),
        (ToolChoice::Required, json!("required")),
    ] {
        assert_eq!(serde_json::to_value(&choice).unwrap(), wire);
        assert_eq!(serde_json::from_value::<ToolChoice>(wire).unwrap(), choice);
    }
    assert_eq!(
        serde_json::from_value::<ToolChoice>(json!({ "name": "lookup" })).unwrap(),
        ToolChoice::Named("lookup".into())
    );
    assert!(serde_json::from_value::<ToolChoice>(json!("unknown")).is_err());
}

#[test]
fn catalogue_structs_tolerate_missing_and_malformed_optional_fields() {
    let full: ModelInfo = serde_json::from_value(json!({
        "id": "deepseek-v4.1-flash-free",
        "modelID": "deepseek-v4.1-flash-free",
        "providerID": "opencode",
        "canonical": "opencode",
        "type": "chat",
        "family": "deepseek",
        "name": "DeepSeek V4.1 Flash Free",
        "package": "@opencode/ai/providers/openai-compatible",
        "capabilities": {
            "tools": true,
            "freeform": [],
            "input": ["text", "image"],
            "output": ["text"],
            "temperature": true
        },
        "variants": [{ "id": "low" }, { "id": "high", "settings": { "effort": "high" } }],
        "time": { "released": 1_792_195_200_000i64 },
        "cost": [{ "input": 1.5, "output": 2.0, "cache": { "read": 0.1, "write": 0.2 } }],
        "status": "active",
        "enabled": true,
        "limit": { "context": 200_000, "output": 8192 }
    }))
    .expect("deserialize full model info");
    assert_eq!(full.id, "deepseek-v4.1-flash-free");
    assert_eq!(full.model_id, "deepseek-v4.1-flash-free");
    assert_eq!(full.provider_id, "opencode");
    assert_eq!(full.canonical.as_deref(), Some("opencode"));
    assert_eq!(full.r#type.as_deref(), Some("chat"));
    assert_eq!(full.name, "DeepSeek V4.1 Flash Free");
    assert_eq!(full.capabilities.input, vec!["text", "image"]);
    assert_eq!(full.capabilities.output, vec!["text"]);
    assert!(full.capabilities.tools);
    assert_eq!(full.variants.len(), 2);
    assert_eq!(full.variants[1].id, "high");
    assert_eq!(full.time.released, 1_792_195_200_000);
    assert_eq!(full.cost.len(), 1);
    assert_eq!(full.cost[0].input, Some(1.5));
    assert_eq!(full.status, "active");
    assert!(full.enabled);
    assert_eq!(full.limit.context, 200_000);
    assert_eq!(full.limit.output, 8192);
    assert!(full.limit.input.is_none());

    // Optional catalogue fields may all be absent and malformed entries inside
    // optional arrays are filtered, mirroring normaliseModelInfo().
    let sparse: ModelInfo = serde_json::from_value(json!({
        "id": "big-pickle",
        "modelID": "big-pickle",
        "providerID": "opencode",
        "capabilities": {
            "input": ["text", 42, null],
            "output": [null, "text"]
        },
        "variants": [null, { "id": "" }, { "id": "high" }, { "id": 5 }, { "id": "low", "settings": { "a": 1 } }]
    }))
    .expect("deserialize sparse model info");
    assert_eq!(sparse.name, "");
    assert_eq!(sparse.capabilities.input, vec!["text"]);
    assert_eq!(sparse.capabilities.output, vec!["text"]);
    assert!(!sparse.capabilities.tools);
    assert_eq!(
        sparse
            .variants
            .iter()
            .map(|v| v.id.as_str())
            .collect::<Vec<_>>(),
        vec!["high", "low"]
    );
    assert_eq!(sparse.time.released, 0);
    assert!(sparse.cost.is_empty());
    assert!(!sparse.enabled);
    assert_eq!(sparse.limit.context, 0);
    assert_eq!(sparse.limit.output, 0);

    let provider: ProviderInfo = serde_json::from_value(json!({
        "id": "opencode",
        "name": "OpenCode",
        "activation": "enabled",
        "package": "@opencode/ai/providers/openai-compatible"
    }))
    .expect("deserialize provider");
    assert_eq!(provider.id, "opencode");
    assert_eq!(provider.name, "OpenCode");
    assert_eq!(provider.activation, "enabled");
    assert!(provider.canonical.is_none());
    assert!(provider.integration_id.is_none());

    let sparse_provider: ProviderInfo =
        serde_json::from_value(json!({ "id": "opencode" })).expect("deserialize sparse provider");
    assert_eq!(sparse_provider.name, "");

    let agent: AgentInfo = serde_json::from_value(json!({
        "id": "build",
        "name": "Build",
        "mode": "primary",
        "hidden": false,
        "request": {},
        "steps": 12,
        "permissions": [{ "action": "bash", "resource": "*", "effect": "allow" }]
    }))
    .expect("deserialize agent");
    assert_eq!(agent.id, "build");
    assert_eq!(agent.mode, "primary");
    assert!(!agent.hidden);
    assert_eq!(agent.steps, Some(12));
    assert_eq!(agent.permissions.as_ref().map(Vec::len), Some(1));

    let sparse_agent: AgentInfo =
        serde_json::from_value(json!({ "id": "plan" })).expect("deserialize sparse agent");
    assert_eq!(sparse_agent.name, "");
    assert!(!sparse_agent.hidden);
    assert!(sparse_agent.model.is_none());

    // The nested types are usable directly as well.
    let capabilities: ModelCapabilities =
        serde_json::from_value(json!({ "tools": true, "input": [], "output": [] })).unwrap();
    assert!(capabilities.tools);

    let message: Message = serde_json::from_value(json!({
        "id": "msg_a1",
        "type": "assistant",
        "time": { "created": 1_792_195_200_000i64, "firstToken": 1_792_195_200_100i64 },
        "agent": "build",
        "model": { "id": "deepseek-v4.1-flash-free", "providerID": "opencode", "variant": "high" },
        "content": [
            { "type": "reasoning", "text": "thinking" },
            { "type": "text", "text": "answer" },
            { "type": "tool", "id": "tool_1", "name": "bash", "state": { "status": "called" } }
        ],
        "finish": "tool-calls",
        "rawFinish": "tool_calls",
        "cost": 0.5,
        "tokens": { "input": 10, "output": 4, "reasoning": 2, "cache": { "read": 1, "write": 0 } }
    }))
    .expect("deserialize assistant message");
    match &message {
        Message::Assistant(assistant) => {
            assert_eq!(assistant.id, "msg_a1");
            assert_eq!(assistant.agent, "build");
            assert_eq!(assistant.model.provider_id, "opencode");
            assert_eq!(assistant.model.variant.as_deref(), Some("high"));
            assert_eq!(assistant.content.len(), 3);
            assert_eq!(assistant.raw_finish.as_deref(), Some("tool_calls"));
            let tokens = assistant.tokens.expect("tokens");
            assert_eq!(tokens.cache.map(|cache| cache.read), Some(1.0));
        }
        other => panic!("expected assistant message, got {other:?}"),
    }

    let structured: StructuredError = serde_json::from_value(json!({
        "type": "provider.free-limit",
        "message": "Free usage limit reached.",
        "status": 429,
        "retryAfterMs": 60_000
    }))
    .expect("deserialize structured error");
    assert_eq!(structured.r#type.as_deref(), Some("provider.free-limit"));
    assert_eq!(structured.status, Some(429));
    assert_eq!(structured.retry_after_ms, Some(60_000.0));

    let session: SessionInfo = serde_json::from_value(json!({
        "id": "ses_1",
        "projectID": "proj",
        "cost": 0.25,
        "tokens": { "input": 1, "output": 2, "reasoning": 0, "cache": { "read": 0, "write": 0 } },
        "time": { "created": 1000, "updated": 2000, "busy": 1500 },
        "location": { "directory": "/work" }
    }))
    .expect("deserialize session info");
    assert_eq!(session.id, "ses_1");
    assert_eq!(session.project_id, "proj");
    assert_eq!(session.cost, 0.25);
    assert_eq!(session.time.busy, Some(1500));
    assert_eq!(session.location.directory, "/work");
}
