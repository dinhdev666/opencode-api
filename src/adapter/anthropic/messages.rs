//! Anthropic Messages surface: `POST /v1/messages`.
//!
//! Port of `src/adapter/anthropic/messages.ts`: the route validates the
//! Anthropic wire format, normalises it into an [`InternalRequest`] and
//! re-frames the normalised [`CompletionEvent`] stream back into Anthropic JSON
//! or Anthropic SSE.

#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use base64::Engine as _;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};
use url::Url;

use crate::adapter::common::media::{
    media_marker, media_source_from_url, record_attachment_omission,
};
use crate::adapter::common::reasoning::{
    reasoning_from_effort, reasoning_from_thinking, ThinkingInput,
};
use crate::adapter::common::request::strip_null_fields;
use crate::adapter::common::stop::{normalise_stop_sequences, StopFilter};
use crate::adapter::openai::shared::{
    commit_sse, completion_cost, create_sse, json_response, log_error, read_json_body, utf16_len,
    utf16_suffix, RequestMeta,
};
use crate::context::AppContext;
use crate::errors::{to_anthropic_error, ApiError, ApiErrorOptions, ErrorKind};
use crate::http::disconnect::{create_disconnect_signal, DisconnectSignal};
use crate::http::sse::{combine_stream_signal, ActiveStreamGuard, SseWriter};
use crate::media::resolve::{
    assert_encoded_source_valid, create_media_budget, describe_url, resolve_attachments,
    MediaBudget, MediaBudgetLimits, MediaSource, OmissionReason, OmitCallback, OmittedAttachment,
    ResolveAttachmentsOptions,
};
use crate::types::{
    Attachment, CollectedCompletion, CompletionEvent, FinishReason, InternalMessage,
    InternalRequest, MessageRole, ReasoningRequest, ResponseFormat, ResponseFormatType, Surface,
    ToolCall, ToolChoice, ToolDefinition, Usage, EMPTY_USAGE,
};
use crate::upstream::completion::{CompletionOptions, EventStream};
use crate::CancelToken;

/// Metrics label used by this surface.
const ANTHROPIC_MESSAGES_SURFACE: &str = "anthropic.messages";

/// Optional top-level fields for which an explicit `null` means "unset".
const NULL_MEANS_UNSET_FIELDS: [&str; 16] = [
    "max_tokens",
    "system",
    "stream",
    "temperature",
    "top_p",
    "top_k",
    "stop_sequences",
    "metadata",
    "tools",
    "tool_choice",
    "thinking",
    "output_config",
    "reasoning_effort",
    "service_tier",
    "container",
    "mcp_servers",
];

/// Request schema of `POST /v1/messages/count_tokens` accepts the same fields
/// with `max_tokens` optional; this flag distinguishes the two validators.
const MESSAGES_REQUIRE_MAX_TOKENS: bool = true;
const COUNT_REQUIRE_MAX_TOKENS: bool = false;

// ---------------------------------------------------------------- validation ---

#[derive(Debug, Clone)]
struct Issue {
    path: String,
    message: String,
}

fn issue(path: &str, message: impl Into<String>) -> Issue {
    Issue {
        path: path.to_string(),
        message: message.into(),
    }
}

fn actual_type(value: Option<&Value>) -> &'static str {
    match value {
        None => "undefined",
        Some(Value::Null) => "null",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Number(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "array",
        Some(Value::Object(_)) => "object",
    }
}

fn invalid_at(path: &str, expected: &str, value: Option<&Value>) -> Issue {
    issue(
        path,
        format!(
            "Invalid input: expected {expected}, received {}",
            actual_type(value)
        ),
    )
}

fn format_bound(bound: f64) -> String {
    if bound.fract() == 0.0 {
        format!("{}", bound as i64)
    } else {
        bound.to_string()
    }
}

fn validate_string(
    value: Option<&Value>,
    path: &str,
    min_len: Option<usize>,
) -> Result<String, Issue> {
    let Some(Value::String(text)) = value else {
        return Err(invalid_at(path, "string", value));
    };
    if let Some(min_len) = min_len {
        if text.chars().count() < min_len {
            return Err(issue(
                path,
                format!("Too small: expected string to have >={min_len} characters"),
            ));
        }
    }
    Ok(text.clone())
}

fn validate_number(
    value: Option<&Value>,
    path: &str,
    integer: bool,
    min: Option<f64>,
    max: Option<f64>,
) -> Result<f64, Issue> {
    let Some(Value::Number(number)) = value else {
        return Err(invalid_at(path, "number", value));
    };
    let Some(number) = number.as_f64() else {
        return Err(invalid_at(path, "number", value));
    };
    if integer {
        if number.fract() != 0.0 {
            return Err(issue(path, "Invalid input: expected int, received number"));
        }
        // Zod's `.int()` enforces the JavaScript safe-integer range before any
        // explicit min/max constraint, with its own `expected int` bounds text.
        const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
        if number < -MAX_SAFE_INTEGER {
            return Err(issue(
                path,
                "Too small: expected int to be >=-9007199254740991",
            ));
        }
        if number > MAX_SAFE_INTEGER {
            return Err(issue(
                path,
                "Too big: expected int to be <=9007199254740991",
            ));
        }
    }
    if let Some(min) = min {
        if number < min {
            return Err(issue(
                path,
                format!("Too small: expected number to be >={}", format_bound(min)),
            ));
        }
    }
    if let Some(max) = max {
        if number > max {
            return Err(issue(
                path,
                format!("Too big: expected number to be <={}", format_bound(max)),
            ));
        }
    }
    Ok(number)
}

fn validate_bool(value: Option<&Value>, path: &str) -> Result<bool, Issue> {
    match value {
        Some(Value::Bool(value)) => Ok(*value),
        other => Err(invalid_at(path, "boolean", other)),
    }
}

fn validate_array<'a>(value: Option<&'a Value>, path: &str) -> Result<&'a Vec<Value>, Issue> {
    match value {
        Some(Value::Array(items)) => Ok(items),
        other => Err(invalid_at(path, "array", other)),
    }
}

fn validate_record<'a>(
    value: Option<&'a Value>,
    path: &str,
) -> Result<&'a Map<String, Value>, Issue> {
    match value {
        Some(Value::Object(object)) => Ok(object),
        other => Err(invalid_at(path, "record", other)),
    }
}

fn validate_enum(value: Option<&Value>, path: &str, options: &[&str]) -> Result<String, Issue> {
    let Some(Value::String(text)) = value else {
        return Err(enum_issue(path, options));
    };
    if options.iter().any(|option| option == text) {
        Ok(text.clone())
    } else {
        Err(enum_issue(path, options))
    }
}

fn enum_issue(path: &str, options: &[&str]) -> Issue {
    let joined = options
        .iter()
        .map(|option| format!("\"{option}\""))
        .collect::<Vec<_>>()
        .join("|");
    issue(path, format!("Invalid option: expected one of {joined}"))
}

fn is_optional_string(object: &Map<String, Value>, key: &str) -> bool {
    match object.get(key) {
        None => true,
        Some(Value::String(_)) => true,
        Some(_) => false,
    }
}

fn is_optional_bool(object: &Map<String, Value>, key: &str) -> bool {
    match object.get(key) {
        None => true,
        Some(Value::Bool(_)) => true,
        Some(_) => false,
    }
}

fn valid_base64_source(value: Option<&Value>) -> bool {
    let Some(Value::Object(source)) = value else {
        return false;
    };
    source.get("type").and_then(Value::as_str) == Some("base64")
        && matches!(source.get("media_type"), Some(Value::String(_)))
        && matches!(source.get("data"), Some(Value::String(_)))
}

fn valid_url_source(value: Option<&Value>) -> bool {
    let Some(Value::Object(source)) = value else {
        return false;
    };
    source.get("type").and_then(Value::as_str) == Some("url")
        && matches!(source.get("url"), Some(Value::String(_)))
}

fn valid_text_source(value: Option<&Value>) -> bool {
    let Some(Value::Object(source)) = value else {
        return false;
    };
    source.get("type").and_then(Value::as_str) == Some("text")
        && matches!(source.get("data"), Some(Value::String(_)))
        && is_optional_string(source, "media_type")
}

fn valid_content_source(value: Option<&Value>) -> bool {
    let Some(Value::Object(source)) = value else {
        return false;
    };
    if source.get("type").and_then(Value::as_str) != Some("content") {
        return false;
    }
    match source.get("content") {
        Some(Value::String(_)) => true,
        Some(Value::Array(parts)) => parts.iter().all(|part| {
            part.as_object().is_some_and(|block| {
                block.get("type").and_then(Value::as_str) == Some("text")
                    && matches!(block.get("text"), Some(Value::String(_)))
            })
        }),
        _ => false,
    }
}

fn valid_document_source(value: Option<&Value>) -> bool {
    valid_base64_source(value)
        || valid_url_source(value)
        || valid_text_source(value)
        || valid_content_source(value)
}

fn valid_image_source(value: Option<&Value>) -> bool {
    valid_base64_source(value) || valid_url_source(value)
}

fn valid_tool_result_content(value: Option<&Value>) -> bool {
    match value {
        None => true,
        Some(Value::String(_)) => true,
        Some(Value::Array(blocks)) => blocks.iter().all(|block| {
            let Some(object) = block.as_object() else {
                return false;
            };
            let kind = object.get("type").and_then(Value::as_str);
            if !matches!(kind, Some("text" | "image" | "document")) {
                return false;
            }
            valid_content_block(block)
        }),
        Some(_) => false,
    }
}

fn valid_content_block(block: &Value) -> bool {
    let Some(object) = block.as_object() else {
        return false;
    };
    let Some(kind) = object.get("type").and_then(Value::as_str) else {
        return false;
    };
    match kind {
        "text" => matches!(object.get("text"), Some(Value::String(_))),
        "image" => valid_image_source(object.get("source")),
        "document" => {
            valid_document_source(object.get("source"))
                && is_optional_string(object, "title")
                && is_optional_string(object, "context")
        }
        "audio" => valid_base64_source(object.get("source")),
        "video" => valid_image_source(object.get("source")),
        "tool_use" => {
            matches!(object.get("id"), Some(Value::String(_)))
                && matches!(object.get("name"), Some(Value::String(_)))
        }
        "tool_result" => {
            matches!(object.get("tool_use_id"), Some(Value::String(_)))
                && valid_tool_result_content(object.get("content"))
                && is_optional_bool(object, "is_error")
        }
        "thinking" => {
            matches!(object.get("thinking"), Some(Value::String(_)))
                && is_optional_string(object, "signature")
        }
        "redacted_thinking" => matches!(object.get("data"), Some(Value::String(_))),
        _ => false,
    }
}

fn valid_system_block(block: &Value) -> bool {
    block.as_object().is_some_and(|object| {
        object.get("type").and_then(Value::as_str) == Some("text")
            && matches!(object.get("text"), Some(Value::String(_)))
    })
}

fn validate_system(value: &Value) -> Result<(), Issue> {
    match value {
        Value::String(_) => Ok(()),
        Value::Array(blocks) if blocks.iter().all(valid_system_block) => Ok(()),
        _ => Err(issue("system", "Invalid input")),
    }
}

fn validate_message(value: &Value, path: &str) -> Result<(), Issue> {
    let Some(object) = value.as_object() else {
        return Err(invalid_at(path, "object", Some(value)));
    };
    let role = object.get("role");
    let valid_role =
        matches!(role, Some(Value::String(role)) if role == "user" || role == "assistant");
    if !valid_role {
        return Err(enum_issue(&format!("{path}.role"), &["user", "assistant"]));
    }
    match object.get("content") {
        Some(Value::String(_)) => Ok(()),
        Some(Value::Array(blocks)) if blocks.iter().all(valid_content_block) => Ok(()),
        _ => Err(issue(&format!("{path}.content"), "Invalid input")),
    }
}

fn validate_tools(value: &Value) -> Result<(), Issue> {
    let tools = validate_array(Some(value), "tools")?;
    for (index, tool) in tools.iter().enumerate() {
        let prefix = format!("tools.{index}");
        let Some(object) = tool.as_object() else {
            return Err(invalid_at(&prefix, "object", Some(tool)));
        };
        validate_string(object.get("name"), &format!("{prefix}.name"), Some(1))?;
        if let Some(description) = object.get("description") {
            validate_string(Some(description), &format!("{prefix}.description"), None)?;
        }
        validate_record(
            object.get("input_schema"),
            &format!("{prefix}.input_schema"),
        )?;
    }
    Ok(())
}

fn validate_tool_choice(value: &Value) -> Result<(), Issue> {
    let Some(object) = value.as_object() else {
        return Err(invalid_at("tool_choice", "object", Some(value)));
    };
    let kind = object.get("type").and_then(Value::as_str);
    match kind {
        Some("auto" | "any") => {
            if let Some(flag) = object.get("disable_parallel_tool_use") {
                validate_bool(Some(flag), "tool_choice.disable_parallel_tool_use")?;
            }
            Ok(())
        }
        Some("none") => Ok(()),
        Some("tool") => {
            validate_string(object.get("name"), "tool_choice.name", Some(1))?;
            if let Some(flag) = object.get("disable_parallel_tool_use") {
                validate_bool(Some(flag), "tool_choice.disable_parallel_tool_use")?;
            }
            Ok(())
        }
        _ => Err(issue(
            "tool_choice.type",
            "Invalid discriminator value. Expected 'auto' | 'any' | 'none' | 'tool'",
        )),
    }
}

fn validate_thinking(value: &Value) -> Result<(), Issue> {
    let Some(object) = value.as_object() else {
        return Err(invalid_at("thinking", "object", Some(value)));
    };
    validate_enum(
        object.get("type"),
        "thinking.type",
        &["enabled", "disabled", "adaptive"],
    )?;
    if let Some(budget) = object.get("budget_tokens") {
        validate_number(
            Some(budget),
            "thinking.budget_tokens",
            true,
            Some(1.0),
            None,
        )?;
    }
    if let Some(effort) = object.get("effort") {
        validate_string(Some(effort), "thinking.effort", None)?;
    }
    Ok(())
}

fn validate_output_config(value: &Value) -> Result<(), Issue> {
    let Some(object) = value.as_object() else {
        return Err(invalid_at("output_config", "object", Some(value)));
    };
    if let Some(effort) = object.get("effort") {
        validate_string(Some(effort), "output_config.effort", None)?;
    }
    if let Some(format) = object.get("format") {
        let Some(format) = format.as_object() else {
            return Err(invalid_at("output_config.format", "object", Some(format)));
        };
        validate_enum(
            format.get("type"),
            "output_config.format.type",
            &["text", "json_object", "json_schema"],
        )?;
        if let Some(schema) = format.get("schema") {
            validate_record(Some(schema), "output_config.format.schema")?;
        }
    }
    Ok(())
}

fn validate_anthropic_object(
    object: &Map<String, Value>,
    require_max_tokens: bool,
) -> Result<(), Issue> {
    validate_string(object.get("model"), "model", Some(1))?;

    let messages = validate_array(object.get("messages"), "messages")?;
    if messages.is_empty() {
        return Err(issue(
            "messages",
            "Too small: expected array to have >=1 items",
        ));
    }
    for (index, message) in messages.iter().enumerate() {
        validate_message(message, &format!("messages.{index}"))?;
    }

    if require_max_tokens {
        validate_number(
            object.get("max_tokens"),
            "max_tokens",
            true,
            Some(1.0),
            None,
        )?;
    } else if let Some(max_tokens) = object.get("max_tokens") {
        validate_number(Some(max_tokens), "max_tokens", true, Some(1.0), None)?;
    }

    if let Some(system) = object.get("system") {
        validate_system(system)?;
    }
    if let Some(stream) = object.get("stream") {
        validate_bool(Some(stream), "stream")?;
    }
    if let Some(temperature) = object.get("temperature") {
        validate_number(
            Some(temperature),
            "temperature",
            false,
            Some(0.0),
            Some(1.0),
        )?;
    }
    if let Some(top_p) = object.get("top_p") {
        validate_number(Some(top_p), "top_p", false, Some(0.0), Some(1.0))?;
    }
    if let Some(top_k) = object.get("top_k") {
        validate_number(Some(top_k), "top_k", false, None, None)?;
    }
    if let Some(stop_sequences) = object.get("stop_sequences") {
        let sequences = validate_array(Some(stop_sequences), "stop_sequences")?;
        for (index, sequence) in sequences.iter().enumerate() {
            validate_string(Some(sequence), &format!("stop_sequences.{index}"), None)?;
        }
    }
    if let Some(metadata) = object.get("metadata") {
        let Some(metadata) = metadata.as_object() else {
            return Err(invalid_at("metadata", "object", Some(metadata)));
        };
        if let Some(user_id) = metadata.get("user_id") {
            validate_string(Some(user_id), "metadata.user_id", None)?;
        }
    }
    if let Some(tools) = object.get("tools") {
        validate_tools(tools)?;
    }
    if let Some(tool_choice) = object.get("tool_choice") {
        validate_tool_choice(tool_choice)?;
    }
    if let Some(thinking) = object.get("thinking") {
        validate_thinking(thinking)?;
    }
    if let Some(output_config) = object.get("output_config") {
        validate_output_config(output_config)?;
    }
    if let Some(reasoning_effort) = object.get("reasoning_effort") {
        validate_string(Some(reasoning_effort), "reasoning_effort", None)?;
    }
    if let Some(service_tier) = object.get("service_tier") {
        validate_string(Some(service_tier), "service_tier", None)?;
    }
    if let Some(mcp_servers) = object.get("mcp_servers") {
        validate_array(Some(mcp_servers), "mcp_servers")?;
    }
    Ok(())
}

fn wrap_issue(issue: &Issue, label: &str) -> ApiError {
    let (message, param) = if issue.path.is_empty() {
        (
            format!("Invalid {label} — {}", issue.message),
            label.to_string(),
        )
    } else {
        (
            format!("Invalid {label}: `{}` — {}", issue.path, issue.message),
            issue.path.clone(),
        )
    };
    ApiError::bad_request(message)
        .with_code("invalid_request")
        .with_param(param)
}

fn parse_anthropic_body(body: Option<Value>, require_max_tokens: bool) -> Result<Value, ApiError> {
    let Some(value) = body else {
        return Err(wrap_issue(&invalid_at("", "object", None), "request body"));
    };
    if !value.is_object() {
        return Err(wrap_issue(
            &invalid_at("", "object", Some(&value)),
            "request body",
        ));
    }
    let stripped = strip_null_fields(value, NULL_MEANS_UNSET_FIELDS);
    let Value::Object(object) = &stripped else {
        unreachable!("object body stays an object after null stripping");
    };
    validate_anthropic_object(object, require_max_tokens)
        .map_err(|issue| wrap_issue(&issue, "request body"))?;
    Ok(stripped)
}

/// Validate a `POST /v1/messages` body, returning the null-stripped value.
pub fn parse_anthropic_messages_body(body: Option<Value>) -> Result<Value, ApiError> {
    parse_anthropic_body(body, MESSAGES_REQUIRE_MAX_TOKENS)
}

/// Validate a `POST /v1/messages/count_tokens` body (`max_tokens` optional).
pub fn parse_anthropic_count_tokens_body(body: Option<Value>) -> Result<Value, ApiError> {
    parse_anthropic_body(body, COUNT_REQUIRE_MAX_TOKENS)
}

// ------------------------------------------------------------- normalisation ---

/// Options that shape the normalisation of an Anthropic body.
pub struct ToInternalOptions<'a> {
    pub ctx: &'a AppContext,
    /// Canonical `provider/model` reference to use for the internal request.
    pub model: String,
    /// Explicit thinking-effort variant parsed from `model#variant`.
    pub variant: Option<String>,
    pub conversation_key: Option<String>,
    pub agent: Option<String>,
    pub signal: Option<CancelToken>,
    /// When false, media blocks are not fetched or decoded; they contribute a
    /// short placeholder instead. Used by `count_tokens`.
    pub resolve_media: bool,
    /// Request-level media budget shared by every media block of the request.
    pub budget: Option<MediaBudget>,
}

impl<'a> ToInternalOptions<'a> {
    pub fn new(ctx: &'a AppContext, model: String) -> Self {
        Self {
            ctx,
            model,
            variant: None,
            conversation_key: None,
            agent: None,
            signal: None,
            resolve_media: true,
            budget: None,
        }
    }
}

fn assert_thinking_budget(
    thinking: Option<&Value>,
    max_budget_tokens: u64,
) -> Result<(), ApiError> {
    let Some(thinking) = thinking else {
        return Ok(());
    };
    if thinking.get("type").and_then(Value::as_str) != Some("enabled") {
        return Ok(());
    }
    let budget = thinking.get("budget_tokens").and_then(json_u64);
    let effort = thinking.get("effort");
    if budget.is_none() && effort.is_none() {
        return Err(ApiError::bad_request(
            "`thinking.type: \"enabled\"` requires an integer `budget_tokens` (or the non-standard `effort` alias).",
        )
        .with_code("invalid_request")
        .with_param("thinking.budget_tokens"));
    }
    if max_budget_tokens > 0 {
        if let Some(budget) = budget {
            if budget > max_budget_tokens {
                return Err(ApiError::bad_request(format!(
                    "`thinking.budget_tokens` is {budget}, above the {max_budget_tokens} this deployment allows."
                ))
                .with_code("invalid_request")
                .with_param("thinking.budget_tokens"));
            }
        }
    }
    Ok(())
}

fn adaptive_uses_output_effort(thinking: Option<&Value>) -> bool {
    let Some(thinking) = thinking else {
        return false;
    };
    if thinking.get("type").and_then(Value::as_str) != Some("adaptive") {
        return false;
    }
    if thinking.get("budget_tokens").is_some() {
        return false;
    }
    match thinking.get("effort").and_then(Value::as_str) {
        None => true,
        Some(effort) => js_trim(effort).is_empty(),
    }
}

fn assert_message_roles(message: &Value) -> Result<(), ApiError> {
    let Some(content) = message.get("content").and_then(Value::as_array) else {
        return Ok(());
    };
    let role = message.get("role").and_then(Value::as_str).unwrap_or("");
    if role != "user" && content.iter().any(is_media_block) {
        return Err(ApiError::bad_request(format!(
            "Media content blocks are only supported on `user` messages (received a `{role}` message)."
        ))
        .with_code("invalid_request")
        .with_param("messages"));
    }
    for block in content {
        let kind = block.get("type").and_then(Value::as_str);
        if kind == Some("tool_use") && role != "assistant" {
            return Err(ApiError::bad_request(
                "`tool_use` blocks are only allowed in assistant messages.",
            )
            .with_code("invalid_request")
            .with_param("messages"));
        }
        if kind == Some("tool_result") && role != "user" {
            return Err(ApiError::bad_request(
                "`tool_result` blocks are only allowed in user messages.",
            )
            .with_code("invalid_request")
            .with_param("messages"));
        }
    }
    Ok(())
}

fn system_to_text(system: Option<&Value>) -> String {
    match system {
        None => String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(blocks)) => blocks
            .iter()
            .filter_map(|block| block.get("text").and_then(Value::as_str))
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n"),
        Some(_) => String::new(),
    }
}

fn arguments_from_input(input: Option<&Value>) -> String {
    match input {
        None | Some(Value::Null) => "{}".to_string(),
        Some(value) => crate::adapter::common::tools::stringify_js(value),
    }
}

fn is_js_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
            | '\u{FEFF}'
    )
}

fn js_trim(text: &str) -> &str {
    text.trim_matches(is_js_whitespace)
}

fn json_u64(value: &Value) -> Option<u64> {
    if let Some(number) = value.as_u64() {
        return Some(number);
    }
    let number = value.as_f64()?;
    if !number.is_finite() || number.fract() != 0.0 || number < 0.0 {
        return None;
    }
    if number <= u64::MAX as f64 {
        Some(number as u64)
    } else {
        None
    }
}

fn map_tool_choice(choice: Option<&Value>) -> Option<ToolChoice> {
    let choice = choice?;
    match choice.get("type").and_then(Value::as_str) {
        Some("auto") => Some(ToolChoice::Auto),
        Some("any") => Some(ToolChoice::Required),
        Some("none") => Some(ToolChoice::None),
        Some("tool") => choice
            .get("name")
            .and_then(Value::as_str)
            .map(|name| ToolChoice::Named(name.to_string())),
        _ => None,
    }
}

fn map_output_format(config: Option<&Value>) -> Option<ResponseFormat> {
    let format = config?.get("format")?;
    match format.get("type").and_then(Value::as_str)? {
        "text" => None,
        "json_object" => Some(ResponseFormat {
            r#type: ResponseFormatType::JsonObject,
            name: None,
            schema: None,
        }),
        "json_schema" => Some(ResponseFormat {
            r#type: ResponseFormatType::JsonSchema,
            name: None,
            schema: format.get("schema").cloned(),
        }),
        _ => None,
    }
}

#[derive(Debug, Clone)]
enum MediaValue {
    Text(String),
    Attachment(Attachment),
}

#[derive(Debug, Clone, Copy)]
enum MediaTarget {
    Top(usize),
    Nested {
        result_index: usize,
        nested_index: usize,
    },
}

enum MediaSlot<'a> {
    Top {
        block: &'a Value,
        media_index: usize,
    },
    Nested {
        block: &'a Value,
        result_index: usize,
        nested_index: usize,
    },
}

fn block_type(value: &Value) -> Option<&str> {
    value.get("type").and_then(Value::as_str)
}

fn is_media_block(value: &Value) -> bool {
    matches!(
        block_type(value),
        Some("image" | "document" | "audio" | "video")
    )
}

fn schedule_message_media(content: &[Value]) -> Vec<MediaSlot<'_>> {
    let mut slots = Vec::new();
    let mut media_index = 0usize;
    for block in content {
        if !is_media_block(block) {
            continue;
        }
        slots.push(MediaSlot::Top { block, media_index });
        media_index += 1;
    }
    let mut result_index = 0usize;
    for block in content {
        if block_type(block) != Some("tool_result") {
            continue;
        }
        if let Some(Value::Array(nested_blocks)) = block.get("content") {
            let mut nested_index = 0usize;
            for nested in nested_blocks {
                let kind = block_type(nested);
                if kind != Some("image") && kind != Some("document") {
                    continue;
                }
                slots.push(MediaSlot::Nested {
                    block: nested,
                    result_index,
                    nested_index,
                });
                nested_index += 1;
            }
        }
        result_index += 1;
    }
    slots
}

fn url_placeholder_hint(url: &str) -> String {
    let Ok(parsed) = Url::parse(url) else {
        return String::new();
    };
    if parsed.scheme() == "http" || parsed.scheme() == "https" {
        describe_url(&parsed)
    } else {
        String::new()
    }
}

fn media_placeholder(block: &Value) -> String {
    let kind = block_type(block).unwrap_or("");
    let source = block.get("source");
    let source_type = source
        .and_then(|source| source.get("type"))
        .and_then(Value::as_str);
    let hint = match source_type {
        Some("url") => url_placeholder_hint(
            source
                .and_then(|source| source.get("url"))
                .and_then(Value::as_str)
                .unwrap_or(""),
        ),
        Some("base64") => source
            .and_then(|source| source.get("media_type"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        Some("text") => source
            .and_then(|source| source.get("media_type"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    };
    media_marker(kind, Some(&hint))
}

fn inline_document_text(block: &Value) -> Option<String> {
    let source = block.get("source")?;
    let body = match source.get("type").and_then(Value::as_str) {
        Some("text") => source
            .get("data")
            .and_then(Value::as_str)
            .map(str::to_string),
        Some("content") => match source.get("content") {
            Some(Value::String(content)) => Some(content.clone()),
            Some(Value::Array(parts)) => Some(
                parts
                    .iter()
                    .map(|part| part.get("text").and_then(Value::as_str).unwrap_or(""))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        },
        _ => None,
    }?;
    let mut parts: Vec<String> = Vec::new();
    for key in ["title", "context"] {
        if let Some(text) = block.get(key).and_then(Value::as_str) {
            if !text.is_empty() {
                parts.push(text.to_string());
            }
        }
    }
    if !body.is_empty() {
        parts.push(body);
    }
    Some(parts.join("\n"))
}

fn media_source_of(block: &Value) -> Option<MediaSource> {
    let source = block.get("source")?;
    match source.get("type").and_then(Value::as_str)? {
        "base64" => Some(MediaSource {
            base64: source
                .get("data")
                .and_then(Value::as_str)
                .map(str::to_string),
            mime: source
                .get("media_type")
                .and_then(Value::as_str)
                .map(str::to_string),
            ..Default::default()
        }),
        "url" => Some(media_source_from_url(
            source.get("url").and_then(Value::as_str).unwrap_or(""),
            MediaSource::default(),
        )),
        _ => None,
    }
}

fn assign_media(
    media: &mut [MediaValue],
    tool_result_media: &mut [Vec<MediaValue>],
    target: MediaTarget,
    value: MediaValue,
) {
    match target {
        MediaTarget::Top(index) => {
            if let Some(slot) = media.get_mut(index) {
                *slot = value;
            }
        }
        MediaTarget::Nested {
            result_index,
            nested_index,
        } => {
            if let Some(nested) = tool_result_media
                .get_mut(result_index)
                .and_then(|blocks| blocks.get_mut(nested_index))
            {
                *nested = value;
            }
        }
    }
}

async fn resolve_block_media(
    content: &[Value],
    ctx: &AppContext,
    signal: Option<&CancelToken>,
    resolve_media: bool,
    budget: &MediaBudget,
) -> Result<(Vec<MediaValue>, Vec<Vec<MediaValue>>), ApiError> {
    let media_blocks: Vec<&Value> = content
        .iter()
        .filter(|block| is_media_block(block))
        .collect();
    let tool_result_blocks: Vec<&Value> = content
        .iter()
        .filter(|block| block_type(block) == Some("tool_result"))
        .collect();
    let mut media: Vec<MediaValue> = media_blocks
        .iter()
        .map(|block| MediaValue::Text(media_placeholder(block)))
        .collect();
    let mut tool_result_media: Vec<Vec<MediaValue>> = tool_result_blocks
        .iter()
        .map(|block| match block.get("content") {
            Some(Value::Array(nested)) => nested
                .iter()
                .filter(|item| matches!(block_type(item), Some("image" | "document")))
                .map(|item| MediaValue::Text(media_placeholder(item)))
                .collect(),
            _ => Vec::new(),
        })
        .collect();

    let limit_bytes = ctx.config.max_attachment_bytes.min(budget.max_bytes);
    let mut pending: Vec<(usize, MediaTarget)> = Vec::new();
    let mut sources: Vec<MediaSource> = Vec::new();
    for slot in schedule_message_media(content) {
        let (block, target) = match slot {
            MediaSlot::Top { block, media_index } => (block, MediaTarget::Top(media_index)),
            MediaSlot::Nested {
                block,
                result_index,
                nested_index,
            } => (
                block,
                MediaTarget::Nested {
                    result_index,
                    nested_index,
                },
            ),
        };
        if block_type(block) == Some("document") {
            if let Some(inline) = inline_document_text(block) {
                assign_media(
                    &mut media,
                    &mut tool_result_media,
                    target,
                    MediaValue::Text(inline),
                );
                continue;
            }
        }
        let Some(source) = media_source_of(block) else {
            continue;
        };
        if !resolve_media {
            if !budget.claim_slot() {
                record_attachment_omission(&ctx.metrics, OmissionReason::Count);
                continue;
            }
            if let Err(error) = assert_encoded_source_valid(&source, "messages", limit_bytes) {
                budget.release_slot();
                return Err(error);
            }
            continue;
        }
        pending.push((sources.len(), target));
        sources.push(source);
    }

    if !sources.is_empty() {
        let metrics = ctx.metrics.clone();
        let on_omit: OmitCallback = Arc::new(move |omission: &OmittedAttachment| {
            record_attachment_omission(&metrics, omission);
            Ok(())
        });
        let resolved = resolve_attachments(
            &sources,
            &ctx.config,
            ResolveAttachmentsOptions {
                field: Some("messages".to_string()),
                signal: signal.cloned(),
                budget: Some(budget.clone()),
                resolver: None,
                concurrency: None,
                on_omit: Some(on_omit),
            },
        )
        .await?;
        let omitted: HashSet<usize> = resolved.omitted.iter().map(|entry| entry.index).collect();
        let mut attachment_index = 0usize;
        for (batch_index, target) in pending {
            if omitted.contains(&batch_index) {
                continue;
            }
            let attachment = resolved.attachments.get(attachment_index).cloned();
            attachment_index += 1;
            if let Some(attachment) = attachment {
                assign_media(
                    &mut media,
                    &mut tool_result_media,
                    target,
                    MediaValue::Attachment(attachment),
                );
            }
        }
    }

    Ok((media, tool_result_media))
}

fn tool_result_text(content: Option<&Value>, resolved: &[MediaValue]) -> String {
    let Some(content) = content else {
        return String::new();
    };
    if let Value::String(text) = content {
        return text.clone();
    }
    let Some(blocks) = content.as_array() else {
        return String::new();
    };
    let mut parts: Vec<String> = Vec::new();
    let mut cursor = 0usize;
    for block in blocks {
        if block_type(block) == Some("text") {
            parts.push(
                block
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            );
            continue;
        }
        let value = resolved.get(cursor);
        cursor += 1;
        match value {
            Some(MediaValue::Text(text)) => parts.push(text.clone()),
            Some(MediaValue::Attachment(_)) | None => parts.push(media_placeholder(block)),
        }
    }
    parts.join("\n")
}

fn with_tool_error(label: bool, text: String) -> String {
    if !label {
        return text;
    }
    if text.is_empty() {
        "[tool error]".to_string()
    } else {
        format!("[tool error]\n{text}")
    }
}

/// Normalise a validated Anthropic body into the internal request model.
pub async fn to_internal_request(
    body: &Value,
    options: &ToInternalOptions<'_>,
) -> Result<InternalRequest, ApiError> {
    assert_thinking_budget(
        body.get("thinking"),
        options.ctx.config.max_thinking_budget_tokens,
    )?;
    let messages_value = body
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for message in &messages_value {
        assert_message_roles(message)?;
    }

    let thinking = body.get("thinking");
    let output_config = body.get("output_config");
    let output_effort = output_config
        .and_then(|config| config.get("effort"))
        .and_then(Value::as_str);
    let thinking_reasoning = if let Some(thinking) = thinking {
        reasoning_from_thinking(Some(ThinkingInput {
            r#type: thinking.get("type").and_then(Value::as_str),
            budget_tokens: thinking.get("budget_tokens").and_then(json_u64),
            effort: thinking.get("effort").and_then(Value::as_str),
        }))?
    } else {
        None
    };
    let mut reasoning: Option<ReasoningRequest> = thinking_reasoning.clone();
    if thinking_reasoning.is_none() {
        let from_output = reasoning_from_effort(output_effort, "output_config.effort")?;
        reasoning = match from_output {
            Some(reasoning) => Some(reasoning),
            None => reasoning_from_effort(
                body.get("reasoning_effort").and_then(Value::as_str),
                "reasoning_effort",
            )?,
        };
    } else if adaptive_uses_output_effort(thinking) {
        reasoning =
            reasoning_from_effort(output_effort, "output_config.effort")?.or(thinking_reasoning);
    }

    let stop_sequences_input: Vec<String> = body
        .get("stop_sequences")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let stop_sequences = normalise_stop_sequences(stop_sequences_input, "stop_sequences")?;

    let tools: Vec<ToolDefinition> = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|tool| {
                    let name = tool
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let description = tool
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let parameters = tool
                        .get("input_schema")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    ToolDefinition {
                        name,
                        description,
                        parameters,
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let response_format = map_output_format(output_config);
    let tool_choice = map_tool_choice(body.get("tool_choice"));

    let mut messages: Vec<InternalMessage> = Vec::new();
    let system_text = system_to_text(body.get("system"));
    if !js_trim(&system_text).is_empty() {
        messages.push(InternalMessage {
            role: MessageRole::System,
            text: system_text,
            ..Default::default()
        });
    }

    let mut tool_names: HashMap<String, String> = HashMap::new();
    let budget = options.budget.clone().unwrap_or_else(|| {
        create_media_budget(MediaBudgetLimits::new(
            options.ctx.config.max_attachments,
            options.ctx.config.max_attachment_bytes,
        ))
    });
    let mut has_conversation_content = false;

    for message in &messages_value {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("user");
        let content = message.get("content").cloned().unwrap_or(Value::Null);
        if let Value::String(text) = content {
            if js_trim(&text).is_empty() {
                continue;
            }
            messages.push(InternalMessage {
                role: if role == "assistant" {
                    MessageRole::Assistant
                } else {
                    MessageRole::User
                },
                text,
                ..Default::default()
            });
            has_conversation_content = true;
            continue;
        }
        let blocks = content.as_array().cloned().unwrap_or_default();
        let (resolved_media, resolved_tool_result_media) = resolve_block_media(
            &blocks,
            options.ctx,
            options.signal.as_ref(),
            options.resolve_media,
            &budget,
        )
        .await?;
        let mut text_parts: Vec<String> = Vec::new();
        let mut attachments: Vec<Attachment> = Vec::new();
        let mut tool_calls: Vec<ToolCall> = Vec::new();
        let mut tool_results: Vec<InternalMessage> = Vec::new();
        let mut tool_result_attachments: Vec<Attachment> = Vec::new();
        let mut media_cursor = 0usize;
        let mut tool_result_cursor = 0usize;

        for block in &blocks {
            match block_type(block) {
                Some("text") => {
                    text_parts.push(
                        block
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    );
                }
                Some("thinking" | "redacted_thinking") => {}
                Some("image" | "document" | "audio" | "video") => {
                    let resolved = resolved_media.get(media_cursor);
                    media_cursor += 1;
                    match resolved {
                        Some(MediaValue::Text(text)) => text_parts.push(text.clone()),
                        Some(MediaValue::Attachment(attachment)) => {
                            attachments.push(attachment.clone());
                        }
                        None => {}
                    }
                }
                Some("tool_use") => {
                    let id = block
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let name = block
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    tool_calls.push(ToolCall {
                        id: id.clone(),
                        name: name.clone(),
                        arguments: arguments_from_input(block.get("input")),
                    });
                    tool_names.insert(id, name);
                }
                Some("tool_result") => {
                    let nested = resolved_tool_result_media
                        .get(tool_result_cursor)
                        .cloned()
                        .unwrap_or_default();
                    tool_result_cursor += 1;
                    for value in &nested {
                        if let MediaValue::Attachment(attachment) = value {
                            tool_result_attachments.push(attachment.clone());
                        }
                    }
                    let tool_use_id = block
                        .get("tool_use_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let result = InternalMessage {
                        role: MessageRole::Tool,
                        text: with_tool_error(
                            block.get("is_error").and_then(Value::as_bool) == Some(true),
                            tool_result_text(block.get("content"), &nested),
                        ),
                        tool_call_id: Some(tool_use_id.clone()),
                        name: tool_names.get(&tool_use_id).cloned(),
                        ..Default::default()
                    };
                    tool_results.push(result);
                }
                _ => {}
            }
        }

        let text = text_parts
            .iter()
            .filter(|part| !js_trim(part).is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n\n");

        if role == "assistant" {
            if !text.is_empty() || !tool_calls.is_empty() {
                let assistant = InternalMessage {
                    role: MessageRole::Assistant,
                    text,
                    tool_calls: if tool_calls.is_empty() {
                        None
                    } else {
                        Some(std::mem::take(&mut tool_calls))
                    },
                    ..Default::default()
                };
                messages.push(assistant);
                has_conversation_content = true;
            }
        } else if !text.is_empty() || !attachments.is_empty() || !tool_result_attachments.is_empty()
        {
            let mut carried = attachments;
            carried.extend(tool_result_attachments);
            let user = InternalMessage {
                role: MessageRole::User,
                text,
                attachments: if carried.is_empty() {
                    None
                } else {
                    Some(carried)
                },
                ..Default::default()
            };
            messages.push(user);
            has_conversation_content = true;
        }

        if !tool_results.is_empty() {
            has_conversation_content = true;
            messages.extend(tool_results);
        }
    }

    if !has_conversation_content {
        return Err(ApiError::bad_request(
            "At least one message must carry text, media or a tool result.",
        )
        .with_code("invalid_request")
        .with_param("messages"));
    }

    let mut request = InternalRequest {
        surface: Surface::AnthropicMessages,
        model: options.model.clone(),
        messages,
        stream: body.get("stream").and_then(Value::as_bool) == Some(true),
        tools,
        ..Default::default()
    };
    if let Some(variant) = &options.variant {
        request.variant = Some(variant.clone());
    }
    if let Some(conversation_key) = &options.conversation_key {
        request.conversation_key = Some(conversation_key.clone());
    }
    if let Some(agent) = &options.agent {
        request.agent = Some(agent.clone());
    }
    request.reasoning = reasoning;
    request.response_format = response_format;
    if let Some(temperature) = body.get("temperature").and_then(Value::as_f64) {
        request.temperature = Some(temperature);
    }
    if let Some(top_p) = body.get("top_p").and_then(Value::as_f64) {
        request.top_p = Some(top_p);
    }
    if let Some(max_tokens) = body.get("max_tokens").and_then(json_u64) {
        request.max_tokens = Some(max_tokens);
    }
    if let Some(service_tier) = body.get("service_tier").and_then(Value::as_str) {
        request.service_tier = Some(service_tier.to_string());
    }
    if !stop_sequences.is_empty() {
        request.stop = Some(stop_sequences);
    }
    request.tool_choice = tool_choice;
    if let Some(choice) = body.get("tool_choice") {
        if choice.get("type").and_then(Value::as_str) != Some("none") {
            request.parallel_tool_calls = Some(
                choice
                    .get("disable_parallel_tool_use")
                    .and_then(Value::as_bool)
                    != Some(true),
            );
        }
    }
    if let Some(Value::Object(metadata)) = body.get("metadata") {
        let mut kept = Map::new();
        if let Some(user_id) = metadata.get("user_id") {
            kept.insert("user_id".to_string(), user_id.clone());
        }
        request.metadata = Some(Value::Object(kept));
    }

    Ok(request)
}

/// Bytes per token charged for inline media by the `count_tokens` estimate.
const MEDIA_BYTES_PER_TOKEN: u64 = 750;

fn base64_decoded_bytes(payload: &str) -> u64 {
    let cleaned: String = payload
        .chars()
        .filter(|character| !is_js_whitespace(*character))
        .collect();
    let mut slice = cleaned.as_str();
    if let Some(rest) = slice.strip_suffix("==") {
        slice = rest;
    } else if let Some(rest) = slice.strip_suffix('=') {
        slice = rest;
    }
    // JavaScript string length counts UTF-16 code units.
    let units = slice.encode_utf16().count();
    ((units as u128 * 3) / 4) as u64
}

fn data_uri_base64_payload(uri: &str) -> Option<&str> {
    if uri.len() < 5 || !uri.as_bytes()[..5].eq_ignore_ascii_case(b"data:") {
        return None;
    }
    let comma = uri.find(',')?;
    let meta = &uri[5..comma];
    if meta.len() < 7 || !meta[meta.len() - 7..].eq_ignore_ascii_case(";base64") {
        return None;
    }
    Some(&uri[comma + 1..])
}

/// Per-modality media token estimate of one Anthropic request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MediaTokenBreakdown {
    pub image: u64,
    pub document: u64,
    pub audio: u64,
    pub video: u64,
    pub total: u64,
}

/// Prompt-token cost of the media blocks a request declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AnthropicMediaTokenEstimate {
    /// Admitted media blocks that carry bytes or a URL (inline text excluded).
    pub items: u64,
    pub tokens: u64,
    pub breakdown: MediaTokenBreakdown,
}

fn add_media_bytes(kind: &str, source: &MediaSource, bytes: &mut [u64; 4]) {
    let index = match kind {
        "image" => 0,
        "document" => 1,
        "audio" => 2,
        "video" => 3,
        _ => return,
    };
    if let Some(base64) = source.base64.as_deref() {
        bytes[index] += base64_decoded_bytes(base64);
        return;
    }
    if let Some(data_uri) = source.data_uri.as_deref() {
        if let Some(payload) = data_uri_base64_payload(data_uri) {
            bytes[index] += base64_decoded_bytes(payload);
        }
    }
}

/// Estimate the media token cost of one parsed Anthropic request.
pub fn estimate_media_token_breakdown(
    body: &Value,
    budget: MediaBudget,
) -> AnthropicMediaTokenEstimate {
    let mut bytes = [0u64; 4];
    let mut items = 0u64;
    if let Some(messages) = body.get("messages").and_then(Value::as_array) {
        for message in messages {
            let Some(content) = message.get("content").and_then(Value::as_array) else {
                continue;
            };
            for slot in schedule_message_media(content) {
                let block = match slot {
                    MediaSlot::Top { block, .. } | MediaSlot::Nested { block, .. } => block,
                };
                let Some(source) = media_source_of(block) else {
                    continue;
                };
                if !budget.claim_slot() {
                    continue;
                }
                items += 1;
                add_media_bytes(block_type(block).unwrap_or(""), &source, &mut bytes);
            }
        }
    }
    let to_tokens = |value: u64| -> u64 {
        if value == 0 {
            0
        } else {
            value.div_ceil(MEDIA_BYTES_PER_TOKEN)
        }
    };
    let breakdown = MediaTokenBreakdown {
        image: to_tokens(bytes[0]),
        document: to_tokens(bytes[1]),
        audio: to_tokens(bytes[2]),
        video: to_tokens(bytes[3]),
        total: 0,
    };
    let tokens = breakdown.image + breakdown.document + breakdown.audio + breakdown.video;
    AnthropicMediaTokenEstimate {
        items,
        tokens,
        breakdown: MediaTokenBreakdown {
            total: tokens,
            ..breakdown
        },
    }
}

// ------------------------------------------------------------- response shaping ---

/// Render an error as the Anthropic envelope with a real HTTP status.
pub fn anthropic_error_response(error: &ApiError) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(error.status).unwrap_or(StatusCode::BAD_REQUEST));
    if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
        let seconds = retry_after_ms.div_ceil(1_000);
        if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
            builder = builder.header(RETRY_AFTER, value);
        }
    }
    let body = to_anthropic_error(error);
    builder
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(serde_json::to_vec(&body).unwrap_or_default()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn anthropic_error_frame(error: &ApiError) -> Value {
    let mut body = to_anthropic_error(error);
    if let Some(object) = body.as_object_mut() {
        if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
            object.insert("retry_after_ms".to_string(), json!(retry_after_ms));
        }
    }
    body
}

fn new_message_id() -> String {
    let bytes = uuid::Uuid::new_v4();
    let encoded = hex::encode(&bytes.as_bytes()[..12]);
    format!("msg_{encoded}")
}

fn thinking_signature(id: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(format!("opencode-api:{id}"))
}

/// Generation knobs the gateway records but cannot apply, in stable order.
pub fn unapplied_generation_knobs(request: &InternalRequest) -> Vec<&'static str> {
    let mut unapplied = Vec::new();
    if request.temperature.is_some() {
        unapplied.push("temperature");
    }
    if request.top_p.is_some() {
        unapplied.push("top_p");
    }
    if request.max_tokens.is_some() {
        unapplied.push("max_tokens");
    }
    if request.service_tier.is_some() {
        unapplied.push("service_tier");
    }
    unapplied
}

fn reasoning_requested(request: &InternalRequest) -> bool {
    request
        .reasoning
        .as_ref()
        .is_some_and(|reasoning| reasoning.disabled != Some(true))
}

fn reasoning_extension(
    requested: bool,
    enabled: bool,
    variant: Option<&str>,
    note: Option<&str>,
) -> Value {
    let mut object = Map::new();
    object.insert("requested".to_string(), json!(requested));
    object.insert("enabled".to_string(), json!(enabled));
    if let Some(variant) = variant.filter(|value| !value.is_empty()) {
        object.insert("effort".to_string(), json!(variant));
    }
    if let Some(note) = note.filter(|value| !value.is_empty()) {
        object.insert("note".to_string(), json!(note));
    }
    Value::Object(object)
}

fn usage_payload(usage: &Usage) -> Value {
    json!({
        "input_tokens": usage.input_tokens,
        "output_tokens": usage.output_tokens + usage.reasoning_tokens,
        "cache_creation_input_tokens": usage.cache_write_tokens,
        "cache_read_input_tokens": usage.cache_read_tokens,
    })
}

fn map_stop_reason(
    finish_reason: FinishReason,
    calls: &[ToolCall],
    tools_offered: bool,
) -> Option<&'static str> {
    if !calls.is_empty() && tools_offered {
        return Some("tool_use");
    }
    match finish_reason {
        FinishReason::Length => Some("max_tokens"),
        FinishReason::ToolCalls => Some("tool_use"),
        FinishReason::ContentFilter => Some("refusal"),
        FinishReason::Error => None,
        FinishReason::Cancelled | FinishReason::Stop => Some("end_turn"),
    }
}

fn stop_reason_for(
    matched: Option<&str>,
    finish_reason: FinishReason,
    calls: &[ToolCall],
    tools_offered: bool,
) -> Option<&'static str> {
    if matched.is_some() {
        return Some("stop_sequence");
    }
    map_stop_reason(finish_reason, calls, tools_offered)
}

/// Apply `stop_sequences` to a complete assistant text.
pub fn truncate_at_stop_sequence(text: &str, sequences: &[String]) -> (String, Option<String>) {
    let mut filter = StopFilter::new(sequences.iter());
    let kept = format!("{}{}", filter.push(text), filter.finish());
    let matched = filter.matched_sequence().map(str::to_string);
    (kept, matched)
}

fn parse_tool_input(raw: &str) -> Value {
    match serde_json::from_str::<Value>(raw) {
        Ok(value @ Value::Object(_)) => value,
        _ => Value::Object(Map::new()),
    }
}

fn turn_failure_error() -> ApiError {
    ApiError::new(
        502,
        ErrorKind::UpstreamError,
        "The OpenCode turn failed before it could complete.",
        ApiErrorOptions {
            code: Some("upstream_error".to_string()),
            ..ApiErrorOptions::default()
        },
    )
}

/// Build the non-streaming Anthropic response payload.
fn render_anthropic_message(
    collected: &CollectedCompletion,
    request: &InternalRequest,
    stop_sequence: Option<&str>,
) -> Result<Value, ApiError> {
    if collected.finish_reason == FinishReason::Error {
        return Err(turn_failure_error());
    }
    let id = new_message_id();
    let mut content: Vec<Value> = Vec::new();
    if !collected.reasoning.is_empty() && collected.reasoning_enabled {
        content.push(json!({
            "type": "thinking",
            "thinking": collected.reasoning,
            "signature": thinking_signature(&id),
        }));
    }
    if !collected.text.is_empty() {
        content.push(json!({ "type": "text", "text": collected.text }));
    }
    for call in &collected.calls {
        content.push(json!({
            "type": "tool_use",
            "id": call.id,
            "name": call.name,
            "input": parse_tool_input(&call.arguments),
        }));
    }
    let model = if collected.model.is_empty() {
        request.model.clone()
    } else {
        collected.model.clone()
    };
    let unapplied = unapplied_generation_knobs(request);
    let stop_reason = stop_reason_for(
        stop_sequence,
        collected.finish_reason,
        &collected.calls,
        !request.tools.is_empty(),
    );

    let mut extension = Map::new();
    extension.insert("session_id".to_string(), json!(collected.session_id));
    extension.insert("agent".to_string(), json!(collected.agent));
    extension.insert("variant".to_string(), json!(collected.variant));
    extension.insert(
        "reused_session".to_string(),
        json!(collected.reused_session),
    );
    extension.insert(
        "native_tool_calls".to_string(),
        json!(collected.native_tools.len()),
    );
    if let Some(fallback_from) = &collected.fallback_from {
        extension.insert("fallback_from".to_string(), json!(fallback_from));
    }
    if let Some(fallback_attempts) = collected.fallback_attempts {
        extension.insert("fallback_attempts".to_string(), json!(fallback_attempts));
    }
    extension.insert(
        "interrupted".to_string(),
        json!(collected.finish_reason == FinishReason::Cancelled),
    );
    extension.insert(
        "reasoning".to_string(),
        reasoning_extension(
            reasoning_requested(request),
            collected.reasoning_enabled,
            collected.variant.as_deref(),
            collected.note.as_deref(),
        ),
    );
    if let Some(stop) = request.stop.as_ref().filter(|stop| !stop.is_empty()) {
        extension.insert("stop".to_string(), json!(stop));
    }
    if !unapplied.is_empty() {
        extension.insert("unapplied".to_string(), json!(unapplied));
    }
    if let Some(cost) = completion_cost(collected.cost) {
        extension.insert("cost".to_string(), json!(cost));
    }

    Ok(json!({
        "id": id,
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": stop_sequence,
        "usage": usage_payload(&collected.usage),
        "x_opencode": Value::Object(extension),
    }))
}

// ------------------------------------------------------------- streaming ---

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenBlock {
    Thinking,
    Text,
}

struct AnthropicStreamState {
    id: String,
    model: String,
    index: u32,
    open_index: Option<u32>,
    open_kind: Option<OpenBlock>,
    reasoning_enabled: bool,
    reasoning_note: Option<String>,
    reasoning_effort: Option<String>,
    finish_reason: FinishReason,
    usage: Usage,
    cost: Option<f64>,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
    unapplied: Vec<&'static str>,
    calls: Vec<ToolCall>,
    stop_filter: StopFilter,
    text_length: usize,
    reasoning_length: usize,
    request: InternalRequest,
}

impl AnthropicStreamState {
    fn new(request: InternalRequest) -> Self {
        let stop_filter = StopFilter::new(request.stop.clone().unwrap_or_default());
        let unapplied = unapplied_generation_knobs(&request);
        let model = request.model.clone();
        Self {
            id: new_message_id(),
            model,
            index: 0,
            open_index: None,
            open_kind: None,
            reasoning_enabled: false,
            reasoning_note: None,
            reasoning_effort: None,
            finish_reason: FinishReason::Stop,
            usage: EMPTY_USAGE,
            cost: None,
            fallback_from: None,
            fallback_attempts: None,
            unapplied,
            calls: Vec::new(),
            stop_filter,
            text_length: 0,
            reasoning_length: 0,
            request,
        }
    }

    fn send(writer: &SseWriter, payload: &Value, event: &str) {
        writer.frame_json(payload, Some(event));
    }

    fn close_open(&mut self, writer: &SseWriter) {
        let Some(kind) = self.open_kind.take() else {
            return;
        };
        let index = self.open_index.take().unwrap_or(0);
        if kind == OpenBlock::Thinking {
            let payload = json!({
                "type": "content_block_delta",
                "index": index,
                "delta": {
                    "type": "signature_delta",
                    "signature": thinking_signature(&self.id),
                },
            });
            Self::send(writer, &payload, "content_block_delta");
        }
        let payload = json!({ "type": "content_block_stop", "index": index });
        Self::send(writer, &payload, "content_block_stop");
    }

    fn open_thinking(&mut self, writer: &SseWriter) {
        let index = self.index;
        self.index += 1;
        self.open_index = Some(index);
        self.open_kind = Some(OpenBlock::Thinking);
        let payload = json!({
            "type": "content_block_start",
            "index": index,
            "content_block": { "type": "thinking", "thinking": "", "signature": "" },
        });
        Self::send(writer, &payload, "content_block_start");
    }

    fn open_text(&mut self, writer: &SseWriter) {
        let index = self.index;
        self.index += 1;
        self.open_index = Some(index);
        self.open_kind = Some(OpenBlock::Text);
        let payload = json!({
            "type": "content_block_start",
            "index": index,
            "content_block": { "type": "text", "text": "" },
        });
        Self::send(writer, &payload, "content_block_start");
    }

    fn send_text(&mut self, writer: &SseWriter, text: &str) {
        if text.is_empty() {
            return;
        }
        if self.open_kind != Some(OpenBlock::Text) {
            self.close_open(writer);
            self.open_text(writer);
        }
        let index = self.open_index.unwrap_or(0);
        let payload = json!({
            "type": "content_block_delta",
            "index": index,
            "delta": { "type": "text_delta", "text": text },
        });
        Self::send(writer, &payload, "content_block_delta");
    }

    fn send_reasoning(&mut self, writer: &SseWriter, text: &str) {
        if text.is_empty() {
            return;
        }
        self.reasoning_length += utf16_len(text);
        if !self.reasoning_enabled {
            return;
        }
        if self.open_kind != Some(OpenBlock::Thinking) {
            self.close_open(writer);
            self.open_thinking(writer);
        }
        let index = self.open_index.unwrap_or(0);
        let payload = json!({
            "type": "content_block_delta",
            "index": index,
            "delta": { "type": "thinking_delta", "thinking": text },
        });
        Self::send(writer, &payload, "content_block_delta");
    }

    fn fail_stream(&mut self, writer: &SseWriter, error: &ApiError) {
        let tail = self.stop_filter.finish();
        self.send_text(writer, &tail);
        self.close_open(writer);
        let frame = anthropic_error_frame(error);
        Self::send(writer, &frame, "error");
    }

    fn message_start_frame(&self) -> Value {
        let mut message = Map::new();
        message.insert("id".to_string(), json!(self.id));
        message.insert("type".to_string(), json!("message"));
        message.insert("role".to_string(), json!("assistant"));
        message.insert("model".to_string(), json!(self.model));
        message.insert("content".to_string(), json!([]));
        message.insert("stop_reason".to_string(), Value::Null);
        message.insert("stop_sequence".to_string(), Value::Null);
        message.insert(
            "usage".to_string(),
            json!({
                "input_tokens": 0,
                "output_tokens": 0,
                "cache_creation_input_tokens": 0,
                "cache_read_input_tokens": 0,
            }),
        );
        if !self.unapplied.is_empty() {
            message.insert(
                "x_opencode".to_string(),
                json!({ "unapplied": self.unapplied }),
            );
        }
        json!({ "type": "message_start", "message": Value::Object(message) })
    }

    fn message_delta_frame(&self) -> Value {
        let matched = self.stop_filter.matched_sequence();
        let stop_reason = stop_reason_for(
            matched,
            self.finish_reason,
            &self.calls,
            !self.request.tools.is_empty(),
        );
        let delta = json!({
            "stop_reason": stop_reason,
            "stop_sequence": matched,
        });
        let usage = json!({
            "output_tokens": self.usage.output_tokens + self.usage.reasoning_tokens,
            "input_tokens": self.usage.input_tokens,
            "cache_read_input_tokens": self.usage.cache_read_tokens,
            "cache_creation_input_tokens": self.usage.cache_write_tokens,
        });
        let mut extension = Map::new();
        if self.finish_reason == FinishReason::Cancelled {
            extension.insert("interrupted".to_string(), json!(true));
        }
        if let Some(fallback_from) = &self.fallback_from {
            extension.insert("fallback_from".to_string(), json!(fallback_from));
        }
        if let Some(fallback_attempts) = self.fallback_attempts {
            extension.insert("fallback_attempts".to_string(), json!(fallback_attempts));
        }
        extension.insert(
            "reasoning".to_string(),
            reasoning_extension(
                reasoning_requested(&self.request),
                self.reasoning_enabled,
                self.reasoning_effort.as_deref(),
                self.reasoning_note.as_deref(),
            ),
        );
        if let Some(stop) = self.request.stop.as_ref().filter(|stop| !stop.is_empty()) {
            extension.insert("stop".to_string(), json!(stop));
        }
        if !self.unapplied.is_empty() {
            extension.insert("unapplied".to_string(), json!(self.unapplied));
        }
        if let Some(cost) = completion_cost(self.cost) {
            extension.insert("cost".to_string(), json!(cost));
        }
        json!({
            "type": "message_delta",
            "delta": delta,
            "usage": usage,
            "x_opencode": Value::Object(extension),
        })
    }
}

async fn run_anthropic_stream(
    mut state: AnthropicStreamState,
    writer: SseWriter,
    prefix: Vec<CompletionEvent>,
    mut stream: EventStream,
) {
    let mut prefix_iter = prefix.into_iter();
    loop {
        let event = match prefix_iter.next() {
            Some(event) => event,
            None => match stream.next().await {
                Some(event) => event,
                None => break,
            },
        };
        match event {
            CompletionEvent::Start {
                model,
                variant,
                reasoning_enabled,
                note,
                fallback_from,
                fallback_attempts,
                ..
            } => {
                if !model.is_empty() {
                    state.model = model;
                }
                state.reasoning_enabled = reasoning_enabled;
                if let Some(note) = note.filter(|note| !note.is_empty()) {
                    state.reasoning_note = Some(note);
                }
                if let Some(variant) = variant.filter(|variant| !variant.is_empty()) {
                    state.reasoning_effort = Some(variant);
                }
                state.fallback_from = fallback_from;
                state.fallback_attempts = fallback_attempts;
                let frame = state.message_start_frame();
                AnthropicStreamState::send(&writer, &frame, "message_start");
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                state.send_reasoning(&writer, &text);
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                if utf16_len(&text) > state.reasoning_length {
                    let delta = utf16_suffix(&text, state.reasoning_length);
                    state.send_reasoning(&writer, &delta);
                }
            }
            CompletionEvent::TextDelta { text, .. } => {
                state.text_length += utf16_len(&text);
                let released = state.stop_filter.push(&text);
                state.send_text(&writer, &released);
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > state.text_length {
                    let delta = utf16_suffix(&text, state.text_length);
                    state.text_length = utf16_len(&text);
                    let released = state.stop_filter.push(&delta);
                    state.send_text(&writer, &released);
                }
            }
            CompletionEvent::ToolCalls { calls } => {
                state.calls.extend(calls);
            }
            CompletionEvent::Usage { usage } => {
                state.usage = usage;
            }
            CompletionEvent::End {
                finish_reason,
                usage,
                cost,
                ..
            } => {
                state.finish_reason = finish_reason;
                state.usage = usage;
                if let Some(cost) = completion_cost(cost) {
                    state.cost = Some(cost);
                }
            }
            CompletionEvent::Error { error, .. } => {
                state.fail_stream(&writer, &error);
                writer.close();
                return;
            }
            CompletionEvent::NativeTool { .. } => {}
        }
        writer.drain().await;
    }

    if state.finish_reason == FinishReason::Error {
        state.fail_stream(&writer, &turn_failure_error());
        writer.close();
        return;
    }

    let tail = state.stop_filter.finish();
    state.send_text(&writer, &tail);
    state.close_open(&writer);

    for call in state.calls.clone() {
        let block_index = state.index;
        state.index += 1;
        let start = json!({
            "type": "content_block_start",
            "index": block_index,
            "content_block": { "type": "tool_use", "id": call.id, "name": call.name, "input": {} },
        });
        AnthropicStreamState::send(&writer, &start, "content_block_start");
        let partial =
            crate::adapter::common::tools::stringify_js(&parse_tool_input(&call.arguments));
        let delta = json!({
            "type": "content_block_delta",
            "index": block_index,
            "delta": { "type": "input_json_delta", "partial_json": partial },
        });
        AnthropicStreamState::send(&writer, &delta, "content_block_delta");
        let stop = json!({ "type": "content_block_stop", "index": block_index });
        AnthropicStreamState::send(&writer, &stop, "content_block_stop");
    }

    let message_delta = state.message_delta_frame();
    AnthropicStreamState::send(&writer, &message_delta, "message_delta");
    let message_stop = json!({ "type": "message_stop" });
    AnthropicStreamState::send(&writer, &message_stop, "message_stop");
    writer.close();
}

async fn stream_anthropic_message(
    ctx: Arc<AppContext>,
    internal: InternalRequest,
    meta: RequestMeta,
    caller_signal: Option<CancelToken>,
    disconnect: Option<DisconnectSignal>,
) -> Result<Response, ApiError> {
    let (writer, transport, body) = create_sse(&ctx);
    let guard = ActiveStreamGuard::acquire(&ctx.metrics, ANTHROPIC_MESSAGES_SURFACE);
    let run_signal = combine_stream_signal(caller_signal.as_ref(), &writer);
    let completion_options = CompletionOptions {
        signal: Some(run_signal),
        request_id: Some(meta.request_id.clone()),
        key_fingerprint: Some(meta.key_fingerprint.clone()),
        ..Default::default()
    };
    let mut stream = ctx.completion.run(internal.clone(), completion_options);

    // Mirror the oracle's lazy writer: the head is committed only when the
    // first frame would have been sent. `start`, visible reasoning/text, a
    // flushed stop tail and the terminal frames open it; usage, tool calls,
    // native tools and withheld text do not. A pre-head error event still
    // answers with a real HTTP status.
    let mut prefix: Vec<CompletionEvent> = Vec::new();
    let mut pre_filter = StopFilter::new(internal.stop.clone().unwrap_or_default());
    let mut pre_text_length = 0usize;
    let mut pre_reasoning_length = 0usize;
    let mut pre_reasoning_enabled = false;
    loop {
        let Some(event) = stream.next().await else {
            break;
        };
        let mut trigger = false;
        match &event {
            CompletionEvent::Start {
                reasoning_enabled, ..
            } => {
                pre_reasoning_enabled = *reasoning_enabled;
                trigger = true;
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                if !text.is_empty() {
                    pre_reasoning_length += utf16_len(text);
                    if pre_reasoning_enabled {
                        trigger = true;
                    }
                }
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                let length = utf16_len(text);
                if length > pre_reasoning_length {
                    pre_reasoning_length = length;
                    if pre_reasoning_enabled {
                        trigger = true;
                    }
                }
            }
            CompletionEvent::TextDelta { text, .. } => {
                let released = pre_filter.push(text);
                pre_text_length += utf16_len(text);
                trigger = !released.is_empty();
            }
            CompletionEvent::TextEnd { text, .. } => {
                let length = utf16_len(text);
                if length > pre_text_length {
                    let delta = utf16_suffix(text, pre_text_length);
                    pre_text_length = length;
                    let released = pre_filter.push(&delta);
                    trigger = !released.is_empty();
                }
            }
            CompletionEvent::ToolCalls { .. }
            | CompletionEvent::NativeTool { .. }
            | CompletionEvent::Usage { .. }
            | CompletionEvent::End { .. } => {}
            CompletionEvent::Error { error, .. } => {
                let error = error.clone();
                drop(stream);
                return Err(error);
            }
        }
        prefix.push(event);
        if trigger {
            break;
        }
    }

    let response = commit_sse(&writer, &transport, body);
    let state = AnthropicStreamState::new(internal);
    tokio::spawn(async move {
        let _guard = guard;
        // Keep the lifecycle listener subscribed until the stream task ends.
        let _disconnect = disconnect;
        run_anthropic_stream(state, writer, prefix, stream).await;
    });
    Ok(response)
}

// ------------------------------------------------------------ route handler ---

async fn handle_messages(
    ctx: Arc<AppContext>,
    request: Request,
    meta: RequestMeta,
) -> Result<Response, ApiError> {
    let disconnect = meta
        .disconnect
        .as_ref()
        .map(|events| create_disconnect_signal(events.clone()));
    let caller_signal = disconnect.as_ref().map(|signal| signal.signal());
    let raw = read_json_body(request, ctx.config.body_limit_bytes).await?;
    let body = parse_anthropic_messages_body(raw)?;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let resolved = ctx.models.resolve(&model).await?;

    let mut options = ToInternalOptions::new(&ctx, resolved.canonical.clone());
    options.signal = caller_signal.clone();
    options.variant = resolved.variant.clone();
    options.conversation_key = meta.header("x-conversation-id");
    options.agent = meta.header("x-opencode-agent");
    let internal = to_internal_request(&body, &options).await?;

    if internal.stream {
        return stream_anthropic_message(ctx, internal, meta, caller_signal, disconnect).await;
    }

    let completion_options = CompletionOptions {
        signal: caller_signal,
        request_id: Some(meta.request_id.clone()),
        key_fingerprint: Some(meta.key_fingerprint.clone()),
        ..Default::default()
    };
    let collected = ctx
        .completion
        .collect(internal.clone(), completion_options)
        .await?;
    let (text, matched) =
        truncate_at_stop_sequence(&collected.text, internal.stop.as_deref().unwrap_or(&[]));
    let mut collected = collected;
    collected.text = text;
    let payload = render_anthropic_message(&collected, &internal, matched.as_deref())?;
    Ok(json_response(200, &payload))
}

async fn messages_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_messages(ctx.clone(), request, meta.clone()).await {
        Ok(response) => response,
        Err(error) => {
            log_error(&ctx, &meta, "/v1/messages", &error);
            anthropic_error_response(&error)
        }
    }
}

/// Register the Messages route on the shared router.
pub fn register_anthropic_message_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/messages", post(messages_handler))
}
