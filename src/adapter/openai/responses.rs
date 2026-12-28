//! OpenAI Responses API surface: `POST /v1/responses`.
//!
//! Port of `src/adapter/openai/responses.ts`: heterogeneous `input` items,
//! `instructions`, typed SSE event sequence, buffered `response` objects and
//! the shared input-token estimate helpers.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

use crate::adapter::common::media::{
    assert_image_detail_auto, is_data_uri, media_marker, media_source_from_url,
    record_attachment_omission, resolve_message_media, MessageMediaDraft, MessageMediaOptions,
};
use crate::adapter::common::reasoning::reasoning_from_effort;
use crate::adapter::common::request::strip_null_fields;
use crate::adapter::common::tools::normalise_arguments;
use crate::adapter::common::usage::{estimate_tokens, openai_token_totals};
use crate::adapter::openai::shared::{
    assert_honoured_parameters, assert_media_role, audio_mime, commit_sse, completion_cost,
    create_sse, error_response_with_log, has_renderable_content, invalid_request, json_response,
    reject_unsupported, retain_declared, unapplied_parameters, unix_seconds, utf16_len,
    utf16_suffix, RequestMeta,
};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::http::disconnect::{create_disconnect_signal, DisconnectSignal};
use crate::http::sse::{combine_stream_signal, ActiveStreamGuard, SseWriter};
use crate::media::resolve::{
    create_media_budget, MediaBudget, MediaBudgetLimits, MediaSource, OmitCallback,
};
use crate::types::{
    CompletionEvent, FinishReason, InternalMessage, InternalRequest, MessageRole,
    NativeToolActivity, ReasoningRequest, ResponseFormat, ResponseFormatType, Surface, ToolCall,
    ToolChoice, ToolDefinition, Usage, EMPTY_USAGE,
};
use crate::upstream::completion::{estimate_prompt_tokens, CompletionOptions, EventStream};

const SURFACE: &str = "openai.responses";
const FAILED_TURN_CODE: &str = "upstream_error";
const FAILED_TURN_MESSAGE: &str = "The upstream completion ended with an error.";

// --------------------------------------------------------------- validation ---

fn actual_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn top_type(param: &str, expected: &str, value: &Value) -> ApiError {
    invalid_request(
        format!(
            "Invalid input: expected {expected}, received {}",
            actual_type(value)
        ),
        Some(param),
    )
}

fn top_missing(param: &str, expected: &str) -> ApiError {
    invalid_request(
        format!("Invalid input: expected {expected}, received undefined"),
        Some(param),
    )
}

fn top_min_str(param: &str) -> ApiError {
    invalid_request(
        "Too small: expected string to have >=1 characters",
        Some(param),
    )
}

fn top_min_array(param: &str) -> ApiError {
    invalid_request("Too small: expected array to have >=1 items", Some(param))
}

fn top_enum(param: &str, options: &str) -> ApiError {
    invalid_request(
        format!("Invalid option: expected one of {options}"),
        Some(param),
    )
}

fn top_literal(param: &str, literal: &str) -> ApiError {
    invalid_request(format!("Invalid input: expected {literal}"), Some(param))
}

fn item_type(param: &str, expected: &str, value: &Value) -> ApiError {
    invalid_request(
        format!(
            "Invalid input: expected {expected}, received {} (at {param})",
            actual_type(value)
        ),
        Some(param),
    )
}

fn item_missing(param: &str, expected: &str) -> ApiError {
    invalid_request(
        format!("Invalid input: expected {expected}, received undefined (at {param})"),
        Some(param),
    )
}

fn item_enum(param: &str, options: &str) -> ApiError {
    invalid_request(
        format!("Invalid option: expected one of {options} (at {param})"),
        Some(param),
    )
}

fn item_literal(param: &str, literal: &str) -> ApiError {
    invalid_request(
        format!("Invalid input: expected {literal} (at {param})"),
        Some(param),
    )
}

const RESPONSE_ROLE_OPTIONS: &str = "\"user\"|\"assistant\"|\"system\"|\"developer\"";
const RESPONSE_SUMMARY_OPTIONS: &str = "\"auto\"|\"concise\"|\"detailed\"";
const RESPONSE_TRUNCATION_OPTIONS: &str = "\"auto\"|\"disabled\"";
const RESPONSE_VERBOSITY_OPTIONS: &str = "\"low\"|\"medium\"|\"high\"";
const RESPONSE_TEXT_FORMAT_OPTIONS: &str = "\"text\"|\"json_object\"|\"json_schema\"";

fn opt_string(
    object: &Map<String, Value>,
    key: &str,
    param: &str,
) -> Result<Option<String>, ApiError> {
    match object.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(value) => Err(top_type(param, "string", value)),
    }
}

fn opt_bool(object: &Map<String, Value>, key: &str, param: &str) -> Result<Option<bool>, ApiError> {
    match object.get(key) {
        None => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(value) => Err(top_type(param, "boolean", value)),
    }
}

fn opt_number(
    object: &Map<String, Value>,
    key: &str,
    param: &str,
) -> Result<Option<f64>, ApiError> {
    match object.get(key) {
        None => Ok(None),
        Some(Value::Number(number)) => Ok(number.as_f64()),
        Some(value) => Err(top_type(param, "number", value)),
    }
}

fn is_media_part_type(kind: &str) -> bool {
    matches!(
        kind,
        "input_image" | "input_file" | "input_audio" | "video_url"
    )
}

fn valid_media_url(value: &Value) -> bool {
    match value {
        Value::String(_) => true,
        Value::Object(object) => object.get("url").is_some_and(Value::is_string),
        _ => false,
    }
}

fn valid_content_part(part: &Value) -> bool {
    let Some(object) = part.as_object() else {
        return false;
    };
    let Some(kind) = object.get("type").and_then(Value::as_str) else {
        return false;
    };
    match kind {
        "input_text" | "output_text" | "summary_text" => {
            object.get("text").is_some_and(Value::is_string)
        }
        "refusal" => object.get("refusal").is_some_and(Value::is_string),
        "input_image" => {
            if let Some(image) = object.get("image_url") {
                if !valid_media_url(image) {
                    return false;
                }
            }
            ["file_id", "detail"]
                .iter()
                .all(|field| match object.get(*field) {
                    None => true,
                    Some(Value::String(_)) => true,
                    Some(_) => false,
                })
        }
        "input_file" => ["filename", "file_data", "file_url", "file_id"]
            .iter()
            .all(|field| match object.get(*field) {
                None => true,
                Some(Value::String(_)) => true,
                Some(_) => false,
            }),
        "input_audio" => {
            let Some(audio) = object.get("input_audio").and_then(Value::as_object) else {
                return false;
            };
            audio.get("data").is_some_and(Value::is_string)
                && audio.get("format").is_some_and(Value::is_string)
        }
        "video_url" => object.get("video_url").is_some_and(valid_media_url),
        _ => false,
    }
}

fn valid_content_parts(content: &Value) -> bool {
    content
        .as_array()
        .is_some_and(|items| items.iter().all(valid_content_part))
}

fn validate_message_item(object: &Map<String, Value>, index: usize) -> Result<(), ApiError> {
    let base = format!("input.{index}");
    if let Some(kind) = object.get("type") {
        if kind.as_str() != Some("message") {
            return Err(item_literal(&format!("{base}.type"), "\"message\""));
        }
    }
    match object.get("role").and_then(Value::as_str) {
        Some("user" | "assistant" | "system" | "developer") => {}
        _ => return Err(item_enum(&format!("{base}.role"), RESPONSE_ROLE_OPTIONS)),
    }
    match object.get("content") {
        None => Err(item_missing(&format!("{base}.content"), "string")),
        Some(Value::String(_)) => Ok(()),
        Some(content @ Value::Array(_)) => {
            if valid_content_parts(content) {
                Ok(())
            } else {
                Err(item_type(&format!("{base}.content"), "string", content))
            }
        }
        Some(other) => Err(item_type(&format!("{base}.content"), "string", other)),
    }
}

fn validate_reasoning_parts(value: &Value, param: &str) -> Result<(), ApiError> {
    let items = match value {
        Value::Array(items) => items,
        other => return Err(item_type(param, "array", other)),
    };
    for (index, part) in items.iter().enumerate() {
        let path = format!("{param}.{index}");
        let object = match part {
            Value::Object(object) => object,
            other => return Err(item_type(&path, "object", other)),
        };
        match object.get("type") {
            Some(Value::String(_)) => {}
            Some(other) => return Err(item_type(&format!("{path}.type"), "string", other)),
            None => return Err(item_missing(&format!("{path}.type"), "string")),
        }
        if let Some(text) = object.get("text") {
            if !text.is_string() {
                return Err(item_type(&format!("{path}.text"), "string", text));
            }
        }
    }
    Ok(())
}

fn validate_input_item(index: usize, raw: &Value) -> Result<Value, ApiError> {
    let base = format!("input.{index}");
    let Some(object) = raw.as_object() else {
        return Err(item_type(&base, "object", raw));
    };
    let kind = object.get("type").and_then(Value::as_str);
    match kind {
        Some("function_call") => {
            match object.get("call_id") {
                Some(Value::String(_)) => {}
                Some(other) => return Err(item_type(&format!("{base}.call_id"), "string", other)),
                None => return Err(item_missing(&format!("{base}.call_id"), "string")),
            }
            match object.get("name") {
                Some(Value::String(_)) => {}
                Some(other) => return Err(item_type(&format!("{base}.name"), "string", other)),
                None => return Err(item_missing(&format!("{base}.name"), "string")),
            }
            if let Some(arguments) = object.get("arguments") {
                if !arguments.is_string() {
                    return Err(item_type(&format!("{base}.arguments"), "string", arguments));
                }
            }
        }
        Some("function_call_output") => {
            match object.get("call_id") {
                Some(Value::String(_)) => {}
                Some(other) => return Err(item_type(&format!("{base}.call_id"), "string", other)),
                None => return Err(item_missing(&format!("{base}.call_id"), "string")),
            }
            if let Some(output) = object.get("output") {
                match output {
                    Value::String(_) => {}
                    Value::Array(_) => {
                        if !valid_content_parts(output) {
                            return Err(item_type(&format!("{base}.output"), "string", output));
                        }
                    }
                    other => {
                        return Err(item_type(&format!("{base}.output"), "string", other));
                    }
                }
            }
        }
        Some("item_reference") => match object.get("id") {
            Some(Value::String(_)) => {}
            Some(other) => return Err(item_type(&format!("{base}.id"), "string", other)),
            None => return Err(item_missing(&format!("{base}.id"), "string")),
        },
        Some("reasoning") => {
            if let Some(id) = object.get("id") {
                if !id.is_string() {
                    return Err(item_type(&format!("{base}.id"), "string", id));
                }
            }
            if let Some(summary) = object.get("summary") {
                validate_reasoning_parts(summary, &format!("{base}.summary"))?;
            }
            if let Some(content) = object.get("content") {
                validate_reasoning_parts(content, &format!("{base}.content"))?;
            }
            if let Some(encrypted) = object.get("encrypted_content") {
                if !(encrypted.is_string() || encrypted.is_null()) {
                    return Err(item_type(
                        &format!("{base}.encrypted_content"),
                        "string",
                        encrypted,
                    ));
                }
            }
            if let Some(status) = object.get("status") {
                if !status.is_string() {
                    return Err(item_type(&format!("{base}.status"), "string", status));
                }
            }
        }
        Some("message") | None => validate_message_item(object, index)?,
        Some(other) => {
            return Err(invalid_request(
                format!("Unsupported input item type `{other}`. (at {base}.type)"),
                Some(&format!("{base}.type")),
            ));
        }
    }
    Ok(Value::Object(object.clone()))
}

fn validate_tool_choice(choice: &Value) -> Result<(), ApiError> {
    let valid = match choice {
        Value::String(value) => matches!(value.as_str(), "auto" | "none" | "required"),
        Value::Object(object) => {
            if object.get("type").and_then(Value::as_str) != Some("function") {
                false
            } else if let Some(name) = object.get("name").and_then(Value::as_str) {
                !name.is_empty()
            } else if let Some(function) = object.get("function").and_then(Value::as_object) {
                function
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| !name.is_empty())
            } else {
                false
            }
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(ApiError::bad_request(
            "`tool_choice` must be `auto`, `none`, `required`, or a named `function`.",
        )
        .with_code("unsupported_parameter")
        .with_param("tool_choice"))
    }
}

fn validate_responses_tools(tools: &Value) -> Result<(), ApiError> {
    let items = match tools {
        Value::Array(items) => items,
        other => return Err(top_type("tools", "array", other)),
    };
    for (index, tool) in items.iter().enumerate() {
        let path = format!("tools.{index}");
        let object = match tool {
            Value::Object(object) => object,
            other => return Err(top_type(&path, "object", other)),
        };
        match object.get("type") {
            Some(Value::String(kind)) if kind == "function" => {}
            _ => return Err(top_literal(&format!("{path}.type"), "\"function\"")),
        }
        match object.get("name") {
            Some(Value::String(name)) if name.is_empty() => {
                return Err(top_min_str(&format!("{path}.name")));
            }
            Some(Value::String(_)) => {}
            Some(other) => return Err(top_type(&format!("{path}.name"), "string", other)),
            None => return Err(top_missing(&format!("{path}.name"), "string")),
        }
        if let Some(description) = object.get("description") {
            if !description.is_string() {
                return Err(top_type(
                    &format!("{path}.description"),
                    "string",
                    description,
                ));
            }
        }
        if let Some(parameters) = object.get("parameters") {
            if !parameters.is_object() {
                return Err(top_type(
                    &format!("{path}.parameters"),
                    "record",
                    parameters,
                ));
            }
        }
        if let Some(strict) = object.get("strict") {
            if !strict.is_boolean() {
                return Err(top_type(&format!("{path}.strict"), "boolean", strict));
            }
        }
    }
    Ok(())
}

fn validate_text(text: &Value) -> Result<(), ApiError> {
    let object = match text {
        Value::Object(object) => object,
        other => return Err(top_type("text", "object", other)),
    };
    if let Some(format) = object.get("format") {
        let format = match format {
            Value::Object(format) => format,
            other => return Err(top_type("text.format", "object", other)),
        };
        match format.get("type") {
            Some(Value::String(kind))
                if matches!(kind.as_str(), "text" | "json_object" | "json_schema") => {}
            _ => return Err(top_enum("text.format.type", RESPONSE_TEXT_FORMAT_OPTIONS)),
        }
        if let Some(name) = format.get("name") {
            if !name.is_string() {
                return Err(top_type("text.format.name", "string", name));
            }
        }
        if let Some(schema) = format.get("schema") {
            if !schema.is_object() {
                return Err(top_type("text.format.schema", "record", schema));
            }
        }
        if let Some(strict) = format.get("strict") {
            if !strict.is_boolean() {
                return Err(top_type("text.format.strict", "boolean", strict));
            }
        }
    }
    if let Some(verbosity) = object.get("verbosity") {
        match verbosity.as_str() {
            Some("low" | "medium" | "high") => {}
            _ => return Err(top_enum("text.verbosity", RESPONSE_VERBOSITY_OPTIONS)),
        }
    }
    Ok(())
}

/// Validated Responses input: either the raw string or validated item objects.
#[derive(Debug, Clone)]
pub enum ResponsesInput {
    Text(String),
    Items(Vec<Value>),
}

/// One validated Responses request.
#[derive(Debug, Clone)]
pub struct ResponsesRequest {
    pub body: Map<String, Value>,
    pub input: ResponsesInput,
}

impl ResponsesRequest {
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.body.get(key)
    }
    pub fn string(&self, key: &str) -> Option<&str> {
        self.body.get(key).and_then(Value::as_str)
    }
    pub fn bool(&self, key: &str) -> Option<bool> {
        self.body.get(key).and_then(Value::as_bool)
    }
    pub fn number(&self, key: &str) -> Option<f64> {
        self.body.get(key).and_then(Value::as_f64)
    }
}

const NULL_MEANS_UNSET_FIELDS: &[&str] = &[
    "instructions",
    "stream",
    "max_output_tokens",
    "temperature",
    "top_p",
    "reasoning",
    "tools",
    "tool_choice",
    "text",
    "metadata",
    "user",
    "store",
    "truncation",
    "parallel_tool_calls",
    "include",
    "service_tier",
    "top_logprobs",
    "background",
    "prompt",
    "conversation",
    "logprobs",
    "presence_penalty",
    "frequency_penalty",
    "seed",
    "logit_bias",
    "modalities",
    "audio",
    "prediction",
    "web_search_options",
    "functions",
    "function_call",
    "max_tool_calls",
    "prompt_cache_key",
    "safety_identifier",
];

/// Parse and validate one Responses request body (shared with input_tokens).
pub fn parse_responses_request(raw: Value) -> Result<ResponsesRequest, ApiError> {
    let raw = if raw.is_null() { json!({}) } else { raw };
    let stripped = strip_null_fields(raw, NULL_MEANS_UNSET_FIELDS);
    let mut body = match stripped {
        Value::Object(object) => object,
        other => {
            return Err(invalid_request(
                format!(
                    "Invalid input: expected object, received {}",
                    actual_type(&other)
                ),
                None,
            ));
        }
    };
    retain_declared(
        &mut body,
        &[
            "model",
            "input",
            "instructions",
            "stream",
            "max_output_tokens",
            "temperature",
            "top_p",
            "reasoning",
            "tools",
            "tool_choice",
            "text",
            "metadata",
            "user",
            "previous_response_id",
            "store",
            "truncation",
            "parallel_tool_calls",
            "include",
            "service_tier",
            "top_logprobs",
            "background",
            "prompt",
            "conversation",
            "logprobs",
            "modalities",
            "audio",
            "prediction",
            "web_search_options",
            "functions",
            "function_call",
            "max_tool_calls",
            "prompt_cache_key",
            "safety_identifier",
            "presence_penalty",
            "frequency_penalty",
            "seed",
            "logit_bias",
        ],
    );
    match body.get("model") {
        Some(Value::String(model)) if model.is_empty() => return Err(top_min_str("model")),
        Some(Value::String(_)) => {}
        Some(other) => return Err(top_type("model", "string", other)),
        None => return Err(top_missing("model", "string")),
    }
    let input = match body.remove("input") {
        Some(Value::String(text)) => {
            if text.trim().is_empty() {
                return Err(invalid_request(
                    "`input` must contain non-whitespace text.",
                    Some("input"),
                ));
            }
            ResponsesInput::Text(text)
        }
        Some(Value::Array(items)) => {
            if items.is_empty() {
                return Err(top_min_array("input"));
            }
            let mut validated = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                validated.push(validate_input_item(index, item)?);
            }
            ResponsesInput::Items(validated)
        }
        Some(other) => return Err(top_type("input", "string", &other)),
        None => return Err(top_missing("input", "string")),
    };

    opt_string(&body, "instructions", "instructions")?;
    opt_bool(&body, "stream", "stream")?;
    opt_number(&body, "max_output_tokens", "max_output_tokens")?;
    opt_number(&body, "temperature", "temperature")?;
    opt_number(&body, "top_p", "top_p")?;
    if let Some(reasoning) = body.get("reasoning") {
        let reasoning = match reasoning {
            Value::Object(reasoning) => reasoning,
            other => return Err(top_type("reasoning", "object", other)),
        };
        opt_string(reasoning, "effort", "reasoning.effort")?;
        if let Some(summary) = reasoning.get("summary") {
            match summary.as_str() {
                Some("auto" | "concise" | "detailed") => {}
                _ => return Err(top_enum("reasoning.summary", RESPONSE_SUMMARY_OPTIONS)),
            }
        }
    }
    if let Some(tools) = body.get("tools") {
        validate_responses_tools(tools)?;
    }
    if let Some(choice) = body.get("tool_choice") {
        validate_tool_choice(choice)?;
    }
    if let Some(text) = body.get("text") {
        validate_text(text)?;
    }
    if let Some(metadata) = body.get("metadata") {
        if !metadata.is_object() {
            return Err(top_type("metadata", "record", metadata));
        }
    }
    opt_string(&body, "user", "user")?;
    if let Some(previous) = body.get("previous_response_id") {
        if !(previous.is_string() || previous.is_null()) {
            return Err(top_type("previous_response_id", "string", previous));
        }
    }
    opt_bool(&body, "store", "store")?;
    if let Some(truncation) = body.get("truncation") {
        match truncation.as_str() {
            Some("auto" | "disabled") => {}
            _ => return Err(top_enum("truncation", RESPONSE_TRUNCATION_OPTIONS)),
        }
    }
    opt_bool(&body, "parallel_tool_calls", "parallel_tool_calls")?;
    if let Some(include) = body.get("include") {
        let items = match include {
            Value::Array(items) => items,
            other => return Err(top_type("include", "array", other)),
        };
        for (index, item) in items.iter().enumerate() {
            if !item.is_string() {
                return Err(top_type(&format!("include.{index}"), "string", item));
            }
        }
    }
    opt_string(&body, "service_tier", "service_tier")?;
    opt_number(&body, "top_logprobs", "top_logprobs")?;
    opt_bool(&body, "background", "background")?;
    if let Some(conversation) = body.get("conversation") {
        if !(conversation.is_string() || conversation.is_object()) {
            return Err(top_type("conversation", "string", conversation));
        }
    }
    opt_bool(&body, "logprobs", "logprobs")?;
    if let Some(modalities) = body.get("modalities") {
        let items = match modalities {
            Value::Array(items) => items,
            other => return Err(top_type("modalities", "array", other)),
        };
        for (index, item) in items.iter().enumerate() {
            if !item.is_string() {
                return Err(top_type(&format!("modalities.{index}"), "string", item));
            }
        }
    }
    if let Some(functions) = body.get("functions") {
        if !functions.is_array() {
            return Err(top_type("functions", "array", functions));
        }
    }
    if let Some(function_call) = body.get("function_call") {
        match function_call {
            Value::String(_) => {}
            Value::Object(object) => match object.get("name") {
                Some(Value::String(name)) if name.is_empty() => {
                    return Err(top_min_str("function_call.name"));
                }
                Some(Value::String(_)) => {}
                _ => return Err(top_type("function_call", "string", function_call)),
            },
            other => return Err(top_type("function_call", "string", other)),
        }
    }
    opt_number(&body, "max_tool_calls", "max_tool_calls")?;
    opt_string(&body, "prompt_cache_key", "prompt_cache_key")?;
    opt_string(&body, "safety_identifier", "safety_identifier")?;
    for key in ["presence_penalty", "frequency_penalty", "seed"] {
        opt_number(&body, key, key)?;
    }
    if let Some(logit_bias) = body.get("logit_bias") {
        let map = match logit_bias {
            Value::Object(map) => map,
            other => return Err(top_type("logit_bias", "record", other)),
        };
        for (key, value) in map {
            if !value.is_number() {
                return Err(top_type(&format!("logit_bias.{key}"), "number", value));
            }
        }
    }

    let request = ResponsesRequest { body, input };
    assert_supported_request(&request)?;
    assert_input_media_roles(&request.input)?;
    assert_renderable_input(&request.input)?;
    normalise_options(&request)?;
    Ok(request)
}

fn assert_supported_request(body: &ResponsesRequest) -> Result<(), ApiError> {
    assert_honoured_parameters(&Value::Object(body.body.clone()))?;
    if body
        .get("include")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty())
    {
        return Err(reject_unsupported(
            "include",
            "the gateway keeps no response state and cannot return encrypted reasoning content",
        ));
    }
    if body.get("max_tool_calls").is_some() {
        return Err(reject_unsupported(
            "max_tool_calls",
            "the tool loop is bounded by the upstream agent step budget, not by the caller",
        ));
    }
    if body.get("prompt_cache_key").is_some() {
        return Err(reject_unsupported(
            "prompt_cache_key",
            "the gateway keeps no prompt cache of its own",
        ));
    }
    if body.get("safety_identifier").is_some() {
        return Err(reject_unsupported(
            "safety_identifier",
            "the gateway runs no provider-side safety screening",
        ));
    }
    if body.get("prompt").is_some() {
        return Err(reject_unsupported(
            "prompt",
            "the gateway keeps no stored prompt templates; send the instructions inline",
        ));
    }
    if body.bool("background") == Some(true) {
        return Err(reject_unsupported(
            "background",
            "the gateway answers every request synchronously and keeps no response store",
        ));
    }
    Ok(())
}

/// Validate Responses stateful fields against the deployment mode.
pub fn validate_responses_state_fields(
    body: &ResponsesRequest,
    enabled: bool,
) -> Result<(), ApiError> {
    if enabled {
        return Ok(());
    }
    if let Some(previous) = body.get("previous_response_id") {
        if !previous.is_null() {
            return Err(ApiError::bad_request(
                "`previous_response_id` is not supported: the gateway keeps no response store; resend the full `input`.",
            )
            .with_code("unsupported_parameter")
            .with_param("previous_response_id"));
        }
    }
    if body.get("conversation").is_some() {
        return Err(reject_unsupported(
            "conversation",
            "the gateway keeps no conversation store; resend the full `input`",
        ));
    }
    Ok(())
}

fn content_has_media(content: &Value) -> bool {
    content.as_array().is_some_and(|parts| {
        parts.iter().any(|part| {
            part.get("type")
                .and_then(Value::as_str)
                .is_some_and(is_media_part_type)
        })
    })
}

fn content_to_text(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    match value {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| {
                let object = part.as_object()?;
                match object.get("type").and_then(Value::as_str)? {
                    "input_text" | "output_text" | "summary_text" => object
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    "refusal" => object
                        .get("refusal")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    _ => None,
                }
            })
            .filter(|entry| !entry.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn assert_input_media_roles(input: &ResponsesInput) -> Result<(), ApiError> {
    let ResponsesInput::Items(items) = input else {
        return Ok(());
    };
    for item in items {
        let Some(object) = item.as_object() else {
            continue;
        };
        let kind = object.get("type").and_then(Value::as_str);
        if matches!(
            kind,
            Some("function_call" | "function_call_output" | "item_reference" | "reasoning")
        ) {
            continue;
        }
        let Some(role) = object.get("role").and_then(Value::as_str) else {
            continue;
        };
        let Some(content) = object.get("content").and_then(Value::as_array) else {
            continue;
        };
        let media_count = content
            .iter()
            .filter(|part| {
                part.get("type")
                    .and_then(Value::as_str)
                    .is_some_and(is_media_part_type)
            })
            .count();
        let role = match role {
            "system" => MessageRole::System,
            "developer" => MessageRole::Developer,
            "assistant" => MessageRole::Assistant,
            "user" => MessageRole::User,
            "tool" => MessageRole::Tool,
            _ => MessageRole::User,
        };
        assert_media_role(role, media_count, "input")?;
    }
    Ok(())
}

fn input_item_renderable(item: &Value) -> bool {
    let Some(object) = item.as_object() else {
        return false;
    };
    match object.get("type").and_then(Value::as_str) {
        Some("function_call" | "function_call_output") => return true,
        Some("item_reference" | "reasoning") => return false,
        _ => {}
    }
    match object.get("content") {
        Some(Value::String(text)) => !text.trim().is_empty(),
        Some(content @ Value::Array(_)) => {
            !content_to_text(Some(content)).trim().is_empty() || content_has_media(content)
        }
        _ => false,
    }
}

fn assert_renderable_input(input: &ResponsesInput) -> Result<(), ApiError> {
    let ResponsesInput::Items(items) = input else {
        return Ok(());
    };
    if items.iter().any(input_item_renderable) {
        return Ok(());
    }
    Err(invalid_request(
        "At least one input item must carry text, media or a tool call.",
        Some("input"),
    ))
}

struct NormalisedOptions {
    tools: Vec<ToolDefinition>,
    choice: Option<ToolChoice>,
    reasoning: Option<ReasoningRequest>,
    response_format: Option<ResponseFormat>,
}

fn named_tool_choice(value: &Value) -> String {
    if let Some(object) = value.as_object() {
        if let Some(name) = object.get("name").and_then(Value::as_str) {
            return name.to_string();
        }
        if let Some(function) = object.get("function").and_then(Value::as_object) {
            if let Some(name) = function.get("name").and_then(Value::as_str) {
                return name.to_string();
            }
        }
    }
    String::new()
}

fn map_tool_choice(value: Option<&Value>) -> Option<ToolChoice> {
    let value = value?;
    match value {
        Value::String(value) => match value.as_str() {
            "auto" => Some(ToolChoice::Auto),
            "none" => Some(ToolChoice::None),
            "required" => Some(ToolChoice::Required),
            _ => None,
        },
        Value::Object(_) => Some(ToolChoice::Named(named_tool_choice(value))),
        _ => None,
    }
}

fn echo_tool_choice(value: Option<&Value>) -> String {
    match value {
        None => "auto".to_string(),
        Some(Value::String(value)) => value.clone(),
        Some(value) => format!("function:{}", named_tool_choice(value)),
    }
}

fn map_response_format(format: Option<&Value>) -> Result<Option<ResponseFormat>, ApiError> {
    let Some(format) = format else {
        return Ok(None);
    };
    let object = format.as_object().cloned().unwrap_or_default();
    match object.get("type").and_then(Value::as_str) {
        None | Some("text") => Ok(None),
        Some("json_object") => Ok(Some(ResponseFormat {
            r#type: ResponseFormatType::JsonObject,
            name: None,
            schema: None,
        })),
        Some("json_schema") => {
            if object.get("strict").and_then(Value::as_bool) == Some(true) {
                return Err(reject_unsupported(
                    "text.format.strict",
                    "the gateway cannot enforce a JSON schema",
                ));
            }
            Ok(Some(ResponseFormat {
                r#type: ResponseFormatType::JsonSchema,
                name: object
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                schema: object.get("schema").cloned(),
            }))
        }
        Some(_) => Ok(None),
    }
}

fn normalise_options(body: &ResponsesRequest) -> Result<NormalisedOptions, ApiError> {
    let tools = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|tool| {
                    let object = tool.as_object().cloned().unwrap_or_default();
                    if object.get("strict").and_then(Value::as_bool) == Some(true) {
                        return Err(reject_unsupported(
                            "tools.strict",
                            "the gateway cannot enforce a tool schema",
                        ));
                    }
                    Ok(ToolDefinition {
                        name: object
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        description: object
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        parameters: object
                            .get("parameters")
                            .cloned()
                            .unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                    })
                })
                .collect::<Result<Vec<_>, ApiError>>()
        })
        .transpose()?
        .unwrap_or_default();
    let reasoning = reasoning_from_effort(
        body.get("reasoning")
            .and_then(Value::as_object)
            .and_then(|reasoning| reasoning.get("effort"))
            .and_then(Value::as_str),
        "reasoning.effort",
    )?;
    let response_format = map_response_format(
        body.get("text")
            .and_then(Value::as_object)
            .and_then(|text| text.get("format")),
    )?;
    Ok(NormalisedOptions {
        tools,
        choice: map_tool_choice(body.get("tool_choice")),
        reasoning,
        response_format,
    })
}

// ------------------------------------------------------------- input planning ---

/// One slot of the planned input: a fixed message or a draft awaiting media.
pub enum PlanSlot {
    Fixed(InternalMessage),
    Draft(usize),
}

/// Pure mapping of one `input` array: messages plus media awaiting resolution.
pub struct InputPlan {
    pub slots: Vec<PlanSlot>,
    pub drafts: Vec<MessageMediaDraft>,
}

fn url_of(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(value)) => value.clone(),
        Some(Value::Object(object)) => object
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    }
}

fn mime_of_data_uri(value: Option<&str>) -> Option<String> {
    let value = value?;
    if !is_data_uri(value) {
        return None;
    }
    let header = match value.find(',') {
        Some(comma) => &value[5..comma],
        None => &value[5..],
    };
    let mime = header.split(';').next().unwrap_or("");
    if mime.contains('/') {
        Some(mime.to_string())
    } else {
        None
    }
}

fn media_placeholder(part: &Value) -> String {
    let object = part.as_object().cloned().unwrap_or_default();
    match object.get("type").and_then(Value::as_str) {
        Some("input_image") => {
            let url = url_of(object.get("image_url"));
            media_marker("image", mime_of_data_uri(Some(&url)).as_deref())
        }
        Some("input_file") => {
            let data = object.get("file_data").and_then(Value::as_str);
            media_marker("document", mime_of_data_uri(data).as_deref())
        }
        Some("input_audio") => {
            let format = object
                .get("input_audio")
                .and_then(Value::as_object)
                .and_then(|audio| audio.get("format"))
                .and_then(Value::as_str);
            media_marker("audio", Some(&audio_mime(format)))
        }
        Some("video_url") => {
            let url = url_of(object.get("video_url"));
            media_marker("video", mime_of_data_uri(Some(&url)).as_deref())
        }
        _ => String::new(),
    }
}

fn message_draft(role: &str, content: &Value) -> Result<MessageMediaDraft, ApiError> {
    let role_enum = match role {
        "assistant" => MessageRole::Assistant,
        "system" => MessageRole::System,
        "developer" => MessageRole::Developer,
        _ => MessageRole::User,
    };
    if let Value::String(text) = content {
        return Ok(MessageMediaDraft {
            message: InternalMessage {
                role: role_enum,
                text: text.clone(),
                ..Default::default()
            },
            sources: Vec::new(),
        });
    }
    let parts = content.as_array().cloned().unwrap_or_default();
    let mut texts: Vec<String> = Vec::new();
    let mut media: Vec<MediaSource> = Vec::new();
    for part in &parts {
        let object = part.as_object().cloned().unwrap_or_default();
        let kind = object.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "input_text" | "output_text" | "summary_text" => {
                if let Some(text) = object.get("text").and_then(Value::as_str) {
                    texts.push(text.to_string());
                }
            }
            "refusal" => {
                if let Some(refusal) = object.get("refusal").and_then(Value::as_str) {
                    texts.push(refusal.to_string());
                }
            }
            "input_image" => {
                let detail = object.get("detail").and_then(Value::as_str);
                assert_image_detail_auto(detail, "input_image.detail", "input")?;
                if object.get("file_id").is_some() && object.get("image_url").is_none() {
                    return Err(ApiError::bad_request(
                        "`file_id` references are not supported: send `image_url` as a data URI or an `http(s)` URL.",
                    )
                    .with_code("unsupported_file_reference")
                    .with_param("input"));
                }
                let url = url_of(object.get("image_url"));
                media.push(media_source_from_url(&url, MediaSource::default()));
            }
            "input_file" => {
                let file_data = object.get("file_data").and_then(Value::as_str);
                let file_url = object.get("file_url").and_then(Value::as_str);
                if object.get("file_id").is_some() && file_data.is_none() && file_url.is_none() {
                    return Err(ApiError::bad_request(
                        "`file_id` references are not supported: send `file_data` as base64/a data URI or a `file_url`.",
                    )
                    .with_code("unsupported_file_reference")
                    .with_param("input"));
                }
                if file_data.is_none() && file_url.is_none() {
                    return Err(invalid_request(
                        "`input_file` needs `file_data` (base64 or a data URI) or `file_url`.",
                        Some("input"),
                    ));
                }
                let mut source = MediaSource::default();
                if let Some(data) = file_data {
                    if is_data_uri(data) {
                        source.data_uri = Some(data.to_string());
                    } else {
                        source.base64 = Some(data.to_string());
                    }
                }
                if let Some(url) = file_url {
                    if is_data_uri(url) {
                        source.data_uri = Some(url.to_string());
                    } else {
                        source.url = Some(url.to_string());
                    }
                }
                if let Some(name) = object.get("filename").and_then(Value::as_str) {
                    source.name = Some(name.to_string());
                }
                media.push(source);
            }
            "input_audio" => {
                let audio = object.get("input_audio").and_then(Value::as_object);
                let data = audio
                    .and_then(|audio| audio.get("data"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let format = audio
                    .and_then(|audio| audio.get("format"))
                    .and_then(Value::as_str);
                let mut source = MediaSource {
                    mime: Some(audio_mime(format)),
                    ..Default::default()
                };
                if is_data_uri(data) {
                    source.data_uri = Some(data.to_string());
                } else {
                    source.base64 = Some(data.to_string());
                }
                media.push(source);
            }
            "video_url" => {
                let url = url_of(object.get("video_url"));
                media.push(media_source_from_url(&url, MediaSource::default()));
            }
            _ => {}
        }
    }
    assert_media_role(role_enum, media.len(), "messages")?;
    Ok(MessageMediaDraft {
        message: InternalMessage {
            role: role_enum,
            text: texts.join("\n"),
            ..Default::default()
        },
        sources: media,
    })
}

/// Map the `input` array onto internal messages without resolving media.
pub fn plan_responses_input(items: &[Value]) -> Result<InputPlan, ApiError> {
    let mut slots: Vec<PlanSlot> = Vec::new();
    let mut drafts: Vec<MessageMediaDraft> = Vec::new();
    for item in items {
        let Some(object) = item.as_object() else {
            continue;
        };
        let kind = object.get("type").and_then(Value::as_str);
        match kind {
            Some("function_call") => {
                let call = ToolCall {
                    id: object
                        .get("call_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    name: object
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    arguments: normalise_arguments(
                        object
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or("{}"),
                    ),
                };
                slots.push(PlanSlot::Fixed(InternalMessage {
                    role: MessageRole::Assistant,
                    text: String::new(),
                    tool_calls: Some(vec![call]),
                    ..Default::default()
                }));
            }
            Some("function_call_output") => {
                let call_id = object
                    .get("call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let output = object.get("output");
                let media: Vec<Value> = match output {
                    Some(Value::Array(parts)) => parts
                        .iter()
                        .filter(|part| {
                            part.get("type")
                                .and_then(Value::as_str)
                                .is_some_and(is_media_part_type)
                        })
                        .cloned()
                        .collect(),
                    _ => Vec::new(),
                };
                if !media.is_empty() {
                    let draft = message_draft("user", &Value::Array(media.clone()))?;
                    let draft_index = drafts.len();
                    drafts.push(draft);
                    let mut fragments: Vec<String> = Vec::new();
                    let text = content_to_text(output);
                    if !text.is_empty() {
                        fragments.push(text);
                    }
                    for part in &media {
                        let placeholder = media_placeholder(part);
                        if !placeholder.is_empty() {
                            fragments.push(placeholder);
                        }
                    }
                    slots.push(PlanSlot::Fixed(InternalMessage {
                        role: MessageRole::Tool,
                        text: fragments.join("\n"),
                        tool_call_id: Some(call_id),
                        ..Default::default()
                    }));
                    slots.push(PlanSlot::Draft(draft_index));
                } else {
                    slots.push(PlanSlot::Fixed(InternalMessage {
                        role: MessageRole::Tool,
                        text: content_to_text(output),
                        tool_call_id: Some(call_id),
                        ..Default::default()
                    }));
                }
            }
            Some("item_reference") | Some("reasoning") => {}
            _ => {
                let role = object.get("role").and_then(Value::as_str);
                let content = object.get("content");
                if let (Some(role), Some(content)) = (role, content) {
                    let draft = message_draft(role, content)?;
                    let draft_index = drafts.len();
                    drafts.push(draft);
                    slots.push(PlanSlot::Draft(draft_index));
                }
            }
        }
    }
    Ok(InputPlan { slots, drafts })
}

async fn resolve_input_plan(
    plan: InputPlan,
    ctx: &AppContext,
    budget: MediaBudget,
    signal: Option<crate::CancelToken>,
) -> Result<Vec<InternalMessage>, ApiError> {
    let InputPlan { slots, mut drafts } = plan;
    let metrics = ctx.metrics.clone();
    let on_omit: OmitCallback = Arc::new(move |omission| {
        record_attachment_omission(&metrics, omission);
        Ok(())
    });
    let options = MessageMediaOptions {
        signal,
        budget,
        field: "input".to_string(),
        on_omit: Some(on_omit),
        resolver: None,
    };
    let resolved = resolve_message_media(&mut drafts, &ctx.config, options).await?;
    let mut messages = Vec::with_capacity(slots.len());
    for slot in slots {
        match slot {
            PlanSlot::Fixed(message) => messages.push(message),
            PlanSlot::Draft(index) => {
                messages.push(resolved.get(index).cloned().unwrap_or_default())
            }
        }
    }
    Ok(messages)
}

// ------------------------------------------------------------------ routing ---

const VERBOSITY_LOW: &str =
    "Verbosity: answer concisely with the shortest correct response and omit optional detail.";
const VERBOSITY_MEDIUM: &str =
    "Verbosity: answer with balanced detail, including only the context needed to be useful.";
const VERBOSITY_HIGH: &str =
    "Verbosity: answer with thorough detail, explaining relevant context and edge cases.";

fn verbosity_instruction(verbosity: Option<&str>) -> Option<&'static str> {
    match verbosity {
        Some("low") => Some(VERBOSITY_LOW),
        Some("medium") => Some(VERBOSITY_MEDIUM),
        Some("high") => Some(VERBOSITY_HIGH),
        _ => None,
    }
}

fn echo_text_format(format: Option<&Map<String, Value>>) -> Value {
    let Some(format) = format else {
        return json!({ "type": "text" });
    };
    match format.get("type").and_then(Value::as_str) {
        Some("json_schema") => {
            let mut object = Map::new();
            object.insert("type".to_string(), json!("json_schema"));
            if let Some(name) = format.get("name") {
                object.insert("name".to_string(), name.clone());
            }
            if let Some(schema) = format.get("schema") {
                object.insert("schema".to_string(), schema.clone());
            }
            Value::Object(object)
        }
        Some(kind) => json!({ "type": kind }),
        None => json!({ "type": "text" }),
    }
}

fn echo_text(text: Option<&Map<String, Value>>) -> Value {
    let format = echo_text_format(
        text.and_then(|text| text.get("format"))
            .and_then(Value::as_object),
    );
    match text
        .and_then(|text| text.get("verbosity"))
        .and_then(Value::as_str)
    {
        Some(verbosity) => json!({ "format": format, "verbosity": verbosity }),
        None => json!({ "format": format }),
    }
}

fn tool_token_text(tool: &ToolDefinition) -> String {
    format!(
        "{}\n{}\n{}",
        tool.name,
        tool.description.as_deref().unwrap_or(""),
        serde_json::to_string(&tool.parameters).unwrap_or_else(|_| "{}".to_string())
    )
}

fn message_prompt_text(message: &InternalMessage) -> String {
    let mut fragments: Vec<String> = vec![message.text.clone()];
    if let Some(calls) = &message.tool_calls {
        for call in calls {
            fragments.push(format!("{}\n{}", call.name, call.arguments));
        }
    }
    if let Some(id) = &message.tool_call_id {
        fragments.push(id.clone());
    }
    fragments
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

fn prompt_token_estimate(
    messages: &[InternalMessage],
    system_text: &str,
    tools: &[ToolDefinition],
) -> u64 {
    fixed_prompt_token_estimate(system_text, tools)
        + messages.iter().map(message_token_cost).sum::<u64>()
}

fn message_token_cost(message: &InternalMessage) -> u64 {
    let text = message_prompt_text(message);
    if text.is_empty() {
        0
    } else {
        estimate_tokens(&text) + 4
    }
}

fn fixed_prompt_token_estimate(system_text: &str, tools: &[ToolDefinition]) -> u64 {
    let mut total = 0u64;
    if !system_text.is_empty() {
        total += estimate_tokens(system_text) + 4;
    }
    for tool in tools {
        total += estimate_tokens(&tool_token_text(tool)) + 4;
    }
    total
}

fn input_turn_groups(messages: &[InternalMessage]) -> Vec<Vec<InternalMessage>> {
    let mut groups: Vec<Vec<InternalMessage>> = Vec::new();
    let mut current: Option<usize> = None;
    for message in messages {
        if message.role == MessageRole::Assistant
            && message
                .tool_calls
                .as_ref()
                .is_some_and(|calls| !calls.is_empty())
        {
            groups.push(vec![message.clone()]);
            current = Some(groups.len() - 1);
            continue;
        }
        if message.role == MessageRole::Tool {
            if let Some(index) = current {
                if let Some(group) = groups.get_mut(index) {
                    group.push(message.clone());
                    continue;
                }
            }
        }
        current = None;
        groups.push(vec![message.clone()]);
    }
    groups
}

fn trim_oldest_input(
    messages: &[InternalMessage],
    system_text: &str,
    tools: &[ToolDefinition],
    limit: Option<(u64, u64)>,
) -> (Vec<InternalMessage>, usize) {
    let Some((context, output)) = limit else {
        return (messages.to_vec(), 0);
    };
    if context == 0 || messages.len() <= 1 {
        return (messages.to_vec(), 0);
    }
    let reserve = output.min(context / 2);
    let budget = context.saturating_sub(reserve).max(1);
    let groups = input_turn_groups(messages);
    let group_costs: Vec<u64> = groups
        .iter()
        .map(|group| group.iter().map(message_token_cost).sum())
        .collect();
    let mut dropped = 0usize;
    let mut total = prompt_token_estimate(messages, system_text, tools);
    let mut start = 0usize;
    while total > budget && groups.len() - start > 1 {
        total = total.saturating_sub(group_costs[start]);
        dropped += groups[start].len();
        start += 1;
    }
    (groups.into_iter().skip(start).flatten().collect(), dropped)
}

struct ResponseEcho {
    model: String,
    tools: Vec<Value>,
    tool_choice: String,
    temperature: Option<Value>,
    top_p: Option<Value>,
    max_output_tokens: Option<Value>,
    metadata: Value,
    parallel_tool_calls: bool,
    truncation: String,
    store: bool,
    text: Value,
    reasoning_effort: Option<String>,
    reasoning_summary: Option<String>,
    instructions: Option<String>,
    unapplied: Vec<&'static str>,
}

struct Prepared {
    request: InternalRequest,
    echo: ResponseEcho,
    reasoning_requested: bool,
    created_at: u64,
    request_id: String,
    key_fingerprint: String,
    dropped_input_items: usize,
    conversation_id: Option<String>,
    previous_response_id: Option<String>,
}

async fn prepare(
    body: &ResponsesRequest,
    resolved: &crate::upstream::models::ResolvedModel,
    meta: &RequestMeta,
    ctx: &AppContext,
    created_at: u64,
    signal: Option<crate::CancelToken>,
) -> Result<Prepared, ApiError> {
    let options = normalise_options(body)?;
    let mut input_messages: Vec<InternalMessage> = Vec::new();
    let mut has_renderable_input = false;
    match &body.input {
        ResponsesInput::Text(text) => {
            input_messages.push(InternalMessage {
                role: MessageRole::User,
                text: text.clone(),
                ..Default::default()
            });
            has_renderable_input = true;
        }
        ResponsesInput::Items(items) => {
            let budget = create_media_budget(MediaBudgetLimits::new(
                ctx.config.max_attachments,
                ctx.config.max_attachment_bytes,
            ));
            let plan = plan_responses_input(items)?;
            for message in resolve_input_plan(plan, ctx, budget, signal.clone()).await? {
                if has_renderable_content(&message) {
                    input_messages.push(message);
                    has_renderable_input = true;
                }
            }
        }
    }
    if !has_renderable_input {
        return Err(invalid_request(
            "At least one input item must carry text, media or a tool call.",
            Some("input"),
        ));
    }

    let (conversation_id, previous_response_id, prefix) = if ctx.config.responses_state_enabled {
        let owner = meta.key_fingerprint.as_str();
        let conversation_id = conversation_id_from_body(body)?;
        let previous_response_id = body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let prefix = if let Some(previous) = &previous_response_id {
            ctx.response_state.get(previous, owner).ok_or_else(|| {
                ApiError::not_found(format!("Previous response '{previous}' was not found."))
                    .with_code("previous_response_not_found")
                    .with_param("previous_response_id")
            })?
        } else if let Some(conversation_id) = &conversation_id {
            ctx.response_state
                .conversation(owner, conversation_id)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        (conversation_id, previous_response_id, prefix)
    } else {
        (None, None, Vec::new())
    };
    if !prefix.is_empty() {
        let mut combined = prefix;
        combined.extend(input_messages);
        input_messages = combined;
    }

    let instructions = body
        .string("instructions")
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string);
    let verbosity = body
        .get("text")
        .and_then(Value::as_object)
        .and_then(|text| text.get("verbosity"))
        .and_then(Value::as_str);
    let system_text = [
        instructions.clone(),
        verbosity_instruction(verbosity).map(str::to_string),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n\n");

    let truncation = if body.string("truncation") == Some("auto") {
        trim_oldest_input(
            &input_messages,
            &system_text,
            &options.tools,
            resolved
                .info
                .as_ref()
                .map(|info| (info.limit.context, info.limit.output)),
        )
    } else {
        (input_messages.clone(), 0)
    };
    let mut messages: Vec<InternalMessage> = Vec::new();
    if !system_text.is_empty() {
        messages.push(InternalMessage {
            role: MessageRole::System,
            text: system_text,
            ..Default::default()
        });
    }
    messages.extend(truncation.0);

    let mut internal = InternalRequest {
        surface: Surface::OpenAiResponses,
        model: resolved.canonical.clone(),
        messages,
        stream: body.bool("stream") == Some(true),
        tools: options.tools.clone(),
        ..Default::default()
    };
    if let Some(variant) = &resolved.variant {
        internal.variant = Some(variant.clone());
    }
    internal.tool_choice = options.choice;
    internal.reasoning = options.reasoning.clone();
    internal.response_format = options.response_format;
    if let Some(value) = body.number("temperature") {
        internal.temperature = Some(value);
    }
    if let Some(value) = body.number("top_p") {
        internal.top_p = Some(value);
    }
    if let Some(value) = body.number("max_output_tokens") {
        internal.max_tokens = Some(value as u64);
    }
    if let Some(value) = body.string("service_tier") {
        internal.service_tier = Some(value.to_string());
    }
    if let Some(value) = body.bool("parallel_tool_calls") {
        internal.parallel_tool_calls = Some(value);
    }
    if let Some(value) = meta.header("x-conversation-id") {
        internal.conversation_key = Some(value);
    }
    if let Some(value) = meta.header("x-opencode-agent") {
        internal.agent = Some(value);
    }
    if let Some(Value::Object(metadata)) = body.get("metadata") {
        internal.metadata = Some(Value::Object(metadata.clone()));
    }

    let echo = ResponseEcho {
        model: resolved.canonical.clone(),
        tools: options
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                })
            })
            .collect(),
        tool_choice: echo_tool_choice(body.get("tool_choice")),
        temperature: body.get("temperature").cloned(),
        top_p: body.get("top_p").cloned(),
        max_output_tokens: body.get("max_output_tokens").cloned(),
        metadata: body.get("metadata").cloned().unwrap_or_else(|| json!({})),
        parallel_tool_calls: body.bool("parallel_tool_calls") != Some(false),
        truncation: body.string("truncation").unwrap_or("disabled").to_string(),
        store: body.bool("store") == Some(true),
        text: echo_text(body.get("text").and_then(Value::as_object)),
        reasoning_effort: options
            .reasoning
            .as_ref()
            .and_then(|reasoning| reasoning.effort.clone()),
        reasoning_summary: body
            .get("reasoning")
            .and_then(Value::as_object)
            .and_then(|reasoning| reasoning.get("summary"))
            .and_then(Value::as_str)
            .map(str::to_string),
        instructions: body.string("instructions").map(str::to_string),
        unapplied: unapplied_parameters(&Value::Object(body.body.clone())),
    };
    let reasoning_requested = options
        .reasoning
        .as_ref()
        .is_some_and(|reasoning| reasoning.enabled);

    Ok(Prepared {
        request: internal,
        echo,
        reasoning_requested,
        created_at,
        request_id: meta.request_id.clone(),
        key_fingerprint: meta.key_fingerprint.clone(),
        dropped_input_items: truncation.1,
        conversation_id,
        previous_response_id,
    })
}

fn conversation_id_from_body(body: &ResponsesRequest) -> Result<Option<String>, ApiError> {
    match body.get("conversation") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if !value.is_empty() => Ok(Some(value.clone())),
        Some(Value::Object(object)) => object
            .get("id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(|value| Some(value.to_string()))
            .ok_or_else(|| {
                ApiError::bad_request("`conversation.id` must be a non-empty string.")
                    .with_code("invalid_request")
                    .with_param("conversation")
            }),
        Some(Value::String(_)) => Err(ApiError::bad_request(
            "`conversation` must be a non-empty string or an object with a non-empty id.",
        )
        .with_code("invalid_request")
        .with_param("conversation")),
        _ => Ok(None),
    }
}

fn store_response_state(
    ctx: &AppContext,
    prepared: &Prepared,
    response_id: &str,
    assistant_text: &str,
    calls: &[ToolCall],
) {
    if !ctx.config.responses_state_enabled {
        return;
    }
    let mut conversation: Vec<InternalMessage> = prepared
        .request
        .messages
        .iter()
        .filter(|message| message.role != MessageRole::System)
        .cloned()
        .collect();
    if !assistant_text.is_empty() || !calls.is_empty() {
        conversation.push(InternalMessage {
            role: MessageRole::Assistant,
            text: assistant_text.to_string(),
            tool_calls: (!calls.is_empty()).then(|| calls.to_vec()),
            ..Default::default()
        });
    }
    ctx.response_state.put(
        response_id,
        &prepared.key_fingerprint,
        prepared.conversation_id.as_deref(),
        conversation,
    );
}

// ------------------------------------------------------------- token counting ---

/// Estimate the prompt size of a validated Responses request.
pub fn estimate_responses_input_tokens(body: &ResponsesRequest) -> Result<u64, ApiError> {
    let options = normalise_options(body)?;
    let instructions = body
        .string("instructions")
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string);
    let verbosity = body
        .get("text")
        .and_then(Value::as_object)
        .and_then(|text| text.get("verbosity"))
        .and_then(Value::as_str);
    let system_text = [
        instructions,
        verbosity_instruction(verbosity).map(str::to_string),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n\n");
    let mut messages: Vec<InternalMessage> = Vec::new();
    if !system_text.is_empty() {
        messages.push(InternalMessage {
            role: MessageRole::System,
            text: system_text,
            ..Default::default()
        });
    }
    match &body.input {
        ResponsesInput::Text(text) => messages.push(InternalMessage {
            role: MessageRole::User,
            text: text.clone(),
            ..Default::default()
        }),
        ResponsesInput::Items(items) => {
            let plan = plan_responses_input(items)?;
            let InputPlan { slots, drafts } = plan;
            let resolved = slots
                .into_iter()
                .map(|slot| match slot {
                    PlanSlot::Fixed(message) => message,
                    PlanSlot::Draft(index) => drafts
                        .get(index)
                        .map(|draft| draft.message.clone())
                        .unwrap_or_default(),
                })
                .collect::<Vec<_>>();
            messages.extend(resolved);
        }
    }
    let request = InternalRequest {
        surface: Surface::OpenAiResponses,
        model: body.string("model").unwrap_or("").to_string(),
        messages,
        stream: false,
        tools: options.tools,
        tool_choice: options.choice,
        reasoning: options.reasoning,
        response_format: options.response_format,
        parallel_tool_calls: body.bool("parallel_tool_calls"),
        ..Default::default()
    };
    estimate_prompt_tokens(&request)
}

/// Documented heuristic constants for the multimodal input-token estimate.
pub const RESPONSES_MEDIA_HEURISTIC: MediaHeuristic = MediaHeuristic {
    image_base_tokens: 85,
    bytes_per_token: 750,
    document_text_bytes_per_token: 4,
    max_image_tokens: 8_192,
    max_document_tokens: 131_072,
    max_audio_tokens: 32_768,
    max_video_tokens: 65_536,
    remote_image_tokens: 1_024,
    remote_file_tokens: 4_096,
    remote_audio_tokens: 4_096,
    remote_video_tokens: 16_384,
};

pub struct MediaHeuristic {
    pub image_base_tokens: u64,
    pub bytes_per_token: u64,
    pub document_text_bytes_per_token: u64,
    pub max_image_tokens: u64,
    pub max_document_tokens: u64,
    pub max_audio_tokens: u64,
    pub max_video_tokens: u64,
    pub remote_image_tokens: u64,
    pub remote_file_tokens: u64,
    pub remote_audio_tokens: u64,
    pub remote_video_tokens: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResponsesMediaBreakdown {
    pub image: u64,
    pub document: u64,
    pub audio: u64,
    pub video: u64,
    pub total: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResponsesMediaTokenEstimate {
    pub items: usize,
    pub tokens: u64,
    pub breakdown: ResponsesMediaBreakdown,
}

fn collect_responses_media_parts(input: &ResponsesInput) -> Vec<Value> {
    let mut parts: Vec<Value> = Vec::new();
    let ResponsesInput::Items(items) = input else {
        return parts;
    };
    for item in items {
        let Some(object) = item.as_object() else {
            continue;
        };
        match object.get("type").and_then(Value::as_str) {
            Some("function_call_output") => {
                if let Some(Value::Array(output)) = object.get("output") {
                    for part in output {
                        if part
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(is_media_part_type)
                        {
                            parts.push(part.clone());
                        }
                    }
                }
                continue;
            }
            Some("function_call" | "item_reference" | "reasoning") => continue,
            _ => {}
        }
        let Some(content) = object.get("content").and_then(Value::as_array) else {
            continue;
        };
        for part in content {
            if part
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(is_media_part_type)
            {
                parts.push(part.clone());
            }
        }
    }
    parts
}

fn base64_decoded_bytes(payload: &str) -> u64 {
    let cleaned: String = payload
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    let without_padding = cleaned.trim_end_matches('=');
    let length = without_padding.encode_utf16().count() as u64;
    (length * 3) / 4
}

struct ParsedDataUri<'a> {
    payload: &'a str,
    base64: bool,
    mime: Option<String>,
}

fn parse_data_uri(value: &str) -> Option<ParsedDataUri<'_>> {
    if !is_data_uri(value) {
        return None;
    }
    let comma = value.find(',')?;
    let meta = &value[5..comma];
    let payload = &value[comma + 1..];
    let declared = meta.split(';').next().unwrap_or("").trim().to_lowercase();
    let lower_meta = meta.to_lowercase();
    let base64 = lower_meta.contains(";base64;") || lower_meta.ends_with(";base64");
    let mime = if declared.contains('/') {
        Some(declared)
    } else {
        None
    };
    Some(ParsedDataUri {
        payload,
        base64,
        mime,
    })
}

fn inline_bytes(value: Option<&str>, mode: &str) -> Option<u64> {
    let value = value.filter(|value| !value.is_empty())?;
    if is_data_uri(value) {
        let parsed = parse_data_uri(value)?;
        if parsed.base64 {
            Some(base64_decoded_bytes(parsed.payload))
        } else {
            Some(parsed.payload.encode_utf16().count() as u64)
        }
    } else if mode == "data" {
        Some(base64_decoded_bytes(value))
    } else {
        None
    }
}

fn data_uri_mime(value: Option<&str>) -> Option<String> {
    let value = value?;
    if !is_data_uri(value) {
        return None;
    }
    parse_data_uri(value).and_then(|parsed| parsed.mime)
}

fn is_text_like_document(mime: Option<&str>, filename: Option<&str>) -> bool {
    if let Some(mime) = mime {
        let lower = mime.to_lowercase();
        if lower.starts_with("text/") {
            return true;
        }
        for prefix in [
            "application/json",
            "application/xml",
            "application/javascript",
            "application/ecmascript",
            "application/x-javascript",
            "application/x-ndjson",
            "application/ndjson",
            "application/ld+json",
            "application/yaml",
            "application/x-yaml",
            "application/csv",
            "application/markdown",
            "application/x-markdown",
        ] {
            if lower.starts_with(prefix) {
                return true;
            }
        }
    }
    if let Some(filename) = filename {
        let lower = filename.to_lowercase();
        let extensions = [
            ".txt",
            ".text",
            ".md",
            ".markdown",
            ".csv",
            ".tsv",
            ".json",
            ".jsonl",
            ".ndjson",
            ".xml",
            ".html",
            ".htm",
            ".xhtml",
            ".yaml",
            ".yml",
            ".toml",
            ".ini",
            ".cfg",
            ".conf",
            ".log",
            ".sql",
            ".js",
            ".mjs",
            ".cjs",
            ".ts",
            ".tsx",
            ".jsx",
            ".py",
            ".rb",
            ".go",
            ".rs",
            ".java",
            ".kt",
            ".kts",
            ".c",
            ".h",
            ".cc",
            ".cpp",
            ".hpp",
            ".cs",
            ".php",
            ".sh",
            ".bash",
            ".zsh",
            ".css",
            ".scss",
            ".sass",
            ".less",
            ".vue",
            ".svelte",
            ".graphql",
            ".gql",
        ];
        return extensions
            .iter()
            .any(|extension| lower.ends_with(extension));
    }
    false
}

fn image_tokens(bytes: Option<u64>) -> u64 {
    let Some(bytes) = bytes else {
        return RESPONSES_MEDIA_HEURISTIC.remote_image_tokens;
    };
    let estimate = RESPONSES_MEDIA_HEURISTIC.image_base_tokens
        + bytes.div_ceil(RESPONSES_MEDIA_HEURISTIC.bytes_per_token);
    estimate.clamp(1, RESPONSES_MEDIA_HEURISTIC.max_image_tokens)
}

fn byte_media_tokens(bytes: Option<u64>, max: u64, remote: u64) -> u64 {
    let Some(bytes) = bytes else {
        return remote;
    };
    bytes
        .div_ceil(RESPONSES_MEDIA_HEURISTIC.bytes_per_token)
        .clamp(1, max)
}

fn document_tokens(bytes: Option<u64>, text_like: bool) -> u64 {
    let Some(bytes) = bytes else {
        return RESPONSES_MEDIA_HEURISTIC.remote_file_tokens;
    };
    let per_token = if text_like {
        RESPONSES_MEDIA_HEURISTIC.document_text_bytes_per_token
    } else {
        RESPONSES_MEDIA_HEURISTIC.bytes_per_token
    };
    bytes
        .div_ceil(per_token)
        .clamp(1, RESPONSES_MEDIA_HEURISTIC.max_document_tokens)
}

fn estimate_media_part(part: &Value) -> (&'static str, u64) {
    let object = part.as_object().cloned().unwrap_or_default();
    match object.get("type").and_then(Value::as_str) {
        Some("input_image") => {
            let url = object
                .get("image_url")
                .map(|value| url_of(Some(value)))
                .unwrap_or_default();
            ("image", image_tokens(inline_bytes(Some(&url), "url")))
        }
        Some("input_file") => {
            let file_data = object.get("file_data").and_then(Value::as_str);
            let file_url = object.get("file_url").and_then(Value::as_str);
            let filename = object.get("filename").and_then(Value::as_str);
            let mut bytes = None;
            let mut mime = None;
            if let Some(url) = file_url.filter(|url| is_data_uri(url)) {
                bytes = inline_bytes(Some(url), "url");
                mime = data_uri_mime(Some(url));
            } else if let Some(data) = file_data {
                bytes = inline_bytes(Some(data), "data");
                mime = data_uri_mime(Some(data));
            } else if let Some(url) = file_url {
                bytes = inline_bytes(Some(url), "url");
                mime = data_uri_mime(Some(url));
            }
            (
                "document",
                document_tokens(bytes, is_text_like_document(mime.as_deref(), filename)),
            )
        }
        Some("input_audio") => {
            let data = object
                .get("input_audio")
                .and_then(Value::as_object)
                .and_then(|audio| audio.get("data"))
                .and_then(Value::as_str);
            (
                "audio",
                byte_media_tokens(
                    inline_bytes(data, "data"),
                    RESPONSES_MEDIA_HEURISTIC.max_audio_tokens,
                    RESPONSES_MEDIA_HEURISTIC.remote_audio_tokens,
                ),
            )
        }
        Some("video_url") => {
            let url = object
                .get("video_url")
                .map(|value| url_of(Some(value)))
                .unwrap_or_default();
            (
                "video",
                byte_media_tokens(
                    inline_bytes(Some(&url), "url"),
                    RESPONSES_MEDIA_HEURISTIC.max_video_tokens,
                    RESPONSES_MEDIA_HEURISTIC.remote_video_tokens,
                ),
            )
        }
        _ => ("document", 0),
    }
}

/// Estimate what the media parts of a validated request add to the count.
pub fn estimate_responses_media_tokens(
    body: &ResponsesRequest,
    budget: &MediaBudget,
) -> ResponsesMediaTokenEstimate {
    let mut breakdown = ResponsesMediaBreakdown::default();
    let parts = collect_responses_media_parts(&body.input);
    let mut items = 0usize;
    for part in &parts {
        items += 1;
        if !budget.claim_slot() {
            continue;
        }
        let (modality, tokens) = estimate_media_part(part);
        match modality {
            "image" => breakdown.image += tokens,
            "document" => breakdown.document += tokens,
            "audio" => breakdown.audio += tokens,
            "video" => breakdown.video += tokens,
            _ => {}
        }
    }
    breakdown.total = breakdown.image + breakdown.document + breakdown.audio + breakdown.video;
    ResponsesMediaTokenEstimate {
        items,
        tokens: breakdown.total,
        breakdown,
    }
}

// ------------------------------------------------------------- route handler ---

async fn handle_responses(
    ctx: Arc<AppContext>,
    request: Request,
    meta: RequestMeta,
) -> Result<Response, ApiError> {
    let disconnect = meta
        .disconnect
        .as_ref()
        .map(|events| create_disconnect_signal(events.clone()));
    let caller_signal = disconnect.as_ref().map(|signal| signal.signal());
    let raw = crate::adapter::openai::shared::read_json_body(request, ctx.config.body_limit_bytes)
        .await?
        .unwrap_or(Value::Null);
    let body = parse_responses_request(raw)?;
    validate_responses_state_fields(&body, ctx.config.responses_state_enabled)?;
    let created_at = unix_seconds();
    if let ResponsesInput::Items(items) = &body.input {
        plan_responses_input(items)?;
    }
    let model = body.string("model").unwrap_or("").to_string();
    let resolved = ctx.models.resolve(&model).await?;
    let prepared = prepare(
        &body,
        &resolved,
        &meta,
        &ctx,
        created_at,
        caller_signal.clone(),
    )
    .await?;
    let stream = body.bool("stream") == Some(true);

    if stream {
        return stream_response(ctx, prepared, caller_signal, disconnect).await;
    }

    let options = CompletionOptions {
        signal: caller_signal.clone(),
        request_id: Some(prepared.request_id.clone()),
        key_fingerprint: Some(prepared.key_fingerprint.clone()),
        ..Default::default()
    };
    let turn = collect_response_turn(&ctx, &prepared.request, options).await?;
    let output = build_output(
        &turn.reasoning,
        &turn.text,
        &turn.calls,
        turn.finish_reason,
        &turn.output_order,
    );
    let failed = turn.finish_reason == FinishReason::Error;
    let error = match &turn.error {
        Some(error) => Some(json!({ "code": error.code, "message": error.message })),
        None if failed => Some(json!({ "code": FAILED_TURN_CODE, "message": FAILED_TURN_MESSAGE })),
        None => None,
    };
    let status = response_status(turn.finish_reason);
    let usage = if failed && !turn.usage_seen {
        Value::Null
    } else {
        response_usage(&turn.usage)
    };
    let response_id = format!("resp_{}", uuid::Uuid::new_v4().simple());
    let payload = build_response_body(
        &prepared,
        ResponseBodyState {
            id: response_id.clone(),
            created_at: prepared.created_at,
            status,
            output,
            output_text: turn.text.clone(),
            usage,
            finish_reason: Some(turn.finish_reason),
            session_id: turn.session_id.clone(),
            agent: turn.agent.clone(),
            variant: turn.variant.clone(),
            reused_session: turn.reused_session,
            native_tools: turn.native_tools.clone(),
            cost: completion_cost(turn.cost),
            fallback_from: turn.fallback_from.clone(),
            fallback_attempts: turn.fallback_attempts,
            error,
        },
    );
    if !failed {
        store_response_state(&ctx, &prepared, &response_id, &turn.text, &turn.calls);
    }
    Ok(json_response(200, &payload))
}

async fn responses_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_responses(ctx.clone(), request, meta.clone()).await {
        Ok(response) => response,
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/responses", &error),
    }
}

/// Register the Responses route on the shared router.
pub fn register_openai_responses_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/responses", post(responses_handler))
}

// ----------------------------------------------------------- buffered collector ---

struct BufferedResponseTurn {
    text: String,
    reasoning: String,
    calls: Vec<ToolCall>,
    finish_reason: FinishReason,
    usage: Usage,
    usage_seen: bool,
    session_id: String,
    message_id: String,
    model: String,
    agent: String,
    variant: Option<String>,
    reasoning_enabled: bool,
    reused_session: bool,
    native_tools: Vec<NativeToolActivity>,
    note: Option<String>,
    cost: Option<f64>,
    output_order: Vec<crate::types::OutputOrderItem>,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
    error: Option<ApiError>,
}

async fn collect_response_turn(
    ctx: &AppContext,
    request: &InternalRequest,
    options: CompletionOptions,
) -> Result<BufferedResponseTurn, ApiError> {
    let mut turn = BufferedResponseTurn {
        text: String::new(),
        reasoning: String::new(),
        calls: Vec::new(),
        finish_reason: FinishReason::Stop,
        usage: EMPTY_USAGE,
        usage_seen: false,
        session_id: String::new(),
        message_id: String::new(),
        model: request.model.clone(),
        agent: request
            .agent
            .clone()
            .unwrap_or_else(|| ctx.config.agent.clone()),
        variant: None,
        reasoning_enabled: false,
        reused_session: false,
        native_tools: Vec::new(),
        note: None,
        cost: None,
        output_order: Vec::new(),
        fallback_from: None,
        fallback_attempts: None,
        error: None,
    };
    let mut saw_text_output = false;
    let mut saw_reasoning_output = false;
    let mut first = true;
    let mut stream = ctx.completion.run(request.clone(), options);
    while let Some(event) = stream.next().await {
        if first && matches!(event, CompletionEvent::Error { .. }) {
            if let CompletionEvent::Error { error, .. } = event {
                drop(stream);
                return Err(error);
            }
        }
        first = false;
        match event {
            CompletionEvent::Start {
                session_id,
                message_id,
                model,
                variant,
                agent,
                reused_session,
                reasoning_enabled,
                note,
                fallback_from,
                fallback_attempts,
            } => {
                turn.session_id = session_id;
                turn.message_id = message_id;
                turn.model = model;
                if let Some(agent) = agent {
                    turn.agent = agent;
                }
                turn.variant = variant;
                turn.reasoning_enabled = reasoning_enabled;
                turn.reused_session = reused_session;
                turn.note = note;
                if fallback_from.is_some() {
                    turn.fallback_from = fallback_from;
                }
                if fallback_attempts.is_some() {
                    turn.fallback_attempts = fallback_attempts;
                }
            }
            CompletionEvent::TextDelta { text, .. } => {
                if !text.is_empty() && !saw_text_output {
                    saw_text_output = true;
                    turn.output_order.push(crate::types::OutputOrderItem::Text);
                }
                turn.text.push_str(&text);
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > utf16_len(&turn.text) {
                    if !saw_text_output {
                        saw_text_output = true;
                        turn.output_order.push(crate::types::OutputOrderItem::Text);
                    }
                    turn.text = text;
                }
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                if !text.is_empty() && !saw_reasoning_output {
                    saw_reasoning_output = true;
                    turn.output_order
                        .push(crate::types::OutputOrderItem::Reasoning);
                }
                turn.reasoning.push_str(&text);
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                if utf16_len(&text) > utf16_len(&turn.reasoning) {
                    if !saw_reasoning_output {
                        saw_reasoning_output = true;
                        turn.output_order
                            .push(crate::types::OutputOrderItem::Reasoning);
                    }
                    turn.reasoning = text;
                }
            }
            CompletionEvent::ToolCalls { calls } => turn.calls.extend(calls),
            CompletionEvent::NativeTool { activity } => turn.native_tools.push(activity),
            CompletionEvent::Usage { usage } => {
                turn.usage = usage;
                turn.usage_seen = true;
            }
            CompletionEvent::End {
                finish_reason,
                usage,
                message_id,
                cost,
                ..
            } => {
                turn.finish_reason = finish_reason;
                if finish_reason != FinishReason::Error || turn.usage_seen || usage != EMPTY_USAGE {
                    turn.usage = usage;
                    turn.usage_seen = true;
                }
                if !message_id.is_empty() {
                    turn.message_id = message_id;
                }
                if cost.is_some() {
                    turn.cost = cost;
                }
            }
            CompletionEvent::Error { error, usage, cost } => {
                turn.finish_reason = FinishReason::Error;
                turn.error = Some(error);
                if let Some(usage) = usage {
                    turn.usage = usage;
                    turn.usage_seen = true;
                }
                if cost.is_some() {
                    turn.cost = cost;
                }
            }
        }
    }
    Ok(turn)
}

// ------------------------------------------------------------------ payload ---

fn response_usage(usage: &Usage) -> Value {
    let totals = openai_token_totals(usage);
    json!({
        "input_tokens": totals.prompt_tokens,
        "output_tokens": totals.completion_tokens,
        "total_tokens": totals.total_tokens,
        "input_tokens_details": { "cached_tokens": usage.cache_read_tokens },
        "output_tokens_details": { "reasoning_tokens": usage.reasoning_tokens },
    })
}

fn reasoning_item(id: &str, text: &str, status: &str) -> Value {
    let summary = if text.is_empty() {
        Vec::new()
    } else {
        vec![json!({ "type": "summary_text", "text": text })]
    };
    let content = if text.is_empty() {
        Vec::new()
    } else {
        vec![json!({ "type": "reasoning_text", "text": text })]
    };
    json!({
        "id": id,
        "type": "reasoning",
        "status": status,
        "summary": summary,
        "content": content,
    })
}

fn message_item(id: &str, text: &str, status: &str) -> Value {
    let content = if status == "in_progress" {
        Vec::new()
    } else {
        vec![json!({ "type": "output_text", "text": text, "annotations": [] })]
    };
    json!({
        "id": id,
        "type": "message",
        "status": status,
        "role": "assistant",
        "content": content,
    })
}

fn function_call_item(call: &ToolCall, status: &str) -> Value {
    json!({
        "id": format!("fc_{}", uuid::Uuid::new_v4().simple()),
        "type": "function_call",
        "status": status,
        "call_id": call.id,
        "name": call.name,
        "arguments": call.arguments,
    })
}

fn incomplete_reason(finish_reason: Option<FinishReason>) -> Option<&'static str> {
    match finish_reason {
        Some(FinishReason::Length) => Some("max_output_tokens"),
        Some(FinishReason::ContentFilter) => Some("content_filter"),
        _ => None,
    }
}

fn response_status(finish_reason: FinishReason) -> &'static str {
    if finish_reason == FinishReason::Error {
        return "failed";
    }
    if finish_reason == FinishReason::Cancelled {
        return "cancelled";
    }
    if incomplete_reason(Some(finish_reason)).is_some() {
        return "incomplete";
    }
    "completed"
}

fn build_output(
    reasoning: &str,
    text: &str,
    calls: &[ToolCall],
    finish_reason: FinishReason,
    output_order: &[crate::types::OutputOrderItem],
) -> Vec<Value> {
    let mut output: Vec<Value> = Vec::new();
    let mut reasoning_added = false;
    let mut message_added = false;
    let add_reasoning = |output: &mut Vec<Value>| {
        if !reasoning.is_empty() {
            output.push(reasoning_item(
                &format!("rs_{}", uuid::Uuid::new_v4().simple()),
                reasoning,
                "completed",
            ));
        }
    };
    let add_message = |output: &mut Vec<Value>| {
        if text.is_empty() {
            return;
        }
        let status = if incomplete_reason(Some(finish_reason)).is_none()
            && finish_reason != FinishReason::Cancelled
        {
            "completed"
        } else {
            "incomplete"
        };
        output.push(message_item(
            &format!("msg_{}", uuid::Uuid::new_v4().simple()),
            text,
            status,
        ));
    };
    for kind in output_order {
        match kind {
            crate::types::OutputOrderItem::Reasoning if !reasoning_added => {
                reasoning_added = true;
                add_reasoning(&mut output);
            }
            crate::types::OutputOrderItem::Text if !message_added => {
                message_added = true;
                add_message(&mut output);
            }
            _ => {}
        }
    }
    if !reasoning_added {
        add_reasoning(&mut output);
    }
    if !message_added {
        add_message(&mut output);
    }
    for call in calls {
        output.push(function_call_item(call, "completed"));
    }
    output
}

struct ResponseBodyState {
    id: String,
    created_at: u64,
    status: &'static str,
    output: Vec<Value>,
    output_text: String,
    usage: Value,
    finish_reason: Option<FinishReason>,
    session_id: String,
    agent: String,
    variant: Option<String>,
    reused_session: bool,
    native_tools: Vec<NativeToolActivity>,
    cost: Option<f64>,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
    error: Option<Value>,
}

fn build_response_body(prepared: &Prepared, state: ResponseBodyState) -> Value {
    let in_progress = state.status == "in_progress";
    let failed = state.status == "failed";
    let cancelled = !in_progress && !failed && state.finish_reason == Some(FinishReason::Cancelled);
    let incomplete_reason_for_turn = if in_progress || failed || cancelled {
        None
    } else {
        incomplete_reason(state.finish_reason)
    };
    let status = if in_progress {
        "in_progress"
    } else if failed {
        "failed"
    } else if cancelled {
        "cancelled"
    } else if incomplete_reason_for_turn.is_some() {
        "incomplete"
    } else {
        "completed"
    };

    let mut x_opencode = Map::new();
    x_opencode.insert("session_id".to_string(), json!(state.session_id));
    x_opencode.insert("agent".to_string(), json!(state.agent));
    x_opencode.insert("variant".to_string(), json!(state.variant));
    x_opencode.insert("reused_session".to_string(), json!(state.reused_session));
    x_opencode.insert("native_tool_calls".to_string(), json!(state.native_tools));
    x_opencode.insert(
        "interrupted".to_string(),
        json!(state.finish_reason == Some(FinishReason::Cancelled)),
    );
    if let Some(fallback_from) = &state.fallback_from {
        x_opencode.insert("fallback_from".to_string(), json!(fallback_from));
    }
    if let Some(attempts) = state.fallback_attempts {
        x_opencode.insert("fallback_attempts".to_string(), json!(attempts));
    }
    if let Some(cost) = completion_cost(state.cost) {
        x_opencode.insert("cost".to_string(), json!(cost));
    }
    if prepared.echo.truncation == "auto" {
        x_opencode.insert(
            "dropped_input_items".to_string(),
            json!(prepared.dropped_input_items),
        );
    }
    if !prepared.echo.unapplied.is_empty() {
        x_opencode.insert("unapplied".to_string(), json!(prepared.echo.unapplied));
    }

    let mut object = Map::new();
    object.insert("id".to_string(), json!(state.id));
    object.insert("object".to_string(), json!("response"));
    object.insert("created_at".to_string(), json!(state.created_at));
    object.insert("status".to_string(), json!(status));
    object.insert("model".to_string(), json!(prepared.echo.model));
    object.insert("output".to_string(), Value::Array(state.output));
    object.insert("output_text".to_string(), json!(state.output_text));
    object.insert("usage".to_string(), state.usage);
    object.insert(
        "parallel_tool_calls".to_string(),
        json!(prepared.echo.parallel_tool_calls),
    );
    object.insert("tool_choice".to_string(), json!(prepared.echo.tool_choice));
    object.insert(
        "tools".to_string(),
        Value::Array(prepared.echo.tools.clone()),
    );
    object.insert("temperature".to_string(), json!(prepared.echo.temperature));
    object.insert("top_p".to_string(), json!(prepared.echo.top_p));
    object.insert("text".to_string(), prepared.echo.text.clone());
    object.insert(
        "reasoning".to_string(),
        json!({
            "effort": prepared.echo.reasoning_effort,
            "summary": prepared.echo.reasoning_summary,
        }),
    );
    object.insert("metadata".to_string(), prepared.echo.metadata.clone());
    object.insert(
        "incomplete_details".to_string(),
        match incomplete_reason_for_turn {
            Some(reason) => json!({ "reason": reason }),
            None => Value::Null,
        },
    );
    object.insert("error".to_string(), state.error.unwrap_or(Value::Null));
    object.insert(
        "instructions".to_string(),
        json!(prepared.echo.instructions),
    );
    object.insert(
        "max_output_tokens".to_string(),
        json!(prepared.echo.max_output_tokens),
    );
    object.insert(
        "previous_response_id".to_string(),
        prepared
            .previous_response_id
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    object.insert("store".to_string(), json!(prepared.echo.store));
    object.insert("truncation".to_string(), json!(prepared.echo.truncation));
    object.insert("x_opencode".to_string(), Value::Object(x_opencode));
    Value::Object(object)
}

// ---------------------------------------------------------------- streaming ---

struct StreamState {
    id: String,
    created_at: u64,
    session_id: String,
    agent: String,
    variant: Option<String>,
    reused_session: bool,
    native_tools: Vec<NativeToolActivity>,
    reasoning_enabled: bool,
    reasoning_requested: bool,
    reasoning_id: String,
    reasoning_started: bool,
    reasoning_visible: bool,
    reasoning_index: Option<u32>,
    reasoning_closed: bool,
    reasoning_parts: Vec<String>,
    reasoning_length: usize,
    message_id: String,
    message_started: bool,
    message_index: Option<u32>,
    text_parts: Vec<String>,
    text_length: usize,
    calls: Vec<ToolCall>,
    usage: Option<Usage>,
    finish_reason: FinishReason,
    cost: Option<f64>,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
    sequence: u64,
}

fn new_stream_state(prepared: &Prepared) -> StreamState {
    StreamState {
        id: format!("resp_{}", uuid::Uuid::new_v4().simple()),
        created_at: prepared.created_at,
        session_id: String::new(),
        agent: prepared.request.agent.clone().unwrap_or_default(),
        variant: None,
        reused_session: false,
        native_tools: Vec::new(),
        reasoning_enabled: false,
        reasoning_requested: prepared.reasoning_requested,
        reasoning_id: format!("rs_{}", uuid::Uuid::new_v4().simple()),
        reasoning_started: false,
        reasoning_visible: false,
        reasoning_index: None,
        reasoning_closed: false,
        reasoning_parts: Vec::new(),
        reasoning_length: 0,
        message_id: format!("msg_{}", uuid::Uuid::new_v4().simple()),
        message_started: false,
        message_index: None,
        text_parts: Vec::new(),
        text_length: 0,
        calls: Vec::new(),
        usage: None,
        finish_reason: FinishReason::Stop,
        cost: None,
        fallback_from: None,
        fallback_attempts: None,
        sequence: 0,
    }
}

fn emit_frame<F>(writer: &SseWriter, state: &mut StreamState, event: &str, build: F)
where
    F: FnOnce(u64) -> Value,
{
    let sequence = state.sequence;
    writer.frame_json(&build(sequence), Some(event));
    state.sequence = sequence + 1;
}

fn stream_text(state: &StreamState) -> String {
    state.text_parts.concat()
}

fn stream_reasoning(state: &StreamState) -> String {
    state.reasoning_parts.concat()
}

fn announce_reasoning(writer: &SseWriter, state: &mut StreamState) {
    if state.reasoning_started {
        return;
    }
    state.reasoning_started = true;
    state.reasoning_visible = true;
    let index = state.message_index.map(|value| value + 1).unwrap_or(0);
    state.reasoning_index = Some(index);
    let id = state.reasoning_id.clone();
    emit_frame(writer, state, "response.output_item.added", |sequence| {
        json!({
            "type": "response.output_item.added",
            "sequence_number": sequence,
            "output_index": index,
            "item": reasoning_item(&id, "", "in_progress"),
        })
    });
    let id = state.reasoning_id.clone();
    emit_frame(
        writer,
        state,
        "response.reasoning_summary_part.added",
        |sequence| {
            json!({
                "type": "response.reasoning_summary_part.added",
                "sequence_number": sequence,
                "item_id": id,
                "output_index": index,
                "summary_index": 0,
                "part": { "type": "summary_text", "text": "" },
            })
        },
    );
}

fn emit_reasoning_delta(writer: &SseWriter, state: &mut StreamState, delta: &str) {
    let id = state.reasoning_id.clone();
    let index = state.reasoning_index.unwrap_or(0);
    let delta = delta.to_string();
    emit_frame(
        writer,
        state,
        "response.reasoning_summary_text.delta",
        |sequence| {
            json!({
                "type": "response.reasoning_summary_text.delta",
                "sequence_number": sequence,
                "item_id": id,
                "output_index": index,
                "summary_index": 0,
                "delta": delta,
            })
        },
    );
}

fn announce_message(writer: &SseWriter, state: &mut StreamState) {
    if state.message_started {
        return;
    }
    state.message_started = true;
    let index = state.reasoning_index.map(|value| value + 1).unwrap_or(0);
    state.message_index = Some(index);
    let id = state.message_id.clone();
    emit_frame(writer, state, "response.output_item.added", |sequence| {
        json!({
            "type": "response.output_item.added",
            "sequence_number": sequence,
            "output_index": index,
            "item": message_item(&id, "", "in_progress"),
        })
    });
    let id = state.message_id.clone();
    emit_frame(writer, state, "response.content_part.added", |sequence| {
        json!({
            "type": "response.content_part.added",
            "sequence_number": sequence,
            "item_id": id,
            "output_index": index,
            "content_index": 0,
            "part": { "type": "output_text", "text": "", "annotations": [] },
        })
    });
}

fn emit_text_delta(writer: &SseWriter, state: &mut StreamState, delta: &str) {
    let id = state.message_id.clone();
    let index = state.message_index.unwrap_or(0);
    let delta = delta.to_string();
    emit_frame(writer, state, "response.output_text.delta", |sequence| {
        json!({
            "type": "response.output_text.delta",
            "sequence_number": sequence,
            "item_id": id,
            "output_index": index,
            "content_index": 0,
            "delta": delta,
        })
    });
}

fn error_frame(error: &ApiError, sequence: u64) -> Value {
    let mut object = Map::new();
    object.insert("type".to_string(), json!("error"));
    object.insert("code".to_string(), json!(error.code));
    object.insert("message".to_string(), json!(error.message));
    object.insert("param".to_string(), json!(error.param));
    object.insert("sequence_number".to_string(), json!(sequence));
    if let Some(retry_after_ms) = error.retry_after_ms.filter(|value| *value > 0) {
        object.insert("retry_after_ms".to_string(), json!(retry_after_ms));
    }
    Value::Object(object)
}

fn failed_turn_error_frame(sequence: u64) -> Value {
    json!({
        "type": "error",
        "code": FAILED_TURN_CODE,
        "message": FAILED_TURN_MESSAGE,
        "param": null,
        "sequence_number": sequence,
    })
}

fn in_progress_response(prepared: &Prepared, state: &StreamState) -> Value {
    build_response_body(
        prepared,
        ResponseBodyState {
            id: state.id.clone(),
            created_at: state.created_at,
            status: "in_progress",
            output: Vec::new(),
            output_text: String::new(),
            usage: Value::Null,
            finish_reason: None,
            session_id: state.session_id.clone(),
            agent: state.agent.clone(),
            variant: state.variant.clone(),
            reused_session: state.reused_session,
            native_tools: state.native_tools.clone(),
            cost: None,
            fallback_from: state.fallback_from.clone(),
            fallback_attempts: state.fallback_attempts,
            error: None,
        },
    )
}

fn failed_stream_response(
    prepared: &Prepared,
    state: &StreamState,
    code: &str,
    message: &str,
) -> Value {
    let mut announced: Vec<(u32, Value)> = Vec::new();
    let reasoning_text = stream_reasoning(state);
    let text = stream_text(state);
    if state.reasoning_visible && state.reasoning_length > 0 {
        if let Some(index) = state.reasoning_index {
            announced.push((
                index,
                reasoning_item(&state.reasoning_id, &reasoning_text, "completed"),
            ));
        }
    }
    if state.message_started || state.text_length > 0 {
        if let Some(index) = state.message_index {
            announced.push((index, message_item(&state.message_id, &text, "completed")));
        }
    }
    announced.sort_by_key(|(index, _)| *index);
    let mut output: Vec<Value> = announced.into_iter().map(|(_, item)| item).collect();
    for call in &state.calls {
        output.push(function_call_item(call, "completed"));
    }
    let usage = match state.usage {
        Some(usage) => response_usage(&usage),
        None => Value::Null,
    };
    build_response_body(
        prepared,
        ResponseBodyState {
            id: state.id.clone(),
            created_at: state.created_at,
            status: "failed",
            output,
            output_text: text,
            usage,
            finish_reason: Some(state.finish_reason),
            session_id: state.session_id.clone(),
            agent: state.agent.clone(),
            variant: state.variant.clone(),
            reused_session: state.reused_session,
            native_tools: state.native_tools.clone(),
            cost: state.cost,
            fallback_from: state.fallback_from.clone(),
            fallback_attempts: state.fallback_attempts,
            error: Some(json!({ "code": code, "message": message })),
        },
    )
}

fn send_failure(
    writer: &SseWriter,
    prepared: &Prepared,
    state: &mut StreamState,
    error: &ApiError,
) {
    let response = failed_stream_response(prepared, state, &error.code, &error.message);
    emit_frame(writer, state, "response.failed", |sequence| {
        json!({
            "type": "response.failed",
            "sequence_number": sequence,
            "response": response,
        })
    });
    let error = error.clone();
    emit_frame(writer, state, "error", |sequence| {
        error_frame(&error, sequence)
    });
}

#[allow(clippy::too_many_arguments)]
fn apply_start_fields(
    state: &mut StreamState,
    session_id: String,
    agent: Option<String>,
    variant: Option<String>,
    reused_session: bool,
    reasoning_enabled: bool,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
) {
    state.session_id = session_id;
    if let Some(agent) = agent {
        state.agent = agent;
    }
    state.variant = variant;
    state.reused_session = reused_session;
    state.reasoning_enabled = reasoning_enabled;
    state.fallback_from = fallback_from;
    state.fallback_attempts = fallback_attempts;
}

async fn stream_response(
    ctx: Arc<AppContext>,
    prepared: Prepared,
    caller_signal: Option<crate::CancelToken>,
    disconnect: Option<DisconnectSignal>,
) -> Result<Response, ApiError> {
    let (writer, transport, body) = create_sse(&ctx);
    let run_signal = combine_stream_signal(caller_signal.as_ref(), &writer);
    let options = CompletionOptions {
        signal: Some(run_signal),
        request_id: Some(prepared.request_id.clone()),
        key_fingerprint: Some(prepared.key_fingerprint.clone()),
        ..Default::default()
    };
    let mut stream = ctx.completion.run(prepared.request.clone(), options);
    let first = stream.next().await;
    if let Some(CompletionEvent::Error { error, .. }) = first {
        drop(stream);
        return Err(error);
    }
    let response = commit_sse(&writer, &transport, body);
    let guard = ActiveStreamGuard::acquire(&ctx.metrics, SURFACE);
    let state = new_stream_state(&prepared);
    tokio::spawn(async move {
        let _guard = guard;
        // Keep the lifecycle listener subscribed until the stream task ends.
        let _disconnect = disconnect;
        run_responses_stream(ctx, prepared, state, writer, first, stream).await;
    });
    Ok(response)
}

async fn run_responses_stream(
    ctx: Arc<AppContext>,
    prepared: Prepared,
    mut state: StreamState,
    writer: SseWriter,
    first: Option<CompletionEvent>,
    mut stream: EventStream,
) {
    let _ = &ctx;
    if let Some(CompletionEvent::Start {
        session_id,
        agent,
        variant,
        reused_session,
        reasoning_enabled,
        fallback_from,
        fallback_attempts,
        ..
    }) = &first
    {
        apply_start_fields(
            &mut state,
            session_id.clone(),
            agent.clone(),
            variant.clone(),
            *reused_session,
            *reasoning_enabled,
            fallback_from.clone(),
            *fallback_attempts,
        );
    }
    let created = in_progress_response(&prepared, &state);
    emit_frame(&writer, &mut state, "response.created", |sequence| {
        json!({
            "type": "response.created",
            "sequence_number": sequence,
            "response": created,
        })
    });
    let in_progress = in_progress_response(&prepared, &state);
    emit_frame(&writer, &mut state, "response.in_progress", |sequence| {
        json!({
            "type": "response.in_progress",
            "sequence_number": sequence,
            "response": in_progress,
        })
    });

    let mut pending_first = first;
    loop {
        let event = match pending_first.take() {
            Some(event) => event,
            None => match stream.next().await {
                Some(event) => event,
                None => break,
            },
        };
        match event {
            CompletionEvent::Start {
                session_id,
                agent,
                variant,
                reused_session,
                reasoning_enabled,
                fallback_from,
                fallback_attempts,
                ..
            } => {
                apply_start_fields(
                    &mut state,
                    session_id,
                    agent,
                    variant,
                    reused_session,
                    reasoning_enabled,
                    fallback_from,
                    fallback_attempts,
                );
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                if state.reasoning_enabled || state.reasoning_requested {
                    announce_reasoning(&writer, &mut state);
                    state.reasoning_parts.push(text.clone());
                    state.reasoning_length += utf16_len(&text);
                    emit_reasoning_delta(&writer, &mut state, &text);
                }
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                if (state.reasoning_enabled || state.reasoning_requested)
                    && !text.is_empty()
                    && utf16_len(&text) > state.reasoning_length
                {
                    let delta = utf16_suffix(&text, state.reasoning_length);
                    announce_reasoning(&writer, &mut state);
                    state.reasoning_parts = vec![text.clone()];
                    state.reasoning_length = utf16_len(&text);
                    emit_reasoning_delta(&writer, &mut state, &delta);
                }
            }
            CompletionEvent::TextDelta { text, .. } => {
                announce_message(&writer, &mut state);
                state.text_parts.push(text.clone());
                state.text_length += utf16_len(&text);
                emit_text_delta(&writer, &mut state, &text);
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > state.text_length {
                    announce_message(&writer, &mut state);
                    let delta = utf16_suffix(&text, state.text_length);
                    state.text_parts.push(delta.clone());
                    state.text_length += utf16_len(&delta);
                    emit_text_delta(&writer, &mut state, &delta);
                }
            }
            CompletionEvent::ToolCalls { calls } => state.calls.extend(calls),
            CompletionEvent::NativeTool { activity } => state.native_tools.push(activity),
            CompletionEvent::Usage { usage } => state.usage = Some(usage),
            CompletionEvent::End {
                finish_reason,
                usage,
                cost,
                ..
            } => {
                state.finish_reason = finish_reason;
                if finish_reason != FinishReason::Error
                    || state.usage.is_some()
                    || usage != EMPTY_USAGE
                {
                    state.usage = Some(usage);
                }
                state.cost = completion_cost(cost);
            }
            CompletionEvent::Error { error, usage, cost } => {
                state.finish_reason = FinishReason::Error;
                if let Some(usage) = usage {
                    state.usage = Some(usage);
                }
                if let Some(cost) = completion_cost(cost) {
                    state.cost = Some(cost);
                }
                drop(stream);
                send_failure(&writer, &prepared, &mut state, &error);
                writer.close();
                return;
            }
        }
        writer.drain().await;
    }

    finalise_stream(&ctx, &writer, &prepared, &mut state);
    writer.close();
}

fn finalise_stream(
    ctx: &AppContext,
    writer: &SseWriter,
    prepared: &Prepared,
    state: &mut StreamState,
) {
    let mut items: Vec<(u32, Value)> = Vec::new();
    enum Closing {
        Reasoning {
            item: Value,
            text: String,
            emit_done: bool,
        },
        Message {
            item: Value,
            text: String,
        },
    }
    let mut closings: Vec<(u32, Closing)> = Vec::new();
    let incomplete_reason_for_turn = incomplete_reason(Some(state.finish_reason));
    let failed = state.finish_reason == FinishReason::Error;
    let cancelled = state.finish_reason == FinishReason::Cancelled;
    let incomplete = !failed && !cancelled && incomplete_reason_for_turn.is_some();
    let message_status = if incomplete || cancelled {
        "incomplete"
    } else {
        "completed"
    };

    if state.reasoning_visible {
        if let Some(output_index) = state.reasoning_index {
            let reasoning_text = stream_reasoning(state);
            let emit_done = !state.reasoning_closed;
            state.reasoning_closed = true;
            let item = reasoning_item(&state.reasoning_id, &reasoning_text, "completed");
            closings.push((
                output_index,
                Closing::Reasoning {
                    item: item.clone(),
                    text: reasoning_text,
                    emit_done,
                },
            ));
            items.push((output_index, item));
        }
    }
    if state.message_started {
        if let Some(output_index) = state.message_index {
            let text = stream_text(state);
            let item = message_item(&state.message_id, &text, message_status);
            closings.push((
                output_index,
                Closing::Message {
                    item: item.clone(),
                    text,
                },
            ));
            items.push((output_index, item));
        }
    }
    closings.sort_by_key(|(index, _)| *index);
    for (output_index, closing) in closings {
        match closing {
            Closing::Reasoning {
                item,
                text,
                emit_done,
            } => {
                if emit_done {
                    let id = state.reasoning_id.clone();
                    let text_for_frame = text.clone();
                    emit_frame(
                        writer,
                        state,
                        "response.reasoning_summary_text.done",
                        |sequence| {
                            json!({
                                "type": "response.reasoning_summary_text.done",
                                "sequence_number": sequence,
                                "item_id": id,
                                "output_index": output_index,
                                "summary_index": 0,
                                "text": text_for_frame,
                            })
                        },
                    );
                    let id = state.reasoning_id.clone();
                    emit_frame(
                        writer,
                        state,
                        "response.reasoning_summary_part.done",
                        |sequence| {
                            json!({
                                "type": "response.reasoning_summary_part.done",
                                "sequence_number": sequence,
                                "item_id": id,
                                "output_index": output_index,
                                "summary_index": 0,
                                "part": { "type": "summary_text", "text": text },
                            })
                        },
                    );
                }
                emit_frame(writer, state, "response.output_item.done", |sequence| {
                    json!({
                        "type": "response.output_item.done",
                        "sequence_number": sequence,
                        "output_index": output_index,
                        "item": item,
                    })
                });
            }
            Closing::Message { item, text } => {
                let id = state.message_id.clone();
                let text_for_frame = text.clone();
                emit_frame(writer, state, "response.output_text.done", |sequence| {
                    json!({
                        "type": "response.output_text.done",
                        "sequence_number": sequence,
                        "item_id": id,
                        "output_index": output_index,
                        "content_index": 0,
                        "text": text_for_frame,
                    })
                });
                let id = state.message_id.clone();
                emit_frame(writer, state, "response.content_part.done", |sequence| {
                    json!({
                        "type": "response.content_part.done",
                        "sequence_number": sequence,
                        "item_id": id,
                        "output_index": output_index,
                        "content_index": 0,
                        "part": { "type": "output_text", "text": text, "annotations": [] },
                    })
                });
                emit_frame(writer, state, "response.output_item.done", |sequence| {
                    json!({
                        "type": "response.output_item.done",
                        "sequence_number": sequence,
                        "output_index": output_index,
                        "item": item,
                    })
                });
            }
        }
    }

    let base_index = items.iter().map(|(index, _)| index + 1).max().unwrap_or(0);
    let calls = state.calls.clone();
    for (offset, call) in calls.into_iter().enumerate() {
        let output_index = base_index + offset as u32;
        let id = format!("fc_{}", uuid::Uuid::new_v4().simple());
        let announced = json!({
            "id": id,
            "type": "function_call",
            "status": "in_progress",
            "call_id": call.id,
            "name": call.name,
            "arguments": "",
        });
        let announced_for_frame = announced.clone();
        emit_frame(writer, state, "response.output_item.added", |sequence| {
            json!({
                "type": "response.output_item.added",
                "sequence_number": sequence,
                "output_index": output_index,
                "item": announced_for_frame,
            })
        });
        let id_for_frame = id.clone();
        let arguments = call.arguments.clone();
        emit_frame(
            writer,
            state,
            "response.function_call_arguments.delta",
            |sequence| {
                json!({
                    "type": "response.function_call_arguments.delta",
                    "sequence_number": sequence,
                    "item_id": id_for_frame,
                    "output_index": output_index,
                    "delta": arguments,
                })
            },
        );
        let id_for_frame = id.clone();
        let arguments = call.arguments.clone();
        emit_frame(
            writer,
            state,
            "response.function_call_arguments.done",
            |sequence| {
                json!({
                    "type": "response.function_call_arguments.done",
                    "sequence_number": sequence,
                    "item_id": id_for_frame,
                    "output_index": output_index,
                    "arguments": arguments,
                })
            },
        );
        let completed = json!({
            "id": id,
            "type": "function_call",
            "status": "completed",
            "call_id": call.id,
            "name": call.name,
            "arguments": call.arguments,
        });
        let completed_for_frame = completed.clone();
        emit_frame(writer, state, "response.output_item.done", |sequence| {
            json!({
                "type": "response.output_item.done",
                "sequence_number": sequence,
                "output_index": output_index,
                "item": completed_for_frame,
            })
        });
        items.push((output_index, completed));
    }
    items.sort_by_key(|(index, _)| *index);
    let output: Vec<Value> = items.into_iter().map(|(_, item)| item).collect();
    let status = if failed {
        "failed"
    } else if cancelled {
        "cancelled"
    } else if incomplete {
        "incomplete"
    } else {
        "completed"
    };
    let final_response = build_response_body(
        prepared,
        ResponseBodyState {
            id: state.id.clone(),
            created_at: state.created_at,
            status,
            output,
            output_text: stream_text(state),
            usage: if failed {
                state
                    .usage
                    .map(|usage| response_usage(&usage))
                    .unwrap_or(Value::Null)
            } else {
                response_usage(&state.usage.unwrap_or(EMPTY_USAGE))
            },
            finish_reason: Some(state.finish_reason),
            session_id: state.session_id.clone(),
            agent: state.agent.clone(),
            variant: state.variant.clone(),
            reused_session: state.reused_session,
            native_tools: state.native_tools.clone(),
            cost: state.cost,
            fallback_from: state.fallback_from.clone(),
            fallback_attempts: state.fallback_attempts,
            error: if failed {
                Some(json!({ "code": FAILED_TURN_CODE, "message": FAILED_TURN_MESSAGE }))
            } else {
                None
            },
        },
    );
    let event_type = if failed {
        "response.failed"
    } else if incomplete || cancelled {
        "response.incomplete"
    } else {
        "response.completed"
    };
    let event_type_owned = event_type.to_string();
    emit_frame(writer, state, event_type, |sequence| {
        json!({
            "type": event_type_owned,
            "sequence_number": sequence,
            "response": final_response,
        })
    });
    if !failed {
        let text = stream_text(&state);
        store_response_state(ctx, prepared, &state.id, &text, &state.calls);
    }
    if failed {
        emit_frame(writer, state, "error", failed_turn_error_frame);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn user_message(text: String) -> InternalMessage {
        InternalMessage {
            role: MessageRole::User,
            text,
            ..Default::default()
        }
    }

    fn assistant_call() -> InternalMessage {
        InternalMessage {
            role: MessageRole::Assistant,
            text: String::new(),
            tool_calls: Some(vec![ToolCall {
                id: "call_1".to_string(),
                name: "lookup".to_string(),
                arguments: "{\"q\":\"x\"}".to_string(),
            }]),
            ..Default::default()
        }
    }

    fn tool_message(text: String) -> InternalMessage {
        InternalMessage {
            role: MessageRole::Tool,
            text,
            tool_call_id: Some("call_1".to_string()),
            ..Default::default()
        }
    }

    fn reference_trim(
        messages: &[InternalMessage],
        system_text: &str,
        tools: &[ToolDefinition],
        limit: Option<(u64, u64)>,
    ) -> (Vec<InternalMessage>, usize) {
        let Some((context, output)) = limit else {
            return (messages.to_vec(), 0);
        };
        if context == 0 || messages.len() <= 1 {
            return (messages.to_vec(), 0);
        }
        let reserve = output.min(context / 2);
        let budget = context.saturating_sub(reserve).max(1);
        let mut groups = input_turn_groups(messages);
        let mut dropped = 0usize;
        let mut total = prompt_token_estimate(messages, system_text, tools);
        while total > budget && groups.len() > 1 {
            let removed = groups.remove(0);
            dropped += removed.len();
            let flat: Vec<InternalMessage> = groups.iter().flatten().cloned().collect();
            total = prompt_token_estimate(&flat, system_text, tools);
        }
        (groups.into_iter().flatten().collect(), dropped)
    }

    #[test]
    fn trim_oldest_input_matches_reference_estimates_and_drops() {
        let tool = ToolDefinition {
            name: "lookup".to_string(),
            description: Some("Look things up".to_string()),
            parameters: json!({ "type": "object", "properties": { "q": { "type": "string" } } }),
        };
        let cases = vec![
            (
                vec![
                    user_message("old ".repeat(120)),
                    user_message("latest".to_string()),
                ],
                String::new(),
                Vec::new(),
                Some((100, 20)),
            ),
            (
                vec![
                    user_message("first question ".repeat(30)),
                    assistant_call(),
                    tool_message("tool result ".repeat(40)),
                    user_message("second question ".repeat(30)),
                    assistant_call(),
                    tool_message("second result ".repeat(40)),
                    user_message("latest".to_string()),
                ],
                "system prompt ".repeat(40),
                vec![tool.clone()],
                Some((220, 40)),
            ),
            (
                vec![user_message("a".to_string()), user_message("b".to_string())],
                "sys".to_string(),
                vec![tool],
                None,
            ),
            (
                vec![user_message("only".to_string())],
                String::new(),
                Vec::new(),
                Some((1, 0)),
            ),
            (
                vec![
                    user_message("one ".repeat(20)),
                    user_message("two ".repeat(20)),
                ],
                String::new(),
                Vec::new(),
                Some((0, 0)),
            ),
        ];
        for (messages, system_text, tools, limit) in cases {
            assert_eq!(
                trim_oldest_input(&messages, &system_text, &tools, limit),
                reference_trim(&messages, &system_text, &tools, limit)
            );
        }
    }

    #[test]
    fn trim_oldest_input_is_linear_for_long_histories() {
        let messages: Vec<InternalMessage> = (0..4000)
            .map(|index| user_message(format!("message {index} {}", "x".repeat(400))))
            .collect();
        let started = Instant::now();
        let (kept, dropped) = trim_oldest_input(&messages, "", &[], Some((50, 0)));
        let elapsed = started.elapsed();
        assert_eq!(dropped, 3999);
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].text, messages[3999].text);
        assert!(
            elapsed < Duration::from_secs(2),
            "trimming 4000 messages took {elapsed:?}; expected linear time"
        );
    }
}
