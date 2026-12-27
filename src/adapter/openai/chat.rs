//! OpenAI-compatible chat completions surface (`POST /v1/chat/completions`).
//!
//! Port of `src/adapter/openai/chat.ts`: validate and normalise the OpenAI
//! request, delegate to `ctx.completion`, then render a `chat.completion`
//! object or an SSE stream of `chat.completion.chunk` frames.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

use crate::adapter::common::media::{
    assert_image_detail_auto, is_data_uri, media_source_from_url, record_attachment_omission,
    resolve_message_media, MessageMediaDraft, MessageMediaOptions,
};
use crate::adapter::common::reasoning::reasoning_from_effort;
use crate::adapter::common::request::strip_null_fields;
use crate::adapter::common::stop::{
    normalise_stop_sequences, truncate_at_stop_sequences, StopFilter,
};
use crate::adapter::openai::shared::{
    assert_honoured_parameters, assert_media_role, assert_single_completion, audio_mime,
    commit_sse, completion_cost, create_sse, error_response, failed_turn_error,
    has_renderable_content, invalid_request, json_response, map_finish_reason, open_code_extension,
    openai_error_frame, openai_usage, reject_unsupported, retain_declared,
    stream_open_code_extension, unapplied_parameters, unix_seconds, utf16_len, utf16_suffix,
    OpenAiErrorMetadata, RequestMeta,
};
use crate::config::ReasoningField;
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::http::disconnect::create_disconnect_signal;
use crate::http::sse::{combine_stream_signal, ActiveStreamGuard, SseWriter};
use crate::media::resolve::{create_media_budget, MediaBudgetLimits, MediaSource, OmitCallback};
use crate::types::{
    CollectedCompletion, CompletionEvent, FinishReason, InternalMessage, InternalRequest,
    MessageRole, ReasoningRequest, ResponseFormat, ResponseFormatType, ToolCall, ToolChoice,
    ToolDefinition, Usage, EMPTY_USAGE,
};
use crate::upstream::completion::{CompletionOptions, EventStream};

const NULLABLE_TOP_LEVEL_FIELDS: &[&str] = &[
    "stream",
    "stream_options",
    "temperature",
    "top_p",
    "max_tokens",
    "max_completion_tokens",
    "max_output_tokens",
    "stop",
    "n",
    "reasoning_effort",
    "reasoning",
    "user",
    "metadata",
    "service_tier",
    "parallel_tool_calls",
    "seed",
    "logprobs",
    "logit_bias",
    "presence_penalty",
    "frequency_penalty",
    "response_format",
    "tools",
    "tool_choice",
    "top_logprobs",
    "modalities",
    "audio",
    "prediction",
    "store",
    "web_search_options",
    "functions",
    "function_call",
    "best_of",
    "suffix",
];

fn invalid_at(param: &str, expected: &str, value: &Value) -> ApiError {
    let actual = match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    invalid_request(
        format!("Invalid input: expected {expected}, received {actual} (at {param})"),
        Some(param),
    )
}

fn require_object<'a>(value: &'a Value, param: &str) -> Result<&'a Map<String, Value>, ApiError> {
    value
        .as_object()
        .ok_or_else(|| invalid_at(param, "object", value))
}

fn opt_string(
    object: &Map<String, Value>,
    key: &str,
    param: &str,
) -> Result<Option<String>, ApiError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(value) => Err(invalid_at(param, "string", value)),
    }
}

fn opt_bool(object: &Map<String, Value>, key: &str, param: &str) -> Result<Option<bool>, ApiError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(value) => Err(invalid_at(param, "boolean", value)),
    }
}

fn opt_number(
    object: &Map<String, Value>,
    key: &str,
    param: &str,
) -> Result<Option<f64>, ApiError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => Ok(number.as_f64()),
        Some(value) => Err(invalid_at(param, "number", value)),
    }
}

fn role_of(value: &str) -> Option<MessageRole> {
    match value {
        "system" => Some(MessageRole::System),
        "developer" => Some(MessageRole::Developer),
        "user" => Some(MessageRole::User),
        "assistant" => Some(MessageRole::Assistant),
        "tool" => Some(MessageRole::Tool),
        _ => None,
    }
}

// --------------------------------------------------------------- validation ---

fn validate_content_parts(content: &Value, base: &str) -> Result<(), ApiError> {
    let items = match content {
        Value::Array(items) => items,
        other => return Err(invalid_at(base, "array", other)),
    };
    for (index, part) in items.iter().enumerate() {
        let path = format!("{base}.{index}");
        let object = require_object(part, &path)?;
        let kind = match object.get("type") {
            Some(Value::String(kind)) => kind.as_str(),
            Some(other) => return Err(invalid_at(&format!("{path}.type"), "string", other)),
            None => {
                return Err(invalid_request(
                    format!("Invalid input (at {path})"),
                    Some(&path),
                ))
            }
        };
        match kind {
            "text" => match object.get("text") {
                Some(Value::String(_)) => {}
                Some(other) => return Err(invalid_at(&format!("{path}.text"), "string", other)),
                None => {
                    return Err(invalid_request(
                        format!("Invalid input (at {path}.text)"),
                        Some(&format!("{path}.text")),
                    ))
                }
            },
            "image_url" => {
                let image = object.get("image_url").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {path}.image_url)"),
                        Some(&format!("{path}.image_url")),
                    )
                })?;
                let image = require_object(image, &format!("{path}.image_url"))?;
                match image.get("url") {
                    Some(Value::String(url)) if !url.is_empty() => {}
                    Some(other) => {
                        return Err(invalid_at(
                            &format!("{path}.image_url.url"),
                            "nonempty string",
                            other,
                        ))
                    }
                    None => {
                        return Err(invalid_request(
                            format!("Invalid input (at {path}.image_url.url)"),
                            Some(&format!("{path}.image_url.url")),
                        ))
                    }
                }
                if let Some(detail) = image.get("detail") {
                    if !detail.is_string() {
                        return Err(invalid_at(
                            &format!("{path}.image_url.detail"),
                            "string",
                            detail,
                        ));
                    }
                }
            }
            "input_audio" => {
                let audio = object.get("input_audio").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {path}.input_audio)"),
                        Some(&format!("{path}.input_audio")),
                    )
                })?;
                let audio = require_object(audio, &format!("{path}.input_audio"))?;
                match audio.get("data") {
                    Some(Value::String(data)) if !data.is_empty() => {}
                    Some(other) => {
                        return Err(invalid_at(
                            &format!("{path}.input_audio.data"),
                            "nonempty string",
                            other,
                        ))
                    }
                    None => {
                        return Err(invalid_request(
                            format!("Invalid input (at {path}.input_audio.data)"),
                            Some(&format!("{path}.input_audio.data")),
                        ))
                    }
                }
                if let Some(format) = audio.get("format") {
                    if !format.is_string() {
                        return Err(invalid_at(
                            &format!("{path}.input_audio.format"),
                            "string",
                            format,
                        ));
                    }
                }
            }
            "video_url" => {
                let video = object.get("video_url").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {path}.video_url)"),
                        Some(&format!("{path}.video_url")),
                    )
                })?;
                let video = require_object(video, &format!("{path}.video_url"))?;
                match video.get("url") {
                    Some(Value::String(url)) if !url.is_empty() => {}
                    Some(other) => {
                        return Err(invalid_at(
                            &format!("{path}.video_url.url"),
                            "nonempty string",
                            other,
                        ))
                    }
                    None => {
                        return Err(invalid_request(
                            format!("Invalid input (at {path}.video_url.url)"),
                            Some(&format!("{path}.video_url.url")),
                        ))
                    }
                }
            }
            "file" => {
                let file = object.get("file").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {path}.file)"),
                        Some(&format!("{path}.file")),
                    )
                })?;
                let file = require_object(file, &format!("{path}.file"))?;
                for field in ["filename", "file_data", "file_id", "url", "mime_type"] {
                    if let Some(value) = file.get(field) {
                        if !value.is_string() {
                            return Err(invalid_at(
                                &format!("{path}.file.{field}"),
                                "string",
                                value,
                            ));
                        }
                    }
                }
            }
            "document" => {
                let document = object.get("document").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {path}.document)"),
                        Some(&format!("{path}.document")),
                    )
                })?;
                if !document.is_object() {
                    return Err(invalid_at(&format!("{path}.document"), "object", document));
                }
            }
            _ => {
                return Err(invalid_request(
                    format!("Invalid input (at {path}.type)"),
                    Some(&format!("{path}.type")),
                ));
            }
        }
    }
    Ok(())
}

fn validate_tools(tools: &Value) -> Result<(), ApiError> {
    let items = match tools {
        Value::Array(items) => items,
        other => return Err(invalid_at("tools", "array", other)),
    };
    for (index, tool) in items.iter().enumerate() {
        let path = format!("tools.{index}");
        let object = require_object(tool, &path)?;
        if let Some(kind) = object.get("type") {
            if kind.as_str() != Some("function") {
                return Err(invalid_request(
                    format!("Invalid input: expected \"function\" (at {path}.type)"),
                    Some(&format!("{path}.type")),
                ));
            }
        }
        let function = object.get("function").ok_or_else(|| {
            invalid_request(
                format!("Invalid input (at {path}.function)"),
                Some(&format!("{path}.function")),
            )
        })?;
        let function = require_object(function, &format!("{path}.function"))?;
        match function.get("name") {
            Some(Value::String(name)) if !name.is_empty() => {}
            Some(other) => {
                return Err(invalid_at(
                    &format!("{path}.function.name"),
                    "nonempty string",
                    other,
                ))
            }
            None => {
                return Err(invalid_request(
                    format!("Invalid input (at {path}.function.name)"),
                    Some(&format!("{path}.function.name")),
                ))
            }
        }
        if let Some(description) = function.get("description") {
            if !description.is_string() {
                return Err(invalid_at(
                    &format!("{path}.function.description"),
                    "string",
                    description,
                ));
            }
        }
        if let Some(parameters) = function.get("parameters") {
            if !parameters.is_object() {
                return Err(invalid_at(
                    &format!("{path}.function.parameters"),
                    "object",
                    parameters,
                ));
            }
        }
        if let Some(strict) = function.get("strict") {
            if !strict.is_boolean() {
                return Err(invalid_at(
                    &format!("{path}.function.strict"),
                    "boolean",
                    strict,
                ));
            }
        }
    }
    Ok(())
}

fn validate_tool_choice(choice: &Value) -> Result<(), ApiError> {
    match choice {
        Value::String(value) if matches!(value.as_str(), "auto" | "none" | "required") => Ok(()),
        Value::Object(object) => {
            if let Some(kind) = object.get("type") {
                if !kind.is_string() {
                    return Err(invalid_at("tool_choice.type", "string", kind));
                }
            }
            let function = object.get("function").ok_or_else(|| {
                invalid_request("Invalid input (at tool_choice.function)", Some("tool_choice"))
            })?;
            let function = function.as_object().ok_or_else(|| {
                invalid_request("Invalid input (at tool_choice.function)", Some("tool_choice"))
            })?;
            match function.get("name") {
                Some(Value::String(name)) if !name.is_empty() => Ok(()),
                _ => Err(invalid_request(
                    "Invalid input (at tool_choice.function.name)",
                    Some("tool_choice"),
                )),
            }
        }
        other => Err(invalid_request(
            format!("Invalid input (at tool_choice): expected auto, none, required or a named function, received {other}"),
            Some("tool_choice"),
        )),
    }
}

fn validate_response_format(format: &Value) -> Result<(), ApiError> {
    let object = require_object(format, "response_format")?;
    let kind = match object.get("type") {
        Some(Value::String(kind)) => kind.as_str(),
        Some(other) => return Err(invalid_at("response_format.type", "string", other)),
        None => {
            return Err(invalid_request(
                "Invalid input (at response_format.type)",
                Some("response_format.type"),
            ))
        }
    };
    if !matches!(kind, "text" | "json_object" | "json_schema") {
        return Err(invalid_request(
            format!("Invalid input (at response_format.type): unsupported response_format type `{kind}`"),
            Some("response_format.type"),
        ));
    }
    if kind == "json_schema" {
        if let Some(spec) = object.get("json_schema") {
            let spec = require_object(spec, "response_format.json_schema")?;
            if let Some(name) = spec.get("name") {
                if !name.is_string() {
                    return Err(invalid_at(
                        "response_format.json_schema.name",
                        "string",
                        name,
                    ));
                }
            }
            if let Some(description) = spec.get("description") {
                if !description.is_string() {
                    return Err(invalid_at(
                        "response_format.json_schema.description",
                        "string",
                        description,
                    ));
                }
            }
            if let Some(schema) = spec.get("schema") {
                if !schema.is_object() {
                    return Err(invalid_at(
                        "response_format.json_schema.schema",
                        "object",
                        schema,
                    ));
                }
            }
            if let Some(strict) = spec.get("strict") {
                if !strict.is_boolean() {
                    return Err(invalid_at(
                        "response_format.json_schema.strict",
                        "boolean",
                        strict,
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_messages(messages: &Value) -> Result<(), ApiError> {
    let items = match messages {
        Value::Array(items) => items,
        other => return Err(invalid_at("messages", "array", other)),
    };
    if items.is_empty() {
        return Err(invalid_request(
            "Too small: expected array to have >=1 items (at messages)",
            Some("messages"),
        ));
    }
    for (index, message) in items.iter().enumerate() {
        let path = format!("messages.{index}");
        let object = require_object(message, &path)?;
        match object.get("role") {
            Some(Value::String(role)) if role_of(role).is_some() => {}
            Some(other) => return Err(invalid_at(&format!("{path}.role"), "enum", other)),
            None => {
                return Err(invalid_request(
                    format!("Invalid input (at {path}.role)"),
                    Some(&format!("{path}.role")),
                ))
            }
        }
        if let Some(content) = object.get("content") {
            match content {
                Value::Null | Value::String(_) => {}
                Value::Array(_) => validate_content_parts(content, &format!("{path}.content"))?,
                other => {
                    return Err(invalid_at(
                        &format!("{path}.content"),
                        "string or array",
                        other,
                    ))
                }
            }
        }
        if let Some(calls) = object.get("tool_calls") {
            let calls = match calls {
                Value::Array(calls) => calls,
                other => return Err(invalid_at(&format!("{path}.tool_calls"), "array", other)),
            };
            for (call_index, call) in calls.iter().enumerate() {
                let call_path = format!("{path}.tool_calls.{call_index}");
                let call_object = require_object(call, &call_path)?;
                if let Some(id) = call_object.get("id") {
                    if !id.is_string() {
                        return Err(invalid_at(&format!("{call_path}.id"), "string", id));
                    }
                }
                if let Some(kind) = call_object.get("type") {
                    if !kind.is_string() {
                        return Err(invalid_at(&format!("{call_path}.type"), "string", kind));
                    }
                }
                let function = call_object.get("function").ok_or_else(|| {
                    invalid_request(
                        format!("Invalid input (at {call_path}.function)"),
                        Some(&format!("{call_path}.function")),
                    )
                })?;
                let function = require_object(function, &format!("{call_path}.function"))?;
                match function.get("name") {
                    Some(Value::String(name)) if !name.is_empty() => {}
                    Some(other) => {
                        return Err(invalid_at(
                            &format!("{call_path}.function.name"),
                            "nonempty string",
                            other,
                        ))
                    }
                    None => {
                        return Err(invalid_request(
                            format!("Invalid input (at {call_path}.function.name)"),
                            Some(&format!("{call_path}.function.name")),
                        ))
                    }
                }
                if let Some(arguments) = function.get("arguments") {
                    if !arguments.is_string() {
                        return Err(invalid_at(
                            &format!("{call_path}.function.arguments"),
                            "string",
                            arguments,
                        ));
                    }
                }
            }
        }
        for field in ["tool_call_id", "name"] {
            if let Some(value) = object.get(field) {
                if !value.is_string() {
                    return Err(invalid_at(&format!("{path}.{field}"), "string", value));
                }
            }
        }
    }
    Ok(())
}

fn parse_chat_request(raw: Value) -> Result<Map<String, Value>, ApiError> {
    let stripped = strip_null_fields(raw, NULLABLE_TOP_LEVEL_FIELDS);
    let mut object = match stripped {
        Value::Object(object) => object,
        _ => return Err(invalid_request("Invalid request body.", None)),
    };
    retain_declared(
        &mut object,
        &[
            "model",
            "messages",
            "stream",
            "stream_options",
            "temperature",
            "top_p",
            "max_tokens",
            "max_completion_tokens",
            "max_output_tokens",
            "stop",
            "n",
            "reasoning_effort",
            "reasoning",
            "tools",
            "tool_choice",
            "user",
            "metadata",
            "service_tier",
            "parallel_tool_calls",
            "seed",
            "logit_bias",
            "presence_penalty",
            "frequency_penalty",
            "logprobs",
            "top_logprobs",
            "modalities",
            "audio",
            "prediction",
            "store",
            "web_search_options",
            "functions",
            "function_call",
            "response_format",
            "best_of",
            "suffix",
        ],
    );
    match object.get("model") {
        Some(Value::String(model)) if !model.is_empty() => {}
        Some(other) => return Err(invalid_at("model", "nonempty string", other)),
        None => return Err(invalid_request("Invalid input (at model)", Some("model"))),
    }
    match object.get("messages") {
        Some(messages) => validate_messages(messages)?,
        None => {
            return Err(invalid_request(
                "Invalid input (at messages)",
                Some("messages"),
            ))
        }
    }
    opt_bool(&object, "stream", "stream")?;
    if let Some(options) = object.get("stream_options") {
        let options = require_object(options, "stream_options")?;
        opt_bool(options, "include_usage", "stream_options.include_usage")?;
    }
    for key in [
        "temperature",
        "top_p",
        "max_tokens",
        "max_completion_tokens",
        "max_output_tokens",
        "n",
        "top_logprobs",
        "best_of",
    ] {
        opt_number(&object, key, key)?;
    }
    if let Some(stop) = object.get("stop") {
        match stop {
            Value::String(_) => {}
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    if !item.is_string() {
                        return Err(invalid_at(&format!("stop.{index}"), "string", item));
                    }
                }
            }
            other => return Err(invalid_at("stop", "string or array", other)),
        }
    }
    opt_string(&object, "reasoning_effort", "reasoning_effort")?;
    if let Some(reasoning) = object.get("reasoning") {
        let reasoning = require_object(reasoning, "reasoning")?;
        opt_string(reasoning, "effort", "reasoning.effort")?;
    }
    if let Some(tools) = object.get("tools") {
        validate_tools(tools)?;
    }
    if let Some(choice) = object.get("tool_choice") {
        validate_tool_choice(choice)?;
    }
    for key in ["user", "service_tier", "suffix"] {
        opt_string(&object, key, key)?;
    }
    opt_bool(&object, "parallel_tool_calls", "parallel_tool_calls")?;
    opt_bool(&object, "logprobs", "logprobs")?;
    if let Some(modalities) = object.get("modalities") {
        let items = modalities
            .as_array()
            .ok_or_else(|| invalid_at("modalities", "array", modalities))?;
        for (index, item) in items.iter().enumerate() {
            if !item.is_string() {
                return Err(invalid_at(&format!("modalities.{index}"), "string", item));
            }
        }
    }
    if let Some(store) = object.get("store") {
        if !store.is_boolean() {
            return Err(invalid_at("store", "boolean", store));
        }
    }
    if let Some(functions) = object.get("functions") {
        if !functions.is_array() {
            return Err(invalid_at("functions", "array", functions));
        }
    }
    if let Some(function_call) = object.get("function_call") {
        match function_call {
            Value::String(_) => {}
            Value::Object(object) => match object.get("name") {
                Some(Value::String(name)) if !name.is_empty() => {}
                _ => {
                    return Err(invalid_request(
                        "Invalid input (at function_call.name)",
                        Some("function_call"),
                    ))
                }
            },
            other => return Err(invalid_at("function_call", "string or object", other)),
        }
    }
    if let Some(format) = object.get("response_format") {
        validate_response_format(format)?;
    }
    Ok(object)
}

// ------------------------------------------------------- request translation ---

struct PreparedChatRequest {
    drafts: Vec<MessageMediaDraft>,
    tools: Vec<ToolDefinition>,
    tool_choice: Option<ToolChoice>,
    reasoning: Option<ReasoningRequest>,
    response_format: Option<ResponseFormat>,
    stop: Vec<String>,
}

fn media_part_count(content: Option<&Value>) -> usize {
    match content {
        Some(Value::Array(items)) => items
            .iter()
            .filter(|part| part.get("type").and_then(Value::as_str) != Some("text"))
            .count(),
        _ => 0,
    }
}

fn assert_tool_call_ids(messages: &[Value]) -> Result<(), ApiError> {
    let invalid = messages.iter().any(|message| {
        message.get("role").and_then(Value::as_str) == Some("tool")
            && message
                .get("tool_call_id")
                .and_then(Value::as_str)
                .map(str::is_empty)
                .unwrap_or(true)
    });
    if invalid {
        return Err(invalid_request(
            "Every `role: \"tool\"` message must carry a non-empty `tool_call_id`.",
            Some("messages"),
        ));
    }
    Ok(())
}

fn assert_media_roles(messages: &[Value]) -> Result<(), ApiError> {
    for message in messages {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("user");
        let role = role_of(role).unwrap_or(MessageRole::User);
        assert_media_role(role, media_part_count(message.get("content")), "messages")?;
    }
    Ok(())
}

fn to_tool_definition(tool: &Value) -> Result<ToolDefinition, ApiError> {
    let function = tool
        .get("function")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if function.get("strict").and_then(Value::as_bool) == Some(true) {
        return Err(reject_unsupported(
            "tools.function.strict",
            "the gateway cannot enforce a tool schema",
        ));
    }
    let parameters = function
        .get("parameters")
        .cloned()
        .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
    let definition = ToolDefinition {
        name: function
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        description: function
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string),
        parameters,
    };
    Ok(definition)
}

fn to_tool_choice(choice: Option<&Value>) -> Option<ToolChoice> {
    match choice? {
        Value::String(value) => match value.as_str() {
            "auto" => Some(ToolChoice::Auto),
            "none" => Some(ToolChoice::None),
            "required" => Some(ToolChoice::Required),
            _ => None,
        },
        Value::Object(object) => object
            .get("function")
            .and_then(Value::as_object)
            .and_then(|function| function.get("name"))
            .and_then(Value::as_str)
            .map(|name| ToolChoice::Named(name.to_string())),
        _ => None,
    }
}

fn assert_tool_choice_satisfiable(
    tools: &[ToolDefinition],
    choice: Option<&ToolChoice>,
) -> Result<(), ApiError> {
    let Some(choice) = choice else {
        return Ok(());
    };
    if tools.is_empty() {
        if matches!(choice, ToolChoice::Required | ToolChoice::Named(_)) {
            return Err(invalid_request(
                "`tool_choice` requires a tool call, but the request declared no `tools`.",
                Some("tool_choice"),
            ));
        }
        return Ok(());
    }
    if let ToolChoice::Named(name) = choice {
        if !tools.iter().any(|tool| tool.name == *name) {
            return Err(invalid_request(
                format!("`tool_choice` names unknown tool '{name}'."),
                Some("tool_choice"),
            ));
        }
    }
    Ok(())
}

fn to_response_format(format: Option<&Value>) -> Result<Option<ResponseFormat>, ApiError> {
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
            let spec = object.get("json_schema").and_then(Value::as_object);
            if spec
                .and_then(|spec| spec.get("strict"))
                .and_then(Value::as_bool)
                == Some(true)
            {
                return Err(reject_unsupported(
                    "response_format.json_schema.strict",
                    "the gateway cannot enforce a JSON schema",
                ));
            }
            let name = spec
                .and_then(|spec| spec.get("name"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let schema = spec.and_then(|spec| spec.get("schema")).cloned();
            Ok(Some(ResponseFormat {
                r#type: ResponseFormatType::JsonSchema,
                name,
                schema,
            }))
        }
        Some(_) => Ok(None),
    }
}

fn stop_strings(body: &Map<String, Value>) -> Vec<String> {
    match body.get("stop") {
        Some(Value::String(value)) => vec![value.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

fn prepare_chat_request(body: &Map<String, Value>) -> Result<PreparedChatRequest, ApiError> {
    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    assert_tool_call_ids(&messages)?;
    assert_honoured_parameters(&Value::Object(body.clone()))?;
    assert_media_roles(&messages)?;
    let n = body.get("n").and_then(Value::as_f64);
    assert_single_completion(n)?;

    let tools = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(to_tool_definition)
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    let tool_choice = to_tool_choice(body.get("tool_choice"));
    assert_tool_choice_satisfiable(&tools, tool_choice.as_ref())?;

    let mut reasoning = reasoning_from_effort(
        body.get("reasoning_effort").and_then(Value::as_str),
        "reasoning_effort",
    )?;
    if reasoning.is_none() {
        if let Some(effort) = body
            .get("reasoning")
            .and_then(Value::as_object)
            .and_then(|reasoning| reasoning.get("effort"))
            .and_then(Value::as_str)
        {
            reasoning = reasoning_from_effort(Some(effort), "reasoning.effort")?;
        }
    }
    let response_format = to_response_format(body.get("response_format"))?;
    let stop = normalise_stop_sequences(stop_strings(body), "stop")?;
    let drafts = messages
        .iter()
        .map(to_internal_message_draft)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PreparedChatRequest {
        drafts,
        tools,
        tool_choice,
        reasoning,
        response_format,
        stop,
    })
}

fn string_field(record: &Map<String, Value>, key: &str) -> Option<String> {
    record
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn with_name(mut source: MediaSource, name: Option<String>) -> MediaSource {
    if let Some(name) = name {
        source.name = Some(name);
    }
    source
}

fn file_source(file: &Map<String, Value>) -> Result<MediaSource, ApiError> {
    let name = file
        .get("filename")
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(data) = file
        .get("file_data")
        .and_then(Value::as_str)
        .filter(|data| !data.is_empty())
    {
        let source = if is_data_uri(data) {
            MediaSource {
                data_uri: Some(data.to_string()),
                ..Default::default()
            }
        } else if let Some(mime) = file.get("mime_type").and_then(Value::as_str) {
            MediaSource {
                base64: Some(data.to_string()),
                mime: Some(mime.to_string()),
                ..Default::default()
            }
        } else {
            MediaSource {
                base64: Some(data.to_string()),
                ..Default::default()
            }
        };
        return Ok(with_name(source, name));
    }
    if let Some(url) = file
        .get("url")
        .and_then(Value::as_str)
        .filter(|url| !url.is_empty())
    {
        return Ok(with_name(
            media_source_from_url(url, MediaSource::default()),
            name,
        ));
    }
    if file
        .get("file_id")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.is_empty())
    {
        return Err(ApiError::bad_request(
            "`file_id` references are not supported: send `file_data` as a base64 payload or a data URI.",
        )
        .with_code("unsupported_file_reference")
        .with_param("messages"));
    }
    Err(invalid_request(
        "A `file` content part must include `file_data` or `url`.",
        Some("messages"),
    ))
}

fn document_source(document: &Map<String, Value>) -> Result<MediaSource, ApiError> {
    let source = document
        .get("source")
        .and_then(Value::as_object)
        .unwrap_or(document);
    let mime = string_field(source, "mime_type")
        .or_else(|| string_field(source, "mime"))
        .or_else(|| string_field(source, "media_type"));
    let name = string_field(source, "filename").or_else(|| string_field(source, "name"));
    let data = string_field(source, "data")
        .or_else(|| string_field(source, "base64"))
        .or_else(|| string_field(source, "file_data"));
    let url = string_field(source, "url");
    let path = string_field(source, "path");
    let file_id = string_field(source, "file_id");

    if let Some(data) = data {
        let source = if is_data_uri(&data) {
            MediaSource {
                data_uri: Some(data),
                ..Default::default()
            }
        } else {
            MediaSource {
                base64: Some(data),
                mime: mime.clone(),
                ..Default::default()
            }
        };
        return Ok(with_name(source, name));
    }
    if let Some(url) = url {
        let mut extra = MediaSource::default();
        if let Some(mime) = mime {
            extra.mime = Some(mime);
        }
        return Ok(with_name(media_source_from_url(&url, extra), name));
    }
    if let Some(path) = path {
        return Ok(with_name(
            MediaSource {
                path: Some(path),
                mime,
                ..Default::default()
            },
            name,
        ));
    }
    if file_id.is_some() {
        return Err(ApiError::bad_request(
            "`file_id` references are not supported: send the document as base64 `data`, a data URI, or `url`.",
        )
        .with_code("unsupported_file_reference")
        .with_param("messages"));
    }
    Err(invalid_request(
        "A `document` content part must include `url`, base64 `data`, or `path`.",
        Some("messages"),
    ))
}

fn to_internal_message_draft(message: &Value) -> Result<MessageMediaDraft, ApiError> {
    let object = message.as_object().cloned().unwrap_or_default();
    let role = role_of(object.get("role").and_then(Value::as_str).unwrap_or("user"))
        .unwrap_or(MessageRole::User);
    let mut texts: Vec<String> = Vec::new();
    let mut sources: Vec<MediaSource> = Vec::new();

    match object.get("content") {
        Some(Value::String(text)) => texts.push(text.clone()),
        Some(Value::Array(parts)) => {
            for part in parts {
                let part_object = part.as_object().cloned().unwrap_or_default();
                let kind = part_object
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                match kind {
                    "text" => {
                        if let Some(text) = part_object.get("text").and_then(Value::as_str) {
                            texts.push(text.to_string());
                        }
                    }
                    "image_url" => {
                        let image = part_object.get("image_url").and_then(Value::as_object);
                        let detail = image
                            .and_then(|image| image.get("detail"))
                            .and_then(Value::as_str);
                        assert_image_detail_auto(detail, "image_url.detail", "messages")?;
                        let url = image
                            .and_then(|image| image.get("url"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        sources.push(media_source_from_url(url, MediaSource::default()));
                    }
                    "video_url" => {
                        let url = part_object
                            .get("video_url")
                            .and_then(Value::as_object)
                            .and_then(|video| video.get("url"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        sources.push(media_source_from_url(url, MediaSource::default()));
                    }
                    "input_audio" => {
                        let audio = part_object.get("input_audio").and_then(Value::as_object);
                        let data = audio
                            .and_then(|audio| audio.get("data"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let format = audio
                            .and_then(|audio| audio.get("format"))
                            .and_then(Value::as_str);
                        sources.push(MediaSource {
                            base64: Some(data.to_string()),
                            mime: Some(audio_mime(format)),
                            ..Default::default()
                        });
                    }
                    "file" => {
                        let file = part_object
                            .get("file")
                            .and_then(Value::as_object)
                            .cloned()
                            .unwrap_or_default();
                        sources.push(file_source(&file)?);
                    }
                    "document" => {
                        let document = part_object
                            .get("document")
                            .and_then(Value::as_object)
                            .cloned()
                            .unwrap_or_default();
                        sources.push(document_source(&document)?);
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }

    let text = texts
        .into_iter()
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let mut internal = InternalMessage {
        role,
        text,
        ..Default::default()
    };
    if role == MessageRole::Assistant {
        let calls = object
            .get("tool_calls")
            .and_then(Value::as_array)
            .map(|calls| {
                calls
                    .iter()
                    .filter_map(|call| {
                        let call = call.as_object()?;
                        let function = call.get("function").and_then(Value::as_object)?;
                        let name = function.get("name").and_then(Value::as_str)?.to_string();
                        let id = call
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.is_empty())
                            .map(str::to_string)
                            .unwrap_or_else(|| {
                                let generated = uuid::Uuid::new_v4().simple().to_string();
                                format!("call_{}", &generated[..24])
                            });
                        let arguments = function
                            .get("arguments")
                            .and_then(Value::as_str)
                            .filter(|arguments| !arguments.is_empty())
                            .map(str::to_string)
                            .unwrap_or_else(|| "{}".to_string());
                        Some(ToolCall {
                            id,
                            name,
                            arguments,
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !calls.is_empty() {
            internal.tool_calls = Some(calls);
        }
    }
    if role == MessageRole::Tool {
        if let Some(id) = object.get("tool_call_id").and_then(Value::as_str) {
            internal.tool_call_id = Some(id.to_string());
        }
        if let Some(name) = object.get("name").and_then(Value::as_str) {
            internal.name = Some(name.to_string());
        }
    }
    Ok(MessageMediaDraft {
        message: internal,
        sources,
    })
}

async fn build_request(
    body: &Map<String, Value>,
    prepared: PreparedChatRequest,
    meta: &RequestMeta,
    resolved: &crate::upstream::models::ResolvedModel,
    ctx: &AppContext,
    signal: Option<crate::CancelToken>,
) -> Result<InternalRequest, ApiError> {
    let PreparedChatRequest {
        mut drafts,
        tools,
        tool_choice,
        reasoning,
        response_format,
        stop,
    } = prepared;
    let budget = create_media_budget(MediaBudgetLimits::new(
        ctx.config.max_attachments,
        ctx.config.max_attachment_bytes,
    ));
    let metrics = ctx.metrics.clone();
    let on_omit: OmitCallback = Arc::new(move |omission| {
        record_attachment_omission(&metrics, omission);
        Ok(())
    });
    let options = MessageMediaOptions {
        signal,
        budget,
        field: "messages".to_string(),
        on_omit: Some(on_omit),
        resolver: None,
    };
    let messages = resolve_message_media(&mut drafts, &ctx.config, options).await?;
    let messages: Vec<InternalMessage> = messages
        .into_iter()
        .filter(has_renderable_content)
        .collect();
    if messages.is_empty() {
        return Err(invalid_request(
            "At least one message must carry text, media or a tool call.",
            Some("messages"),
        ));
    }

    let mut internal = InternalRequest {
        surface: crate::types::Surface::OpenAiChat,
        model: resolved.canonical.clone(),
        messages,
        stream: body.get("stream").and_then(Value::as_bool) == Some(true),
        tools,
        ..Default::default()
    };
    if let Some(variant) = &resolved.variant {
        internal.variant = Some(variant.clone());
    }
    internal.tool_choice = tool_choice;
    internal.reasoning = reasoning;
    internal.response_format = response_format;
    if let Some(value) = body.get("temperature").and_then(Value::as_f64) {
        internal.temperature = Some(value);
    }
    if let Some(value) = body.get("top_p").and_then(Value::as_f64) {
        internal.top_p = Some(value);
    }
    if let Some(value) = body.get("service_tier").and_then(Value::as_str) {
        internal.service_tier = Some(value.to_string());
    }
    let max_tokens = body
        .get("max_completion_tokens")
        .and_then(Value::as_f64)
        .or_else(|| body.get("max_tokens").and_then(Value::as_f64));
    if let Some(value) = max_tokens {
        internal.max_tokens = Some(value as u64);
    }
    if !stop.is_empty() {
        internal.stop = Some(stop);
    }
    if let Some(value) = body.get("parallel_tool_calls").and_then(Value::as_bool) {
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
    Ok(internal)
}

// ------------------------------------------------------------- route handler ---

async fn handle_chat(ctx: Arc<AppContext>, request: Request) -> Result<Response, ApiError> {
    let meta = RequestMeta::from_request(&request);
    let disconnect = meta
        .disconnect
        .as_ref()
        .map(|events| create_disconnect_signal(events.clone()));
    let caller_signal = disconnect.as_ref().map(|signal| signal.signal());
    let raw = crate::adapter::openai::shared::read_json_body(request, ctx.config.body_limit_bytes)
        .await?;
    let body = parse_chat_request(raw)?;
    let prepared = prepare_chat_request(&body)?;
    let unapplied = unapplied_parameters(&Value::Object(body.clone()));
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let resolved = ctx.models.resolve(&model).await?;
    let internal = build_request(
        &body,
        prepared,
        &meta,
        &resolved,
        &ctx,
        caller_signal.clone(),
    )
    .await?;
    let stream = body.get("stream").and_then(Value::as_bool) == Some(true);
    let include_usage = body
        .get("stream_options")
        .and_then(Value::as_object)
        .and_then(|options| options.get("include_usage"))
        .and_then(Value::as_bool)
        == Some(true);
    let stop = internal.stop.clone().unwrap_or_default();

    if !stream {
        let options = CompletionOptions {
            signal: caller_signal.clone(),
            request_id: Some(meta.request_id.clone()),
            key_fingerprint: Some(meta.key_fingerprint.clone()),
            ..Default::default()
        };
        let collected = ctx.completion.collect(internal.clone(), options).await?;
        if collected.finish_reason == FinishReason::Error {
            return Err(failed_turn_error());
        }
        let text = truncate_at_stop_sequences(&collected.text, &stop);
        let mut collected = collected;
        collected.text = text;
        return Ok(json_response(
            200,
            &chat_completion_body(&collected, ctx.config.reasoning_field, &unapplied, &stop),
        ));
    }

    stream_chat(
        ctx,
        internal,
        meta,
        caller_signal,
        ChatStreamOptions {
            include_usage,
            unapplied,
            stop,
        },
    )
    .await
}

async fn chat_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    match handle_chat(ctx, request).await {
        Ok(response) => response,
        Err(error) => error_response(&error),
    }
}

/// Register the chat-completions route on the shared router.
pub fn register_openai_chat_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>> {
    router.route("/v1/chat/completions", post(chat_handler))
}

// --------------------------------------------------------- non-streaming out ---

fn message_payload(collected: &CollectedCompletion, field: ReasoningField) -> Value {
    let calls: Vec<Value> = collected
        .calls
        .iter()
        .map(|call| {
            json!({
                "id": call.id,
                "type": "function",
                "function": { "name": call.name, "arguments": call.arguments },
            })
        })
        .collect();
    let content = if !collected.text.is_empty() {
        Value::String(collected.text.clone())
    } else if !calls.is_empty() {
        Value::Null
    } else {
        Value::String(String::new())
    };
    let mut message = Map::new();
    message.insert("role".to_string(), json!("assistant"));
    message.insert("content".to_string(), content);
    message.insert("refusal".to_string(), Value::Null);
    if !calls.is_empty() {
        message.insert("tool_calls".to_string(), Value::Array(calls));
    }
    if collected.reasoning_enabled && !collected.reasoning.is_empty() {
        message.insert("reasoning_content".to_string(), json!(collected.reasoning));
        if field == ReasoningField::Both {
            message.insert("reasoning".to_string(), json!(collected.reasoning));
        }
    }
    Value::Object(message)
}

fn chat_completion_body(
    collected: &CollectedCompletion,
    field: ReasoningField,
    unapplied: &[&str],
    stop: &[String],
) -> Value {
    json!({
        "id": format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
        "object": "chat.completion",
        "created": unix_seconds(),
        "model": collected.model,
        "choices": [{
            "index": 0,
            "message": message_payload(collected, field),
            "finish_reason": map_finish_reason(collected.finish_reason),
        }],
        "usage": openai_usage(&collected.usage),
        "x_opencode": open_code_extension(collected, unapplied, stop),
    })
}

// ------------------------------------------------------------- streaming out ---

struct ChatStreamOptions {
    include_usage: bool,
    unapplied: Vec<&'static str>,
    stop: Vec<String>,
}

struct ChatStreamState {
    id: String,
    created: u64,
    model: String,
    include_usage: bool,
    unapplied: Vec<&'static str>,
    stop: Vec<String>,
    reasoning_field: ReasoningField,
    expose_native_tools: bool,
    native_tool_event_name: String,
    stop_filter: StopFilter,
    started: bool,
    finish_reason: FinishReason,
    failure: Option<ApiError>,
    usage: Usage,
    saw_usage: bool,
    cost: Option<f64>,
    tool_index: u32,
    text_length: usize,
    reasoning_length: usize,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
}

impl ChatStreamState {
    fn base(&self) -> Map<String, Value> {
        let mut base = Map::new();
        base.insert("id".to_string(), json!(self.id));
        base.insert("object".to_string(), json!("chat.completion.chunk"));
        base.insert("created".to_string(), json!(self.created));
        base.insert("model".to_string(), json!(self.model));
        base
    }

    fn chunk(&self) -> Map<String, Value> {
        let mut chunk = self.base();
        if self.include_usage {
            chunk.insert("usage".to_string(), Value::Null);
        }
        chunk
    }

    fn ensure(&mut self, writer: &SseWriter) {
        if self.started {
            return;
        }
        self.started = true;
        writer.open();
        let mut frame = self.chunk();
        frame.insert(
            "choices".to_string(),
            json!([{ "index": 0, "delta": { "role": "assistant", "content": "" }, "finish_reason": null }]),
        );
        writer.frame_json(&Value::Object(frame), None);
    }

    fn send_chunk(&mut self, writer: &SseWriter, delta: Value) {
        self.ensure(writer);
        let mut frame = self.chunk();
        frame.insert(
            "choices".to_string(),
            json!([{ "index": 0, "delta": delta, "finish_reason": null }]),
        );
        writer.frame_json(&Value::Object(frame), None);
    }

    fn error_metadata(
        &self,
        event_usage: Option<Usage>,
        event_cost: Option<f64>,
    ) -> OpenAiErrorMetadata {
        let usage = event_usage.or(if self.saw_usage {
            Some(self.usage)
        } else {
            None
        });
        let cost = completion_cost(event_cost).or(completion_cost(self.cost));
        OpenAiErrorMetadata { usage, cost }
    }
}

async fn stream_chat(
    ctx: Arc<AppContext>,
    internal: InternalRequest,
    meta: RequestMeta,
    caller_signal: Option<crate::CancelToken>,
    options: ChatStreamOptions,
) -> Result<Response, ApiError> {
    let (writer, transport, body) = create_sse(&ctx);
    let run_signal = combine_stream_signal(caller_signal.as_ref(), &writer);
    let completion_options = CompletionOptions {
        signal: Some(run_signal),
        request_id: Some(meta.request_id.clone()),
        key_fingerprint: Some(meta.key_fingerprint.clone()),
        ..Default::default()
    };
    let mut stream = ctx.completion.run(internal.clone(), completion_options);

    // Pull events until the stream is committed or fails before any head. A
    // leading `usage` event does not open the writer, mirroring the oracle.
    let mut prefix: Vec<CompletionEvent> = Vec::new();
    loop {
        match stream.next().await {
            Some(CompletionEvent::Error { error, .. }) => {
                drop(stream);
                return Err(error);
            }
            Some(event @ CompletionEvent::Usage { .. }) => prefix.push(event),
            Some(event) => {
                prefix.push(event);
                break;
            }
            None => break,
        }
    }

    let response = commit_sse(&writer, &transport, body);
    let guard = ActiveStreamGuard::acquire(&ctx.metrics, "openai.chat");
    let state = ChatStreamState {
        id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
        created: unix_seconds(),
        model: internal.model.clone(),
        include_usage: options.include_usage,
        unapplied: options.unapplied,
        stop: options.stop.clone(),
        reasoning_field: ctx.config.reasoning_field,
        expose_native_tools: ctx.config.expose_native_tools,
        native_tool_event_name: ctx.config.native_tool_event_name.clone(),
        stop_filter: StopFilter::new(options.stop.iter().cloned()),
        started: false,
        finish_reason: FinishReason::Stop,
        failure: None,
        usage: EMPTY_USAGE,
        saw_usage: false,
        cost: None,
        tool_index: 0,
        text_length: 0,
        reasoning_length: 0,
        fallback_from: None,
        fallback_attempts: None,
    };
    tokio::spawn(async move {
        let _guard = guard;
        run_chat_stream(ctx, internal, state, writer, prefix, stream).await;
    });
    Ok(response)
}

async fn run_chat_stream(
    ctx: Arc<AppContext>,
    internal: InternalRequest,
    mut state: ChatStreamState,
    writer: SseWriter,
    prefix: Vec<CompletionEvent>,
    mut stream: EventStream,
) {
    let _ = &ctx;
    let _ = &internal;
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
                fallback_from,
                fallback_attempts,
                ..
            } => {
                state.fallback_from = fallback_from;
                state.fallback_attempts = fallback_attempts;
                state.ensure(&writer);
            }
            CompletionEvent::TextDelta { text, .. } => {
                let released = state.stop_filter.push(&text);
                state.text_length += utf16_len(&text);
                if !released.is_empty() {
                    state.send_chunk(&writer, json!({ "content": released }));
                }
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > state.text_length {
                    let delta = utf16_suffix(&text, state.text_length);
                    state.text_length = utf16_len(&text);
                    let released = state.stop_filter.push(&delta);
                    if !released.is_empty() {
                        state.send_chunk(&writer, json!({ "content": released }));
                    }
                }
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                state.reasoning_length += utf16_len(&text);
                let mut delta = Map::new();
                delta.insert("reasoning_content".to_string(), json!(text));
                if state.reasoning_field == ReasoningField::Both {
                    delta.insert("reasoning".to_string(), json!(text));
                }
                state.send_chunk(&writer, Value::Object(delta));
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                if utf16_len(&text) > state.reasoning_length {
                    let summary = utf16_suffix(&text, state.reasoning_length);
                    state.reasoning_length = utf16_len(&text);
                    let mut delta = Map::new();
                    delta.insert("reasoning_content".to_string(), json!(summary));
                    if state.reasoning_field == ReasoningField::Both {
                        delta.insert("reasoning".to_string(), json!(summary));
                    }
                    state.send_chunk(&writer, Value::Object(delta));
                }
            }
            CompletionEvent::ToolCalls { calls } => {
                if !calls.is_empty() {
                    state.ensure(&writer);
                    for call in calls {
                        let index = state.tool_index;
                        state.tool_index += 1;
                        let tool_call = json!({
                            "index": index,
                            "id": call.id,
                            "type": "function",
                            "function": { "name": call.name, "arguments": call.arguments },
                        });
                        let mut frame = state.chunk();
                        frame.insert(
                            "choices".to_string(),
                            json!([{ "index": 0, "delta": { "tool_calls": [tool_call] }, "finish_reason": null }]),
                        );
                        writer.frame_json(&Value::Object(frame), None);
                    }
                }
            }
            CompletionEvent::NativeTool { activity } => {
                if state.expose_native_tools {
                    state.ensure(&writer);
                    let value = json!({ "type": "opencode.tool_call", "activity": activity });
                    writer.frame_json(&value, Some(&state.native_tool_event_name));
                }
            }
            CompletionEvent::Usage { usage } => {
                state.usage = usage;
                state.saw_usage = true;
            }
            CompletionEvent::End {
                finish_reason,
                usage,
                cost,
                ..
            } => {
                state.finish_reason = finish_reason;
                if finish_reason == FinishReason::Error {
                    state.failure = Some(failed_turn_error());
                }
                state.usage = usage;
                state.saw_usage = true;
                state.cost = completion_cost(cost);
            }
            CompletionEvent::Error { error, usage, cost } => {
                let tail = state.stop_filter.finish();
                if !tail.is_empty() {
                    state.send_chunk(&writer, json!({ "content": tail }));
                }
                let metadata = state.error_metadata(usage, cost);
                let frame = openai_error_frame(&error, &metadata);
                writer.frame_json(&frame, None);
                drop(stream);
                writer.close();
                return;
            }
        }
        writer.drain().await;
    }

    let tail = state.stop_filter.finish();
    if !tail.is_empty() {
        state.send_chunk(&writer, json!({ "content": tail }));
    }

    if let Some(failure) = state.failure.take() {
        let metadata = state.error_metadata(None, None);
        let frame = openai_error_frame(&failure, &metadata);
        writer.frame_json(&frame, None);
        writer.close();
        return;
    }

    state.ensure(&writer);
    let extension = stream_open_code_extension(
        &state.unapplied,
        state.cost,
        &state.stop,
        state.finish_reason,
        state.fallback_from.as_deref(),
        state.fallback_attempts,
    );
    let mut finish = state.chunk();
    finish.insert(
        "choices".to_string(),
        json!([{ "index": 0, "delta": {}, "finish_reason": map_finish_reason(state.finish_reason) }]),
    );
    if let Some(extension) = extension {
        finish.insert("x_opencode".to_string(), extension);
    }
    writer.frame_json(&Value::Object(finish), None);
    if state.include_usage {
        let mut usage_frame = state.base();
        usage_frame.insert("choices".to_string(), json!([]));
        usage_frame.insert("usage".to_string(), openai_usage(&state.usage));
        writer.frame_json(&Value::Object(usage_frame), None);
    }
    writer.frame("[DONE]", None);
    writer.close();
}
