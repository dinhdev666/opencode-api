//! OpenAI-compatible legacy completions surface (`POST /v1/completions`).
//!
//! Port of `src/adapter/openai/completions.ts`: one prompt, `n: 1`, no `echo`,
//! `text_completion` buffered bodies and SSE frames.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

use crate::adapter::common::request::strip_null_fields;
use crate::adapter::common::stop::{
    normalise_stop_sequences, truncate_at_stop_sequences, StopFilter,
};
use crate::adapter::openai::shared::{
    assert_honoured_parameters, assert_single_completion, commit_sse, completion_cost, create_sse,
    error_response_with_log, failed_turn_error, invalid_request, json_response, map_finish_reason,
    open_code_extension, openai_error_frame, openai_usage, retain_declared,
    stream_open_code_extension, unapplied_parameters, unix_seconds, utf16_len, utf16_suffix,
    OpenAiErrorMetadata, RequestMeta,
};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::http::disconnect::{create_disconnect_signal, DisconnectSignal};
use crate::http::sse::{combine_stream_signal, ActiveStreamGuard, SseWriter};
use crate::types::{
    CollectedCompletion, CompletionEvent, FinishReason, InternalMessage, InternalRequest,
    MessageRole, Surface, Usage, EMPTY_USAGE,
};
use crate::upstream::completion::{CompletionOptions, EventStream};

const SURFACE: &str = "openai.completions";

const NULLABLE_TOP_LEVEL_FIELDS: &[&str] = &[
    "stream",
    "stream_options",
    "temperature",
    "top_p",
    "max_tokens",
    "stop",
    "n",
    "service_tier",
    "user",
    "presence_penalty",
    "frequency_penalty",
    "seed",
    "logit_bias",
    "echo",
    "logprobs",
    "top_logprobs",
    "best_of",
    "suffix",
    "modalities",
    "audio",
    "prediction",
    "store",
    "web_search_options",
    "functions",
    "function_call",
];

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

fn invalid_at(param: &str, expected: &str, value: &Value) -> ApiError {
    invalid_request(
        format!(
            "Invalid input: expected {expected}, received {} (at {param})",
            actual_type(value)
        ),
        Some(param),
    )
}

fn invalid_missing(param: &str, expected: &str) -> ApiError {
    invalid_request(
        format!("Invalid input: expected {expected}, received undefined (at {param})"),
        Some(param),
    )
}

fn invalid_min_str(param: &str) -> ApiError {
    invalid_request(
        format!("Too small: expected string to have >=1 characters (at {param})"),
        Some(param),
    )
}

fn invalid_root(param: &str) -> ApiError {
    invalid_request(format!("Invalid input (at {param})"), Some(param))
}

fn opt_string(
    object: &Map<String, Value>,
    key: &str,
    param: &str,
) -> Result<Option<String>, ApiError> {
    match object.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(value) => Err(invalid_at(param, "string", value)),
    }
}

fn opt_bool(object: &Map<String, Value>, key: &str, param: &str) -> Result<Option<bool>, ApiError> {
    match object.get(key) {
        None => Ok(None),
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
        None => Ok(None),
        Some(Value::Number(number)) => Ok(number.as_f64()),
        Some(value) => Err(invalid_at(param, "number", value)),
    }
}

fn parse_completion_request(raw: Option<Value>) -> Result<Map<String, Value>, ApiError> {
    let absent = raw.is_none();
    let stripped = raw
        .map(|value| strip_null_fields(value, NULLABLE_TOP_LEVEL_FIELDS))
        .unwrap_or(Value::Null);
    let mut object = match stripped {
        Value::Object(object) => object,
        other => {
            let actual = if absent {
                "undefined"
            } else {
                actual_type(&other)
            };
            return Err(invalid_request(
                format!("Invalid input: expected object, received {actual}"),
                None,
            ));
        }
    };
    retain_declared(
        &mut object,
        &[
            "model",
            "prompt",
            "n",
            "stream",
            "stream_options",
            "max_tokens",
            "temperature",
            "top_p",
            "service_tier",
            "stop",
            "user",
            "presence_penalty",
            "frequency_penalty",
            "seed",
            "logit_bias",
            "echo",
            "logprobs",
            "top_logprobs",
            "best_of",
            "suffix",
            "modalities",
            "audio",
            "prediction",
            "store",
            "web_search_options",
            "functions",
            "function_call",
        ],
    );
    match object.get("model") {
        Some(Value::String(model)) if model.is_empty() => return Err(invalid_min_str("model")),
        Some(Value::String(_)) => {}
        Some(other) => return Err(invalid_at("model", "string", other)),
        None => return Err(invalid_missing("model", "string")),
    }
    match object.get("prompt") {
        Some(Value::String(_)) => {}
        Some(Value::Array(items)) if items.iter().all(Value::is_string) => {}
        _ => return Err(invalid_root("prompt")),
    }
    for key in [
        "n",
        "max_tokens",
        "temperature",
        "top_p",
        "top_logprobs",
        "best_of",
    ] {
        opt_number(&object, key, key)?;
    }
    opt_bool(&object, "stream", "stream")?;
    if let Some(options) = object.get("stream_options") {
        let options = options
            .as_object()
            .ok_or_else(|| invalid_at("stream_options", "object", options))?;
        opt_bool(options, "include_usage", "stream_options.include_usage")?;
    }
    for key in ["service_tier", "user", "suffix"] {
        opt_string(&object, key, key)?;
    }
    if let Some(stop) = object.get("stop") {
        let valid = match stop {
            Value::String(_) => true,
            Value::Array(items) => items.iter().all(Value::is_string),
            _ => false,
        };
        if !valid {
            return Err(invalid_root("stop"));
        }
    }
    opt_bool(&object, "echo", "echo")?;
    if let Some(logprobs) = object.get("logprobs") {
        if !(logprobs.is_boolean() || logprobs.is_number()) {
            return Err(invalid_root("logprobs"));
        }
    }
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
                Some(Value::String(name)) if name.is_empty() => {
                    return Err(invalid_min_str("function_call.name"));
                }
                Some(Value::String(_)) => {}
                _ => return Err(invalid_root("function_call")),
            },
            _ => return Err(invalid_root("function_call")),
        }
    }
    Ok(object)
}

fn prompt_text_of(body: &Map<String, Value>) -> Result<String, ApiError> {
    let text = match body.get("prompt") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(items)) => items
            .first()
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        _ => String::new(),
    };
    if text.trim().is_empty() {
        return Err(invalid_request(
            "`prompt` must contain at least one non-empty string.",
            Some("prompt"),
        ));
    }
    Ok(text)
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

fn build_request(
    body: &Map<String, Value>,
    resolved: &crate::upstream::models::ResolvedModel,
    text: String,
    stop: Vec<String>,
    meta: &RequestMeta,
) -> InternalRequest {
    let mut internal = InternalRequest {
        surface: Surface::OpenAiCompletions,
        model: resolved.canonical.clone(),
        messages: vec![InternalMessage {
            role: MessageRole::User,
            text,
            ..Default::default()
        }],
        stream: body.get("stream").and_then(Value::as_bool) == Some(true),
        tools: Vec::new(),
        ..Default::default()
    };
    if let Some(variant) = &resolved.variant {
        internal.variant = Some(variant.clone());
    }
    if let Some(value) = body.get("temperature").and_then(Value::as_f64) {
        internal.temperature = Some(value);
    }
    if let Some(value) = body.get("top_p").and_then(Value::as_f64) {
        internal.top_p = Some(value);
    }
    if let Some(value) = body.get("max_tokens").and_then(Value::as_f64) {
        internal.max_tokens = Some(value as u64);
    }
    if let Some(value) = body.get("service_tier").and_then(Value::as_str) {
        internal.service_tier = Some(value.to_string());
    }
    if !stop.is_empty() {
        internal.stop = Some(stop);
    }
    if let Some(value) = meta.header("x-conversation-id") {
        internal.conversation_key = Some(value);
    }
    if let Some(value) = meta.header("x-opencode-agent") {
        internal.agent = Some(value);
    }
    internal
}

// --------------------------------------------------------------- route handler ---

async fn handle_completions(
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
        .await?;
    let body = parse_completion_request(raw)?;
    let value = Value::Object(body.clone());
    assert_honoured_parameters(&value)?;
    let unapplied = unapplied_parameters(&value);
    if body.get("echo").and_then(Value::as_bool) == Some(true) {
        return Err(
            ApiError::bad_request("`echo` is not supported by this gateway.")
                .with_code("unsupported_parameter")
                .with_param("echo"),
        );
    }
    assert_single_completion(body.get("n").and_then(Value::as_f64))?;
    if let Some(Value::Array(items)) = body.get("prompt") {
        if items.len() > 1 {
            return Err(ApiError::bad_request(
                "An array `prompt` must contain exactly one element: this gateway produces one completion per request.",
            )
            .with_code("unsupported_parameter")
            .with_param("prompt"));
        }
    }
    let prompt_text = prompt_text_of(&body)?;
    let stop = normalise_stop_sequences(stop_strings(&body), "stop")?;
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let resolved = ctx.models.resolve(&model).await?;
    let internal = build_request(&body, &resolved, prompt_text, stop, &meta);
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
        let mut collected = collected;
        collected.text = truncate_at_stop_sequences(&collected.text, &stop);
        return Ok(json_response(
            200,
            &completion_body(&collected, &unapplied, &stop),
        ));
    }

    stream_completion(
        ctx,
        internal,
        meta,
        caller_signal,
        disconnect,
        CompletionStreamOptions {
            include_usage,
            unapplied,
            stop,
        },
    )
    .await
}

async fn completions_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_completions(ctx.clone(), request, meta.clone()).await {
        Ok(response) => response,
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/completions", &error),
    }
}

/// Register the legacy completions route on the shared router.
pub fn register_openai_completion_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/completions", post(completions_handler))
}

// --------------------------------------------------------- non-streaming out ---

fn completion_body(collected: &CollectedCompletion, unapplied: &[&str], stop: &[String]) -> Value {
    json!({
        "id": format!("cmpl-{}", uuid::Uuid::new_v4().simple()),
        "object": "text_completion",
        "created": unix_seconds(),
        "model": collected.model,
        "choices": [{
            "text": collected.text,
            "index": 0,
            "logprobs": null,
            "finish_reason": map_finish_reason(collected.finish_reason),
        }],
        "usage": openai_usage(&collected.usage),
        "x_opencode": open_code_extension(collected, unapplied, stop),
    })
}

// ------------------------------------------------------------- streaming out ---

struct CompletionStreamOptions {
    include_usage: bool,
    unapplied: Vec<&'static str>,
    stop: Vec<String>,
}

struct CompletionStreamState {
    id: String,
    created: u64,
    model: String,
    include_usage: bool,
    unapplied: Vec<&'static str>,
    stop: Vec<String>,
    stop_filter: StopFilter,
    started: bool,
    finish_reason: FinishReason,
    failure: Option<ApiError>,
    usage: Usage,
    saw_usage: bool,
    cost: Option<f64>,
    text_length: usize,
    fallback_from: Option<String>,
    fallback_attempts: Option<u32>,
}

impl CompletionStreamState {
    fn base(&self) -> Map<String, Value> {
        let mut base = Map::new();
        base.insert("id".to_string(), json!(self.id));
        base.insert("object".to_string(), json!("text_completion"));
        base.insert("created".to_string(), json!(self.created));
        base.insert("model".to_string(), json!(self.model));
        base
    }

    fn ensure(&mut self, writer: &SseWriter) {
        if !self.started {
            self.started = true;
            writer.open();
        }
    }

    fn chunk(&self, text: &str, reason: Option<&str>) -> Map<String, Value> {
        let mut chunk = self.base();
        chunk.insert(
            "choices".to_string(),
            json!([{ "text": text, "index": 0, "logprobs": null, "finish_reason": reason }]),
        );
        if self.include_usage {
            chunk.insert("usage".to_string(), Value::Null);
        }
        chunk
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

async fn stream_completion(
    ctx: Arc<AppContext>,
    internal: InternalRequest,
    meta: RequestMeta,
    caller_signal: Option<crate::CancelToken>,
    disconnect: Option<DisconnectSignal>,
    options: CompletionStreamOptions,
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
    let mut prefix: Vec<CompletionEvent> = Vec::new();
    let mut pre_filter = StopFilter::new(options.stop.iter().cloned());
    let mut pre_text_length = 0usize;
    let mut pre_failure: Option<ApiError> = None;
    loop {
        let event = match stream.next().await {
            Some(event) => event,
            None => {
                let tail = pre_filter.finish();
                if !tail.is_empty() {
                    break;
                }
                if let Some(error) = pre_failure {
                    drop(stream);
                    return Err(error);
                }
                break;
            }
        };
        if let CompletionEvent::Error { error, .. } = &event {
            let error = error.clone();
            drop(stream);
            return Err(error);
        }
        let mut trigger = false;
        match &event {
            CompletionEvent::Start { .. } => trigger = true,
            CompletionEvent::TextDelta { text, .. } => {
                let released = pre_filter.push(text);
                pre_text_length += utf16_len(text);
                trigger = !released.is_empty();
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(text) > pre_text_length {
                    let delta = utf16_suffix(text, pre_text_length);
                    pre_text_length = utf16_len(text);
                    let released = pre_filter.push(&delta);
                    trigger = !released.is_empty();
                }
            }
            CompletionEvent::End {
                finish_reason: FinishReason::Error,
                ..
            } if pre_failure.is_none() => {
                pre_failure = Some(failed_turn_error());
            }
            _ => {}
        }
        prefix.push(event);
        if trigger {
            break;
        }
    }
    let response = commit_sse(&writer, &transport, body);
    let guard = ActiveStreamGuard::acquire(&ctx.metrics, SURFACE);
    let state = CompletionStreamState {
        id: format!("cmpl-{}", uuid::Uuid::new_v4().simple()),
        created: unix_seconds(),
        model: internal.model.clone(),
        include_usage: options.include_usage,
        unapplied: options.unapplied,
        stop: options.stop.clone(),
        stop_filter: StopFilter::new(options.stop.iter().cloned()),
        started: false,
        finish_reason: FinishReason::Stop,
        failure: None,
        usage: EMPTY_USAGE,
        saw_usage: false,
        cost: None,
        text_length: 0,
        fallback_from: None,
        fallback_attempts: None,
    };
    tokio::spawn(async move {
        let _guard = guard;
        // Keep the lifecycle listener subscribed until the stream task ends.
        let _disconnect = disconnect;
        run_completion_stream(ctx, internal, state, writer, prefix, stream).await;
    });
    Ok(response)
}

async fn run_completion_stream(
    ctx: Arc<AppContext>,
    internal: InternalRequest,
    mut state: CompletionStreamState,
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
                    state.ensure(&writer);
                    writer.frame_json(&Value::Object(state.chunk(&released, None)), None);
                }
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > state.text_length {
                    let delta = utf16_suffix(&text, state.text_length);
                    state.text_length = utf16_len(&text);
                    let released = state.stop_filter.push(&delta);
                    if !released.is_empty() {
                        state.ensure(&writer);
                        writer.frame_json(&Value::Object(state.chunk(&released, None)), None);
                    }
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
                if finish_reason != FinishReason::Error || state.saw_usage || usage != EMPTY_USAGE {
                    state.saw_usage = true;
                }
                state.cost = completion_cost(cost);
            }
            CompletionEvent::Error { error, usage, cost } => {
                let tail = state.stop_filter.finish();
                if !tail.is_empty() {
                    state.ensure(&writer);
                    writer.frame_json(&Value::Object(state.chunk(&tail, None)), None);
                }
                let metadata = state.error_metadata(usage, cost);
                let frame = openai_error_frame(&error, &metadata);
                writer.frame_json(&frame, None);
                drop(stream);
                writer.close();
                return;
            }
            _ => {}
        }
        writer.drain().await;
    }

    let tail = state.stop_filter.finish();
    if !tail.is_empty() {
        state.ensure(&writer);
        writer.frame_json(&Value::Object(state.chunk(&tail, None)), None);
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
    let reason = map_finish_reason(state.finish_reason);
    let mut terminal = state.chunk("", Some(reason));
    if let Some(extension) = extension {
        terminal.insert("x_opencode".to_string(), extension);
    }
    writer.frame_json(&Value::Object(terminal), None);
    if state.include_usage {
        let mut usage_frame = state.base();
        usage_frame.insert("choices".to_string(), json!([]));
        usage_frame.insert("usage".to_string(), openai_usage(&state.usage));
        writer.frame_json(&Value::Object(usage_frame), None);
    }
    writer.frame("[DONE]", None);
    writer.close();
}
