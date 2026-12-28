//! OpenAI-compatible model listing surface.
//!
//! Port of `src/adapter/openai/models.ts`: the OpenCode catalogue in the OpenAI
//! model shape plus the gateway's extension fields.

#![allow(clippy::result_large_err)]

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};

use crate::adapter::common::reasoning::{
    nearest_by_effort, normalise_effort, DEFAULT_VARIANT, EFFORT_ORDER,
};
use crate::adapter::openai::shared::{
    error_response_with_log, json_response, unix_seconds, RequestMeta,
};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::types::opencode::ModelInfo;

fn released_seconds(released: i64, now: u64) -> u64 {
    if released <= 0 {
        return now;
    }
    let released = released as u64;
    if released > 100_000_000_000 {
        released / 1000
    } else {
        released
    }
}

fn default_effort(efforts: &[&'static str]) -> Option<&'static str> {
    nearest_by_effort(efforts, |effort| *effort, "medium").copied()
}

/// Render one catalogue record in the OpenAI model shape.
pub fn model_entry(info: &ModelInfo, now: u64) -> Value {
    let mut normalised: BTreeSet<&'static str> = BTreeSet::new();
    for variant in &info.variants {
        if variant.id.is_empty() || variant.id == DEFAULT_VARIANT {
            continue;
        }
        if let Some(effort) = normalise_effort(&variant.id) {
            if effort != "none" {
                normalised.insert(effort);
            }
        }
    }
    let supported = !normalised.is_empty();
    let efforts: Vec<&'static str> = if supported {
        EFFORT_ORDER
            .iter()
            .copied()
            .filter(|effort| normalised.contains(effort))
            .collect()
    } else {
        Vec::new()
    };
    let default_effort = if supported {
        default_effort(&efforts)
    } else {
        None
    };

    json!({
        "id": format!("{}/{}", info.provider_id, info.model_id),
        "object": "model",
        "created": released_seconds(info.time.released, now),
        "owned_by": info.provider_id,
        "name": info.name,
        "context_length": info.limit.context,
        "max_output_tokens": info.limit.output,
        "capabilities": {
            "tools": info.capabilities.tools,
            "input": info.capabilities.input,
            "output": info.capabilities.output,
            "temperature": info.capabilities.temperature.unwrap_or(true),
        },
        "reasoning": {
            "supported": supported,
            "efforts": efforts,
            "default_effort": default_effort,
        },
        "status": info.status,
        "enabled": info.enabled,
    })
}

fn model_not_found(id: &str) -> ApiError {
    let label = if id.trim().is_empty() { "unknown" } else { id };
    ApiError::not_found(format!(
        "Model '{label}' was not found. Call GET /v1/models for the list of available models."
    ))
    .with_code("model_not_found")
    .with_param("model")
}

async fn lookup_model(ctx: &AppContext, raw_id: &str) -> Result<Value, ApiError> {
    let id = raw_id.trim();
    if id.is_empty() {
        return Err(model_not_found(raw_id));
    }
    match ctx.models.resolve(id).await {
        Ok(resolved) => match resolved.info {
            Some(info) => Ok(model_entry(&info, unix_seconds())),
            None => Err(model_not_found(id)),
        },
        Err(error) if error.status == 404 => Err(model_not_found(id)),
        Err(error) if error.code == "model_disabled" => match ctx.models.find(id).await? {
            Some(info) => Ok(model_entry(&info, unix_seconds())),
            None => Err(model_not_found(id)),
        },
        Err(error) => Err(error),
    }
}

fn is_refresh_flag(value: Option<&str>) -> bool {
    let Some(value) = value else {
        return false;
    };
    let token = value.trim().to_lowercase();
    matches!(token.as_str(), "1" | "true" | "yes")
}

fn refresh_flag(query: Option<&str>) -> bool {
    let Some(query) = query else {
        return false;
    };
    let mut result = false;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        if key == "refresh" {
            result = is_refresh_flag(Some(&value));
        }
    }
    result
}

async fn list_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    let query = request.uri().query().map(str::to_string);
    match list_models(ctx.clone(), query.as_deref()).await {
        Ok(response) => response,
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/models", &error),
    }
}

async fn list_models(ctx: Arc<AppContext>, query: Option<&str>) -> Result<Response, ApiError> {
    let force = refresh_flag(query);
    let catalog = ctx.models.catalog(force).await?;
    let now = unix_seconds();
    let mut data: Vec<Value> = catalog
        .models
        .iter()
        .map(|info| model_entry(info, now))
        .collect();
    data.sort_by(|left, right| {
        let left = left.get("id").and_then(Value::as_str).unwrap_or("");
        let right = right.get("id").and_then(Value::as_str).unwrap_or("");
        left.cmp(right)
    });
    let payload = json!({ "object": "list", "data": data });
    Ok(json_response(200, &payload))
}

async fn single_handler(
    State(ctx): State<Arc<AppContext>>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let meta = RequestMeta::from_request(&request);
    match lookup_model(&ctx, &id).await {
        Ok(entry) => json_response(200, &entry),
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/models/:id", &error),
    }
}

/// Register the model listing routes on the shared router.
///
/// The wildcard serves both `GET /v1/models/{id}` and canonical ids containing
/// a slash (`GET /v1/models/opencode/big-pickle`).
pub fn register_openai_model_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>> {
    router
        .route("/v1/models", get(list_handler))
        .route("/v1/models/{*id}", get(single_handler))
}
