//! OpenAI Responses token-counting surface: `POST /v1/responses/input_tokens`.
//!
//! Shares request parsing and input planning with `/v1/responses`; never calls
//! the upstream completion runner and never fetches media.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use serde_json::{json, Map, Value};

use crate::adapter::openai::responses::{
    estimate_responses_input_tokens, estimate_responses_media_tokens, parse_responses_request,
    plan_responses_input, validate_responses_state_fields, ResponsesInput,
};
use crate::adapter::openai::shared::{
    error_response_with_log, json_response, read_json_body, RequestMeta,
};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::media::resolve::{assert_encoded_source_valid, create_media_budget, MediaBudgetLimits};

async fn handle_input_tokens(ctx: Arc<AppContext>, request: Request) -> Result<Response, ApiError> {
    let raw = read_json_body(request, ctx.config.body_limit_bytes)
        .await?
        .unwrap_or(Value::Null);
    let body = parse_responses_request(raw)?;
    validate_responses_state_fields(&body, false)?;
    let plan = match &body.input {
        ResponsesInput::Items(items) => Some(plan_responses_input(items)?),
        ResponsesInput::Text(_) => None,
    };
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    ctx.models.resolve(&model).await?;

    if let Some(plan) = &plan {
        let validation_budget = create_media_budget(MediaBudgetLimits::new(
            ctx.config.max_attachments,
            ctx.config.max_attachment_bytes,
        ));
        let limit_bytes = ctx
            .config
            .max_attachment_bytes
            .min(validation_budget.max_bytes);
        'drafts: for draft in &plan.drafts {
            for source in &draft.sources {
                if !validation_budget.claim_slot() {
                    break 'drafts;
                }
                if let Err(error) = assert_encoded_source_valid(source, "input", limit_bytes) {
                    validation_budget.release_slot();
                    return Err(error);
                }
            }
        }
    }

    let prompt_tokens = estimate_responses_input_tokens(&body)?;
    let budget = create_media_budget(MediaBudgetLimits::new(
        ctx.config.max_attachments,
        ctx.config.max_attachment_bytes,
    ));
    let media = estimate_responses_media_tokens(&body, &budget);
    let input_tokens = prompt_tokens + media.tokens;
    let mut x_opencode = Map::new();
    x_opencode.insert("estimated".to_string(), json!(true));
    x_opencode.insert(
        "method".to_string(),
        json!(if media.tokens > 0 {
            "mixed+media"
        } else {
            "mixed"
        }),
    );
    if media.items > 0 {
        x_opencode.insert(
            "breakdown".to_string(),
            json!({
                "prompt": prompt_tokens,
                "image": media.breakdown.image,
                "document": media.breakdown.document,
                "audio": media.breakdown.audio,
                "video": media.breakdown.video,
                "media": media.tokens,
                "total": input_tokens,
            }),
        );
    }
    let payload = json!({
        "object": "response.input_tokens",
        "input_tokens": input_tokens,
        "x_opencode": Value::Object(x_opencode),
    });
    Ok(json_response(200, &payload))
}

async fn input_tokens_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_input_tokens(ctx.clone(), request).await {
        Ok(response) => response,
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/responses/input_tokens", &error),
    }
}

/// Register the input-token counting route on the shared router.
pub fn register_openai_input_token_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/responses/input_tokens", post(input_tokens_handler))
}
