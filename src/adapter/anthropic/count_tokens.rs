//! Anthropic token-counting surface: `POST /v1/messages/count_tokens`.
//!
//! Port of `src/adapter/anthropic/countTokens.ts`. The count is a documented
//! mixed estimate over the same rendered prompt `/v1/messages` would send; no
//! completion is ever executed.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use serde_json::{json, Map, Value};

use crate::adapter::anthropic::messages::{
    estimate_media_token_breakdown, parse_anthropic_count_tokens_body, to_internal_request,
    unapplied_generation_knobs, ToInternalOptions,
};
use crate::adapter::openai::shared::{json_response, read_json_body, RequestMeta};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::media::resolve::{create_media_budget, MediaBudgetLimits};
use crate::upstream::completion::estimate_prompt_tokens;

const ROUTE: &str = "/v1/messages/count_tokens";

async fn handle_count_tokens(
    ctx: Arc<AppContext>,
    request: Request,
    _meta: RequestMeta,
) -> Result<Response, ApiError> {
    let raw = read_json_body(request, ctx.config.body_limit_bytes).await?;
    let body = parse_anthropic_count_tokens_body(raw)?;
    // Unknown models must still fail with 404 even though nothing is executed.
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let resolved = ctx.models.resolve(&model).await?;

    let mut options = ToInternalOptions::new(&ctx, resolved.canonical.clone());
    options.variant = resolved.variant.clone();
    options.resolve_media = false;
    let internal = to_internal_request(&body, &options).await?;

    // Inline media still costs prompt tokens even though it is never downloaded
    // here; the estimate claims the same attachment-count budget the real turn
    // gets so a block past `maxAttachments` is omitted from the charge exactly
    // as `/v1/messages` omits its bytes.
    let media = estimate_media_token_breakdown(
        &body,
        create_media_budget(MediaBudgetLimits::new(
            ctx.config.max_attachments,
            ctx.config.max_attachment_bytes,
        )),
    );

    let unapplied = unapplied_generation_knobs(&internal);
    let prompt_tokens = estimate_prompt_tokens(&internal)?;
    let input_tokens = prompt_tokens.saturating_add(media.tokens).max(1);

    let mut extension = Map::new();
    extension.insert("estimated".to_string(), json!(true));
    extension.insert(
        "method".to_string(),
        json!(if media.tokens > 0 {
            "mixed+media"
        } else {
            "mixed"
        }),
    );
    if media.items > 0 {
        let mut breakdown = Map::new();
        breakdown.insert("prompt".to_string(), json!(prompt_tokens));
        breakdown.insert("image".to_string(), json!(media.breakdown.image));
        breakdown.insert("document".to_string(), json!(media.breakdown.document));
        breakdown.insert("audio".to_string(), json!(media.breakdown.audio));
        breakdown.insert("video".to_string(), json!(media.breakdown.video));
        breakdown.insert("media".to_string(), json!(media.tokens));
        breakdown.insert("total".to_string(), json!(input_tokens));
        extension.insert("breakdown".to_string(), Value::Object(breakdown));
    }
    if !unapplied.is_empty() {
        extension.insert("unapplied".to_string(), json!(unapplied));
    }

    let payload = json!({
        "input_tokens": input_tokens,
        "x_opencode": Value::Object(extension),
    });
    Ok(json_response(200, &payload))
}

async fn count_tokens_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_count_tokens(ctx.clone(), request, meta.clone()).await {
        Ok(response) => response,
        Err(error) => {
            crate::adapter::openai::shared::log_error(&ctx, &meta, ROUTE, &error);
            crate::adapter::anthropic::messages::anthropic_error_response(&error)
        }
    }
}

/// Register the token-counting route on the shared router.
pub fn register_anthropic_count_token_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route(ROUTE, post(count_tokens_handler))
}
