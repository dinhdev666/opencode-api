//! OpenAI-compatible embeddings surface.
//!
//! OpenCode exposes chat models only, so the endpoint answers with an explicit
//! `501 not_implemented_error` instead of a confusing 404.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::post;
use axum::Router;

use crate::adapter::openai::shared::{error_response_with_log, read_json_body, RequestMeta};
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::logger::LogFields;

async fn handle_embeddings(ctx: Arc<AppContext>, request: Request) -> Result<Response, ApiError> {
    // Fastify parses the body before the route handler runs: malformed, empty
    // or oversized JSON therefore fails with the framework code instead of the
    // endpoint's 501.
    let _body = read_json_body(request, ctx.config.body_limit_bytes).await?;
    ctx.log.debug(
        LogFields::new().string("surface", "openai.embeddings"),
        "embeddings request rejected: unsupported by OpenCode",
    );
    Err(ApiError::not_implemented(
        "Embeddings are not supported: the OpenCode runtime does not expose an embedding model.",
    )
    .with_code("not_implemented_error"))
}

async fn embeddings_handler(State(ctx): State<Arc<AppContext>>, request: Request) -> Response {
    let meta = RequestMeta::from_request(&request);
    match handle_embeddings(ctx.clone(), request).await {
        Ok(response) => response,
        Err(error) => error_response_with_log(&ctx, &meta, "/v1/embeddings", &error),
    }
}

/// Register the embeddings route on the shared router.
pub fn register_openai_embedding_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/embeddings", post(embeddings_handler))
}
