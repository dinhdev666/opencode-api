//! OpenAI-compatible embeddings surface.
//!
//! OpenCode exposes chat models only, so the endpoint answers with an explicit
//! `501 not_implemented_error` instead of a confusing 404.

use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use axum::routing::post;
use axum::Router;

use crate::adapter::openai::shared::error_response;
use crate::context::AppContext;
use crate::errors::ApiError;
use crate::logger::LogFields;

async fn embeddings_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    ctx.log.debug(
        LogFields::new().string("surface", "openai.embeddings"),
        "embeddings request rejected: unsupported by OpenCode",
    );
    let error = ApiError::not_implemented(
        "Embeddings are not supported: the OpenCode runtime does not expose an embedding model.",
    )
    .with_code("not_implemented_error");
    error_response(&error)
}

/// Register the embeddings route on the shared router.
pub fn register_openai_embedding_routes(
    router: Router<Arc<AppContext>>,
) -> Router<Arc<AppContext>> {
    router.route("/v1/embeddings", post(embeddings_handler))
}
