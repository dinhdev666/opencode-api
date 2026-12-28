//! Prometheus scrape endpoint (`GET /metrics`).

use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use serde_json::json;

use super::{json_response, text_response};
use crate::context::AppContext;
use crate::metrics::Metrics;

/// Register the scrape route. Authentication and rate limiting are handled by
/// the shared middleware before this runs.
pub fn register_metrics_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>> {
    router.route("/metrics", get(metrics_handler))
}

async fn metrics_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    if !ctx.config.metrics_enabled {
        return json_response(
            404,
            &json!({
                "error": {
                    "message": "Metrics are disabled.",
                    "type": "invalid_request_error",
                    "code": "metrics_disabled",
                    "param": null,
                }
            }),
        );
    }
    text_response(200, Metrics::content_type(), ctx.metrics.render())
}
