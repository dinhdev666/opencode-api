//! Liveness and readiness probes (`/health`, `/ready`, `/healthz`).

use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::{Extension, Router};
use serde_json::json;

use super::json_response;
use crate::context::{AppContext, RequestId};
use crate::logger::LogFields;
use crate::upstream::process::{EndpointSource, UpstreamStatus};
use crate::version::{SERVICE_NAME, VERSION};

static PROCESS_START: OnceLock<Instant> = OnceLock::new();

fn process_start() -> Instant {
    *PROCESS_START.get_or_init(Instant::now)
}

/// Seconds since the gateway process started (rounded like `process.uptime()`).
pub fn uptime_seconds() -> u64 {
    process_start().elapsed().as_secs_f64().round() as u64
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn source_text(source: Option<EndpointSource>) -> serde_json::Value {
    match source {
        Some(source) => serde_json::to_value(source).unwrap_or(serde_json::Value::Null),
        None => serde_json::Value::Null,
    }
}

fn liveness_payload() -> serde_json::Value {
    json!({
        "status": "ok",
        "service": SERVICE_NAME,
        "version": VERSION,
    })
}

fn readiness_error(
    draining: bool,
    upstream_ready: bool,
    has_catalog: bool,
    event_stream_ready: bool,
) -> &'static str {
    if draining {
        return "gateway is draining";
    }
    if !has_catalog {
        return "model catalogue is not cached";
    }
    if !upstream_ready {
        return "upstream endpoint is not ready";
    }
    if !event_stream_ready {
        return "upstream event stream is not connected";
    }
    "gateway is not ready"
}

async fn health_handler(State(ctx): State<std::sync::Arc<AppContext>>) -> Response {
    let status: UpstreamStatus = ctx.upstream.status();
    json_response(
        200,
        &json!({
            "status": "ok",
            "service": SERVICE_NAME,
            "version": VERSION,
            "uptimeSeconds": uptime_seconds(),
            "upstream": {
                "ready": status.ready,
                "source": source_text(status.source),
            },
        }),
    )
}

async fn ready_handler(
    State(ctx): State<std::sync::Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
) -> Response {
    let status = ctx.upstream.status();
    let catalog = ctx.models.cached();
    let event_stream_required = ctx.events.started();
    let event_stream_ready = !event_stream_required || ctx.events.connected();
    let has_usable_catalog = catalog
        .as_ref()
        .is_some_and(|catalog| !catalog.models.is_empty());
    let draining = ctx.drain.draining();
    let ready = !draining && status.ready && has_usable_catalog && event_stream_ready;
    let models_age_ms = catalog
        .as_ref()
        .map(|catalog| (now_ms() - catalog.fetched_at).max(0));
    let models_count = catalog
        .as_ref()
        .map(|catalog| catalog.models.len())
        .unwrap_or(0);

    if !ready {
        ctx.log.debug(
            LogFields::new()
                .string("reqId", request_id.0.clone())
                .boolean("draining", draining)
                .boolean("upstreamReady", status.ready)
                .boolean("hasCatalog", has_usable_catalog)
                .boolean("eventStreamReady", event_stream_ready),
            "readiness probe: cached state is not ready",
        );
        return json_response(
            503,
            &json!({
                "status": "unavailable",
                "service": SERVICE_NAME,
                "version": VERSION,
                "upstream": {
                    "ready": false,
                    "source": source_text(status.source),
                    "url": status.url,
                    "models": models_count,
                    "models_age_ms": models_age_ms,
                    "event_stream": ctx.events.connected(),
                    "error": readiness_error(draining, status.ready, has_usable_catalog, event_stream_ready),
                },
            }),
        );
    }

    json_response(
        200,
        &json!({
            "status": "ready",
            "service": SERVICE_NAME,
            "version": VERSION,
            "upstream": {
                "ready": true,
                "source": source_text(status.source),
                "url": status.url,
                "models": models_count,
                "models_age_ms": models_age_ms,
                "event_stream": ctx.events.connected(),
            },
        }),
    )
}

async fn healthz_handler() -> Response {
    json_response(200, &liveness_payload())
}

/// Register the public probes.
pub fn register_health_routes(
    router: Router<std::sync::Arc<AppContext>>,
) -> Router<std::sync::Arc<AppContext>> {
    router
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/healthz", get(healthz_handler))
}
