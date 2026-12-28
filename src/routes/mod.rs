//! Gateway route modules: probes, Prometheus scrape, operational admin routes.
//!
//! Surface adapter routes live in `crate::adapter::{openai,anthropic}` and are
//! registered directly by the server assembly.

pub mod admin;
pub mod health;
pub mod metrics;

use axum::body::Body;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::Value;

use crate::context::AppContext;
use crate::errors::ApiError;
use crate::http::rate_limit::was_auth_rate_limited;
use crate::http::{AppErrorRenderer, ErrorRenderContext, RenderedError};
use crate::logger::LogFields;

/// JSON response with the gateway's documented content type.
pub(crate) fn json_response(status: u16, body: &Value) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Response::builder()
        .status(status)
        .header("content-type", "application/json; charset=utf-8")
        .body(Body::from(serde_json::to_vec(body).unwrap_or_default()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Text response with an explicit content type (the Prometheus scrape).
pub(crate) fn text_response(status: u16, content_type: &str, body: String) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

/// Convert a rendered gateway error into an HTTP response.
pub(crate) fn rendered_response(rendered: RenderedError) -> Response {
    let status = StatusCode::from_u16(rendered.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = Response::new(Body::from(rendered.body_bytes()));
    *response.status_mut() = status;
    *response.headers_mut() = rendered.headers;
    response
}

/// Log a route-generated rejection with the gateway's documented vocabulary.
pub(crate) fn log_request_error(
    log: &crate::logger::Logger,
    request_id: &str,
    method: &str,
    route: &str,
    error: &ApiError,
) {
    if error.status >= 500 {
        log.error(
            LogFields::new()
                .string("reqId", request_id.to_string())
                .err(error)
                .string("code", error.code.clone()),
            "request failed",
        );
    } else if error.status == 401 || was_auth_rate_limited(error) {
        log.warn(
            LogFields::new()
                .string("reqId", request_id.to_string())
                .string("requestId", request_id.to_string())
                .string("method", method.to_string())
                .string("route", route.to_string()),
            if error.status == 401 {
                "request rejected: authentication failed"
            } else {
                "request rejected: authentication throttled"
            },
        );
    } else {
        log.debug(
            LogFields::new()
                .string("reqId", request_id.to_string())
                .string("code", error.code.clone())
                .string("message", error.message.clone()),
            "request rejected",
        );
    }
}

/// Render a fallible admin/route error through the shared error contract.
pub(crate) fn route_error_response(
    ctx: &AppContext,
    request_id: &str,
    method: &str,
    route: &str,
    headers: &HeaderMap,
    error: &ApiError,
) -> Response {
    log_request_error(&ctx.log, request_id, method, route, error);
    let render_ctx = ErrorRenderContext::new(method, route, request_id)
        .with_matched_route(route)
        .with_request_headers(headers.clone());
    let rendered = AppErrorRenderer::from_config(&ctx.config).render_api_error(error, &render_ctx);
    rendered_response(rendered)
}
