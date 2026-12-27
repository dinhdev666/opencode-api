//! Small internal helper keeping the SSE response construction out of `shared`.

use std::sync::Arc;

use axum::body::Body;
use axum::http::header::CONTENT_TYPE;
use axum::http::HeaderValue;
use axum::response::Response;

use crate::http::sse::{ChannelSseTransport, SseBodyStream};

/// Build the HTTP response from the head a [`SseWriter`](crate::http::sse::SseWriter)
/// recorded in the transport. Called after `writer.head()`.
pub fn open_sse_response(transport: &Arc<ChannelSseTransport>, body: SseBodyStream) -> Response {
    if let Some(head) = transport.take_head() {
        let mut builder = Response::builder().status(head.status);
        for (name, value) in head.headers.iter() {
            builder = builder.header(name, value);
        }
        return builder
            .body(Body::from_stream(body))
            .unwrap_or_else(|_| Response::new(Body::empty()));
    }
    Response::builder()
        .status(200)
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream; charset=utf-8"),
        )
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}
