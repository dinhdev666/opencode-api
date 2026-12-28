//! Per-request connection deadlines.
//!
//! Port of `src/http/timeout.ts`. Two different bounds protect two phases:
//! 1. the body deadline bounds *receipt* of the request body, is armed before
//!    authentication (so a rejected dribbler is still cut off) and is cleared
//!    once the body is complete;
//! 2. the buffered-request timeout applies after the parsed body is known, only
//!    for buffered requests; streaming requests stay unbounded.
//!
//! The concrete transport is injected through [`ConnectionControl`] so Task 18
//! can wire a hyper/axum connection without making this module depend on it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::CancelToken;

/// Minimal connection operations the timeout guards need.
pub trait ConnectionControl: Send + Sync {
    /// True once the current request body has been received in full.
    fn body_complete(&self) -> bool;
    /// Force-close the underlying connection (destroy the socket).
    fn destroy(&self);
}

/// Callback-backed [`ConnectionControl`] for server wiring and tests.
pub struct ConnectionGuard {
    body_complete: Arc<AtomicBool>,
    destroy: Arc<dyn Fn() + Send + Sync>,
}

impl ConnectionGuard {
    /// Build a guard from a completion flag and a destroy callback.
    pub fn new(body_complete: Arc<AtomicBool>, destroy: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            body_complete,
            destroy: Arc::new(destroy),
        }
    }

    /// Build a guard whose `destroy()` cancels `token` and closes the connection
    /// task watching that token.
    pub fn from_token(body_complete: Arc<AtomicBool>, token: CancelToken) -> Self {
        Self::new(body_complete, move || token.cancel())
    }

    /// Mark whether the body for the current request has been received in full.
    pub fn set_body_complete(&self, complete: bool) {
        self.body_complete.store(complete, Ordering::SeqCst);
    }
}

impl ConnectionControl for ConnectionGuard {
    fn body_complete(&self) -> bool {
        self.body_complete.load(Ordering::SeqCst)
    }

    fn destroy(&self) {
        (self.destroy)();
    }
}

/// True when the parsed request body asks for a streamed response.
pub fn is_streaming_body(body: Option<&Value>) -> bool {
    matches!(
        body,
        Some(Value::Object(map)) if map.get("stream") == Some(&Value::Bool(true))
    )
}

/// Socket timeout for one request in milliseconds; `0` means unbounded.
pub fn request_timeout_for(config: &Config, body: Option<&Value>) -> u64 {
    if is_streaming_body(body) {
        0
    } else {
        config.upstream_request_timeout_ms
    }
}

struct TimeoutInner {
    body_deadline: Mutex<Option<JoinHandle<()>>>,
    request_timeout: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for TimeoutInner {
    fn drop(&mut self) {
        // The request timeout belongs to the response lifetime: dropping the
        // per-request state disarms it so a long-lived keep-alive socket is not
        // destroyed later by a finished request. The body deadline deliberately
        // is NOT aborted here: a rejected request whose body is still arriving
        // must keep its dribble bound after its request state is dropped.
        if let Ok(mut slot) = self.request_timeout.lock() {
            if let Some(handle) = slot.take() {
                handle.abort();
            }
        }
    }
}

/// Per-request timeout state. Clones share the same timers.
#[derive(Clone)]
pub struct RequestTimeoutState {
    inner: Arc<TimeoutInner>,
}

impl Default for RequestTimeoutState {
    fn default() -> Self {
        Self::new()
    }
}

fn lock_handle(
    mutex: &Mutex<Option<JoinHandle<()>>>,
) -> std::sync::MutexGuard<'_, Option<JoinHandle<()>>> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

fn armed(slot: &Option<JoinHandle<()>>) -> bool {
    slot.as_ref().is_some_and(|handle| !handle.is_finished())
}

impl RequestTimeoutState {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(TimeoutInner {
                body_deadline: Mutex::new(None),
                request_timeout: Mutex::new(None),
            }),
        }
    }

    /// Arm the wall-clock body deadline. Re-arming an already-armed state is a
    /// no-op so the budget is never extended. `0` disables the bound.
    pub fn arm_body_deadline(
        &self,
        connection: Arc<dyn ConnectionControl>,
        body_timeout_ms: u64,
    ) -> bool {
        if body_timeout_ms == 0 {
            return false;
        }
        let mut slot = lock_handle(&self.inner.body_deadline);
        if armed(&slot) {
            return false;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return false;
        };
        let task = runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(body_timeout_ms)).await;
            // Complete-ness is checked at fire time: a rejected request may
            // still hold a reused keep-alive socket whose body did arrive.
            if !connection.body_complete() {
                connection.destroy();
            }
        });
        *slot = Some(task);
        true
    }

    /// Disarm the body deadline (the body is complete or the request is over).
    pub fn clear_body_deadline(&self) {
        if let Some(handle) = lock_handle(&self.inner.body_deadline).take() {
            handle.abort();
        }
    }

    /// True while a body deadline timer is still pending.
    pub fn body_deadline_armed(&self) -> bool {
        armed(&lock_handle(&self.inner.body_deadline))
    }

    /// Response-close hook. A complete body disarms the deadline; an incomplete
    /// rejected body keeps it armed so the dribbler is still reclaimed. The
    /// buffered request timeout always ends with the response.
    pub fn on_response_close(&self, connection: &dyn ConnectionControl) {
        if connection.body_complete() {
            self.clear_body_deadline();
        }
        self.clear_request_timeout();
    }

    /// Apply the buffered-request timeout, returning the applied milliseconds
    /// (`0` means unbounded/streaming).
    pub fn apply_request_timeout(
        &self,
        connection: Arc<dyn ConnectionControl>,
        config: &Config,
        body: Option<&Value>,
    ) -> u64 {
        self.apply_request_timeout_ms(connection, request_timeout_for(config, body))
    }

    /// Apply an explicit request timeout in milliseconds; `0` clears the bound.
    pub fn apply_request_timeout_ms(
        &self,
        connection: Arc<dyn ConnectionControl>,
        timeout_ms: u64,
    ) -> u64 {
        self.clear_request_timeout();
        if timeout_ms == 0 {
            return 0;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return timeout_ms;
        };
        let task = runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
            connection.destroy();
        });
        *lock_handle(&self.inner.request_timeout) = Some(task);
        timeout_ms
    }

    /// Disarm the buffered-request timeout.
    pub fn clear_request_timeout(&self) {
        if let Some(handle) = lock_handle(&self.inner.request_timeout).take() {
            handle.abort();
        }
    }

    /// True while a buffered-request timeout is still pending.
    pub fn request_timeout_armed(&self) -> bool {
        armed(&lock_handle(&self.inner.request_timeout))
    }
}
