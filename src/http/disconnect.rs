//! Client-disconnect detection.
//!
//! Port of `src/http/disconnect.ts`. The request-stream close is not a reliable
//! disconnect signal: in Node it fires as soon as the body has been consumed.
//! The response/socket close is the source; an unfinished response that closes
//! aborts the cancellation token, while a normally finished response ignores the
//! later transport close.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::CancelToken;

/// Events a connection source exposes to [`create_disconnect_signal`].
pub trait DisconnectEvents: Send + Sync {
    /// True once the response finished normally (`writableFinished`).
    fn response_finished(&self) -> bool;
    /// True when the connection/response was already destroyed.
    fn is_destroyed(&self) -> bool;
    /// Subscribe to response/socket close events; returns a listener id.
    fn subscribe_close(&self, listener: Arc<dyn Fn() + Send + Sync>) -> u64;
    /// Remove a close listener.
    fn unsubscribe_close(&self, id: u64);
}

/// Cancellation signal for one inbound request.
///
/// Dropping the signal disposes its listeners, like the TS `dispose()`.
pub struct DisconnectSignal {
    token: CancelToken,
    subscription: Mutex<Option<(Arc<dyn DisconnectEvents>, u64)>>,
    disposed: AtomicBool,
}

impl DisconnectSignal {
    /// Cancellation token cancelled when the caller goes away.
    pub fn signal(&self) -> CancelToken {
        self.token.clone()
    }

    /// True once the client disconnected.
    pub fn is_disconnected(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Remove the listeners attached to the connection source.
    pub fn dispose(&self) {
        if self.disposed.swap(true, Ordering::SeqCst) {
            return;
        }
        let subscription = self
            .subscription
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        if let Some((events, id)) = subscription {
            events.unsubscribe_close(id);
        }
    }
}

impl Drop for DisconnectSignal {
    fn drop(&mut self) {
        self.dispose();
    }
}

/// Create a disconnect signal from a response/socket close source.
pub fn create_disconnect_signal(events: Arc<dyn DisconnectEvents>) -> DisconnectSignal {
    let token = CancelToken::new();
    let listener_token = token.clone();
    let listener_events = Arc::clone(&events);
    let listener: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        // A response that finished normally also closes its socket; only an
        // unfinished response means the caller went away.
        if !listener_events.response_finished() {
            listener_token.cancel();
        }
    });
    let id = events.subscribe_close(listener);
    // Subscribe first and re-check afterwards so a close racing the
    // subscription (either side of it) is always observed.
    if events.is_destroyed() {
        token.cancel();
    }
    DisconnectSignal {
        token,
        subscription: Mutex::new(Some((events, id))),
        disposed: AtomicBool::new(false),
    }
}

struct LifecycleInner {
    response_finished: AtomicBool,
    destroyed: AtomicBool,
    headers_sent: AtomicBool,
    transport_closed: CancelToken,
    listeners: Mutex<HashMap<u64, Arc<dyn Fn() + Send + Sync>>>,
    next_listener_id: AtomicU64,
}

/// A concrete connection lifecycle usable by server wiring and tests.
///
/// The server marks a normal response finished (`mark_response_finished`) and
/// emits either a response close or a transport close. `close_token()` is the
/// raw transport-close signal server tasks can watch; disconnect signals only
/// fire while the response is unfinished.
#[derive(Clone, Default)]
pub struct ConnectionLifecycle {
    inner: Arc<LifecycleInner>,
}

impl Default for LifecycleInner {
    fn default() -> Self {
        Self {
            response_finished: AtomicBool::new(false),
            destroyed: AtomicBool::new(false),
            headers_sent: AtomicBool::new(false),
            transport_closed: CancelToken::new(),
            listeners: Mutex::new(HashMap::new()),
            next_listener_id: AtomicU64::new(1),
        }
    }
}

impl ConnectionLifecycle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mark the response as finished normally.
    pub fn mark_response_finished(&self) {
        self.inner.response_finished.store(true, Ordering::SeqCst);
    }

    /// Record that the transport wrote the response head to the peer.
    pub fn mark_headers_sent(&self) {
        self.inner.headers_sent.store(true, Ordering::SeqCst);
    }

    /// True once the response head was accepted by the transport.
    pub fn headers_sent(&self) -> bool {
        self.inner.headers_sent.load(Ordering::SeqCst)
    }

    /// Notify listeners that the response object closed.
    pub fn emit_response_close(&self) {
        self.notify_listeners();
    }

    /// Mark the transport closed/gone and notify listeners.
    pub fn emit_transport_close(&self) {
        self.inner.destroyed.store(true, Ordering::SeqCst);
        self.inner.transport_closed.cancel();
        self.notify_listeners();
    }

    /// Request-stream close is deliberately ignored; this is a no-op kept for
    /// callers that want to document that fact in a test.
    pub fn emit_request_body_close(&self) {}

    /// Raw transport-close token for connection tasks.
    pub fn close_token(&self) -> CancelToken {
        self.inner.transport_closed.clone()
    }

    fn notify_listeners(&self) {
        let listeners: Vec<Arc<dyn Fn() + Send + Sync>> = self
            .inner
            .listeners
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .values()
            .cloned()
            .collect();
        for listener in listeners {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| listener()));
        }
    }
}

impl DisconnectEvents for ConnectionLifecycle {
    fn response_finished(&self) -> bool {
        self.inner.response_finished.load(Ordering::SeqCst)
    }

    fn is_destroyed(&self) -> bool {
        self.inner.destroyed.load(Ordering::SeqCst)
    }

    fn subscribe_close(&self, listener: Arc<dyn Fn() + Send + Sync>) -> u64 {
        let id = self.inner.next_listener_id.fetch_add(1, Ordering::SeqCst);
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(id, listener);
        id
    }

    fn unsubscribe_close(&self, id: u64) {
        self.inner
            .listeners
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&id);
    }
}
