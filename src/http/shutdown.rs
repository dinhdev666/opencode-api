//! Bounded process shutdown.
//!
//! Port of `src/http/shutdown.ts`. Closing the HTTP server is raced against the
//! drain deadline; when the deadline expires every remaining connection
//! (including hijacked/SSE streams) is force-closed, and the stop hooks run
//! anyway in the fixed order events -> sessions -> terminal upstream shutdown.
//! A failing hook is logged and never prevents the later hooks from running.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::http::drain::DrainController;
use crate::logger::{LogFields, Logger};
use crate::upstream::{EventHub, SessionStore, UpstreamProcess};

/// Default drain deadline; also the default of `Config.drain_ms`.
pub const DEFAULT_DRAIN_MS: u64 = 10_000;

/// The HTTP server surface shutdown needs.
#[async_trait]
pub trait ShutdownServer: Send + Sync {
    /// Stop accepting new connections and wait for in-flight requests.
    async fn close(&self) -> Result<(), String>;
    /// Force-close every remaining connection, including hijacked/SSE streams.
    fn close_all_connections(&self);
}

#[async_trait]
pub trait ShutdownEvents: Send + Sync {
    async fn stop(&self) -> Result<(), String>;
}

#[async_trait]
pub trait ShutdownSessions: Send + Sync {
    async fn stop(&self) -> Result<(), String>;
}

#[async_trait]
pub trait ShutdownUpstream: Send + Sync {
    /// Non-terminal stop used by the admin restart path.
    async fn stop(&self) -> Result<(), String>;
    /// Terminal shutdown; defaults to `stop()` when a stub has no distinct path.
    async fn shutdown(&self) -> Result<(), String> {
        self.stop().await
    }
}

/// Drain controller surface (`DrainController` satisfies it).
pub trait ShutdownDrain: Send + Sync {
    fn start(&self) -> Result<(), String>;
}

/// Everything shutdown stops, plus the one-shot completion guard.
#[derive(Clone)]
pub struct ShutdownDeps {
    pub log: Logger,
    pub events: Arc<dyn ShutdownEvents>,
    pub sessions: Arc<dyn ShutdownSessions>,
    pub upstream: Arc<dyn ShutdownUpstream>,
    pub drain: Option<Arc<dyn ShutdownDrain>>,
    completed: Arc<AtomicBool>,
}

impl ShutdownDeps {
    pub fn new(
        log: Logger,
        events: Arc<dyn ShutdownEvents>,
        sessions: Arc<dyn ShutdownSessions>,
        upstream: Arc<dyn ShutdownUpstream>,
    ) -> Self {
        Self {
            log,
            events,
            sessions,
            upstream,
            drain: None,
            completed: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_drain(mut self, drain: Arc<dyn ShutdownDrain>) -> Self {
        self.drain = Some(drain);
        self
    }

    /// Build the production stop hooks from the shared application context:
    /// event hub, session store, terminal upstream shutdown and drain mode.
    pub fn from_context(ctx: &crate::context::AppContext) -> Self {
        Self::new(
            ctx.log.clone(),
            Arc::new(ctx.events.clone()),
            Arc::new(ctx.sessions.clone()),
            Arc::new(ctx.upstream.clone()),
        )
        .with_drain(Arc::new(ctx.drain.clone()))
    }
}

/// Stop the gateway within `drain_ms`, then stop events, sessions and the
/// upstream process (terminal `shutdown()`, falling back to `stop()`).
pub async fn shutdown<S: ShutdownServer + ?Sized>(deps: &ShutdownDeps, server: &S, drain_ms: u64) {
    if deps.completed.swap(true, Ordering::SeqCst) {
        return;
    }

    let started_at = Instant::now();
    deps.log.info(
        LogFields::new().unsigned("drainMs", drain_ms),
        "shutting down",
    );

    start_drain(deps);
    drain_server(server, drain_ms, &deps.log).await;
    stop_hook("events", || deps.events.stop(), &deps.log).await;
    stop_hook("sessions", || deps.sessions.stop(), &deps.log).await;
    stop_hook("upstream", || deps.upstream.shutdown(), &deps.log).await;

    let elapsed_ms = started_at.elapsed().as_millis().min(i64::MAX as u128) as i64;
    deps.log.info(
        LogFields::new().integer("elapsedMs", elapsed_ms),
        "shutdown complete",
    );
}

/// [`shutdown`] with the documented 10 s default drain deadline.
pub async fn shutdown_with_default_drain<S: ShutdownServer + ?Sized>(
    deps: &ShutdownDeps,
    server: &S,
) {
    shutdown(deps, server, DEFAULT_DRAIN_MS).await;
}

fn start_drain(deps: &ShutdownDeps) {
    let Some(drain) = &deps.drain else {
        return;
    };
    if let Err(err) = drain.start() {
        deps.log.warn(
            LogFields::new().string("err", err),
            "starting drain mode failed",
        );
    }
}

async fn drain_server<S: ShutdownServer + ?Sized>(server: &S, drain_ms: u64, log: &Logger) {
    let closing = server.close();
    tokio::pin!(closing);
    let deadline = tokio::time::sleep(Duration::from_millis(drain_ms));
    tokio::pin!(deadline);
    tokio::select! {
        biased;
        result = &mut closing => {
            if let Err(err) = result {
                log.warn(
                    LogFields::new().string("err", err),
                    "closing the HTTP server failed",
                );
            }
        }
        _ = &mut deadline => {
            log.warn(
                LogFields::new().unsigned("drainMs", drain_ms),
                "drain deadline reached; force-closing remaining connections",
            );
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                server.close_all_connections();
            }));
        }
    }
}

async fn stop_hook<F, Fut>(name: &str, action: F, log: &Logger)
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    if let Err(err) = action().await {
        log.warn(
            LogFields::new().string("hook", name).string("err", err),
            "shutdown hook failed",
        );
    }
}

#[async_trait]
impl ShutdownEvents for EventHub {
    async fn stop(&self) -> Result<(), String> {
        EventHub::stop(self).await;
        Ok(())
    }
}

#[async_trait]
impl ShutdownSessions for SessionStore {
    async fn stop(&self) -> Result<(), String> {
        SessionStore::stop(self).await;
        Ok(())
    }
}

#[async_trait]
impl ShutdownUpstream for UpstreamProcess {
    async fn stop(&self) -> Result<(), String> {
        UpstreamProcess::stop(self).await;
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), String> {
        UpstreamProcess::shutdown(self).await;
        Ok(())
    }
}

impl ShutdownDrain for DrainController {
    fn start(&self) -> Result<(), String> {
        self.drain();
        Ok(())
    }
}
