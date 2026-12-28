//! Shared application context passed to every route module.
//!
//! Port of `src/context.ts`: the context is built once at startup and every
//! surface adapter receives it as router state. Task 18 completes the production
//! wiring; adapters only rely on the fields declared here.

use std::sync::Arc;
use std::time::Duration;

use crate::config::Config;
use crate::http::drain::DrainController;
use crate::logger::Logger;
use crate::metrics::Metrics;
use crate::response_state::{ResponseStateOptions, ResponseStateStore};
use crate::upstream::client::OpencodeClient;
use crate::upstream::completion::{CompletionDeps, CompletionRunner, Orchestrator};
use crate::upstream::events::EventHub;
use crate::upstream::models::ModelRegistry;
use crate::upstream::process::UpstreamProcess;
use crate::upstream::sessions::{SessionStore, DEFAULT_SWEEP_INTERVAL_MS};
use crate::upstream::turns::TurnRegistry;
use crate::usage::UsageLedger;

/// Correlation id for one inbound request.
///
/// Server middleware may insert this extension into the request before routing;
/// adapters read it for completion options, request logs and the shared id. When
/// absent they derive one from `x-request-id` (or generate a UUID).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestId(pub String);

/// Shared application context handed to every route module.
#[derive(Clone)]
pub struct AppContext {
    pub config: Config,
    pub log: Logger,
    pub metrics: Metrics,
    pub upstream: UpstreamProcess,
    pub client: OpencodeClient,
    pub events: EventHub,
    pub models: ModelRegistry,
    pub sessions: SessionStore,
    pub drain: DrainController,
    pub usage: UsageLedger,
    pub turns: TurnRegistry,
    /// Bounded in-memory Responses chaining state (used when enabled).
    pub response_state: ResponseStateStore,
    /// Normalised completion entry points. Tests substitute a scripted runner
    /// here; production wires the orchestrator.
    pub completion: Arc<dyn CompletionRunner>,
}

impl AppContext {
    /// Build the production context, wiring every module the way the Node entry
    /// point does: one upstream supervisor, client, event hub, model registry,
    /// session store, drain controller, usage ledger and turn registry, with the
    /// completion orchestrator bound to the ledger and turn registry.
    ///
    /// The session store starts its background sweeper and owns the best-effort
    /// upstream deletion sink; callers must stop it on shutdown (`SessionStore::stop`
    /// or the shutdown helper does that for them).
    pub fn new(config: Config, log: Logger, metrics: Metrics) -> Arc<Self> {
        let upstream = UpstreamProcess::new(config.clone(), metrics.clone(), log.clone());
        let client = OpencodeClient::new(
            config.clone(),
            Arc::new(upstream.clone()),
            metrics.clone(),
            log.clone(),
        );
        let events = EventHub::new(client.clone(), config.clone(), metrics.clone(), log.clone());
        let models = ModelRegistry::with_logger(
            client.clone(),
            config.clone(),
            metrics.clone(),
            log.clone(),
        );
        let sessions =
            SessionStore::new(config.clone(), client.clone(), metrics.clone(), log.clone());
        sessions.start_sweeper(Duration::from_millis(DEFAULT_SWEEP_INTERVAL_MS));
        let drain = DrainController::new();
        let usage = UsageLedger::new(&config, log.clone());
        let turns = TurnRegistry::new();
        let response_state = ResponseStateStore::with_options(ResponseStateOptions {
            ttl_ms: Some(config.session_ttl_ms),
            ..ResponseStateOptions::default()
        });
        let deps = CompletionDeps {
            client: client.clone(),
            events: events.clone(),
            models: models.clone(),
            sessions: sessions.clone(),
            config: config.clone(),
            log: log.clone(),
            metrics: metrics.clone(),
        };
        let completion: Arc<dyn CompletionRunner> = Arc::new(
            Orchestrator::new(deps)
                .with_usage(usage.clone())
                .with_turns(turns.clone()),
        );
        Arc::new(Self {
            config,
            log,
            metrics,
            upstream,
            client,
            events,
            models,
            sessions,
            drain,
            usage,
            turns,
            response_state,
            completion,
        })
    }

    /// Convenience production constructor building the logger and metrics from
    /// the configuration. The entry point builds its logger first so startup
    /// notes share the same sink; tests can use this when only the context is
    /// needed.
    pub fn production(config: Config) -> Arc<Self> {
        let log = Logger::new(&config);
        let metrics = Metrics::new(config.metrics_enabled);
        Self::new(config, log, metrics)
    }
}

/// Dependencies used by the completion orchestrator, derived from the context.
pub fn completion_deps(ctx: &AppContext) -> CompletionDeps {
    CompletionDeps {
        client: ctx.client.clone(),
        events: ctx.events.clone(),
        models: ctx.models.clone(),
        sessions: ctx.sessions.clone(),
        config: ctx.config.clone(),
        log: ctx.log.clone(),
        metrics: ctx.metrics.clone(),
    }
}
