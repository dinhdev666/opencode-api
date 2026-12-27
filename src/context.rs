//! Shared application context passed to every route module.
//!
//! Port of `src/context.ts`: the context is built once at startup and every
//! surface adapter receives it as router state. Task 18 completes the production
//! wiring; adapters only rely on the fields declared here.

use std::sync::Arc;

use crate::config::Config;
use crate::http::drain::DrainController;
use crate::logger::Logger;
use crate::metrics::Metrics;
use crate::upstream::client::OpencodeClient;
use crate::upstream::completion::{CompletionDeps, CompletionRunner};
use crate::upstream::events::EventHub;
use crate::upstream::models::ModelRegistry;
use crate::upstream::process::UpstreamProcess;
use crate::upstream::sessions::SessionStore;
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
    /// Normalised completion entry points. Tests substitute a scripted runner
    /// here; production wires the orchestrator.
    pub completion: Arc<dyn CompletionRunner>,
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
