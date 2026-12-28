//! Model registry: resolves caller-supplied model names against the models the
//! OpenCode server actually exposes, caches their capabilities and remembers a
//! bounded per-model health cooldown for fallback selection.
//!
//! Port of `src/upstream/models.ts`. The registry keeps the raw upstream
//! catalogue unfiltered and applies `OPENCODE_ALLOWED_MODELS` only at the
//! public boundary, so an allow-list can never be mistaken for an upstream
//! empty catalogue.

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::config::Config;
use crate::errors::ApiError;
use crate::logger::{LogFields, Logger};
use crate::metrics::Metrics;
use crate::types::internal::AttachmentKind;
use crate::types::opencode::{AgentInfo, ModelInfo, ProviderInfo};
use crate::upstream::client::OpencodeClient;
use crate::upstream::health::{
    system_clock, Clock, ModelFailureLike, ModelHealthEntry, ModelHealthOptions,
    ModelHealthRegistry, ModelHealthSnapshot,
};

/// Variant id always available even when the upstream lists no variants.
pub const DEFAULT_VARIANT: &str = "default";

/// Default cold-start retry delays for empty catalogue lists.
const DEFAULT_RETRY_DELAYS_MS: [u64; 2] = [250, 750];

/// Minimal catalogue source consumed by [`ModelRegistry`].
///
/// The production implementation delegates to [`OpencodeClient`]; tests can
/// supply a scripted source without an HTTP server.
#[async_trait]
pub trait CatalogueSource: Send + Sync {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError>;
    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError>;
    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError>;
}

#[async_trait]
impl CatalogueSource for OpencodeClient {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        OpencodeClient::list_models(self).await
    }

    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        OpencodeClient::list_providers(self).await
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        OpencodeClient::list_agents(self).await
    }
}

/// One loaded catalogue snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelCatalog {
    pub models: Vec<ModelInfo>,
    pub providers: Vec<ProviderInfo>,
    pub agents: Vec<AgentInfo>,
    pub fetched_at: i64,
}

/// A caller-supplied model resolved against the catalogue.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedModel {
    /// Canonical `provider/model` identifier.
    pub canonical: String,
    pub provider_id: String,
    pub model_id: String,
    /// Explicit variant requested through `model#variant`.
    pub variant: Option<String>,
    pub info: Option<ModelInfo>,
    /// The caller's original reference, before alias or variant handling.
    pub requested: String,
}

/// Test/time overrides for [`ModelRegistry`].
#[derive(Clone, Default)]
pub struct ModelRegistryOptions {
    /// Deterministic clock for the cache, retention window and health breaker.
    pub now: Option<Clock>,
    /// Circuit-breaker options, including an optional separate clock.
    pub health: ModelHealthOptions,
    /// Override the cold-start retry delays; production uses `[250, 750]` ms.
    pub retry_delays_ms: Option<Vec<u64>>,
}

struct InFlight {
    result: Mutex<Option<Result<ModelCatalog, ApiError>>>,
    notify: Notify,
}

impl InFlight {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            notify: Notify::new(),
        }
    }

    async fn wait(&self) -> Result<ModelCatalog, ApiError> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(result) = lock(&self.result).clone() {
                return result;
            }
            notified.await;
        }
    }

    fn complete(&self, result: Result<ModelCatalog, ApiError>) {
        *lock(&self.result) = Some(result);
        self.notify.notify_waiters();
    }
}

struct QueuedForce {
    previous: Arc<InFlight>,
    cell: Arc<InFlight>,
}

#[derive(Default)]
struct CatalogState {
    catalog: Option<ModelCatalog>,
    in_flight: Option<Arc<InFlight>>,
    queued_force: Option<Arc<QueuedForce>>,
    /// When the upstream first answered with no models while a catalogue was
    /// being retained. Cleared by any non-empty answer.
    empty_since: Option<i64>,
}

enum CatalogLog {
    Refreshed { models: usize, agents: usize },
    Kept { agents: usize, retained: usize },
    Dropped { agents: usize },
    ColdEmpty { agents: usize },
}

/// Model registry with cache, allow-list and health circuit breaker.
#[derive(Clone)]
pub struct ModelRegistry {
    source: Arc<dyn CatalogueSource>,
    config: Config,
    metrics: Metrics,
    log: Logger,
    health: ModelHealthRegistry,
    now: Clock,
    retry_delays_ms: Vec<u64>,
    state: Arc<Mutex<CatalogState>>,
}

impl ModelRegistry {
    /// Create a registry over the real OpenCode client, logging through the
    /// configuration's logger settings.
    pub fn new(client: OpencodeClient, config: Config, metrics: Metrics) -> Self {
        let logger = Logger::new(&config);
        Self::with_options(
            client,
            config,
            metrics,
            logger,
            ModelRegistryOptions::default(),
        )
    }

    /// Create a registry over the real client with an explicit logger.
    pub fn with_logger(
        client: OpencodeClient,
        config: Config,
        metrics: Metrics,
        logger: Logger,
    ) -> Self {
        Self::with_options(
            client,
            config,
            metrics,
            logger,
            ModelRegistryOptions::default(),
        )
    }

    /// Create a registry over the real client with explicit test/time options.
    pub fn with_options(
        client: OpencodeClient,
        config: Config,
        metrics: Metrics,
        logger: Logger,
        options: ModelRegistryOptions,
    ) -> Self {
        Self::from_source(Arc::new(client), config, metrics, logger, options)
    }

    /// Create a registry over any catalogue source.
    pub fn from_source(
        source: Arc<dyn CatalogueSource>,
        config: Config,
        metrics: Metrics,
        logger: Logger,
        options: ModelRegistryOptions,
    ) -> Self {
        let cache_now = options.now.clone().unwrap_or_else(system_clock);
        let mut health_options = options.health;
        if health_options.now.is_none() {
            health_options.now = Some(cache_now.clone());
        }
        Self {
            source,
            config,
            metrics,
            log: logger,
            health: ModelHealthRegistry::new(health_options),
            now: cache_now,
            retry_delays_ms: options
                .retry_delays_ms
                .unwrap_or_else(|| DEFAULT_RETRY_DELAYS_MS.to_vec()),
            state: Arc::new(Mutex::new(CatalogState::default())),
        }
    }

    /// The metrics handle this registry was constructed with.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// True unless the model is inside a recorded rate-limit/overload cooldown.
    pub fn is_model_healthy(&self, model: &str) -> bool {
        let key = self.canonical_health_key(model);
        self.health.is_healthy(&key)
    }

    /// Remember a retryable provider/model failure; non-retryable errors are
    /// ignored.
    pub fn record_model_failure(&self, model: &str, error: impl Into<ModelFailureLike>) -> bool {
        let key = self.canonical_health_key(model);
        self.health.record_failure(&key, error)
    }

    /// Clear a model's cooldown after it answers successfully.
    pub fn record_model_success(&self, model: &str) {
        let key = self.canonical_health_key(model);
        self.health.record_success(&key);
    }

    /// Current health of one tracked model, if it has any recorded outcome.
    pub fn model_health(&self, model: &str) -> Option<ModelHealthEntry> {
        let key = self.canonical_health_key(model);
        self.health.entry(&key)
    }

    /// Clear one model's cooldown (resolving aliases and variants first) and
    /// return its previous health state.
    pub fn reset_model_health(&self, model: &str) -> Option<ModelHealthEntry> {
        let key = self.canonical_health_key(model);
        self.health.reset(&key)
    }

    /// Clear every tracked model cooldown and return the previous entries.
    pub fn reset_all_model_health(&self) -> Vec<ModelHealthEntry> {
        self.health.reset_all()
    }

    /// Read-only health state for `GET /admin/models`.
    pub fn health_snapshot(&self) -> ModelHealthSnapshot {
        self.health.snapshot()
    }

    /// The catalogue as this deployment serves it, if one is cached.
    pub fn cached(&self) -> Option<ModelCatalog> {
        lock(&self.state)
            .catalog
            .clone()
            .map(|catalog| self.visible(catalog))
    }

    /// The catalogue a caller may use (filtered by `OPENCODE_ALLOWED_MODELS`).
    pub async fn catalog(&self, force: bool) -> Result<ModelCatalog, ApiError> {
        let catalog = self.load_catalog(force).await?;
        Ok(self.visible(catalog))
    }

    async fn load_catalog(&self, force: bool) -> Result<ModelCatalog, ApiError> {
        enum Action {
            InFlight {
                slot: Arc<InFlight>,
                start: bool,
            },
            Queued {
                queued: Arc<QueuedForce>,
                start: bool,
            },
        }

        let action = {
            let mut state = lock(&self.state);
            if !force {
                if let Some(catalog) = &state.catalog {
                    let now = (self.now)();
                    let ttl = i64::try_from(self.config.model_cache_ttl_ms).unwrap_or(i64::MAX);
                    if now - catalog.fetched_at < ttl {
                        return Ok(catalog.clone());
                    }
                }
            }
            if let Some(in_flight) = state.in_flight.clone() {
                if !force {
                    Action::InFlight {
                        slot: in_flight,
                        start: false,
                    }
                } else if let Some(queued) = state.queued_force.clone() {
                    Action::Queued {
                        queued,
                        start: false,
                    }
                } else {
                    // A forced refresh must not join the older load: queue one
                    // fresh load behind it; concurrent forced callers share it.
                    let queued = Arc::new(QueuedForce {
                        previous: in_flight,
                        cell: Arc::new(InFlight::new()),
                    });
                    state.queued_force = Some(queued.clone());
                    Action::Queued {
                        queued,
                        start: true,
                    }
                }
            } else {
                let slot = Arc::new(InFlight::new());
                state.in_flight = Some(slot.clone());
                Action::InFlight { slot, start: true }
            }
        };

        match action {
            Action::InFlight { slot, start } => {
                if start {
                    let registry = self.clone();
                    let task_slot = slot.clone();
                    tokio::spawn(async move {
                        let result = registry.run_load().await;
                        registry.finish_in_flight(&task_slot);
                        task_slot.complete(result);
                    });
                }
                slot.wait().await
            }
            Action::Queued { queued, start } => {
                if start {
                    let registry = self.clone();
                    let task_queued = queued.clone();
                    tokio::spawn(async move {
                        registry.run_queued(&task_queued).await;
                    });
                }
                queued.cell.wait().await
            }
        }
    }

    async fn run_queued(&self, queued: &QueuedForce) {
        // Wait for the older load to settle. It is driven by its own spawned
        // task, so a caller dropping its future cannot cancel or wedge it.
        let _ = queued.previous.wait().await;
        {
            let mut state = lock(&self.state);
            if state
                .queued_force
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(&current.cell, &queued.cell))
            {
                state.queued_force = None;
            }
            state.in_flight = Some(queued.cell.clone());
        }
        let result = self.run_load().await;
        self.finish_in_flight(&queued.cell);
        queued.cell.complete(result);
    }

    fn finish_in_flight(&self, slot: &Arc<InFlight>) {
        let mut state = lock(&self.state);
        let current_is_slot = state
            .in_flight
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, slot));
        if !current_is_slot {
            return;
        }
        // A queued forced refresh adopts the in-flight slot atomically once the
        // old load settles; keep the slot published until that hand-off so no
        // caller can slip a third load into the gap.
        let adopted_by_queued = state
            .queued_force
            .as_ref()
            .is_some_and(|queued| Arc::ptr_eq(&queued.previous, slot));
        if adopted_by_queued {
            return;
        }
        state.in_flight = None;
    }

    async fn run_load(&self) -> Result<ModelCatalog, ApiError> {
        // Like the oracle's `Promise.all([listModels(), listProviders().catch(...),
        // listAgents().catch(...)])`: start all three, but let a model-list
        // rejection settle immediately. The dependent requests keep running
        // independently (dropping a JoinHandle only detaches its task).
        let provider_source = self.source.clone();
        let provider_task =
            tokio::spawn(async move { provider_source.list_providers().await.unwrap_or_default() });
        let agent_source = self.source.clone();
        let agent_task =
            tokio::spawn(async move { agent_source.list_agents().await.unwrap_or_default() });
        let mut models = self.source.list_models().await?;
        let mut providers = provider_task.await.unwrap_or_default();
        let mut agents = agent_task.await.unwrap_or_default();

        // A freshly started OpenCode server reports readiness before its
        // providers and built-in agents register. Retry empty lists briefly
        // instead of caching that answer for the whole TTL.
        for delay_ms in &self.retry_delays_ms {
            if !models.is_empty() && !agents.is_empty() && !providers.is_empty() {
                break;
            }
            if *delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(*delay_ms)).await;
            } else {
                tokio::task::yield_now().await;
            }
            if models.is_empty() {
                if let Ok(next) = self.source.list_models().await {
                    models = next;
                }
            }
            if agents.is_empty() {
                if let Ok(next) = self.source.list_agents().await {
                    agents = next;
                }
            }
            if providers.is_empty() {
                if let Ok(next) = self.source.list_providers().await {
                    providers = next;
                }
            }
        }

        let catalog = ModelCatalog {
            models,
            providers,
            agents,
            fetched_at: (self.now)(),
        };

        let action = {
            let mut state = lock(&self.state);
            if !catalog.models.is_empty() {
                state.catalog = Some(catalog.clone());
                state.empty_since = None;
                CatalogLog::Refreshed {
                    models: catalog.models.len(),
                    agents: catalog.agents.len(),
                }
            } else if let Some(existing) = state.catalog.clone() {
                let first_empty = match state.empty_since {
                    Some(value) => value,
                    None => {
                        state.empty_since = Some(catalog.fetched_at);
                        catalog.fetched_at
                    }
                };
                let ttl = i64::try_from(self.config.model_cache_ttl_ms).unwrap_or(i64::MAX);
                if catalog.fetched_at - first_empty < ttl {
                    // Refresh the retained catalogue's timestamp so every
                    // request does not re-read the empty answer and pay the
                    // cold-start retry again, while the expiry stays anchored
                    // on the first empty answer.
                    let retained = existing.models.len();
                    state.catalog = Some(ModelCatalog {
                        models: existing.models,
                        providers: existing.providers,
                        agents: existing.agents,
                        fetched_at: catalog.fetched_at,
                    });
                    CatalogLog::Kept {
                        agents: catalog.agents.len(),
                        retained,
                    }
                } else {
                    state.catalog = Some(catalog.clone());
                    state.empty_since = Some(catalog.fetched_at);
                    CatalogLog::Dropped {
                        agents: catalog.agents.len(),
                    }
                }
            } else {
                // A cold start with nothing to fall back on is not cached and
                // does not start a retention window: every request retries.
                CatalogLog::ColdEmpty {
                    agents: catalog.agents.len(),
                }
            }
        };

        match action {
            CatalogLog::Refreshed { models, agents } => self.log.debug(
                LogFields::new()
                    .unsigned("models", models as u64)
                    .unsigned("agents", agents as u64),
                "refreshed model catalog",
            ),
            CatalogLog::Kept { agents, retained } => self.log.warn(
                LogFields::new()
                    .unsigned("agents", agents as u64)
                    .unsigned("retained", retained as u64),
                "OpenCode reported no models; keeping the previous catalogue",
            ),
            CatalogLog::Dropped { agents } => self.log.warn(
                LogFields::new().unsigned("agents", agents as u64),
                "OpenCode reported no models; dropping the retained catalogue",
            ),
            CatalogLog::ColdEmpty { agents } => self.log.warn(
                LogFields::new().unsigned("agents", agents as u64),
                "OpenCode reported no models; the catalogue will be retried on the next request",
            ),
        }

        Ok(catalog)
    }

    pub async fn list(&self) -> Result<Vec<ModelInfo>, ApiError> {
        Ok(self.catalog(false).await?.models)
    }

    pub async fn agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        Ok(self.catalog(false).await?.agents)
    }

    pub async fn providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        Ok(self.catalog(false).await?.providers)
    }

    /// Find an exact model record by canonical id, bare id, or alias.
    ///
    /// A model outside `OPENCODE_ALLOWED_MODELS` is deliberately not "found"
    /// here, matching the listing that filters it out.
    pub async fn find(&self, name: &str) -> Result<Option<ModelInfo>, ApiError> {
        let Some(info) = self.find_raw(name).await? else {
            return Ok(None);
        };
        if self.is_model_allowed(&info) {
            Ok(Some(info))
        } else {
            Ok(None)
        }
    }

    async fn find_raw(&self, name: &str) -> Result<Option<ModelInfo>, ApiError> {
        let catalog = self.load_catalog(false).await?;
        let target = self.apply_alias(name);
        let bare = match target.find('/') {
            Some(index) => &target[index + 1..],
            None => target.as_str(),
        };
        let models = &catalog.models;
        if let Some(model) = models.iter().find(|model| {
            let canonical = format!("{}/{}", model.provider_id, model.model_id);
            canonical == target
        }) {
            return Ok(Some(model.clone()));
        }
        if let Some(model) = models.iter().find(|model| model.id == target) {
            return Ok(Some(model.clone()));
        }
        if let Some(model) = models.iter().find(|model| model.model_id == bare) {
            return Ok(Some(model.clone()));
        }
        let bare_without_variant = bare.split('#').next().unwrap_or(bare);
        if let Some(model) = models
            .iter()
            .find(|model| model.model_id == bare_without_variant)
        {
            return Ok(Some(model.clone()));
        }
        let bare_lower = bare.to_lowercase();
        if let Some(model) = models
            .iter()
            .find(|model| model.name.to_lowercase() == bare_lower)
        {
            return Ok(Some(model.clone()));
        }
        Ok(None)
    }

    /// Resolve a caller-supplied model string into provider/model/variant.
    ///
    /// Accepted forms mirror the OpenCode CLI: `provider/model`, `model`,
    /// `provider/model#variant`, `model#variant`.
    pub async fn resolve(&self, name: &str) -> Result<ResolvedModel, ApiError> {
        let aliased = self.apply_alias(name);
        let (base, variant) = match aliased.rfind('#') {
            Some(index) if index > 0 => (&aliased[..index], Some(aliased[index + 1..].to_string())),
            _ => (aliased.as_str(), None),
        };

        let Some(info) = self.find_raw(base).await? else {
            return Err(ApiError::not_found(format!(
                "Model '{name}' was not found. Call GET /v1/models for the list of available models."
            ))
            .with_code("model_not_found")
            .with_param("model"));
        };
        // The deployment allow-list is checked on the alias-resolved record,
        // before the installation `enabled` flag and long before a session
        // exists, so a refused model costs no upstream work.
        if !self.is_model_allowed(&info) {
            return Err(ApiError::bad_request(format!(
                "Model '{}' is not allowed on this deployment.",
                info.model_id
            ))
            .with_code("model_disabled")
            .with_param("model"));
        }
        if !info.enabled {
            return Err(ApiError::bad_request(format!(
                "Model '{}' is disabled in this OpenCode installation.",
                info.model_id
            ))
            .with_code("model_disabled")
            .with_param("model"));
        }

        let canonical = format!("{}/{}", info.provider_id, info.model_id);
        let provider_id = info.provider_id.clone();
        let model_id = info.model_id.clone();
        Ok(ResolvedModel {
            canonical,
            provider_id,
            model_id,
            variant,
            info: Some(info),
            requested: name.to_string(),
        })
    }

    /// Variant ids supported by a model, `default` always included.
    pub fn variants_of<'a>(&self, info: impl Into<Option<&'a ModelInfo>>) -> Vec<String> {
        let mut ids = vec![DEFAULT_VARIANT.to_string()];
        let Some(info) = info.into() else {
            return ids;
        };
        for variant in &info.variants {
            if !variant.id.is_empty() && !ids.iter().any(|id| id == &variant.id) {
                ids.push(variant.id.clone());
            }
        }
        ids
    }

    /// True when the model accepts the given input modality (`image`, `audio`,
    /// ...). Unknown models are not pre-emptively rejected.
    pub fn supports_input<'a>(
        &self,
        info: impl Into<Option<&'a ModelInfo>>,
        modality: &str,
    ) -> bool {
        let Some(info) = info.into() else {
            return true;
        };
        let modality = modality.to_lowercase();
        info.capabilities
            .input
            .iter()
            .any(|entry| entry.to_lowercase() == modality)
    }

    /// Validate one capability modality, producing the documented
    /// `400 unsupported_modality` error naming the model's supported inputs.
    pub fn ensure_supports_input(
        &self,
        info: Option<&ModelInfo>,
        modality: &str,
    ) -> Result<(), ApiError> {
        let Some(info) = info else {
            return Ok(());
        };
        if self.supports_input(info, modality) {
            return Ok(());
        }
        Err(ApiError::bad_request(format!(
            "Model '{}' does not accept {} input (supported: {}).",
            info.model_id,
            modality,
            info.capabilities.input.join(", ")
        ))
        .with_code("unsupported_modality")
        .with_param("messages"))
    }

    /// Validate one attachment kind. `document` and `binary` are exempt from
    /// capability checks because `capabilities.input` has no PDF entry; the
    /// provider answers for itself.
    pub fn ensure_supports_attachment(
        &self,
        info: Option<&ModelInfo>,
        kind: AttachmentKind,
    ) -> Result<(), ApiError> {
        match modality_for_attachment_kind(kind) {
            Some(modality) => self.ensure_supports_input(info, modality),
            None => Ok(()),
        }
    }

    /// Put healthy candidates first while keeping every configured candidate.
    ///
    /// When nothing is healthy the configured order is preserved so the
    /// requested primary is still attempted instead of failing locally on an
    /// open circuit. The primary is appended as a last resort when only
    /// fallbacks were healthy.
    pub fn order_candidates_by_health(&self, candidates: &[String]) -> Vec<String> {
        order_candidates_by_health(candidates, |model| self.is_model_healthy(model))
    }

    fn apply_alias(&self, name: &str) -> String {
        let Some(aliases) = &self.config.model_aliases else {
            return name.to_string();
        };
        if let Some(direct) = alias_lookup(aliases, name) {
            return direct.to_string();
        }
        if let Some((provider, rest)) = name.split_once('/') {
            if !provider.is_empty() && !rest.is_empty() {
                if let Some(nested) = alias_lookup(aliases, rest) {
                    return nested.to_string();
                }
            }
        }
        name.to_string()
    }

    fn canonical_health_key(&self, model: &str) -> String {
        let aliased = self.apply_alias(model);
        let base = match aliased.rfind('#') {
            Some(index) if index > 0 => &aliased[..index],
            _ => aliased.as_str(),
        };
        let catalog = lock(&self.state).catalog.clone();
        if let Some(catalog) = catalog {
            if let Some(info) = find_model_in_catalog(&catalog.models, base) {
                return format!("{}/{}", info.provider_id, info.model_id);
            }
        }
        base.to_string()
    }

    /// The catalogue as this deployment serves it. Filtering at the boundary
    /// keeps the upstream answer (and retention clock) independent of the list.
    fn visible(&self, catalog: ModelCatalog) -> ModelCatalog {
        if self.config.allowed_models.is_empty() {
            return catalog;
        }
        let ModelCatalog {
            models,
            providers,
            agents,
            fetched_at,
        } = catalog;
        let models = models
            .into_iter()
            .filter(|model| self.is_model_allowed(model))
            .collect();
        ModelCatalog {
            models,
            providers,
            agents,
            fetched_at,
        }
    }

    /// True when `OPENCODE_ALLOWED_MODELS` permits this model.
    ///
    /// An entry matches the canonical `provider/model` id, the bare model id,
    /// or an alias name in `OPENCODE_MODEL_ALIASES` that resolves to this model.
    /// A variant suffix is never part of an entry: every variant of an allowed
    /// model is allowed.
    fn is_model_allowed(&self, info: &ModelInfo) -> bool {
        let allowed = &self.config.allowed_models;
        if allowed.is_empty() {
            return true;
        }
        let canonical = format!("{}/{}", info.provider_id, info.model_id);
        let mut identifiers: Vec<&str> = vec![&canonical, &info.model_id, &info.id];
        if let Some(aliases) = &self.config.model_aliases {
            for (alias, target) in aliases.iter() {
                if alias_targets(target, info) {
                    identifiers.push(alias);
                }
            }
        }
        allowed
            .iter()
            .any(|entry| identifiers.iter().any(|identifier| *identifier == entry))
    }
}

/// Remove a trailing `#variant` selector and the provider prefix, mirroring
/// `#aliasTargets()` in the oracle.
fn alias_targets(target: &str, info: &ModelInfo) -> bool {
    let without_variant = match target.rfind('#') {
        Some(index) => &target[..index],
        None => target,
    };
    let bare = match without_variant.find('/') {
        Some(index) => &without_variant[index + 1..],
        None => without_variant,
    };
    without_variant == format!("{}/{}", info.provider_id, info.model_id)
        || bare == info.model_id
        || bare == info.id
}

fn alias_lookup<'a>(aliases: &'a crate::util::OrderedMap<String>, key: &str) -> Option<&'a str> {
    aliases
        .get(key)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
}

fn find_model_in_catalog<'a>(models: &'a [ModelInfo], name: &str) -> Option<&'a ModelInfo> {
    let bare = match name.find('/') {
        Some(index) => &name[index + 1..],
        None => name,
    };
    let bare_without_variant = bare.split('#').next().unwrap_or(bare);
    if let Some(model) = models.iter().find(|model| {
        let canonical = format!("{}/{}", model.provider_id, model.model_id);
        canonical == name
    }) {
        return Some(model);
    }
    if let Some(model) = models.iter().find(|model| model.id == name) {
        return Some(model);
    }
    if let Some(model) = models.iter().find(|model| model.model_id == bare) {
        return Some(model);
    }
    if let Some(model) = models
        .iter()
        .find(|model| model.model_id == bare_without_variant)
    {
        return Some(model);
    }
    let bare_lower = bare.to_lowercase();
    models
        .iter()
        .find(|model| model.name.to_lowercase() == bare_lower)
}

/// Modality string for an attachment kind, or `None` when the kind is exempt
/// from capability checks (`document` and `binary`).
pub fn modality_for_attachment_kind(kind: AttachmentKind) -> Option<&'static str> {
    match kind {
        AttachmentKind::Image => Some("image"),
        AttachmentKind::Audio => Some("audio"),
        AttachmentKind::Video => Some("video"),
        AttachmentKind::Text => Some("text"),
        AttachmentKind::Document | AttachmentKind::Binary => None,
    }
}

/// Order fallback candidates by health using an arbitrary health predicate.
pub fn order_candidates_by_health(
    candidates: &[String],
    is_healthy: impl Fn(&str) -> bool,
) -> Vec<String> {
    let Some(primary) = candidates.first() else {
        return Vec::new();
    };
    let mut healthy: Vec<String> = candidates
        .iter()
        .filter(|candidate| is_healthy(candidate))
        .cloned()
        .collect();
    if healthy.is_empty() {
        return candidates.to_vec();
    }
    if !healthy.iter().any(|candidate| candidate == primary) {
        healthy.push(primary.clone());
    }
    healthy
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}
