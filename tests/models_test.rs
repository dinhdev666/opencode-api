//! Model registry and per-model health circuit breaker.
//!
//! Ports the oracle coverage from `test/openai-models.test.ts`,
//! `test/features-upstream.test.ts` (F-04), `test/audit-upstream.test.ts`
//! (I-10), `test/features-admin.test.ts`, `test/completion.test.ts`
//! (modality/document checks) and `test/fallback.test.ts` (fallback ordering).
//! Most cases use a scripted catalogue source plus an injectable clock; one
//! end-to-end case drives the real `OpencodeClient` against a loopback fake
//! OpenCode HTTP server. No live CLI or network access is needed.

mod support;

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::Semaphore;
use url::Url;

use opencode_api::config::{load_config_from, Config, LogLevel};
use opencode_api::errors::ApiError;
use opencode_api::logger::Logger;
use opencode_api::metrics::{create_metrics, Metrics};
use opencode_api::types::internal::AttachmentKind;
use opencode_api::types::opencode::{
    AgentInfo, AgentRequest, ModelCapabilities, ModelInfo, ModelLimit, ModelTime, ProviderInfo,
    Variant,
};
use opencode_api::upstream::client::OpencodeClient;
use opencode_api::upstream::health::{
    is_retryable_model_failure, Clock, ModelFailureLike, ModelHealthEntry, ModelHealthOptions,
    ModelHealthRegistry, ModelHealthSnapshot, DEFAULT_MODEL_COOLDOWN_MS,
    DEFAULT_MODEL_HEALTH_MAX_ENTRIES,
};
use opencode_api::upstream::models::{
    modality_for_attachment_kind, order_candidates_by_health, CatalogueSource, ModelCatalog,
    ModelRegistry, ModelRegistryOptions, ResolvedModel, DEFAULT_VARIANT,
};
use opencode_api::upstream::process::{
    EndpointSource, UpstreamControl, UpstreamEndpoint, UpstreamStatus,
};
use opencode_api::util::OrderedMap;
use support::fake_upstream::{FakeUpstream, ScriptedResponse, ScriptedRoute, UpstreamScript};

// ------------------------------------------------------------- test fixtures ---

fn make_model(
    provider_id: &str,
    model_id: &str,
    name: &str,
    input: &[&str],
    variants: &[&str],
) -> ModelInfo {
    ModelInfo {
        id: model_id.to_string(),
        model_id: model_id.to_string(),
        provider_id: provider_id.to_string(),
        canonical: Some(provider_id.to_string()),
        r#type: Some("chat".to_string()),
        family: None,
        name: name.to_string(),
        compatibility: None,
        package: None,
        settings: None,
        headers: None,
        body: None,
        capabilities: ModelCapabilities {
            tools: true,
            freeform: None,
            input: input.iter().map(|entry| (*entry).to_string()).collect(),
            output: vec!["text".to_string()],
            temperature: Some(true),
        },
        variants: variants
            .iter()
            .map(|id| Variant {
                id: (*id).to_string(),
                ..Variant::default()
            })
            .collect(),
        time: ModelTime {
            released: 1_792_195_200_000,
        },
        cost: Vec::new(),
        status: "active".to_string(),
        enabled: true,
        limit: ModelLimit {
            context: 200_000,
            input: None,
            output: 8192,
        },
    }
}

fn big_pickle() -> ModelInfo {
    make_model("opencode", "big-pickle", "Big Pickle", &["text"], &[])
}

fn fixture_models() -> Vec<ModelInfo> {
    vec![
        big_pickle(),
        make_model(
            "opencode",
            "seaglass-alpha-free",
            "Seaglass Alpha Free",
            &["text"],
            &["minimal", "low", "medium", "high", "xhigh", "max"],
        ),
        make_model(
            "opencode",
            "deepseek-v4.1-flash-free",
            "DeepSeek V4.1 Flash Free",
            &["text", "image"],
            &["low", "high", "max"],
        ),
        make_model(
            "opencode",
            "hy4-flash-free",
            "Hy4 flash Free",
            &["text", "image"],
            &["none", "high"],
        ),
        make_model(
            "opencode",
            "mimo-v2.6-flash-free",
            "MiMo-V2.6-Flash Free",
            &["text", "image", "audio", "video"],
            &[],
        ),
    ]
}

fn provider_info() -> ProviderInfo {
    ProviderInfo {
        id: "opencode".to_string(),
        canonical: Some("opencode".to_string()),
        integration_id: None,
        name: "OpenCode".to_string(),
        activation: "enabled".to_string(),
        package: "@opencode/ai/providers/openai-compatible".to_string(),
    }
}

fn agent_info() -> AgentInfo {
    AgentInfo {
        id: "build".to_string(),
        name: "Build".to_string(),
        model: None,
        request: Some(AgentRequest::default()),
        system: None,
        description: None,
        mode: "primary".to_string(),
        hidden: false,
        steps: None,
        permissions: None,
    }
}

fn base_config() -> Config {
    let env: HashMap<String, String> = HashMap::new();
    let mut config = load_config_from(&env, &std::env::temp_dir(), false, |_| {})
        .expect("load test configuration");
    config.log_level = LogLevel::Silent;
    config.log_pretty = false;
    config
}

fn config_with(change: impl FnOnce(&mut Config)) -> Config {
    let mut config = base_config();
    change(&mut config);
    config
}

fn aliases(pairs: &[(&str, &str)]) -> Option<OrderedMap<String>> {
    Some(OrderedMap::from_entries(pairs.iter().map(
        |(alias, target)| ((*alias).to_string(), (*target).to_string()),
    )))
}

#[derive(Clone)]
struct ManualClock {
    value: Arc<AtomicI64>,
}

impl ManualClock {
    fn new(milliseconds: i64) -> Self {
        Self {
            value: Arc::new(AtomicI64::new(milliseconds)),
        }
    }

    fn set(&self, milliseconds: i64) {
        self.value.store(milliseconds, Ordering::SeqCst);
    }

    fn advance(&self, milliseconds: i64) {
        self.value.fetch_add(milliseconds, Ordering::SeqCst);
    }

    fn clock(&self) -> Clock {
        let value = self.value.clone();
        Arc::new(move || value.load(Ordering::SeqCst))
    }
}

// -------------------------------------------------------- scripted source ---

struct SourceState {
    models: Vec<Result<Vec<ModelInfo>, ApiError>>,
    providers: Vec<Result<Vec<ProviderInfo>, ApiError>>,
    agents: Vec<Result<Vec<AgentInfo>, ApiError>>,
    model_index: usize,
    provider_index: usize,
    agent_index: usize,
}

#[derive(Clone)]
struct ScriptedSource {
    state: Arc<Mutex<SourceState>>,
    model_calls: Arc<AtomicUsize>,
    provider_calls: Arc<AtomicUsize>,
    agent_calls: Arc<AtomicUsize>,
}

impl ScriptedSource {
    fn new() -> Self {
        Self::raw(
            vec![Ok(fixture_models())],
            vec![Ok(vec![provider_info()])],
            vec![Ok(vec![agent_info()])],
        )
    }

    fn raw(
        models: Vec<Result<Vec<ModelInfo>, ApiError>>,
        providers: Vec<Result<Vec<ProviderInfo>, ApiError>>,
        agents: Vec<Result<Vec<AgentInfo>, ApiError>>,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(SourceState {
                models,
                providers,
                agents,
                model_index: 0,
                provider_index: 0,
                agent_index: 0,
            })),
            model_calls: Arc::new(AtomicUsize::new(0)),
            provider_calls: Arc::new(AtomicUsize::new(0)),
            agent_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn models_sequence(self, models: Vec<Result<Vec<ModelInfo>, ApiError>>) -> Self {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.models = models;
        state.model_index = 0;
        drop(state);
        self
    }

    fn providers_sequence(self, providers: Vec<Result<Vec<ProviderInfo>, ApiError>>) -> Self {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.providers = providers;
        state.provider_index = 0;
        drop(state);
        self
    }

    fn agents_sequence(self, agents: Vec<Result<Vec<AgentInfo>, ApiError>>) -> Self {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.agents = agents;
        state.agent_index = 0;
        drop(state);
        self
    }

    fn model_calls(&self) -> usize {
        self.model_calls.load(Ordering::SeqCst)
    }

    fn provider_calls(&self) -> usize {
        self.provider_calls.load(Ordering::SeqCst)
    }

    fn agent_calls(&self) -> usize {
        self.agent_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl CatalogueSource for ScriptedSource {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let Indexed { item, index } = next_from(&state.models, state.model_index, "model");
        state.model_index = index;
        item
    }

    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        self.provider_calls.fetch_add(1, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let Indexed { item, index } = next_from(&state.providers, state.provider_index, "provider");
        state.provider_index = index;
        item
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        self.agent_calls.fetch_add(1, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let Indexed { item, index } = next_from(&state.agents, state.agent_index, "agent");
        state.agent_index = index;
        item
    }
}

struct Indexed<T> {
    item: T,
    index: usize,
}

fn next_from<T: Clone>(list: &[T], index: usize, what: &str) -> Indexed<T> {
    let item = list
        .get(index)
        .or_else(|| list.last())
        .unwrap_or_else(|| panic!("{what} script must not be empty"))
        .clone();
    let next = if index + 1 < list.len() {
        index + 1
    } else {
        index
    };
    Indexed { item, index: next }
}

fn immediate_options(now: Option<Clock>) -> ModelRegistryOptions {
    ModelRegistryOptions {
        now,
        health: ModelHealthOptions::default(),
        retry_delays_ms: Some(Vec::new()),
    }
}

fn registry_with(
    source: &ScriptedSource,
    config: Config,
    logger: Logger,
    options: ModelRegistryOptions,
) -> ModelRegistry {
    ModelRegistry::from_source(
        Arc::new(source.clone()),
        config,
        create_metrics(false),
        logger,
        options,
    )
}

fn make_registry(source: &ScriptedSource, config: Config) -> ModelRegistry {
    let logger = Logger::new(&config);
    registry_with(source, config, logger, immediate_options(None))
}

// ---------------------------------------------------------------- catalogue ---

#[tokio::test]
async fn cold_start_retries_empty_models_providers_and_agents() {
    let source = ScriptedSource::raw(
        vec![Ok(Vec::new()), Ok(fixture_models())],
        vec![Ok(Vec::new()), Ok(vec![provider_info()])],
        vec![Ok(Vec::new()), Ok(vec![agent_info()])],
    );
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    let catalog = registry.catalog(false).await.expect("catalog");

    assert_eq!(catalog.models.len(), fixture_models().len());
    assert_eq!(catalog.providers.len(), 1);
    assert_eq!(catalog.agents.len(), 1);
    assert_eq!(source.model_calls(), 2);
    assert_eq!(source.provider_calls(), 2);
    assert_eq!(source.agent_calls(), 2);
    assert!(registry.cached().is_some());
}

#[tokio::test]
async fn retries_an_empty_agent_list_independently() {
    let source =
        ScriptedSource::new().agents_sequence(vec![Ok(Vec::new()), Ok(vec![agent_info()])]);
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    let catalog = registry.catalog(false).await.expect("catalog");

    assert_eq!(catalog.agents.len(), 1);
    assert_eq!(source.agent_calls(), 2);
    assert_eq!(source.model_calls(), 1);
    assert_eq!(source.provider_calls(), 1);
}

#[tokio::test]
async fn initial_provider_and_agent_errors_retry_and_initial_model_error_propagates() {
    let provider_error = ApiError::unavailable("provider cold");
    let agent_error = ApiError::unavailable("agent cold");
    let source = ScriptedSource::new()
        .providers_sequence(vec![Err(provider_error), Ok(vec![provider_info()])])
        .agents_sequence(vec![Err(agent_error), Ok(vec![agent_info()])]);
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    let catalog = registry.catalog(false).await.expect("catalog");
    assert_eq!(catalog.providers.len(), 1);
    assert_eq!(catalog.agents.len(), 1);
    assert_eq!(source.provider_calls(), 2);
    assert_eq!(source.agent_calls(), 2);

    let cold_error = ApiError::unavailable("cold upstream").with_code("upstream_unreachable");
    let failing =
        ScriptedSource::new().models_sequence(vec![Err(cold_error.clone()), Ok(fixture_models())]);
    let registry = registry_with(
        &failing,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );
    let error = registry.catalog(false).await.expect_err("error");
    assert_eq!(error.status, cold_error.status);
    assert_eq!(error.code, cold_error.code);
    assert_eq!(error.message, cold_error.message);
    assert!(registry.cached().is_none());
    assert_eq!(failing.model_calls(), 1);

    let recovered = registry.catalog(false).await.expect("recovered catalog");
    assert_eq!(recovered.models.len(), fixture_models().len());
    assert_eq!(failing.model_calls(), 2);
}

#[tokio::test]
async fn empty_models_retry_on_the_documented_250_750_schedule() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(Vec::new())]);
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    let started = Instant::now();
    let catalog = registry.catalog(false).await.expect("catalog");
    let elapsed = started.elapsed();

    assert!(catalog.models.is_empty());
    assert_eq!(source.model_calls(), 3);
    assert!(
        elapsed >= Duration::from_millis(900),
        "expected the 250 ms + 750 ms retry delays, took {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(2_500),
        "retries must stay bounded, took {elapsed:?}"
    );
}

#[tokio::test]
async fn a_cold_empty_catalogue_is_never_cached() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(Vec::new())]);
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = make_registry(&source, config);

    assert!(registry
        .catalog(false)
        .await
        .expect("catalog")
        .models
        .is_empty());
    assert!(registry.cached().is_none());

    let calls_after_first = source.model_calls();
    assert!(registry
        .catalog(false)
        .await
        .expect("catalog")
        .models
        .is_empty());
    assert!(source.model_calls() > calls_after_first);
}

#[tokio::test]
async fn ttl_caches_a_non_empty_catalogue_until_expiry() {
    let source = ScriptedSource::new();
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| config.model_cache_ttl_ms = 1_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        immediate_options(Some(clock.clock())),
    );

    assert_eq!(
        registry.catalog(false).await.expect("catalog").models.len(),
        5
    );
    assert_eq!(source.model_calls(), 1);

    clock.advance(999);
    assert_eq!(
        registry.catalog(false).await.expect("catalog").models.len(),
        5
    );
    assert_eq!(source.model_calls(), 1);

    clock.advance(1);
    assert_eq!(
        registry.catalog(false).await.expect("catalog").models.len(),
        5
    );
    assert_eq!(source.model_calls(), 2);
}

#[tokio::test]
async fn a_single_empty_answer_keeps_the_previous_catalogue_but_returns_the_real_answer() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(fixture_models()), Ok(Vec::new())]);
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        immediate_options(Some(clock.clock())),
    );

    assert_eq!(
        registry.catalog(false).await.expect("catalog").models.len(),
        5
    );
    let forced = registry.catalog(true).await.expect("forced catalog");
    assert!(forced.models.is_empty());
    assert_eq!(registry.cached().expect("retained").models.len(), 5);
    assert_eq!(registry.list().await.expect("list").len(), 5);
    let resolved = registry
        .resolve("opencode/big-pickle")
        .await
        .expect("resolve");
    assert_eq!(resolved.model_id, "big-pickle");
}

#[tokio::test]
async fn retained_catalogue_expires_once_the_ttl_elapsed_since_the_first_empty_answer() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(fixture_models()), Ok(Vec::new())]);
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| config.model_cache_ttl_ms = 1_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        immediate_options(Some(clock.clock())),
    );

    assert_eq!(registry.catalog(false).await.expect("warm").models.len(), 5);

    clock.set(1_000_500);
    assert!(registry
        .catalog(true)
        .await
        .expect("empty")
        .models
        .is_empty());

    // A repeated empty answer inside the window refreshes the retained
    // catalogue's timestamp, but not the age that bounds the retention.
    clock.set(1_000_501);
    assert!(registry
        .catalog(true)
        .await
        .expect("empty")
        .models
        .is_empty());
    assert_eq!(registry.list().await.expect("list").len(), 5);

    clock.set(1_000_999);
    assert!(registry
        .catalog(true)
        .await
        .expect("empty")
        .models
        .is_empty());
    assert_eq!(registry.list().await.expect("list").len(), 5);

    clock.set(1_001_501);
    assert!(registry
        .catalog(true)
        .await
        .expect("expired")
        .models
        .is_empty());
    assert!(registry.list().await.expect("list").is_empty());
    assert!(registry.cached().expect("empty cache").models.is_empty());
    let error = registry
        .resolve("opencode/big-pickle")
        .await
        .expect_err("expired model");
    assert_eq!(error.status, 404);
    assert_eq!(error.code, "model_not_found");
}

#[tokio::test]
async fn a_non_empty_recovery_clears_the_empty_answer_age() {
    let source = ScriptedSource::new().models_sequence(vec![
        Ok(Vec::new()),
        Ok(fixture_models()),
        Ok(Vec::new()),
    ]);
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| config.model_cache_ttl_ms = 1_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        immediate_options(Some(clock.clock())),
    );

    // Cold start empty: nothing retained, no retention clock.
    assert!(registry
        .catalog(false)
        .await
        .expect("cold empty")
        .models
        .is_empty());
    assert!(registry.cached().is_none());

    clock.set(3_000);
    assert_eq!(
        registry
            .catalog(false)
            .await
            .expect("recovery")
            .models
            .len(),
        5
    );

    clock.set(4_000);
    assert!(registry
        .catalog(true)
        .await
        .expect("second empty")
        .models
        .is_empty());
    assert_eq!(registry.list().await.expect("retained").len(), 5);

    // The retention window restarted with the second empty answer; measuring
    // from the first cold-start empty answer would have dropped it here.
    clock.set(4_500);
    assert!(registry
        .catalog(true)
        .await
        .expect("still retained")
        .models
        .is_empty());
    assert_eq!(registry.list().await.expect("retained").len(), 5);

    clock.set(5_501);
    assert!(registry
        .catalog(true)
        .await
        .expect("dropped")
        .models
        .is_empty());
    assert!(registry.list().await.expect("dropped").is_empty());
}

// ----------------------------------------------------- allow-list and names ---

#[tokio::test]
async fn allowed_models_filter_list_find_and_resolve() {
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.allowed_models = vec!["opencode/big-pickle".to_string()];
    });
    let registry = make_registry(&source, config);

    assert_eq!(
        registry
            .list()
            .await
            .expect("list")
            .iter()
            .map(|model| model.id.as_str())
            .collect::<Vec<_>>(),
        vec!["big-pickle"]
    );
    assert_eq!(registry.cached().expect("cached").models.len(), 1);
    assert!(registry
        .find("opencode/big-pickle")
        .await
        .expect("find")
        .is_some());
    assert!(registry.find("big-pickle").await.expect("find").is_some());
    assert!(registry
        .find("opencode/seaglass-alpha-free")
        .await
        .expect("find")
        .is_none());

    let resolved = registry
        .resolve("opencode/big-pickle")
        .await
        .expect("allowed");
    assert_eq!(resolved.canonical, "opencode/big-pickle");
    assert_eq!(resolved.provider_id, "opencode");
    assert_eq!(resolved.model_id, "big-pickle");
    assert_eq!(resolved.requested, "opencode/big-pickle");
    assert_eq!(resolved.variant, None);
    assert!(resolved.info.is_some());

    let error = registry
        .resolve("opencode/seaglass-alpha-free")
        .await
        .expect_err("denied");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "model_disabled");
    assert_eq!(error.param.as_deref(), Some("model"));
    assert_eq!(
        error.message,
        "Model 'seaglass-alpha-free' is not allowed on this deployment."
    );
    assert_eq!(
        registry.agents().await.expect("agents").len(),
        1,
        "only models are filtered"
    );
    assert_eq!(registry.providers().await.expect("providers").len(), 1);
}

#[tokio::test]
async fn allowed_models_match_bare_ids_and_aliases_and_permit_the_alias_target() {
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.allowed_models = vec![
            "big-pickle".to_string(),
            "gpt-4o".to_string(),
            "claude".to_string(),
        ];
        config.model_aliases = aliases(&[
            ("gpt-4o", "opencode/big-pickle"),
            ("claude", "opencode/seaglass-alpha-free"),
        ]);
    });
    let registry = make_registry(&source, config);

    let listed = registry.list().await.expect("list");
    let ids: Vec<&str> = listed.iter().map(|model| model.id.as_str()).collect();
    assert_eq!(ids, vec!["big-pickle", "seaglass-alpha-free"]);

    assert_eq!(
        registry
            .resolve("big-pickle")
            .await
            .expect("bare")
            .canonical,
        "opencode/big-pickle"
    );
    assert_eq!(
        registry.resolve("gpt-4o").await.expect("alias").canonical,
        "opencode/big-pickle"
    );
    assert_eq!(
        registry
            .resolve("opencode/big-pickle")
            .await
            .expect("canonical via alias entry")
            .canonical,
        "opencode/big-pickle"
    );
    // Naming the alias also permits the model it resolves to.
    assert_eq!(
        registry
            .resolve("opencode/seaglass-alpha-free")
            .await
            .expect("alias target")
            .canonical,
        "opencode/seaglass-alpha-free"
    );
    assert_eq!(
        registry
            .resolve("claude")
            .await
            .expect("alias target bare")
            .canonical,
        "opencode/seaglass-alpha-free"
    );

    let error = registry
        .resolve("opencode/deepseek-v4.1-flash-free")
        .await
        .expect_err("not listed");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "model_disabled");
    assert_eq!(error.param.as_deref(), Some("model"));
    assert_eq!(
        error.message,
        "Model 'deepseek-v4.1-flash-free' is not allowed on this deployment."
    );

    assert_eq!(
        registry
            .find("gpt-4o")
            .await
            .expect("find")
            .expect("big")
            .id,
        "big-pickle"
    );
    assert!(registry
        .find("opencode/seaglass-alpha-free")
        .await
        .expect("find")
        .is_some());
    assert!(registry
        .find("opencode/deepseek-v4.1-flash-free")
        .await
        .expect("find")
        .is_none());
}

#[tokio::test]
async fn allowed_models_do_not_change_the_raw_catalogue_used_for_retention() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(fixture_models()), Ok(Vec::new())]);
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| {
        config.model_cache_ttl_ms = 1_000;
        config.allowed_models = vec!["opencode/big-pickle".to_string()];
    });
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        immediate_options(Some(clock.clock())),
    );

    assert_eq!(registry.list().await.expect("list").len(), 1);
    clock.advance(300);
    assert!(registry
        .catalog(true)
        .await
        .expect("empty")
        .models
        .is_empty());
    assert_eq!(registry.list().await.expect("retained").len(), 1);

    clock.advance(1_000);
    assert!(registry
        .catalog(true)
        .await
        .expect("expired")
        .models
        .is_empty());
    assert!(registry.list().await.expect("dropped").is_empty());
}

#[tokio::test]
async fn resolves_canonical_bare_and_named_forms() {
    let source = ScriptedSource::new();
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = make_registry(&source, config);

    for name in [
        "opencode/seaglass-alpha-free",
        "seaglass-alpha-free",
        "Seaglass Alpha Free",
        "seaglass-alpha-free#high",
        "opencode/seaglass-alpha-free#high",
    ] {
        let resolved = registry.resolve(name).await.expect(name);
        assert_eq!(resolved.canonical, "opencode/seaglass-alpha-free", "{name}");
        assert_eq!(resolved.model_id, "seaglass-alpha-free", "{name}");
        assert_eq!(resolved.provider_id, "opencode", "{name}");
        assert_eq!(resolved.requested, name, "{name}");
        let expected_variant = if name.contains('#') {
            Some("high".to_string())
        } else {
            None
        };
        assert_eq!(resolved.variant, expected_variant, "{name}");
    }

    let unknown = registry
        .resolve("opencode/missing")
        .await
        .expect_err("unknown");
    assert_eq!(unknown.status, 404);
    assert_eq!(unknown.code, "model_not_found");
    assert_eq!(unknown.param.as_deref(), Some("model"));
    assert_eq!(
        unknown.message,
        "Model 'opencode/missing' was not found. Call GET /v1/models for the list of available models."
    );

    // A variant suffix is not part of an allow-list entry: only the model is.
    let config = config_with(|config| {
        config.allowed_models = vec!["opencode/seaglass-alpha-free#high".to_string()];
    });
    let restricted = make_registry(&ScriptedSource::new(), config);
    let error = restricted
        .resolve("opencode/seaglass-alpha-free#high")
        .await
        .expect_err("variant entry does not allow the model");
    assert_eq!(error.code, "model_disabled");

    let config = config_with(|config| {
        config.allowed_models = vec!["opencode/seaglass-alpha-free".to_string()];
    });
    let allowed = make_registry(&ScriptedSource::new(), config);
    assert_eq!(
        allowed
            .resolve("opencode/seaglass-alpha-free#high")
            .await
            .expect("every variant of an allowed model is allowed")
            .variant,
        Some("high".to_string())
    );
}

#[tokio::test]
async fn disabled_models_are_refused_after_the_allow_list_check() {
    let mut disabled = make_model("opencode", "retired", "Retired", &["text"], &[]);
    disabled.enabled = false;
    let other = big_pickle();
    let source = ScriptedSource::new().models_sequence(vec![Ok(vec![other, disabled])]);

    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = make_registry(&source, config.clone());
    let error = registry
        .resolve("opencode/retired")
        .await
        .expect_err("disabled");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "model_disabled");
    assert_eq!(error.param.as_deref(), Some("model"));
    assert_eq!(
        error.message,
        "Model 'retired' is disabled in this OpenCode installation."
    );
    // `find()` is the /v1/models/{id} fallback: a disabled-but-allowed model is
    // still representable, while resolve refuses it before a session exists.
    assert!(
        !registry
            .find("opencode/retired")
            .await
            .expect("find")
            .expect("entry")
            .enabled
    );

    // Allow-list refusal wins (and uses the deployment message) before the
    // installation-disabled check.
    let config = config_with(|config| {
        config.allowed_models = vec!["opencode/big-pickle".to_string()];
    });
    let restricted = make_registry(
        &ScriptedSource::new().models_sequence(vec![Ok(vec![big_pickle(), {
            let mut model = make_model("opencode", "retired", "Retired", &["text"], &[]);
            model.enabled = false;
            model
        }])]),
        config,
    );
    let error = restricted
        .resolve("opencode/retired")
        .await
        .expect_err("not allowed");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "model_disabled");
    assert_eq!(error.param.as_deref(), Some("model"));
    assert_eq!(
        error.message,
        "Model 'retired' is not allowed on this deployment."
    );
}

#[tokio::test]
async fn alias_resolution_and_cycles_are_bounded() {
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.model_cache_ttl_ms = 60_000;
        config.model_aliases = aliases(&[
            ("two-hop", "middle"),
            ("middle", "opencode/big-pickle"),
            ("loop-a", "loop-b"),
            ("loop-b", "loop-a"),
            ("self-loop", "self-loop"),
            ("one-hop", "opencode/seaglass-alpha-free"),
            ("three-hop", "two-hop"),
        ]);
    });
    let registry = make_registry(&source, config);

    assert_eq!(
        registry
            .resolve("one-hop")
            .await
            .expect("one hop")
            .canonical,
        "opencode/seaglass-alpha-free"
    );
    assert_eq!(
        registry
            .resolve("two-hop")
            .await
            .expect("two hops")
            .canonical,
        "opencode/big-pickle"
    );
    // The oracle applies the alias once in lookup and once in resolve; longer
    // chains terminate as not found instead of following an unbounded chain.
    let error = registry
        .resolve("three-hop")
        .await
        .expect_err("longer chain");
    assert_eq!(error.status, 404);
    assert_eq!(error.code, "model_not_found");

    for cycle in ["loop-a", "loop-b", "self-loop"] {
        let error = registry.resolve(cycle).await.expect_err(cycle);
        assert_eq!(error.status, 404, "{cycle}");
        assert_eq!(error.code, "model_not_found", "{cycle}");
    }

    // `find()` applies one alias step, exactly like `findRaw()`.
    assert_eq!(
        registry
            .find("one-hop")
            .await
            .expect("find")
            .expect("entry")
            .id,
        "seaglass-alpha-free"
    );
    assert_eq!(
        registry
            .find("opencode/big-pickle")
            .await
            .expect("find")
            .expect("entry")
            .id,
        "big-pickle"
    );
    assert!(registry.find("two-hop").await.expect("find").is_none());
    assert!(registry.find("loop-a").await.expect("find").is_none());
}

#[tokio::test]
async fn alias_with_a_variant_suffix_resolves_the_target_and_variant() {
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.model_aliases = aliases(&[("fast", "opencode/deepseek-v4.1-flash-free")]);
    });
    let registry = make_registry(&source, config);

    let resolved = registry
        .resolve("fast#high")
        .await
        .expect("aliased variant");
    assert_eq!(resolved.canonical, "opencode/deepseek-v4.1-flash-free");
    assert_eq!(resolved.model_id, "deepseek-v4.1-flash-free");
    assert_eq!(resolved.variant, Some("high".to_string()));
    assert_eq!(resolved.requested, "fast#high");
}

// --------------------------------------------------------------- modalities ---

#[tokio::test]
async fn variants_always_include_default_once() {
    let source = ScriptedSource::new();
    let registry = make_registry(&source, base_config());

    assert_eq!(
        registry.variants_of(None::<&ModelInfo>),
        vec![DEFAULT_VARIANT.to_string()]
    );
    let no_variants = big_pickle();
    assert_eq!(
        registry.variants_of(&no_variants),
        vec![DEFAULT_VARIANT.to_string()]
    );

    let mut with_default = make_model("opencode", "m", "M", &["text"], &[]);
    with_default.variants = vec![
        Variant {
            id: "default".to_string(),
            ..Variant::default()
        },
        Variant {
            id: "high".to_string(),
            ..Variant::default()
        },
        Variant {
            id: "".to_string(),
            ..Variant::default()
        },
        Variant {
            id: "high".to_string(),
            ..Variant::default()
        },
        Variant {
            id: "low".to_string(),
            ..Variant::default()
        },
    ];
    assert_eq!(
        registry.variants_of(&with_default),
        vec!["default".to_string(), "high".to_string(), "low".to_string()]
    );
}

#[tokio::test]
async fn supports_input_matches_modalities_case_insensitively_and_unknown_models_are_not_rejected()
{
    let source = ScriptedSource::new();
    let registry = make_registry(&source, base_config());

    assert!(registry.supports_input(None::<&ModelInfo>, "image"));
    let text_only = big_pickle();
    assert!(registry.supports_input(&text_only, "text"));
    assert!(registry.supports_input(&text_only, "TEXT"));
    assert!(!registry.supports_input(&text_only, "image"));

    let image_model = make_model("opencode", "vision", "Vision", &["text", "image"], &[]);
    assert!(registry.supports_input(&image_model, "Image"));
    assert!(!registry.supports_input(&image_model, "audio"));

    let mut no_capabilities = make_model("opencode", "none", "None", &[], &[]);
    assert!(!registry.supports_input(&no_capabilities, "text"));
    // The registry compares the modality literally; only the caller's attachment
    // mapping exempts `document`/`binary` from capability checks.
    no_capabilities.capabilities.input.push("text".to_string());
    assert!(!registry.supports_input(&no_capabilities, "document"));
}

#[tokio::test]
async fn unsupported_modalities_reject_with_400_and_document_attachments_are_exempt() {
    let source = ScriptedSource::new();
    let registry = make_registry(&source, base_config());

    let text_only = big_pickle();
    let error = registry
        .ensure_supports_attachment(Some(&text_only), AttachmentKind::Image)
        .expect_err("image on text-only model");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "unsupported_modality");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert_eq!(
        error.message,
        "Model 'big-pickle' does not accept image input (supported: text)."
    );

    let image_model = make_model("opencode", "vision", "Vision", &["text", "image"], &[]);
    let error = registry
        .ensure_supports_input(Some(&image_model), "audio")
        .expect_err("audio on vision model");
    assert_eq!(error.status, 400);
    assert_eq!(error.code, "unsupported_modality");
    assert_eq!(error.param.as_deref(), Some("messages"));
    assert_eq!(
        error.message,
        "Model 'vision' does not accept audio input (supported: text, image)."
    );

    assert_eq!(
        modality_for_attachment_kind(AttachmentKind::Image),
        Some("image")
    );
    assert_eq!(
        modality_for_attachment_kind(AttachmentKind::Audio),
        Some("audio")
    );
    assert_eq!(
        modality_for_attachment_kind(AttachmentKind::Video),
        Some("video")
    );
    assert_eq!(
        modality_for_attachment_kind(AttachmentKind::Text),
        Some("text")
    );
    assert_eq!(modality_for_attachment_kind(AttachmentKind::Document), None);
    assert_eq!(modality_for_attachment_kind(AttachmentKind::Binary), None);

    // The documented exemption: pdf/document blocks are forwarded without a
    // capability check, so every model (and unknown models) accepts them.
    assert!(registry
        .ensure_supports_attachment(Some(&text_only), AttachmentKind::Document)
        .is_ok());
    assert!(registry
        .ensure_supports_attachment(Some(&text_only), AttachmentKind::Binary)
        .is_ok());
    assert!(registry
        .ensure_supports_attachment(Some(&text_only), AttachmentKind::Text)
        .is_ok());
    assert!(registry
        .ensure_supports_attachment(None, AttachmentKind::Image)
        .is_ok());
    assert!(registry.ensure_supports_input(None, "image").is_ok());
    let audio_model = make_model("opencode", "ears", "Ears", &["text", "audio"], &[]);
    assert!(registry
        .ensure_supports_attachment(Some(&audio_model), AttachmentKind::Audio)
        .is_ok());
}

// ------------------------------------------------------------------- health ---

#[test]
fn health_constants_match_the_oracle() {
    assert_eq!(DEFAULT_MODEL_COOLDOWN_MS, 30_000);
    assert_eq!(DEFAULT_MODEL_HEALTH_MAX_ENTRIES, 512);
}

#[test]
fn retryable_failure_classification_matches_the_oracle() {
    let failure = |status: Option<u16>, code: Option<&str>| ModelFailureLike {
        status,
        code: code.map(str::to_string),
        retry_after_ms: None,
    };
    for status in [429, 502, 503] {
        assert!(is_retryable_model_failure(&failure(Some(status), None)));
    }
    for code in [
        "provider.free-limit",
        "provider.rate-limit",
        "provider.unavailable",
        "overloaded_error",
    ] {
        assert!(
            is_retryable_model_failure(&failure(None, Some(code))),
            "{code}"
        );
        assert!(
            is_retryable_model_failure(&failure(Some(500), Some(code))),
            "{code}"
        );
    }
    assert!(!is_retryable_model_failure(&failure(Some(400), None)));
    assert!(!is_retryable_model_failure(&failure(
        Some(401),
        Some("authentication_error")
    )));
    assert!(!is_retryable_model_failure(&failure(
        Some(500),
        Some("provider.error")
    )));
    assert!(!is_retryable_model_failure(&failure(
        Some(503),
        Some("upstream_unauthorized")
    )));
    assert!(!is_retryable_model_failure(&failure(
        Some(429),
        Some("request_cancelled")
    )));
    for code in ["event_stream_unavailable", "event_stream_lost"] {
        assert!(
            !is_retryable_model_failure(&failure(Some(503), Some(code))),
            "{code} is a gateway-local event-stream failure, not a model failure"
        );
    }
}

#[test]
fn health_registry_opens_for_retry_after_and_closes_when_the_clock_advances() {
    let clock = ManualClock::new(1_000_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::new(
        429,
        opencode_api::errors::ErrorKind::RateLimitError,
        "Free usage limit reached.",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            retry_after_ms: Some(60_000),
            ..opencode_api::errors::ApiErrorOptions::default()
        },
    );

    assert!(registry.record_failure("opencode/seaglass-alpha-free", &failure));
    assert!(!registry.is_healthy("opencode/seaglass-alpha-free"));
    let entry = registry
        .entry("opencode/seaglass-alpha-free")
        .expect("health entry");
    assert_eq!(
        entry,
        ModelHealthEntry {
            model: "opencode/seaglass-alpha-free".to_string(),
            state: "open".to_string(),
            healthy: false,
            consecutive_failures: 1,
            failure_count: 1,
            last_failure_at: Some(1_000_000),
            last_failure_code: Some("provider.free-limit".to_string()),
            last_failure_status: Some(429),
            last_success_at: None,
            cooldown_until: Some(1_060_000),
            retry_after_ms: 60_000,
        }
    );
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.checked_at, 1_000_000);
    assert_eq!(snapshot.default_cooldown_ms, DEFAULT_MODEL_COOLDOWN_MS);
    assert!(snapshot.entries.contains(&entry));

    clock.advance(59_999);
    assert!(!registry.is_healthy("opencode/seaglass-alpha-free"));
    assert_eq!(
        registry
            .entry("opencode/seaglass-alpha-free")
            .expect("entry")
            .retry_after_ms,
        1
    );

    clock.advance(1);
    assert!(registry.is_healthy("opencode/seaglass-alpha-free"));
    let closed = registry
        .entry("opencode/seaglass-alpha-free")
        .expect("entry");
    assert_eq!(closed.state, "closed");
    assert!(closed.healthy);
    assert_eq!(closed.retry_after_ms, 0);
    assert_eq!(closed.cooldown_until, None);
    assert_eq!(closed.consecutive_failures, 1);
    assert_eq!(closed.last_failure_at, Some(1_000_000));

    registry.record_success("opencode/seaglass-alpha-free");
    let success = registry
        .entry("opencode/seaglass-alpha-free")
        .expect("entry");
    assert_eq!(success.consecutive_failures, 0);
    assert_eq!(success.last_success_at, Some(1_060_000));
    assert!(success.healthy);
    assert_eq!(success.failure_count, 1);
    assert_eq!(
        success.last_failure_code.as_deref(),
        Some("provider.free-limit")
    );
}

#[test]
fn default_cooldown_is_used_for_502_503_without_a_hint_and_bad_requests_are_ignored() {
    let clock = ManualClock::new(5_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });

    assert!(registry.record_failure(
        "opencode/seaglass-alpha-free",
        ApiError::unavailable("busy").with_code("overloaded_error")
    ));
    let entry = registry
        .entry("opencode/seaglass-alpha-free")
        .expect("entry");
    assert_eq!(entry.state, "open");
    assert_eq!(
        entry.cooldown_until,
        Some(5_000 + DEFAULT_MODEL_COOLDOWN_MS as i64)
    );
    assert_eq!(entry.retry_after_ms, DEFAULT_MODEL_COOLDOWN_MS);

    assert!(!registry.record_failure(
        "opencode/seaglass-alpha-free",
        ApiError::bad_request("bad request")
    ));
    assert!(!registry.record_failure(
        "opencode/seaglass-alpha-free",
        ApiError::unauthorized("nope")
    ));
    assert!(!registry.record_failure(
        "opencode/seaglass-alpha-free",
        ApiError::new(
            503,
            opencode_api::errors::ErrorKind::OverloadedError,
            "cancelled",
            opencode_api::errors::ApiErrorOptions {
                code: Some("request_cancelled".to_string()),
                ..opencode_api::errors::ApiErrorOptions::default()
            },
        )
    ));
    let unchanged = registry
        .entry("opencode/seaglass-alpha-free")
        .expect("entry");
    assert_eq!(unchanged.failure_count, 1);
    assert_eq!(unchanged.consecutive_failures, 1);

    assert!(registry.record_failure(
        "opencode/big-pickle",
        ModelFailureLike {
            status: Some(502),
            code: Some("http_502".to_string()),
            retry_after_ms: None,
        }
    ));
    let fallback = registry.entry("opencode/big-pickle").expect("entry");
    assert_eq!(fallback.state, "open");
    assert_eq!(fallback.last_failure_status, Some(502));
    assert_eq!(fallback.last_failure_code.as_deref(), Some("http_502"));
    assert!(!registry.is_healthy("opencode/big-pickle"));
}

#[test]
fn invalid_retry_hints_and_options_fall_back_to_safe_defaults() {
    let clock = ManualClock::new(10_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        default_cooldown_ms: Some(1_500),
        max_entries: Some(2),
    });
    assert_eq!(registry.default_cooldown_ms(), 1_500);

    assert!(registry.record_failure(
        "model/a",
        ModelFailureLike {
            status: Some(503),
            code: None,
            retry_after_ms: Some(0),
        }
    ));
    let entry = registry.entry("model/a").expect("entry");
    assert_eq!(entry.cooldown_until, Some(11_500));
    assert_eq!(entry.retry_after_ms, 1_500);

    clock.advance(100);
    assert!(registry.record_failure(
        "model/b",
        ModelFailureLike {
            status: Some(429),
            code: Some("provider.rate-limit".to_string()),
            retry_after_ms: Some(4_000),
        }
    ));
    assert_eq!(
        registry.entry("model/b").expect("entry").cooldown_until,
        Some(14_100)
    );

    let defaults = ModelHealthRegistry::new(ModelHealthOptions {
        default_cooldown_ms: Some(0),
        ..ModelHealthOptions::default()
    });
    assert_eq!(defaults.default_cooldown_ms(), DEFAULT_MODEL_COOLDOWN_MS);
}

#[test]
fn health_tracks_at_most_the_configured_entries_evicting_the_oldest_updated() {
    let clock = ManualClock::new(10_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        max_entries: Some(2),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::unavailable("busy").with_code("overloaded_error");

    assert!(registry.record_failure("model/a", &failure));
    assert!(registry.record_failure("model/b", &failure));
    clock.advance(1);
    assert!(registry.record_failure("model/a", &failure));
    clock.advance(1);
    assert!(registry.record_failure("model/c", &failure));

    assert_eq!(
        registry
            .snapshot()
            .entries
            .iter()
            .map(|entry| entry.model.as_str())
            .collect::<Vec<_>>(),
        vec!["model/a", "model/c"]
    );
    assert!(registry.is_healthy("model/b"));
    assert!(registry.entry("model/b").is_none());
}

#[test]
fn health_entry_views_are_sorted_and_success_updates_recency() {
    let clock = ManualClock::new(1_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        max_entries: Some(2),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::unavailable("busy").with_code("overloaded_error");
    registry.record_failure("model/c", &failure);
    registry.record_failure("model/a", &failure);
    clock.advance(10);
    registry.record_success("model/c");

    let snapshot = registry.snapshot();
    assert_eq!(snapshot.checked_at, 1_010);
    let models: Vec<&str> = snapshot
        .entries
        .iter()
        .map(|entry| entry.model.as_str())
        .collect();
    assert_eq!(models, vec!["model/a", "model/c"]);

    // Success moved model/c to the most-recent position; adding model/b evicts
    // model/a (the oldest updated), not model/c.
    registry.record_failure("model/b", &failure);
    let remaining: Vec<String> = registry
        .snapshot()
        .entries
        .into_iter()
        .map(|entry| entry.model)
        .collect();
    assert_eq!(
        remaining,
        vec!["model/b".to_string(), "model/c".to_string()]
    );
}

#[test]
fn health_success_on_an_unknown_model_records_an_entry() {
    let clock = ManualClock::new(2_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    registry.record_success("model/new");
    let entry = registry.entry("model/new").expect("entry");
    assert_eq!(entry.state, "closed");
    assert!(entry.healthy);
    assert_eq!(entry.consecutive_failures, 0);
    assert_eq!(entry.failure_count, 0);
    assert_eq!(entry.last_failure_at, None);
    assert_eq!(entry.last_failure_code, None);
    assert_eq!(entry.last_failure_status, None);
    assert_eq!(entry.last_success_at, Some(2_000));
    assert_eq!(entry.cooldown_until, None);
    assert_eq!(entry.retry_after_ms, 0);
}

#[test]
fn health_default_entry_bound_is_512() {
    let clock = ManualClock::new(0);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::unavailable("busy").with_code("overloaded_error");
    for index in 0..600 {
        assert!(registry.record_failure(&format!("model/{index:03}"), &failure));
    }
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.entries.len(), DEFAULT_MODEL_HEALTH_MAX_ENTRIES);
    assert!(registry.entry("model/000").is_none());
    assert!(registry.entry("model/599").is_some());
}

#[test]
fn health_snapshot_sorts_with_node_icu_collation_for_punctuation_and_case() {
    // Expected order captured from the Node oracle on this machine:
    // `node -e` sorting these ids with `a.localeCompare(b)` (ICU 79.1, en-US).
    // In particular Node orders `model_1` before `model-1` (unlike code-point
    // or lowercase ordering).
    let ids = [
        "opencode/model-1",
        "opencode/model_1",
        "opencode/model.1",
        "opencode/model/1",
        "opencode/model:1",
        "opencode/model 1",
        "opencode/modelA",
        "opencode/modela",
        "opencode/model0",
        "opencode/model10",
        "opencode/model2",
        "opencode/a_b",
        "opencode/a-b",
        "opencode/a.b",
        "opencode/ab",
        "opencode/A",
        "opencode/a",
    ];
    let expected = [
        "opencode/a",
        "opencode/A",
        "opencode/a_b",
        "opencode/a-b",
        "opencode/a.b",
        "opencode/ab",
        "opencode/model 1",
        "opencode/model_1",
        "opencode/model-1",
        "opencode/model:1",
        "opencode/model.1",
        "opencode/model/1",
        "opencode/model0",
        "opencode/model10",
        "opencode/model2",
        "opencode/modela",
        "opencode/modelA",
    ];
    let clock = ManualClock::new(1_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::unavailable("busy").with_code("overloaded_error");
    for id in ids {
        assert!(registry.record_failure(id, &failure));
    }

    let snapshot = registry.snapshot();
    let models: Vec<&str> = snapshot
        .entries
        .iter()
        .map(|entry| entry.model.as_str())
        .collect();
    assert_eq!(models, expected);
}

#[test]
fn health_snapshot_serializes_with_the_admin_camel_case_shape() {
    let clock = ManualClock::new(1_000_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    registry.record_failure(
        "opencode/big-pickle",
        ApiError::new(
            429,
            opencode_api::errors::ErrorKind::RateLimitError,
            "limited",
            opencode_api::errors::ApiErrorOptions {
                code: Some("provider.free-limit".to_string()),
                retry_after_ms: Some(10_000),
                ..opencode_api::errors::ApiErrorOptions::default()
            },
        ),
    );
    let value: Value = serde_json::to_value(registry.snapshot()).expect("json");
    assert_eq!(value["checkedAt"], json!(1_000_000));
    assert_eq!(value["defaultCooldownMs"], json!(30_000));
    let entry = &value["entries"][0];
    assert_eq!(entry["model"], json!("opencode/big-pickle"));
    assert_eq!(entry["state"], json!("open"));
    assert_eq!(entry["healthy"], json!(false));
    assert_eq!(entry["consecutiveFailures"], json!(1));
    assert_eq!(entry["failureCount"], json!(1));
    assert_eq!(entry["lastFailureAt"], json!(1_000_000));
    assert_eq!(entry["lastFailureCode"], json!("provider.free-limit"));
    assert_eq!(entry["lastFailureStatus"], json!(429));
    assert_eq!(entry["lastSuccessAt"], Value::Null);
    assert_eq!(entry["cooldownUntil"], json!(1_010_000));
    assert_eq!(entry["retryAfterMs"], json!(10_000));
}

#[test]
fn model_registry_exposes_the_health_circuit_breaker() {
    let clock = ManualClock::new(1_000_000);
    let source = ScriptedSource::new();
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions {
            now: Some(clock.clock()),
            health: ModelHealthOptions::default(),
            retry_delays_ms: Some(Vec::new()),
        },
    );
    let failure = ApiError::new(
        429,
        opencode_api::errors::ErrorKind::RateLimitError,
        "Free usage limit reached.",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            retry_after_ms: Some(60_000),
            ..opencode_api::errors::ApiErrorOptions::default()
        },
    );
    let primary = "opencode/seaglass-alpha-free";

    assert!(registry.record_model_failure(primary, &failure));
    assert!(!registry.is_model_healthy(primary));
    let entry = registry.model_health(primary).expect("entry");
    assert_eq!(entry.state, "open");
    assert_eq!(entry.cooldown_until, Some(1_060_000));
    let snapshot: ModelHealthSnapshot = registry.health_snapshot();
    assert_eq!(snapshot.checked_at, 1_000_000);
    assert_eq!(snapshot.default_cooldown_ms, DEFAULT_MODEL_COOLDOWN_MS);
    assert_eq!(snapshot.entries, vec![entry]);

    clock.advance(60_000);
    assert!(registry.is_model_healthy(primary));
    registry.record_model_success(primary);
    let success = registry.model_health(primary).expect("entry");
    assert_eq!(success.consecutive_failures, 0);
    assert_eq!(success.last_success_at, Some(1_060_000));
    assert!(registry.model_health("unknown/model").is_none());
}

#[test]
fn health_registry_reset_clears_one_entry_or_all_entries() {
    let clock = ManualClock::new(1_000);
    let registry = ModelHealthRegistry::new(ModelHealthOptions {
        now: Some(clock.clock()),
        ..ModelHealthOptions::default()
    });
    let failure = ApiError::unavailable("busy").with_code("overloaded_error");
    assert!(registry.record_failure("model/a", &failure));
    assert!(registry.record_failure("model/b", &failure));

    let previous = registry.reset("model/a").expect("previous entry");
    assert_eq!(previous.model, "model/a");
    assert_eq!(previous.state, "open");
    assert!(!previous.healthy);
    assert!(registry.entry("model/a").is_none());
    assert!(registry.is_healthy("model/a"));
    assert!(registry.reset("model/a").is_none());
    assert_eq!(
        registry
            .snapshot()
            .entries
            .iter()
            .map(|entry| entry.model.as_str())
            .collect::<Vec<_>>(),
        vec!["model/b"]
    );

    let cleared = registry.reset_all();
    assert_eq!(
        cleared
            .iter()
            .map(|entry| entry.model.as_str())
            .collect::<Vec<_>>(),
        vec!["model/b"]
    );
    assert!(registry.snapshot().entries.is_empty());
    assert!(registry.is_healthy("model/b"));
    assert!(registry.reset_all().is_empty());
}

#[tokio::test]
async fn model_registry_health_reset_wrappers_normalize_and_clear() {
    let clock = ManualClock::new(1_000_000);
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.model_cache_ttl_ms = 60_000;
        config.model_aliases = aliases(&[
            ("fast", "opencode/seaglass-alpha-free#high"),
            ("friendly", "opencode/seaglass-alpha-free"),
        ]);
    });
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions {
            now: Some(clock.clock()),
            health: ModelHealthOptions::default(),
            retry_delays_ms: Some(Vec::new()),
        },
    );
    registry.list().await.expect("load catalogue");
    let failure = ApiError::new(
        429,
        opencode_api::errors::ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            retry_after_ms: Some(60_000),
            ..opencode_api::errors::ApiErrorOptions::default()
        },
    );
    let primary = "opencode/seaglass-alpha-free";
    let fallback = "opencode/big-pickle";
    assert!(registry.record_model_failure("fast", &failure));
    assert!(registry.record_model_failure(fallback, &failure));

    let previous = registry
        .reset_model_health("Seaglass Alpha Free")
        .expect("alias-resolved previous entry");
    assert_eq!(previous.model, primary);
    assert_eq!(previous.state, "open");
    assert!(registry.is_model_healthy("fast"));
    assert!(registry.model_health(primary).is_none());
    assert!(registry.reset_model_health(primary).is_none());

    let cleared = registry.reset_all_model_health();
    assert_eq!(
        cleared
            .iter()
            .map(|entry| entry.model.as_str())
            .collect::<Vec<_>>(),
        vec!["opencode/big-pickle"]
    );
    assert!(registry.health_snapshot().entries.is_empty());
    assert!(registry.is_model_healthy(fallback));
}

#[tokio::test]
async fn model_health_keys_normalize_aliases_variants_bare_and_display_names() {
    let clock = ManualClock::new(1_000_000);
    let source = ScriptedSource::new();
    let config = config_with(|config| {
        config.model_cache_ttl_ms = 60_000;
        config.model_aliases = aliases(&[
            ("fast", "opencode/seaglass-alpha-free#high"),
            ("friendly", "opencode/seaglass-alpha-free"),
        ]);
    });
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions {
            now: Some(clock.clock()),
            health: ModelHealthOptions::default(),
            retry_delays_ms: Some(Vec::new()),
        },
    );
    registry.list().await.expect("load catalogue");
    let failure = ApiError::new(
        429,
        opencode_api::errors::ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            retry_after_ms: Some(60_000),
            ..opencode_api::errors::ApiErrorOptions::default()
        },
    );
    let canonical = "opencode/seaglass-alpha-free";
    let spellings = [
        canonical,
        "seaglass-alpha-free",
        "Seaglass Alpha Free",
        "opencode/seaglass-alpha-free#high",
        "fast",
        "friendly",
    ];

    assert!(registry.record_model_failure("fast", &failure));
    for spelling in spellings {
        assert!(
            !registry.is_model_healthy(spelling),
            "{spelling} must share the canonical cooldown"
        );
    }
    let snapshot = registry.health_snapshot();
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(snapshot.entries[0].model, canonical);
    assert_eq!(snapshot.entries[0].consecutive_failures, 1);

    assert!(registry.record_model_failure("Seaglass Alpha Free", &failure));
    assert_eq!(registry.health_snapshot().entries.len(), 1);
    assert_eq!(
        registry
            .model_health("seaglass-alpha-free")
            .expect("canonical entry")
            .consecutive_failures,
        2
    );
    assert_eq!(
        registry
            .model_health("opencode/seaglass-alpha-free#low")
            .expect("variant-spelled lookup")
            .model,
        canonical
    );

    registry.record_model_success("opencode/seaglass-alpha-free#low");
    for spelling in spellings {
        assert!(
            registry.is_model_healthy(spelling),
            "{spelling} must see the canonical success"
        );
    }
    assert_eq!(
        registry
            .model_health("friendly")
            .expect("alias lookup after success")
            .consecutive_failures,
        0
    );
}

#[test]
fn fallback_ordering_prefers_healthy_candidates_without_removing_the_requested_model() {
    let clock = ManualClock::new(1_000_000);
    let source = ScriptedSource::new();
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions {
            now: Some(clock.clock()),
            health: ModelHealthOptions::default(),
            retry_delays_ms: Some(Vec::new()),
        },
    );
    let primary = "opencode/seaglass-alpha-free".to_string();
    let fallback = "opencode/big-pickle".to_string();
    let second = "opencode/hy4-flash-free".to_string();
    let candidates = vec![primary.clone(), fallback.clone(), second.clone()];
    let failure = ApiError::new(
        429,
        opencode_api::errors::ErrorKind::RateLimitError,
        "limited",
        opencode_api::errors::ApiErrorOptions {
            code: Some("provider.free-limit".to_string()),
            retry_after_ms: Some(60_000),
            ..opencode_api::errors::ApiErrorOptions::default()
        },
    );
    let overloaded = ApiError::unavailable("busy").with_code("overloaded_error");

    assert_eq!(
        registry.order_candidates_by_health(&candidates),
        candidates,
        "all healthy keeps configured order"
    );
    assert!(registry.order_candidates_by_health(&[]).is_empty());

    registry.record_model_failure(&primary, &failure);
    assert_eq!(
        registry.order_candidates_by_health(&candidates),
        vec![fallback.clone(), second.clone(), primary.clone()],
        "healthy fallbacks are preferred and the requested model moves last"
    );

    registry.record_model_failure(&fallback, &overloaded);
    assert_eq!(
        registry.order_candidates_by_health(&candidates),
        vec![second.clone(), primary.clone()],
        "an unhealthy fallback is skipped while a healthy candidate remains"
    );

    registry.record_model_failure(&second, &overloaded);
    assert_eq!(
        registry.order_candidates_by_health(&candidates),
        candidates,
        "when nothing is healthy the configured order is preserved"
    );

    let healthy_primary = vec![primary.clone(), fallback.clone()];
    registry.record_model_success(&primary);
    assert_eq!(
        registry.order_candidates_by_health(&healthy_primary),
        vec![primary.clone()],
        "an unhealthy fallback is skipped while the primary is healthy"
    );
}

// ------------------------------------------------------------------ logging ---

#[tokio::test]
async fn registry_logs_refresh_retention_and_drop_events_with_oracle_fields() {
    let source = ScriptedSource::new().models_sequence(vec![Ok(fixture_models()), Ok(Vec::new())]);
    let clock = ManualClock::new(1_000_000);
    let config = config_with(|config| {
        config.log_level = LogLevel::Debug;
        config.model_cache_ttl_ms = 1_000;
        config.allowed_models = vec!["opencode/big-pickle".to_string()];
    });
    let lines: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = lines.clone();
    let logger = Logger::with_sink(&config, move |line| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    let registry = registry_with(
        &source,
        config.clone(),
        logger,
        immediate_options(Some(clock.clock())),
    );

    assert_eq!(registry.list().await.expect("visible").len(), 1);
    clock.set(1_000_500);
    assert!(registry
        .catalog(true)
        .await
        .expect("retained")
        .models
        .is_empty());
    clock.set(1_001_501);
    assert!(registry
        .catalog(true)
        .await
        .expect("dropped")
        .models
        .is_empty());

    let records: Vec<Value> = lines
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    let refreshed = records
        .iter()
        .find(|record| record["msg"] == json!("refreshed model catalog"))
        .expect("debug refresh log");
    assert_eq!(refreshed["level"], json!(20));
    assert_eq!(refreshed["models"], json!(5), "raw upstream model count");
    assert_eq!(refreshed["agents"], json!(1));

    let keeping = records
        .iter()
        .find(|record| {
            record["msg"] == json!("OpenCode reported no models; keeping the previous catalogue")
        })
        .expect("warn keep log");
    assert_eq!(keeping["level"], json!(40));
    assert_eq!(keeping["agents"], json!(1));
    assert_eq!(
        keeping["retained"],
        json!(5),
        "raw retained count, not the filtered view"
    );

    let dropping = records
        .iter()
        .find(|record| {
            record["msg"] == json!("OpenCode reported no models; dropping the retained catalogue")
        })
        .expect("warn drop log");
    assert_eq!(dropping["level"], json!(40));
    assert_eq!(dropping["agents"], json!(1));

    // A cold start with nothing to retain logs the retry warning instead.
    let cold_source = ScriptedSource::new().models_sequence(vec![Ok(Vec::new())]);
    let cold_lines: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = cold_lines.clone();
    let cold_logger = Logger::with_sink(&config, move |line| {
        sink.lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    let cold = registry_with(
        &cold_source,
        config.clone(),
        cold_logger,
        immediate_options(None),
    );
    assert!(cold.catalog(false).await.expect("cold").models.is_empty());
    let cold_records: Vec<Value> = cold_lines
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .iter()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect();
    let retry = cold_records
        .iter()
        .find(|record| {
            record["msg"]
                == json!("OpenCode reported no models; the catalogue will be retried on the next request")
        })
        .expect("warn retry log");
    assert_eq!(retry["level"], json!(40));
    assert_eq!(retry["agents"], json!(1));
    assert!(retry.get("retained").is_none());
}

// ------------------------------------------------------------- concurrency ---

struct GatedSource {
    model_calls: Arc<AtomicUsize>,
    first_model_permits: Arc<Semaphore>,
    first_error: bool,
}

impl GatedSource {
    fn new(first_error: bool) -> Self {
        Self {
            model_calls: Arc::new(AtomicUsize::new(0)),
            first_model_permits: Arc::new(Semaphore::new(0)),
            first_error,
        }
    }
}

#[async_trait]
impl CatalogueSource for GatedSource {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        let call = self.model_calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            let _permit = self
                .first_model_permits
                .acquire()
                .await
                .expect("semaphore open");
            if self.first_error {
                return Err(
                    ApiError::unavailable("cold upstream").with_code("upstream_unreachable")
                );
            }
            Ok(fixture_models())
        } else {
            Ok(vec![make_model(
                "opencode",
                "refreshed",
                "Refreshed",
                &["text"],
                &[],
            )])
        }
    }

    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        Ok(vec![provider_info()])
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        Ok(vec![agent_info()])
    }
}

#[tokio::test]
async fn concurrent_non_forced_catalogues_share_one_in_flight_load() {
    let source = Arc::new(GatedSource::new(false));
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = Arc::new(ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        create_metrics(false),
        Logger::new(&config),
        immediate_options(None),
    ));
    let first_task = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(false).await })
    };
    let second_task = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(false).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);
    source.first_model_permits.add_permits(1);
    let first = first_task.await.expect("join").expect("catalog");
    let second = second_task.await.expect("join").expect("catalog");
    assert_eq!(first.models.len(), 5);
    assert_eq!(second.models, first.models);
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn forced_refresh_queues_behind_the_in_flight_load_and_concurrent_forces_share_it() {
    let source = Arc::new(GatedSource::new(false));
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = Arc::new(ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        create_metrics(false),
        Logger::new(&config),
        immediate_options(None),
    ));

    let initial = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(false).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);

    let forced_one = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(true).await })
    };
    let forced_two = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(true).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    // A queued force must not join or restart the older load; it waits for it.
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);

    source.first_model_permits.add_permits(1);
    let initial = initial.await.expect("join").expect("initial");
    let forced_one = forced_one.await.expect("join").expect("forced one");
    let forced_two = forced_two.await.expect("join").expect("forced two");

    assert_ne!(
        initial.models.first().map(|model| model.id.as_str()),
        Some("refreshed")
    );
    assert_eq!(forced_one.models[0].id, "refreshed");
    assert_eq!(forced_two.models, forced_one.models);
    assert_eq!(
        source.model_calls.load(Ordering::SeqCst),
        2,
        "one shared queued refresh"
    );
}

#[tokio::test]
async fn dropping_a_catalogue_caller_does_not_wedge_the_shared_load() {
    let source = Arc::new(GatedSource::new(false));
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = Arc::new(ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        create_metrics(false),
        Logger::new(&config),
        immediate_options(None),
    ));
    let caller = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(false).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);

    // The request that started the load goes away (client disconnect); the
    // spawned load must still finish and clear the in-flight slot.
    caller.abort();
    let _ = caller.await;
    source.first_model_permits.add_permits(1);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if registry.cached().is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "aborted caller left the catalogue load wedged"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(registry.cached().expect("cached").models.len(), 5);
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);
    // A later caller reads the cached catalogue without another load.
    assert_eq!(registry.list().await.expect("list").len(), 5);
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn queued_forced_refresh_runs_after_a_failed_in_flight_load() {
    let source = Arc::new(GatedSource::new(true));
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = Arc::new(ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        create_metrics(false),
        Logger::new(&config),
        immediate_options(None),
    ));
    let initial = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(false).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let forced = {
        let registry = registry.clone();
        tokio::spawn(async move { registry.catalog(true).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);

    source.first_model_permits.add_permits(1);
    let initial = initial
        .await
        .expect("join")
        .expect_err("initial load fails");
    assert_eq!(initial.code, "upstream_unreachable");
    let forced = forced
        .await
        .expect("join")
        .expect("queued refresh succeeds");
    assert_eq!(forced.models[0].id, "refreshed");
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(registry.cached().expect("cached").models[0].id, "refreshed");
}

struct StallingAfterModelErrorSource {
    model_calls: Arc<AtomicUsize>,
    provider_calls: Arc<AtomicUsize>,
    agent_calls: Arc<AtomicUsize>,
    provider_finished: Arc<AtomicUsize>,
    agent_finished: Arc<AtomicUsize>,
    release: Arc<Semaphore>,
}

impl StallingAfterModelErrorSource {
    fn new() -> Self {
        Self {
            model_calls: Arc::new(AtomicUsize::new(0)),
            provider_calls: Arc::new(AtomicUsize::new(0)),
            agent_calls: Arc::new(AtomicUsize::new(0)),
            provider_finished: Arc::new(AtomicUsize::new(0)),
            agent_finished: Arc::new(AtomicUsize::new(0)),
            release: Arc::new(Semaphore::new(0)),
        }
    }
}

#[async_trait]
impl CatalogueSource for StallingAfterModelErrorSource {
    async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        Err(ApiError::unavailable("catalogue down").with_code("upstream_unreachable"))
    }

    async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        self.provider_calls.fetch_add(1, Ordering::SeqCst);
        let _permit = self.release.acquire().await.expect("semaphore open");
        self.provider_finished.fetch_add(1, Ordering::SeqCst);
        Ok(vec![provider_info()])
    }

    async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        self.agent_calls.fetch_add(1, Ordering::SeqCst);
        let _permit = self.release.acquire().await.expect("semaphore open");
        self.agent_finished.fetch_add(1, Ordering::SeqCst);
        Ok(vec![agent_info()])
    }
}

#[tokio::test]
async fn model_list_error_settles_before_stalled_provider_and_agent_requests() {
    let source = Arc::new(StallingAfterModelErrorSource::new());
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = ModelRegistry::from_source(
        source.clone(),
        config.clone(),
        create_metrics(false),
        Logger::new(&config),
        immediate_options(None),
    );

    let started = Instant::now();
    let error = tokio::time::timeout(Duration::from_millis(250), registry.catalog(false))
        .await
        .expect("model-list error must settle without waiting for provider/agent")
        .expect_err("catalogue fails");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "upstream_unreachable");
    assert_eq!(error.message, "catalogue down");
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "model-list rejection was delayed by provider/agent requests: {:?}",
        started.elapsed()
    );
    assert!(registry.cached().is_none());

    // The provider/agent requests were started independently and are still
    // pending after the model error was returned.
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(source.model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(source.provider_calls.load(Ordering::SeqCst), 1);
    assert_eq!(source.agent_calls.load(Ordering::SeqCst), 1);
    assert_eq!(source.provider_finished.load(Ordering::SeqCst), 0);
    assert_eq!(source.agent_finished.load(Ordering::SeqCst), 0);

    // Release the stalled calls: they settle on their own and their results are
    // simply discarded, like the oracle's detached `.catch(() => [])` promises.
    source.release.add_permits(2);
    let deadline = Instant::now() + Duration::from_secs(1);
    while source.provider_finished.load(Ordering::SeqCst) < 1
        || source.agent_finished.load(Ordering::SeqCst) < 1
    {
        assert!(
            Instant::now() < deadline,
            "stalled provider/agent calls did not settle independently"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(registry.cached().is_none());
}

// ------------------------------------------------ real client over fake HTTP ---

struct StaticUpstream {
    endpoint: UpstreamEndpoint,
}

#[async_trait]
impl UpstreamControl for StaticUpstream {
    async fn resolve(&self) -> Result<UpstreamEndpoint, ApiError> {
        Ok(self.endpoint.clone())
    }

    fn mark_stale(&self, _reason: &str, _generation: Option<u64>) {}

    fn reprobe(&self, _reason: &str, _generation: Option<u64>) {}

    fn status(&self) -> UpstreamStatus {
        UpstreamStatus {
            ready: true,
            source: Some(self.endpoint.source),
            url: Some(self.endpoint.url.to_string()),
            pid: None,
            binary: None,
            last_error: None,
            last_started_at: None,
            stderr_tail: Vec::new(),
        }
    }
}

fn model_json(model: &ModelInfo) -> Value {
    json!({
        "id": model.id,
        "modelID": model.model_id,
        "providerID": model.provider_id,
        "canonical": "opencode",
        "type": "chat",
        "name": model.name,
        "capabilities": {
            "tools": true,
            "input": model.capabilities.input.clone(),
            "output": ["text"],
            "temperature": true,
        },
        "variants": model.variants.iter().map(|variant| json!({ "id": variant.id })).collect::<Vec<_>>(),
        "time": { "released": 1_700_000_000_000_u64 },
        "cost": [],
        "status": "active",
        "enabled": true,
        "limit": { "context": 200_000, "output": 8192 },
    })
}

#[tokio::test]
async fn model_registry_drives_the_real_client_over_a_fake_upstream() {
    let models = fixture_models();
    let fake = FakeUpstream::start(
        UpstreamScript::empty()
            .route(
                ScriptedRoute::exact("GET", "/api/model")
                    .respond(ScriptedResponse::ok(json!({ "data": [] })))
                    .respond(ScriptedResponse::ok(json!({
                        "location": { "directory": "/tmp" },
                        "data": models.iter().map(model_json).collect::<Vec<_>>(),
                    }))),
            )
            .json_route(
                "GET",
                "/api/provider",
                200,
                json!({ "data": [{
                    "id": "opencode",
                    "name": "OpenCode",
                    "activation": "enabled",
                    "package": "@opencode/ai/providers/openai-compatible",
                }] }),
            )
            .json_route(
                "GET",
                "/api/agent",
                200,
                json!({ "data": [{ "id": "build", "name": "Build", "mode": "primary", "hidden": false, "request": {} }] }),
            ),
    )
    .await;

    let endpoint = UpstreamEndpoint {
        url: Url::parse(fake.url()).expect("url"),
        password: Some(fake.password().to_string()),
        source: EndpointSource::Env,
        binary: None,
        pid: None,
        version: None,
        generation: 0,
    };
    let upstream: Arc<dyn UpstreamControl> = Arc::new(StaticUpstream { endpoint });
    let mut config = base_config();
    config.upstream_url = Some(fake.url().to_string());
    config.upstream_password = Some(fake.password().to_string());
    config.model_cache_ttl_ms = 60_000;
    let metrics: Metrics = create_metrics(false);
    let client = OpencodeClient::new(
        config.clone(),
        upstream,
        metrics.clone(),
        Logger::new(&config),
    );
    let registry = ModelRegistry::with_options(
        client,
        config.clone(),
        metrics.clone(),
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    // First `/api/model` answer is empty: the registry retries after 250 ms and
    // gets the populated catalogue. Providers/agents were non-empty and are not
    // refetched.
    let catalog: ModelCatalog = registry.catalog(false).await.expect("catalog");
    assert_eq!(catalog.models.len(), 5);
    assert_eq!(catalog.providers.len(), 1);
    assert_eq!(catalog.agents.len(), 1);
    assert_eq!(fake.requests_for_path("/api/model").len(), 2);
    assert_eq!(fake.requests_for_path("/api/provider").len(), 1);
    assert_eq!(fake.requests_for_path("/api/agent").len(), 1);
    assert!(fake.saw_authorized("GET", "/api/model"));

    // The populated catalogue is cached for the TTL.
    assert_eq!(registry.list().await.expect("list").len(), 5);
    assert_eq!(fake.requests_for_path("/api/model").len(), 2);
    assert_eq!(
        metrics
            .upstream_requests
            .get(&[("operation", "model.list"), ("outcome", "success")]),
        2.0
    );
    assert_eq!(
        metrics
            .upstream_requests
            .get(&[("operation", "provider.list"), ("outcome", "success")]),
        1.0
    );
    assert_eq!(
        metrics
            .upstream_requests
            .get(&[("operation", "agent.list"), ("outcome", "success")]),
        1.0
    );

    let resolved: ResolvedModel = registry
        .resolve("opencode/deepseek-v4.1-flash-free#high")
        .await
        .expect("resolve");
    assert_eq!(resolved.canonical, "opencode/deepseek-v4.1-flash-free");
    assert_eq!(resolved.variant, Some("high".to_string()));
    let info = resolved.info.expect("info");
    assert_eq!(info.capabilities.input, vec!["text", "image"]);
    assert_eq!(
        registry.variants_of(&info),
        vec![
            "default".to_string(),
            "low".to_string(),
            "high".to_string(),
            "max".to_string()
        ]
    );
    assert!(registry.supports_input(&info, "image"));
    assert!(!registry.supports_input(&info, "audio"));
    assert_eq!(
        registry
            .find("big-pickle")
            .await
            .expect("find")
            .expect("entry")
            .name,
        "Big Pickle"
    );
    let format = registry
        .find("big-pickle")
        .await
        .expect("find")
        .expect("entry")
        .model_id;
    assert_eq!(format, "big-pickle");
}

#[tokio::test]
async fn model_list_http_error_returns_before_stalled_provider_and_agent_responses() {
    let fake = FakeUpstream::start(
        UpstreamScript::empty()
            .json_route(
                "GET",
                "/api/model",
                503,
                json!({ "type": "provider.unavailable", "message": "catalogue down" }),
            )
            .route(
                ScriptedRoute::exact("GET", "/api/provider").respond(
                    ScriptedResponse::ok(json!({ "data": [{
                        "id": "opencode",
                        "name": "OpenCode",
                        "activation": "enabled",
                        "package": "@opencode/ai/providers/openai-compatible",
                    }] }))
                    .delayed(Duration::from_millis(400)),
                ),
            )
            .route(
                ScriptedRoute::exact("GET", "/api/agent").respond(
                    ScriptedResponse::ok(json!({ "data": [{ "id": "build", "name": "Build", "mode": "primary", "hidden": false, "request": {} }] }))
                        .delayed(Duration::from_millis(400)),
                ),
            ),
    )
    .await;

    let endpoint = UpstreamEndpoint {
        url: Url::parse(fake.url()).expect("url"),
        password: Some(fake.password().to_string()),
        source: EndpointSource::Env,
        binary: None,
        pid: None,
        version: None,
        generation: 0,
    };
    let upstream: Arc<dyn UpstreamControl> = Arc::new(StaticUpstream { endpoint });
    let mut config = base_config();
    config.upstream_url = Some(fake.url().to_string());
    config.upstream_password = Some(fake.password().to_string());
    config.model_cache_ttl_ms = 60_000;
    let metrics: Metrics = create_metrics(false);
    let client = OpencodeClient::new(
        config.clone(),
        upstream,
        metrics.clone(),
        Logger::new(&config),
    );
    let registry = ModelRegistry::with_options(
        client,
        config.clone(),
        metrics,
        Logger::new(&config),
        ModelRegistryOptions::default(),
    );

    let started = Instant::now();
    let error = tokio::time::timeout(Duration::from_millis(250), registry.catalog(false))
        .await
        .expect("model-list 503 must settle despite stalled provider/agent responses")
        .expect_err("catalogue fails");
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "provider.unavailable");
    assert_eq!(error.message, "catalogue down");
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "HTTP model-list error was delayed by provider/agent responses: {:?}",
        started.elapsed()
    );
    assert!(registry.cached().is_none());
    assert_eq!(fake.requests_for_path("/api/model").len(), 1);

    // The provider and agent requests were already issued and continue
    // independently; the fake upstream answers them after its 400 ms delay.
    assert!(
        fake.wait_for_request("/api/provider", Duration::from_millis(250))
            .await
            .is_some(),
        "provider request should be in flight: {}",
        fake.request_summary()
    );
    assert!(
        fake.wait_for_request("/api/agent", Duration::from_millis(250))
            .await
            .is_some(),
        "agent request should be in flight: {}",
        fake.request_summary()
    );
    assert!(fake.saw_authorized("GET", "/api/provider"));
    assert!(fake.saw_authorized("GET", "/api/agent"));
}

// ------------------------------------------------------- free helper checks ---

#[test]
fn free_fallback_order_helper_matches_the_registry_method() {
    let candidates = vec![
        "primary".to_string(),
        "fallback-a".to_string(),
        "fallback-b".to_string(),
    ];
    let healthy = |model: &str| model != "primary";
    assert_eq!(
        order_candidates_by_health(&candidates, healthy),
        vec![
            "fallback-a".to_string(),
            "fallback-b".to_string(),
            "primary".to_string()
        ]
    );
    assert_eq!(
        order_candidates_by_health(&candidates, |_| false),
        candidates
    );
    assert_eq!(
        order_candidates_by_health(&candidates, |model| model == "primary"),
        vec!["primary".to_string()]
    );
}

#[test]
fn registry_options_allow_clock_and_retry_overrides_for_tests() {
    let clock = ManualClock::new(42);
    let config = base_config();
    let source = ScriptedSource::new();
    let registry = registry_with(
        &source,
        config.clone(),
        Logger::new(&config),
        ModelRegistryOptions {
            now: Some(clock.clock()),
            health: ModelHealthOptions::default(),
            retry_delays_ms: Some(vec![0]),
        },
    );
    // The injected clock drives the health circuit breaker.
    registry.record_model_failure("model/x", ApiError::unavailable("busy"));
    assert_eq!(
        registry.health_snapshot().checked_at,
        42,
        "registry clock must drive the health breaker"
    );
    assert!(
        registry
            .metrics()
            .upstream_requests
            .get(&[("operation", "none"), ("outcome", "none")])
            == 0.0
    );
}

// Keep the test-local helper honest without exposing it to production code.
#[tokio::test]
async fn scripted_source_is_shared_across_registry_clones() {
    let source = ScriptedSource::new();
    let config = config_with(|config| config.model_cache_ttl_ms = 60_000);
    let registry = make_registry(&source, config.clone());
    let clone = registry.clone();
    assert_eq!(registry.list().await.expect("list").len(), 5);
    assert_eq!(clone.list().await.expect("list").len(), 5);
    assert_eq!(
        source.model_calls(),
        1,
        "a clone shares the cache and in-flight state"
    );
}
