//! Upstream OpenCode server discovery, supervision, HTTP client, TLS roots,
//! sticky session cache, turn registry and (in later tasks) event hub and
//! completion orchestration.

pub mod client;
pub mod completion;
pub mod discovery;
pub mod events;
pub mod health;
pub mod models;
pub mod process;
pub mod sessions;
pub mod tls;
pub mod turns;

pub use client::{
    GenerateOptions, GenerateResult, GetMessagesOptions, HttpMethod, OpencodeClient,
    OpencodeClientOptions, PromptAcknowledgement, RequestOptions, CATALOGUE_TIMEOUT_MS,
};
pub use completion::{
    aggregate_completion_events, build_prompt, collect_completion, collect_completion_core,
    estimate_prompt_tokens, render_prompt_preamble, render_prompt_sections, run_completion,
    run_completion_core, CompletionAggregator, CompletionDeps, CompletionOptions, CompletionRunner,
    EventStream, Orchestrator, BRIDGE_DENIED_ACTIONS, DEFAULT_STREAM_GAP_GRACE_MS,
    MAX_QUEUED_EVENTS, RECONCILE_MIN_TIMEOUT_MS, RECONCILE_TIMEOUT_MS,
};
pub use discovery::{
    find_opencode_binary, is_process_alive, read_service_descriptor, service_descriptor_paths,
    DiscoveryContext, Platform, ServiceDescriptor,
};
pub use events::{
    EventEnvelope, EventFrameDropCounts, EventFrameDropReason, EventHub, EventHubHook,
    EventHubOptions, EventListener, EventStreamSnapshot, EventSubscription, ReconnectGuard,
    ReconnectListener, ReconnectReason, SubscriptionGuard, DEFAULT_ENSURE_CONNECTED_MS,
    HEALTHY_CONNECTION_MS, HEARTBEAT_INTERVAL_MS, IDLE_READ_TIMEOUT_MS, INITIAL_RECONNECT_DELAY_MS,
    MAX_FRAME_BUFFER_BYTES, MAX_RECONNECT_DELAY_MS,
};
pub use health::{
    is_retryable_model_failure, system_clock, Clock, ModelFailureLike, ModelHealthEntry,
    ModelHealthOptions, ModelHealthRegistry, ModelHealthSnapshot, DEFAULT_MODEL_COOLDOWN_MS,
    DEFAULT_MODEL_HEALTH_MAX_ENTRIES,
};
pub use models::{
    modality_for_attachment_kind, order_candidates_by_health, CatalogueSource, ModelCatalog,
    ModelRegistry, ModelRegistryOptions, ResolvedModel, DEFAULT_VARIANT,
};
pub use process::{
    basic_auth_header, display_upstream_url, probe_endpoint, probe_endpoint_with_extra_ca,
    redact_upstream_secret, DiscoverFn, DiscoverFuture, EndpointSource, FindBinaryFn, OutputTail,
    ProbeFn, ProbeFuture, ProbeResult, StderrTail, UpstreamControl, UpstreamEndpoint,
    UpstreamProcess, UpstreamProcessOptions, UpstreamStatus, MAX_LOG_PARTIAL_LINE_CHARS,
    PROBE_TIMEOUT_MS, START_BACKOFF_BASE_MS, START_BACKOFF_MAX_MS, STDERR_TAIL_LINES,
};
pub use sessions::{
    derive_key, hash_messages, hash_tools, session_hash_stats, AcquireInput, AcquireReason,
    AcquireResult, SessionClock, SessionEvictionSink, SessionHashStats, SessionRecord,
    SessionStore, SessionStoreOptions, DEFAULT_SAVE_DEBOUNCE_MS, DEFAULT_SWEEP_INTERVAL_MS,
    MAX_CANDIDATES_PER_ROOT, MAX_PENDING_EVICTIONS, PERSIST_VERSION, SESSION_HASH_STATS,
    UNKNOWN_PERMISSION_PROFILE, UNKNOWN_TOOLS_HASH,
};
pub use tls::{
    apply_env_tls, apply_tls, build_client, extra_ca_certs_path, load_extra_ca_certs,
    TlsConfigError, NODE_EXTRA_CA_CERTS_ENV,
};
pub use turns::{
    operator_cancellation_error, ActiveTurnInfo, RegisterTurnInput, RegisteredTurn, TurnListFilter,
    TurnPatch, TurnPhase, TurnRegistry,
};
