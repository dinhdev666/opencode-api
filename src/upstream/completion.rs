//! Completion orchestrator core.
//!
//! Port of the core half of `src/upstream/completion.ts`: model resolution,
//! prompt composition, session acquisition, the upstream turn state machine,
//! event interpretation and the buffered aggregator. The operational wrapper
//! (fallback, usage ledger, audit line, turn registry) is layered on top in a
//! later task.
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::Stream;
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::adapter::common::reasoning::{
    resolve_variant, ResolveVariantInput, VariantDecision, DEFAULT_VARIANT,
};
use crate::adapter::common::tools::{
    create_tool_bridge, render_transcript, ToolBridge, ToolCallFilter,
};
use crate::adapter::common::usage::{
    add_usage, estimate_conversation_tokens, estimate_tokens, to_usage, EMPTY_USAGE,
};
use crate::config::{Config, PermissionRule};
use crate::errors::{from_structured_error, ApiError, ApiErrorOptions, ErrorKind};
use crate::logger::{LogFields, Logger};
use crate::metrics::{metric_error_code_with_logger, Metrics};
use crate::types::{
    AssistantMessage, AssistantPart, Attachment, CollectedCompletion, CompletionEvent,
    FinishReason, InternalMessage, InternalRequest, Message, MessageRole, NativeToolActivity,
    NativeToolStatus, OpencodeFinish, OutputOrderItem, PromptFileAttachment, PromptFileSource,
    ResponseFormat, StructuredError, TokenCache, TokenUsage, ToolCall, Usage,
};
use crate::upstream::client::{GetMessagesOptions, OpencodeClient};
use crate::upstream::events::{EventEnvelope, EventHub, EventSubscription};
use crate::upstream::models::{ModelRegistry, ResolvedModel};
use crate::upstream::sessions::{hash_tools, AcquireInput, SessionStore};
use crate::upstream::turns::{
    operator_cancellation_error, RegisterTurnInput, TurnPatch, TurnPhase, TurnRegistry,
};
use crate::usage::{LedgerOutcome, UsageLedger, UsageLedgerEntry};
use crate::util::number_or_zero;
use crate::CancelToken;

/// Built-in OpenCode tool actions denied for sessions whose tools are bridged
/// through the prompt.
pub const BRIDGE_DENIED_ACTIONS: [&str; 8] = [
    "bash",
    "webfetch",
    "websearch",
    "edit",
    "write",
    "patch",
    "task",
    "skill",
];

/// Default grace window after an event-stream reconnect when configuration
/// did not supply one.
pub const DEFAULT_STREAM_GAP_GRACE_MS: u64 = 5_000;
/// Upper bound on the best-effort message reconciliation after a gap.
pub const RECONCILE_TIMEOUT_MS: u64 = 2_000;
/// Legacy lower bound retained for API compatibility; reconciliation now
/// clamps strictly to the remaining request budget.
pub const RECONCILE_MIN_TIMEOUT_MS: u64 = 250;
/// Frames a single completion may buffer for a slow consumer.
pub const MAX_QUEUED_EVENTS: u64 = 10_000;
/// Lowest value that can plausibly be an epoch-millisecond stamp.
const EPOCH_MS_FLOOR: i64 = 1_000_000_000_000;

const CONTINUATION_PROMPT: &str = "Produce the next assistant message.";

/// Dependencies of one completion turn.
#[derive(Clone)]
pub struct CompletionDeps {
    pub client: OpencodeClient,
    pub events: EventHub,
    pub models: ModelRegistry,
    pub sessions: SessionStore,
    pub config: Config,
    pub log: Logger,
    pub metrics: Metrics,
}

/// Per-call options for a completion turn.
#[derive(Clone, Default)]
pub struct CompletionOptions {
    pub signal: Option<CancelToken>,
    pub request_id: Option<String>,
    pub key_fingerprint: Option<String>,
    /// Optional pre-built abort reason. When it carries
    /// `request_cancelled` (operator cancellation) the core preserves it;
    /// otherwise an aborted caller is reported as `499 timeout_error`
    /// `Client disconnected.` exactly like the oracle.
    pub abort_error: Option<ApiError>,
    /// Optional dynamic cancellation-reason lookup used by the operational
    /// wrapper when either the caller or an operator can cancel the turn.
    pub abort_error_resolver: Option<Arc<dyn Fn() -> Option<ApiError> + Send + Sync>>,
    /// Internal seam set by the core immediately before emitting a pre-flight
    /// error event (model resolution or initial session preparation). The
    /// wrapper uses it to apply catch semantics without changing the public
    /// `CompletionEvent` wire shape.
    pub preflight_error_marker: Option<Arc<AtomicBool>>,
}

impl std::fmt::Debug for CompletionOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CompletionOptions")
            .field("has_signal", &self.signal.is_some())
            .field("request_id", &self.request_id)
            .field("key_fingerprint", &self.key_fingerprint)
            .field("abort_error", &self.abort_error)
            .field(
                "has_abort_error_resolver",
                &self.abort_error_resolver.is_some(),
            )
            .field(
                "has_preflight_error_marker",
                &self.preflight_error_marker.is_some(),
            )
            .finish()
    }
}

/// Normalised event stream returned by [`run_completion_core`].
pub type EventStream = Pin<Box<dyn Stream<Item = CompletionEvent> + Send>>;

/// Run one completion, emitting normalised events.
///
/// Pre-flight failures surface as a leading [`CompletionEvent::Error`] with no
/// usage; failures after the upstream turn starts carry the accumulated usage
/// and provider cost on the error event, mirroring the oracle's generator.
pub fn run_completion_core(
    request: InternalRequest,
    deps: CompletionDeps,
    options: CompletionOptions,
) -> EventStream {
    let (sender, receiver) = mpsc::channel::<CompletionEvent>(1);
    let (request_tx, request_rx) = mpsc::unbounded_channel::<()>();
    let consumer_cancel = CancelToken::new();
    let task_cancel = consumer_cancel.clone();
    let sink = EventSink {
        sender,
        requests: Arc::new(tokio::sync::Mutex::new(request_rx)),
        permit_held: Arc::new(AtomicBool::new(false)),
    };
    tokio::spawn(async move {
        run_core(request, deps, options, sink, task_cancel).await;
    });
    Box::pin(CompletionReceiver {
        inner: ReceiverStream::new(receiver),
        requests: request_tx,
        granted: false,
        cancel: consumer_cancel,
    })
}

struct CompletionReceiver {
    inner: ReceiverStream<CompletionEvent>,
    requests: mpsc::UnboundedSender<()>,
    granted: bool,
    cancel: CancelToken,
}

impl Stream for CompletionReceiver {
    type Item = CompletionEvent;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if let Poll::Ready(item) = Pin::new(&mut this.inner).poll_next(context) {
            this.granted = false;
            return Poll::Ready(item);
        }
        if !this.granted && this.requests.send(()).is_ok() {
            this.granted = true;
        }
        Poll::Pending
    }
}

impl Drop for CompletionReceiver {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[derive(Clone)]
struct EventSink {
    sender: mpsc::Sender<CompletionEvent>,
    requests: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<()>>>,
    permit_held: Arc<AtomicBool>,
}

impl EventSink {
    async fn wait_request(&self) -> bool {
        let mut requests = self.requests.lock().await;
        requests.recv().await.is_some()
    }

    async fn send(&self, event: CompletionEvent) -> Result<(), ()> {
        if !self.permit_held.swap(false, Ordering::SeqCst) {
            let mut requests = self.requests.lock().await;
            if requests.recv().await.is_none() {
                return Err(());
            }
        }
        if self.sender.send(event).await.is_err() {
            return Err(());
        }
        // Suspend after the yield until the consumer asks for the next event,
        // exactly like an async generator: code that follows an emitted event
        // (metrics, session commit) must not run on an abandoned stream.
        let mut requests = self.requests.lock().await;
        if requests.recv().await.is_none() {
            return Err(());
        }
        self.permit_held.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// Run a completion core turn and aggregate its events into one response.
pub async fn collect_completion_core(
    request: InternalRequest,
    deps: CompletionDeps,
    options: CompletionOptions,
) -> Result<CollectedCompletion, ApiError> {
    let mut aggregator = CompletionAggregator::new(&request, deps.config.agent.clone());
    let mut stream = run_completion_core(request, deps, options);
    while let Some(event) = futures_util::StreamExt::next(&mut stream).await {
        aggregator.apply(event)?;
    }
    Ok(aggregator.result())
}

/// Pure event consumer shared by [`collect_completion_core`] and callers that
/// already hold a normalised event list.
pub struct CompletionAggregator {
    result: CollectedCompletion,
    saw_text_output: bool,
    saw_reasoning_output: bool,
}

impl CompletionAggregator {
    pub fn new(request: &InternalRequest, default_agent: String) -> Self {
        Self {
            result: CollectedCompletion {
                text: String::new(),
                reasoning: String::new(),
                calls: Vec::new(),
                finish_reason: FinishReason::Stop,
                usage: EMPTY_USAGE,
                session_id: String::new(),
                message_id: String::new(),
                model: request.model.clone(),
                agent: request.agent.clone().unwrap_or(default_agent),
                reasoning_enabled: false,
                reused_session: false,
                native_tools: Vec::new(),
                output_order: Vec::new(),
                ..Default::default()
            },
            saw_text_output: false,
            saw_reasoning_output: false,
        }
    }

    /// Fold one normalised completion event into the aggregate.
    pub fn apply(&mut self, event: CompletionEvent) -> Result<(), ApiError> {
        match event {
            CompletionEvent::Start {
                session_id,
                message_id,
                model,
                variant,
                agent,
                reused_session,
                reasoning_enabled,
                note,
                fallback_from,
                fallback_attempts,
            } => {
                self.result.session_id = session_id;
                self.result.message_id = message_id;
                self.result.model = model;
                if let Some(agent) = agent {
                    self.result.agent = agent;
                }
                self.result.variant = variant;
                self.result.reasoning_enabled = reasoning_enabled;
                self.result.reused_session = reused_session;
                self.result.note = note;
                if fallback_from.is_some() {
                    self.result.fallback_from = fallback_from;
                }
                if fallback_attempts.is_some() {
                    self.result.fallback_attempts = fallback_attempts;
                }
            }
            CompletionEvent::TextDelta { text, .. } => {
                if !text.is_empty() && !self.saw_text_output {
                    self.saw_text_output = true;
                    self.result.output_order.push(OutputOrderItem::Text);
                }
                self.result.text.push_str(&text);
            }
            CompletionEvent::TextEnd { text, .. } => {
                if utf16_len(&text) > utf16_len(&self.result.text) {
                    if !self.saw_text_output {
                        self.saw_text_output = true;
                        self.result.output_order.push(OutputOrderItem::Text);
                    }
                    self.result.text = text;
                }
            }
            CompletionEvent::ReasoningDelta { text, .. } => {
                if !text.is_empty() && !self.saw_reasoning_output {
                    self.saw_reasoning_output = true;
                    self.result.output_order.push(OutputOrderItem::Reasoning);
                }
                self.result.reasoning.push_str(&text);
            }
            CompletionEvent::ReasoningEnd { text, .. } => {
                if utf16_len(&text) > utf16_len(&self.result.reasoning) {
                    if !self.saw_reasoning_output {
                        self.saw_reasoning_output = true;
                        self.result.output_order.push(OutputOrderItem::Reasoning);
                    }
                    self.result.reasoning = text;
                }
            }
            CompletionEvent::ToolCalls { calls } => {
                self.result.calls.extend(calls);
            }
            CompletionEvent::NativeTool { activity } => {
                self.result.native_tools.push(activity);
            }
            CompletionEvent::Usage { usage } => {
                self.result.usage = usage;
            }
            CompletionEvent::End {
                finish_reason,
                usage,
                message_id,
                raw_finish: _,
                cost,
            } => {
                self.result.finish_reason = finish_reason;
                self.result.usage = usage;
                if !message_id.is_empty() {
                    self.result.message_id = message_id;
                }
                if cost.is_some() {
                    self.result.cost = cost;
                }
            }
            CompletionEvent::Error { error, .. } => return Err(error),
        }
        Ok(())
    }

    /// Snapshot of the aggregate after the events applied so far.
    pub fn result(&self) -> CollectedCompletion {
        self.result.clone()
    }
}

/// Aggregate a complete event list without driving the completion runner.
pub fn aggregate_completion_events(
    request: &InternalRequest,
    events: impl IntoIterator<Item = CompletionEvent>,
    default_agent: impl Into<String>,
) -> Result<CollectedCompletion, ApiError> {
    let mut aggregator = CompletionAggregator::new(request, default_agent.into());
    for event in events {
        aggregator.apply(event)?;
    }
    Ok(aggregator.result())
}

// ------------------------------------------------------ operational wrapper ---

/// Streaming and buffered completion entry points consumed by every surface.
///
/// Both methods are object-safe so the server can hold a scripted runner in
/// tests and the production orchestrator in the same slot.
pub trait CompletionRunner: Send + Sync {
    /// Run one completion and return the normalised event stream.
    fn run(&self, request: InternalRequest, options: CompletionOptions) -> EventStream;

    /// Run one completion and aggregate its events into one response.
    fn collect(
        &self,
        request: InternalRequest,
        options: CompletionOptions,
    ) -> Pin<Box<dyn Future<Output = Result<CollectedCompletion, ApiError>> + Send>>;
}

/// Production [`CompletionRunner`] wiring the core orchestrator to the process
/// usage ledger and the active-turn registry.
#[derive(Clone)]
pub struct Orchestrator {
    deps: CompletionDeps,
    usage: Option<UsageLedger>,
    turns: Option<TurnRegistry>,
}

impl Orchestrator {
    /// Build an orchestrator from the core dependencies only.
    pub fn new(deps: CompletionDeps) -> Self {
        Self {
            deps,
            usage: None,
            turns: None,
        }
    }

    /// Attach the process usage ledger that settles each admitted turn.
    pub fn with_usage(mut self, usage: UsageLedger) -> Self {
        self.usage = Some(usage);
        self
    }

    /// Attach the active-turn registry used for inventory and cancellation.
    pub fn with_turns(mut self, turns: TurnRegistry) -> Self {
        self.turns = Some(turns);
        self
    }

    /// The core dependencies behind this orchestrator.
    pub fn deps(&self) -> &CompletionDeps {
        &self.deps
    }
}

impl From<CompletionDeps> for Orchestrator {
    fn from(deps: CompletionDeps) -> Self {
        Self::new(deps)
    }
}

impl CompletionRunner for Orchestrator {
    fn run(&self, request: InternalRequest, options: CompletionOptions) -> EventStream {
        Box::pin(CompletionStream::new(request, self.clone(), options))
    }

    fn collect(
        &self,
        request: InternalRequest,
        options: CompletionOptions,
    ) -> Pin<Box<dyn Future<Output = Result<CollectedCompletion, ApiError>> + Send>> {
        let orchestrator = self.clone();
        Box::pin(async move {
            let mut aggregator =
                CompletionAggregator::new(&request, orchestrator.deps.config.agent.clone());
            let mut stream = orchestrator.run(request, options);
            while let Some(event) = futures_util::StreamExt::next(&mut stream).await {
                aggregator.apply(event)?;
            }
            Ok(aggregator.result())
        })
    }
}

impl<T: CompletionRunner + ?Sized> CompletionRunner for Arc<T> {
    fn run(&self, request: InternalRequest, options: CompletionOptions) -> EventStream {
        self.as_ref().run(request, options)
    }

    fn collect(
        &self,
        request: InternalRequest,
        options: CompletionOptions,
    ) -> Pin<Box<dyn Future<Output = Result<CollectedCompletion, ApiError>> + Send>> {
        self.as_ref().collect(request, options)
    }
}

/// Run one completion through the operational wrapper.
///
/// Accepts either an [`Orchestrator`] or plain [`CompletionDeps`]. The stream is
/// lazy like the oracle's async generator: metrics, turn registration and the
/// ledger settle begin on the first poll, and dropping it after that settles the
/// turn as `cancelled`.
pub fn run_completion(
    request: InternalRequest,
    deps: impl Into<Orchestrator>,
    options: CompletionOptions,
) -> EventStream {
    deps.into().run(request, options)
}

/// Run one completion through the wrapper and aggregate its events.
pub fn collect_completion(
    request: InternalRequest,
    deps: impl Into<Orchestrator>,
    options: CompletionOptions,
) -> Pin<Box<dyn Future<Output = Result<CollectedCompletion, ApiError>> + Send>> {
    deps.into().collect(request, options)
}

struct CompletionStream {
    request: InternalRequest,
    orchestrator: Orchestrator,
    options: CompletionOptions,
    started: bool,
    cleaned: bool,
    started_at: Option<Instant>,
    active_inc: bool,
    turn_id: Option<String>,
    watcher: Option<tokio::task::JoinHandle<()>>,
    core_options: CompletionOptions,
    preflight_marker: Option<Arc<AtomicBool>>,
    candidates: Vec<String>,
    index: usize,
    current: Option<EventStream>,
    attempt_emitted: bool,
    attempts: u32,
    model: String,
    session_id: String,
    reused_session: bool,
    latest_usage: Usage,
    latest_cost: Option<f64>,
    finish_reason: Option<FinishReason>,
    first_token_seconds: Option<f64>,
    observed_first_token: bool,
    used_fallback: bool,
    settled: bool,
    terminating: bool,
}

impl CompletionStream {
    fn new(
        request: InternalRequest,
        orchestrator: Orchestrator,
        options: CompletionOptions,
    ) -> Self {
        let model = request.model.clone();
        Self {
            request,
            orchestrator,
            options,
            started: false,
            cleaned: false,
            started_at: None,
            active_inc: false,
            turn_id: None,
            watcher: None,
            core_options: CompletionOptions::default(),
            preflight_marker: None,
            candidates: Vec::new(),
            index: 0,
            current: None,
            attempt_emitted: false,
            attempts: 0,
            model,
            session_id: String::new(),
            reused_session: false,
            latest_usage: EMPTY_USAGE,
            latest_cost: None,
            finish_reason: None,
            first_token_seconds: None,
            observed_first_token: false,
            used_fallback: false,
            settled: false,
            terminating: false,
        }
    }

    fn start(&mut self) {
        self.started = true;
        self.started_at = Some(Instant::now());
        let surface = self.request.surface.as_str().to_string();
        let stream_label = if self.request.stream { "true" } else { "false" };
        self.orchestrator
            .deps
            .metrics
            .active_completions
            .inc_one(&[("surface", surface.as_str()), ("stream", stream_label)]);
        self.active_inc = true;

        let mut signal = self.options.signal.clone();
        let mut abort_error = self.options.abort_error.clone();
        let mut abort_error_resolver: Option<Arc<dyn Fn() -> Option<ApiError> + Send + Sync>> =
            None;
        if let Some(turns) = self.orchestrator.turns.clone() {
            let registered = turns.register(RegisterTurnInput {
                request_id: self.options.request_id.clone(),
                surface: self.request.surface.as_str().to_string(),
                model: self.request.model.clone(),
                stream: self.request.stream,
            });
            let turn_signal = registered.signal.clone();
            self.turn_id = Some(registered.turn_id);
            let first_cancel = Arc::new(AtomicU8::new(0));
            match &self.options.signal {
                None => {
                    // Every cancellation of this signal belongs to the turn, so
                    // the core may preserve the operator reason directly.
                    if abort_error.is_none() {
                        abort_error = Some(operator_cancellation_error());
                    }
                    first_cancel.store(2, Ordering::SeqCst);
                    signal = Some(turn_signal);
                }
                Some(caller) => {
                    let combined = CancelToken::new();
                    let forward = combined.clone();
                    let caller = caller.clone();
                    let first = first_cancel.clone();
                    if caller.is_cancelled() {
                        first.store(1, Ordering::SeqCst);
                        forward.cancel();
                    } else if turn_signal.is_cancelled() {
                        first.store(2, Ordering::SeqCst);
                        forward.cancel();
                    } else {
                        self.watcher = Some(tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = caller.cancelled() => {
                                    let _ = first.compare_exchange(
                                        0,
                                        1,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    );
                                    forward.cancel();
                                }
                                _ = turn_signal.cancelled() => {
                                    let _ = first.compare_exchange(
                                        0,
                                        2,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    );
                                    forward.cancel();
                                }
                            }
                        }));
                    }
                    signal = Some(combined);
                }
            }
            let first_for_reason = first_cancel.clone();
            abort_error_resolver = Some(Arc::new(move || {
                if first_for_reason.load(Ordering::SeqCst) == 2 {
                    Some(operator_cancellation_error())
                } else {
                    None
                }
            }));
        }
        let mut core_options = self.options.clone();
        core_options.signal = signal;
        core_options.abort_error = abort_error;
        core_options.abort_error_resolver = abort_error_resolver;
        self.core_options = core_options;

        let configured = self
            .orchestrator
            .deps
            .config
            .model_fallbacks
            .as_ref()
            .and_then(|map| map.get(&self.request.model))
            .cloned()
            .unwrap_or_default();
        let mut candidates = vec![self.request.model.clone()];
        for fallback in configured {
            if !candidates.contains(&fallback) {
                candidates.push(fallback);
            }
        }
        self.candidates = self
            .orchestrator
            .deps
            .models
            .order_candidates_by_health(&candidates);
    }

    fn begin_attempt(&mut self) {
        let candidate = self.candidates[self.index].clone();
        self.model = candidate.clone();
        self.used_fallback = candidate != self.request.model;
        let attempt_request = if candidate == self.request.model {
            self.request.clone()
        } else {
            let mut request = self.request.clone();
            request.model = candidate;
            request
        };
        self.attempts = (self.index + 1) as u32;
        self.attempt_emitted = false;
        let preflight_marker = Arc::new(AtomicBool::new(false));
        let mut attempt_options = self.core_options.clone();
        attempt_options.preflight_error_marker = Some(preflight_marker.clone());
        self.preflight_marker = Some(preflight_marker);
        self.current = Some(run_completion_core(
            attempt_request,
            self.orchestrator.deps.clone(),
            attempt_options,
        ));
    }

    fn operator_cancelled(&self) -> bool {
        match (&self.turn_id, &self.orchestrator.turns) {
            (Some(turn_id), Some(turns)) => turns.was_cancelled_by_operator(turn_id),
            _ => false,
        }
    }

    /// Fold one core event into wrapper state and return the event to yield, or
    /// `None` when the attempt was a pre-output fallback retry.
    fn handle_event(&mut self, event: CompletionEvent) -> Option<CompletionEvent> {
        let candidate = self.candidates[self.index].clone();
        if let CompletionEvent::Error { error, .. } = &event {
            self.orchestrator
                .deps
                .models
                .record_model_failure(&candidate, error);
            if !self.attempt_emitted
                && is_fallback_eligible(error)
                && self.index + 1 < self.candidates.len()
                && !self.operator_cancelled()
            {
                self.current = None;
                self.index += 1;
                self.attempt_emitted = false;
                return None;
            }
        }

        let mut outgoing = event;
        if !self.attempt_emitted {
            self.attempt_emitted = true;
            if candidate != self.request.model {
                if let CompletionEvent::Start {
                    fallback_from,
                    fallback_attempts,
                    ..
                } = &mut outgoing
                {
                    *fallback_from = Some(self.request.model.clone());
                    *fallback_attempts = Some(self.attempts);
                }
            }
        }

        match &outgoing {
            CompletionEvent::Start {
                model,
                session_id,
                reused_session,
                ..
            } => {
                self.model = model.clone();
                self.session_id = session_id.clone();
                self.reused_session = *reused_session;
                if let (Some(turns), Some(turn_id)) =
                    (self.orchestrator.turns.clone(), self.turn_id.clone())
                {
                    turns.update(
                        &turn_id,
                        TurnPatch {
                            model: Some(model.clone()),
                            session_id: Some(session_id.clone()),
                            phase: Some(TurnPhase::Running),
                        },
                    );
                }
            }
            CompletionEvent::Usage { usage } => {
                self.latest_usage = *usage;
            }
            CompletionEvent::End {
                finish_reason,
                usage,
                cost,
                ..
            } => {
                if *finish_reason != FinishReason::Error
                    && *finish_reason != FinishReason::Cancelled
                {
                    self.orchestrator
                        .deps
                        .models
                        .record_model_success(&candidate);
                }
                self.latest_usage = *usage;
                if let Some(cost) = cost {
                    self.latest_cost = Some(*cost);
                }
                self.finish_reason = Some(*finish_reason);
            }
            CompletionEvent::Error { usage, cost, .. } => {
                self.finish_reason = Some(FinishReason::Error);
                if let Some(usage) = usage {
                    self.latest_usage = *usage;
                }
                if let Some(cost) = cost {
                    self.latest_cost = Some(*cost);
                }
            }
            _ => {}
        }

        if !self.observed_first_token && is_visible_content_event(&outgoing) {
            self.observed_first_token = true;
            let seconds = self
                .started_at
                .map(|started| started.elapsed().as_secs_f64())
                .unwrap_or(0.0);
            self.first_token_seconds = Some(seconds);
            let surface = self.request.surface.as_str().to_string();
            let stream_label = if self.request.stream { "true" } else { "false" };
            self.orchestrator.deps.metrics.time_to_first_token.observe(
                &[
                    ("surface", surface.as_str()),
                    ("model", self.model.as_str()),
                    ("stream", stream_label),
                ],
                seconds,
            );
        }

        let operator_cancelled = self.operator_cancelled();
        let preflight = self
            .preflight_marker
            .as_ref()
            .is_some_and(|marker| marker.load(Ordering::SeqCst));
        if operator_cancelled {
            if let CompletionEvent::Error { error, .. } = &outgoing {
                if preflight {
                    // Pre-flight failures mirror a thrown core error caught by
                    // the oracle wrapper: preserve the error and settle with
                    // finish reason `error`, not the yielded-event `cancelled`.
                    self.settle(LedgerOutcome::Cancelled, FinishReason::Error, Some(error));
                    self.terminating = true;
                    return Some(outgoing);
                }
                let cancelled = operator_cancellation_error();
                self.finish_reason = Some(FinishReason::Error);
                self.settle(
                    LedgerOutcome::Cancelled,
                    FinishReason::Cancelled,
                    Some(&cancelled),
                );
                self.terminating = true;
                return Some(CompletionEvent::Error {
                    error: cancelled,
                    usage: None,
                    cost: None,
                });
            }
        }

        match &outgoing {
            CompletionEvent::End { finish_reason, .. } => {
                let outcome = outcome_for_finish(*finish_reason);
                self.settle(outcome, *finish_reason, None);
            }
            CompletionEvent::Error { error, .. } => {
                let outcome = if operator_cancelled
                    || error.code == "request_cancelled"
                    || error.status == 499
                {
                    LedgerOutcome::Cancelled
                } else {
                    LedgerOutcome::Failed
                };
                self.settle(outcome, FinishReason::Error, Some(error));
            }
            _ => {}
        }
        Some(outgoing)
    }

    fn settle(&mut self, outcome: LedgerOutcome, reason: FinishReason, error: Option<&ApiError>) {
        if self.settled {
            return;
        }
        self.settled = true;
        let elapsed_ms = self
            .started_at
            .map(|started| started.elapsed().as_secs_f64() * 1_000.0)
            .unwrap_or(0.0);

        if let Some(usage) = &self.orchestrator.usage {
            let mut entry = UsageLedgerEntry::new(
                outcome,
                self.options
                    .key_fingerprint
                    .clone()
                    .unwrap_or_else(|| "anonymous".to_string()),
                self.request.surface.as_str(),
                self.model.clone(),
            );
            entry.usage = Some(self.latest_usage);
            entry.cost = self.latest_cost;
            usage.record_deferred(entry);
        }

        let log = &self.orchestrator.deps.log;
        let error_code = match error {
            Some(error) => metric_error_code_with_logger(&error.code, log),
            None => String::new(),
        };
        let duration_ms = elapsed_ms.round() as i64;
        let first_token_ms = self
            .first_token_seconds
            .map(|seconds| (seconds * 1_000.0).round() as i64);
        let mut fields = LogFields::new()
            .field(
                "requestId",
                self.options
                    .request_id
                    .clone()
                    .map(Value::String)
                    .unwrap_or(Value::Null),
            )
            .string("surface", self.request.surface.as_str())
            .string("model", self.model.clone())
            .boolean("stream", self.request.stream)
            .string("outcome", outcome.as_str())
            .string("finishReason", reason.as_str())
            .string("errorCode", error_code)
            .field(
                "sessionId",
                if self.session_id.is_empty() {
                    Value::Null
                } else {
                    Value::String(self.session_id.clone())
                },
            )
            .boolean("reusedSession", self.reused_session)
            .unsigned("attempts", u64::from(self.attempts));
        if self.used_fallback {
            fields = fields.string("fallbackFrom", self.request.model.clone());
        }
        fields = fields.integer("durationMs", duration_ms);
        if let Some(first_token_ms) = first_token_ms {
            fields = fields.integer("firstTokenMs", first_token_ms);
        }
        fields = fields
            .unsigned("inputTokens", self.latest_usage.input_tokens)
            .unsigned("outputTokens", self.latest_usage.output_tokens)
            .unsigned("reasoningTokens", self.latest_usage.reasoning_tokens)
            .unsigned("cacheReadTokens", self.latest_usage.cache_read_tokens)
            .unsigned("cacheWriteTokens", self.latest_usage.cache_write_tokens);
        if let Some(cost) = self.latest_cost {
            fields = fields.float("cost", cost);
        }
        log.info(fields, "completion finished");
    }

    fn cleanup(&mut self) {
        if self.cleaned {
            return;
        }
        self.cleaned = true;
        if !self.started {
            return;
        }
        self.settle(
            LedgerOutcome::Cancelled,
            self.finish_reason.unwrap_or(FinishReason::Cancelled),
            None,
        );
        if self.active_inc {
            let surface = self.request.surface.as_str().to_string();
            let stream_label = if self.request.stream { "true" } else { "false" };
            self.orchestrator
                .deps
                .metrics
                .active_completions
                .dec_one(&[("surface", surface.as_str()), ("stream", stream_label)]);
            self.active_inc = false;
        }
        if let (Some(turns), Some(turn_id)) =
            (self.orchestrator.turns.clone(), self.turn_id.clone())
        {
            turns.remove(&turn_id);
        }
        if let Some(watcher) = self.watcher.take() {
            watcher.abort();
        }
        self.current = None;
    }
}

impl Stream for CompletionStream {
    type Item = CompletionEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if !this.started {
            this.start();
        }
        if this.terminating {
            this.cleanup();
            return Poll::Ready(None);
        }
        loop {
            if this.cleaned {
                return Poll::Ready(None);
            }
            if this.current.is_none() {
                if this.index >= this.candidates.len() {
                    this.cleanup();
                    return Poll::Ready(None);
                }
                this.begin_attempt();
            }
            let polled = {
                let current = this.current.as_mut().expect("active completion attempt");
                Pin::new(current).poll_next(cx)
            };
            match polled {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(event)) => {
                    if let Some(outgoing) = this.handle_event(event) {
                        return Poll::Ready(Some(outgoing));
                    }
                }
                Poll::Ready(None) => {
                    this.current = None;
                    this.cleanup();
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl Drop for CompletionStream {
    fn drop(&mut self) {
        self.cleanup();
    }
}

fn is_visible_content_event(event: &CompletionEvent) -> bool {
    match event {
        CompletionEvent::TextDelta { text, .. }
        | CompletionEvent::ReasoningDelta { text, .. }
        | CompletionEvent::TextEnd { text, .. }
        | CompletionEvent::ReasoningEnd { text, .. } => !text.is_empty(),
        CompletionEvent::ToolCalls { calls } => !calls.is_empty(),
        _ => false,
    }
}

fn is_fallback_eligible(error: &ApiError) -> bool {
    if matches!(
        error.code.as_str(),
        "request_cancelled"
            | "upstream_unauthorized"
            | "event_stream_unavailable"
            | "event_stream_lost"
    ) {
        return false;
    }
    if matches!(error.status, 429 | 502 | 503) {
        return true;
    }
    matches!(
        error.code.as_str(),
        "provider.free-limit"
            | "provider.rate-limit"
            | "provider.unavailable"
            | "overloaded_error"
            | "upstream_unavailable"
            | "upstream_unreachable"
    )
}

fn outcome_for_finish(reason: FinishReason) -> LedgerOutcome {
    match reason {
        FinishReason::Error => LedgerOutcome::Failed,
        FinishReason::Cancelled => LedgerOutcome::Cancelled,
        _ => LedgerOutcome::Success,
    }
}

/// Convert a resolved attachment into the OpenCode prompt attachment shape.
fn to_prompt_attachment(attachment: &Attachment) -> PromptFileAttachment {
    PromptFileAttachment {
        uri: format!("data:{};base64,{}", attachment.mime, attachment.data),
        source: Some(PromptFileSource::Inline),
        name: attachment.name.clone().filter(|name| !name.is_empty()),
        description: None,
    }
}

/// The sections `build_prompt()` prepends to the prompt, in prompt order.
pub fn render_prompt_sections(
    pending: &[InternalMessage],
    bridge: &ToolBridge,
    response_format: Option<&ResponseFormat>,
) -> Vec<String> {
    let mut sections = render_preamble_sections(bridge, response_format);
    let mut messages: Vec<InternalMessage> = pending.to_vec();
    let current = messages.pop();
    if !messages.is_empty() {
        sections.push(render_transcript(&messages));
    }
    if let Some(current) = current {
        if matches!(current.role, MessageRole::Assistant | MessageRole::Tool) {
            sections.push(render_transcript(&[current]));
            sections.push(CONTINUATION_PROMPT.to_string());
        }
    }
    sections
}

/// Prompt sections that do not carry conversation text, in prompt order.
pub fn render_prompt_preamble(
    pending: &[InternalMessage],
    bridge: &ToolBridge,
    response_format: Option<&ResponseFormat>,
) -> Vec<String> {
    let mut sections = render_preamble_sections(bridge, response_format);
    if let Some(current) = pending.last() {
        if matches!(current.role, MessageRole::Assistant | MessageRole::Tool) {
            sections.push(CONTINUATION_PROMPT.to_string());
        }
    }
    sections
}

fn render_preamble_sections(
    bridge: &ToolBridge,
    response_format: Option<&ResponseFormat>,
) -> Vec<String> {
    let mut sections = Vec::new();
    if bridge.active {
        sections.push(bridge.instructions.clone());
    }
    let format_section = render_response_format(response_format);
    if !format_section.is_empty() {
        sections.push(format_section);
    }
    sections
}

fn render_response_format(format: Option<&ResponseFormat>) -> String {
    let Some(format) = format else {
        return String::new();
    };
    let mut lines = vec![
        "# Response format".to_string(),
        String::new(),
        "Reply with a single valid JSON value and nothing else: no prose before or after it,"
            .to_string(),
        "no Markdown code fence and no commentary. The calling application parses the whole"
            .to_string(),
        "reply as JSON.".to_string(),
    ];
    if format.r#type == crate::types::ResponseFormatType::JsonSchema {
        lines.push(String::new());
        lines.push("The value must validate against this JSON Schema:".to_string());
        lines.push(String::new());
        lines.push(
            match format.name.as_deref().filter(|name| !name.is_empty()) {
                Some(name) => format!("Schema name: {name}"),
                None => "Schema name: (unnamed)".to_string(),
            },
        );
        lines.push(String::new());
        let schema = format
            .schema
            .clone()
            .unwrap_or_else(|| serde_json::json!({ "type": "object" }));
        lines.push(crate::adapter::common::tools::stringify_js_pretty(&schema));
    }
    lines.join("\n")
}

/// Compose the prompt text and inline attachment list handed to OpenCode.
pub fn build_prompt(
    pending: &[InternalMessage],
    bridge: &ToolBridge,
    response_format: Option<&ResponseFormat>,
    config: &Config,
) -> (String, Vec<PromptFileAttachment>) {
    let mut sections = render_prompt_sections(pending, bridge, response_format);
    if let Some(current) = pending.last() {
        if matches!(
            current.role,
            MessageRole::User | MessageRole::System | MessageRole::Developer
        ) {
            sections.push(current.text.clone());
        }
    }
    let (files, omitted) = collect_attachments(pending, config);
    if !omitted.is_empty() {
        sections.push(format!(
            "[attachments omitted: {} - the request exceeded the {}-byte combined attachment budget]",
            omitted.join(", "),
            config.max_attachment_bytes
        ));
    }
    let text = sections
        .into_iter()
        .filter(|section| !section.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    let text = if text.is_empty() {
        "Continue.".to_string()
    } else {
        text
    };
    (text, files)
}

fn collect_attachments(
    messages: &[InternalMessage],
    config: &Config,
) -> (Vec<PromptFileAttachment>, Vec<String>) {
    let mut files = Vec::new();
    let mut omitted = Vec::new();
    let mut total_bytes: u64 = 0;
    let max_attachments = usize::try_from(config.max_attachments).unwrap_or(usize::MAX);
    for message in messages {
        if message.role != MessageRole::User {
            continue;
        }
        let Some(attachments) = &message.attachments else {
            continue;
        };
        for attachment in attachments {
            let name = attachment
                .name
                .clone()
                .unwrap_or_else(|| attachment.mime.clone());
            if files.len() + omitted.len() >= max_attachments {
                omitted.push(format!(
                    "{} (over the {}-file limit)",
                    name, config.max_attachments
                ));
                continue;
            }
            let size = attachment
                .size
                .unwrap_or_else(|| (attachment.data.len() as u64 * 3) / 4);
            if total_bytes.saturating_add(size) > config.max_attachment_bytes {
                omitted.push(name);
                continue;
            }
            total_bytes += size;
            files.push(to_prompt_attachment(attachment));
        }
    }
    (files, omitted)
}

/// Estimate the prompt size of a normalised request.
pub fn estimate_prompt_tokens(request: &InternalRequest) -> Result<u64, ApiError> {
    let mut parts: Vec<String> = Vec::new();
    for message in &request.messages {
        let mut fragments: Vec<String> = Vec::new();
        if !message.text.is_empty() {
            fragments.push(message.text.clone());
        }
        if let Some(calls) = &message.tool_calls {
            for call in calls {
                fragments.push(format!("{} {}", call.name, call.arguments));
            }
        }
        parts.push(fragments.join("\n"));
    }
    let conversation_tokens = estimate_conversation_tokens(&parts);
    let bridge = create_tool_bridge(
        &request.tools,
        request.tool_choice.as_ref(),
        request.parallel_tool_calls,
    )?;
    let overhead_tokens = if bridge.active {
        (request.tools.len() as u64) * 4
    } else {
        0
    };
    let preamble_tokens: u64 =
        render_prompt_preamble(&request.messages, &bridge, request.response_format.as_ref())
            .iter()
            .map(|section| estimate_tokens(section))
            .sum();
    Ok((conversation_tokens + overhead_tokens + preamble_tokens).max(1))
}

#[derive(Clone)]
struct Prepared {
    request: InternalRequest,
    resolved: ResolvedModel,
    decision: VariantDecision,
    bridge: ToolBridge,
    agent: String,
    session_id: String,
    reused: bool,
    prompt_text: String,
    prompt_files: Vec<PromptFileAttachment>,
    key: String,
    permission_profile: String,
    tools_hash: String,
    possible_leftovers: bool,
    previous_message_ids: Vec<String>,
}

fn permission_profile_for(config: &Config, deny_native_tools: bool) -> String {
    if deny_native_tools && config.tool_bridge_deny_native_tools {
        "deny-native-tools".to_string()
    } else {
        "default".to_string()
    }
}

fn permissions_for(config: &Config, deny_native_tools: bool) -> Option<Vec<PermissionRule>> {
    let mut rules: Vec<PermissionRule> = config.agent_permissions.clone().unwrap_or_default();
    if deny_native_tools && config.tool_bridge_deny_native_tools {
        for action in BRIDGE_DENIED_ACTIONS {
            rules.push(PermissionRule {
                action: action.to_string(),
                resource: "*".to_string(),
                effect: "deny".to_string(),
            });
        }
    }
    if rules.is_empty() {
        None
    } else {
        Some(rules)
    }
}

fn derive_title(messages: &[InternalMessage]) -> String {
    let source = messages
        .iter()
        .find(|message| message.role == MessageRole::User)
        .map(|message| message.text.as_str())
        .unwrap_or("opencode-api request");
    let single = source.split_whitespace().collect::<Vec<_>>().join(" ");
    let units = single.encode_utf16().count();
    if units > 60 {
        let mut truncated = String::new();
        let mut taken = 0usize;
        for character in single.chars() {
            let width = character.len_utf16();
            if taken + width > 57 {
                break;
            }
            truncated.push(character);
            taken += width;
        }
        format!("{truncated}...")
    } else if single.is_empty() {
        "opencode-api request".to_string()
    } else {
        single
    }
}

fn utf16_len(value: &str) -> usize {
    value.encode_utf16().count()
}

fn unseen_step_text(snapshot: &str, seen: &str) -> String {
    if snapshot.len() <= seen.len() {
        return String::new();
    }
    if seen.is_empty() {
        return snapshot.to_string();
    }
    if let Some(tail) = snapshot.strip_prefix(seen) {
        tail.to_string()
    } else {
        String::new()
    }
}

fn is_stale_session(error: &ApiError) -> bool {
    error.status == 404 || error.upstream_status == Some(404)
}

fn abort_reason(options: &CompletionOptions) -> Option<ApiError> {
    if let Some(resolver) = &options.abort_error_resolver {
        if let Some(reason) = resolver() {
            return Some(reason);
        }
    }
    options.abort_error.clone()
}

fn abort_error(options: &CompletionOptions) -> ApiError {
    if let Some(reason) = abort_reason(options) {
        if reason.code == "request_cancelled" {
            return reason;
        }
    }
    ApiError::new(
        499,
        ErrorKind::TimeoutError,
        "Client disconnected.",
        ApiErrorOptions::default(),
    )
}

/// Preserve a pre-built operator cancellation reason when an upstream call
/// reports a cancellation after the turn signal was aborted.
fn normalize_cancellation(
    signal: Option<&CancelToken>,
    abort_reason: Option<&ApiError>,
    error: ApiError,
) -> ApiError {
    if signal.is_some_and(CancelToken::is_cancelled) {
        if let Some(reason) = abort_reason {
            return reason.clone();
        }
    }
    error
}

fn map_finish(finish: Option<&str>) -> FinishReason {
    match finish {
        Some("length") => FinishReason::Length,
        Some("tool-calls") => FinishReason::ToolCalls,
        Some("content-filter") => FinishReason::ContentFilter,
        Some("error") => FinishReason::Error,
        _ => FinishReason::Stop,
    }
}

fn map_finish_enum(finish: Option<OpencodeFinish>) -> FinishReason {
    match finish {
        Some(OpencodeFinish::Length) => FinishReason::Length,
        Some(OpencodeFinish::ToolCalls) => FinishReason::ToolCalls,
        Some(OpencodeFinish::ContentFilter) => FinishReason::ContentFilter,
        Some(OpencodeFinish::Error) => FinishReason::Error,
        _ => FinishReason::Stop,
    }
}

fn structured_error_from_value(value: Option<&Value>) -> ApiError {
    let empty = Map::new();
    let record = value.and_then(Value::as_object).unwrap_or(&empty);
    let error_type = record
        .get("type")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty());
    let status = record
        .get("status")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .and_then(|value| {
            if value.fract() == 0.0 && (0.0..=u16::MAX as f64).contains(&value) {
                Some(value as u16)
            } else {
                None
            }
        });
    let retry_after_ms = record
        .get("retryAfterMs")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value > 0.0)
        .map(|value| value.ceil() as u64);
    from_structured_error(
        error_type,
        record.get("message").and_then(Value::as_str),
        status,
        retry_after_ms,
    )
}

fn structured_error_from_struct(error: &StructuredError) -> ApiError {
    let error_type = error.r#type.as_deref().filter(|value| !value.is_empty());
    let status = error.status.and_then(|value| u16::try_from(value).ok());
    let retry_after_ms = error
        .retry_after_ms
        .filter(|value| value.is_finite() && *value > 0.0)
        .map(|value| value.ceil() as u64);
    from_structured_error(error_type, error.message.as_deref(), status, retry_after_ms)
}

fn structured_error_message(value: Option<&Value>) -> String {
    structured_error_from_value(value).message
}

fn is_terminal_only_frame(kind: &str) -> bool {
    matches!(
        kind,
        "session.execution.succeeded"
            | "session.execution.failed"
            | "session.execution.interrupted"
            | "session.execution.stopped"
            | "session.idle"
            | "session.step.ended"
            | "session.step.failed"
    )
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn data_str<'a>(data: &'a Value, key: &str) -> Option<&'a str> {
    data.get(key).and_then(Value::as_str)
}

fn string_value(data: &Value, key: &str) -> String {
    data_str(data, key).unwrap_or("").to_string()
}

fn ordinal_value(data: &Value) -> u32 {
    let value = data.get("ordinal").map(number_or_zero).unwrap_or(0.0);
    if value.is_finite() && value > 0.0 {
        value.min(u32::MAX as f64) as u32
    } else {
        0
    }
}

fn usage_from_tokens_value(value: Option<&Value>) -> Usage {
    let Some(record) = value.and_then(Value::as_object) else {
        return EMPTY_USAGE;
    };
    let number =
        |source: &Map<String, Value>, key: &str| source.get(key).map(number_or_zero).unwrap_or(0.0);
    let cache = record
        .get("cache")
        .and_then(Value::as_object)
        .map(|cache| TokenCache {
            read: number(cache, "read"),
            write: number(cache, "write"),
        });
    let tokens = TokenUsage {
        input: number(record, "input"),
        output: number(record, "output"),
        reasoning: number(record, "reasoning"),
        cache,
    };
    to_usage(Some(&tokens))
}

async fn prepare(
    resolved: &ResolvedModel,
    request: &InternalRequest,
    deps: &CompletionDeps,
    agent: &str,
    force_fresh: bool,
    options: &CompletionOptions,
) -> Result<Prepared, ApiError> {
    let signal = options.signal.as_ref();
    let config = &deps.config;
    let model_info = resolved.info.as_ref();
    let variants = deps.models.variants_of(model_info);
    let decision = resolve_variant(ResolveVariantInput {
        available: &variants,
        reasoning: request.reasoning.as_ref(),
        explicit_variant: request.variant.as_deref(),
        mode: config.reasoning_default,
    });

    for message in &request.messages {
        let Some(attachments) = &message.attachments else {
            continue;
        };
        for attachment in attachments {
            deps.models
                .ensure_supports_attachment(model_info, attachment.kind)?;
        }
    }

    let bridge = create_tool_bridge(
        &request.tools,
        request.tool_choice.as_ref(),
        request.parallel_tool_calls,
    )?;
    let deny_native_tools = !request.tools.is_empty();
    let permission_profile = permission_profile_for(config, deny_native_tools);
    let permissions = permissions_for(config, deny_native_tools);
    let tools_hash = hash_tools(&request.tools);
    let acquire = deps
        .sessions
        .acquire(&AcquireInput {
            conversation_key: request.conversation_key.clone(),
            canonical_model: resolved.canonical.clone(),
            agent: agent.to_string(),
            variant: decision.variant.clone(),
            messages: request.messages.clone(),
            tools_hash: tools_hash.clone(),
            permission_profile: permission_profile.clone(),
            fresh: force_fresh,
            possible_leftovers: None,
            last_message_ids: None,
        })
        .await;

    let key = acquire.key.clone();
    let possible_leftovers = acquire.possible_leftovers;
    let previous_message_ids = acquire.last_message_ids.clone();
    deps.metrics
        .session_cache_lookups
        .inc_one(&[("result", acquire.reason.as_str())]);

    let mut session_id = acquire.session_id.clone();
    let mut reused = acquire.reused && !force_fresh;
    let result = async {
        if !reused || session_id.is_none() {
            let mut model = Map::new();
            model.insert(
                "providerID".to_string(),
                Value::String(resolved.provider_id.clone()),
            );
            model.insert("id".to_string(), Value::String(resolved.model_id.clone()));
            if let Some(variant) = decision
                .variant
                .as_deref()
                .filter(|variant| !variant.is_empty() && *variant != DEFAULT_VARIANT)
            {
                model.insert("variant".to_string(), Value::String(variant.to_string()));
            }
            let mut location = Map::new();
            location.insert(
                "directory".to_string(),
                Value::String(config.workdir.to_string_lossy().into_owned()),
            );
            let mut metadata = Map::new();
            metadata.insert(
                "gateway".to_string(),
                Value::String("opencode-api".to_string()),
            );
            metadata.insert(
                "surface".to_string(),
                Value::String(request.surface.as_str().to_string()),
            );
            let mut payload = Map::new();
            payload.insert("model".to_string(), Value::Object(model));
            payload.insert("agent".to_string(), Value::String(agent.to_string()));
            payload.insert(
                "title".to_string(),
                Value::String(derive_title(&request.messages)),
            );
            payload.insert("location".to_string(), Value::Object(location));
            payload.insert("metadata".to_string(), Value::Object(metadata));
            if let Some(rules) = &permissions {
                let values: Vec<Value> = rules
                    .iter()
                    .map(|rule| {
                        let mut map = Map::new();
                        map.insert("action".to_string(), Value::String(rule.action.clone()));
                        map.insert("resource".to_string(), Value::String(rule.resource.clone()));
                        map.insert("effect".to_string(), Value::String(rule.effect.clone()));
                        Value::Object(map)
                    })
                    .collect();
                payload.insert("permissions".to_string(), Value::Array(values));
            }
            let created = match deps
                .client
                .create_session(&Value::Object(payload), signal.cloned())
                .await
            {
                Ok(created) => created,
                Err(error) => {
                    let live_abort_reason = abort_reason(options);
                    return Err(normalize_cancellation(
                        signal,
                        live_abort_reason.as_ref(),
                        error,
                    ));
                }
            };
            session_id = Some(created.id);
            reused = false;
        }
        let (prompt_text, prompt_files) = build_prompt(
            &acquire.pending,
            &bridge,
            request.response_format.as_ref(),
            config,
        );
        Ok(Prepared {
            request: request.clone(),
            resolved: resolved.clone(),
            decision: decision.clone(),
            bridge,
            agent: agent.to_string(),
            session_id: session_id.clone().unwrap_or_default(),
            reused,
            prompt_text,
            prompt_files,
            key: key.clone(),
            permission_profile,
            tools_hash,
            possible_leftovers,
            previous_message_ids,
        })
    }
    .await;
    match result {
        Ok(prepared) => Ok(prepared),
        Err(error) => {
            if reused && session_id.is_some() {
                deps.sessions
                    .release(&acquire.key, session_id.as_deref(), false)
                    .await;
            }
            Err(error)
        }
    }
}

#[derive(Default)]
struct TurnGuardState {
    usage: Usage,
    usage_observed: bool,
    total_cost: f64,
    cost_reported: bool,
    tokens_recorded: bool,
    outcome_settled: bool,
    session_settled: bool,
    threw: bool,
    cleaned: bool,
}

struct CleanupInner {
    deps: CompletionDeps,
    key: String,
    session_id: String,
    reused: bool,
    model: String,
    surface: String,
    stream: bool,
    state: Mutex<TurnGuardState>,
}

/// Shared cleanup/metrics state for one upstream turn.
#[derive(Clone)]
struct TurnCleanup {
    inner: Arc<CleanupInner>,
}

struct CleanupSnapshot {
    cancel: bool,
    tokens: bool,
    release: bool,
    delete: bool,
    usage: Usage,
    total_cost: f64,
}

impl TurnCleanup {
    fn new(prepared: &Prepared, deps: &CompletionDeps) -> Self {
        Self {
            inner: Arc::new(CleanupInner {
                deps: deps.clone(),
                key: prepared.key.clone(),
                session_id: prepared.session_id.clone(),
                reused: prepared.reused,
                model: prepared.resolved.canonical.clone(),
                surface: prepared.request.surface.as_str().to_string(),
                stream: prepared.request.stream,
                state: Mutex::new(TurnGuardState::default()),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, TurnGuardState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn needs_cleanup(&self) -> bool {
        !self.lock().cleaned
    }

    fn mark_threw(&self) {
        self.lock().threw = true;
    }

    fn session_settled(&self) -> bool {
        self.lock().session_settled
    }

    fn set_session_settled(&self, value: bool) {
        self.lock().session_settled = value;
    }

    fn usage(&self) -> Usage {
        self.lock().usage
    }

    fn add_usage(&self, value: Usage) -> Usage {
        let mut state = self.lock();
        state.usage = add_usage(state.usage, value);
        state.usage_observed = true;
        state.usage
    }

    fn usage_observed(&self) -> bool {
        self.lock().usage_observed
    }

    fn mark_usage_observed(&self) {
        self.lock().usage_observed = true;
    }

    fn add_cost(&self, cost: f64) {
        let mut state = self.lock();
        state.cost_reported = true;
        state.total_cost += cost;
    }

    fn cost_reported(&self) -> bool {
        self.lock().cost_reported
    }

    fn total_cost(&self) -> f64 {
        self.lock().total_cost
    }

    fn increment_tokens(&self, usage: &Usage, total_cost: f64) {
        let metrics = &self.inner.deps.metrics;
        let model = self.inner.model.as_str();
        metrics.tokens.inc(
            &[("model", model), ("direction", "input")],
            usage.input_tokens as f64,
        );
        metrics.tokens.inc(
            &[("model", model), ("direction", "output")],
            usage.output_tokens as f64,
        );
        if usage.reasoning_tokens > 0 {
            metrics.tokens.inc(
                &[("model", model), ("direction", "reasoning")],
                usage.reasoning_tokens as f64,
            );
        }
        if usage.cache_read_tokens > 0 {
            metrics.tokens.inc(
                &[("model", model), ("direction", "cache_read")],
                usage.cache_read_tokens as f64,
            );
        }
        if usage.cache_write_tokens > 0 {
            metrics.tokens.inc(
                &[("model", model), ("direction", "cache_write")],
                usage.cache_write_tokens as f64,
            );
        }
        if total_cost > 0.0 {
            metrics.cost.inc(&[("model", model)], total_cost);
        }
    }

    fn record_token_usage(&self) {
        let snapshot = {
            let mut state = self.lock();
            if state.tokens_recorded {
                return;
            }
            state.tokens_recorded = true;
            (state.usage, state.total_cost)
        };
        self.increment_tokens(&snapshot.0, snapshot.1);
    }

    fn increment_completion(&self, finish: FinishReason, error_code: &str) {
        let stream = if self.inner.stream { "true" } else { "false" };
        self.inner.deps.metrics.completions.inc(
            &[
                ("surface", self.inner.surface.as_str()),
                ("model", self.inner.model.as_str()),
                ("stream", stream),
                ("finish_reason", finish.as_str()),
                ("error_code", error_code),
            ],
            1.0,
        );
    }

    fn record_outcome(&self, finish: FinishReason, error_code: &str) {
        let code = metric_error_code_with_logger(error_code, &self.inner.deps.log);
        self.lock().outcome_settled = true;
        self.increment_completion(finish, &code);
    }

    fn record_token_usage_then_error(&self, error: &ApiError) {
        self.record_token_usage();
        self.record_outcome(FinishReason::Error, &error.code);
    }

    async fn cleanup(&self) {
        let snapshot = {
            let mut state = self.lock();
            if state.cleaned {
                return;
            }
            state.cleaned = true;
            let cancel = !state.outcome_settled && !state.threw;
            let tokens = cancel && !state.tokens_recorded;
            if cancel {
                state.outcome_settled = true;
                if tokens {
                    state.tokens_recorded = true;
                }
            }
            let release = !state.session_settled;
            let delete = release && !self.inner.reused;
            CleanupSnapshot {
                cancel,
                tokens,
                release,
                delete,
                usage: state.usage,
                total_cost: state.total_cost,
            }
        };
        if snapshot.cancel {
            if snapshot.tokens {
                self.increment_tokens(&snapshot.usage, snapshot.total_cost);
            }
            self.increment_completion(FinishReason::Cancelled, "");
        }
        if snapshot.release {
            self.inner
                .deps
                .sessions
                .release(&self.inner.key, Some(self.inner.session_id.as_str()), false)
                .await;
        }
        if snapshot.delete {
            if let Err(error) = self
                .inner
                .deps
                .client
                .delete_session(&self.inner.session_id)
                .await
            {
                self.inner.deps.log.debug(
                    LogFields::new()
                        .string("sessionId", self.inner.session_id.clone())
                        .string("err", error.message),
                    "could not delete the upstream session of a failed turn",
                );
            }
        }
    }
}

struct CleanupOnDrop(TurnCleanup);

impl Drop for CleanupOnDrop {
    fn drop(&mut self) {
        if !self.0.needs_cleanup() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let cleanup = self.0.clone();
            handle.spawn(async move {
                cleanup.cleanup().await;
            });
        }
    }
}

enum ExecuteOutcome {
    Done,
    Thrown(ApiError),
    ConsumerGone,
}

struct Recovered {
    events: Vec<CompletionEvent>,
    error: Option<ApiError>,
}

struct Execute {
    deps: CompletionDeps,
    options: CompletionOptions,
    prepared: Prepared,
    cleanup: TurnCleanup,
    sink: EventSink,
    consumer_cancel: CancelToken,
    subscription: EventSubscription,
    prompt_issued: bool,
    saw_frame: bool,
    leftover_guard: bool,
    previous_message_ids: HashSet<String>,
    turn_message_ids: Vec<String>,
    ended_message_ids: HashSet<String>,
    early_finalise: bool,
    stream_gap: bool,
    gap_reconcile_attempted: bool,
    gap_deadline: Option<i64>,
    filter: Option<ToolCallFilter>,
    single_step: bool,
    collected_text: String,
    collected_reasoning: String,
    native_tools: Vec<NativeToolActivity>,
    tool_names: HashMap<String, String>,
    native_tool_events: HashSet<String>,
    message_id: String,
    finish_reason: FinishReason,
    raw_finish: Option<String>,
    saw_text: bool,
    step_count: u64,
    bridged_tool_calls: usize,
    saw_turn_owned_frame: bool,
    held_terminal: Option<EventEnvelope>,
    step_text: String,
    step_reasoning: String,
    step_calls: usize,
    turn_floor: i64,
    deadline: i64,
    first_token_deadline: i64,
}

enum FrameAction {
    Continue,
    Finalise,
    InterruptFinalise,
    Error { error: ApiError, interrupt: bool },
}

impl Execute {
    fn new(
        prepared: Prepared,
        deps: CompletionDeps,
        options: CompletionOptions,
        sink: EventSink,
        consumer_cancel: CancelToken,
        cleanup: TurnCleanup,
        subscription: EventSubscription,
    ) -> Self {
        let bridge_active = prepared.bridge.active;
        let filter = if bridge_active {
            Some(prepared.bridge.create_filter())
        } else {
            None
        };
        let leftover_guard = prepared.reused && prepared.possible_leftovers;
        let previous_message_ids: HashSet<String> =
            prepared.previous_message_ids.iter().cloned().collect();
        Self {
            deps,
            options,
            prepared,
            cleanup,
            sink,
            consumer_cancel,
            subscription,
            prompt_issued: false,
            saw_frame: false,
            leftover_guard,
            previous_message_ids,
            turn_message_ids: Vec::new(),
            ended_message_ids: HashSet::new(),
            early_finalise: false,
            stream_gap: false,
            gap_reconcile_attempted: false,
            gap_deadline: None,
            filter,
            single_step: bridge_active,
            collected_text: String::new(),
            collected_reasoning: String::new(),
            native_tools: Vec::new(),
            tool_names: HashMap::new(),
            native_tool_events: HashSet::new(),
            message_id: String::new(),
            finish_reason: FinishReason::Stop,
            raw_finish: None,
            saw_text: false,
            step_count: 0,
            bridged_tool_calls: 0,
            saw_turn_owned_frame: false,
            held_terminal: None,
            step_text: String::new(),
            step_reasoning: String::new(),
            step_calls: 0,
            turn_floor: 0,
            deadline: 0,
            first_token_deadline: 0,
        }
    }

    fn refresh_first_token_deadline(&mut self) {
        self.first_token_deadline =
            now_ms() + self.deps.config.upstream_first_token_timeout_ms as i64;
    }

    async fn emit(&self, event: CompletionEvent) -> bool {
        self.sink.send(event).await.is_ok()
    }

    async fn abandon(&mut self) -> ExecuteOutcome {
        self.cleanup.cleanup().await;
        ExecuteOutcome::ConsumerGone
    }

    async fn send_all(&mut self, events: Vec<CompletionEvent>) -> Result<(), ExecuteOutcome> {
        for event in events {
            if !self.emit(event).await {
                return Err(self.abandon().await);
            }
        }
        Ok(())
    }

    async fn safe_interrupt(&self) {
        if let Err(error) = self.deps.client.interrupt(&self.prepared.session_id).await {
            self.deps.log.debug(
                LogFields::new().string("err", error.message),
                "could not interrupt upstream session",
            );
        }
    }

    fn terminal_error_event(&self, error: &ApiError) -> CompletionEvent {
        CompletionEvent::Error {
            error: error.clone(),
            usage: self
                .cleanup
                .usage_observed()
                .then(|| self.cleanup.usage()),
            cost: if self.cleanup.cost_reported() {
                Some(self.cleanup.total_cost())
            } else {
                None
            },
        }
    }

    async fn finish_with_error(&mut self, error: ApiError, interrupt: bool) -> ExecuteOutcome {
        if interrupt {
            self.safe_interrupt().await;
        }
        self.cleanup.record_token_usage_then_error(&error);
        if self.saw_text {
            // The Node oracle reports zero usage on an error that interrupted
            // visible output even when no Usage event arrived.
            self.cleanup.mark_usage_observed();
        }
        // Release the sticky slot (and delete a fresh session) before the
        // terminal error event becomes visible: a consumer that stops on the
        // error must observe an already-clean session store.
        self.cleanup.cleanup().await;
        let event = self.terminal_error_event(&error);
        let sent = self.sink.send(event).await.is_ok();
        if sent {
            ExecuteOutcome::Done
        } else {
            ExecuteOutcome::ConsumerGone
        }
    }

    async fn finish_via_finalise(&mut self) -> ExecuteOutcome {
        let sent = self.finalise().await;
        self.cleanup.cleanup().await;
        if sent {
            ExecuteOutcome::Done
        } else {
            ExecuteOutcome::ConsumerGone
        }
    }

    async fn run(mut self) -> ExecuteOutcome {
        let events = self.deps.events.clone();
        let connect_cancel = self.options.signal.clone();
        let ensure = events
            .ensure_connected_with_cancel(Duration::from_millis(5_000), connect_cancel.clone());
        let cancel = self.consumer_cancel.clone();
        tokio::pin!(ensure);
        let connected = tokio::select! {
            biased;
            _ = cancel.cancelled() => return self.abandon().await,
            _ = async {
                match &connect_cancel {
                    Some(token) => token.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                let error = abort_error(&self.options);
                self.cleanup.mark_threw();
                self.cleanup.cleanup().await;
                return ExecuteOutcome::Thrown(error);
            }
            result = &mut ensure => result,
        };
        if !connected {
            if self
                .options
                .signal
                .as_ref()
                .is_some_and(CancelToken::is_cancelled)
            {
                let error = abort_error(&self.options);
                self.cleanup.mark_threw();
                self.cleanup.cleanup().await;
                return ExecuteOutcome::Thrown(error);
            }
            let error = ApiError::unavailable("OpenCode event stream is not connected.")
                .with_code("event_stream_unavailable");
            self.cleanup.mark_threw();
            self.cleanup.cleanup().await;
            return ExecuteOutcome::Thrown(error);
        }
        let _ = self.subscription.take_gap();

        if self
            .options
            .signal
            .as_ref()
            .is_some_and(CancelToken::is_cancelled)
        {
            let error = abort_error(&self.options);
            self.cleanup.mark_threw();
            self.cleanup.cleanup().await;
            return ExecuteOutcome::Thrown(error);
        }

        let turn_floor = now_ms();
        self.turn_floor = turn_floor;
        let request_timeout_ms = self.deps.config.upstream_request_timeout_ms as i64;
        let first_token_timeout_ms = self.deps.config.upstream_first_token_timeout_ms as i64;
        self.deadline = turn_floor.saturating_add(request_timeout_ms);
        self.first_token_deadline = turn_floor.saturating_add(first_token_timeout_ms);

        let client = self.deps.client.clone();
        let session_id = self.prepared.session_id.clone();
        let prompt_text = self.prepared.prompt_text.clone();
        let prompt_files = self.prepared.prompt_files.clone();
        let signal = self.options.signal.clone();
        let cancel = self.consumer_cancel.clone();
        let prompt_future = client.prompt(&session_id, &prompt_text, &prompt_files, signal);
        tokio::pin!(prompt_future);
        let prompt_result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return self.abandon().await,
            result = &mut prompt_future => result,
        };
        if let Err(error) = prompt_result {
            let resolved_abort_error = abort_reason(&self.options);
            let error = normalize_cancellation(
                self.options.signal.as_ref(),
                resolved_abort_error.as_ref(),
                error,
            );
            self.cleanup.mark_threw();
            self.cleanup.cleanup().await;
            return ExecuteOutcome::Thrown(error);
        }
        self.prompt_issued = true;

        let start = CompletionEvent::Start {
            session_id: self.prepared.session_id.clone(),
            message_id: String::new(),
            model: self.prepared.resolved.canonical.clone(),
            variant: self
                .prepared
                .decision
                .variant
                .clone()
                .filter(|variant| !variant.is_empty()),
            agent: Some(self.prepared.agent.clone()),
            reused_session: self.prepared.reused,
            reasoning_enabled: self.prepared.decision.reasoning_enabled,
            note: self
                .prepared
                .decision
                .note
                .clone()
                .filter(|note| !note.is_empty()),
            fallback_from: None,
            fallback_attempts: None,
        };
        if !self.emit(start).await {
            return self.abandon().await;
        }

        loop {
            // A reconnect gap belongs to this turn only once a frame has been
            // observed (or is already queued) for it. A gap that arrives after
            // the prompt response but before the first turn frame is ignored;
            // a gap that lands while turn frames are queued (for example the
            // upstream emitted a delta, closed the stream and reconnected
            // before this task resumed after the prompt POST) must stay
            // latched until those frames are processed, or the turn would wait
            // forever for a terminal frame that the lost stream already took.
            if self.subscription.gap() && self.prompt_issued {
                if self.saw_frame {
                    let _ = self.subscription.take_gap();
                    self.stream_gap = true;
                } else if self.subscription.pending() == 0 {
                    let _ = self.subscription.take_gap();
                }
            }
            let now = now_ms();
            let remaining = self.deadline.saturating_sub(now);
            if self.stream_gap {
                let grace_ms = self.deps.config.event_grace_ms as i64;
                let grace_expiry = match self.gap_deadline {
                    Some(deadline) => deadline,
                    None => {
                        let expiry = now + remaining.max(0).min(grace_ms);
                        self.gap_deadline = Some(expiry);
                        expiry
                    }
                };
                if now >= grace_expiry && self.subscription.pending() == 0 {
                    if !self.gap_reconcile_attempted {
                        self.gap_reconcile_attempted = true;
                        match self.recover_from_gap().await {
                            Err(error) => {
                                return self.finish_with_error(error, true).await;
                            }
                            Ok(Some(recovered)) => {
                                if self.send_all(recovered.events).await.is_err() {
                                    return ExecuteOutcome::ConsumerGone;
                                }
                                if let Some(error) = recovered.error {
                                    self.cleanup.record_token_usage_then_error(&error);
                                    self.cleanup.cleanup().await;
                                    let event = self.terminal_error_event(&error);
                                    let sent = self.sink.send(event).await.is_ok();
                                    return if sent {
                                        ExecuteOutcome::Done
                                    } else {
                                        ExecuteOutcome::ConsumerGone
                                    };
                                }
                                return self.finish_via_finalise().await;
                            }
                            Ok(None) => {}
                        }
                        if self.subscription.pending() > 0 {
                            continue;
                        }
                    }
                    let error = ApiError::unavailable(
                        "OpenCode event stream reconnected mid-turn; the response may be incomplete.",
                    )
                    .with_code("event_stream_lost");
                    return self.finish_with_error(error, true).await;
                }
            }
            let remaining = self.deadline.saturating_sub(now_ms());
            if remaining <= 0 && self.subscription.pending() == 0 {
                let error = ApiError::timeout("OpenCode did not finish the request in time.");
                return self.finish_with_error(error, true).await;
            }
            if !self.saw_text
                && now_ms() > self.first_token_deadline
                && self.subscription.pending() == 0
            {
                let error = ApiError::timeout(
                    "OpenCode produced no output before the first-token timeout.",
                );
                return self.finish_with_error(error, true).await;
            }
            let now = now_ms();
            let remaining = self.deadline.saturating_sub(now);
            let wait_budget = match self.gap_deadline {
                Some(deadline) => remaining.min(deadline.saturating_sub(now)),
                None => remaining,
            };
            let wait_ms = wait_budget.clamp(0, 1_000);
            let next = self.next_frame(wait_ms).await;
            if matches!(next, NextFrame::ConsumerGone) {
                return self.abandon().await;
            }
            if self.subscription.overflowed() {
                let error = ApiError::unavailable(
                    "OpenCode event queue overflowed; the response may be incomplete.",
                )
                .with_code("event_stream_lost");
                return self.finish_with_error(error, true).await;
            }
            let frame = match next {
                NextFrame::Aborted => {
                    let error = abort_error(&self.options);
                    return self.finish_with_error(error, true).await;
                }
                NextFrame::Timeout => continue,
                NextFrame::Frame(frame) => frame,
                NextFrame::ConsumerGone => return self.abandon().await,
            };
            let frame_orderable = frame
                .created
                .is_some_and(|created| created >= EPOCH_MS_FLOOR);
            let stale = frame
                .created
                .is_some_and(|created| created >= EPOCH_MS_FLOOR && created < self.turn_floor);
            if stale {
                self.deps
                    .metrics
                    .event_frames_dropped
                    .inc_one(&[("reason", "stale")]);
                self.deps.log.debug(
                    LogFields::new()
                        .string("sessionId", self.prepared.session_id.clone())
                        .string("type", frame.kind.clone()),
                    "dropping an event frame from an earlier turn",
                );
                continue;
            }
            let next_message_id = data_str(&frame.data, "assistantMessageID")
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            if self.leftover_guard {
                let attributable = match &next_message_id {
                    Some(message_id) => !self.previous_message_ids.contains(message_id),
                    None => frame
                        .created
                        .is_some_and(|created| created >= EPOCH_MS_FLOOR),
                };
                if !attributable {
                    self.deps
                        .metrics
                        .event_frames_dropped
                        .inc_one(&[("reason", "stale")]);
                    self.deps.log.debug(
                        LogFields::new()
                            .string("sessionId", self.prepared.session_id.clone())
                            .string("type", frame.kind.clone()),
                        "dropping a leftover frame from an early-finalised turn",
                    );
                    continue;
                }
                self.leftover_guard = false;
                if !is_terminal_only_frame(&frame.kind) || next_message_id.is_some() {
                    self.saw_turn_owned_frame = true;
                }
            }

            let current = if self.held_terminal.is_some() && self.saw_turn_owned_frame {
                let held = self.held_terminal.take().expect("held terminal present");
                self.deps
                    .metrics
                    .event_frames_dropped
                    .inc_one(&[("reason", "stale")]);
                self.deps.log.debug(
                    LogFields::new()
                        .string("sessionId", self.prepared.session_id.clone())
                        .string("type", held.kind),
                    "dropping an unattributable terminal frame from an earlier turn",
                );
                frame
            } else if !self.saw_turn_owned_frame
                && is_terminal_only_frame(&frame.kind)
                && !frame_orderable
            {
                self.held_terminal = Some(frame);
                continue;
            } else {
                self.saw_turn_owned_frame = true;
                frame
            };

            let event_message_id = data_str(&current.data, "assistantMessageID")
                .map(str::to_owned)
                .filter(|value| !value.is_empty());
            self.saw_frame = true;
            if let Some(message_id) = &event_message_id {
                if self.message_id.is_empty() {
                    self.message_id = message_id.clone();
                }
                if !self.turn_message_ids.contains(message_id) {
                    self.turn_message_ids.push(message_id.clone());
                }
            }

            let data = current.data.clone();
            let kind = current.kind.as_str();
            let mut events: Vec<CompletionEvent> = Vec::new();
            let mut action = FrameAction::Continue;
            match kind {
                "session.step.started" => {
                    self.step_count += 1;
                    if let Some(mut filter) = self.filter.take() {
                        let carried = filter.finish();
                        if !carried.text.is_empty() {
                            self.collected_text.push_str(&carried.text);
                            events.push(CompletionEvent::TextDelta {
                                text: carried.text,
                                ordinal: 0,
                            });
                        }
                        if !carried.calls.is_empty() {
                            self.bridged_tool_calls += carried.calls.len();
                            events.push(CompletionEvent::ToolCalls {
                                calls: carried.calls,
                            });
                        }
                        self.filter = Some(self.prepared.bridge.create_filter());
                    }
                    self.step_text.clear();
                    self.step_reasoning.clear();
                    self.step_calls = 0;
                    self.refresh_first_token_deadline();
                    if self.message_id.is_empty() {
                        if let Some(value) = data_str(&data, "assistantMessageID") {
                            self.message_id = value.to_string();
                        }
                    }
                    if let Some(max_steps) = self.deps.config.agent_max_steps {
                        if self.step_count > max_steps {
                            self.deps.log.warn(
                                LogFields::new()
                                    .string("sessionId", self.prepared.session_id.clone())
                                    .unsigned("stepCount", self.step_count),
                                "agent step budget exhausted; ending the turn",
                            );
                            self.finish_reason = FinishReason::Length;
                            self.early_finalise = true;
                            action = FrameAction::InterruptFinalise;
                        }
                    }
                }
                "session.text.delta" => {
                    let delta = data_str(&data, "delta").unwrap_or("");
                    if !delta.is_empty() {
                        self.saw_text = true;
                        self.refresh_first_token_deadline();
                        let ordinal = ordinal_value(&data);
                        if let Some(filter) = self.filter.as_mut() {
                            let forwarded = filter.push(delta);
                            if !forwarded.is_empty() {
                                self.collected_text.push_str(&forwarded);
                                self.step_text.push_str(&forwarded);
                                events.push(CompletionEvent::TextDelta {
                                    text: forwarded,
                                    ordinal,
                                });
                            }
                            let drained = filter.drain_calls();
                            if !drained.is_empty() {
                                self.bridged_tool_calls += drained.len();
                                self.step_calls += drained.len();
                                events.push(CompletionEvent::ToolCalls { calls: drained });
                            }
                        } else {
                            self.collected_text.push_str(delta);
                            self.step_text.push_str(delta);
                            events.push(CompletionEvent::TextDelta {
                                text: delta.to_string(),
                                ordinal,
                            });
                        }
                    }
                }
                "session.text.ended" => {
                    let raw = data_str(&data, "text").unwrap_or("").to_string();
                    let ordinal = ordinal_value(&data);
                    let mut contributed_output = false;
                    let parsed = if self.prepared.bridge.active {
                        Some(self.prepared.bridge.parse(&raw))
                    } else {
                        None
                    };
                    let snapshot = parsed
                        .as_ref()
                        .map(|parsed| parsed.text.clone())
                        .unwrap_or_else(|| raw.clone());
                    if self.filter.is_some() {
                        if raw.is_empty() {
                            if let Some(filter) = self.filter.as_mut() {
                                let held = filter.finish();
                                if !held.text.is_empty() {
                                    self.collected_text.push_str(&held.text);
                                    self.step_text.push_str(&held.text);
                                    contributed_output = true;
                                    events.push(CompletionEvent::TextDelta {
                                        text: held.text,
                                        ordinal,
                                    });
                                }
                                if !held.calls.is_empty() {
                                    self.bridged_tool_calls += held.calls.len();
                                    self.step_calls += held.calls.len();
                                    contributed_output = true;
                                    events.push(CompletionEvent::ToolCalls { calls: held.calls });
                                }
                            }
                        } else {
                            self.filter = Some(self.prepared.bridge.create_filter());
                        }
                    }
                    let fresh: Vec<ToolCall> = parsed
                        .as_ref()
                        .map(|parsed| parsed.calls.iter().skip(self.step_calls).cloned().collect())
                        .unwrap_or_default();
                    if !fresh.is_empty() {
                        self.bridged_tool_calls += fresh.len();
                        self.step_calls += fresh.len();
                        contributed_output = true;
                        events.push(CompletionEvent::ToolCalls { calls: fresh });
                    }
                    let unseen = unseen_step_text(&snapshot, &self.step_text);
                    if !unseen.is_empty() {
                        self.collected_text.push_str(&unseen);
                        self.step_text.push_str(&unseen);
                        contributed_output = true;
                        events.push(CompletionEvent::TextDelta {
                            text: unseen,
                            ordinal,
                        });
                    }
                    if contributed_output {
                        self.saw_text = true;
                        self.refresh_first_token_deadline();
                    }
                    if !self.collected_text.is_empty() {
                        events.push(CompletionEvent::TextEnd {
                            text: self.collected_text.clone(),
                            ordinal,
                            message_id: if self.message_id.is_empty() {
                                None
                            } else {
                                Some(self.message_id.clone())
                            },
                        });
                    }
                }
                "session.reasoning.delta" => {
                    let delta = data_str(&data, "delta").unwrap_or("");
                    if !delta.is_empty() {
                        self.saw_text = true;
                        self.refresh_first_token_deadline();
                        self.collected_reasoning.push_str(delta);
                        self.step_reasoning.push_str(delta);
                        if self.prepared.decision.reasoning_enabled {
                            events.push(CompletionEvent::ReasoningDelta {
                                text: delta.to_string(),
                                ordinal: ordinal_value(&data),
                            });
                        }
                    }
                }
                "session.reasoning.ended" => {
                    let snapshot = data_str(&data, "text").unwrap_or("").to_string();
                    let unseen = unseen_step_text(&snapshot, &self.step_reasoning);
                    if !unseen.is_empty() {
                        self.collected_reasoning.push_str(&unseen);
                        self.step_reasoning.push_str(&unseen);
                        self.saw_text = true;
                        self.refresh_first_token_deadline();
                        if self.prepared.decision.reasoning_enabled {
                            events.push(CompletionEvent::ReasoningDelta {
                                text: unseen,
                                ordinal: ordinal_value(&data),
                            });
                        }
                    }
                    if self.prepared.decision.reasoning_enabled
                        && !self.collected_reasoning.is_empty()
                    {
                        events.push(CompletionEvent::ReasoningEnd {
                            text: self.collected_reasoning.clone(),
                            ordinal: ordinal_value(&data),
                            message_id: if self.message_id.is_empty() {
                                None
                            } else {
                                Some(self.message_id.clone())
                            },
                        });
                    }
                }
                "session.tool.input.started" => {
                    self.refresh_first_token_deadline();
                    let id = string_value(&data, "id");
                    let name = string_value(&data, "name");
                    if !name.is_empty() {
                        self.tool_names.insert(id.clone(), name.clone());
                    }
                    self.native_tool_events.insert(format!("{id}\0started"));
                    let activity = NativeToolActivity {
                        id,
                        name,
                        status: NativeToolStatus::Started,
                        input: None,
                        error: None,
                    };
                    self.native_tools.push(activity.clone());
                    events.push(CompletionEvent::NativeTool { activity });
                }
                "session.tool.called" => {
                    self.refresh_first_token_deadline();
                    let id = string_value(&data, "id");
                    self.native_tool_events.insert(format!("{id}\0called"));
                    let activity = NativeToolActivity {
                        id: id.clone(),
                        name: self.tool_names.get(&id).cloned().unwrap_or_default(),
                        status: NativeToolStatus::Called,
                        input: data.get("input").cloned(),
                        error: None,
                    };
                    events.push(CompletionEvent::NativeTool { activity });
                }
                "session.tool.success" => {
                    self.refresh_first_token_deadline();
                    let id = string_value(&data, "id");
                    self.native_tool_events.insert(format!("{id}\0succeeded"));
                    let activity = NativeToolActivity {
                        id: id.clone(),
                        name: self.tool_names.get(&id).cloned().unwrap_or_default(),
                        status: NativeToolStatus::Succeeded,
                        input: None,
                        error: None,
                    };
                    events.push(CompletionEvent::NativeTool { activity });
                }
                "session.tool.failed" => {
                    self.refresh_first_token_deadline();
                    let id = string_value(&data, "id");
                    self.native_tool_events.insert(format!("{id}\0failed"));
                    let activity = NativeToolActivity {
                        id: id.clone(),
                        name: self.tool_names.get(&id).cloned().unwrap_or_default(),
                        status: NativeToolStatus::Failed,
                        input: None,
                        error: Some(structured_error_message(data.get("error"))),
                    };
                    events.push(CompletionEvent::NativeTool { activity });
                }
                "session.step.ended" => {
                    let step_usage = usage_from_tokens_value(data.get("tokens"));
                    let usage = self.cleanup.add_usage(step_usage);
                    if let Some(message_id) = &event_message_id {
                        self.ended_message_ids.insert(message_id.clone());
                    }
                    self.finish_reason = map_finish(data_str(&data, "finish"));
                    self.raw_finish = data_str(&data, "rawFinish").map(str::to_owned);
                    if let Some(cost) = data.get("cost").and_then(Value::as_f64) {
                        if cost.is_finite() {
                            self.cleanup.add_cost(cost);
                        }
                    }
                    events.push(CompletionEvent::Usage { usage });
                    let native_tool_finished = self.finish_reason == FinishReason::ToolCalls;
                    if self.single_step && !native_tool_finished && self.bridged_tool_calls > 0 {
                        self.early_finalise = true;
                        action = FrameAction::Finalise;
                    }
                }
                "session.step.failed" => {
                    let step_usage = usage_from_tokens_value(data.get("tokens"));
                    self.cleanup.add_usage(step_usage);
                    let error = structured_error_from_value(data.get("error"));
                    action = FrameAction::Error {
                        error,
                        interrupt: false,
                    };
                }
                "session.execution.failed" => {
                    let error = structured_error_from_value(data.get("error"));
                    action = FrameAction::Error {
                        error,
                        interrupt: false,
                    };
                }
                "session.execution.interrupted" => {
                    self.finish_reason = FinishReason::Cancelled;
                    action = FrameAction::Finalise;
                }
                "session.execution.succeeded" | "session.execution.stopped" | "session.idle" => {
                    let outcome = if kind == "session.idle" {
                        data_str(&data, "outcome").unwrap_or("").to_string()
                    } else {
                        String::new()
                    };
                    if outcome == "failed" {
                        let error = structured_error_from_value(data.get("error"));
                        action = FrameAction::Error {
                            error,
                            interrupt: false,
                        };
                    } else {
                        if outcome == "interrupted" {
                            self.finish_reason = FinishReason::Cancelled;
                        }
                        action = FrameAction::Finalise;
                    }
                }
                _ => {}
            }

            if !events.is_empty() && self.send_all(events).await.is_err() {
                return ExecuteOutcome::ConsumerGone;
            }
            match action {
                FrameAction::Continue => {}
                FrameAction::Finalise => return self.finish_via_finalise().await,
                FrameAction::InterruptFinalise => {
                    self.safe_interrupt().await;
                    return self.finish_via_finalise().await;
                }
                FrameAction::Error { error, interrupt } => {
                    return self.finish_with_error(error, interrupt).await;
                }
            }
        }
    }

    async fn next_frame(&mut self, wait_ms: i64) -> NextFrame {
        if self.consumer_cancel.is_cancelled() {
            return NextFrame::ConsumerGone;
        }
        let aborted = self
            .options
            .signal
            .as_ref()
            .is_some_and(CancelToken::is_cancelled);
        if aborted {
            return NextFrame::Aborted;
        }
        if let Some(frame) = self.subscription.try_recv() {
            return NextFrame::Frame(frame);
        }
        let duration = Duration::from_millis(wait_ms.max(1) as u64);
        let sleep = tokio::time::sleep(duration);
        tokio::pin!(sleep);
        let cancel = self.consumer_cancel.clone();
        let signal = self.options.signal.clone();
        let mut recv_closed = false;
        loop {
            if signal.as_ref().is_some_and(CancelToken::is_cancelled) {
                return NextFrame::Aborted;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return NextFrame::ConsumerGone,
                _ = async {
                    match &signal {
                        Some(token) => token.cancelled().await,
                        None => std::future::pending::<()>().await,
                    }
                } => return NextFrame::Aborted,
                maybe = self.subscription.recv(), if !recv_closed => {
                    match maybe {
                        Some(frame) => return NextFrame::Frame(frame),
                        None => recv_closed = true,
                    }
                }
                _ = &mut sleep => return NextFrame::Timeout,
            }
        }
    }

    async fn finalise(&mut self) -> bool {
        if self.cleanup.session_settled() {
            return true;
        }
        let tail = self.filter.as_mut().map(|filter| filter.finish());
        if let Some(tail) = tail {
            if !tail.text.is_empty() {
                self.collected_text.push_str(&tail.text);
                if !self
                    .emit(CompletionEvent::TextDelta {
                        text: tail.text,
                        ordinal: 0,
                    })
                    .await
                {
                    return false;
                }
            }
            if !tail.calls.is_empty() {
                self.bridged_tool_calls += tail.calls.len();
                if !self
                    .emit(CompletionEvent::ToolCalls { calls: tail.calls })
                    .await
                {
                    return false;
                }
            }
        }
        if self.bridged_tool_calls > 0 {
            self.finish_reason = FinishReason::ToolCalls;
        } else if self.finish_reason == FinishReason::ToolCalls {
            self.finish_reason = FinishReason::Stop;
        }
        let text = self.collected_text.clone();
        let reasoning = self.collected_reasoning.clone();
        let consolidated_id = if self.message_id.is_empty() {
            None
        } else {
            Some(self.message_id.clone())
        };
        if !text.is_empty()
            && !self
                .emit(CompletionEvent::TextEnd {
                    text,
                    ordinal: 0,
                    message_id: consolidated_id.clone(),
                })
                .await
        {
            return false;
        }
        if !reasoning.is_empty()
            && self.prepared.decision.reasoning_enabled
            && !self
                .emit(CompletionEvent::ReasoningEnd {
                    text: reasoning,
                    ordinal: 0,
                    message_id: consolidated_id,
                })
                .await
        {
            return false;
        }
        let error_code = if self.finish_reason == FinishReason::Error {
            "upstream_error"
        } else {
            ""
        };
        self.cleanup.record_outcome(self.finish_reason, error_code);
        self.cleanup.record_token_usage();
        if self.deps.config.session_cache_enabled {
            let input = AcquireInput {
                conversation_key: self.prepared.request.conversation_key.clone(),
                canonical_model: self.prepared.resolved.canonical.clone(),
                agent: self.prepared.agent.clone(),
                variant: self.prepared.decision.variant.clone(),
                messages: self.prepared.request.messages.clone(),
                tools_hash: self.prepared.tools_hash.clone(),
                permission_profile: self.prepared.permission_profile.clone(),
                fresh: false,
                possible_leftovers: Some(self.early_finalise),
                last_message_ids: Some(self.turn_message_ids.clone()),
            };
            self.deps
                .sessions
                .commit(&self.prepared.key, &self.prepared.session_id, &input)
                .await;
        } else {
            if let Err(error) = self
                .deps
                .client
                .delete_session(&self.prepared.session_id)
                .await
            {
                self.deps.log.debug(
                    LogFields::new()
                        .string("sessionId", self.prepared.session_id.clone())
                        .string("err", error.message),
                    "could not delete the upstream session of a cache-disabled turn",
                );
            }
        }
        self.cleanup.set_session_settled(true);
        self.cleanup.cleanup().await;
        let end = CompletionEvent::End {
            finish_reason: self.finish_reason,
            usage: self.cleanup.usage(),
            message_id: self.message_id.clone(),
            raw_finish: self.raw_finish.clone().filter(|value| !value.is_empty()),
            cost: if self.cleanup.cost_reported() {
                Some(self.cleanup.total_cost())
            } else {
                None
            },
        };
        self.emit(end).await
    }

    async fn recover_from_gap(&mut self) -> Result<Option<Recovered>, ApiError> {
        let remaining = self.deadline.saturating_sub(now_ms());
        if remaining <= 0 {
            self.deps.log.debug(
                LogFields::new().string("sessionId", self.prepared.session_id.clone()),
                "skipping session message reconciliation because the request budget is exhausted",
            );
            return Ok(None);
        }
        let timeout_ms = remaining.min(RECONCILE_TIMEOUT_MS as i64).max(1);
        let request = self.deps.client.get_messages(
            &self.prepared.session_id,
            GetMessagesOptions {
                timeout_ms: Some(timeout_ms as u64),
                signal: self.options.signal.clone(),
            },
        );
        let messages =
            match tokio::time::timeout(Duration::from_millis(timeout_ms as u64), request).await {
                Ok(Ok(messages)) => messages,
                Ok(Err(error)) => {
                    if self
                        .options
                        .signal
                        .as_ref()
                        .is_some_and(CancelToken::is_cancelled)
                    {
                        if let Some(reason) = abort_reason(&self.options) {
                            return Err(reason);
                        }
                    }
                    self.deps.log.debug(
                        LogFields::new()
                            .string("sessionId", self.prepared.session_id.clone())
                            .string("err", error.message),
                        "could not reconcile a gapped turn from session messages",
                    );
                    return Ok(None);
                }
                Err(_) => {
                    self.deps.log.debug(
                        LogFields::new()
                            .string("sessionId", self.prepared.session_id.clone())
                            .string(
                                "err",
                                format!(
                                "session message reconciliation timed out after {timeout_ms} ms"
                            ),
                            ),
                        "could not reconcile a gapped turn from session messages",
                    );
                    return Ok(None);
                }
            };

        let mut belonging: Vec<(usize, AssistantMessage)> = Vec::new();
        for (index, raw) in messages.iter().enumerate() {
            let Message::Assistant(message) = raw else {
                continue;
            };
            if message.id.is_empty() {
                continue;
            }
            let created = message.time.created;
            let has_sane_epoch = created >= EPOCH_MS_FLOOR;
            if !self.turn_message_ids.contains(&message.id)
                && !(has_sane_epoch && created >= self.turn_floor)
            {
                continue;
            }
            belonging.push((index, (**message).clone()));
        }
        let Some((message_index, message)) = belonging.pop() else {
            return Ok(None);
        };
        let execution_terminal = messages[message_index + 1..].iter().any(|raw| match raw {
            Message::Idle(idle) => idle.outcome.is_some() || idle.error.is_some(),
            _ => false,
        });
        let finishes_with_tool_calls = message.finish == Some(OpencodeFinish::ToolCalls)
            || message.raw_finish.as_deref() == Some("tool-calls");
        let terminal = if finishes_with_tool_calls && message.error.is_none() {
            execution_terminal
        } else {
            message.finish.is_some() || message.time.completed.is_some() || message.error.is_some()
        };
        if !terminal {
            return Ok(None);
        }

        let mut raw_text = String::new();
        let mut raw_reasoning = String::new();
        struct RecoveredToolPart {
            id: String,
            name: String,
            input: Option<Value>,
            status: String,
            error: Option<Value>,
        }
        let mut tool_parts: Vec<RecoveredToolPart> = Vec::new();
        for part in &message.content {
            match part {
                AssistantPart::Text { text } => raw_text.push_str(text),
                AssistantPart::Reasoning { text } => raw_reasoning.push_str(text),
                AssistantPart::Tool {
                    id, name, state, ..
                } => {
                    if id.is_empty() {
                        continue;
                    }
                    let state = state.as_ref();
                    tool_parts.push(RecoveredToolPart {
                        id: id.clone(),
                        name: name.clone(),
                        input: state.and_then(|state| state.input.clone()),
                        status: state
                            .and_then(|state| state.status.clone())
                            .unwrap_or_default(),
                        error: state.and_then(|state| state.error.clone()),
                    });
                }
            }
        }

        if self.prepared.bridge.active && self.filter.is_some() {
            self.filter = Some(self.prepared.bridge.create_filter());
        }
        let mut visible_text = raw_text.clone();
        let mut fresh_calls: Vec<ToolCall> = Vec::new();
        if self.prepared.bridge.active {
            let parsed = self.prepared.bridge.parse(&raw_text);
            visible_text = parsed.text;
            fresh_calls = parsed.calls.iter().skip(self.step_calls).cloned().collect();
        }
        let unseen_text = unseen_step_text(&visible_text, &self.step_text);
        let unseen_reasoning = unseen_step_text(&raw_reasoning, &self.step_reasoning);

        let mut events: Vec<CompletionEvent> = Vec::new();
        if !fresh_calls.is_empty() {
            self.bridged_tool_calls += fresh_calls.len();
            self.step_calls += fresh_calls.len();
            events.push(CompletionEvent::ToolCalls {
                calls: fresh_calls.clone(),
            });
        }
        let recovered_calls = fresh_calls.len();
        if !unseen_text.is_empty() {
            self.collected_text.push_str(&unseen_text);
            self.step_text.push_str(&unseen_text);
            self.saw_text = true;
            self.refresh_first_token_deadline();
            events.push(CompletionEvent::TextDelta {
                text: unseen_text.clone(),
                ordinal: 0,
            });
        }
        if !unseen_reasoning.is_empty() {
            self.collected_reasoning.push_str(&unseen_reasoning);
            self.step_reasoning.push_str(&unseen_reasoning);
            self.saw_text = true;
            self.refresh_first_token_deadline();
            if self.prepared.decision.reasoning_enabled {
                events.push(CompletionEvent::ReasoningDelta {
                    text: unseen_reasoning.clone(),
                    ordinal: 0,
                });
            }
        }

        for part in tool_parts {
            let name = if !part.name.is_empty() {
                part.name.clone()
            } else {
                self.tool_names.get(&part.id).cloned().unwrap_or_default()
            };
            if !name.is_empty() {
                self.tool_names.insert(part.id.clone(), name.clone());
            }
            push_recovered_native_tool(
                NativeToolActivity {
                    id: part.id.clone(),
                    name: name.clone(),
                    status: NativeToolStatus::Started,
                    input: None,
                    error: None,
                },
                &mut self.native_tool_events,
                &mut self.native_tools,
                &mut events,
            );
            let status = part.status.to_lowercase();
            let succeeded = matches!(
                status.as_str(),
                "completed" | "complete" | "succeeded" | "success"
            );
            let failed = matches!(status.as_str(), "error" | "failed" | "failure");
            if part.input.is_some() || (!succeeded && !failed) {
                push_recovered_native_tool(
                    NativeToolActivity {
                        id: part.id.clone(),
                        name: name.clone(),
                        status: NativeToolStatus::Called,
                        input: part.input.clone(),
                        error: None,
                    },
                    &mut self.native_tool_events,
                    &mut self.native_tools,
                    &mut events,
                );
            }
            if succeeded {
                push_recovered_native_tool(
                    NativeToolActivity {
                        id: part.id.clone(),
                        name: name.clone(),
                        status: NativeToolStatus::Succeeded,
                        input: None,
                        error: None,
                    },
                    &mut self.native_tool_events,
                    &mut self.native_tools,
                    &mut events,
                );
            } else if failed {
                push_recovered_native_tool(
                    NativeToolActivity {
                        id: part.id.clone(),
                        name: name.clone(),
                        status: NativeToolStatus::Failed,
                        input: None,
                        error: Some(structured_error_message(part.error.as_ref())),
                    },
                    &mut self.native_tool_events,
                    &mut self.native_tools,
                    &mut events,
                );
            }
        }

        if !self.ended_message_ids.contains(&message.id) {
            if let Some(tokens) = message.tokens {
                let usage = self.cleanup.add_usage(to_usage(Some(&tokens)));
                events.push(CompletionEvent::Usage { usage });
            }
        }
        if !self.ended_message_ids.contains(&message.id) {
            if let Some(cost) = message.cost {
                if cost.is_finite() {
                    self.cleanup.add_cost(cost);
                }
            }
        }
        self.message_id = message.id.clone();
        if !self.turn_message_ids.contains(&message.id) {
            self.turn_message_ids.push(message.id.clone());
        }
        if message.finish.is_some() {
            self.finish_reason = map_finish_enum(message.finish);
        }
        if let Some(raw_finish) = message.raw_finish.clone().filter(|value| !value.is_empty()) {
            self.raw_finish = Some(raw_finish);
        }
        self.deps.log.info(
            LogFields::new()
                .string("sessionId", self.prepared.session_id.clone())
                .string("messageId", message.id.clone())
                .unsigned("recoveredText", utf16_len(&unseen_text) as u64)
                .unsigned("recoveredReasoning", utf16_len(&unseen_reasoning) as u64)
                .unsigned("recoveredCalls", recovered_calls as u64),
            "recovered terminal turn from session messages after an event-stream gap",
        );
        if let Some(error) = &message.error {
            return Ok(Some(Recovered {
                events,
                error: Some(structured_error_from_struct(error)),
            }));
        }
        Ok(Some(Recovered {
            events,
            error: None,
        }))
    }
}

fn push_recovered_native_tool(
    activity: NativeToolActivity,
    native_tool_events: &mut HashSet<String>,
    native_tools: &mut Vec<NativeToolActivity>,
    events: &mut Vec<CompletionEvent>,
) {
    let key = format!("{}\0{}", activity.id, activity.status.as_str());
    if native_tool_events.contains(&key) {
        return;
    }
    native_tool_events.insert(key);
    if activity.status == NativeToolStatus::Started {
        native_tools.push(activity.clone());
    }
    events.push(CompletionEvent::NativeTool { activity });
}

enum NextFrame {
    Frame(EventEnvelope),
    Timeout,
    Aborted,
    ConsumerGone,
}

async fn execute(
    prepared: Prepared,
    deps: CompletionDeps,
    options: CompletionOptions,
    sink: EventSink,
    consumer_cancel: CancelToken,
) -> ExecuteOutcome {
    let cleanup = TurnCleanup::new(&prepared, &deps);
    let _drop_guard = CleanupOnDrop(cleanup.clone());
    let subscription = deps.events.subscribe_stream(prepared.session_id.clone());
    let executor = Execute::new(
        prepared,
        deps,
        options,
        sink,
        consumer_cancel,
        cleanup,
        subscription,
    );
    executor.run().await
}

fn record_completion_failure(
    deps: &CompletionDeps,
    request: &InternalRequest,
    model: &str,
    error: &ApiError,
) {
    let code = metric_error_code_with_logger(&error.code, &deps.log);
    let stream = if request.stream { "true" } else { "false" };
    deps.metrics.completions.inc(
        &[
            ("surface", request.surface.as_str()),
            ("model", model),
            ("stream", stream),
            ("finish_reason", "error"),
            ("error_code", &code),
        ],
        1.0,
    );
}

async fn run_core(
    request: InternalRequest,
    deps: CompletionDeps,
    options: CompletionOptions,
    sink: EventSink,
    consumer_cancel: CancelToken,
) {
    if !sink.wait_request().await {
        return;
    }
    sink.permit_held.store(true, Ordering::SeqCst);
    let agent = request
        .agent
        .clone()
        .unwrap_or_else(|| deps.config.agent.clone());
    let resolved = match deps.models.resolve(&request.model).await {
        Ok(resolved) => resolved,
        Err(error) => {
            if let Some(marker) = &options.preflight_error_marker {
                marker.store(true, Ordering::SeqCst);
            }
            record_completion_failure(&deps, &request, "unknown", &error);
            let _ = sink
                .send(CompletionEvent::Error {
                    error,
                    usage: None,
                    cost: None,
                })
                .await;
            return;
        }
    };
    let prepared = match prepare(&resolved, &request, &deps, &agent, false, &options).await {
        Ok(prepared) => prepared,
        Err(error) => {
            if let Some(marker) = &options.preflight_error_marker {
                marker.store(true, Ordering::SeqCst);
            }
            record_completion_failure(&deps, &request, &resolved.canonical, &error);
            let _ = sink
                .send(CompletionEvent::Error {
                    error,
                    usage: None,
                    cost: None,
                })
                .await;
            return;
        }
    };

    match execute(
        prepared.clone(),
        deps.clone(),
        options.clone(),
        sink.clone(),
        consumer_cancel.clone(),
    )
    .await
    {
        ExecuteOutcome::Done | ExecuteOutcome::ConsumerGone => {}
        ExecuteOutcome::Thrown(error) => {
            if prepared.reused && is_stale_session(&error) {
                deps.log.info(
                    LogFields::new().string("sessionId", prepared.session_id.clone()),
                    "sticky session vanished upstream; replaying on a new session",
                );
                deps.sessions
                    .invalidate(&prepared.key, "stale-session", Some(&prepared.session_id))
                    .await;
                let fresh = match prepare(&resolved, &request, &deps, &agent, true, &options).await
                {
                    Ok(fresh) => fresh,
                    Err(replay_error) => {
                        record_completion_failure(
                            &deps,
                            &request,
                            &resolved.canonical,
                            &replay_error,
                        );
                        let _ = sink
                            .send(CompletionEvent::Error {
                                error: replay_error,
                                usage: None,
                                cost: None,
                            })
                            .await;
                        return;
                    }
                };
                match execute(
                    fresh,
                    deps.clone(),
                    options.clone(),
                    sink.clone(),
                    consumer_cancel.clone(),
                )
                .await
                {
                    ExecuteOutcome::Thrown(replay_error) => {
                        record_completion_failure(
                            &deps,
                            &request,
                            &resolved.canonical,
                            &replay_error,
                        );
                        let _ = sink
                            .send(CompletionEvent::Error {
                                error: replay_error,
                                usage: None,
                                cost: None,
                            })
                            .await;
                    }
                    ExecuteOutcome::Done | ExecuteOutcome::ConsumerGone => {}
                }
                return;
            }
            record_completion_failure(&deps, &request, &prepared.resolved.canonical, &error);
            let _ = sink
                .send(CompletionEvent::Error {
                    error,
                    usage: None,
                    cost: None,
                })
                .await;
        }
    }
}

impl NativeToolStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Input => "input",
            Self::Called => "called",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unseen_step_text_rules() {
        assert_eq!(unseen_step_text("abcdef", "abc"), "def");
        assert_eq!(unseen_step_text("abc", "abc"), "");
        assert_eq!(unseen_step_text("abc", ""), "abc");
        assert_eq!(unseen_step_text("xyz", "abc"), "");
    }

    #[test]
    fn finish_mapping() {
        assert_eq!(map_finish(Some("length")), FinishReason::Length);
        assert_eq!(map_finish(Some("tool-calls")), FinishReason::ToolCalls);
        assert_eq!(
            map_finish(Some("content-filter")),
            FinishReason::ContentFilter
        );
        assert_eq!(map_finish(Some("error")), FinishReason::Error);
        assert_eq!(map_finish(Some("unknown")), FinishReason::Stop);
        assert_eq!(map_finish(None), FinishReason::Stop);
    }
}
