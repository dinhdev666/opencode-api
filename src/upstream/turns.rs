//! In-flight completion inventory and targeted operator cancellation.
//!
//! Port of `src/upstream/turns.ts`. A turn gets a server-generated id (never
//! the caller's request id, which can collide). Cancelling one aborts only that
//! turn's child token; other turns sharing the same upstream process are
//! untouched. Cancellation is recorded as operator-initiated and is idempotent.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::upstream::health::{system_clock, Clock};
use crate::util::iso_timestamp;
use crate::CancelToken;

/// Phase of an active turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TurnPhase {
    #[default]
    Preparing,
    Running,
}

impl TurnPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Running => "running",
        }
    }
}

impl fmt::Display for TurnPhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Read-only view of one active turn, as exposed by `/admin/turns`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveTurnInfo {
    pub turn_id: String,
    pub request_id: Option<String>,
    pub surface: String,
    pub model: String,
    pub stream: bool,
    pub session_id: Option<String>,
    pub phase: TurnPhase,
    pub started_at: String,
    pub started_at_ms: i64,
    /// True once an operator cancelled this turn through the registry.
    pub cancelled_by_operator: bool,
}

/// Input to [`TurnRegistry::register`].
#[derive(Debug, Clone, Default)]
pub struct RegisterTurnInput {
    pub request_id: Option<String>,
    pub surface: String,
    pub model: String,
    pub stream: bool,
}

impl RegisterTurnInput {
    pub fn new(surface: impl Into<String>, model: impl Into<String>, stream: bool) -> Self {
        Self {
            request_id: None,
            surface: surface.into(),
            model: model.into(),
            stream,
        }
    }

    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }
}

/// Result of registering one turn.
#[derive(Debug, Clone)]
pub struct RegisteredTurn {
    pub turn_id: String,
    /// Child token cancelled by targeted operator cancellation.
    pub signal: CancelToken,
}

/// Partial update for [`TurnRegistry::update`]; unset fields stay untouched.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnPatch {
    pub model: Option<String>,
    pub session_id: Option<String>,
    pub phase: Option<TurnPhase>,
}

impl TurnPatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    pub fn phase(mut self, phase: TurnPhase) -> Self {
        self.phase = Some(phase);
        self
    }
}

/// Filter for [`TurnRegistry::list`]; omitted request id returns every turn.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnListFilter {
    pub request_id: Option<String>,
}

impl TurnListFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn request_id(request_id: impl Into<String>) -> Self {
        Self {
            request_id: Some(request_id.into()),
        }
    }
}

struct TurnRecord {
    info: ActiveTurnInfo,
    token: CancelToken,
    cancel_reason: Option<ApiError>,
}

#[derive(Default)]
struct TurnState {
    order: Vec<String>,
    records: HashMap<String, TurnRecord>,
}

struct TurnRegistryInner {
    state: Mutex<TurnState>,
    clock: Clock,
    root: CancelToken,
}

/// Active-turn inventory with targeted cancellation. Cheap to clone and sync to
/// use from request handlers.
#[derive(Clone)]
pub struct TurnRegistry {
    inner: Arc<TurnRegistryInner>,
}

impl Default for TurnRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TurnRegistry {
    /// Build a registry using the system clock.
    pub fn new() -> Self {
        Self::with_clock(system_clock())
    }

    /// Build a registry with a deterministic clock.
    pub fn with_clock(clock: Clock) -> Self {
        Self {
            inner: Arc::new(TurnRegistryInner {
                state: Mutex::new(TurnState::default()),
                clock,
                root: CancelToken::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, TurnState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// Register a new active turn and return its id and child cancellation token.
    pub fn register(&self, input: RegisterTurnInput) -> RegisteredTurn {
        let started_at_ms = (self.inner.clock)();
        let turn_id = format!("turn_{}", Uuid::new_v4().simple());
        let token = self.inner.root.child_token();
        let record = TurnRecord {
            info: ActiveTurnInfo {
                turn_id: turn_id.clone(),
                request_id: input.request_id,
                surface: input.surface,
                model: input.model,
                stream: input.stream,
                session_id: None,
                phase: TurnPhase::Preparing,
                started_at: iso_from_ms(started_at_ms),
                started_at_ms,
                cancelled_by_operator: false,
            },
            token: token.clone(),
            cancel_reason: None,
        };
        let mut state = self.lock();
        state.order.push(turn_id.clone());
        state.records.insert(turn_id.clone(), record);
        RegisteredTurn {
            turn_id,
            signal: token,
        }
    }

    /// Patch the known fields of an active turn; unknown ids are ignored.
    pub fn update(&self, turn_id: &str, patch: TurnPatch) {
        let mut state = self.lock();
        let Some(record) = state.records.get_mut(turn_id) else {
            return;
        };
        if let Some(model) = patch.model {
            record.info.model = model;
        }
        if let Some(session_id) = patch.session_id {
            record.info.session_id = Some(session_id);
        }
        if let Some(phase) = patch.phase {
            record.info.phase = phase;
        }
    }

    /// Abort exactly one active turn. Unknown ids are an idempotent no-op.
    pub fn cancel(&self, turn_id: &str) -> bool {
        let mut state = self.lock();
        let Some(record) = state.records.get_mut(turn_id) else {
            return false;
        };
        cancel_record(record);
        true
    }

    /// Abort every active turn carrying `request_id`; returns the number matched.
    pub fn cancel_by_request_id(&self, request_id: &str) -> usize {
        let mut state = self.lock();
        let order = state.order.clone();
        let mut matched = 0usize;
        for turn_id in order {
            let Some(record) = state.records.get_mut(&turn_id) else {
                continue;
            };
            if record.info.request_id.as_deref() != Some(request_id) {
                continue;
            }
            cancel_record(record);
            matched += 1;
        }
        matched
    }

    /// Abort every active turn; returns the number matched.
    pub fn cancel_all(&self) -> usize {
        let mut state = self.lock();
        let order = state.order.clone();
        let mut matched = 0usize;
        for turn_id in order {
            let Some(record) = state.records.get_mut(&turn_id) else {
                continue;
            };
            cancel_record(record);
            matched += 1;
        }
        matched
    }

    /// True once an operator cancelled this turn through the registry.
    pub fn was_cancelled_by_operator(&self, turn_id: &str) -> bool {
        self.lock()
            .records
            .get(turn_id)
            .map(|record| record.info.cancelled_by_operator)
            .unwrap_or(false)
    }

    /// The operator cancellation error of a turn, when the registry aborted it.
    pub fn cancellation_reason(&self, turn_id: &str) -> Option<ApiError> {
        self.lock()
            .records
            .get(turn_id)
            .and_then(|record| record.cancel_reason.clone())
    }

    /// Remove a finished turn from the inventory.
    pub fn remove(&self, turn_id: &str) {
        let mut state = self.lock();
        if state.records.remove(turn_id).is_some() {
            state.order.retain(|existing| existing != turn_id);
        }
    }

    /// Number of active turns.
    pub fn size(&self) -> usize {
        self.lock().records.len()
    }

    /// Snapshot of active turns in registration order (ties by start time) and
    /// optionally filtered by exact request id.
    pub fn list(&self, filter: TurnListFilter) -> Vec<ActiveTurnInfo> {
        let state = self.lock();
        let mut listed: Vec<ActiveTurnInfo> = state
            .order
            .iter()
            .filter_map(|turn_id| state.records.get(turn_id))
            .filter(|record| match &filter.request_id {
                Some(request_id) => record.info.request_id.as_deref() == Some(request_id.as_str()),
                None => true,
            })
            .map(|record| record.info.clone())
            .collect();
        listed.sort_by_key(|turn| turn.started_at_ms);
        listed
    }

    /// First active turn registered with `request_id`, if any.
    pub fn find_by_request_id(&self, request_id: &str) -> Option<ActiveTurnInfo> {
        self.list(TurnListFilter::request_id(request_id))
            .into_iter()
            .next()
    }
}

fn cancel_record(record: &mut TurnRecord) {
    record.info.cancelled_by_operator = true;
    if !record.token.is_cancelled() {
        record.cancel_reason = Some(operator_cancellation_error());
        record.token.cancel();
    }
}

/// The error an operator cancellation surfaces with.
pub fn operator_cancellation_error() -> ApiError {
    ApiError::new(
        503,
        ErrorKind::UpstreamError,
        "The request was cancelled by an operator.",
        ApiErrorOptions {
            code: Some("request_cancelled".to_string()),
            ..ApiErrorOptions::default()
        },
    )
}

fn iso_from_ms(milliseconds: i64) -> String {
    if milliseconds >= 0 {
        if let Some(time) = UNIX_EPOCH.checked_add(Duration::from_millis(milliseconds as u64)) {
            return iso_timestamp(time);
        }
    }
    iso_timestamp(SystemTime::UNIX_EPOCH)
}
