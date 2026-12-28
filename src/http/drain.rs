#![allow(clippy::result_large_err)]

//! Process-local drain state.
//!
//! Port of `src/http/drain.ts`. Draining takes one instance out of rotation:
//! `/ready` turns unavailable and new model-executing POSTs are rejected before
//! their bodies are parsed, while in-flight turns, probes, models, token counting
//! and admin routes stay available. State is shared by every clone.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::auth::classify_path;
use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::util::iso_timestamp;

/// Snapshot of the drain state. `since` is epoch milliseconds or `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainState {
    pub draining: bool,
    pub since: Option<i64>,
}

/// Process-local drain controller. Clones share one state.
#[derive(Debug, Clone, Default)]
pub struct DrainController {
    since: Arc<Mutex<Option<i64>>>,
}

impl DrainController {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<i64>> {
        self.since
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// True while draining mode is active.
    pub fn draining(&self) -> bool {
        self.lock().is_some()
    }

    /// Epoch milliseconds the instance started draining, if draining.
    pub fn since(&self) -> Option<i64> {
        *self.lock()
    }

    /// Current state snapshot.
    pub fn state(&self) -> DrainState {
        let since = *self.lock();
        DrainState {
            draining: since.is_some(),
            since,
        }
    }

    /// Enter draining mode with an explicit clock reading. Idempotent: a second
    /// call keeps the original timestamp.
    pub fn start(&self, now: i64) -> DrainState {
        let mut since = self.lock();
        if since.is_none() {
            *since = Some(now);
        }
        let since = *since;
        DrainState {
            draining: since.is_some(),
            since,
        }
    }

    /// Enter draining mode using the system clock.
    pub fn drain(&self) -> DrainState {
        self.start(system_now_ms())
    }

    /// Enter draining mode with an explicit clock (alias for [`Self::start`]).
    pub fn drain_at(&self, now: i64) -> DrainState {
        self.start(now)
    }

    /// Leave draining mode. Idempotent.
    pub fn resume(&self) -> DrainState {
        *self.lock() = None;
        DrainState {
            draining: false,
            since: None,
        }
    }

    /// The `/ready` error string while draining, matching `gateway is draining`.
    pub fn ready_error(&self) -> Option<&'static str> {
        if self.draining() {
            Some("gateway is draining")
        } else {
            None
        }
    }

    /// ISO timestamp for the admin payload, or `None` when not draining.
    pub fn since_iso(&self) -> Option<String> {
        let since = self.since()?;
        if since < 0 {
            return None;
        }
        let time = UNIX_EPOCH + Duration::from_millis(since as u64);
        Some(iso_timestamp(time))
    }

    /// True when an incoming request must be rejected by the drain guard.
    ///
    /// Only POSTs on the four model-executing routes are rejected; everything
    /// else (probes, models, token counting, admin, non-POST) stays available.
    pub fn rejects_request(
        &self,
        method: &str,
        matched_route: Option<&str>,
        raw_url: &str,
    ) -> bool {
        if !self.draining() || method != "POST" {
            return false;
        }
        classify_path(matched_route, raw_url).model_executing
    }

    /// Reject a model-executing POST while draining with the documented 503.
    pub fn reject_if_draining(
        &self,
        method: &str,
        matched_route: Option<&str>,
        raw_url: &str,
    ) -> Result<(), ApiError> {
        if self.rejects_request(method, matched_route, raw_url) {
            Err(draining_error())
        } else {
            Ok(())
        }
    }
}

/// The 503 error produced by the drain middleware.
pub fn draining_error() -> ApiError {
    ApiError::new(
        503,
        ErrorKind::OverloadedError,
        "The gateway is draining and is not accepting new completions.",
        ApiErrorOptions {
            code: Some("gateway_draining".to_string()),
            ..Default::default()
        },
    )
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
