//! OpenCode API gateway library.
//!
//! Modules land across the migration tasks. The crate root exposes the package
//! version, the cancellation token type shared by every cancellation-aware API,
//! and the domain contracts every later module builds on.

pub mod adapter;
pub mod errors;
pub mod types;

/// Package version reported by health responses.
pub const VERSION: &str = "1.0.0";

/// Cancellation token shared by every cancellation-aware API in this crate.
pub type CancelToken = tokio_util::sync::CancellationToken;
