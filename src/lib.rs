//! OpenCode API gateway library.
//!
//! Modules land across the migration tasks. The crate root exposes the package
//! version, the cancellation token type shared by every cancellation-aware API,
//! and the domain contracts every later module builds on.

pub mod adapter;
pub mod auth;
pub mod config;
pub mod context;
pub mod errors;
pub mod http;
pub mod logger;
pub mod media;
pub mod metrics;
pub mod openapi;
pub mod response_state;
pub mod routes;
pub mod server;
pub mod startup;
pub mod types;
pub mod upstream;
pub mod usage;
pub mod util;
pub mod version;

pub use version::VERSION;

/// Cancellation token shared by every cancellation-aware API in this crate.
pub type CancelToken = tokio_util::sync::CancellationToken;
