//! Domain types shared by every module.
//!
//! `internal` is the wire-format-agnostic request/event model; `opencode` is
//! the typed subset of the OpenCode 2.x HTTP API. Both are re-exported here so
//! consumers can `use opencode_api::types::*`.

pub mod internal;
pub mod opencode;

pub use internal::*;
pub use opencode::*;
