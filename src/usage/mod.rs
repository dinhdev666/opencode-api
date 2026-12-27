//! Bounded usage accounting.
//!
//! `ledger` is the process-local usage and cost view behind `GET /admin/usage`,
//! with optional atomic JSONL persistence containing caller fingerprints only.

pub mod ledger;

pub use ledger::*;
