//! Shared integration-test support.
//!
//! Every integration test includes this whole module, while each target uses
//! only the pieces it needs. Unused helpers are therefore expected here during
//! the staged migration.
#![allow(dead_code)]

pub mod dual_gateway;
pub mod fake_cli;
pub mod fake_upstream;
pub mod parity;
pub mod parity_scenarios;
pub mod process_parity;
