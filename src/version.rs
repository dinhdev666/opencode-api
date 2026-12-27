//! Version and service name reported by health and discovery endpoints.
//!
//! Kept in step with `Cargo.toml` and the Node `package.json` version.

/// Package version reported by `/health` and discovery endpoints.
pub const VERSION: &str = "1.0.0";

/// Service name reported in health, metrics and admin payloads.
pub const SERVICE_NAME: &str = "opencode-api";
