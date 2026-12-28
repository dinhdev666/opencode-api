//! Machine-readable API contract and doctor/openapi CLI checks.

use serde_json::Value;

#[test]
fn openapi_document_is_valid_and_matches_committed_contract() {
    let document = opencode_api::openapi::document();
    assert_eq!(document["openapi"], "3.1.0");
    let paths = document["paths"].as_object().expect("paths");
    for path in [
        "/v1/chat/completions",
        "/v1/responses",
        "/v1/responses/input_tokens",
        "/v1/completions",
        "/v1/messages",
        "/v1/messages/count_tokens",
        "/v1/embeddings",
        "/v1/models",
        "/v1/models/{id}",
        "/health",
        "/ready",
        "/metrics",
        "/admin/status",
        "/admin/usage",
        "/admin/usage/{key}",
        "/admin/models/health/reset",
    ] {
        assert!(paths.contains_key(path), "missing OpenAPI path {path}");
    }
    let committed = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/openapi.json"),
    )
    .expect("committed docs/openapi.json");
    let committed: Value = serde_json::from_str(&committed).expect("valid committed JSON");
    assert_eq!(document, committed);
}

#[test]
fn openapi_cli_prints_the_same_document() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_opencode-api"))
        .arg("openapi")
        .output()
        .expect("run openapi");
    assert!(output.status.success());
    let printed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON");
    assert_eq!(printed, opencode_api::openapi::document());
}

#[cfg(unix)]
#[test]
fn doctor_validates_config_and_cli_without_starting_the_gateway() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().expect("tempdir");
    let binary = dir.path().join("opencode");
    std::fs::write(&binary, "#!/bin/sh\nexit 0\n").expect("write fake cli");
    let mut permissions = std::fs::metadata(&binary).expect("metadata").permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&binary, permissions).expect("chmod");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_opencode-api"))
        .arg("doctor")
        .current_dir(dir.path())
        .env("OPENCODE_BIN", &binary)
        .env("OPENCODE_DATA_DIR", dir.path().join("data"))
        .env("OPENCODE_WORKDIR", dir.path().join("work"))
        .env_remove("OPENCODE_SERVER_URL")
        .env_remove("NODE_EXTRA_CA_CERTS")
        .output()
        .expect("run doctor");
    assert!(
        output.status.success(),
        "doctor failed: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("config: ok"));
    assert!(text.contains("cli: ok"));
}
