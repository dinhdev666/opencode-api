//! Ported configuration, startup warning, logging and metrics tests.
//!
//! Every test resolves configuration from an explicit environment map and a
//! temporary working directory: process environment is never mutated, so tests
//! remain safe under parallel execution.

use std::collections::HashMap;
use std::path::Path;

use opencode_api::config::{
    auth_required, credential_fingerprint, ensure_data_dirs, load_config_from,
    short_credential_warnings, Config, ConfigError, CredentialTier, KeyPolicy, LogLevel,
    ReasoningDefault, ReasoningField, TrustProxy, DEFAULT_API_KEY, MAX_MODEL_FALLBACKS,
    MIN_RECOMMENDED_CREDENTIAL_LENGTH,
};
use opencode_api::errors::{ApiError, ErrorKind};
use opencode_api::logger::{error_log_value, init_logging, LogFields, Logger, RequestLog};
use opencode_api::metrics::{
    classify_metric_error_code, create_metrics, metric_error_code, metric_error_code_with_logger,
    Metrics, COMPLETION_ERROR_CODES, DEFAULT_GC_DURATION_BUCKETS, OTHER_ERROR_CODE,
};
use opencode_api::startup::{
    default_api_key_note, default_key_exposure_warning, is_loopback_host, metrics_public_warning,
    private_media_url_warning, trust_proxy_warning,
};
use opencode_api::util::{is_record, number_or_zero, OrderedMap};
use opencode_api::version::{SERVICE_NAME, VERSION};
use serde_json::{json, Value};

type Env = HashMap<String, String>;

fn env(pairs: &[(&str, &str)]) -> Env {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn resolve(env: &Env, cwd: &Path, tty: bool) -> (Result<Config, ConfigError>, Vec<String>) {
    let mut warnings = Vec::new();
    let result = load_config_from(env, cwd, tty, |message| {
        warnings.push(message.to_string());
    });
    (result, warnings)
}

fn load_ok(pairs: &[(&str, &str)], cwd: &Path) -> Config {
    let environment = env(pairs);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
    result.expect("configuration should load")
}

fn load_err(pairs: &[(&str, &str)], cwd: &Path) -> String {
    let environment = env(pairs);
    let (result, _) = resolve(&environment, cwd, false);
    match result {
        Err(error) => error.to_string(),
        Ok(_) => panic!("configuration should fail"),
    }
}

fn with_config<F>(pairs: &[(&str, &str)], cwd: &Path, change: F) -> Config
where
    F: FnOnce(&mut Config),
{
    let mut config = load_ok(pairs, cwd);
    change(&mut config);
    config
}

fn tempdir() -> tempfile::TempDir {
    tempfile::tempdir().expect("temporary directory")
}

// --------------------------------------------------------------------- config

#[test]
fn defaults_match_the_typescript_configuration() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(&[], cwd);

    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 20123);
    assert_eq!(config.body_limit_bytes, 64 * 1024 * 1024);
    assert_eq!(config.body_timeout_ms, 300_000);
    assert_eq!(config.max_upstream_response_bytes, 16 * 1024 * 1024);
    assert_eq!(config.drain_ms, 10_000);
    assert_eq!(config.sse_heartbeat_ms, 15_000);
    assert_eq!(config.sse_drain_timeout_ms, 5_000);
    assert_eq!(config.trust_proxy, TrustProxy::False);
    assert_eq!(config.api_keys, vec![DEFAULT_API_KEY.to_string()]);
    assert_eq!(DEFAULT_API_KEY, "sk-dummy-123");
    assert!(config.admin_api_keys.is_empty());
    assert!(config.using_default_api_key);
    assert!(!config.allow_no_auth);
    assert!(!config.metrics_public);
    assert_eq!(config.metrics_token, None);
    assert_eq!(config.rate_limit_rpm, 0);
    assert_eq!(config.rate_limit_burst, 0);
    assert_eq!(config.key_policies, None);
    assert_eq!(config.metrics_rate_limit_rpm, 0);
    assert!(config.cors_origins.is_empty());
    assert_eq!(config.upstream_url, None);
    assert_eq!(config.upstream_password, None);
    assert!(config.upstream_autostart);
    assert_eq!(config.upstream_bin, None);
    assert_eq!(config.upstream_host, "127.0.0.1");
    assert_eq!(config.upstream_port, 20124);
    assert!(config.upstream_extra_args.is_empty());
    assert_eq!(config.upstream_start_timeout_ms, 30_000);
    assert_eq!(config.upstream_request_timeout_ms, 600_000);
    assert_eq!(config.upstream_first_token_timeout_ms, 180_000);
    assert_eq!(config.event_grace_ms, 5_000);
    assert_eq!(config.queue_max_events, 10_000);
    assert_eq!(config.max_thinking_budget_tokens, 0);
    assert_eq!(config.upstream_log_max_bytes, 32 * 1024 * 1024);
    assert_eq!(config.upstream_restart_cooldown_ms, 5_000);

    let data_dir = cwd.join(".opencode-api");
    let workdir = data_dir.join("workspace");
    assert_eq!(config.data_dir, data_dir);
    assert_eq!(config.workdir, workdir);
    assert_eq!(config.agent, "build");
    assert_eq!(config.agent_permissions, None);
    assert_eq!(config.agent_max_steps, None);
    assert_eq!(config.usage_ledger_path, None);
    assert_eq!(config.idempotency_path, None);
    assert!(config.session_cache_enabled);
    assert_eq!(config.session_ttl_ms, 30 * 60_000);
    assert_eq!(config.session_max_entries, 500);
    assert!(!config.session_persist);
    assert_eq!(config.model_cache_ttl_ms, 300_000);
    assert_eq!(config.model_aliases, None);
    assert_eq!(config.model_fallbacks, None);
    assert!(config.allowed_models.is_empty());
    assert!(!config.allow_local_files);
    assert_eq!(config.allowed_file_roots, vec![workdir]);
    assert!(config.allow_remote_media_urls);
    assert!(!config.allow_private_media_urls);
    assert_eq!(config.max_attachment_bytes, 20 * 1024 * 1024);
    assert_eq!(config.max_attachments, 16);
    assert_eq!(config.media_fetch_timeout_ms, 15_000);
    assert_eq!(config.reasoning_default, ReasoningDefault::OnRequest);
    assert!(config.tool_bridge_deny_native_tools);
    assert!(!config.expose_native_tools);
    assert_eq!(config.native_tool_event_name, "opencode.tool_call");
    assert_eq!(config.reasoning_field, ReasoningField::ReasoningContent);
    assert_eq!(config.log_level, LogLevel::Info);
    assert!(!config.log_pretty);
    assert!(config.metrics_enabled);
    assert_eq!(
        config.instance_id,
        format!("opencode-api-{}", std::process::id())
    );
    assert!(auth_required(&config));
    assert_eq!(MAX_MODEL_FALLBACKS, 8);
    assert_eq!(MIN_RECOMMENDED_CREDENTIAL_LENGTH, 16);
}

#[test]
fn every_string_list_and_boolean_override_is_parsed() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(
        &[
            ("HOST", "0.0.0.0"),
            ("OPENCODE_SERVER_PASSWORD", "upstream-secret"),
            ("OPENCODE_METRICS_TOKEN", "scrape-secret"),
            ("OPENCODE_BIN", "/opt/opencode"),
            ("OPENCODE_INTERNAL_HOST", "10.1.2.3"),
            ("OPENCODE_AGENT", "plan"),
            ("OPENCODE_NATIVE_TOOL_EVENT", "custom.tool"),
            ("OPENCODE_INSTANCE_ID", "instance-a"),
            (
                "OPENCODE_CORS_ORIGINS",
                "https://a.example, https://b.example ,",
            ),
            ("OPENCODE_SERVER_ARGS", "--print-logs, --log-level DEBUG "),
            ("OPENCODE_ALLOWED_MODELS", " opencode/big-pickle , gpt-4o ,"),
            ("OPENCODE_ALLOW_NO_AUTH", "enabled"),
            ("OPENCODE_METRICS_PUBLIC", "YES"),
            ("OPENCODE_AUTOSTART", "off"),
            ("OPENCODE_SESSION_CACHE", "0"),
            ("OPENCODE_SESSION_PERSIST", "true"),
            ("OPENCODE_ALLOW_LOCAL_FILES", "1"),
            ("OPENCODE_ALLOW_REMOTE_MEDIA_URLS", "disabled"),
            ("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS", "true"),
            ("OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS", "false"),
            ("OPENCODE_EXPOSE_NATIVE_TOOLS", "on"),
            ("OPENCODE_LOG_PRETTY", "true"),
            ("OPENCODE_METRICS_ENABLED", "no"),
            ("OPENCODE_REASONING_DEFAULT", "ALWAYS"),
            ("OPENCODE_REASONING_FIELD", "BOTH"),
            ("OPENCODE_LOG_LEVEL", "DEBUG"),
            ("OPENCODE_SERVER_URL", "https://upstream.example:20124/"),
            ("OPENCODE_DRAIN_MS", "2500"),
            ("OPENCODE_SSE_HEARTBEAT_MS", "2500"),
            ("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "0"),
            ("OPENCODE_RATE_LIMIT_RPM", "120"),
            ("OPENCODE_RATE_LIMIT_BURST", "4"),
            ("OPENCODE_METRICS_RATE_LIMIT_RPM", "180"),
            ("OPENCODE_MAX_ATTACHMENT_BYTES", "1234"),
            ("OPENCODE_MAX_ATTACHMENTS", "3"),
            ("OPENCODE_MEDIA_FETCH_TIMEOUT_MS", "2500"),
            ("OPENCODE_AGENT_MAX_STEPS", "7"),
            ("OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS", "0"),
            ("OPENCODE_UPSTREAM_LOG_MAX_BYTES", "0"),
            ("OPENCODE_QUEUE_MAX_EVENTS", "42"),
            ("OPENCODE_EVENT_GRACE_MS", "25"),
            ("OPENCODE_MAX_THINKING_BUDGET_TOKENS", "5000"),
        ],
        cwd,
    );

    assert_eq!(config.host, "0.0.0.0");
    assert_eq!(config.upstream_password.as_deref(), Some("upstream-secret"));
    assert_eq!(config.metrics_token.as_deref(), Some("scrape-secret"));
    assert_eq!(config.upstream_bin.as_deref(), Some("/opt/opencode"));
    assert_eq!(config.upstream_host, "10.1.2.3");
    assert_eq!(config.agent, "plan");
    assert_eq!(config.native_tool_event_name, "custom.tool");
    assert_eq!(config.instance_id, "instance-a");
    assert_eq!(
        config.cors_origins,
        vec!["https://a.example", "https://b.example"]
    );
    assert_eq!(
        config.upstream_extra_args,
        vec!["--print-logs", "--log-level DEBUG"]
    );
    assert_eq!(config.allowed_models, vec!["opencode/big-pickle", "gpt-4o"]);
    assert!(config.allow_no_auth);
    assert!(!auth_required(&config));
    assert!(config.metrics_public);
    assert!(!config.upstream_autostart);
    assert!(!config.session_cache_enabled);
    assert!(config.session_persist);
    assert!(config.allow_local_files);
    assert!(!config.allow_remote_media_urls);
    assert!(config.allow_private_media_urls);
    assert!(!config.tool_bridge_deny_native_tools);
    assert!(config.expose_native_tools);
    assert!(config.log_pretty);
    assert!(!config.metrics_enabled);
    assert_eq!(config.reasoning_default, ReasoningDefault::Always);
    assert_eq!(config.reasoning_field, ReasoningField::Both);
    assert_eq!(config.log_level, LogLevel::Debug);
    assert_eq!(
        config.upstream_url.as_deref(),
        Some("https://upstream.example:20124")
    );
    assert_eq!(config.drain_ms, 2500);
    assert_eq!(config.sse_heartbeat_ms, 2500);
    assert_eq!(config.sse_drain_timeout_ms, 0);
    assert_eq!(config.rate_limit_rpm, 120);
    assert_eq!(config.rate_limit_burst, 4);
    assert_eq!(config.metrics_rate_limit_rpm, 180);
    assert_eq!(config.max_attachment_bytes, 1234);
    assert_eq!(config.max_attachments, 3);
    assert_eq!(config.media_fetch_timeout_ms, 2500);
    assert_eq!(config.agent_max_steps, Some(7));
    assert_eq!(config.upstream_restart_cooldown_ms, 0);
    assert_eq!(config.upstream_log_max_bytes, 0);
    assert_eq!(config.queue_max_events, 42);
    assert_eq!(config.event_grace_ms, 25);
    assert_eq!(config.max_thinking_budget_tokens, 5000);
}

#[test]
fn log_pretty_defaults_to_whether_stdout_is_a_tty() {
    let dir = tempdir();
    let cwd = dir.path();
    let environment = Env::new();
    let (result, warnings) = resolve(&environment, cwd, true);
    assert!(warnings.is_empty());
    assert!(result.unwrap().log_pretty);

    let environment = env(&[("OPENCODE_LOG_PRETTY", "false")]);
    let (result, warnings) = resolve(&environment, cwd, true);
    assert!(warnings.is_empty());
    assert!(!result.unwrap().log_pretty);

    let environment = env(&[("OPENCODE_LOG_PRETTY", "maybe")]);
    let (result, warnings) = resolve(&environment, cwd, true);
    assert!(result.unwrap().log_pretty);
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_LOG_PRETTY; using true instead"]
    );
}

#[test]
fn boolean_spellings_and_invalid_fallbacks_match_the_oracle() {
    let dir = tempdir();
    let cwd = dir.path();

    for value in ["1", "TRUE", "yes", "On", "ENABLED"] {
        let config = load_ok(&[("OPENCODE_ALLOW_NO_AUTH", value)], cwd);
        assert!(config.allow_no_auth, "{value} should be true");
    }
    for value in ["0", "FALSE", "no", "Off", "disabled"] {
        let config = load_ok(&[("OPENCODE_ALLOW_NO_AUTH", value)], cwd);
        assert!(!config.allow_no_auth, "{value} should be false");
    }

    let environment = env(&[
        ("OPENCODE_ALLOW_NO_AUTH", "maybe"),
        ("OPENCODE_METRICS_ENABLED", "nope"),
    ]);
    let (result, warnings) = resolve(&environment, cwd, false);
    let config = result.unwrap();
    assert!(!config.allow_no_auth);
    assert!(config.metrics_enabled);
    assert_eq!(
        warnings,
        vec![
            "opencode-api: ignoring invalid value for OPENCODE_ALLOW_NO_AUTH; using false instead",
            "opencode-api: ignoring invalid value for OPENCODE_METRICS_ENABLED; using true instead",
        ]
    );
    // A warned value is never echoed.
    assert!(!warnings.join("\n").contains("maybe"));
    assert!(!warnings.join("\n").contains("nope"));
}

#[test]
fn empty_values_are_treated_as_unset() {
    let dir = tempdir();
    let cwd = dir.path();
    let environment = env(&[
        ("OPENCODE_AGENT", "   "),
        ("OPENCODE_LOG_LEVEL", ""),
        ("OPENCODE_REQUEST_TIMEOUT_MS", ""),
        ("OPENCODE_API_KEYS", ""),
        ("OPENCODE_MODEL_ALIASES", ""),
    ]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert!(warnings.is_empty(), "{warnings:?}");
    let config = result.unwrap();
    assert_eq!(config.agent, "build");
    assert_eq!(config.log_level, LogLevel::Info);
    assert_eq!(config.upstream_request_timeout_ms, 600_000);
    assert_eq!(config.api_keys, vec![DEFAULT_API_KEY.to_string()]);
    assert_eq!(config.model_aliases, None);
}

#[test]
fn integer_parsing_requires_a_whole_number() {
    let dir = tempdir();
    let cwd = dir.path();
    let environment = env(&[
        ("OPENCODE_REQUEST_TIMEOUT_MS", "10m"),
        ("OPENCODE_START_TIMEOUT_MS", "0x1000"),
    ]);
    let (result, warnings) = resolve(&environment, cwd, false);
    let config = result.unwrap();
    assert_eq!(config.upstream_request_timeout_ms, 600_000);
    assert_eq!(config.upstream_start_timeout_ms, 30_000);
    assert_eq!(
        warnings,
        vec![
            "opencode-api: ignoring invalid value for OPENCODE_START_TIMEOUT_MS; using 30000 instead",
            "opencode-api: ignoring invalid value for OPENCODE_REQUEST_TIMEOUT_MS; using 600000 instead",
        ]
    );
}

#[test]
fn out_of_range_integers_clamp_and_warn_with_the_documented_range() {
    let dir = tempdir();
    let cwd = dir.path();

    let environment = env(&[("PORT", "70000")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().port, 65_535);
    assert_eq!(
        warnings,
        vec!["opencode-api: clamping PORT to the documented range [1, 65535]"]
    );

    let environment = env(&[("PORT", "-1")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().port, 1);
    assert_eq!(warnings.len(), 1);

    let environment = env(&[("OPENCODE_MAX_ATTACHMENTS", "0")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().max_attachments, 1);
    assert_eq!(
        warnings,
        vec!["opencode-api: clamping OPENCODE_MAX_ATTACHMENTS to the documented range [1, 1000]"]
    );

    let environment = env(&[
        ("OPENCODE_DRAIN_MS", "-1"),
        ("OPENCODE_SSE_DRAIN_TIMEOUT_MS", "900000"),
    ]);
    let (result, warnings) = resolve(&environment, cwd, false);
    let config = result.unwrap();
    assert_eq!(config.drain_ms, 0);
    assert_eq!(config.sse_drain_timeout_ms, 600_000);
    assert_eq!(warnings.len(), 2);
}

#[test]
fn timer_backed_values_are_clamped_to_the_node_timer_limit() {
    let dir = tempdir();
    let cwd = dir.path();
    for (variable, getter) in [
        (
            "OPENCODE_BODY_TIMEOUT_MS",
            (|config: &Config| config.body_timeout_ms) as fn(&Config) -> u64,
        ),
        ("OPENCODE_REQUEST_TIMEOUT_MS", |config| {
            config.upstream_request_timeout_ms
        }),
        ("OPENCODE_MEDIA_FETCH_TIMEOUT_MS", |config| {
            config.media_fetch_timeout_ms
        }),
    ] {
        let environment = env(&[(variable, "2592000000")]);
        let (result, warnings) = resolve(&environment, cwd, false);
        assert_eq!(getter(&result.unwrap()), 2_147_483_647, "{variable}");
        assert_eq!(warnings.len(), 1, "{variable}");
        assert!(warnings[0].contains(variable));
        assert!(warnings[0].contains("2147483647"));
    }
}

#[test]
fn rate_limit_typos_fall_back_to_a_working_limit_and_huge_values_clamp() {
    let dir = tempdir();
    let cwd = dir.path();

    let environment = env(&[("OPENCODE_RATE_LIMIT_RPM", "60rpm")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().rate_limit_rpm, 60);
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_RATE_LIMIT_RPM; using 60 instead"]
    );

    let environment = env(&[("OPENCODE_RATE_LIMIT_RPM", "999999999999999999999")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().rate_limit_rpm, 1_000_000);
    assert_eq!(
        warnings,
        vec!["opencode-api: clamping OPENCODE_RATE_LIMIT_RPM to the documented range [0, 1000000]"]
    );

    let environment = env(&[("OPENCODE_RATE_LIMIT_RPM", "-10")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().rate_limit_rpm, 0);
    assert_eq!(warnings.len(), 1);
}

#[test]
fn sse_heartbeat_accepts_zero_and_clamps_every_other_value() {
    let dir = tempdir();
    let cwd = dir.path();

    for zero in ["0", "00", "-0"] {
        let environment = env(&[("OPENCODE_SSE_HEARTBEAT_MS", zero)]);
        let (result, warnings) = resolve(&environment, cwd, false);
        assert_eq!(result.unwrap().sse_heartbeat_ms, 0, "{zero}");
        assert!(warnings.is_empty(), "{zero}: {warnings:?}");
    }

    let environment = env(&[("OPENCODE_SSE_HEARTBEAT_MS", "10")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().sse_heartbeat_ms, 1_000);
    assert_eq!(
        warnings,
        vec!["opencode-api: clamping OPENCODE_SSE_HEARTBEAT_MS to the documented range [1000, 600000]"]
    );

    let environment = env(&[("OPENCODE_SSE_HEARTBEAT_MS", "9000000")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().sse_heartbeat_ms, 600_000);
    assert_eq!(warnings.len(), 1);

    let environment = env(&[("OPENCODE_SSE_HEARTBEAT_MS", "15s")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().sse_heartbeat_ms, 15_000);
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_SSE_HEARTBEAT_MS; using 15000 instead"]
    );
}

#[test]
fn every_documented_integer_override_and_bound_is_applied() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(
        &[
            ("PORT", "12345"),
            ("OPENCODE_MAX_BODY_BYTES", "2048"),
            ("OPENCODE_BODY_TIMEOUT_MS", "1500"),
            ("OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES", "4096"),
            ("OPENCODE_START_TIMEOUT_MS", "2500"),
            ("OPENCODE_REQUEST_TIMEOUT_MS", "3500"),
            ("OPENCODE_FIRST_TOKEN_TIMEOUT_MS", "4500"),
            ("OPENCODE_INTERNAL_PORT", "20999"),
            ("OPENCODE_SESSION_TTL_MS", "2500"),
            ("OPENCODE_SESSION_MAX", "25"),
            ("OPENCODE_MODEL_CACHE_TTL_MS", "2500"),
            ("OPENCODE_QUEUE_MAX_EVENTS", "9007199254740991"),
            ("OPENCODE_UPSTREAM_LOG_MAX_BYTES", "9007199254740991"),
        ],
        cwd,
    );
    assert_eq!(config.port, 12_345);
    assert_eq!(config.body_limit_bytes, 2048);
    assert_eq!(config.body_timeout_ms, 1500);
    assert_eq!(config.max_upstream_response_bytes, 4096);
    assert_eq!(config.upstream_start_timeout_ms, 2500);
    assert_eq!(config.upstream_request_timeout_ms, 3500);
    assert_eq!(config.upstream_first_token_timeout_ms, 4500);
    assert_eq!(config.upstream_port, 20_999);
    assert_eq!(config.session_ttl_ms, 2500);
    assert_eq!(config.session_max_entries, 25);
    assert_eq!(config.model_cache_ttl_ms, 2500);
    assert_eq!(config.queue_max_events, 9_007_199_254_740_991);
    assert_eq!(config.upstream_log_max_bytes, 9_007_199_254_740_991);

    let environment = env(&[
        ("OPENCODE_MAX_BODY_BYTES", "1"),
        ("OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES", "999999999999"),
        ("OPENCODE_INTERNAL_PORT", "0"),
    ]);
    let (result, warnings) = resolve(&environment, cwd, false);
    let config = result.unwrap();
    assert_eq!(config.body_limit_bytes, 1024);
    assert_eq!(config.max_upstream_response_bytes, 256 * 1024 * 1024);
    assert_eq!(config.upstream_port, 1);
    assert_eq!(warnings.len(), 3);
}

#[test]
fn invalid_key_sets_refuse_to_start_instead_of_installing_the_default() {
    let dir = tempdir();
    let cwd = dir.path();

    let message = load_err(&[("OPENCODE_API_KEYS", " , ")], cwd);
    assert_eq!(
        message,
        "OPENCODE_API_KEYS/OPENCODE_API_KEY is set but contains no usable key. Provide at least one non-empty key, or unset the variable to use the built-in development key."
    );

    let message = load_err(&[("OPENCODE_ADMIN_API_KEYS", " , ")], cwd);
    assert_eq!(
        message,
        "OPENCODE_ADMIN_API_KEYS is set but contains no usable key. Provide at least one non-empty key, or unset the variable to keep accepting general API keys on /admin/*."
    );

    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", "alpha, beta"),
            ("OPENCODE_API_KEY", "gamma"),
            ("OPENCODE_ADMIN_API_KEYS", "operator-a, operator-b"),
        ],
        cwd,
    );
    assert_eq!(config.api_keys, vec!["alpha", "beta", "gamma"]);
    assert!(!config.using_default_api_key);
    assert_eq!(config.admin_api_keys, vec!["operator-a", "operator-b"]);

    let config = load_ok(&[("OPENCODE_API_KEYS", "sk-dummy-123,a-real-secret")], cwd);
    assert_eq!(config.api_keys, vec!["sk-dummy-123", "a-real-secret"]);
    assert!(config.using_default_api_key);

    let config = load_ok(&[("OPENCODE_API_KEYS", "sk-dummy-123")], cwd);
    assert!(config.using_default_api_key);

    let config = load_ok(&[("OPENCODE_API_KEYS", "alpha,beta")], cwd);
    assert!(!config.using_default_api_key);
}

#[test]
fn read_only_admin_keys_are_parsed_and_redacted() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", "tenant-key"),
            ("OPENCODE_ADMIN_API_KEYS", "full-admin-key"),
            ("OPENCODE_ADMIN_READONLY_API_KEYS", "read-admin-key"),
        ],
        cwd,
    );
    assert_eq!(config.admin_read_only_api_keys, vec!["read-admin-key"]);
    assert!(!format!("{config:?}").contains("read-admin-key"));
    assert_eq!(
        load_err(&[("OPENCODE_ADMIN_READONLY_API_KEYS", " , ")], cwd),
        "OPENCODE_ADMIN_READONLY_API_KEYS is set but contains no usable key. Provide at least one non-empty key, or unset the variable."
    );
}

#[test]
fn paths_are_resolved_relative_to_the_working_directory_and_home() {
    let dir = tempdir();
    let cwd = dir.path();
    let home = cwd.join("home");
    let work = cwd.join("work");
    let home_str = home.to_string_lossy().into_owned();
    let work_str = work.to_string_lossy().into_owned();
    let config = load_ok(
        &[
            ("HOME", home_str.as_str()),
            ("OPENCODE_DATA_DIR", "state"),
            ("OPENCODE_USAGE_LEDGER_PATH", "logs/usage.jsonl"),
            ("OPENCODE_IDEMPOTENCY_PATH", "~/idempotency.jsonl"),
            ("OPENCODE_ALLOWED_FILE_ROOTS", "roots/a, ~/roots/b"),
        ],
        cwd,
    );
    assert_eq!(config.data_dir, cwd.join("state"));
    assert_eq!(config.workdir, cwd.join("state").join("workspace"));
    assert_eq!(
        config.usage_ledger_path,
        Some(cwd.join("logs").join("usage.jsonl"))
    );
    assert_eq!(
        config.idempotency_path,
        Some(home.join("idempotency.jsonl"))
    );
    assert_eq!(
        config.allowed_file_roots,
        vec![cwd.join("roots").join("a"), home.join("roots").join("b")]
    );

    let config = load_ok(
        &[
            ("HOME", home_str.as_str()),
            ("OPENCODE_DATA_DIR", "~/state"),
            ("OPENCODE_WORKDIR", work_str.as_str()),
        ],
        cwd,
    );
    assert_eq!(config.data_dir, home.join("state"));
    assert_eq!(config.workdir, work);
    assert_eq!(config.allowed_file_roots, vec![work]);
}

#[test]
fn ensure_data_dirs_creates_state_and_workspace_directories() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(&[], cwd);
    ensure_data_dirs(&config).expect("directories should be created");
    assert!(config.data_dir.is_dir());
    assert!(config.workdir.is_dir());
}

#[test]
fn reasoning_default_and_field_are_validated_case_insensitively() {
    let dir = tempdir();
    let cwd = dir.path();

    for (value, expected) in [
        ("off", ReasoningDefault::Off),
        ("ON-REQUEST", ReasoningDefault::OnRequest),
        ("Always", ReasoningDefault::Always),
    ] {
        let config = load_ok(&[("OPENCODE_REASONING_DEFAULT", value)], cwd);
        assert_eq!(config.reasoning_default, expected);
    }
    let environment = env(&[("OPENCODE_REASONING_DEFAULT", "alway")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(
        result.unwrap().reasoning_default,
        ReasoningDefault::OnRequest
    );
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_REASONING_DEFAULT; using on-request instead"]
    );

    for (value, expected) in [
        ("both", ReasoningField::Both),
        ("BOTH", ReasoningField::Both),
        ("reasoning_content", ReasoningField::ReasoningContent),
    ] {
        let config = load_ok(&[("OPENCODE_REASONING_FIELD", value)], cwd);
        assert_eq!(config.reasoning_field, expected);
    }
    let environment = env(&[("OPENCODE_REASONING_FIELD", "boht")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(
        result.unwrap().reasoning_field,
        ReasoningField::ReasoningContent
    );
    assert_eq!(
        warnings,
        vec![
            "opencode-api: ignoring invalid value for OPENCODE_REASONING_FIELD; using reasoning_content instead"
        ]
    );
    assert!(!warnings.join("").contains("boht"));
}

#[test]
fn log_level_accepts_every_pino_level_and_falls_back_to_info() {
    let dir = tempdir();
    let cwd = dir.path();
    for (value, expected) in [
        ("trace", LogLevel::Trace),
        ("DEBUG", LogLevel::Debug),
        ("Info", LogLevel::Info),
        ("warn", LogLevel::Warn),
        ("error", LogLevel::Error),
        ("FATAL", LogLevel::Fatal),
        ("silent", LogLevel::Silent),
    ] {
        let config = load_ok(&[("OPENCODE_LOG_LEVEL", value)], cwd);
        assert_eq!(config.log_level, expected);
    }
    let environment = env(&[("OPENCODE_LOG_LEVEL", "verbose")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().log_level, LogLevel::Info);
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_LOG_LEVEL; using info instead"]
    );
    assert!(!warnings.join("").contains("verbose"));
}

#[test]
fn server_url_validation_rejects_unsafe_or_unusable_values_without_echoing_them() {
    let dir = tempdir();
    let cwd = dir.path();

    assert_eq!(
        load_ok(&[("OPENCODE_SERVER_URL", "http://10.0.0.5:20124")], cwd).upstream_url,
        Some("http://10.0.0.5:20124".to_string())
    );
    assert_eq!(
        load_ok(&[("OPENCODE_SERVER_URL", "https://upstream.example/")], cwd).upstream_url,
        Some("https://upstream.example".to_string())
    );

    let message = load_err(&[("OPENCODE_SERVER_URL", "not a url")], cwd);
    assert_eq!(
        message,
        "OPENCODE_SERVER_URL is not a valid URL. Set a credential-free http(s) URL."
    );

    let message = load_err(&[("OPENCODE_SERVER_URL", "ftp://example.com")], cwd);
    assert_eq!(
        message,
        "OPENCODE_SERVER_URL must use the http:// or https:// scheme."
    );

    let message = load_err(
        &[(
            "OPENCODE_SERVER_URL",
            "http://opencode:supersecret@10.0.0.5:20124",
        )],
        cwd,
    );
    assert!(message.contains("OPENCODE_SERVER_URL"));
    assert!(message.contains("must not embed credentials"));
    assert!(!message.contains("supersecret"));

    let message = load_err(
        &[("OPENCODE_SERVER_URL", "http://10.0.0.5:20124?token=abc")],
        cwd,
    );
    assert!(message.contains("must not include a query string or fragment"));
    assert!(!message.contains("token=abc"));

    let message = load_err(
        &[("OPENCODE_SERVER_URL", "http://10.0.0.5:20124/#frag")],
        cwd,
    );
    assert!(message.contains("must not include a query string or fragment"));
    assert!(!message.contains("#frag"));

    let message = load_err(&[("OPENCODE_SERVER_URL", "http://10.0.0.5:20124/api")], cwd);
    assert!(message.contains("must point at the server root"));
}

#[test]
fn agent_permissions_are_strict_json_and_default_a_missing_effect_to_ask() {
    let dir = tempdir();
    let cwd = dir.path();

    let config = load_ok(
        &[(
            "OPENCODE_AGENT_PERMISSIONS",
            r#"[{"action":"bash","resource":"*"},{"action":"webfetch","resource":"*","effect":"deny"},{"action":"read","resource":"src","effect":"ALLOW"}]"#,
        )],
        cwd,
    );
    let rules = config.agent_permissions.expect("permissions");
    assert_eq!(rules.len(), 3);
    assert_eq!(rules[0].action, "bash");
    assert_eq!(rules[0].resource, "*");
    assert_eq!(rules[0].effect, "ask");
    assert_eq!(rules[1].effect, "deny");
    assert_eq!(rules[2].effect, "allow");

    let config = load_ok(&[("OPENCODE_AGENT_PERMISSIONS", "[]")], cwd);
    assert_eq!(config.agent_permissions, Some(Vec::new()));

    let config = load_ok(&[("OPENCODE_AGENT_PERMISSIONS", r#"[{}]"#)], cwd);
    let rules = config.agent_permissions.unwrap();
    assert_eq!(rules[0].action, "*");
    assert_eq!(rules[0].resource, "*");
    assert_eq!(rules[0].effect, "ask");

    for (value, expected) in [
        (
            r#"{"action":"*"}"#,
            "OPENCODE_AGENT_PERMISSIONS must be a JSON array of {action, resource, effect} rules.",
        ),
        (
            r#"["bash"]"#,
            "OPENCODE_AGENT_PERMISSIONS[0] must be an object with action, resource and effect.",
        ),
        (
            r#"[{"action":"bash","resource":"*","effect":"dney"}]"#,
            "OPENCODE_AGENT_PERMISSIONS[0].effect must be one of allow, ask, deny.",
        ),
        (
            r#"[{"action":"a","effect":"deny"},{"action":"b","effect":"maybe"}]"#,
            "OPENCODE_AGENT_PERMISSIONS[1].effect must be one of allow, ask, deny.",
        ),
    ] {
        let message = load_err(&[("OPENCODE_AGENT_PERMISSIONS", value)], cwd);
        assert_eq!(message, expected, "{value}");
        assert!(!message.contains("dney"));
        assert!(!message.contains("maybe"));
    }

    let message = load_err(&[("OPENCODE_AGENT_PERMISSIONS", "{not json")], cwd);
    assert_eq!(
        message,
        "OPENCODE_AGENT_PERMISSIONS must be valid JSON: an array of {action, resource, effect} rules."
    );

    for (value, expected) in [
        (
            r#"[{"action":5}]"#,
            "OPENCODE_AGENT_PERMISSIONS[0].action must be a string.",
        ),
        (
            r#"[{"resource":false}]"#,
            "OPENCODE_AGENT_PERMISSIONS[0].resource must be a string.",
        ),
        (
            r#"[{"effect":null}]"#,
            "OPENCODE_AGENT_PERMISSIONS[0].effect must be a string.",
        ),
    ] {
        assert_eq!(
            load_err(&[("OPENCODE_AGENT_PERMISSIONS", value)], cwd),
            expected,
            "{value}"
        );
    }
}

#[test]
fn model_aliases_preserve_order_and_reject_non_string_values() {
    let dir = tempdir();
    let cwd = dir.path();

    let config = load_ok(
        &[(
            "OPENCODE_MODEL_ALIASES",
            r#"{"zeta":"opencode/big-pickle","alpha":"opencode/seaglass-alpha-free"}"#,
        )],
        cwd,
    );
    let aliases = config.model_aliases.expect("aliases");
    assert_eq!(aliases.keys(), vec!["zeta", "alpha"]);
    assert_eq!(
        aliases.get("zeta").map(String::as_str),
        Some("opencode/big-pickle")
    );
    assert_eq!(
        aliases.get("alpha").map(String::as_str),
        Some("opencode/seaglass-alpha-free")
    );

    let config = load_ok(&[("OPENCODE_MODEL_ALIASES", "{}")], cwd);
    assert_eq!(config.model_aliases, Some(OrderedMap::new()));

    let message = load_err(&[("OPENCODE_MODEL_ALIASES", "[]")], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_ALIASES must be a JSON object of { alias: "provider/model" }."#
    );
    let message = load_err(&[("OPENCODE_MODEL_ALIASES", "{\"gpt-4o\":42}")], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_ALIASES["gpt-4o"] must be a non-empty "provider/model" string."#
    );
    let message = load_err(&[("OPENCODE_MODEL_ALIASES", "{\"gpt-4o\":\"   \"}")], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_ALIASES["gpt-4o"] must be a non-empty "provider/model" string."#
    );
    let message = load_err(&[("OPENCODE_MODEL_ALIASES", "{not json")], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_ALIASES must be valid JSON: an object of { alias: "provider/model" }."#
    );
}

#[test]
fn model_fallbacks_are_trimmed_limited_to_eight_and_validated() {
    let dir = tempdir();
    let cwd = dir.path();

    let config = load_ok(
        &[(
            "OPENCODE_MODEL_FALLBACKS",
            r#"{"opencode/primary":[" opencode/one ","opencode/two"]}"#,
        )],
        cwd,
    );
    let fallbacks = config.model_fallbacks.expect("fallbacks");
    assert_eq!(
        fallbacks.get("opencode/primary"),
        Some(&vec![
            "opencode/one".to_string(),
            "opencode/two".to_string()
        ])
    );

    let eight = json!(["a", "b", "c", "d", "e", "f", "g", "h"]);
    let value = json!({ "opencode/primary": eight }).to_string();
    let config = load_ok(&[("OPENCODE_MODEL_FALLBACKS", &value)], cwd);
    assert_eq!(
        config
            .model_fallbacks
            .unwrap()
            .get("opencode/primary")
            .map(Vec::len),
        Some(8)
    );

    let eight_plus =
        json!({ "opencode/primary": ["a", "b", "c", "d", "e", "f", "g", "h", "i"] }).to_string();
    let message = load_err(&[("OPENCODE_MODEL_FALLBACKS", &eight_plus)], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_FALLBACKS["opencode/primary"] may list at most 8 fallbacks."#
    );

    for (value, expected) in [
        (
            "[]",
            r#"OPENCODE_MODEL_FALLBACKS must be a JSON object of { "model": ["fallback", ...] }."#,
        ),
        (
            r#"{"opencode/primary":"opencode/one"}"#,
            r#"OPENCODE_MODEL_FALLBACKS["opencode/primary"] must be an array of non-empty model references."#,
        ),
        (
            r#"{"opencode/primary":[""]}"#,
            r#"OPENCODE_MODEL_FALLBACKS["opencode/primary"] must be an array of non-empty model references."#,
        ),
        (
            r#"{"opencode/primary":[1]}"#,
            r#"OPENCODE_MODEL_FALLBACKS["opencode/primary"] must be an array of non-empty model references."#,
        ),
    ] {
        assert_eq!(
            load_err(&[("OPENCODE_MODEL_FALLBACKS", value)], cwd),
            expected,
            "{value}"
        );
    }

    let message = load_err(&[("OPENCODE_MODEL_FALLBACKS", "{not json")], cwd);
    assert_eq!(
        message,
        r#"OPENCODE_MODEL_FALLBACKS must be valid JSON: an object of { "model": ["fallback", ...] }."#
    );
}

#[test]
fn credential_fingerprints_match_the_node_hash_and_never_retain_the_secret() {
    assert_eq!(
        credential_fingerprint("tenant-secret-key"),
        "key:6bb9e18101dd41f9"
    );
    assert_eq!(
        credential_fingerprint("another-secret"),
        "key:ce1807e913c97047"
    );
    assert_eq!(
        credential_fingerprint("not-configured-in-this-process"),
        "key:547db2b365a359b2"
    );
}

#[test]
fn key_policies_hash_literals_and_fingerprints_into_a_bounded_map() {
    let dir = tempdir();
    let cwd = dir.path();
    let literal = "tenant-secret-key";
    let fingerprint_only = "key:547db2b365a359b2";
    let bare_hex = "CE1807E913C97047";
    let policies = json!({
        literal: {
            "rpm": 120,
            "burst": 4,
            "models": [" opencode/big-pickle ", "fast"],
            "maxConcurrent": 2,
            "tokenBudget": 1000,
            "costBudget": 1.5,
            "budgetWindowMs": 60000
        },
        fingerprint_only: { "rpm": 30 },
        bare_hex: { "burst": 2 },
    })
    .to_string();

    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", literal),
            ("OPENCODE_KEY_POLICIES", &policies),
        ],
        cwd,
    );
    let policies = config.key_policies.expect("key policies");
    assert_eq!(policies.len(), 3);
    assert_eq!(
        policies.get(&credential_fingerprint(literal)),
        Some(&KeyPolicy {
            rpm: Some(120),
            burst: Some(4),
            models: Some(vec!["opencode/big-pickle".to_string(), "fast".to_string()]),
            max_concurrent: Some(2),
            token_budget: Some(1000),
            cost_budget: Some(1.5),
            budget_window_ms: Some(60_000),
        })
    );
    assert_eq!(
        policies.get("key:547db2b365a359b2"),
        Some(&KeyPolicy {
            rpm: Some(30),
            ..Default::default()
        })
    );
    assert_eq!(
        policies.get("key:ce1807e913c97047"),
        Some(&KeyPolicy {
            burst: Some(2),
            ..Default::default()
        })
    );
    let serialised = format!("{policies:?}");
    assert!(!serialised.contains(literal));
    assert!(!serialised.contains("not-configured-in-this-process"));
    assert_eq!(load_ok(&[], cwd).key_policies, None);
}

#[test]
fn invalid_key_policies_refuse_startup_without_echoing_credentials() {
    let dir = tempdir();
    let cwd = dir.path();
    let base = [("OPENCODE_API_KEYS", "tenant-secret-key")];

    let cases = [
        (
            "{not json",
            "OPENCODE_KEY_POLICIES must be valid JSON: an object of { \"key:<16 hex>\": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget?, budgetWindowMs? } }.",
        ),
        (
            "[]",
            "OPENCODE_KEY_POLICIES must be a JSON object of { \"key:<16 hex>\": { rpm?, burst?, models?, maxConcurrent?, tokenBudget?, costBudget?, budgetWindowMs? } }.",
        ),
        (
            r#"{"tenant-secret-key":5}"#,
            "OPENCODE_KEY_POLICIES entry 0 must be an object of policy fields.",
        ),
        (
            r#"{"tenant-secret-key":{"rpm":10,"limit":5}}"#,
            "OPENCODE_KEY_POLICIES entry 0 has an unknown field; allowed fields are rpm, burst, models, maxConcurrent, tokenBudget, costBudget, budgetWindowMs.",
        ),
        (
            r#"{"tenant-secret-key":{"rpm":1.5}}"#,
            "OPENCODE_KEY_POLICIES entry 0.rpm must be an integer from 0 to 1000000.",
        ),
        (
            r#"{"tenant-secret-key":{"rpm":-1}}"#,
            "OPENCODE_KEY_POLICIES entry 0.rpm must be an integer from 0 to 1000000.",
        ),
        (
            r#"{"tenant-secret-key":{"maxConcurrent":0}}"#,
            "OPENCODE_KEY_POLICIES entry 0.maxConcurrent must be an integer from 1 to 100000.",
        ),
        (
            r#"{"tenant-secret-key":{"tokenBudget":1.5}}"#,
            "OPENCODE_KEY_POLICIES entry 0.tokenBudget must be an integer from 0 to 9007199254740991.",
        ),
        (
            r#"{"tenant-secret-key":{"costBudget":-0.1}}"#,
            "OPENCODE_KEY_POLICIES entry 0.costBudget must be a finite non-negative number.",
        ),
        (
            r#"{"tenant-secret-key":{"models":"opencode/big-pickle"}}"#,
            "OPENCODE_KEY_POLICIES entry 0.models must be an array of non-empty model references.",
        ),
        (
            r#"{"tenant-secret-key":{"models":[""]}}"#,
            "OPENCODE_KEY_POLICIES entry 0.models must be an array of non-empty model references.",
        ),
    ];
    for (value, expected) in cases {
        let environment = env(&[base[0], ("OPENCODE_KEY_POLICIES", value)]);
        let (result, _) = resolve(&environment, cwd, false);
        assert_eq!(
            result.expect_err("invalid policies").to_string(),
            expected,
            "{value}"
        );
    }

    let environment = env(&[
        ("OPENCODE_API_KEYS", "tenant-secret-key"),
        (
            "OPENCODE_KEY_POLICIES",
            r#"{"unknown-secret-key":{"rpm":10}}"#,
        ),
    ]);
    let (result, _) = resolve(&environment, cwd, false);
    let message = result.expect_err("unknown target").to_string();
    assert_eq!(
        message,
        "OPENCODE_KEY_POLICIES entry 0 must name a configured API key or a \"key:<16 hex>\" fingerprint."
    );
    assert!(!message.contains("unknown-secret-key"));

    let duplicate = r#"{"tenant-secret-key":{"rpm":10},"key:6bb9e18101dd41f9":{"rpm":20}}"#;
    let environment = env(&[
        ("OPENCODE_API_KEYS", "tenant-secret-key"),
        ("OPENCODE_KEY_POLICIES", duplicate),
    ]);
    let (result, _) = resolve(&environment, cwd, false);
    assert_eq!(
        result.expect_err("duplicate target").to_string(),
        "OPENCODE_KEY_POLICIES has more than one policy for the same caller (entry 1)."
    );
}

#[test]
fn trust_proxy_grammar_matches_the_documented_forms() {
    let dir = tempdir();
    let cwd = dir.path();

    for value in ["true", "yes", "on", "enabled", "TRUE"] {
        let config = load_ok(&[("OPENCODE_TRUST_PROXY", value)], cwd);
        assert_eq!(config.trust_proxy, TrustProxy::True, "{value}");
    }
    for value in ["false", "no", "off", "disabled", "0"] {
        let config = load_ok(&[("OPENCODE_TRUST_PROXY", value)], cwd);
        assert_eq!(config.trust_proxy, TrustProxy::False, "{value}");
    }
    assert_eq!(load_ok(&[], cwd).trust_proxy, TrustProxy::False);

    assert_eq!(
        load_ok(&[("OPENCODE_TRUST_PROXY", "1")], cwd).trust_proxy,
        TrustProxy::Hops(1)
    );
    assert_eq!(
        load_ok(&[("OPENCODE_TRUST_PROXY", "2")], cwd).trust_proxy,
        TrustProxy::Hops(2)
    );
    assert_eq!(
        load_ok(
            &[("OPENCODE_TRUST_PROXY", "10.0.0.0/8, 192.168.0.0/16,::1")],
            cwd
        )
        .trust_proxy,
        TrustProxy::List(vec![
            "10.0.0.0/8".to_string(),
            "192.168.0.0/16".to_string(),
            "::1".to_string(),
        ])
    );
    assert_eq!(
        load_ok(&[("OPENCODE_TRUST_PROXY", "10.0.0.0/8")], cwd).trust_proxy,
        TrustProxy::List(vec!["10.0.0.0/8".to_string()])
    );
    assert_eq!(
        load_ok(&[("OPENCODE_TRUST_PROXY", "FD00::/8")], cwd).trust_proxy,
        TrustProxy::List(vec!["fd00::/8".to_string()])
    );

    for value in [
        "999.999.999.999",
        "10.0.0.0/33",
        "2001:db8::/129",
        "abc",
        ":::",
        "::1%eth0",
        "0.0.0.0/0",
        "0.0.0.0/1",
        "::/0",
        "::/1",
        "/24",
        "-3",
        "10.0.0.0/8,not-an-address",
    ] {
        let environment = env(&[("OPENCODE_TRUST_PROXY", value)]);
        let (result, warnings) = resolve(&environment, cwd, false);
        assert_eq!(result.unwrap().trust_proxy, TrustProxy::False, "{value}");
        assert_eq!(warnings.len(), 1, "{value}");
        assert!(warnings[0].contains("OPENCODE_TRUST_PROXY"), "{value}");
        assert!(!warnings[0].contains(value) || value == "-3", "{value}");
    }
    let environment = env(&[("OPENCODE_TRUST_PROXY", "behind-a-proxy")]);
    let (result, warnings) = resolve(&environment, cwd, false);
    assert_eq!(result.unwrap().trust_proxy, TrustProxy::False);
    assert_eq!(
        warnings,
        vec!["opencode-api: ignoring invalid value for OPENCODE_TRUST_PROXY; using 0 instead"]
    );
    assert!(!warnings[0].contains("behind-a-proxy"));

    for value in [
        "10.0.0.0/8",
        "172.16.0.0/12",
        "fd00::/8",
        "127.0.0.1",
        "::1",
        "10.0.0.0/2",
    ] {
        let environment = env(&[("OPENCODE_TRUST_PROXY", value)]);
        let (result, warnings) = resolve(&environment, cwd, false);
        assert_ne!(result.unwrap().trust_proxy, TrustProxy::False, "{value}");
        assert!(warnings.is_empty(), "{value}: {warnings:?}");
    }
}

#[test]
fn agent_max_steps_requires_a_positive_safe_integer() {
    let dir = tempdir();
    let cwd = dir.path();
    assert_eq!(
        load_ok(&[("OPENCODE_AGENT_MAX_STEPS", "5")], cwd).agent_max_steps,
        Some(5)
    );
    for value in ["0", "-1", "abc", "999999999999999999999999999"] {
        let environment = env(&[("OPENCODE_AGENT_MAX_STEPS", value)]);
        let (result, warnings) = resolve(&environment, cwd, false);
        assert_eq!(result.unwrap().agent_max_steps, None, "{value}");
        assert_eq!(
            warnings,
            vec!["opencode-api: ignoring invalid value for OPENCODE_AGENT_MAX_STEPS"],
            "{value}"
        );
    }
}

#[test]
fn short_credential_warnings_report_tier_and_length_only() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", "short-api,a-sufficiently-long-api-key"),
            (
                "OPENCODE_ADMIN_API_KEYS",
                "short-admin,a-sufficiently-long-admin-key",
            ),
            ("OPENCODE_METRICS_TOKEN", "short-metrics"),
        ],
        cwd,
    );
    let warnings = short_credential_warnings(&config);
    assert_eq!(
        warnings,
        vec![
            opencode_api::config::ShortCredentialWarning {
                tier: CredentialTier::Api,
                length: "short-api".len()
            },
            opencode_api::config::ShortCredentialWarning {
                tier: CredentialTier::Admin,
                length: "short-admin".len()
            },
            opencode_api::config::ShortCredentialWarning {
                tier: CredentialTier::Metrics,
                length: "short-metrics".len()
            },
        ]
    );
    let serialised = format!("{warnings:?}");
    assert!(!serialised.contains("short-api"));
    assert!(!serialised.contains("short-admin"));
    assert!(!serialised.contains("short-metrics"));
    assert_eq!(CredentialTier::Api.as_str(), "api");
    assert_eq!(CredentialTier::Admin.as_str(), "admin");
    assert_eq!(CredentialTier::Metrics.as_str(), "metrics");

    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", "sk-dummy-123"),
            (
                "OPENCODE_ADMIN_API_KEYS",
                "sk-dummy-123,a-sufficiently-long-admin-key",
            ),
        ],
        cwd,
    );
    assert!(short_credential_warnings(&config).is_empty());
}

#[test]
fn config_debug_output_redacts_every_credential() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(
        &[
            ("OPENCODE_API_KEYS", "api-secret-value"),
            ("OPENCODE_ADMIN_API_KEYS", "admin-secret-value"),
            ("OPENCODE_METRICS_TOKEN", "metrics-secret-value"),
            ("OPENCODE_SERVER_PASSWORD", "upstream-secret-value"),
        ],
        cwd,
    );
    let debug = format!("{config:?}");
    for secret in [
        "api-secret-value",
        "admin-secret-value",
        "metrics-secret-value",
        "upstream-secret-value",
    ] {
        assert!(!debug.contains(secret), "Debug leaked {secret}");
    }
    assert!(debug.contains("[redacted]"));
}

// -------------------------------------------------------------------- startup

#[test]
fn default_api_key_note_names_the_published_key_and_the_remedy() {
    let note = default_api_key_note("/srv/app");
    assert!(note.contains(DEFAULT_API_KEY));
    let env_path = Path::new("/srv/app").join(".env");
    assert!(note.contains(env_path.to_string_lossy().as_ref()));
    assert!(note.contains("OPENCODE_ALLOW_NO_AUTH"));
    assert!(!note.contains("because OPENCODE_API_KEYS is not set"));
}

#[test]
fn loopback_detection_accepts_every_spelling_and_stays_fail_closed() {
    for host in [
        "127.0.0.1",
        "127.9.9.9",
        "127.255.255.254",
        "::1",
        "[::1]",
        "0:0:0:0:0:0:0:1",
        "[0:0:0:0:0:0:0:1]",
        "::ffff:127.0.0.1",
        "::ffff:7f00:1",
        "localhost",
        "LOCALHOST",
        "  LOCALHOST  ",
    ] {
        assert!(is_loopback_host(host), "{host} should be loopback");
    }
    for host in [
        "0.0.0.0",
        "::",
        "8.8.8.8",
        "2001:db8::1",
        "::ffff:8.8.8.8",
        "127.1",
        "127.0.0.1.evil.example",
        "gateway.example.com",
        "",
    ] {
        assert!(!is_loopback_host(host), "{host} should not be loopback");
    }
}

#[test]
fn default_key_exposure_warning_reports_every_credential_tier() {
    let dir = tempdir();
    let cwd = dir.path();
    let exposed = with_config(&[], cwd, |config| config.host = "0.0.0.0".to_string());
    let message = default_key_exposure_warning(&exposed).expect("warning");
    assert!(message.contains("OPENCODE_API_KEYS"));
    assert!(message.contains(DEFAULT_API_KEY));
    assert!(message.contains("HOST=0.0.0.0"));
    assert!(message.contains("starts anyway"));
    assert!(message.contains("OPENCODE_ALLOW_NO_AUTH"));

    for host in [
        "127.0.0.1",
        "127.5.5.5",
        "::1",
        "localhost",
        "::ffff:127.0.0.1",
        "[::1]",
    ] {
        let config = with_config(&[], cwd, |config| config.host = host.to_string());
        assert_eq!(default_key_exposure_warning(&config), None, "{host}");
    }

    let config = with_config(&[], cwd, |config| {
        config.host = "gateway.example.com".to_string()
    });
    assert!(default_key_exposure_warning(&config).is_some());

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.using_default_api_key = false;
    });
    assert_eq!(default_key_exposure_warning(&config), None);

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.allow_no_auth = true;
    });
    assert_eq!(default_key_exposure_warning(&config), None);

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.using_default_api_key = false;
        config.admin_api_keys = vec![DEFAULT_API_KEY.to_string()];
    });
    let message = default_key_exposure_warning(&config).expect("admin tier warning");
    assert!(message.contains("OPENCODE_ADMIN_API_KEYS"));
    assert!(message.contains(DEFAULT_API_KEY));

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.using_default_api_key = false;
        config.metrics_token = Some(DEFAULT_API_KEY.to_string());
    });
    let message = default_key_exposure_warning(&config).expect("metrics tier warning");
    assert!(message.contains("OPENCODE_METRICS_TOKEN"));
    assert!(message.contains(DEFAULT_API_KEY));

    let config = with_config(&[], cwd, |config| {
        config.host = "127.0.0.1".to_string();
        config.using_default_api_key = false;
        config.admin_api_keys = vec![DEFAULT_API_KEY.to_string()];
        config.metrics_token = Some(DEFAULT_API_KEY.to_string());
    });
    assert_eq!(default_key_exposure_warning(&config), None);

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.using_default_api_key = false;
        config.admin_api_keys = vec!["a-real-admin-secret".to_string()];
        config.metrics_token = Some("a-real-metrics-secret".to_string());
    });
    assert_eq!(default_key_exposure_warning(&config), None);

    // The API tier wins the precedence order when several tiers expose it.
    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.using_default_api_key = true;
        config.admin_api_keys = vec![DEFAULT_API_KEY.to_string()];
        config.metrics_token = Some(DEFAULT_API_KEY.to_string());
    });
    assert!(default_key_exposure_warning(&config)
        .expect("warning")
        .contains("OPENCODE_API_KEYS"));
}

#[test]
fn private_media_warning_fires_only_for_an_exposed_host_with_the_guard_off() {
    let dir = tempdir();
    let cwd = dir.path();
    for host in ["127.0.0.1", "::1", "localhost"] {
        let config = with_config(&[], cwd, |config| {
            config.host = host.to_string();
            config.allow_private_media_urls = true;
        });
        assert_eq!(private_media_url_warning(&config), None, "{host}");
    }
    let config = with_config(&[], cwd, |config| config.host = "0.0.0.0".to_string());
    assert_eq!(private_media_url_warning(&config), None);

    let config = with_config(&[], cwd, |config| {
        config.host = "0.0.0.0".to_string();
        config.allow_private_media_urls = true;
    });
    let message = private_media_url_warning(&config).expect("warning");
    assert!(message.contains("OPENCODE_ALLOW_PRIVATE_MEDIA_URLS"));
    assert!(message.contains("SSRF"));

    let config = with_config(&[], cwd, |config| {
        config.host = "10.0.0.5".to_string();
        config.allow_private_media_urls = true;
    });
    assert!(private_media_url_warning(&config)
        .expect("warning")
        .contains("SSRF"));
}

#[test]
fn metrics_public_warning_fires_for_an_anonymous_exposed_scrape() {
    let dir = tempdir();
    let cwd = dir.path();
    let exposed = load_ok(
        &[("HOST", "0.0.0.0"), ("OPENCODE_METRICS_PUBLIC", "true")],
        cwd,
    );
    let message = metrics_public_warning(&exposed).expect("warning");
    assert!(message.contains("HOST=0.0.0.0"));
    assert!(message.contains("OPENCODE_METRICS_TOKEN"));

    for pairs in [
        vec![("HOST", "127.0.0.1"), ("OPENCODE_METRICS_PUBLIC", "true")],
        vec![
            ("HOST", "0.0.0.0"),
            ("OPENCODE_METRICS_PUBLIC", "true"),
            ("OPENCODE_METRICS_TOKEN", "scrape-secret"),
        ],
        vec![
            ("HOST", "0.0.0.0"),
            ("OPENCODE_METRICS_PUBLIC", "true"),
            ("OPENCODE_METRICS_ENABLED", "false"),
        ],
        vec![("HOST", "0.0.0.0"), ("OPENCODE_METRICS_PUBLIC", "false")],
    ] {
        let config = load_ok(&pairs, cwd);
        assert_eq!(metrics_public_warning(&config), None, "{pairs:?}");
    }
}

#[test]
fn trust_proxy_warning_names_the_forged_header_and_the_supported_form() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = load_ok(&[("HOST", "0.0.0.0"), ("OPENCODE_TRUST_PROXY", "1")], cwd);
    let message = trust_proxy_warning(&config).expect("warning");
    assert!(message.contains("HOST=0.0.0.0"));
    assert!(message.contains("x-forwarded-for"));
    assert!(message.contains("request.ip"));
    assert!(message.contains("10.0.0.0/8"));
    assert!(message.contains("hop count of 1"));

    let config = load_ok(
        &[
            ("HOST", "gateway.example.com"),
            ("OPENCODE_TRUST_PROXY", "true"),
        ],
        cwd,
    );
    let message = trust_proxy_warning(&config).expect("warning");
    assert!(message.contains("OPENCODE_TRUST_PROXY"));
    assert!(message.contains("true (every hop)"));

    for host in ["127.0.0.1", "127.5.5.5", "::1", "localhost"] {
        for value in ["true", "2"] {
            let config = with_config(&[], cwd, |config| {
                config.host = host.to_string();
                config.trust_proxy = if value == "true" {
                    TrustProxy::True
                } else {
                    TrustProxy::Hops(2)
                };
            });
            assert_eq!(trust_proxy_warning(&config), None, "{host} {value}");
        }
    }
    for value in ["false", "0", "10.0.0.0/8"] {
        let config = load_ok(&[("HOST", "0.0.0.0"), ("OPENCODE_TRUST_PROXY", value)], cwd);
        assert_eq!(trust_proxy_warning(&config), None, "{value}");
    }
}

// --------------------------------------------------------------------- logger

fn capture(config: &Config, emit: impl FnOnce(&Logger)) -> Vec<String> {
    let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink_lines = std::sync::Arc::clone(&lines);
    let logger = Logger::with_sink(config, move |line| {
        sink_lines
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(line.to_string());
    });
    emit(&logger);
    let captured = lines
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    captured
}

fn logger_config(pairs: &[(&str, &str)], cwd: &Path) -> Config {
    load_ok(pairs, cwd)
}

fn parse_line(line: &str) -> Value {
    serde_json::from_str(line).expect("valid JSON log line")
}

#[test]
fn json_logs_carry_pino_levels_base_fields_custom_fields_and_msg() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(
        &[
            ("OPENCODE_LOG_LEVEL", "info"),
            ("OPENCODE_INSTANCE_ID", "opencode-api-123"),
        ],
        cwd,
    );
    let lines = capture(&config, |log| {
        log.info_msg("hello");
        log.info(
            LogFields::new()
                .field("a", json!(1))
                .string("b", "x")
                .field("nested", json!({"z": true})),
            "with fields",
        );
        log.warn(
            LogFields::new().field("usingDefaultApiKey", json!(true)),
            "default key",
        );
        log.debug_msg("hidden");
    });
    assert_eq!(lines.len(), 3);

    let first = parse_line(&lines[0]);
    assert_eq!(first["level"], 30);
    assert_eq!(first["msg"], "hello");
    assert_eq!(first["service"], "opencode-api");
    assert_eq!(first["instance"], "opencode-api-123");
    let time = first["time"].as_str().expect("time string");
    assert!(time.ends_with('Z'));
    assert_eq!(time.len(), 24, "{time}");
    assert_eq!(&time[4..5], "-");
    assert_eq!(&time[10..11], "T");
    assert_eq!(&time[13..14], ":");

    let second = parse_line(&lines[1]);
    assert_eq!(second["level"], 30);
    assert_eq!(second["a"], 1);
    assert_eq!(second["b"], "x");
    assert_eq!(second["nested"]["z"], true);
    assert_eq!(second["msg"], "with fields");

    let third = parse_line(&lines[2]);
    assert_eq!(third["level"], 40);
    assert_eq!(third["usingDefaultApiKey"], true);
    assert_eq!(third["msg"], "default key");
}

#[test]
fn log_levels_filter_events_like_pino() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "warn")], cwd);
    let lines = capture(&config, |log| {
        log.trace_msg("trace");
        log.debug_msg("debug");
        log.info_msg("info");
        log.warn_msg("warn");
        log.error_msg("error");
        log.fatal_msg("fatal");
    });
    let messages: Vec<String> = lines
        .iter()
        .map(|line| parse_line(line)["msg"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(messages, vec!["warn", "error", "fatal"]);
    for (line, level) in lines.iter().zip([40, 50, 60]) {
        assert_eq!(parse_line(line)["level"], level);
    }

    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "silent")], cwd);
    let lines = capture(&config, |log| {
        log.trace_msg("trace");
        log.debug_msg("debug");
        log.info_msg("info");
        log.warn_msg("warn");
        log.error_msg("error");
        log.fatal_msg("fatal");
    });
    assert!(lines.is_empty());
}

#[test]
fn redaction_censors_every_credential_spelling_at_every_depth() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "info")], cwd);
    let fields = json!({
        "upstreamPassword": "secret-upstream-password",
        "password": "secret-top-level-password",
        "apiKey": "secret-top-level-api-key",
        "headers": {
            "authorization": "Bearer secret-header-token",
            "x-api-key": "secret-header-api-key"
        },
        "nested": {
            "authorization": "Bearer secret-nested-token",
            "password": "secret-nested-password",
            "apiKey": "secret-nested-api-key-field",
            "upstreamPassword": "secret-nested-upstream-password"
        },
        "envelope": {
            "inner": {
                "authorization": "Bearer secret-deep-token",
                "x-api-key": "secret-deep-api-key",
                "password": "secret-deep-password",
                "apiKey": "secret-deep-api-key-field",
                "upstreamPassword": "secret-deep-upstream-password"
            }
        },
        "context": {
            "headers": {
                "authorization": "Bearer secret-context-token",
                "x-api-key": "secret-context-api-key"
            },
            "body": {
                "password": "secret-context-password",
                "apiKey": "secret-context-api-key-field"
            }
        }
    });
    let lines = capture(&config, |log| {
        log.info(fields, "redaction check");
    });
    let output = lines.join("\n");
    assert!(output.contains("[redacted]"));
    for secret in [
        "secret-upstream-password",
        "secret-top-level-password",
        "secret-top-level-api-key",
        "secret-header-token",
        "secret-header-api-key",
        "secret-nested-token",
        "secret-nested-password",
        "secret-nested-api-key-field",
        "secret-nested-upstream-password",
        "secret-deep-token",
        "secret-deep-api-key",
        "secret-deep-password",
        "secret-deep-api-key-field",
        "secret-deep-upstream-password",
        "secret-context-token",
        "secret-context-api-key",
        "secret-context-password",
        "secret-context-api-key-field",
    ] {
        assert!(!output.contains(secret), "leaked {secret}");
    }

    let record = parse_line(&lines[0]);
    assert_eq!(record["password"], "[redacted]");
    assert_eq!(record["headers"]["authorization"], "[redacted]");
    assert_eq!(record["headers"]["x-api-key"], "[redacted]");
    assert_eq!(
        record["envelope"]["inner"]["upstreamPassword"],
        "[redacted]"
    );
}

#[test]
fn error_serializer_allow_lists_safe_fields_and_never_logs_bodies_or_details() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "error")], cwd);
    let error = ApiError::new(
        502,
        ErrorKind::UpstreamError,
        "upstream failed",
        opencode_api::errors::ApiErrorOptions {
            code: Some("upstream_failed".to_string()),
            upstream_status: Some(500),
            upstream_body: Some(r#"{"authorization":"Bearer secret-token"}"#.to_string()),
            details: Some(json!({"prompt": "prompt-secret"})),
            ..Default::default()
        },
    );
    let safe = error_log_value(&error);
    assert_eq!(safe["type"], "ApiError");
    assert_eq!(safe["message"], "upstream failed");
    assert_eq!(safe["code"], "upstream_failed");
    assert_eq!(safe["status"], 502);
    assert_eq!(safe["kind"], "upstream_error");
    assert!(safe.get("upstreamBody").is_none());
    assert!(safe.get("details").is_none());

    let lines = capture(&config, |log| {
        log.error(LogFields::new().err(&error), "request failed");
        log.error(
            LogFields::new().field(
                "err",
                json!({
                    "type": "TypeError",
                    "message": "plain failure",
                    "code": "E_UPSTREAM",
                    "status": 503,
                    "kind": "upstream_error",
                    "stack": "TypeError: plain failure\n    at test",
                    "upstreamBody": "{\"authorization\":\"Bearer secret-token\"}",
                    "details": {"prompt": "prompt-secret"},
                    "cause": "cause-secret"
                }),
            ),
            "object failure",
        );
        log.error(
            LogFields::new().field("err", json!("just a string")),
            "string failure",
        );
    });
    assert_eq!(lines.len(), 3);

    let first = parse_line(&lines[0]);
    let err = first["err"].as_object().expect("err object");
    assert_eq!(err["type"], "ApiError");
    assert_eq!(err["message"], "upstream failed");
    assert_eq!(err["code"], "upstream_failed");
    assert_eq!(err["status"], 502);
    assert_eq!(err["kind"], "upstream_error");
    assert!(!err.contains_key("upstreamBody"));
    assert!(!err.contains_key("details"));
    let output = lines.join("\n");
    assert!(!output.contains("secret-token"));
    assert!(!output.contains("prompt-secret"));
    assert!(!output.contains("cause-secret"));
    assert!(!output.contains("upstreamBody"));
    assert!(!output.contains("\"details\""));

    let second = parse_line(&lines[1]);
    assert_eq!(second["err"]["type"], "TypeError");
    assert_eq!(second["err"]["message"], "plain failure");
    assert_eq!(second["err"]["code"], "E_UPSTREAM");
    assert_eq!(second["err"]["status"], 503);
    assert_eq!(second["err"]["kind"], "upstream_error");
    assert!(second["err"]["stack"].as_str().unwrap().contains("at test"));
    assert!(second["err"].get("cause").is_none());

    let third = parse_line(&lines[2]);
    assert_eq!(third["err"]["message"], "just a string");
}

#[test]
fn json_logger_emits_unique_reserved_fields() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "info")], cwd);
    let lines = capture(&config, |log| {
        log.info(
            LogFields::new()
                .string("service", "caller-supplied")
                .string("instance", "caller-supplied")
                .string("time", "caller-supplied")
                .string("msg", "caller-supplied")
                .string("custom", "kept"),
            "opencode-api listening",
        );
    });
    let line = &lines[0];
    for key in ["service", "instance", "time", "msg"] {
        assert_eq!(
            line.matches(&format!("\"{key}\":")).count(),
            1,
            "duplicate {key} in {line}"
        );
    }
    let record = parse_line(line);
    assert_eq!(record["service"], "opencode-api");
    assert_eq!(record["msg"], "opencode-api listening");
    assert_eq!(record["custom"], "kept");
}

#[test]
fn error_serializer_uses_opt_in_backtrace_capture() {
    let error = ApiError::new(
        502,
        ErrorKind::UpstreamError,
        "upstream failed",
        Default::default(),
    );
    let safe = error_log_value(&error);
    let expected = {
        let backtrace = std::backtrace::Backtrace::capture();
        if backtrace.status() == std::backtrace::BacktraceStatus::Captured {
            backtrace.to_string()
        } else {
            String::new()
        }
    };
    assert_eq!(safe["stack"].as_str().unwrap_or_default(), expected);
}

#[test]
fn request_serializer_drops_query_strings_and_headers() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "info")], cwd);
    let request = RequestLog::new("GET", "/v1/models?api_key=SUPER-SECRET")
        .host("localhost:20123")
        .remote_address("127.0.0.1")
        .remote_port(12345)
        .version("1");
    let lines = capture(&config, |log| {
        log.info(LogFields::new().req(request), "incoming request");
        log.info(
            LogFields::new().field(
                "req",
                json!({
                    "method": "GET",
                    "url": "/v1/models?api_key=SUPER-SECRET",
                    "host": "localhost:20123",
                    "ip": "127.0.0.1",
                    "headers": {"accept-version": "1", "authorization": "Bearer secret"},
                    "socket": {"remotePort": 54321}
                }),
            ),
            "raw request",
        );
    });
    let output = lines.join("\n");
    assert!(output.contains("incoming request"));
    assert!(output.contains("/v1/models"));
    assert!(!output.contains("SUPER-SECRET"));
    assert!(!output.contains("Bearer"));
    assert!(!output.contains("secret"));

    let first = parse_line(&lines[0]);
    assert_eq!(first["msg"], "incoming request");
    assert_eq!(first["req"]["method"], "GET");
    assert_eq!(first["req"]["url"], "/v1/models");
    assert_eq!(first["req"]["version"], "1");
    assert_eq!(first["req"]["host"], "localhost:20123");
    assert_eq!(first["req"]["remoteAddress"], "127.0.0.1");
    assert_eq!(first["req"]["remotePort"], 12345);
    assert!(first["req"].get("headers").is_none());

    let second = parse_line(&lines[1]);
    assert_eq!(second["req"]["url"], "/v1/models");
    assert_eq!(second["req"]["remoteAddress"], "127.0.0.1");
    assert_eq!(second["req"]["remotePort"], 54321);
    assert!(second["req"].get("headers").is_none());
}

#[test]
fn pretty_logging_is_human_readable_and_still_redacts() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(
        &[
            ("OPENCODE_LOG_LEVEL", "info"),
            ("OPENCODE_LOG_PRETTY", "true"),
            ("OPENCODE_INSTANCE_ID", "opencode-api-123"),
        ],
        cwd,
    );
    let lines = capture(&config, |log| {
        log.info(
            LogFields::new()
                .field("upstreamPassword", json!("secret-value"))
                .field("count", json!(3)),
            "pretty message",
        );
    });
    assert_eq!(lines.len(), 1);
    let line = &lines[0];
    assert!(line.contains("INFO"));
    assert!(line.contains("pretty message"));
    assert!(line.contains("count"));
    assert!(line.contains("3"));
    assert!(line.contains("opencode-api-123"));
    assert!(!line.contains("secret-value"));
    assert!(!line.trim_start().starts_with('{'));

    let config = logger_config(
        &[
            ("OPENCODE_LOG_LEVEL", "info"),
            ("OPENCODE_LOG_PRETTY", "false"),
        ],
        cwd,
    );
    let lines = capture(&config, |log| log.info_msg("json fallback"));
    assert!(lines[0].trim_start().starts_with('{'));
    assert_eq!(parse_line(&lines[0])["msg"], "json fallback");
}

#[test]
fn init_logging_returns_a_usable_logger() {
    let dir = tempdir();
    let cwd = dir.path();
    let config = logger_config(&[("OPENCODE_LOG_LEVEL", "silent")], cwd);
    let logger = init_logging(&config);
    assert_eq!(logger.level(), LogLevel::Silent);
    assert!(!logger.enabled(LogLevel::Fatal));
}

// -------------------------------------------------------------------- metrics

const PREFIX: &str = "opencode_api_";

#[test]
fn content_type_is_the_prometheus_text_exposition_type() {
    assert_eq!(
        Metrics::content_type(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
}

#[test]
fn default_collectors_follow_metrics_enabled_and_match_prom_client_metadata() {
    let disabled = create_metrics(false);
    assert!(!disabled.enabled());
    let disabled_text = disabled.render();
    assert!(!disabled_text.contains(&format!("{PREFIX}process_")));
    assert!(!disabled_text.contains(&format!("{PREFIX}nodejs_")));

    let enabled = create_metrics(true);
    assert!(enabled.enabled());
    let text = enabled.render();
    let app_start = text
        .find(&format!("# HELP {PREFIX}http_requests_total"))
        .expect("application metrics");
    let default_part = &text[..app_start];

    let mut expected: Vec<(&str, &str, &str)> = vec![
        (
            "process_cpu_user_seconds_total",
            "counter",
            "Total user CPU time spent in seconds.",
        ),
        (
            "process_cpu_system_seconds_total",
            "counter",
            "Total system CPU time spent in seconds.",
        ),
        (
            "process_cpu_seconds_total",
            "counter",
            "Total user and system CPU time spent in seconds.",
        ),
        (
            "process_start_time_seconds",
            "gauge",
            "Start time of the process since unix epoch in seconds.",
        ),
        (
            "process_resident_memory_bytes",
            "gauge",
            "Resident memory size in bytes.",
        ),
    ];
    if cfg!(target_os = "linux") {
        expected.extend([
            (
                "process_virtual_memory_bytes",
                "gauge",
                "Virtual memory size in bytes.",
            ),
            ("process_heap_bytes", "gauge", "Process heap size in bytes."),
            (
                "process_open_fds",
                "gauge",
                "Number of open file descriptors.",
            ),
            (
                "process_max_fds",
                "gauge",
                "Maximum number of open file descriptors.",
            ),
        ]);
    }
    expected.extend([
        (
            "nodejs_eventloop_lag_seconds",
            "gauge",
            "Lag of event loop in seconds.",
        ),
        (
            "nodejs_eventloop_lag_min_seconds",
            "gauge",
            "The minimum recorded event loop delay.",
        ),
        (
            "nodejs_eventloop_lag_max_seconds",
            "gauge",
            "The maximum recorded event loop delay.",
        ),
        (
            "nodejs_eventloop_lag_mean_seconds",
            "gauge",
            "The mean of the recorded event loop delays.",
        ),
        (
            "nodejs_eventloop_lag_stddev_seconds",
            "gauge",
            "The standard deviation of the recorded event loop delays.",
        ),
        (
            "nodejs_eventloop_lag_p50_seconds",
            "gauge",
            "The 50th percentile of the recorded event loop delays.",
        ),
        (
            "nodejs_eventloop_lag_p90_seconds",
            "gauge",
            "The 90th percentile of the recorded event loop delays.",
        ),
        (
            "nodejs_eventloop_lag_p99_seconds",
            "gauge",
            "The 99th percentile of the recorded event loop delays.",
        ),
        (
            "nodejs_active_resources",
            "gauge",
            "Number of active resources that are currently keeping the event loop alive, grouped by async resource type.",
        ),
        (
            "nodejs_active_resources_total",
            "gauge",
            "Total number of active resources.",
        ),
        (
            "nodejs_active_handles",
            "gauge",
            "Number of active libuv handles grouped by handle type. Every handle type is C++ class name.",
        ),
        (
            "nodejs_active_handles_total",
            "gauge",
            "Total number of active handles.",
        ),
        (
            "nodejs_active_requests",
            "gauge",
            "Number of active libuv requests grouped by request type. Every request type is C++ class name.",
        ),
        (
            "nodejs_active_requests_total",
            "gauge",
            "Total number of active requests.",
        ),
        (
            "nodejs_heap_size_total_bytes",
            "gauge",
            "Process heap size from Node.js in bytes.",
        ),
        (
            "nodejs_heap_size_used_bytes",
            "gauge",
            "Process heap size used from Node.js in bytes.",
        ),
        (
            "nodejs_external_memory_bytes",
            "gauge",
            "Node.js external memory size in bytes.",
        ),
        (
            "nodejs_heap_space_size_total_bytes",
            "gauge",
            "Process heap space size total from Node.js in bytes.",
        ),
        (
            "nodejs_heap_space_size_used_bytes",
            "gauge",
            "Process heap space size used from Node.js in bytes.",
        ),
        (
            "nodejs_heap_space_size_available_bytes",
            "gauge",
            "Process heap space size available from Node.js in bytes.",
        ),
        ("nodejs_version_info", "gauge", "Node.js version info."),
        (
            "nodejs_gc_duration_seconds",
            "histogram",
            "Garbage collection duration by kind, one of major, minor, incremental or weakcb.",
        ),
    ]);
    let mut expected_headers = Vec::new();
    for (name, kind, help) in &expected {
        expected_headers.push(format!("# HELP {PREFIX}{name} {help}"));
        expected_headers.push(format!("# TYPE {PREFIX}{name} {kind}"));
    }
    let actual_headers: Vec<&str> = default_part
        .lines()
        .filter(|line| line.starts_with("# HELP ") || line.starts_with("# TYPE "))
        .collect();
    assert_eq!(actual_headers, expected_headers);
    assert!(default_part.ends_with('\n'));

    // Dynamic process samples are present and parseable.
    let sample_value = |name: &str| -> f64 {
        let line = default_part
            .lines()
            .find(|line| line.starts_with(&format!("{PREFIX}{name} ")))
            .unwrap_or_else(|| panic!("missing sample for {name}"));
        line.rsplit(' ')
            .next()
            .expect("value")
            .parse::<f64>()
            .expect("numeric sample")
    };
    assert!(sample_value("process_start_time_seconds") > 0.0);
    assert!(sample_value("process_cpu_user_seconds_total") >= 0.0);
    assert!(sample_value("process_cpu_system_seconds_total") >= 0.0);
    assert!(sample_value("process_cpu_seconds_total") >= 0.0);
    assert!(sample_value("process_resident_memory_bytes") >= 0.0);

    // Event-loop gauges expose prom-client's initial values, including the
    // lowercase `Nan` spelling.
    assert!(default_part.contains(&format!("{PREFIX}nodejs_eventloop_lag_seconds 0")));
    assert!(default_part.contains(&format!(
        "{PREFIX}nodejs_eventloop_lag_min_seconds 9223372036.854776"
    )));
    assert!(default_part.contains(&format!("{PREFIX}nodejs_eventloop_lag_mean_seconds Nan")));
    assert!(default_part.contains(&format!("{PREFIX}nodejs_eventloop_lag_stddev_seconds Nan")));
    assert!(default_part.contains(&format!("{PREFIX}nodejs_eventloop_lag_p99_seconds 0")));

    // Empty libuv/V8 breakdowns still preserve their families and labels.
    assert!(default_part.contains(&format!("{PREFIX}nodejs_active_resources_total 0")));
    assert!(default_part.contains(&format!("{PREFIX}nodejs_active_handles_total 0")));
    assert!(default_part.contains(&format!("{PREFIX}nodejs_active_requests_total 0")));
    for metric in ["total", "used", "available"] {
        let name = format!("{PREFIX}nodejs_heap_space_size_{metric}_bytes");
        let samples: Vec<&str> = default_part
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
            .collect();
        assert_eq!(samples.len(), 13, "{metric}");
        assert_eq!(samples[0], format!("{name}{{space=\"read_only\"}} 0"));
        assert_eq!(
            samples[12],
            format!("{name}{{space=\"trusted_large_object\"}} 0")
        );
    }
    assert!(default_part.contains(&format!(
        "{PREFIX}nodejs_version_info{{version=\"v1.0.0\",major=\"1\",minor=\"0\",patch=\"0\"}} 1"
    )));
    // No V8 GC exists, so the histogram is registered with its buckets but no
    // observations (the same shape prom-client renders before its first GC).
    assert_eq!(
        DEFAULT_GC_DURATION_BUCKETS,
        [0.001, 0.01, 0.1, 1.0, 2.0, 5.0]
    );
    assert!(!default_part.contains(&format!("{PREFIX}nodejs_gc_duration_seconds_bucket")));

    // Application families follow the default collectors.
    assert!(text[app_start..].contains(&format!("# HELP {PREFIX}http_requests_total")));
    assert!(text[app_start..].contains(&format!("# TYPE {PREFIX}http_requests_total counter")));
}

#[test]
fn unmapped_error_code_debug_event_is_preserved_for_completion_logging() {
    let dir = tempdir();
    let cwd = dir.path();
    let debug_config = logger_config(&[("OPENCODE_LOG_LEVEL", "debug")], cwd);
    let lines = capture(&debug_config, |log| {
        assert_eq!(
            metric_error_code_with_logger("timeout_error", log),
            "timeout_error"
        );
        assert_eq!(metric_error_code_with_logger("", log), "");
        assert_eq!(metric_error_code_with_logger("http_404", log), "http_404");
        assert_eq!(metric_error_code_with_logger("made.up", log), "other");
    });
    assert_eq!(lines.len(), 1);
    let record = parse_line(&lines[0]);
    assert_eq!(record["level"], 20);
    assert_eq!(
        record["msg"],
        "unmapped upstream error code reported as other"
    );
    assert_eq!(record["code"], "made.up");

    let unmapped = classify_metric_error_code("made.up");
    assert!(unmapped.unmapped);
    assert_eq!(unmapped.label, "other");
    let mapped = classify_metric_error_code("provider.free-limit");
    assert!(!mapped.unmapped);
    assert_eq!(mapped.label, "provider.free-limit");
    let empty = classify_metric_error_code("");
    assert!(!empty.unmapped);
    assert_eq!(empty.label, "");

    // The event is a debug event, so it is dropped at the default level.
    let info_config = logger_config(&[("OPENCODE_LOG_LEVEL", "info")], cwd);
    let lines = capture(&info_config, |log| {
        assert_eq!(metric_error_code_with_logger("made.up", log), "other");
    });
    assert!(lines.is_empty());
}

#[test]
fn empty_metrics_expose_every_series_with_exact_names_types_and_help() {
    let metrics = create_metrics(false);
    let text = metrics.render();
    let header_lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("# HELP ") || line.starts_with("# TYPE "))
        .collect();
    let expected = [
        ("http_requests_total", "counter", "Total HTTP requests handled by the gateway."),
        ("http_request_duration_seconds", "histogram", "HTTP request latency in seconds."),
        ("upstream_requests_total", "counter", "Requests issued to the OpenCode upstream API."),
        ("upstream_request_duration_seconds", "histogram", "Latency of OpenCode upstream API calls."),
        ("tokens_total", "counter", "Model tokens reported by the upstream provider."),
        ("cost_total", "counter", "Model spend reported by the upstream provider, summed by model."),
        ("completions_total", "counter", "Completed chat/completion requests per public surface."),
        ("active_streams", "gauge", "Number of in-flight streaming responses."),
        ("active_completions", "gauge", "In-flight completion turns by surface and stream mode."),
        ("time_to_first_token_seconds", "histogram", "Seconds from completion admission to the first visible content event."),
        ("upstream_restarts_total", "counter", "Upstream server (re)starts by reason: initial, stale, invalidated or restart."),
        ("session_cache_entries", "gauge", "Entries currently held in the sticky session cache."),
        ("event_stream_connected", "gauge", "1 while the upstream event stream is connected, 0 otherwise."),
        ("event_stream_reconnects_total", "counter", "Upstream event-stream reconnects by trigger: idle, ended or rejected."),
        ("event_frames_dropped_total", "counter", "Upstream event frames the hub could not deliver, by reason: no_session, no_subscriber, malformed or stale."),
        ("rate_limit_rejections_total", "counter", "Requests rejected by the in-process rate limiter, by bucket scope."),
        ("attachment_omissions_total", "counter", "Attachments omitted by the request media budget, by reason: count or bytes."),
        ("session_cache_lookups_total", "counter", "Sticky-session acquire decisions, by the store's own reason."),
    ];
    let mut expected_headers = Vec::new();
    for (name, kind, help) in expected {
        expected_headers.push(format!("# HELP {PREFIX}{name} {help}"));
        expected_headers.push(format!("# TYPE {PREFIX}{name} {kind}"));
    }
    assert_eq!(header_lines, expected_headers);
    assert!(text.contains(&format!(
        "# HELP {PREFIX}http_requests_total Total HTTP requests handled by the gateway.\n# TYPE {PREFIX}http_requests_total counter\n\n# HELP"
    )));
    assert!(text.ends_with("counter\n"));
    // The unlabeled event-stream gauge is present at zero from construction.
    assert!(text.contains(&format!("{PREFIX}event_stream_connected 0\n")));
    assert_eq!(metrics.prefix(), PREFIX);
    assert!(!metrics.enabled());
}

#[test]
fn counters_gauges_and_histograms_match_prom_client_exposition() {
    let metrics = Metrics::new(true);
    metrics.http_requests.inc(
        &[("method", "GET"), ("route", "/health"), ("status", "200")],
        1.0,
    );
    metrics.http_duration.observe(
        &[("method", "GET"), ("route", "/health"), ("status", "200")],
        0.5,
    );
    metrics.tokens.inc(
        &[("model", "opencode/big-pickle"), ("direction", "input")],
        7.0,
    );
    metrics.tokens.inc(
        &[
            ("model", "opencode/big-pickle"),
            ("direction", "cache_read"),
        ],
        2.0,
    );
    metrics
        .cost
        .inc(&[("model", "opencode/deepseek-v4.1-flash-free")], 0.25);
    metrics.completions.inc(
        &[
            ("surface", "openai.chat"),
            ("model", "m"),
            ("stream", "false"),
            ("finish_reason", "stop"),
            ("error_code", ""),
        ],
        1.0,
    );
    metrics
        .active_streams
        .inc(&[("surface", "openai.chat")], 1.0);
    metrics
        .active_streams
        .inc_one(&[("surface", "openai.chat")]);
    metrics
        .active_streams
        .dec(&[("surface", "openai.chat")], 1.0);
    metrics
        .active_completions
        .inc(&[("surface", "openai.chat"), ("stream", "false")], 1.0);
    metrics.time_to_first_token.observe(
        &[
            ("surface", "openai.chat"),
            ("model", "m"),
            ("stream", "false"),
        ],
        0.25,
    );
    metrics.upstream_restarts.inc_one(&[("reason", "initial")]);
    metrics.session_cache.set(&[("state", "entries")], 3.0);
    metrics.event_stream.set(&[], 1.0);
    metrics
        .event_stream_reconnects
        .inc_one(&[("reason", "idle")]);
    metrics
        .event_frames_dropped
        .inc_one(&[("reason", "malformed")]);
    metrics.rate_limit_rejections.inc_one(&[("scope", "api")]);
    metrics.attachment_omissions.inc_one(&[("reason", "count")]);
    metrics
        .session_cache_lookups
        .inc_one(&[("result", "prefix-match")]);

    let text = metrics.render();
    let lines: Vec<String> = text.lines().map(str::to_string).collect();
    assert!(lines.contains(&format!(
        "{PREFIX}http_requests_total{{method=\"GET\",route=\"/health\",status=\"200\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}tokens_total{{model=\"opencode/big-pickle\",direction=\"input\"}} 7"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}tokens_total{{model=\"opencode/big-pickle\",direction=\"cache_read\"}} 2"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}cost_total{{model=\"opencode/deepseek-v4.1-flash-free\"}} 0.25"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}completions_total{{surface=\"openai.chat\",model=\"m\",stream=\"false\",finish_reason=\"stop\",error_code=\"\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}active_streams{{surface=\"openai.chat\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}active_completions{{surface=\"openai.chat\",stream=\"false\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}upstream_restarts_total{{reason=\"initial\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}session_cache_entries{{state=\"entries\"}} 3"
    )));
    assert!(lines.contains(&format!("{PREFIX}event_stream_connected 1")));
    assert!(lines.contains(&format!(
        "{PREFIX}event_stream_reconnects_total{{reason=\"idle\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}event_frames_dropped_total{{reason=\"malformed\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}rate_limit_rejections_total{{scope=\"api\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}attachment_omissions_total{{reason=\"count\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{PREFIX}session_cache_lookups_total{{result=\"prefix-match\"}} 1"
    )));

    // Histogram buckets are cumulative, le comes before declared labels, and
    // the explicit `+Inf` bucket plus `_sum`/`_count` are present.
    let http_duration_name = format!("{PREFIX}http_request_duration_seconds");
    assert!(lines.contains(&format!(
        "{http_duration_name}_bucket{{le=\"0.01\",method=\"GET\",route=\"/health\",status=\"200\"}} 0"
    )));
    assert!(lines.contains(&format!(
        "{http_duration_name}_bucket{{le=\"0.5\",method=\"GET\",route=\"/health\",status=\"200\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{http_duration_name}_bucket{{le=\"600\",method=\"GET\",route=\"/health\",status=\"200\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{http_duration_name}_bucket{{le=\"+Inf\",method=\"GET\",route=\"/health\",status=\"200\"}} 1"
    )));
    assert!(lines.contains(&format!(
        "{http_duration_name}_sum{{method=\"GET\",route=\"/health\",status=\"200\"}} 0.5"
    )));
    assert!(lines.contains(&format!(
        "{http_duration_name}_count{{method=\"GET\",route=\"/health\",status=\"200\"}} 1"
    )));
    // Exact bucket boundaries for every histogram.
    let bucket_bounds = |name: &str| -> Vec<String> {
        let prefix = format!("{PREFIX}{name}_bucket{{le=\"");
        let mut bounds = Vec::new();
        for line in &lines {
            if let Some(rest) = line.strip_prefix(&prefix) {
                let (bound, _) = rest.split_once('"').expect("closing le quote");
                if !bounds.contains(&bound.to_string()) {
                    bounds.push(bound.to_string());
                }
            }
        }
        bounds
    };
    assert_eq!(
        bucket_bounds("http_request_duration_seconds"),
        vec![
            "0.01", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "60", "120", "300",
            "600", "+Inf"
        ]
    );
    // Upstream duration and TTFT have no observations yet, so their families
    // still expose HELP/TYPE only.
    assert!(lines.contains(&format!(
        "# TYPE {PREFIX}upstream_request_duration_seconds histogram"
    )));
    assert!(lines.contains(&format!(
        "# TYPE {PREFIX}time_to_first_token_seconds histogram"
    )));

    assert_eq!(
        metrics
            .http_requests
            .get(&[("method", "GET"), ("route", "/health"), ("status", "200")]),
        1.0
    );
    assert_eq!(
        metrics.active_streams.get(&[("surface", "openai.chat")]),
        1.0
    );
    assert_eq!(metrics.event_stream.get(&[]), 1.0);
    assert_eq!(
        metrics
            .session_cache_lookups
            .get(&[("result", "prefix-match")]),
        1.0
    );
}

#[test]
fn all_histogram_bucket_boundaries_match_the_registry() {
    let metrics = create_metrics(false);
    let labels =
        |surface: &'static str| -> Vec<(&'static str, &'static str)> { vec![("surface", surface)] };
    let _ = labels;
    metrics
        .http_duration
        .observe(&[("method", "GET"), ("route", "/"), ("status", "200")], 0.0);
    metrics
        .upstream_duration
        .observe(&[("operation", "models")], 0.0);
    metrics.time_to_first_token.observe(
        &[
            ("surface", "openai.chat"),
            ("model", "m"),
            ("stream", "true"),
        ],
        0.0,
    );
    let text = metrics.render();
    let bounds = |name: &str| -> Vec<String> {
        let prefix = format!("{PREFIX}{name}_bucket{{le=\"");
        let mut values = Vec::new();
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix(&prefix) {
                let (bound, _) = rest.split_once('"').unwrap();
                if !values.contains(&bound.to_string()) {
                    values.push(bound.to_string());
                }
            }
        }
        values
    };
    assert_eq!(
        bounds("upstream_request_duration_seconds"),
        vec![
            "0.01", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "60", "120", "300",
            "+Inf"
        ]
    );
    assert_eq!(
        bounds("time_to_first_token_seconds"),
        vec!["0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "60", "120", "300", "+Inf"]
    );
}

#[test]
fn completion_error_codes_are_filtered_through_the_closed_allow_list() {
    assert_eq!(OTHER_ERROR_CODE, "other");
    for code in COMPLETION_ERROR_CODES {
        assert_eq!(metric_error_code(code), *code, "{code}");
    }
    assert_eq!(metric_error_code("http_404"), "http_404");
    assert_eq!(metric_error_code("http_529"), "http_529");
    assert_eq!(metric_error_code(""), "");
    for raw in [
        "made.up-1",
        "made.up-2",
        "made.up-3",
        "HTTP_404",
        "http_40",
        "http_40x",
        "http_4040",
        "provider.unknown",
        "Rate_Limit_Exceeded",
    ] {
        assert_eq!(metric_error_code(raw), "other", "{raw}");
    }

    let metrics = create_metrics(false);
    for raw in ["made.up-1", "made.up-2", "made.up-3"] {
        metrics.completions.inc(
            &[
                ("surface", "openai.chat"),
                ("model", "m"),
                ("stream", "false"),
                ("finish_reason", "error"),
                ("error_code", raw),
            ],
            1.0,
        );
    }
    let text = metrics.render();
    let failure_lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with(&format!("{PREFIX}completions_total{{")))
        .collect();
    assert_eq!(failure_lines.len(), 1, "{failure_lines:?}");
    assert!(failure_lines[0].contains("error_code=\"other\""));
    assert!(failure_lines[0].ends_with(" 3"));
    assert!(!text.contains("made.up"));
}

#[test]
fn unbounded_or_unknown_labels_are_rejected_instead_of_creating_series() {
    let metrics = create_metrics(false);
    assert!(metrics
        .completions
        .try_inc(
            &[
                ("surface", "openai.chat"),
                ("model", "m"),
                ("stream", "false"),
                ("finish_reason", "stop"),
                ("error_code", ""),
                ("unbounded", "value"),
            ],
            1.0
        )
        .is_err());
    assert!(metrics
        .http_requests
        .try_inc(&[("method", "GET")], -1.0)
        .is_err());
    assert!(metrics
        .active_streams
        .try_inc(&[("not-a-label", "x")], 1.0)
        .is_err());
    assert!(metrics
        .time_to_first_token
        .try_observe(&[("surface", "openai.chat"), ("extra", "x")], 0.1)
        .is_err());

    let text = metrics.render();
    assert!(!text.contains("unbounded"));
    assert!(!text.contains("not-a-label"));
    assert!(!text.contains(&format!("{PREFIX}http_requests_total{{")));
    assert!(!text.contains(&format!("{PREFIX}completions_total{{")));
    assert!(!text.contains(&format!("{PREFIX}time_to_first_token_seconds_bucket{{")));

    // The unchecked helpers drop invalid calls without panicking.
    metrics.http_requests.inc(&[("method", "GET")], -1.0);
    metrics
        .completions
        .inc_one(&[("surface", "openai.chat"), ("bogus", "x")]);
    assert!(!metrics.render().contains("bogus"));
}

#[test]
fn label_values_are_escaped_like_prom_client() {
    let metrics = create_metrics(false);
    metrics
        .tokens
        .inc(&[("model", "a\"b\\c\nd"), ("direction", "input")], 0.25);
    let text = metrics.render();
    let line = text
        .lines()
        .find(|line| line.starts_with(&format!("{PREFIX}tokens_total{{")))
        .expect("tokens line");
    assert_eq!(
        line,
        format!("{PREFIX}tokens_total{{model=\"a\\\"b\\\\c\\nd\",direction=\"input\"}} 0.25")
    );
}

#[test]
fn metric_numbers_use_javascript_exponent_spellings_at_the_boundaries() {
    let metrics = create_metrics(false);
    metrics.cost.inc(&[("model", "tiny")], 1e-7);
    metrics.cost.inc(&[("model", "sub-micro")], 9e-7);
    metrics.cost.inc(&[("model", "micro")], 1e-6);
    metrics.cost.inc(&[("model", "huge")], 1e21);
    let text = metrics.render();
    assert!(text.contains("opencode_api_cost_total{model=\"tiny\"} 1e-7"));
    assert!(text.contains("opencode_api_cost_total{model=\"sub-micro\"} 9e-7"));
    assert!(text.contains("opencode_api_cost_total{model=\"micro\"} 0.000001"));
    assert!(text.contains("opencode_api_cost_total{model=\"huge\"} 1e+21"));
}

#[test]
fn missing_labels_are_allowed_like_prom_client_and_canonical_order_is_restored() {
    let metrics = create_metrics(false);
    metrics.http_requests.inc(&[("method", "GET")], 1.0);
    metrics.http_requests.inc(
        &[("status", "200"), ("route", "/"), ("method", "POST")],
        1.0,
    );
    let text = metrics.render();
    assert!(text.contains(&format!("{PREFIX}http_requests_total{{method=\"GET\"}} 1")));
    assert!(text.contains(&format!(
        "{PREFIX}http_requests_total{{method=\"POST\",route=\"/\",status=\"200\"}} 1"
    )));
}

// --------------------------------------------------------------- version/util

#[test]
fn version_constants_and_utility_predicates_match_the_typescript_module() {
    assert_eq!(VERSION, "1.0.0");
    assert_eq!(SERVICE_NAME, "opencode-api");
    assert_eq!(opencode_api::VERSION, VERSION);

    assert!(is_record(&json!({"a": 1})));
    assert!(!is_record(&json!([1, 2])));
    assert!(!is_record(&json!(null)));
    assert!(!is_record(&json!("x")));
    assert_eq!(number_or_zero(&json!(1.5)), 1.5);
    assert_eq!(number_or_zero(&json!("1.5")), 0.0);
    assert_eq!(number_or_zero(&json!(null)), 0.0);
}
