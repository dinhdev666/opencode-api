//! Auth, path classification, rate limits, CORS/request ids, drain and
//! idempotency controls. Ported from the Node oracle tests plus the persisted
//! v1 idempotency fixture.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use opencode_api::auth::{
    canonical_path, classify_path, constant_time_eq, credential_digest, extract_api_key,
    is_admin_authorized, is_anthropic_framework_target, is_anthropic_surface, is_anthropic_target,
    is_authorized, is_metrics_token, is_model_executing_path, is_public_path, percent_decoded_path,
    request_key_fingerprint, require_api_key, resolve_client_ip, AuthOutcome,
};
use opencode_api::config::{
    auth_required, credential_fingerprint, load_config_from, Config, KeyPolicy, TrustProxy,
};
use opencode_api::errors::{ApiError, ErrorKind};
use opencode_api::http::disconnect::ConnectionLifecycle;
use opencode_api::http::drain::{DrainController, DrainState};
use opencode_api::http::idempotency::{
    IdempotencyCapture, IdempotencyDecision, IdempotencyHeaders, IdempotencyReplay,
    IdempotencyStore, IdempotencyStoreOptions,
};
use opencode_api::http::rate_limit::{
    charge_failed_auth, create_rate_limiters, create_rate_limiters_with_clock, derived_burst,
    key_policy_allows_model, require_rate_limit, was_auth_rate_limited, KeyPolicyTracker,
    RateLimitScope, TokenBucketLimiter, TokenBucketLimiterOptions,
};
use opencode_api::http::{
    append_vary, apply_cors_headers, generate_request_id, is_cors_preflight, is_valid_request_id,
    resolve_request_id, CORS_ALLOWED_METHODS, CORS_ALLOWED_REQUEST_HEADERS, CORS_EXPOSE_HEADERS,
    CORS_MAX_AGE,
};
use opencode_api::logger::Logger;
use opencode_api::types::Usage;
use opencode_api::usage::{
    LedgerOutcome, UsageClock, UsageLedger, UsageLedgerEntry, UsageLedgerOptions,
};
use opencode_api::util::OrderedMap;
use opencode_api::CancelToken;
use serde_json::{json, Value};
use tempfile::tempdir;

// ----------------------------------------------------------------- helpers ---

fn base_config() -> Config {
    let mut env = HashMap::new();
    env.insert("OPENCODE_API_KEYS".to_string(), "test-key".to_string());
    env.insert("OPENCODE_METRICS_ENABLED".to_string(), "false".to_string());
    load_config_from(&env, Path::new("/tmp"), false, |_| {}).expect("load test config")
}

fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(value).expect("header value"),
        );
    }
    map
}

fn bearer(key: &str) -> HeaderMap {
    headers(&[("authorization", &format!("Bearer {key}"))])
}

fn api_keys(config: &mut Config, keys: &[&str]) {
    config.api_keys = keys.iter().map(|key| key.to_string()).collect();
    config.using_default_api_key = false;
}

fn policies(config: &mut Config, entries: &[(&str, KeyPolicy)]) {
    let mut map = BTreeMap::new();
    for (fingerprint, policy) in entries {
        map.insert((*fingerprint).to_string(), policy.clone());
    }
    config.key_policies = Some(map);
}

fn fixed_clock(start: i64) -> (Arc<AtomicI64>, Arc<dyn Fn() -> i64 + Send + Sync>) {
    let now = Arc::new(AtomicI64::new(start));
    let clock_now = Arc::clone(&now);
    (now, Arc::new(move || clock_now.load(Ordering::SeqCst)))
}

fn assert_uuid_v4(value: &str) {
    let parsed = uuid::Uuid::parse_str(value).expect("generated id is a UUID");
    assert_eq!(parsed.get_version_num(), 4, "generated id is UUID v4");
}

async fn handle_capture(
    store: &IdempotencyStore,
    method: &str,
    route: &str,
    key: &str,
    body: &Value,
    fingerprint: &str,
) -> IdempotencyCapture {
    let request_headers = headers(&[("idempotency-key", key)]);
    match store
        .handle(method, Some(route), &request_headers, body, fingerprint)
        .await
        .expect("handle")
    {
        IdempotencyDecision::Capture(capture) => capture,
        other => panic!("expected capture, got {other:?}"),
    }
}

async fn handle_decision(
    store: &IdempotencyStore,
    method: &str,
    route: &str,
    key: &str,
    body: &Value,
    fingerprint: &str,
) -> IdempotencyDecision {
    let request_headers = headers(&[("idempotency-key", key)]);
    store
        .handle(method, Some(route), &request_headers, body, fingerprint)
        .await
        .expect("handle")
}

fn json_body() -> Value {
    json!({"model": "m", "messages": [{"role": "user", "content": "hello"}]})
}

async fn write_persisted_trio(
    path: std::path::PathBuf,
    now: Arc<dyn Fn() -> i64 + Send + Sync>,
    max_file: Option<usize>,
    body: &Value,
) -> String {
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(path.clone()),
        now: Some(now),
        max_file_bytes: max_file,
        ..Default::default()
    });
    for (key, payload) in [("one", b"a".as_slice()), ("two", b"bb"), ("three", b"ccc")] {
        let capture = handle_capture(
            &store,
            "POST",
            "/v1/chat/completions",
            key,
            body,
            "anonymous",
        )
        .await;
        assert!(capture.record_head(200, &headers(&[("content-type", "application/json")])));
        assert!(capture.record_chunk(payload));
        assert!(capture.finish());
    }
    assert!(store.flush_persistence());
    fs::read_to_string(&path).unwrap()
}

async fn replay_of(
    store: &IdempotencyStore,
    route: &'static str,
    key: &'static str,
    body: Value,
    fingerprint: String,
) -> IdempotencyReplay {
    let request_headers = headers(&[("idempotency-key", key)]);
    match store
        .handle("POST", Some(route), &request_headers, &body, &fingerprint)
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected fixture replay, got {other:?}"),
    }
}

fn finish_json(capture: &IdempotencyCapture, status: u16, body: &[u8]) {
    assert!(capture.record_head_ordered(
        status,
        &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
    ));
    assert!(capture.record_chunk(body));
    assert!(capture.finish());
}

// ---------------------------------------------------------- path and auth ---

#[test]
fn path_classification_covers_public_admin_metrics_and_surfaces() {
    assert_eq!(canonical_path("//health/?probe=1"), "/health");
    assert_eq!(canonical_path("/"), "/");
    assert_eq!(canonical_path("///"), "/");
    assert_eq!(canonical_path("/v1/models?refresh=1"), "/v1/models");
    assert_eq!(canonical_path("/admin//config/"), "/admin/config");

    for path in ["/", "/health", "/ready", "/healthz"] {
        assert!(is_public_path(path), "{path} is public");
        let class = classify_path(Some(path), path);
        assert!(class.public && !class.admin && !class.metrics);
    }
    assert!(!is_public_path("/health/extra"));
    assert!(!is_public_path("/v1/models"));

    let admin = classify_path(Some("/admin/config"), "/admin/config");
    assert!(admin.admin && !admin.public && !admin.metrics);
    assert!(classify_path(Some("/admin/sessions/{key}"), "/admin/sessions/x").admin);
    assert!(classify_path(Some("/admin"), "/admin").admin);
    assert!(!classify_path(Some("/administrator"), "/administrator").admin);

    let metrics = classify_path(Some("/metrics"), "/metrics");
    assert!(metrics.metrics && !metrics.admin && !metrics.public);

    let anthropic = classify_path(Some("/v1/messages"), "/v1/messages");
    assert!(anthropic.anthropic && anthropic.anthropic_envelope && anthropic.model_executing);
    let count = classify_path(
        Some("/v1/messages/count_tokens"),
        "/v1/messages/count_tokens",
    );
    assert!(count.anthropic && count.anthropic_envelope && !count.model_executing);
    for path in [
        "/v1/chat/completions",
        "/v1/responses",
        "/v1/completions",
        "/v1/messages",
    ] {
        assert!(is_model_executing_path(path), "{path} executes models");
    }
    assert!(!is_model_executing_path("/v1/messages/count_tokens"));
    assert!(!is_model_executing_path("/v1/responses/input_tokens"));
    assert!(!is_model_executing_path("/v1/models"));
}

#[test]
fn classification_prefers_the_matched_or_percent_decoded_route_over_the_raw_url() {
    // Fastify matches on the decoded path; the raw URL still has the bytes.
    let encoded = classify_path(Some("/admin/config"), "/%61dmin/config");
    assert!(encoded.admin);
    assert_eq!(encoded.path, "/admin/config");
    assert!(!classify_path(None, "/%61dmin/config")
        .path
        .eq("/%61dmin/config"));
    assert!(classify_path(None, "/%61dmin/config").admin);
    assert!(classify_path(None, "/%61%64%6d%69%6e/config").admin);
    assert!(classify_path(None, "/admin/%63onfig").admin);
    assert_eq!(
        percent_decoded_path("/v1/%6dessages?stream=1"),
        Some("/v1/messages".to_string())
    );

    // The Anthropic surface is exact; an unmatched prefix-shaped target keeps
    // the Anthropic error envelope only through the malformed-target helper.
    assert!(is_anthropic_surface("/v1/messages"));
    assert!(is_anthropic_surface("/v1/messages/count_tokens"));
    assert!(!is_anthropic_surface("/v1/messagesfoo"));
    assert!(!is_anthropic_surface("/v1/messages/extra"));
    assert!(is_anthropic_target("/v1/messages/%FF"));
    assert!(is_anthropic_target("/v1/messages/count_tokens/%FF"));
    assert!(!is_anthropic_target("/v1/messagesfoo"));
    assert!(!is_anthropic_target("/v1/messagesfoo/%FF"));
    assert_eq!(percent_decoded_path("/%FF"), None);
    assert_eq!(percent_decoded_path("/%6"), None);
    assert_eq!(percent_decoded_path("/%GG"), None);

    // An encoded question mark is reserved for decodeURI: it stays encoded and
    // is literal path data, never a query delimiter or a public-path match.
    assert_eq!(
        percent_decoded_path("/%68ealth%3Fprobe"),
        Some("/health%3Fprobe".to_string())
    );
    assert_eq!(
        percent_decoded_path("/%68ealth%3Fprobe?real=query"),
        Some("/health%3Fprobe".to_string())
    );
    let encoded_question = classify_path(None, "/%68ealth%3Fprobe");
    assert_eq!(encoded_question.path, "/health%3Fprobe");
    assert!(
        !encoded_question.public,
        "encoded ? must not turn the path into public /health"
    );
    assert!(!encoded_question.admin && !encoded_question.metrics);
    assert!(!classify_path(None, "/%68ealth%3Fprobe?real=query").public);

    // Reserved escapes stay encoded during matching/classification: an encoded
    // slash is not a path separator (find-my-way uses decodeURI, not a full
    // percent decode). It is decoded only inside an extracted route parameter.
    assert_eq!(
        percent_decoded_path("/admin%2Fconfig"),
        Some("/admin%2Fconfig".to_string())
    );
    let encoded_slash = classify_path(None, "/admin%2Fconfig");
    assert_eq!(encoded_slash.path, "/admin%2Fconfig");
    assert!(!encoded_slash.admin);
    assert!(!encoded_slash.public);
    assert_eq!(
        percent_decoded_path("/admin/sessions/a%2Fb"),
        Some("/admin/sessions/a%2Fb".to_string())
    );
    assert_eq!(
        percent_decoded_path("/v1/models/opencode%2Fbig-pickle"),
        Some("/v1/models/opencode%2Fbig-pickle".to_string())
    );
    assert!(!classify_path(None, "/v1%2Fmessages").anthropic);
    let config = base_config();
    let limiters = create_rate_limiters(&config, None);
    let rejected = require_api_key(
        &config,
        &limiters,
        "GET",
        None,
        "/%68ealth%3Fprobe",
        &headers(&[]),
        "203.0.113.20",
    )
    .expect_err("encoded ? target requires authentication");
    assert_eq!(rejected.status, 401);
    // An original query string is still dropped before decoding.
    assert!(classify_path(None, "/%61dmin/config?next=/health").admin);

    // Normal errors use the exact Anthropic surface only. The broader raw-target
    // prefix rule is reserved for framework errors (malformed targets).
    let exact = classify_path(None, "/v1/messages");
    assert!(exact.anthropic && exact.anthropic_envelope);
    assert!(is_anthropic_framework_target(None, "/v1/messages"));
    let extra = classify_path(None, "/v1/messages/extra");
    assert_eq!(extra.path, "/v1/messages/extra");
    assert!(!extra.anthropic, "normal surface is exact");
    assert!(
        !extra.anthropic_envelope,
        "/v1/messages/extra uses the OpenAI envelope on ordinary errors/not-found"
    );
    assert!(
        is_anthropic_target("/v1/messages/extra"),
        "framework prefix rule still covers the raw segment"
    );
    assert!(
        is_anthropic_framework_target(None, "/v1/messages/extra"),
        "only framework errors use the broader prefix rule"
    );
    let bad = classify_path(None, "/v1/messages/%FF");
    assert_eq!(bad.path, "/v1/messages/%FF");
    assert!(!bad.anthropic, "an exact surface match is required");
    assert!(
        !bad.anthropic_envelope,
        "normal envelope flag stays exact for malformed targets"
    );
    assert!(is_anthropic_target("/v1/messages/%FF"));
    assert!(is_anthropic_framework_target(None, "/v1/messages/%FF"));
    let openai_extra = classify_path(None, "/v1/models/extra");
    assert!(
        !openai_extra.anthropic_envelope
            && !is_anthropic_framework_target(None, "/v1/models/extra")
    );
}

#[test]
fn api_key_extraction_accepts_only_documented_transports() {
    assert_eq!(
        extract_api_key(&bearer("test-key")),
        Some("test-key".to_string())
    );
    assert_eq!(
        extract_api_key(&headers(&[("authorization", "bearer test-key")])),
        Some("test-key".to_string())
    );
    assert_eq!(
        extract_api_key(&headers(&[("authorization", "Bearer   test-key  ")])),
        Some("test-key".to_string())
    );
    assert_eq!(
        extract_api_key(&headers(&[("x-api-key", "test-key")])),
        Some("test-key".to_string())
    );
    // Basic base64(<key>:) is the only accepted Basic form.
    let basic = |value: &str| {
        use base64::Engine as _;
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(value)
        )
    };
    assert_eq!(
        extract_api_key(&headers(&[("authorization", &basic("test-key:"))])),
        Some("test-key".to_string())
    );
    for value in ["test-key", ":test-key", "test-key:password", "user:pass"] {
        let map = headers(&[("authorization", &basic(value))]);
        assert_eq!(extract_api_key(&map), None, "base64({value})");
    }
    // An unusable Authorization does not shadow x-api-key; a usable Bearer does.
    let unusable_basic = basic("user:pass");
    assert_eq!(
        extract_api_key(&headers(&[
            ("authorization", &unusable_basic),
            ("x-api-key", "test-key"),
        ])),
        Some("test-key".to_string())
    );
    assert_eq!(
        extract_api_key(&headers(&[
            ("authorization", "Bearer garbage"),
            ("x-api-key", "test-key"),
        ])),
        Some("garbage".to_string())
    );
    assert_eq!(extract_api_key(&headers(&[])), None);
    assert_eq!(
        extract_api_key(&headers(&[
            ("authorization", "Basic "),
            ("x-api-key", "test-key")
        ])),
        Some("test-key".to_string())
    );
    // Query-string credentials are never inspected.
    let map = headers(&[]);
    assert_eq!(extract_api_key(&map), None);
}

#[test]
fn authorization_is_timing_safe_digest_comparison_and_admin_keys_replace_general_keys() {
    let mut config = base_config();
    api_keys(&mut config, &["alpha", "beta", "test-key"]);
    assert!(is_authorized(&config, Some("test-key")));
    assert!(is_authorized(&config, Some("alpha")));
    assert!(!is_authorized(&config, Some("gamma")));
    assert!(!is_authorized(&config, None));
    assert!(!is_authorized(&config, Some("")));
    assert_eq!(credential_digest("test-key").len(), 32);
    assert!(constant_time_eq(
        &credential_digest("same"),
        &credential_digest("same")
    ));
    assert!(!constant_time_eq(
        &credential_digest("same"),
        &credential_digest("diff")
    ));
    assert!(!constant_time_eq(b"short", b"longer"));

    // allowNoAuth deliberately disables both tiers.
    config.allow_no_auth = true;
    assert!(is_authorized(&config, None));
    assert!(is_admin_authorized(&config, None));
    config.allow_no_auth = false;

    // With admin keys configured only those keys pass /admin; a general key does not.
    config.admin_api_keys = vec!["operator".to_string(), "second".to_string()];
    assert!(is_admin_authorized(&config, Some("operator")));
    assert!(is_admin_authorized(&config, Some("second")));
    assert!(!is_admin_authorized(&config, Some("test-key")));
    assert!(!is_admin_authorized(&config, None));
    // Admin keys are not general keys.
    assert!(!is_authorized(&config, Some("operator")));
    // Without admin keys the general list applies to admin routes.
    config.admin_api_keys.clear();
    assert!(is_admin_authorized(&config, Some("test-key")));
    // No configured keys at all denies everyone unless allowNoAuth is set.
    config.api_keys.clear();
    assert!(!is_authorized(&config, Some("anything")));
    assert!(!is_admin_authorized(&config, Some("anything")));
    assert!(auth_required(&config));
    config.allow_no_auth = true;
    assert!(!auth_required(&config));

    // Metrics token comparison is timing-safe and only matches the token.
    config.metrics_token = Some("scrape-token".to_string());
    assert!(is_metrics_token(&config, Some("scrape-token")));
    assert!(!is_metrics_token(&config, Some("test-key")));
    assert!(!is_metrics_token(&config, None));
    config.metrics_token = None;
    assert!(!is_metrics_token(&config, Some("scrape-token")));
}

#[test]
fn require_api_key_enforces_public_admin_metrics_allow_no_auth_and_fingerprints() {
    let mut config = base_config();
    api_keys(&mut config, &["general", "second"]);
    config.admin_api_keys = vec!["operator".to_string()];
    config.allow_no_auth = false;
    let limiters = create_rate_limiters(&config, None);

    // Public paths need no credential and are anonymous.
    let public = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/health"),
        "/health",
        &headers(&[]),
        "203.0.113.1",
    )
    .expect("public");
    assert_eq!(public.fingerprint, "anonymous");

    // General routes accept only general keys.
    let ok = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &bearer("general"),
        "203.0.113.1",
    )
    .expect("general key");
    assert_eq!(ok.fingerprint, credential_fingerprint("general"));
    assert_eq!(request_key_fingerprint(Some(&ok)), ok.fingerprint);
    assert_eq!(request_key_fingerprint(None), "anonymous");
    let admin_on_general = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &bearer("operator"),
        "203.0.113.2",
    )
    .expect_err("admin key is not a general key");
    assert_eq!(admin_on_general.status, 401);
    assert_eq!(admin_on_general.code, "authentication_error");
    assert_eq!(admin_on_general.kind, ErrorKind::AuthenticationError);
    assert!(admin_on_general
        .message
        .contains("Missing or invalid API key."));
    assert!(!admin_on_general.message.contains("operator"));
    // Query-string keys are ignored.
    let query_key = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models?api_key=general",
        &headers(&[]),
        "203.0.113.3",
    )
    .expect_err("query key rejected");
    assert_eq!(query_key.status, 401);

    // Admin routes require an admin key once configured.
    let admin = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/admin/config"),
        "/admin/config",
        &bearer("operator"),
        "203.0.113.4",
    )
    .expect("admin key");
    assert_eq!(admin.fingerprint, credential_fingerprint("operator"));
    let general_on_admin = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/admin/config"),
        "/admin/config",
        &bearer("general"),
        "203.0.113.5",
    )
    .expect_err("general key on admin");
    assert_eq!(general_on_admin.status, 401);
    assert_eq!(
        general_on_admin.message,
        "Missing or invalid admin API key. /admin/* requires a key from OPENCODE_ADMIN_API_KEYS."
    );

    // Public metrics: GET/HEAD are anonymous, other methods still require auth.
    config.metrics_public = true;
    config.metrics_token = None;
    for method in ["GET", "HEAD"] {
        let outcome = require_api_key(
            &config,
            &limiters,
            method,
            Some("/metrics"),
            "/metrics",
            &headers(&[]),
            "203.0.113.6",
        )
        .expect("public metrics");
        assert_eq!(outcome.fingerprint, "anonymous");
    }
    for method in ["POST", "DELETE"] {
        let rejected = require_api_key(
            &config,
            &limiters,
            method,
            Some("/metrics"),
            "/metrics",
            &headers(&[]),
            "203.0.113.7",
        )
        .expect_err("non-read metrics require auth");
        assert_eq!(rejected.status, 401);
    }

    // A configured metrics token re-authenticates /metrics even when public;
    // a general key is still accepted.
    config.metrics_token = Some("scrape-token".to_string());
    let token = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &bearer("scrape-token"),
        "203.0.113.8",
    )
    .expect("metrics token");
    assert_eq!(token.fingerprint, "anonymous");
    let general_metrics = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &bearer("general"),
        "203.0.113.9",
    )
    .expect("general key on metrics");
    assert_eq!(general_metrics.fingerprint, "anonymous");
    let anonymous = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &headers(&[]),
        "203.0.113.10",
    )
    .expect_err("token configured");
    assert_eq!(anonymous.status, 401);
    // The metrics token is not a general credential.
    let token_elsewhere = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &bearer("scrape-token"),
        "203.0.113.11",
    )
    .expect_err("metrics token only for metrics");
    assert_eq!(token_elsewhere.status, 401);
    // POST /metrics is not a metrics read, so the token is not accepted there.
    let token_post = require_api_key(
        &config,
        &limiters,
        "POST",
        Some("/metrics"),
        "/metrics",
        &bearer("scrape-token"),
        "203.0.113.12",
    )
    .expect_err("token only on GET/HEAD metrics");
    assert_eq!(token_post.status, 401);
    // With a token configured the endpoint is not public even if metricsPublic.
    let anonymous_private = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &headers(&[]),
        "203.0.113.13",
    )
    .expect_err("still private");
    assert_eq!(anonymous_private.status, 401);

    // allowNoAuth makes everything anonymous, even a presented valid key.
    config.allow_no_auth = true;
    config.metrics_public = false;
    config.metrics_token = None;
    for (method, route, path) in [
        ("GET", "/v1/models", "/v1/models"),
        ("GET", "/admin/status", "/admin/status"),
        ("POST", "/metrics", "/metrics"),
    ] {
        let outcome = require_api_key(
            &config,
            &limiters,
            method,
            Some(route),
            path,
            &bearer("general"),
            "203.0.113.14",
        )
        .expect("allowNoAuth");
        assert_eq!(outcome.fingerprint, "anonymous");
    }
    // Encoded admin paths are classified as admin, not general.
    config.allow_no_auth = false;
    let encoded = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/admin/config"),
        "/%61dmin/config",
        &bearer("general"),
        "203.0.113.15",
    )
    .expect_err("encoded admin needs admin key");
    assert_eq!(encoded.status, 401);
    assert!(encoded.message.contains("admin API key"));
}

#[test]
fn failed_auth_is_charged_to_per_address_and_global_always_on_buckets() {
    let mut config = base_config();
    api_keys(&mut config, &["test-key"]);
    config.rate_limit_rpm = 0;
    config.rate_limit_burst = 0;
    let scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let observer_scopes = Arc::clone(&scopes);
    let limiters = create_rate_limiters(
        &config,
        Some(Arc::new(move |scope| {
            observer_scopes.lock().unwrap().push(scope);
        })),
    );
    assert_eq!(limiters.auth.rpm(), 60);
    assert_eq!(limiters.auth.burst(), 10);
    assert_eq!(limiters.auth_global.rpm(), 6_000);
    assert_eq!(limiters.auth_global.burst(), 1_000);

    let wrong = bearer("wrong-key");
    for attempt in 0..10 {
        let error = require_api_key(
            &config,
            &limiters,
            "GET",
            Some("/v1/models"),
            "/v1/models",
            &wrong,
            "198.51.100.10",
        )
        .expect_err("wrong key");
        assert_eq!(error.status, 401, "attempt {attempt}");
        assert_eq!(error.code, "authentication_error");
        assert!(!was_auth_rate_limited(&error));
        assert!(!error.message.contains("wrong-key"));
    }
    let throttled = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &wrong,
        "198.51.100.10",
    )
    .expect_err("throttled");
    assert_eq!(throttled.status, 429);
    assert_eq!(throttled.kind, ErrorKind::RateLimitError);
    assert_eq!(throttled.code, "rate_limit_exceeded");
    assert!(throttled.retry_after_ms.unwrap() >= 1);
    assert!(was_auth_rate_limited(&throttled));
    assert!(throttled
        .message
        .contains("Too many rejected authentication attempts from this address."));
    assert!(throttled.message.contains("Retry in "));
    // A different address keeps its own budget.
    let fresh = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &wrong,
        "198.51.100.20",
    )
    .expect_err("fresh address");
    assert_eq!(fresh.status, 401);
    assert_eq!(
        *scopes.lock().unwrap(),
        vec![RateLimitScope::Auth],
        "only the throttled rejection is metered"
    );

    // The global ceiling rejects across fresh addresses and reports auth_global.
    let global_scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let global_observer = Arc::clone(&global_scopes);
    let global_limiters = create_rate_limiters(
        &config,
        Some(Arc::new(move |scope| {
            global_observer.lock().unwrap().push(scope);
        })),
    );
    let mut rejection: Option<ApiError> = None;
    for index in 0..(global_limiters.auth_global.burst() as usize + 50) {
        let address = format!("198.51.{}.{}", index / 250, index % 250);
        if let Err(error) = charge_failed_auth(&global_limiters, &address) {
            rejection = Some(error);
            break;
        }
    }
    let rejection = rejection.expect("global ceiling rejects");
    assert_eq!(rejection.status, 429);
    assert!(was_auth_rate_limited(&rejection));
    assert!(rejection.message.contains("across all addresses"));
    assert_eq!(
        *global_scopes.lock().unwrap(),
        vec![RateLimitScope::AuthGlobal]
    );
}

#[test]
fn trust_proxy_resolution_matches_fastify_forwarded_semantics() {
    let xff = headers(&[("x-forwarded-for", "198.51.100.1, 10.0.0.2")]);
    // false: immediate peer, header ignored.
    assert_eq!(
        resolve_client_ip(&TrustProxy::False, "203.0.113.9", &xff),
        "203.0.113.9"
    );
    // true: trust every hop, left-most caller.
    assert_eq!(
        resolve_client_ip(&TrustProxy::True, "203.0.113.9", &xff),
        "198.51.100.1"
    );
    // hop 0 is the immediate peer; hop < count trusts that many proxies.
    assert_eq!(
        resolve_client_ip(&TrustProxy::Hops(0), "203.0.113.9", &xff),
        "203.0.113.9"
    );
    assert_eq!(
        resolve_client_ip(&TrustProxy::Hops(1), "203.0.113.9", &xff),
        "10.0.0.2"
    );
    assert_eq!(
        resolve_client_ip(&TrustProxy::Hops(2), "203.0.113.9", &xff),
        "198.51.100.1"
    );
    assert_eq!(
        resolve_client_ip(&TrustProxy::Hops(5), "203.0.113.9", &xff),
        "198.51.100.1"
    );
    // A CIDR list trusts only declared proxies; walk stops at first untrusted.
    let trusted = TrustProxy::List(vec!["10.0.0.0/8".to_string()]);
    assert_eq!(
        resolve_client_ip(
            &trusted,
            "10.0.0.2",
            &headers(&[("x-forwarded-for", "198.51.100.1, 10.1.0.5")])
        ),
        "198.51.100.1"
    );
    assert_eq!(
        resolve_client_ip(
            &trusted,
            "10.0.0.2",
            &headers(&[("x-forwarded-for", "198.51.100.1, 203.0.113.5")])
        ),
        "203.0.113.5"
    );
    assert_eq!(
        resolve_client_ip(
            &trusted,
            "203.0.113.9",
            &headers(&[("x-forwarded-for", "198.51.100.1")])
        ),
        "203.0.113.9"
    );
    // IPv4-mapped peers are canonicalised for a CIDR match.
    assert_eq!(
        resolve_client_ip(
            &trusted,
            "::ffff:10.0.0.2",
            &headers(&[("x-forwarded-for", "198.51.100.1")])
        ),
        "198.51.100.1"
    );
    // IPv6 CIDR.
    let v6 = TrustProxy::List(vec!["2001:db8::/32".to_string()]);
    assert_eq!(
        resolve_client_ip(
            &v6,
            "2001:db8::1",
            &headers(&[("x-forwarded-for", "203.0.113.4")])
        ),
        "203.0.113.4"
    );
    assert_eq!(
        resolve_client_ip(
            &v6,
            "2001:db9::1",
            &headers(&[("x-forwarded-for", "203.0.113.4")])
        ),
        "2001:db9::1"
    );
    // Single token, surrounding whitespace, empty tokens and repeated headers.
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::True,
            "203.0.113.9",
            &headers(&[("x-forwarded-for", " 198.51.100.1 ")])
        ),
        "198.51.100.1"
    );
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::True,
            "203.0.113.9",
            &headers(&[("x-forwarded-for", " , 198.51.100.1 ,, 10.0.0.2 , ")])
        ),
        "198.51.100.1"
    );
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::True,
            "203.0.113.9",
            &headers(&[("x-forwarded-for", "   ")])
        ),
        "203.0.113.9"
    );
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::True,
            "203.0.113.9",
            &headers(&[("x-forwarded-for", ",,")])
        ),
        "203.0.113.9"
    );
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::True,
            "203.0.113.9",
            &headers(&[
                ("x-forwarded-for", "198.51.100.1"),
                ("x-forwarded-for", "10.0.0.2")
            ])
        ),
        "198.51.100.1"
    );
    // Invalid tokens: hop trust ignores address validity, CIDR matching rejects.
    assert_eq!(
        resolve_client_ip(
            &TrustProxy::Hops(1),
            "203.0.113.9",
            &headers(&[("x-forwarded-for", "not-an-ip, 10.0.0.2")])
        ),
        "10.0.0.2"
    );
    assert_eq!(
        resolve_client_ip(
            &trusted,
            "10.0.0.2",
            &headers(&[("x-forwarded-for", "198.51.100.1, not-an-ip")])
        ),
        "not-an-ip"
    );
    // No forwarded header returns the peer for every mode.
    for mode in [TrustProxy::True, TrustProxy::Hops(2), trusted.clone()] {
        assert_eq!(
            resolve_client_ip(&mode, "203.0.113.9", &headers(&[])),
            "203.0.113.9"
        );
    }
}

// ------------------------------------------------------- CORS and request id ---

#[test]
fn cors_headers_allow_list_preflight_and_vary_append() {
    assert_eq!(append_vary(None, "origin"), "origin");
    assert_eq!(
        append_vary(Some("accept-encoding"), "origin"),
        "accept-encoding, origin"
    );
    assert_eq!(
        append_vary(Some("Accept-Encoding, origin"), "origin"),
        "Accept-Encoding, origin"
    );
    assert_eq!(append_vary(Some(" , "), "origin"), "origin");
    assert_eq!(
        append_vary(Some("accept-encoding"), "ORIGIN"),
        "accept-encoding, ORIGIN"
    );

    let allowed = vec!["https://allowed.example".to_string()];
    let mut response = HeaderMap::new();
    assert!(apply_cors_headers(
        &mut response,
        Some("https://allowed.example"),
        &allowed
    ));
    assert_eq!(
        response.get("access-control-allow-origin").unwrap(),
        "https://allowed.example"
    );
    assert_eq!(
        response.get("access-control-allow-headers").unwrap(),
        CORS_ALLOWED_REQUEST_HEADERS
    );
    assert_eq!(
        response.get("access-control-allow-methods").unwrap(),
        CORS_ALLOWED_METHODS
    );
    assert_eq!(
        response.get("access-control-max-age").unwrap(),
        CORS_MAX_AGE
    );
    assert_eq!(
        response.get("access-control-expose-headers").unwrap(),
        CORS_EXPOSE_HEADERS
    );
    assert_eq!(response.get("vary").unwrap(), "origin");
    assert_eq!(CORS_ALLOWED_METHODS, "GET, POST, DELETE, OPTIONS");
    assert_eq!(CORS_MAX_AGE, "86400");
    assert_eq!(CORS_EXPOSE_HEADERS, "x-request-id, retry-after");
    for expected in [
        "authorization",
        "content-type",
        "x-api-key",
        "x-request-id",
        "x-conversation-id",
        "x-opencode-agent",
        "anthropic-version",
        "anthropic-beta",
        "anthropic-dangerous-direct-browser-access",
        "openai-beta",
        "openai-organization",
        "openai-project",
        "x-stainless-retry-count",
        "x-stainless-timeout",
        "x-stainless-helper-method",
    ] {
        assert!(
            CORS_ALLOWED_REQUEST_HEADERS
                .split(", ")
                .any(|item| item == expected),
            "missing allowed header {expected}"
        );
    }
    // Applying again does not duplicate vary.
    assert!(apply_cors_headers(
        &mut response,
        Some("https://allowed.example"),
        &allowed
    ));
    assert_eq!(response.get("vary").unwrap(), "origin");

    // Existing vary is appended, never overwritten, including repeated lines.
    let mut response = headers(&[("vary", "Accept-Encoding, origin")]);
    assert!(apply_cors_headers(
        &mut response,
        Some("https://allowed.example"),
        &allowed
    ));
    assert_eq!(response.get("vary").unwrap(), "Accept-Encoding, origin");
    let mut response = headers(&[("vary", "accept-encoding"), ("vary", "accept-language")]);
    assert!(apply_cors_headers(
        &mut response,
        Some("https://allowed.example"),
        &allowed
    ));
    assert_eq!(
        response.get("vary").unwrap(),
        "accept-encoding, accept-language, origin"
    );

    // Disallowed or absent origin attaches nothing.
    let mut response = HeaderMap::new();
    assert!(!apply_cors_headers(
        &mut response,
        Some("https://evil.example"),
        &allowed
    ));
    assert!(response.is_empty());
    assert!(!apply_cors_headers(&mut response, None, &allowed));
    assert!(response.is_empty());
    assert!(!apply_cors_headers(&mut response, Some(""), &allowed));

    // Wildcard allow-list answers with "*".
    let wildcard = vec!["*".to_string()];
    let mut response = HeaderMap::new();
    assert!(apply_cors_headers(
        &mut response,
        Some("https://any.example"),
        &wildcard
    ));
    assert_eq!(response.get("access-control-allow-origin").unwrap(), "*");

    // Preflight is OPTIONS with a non-empty Origin; disallowed origins still get
    // the 204 decision (without CORS headers) from the server.
    assert!(is_cors_preflight(
        "OPTIONS",
        Some("https://allowed.example")
    ));
    assert!(is_cors_preflight("OPTIONS", Some("https://evil.example")));
    assert!(!is_cors_preflight("OPTIONS", None));
    assert!(!is_cors_preflight("OPTIONS", Some("")));
    assert!(!is_cors_preflight("GET", Some("https://allowed.example")));
}

#[test]
fn request_ids_accept_the_documented_pattern_and_generate_uuid_v4_otherwise() {
    for valid in ["a", "abc-123_.:", "A".repeat(128).as_str()] {
        assert!(is_valid_request_id(valid), "{valid}");
    }
    for invalid in [
        "",
        "bad id",
        "abc/def",
        "abc\ndef",
        "é",
        "A".repeat(129).as_str(),
    ] {
        assert!(!is_valid_request_id(invalid), "{invalid:?}");
    }
    assert_eq!(
        resolve_request_id(&headers(&[("x-request-id", "req-first")])),
        "req-first"
    );
    assert_eq!(
        resolve_request_id(&headers(&[("x-request-id", " req-first ")])),
        "req-first"
    );
    for bad in [
        headers(&[]),
        headers(&[("x-request-id", "bad id")]),
        headers(&[("x-request-id", &"A".repeat(129))]),
        headers(&[("x-request-id", "first"), ("x-request-id", "second")]),
    ] {
        let generated = resolve_request_id(&bad);
        assert_ne!(generated, "first");
        assert_uuid_v4(&generated);
    }
    assert_uuid_v4(&generate_request_id());
}

// ---------------------------------------------------------------- rate limits ---

#[test]
fn token_bucket_refills_derives_burst_and_evicts_idle_then_lru_buckets() {
    assert_eq!(derived_burst(0), 1);
    assert_eq!(derived_burst(1), 1);
    assert_eq!(derived_burst(6), 1);
    assert_eq!(derived_burst(7), 2);
    assert_eq!(derived_burst(60), 10);
    assert_eq!(derived_burst(600), 100);

    let disabled = TokenBucketLimiter::new(TokenBucketLimiterOptions::default());
    assert!(!disabled.enabled());
    assert_eq!(disabled.take("anything"), None);
    assert_eq!(disabled.size(), 0);

    let now = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&now);
    let limiter = TokenBucketLimiter::new(TokenBucketLimiterOptions {
        rpm: 60,
        burst: 0,
        now: Some(Arc::new(move || clock_now.load(Ordering::SeqCst))),
        max_buckets: None,
    });
    assert!(limiter.enabled());
    assert_eq!(limiter.rpm(), 60);
    assert_eq!(limiter.burst(), 10);
    // Burst of 10 is consumed, then retry is at least one millisecond.
    for _ in 0..10 {
        assert_eq!(limiter.take("key"), None);
    }
    let retry = limiter.take("key").expect("drained");
    assert_eq!(retry, 1000, "one token per second after the burst");
    assert_eq!(limiter.size(), 1);
    // Refill after half a second leaves tokens below one.
    now.store(500, Ordering::SeqCst);
    assert_eq!(limiter.take("key"), Some(500));
    now.store(1000, Ordering::SeqCst);
    assert_eq!(limiter.take("key"), None);
    // Tokens never exceed burst.
    now.store(1_000_000, Ordering::SeqCst);
    for _ in 0..10 {
        assert_eq!(limiter.take("key"), None);
    }
    assert!(limiter.take("key").is_some());

    // Bucket cap: idle buckets go first, then least recently used.
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let capped = TokenBucketLimiter::new(TokenBucketLimiterOptions {
        rpm: 60,
        burst: 1,
        now: Some(Arc::new(move || clock_now.load(Ordering::SeqCst))),
        max_buckets: Some(2),
    });
    assert_eq!(capped.take("a"), None);
    assert_eq!(capped.take("b"), None);
    // "a" was used first; inserting "c" evicts it (both are drained -> LRU).
    assert_eq!(capped.take("c"), None);
    assert_eq!(capped.size(), 2);
    assert_eq!(capped.evictions(), 1);
    // A fresh bucket for "a" is full again; inserting it evicts "b".
    assert_eq!(capped.take("a"), None);
    assert_eq!(capped.evictions(), 2);
    // Idle buckets are preferred over active ones. All buckets refill to full
    // after 60 seconds; inserting "d" evicts the oldest idle bucket.
    clock.store(60_000, Ordering::SeqCst);
    assert_eq!(capped.take("c"), None); // c is now active/drained; a is idle
    assert_eq!(capped.take("d"), None); // evicts idle a (oldest)
    assert_eq!(capped.evictions(), 3);
    // "c" is still represented (it was used more recently than "a").
    assert_eq!(capped.size(), 2);

    // Zero burst derives max(1, ceil(rpm / 6)); rpm 0 disables.
    let custom = TokenBucketLimiter::new(TokenBucketLimiterOptions {
        rpm: 7,
        burst: 0,
        now: None,
        max_buckets: Some(0),
    });
    assert_eq!(custom.burst(), 2);
    assert_eq!(custom.take("k"), None);
    assert_eq!(custom.take("k"), None);
    assert!(custom.take("k").is_some());
}

#[test]
fn token_bucket_eviction_index_handles_large_distinct_identity_bursts() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let limiter = TokenBucketLimiter::new(TokenBucketLimiterOptions {
        rpm: 60,
        burst: 1,
        now: Some(Arc::new(move || clock_now.load(Ordering::SeqCst))),
        max_buckets: Some(2_000),
    });
    for index in 0..5_000 {
        assert_eq!(limiter.take(&format!("client-{index}")), None);
    }
    assert_eq!(limiter.size(), 2_000);
    assert_eq!(limiter.evictions(), 3_000);

    // All live buckets become idle at once; the next burst evicts them through
    // the expiry index instead of rescanning the full map per insertion.
    clock.store(60_000, Ordering::SeqCst);
    for index in 5_000..8_000 {
        assert_eq!(limiter.take(&format!("client-{index}")), None);
    }
    assert_eq!(limiter.size(), 2_000);
    assert_eq!(limiter.evictions(), 6_000);
}

#[test]
fn rate_limiter_set_uses_documented_defaults_clamps_and_policy_overrides() {
    let mut config = base_config();
    config.rate_limit_rpm = 0;
    config.rate_limit_burst = 0;
    config.metrics_rate_limit_rpm = 0;
    let limiters = create_rate_limiters(&config, None);
    assert_eq!(limiters.api.rpm(), 0);
    assert!(!limiters.api.enabled());
    assert_eq!(limiters.admin.rpm(), 0);
    assert_eq!(limiters.auth.rpm(), 60);
    assert_eq!(limiters.auth.burst(), 10);
    assert_eq!(limiters.auth_global.rpm(), 6_000);
    assert_eq!(limiters.auth_global.burst(), 1_000);
    assert_eq!(limiters.metrics.rpm(), 60);
    assert_eq!(limiters.metrics.burst(), 10);
    assert!(limiters.key_policies.is_empty());

    config.rate_limit_rpm = 600;
    config.rate_limit_burst = 3;
    config.metrics_rate_limit_rpm = 120;
    let policy_a = credential_fingerprint("tenant-a");
    let policy_b = credential_fingerprint("tenant-b");
    let policy_c = credential_fingerprint("tenant-c");
    let policy_d = credential_fingerprint("tenant-d");
    policies(
        &mut config,
        &[
            (
                &policy_a,
                KeyPolicy {
                    rpm: Some(600),
                    burst: Some(3),
                    ..Default::default()
                },
            ),
            (
                &policy_b,
                KeyPolicy {
                    rpm: Some(120),
                    ..Default::default()
                },
            ),
            (
                &policy_c,
                KeyPolicy {
                    rpm: Some(0),
                    ..Default::default()
                },
            ),
            (
                &policy_d,
                KeyPolicy {
                    burst: Some(5),
                    ..Default::default()
                },
            ),
        ],
    );
    let limiters = create_rate_limiters(&config, None);
    assert_eq!(limiters.api.rpm(), 600);
    assert_eq!(limiters.api.burst(), 3);
    assert_eq!(limiters.auth.rpm(), 600);
    assert_eq!(limiters.auth.burst(), 100);
    assert_eq!(limiters.auth_global.rpm(), 6_000);
    assert_eq!(limiters.auth_global.burst(), 1_000);
    assert_eq!(limiters.metrics.rpm(), 120);
    assert_eq!(limiters.metrics.burst(), 20);
    assert_eq!(limiters.key_policies.get(&policy_a).unwrap().rpm(), 600);
    assert_eq!(limiters.key_policies.get(&policy_a).unwrap().burst(), 3);
    assert_eq!(limiters.key_policies.get(&policy_b).unwrap().rpm(), 120);
    assert_eq!(limiters.key_policies.get(&policy_b).unwrap().burst(), 20);
    assert_eq!(limiters.key_policies.get(&policy_c).unwrap().rpm(), 600);
    assert_eq!(limiters.key_policies.get(&policy_c).unwrap().burst(), 100);
    assert_eq!(limiters.key_policies.get(&policy_d).unwrap().rpm(), 600);
    assert_eq!(limiters.key_policies.get(&policy_d).unwrap().burst(), 5);

    // A very high deployment rpm raises the auth limiter's sustained rate but
    // the global failed-auth burst stays the oracle's fixed 1,000.
    let mut high = base_config();
    high.rate_limit_rpm = 10_000;
    high.key_policies = None;
    let high_limiters = create_rate_limiters(&high, None);
    assert_eq!(high_limiters.auth.rpm(), 10_000);
    assert_eq!(high_limiters.auth.burst(), derived_burst(10_000));
    assert_eq!(high_limiters.auth_global.rpm(), 10_000);
    assert_eq!(high_limiters.auth_global.burst(), 1_000);

    // A policy without either rate field is left on the global bucket.
    config.key_policies = Some(BTreeMap::from([(
        policy_a.clone(),
        KeyPolicy {
            models: Some(vec!["m".to_string()]),
            ..Default::default()
        },
    )]));
    assert!(create_rate_limiters(&config, None).key_policies.is_empty());
    // A policy cannot disable the limiter when the deployment limiter is off.
    config.rate_limit_rpm = 0;
    config.key_policies = Some(BTreeMap::from([(
        policy_a.clone(),
        KeyPolicy {
            rpm: Some(0),
            burst: Some(3),
            ..Default::default()
        },
    )]));
    assert!(create_rate_limiters(&config, None).key_policies.is_empty());
    // Non-default metrics budget derives burst from the budget.
    config.metrics_rate_limit_rpm = 600;
    assert_eq!(create_rate_limiters(&config, None).metrics.burst(), 100);
}

#[test]
fn require_rate_limit_scopes_buckets_metrics_policy_and_messages() {
    let now = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&now);
    let clock: Arc<dyn Fn() -> i64 + Send + Sync> =
        Arc::new(move || clock_now.load(Ordering::SeqCst));

    // Public paths and OPTIONS are exempt.
    let mut config = base_config();
    config.rate_limit_rpm = 1;
    config.rate_limit_burst = 1;
    let scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let observer_scopes = Arc::clone(&scopes);
    let limiters = create_rate_limiters_with_clock(
        &config,
        Some(Arc::clone(&clock)),
        Some(Arc::new(move |scope| {
            observer_scopes.lock().unwrap().push(scope)
        })),
    );
    let anonymous = AuthOutcome::anonymous();
    for _ in 0..5 {
        require_rate_limit(
            &config,
            &limiters,
            "GET",
            Some("/health"),
            "/health",
            &headers(&[]),
            "203.0.113.1",
            &anonymous,
        )
        .expect("public exempt");
        require_rate_limit(
            &config,
            &limiters,
            "OPTIONS",
            Some("/v1/models"),
            "/v1/models",
            &headers(&[]),
            "203.0.113.1",
            &anonymous,
        )
        .expect("preflight exempt");
    }
    assert!(scopes.lock().unwrap().is_empty());

    // General route: per-key bucket; the 429 carries retry-after milliseconds.
    let key_headers = bearer("test-key");
    let caller = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &key_headers,
        "203.0.113.2",
    )
    .expect("auth");
    require_rate_limit(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &key_headers,
        "203.0.113.2",
        &caller,
    )
    .expect("first");
    let limited = require_rate_limit(
        &config,
        &limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &key_headers,
        "203.0.113.2",
        &caller,
    )
    .expect_err("second limited");
    assert_eq!(limited.status, 429);
    assert_eq!(limited.kind, ErrorKind::RateLimitError);
    assert_eq!(limited.code, "rate_limit_exceeded");
    assert!(limited.retry_after_ms.unwrap() >= 1);
    assert_eq!(
        limited.message,
        format!(
            "Rate limit exceeded: at most 1 requests per minute per API key. Retry in {}s.",
            limited.retry_after_ms.unwrap().div_ceil(1000)
        )
    );
    assert_eq!(*scopes.lock().unwrap(), vec![RateLimitScope::Api]);

    // A different key has its own bucket.
    let other_headers = bearer("second-key");
    config.api_keys.push("second-key".to_string());
    let other_limiters = create_rate_limiters_with_clock(&config, Some(Arc::clone(&clock)), None);
    let other = require_api_key(
        &config,
        &other_limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &other_headers,
        "203.0.113.2",
    )
    .expect("auth");
    require_rate_limit(
        &config,
        &other_limiters,
        "GET",
        Some("/v1/models"),
        "/v1/models",
        &other_headers,
        "203.0.113.2",
        &other,
    )
    .expect("other key bucket");

    // Admin bucket: dedicated admin keys do not share an IP bucket.
    let mut admin_config = base_config();
    api_keys(&mut admin_config, &["general"]);
    admin_config.admin_api_keys = vec!["admin-a".to_string(), "admin-b".to_string()];
    admin_config.rate_limit_rpm = 600;
    admin_config.rate_limit_burst = 1;
    let admin_scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let observer_scopes = Arc::clone(&admin_scopes);
    let admin_limiters = create_rate_limiters_with_clock(
        &admin_config,
        Some(Arc::clone(&clock)),
        Some(Arc::new(move |scope| {
            observer_scopes.lock().unwrap().push(scope)
        })),
    );
    for key in ["admin-a", "admin-b"] {
        let map = bearer(key);
        let auth = require_api_key(
            &admin_config,
            &admin_limiters,
            "GET",
            Some("/admin/status"),
            "/admin/status",
            &map,
            "203.0.113.3",
        )
        .expect("admin auth");
        require_rate_limit(
            &admin_config,
            &admin_limiters,
            "GET",
            Some("/admin/status"),
            "/admin/status",
            &map,
            "203.0.113.3",
            &auth,
        )
        .expect("separate admin bucket");
    }
    let map = bearer("admin-a");
    let auth = require_api_key(
        &admin_config,
        &admin_limiters,
        "GET",
        Some("/admin/status"),
        "/admin/status",
        &map,
        "203.0.113.3",
    )
    .expect("admin auth");
    let limited = require_rate_limit(
        &admin_config,
        &admin_limiters,
        "GET",
        Some("/admin/status"),
        "/admin/status",
        &map,
        "203.0.113.3",
        &auth,
    )
    .expect_err("admin limited");
    assert_eq!(limited.code, "rate_limit_exceeded");
    assert_eq!(*admin_scopes.lock().unwrap(), vec![RateLimitScope::Admin]);

    // Anonymous public /metrics is always-on, even with the request limiter off,
    // and uses the dedicated 60 rpm / burst 10 bucket.
    let mut metrics_config = base_config();
    metrics_config.rate_limit_rpm = 0;
    metrics_config.rate_limit_burst = 0;
    metrics_config.metrics_public = true;
    metrics_config.metrics_token = None;
    let metric_scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let observer_scopes = Arc::clone(&metric_scopes);
    let metric_limiters = create_rate_limiters_with_clock(
        &metrics_config,
        Some(Arc::clone(&clock)),
        Some(Arc::new(move |scope| {
            observer_scopes.lock().unwrap().push(scope)
        })),
    );
    let metrics_headers = headers(&[]);
    let metrics_auth = require_api_key(
        &metrics_config,
        &metric_limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &metrics_headers,
        "198.51.100.21",
    )
    .expect("metrics public");
    for attempt in 0..10 {
        require_rate_limit(
            &metrics_config,
            &metric_limiters,
            "GET",
            Some("/metrics"),
            "/metrics",
            &metrics_headers,
            "198.51.100.21",
            &metrics_auth,
        )
        .unwrap_or_else(|error| panic!("scrape {attempt}: {error:?}"));
    }
    let limited = require_rate_limit(
        &metrics_config,
        &metric_limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &metrics_headers,
        "198.51.100.21",
        &metrics_auth,
    )
    .expect_err("anonymous metrics throttled");
    assert_eq!(limited.status, 429);
    assert!(limited
        .message
        .contains("at most 60 anonymous scrapes per minute per client address"));
    assert_eq!(
        *metric_scopes.lock().unwrap(),
        vec![RateLimitScope::Metrics]
    );

    // A keyed scrape is charged to the API bucket, never the anonymous bucket.
    let mut keyed_metrics = base_config();
    keyed_metrics.metrics_public = true;
    keyed_metrics.metrics_token = None;
    keyed_metrics.rate_limit_rpm = 600;
    keyed_metrics.rate_limit_burst = 1;
    let keyed_limiters =
        create_rate_limiters_with_clock(&keyed_metrics, Some(Arc::clone(&clock)), None);
    let keyed_headers = bearer("test-key");
    let keyed_auth = require_api_key(
        &keyed_metrics,
        &keyed_limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &keyed_headers,
        "198.51.100.22",
    )
    .expect("keyed metrics auth");
    for _ in 0..2 {
        let _ = require_rate_limit(
            &keyed_metrics,
            &keyed_limiters,
            "GET",
            Some("/metrics"),
            "/metrics",
            &keyed_headers,
            "198.51.100.22",
            &keyed_auth,
        );
    }
    // The anonymous bucket for the same IP is untouched.
    let anon = require_rate_limit(
        &keyed_metrics,
        &keyed_limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &headers(&[]),
        "198.51.100.22",
        &AuthOutcome::anonymous(),
    );
    assert!(anon.is_ok(), "anonymous bucket independent: {anon:?}");

    // Non-default metrics budget raises the anonymous ceiling.
    let mut raised = metrics_config.clone();
    raised.metrics_rate_limit_rpm = 120;
    let raised_limiters = create_rate_limiters_with_clock(&raised, Some(Arc::clone(&clock)), None);
    assert_eq!(raised_limiters.metrics.rpm(), 120);
    assert_eq!(raised_limiters.metrics.burst(), 20);
    for attempt in 0..20 {
        let result = require_rate_limit(
            &raised,
            &raised_limiters,
            "GET",
            Some("/metrics"),
            "/metrics",
            &headers(&[]),
            "198.51.100.40",
            &AuthOutcome::anonymous(),
        );
        assert!(result.is_ok(), "scrape {attempt}: {result:?}");
    }
    let limited = require_rate_limit(
        &raised,
        &raised_limiters,
        "GET",
        Some("/metrics"),
        "/metrics",
        &headers(&[]),
        "198.51.100.40",
        &AuthOutcome::anonymous(),
    )
    .expect_err("raised budget throttled");
    assert!(limited.message.contains("at most 120 anonymous scrapes"));

    // Per-key policy limiter replaces the global API bucket for that key only.
    let mut policy_config = base_config();
    api_keys(&mut policy_config, &["tenant-a", "tenant-b"]);
    policy_config.rate_limit_rpm = 1;
    policy_config.rate_limit_burst = 1;
    let policy_key = credential_fingerprint("tenant-a");
    policies(
        &mut policy_config,
        &[(
            &policy_key,
            KeyPolicy {
                rpm: Some(600),
                burst: Some(3),
                ..Default::default()
            },
        )],
    );
    let policy_scopes = Arc::new(Mutex::new(Vec::<RateLimitScope>::new()));
    let observer_scopes = Arc::clone(&policy_scopes);
    let policy_limiters = create_rate_limiters_with_clock(
        &policy_config,
        Some(Arc::clone(&clock)),
        Some(Arc::new(move |scope| {
            observer_scopes.lock().unwrap().push(scope)
        })),
    );
    let chat = |key: &str| bearer(key);
    for attempt in 0..3 {
        let map = chat("tenant-a");
        let caller = require_api_key(
            &policy_config,
            &policy_limiters,
            "POST",
            Some("/v1/chat/completions"),
            "/v1/chat/completions",
            &map,
            "203.0.113.50",
        )
        .expect("auth");
        assert_eq!(caller.fingerprint, policy_key);
        require_rate_limit(
            &policy_config,
            &policy_limiters,
            "POST",
            Some("/v1/chat/completions"),
            "/v1/chat/completions",
            &map,
            "203.0.113.50",
            &caller,
        )
        .unwrap_or_else(|error| panic!("policy request {}: {error:?}", attempt + 1));
    }
    let map = chat("tenant-a");
    let caller = require_api_key(
        &policy_config,
        &policy_limiters,
        "POST",
        Some("/v1/chat/completions"),
        "/v1/chat/completions",
        &map,
        "203.0.113.50",
    )
    .expect("auth");
    let limited = require_rate_limit(
        &policy_config,
        &policy_limiters,
        "POST",
        Some("/v1/chat/completions"),
        "/v1/chat/completions",
        &map,
        "203.0.113.50",
        &caller,
    )
    .expect_err("policy limited");
    assert!(limited
        .message
        .contains("at most 600 requests per minute for this API key policy"));
    assert_eq!(*policy_scopes.lock().unwrap(), vec![RateLimitScope::Api]);

    let map = chat("tenant-b");
    let caller = require_api_key(
        &policy_config,
        &policy_limiters,
        "POST",
        Some("/v1/chat/completions"),
        "/v1/chat/completions",
        &map,
        "203.0.113.51",
    )
    .expect("auth");
    require_rate_limit(
        &policy_config,
        &policy_limiters,
        "POST",
        Some("/v1/chat/completions"),
        "/v1/chat/completions",
        &map,
        "203.0.113.51",
        &caller,
    )
    .expect("other caller global bucket");
    let limited = require_rate_limit(
        &policy_config,
        &policy_limiters,
        "POST",
        Some("/v1/chat/completions"),
        "/v1/chat/completions",
        &map,
        "203.0.113.51",
        &caller,
    )
    .expect_err("other caller global limit");
    assert!(limited
        .message
        .contains("at most 1 requests per minute per API key"));
}

// ------------------------------------------------------- key policy admission ---

fn usage_of(input: u64, output: u64, reasoning: u64, cache_read: u64, cache_write: u64) -> Usage {
    Usage {
        input_tokens: input,
        output_tokens: output,
        reasoning_tokens: reasoning,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        total_tokens: input + output + reasoning + cache_read + cache_write,
    }
}

#[test]
fn key_model_allow_list_resolves_aliases_variants_canonical_and_bare_names() {
    let mut aliases = OrderedMap::new();
    aliases.insert("fast".to_string(), "opencode/big-pickle".to_string());
    aliases.insert("chain".to_string(), "fast#high".to_string());
    let allowed = vec![
        "fast".to_string(),
        "opencode/seaglass-alpha-free".to_string(),
        "bare-only".to_string(),
    ];
    assert!(key_policy_allows_model(&allowed, "fast", Some(&aliases)));
    assert!(key_policy_allows_model(
        &allowed,
        "fast#low",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(&allowed, "chain", Some(&aliases)));
    assert!(key_policy_allows_model(
        &allowed,
        "opencode/big-pickle",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(
        &allowed,
        "big-pickle#max",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(
        &allowed,
        "seaglass-alpha-free",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(
        &allowed,
        "opencode/seaglass-alpha-free#high",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(
        &allowed,
        "provider/bare-only",
        Some(&aliases)
    ));
    assert!(key_policy_allows_model(
        &allowed,
        "bare-only#x",
        Some(&aliases)
    ));
    assert!(!key_policy_allows_model(
        &allowed,
        "opencode/mimo-v2.6-flash-free",
        Some(&aliases)
    ));
    assert!(!key_policy_allows_model(
        &allowed,
        "other/big-pickle",
        Some(&aliases)
    ));
    assert!(!key_policy_allows_model(
        &allowed,
        "other/seaglass-alpha-free",
        Some(&aliases)
    ));
    assert!(!key_policy_allows_model(
        &allowed,
        "unknown",
        Some(&aliases)
    ));
    // Without aliases an alias spelling is just an unknown name.
    assert!(!key_policy_allows_model(
        &["opencode/big-pickle".to_string()],
        "fast",
        None
    ));
    // Empty allow-list denies every model.
    assert!(!key_policy_allows_model(&[], "anything", None));
}

#[test]
fn key_policy_admission_enforces_models_concurrency_and_ledger_budgets() {
    let token_fp = credential_fingerprint("tenant-token");
    let cost_fp = credential_fingerprint("tenant-cost");
    let concurrent_fp = credential_fingerprint("tenant-concurrent");
    let model_fp = credential_fingerprint("tenant-model");
    let mut config = base_config();
    let mut aliases = OrderedMap::new();
    aliases.insert("fast".to_string(), "opencode/big-pickle".to_string());
    config.model_aliases = Some(aliases);
    policies(
        &mut config,
        &[
            (
                &model_fp,
                KeyPolicy {
                    models: Some(vec!["fast".to_string()]),
                    ..Default::default()
                },
            ),
            (
                &concurrent_fp,
                KeyPolicy {
                    max_concurrent: Some(1),
                    ..Default::default()
                },
            ),
            (
                &token_fp,
                KeyPolicy {
                    token_budget: Some(100),
                    ..Default::default()
                },
            ),
            (
                &cost_fp,
                KeyPolicy {
                    cost_budget: Some(0.5),
                    ..Default::default()
                },
            ),
        ],
    );
    let usage = UsageLedger::default();
    let tracker = KeyPolicyTracker::new();

    // Model allow-list uses the same aliases/variants/bare matching.
    let denied = tracker
        .admit(
            &config,
            &usage,
            &model_fp,
            Some("opencode/mimo-v2.6-flash-free"),
        )
        .expect_err("model denied");
    assert_eq!(denied.status, 400);
    assert_eq!(denied.kind, ErrorKind::InvalidRequestError);
    assert_eq!(denied.code, "key_model_denied");
    assert_eq!(denied.param.as_deref(), Some("model"));
    assert_eq!(
        denied.message,
        "The configured API key policy does not allow this model."
    );
    assert!(denied.retry_after_ms.is_none());
    assert!(tracker
        .admit(&config, &usage, &model_fp, Some("fast#high"))
        .is_ok());
    assert!(tracker
        .admit(&config, &usage, &model_fp, Some("opencode/big-pickle"))
        .is_ok());
    // No model in the body skips the allow-list; a caller without a policy is free.
    assert!(tracker.admit(&config, &usage, &model_fp, None).is_ok());
    assert!(tracker
        .admit(&config, &usage, "key:0000000000000000", Some("anything"))
        .is_ok());

    // Concurrency lease: one active slot per fingerprint, released on drop.
    let lease = tracker
        .admit(&config, &usage, &concurrent_fp, Some("anything"))
        .expect("first slot");
    assert!(lease.is_acquired());
    assert_eq!(tracker.active(&concurrent_fp), 1);
    let denied = tracker
        .admit(&config, &usage, &concurrent_fp, Some("anything"))
        .expect_err("concurrency denied");
    assert_eq!(denied.status, 429);
    assert_eq!(denied.kind, ErrorKind::RateLimitError);
    assert_eq!(denied.code, "key_concurrency_exceeded");
    assert_eq!(denied.retry_after_ms, Some(1_000));
    assert_eq!(
        denied.message,
        "Key concurrency limit exceeded: at most 1 model requests may run at once for this API key. Retry when an in-flight request completes."
    );
    assert_eq!(tracker.active(&concurrent_fp), 1);
    // Another caller is unaffected.
    let other = tracker
        .admit(&config, &usage, &token_fp, Some("anything"))
        .expect("other fingerprint");
    assert!(!other.is_acquired());
    drop(other);
    lease.release();
    assert_eq!(tracker.active(&concurrent_fp), 0);
    let lease = tracker
        .admit(&config, &usage, &concurrent_fp, Some("anything"))
        .expect("slot after release");
    drop(lease);
    assert_eq!(tracker.active(&concurrent_fp), 0);

    // Token budget sums input + output + reasoning; cache tokens do not count.
    usage.record(
        UsageLedgerEntry::new(
            LedgerOutcome::Success,
            &token_fp,
            "openai.chat",
            "opencode/big-pickle",
        )
        .with_usage(usage_of(40, 20, 10, 1_000, 100)),
    );
    assert!(tracker
        .admit(&config, &usage, &token_fp, Some("anything"))
        .is_ok());
    usage.record(
        UsageLedgerEntry::new(
            LedgerOutcome::Success,
            &token_fp,
            "openai.chat",
            "opencode/big-pickle",
        )
        .with_usage(usage_of(20, 10, 0, 5, 5)),
    );
    let denied = tracker
        .admit(&config, &usage, &token_fp, Some("anything"))
        .expect_err("token budget denied");
    assert_eq!(denied.status, 429);
    assert_eq!(denied.kind, ErrorKind::RateLimitError);
    assert_eq!(denied.code, "key_budget_exceeded");
    assert_eq!(denied.retry_after_ms, Some(60_000));
    assert_eq!(
        denied.message,
        "The API key has exhausted its configured token budget (100 tokens). An operator must reset the usage ledger with DELETE /admin/usage."
    );
    // The cost-budgeted caller is unaffected by token usage.
    assert!(tracker
        .admit(&config, &usage, &cost_fp, Some("anything"))
        .is_ok());
    // Reset refills the token budget.
    usage.reset();
    assert!(tracker
        .admit(&config, &usage, &token_fp, Some("anything"))
        .is_ok());

    // Cost budget at or above the configured limit denies with retry 60 s.
    usage.record(
        UsageLedgerEntry::new(
            LedgerOutcome::Success,
            &cost_fp,
            "openai.chat",
            "opencode/big-pickle",
        )
        .with_cost(0.25),
    );
    assert!(tracker
        .admit(&config, &usage, &cost_fp, Some("anything"))
        .is_ok());
    usage.record(
        UsageLedgerEntry::new(
            LedgerOutcome::Success,
            &cost_fp,
            "openai.chat",
            "opencode/big-pickle",
        )
        .with_cost(0.25),
    );
    let denied = tracker
        .admit(&config, &usage, &cost_fp, Some("anything"))
        .expect_err("cost budget denied");
    assert_eq!(denied.status, 429);
    assert_eq!(denied.code, "key_budget_exceeded");
    assert_eq!(denied.retry_after_ms, Some(60_000));
    assert_eq!(
        denied.message,
        "The API key has exhausted its configured cost budget (0.5). An operator must reset the usage ledger with DELETE /admin/usage."
    );
    // A zero budget is already exhausted.
    let zero_fp = credential_fingerprint("zero");
    config.key_policies.as_mut().unwrap().insert(
        zero_fp.clone(),
        KeyPolicy {
            token_budget: Some(0),
            ..Default::default()
        },
    );
    assert_eq!(
        tracker
            .admit(&config, &usage, &zero_fp, Some("anything"))
            .err()
            .unwrap()
            .code,
        "key_budget_exceeded"
    );
}

// ----------------------------------------------------------------- drain ---

#[test]
fn drain_is_idempotent_and_only_rejects_model_executing_posts() {
    let controller = DrainController::new();
    assert!(!controller.draining());
    assert_eq!(
        controller.state(),
        DrainState {
            draining: false,
            since: None
        }
    );
    assert_eq!(controller.ready_error(), None);
    for (method, route) in [
        ("POST", "/v1/chat/completions"),
        ("POST", "/v1/responses"),
        ("POST", "/v1/completions"),
        ("POST", "/v1/messages"),
    ] {
        controller
            .reject_if_draining(method, Some(route), route)
            .unwrap_or_else(|error| panic!("{route} accepted before drain: {error:?}"));
    }

    let first = controller.start(1_000);
    assert_eq!(
        first,
        DrainState {
            draining: true,
            since: Some(1_000)
        }
    );
    assert!(controller.draining());
    assert_eq!(controller.since(), Some(1_000));
    // A second drain keeps the original timestamp.
    assert_eq!(controller.start(2_000), first);
    assert_eq!(controller.drain_at(3_000), first);
    assert_eq!(controller.state(), first);
    assert_eq!(controller.ready_error(), Some("gateway is draining"));
    assert_eq!(
        controller.since_iso().as_deref(),
        Some("1970-01-01T00:00:01.000Z")
    );

    // New model POSTs are rejected with the documented 503 envelope.
    for (method, route) in [
        ("POST", "/v1/chat/completions"),
        ("POST", "/v1/responses"),
        ("POST", "/v1/completions"),
        ("POST", "/v1/messages"),
    ] {
        let error = controller
            .reject_if_draining(method, Some(route), route)
            .expect_err("model POST rejected while draining");
        assert_eq!(error.status, 503);
        assert_eq!(error.kind, ErrorKind::OverloadedError);
        assert_eq!(error.code, "gateway_draining");
        assert_eq!(
            error.message,
            "The gateway is draining and is not accepting new completions."
        );
        assert!(error.retry_after_ms.is_none());
    }
    // Probes, models, token counting, admin and non-POST routes remain available.
    for (method, route) in [
        ("GET", "/health"),
        ("GET", "/healthz"),
        ("GET", "/ready"),
        ("GET", "/v1/models"),
        ("POST", "/v1/messages/count_tokens"),
        ("POST", "/admin/drain"),
        ("POST", "/admin/resume"),
        ("DELETE", "/admin/turns"),
        ("GET", "/v1/chat/completions"),
        ("POST", "/v1/models"),
    ] {
        assert!(
            controller
                .reject_if_draining(method, Some(route), route)
                .is_ok(),
            "{method} {route} stays available while draining"
        );
    }
    // Encoded model route is still rejected (classification is on the matched route).
    assert!(controller
        .reject_if_draining("POST", Some("/v1/messages"), "/v1/%6dessages")
        .is_err());

    let resumed = controller.resume();
    assert_eq!(
        resumed,
        DrainState {
            draining: false,
            since: None
        }
    );
    assert_eq!(controller.resume(), resumed);
    assert!(!controller.draining());
    assert_eq!(controller.ready_error(), None);
    assert!(controller
        .reject_if_draining("POST", Some("/v1/chat/completions"), "/v1/chat/completions")
        .is_ok());
    // A fresh drain takes a fresh timestamp.
    let again = controller.start(5_000);
    assert_eq!(
        again,
        DrainState {
            draining: true,
            since: Some(5_000)
        }
    );
}

// ------------------------------------------------------------- idempotency ---

#[tokio::test]
async fn idempotency_validates_keys_and_bypasses_other_routes_and_methods() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let no_key = headers(&[]);
    for (method, route) in [
        ("POST", "/v1/chat/completions"),
        ("POST", "/v1/responses"),
        ("POST", "/v1/completions"),
        ("POST", "/v1/messages"),
    ] {
        assert!(matches!(
            store
                .handle(method, Some(route), &no_key, &body, "anonymous")
                .await
                .unwrap(),
            IdempotencyDecision::Bypass
        ));
    }
    let key_headers = headers(&[("idempotency-key", "key-1")]);
    for (method, route) in [
        ("GET", "/v1/chat/completions"),
        ("POST", "/v1/messages/count_tokens"),
        ("POST", "/v1/responses/input_tokens"),
        ("POST", "/v1/models"),
        ("POST", "/unknown"),
    ] {
        assert!(matches!(
            store
                .handle(method, Some(route), &key_headers, &body, "anonymous")
                .await
                .unwrap(),
            IdempotencyDecision::Bypass
        ));
    }
    assert!(matches!(
        store
            .handle("POST", None, &key_headers, &body, "anonymous")
            .await
            .unwrap(),
        IdempotencyDecision::Bypass
    ));
    // Missing matched route but a raw URL is not enough: matched route is the scope.
    assert!(store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &key_headers,
            &body,
            "anonymous"
        )
        .await
        .unwrap()
        .is_capture());
    for invalid in ["", "bad key!", "a".repeat(129).as_str(), "abc/def"] {
        let invalid_headers = headers(&[("idempotency-key", invalid)]);
        let error = store
            .handle(
                "POST",
                Some("/v1/chat/completions"),
                &invalid_headers,
                &body,
                "anonymous",
            )
            .await
            .expect_err("invalid key");
        assert_eq!(error.status, 400);
        assert_eq!(error.kind, ErrorKind::InvalidRequestError);
        assert_eq!(error.code, "invalid_request");
        assert_eq!(error.param.as_deref(), Some("Idempotency-Key"));
        assert_eq!(
            error.message,
            "`Idempotency-Key` must be 1-128 characters from A-Z, a-z, 0-9, '.', '_', ':' or '-'."
        );
    }
    // Duplicate Idempotency-Key headers are joined by Node and fail validation.
    let duplicate = headers(&[("idempotency-key", "one"), ("idempotency-key", "two")]);
    let error = store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &duplicate,
            &body,
            "anonymous",
        )
        .await
        .expect_err("duplicate key header");
    assert_eq!(error.status, 400);
}

trait DecisionExt {
    fn is_capture(&self) -> bool;
}
impl DecisionExt for IdempotencyDecision {
    fn is_capture(&self) -> bool {
        matches!(self, IdempotencyDecision::Capture(_))
    }
}

#[tokio::test]
async fn idempotency_captures_and_replays_json_sse_and_terminal_errors() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();

    // Buffered JSON: capture status/representation headers only.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "json-1",
        &body,
        "anonymous",
    )
    .await;
    let capture_headers = headers(&[
        ("content-type", "application/json"),
        ("cache-control", "no-cache"),
        ("vary", "origin"),
        ("x-request-id", "req-original"),
        ("access-control-allow-origin", "https://old.example"),
        ("retry-after", "3"),
        ("x-accel-buffering", "no"),
        ("content-language", "en"),
        ("authorization", "Bearer leaked-secret"),
    ]);
    assert!(capture.record_head(200, &capture_headers));
    assert!(capture.record_chunk(b"{\"id\":\"first\""));
    assert!(capture.record_chunk(b",\"ok\":true}"));
    assert!(capture.finish());
    assert!(!capture.is_recording());

    let replay = match store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "json-1")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.status_code, 200);
    assert_eq!(replay.body, b"{\"id\":\"first\",\"ok\":true}");
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
    assert_eq!(replay.headers.get("content-type"), Some("application/json"));
    assert_eq!(replay.headers.get("cache-control"), Some("no-cache"));
    assert_eq!(replay.headers.get("x-accel-buffering"), Some("no"));
    assert_eq!(replay.headers.get("content-language"), Some("en"));
    for forbidden in [
        "vary",
        "x-request-id",
        "access-control-allow-origin",
        "retry-after",
        "authorization",
        "content-length",
    ] {
        assert_eq!(
            replay.headers.get(forbidden),
            None,
            "{forbidden} not replayed"
        );
    }
    let replay_map = replay.headers.to_header_map();
    assert_eq!(replay_map.get("idempotency-replayed").unwrap(), "true");
    assert_eq!(replay_map.get("content-type").unwrap(), "application/json");
    assert!(!replay_map.contains_key("x-request-id"));
    let mut applied = HeaderMap::new();
    replay.apply_to_headers(&mut applied, Some("req-second"));
    assert_eq!(applied.get("x-request-id").unwrap(), "req-second");
    assert_eq!(applied.get("idempotency-replayed").unwrap(), "true");
    assert_eq!(applied.get("content-type").unwrap(), "application/json");
    assert!(!applied.contains_key("vary"));
    // The stored scope never contains the raw key.
    assert!(!format!("{:?}", replay.headers).contains("leaked-secret"));

    // Streaming SSE bytes (including split UTF-8 frames) are captured raw.
    let sse_body = json!({"model": "m", "stream": true, "messages": []});
    let sse_headers = headers(&[
        ("content-type", "text/event-stream"),
        ("cache-control", "no-cache"),
        ("x-accel-buffering", "no"),
        ("vary", "origin"),
    ]);
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "sse-1",
        &sse_body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head(200, &sse_headers));
    let first_chunk = "event: message\ndata: {\"text\":\"héllo\"}\n\n".as_bytes();
    let (left, right) = first_chunk.split_at(7);
    assert!(capture.record_chunk(left));
    assert!(capture.record_chunk(right));
    assert!(capture.record_chunk(b"data: [DONE]\n\n"));
    assert!(capture.finish());
    let replay = match store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "sse-1")]),
            &sse_body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.status_code, 200);
    assert_eq!(
        replay.headers.get("content-type"),
        Some("text/event-stream")
    );
    assert_eq!(replay.headers.get("x-accel-buffering"), Some("no"));
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
    assert_eq!(replay.headers.get("vary"), None);
    assert_eq!(
        replay.body,
        b"event: message\ndata: {\"text\":\"h\xc3\xa9llo\"}\n\ndata: [DONE]\n\n"
    );

    // Terminal errors are cached with their representation headers; retry-after
    // stays request-current and is never replayed.
    let error_body = json!({"model": "m", "messages": []});
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/messages",
        "error-1",
        &error_body,
        "anonymous",
    )
    .await;
    let error_headers = headers(&[
        ("content-type", "application/json"),
        ("retry-after", "7"),
        ("cache-control", "no-store"),
    ]);
    assert!(capture.record_head(429, &error_headers));
    assert!(capture.record_chunk(b"{\"error\":{\"code\":\"rate_limit_exceeded\"}}"));
    assert!(capture.finish());
    let replay = match store
        .handle(
            "POST",
            Some("/v1/messages"),
            &headers(&[("idempotency-key", "error-1")]),
            &error_body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.status_code, 429);
    assert_eq!(replay.headers.get("retry-after"), None);
    assert_eq!(replay.headers.get("cache-control"), Some("no-store"));
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
    assert_eq!(
        replay.body,
        b"{\"error\":{\"code\":\"rate_limit_exceeded\"}}"
    );

    // Empty bodies replay as empty bytes.
    let empty_body = json!({"model": "m", "prompt": "hello"});
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/completions",
        "empty-1",
        &empty_body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        204,
        &IdempotencyHeaders::from_pairs([("cache-control", "no-store")])
    ));
    assert!(capture.finish());
    let replay = match store
        .handle(
            "POST",
            Some("/v1/completions"),
            &headers(&[("idempotency-key", "empty-1")]),
            &empty_body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.status_code, 204);
    assert!(replay.body.is_empty());
    assert_eq!(replay.headers.get("cache-control"), Some("no-store"));
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
}

#[tokio::test]
async fn idempotency_scopes_by_caller_route_and_body_hash() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "shared",
        &body,
        "key:aaaaaaaaaaaaaaaa",
    )
    .await;
    finish_json(&capture, 200, b"first");

    // Same key, same body, different caller: separate scope, executes anew.
    let other = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "shared",
        &body,
        "key:bbbbbbbbbbbbbbbb",
    )
    .await;
    let IdempotencyDecision::Capture(capture) = other else {
        panic!("other caller should capture, got {other:?}");
    };
    finish_json(&capture, 200, b"second");

    // Same key/body on another route: separate scope.
    let other_route = handle_decision(
        &store,
        "POST",
        "/v1/messages",
        "shared",
        &body,
        "key:aaaaaaaaaaaaaaaa",
    )
    .await;
    let IdempotencyDecision::Capture(capture) = other_route else {
        panic!("other route should capture, got {other_route:?}");
    };
    finish_json(&capture, 200, b"third");

    // Key order and 1 vs 1.0 do not change the hash; nested values do.
    let equivalent =
        json!({"messages": [{"content": "hello", "role": "user"}], "model": "m", "extra": 1.0});
    let original =
        json!({"model": "m", "messages": [{"role": "user", "content": "hello"}], "extra": 1});
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "stable",
        &original,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"stable");
    let replay = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "stable",
        &equivalent,
        "anonymous",
    )
    .await;
    assert!(matches!(replay, IdempotencyDecision::Replay(_)));
    let different =
        json!({"model": "m", "messages": [{"role": "user", "content": "different"}], "extra": 1});
    let conflict = store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "stable")]),
            &different,
            "anonymous",
        )
        .await
        .expect_err("conflict");
    assert_eq!(conflict.status, 409);
    assert_eq!(conflict.kind, ErrorKind::InvalidRequestError);
    assert_eq!(conflict.code, "idempotency_key_reused");
    assert_eq!(conflict.param.as_deref(), Some("Idempotency-Key"));
    assert_eq!(
        conflict.message,
        "This Idempotency-Key was already used with a different request body."
    );
}

#[tokio::test]
async fn idempotency_expires_entries_and_bounds_entry_count_and_bytes() {
    let (now, clock) = fixed_clock(10_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        ttl_ms: Some(1_000),
        max_entries: Some(1),
        now: Some(clock),
        ..Default::default()
    });
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "one",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"one");
    assert_eq!(store.size(), 1);
    // A second completed key evicts the first completed entry.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "two",
        &body,
        "anonymous",
    )
    .await;
    assert_eq!(store.size(), 1, "pending entry replaced the done one");
    finish_json(&capture, 200, b"two");
    assert_eq!(store.size(), 1);
    let decision = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "one",
        &body,
        "anonymous",
    )
    .await;
    assert!(
        matches!(decision, IdempotencyDecision::Capture(_)),
        "evicted key executes again"
    );
    drop(decision);
    // Pending entries count toward the cap too: a second pending request is not
    // captured when there is no capacity (it executes without caching).
    let pending = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "pending",
        &body,
        "anonymous",
    )
    .await;
    let decision = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "another",
        &body,
        "anonymous",
    )
    .await;
    assert!(matches!(decision, IdempotencyDecision::Uncached));
    assert_eq!(store.size(), 1);
    pending.abort();
    assert_eq!(store.size(), 0);
    // TTL: at the exact expiry instant the entry is gone.
    let (now2, clock2) = fixed_clock(50_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        ttl_ms: Some(1_000),
        now: Some(clock2),
        ..Default::default()
    });
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "ttl",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"ttl");
    now2.store(50_999, Ordering::SeqCst);
    assert_eq!(store.size(), 1);
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "ttl",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Replay(_)
    ));
    now2.store(51_000, Ordering::SeqCst);
    assert_eq!(store.size(), 0);
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "ttl",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Capture(_)
    ));
    let _ = now;

    // Per-response byte cap: an oversized response releases the key and is not
    // replayable; the next request executes normally.
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        max_bytes: Some(4),
        max_total_bytes: Some(64),
        ..Default::default()
    });
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "big",
        &body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head(200, &headers(&[("content-type", "application/json")])));
    assert!(capture.record_chunk(b"1234"));
    assert!(!capture.record_chunk(b"5"), "oversize stops recording");
    assert!(!capture.finish(), "oversize is not cached");
    assert_eq!(store.size(), 0);
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "big",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Capture(_)
    ));

    // Total byte cap: pending capture crossing the global budget releases only
    // itself; completed entries stay replayable. The cap also triggers eviction
    // of completed entries once totalBytes >= maxTotalBytes.
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        max_bytes: Some(100),
        max_total_bytes: Some(8),
        ..Default::default()
    });
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "first",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"12345");
    assert_eq!(store.size(), 1);
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "second",
        &body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head(200, &headers(&[("content-type", "application/json")])));
    assert!(
        !capture.record_chunk(b"12345"),
        "total byte cap releases the capture"
    );
    assert!(!capture.finish());
    assert_eq!(
        store.size(),
        1,
        "first entry survives the second's oversize"
    );
    let replay = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "first",
        &body,
        "anonymous",
    )
    .await;
    assert!(matches!(replay, IdempotencyDecision::Replay(_)));

    let (now3, clock3) = fixed_clock(100);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        max_entries: Some(10),
        max_bytes: Some(100),
        max_total_bytes: Some(8),
        now: Some(clock3),
        ..Default::default()
    });
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "first",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"12345678");
    assert_eq!(store.size(), 1);
    // totalBytes == maxTotalBytes: capacity requires evicting a done entry.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "second",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"x");
    assert_eq!(store.size(), 1, "old done entry evicted to make room");
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "first",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Capture(_)
    ));
    let _ = now3;
}

#[tokio::test]
async fn idempotency_deduplicates_pending_requests_and_releases_on_abandon_or_drop() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "concurrent",
        &body,
        "anonymous",
    )
    .await;
    let store2 = store.clone();
    let body2 = body.clone();
    let waiter = tokio::spawn(async move {
        handle_decision(
            &store2,
            "POST",
            "/v1/chat/completions",
            "concurrent",
            &body2,
            "anonymous",
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(
        !waiter.is_finished(),
        "duplicate waits for the pending owner"
    );
    finish_json(&capture, 200, b"deduped");
    let decision = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("waiter finishes")
        .expect("join");
    let IdempotencyDecision::Replay(replay) = decision else {
        panic!("expected replay after pending completes, got {decision:?}");
    };
    assert_eq!(replay.body, b"deduped");
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
    assert_eq!(store.size(), 1);

    // A conflicting body while pending is rejected immediately.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "pending-conflict",
        &body,
        "anonymous",
    )
    .await;
    let different = json!({"model": "m", "messages": [{"role": "user", "content": "different"}]});
    let error = store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "pending-conflict")]),
            &different,
            "anonymous",
        )
        .await
        .expect_err("conflict while pending");
    assert_eq!(error.status, 409);
    assert_eq!(error.code, "idempotency_key_reused");
    capture.abort();
    assert_eq!(store.size(), 1, "only the completed entry remains");

    // abandon() removes a pending capture (admission rejection), returns false
    // for done/missing/invalid/non-applicable requests, and the later finish of
    // the still-installed capture cannot cache the rejection body.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "abandon",
        &body,
        "anonymous",
    )
    .await;
    assert!(store.abandon(
        "POST",
        Some("/v1/chat/completions"),
        &headers(&[("idempotency-key", "abandon")]),
        "anonymous"
    ));
    assert_eq!(store.size(), 1);
    assert!(!capture.record_head(429, &headers(&[("content-type", "application/json")])));
    assert!(!capture.record_chunk(b"{\"error\":\"budget\"}"));
    assert!(!capture.finish());
    assert_eq!(store.size(), 1);
    assert!(!store.abandon(
        "POST",
        Some("/v1/chat/completions"),
        &headers(&[("idempotency-key", "abandon")]),
        "anonymous"
    ));
    assert!(!store.abandon(
        "POST",
        Some("/v1/chat/completions"),
        &headers(&[("idempotency-key", "concurrent")]),
        "anonymous"
    ));
    assert!(!store.abandon(
        "POST",
        Some("/v1/models"),
        &headers(&[("idempotency-key", "abandon")]),
        "anonymous"
    ));
    assert!(!store.abandon(
        "POST",
        Some("/v1/chat/completions"),
        &headers(&[("idempotency-key", "bad key!")]),
        "anonymous"
    ));
    assert!(!store.abandon(
        "POST",
        Some("/v1/chat/completions"),
        &headers(&[]),
        "anonymous"
    ));
    // A retry after abandonment executes as a new owner.
    let retried = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "abandon",
        &body,
        "anonymous",
    )
    .await;
    let IdempotencyDecision::Capture(capture) = retried else {
        panic!("abandoned key should capture again, got {retried:?}");
    };
    finish_json(&capture, 200, b"retried");
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "abandon",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Replay(_)
    ));

    // Dropping a capture without finish (client disconnect) releases the key.
    let dropped = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "disconnect",
        &body,
        "anonymous",
    )
    .await;
    assert!(dropped.record_head(200, &headers(&[("content-type", "text/event-stream")])));
    assert!(dropped.record_chunk(b"partial"));
    drop(dropped);
    assert_eq!(
        store.size(),
        2,
        "completed entries remain, pending released"
    );
    let retried = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "disconnect",
        &body,
        "anonymous",
    )
    .await;
    let IdempotencyDecision::Capture(capture) = retried else {
        panic!("disconnected key should capture again, got {retried:?}");
    };
    finish_json(&capture, 200, b"fresh");
    assert!(matches!(
        handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "disconnect",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Replay(_)
    ));
}

#[tokio::test]
async fn idempotency_cancelable_waiter_resolves_when_cancelled() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "cancel-wait",
        &body,
        "anonymous",
    )
    .await;
    let cancel = CancelToken::new();
    let waiter_cancel = cancel.clone();
    let waiter_store = store.clone();
    let waiter_body = body.clone();
    let waiter = tokio::spawn(async move {
        waiter_store
            .handle_with_cancel(
                "POST",
                Some("/v1/chat/completions"),
                &headers(&[("idempotency-key", "cancel-wait")]),
                &waiter_body,
                "anonymous",
                Some(&waiter_cancel),
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(
        !waiter.is_finished(),
        "duplicate waiter must still be waiting for the owner"
    );
    cancel.cancel();
    let error = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("cancelled waiter resolves promptly")
        .expect("waiter task")
        .expect_err("cancelled waiter aborts");
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    // The original owner is unaffected; its completion still caches the entry.
    finish_json(&capture, 200, b"after-cancel");
    let IdempotencyDecision::Replay(replay) = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "cancel-wait",
        &body,
        "anonymous",
    )
    .await
    else {
        panic!("owner completion should still replay after a waiter cancelled");
    };
    assert_eq!(replay.body, b"after-cancel");
}

#[tokio::test]
async fn idempotency_waiter_resolves_on_connection_lifecycle_disconnect() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "lifecycle-cancel",
        &body,
        "anonymous",
    )
    .await;
    let lifecycle = ConnectionLifecycle::new();
    let cancel = lifecycle.close_token();
    let waiter_store = store.clone();
    let waiter_body = body.clone();
    let waiter = tokio::spawn(async move {
        waiter_store
            .handle_with_cancel(
                "POST",
                Some("/v1/chat/completions"),
                &headers(&[("idempotency-key", "lifecycle-cancel")]),
                &waiter_body,
                "anonymous",
                Some(&cancel),
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert!(!waiter.is_finished());
    lifecycle.emit_transport_close();
    let error = tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("waiter resolves on transport close")
        .expect("waiter task")
        .expect_err("disconnected waiter aborts");
    assert_eq!(error.status, 499);
    assert_eq!(error.code, "timeout_error");
    capture.abort();
}

async fn race_for_owner(
    store: IdempotencyStore,
    key: &'static str,
    body: Value,
    barrier: Arc<tokio::sync::Barrier>,
) -> bool {
    barrier.wait().await;
    match handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        key,
        &body,
        "anonymous",
    )
    .await
    {
        IdempotencyDecision::Capture(capture) => {
            assert!(capture.record_head_ordered(
                200,
                &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
            ));
            assert!(capture.record_chunk(b"owner-body"));
            assert!(capture.finish());
            true
        }
        IdempotencyDecision::Replay(replay) => {
            assert_eq!(replay.body, b"owner-body");
            false
        }
        other => panic!("unexpected idempotency race outcome: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn idempotency_concurrent_first_owners_allow_exactly_one_execution() {
    const TASKS: usize = 16;
    const ROUNDS: usize = 64;
    let body = json_body();
    for round in 0..ROUNDS {
        let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
        let barrier = Arc::new(tokio::sync::Barrier::new(TASKS));
        let mut tasks = Vec::with_capacity(TASKS);
        for _ in 0..TASKS {
            tasks.push(tokio::spawn(race_for_owner(
                store.clone(),
                "concurrent-first",
                body.clone(),
                Arc::clone(&barrier),
            )));
        }
        let mut owners = 0usize;
        for task in tasks {
            if task.await.expect("race task") {
                owners += 1;
            }
        }
        assert_eq!(owners, 1, "round {round}: exactly one owner may execute");
        assert_eq!(
            store.size(),
            1,
            "round {round}: duplicate entries must not be inserted"
        );
        match handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "concurrent-first",
            &body,
            "anonymous",
        )
        .await
        {
            IdempotencyDecision::Replay(replay) => assert_eq!(replay.body, b"owner-body"),
            other => panic!("round {round}: expected replay after race, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn idempotency_abandon_wake_race_allows_exactly_one_new_owner() {
    const WAITERS: usize = 16;
    const ROUNDS: usize = 32;
    let body = json_body();
    for round in 0..ROUNDS {
        let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
        let owner = handle_capture(
            &store,
            "POST",
            "/v1/chat/completions",
            "abandon-wake",
            &body,
            "anonymous",
        )
        .await;
        let barrier = Arc::new(tokio::sync::Barrier::new(WAITERS));
        let mut tasks = Vec::with_capacity(WAITERS);
        for _ in 0..WAITERS {
            tasks.push(tokio::spawn(race_for_owner(
                store.clone(),
                "abandon-wake",
                body.clone(),
                Arc::clone(&barrier),
            )));
        }
        // Let every waiter observe the pending owner and block on its signal.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        owner.abort();
        let mut owners = 0usize;
        for task in tasks {
            let result = tokio::time::timeout(std::time::Duration::from_secs(5), task)
                .await
                .unwrap_or_else(|_| panic!("round {round}: waiter did not finish"))
                .expect("race task");
            if result {
                owners += 1;
            }
        }
        assert_eq!(
            owners, 1,
            "round {round}: exactly one waiter may become the new owner"
        );
        assert_eq!(
            store.size(),
            1,
            "round {round}: the wake race must not duplicate entries"
        );
        match handle_decision(
            &store,
            "POST",
            "/v1/chat/completions",
            "abandon-wake",
            &body,
            "anonymous",
        )
        .await
        {
            IdempotencyDecision::Replay(replay) => assert_eq!(replay.body, b"owner-body"),
            other => panic!("round {round}: expected replay after wake, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn idempotency_debug_output_redacts_bodies_headers_and_scopes() {
    let store = IdempotencyStore::new(IdempotencyStoreOptions::default());
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "secret-key",
        &body,
        "anonymous",
    )
    .await;
    let capture_debug = format!("{capture:?}");
    assert!(!capture_debug.contains("secret-key"));
    assert!(!capture_debug.contains("anonymous"));
    assert!(!capture_debug.contains("SECRET_BODY"));
    assert!(!capture_debug.contains("application/secret-type"));
    assert!(capture.record_head(
        200,
        &headers(&[("content-type", "application/secret-type")])
    ));
    assert!(capture.record_chunk(b"SECRET_BODY"));
    assert!(capture.finish());
    let decision = handle_decision(
        &store,
        "POST",
        "/v1/chat/completions",
        "secret-key",
        &body,
        "anonymous",
    )
    .await;
    let IdempotencyDecision::Replay(replay) = &decision else {
        panic!("expected replay, got {decision:?}");
    };
    assert_eq!(replay.body, b"SECRET_BODY");
    let replay_debug = format!("{replay:?}");
    assert!(!replay_debug.contains("SECRET_BODY"));
    assert!(!replay_debug.contains("application/secret-type"));
    assert!(!replay_debug.contains("secret-key"));
    assert!(replay_debug.contains("status_code: 200"));
    let decision_debug = format!("{decision:?}");
    assert!(!decision_debug.contains("SECRET_BODY"));
    assert!(!decision_debug.contains("application/secret-type"));
}

#[tokio::test]
async fn idempotency_persists_completed_entries_as_bounded_atomic_jsonl() {
    let dir = tempdir().expect("tempdir");
    let file = dir.path().join("nested").join("idempotency.jsonl");
    let (now, clock) = fixed_clock(1_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        ttl_ms: Some(1_000),
        max_entries: Some(2),
        now: Some(clock.clone()),
        ..Default::default()
    });
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "one",
        &body,
        "anonymous",
    )
    .await;
    assert!(!file.exists(), "pending entries never reach disk");
    finish_json(&capture, 200, b"hello");
    assert!(store.flush_persistence());
    assert!(file.exists());
    let persisted = fs::read_to_string(&file).unwrap();
    assert!(!persisted.contains("Bearer"));
    assert_eq!(persisted.lines().count(), 1);
    assert_eq!(
        fs::read_dir(file.parent().unwrap())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .count(),
        0
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "persisted file is owner-only");
    }

    // Reload with a later clock; replay and conflict both work.
    now.store(1_010, Ordering::SeqCst);
    let reloaded = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        ttl_ms: Some(1_000),
        max_entries: Some(2),
        now: Some(clock.clone()),
        ..Default::default()
    });
    assert_eq!(reloaded.size(), 1);
    let replay = match reloaded
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "one")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.status_code, 200);
    assert_eq!(replay.body, b"hello");
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));
    let different = json!({"model": "m", "messages": []});
    assert_eq!(
        reloaded
            .handle(
                "POST",
                Some("/v1/chat/completions"),
                &headers(&[("idempotency-key", "one")]),
                &different,
                "anonymous"
            )
            .await
            .unwrap_err()
            .status,
        409
    );

    // Add "two"; both lines persisted. Add "three"; entry cap evicts "one" from
    // memory and disk.
    now.store(1_020, Ordering::SeqCst);
    let capture = handle_capture(
        &reloaded,
        "POST",
        "/v1/chat/completions",
        "two",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"world");
    assert!(reloaded.flush_persistence());
    assert_eq!(fs::read_to_string(&file).unwrap().lines().count(), 2);
    now.store(1_030, Ordering::SeqCst);
    let capture = handle_capture(
        &reloaded,
        "POST",
        "/v1/chat/completions",
        "three",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"again");
    assert!(reloaded.flush_persistence());
    let bounded = fs::read_to_string(&file).unwrap();
    let lines: Vec<&str> = bounded.lines().collect();
    assert_eq!(lines.len(), 2);
    assert!(!bounded.contains("one"));
    let after_eviction = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        ttl_ms: Some(1_000),
        max_entries: Some(2),
        now: Some(clock.clone()),
        ..Default::default()
    });
    assert_eq!(after_eviction.size(), 2);
    let replay = match after_eviction
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "two")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.body, b"world");
    assert!(matches!(
        handle_decision(
            &after_eviction,
            "POST",
            "/v1/chat/completions",
            "one",
            &body,
            "anonymous"
        )
        .await,
        IdempotencyDecision::Capture(_)
    ));
    assert!(after_eviction.flush_persistence());

    // TTL: a later store prunes and rewrites the file empty.
    now.store(6_000, Ordering::SeqCst);
    let expired = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        ttl_ms: Some(1_000),
        max_entries: Some(2),
        now: Some(clock.clone()),
        ..Default::default()
    });
    assert_eq!(expired.size(), 0);
    // Loading skips expired records; the next new owner rewrites the file empty
    // (pending entries themselves are never persisted).
    let pending = handle_capture(
        &expired,
        "POST",
        "/v1/chat/completions",
        "after-ttl",
        &body,
        "anonymous",
    )
    .await;
    assert!(expired.flush_persistence());
    assert_eq!(fs::read_to_string(&file).unwrap(), "");
    pending.abort();
}

#[tokio::test]
async fn idempotency_persists_only_completed_entries_and_keeps_safe_headers() {
    let dir = tempdir().expect("tempdir");
    let file = dir.path().join("idempotency.jsonl");
    let (now, clock) = fixed_clock(100);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        max_bytes: Some(16),
        max_total_bytes: Some(64),
        now: Some(clock.clone()),
        ..Default::default()
    });
    let body = json_body();

    // Pending + dropped capture never persists.
    {
        let pending = handle_capture(
            &store,
            "POST",
            "/v1/chat/completions",
            "pending",
            &body,
            "anonymous",
        )
        .await;
        assert!(!file.exists());
        drop(pending);
        assert_eq!(store.size(), 0);
        assert!(!file.exists());
    }
    // Oversized response never persists.
    let big = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "big",
        &body,
        "anonymous",
    )
    .await;
    assert!(big.record_head(200, &headers(&[("content-type", "application/json")])));
    assert!(!big.record_chunk(&[b'x'; 100]));
    assert!(!big.finish());
    assert_eq!(store.size(), 0);
    assert!(!file.exists());
    // A response exactly at the byte cap is cached.
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "ok",
        &body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        200,
        &IdempotencyHeaders::from_pairs([
            ("authorization", "Bearer leaked-secret"),
            ("x-request-id", "req-original"),
            ("content-type", "application/json"),
            ("retry-after", "5"),
            ("content-type", "application/octet-stream"),
        ])
    ));
    assert!(capture.record_chunk(b"tiny"));
    assert!(capture.finish());
    assert!(store.flush_persistence());
    let persisted = fs::read_to_string(&file).unwrap();
    assert!(!persisted.contains("leaked-secret"));
    assert!(!persisted.contains("req-original"));
    assert!(!persisted.contains("retry-after"));
    assert!(persisted.contains("\"content-type\":\"application/octet-stream\""));
    let reloaded = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        max_bytes: Some(16),
        max_total_bytes: Some(64),
        now: Some(clock),
        ..Default::default()
    });
    assert_eq!(reloaded.size(), 1);
    let replay = match reloaded
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "ok")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.headers.get("authorization"), None);
    assert_eq!(replay.headers.get("x-request-id"), None);
    assert_eq!(replay.headers.get("retry-after"), None);
    assert_eq!(
        replay.headers.get("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(replay.body, b"tiny");

    // Corrupt lines and invalid records are ignored; array header values survive.
    let raw = fs::read_to_string(&file).unwrap();
    let mut line: Value = serde_json::from_str(raw.lines().next().unwrap()).unwrap();
    line["headers"] = json!({"content-type": ["application/json", "application/problem+json"], "x-request-id": "drop"});
    line["scope"] = json!("anonymous\u{0}/v1/responses\u{0}array");
    line["bodyBase64"] = json!("aGVsbG8=");
    line["expiresAt"] = json!(10_000);
    fs::write(
        &file,
        format!(
            "{}\nnot-json\n{}\n{}\n",
            serde_json::to_string(&line).unwrap(),
            "{\"scope\":\"bad\"}",
            "[]"
        ),
    )
    .unwrap();
    let corrupt_bytes = fs::read(&file).unwrap();
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = logs.clone();
    let logger = Logger::with_sink(&base_config(), move |line| {
        captured
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    let loaded = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        now: Some(Arc::new(|| 500)),
        logger: Some(logger),
        ..Default::default()
    });
    assert_eq!(loaded.size(), 1);
    let replay = match loaded
        .handle(
            "POST",
            Some("/v1/responses"),
            &headers(&[("idempotency-key", "array")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.headers.get("content-type"), Some("application/json"));
    let map = replay.headers.to_header_map();
    let values: Vec<&str> = map
        .get_all("content-type")
        .iter()
        .map(|value| value.to_str().unwrap())
        .collect();
    assert_eq!(values, vec!["application/json", "application/problem+json"]);
    assert_eq!(replay.body, b"hello");
    // Persistence is locked by the unreadable records: memory keeps working
    // but the original file bytes are never overwritten.
    let capture = handle_capture(
        &loaded,
        "POST",
        "/v1/chat/completions",
        "after-lock",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"new");
    assert!(loaded.flush_persistence());
    assert_eq!(loaded.size(), 2);
    assert_eq!(fs::read(&file).unwrap(), corrupt_bytes);
    let logged = logs.lock().unwrap().join("\n");
    assert!(logged.contains("invalid or unknown records"));
    assert!(logged.contains("preserving it and disabling persistence"));
    let _ = now;
}

#[tokio::test]
async fn idempotency_tail_starting_on_a_complete_invalid_line_locks_persistence() {
    let dir = tempdir().expect("tempdir");
    let file = dir.path().join("idempotency.jsonl");
    let original = b"valid\nnot-json\n";
    fs::write(&file, original).expect("write idempotency file");
    let (_, clock) = fixed_clock(1_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        max_file_bytes: Some(b"not-json\n".len()),
        now: Some(clock),
        ..Default::default()
    });
    assert_eq!(store.size(), 0);
    let body = json!({"tail": "boundary-body"});
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "tail-boundary",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"new");
    assert!(store.flush_persistence());
    assert_eq!(
        fs::read(&file).expect("idempotency file"),
        original,
        "a complete invalid first tail line must lock persistence"
    );
}

#[tokio::test]
async fn idempotency_read_errors_lock_persistence_and_preserve_the_path() {
    let dir = tempdir().expect("tempdir");
    let target = dir.path().join("idempotency-dir");
    fs::create_dir(&target).expect("create directory at persist path");
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = logs.clone();
    let logger = Logger::with_sink(&base_config(), move |line| {
        captured
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(line.to_string());
    });
    let (_, clock) = fixed_clock(1_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(target.clone()),
        now: Some(clock),
        logger: Some(logger),
        ..Default::default()
    });
    let body = json_body();
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "in-memory",
        &body,
        "anonymous",
    )
    .await;
    finish_json(&capture, 200, b"still works");
    assert_eq!(store.size(), 1);
    let replay = match store
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "in-memory")]),
            &body,
            "anonymous",
        )
        .await
        .unwrap()
    {
        IdempotencyDecision::Replay(replay) => replay,
        other => panic!("expected replay, got {other:?}"),
    };
    assert_eq!(replay.body, b"still works");
    assert!(target.is_dir(), "read error must not replace the path");
    let logged = logs.lock().unwrap().join("\n");
    assert!(logged.contains("could not read idempotency store file"));
    assert!(logged.contains("preserving it and disabling persistence"));
}

#[tokio::test]
async fn idempotency_body_hash_matches_node_for_unicode_controls_and_numbers() {
    // Generated by the real Node IdempotencyStore with the same parsed body:
    // unsorted keys, integer-index keys, an astral key, controls, quotes,
    // backslash, slash, -0, 1e21, 1e-7 and a large integer rounded by JS.
    let expected = "5aa6c58e5b2ffa5eeeef5ab3b6dd8ca1124e33971e85a179f3b24e06b3cb7178";
    let body: Value = serde_json::from_str(
        r#"{"1":"one","2":"two","z":"héllo\u0001\"\\/","a":[1,0,1e+21,1e-7,0.000001,12345678901234567000],"m":{"b":true,"a":null,"é":"😀"},"😀":"astral"}"#,
    )
    .expect("body");
    let dir = tempdir().expect("tempdir");
    let file = dir.path().join("idempotency.jsonl");
    let (_, clock) = fixed_clock(1_000);
    let store = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(file.clone()),
        now: Some(clock),
        ..Default::default()
    });
    let capture = handle_capture(
        &store,
        "POST",
        "/v1/chat/completions",
        "hash-test",
        &body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        200,
        &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
    ));
    assert!(capture.record_chunk(b"ok"));
    assert!(capture.finish());
    assert!(store.flush_persistence());
    let line: Value = serde_json::from_str(fs::read_to_string(&file).unwrap().trim()).unwrap();
    assert_eq!(line["bodyHash"], expected);
}

#[tokio::test]
async fn idempotency_persists_newest_entries_within_the_file_cap() {
    let dir = tempdir().expect("tempdir");
    let generous = dir.path().join("generous.jsonl");
    let (_, clock) = fixed_clock(1_000);
    let body = json_body();
    let full = write_persisted_trio(generous, clock.clone(), None, &body).await;
    let lines: Vec<&str> = full.lines().collect();
    assert_eq!(lines.len(), 3);
    let cap = lines[1].len() + 1 + lines[2].len() + 1;
    let capped_path = dir.path().join("capped.jsonl");
    let capped = write_persisted_trio(capped_path, clock, Some(cap), &body).await;
    let expected = format!("{}\n{}\n", lines[1], lines[2]);
    assert_eq!(
        capped, expected,
        "newest records that fit the file cap are kept"
    );
}

#[tokio::test]
async fn idempotency_fixture_round_trips_node_v1_records_byte_for_byte() {
    let fixture = include_str!("fixtures/idempotency-v1.jsonl");
    let fixed_now = 1_700_000_000_000i64;
    let (_, clock) = fixed_clock(fixed_now);
    let dir = tempdir().expect("tempdir");
    let loaded_path = dir.path().join("loaded.jsonl");
    fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/idempotency-v1.jsonl"),
        &loaded_path,
    )
    .unwrap();

    let chat = json!({"model":"m","messages":[{"role":"user","content":"hello"}]});
    let messages = json!({"model":"m","max_tokens":8,"stream":true,"messages":[{"role":"user","content":"hello"}]});
    let error_body = json!({"model":"m","messages":[]});
    let completion = json!({"model":"m","prompt":"hello"});
    let fixture_key = credential_fingerprint("fixture-key");

    // Read path: every Node record loads and replays with its representation
    // headers and status; filtered request headers never return.
    let loaded = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(loaded_path.clone()),
        now: Some(clock.clone()),
        ..Default::default()
    });
    assert_eq!(loaded.size(), 4);
    let replay = replay_of(
        &loaded,
        "/v1/chat/completions",
        "fixture-json",
        chat.clone(),
        "anonymous".to_string(),
    )
    .await;
    assert_eq!(replay.status_code, 200);
    assert_eq!(replay.body, b"{\"id\":\"first\",\"ok\":true}");
    assert_eq!(replay.headers.get("content-type"), Some("application/json"));
    assert_eq!(replay.headers.get("cache-control"), Some("no-cache"));
    assert_eq!(replay.headers.get("x-accel-buffering"), Some("no"));
    assert_eq!(replay.headers.get("vary"), None);
    assert_eq!(replay.headers.get("x-request-id"), None);
    assert_eq!(replay.headers.get("retry-after"), None);
    assert_eq!(replay.headers.get("idempotency-replayed"), Some("true"));

    let replay = replay_of(
        &loaded,
        "/v1/messages",
        "fixture-sse",
        messages.clone(),
        fixture_key.clone(),
    )
    .await;
    assert_eq!(replay.status_code, 200);
    assert_eq!(
        replay.headers.get("content-type"),
        Some("text/event-stream")
    );
    assert_eq!(
        String::from_utf8(replay.body).unwrap(),
        "event: message_start\ndata: {\"type\":\"message_start\"}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
    );
    let replay = replay_of(
        &loaded,
        "/v1/chat/completions",
        "fixture-error",
        error_body.clone(),
        "anonymous".to_string(),
    )
    .await;
    assert_eq!(replay.status_code, 429);
    assert_eq!(replay.headers.get("retry-after"), None);
    assert_eq!(replay.headers.get("cache-control"), Some("no-store"));
    let replay = replay_of(
        &loaded,
        "/v1/completions",
        "fixture-empty",
        completion.clone(),
        "anonymous".to_string(),
    )
    .await;
    assert_eq!(replay.status_code, 204);
    assert!(replay.body.is_empty());
    assert_eq!(replay.headers.get("cache-control"), Some("no-store"));
    // Same key with a different caller is a new scope, not a conflict.
    let other = loaded
        .handle(
            "POST",
            Some("/v1/messages"),
            &headers(&[("idempotency-key", "fixture-sse")]),
            &messages,
            "anonymous",
        )
        .await
        .unwrap();
    assert!(matches!(other, IdempotencyDecision::Capture(_)));
    // Conflict still detects a different body for a loaded record.
    let conflict = loaded
        .handle(
            "POST",
            Some("/v1/chat/completions"),
            &headers(&[("idempotency-key", "fixture-json")]),
            &json!({"model":"m","messages":[]}),
            "anonymous",
        )
        .await
        .unwrap_err();
    assert_eq!(conflict.status, 409);

    // Expired records are pruned on load; size() rewrites the persisted file empty.
    let expired_path = dir.path().join("expired.jsonl");
    fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/idempotency-v1.jsonl"),
        &expired_path,
    )
    .unwrap();
    let expired = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(expired_path.clone()),
        now: Some(Arc::new(|| 1_700_000_600_000)),
        ..Default::default()
    });
    assert_eq!(expired.size(), 0);
    let pending = handle_capture(
        &expired,
        "POST",
        "/v1/chat/completions",
        "after-expiry",
        &chat,
        "anonymous",
    )
    .await;
    assert!(expired.flush_persistence());
    assert_eq!(fs::read_to_string(&expired_path).unwrap(), "");
    pending.abort();

    // Write path: reproducing the same four captures with the Rust store yields
    // the Node oracle file byte-for-byte (same key order, headers and expiry).
    let written_path = dir.path().join("written.jsonl");
    let written = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(written_path.clone()),
        now: Some(clock),
        ..Default::default()
    });
    let capture = handle_capture(
        &written,
        "POST",
        "/v1/chat/completions",
        "fixture-json",
        &chat,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        200,
        &IdempotencyHeaders::from_pairs([
            ("content-type", "application/json"),
            ("cache-control", "no-cache"),
            ("vary", "origin"),
            ("x-request-id", "req-original"),
            ("access-control-allow-origin", "https://old.example"),
            ("retry-after", "3"),
            ("x-accel-buffering", "no"),
        ])
    ));
    assert!(capture.record_chunk(b"{\"id\":\"first\",\"ok\":true}"));
    assert!(capture.finish());

    let capture = handle_capture(
        &written,
        "POST",
        "/v1/messages",
        "fixture-sse",
        &messages,
        &fixture_key,
    )
    .await;
    assert!(capture.record_head_ordered(
        200,
        &IdempotencyHeaders::from_pairs([
            ("content-type", "text/event-stream"),
            ("cache-control", "no-cache"),
            ("x-accel-buffering", "no"),
            ("vary", "origin"),
        ])
    ));
    assert!(capture.record_chunk(b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n"));
    assert!(capture.record_chunk(b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"));
    assert!(capture.finish());

    let capture = handle_capture(
        &written,
        "POST",
        "/v1/chat/completions",
        "fixture-error",
        &error_body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        429,
        &IdempotencyHeaders::from_pairs([
            ("content-type", "application/json"),
            ("retry-after", "7"),
            ("cache-control", "no-store"),
        ])
    ));
    assert!(capture.record_chunk(b"{\"error\":{\"code\":\"rate_limit_exceeded\"}}"));
    assert!(capture.finish());

    let capture = handle_capture(
        &written,
        "POST",
        "/v1/completions",
        "fixture-empty",
        &completion,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        204,
        &IdempotencyHeaders::from_pairs([("cache-control", "no-store")])
    ));
    assert!(capture.finish());

    assert!(written.flush_persistence());
    let produced = fs::read_to_string(&written_path).unwrap();
    assert_eq!(
        produced, fixture,
        "Rust write is byte-compatible with Node v1"
    );

    // Loading Node's file and appending one record keeps the first four lines
    // byte-identical (loaded header order and expiry survive).
    let appended_path = dir.path().join("appended.jsonl");
    fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/idempotency-v1.jsonl"),
        &appended_path,
    )
    .unwrap();
    let appended = IdempotencyStore::new(IdempotencyStoreOptions {
        persist_path: Some(appended_path.clone()),
        now: Some(fixed_clock(fixed_now + 500).1),
        ..Default::default()
    });
    let extra_body = json!({"model":"m","input":"hello"});
    let capture = handle_capture(
        &appended,
        "POST",
        "/v1/responses",
        "fixture-append",
        &extra_body,
        "anonymous",
    )
    .await;
    assert!(capture.record_head_ordered(
        200,
        &IdempotencyHeaders::from_pairs([("content-type", "application/json")])
    ));
    assert!(capture.record_chunk(b"{\"ok\":true}"));
    assert!(capture.finish());
    assert!(appended.flush_persistence());
    let appended_text = fs::read_to_string(&appended_path).unwrap();
    let fixture_lines: Vec<&str> = fixture.lines().collect();
    let appended_lines: Vec<&str> = appended_text.lines().collect();
    assert_eq!(appended_lines.len(), 5);
    assert_eq!(&appended_lines[..4], &fixture_lines[..]);
}

#[test]
fn read_only_admin_keys_can_read_but_not_mutate() {
    let mut config = base_config();
    api_keys(&mut config, &["tenant"]);
    config.admin_api_keys = vec!["full-admin".to_string()];
    config.admin_read_only_api_keys = vec!["read-admin".to_string()];
    let limiters = create_rate_limiters(&config, None);
    let read = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/admin/status"),
        "/admin/status",
        &bearer("read-admin"),
        "203.0.113.10",
    )
    .expect("read-only key can read");
    assert_eq!(read.fingerprint, credential_fingerprint("read-admin"));
    for (method, route) in [
        ("POST", "/admin/drain"),
        ("DELETE", "/admin/usage"),
        ("POST", "/admin/models/health/reset"),
    ] {
        let denied = require_api_key(
            &config,
            &limiters,
            method,
            Some(route),
            route,
            &bearer("read-admin"),
            "203.0.113.10",
        )
        .expect_err("read-only key cannot mutate");
        assert_eq!(denied.status, 403);
        assert_eq!(denied.kind, ErrorKind::PermissionError);
        assert_eq!(denied.code, "permission_error");
    }
    let full = require_api_key(
        &config,
        &limiters,
        "POST",
        Some("/admin/drain"),
        "/admin/drain",
        &bearer("full-admin"),
        "203.0.113.10",
    )
    .expect("full admin key mutates");
    assert_eq!(full.fingerprint, credential_fingerprint("full-admin"));
    let tenant = require_api_key(
        &config,
        &limiters,
        "GET",
        Some("/admin/status"),
        "/admin/status",
        &bearer("tenant"),
        "203.0.113.10",
    )
    .expect_err("tenant key cannot read admin");
    assert_eq!(tenant.status, 401);
}

#[test]
fn key_budget_windows_and_targeted_reset_control_admission() {
    let now = Arc::new(AtomicI64::new(1_000));
    let clock: UsageClock = Arc::new({
        let now = now.clone();
        move || now.load(Ordering::SeqCst)
    });
    let usage = UsageLedger::with_options(UsageLedgerOptions {
        now: Some(clock),
        ..UsageLedgerOptions::default()
    });
    let fp = credential_fingerprint("window-key");
    let mut config = base_config();
    policies(
        &mut config,
        &[(
            &fp,
            KeyPolicy {
                token_budget: Some(10),
                budget_window_ms: Some(1_000),
                ..Default::default()
            },
        )],
    );
    let tracker = KeyPolicyTracker::new();
    usage.record(
        UsageLedgerEntry::new(LedgerOutcome::Success, &fp, "openai.chat", "m")
            .with_usage(usage_of(10, 0, 0, 0, 0)),
    );
    assert!(tracker.admit(&config, &usage, &fp, Some("m")).is_err());
    now.store(2_001, Ordering::SeqCst);
    assert!(tracker.admit(&config, &usage, &fp, Some("m")).is_ok());
    now.store(2_100, Ordering::SeqCst);
    usage.record(
        UsageLedgerEntry::new(LedgerOutcome::Success, &fp, "openai.chat", "m")
            .with_usage(usage_of(10, 0, 0, 0, 0)),
    );
    assert!(tracker.admit(&config, &usage, &fp, Some("m")).is_err());
    assert_eq!(usage.reset_key_budget(&fp), 2);
    now.store(2_200, Ordering::SeqCst);
    assert!(tracker.admit(&config, &usage, &fp, Some("m")).is_ok());
}
