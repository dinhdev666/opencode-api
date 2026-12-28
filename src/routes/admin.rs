//! Operational admin endpoints (`/admin/*`).
//!
//! Every payload mirrors `src/routes/admin.ts`: effective configuration with
//! secrets redacted, upstream/event-stream diagnostics, sticky sessions, usage
//! and turn administration, drain/resume and the cooldown-protected operations.

#![allow(clippy::result_large_err)]

use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Path, RawQuery, Request, State};
use axum::http::HeaderMap;
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Extension, Router};
use serde_json::{json, Map, Value};

use super::{json_response, route_error_response};
use crate::auth::AuthOutcome;
use crate::config::Config;
use crate::context::{AppContext, RequestId};
use crate::errors::{ApiError, ApiErrorOptions, ErrorKind};
use crate::http::rate_limit::derived_burst;
use crate::logger::LogFields;
use crate::upstream::process::display_upstream_url;
use crate::upstream::sessions::session_hash_stats;
use crate::upstream::turns::TurnListFilter;
use crate::util::iso_timestamp;
use crate::version::{SERVICE_NAME, VERSION};

/// Per-server operational state: cooldown timestamps and in-flight guards.
///
/// The Node implementation keeps these in closures created inside
/// `buildServer(ctx)`; in Rust the server assembly inserts one `Arc<AdminState>`
/// extension per request instead of adding process-global state.
#[derive(Default)]
pub struct AdminState {
    inner: Mutex<AdminInner>,
}

#[derive(Default)]
struct AdminInner {
    last_restart_at: i64,
    last_event_reconnect_at: i64,
    restart_in_flight: bool,
    reconnect_in_flight: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdminOperation {
    Restart,
    Reconnect,
}

/// RAII guard for one cooldown-protected admin operation.
///
/// The in-flight latch is cleared on normal completion and also when the
/// handler future is cancelled or dropped, so a timed-out/disconnected request
/// cannot leave every later restart/reconnect stuck on 429.
pub struct AdminOperationGuard {
    admin: Arc<AdminState>,
    operation: AdminOperation,
    completed: bool,
}

impl std::fmt::Debug for AdminOperationGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AdminOperationGuard")
            .field("operation", &self.operation)
            .field("completed", &self.completed)
            .finish()
    }
}

impl AdminOperationGuard {
    /// Finish the operation: clear the latch and record the cooldown on success.
    pub fn complete(mut self, succeeded: bool) {
        self.finish(succeeded);
    }

    fn finish(&mut self, succeeded: bool) {
        if self.completed {
            return;
        }
        self.completed = true;
        let mut inner = self.admin.lock();
        match self.operation {
            AdminOperation::Restart => {
                inner.restart_in_flight = false;
                if succeeded {
                    inner.last_restart_at = system_now_ms();
                }
            }
            AdminOperation::Reconnect => {
                inner.reconnect_in_flight = false;
                if succeeded {
                    inner.last_event_reconnect_at = system_now_ms();
                }
            }
        }
    }
}

impl Drop for AdminOperationGuard {
    fn drop(&mut self) {
        self.finish(false);
    }
}

impl AdminState {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, AdminInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Admit one upstream restart or return the cooldown/in-flight rejection.
    pub fn begin_restart(
        self: &Arc<Self>,
        cooldown_ms: u64,
    ) -> Result<AdminOperationGuard, ApiError> {
        let mut inner = self.lock();
        assert_cooldown(
            inner.last_restart_at,
            cooldown_ms,
            "The upstream was restarted",
        )?;
        assert_not_in_flight(inner.restart_in_flight, "An upstream restart")?;
        inner.restart_in_flight = true;
        Ok(AdminOperationGuard {
            admin: Arc::clone(self),
            operation: AdminOperation::Restart,
            completed: false,
        })
    }

    /// Admit one event-stream reconnect or return the cooldown/in-flight rejection.
    pub fn begin_reconnect(
        self: &Arc<Self>,
        cooldown_ms: u64,
    ) -> Result<AdminOperationGuard, ApiError> {
        let mut inner = self.lock();
        assert_cooldown(
            inner.last_event_reconnect_at,
            cooldown_ms,
            "The event stream was reconnected",
        )?;
        assert_not_in_flight(inner.reconnect_in_flight, "An event-stream reconnect")?;
        inner.reconnect_in_flight = true;
        Ok(AdminOperationGuard {
            admin: Arc::clone(self),
            operation: AdminOperation::Reconnect,
            completed: false,
        })
    }
}

fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

fn iso_from_ms(ms: i64) -> String {
    if ms <= 0 {
        iso_timestamp(UNIX_EPOCH)
    } else {
        iso_timestamp(UNIX_EPOCH + std::time::Duration::from_millis(ms as u64))
    }
}

fn assert_cooldown(last_at: i64, cooldown_ms: u64, subject: &str) -> Result<(), ApiError> {
    let since = system_now_ms().saturating_sub(last_at);
    if cooldown_ms > 0 && last_at > 0 && since >= 0 && (since as u64) < cooldown_ms {
        let retry_after_ms = cooldown_ms - since as u64;
        let age_seconds = ((since as f64) / 1000.0).round() as i64;
        let retry_seconds = retry_after_ms.div_ceil(1000);
        return Err(ApiError::new(
            429,
            ErrorKind::RateLimitError,
            format!("{subject} {age_seconds}s ago; retry in {retry_seconds}s."),
            ApiErrorOptions {
                code: Some("rate_limit_exceeded".to_string()),
                retry_after_ms: Some(retry_after_ms),
                ..Default::default()
            },
        ));
    }
    Ok(())
}

fn assert_not_in_flight(in_flight: bool, subject: &str) -> Result<(), ApiError> {
    if !in_flight {
        return Ok(());
    }
    Err(ApiError::new(
        429,
        ErrorKind::RateLimitError,
        format!("{subject} is already in progress; retry when it completes."),
        ApiErrorOptions {
            code: Some("operation_in_progress".to_string()),
            retry_after_ms: Some(1_000),
            ..Default::default()
        },
    ))
}

fn drain_payload(ctx: &AppContext) -> Value {
    let state = ctx.drain.state();
    json!({
        "draining": state.draining,
        "since": if state.draining { state.since.map(iso_from_ms) } else { None },
    })
}

// ------------------------------------------------------------- query parsing ---

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16);
                let low = (bytes[index + 2] as char).to_digit(16);
                if let (Some(high), Some(low)) = (high, low) {
                    decoded.push(((high << 4) | low) as u8);
                    index += 3;
                } else {
                    decoded.push(bytes[index]);
                    index += 1;
                }
            }
            other => {
                decoded.push(other);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn query_values(raw: Option<&str>) -> Vec<(String, String)> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    let mut pairs = Vec::new();
    for part in raw.split('&') {
        if part.is_empty() {
            continue;
        }
        let (name, value) = match part.split_once('=') {
            Some((name, value)) => (name, value),
            None => (part, ""),
        };
        pairs.push((percent_decode(name), percent_decode(value)));
    }
    pairs
}

fn values_for<'a>(pairs: &'a [(String, String)], name: &str) -> Vec<&'a str> {
    pairs
        .iter()
        .filter(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
        .collect()
}

// ----------------------------------------------------------------- handlers ---

async fn status_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(_request_id): Extension<RequestId>,
) -> Response {
    let upstream = ctx.upstream.status();
    let catalog = ctx.models.cached();
    let now = system_now_ms();
    let config = &ctx.config;
    let mut upstream_value = serde_json::to_value(&upstream).unwrap_or_else(|_| json!({}));
    if let Some(object) = upstream_value.as_object_mut() {
        if !object.contains_key("binary") {
            object.insert("binary".to_string(), Value::Null);
        }
    }
    let models = match &catalog {
        Some(catalog) => json!({
            "cached": catalog.models.len(),
            "agents": catalog.agents.len(),
            "fetchedAt": iso_from_ms(catalog.fetched_at),
            "ageMs": (now - catalog.fetched_at).max(0),
        }),
        None => json!({
            "cached": 0,
            "agents": 0,
            "fetchedAt": null,
            "ageMs": null,
        }),
    };
    let sessions_entries = ctx.sessions.size().await;
    let serialised = session_hash_stats().serialised_characters();
    let drain = ctx.drain.state();
    let payload = json!({
        "service": SERVICE_NAME,
        "version": VERSION,
        "uptimeSeconds": super::health::uptime_seconds(),
        "draining": drain.draining,
        "drainingSince": if drain.draining { drain.since.map(iso_from_ms) } else { None },
        "config": {
            "workdir": config.workdir.to_string_lossy(),
            "defaultAgent": config.agent,
            "sessionCache": config.session_cache_enabled,
            "sessionTtlMs": config.session_ttl_ms,
            "allowLocalFiles": config.allow_local_files,
            "reasoningDefault": config.reasoning_default.as_str(),
            "exposeNativeTools": config.expose_native_tools,
        },
        "upstream": upstream_value,
        "models": models,
        "sessions": {
            "entries": sessions_entries,
            "serialisedCharacters": serialised,
        },
        "eventStream": {
            "started": ctx.events.started(),
            "connected": ctx.events.connected(),
            "reconnectDelayMs": ctx.events.reconnect_delay_ms(),
            "generation": ctx.events.generation(),
        },
    });
    json_response(200, &payload)
}

fn path_list(paths: &[std::path::PathBuf]) -> Vec<String> {
    paths
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect()
}

fn config_payload(config: &Config) -> Value {
    let aliases: Vec<String> = config
        .model_aliases
        .as_ref()
        .map(|aliases| aliases.keys().into_iter().map(str::to_string).collect())
        .unwrap_or_default();
    let fallbacks = config
        .model_fallbacks
        .as_ref()
        .and_then(|fallbacks| serde_json::to_value(fallbacks).ok())
        .unwrap_or_else(|| json!({}));
    let burst = if config.rate_limit_burst > 0 {
        config.rate_limit_burst
    } else {
        derived_burst(config.rate_limit_rpm)
    };
    let mut payload = Map::new();
    payload.insert("host".into(), json!(config.host));
    payload.insert("port".into(), json!(config.port));
    payload.insert("bodyLimitBytes".into(), json!(config.body_limit_bytes));
    payload.insert("bodyTimeoutMs".into(), json!(config.body_timeout_ms));
    payload.insert("drainMs".into(), json!(config.drain_ms));
    payload.insert(
        "trustProxy".into(),
        serde_json::to_value(&config.trust_proxy).unwrap_or(Value::Null),
    );
    payload.insert(
        "auth".into(),
        json!({
            "apiKeyCount": config.api_keys.len(),
            "adminKeyCount": config.admin_api_keys.len(),
            "keyPolicyCount": config.key_policies.as_ref().map(|policies| policies.len()).unwrap_or(0),
            "usingDefaultApiKey": config.using_default_api_key,
            "allowNoAuth": config.allow_no_auth,
            "metricsPublic": config.metrics_public,
            "metricsTokenConfigured": config.metrics_token.is_some(),
        }),
    );
    payload.insert(
        "rateLimit".into(),
        json!({
            "rpm": config.rate_limit_rpm,
            "burst": burst,
        }),
    );
    payload.insert("corsOrigins".into(), json!(config.cors_origins));
    payload.insert(
        "upstream".into(),
        json!({
            "url": config.upstream_url,
            "passwordConfigured": config.upstream_password.is_some(),
            "autostart": config.upstream_autostart,
            "binary": config.upstream_bin,
            "host": config.upstream_host,
            "port": config.upstream_port,
            "extraArgs": config.upstream_extra_args,
            "startTimeoutMs": config.upstream_start_timeout_ms,
            "requestTimeoutMs": config.upstream_request_timeout_ms,
            "maxResponseBytes": config.max_upstream_response_bytes,
            "firstTokenTimeoutMs": config.upstream_first_token_timeout_ms,
            "logMaxBytes": config.upstream_log_max_bytes,
            "restartCooldownMs": config.upstream_restart_cooldown_ms,
        }),
    );
    payload.insert(
        "agent".into(),
        json!({
            "name": config.agent,
            "workdir": config.workdir.to_string_lossy(),
            "maxSteps": config.agent_max_steps,
            "permissionRuleCount": config.agent_permissions.as_ref().map(Vec::len).unwrap_or(0),
        }),
    );
    payload.insert(
        "sessions".into(),
        json!({
            "dataDir": config.data_dir.to_string_lossy(),
            "cacheEnabled": config.session_cache_enabled,
            "ttlMs": config.session_ttl_ms,
            "maxEntries": config.session_max_entries,
            "persist": config.session_persist,
        }),
    );
    payload.insert(
        "models".into(),
        json!({
            "cacheTtlMs": config.model_cache_ttl_ms,
            "aliases": aliases,
            "fallbacks": fallbacks,
        }),
    );
    payload.insert(
        "media".into(),
        json!({
            "allowLocalFiles": config.allow_local_files,
            "allowedFileRoots": path_list(&config.allowed_file_roots),
            "allowRemoteMediaUrls": config.allow_remote_media_urls,
            "allowPrivateMediaUrls": config.allow_private_media_urls,
            "maxAttachmentBytes": config.max_attachment_bytes,
            "maxAttachments": config.max_attachments,
            "fetchTimeoutMs": config.media_fetch_timeout_ms,
        }),
    );
    payload.insert(
        "reasoning".into(),
        json!({
            "default": config.reasoning_default.as_str(),
            "field": config.reasoning_field.as_str(),
            "toolBridgeDenyNativeTools": config.tool_bridge_deny_native_tools,
            "exposeNativeTools": config.expose_native_tools,
            "nativeToolEventName": config.native_tool_event_name,
        }),
    );
    payload.insert("logLevel".into(), json!(config.log_level.as_str()));
    payload.insert("metricsEnabled".into(), json!(config.metrics_enabled));
    payload.insert("instanceId".into(), json!(config.instance_id));
    Value::Object(payload)
}

async fn config_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    json_response(200, &config_payload(&ctx.config))
}

async fn models_refresh_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
) -> Response {
    match ctx.models.catalog(true).await {
        Ok(catalog) => json_response(
            200,
            &json!({
                "refreshedAt": iso_from_ms(catalog.fetched_at),
                "models": catalog.models.len(),
                "providers": catalog.providers.iter().map(|provider| provider.id.clone()).collect::<Vec<_>>(),
                "agents": catalog.agents.iter().map(|agent| agent.id.clone()).collect::<Vec<_>>(),
            }),
        ),
        Err(error) => audited_route_error_response(
            &ctx,
            &request_id.0,
            "POST",
            "/admin/models/refresh",
            &headers,
            &error,
        ),
    }
}

async fn models_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let health = serde_json::to_value(ctx.models.health_snapshot()).unwrap_or_else(|_| json!({}));
    let cached = match ctx.models.cached() {
        Some(catalog) => serde_json::to_value(catalog).unwrap_or(Value::Null),
        None => Value::Null,
    };
    json_response(200, &json!({ "health": health, "cached": cached }))
}

async fn events_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let snapshot = serde_json::to_value(ctx.events.snapshot()).unwrap_or_else(|_| json!({}));
    json_response(200, &snapshot)
}

async fn sessions_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let count = ctx.sessions.size().await;
    let sessions: Vec<Value> = ctx
        .sessions
        .list()
        .await
        .into_iter()
        .map(|record| {
            json!({
                "key": record.key,
                "sessionId": record.session_id,
                "model": record.model,
                "agent": record.agent,
                "variant": record.variant,
                "deliveredCount": record.delivered_count,
                "reusedCount": record.reused_count,
                "busy": record.busy,
                "createdAt": iso_from_ms(record.created_at),
                "lastUsedAt": iso_from_ms(record.last_used_at),
            })
        })
        .collect();
    json_response(200, &json!({ "count": count, "sessions": sessions }))
}

async fn sessions_clear_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let cleared = ctx.sessions.clear().await;
    json_response(200, &json!({ "cleared": cleared }))
}

async fn session_delete_handler(
    State(ctx): State<Arc<AppContext>>,
    Path(key): Path<String>,
) -> Response {
    let existed = ctx.sessions.has(&key).await;
    if existed {
        ctx.sessions.invalidate(&key, "admin request", None).await;
    }
    json_response(
        200,
        &json!({ "key": key, "cleared": if existed { 1 } else { 0 } }),
    )
}

async fn upstream_restart_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(admin): Extension<Arc<AdminState>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
) -> Response {
    let cooldown_ms = ctx.config.upstream_restart_cooldown_ms;
    let operation = match admin.begin_restart(cooldown_ms) {
        Ok(operation) => operation,
        Err(error) => {
            return audited_route_error_response(
                &ctx,
                &request_id.0,
                "POST",
                "/admin/upstream/restart",
                &headers,
                &error,
            );
        }
    };
    ctx.upstream.invalidate("manual restart requested");
    ctx.upstream.stop().await;
    let result = ctx.upstream.resolve().await;
    match result {
        Ok(endpoint) => {
            operation.complete(true);
            json_response(
                200,
                &json!({
                    "url": display_upstream_url(Some(&endpoint.url)),
                    "source": serde_json::to_value(endpoint.source).unwrap_or(Value::Null),
                    "pid": endpoint.pid,
                }),
            )
        }
        Err(error) => {
            operation.complete(false);
            audited_route_error_response(
                &ctx,
                &request_id.0,
                "POST",
                "/admin/upstream/restart",
                &headers,
                &error,
            )
        }
    }
}

async fn events_reconnect_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(admin): Extension<Arc<AdminState>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
) -> Response {
    let cooldown_ms = ctx.config.upstream_restart_cooldown_ms;
    let operation = match admin.begin_reconnect(cooldown_ms) {
        Ok(operation) => operation,
        Err(error) => {
            return audited_route_error_response(
                &ctx,
                &request_id.0,
                "POST",
                "/admin/events/reconnect",
                &headers,
                &error,
            );
        }
    };
    let before = ctx.events.generation();
    ctx.events.stop().await;
    ctx.events.start();
    operation.complete(true);
    json_response(
        200,
        &json!({
            "reconnected": true,
            "generation": ctx.events.generation(),
            "previousGeneration": before,
        }),
    )
}

async fn drain_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    ctx.drain.drain();
    json_response(200, &drain_payload(&ctx))
}

async fn resume_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    ctx.drain.resume();
    json_response(200, &drain_payload(&ctx))
}

fn bad_request(message: &str, param: &str) -> ApiError {
    ApiError::bad_request(message)
        .with_code("invalid_request")
        .with_param(param)
}

async fn usage_get_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let pairs = query_values(raw.as_deref());
    let windows = values_for(&pairs, "windowMs");
    if windows.is_empty() {
        let snapshot = serde_json::to_value(ctx.usage.snapshot()).unwrap_or_else(|_| json!({}));
        return json_response(200, &snapshot);
    }
    let invalid = || {
        bad_request(
            "`windowMs` must be a positive whole number of milliseconds.",
            "windowMs",
        )
    };
    if windows.len() != 1 {
        let error = invalid();
        return route_error_response(&ctx, &request_id.0, "GET", "/admin/usage", &headers, &error);
    }
    let raw_value = windows[0];
    if raw_value.is_empty() || !raw_value.bytes().all(|byte| byte.is_ascii_digit()) {
        let error = invalid();
        return route_error_response(&ctx, &request_id.0, "GET", "/admin/usage", &headers, &error);
    }
    let parsed = raw_value.parse::<i128>().ok();
    let parsed = match parsed {
        Some(value) if value > 0 && value <= 9_007_199_254_740_991 => value as u64,
        _ => {
            let error = invalid();
            return route_error_response(
                &ctx,
                &request_id.0,
                "GET",
                "/admin/usage",
                &headers,
                &error,
            );
        }
    };
    let now = ctx.usage.now();
    let since_ms = now.saturating_sub(parsed as i64);
    let snapshot = ctx
        .usage
        .snapshot_window(crate::usage::UsageLedgerSnapshotOptions {
            since_ms: Some(since_ms),
            window_ms: Some(parsed),
        });
    json_response(
        200,
        &serde_json::to_value(snapshot).unwrap_or_else(|_| json!({})),
    )
}

async fn usage_delete_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let cleared = ctx.usage.reset_async().await;
    json_response(200, &json!({ "reset": true, "cleared": cleared }))
}

async fn usage_delete_key_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
    Path(key): Path<String>,
) -> Response {
    if key.trim().is_empty() {
        let error = bad_request("`key` must be a non-empty caller fingerprint.", "key");
        return audited_route_error_response(
            &ctx,
            &request_id.0,
            "DELETE",
            "/admin/usage/{key}",
            &headers,
            &error,
        );
    }
    let cleared = ctx.usage.reset_key_budget(&key);
    json_response(
        200,
        &json!({ "reset": true, "key": key, "cleared": cleared }),
    )
}

async fn models_health_reset_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    let cleared = ctx.models.reset_all_model_health();
    json_response(
        200,
        &json!({
            "reset": true,
            "cleared": cleared.len(),
            "models": serde_json::to_value(&cleared).unwrap_or(Value::Null),
        }),
    )
}

async fn turns_list_handler(
    State(ctx): State<Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    let pairs = query_values(raw.as_deref());
    let ids = values_for(&pairs, "requestId");
    let filter = if ids.is_empty() {
        TurnListFilter::new()
    } else if ids.len() == 1 {
        TurnListFilter::request_id(ids[0].to_string())
    } else {
        let error = bad_request("`requestId` must be a single string.", "requestId");
        return route_error_response(&ctx, &request_id.0, "GET", "/admin/turns", &headers, &error);
    };
    let turns = ctx.turns.list(filter);
    json_response(
        200,
        &json!({ "turns": serde_json::to_value(turns).unwrap_or(Value::Null) }),
    )
}

async fn turns_cancel_all_handler(State(ctx): State<Arc<AppContext>>) -> Response {
    json_response(200, &json!({ "cancelled": ctx.turns.cancel_all() }))
}

async fn turns_cancel_by_request_handler(
    State(ctx): State<Arc<AppContext>>,
    Path(request_id): Path<String>,
) -> Response {
    let cancelled = ctx.turns.cancel_by_request_id(&request_id);
    json_response(
        200,
        &json!({ "requestId": request_id, "cancelled": cancelled }),
    )
}

async fn turn_cancel_handler(
    State(ctx): State<Arc<AppContext>>,
    Path(turn_id): Path<String>,
) -> Response {
    let cancelled = ctx.turns.cancel(&turn_id);
    json_response(200, &json!({ "turnId": turn_id, "cancelled": cancelled }))
}

#[derive(Clone)]
struct AdminAuditError(String);

fn audited_route_error_response(
    ctx: &AppContext,
    request_id: &str,
    method: &str,
    route: &str,
    headers: &HeaderMap,
    error: &ApiError,
) -> Response {
    let mut response = route_error_response(ctx, request_id, method, route, headers, error);
    response
        .extensions_mut()
        .insert(AdminAuditError(error.code.clone()));
    response
}

/// Static route pattern and non-secret target for a mutating admin request.
fn admin_mutation_target(method: &str, path: &str) -> Option<(&'static str, String)> {
    let exact = match (method, path) {
        ("POST", "/admin/models/refresh") => Some(("/admin/models/refresh", "models")),
        ("POST", "/admin/models/health/reset") => {
            Some(("/admin/models/health/reset", "model-health"))
        }
        ("DELETE", "/admin/sessions") => Some(("/admin/sessions", "all")),
        ("POST", "/admin/upstream/restart") => Some(("/admin/upstream/restart", "upstream")),
        ("POST", "/admin/events/reconnect") => Some(("/admin/events/reconnect", "event-stream")),
        ("POST", "/admin/drain") => Some(("/admin/drain", "drain")),
        ("POST", "/admin/resume") => Some(("/admin/resume", "resume")),
        ("DELETE", "/admin/usage") => Some(("/admin/usage", "usage-ledger")),
        ("DELETE", "/admin/turns") => Some(("/admin/turns", "all")),
        _ => None,
    };
    if let Some((route, target)) = exact {
        return Some((route, target.to_string()));
    }
    if method != "DELETE" {
        return None;
    }
    if let Some(rest) = path.strip_prefix("/admin/usage/") {
        if !rest.is_empty() && !rest.contains('/') {
            return Some(("/admin/usage/{key}", percent_decode(rest)));
        }
    }
    if let Some(rest) = path.strip_prefix("/admin/turns/by-request/") {
        if !rest.is_empty() && !rest.contains('/') {
            return Some(("/admin/turns/by-request/{requestId}", percent_decode(rest)));
        }
    }
    if let Some(rest) = path.strip_prefix("/admin/sessions/") {
        if !rest.is_empty() && !rest.contains('/') {
            return Some(("/admin/sessions/{key}", percent_decode(rest)));
        }
    }
    if let Some(rest) = path.strip_prefix("/admin/turns/") {
        if !rest.is_empty() && !rest.contains('/') {
            return Some(("/admin/turns/{turnId}", percent_decode(rest)));
        }
    }
    None
}

/// Emit one structured audit line for every mutating admin action.
///
/// Read-only admin routes pass through untouched. The audit record carries the
/// request id, method/route, non-secret target, outcome/error code and the
/// stable caller fingerprint; raw credentials and headers are never logged.
async fn audit_admin_mutation(
    Extension(ctx): Extension<Arc<AppContext>>,
    Extension(request_id): Extension<RequestId>,
    Extension(auth): Extension<AuthOutcome>,
    request: Request,
    next: Next,
) -> Response {
    let method = request.method().as_str().to_string();
    let path = request.uri().path().to_string();
    let target = admin_mutation_target(&method, &path);
    let response = next.run(request).await;
    let Some((route, target)) = target else {
        return response;
    };
    let status = response.status().as_u16();
    let error_code = if status >= 400 {
        Some(
            response
                .extensions()
                .get::<AdminAuditError>()
                .map(|error| error.0.clone())
                .unwrap_or_else(|| format!("http_{status}")),
        )
    } else {
        None
    };
    let mut fields = LogFields::new()
        .string("reqId", request_id.0.clone())
        .string("requestId", request_id.0.clone())
        .string("method", method)
        .string("route", route)
        .string("target", target)
        .string("actor", auth.key_fingerprint().to_string())
        .string("outcome", if status >= 400 { "error" } else { "success" })
        .integer("status", i64::from(status));
    fields = match error_code {
        Some(code) => fields.string("errorCode", code),
        None => fields.field("errorCode", Value::Null),
    };
    ctx.log.info(fields, "admin mutation");
    response
}

/// Register every operational admin route.
pub fn register_admin_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>> {
    let admin_router = Router::new()
        .route("/admin/status", get(status_handler))
        .route("/admin/config", get(config_handler))
        .route("/admin/models", get(models_handler))
        .route("/admin/events", get(events_handler))
        .route("/admin/models/refresh", post(models_refresh_handler))
        .route(
            "/admin/models/health/reset",
            post(models_health_reset_handler),
        )
        .route(
            "/admin/sessions",
            get(sessions_handler).delete(sessions_clear_handler),
        )
        .route("/admin/sessions/{key}", delete(session_delete_handler))
        .route("/admin/upstream/restart", post(upstream_restart_handler))
        .route("/admin/events/reconnect", post(events_reconnect_handler))
        .route("/admin/drain", post(drain_handler))
        .route("/admin/resume", post(resume_handler))
        .route(
            "/admin/usage",
            get(usage_get_handler).delete(usage_delete_handler),
        )
        .route("/admin/usage/{key}", delete(usage_delete_key_handler))
        .route(
            "/admin/turns",
            get(turns_list_handler).delete(turns_cancel_all_handler),
        )
        .route(
            "/admin/turns/by-request/{request_id}",
            delete(turns_cancel_by_request_handler),
        )
        .route("/admin/turns/{turn_id}", delete(turn_cancel_handler))
        .route_layer(middleware::from_fn(audit_admin_mutation));
    router.merge(admin_router)
}
