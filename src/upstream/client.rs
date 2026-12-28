//! Bounded, typed HTTP client for the OpenCode server API.
//!
//! Port of `src/upstream/client.ts`. Every request is bounded by a total
//! deadline that covers the response body read, observes caller cancellation,
//! caps the response size and classifies failures the same way the Node oracle
//! does: a timeout re-probes the endpoint, while a network error or a `401`
//! marks it stale. Catalogue calls use a short dedicated timeout instead of
//! inheriting the turn budget.

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use regex::Regex;
use reqwest::header::{
    HeaderName, ACCEPT, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, RETRY_AFTER,
};
use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder, Method};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::config::Config;
use crate::errors::{from_upstream_error, ApiError, ErrorKind};
use crate::logger::{LogFields, Logger};
use crate::metrics::Metrics;
use crate::types::opencode::{
    AgentInfo, AgentRequest, AssistantMessage, AssistantPart, IdleMessage, LocationRef, Message,
    MessageOutcome, MessageTime, ModelCapabilities, ModelCost, ModelCostCache, ModelInfo,
    ModelLimit, ModelRef, ModelTime, OpencodeFinish, PermissionRule, PromptFileAttachment,
    ProviderInfo, SessionInfo, SessionTime, StructuredError, StructuredErrorResponse, TokenCache,
    TokenUsage, ToolPartState, UserMessage, Variant,
};
use crate::upstream::process::{
    basic_auth_header, redact_upstream_secret, UpstreamControl, UpstreamEndpoint,
};
use crate::upstream::tls::{apply_env_tls, apply_tls};
use crate::CancelToken;

/// Default budget for catalogue and probe calls. A hung upstream must not make
/// `/v1/models`, `/ready` or a model lookup wait for the turn budget.
pub const CATALOGUE_TIMEOUT_MS: u64 = 10_000;

/// Timeout for the void session operations (`interrupt`, `delete`).
const SESSION_VOID_TIMEOUT_MS: u64 = 15_000;

/// Timeout for the reachability probe used by `/ready`.
const PING_TIMEOUT_MS: u64 = 5_000;

/// Characters of a raw upstream body retained on errors and logs.
const UPSTREAM_BODY_LIMIT: usize = 500;

/// HTTP methods the OpenCode API client issues.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HttpMethod {
    #[default]
    Get,
    Post,
    Patch,
    Put,
    Delete,
}

impl HttpMethod {
    fn to_reqwest(self) -> Method {
        match self {
            Self::Get => Method::GET,
            Self::Post => Method::POST,
            Self::Patch => Method::PATCH,
            Self::Put => Method::PUT,
            Self::Delete => Method::DELETE,
        }
    }
}

/// One raw request against the OpenCode API.
///
/// `catalogue` selects the short catalogue budget instead of the configured
/// turn budget; an explicit `timeout_ms` wins over both.
#[derive(Debug, Clone, Default)]
pub struct RequestOptions {
    pub method: HttpMethod,
    pub body: Option<Value>,
    pub timeout_ms: Option<u64>,
    pub signal: Option<CancelToken>,
    pub catalogue: bool,
}

/// Optional overrides for [`OpencodeClient`].
#[derive(Debug, Clone, Default)]
pub struct OpencodeClientOptions {
    /// Override the catalogue budget; tests use a small value instead of
    /// waiting ten seconds.
    pub catalogue_timeout_ms: Option<u64>,
    /// Extra PEM trust bundle instead of the live `NODE_EXTRA_CA_CERTS`
    /// environment variable. Production leaves this unset.
    pub extra_ca_certs: Option<PathBuf>,
}

/// Options for [`OpencodeClient::get_messages`].
#[derive(Debug, Clone, Default)]
pub struct GetMessagesOptions {
    pub timeout_ms: Option<u64>,
    pub signal: Option<CancelToken>,
}

/// Options for [`OpencodeClient::generate`].
#[derive(Debug, Clone, Default)]
pub struct GenerateOptions {
    pub timeout_ms: Option<u64>,
    pub signal: Option<CancelToken>,
}

/// Acknowledgement returned by `POST /api/session/{id}/prompt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct PromptAcknowledgement {
    pub id: String,
}

/// Payload returned by `POST /api/session/{id}/generate`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerateResult {
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<TokenUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

struct RawResponse {
    status: u16,
    content_type: Option<String>,
    retry_after: Option<String>,
    text: String,
}

enum ExchangeError {
    /// The request failed before a response head was received (connection
    /// refused/reset, TLS, protocol error). Node's undici reports `fetch failed`.
    Send(String),
    /// The response head arrived but the body stream failed (reset, truncated
    /// body, invalid chunk). Node's undici reports `terminated`.
    Body(String),
    TooLarge {
        status: u16,
        max_bytes: u64,
    },
}

enum ExchangeResult {
    Done(Result<RawResponse, ExchangeError>),
    TimedOut,
    Cancelled,
}

enum ExchangeOutcome {
    Value(Value),
    Failed {
        outcome: String,
        error: ApiError,
        debug_err: Option<String>,
    },
}

/// Thin, typed HTTP client for the OpenCode server API.
#[derive(Clone)]
pub struct OpencodeClient {
    upstream: Arc<dyn UpstreamControl>,
    config: Config,
    log: Logger,
    metrics: Metrics,
    catalogue_timeout_ms: u64,
    http: Result<Client, String>,
}

impl OpencodeClient {
    /// Create a client over the supervised upstream process.
    pub fn new(
        config: Config,
        upstream: Arc<dyn UpstreamControl>,
        metrics: Metrics,
        logger: Logger,
    ) -> Self {
        Self::with_options(
            config,
            upstream,
            metrics,
            logger,
            OpencodeClientOptions::default(),
        )
    }

    /// Create a client with test/timeout/TLS overrides.
    pub fn with_options(
        config: Config,
        upstream: Arc<dyn UpstreamControl>,
        metrics: Metrics,
        logger: Logger,
        options: OpencodeClientOptions,
    ) -> Self {
        let catalogue_timeout_ms = options.catalogue_timeout_ms.unwrap_or(CATALOGUE_TIMEOUT_MS);
        let builder = base_client_builder();
        let (builder, ignored) = match options.extra_ca_certs.as_deref() {
            Some(path) => match apply_tls(builder, Some(path)) {
                Ok(builder) => (builder, None),
                Err(error) => (base_client_builder(), Some(error)),
            },
            None => apply_env_tls(builder),
        };
        if let Some(error) = &ignored {
            logger.warn(
                LogFields::new()
                    .string("path", error.path().display().to_string())
                    .string("err", error.to_string()),
                "ignoring an unusable extra CA certificate bundle",
            );
        }
        let http = builder.build().map_err(|error| error.to_string());
        Self {
            upstream,
            config,
            log: logger,
            metrics,
            catalogue_timeout_ms,
            http,
        }
    }

    /// The configuration this client was built with.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The shared reqwest client, configured with the same TLS roots as the
    /// JSON requests (used by the streaming event hub).
    pub fn http_client(&self) -> Result<&Client, ApiError> {
        self.http.as_ref().map_err(|reason| {
            ApiError::unavailable(format!("Could not reach the OpenCode server: {reason}"))
                .with_code("upstream_unreachable")
        })
    }

    /// Resolve the current upstream endpoint.
    pub async fn endpoint(&self) -> Result<UpstreamEndpoint, ApiError> {
        self.upstream.resolve().await
    }

    /// Perform a JSON request against the OpenCode API.
    ///
    /// The metric label defaults to `"request"`; use
    /// [`OpencodeClient::request_with_operation`] to name the logical
    /// operation explicitly. The request succeeds as soon as the 2xx body is
    /// accepted as a JSON object, like the Node oracle; a typed `T` that does
    /// not fit the answer is converted through its default instead of turning
    /// a Node success into an error.
    pub async fn request<T: DeserializeOwned + Default>(
        &self,
        path: &str,
        options: RequestOptions,
    ) -> Result<T, ApiError> {
        let value = self.send(path, options, "request", false).await?;
        Ok(serde_json::from_value::<T>(value).unwrap_or_default())
    }

    /// Perform a JSON request with an explicit metric operation label.
    pub async fn request_with_operation<T: DeserializeOwned + Default>(
        &self,
        path: &str,
        options: RequestOptions,
        operation: &str,
    ) -> Result<T, ApiError> {
        let value = self.send(path, options, operation, false).await?;
        Ok(serde_json::from_value::<T>(value).unwrap_or_default())
    }

    async fn send(
        &self,
        path: &str,
        options: RequestOptions,
        operation: &str,
        allow_empty_body: bool,
    ) -> Result<Value, ApiError> {
        let endpoint = self.upstream.resolve().await?;
        let started = Instant::now();
        let timeout_ms = options.timeout_ms.unwrap_or(if options.catalogue {
            self.catalogue_timeout_ms
        } else {
            self.config.upstream_request_timeout_ms
        });
        if let Some(signal) = &options.signal {
            if signal.is_cancelled() {
                self.record(operation, "aborted", started);
                return Err(cancelled_error());
            }
        }
        let outcome = self
            .exchange(&endpoint, path, &options, timeout_ms, allow_empty_body)
            .await;
        match outcome {
            ExchangeOutcome::Value(value) => {
                self.record(operation, "success", started);
                Ok(value)
            }
            ExchangeOutcome::Failed {
                outcome,
                error,
                debug_err,
            } => {
                self.record(operation, &outcome, started);
                if let Some(reason) = debug_err {
                    self.log.debug(
                        LogFields::new()
                            .string("err", reason)
                            .string("operation", operation)
                            .string("outcome", outcome),
                        "upstream request failed",
                    );
                }
                Err(error)
            }
        }
    }

    fn record(&self, operation: &str, outcome: &str, started: Instant) {
        self.metrics
            .upstream_requests
            .inc_one(&[("operation", operation), ("outcome", outcome)]);
        self.metrics
            .upstream_duration
            .observe(&[("operation", operation)], started.elapsed().as_secs_f64());
    }

    fn network_failure(
        &self,
        reason: &str,
        detail: Option<&str>,
        endpoint: &UpstreamEndpoint,
    ) -> ExchangeOutcome {
        let full_reason = match detail.map(str::trim).filter(|detail| !detail.is_empty()) {
            Some(detail) => format!("{reason}: {detail}"),
            None => reason.to_string(),
        };
        self.upstream.mark_stale(
            &format!("Upstream request failed: {full_reason}"),
            Some(endpoint.generation),
        );
        ExchangeOutcome::Failed {
            outcome: "network_error".to_string(),
            error: ApiError::unavailable(format!("Could not reach the OpenCode server: {reason}"))
                .with_code("upstream_unreachable"),
            debug_err: Some(full_reason),
        }
    }

    async fn exchange(
        &self,
        endpoint: &UpstreamEndpoint,
        path: &str,
        options: &RequestOptions,
        timeout_ms: u64,
        allow_empty_body: bool,
    ) -> ExchangeOutcome {
        let client = match &self.http {
            Ok(client) => client,
            Err(reason) => {
                let detail = client_build_failure_diagnostic(reason, endpoint);
                return self.network_failure("fetch failed", Some(&detail), endpoint);
            }
        };
        let mut request = client.request(options.method.to_reqwest(), build_url(endpoint, path));
        if let Some(authorization) = basic_auth_header(endpoint.password.as_deref()) {
            request = request.header(AUTHORIZATION, authorization);
        }
        request = request.header(ACCEPT, "application/json");
        if let Some(body) = &options.body {
            match serde_json::to_vec(body) {
                Ok(bytes) => {
                    request = request.header(CONTENT_TYPE, "application/json").body(bytes);
                }
                Err(error) => {
                    let reason = format!("could not serialize the request body: {error}");
                    return ExchangeOutcome::Failed {
                        outcome: "invalid_json".to_string(),
                        error: ApiError::internal(format!(
                            "Could not serialize the upstream request body: {error}"
                        )),
                        debug_err: Some(reason),
                    };
                }
            }
        }
        let max_bytes = self.config.max_upstream_response_bytes;
        let exchange_future = async move {
            let response = request
                .send()
                .await
                .map_err(|error| ExchangeError::Send(reqwest_error_diagnostic(&error, endpoint)))?;
            let status = response.status().as_u16();
            if status == 401 {
                // Release the body before throwing: dropping the response
                // cancels the unread stream so no socket or descriptor leaks.
                drop(response);
                return Ok(RawResponse {
                    status,
                    content_type: None,
                    retry_after: None,
                    text: String::new(),
                });
            }
            let content_type = header_value(&response, CONTENT_TYPE);
            let retry_after = header_value(&response, RETRY_AFTER);
            let text = read_bounded_response(response, status, max_bytes, endpoint).await?;
            Ok(RawResponse {
                status,
                content_type,
                retry_after,
                text,
            })
        };
        tokio::pin!(exchange_future);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        let result = tokio::select! {
            biased;
            result = &mut exchange_future => ExchangeResult::Done(result),
            _ = tokio::time::sleep_until(deadline) => ExchangeResult::TimedOut,
            _ = wait_for_cancel(options.signal.as_ref()) => ExchangeResult::Cancelled,
        };
        match result {
            ExchangeResult::TimedOut => {
                let reason = "upstream timeout".to_string();
                // The abort came from this client's own timer, so this is a
                // gateway timeout (504), not an unreachable upstream (503). A
                // timeout only re-probes: the shared child survives.
                self.upstream.reprobe(
                    &format!("Upstream request timed out: {reason}"),
                    Some(endpoint.generation),
                );
                ExchangeOutcome::Failed {
                    outcome: "timeout".to_string(),
                    error: ApiError::timeout(format!(
                        "OpenCode did not answer within {timeout_ms} ms."
                    ))
                    .with_code("upstream_timeout"),
                    debug_err: Some(reason),
                }
            }
            ExchangeResult::Cancelled => ExchangeOutcome::Failed {
                outcome: "aborted".to_string(),
                error: cancelled_error(),
                debug_err: Some("request aborted".to_string()),
            },
            ExchangeResult::Done(Err(ExchangeError::TooLarge { status, max_bytes })) => {
                ExchangeOutcome::Failed {
                    outcome: "invalid_json".to_string(),
                    error: ApiError::unavailable(format!(
                        "OpenCode returned a response larger than the {max_bytes}-byte limit."
                    ))
                    .with_code("upstream_invalid_json")
                    .with_upstream_status(status),
                    debug_err: None,
                }
            }
            ExchangeResult::Done(Err(ExchangeError::Send(detail))) => {
                self.network_failure("fetch failed", Some(&detail), endpoint)
            }
            ExchangeResult::Done(Err(ExchangeError::Body(detail))) => {
                self.network_failure("terminated", Some(&detail), endpoint)
            }
            ExchangeResult::Done(Ok(raw)) => {
                self.classify_response(raw, endpoint, allow_empty_body)
            }
        }
    }

    fn classify_response(
        &self,
        raw: RawResponse,
        endpoint: &UpstreamEndpoint,
        allow_empty_body: bool,
    ) -> ExchangeOutcome {
        if raw.status == 401 {
            self.upstream.mark_stale(
                "OpenCode rejected the gateway credentials.",
                Some(endpoint.generation),
            );
            return ExchangeOutcome::Failed {
                outcome: "unauthorized".to_string(),
                error: ApiError::unavailable(
                    "OpenCode rejected the gateway credentials. Restart the gateway or re-run \
                     `opencode serve`.",
                )
                .with_code("upstream_unauthorized"),
                debug_err: None,
            };
        }
        if !(200..300).contains(&raw.status) {
            let error = from_upstream_error(
                raw.status,
                raw.content_type.as_deref().unwrap_or(""),
                &raw.text,
                raw.retry_after.as_deref(),
            );
            return ExchangeOutcome::Failed {
                outcome: format!("http_{}", raw.status),
                error,
                debug_err: None,
            };
        }
        if allow_empty_body {
            // A void operation has nothing to validate: 204, 205 and an empty
            // 200 are all a successful acknowledgement.
            if raw.status == 204 || raw.status == 205 || raw.text.is_empty() {
                return ExchangeOutcome::Value(Value::Null);
            }
            return ExchangeOutcome::Value(
                serde_json::from_str::<Value>(&raw.text).unwrap_or(Value::Null),
            );
        }
        let parsed = if raw.text.is_empty() {
            None
        } else {
            serde_json::from_str::<Value>(&raw.text).ok()
        };
        match parsed {
            Some(value @ Value::Object(_)) => ExchangeOutcome::Value(value),
            _ => ExchangeOutcome::Failed {
                outcome: "invalid_json".to_string(),
                error: invalid_json_error(&raw.text, raw.status),
                debug_err: None,
            },
        }
    }

    // ------------------------------------------------------------ catalogue ---

    /// List the upstream models, dropping and normalising malformed entries
    /// exactly like `isUsableModelInfo()` + `normaliseModelInfo()`.
    pub async fn list_models(&self) -> Result<Vec<ModelInfo>, ApiError> {
        let response = self
            .send(
                "/api/model",
                RequestOptions {
                    catalogue: true,
                    ..RequestOptions::default()
                },
                "model.list",
                false,
            )
            .await?;
        Ok(data_array(&response)
            .iter()
            .filter_map(normalise_model_info)
            .collect())
    }

    /// List the upstream providers.
    pub async fn list_providers(&self) -> Result<Vec<ProviderInfo>, ApiError> {
        let response = self
            .send(
                "/api/provider",
                RequestOptions {
                    catalogue: true,
                    ..RequestOptions::default()
                },
                "provider.list",
                false,
            )
            .await?;
        Ok(data_array(&response)
            .iter()
            .filter_map(parse_provider_info)
            .collect())
    }

    /// List the upstream agents.
    pub async fn list_agents(&self) -> Result<Vec<AgentInfo>, ApiError> {
        let response = self
            .send(
                "/api/agent",
                RequestOptions {
                    catalogue: true,
                    ..RequestOptions::default()
                },
                "agent.list",
                false,
            )
            .await?;
        Ok(data_array(&response)
            .iter()
            .filter_map(parse_agent_info)
            .collect())
    }

    // ------------------------------------------------------------- sessions ---

    /// Create a session and require a `{ data: { id } }` acknowledgement.
    pub async fn create_session<P>(
        &self,
        payload: &P,
        signal: Option<CancelToken>,
    ) -> Result<SessionInfo, ApiError>
    where
        P: Serialize + ?Sized,
    {
        let body = serde_json::to_value(payload).map_err(|error| {
            ApiError::internal(format!(
                "Could not serialize the session create payload: {error}"
            ))
        })?;
        let response = self
            .send(
                "/api/session",
                RequestOptions {
                    method: HttpMethod::Post,
                    body: Some(body),
                    signal,
                    ..RequestOptions::default()
                },
                "session.create",
                false,
            )
            .await?;
        let data = require_data_id(&response, "a session")?;
        Ok(parse_session_info(&Value::Object(data.clone())).unwrap_or_default())
    }

    /// Fetch one session, requiring an object `data` envelope.
    pub async fn get_session(&self, session_id: &str) -> Result<SessionInfo, ApiError> {
        let response = self
            .send(
                &format!("/api/session/{}", encode_path_segment(session_id)),
                RequestOptions::default(),
                "session.get",
                false,
            )
            .await?;
        let data = require_data_object(&response)?;
        Ok(parse_session_info(&Value::Object(data.clone())).unwrap_or_default())
    }

    /// Fetch the session messages; a non-array `data` is an empty list.
    pub async fn get_messages(
        &self,
        session_id: &str,
        options: GetMessagesOptions,
    ) -> Result<Vec<Message>, ApiError> {
        let response = self
            .send(
                &format!("/api/session/{}/message", encode_path_segment(session_id)),
                RequestOptions {
                    timeout_ms: options.timeout_ms,
                    signal: options.signal,
                    ..RequestOptions::default()
                },
                "session.messages",
                false,
            )
            .await?;
        Ok(data_array(&response)
            .iter()
            .filter_map(parse_message)
            .collect())
    }

    /// Prompt a session and require a `{ data: { id } }` acknowledgement.
    pub async fn prompt(
        &self,
        session_id: &str,
        text: &str,
        files: &[PromptFileAttachment],
        signal: Option<CancelToken>,
    ) -> Result<PromptAcknowledgement, ApiError> {
        let mut payload = Map::new();
        payload.insert("text".to_string(), Value::String(text.to_string()));
        if !files.is_empty() {
            let value = serde_json::to_value(files).map_err(|error| {
                ApiError::internal(format!("Could not serialize the prompt files: {error}"))
            })?;
            payload.insert("files".to_string(), value);
        }
        let response = self
            .send(
                &format!("/api/session/{}/prompt", encode_path_segment(session_id)),
                RequestOptions {
                    method: HttpMethod::Post,
                    body: Some(Value::Object(payload)),
                    signal,
                    ..RequestOptions::default()
                },
                "session.prompt",
                false,
            )
            .await?;
        let data = require_data_id(&response, "a prompt acknowledgement")?;
        let id = data
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        Ok(PromptAcknowledgement { id })
    }

    /// Interrupt the running turn of a session.
    pub async fn interrupt(&self, session_id: &str) -> Result<(), ApiError> {
        self.send(
            &format!("/api/session/{}/interrupt", encode_path_segment(session_id)),
            RequestOptions {
                method: HttpMethod::Post,
                body: Some(json!({})),
                timeout_ms: Some(SESSION_VOID_TIMEOUT_MS),
                ..RequestOptions::default()
            },
            "session.interrupt",
            true,
        )
        .await?;
        Ok(())
    }

    /// Delete a session. The success shape is not validated: a void operation
    /// only requires the upstream to accept the DELETE.
    pub async fn delete_session(&self, session_id: &str) -> Result<(), ApiError> {
        self.send(
            &format!("/api/session/{}", encode_path_segment(session_id)),
            RequestOptions {
                method: HttpMethod::Delete,
                timeout_ms: Some(SESSION_VOID_TIMEOUT_MS),
                ..RequestOptions::default()
            },
            "session.delete",
            true,
        )
        .await?;
        Ok(())
    }

    /// Single-shot generation that bypasses the agent loop (escape hatch; no
    /// gateway request path uses it today).
    pub async fn generate(
        &self,
        session_id: &str,
        prompt: &str,
        options: GenerateOptions,
    ) -> Result<GenerateResult, ApiError> {
        let response = self
            .send(
                &format!("/api/session/{}/generate", encode_path_segment(session_id)),
                RequestOptions {
                    method: HttpMethod::Post,
                    body: Some(json!({ "prompt": prompt })),
                    timeout_ms: options.timeout_ms,
                    signal: options.signal,
                    ..RequestOptions::default()
                },
                "session.generate",
                false,
            )
            .await?;
        Ok(response
            .get("data")
            .map(parse_generate_result)
            .unwrap_or_default())
    }

    /// Cheap reachability probe used by `/ready`.
    pub async fn ping(&self) -> bool {
        self.send(
            "/api/model",
            RequestOptions {
                timeout_ms: Some(PING_TIMEOUT_MS),
                ..RequestOptions::default()
            },
            "ping",
            false,
        )
        .await
        .is_ok()
    }
}

// ------------------------------------------------------------------ helpers ---

fn base_client_builder() -> ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .http1_only()
}

fn build_url(endpoint: &UpstreamEndpoint, path: &str) -> String {
    let base = endpoint.url.as_str().trim_end_matches('/');
    if path.starts_with('/') {
        format!("{base}{path}")
    } else {
        format!("{base}/{path}")
    }
}

fn header_value(response: &reqwest::Response, name: HeaderName) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

async fn read_bounded_response(
    response: reqwest::Response,
    status: u16,
    max_bytes: u64,
    endpoint: &UpstreamEndpoint,
) -> Result<String, ExchangeError> {
    if let Some(declared) = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
    {
        if let Ok(declared) = declared.trim().parse::<f64>() {
            if declared.is_finite() && declared > max_bytes as f64 {
                drop(response);
                return Err(ExchangeError::TooLarge { status, max_bytes });
            }
        }
    }
    let mut stream = response.bytes_stream();
    let mut bytes: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|error| ExchangeError::Body(reqwest_error_diagnostic(&error, endpoint)))?;
        let total = (bytes.len() as u64).saturating_add(chunk.len() as u64);
        if total > max_bytes {
            drop(stream);
            return Err(ExchangeError::TooLarge { status, max_bytes });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn diagnostic_url_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r#"(?i)https?://[^\s\)\]\},;\"']+"#).expect("valid diagnostic url regex")
    })
}

/// Remove URLs, endpoint hosts and the known password from transport
/// diagnostics before they reach debug logs or `last_error`.
fn sanitize_diagnostic(text: &str, endpoint: &UpstreamEndpoint) -> String {
    let stripped = diagnostic_url_regex().replace_all(text, "[url]");
    let mut sanitized = stripped.into_owned();
    if let Some(host) = endpoint.url.host_str().filter(|host| !host.is_empty()) {
        sanitized = sanitized.replace(host, "[host]");
    }
    redact_upstream_secret(&sanitized, endpoint.password.as_deref())
}

fn client_build_failure_diagnostic(reason: &str, endpoint: &UpstreamEndpoint) -> String {
    format!(
        "client build failed: {}",
        sanitize_diagnostic(reason, endpoint)
    )
}

/// Redacted classification and source chain for a reqwest failure.
///
/// The top-level reqwest display is skipped because it embeds the request URL;
/// callers already preserve Node's `fetch failed` / `terminated` classification
/// and only need the underlying cause for diagnostics.
fn reqwest_error_diagnostic(error: &reqwest::Error, endpoint: &UpstreamEndpoint) -> String {
    let mut classes: Vec<&str> = Vec::new();
    if error.is_timeout() {
        classes.push("timeout");
    }
    if error.is_connect() {
        classes.push("connect");
    }
    if error.is_dns() {
        classes.push("dns");
    }
    if error.is_request() {
        classes.push("request");
    }
    if error.is_body() {
        classes.push("body");
    }
    if error.is_decode() {
        classes.push("decode");
    }
    if error.is_redirect() {
        classes.push("redirect");
    }
    if error.is_builder() {
        classes.push("builder");
    }
    if error.is_upgrade() {
        classes.push("upgrade");
    }
    if error.is_status() {
        classes.push("status");
    }
    let classification = if classes.is_empty() {
        "transport".to_string()
    } else {
        classes.join("|")
    };
    let mut parts: Vec<String> = Vec::new();
    let mut source = std::error::Error::source(error);
    while let Some(error) = source {
        let text = sanitize_diagnostic(&error.to_string(), endpoint);
        let text = text.trim().to_string();
        if !text.is_empty() && !parts.contains(&text) {
            parts.push(text);
        }
        source = error.source();
    }
    if parts.is_empty() {
        classification
    } else {
        format!("{classification}: {}", parts.join(": "))
    }
}

async fn wait_for_cancel(signal: Option<&CancelToken>) {
    match signal {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

fn cancelled_error() -> ApiError {
    ApiError::new(
        499,
        ErrorKind::TimeoutError,
        "Client closed the request.",
        Default::default(),
    )
}

fn truncate_body(text: &str) -> String {
    text.chars().take(UPSTREAM_BODY_LIMIT).collect()
}

fn invalid_json_error(text: &str, status: u16) -> ApiError {
    ApiError::unavailable("OpenCode returned a malformed JSON response.")
        .with_code("upstream_invalid_json")
        .with_upstream_status(status)
        .with_upstream_body(truncate_body(text))
}

fn malformed_data_error() -> ApiError {
    ApiError::unavailable("OpenCode returned a malformed JSON response.")
        .with_code("upstream_invalid_json")
}

fn require_data_object(response: &Value) -> Result<&Map<String, Value>, ApiError> {
    match response.get("data") {
        Some(Value::Object(data)) => Ok(data),
        _ => Err(malformed_data_error()),
    }
}

fn require_data_id<'a>(
    response: &'a Value,
    what: &str,
) -> Result<&'a Map<String, Value>, ApiError> {
    let data = require_data_object(response)?;
    match data.get("id").and_then(Value::as_str) {
        Some(id) if !id.is_empty() => Ok(data),
        _ => Err(
            ApiError::unavailable(format!("OpenCode returned {what} without an id."))
                .with_code("upstream_invalid_json"),
        ),
    }
}

fn data_array(response: &Value) -> &[Value] {
    match response.get("data") {
        Some(Value::Array(items)) => items.as_slice(),
        _ => &[],
    }
}

// ---------------------------------------------- tolerant typed conversion ---
//
// The Node oracle treats upstream JSON as untyped records and only dereferences
// a handful of fields. Rust's typed structs are kept, but every optional or
// loosely-typed field defaults instead of failing the whole entry/message, so a
// wrong-typed optional field never turns a Node success into a 503 or drops an
// entry Node keeps.

fn string_field(record: &Map<String, Value>, key: &str) -> String {
    record
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn number_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(|value| {
        value.as_i64().or_else(|| {
            value
                .as_f64()
                .filter(|number| number.is_finite())
                .map(|number| number as i64)
        })
    })
}

fn number_u64(value: Option<&Value>) -> Option<u64> {
    value.and_then(|value| {
        value.as_u64().or_else(|| {
            value
                .as_f64()
                .filter(|number| number.is_finite() && *number >= 0.0)
                .map(|number| number as u64)
        })
    })
}

fn parse_provider_info(entry: &Value) -> Option<ProviderInfo> {
    let record = entry.as_object()?;
    Some(ProviderInfo {
        id: string_field(record, "id"),
        canonical: optional_string(record, "canonical"),
        integration_id: optional_string(record, "integrationID"),
        name: string_field(record, "name"),
        activation: string_field(record, "activation"),
        package: string_field(record, "package"),
    })
}

fn parse_model_ref(record: &Map<String, Value>) -> ModelRef {
    ModelRef {
        id: string_field(record, "id"),
        provider_id: string_field(record, "providerID"),
        variant: optional_string(record, "variant"),
    }
}

fn parse_agent_request(record: &Map<String, Value>) -> AgentRequest {
    AgentRequest {
        settings: record.get("settings").and_then(Value::as_object).cloned(),
        headers: normalise_headers(record.get("headers")),
        body: record.get("body").and_then(Value::as_object).cloned(),
    }
}

fn parse_permission_rule(value: &Value) -> Option<PermissionRule> {
    let record = value.as_object()?;
    Some(PermissionRule {
        action: string_field(record, "action"),
        resource: string_field(record, "resource"),
        effect: string_field(record, "effect"),
    })
}

fn parse_agent_info(entry: &Value) -> Option<AgentInfo> {
    let record = entry.as_object()?;
    Some(AgentInfo {
        id: string_field(record, "id"),
        name: string_field(record, "name"),
        model: record
            .get("model")
            .and_then(Value::as_object)
            .map(parse_model_ref),
        request: record
            .get("request")
            .and_then(Value::as_object)
            .map(parse_agent_request),
        system: optional_string(record, "system"),
        description: optional_string(record, "description"),
        mode: string_field(record, "mode"),
        hidden: js_truthy(record.get("hidden")),
        steps: number_u64(record.get("steps")),
        permissions: record
            .get("permissions")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(parse_permission_rule).collect()),
    })
}

fn parse_token_usage(value: &Value) -> Option<TokenUsage> {
    let record = value.as_object()?;
    let cache = record
        .get("cache")
        .and_then(Value::as_object)
        .map(|cache| TokenCache {
            read: cache.get("read").and_then(Value::as_f64).unwrap_or(0.0),
            write: cache.get("write").and_then(Value::as_f64).unwrap_or(0.0),
        });
    Some(TokenUsage {
        input: record.get("input").and_then(Value::as_f64).unwrap_or(0.0),
        output: record.get("output").and_then(Value::as_f64).unwrap_or(0.0),
        reasoning: record
            .get("reasoning")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        cache,
    })
}

fn parse_location_ref(value: Option<&Value>) -> LocationRef {
    let directory = value
        .and_then(Value::as_object)
        .map(|record| string_field(record, "directory"))
        .unwrap_or_default();
    LocationRef { directory }
}

fn parse_session_time(value: Option<&Value>) -> SessionTime {
    let Some(record) = value.and_then(Value::as_object) else {
        return SessionTime::default();
    };
    SessionTime {
        created: number_i64(record.get("created")).unwrap_or(0),
        updated: number_i64(record.get("updated")).unwrap_or(0),
        busy: number_i64(record.get("busy")),
        idle: number_i64(record.get("idle")),
        viewed: number_i64(record.get("viewed")),
        archived: number_i64(record.get("archived")),
    }
}

fn parse_session_info(value: &Value) -> Option<SessionInfo> {
    let record = value.as_object()?;
    Some(SessionInfo {
        id: string_field(record, "id"),
        parent_id: optional_string(record, "parentID"),
        project_id: string_field(record, "projectID"),
        agent: optional_string(record, "agent"),
        model: record
            .get("model")
            .and_then(Value::as_object)
            .map(parse_model_ref),
        cost: record.get("cost").and_then(Value::as_f64).unwrap_or(0.0),
        tokens: record
            .get("tokens")
            .and_then(parse_token_usage)
            .unwrap_or_default(),
        outcome: record
            .get("outcome")
            .and_then(Value::as_str)
            .and_then(parse_message_outcome),
        time: parse_session_time(record.get("time")),
        title: optional_string(record, "title"),
        metadata: record.get("metadata").cloned(),
        permissions: record
            .get("permissions")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(parse_permission_rule).collect()),
        location: parse_location_ref(record.get("location")),
    })
}

fn parse_message_time(value: Option<&Value>) -> MessageTime {
    let Some(record) = value.and_then(Value::as_object) else {
        return MessageTime::default();
    };
    MessageTime {
        created: number_i64(record.get("created")).unwrap_or(0),
        first_token: number_i64(record.get("firstToken")),
        streamed: number_i64(record.get("streamed")),
        completed: number_i64(record.get("completed")),
    }
}

fn parse_message_outcome(value: &str) -> Option<MessageOutcome> {
    match value {
        "succeeded" => Some(MessageOutcome::Succeeded),
        "failed" => Some(MessageOutcome::Failed),
        "interrupted" => Some(MessageOutcome::Interrupted),
        _ => None,
    }
}

fn parse_finish(value: &str) -> Option<OpencodeFinish> {
    match value {
        "stop" => Some(OpencodeFinish::Stop),
        "length" => Some(OpencodeFinish::Length),
        "tool-calls" => Some(OpencodeFinish::ToolCalls),
        "content-filter" => Some(OpencodeFinish::ContentFilter),
        "error" => Some(OpencodeFinish::Error),
        "unknown" => Some(OpencodeFinish::Unknown),
        "" => None,
        // The oracle keeps any non-empty finish string on a recovered message;
        // unknown spellings still prove the assistant message is terminal.
        _ => Some(OpencodeFinish::Unknown),
    }
}

fn parse_structured_error(value: &Value) -> Option<StructuredError> {
    let record = value.as_object()?;
    Some(StructuredError {
        r#type: optional_string(record, "type"),
        message: optional_string(record, "message"),
        status: number_i64(record.get("status")),
        response: record
            .get("response")
            .and_then(Value::as_object)
            .map(|response| StructuredErrorResponse {
                body: string_field(response, "body"),
            }),
        retry_after_ms: record.get("retryAfterMs").and_then(Value::as_f64),
    })
}

fn parse_tool_part_state(record: &Map<String, Value>) -> ToolPartState {
    ToolPartState {
        status: optional_string(record, "status"),
        input: record.get("input").cloned(),
        output: record.get("output").cloned(),
        error: record.get("error").cloned(),
    }
}

fn parse_assistant_part(value: &Value) -> Option<AssistantPart> {
    let record = value.as_object()?;
    match record.get("type").and_then(Value::as_str)? {
        "text" => Some(AssistantPart::Text {
            text: string_field(record, "text"),
        }),
        "reasoning" => Some(AssistantPart::Reasoning {
            text: string_field(record, "text"),
        }),
        "tool" => Some(AssistantPart::Tool {
            id: string_field(record, "id"),
            name: string_field(record, "name"),
            executed: record.get("executed").and_then(Value::as_bool),
            state: record
                .get("state")
                .and_then(Value::as_object)
                .map(parse_tool_part_state),
        }),
        _ => None,
    }
}

fn parse_assistant_message(record: &Map<String, Value>) -> AssistantMessage {
    AssistantMessage {
        id: string_field(record, "id"),
        time: parse_message_time(record.get("time")),
        agent: string_field(record, "agent"),
        model: record
            .get("model")
            .and_then(Value::as_object)
            .map(parse_model_ref)
            .unwrap_or_default(),
        content: record
            .get("content")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(parse_assistant_part).collect())
            .unwrap_or_default(),
        finish: record
            .get("finish")
            .and_then(Value::as_str)
            .and_then(parse_finish),
        raw_finish: optional_string(record, "rawFinish"),
        cost: record.get("cost").and_then(Value::as_f64),
        tokens: record.get("tokens").and_then(parse_token_usage),
        error: record.get("error").and_then(parse_structured_error),
    }
}

fn parse_user_message(record: &Map<String, Value>) -> UserMessage {
    UserMessage {
        id: string_field(record, "id"),
        time: parse_message_time(record.get("time")),
        text: string_field(record, "text"),
    }
}

fn parse_idle_message(record: &Map<String, Value>) -> IdleMessage {
    IdleMessage {
        id: string_field(record, "id"),
        time: parse_message_time(record.get("time")),
        outcome: record
            .get("outcome")
            .and_then(Value::as_str)
            .and_then(parse_message_outcome),
        error: record.get("error").and_then(parse_structured_error),
    }
}

fn parse_message(entry: &Value) -> Option<Message> {
    let record = entry.as_object()?;
    match record.get("type").and_then(Value::as_str)? {
        "assistant" => Some(Message::Assistant(Box::new(parse_assistant_message(
            record,
        )))),
        "user" => Some(Message::User(parse_user_message(record))),
        "idle" => Some(Message::Idle(parse_idle_message(record))),
        _ => None,
    }
}

fn parse_generate_result(value: &Value) -> GenerateResult {
    let Some(record) = value.as_object() else {
        return GenerateResult::default();
    };
    GenerateResult {
        text: string_field(record, "text"),
        tokens: record.get("tokens").and_then(parse_token_usage),
        cost: record.get("cost").and_then(Value::as_f64),
    }
}

/// Percent-encode one path segment like JavaScript's `encodeURIComponent`.
fn encode_path_segment(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.as_bytes() {
        let character = *byte as char;
        if character.is_ascii_alphanumeric()
            || matches!(
                character,
                '-' | '_' | '.' | '!' | '~' | '*' | '\'' | '(' | ')'
            )
        {
            encoded.push(character);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

// --------------------------------------------------- catalogue normalisation ---

fn normalise_model_info(value: &Value) -> Option<ModelInfo> {
    let record = value.as_object()?;
    let id = required_string(record, "id")?;
    let model_id = required_string(record, "modelID")?;
    let provider_id = required_string(record, "providerID")?;
    let capabilities = record.get("capabilities")?.as_object()?;
    let input = string_entries(capabilities.get("input")?.as_array()?);
    let output = string_entries(capabilities.get("output")?.as_array()?);
    let variants = record
        .get("variants")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(normalise_variant).collect())
        .unwrap_or_default();
    let name = record
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| id.clone());
    Some(ModelInfo {
        id,
        model_id,
        provider_id,
        canonical: optional_string(record, "canonical"),
        r#type: optional_string(record, "type"),
        family: optional_string(record, "family"),
        name,
        compatibility: record.get("compatibility").cloned(),
        package: optional_string(record, "package"),
        settings: record.get("settings").and_then(Value::as_object).cloned(),
        headers: normalise_headers(record.get("headers")),
        body: record.get("body").and_then(Value::as_object).cloned(),
        capabilities: ModelCapabilities {
            tools: capabilities.get("tools") == Some(&Value::Bool(true)),
            freeform: capabilities
                .get("freeform")
                .and_then(Value::as_array)
                .cloned(),
            input,
            output,
            temperature: capabilities.get("temperature").and_then(Value::as_bool),
        },
        variants,
        time: normalise_model_time(record.get("time")),
        cost: normalise_costs(record.get("cost")),
        status: optional_string(record, "status").unwrap_or_default(),
        enabled: js_truthy(record.get("enabled")),
        limit: normalise_limit(record.get("limit")),
    })
}

fn required_string(record: &Map<String, Value>, key: &str) -> Option<String> {
    record
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn optional_string(record: &Map<String, Value>, key: &str) -> Option<String> {
    record.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn string_entries(items: &[Value]) -> Vec<String> {
    items
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn normalise_variant(value: &Value) -> Option<Variant> {
    let record = value.as_object()?;
    let id = record
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?
        .to_string();
    Some(Variant {
        id,
        settings: record.get("settings").and_then(Value::as_object).cloned(),
        headers: normalise_headers(record.get("headers")),
        body: record.get("body").and_then(Value::as_object).cloned(),
    })
}

fn normalise_headers(value: Option<&Value>) -> Option<HashMap<String, String>> {
    let map = value?.as_object()?;
    Some(
        map.iter()
            .filter_map(|(key, value)| value.as_str().map(|value| (key.clone(), value.to_string())))
            .collect(),
    )
}

fn normalise_model_time(value: Option<&Value>) -> ModelTime {
    let released = value
        .and_then(Value::as_object)
        .and_then(|map| map.get("released"))
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_f64().map(|number| number as i64))
        })
        .unwrap_or(0);
    ModelTime { released }
}

fn normalise_costs(value: Option<&Value>) -> Vec<ModelCost> {
    let Some(items) = value.and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let map = item.as_object()?;
            let cache = map
                .get("cache")
                .and_then(Value::as_object)
                .map(|cache| ModelCostCache {
                    read: cache.get("read").and_then(Value::as_f64),
                    write: cache.get("write").and_then(Value::as_f64),
                });
            Some(ModelCost {
                input: map.get("input").and_then(Value::as_f64),
                output: map.get("output").and_then(Value::as_f64),
                cache,
            })
        })
        .collect()
}

fn normalise_limit(value: Option<&Value>) -> ModelLimit {
    let Some(map) = value.and_then(Value::as_object) else {
        return ModelLimit::default();
    };
    let number = |key: &str| -> Option<u64> {
        map.get(key).and_then(|value| {
            value.as_u64().or_else(|| {
                value
                    .as_f64()
                    .filter(|number| number.is_finite() && *number >= 0.0)
                    .map(|number| number as u64)
            })
        })
    };
    ModelLimit {
        context: number("context").unwrap_or(0),
        input: number("input"),
        output: number("output").unwrap_or(0),
    }
}

/// JavaScript truthiness for the loose `enabled` flag.
fn js_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number
            .as_f64()
            .map(|value| value != 0.0 && !value.is_nan())
            .unwrap_or(false),
        Some(Value::String(value)) => !value.is_empty(),
        Some(Value::Array(_) | Value::Object(_)) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream::process::EndpointSource;
    use url::Url;

    #[test]
    fn client_build_diagnostics_keep_the_reason_and_redact_credentials() {
        let endpoint = UpstreamEndpoint {
            url: Url::parse("http://127.0.0.1:9").expect("valid endpoint"),
            password: Some("build-secret".to_string()),
            source: EndpointSource::Env,
            binary: None,
            pid: None,
            version: None,
            generation: 1,
        };
        let detail = client_build_failure_diagnostic(
            "tls backend failed for http://user:url-secret@127.0.0.1:9 with build-secret",
            &endpoint,
        );
        assert!(detail.starts_with("client build failed: "));
        assert!(!detail.contains("http://"));
        assert!(!detail.contains("url-secret"));
        assert!(!detail.contains("build-secret"));
        assert!(!detail.contains("127.0.0.1"));
        assert!(detail.contains("tls backend failed"));
    }
}
