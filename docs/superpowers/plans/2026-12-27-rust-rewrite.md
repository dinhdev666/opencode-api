# OpenCode API Rust Rewrite Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use subagent-driven-development or executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the TypeScript/Node.js OpenCode API gateway with an in-repo Rust binary that preserves all observable behaviour, using the Node implementation as an executable oracle until parity is proven.

**Architecture:** Add one root Cargo package (`opencode-api`, library `opencode_api`) whose modules mirror the existing ownership map. Keep the Node implementation untouched during migration, run both implementations against scripted fake OpenCode HTTP/CLI fixtures, and delete Node/TS only after the differential gate and golden fixtures pass. Use Tokio, axum/hyper, reqwest with rustls, serde, tracing and a bounded Prometheus registry; implement custom SSE, timeout, cancellation, DNS-pinning and process-supervision layers where framework defaults would change behavior.

**Tech Stack:** Rust 2021 edition (MSRV 1.85, verified on rustc 1.100.1), Tokio 1.55, axum 0.8.9, hyper 1.13.1, reqwest 0.13.5 (rustls + stream, no default features), serde/serde_json, tracing/tracing-subscriber, prometheus 0.14, dotenvy, tokio-util/tokio-stream/futures-util/async-stream, uuid/base64/sha2/hex/regex/url/ipnet, async-trait, thiserror; dev: tempfile. No additional runtime dependency without justification.

**Spec:** `docs/superpowers/specs/2026-12-27-rust-rewrite-design.md`

## Global Constraints

- English only for code, comments, logs, errors, tests, docs and Conventional Commits; work stays on branch `feat/rust-rewrite` (never commit to `main`).
- Preserve all public endpoints, status codes, gateway/document headers, JSON/error envelopes, SSE frames/order, finish reasons, usage/cost semantics, environment variables/defaults and admin/health/metrics payloads.
- Compatibility boundary is spec §7.6: semantic HTTP parity; ignore only header casing/order, `Date`/`Server`/`Connection`/`Keep-Alive`, chunk framing, TLS handshake details, JSON whitespace/key order/equivalent numeric spelling. All harness normalizations are explicit and reviewed; no semantic mismatch ships as "explained".
- Preserve Pino-shaped JSON log fields, message/level vocabulary, serializers and `[redacted]` behavior; never log prompts, response text, media, headers, keys or upstream passwords.
- Preserve v1 persisted formats permanently for rollback: `sessions.json`, usage-ledger JSONL, idempotency JSONL, upstream log naming/rotation, and exact Prometheus metric names/types/labels.
- Honour documented application env vars + `.env`, plus `NODE_EXTRA_CA_CERTS` as extra PEM trust roots; do not emulate `NODE_OPTIONS` or `NODE_TLS_REJECT_UNAUTHORIZED`.
- Default listen `127.0.0.1:20123`, binary `opencode-api`, default key `sk-dummy-123`; `opencode` CLI 2.x is the only upstream runtime; never call providers directly and adapters never bypass the completion orchestrator/client.
- Preserve security invariants: auth mandatory unless explicitly disabled; timing-safe key compare; SSRF allow-list/private-IP/DNS pinning/per-hop redirect validation; bounded streaming reads; local files opt-in with realpath/root/`O_NOFOLLOW`/fd checks; never widen limits/timeouts for tests.
- Every streaming surface works streamed and buffered, creates its writer only after validation, propagates disconnect/cancellation, applies backpressure with drain timeout, always closes, and balances `activeStreams`.
- Sticky session records never remain busy after abort/timeout/failure; first-turn failures/stateless turns delete created upstream sessions best-effort; release/cleanup runs in every exit path.
- Existing Node/TS tests (`pnpm test`, `pnpm typecheck`) remain the oracle and stay unchanged until Task 20; new Rust code must pass `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and its named tests at each task.

## Review Focus

- SSE/frame boundary failures: frames split mid-UTF-8/mid-JSON, malformed over-cap frames, terminal frames arriving before/after prompt acceptance, idle/reconnect races — expected same parsing, holding/dropping, grace/reconciliation, no empty `stop` or hang.
- Cancellation/disconnect at each stage: before session create, during prompt POST, mid-stream, during fallback, slow reader/drain deadline — expected upstream aborts, created sessions deleted, slot released, active-stream gauge balanced, ledger settled once.
- SSRF/local-file boundary: exotic IPv4/IPv6 spellings, redirects/downgrades, DNS rebinding, compressed/chunked responses, symlink/TOCTOU races, oversized/stale files — expected fail closed with documented errors and no port/secret oracle.
- Tool bridge chunking: partial envelope markers/fences, split UTF-8/JSON, undeclared tool names, parallel limit — expected identical buffered/streamed visible text and calls, no hallucinated tool.
- State compatibility/replay: Node-written v1 files, foreign fingerprints, expired/corrupt/oversized records, idempotency replays with new request IDs — expected safe ignore/evict, current `x-request-id`, `idempotency-replayed: true`, no double admission charge.

---

### Task 1: Cargo package, fake upstream and oracle harness

**Files:**
- Create: `Cargo.toml`, `src/main.rs`, `src/lib.rs`
- Create: `tests/support/mod.rs`, `tests/support/fake_upstream.rs`, `tests/support/dual_gateway.rs`, `tests/support/fake_cli.rs`
- Create: `tests/oracle_smoke.rs`
- Modify: `.gitignore` (add `/target/`)

**Interfaces:**
- Consumes: existing Node app (`pnpm exec tsx src/index.ts`) and `opencode` protocol in `docs/ARCHITECTURE.md` §2.
- Produces: `FakeUpstream::start(script) -> FakeUpstream` (binds loopback ephemeral port, Basic auth `opencode:<password>`, records requests, scripted JSON/SSE routes, scripted reconnect/delay/close); `NodeGateway::start(&FakeUpstream, env) -> ChildGuard`; `RustGateway::start(&FakeUpstream, env) -> ChildGuard`; both wait for `/health` and clean up child processes on drop; `FakeCli` executable fixture for process tests.
- Produces: `pub type CancelToken = tokio_util::sync::CancellationToken;` in `lib.rs` for all cancellation APIs.
- Key decisions: root package/bin names exactly `opencode-api`; lib crate `opencode_api`; edition 2021; dependencies as header with `reqwest` default features disabled and only `rustls` + `stream` (HTTP/1.1, no automatic redirects/decompression/proxy). Parity env sets `OPENCODE_SERVER_URL`, `OPENCODE_SERVER_PASSWORD`, `OPENCODE_AUTOSTART=false`, `OPENCODE_API_KEY`, `OPENCODE_DATA_DIR`, `OPENCODE_INSTANCE_ID`, fixed `x-request-id`; oracle also gets `OPENCODE_LOG_LEVEL=silent`.

- [ ] **Step 1:** Add `tests/oracle_smoke.rs`: start fake upstream, start Node oracle with parity env, assert `GET /health` is `200`, `status == "ok"`, `service == "opencode-api"`, and fake upstream saw `/api/model`; assert fake upstream rejects missing/wrong Basic auth with `401`.
- [ ] **Step 2:** Run `cargo test --test oracle_smoke`; expect compile failure until crate/harness exists, then verify the harness fails clearly if Node/env is missing (no silent skip during migration).
- [ ] **Step 3:** Create Cargo package, minimal `main.rs`/`lib.rs` (`VERSION = "2.0.0"`), and implement the support harness above. Use `tokio::process::Command`; kill/reap on drop; allocate gateway ports by binding `127.0.0.1:0` and releasing.
- [ ] **Step 4:** Run `cargo test --test oracle_smoke` and `cargo build`; expect PASS.
- [ ] **Step 5:** Commit: `git add Cargo.toml Cargo.lock src/main.rs src/lib.rs tests/support tests/oracle_smoke.rs .gitignore && git commit -m "feat(rust): scaffold crate and parity harness"`.

### Task 2: Domain contracts — types, errors, usage

**Files:**
- Create: `src/types/mod.rs`, `src/types/internal.rs`, `src/types/opencode.rs`, `src/errors.rs`
- Create: `src/adapter/mod.rs`, `src/adapter/common/mod.rs`, `src/adapter/common/usage.rs`
- Test: `tests/errors_usage_test.rs`
- Reference: `src/types/internal.ts`, `src/errors.ts`, `src/adapter/common/usage.ts`, `src/upstream/completion.ts` (`CollectedCompletion`), `test/usage.test.ts`

**Interfaces:**
- Produces: `Surface` (`OpenAiChat`, `OpenAiCompletions`, `OpenAiResponses`, `AnthropicMessages`); `MessageRole`; `AttachmentKind`; `Attachment { data, mime, kind, name, origin, size }`; `ToolDefinition`; `ToolCall { id, name, arguments }`; `InternalMessage`; `ReasoningRequest`; `ToolChoice`; `ResponseFormat`; `InternalRequest` (all fields from frozen contract, including `variant`, `parallel_tool_calls`, `service_tier`, `conversation_key`, `metadata`); `Usage`; `EMPTY_USAGE`; `FinishReason`; `NativeToolActivity`/`NativeToolStatus`; `CompletionEvent` with same `kind` discriminators and camelCase fields when fixture-serialized; `CollectedCompletion` with `text`, `reasoning`, `calls`, `finish_reason`, `usage`, `session_id`, `message_id`, `model`, `agent`, `variant`, `reasoning_enabled`, `reused_session`, `native_tools`, `note`, `cost`, `output_order`, `fallback_from`, `fallback_attempts`; upstream catalogue structs (`ModelInfo`, `ModelCapabilities`, `Variant`, `ModelLimit`, `ProviderInfo`, `AgentInfo`) tolerant of missing optional fields.
- Produces: `ApiError { status: u16, kind: ErrorKind, code: String, message: String, param, upstream_status, retry_after_ms, upstream_body, details }`; constructors `bad_request`, `unauthorized`, `forbidden`, `not_found`, `not_implemented`, `timeout`, `internal`, `unavailable`; `to_openai_error`, `to_anthropic_error`, `from_upstream_error(status, content_type, body, retry_after_header)`, `to_api_error`; `ErrorKind` covering the frozen taxonomy.
- Produces: `to_usage`, `add_usage`, `estimate_tokens`, `estimate_conversation_tokens`, `openai_token_totals`.
- Key decisions: `ApiError` is `Clone + Send + Sync + std::error::Error`; preserve `from_upstream_error` 404 as `not_found_error`, other 4xx except 408/429 as invalid request, 429 `provider.free-limit` with `retryAfterMs`, 503 as `overloaded_error`; token totals keep reasoning subset semantics and cache folding per surface.

- [ ] **Step 1:** Add `tests/errors_usage_test.rs` asserting: OpenAI/Anthropic envelopes for 400/401/403/404/408/429/500/501/502/503; `retryAfterMs` → `retry-after` metadata; 404 upstream stays not-found; free-limit mapping; malformed upstream body fallback; usage addition, CJK/4-chars estimation, OpenAI totals (cache folded into prompt, reasoning subset of completion).
- [ ] **Step 2:** Run `cargo test --test errors_usage_test`; expect unresolved types failure.
- [ ] **Step 3:** Implement the types, error mapping and usage functions, porting every field/name from the reference TS files. Derive `Serialize`/`Deserialize` with explicit renames where wire/fixture names differ.
- [ ] **Step 4:** Run `cargo test --test errors_usage_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/types src/errors.rs src/adapter/mod.rs src/adapter/common/mod.rs src/adapter/common/usage.rs tests/errors_usage_test.rs && git commit -m "feat(rust): add domain types, errors and usage accounting"`.

### Task 3: Configuration, startup warnings, logging, metrics registry

**Files:**
- Create: `src/config.rs`, `src/logger.rs`, `src/startup.rs`, `src/version.rs`, `src/util.rs`
- Create: `src/metrics/mod.rs`, `src/metrics/registry.rs`
- Test: `tests/config_logging_metrics_test.rs`
- Reference: `src/config.ts`, `src/logger.ts`, `src/startup.ts`, `src/metrics/registry.ts`, `test/config.test.ts`, `test/config-regressions-5.test.ts`, `test/logger.test.ts`, `test/metrics.test.ts`, `docs/CONFIGURATION.md`

**Interfaces:**
- Produces: `DEFAULT_API_KEY`, `MAX_MODEL_FALLBACKS`, `Config` with every field from `src/config.ts` (same defaults/clamps); `load_config() -> Result<Config, ConfigError>` loading `.env` without overriding existing env; `load_config_from(env, cwd, stdout_is_tty, warn) -> Result<Config, ConfigError>` for tests; `reset_config_cache` only if needed; `credential_fingerprint(&str) -> String` (`key:<16 hex>` same hash input as Node); `ensure_data_dirs`; `auth_required`; `KeyPolicy`/`TrustProxy`; startup functions `default_api_key_note`, `default_key_exposure_warning`, `private_media_url_warning`, `metrics_public_warning`, `trust_proxy_warning`, `is_loopback_host`.
- Produces: `Metrics` registry exposing every metric in `registry.ts` with exact names/types/labels/buckets and bounded label filtering (`completions_total`, `http_requests_total`, `http_request_duration_seconds`, `active_streams`, `active_completions`, TTFT, tokens, cost, rate-limit rejections, upstream restarts, event frames dropped/connected, etc.); `Metrics::render() -> String`; `Metrics::content_type() -> &'static str`.
- Produces: `init_logging(&Config)` with Pino-shaped JSON (`level`, ISO `time`, `service`, `instance`, `msg`, serializers, custom fields), pretty mode equivalent and JSON fallback, `[redacted]` for every credential path and safe `err` fields only; log helper macros/functions preserve message/level vocabulary.
- Key decisions: invalid key set throws/returns startup error (no silent default fallback when var is set but empty); unparsable rate limit falls back to 60; all env names/limits/clamps match `config.ts`; metric label values for error codes filtered by closed allow-list with `"other"` fallback.

- [ ] **Step 1:** Port config/startup/logger/metrics tests into `tests/config_logging_metrics_test.rs`: defaults with empty env; each env override/clamp/fallback; invalid `OPENCODE_API_KEYS`/`OPENCODE_ADMIN_API_KEYS`; key policies hashed; model aliases/fallbacks/allowed models; trust-proxy parsing; permissions JSON; startup warnings for non-loopback/default key/private media/public metrics/trust proxy; log JSON fields/redaction/err serializer/no query string/pretty fallback; metric exposition contains exact names/types/labels and rejects unbounded labels.
- [ ] **Step 2:** Run `cargo test --test config_logging_metrics_test`; expect unresolved failures.
- [ ] **Step 3:** Implement config, startup, logging, util/version and metrics registry. Use explicit env lookup map for testability; never mutate process env in parallel tests. Keep config cache behavior out of Rust tests unless needed.
- [ ] **Step 4:** Run `cargo test --test config_logging_metrics_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/config.rs src/logger.rs src/startup.rs src/version.rs src/util.rs src/metrics tests/config_logging_metrics_test.rs && git commit -m "feat(rust): add config, logging and metrics registry"`.

### Task 4: Shared adapter helpers — reasoning, stop, tool bridge, request fields

**Files:**
- Create: `src/adapter/common/reasoning.rs`, `src/adapter/common/stop.rs`, `src/adapter/common/tools.rs`, `src/adapter/common/request.rs`, `src/adapter/common/http.rs`
- Test: `tests/common_adapters_test.rs`
- Reference: `src/adapter/common/*.ts`, `docs/ARCHITECTURE.md` §4.4 and §6, `test/adapter-proposals.test.ts`, `test/parity.test.ts`, `test/http-regressions-5.test.ts`

**Interfaces:**
- Produces: `EFFORT_ORDER`, `normalise_effort`, `effort_from_budget`, `budget_from_effort`, `supports_reasoning`, `resolve_variant(input) -> VariantDecision`, `reasoning_from_effort`, `reasoning_from_thinking`, `nearest_by_effort`.
- Produces: `TOOL_CALL_OPEN`, `TOOL_CALL_CLOSE`, `ToolBridge`, `create_tool_bridge(tools, choice, parallel_tool_calls) -> Result<ToolBridge, ApiError>`, `parse_assistant_text`, `parse_tool_call_body`, `normalise_arguments`, `render_transcript`, `render_tool_result`, `ToolCallFilter` with `push`, `finish`, `scanned_characters`; `create_filter`, `parse`; `tool_choice` validation errors `invalid_request` `param: tool_choice`.
- Produces: stop constants/caps, `normalise_stop_sequences(value, param) -> Result<Vec<String>, ApiError>`, `StopFilter` (`push`, `finish`, `was_stopped`, `matched_sequence`), `truncate_at_stop_sequence`; `strip_null_fields(body, unset_fields)`; `header_value`.
- Key decisions: `push`/`finish` share one drain path; fence look-behind bounded by `FENCE_TAIL_LIMIT`; undeclared tool names stay visible text; streaming holds only decisions a later delta can change and flush resolves them; buffered and arbitrary chunk-split streaming outputs must match byte-for-byte.

- [ ] **Step 1:** Add tests: effort/budget/variant ladders and invalid effort; stop caps/empty entries/truncation/stream filter across delimiter boundary; null-field stripping; tool choice validation; tool envelope parsing valid/malformed/undeclared/partial/fence; property-style loop splitting every tool text/fence case at every character boundary and asserting stream result equals buffered result; linear scan counter bound.
- [ ] **Step 2:** Run `cargo test --test common_adapters_test`; expect unresolved failures.
- [ ] **Step 3:** Implement the helpers by porting the algorithms and exact constants from the TS files. Do not buffer the whole tool stream before emitting decidable text.
- [ ] **Step 4:** Run `cargo test --test common_adapters_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/adapter/common src/adapter/common/mod.rs tests/common_adapters_test.rs && git commit -m "feat(rust): port shared reasoning, stop and tool bridge helpers"`.

### Task 5: Upstream process supervisor and discovery

**Files:**
- Create: `src/upstream/mod.rs`, `src/upstream/process.rs`, `src/upstream/discovery.rs`
- Test: `tests/process_test.rs` (uses `tests/support/fake_cli.rs`)
- Modify: `tests/support/fake_cli.rs`
- Reference: `src/upstream/process.ts`, `src/upstream/discovery.ts`, `docs/ARCHITECTURE.md` §2.1, §4.3, README CLI discovery section

**Interfaces:**
- Produces: `UpstreamEndpoint { url: Url, password: Option<String>, source: EndpointSource, binary, pid }`; `UpstreamStatus` serializable with endpoint/binary/last_error/ready/`stderr_tail` (redacted ≤50 lines); `UpstreamProcess::new(config, metrics, logger)`, `resolve()`, `status()`, `invalidate(reason)`, `reprobe(reason)`, `stop()`, `shutdown()`, `mark_stale(reason)`; `trait UpstreamControl` (`resolve`, `mark_stale`, `reprobe`, `status`) implemented by `UpstreamProcess`; `redact_upstream_secret(text, password) -> String`.
- Key decisions: preserve spawn args (`serve --hostname --port`, no `--standalone`), readiness parse (`server listening on`, `server password`), next-nine-port retry, CLI search order/path/platform, `service.json` discovery with alive PID + probe, endpoint probe classification `ok`/`unauthorized`/`absent` (200/400 ok), fail-fast bounded exponential backoff ≤30s, stop non-terminal vs shutdown terminal, kill unadopted children, generation guard against stop/resolve race, log file redaction/truncation/split-line handling, stderr ring tail cleared on spawn and redacted on read, probe timeout 5s.

- [ ] **Step 1:** Add tests with fake CLI and fake HTTP probe: spawn/readiness/next-port; CLI discovery via `OPENCODE_BIN`/`PATH`/well-known dirs (platform-gated); `service.json` discovery/foreign dead PID; probe 200/400/401/403/other classification; spawn failure backoff; mark_stale kills/replaces; stop keeps reusable vs shutdown terminal; cold-start stop kills unadopted child and racing resolve rejects; reprobe keeps child on timeout vs escalates; stderr tail redaction and log cap/truncation/split credential across writes.
- [ ] **Step 2:** Run `cargo test --test process_test`; expect failures.
- [ ] **Step 3:** Implement supervisor/discovery with Tokio child handles, `CancellationToken`, atomic generation/state, bounded log writer and secret redactor. Use loopback probe with basic auth and 5s timeout.
- [ ] **Step 4:** Run `cargo test --test process_test` and clippy; expect PASS (platform-gated tests skip only when the platform feature is absent, with a logged reason).
- [ ] **Step 5:** Commit: `git add src/upstream/mod.rs src/upstream/process.rs src/upstream/discovery.rs tests/process_test.rs tests/support/fake_cli.rs && git commit -m "feat(rust): supervise and discover the upstream OpenCode server"`.

### Task 6: Upstream HTTP client

**Files:**
- Create: `src/upstream/client.rs`
- Test: `tests/client_test.rs`
- Reference: `src/upstream/client.ts`, `docs/ARCHITECTURE.md` §2, §4.3, `test/client.test.ts`, `test/upstream-proposals.test.ts`, `test/upstream-catalogue-regressions.test.ts`

**Interfaces:**
- Consumes: `UpstreamControl`, `Config`, `Metrics`, `ApiError`, `CancelToken` (`tokio_util::sync::CancellationToken`).
- Produces: `OpencodeClient::new(config, upstream, metrics, logger)`; `request<T: DeserializeOwned>(path, RequestOptions) -> Result<T, ApiError>`; `list_models`, `list_providers`, `list_agents`, `create_session(payload, signal)`, `get_session`, `get_messages`, `prompt(id, text, files, signal)`, `interrupt(id)`, `delete_session(id)`, `generate(id, prompt, opts)`, `ping()`, `endpoint()`, `config()`; `RequestOptions { method, body, timeout_ms, signal, catalogue }`; TLS helper adding native roots + `NODE_EXTRA_CA_CERTS` PEM.
- Key decisions: Basic auth `opencode:<password>`; catalogue timeout 10s vs turn timeout; JSON response cap `max_upstream_response_bytes`; 2xx must be JSON object; `create_session`/`prompt` require object `data` else `503 upstream_invalid_json`; `delete_session` exempt from `data`; timeout → `reprobe`, network/401 → `mark_stale`; all calls take caller cancellation; preserve `retry-after`/upstream error mapping; URL joining preserves configured base path.

- [ ] **Step 1:** Add tests against fake upstream: each method method/path/auth/body shape; catalogue timeout separate from turn timeout; caller cancel aborts request; oversized body → `upstream_invalid_json`; non-object JSON and missing/null/non-object `data` for create/prompt → 503; delete accepts empty/non-data success; timeout calls reprobe not mark_stale; network/401 calls mark_stale; upstream 404/429/503 error mapping; extra CA PEM loading (temp PEM) and native root config.
- [ ] **Step 2:** Run `cargo test --test client_test`; expect failures.
- [ ] **Step 3:** Implement with reqwest client (no redirects, no auto decompression, HTTP/1.1) and bounded `bytes_stream` reader; map errors exactly.
- [ ] **Step 4:** Run `cargo test --test client_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/client.rs tests/client_test.rs && git commit -m "feat(rust): add bounded OpenCode HTTP client"`.

### Task 7: Model registry and health circuit breaker

**Files:**
- Create: `src/upstream/models.rs`, `src/upstream/health.rs`
- Test: `tests/models_test.rs`
- Reference: `src/upstream/models.ts`, `src/upstream/health.ts`, `docs/ARCHITECTURE.md` §2.2, §4.3, `test/upstream-catalogue-regressions.test.ts`, `test/upstream-proposals.test.ts`

**Interfaces:**
- Produces: `ModelRegistry::new(client, config, metrics)`, async `catalog(force)`, `list()`, `agents()`, `providers()`, `find(name)`, `resolve(name) -> Result<ResolvedModel, ApiError>`, `variants_of(&ModelInfo)`, `supports_input(&ModelInfo, modality)`, `is_model_healthy`, `record_model_failure`, `record_model_success`, `model_health`, `health_snapshot()`; `ResolvedModel { canonical, provider_id, model_id, info: Option<ModelInfo>, requested: String }`.
- Key decisions: empty catalogue never cached as ready; retry both models and agents briefly; bounded retention from first empty answer with timestamp refresh but expiry by TTL; allowed-model filter applied to public list/find/cached/ready, raw catalogue retained unfiltered; resolve allowed check before `enabled` with `400 model_disabled` param `model`; aliases/canonical/bare ids; document attachments not capability-checked; modalities reject unsupported 400; circuit breaker retryable 429/502/503 cooldown from retryAfterMs or 30s, fallback ordering prefers healthy but never removes requested model.

- [ ] **Step 1:** Add tests: cold start empty→populated retry; empty retention bounded by TTL then empty; allowed models list/find/resolve/alias/variant; disabled model; modality checks incl. document exemption; alias chains/cycles bounded; health cooldown/expiry/snapshot/fallback ordering.
- [ ] **Step 2:** Run `cargo test --test models_test`; expect failures.
- [ ] **Step 3:** Implement registry/health with async mutex/atomic state and injectable clock for tests.
- [ ] **Step 4:** Run `cargo test --test models_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/models.rs src/upstream/health.rs tests/models_test.rs && git commit -m "feat(rust): add model registry and health circuit breaker"`.

### Task 8: Sticky sessions, turn registry and persisted state compatibility

**Files:**
- Create: `src/upstream/sessions.rs`, `src/upstream/turns.rs`
- Create: `tests/fixtures/sessions-v1.json`
- Test: `tests/sessions_turns_test.rs`
- Reference: `src/upstream/sessions.ts`, `src/upstream/turns.ts`, `docs/ARCHITECTURE.md` §4.3, `test/completion.test.ts`, `test/regressions.test.ts`, `test/security-6.test.ts`

**Interfaces:**
- Produces: `SessionStore::new(config, client, metrics, logger)`, `acquire(AcquireInput) -> AcquireResult`, `commit(key, session_id, input)`, `release(key, session_id, keep)`, `invalidate(key, reason, session_id)`, `clear()`, `sweep(now)`, `list()`, `size()`, `start_sweeper(interval)`, `stop()`, `on_evict(handler)`; `AcquireInput { conversation_key, canonical_model, agent, variant, tools_hash, permission_profile, fresh, ... }`; `AcquireResult { session_id, reused, possible_leftovers, last_message_ids }`; `derive_key`, `hash_tools`, `hash_messages`, `SessionHashStats`; `TurnRegistry::new()`, `register`, `update`, `cancel`, `cancel_by_request_id`, `cancel_all`, `find_by_request_id`, `was_cancelled_by_operator`, `remove`, `size`, `list(filter)`.
- Key decisions: session identity covers model/agent/variant/tools hash/permission profile; `fresh` skips candidates while keeping key; persistence envelope `{version, fingerprint, records}` with `fingerprint = instance_id`; ignore foreign fingerprints; queue expired persisted records through `on_evict`; leftover metadata; session record never left busy after release/failure; turn cancellation uses child `CancellationToken` and records operator cancellation; exact Node-compatible field names/hashes.

- [ ] **Step 1:** Add tests: acquire reuse vs fresh vs mismatched model/agent/variant/tools/permission; conversation key and derived hash; release/invalidate/evict hook; TTL sweep/max entries; persistence write/read roundtrip and fixture compatibility; foreign fingerprint ignored; expired persisted evicts; leftover flags; turn register/update/cancel/filter/remove/operator flag.
- [ ] **Step 2:** Run `cargo test --test sessions_turns_test`; expect failures.
- [ ] **Step 3:** Implement with bounded `VecDeque`/HashMap state, async mutexes, atomic JSON write via temp+rename, and exact serialized schema. Generate fixtures from the Node oracle, not hand-written approximations.
- [ ] **Step 4:** Run `cargo test --test sessions_turns_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/sessions.rs src/upstream/turns.rs tests/sessions_turns_test.rs tests/fixtures/sessions-v1.json && git commit -m "feat(rust): add sticky session store and turn registry"`.

### Task 9: Upstream EventHub

**Files:**
- Create: `src/upstream/events.rs`
- Test: `tests/events_test.rs`
- Reference: `src/upstream/events.ts`, `docs/ARCHITECTURE.md` §2.4, §4.3, `test/upstream-proposals.test.ts`, `test/completion.test.ts`, `test/disconnect.test.ts`

**Interfaces:**
- Produces: `EventHub::new(client, config, metrics, logger)`, `start()`, `stop()`, `ensure_connected(timeout)`, `subscribe(session_id, listener) -> SubscriptionGuard`, `on_reconnect(callback)`, `snapshot()`, `last_connected_at`, `last_frame_at`, `last_reconnect_at`, `reconnect_count`, `frame_count`; `EventEnvelope { id, kind: String, created: Option<i64>, data: Value }`; `EventSubscription` async stream with bounded queue (`config.queue_max_events`) and gap/overflow signal.
- Key decisions: single global `GET /api/event`; parse `data: {json}` with type inside JSON and `: heartbeat`; 1 MiB partial-frame cap with malformed drop metric and clean restart; connect timeout + single refreshed read idle watchdog (3 documented heartbeats, configurable test override); cancel body reader and zero connected gauge on every exit; generation stamp retires old loops; reset backoff only after `server.connected`; reconnect callback notified after gap; subscribe scoped by session id; queue overflow fails turn via `event_stream_lost` not unbounded heap.

- [ ] **Step 1:** Add tests with raw TCP/HTTP fake upstream: SSE framing split at every byte boundary incl. UTF-8/JSON, comments/heartbeats, multi-data lines; malformed over-cap frame drop/restart; connect timeout/idle timeout/reconnect backoff and reset after connected; generation guard start/stop race; stop cancels and zeros gauge; subscribe filtering/guard cleanup; queue overflow signal; snapshot fields.
- [ ] **Step 2:** Run `cargo test --test events_test`; expect failures.
- [ ] **Step 3:** Implement with reqwest streaming response + manual SSE framer, `CancellationToken`, `tokio::select!` timers, bounded `mpsc`/ring queue, atomic diagnostics.
- [ ] **Step 4:** Run `cargo test --test events_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/events.rs tests/events_test.rs && git commit -m "feat(rust): add reconnect-safe upstream event hub"`.

### Task 10: Usage ledger

**Files:**
- Create: `src/usage/mod.rs`, `src/usage/ledger.rs`
- Create: `tests/fixtures/usage-ledger-v1.jsonl`
- Test: `tests/ledger_test.rs`
- Reference: `src/usage/ledger.ts`, `docs/ARCHITECTURE.md` §4.7, `test/usage.test.ts`, `test/http-proposals.test.ts`, `test/security-6.test.ts`

**Interfaces:**
- Produces: `UsageLedger::new(config, logger)`, `record(UsageEntry)`, `snapshot()`, `recent(window_ms)`, `reset()`, `persist/load` behavior; snapshot shape matching `/admin/usage` (totals, breakdowns, by key fingerprints, cost, tokens including cache directions) and bounded recent ring; JSONL append/restore/reset with atomic safety, no raw credentials/prompts.
- Key decisions: anonymous and `key:<16hex>` fingerprints; zero cost tracked as reported while Prometheus counter positive-only; bounded memory/ring; `DELETE /admin/usage` clears memory and file; corrupt/oversized/foreign lines handled as Node does.

- [ ] **Step 1:** Add tests: record/snapshot totals and breakdowns incl. cache read/write; recent window recomputation; fingerprint redaction; persistence append/restore/reset; zero cost; bounded entry count; Node fixture read compatibility.
- [ ] **Step 2:** Run `cargo test --test ledger_test`; expect failures.
- [ ] **Step 3:** Implement with mutex-protected bounded state, atomic file rewrite/reset, append serialization; no secrets.
- [ ] **Step 4:** Run `cargo test --test ledger_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/usage tests/ledger_test.rs tests/fixtures/usage-ledger-v1.jsonl && git commit -m "feat(rust): add bounded usage ledger"`.

### Task 11: Completion orchestrator core

**Files:**
- Create: `src/upstream/completion.rs` (core section, prompt composition, event interpretation, `run_completion_core`, `collect_completion_core`)
- Test: `tests/completion_test.rs`
- Reference: `src/upstream/completion.ts`, `docs/ARCHITECTURE.md` §3, §4.3, §6, `test/completion.test.ts`, `test/regressions.test.ts`, `test/parity.test.ts`, `test/security-6.test.ts`, `test/disconnect.test.ts`

**Interfaces:**
- Consumes: all previous upstream/state/common modules, `CancelToken`, `Config`, `Metrics`, `Logger`.
- Produces: `CompletionDeps { client, events, models, sessions, config, log, metrics }`; `CompletionOptions { signal: CancelToken, request_id, key_fingerprint }`; `EventStream = Pin<Box<dyn Stream<Item = CompletionEvent> + Send>>`; `run_completion_core(request, deps, options) -> EventStream`; `collect_completion_core(request, deps, options) -> Result<CollectedCompletion, ApiError>`; prompt builder and event interpreter; `estimate_prompt_tokens(request)`.
- Key decisions: pre-flight errors before output emitted as `Err`/error event per contract; resolve/variant/validate attachments/create bridge/derive permissions and session key; session payload carries provider/model/variant/agent/title/location, configured permission rules plus deny rules for built-in actions whenever tools are declared (including `tool_choice: "none"`), and `agentMaxSteps` when configured; subscribe before prompt; turn floor from prompt issue time; drop stale epoch-ms frames; hold unorderable terminal frames until a turn-owned frame arrives then discard; reconnect counts as a gap only after the turn has accepted a first frame (ignore while prompt POST is in flight/before first frame); reconcile step `text_end`/`reasoning_end` against deltas and emit unseen tail only; `text_end`/`reasoning_end` carry turn text so far; finish mapping incl. interrupted→cancelled; bridged calls force `tool_calls`; cost sum positive only; usage accumulation; first-token watchdog rearmed by liveness frames and disabled once text; event grace 5s bounded by remaining budget; one bounded best-effort `get_messages` reconciliation only after grace, fail `503 event_stream_lost` if unprovable; abort releases sticky slot in `finally`, deletes sessions created for failed turn, stateless mode deletes completed session and never persists; queue overflow fails stream-lost; caller abort reaches initial `create_session` and all calls; all upstream operations cancellable.

- [ ] **Step 1:** Add scripted-runner tests covering: prompt sections/transcript/response format/tools/parallel/permission rules; model/modality/variant resolution; session create/reuse/fresh replay/stale session retry; subscription-before-prompt; stale frame drop/epoch floor/unorderable terminal hold; step snapshot reconciliation split across deltas and stop delimiter across boundary; interrupted finish/cancelled; bridged tool finish precedence; native tool events; usage/cost; first-token watchdog liveness/rearm/sawText; event grace recovery vs fail event_stream_lost; disconnect/cancel before create/during prompt/mid-stream; session cleanup on failure/stateless/reuse; queue overflow; collect aggregation longer-snapshot rule.
- [ ] **Step 2:** Run `cargo test --test completion_test`; expect failures.
- [ ] **Step 3:** Implement core with an async stream/state machine (no blocking sleep; timers in `tokio::select!`), keeping the wrapper seam for Task 12. Port exact prompt wording, event type strings, finish mapping and error codes from TS.
- [ ] **Step 4:** Run `cargo test --test completion_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/completion.rs tests/completion_test.rs && git commit -m "feat(rust): port completion orchestrator core"`.

### Task 12: Completion operational wrapper, fallback and turn cancellation

**Files:**
- Modify: `src/upstream/completion.rs` (operational wrapper, `run_completion`, `collect_completion`, `CompletionRunner` trait)
- Test: `tests/completion_wrapper_test.rs`
- Reference: `src/upstream/completion.ts` wrapper section, `src/context.ts`, `docs/ARCHITECTURE.md` §3, §4.3, `test/completion.test.ts`, `test/http-proposals.test.ts`, `test/regressions.test.ts`

**Interfaces:**
- Produces: `CompletionRunner` trait with `run(&self, request, options) -> EventStream` and `collect(&self, request, options) -> Pin<Box<dyn Future<Output = Result<CollectedCompletion, ApiError>> + Send>>`; `Orchestrator` implementing it; public `run_completion`/`collect_completion` wrapper around the core; `TurnRegistry`/`UsageLedger` integration.
- Key decisions: active-completions/TTFT metrics from admission to first visible text/reasoning/tool content; opt-in fallback candidates from `config.model_fallbacks` only on retryable 429/502/503 rate-limit/overload/unavailable errors and only before any event emitted; never fallback on cancel/auth/timeout or after output; start event carries `fallback_from`/`fallback_attempts`; operator cancel aborts combined signal with `request_cancelled` and removes turn; one audit log line `completion finished` with ids/outcome/bounded error code/duration/TTFT/token classes/cost, never content/secrets; each admitted turn settles ledger exactly once; abandonment settles cancelled.

- [ ] **Step 1:** Add tests: fallback eligibility matrix/order/healthy preference/no fallback after output or cancel/auth/timeout; fallback metadata in start/collected; active/TTFT metrics; operator cancel by turn/request id; ledger settlement exactly once on success/error/cancel/abandonment; audit log fields and secret/prompt absence.
- [ ] **Step 2:** Run `cargo test --test completion_wrapper_test`; expect failures.
- [ ] **Step 3:** Implement wrapper around core, turn registration/cancellation select, fallback loop, metrics/ledger/audit settlement guard.
- [ ] **Step 4:** Run `cargo test --test completion_wrapper_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/upstream/completion.rs tests/completion_wrapper_test.rs && git commit -m "feat(rust): add completion fallback, accounting and cancellation"`.

### Task 13: Media pipeline and shared media drafts

**Files:**
- Create: `src/media/mod.rs`, `src/media/mime.rs`, `src/media/resolve.rs`
- Create: `src/adapter/common/media.rs`
- Test: `tests/media_test.rs`
- Reference: `src/media/*.ts`, `src/adapter/common/media.ts`, `docs/ARCHITECTURE.md` §4.5, `test/media.test.ts`, `test/media-proposals.test.ts`, `test/media-regressions-5.test.ts`, `test/security-6.test.ts`

**Interfaces:**
- Produces: `MediaSource`, `ResolveOptions`, `OmissionReason`, `OmittedAttachment`, `MediaBudgetLimits`, `MediaBudget`, `create_media_budget`, `AttachmentOmittedError`, `resolve_attachment`, `resolve_attachments`, `ResolveAttachmentsOptions`, `ResolveAttachmentsResult`, `describe_url`, `assert_encoded_source_valid`, `format_omission_note`, `build_data_uri`, `is_private_host`, `is_within_roots`, `set_media_logger`; MIME helpers `kind_from_mime`, `sniff_mime`, `is_valid_mime_type`, `normalise_mime_type`, `is_image/audio/video/pdf/textual`, `extension_to_mime`, `mime_from_file_name`, `normalise`; `MessageMediaDraft`, `resolve_message_media`, `record_attachment_omission`, `is_data_uri`, `media_source_from_url`, `media_marker`, `assert_image_detail_auto`.
- Key decisions: remote allowed only if configured; private hosts blocked by default; manual redirects with per-hop re-validation and https→http refusal; DNS validated once per hop and all addresses pinned via custom reqwest resolver; `accept-encoding: identity`, reject non-identity content-encoding; media timeout+caller cancel cover DNS/connect/read; bounded streaming downloads and local reads; realpath→root check→`O_NOFOLLOW`/platform fallback→fstat/read; Linux `/proc/self/fd` recheck; Windows lstat dev/ino check; fixed error classes with transport detail only to logger; exact host normalisation for IPv4 WHATWG spellings/IPv6 zones/transition prefixes/metadata ranges; MIME grammar validation/sniffing BMP plausibility; budget slot claimed synchronously, bytes charged on completion, bounded pool (4 default/8 max), declaration-order output, first hard failure cancels siblings and caller signal; tool-result media attached to enclosing user turn; no credential/query in `origin`/omission placeholder.

- [ ] **Step 1:** Add tests: MIME valid/invalid/sniff/BMP/data URI/build; private-host table incl. `0177.0.0.1`, `0x7f.0.0.1`, integer, shorthand, IPv6 zones/full/compressed/mapped/transition prefixes/trailing-dot localhost; scheme allow-list, redirects per-hop/downgrade/max hops, DNS rebinding pinning (fake resolver), compressed rejection, size cap/streaming, timeout/cancel; local disabled/root escape/realpath/symlink/TOCTOU platform tests; budget count/bytes ordering/concurrency/omission notes; message media drafts/tool-result attachment; secret-free errors/origins.
- [ ] **Step 2:** Run `cargo test --test media_test`; expect failures.
- [ ] **Step 3:** Implement MIME/resolver/drafts using the shared TLS helper from Task 6, reqwest custom DNS resolver + manual no-redirect loop, `tokio::fs`/`spawn_blocking` for local fd-safe read; port exact rules and error codes.
- [ ] **Step 4:** Run `cargo test --test media_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/media src/adapter/common/media.rs tests/media_test.rs && git commit -m "feat(rust): port media resolution and SSRF protections"`.

### Task 14: Auth, path classification, rate limits, CORS/request IDs, drain, idempotency

**Files:**
- Create: `src/auth.rs`, `src/http/mod.rs`, `src/http/rate_limit.rs`, `src/http/drain.rs`, `src/http/idempotency.rs`
- Create: `tests/fixtures/idempotency-v1.jsonl`
- Test: `tests/http_controls_test.rs`
- Reference: `src/auth.ts`, `src/http/rateLimit.ts`, `src/http/drain.ts`, `src/http/idempotency.ts`, `docs/ARCHITECTURE.md` §4.7, §5, `test/auth-surface.test.ts`, `test/http-guards.test.ts`, `test/http-regressions-5.test.ts`, `test/http-proposals.test.ts`, `test/security-6.test.ts`

**Interfaces:**
- Produces: `PathClass`/`classify_path`, `is_public_path`, `is_anthropic_surface`, `is_model_executing_path`, `require_api_key`, `request_key_fingerprint`, admin-key and metrics-token checks, `auth_required`; `RateLimiters`, `create_rate_limiters(config, record_rejection)`, `require_rate_limit`, `charge_failed_auth`, `was_auth_rate_limited`, `RateLimitScope`; `DrainController` (`draining`, `drain()`, `resume()`, idempotent); `IdempotencyStore` (`new`, `handle`, `abandon`, capture JSON/SSE raw, replay, disconnect/oversize release, persistence JSONL); CORS helper (`apply_cors_headers`, allowed headers/expose `x-request-id, retry-after`, append vary, OPTIONS 204), request-id validation/generation (`^[A-Za-z0-9._:-]{1,128}$`, UUID otherwise), trust-proxy client-IP resolution (false/true/hops/CIDRs).
- Key decisions: classify on matched/percent-decoded route, never raw URL; public paths exempt auth+rate and reject declared bodies; admin keys replace general keys when configured; metrics public only GET/HEAD credential-less and no metrics token; timing-safe compare; key policies keyed by fingerprint; idempotency 10min/1000 entries/2MiB response/64MiB total, four model POST routes, only representation headers replayed, current request id + `idempotency-replayed: true`, admission/rejections not cached, replay bypasses key admission.

- [ ] **Step 1:** Add tests: public/admin/metrics/anthropic path classification incl. percent-encoded `/%61dmin/config` and bad `%FF`; auth header forms Bearer/x-api-key/admin/metrics token/no-auth/query key rejection; timing-safe behavior; rate-limit token bucket per key/IP/admin/failed-auth/metrics, retry-after, 429 envelopes; key policy rpm/burst/model/concurrent/budget admission; trust proxy modes; CORS allowed/disallowed/preflight/vary append; request-id validation/generation; drain idempotent and route exclusions; idempotency JSON/SSE replay headers/current id/expiry/cap/eviction/disconnect/oversize/persistence/reset.
- [ ] **Step 2:** Run `cargo test --test http_controls_test`; expect failures.
- [ ] **Step 3:** Implement controls with atomic/mutex state, timing-safe compare, cancellation-safe capture and atomic persistence; port exact messages/codes/limits.
- [ ] **Step 4:** Run `cargo test --test http_controls_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/auth.rs src/http tests/http_controls_test.rs tests/fixtures/idempotency-v1.jsonl && git commit -m "feat(rust): port auth, limits, drain and idempotency controls"`.

### Task 15: HTTP pipeline primitives — SSE writer, timeouts, disconnect, shutdown, error rendering

**Files:**
- Create: `src/http/sse.rs`, `src/http/timeout.rs`, `src/http/disconnect.rs`, `src/http/shutdown.rs`
- Test: `tests/http_stream_test.rs`
- Reference: `src/http/sse.ts`, `src/http/timeout.ts`, `src/http/disconnect.ts`, `src/http/shutdown.ts`, `src/server.ts`, `docs/ARCHITECTURE.md` §4.6, §5, `test/disconnect.test.ts`, `test/shutdown.test.ts`, `test/http-regressions-5.test.ts`

**Interfaces:**
- Produces: `SseWriter` (`new`, `head`, `frame`, `comment`, `heartbeat`, `drain`, `close`, `closed_signal`, `is_stalled`; `sse_writer_options(config)`; `combine_stream_signal(signal, writer)`); headers merge behavior for hijacked/streaming responses; heartbeat interval clamp; backpressure drain timeout default 5s; stalled writer closes/aborts/drops later frames/destroys socket; `create_disconnect_signal` from response connection close; body deadline arm/clear and buffered request timeout; `shutdown(deps, server, drain_ms)` bounded graceful close with force-close of hijacked/idle after deadline and terminal upstream shutdown; `AppErrorRenderer` producing OpenAI vs Anthropic error envelopes and not-found handling, retry-after, request-id/CORS retention, malformed framework error mapping.
- Key decisions: writer created lazily only after validation; `activeStreams` balance helper guard; `SseWriter` never queues unbounded frames; backpressure deadline stops producer via closed signal; disconnect fires on response connection close not request body close; shutdown clears timers/drains then force-closes and exits; framework-style malformed-request errors keep branchable code and status while hiding internal message.

- [ ] **Step 1:** Add tests over real loopback HTTP/TCP and in-memory sinks: exact SSE bytes/frames/headers/comments/heartbeats; lazy head/headers merge; slow-reader backpressure and drain-timeout stall behavior (writer closed, producer cancelled, socket destroyed, later frames dropped); disconnect signal fires and cancels turn; body deadline/timeouts; shutdown graceful vs deadline force-close incl. SSE; OpenAI/Anthropic error/not-found rendering, retry-after, CORS/request-id and metrics close fallback.
- [ ] **Step 2:** Run `cargo test --test http_stream_test`; expect failures.
- [ ] **Step 3:** Implement with axum/hyper body streams, `tokio::select!`, cancellation tokens, socket handles/graceful shutdown; do not buffer whole SSE response.
- [ ] **Step 4:** Run `cargo test --test http_stream_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/http/sse.rs src/http/timeout.rs src/http/disconnect.rs src/http/shutdown.rs tests/http_stream_test.rs && git commit -m "feat(rust): add SSE, timeout, disconnect and shutdown primitives"`.

### Task 16: OpenAI adapters

**Files:**
- Create: `src/adapter/openai/mod.rs`, `shared.rs`, `chat.rs`, `responses.rs`, `input_tokens.rs`, `completions.rs`, `models.rs`, `embeddings.rs`
- Test: `tests/openai_adapters_test.rs`
- Reference: `src/adapter/openai/*.ts`, `docs/API.md` OpenAI sections, `docs/ARCHITECTURE.md` §4.6, §6, `test/openai-validation.test.ts`, `test/adapter-proposals.test.ts`, `test/adapter-headers.test.ts`, `test/parity.test.ts`, `test/http-regressions-5.test.ts`

**Interfaces:**
- Produces: route registration functions `register_openai_*_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>>` (handlers extract `State<Arc<AppContext>>`) for `POST /v1/chat/completions`, `POST /v1/responses`, `POST /v1/responses/input_tokens`, `POST /v1/completions`, `GET /v1/models`, `/v1/models/{id}`, `/v1/models/*`, `POST /v1/embeddings`; shared OpenAI error frames, finish/usage mapping, `x_opencode` extension, unsupported-field/media-role/audio-MIME validation, model listing shaping.
- Key decisions: buffered and streamed parity; stream writer lazy/closed/balanced; extract caller headers `x-conversation-id` and `x-opencode-agent` into the internal request; chat reasoning fields (`reasoning_content` + optional `reasoning` alias), tool calls envelopes, stop truncation; Responses typed SSE sequence/output item ordering/status/incomplete/failed/usage null rules/echo instructions/effective text format/truncation auto drop; legacy completions single prompt only/n=1/echo rejected/text_completion frames; input_tokens estimate; embeddings 501; models extensions and enabled/allowed/health filtering; OpenAI unapplied generation knobs listed in `x_opencode.unapplied`; unsupported fields rejected 400 `unsupported_parameter` with `param`; validation errors 400 `invalid_request`.

- [ ] **Step 1:** Add validation and route tests with scripted `CompletionRunner`: valid/invalid bodies per endpoint (incl. null unset fields, modalities/audio/logprobs/previous_response_id/strict schema/tool_choice/stop caps/prompt array/echo/n), streamed+buffered wire shapes, headers/request-id/CORS/error envelopes, reasoning aliases, tool calls/finish reason, usage/cache mapping, Responses event ordering/incomplete/failed/usage-null/truncation, models list/get/wildcard/disabled, embeddings 501, metrics active streams balance, client disconnect cancels.
- [ ] **Step 2:** Run `cargo test --test openai_adapters_test`; expect failures.
- [ ] **Step 3:** Implement schemas/validation with serde + explicit checks (preserve zod error messages/param paths where tested), adapter shaping and SSE emission; all model calls through `ctx.completion`.
- [ ] **Step 4:** Run `cargo test --test openai_adapters_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/adapter/openai tests/openai_adapters_test.rs && git commit -m "feat(rust): port OpenAI-compatible adapters"`.

### Task 17: Anthropic adapters

**Files:**
- Create: `src/adapter/anthropic/mod.rs`, `messages.rs`, `count_tokens.rs`
- Test: `tests/anthropic_adapters_test.rs`
- Reference: `src/adapter/anthropic/*.ts`, `docs/API.md` Anthropic sections, `docs/ARCHITECTURE.md` §4.6, §6, `test/anthropic-regressions-5.test.ts`, `test/adapter-proposals.test.ts`, `test/parity.test.ts`, `test/media-proposals.test.ts`

**Interfaces:**
- Produces: `register_anthropic_message_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>>`, `register_anthropic_count_token_routes(router: Router<Arc<AppContext>>) -> Router<Arc<AppContext>>`; Anthropic content/block conversion, thinking/signature, stop_sequences, tool_use/tool_result media, error/event envelopes, mixed token estimate (1 per CJK char, chars/4 otherwise).
- Key decisions: extract caller headers `x-conversation-id` and `x-opencode-agent` into the internal request; accepts standard thinking + non-standard effort aliases with precedence thinking > output_config.effort, output_config.format mapping, max budget cap; reasoning signature deterministic from gateway message id in both streamed (`signature_delta` before block stop) and buffered paths; stop_sequences truncates assistant text and sets stop_reason/stop_sequence while usage counts full turn and session reuse compares stored prefix excluding echoed assistant; buffered failed turn `502 api_error`, streamed terminal `error` (never normal delta/stop); cancelled `end_turn` + `x_opencode.interrupted: true`; media/tool-result attachment to user turn + markers; count_tokens estimate no upstream call; Anthropic error envelope only for `/v1/messages*`.

- [ ] **Step 1:** Add tests with scripted runner: message/tool/thinking/content parsing, unsupported fields/errors, streaming SSE event order (message_start/content blocks/signature/deltas/stop/usage), buffered shape, stop_sequences streaming+buffered + session prefix reuse, failed/cancelled mapping, tool_result media markers/attachments, count_tokens CJK/ASCII/mixed and no upstream call, error envelope selection, disconnect cancels.
- [ ] **Step 2:** Run `cargo test --test anthropic_adapters_test`; expect failures.
- [ ] **Step 3:** Implement adapter parsing/shaping and SSE; all model calls through `ctx.completion`.
- [ ] **Step 4:** Run `cargo test --test anthropic_adapters_test` and clippy; expect PASS.
- [ ] **Step 5:** Commit: `git add src/adapter/anthropic tests/anthropic_adapters_test.rs && git commit -m "feat(rust): port Anthropic-compatible adapters"`.

### Task 18: Operations routes, app context, server assembly, startup/shutdown

**Files:**
- Create: `src/context.rs`, `src/server.rs`, `src/routes/mod.rs`, `src/routes/health.rs`, `src/routes/metrics.rs`, `src/routes/admin.rs`
- Modify: `src/lib.rs`, `src/main.rs`, `src/http/shutdown.rs`
- Test: `tests/server_operations_test.rs`
- Reference: `src/server.ts`, `src/context.ts`, `src/routes/*.ts`, `src/index.ts`, `docs/ARCHITECTURE.md` §1, §4.7, §5, `test/health.test.ts`, `test/metrics.test.ts`, `test/http-proposals.test.ts`, `test/http-metrics.test.ts`, `test/shutdown.test.ts`

**Interfaces:**
- Produces: `AppContext { config, log, metrics, upstream, client, events, models, sessions, drain, usage, turns, completion }`; `build_server(ctx: Arc<AppContext>) -> axum::Router`; route registration for root index, `/health`, `/ready`, `/healthz`, `/metrics`, `/admin/status`, `/admin/config`, `/admin/models`, `/admin/events`, `/admin/models/refresh`, `/admin/sessions` GET/DELETE, `/admin/sessions/{key}`, `/admin/upstream/restart`, `/admin/events/reconnect`, `/admin/drain`, `/admin/resume`, `/admin/usage` GET/DELETE, `/admin/turns` GET/DELETE, `/admin/turns/by-request/{requestId}`, `/admin/turns/{turnId}`; ordered middleware pipeline equivalent to `server.ts` hooks; `main` startup `.env` load/config validation/warnings/data dirs/logger/metrics/warmup/signal handlers before warmup; CLI dispatch: no args starts the gateway, `setup [--random] [--force]` ports `scripts/init-env.mjs` behavior/exit codes (unknown flag exit 2); graceful bounded shutdown + terminal upstream shutdown.
- Key decisions: exact route index list/order from `server.ts`; health public with uptime/upstream snapshot; ready checks endpoint+cached models≥1+event connected when started, draining 503; metrics auth exemption rules and Prometheus content type; admin secret redaction/config effective shape; upstream restart cooldown; event reconnect; sessions clear/delete/list; drain/resume; usage/turn cancellation; middleware order (request-id/metrics close fallback → CORS → body deadline/public-body guard → OPTIONS → auth → rate limit → drain → body limit/parse → timeout → idempotency → key admission → handler → error/not-found); exit path terminal vs admin stop non-terminal; register signals before warmup.

- [ ] **Step 1:** Add route tests with `build_server(ctx)`/`tower::ServiceExt::oneshot` or loopback: root index exact; health/ready/healthz status/payloads incl. draining/cached-empty/event-disconnected; metrics auth/public/token and exposition; all admin GET/POST/DELETE payloads, secret redaction, idempotent drain/resume, cooldown, session clear/list/delete, turn cancel by id/request/all, usage reset, event reconnect, upstream restart; middleware order/body limit/JSON parse error/public body reject/OPTIONS/not-found/error envelopes/CORS/request-id/metrics accounting; signal/shutdown bounded close.
- [ ] **Step 2:** Run `cargo test --test server_operations_test`; expect failures.
- [ ] **Step 3:** Implement AppContext/server/router/middleware/routes/startup/main. Wire production completion runner using real orchestrator; ensure no adapter calls upstream directly.
- [ ] **Step 4:** Run `cargo test --test server_operations_test`, clippy, and `cargo build --release`; expect PASS. Start release binary with temp data dir/fake upstream and curl `/health`/`/ready` manually as smoke.
- [ ] **Step 5:** Commit: `git add src/context.rs src/server.rs src/routes src/lib.rs src/main.rs src/http/shutdown.rs tests/server_operations_test.rs && git commit -m "feat(rust): assemble gateway server and operations routes"`.

### Task 19: Differential parity suite, golden fixtures, divergence fixes

**Files:**
- Create: `tests/parity_chat.rs`, `tests/parity_responses.rs`, `tests/parity_anthropic.rs`, `tests/parity_operations.rs`, `tests/parity_errors.rs`, `tests/parity_security.rs`, `tests/parity_process.rs`
- Create: `tests/golden_fixtures.rs`, `tests/fixtures/parity/*.json`
- Modify: `tests/support/dual_gateway.rs` (scenario matrix + explicit normalization allowlist)
- Test: above
- Reference: all `docs/API.md`, `docs/CONFIGURATION.md`, existing `test/*.test.ts`, spec §7.6 and §8

**Interfaces:**
- Consumes: Node oracle and Rust binary, `FakeUpstream`, `FakeCli`, `tests/support/dual_gateway`.
- Produces: differential scenario runner comparing (a) upstream requests received, (b) client status/headers/body/SSE frames, (c) persisted files, (d) metrics exposition, with only §7.6 + dynamic-field normalizations explicitly listed; `UPDATE_GOLDENS=1` writes Node oracle outputs into `tests/fixtures/parity/*.json`; default `cargo test --test golden_fixtures` replays Rust against fixtures with no Node dependency; parity test targets remain oracle-dependent and are deleted at Task 20.
- Key decisions: scenarios cover every endpoint buffered+streamed, auth/limits/policies/idempotency/drain/admin/health/metrics, config matrix/defaults/env variations, session reuse/fresh/stale/persistence/stateless/leftovers, fallback, cancellation/disconnect, SSE reconnect/grace/idle/queue overflow/malformed frames, tool bridge/reasoning/stop/response-format, media remote/local/SSRF/budgets, process spawn/discovery/redaction/rotation/restart/shutdown. Add a static architecture guard test scanning Rust sources so adapters never import/use `OpencodeClient`/reqwest directly and only the completion orchestrator calls `runCompletion`/client for completion work. A mismatch gets a focused regression test and Rust fix; do not change Node oracle or broaden normalization without documenting it in the harness and spec if semantic.

- [ ] **Step 1:** Build the scenario matrix and comparison helpers; add one smoke differential per file; run `cargo test --test parity_chat` etc.; expect mismatches (document each in the task log before fixing).
- [ ] **Step 2:** For each mismatch: add a minimal failing Rust regression test in the owning module test target, fix Rust (never edit TS oracle), rerun both test and parity target, commit with `fix(rust): ...` or `feat(rust): ...`.
- [ ] **Step 3:** Generate golden fixtures from the Node oracle (`UPDATE_GOLDENS=1 cargo test --test parity_*`), then run `cargo test --test golden_fixtures`; expect PASS without Node.
- [ ] **Step 4:** Run all Rust tests (`cargo test`), existing oracle `pnpm test`, `pnpm typecheck`, `cargo clippy --all-targets -- -D warnings`, `cargo fmt --check`; expect all PASS and zero unexplained parity diffs.
- [ ] **Step 5:** Commit: `git add tests && git commit -m "test(rust): add differential parity suite and golden fixtures"`.

### Task 20: Packaging, CI, docs, switchover and final verification

**Files:**
- Modify: `Dockerfile`, `docker-compose.yml`, `.dockerignore`, `.github/workflows/ci.yml`, `.github/dependabot.yml`, `.env.example` (only if comments/docs mention Node; keep vars/defaults identical), `README.md`, `CONTRIBUTING.md`, `AGENTS.md`, `docs/ARCHITECTURE.md`, `docs/API.md`, `docs/CONFIGURATION.md`, `docs/VERIFICATION.md`, `LICENSE` (only if Rust attribution needed)
- Create: `tests/smoke_release.rs`, `.github/workflows/` updates for Rust toolchain/cargo cache/audit/deny if configured
- Delete: TypeScript `src/**/*.ts`, `test/**/*.test.ts`, Node-only test helpers, `package.json`, `pnpm-lock.yaml`, `pnpm-workspace.yaml`, `tsconfig*.json`, `vitest.config.ts`, `commitlint.config.mjs` (replace commitlint gate with a Rust/native or CI script that preserves Conventional Commit enforcement), Node-only `scripts/*.mjs` not needed by the Rust project, `dist/` artifacts, oracle-only parity tests (`tests/parity_*.rs`, `tests/oracle_smoke.rs`) after goldens exist
- Keep: `scripts` needed for commit linting or replace them; docs/superpowers specs/plans history

**Interfaces:**
- Consumes: all Rust code/tests and parity gate.
- Produces: Rust-only repository with `Cargo.toml`/`Cargo.lock`; `cargo build --release` → `target/release/opencode-api`; `cargo test`, `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`; `tests/smoke_release.rs` boots the release binary, waits for `/health`, asserts `200`/`status: ok` and clean shutdown; multi-stage Dockerfile using Rust builder + slim runtime with CA certs and OpenCode CLI requirement documented; CI runs fmt, clippy, test, release build/smoke, dependency audit, commit-message lint on Linux + Windows matrix.
- Key decisions: delete Node only after Task 19 gate; preserve env var names/defaults and default key; docs rewritten in English for Rust architecture, commands, dependencies, compatibility boundaries (incl. no `NODE_OPTIONS`/`NODE_TLS_REJECT_UNAUTHORIZED`, `NODE_EXTRA_CA_CERTS` support, v1 state rollback), and verification evidence; Conventional Commits enforced without Node if commitlint removed.

- [ ] **Step 1:** Add `tests/smoke_release.rs`; verify it fails against a missing/wrong binary; implement release smoke and `cargo build --release`; expect PASS.
- [ ] **Step 2:** Update Dockerfile/CI/scripts/docs for Rust; remove Node implementation and oracle-dependent tests only after confirming `cargo test --test golden_fixtures` passes and oracle `pnpm test`/`pnpm typecheck` were green at Task 19. Delete files with `git rm` and update `.gitignore` for `target/`.
- [ ] **Step 3:** From a clean state run: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `cargo build --release`, `cargo test --test smoke_release`, `cargo audit` (or configured dependency audit command); expect all PASS. Boot release binary with temp env and verify `/`, `/health`, `/ready`, `/metrics`; verify no Node/TS files remain (`git ls-files` check).
- [ ] **Step 4:** Review final diff for no accidental behavior changes, no secrets/scratch files, docs consistency; run `git status --short`; expect only intended files.
- [ ] **Step 5:** Commit: `git add -A && git commit -m "chore(rust): switch runtime and packaging to Rust"`. Do not push or merge unless requested; report branch/commits and verification evidence.

## Self-review notes

- **Spec coverage:** every spec section maps to a task: compatibility boundaries/logs/CA/rollback (§7.6) in Tasks 3/6/8/10/14/20; parity strategy (§8) in Task 19; migration phases (§9) across Tasks 1–20; risks (§10) covered by dedicated failure/security tests; non-goals/anti-goals enforced by global constraints and final diff review.
- **Review Focus mapping:** SSE/frame boundaries → Tasks 4/9/11/15/19; cancellation → Tasks 11/12/15/16/17/19; SSRF/local files → Task 13; tool bridge chunking → Task 4; state/idempotency → Tasks 8/10/14/19.
- **Type consistency:** `CancelToken` is `tokio_util::sync::CancellationToken` (exported from `lib.rs` in Task 1); `EventStream` is `Pin<Box<dyn Stream<Item = CompletionEvent> + Send>>`; `CompletionRunner` is the single seam adapters use; `UpstreamControl` is implemented by `UpstreamProcess` and consumed by `OpencodeClient`; all adapter registration names and `Router<Arc<AppContext>>` signatures match Task 18.
