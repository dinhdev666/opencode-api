# Improvement Proposals

Audit date: 2026-12-28
Repository: `opencode-api` (Rust 2021, baseline commit `382a3e0`)
Baseline: `cargo test --quiet` passed on the audit checkout.

This file is a prioritized backlog derived from a read-only review of the source,
tests, documentation, configuration, and CI workflows. Every item has a location,
a concrete problem statement, and a remediation direction. Mark each item's
checkbox and status as `Completed` (or `Dropped` with a reason) when it is
handled.

Status legend: `[ ] Pending` · `[x] Completed`

## 1. Bugs

### [ ] BUG-01 — Make admin in-flight latches cancellation-safe
- **Status:** Pending
- **Location:** `src/routes/admin.rs:490-501`, `src/routes/admin.rs:559-568`
- **Problem:** `restart_in_flight` and `reconnect_in_flight` are set before awaiting
  `stop()`/`resolve()` or `events.stop()`/`start()` and cleared only on normal
  completion. The request-timeout or client-disconnect path drops the handler future,
  leaving the flag stuck; every later operation answers `429 operation_in_progress`
  until process restart. A cancelled restart can also leave the upstream stopped.
- **Fix direction:** Hold an RAII guard owning the `Arc<AdminState>` and clear the
  matching flag in `Drop` (or run the operation in a supervised task with its own
  guard). Add a regression that drops the handler future while an operation is
  pending and asserts the next request is admitted.

### [ ] BUG-02 — Stop duplicate idempotency waiters on client disconnect
- **Status:** Pending
- **Location:** `src/server.rs:1327-1337`, `src/server.rs:1511-1520`,
  `src/http/idempotency.rs:1037-1049`
- **Problem:** The middleware installs a `ConnectionLifecycle`, but
  `IdempotencyStore::handle()` waits only on `entry.settled.changed()`. A duplicate
  request with a long-running streaming owner has no request timeout (`stream: true`)
  and never observes the disconnect signal. Waiter tasks can remain parked after the
  caller leaves, and they bypass the per-key concurrency lease because admission runs
  after idempotency handling.
- **Fix direction:** Pass a cancellation token or lifecycle into `handle()` and race
  the wait loop against `close_token().cancelled()`; also bound the wait with a
  documented deadline if appropriate. Add a test with a gated owner, a duplicate
  waiter, and a waiter disconnect, asserting no parked waiter remains.

### [ ] BUG-03 — Restrict per-key admission to matched model-executing POSTs
- **Status:** Pending
- **Location:** `src/auth.rs:295-298`, `src/server.rs:1572-1581`,
  `src/server.rs:1604-1608`; compare `src/http/drain.rs:118-128`
- **Problem:** `model_executing` is derived from the path alone, and admission runs
  before the not-found branch. `GET /v1/chat/completions` with a budgeted key reaches
  `KeyPolicyTracker::admit()`, so an exhausted budget or full concurrency cap changes
  the correct `404` into `429 key_budget_exceeded`/`key_concurrency_exceeded`.
  Eligible non-POST requests also acquire and drop a lease unnecessarily.
- **Fix direction:** Require `method == "POST"` and a matched model-executing route,
  and move admission after the not-found check. Regression: with `tokenBudget: 0` or
  a full concurrency cap, `GET /v1/chat/completions` must return `404` without
  mutating the tracker.

### [ ] BUG-04 — Track whether response headers were actually sent for HTTP metrics
- **Status:** Pending
- **Location:** `src/server.rs:829-870`, `src/server.rs:895-918`,
  `src/server.rs:1011-1024`, `src/server.rs:1659-1660`; compare
  `src/http/mod.rs:479-492`
- **Problem:** `MetricsGuard::set_status()` records the intended handler status
  before the response head is written. `respond_api_error()` calls
  `record_status()` immediately, and `GuardBodyStream::complete(false)` records the
  stored status even if the peer closed before headers. The v1 close-fallback contract
  requires `499` for a routed connection that dies before headers are sent.
- **Fix direction:** Separate handler status from an explicit `headers_sent` bit set
  only when the transport accepts/writes the response head (or the first body poll
  after head serialization). On a close/drop with no sent head, record `499`; route
  early-error responses through the same wrapper. Add an integration test with a
  controllable response writer, not only a recorder unit test.

### [x] BUG-05 — Bound the HTTP `method` metric label
- **Status:** Completed
- **Location:** `src/http/mod.rs:511-526`, `src/metrics/registry.rs:208-243`,
  `src/metrics/registry.rs:1127-1141`
- **Problem:** `HttpMetricsRecorder::record()` passes the raw request method into
  `http_requests_total` and `http_request_duration_seconds`. `SeriesSet` never evicts
  series and only `error_code` is filtered. Clients can send distinct extension
  methods (including on public `/health`), creating a permanent counter series and
  15 histogram bucket series per method token and defeating the bounded-metrics
  contract.
- **Fix direction:** Normalize `method` at the metric boundary with a closed
  allowlist (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`, `other`).
  Add a regression asserting arbitrary extension methods fold into one series.

### [ ] BUG-06 — Do not poison model health or trigger fallbacks for event-stream failures
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:726-735`,
  `src/upstream/completion.rs:1062-1078`, `src/upstream/health.rs:326-345`,
  `src/upstream/completion.rs:2166-2171`, `src/upstream/completion.rs:2305-2309`
- **Problem:** Gateway-local `event_stream_unavailable` and `event_stream_lost` are
  status `503`. The wrapper records every error as a model failure, and both retry
  classifiers accept any `503`. A hub outage opens cooldowns for healthy models and
  walks fallback chains (creating/deleting sessions) even though the provider was
  never implicated.
- **Fix direction:** Classify model/provider failures explicitly and exclude
  gateway-local event-stream codes before status-based fallback/health checks. Add a
  test for an event-hub outage with a fallback chain and assert health remains clean.

### [ ] BUG-07 — Reject intermediate steps during gap recovery
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:2993-3000`,
  `src/upstream/completion.rs:2691-2703`, `docs/ARCHITECTURE.md:170-171`
- **Problem:** Recovery treats any assistant message with `finish`, `time.completed`,
  or `error` as turn-terminal. An intermediate step ending with `finish:
  "tool-calls"` is completed on the message object while the next agent step is still
  pending; gap recovery can return that truncated step as a successful turn and
  commit the sticky session while upstream is still running.
- **Fix direction:** Require execution-level terminal proof and reject intermediate
  `tool-calls` steps unless no further step can arrive. If finality cannot be proven,
  fail with `event_stream_lost`. Add a multi-message recovery regression.

### [ ] BUG-08 — Process orderable terminal-only frames instead of holding them forever
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:2353-2367`,
  `src/upstream/completion.rs:2411-2416`
- **Problem:** Stale filtering drops only frames with a sane `created < turn_floor`,
  but the hold branch ignores `created` and stores every terminal-only frame when no
  nonterminal frame has been seen. If the first received frame is a current
  `session.execution.failed`, `session.idle`, `session.step.ended`, or
  `session.step.failed`, it is held and never replayed, turning an immediate terminal
  result into a timeout.
- **Fix direction:** Hold only genuinely unorderable frames (missing or non-epoch
  `created`). Process terminal-only frames whose `created >= turn_floor`. Add tests for
  both timed and untimed terminal-first frames.

### [ ] BUG-09 — Settle fallback model and fallback metadata from the final attempt
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:546`, `src/upstream/completion.rs:564`,
  `src/upstream/completion.rs:690-701`, `src/upstream/completion.rs:759-767`,
  `src/upstream/completion.rs:898-949`
- **Problem:** `self.model` starts as the requested model and changes only on a
  `Start` event; `used_fallback` is set true for any non-requested candidate and is
  never reset. If a fallback fails before `Start`, the ledger/audit blame the
  requested primary never attempted. If a fallback fails retryably and the primary
  later answers, the audit reports `fallbackFrom=primary` while the wire reports no
  fallback.
- **Fix direction:** Track attempted and final candidates per attempt, derive the
  ledger/audit model from the final answering candidate, and set fallback metadata
  only when a non-requested candidate actually answered. Add both regression cases.

### [ ] BUG-10 — Normalize model-health keys to canonical base model ids
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:677-687`,
  `src/upstream/completion.rs:725-730`, `src/upstream/completion.rs:793-797`,
  `src/upstream/models.rs:237-250`, `src/upstream/models.rs:594-639`
- **Problem:** Health lookup/record uses the raw candidate string. Resolution applies
  aliases, strips `#variant`, and maps bare/display names to `provider/model`. A
  cooldown recorded under the canonical id is bypassed by an alias, bare id, display
  name, or `model#variant`; success under one spelling does not clear another.
- **Fix direction:** Resolve/normalize every health key to the canonical base model
  before lookup and record. Add alias/variant cooldown tests.

### [ ] BUG-11 — Make `ensure_connected()` cancellation-aware and waiter-cleanup safe
- **Status:** Pending
- **Location:** `src/upstream/events.rs:904-935`,
  `src/upstream/completion.rs:2156-2185`
- **Problem:** `ensure_connected()` registers a waiter and removes it only after the
  timeout future resumes. Completion's connect wait selects only on
  `consumer_cancel`, so a caller/operator cancellation can wait up to 5 seconds.
  Dropping the future early leaves the waiter sender in the shared `waiters` vector
  until a later connect/stop; repeated cancellations during an outage grow the list.
- **Fix direction:** Race against the unified effective cancel token and remove the
  waiter with an RAII drop guard. Add tests for operator cancel during connect and
  dropped future cleanup.

### [x] BUG-12 — Disable proxy use for the local readiness probe
- **Status:** Completed
- **Location:** `src/upstream/health.rs:22-37`; compare
  `src/upstream/client.rs:772-777`
- **Problem:** `probe_local_ready()` builds a reqwest client without `.no_proxy()`.
  Reqwest's default proxy matcher honors `HTTP_PROXY`/`HTTPS_PROXY`, so a proxy
  environment without loopback in `NO_PROXY` can route `127.0.0.1:<port>/ready`
  through a proxy, causing false unhealthy or even false ready results.
- **Fix direction:** Add `.no_proxy()` to the probe client, matching the upstream and
  media clients. Add a test with proxy environment variables set.

### [ ] BUG-13 — Keep gap reconciliation inside the remaining request budget
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:2927-2940`,
  `src/upstream/completion.rs:2312-2316`
- **Problem:** Reconciliation timeout is `min(2000, remaining.max(250))`. The gap
  branch can issue a request even when `remaining <= 0`, exceeding
  `upstream_request_timeout_ms` by at least 250 ms before cleanup/interrupt.
- **Fix direction:** Skip reconciliation when the budget is exhausted and clamp the
  timeout to the remaining budget (or explicitly document and account for the bound).
  Add a delayed `/message` regression.

### [ ] BUG-14 — Avoid panicking on non-UTF-8 environment variables during discovery
- **Status:** Pending
- **Location:** `src/upstream/discovery.rs:55-67`, `src/upstream/process.rs:695`
- **Problem:** `DiscoveryContext::from_process()` uses `std::env::vars()`, which
  panics if any inherited key or value is not valid Unicode. A malformed environment
  entry crashes gateway startup or direct discovery calls.
- **Fix direction:** Iterate `std::env::vars_os()`, convert with `to_str()` or lossy
  `to_string_lossy()`, and keep `DiscoveryContext` total. Add a platform-gated test if
  practical.

### [ ] BUG-15 — Rediscover the OpenCode binary when a cached path disappears
- **Status:** Pending
- **Location:** `src/upstream/process.rs:700-701`,
  `src/upstream/process.rs:1444-1463`, `src/upstream/process.rs:1798-1809`
- **Problem:** The binary path is resolved once and only rediscovered when
  `state.binary.is_none()`. If the installation directory is removed or a version
  manager switches paths after startup, every spawn retries the stale path and gets
  `ENOENT`, backing off forever even when a valid `opencode` is now on `PATH`.
- **Fix direction:** On spawn failure such as `ENOENT`/`EACCES`, clear the cached path
  and rerun discovery once before reporting failure; keep explicit `OPENCODE_BIN`
  errors clear.

### [ ] BUG-16 — Do not let a dead `service.json` shadow a live second descriptor
- **Status:** Pending
- **Location:** `src/upstream/discovery.rs:229-271`,
  `src/upstream/process.rs:1340-1356`
- **Problem:** `read_service_descriptor()` returns the first URL-bearing descriptor
  without checking PID liveness. `default_discover()` then checks only that PID and
  returns `None` when dead, never trying the next candidate path. A stale state-dir
  descriptor can hide a live config-dir service.
- **Fix direction:** Expose/select descriptors by live PID, or skip dead-PID
  descriptors during discovery so the documented next-path fallback works. Add a
  two-descriptor regression.

### [ ] BUG-17 — Reap killed children before returning from stop/shutdown paths
- **Status:** Pending
- **Location:** `src/upstream/process.rs:832-877`,
  `src/upstream/process.rs:883-917`, `src/upstream/process.rs:965-995`
- **Problem:** After the grace timeout, `stop()` sends SIGKILL and returns without
  awaiting exit. `shutdown()` and `mark_stale()` also send Kill to remaining children
  without waiting. Admin restart can race a replacement against an unreaped child on
  the same port, and shutdown can return while a child is still alive, violating the
  documented child-lifecycle contract.
- **Fix direction:** After sending Kill, await each child's exit receiver with a
  bounded timeout and remove it from `live_children`; have `shutdown()` await every
  tracked child.

### [ ] BUG-18 — Fail closed when Linux opened-file path verification is unavailable
- **Status:** Pending
- **Location:** `src/media/resolve.rs:2282-2300`,
  `src/media/resolve.rs:2390-2401`, `src/media/resolve.rs:21-24`
- **Problem:** On Linux the `/proc/self/fd/<fd>` re-check runs only when
  `opened_path_of()` returns `Some`. If `/proc` is unavailable or restricted, the
  containment check is silently skipped, removing the only defense against a
  parent-directory symlink swap between canonicalization and open.
- **Fix direction:** Fail closed on Linux when the opened path cannot be resolved, or
  compare the opened handle's device/inode with pre-open canonical metadata. Add a
  test that forces lookup failure.

### [x] BUG-19 — Prevent duplicate reserved JSON keys in log lines
- **Status:** Completed
- **Location:** `src/logger.rs:541-573`, `src/main.rs:169-181`
- **Problem:** `format_json()` writes `level`, `time`, `service`, and `instance`,
  then appends all custom fields without deduplication. The startup listening event
  supplies `.string("service", SERVICE_NAME)`, producing `"service":"opencode-api"`
  twice. Custom `level`/`time`/`instance` fields can likewise collide and change
  parser precedence. The output is not unique-member JSON.
- **Fix direction:** Merge base and custom fields with explicit precedence (skip or
  replace reserved names), and add a raw-output assertion for the listening event.

### [ ] BUG-20 — Close the subscribe/check race in disconnect signals
- **Status:** Pending
- **Location:** `src/http/disconnect.rs:15-25`, `src/http/disconnect.rs:70-84`
- **Problem:** `create_disconnect_signal()` checks `events.is_destroyed()` before
  calling `events.subscribe_close(listener)`. For a `DisconnectEvents`
  implementation notified concurrently, a close between the check and subscription
  is missed and the returned token is never cancelled.
- **Fix direction:** Subscribe first, then re-check `is_destroyed()` (and cancel the
  token if destroyed), or make subscribe-and-check atomic in the trait contract. Add
  a concurrency regression using a controllable event source.

### [ ] BUG-21 — Validate inline media in `/v1/responses/input_tokens`
- **Status:** Pending
- **Location:** `src/adapter/openai/input_tokens.rs:26-47`,
  `src/adapter/openai/responses.rs:1751-1813`,
  `src/adapter/openai/responses.rs:2151-2178`; compare
  `src/adapter/anthropic/messages.rs:1087-1096` and `docs/API.md:543-546`
- **Problem:** The input-token endpoint runs `plan_responses_input()` and the media
  heuristic estimator but never calls `assert_encoded_source_valid()`. Malformed
  base64/data URIs or oversized inline attachments return `200` estimates even though
  `/v1/responses` rejects them with `400 invalid_attachment`/`attachment_too_large`.
- **Fix direction:** Validate planned `MediaSource`s with the same encoded-source
  checks and byte limits before estimating. Add parity tests for malformed and
  oversized inline media.

### [ ] BUG-22 — Preserve null/absent usage accounting on failed turns
- **Status:** Pending
- **Location:** `src/upstream/completion.rs:2116-2125`,
  `src/adapter/openai/responses.rs:2436-2441`,
  `src/adapter/openai/shared.rs:108-129`; contract in `docs/API.md:249-252`,
  `docs/API.md:510-512`
- **Problem:** `terminal_error_event()` always emits `usage: Some(cleanup.usage())`,
  even when no usage event was observed and the value is `EMPTY_USAGE`. Collectors
  treat `Some` as observed, so Responses emits zero usage instead of `null`, and
  OpenAI error frames carry `x_opencode.usage` instead of omitting the extension.
  Clients cannot distinguish “no accounting” from genuinely zero usage.
- **Fix direction:** Track `usage_observed` separately from the accumulated value and
  emit `None`/omit the extension when unobserved while preserving observed zero
  usage. Add failed-before-usage tests for Responses and chat/completions.

### [ ] BUG-23 — Filter non-positive cost in Anthropic response extensions
- **Status:** Pending
- **Location:** `src/adapter/anthropic/messages.rs:1866-1870`,
  `src/adapter/anthropic/messages.rs:2093-2111`,
  `src/adapter/anthropic/messages.rs:2197-2199`; compare
  `src/adapter/openai/shared.rs:58-60` and `docs/API.md:765-767`
- **Problem:** Anthropic buffered and streamed paths copy `collected.cost`/`cost`
  directly, so upstream zero or negative costs appear in `x_opencode.cost`. OpenAI
  paths filter with `completion_cost()` (`finite && > 0`), and docs say the key is
  omitted unless spend is positive.
- **Fix direction:** Apply the same finite-positive filter before inserting `cost`
  on both Anthropic paths. Add zero/negative provider-cost tests.

### [ ] BUG-24 — Validate the `tool_choice` object discriminator on chat completions
- **Status:** Pending
- **Location:** `src/adapter/openai/chat.rs:335-357`,
  `src/adapter/openai/chat.rs:731-747`; contract in `docs/API.md:114`
- **Problem:** `validate_tool_choice()` only checks that `type` is a string, and
  `to_tool_choice()` ignores it. `{"type":"bogus","function":{"name":"declared"}}`
  is accepted as a named choice, although the documented shape requires
  `type: "function"`.
- **Fix direction:** Require `type == "function"` in object validation and mapping;
  reject missing/wrong discriminators. Add malformed-object regression tests.

### [ ] BUG-25 — Reject empty function tool names on Responses and Anthropic
- **Status:** Pending
- **Location:** `src/adapter/openai/responses.rs:419-423`,
  `src/adapter/anthropic/messages.rs:399-414`,
  `src/adapter/anthropic/messages.rs:431-435`; compare
  `src/adapter/openai/chat.rs:290-303`
- **Problem:** Chat rejects empty tool names, but Responses accepts any string and
  Anthropic's `validate_string(..., None)` has no minimum length. Anthropic also
  accepts `tool_choice: {type:"tool", name:""}`. Invalid declarations enter the
  prompt bridge and cannot be resolved to a real function.
- **Fix direction:** Enforce minimum length 1 on tool names in both validators,
  including named `tool_choice.name`. Add matching regression cases.

### [ ] BUG-26 — Align inline-text document token counting with the documented contract
- **Status:** Pending
- **Location:** `docs/API.md:927-939`,
  `src/adapter/anthropic/messages.rs:1073-1082`,
  `src/adapter/anthropic/messages.rs:1597-1615`
- **Problem:** The API reference says admitted inline `base64`/`text` document blocks
  are charged `ceil(decodedBytes / 750)` per modality, but the implementation folds
  `source.type: "text"/"content"` documents into prompt text and skips them in
  `estimate_media_token_breakdown()`. Clients get different breakdowns/totals than
  documented.
- **Fix direction:** Choose one contract: either update the docs to describe inline
  documents as prompt text, or include them in the media breakdown and charge per
  docs. Lock the chosen behavior with tests.

### [ ] BUG-27 — Remove stale TypeScript/Node references from the API reference
- **Status:** Pending
- **Location:** `docs/API.md:55-56`, `docs/API.md:923-924`
- **Problem:** The reference says request fields are validated with `zod` and token
  estimation calls `buildPrompt()` / `estimatePromptTokens()`. Those symbols and the
  Node implementation no longer exist in the Rust tree; adapters validate explicitly
  and share the Rust estimator.
- **Fix direction:** Replace the stale names with the actual Rust modules/functions
  (or link to them). Consider a docs lint that rejects references to deleted
  TypeScript symbols.

### [ ] BUG-28 — Document all four zero usage counters in Anthropic `message_start`
- **Status:** Pending
- **Location:** `docs/API.md:831-833`,
  `src/adapter/anthropic/messages.rs:2039-2064`
- **Problem:** Prose says `message_start.message.usage` is always
  `{"input_tokens":0,"output_tokens":0}`, while the implementation and the example
  above it include `cache_creation_input_tokens` and `cache_read_input_tokens` as
  zero. SDK authors relying on the prose may reject valid frames or assume cache
  fields are absent.
- **Fix direction:** State that `message_start` carries all four counters as zero and
  that authoritative values arrive in `message_delta.usage`.

### [ ] BUG-29 — Correct the README claim about a nonexistent default-key guard
- **Status:** Pending
- **Location:** `README.md:766-774`; compare `README.md:740-758`,
  `docs/CONFIGURATION.md:224-229`
- **Problem:** The README says `.env.example` ships the published key and “the guard
  below applies to it as well”, but there is no guard below; the gateway never blocks
  startup with the published key on a reachable bind, it only logs an error-level
  warning. This is a security-relevant documentation error.
- **Fix direction:** Replace “guard” with “exposure warning”, link the exact warning
  behavior, and state plainly that startup is never blocked.

### [ ] BUG-30 — Document the full `/ready` gating conditions consistently
- **Status:** Pending
- **Location:** `README.md:578-585`, `docs/ARCHITECTURE.md:470-473`;
  implementation in `src/routes/health.rs:89-101`; compare `docs/API.md:1133`
- **Problem:** README and ARCHITECTURE describe `/ready` as requiring only a resolved
  upstream endpoint and a cached model catalogue. The implementation also returns
  `503` while draining and while a started upstream event stream is disconnected.
- **Fix direction:** Update both descriptions to list draining, non-empty catalogue,
  resolved upstream, and connected started event stream, and link to the API table.

### [ ] BUG-31 — Make the startup-validation documentation exhaustive
- **Status:** Pending
- **Location:** `docs/CONFIGURATION.md:199-215`; sources
  `src/config.rs:698-735`, `src/config.rs:847-923`, `src/config.rs:971-1100`
- **Problem:** The documented list names five fatal conditions, but startup also
  exits with `ConfigError` for invalid `OPENCODE_MODEL_FALLBACKS`, invalid
  `OPENCODE_KEY_POLICIES`, and invalid `OPENCODE_SERVER_URL` schemes/userinfo/query/
  fragment/non-root paths. Operators troubleshooting a crash loop can miss the real
  cause.
- **Fix direction:** Enumerate every `ConfigError` path or mark the list
  non-exhaustive and link each “refuses to start” row. Add a test or audit check that
  keeps the list synchronized with `ConfigError` construction sites.

### [ ] BUG-32 — Correct the “config reads no other variable” claim for `HOME`/`USERPROFILE`
- **Status:** Pending
- **Location:** `docs/CONFIGURATION.md:13-18`, `src/config.rs:739-745`
- **Problem:** The configuration reference says `src/config.rs` reads no other
  variable, but `home_dir()` reads `HOME` and `USERPROFILE` (from the env map and
  process environment) to expand `~` paths. The path paragraph also omits those
  variables.
- **Fix direction:** Document `HOME`/`USERPROFILE` for `~` expansion (or move them to
  the “other libraries” section) and add a config test covering expansion with and
  without them.

## 2. Improvements & Optimizations

### [ ] IMP-01 — Move idempotency persistence off the Tokio worker and global store lock
- **Status:** Pending
- **Location:** `src/http/idempotency.rs:459-519`,
  `src/http/idempotency.rs:845-867`, `src/http/idempotency.rs:1257-1291`,
  `src/server.rs:895-918`
- **Problem:** `GuardBodyStream::complete()` calls `capture.finish()` synchronously.
  `finalize()` holds the global `StoreState` mutex while `persist_locked()` walks all
  entries, base64-encodes bodies, serializes JSONL, and performs synchronous
  `write_all`/`sync_all`/rename. New-key requests also persist under the lock. With
  the 64 MiB cache cap this can block a Tokio worker and every idempotency operation
  for tens of milliseconds or more.
- **Fix direction:** Snapshot/dirty-mark under the lock, release it, and persist via
  `spawn_blocking` or a dedicated single-writer task with write coalescing. Preserve
  ordering and fail-closed behavior explicitly.

### [ ] IMP-02 — Move usage-ledger persistence off the request path
- **Status:** Pending
- **Location:** `src/usage/ledger.rs:350-368`, `src/usage/ledger.rs:469-480`,
  `src/usage/ledger.rs:826-870`
- **Problem:** `UsageLedger::record()` holds the state mutex while `persist_locked()`
  rewrites the entire bounded ring (up to 1,024 entries / 4 MiB), fsyncs, and renames
  synchronously. Every completion and `/admin/usage` snapshot serializes behind disk
  I/O when persistence is enabled.
- **Fix direction:** Clone/drain the snapshot under the lock and hand persistence to a
  coalescing background writer (channel + blocking pool, optionally debounced), or
  use append-only records with periodic compaction while preserving v1 format and
  fail-closed semantics.

### [ ] IMP-03 — Avoid hashing/cloning whole conversations under the session-store lock
- **Status:** Pending
- **Location:** `src/upstream/sessions.rs:740-846`,
  `src/upstream/sessions.rs:875-885`
- **Problem:** `acquire()` holds the global async `StoreState` mutex while hashing
  candidates, serializing messages, cloning pending messages, and cloning the full
  conversation into `AcquireResult`; `commit()` re-hashes the full conversation under
  the same lock. Large histories cause head-of-line blocking across all conversations.
- **Fix direction:** Snapshot candidate metadata under the lock, hash outside it, then
  reacquire and revalidate before marking busy. Avoid cloning the full conversation
  (borrow/`Arc`), and cache per-message serialization or use incremental hashing.

### [ ] IMP-04 — Avoid O(n) bucket eviction scans on the rate-limiter hot path
- **Status:** Pending
- **Location:** `src/http/rate_limit.rs:165-172`,
  `src/http/rate_limit.rs:198-228`
- **Problem:** When the bucket map reaches `MAX_RATE_LIMIT_BUCKETS`, each new identity
  scans the whole map to find idle/LRU buckets while holding the limiter mutex. A
  stream of distinct spoofed client identities can turn every request into an
  O(10,000) scan and amplify CPU contention.
- **Fix direction:** Maintain an LRU/expiry index (or min-heap of refresh times) so
  eviction is O(log n)/O(1), and prune fully refilled buckets lazily. Add a benchmark
  or eviction regression.

### [ ] IMP-05 — Reuse TLS/client construction for remote media fetches
- **Status:** Pending
- **Location:** `src/media/resolve.rs:1751-1765`,
  `src/media/resolve.rs:1858-1905`, `src/upstream/tls.rs:118-137`
- **Problem:** `request_media()` builds a new `reqwest::Client` for every attachment
  and every redirect hop; `build_client()` reloads and parses
  `NODE_EXTRA_CA_CERTS` synchronously on each call. A 5-hop fetch with 16 attachments
  can build up to 96 clients and re-read the CA bundle each time, losing connection
  pooling.
- **Fix direction:** Cache the parsed extra-CA certificates and/or a reusable base
  client; keep only the per-host DNS pinning resolver per request/hop, or reuse one
  client across hops with the same pinned address set.

### [x] IMP-06 — Avoid forcing backtrace capture for every error log
- **Status:** Completed
- **Location:** `src/logger.rs:178-211`
- **Problem:** `error_log_value()` calls `Backtrace::force_capture().to_string()` for
  every logged `ApiError`, `AbortError`, and generic error regardless of
  `RUST_BACKTRACE`. High error rates pay backtrace capture/symbolization and emit
  large stacks from the logging call site, not the error origin.
- **Fix direction:** Capture once at error creation (or use `Backtrace::capture()` for
  opt-in/placeholder behavior), cap stack size, and keep the `stack` key shape for
  compatibility.

### [ ] IMP-07 — Preserve upstream reqwest failure causes for diagnostics
- **Status:** Pending
- **Location:** `src/upstream/client.rs:358-361`,
  `src/upstream/client.rs:386`, `src/upstream/client.rs:452-457`,
  `src/upstream/client.rs:815-816`
- **Problem:** Every send/body error maps to generic `fetch failed`/`terminated`, and
  the stored client-build error string is discarded. TLS trust failures, DNS errors,
  and connection resets are indistinguishable in debug logs and `last_error`, making
  `NODE_EXTRA_CA_CERTS`/HTTPS troubleshooting opaque.
- **Fix direction:** Carry a redacted classification/source chain from reqwest into
  `ExchangeError` and `debug_err`/`last_error`; include the client-build failure
  reason. Never expose URLs containing credentials or raw headers.

### [ ] IMP-08 — Thread the known upstream password through literal redaction
- **Status:** Pending
- **Location:** `src/upstream/process.rs:358-371`,
  `src/upstream/process.rs:757-763`, `src/upstream/process.rs:1049-1058`,
  `src/upstream/process.rs:2064-2077`, `src/upstream/process.rs:2188-2193`
- **Problem:** `redact_upstream_secret(text, password)` supports defense-in-depth
  literal replacement, but production callers pass `None` for status tails, stderr
  rings, log files, and error excerpts. Only `server password <token>` and
  `Authorization: Basic` patterns are masked; a password printed in another shape
  (auth URL, stack trace, config dump) can reach logs and `/admin/status`.
- **Fix direction:** Store the parsed readiness password in shared state and thread it
  into `LogWriter`, `StderrTail`, and status/error redaction once known; keep pattern
  redaction as the pre-readiness fallback.

### [ ] IMP-09 — Emit structured audit events for mutating admin operations
- **Status:** Pending
- **Location:** `src/routes/admin.rs:436-439`, `src/routes/admin.rs:455-587`,
  `src/routes/admin.rs:651-700`, `src/server.rs:571-579`,
  `src/server.rs:595-605`, `src/auth.rs:555-558`
- **Problem:** Admin authentication returns `AuthOutcome::anonymous` and destructive
  handlers (`DELETE /admin/usage`, session purge/delete, turn cancellation,
  restart/reconnect, drain/resume) emit no structured action/actor log. Generic
  access logs omit headers, so operators cannot attribute who wiped the ledger or
  restarted the upstream.
- **Fix direction:** Emit one structured audit line per mutating admin action with
  request id, route/method, non-secret targets, outcome/error code, and a stable key
  fingerprint/label (never raw keys or headers). Centralize the helper so new admin
  routes cannot omit it.

### [ ] IMP-10 — Make Responses `truncation: "auto"` trimming linear
- **Status:** Pending
- **Location:** `src/adapter/openai/responses.rs:1521-1545`
- **Problem:** Each removal iteration flattens and clones all remaining messages and
  recomputes the token estimate over the entire conversation plus tools. Dropping
  many oldest groups is O(n²) in message count and can cause CPU/memory spikes for
  long histories.
- **Fix direction:** Compute per-group token cost plus fixed tail/tool/format
  overhead once, subtract removed groups incrementally, and flatten once at the end
  (or use prefix sums/index ranges without cloning).

### [x] IMP-11 — Cache the ICU collator used by model-health snapshots
- **Status:** Completed
- **Location:** `src/upstream/health.rs:297-310`
- **Problem:** `ModelHealthRegistry::snapshot()` constructs a new ICU `Collator` on
  every `/admin/models` call. The collation data is static; repeated construction is
  avoidable overhead on an operational endpoint.
- **Fix direction:** Cache the en-US collator in a process-wide `OnceLock` (or
  equivalent) and reuse it for sorting. Verify thread-safety and unchanged ordering.

### [ ] IMP-12 — Gate release publishing on tests and protected `main` ancestry
- **Status:** Pending
- **Location:** `.github/workflows/publish.yml:20-26`,
  `.github/workflows/publish.yml:42-45`, `README.md:887-892`
- **Problem:** `publish.yml` triggers on any `v*.*.*` tag and validates tag/version
  syntax plus image smoke behavior, but never runs the test/clippy/fmt suite or
  checks that the tagged commit is an ancestor of protected `main`. A maintainer with
  tag access can publish an untested or unmerged commit.
- **Fix direction:** Add a test job (or reusable workflow) before promotion and/or
  gate publishing on `git merge-base --is-ancestor "$GITHUB_SHA" origin/main`, plus a
  protected GitHub environment approval.

### [ ] IMP-13 — Exercise the arm64 Docker image in PR CI
- **Status:** Pending
- **Location:** `.github/workflows/ci.yml:226-233`,
  `.github/workflows/publish.yml:172`, `Dockerfile:49-61`
- **Problem:** PR CI builds only the runner's amd64 image, while releases publish
  `linux/amd64,linux/arm64`. Architecture-specific CLI-prune/glibc/musl differences
  can pass PR checks and fail only at tag time.
- **Fix direction:** Add an arm64 build/smoke leg (QEMU + `--platform linux/arm64`, at
  minimum `opencode --version` and `opencode-api --version`) or a scheduled arm64
  build.

### [ ] IMP-14 — Pin the `cargo-audit` version used by CI
- **Status:** Pending
- **Location:** `.github/workflows/ci.yml:202-203`
- **Problem:** CI runs `cargo install cargo-audit --locked` unpinned, installing
  whatever latest release exists at run time. Audit behavior/toolchain requirements
  can change without a repository change, making the security gate
  non-reproducible.
- **Fix direction:** Pin a reviewed version (for example `--version 0.23.0 --locked`)
  and update it deliberately; optionally cache the binary or use a pinned install
  action.

### [ ] IMP-15 — Add integration tests for the `healthcheck` subcommand
- **Status:** Pending
- **Location:** `src/main.rs:87-94`, `src/main.rs:558-576`,
  `Dockerfile:135-139`, `docker-compose.yml:58-66`
- **Problem:** Local `cargo test` covers only `normalize_healthcheck_port`. Nothing
  tests the actual HTTP probe against 200/503/unreachable/timeout responses, so a
  broken container readiness command can pass the default suite.
- **Fix direction:** Add integration tests with a loopback `/ready` responder
  asserting exit codes 0/1 for 200, 503, connection refusal, and timeout, plus invalid
  and out-of-range `PORT` normalization.

### [ ] IMP-16 — Automate environment/documentation drift checks
- **Status:** Pending
- **Location:** `docs/API.md`, `docs/CONFIGURATION.md`, `.env.example`,
  `README.md`, `src/config.rs`, `tests/`
- **Problem:** The 66 environment names currently match across code/docs/examples,
  but synchronization is manual; API docs already contain stale Node symbols and
  wire-shape prose. No test enforces env-name coverage or route-table parity.
- **Fix direction:** Add a test extracting environment names from `src/config.rs` and
  asserting equality with `.env.example`, `docs/CONFIGURATION.md`, and the README
  summary table. Add a route/documentation parity check or generate route listings
  from a single source.

## 3. Feature Additions

### [ ] FEAT-01 — Add read-only/scoped admin credentials
- **Status:** Pending
- **Location:** `src/auth.rs:455-470`, `src/routes/admin.rs:702-731`,
  `src/server.rs:1388-1412`; related docs `docs/API.md`, `docs/CONFIGURATION.md`
- **Problem:** `/admin/*` accepts one undifferentiated admin key list. A monitoring
  integration that only needs `/admin/status` or `/admin/usage` must receive a key
  that can also erase ledgers, drop sessions, cancel turns, and restart the upstream.
- **Fix direction:** Add optional scoped admin credentials (for example read-only
  admin keys plus existing full-admin keys, or per-action scopes). Enforce capability
  after authentication based on method and matched route; default to current behavior
  when unconfigured. Document new variables and test denial on every mutating route.

### [ ] FEAT-02 — Add per-key budget reset and rolling budget windows
- **Status:** Pending
- **Location:** `src/http/rate_limit.rs:707-748`,
  `src/routes/admin.rs:651-654`, `src/usage/ledger.rs:350-480`
- **Problem:** `tokenBudget`/`costBudget` are checked against lifetime ledger totals,
  and the only reset is `DELETE /admin/usage`, which clears every caller. There is no
  way to reset one tenant or use a daily/hourly budget without restarting the process
  or wiping global accounting.
- **Fix direction:** Add a targeted reset endpoint (for example
  `DELETE /admin/usage/{key}` with fingerprint validation) and/or an optional budget
  window field in `OPENCODE_KEY_POLICIES`. Preserve existing v1 ledger formats and
  document semantics for in-flight turns and persistence.

### [ ] FEAT-03 — Add manual reset for model circuit-breaker cooldowns
- **Status:** Pending
- **Location:** `src/upstream/health.rs:173-323`,
  `src/routes/admin.rs:397-404`, `src/routes/admin.rs:703-731`
- **Problem:** Model health entries open a cooldown after retryable failures and only
  clear on a successful turn or expiry. Operators who fix a provider/account issue
  cannot force traffic back to a model immediately; `/admin/models/refresh` only
  reloads the catalogue.
- **Fix direction:** Add a bounded `ModelHealthRegistry` reset/clear method and an
  authenticated admin endpoint (for example `POST /admin/models/health/reset` or
  `POST /admin/models/{id}/reset`) with validation and audit logging. Return the
  previous/updated health state.

### [ ] FEAT-04 — Contain descendant processes of the spawned OpenCode CLI
- **Status:** Pending
- **Location:** `src/upstream/process.rs:1564-1568`,
  `src/upstream/process.rs:1823-1837`
- **Problem:** `kill_on_drop(true)` and explicit signals target only the direct child
  PID. `opencode serve` can spawn helper/MCP/tool subprocesses that survive gateway
  shutdown or restart and retain ports/credentials.
- **Fix direction:** On Unix spawn the child in its own process group/session
  (`setsid`/`setpgid`) and signal the group with `killpg`; on Windows assign it to a
  Job Object with `KILL_ON_JOB_CLOSE`. Cover normal shutdown, admin restart, and
  crash cleanup.

### [ ] FEAT-05 — Publish a machine-readable OpenAPI 3.1 contract and add a doctor check
- **Status:** Pending
- **Location:** `docs/API.md:1-21`, `src/adapter/`, `src/config.rs:1186-1240`,
  `src/main.rs:37-49`
- **Problem:** The 1,253-line API reference and environment docs are hand-maintained
  and already drift; users and SDK generators have no machine-readable schema or
  preflight diagnostic command. A configuration typo or missing CLI/TLS prerequisite
  is discovered only at startup or first request.
- **Fix direction:** Add a generated/served OpenAPI 3.1 document covering routes and
  request/response/error schemas, plus a CI parity check against the Rust validators.
  Add an `opencode-api doctor` or `config --check` subcommand that validates config,
  paths, writable data dirs, TLS bundle, and upstream/CLI reachability without
  starting traffic.

### [ ] FEAT-06 — Support bounded Responses conversation chaining
- **Status:** Pending
- **Location:** `src/adapter/openai/responses.rs:768-775`,
  `src/adapter/openai/responses.rs:805-809`; documented gap `docs/API.md:329`
- **Problem:** Responses requests using `previous_response_id` or `conversation`
  always return `400 unsupported_parameter`, so stateful OpenAI SDK clients must
  resend full history and cannot use response chaining.
- **Fix direction:** Add a bounded, optionally persisted response-id →
  conversation/turn store reusing the existing sticky-session model, with eviction,
  restart, tenant isolation, and cancellation semantics. Keep the current explicit
  `400` when the store is disabled, and document the compatibility contract.
