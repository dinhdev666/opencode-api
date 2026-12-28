# OpenCode API — architecture and internal contract

This document describes the Rust gateway's module map, its frozen internal
contracts and the compatibility boundaries it must preserve. The historical
TypeScript/Node implementation lives in git history; the committed golden
fixtures under `tests/fixtures/parity/` are the executable record of its
observable behaviour.

## 1. What the gateway does

`opencode-api` (Cargo package `opencode-api`, library `opencode_api`, binary
`target/release/opencode-api`) exposes the AI models that the **OpenCode CLI
2.x** runtime can reach through industry-standard HTTP surfaces:

| Surface | Endpoints |
| --- | --- |
| OpenAI chat | `POST /v1/chat/completions` |
| OpenAI responses | `POST /v1/responses`, `POST /v1/responses/input_tokens` |
| OpenAI completions | `POST /v1/completions` (legacy prompt completions) |
| OpenAI models | `GET /v1/models`, `GET /v1/models/{id}`, `GET /v1/models/*` |
| OpenAI embeddings | `POST /v1/embeddings` (explicitly unsupported → 501) |
| Anthropic messages | `POST /v1/messages` |
| Anthropic tokens | `POST /v1/messages/count_tokens` |
| Operations | `GET /`, `GET /health`, `GET /ready`, `GET /healthz`, `GET /metrics`, `/admin/*` |

Default listen address: `http://127.0.0.1:20123`. The binary also has two
operator subcommands: `setup [--random] [--force]` (create/rotate `.env` with
owner-only permissions) and `healthcheck` (container readiness probe against
`/ready`, reading `PORT` with the same rules as the gateway).

## 2. Upstream facts (verified against opencode 2.3.2)

Everything in this section was verified by running the CLI and calling the API.

### 2.1 Starting a private server

```
opencode serve --hostname 127.0.0.1 --port <port>
```

* The `serve` subcommand **rejects** `--standalone`; do not pass it.
* stdout contains:
  * `server listening on http://127.0.0.1:<port>`
  * `server password <random>`
* It does **not** overwrite `~/.local/state/opencode/service.json` (that file
  belongs to the background service started by the TUI).
* Every API route except `/openapi.json`, `/doc` and the SPA shell requires
  authentication: `Authorization: Basic base64("opencode:<password>")`.
* API routes live under `/api/*`. `/api/model` is a cheap authenticated probe.

### 2.2 Models

`GET /api/model` returns `{ location, data: ModelInfo[] }` where each entry has:

```jsonc
{
  "id": "deepseek-v4.1-flash-free",
  "modelID": "deepseek-v4.1-flash-free",
  "providerID": "opencode",
  "name": "DeepSeek V4.1 Flash Free",
  "capabilities": { "tools": true, "input": ["text", "image"], "output": ["text"], "temperature": true },
  "variants": [{ "id": "low" }, { "id": "high" }, { "id": "max" }],
  "limit": { "context": 200000, "output": 8192 },
  "status": "active",
  "enabled": true
}
```

* `variants[].id` is the **thinking-effort variant**; `default` is implicit.
  Observed ladders: `low,high,max` / `minimal,low,medium,high,xhigh,max` /
  `none,high` / no variants at all.
* `capabilities.input` lists accepted modalities: `text`, `image`, `audio`,
  `video`. The gateway must **reject** unsupported modalities with HTTP 400.
  The vocabulary has no entry for a PDF, so a `document` attachment is forwarded
  without a capability check (the provider answers for itself); gating it on a
  `"pdf"` string rejected every document with `400 unsupported_modality` before a
  session existed.
* There is exactly one provider in a default install: `opencode`
  (`@opencode/ai/providers/openai-compatible`), holding the free-tier models.
* A freshly spawned `opencode serve` answers `/api/model` (and `/api/agent`) with
  an empty list for a moment after reporting readiness. `ModelRegistry` retries
  both lists briefly and never caches a catalogue without models, so a cold
  gateway cannot serve `model_not_found` for a model that exists. A single empty
  answer keeps the previous catalogue and rewrites its timestamp so the retry is
  not paid on every request, but that retention is **bounded**: once
  `OPENCODE_MODEL_CACHE_TTL_MS` has elapsed since the *first* empty answer, the
  retained catalogue is replaced by the real (empty) answer, so `/v1/models` and
  `resolve()` cannot report models the upstream no longer offers forever. That
  cached-but-empty state is not "ready": `/ready` additionally requires at least
  one model, so a gateway whose upstream stopped serving models leaves the load
  balancer instead of receiving traffic that would every time answer
  `404 model_not_found`.
* Re-verified against **opencode 2.4.3** (2026-12-02): spawn/readiness output,
  `/api/model`, `/api/provider`, `/api/agent` and the model ids are unchanged
  from 2.3.2; only the cold-start timing above differs in practice.

### 2.3 Sessions and prompts

```http
POST /api/session
{ "model": {"providerID":"opencode","id":"<model>","variant":"<variant>"},
  "agent":"build", "title":"...", "location":{"directory":"<abs path>"},
  "permissions":[{"action":"*","resource":"*","effect":"allow"}] }
→ 200 { "data": { "id": "ses_...", ... } }
```

```http
POST /api/session/{id}/prompt
{ "text": "...", "files": [ { "uri": "...", "source": {"type":"inline"}, "name": "x.png" } ] }
→ 200 { "data": { "id": "msg_..." } }
```

**Attachment URI rule (critical).** `uri` must be either

* a `data:<mime>;base64,<payload>` URI, or
* a `file://` URI.

Plain `http(s)://` URLs are rejected with
`Unsupported attachment URI: <url>` (HTTP 400). The gateway therefore fetches
remote media itself and inlines it as a data URI. `source` is optional; the
server normalises attachments to `{data, mime, source}` internally.

`POST /api/session/{id}/generate` with `{prompt}` performs a **raw provider call**
with no agent prompt and no tools (≈100 input tokens) but it does not stream, has
no multi-turn memory and accepts no attachments. `OpencodeClient.generate()` wraps
it as an escape hatch, but the gateway does not use it on any request path:
`count_tokens` returns the mixed estimate documented in `docs/API.md` §6 (one
token per CJK character, `characters / 4` for the rest) instead, because a real
count would cost a provider round trip per call.

### 2.4 Event stream

`GET /api/event` is a global SSE stream (all sessions of the server). Frames look
like `data: {"id":...,"type":"session.text.delta","data":{...}}` — the SSE `event:`
field is **not** used; the discriminator is the `type` field inside the JSON.
A `: heartbeat` comment frame is sent periodically, and the first frame is
`server.connected`.

Event types the gateway consumes:

| Event | Payload of interest |
| --- | --- |
| `session.step.started` | `sessionID`, `assistantMessageID`, `agent`, `model` |
| `session.text.delta` | `sessionID`, `assistantMessageID`, `ordinal`, `delta` |
| `session.text.ended` | …, `text` |
| `session.reasoning.delta` | …, `ordinal`, `delta` |
| `session.reasoning.ended` | …, `text` |
| `session.tool.input.started` | `id`, `name` |
| `session.tool.called` | `id`, `input`, `executed` |
| `session.tool.success` / `session.tool.failed` | `id`, `content` / `error` |
| `session.step.ended` | `finish`, `rawFinish`, `cost`, `tokens` |
| `session.step.failed` | `error` |
| `session.execution.succeeded` / `.failed` / `.interrupted` | `error?` |
| `session.idle` | `outcome` |

`finish` is one of `stop | length | tool-calls | content-filter | error | unknown`;
the gateway adds its own `cancelled` outcome (for `session.execution.interrupted`
and a `session.idle` with `outcome: "interrupted"`), which upstream never reports.
`tokens` is `{ input, output, reasoning, cache: { read, write } }`.

The stream is per **session**, not per turn, so a completion scopes the frames it
consumes: the subscription opens before the prompt is issued, and a turn this
gateway interrupted keeps its record committed for reuse while its terminal
frames are still in flight. `execute()` records the instant it is about to issue
the prompt and drops any frame whose envelope `created` predates it (counted as
`event_frames_dropped_total{reason="stale"}`), because accepting one finalised a
fresh turn with no output — an empty answer reported as a normal `stop`.
`created` is only used for ordering when it is recognisably epoch milliseconds
(`EPOCH_MS_FLOOR`), so a seconds-based or duration-like value can never drop a
turn's frames; an assistant message id cannot scope a turn at all, since one
agent turn spans one assistant message per step. Because that ordering check is
therefore **fail-open** for an unorderable frame, a frame whose type can only
*end* a turn (`session.execution.*`, `session.idle`, `session.step.ended`,
`session.step.failed`) is additionally **held** until a frame that can only
*belong to* a running turn has been accepted, and is then discarded rather than
replayed: an unorderable leftover from the previous turn otherwise finalised the
new turn with empty text and `finishReason: "cancelled"`. Only those terminal
types are held, so a turn that ends on a terminal `session.step.ended` — a
`session.step.*` frame — is unaffected.

The stream is documented as volatile: a slow consumer overflows and fails it, and
events during a disconnect are lost. `EventHub` reconnects with backoff and
notifies subscribers through `onReconnect`. The completion orchestrator records the gap and
keeps consuming for a 5 s grace window (bounded by the remaining request budget)
so a terminal event that arrives in time still completes the turn. If the grace
window expires, it makes one bounded best-effort reconciliation call to
`GET /api/session/{id}/message` and recovers a terminal assistant message that
belongs to this turn (matching the turn's assistant ids or a sane epoch
`created` at/after the turn floor), emitting the unseen text/reasoning/tool
content and usage; an unprovable, rejected or hanging reconciliation keeps the
original behavior and fails with `503 event_stream_lost` rather than returning
a silently truncated answer. A reconnect only counts as a gap for a
turn that could have lost a frame: the hub's listener is global, so a reconnect
that lands while the prompt POST is still in flight — or before this turn has
accepted its first frame — is ignored, because nothing of this turn has been
consumed yet and failing it there discarded a valid answer and interrupted a
billable upstream turn. A half-open socket
never rejects `read()`, so every read is bounded by an idle watchdog (three
documented heartbeats, overridable through the hub idle-timeout option in
tests); the connect phase alone is bounded by the same duration, so an upstream
that accepts the socket and never writes a response head cannot park the hub
indefinitely. That connect timer is cleared as soon as the response head arrives,
and the read loop then keeps **one** watchdog timer for the whole attempt,
refreshed before every read. Expiry cancels the reader, which settles the
pending read immediately, and fails the connection so the loop reconnects with
`reason="idle"`. Half-received
frame text is assembled in a buffer capped at 1 MiB; a chunk that crosses the cap
without a blank line drops the partial frame (unusable either way), increments
`event_frames_dropped_total{reason="malformed"}` and starts the next frame from a
clean buffer, so a re-framing proxy or a dialect mismatch cannot grow the buffer
without bound or turn every chunk into an O(buffer) scan. `stop()` and
every other exit cancel the response body reader and zero the
`event_stream_connected` gauge, and the connection handle is cleared when a
connection attempt returns. Each loop is stamped with a generation that `stop()`
retires, so
a `start()` racing an old loop that is still parked in `read()` cannot leave two
loops consuming the same upstream stream. The reconnect delay is reset only after
a connection has actually
delivered `server.connected`, so an accept-then-close upstream backs off instead of
being polled four times a second.

### 2.5 Free-tier limits

Free models are rate limited per model and per window. The upstream returns a
structured error:

```json
{ "type": "provider.free-limit", "status": 429, "message": "Free usage limit reached...",
  "retryAfterMs": 57704000 }
```

The upstream error mapping in `src/errors.rs` maps this to HTTP 429 with a `retry-after` header. Some
models can return `503 ServiceUnavailableError` ("Model is unavailable") — mapped
to `overloaded_error`.

## 3. Request pipeline

```
client → HTTP server pipeline (src/server.rs)
       → request-id/access-log metrics, CORS, body deadline, auth, rate limit,
         drain, body parsing/limit, idempotency, per-key admission
       → surface route (src/adapter/openai/*, src/adapter/anthropic/*)
       → InternalRequest                     (src/types/internal.rs)
       → CompletionRunner::run / collect     (src/upstream/completion.rs)
            ├─ ModelRegistry::resolve        model + capabilities
            ├─ variant selection             reasoning_effort → variant
            ├─ SessionStore::acquire         sticky session or fresh replay
            ├─ OpencodeClient::create_session when not reusing
            ├─ EventHub::subscribe           before prompting
            ├─ OpencodeClient::prompt
            └─ normalised CompletionEvent stream
       → surface adapter re-frames events as OpenAI/Anthropic SSE or JSON
```

`src/upstream/completion.rs` is the single source of truth for model behaviour:
every surface goes through the `CompletionRunner` trait exposed on
`AppContext::completion` and must not call the upstream client directly for
completion work. The operational wrapper owns active-completion/TTFT metrics,
optional turn registration and operator cancellation, opt-in pre-output fallback
chains, the process usage ledger and the single per-turn audit log line; the
core (`run_completion_core`/`collect_completion_core`) owns model resolution,
sticky sessions, prompting and event interpretation.

## 4. Module map and contracts

The crate root (`src/lib.rs`) exposes the modules below. `AppContext`
(`src/context.rs`) is built once at startup and is the shared state handed to
every route: `config`, `log`, `metrics`, `upstream` process supervisor, `client`,
`events`, `models`, `sessions`, `drain`, `usage`, `turns`, `response_state` and
`completion` (`Arc<dyn CompletionRunner>`). Tests may substitute a scripted
runner for `completion`.

| Module area | Responsibility |
| --- | --- |
| `src/main.rs`, `src/lib.rs`, `src/startup.rs`, `src/version.rs` | Process entry, `.env`/config load, startup warnings, `setup`, `healthcheck`, `doctor`, `openapi`, signal handlers, warm-up, bounded graceful shutdown, version/service constants |
| `src/openapi.rs`, `src/response_state.rs` | Generated OpenAPI 3.1 contract and bounded opt-in Responses chaining state |
| `src/config.rs` | Every environment variable and `.env` parsing, defaults, limits, key policies, model aliases/fallbacks, `.env` precedence, validation diagnostics, extra CA bundle path (`NODE_EXTRA_CA_CERTS`) |
| `src/auth.rs` | Path classification (`classify_path`), caller/admin/metrics authentication, key fingerprints, timing-safe comparison |
| `src/errors.rs` | `ApiError` taxonomy, OpenAI/Anthropic error envelopes, upstream error mapping |
| `src/types/internal.rs`, `src/types/opencode.rs` | Normalised request/event/usage model and OpenCode wire types |
| `src/logger.rs` | Pino-shaped structured JSON logs, levels, pretty rendering, request/error serializers and `[redacted]` treatment |
| `src/metrics/registry.rs` | Prometheus text registry with the exact v1 metric names/types/labels |
| `src/http/*` | SSE writer and framing, disconnect signals, request/body timeouts, rate limiters, drain controller, idempotency store, shutdown |
| `src/media/*` | MIME validation/sniffing, inline data URIs, remote fetch with SSRF checks/DNS pinning/per-hop redirect validation/bounded reads, local files with realpath/root/fd checks |
| `src/adapter/common/*` | Reasoning/variant mapping, tool bridge and incremental envelope parser, stop-sequence filter, usage mapping, JSON null stripping, shared media drafts |
| `src/adapter/openai/*` | Chat, Responses, input tokens, legacy completions, models, embeddings wire shaping |
| `src/adapter/anthropic/*` | Messages streaming/buffered, count tokens, Anthropic error/reasoning/tool shaping |
| `src/upstream/client.rs` | `OpencodeClient`: authenticated OpenCode HTTP calls, bounded response reads |
| `src/upstream/completion.rs` | Completion orchestrator (`CompletionRunner`), sessions/turns/ledger/fallback |
| `src/upstream/discovery.rs`, `process.rs` | CLI discovery and `opencode serve` child supervision, redacted upstream log file/rotation, restart/cooldown |
| `src/upstream/events.rs`, `health.rs`, `models.rs` | Global event hub/reconnect/grace, upstream health probe, model catalogue cache and health/circuit breaker |
| `src/upstream/sessions.rs`, `turns.rs`, `tls.rs` | Sticky session store and sweeper, active-turn registry/cancellation, TLS roots (native + `NODE_EXTRA_CA_CERTS`) |
| `src/routes/*`, `src/usage/ledger.rs` | Health/readiness, metrics, admin routes and the bounded usage ledger |
| `src/bin/lint-commits.rs` | Node-free Conventional Commit gate used locally and by CI |

### 4.1 Frozen boundaries and ownership

* `src/types/internal.rs`, `src/errors.rs`, `src/upstream/*` and
  `src/adapter/common/*` are the frozen internal contract. Changing a public
  item there requires updating every call site **and** this document in the same
  change.
* `OpencodeClient` is visible only under `src/upstream/` and `src/context.rs`;
  `reqwest` only under `src/upstream/`, `src/media/resolve.rs` and
  `src/errors.rs`. Completion client calls (`.prompt(`, `.create_session(`,
  `.get_messages(`, `.interrupt(`) belong to `src/upstream/client.rs` and
  `src/upstream/completion.rs`; `.delete_session(` additionally belongs to
  `src/upstream/sessions.rs`. `run_completion_core`/`collect_completion_core`
  belong to the completion module and its re-export. Adapters must use
  `ctx.completion` only. The static guard in `tests/golden_fixtures.rs` scans
  every Rust source under `src/` and fails on a violation.
* The process supervisor and discovery own the child lifecycle: the child is
  terminated on gateway shutdown, a signal during a slow cold start still stops
  the child, upstream stdout/stderr goes to
  `<OPENCODE_DATA_DIR>/logs/opencode-<port>.log` with redaction and rotation,
  and every restart path reaps the old child before spawning a new one.
* Tests live in `tests/` as Cargo integration targets plus unit tests in
  modules. `tests/support/` provides the scripted fake OpenCode HTTP server
  (`fake_upstream.rs`), fake CLI (`fake_cli.rs`), the Rust gateway spawn guard
  (`rust_gateway.rs`), the golden replay harness/normaliser (`parity.rs`), the
  scenario matrix (`parity_scenarios.rs`) and process scenarios
  (`process_parity.rs`). `tests/smoke_release.rs` boots the release binary.
  `tests/golden_fixtures.rs` replays every Node-oracle fixture without Node and
  holds the architecture guard and ID/signature regression tests.

## 5. Conventions

* Rust 2021, formatted with `cargo fmt`; `cargo clippy --all-targets -- -D warnings`
  must stay clean.
* All code, comments, doc comments, log messages, error messages, tests and docs
  are in **English**.
* Validation failures become `ApiError` values so surface adapters render the
  right error shape; request validation mirrors the documented wire contract
  (see `docs/API.md`).
* Route classification — public paths, `/admin/*` versus `/metrics`, the
  rate-limit bucket and the Anthropic error envelope — goes through
  `classify_path()` in `src/auth.rs`, which prefers the matched route pattern
  over the raw URL. The router matches the percent-decoded path while the raw URL
  keeps the caller's bytes, so comparing the raw path against a route literal let
  `/%61dmin/config` reach an admin route as a general request; never classify on
  the raw URL.
* Never call the OpenCode HTTP client directly from an adapter; use
  `ctx.client` for operational calls and `ctx.completion` for completions. Never
  call a model provider directly.
* Streaming handlers must:
  * create the SSE writer only after validation succeeds,
  * pass the disconnect signal into the completion orchestrator (the request
    body's close event is not a client-disconnect signal),
  * apply backpressure with the configured drain timeout; when a reader stalls
    past the deadline the writer closes, the socket is released and the
    producer is cancelled,
  * balance `active_streams` in every exit path and always close the writer.
* Sticky session records must never stay busy after abort, timeout or failure;
  release/cleanup runs on every exit path.
* Event-stream failures (`event_stream_unavailable`, `event_stream_lost`) are
  gateway-local and must not open model-health cooldowns or trigger fallback
  chains. Model health keys normalize aliases, `#variant`, bare ids and display
  names to the canonical base model; `ModelHealthRegistry::reset/reset_all` and
  `ModelRegistry::reset_model_health/reset_all_model_health` expose explicit
  circuit-breaker resets.
* Terminal-only event frames with an unorderable `created` are held until a
  turn-owned frame arrives; orderable frames at/after the turn floor process
  immediately. Gap recovery rejects intermediate `tool-calls` steps unless
  execution-level terminal proof is present, and reconciliation skips/clamps
  when the remaining request budget is exhausted.
* Mutating admin operations use RAII in-flight guards and emit structured
  `admin mutation` audit events. `OPENCODE_ADMIN_READONLY_API_KEYS` grants
  `GET`/`HEAD` admin access only; mutations answer `403 permission_error`.
* Key-policy budgets may use rolling `budgetWindowMs` windows; targeted
  `DELETE /admin/usage/{key}` resets one caller's budget counters while global
  ledger history remains intact. `/admin/models/health/reset` clears all
  circuit-breaker cooldowns.
* Idempotency and usage-ledger persistence snapshot under their state locks and
  perform file encoding/fsync off the lock; idempotency uses a coalescing
  background writer (`flush_persistence()` for explicit durability) and usage
  settlement uses deferred blocking-pool writes. HTTP metrics fold arbitrary
  methods into `other` and track actual response-header emission so aborted
  requests before headers record `499`.
* Responses state chaining is opt-in (`OPENCODE_RESPONSES_STATE=true`), bounded
  in memory, isolated by caller fingerprint, and lost on restart. With the flag
  off, `previous_response_id`/`conversation` retain the documented `400`.
* Spawned CLI children run in a dedicated process group/Job Object so shutdown
  and restart terminate descendants; Linux local-file reads fail closed when the
  opened `/proc/self/fd` path cannot be verified. Media fetches reuse a
  request/batch-scoped client and cache parsed `NODE_EXTRA_CA_CERTS`.
* No new runtime dependency without justification; `Cargo.lock` is committed.

## 6. Response-shaping decisions already taken

* Reasoning is surfaced only when the caller asks (`reasoning_effort`,
  `thinking`, or `OPENCODE_REASONING_DEFAULT=always`).
* OpenAI chat: reasoning is returned as `reasoning_content` on the message and on
  deltas (DeepSeek-compatible). An extra `reasoning` alias is emitted when
  `OPENCODE_REASONING_FIELD=both` (read from `Config.reasoningField`).
* Anthropic: `/v1/messages` accepts `thinking: { type, budget_tokens }` — the
  documented Anthropic shape — and additionally tolerates a non-standard
  `thinking.effort` / top-level `reasoning_effort` / `output_config.effort` as a
  convenience (`output_config.format` maps onto `InternalRequest.responseFormat`
  when `text(format)` is absent; `thinking` wins over `output_config.effort`).
  Reasoning becomes a `thinking` content block with a deterministic `signature`
  keyed on the **gateway** message id: the streamed form emits it as
  `signature_delta` before the block stops and the buffered form signs with the
  same value, while the upstream assistant id is not available when the streamed
  block closes (it only arrives with `reasoning_end` / `text_end`). Keying on the
  upstream id made the two paths disagree, because the buffered aggregate always
  has it and the streamed path usually does not.
* Anthropic `stop_sequences` is honoured by an adapter-local filter over assistant
  text only, shared by both paths (`truncateAtStopSequence`): the visible text is
  truncated at the first match, `stop_reason` becomes `stop_sequence` and
  `stop_sequence` names the entry. Generation is not interrupted, so a sticky
  session shared with concurrent work is untouched and `usage` still counts the
  full upstream turn. Session reuse is decided from the stored message prefix
  (`[0, deliveredCount)`), and an assistant turn the client echoes back is
  deliberately stripped rather than compared, because the upstream session
  already holds it. The truncated assistant turn is therefore **outside** that
  comparison: a client that replays the truncated answer and then continues
  reuses the same upstream session, so the upstream context still holds the text
  the client cut, and the client's own history is what differs. A caller that
  needs the model to see the edited answer must start a new conversation
  (`x-conversation-id`). The OpenAI chat and completions
  adapters honour `stop` the same way and keep their documented `finish_reason`.
* Fields the gateway cannot honour are never silently ignored: the OpenAI surfaces
  accept the generation knobs (`temperature`, `top_p`, `max_tokens`,
  `max_completion_tokens`, `max_output_tokens`, `service_tier`,
  `presence_penalty`, `frequency_penalty`, `seed`, `logit_bias`) for client
  compatibility and list them in `x_opencode.unapplied` on the final payload, and
  they reject every field that would change the shape of the response
  (`logprobs`/`top_logprobs` when requested, non-text `modalities`, `audio`,
  `prediction`, `store: true`, `web_search_options`, legacy
  `functions`/`function_call`, stateful Responses fields unless
  `OPENCODE_RESPONSES_STATE=true`, non-empty `include`,
  `best_of`, `suffix`, `json_schema`/`text.format` with `strict: true`, media parts
  on a role that cannot carry them, and any `detail` other than `"auto"`) with
  `400 unsupported_parameter` naming the field in `param`. An invalid
  `reasoning_effort` is `400 invalid_request` (`param: "reasoning_effort"`) rather
  than a silent fold into `medium`.
* Token accounting is per surface: the upstream reports cached input separately
  (`input` is the non-cached count), so the OpenAI `prompt_tokens` /
  `input_tokens` fold `cache_read` and `cache_write` into the prompt and expose
  them as the `cached_tokens` subset, while `/v1/messages` keeps Anthropic's
  convention where `input_tokens` excludes them. Thinking tokens are a subset of
  the completion/output count on every surface.
* `/v1/responses` reports a filtered turn as `status: "incomplete"` with
  `incomplete_details.reason: "content_filter"`, keeps `created_at` constant for
  the whole response, echoes `instructions`, announces the reasoning item with
  `response.output_item.added` at `output_index: 0`, and reports `usage: null`
  (rather than zeros) when a failed turn never produced a usage event.
* Anthropic: a turn the upstream reports as failed is a `502 api_error` when
  buffered and a terminal `error` event when streamed — never a normal
  `message_delta`/`message_stop`; a cancelled turn keeps `stop_reason: "end_turn"`
  and marks `x_opencode.interrupted: true`.
* When a request declares client `tools`, the created session is given `deny`
  permission rules for OpenCode's built-in actions (`bash`, `webfetch`,
  `websearch`, `edit`, `write`, `patch`, `task`, `skill`), merged on top of
  `OPENCODE_AGENT_PERMISSIONS`. Verified live: without the rules the agent loops
  through its own tools and never emits a bridged call; with them the model
  answers with the tool-call envelope. Controlled by
  `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS` (default `true`). The rules are applied
  whenever `tools` is non-empty — **including `tool_choice: "none"`**, which only
  disables the bridge instructions, never the containment. A request that declares
  no tools keeps the unrestricted agent.
* Bridged tool calls always set `finish_reason: "tool_calls"` /
  `stop_reason: "tool_use"`, even when the upstream turn finished with `stop`,
  because the envelope is plain assistant text.
* Native OpenCode tool activity is **not** part of the OpenAI/Anthropic contract.
  It is attached as an `x_opencode` extension object in the final payload and, when
  `OPENCODE_EXPOSE_NATIVE_TOOLS=true`, also streamed as `opencode.tool_call` SSE
  events.
* Client tools are bridged through the prompt (see `src/adapter/common/tools.rs`);
  the classic OpenAI `tool_calls` / Anthropic `tool_use` shapes are produced from
  the parsed envelope.
* `POST /v1/embeddings` always answers `501 not_implemented_error` because no
  embedding model is exposed by OpenCode.
* Model names accept both `provider/model` and the bare `model` id, plus an
  optional `#variant` suffix and `OPENCODE_MODEL_ALIASES` indirection.
* Every response carries `x-request-id`: a caller-supplied value that matches
  `[A-Za-z0-9._:-]{1,128}`, otherwise a generated id. It is the request id used
  by access/error logs, response headers and completion audit lines, so it
  correlates the log lines of one request.
* JSON output is bridged through the prompt, exactly like tool calling:
  `response_format` (chat) and `text.format` (responses) become a
  `# Response format` prompt section (`InternalRequest.responseFormat`). Nothing
  validates the reply server-side, so `strict: true` is rejected rather than
  accepted-and-ignored, and `/v1/responses` echoes the effective nested object
  `text: {format: {"type":"text"}, verbosity?}` (format defaults to text).
  `text.verbosity` is a bounded best-effort prompt instruction; `truncation:
  "auto"` conservatively drops oldest complete input turns against the model
  context and reports `x_opencode.dropped_input_items` (`"disabled"` is the
  default and trims nothing).
* Client disconnects are detected from the response connection
  (`src/http/disconnect.rs`); an in-flight turn is interrupted, the sticky slot
  is released and a pending media download is aborted.
* `POST /v1/completions` maps a legacy `prompt` (a string, or a single-element
  array) onto one user turn and re-frames the same normalised events
  as `text_completion` objects or `text_completion` SSE chunks; `echo: true` is
  rejected with `400 unsupported_parameter` because the prompt is not replayed
  verbatim by the agent, and so is a `prompt` array with more than one element —
  silently joining them returned a completion that matched none of the prompts.
* `parallel_tool_calls: false` on the OpenAI surfaces reaches the tool bridge and
  caps the model at one bridged call per turn; the default wording is unchanged.
* `/v1/responses` reports `status: "failed"` with an `error` object when the turn
  ends with `finishReason: "error"`, and the streamed form emits a terminal
  `response.failed` event (the `event: error` frame is kept for compatibility).
* `/ready` is public and therefore reads **cached** state only; it answers `503`
  while draining, until an upstream endpoint is resolved and a non-empty model
  catalogue has been loaded, and while a started upstream event stream is
  disconnected (a stream that was never started is not required by the probe).
  Forcing a refresh happens through `POST /admin/models/refresh`, which is
  authenticated.
* `GET /admin/config` returns the effective configuration with the API keys and
  the upstream password redacted (`apiKeyCount`, `passwordConfigured`).
* Every completion surface rejects a request that normalises to **no** message
  content with `400 invalid_request`: `/v1/messages` names `messages`
  ("At least one message must carry text, media or a tool result"), the OpenAI
  chat surface names `messages` and `/v1/responses` names `input`. A message/input
  item that carries no text, no attachment and no tool call (or tool-call id) is
  dropped first, so `content: ""`, `content: []` and an `item_reference`-only
  `input` can no longer reach the orchestrator and be answered 200 from the
  literal `"Continue."` fallback. The check runs after media resolution, so a
  media-only message whose attachment was omitted still carries the omission note
  and is kept.
* The Anthropic streamed form closes whatever content block it opened before it
  writes a terminal `error` frame — both the in-band `kind: "error"` event and an
  exception thrown by the event iterator — mirroring the `finishReason: "error"`
  path. The `error` frame carries no partial message, so returning before the
  `content_block_stop` left the client with a block it could never close; any
  text withheld by the stop-sequence lookahead is flushed first.
* `/v1/responses` applies the already-pulled `start` event to the stream state
  **before** `response.created` / `response.in_progress`, so both head frames and
  the `response.completed` object carry the same `x_opencode.session_id`,
  `agent`, `variant` and `reused_session`. The pre-flight `error` guard stays
  first, so a turn that fails before its first real event still commits no SSE
  head and the client sees the HTTP status. The `start` application is
  idempotent, because the loop applies the same event when it reaches it.
* Anthropic block order: the buffered `content` array is always ordered
  `thinking` → `text` → `tool_use`, while the **streamed** form announces each
  block at the index that is free when its first delta arrives. For the usual
  reasoning-then-text turn the two agree; a turn that emits text and only later
  reasoning streams `[text, thinking]`. The streamed order is the deliberate
  latency trade-off documented in `docs/VERIFICATION.md`; clients that assemble
  `content[]` from a stream must not assume the buffered order. `docs/API.md`
  states this per surface.

## 7. Compatibility boundaries and permanent state (spec §7.6)

"Unchanged behaviour" means the observable contracts below; they are the design
basis of the golden-fixture harness.

* **HTTP semantics.** Preserve method routing, status codes, gateway/documented
  response headers (names case-insensitive, values exact), content types, JSON
  structure/types/values including error bodies and branched-on `code`/`param`
  fields, SSE frame events/data/order/comments, redirects (none), auth
  challenges, limits, timeouts and connection-abort outcomes. Not part of the
  contract: header casing/order, `Date`/`Server`/`Connection`/`Keep-Alive`, chunk
  boundaries/transfer framing, TLS handshake details, and JSON whitespace/key
  order/equivalent numeric spellings. Malformed-request handling still passes
  through request-id/CORS/error-envelope/failed-auth-limit/metrics semantics.
  Only transport artifacts listed here are normalized; any unexplained mismatch
  fails the gate.
* **HTTP transport limits and timeouts.** The HTTP/1 listener mirrors the Node
  22 defaults Fastify runs with: `headersTimeout` 60 s (an incomplete request
  head receives Fastify's raw 408 JSON response and the connection closes), a
  5 s idle keep-alive timeout between responses (silent socket close; the timer
  is not armed while a request or streaming/SSE response is active),
  `maxHeaderSize` 16 KiB and 1 000 request-header lines (overflow receives
  Fastify's raw 431 JSON response). These parser-level failures bypass the
  gateway middleware exactly as they bypass Fastify hooks in Node.
* **Logs.** Preserve Pino-compatible JSON line fields for the gateway's own
  events (`level`, ISO `time`, `service`, `instance`, `msg`, request/error
  serializers, custom fields), message/level vocabulary, `[redacted]` treatment
  and the rule that query strings/prompts/headers/credentials never appear.
  `OPENCODE_LOG_LEVEL` and `OPENCODE_LOG_PRETTY` are preserved; pretty mode is an
  equivalent human-readable rendering, not a byte-for-byte `pino-pretty` clone,
  and may fall back to JSON. Tests assert required fields, levels, serializers
  and secret absence rather than timestamp precision or colour escapes.
* **Ambient runtime environment.** The compatibility surface is the documented
  application env vars, `.env` handling and the OpenCode CLI protocol. Node-only
  runtime tuning such as `NODE_OPTIONS` and `NODE_TLS_REJECT_UNAUTHORIZED` is
  **not** emulated (disabling TLS verification is not carried forward as a
  security regression). `NODE_EXTRA_CA_CERTS` **is** honoured: the PEM bundle it
  names is added to the native system trust roots for the Rust TLS client
  (`src/upstream/tls.rs`), documented in `docs/CONFIGURATION.md`.
* **Persisted state and rollback.** Rust reads and writes the existing v1
  formats — `sessions.json`, usage-ledger JSONL, idempotency JSONL — and the same
  upstream log naming/rotation paths. Format compatibility is permanent, not
  migration-only, so rolling back to the last Node release after cutover does not
  corrupt or strand state. Unknown/newer versions and corrupt/unreadable state
  fail closed: an existing `sessions.json` that is not a valid v1 envelope
  (corrupt JSON, unexpected shape, unsupported version, read error), or an
  existing usage/idempotency JSONL containing unreadable, invalid or unknown
  records (other than a first line deliberately cut by the bounded tail read),
  logs a warning, keeps the store working in memory and disables all later
  persistence writes/resets for that store's lifetime, leaving the original
  bytes verbatim for rollback or repair. This intentionally supersedes Node's
  silent-overwrite behaviour for corrupt/unknown files per spec §7.6. A valid
  v1 `sessions.json` with a foreign fingerprint keeps the existing replacement
  behaviour for the pid-scoped default instance. The same fail-closed rule
  applies to Prometheus metric names/types/labels, which are public monitoring
  contracts.
* **Verification.** `docs/VERIFICATION.md` records the Rust rewrite's parity
  evidence (74 Node-oracle fixtures, golden replay, process scenarios, unit
  suite), the final verification commands and the accepted residual coverage
  limits.
