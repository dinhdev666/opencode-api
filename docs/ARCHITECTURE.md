# OpenCode API — architecture and internal contract

This document is the frozen interface contract for the codebase. Every module
below has a single owner; the public function signatures in this file must not be
changed without updating all call sites.

## 1. What the gateway does

`opencode-api` exposes the AI models that the **OpenCode CLI 2.x** runtime can
reach through industry-standard HTTP surfaces:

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

Default listen address: `http://127.0.0.1:20123`.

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
notifies subscribers through `onReconnect`. `runCompletion` records the gap and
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
documented heartbeats, overridable through `EventHubOptions.idleTimeoutMs` in
tests); the connect phase alone is bounded by the same duration, so an upstream
that accepts the socket and never writes a response head cannot park the hub
indefinitely. That connect timer is cleared as soon as the response head arrives,
and the read loop then keeps **one** watchdog timer for the whole attempt,
refreshed before every `read()` (a per-read promise race cost two promises and a
timer per chunk — 12 µs of a 13 µs frame when the upstream flushes one frame per
segment). Expiry cancels the reader, which settles the pending read immediately,
and fails the connection so the loop reconnects with `reason="idle"`. Half-received
frame text is assembled in a buffer capped at 1 MiB; a chunk that crosses the cap
without a blank line drops the partial frame (unusable either way), increments
`event_frames_dropped_total{reason="malformed"}` and starts the next frame from a
clean buffer, so a re-framing proxy or a dialect mismatch cannot grow the buffer
without bound or turn every chunk into an O(buffer) scan. `stop()` and
every other exit cancel the response body reader and zero the
`event_stream_connected` gauge, and `#controller` is cleared when a connection
attempt returns. Each loop is stamped with a generation that `stop()` retires, so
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

`fromUpstreamError()` maps this to HTTP 429 with a `retry-after` header. Some
models can return `503 ServiceUnavailableError` ("Model is unavailable") — mapped
to `overloaded_error`.

## 3. Request pipeline

```
client → Fastify route (surface adapter)
       → InternalRequest                     (src/types/internal.ts)
       → runCompletion()                     (src/upstream/completion.ts)
            ├─ ModelRegistry.resolve()        model + capabilities
            ├─ resolveVariant()               reasoning_effort → variant
            ├─ SessionStore.acquire()         sticky session or fresh replay
            ├─ OpencodeClient.createSession() when not reusing
            ├─ EventHub.subscribe()           before prompting
            ├─ OpencodeClient.prompt()
            └─ normalised CompletionEvent stream
       → surface adapter re-frames events as OpenAI/Anthropic SSE or JSON
```

`runCompletion()` is the single source of truth for model behaviour: every
surface must consume it and must not talk to `OpencodeClient` directly for
completion work.

`runCompletion()` is now an operational wrapper around `runCompletionCore()`.
The wrapper owns active-completion/TTFT metrics, optional turn registration and
operator cancellation, opt-in pre-output fallback chains, the process usage
ledger and the single per-turn audit log line; the core still owns model
resolution, sticky sessions, prompting and event interpretation.

## 4. Module ownership and public API

### 4.1 `src/types/internal.ts` (frozen)

`Surface`, `Attachment`, `AttachmentKind`, `ToolDefinition`, `ToolCall`,
`MessageRole`, `InternalMessage`, `ReasoningRequest`, `ResponseFormat`,
`InternalRequest`, `Usage`, `FinishReason`, `NativeToolActivity`,
`CompletionEvent`, and the `EMPTY_USAGE` constant every adapter starts from.

`InternalRequest.parallelToolCalls?: boolean` (absent/`true` = the model may emit
several bridged calls) was added; the unused `InternalRequest.sticky` flag was
removed; `Surface` gained the `openai.completions` member for the legacy
completions endpoint. `CompletionEvent` `text_end` and `reasoning_end` gained an
optional `messageId` (the upstream assistant message id when known) so streamed
surfaces can use the same identifiers as the buffered aggregate.
`InternalRequest.serviceTier?: string` is the latest additive field: the OpenAI
surfaces accept `service_tier` for client compatibility, record it there and name
it in `x_opencode.unapplied`, because no OpenCode equivalent exists.
The terminal `CompletionEvent` (`kind: "end"`) gained an optional `cost`: the sum
of the `session.step.ended` costs the provider reported for the turn, absent when
no step reported one, so a surface publishes `x_opencode.cost` only when the
number is real. `session.step.ended` `cost` and the per-step reconciliation of
`session.text.ended` / `session.reasoning.ended` (see §4.3) are the two upstream
facts behind it.

`InternalRequest.stop`, `maxTokens`, `temperature` and `topP` were write-only for
a while. `stop` is now consumed by the Anthropic surface and by the OpenAI chat
and completions adapters (see §6), which truncate the visible text at the first
delimiter; `maxTokens`, `temperature` and `topP` stay recorded-but-not-forwarded
on the Anthropic surface, while the OpenAI surfaces accept the generation knobs
only for client compatibility and report them in `x_opencode.unapplied` so the
caller can see they were not applied. Every reference doc says so per surface.
`CompletionEvent` `start` gained optional `fallbackFrom` and `fallbackAttempts`
when an opt-in pre-output fallback answered instead of the requested model;
`CollectedCompletion` mirrors them (plus `outputOrder`, the visible-item arrival
order used by buffered `/v1/responses`).

### 4.2 `src/errors.ts` (frozen)

```ts
class ApiError extends Error {
  status: number; kind: ErrorKind; code: string; param?: string;
  upstreamStatus?: number; retryAfterMs?: number; upstreamBody?: string;
  details?: Record<string, unknown>;
}
ApiError.badRequest/unauthorized/forbidden/notFound/notImplemented/timeout/internal/unavailable
toOpenAiError(error): OpenAiErrorBody
toAnthropicError(error): AnthropicErrorBody
fromUpstreamError(input): ApiError
toApiError(value, fallbackMessage?): ApiError
```

`fromUpstreamError()` preserves an upstream `404` as `not_found_error` (not as a
caller-fault `400`), because the sticky-session replay path in `runCompletion()`
must recognise a vanished session and retry on a fresh one; every other upstream
4xx except `408`/`429` is still reported as `invalid_request_error`.

### 4.3 `src/upstream/*` (frozen)

```ts
class UpstreamProcess { resolve(): Promise<UpstreamEndpoint>; status(): UpstreamStatus; invalidate(reason); reprobe(reason); stop(); shutdown(); markStale(reason) }
class OpencodeClient  { request<T>(path, options): Promise<T>; endpoint(); config; listModels(); listProviders(); listAgents();
                        createSession(payload, options?: { signal?: AbortSignal }); getSession(id); getMessages(id);
                        prompt(id, text, files?, options?: { signal?: AbortSignal });
                        interrupt(id); deleteSession(id); generate(id, prompt, opts); ping() }
class EventHub        { start(); stop(); ensureConnected(timeoutMs); subscribe(sessionId, listener); onReconnect(cb);
                        snapshot(); lastConnectedAt; lastFrameAt; lastReconnectAt; reconnectCount; frameCount }
class ModelRegistry   { catalog(force?); list(); agents(); providers(); find(name); resolve(name);
                        variantsOf(info); supportsInput(info, modality);
                        isModelHealthy(model); recordModelFailure(model, error); recordModelSuccess(model);
                        modelHealth(model); healthSnapshot() }
class SessionStore    { acquire(input): AcquireResult; commit(key, sessionId, input);
                        release(key, sessionId?, keep?); invalidate(key, reason, sessionId?);
                        clear(); sweep(now?); list(); size(); startSweeper(intervalMs?); stop(); onEvict(handler) }
class TurnRegistry    { register(input); update(turnId, patch); cancel(turnId); cancelByRequestId(requestId);
                        cancelAll(); findByRequestId(requestId); wasCancelledByOperator(turnId);
                        remove(turnId); size(); list(filter?) }
runCompletion(request, deps, options?): AsyncGenerator<CompletionEvent>
collectCompletion(request, deps, options?): Promise<CollectedCompletion>
estimatePromptTokens(request): number
hashTools(tools): string
deriveKey(input): string
hashMessages(messages): string
sessionHashStats: { serialisedCharacters: number }
BRIDGE_DENIED_ACTIONS: readonly string[]
```

`CompletionDeps` accepts optional `usage?: UsageLedger` and `turns?: TurnRegistry`
(production `completionDeps(ctx)` always supplies both); `CompletionOptions`
gained optional `requestId` and `keyFingerprint` for correlation and accounting.
The wrapper records `opencode_api_active_completions{surface,stream}` and
`opencode_api_time_to_first_token_seconds{surface,model,stream}` (admission to
first visible text/reasoning/tool content), and `tokens_total` now also counts
`cache_read` and `cache_write` directions. Fallback candidates come from
`Config.modelFallbacks` and are attempted only when an error is eligible
(429/502/503 rate-limit/overload/unavailable, not cancellation/auth/timeout) and
no event has been emitted yet; once output starts, failures are final. An
operator cancel aborts the turn's own combined signal with a `request_cancelled`
ApiError; the wrapper removes the turn and records `cancelled` in the ledger.
Each admitted turn settles exactly once: ledger totals/breakdowns, and one
`completion finished` info log carrying ids, outcome, bounded error code,
duration, optional first-token time, token classes and cost — never prompt,
response text, media, headers or credentials. Abandonment settles as cancelled.

`OPENCODE_ALLOWED_MODELS` is a deployment-wide allow-list, not a per-key control:
every accepted key sees the same set. `ModelRegistry.catalog()`, `cached` and the
public `find()` return the **filtered** view, so the listing, the `GET
/v1/models/{id}` lookup and `/ready`'s "at least one model" test all agree that a
model this deployment will not serve does not exist; the empty-answer retention
clock and the raw catalogue stay keyed on the unfiltered upstream answer, so a
filter can never be mistaken for an upstream empty catalogue. `resolve()` looks
the model up unfiltered and then rejects one outside the list with `400
model_disabled` (`param: "model"`) **before** the `enabled` check and before any
session exists, so a refused model costs no upstream work. An entry matches the
canonical `provider/model` id, the bare id, or an alias that resolves to the
model; every variant of an allowed model is allowed. Unset means no filtering.

The session identity covers the model, agent, variant, tool-set hash and
permission profile: `AcquireInput.permissionProfile` and `SessionRecord.toolsHash`
are part of `deriveKey` and are compared when a candidate is reused, so a cached
session is never handed to a request that needs a different set of native-tool
permissions — even through an explicit `x-conversation-id`.

`markStale(reason)` always drops the cached endpoint; when it was a spawned child
it also kills and forgets the process, so the next `resolve()` spawns a
replacement instead of retrying a dead URL. A failed start is remembered: after a
spawn or readiness failure, and equally after a configured `OPENCODE_SERVER_URL`
(or a re-probe) fails, `resolve()` fails fast with `503 upstream_unavailable` for
a bounded, exponentially growing window (at most 30 s) instead of paying another
probe once per incoming request, and the window resets after a successful start.
Every publication of an endpoint re-checks the stop generation captured when the
resolve began, so a `stop()` that races a spawn or a discovery wins: the racing
`resolve()` rejects and `status().ready` stays false instead of resurrecting the
endpoint the operator just stopped.
`reprobe(reason)` is the non-destructive variant: it drops the published endpoint
but keeps the child and the URL/password it reported, so the next `resolve()`
re-probes that remembered endpoint (bounded by `#probe`'s own 5 s timeout) and
republishes it when it answers — only a failing re-probe escalates to
`markStale()` and a replacement. `OpencodeClient` uses exactly that split: a
**request timeout** calls `reprobe()`, because a server that is merely slow must
not have the shared child SIGKILLed under every other in-flight turn, while a
**network error** and a `401` still call `markStale()`. `stop()` and `shutdown()`
clear a pending re-probe.

Endpoint probing classifies the answer as `ok`, `unauthorized` or `absent`:
`200` and `400` count as `ok` (an OpenCode build that rejects an unauthenticated
`/api/model` is still reachable), `401`/`403` are `unauthorized` and produce
`503 upstream_unauthorized` naming `OPENCODE_SERVER_PASSWORD` instead of the
misleading "not reachable", and anything else is `absent`. Discovery accepts only
`ok`, so an unrelated service that happens to answer `401` is never published as
the upstream.
Catalogue calls (`listModels`, `listProviders`, `listAgents`) use a short dedicated
timeout (`OpencodeClientOptions.catalogueTimeoutMs`, default 10 s) rather than the
600 s turn budget. `SessionStore.acquire({ fresh: true })` skips cached
candidates while keeping the conversation key, so a stale-session replay caches
its replacement where the next turn of that conversation will find it.

A 2xx body must be a JSON object (checked once in `request()`). The two methods
whose callers dereference the documented `{ data: … }` envelope — `createSession()`
and `prompt()` — additionally reject a body whose `data` is missing, `null` or not
an object with `503 upstream_invalid_json`, so a truncated or proxied answer is
reported as an upstream failure instead of escaping as a bare `TypeError` (HTTP
500) outside the `ApiError` taxonomy. `deleteSession()` is deliberately exempt: it
never reads the payload, and the success shape of `DELETE /api/session/{id}` is
not part of the verified protocol surface, so demanding a `data` field there could
fail a delete that actually succeeded.

`execute()`'s `finally` settles the sticky record on every exit. When the turn did
not complete it releases the record; a session that was **created for that turn**
(`!prepared.reused`) has no record yet, so the release finds nothing and the
eviction hook never fires — the upstream session would then outlive the failed
turn for the life of `opencode serve`. In that case the same `finally` also issues
a best-effort `deleteSession()`, so a first turn that fails (429, timeout,
disconnect, `event_stream_lost`) leaves no orphan. Reused sessions keep being
deleted by the session-store eviction hook.

With `OPENCODE_SESSION_CACHE=false` the turn is genuinely stateless: a completed
turn neither commits nor persists a record (the store stays empty, no
`sessions.json` is written) and the session created for it is deleted best-effort
instead, because nothing would ever reuse it and no eviction hook exists to
release it. `acquire()` never hands out a candidate in that mode, so the delete
can never race a reuse.

The caller's abort signal reaches **every** upstream call of a turn, including
the very first `createSession()`. It used to be threaded only into the
stale-session replay, so a client that disconnected while the initial session was
being created kept the handler (and the upstream call) alive for the full
`OPENCODE_REQUEST_TIMEOUT_MS` and then created-and-deleted a session for a caller
that was already gone.

The first-token watchdog bounds a **silent** upstream, not an unproductive one:
`OPENCODE_FIRST_TOKEN_TIMEOUT_MS` is re-armed by every liveness frame — a text or
reasoning delta, a `session.step.started` and each `session.tool.*` event — so a
turn whose agent is running a long native command is not killed with "produced no
output". `sawText` still disables the watchdog once real output exists, and a turn
that emits `session.step.started` and then goes silent is still bounded.

`session.execution.interrupted`, and `session.idle` with
`outcome: "interrupted"`, end the turn with `finishReason: "cancelled"` instead of
a normal `stop`; `finalise()`'s `bridgedToolCalls > 0` precedence still wins, and
the Anthropic surface renders `cancelled` as `end_turn` plus
`x_opencode.interrupted: true`.

`stop()` is deliberately **non-terminal**: `POST /admin/upstream/restart` and the
retry paths call `stop()`/`invalidate()` and then `resolve()` again, and
`test/process.test.ts` pins that. It also terminates a child that has been spawned
but not yet adopted (a start still inside its readiness window lives only in
`#liveChildren`) and awaits the in-flight start, so an admin restart during a cold
start no longer adopts the very server it was asked to replace. `shutdown()` is
the terminal variant, used only
by the process-exit path (`src/http/shutdown.ts`): it awaits an in-flight start,
SIGKILLs every child that never reached `#child`, and makes any later `resolve()`
reject with `503 upstream_unavailable`.

The entry point registers its SIGINT/SIGTERM/SIGHUP handlers **before** the
upstream warm-up, so a signal during a cold start still runs the bounded shutdown
and kills the child the warm-up already spawned. `process.on("exit")` cannot cover
a signal-terminated process, so it stays a last-chance hook only.

`UpstreamStatus` carries the usual endpoint/binary/last-error fields plus
`stderrTail?: string[]` (the last ≤ 50 stderr lines of the supervised child,
cleared on every spawn), which `GET /admin/status` returns with the credential
redacted. The child's stdout/stderr are otherwise inspected through a bounded tail
only: once readiness has been published the pattern scan stops entirely, so a
chatty long-lived server cannot grow the buffer or the per-chunk cost.

The spawned server's credential must never reach disk or a caller.
`redactUpstreamSecret()` masks `server password <value>` (and a leaked
`Authorization: Basic <base64>`) and is applied to every copy written to
`<dataDir>/logs/opencode-<port>.log`, to the stderr excerpts embedded in a spawn
failure message, to the ring-buffer push and, authoritatively, to
`status().stderrTail` on read. The readiness scan keeps the raw chunk — the
password has to be parsed out of it — and the log stream carries an `'error'`
handler, so a full disk or an unwritable log directory degrades to one warning and
a disabled log file instead of an uncaught exception that kills every in-flight
turn. The file itself is bounded: its size is measured on open (so a file left by
an earlier run counts) and it is truncated and reopened once appending a chunk
would cross `OPENCODE_UPSTREAM_LOG_MAX_BYTES` (default 32 MiB, `0` disables the
cap), which keeps a chatty long-lived server from filling the disk. A single chunk
larger than the cap is still written whole, so the file is bounded by the cap plus
one chunk.

`<dataDir>/sessions.json` is an envelope `{ version, fingerprint, records }` where
`fingerprint` is `Config.instanceId`. A `ses_*` id only exists inside the upstream
process that created it, so on load the store ignores records written by another
gateway instance instead of replaying prompts against a dead session id. Because
the default instance id contains the pid, an unpinned `OPENCODE_INSTANCE_ID`
means a restart starts with an empty persisted cache.
Expired persisted records are queued through `onEvict` during load (never those
from a foreign fingerprint), so a pinned instance with a long-lived upstream
deletes their upstream sessions instead of orphaning them. Session records also
carry optional `possibleLeftovers`/`lastMessageIds` metadata when a turn ended
before the upstream turn terminal; reuse of such a record drops unorderable
leftover frames until a frame attributable to the new turn arrives. Stale
`created < turnFloor` frames are filtered before ownership state changes.

`collectCompletion()` adopts a consolidated `text_end` / `reasoning_end` payload
only when it is **longer** than the text accumulated from deltas. What makes that
rule safe is that `runCompletion()` never emits a *step's* snapshot as if it were
the turn's: `session.text.ended` and `session.reasoning.ended` are step-scoped, so
the orchestrator reconciles each one against what that same step already delivered
through the delta channel and emits only the unseen tail as a `text_delta` /
`reasoning_delta`. A step that sent no deltas contributes its whole snapshot that
way, and the `text_end` / `reasoning_end` frames it emits afterwards carry the turn
text produced **so far**. Splicing a step snapshot by cumulative length instead
produced `ab` + `efg` for the answer `abcdefg`, and the `stop` filter — which only
sees the delta channel — never matched a delimiter that straddled the boundary.
The streamed surfaces apply the same "adopt only when longer" rule and emit the
unseen suffix on their own delta channel (`response.output_text.delta` /
`response.reasoning_summary_text.delta`), so a client that accumulates deltas and
one that reads the final payload always agree.

The per-turn bridge between the shared event hub and a completion is a bounded
queue: `EventQueue` appends in O(1) and drains through a head cursor, and it holds
at most `config.queueMaxEvents` frames (`OPENCODE_QUEUE_MAX_EVENTS`, default
10 000; `MAX_QUEUED_EVENTS` is only the default the constructor uses). Past that
the frame is dropped and the turn fails through the existing
`event_stream_lost` path — a dropped frame leaves a gap, so failing is the only
honest outcome — and the sticky slot is released in `finally`. A consumer parked
on a slow reader can therefore not grow the heap without bound.

`completions_total` records an outcome for every exit, including failures:
`finish_reason` stays within the documented `FinishReason` values and a failure
adds a bounded `error_code` label (the gateway's own `ApiError.code`), so a lost
event stream is counted as `finish_reason="error", error_code="event_stream_lost"`
rather than as its own finish reason. The label is filtered through a closed
allow-list built from the gateway's own codes, the provider codes documented in
§2 and `http_<status>`, with `"other"` as the fallback — several paths copy the
code verbatim from an upstream `record.type` / `_tag`, and prom-client never
evicts a label set, so an unfiltered value would become a permanent time series.
Pre-flight exits count too: model resolution, modality validation and session
creation fail before `execute()` can report its own outcome, so they are recorded
in the same counter with the model label that is actually known (`"unknown"` when
resolution itself failed). `upstream_restarts_total{reason}` is
classified once per published server (`initial`, `stale`, `invalidated`,
`restart`).

Upstream JSON responses are read through a bounded reader capped by
`OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES` (default 16 MiB); overflow cancels the
reader and yields `503 upstream_invalid_json`. The child log file is written as
redacted complete lines (with a bounded partial-line buffer and stateful
drop-until-newline after truncation), so a credential marker/value split across
pipe writes cannot leak a suffix. Catalogue entries are normalised at the client
boundary (optional `variants`, `name`, capability arrays) so one malformed
optional field cannot break listing/completion.

### 4.4 `src/adapter/common/*` (frozen)

```ts
// reasoning.ts
EFFORT_ORDER, normaliseEffort(v), effortFromBudget(n), budgetFromEffort(e),
supportsReasoning(variants), resolveVariant(input): VariantDecision,
reasoningFromEffort(v), reasoningFromThinking(obj),
nearestByEffort(items, effortOf, target)

// tools.ts
TOOL_CALL_OPEN, TOOL_CALL_CLOSE,
createToolBridge(tools, choice?, options?: { parallelToolCalls?: boolean }): ToolBridge,
parseAssistantText(text, allowedNames?: Iterable<string>): {text, calls},
parseToolCallBody(body, allowedNames?: Iterable<string>): ToolCall[],
normaliseArguments(args): string, renderTranscript(messages): string,
renderToolResult(message): string, class ToolCallFilter(allowedNames?: Iterable<string>)

// `class ToolCallFilter` exposes `get scannedCharacters()`, a diagnostic counter
// that pins the linear scan of a bridged tool-call envelope.

// `push()` and `finish()` share one drain path, so the streamed parser and
// `parseAssistantText()` (which funnels the whole message through a single
// `push()`+`finish()`) cannot apply different text rules. They differed before:
// `push()` dropped the code fence that immediately precedes an envelope from the
// text before it, while `finish()` returned the held suffix verbatim, so a fence
// a delta boundary left pending survived the streamed parse and reached the
// caller as a leading ` ``` ` the buffered body of the same turn does not
// contain. The one remaining difference is the `final` flag: a decision a later
// delta could still change (a partial marker, a fence that may yet be followed by
// an envelope) is held while streaming and resolved on flush. Fence look-behind
// is bounded by `FENCE_TAIL_LIMIT`, so a pathological fence tail is treated as
// text rather than scanned without bound.

// The optional `allowedNames` set is the declared tool list. A bridged call whose
// name is not in it is treated exactly like an unparsable body: it produces no
// call and its text stays visible to the caller. OpenAI and Anthropic can never
// name a function the request did not declare, and the orchestrator forces
// `finish_reason: "tool_calls"` whenever a call was bridged, so without the
// allow-list a hallucinated — or injected — name reached the client as a
// legitimate call. `createToolBridge()` binds the declared names into both
// `createFilter()` and `parse()`.

// `createToolBridge` throws `ApiError.badRequest(..., { code: "invalid_request",
// param: "tool_choice" })` when the choice requires a tool call but `tools` is
// absent or empty, and when `tool_choice` names a function the request never
// declared, so the check runs once for every surface.

// usage.ts
// Upstream `tokens.output` excludes the thinking tokens and reports the cache
// buckets apart from `input`. `Usage.totalTokens` is `input + output +
// reasoning`; the wire `total_tokens` is wider, because each surface folds
// `cache_read`/`cache_write` into its prompt (or keeps the Anthropic split).
EMPTY_USAGE, toUsage(tokens), addUsage(a, b), estimateTokens(text), estimateConversationTokens(parts)
openAiTokenTotals(usage): { promptTokens, completionTokens, totalTokens }

// request.ts
// Optional request fields serialised as an explicit `null` by an SDK mean
// "unset". Each surface owns its field-name set; the stripping algorithm is
// shared so the four adapters cannot drift.
stripNullFields(body, unsetFields): unknown

// media.ts
// Media-source normalisation and the request-wide attachment pool shared by the
// OpenAI and Anthropic adapters. `MessageMediaDraft` / `resolveMessageMedia()`
// were moved here from `openai/chat.ts`; chat re-exports them so an existing
// caller keeps working.
recordAttachmentOmission(ctx, omission), isDataUri(value),
mediaSourceFromUrl(url, extra?), mediaMarker(kind, hint),
assertImageDetailAuto(detail, field, param),
interface MessageMediaDraft { message: InternalMessage; sources: MediaSource[] }
resolveMessageMedia(drafts, config, options): Promise<InternalMessage[]>

// http.ts
headerValue(request, name)

// stop.ts
// Caller-supplied stop delimiters, shared by `/v1/chat/completions`,
// `/v1/completions` and `/v1/messages`. Each streaming stop filter re-scans its
// held lookahead window for every declared sequence on every delta, so the
// field is bounded: `MAX_STOP_SEQUENCES` (16), `MAX_STOP_SEQUENCE_LENGTH` (256)
// and `MAX_STOP_SEQUENCE_CHARS` (1024, combined characters). `normaliseStopSequences()`
// accepts the string and array spellings, drops empty entries (their historical
// meaning) and throws `400 invalid_request` naming `param` past a cap, so an
// unbounded delimiter list can no longer block the event loop for seconds per
// request.
MAX_STOP_SEQUENCES, MAX_STOP_SEQUENCE_LENGTH, MAX_STOP_SEQUENCE_CHARS,
normaliseStopSequences(value, param): string[]
```

### 4.5 `src/media/*` (owned by the media workstream)

```ts
// resolve.ts
export interface MediaSource { url?: string; dataUri?: string; base64?: string; mime?: string;
                               path?: string; name?: string; }
export interface ResolveOptions { field?: string; signal?: AbortSignal; budget?: MediaBudget }
export type OmissionReason = "count" | "bytes";
export interface OmittedAttachment { index: number; name?: string; reason: OmissionReason }
export interface MediaBudgetLimits { maxCount: number; maxBytes: number }
export interface MediaBudget extends MediaBudgetLimits {
  usedCount: number; usedBytes: number; claimSlot(): boolean; releaseSlot(): void; admit(bytes: number): boolean;
}
export function createMediaBudget(limits: MediaBudgetLimits): MediaBudget;
export class AttachmentOmittedError extends ApiError { reason: "count" | "bytes" }
export function resolveAttachment(source: MediaSource, config: Config,
  opts?: ResolveOptions): Promise<Attachment>;
export interface ResolveAttachmentsOptions extends ResolveOptions { concurrency?: number;
  onOmit?: (omission: OmittedAttachment) => void }
export interface ResolveAttachmentsResult { attachments: Attachment[]; omitted: OmittedAttachment[] }
export function resolveAttachments(sources: readonly MediaSource[], config: Config,
  opts?: ResolveAttachmentsOptions): Promise<ResolveAttachmentsResult>;
export function describeUrl(url: URL): string;
export function assertEncodedSourceValid(source: MediaSource, field: string, limitBytes: number): void;
export function formatOmissionNote(omitted: readonly OmittedAttachment[], limits: MediaBudgetLimits): string;
export function buildDataUri(attachment: Pick<Attachment, "data" | "mime">): string;
export function isPrivateHost(host: string): boolean;
export function isWithinRoots(candidate: string, roots: readonly string[]): boolean;

/**
 * Diagnostics hook. Media failures are reported to the caller with a fixed
 * message class (never the errno, never a URL with userinfo, so a download
 * cannot be used as a port-scan oracle); the transport detail goes here.
 * `setMediaLogger()` is wired once in `src/index.ts`.
 */
export interface MediaLogger { debug(obj: Record<string, unknown>, message: string): void }
export function setMediaLogger(logger: MediaLogger | undefined): void;

// mime.ts
export function kindFromMime(mime: string): AttachmentKind;
export function sniffMime(buffer: Buffer, fallback?: string): string;
export function isValidMimeType(value: string): boolean;
export function normaliseMimeType(value: string): string | undefined;
export function isImage(mime: string): boolean;
export function isAudio(mime: string): boolean;
export function isVideo(mime: string): boolean;
export function isPdf(mime: string): boolean;
export function isTextual(mime: string): boolean;
export function extensionToMime(extension: string): string | undefined;
export function mimeFromFileName(fileName: string): string | undefined;
export function normalise(mime: string): string;
```

Rules: reject `http(s)` when `config.allowRemoteMediaUrls` is false; reject
private/loopback hosts when `config.allowPrivateMediaUrls` is false (the shipped
default, so the guard is active out of the box); reject local paths when
`config.allowLocalFiles` is false and when the resolved real path is outside
`config.allowedFileRoots`; enforce `config.maxAttachmentBytes` while streaming the
download and while reading a local file through the same bounded chunk loop (do
not buffer unbounded; the `stat` size can be stale). When private URLs are blocked
the remote download is
dialled with `node:http`/`node:https` and a `lookup` callback pinned to the
validated address list, so the guard and the connection cannot disagree (DNS
rebinding); the resolver runs once per hop and the whole list is pinned, which
keeps Node's happy-eyeballs fallback available. Redirects are followed manually
with per-hop re-validation, an `https:` → `http:` downgrade is refused, and every
hop body is destroyed before the next hop is validated, so a redirect the scheme
allow-list rejects cannot park a keep-alive socket. Name resolution counts against
`config.mediaFetchTimeoutMs` and the caller's disconnect signal, so a stalled
resolver cannot hold a request past its budget. The
download requests `accept-encoding: identity` and rejects any other
`content-encoding` with `400 attachment_download_failed`, because the byte caps
bound the bytes as received and a compressed body would otherwise be inlined and
labelled as media.

A declared MIME value (`media_type`, `mime_type`, or a remote `Content-Type`) is
embedded in the upstream `data:` URI only when it matches the RFC 6838
`type/subtype` grammar; otherwise the bytes are sniffed and, failing that, labelled
`application/octet-stream`. A value carrying a comma would otherwise turn the
payload into a non-base64 body the receiver never decodes. `sniffMime()`'s
fallback goes through the same validator, and the two-byte `BM` signature only
matches a BMP header with plausible size, reserved and pixel-offset fields, so a
text payload that merely starts with `BM` keeps its declared type.

`isPrivateHost()` normalises the address itself before classifying it: an IPv6
zone identifier (`%en0`, `%25en0`) is stripped, any IPv6
spelling (full, compressed, IPv4-mapped, IPv4-compatible, dotted tail, leading-zero
groups) is expanded
first, then IPv4 is canonicalised, then loopback, RFC1918, link-local, unique-local,
multicast, `0.0.0.0`, `100.64/10` and the cloud-metadata ranges are matched. IPv4 is
parsed in every spelling the WHATWG URL parser accepts (`0177.0.0.1`,
`0x7f.0.0.1`, the single integer `2130706433`, `127.1`). A
colon-containing host that `net.isIP` rejects, and an otherwise unrecognised IPv6
literal whose last 32 bits decode to a private IPv4, are treated as private, as are
the transition prefixes that can carry another address family (NAT64, 6to4,
Teredo) and the ISATAP interface identifier; a
single trailing dot is stripped before the hostname table is consulted, so
`localhost.` is loopback. A remote attachment stores `${host}${pathname}` in
`origin` — never a credential or a query string. The Anthropic omission
placeholder (the text a media block contributes when its bytes are not sent)
renders the same credential-free string and falls back to `[<type>]` for a URL it
cannot parse or that is not `http(s)`; `describeUrl()` is exported so both paths
share one rule.
`isWithinRoots()` compares resolved real paths, so a caller must `realpath` the
candidate first. Both are exported for the media path and for tests; the media
code never relies on `new URL()` having canonicalised the hostname.

A local file is read through **one** handle: `realpath` → roots check →
`fsp.open` with `O_NOFOLLOW` where the platform has it → `fstat` → `read`, so the
bytes cannot come from a path that was swapped after the check. Windows exposes no
`O_NOFOLLOW`, so there the final component is `lstat`-checked for a symlink or
junction before the open and the opened handle's `dev`/`ino` are compared with the
pre-open `lstat`, refusing the read on any mismatch. On Linux the opened
descriptor's own path (`/proc/self/fd/N`, i.e. the dentry the kernel opened) is
then re-checked against the roots, so a directory inside a root that is swapped
for a symlink between `realpath()` and the open cannot redirect the read outside
it. `ENOENT`/`ENOTDIR` map to 400 `attachment_not_found` and
`EACCES`/`EPERM`/`ELOOP`/`EISDIR`/`EBUSY` to 400 `invalid_attachment`; hard links
inside a root (and the name-based window on platforms without `/proc/self/fd`)
remain outside the guarantee, so an allowed root must contain no untrusted
writers.

Attachment caps are enforced **before** anything is fetched. Each request creates
one `MediaBudget` (from `config.maxAttachments` and `config.maxAttachmentBytes`)
and every adapter resolves its media against it: the count slot is claimed
synchronously, so a burst of blocks cannot all take the last slot, and a source
the budget cannot fit is reported through `OmittedAttachment` /
`formatOmissionNote` instead of being downloaded. Bytes are charged **when a
download settles**, not when the ordered ledger reaches its index: deferring the
charge let every remaining source download in full behind one stalled head
(measured 16x the request budget in network traffic and memory), while charging on
completion keeps retained bytes at one budget. The accepted attachment list is
still emitted in declaration order, but *which* sources are accepted can depend on
which download finishes first once the combined budget is exceeded. The pool is
bounded (4 by default, 8 maximum) and in-flight bytes are therefore bounded by
`poolSize × maxAttachmentBytes` transiently; an already-aborted caller is refused
before any source
— inline ones included — is decoded, and the first hard failure aborts the
request-level controller, which is also chained to the caller's disconnect signal — without
that, a rejected `Promise.all` left its siblings running to
`config.mediaFetchTimeoutMs`. The bounds are the same ones the prompt builder
applies later, so a request inside the caps behaves byte-identically.

Tool-result media: `tool_result.content` `image`/`document` blocks are resolved
through the same `resolveMediaBlock` path and attached to the enclosing **user**
turn, because `collectAttachments` forwards user-turn attachments only. The tool
message keeps a `[<type>: <mime>]` marker; `is_error: true` adds a `[tool error]`
prefix. `/v1/responses` applies the same rule to media inside
`function_call_output.output`: its `input_image`/`input_file`/`input_audio`/
`video_url` parts go through the shared pool and are attached to a synthetic
**user** turn, while the tool turn keeps the `[<type>: <mime>]` marker.

### 4.6 Surface adapters

Each route module exports one registration function and owns its wire
translation. OpenAI wire helpers shared by more than one route live in
`src/adapter/openai/shared.ts`; `openai/chat.ts` re-exports the historical
helper names so existing internal imports keep working.

```ts
// src/adapter/openai/chat.ts
export function registerOpenAiChatRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/chat/completions

// src/adapter/openai/responses.ts
export function registerOpenAiResponsesRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/responses

// src/adapter/openai/inputTokens.ts
export function registerOpenAiInputTokenRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/responses/input_tokens

// src/adapter/openai/completions.ts
export function registerOpenAiCompletionRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/completions

// src/adapter/openai/models.ts
export function registerOpenAiModelRoutes(app: FastifyInstance, ctx: AppContext): void; // GET /v1/models, /v1/models/:id, /v1/models/*

// src/adapter/openai/embeddings.ts
export function registerOpenAiEmbeddingRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/embeddings

// src/adapter/anthropic/messages.ts
export function registerAnthropicMessageRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/messages

// src/adapter/anthropic/countTokens.ts
export function registerAnthropicCountTokenRoutes(app: FastifyInstance, ctx: AppContext): void; // POST /v1/messages/count_tokens
```

`src/adapter/openai/shared.ts` owns the response-shaping rules every OpenAI
surface shares: error frames, finish-reason and usage mapping, the
`x_opencode` extension, unsupported-field checks, media-role checks and audio
MIME normalisation. `src/adapter/common/media.ts` owns
`MessageMediaDraft` / `resolveMessageMedia()` (one request-wide
`resolveAttachments()` call shared by chat and responses, so attachments of
different messages download concurrently while the budget and the omission
report keep their declaration-order semantics). `src/adapter/openai/chat.ts`
re-exports those media names for compatibility. The stop filter and buffered
truncation live in `src/adapter/common/stop.ts` and are imported directly.

Shared helpers each adapter may use:

* `ctx.completion.run(request, completionDeps(ctx), { signal })` → `AsyncGenerator<CompletionEvent>`
* `ctx.completion.collect(request, completionDeps(ctx), { signal })` → `Promise<CollectedCompletion>`
* `completionDeps(ctx)` from `src/context.ts`
* `SseWriter`, `sseWriterOptions(config)` and `combineStreamSignal(signal, writer)`
  from `src/http/sse.ts` (its head merges `reply.getHeaders()`, because
  `reply.hijack()` bypasses Fastify's serialiser)
* `createDisconnectSignal(request, reply)` from `src/http/disconnect.ts` — the
  only supported way to turn a client disconnect into an `AbortSignal`
* `ApiError` from `src/errors.ts` (throw it; the global error handler renders the
  right shape — Anthropic shape for `/v1/messages*`, OpenAI shape otherwise)
* `resolveAttachment` from `src/media/resolve.ts`
* `shutdown(deps, app, drainMs?)` from `src/http/shutdown.ts` — bounded drain used
  by the SIGINT/SIGTERM handler. The Fastify instance is built with
  `forceCloseConnections: "idle"`, so `app.close()` closes idle keep-alive sockets
  as it starts closing while in-flight requests keep running; when the deadline
  expires the helper calls `server.closeAllConnections()` — including any hijacked
  SSE socket — and that call is what force-closes the remainder. The deadline is
  the only force-close point: `"idle"` alone never cut an in-flight request short,
  and `src/index.ts` exits once `shutdown()` resolves.
  The upstream hook is `deps.upstream.shutdown?.() ?? deps.upstream.stop()`, so
  the process-exit path is terminal while the admin restart route keeps `stop()`.

**Never import `runCompletion` directly.** Always go through `ctx.completion`, so
tests can substitute a scripted runner (`test/helpers/context.ts`).

### 4.7 `src/http/*` lifecycle and feature modules

`DrainController` (`src/http/drain.ts`) holds process-local drain state exposed
on `AppContext.drain`. While draining, `/ready` answers `503` with
`error: "gateway is draining"`, and the server's `onRequest` hook rejects new
model-executing POSTs with `503 gateway_draining` before body parsing; in-flight
turns, probes, models, token counting and admin routes stay available.
`POST /admin/drain` and `/admin/resume` are idempotent.

`UsageLedger` (`src/usage/ledger.ts`) is the bounded ledger behind
`GET /admin/usage`; it stores non-reversible caller fingerprints (from
`requestKeyFingerprint()` in `src/auth.ts`) or `anonymous`, never raw keys. A
bounded recent-entry ring supports `?windowMs=` recomputation, and
`OPENCODE_USAGE_LEDGER_PATH` optionally persists/restores atomic JSONL history;
`DELETE /admin/usage` resets memory and the persisted file. Zero reported cost is
tracked as reported while the Prometheus cost counter remains positive-only.
`IdempotencyStore` (`src/http/idempotency.ts`) implements the bounded
`Idempotency-Key` cache (10 min, 1,000 entries, 2 MiB per response, 64 MiB total)
for the four model POST routes, capturing both JSON and hijacked SSE raw
responses, replaying with the current `x-request-id` plus
`idempotency-replayed: true`, and releasing on disconnect/oversize. Only
representation headers are replayed (CORS, `vary` and `retry-after` stay
request-current); `OPENCODE_IDEMPOTENCY_PATH` optionally persists completed
entries atomically as bounded JSONL.

`OPENCODE_KEY_POLICIES` adds optional per-key policy tiers keyed by configured
key literals (hashed at startup) or `key:<16-hex>` fingerprints: RPM/burst
(policy limiter replaces the global API bucket), model allow-list, concurrent
model-POST cap and lifetime token/cost budgets checked against the usage ledger.
Admission runs after body parsing and before the route handler; idempotent
replays bypass it, and rejected admissions are not cached.

`ModelRegistry` also owns a bounded per-model health/circuit breaker: retryable
429/502/503/provider-limit failures open a cooldown (from `retryAfterMs` or a
30 s default), fallback candidate ordering prefers healthy models while never
removing the requested model entirely, and `GET /admin/models` exposes the
snapshot. `EventHub.snapshot()` powers read-only `GET /admin/events`.

`AppContext` includes `drain`, `usage` and `turns` alongside the existing
modules. Admin routes include `GET /admin/usage` (and `DELETE /admin/usage`),
`GET /admin/turns` (with `requestId` filter), `DELETE /admin/turns/{turnId}`,
`DELETE /admin/turns/by-request/{requestId}`, `DELETE /admin/turns`,
`GET /admin/models`, `GET /admin/events`, `POST /admin/drain` and
`POST /admin/resume`.
CORS exposes `retry-after` and includes the additional official SDK headers
`x-stainless-retry-count`, `x-stainless-timeout`, `x-stainless-helper-method`.
The `/metrics` public exemption and anonymous bucket apply only to `GET`/`HEAD`
and only to credential-less requests; a valid key uses the API bucket. Request
id and CORS headers are attached before the public-body guard, and throttled
malformed-target rejections log at `warn`.

## 5. Conventions

* ESM only. **Every relative import must end in `.js`** (NodeNext resolution).
* TypeScript `strict` + `noUncheckedIndexedAccess`. No `any`; use `unknown` and narrow.
* All code, comments, JSDoc, log messages, error messages, tests and docs are in **English**.
* Validation uses `zod` (`z.object({...}).safeParse(body)`), and on failure throw
  `ApiError.badRequest(message, { code: "invalid_request", param })`.
* Route classification — public paths, `/admin/*` versus `/metrics`, the
  rate-limit bucket and the Anthropic error envelope — goes through
  `classifyPath()` (`src/auth.ts`), which prefers the matched route pattern over
  `request.url`. The router matches on the percent-decoded path while the raw URL
  keeps the caller's bytes, so comparing `request.url` against a route literal
  let `/%61dmin/config` reach an admin route as a general request; never classify
  on the raw URL again.
* Never call `fetch` to the OpenCode server directly; use `ctx.client`.
* Never call the model provider directly; use `runCompletion`/`collectCompletion`.
* Streaming handlers must:
  * create the `SseWriter` only after validation succeeds,
  * pass the `createDisconnectSignal()` signal into `runCompletion` (`request.raw`
    `close` fires when the body has been read on Node >= 16, so it is not a
    disconnect signal),
  * `await writer.drain()` after the frames of a turn so a slow reader applies
    backpressure instead of growing an unbounded queue; `drain()` resolves on the
    socket `drain` event or after `SseWriterOptions.drainTimeoutMs` (default
    5000 ms, from `OPENCODE_SSE_DRAIN_TIMEOUT_MS`) when the socket is not backed
    up. When that deadline expires the
    reader is gone: the writer sets `stalled`, closes itself, aborts
    `closedSignal`, drops every later frame and destroys the socket, so the
    producer stops and the connection is released instead of parking frames the
    reader will never take. `writer.closedSignal` is aborted when the connection
    dies, so a dead reader stops the producer even without
    `createDisconnectSignal()`; destroying the socket also fires the
    client-disconnect signal every surface watches, so the upstream turn is
    interrupted rather than left running.
  * always `close()` the writer,
  * increment `ctx.metrics.activeStreams` and decrement it in `finally`.
* Tests live in `test/**/*.test.ts` and run with `vitest`. Unit tests must not
  require a live OpenCode server; use the fakes in `test/helpers/`.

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
  `functions`/`function_call`, `previous_response_id`, non-empty `include`,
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
* Client tools are bridged through the prompt (see `src/adapter/common/tools.ts`);
  the classic OpenAI `tool_calls` / Anthropic `tool_use` shapes are produced from
  the parsed envelope.
* `POST /v1/embeddings` always answers `501 not_implemented_error` because no
  embedding model is exposed by OpenCode.
* Model names accept both `provider/model` and the bare `model` id, plus an
  optional `#variant` suffix and `OPENCODE_MODEL_ALIASES` indirection.
* Every response carries `x-request-id`: a caller-supplied value that matches
  `[A-Za-z0-9._:-]{1,128}`, otherwise a generated id. It is the Fastify request
  id, so it also correlates the log lines of one request.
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
  (`src/http/disconnect.ts`); an in-flight turn is interrupted, the sticky slot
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
  until an upstream endpoint is resolved and a model catalogue has been loaded.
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
