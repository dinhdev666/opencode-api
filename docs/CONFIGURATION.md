# OpenCode API — configuration reference

Every setting is read from the process environment at startup. The gateway also
loads `.env` files with a Node `dotenv@17`-compatible parser: the project root
first, then the current working directory. Variables already present in the real
environment win, and the first file that defines a variable wins over later
files, so a root `.env` wins over a `.env` in the directory you started from.

An empty value is treated as "not set": `OPENCODE_AGENT=""` behaves exactly like
an unset `OPENCODE_AGENT`. List variables are comma separated, with surrounding
whitespace trimmed and empty entries dropped.

Paths starting with `~` are expanded to the home directory (from `HOME`, falling
back to `USERPROFILE`) and then resolved against the current working directory.

This table is derived from `src/config.rs`; apart from `HOME`/`USERPROFILE` for
`~` expansion, `src/config.rs` reads no other variable. (TLS trust, discovery
and the spawned CLI read the variables listed in "Environment variables read by
other libraries".)

## HTTP server

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `HOST` | string | `127.0.0.1` | Interface the gateway binds. | Anything other than a loopback address exposes the API (and the OpenCode agent) to the network. Set `0.0.0.0` only inside a container or behind a proxy. |
| `PORT` | integer 1–65535 | `20123` | TCP port to listen on. | — |
| `OPENCODE_MAX_BODY_BYTES` | integer 1024–1073741824 | `67108864` (64 MiB) | Maximum request body size. | Raising it widens the memory-exhaustion surface; base64 media inflates bodies by ~33%. A body over the limit answers `413`. |
| `OPENCODE_TRUST_PROXY` | `true`-like, `false`-like, a positive hop count, or a CSV list of trusted IPs/CIDRs | `false` | Trust `x-forwarded-*` headers for the client address. `true`/`yes`/`on`/`enabled` trusts every hop; `false`/`no`/`off`/`disabled`/`0` trusts nothing; a positive integer is a hop count (`1` trusts the immediate peer only, `2` the last two, …); `10.0.0.0/8,127.0.0.1` trusts only those peers. An unrecognised value — including a CIDR with a `/0` prefix, which would trust every peer — warns (without echoing it) and falls back to `false`. | Enable only when a proxy you control terminates the connection and overwrites the forwarded headers; otherwise clients can spoof their address in logs, metrics **and the per-address rate-limit bucket**, which makes the anonymous limiter ineffective. Prefer the CIDR list: `true` trusts every hop, and a hop count trusts the immediate peer — the caller itself when it connects directly — so either form lets a client prepend its own `x-forwarded-for` entry. Startup reports both forms with an error-level warning (never fatal) on a network-reachable bind. |
| `OPENCODE_DRAIN_MS` | integer 0–600000 | `10000` (10 s) | Graceful HTTP drain bound used during shutdown. The server's graceful close waits for in-flight requests, so when the deadline expires the remaining connections are force-closed and the stop hooks run anyway; `0` closes them immediately. | A long drain lets an in-flight SSE turn finish but delays process exit and the upstream stop; a supervisor that restarts the gateway should keep it short. |
| `OPENCODE_SSE_HEARTBEAT_MS` | integer `0` or 1000–600000 | `15000` (15 s) | Interval of the SSE `: keep-alive` comment frames every streaming surface (`/v1/chat/completions`, `/v1/responses`, `/v1/completions`, `/v1/messages`) emits. `0` disables the heartbeat; any other value is clamped into 1000–600000 ms, so a sub-second typo cannot write comment frames in a tight loop. Lower it when a reverse proxy in front of the gateway closes a connection that stays idle for less than 15 s. A heartbeat is never written into a socket whose `drain()` is still pending. | The heartbeat is what keeps a healthy idle stream open through an idle-timeout proxy; an interval far below a second is pure overhead on every connection. |
| `OPENCODE_SSE_DRAIN_TIMEOUT_MS` | integer 0–600000 | `5000` (5 s) | Longest one backpressure `drain()` waits for a backed-up SSE socket before the writer marks itself `stalled`, closes the stream and destroys the socket, which aborts `closedSignal` so the upstream turn is interrupted instead of queueing frames a reader will never take. `0` resolves `drain()` immediately and never stalls the writer. | Bounds how long a caller that stopped reading can park a streaming connection (and its upstream turn); a large value lets a stalled reader hold one for that long. |
| `OPENCODE_BODY_TIMEOUT_MS` | integer ≥ 1000 | `300000` (5 min) | Wall-clock budget for receiving one request body. A caller that opens a connection and never finishes sending is disconnected when it expires. Only body receipt is bounded; a `stream: true` response is never cut short by it. | Bounds how long a caller can hold a connection and its body buffers (`OPENCODE_MAX_BODY_BYTES` each) without completing a request. Lower it if your clients never upload large media. |
| `OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES` | integer 1024–268435456 | `16777216` (16 MiB) | Hard cap on one JSON response body read from the OpenCode upstream, covering catalogue, session and prompt calls. Past the cap the read is cancelled and the call fails with `503 upstream_invalid_json` instead of buffering without bound. | Raising it widens memory exposure to a misbehaving upstream or proxy; lower it only if your catalogue and upstream responses are small. |
| `OPENCODE_CORS_ORIGINS` | CSV list | *(empty)* | Allowed browser origins; `*` allows all. An allowed origin receives `access-control-allow-headers` covering this gateway's headers plus the ones the official OpenAI and Anthropic SDKs send (`openai-organization`, `openai-project`, `x-stainless-*` including retry-count/timeout/helper-method, `anthropic-dangerous-direct-browser-access`), and `access-control-expose-headers: x-request-id, retry-after`. | `*` lets any web page call the gateway with a user's key. Prefer an explicit list. |
| `OPENCODE_RATE_LIMIT_RPM` | integer 0–1000000 | `0` | Sustained requests per minute allowed per authenticated API key; `0` disables this limiter. `/admin/*` uses its own separate bucket, and `/metrics` is charged to the per-key bucket like any other route when the caller presents a key or the endpoint is private. An **anonymous** `/metrics` (`OPENCODE_METRICS_PUBLIC=true` with no `OPENCODE_METRICS_TOKEN`) is charged to its own always-on bucket per client address instead — 60 rpm / burst 10 by default, and regardless of this variable, so a public scrape endpoint is never free CPU and lowering this limit never throttles metric collection. Failed authentication is throttled by a bucket that is always active (at least 60 failed attempts per minute per client address) plus a much higher global ceiling over all addresses, independently of this variable. An unparsable value falls back to **60**, not to `0`, so a typo cannot disable the limiter. | Bounds how many paid upstream turns one key can trigger. A rejected request answers `429 rate_limit_error` (`code: rate_limit_exceeded`) with a `retry-after` header. |
| `OPENCODE_RATE_LIMIT_BURST` | integer 0–1000000 | `0` | Token-bucket capacity per API key; `0` derives `max(1, ceil(rpm / 6))`. Ignored when `OPENCODE_RATE_LIMIT_RPM=0`. | A large burst allows that many concurrent turns per key before throttling starts. |
| `OPENCODE_METRICS_RATE_LIMIT_RPM` | integer 0–1000000 | `0` | Sustained scrapes per minute allowed for an **anonymous** `GET /metrics`. `0`, and any value below 60, keeps the documented always-on floor of 60 rpm with burst 10 per client address; a higher value raises the budget and derives its burst as `max(1, ceil(rpm / 6))`. Independent of `OPENCODE_RATE_LIMIT_RPM`, so a Prometheus scrape is never throttled by a request limit set to protect upstream quota. | Set this above 60 when a scraper polls more often than the default; the floor means the endpoint can never be made unlimited through this variable. |
| `OPENCODE_KEY_POLICIES` | JSON object | *(unset)* | Optional per-key policy tiers. Targets are configured API-key literals (hashed at startup and never retained) or `key:<16 hex>` caller fingerprints; fields are `rpm` (0–1000000; 0/absent inherits the global API bucket), `burst`, `models` (max 1000 model ids/aliases; empty denies all), `maxConcurrent` (1–100000; model-executing POSTs per caller), `tokenBudget`, `costBudget` (non-negative) and optional `budgetWindowMs` (1–2592000000; rolling window instead of lifetime totals). Budgets use `/admin/usage` totals until `DELETE /admin/usage` (all callers) or `DELETE /admin/usage/{key}` (one caller; process-local reset baseline). Rolling/windowed accounting uses the bounded 1024-entry retained ring. Model denials are `400 key_model_denied`; concurrency/budget rejections are `429` with `retryAfterMs`. Invalid JSON, unknown fields, duplicate targets or unknown literal targets fail startup without echoing credentials. | Gives each tenant a bounded share of models, concurrency and spend; token/cost budgets are admission-time, so an already-admitted turn can overshoot. |

## Authentication

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_API_KEYS` | CSV list | `sk-dummy-123` | Keys accepted from callers. When unset, the built-in development key `sk-dummy-123` is used. When the published key is among the accepted keys — either because nothing was configured or because it is listed explicitly, as `.env.example` ships it — a warning is logged at startup, `GET /admin/config` reports `auth.usingDefaultApiKey: true`, and a network-reachable `HOST` additionally logs the exposure at `error` level (never fatal: the gateway starts and serves, which is what makes an unconfigured container usable). When set but empty (`OPENCODE_API_KEYS=","`) the gateway refuses to start instead of silently accepting the public default. | The default key is public knowledge (it ships in `.env.example` and the README), so on a reachable `HOST` anyone who finds the port can use every model and drive the agent inside `OPENCODE_WORKDIR`. Set your own secret before exposing the port; rotate by listing old and new keys together. |
| `OPENCODE_API_KEY` | string | *(unset)* | Single-key alias appended to `OPENCODE_API_KEYS`. | Same as above; convenient for local use only. |
| `OPENCODE_ALLOW_NO_AUTH` | boolean | `false` | Accept every caller, ignoring keys. | Full unauthenticated access to every model and to the OpenCode agent. Use only on a trusted loopback host. |
| `OPENCODE_ADMIN_API_KEYS` | CSV list | *(unset)* | Optional operator credential tier. When non-empty, `/admin/*` accepts only these keys; a general `OPENCODE_API_KEYS` value is rejected there with `401`. (There is no handler at the bare `/admin` path, so it answers `404` like any other unmatched route.) Unset keeps the default behaviour (any accepted API key may call the admin routes). When set but empty (`OPENCODE_ADMIN_API_KEYS=","`) the gateway refuses to start, exactly like `OPENCODE_API_KEYS`. | The admin routes can restart the shared upstream (failing every in-flight turn) and drop the sticky-session cache. Give them a separate secret so a tenant key cannot. |
| `OPENCODE_ADMIN_READONLY_API_KEYS` | CSV list | *(unset)* | Optional read-only admin tier. Keys in this list may call `GET`/`HEAD` on `/admin/*`; mutating admin routes answer `403 permission_error`. Full admin keys retain their existing powers. When set but empty (`OPENCODE_ADMIN_READONLY_API_KEYS=","`) startup refuses to start. | Lets dashboards and monitoring read admin status without granting restart, drain, cancellation or reset capabilities. |
| `OPENCODE_METRICS_PUBLIC` | boolean | `false` | Exempt `GET /metrics` from authentication. | Metrics expose model names, route traffic and token volumes, so this is only safe when `HOST` is a loopback address; otherwise set `OPENCODE_METRICS_TOKEN` instead of exposing the endpoint anonymously. Enabling it on a non-loopback host with no token logs the exposure at `error` and prints a note to stderr at startup; the gateway still starts. |
| `OPENCODE_METRICS_TOKEN` | string | *(unset)* | Dedicated scrape credential for `GET /metrics`, compared in constant time before the `OPENCODE_METRICS_PUBLIC` bypass. When set, `/metrics` requires a credential even if `OPENCODE_METRICS_PUBLIC=true`: the token (checked first) or a valid general API key. | Lets a Prometheus scraper read metrics without handing it a general-purpose key. Prefer it over making the endpoint public. |

Keys are presented as `Authorization: Bearer <key>`, `x-api-key: <key>`,
`Authorization: Basic <base64(key:)>` (key as the username, empty password). A
bare value with no scheme (`Authorization: <key>`) is **not** accepted, and
neither is a Basic value that carries a password or omits the colon. Query-string
keys (`?api_key=`) are deliberately **not** supported because request URLs end up
in access logs.
Failed authentication is throttled per client address (at least 60 attempts per
minute) and by a much higher global ceiling over all addresses, and logged at
`warn` without the presented value. Because the per-address bucket is keyed on
`request.ip`, a deployment behind a reverse proxy with the default
`OPENCODE_TRUST_PROXY=false` resolves every caller to the proxy address: set
`OPENCODE_TRUST_PROXY` to a hop count or a CIDR list (see "HTTP server") so the
bucket is per caller rather than shared, and so the global ceiling is not what
answers `429` for legitimate clients.
`GET /`, `GET /health`, `GET /ready` and `GET /healthz` are always public.

`opencode-api setup` writes `.env` (keeping `sk-dummy-123`); `opencode-api setup
--random` writes a freshly generated 32-byte secret instead, and `--random
--force` replaces an existing custom key. The file is created with mode `0600` on
POSIX (Windows ignores the mode). Build the binary first with `cargo build
--release`, or run the same subcommand through `cargo run -- setup --random`.

## Upstream OpenCode server

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_SERVER_URL` | URL | *(unset)* | Explicit OpenCode server. Must be a credential-free `http://` or `https://` URL with a root path and no query/fragment; other schemes, userinfo, non-root paths, queries or fragments are refused at startup without echoing the value. When set, the gateway never spawns one and fails if the URL is unreachable. | Point only at a server you control; the gateway sends prompts and attachments to it. Use `OPENCODE_SERVER_PASSWORD` for authentication, never the URL. |
| `OPENCODE_SERVER_PASSWORD` | string | *(unset)* | Password of the explicit server (`Authorization: Basic opencode:<password>`). | Secret; required for any non-loopback server. |
| `OPENCODE_AUTOSTART` | boolean | `true` | Spawn a private `opencode serve` when no explicit server is configured. This is the container image's default and reaches readiness a few seconds after a cold start, with no bind mount, no outbound network access and no provider credential. | The child process inherits the gateway's environment, including its own provider credentials. |
| `OPENCODE_BIN` | path | *(unset)*; `/usr/local/bin/opencode` in the published image | Full path to the OpenCode CLI executable. The container image bundles the CLI 2.x and points this variable at it; setting it overrides that binary. | Prefer an absolute path to a binary you installed; the gateway executes it. |
| `OPENCODE_INTERNAL_HOST` | string | `127.0.0.1` | Hostname for the private server. | Binding it to a public interface would expose an authenticated-only upstream to the network. |
| `OPENCODE_INTERNAL_PORT` | integer 1–65535 | `20124` | First port tried for the private server; the gateway retries the next nine ports if it is busy. | — |
| `OPENCODE_SERVER_ARGS` | CSV list | *(empty)* | Extra arguments appended to `opencode serve --hostname ... --port ...`. | Passing `--standalone` breaks startup (rejected by opencode 2.x). |
| `OPENCODE_START_TIMEOUT_MS` | integer ≥ 1000 | `30000` | Time allowed for the private server to report readiness. | — |
| `OPENCODE_REQUEST_TIMEOUT_MS` | integer ≥ 1000 | `600000` | Wall-clock budget for one upstream turn; on expiry the session is interrupted. | — |
| `OPENCODE_FIRST_TOKEN_TIMEOUT_MS` | integer ≥ 1000 | `180000` | Budget for the first text/reasoning delta of a turn. It is re-armed by every upstream liveness frame — text and reasoning deltas, a step start and native tool activity — so a turn that is actively running tools is not killed for "producing no output". | — |
| `OPENCODE_EVENT_GRACE_MS` | integer ≥ 0 | `5000` | How long a turn keeps consuming after the upstream event stream reconnected, before it fails with `503 event_stream_lost`. A terminal frame that arrives inside the window still completes the turn normally, and the window is clamped by the remaining request budget. | A larger value rides out a flaky upstream stream without failing a turn; a smaller one bounds how long an incomplete answer is waited for. |
| `OPENCODE_QUEUE_MAX_EVENTS` | integer ≥ 1 | `10000` | Frames one completion may hold for a consumer that stopped reading. Past the bound the turn fails through the same `event_stream_lost` path, because a frame that was never queued leaves a gap. | Bounds the heap a slow or hostile reader can make one turn retain. |
| `OPENCODE_MAX_THINKING_BUDGET_TOKENS` | integer 0–1000000000 | `0` (no cap) | Largest `thinking.budget_tokens` `/v1/messages` accepts. The budget is consumed only as a thinking-effort bucket, so a larger value would be silently treated as `max`; above the cap the request answers `400 invalid_request` naming `thinking.budget_tokens`. | Bounds how much thinking work one key can ask for and keeps an absurd budget out of the sticky-session key. |
| `OPENCODE_UPSTREAM_LOG_MAX_BYTES` | integer ≥ 0 | `33554432` (32 MiB) | Cap on `<OPENCODE_DATA_DIR>/logs/opencode-<port>.log`. The file is truncated and reopened once the cap would be crossed, so the most recent output is kept instead of growing the file without bound; `0` disables the cap. | The file holds the supervised server's stdout/stderr with the upstream password and any `Authorization` header redacted; a bound keeps a chatty server from filling the disk. |
| `OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS` | integer 0–3600000 | `5000` | Minimum spacing between two `POST /admin/upstream/restart` calls; a call inside the window answers `429 rate_limit_exceeded` with a `retry-after` header. `0` disables the cooldown. | A restart kills the shared upstream and fails every in-flight turn, and the default rate limiter is off, so any authenticated key could otherwise cycle it as fast as the network allows. |

## Agent and workspace

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_WORKDIR` | path | `<OPENCODE_DATA_DIR>/workspace` | Directory handed to OpenCode as the session location. | The agent runs with its tools inside this directory. Point it at a scratch directory, never at a source tree or your home directory. |
| `OPENCODE_AGENT` | string | `build` | OpenCode agent used for API-driven turns. | `build` can edit files and run commands in `OPENCODE_WORKDIR`. Choose a read-only agent for untrusted callers. |
| `OPENCODE_AGENT_MAX_STEPS` | integer > 0 | *(unset)* | Maximum agent steps per turn. | A cap limits how much work (and cost) one request can trigger. |
| `OPENCODE_AGENT_PERMISSIONS` | JSON array | *(unset)* | Permission rules `[{action, resource, effect}]` applied to every API session. A rule without `effect` defaults to `ask`. `effect` must be `allow`, `ask` or `deny` (case-insensitive; the stored value is lower-cased); anything else refuses to start and names the rule index (`OPENCODE_AGENT_PERMISSIONS[1].effect`). | A rule of `{"action":"*","resource":"*","effect":"allow"}` grants the agent unrestricted tool access. Deny rules are the safer default. Must be a JSON array of objects or the gateway refuses to start. |

## Gateway state, sticky sessions and models

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_DATA_DIR` | path | `./.opencode-api` | Gateway state directory: upstream logs, optional session file. | Contains upstream log output and is treated as sensitive; the supervised server's password is redacted before it is written to `<OPENCODE_DATA_DIR>/logs/opencode-<port>.log` and before it can appear in an error message or in `GET /admin/status`. Keep the directory private anyway. |
| `OPENCODE_USAGE_LEDGER_PATH` | path | *(unset)* | Optional JSONL file for bounded recent usage history (fingerprints, model/surface, token classes, cost and timestamps only; no prompts or raw keys). Written atomically with mode 0600 and restored on startup; unset keeps the ledger memory-only. Single-writer per path. | Usage history can reveal model traffic and caller fingerprints; protect the file. |
| `OPENCODE_IDEMPOTENCY_PATH` | path | *(unset)* | Optional JSONL file for completed idempotent JSON/SSE responses (fingerprint-scoped, bounded TTL/entries/bytes, atomic mode 0600, restored on startup). Pending, abandoned and oversized entries are never persisted; unset keeps replay state memory-only. Single-writer per path; concurrent replicas sharing a path are last-writer-wins. | Contains cached response bodies, which may include model output; protect the file like application data. |
| `OPENCODE_SESSION_CACHE` | boolean | `true` | Reuse the OpenCode session that already holds the conversation prefix. | Reuse is strictly prefix-checked; a mismatch replays the conversation on a fresh session. Disable for fully stateless routing: nothing is recorded, `OPENCODE_SESSION_PERSIST` writes no file, and the session created for a turn is deleted as soon as the turn ends. |
| `OPENCODE_SESSION_TTL_MS` | integer ≥ 1000 | `1800000` (30 min) | Idle lifetime of a cached session. | Longer lifetimes keep session state in memory longer. |
| `OPENCODE_SESSION_MAX` | integer ≥ 1 | `500` | Maximum cached sessions (least recently used are evicted). | — |
| `OPENCODE_SESSION_PERSIST` | boolean | `false` | Persist the session cache to `<OPENCODE_DATA_DIR>/sessions.json`. | The file records session ids, message prefixes and the `OPENCODE_INSTANCE_ID` of the writer. A `ses_*` id is only valid inside the upstream server that created it, so a file written by another instance is ignored on load; because the default instance id contains the gateway pid, a restart starts with an empty cache. Pin `OPENCODE_INSTANCE_ID` to keep the cache across restarts — only correct for a long-lived upstream (`OPENCODE_SERVER_URL`). Keep the data directory private. |
| `OPENCODE_RESPONSES_STATE` | boolean | `false` | Enable bounded in-memory Responses chaining through `previous_response_id` or a string/object `conversation` id. State follows `OPENCODE_SESSION_TTL_MS`, is capped at 1024 entries / 16 MiB encoded bytes, and is isolated by caller fingerprint. | Off by default; process-local state is lost on restart and is not shared between replicas. |
| `OPENCODE_MODEL_CACHE_TTL_MS` | integer ≥ 1000 | `300000` (5 min) | Model catalog cache lifetime. | — |
| `OPENCODE_MODEL_ALIASES` | JSON object | *(unset)* | Alias map applied before resolution, e.g. `{"gpt-4o":"opencode/big-pickle"}`. | Aliases can silently redirect a familiar name to another provider model. Must be a JSON object of string values or the gateway refuses to start. |
| `OPENCODE_MODEL_FALLBACKS` | JSON object of string arrays | *(unset)* | Opt-in ordered fallback models per requested model reference, e.g. `{"opencode/deepseek-v4.1-flash-free":["opencode/big-pickle"]}`; each list holds at most 8 entries. Fallback is attempted only for retryable 429/502/503 provider failures before any output or prompt acceptance, and never for invalid requests, caller cancellation, or after partial output. The answer reports the model that actually answered plus `x_opencode.fallback_from` / `fallback_attempts`. | A fallback may be a different model than the caller named; leave unset if model selection must be exact. Invalid JSON, non-string entries or more than 8 entries per key fail startup. |
| `OPENCODE_ALLOWED_MODELS` | CSV list of model ids and/or aliases | *(empty)* | Model ids and/or aliases this deployment is allowed to serve; empty/unset allows every model. An entry matches the canonical `provider/model` id, the bare model id, or an alias name from `OPENCODE_MODEL_ALIASES` — and naming an alias also permits the model it resolves to, so the listing and `resolve()` agree. Any other model is refused by `ModelRegistry.resolve()` before a session is created, with the same `400 model_disabled` (`param: "model"`) a model disabled in the OpenCode installation uses; `GET /v1/models` and `GET /v1/models/{id}` list only the allowed set, so a model the listing offers always resolves. A variant suffix (`#high`) is not part of an entry: every variant of an allowed model is allowed. | Not a per-key control: every accepted key sees the same list, so a key handed to an untrusted caller still reaches every allowed model. Shrinking the list and restarting is the only way to revoke one; it narrows no other security control. |

Persisted state is fail-closed. If an existing `sessions.json` is corrupt JSON,
has an unexpected shape, an unsupported version or cannot be read, or if an
existing usage-ledger/idempotency JSONL contains unreadable, invalid or unknown
records (a first line deliberately cut by the bounded tail read is exempt), the
gateway logs a warning, keeps that store working in memory and disables its
persistence writes/resets for the rest of the process lifetime so the original
bytes stay intact for rollback or repair. This intentionally supersedes Node's
silent overwrite of corrupt/unknown files (spec §7.6); a valid v1
`sessions.json` written by another instance still follows the existing
replacement behaviour described above.

## Media and vision input

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_ALLOW_LOCAL_FILES` | boolean | `false` | Allow attachments addressed by local file path. The file is read through one `O_NOFOLLOW` handle after the roots check, and an unreadable file answers 400 `invalid_attachment`. On Windows, where `O_NOFOLLOW` is `0`, a final component that `lstat` reports as a symlink or junction is refused, and the opened handle's `dev`/`ino` are compared with the pre-open `lstat` before any byte is read. | Reading local files on behalf of a remote caller is a file-disclosure primitive. Keep it off unless callers are trusted, and make sure the allowed roots contain no untrusted writers (hard links inside a root and a swapped parent directory are not closed by `realpath`). |
| `OPENCODE_ALLOWED_FILE_ROOTS` | CSV list of paths | `OPENCODE_WORKDIR` | Roots a local path must resolve inside (after `realpath`). The read itself uses one `O_NOFOLLOW` handle and, on Linux, the opened descriptor's own path (`/proc/self/fd`) is re-checked against the roots, so a directory swapped for a symlink between the two calls cannot redirect the read outside them. A hard link created inside a root still reaches the outside inode, and platforms without `/proc/self/fd` keep the name-based window. | Widen this only to directories that are safe to read and that contain **no untrusted writers**: anyone who can create files or links inside a root can ask the gateway to read what they point at. |
| `OPENCODE_ALLOW_REMOTE_MEDIA_URLS` | boolean | `true` | Fetch `http(s)://` media server-side and inline it as a data URI. | The gateway performs the request, so it can reach hosts the caller cannot. |
| `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS` | boolean | `false` | Allow remote media on private, loopback and link-local addresses. **Leave `false` on any deployment reachable from the network.** Setting it to `true` is an SSRF primitive against the host network and cloud metadata endpoints; when it is enabled while `HOST` is not a loopback address the gateway logs a startup error naming the exposure (it still starts). | The default closes SSRF against `127.0.0.1`-hosted services and cloud metadata endpoints. Enable it only when every URL source is trusted and the gateway is not reachable from an untrusted network. |
| `OPENCODE_MAX_ATTACHMENT_BYTES` | integer 1–536870912 | `20971520` (20 MiB) | Maximum decoded size of one attachment and of all attachments combined in a request, enforced while media is resolved and again before it is forwarded. A download is charged to the combined budget as soon as it settles, so a source that does not fit is dropped instead of being retained; because of that, which sources are accepted can depend on which download finishes first once the budget is exceeded. Transiently, the resolver's pool (4 workers by default) may hold up to one per-attachment cap each in flight. | Bounds memory and egress per request. |
| `OPENCODE_MAX_ATTACHMENTS` | integer 1–1000 | `16` | Maximum attachments resolved and forwarded per request. Media beyond the cap is never fetched, and the prompt records what was dropped. | — |
| `OPENCODE_MEDIA_FETCH_TIMEOUT_MS` | integer ≥ 100 | `15000` | Timeout for one remote media download. | — |

Media accept only `data:` URIs, `http(s)://` URLs and (opt-in) local paths;
uploads are always inlined for OpenCode as a `data:` URI. A remote download that
answers a non-`identity` `content-encoding` is rejected with
`400 attachment_download_failed`: the byte caps bound the bytes as received, so a
compressed body is never inlined and never labelled as media. See the README
section "Vision and media input".

## Reasoning, tools and observability

| Variable | Type | Default | Description | Security implication |
| --- | --- | --- | --- | --- |
| `OPENCODE_REASONING_DEFAULT` | `off` \| `on-request` \| `always` | `on-request` | Server-wide policy for thinking effort. Unrecognised values fall back to `on-request` and log a warning naming the variable. | `always` selects a thinking variant even when the caller did not ask, raising cost and latency. |
| `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS` | boolean | `true` | When a request declares client tools, add `deny` permission rules for OpenCode's built-in actions (`bash`, `webfetch`, `websearch`, `edit`, `write`, `patch`, `task`, `skill`) so the model emits a bridged tool call instead of running its own tools. | **Keep `true`.** Setting it to `false` lets a request that declares any tool also drive the agent's shell, web and file tools. The deny rules are merged on top of `OPENCODE_AGENT_PERMISSIONS` for that session only. |
| `OPENCODE_EXPOSE_NATIVE_TOOLS` | boolean | `false` | Stream native OpenCode tool activity as SSE events (see `OPENCODE_NATIVE_TOOL_EVENT`). | Native tool payloads can reveal file paths and command input/output from the agent's workspace. |
| `OPENCODE_NATIVE_TOOL_EVENT` | string | `opencode.tool_call` | SSE event name used for native tool activity. | — |
| `OPENCODE_REASONING_FIELD` | `reasoning_content` \| `both` | `reasoning_content` | `POST /v1/chat/completions` only: when `both`, the adapter emits an extra `reasoning` alias next to `reasoning_content` on messages and deltas. Read into `Config.reasoningField`. | — |
| `OPENCODE_LOG_LEVEL` | string | `info` | Structured-log level: `silent`, `fatal`, `error`, `warn`, `info`, `debug`, `trace` (`silent` disables all output; the release smoke test uses it). Unrecognised values fall back to `info` and log a warning naming the variable. | `debug`/`trace` add upstream request metadata, connection diagnostics and fragments of malformed upstream frames; no prompt text or credential is ever logged. |
| `OPENCODE_LOG_PRETTY` | boolean | `true` when stdout is a TTY | Render human-readable log lines instead of JSON. This is an equivalent pretty rendering (not a byte-for-byte `pino-pretty` clone); when pretty output is unavailable it falls back to JSON rather than failing. |
| `OPENCODE_METRICS_ENABLED` | boolean | `true` | Enable Prometheus collection; when false, `GET /metrics` answers `404`. | — |
| `OPENCODE_INSTANCE_ID` | string | `opencode-api-<pid>` | Identifier for this gateway instance. Also the fingerprint of the persisted session cache (`OPENCODE_SESSION_PERSIST`). | Changing it invalidates the persisted session cache. |

Boolean values accept `1/true/yes/on/enabled` and `0/false/no/off/disabled`
(case-insensitive). Any other value is unrecognised: the default is kept and a
warning naming the variable is logged.

Integer values must be a whole number: the entire value is parsed, so
`OPENCODE_REQUEST_TIMEOUT_MS=10m` is **not** read as 10 seconds — it is treated as
unrecognised, the default is kept and a warning naming the variable is logged.
Out-of-range integers are clamped to the documented bounds.

`OPENCODE_REASONING_DEFAULT` and `OPENCODE_LOG_LEVEL` are unrecognised in the same
way: the default (`on-request`, `info`) is kept and a warning naming the variable
is logged. The warning never echoes the value, because an operator can paste a
secret into the wrong variable.

`OPENCODE_REASONING_FIELD` follows the same rule: an unrecognised value falls back
to `reasoning_content` and logs the same warning naming the variable.

## Environment variables read by other libraries

The gateway's `.env` loader reads `.env` from the project root and then the
working directory. The upstream launcher inherits the gateway's full environment
(so the OpenCode CLI sees its own provider credentials), and the CLI discovery
code reads `PATH`, `APPDATA`, `LOCALAPPDATA`, `PNPM_HOME`, `NVM_BIN`,
`VOLTA_HOME`, `XDG_STATE_HOME` and `XDG_CONFIG_HOME` when searching for the
executable and a background server descriptor.

### TLS trust (`NODE_EXTRA_CA_CERTS`)

`NODE_EXTRA_CA_CERTS` names a PEM bundle of additional trust roots for the Rust
TLS client. The bundle is merged **in addition to** the native system roots and
is used for upstream HTTPS (`OPENCODE_SERVER_URL`), health probes and remote media
downloads. It is read from the process environment (set it in the container or
service environment); an unreadable or unusable bundle is reported and native
roots remain in use, matching Node's warning-and-continue behaviour. This is the
only Node-named runtime variable the gateway honours: `NODE_OPTIONS` and
`NODE_TLS_REJECT_UNAUTHORIZED` are **not** emulated, and disabling TLS
verification is deliberately not supported.

## Startup validation

The gateway exits with code 1 (before it listens) when:

1. `OPENCODE_AGENT_PERMISSIONS` is set but is not a JSON array of objects with
   valid permission fields;
2. `OPENCODE_MODEL_ALIASES` is set but is not a JSON object of string values;
3. `OPENCODE_MODEL_FALLBACKS` is set but is not a JSON object mapping model
   names to arrays of at most eight non-empty fallback model names;
4. `OPENCODE_KEY_POLICIES` is invalid JSON, contains an unknown field or bad
   budget/window value, has duplicate targets, or names an unknown literal key;
5. `OPENCODE_API_KEYS` / `OPENCODE_API_KEY` is set but yields no usable key
   (`OPENCODE_API_KEYS=","`), because silently falling back to the published
   default key would leave the operator believing a secret is configured;
6. `OPENCODE_ADMIN_API_KEYS` is set but yields no usable key
   (`OPENCODE_ADMIN_API_KEYS=","`), for the same reason as item 5: an operator
   who configured the tier must not silently fall back to accepting general keys
   on `/admin/*`;
7. `OPENCODE_ADMIN_READONLY_API_KEYS` is set but yields no usable key;
8. `OPENCODE_SERVER_URL` is not a credential-free `http://` or `https://` URL
   with a root path and no query/fragment. Embedded credentials
   (`http://user:pass@host:port`) cannot work — the HTTP client refuses a URL
   carrying userinfo — and the password would otherwise reach `/admin/config`,
   `/admin/status` and every caller-visible failure message. Unsupported
   schemes, non-root paths, queries and fragments are likewise refused at
   startup. Set `OPENCODE_SERVER_PASSWORD` for authentication instead.

A missing key on a loopback host is **not** fatal: with neither
`OPENCODE_API_KEYS` nor `OPENCODE_API_KEY` set, the gateway starts with the
built-in development key `sk-dummy-123` and logs a warning. The same warning is
logged when the published key is configured explicitly — including the
`.env.example` default that `opencode-api setup` copies — because in that case the port is
just as unprotected.

The published key on a **network-reachable** host (any `HOST` that is not
loopback, which includes the container image's `0.0.0.0`) is reported at `error`
level and on stderr naming the credential tier that accepts it, but it is
deliberately **never fatal**: a container started with no environment comes up
on the default key instead of crash-looping. Treat it as an alert to act on, not
as a startup gate.

Every variable is otherwise clamped to its documented bounds, and an unrecognised
boolean, integer, reasoning default or log level falls back to the default with a
warning naming the variable.

## Recommended hardening for a reachable deployment

```dotenv
HOST=127.0.0.1
OPENCODE_ALLOW_NO_AUTH=false
OPENCODE_ALLOW_PRIVATE_MEDIA_URLS=false
OPENCODE_ALLOW_LOCAL_FILES=false
OPENCODE_AGENT_PERMISSIONS=[{"action":"*","resource":"*","effect":"ask"}]
OPENCODE_EXPOSE_NATIVE_TOOLS=false
OPENCODE_METRICS_PUBLIC=false
OPENCODE_METRICS_TOKEN=<random secret for the scraper>
OPENCODE_RATE_LIMIT_RPM=60
OPENCODE_RATE_LIMIT_BURST=10
OPENCODE_CORS_ORIGINS=https://your-app.example
```
