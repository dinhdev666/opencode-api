# OpenCode API

A REST API gateway that exposes the AI models reachable by the **OpenCode CLI
2.x** runtime through OpenAI-compatible (`/v1/chat/completions`,
`/v1/responses`, `/v1/models`) and Anthropic-compatible (`/v1/messages`,
`/v1/messages/count_tokens`) endpoints. It supports streaming, vision and media
input (base64 data URIs, remote URLs fetched and inlined server-side, opt-in
local files), thinking-effort / reasoning control, and prompt-bridged function
calling for clients that send OpenAI or Anthropic tool declarations. Point an
existing OpenAI or Anthropic SDK at it by changing only the base URL.

## Requirements

* **Rust 1.85 or newer** and Cargo (the manifest declares
  `rust-version = "1.85"`; CI checks that exact toolchain on Ubuntu and current
  stable on Linux and Windows). No Node.js runtime is required to build, test or
  run the gateway.
* An installed **`opencode` CLI 2.x** on `PATH`, or an explicit path through
  `OPENCODE_BIN` (verified against **2.3.2** and **2.4.3**)
* Network access for the OpenCode runtime to reach its model providers

## Quick start

```bash
# 1. Build the release binary (binary: target/release/opencode-api)
cargo build --release

# 2. Start the gateway (works with no configuration: the default key is sk-dummy-123)
./target/release/opencode-api

# During development, run an unoptimised build instead:
cargo run
```

Authentication is on by default with the built-in key **`sk-dummy-123`**, so the
first request works immediately:

```bash
curl http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer sk-dummy-123" \
  -H "Content-Type: application/json" \
  -d '{"model":"opencode/deepseek-v4.1-flash-free","messages":[{"role":"user","content":"Say OK"}]}'
```

That key ships with the project and is therefore public: anyone who can reach the
port can use it. Before exposing the gateway beyond localhost, set your own:

```bash
./target/release/opencode-api setup                 # writes .env (keeps sk-dummy-123)
./target/release/opencode-api setup --random        # writes .env with a strong random key instead
```

Both print the resulting key; edit `.env` directly to set a specific value. Run
`opencode-api setup --random --force` to rotate an existing custom key. Unknown
flags are rejected (exit 2), and `--force` alone refuses to overwrite a custom
key with the published default. `cargo run -- setup --random` works the same way
from a source checkout.

With no `.env` at all the gateway still starts and logs a warning that the default
key is in use. The same warning is logged when `.env` lists the published key
explicitly, which is what `.env.example` and `opencode-api setup` do — `GET /admin/config`
reports `auth.usingDefaultApiKey: true` in both cases.
`OPENCODE_ALLOW_NO_AUTH=true` disables authentication entirely on a
trusted loopback host.

Health check:

```bash
curl http://127.0.0.1:20123/health
```

```json
{
  "status": "ok",
  "service": "opencode-api",
  "version": "1.0.0",
  "uptimeSeconds": 3,
  "upstream": { "ready": true, "source": "spawned" }
}
```

First chat request:

```bash
curl http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/deepseek-v4.1-flash-free",
    "messages": [{"role": "user", "content": "Say hello in one short sentence."}]
  }'
```

`GET /v1/models` lists the exact model ids your installation exposes — use one
of those. The gateway never talks to a model provider directly; it routes every
turn through the OpenCode runtime, so the model must exist there.

### OpenAI client

```ts
import OpenAI from "openai";

const client = new OpenAI({
  baseURL: "http://127.0.0.1:20123/v1",
  apiKey: process.env.OPENCODE_API_KEY,
});

const stream = await client.chat.completions.create({
  model: "opencode/deepseek-v4.1-flash-free",
  stream: true,
  messages: [{ role: "user", content: "Say hello in one short sentence." }],
});

for await (const chunk of stream) {
  process.stdout.write(chunk.choices[0]?.delta?.content ?? "");
}
```

### Anthropic client

```ts
import Anthropic from "@anthropic-ai/sdk";

const client = new Anthropic({
  baseURL: "http://127.0.0.1:20123", // the SDK appends /v1/messages
  apiKey: process.env.OPENCODE_API_KEY,
});

const message = await client.messages.create({
  model: "opencode/deepseek-v4.1-flash-free",
  max_tokens: 256,
  messages: [{ role: "user", content: "Say hello in one short sentence." }],
});

console.log(message.content);
```

Both SDKs send the key as a header the gateway understands (`Authorization:
Bearer` and `x-api-key` respectively).

## How the upstream connection works

The gateway speaks the local HTTP API of an OpenCode server. It resolves one in
this order, and reuses it until it dies:

1. **`OPENCODE_SERVER_URL`** — an explicit server you manage. The endpoint must
   answer an authenticated `GET /api/model` probe; otherwise startup-time health
   turns `unavailable`. Pair it with `OPENCODE_SERVER_PASSWORD`.
2. **A private spawned `opencode serve`** — the default. When no explicit server
   is configured and `OPENCODE_AUTOSTART=true`, the gateway spawns
   `opencode serve --hostname <OPENCODE_INTERNAL_HOST> --port <OPENCODE_INTERNAL_PORT>`
   (plus `OPENCODE_SERVER_ARGS`), reads `server listening on <url>` and
   `server password <password>` from its output, and authenticates with HTTP
   Basic. If the port is busy it retries the next nine ports. The process is
   killed when the gateway shuts down. Its stdout/stderr is appended to
   `<OPENCODE_DATA_DIR>/logs/opencode-<port>.log`.
3. **A discovered background service** — the OpenCode TUI starts a background
   server and records it in `service.json` (under `$XDG_STATE_HOME/opencode/`
   or `$XDG_CONFIG_HOME/opencode/`). The gateway uses it when the PID is alive
   and the descriptor's URL answers the probe.

`OPENCODE_AUTOSTART=false` skips mode 2 and goes straight to discovery.

### How the CLI binary is found

For mode 2 the gateway needs the executable. `OPENCODE_BIN` wins when set (an
absolute path is recommended). Otherwise it searches, in order:

* every directory on `PATH`, for `opencode` / `opencode2`
  (`opencode.exe` / `opencode2.exe` on Windows; `.ps1` and `.cmd` shims are
  deliberately skipped because they cannot be spawned without a shell);
* well-known global install locations: on Linux/macOS
  `/usr/local/bin`, `/usr/bin`, `/opt/homebrew/bin`, `~/.local/bin`,
  `~/.bun/bin`, `~/.opencode/bin`, `~/.cache/opencode/bin`; on Windows
  `%APPDATA%\npm`, `%APPDATA%\npm\node_modules\@opencode\cli\bin`,
  `%LOCALAPPDATA%\pnpm`, `%LOCALAPPDATA%\Programs\opencode`;
* `PNPM_HOME`, `NVM_BIN` and `VOLTA_HOME/bin` when those variables are set.

When nothing is found the request fails with:
`OpenCode CLI executable not found. Set OPENCODE_BIN to the full path of the opencode binary.`
`GET /admin/status` reports the resolved path under `upstream.binary`.

## Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/v1/chat/completions` | OpenAI Chat Completions: streaming and non-streaming, tools, images, `reasoning_effort`. |
| `POST` | `/v1/responses` | OpenAI Responses API with its typed SSE event sequence. |
| `POST` | `/v1/responses/input_tokens` | Estimate the input tokens of a Responses request without running it. |
| `POST` | `/v1/completions` | Legacy OpenAI completions: a prompt string, or a single-element array, mapped to one user turn, streamed or buffered. `n` must be `1`, and an array with more than one element is `400 unsupported_parameter`. |
| `POST` | `/v1/messages` | Anthropic Messages: streaming and non-streaming, `thinking`, `tool_use`. |
| `POST` | `/v1/messages/count_tokens` | Anthropic token-count estimate for a Messages body. |
| `POST` | `/v1/embeddings` | Always `501` — OpenCode exposes no embedding model. |
| `GET` | `/v1/models` | List models, with gateway extensions: `name`, `context_length`, `max_output_tokens`, `capabilities`, `reasoning`, `status`, `enabled`. |
| `GET` | `/v1/models/{id}` | One model by bare id (`GET /v1/models/big-pickle`). |
| `GET` | `/v1/models/*` | One model by `provider/model`, for ids that contain a slash (`GET /v1/models/opencode/big-pickle`). |
| `GET` | `/health` | Liveness plus upstream readiness snapshot (public). |
| `GET` | `/ready` | Readiness from cached state: `200` only when an upstream server is resolved, a cached model catalog holds at least one model, and — once the upstream event stream has been started — that stream is connected (public, never calls upstream). |
| `GET` | `/healthz` | Minimal liveness alias (public). |
| `GET` | `/metrics` | Prometheus exposition (requires a key unless `OPENCODE_METRICS_PUBLIC=true` is set **and** no `OPENCODE_METRICS_TOKEN` is configured). |
| `GET` | `/admin/status` | Config, upstream, catalog and session-cache snapshot. |
| `GET` | `/admin/config` | The effective configuration, with secrets redacted. |
| `GET` | `/admin/models` | Read-only model health/circuit-breaker snapshot and cached catalogue. |
| `GET` | `/admin/events` | Read-only upstream event-stream diagnostics. |
| `POST` | `/admin/models/refresh` | Force a model catalog reload. |
| `POST` | `/admin/models/health/reset` | Clear all model circuit-breaker cooldowns (`{reset, cleared, models}`). |
| `GET` | `/admin/sessions` | List sticky sessions. |
| `DELETE` | `/admin/sessions` | Drop every sticky session. |
| `DELETE` | `/admin/sessions/{key}` | Drop one sticky session by the `key` the list reports (`{key, cleared}`, idempotent). |
| `POST` | `/admin/upstream/restart` | Restart or re-resolve the upstream server. |
| `POST` | `/admin/events/reconnect` | Force a fresh upstream event-stream subscription without touching the server. |
| `POST` | `/admin/drain` | Reject new model-executing requests while in-flight turns finish (idempotent). |
| `POST` | `/admin/resume` | Leave drain mode and accept model-executing requests again (idempotent). |
| `GET` | `/admin/usage` | Bounded usage ledger with non-reversible caller fingerprints. |
| `DELETE` | `/admin/usage` | Reset the usage ledger (also refills per-key budgets). |
| `DELETE` | `/admin/usage/{key}` | Reset one caller's budget accounting without deleting global ledger history. |
| `GET` | `/admin/turns` | List the in-flight turns tracked by the gateway. |
| `DELETE` | `/admin/turns` | Cancel every in-flight turn for maintenance. |
| `DELETE` | `/admin/turns/by-request/{requestId}` | Cancel turns by caller `x-request-id`. |
| `DELETE` | `/admin/turns/{turnId}` | Interrupt one in-flight turn by its tracked id. |
| `GET` | `/` | Unauthenticated endpoint index. |

Request and response shapes, SSE frames and error bodies: [docs/API.md](docs/API.md).

## Streaming

Set `"stream": true`. Responses are `text/event-stream` with a `: keep-alive`
comment every 15 s (`OPENCODE_SSE_HEARTBEAT_MS`; `0` disables it, and the value is
clamped to `1000`–`600000`). A backpressured `drain()` wait is bounded by
`OPENCODE_SSE_DRAIN_TIMEOUT_MS` (default `5000`, `0` = immediate); past it the
writer stalls, closes the stream and destroys the socket instead of queueing
frames a gone reader will never take.

```bash
curl -N http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/deepseek-v4.1-flash-free",
    "stream": true,
    "messages": [{"role": "user", "content": "Count from one to five."}]
  }'
```

```
data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{"content":"One"},"finish_reason":null}]}

data: {"id":"chatcmpl-...","object":"chat.completion.chunk","created":1764662000,"model":"opencode/deepseek-v4.1-flash-free","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]
```

Anthropic streaming uses named events (`message_start`, `content_block_delta`,
`message_stop`):

```bash
curl -N http://127.0.0.1:20123/v1/messages \
  -H "x-api-key: $OPENCODE_API_KEY" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/deepseek-v4.1-flash-free",
    "max_tokens": 256,
    "stream": true,
    "messages": [{"role": "user", "content": "Count from one to five."}]
  }'
```

Cancelling the client request aborts the upstream turn and interrupts the
OpenCode session, so no tokens are burned on an abandoned answer.

## Vision and media input

Attachments are accepted in three forms:

| Form | Example | Default |
| --- | --- | --- |
| Base64 data URI | `data:image/png;base64,iVBORw0KGgo...` | allowed |
| Remote URL | `https://example.com/chart.png` | allowed (`OPENCODE_ALLOW_REMOTE_MEDIA_URLS=true`) |
| Local path | `./workspace/chart.png` | **disabled** (`OPENCODE_ALLOW_LOCAL_FILES=false`) |

A local path is only accepted where the wire format has an explicit path field
(the OpenAI `document` content part, `{type:"document",document:{path:"..."}}`).
`image_url.url`, `video_url.url`, `file.url` and Anthropic `source.url` values
must be a `data:` URI or an `http(s)://` URL — a bare filesystem path there is
rejected as an invalid URL.

Remote URLs are fetched **server-side** and inlined, because OpenCode itself
only accepts `data:` or `file://` attachment URIs — a plain `http(s)://` URL is
rejected upstream with `Unsupported attachment URI` (HTTP 400). The gateway
therefore downloads the bytes (bounded by `OPENCODE_MAX_ATTACHMENT_BYTES` and
`OPENCODE_MEDIA_FETCH_TIMEOUT_MS`), sniffs/completes the MIME type, and sends a
`data:<mime>;base64,<payload>` URI. The same applies to Anthropic
`source.type: "base64"` blocks and OpenAI `image_url` objects with data URIs.

Local paths must resolve, after expanding `~` and resolving symlinks, inside one
of `OPENCODE_ALLOWED_FILE_ROOTS` (which defaults to `OPENCODE_WORKDIR`).
Anything outside is rejected with `400`.

Supported MIME categories (the sniffed types plus every extension the media
layer recognises):

* **Images**: `image/png`, `image/jpeg`, `image/webp`, `image/gif`, `image/bmp`,
  `image/tiff`, `image/avif`, `image/heic`, `image/svg+xml`
* **Audio**: `audio/mpeg`, `audio/mp3`, `audio/wav`, `audio/x-wav`, `audio/ogg`,
  `audio/opus`, `audio/flac`, `audio/aac`, `audio/mp4`, `audio/webm`
* **Video**: `video/mp4`, `video/webm`, `video/ogg`, `video/quicktime`,
  `video/x-matroska`, `video/x-msvideo`, `video/mpeg`
* **Documents**: `application/pdf`
* **Text**: `text/*`, `application/json`, `application/xml`, `application/yaml`,
  `text/csv`, `text/markdown`

Whatever the MIME category, the selected model must advertise it in
`capabilities.input` (`GET /v1/models`). Asking an image-blind model for an
image returns `400 unsupported_modality` before anything is sent upstream.
`capabilities.input` only lists `text`, `image`, `audio` and `video`, so a
document (PDF) carries no modality to check: it is forwarded as an attachment and
a provider that cannot read it answers for itself.

Limits:

* one attachment: `OPENCODE_MAX_ATTACHMENT_BYTES` (default 20 MiB)
* all attachments in one request combined: the same budget
* count: `OPENCODE_MAX_ATTACHMENTS` (default 16)
* request body: `OPENCODE_MAX_BODY_BYTES` (default 64 MiB, matching the ~33%
  base64 inflation of a full 20 MiB attachment plus JSON overhead)

Rejections are explicit `400 invalid_request_error` responses with a
machine-readable `code`: `invalid_attachment`, `attachment_too_large`,
`attachment_download_failed`, `remote_media_disabled`, `private_media_blocked`,
`local_files_disabled`, `attachment_not_found`, `attachment_path_forbidden`, or
`unsupported_modality` when the model cannot accept the category.

```bash
# OpenAI chat with an image, using a URL that the gateway inlines
curl http://127.0.0.1:20123/v1/chat/completions \
  -H "Authorization: Bearer $OPENCODE_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "opencode/seaglass-alpha-free",
    "messages": [{
      "role": "user",
      "content": [
        {"type": "text", "text": "What is in this image?"},
        {"type": "image_url", "image_url": {"url": "https://example.com/chart.png"}}
      ]
    }]
  }'
```

## Thinking effort and reasoning

Reasoning output is surfaced **only when the caller asks for it** (or when
`OPENCODE_REASONING_DEFAULT=always`). A model exposes thinking effort as
*variants*; the gateway maps the requested effort onto the closest variant the
model actually offers.

* OpenAI chat: `reasoning_effort` (or `reasoning.effort`) — `none`, `minimal`,
  `low`, `medium`, `high`, `xhigh`, `max`. Common aliases are accepted
  (`off`/`disabled` → `none`, `min`/`lowest` → `minimal`,
  `default`/`normal`/`mid` → `medium`, `maximum`/`highest` → `max`). A value
  outside that set is rejected with `400 invalid_request` rather than silently
  treated as `medium`.
* OpenAI Responses: `reasoning.effort`.
* Anthropic: `thinking: {type:"enabled", budget_tokens: N}` (bucketed:
  `<2k`→minimal, `<6k`→low, `<16k`→medium, `<40k`→high, `<80k`→xhigh, else max)
  or `thinking: {type:"disabled"}`. The `/v1/messages` adapter also accepts the
  non-standard `reasoning_effort` string, ignored when `thinking` is present.
* Explicit variant selection: append `#variant` to the model name, e.g.
  `opencode/deepseek-v4.1-flash-free#max`.

The nearest-variant rule: if the exact effort is unavailable, the gateway picks
the closest available variant and **prefers one at or above the requested
effort** when two are equidistant. If the model has no variant ladder at all,
reasoning is silently unavailable (`reasoning: false`) and the request still
succeeds.

Discover a model's ladder through `GET /v1/models`:

```bash
curl http://127.0.0.1:20123/v1/models -H "Authorization: Bearer $OPENCODE_API_KEY" |
  jq -r '.data[] | "\(.id) \(.reasoning | tojson)"'
```

```text
opencode/deepseek-v4.1-flash-free {"supported":true,"efforts":["low","high","max"],"default_effort":"high"}
opencode/big-pickle {"supported":false,"efforts":[],"default_effort":null}
```

`reasoning.efforts` lists the known thinking levels the provider's variants
expose, in ladder order; the implicit `default` variant and the `none`
(thinking-disabled) variant are deliberately omitted. `default_effort` is the
effort used when a caller asks for reasoning without naming one.
`GET /v1/models?refresh=true` forces a catalog reload.

Observed provider ladders in OpenCode 2.3.2: `low,high,max`;
`minimal,low,medium,high,xhigh,max`; `none,high`; and models with no variants.

`OPENCODE_REASONING_DEFAULT` sets server-wide policy:

| Value | Behaviour |
| --- | --- |
| `off` | Never select a variant, never surface reasoning, even if requested. |
| `on-request` | Default. Surface reasoning only when the request asks for it. |
| `always` | Always select a thinking-effort variant; `medium` when the request does not name one. |

When reasoning is surfaced, OpenAI clients receive `reasoning_content` (and an
extra `reasoning` alias with `OPENCODE_REASONING_FIELD=both`), while Anthropic
clients receive a `thinking` content block.

## Function calling

> Tools are bridged through the prompt. OpenCode's agent owns its own tool set
> and cannot accept per-request tool schemas, so the gateway renders the
> caller's `tools` declarations into the prompt and asks the model to answer
> with a sentinel-delimited JSON envelope:

```
[[OPENCODE_TOOL_CALL]]{"name":"get_weather","arguments":{"city":"Hanoi"}}[[/OPENCODE_TOOL_CALL]]
```

A streaming filter removes the envelope from the text stream and converts each
block into the caller's native shape: OpenAI `tool_calls` deltas (and
`finish_reason: "tool_calls"`), or an Anthropic `tool_use` content block with
`input_json_delta` fragments. `{"tool_calls":[...]}` and `{"calls":[...]}`
envelopes, `tool`/`tool_name`/`function` key spellings and string-valued
arguments are all tolerated. The assistant text around a call is preserved.

Limitations, stated plainly:

* Reliability is **model-dependent**. A model that ignores the protocol produces
  prose instead of tool calls, or malformed JSON; the gateway drops an
  unparseable envelope rather than guessing.
* The caller's tool is **not executed upstream**. The application must run it and
  send the result back as a `tool` message (OpenAI) or `tool_result` block
  (Anthropic).
* There is **one upstream turn per step**: the bridged loop is driven by the
  client. Parallel calls inside one envelope are supported.
* When a request declares tools, the gateway adds `deny` permission rules for
  OpenCode's built-in actions (`bash`, `webfetch`, `websearch`, `edit`, `write`,
  `patch`, `task`, `skill`) for that session, so the model cannot "answer" your
  request by running its own shell or web tools instead of emitting a bridged
  call. This is controlled by `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS` (default
  `true`); the deny rules are merged on top of `OPENCODE_AGENT_PERMISSIONS`. The
  rules apply whenever `tools` is non-empty — even with `tool_choice: "none"`,
  which disables the bridge instructions but never the containment.
* `tool_choice: "none"` disables the bridge; `"required"` and a named tool are
  rendered as instructions, not as a hard guarantee. A `tool_choice` that requires
  a tool while `tools` is absent or empty is rejected with
  `400 invalid_request` (`param: "tool_choice"`).
* **Native** OpenCode tool activity (the `build` agent reading files, running
  commands) is *not* part of the OpenAI or Anthropic contract. It is reported as
  the non-standard `x_opencode.native_tool_calls` field of the final payload (an
  array of `{id, name, status, input?, error?}` on the OpenAI surfaces, a count
  on `/v1/messages`), and — when `OPENCODE_EXPOSE_NATIVE_TOOLS=true` — streamed
  as `opencode.tool_call` SSE events on `/v1/chat/completions`.

Bridged tools and native tools can appear in the same turn: the model may call
your tool while the OpenCode agent independently uses its own.

## JSON output mode

JSON output is bridged through the prompt for the same reason function calling is
— OpenCode accepts no per-request output schema:

| Surface | Field | Values |
| --- | --- | --- |
| `/v1/chat/completions` | `response_format` | `{"type":"json_object"}`, `{"type":"json_schema","json_schema":{name,schema}}` |
| `/v1/responses` | `text.format` | `{"type":"json_object"}`, `{"type":"json_schema",name,schema}` |
| `/v1/messages` | `output_config.format` | `{"type":"json_object"}`, `{"type":"json_schema",schema?}` |

`{"type":"text"}` and an absent field leave the prompt unchanged. The gateway
adds a `# Response format` prompt section asking for a single valid JSON value
and, for a schema, for a value that validates against it. This is a model
contract, not a server-enforced one: nothing validates the reply, so a model that
ignores the instruction can still answer in prose. Validate the result on the
client when it matters. For the same reason `strict: true` — which promises
server-enforced conformance — is rejected with `400 unsupported_parameter`
instead of accepted and ignored.

## Model naming

| Form | Example | Resolves to |
| --- | --- | --- |
| `provider/model` | `opencode/deepseek-v4.1-flash-free` | canonical id |
| bare model id | `deepseek-v4.1-flash-free` | first model whose `modelID` matches |
| `#variant` suffix | `opencode/deepseek-v4.1-flash-free#max` | model plus the `max` thinking variant |
| alias | `gpt-4o` (with `OPENCODE_MODEL_ALIASES`) | whatever the alias maps to |

Aliases are applied before resolution and accept both the full name and a
`provider/`-prefixed default alias:

```dotenv
OPENCODE_MODEL_ALIASES={"gpt-4o":"opencode/big-pickle","claude-3-5-sonnet":"opencode/seaglass-alpha-free"}
```

Matching is case-insensitive only on the human-readable `name`; ids are matched
exactly. Responses always report the canonical `provider/model` id. Unknown
models return `404 model_not_found`; disabled models return `400
model_disabled`. A model outside a configured `OPENCODE_ALLOWED_MODELS` also
answers `400 model_disabled` (`param: model`) on the completion surfaces, while
`GET /v1/models` lists only the allowed set (so such a model is `404` there).
Query `GET /v1/models` instead of guessing.

## Configuration summary

| Variable | Default | Purpose |
| --- | --- | --- |
| `HOST` / `PORT` | `127.0.0.1` / `20123` | Listen address. |
| `OPENCODE_API_KEYS` | `sk-dummy-123` | Accepted caller keys (comma separated). Replace the built-in default before exposing the port. |
| `OPENCODE_API_KEY` | *(unset)* | Single-key alias appended to `OPENCODE_API_KEYS`; convenient for local use. |
| `OPENCODE_ALLOW_NO_AUTH` | `false` | Start without keys (dangerous). |
| `OPENCODE_ADMIN_API_KEYS` | *(unset)* | Operator keys accepted on `/admin/*`; when set, general API keys are rejected there. |
| `OPENCODE_ADMIN_READONLY_API_KEYS` | *(unset)* | Read-only operator keys accepted on `GET`/`HEAD /admin/*`; mutating admin routes return `403`. |
| `OPENCODE_METRICS_TOKEN` | *(unset)* | Dedicated scrape token for `GET /metrics`; configuring it keeps that endpoint authenticated even with `OPENCODE_METRICS_PUBLIC=true`. |
| `OPENCODE_METRICS_PUBLIC` | `false` | Exempt `GET /metrics` from authentication. Metrics expose model names and traffic, so only use it on a loopback bind or behind a proxy. |
| `OPENCODE_BODY_TIMEOUT_MS` | `300000` | Wall-clock budget for receiving one request body; a streaming response is never cut short by it. |
| `OPENCODE_MAX_UPSTREAM_RESPONSE_BYTES` | `16777216` | Hard cap on one JSON response read from the OpenCode upstream; past it the call fails with `503 upstream_invalid_json` instead of buffering without bound. |
| `OPENCODE_MAX_BODY_BYTES` | `67108864` | Maximum request body size (1 KiB–1 GiB); a larger body answers `413`. |
| `OPENCODE_DRAIN_MS` | `10000` | Graceful HTTP drain bound during shutdown; when it expires the remaining connections are force-closed so a hung stream cannot keep the upstream child alive. |
| `OPENCODE_RATE_LIMIT_RPM` | `0` (disabled) | Per-minute request budget per API key; `0` turns rate limiting off. |
| `OPENCODE_RATE_LIMIT_BURST` | `0` | Token-bucket capacity per key; `0` derives `max(1, ceil(rpm/6))`. The limiter is off only when `OPENCODE_RATE_LIMIT_RPM=0`. |
| `OPENCODE_METRICS_RATE_LIMIT_RPM` | `0` | Scrapes per minute allowed for an **anonymous** `GET /metrics`; `0` (and anything below 60) keeps the always-on floor of 60 rpm / burst 10 per client address, independent of `OPENCODE_RATE_LIMIT_RPM`. |
| `OPENCODE_KEY_POLICIES` | *(unset)* | Optional JSON map from a configured API key or `key:<16-hex>` fingerprint to per-key `rpm`, `burst`, `models`, `maxConcurrent`, `tokenBudget` and `costBudget` limits. |
| `OPENCODE_TRUST_PROXY` | `false` | Trust `x-forwarded-*` for the client address: `true` trusts every hop, a positive integer is a hop count, and a CSV list is an IP/CIDR allow-list (the supported form). An unrecognised value warns and falls back to `false`. |
| `OPENCODE_CORS_ORIGINS` | *(empty)* | Browser origins allowed to call the gateway; `*` allows every origin. |
| `OPENCODE_SERVER_URL` / `OPENCODE_SERVER_PASSWORD` | *(unset)* | Explicit upstream server. |
| `OPENCODE_INTERNAL_HOST` / `OPENCODE_INTERNAL_PORT` | `127.0.0.1` / `20124` | Bind for the private `opencode serve` the gateway spawns; the next nine ports are tried when one is busy. |
| `OPENCODE_SERVER_ARGS` | *(empty)* | Extra arguments appended to `opencode serve --hostname … --port …`; `--standalone` breaks startup. |
| `OPENCODE_AUTOSTART` | `true` | Spawn a private `opencode serve`. |
| `OPENCODE_BIN` | *(unset)* | Path to the OpenCode CLI executable. |
| `OPENCODE_START_TIMEOUT_MS` | `30000` | Time allowed for the private upstream server to report readiness. |
| `OPENCODE_REQUEST_TIMEOUT_MS` | `600000` | Wall-clock budget for one upstream turn. |
| `OPENCODE_FIRST_TOKEN_TIMEOUT_MS` | `180000` | Budget for the first output of a turn; re-armed by every liveness frame, so a turn running native tools is not killed for "producing no output". |
| `OPENCODE_EVENT_GRACE_MS` | `5000` | How long a turn keeps consuming after the upstream event stream reconnected before it fails with `503 event_stream_lost`. |
| `OPENCODE_QUEUE_MAX_EVENTS` | `10000` | Frames one completion may hold for a consumer that stopped reading; past it the turn fails through the same `event_stream_lost` path. |
| `OPENCODE_MAX_THINKING_BUDGET_TOKENS` | `0` (no cap) | Largest `thinking.budget_tokens` `/v1/messages` accepts; above it the request answers `400 invalid_request` naming `thinking.budget_tokens`. |
| `OPENCODE_DATA_DIR` | `./.opencode-api` | Gateway state directory: upstream logs and the optional session file. |
| `OPENCODE_USAGE_LEDGER_PATH` | *(unset)* | Optional JSONL file for bounded recent usage history; unset keeps the ledger memory-only. |
| `OPENCODE_IDEMPOTENCY_PATH` | *(unset)* | Optional JSONL file for completed idempotent responses; unset keeps replay state memory-only. |
| `OPENCODE_UPSTREAM_LOG_MAX_BYTES` | `33554432` | Cap on `<data dir>/logs/opencode-<port>.log`; the file is truncated and reopened past it, `0` keeps it unbounded. |
| `OPENCODE_UPSTREAM_RESTART_COOLDOWN_MS` | `5000` | Minimum spacing between two `POST /admin/upstream/restart` calls; inside the window the route answers `429` with `retry-after`. `0` disables the cooldown. |
| `OPENCODE_WORKDIR` | `<data dir>/workspace` | Directory the agent may work in. |
| `OPENCODE_AGENT` | `build` | Default agent for API turns. |
| `OPENCODE_AGENT_MAX_STEPS` | *(unset)* | Maximum agent steps per turn. |
| `OPENCODE_AGENT_PERMISSIONS` | *(unset)* | JSON array of `{action, resource, effect}` rules applied to every API session; a rule without `effect` defaults to `ask`, and a non-array value refuses to start. |
| `OPENCODE_ALLOW_LOCAL_FILES` | `false` | Accept local-path attachments. |
| `OPENCODE_ALLOWED_FILE_ROOTS` | `OPENCODE_WORKDIR` | Roots a local path must resolve inside after `realpath`; widen it only to directories with no untrusted writers. |
| `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS` | `false` | Allow remote media on private hosts (enabling it re-opens SSRF). |
| `OPENCODE_ALLOW_REMOTE_MEDIA_URLS` | `true` | Fetch `http(s)://` media server-side and inline it as a data URI. |
| `OPENCODE_MAX_ATTACHMENT_BYTES` | `20971520` | Per-request media budget. |
| `OPENCODE_MAX_ATTACHMENTS` | `16` | Maximum attachments resolved and forwarded per request; media beyond the cap is never fetched. |
| `OPENCODE_MEDIA_FETCH_TIMEOUT_MS` | `15000` | Timeout for one remote media download. |
| `OPENCODE_REASONING_DEFAULT` | `on-request` | Global reasoning policy. |
| `OPENCODE_REASONING_FIELD` | `reasoning_content` | `/v1/chat/completions` only: `both` adds a `reasoning` alias next to `reasoning_content`; the default emits one field. |
| `OPENCODE_SESSION_CACHE` | `true` | Reuse upstream sessions. |
| `OPENCODE_SESSION_TTL_MS` | `1800000` | Idle lifetime of a cached session. |
| `OPENCODE_SESSION_MAX` | `500` | Maximum cached sessions; the least recently used are evicted. |
| `OPENCODE_SESSION_PERSIST` | `false` | Persist the session cache to `<data dir>/sessions.json`. |
| `OPENCODE_RESPONSES_STATE` | `false` | Enable bounded in-memory Responses chaining (`previous_response_id`/`conversation`). |
| `OPENCODE_MODEL_CACHE_TTL_MS` | `300000` | Model catalog cache lifetime. |
| `OPENCODE_MODEL_ALIASES` | *(unset)* | JSON object alias map applied before model resolution, e.g. `{"gpt-4o":"opencode/big-pickle"}`. |
| `OPENCODE_MODEL_FALLBACKS` | *(unset)* | Opt-in JSON map from requested model to ordered fallback models (at most 8 each), used only for retryable 429/502/503 failures before any output or prompt acceptance. |
| `OPENCODE_ALLOWED_MODELS` | *(empty = all)* | Model ids/aliases this deployment serves; a model outside the list answers `400 model_disabled` (`param: model`), and `GET /v1/models` lists only the allowed set. |
| `OPENCODE_SSE_HEARTBEAT_MS` | `15000` | SSE keep-alive comment interval; `0` disables it (lower it for a proxy whose idle timeout is below 15 s). |
| `OPENCODE_SSE_DRAIN_TIMEOUT_MS` | `5000` | Longest one backpressure `drain()` waits before the SSE writer stalls, closes itself and destroys the socket. |
| `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS` | `true` | Deny built-in agent tools when client tools are bridged. |
| `OPENCODE_EXPOSE_NATIVE_TOOLS` | `false` | Stream `opencode.tool_call` events. |
| `OPENCODE_NATIVE_TOOL_EVENT` | `opencode.tool_call` | SSE event name for native tool activity. |
| `OPENCODE_LOG_LEVEL` | `info` | Log level: `silent`, `fatal`, `error`, `warn`, `info`, `debug`, `trace`. |
| `OPENCODE_LOG_PRETTY` | `true` on a TTY | Pretty-print logs instead of JSON lines. |
| `OPENCODE_METRICS_ENABLED` | `true` | Prometheus collection; `false` makes `GET /metrics` answer `404`. |
| `OPENCODE_INSTANCE_ID` | `opencode-api-<pid>` | Instance identifier, and the fingerprint of the persisted session cache. |

Every variable, with types, defaults and security notes:
[docs/CONFIGURATION.md](docs/CONFIGURATION.md).

## Operational notes

* **`GET /health`** — liveness plus `upstream.ready` and `upstream.source`
  (`env`, `spawned`, `discovered`). Public, like `/ready` and `/healthz`.
* **`GET /ready`** — `200` only when the gateway is not draining, an upstream
  endpoint is resolved, a model catalog with at least one model is already
  **cached**, and a started upstream event stream is connected; `503` with
  `upstream.error` otherwise. It never
  calls upstream, so an anonymous probe cannot trigger work: force a refresh with
  the authenticated `POST /admin/models/refresh`. Use it for container readiness
  and load-balancer gating.
* **`GET /metrics`** — Prometheus text format from the gateway's built-in
  registry (the same metric names, types and labels as the last Node release),
  prefix `opencode_api_`: `http_requests_total`, `http_request_duration_seconds`,
  `upstream_requests_total`, `upstream_request_duration_seconds`,
  `tokens_total` (directions `input`, `output`, `reasoning`, `cache_read`, `cache_write`),
  `cost_total`, `completions_total`, `active_streams`, `active_completions`,
  `time_to_first_token_seconds`, `upstream_restarts_total`,
  `session_cache_entries`, `event_stream_connected`, `event_stream_reconnects_total`,
  `event_frames_dropped_total`, `rate_limit_rejections_total`,
  `attachment_omissions_total`, `session_cache_lookups_total`, plus process
  defaults. Requires a key unless `OPENCODE_METRICS_PUBLIC=true` is set **and** no
  `OPENCODE_METRICS_TOKEN` is configured. With a token configured the endpoint is
  never anonymous: the token is accepted (and checked first), and a valid general
  API key is still accepted, so a scraper can be given either. An anonymous
  `/metrics` is always charged to its own bucket, independently of
  `OPENCODE_RATE_LIMIT_RPM`: a floor of 60 scrapes per minute (burst 10) per client
  address applies, and `OPENCODE_METRICS_RATE_LIMIT_RPM` raises it, so a
  credential-less deployment cannot be walked for free and lowering the request
  limit for upstream quota never throttles metrics collection. A request that
  carries a key, or a private `/metrics`, is charged to the same rate-limit bucket
  as the API routes while `OPENCODE_RATE_LIMIT_RPM` is non-zero. Only `/`, the
  liveness probes and `OPTIONS` stay exempt.
* **`/admin/*`** — `/admin/status` (config, upstream binary and URL, catalog
  counts, session count), `/admin/config` (effective configuration with API keys
  and the upstream password redacted), `/admin/models` and `/admin/models/refresh`
  (model health/circuit-breaker snapshot and forced reload), `/admin/events`
  (read-only event-stream diagnostics) and `/admin/events/reconnect`,
  `/admin/sessions` (list, delete-all, and `DELETE /admin/sessions/{key}` for a
  single conversation), `/admin/usage` (process-lifetime or windowed usage/cost
  ledger plus reset), `/admin/turns` (active-turn inventory, request-id filter,
  targeted/by-request/bulk cancel), `/admin/upstream/restart`, `/admin/drain` and
  `/admin/resume`. Authenticated; restrict them at the proxy if you expose the gateway.
  `OPENCODE_ADMIN_READONLY_API_KEYS` can be configured for read-only admin
  dashboards: those keys may call `GET`/`HEAD` admin routes and receive `403`
  on mutating routes. Mutating admin operations emit structured `admin mutation`
  audit lines with request id, route/target, actor fingerprint, status and error code.
* **Key policies.** `OPENCODE_KEY_POLICIES` optionally maps a configured API key
  (or its non-reversible `key:<16-hex>` fingerprint) to per-key RPM/burst, model
  allow-list, concurrent model-request cap and token/cost budget. Model denials
  are `400 key_model_denied`; concurrency/budget rejections are `429` with
  `retry-after`. Budgets read the same lifetime ledger `DELETE /admin/usage`
  resets, and are checked at admission, so an in-flight turn can overshoot.
  Optional `budgetWindowMs` makes token/cost budgets rolling; `DELETE /admin/usage/{key}`
  resets one caller's budget counters.
* **Stateful Responses (opt-in).** With `OPENCODE_RESPONSES_STATE=true`,
  `/v1/responses` keeps a bounded in-memory map of `previous_response_id` and
  string/object `conversation` histories (1024 entries / 16 MiB, `OPENCODE_SESSION_TTL_MS`,
  isolated by caller fingerprint). State is per replica and lost on restart.
* **Machine-readable contract and diagnostics.** `opencode-api openapi` prints
  the generated OpenAPI 3.1 document committed at `docs/openapi.json`.
  `opencode-api doctor` validates configuration, writable data/workspace paths,
  `NODE_EXTRA_CA_CERTS`, and CLI discovery without starting the gateway.
* **Idempotency.** The four model-executing POST routes accept an
  `Idempotency-Key` header (1–128 characters from `A-Za-z0-9._:-`). Completed JSON
  and SSE responses, including terminal errors, are cached in memory for 10
  minutes per caller fingerprint + route + key (up to 1,000 entries, 2 MiB per
  response and 64 MiB total; beyond that a new request executes without capture).
  Same key + same body replays with `idempotency-replayed: true`;
  same key + different body answers `409 idempotency_key_reused`; a concurrent
  duplicate waits for the original. A disconnected or oversized original releases
  the key. Set `OPENCODE_IDEMPOTENCY_PATH` to persist completed entries across
  restarts; state remains per replica, so use sticky routing when running several.
* **Drain mode.** `POST /admin/drain` marks the instance unavailable on `/ready`
  (`error: "gateway is draining"`) and rejects new model-executing POSTs with
  `503 gateway_draining` before their bodies are parsed while in-flight turns
  finish and `/health`, `/healthz`, `/v1/models`, token counting and admin routes
  stay usable. `POST /admin/resume` restores normal readiness.
* **Request correlation.** Send `x-request-id` (up to 128 characters from
  `A-Za-z0-9._:-`) and the gateway echoes it on the response and uses it as the
  request id in its logs; anything else is replaced by a generated id. Streaming
  responses carry it too.
* **Sticky sessions.** OpenAI and Anthropic clients resend the whole
  conversation on every call. The gateway recognises the prefix it has already
  delivered upstream and continues the same OpenCode session instead of
  replaying the transcript and re-uploading every attachment. The prefix is
  hashed and compared, so reuse can never change semantics: on any mismatch the
  gateway starts a fresh session and replays. The cache holds
  `OPENCODE_SESSION_MAX` entries for `OPENCODE_SESSION_TTL_MS` and is keyed by
  model + agent + variant + tool-set hash + permission profile + conversation
  root. Pass
  `x-conversation-id` to control the key explicitly, or set
  `OPENCODE_SESSION_CACHE=false` for fully stateless routing. An explicit key is
  still only reused while the message prefix, the model, the agent, the variant,
  the tool set and the permission profile match.
* **Free-tier rate limits.** The bundled free models are limited per model and
  per window upstream. The gateway answers `429` with a `retry-after` header in
  seconds and repeats the upstream message; back off for that long. A stream
  that already sent its first frame cannot add a header, so the same hint is
  repeated as `retry_after_ms` inside the error frame. Transient
  `503 ServiceUnavailableError` ("Model is unavailable") is mapped to
  `overloaded_error`. Neither is a gateway bug — switch model or wait.

### Security warnings

* **The gateway can run an agent with tools.** Default agent `build` can read
  and write inside `OPENCODE_WORKDIR` and execute commands available to the
  OpenCode runtime. Treat any caller who holds an API key as code-execution
  capable. Point `OPENCODE_WORKDIR` at an isolated scratch directory, choose a
  read-only agent, and constrain tools with `OPENCODE_AGENT_PERMISSIONS`.
* **The default API key is public.** With no `OPENCODE_API_KEYS` configured the
  gateway accepts `sk-dummy-123`, which anyone reading this repository knows.
  **The gateway starts anyway** on a non-loopback `HOST` and reports the exposure
  at `error` level (and on stderr) once at boot; nothing blocks it, and nothing
  revisits the decision later. Set your own key before exposing the port — with
  the published key accepted, anyone who can reach it can drive the agent inside
  `OPENCODE_WORKDIR` — and never enable `OPENCODE_ALLOW_NO_AUTH=true` on a
  reachable host.
* **Bridged tools do not remove the agent's own tool set.** A session whose
  client tools are bridged still carries native tool *definitions*; the gateway
  merely denies their actions, and only when
  `OPENCODE_TOOL_BRIDGE_DENY_NATIVE_TOOLS=true` (the default). Requests without
  `tools` are not restricted by this mechanism at all — bound them with
  `OPENCODE_AGENT_PERMISSIONS` and a read-only agent instead.
* **SSRF through remote media.** `OPENCODE_ALLOW_PRIVATE_MEDIA_URLS` is `false`
  by default. Setting it to `true` lets a caller make the gateway fetch
  `http://127.0.0.1:...`, RFC1918 addresses, `169.254.169.254` metadata endpoints
  and similar; the gateway then logs a startup error while `HOST` is not a
  loopback address. Leave it `false` on any deployment reachable by untrusted
  clients.
* **Local file disclosure.** `OPENCODE_ALLOW_LOCAL_FILES=false` by default. If
  you enable it, keep `OPENCODE_ALLOWED_FILE_ROOTS` narrow and remember that
  symlinks are resolved before the check (on Windows a final symlink or junction
  is refused and the opened handle is re-checked against the pre-open `lstat`).
* **Unbounded per-key traffic.** `OPENCODE_RATE_LIMIT_RPM=0` disables the
  built-in limiter. Set it (with `OPENCODE_RATE_LIMIT_BURST`) on a shared
  deployment so one key cannot drive unlimited paid upstream turns.
* **Anonymous metrics.** `OPENCODE_METRICS_PUBLIC=true` exposes model names and
  traffic without authentication; prefer `OPENCODE_METRICS_TOKEN` and keep the
  endpoint closed.
* Put the gateway behind TLS, keep CORS origins explicit, and do not enable
  `OPENCODE_TRUST_PROXY` unless a proxy you control overwrites the forwarded
  headers. A bare `true` trusts every hop, so the client address — and with it
  the per-address rate-limit bucket — is caller-controlled; `OPENCODE_TRUST_PROXY=1`
  is narrower but still trusts the immediate peer, which for a direct caller *is*
  the caller, so its own `x-forwarded-for` entry becomes `request.ip`. Use the
  comma-separated **CIDR allow-list** form (`OPENCODE_TRUST_PROXY=10.0.0.0/8`),
  which only resolves an address through a declared proxy.
* **Admin routes restart the world.** `/admin/upstream/restart` kills the shared
  upstream (every in-flight turn fails) and `DELETE /admin/sessions` drops the
  sticky cache for all callers. `DELETE /admin/sessions/{key}` is the targeted
  form: it affects one conversation, so every other caller keeps its cached
  session. Set `OPENCODE_ADMIN_API_KEYS` to keep those routes
  away from tenant keys, or restrict them at the proxy.

## Docker usage

The released image is self-contained: it carries the gateway **and** the OpenCode
CLI 2.x the gateway supervises, so a deployment needs nothing but a caller
credential:

```bash
# Fresh Linux hosts: Docker creates a missing bind-mount directory as root, but
# the image runs as uid/gid 1000. Prepare both directories first or the gateway
# cannot create <dataDir>/logs and never becomes ready.
mkdir -p .opencode-api workspace && sudo chown -R 1000:1000 .opencode-api workspace

docker run --rm -p 20123:20123 \
  -e OPENCODE_API_KEYS="$(openssl rand -hex 32)" \
  -v "$PWD/.opencode-api:/data" \
  -v "$PWD/workspace:/workspace" \
  opencode-api:latest
```

Bundling the CLI is what makes the image usable on a platform such as Railway,
where a host binary cannot be bind-mounted into the container. A build without
it (`OPENCODE_BIN` pointing at a mounted binary, or `OPENCODE_SERVER_URL`) remains
supported — see "Using an OpenCode server elsewhere" below.

`OPENCODE_API_KEYS` is optional. With nothing configured the image binds
`HOST=0.0.0.0` and accepts the development key `sk-dummy-123` that ships with the
project, so a container started with no environment comes up and serves. That is
a deployment decision, and the gateway reports it loudly at boot:

```
WARNING: HOST=0.0.0.0 is reachable from the network and the gateway accepts the
built-in default API key "sk-dummy-123", which is published with the project
(configured through OPENCODE_API_KEYS).
Anyone who can reach that port can use every model and drive the OpenCode agent
inside OPENCODE_WORKDIR.
The gateway starts anyway. ...
```

The warning is the only signal: there is no later check. Set
`OPENCODE_API_KEYS="$(openssl rand -hex 32)"` on any host reachable by clients you
do not trust, or `OPENCODE_ALLOW_NO_AUTH=true` if you want no credential at all
on a trusted network. Callers then authenticate with
`Authorization: Bearer <key>` (the default key works too, during local testing).

`HOST` and `PORT` are ordinary environment variables, so a platform that injects
its own `PORT` (Railway does, and uses that same value for its healthcheck) is
honoured: the gateway listens on it and the baked `HEALTHCHECK` probes it. The
published mapping must match, though — `-p 20123:20123` reaches nothing if you
also set `PORT=9000`; use `-p 9000:9000` or `-p 20123:9000`.

Two traps come from passing a **host** `.env` to `docker run --env-file .env`:

* `.env.example` ships `HOST=127.0.0.1`, and a real environment variable
  overrides the image's `HOST=0.0.0.0`. The container then listens on its own
  loopback and the published port refuses every connection. Keep `HOST=0.0.0.0`
  in the container (the compose file sets it explicitly, which is why compose is
  the supported file-based flow).
* `.env.example` also ships `OPENCODE_API_KEYS=sk-dummy-123`, so the exposure
  warning described above applies to it as well. Startup is never blocked;
  run `opencode-api setup --random` before copying it.

### Deploying to Railway, Fly.io or a VPS

1. Deploy `opencode-api:latest` as a Docker-image service. The image entry point
   is the `opencode-api` Rust binary; nothing else has to be installed or mounted.
2. Decide the caller credential. Setting `OPENCODE_API_KEYS` to a secret of your
   own is the safe default; leaving it unset serves on the published key
   `sk-dummy-123` (reported in the deploy log, never blocked), which is only
   acceptable when nobody untrusted can reach the port.
3. Point the platform's healthcheck path at `/ready` (Railway: service settings →
   *Healthcheck Path*). With the bundled CLI the gateway reaches readiness within
   seconds of a cold start, with no bind mount and no provider credential — the
   model catalogue comes from the bundled CLI rather than from the network.
4. Attach a volume at `/data` (gateway state, upstream logs, optional session
   cache) and, if agent state should survive a redeploy, one at `/workspace`.
   Both directories are owned by uid/gid 1000 (`opencode`) in the image, and a
   platform volume created for them inherits that ownership. A **bind mount** from
   the host does not: make it writable by UID 1000 first, or the gateway cannot
   create `<dataDir>/logs` and stays unready —

   ```bash
   mkdir -p .opencode-api workspace && sudo chown -R 1000:1000 .opencode-api workspace
   ```
5. Give the platform more shutdown grace than `OPENCODE_DRAIN_MS` (10 s by
   default). Railway's `RAILWAY_DEPLOYMENT_DRAINING_SECONDS` defaults to `0`,
   which SIGKILLs the container before the gateway can drain an in-flight
   stream; set it above `OPENCODE_DRAIN_MS`.
6. Pass the provider credentials the OpenCode CLI uses (for example
   `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, or an OpenCode subscription) as
   platform variables. The spawned `opencode serve` inherits the container
   environment, so no extra wiring is needed. Without them the gateway is ready
   and lists the CLI's models, but a completion answers the upstream's
   `provider` error — for example `429` with `code: provider.free-limit`.
   Credentials given as environment variables survive a redeploy; state written
   by `opencode auth login` lives in the container's `HOME` and does not, so
   mount a volume at `/home/opencode` too if you authenticate that way.

`docker compose` is preconfigured:

```bash
cargo build --release
./target/release/opencode-api setup --random   # writes .env with a strong OPENCODE_API_KEYS value
mkdir -p .opencode-api workspace && sudo chown -R 1000:1000 .opencode-api workspace
docker compose up --build
```

The compose file maps `20123:20123`, reads `.env`, mounts
`${OPENCODE_DATA_DIR:-./.opencode-api}:/data` and
`${OPENCODE_WORKDIR:-./workspace}:/workspace`, and sets
`OPENCODE_DATA_DIR=/data`, `OPENCODE_WORKDIR=/workspace` and
`OPENCODE_BIN=/usr/local/bin/opencode`.

### Using an OpenCode server elsewhere

Set `OPENCODE_SERVER_URL` (and `OPENCODE_SERVER_PASSWORD`) in the environment to
talk to an `opencode serve` that runs outside the container. Add
`OPENCODE_AUTOSTART=false` to skip the bundled CLI entirely. Such a deployment
has no upstream until that server answers, so the container stays `unhealthy`
until it does.

### Using a different CLI build

`OPENCODE_BIN` still wins over the bundled binary:

```bash
docker run --rm -p 20123:20123 \
  -e OPENCODE_API_KEYS="$YOUR_KEY" \
  -e OPENCODE_BIN=/usr/local/bin/opencode \
  -v "$(command -v opencode):/usr/local/bin/opencode:ro" \
  opencode-api
```

### Building the image

```bash
docker build -t opencode-api .                                  # bundles CLI 2.4.3
docker build --build-arg OPENCODE_CLI_VERSION=2.5.1 -t opencode-api:2.5.1 .
docker buildx build --platform linux/amd64,linux/arm64 -t opencode-api .
```

The default CLI version is the release the upstream contract was verified
against (see `docs/ARCHITECTURE.md` §2). The `opencode-cli` stage uses Node only
as the `@opencode/cli` package installer and keeps only the platform binary the
postinstall selected, dropping npm's glibc, musl and non-AVX2 "baseline"
duplicates — about 250 MB each. The final runtime stage is Debian slim with the
Rust binary, CA certificates and that CLI; it contains no Node.js runtime.

### What the image guarantees

The image is built from `rust:1.85-bookworm` and `debian:bookworm-slim`,
declares `/data` and `/workspace` as volumes, defaults `HOST=0.0.0.0` and
`PORT=20123`, ships a `HEALTHCHECK` that runs `opencode-api healthcheck` to probe
`/ready` (readiness, not liveness) with the gateway's own port rules, and runs as
the non-root `opencode` user (uid/gid 1000) — so the mounted directories must be
writable by UID 1000.

The probe normalises `PORT` exactly as the gateway does (trim, strict integer,
fallback `20123`, clamp to `1`–`65535`), so `PORT=70000` or a typo cannot leave a
healthy container permanently `unhealthy`.

Because that `HEALTHCHECK` probes `/ready`, a container reports `unhealthy` until
the gateway has a resolved upstream and a cached model catalogue. That is the
intended signal: `/health` answers `200` for a gateway whose every completion
would fail, so a platform that only checks liveness happily routes traffic into a
dead deployment. With the bundled CLI the probe passes a few seconds after a cold
start; a deployment that points `OPENCODE_SERVER_URL` at a server that never
answers, or that unsets the upstream on purpose, can silence it with
`--no-healthcheck` (Compose: `healthcheck: { disable: true }`) and watch
`GET /health` instead. CI builds the image on every pull request
(`.github/workflows/ci.yml`, job "Docker image"), boots it and requires `/ready`
plus a non-empty `GET /v1/models` before the job passes.

### Published images

Releases are cut by tag. Create the tag `v1.0.0` (on a commit CI has already
verified on `main`) and `.github/workflows/publish.yml` builds the same
`Dockerfile` for `linux/amd64` and `linux/arm64`, pushes it to Docker Hub and
then pulls the published image back, boots it with nothing but an API key, and
requires `GET /ready` plus a non-empty `GET /v1/models` before it reports
success — the release gate a broken image used to pass while its every
completion answered `503 upstream_unavailable`:

```bash
docker pull "$DOCKERHUB_USERNAME/opencode-api:1.0.0"
docker pull "$DOCKERHUB_USERNAME/opencode-api:latest"
```

`1.0.0` is the version from the tag and `latest` points at the same image. A
prerelease tag such as `v2.0.0-rc.1` publishes `2.0.0-rc.1` and leaves `latest`
untouched; a tag that is not `vMAJOR.MINOR.PATCH` fails the run instead of
publishing anything. Only a tag starts this workflow — no branch push can
overwrite a published release — and the image is pushed by digest first; version
tags and `latest` are promoted only after that immutable digest passes every
readiness, catalogue and default-key probe, so failed verification leaves the
release tags untouched. The gate also boots the `linux/arm64` digest under QEMU
and requires its `/ready` and `/v1/models`, generates an SPDX SBOM for the
digest, and runs a Grype vulnerability scan (failing on fixable `high` or
`critical` findings) before any release tag is promoted.

A tag that has already published an **unusable** image is repaired by moving it
to the fixed commit:

```bash
git tag --force v1.0.0 <fixed-commit> && git push origin refs/tags/v1.0.0 --force
```

The workflow rebuilds from that commit and replaces `1.0.0` and `latest` in
place, so an existing `docker pull` of either tag gets the fixed image. The
version constants in `Cargo.toml` and `src/version.rs` must still match the
tag (the workflow refuses a mismatch), and this is the only reason to move a
published tag: the verification above is what makes the replacement safe.

Two repository secrets are required (Settings → Secrets and variables →
Actions), because the workflow pushes to an account it authenticates as:

| Secret | Value |
| --- | --- |
| `DOCKERHUB_USERNAME` | Docker Hub account; it is also the image namespace |
| `DOCKERHUB_TOKEN` | Docker Hub access token with **Read & Write** permission |

## Development

| Command | What it does |
| --- | --- |
| `cargo build --release` | Build the optimised gateway at `target/release/opencode-api`. |
| `cargo run` | Build and start a development binary on `http://127.0.0.1:20123`. |
| `./target/release/opencode-api setup` | Write `.env` (keeps `sk-dummy-123`; `--random` generates a strong key instead). |
| `./target/release/opencode-api doctor` | Validate configuration, writable state paths, TLS bundle and CLI discovery without starting traffic. |
| `./target/release/opencode-api openapi` | Print the OpenAPI 3.1 contract (committed as `docs/openapi.json`). |
| `cargo fmt --all -- --check` | Check Rust formatting. |
| `cargo clippy --all-targets -- -D warnings` | Lint all targets; warnings are errors. |
| `cargo test` | Unit, component, process and golden-fixture tests. Green on a fresh clone; needs no Node, no network and no OpenCode CLI. The release smoke test is ignored by default. |
| `cargo test --test golden_fixtures` | Replay the committed Node-oracle fixtures against the Rust binary only. |
| `cargo build --release && cargo test --test smoke_release -- --ignored` | Boot the actual release binary, assert `/health` returns `200` with `status: ok`, and require a clean SIGTERM shutdown (fails clearly if the release binary is missing). |
| `cargo run --quiet --bin lint-commits -- --head HEAD` | Lint the latest commit's raw message against the rules in `CONTRIBUTING.md`; there is no default-ignore exemption for merge or revert subjects. |
| `cargo run --quiet --bin lint-commits -- main HEAD` | Lint every commit message in a range, **including merge commits**. |
| `cargo run --quiet --bin lint-commits -- --message "<subject>"` | Lint one raw subject (used for pull request titles in CI). |
| `cargo install cargo-audit --version 0.23.0 --locked && cargo audit` | Check `Cargo.lock` against the RustSec advisory database with the CI-pinned audit tool. |

The local merge gate is:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
cargo test --test smoke_release -- --ignored
cargo audit
cargo run --quiet --bin lint-commits -- --head HEAD
```

The live gateway smoke script from the Node era is gone with the Node runtime;
use the release smoke test plus the golden fixtures for repeatable verification.
`docs/VERIFICATION.md` records the migration verification evidence and the
residual coverage limits.

Project layout:

```text
opencode-api/                 # Cargo package; the project is "OpenCode API"
├── src/
│   ├── adapter/
│   │   ├── anthropic/       # /v1/messages, /v1/messages/count_tokens
│   │   ├── common/          # request/media helpers, reasoning, tool bridge, stop filters, usage maths
│   │   └── openai/          # OpenAI routes plus their shared wire-shaping helpers
│   ├── bin/lint-commits.rs  # Node-free Conventional Commit gate
│   ├── http/                # SSE, rate limiting, idempotency, timeouts, drain and shutdown
│   ├── media/               # data URI, remote fetch, local path resolution, MIME checks
│   ├── metrics/             # Prometheus registry
│   ├── routes/              # health, metrics, admin
│   ├── types/               # internal + OpenCode wire types
│   ├── upstream/            # discovery, process supervision, client, events, models, sessions, completion, TLS
│   ├── auth.rs              # API-key authentication
│   ├── config.rs            # every environment variable
│   ├── context.rs           # shared application context
│   ├── errors.rs            # error taxonomy and wire shapes
│   ├── logger.rs            # Pino-shaped structured logger and secret redaction
│   ├── main.rs              # entry point, `setup` and `healthcheck` subcommands
│   ├── openapi.rs           # generated OpenAPI 3.1 contract
│   ├── response_state.rs    # bounded opt-in Responses chaining state
│   ├── server.rs            # HTTP pipeline assembly
│   ├── startup.rs           # operator-facing startup guards and notes
│   └── version.rs           # service name and version
├── tests/                   # Rust unit/component/golden/process tests + fixtures
├── docs/                    # API.md, CONFIGURATION.md, ARCHITECTURE.md, VERIFICATION.md
├── AGENTS.md                # instructions for AI coding agents
├── CONTRIBUTING.md          # workflow + commit message convention
├── LICENSE                  # MIT
├── Dockerfile
├── docker-compose.yml
└── .env.example
```

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| Startup logs "using the built-in default API key" | No `.env`, or `OPENCODE_API_KEYS` is unset | Expected. The gateway accepts `sk-dummy-123`. Run `opencode-api setup` to write `.env`, or set `OPENCODE_API_KEYS` to your own secret. |
| The log says `the published default API key is accepted on a network-reachable host` | `OPENCODE_API_KEYS` is unset (or still `sk-dummy-123` from `.env.example`) while `HOST=0.0.0.0` | Expected, and not fatal: the container serves on the key published with the project. Anyone who can reach the port can use it, so set `OPENCODE_API_KEYS` (Railway: service → Variables) or `OPENCODE_ALLOW_NO_AUTH=true` on a network you trust. |
| Requests answer `401` while `OPENCODE_API_KEYS` is unset | Callers must still authenticate — the built-in key is in use | Send `Authorization: Bearer sk-dummy-123`, or set `OPENCODE_API_KEYS` and use that value. |
| The container runs but every request answers `503 upstream_unavailable`, and `docker ps` shows `(unhealthy)` | The gateway has no usable OpenCode upstream: `OPENCODE_BIN` points at a binary that is not there, or `OPENCODE_SERVER_URL` is unreachable | Images built from this `Dockerfile` bundle the CLI, so check `GET /admin/status` → `upstream.binary` and `upstream.stderrTail`, and `<$OPENCODE_DATA_DIR>/logs/opencode-*.log`. For an external server, verify `OPENCODE_SERVER_URL`/`OPENCODE_SERVER_PASSWORD`. |
| Railway marks the deployment failed after the healthcheck timeout | A healthcheck path is configured but nothing ever answers `2xx` there | Point the path at `/ready`, set `OPENCODE_API_KEYS`, and make sure the service listens on Railway's injected `PORT` (the image does; do not pin `PORT` to `20123` unless the target port matches). |
| `OpenCode CLI executable not found` (`503 upstream_unavailable`) | The binary is not on `PATH` and `OPENCODE_BIN` is unset | Install the OpenCode CLI 2.x, or set `OPENCODE_BIN` to its absolute path. Check `GET /admin/status` → `upstream.binary`. |
| `503 upstream_unavailable` when `OPENCODE_SERVER_URL` is set | That server is not reachable or rejects the probe | Verify the URL and set `OPENCODE_SERVER_PASSWORD`; `curl -u opencode:<password> <url>/api/model`. |
| `502 upstream_error` mentioning "rejected the request" | The gateway's upstream credential is wrong | Refresh `OPENCODE_SERVER_PASSWORD`, or unset `OPENCODE_SERVER_URL` to let the gateway spawn its own server. |
| `401` from the gateway | Missing or wrong caller key | Send `Authorization: Bearer <key>`, `x-api-key: <key>` or `Authorization: Basic <base64(key:)>`. Compare against `.env`. |
| `429` with `retry-after` | Upstream free-tier limit for that model | Wait `retry-after` seconds, or use a different model from `GET /v1/models`. |
| No first token, then `504 timeout_error` | The model never produced a delta within `OPENCODE_FIRST_TOKEN_TIMEOUT_MS` | Raise `OPENCODE_FIRST_TOKEN_TIMEOUT_MS`, retry, or switch model; check `<OPENCODE_DATA_DIR>/logs/opencode-*.log`. |
| Stream ends with an `error` frame and no output | Upstream step failed mid-stream | The HTTP status was already `200`; inspect the frame's `error.message`. Model-unavailable errors are transient. |
| `EADDRINUSE` on startup | Port 20123 is taken | Set `PORT` (or stop the other process). The *internal* upstream port is separate and auto-retries. |
| `404 model_not_found` for a model that `GET /v1/models` lists | A cold upstream had not registered its models yet and an old build cached the empty list | The gateway retries and never caches an empty catalogue; `GET /v1/models?refresh=true` forces an immediate reload |
| `400 unsupported_modality` | The model cannot accept that media type | Pick a model whose `capabilities.input` includes it (`GET /v1/models`). |
| `400` about attachment URI or file roots | Local files disabled, or the path escapes the allowed roots | Enable `OPENCODE_ALLOW_LOCAL_FILES` and/or add the directory to `OPENCODE_ALLOWED_FILE_ROOTS`. |
| `501` from `/v1/embeddings` | Expected: OpenCode has no embedding model | Route embeddings to a dedicated provider. |
| Tool calls never appear | The model ignored the bridged protocol | Try a more instruction-following model, or `tool_choice: "required"`; see the function-calling limitations above. |

## Contributing

Bug reports and pull requests are welcome. `main` is protected: changes land
through a pull request from a branch (`feat/...`, `fix/...`, `docs/...`) and only
after the GitHub Actions CI workflow passes, so `main` cannot be pushed to
directly.

Start with
[CONTRIBUTING.md](CONTRIBUTING.md) — it covers the development workflow, the
coding standards and the **commit message convention** (Conventional Commits,
enforced by the Rust `lint-commits` binary in CI). [AGENTS.md](AGENTS.md) is the
condensed version for AI coding agents.

Before opening a pull request:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo build --release
cargo test --test smoke_release -- --ignored
cargo run --quiet --bin lint-commits -- --head HEAD
```

## Author

Phạm Văn Định — <dinhdev666@gmail.com>

## License

MIT — see [LICENSE](LICENSE).
